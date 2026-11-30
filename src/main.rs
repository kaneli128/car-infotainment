//! 车载娱乐系统 · 服务端
//!
//! 浏览器（车机屏幕）通过 WebSocket 发送 JSON 指令，服务端是唯一的状态权威：
//! 收音机 / USB / 蓝牙音乐 / iPod / AUX / 导航（离线模拟的高德地图）六个音源
//! 各自维护播放器、调谐器、曲库与导航路线，
//! 以 `TICK_MS`（250ms）为周期推进播放进度并推送完整状态快照，客户端只做渲染。
//!
//! 指令（客户端 → 服务端，顶层 JSON 对象）：
//!   {"command":"select_source","source":"usb"}
//!   {"command":"play_pause"} / {"command":"next"} / {"command":"prev"}
//!   {"command":"seek","position_ms":45000}
//!   {"command":"set_volume","value":24} / {"command":"volume_step","delta":1}
//!   {"command":"toggle_mute"} / {"command":"set_mute","value":true}
//!   {"command":"set_band","band":"am"} / {"command":"tune","direction":"up"}
//!   {"command":"seek_station","direction":"down"}
//!   {"command":"select_preset","slot":2}
//!   {"command":"select_station","band":"fm","freq":101.7}
//!   {"command":"select_track","index":3}
//!   {"command":"toggle_shuffle"} / {"command":"cycle_repeat"}
//!   {"command":"connect_device","index":1}
//!   {"command":"set_aux_gain","value":70}
//!   {"command":"select_destination","index":2}
//!   {"command":"nav_zoom","delta":1}
//!
//! 状态（服务端 → 客户端）：
//!   {"type":"state","revision":12,"clients":1,"uptime_ms":8421,"state":{...}}
//!
//! 启动参数：`--serial COM5 [--baud 115200] [--port 8899]`，或环境变量
//! `SERIAL_PORT` / `SERIAL_BAUD` / `PORT`；`--no-serial` 仅供开发与 CI。
//!
//! 收音机是唯一接了真实数据源的音源：波段、频率、台名、RDS、信号强度、电台列表、
//! 预设、**音量**全部由收音模块经串口上报（帧格式与消息表见
//! `docs/radio-serial-protocol.md`，编解码在 [`radio_link`]，收发线程在
//! [`radio_serial`]），主机的收音机操作则编码成下行命令从同一串口发出。其余音源仍是内置演示数据。
//!
//! 因此收音机状态**不随指令立即改变**：指令只是下发，界面要等模块回报才动。
//! 音量也走这条路（它跟着功放走），只有"问不到人"时才本机生效：没启用串口、
//! 模块已判离线、命令队列满或串口线程退出 —— 音量条是全局控件，不能因为收音模块
//! 掉线就整台机器调不了音量。静音是唯一的反例，它仍由主机决定（管六个音源）。
//!
//! 串口打不开时程序直接退出（没有模块就没有收音机），除非显式 `--no-serial`。

mod radio_link;
mod radio_serial;

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::process::exit;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue};
use axum::response::{Html, IntoResponse};
use axum::routing::get;
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc};

use radio_link::{freq_from_wire, DownCmd, UpMsg, BAND_AM, BAND_FM};
use radio_serial::LinkEvent;

const INDEX_HTML: &str = include_str!("../web/index.html");
const STYLE_CSS: &str = include_str!("../web/style.css");
const APP_JS: &str = include_str!("../web/app.js");

/// 服务端推进播放进度的周期，也是状态推送频率（4Hz）。
const TICK_MS: u64 = 250;
const VOLUME_MAX: u8 = 40;

/// 导航演示加速倍率：按真实车速 × 该倍率推进路线，让几分钟的路程在几十秒内走完。
const NAV_TIME_SCALE: f32 = 8.0;
/// 导航 ETA 采用的平均车速（km/h）。
const NAV_AVG_KMH: f32 = 45.0;
/// 地图缩放档位上限。
const NAV_ZOOM_MAX: u8 = 4;

/// 收音机串口链路判离线的静默时长：模块按 5Hz 周期上报 STATUS，2 秒收不到任何帧
/// 就认为链路断了（拔线、模块死机、对端程序退出）。
const RADIO_LINK_STALE_MS: u64 = 2000;
/// 静默达到 [`RADIO_LINK_STALE_MS`] 后的补探间隔（此刻仍视为在线）。
///
/// 只在"端口没断、只是没帧进来"时发。否则一个"只应不答"的模块（收到查询才回 STATUS）
/// 会被永久判离线：界面显示未连接，而串口其实好着 —— 这条是接了虚拟串口对
/// 跑 `radio-sim.py --no-heartbeat` 才暴露出来的，单元测试和带心跳的模拟器都盖不住。
const RADIO_LINK_PROBE_MS: u64 = 1000;
/// 连续几次探测都没人应答，才真的判离线。
///
/// 探测间隔必须明显小于静默阈值，否则模块刚答完探测、下一次探测还没发出去就
/// 已经超时，界面会在在线/离线之间来回抖（第一版就是这么写的，跑
/// `--no-heartbeat` 才看出来）。按现在的取值：`STALE + MAX * PROBE ≈ 4s` 判离线。
const RADIO_LINK_PROBE_MAX_MISSED: u8 = 2;
/// 已判离线后的重探间隔：模块被人重新插上时靠这条自己回来。
const RADIO_LINK_RESUME_MS: u64 = 2000;
/// 每轮 tick 最多应用多少条上报事件，防止上报风暴长时间占着状态锁。
const LINK_EVENTS_PER_TICK: usize = 512;
/// 预设槽位范围，与 UI 的 P1..P6 一致。
const PRESET_MAX: u8 = 6;

// ---------------------------------------------------------------------------
// 基础类型
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Radio,
    Usb,
    Bluetooth,
    Ipod,
    Aux,
    Navigation,
}

impl Source {
    fn label(self) -> &'static str {
        match self {
            Source::Radio => "收音机",
            Source::Usb => "USB",
            Source::Bluetooth => "蓝牙音乐",
            Source::Ipod => "iPod",
            Source::Aux => "AUX",
            Source::Navigation => "导航",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Band {
    Fm,
    Am,
}

impl Band {
    fn label(self) -> &'static str {
        match self {
            Band::Fm => "FM",
            Band::Am => "AM",
        }
    }

    /// 调谐步进：FM 0.1MHz，AM 9kHz。
    fn step(self) -> f64 {
        match self {
            Band::Fm => 0.1,
            Band::Am => 9.0,
        }
    }

    fn min(self) -> f64 {
        match self {
            Band::Fm => 87.5,
            Band::Am => 531.0,
        }
    }

    fn max(self) -> f64 {
        match self {
            Band::Fm => 108.0,
            Band::Am => 1620.0,
        }
    }

    fn unit(self) -> &'static str {
        match self {
            Band::Fm => "MHz",
            Band::Am => "kHz",
        }
    }

    /// 串口线码波段。
    fn to_wire(self) -> u8 {
        match self {
            Band::Fm => BAND_FM,
            Band::Am => BAND_AM,
        }
    }

    /// 线码转波段；未知取值返回 `None`，由调用方按"非法上报"丢弃，绝不臆造一个波段。
    fn from_wire(code: u8) -> Option<Self> {
        match code {
            BAND_FM => Some(Band::Fm),
            BAND_AM => Some(Band::Am),
            _ => None,
        }
    }

    /// 把上报/下发的频率钳进波段范围。模块报出越界值时宁可显示到边界，
    /// 也不要让 UI 出现 0.0 MHz 这种一看就是脏数据的东西。
    fn clamp_freq(self, freq: f64) -> f64 {
        if freq.is_finite() {
            freq.clamp(self.min(), self.max())
        } else {
            self.min()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RepeatMode {
    Off,
    All,
    One,
}

impl RepeatMode {
    fn cycle(self) -> Self {
        match self {
            RepeatMode::Off => RepeatMode::All,
            RepeatMode::All => RepeatMode::One,
            RepeatMode::One => RepeatMode::Off,
        }
    }

    fn label(self) -> &'static str {
        match self {
            RepeatMode::Off => "顺序播放",
            RepeatMode::All => "列表循环",
            RepeatMode::One => "单曲循环",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Direction {
    Up,
    Down,
}

/// 曲目元数据（内置演示数据，静态字符串避免每次快照分配）。
#[derive(Debug, Clone, Copy)]
struct Track {
    title: &'static str,
    artist: &'static str,
    album: &'static str,
    duration_ms: u64,
}

fn fmt_ms(ms: u64) -> String {
    let total = ms / 1000;
    format!("{}:{:02}", total / 60, total % 60)
}

fn freq_text(band: Band, freq: f64) -> String {
    match band {
        Band::Fm => format!("{:.1} MHz", freq),
        Band::Am => format!("{:.0} kHz", freq),
    }
}

fn next_rand(seed: &mut u64) -> u64 {
    let mut x = *seed;
    if x == 0 {
        x = 0x9E37_79B9_7F4A_7C15;
    }
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *seed = x;
    x
}

// ---------------------------------------------------------------------------
// 电台条目
// ---------------------------------------------------------------------------

/// 模块上报的一条电台（`STATION` 消息）。
///
/// 以前这里是一张写死的 `STATIONS` 常量表 + `signal_for()` 按频率算假信号强度，
/// 现在电台列表、台名、信号全部由收音模块经串口上报，主机不再持有电台真值。
#[derive(Debug, Clone)]
struct Station {
    band: Band,
    freq: f64,
    name: String,
}

// ---------------------------------------------------------------------------
// 收音机
// ---------------------------------------------------------------------------

/// 模块上报的一个预设槽位（`PRESET` 消息）。
#[derive(Debug, Clone)]
struct Preset {
    slot: usize,
    band: Band,
    freq: f64,
    label: String,
}

/// 收音机状态：**每个字段都是模块经串口上报的镜像**，主机不再自己算。
///
/// 初值一律是"还不知道"的空值，而不是某个具体电台 —— 首屏在模块上报之前显示
/// 未连接/等待上报，比先亮一个假电台再跳变要诚实。
#[derive(Debug, Clone)]
struct Radio {
    band: Band,
    freq: f64,
    /// 是否已经收到过至少一条 STATUS。没有它就只能靠 `freq == 0.0` 猜"是没上报还是真在 0 频点"。
    reported: bool,
    /// 台名，来自 NAME 上报；空串表示还没收到
    station: String,
    /// RDS 广播文本，来自 RTEXT 上报
    rds: String,
    stereo: bool,
    signal: u8,
    /// STATUS.flags bit1：是否锁定到电台
    has_signal: bool,
    /// STATUS.flags bit3：RDS 数据是否有效
    rds_valid: bool,
    /// STATUS.flags bit2：模块音频输出是否开启
    playing: bool,
    presets: Vec<Preset>,
    stations: Vec<Station>,
}

impl Radio {
    fn new() -> Self {
        Self {
            band: Band::Fm,
            freq: 0.0,
            reported: false,
            station: String::new(),
            rds: String::new(),
            stereo: false,
            signal: 0,
            has_signal: false,
            rds_valid: false,
            playing: false,
            presets: Vec::new(),
            stations: Vec::new(),
        }
    }

    /// 按槽位插入或替换预设，并始终保持 slot 升序（UI 直接按数组顺序渲染 P1..P6）。
    fn put_preset(&mut self, preset: Preset) {
        match self.presets.iter().position(|p| p.slot == preset.slot) {
            Some(at) => self.presets[at] = preset,
            None => {
                self.presets.push(preset);
                self.presets.sort_by_key(|p| p.slot);
            }
        }
    }

    /// 按 (波段, 频率) 替换或追加电台条目。
    ///
    /// 这是不遵守 `LIST_SYNC` 时序的模块的合并路径：模块直接流式上报单条电台时，
    /// 列表同样能收敛，而不是每来一条就整块重建。
    fn put_station(&mut self, station: Station) {
        match self
            .stations
            .iter()
            .position(|s| s.band == station.band && (s.freq - station.freq).abs() < 0.01)
        {
            Some(at) => self.stations[at] = station,
            None => self.stations.push(station),
        }
    }

    /// 当前波段下的电台，按频率升序。
    fn stations_of(&self, band: Band) -> Vec<&Station> {
        let mut list: Vec<&Station> = self.stations.iter().filter(|s| s.band == band).collect();
        list.sort_by(|a, b| a.freq.total_cmp(&b.freq));
        list
    }
}

// ---------------------------------------------------------------------------
// 播放器（USB / iPod / 蓝牙共用）
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Player {
    tracks: Vec<Track>,
    index: usize,
    position_ms: u64,
    playing: bool,
    shuffle: bool,
    repeat: RepeatMode,
}

impl Player {
    fn new(tracks: Vec<Track>) -> Self {
        Self {
            tracks,
            index: 0,
            position_ms: 0,
            playing: false,
            shuffle: false,
            repeat: RepeatMode::All,
        }
    }

    fn current(&self) -> Option<&Track> {
        self.tracks.get(self.index)
    }

    /// 切歌（手动）：随机模式下随机选址，否则首尾循环。
    fn bump(&mut self, forward: bool, rng: &mut u64) {
        let len = self.tracks.len();
        if len == 0 {
            return;
        }
        let next = if self.shuffle && forward {
            let pick = (next_rand(rng) as usize) % len;
            if pick == self.index { (pick + 1) % len } else { pick }
        } else if forward {
            (self.index + 1) % len
        } else {
            (self.index + len - 1) % len
        };
        self.index = next;
        self.position_ms = 0;
        self.playing = true;
    }

    fn select(&mut self, index: usize) {
        if index < self.tracks.len() {
            self.index = index;
            self.position_ms = 0;
            self.playing = true;
        }
    }

    fn toggle(&mut self) -> bool {
        self.playing = !self.playing;
        self.playing
    }

    fn seek(&mut self, position_ms: u64) {
        if let Some(t) = self.current() {
            let limit = t.duration_ms.saturating_sub(500);
            self.position_ms = position_ms.min(limit);
        }
    }

    /// 推进播放进度，处理曲目结束（单曲循环 / 列表循环 / 停止）。
    fn tick(&mut self, dt: u64, rng: &mut u64) {
        if !self.playing {
            return;
        }
        let duration = match self.current() {
            Some(t) => t.duration_ms,
            None => return,
        };
        if duration == 0 {
            return;
        }
        self.position_ms += dt;
        if self.position_ms < duration {
            return;
        }
        // 曲目结束：把超出部分的时长顺延到下一曲，避免每首歌损失一次 tick 的进度。
        let overshoot = self.position_ms - duration;
        match self.repeat {
            RepeatMode::One => self.position_ms = overshoot % duration,
            _ => {
                let len = self.tracks.len();
                let next = if self.shuffle {
                    (next_rand(rng) as usize) % len.max(1)
                } else {
                    self.index + 1
                };
                if next < len {
                    self.index = next;
                    self.position_ms = overshoot;
                } else if self.repeat == RepeatMode::All {
                    self.index = 0;
                    self.position_ms = overshoot;
                } else {
                    self.position_ms = duration;
                    self.playing = false;
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
struct BtDevice {
    name: &'static str,
    kind: &'static str,
}

#[derive(Debug, Clone)]
struct Bluetooth {
    connected: bool,
    device: &'static str,
    devices: Vec<BtDevice>,
    player: Player,
}

impl Bluetooth {
    fn new() -> Self {
        let mut player = Player::new(bt_tracks());
        player.playing = true;
        Self {
            connected: true,
            device: "iPhone 15 Pro",
            devices: vec![
                BtDevice { name: "iPhone 15 Pro", kind: "phone" },
                BtDevice { name: "HUAWEI P60", kind: "phone" },
                BtDevice { name: "SoundCore 3", kind: "speaker" },
            ],
            player,
        }
    }
}

#[derive(Debug, Clone)]
struct Aux {
    gain: u8,
    /// 模拟输入电平（0..=100），由服务端按增益与抖动实时生成。
    level: u8,
}

// ---------------------------------------------------------------------------
// 演示曲库
// ---------------------------------------------------------------------------

fn usb_tracks() -> Vec<Track> {
    vec![
        Track { title: "夜空中最亮的星", artist: "逃跑计划", album: "世界", duration_ms: 252_000 },
        Track { title: "平凡之路", artist: "朴树", album: "猎户星座", duration_ms: 303_000 },
        Track { title: "晴天", artist: "周杰伦", album: "叶惠美", duration_ms: 269_000 },
        Track { title: "海阔天空", artist: "Beyond", album: "乐与怒", duration_ms: 326_000 },
        Track { title: "起风了", artist: "买辣椒也用券", album: "起风了", duration_ms: 325_000 },
        Track { title: "成都", artist: "赵雷", album: "无法长大", duration_ms: 329_000 },
        Track { title: "孤勇者", artist: "陈奕迅", album: "孤勇者", duration_ms: 257_000 },
        Track { title: "后来", artist: "刘若英", album: "我等你", duration_ms: 342_000 },
        Track { title: "光辉岁月", artist: "Beyond", album: "命运派对", duration_ms: 300_000 },
        Track { title: "稻香", artist: "周杰伦", album: "魔杰座", duration_ms: 223_000 },
    ]
}

fn ipod_tracks() -> Vec<Track> {
    vec![
        Track { title: "Hotel California", artist: "Eagles", album: "Hotel California", duration_ms: 391_000 },
        Track { title: "Shape of You", artist: "Ed Sheeran", album: "÷", duration_ms: 234_000 },
        Track { title: "Rolling in the Deep", artist: "Adele", album: "21", duration_ms: 228_000 },
        Track { title: "Vincent", artist: "Don McLean", album: "American Pie", duration_ms: 240_000 },
        Track { title: "月亮代表我的心", artist: "邓丽君", album: "岛国之情歌", duration_ms: 207_000 },
        Track { title: "江南", artist: "林俊杰", album: "第二天堂", duration_ms: 268_000 },
        Track { title: "七里香", artist: "周杰伦", album: "七里香", duration_ms: 299_000 },
        Track { title: "传奇", artist: "王菲", album: "传奇", duration_ms: 268_000 },
        Track { title: "Blowing in the Wind", artist: "Bob Dylan", album: "Freewheelin'", duration_ms: 163_000 },
        Track { title: "你的答案", artist: "阿冗", album: "你的答案", duration_ms: 222_000 },
        Track { title: "慢慢喜欢你", artist: "莫文蔚", album: "我们在中场相遇", duration_ms: 232_000 },
        Track { title: "Love Story", artist: "Taylor Swift", album: "Fearless", duration_ms: 236_000 },
    ]
}

fn bt_tracks() -> Vec<Track> {
    vec![
        Track { title: "如愿", artist: "王菲", album: "如愿", duration_ms: 262_000 },
        Track { title: "孤勇者", artist: "陈奕迅", album: "孤勇者", duration_ms: 257_000 },
        Track { title: "Someone Like You", artist: "Adele", album: "21", duration_ms: 285_000 },
        Track { title: "富士山下", artist: "陈奕迅", album: "What's Going On…?", duration_ms: 259_000 },
        Track { title: "告白气球", artist: "周杰伦", album: "周杰伦的床边故事", duration_ms: 215_000 },
    ]
}

// ---------------------------------------------------------------------------
// 导航（离线模拟的高德地图数据）
// ---------------------------------------------------------------------------

/// 路线顶点，单位米：x 向东、y 向南，车辆当前位置为原点。
#[derive(Debug, Clone, Copy)]
struct RoutePoint {
    x: f32,
    y: f32,
}

/// 内置目的地。里程直接由路线几何累加得出，不另外手工维护一套数字。
struct DestDef {
    name: &'static str,
    category: &'static str,
    address: &'static str,
    points: &'static [RoutePoint],
    /// 每段路线的指引语，数量恒为 `points.len() - 1`。
    steps: &'static [&'static str],
}

const DESTS: [DestDef; 4] = [
    DestDef {
        name: "城市音乐厅",
        category: "文化场馆",
        address: "黄浦区 福州路 128 号",
        points: &[
            RoutePoint { x: 0.0, y: 0.0 },
            RoutePoint { x: 0.0, y: -520.0 },
            RoutePoint { x: 640.0, y: -520.0 },
            RoutePoint { x: 640.0, y: -1180.0 },
            RoutePoint { x: 1180.0, y: -1180.0 },
        ],
        steps: &[
            "沿建国西路向北行驶",
            "前方路口右转进入延安高架路",
            "沿高架路继续行驶，保持左侧车道",
            "右转驶出高架，前往音乐厅地下停车场",
        ],
    },
    DestDef {
        name: "虹桥交通枢纽",
        category: "交通枢纽",
        address: "闵行区 申贵路 1500 号",
        points: &[
            RoutePoint { x: 0.0, y: 0.0 },
            RoutePoint { x: -360.0, y: 0.0 },
            RoutePoint { x: -360.0, y: -460.0 },
            RoutePoint { x: -980.0, y: -460.0 },
            RoutePoint { x: -980.0, y: -980.0 },
            RoutePoint { x: -1500.0, y: -980.0 },
        ],
        steps: &[
            "沿中山南一路向西行驶",
            "前方路口右转向北进入宛平南路",
            "沿宛平南路直行，穿过两个路口",
            "左转进入虹桥路",
            "沿虹桥路行驶至枢纽 P2 入口",
        ],
    },
    DestDef {
        name: "滨江花园 · 家",
        category: "住宅小区",
        address: "徐汇区 滨江大道 88 弄",
        points: &[
            RoutePoint { x: 0.0, y: 0.0 },
            RoutePoint { x: 0.0, y: 380.0 },
            RoutePoint { x: 520.0, y: 380.0 },
            RoutePoint { x: 520.0, y: 860.0 },
            RoutePoint { x: 900.0, y: 860.0 },
        ],
        steps: &[
            "沿小区支路向南行驶",
            "路口左转进入滨江大道",
            "沿滨江大道行驶，注意右侧非机动车道",
            "右转进入滨江花园南门",
        ],
    },
    DestDef {
        name: "西湖景区停车场",
        category: "景区停车场",
        address: "西湖区 南山路 1 号",
        points: &[
            RoutePoint { x: 0.0, y: 0.0 },
            RoutePoint { x: 0.0, y: -700.0 },
            RoutePoint { x: -700.0, y: -700.0 },
            RoutePoint { x: -700.0, y: -1500.0 },
            RoutePoint { x: -1300.0, y: -1500.0 },
            RoutePoint { x: -1300.0, y: -2100.0 },
        ],
        steps: &[
            "沿延安高架路向北行驶",
            "左转进入沪青平公路",
            "沿沪青平公路直行，途经收费站",
            "右转进入景区环湖路",
            "沿环湖路行驶至北山街停车场",
        ],
    },
];

fn seg_len(a: RoutePoint, b: RoutePoint) -> f32 {
    ((b.x - a.x).powi(2) + (b.y - a.y).powi(2)).sqrt()
}

/// 每个顶点处的累计里程，首项恒为 0。
fn cumulative(points: &[RoutePoint]) -> Vec<f32> {
    let mut acc = 0.0;
    let mut out = Vec::with_capacity(points.len());
    out.push(0.0);
    for pair in points.windows(2) {
        acc += seg_len(pair[0], pair[1]);
        out.push(acc);
    }
    out
}

fn fmt_dist(m: f32) -> String {
    let m = m.max(0.0);
    if m < 1000.0 {
        format!("{:.0} 米", m)
    } else {
        format!("{:.1} 公里", m / 1000.0)
    }
}

/// 按平均车速把剩余里程折算成到达时间。
fn eta_of(remaining_m: f32) -> (String, u32) {
    let minutes = (remaining_m / (NAV_AVG_KMH * 1000.0 / 3600.0) / 60.0)
        .round()
        .max(1.0) as u32;
    let text = if minutes < 60 {
        format!("{minutes} 分钟")
    } else {
        format!("{} 小时 {} 分", minutes / 60, minutes % 60)
    };
    (text, minutes)
}

#[derive(Debug, Clone)]
struct Nav {
    dest: usize,
    /// 已行驶里程（米），是路线进度的唯一真值。
    traveled: f32,
    speed: u16,
    navigating: bool,
    zoom: u8,
}

impl Nav {
    fn new() -> Self {
        Self {
            dest: 0,
            traveled: 0.0,
            speed: 42,
            navigating: true,
            zoom: 1,
        }
    }

    fn route(&self) -> &'static DestDef {
        &DESTS[self.dest]
    }

    fn cum(&self) -> Vec<f32> {
        cumulative(self.route().points)
    }

    fn total(&self) -> f32 {
        *self.cum().last().unwrap_or(&0.0)
    }

    fn remaining(&self) -> f32 {
        (self.total() - self.traveled).max(0.0)
    }

    fn arrived(&self) -> bool {
        self.remaining() <= 0.5
    }

    /// 当前所处的路段序号（0 起）。
    fn step_index(&self, cum: &[f32]) -> usize {
        match cum.iter().position(|end| self.traveled < *end) {
            Some(i) => i.saturating_sub(1),
            None => cum.len().saturating_sub(2),
        }
    }

    fn step_text(&self) -> &'static str {
        let cum = self.cum();
        let index = self.step_index(&cum);
        self.route().steps.get(index).copied().unwrap_or("继续行驶")
    }

    /// 客户端逐帧插值用的位置增长率（米/秒，已含演示倍率）。
    fn advance_mps(&self) -> f32 {
        if self.navigating {
            self.speed as f32 / 3.6 * NAV_TIME_SCALE
        } else {
            0.0
        }
    }

    fn tick(&mut self, dt_ms: u64, rng: &mut u64) {
        let jitter = (next_rand(rng) % 21) as i32 - 10;
        self.speed = (46 + jitter).clamp(26, 72) as u16;
        if !self.navigating {
            return;
        }
        let total = self.total();
        let advance = self.speed as f32 / 3.6 * (dt_ms as f32 / 1000.0) * NAV_TIME_SCALE;
        self.traveled = (self.traveled + advance).min(total);
        if self.traveled >= total {
            self.navigating = false;
        }
    }
}

// ---------------------------------------------------------------------------
// 应用状态
// ---------------------------------------------------------------------------

/// 收音机串口链路自身的运行状况。
///
/// 与"收音机有没有信号"是两件不同的事：链路在线但停在两个电台之间的频点，
/// 是完全正常的状态，不该被当成掉线。
#[derive(Debug, Clone)]
struct Link {
    /// 端口名，空串表示本次运行没启用串口（`--no-serial` 或单元测试）
    port: String,
    baud: u32,
    /// 已打开且未超时未收到帧
    online: bool,
    /// 串口本身是否通着（收到过 `Online` 且没收到过 `Offline`）。
    /// 与 `online` 拆开才有意义：端口通着但没帧 = 模块静默，该探测；
    /// 端口断了 = 等串口线程自己重开，探测只会往队列里堆废帧。
    port_open: bool,
    last_rx: Option<Instant>,
    /// 下一次保活探测的最早时刻。每次收发都往后推，避免刚连上又重复 QUERY。
    probe_after: Option<Instant>,
    /// 连续多少次探测没人应答。收到任何一帧就归零。
    missed_probes: u8,
    /// 模块自报的型号 / 固件版本
    module: String,
    frames: u64,
    /// 帧级异常计数：校验和不过、消息号不认识、字段非法都算在这里
    faults: u64,
    /// 列表是否正在接收中（`LIST_SYNC(BEGIN)` 已到、`END` 未到）
    syncing_stations: bool,
    syncing_presets: bool,
}

impl Link {
    fn new() -> Self {
        Self {
            port: String::new(),
            baud: 0,
            online: false,
            port_open: false,
            probe_after: None,
            missed_probes: 0,
            last_rx: None,
            module: String::new(),
            frames: 0,
            faults: 0,
            syncing_stations: false,
            syncing_presets: false,
        }
    }
}

struct AppState {
    source: Source,
    /// 当前音量，**以模块上报为准**（`STATUS.volume`）。
    volume: u8,
    /// 最近一次请求但尚未被任何上报覆盖的音量值。
    ///
    /// 只用来给连点的 `volume_step` 当基准：上报是异步的，若每次都拿旧的
    /// `volume` 算，连按五次 +1 只会 +1。任何一帧上报到达即清空。
    volume_want: Option<u8>,
    muted: bool,
    notice: String,
    radio: Radio,
    usb: Player,
    ipod: Player,
    bt: Bluetooth,
    aux: Aux,
    nav: Nav,
    revision: u64,
    started: Instant,
    rng: u64,
    events: VecDeque<String>,
    /// 待下发给收音模块的完整帧。`None` 表示没启用串口：
    /// 单元测试和 `--no-serial` 都走这条路，此时所有收音机指令只记 log 不外发。
    radio_tx: Option<mpsc::Sender<Vec<u8>>>,
    /// 下行指令序号，只在 `push_cmd` 里自增。
    ///
    /// 不复用 `revision`：`revision` 是"主机指令版本"语义（README 与前端 `tRev` 都按此用），
    /// 对所有指令无条件 +1；拿它当 seq 会让 Ping、导航这类与收音机无关的指令也占号，
    /// 模块 ACK 里就会出现对不上号的空洞。
    seq: u8,
    link: Link,
    /// `LIST_SYNC(BEGIN)` 到 `END` 之间的暂存区，`END` 到达才整块替换生效列表，
    /// 避免半截列表把 UI 闪成空。
    staging_stations: Vec<Station>,
    staging_presets: Vec<Preset>,
}

impl AppState {
    fn new() -> Self {
        let mut state = Self {
            source: Source::Radio,
            volume: 22,
            volume_want: None,
            muted: false,
            notice: String::from("系统就绪 · 等待操作"),
            radio: Radio::new(),
            usb: Player::new(usb_tracks()),
            ipod: Player::new(ipod_tracks()),
            bt: Bluetooth::new(),
            aux: Aux { gain: 55, level: 0 },
            nav: Nav::new(),
            revision: 0,
            started: Instant::now(),
            rng: 0x2545_F491_4F6C_DD1D,
            events: VecDeque::new(),
            radio_tx: None,
            seq: 0,
            link: Link::new(),
            staging_stations: Vec::new(),
            staging_presets: Vec::new(),
        };
        state.log("主机启动完成，默认进入收音机");
        state
    }

    fn log(&mut self, msg: impl Into<String>) {
        let msg = msg.into();
        self.notice = msg.clone();
        self.events.push_back(msg);
        while self.events.len() > 6 {
            self.events.pop_front();
        }
    }

    // -- 收音机串口链路 ----------------------------------------------------

    /// 把串口句柄接进状态机。由 `main()` 在端口打开成功后调用；
    /// 单元测试与 `--no-serial` 不调用它，`radio_tx` 保持 `None`。
    fn attach_link(&mut self, tx: mpsc::Sender<Vec<u8>>, port: String, baud: u32) {
        self.radio_tx = Some(tx);
        self.link.port = port;
        self.link.baud = baud;
    }

    fn next_seq(&mut self) -> u8 {
        let seq = self.seq;
        self.seq = self.seq.wrapping_add(1);
        seq
    }

    /// 把一条命令排进待下发队列。
    ///
    /// 借用要点：`seq` 先取出（`&mut self` 的借用在语句结束就还掉），帧在局部变量里生成，
    /// 最后只共享借用 `self.radio_tx` 这一个字段。写成一行
    /// `self.radio_tx.send(cmd.frame(self.next_seq()))` 会同时持有字段借用和可变借用，过不了借用检查。
    fn push_cmd(&mut self, cmd: DownCmd) -> Result<String, String> {
        let seq = self.next_seq();
        let frame = cmd.frame(seq).map_err(|error| error.to_string())?;
        let Some(tx) = &self.radio_tx else {
            return Err("收音机串口未启用".to_string());
        };
        match tx.try_send(frame) {
            Ok(()) => Ok(format!("{} #{seq}", cmd.name())),
            // 队列满说明串口线程正卡在重连等待里。指令都是"最后态"语义
            // （最后一次调谐/音量才有效），丢这条比攒一堆积压、重连后突然执行
            // 一条过期调谐要好。
            Err(mpsc::error::TrySendError::Full(_)) => Err("串口指令队列已满".to_string()),
            Err(mpsc::error::TrySendError::Closed(_)) => Err("串口线程已退出".to_string()),
        }
    }

    /// 下发收音机指令并给出一条回执提示。
    ///
    /// 注意提示文案里**不能引用当前频率/台名**：指令刚下发、模块还没上报，
    /// 此刻读 `self.radio.freq` 拿到的是上一条指令的旧值，写进提示就是骗人。
    fn send_radio(&mut self, action: &str, cmd: DownCmd) {
        match self.push_cmd(cmd) {
            Ok(tag) => self.log(format!("{action}（已下发 {tag}）")),
            Err(reason) => self.log(format!("{action} 未下发：{reason}")),
        }
    }

    /// 请求把音量设为 `value`。
    ///
    /// 音量跟频率、台名一样是**模块说了算**：这里只下发指令，界面上的数字要等
    /// `STATUS` 回来才变。模块可能因为功放限幅只接受一半，也可能直接被实体旋钮
    /// 抢先改过，本机自说自话地跳一个数字过去是骗人。
    ///
    /// 但"问不到人"的时候不能把音量条冻死，所以有两条回落：
    /// 没启用串口（`--no-serial`、单元测试），或者模块已判离线。这两种情况下
    /// 直接本地生效 —— 频率可以显示 `--.-`，音量条却没有合法的"未知"态可画。
    fn request_volume(&mut self, value: u8) {
        let value = value.min(VOLUME_MAX);
        if self.radio_tx.is_none() {
            self.volume = value;
            self.volume_want = None;
            self.log(format!("音量 {value}"));
            return;
        }
        if !self.link.online {
            self.volume = value;
            self.volume_want = None;
            // 指令照发：模块可能只是沉默而非损坏，回来时会应用这一条；
            // 真断了就会在重连时和其余积压一起丢掉，不会突然执行。
            let _ = self.push_cmd(DownCmd::SetVolume { value });
            self.log(format!("音量 {value}（模块离线，本机生效）"));
            return;
        }
        match self.push_cmd(DownCmd::SetVolume { value }) {
            Ok(tag) => {
                // 记下请求值给连点的 volume_step 当基准（见 volume_want 注释）
                self.volume_want = Some(value);
                self.log(format!("音量请求 {value}（已下发 {tag}）"));
            }
            // 队列满 / 串口线程退出：和离线同理，宁可本机生效也别让音量条失灵
            Err(reason) => {
                self.volume = value;
                self.log(format!("音量 {value} 未下发（{reason}），本机生效"));
            }
        }
    }

    fn mirror_mute(&mut self) {
        if self.radio_tx.is_none() {
            return;
        }
        let muted = self.muted;
        if let Err(reason) = self.push_cmd(DownCmd::SetMute { muted }) {
            self.log(format!("静音状态未同步给模块：{reason}"));
        }
    }

    /// 应用一条链路事件。
    ///
    /// 这里**不动 `revision`**：`revision` 的语义是"主机指令版本"，只在 `apply()` 里自增；
    /// 上报帧是模块的主动行为，不该伪装成主机下过的一条指令。链路活跃度由
    /// `link.frames` / `radio.online` 表达。
    fn apply_up(&mut self, event: LinkEvent) {
        match event {
            LinkEvent::Online { port, baud } => {
                self.link.online = true;
                self.link.port_open = true;
                self.link.port = port.clone();
                self.link.baud = baud;
                // 静默计时从连接这一刻起算：模块若一直不吭声，两秒后就该判离线，
                // 不能让 last_rx 停在 None 上永远不超时。
                self.link.last_rx = Some(Instant::now());
                // 下面两条 QUERY 就算本次的探测，别紧接着再发第三条。
                self.link.probe_after = Some(Instant::now());
                self.log(format!("收音模块已连接 · {port} @{baud}"));
                // 主动拉一次初态：只在变化时上报的模块不会自己把首屏填满。
                self.send_radio("请求模块上报当前状态", DownCmd::QueryStatus);
                self.send_radio("请求模块上报电台列表", DownCmd::QueryList);
            }
            LinkEvent::Offline { reason } => {
                self.link.online = false;
                // 端口断了就别探测了：串口线程自己会按 RECONNECT_DELAY 重开，
                // 此时往队列里塞 QUERY，重连成功时又整批丢掉，纯属刷屏。
                self.link.port_open = false;
                self.log(format!("收音模块连接中断：{reason}"));
            }
            LinkEvent::Fault(detail) => {
                self.link.faults += 1;
                self.log(format!("收音模块数据异常：{detail}"));
            }
            LinkEvent::Up(msg) => self.apply_up_msg(msg),
        }
    }

    /// 应用一条已解码的上报消息。所有字段都做防御式校验：脏数据宁可丢弃并计数，
    /// 也不要让它把 UI 变成一个看起来可信、其实是错的电台。
    fn apply_up_msg(&mut self, msg: UpMsg) {
        self.link.frames += 1;
        self.link.last_rx = Some(Instant::now());
        self.link.probe_after = Some(Instant::now());
        // 有人答话，之前的沉默就不算数了
        self.link.missed_probes = 0;
        // 静默之后又收到帧，说明是保活探测把模块叫回来了。端口从没断过，
        // 所以不会重走 `Online` 分支，这里补拉一次列表 —— 模块若中途重启过，
        // 主机手里那份电台表已经是上一个模块的了。
        let recovered = !self.link.online && self.link.port_open;
        self.link.online = true;
        if recovered {
            self.log("收音模块恢复上报");
            let _ = self.push_cmd(DownCmd::QueryList);
        }

        match msg {
            UpMsg::Status(status) => {
                let Some(band) = Band::from_wire(status.band) else {
                    self.link.faults += 1;
                    self.log(format!("收音模块上报未知波段 0x{:02X}，已丢弃", status.band));
                    return;
                };
                self.radio.band = band;
                self.radio.freq = band.clamp_freq(freq_from_wire(status.band, status.freq_raw));
                self.radio.signal = status.signal.min(100);
                // 音量以模块为准：实体旋钮、方向盘按键、功放限幅都在它那边发生，
                // 主机只有"请求"的份。请求值一旦被任何上报越过就作废，
                // 免得一次被拒绝的请求永久影响后续 ±。
                self.volume = status.volume.min(VOLUME_MAX);
                self.volume_want = None;
                self.radio.stereo = status.stereo && band == Band::Fm;
                self.radio.has_signal = status.locked;
                self.radio.rds_valid = status.rds_valid;
                self.radio.playing = status.playing;
                self.radio.reported = true;
            }

            UpMsg::StationName(name) => {
                self.radio.station = name;
            }

            UpMsg::RadioText(text) => {
                // 先判空再移动：`text` 在下一行就被 rds 拿走了
                self.radio.rds_valid = !text.is_empty();
                self.radio.rds = text;
            }

            UpMsg::Station {
                band: code,
                freq_raw,
                name,
            } => {
                let Some(band) = Band::from_wire(code) else {
                    self.link.faults += 1;
                    self.log(format!("电台列表条目含未知波段 0x{code:02X}，已丢弃"));
                    return;
                };
                let station = Station {
                    band,
                    freq: band.clamp_freq(freq_from_wire(code, freq_raw)),
                    name,
                };
                if self.link.syncing_stations {
                    self.staging_stations.push(station);
                } else {
                    self.radio.put_station(station);
                }
            }

            UpMsg::Preset {
                slot,
                band: code,
                freq_raw,
                label,
            } => {
                if slot == 0 || slot > PRESET_MAX {
                    self.link.faults += 1;
                    self.log(format!("收音模块上报非法预设槽位 {slot}，已丢弃"));
                    return;
                }
                let Some(band) = Band::from_wire(code) else {
                    self.link.faults += 1;
                    self.log(format!("预设 P{slot} 含未知波段 0x{code:02X}，已丢弃"));
                    return;
                };
                let preset = Preset {
                    slot: slot as usize,
                    band,
                    freq: band.clamp_freq(freq_from_wire(code, freq_raw)),
                    label,
                };
                if self.link.syncing_presets {
                    self.staging_presets.push(preset);
                } else {
                    self.radio.put_preset(preset);
                }
            }

            UpMsg::ListSync {
                begin,
                stations,
                presets,
            } => {
                if begin {
                    // BEGIN 只清暂存区，生效列表原样留着，END 才整块替换 ——
                    // 否则重传瞬间 UI 会闪成空列表。
                    if stations {
                        self.staging_stations.clear();
                        self.link.syncing_stations = true;
                    }
                    if presets {
                        self.staging_presets.clear();
                        self.link.syncing_presets = true;
                    }
                } else {
                    if stations {
                        self.radio.stations = std::mem::take(&mut self.staging_stations);
                        self.link.syncing_stations = false;
                    }
                    if presets {
                        self.radio.presets = std::mem::take(&mut self.staging_presets);
                        self.radio.presets.sort_by_key(|p| p.slot);
                        self.link.syncing_presets = false;
                    }
                    self.log(format!(
                        "电台列表已更新 · {} 个电台 / {} 个预设",
                        self.radio.stations.len(),
                        self.radio.presets.len()
                    ));
                }
            }

            UpMsg::Ack { seq, cmd, ok } => {
                let result = if ok { "已接受" } else { "被拒绝" };
                self.log(format!(
                    "模块回执 {} #{seq} · {result}",
                    radio_link::down_cmd_name(cmd)
                ));
            }

            UpMsg::ModuleInfo(info) => {
                self.log(format!("收音模块 · {info}"));
                self.link.module = info;
            }
        }
    }

    /// 对当前音源的播放器切歌，返回新曲目标题。
    ///
    /// 这里先把 `rng` 拷出来再用，避免 `media_mut()` 与 `&mut self.rng`
    /// 同时对 `self` 产生可变借用。
    fn bump_current(&mut self, forward: bool) -> Option<&'static str> {
        let mut rng = self.rng;
        let title = match self.media_mut() {
            Some(player) => {
                player.bump(forward, &mut rng);
                player.current().map(|track| track.title)
            }
            None => None,
        };
        self.rng = rng;
        title
    }

    /// 切换目的地（上一曲 / 下一曲键位在导航下的含义），重新规划并从头开始。
    fn switch_destination(&mut self, forward: bool) {
        let count = DESTS.len();
        self.nav.dest = if forward {
            (self.nav.dest + 1) % count
        } else {
            (self.nav.dest + count - 1) % count
        };
        self.nav.traveled = 0.0;
        self.nav.navigating = true;
        let name = self.nav.route().name;
        self.log(format!("重新规划路线 → {name}"));
    }

    /// 当前音源对应的播放器（收音机 / AUX / 导航返回 None）。
    fn media_mut(&mut self) -> Option<&mut Player> {
        match self.source {
            Source::Usb => Some(&mut self.usb),
            Source::Ipod => Some(&mut self.ipod),
            Source::Bluetooth => {
                if self.bt.connected {
                    Some(&mut self.bt.player)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    fn tick(&mut self, dt: u64) {
        let source = self.source;
        match source {
            // 收音机不再由主机自己抖信号强度：全部数值都是模块上报的镜像。
            Source::Radio => {}
            Source::Usb => Player::tick(&mut self.usb, dt, &mut self.rng),
            Source::Ipod => Player::tick(&mut self.ipod, dt, &mut self.rng),
            Source::Bluetooth => {
                if self.bt.connected {
                    Player::tick(&mut self.bt.player, dt, &mut self.rng);
                }
            }
            Source::Aux => {
                // 模拟线路电平：随增益抬升，并叠加抖动模拟音乐起伏。
                let base = (self.aux.gain as i32 * 3) / 4;
                let jitter = (next_rand(&mut self.rng) % 24) as i32;
                self.aux.level = (base + jitter - 7).clamp(0, 100) as u8;
            }
            Source::Navigation => self.nav.tick(dt, &mut self.rng),
        }

        // 链路静默判定与当前音源无关：模块连着的时候一直在上报，
        // 静默超过阈值就是断了（拔线、模块死机、对端模拟器退出），
        // 哪怕此刻听的是 USB 也该把收音机页转成离线。
        let stale = self
            .link
            .last_rx
            .is_some_and(|at| at.elapsed().as_millis() as u64 > RADIO_LINK_STALE_MS);
        // 没句柄（`--no-serial` / 单元测试）或端口本身断了（串口线程会自己重开）时
        // 探测不了，那就维持老行为：超时即离线。
        let can_probe = self.radio_tx.is_some() && self.link.port_open;
        let probe_due = self
            .link
            .probe_after
            .is_none_or(|at| at.elapsed().as_millis() as u64 >= RADIO_LINK_PROBE_MS);
        if stale && self.link.online {
            if !can_probe {
                self.link.online = false;
                self.link.missed_probes = 0;
                self.log("收音模块静默超时，判定为离线");
            } else if probe_due && self.link.missed_probes >= RADIO_LINK_PROBE_MAX_MISSED {
                // 连探两次都没人应，才认定真断了
                self.link.online = false;
                self.link.missed_probes = 0;
                self.log("收音模块静默超时，判定为离线");
            } else if probe_due {
                self.link.missed_probes += 1;
                self.link.probe_after = Some(Instant::now());
                let _ = self.push_cmd(DownCmd::QueryStatus);
            }
            // 还没到补探时间就先维持在线，别急着下结论
        } else if !self.link.online && can_probe {
            // 判完离线也别彻底撒手：模块被人拔了又插回来时不会有任何事件通知主机，
            // 只能靠周期性拉才认得回来。
            let due = self
                .link
                .probe_after
                .is_none_or(|at| at.elapsed().as_millis() as u64 >= RADIO_LINK_RESUME_MS);
            if due {
                self.link.probe_after = Some(Instant::now());
                let _ = self.push_cmd(DownCmd::QueryStatus);
            }
        }
    }

    // -- 指令处理 ----------------------------------------------------------

    fn apply(&mut self, command: Command) {
        let source = self.source;
        match command {
            Command::SelectSource { source: next } => {
                self.source = next;
                match next {
                    Source::Usb if !self.usb.tracks.is_empty() => self.usb.playing = true,
                    Source::Ipod if !self.ipod.tracks.is_empty() => self.ipod.playing = true,
                    Source::Bluetooth if self.bt.connected => self.bt.player.playing = true,
                    Source::Navigation => {
                        if self.nav.arrived() {
                            self.nav.traveled = 0.0;
                        }
                        self.nav.navigating = true;
                    }
                    _ => {}
                }
                if next == Source::Bluetooth && !self.bt.connected {
                    self.log("蓝牙未连接，请先在右侧选择设备");
                } else if next == Source::Navigation {
                    let name = self.nav.route().name;
                    self.log(format!("导航：前往 {name}"));
                } else {
                    self.log(format!("已切换到 {}", next.label()));
                }
            }

            Command::PlayPause => match source {
                Source::Radio => self.log("收音机为实时广播，无法暂停"),
                Source::Aux => self.log("AUX 为外部模拟输入，播放由外部设备控制"),
                Source::Navigation => {
                    if self.nav.arrived() {
                        self.nav.traveled = 0.0;
                        self.nav.navigating = true;
                        self.log("重新开始导航");
                    } else {
                        self.nav.navigating = !self.nav.navigating;
                        self.log(if self.nav.navigating { "继续导航" } else { "导航已暂停" });
                    }
                }
                _ => {
                    if let Some(player) = self.media_mut() {
                        let playing = player.toggle();
                        self.log(if playing { "继续播放" } else { "已暂停" });
                    } else {
                        self.log("当前音源不可用");
                    }
                }
            },

            Command::Next => match source {
                Source::Radio => {
                    // 搜台由模块执行：主机只发方向，不猜结果频率。
                    self.send_radio("向上搜台", DownCmd::Seek { forward: true });
                }
                Source::Navigation => self.switch_destination(true),
                _ => match self.bump_current(true) {
                    Some(title) => self.log(format!("下一曲：{title}")),
                    None => self.log("当前音源没有可播放曲目"),
                },
            },

            Command::Prev => match source {
                Source::Radio => {
                    self.send_radio("向下搜台", DownCmd::Seek { forward: false });
                }
                Source::Navigation => self.switch_destination(false),
                _ => match self.bump_current(false) {
                    Some(title) => self.log(format!("上一曲：{title}")),
                    None => self.log("当前音源没有可播放曲目"),
                },
            },

            Command::Seek { position_ms } => {
                if let Some(player) = self.media_mut() {
                    player.seek(position_ms);
                    let text = fmt_ms(player.position_ms);
                    self.log(format!("定位到 {text}"));
                } else {
                    self.log("当前音源不支持进度定位");
                }
            }

            Command::SetVolume { value } => {
                // 静音是主机侧的全局概念（对六个音源都成立，模块只管收音机那一路），
                // 所以它仍由主机翻，只是顺带告知模块；音量则反过来，以模块上报为准。
                if value.min(VOLUME_MAX) > 0 && self.muted {
                    self.muted = false;
                    self.mirror_mute();
                }
                self.request_volume(value);
            }

            Command::VolumeStep { delta } => {
                // 基准取"最后一次请求的值"而非上报值：连点 ± 时上一次的上报
                // 往往还没回来，全按旧值算的话五连点只等于 +1。
                let base = self.volume_want.unwrap_or(self.volume) as i16;
                let value = (base + delta as i16).clamp(0, VOLUME_MAX as i16) as u8;
                if value > 0 && self.muted {
                    self.muted = false;
                    self.mirror_mute();
                }
                self.request_volume(value);
            }

            Command::ToggleMute => {
                self.muted = !self.muted;
                self.log(if self.muted { "已静音" } else { "取消静音" });
                self.mirror_mute();
            }

            Command::SetMute { value } => {
                self.muted = value;
                self.log(if value { "已静音" } else { "取消静音" });
                self.mirror_mute();
            }

            Command::SetBand { band } => {
                if band == self.radio.band {
                    // 已经在该波段：不发无谓的帧，但仍算一次交互，revision 照加。
                    // （这里原先是个 `return`，会连带跳过函数末尾的 revision 自增。）
                    self.log(format!("已在 {} 波段", band.label()));
                } else {
                    let action = format!("切换到 {} 波段", band.label());
                    self.send_radio(&action, DownCmd::SetBand { band: band.to_wire() });
                }
            }

            Command::Tune { direction } => {
                let forward = matches!(direction, Direction::Up);
                self.send_radio(
                    if forward { "向上步进调谐" } else { "向下步进调谐" },
                    DownCmd::TuneStep { forward },
                );
            }

            Command::SeekStation { direction } => {
                let forward = matches!(direction, Direction::Up);
                self.send_radio(
                    if forward { "向上搜台" } else { "向下搜台" },
                    DownCmd::Seek { forward },
                );
            }

            Command::SelectPreset { slot } => {
                // 槽位是否真的存了东西由模块判定并回执；主机只管范围合法。
                if slot == 0 || slot > PRESET_MAX as usize {
                    self.log(format!("预设槽位非法：{slot}（有效 1..={PRESET_MAX}）"));
                } else {
                    let action = format!("调用预设 P{slot}");
                    self.send_radio(&action, DownCmd::SelectPreset { slot: slot as u8 });
                }
            }

            Command::SelectStation { band, freq } => {
                // 频率是前端从电台列表原样带回的目标值，写进提示是诚实的；
                // 但"锁定成功"要等模块上报，这里不能提前宣布。
                let clamped = band.clamp_freq(freq);
                let action = format!("调谐到 {}", freq_text(band, clamped));
                self.send_radio(
                    &action,
                    DownCmd::SetFreq {
                        band: band.to_wire(),
                        freq: clamped,
                    },
                );
            }

            Command::SelectTrack { index } => {
                if let Some(player) = self.media_mut() {
                    player.select(index);
                    let title = player.current().map(|t| t.title).unwrap_or("—");
                    self.log(format!("播放：{title}"));
                } else {
                    self.log("当前音源没有曲目列表");
                }
            }

            Command::ToggleShuffle => {
                if let Some(player) = self.media_mut() {
                    player.shuffle = !player.shuffle;
                    let shuffle = player.shuffle;
                    self.log(if shuffle { "随机播放已开启" } else { "随机播放已关闭" });
                }
            }

            Command::CycleRepeat => {
                if let Some(player) = self.media_mut() {
                    player.repeat = player.repeat.cycle();
                    let label = player.repeat.label();
                    self.log(format!("播放模式：{label}"));
                }
            }

            Command::ConnectDevice { index } => {
                if let Some(device) = self.bt.devices.get(index) {
                    let name = device.name;
                    self.bt.connected = true;
                    self.bt.device = name;
                    self.bt.player.playing = true;
                    self.source = Source::Bluetooth;
                    self.log(format!("已连接蓝牙设备 {name}"));
                }
            }

            Command::SetAuxGain { value } => {
                self.aux.gain = value.min(100);
                self.log(format!("AUX 输入增益 {}%", self.aux.gain));
            }

            Command::SelectDestination { index } => {
                if let Some(dest) = DESTS.get(index) {
                    self.nav.dest = index;
                    self.nav.traveled = 0.0;
                    self.nav.navigating = true;
                    self.source = Source::Navigation;
                    self.log(format!("开始导航 → {} · {}", dest.name, dest.address));
                } else {
                    self.log("目的地不存在");
                }
            }

            Command::NavZoom { delta } => {
                let zoom = self.nav.zoom as i16 + delta as i16;
                self.nav.zoom = zoom.clamp(1, NAV_ZOOM_MAX as i16) as u8;
                self.log(format!("地图缩放 {}×", self.nav.zoom));
            }

            Command::Ping => self.log("pong"),
        }
        self.revision += 1;
    }

    // -- 快照 --------------------------------------------------------------

    fn view(&self) -> StateView {
        StateView {
            source: self.source,
            source_label: self.source.label(),
            volume: self.volume,
            muted: self.muted,
            notice: self.notice.clone(),
            events: self.events.iter().cloned().collect(),
            now: self.now_playing(),
            radio: self.radio_view(),
            usb: self.usb.view(),
            ipod: self.ipod.view(),
            bt: self.bt.view(),
            aux: AuxView { gain: self.aux.gain, level: self.aux.level },
            navigation: self.nav_view(),
        }
    }

    /// 收音机主标题。
    ///
    /// 要区分"模块没连上"和"连上了但没锁到台"—— 这在真车机上是两种完全不同的故障，
    /// 合成一句"无信号"会把拔了线说成是没收到电台。
    fn radio_title(&self) -> String {
        if !self.link.online {
            return String::from("收音模块未连接");
        }
        if !self.radio.station.is_empty() {
            return self.radio.station.clone();
        }
        if !self.radio.reported {
            String::from("等待模块上报")
        } else if self.radio.has_signal {
            String::from("未识别台名")
        } else {
            String::from("无信号")
        }
    }

    fn now_playing(&self) -> NowPlaying {
        match self.source {
            Source::Radio => {
                let radio = &self.radio;
                NowPlaying {
                    title: self.radio_title(),
                    artist: if radio.reported {
                        format!("{} · {}", radio.band.label(), freq_text(radio.band, radio.freq))
                    } else {
                        String::from("等待模块上报状态")
                    },
                    album: if radio.rds.is_empty() {
                        String::from("无 RDS 数据")
                    } else {
                        radio.rds.clone()
                    },
                    duration_ms: 0,
                    position_ms: 0,
                    duration_text: "LIVE".to_string(),
                    position_text: if radio.has_signal {
                        String::from("直播中")
                    } else {
                        String::from("未锁定")
                    },
                    // 输出是否开启由模块 STATUS.flags bit2 上报，主机不再猜。
                    playing: radio.playing,
                    seekable: false,
                    badge: radio.band.label(),
                }
            }
            Source::Usb => media_now(&self.usb, "USB"),
            Source::Ipod => media_now(&self.ipod, "iPod"),
            Source::Bluetooth => {
                if self.bt.connected {
                    media_now(&self.bt.player, "BT")
                } else {
                    NowPlaying {
                        title: "蓝牙未连接".to_string(),
                        artist: "在右侧设备列表中选择手机".to_string(),
                        album: "配对后可播放手机媒体库".to_string(),
                        duration_ms: 0,
                        position_ms: 0,
                        duration_text: "--:--".to_string(),
                        position_text: "--:--".to_string(),
                        playing: false,
                        seekable: false,
                        badge: "BT",
                    }
                }
            }
            Source::Aux => NowPlaying {
                title: "AUX 输入".to_string(),
                artist: "3.5mm 模拟线路 · 外部音源".to_string(),
                album: format!("输入增益 {}%", self.aux.gain),
                duration_ms: 0,
                position_ms: 0,
                duration_text: "LIVE".to_string(),
                position_text: "外部输入".to_string(),
                playing: true,
                seekable: false,
                badge: "AUX",
            },
            Source::Navigation => {
                let nav = &self.nav;
                let total = nav.total();
                let remaining = nav.remaining();
                let arrived = nav.arrived();
                let (eta, _) = eta_of(remaining);
                let step = if arrived {
                    "已到达目的地，导航结束".to_string()
                } else {
                    nav.step_text().to_string()
                };
                NowPlaying {
                    title: nav.route().name.to_string(),
                    artist: format!(
                        "剩余 {} · {}",
                        fmt_dist(remaining),
                        if arrived { "已到达".to_string() } else { format!("预计 {eta}") }
                    ),
                    album: step,
                    duration_ms: 0,
                    position_ms: 0,
                    duration_text: fmt_dist(total),
                    position_text: format!("已行驶 {}", fmt_dist(nav.traveled.min(total))),
                    playing: nav.navigating,
                    seekable: false,
                    badge: "NAV",
                }
            }
        }
    }

    fn nav_view(&self) -> NavView {
        let nav = &self.nav;
        let dest = nav.route();
        let cum = nav.cum();
        let total = *cum.last().unwrap_or(&0.0);
        let traveled = nav.traveled.min(total);
        let remaining = (total - traveled).max(0.0);
        let arrived = remaining <= 0.5;
        let active = nav.step_index(&cum);
        let (next_text, next_distance_text) = if arrived {
            ("已到达目的地", String::from("0 米"))
        } else {
            let text = dest.steps.get(active).copied().unwrap_or("继续行驶");
            (text, fmt_dist(cum[active + 1] - traveled))
        };
        let (eta_text, eta_min) = if arrived {
            (String::from("已到达"), 0)
        } else {
            eta_of(remaining)
        };

        NavView {
            destination: dest.name,
            category: dest.category,
            address: dest.address,
            zoom: nav.zoom,
            navigating: nav.navigating,
            arrived,
            progress: if total > 0.0 { traveled / total } else { 1.0 },
            total_m: total,
            traveled_m: traveled,
            advance_mps: nav.advance_mps(),
            speed_kmh: nav.speed,
            remaining_text: fmt_dist(remaining),
            traveled_text: fmt_dist(traveled),
            total_text: fmt_dist(total),
            eta_text,
            eta_min,
            next_text,
            next_distance_text,
            route: dest.points.iter().map(|p| PtView { x: p.x, y: p.y }).collect(),
            steps: dest
                .steps
                .iter()
                .enumerate()
                .map(|(i, text)| {
                    let end = cum.get(i + 1).copied().unwrap_or(total);
                    NavStepView {
                        text,
                        distance_text: fmt_dist(end - traveled),
                        passed: end <= traveled,
                        active: i == active && !arrived,
                    }
                })
                .collect(),
            destinations: DESTS
                .iter()
                .enumerate()
                .map(|(i, d)| {
                    let len = *cumulative(d.points).last().unwrap_or(&0.0);
                    DestView {
                        name: d.name,
                        category: d.category,
                        address: d.address,
                        distance_text: fmt_dist(len),
                        eta_text: eta_of(len).0,
                        active: i == nav.dest,
                    }
                })
                .collect(),
        }
    }

    fn radio_view(&self) -> RadioView {
        let radio = &self.radio;
        let link = &self.link;

        // 一条 STATUS 都没收到时显示占位符，而不是亮一个 0.0 MHz 的假频点。
        let (freq_display, freq_label) = if radio.reported {
            (
                match radio.band {
                    Band::Fm => format!("{:.1}", radio.freq),
                    Band::Am => format!("{:.0}", radio.freq),
                },
                freq_text(radio.band, radio.freq),
            )
        } else {
            (String::from("--.-"), String::from("等待模块上报"))
        };

        RadioView {
            band: radio.band,
            freq: radio.freq,
            reported: radio.reported,
            freq_display,
            freq_text: freq_label,
            unit: radio.band.unit(),
            step: radio.band.step(),
            station: self.radio_title(),
            rds: radio.rds.clone(),
            stereo: radio.stereo,
            signal: radio.signal,
            has_signal: radio.has_signal,
            rds_valid: radio.rds_valid,
            playing: radio.playing,
            online: link.online,
            loading: link.syncing_stations || link.syncing_presets,
            module: link.module.clone(),
            port: link.port.clone(),
            frames: link.frames,
            presets: radio
                .presets
                .iter()
                .map(|p| PresetView {
                    slot: p.slot,
                    label: p.label.clone(),
                    band: p.band,
                    freq: p.freq,
                    freq_text: freq_text(p.band, p.freq),
                    active: p.band == radio.band && (p.freq - radio.freq).abs() < 0.05,
                })
                .collect(),
            stations: radio
                .stations_of(radio.band)
                .into_iter()
                .map(|s| StationView {
                    name: s.name.clone(),
                    band: s.band,
                    freq: s.freq,
                    freq_text: freq_text(s.band, s.freq),
                    active: (s.freq - radio.freq).abs() < 0.05,
                })
                .collect(),
        }
    }
}

impl Bluetooth {
    fn view(&self) -> BluetoothView {
        BluetoothView {
            connected: self.connected,
            device: self.device,
            devices: self
                .devices
                .iter()
                .map(|d| BtDeviceView {
                    name: d.name,
                    kind: d.kind,
                    connected: self.connected && d.name == self.device,
                })
                .collect(),
            player: self.player.view(),
        }
    }
}

impl Player {
    fn view(&self) -> PlayerView {
        PlayerView {
            index: self.index,
            playing: self.playing,
            shuffle: self.shuffle,
            repeat: self.repeat,
            repeat_label: self.repeat.label(),
            count: self.tracks.len(),
            position_ms: self.position_ms,
            tracks: self
                .tracks
                .iter()
                .map(|t| TrackView {
                    title: t.title,
                    artist: t.artist,
                    album: t.album,
                    duration_ms: t.duration_ms,
                    duration_text: fmt_ms(t.duration_ms),
                })
                .collect(),
        }
    }
}

fn media_now(player: &Player, badge: &'static str) -> NowPlaying {
    match player.current() {
        Some(track) => NowPlaying {
            title: track.title.to_string(),
            artist: track.artist.to_string(),
            album: track.album.to_string(),
            duration_ms: track.duration_ms,
            position_ms: player.position_ms,
            duration_text: fmt_ms(track.duration_ms),
            position_text: fmt_ms(player.position_ms),
            playing: player.playing,
            seekable: true,
            badge,
        },
        None => NowPlaying {
            title: "无可用曲目".to_string(),
            artist: "请检查存储设备".to_string(),
            album: String::new(),
            duration_ms: 0,
            position_ms: 0,
            duration_text: "--:--".to_string(),
            position_text: "--:--".to_string(),
            playing: false,
            seekable: false,
            badge,
        },
    }
}

// ---------------------------------------------------------------------------
// 序列化视图
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct ServerMsg {
    #[serde(rename = "type")]
    kind: &'static str,
    revision: u64,
    clients: usize,
    uptime_ms: u64,
    state: StateView,
}

#[derive(Debug, Serialize)]
struct StateView {
    source: Source,
    source_label: &'static str,
    volume: u8,
    muted: bool,
    notice: String,
    events: Vec<String>,
    now: NowPlaying,
    radio: RadioView,
    usb: PlayerView,
    ipod: PlayerView,
    bt: BluetoothView,
    aux: AuxView,
    navigation: NavView,
}

#[derive(Debug, Serialize)]
struct NowPlaying {
    title: String,
    artist: String,
    album: String,
    duration_ms: u64,
    position_ms: u64,
    duration_text: String,
    position_text: String,
    playing: bool,
    seekable: bool,
    badge: &'static str,
}

#[derive(Debug, Serialize)]
struct RadioView {
    band: Band,
    freq: f64,
    /// 是否已收到过至少一条 STATUS；false 时前端显示占位而不是 0.0 MHz
    reported: bool,
    freq_display: String,
    freq_text: String,
    unit: &'static str,
    step: f64,
    station: String,
    rds: String,
    stereo: bool,
    signal: u8,
    /// 模块 STATUS.flags：锁定 / RDS 有效 / 输出开启
    has_signal: bool,
    rds_valid: bool,
    playing: bool,
    /// 串口链路状态。与 has_signal 分开：链路好但没锁到台是正常工况。
    online: bool,
    /// 电台或预设列表正在接收中
    loading: bool,
    module: String,
    port: String,
    /// 已收到的上报帧数，用于判断模块是不是真的在说话
    frames: u64,
    presets: Vec<PresetView>,
    stations: Vec<StationView>,
}

#[derive(Debug, Serialize)]
struct PresetView {
    slot: usize,
    /// 台名由模块上报，不再是静态字符串
    label: String,
    band: Band,
    freq: f64,
    freq_text: String,
    active: bool,
}

#[derive(Debug, Serialize)]
struct StationView {
    name: String,
    band: Band,
    freq: f64,
    freq_text: String,
    active: bool,
}

#[derive(Debug, Serialize)]
struct PlayerView {
    index: usize,
    playing: bool,
    shuffle: bool,
    repeat: RepeatMode,
    repeat_label: &'static str,
    count: usize,
    position_ms: u64,
    tracks: Vec<TrackView>,
}

#[derive(Debug, Serialize)]
struct TrackView {
    title: &'static str,
    artist: &'static str,
    album: &'static str,
    duration_ms: u64,
    duration_text: String,
}

#[derive(Debug, Serialize)]
struct BluetoothView {
    connected: bool,
    device: &'static str,
    devices: Vec<BtDeviceView>,
    #[serde(flatten)]
    player: PlayerView,
}

#[derive(Debug, Serialize)]
struct BtDeviceView {
    name: &'static str,
    kind: &'static str,
    connected: bool,
}

#[derive(Debug, Serialize)]
struct AuxView {
    gain: u8,
    level: u8,
}

#[derive(Debug, Serialize)]
struct NavView {
    destination: &'static str,
    category: &'static str,
    address: &'static str,
    zoom: u8,
    navigating: bool,
    arrived: bool,
    progress: f32,
    total_m: f32,
    traveled_m: f32,
    /// 客户端逐帧插值的增长率（米/秒）。
    advance_mps: f32,
    speed_kmh: u16,
    remaining_text: String,
    traveled_text: String,
    total_text: String,
    eta_text: String,
    eta_min: u32,
    next_text: &'static str,
    next_distance_text: String,
    route: Vec<PtView>,
    steps: Vec<NavStepView>,
    destinations: Vec<DestView>,
}

#[derive(Debug, Serialize)]
struct PtView {
    x: f32,
    y: f32,
}

#[derive(Debug, Serialize)]
struct NavStepView {
    text: &'static str,
    distance_text: String,
    passed: bool,
    active: bool,
}

#[derive(Debug, Serialize)]
struct DestView {
    name: &'static str,
    category: &'static str,
    address: &'static str,
    distance_text: String,
    eta_text: String,
    active: bool,
}

// ---------------------------------------------------------------------------
// 指令
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
enum Command {
    SelectSource { source: Source },
    PlayPause,
    Next,
    Prev,
    Seek { position_ms: u64 },
    SetVolume { value: u8 },
    VolumeStep { delta: i8 },
    ToggleMute,
    SetMute { value: bool },
    SetBand { band: Band },
    Tune { direction: Direction },
    SeekStation { direction: Direction },
    SelectPreset { slot: usize },
    SelectStation { band: Band, freq: f64 },
    SelectTrack { index: usize },
    ToggleShuffle,
    CycleRepeat,
    ConnectDevice { index: usize },
    SetAuxGain { value: u8 },
    SelectDestination { index: usize },
    NavZoom { delta: i8 },
    Ping,
}

// ---------------------------------------------------------------------------
// 应用外壳：共享状态 + 广播通道 + 在线客户端计数
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct App {
    state: Arc<Mutex<AppState>>,
    tx: broadcast::Sender<Arc<String>>,
    clients: Arc<AtomicUsize>,
}

impl App {
    fn new() -> Self {
        let (tx, _rx) = broadcast::channel(64);
        Self {
            state: Arc::new(Mutex::new(AppState::new())),
            tx,
            clients: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn snapshot(&self) -> Arc<String> {
        let state = self.state.lock().unwrap();
        let msg = ServerMsg {
            kind: "state",
            revision: state.revision,
            clients: self.clients.load(Ordering::Relaxed),
            uptime_ms: state.started.elapsed().as_millis() as u64,
            state: state.view(),
        };
        let payload = serde_json::to_string(&msg)
            .unwrap_or_else(|_| String::from(r#"{"type":"error","message":"serialize failed"}"#));
        Arc::new(payload)
    }

    /// 没有订阅者时不序列化，省掉空转开销。
    fn broadcast(&self) {
        if self.tx.receiver_count() == 0 {
            return;
        }
        let _ = self.tx.send(self.snapshot());
    }

    fn on_command(&self, command: Command) {
        {
            let mut state = self.state.lock().unwrap();
            state.apply(command);
        }
        self.broadcast();
    }

    fn on_invalid(&self, error: &str) {
        {
            let mut state = self.state.lock().unwrap();
            state.log(format!("无法识别的指令：{error}"));
        }
        self.broadcast();
    }

    /// 把已打开的串口发送端接到状态机上。
    fn attach_radio(&self, tx: mpsc::Sender<Vec<u8>>, port: String, baud: u32) {
        let mut state = self.state.lock().unwrap();
        state.attach_link(tx, port, baud);
    }

    /// 主循环：推进播放 + 应用收音模块上报 + 广播快照。
    ///
    /// 上报事件**不单独起任务抢锁**，而是在这同一次持锁里排空。这样全局只剩
    /// `spawn_ticker` 与 `on_command` 两处碰这把 `Mutex`，两处都不持锁跨 `await`，
    /// 死锁风险归零；同时保证推送频率严格是 4Hz —— 每帧上报都广播的话，
    /// 模块 5Hz 上报会把快照推送频率顶上去，`ws-probe` 的频率断言直接挂。
    /// 代价是上报到界面最多晚一个 tick（250ms），本来就是 4Hz，可接受。
    fn spawn_ticker(self, mut events: mpsc::UnboundedReceiver<LinkEvent>) {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(TICK_MS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                {
                    let mut state = self.state.lock().unwrap();
                    // 限量排空：上报风暴下不能长时间占着锁，剩下的下一轮再收。
                    for _ in 0..LINK_EVENTS_PER_TICK {
                        if let Ok(event) = events.try_recv() {
                            state.apply_up(event);
                        } else {
                            break;
                        }
                    }
                    state.tick(TICK_MS);
                }
                self.broadcast();
            }
        });
    }
}

// ---------------------------------------------------------------------------
// HTTP / WebSocket 路由
// ---------------------------------------------------------------------------

fn with_type(value: &'static str, body: &'static str) -> impl IntoResponse {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(value));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    (headers, body)
}

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn style() -> impl IntoResponse {
    with_type("text/css; charset=utf-8", STYLE_CSS)
}

async fn script() -> impl IntoResponse {
    with_type("application/javascript; charset=utf-8", APP_JS)
}

/// REST 只读快照，方便 curl / 自检。
async fn api_state(State(app): State<App>) -> impl IntoResponse {
    let payload = app.snapshot().as_str().to_string();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    (headers, payload)
}

async fn ws_handler(State(app): State<App>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, app))
}

async fn handle_socket(socket: WebSocket, app: App) {
    let (mut sink, mut stream) = socket.split();
    app.clients.fetch_add(1, Ordering::Relaxed);
    let mut rx = app.tx.subscribe();

    let first = app.snapshot();
    if sink.send(Message::Text(first.as_str().into())).await.is_err() {
        app.clients.fetch_sub(1, Ordering::Relaxed);
        return;
    }
    app.broadcast();

    // 推送任务：把广播通道里的快照写给这个连接。
    let writer = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(payload) => {
                    if sink.send(Message::Text(payload.as_str().into())).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    // 读取任务：解析客户端指令。
    while let Some(incoming) = stream.next().await {
        let message = match incoming {
            Ok(m) => m,
            Err(_) => break,
        };
        match message {
            Message::Text(text) => match serde_json::from_str::<Command>(text.as_str()) {
                Ok(command) => app.on_command(command),
                Err(error) => app.on_invalid(&error.to_string()),
            },
            Message::Close(_) => break,
            _ => {}
        }
    }

    writer.abort();
    app.clients.fetch_sub(1, Ordering::Relaxed);
    app.broadcast();
}

// ---------------------------------------------------------------------------
// 启动参数
// ---------------------------------------------------------------------------

const USAGE: &str = "\
用法：car-infotainment [选项]

  --serial <端口>   收音模块串口。Windows 形如 COM5，Linux 形如 /dev/ttyUSB0
                    （等价于环境变量 SERIAL_PORT）
  --baud <波特率>   默认 115200（等价于环境变量 SERIAL_BAUD）
  --port <端口>     HTTP 监听端口，默认 8899（等价于环境变量 PORT）
  --no-serial       不启用收音机串口，仅供开发 / CI：收音机页恒显示未连接
  --help, -h        显示本帮助

收音机的波段、频率、台名、RDS、信号强度、电台列表、预设全部来自模块上报，
主机不再自造数据。因此既没给 --serial / SERIAL_PORT、又没给 --no-serial 时，
程序直接退出。";

struct Options {
    /// `None` 表示本次运行不启用收音机串口（仅 `--no-serial`）
    serial: Option<String>,
    baud: u32,
    http_port: u16,
}

fn next_value(
    iter: &mut std::iter::Peekable<std::vec::IntoIter<String>>,
    flag: &str,
) -> Result<String, String> {
    iter.next().ok_or_else(|| format!("{flag} 后面缺少参数值"))
}

fn parse_options() -> Result<Options, String> {
    let mut serial: Option<String> = None;
    let mut baud: Option<u32> = None;
    let mut http_port: Option<u16> = None;
    let mut no_serial = false;

    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut iter = args.into_iter().peekable();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--serial" => serial = Some(next_value(&mut iter, "--serial")?),
            "--baud" => {
                let raw = next_value(&mut iter, "--baud")?;
                baud = Some(raw.parse().map_err(|_| format!("--baud 不是数字：{raw}"))?);
            }
            "--port" => {
                let raw = next_value(&mut iter, "--port")?;
                http_port = Some(raw.parse().map_err(|_| format!("--port 不是数字：{raw}"))?);
            }
            "--no-serial" => no_serial = true,
            other => return Err(format!("未知参数：{other}")),
        }
    }

    if no_serial && serial.is_some() {
        return Err("--no-serial 与 --serial 不能同时给".to_string());
    }
    if !no_serial {
        serial = serial.or_else(|| {
            std::env::var("SERIAL_PORT")
                .ok()
                .filter(|value| !value.is_empty())
        });
        if serial.is_none() {
            return Err(
                "未指定收音模块串口。用 --serial COM5 指定；开发 / CI 场景请显式加 --no-serial"
                    .to_string(),
            );
        }
    } else {
        serial = None;
    }

    let baud = baud.or_else(|| {
        std::env::var("SERIAL_BAUD")
            .ok()
            .and_then(|value| value.parse().ok())
    });
    let http_port = http_port.or_else(|| std::env::var("PORT").ok().and_then(|value| value.parse().ok()));

    Ok(Options {
        serial,
        baud: baud.unwrap_or(115_200),
        http_port: http_port.unwrap_or(8899),
    })
}

/// 打开失败时把机器上现有的串口列出来 —— "COM5 不存在"这种报错，
/// 光看信息量不够，直接告诉用户有哪些口可选才省一轮排查。
fn print_available_ports() {
    match serialport::available_ports() {
        Ok(list) if list.is_empty() => println!("  本机当前没有任何串口设备。"),
        Ok(list) => {
            let names: Vec<String> = list.into_iter().map(|p| p.port_name).collect();
            println!("  本机可用串口：{}", names.join(", "));
        }
        Err(error) => println!("  （无法枚举串口：{error}）"),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let asked_help = std::env::args().any(|a| a == "--help" || a == "-h");
    if asked_help {
        println!("{USAGE}");
        return Ok(());
    }

    let options = parse_options().unwrap_or_else(|message| {
        eprintln!("启动失败：{message}\n");
        eprintln!("{USAGE}");
        print_available_ports();
        exit(1);
    });

    let app = App::new();

    // 不启用串口时用的占位通道：发送端在整个 main 作用域内存活，ticker 每轮
    // try_recv 拿到 Empty 直接 break —— 这样"没接模块"不必在主循环里单开一条分支。
    let (_idle_tx, idle_rx) = mpsc::unbounded_channel::<LinkEvent>();
    let mut events = idle_rx;

    match &options.serial {
        Some(name) => match radio_serial::open(name, options.baud) {
            Ok(port) => {
                let (handle, serial_events, _worker) =
                    radio_serial::spawn(port, name.clone(), options.baud);
                events = serial_events;
                app.attach_radio(handle.tx, handle.port, handle.baud);
            }
            Err(reason) => {
                eprintln!("启动失败：打不开收音模块串口 {reason}");
                eprintln!("\n{USAGE}");
                print_available_ports();
                exit(1);
            }
        },
        None => println!("已按 --no-serial 启动：收音机数据源关闭，页面会显示模块未连接。"),
    }

    app.clone().spawn_ticker(events);

    let router = Router::new()
        .route("/", get(index))
        .route("/style.css", get(style))
        .route("/app.js", get(script))
        .route("/api/state", get(api_state))
        .route("/ws", get(ws_handler))
        .with_state(app);

    let port = options.http_port;
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;

    println!("车载娱乐系统已启动");
    println!("  本机访问：http://127.0.0.1:{port}");
    println!("  局域网：  http://<本机 IP>:{port}   (同一网络下的平板/手机可作副屏)");
    println!("  WebSocket：ws://127.0.0.1:{port}/ws");
    println!("  状态快照：http://127.0.0.1:{port}/api/state");
    match &options.serial {
        Some(name) => println!("  收音模块串口：{name} @ {}（协议见 docs/radio-serial-protocol.md）", options.baud),
        None => println!("  收音模块串口：未启用"),
    }

    axum::serve(listener, router).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -- 收音机串口链路 ----------------------------------------------------
    //
    // 以下测试全部不碰硬件：只把 radio_tx 换成一对内存通道，
    // 再直接调用 apply_up 喂已解码的上报消息。

    /// 造一个"接了假串口"的状态机。
    ///
    /// 注意此时 `link.online` 仍是 `false`（没发过 `Online`），所以音量走的是
    /// "本机回落"那条路。要测"等模块上报"的行为，再调一次 [`bring_online`]。
    fn state_with_link() -> (AppState, mpsc::Receiver<Vec<u8>>) {
        let (tx, rx) = mpsc::channel(64);
        let mut state = AppState::new();
        state.attach_link(tx, "COM9".to_string(), 115_200);
        (state, rx)
    }

    /// 补上握手：发 `Online`，并把它自动带出的两条 QUERY 排掉。
    ///
    /// 不把 `Online` 塞进 `state_with_link()` 是因为那会让所有测试的下行队列
    /// 凭空多出两帧、`seq` 从 2 起算，连带打断那些按 seq 断言的用例。
    fn bring_online(state: &mut AppState, rx: &mut mpsc::Receiver<Vec<u8>>) {
        state.apply_up(LinkEvent::Online {
            port: "COM9".to_string(),
            baud: 115_200,
        });
        assert_eq!(take_id(rx), radio_link::DOWN_QUERY_STATUS);
        assert_eq!(take_id(rx), radio_link::DOWN_QUERY_LIST);
        assert!(rx.try_recv().is_err(), "握手只应发这两条");
        assert!(state.link.online && state.link.port_open);
    }

    /// 解出最近下发的一帧 payload（去掉帧头、长度与校验），顺带验一次校验和。
    fn take_payload(rx: &mut mpsc::Receiver<Vec<u8>>) -> Vec<u8> {
        let frame = rx.try_recv().expect("应当有一条下发指令");
        assert_eq!(frame.len(), 7, "三字节 payload 的指令帧共 7 字节");
        assert_eq!((frame[0], frame[1], frame[2]), (radio_link::SOH, radio_link::SOL, 3));
        assert_eq!(frame[6], radio_link::checksum(3, &frame[3..6]), "校验和与帧体不一致");
        frame[3..6].to_vec()
    }

    fn status(band: u8, raw: u16, signal: u8, flags: u8, volume: u8) -> LinkEvent {
        LinkEvent::Up(UpMsg::Status(radio_link::Status {
            band,
            freq_raw: raw,
            signal,
            volume,
            stereo: flags & radio_link::FLAG_STEREO != 0,
            locked: flags & radio_link::FLAG_LOCKED != 0,
            playing: flags & radio_link::FLAG_PLAYING != 0,
            rds_valid: flags & radio_link::FLAG_RDS != 0,
        }))
    }

    #[test]
    fn serial_status_mirrors_into_radio() {
        let (mut state, _rx) = state_with_link();
        assert!(!state.radio.reported, "初值应当是还没上报");

        state.apply_up(status(BAND_FM, 1017, 89, 0x0F, 28));
        assert_eq!(state.radio.band, Band::Fm);
        assert_eq!(state.radio.freq, 101.7);
        assert_eq!(state.radio.signal, 89);
        assert!(state.radio.stereo && state.radio.has_signal);
        assert!(state.radio.playing && state.radio.rds_valid);
        assert!(state.radio.reported);
        assert_eq!(state.link.frames, 1);

        // 上报不得伪装成主机指令：revision 语义是"指令版本"，只该在 apply() 里动
        assert_eq!(state.revision, 0);
    }

    #[test]
    fn serial_values_are_clamped_not_trusted() {
        let (mut state, _rx) = state_with_link();
        // FM 线码 9999 → 999.9 MHz，明显越界
        state.apply_up(status(BAND_FM, 9999, 250, radio_link::FLAG_LOCKED, 250));
        assert_eq!(state.radio.freq, Band::Fm.max());
        assert_eq!(state.radio.signal, 100);

        // AM 线码 100 → 100 kHz，低于波段下限
        state.apply_up(status(BAND_AM, 100, 0, 0, 28));
        assert_eq!(state.radio.freq, Band::Am.min());
    }

    #[test]
    fn serial_unknown_band_is_dropped_with_a_fault_count() {
        let (mut state, _rx) = state_with_link();
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
        let before = (state.radio.freq, state.link.faults);

        state.apply_up(status(0x77, 999, 99, 0xFF, 20));
        assert_eq!(state.radio.freq, before.0, "非法波段不得改动已有状态");
        assert_eq!(state.link.faults, before.1 + 1);
        assert!(state.notice.contains("未知波段"));
    }

    #[test]
    fn serial_illegal_preset_slot_is_dropped() {
        let (mut state, _rx) = state_with_link();
        for slot in [0u8, PRESET_MAX + 1] {
            state.apply_up(LinkEvent::Up(UpMsg::Preset {
                slot,
                band: BAND_FM,
                freq_raw: 1017,
                label: "越界槽位".to_string(),
            }));
        }
        assert!(state.radio.presets.is_empty());
        assert_eq!(state.link.faults, 2);
    }

    #[test]
    fn station_list_swaps_atomically_at_list_end() {
        let (mut state, _rx) = state_with_link();
        state.radio.put_station(Station {
            band: Band::Fm,
            freq: 88.7,
            name: "旧列表电台".to_string(),
        });

        let station = |freq: u16, name: &str| {
            LinkEvent::Up(UpMsg::Station {
                band: BAND_FM,
                freq_raw: freq,
                name: name.to_string(),
            })
        };
        let sync = |phase: u8| {
            LinkEvent::Up(UpMsg::ListSync {
                begin: phase == radio_link::SYNC_BEGIN,
                stations: true,
                presets: false,
            })
        };

        state.apply_up(sync(radio_link::SYNC_BEGIN));
        state.apply_up(station(915, "新电台一"));
        state.apply_up(station(1017, "新电台二"));
        // BEGIN 之后、END 之前，生效列表必须还是旧的：否则 UI 会闪成空
        assert_eq!(state.radio.stations.len(), 1);
        assert_eq!(state.radio.stations[0].name, "旧列表电台");
        assert!(state.link.syncing_stations);

        state.apply_up(sync(radio_link::SYNC_END));
        assert_eq!(state.radio.stations.len(), 2);
        assert_eq!(state.radio.stations[1].name, "新电台二");
        assert!(!state.link.syncing_stations);
    }

    #[test]
    fn station_frames_merge_without_list_sync() {
        let (mut state, _rx) = state_with_link();
        let push = |freq: u16, name: &str| {
            LinkEvent::Up(UpMsg::Station {
                band: BAND_FM,
                freq_raw: freq,
                name: name.to_string(),
            })
        };
        // 不守 BEGIN/END 时序的模块：直接流式上报，同样要能收敛
        state.apply_up(push(1017, "城市音乐台"));
        state.apply_up(push(1017, "城市音乐台（改名）"));
        state.apply_up(push(887, "中央音乐之声"));

        assert_eq!(state.radio.stations.len(), 2, "同频点应覆盖而不是追加");
        assert_eq!(state.radio.stations[0].name, "城市音乐台（改名）");
    }

    #[test]
    fn radio_commands_are_encoded_and_queued_with_increasing_seq() {
        let (mut state, mut rx) = state_with_link();

        state.apply(Command::SetBand { band: Band::Am });
        // payload = 消息号 81 + seq 0 + 波段 01
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SET_BAND, 0, BAND_AM]);
        assert_eq!(state.revision, 1);

        state.apply(Command::Tune { direction: Direction::Up });
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_TUNE_STEP, 1, 1]);

        state.apply(Command::SeekStation { direction: Direction::Down });
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SEEK, 2, 0]);

        state.apply(Command::SelectPreset { slot: 3 });
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SELECT_PRESET, 3, 3]);

        state.apply(Command::SelectStation { band: Band::Fm, freq: 101.7 });
        let frame = rx.try_recv().expect("应有 SET_FREQ 下发").to_vec();
        assert_eq!(frame[2], 5, "SET_FREQ payload 是 5 字节");
        assert_eq!(
            frame[3..8].to_vec(),
            vec![radio_link::DOWN_SET_FREQ, 4, BAND_FM, 0x03, 0xF9]
        );
        assert_eq!(frame[8], radio_link::checksum(5, &frame[3..8]));
    }

    #[test]
    fn same_band_repeat_does_not_spam_the_port() {
        let (mut state, mut rx) = state_with_link();
        state.apply_up(status(BAND_FM, 1017, 80, 0, 28));
        state.apply(Command::SetBand { band: Band::Fm });
        assert!(rx.try_recv().is_err(), "已在该波段时不该再发一帧");
        assert!(state.notice.contains("已在"));
    }

    #[test]
    fn volume_follows_the_module_not_the_request() {
        let (mut state, mut rx) = state_with_link();
        bring_online(&mut state, &mut rx);
        let before = state.volume;

        // 请求音量 = 只下发，本地数字不动。模块可能限幅、可能压根没执行，
        // 主机先跳一个数过去就是骗人。
        state.apply(Command::SetVolume { value: 30 });
        assert_eq!(state.volume, before, "模块还没上报，主机不能先跳");
        assert!(state.notice.contains("已下发"));
        // seq 0/1 是握手时自动发的两条 QUERY，所以这里是 2
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SET_VOLUME, 2, 30]);

        // 上报回来才生效
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 30));
        assert_eq!(state.volume, 30);

        // 模块不配合（只肯到 24）：跟着模块，不跟着自己的请求
        state.apply(Command::SetVolume { value: 40 });
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SET_VOLUME, 3, 40]);
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 24));
        assert_eq!(state.volume, 24, "上报值才是真值");

        // 越界上报照钳
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 250));
        assert_eq!(state.volume, VOLUME_MAX);

        // 静音仍是主机侧的全局状态（它管六个音源，模块只管收音机那一路），
        // 只是顺带告知模块
        state.apply(Command::ToggleMute);
        assert!(state.muted);
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SET_MUTE, 4, 1]);
    }

    /// 模块判离线后音量必须仍能本机生效，否则拔了线音量条就彻底冻死。
    ///
    /// 这里是"先本机应下、指令照发"：模块若只是沉默而非损坏，回来时会应用这条；
    /// 真断了则在重连时连同积压一起丢掉。
    #[test]
    fn volume_falls_back_to_local_when_module_is_offline() {
        let (mut state, mut rx) = state_with_link();
        bring_online(&mut state, &mut rx);
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 20));
        assert_eq!(state.volume, 20);

        // 静默到判离线（探测两轮没人应）
        let past = Duration::from_millis(RADIO_LINK_STALE_MS + 10);
        state.link.last_rx = Some(Instant::now() - past);
        state.link.probe_after = Some(Instant::now() - past);
        state.link.missed_probes = RADIO_LINK_PROBE_MAX_MISSED;
        state.tick(TICK_MS);
        assert!(!state.link.online);

        state.apply(Command::SetVolume { value: 8 });
        assert_eq!(state.volume, 8, "离线时本机生效，音量条不能失灵");
        assert!(state.notice.contains("本机生效"));
        // 但指令仍然发了出去，等模块回来兑现
        assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SET_VOLUME, 2, 8]);
    }

    /// 连点 ±：上一次上报往往还没回来，基准必须是"最后一次请求的值"。
    ///
    /// 若每次都拿旧的 `volume` 算，连按五次 +1 五条指令全是同一个值，
    /// 模块最终只 +1 —— 用户会觉得音量条失灵了。
    #[test]
    fn rapid_volume_steps_chain_off_the_last_request() {
        let (mut state, mut rx) = state_with_link();
        // 必须是在线态：离线会走本机回落分支，这条测试要验的正是"等上报"那条路
        bring_online(&mut state, &mut rx);
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 10));
        assert_eq!(state.volume, 10);

        for _ in 0..5 {
            state.apply(Command::VolumeStep { delta: 1 });
        }
        assert_eq!(state.volume, 10, "上报没回来之前，显示值不应自己动");
        assert_eq!(state.volume_want, Some(15));
        let mut sent = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            sent.push(frame);
        }
        assert_eq!(sent.len(), 5, "五次点击就该发五条");
        assert_eq!(sent.last().unwrap()[5], 15, "最后一条请求应累加到 15");

        // 上报一回来，请求值作废，基准交还给真值
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 15));
        assert_eq!(state.volume_want, None);
        state.apply(Command::VolumeStep { delta: -1 });
        assert_eq!(state.volume_want, Some(14));
    }

    /// 没有模块时音量必须仍能本地生效，否则界面音量条彻底冻死。
    #[test]
    fn volume_still_works_without_serial() {
        let mut state = AppState::new();
        state.apply(Command::SetVolume { value: 12 });
        assert_eq!(state.volume, 12);
        state.apply(Command::VolumeStep { delta: 3 });
        assert_eq!(state.volume, 15);
        assert_eq!(state.volume_want, None, "本地生效不该留下请求值");
    }

    #[test]
    fn commands_without_serial_are_reported_not_panicked() {
        // radio_tx = None：单元测试与 --no-serial 的默认路径
        let mut state = AppState::new();
        state.apply(Command::Tune { direction: Direction::Up });
        assert!(state.notice.contains("未下发"));
        assert_eq!(state.revision, 1, "仍算一次交互");
    }

    #[test]
    fn link_silence_is_treated_as_offline() {
        let (mut state, _rx) = state_with_link();
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
        assert!(state.link.online);

        // 把 last_rx 拨到超时之外（模块静默，例如被拔掉）
        state.link.last_rx = Some(Instant::now() - Duration::from_millis(RADIO_LINK_STALE_MS + 10));
        state.tick(TICK_MS);
        assert!(!state.link.online);
        assert!(state.notice.contains("静默超时"));

        // 再收到一帧就该立刻恢复在线
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
        assert!(state.link.online);
    }

    /// 取出下一条下发帧的消息号，顺带复核一次帧长与校验和。
    fn take_id(rx: &mut mpsc::Receiver<Vec<u8>>) -> u8 {
        let frame = rx.try_recv().expect("应当有一条下发指令");
        let len = frame[2] as usize;
        assert_eq!(frame.len(), len + 4, "帧长与 LEN 字段不一致");
        assert_eq!(
            frame[frame.len() - 1],
            radio_link::checksum(len as u8, &frame[3..3 + len]),
            "校验和与帧体不一致"
        );
        frame[3]
    }

    /// 端口没断、只是模块不说话：先探测，连着几次没人应才判离线。
    ///
    /// 两个方向都得守住：只应不答的模块（收到查询才回 STATUS）不能被永久判死，
    /// 真拔了线的也不能一直显示在线。这条是拿虚拟串口对跑
    /// `radio-sim.py --no-heartbeat` 时发现的，带心跳的模拟器和原有单测都盖不住。
    #[test]
    fn silent_module_is_probed_before_going_offline() {
        let (mut state, mut rx) = state_with_link();
        state.apply_up(LinkEvent::Online {
            port: "COM9".to_string(),
            baud: 115_200,
        });
        // 连接本身就算一次拉取，不该紧接着再补第三条
        assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_STATUS);
        assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_LIST);
        assert!(rx.try_recv().is_err(), "刚连接完不应立刻重复探测");
        assert!(state.link.online && state.link.port_open);

        // 静默刚过阈值：先探一次，此刻仍算在线。
        // last_rx 和 probe_after 是同一批帧一起刷新的，往回拨就一起拨。
        let past = Duration::from_millis(RADIO_LINK_STALE_MS + 10);
        state.link.last_rx = Some(Instant::now() - past);
        state.link.probe_after = Some(Instant::now() - past);
        state.tick(TICK_MS);
        assert!(state.link.online, "第一次超时只是可疑，不能直接判离线");
        assert_eq!(state.link.missed_probes, 1);
        assert_eq!(
            take_id(&mut rx),
            radio_link::DOWN_QUERY_STATUS,
            "静默后应当主动探测一次"
        );

        // 没到补探间隔时不重发，否则等于拿 QUERY 刷串口
        state.tick(TICK_MS);
        assert!(rx.try_recv().is_err(), "两次探测之间至少隔 RADIO_LINK_PROBE_MS");

        // 再探一次仍无人应答：还没判死
        let probe_ago = Duration::from_millis(RADIO_LINK_PROBE_MS);
        state.link.probe_after = Some(Instant::now() - probe_ago);
        state.tick(TICK_MS);
        assert_eq!(state.link.missed_probes, 2);
        assert!(state.link.online);
        assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_STATUS);

        // 连着几次没人应，才真的判离线
        state.link.probe_after = Some(Instant::now() - probe_ago);
        state.tick(TICK_MS);
        assert!(!state.link.online);
        assert!(state.link.port_open, "判离线不等于端口断了");
        assert!(state.notice.contains("静默超时"));

        // 判完离线也别撒手，但节奏放缓到 RESUME：别在一条确定不通的线上猛发
        state.tick(TICK_MS);
        assert!(rx.try_recv().is_err(), "刚判离线不应立刻再探");
        state.link.probe_after =
            Some(Instant::now() - Duration::from_millis(RADIO_LINK_RESUME_MS));
        state.tick(TICK_MS);
        assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_STATUS);

        // 模块答话 → 恢复在线，并补拉一次列表：模块中途重启过的话，
        // 主机手里那份电台表已经是上一个模块的了。
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
        assert!(state.link.online);
        assert_eq!(state.link.missed_probes, 0, "有人答话，之前的沉默就不算数");
        assert!(state.notice.contains("恢复上报"));
        assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_LIST);
    }

    /// 没启用串口时探测必须安静跳过，不能 panic 也不能改状态。
    #[test]
    fn probe_is_skipped_without_serial() {
        let mut state = AppState::new();
        state.link.online = true;
        state.link.port_open = true;
        state.link.last_rx =
            Some(Instant::now() - Duration::from_millis(RADIO_LINK_STALE_MS + 10));
        state.link.probe_after =
            Some(Instant::now() - Duration::from_millis(RADIO_LINK_PROBE_MS + 10));
        for _ in 0..4 {
            state.tick(TICK_MS);
        }
        assert!(!state.link.online);
        assert_eq!(state.seq, 0, "没有串口句柄时不应消耗任何下行序号");
    }

    #[test]
    fn radio_view_shows_placeholder_before_first_report() {
        let state = AppState::new();
        let view = state.radio_view();
        assert!(!view.reported);
        assert_eq!(view.freq_display, "--.-", "没上报时不能亮一个 0.0 MHz 的假频点");
        assert_eq!(view.station, "收音模块未连接", "拔线和没锁到台是两件事");
        assert!(view.stations.is_empty() && view.presets.is_empty());

        let now = state.now_playing();
        assert_eq!(now.title, "收音模块未连接");
        assert!(!now.playing);
    }

    /// 把 Python 模拟器（`tools/radio-sim.py`）实际产出的整段字节流喂给 Rust 拆帧器。
    ///
    /// 协议有两套独立实现：Rust 收发、Python 模拟。各自测试全绿不代表两边对帧的理解一致，
    /// 所以这里用 Python 真产出的字节做交叉验证 —— 这段 hex 由
    /// `python -I tools/radio-sim.py --dump-frames` 导出，包含启动 announce 与两条 QUERY 的应答，
    /// 共 49 帧 997 字节。改了协议编码或模拟器电台表，这个测试会第一时间炸。
    #[test]
    fn interop_decodes_the_python_simulator_stream() {
        fn unhex(s: &str) -> Vec<u8> {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }

        let stream = unhex(concat!(
            "5AA50F0852482D464D313030204657322E31505AA5030600010A5AA51605000377E4B8ADE5A4AEE99FB3E4B990E4B98B",
            "E5A3B0DD5AA51605000393E59F8EE5B882E4BAA4E9809AE5B9BFE692ADA95AA516050003CEE78EAFE79083E696B0E997",
            "BBE8B584E8AEAFD75AA513050003F9E59F8EE5B882E99FB3E4B990E58FB0D15AA5100500040FE7BB8FE585B8E88081E6",
            "AD8C835AA5130500041CE4BD93E882B2E79BB4E692ADE997B4175AA516050102D0E58D8EE5A48FE696B0E997BBE5B9BF",
            "E692ADEF5AA51005010384E7BB8FE6B58EE4B98BE5A3B0575AA510050104BFE6888FE69BB2E9A291E98193225AA50306",
            "01010B5AA5030600020B5AA5170401000377E4B8ADE5A4AEE99FB3E4B990E4B98BE5A3B0DE5AA5110402000393E59F8E",
            "E5B882E4BAA4E9809A235AA51404030003F9E59F8EE5B882E99FB3E4B990E58FB0D45AA511040400040FE7BB8FE585B8",
            "E88081E6AD8C875AA51104050102D0E58D8EE5A48FE696B0E997BB6C5AA51104060104BFE6888FE69BB2E9A291E98193",
            "285AA5030601020C5AA507010003F95B0F16845AA51002E59F8EE5B882E99FB3E4B990E58FB0CF5AA524034349545920",
            "4D5553494320C2B720E6999AE9AB98E5B3B0E99FB3E4B990E697B6E6AEB52B5AA507010003F9570F16805AA51002E59F",
            "8EE5B882E99FB3E4B990E58FB0CF5AA5240343495459204D5553494320C2B720E6999AE9AB98E5B3B0E99FB3E4B990E6",
            "97B6E6AEB52B5AA50F0852482D464D313030204657322E31505AA5030600010A5AA51605000377E4B8ADE5A4AEE99FB3",
            "E4B990E4B98BE5A3B0DD5AA51605000393E59F8EE5B882E4BAA4E9809AE5B9BFE692ADA95AA516050003CEE78EAFE790",
            "83E696B0E997BBE8B584E8AEAFD75AA513050003F9E59F8EE5B882E99FB3E4B990E58FB0D15AA5100500040FE7BB8FE5",
            "85B8E88081E6AD8C835AA5130500041CE4BD93E882B2E79BB4E692ADE997B4175AA516050102D0E58D8EE5A48FE696B0",
            "E997BBE5B9BFE692ADEF5AA51005010384E7BB8FE6B58EE4B98BE5A3B0575AA510050104BFE6888FE69BB2E9A291E981",
            "93225AA5030601010B5AA5030600020B5AA5170401000377E4B8ADE5A4AEE99FB3E4B990E4B98BE5A3B0DE5AA5110402",
            "000393E59F8EE5B882E4BAA4E9809A235AA51404030003F9E59F8EE5B882E99FB3E4B990E58FB0D45AA511040400040F",
            "E7BB8FE585B8E88081E6AD8C875AA51104050102D0E58D8EE5A48FE696B0E997BB6C5AA51104060104BFE6888FE69BB2",
            "E9A291E98193285AA5030601020C5AA507010003F9580F16815AA51002E59F8EE5B882E99FB3E4B990E58FB0CF5AA524",
            "0343495459204D5553494320C2B720E6999AE9AB98E5B3B0E99FB3E4B990E697B6E6AEB52B",
        ));

        let (mut state, _rx) = state_with_link();
        let mut reader = radio_link::FrameReader::new();
        for payload in reader.push(&stream) {
            let msg = radio_link::decode(&payload).expect("模拟器产的帧 Rust 必须能解");
            state.apply_up(LinkEvent::Up(msg));
        }

        assert_eq!(reader.frames, 49, "应当正好解出 49 帧");
        assert_eq!(reader.checksum_errors, 0, "两边校验和算法不一致");
        assert_eq!(state.link.frames, 49);

        assert_eq!(state.radio.band, Band::Fm);
        assert_eq!(state.radio.freq, 101.7);
        assert_eq!(state.radio.station, "城市音乐台");
        assert_eq!(state.radio.signal, 88);
        assert!(state.radio.stereo && state.radio.has_signal && state.radio.playing);
        assert_eq!(state.link.module, "RH-FM100 FW2.1");

        // 列表在 END 时才整块替换：9 家电台、6 个预设，预设按槽位有序
        assert_eq!(state.radio.stations.len(), 9);
        assert_eq!(state.radio.presets.len(), 6);
        assert_eq!(state.radio.presets[4].slot, 5);
        assert_eq!(state.radio.presets[4].band, Band::Am);
        assert_eq!(state.radio.presets[4].freq, 720.0);

        let view = state.radio_view();
        assert_eq!(view.stations.len(), 6, "视图只应给出当前波段 FM 的 6 家");
        assert_eq!(view.presets.len(), 6, "预设不分波段，6 个都在");
        assert!(view.online && !view.loading && view.reported);
    }

    #[test]
    fn ack_from_module_is_logged_without_touching_radio_state() {
        let (mut state, _rx) = state_with_link();
        state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
        state.apply_up(LinkEvent::Up(UpMsg::Ack {
            seq: 0,
            cmd: radio_link::DOWN_SET_FREQ,
            ok: false,
        }));
        assert_eq!(state.radio.freq, 101.7, "ACK 只该是回执，不该改状态");
        assert!(state.notice.contains("SET_FREQ #0"));
        assert!(state.notice.contains("被拒绝"));
    }

    #[test]
    fn player_advances_and_stops_at_end() {
        let mut rng = 1u64;
        let mut player = Player::new(vec![
            Track { title: "a", artist: "a", album: "a", duration_ms: 1000 },
            Track { title: "b", artist: "b", album: "b", duration_ms: 1000 },
        ]);
        player.playing = true;
        player.repeat = RepeatMode::Off;
        player.tick(1200, &mut rng);
        assert_eq!(player.index, 1);
        assert_eq!(player.position_ms, 200);
        player.tick(1200, &mut rng);
        assert!(!player.playing);
        assert_eq!(player.position_ms, 1000);
    }

    #[test]
    fn repeat_one_restarts_same_track() {
        let mut rng = 7u64;
        let mut player = Player::new(vec![Track {
            title: "a",
            artist: "a",
            album: "a",
            duration_ms: 1000,
        }]);
        player.playing = true;
        player.repeat = RepeatMode::One;
        player.tick(1500, &mut rng);
        assert_eq!(player.index, 0);
        assert_eq!(player.position_ms, 500); // 单曲循环，溢出 500ms 顺延为新一圈进度
        assert!(player.playing);
    }

    #[test]
    fn volume_and_mute_interact() {
        let mut state = AppState::new();
        state.apply(Command::SetVolume { value: 99 });
        assert_eq!(state.volume, VOLUME_MAX);
        state.apply(Command::ToggleMute);
        assert!(state.muted);
        state.apply(Command::VolumeStep { delta: -1 });
        assert!(!state.muted);
        assert_eq!(state.volume, VOLUME_MAX - 1);
    }

    #[test]
    fn radio_rejects_pause() {
        let mut state = AppState::new();
        assert_eq!(state.source, Source::Radio);
        state.apply(Command::PlayPause);
        assert!(state.notice.contains("无法暂停"));
    }

    #[test]
    fn connecting_bluetooth_switches_source() {
        let mut state = AppState::new();
        state.apply(Command::ConnectDevice { index: 2 });
        assert_eq!(state.source, Source::Bluetooth);
        assert!(state.bt.connected);
        assert_eq!(state.bt.device, "SoundCore 3");
    }

    #[test]
    fn destinations_keep_steps_and_geometry_in_sync() {
        for dest in DESTS.iter() {
            assert_eq!(
                dest.steps.len(),
                dest.points.len() - 1,
                "{} 的指引条数与路段数不一致",
                dest.name
            );
            let cum = cumulative(dest.points);
            assert_eq!(cum[0], 0.0);
            assert!(cum[cum.len() - 1] > 500.0, "{} 的路线过短", dest.name);
        }
    }

    #[test]
    fn navigation_advances_and_arrives() {
        let mut nav = Nav::new();
        let mut rng = 5u64;
        assert!(nav.navigating && !nav.arrived());
        for _ in 0..600 {
            nav.tick(TICK_MS, &mut rng);
        }
        assert!(nav.arrived());
        assert!(!nav.navigating);
        assert_eq!(nav.advance_mps(), 0.0);
    }

    #[test]
    fn paused_navigation_holds_position() {
        let mut state = AppState::new();
        state.source = Source::Navigation;
        state.apply(Command::PlayPause);
        assert!(!state.nav.navigating);
        let before = state.nav.traveled;
        state.tick(4000);
        assert_eq!(state.nav.traveled, before);
    }

    #[test]
    fn selecting_destination_switches_source_and_restarts() {
        let mut state = AppState::new();
        let mut rng = 9u64;
        state.source = Source::Navigation;
        for _ in 0..10 {
            state.nav.tick(TICK_MS, &mut rng);
        }
        assert!(state.nav.traveled > 0.0);

        state.apply(Command::SelectDestination { index: 2 });
        assert_eq!(state.source, Source::Navigation);
        assert_eq!(state.nav.dest, 2);
        assert_eq!(state.nav.traveled, 0.0);
        assert!(state.nav.navigating);

        let view = state.nav_view();
        assert_eq!(view.destination, "滨江花园 · 家");
        assert_eq!(view.progress, 0.0);
        assert!(view.next_text.contains("向南"));
    }

    #[test]
    fn nav_zoom_is_clamped() {
        let mut state = AppState::new();
        state.apply(Command::NavZoom { delta: 9 });
        assert_eq!(state.nav.zoom, NAV_ZOOM_MAX);
        state.apply(Command::NavZoom { delta: -9 });
        assert_eq!(state.nav.zoom, 1);
    }
}
