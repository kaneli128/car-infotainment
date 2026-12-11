//! 车载娱乐系统 · 服务端
//!
//! 浏览器（车机屏幕）通过 WebSocket 发送 JSON 指令，服务端把六个音源
//! （收音机 / USB / 蓝牙音乐 / iPod / AUX / 导航）的状态以 `TICK_MS`（250ms）
//! 为周期推送成完整快照，客户端只做渲染。
//!
//! **音频状态全部由串口音频模块上报**：音源、音量、静音、播放状态、曲库、蓝牙连接、
//! AUX 增益/电平都以模块为准；主机只把按键编码成下行命令，界面等上报才变。
//! 导航是本地应用：路线、目的地、指引、进度仍由主机维护，模块只负责把音频路由
//! 切到 navigation。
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
//!   {"command":"connect_device","device_id":1}
//!   {"command":"set_aux_gain","value":70}
//!   {"command":"select_destination","index":2}
//!   {"command":"nav_zoom","delta":1}
//!
//! 状态（服务端 → 客户端）：
//!   {"type":"state","revision":12,"clients":1,"uptime_ms":8421,"state":{...}}
//!
//! 启动参数：`--serial COM5 [--baud 921600] [--port 8899]`，或环境变量
//! `SERIAL_PORT` / `SERIAL_BAUD` / `PORT`；`--no-serial` 仅供开发与 CI：
//! 音频源显示未连接，导航仍可本地演示。
//!
//! 帧格式与消息表见 `docs/serial-protocol.md`，编解码在 [`radio_link`]，
//! 收发线程在 [`radio_serial`]。端口打不开时程序直接退出，除非显式 `--no-serial`。
//! 测试github连接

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

use radio_link::{
    freq_from_wire, BtKind, DownCmd, MediaSection, UpMsg, BAND_AM, BAND_FM, SRC_AUX, SRC_BLUETOOTH,
    SRC_IPOD, SRC_NAVIGATION, SRC_RADIO, SRC_USB, SYNC_BT_DEVICES, SYNC_BT_TRACKS,
    SYNC_IPOD_TRACKS, SYNC_PRESETS, SYNC_STATIONS, SYNC_USB_TRACKS,
};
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

/// 音频模块串口链路判离线的静默时长：模块按 5Hz 周期上报状态，2 秒收不到任何帧
/// 就认为链路断了（拔线、模块死机、对端程序退出）。
const RADIO_LINK_STALE_MS: u64 = 2000;
/// 静默达到 [`RADIO_LINK_STALE_MS`] 后的补探间隔（此刻仍视为在线）。
///
/// 只在"端口没断、只是没帧进来"时发。否则一个"只应不答"的模块（收到查询才回 STATUS）
/// 会被永久判离线：界面显示未连接，而串口其实好着 —— 这条是接了虚拟串口对
/// 跑 `device-sim.py --no-heartbeat` 才暴露出来的，单元测试和带心跳的模拟器都盖不住。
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
/// 列表同步超过该时长仍未收到 END，就中止并清空暂存区。
const SYNC_TIMEOUT: Duration = Duration::from_secs(5);
/// 各列表的条目上限，防止异常模块把暂存区撑爆。
const MAX_STATIONS: usize = 512;
const MAX_PRESETS: usize = 64;
const MAX_TRACKS: usize = 2048;
const MAX_BT_DEVICES: usize = 32;

fn list_name(mask: u8) -> &'static str {
    match mask {
        SYNC_STATIONS => "电台",
        SYNC_PRESETS => "预设",
        SYNC_USB_TRACKS => "USB 曲库",
        SYNC_IPOD_TRACKS => "iPod 曲库",
        SYNC_BT_TRACKS => "蓝牙曲库",
        SYNC_BT_DEVICES => "蓝牙设备",
        _ => "未知",
    }
}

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

    fn to_wire(self) -> u8 {
        match self {
            Source::Radio => SRC_RADIO,
            Source::Usb => SRC_USB,
            Source::Bluetooth => SRC_BLUETOOTH,
            Source::Ipod => SRC_IPOD,
            Source::Aux => SRC_AUX,
            Source::Navigation => SRC_NAVIGATION,
        }
    }

    fn from_wire(code: u8) -> Option<Self> {
        match code {
            SRC_RADIO => Some(Source::Radio),
            SRC_USB => Some(Source::Usb),
            SRC_BLUETOOTH => Some(Source::Bluetooth),
            SRC_IPOD => Some(Source::Ipod),
            SRC_AUX => Some(Source::Aux),
            SRC_NAVIGATION => Some(Source::Navigation),
            _ => None,
        }
    }

    /// 只有媒体音源有对应的播放器 section。
    fn section(self) -> Option<MediaSection> {
        match self {
            Source::Usb => Some(MediaSection::Usb),
            Source::Bluetooth => Some(MediaSection::Bluetooth),
            Source::Ipod => Some(MediaSection::Ipod),
            _ => None,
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
    fn from_wire(code: u8) -> Option<Self> {
        match code {
            0 => Some(RepeatMode::Off),
            1 => Some(RepeatMode::All),
            2 => Some(RepeatMode::One),
            _ => None,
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

/// 曲目元数据。全部来自模块上报的 TRACK 消息。
#[derive(Debug, Clone, PartialEq, Eq)]
struct Track {
    title: String,
    artist: String,
    album: String,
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
/// 现在电台列表、台名、信号全部由音频模块经串口上报，主机不再持有电台真值。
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
    /// 列表版本号，供前端判断是否需要重建面板
    stations_gen: u64,
    presets_gen: u64,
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
            stations_gen: 0,
            presets_gen: 0,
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
        self.presets_gen += 1;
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
        self.stations_gen += 1;
    }

    /// 当前波段下的电台，按频率升序。
    fn stations_of(&self, band: Band) -> Vec<&Station> {
        let mut list: Vec<&Station> = self.stations.iter().filter(|s| s.band == band).collect();
        list.sort_by(|a, b| a.freq.total_cmp(&b.freq));
        list
    }
}

// ---------------------------------------------------------------------------
// 播放器镜像（USB / iPod / 蓝牙共用）
// ---------------------------------------------------------------------------

/// 模块上报的播放状态镜像。主机不再推进进度、不再切歌 —— 这些都在模块侧。
#[derive(Debug, Clone)]
struct Player {
    tracks: Vec<Track>,
    index: usize,
    position_ms: u64,
    duration_ms: u64,
    playing: bool,
    shuffle: bool,
    repeat: RepeatMode,
    /// 是否收到过至少一条 PLAYER
    reported: bool,
    /// 曲库列表版本号，供前端判断是否需要重建面板
    list_gen: u64,
}

impl Player {
    fn new() -> Self {
        Self {
            tracks: Vec::new(),
            index: 0,
            position_ms: 0,
            duration_ms: 0,
            playing: false,
            shuffle: false,
            repeat: RepeatMode::Off,
            reported: false,
            list_gen: 0,
        }
    }

    fn current(&self) -> Option<&Track> {
        self.tracks.get(self.index)
    }

    fn apply_report(
        &mut self,
        index: u16,
        position_ms: u32,
        duration_ms: u32,
        playing: bool,
        shuffle: bool,
        repeat: RepeatMode,
    ) {
        self.index = index as usize;
        self.position_ms = position_ms as u64;
        self.duration_ms = duration_ms as u64;
        self.playing = playing;
        self.shuffle = shuffle;
        self.repeat = repeat;
        self.reported = true;
    }

    /// 同步之外的流式 TRACK：按 index 替换/追加。index 大于当前长度时拒绝，
    /// 避免模块发来一个稀疏索引把列表撑出空洞。
    fn merge_track(&mut self, index: u16, track: Track) -> bool {
        let at = index as usize;
        if at < self.tracks.len() {
            self.tracks[at] = track;
        } else if at == self.tracks.len() {
            self.tracks.push(track);
        } else {
            return false;
        }
        self.list_gen += 1;
        true
    }

    /// END 时整块替换；按 index 排序并去重。
    fn replace_tracks(&mut self, staged: Vec<(u16, Track)>) {
        let mut sorted = staged;
        sorted.sort_by_key(|(index, _)| *index);
        let mut by_index = std::collections::BTreeMap::new();
        for (index, track) in sorted {
            by_index.insert(index, track);
        }
        self.tracks = by_index.into_values().collect();
        self.list_gen += 1;
    }
}

#[derive(Debug, Clone)]
struct BtDevice {
    /// 稳定 id，由模块分配；不是数组下标
    id: u8,
    name: String,
    kind: BtKind,
}

#[derive(Debug, Clone)]
struct Bluetooth {
    connected: bool,
    device_id: Option<u8>,
    devices: Vec<BtDevice>,
    player: Player,
    /// 是否收到过 BT_STATE
    reported: bool,
    devices_gen: u64,
}

impl Bluetooth {
    fn new() -> Self {
        Self {
            connected: false,
            device_id: None,
            devices: Vec::new(),
            player: Player::new(),
            reported: false,
            devices_gen: 0,
        }
    }

    fn device(&self) -> Option<&BtDevice> {
        self.device_id
            .and_then(|id| self.devices.iter().find(|device| device.id == id))
    }

    fn merge_device(&mut self, device: BtDevice) {
        match self
            .devices
            .iter()
            .position(|candidate| candidate.id == device.id)
        {
            Some(at) => self.devices[at] = device,
            None => self.devices.push(device),
        }
        self.devices.sort_by_key(|device| device.id);
        self.devices_gen += 1;
    }

    fn replace_devices(&mut self, staged: Vec<BtDevice>) {
        let mut sorted = staged;
        sorted.sort_by_key(|device| device.id);
        let mut by_id = std::collections::BTreeMap::new();
        for device in sorted {
            by_id.insert(device.id, device);
        }
        self.devices = by_id.into_values().collect();
        self.devices_gen += 1;
    }
}

#[derive(Debug, Clone)]
struct Aux {
    gain: u8,
    /// 模块上报的输入电平（0..=100）
    level: u8,
    reported: bool,
}

// ---------------------------------------------------------------------------
// 导航（主机本地维护，不经过串口）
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

/// 音频模块串口链路自身的运行状况。
///
/// `port_open` 只表示端口打开；`online` 表示收到过至少一条合法状态帧。
/// 两者拆开，才能在"端口开着但模块不说话"时显示等待，而不是先假装在线。
#[derive(Debug, Clone)]
struct Link {
    /// 端口名，空串表示本次运行没启用串口（`--no-serial` 或单元测试）
    port: String,
    baud: u32,
    /// 端口已打开且收到过合法状态帧
    online: bool,
    /// 串口本身是否通着（收到过 `Online` 且没收到过 `Offline`）
    port_open: bool,
    last_rx: Option<Instant>,
    /// 下一次保活探测的最早时刻。每次收发都往后推，避免刚连上又重复 QUERY。
    probe_after: Option<Instant>,
    /// 连续多少次探测没人应答。收到任何一帧就归零。
    missed_probes: u8,
    /// 模块自报的型号 / 固件版本
    module: String,
    /// 协议版本（CAPS）
    proto: u8,
    /// 可用音源位图（CAPS）
    present: u8,
    frames: u64,
    /// 帧级异常计数：校验和不过、消息号不认识、字段非法都算在这里
    faults: u64,
    /// 当前正在同步的列表位（一次只能有一个）
    syncing_mask: u8,
    /// 当前同步开始时刻，用于超时中止
    sync_started_at: Option<Instant>,
    /// 端口刚打开、还没收到首帧状态
    awaiting_first_state: bool,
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
            proto: 0,
            present: 0,
            frames: 0,
            faults: 0,
            syncing_mask: 0,
            sync_started_at: None,
            awaiting_first_state: false,
        }
    }
}

struct AppState {
    source: Source,
    /// 是否收到过 SOURCE。未上报前不把默认 radio 当成真值。
    source_reported: bool,
    /// 当前音量，**以模块上报为准**（`STATUS.volume`）。
    volume: u8,
    volume_reported: bool,
    /// 最近一次请求但尚未被任何上报覆盖的音量值。
    ///
    /// 只用来给连点的 `volume_step` 当基准：上报是异步的，若每次都拿旧的
    /// `volume` 算，连按五次 +1 只会 +1。任何一帧 STATUS 到达即清空。
    volume_want: Option<u8>,
    muted: bool,
    muted_reported: bool,
    /// 连点静音时的基准，语义同 `volume_want`
    mute_want: Option<bool>,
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
    /// 待下发给音频模块的完整帧。`None` 表示没启用串口：
    /// 单元测试和 `--no-serial` 都走这条路，此时所有指令只记 log 不外发。
    radio_tx: Option<mpsc::Sender<Vec<u8>>>,
    /// 下行指令序号，只在 `push_cmd` 里自增。
    ///
    /// 不复用 `revision`：`revision` 是"主机指令版本"语义（README 与前端 `tRev` 都按此用），
    /// 对所有指令无条件 +1；拿它当 seq 会让 Ping、导航这类与音频无关的指令也占号，
    /// 模块 ACK 里就会出现对不上号的空洞。
    seq: u8,
    link: Link,
    /// `LIST_SYNC(BEGIN)` 到 `END` 之间的暂存区，`END` 到达才整块替换生效列表，
    /// 避免半截列表把 UI 闪成空。
    staging_stations: Vec<Station>,
    staging_presets: Vec<Preset>,
    staging_usb_tracks: Vec<(u16, Track)>,
    staging_ipod_tracks: Vec<(u16, Track)>,
    staging_bt_tracks: Vec<(u16, Track)>,
    staging_bt_devices: Vec<BtDevice>,
}

impl AppState {
    fn new() -> Self {
        let mut state = Self {
            source: Source::Radio,
            source_reported: false,
            volume: 0,
            volume_reported: false,
            volume_want: None,
            muted: false,
            muted_reported: false,
            mute_want: None,
            notice: String::from("系统就绪 · 等待音频模块上报"),
            radio: Radio::new(),
            usb: Player::new(),
            ipod: Player::new(),
            bt: Bluetooth::new(),
            aux: Aux {
                gain: 0,
                level: 0,
                reported: false,
            },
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
            staging_usb_tracks: Vec::new(),
            staging_ipod_tracks: Vec::new(),
            staging_bt_tracks: Vec::new(),
            staging_bt_devices: Vec::new(),
        };
        state.log("主机启动完成，等待音频模块上报");
        state
    }

    /// `--no-serial` 显式开发模式：默认选中收音机（面板显示未连接），
    /// 导航仍允许本地切入。正常串口离线不走这里。
    fn enable_dev_mode(&mut self) {
        self.source_reported = true;
        self.log("开发模式：未启用串口，仅导航可本地演示");
    }

    fn syncing(&self, bit: u8) -> bool {
        self.link.syncing_mask & bit != 0
    }

    fn player_mut(&mut self, section: MediaSection) -> &mut Player {
        match section {
            MediaSection::Usb => &mut self.usb,
            MediaSection::Bluetooth => &mut self.bt.player,
            MediaSection::Ipod => &mut self.ipod,
        }
    }

    fn player(&self, section: MediaSection) -> &Player {
        match section {
            MediaSection::Usb => &self.usb,
            MediaSection::Bluetooth => &self.bt.player,
            MediaSection::Ipod => &self.ipod,
        }
    }

    fn track_list_bit(section: MediaSection) -> u8 {
        match section {
            MediaSection::Usb => SYNC_USB_TRACKS,
            MediaSection::Bluetooth => SYNC_BT_TRACKS,
            MediaSection::Ipod => SYNC_IPOD_TRACKS,
        }
    }

    fn clear_staging(&mut self) {
        self.staging_stations.clear();
        self.staging_presets.clear();
        self.staging_usb_tracks.clear();
        self.staging_ipod_tracks.clear();
        self.staging_bt_tracks.clear();
        self.staging_bt_devices.clear();
    }

    fn abort_sync(&mut self, reason: &str) {
        if self.link.syncing_mask == 0 {
            return;
        }
        self.link.faults += 1;
        self.link.syncing_mask = 0;
        self.link.sync_started_at = None;
        self.clear_staging();
        self.log(format!("列表同步中止：{reason}"));
    }

    /// `--no-serial` 下允许本地进入导航；正常模式（有串口句柄）只下发请求。
    fn enter_navigation_locally(&mut self) {
        self.source = Source::Navigation;
        self.source_reported = true;
        if self.nav.arrived() {
            self.nav.traveled = 0.0;
        }
        self.nav.navigating = true;
        let name = self.nav.route().name;
        self.log(format!("导航：前往 {name}"));
    }

    fn log(&mut self, msg: impl Into<String>) {
        let msg = msg.into();
        self.notice = msg.clone();
        self.events.push_back(msg);
        while self.events.len() > 6 {
            self.events.pop_front();
        }
    }

    // -- 音频模块串口链路 --------------------------------------------------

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
            return Err("音频模块串口未启用".to_string());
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

    /// 下发一条指令并给出回执提示。
    ///
    /// 提示文案里**不能引用当前频率/台名/曲目**：指令刚下发、模块还没上报，
    /// 此刻读到的是上一条指令的旧值，写进提示就是骗人。
    fn send_cmd(&mut self, action: &str, cmd: DownCmd) {
        match self.push_cmd(cmd) {
            Ok(tag) => self.log(format!("{action}（已下发 {tag}）")),
            Err(reason) => self.log(format!("{action} 未下发：{reason}")),
        }
    }

    /// 请求把音量设为 `value`。模块是音量权威，主机不本地改数字。
    fn request_volume(&mut self, value: u8) {
        let value = value.min(VOLUME_MAX);
        match self.push_cmd(DownCmd::SetVolume { value }) {
            Ok(tag) => {
                // 记下请求值给连点的 volume_step 当基准（见 volume_want 注释）
                self.volume_want = Some(value);
                self.log(format!("音量请求 {value}（已下发 {tag}）"));
            }
            Err(reason) => self.log(format!("音量 {value} 未下发：{reason}")),
        }
    }

    /// 请求静音/取消静音。同样等 STATUS 的 bit4 回来才改界面。
    fn request_mute(&mut self, muted: bool) {
        let action = if muted { "静音" } else { "取消静音" };
        match self.push_cmd(DownCmd::SetMute { muted }) {
            Ok(tag) => {
                self.mute_want = Some(muted);
                self.log(format!("{action}（已下发 {tag}）"));
            }
            Err(reason) => self.log(format!("{action} 未下发：{reason}")),
        }
    }

    /// 应用一条链路事件。
    ///
    /// 这里**不动 `revision`**：`revision` 的语义是"主机指令版本"，只在 `apply()` 里自增；
    /// 上报帧是模块的主动行为，不该伪装成主机下过的一条指令。
    fn apply_up(&mut self, event: LinkEvent) {
        match event {
            LinkEvent::Online { port, baud } => {
                // Online 只表示端口打开；首帧合法状态到达前不要假装在线。
                self.link.port_open = true;
                self.link.port = port.clone();
                self.link.baud = baud;
                self.link.online = false;
                self.link.awaiting_first_state = true;
                self.link.last_rx = Some(Instant::now());
                self.link.probe_after = Some(Instant::now());
                self.link.missed_probes = 0;
                self.log(format!("音频模块串口已打开 · {port} @{baud}，等待上报"));
                if let Err(reason) = self.push_cmd(DownCmd::QueryAll) {
                    self.log(format!("请求模块上报全量状态未下发：{reason}"));
                }
            }
            LinkEvent::Offline { reason } => {
                self.link.online = false;
                self.link.port_open = false;
                self.link.awaiting_first_state = false;
                self.link.missed_probes = 0;
                self.volume_want = None;
                self.mute_want = None;
                self.abort_sync("连接中断");
                self.log(format!("音频模块连接中断：{reason}"));
            }
            LinkEvent::Fault(detail) => {
                self.link.faults += 1;
                self.log(format!("音频模块数据异常：{detail}"));
            }
            LinkEvent::Up(msg) => self.apply_up_msg(msg),
        }
    }

    /// 应用一条已解码的上报消息。所有字段都做防御式校验：脏数据宁可丢弃并计数，
    /// 也不要让它把 UI 变成一个看起来可信、其实是错的状态。
    fn apply_up_msg(&mut self, msg: UpMsg) {
        // ACK 只写提示，不改任何状态；也不参与"在线"判定和静默计时。
        // 一个只回 ACK、不心跳的模块不能把链路伪装成持续在线。
        if let UpMsg::Ack { seq, cmd, ok } = &msg {
            let result = if *ok { "已接受" } else { "被拒绝" };
            self.log(format!(
                "模块回执 {} #{seq} · {result}",
                radio_link::down_cmd_name(*cmd)
            ));
            return;
        }

        self.link.last_rx = Some(Instant::now());
        self.link.probe_after = Some(Instant::now());
        self.link.frames += 1;
        self.link.missed_probes = 0;
        let was_awaiting = self.link.awaiting_first_state;
        self.link.awaiting_first_state = false;
        // 端口没断、只是之前静默判离线：模块可能重启过，必须重拉全量。
        let recovered = !self.link.online && self.link.port_open && !was_awaiting;
        self.link.online = true;
        if recovered {
            self.log("音频模块恢复上报");
            if let Err(reason) = self.push_cmd(DownCmd::QueryAll) {
                self.log(format!("重新拉取全量状态未下发：{reason}"));
            }
        }

        match msg {
            UpMsg::Status(status) => {
                let Some(band) = Band::from_wire(status.band) else {
                    self.link.faults += 1;
                    self.log(format!("音频模块上报未知波段 0x{:02X}，已丢弃", status.band));
                    return;
                };
                self.radio.band = band;
                self.radio.freq = band.clamp_freq(freq_from_wire(status.band, status.freq_raw));
                self.radio.signal = status.signal.min(100);
                // 音量与静音都以模块为准：实体旋钮、功放限幅、全局静音都在它那边发生。
                self.volume = status.volume.min(VOLUME_MAX);
                self.volume_reported = true;
                self.volume_want = None;
                self.muted = status.muted;
                self.muted_reported = true;
                self.mute_want = None;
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
                if self.syncing(SYNC_STATIONS) {
                    if self.staging_stations.len() >= MAX_STATIONS {
                        self.abort_sync("电台列表超限");
                        return;
                    }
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
                    self.log(format!("音频模块上报非法预设槽位 {slot}，已丢弃"));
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
                if self.syncing(SYNC_PRESETS) {
                    if self.staging_presets.len() >= MAX_PRESETS {
                        self.abort_sync("预设列表超限");
                        return;
                    }
                    self.staging_presets.push(preset);
                } else {
                    self.radio.put_preset(preset);
                }
            }

            UpMsg::ListSync { begin, mask } => self.apply_list_sync(begin, mask),

            UpMsg::Ack { .. } => unreachable!("ACK 已在函数开头处理"),

            UpMsg::ModuleInfo(info) => {
                self.log(format!("音频模块 · {info}"));
                self.link.module = info;
            }

            UpMsg::Source { source } => {
                let Some(next) = Source::from_wire(source) else {
                    self.link.faults += 1;
                    self.log(format!("音频模块上报未知音源 0x{source:02X}，已丢弃"));
                    return;
                };
                // 模块会以 5Hz 重复上报 SOURCE；只有真正变化时才记提示、才做"进入导航"
                // 的副作用。否则重复上报会把用户刚暂停的导航又设回导航中。
                let changed = !self.source_reported || self.source != next;
                self.source = next;
                self.source_reported = true;
                if changed {
                    if next == Source::Navigation {
                        if self.nav.arrived() {
                            self.nav.traveled = 0.0;
                        }
                        self.nav.navigating = true;
                    }
                    self.log(format!("音源已切换到 {}", next.label()));
                }
            }

            UpMsg::Player {
                section,
                index,
                position_ms,
                duration_ms,
                playing,
                shuffle,
                repeat,
            } => {
                let Some(repeat) = RepeatMode::from_wire(repeat) else {
                    self.link.faults += 1;
                    self.log(format!("{} 播放状态含非法循环模式，已丢弃", section.label()));
                    return;
                };
                self.player_mut(section).apply_report(
                    index,
                    position_ms,
                    duration_ms,
                    playing,
                    shuffle,
                    repeat,
                );
            }

            UpMsg::Track {
                section,
                index,
                duration_ms,
                title,
                artist,
                album,
            } => {
                let track = Track {
                    title,
                    artist,
                    album,
                    duration_ms: duration_ms as u64,
                };
                if self.syncing(Self::track_list_bit(section)) {
                    let len = match section {
                        MediaSection::Usb => self.staging_usb_tracks.len(),
                        MediaSection::Bluetooth => self.staging_bt_tracks.len(),
                        MediaSection::Ipod => self.staging_ipod_tracks.len(),
                    };
                    if len >= MAX_TRACKS {
                        self.abort_sync("曲库超限");
                        return;
                    }
                    match section {
                        MediaSection::Usb => self.staging_usb_tracks.push((index, track)),
                        MediaSection::Bluetooth => self.staging_bt_tracks.push((index, track)),
                        MediaSection::Ipod => self.staging_ipod_tracks.push((index, track)),
                    }
                } else if !self.player_mut(section).merge_track(index, track) {
                    self.link.faults += 1;
                    let len = self.player(section).tracks.len();
                    self.log(format!(
                        "{} 曲目索引 {index} 越界（当前 {len} 首），已丢弃",
                        section.label()
                    ));
                }
            }

            UpMsg::BtDevice {
                device_id,
                kind,
                name,
            } => {
                let device = BtDevice {
                    id: device_id,
                    name,
                    kind,
                };
                if self.syncing(SYNC_BT_DEVICES) {
                    if self.staging_bt_devices.len() >= MAX_BT_DEVICES {
                        self.abort_sync("蓝牙设备列表超限");
                        return;
                    }
                    self.staging_bt_devices.push(device);
                } else {
                    self.bt.merge_device(device);
                }
            }

            UpMsg::BtState {
                connected,
                device_id,
            } => {
                self.bt.connected = connected;
                self.bt.device_id = if connected { Some(device_id) } else { None };
                self.bt.reported = true;
                if connected && self.bt.device().is_none() {
                    self.link.faults += 1;
                    self.log(format!("蓝牙已连接未知设备 id={device_id}，等待设备列表"));
                }
            }

            UpMsg::Aux { gain, level } => {
                self.aux.gain = gain.min(100);
                self.aux.level = level.min(100);
                self.aux.reported = true;
            }

            UpMsg::Caps { proto, present } => {
                self.link.proto = proto;
                self.link.present = present;
                self.log(format!("音频模块协议 v{proto} · 可用音源 0x{present:02X}"));
            }
        }
    }

    /// 应用 LIST_SYNC。严格匹配 BEGIN/END 的列表位，任何不一致都不替换生效列表。
    fn apply_list_sync(&mut self, begin: bool, mask: u8) {
        if begin {
            if self.link.syncing_mask != 0 {
                self.abort_sync("收到新的 BEGIN，放弃上一次未完成的同步");
            }
            match mask {
                SYNC_STATIONS => self.staging_stations.clear(),
                SYNC_PRESETS => self.staging_presets.clear(),
                SYNC_USB_TRACKS => self.staging_usb_tracks.clear(),
                SYNC_IPOD_TRACKS => self.staging_ipod_tracks.clear(),
                SYNC_BT_TRACKS => self.staging_bt_tracks.clear(),
                SYNC_BT_DEVICES => self.staging_bt_devices.clear(),
                _ => {
                    self.link.faults += 1;
                    self.log(format!("未知列表位 0x{mask:02X}，已丢弃"));
                    return;
                }
            }
            self.link.syncing_mask = mask;
            self.link.sync_started_at = Some(Instant::now());
            self.log(format!("开始接收{}列表", list_name(mask)));
            return;
        }

        if self.link.syncing_mask == 0 {
            self.link.faults += 1;
            self.log(format!("收到无 BEGIN 的 {} END，已忽略", list_name(mask)));
            return;
        }
        if self.link.syncing_mask != mask {
            self.log(format!(
                "列表 END 与 BEGIN 不匹配（BEGIN 0x{:02X} / END 0x{mask:02X}），已放弃",
                self.link.syncing_mask
            ));
            self.abort_sync("END 与 BEGIN 不匹配");
            return;
        }

        self.link.syncing_mask = 0;
        self.link.sync_started_at = None;
        let count = match mask {
            SYNC_STATIONS => {
                self.radio.stations = std::mem::take(&mut self.staging_stations);
                if self.radio.stations.len() > MAX_STATIONS {
                    self.radio.stations.truncate(MAX_STATIONS);
                }
                self.radio.stations_gen += 1;
                self.radio.stations.len()
            }
            SYNC_PRESETS => {
                self.radio.presets = std::mem::take(&mut self.staging_presets);
                self.radio.presets.sort_by_key(|p| p.slot);
                if self.radio.presets.len() > MAX_PRESETS {
                    self.radio.presets.truncate(MAX_PRESETS);
                }
                self.radio.presets_gen += 1;
                self.radio.presets.len()
            }
            SYNC_USB_TRACKS => {
                let staged = std::mem::take(&mut self.staging_usb_tracks);
                self.usb.replace_tracks(staged);
                self.usb.tracks.len()
            }
            SYNC_IPOD_TRACKS => {
                let staged = std::mem::take(&mut self.staging_ipod_tracks);
                self.ipod.replace_tracks(staged);
                self.ipod.tracks.len()
            }
            SYNC_BT_TRACKS => {
                let staged = std::mem::take(&mut self.staging_bt_tracks);
                self.bt.player.replace_tracks(staged);
                self.bt.player.tracks.len()
            }
            SYNC_BT_DEVICES => {
                let staged = std::mem::take(&mut self.staging_bt_devices);
                self.bt.replace_devices(staged);
                self.bt.devices.len()
            }
            _ => 0,
        };
        self.log(format!("{}列表已更新 · {count} 条", list_name(mask)));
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

    /// 当前音源对应的媒体 section（收音机 / AUX / 导航返回 None）。
    fn current_section(&self) -> Option<MediaSection> {
        self.source.section()
    }

    fn tick(&mut self, dt: u64) {
        // 只有导航仍在主机本地推进；媒体播放进度全部由模块上报。
        if self.source == Source::Navigation {
            self.nav.tick(dt, &mut self.rng);
        }

        // 列表同步超时：模块发了一半就掉线/卡死时不能永久 loading。
        if self.link.syncing_mask != 0
            && self
                .link
                .sync_started_at
                .is_some_and(|at| at.elapsed() >= SYNC_TIMEOUT)
        {
            self.abort_sync("同步超时");
        }

        // 链路静默判定与当前音源无关：模块连着的时候一直在上报，
        // 静默超过阈值就是断了（拔线、模块死机、对端模拟器退出）。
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
                self.volume_want = None;
                self.mute_want = None;
                self.abort_sync("静默超时");
                self.log("音频模块静默超时，判定为离线");
            } else if probe_due && self.link.missed_probes >= RADIO_LINK_PROBE_MAX_MISSED {
                // 连探两次都没人应，才认定真断了
                self.link.online = false;
                self.link.missed_probes = 0;
                self.volume_want = None;
                self.mute_want = None;
                self.abort_sync("静默超时");
                self.log("音频模块静默超时，判定为离线");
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
                if next == Source::Navigation {
                    self.nav.navigating = true;
                    if self.nav.arrived() {
                        self.nav.traveled = 0.0;
                    }
                }
                if self.radio_tx.is_none() {
                    if next == Source::Navigation {
                        self.enter_navigation_locally();
                    } else {
                        self.log(format!("未启用串口，无法切换到 {}", next.label()));
                    }
                } else {
                    self.send_cmd(
                        &format!("切换到 {}", next.label()),
                        DownCmd::SetSource {
                            source: next.to_wire(),
                        },
                    );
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
                    if let Some(section) = self.current_section() {
                        self.send_cmd("播放/暂停", DownCmd::PlayPause { section });
                    } else {
                        self.log("当前音源不可用");
                    }
                }
            },

            Command::Next => match source {
                Source::Radio => {
                    // 搜台由模块执行：主机只发方向，不猜结果频率。
                    self.send_cmd("向上搜台", DownCmd::Seek { forward: true });
                }
                Source::Navigation => self.switch_destination(true),
                Source::Aux => self.log("AUX 播放由外部设备控制"),
                _ => {
                    if let Some(section) = self.current_section() {
                        self.send_cmd("下一曲", DownCmd::Next { section });
                    } else {
                        self.log("当前音源没有可播放曲目");
                    }
                }
            },

            Command::Prev => match source {
                Source::Radio => {
                    self.send_cmd("向下搜台", DownCmd::Seek { forward: false });
                }
                Source::Navigation => self.switch_destination(false),
                Source::Aux => self.log("AUX 播放由外部设备控制"),
                _ => {
                    if let Some(section) = self.current_section() {
                        self.send_cmd("上一曲", DownCmd::Prev { section });
                    } else {
                        self.log("当前音源没有可播放曲目");
                    }
                }
            },

            Command::Seek { position_ms } => {
                if let Some(section) = self.current_section() {
                    let position_ms = position_ms.min(u32::MAX as u64) as u32;
                    self.send_cmd(
                        &format!("定位到 {}", fmt_ms(position_ms as u64)),
                        DownCmd::SeekMedia {
                            section,
                            position_ms,
                        },
                    );
                } else {
                    self.log("当前音源不支持进度定位");
                }
            }

            Command::SetVolume { value } => {
                // 模块收到 >0 的音量会自动解除静音并在 STATUS 里回报，主机不本地翻位。
                self.request_volume(value);
            }

            Command::VolumeStep { delta } => {
                // 基准取"最后一次请求的值"而非上报值：连点 ± 时上一次的上报
                // 往往还没回来，全按旧值算的话五连点只等于 +1。
                let base = self.volume_want.unwrap_or(self.volume) as i16;
                let value = (base + delta as i16).clamp(0, VOLUME_MAX as i16) as u8;
                self.request_volume(value);
            }

            Command::ToggleMute => {
                let desired = self.mute_want.unwrap_or(self.muted);
                self.request_mute(!desired);
            }

            Command::SetMute { value } => {
                self.request_mute(value);
            }

            Command::SetBand { band } => {
                if band == self.radio.band {
                    // 已经在该波段：不发无谓的帧，但仍算一次交互，revision 照加。
                    self.log(format!("已在 {} 波段", band.label()));
                } else {
                    let action = format!("切换到 {} 波段", band.label());
                    self.send_cmd(&action, DownCmd::SetBand { band: band.to_wire() });
                }
            }

            Command::Tune { direction } => {
                let forward = matches!(direction, Direction::Up);
                self.send_cmd(
                    if forward { "向上步进调谐" } else { "向下步进调谐" },
                    DownCmd::TuneStep { forward },
                );
            }

            Command::SeekStation { direction } => {
                let forward = matches!(direction, Direction::Up);
                self.send_cmd(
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
                    self.send_cmd(&action, DownCmd::SelectPreset { slot: slot as u8 });
                }
            }

            Command::SelectStation { band, freq } => {
                // 频率是前端从电台列表原样带回的目标值，写进提示是诚实的；
                // 但"锁定成功"要等模块上报，这里不能提前宣布。
                let clamped = band.clamp_freq(freq);
                let action = format!("调谐到 {}", freq_text(band, clamped));
                self.send_cmd(
                    &action,
                    DownCmd::SetFreq {
                        band: band.to_wire(),
                        freq: clamped,
                    },
                );
            }

            Command::SelectTrack { index } => {
                if let Some(section) = self.current_section() {
                    if index > u16::MAX as usize {
                        self.log(format!("曲目索引过大：{index}"));
                    } else {
                        let action = format!("播放第 {} 首", index + 1);
                        self.send_cmd(
                            &action,
                            DownCmd::SelectTrack {
                                section,
                                index: index as u16,
                            },
                        );
                    }
                } else {
                    self.log("当前音源没有曲目列表");
                }
            }

            Command::ToggleShuffle => {
                if let Some(section) = self.current_section() {
                    self.send_cmd("切换随机播放", DownCmd::ToggleShuffle { section });
                } else {
                    self.log("当前音源不支持随机播放");
                }
            }

            Command::CycleRepeat => {
                if let Some(section) = self.current_section() {
                    self.send_cmd("切换循环模式", DownCmd::CycleRepeat { section });
                } else {
                    self.log("当前音源不支持循环模式");
                }
            }

            Command::ConnectDevice { device_id } => {
                let name = self
                    .bt
                    .devices
                    .iter()
                    .find(|device| device.id == device_id)
                    .map(|device| device.name.clone());
                let action = match &name {
                    Some(name) => format!("连接蓝牙设备 {name}"),
                    None => format!("连接蓝牙设备 #{device_id}"),
                };
                self.send_cmd(&action, DownCmd::ConnectDevice { device_id });
            }

            Command::SetAuxGain { value } => {
                let gain = value.min(100);
                self.send_cmd(
                    &format!("AUX 输入增益 {gain}%"),
                    DownCmd::SetAuxGain { gain },
                );
            }

            Command::SelectDestination { index } => {
                if let Some(dest) = DESTS.get(index) {
                    self.nav.dest = index;
                    self.nav.traveled = 0.0;
                    self.nav.navigating = true;
                    if self.radio_tx.is_none() {
                        self.source = Source::Navigation;
                        self.source_reported = true;
                        self.log(format!("导航：前往 {}（开发模式）", dest.name));
                    } else {
                        self.send_cmd(
                            &format!("开始导航 → {}", dest.name),
                            DownCmd::SetSource {
                                source: SRC_NAVIGATION,
                            },
                        );
                    }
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
            source_reported: self.source_reported,
            volume: self.volume,
            muted: self.muted,
            notice: self.notice.clone(),
            events: self.events.iter().cloned().collect(),
            device: self.device_view(),
            now: self.now_playing(),
            radio: self.radio_view(),
            usb: self.usb.view(self.syncing(SYNC_USB_TRACKS)),
            ipod: self.ipod.view(self.syncing(SYNC_IPOD_TRACKS)),
            bt: self
                .bt
                .view(self.syncing(SYNC_BT_TRACKS), self.syncing(SYNC_BT_DEVICES)),
            aux: AuxView {
                gain: self.aux.gain,
                level: self.aux.level,
                reported: self.aux.reported,
                present: self.link.present & radio_link::PRESENT_AUX != 0,
            },
            navigation: self.nav_view(),
        }
    }

    fn device_view(&self) -> DeviceView {
        DeviceView {
            enabled: self.radio_tx.is_some(),
            online: self.link.online,
            port_open: self.link.port_open,
            port: self.link.port.clone(),
            baud: self.link.baud,
            module: self.link.module.clone(),
            frames: self.link.frames,
            proto: self.link.proto,
            present: self.link.present,
            source_reported: self.source_reported,
            volume_reported: self.volume_reported,
            muted_reported: self.muted_reported,
        }
    }

    /// 收音机主标题。
    ///
    /// 要区分"模块没连上"和"连上了但没锁到台"—— 这在真车机上是两种完全不同的故障，
    /// 合成一句"无信号"会把拔了线说成是没收到电台。
    fn radio_title(&self) -> String {
        if !self.link.online {
            return if self.link.port_open {
                String::from("端口已打开，等待模块上报")
            } else {
                String::from("音频模块未连接")
            };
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
        if !self.source_reported {
            return waiting_now("等待设备上报音源", "音频模块尚未上报当前音源", "—");
        }
        // 导航是主机本地应用，模块离线时仍可继续；其余音源一律显示未连接。
        if self.source != Source::Navigation && !self.link.online {
            return waiting_now("音频模块未连接", "串口数据不可用", self.source.label());
        }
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
            Source::Usb => {
                media_now(&self.usb, "USB", self.syncing(SYNC_USB_TRACKS), self.link.online)
            }
            Source::Ipod => {
                media_now(&self.ipod, "iPod", self.syncing(SYNC_IPOD_TRACKS), self.link.online)
            }
            Source::Bluetooth => {
                if !self.bt.reported {
                    waiting_now("等待模块上报蓝牙状态", "音频模块在线", "BT")
                } else if !self.bt.connected {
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
                } else {
                    media_now(
                        &self.bt.player,
                        "BT",
                        self.syncing(SYNC_BT_TRACKS),
                        self.link.online,
                    )
                }
            }
            Source::Aux => {
                if !self.aux.reported {
                    waiting_now("等待模块上报 AUX 状态", "音频模块在线", "AUX")
                } else if self.link.present & radio_link::PRESENT_AUX == 0 {
                    waiting_now("AUX 未接入", "模块未检测到线路输入", "AUX")
                } else {
                    NowPlaying {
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
                    }
                }
            }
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
            loading: self.syncing(SYNC_STATIONS) || self.syncing(SYNC_PRESETS),
            module: link.module.clone(),
            port: link.port.clone(),
            frames: link.frames,
            stations_gen: radio.stations_gen,
            presets_gen: radio.presets_gen,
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
    fn view(&self, tracks_loading: bool, devices_loading: bool) -> BluetoothView {
        BluetoothView {
            connected: self.connected,
            device_id: self.device_id,
            device: self.device().map(|d| d.name.clone()).unwrap_or_default(),
            devices: self
                .devices
                .iter()
                .map(|d| BtDeviceView {
                    id: d.id,
                    name: d.name.clone(),
                    kind: d.kind.label(),
                    connected: self.connected && self.device_id == Some(d.id),
                })
                .collect(),
            devices_reported: self.devices_gen > 0,
            devices_gen: self.devices_gen,
            state_reported: self.reported,
            devices_loading,
            player: self.player.view(tracks_loading),
        }
    }
}

impl Player {
    fn view(&self, loading: bool) -> PlayerView {
        PlayerView {
            index: self.index,
            playing: self.playing,
            shuffle: self.shuffle,
            repeat: self.repeat,
            repeat_label: self.repeat.label(),
            count: self.tracks.len(),
            position_ms: self.position_ms,
            duration_ms: self.duration_ms,
            reported: self.reported,
            loading,
            list_gen: self.list_gen,
            tracks: self
                .tracks
                .iter()
                .map(|t| TrackView {
                    title: t.title.clone(),
                    artist: t.artist.clone(),
                    album: t.album.clone(),
                    duration_ms: t.duration_ms,
                    duration_text: fmt_ms(t.duration_ms),
                })
                .collect(),
        }
    }
}

fn waiting_now(title: &str, artist: &str, badge: &'static str) -> NowPlaying {
    NowPlaying {
        title: title.to_string(),
        artist: artist.to_string(),
        album: String::new(),
        duration_ms: 0,
        position_ms: 0,
        duration_text: "--:--".to_string(),
        position_text: "--:--".to_string(),
        playing: false,
        seekable: false,
        badge,
    }
}

fn media_now(player: &Player, badge: &'static str, loading: bool, online: bool) -> NowPlaying {
    if loading {
        return NowPlaying {
            title: "正在同步曲库".to_string(),
            artist: "等待模块传完曲目列表".to_string(),
            album: String::new(),
            duration_ms: player.duration_ms,
            position_ms: player.position_ms,
            duration_text: if player.duration_ms > 0 {
                fmt_ms(player.duration_ms)
            } else {
                "--:--".to_string()
            },
            position_text: "--:--".to_string(),
            playing: false,
            seekable: false,
            badge,
        };
    }
    if !player.reported {
        return waiting_now("等待模块上报播放状态", "音频模块在线 · 等待播放状态", badge);
    }

    let track = player.current();
    let duration = if player.duration_ms > 0 {
        player.duration_ms
    } else {
        track.map(|t| t.duration_ms).unwrap_or(0)
    };
    let position = if duration > 0 {
        player.position_ms.min(duration)
    } else {
        player.position_ms
    };
    NowPlaying {
        title: track
            .map(|t| t.title.clone())
            .unwrap_or_else(|| String::from("等待曲库上报")),
        artist: track
            .map(|t| t.artist.clone())
            .unwrap_or_else(|| String::from("音频模块在线 · 等待曲目元数据")),
        album: track.map(|t| t.album.clone()).unwrap_or_default(),
        duration_ms: duration,
        position_ms: position,
        duration_text: if duration > 0 {
            fmt_ms(duration)
        } else {
            "--:--".to_string()
        },
        position_text: if duration > 0 {
            fmt_ms(position)
        } else {
            "--:--".to_string()
        },
        playing: online && player.playing,
        seekable: online && duration > 0,
        badge,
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
    source_reported: bool,
    volume: u8,
    muted: bool,
    notice: String,
    events: Vec<String>,
    device: DeviceView,
    now: NowPlaying,
    radio: RadioView,
    usb: PlayerView,
    ipod: PlayerView,
    bt: BluetoothView,
    aux: AuxView,
    navigation: NavView,
}

#[derive(Debug, Serialize)]
struct DeviceView {
    /// 本次运行是否启用了串口（`--no-serial` 为 false）
    enabled: bool,
    /// 收到过合法状态帧
    online: bool,
    /// 端口已打开但模块可能还没说话
    port_open: bool,
    port: String,
    baud: u32,
    module: String,
    frames: u64,
    proto: u8,
    /// 可用音源位图
    present: u8,
    source_reported: bool,
    volume_reported: bool,
    muted_reported: bool,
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
    stations_gen: u64,
    presets_gen: u64,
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
    duration_ms: u64,
    /// 是否收到过 PLAYER
    reported: bool,
    /// 该 section 曲库是否正在同步
    loading: bool,
    /// 曲库版本号
    list_gen: u64,
    tracks: Vec<TrackView>,
}

#[derive(Debug, Serialize)]
struct TrackView {
    title: String,
    artist: String,
    album: String,
    duration_ms: u64,
    duration_text: String,
}

#[derive(Debug, Serialize)]
struct BluetoothView {
    connected: bool,
    device_id: Option<u8>,
    device: String,
    devices: Vec<BtDeviceView>,
    /// 设备列表是否已上报（END 或流式合并过）
    devices_reported: bool,
    devices_gen: u64,
    /// 是否收到过 BT_STATE（与 flattened PlayerView.reported 区分开）
    state_reported: bool,
    /// 设备列表正在同步（与 flattened PlayerView.loading 区分开）
    devices_loading: bool,
    #[serde(flatten)]
    player: PlayerView,
}

#[derive(Debug, Serialize)]
struct BtDeviceView {
    id: u8,
    name: String,
    kind: &'static str,
    connected: bool,
}

#[derive(Debug, Serialize)]
struct AuxView {
    gain: u8,
    level: u8,
    reported: bool,
    present: bool,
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
    ConnectDevice { device_id: u8 },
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

    /// `--no-serial` 开发模式：没有模块，但导航仍可本地演示。
    fn enable_dev_mode(&self) {
        let mut state = self.state.lock().unwrap();
        state.enable_dev_mode();
    }

    /// 主循环：推进导航 + 应用音频模块上报 + 广播快照。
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

  --serial <端口>   音频模块串口。Windows 形如 COM5，Linux 形如 /dev/ttyUSB0
                    （等价于环境变量 SERIAL_PORT）
  --baud <波特率>   默认 921600（等价于环境变量 SERIAL_BAUD；适配器不支持时显式覆盖）
  --port <端口>     HTTP 监听端口，默认 8899（等价于环境变量 PORT）
  --no-serial       不启用音频模块串口，仅供开发 / CI：音频源恒显示未连接，
                    导航仍可本地进入和演示
  --help, -h        显示本帮助

收音机、USB、蓝牙、iPod、AUX 的状态全部来自模块上报，主机不再自造数据。
因此既没给 --serial / SERIAL_PORT、又没给 --no-serial 时，程序直接退出。";

struct Options {
    /// `None` 表示本次运行不启用音频模块串口（仅 `--no-serial`）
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
                "未指定音频模块串口。用 --serial COM5 指定；开发 / CI 场景请显式加 --no-serial"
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
        baud: baud.unwrap_or(921_600),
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
                eprintln!("启动失败：打不开音频模块串口 {reason}");
                eprintln!("\n{USAGE}");
                print_available_ports();
                exit(1);
            }
        },
        None => {
            app.enable_dev_mode();
            println!("已按 --no-serial 启动：音频源数据显示未连接，导航仍可本地演示。");
        }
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
        Some(name) => println!("  音频模块串口：{name} @ {}（协议见 docs/serial-protocol.md）", options.baud),
        None => println!("  音频模块串口：未启用（开发模式）"),
    }

    axum::serve(listener, router).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests;
