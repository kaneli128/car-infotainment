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

use std::collections::VecDeque;
use std::net::SocketAddr;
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
use tokio::sync::broadcast;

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
// 电台表
// ---------------------------------------------------------------------------

struct StationDef {
    band: Band,
    freq: f64,
    name: &'static str,
    rds: &'static str,
}

const STATIONS: [StationDef; 9] = [
    StationDef { band: Band::Fm, freq: 88.7, name: "中央音乐之声", rds: "MUSIC RADIO · 正在播出：经典金曲" },
    StationDef { band: Band::Fm, freq: 91.5, name: "城市交通广播", rds: "TRAFFIC · 路况播报 每 15 分钟" },
    StationDef { band: Band::Fm, freq: 97.4, name: "环球新闻资讯", rds: "NEWS · 整点新闻 正在播出" },
    StationDef { band: Band::Fm, freq: 101.7, name: "城市音乐台", rds: "CITY MUSIC · 晚高峰音乐时段" },
    StationDef { band: Band::Fm, freq: 103.9, name: "经典老歌", rds: "OLDIES · 80/90 年代华语经典" },
    StationDef { band: Band::Fm, freq: 105.2, name: "体育直播间", rds: "SPORTS · 赛事直播中" },
    StationDef { band: Band::Am, freq: 720.0, name: "华夏新闻广播", rds: "AM NEWS · 中波新闻台" },
    StationDef { band: Band::Am, freq: 900.0, name: "经济之声", rds: "ECONOMY · 财经资讯" },
    StationDef { band: Band::Am, freq: 1215.0, name: "戏曲频道", rds: "OPERA · 传统戏曲欣赏" },
];

fn find_station(band: Band, freq: f64) -> Option<&'static StationDef> {
    STATIONS
        .iter()
        .find(|s| s.band == band && (s.freq - freq).abs() < 0.05)
}

fn signal_for(band: Band, freq: f64) -> u8 {
    if let Some(st) = find_station(band, freq) {
        let seed = (st.freq * 10.0) as u32;
        62 + (seed % 30) as u8
    } else {
        6 + ((freq as u32) % 12) as u8
    }
}

// ---------------------------------------------------------------------------
// 收音机
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Preset {
    slot: usize,
    band: Band,
    freq: f64,
    label: &'static str,
}

#[derive(Debug, Clone)]
struct Radio {
    band: Band,
    freq: f64,
    station: String,
    rds: String,
    stereo: bool,
    signal: u8,
    has_signal: bool,
    presets: Vec<Preset>,
}

impl Radio {
    fn new() -> Self {
        let mut radio = Self {
            band: Band::Fm,
            freq: 101.7,
            station: String::new(),
            rds: String::new(),
            stereo: false,
            signal: 0,
            has_signal: false,
            presets: vec![
                Preset { slot: 1, band: Band::Fm, freq: 88.7, label: "中央音乐之声" },
                Preset { slot: 2, band: Band::Fm, freq: 91.5, label: "城市交通" },
                Preset { slot: 3, band: Band::Fm, freq: 101.7, label: "城市音乐台" },
                Preset { slot: 4, band: Band::Fm, freq: 103.9, label: "经典老歌" },
                Preset { slot: 5, band: Band::Am, freq: 720.0, label: "华夏新闻" },
                Preset { slot: 6, band: Band::Am, freq: 1215.0, label: "戏曲频道" },
            ],
        };
        radio.tune_to(Band::Fm, 101.7);
        radio
    }

    /// 调谐到指定频点：钳制范围、对齐步进、匹配电台表。
    fn tune_to(&mut self, band: Band, freq: f64) {
        let clamped = freq.clamp(band.min(), band.max());
        let snapped = (clamped / band.step()).round() * band.step();
        self.band = band;
        self.freq = match band {
            Band::Fm => (snapped * 10.0).round() / 10.0,
            Band::Am => snapped.round(),
        };

        match find_station(self.band, self.freq) {
            Some(st) => {
                self.station = st.name.to_string();
                self.rds = st.rds.to_string();
                self.stereo = self.band == Band::Fm;
                self.has_signal = true;
            }
            None => {
                self.station = "无信号".to_string();
                self.rds = "未锁定电台，请重新搜台".to_string();
                self.stereo = false;
                self.has_signal = false;
            }
        }
        self.signal = signal_for(self.band, self.freq);
    }

    fn step_tune(&mut self, forward: bool) {
        let delta = if forward { self.band.step() } else { -self.band.step() };
        let band = self.band;
        let freq = self.freq + delta;
        self.tune_to(band, freq);
    }

    /// 搜台：跳到当前波段内相邻的已知电台，首尾循环。
    fn seek(&mut self, forward: bool) {
        let mut freqs: Vec<f64> = STATIONS
            .iter()
            .filter(|s| s.band == self.band)
            .map(|s| s.freq)
            .collect();
        freqs.sort_by(|a, b| a.partial_cmp(b).unwrap());
        if freqs.is_empty() {
            return;
        }
        let target = if forward {
            freqs
                .iter()
                .find(|f| **f > self.freq + 0.01)
                .copied()
                .unwrap_or(freqs[0])
        } else {
            freqs
                .iter()
                .rev()
                .find(|f| **f < self.freq - 0.01)
                .copied()
                .unwrap_or(*freqs.last().unwrap())
        };
        let band = self.band;
        self.tune_to(band, target);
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

struct AppState {
    source: Source,
    volume: u8,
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
}

impl AppState {
    fn new() -> Self {
        let mut state = Self {
            source: Source::Radio,
            volume: 22,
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
            Source::Radio => {
                let base = signal_for(self.radio.band, self.radio.freq) as i32;
                let jitter = (next_rand(&mut self.rng) % 7) as i32 - 3;
                self.radio.signal = (base + jitter).clamp(0, 100) as u8;
            }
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
                    self.radio.seek(true);
                    let text = freq_text(self.radio.band, self.radio.freq);
                    self.log(format!("搜台 → {text}"));
                }
                Source::Navigation => self.switch_destination(true),
                _ => match self.bump_current(true) {
                    Some(title) => self.log(format!("下一曲：{title}")),
                    None => self.log("当前音源没有可播放曲目"),
                },
            },

            Command::Prev => match source {
                Source::Radio => {
                    self.radio.seek(false);
                    let text = freq_text(self.radio.band, self.radio.freq);
                    self.log(format!("搜台 → {text}"));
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
                self.volume = value.min(VOLUME_MAX);
                if self.volume > 0 {
                    self.muted = false;
                }
                self.log(format!("音量 {}", self.volume));
            }

            Command::VolumeStep { delta } => {
                let value = self.volume as i16 + delta as i16;
                self.volume = value.clamp(0, VOLUME_MAX as i16) as u8;
                if self.volume > 0 {
                    self.muted = false;
                }
                self.log(format!("音量 {}", self.volume));
            }

            Command::ToggleMute => {
                self.muted = !self.muted;
                self.log(if self.muted { "已静音" } else { "取消静音" });
            }

            Command::SetMute { value } => {
                self.muted = value;
                self.log(if value { "已静音" } else { "取消静音" });
            }

            Command::SetBand { band } => {
                if band == self.radio.band {
                    return;
                }
                let target = STATIONS
                    .iter()
                    .find(|s| s.band == band)
                    .map(|s| s.freq)
                    .unwrap_or(band.min());
                self.radio.tune_to(band, target);
                self.log(format!("切换到 {} 波段", band.label()));
            }

            Command::Tune { direction } => {
                self.radio.step_tune(matches!(direction, Direction::Up));
                let text = freq_text(self.radio.band, self.radio.freq);
                self.log(format!("调谐 {text}"));
            }

            Command::SeekStation { direction } => {
                self.radio.seek(matches!(direction, Direction::Up));
                let text = freq_text(self.radio.band, self.radio.freq);
                self.log(format!("搜台 → {text}"));
            }

            Command::SelectPreset { slot } => {
                let preset = self.radio.presets.iter().find(|p| p.slot == slot).cloned();
                if let Some(preset) = preset {
                    self.radio.tune_to(preset.band, preset.freq);
                    self.log(format!("预设 P{} · {}", preset.slot, freq_text(preset.band, preset.freq)));
                }
            }

            Command::SelectStation { band, freq } => {
                self.radio.tune_to(band, freq);
                let name = self.radio.station.clone();
                self.log(format!("锁定 {name}"));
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

    fn now_playing(&self) -> NowPlaying {
        match self.source {
            Source::Radio => {
                let radio = &self.radio;
                NowPlaying {
                    title: radio.station.clone(),
                    artist: format!("{} · {}", radio.band.label(), freq_text(radio.band, radio.freq)),
                    album: radio.rds.clone(),
                    duration_ms: 0,
                    position_ms: 0,
                    duration_text: "LIVE".to_string(),
                    position_text: "直播中".to_string(),
                    playing: radio.has_signal,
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
        RadioView {
            band: self.radio.band,
            freq: self.radio.freq,
            freq_display: format!(
                "{}",
                match self.radio.band {
                    Band::Fm => format!("{:.1}", self.radio.freq),
                    Band::Am => format!("{:.0}", self.radio.freq),
                }
            ),
            freq_text: freq_text(self.radio.band, self.radio.freq),
            unit: self.radio.band.unit(),
            step: self.radio.band.step(),
            station: self.radio.station.clone(),
            rds: self.radio.rds.clone(),
            stereo: self.radio.stereo,
            signal: self.radio.signal,
            presets: self
                .radio
                .presets
                .iter()
                .map(|p| PresetView {
                    slot: p.slot,
                    label: p.label,
                    freq_text: freq_text(p.band, p.freq),
                    active: p.band == self.radio.band && (p.freq - self.radio.freq).abs() < 0.05,
                })
                .collect(),
            stations: STATIONS
                .iter()
                .filter(|s| s.band == self.radio.band)
                .map(|s| StationView {
                    name: s.name,
                    band: s.band,
                    freq: s.freq,
                    freq_text: freq_text(s.band, s.freq),
                    active: s.band == self.radio.band && (s.freq - self.radio.freq).abs() < 0.05,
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
    freq_display: String,
    freq_text: String,
    unit: &'static str,
    step: f64,
    station: String,
    rds: String,
    stereo: bool,
    signal: u8,
    presets: Vec<PresetView>,
    stations: Vec<StationView>,
}

#[derive(Debug, Serialize)]
struct PresetView {
    slot: usize,
    label: &'static str,
    freq_text: String,
    active: bool,
}

#[derive(Debug, Serialize)]
struct StationView {
    name: &'static str,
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

    fn spawn_ticker(self) {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(TICK_MS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                {
                    let mut state = self.state.lock().unwrap();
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = App::new();
    app.clone().spawn_ticker();

    let router = Router::new()
        .route("/", get(index))
        .route("/style.css", get(style))
        .route("/app.js", get(script))
        .route("/api/state", get(api_state))
        .route("/ws", get(ws_handler))
        .with_state(app);

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8899);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;

    println!("车载娱乐系统已启动");
    println!("  本机访问：http://127.0.0.1:{port}");
    println!("  局域网：  http://<本机 IP>:{port}   (同一网络下的平板/手机可作副屏)");
    println!("  WebSocket：ws://127.0.0.1:{port}/ws");
    println!("  状态快照：http://127.0.0.1:{port}/api/state");

    axum::serve(listener, router).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fm_tuning_snaps_to_station() {
        let mut radio = Radio::new();
        radio.tune_to(Band::Fm, 101.73);
        assert_eq!(radio.freq, 101.7);
        assert!(radio.has_signal);
        assert_eq!(radio.station, "城市音乐台");
        assert!(radio.stereo);
    }

    #[test]
    fn tuning_clamps_to_band_range() {
        let mut radio = Radio::new();
        radio.tune_to(Band::Fm, 200.0);
        assert_eq!(radio.freq, 108.0);
        radio.tune_to(Band::Am, 100.0);
        assert_eq!(radio.freq, 531.0);
        assert!(!radio.has_signal);
    }

    #[test]
    fn seek_wraps_around_station_table() {
        let mut radio = Radio::new();
        radio.tune_to(Band::Fm, 105.2);
        radio.seek(true);
        assert_eq!(radio.freq, 88.7); // 末尾回到首个 FM 电台
        radio.seek(false);
        assert_eq!(radio.freq, 105.2);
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
