//! 音频模块 · 串口链路层
//!
//! 上下行同构的一种帧：
//!
//! ```text
//! 0x5A 0xA5 | LEN | PAYLOAD[0..LEN] | CHK
//! ```
//!
//! * `LEN` 是 payload 的字节数（不含帧头与校验），0..=255。
//! * `CHK` 是 `LEN` 与全部 payload 字节的 8 位加法，溢出直接回绕（等价于 mod 256）。
//! * `PAYLOAD[0]` 是消息号，其余字段按消息号定义，多字节整数一律大端。
//!
//! 这一层只管字节与字段，不认识应用状态：上行解成 [`UpMsg`]，下行由 [`DownCmd`] 生成字节。

use std::fmt;

/// 帧起始符
pub const SOH: u8 = 0x5A;
/// 帧第二字节
pub const SOL: u8 = 0xA5;
/// 一帧的固定开销：帧头 2 + 长度 1 + 校验 1
pub const OVERHEAD: usize = 4;
/// payload 上限（LEN 是单字节）
pub const MAX_PAYLOAD: usize = 255;

// ---- 音源 / 媒体 section 线码（两者共用同一张表）----
pub const SRC_RADIO: u8 = 0;
pub const SRC_USB: u8 = 1;
pub const SRC_BLUETOOTH: u8 = 2;
pub const SRC_IPOD: u8 = 3;
pub const SRC_AUX: u8 = 4;
pub const SRC_NAVIGATION: u8 = 5;

// ---- 上行消息号（模块 → 主机）----
pub const UP_STATUS: u8 = 0x01;
pub const UP_NAME: u8 = 0x02;
pub const UP_RTEXT: u8 = 0x03;
pub const UP_PRESET: u8 = 0x04;
pub const UP_STATION: u8 = 0x05;
pub const UP_LIST_SYNC: u8 = 0x06;
pub const UP_ACK: u8 = 0x07;
pub const UP_INFO: u8 = 0x08;
pub const UP_SOURCE: u8 = 0x09;
pub const UP_PLAYER: u8 = 0x0A;
pub const UP_TRACK: u8 = 0x0B;
pub const UP_BT_DEVICE: u8 = 0x0C;
pub const UP_BT_STATE: u8 = 0x0D;
pub const UP_AUX: u8 = 0x0E;
pub const UP_CAPS: u8 = 0x0F;

// ---- 下行消息号（主机 → 模块）----
pub const DOWN_SET_BAND: u8 = 0x81;
pub const DOWN_TUNE_STEP: u8 = 0x82;
pub const DOWN_SET_FREQ: u8 = 0x83;
pub const DOWN_SEEK: u8 = 0x84;
pub const DOWN_SELECT_PRESET: u8 = 0x85;
pub const DOWN_STORE_PRESET: u8 = 0x86;
pub const DOWN_SET_VOLUME: u8 = 0x87;
pub const DOWN_SET_MUTE: u8 = 0x88;
pub const DOWN_QUERY_STATUS: u8 = 0x90;
pub const DOWN_QUERY_LIST: u8 = 0x91;
pub const DOWN_SET_SOURCE: u8 = 0x92;
pub const DOWN_PLAY_PAUSE: u8 = 0x93;
pub const DOWN_NEXT: u8 = 0x94;
pub const DOWN_PREV: u8 = 0x95;
pub const DOWN_SEEK_MEDIA: u8 = 0x96;
pub const DOWN_SELECT_TRACK: u8 = 0x97;
pub const DOWN_TOGGLE_SHUFFLE: u8 = 0x98;
pub const DOWN_CYCLE_REPEAT: u8 = 0x99;
pub const DOWN_CONNECT_DEVICE: u8 = 0x9A;
pub const DOWN_SET_AUX_GAIN: u8 = 0x9B;
pub const DOWN_QUERY_ALL: u8 = 0x9C;

/// 波段编码
pub const BAND_FM: u8 = 0x00;
pub const BAND_AM: u8 = 0x01;

/// STATUS 帧 flags 位定义
pub const FLAG_STEREO: u8 = 1 << 0;
pub const FLAG_LOCKED: u8 = 1 << 1;
pub const FLAG_PLAYING: u8 = 1 << 2;
pub const FLAG_RDS: u8 = 1 << 3;
/// 全局静音。静音不改变 bit2 的"音频输出开启"语义。
pub const FLAG_MUTED: u8 = 1 << 4;

/// PLAYER 帧 flags 位定义
pub const PLAYER_PLAYING: u8 = 1 << 0;
pub const PLAYER_SHUFFLE: u8 = 1 << 1;

/// 循环模式
#[allow(dead_code)]
pub const REPEAT_OFF: u8 = 0;
#[allow(dead_code)]
pub const REPEAT_ALL: u8 = 1;
pub const REPEAT_ONE: u8 = 2;

/// LIST_SYNC mask 位定义
pub const SYNC_STATIONS: u8 = 1 << 0;
pub const SYNC_PRESETS: u8 = 1 << 1;
pub const SYNC_USB_TRACKS: u8 = 1 << 2;
pub const SYNC_IPOD_TRACKS: u8 = 1 << 3;
pub const SYNC_BT_TRACKS: u8 = 1 << 4;
pub const SYNC_BT_DEVICES: u8 = 1 << 5;
/// 当前协议认识的列表位；其余位一律按非法丢弃。
pub const SYNC_KNOWN_MASK: u8 =
    SYNC_STATIONS | SYNC_PRESETS | SYNC_USB_TRACKS | SYNC_IPOD_TRACKS | SYNC_BT_TRACKS | SYNC_BT_DEVICES;

/// LIST_SYNC phase 取值
pub const SYNC_BEGIN: u8 = 0x00;
pub const SYNC_END: u8 = 0x01;

/// CAPS.present_mask 位定义：模块当前接得上的音源。
#[allow(dead_code)]
pub const PRESENT_RADIO: u8 = 1 << 0;
#[allow(dead_code)]
pub const PRESENT_USB: u8 = 1 << 1;
#[allow(dead_code)]
pub const PRESENT_BLUETOOTH: u8 = 1 << 2;
#[allow(dead_code)]
pub const PRESENT_IPOD: u8 = 1 << 3;
pub const PRESENT_AUX: u8 = 1 << 4;
#[allow(dead_code)]
pub const PRESENT_NAVIGATION: u8 = 1 << 5;

/// 当前协议版本。
#[allow(dead_code)]
pub const PROTO_VERSION: u8 = 2;

/// 蓝牙设备类型线码。
pub const BT_KIND_PHONE: u8 = 0x00;
pub const BT_KIND_SPEAKER: u8 = 0x01;

/// 单条 TRACK 文本字段上限（按 UTF-8 字节计）。
pub const MAX_TRACK_TITLE: usize = 96;
pub const MAX_TRACK_ARTIST: usize = 64;
pub const MAX_TRACK_ALBUM: usize = 80;
/// 蓝牙设备名上限。
pub const MAX_BT_NAME: usize = 64;

/// 媒体 section。线码与 [`SRC_USB`] / [`SRC_BLUETOOTH`] / [`SRC_IPOD`] 一致。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaSection {
    Usb,
    Bluetooth,
    Ipod,
}

impl MediaSection {
    pub fn from_wire(code: u8) -> Option<Self> {
        match code {
            SRC_USB => Some(Self::Usb),
            SRC_BLUETOOTH => Some(Self::Bluetooth),
            SRC_IPOD => Some(Self::Ipod),
            _ => None,
        }
    }

    pub fn to_wire(self) -> u8 {
        match self {
            Self::Usb => SRC_USB,
            Self::Bluetooth => SRC_BLUETOOTH,
            Self::Ipod => SRC_IPOD,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Usb => "USB",
            Self::Bluetooth => "蓝牙",
            Self::Ipod => "iPod",
        }
    }
}

/// 蓝牙设备类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BtKind {
    Phone,
    Speaker,
}

impl BtKind {
    pub fn from_wire(code: u8) -> Option<Self> {
        match code {
            BT_KIND_PHONE => Some(Self::Phone),
            BT_KIND_SPEAKER => Some(Self::Speaker),
            _ => None,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Phone => "phone",
            Self::Speaker => "speaker",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkError {
    /// payload 超过单字节长度上限
    TooLong(usize),
    /// payload 长度不够，字段被截断
    Truncated { msg: u8, need: usize, got: usize },
    /// 未知消息号
    UnknownMsg(u8),
    /// 未知枚举取值（波段、方向等）
    BadField(&'static str, u8),
    /// 文本字段超过协议上限
    Overlong {
        field: &'static str,
        max: usize,
        got: usize,
    },
    /// 字段解析完后还有多余字节
    Trailing { msg: u8, parsed: usize, got: usize },
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LinkError::TooLong(n) => write!(f, "payload 过长（{n} > {MAX_PAYLOAD}）"),
            LinkError::Truncated { msg, need, got } => {
                write!(f, "消息 0x{msg:02X} 长度不足：需要 {need} 字节，实到 {got}")
            }
            LinkError::UnknownMsg(m) => write!(f, "未知消息号 0x{m:02X}"),
            LinkError::BadField(name, v) => write!(f, "字段 {name} 取值非法 0x{v:02X}"),
            LinkError::Overlong { field, max, got } => {
                write!(f, "字段 {field} 过长（{got} > {max}）")
            }
            LinkError::Trailing { msg, parsed, got } => {
                write!(f, "消息 0x{msg:02X} 有 {got} 字节，解析完 {parsed} 字节后仍有多余数据")
            }
        }
    }
}

/// 校验和：长度字节与全部 payload 做 8 位回绕加法。
pub fn checksum(len: u8, payload: &[u8]) -> u8 {
    payload.iter().fold(len, |acc, b| acc.wrapping_add(*b))
}

/// 把 payload 封成完整的一帧。
pub fn encode(payload: &[u8]) -> Result<Vec<u8>, LinkError> {
    if payload.len() > MAX_PAYLOAD {
        return Err(LinkError::TooLong(payload.len()));
    }
    let len = payload.len() as u8;
    let mut frame = Vec::with_capacity(OVERHEAD + payload.len());
    frame.push(SOH);
    frame.push(SOL);
    frame.push(len);
    frame.extend_from_slice(payload);
    frame.push(checksum(len, payload));
    Ok(frame)
}

// ---------------------------------------------------------------------------
// 上行解码
// ---------------------------------------------------------------------------

/// 当前接收状态（STATUS 帧）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    pub band: u8,
    /// FM 单位 0.1MHz，AM 单位 1kHz
    pub freq_raw: u16,
    /// 0..=100
    pub signal: u8,
    /// 功放当前音量，与下行 `SET_VOLUME` 同一刻度（0..=40）。
    /// 主机显示哪个音量，以这里为准 —— 它可能被实体旋钮或方向盘改过。
    pub volume: u8,
    pub stereo: bool,
    pub locked: bool,
    pub playing: bool,
    pub rds_valid: bool,
    /// 全局静音。音量与静音都以模块上报为准。
    pub muted: bool,
}

/// 一条已解码的上行消息
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpMsg {
    Status(Status),
    StationName(String),
    RadioText(String),
    Preset {
        slot: u8,
        band: u8,
        freq_raw: u16,
        label: String,
    },
    Station {
        band: u8,
        freq_raw: u16,
        name: String,
    },
    /// 列表传输边界：`begin` 为真表示模块即将重传 `mask` 指定的列表。
    /// 一次传输只允许一个列表位（由 `decode` 校验）。
    ListSync {
        begin: bool,
        mask: u8,
    },
    Ack {
        seq: u8,
        cmd: u8,
        ok: bool,
    },
    ModuleInfo(String),
    /// 当前音源
    Source {
        source: u8,
    },
    /// 某个媒体 section 的播放状态快照
    Player {
        section: MediaSection,
        index: u16,
        position_ms: u32,
        duration_ms: u32,
        playing: bool,
        shuffle: bool,
        repeat: u8,
    },
    /// 某个媒体 section 曲库里的一条
    Track {
        section: MediaSection,
        index: u16,
        duration_ms: u32,
        title: String,
        artist: String,
        album: String,
    },
    BtDevice {
        device_id: u8,
        kind: BtKind,
        name: String,
    },
    BtState {
        connected: bool,
        device_id: u8,
    },
    Aux {
        gain: u8,
        level: u8,
    },
    /// 协议版本 + 当前可用音源位图
    Caps {
        proto: u8,
        present: u8,
    },
}

/// 线码频率还原成 MHz / kHz 浮点值。
pub fn freq_from_wire(band: u8, raw: u16) -> f64 {
    match band {
        BAND_AM => raw as f64,
        _ => raw as f64 / 10.0,
    }
}

/// 浮点频率折算成线码。
pub fn freq_to_wire(band: u8, freq: f64) -> u16 {
    let raw = match band {
        BAND_AM => freq.round(),
        _ => (freq * 10.0).round(),
    };
    raw.clamp(0.0, u16::MAX as f64) as u16
}

fn need(payload: &[u8], msg: u8, len: usize) -> Result<(), LinkError> {
    if payload.len() >= len {
        Ok(())
    } else {
        Err(LinkError::Truncated {
            msg,
            need: len,
            got: payload.len(),
        })
    }
}

fn text(payload: &[u8], from: usize) -> String {
    String::from_utf8_lossy(&payload[from..]).into_owned()
}

fn be16(payload: &[u8], at: usize) -> u16 {
    u16::from_be_bytes([payload[at], payload[at + 1]])
}

/// 带边界检查的字段游标。所有变长/多字节消息都从这里读，
/// 保证"少字节"和"多字节"都能在解码阶段被抓住。
struct Cursor<'a> {
    data: &'a [u8],
    at: usize,
    msg: u8,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8], msg: u8) -> Self {
        Self { data, at: 0, msg }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], LinkError> {
        if self.at + n > self.data.len() {
            return Err(LinkError::Truncated {
                msg: self.msg,
                need: self.at + n,
                got: self.data.len(),
            });
        }
        let out = &self.data[self.at..self.at + n];
        self.at += n;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, LinkError> {
        Ok(self.take(1)?[0])
    }

    fn be16(&mut self) -> Result<u16, LinkError> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn be32(&mut self) -> Result<u32, LinkError> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn text(&mut self, field: &'static str, max: usize) -> Result<String, LinkError> {
        let len = self.u8()? as usize;
        if len > max {
            return Err(LinkError::Overlong {
                field,
                max,
                got: len,
            });
        }
        let bytes = self.take(len)?;
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }

    fn finish(&self) -> Result<(), LinkError> {
        if self.at == self.data.len() {
            Ok(())
        } else {
            Err(LinkError::Trailing {
                msg: self.msg,
                parsed: self.at,
                got: self.data.len(),
            })
        }
    }
}

/// 解一帧 payload（不含帧头、长度与校验）。
pub fn decode(payload: &[u8]) -> Result<UpMsg, LinkError> {
    if payload.is_empty() {
        return Err(LinkError::Truncated {
            msg: 0,
            need: 1,
            got: 0,
        });
    }
    let msg = payload[0];
    match msg {
        UP_STATUS => {
            need(payload, msg, 7)?;
            let flags = payload[5];
            Ok(UpMsg::Status(Status {
                band: payload[1],
                freq_raw: be16(payload, 2),
                signal: payload[4],
                volume: payload[6],
                stereo: flags & FLAG_STEREO != 0,
                locked: flags & FLAG_LOCKED != 0,
                playing: flags & FLAG_PLAYING != 0,
                rds_valid: flags & FLAG_RDS != 0,
                muted: flags & FLAG_MUTED != 0,
            }))
        }
        UP_NAME => Ok(UpMsg::StationName(text(payload, 1))),
        UP_RTEXT => Ok(UpMsg::RadioText(text(payload, 1))),
        UP_PRESET => {
            need(payload, msg, 5)?;
            Ok(UpMsg::Preset {
                slot: payload[1],
                band: payload[2],
                freq_raw: be16(payload, 3),
                label: text(payload, 5),
            })
        }
        UP_STATION => {
            need(payload, msg, 4)?;
            Ok(UpMsg::Station {
                band: payload[1],
                freq_raw: be16(payload, 2),
                name: text(payload, 4),
            })
        }
        UP_LIST_SYNC => {
            need(payload, msg, 3)?;
            // phase 只认 BEGIN / END 两个值。乱码不能当成 END —— 那会让主机拿半截
            // 暂存列表去整块替换生效列表，UI 上的电台表说没就没。
            let begin = match payload[1] {
                SYNC_BEGIN => true,
                SYNC_END => false,
                other => return Err(LinkError::BadField("LIST_SYNC.phase", other)),
            };
            let mask = payload[2];
            // 一次同步只允许一个已知列表位：多 bit 会让"哪个 END 对应哪次 BEGIN"
            // 变得含糊，也容易误清空别的列表。
            if mask == 0 || mask & !SYNC_KNOWN_MASK != 0 || mask.count_ones() != 1 {
                return Err(LinkError::BadField("LIST_SYNC.mask", mask));
            }
            Ok(UpMsg::ListSync { begin, mask })
        }
        UP_ACK => {
            need(payload, msg, 4)?;
            Ok(UpMsg::Ack {
                seq: payload[1],
                cmd: payload[2],
                ok: payload[3] == 0,
            })
        }
        UP_INFO => Ok(UpMsg::ModuleInfo(text(payload, 1))),
        UP_SOURCE => {
            need(payload, msg, 2)?;
            let source = payload[1];
            if source > SRC_NAVIGATION {
                return Err(LinkError::BadField("SOURCE.source", source));
            }
            Ok(UpMsg::Source { source })
        }
        UP_PLAYER => {
            let mut c = Cursor::new(&payload[1..], msg);
            let section_code = c.u8()?;
            let section = MediaSection::from_wire(section_code)
                .ok_or(LinkError::BadField("PLAYER.section", section_code))?;
            let index = c.be16()?;
            let position_ms = c.be32()?;
            let duration_ms = c.be32()?;
            let flags = c.u8()?;
            let repeat = c.u8()?;
            c.finish()?;
            if repeat > REPEAT_ONE {
                return Err(LinkError::BadField("PLAYER.repeat", repeat));
            }
            Ok(UpMsg::Player {
                section,
                index,
                position_ms,
                duration_ms,
                playing: flags & PLAYER_PLAYING != 0,
                shuffle: flags & PLAYER_SHUFFLE != 0,
                repeat,
            })
        }
        UP_TRACK => {
            let mut c = Cursor::new(&payload[1..], msg);
            let section_code = c.u8()?;
            let section = MediaSection::from_wire(section_code)
                .ok_or(LinkError::BadField("TRACK.section", section_code))?;
            let index = c.be16()?;
            let duration_ms = c.be32()?;
            let title = c.text("TRACK.title", MAX_TRACK_TITLE)?;
            let artist = c.text("TRACK.artist", MAX_TRACK_ARTIST)?;
            let album = c.text("TRACK.album", MAX_TRACK_ALBUM)?;
            c.finish()?;
            Ok(UpMsg::Track {
                section,
                index,
                duration_ms,
                title,
                artist,
                album,
            })
        }
        UP_BT_DEVICE => {
            let mut c = Cursor::new(&payload[1..], msg);
            let device_id = c.u8()?;
            let kind_code = c.u8()?;
            let kind = BtKind::from_wire(kind_code)
                .ok_or(LinkError::BadField("BT_DEVICE.kind", kind_code))?;
            let name = c.text("BT_DEVICE.name", MAX_BT_NAME)?;
            c.finish()?;
            Ok(UpMsg::BtDevice {
                device_id,
                kind,
                name,
            })
        }
        UP_BT_STATE => {
            let mut c = Cursor::new(&payload[1..], msg);
            let connected = match c.u8()? {
                0 => false,
                1 => true,
                other => return Err(LinkError::BadField("BT_STATE.connected", other)),
            };
            let device_id = c.u8()?;
            c.finish()?;
            Ok(UpMsg::BtState {
                connected,
                device_id,
            })
        }
        UP_AUX => {
            let mut c = Cursor::new(&payload[1..], msg);
            let gain = c.u8()?;
            let level = c.u8()?;
            c.finish()?;
            Ok(UpMsg::Aux { gain, level })
        }
        UP_CAPS => {
            let mut c = Cursor::new(&payload[1..], msg);
            let proto = c.u8()?;
            let present = c.u8()?;
            c.finish()?;
            Ok(UpMsg::Caps { proto, present })
        }
        other => Err(LinkError::UnknownMsg(other)),
    }
}

// ---------------------------------------------------------------------------
// 下行编码
// ---------------------------------------------------------------------------

/// 主机要下发给模块的一条控制命令。
///
/// 只派生 `PartialEq`：`SetFreq` 带 `f64`，`Eq` 的自反性在 NaN 上不成立，derive 会直接报错。
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DownCmd {
    SetBand { band: u8 },
    TuneStep { forward: bool },
    SetFreq { band: u8, freq: f64 },
    /// 收音机搜台（0x84），不是媒体下一曲。
    Seek { forward: bool },
    SelectPreset { slot: u8 },
    /// 音量真值在模块：这里只请求，模块用 STATUS 回报最终值。
    SetVolume { value: u8 },
    SetMute { muted: bool },
    QueryStatus,
    /// 保留给手工/调试；主机连接与恢复统一用 QueryAll。
    #[allow(dead_code)]
    QueryList,
    SetSource { source: u8 },
    PlayPause { section: MediaSection },
    Next { section: MediaSection },
    Prev { section: MediaSection },
    SeekMedia { section: MediaSection, position_ms: u32 },
    SelectTrack { section: MediaSection, index: u16 },
    ToggleShuffle { section: MediaSection },
    CycleRepeat { section: MediaSection },
    ConnectDevice { device_id: u8 },
    SetAuxGain { gain: u8 },
    QueryAll,
}

impl DownCmd {
    pub fn id(self) -> u8 {
        match self {
            DownCmd::SetBand { .. } => DOWN_SET_BAND,
            DownCmd::TuneStep { .. } => DOWN_TUNE_STEP,
            DownCmd::SetFreq { .. } => DOWN_SET_FREQ,
            DownCmd::Seek { .. } => DOWN_SEEK,
            DownCmd::SelectPreset { .. } => DOWN_SELECT_PRESET,
            DownCmd::SetVolume { .. } => DOWN_SET_VOLUME,
            DownCmd::SetMute { .. } => DOWN_SET_MUTE,
            DownCmd::QueryStatus => DOWN_QUERY_STATUS,
            DownCmd::QueryList => DOWN_QUERY_LIST,
            DownCmd::SetSource { .. } => DOWN_SET_SOURCE,
            DownCmd::PlayPause { .. } => DOWN_PLAY_PAUSE,
            DownCmd::Next { .. } => DOWN_NEXT,
            DownCmd::Prev { .. } => DOWN_PREV,
            DownCmd::SeekMedia { .. } => DOWN_SEEK_MEDIA,
            DownCmd::SelectTrack { .. } => DOWN_SELECT_TRACK,
            DownCmd::ToggleShuffle { .. } => DOWN_TOGGLE_SHUFFLE,
            DownCmd::CycleRepeat { .. } => DOWN_CYCLE_REPEAT,
            DownCmd::ConnectDevice { .. } => DOWN_CONNECT_DEVICE,
            DownCmd::SetAuxGain { .. } => DOWN_SET_AUX_GAIN,
            DownCmd::QueryAll => DOWN_QUERY_ALL,
        }
    }

    /// 消息号 + 序号 + 参数。`seq` 由调用方维护，模块在 ACK 里原样回显。
    pub fn payload(self, seq: u8) -> Vec<u8> {
        let mut out = vec![self.id(), seq];
        match self {
            DownCmd::SetBand { band } => out.push(band),
            DownCmd::TuneStep { forward } => out.push(if forward { 1 } else { 0 }),
            DownCmd::SetFreq { band, freq } => {
                out.push(band);
                out.extend_from_slice(&freq_to_wire(band, freq).to_be_bytes());
            }
            DownCmd::Seek { forward } => out.push(if forward { 1 } else { 0 }),
            DownCmd::SelectPreset { slot } => out.push(slot),
            DownCmd::SetVolume { value } => out.push(value),
            DownCmd::SetMute { muted } => out.push(muted as u8),
            DownCmd::QueryStatus => {}
            DownCmd::QueryList => out.push(SYNC_STATIONS | SYNC_PRESETS),
            DownCmd::SetSource { source } => out.push(source),
            DownCmd::PlayPause { section } => out.push(section.to_wire()),
            DownCmd::Next { section } => out.push(section.to_wire()),
            DownCmd::Prev { section } => out.push(section.to_wire()),
            DownCmd::SeekMedia {
                section,
                position_ms,
            } => {
                out.push(section.to_wire());
                out.extend_from_slice(&position_ms.to_be_bytes());
            }
            DownCmd::SelectTrack { section, index } => {
                out.push(section.to_wire());
                out.extend_from_slice(&index.to_be_bytes());
            }
            DownCmd::ToggleShuffle { section } => out.push(section.to_wire()),
            DownCmd::CycleRepeat { section } => out.push(section.to_wire()),
            DownCmd::ConnectDevice { device_id } => out.push(device_id),
            DownCmd::SetAuxGain { gain } => out.push(gain),
            DownCmd::QueryAll => {}
        }
        out
    }

    /// 生成可写入串口的完整帧。
    ///
    /// 这里把 `Result` 原样透出去而不是 `unwrap_or_default()`：静默返回空帧
    /// 等于"指令凭空消失、串口写了 0 字节"，比抛错难查得多。
    pub fn frame(self, seq: u8) -> Result<Vec<u8>, LinkError> {
        encode(&self.payload(seq))
    }

    pub fn name(self) -> &'static str {
        match self {
            DownCmd::SetBand { .. } => "SET_BAND",
            DownCmd::TuneStep { .. } => "TUNE_STEP",
            DownCmd::SetFreq { .. } => "SET_FREQ",
            DownCmd::Seek { .. } => "SEEK",
            DownCmd::SelectPreset { .. } => "SELECT_PRESET",
            DownCmd::SetVolume { .. } => "SET_VOLUME",
            DownCmd::SetMute { .. } => "SET_MUTE",
            DownCmd::QueryStatus => "QUERY_STATUS",
            DownCmd::QueryList => "QUERY_LIST",
            DownCmd::SetSource { .. } => "SET_SOURCE",
            DownCmd::PlayPause { .. } => "PLAY_PAUSE",
            DownCmd::Next { .. } => "NEXT",
            DownCmd::Prev { .. } => "PREV",
            DownCmd::SeekMedia { .. } => "SEEK",
            DownCmd::SelectTrack { .. } => "SELECT_TRACK",
            DownCmd::ToggleShuffle { .. } => "TOGGLE_SHUFFLE",
            DownCmd::CycleRepeat { .. } => "CYCLE_REPEAT",
            DownCmd::ConnectDevice { .. } => "CONNECT_DEVICE",
            DownCmd::SetAuxGain { .. } => "SET_AUX_GAIN",
            DownCmd::QueryAll => "QUERY_ALL",
        }
    }
}

/// 下行消息号反查名字，只用于把模块 ACK 里的裸字节写成人类可读的回执。
pub fn down_cmd_name(code: u8) -> &'static str {
    match code {
        DOWN_SET_BAND => "SET_BAND",
        DOWN_TUNE_STEP => "TUNE_STEP",
        DOWN_SET_FREQ => "SET_FREQ",
        DOWN_SEEK => "SEEK",
        DOWN_SELECT_PRESET => "SELECT_PRESET",
        DOWN_STORE_PRESET => "STORE_PRESET",
        DOWN_SET_VOLUME => "SET_VOLUME",
        DOWN_SET_MUTE => "SET_MUTE",
        DOWN_QUERY_STATUS => "QUERY_STATUS",
        DOWN_QUERY_LIST => "QUERY_LIST",
        DOWN_SET_SOURCE => "SET_SOURCE",
        DOWN_PLAY_PAUSE => "PLAY_PAUSE",
        DOWN_NEXT => "NEXT",
        DOWN_PREV => "PREV",
        DOWN_SEEK_MEDIA => "SEEK",
        DOWN_SELECT_TRACK => "SELECT_TRACK",
        DOWN_TOGGLE_SHUFFLE => "TOGGLE_SHUFFLE",
        DOWN_CYCLE_REPEAT => "CYCLE_REPEAT",
        DOWN_CONNECT_DEVICE => "CONNECT_DEVICE",
        DOWN_SET_AUX_GAIN => "SET_AUX_GAIN",
        DOWN_QUERY_ALL => "QUERY_ALL",
        _ => "UNKNOWN",
    }
}

// ---------------------------------------------------------------------------
// 收帧：字节流 → 完整帧
// ---------------------------------------------------------------------------

/// 流式拆帧器。串口是字节流，帧可能跨多次 read 到达，也可能混进噪声、
/// 半帧、校验错的帧；这里按字节扫描并自动重同步，调用方只管把读到的字节喂进来。
#[derive(Debug)]
pub struct FrameReader {
    buf: Vec<u8>,
    pub frames: u64,
    pub checksum_errors: u64,
    pub resyncs: u64,
    pub oversize: u64,
}

impl Default for FrameReader {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameReader {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(512),
            frames: 0,
            checksum_errors: 0,
            resyncs: 0,
            oversize: 0,
        }
    }

    /// 喂入刚读到的字节，返回本次凑齐并校验通过的 payload。
    pub fn push(&mut self, data: &[u8]) -> Vec<Vec<u8>> {
        self.buf.extend_from_slice(data);
        let mut done = Vec::new();

        loop {
            // 丢掉帧头之前的所有噪声
            match self.buf.iter().position(|b| *b == SOH) {
                Some(0) => {}
                Some(at) => {
                    self.resyncs += 1;
                    self.buf.drain(..at);
                }
                None => {
                    self.buf.clear();
                    return done;
                }
            }

            if self.buf.len() < 3 {
                return done; // 长度字节还没到
            }
            if self.buf[1] != SOL {
                // 假帧头（噪声里恰好有个 0x5A）：跳过这一个字节继续找
                self.resyncs += 1;
                self.buf.drain(..1);
                continue;
            }

            let len = self.buf[2] as usize;
            let total = OVERHEAD + len;
            if self.buf.len() < total {
                // 防呆：极端情况下缓冲区不该无限长大
                if self.buf.len() > 4096 {
                    self.oversize += 1;
                    self.buf.drain(..1);
                }
                return done; // 整帧还没收完
            }

            let payload = &self.buf[3..3 + len];
            let got = self.buf[total - 1];
            let want = checksum(len as u8, payload);
            if got != want {
                self.checksum_errors += 1;
                self.resyncs += 1;
                self.buf.drain(..1); // 从下一个字节重新找帧头
                continue;
            }

            done.push(payload.to_vec());
            self.frames += 1;
            self.buf.drain(..total);
        }
    }
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_wraps_at_256() {
        // 0xFF + 0x02 + 0x01 = 0x102 → 回绕成 0x02
        assert_eq!(checksum(0xFF, &[0x02, 0x01]), 0x02);
        assert_eq!(checksum(3, &[0x01, 0x02, 0x03]), 9);
    }

    #[test]
    fn frame_roundtrip() {
        let payload = vec![UP_STATUS, BAND_FM, 0x03, 0xF9, 89, FLAG_STEREO | FLAG_LOCKED, 24];
        let frame = encode(&payload).unwrap();
        assert_eq!(frame.len(), payload.len() + OVERHEAD);
        assert_eq!(frame[0], SOH);
        assert_eq!(frame[1], SOL);
        assert_eq!(frame[2], 7);

        let mut reader = FrameReader::new();
        let frames = reader.push(&frame);
        assert_eq!(frames, vec![payload]);
        let msg = decode(&frames[0]).unwrap();
        match msg {
            UpMsg::Status(s) => {
                assert_eq!(s.band, BAND_FM);
                assert_eq!(s.freq_raw, 1017);
                assert_eq!(freq_from_wire(s.band, s.freq_raw), 101.7);
                assert_eq!(s.signal, 89);
                assert_eq!(s.volume, 24);
                assert!(s.stereo && s.locked && !s.playing && !s.rds_valid);
            }
            other => panic!("期望 Status，得到 {other:?}"),
        }
    }

    #[test]
    fn reader_resyncs_over_noise_and_bad_checksum() {
        let good = encode(&[UP_NAME, b'A', b'B']).unwrap();
        let mut bad = encode(&[UP_RTEXT, 0x01]).unwrap();
        let last = bad.len() - 1;
        bad[last] ^= 0xFF; // 破坏校验

        let mut reader = FrameReader::new();
        let mut stream = vec![0x00, SOH, 0x11]; // 噪声 + 假帧头
        stream.extend_from_slice(&bad);
        stream.extend_from_slice(&good);
        let frames = reader.push(&stream);

        assert_eq!(frames, vec![vec![UP_NAME, b'A', b'B']]);
        assert_eq!(reader.frames, 1);
        assert_eq!(reader.checksum_errors, 1);
        assert!(reader.resyncs >= 2);
    }

    #[test]
    fn reader_handles_frames_split_across_reads() {
        let frame = encode(&[UP_STATUS, BAND_AM, 0x02, 0xD0, 55, FLAG_LOCKED, 12]).unwrap();
        let mut reader = FrameReader::new();
        assert!(reader.push(&frame[..3]).is_empty());
        assert!(reader.push(&frame[3..frame.len() - 1]).is_empty());
        let frames = reader.push(&frame[frame.len() - 1..]);
        assert_eq!(frames.len(), 1);
        match decode(&frames[0]).unwrap() {
            UpMsg::Status(s) => {
                assert_eq!(s.band, BAND_AM);
                assert_eq!(freq_from_wire(s.band, s.freq_raw), 720.0);
            }
            other => panic!("期望 Status，得到 {other:?}"),
        }
    }

    #[test]
    fn station_and_preset_carry_utf8_labels() {
        let mut payload = vec![UP_STATION, BAND_FM, 0x03, 0x9F];
        payload.extend_from_slice("城市交通广播".as_bytes());
        let frame = encode(&payload).unwrap();
        let mut reader = FrameReader::new();
        let msg = decode(&reader.push(&frame)[0]).unwrap();
        assert_eq!(
            msg,
            UpMsg::Station {
                band: BAND_FM,
                freq_raw: 927,
                name: "城市交通广播".into()
            }
        );

        let mut payload = vec![UP_PRESET, 3, BAND_FM, 0x03, 0xF9];
        payload.extend_from_slice("城市音乐台".as_bytes());
        let mut reader = FrameReader::new();
        let frame = encode(&payload).unwrap();
        match decode(&reader.push(&frame)[0]).unwrap() {
            UpMsg::Preset {
                slot,
                freq_raw,
                label,
                ..
            } => {
                assert_eq!(slot, 3);
                assert_eq!(freq_raw, 1017);
                assert_eq!(label, "城市音乐台");
            }
            other => panic!("期望 Preset，得到 {other:?}"),
        }
    }

    #[test]
    fn empty_text_is_allowed() {
        match decode(&[UP_RTEXT]).unwrap() {
            UpMsg::RadioText(s) => assert_eq!(s, ""),
            other => panic!("期望 RadioText，得到 {other:?}"),
        }
    }

    #[test]
    fn truncated_payload_is_rejected() {
        let err = decode(&[UP_STATUS, BAND_FM, 0x03]).unwrap_err();
        assert_eq!(
            err,
            LinkError::Truncated {
                msg: UP_STATUS,
                need: 7,
                got: 3
            }
        );
        assert!(matches!(decode(&[0x77]), Err(LinkError::UnknownMsg(0x77))));
    }

    /// 音量是后加的一个字节，STATUS 因此从 6 变 7。
    ///
    /// 刻意**不做**"少一字节就沿用上次音量"的宽容兼容：协议还没上硬件，
    /// 让按旧文档写的固件第一帧就报错，远好过以后查"音量怎么一直是旧的"这种悬案。
    #[test]
    fn legacy_six_byte_status_is_rejected_not_guessed() {
        let old_firmware = [UP_STATUS, BAND_FM, 0x03, 0xF9, 89, FLAG_STEREO | FLAG_LOCKED];
        let err = decode(&old_firmware).unwrap_err();
        assert_eq!(
            err,
            LinkError::Truncated {
                msg: UP_STATUS,
                need: 7,
                got: 6
            },
            "旧长度的 STATUS 必须报错，不能悄悄拿 0 或旧值当音量"
        );
    }

    /// 文档 §4.1 那行 STATUS 示例的字节，由代码实算钉住。
    ///
    /// 我手算 CHK 错过两次，所以文档里的每个字节都得有测试当裁判，
    /// 而不是靠人对着第 1.1 节算法加一遍。
    #[test]
    fn status_example_matches_the_documented_bytes() {
        // FM 101.7 / 信号 89 / 立体声+锁定+RDS / 音量 24 → LEN 07
        let frame = encode(&[
            UP_STATUS,
            BAND_FM,
            0x03,
            0xF9,
            89,
            FLAG_STEREO | FLAG_LOCKED | FLAG_RDS,
            24,
        ])
        .unwrap();
        assert_eq!(
            frame,
            vec![SOH, SOL, 0x07, UP_STATUS, BAND_FM, 0x03, 0xF9, 0x59, 0x0B, 0x18, 0x80]
        );
    }

    #[test]
    fn command_frames_match_the_documented_bytes() {
        // SET_FREQ FM 101.7 seq=7 → payload 83 07 00 03 F9 共 5 字节
        // CHK = 05+83+07+00+03+F9 = 395 → 回绕 0x8B
        let frame = DownCmd::SetFreq {
            band: BAND_FM,
            freq: 101.7,
        }
        .frame(7)
        .unwrap();
        assert_eq!(
            frame,
            vec![SOH, SOL, 0x05, DOWN_SET_FREQ, 0x07, BAND_FM, 0x03, 0xF9, 0x8B]
        );
        assert_eq!(freq_to_wire(BAND_AM, 720.0), 720);
        assert_eq!(freq_to_wire(BAND_FM, 101.7), 1017);

        // QUERY_STATUS 只有消息号与序号：CHK = 02+90+00 = 0x92
        assert_eq!(
            DownCmd::QueryStatus.frame(0).unwrap(),
            vec![SOH, SOL, 0x02, DOWN_QUERY_STATUS, 0x00, 0x92]
        );

        // SET_VOLUME 24 seq=1 → CHK = 03+87+01+18 = 163 = 0xA3
        assert_eq!(
            DownCmd::SetVolume { value: 24 }.frame(1).unwrap(),
            vec![SOH, SOL, 0x03, DOWN_SET_VOLUME, 0x01, 0x18, 0xA3]
        );
        // SET_MUTE true seq=2 → CHK = 03+88+02+01 = 142 = 0x8E
        assert_eq!(
            DownCmd::SetMute { muted: true }.frame(2).unwrap(),
            vec![SOH, SOL, 0x03, DOWN_SET_MUTE, 0x02, 0x01, 0x8E]
        );
    }

    #[test]
    fn oversized_payload_is_refused() {
        let big = vec![UP_RTEXT; MAX_PAYLOAD + 1];
        assert_eq!(encode(&big), Err(LinkError::TooLong(MAX_PAYLOAD + 1)));
    }

    #[test]
    fn source_and_player_decode() {
        assert_eq!(
            decode(&[UP_SOURCE, SRC_NAVIGATION]).unwrap(),
            UpMsg::Source {
                source: SRC_NAVIGATION
            }
        );

        let payload = [
            UP_PLAYER,
            SRC_USB,
            0x00,
            0x03, // index 3
            0x00,
            0x00,
            0x04,
            0xD2, // position 1234
            0x00,
            0x03,
            0x92,
            0x10, // duration 234000
            PLAYER_PLAYING | PLAYER_SHUFFLE,
            REPEAT_ALL,
        ];
        assert_eq!(
            decode(&payload).unwrap(),
            UpMsg::Player {
                section: MediaSection::Usb,
                index: 3,
                position_ms: 1234,
                duration_ms: 234_000,
                playing: true,
                shuffle: true,
                repeat: REPEAT_ALL,
            }
        );
    }

    #[test]
    fn player_rejects_invalid_section_and_repeat() {
        let mut payload = vec![
            UP_PLAYER, SRC_RADIO, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, REPEAT_OFF,
        ];
        assert_eq!(
            decode(&payload).unwrap_err(),
            LinkError::BadField("PLAYER.section", SRC_RADIO)
        );
        payload[1] = SRC_USB;
        payload[13] = REPEAT_ONE + 1;
        assert_eq!(
            decode(&payload).unwrap_err(),
            LinkError::BadField("PLAYER.repeat", REPEAT_ONE + 1)
        );
    }

    #[test]
    fn track_decodes_length_prefixed_text() {
        let title = "晴天".as_bytes();
        let artist = "周杰伦".as_bytes();
        let album = "叶惠美".as_bytes();
        let mut payload = vec![UP_TRACK, SRC_IPOD, 0x00, 0x04, 0x00, 0x04, 0x1A, 0xC8];
        payload.push(title.len() as u8);
        payload.extend_from_slice(title);
        payload.push(artist.len() as u8);
        payload.extend_from_slice(artist);
        payload.push(album.len() as u8);
        payload.extend_from_slice(album);

        assert_eq!(
            decode(&payload).unwrap(),
            UpMsg::Track {
                section: MediaSection::Ipod,
                index: 4,
                duration_ms: 269_000,
                title: "晴天".into(),
                artist: "周杰伦".into(),
                album: "叶惠美".into(),
            }
        );
    }

    #[test]
    fn track_rejects_overlong_text_and_trailing_bytes() {
        let mut payload = vec![UP_TRACK, SRC_USB, 0, 0, 0, 0, 0, 0];
        payload.push((MAX_TRACK_TITLE + 1) as u8);
        payload.extend(std::iter::repeat(b'x').take(MAX_TRACK_TITLE + 1));
        payload.push(0);
        payload.push(0);
        assert_eq!(
            decode(&payload).unwrap_err(),
            LinkError::Overlong {
                field: "TRACK.title",
                max: MAX_TRACK_TITLE,
                got: MAX_TRACK_TITLE + 1,
            }
        );

        let mut ok = vec![UP_TRACK, SRC_USB, 0, 0, 0, 0, 0, 0, 1, b'a', 0, 0];
        assert!(decode(&ok).is_ok());
        ok.push(0xFF);
        assert_eq!(
            decode(&ok).unwrap_err(),
            LinkError::Trailing {
                msg: UP_TRACK,
                parsed: 11,
                got: 12,
            }
        );
    }

    #[test]
    fn bluetooth_messages_decode() {
        let mut dev = vec![UP_BT_DEVICE, 2, BT_KIND_SPEAKER, 9];
        dev.extend_from_slice(b"SoundCore");
        assert_eq!(
            decode(&dev).unwrap(),
            UpMsg::BtDevice {
                device_id: 2,
                kind: BtKind::Speaker,
                name: "SoundCore".into(),
            }
        );
        assert_eq!(
            decode(&[UP_BT_STATE, 1, 2]).unwrap(),
            UpMsg::BtState {
                connected: true,
                device_id: 2,
            }
        );
        assert_eq!(
            decode(&[UP_BT_STATE, 2, 2]).unwrap_err(),
            LinkError::BadField("BT_STATE.connected", 2)
        );
    }

    #[test]
    fn aux_and_caps_decode() {
        assert_eq!(
            decode(&[UP_AUX, 55, 62]).unwrap(),
            UpMsg::Aux {
                gain: 55,
                level: 62,
            }
        );
        assert_eq!(
            decode(&[UP_CAPS, PROTO_VERSION, PRESENT_RADIO | PRESENT_USB]).unwrap(),
            UpMsg::Caps {
                proto: PROTO_VERSION,
                present: PRESENT_RADIO | PRESENT_USB,
            }
        );
        assert_eq!(
            decode(&[UP_AUX, 1]),
            Err(LinkError::Truncated {
                msg: UP_AUX,
                need: 2,
                got: 1,
            })
        );
    }

    #[test]
    fn list_sync_mask_must_be_single_known_bit() {
        for mask in [0, 0x40, SYNC_STATIONS | SYNC_PRESETS] {
            assert_eq!(
                decode(&[UP_LIST_SYNC, SYNC_BEGIN, mask]).unwrap_err(),
                LinkError::BadField("LIST_SYNC.mask", mask)
            );
        }
        assert_eq!(
            decode(&[UP_LIST_SYNC, SYNC_BEGIN, SYNC_USB_TRACKS]).unwrap(),
            UpMsg::ListSync {
                begin: true,
                mask: SYNC_USB_TRACKS,
            }
        );
        assert_eq!(
            decode(&[UP_LIST_SYNC, 0x02, SYNC_USB_TRACKS]).unwrap_err(),
            LinkError::BadField("LIST_SYNC.phase", 0x02)
        );
    }

    #[test]
    fn media_command_frames_match_the_documented_bytes() {
        assert_eq!(
            DownCmd::SetSource {
                source: SRC_NAVIGATION
            }
            .frame(0)
            .unwrap(),
            vec![SOH, SOL, 0x03, DOWN_SET_SOURCE, 0x00, SRC_NAVIGATION, 0x9A]
        );
        assert_eq!(
            DownCmd::PlayPause {
                section: MediaSection::Usb
            }
            .frame(1)
            .unwrap(),
            vec![SOH, SOL, 0x03, DOWN_PLAY_PAUSE, 0x01, SRC_USB, 0x98]
        );
        assert_eq!(
            DownCmd::Next {
                section: MediaSection::Bluetooth
            }
            .frame(2)
            .unwrap(),
            vec![SOH, SOL, 0x03, DOWN_NEXT, 0x02, SRC_BLUETOOTH, 0x9B]
        );
        assert_eq!(
            DownCmd::Prev {
                section: MediaSection::Ipod
            }
            .frame(3)
            .unwrap(),
            vec![SOH, SOL, 0x03, DOWN_PREV, 0x03, SRC_IPOD, 0x9E]
        );
        assert_eq!(
            DownCmd::SeekMedia {
                section: MediaSection::Usb,
                position_ms: 60_000,
            }
            .frame(4)
            .unwrap(),
            vec![SOH, SOL, 0x07, DOWN_SEEK_MEDIA, 0x04, SRC_USB, 0x00, 0x00, 0xEA, 0x60, 0xEC]
        );
        assert_eq!(
            DownCmd::SelectTrack {
                section: MediaSection::Ipod,
                index: 5,
            }
            .frame(5)
            .unwrap(),
            vec![SOH, SOL, 0x05, DOWN_SELECT_TRACK, 0x05, SRC_IPOD, 0x00, 0x05, 0xA9]
        );
        assert_eq!(
            DownCmd::ToggleShuffle {
                section: MediaSection::Usb
            }
            .frame(6)
            .unwrap(),
            vec![SOH, SOL, 0x03, DOWN_TOGGLE_SHUFFLE, 0x06, SRC_USB, 0xA2]
        );
        assert_eq!(
            DownCmd::CycleRepeat {
                section: MediaSection::Usb
            }
            .frame(7)
            .unwrap(),
            vec![SOH, SOL, 0x03, DOWN_CYCLE_REPEAT, 0x07, SRC_USB, 0xA4]
        );
        assert_eq!(
            DownCmd::ConnectDevice { device_id: 2 }.frame(8).unwrap(),
            vec![SOH, SOL, 0x03, DOWN_CONNECT_DEVICE, 0x08, 0x02, 0xA7]
        );
        assert_eq!(
            DownCmd::SetAuxGain { gain: 80 }.frame(9).unwrap(),
            vec![SOH, SOL, 0x03, DOWN_SET_AUX_GAIN, 0x09, 0x50, 0xF7]
        );
        assert_eq!(
            DownCmd::QueryAll.frame(10).unwrap(),
            vec![SOH, SOL, 0x02, DOWN_QUERY_ALL, 0x0A, 0xA8]
        );
    }

    #[test]
    fn new_down_command_names_are_known() {
        assert_eq!(down_cmd_name(DOWN_SET_SOURCE), "SET_SOURCE");
        assert_eq!(down_cmd_name(DOWN_PLAY_PAUSE), "PLAY_PAUSE");
        assert_eq!(down_cmd_name(DOWN_NEXT), "NEXT");
        assert_eq!(down_cmd_name(DOWN_PREV), "PREV");
        assert_eq!(down_cmd_name(DOWN_SEEK_MEDIA), "SEEK");
        assert_eq!(down_cmd_name(DOWN_SELECT_TRACK), "SELECT_TRACK");
        assert_eq!(down_cmd_name(DOWN_TOGGLE_SHUFFLE), "TOGGLE_SHUFFLE");
        assert_eq!(down_cmd_name(DOWN_CYCLE_REPEAT), "CYCLE_REPEAT");
        assert_eq!(down_cmd_name(DOWN_CONNECT_DEVICE), "CONNECT_DEVICE");
        assert_eq!(down_cmd_name(DOWN_SET_AUX_GAIN), "SET_AUX_GAIN");
        assert_eq!(down_cmd_name(DOWN_QUERY_ALL), "QUERY_ALL");
    }
}
