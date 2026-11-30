//! 收音机模块 · 串口链路层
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

// ---- 上行消息号（模块 → 主机）----
pub const UP_STATUS: u8 = 0x01;
pub const UP_NAME: u8 = 0x02;
pub const UP_RTEXT: u8 = 0x03;
pub const UP_PRESET: u8 = 0x04;
pub const UP_STATION: u8 = 0x05;
pub const UP_LIST_SYNC: u8 = 0x06;
pub const UP_ACK: u8 = 0x07;
pub const UP_INFO: u8 = 0x08;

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

/// 波段编码
pub const BAND_FM: u8 = 0x00;
pub const BAND_AM: u8 = 0x01;

/// STATUS 帧 flags 位定义
pub const FLAG_STEREO: u8 = 1 << 0;
pub const FLAG_LOCKED: u8 = 1 << 1;
pub const FLAG_PLAYING: u8 = 1 << 2;
pub const FLAG_RDS: u8 = 1 << 3;

/// LIST_SYNC mask 位定义
pub const SYNC_STATIONS: u8 = 1 << 0;
pub const SYNC_PRESETS: u8 = 1 << 1;

/// LIST_SYNC phase 取值
pub const SYNC_BEGIN: u8 = 0x00;
pub const SYNC_END: u8 = 0x01;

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
    /// 列表传输边界：`begin` 为真表示模块即将重传 mask 指定的列表
    ListSync {
        begin: bool,
        stations: bool,
        presets: bool,
    },
    Ack {
        seq: u8,
        cmd: u8,
        ok: bool,
    },
    ModuleInfo(String),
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
        _ => freq * 10.0,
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
            Ok(UpMsg::ListSync {
                begin,
                stations: mask & SYNC_STATIONS != 0,
                presets: mask & SYNC_PRESETS != 0,
            })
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
    Seek { forward: bool },
    SelectPreset { slot: u8 },
    /// 主机是音量的权威，这里只是镜像给模块；模块回 ACK 即可，不需要上报音量。
    SetVolume { value: u8 },
    SetMute { muted: bool },
    QueryStatus,
    QueryList,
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
}
