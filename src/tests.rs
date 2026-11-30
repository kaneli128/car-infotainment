//! 主机状态机测试。
//!
//! 全部不碰硬件：用内存通道代替串口，直接调用 `apply_up` 喂已解码的上报消息，
//! 或用 `apply` 下发指令后检查串口队列里的帧。

use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use crate::*;
use radio_link::{FLAG_LOCKED, FLAG_MUTED, FLAG_PLAYING, FLAG_RDS, FLAG_STEREO};

fn state_with_link() -> (AppState, mpsc::Receiver<Vec<u8>>) {
    let (tx, rx) = mpsc::channel(256);
    let mut state = AppState::new();
    state.attach_link(tx, "COM9".to_string(), 921_600);
    (state, rx)
}

/// 直接把状态机置为在线，省掉每条测试都先跑一遍握手。
fn state_online() -> (AppState, mpsc::Receiver<Vec<u8>>) {
    let (mut state, rx) = state_with_link();
    state.link.port_open = true;
    state.link.online = true;
    state.link.awaiting_first_state = false;
    (state, rx)
}

fn status(band: u8, raw: u16, signal: u8, flags: u8, volume: u8) -> LinkEvent {
    LinkEvent::Up(UpMsg::Status(radio_link::Status {
        band,
        freq_raw: raw,
        signal,
        volume,
        stereo: flags & FLAG_STEREO != 0,
        locked: flags & FLAG_LOCKED != 0,
        playing: flags & FLAG_PLAYING != 0,
        rds_valid: flags & FLAG_RDS != 0,
        muted: flags & FLAG_MUTED != 0,
    }))
}

fn source(code: u8) -> LinkEvent {
    LinkEvent::Up(UpMsg::Source { source: code })
}

fn list(begin: bool, mask: u8) -> LinkEvent {
    LinkEvent::Up(UpMsg::ListSync { begin, mask })
}

fn station_event(freq_raw: u16, name: &str) -> LinkEvent {
    LinkEvent::Up(UpMsg::Station {
        band: BAND_FM,
        freq_raw,
        name: name.to_string(),
    })
}

fn track_event(
    section: MediaSection,
    index: u16,
    duration_ms: u32,
    title: &str,
    artist: &str,
    album: &str,
) -> LinkEvent {
    LinkEvent::Up(UpMsg::Track {
        section,
        index,
        duration_ms,
        title: title.to_string(),
        artist: artist.to_string(),
        album: album.to_string(),
    })
}

fn player_event(
    section: MediaSection,
    index: u16,
    position_ms: u32,
    duration_ms: u32,
    playing: bool,
    shuffle: bool,
    repeat: u8,
) -> LinkEvent {
    LinkEvent::Up(UpMsg::Player {
        section,
        index,
        position_ms,
        duration_ms,
        playing,
        shuffle,
        repeat,
    })
}

fn aux_event(gain: u8, level: u8) -> LinkEvent {
    LinkEvent::Up(UpMsg::Aux { gain, level })
}

fn caps_event(present: u8) -> LinkEvent {
    LinkEvent::Up(UpMsg::Caps {
        proto: radio_link::PROTO_VERSION,
        present,
    })
}

fn bt_device_event(id: u8, kind: BtKind, name: &str) -> LinkEvent {
    LinkEvent::Up(UpMsg::BtDevice {
        device_id: id,
        kind,
        name: name.to_string(),
    })
}

fn bt_state_event(connected: bool, id: u8) -> LinkEvent {
    LinkEvent::Up(UpMsg::BtState {
        device_id: id,
        connected,
    })
}

fn take_frame(rx: &mut mpsc::Receiver<Vec<u8>>) -> Vec<u8> {
    rx.try_recv().expect("应当有一条下发指令")
}

fn take_id(rx: &mut mpsc::Receiver<Vec<u8>>) -> u8 {
    let frame = take_frame(rx);
    let len = frame[2] as usize;
    assert_eq!(frame.len(), len + 4, "帧长与 LEN 字段不一致");
    assert_eq!(
        frame[frame.len() - 1],
        radio_link::checksum(len as u8, &frame[3..3 + len]),
        "校验和与帧体不一致"
    );
    frame[3]
}

fn take_payload(rx: &mut mpsc::Receiver<Vec<u8>>) -> Vec<u8> {
    let frame = take_frame(rx);
    assert_eq!((frame[0], frame[1]), (radio_link::SOH, radio_link::SOL));
    let len = frame[2] as usize;
    assert_eq!(frame.len(), len + 4);
    assert_eq!(
        frame[frame.len() - 1],
        radio_link::checksum(len as u8, &frame[3..3 + len])
    );
    frame[3..3 + len].to_vec()
}

fn drain(rx: &mut mpsc::Receiver<Vec<u8>>) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        out.push(frame);
    }
    out
}

// ---------------------------------------------------------------------------
// 收音机镜像
// ---------------------------------------------------------------------------

#[test]
fn serial_status_mirrors_into_radio() {
    let (mut state, _rx) = state_with_link();
    assert!(!state.radio.reported, "初值应当是还没上报");

    state.apply_up(status(BAND_FM, 1017, 89, 0x1F, 28));
    assert_eq!(state.radio.band, Band::Fm);
    assert_eq!(state.radio.freq, 101.7);
    assert_eq!(state.radio.signal, 89);
    assert!(state.radio.stereo && state.radio.has_signal);
    assert!(state.radio.playing && state.radio.rds_valid);
    assert!(state.radio.reported);
    assert_eq!(state.volume, 28);
    assert!(state.volume_reported && state.muted_reported && state.muted);
    assert_eq!(state.link.frames, 1);
    assert!(state.link.online);

    // 上报不得伪装成主机指令：revision 语义是"指令版本"，只该在 apply() 里动
    assert_eq!(state.revision, 0);
}

#[test]
fn serial_values_are_clamped_not_trusted() {
    let (mut state, _rx) = state_with_link();
    state.apply_up(status(BAND_FM, 9999, 250, radio_link::FLAG_LOCKED, 250));
    assert_eq!(state.radio.freq, Band::Fm.max());
    assert_eq!(state.radio.signal, 100);
    assert_eq!(state.volume, VOLUME_MAX);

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

// ---------------------------------------------------------------------------
// 列表同步
// ---------------------------------------------------------------------------

#[test]
fn station_list_swaps_atomically_at_list_end() {
    let (mut state, _rx) = state_with_link();
    state.radio.put_station(Station {
        band: Band::Fm,
        freq: 88.7,
        name: "旧列表电台".to_string(),
    });
    let gen_before = state.radio.stations_gen;

    state.apply_up(list(true, SYNC_STATIONS));
    state.apply_up(station_event(915, "新电台一"));
    state.apply_up(station_event(1017, "新电台二"));
    assert_eq!(state.radio.stations.len(), 1, "END 之前生效列表必须还是旧的");
    assert_eq!(state.radio.stations[0].name, "旧列表电台");
    assert!(state.syncing(SYNC_STATIONS));

    state.apply_up(list(false, SYNC_STATIONS));
    assert_eq!(state.radio.stations.len(), 2);
    assert_eq!(state.radio.stations[1].name, "新电台二");
    assert!(!state.syncing(SYNC_STATIONS));
    assert_eq!(state.radio.stations_gen, gen_before + 1);
}

#[test]
fn list_end_without_begin_is_rejected() {
    let (mut state, _rx) = state_with_link();
    state.radio.put_station(Station {
        band: Band::Fm,
        freq: 88.7,
        name: "旧列表电台".to_string(),
    });
    let gen_before = state.radio.stations_gen;

    state.apply_up(list(false, SYNC_STATIONS));
    assert_eq!(state.radio.stations.len(), 1, "孤立 END 不得清空列表");
    assert_eq!(state.radio.stations_gen, gen_before);
    assert_eq!(state.link.faults, 1);
    assert_eq!(state.link.syncing_mask, 0);
}

#[test]
fn list_end_with_mismatched_mask_is_rejected() {
    let (mut state, _rx) = state_with_link();
    state.apply_up(list(true, SYNC_USB_TRACKS));
    state.apply_up(track_event(MediaSection::Usb, 0, 1000, "a", "b", "c"));
    state.apply_up(list(false, SYNC_IPOD_TRACKS));

    assert!(state.usb.tracks.is_empty(), "不匹配的 END 不得替换 USB 列表");
    assert!(state.ipod.tracks.is_empty());
    assert_eq!(state.link.syncing_mask, 0);
    assert_eq!(state.link.faults, 1);
}

#[test]
fn track_lists_swap_atomically_and_can_be_emptied() {
    let (mut state, _rx) = state_with_link();
    state.apply_up(list(true, SYNC_USB_TRACKS));
    state.apply_up(track_event(MediaSection::Usb, 0, 1000, "a", "b", "c"));
    state.apply_up(track_event(MediaSection::Usb, 1, 2000, "d", "e", "f"));
    assert!(state.usb.tracks.is_empty());
    state.apply_up(list(false, SYNC_USB_TRACKS));

    assert_eq!(state.usb.tracks.len(), 2);
    assert_eq!(state.usb.tracks[1].title, "d");
    assert_eq!(state.usb.list_gen, 1);

    state.apply_up(list(true, SYNC_USB_TRACKS));
    state.apply_up(list(false, SYNC_USB_TRACKS));
    assert!(state.usb.tracks.is_empty(), "空列表也要能覆盖旧列表");
    assert_eq!(state.usb.list_gen, 2);
}

#[test]
fn track_merge_outside_sync_rejects_sparse_index() {
    let (mut state, _rx) = state_online();
    state.apply_up(track_event(MediaSection::Usb, 1, 1000, "a", "b", "c"));
    assert!(state.usb.tracks.is_empty(), "不允许稀疏索引");
    assert_eq!(state.link.faults, 1);

    state.apply_up(track_event(MediaSection::Usb, 0, 1000, "a", "b", "c"));
    assert_eq!(state.usb.tracks.len(), 1);
    assert_eq!(state.usb.list_gen, 1);

    state.apply_up(track_event(MediaSection::Usb, 0, 2000, "a2", "b2", "c2"));
    assert_eq!(state.usb.tracks[0].title, "a2");
    assert_eq!(state.usb.list_gen, 2);
}

#[test]
fn sync_timeout_aborts_staging() {
    let (mut state, _rx) = state_online();
    state.apply_up(list(true, SYNC_USB_TRACKS));
    state.apply_up(track_event(MediaSection::Usb, 0, 1000, "a", "b", "c"));
    state.link.sync_started_at = Some(Instant::now() - SYNC_TIMEOUT - Duration::from_secs(1));

    state.tick(TICK_MS);
    assert_eq!(state.link.syncing_mask, 0);
    assert!(state.usb.tracks.is_empty());
    assert!(state.notice.contains("同步超时"));
}

#[test]
fn offline_aborts_sync() {
    let (mut state, _rx) = state_online();
    state.apply_up(list(true, SYNC_USB_TRACKS));
    state.apply_up(track_event(MediaSection::Usb, 0, 1000, "a", "b", "c"));
    state.apply_up(LinkEvent::Offline {
        reason: "测试断线".to_string(),
    });

    assert_eq!(state.link.syncing_mask, 0);
    assert!(state.staging_usb_tracks.is_empty());
    assert!(state.notice.contains("连接中断"));
}

// ---------------------------------------------------------------------------
// source / player / BT / AUX 镜像
// ---------------------------------------------------------------------------

#[test]
fn caps_updates_proto_and_present_mask() {
    let (mut state, _rx) = state_online();
    state.apply_up(caps_event(
        radio_link::PRESENT_RADIO | radio_link::PRESENT_USB | radio_link::PRESENT_AUX,
    ));
    let device = state.device_view();
    assert_eq!(device.proto, radio_link::PROTO_VERSION);
    assert_eq!(
        device.present,
        radio_link::PRESENT_RADIO | radio_link::PRESENT_USB | radio_link::PRESENT_AUX
    );
}

#[test]
fn source_report_is_adopted_and_frozen_when_offline() {
    let (mut state, mut rx) = state_online();
    assert!(!state.source_reported);

    state.apply_up(source(SRC_USB));
    assert_eq!(state.source, Source::Usb);
    assert!(state.source_reported);

    state.apply_up(LinkEvent::Offline {
        reason: "测试断线".to_string(),
    });
    assert_eq!(state.source, Source::Usb, "离线时音源冻结");

    state.apply(Command::SelectSource {
        source: Source::Ipod,
    });
    assert_eq!(state.source, Source::Usb, "切源只下发，等上报");
    assert_eq!(take_id(&mut rx), radio_link::DOWN_SET_SOURCE);

    state.apply_up(source(SRC_IPOD));
    assert_eq!(state.source, Source::Ipod);
}

#[test]
fn repeated_navigation_source_does_not_resume_paused_nav() {
    let (mut state, _rx) = state_online();
    state.apply_up(source(SRC_NAVIGATION));
    assert!(state.source_reported);
    state.apply(Command::PlayPause);
    assert!(!state.nav.navigating, "先暂停导航");

    state.apply_up(source(SRC_NAVIGATION));
    assert!(
        !state.nav.navigating,
        "模块 5Hz 重复 SOURCE 不得把暂停的导航恢复"
    );
}

#[test]
fn repeated_source_reports_do_not_spam_notice() {
    let (mut state, _rx) = state_online();
    state.apply_up(source(SRC_USB));
    assert!(state.notice.contains("USB"));

    state.log("sentinel");
    state.apply_up(source(SRC_USB));
    assert_eq!(state.notice, "sentinel", "相同音源重复上报不应刷新提示");
}

#[test]
fn player_report_mirrors_into_section() {
    let (mut state, _rx) = state_online();
    state.apply_up(player_event(
        MediaSection::Usb,
        3,
        1234,
        234_000,
        true,
        true,
        radio_link::REPEAT_ALL,
    ));
    assert_eq!(state.usb.index, 3);
    assert_eq!(state.usb.position_ms, 1234);
    assert_eq!(state.usb.duration_ms, 234_000);
    assert!(state.usb.playing && state.usb.shuffle && state.usb.reported);
    assert_eq!(state.usb.repeat, RepeatMode::All);
}

#[test]
fn bluetooth_devices_and_state_mirror() {
    let (mut state, _rx) = state_online();
    state.apply_up(list(true, SYNC_BT_DEVICES));
    state.apply_up(bt_device_event(2, BtKind::Speaker, "SoundCore 3"));
    state.apply_up(bt_device_event(1, BtKind::Phone, "iPhone 15 Pro"));
    state.apply_up(list(false, SYNC_BT_DEVICES));

    assert_eq!(state.bt.devices.len(), 2);
    assert_eq!(state.bt.devices[0].id, 1, "设备按稳定 id 排序");
    assert_eq!(state.bt.devices_gen, 1);

    state.apply_up(bt_state_event(true, 2));
    assert!(state.bt.connected && state.bt.reported);
    assert_eq!(
        state.bt.device().map(|device| device.name.as_str()),
        Some("SoundCore 3")
    );

    state.apply_up(bt_state_event(false, 2));
    assert!(!state.bt.connected);
    assert!(state.bt.device_id.is_none());
}

#[test]
fn aux_mirrors_and_clamps() {
    let (mut state, _rx) = state_online();
    state.apply_up(caps_event(radio_link::PRESENT_AUX));
    state.apply_up(aux_event(150, 250));
    assert_eq!(state.aux.gain, 100);
    assert_eq!(state.aux.level, 100);
    assert!(state.aux.reported);

    let view = state.view();
    assert!(view.aux.reported && view.aux.present);
    assert_eq!(view.aux.gain, 100);
}

// ---------------------------------------------------------------------------
// 指令：只下发，不改本地
// ---------------------------------------------------------------------------

#[test]
fn media_commands_only_queue_frames() {
    let (mut state, mut rx) = state_online();
    state.apply_up(source(SRC_USB));

    state.apply(Command::PlayPause);
    state.apply(Command::Next);
    state.apply(Command::Prev);
    state.apply(Command::Seek {
        position_ms: 60_000,
    });
    state.apply(Command::SelectTrack { index: 3 });
    state.apply(Command::ToggleShuffle);
    state.apply(Command::CycleRepeat);

    assert!(!state.usb.playing, "播放状态等模块上报");
    assert_eq!(state.usb.index, 0);
    assert_eq!(state.usb.position_ms, 0);
    assert!(!state.usb.shuffle);
    assert_eq!(state.usb.repeat, RepeatMode::Off);

    let expected = [
        radio_link::DOWN_PLAY_PAUSE,
        radio_link::DOWN_NEXT,
        radio_link::DOWN_PREV,
        radio_link::DOWN_SEEK_MEDIA,
        radio_link::DOWN_SELECT_TRACK,
        radio_link::DOWN_TOGGLE_SHUFFLE,
        radio_link::DOWN_CYCLE_REPEAT,
    ];
    for (index, id) in expected.iter().enumerate() {
        let payload = take_payload(&mut rx);
        assert_eq!(payload[0], *id, "第 {index} 条指令消息号");
        assert_eq!(payload[2], SRC_USB, "媒体指令必须带 section");
        if *id == radio_link::DOWN_SELECT_TRACK {
            assert_eq!(&payload[3..5], &[0x00, 0x03]);
        }
        if *id == radio_link::DOWN_SEEK_MEDIA {
            assert_eq!(&payload[3..7], &[0x00, 0x00, 0xEA, 0x60]);
        }
    }
    assert!(rx.try_recv().is_err());
}

#[test]
fn connect_device_only_queues() {
    let (mut state, mut rx) = state_online();
    state.apply(Command::ConnectDevice { device_id: 2 });
    assert!(!state.bt.connected, "连接状态等模块上报");
    assert_eq!(state.source, Source::Radio);
    let payload = take_payload(&mut rx);
    assert_eq!(payload[0], radio_link::DOWN_CONNECT_DEVICE);
    assert_eq!(payload[2], 2);
}

#[test]
fn select_destination_without_serial_switches_locally() {
    let mut state = AppState::new();
    let mut rng = 9u64;
    state.source = Source::Navigation;
    for _ in 0..10 {
        state.nav.tick(TICK_MS, &mut rng);
    }
    assert!(state.nav.traveled > 0.0);

    state.apply(Command::SelectDestination { index: 2 });
    assert_eq!(state.source, Source::Navigation);
    assert!(state.source_reported);
    assert_eq!(state.nav.dest, 2);
    assert_eq!(state.nav.traveled, 0.0);
    assert!(state.nav.navigating);

    let view = state.nav_view();
    assert_eq!(view.destination, "滨江花园 · 家");
    assert_eq!(view.progress, 0.0);
    assert!(view.next_text.contains("向南"));
}

#[test]
fn audio_source_switch_without_serial_is_refused() {
    let mut state = AppState::new();
    state.apply(Command::SelectSource {
        source: Source::Usb,
    });
    assert_eq!(state.source, Source::Radio);
    assert!(state.notice.contains("未启用串口"));
    assert_eq!(state.revision, 1);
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

// ---------------------------------------------------------------------------
// 音量 / 静音
// ---------------------------------------------------------------------------

#[test]
fn volume_follows_the_module_not_the_request() {
    let (mut state, mut rx) = state_online();
    assert!(!state.volume_reported);

    state.apply(Command::SetVolume { value: 30 });
    assert_eq!(state.volume, 0, "模块还没上报，主机不能先跳");
    assert_eq!(state.volume_want, Some(30));
    let payload = take_payload(&mut rx);
    assert_eq!(payload, [radio_link::DOWN_SET_VOLUME, 0, 30]);

    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 30));
    assert_eq!(state.volume, 30);
    assert_eq!(state.volume_want, None);
    assert!(state.volume_reported);

    state.apply(Command::SetVolume { value: 40 });
    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 24));
    assert_eq!(state.volume, 24, "上报值才是真值");

    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 250));
    assert_eq!(state.volume, VOLUME_MAX);
}

#[test]
fn rapid_volume_steps_chain_off_the_last_request() {
    let (mut state, mut rx) = state_online();
    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 10));
    assert_eq!(state.volume, 10);

    for _ in 0..5 {
        state.apply(Command::VolumeStep { delta: 1 });
    }
    assert_eq!(state.volume, 10, "上报没回来之前，显示值不应自己动");
    assert_eq!(state.volume_want, Some(15));
    let sent = drain(&mut rx);
    assert_eq!(sent.len(), 5, "五次点击就该发五条");
    assert_eq!(sent.last().unwrap()[5], 15, "最后一条请求应累加到 15");

    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 15));
    assert_eq!(state.volume_want, None);
    state.apply(Command::VolumeStep { delta: -1 });
    assert_eq!(state.volume_want, Some(14));
}

#[test]
fn mute_is_module_authoritative() {
    let (mut state, mut rx) = state_online();
    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 20));
    assert!(!state.muted && state.muted_reported);

    state.apply(Command::ToggleMute);
    assert!(!state.muted, "静音也要等模块上报");
    assert_eq!(state.mute_want, Some(true));
    let payload = take_payload(&mut rx);
    assert_eq!(payload, [radio_link::DOWN_SET_MUTE, 0, 1]);

    state.apply_up(status(
        BAND_FM,
        1017,
        80,
        radio_link::FLAG_LOCKED | radio_link::FLAG_MUTED,
        20,
    ));
    assert!(state.muted);
    assert_eq!(state.mute_want, None);

    state.apply(Command::ToggleMute);
    assert_eq!(state.mute_want, Some(false));
    assert_eq!(take_payload(&mut rx), [radio_link::DOWN_SET_MUTE, 1, 0]);
}

#[test]
fn volume_does_nothing_without_serial() {
    let mut state = AppState::new();
    state.apply(Command::SetVolume { value: 12 });
    assert_eq!(state.volume, 0);
    assert!(!state.volume_reported);
    assert!(state.notice.contains("未下发"));
}

#[test]
fn commands_without_serial_are_reported_not_panicked() {
    let mut state = AppState::new();
    state.apply(Command::Tune {
        direction: Direction::Up,
    });
    assert!(state.notice.contains("未下发"));
    assert_eq!(state.revision, 1, "仍算一次交互");
}

// ---------------------------------------------------------------------------
// 链路在线 / 离线
// ---------------------------------------------------------------------------

#[test]
fn online_waits_for_first_state_and_queries_all() {
    let (mut state, mut rx) = state_with_link();
    state.apply_up(LinkEvent::Online {
        port: "COM9".to_string(),
        baud: 921_600,
    });
    assert!(state.link.port_open);
    assert!(!state.link.online, "端口打开不等于模块在线");
    assert!(state.link.awaiting_first_state);
    assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_ALL);
    assert!(rx.try_recv().is_err(), "握手只发一条 QUERY_ALL");

    state.apply_up(caps_event(radio_link::PRESENT_RADIO));
    assert!(state.link.online);
    assert!(!state.link.awaiting_first_state);
    assert!(rx.try_recv().is_err(), "首帧状态不应再触发一次 QUERY_ALL");
}

#[test]
fn link_silence_is_treated_as_offline() {
    let (mut state, _rx) = state_with_link();
    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
    assert!(state.link.online);

    state.link.last_rx = Some(Instant::now() - Duration::from_millis(RADIO_LINK_STALE_MS + 10));
    state.tick(TICK_MS);
    assert!(!state.link.online);
    assert!(state.notice.contains("静默超时"));

    // 再收到一帧就该立刻恢复在线
    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
    assert!(state.link.online);
}

#[test]
fn silent_module_is_probed_before_going_offline() {
    let (mut state, mut rx) = state_online();
    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));

    let past = Duration::from_millis(RADIO_LINK_STALE_MS + 10);
    state.link.last_rx = Some(Instant::now() - past);
    state.link.probe_after = Some(Instant::now() - past);
    state.tick(TICK_MS);
    assert!(state.link.online, "第一次超时只是可疑，不能直接判离线");
    assert_eq!(state.link.missed_probes, 1);
    assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_STATUS);

    state.tick(TICK_MS);
    assert!(rx.try_recv().is_err(), "两次探测之间至少隔 RADIO_LINK_PROBE_MS");

    let probe_ago = Duration::from_millis(RADIO_LINK_PROBE_MS);
    state.link.probe_after = Some(Instant::now() - probe_ago);
    state.tick(TICK_MS);
    assert_eq!(state.link.missed_probes, 2);
    assert!(state.link.online);
    assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_STATUS);

    state.link.probe_after = Some(Instant::now() - probe_ago);
    state.tick(TICK_MS);
    assert!(!state.link.online);
    assert!(state.link.port_open, "判离线不等于端口断了");
    assert!(state.notice.contains("静默超时"));

    state.tick(TICK_MS);
    assert!(rx.try_recv().is_err(), "刚判离线不应立刻再探");
    state.link.probe_after =
        Some(Instant::now() - Duration::from_millis(RADIO_LINK_RESUME_MS));
    state.tick(TICK_MS);
    assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_STATUS);

    state.apply_up(status(BAND_FM, 1017, 80, radio_link::FLAG_LOCKED, 28));
    assert!(state.link.online);
    assert_eq!(state.link.missed_probes, 0);
    assert!(state.notice.contains("恢复上报"));
    assert_eq!(take_id(&mut rx), radio_link::DOWN_QUERY_ALL);
}

#[test]
fn probe_is_skipped_without_serial() {
    let mut state = AppState::new();
    state.link.online = true;
    state.link.port_open = true;
    state.link.last_rx = Some(Instant::now() - Duration::from_millis(RADIO_LINK_STALE_MS + 10));
    state.link.probe_after =
        Some(Instant::now() - Duration::from_millis(RADIO_LINK_PROBE_MS + 10));
    for _ in 0..4 {
        state.tick(TICK_MS);
    }
    assert!(!state.link.online);
    assert_eq!(state.seq, 0, "没有串口句柄时不应消耗任何下行序号");
}

// ---------------------------------------------------------------------------
// 视图 / 导航
// ---------------------------------------------------------------------------

#[test]
fn radio_view_shows_placeholder_before_first_report() {
    let state = AppState::new();
    let view = state.radio_view();
    assert!(!view.reported);
    assert_eq!(view.freq_display, "--.-", "没上报时不能亮一个 0.0 MHz 的假频点");
    assert_eq!(view.station, "音频模块未连接", "拔线和没锁到台是两件事");
    assert!(view.stations.is_empty() && view.presets.is_empty());

    let now = state.now_playing();
    assert_eq!(now.title, "等待设备上报音源");
    assert!(!now.playing);
}

#[test]
fn no_serial_dev_mode_allows_navigation_only() {
    let mut state = AppState::new();
    state.enable_dev_mode();
    assert!(state.source_reported);

    state.apply(Command::SelectSource {
        source: Source::Navigation,
    });
    assert_eq!(state.source, Source::Navigation);

    let now = state.now_playing();
    assert_eq!(now.title, state.nav.route().name);
    assert!(now.playing);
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
fn ack_does_not_mark_link_online() {
    let (mut state, _rx) = state_with_link();
    let old = Instant::now() - Duration::from_secs(5);
    state.link.last_rx = Some(old);
    state.apply_up(LinkEvent::Up(UpMsg::Ack {
        seq: 0,
        cmd: radio_link::DOWN_SET_FREQ,
        ok: true,
    }));
    assert!(!state.link.online, "ACK 不能证明模块状态是新的");
    assert_eq!(state.link.last_rx, Some(old), "ACK 不重置静默计时");
    assert_eq!(state.link.frames, 0);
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
fn nav_zoom_is_clamped() {
    let mut state = AppState::new();
    state.apply(Command::NavZoom { delta: 9 });
    assert_eq!(state.nav.zoom, NAV_ZOOM_MAX);
    state.apply(Command::NavZoom { delta: -9 });
    assert_eq!(state.nav.zoom, 1);
}

// ---------------------------------------------------------------------------
// Python 模拟器互操作
// ---------------------------------------------------------------------------

/// 把 Python 模拟器实际产出的整段字节流喂给 Rust 拆帧器。
///
/// 协议有两套独立实现：Rust 收发、Python 模拟。各自测试全绿不代表两边对帧的理解一致，
/// 所以这里用 Python 真产出的字节做交叉验证。fixture 由
/// `python -I tools/device-sim.py --dump-frames > tools/sim-stream.hex` 生成。
#[test]
fn interop_decodes_the_python_simulator_stream() {
    let raw = include_str!("../tools/sim-stream.hex");
    let stream: Vec<u8> = raw
        .split_whitespace()
        .collect::<String>()
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();

    let (mut state, _rx) = state_with_link();
    let mut reader = radio_link::FrameReader::new();
    for payload in reader.push(&stream) {
        let msg = radio_link::decode(&payload).expect("模拟器产的帧 Rust 必须能解");
        state.apply_up(LinkEvent::Up(msg));
    }

    assert!(reader.frames > 40, "fixture 帧数异常：{}", reader.frames);
    assert_eq!(reader.checksum_errors, 0, "两边校验和算法不一致");
    assert_eq!(state.link.frames, reader.frames as u64);
    assert!(state.link.online);

    assert_eq!(state.link.proto, radio_link::PROTO_VERSION);
    assert_eq!(state.source, Source::Radio);
    assert_eq!(state.radio.band, Band::Fm);
    assert_eq!(state.radio.freq, 101.7);
    assert_eq!(state.radio.station, "城市音乐台");

    assert_eq!(state.radio.stations.len(), 9);
    assert_eq!(state.radio.presets.len(), 6);
    assert_eq!(state.radio.presets[4].slot, 5);
    assert_eq!(state.radio.presets[4].band, Band::Am);
    assert_eq!(state.radio.presets[4].freq, 720.0);

    assert_eq!(state.usb.tracks.len(), 10);
    assert_eq!(state.ipod.tracks.len(), 12);
    assert_eq!(state.bt.player.tracks.len(), 5);
    assert_eq!(state.bt.devices.len(), 3);
    assert!(state.usb.reported && state.ipod.reported);
    assert!(state.aux.reported);

    let view = state.radio_view();
    assert_eq!(view.stations.len(), 6, "视图只应给出当前波段 FM 的 6 家");
    assert_eq!(view.presets.len(), 6, "预设不分波段，6 个都在");
    assert!(!view.loading && view.reported);
}