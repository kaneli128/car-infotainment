#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""假音频模块：收音机 + USB + 蓝牙 + iPod + AUX。

它不是"发帧脚本"：内部真的维护当前音源、音量/静音、收音机调谐器、三个播放器、
蓝牙设备与连接、AUX 增益/电平。收到下行命令会改变状态并按协议回报
ACK + SOURCE/PLAYER/STATUS/AUX 等，所以主机侧"点下一曲 → 索引真的变了"这条闭环能跑通。

导航不在本模块里：路线、目的地、指引、进度仍由主机本地维护，模块只接受并上报
source=navigation，表示音频路由切到导航。

用法：
    pip install pyserial
    python tools/device-sim.py --port COM6

    # 只应答主机的 QUERY，不主动心跳 —— 用来验证主机的拉取路径
    python tools/device-sim.py --port COM6 --no-heartbeat

    # 所有下行命令一律拒绝 —— 用来验证主机不会假装执行成功
    python tools/device-sim.py --port COM6 --reject

    # 不开串口，只把开机 announce 序列导成 hex，供 src/tests.rs 的 interop 测试使用
    python -I tools/device-sim.py --dump-frames > tools/sim-stream.hex

协议细节见 docs/serial-protocol.md。
"""

from __future__ import annotations

import argparse
import io
import random
import sys
import time

# ---- 帧 ----
SOH, SOL = 0x5A, 0xA5

# ---- 音源 / section 线码 ----
SRC_RADIO, SRC_USB, SRC_BLUETOOTH, SRC_IPOD, SRC_AUX, SRC_NAVIGATION = range(6)

# ---- 上行消息号 ----
UP_STATUS, UP_NAME, UP_RTEXT = 0x01, 0x02, 0x03
UP_PRESET, UP_STATION, UP_LIST_SYNC = 0x04, 0x05, 0x06
UP_ACK, UP_INFO = 0x07, 0x08
UP_SOURCE, UP_PLAYER, UP_TRACK = 0x09, 0x0A, 0x0B
UP_BT_DEVICE, UP_BT_STATE, UP_AUX, UP_CAPS = 0x0C, 0x0D, 0x0E, 0x0F

# ---- 下行消息号 ----
DOWN_SET_BAND, DOWN_TUNE_STEP, DOWN_SET_FREQ = 0x81, 0x82, 0x83
DOWN_SEEK, DOWN_SELECT_PRESET = 0x84, 0x85
DOWN_SET_VOLUME, DOWN_SET_MUTE = 0x87, 0x88
DOWN_QUERY_STATUS, DOWN_QUERY_LIST = 0x90, 0x91
DOWN_SET_SOURCE, DOWN_PLAY_PAUSE, DOWN_NEXT, DOWN_PREV = 0x92, 0x93, 0x94, 0x95
DOWN_SEEK_MEDIA, DOWN_SELECT_TRACK = 0x96, 0x97
DOWN_TOGGLE_SHUFFLE, DOWN_CYCLE_REPEAT = 0x98, 0x99
DOWN_CONNECT_DEVICE, DOWN_SET_AUX_GAIN, DOWN_QUERY_ALL = 0x9A, 0x9B, 0x9C

# ---- 字段取值 ----
FM, AM = 0x00, 0x01
FLAG_STEREO, FLAG_LOCKED, FLAG_PLAYING, FLAG_RDS, FLAG_MUTED = 0x01, 0x02, 0x04, 0x08, 0x10
PLAYER_PLAYING, PLAYER_SHUFFLE = 0x01, 0x02
REPEAT_OFF, REPEAT_ALL, REPEAT_ONE = 0, 1, 2
BT_KIND_PHONE, BT_KIND_SPEAKER = 0, 1

SYNC_STATIONS, SYNC_PRESETS = 0x01, 0x02
SYNC_USB_TRACKS, SYNC_IPOD_TRACKS = 0x04, 0x08
SYNC_BT_TRACKS, SYNC_BT_DEVICES = 0x10, 0x20
PHASE_BEGIN, PHASE_END = 0x00, 0x01

PRESENT_RADIO, PRESENT_USB, PRESENT_BLUETOOTH = 0x01, 0x02, 0x04
PRESENT_IPOD, PRESENT_AUX, PRESENT_NAVIGATION = 0x08, 0x10, 0x20
PROTO_VERSION = 2

MAX_TRACK_TITLE, MAX_TRACK_ARTIST, MAX_TRACK_ALBUM = 96, 64, 80
MAX_BT_NAME = 64

BAND_NAME = {FM: "FM", AM: "AM"}
STEP = {FM: 0.1, AM: 9.0}
LIMITS = {FM: (87.5, 108.0), AM: (531.0, 1620.0)}

STATIONS = [
    (FM, 88.7, "中央音乐之声", "MUSIC RADIO · 正在播出：经典金曲"),
    (FM, 91.5, "城市交通广播", "TRAFFIC · 路况播报 每 15 分钟"),
    (FM, 97.4, "环球新闻资讯", "NEWS · 整点新闻 正在播出"),
    (FM, 101.7, "城市音乐台", "CITY MUSIC · 晚高峰音乐时段"),
    (FM, 103.9, "经典老歌", "OLDIES · 80/90 年代华语经典"),
    (FM, 105.2, "体育直播间", "SPORTS · 赛事直播中"),
    (AM, 720.0, "华夏新闻广播", "AM NEWS · 中波新闻台"),
    (AM, 900.0, "经济之声", "ECONOMY · 财经资讯"),
    (AM, 1215.0, "戏曲频道", "OPERA · 传统戏曲欣赏"),
]

PRESETS = [
    (1, FM, 88.7, "中央音乐之声"),
    (2, FM, 91.5, "城市交通"),
    (3, FM, 101.7, "城市音乐台"),
    (4, FM, 103.9, "经典老歌"),
    (5, AM, 720.0, "华夏新闻"),
    (6, AM, 1215.0, "戏曲频道"),
]

USB_TRACKS = [
    ("夜空中最亮的星", "逃跑计划", "世界", 252_000),
    ("平凡之路", "朴树", "猎户星座", 303_000),
    ("晴天", "周杰伦", "叶惠美", 269_000),
    ("海阔天空", "Beyond", "乐与怒", 326_000),
    ("起风了", "买辣椒也用券", "起风了", 325_000),
    ("成都", "赵雷", "无法长大", 329_000),
    ("孤勇者", "陈奕迅", "孤勇者", 257_000),
    ("后来", "刘若英", "我等你", 342_000),
    ("光辉岁月", "Beyond", "命运派对", 300_000),
    ("稻香", "周杰伦", "魔杰座", 223_000),
]

IPOD_TRACKS = [
    ("Hotel California", "Eagles", "Hotel California", 391_000),
    ("Shape of You", "Ed Sheeran", "÷", 234_000),
    ("Rolling in the Deep", "Adele", "21", 228_000),
    ("Vincent", "Don McLean", "American Pie", 240_000),
    ("月亮代表我的心", "邓丽君", "岛国之情歌", 207_000),
    ("江南", "林俊杰", "第二天堂", 268_000),
    ("七里香", "周杰伦", "七里香", 299_000),
    ("传奇", "王菲", "传奇", 268_000),
    ("Blowing in the Wind", "Bob Dylan", "Freewheelin'", 163_000),
    ("你的答案", "阿冗", "你的答案", 222_000),
    ("慢慢喜欢你", "莫文蔚", "我们在中场相遇", 232_000),
    ("Love Story", "Taylor Swift", "Fearless", 236_000),
]

BT_TRACKS = [
    ("如愿", "王菲", "如愿", 262_000),
    ("孤勇者", "陈奕迅", "孤勇者", 257_000),
    ("Someone Like You", "Adele", "21", 285_000),
    ("富士山下", "陈奕迅", "What's Going On…?", 259_000),
    ("告白气球", "周杰伦", "周杰伦的床边故事", 215_000),
]

BT_DEVICES = [
    (1, "iPhone 15 Pro", BT_KIND_PHONE),
    (2, "HUAWEI P60", BT_KIND_PHONE),
    (3, "SoundCore 3", BT_KIND_SPEAKER),
]

INFO_TEXT = "RH-FM100 FW2.1"


# --------------------------------------------------------------------------- 帧编解码

def checksum(payload: bytes) -> int:
    """LEN 与全部 payload 字节的 8 位回绕和。"""
    return (len(payload) + sum(payload)) & 0xFF


def frame(payload: bytes) -> bytes:
    if len(payload) > 255:
        raise ValueError(f"payload 超长 {len(payload)} 字节，协议上限 255")
    return bytes([SOH, SOL, len(payload)]) + payload + bytes([checksum(payload)])


def raw_of(band: int, freq: float) -> int:
    """频率 → 线码：FM 用 0.1MHz 为单位，AM 用 1kHz 为单位。"""
    return round(freq) if band == AM else round(freq * 10)


def be16(value: int) -> bytes:
    return int(value).to_bytes(2, "big")


def be32(value: int) -> bytes:
    return int(value).to_bytes(4, "big")


def truncate_utf8(text: str, limit: int) -> bytes:
    """按 UTF-8 字符边界截断，绝不劈开一个汉字。"""
    out = bytearray()
    for char in text:
        encoded = char.encode("utf-8")
        if len(out) + len(encoded) > limit:
            break
        out += encoded
    return bytes(out)


class FrameParser:
    """流式拆帧 + 自动重同步，与 Rust 侧 radio_link::FrameReader 行为一致。"""

    def __init__(self) -> None:
        self.buf = bytearray()
        self.ok = 0
        self.bad = 0

    def feed(self, data: bytes) -> list[bytes]:
        self.buf.extend(data)
        done: list[bytes] = []
        while True:
            at = self.buf.find(SOH)
            if at < 0:
                self.buf.clear()
                break
            if at > 0:
                del self.buf[:at]
            if len(self.buf) < 3:
                break
            if self.buf[1] != SOL:
                del self.buf[:1]
                continue
            ln = self.buf[2]
            total = ln + 4
            if len(self.buf) < total:
                break
            payload = bytes(self.buf[3 : 3 + ln])
            if self.buf[total - 1] != checksum(payload):
                self.bad += 1
                del self.buf[:1]
                continue
            done.append(payload)
            self.ok += 1
            del self.buf[:total]
        return done


# --------------------------------------------------------------------------- 收音机调谐器

class Tuner:
    def __init__(self) -> None:
        self.band = FM
        self.freq = 101.7
        self.playing = True
        self._seed = 12345

    def station(self) -> tuple[str, str, bool]:
        for band, freq, name, rds in STATIONS:
            if band == self.band and abs(freq - self.freq) < 0.05:
                return name, rds, True
        return "", "", False

    def signal(self) -> int:
        if not self.station()[2]:
            return 6 + (int(self.freq) % 12)
        self._seed = (self._seed * 1103515245 + 12345) & 0x7FFFFFFF
        return min(100, 62 + (int(self.freq * 10) % 30) + (self._seed % 5) - 2)

    def _snap(self, freq: float) -> float:
        lo, hi = LIMITS[self.band]
        step = STEP[self.band]
        snapped = round(max(lo, min(hi, freq)) / step) * step
        return round(snapped, 1 if self.band == FM else 0)

    def tune_step(self, forward: bool) -> None:
        self.freq = self._snap(self.freq + (STEP[self.band] if forward else -STEP[self.band]))

    def set_freq(self, band: int, freq: float) -> None:
        self.band = band
        self.freq = self._snap(freq)

    def seek(self, forward: bool) -> None:
        freqs = sorted(f for b, f, _, _ in STATIONS if b == self.band)
        if not freqs:
            return
        if forward:
            nxt = [f for f in freqs if f > self.freq + 0.01]
            self.freq = nxt[0] if nxt else freqs[0]
        else:
            prv = [f for f in freqs if f < self.freq - 0.01]
            self.freq = prv[-1] if prv else freqs[-1]

    def select_preset(self, slot: int) -> bool:
        for s, band, freq, _ in PRESETS:
            if s == slot:
                # 先切波段再钳频率：跨波段预设（AM 720）不能被按 FM 范围夹成 108。
                self.band = band
                self.freq = self._snap(freq)
                return True
        return False

    def flags(self, muted: bool) -> int:
        _, _, locked = self.station()
        value = 0
        if locked and self.band == FM:
            value |= FLAG_STEREO
        if locked:
            value |= FLAG_LOCKED
        if self.playing:
            # 输出开启与静音是两件事：静音不清这个位
            value |= FLAG_PLAYING
        if locked:
            value |= FLAG_RDS
        if muted:
            value |= FLAG_MUTED
        return value


# --------------------------------------------------------------------------- 媒体播放器

class MediaPlayer:
    def __init__(self, section: int, tracks: list[tuple[str, str, str, int]], seed: int) -> None:
        self.section = section
        self.tracks = tracks
        self.index = 0
        self.position_ms = 0
        self.playing = False
        self.shuffle = False
        self.repeat = REPEAT_ALL
        self.rng = random.Random(seed)

    def duration(self) -> int:
        if not self.tracks:
            return 0
        return self.tracks[self.index][3]

    def _next_index(self) -> int | None:
        if not self.tracks:
            return None
        if self.shuffle:
            if len(self.tracks) == 1:
                return 0
            pick = self.rng.randrange(len(self.tracks))
            return (pick + 1) % len(self.tracks) if pick == self.index else pick
        nxt = self.index + 1
        return nxt if nxt < len(self.tracks) else None

    def advance(self, dt_ms: int) -> None:
        if not self.playing or not self.tracks:
            return
        self.position_ms += max(0, dt_ms)
        guard = 0
        while self.duration() > 0 and self.position_ms >= self.duration() and guard < 100:
            guard += 1
            dur = self.duration()
            overshoot = self.position_ms - dur
            if self.repeat == REPEAT_ONE:
                self.position_ms = overshoot % dur
                continue
            nxt = self._next_index()
            if nxt is not None:
                self.index = nxt
                self.position_ms = overshoot
            elif self.repeat == REPEAT_ALL:
                self.index = 0
                self.position_ms = overshoot
            else:
                self.position_ms = dur
                self.playing = False
                break

    def play_pause(self) -> None:
        if self.tracks:
            self.playing = not self.playing

    def step(self, forward: bool) -> None:
        if not self.tracks:
            return
        if forward:
            self.index = (self.index + 1) % len(self.tracks)
        else:
            self.index = (self.index - 1) % len(self.tracks)
        self.position_ms = 0
        self.playing = True

    def select(self, index: int) -> bool:
        if index < 0 or index >= len(self.tracks):
            return False
        self.index = index
        self.position_ms = 0
        self.playing = True
        return True

    def seek(self, position_ms: int) -> None:
        self.position_ms = max(0, min(position_ms, self.duration()))

    def toggle_shuffle(self) -> None:
        self.shuffle = not self.shuffle

    def cycle_repeat(self) -> None:
        self.repeat = (self.repeat + 1) % 3

    @property
    def flags(self) -> int:
        value = 0
        if self.playing:
            value |= PLAYER_PLAYING
        if self.shuffle:
            value |= PLAYER_SHUFFLE
        return value


# --------------------------------------------------------------------------- 设备状态

class Bluetooth:
    def __init__(self) -> None:
        self.devices = BT_DEVICES
        self.connected = True
        self.device_id = 1

    def find(self, device_id: int):
        for device in self.devices:
            if device[0] == device_id:
                return device
        return None


class Aux:
    def __init__(self) -> None:
        self.gain = 55
        self.level = 0
        self.rng = random.Random(0xA55)

    def update(self) -> None:
        base = (self.gain * 3) // 4
        jitter = self.rng.randrange(24)
        self.level = max(0, min(100, base + jitter - 7))


class DeviceState:
    def __init__(self) -> None:
        self.source = SRC_RADIO
        self.volume = 22
        self.muted = False
        self.proto = PROTO_VERSION
        self.present = (
            PRESENT_RADIO
            | PRESENT_USB
            | PRESENT_BLUETOOTH
            | PRESENT_IPOD
            | PRESENT_AUX
            | PRESENT_NAVIGATION
        )
        self.tuner = Tuner()
        self.players = {
            SRC_USB: MediaPlayer(SRC_USB, USB_TRACKS, 0x51),
            SRC_BLUETOOTH: MediaPlayer(SRC_BLUETOOTH, BT_TRACKS, 0x82),
            SRC_IPOD: MediaPlayer(SRC_IPOD, IPOD_TRACKS, 0x13),
        }
        self.bt = Bluetooth()
        self.aux = Aux()

    def current_player(self) -> MediaPlayer | None:
        return self.players.get(self.source)


# --------------------------------------------------------------------------- 模拟器

class Simulator:
    def __init__(self, ser, args: argparse.Namespace) -> None:
        self.ser = ser
        self.args = args
        self.state = DeviceState()
        self.parser = FrameParser()
        self.last_tick = time.monotonic()

    # -- 发送 --
    def send(self, payload: bytes, what: str) -> None:
        raw = frame(payload)
        self.ser.write(raw)
        if not getattr(self.args, "quiet", False):
            print(f"  → {what:<16} {raw.hex(' ').upper()}")

    def send_caps(self) -> None:
        self.send(bytes([UP_CAPS, self.state.proto, self.state.present]), "CAPS")

    def send_info(self) -> None:
        self.send(bytes([UP_INFO]) + INFO_TEXT.encode("utf-8"), "INFO")

    def send_status(self) -> None:
        t = self.state.tuner
        self.send(
            bytes([UP_STATUS, t.band])
            + be16(raw_of(t.band, t.freq))
            + bytes([t.signal(), t.flags(self.state.muted), min(self.state.volume, 40)]),
            "STATUS",
        )

    def send_name(self) -> None:
        self.send(bytes([UP_NAME]) + self.state.tuner.station()[0].encode("utf-8"), "NAME")

    def send_rtext(self) -> None:
        self.send(bytes([UP_RTEXT]) + self.state.tuner.station()[1].encode("utf-8"), "RTEXT")

    def send_report(self) -> None:
        self.send_status()
        self.send_name()
        self.send_rtext()

    def send_source(self) -> None:
        self.send(bytes([UP_SOURCE, self.state.source]), "SOURCE")

    def send_player(self, section: int) -> None:
        player = self.state.players.get(section)
        if player is None:
            return
        self.send(
            bytes([UP_PLAYER, section])
            + be16(player.index)
            + be32(player.position_ms)
            + be32(player.duration())
            + bytes([player.flags, player.repeat]),
            "PLAYER",
        )

    def send_aux(self) -> None:
        self.send(bytes([UP_AUX, self.state.aux.gain, self.state.aux.level]), "AUX")

    def send_bt_state(self) -> None:
        bt = self.state.bt
        self.send(
            bytes([UP_BT_STATE, 1 if bt.connected else 0, bt.device_id or 0]),
            "BT_STATE",
        )

    def send_bt_devices(self) -> None:
        self.send(bytes([UP_LIST_SYNC, PHASE_BEGIN, SYNC_BT_DEVICES]), "BT BEGIN")
        for device_id, name, kind in self.state.bt.devices:
            raw = truncate_utf8(name, MAX_BT_NAME)
            self.send(
                bytes([UP_BT_DEVICE, device_id, kind, len(raw)]) + raw,
                "BT_DEVICE",
            )
        self.send(bytes([UP_LIST_SYNC, PHASE_END, SYNC_BT_DEVICES]), "BT END")

    def send_station_list(self) -> None:
        self.send(bytes([UP_LIST_SYNC, PHASE_BEGIN, SYNC_STATIONS]), "STATION BEGIN")
        for band, freq, name, _ in STATIONS:
            self.send(
                bytes([UP_STATION, band]) + be16(raw_of(band, freq)) + name.encode("utf-8"),
                "STATION",
            )
        self.send(bytes([UP_LIST_SYNC, PHASE_END, SYNC_STATIONS]), "STATION END")

    def send_preset_list(self) -> None:
        self.send(bytes([UP_LIST_SYNC, PHASE_BEGIN, SYNC_PRESETS]), "PRESET BEGIN")
        for slot, band, freq, label in PRESETS:
            self.send(
                bytes([UP_PRESET, slot, band])
                + be16(raw_of(band, freq))
                + label.encode("utf-8"),
                "PRESET",
            )
        self.send(bytes([UP_LIST_SYNC, PHASE_END, SYNC_PRESETS]), "PRESET END")

    def send_track_list(self, section: int, mask: int) -> None:
        player = self.state.players.get(section)
        if player is None:
            return
        self.send(bytes([UP_LIST_SYNC, PHASE_BEGIN, mask]), "TRACK BEGIN")
        for index, (title, artist, album, duration_ms) in enumerate(player.tracks):
            fields = [
                truncate_utf8(title, MAX_TRACK_TITLE),
                truncate_utf8(artist, MAX_TRACK_ARTIST),
                truncate_utf8(album, MAX_TRACK_ALBUM),
            ]
            payload = bytearray([UP_TRACK, section])
            payload += be16(index)
            payload += be32(duration_ms)
            for field in fields:
                payload.append(len(field))
                payload += field
            self.send(bytes(payload), "TRACK")
        self.send(bytes([UP_LIST_SYNC, PHASE_END, mask]), "TRACK END")

    def send_all_lists(self) -> None:
        self.send_station_list()
        self.send_preset_list()
        self.send_track_list(SRC_USB, SYNC_USB_TRACKS)
        self.send_track_list(SRC_IPOD, SYNC_IPOD_TRACKS)
        self.send_track_list(SRC_BLUETOOTH, SYNC_BT_TRACKS)
        self.send_bt_devices()

    def send_full(self) -> None:
        self.send_caps()
        self.send_info()
        self.send_source()
        self.send_status()
        self.send_name()
        self.send_rtext()
        self.send_all_lists()
        self.send_bt_state()
        for section in (SRC_USB, SRC_BLUETOOTH, SRC_IPOD):
            self.send_player(section)
        self.send_aux()

    def send_heartbeat(self) -> None:
        self.send_status()
        self.send_source()
        player = self.state.current_player()
        if player is not None:
            self.send_player(player.section)
        self.send_aux()
        self.send_bt_state()

    def ack(self, seq: int, cmd: int, result: int = 0) -> None:
        self.send(bytes([UP_ACK, seq & 0xFF, cmd, result]), "ACK")

    # -- 接收 --
    def handle(self, payload: bytes) -> None:
        if not payload:
            return
        cmd = payload[0]
        seq = payload[1] if len(payload) > 1 else 0
        arg = payload[2] if len(payload) > 2 else None
        print(f"  ← {CMD_NAMES.get(cmd, f'?{cmd:02X}'):<16} seq={seq} bytes={payload.hex(' ').upper()}")

        if self.args.reject:
            self.ack(seq, cmd, 1)
            print("    （--reject：一律拒绝）")
            return

        if cmd == DOWN_SET_BAND:
            if arg not in (FM, AM):
                self.ack(seq, cmd, 1)
                return
            self.state.tuner.band = arg
            self.state.tuner.freq = LIMITS[arg][0]
            self.state.tuner.seek(True)
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_TUNE_STEP:
            self.state.tuner.tune_step(bool(arg))
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SET_FREQ:
            if len(payload) < 5 or payload[2] not in (FM, AM):
                self.ack(seq, cmd, 1)
                return
            raw = int.from_bytes(payload[3:5], "big")
            band = payload[2]
            self.state.tuner.set_freq(band, raw / 10 if band == FM else float(raw))
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SEEK:
            self.state.tuner.seek(bool(arg))
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SELECT_PRESET:
            if arg is None or not self.state.tuner.select_preset(arg):
                self.ack(seq, cmd, 1)
                return
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SET_VOLUME:
            if arg is None or arg > 40:
                self.ack(seq, cmd, 1)
                return
            self.state.volume = arg
            if arg > 0:
                self.state.muted = False
            self.ack(seq, cmd)
            self.send_status()
        elif cmd == DOWN_SET_MUTE:
            self.state.muted = bool(arg)
            self.ack(seq, cmd)
            self.send_status()
        elif cmd == DOWN_QUERY_STATUS:
            self.send_status()
            self.send_source()
            player = self.state.current_player()
            if player is not None:
                self.send_player(player.section)
            self.send_aux()
            self.send_bt_state()
        elif cmd == DOWN_QUERY_LIST:
            self.send_all_lists()
        elif cmd == DOWN_QUERY_ALL:
            self.send_full()
        elif cmd == DOWN_SET_SOURCE:
            if arg is None or arg > SRC_NAVIGATION:
                self.ack(seq, cmd, 1)
                return
            self.state.source = arg
            player = self.state.players.get(arg)
            if player is not None and player.tracks and not player.playing:
                player.playing = True
            self.ack(seq, cmd)
            self.send_source()
            if player is not None:
                self.send_player(arg)
            if arg == SRC_RADIO:
                self.send_report()
            if arg == SRC_AUX:
                self.send_aux()
        elif cmd in (
            DOWN_PLAY_PAUSE,
            DOWN_NEXT,
            DOWN_PREV,
            DOWN_SEEK_MEDIA,
            DOWN_SELECT_TRACK,
            DOWN_TOGGLE_SHUFFLE,
            DOWN_CYCLE_REPEAT,
        ):
            player = self._media_for(cmd, seq, payload)
            if player is None:
                return
            if cmd == DOWN_PLAY_PAUSE:
                player.play_pause()
            elif cmd == DOWN_NEXT:
                player.step(True)
            elif cmd == DOWN_PREV:
                player.step(False)
            elif cmd == DOWN_SEEK_MEDIA:
                player.seek(int.from_bytes(payload[3:7], "big"))
            elif cmd == DOWN_SELECT_TRACK:
                index = int.from_bytes(payload[3:5], "big")
                if not player.select(index):
                    self.ack(seq, cmd, 1)
                    return
            elif cmd == DOWN_TOGGLE_SHUFFLE:
                player.toggle_shuffle()
            elif cmd == DOWN_CYCLE_REPEAT:
                player.cycle_repeat()
            self.ack(seq, cmd)
            self.send_player(player.section)
        elif cmd == DOWN_CONNECT_DEVICE:
            device = self.state.bt.find(arg) if arg is not None else None
            if device is None:
                self.ack(seq, cmd, 1)
                return
            self.state.bt.connected = True
            self.state.bt.device_id = device[0]
            self.state.source = SRC_BLUETOOTH
            bt_player = self.state.players[SRC_BLUETOOTH]
            if bt_player.tracks:
                bt_player.playing = True
            self.ack(seq, cmd)
            self.send_bt_state()
            self.send_source()
            self.send_player(SRC_BLUETOOTH)
        elif cmd == DOWN_SET_AUX_GAIN:
            if arg is None or arg > 100:
                self.ack(seq, cmd, 1)
                return
            self.state.aux.gain = arg
            self.ack(seq, cmd)
            self.send_aux()
        else:
            print(f"    （未知下行 0x{cmd:02X}，忽略）")
            self.ack(seq, cmd, 3)

    def _media_for(self, cmd: int, seq: int, payload: bytes) -> MediaPlayer | None:
        if len(payload) < 3:
            self.ack(seq, cmd, 1)
            return None
        section = payload[2]
        player = self.state.players.get(section)
        if player is None:
            self.ack(seq, cmd, 1)
            return None
        if self.state.source != section:
            self.ack(seq, cmd, 2)
            return None
        if cmd == DOWN_SEEK_MEDIA and len(payload) < 7:
            self.ack(seq, cmd, 1)
            return None
        if cmd == DOWN_SELECT_TRACK and len(payload) < 5:
            self.ack(seq, cmd, 1)
            return None
        return player

    def advance(self, dt_ms: int) -> None:
        player = self.state.current_player()
        if player is not None:
            player.advance(dt_ms)
        self.state.aux.update()

    def announce(self) -> None:
        if not self.args.no_heartbeat:
            self.send_full()


# --------------------------------------------------------------------------- 导帧

class _Collector:
    """替身串口：只把 write 的字节收起来，不碰任何真实端口。"""

    def __init__(self) -> None:
        self.buf = bytearray()

    def write(self, data: bytes) -> int:
        self.buf += data
        return len(data)


def dump_frames() -> int:
    """把开机 announce 的整段帧导成 hex，供 src/tests.rs 的 interop 测试使用。

    刻意复用 Simulator 的真实发送路径，导出来的流才确实等价于开机后串口上跑的东西。
    输出只有 hex（每行 96 字符），Rust 侧按空白切分后解码。
    """
    ser = _Collector()
    args = argparse.Namespace(
        port="-", baud=921_600, hz=5.0, no_heartbeat=False, reject=False, quiet=True
    )
    module = Simulator(ser, args)
    saved = sys.stdout
    sys.stdout = io.StringIO()
    try:
        module.send_full()
    finally:
        sys.stdout = saved

    raw = bytes(ser.buf)
    payloads = FrameParser().feed(raw)
    print(f"# frames={len(payloads)} bytes={len(raw)}", file=sys.stderr)
    hexs = raw.hex().upper()
    for i in range(0, len(hexs), 96):
        print(hexs[i : i + 96])
    return 0


# --------------------------------------------------------------------------- 入口

CMD_NAMES = {
    DOWN_SET_BAND: "SET_BAND",
    DOWN_TUNE_STEP: "TUNE_STEP",
    DOWN_SET_FREQ: "SET_FREQ",
    DOWN_SEEK: "SEEK",
    DOWN_SELECT_PRESET: "SELECT_PRESET",
    DOWN_SET_VOLUME: "SET_VOLUME",
    DOWN_SET_MUTE: "SET_MUTE",
    DOWN_QUERY_STATUS: "QUERY_STATUS",
    DOWN_QUERY_LIST: "QUERY_LIST",
    DOWN_SET_SOURCE: "SET_SOURCE",
    DOWN_PLAY_PAUSE: "PLAY_PAUSE",
    DOWN_NEXT: "NEXT",
    DOWN_PREV: "PREV",
    DOWN_SEEK_MEDIA: "SEEK",
    DOWN_SELECT_TRACK: "SELECT_TRACK",
    DOWN_TOGGLE_SHUFFLE: "TOGGLE_SHUFFLE",
    DOWN_CYCLE_REPEAT: "CYCLE_REPEAT",
    DOWN_CONNECT_DEVICE: "CONNECT_DEVICE",
    DOWN_SET_AUX_GAIN: "SET_AUX_GAIN",
    DOWN_QUERY_ALL: "QUERY_ALL",
}


def main() -> int:
    ap = argparse.ArgumentParser(description="假音频模块（协议见 docs/serial-protocol.md）")
    ap.add_argument("--port", help="模块侧串口号，如 COM6 或 /tmp/ttyB")
    ap.add_argument("--baud", type=int, default=921_600)
    ap.add_argument("--hz", type=float, default=5.0, help="心跳频率")
    ap.add_argument("--no-heartbeat", action="store_true", help="不主动上报，只应答主机的 QUERY")
    ap.add_argument("--reject", action="store_true", help="对所有下行命令回 ACK 拒绝")
    ap.add_argument("--quiet", action="store_true", help="不打印每一帧")
    ap.add_argument(
        "--dump-frames",
        action="store_true",
        help="不开串口，把开机 announce 序列导成 hex（供 src/tests.rs 重新采样）",
    )
    args = ap.parse_args()

    if args.dump_frames:
        return dump_frames()
    if not args.port:
        print("必须给 --port，例如 --port COM6（或改用 --dump-frames 只导出帧字节）")
        return 2

    import serial  # 延迟导入：--dump-frames 不需要 pyserial

    try:
        ser = serial.Serial(args.port, args.baud, timeout=0.05)
    except serial.SerialException as exc:
        print(f"打不开 {args.port}：{exc}")
        print("Windows 需要 com0com 之类的虚拟串口对；也可先跑主机侧 --serial 指向真实模块。")
        return 1

    module = Simulator(ser, args)
    period = 1.0 / args.hz if args.hz > 0 else 0.0
    next_beat = time.monotonic()

    print(
        f"假音频模块已启动：{args.port} @ {args.baud}，"
        f"心跳={'关' if args.no_heartbeat else f'{args.hz}Hz'}"
        f"{'，一律拒绝下行命令' if args.reject else ''}"
    )
    print("提示：另开一个终端跑  cargo run -- --serial <对端口> --baud 921600")

    module.announce()

    try:
        while True:
            chunk = ser.read(max(1, ser.in_waiting))
            if chunk:
                for payload in module.parser.feed(chunk):
                    module.handle(payload)

            now = time.monotonic()
            if not args.no_heartbeat and now >= next_beat:
                module.advance((now - module.last_tick) * 1000)
                module.last_tick = now
                module.send_heartbeat()
                next_beat = now + period
    except KeyboardInterrupt:
        print(f"\n收到 Ctrl-C。已发帧校验：好帧 {module.parser.ok}，坏帧 {module.parser.bad}")
        return 0
    finally:
        ser.close()


if __name__ == "__main__":
    raise SystemExit(main())