#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""按 radio-serial-protocol.md 实现的假收音模块。

它不只是一个"发帧脚本"：内部真的维护一台调谐器（波段、频率、当前电台、预设表），
收到下行命令会改变状态并按协议回报 ACK + STATUS + NAME + RTEXT。
所以主机侧"点调谐 → 频率真的变了"这条闭环能跑通，而不需要你手敲帧。

用法：
    pip install pyserial
    python tools/radio-sim.py --port COM6

    # 只应答主机的 QUERY，不主动心跳 —— 用来验证主机的拉取路径
    python tools/radio-sim.py --port COM6 --no-heartbeat

    # 所有下行命令一律拒绝 —— 用来验证主机不会假装执行成功
    python tools/radio-sim.py --port COM6 --reject

    # 不开串口，只把开机上报的那段字节导成 hex —— 改了协议编码后拿它更新
    # src/main.rs 里的 interop 测试（那个测试断言的是本脚本真产出的字节）
    python tools/radio-sim.py --dump-frames

协议细节见 docs/radio-serial-protocol.md。
"""

from __future__ import annotations

import argparse
import io
import sys
import time

import serial  # pip install pyserial

# ---- 帧 ----
SOH, SOL = 0x5A, 0xA5

# ---- 上行消息号 ----
UP_STATUS, UP_NAME, UP_RTEXT = 0x01, 0x02, 0x03
UP_PRESET, UP_STATION, UP_LIST_SYNC = 0x04, 0x05, 0x06
UP_ACK, UP_INFO = 0x07, 0x08

# ---- 下行消息号 ----
DOWN_SET_BAND, DOWN_TUNE_STEP, DOWN_SET_FREQ = 0x81, 0x82, 0x83
DOWN_SEEK, DOWN_SELECT_PRESET = 0x84, 0x85
DOWN_SET_VOLUME, DOWN_SET_MUTE = 0x87, 0x88
DOWN_QUERY_STATUS, DOWN_QUERY_LIST = 0x90, 0x91

# ---- 字段取值 ----
FM, AM = 0x00, 0x01
FLAG_STEREO, FLAG_LOCKED, FLAG_PLAYING, FLAG_RDS = 0x01, 0x02, 0x04, 0x08
SYNC_STATIONS, SYNC_PRESETS = 0x01, 0x02
PHASE_BEGIN, PHASE_END = 0x00, 0x01

BAND_NAME = {FM: "FM", AM: "AM"}
STEP = {FM: 0.1, AM: 9.0}
LIMITS = {FM: (87.5, 108.0), AM: (531.0, 1620.0)}

# 电台表沿用主机改版前内置的那一份，便于和旧版界面截图对照。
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
    return value.to_bytes(2, "big")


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
                del self.buf[:1]  # 噪声里恰好有个 5A，跳过继续找
                continue
            ln = self.buf[2]
            total = ln + 4
            if len(self.buf) < total:
                break  # 整帧还没收完
            payload = bytes(self.buf[3 : 3 + ln])
            if self.buf[total - 1] != checksum(payload):
                self.bad += 1
                del self.buf[:1]  # 校验错：从下一个字节重新找帧头
                continue
            done.append(payload)
            self.ok += 1
            del self.buf[:total]
        return done


# --------------------------------------------------------------------------- 假调谐器

class Tuner:
    """模块侧的真值：主机不再算这些，全部靠这里上报。"""

    def __init__(self) -> None:
        self.band = FM
        self.freq = 101.7
        self.playing = True
        self.volume = 22
        self.muted = False
        self._seed = int(self.freq * 10)

    # -- 电台查表 --
    def station(self) -> tuple[str, str, bool]:
        for band, freq, name, rds in STATIONS:
            if band == self.band and abs(freq - self.freq) < 0.05:
                return name, rds, True
        return "", "", False

    def signal(self) -> int:
        """锁定台时给一个随频率变化、随时间抖动的强度；没锁定时很低。"""
        if not self.station()[2]:
            return 6 + (int(self.freq) % 12)
        self._seed = (self._seed * 1103515245 + 12345) & 0x7FFFFFFF
        return 62 + (int(self.freq * 10) % 30) + (self._seed % 5) - 2

    # -- 调谐动作 --
    def _snap(self, freq: float) -> float:
        lo, hi = LIMITS[self.band]
        step = STEP[self.band]
        snapped = round(max(lo, min(hi, freq)) / step) * step
        # 频率线码精度只有 0.1MHz / 1kHz，这里对齐到线码可表示的值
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
                # 必须先切波段再钳频率：写成 self.band, self.freq = band, self._snap(freq)
                # 的话，右侧整体先求值，_snap 用的还是旧波段的范围 —— AM 720 会被
                # 当成 FM 夹成 108.0。跨波段预设正是最容易踩到它的地方。
                self.band = band
                self.freq = self._snap(freq)
                return True
        return False

    @property
    def flags(self) -> int:
        _, _, locked = self.station()
        flags = 0
        if locked and self.band == FM:
            flags |= FLAG_STEREO
        if locked:
            flags |= FLAG_LOCKED
        if self.playing and not self.muted:
            flags |= FLAG_PLAYING
        if locked:
            flags |= FLAG_RDS
        return flags


# --------------------------------------------------------------------------- 模块

class RadioModule:
    def __init__(self, ser: serial.Serial, args: argparse.Namespace) -> None:
        self.ser = ser
        self.args = args
        self.tuner = Tuner()
        self.parser = FrameParser()
        self.seq_seen = 0

    # -- 发送 --
    def send(self, payload: bytes, what: str) -> None:
        raw = frame(payload)
        self.ser.write(raw)
        print(f"  → {what:<16} {raw.hex(' ').upper()}")

    def send_status(self) -> None:
        t = self.tuner
        # 末字节是当前音量：主机显示哪个音量以这里为准，不再自己算
        self.send(
            bytes([UP_STATUS, t.band]) + be16(raw_of(t.band, t.freq))
            + bytes([min(t.signal(), 100), t.flags, min(t.volume, 40)]),
            "STATUS",
        )

    def send_name(self) -> None:
        name = self.tuner.station()[0]
        self.send(bytes([UP_NAME]) + name.encode("utf-8"), "NAME")

    def send_rtext(self) -> None:
        rds = self.tuner.station()[1]
        self.send(bytes([UP_RTEXT]) + rds.encode("utf-8"), "RTEXT")

    def send_report(self) -> None:
        """一次调谐后的完整回报：状态 + 台名 + RDS。"""
        self.send_status()
        self.send_name()
        self.send_rtext()

    def send_list(self) -> None:
        self.send(bytes([UP_INFO]) + INFO_TEXT.encode("utf-8"), "INFO")

        self.send(bytes([UP_LIST_SYNC, PHASE_BEGIN, SYNC_STATIONS]), "LIST BEGIN")
        for band, freq, name, _ in STATIONS:
            self.send(
                bytes([UP_STATION, band]) + be16(raw_of(band, freq)) + name.encode("utf-8"),
                "STATION",
            )
        self.send(bytes([UP_LIST_SYNC, PHASE_END, SYNC_STATIONS]), "LIST END")

        self.send(bytes([UP_LIST_SYNC, PHASE_BEGIN, SYNC_PRESETS]), "PRESET BEGIN")
        for slot, band, freq, label in PRESETS:
            self.send(
                bytes([UP_PRESET, slot, band]) + be16(raw_of(band, freq)) + label.encode("utf-8"),
                "PRESET",
            )
        self.send(bytes([UP_LIST_SYNC, PHASE_END, SYNC_PRESETS]), "PRESET END")

    def ack(self, seq: int, cmd: int, result: int = 0) -> None:
        self.send(bytes([UP_ACK, seq, cmd, result]), "ACK")

    # -- 接收 --
    def handle(self, payload: bytes) -> None:
        if not payload:
            return
        cmd, seq = payload[0], (payload[1] if len(payload) > 1 else 0)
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
            self.tuner.band = arg
            self.tuner.freq = LIMITS[arg][0]
            self.tuner.seek(True)
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_TUNE_STEP:
            self.tuner.tune_step(bool(arg))
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SET_FREQ:
            if len(payload) < 5 or payload[2] not in (FM, AM):
                self.ack(seq, cmd, 1)
                return
            raw = int.from_bytes(payload[3:5], "big")
            self.tuner.set_freq(payload[2], raw / 10 if payload[2] == FM else float(raw))
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SEEK:
            self.tuner.seek(bool(arg))
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SELECT_PRESET:
            if arg is None or not self.tuner.select_preset(arg):
                self.ack(seq, cmd, 1)
                return
            self.ack(seq, cmd)
            self.send_report()
        elif cmd == DOWN_SET_VOLUME:
            # 音量刻度 0..=40，越界按"参数非法"拒绝且不改自身状态：
            # 主机现在是以我们的上报为准的，这里若偷偷夹取，主机就永远看不到被拒绝。
            if arg is None or arg > 40:
                self.ack(seq, cmd, 1)
                return
            self.tuner.volume = arg
            self.ack(seq, cmd)
            # 音量真值在模块这边，主机要等 STATUS 才更新显示，所以必须回报
            self.send_status()
        elif cmd == DOWN_SET_MUTE:
            self.tuner.muted = bool(arg)
            self.ack(seq, cmd)
            self.send_status()  # 静音会影响"输出开启"标志位
        elif cmd == DOWN_QUERY_STATUS:
            self.send_report()
        elif cmd == DOWN_QUERY_LIST:
            self.send_list()
            self.send_report()
        else:
            print(f"    （未知下行 0x{cmd:02X}，忽略）")

    def snapshot_line(self) -> str:
        name, _, locked = self.tuner.station()
        return (
            f"{BAND_NAME[self.tuner.band]} {self.tuner.freq:<7.1f} "
            f"{'锁定 ' + name if locked else '未锁定'} "
            f"信号={self.tuner.signal()} vol={self.tuner.volume}{'(静音)' if self.tuner.muted else ''}"
        )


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
}


# --------------------------------------------------------------------------- 导帧

class _Collector:
    """替身串口：只把 write 的字节收起来，不碰任何真实端口。"""

    def __init__(self) -> None:
        self.buf = bytearray()

    def write(self, data: bytes) -> int:
        self.buf += data
        return len(data)


def dump_frames() -> int:
    """把开机自动上报的一整段帧导成 hex，供 `src/main.rs` 的互解测试取用。

    这个入口是给交叉验证兜底的：`interop_decodes_the_python_simulator_stream` 断言的是
    **Python 真产出的字节**，所以只要协议编码动过（比如 STATUS 加了 volume 字节），
    就必须重新跑一次这个命令把 hex 换掉 —— 否则测试红的是那串旧字节，不是代码错了。

    刻意复用 `RadioModule` 的真实发送路径（而不是另写一份组帧代码），
    导出来的流才确实等价于 `--port COMx` 开机后串口上跑的东西。
    """
    ser = _Collector()
    args = argparse.Namespace(port="-", baud=115_200, hz=5.0, no_heartbeat=False, reject=False)
    module = RadioModule(ser, args)
    saved = sys.stdout
    sys.stdout = io.StringIO()  # 屏蔽 send() 的逐帧打印，只留最后这段 hex
    try:
        module.send_list()
        module.send_report()
        # 主机一连上就会拉两次，把应答也算进同一段流里
        module.handle(bytes([DOWN_QUERY_STATUS, 0]))
        module.handle(bytes([DOWN_QUERY_LIST, 1]))
    finally:
        sys.stdout = saved

    raw = bytes(ser.buf)
    payloads = FrameParser().feed(raw)
    print(f"# 帧数 {len(payloads)}，字节数 {len(raw)}")
    statuses = [p for p in payloads if p and p[0] == UP_STATUS]
    if statuses:
        last = statuses[-1]
        print(f"# 末条 STATUS: {' '.join(f'{b:02X}' for b in last)}"
              f"  band={last[1]} raw={int.from_bytes(last[2:4], 'big')}"
              f" signal={last[4]} flags={last[5]} volume={last[6]}")
    names = [p for p in payloads if p and p[0] == UP_NAME]
    if names:
        print(f"# 台名: {names[-1][1:].decode('utf-8')}")
    print("// 粘进 src/main.rs 的 interop 测试：")
    hexs = raw.hex().upper()
    for i in range(0, len(hexs), 96):
        print(f'            "{hexs[i:i + 96]}",')
    return 0


# --------------------------------------------------------------------------- 入口

def main() -> int:
    ap = argparse.ArgumentParser(description="假收音模块（串口协议见 docs/radio-serial-protocol.md）")
    ap.add_argument("--port", help="模块侧串口号，如 COM6 或 /tmp/ttyB")
    ap.add_argument("--baud", type=int, default=115_200)
    ap.add_argument("--hz", type=float, default=5.0, help="STATUS 心跳频率")
    ap.add_argument("--no-heartbeat", action="store_true", help="不主动上报，只应答主机的 QUERY")
    ap.add_argument("--reject", action="store_true", help="对所有下行命令回 ACK 拒绝")
    ap.add_argument("--dump-frames", action="store_true",
                    help="不开串口，把开机 announce 序列导成 hex 打到 stdout"
                         "（供 src/main.rs 的互解测试重新采样）")
    args = ap.parse_args()

    if args.dump_frames:
        return dump_frames()
    if not args.port:
        print("必须给 --port，例如 --port COM6（或改用 --dump-frames 只导出帧字节）")
        return 2

    try:
        ser = serial.Serial(args.port, args.baud, timeout=0.05)
    except serial.SerialException as exc:
        print(f"打不开 {args.port}：{exc}")
        print("Windows 需要 com0com 之类的虚拟串口对；也可先跑主机侧 --serial 指向真实模块。")
        return 1

    module = RadioModule(ser, args)
    period = 1.0 / args.hz if args.hz > 0 else 0.0
    next_beat = time.monotonic()

    print(f"假收音模块已启动：{args.port} @ {args.baud}，"
          f"心跳={'关' if args.no_heartbeat else f'{args.hz}Hz'}"
          f"{'，一律拒绝下行命令' if args.reject else ''}")
    print(f"初始状态：{module.snapshot_line()}")
    print("提示：另开一个终端跑  cargo run -- --serial <对端口>")

    # 启动时先主动 announce 一轮，方便直接看串口抓包调试。
    # --no-heartbeat 时不发：把填满首屏的责任全交给主机的 QUERY，正好验证拉取路径。
    if not args.no_heartbeat:
        module.send_list()
        module.send_report()

    try:
        while True:
            chunk = ser.read(max(1, ser.in_waiting))
            if chunk:
                for payload in module.parser.feed(chunk):
                    module.handle(payload)

            if not args.no_heartbeat and time.monotonic() >= next_beat:
                module.send_status()
                next_beat = time.monotonic() + period
    except KeyboardInterrupt:
        print(f"\n收到 Ctrl-C。已发帧校验：好帧 {module.parser.ok}，坏帧 {module.parser.bad}")
        return 0
    finally:
        ser.close()


if __name__ == "__main__":
    raise SystemExit(main())
