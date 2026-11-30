# 音频模块串口协议 v2

车机主机（`car-infotainment`）与音频模块之间的串行数据协议。
收音机、USB、蓝牙、iPod、AUX 的**状态全部由模块上报**；主机只下发请求，界面等上报才变。
导航是主机本地应用：路线、目的地、指引、进度不进串口，模块只接受并上报
`source=navigation`，表示把音频路由切到导航。

* 电气/链路层：8N1，**默认 921600 bps**（`--baud` 可改；部分 USB 转串口芯片或
  com0com 不支持 921600 时请显式降速）
* 传输方式：字节流，无帧间距要求，一帧可跨多次 `read` 到达
* 实现位置：编解码在 [src/radio_link.rs](../src/radio_link.rs)，收发线程在
  [src/radio_serial.rs](../src/radio_serial.rs)，状态迁移在 [src/main.rs](../src/main.rs)
  的 `AppState::apply_up`，模拟器在 [tools/device-sim.py](../tools/device-sim.py)

---

## 1. 帧格式

```text
偏移   长度    字段      说明
0      1       SOH       0x5A
1      1       SOL       0xA5
2      1       LEN       payload 字节数，0..=255
3      LEN     PAYLOAD   PAYLOAD[0] 是消息号，其余是该消息的字段
3+LEN  1       CHK       校验和
```

一帧总长 `LEN + 4`。**上下行同构** —— 只有消息号的取值范围不同（上行 `0x01..0x7F`，
下行 `0x80..0xFF`）。

### 1.1 校验和

```
CHK = ( LEN + PAYLOAD[0] + PAYLOAD[1] + … + PAYLOAD[LEN-1] ) 的 8 位回绕和
```

即所有字节按 `u8` 相加，溢出直接丢弃（等价于 `mod 256`）。长度字节**参与**求和。

例：`SET_FREQ FM 101.7 seq=7` 的 payload 是 `83 07 00 03 F9`，`LEN = 05`

```
05 + 83 + 07 + 00 + 03 + F9 = 395 = 0x18B  →  回绕  →  0x8B
完整帧：5A A5 05 83 07 00 03 F9 8B
```

### 1.2 字节序与编码约定

| 约定 | 规则 |
|---|---|
| 多字节整数 | **大端**（high byte first） |
| 频率线码 | FM：单位 **0.1 MHz**，取值 875..1080 → 87.5..108.0<br>AM：单位 **1 kHz**，取值 531..1620 |
| 文本 | **UTF-8**，带 1 字节长度前缀；长度按字节计，主机按 UTF-8 字符边界截断 |
| 布尔 | 单字节，明确只接受 `0x00` / `0x01`（不要"非零即真"，否则噪声 0x80 会被当成真） |
| 序号 `seq` | 主机维护，`u8` 自增回绕；模块必须在 ACK 里原样回显 |

### 1.3 接收端的同步要求

主机按字节流扫描，遇到下列情况会**跳过一字节重新找帧头**（自动重同步，不断链）：

* 帧头不是 `5A A5`（噪声里恰好出现 `5A`）
* 校验和不匹配
* `phase` / 波段码 / section / repeat 等字段取值非法 → 整帧丢弃并计入 `link.faults`

---

## 2. 线码：source / section 共用一张表

`SOURCE` 的 `source`、`PLAYER/TRACK` 的 `section`、下行媒体命令的 `section` 全部使用这组值：

| 值 | 含义 |
|---|---|
| 0 | radio |
| 1 | usb |
| 2 | bluetooth |
| 3 | ipod |
| 4 | aux |
| 5 | navigation |

`PLAYER / TRACK / PLAY_PAUSE / NEXT / PREV / SEEK / SELECT_TRACK / TOGGLE_SHUFFLE /
CYCLE_REPEAT` 的 `section` **只允许 1/2/3**；收到 0/4/5 或未知值整帧按非法丢弃。

---

## 3. 上行消息（模块 → 主机）

### 0x01 STATUS — 收音机状态 + 全局音量/静音

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 1 | = `0x01` | 消息号 |
| 1 | 1 | band | 波段码 |
| 2 | 2 | freq | 频率线码，大端 |
| 4 | 1 | signal | 信号强度 0..=100，越界主机钳到 100 |
| 5 | 1 | flags | 见下 |
| 6 | 1 | volume | 功放当前音量 0..=40，越界主机钳到 40 |

| bit | 含义 |
|---|---|
| 0 | 立体声 |
| 1 | 已锁定电台（未锁定则主机显示"无信号"） |
| 2 | 音频输出开启 —— 主机的播放/暂停图标读这个位 |
| 3 | RDS 数据有效 |
| 4 | **全局静音**。静音**不**清 bit2；播放/暂停与静音是两件事 |

STATUS 同时是链路心跳与全局音量/静音的真值来源。即使当前 source 是 USB，
模块也应以 5Hz 继续发 STATUS，让主机的音量/静音保持新鲜。

### 0x02 NAME / 0x03 RTEXT

`02 <UTF-8 台名>`、`03 <UTF-8 文本>`。空 payload（只有消息号）表示清空。

### 0x04 PRESET — 一个预设槽位

| 偏移 | 长度 | 字段 |
|---|---|---|
| 1 | 1 | slot，**1..=6**，越界丢弃并计 fault |
| 2 | 1 | band |
| 3 | 2 | freq 线码 |
| 5 | n | label UTF-8 |

### 0x05 STATION — 电台列表里的一条

| 偏移 | 长度 | 字段 |
|---|---|---|
| 1 | 1 | band |
| 2 | 2 | freq 线码 |
| 4 | n | name UTF-8 |

### 0x06 LIST_SYNC — 列表传输边界

| 偏移 | 长度 | 字段 |
|---|---|---|
| 1 | 1 | phase：`0x00` = BEGIN，`0x01` = END，其他值非法 |
| 2 | 1 | mask，见下 |

| bit | 列表 |
|---|---|
| 0 | 电台 |
| 1 | 预设 |
| 2 | USB 曲库 |
| 3 | iPod 曲库 |
| 4 | 蓝牙曲库 |
| 5 | 蓝牙设备 |

严格规则：

* 一次 BEGIN/END 只能置**一个**已知 bit；`mask=0`、多 bit、未知 bit 都按非法丢弃。
* `BEGIN` 清对应暂存区，生效列表原样保留；中间条目进暂存区；`END` 整块替换。
* `END` 必须与当前 BEGIN 的 bit 一致；无 BEGIN 的 END、重复 END、bit 不匹配都**不替换**，
  计 fault 并放弃本次暂存。
* 同步超过 **5 秒**未 END、或链路 Offline，主机中止同步、清暂存、清 loading。
* 列表为空也要发 `BEGIN` + `END`，用于清空旧列表；"空列表"与"尚未上报"靠
  `reported` / `present` 区分。
* 不遵守时序、直接流式发单条 TRACK/STATION 的模块也能用：主机按 index/频点合并，
  只是没有原子替换。

### 0x07 ACK — 指令回执

| 偏移 | 长度 | 字段 |
|---|---|---|
| 1 | 1 | seq 原样回显 |
| 2 | 1 | cmd 原样回显下行消息号 |
| 3 | 1 | result：`0x00` 已接受 / `0x01` 参数非法 / `0x02` 当前状态不允许 / `0x03` 不支持 |

主机只把 ACK 写进事件队列，**不用它改任何状态**。状态一律以 STATUS/SOURCE/PLAYER 等上报为准。

### 0x08 INFO — 模块型号与固件

`08 <UTF-8>`。建议连接建立后主动发一条。

### 0x09 SOURCE — 当前音源

`09 <source>`。模块在连接、切源、收到 `SET_SOURCE` 后上报。主机在收到第一条 SOURCE
之前不把默认音源当成真值。**模块不应自行切到 navigation** —— 只有收到
`SET_SOURCE(navigation)` 才把它作为当前音源上报。

### 0x0A PLAYER — 某个媒体 section 的播放状态

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 1 | 1 | section | 1/2/3 |
| 2 | 2 | index | 曲目在列表中的位置 |
| 4 | 4 | position_ms | 当前进度，u32 大端 |
| 8 | 4 | duration_ms | 当前曲目时长，u32 大端；0 表示未知 |
| 12 | 1 | flags | bit0=playing，bit1=shuffle |
| 13 | 1 | repeat | 0=off，1=all，2=one；其他值整帧丢弃 |

PLAYER 自带时长，所以曲库列表还没传完时主机也能画进度条。当前媒体源建议以 5Hz 上报，
曲目结束时模块推进 index 并继续上报。

### 0x0B TRACK — 曲库里的一条

| 偏移 | 长度 | 字段 |
|---|---|---|
| 1 | 1 | section：1/2/3 |
| 2 | 2 | index，u16 大端 |
| 4 | 4 | duration_ms，u32 大端 |
| 8 | 1 | title_len |
| 9 | n | title UTF-8 |
| … | 1 | artist_len + artist |
| … | 1 | album_len + album |

字段上限（按 UTF-8 字节计）：title ≤ **96**、artist ≤ **64**、album ≤ **80**。
三个长度必须恰好消耗完 payload，多一字节或少一字节都按非法丢弃。单帧总长必须 ≤ 255；
模块负责按字符边界截断，主机不做分片重组。

### 0x0C BT_DEVICE — 蓝牙设备列表里的一条

| 偏移 | 长度 | 字段 |
|---|---|---|
| 1 | 1 | device_id，稳定 id（不是数组下标） |
| 2 | 1 | kind：0=phone，1=speaker |
| 3 | 1 | name_len |
| 4 | n | name UTF-8，≤64 字节 |

设备可能因重扫而重排，`device_id` 保持不变；`CONNECT_DEVICE` 与 `BT_STATE` 都用它。

### 0x0D BT_STATE — 蓝牙连接状态

`0D <connected 0/1> <device_id>`。未连接时 device_id 忽略。

### 0x0E AUX — 线路输入状态

`0E <gain 0..100> <level 0..100>`。主机对越界值钳制。电平建议 5Hz 上报。

### 0x0F CAPS — 协议版本与可用音源

`0F <proto_version> <present_mask>`。

| present bit | 音源 |
|---|---|
| 0 | radio |
| 1 | usb |
| 2 | bluetooth |
| 3 | ipod |
| 4 | aux |
| 5 | navigation |

主机用它区分"设备未接入"与"尚未上报"。当前 `proto_version = 2`。

---

## 4. 下行命令（主机 → 模块）

所有 payload 一律 `消息号 seq <参数…>`，`seq` 在 payload[1]。

| 消息号 | 名称 | 参数 | 主机触发点 |
|---|---|---|---|
| `0x81` | SET_BAND | `band` | 收音机面板 FM/AM |
| `0x82` | TUNE_STEP | `dir` 0=下 1=上 | ±0.1 / ±9 按钮 |
| `0x83` | SET_FREQ | `band freq_hi freq_lo` | 点电台列表 |
| `0x84` | SEEK | `dir` | 收音机搜台 |
| `0x85` | SELECT_PRESET | `slot` 1..=6 | P1..P6 |
| `0x86` | STORE_PRESET | 保留 | 当前 UI 不发送 |
| `0x87` | SET_VOLUME | `value` 0..=40 | 音量滑杆、键盘 ↑↓ |
| `0x88` | SET_MUTE | `muted` | 静音按钮 |
| `0x90` | QUERY_STATUS | 无 | 小快照查询 / 静默探测 |
| `0x91` | QUERY_LIST | 无 | 请求全部列表 |
| `0x92` | SET_SOURCE | `source` | 音源轨点击 |
| `0x93` | PLAY_PAUSE | `section` | 播放/暂停 |
| `0x94` | NEXT / `0x95` PREV | `section` | 下一曲/上一曲 |
| `0x96` | SEEK | `section pos(4B)` | 进度条拖拽 |
| `0x97` | SELECT_TRACK | `section index(2B)` | 点曲目 |
| `0x98` | TOGGLE_SHUFFLE | `section` | 随机播放 |
| `0x99` | CYCLE_REPEAT | `section` | 循环模式 |
| `0x9A` | CONNECT_DEVICE | `device_id` | 蓝牙设备列表 |
| `0x9B` | SET_AUX_GAIN | `gain` 0..=100 | AUX 增益滑杆 |
| `0x9C` | QUERY_ALL | 无 | 连接/恢复时拉全量 |

### 4.1 媒体命令必须带 section

`PLAY_PAUSE / NEXT / PREV / SEEK / SELECT_TRACK / TOGGLE_SHUFFLE / CYCLE_REPEAT` 都带
`section`。模块若 `section != 当前 source`，回 `ACK result=2`，**不要**把命令作用到
另一个音源。这样即使主机命令队列在重连窗口丢了一条 SET_SOURCE，后续播放命令也不会
误伤旧音源。

### 4.2 音量与静音

**音量与静音的真值都在模块。**

* 主机 `set_volume` / `volume_step` 只下发 `0x87 SET_VOLUME`，不先改自己的显示。
* 模块收到 `SET_VOLUME(value>0)` 时**自动解除静音**，并在同一帧 STATUS 里回报。
* `SET_MUTE` 只改模块的静音位，回 STATUS（bit4）。主机不本地翻位。
* 不接受的值请**保持自身状态不变**并回 `ACK result=1`；不要偷偷夹到合法范围再上报。
* 主机在无串口 / 离线 / 队列满时**不再本机生效**：界面显示未连接，控件禁用。

### 4.3 seq 与 revision

`seq` 由主机独立自增，与快照里的 `revision` 无关。`revision` 是"主机指令版本"，
对所有指令（含切歌、导航、Ping）无条件 +1；拿它当 seq 会让与音频无关的指令也占号。

---

## 5. 心跳、在线与查询

| 阶段 | 触发 | 主机动作 | 界面 |
|---|---|---|---|
| 端口打开 | 串口线程 `Online` | 发一条 `QUERY_ALL` | 显示"端口已打开，等待上报" |
| 首帧状态 | 任意状态类帧 | 置 `online=true` | 在线 |
| 正常 | 有帧到达 | `missed_probes` 归零 | 在线 |
| 静默 2s | `RADIO_LINK_STALE_MS` | 发 `QUERY_STATUS`，每 1s 补探 | 仍显示在线 |
| 连续 2 次探测无人应 | `RADIO_LINK_PROBE_MAX_MISSED` | 判定离线（约 4s） | 未连接 |
| 离线期间 | 每 2s | 继续发 `QUERY_STATUS` | 未连接 |
| 模块答话 | 任意状态帧 | 恢复在线并发 `QUERY_ALL` | 在线 |

* `QUERY_STATUS` 必须回：STATUS + SOURCE + 当前媒体源 PLAYER + AUX + BT_STATE（小快照）。
* `QUERY_LIST` 回全部列表（各自 BEGIN/END）。
* `QUERY_ALL` 回 CAPS + INFO + SOURCE + STATUS + NAME + RTEXT + 全部列表 + BT_STATE +
  三个 PLAYER + AUX。主机在端口打开和静默恢复时各发一次。
* ACK 不参与在线判定，也不重置静默计时之外的任何状态。

建议模块以 5Hz 发 `STATUS + SOURCE + 当前 PLAYER + AUX + BT_STATE`；列表只在连接、
变化、QUERY 时发。

---

## 6. 字节示例

以下下行帧由 [src/radio_link.rs](../src/radio_link.rs) 的
`media_command_frames_match_the_documented_bytes` 逐字节核对：

| payload | LEN | 完整帧 | 说明 |
|---|---|---|---|
| `92 00 05` | 03 | `5A A5 03 92 00 05 9A` | SET_SOURCE · 切到导航 |
| `93 01 01` | 03 | `5A A5 03 93 01 01 98` | PLAY_PAUSE · USB |
| `94 02 02` | 03 | `5A A5 03 94 02 02 9B` | NEXT · 蓝牙 |
| `95 03 03` | 03 | `5A A5 03 95 03 03 9E` | PREV · iPod |
| `96 04 01 00 00 EA 60` | 07 | `5A A5 07 96 04 01 00 00 EA 60 EC` | SEEK · USB 60 秒 |
| `97 05 03 00 05` | 05 | `5A A5 05 97 05 03 00 05 A9` | SELECT_TRACK · iPod 第 5 首 |
| `98 06 01` | 03 | `5A A5 03 98 06 01 A2` | TOGGLE_SHUFFLE · USB |
| `99 07 01` | 03 | `5A A5 03 99 07 01 A4` | CYCLE_REPEAT · USB |
| `9A 08 02` | 03 | `5A A5 03 9A 08 02 A7` | CONNECT_DEVICE · 设备 2 |
| `9B 09 50` | 03 | `5A A5 03 9B 09 50 F7` | SET_AUX_GAIN · 80 |
| `9C 0A` | 02 | `5A A5 02 9C 0A A8` | QUERY_ALL |

上行 STATUS 示例（FM 101.7 / 信号 89 / 立体声+锁定+RDS+静音 / 音量 24）：

```
payload: 01 00 03 F9 59 1B 18   LEN=07
CHK = 07+01+00+03+F9+59+1B+18 = 0x190 → 回绕 0x90
帧: 5A A5 07 01 00 03 F9 59 1B 18 90
```

---

## 7. 一次完整会话

```
模块                                     主机
 │  0x90 QUERY_STATUS seq=0  ──────────▶│  端口打开后先拉全量
 │  0x9C QUERY_ALL    seq=1  ──────────▶│
 │◀────  0x0F CAPS / 0x08 INFO           │
 │◀────  0x09 SOURCE / 0x01 STATUS       │
 │◀────  0x06 BEGIN(电台) + STATION… + END│
 │◀────  0x06 BEGIN(预设) + PRESET… + END│
 │◀────  0x06 BEGIN(USB 曲库) + TRACK… + END
 │◀────  0x06 BEGIN(iPod 曲库) + TRACK… + END
 │◀────  0x06 BEGIN(蓝牙曲库) + TRACK… + END
 │◀────  0x06 BEGIN(蓝牙设备) + BT_DEVICE… + END
 │◀────  0x0D BT_STATE / 0x0A PLAYER×3 / 0x0E AUX
 │◀────  5Hz STATUS + SOURCE + 当前 PLAYER + AUX + BT_STATE
 │                                      │
 │  用户点 USB                          │
 │  0x92 SET_SOURCE(1) ───────────────▶│
 │◀────  0x07 ACK(0, 92, 0) ────────────│
 │◀────  0x09 SOURCE(1) / 0x0A PLAYER(1)│  界面这时才切到 USB
```

要点：**ACK 不是状态来源**。切源、频率、台名、音量、曲目都等对应上报。

---

## 8. 快照字段映射

| WebSocket 快照字段 | 来源 |
|---|---|
| `state.source` | `0x09 SOURCE` |
| `state.volume` / `state.muted` | `0x01 STATUS.volume` / flags bit4 |
| `state.device.online` | 是否收到过合法状态帧（见 §5） |
| `state.device.port_open` | 串口线程是否成功打开端口 |
| `state.device.present` | `0x0F CAPS.present_mask` |
| `state.device.proto` | `0x0F CAPS.proto_version` |
| `state.radio.*` | STATUS / NAME / RTEXT / STATION / PRESET |
| `state.radio.loading` | 电台或预设列表正在同步 |
| `state.usb` / `state.ipod` | PLAYER + TRACK + LIST_SYNC |
| `state.bt` | PLAYER + TRACK + BT_DEVICE + BT_STATE；设备用稳定 id |
| `state.aux` | `0x0E AUX` + CAPS.present bit4 |
| `state.navigation` | 主机本地，不上串口 |
| 各 `list_gen` / `devices_gen` | 列表每次替换/合并递增，供前端判断是否重建面板 |
| 各 `reported` | 是否收到过对应的状态消息；false 时显示"等待上报" |

---

## 9. 用模拟器喂数据

`tools/device-sim.py` 是按本协议写的**假音频模块**：自带收音机调谐器、三个播放器、
蓝牙设备与连接、AUX 状态。收到下行命令会真的改变状态并回报，所以
"点下一曲 → 索引变化"、"连蓝牙 → 切源"这些闭环能跑通。

### 9.1 准备虚拟串口对

Windows 上用 [com0com](https://github.com/dmkamish/com0com)（内核驱动，需管理员权限）
建一对互联虚拟串口，例如 `COM5 ↔ COM6`：

```powershell
& "C:\Program Files (x86)\com0com\setupcom.exe" --install-port COM5 --partner COM6
```

Linux 上用 `socat`：

```bash
socat -d -d pty,raw,echo=0,link=/tmp/ttyA pty,raw,echo=0,link=/tmp/ttyB
```

### 9.2 跑起来

```powershell
pip install pyserial

# 终端 1：假模块挂在 COM6
python tools/device-sim.py --port COM6 --baud 921600

# 终端 2：主机挂在 COM5
cargo run --release -- --serial COM5 --baud 921600
```

打开 <http://127.0.0.1:8899>，各音源面板应在 1–2 秒内由 QUERY_ALL 填满。

### 9.3 参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `--port` | 必填 | 模块侧串口号 |
| `--baud` | 921600 | 与主机一致 |
| `--hz` | 5 | 心跳频率 |
| `--no-heartbeat` | 关 | 只在变化时上报，用来验证主机 QUERY 拉取路径 |
| `--reject` | 关 | 对所有下行命令回 ACK 拒绝，验证主机不假装成功 |
| `--quiet` | 关 | 不打印每一帧 |
| `--dump-frames` | 关 | 不开串口，把开机 announce 导成 hex 供 interop 测试 |

调试建议：先跑 `--no-heartbeat`，确认首屏仍能靠 QUERY_STATUS/QUERY_ALL 填满；
再跑 `--reject`，确认 UI 不会假装执行成功。

---

## 10. 已知边界

* 主机**不实现**分片重组：文本必须一帧装得下（`LEN ≤ 255`）。
* 同一 section 的重复 TRACK 按 index 覆盖；index 大于当前长度时拒绝，避免稀疏空洞。
* 串口线程与状态机之间是内存通道；重连时线程会清空积压，避免执行过期指令。
* 协议没有加密与完整性保护（只有 8 位加法校验）。车机内部总线场景够用；
  若这条链路会出机箱，需要另加认证。
* 921600 对部分适配器/驱动过高：保留 `--baud` 覆盖，不做自动降速，避免把"线接错"
  伪装成"能用但帧错"。