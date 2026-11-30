# 车载娱乐系统 · Car Infotainment Head Unit

用 Rust 写的车机主机服务：浏览器作为车机屏幕，通过 **WebSocket** 下发按键指令，
服务端是唯一状态权威，以 **4Hz** 推送完整状态快照驱动界面实时刷新。

六个音源：**收音机（FM/AM）· USB · 蓝牙音乐 · iPod · AUX · 导航**。
其中前五个是**串口音频模块上报驱动的真数据**；导航是主机本地维护的离线应用
（路线、目的地、指引、进度不上串口），模块只负责把音频路由切到导航。

![收音机](docs/radio.png)
![导航](docs/nav.png)

## 功能

| 音源 | 能力 |
| --- | --- |
| 收音机 | 波段、频率、台名、RDS、信号强度、电台列表、预设全部由模块上报；主机的调谐/搜台/预设操作编码成下行命令。协议见 [docs/serial-protocol.md](docs/serial-protocol.md) |
| USB | 曲库、当前曲目、播放/暂停、进度、随机/循环全部由模块上报；主机只下发请求 |
| 蓝牙音乐 | 设备列表、稳定 `device_id`、连接状态、手机媒体库由模块上报；连接后由模块上报切源 |
| iPod | 曲库、播放状态、随机/循环由模块上报 |
| AUX | 输入增益与实时电平由模块上报 |
| 导航 | **主机本地**：高德风格的离线地图（Canvas 绘制路网/路线/车标/终点图钉/比例尺）、4 个目的地、路线几何即里程、剩余里程与 ETA、下一步指引与途经步骤、1–4 档缩放、暂停/继续、上一/下一目的地。切到导航源时中央舞台整块让给地图，封面/曲目信息/进度条/transport 全部隐藏 |

通用：音量 0–40 与静音**都以模块上报为准**（实体旋钮/功放限幅都在模块侧）；
音源切换也等模块回报。模块离线时所有音频源统一显示未连接、控件不生效；
导航是唯一例外：正常断线时若已在导航源，地图继续本地推进；`--no-serial`
开发模式下也允许本地进入导航。

## 架构

```
浏览器 (web/)                          Rust 服务端 (src/main.rs)
┌───────────────────┐   {"command":…}   ┌──────────────────────────┐
│ 点击按键 → 发送指令 │ ────────────────▶ │ apply() 编码下行命令      │
│                   │                   │   ↓                       │
│ 渲染快照 ← 逐帧插值 │ ◀──────────────── │ 每 250ms tick + 广播快照   │
└───────────────────┘   {"type":"state"} └──────────┬───────────────┘
                                                   │ 串口 5A A5|LEN|payload|CHK
                                                   ▼
                                          ┌──────────────────────┐
                                          │ 音频模块（device-sim.py│
                                          │ 可模拟全部音频源）     │
                                          └──────────────────────┘
```

五条关键设计：

1. **服务端权威 + 模块权威**：前端不维护播放状态，所有按键都只是"请求"。音频状态
   （音源、音量、静音、播放、曲库、蓝牙、AUX）一律以模块上报为准；导航是主机本地状态。
2. **推送而非轮询**：`tokio::sync::broadcast` 广播通道，每 250ms 推进一次快照，
   所有连接共享同一份 JSON 字符串（`Arc<String>`），无订阅者时直接跳过序列化。
3. **客户端插值**：4Hz 的快照不足以让进度条顺滑，前端记录快照到达时间，用
   `requestAnimationFrame` 在两次快照之间按本地时钟外推进度；用户拖动进度条时暂停插值。
4. **上报才是真值**：主机的音频指令只负责"下发"，界面状态一律等模块上报才变。
   ACK 只是回执，不改任何字段。上报事件在 ticker 的**同一次持锁**里排空应用，
   不额外起任务抢锁，推送频率严格保持 4Hz。
5. **列表同步原子替换**：电台/预设/USB/iPod/蓝牙曲库/蓝牙设备都用
   `LIST_SYNC(BEGIN/END)` 包起来，END 时整块替换；bit 不匹配、无 BEGIN 的 END、
   5 秒超时、断线都会放弃本次暂存，避免 UI 被半截列表清空。

## 目录

```
car-infotainment/
├── Cargo.toml
├── src/main.rs           服务端：状态机、指令、广播、路由
├── src/radio_link.rs     串口协议层：帧编解码、校验、流式拆帧与重同步（纯逻辑，无 IO）
├── src/radio_serial.rs   串口线程：拥有端口、收帧上报、待发指令写出、掉线重连
├── src/tests.rs          协议互操作与主机状态机测试
├── web/index.html        车机界面骨架（音源轨、播放区、导航地图舞台、音量条）
├── web/style.css         深色车机视觉
├── web/app.js            指令翻译、快照渲染、进度插值、地图绘制、断线重连
├── tools/device-sim.py   假音频模块：收音机 + USB + 蓝牙 + iPod + AUX
├── tools/sim-stream.hex  模拟器开机字节流，供 interop 测试交叉验证
├── tools/ws-probe.ps1    端到端协议回归（.NET WebSocket 客户端）
├── tools/ws-send.ps1     一次性指令注入（便于调试/截图）
├── docs/serial-protocol.md  音频模块串口协议文档
└── docs/*.png            界面截图
```

静态资源用 `include_str!` 编译进二进制，**单文件可执行程序，拷走就能跑**
（依赖 `serialport`，仍是纯 Rust，Windows 上不需要 MSVC 库）。

## 运行

音频数据来自串口模块，所以**必须告诉程序模块在哪个口**，否则直接退出：

```powershell
# 接了真实模块（或虚拟串口对）
cargo run --release -- --serial COM5 --baud 921600

# 没有模块，只看导航：显式关掉音频数据源
cargo run --release -- --no-serial

# 自定义 HTTP 端口
cargo run --release -- --no-serial --port 9000
```

| 参数 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `--serial COM5` | `SERIAL_PORT` | 无 | 音频模块串口。Windows 写 `COM5`，Linux 写 `/dev/ttyUSB0` |
| `--baud 921600` | `SERIAL_BAUD` | 921600 | 部分 USB 转串口芯片/com0com 不支持时显式降速 |
| `--port 8899` | `PORT` | 8899 | HTTP 监听端口 |
| `--no-serial` | — | 关 | 仅开发/CI：音频源恒显示未连接，导航仍可本地演示 |

打开 <http://127.0.0.1:8899>。服务监听 `0.0.0.0`，同一局域网内的手机/平板可作副屏，
多端状态实时同步。

调试接口：`GET /api/state` 返回当前快照 JSON，`ws://127.0.0.1:8899/ws` 是数据通道。
串口打不开时程序会打印原因并列出本机可用串口。

### 没有硬件：跑模拟器

```powershell
pip install pyserial
# 需要先建一对虚拟串口（com0com: COM5 ↔ COM6；Linux: socat）
python tools/device-sim.py --port COM6 --baud 921600
cargo run --release -- --serial COM5 --baud 921600
```

模拟器自带调谐器、三个播放器、蓝牙设备和 AUX 状态，收到命令会真的改状态并回报，
因此"点下一曲 → 索引变化""连蓝牙 → 自动切源"这些闭环能跑通。
详细参数见 [协议文档 §9](docs/serial-protocol.md)。

## 协议

**客户端 → 服务端**：单条 JSON 对象，`command` 字段区分动作。

```jsonc
{"command":"select_source","source":"usb"}      // radio | usb | bluetooth | ipod | aux | navigation
{"command":"play_pause"}
{"command":"next"}                               // 收音机下等价于"向上搜台"
{"command":"prev"}
{"command":"seek","position_ms":45000}
{"command":"select_track","index":3}
{"command":"toggle_shuffle"}
{"command":"cycle_repeat"}                       // off → all → one → off
{"command":"set_volume","value":24}              // 0..=40；下发给模块，等上报才显示
{"command":"volume_step","delta":-1}
{"command":"toggle_mute"}
{"command":"set_mute","value":true}
{"command":"set_band","band":"am"}               // fm | am
{"command":"tune","direction":"up"}              // 步进 0.1MHz / 9kHz
{"command":"seek_station","direction":"down"}    // 跳到相邻已知电台
{"command":"select_preset","slot":3}             // 1..=6
{"command":"select_station","band":"fm","freq":101.7}
{"command":"connect_device","device_id":1}       // 稳定 id，不是数组下标
{"command":"set_aux_gain","value":80}
{"command":"select_destination","index":2}        // 0..=3，选择后请求切到导航源
{"command":"nav_zoom","delta":1}                 // 地图缩放档位，钳制 1..=4
{"command":"ping"}
```

**服务端 → 客户端**：每 250ms 一帧完整快照（连接建立时立即发一帧）。

```jsonc
{
  "type": "state",
  "revision": 17,          // 主机指令序号
  "clients": 1,
  "uptime_ms": 113000,
  "state": {
    "source": "usb", "source_label": "USB", "source_reported": true,
    "volume": 28, "muted": false,   // 音量/静音取自模块 STATUS
    "notice": "下一曲（已下发 NEXT #7）",
    "events": ["…最近 6 条事件…"],
    // 音频模块链路状态。enabled=false 表示 --no-serial 开发模式。
    "device": { "enabled":true, "online":true, "port_open":true,
                "port":"COM5", "baud":921600, "module":"RH-FM100 FW2.1",
                "frames":1284, "proto":2, "present":63,
                "source_reported":true, "volume_reported":true, "muted_reported":true },
    "now": { "title":"起风了", "artist":"买辣椒也用券", "album":"起风了",
             "duration_ms":325000, "position_ms":86600,
             "duration_text":"5:25", "position_text":"1:26",
             "playing":true, "seekable":true, "badge":"USB" },
    "radio": { "band":"fm", "freq":101.7, "reported":true, "freq_display":"101.7",
               "freq_text":"101.7 MHz", "unit":"MHz", "step":0.1,
               "station":"城市音乐台", "rds":"…", "stereo":true, "signal":89,
               "has_signal":true, "rds_valid":true, "playing":true,
               "online":true, "loading":false, "module":"RH-FM100 FW2.1",
               "port":"COM5", "frames":1284,
               "stations_gen":1, "presets_gen":1,
               "presets":[…], "stations":[…当前波段…] },
    "usb":  { "index":4, "playing":true, "shuffle":false,
              "repeat":"all", "repeat_label":"列表循环", "count":10,
              "position_ms":86600, "duration_ms":325000,
              "reported":true, "loading":false, "list_gen":1, "tracks":[…] },
    "ipod": { … },
    "bt":   { "connected":true, "device_id":1, "device":"iPhone 15 Pro",
              "devices":[…], "devices_reported":true, "devices_gen":1,
              "state_reported":true, "devices_loading":false,
              "index":0, "playing":true, "shuffle":false, "repeat":"all",
              "reported":true, "loading":false, "list_gen":1, "tracks":[…] },
    "aux":  { "gain":86, "level":62, "reported":true, "present":true },
    "navigation": { … }   // 主机本地导航状态，字段同上一版
  }
}
```

非法指令不会断开连接，服务端把它写进 `notice` 回推给客户端。

### 音频指令与导航指令的区别

音频类指令（切源、播放、上下曲、seek、选曲、随机、循环、连蓝牙、AUX 增益、音量、静音）
都编码成串口下行命令发出，**不会立刻改变界面**，要等模块上报。`notice` 会写明下发结果，
例如「下一曲（已下发 NEXT #7）」。

导航类指令（`select_destination` / `nav_zoom` / 导航下的播放暂停与上下目的地）仍由主机
本地处理；`select_destination` 会额外请求模块把音源切到 navigation，但地图/里程/指引
不等模块回报。

模块静默时主机不会立刻判离线：静默 2s 后每 1s 主动发 `QUERY_STATUS`，连续两次没人应答
（约 4s）才转离线，此后每 2s 继续问；模块一答话就恢复在线并重拉 `QUERY_ALL`。
所以"只应不答"的模块也能正常工作。详见 [协议文档 §5](docs/serial-protocol.md)。

## 快捷键

| 按键 | 动作 |
| --- | --- |
| `空格` | 播放 / 暂停（导航下为暂停 / 继续导航） |
| `←` `→` | 上一曲 / 下一曲（收音机为搜台，导航为上一 / 下一个目的地） |
| `↑` `↓` | 音量 +1 / −1（模块离线时禁用） |

## 测试

单元测试（协议层：校验和回绕、噪声重同步、跨次 read 的分帧、UTF-8 标签、截断与非法字段、
TRACK 长度前缀与越界、LIST_SYNC mask、新命令逐字节；状态机：上报镜像、越界钳制、
四类列表原子替换、END 无 BEGIN / mask 不匹配 / 超时 / 断线、媒体指令只下发不改本地、
音量/静音以模块为准、离线无回落、导航本地逻辑）：

```powershell
cargo test          # 60 passed
```

其中 `interop_decodes_the_python_simulator_stream` 会把 **Python 模拟器真实产出的
1880 字节 / 68 帧**喂给 Rust 拆帧器并校验语义 —— 协议有 Rust / Python 两套实现，
各测各的全绿不代表两边理解一致，这条测试专门盯住它们漂移。

端到端协议回归（真实 WebSocket 连接，逐条下发指令并断言回推状态）：

```powershell
# 不接模块：只验证"未连接 / 指令不下发"的结构性行为（8 passed）
powershell -NoProfile -ExecutionPolicy Bypass -File tools/ws-probe.ps1

# 先起 tools/device-sim.py，再跑完整闭环（28 passed）
powershell -NoProfile -ExecutionPolicy Bypass -File tools/ws-probe.ps1 -Radio
```

覆盖切源、切歌、定位、暂停、音量/静音、蓝牙连接切源、AUX 增益、收音机闭环、
导航本地推进、推送频率等。上述数字是 921600 + com0com 虚拟串口对下的实测结果。

## 说明

- **五个音频源都已经是真实数据源**：台名、RDS、频率、信号、电台列表、预设、曲库、
  播放进度、蓝牙设备、AUX 电平全部来自串口模块上报。没有硬件时用
  `tools/device-sim.py` 假模块喂数据，虚拟串口对的建法见
  [协议文档 §9](docs/serial-protocol.md)。
- **导航仍是主机本地模拟**：没有引入高德 JS/Web 服务 SDK，不需要 Key、不联网。
  服务端只维护"路线几何 + 已行驶里程"，前端用 Canvas 画路网、路线、车标、终点；
  里程由折线几何累加，ETA 按 45km/h 平均车速折算，演示倍率 8×。
  要接真实高德数据，把 `DESTS` 换成路径规划结果、`NavView.route` 传真实经纬度即可。
- 在 Windows 上本工程用 **Rust stable GNU 工具链 + MinGW-w64 GCC 15.2** 构建
  （`-C linker=gcc`），不依赖 MSVC。