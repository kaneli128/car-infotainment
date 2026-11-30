# 车载娱乐系统 · Car Infotainment Head Unit

用 Rust 写的车机主机服务：浏览器作为车机屏幕，通过 **WebSocket** 下发按键指令，
服务端是唯一状态权威，以 **4Hz** 推送完整状态快照驱动界面实时刷新。

六个音源各自维护独立的播放器 / 调谐器 / 曲库 / 路线：**收音机（FM/AM）· USB · 蓝牙音乐 · iPod · AUX · 导航**。

![收音机](docs/radio.png)
![导航](docs/nav.png)

## 功能

| 音源 | 能力 |
| --- | --- |
| 收音机 | **真实数据源**：经串口与收音模块通信。FM/AM 波段切换、0.1MHz/9kHz 步进调谐、搜台、预设调用、台名与 RDS 文本、立体声标识、信号强度 —— 全部由模块上报，主机的操作编码成下行命令回发。协议见 [docs/radio-serial-protocol.md](docs/radio-serial-protocol.md) |
| USB | 10 首曲库、点选播放、上一曲/下一曲、进度拖拽定位、随机播放、顺序/列表/单曲循环 |
| 蓝牙音乐 | 设备列表与连接（连接后自动切源）、手机媒体库 5 首、元数据、播放控制 |
| iPod | 12 首曲库（含英文曲目）、点选播放、播放模式 |
| AUX | 输入增益 0–100%、服务端实时生成输入电平（VU 表）、线路信息 |
| 导航 | 高德地图风格的离线地图（Canvas 绘制路网 / 路线 / 车标 / 终点图钉 / 比例尺）、4 个目的地、路线几何即里程、剩余里程与 ETA、下一步指引与途经步骤、1–4 档缩放、暂停/继续、上一/下一目的地。**切到导航源时中央舞台整块让给地图**，封面 / 曲目信息 / 进度条 / transport 按键全部隐藏，右侧面板只留目的地与途经指引 |

通用：音量 0–40（**真值取自收音模块上报**，主机的设置只是下发请求；模块问不到时回落本机）、
静音（主机权威，调音量自动解除，并镜像告知模块）、全局音源切换、
服务端提示消息、在线客户端数、服务端运行时长、状态版本号、断线自动重连。

## 架构

```
浏览器 (web/)                          Rust 服务端 (src/main.rs)
┌───────────────────┐   {"command":…}   ┌──────────────────────────┐
│ 点击按键 → 发送指令 │ ────────────────▶ │ apply() 改状态            │
│                   │                   │   ↓                       │
│ 渲染快照 ← 逐帧插值 │ ◀──────────────── │ 每 250ms tick + 广播快照   │
└───────────────────┘   {"type":"state"} └──────────┬───────────────┘
                                                   │ 串口 5A A5|LEN|payload|CHK
                                                   ▼
                                          ┌──────────────────────┐
                                          │ 收音模块（radio-sim.py│
                                          │ 可在无硬件时模拟）     │
                                          └──────────────────────┘
```

四条关键设计：

1. **服务端权威**：前端不维护播放状态，所有按键都只是"请求"，界面只渲染服务端返回的
   快照。所以多个屏幕（中控 + 后排平板）同时打开时状态天然一致。
2. **推送而非轮询**：`tokio::sync::broadcast` 广播通道，每 250ms 推进播放进度并序列化一次
   快照，所有连接共享同一份 JSON 字符串（`Arc<String>`），无订阅者时直接跳过序列化。
3. **客户端插值**：4Hz 的快照不足以让进度条顺滑，前端记录快照到达时间，用
   `requestAnimationFrame` 在两次快照之间按本地时钟外推进度；用户拖动进度条时暂停插值。
4. **上报才是收音机的真值**：主机的收音机指令只负责"下发"，界面状态一律等模块上报才变。
   模块的 ACK 只是回执，不改变任何收音机字段 —— 这样即使模块执行慢或拒绝，
   UI 也不会先跳到一个假状态。上报事件在 ticker 的**同一次持锁**里排空应用，
   不额外起任务抢锁，也不额外广播，推送频率因此严格保持 4Hz。

播放进度由服务端推进，曲目结束支持**溢出顺延**（例如 250ms tick 在剩余 100ms 时结束，
多出的 150ms 记到下一曲），避免每首歌损失一点进度。

## 目录

```
car-infotainment/
├── Cargo.toml
├── src/main.rs           服务端：状态机、指令、广播、路由、单元测试
├── src/radio_link.rs     串口协议层：帧编解码、校验、流式拆帧与重同步（纯逻辑，无 IO）
├── src/radio_serial.rs   串口线程：拥有端口、收帧上报、待发指令写出、掉线重连
├── web/index.html        车机界面骨架（音源轨、播放区、导航地图舞台、音量条）
├── web/style.css         深色车机视觉
├── web/app.js            指令翻译、快照渲染、进度插值、地图绘制、断线重连
├── tools/ws-probe.ps1    端到端协议回归（.NET WebSocket 客户端，`-Radio` 走收音机闭环）
├── tools/ws-send.ps1     一次性指令注入（便于调试/截图）
├── tools/radio-sim.py    假收音模块：自带调谐器状态，按协议应答，无硬件时可跑
├── docs/radio-serial-protocol.md  收音模块串口协议文档
└── docs/*.png            界面截图
```

静态资源用 `include_str!` 编译进二进制，**单文件可执行程序，拷走就能跑**
（多了 `serialport` 一个依赖，仍然是纯 Rust，Windows 上不需要 MSVC 库）。

## 运行

收音机数据来自串口模块，所以**必须告诉程序模块在哪个口**，否则直接退出：

```powershell
# 接了真实模块（或虚拟串口对）
cargo run --release -- --serial COM5 --baud 115200

# 没有模块，只想看其余五个音源：显式关掉收音机数据源
cargo run --release -- --no-serial

# 自定义 HTTP 端口
cargo run --release -- --no-serial --port 9000
```

| 参数 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `--serial COM5` | `SERIAL_PORT` | 无 | 收音模块串口。Windows 写 `COM5`，Linux 写 `/dev/ttyUSB0` |
| `--baud 115200` | `SERIAL_BAUD` | 115200 | |
| `--port 8899` | `PORT` | 8899 | HTTP 监听端口 |
| `--no-serial` | — | 关 | 仅开发/CI：不启用收音机，收音机页恒显示模块未连接 |

打开 <http://127.0.0.1:8899>。服务监听 `0.0.0.0`，同一局域网内的手机/平板可作副屏，
多端状态实时同步。

调试接口：`GET /api/state` 返回当前快照 JSON，`ws://127.0.0.1:8899/ws` 是数据通道。
串口打不开时程序会打印原因并列出本机可用串口。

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
{"command":"set_volume","value":24}              // 0..=40，>0 时自动取消静音；下发给模块，等上报才显示
{"command":"volume_step","delta":-1}
{"command":"toggle_mute"}
{"command":"set_band","band":"am"}               // fm | am
{"command":"tune","direction":"up"}              // 步进 0.1MHz / 9kHz
{"command":"seek_station","direction":"down"}    // 跳到相邻已知电台
{"command":"select_preset","slot":3}             // 1..=6
{"command":"select_station","band":"fm","freq":101.7}
{"command":"connect_device","index":1}
{"command":"set_aux_gain","value":80}
{"command":"select_destination","index":2}        // 0..=3，选择后自动切到导航音源
{"command":"nav_zoom","delta":1}                 // 地图缩放档位，钳制 1..=4
{"command":"ping"}
```

**服务端 → 客户端**：每 250ms 一帧完整快照（连接建立时立即发一帧）。

```jsonc
{
  "type": "state",
  "revision": 17,          // 指令序号，便于判断"这条指令是否生效"
  "clients": 1,            // 在线客户端数
  "uptime_ms": 113000,
  "state": {
    "source": "usb", "source_label": "USB",
    "volume": 28, "muted": false,   // 音量取自模块 STATUS.volume；静音由主机决定
    "notice": "定位到 1:26",          // 服务端回执，界面顶部提示条显示
    "events": ["…最近 6 条事件…"],
    "now": { "title":"起风了", "artist":"买辣椒也用券", "album":"起风了",
             "duration_ms":325000, "position_ms":86600,
             "duration_text":"5:25", "position_text":"1:26",
             "playing":true, "seekable":true, "badge":"USB" },
    // 收音机字段全部是模块上报的镜像。online/loading/frames/module 描述链路本身。
    "radio": { "band":"fm", "freq":101.7, "reported":true, "freq_display":"101.7",
               "freq_text":"101.7 MHz", "unit":"MHz", "step":0.1,
               "station":"城市音乐台", "rds":"…", "stereo":true, "signal":89,
               "has_signal":true, "rds_valid":true, "playing":true,
               "online":true, "loading":false, "module":"RH-FM100 FW2.1",
               "port":"COM5", "frames":1284,
               "presets":[…], "stations":[…当前波段…] },
    "usb":  { "index":4, "playing":true, "shuffle":false,
              "repeat":"all", "repeat_label":"列表循环", "count":10, "tracks":[…] },
    "ipod": { … },
    "bt":   { "connected":true, "device":"iPhone 15 Pro", "devices":[…], "index":0, … },
    "aux":  { "gain":86, "level":62 },
    "navigation": {                       // 导航状态：路线几何 + 进度 + 指引
      "destination":"城市音乐厅", "category":"文化场馆", "address":"黄浦区 福州路 128 号",
      "zoom":1, "navigating":true, "arrived":false, "progress":0.32,
      "total_m":2360.0, "traveled_m":755.2, "advance_mps":102.2,   // 客户端逐帧插值用
      "speed_kmh":46, "remaining_text":"1.6 公里", "traveled_text":"755 米",
      "total_text":"2.4 公里", "eta_text":"2 分钟", "eta_min":2,
      "next_text":"前方路口右转进入延安高架路", "next_distance_text":"405 米",
      "route":[{"x":0,"y":0}, …],         // 米为单位，x 东 y 南
      "steps":[{"text":"…","distance_text":"0 米","passed":true,"active":false}, …],
      "destinations":[{"name":"城市音乐厅","category":"文化场馆","address":"…",
                       "distance_text":"2.4 公里","eta_text":"3 分钟","active":true}, …]
    }
  }
}
```

非法指令不会断开连接，服务端把它写进 `notice` 回推给客户端（例如收音机点暂停会收到
「收音机为实时广播，无法暂停」）。

**收音机相关指令是转发给模块的**：`set_band` / `tune` / `seek_station` / `select_preset` /
`select_station` 编码成串口下行命令发出，**`set_volume` / `volume_step` 也一样** ——
音量真值在模块的 `STATUS` 里，主机不再自己跳数字。`toggle_mute` / `set_mute` 反过来：
静音仍由主机决定（它管六个音源），只是镜像告知模块。

因此这些指令**不会立刻改变界面上的频率、台名或音量**，要等模块上报。`notice` 里会写明下发结果，
例如「向上步进调谐（已下发 TUNE_STEP #12）」「音量请求 24（已下发 SET_VOLUME #7）」。
只有**问不到人**的时候主机才本机生效，免得控件冻死：没启用串口、模块已判离线、
或命令队列满 / 串口线程退出（后两种仍会把指令补发出去，模块回来时兑现）。

模块静默时主机不会立刻判离线：静默 2s 后每 1s 主动发一次 `QUERY_STATUS`，
连着两次没人应答（约 4s）才转离线，此后每 2s 继续问；模块一答话就恢复在线并重拉电台列表。
所以"只应不答"的模块也能正常工作。详见 [协议文档 §2 心跳与离线判定](docs/radio-serial-protocol.md)。

## 快捷键

| 按键 | 动作 |
| --- | --- |
| `空格` | 播放 / 暂停（导航下为暂停 / 继续导航） |
| `←` `→` | 上一曲 / 下一曲（收音机为搜台，导航为上一 / 下一个目的地） |
| `↑` `↓` | 音量 +1 / −1 |

## 测试

单元测试（协议层：校验和回绕、噪声重同步、跨次 read 的分帧、UTF-8 标签、截断与非法字段拒绝、
命令帧逐字节比对；状态机：上报镜像、越界钳制、非法波段/槽位丢弃、电台列表原子替换、
指令编码与 seq 自增、静默判离线、曲目推进、循环模式、音量与静音联动、蓝牙连接切源、
导航里程推进 / 到达 / 暂停 / 重规划 / 缩放钳制）：

```powershell
cargo test          # 40 passed
```

其中 `interop_decodes_the_python_simulator_stream` 会把 **Python 模拟器真实产出的 997 字节**
喂给 Rust 拆帧器并校验解出的语义 —— 协议有 Rust / Python 两套实现，各测各的全绿不代表两边
理解一致，这条测试专门盯住它们漂移。

端到端协议回归（真实 WebSocket 连接，逐条下发指令并断言回推状态）：

```powershell
# 不依赖模块：收音机闭环项 SKIP
powershell -NoProfile -ExecutionPolicy Bypass -File tools/ws-probe.ps1
# 22 passed：切源 / 切歌 / 定位 / 暂停 / 音量 / 静音 / 收音机链路字段与下发 /
#            蓝牙连接 / AUX 增益 / 收音机拒绝暂停 / 导航切源与里程推进 /
#            选择目的地 / 缩放钳制 / 暂停导航 / 推送频率

# 接上模拟模块跑完整闭环（需先建虚拟串口对，见协议文档第 7 节）
powershell -NoProfile -ExecutionPolicy Bypass -File tools/ws-probe.ps1 -Radio
# 27 passed：在上面 22 项之外，额外覆盖 列表上报 / 预设 P5→AM720 / 步进 +9kHz→729 /
#            搜台→900 / 音量镜像
```

## 说明

- **收音机已经是真实数据源**，不再是模拟数据：台名、RDS、频率、信号强度、电台列表、预设
  全部来自串口模块上报。没有硬件时可以用 `tools/radio-sim.py` 假模块喂数据，
  虚拟串口对的建法见 [协议文档第 7 节](docs/radio-serial-protocol.md)。
- 曲库、蓝牙设备、AUX 电平、导航路线仍是内置的模拟数据，用来演示"服务端实时数据驱动界面"；
  接真实硬件时参照收音机的做法把对应字段换成上报驱动即可，WebSocket 协议和前端不用改。
- 导航是**离线模拟的高德地图**：没有引入高德 JS/Web 服务 SDK，因此不需要 Key、不联网。
  服务端只维护"路线几何 + 已行驶里程"，前端用 Canvas 把路网、路线、车标、终点画出来；
  里程直接由折线几何累加得出，ETA 按 45km/h 平均车速折算，真实车速再乘 8× 演示倍率推进，
  所以一小段路十几秒就能走完。要接真实高德数据，把 `DESTS` 换成 Web 服务 API 的路径规划
  结果、`NavView.route` 传真实经纬度即可，前端画法不变。
- 在 Windows 上本工程用 **Rust stable GNU 工具链 + MinGW-w64 GCC 15.2** 构建
  （`-C linker=gcc`），不依赖 MSVC。
