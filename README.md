# 车载娱乐系统 · Car Infotainment Head Unit

用 Rust 写的车机主机服务：浏览器作为车机屏幕，通过 **WebSocket** 下发按键指令，
服务端是唯一状态权威，以 **4Hz** 推送完整状态快照驱动界面实时刷新。

六个音源各自维护独立的播放器 / 调谐器 / 曲库 / 路线：**收音机（FM/AM）· USB · 蓝牙音乐 · iPod · AUX · 导航**。

![收音机](docs/radio.png)
![导航](docs/nav.png)

## 功能

| 音源 | 能力 |
| --- | --- |
| 收音机 | FM/AM 波段切换、0.1MHz/9kHz 步进调谐、搜台（首尾循环）、6 个预设、9 个电台、RDS 文本、立体声标识、信号强度实时抖动 |
| USB | 10 首曲库、点选播放、上一曲/下一曲、进度拖拽定位、随机播放、顺序/列表/单曲循环 |
| 蓝牙音乐 | 设备列表与连接（连接后自动切源）、手机媒体库 5 首、元数据、播放控制 |
| iPod | 12 首曲库（含英文曲目）、点选播放、播放模式 |
| AUX | 输入增益 0–100%、服务端实时生成输入电平（VU 表）、线路信息 |
| 导航 | 高德地图风格的离线地图（Canvas 绘制路网 / 路线 / 车标 / 终点图钉 / 比例尺）、4 个目的地、路线几何即里程、剩余里程与 ETA、下一步指引与途经步骤、1–4 档缩放、暂停/继续、上一/下一目的地 |

通用：音量 0–40、静音（调音量自动解除）、全局音源切换、服务端提示消息、在线客户端数、
服务端运行时长、状态版本号、断线自动重连。

## 架构

```
浏览器 (web/)                          Rust 服务端 (src/main.rs)
┌───────────────────┐   {"command":…}   ┌──────────────────────────┐
│ 点击按键 → 发送指令 │ ────────────────▶ │ apply() 改状态            │
│                   │                   │   ↓                       │
│ 渲染快照 ← 逐帧插值 │ ◀──────────────── │ 每 250ms tick + 广播快照   │
└───────────────────┘   {"type":"state"} └──────────────────────────┘
```

三条关键设计：

1. **服务端权威**：前端不维护播放状态，所有按键都只是"请求"，界面只渲染服务端返回的
   快照。所以多个屏幕（中控 + 后排平板）同时打开时状态天然一致。
2. **推送而非轮询**：`tokio::sync::broadcast` 广播通道，每 250ms 推进播放进度并序列化一次
   快照，所有连接共享同一份 JSON 字符串（`Arc<String>`），无订阅者时直接跳过序列化。
3. **客户端插值**：4Hz 的快照不足以让进度条顺滑，前端记录快照到达时间，用
   `requestAnimationFrame` 在两次快照之间按本地时钟外推进度；用户拖动进度条时暂停插值。

播放进度由服务端推进，曲目结束支持**溢出顺延**（例如 250ms tick 在剩余 100ms 时结束，
多出的 150ms 记到下一曲），避免每首歌损失一点进度。

## 目录

```
car-infotainment/
├── Cargo.toml
├── src/main.rs          服务端：状态机、指令、广播、路由、单元测试
├── web/index.html       车机界面骨架（音源轨、播放区、面板、音量条）
├── web/style.css        深色车机视觉
├── web/app.js           指令翻译、快照渲染、进度插值、断线重连
├── tools/ws-probe.ps1   15 项端到端协议回归（.NET WebSocket 客户端）
├── tools/ws-send.ps1    一次性指令注入（便于调试/截图）
└── docs/*.png           界面截图
```

静态资源用 `include_str!` 编译进二进制，**单文件可执行程序，拷走就能跑**。

## 运行

```powershell
cargo run --release
# 或直接跑已编译的二进制
.\target\release\car-infotainment.exe

# 自定义端口
$env:PORT = 9000; .\target\release\car-infotainment.exe
```

打开 <http://127.0.0.1:8899>。服务监听 `0.0.0.0`，同一局域网内的手机/平板可作副屏，
多端状态实时同步。

调试接口：`GET /api/state` 返回当前快照 JSON，`ws://127.0.0.1:8899/ws` 是数据通道。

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
{"command":"set_volume","value":24}              // 0..=40，>0 时自动取消静音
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
    "volume": 28, "muted": false,
    "notice": "定位到 1:26",          // 服务端回执，界面顶部提示条显示
    "events": ["…最近 6 条事件…"],
    "now": { "title":"起风了", "artist":"买辣椒也用券", "album":"起风了",
             "duration_ms":325000, "position_ms":86600,
             "duration_text":"5:25", "position_text":"1:26",
             "playing":true, "seekable":true, "badge":"USB" },
    "radio": { "band":"fm", "freq":101.7, "freq_display":"101.7", "unit":"MHz",
               "step":0.1, "station":"城市音乐台", "rds":"…", "stereo":true,
               "signal":89, "presets":[…], "stations":[…当前波段…] },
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

## 快捷键

| 按键 | 动作 |
| --- | --- |
| `空格` | 播放 / 暂停（导航下为暂停 / 继续导航） |
| `←` `→` | 上一曲 / 下一曲（收音机为搜台，导航为上一 / 下一个目的地） |
| `↑` `↓` | 音量 +1 / −1 |

## 测试

单元测试（状态机：调谐对齐、波段钳制、搜台循环、曲目推进、循环模式、音量与静音联动、
收音机拒绝暂停、蓝牙连接切源、导航里程推进 / 到达 / 暂停 / 重规划 / 缩放钳制）：

```powershell
cargo test          # 13 passed
```

端到端协议回归（真实 WebSocket 连接，逐条下发指令并断言回推状态）：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File tools/ws-probe.ps1
# 23 passed：切源 / 切歌 / 定位 / 暂停 / 音量 / 静音 / 预设 / 调谐 / 搜台 /
#            蓝牙连接 / AUX 增益 / 收音机拒绝暂停 / 导航切源与里程推进 /
#            选择目的地 / 缩放钳制 / 暂停导航 / 推送频率
```

## 说明

- 曲库、电台、RDS、蓝牙设备、AUX 电平都是内置的模拟数据，用来演示"服务端实时数据驱动
  界面"；接真实硬件时把 `AppState` 里对应的字段换成驱动/DBus/AVRCP 回调即可，
  WebSocket 协议和前端不用改。
- 导航是**离线模拟的高德地图**：没有引入高德 JS/Web 服务 SDK，因此不需要 Key、不联网。
  服务端只维护"路线几何 + 已行驶里程"，前端用 Canvas 把路网、路线、车标、终点画出来；
  里程直接由折线几何累加得出，ETA 按 45km/h 平均车速折算，真实车速再乘 8× 演示倍率推进，
  所以一小段路十几秒就能走完。要接真实高德数据，把 `DESTS` 换成 Web 服务 API 的路径规划
  结果、`NavView.route` 传真实经纬度即可，前端画法不变。
- 在 Windows 上本工程用 **Rust stable GNU 工具链 + MinGW-w64 GCC 15.2** 构建
  （`-C linker=gcc`），不依赖 MSVC。
