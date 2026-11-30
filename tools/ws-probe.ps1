# WebSocket end-to-end probe: connect, send real commands, assert pushed state.
#
# Usage:
#   powershell -File tools/ws-probe.ps1          # no module: structural/offline checks
#   powershell -File tools/ws-probe.ps1 -Radio   # with tools/device-sim.py in the loop
#   powershell -File tools/ws-probe.ps1 -Uri ws://127.0.0.1:9000/ws
#
# Audio state is module-reported now. Without the simulator, commands only verify
# the downstream path and offline placeholders; the full closed loop needs -Radio.

param(
  [string]$Uri = "ws://127.0.0.1:8899/ws",
  [switch]$Radio
)

$ErrorActionPreference = 'Stop'
$ct = [System.Threading.CancellationToken]::None
$ws = [System.Net.WebSockets.ClientWebSocket]::new()
$null = $ws.ConnectAsync([Uri]$Uri, $ct).GetAwaiter().GetResult()

function Receive-Msg {
  $buf = [byte[]]::new(65536)
  $seg = [System.ArraySegment[byte]]::new($buf)
  $sb = [System.Text.StringBuilder]::new()
  do {
    $res = $ws.ReceiveAsync($seg, $ct).GetAwaiter().GetResult()
    if ($res.MessageType -eq [System.Net.WebSockets.WebSocketMessageType]::Close) { return $null }
    [void]$sb.Append([System.Text.Encoding]::UTF8.GetString($buf, 0, $res.Count))
  } while (-not $res.EndOfMessage)
  return ($sb.ToString() | ConvertFrom-Json)
}

function Send-Cmd([hashtable]$cmd) {
  $json = $cmd | ConvertTo-Json -Compress
  $bytes = [System.Text.Encoding]::UTF8.GetBytes($json)
  $seg = [System.ArraySegment[byte]]::new($bytes)
  $null = $ws.SendAsync($seg, [System.Net.WebSockets.WebSocketMessageType]::Text, $true, $ct).GetAwaiter().GetResult()
}

# Wait for a snapshot satisfying the predicate (server pushes at 4Hz).
function Wait-State([scriptblock]$pred) {
  for ($i = 0; $i -lt 40; $i++) {
    $m = Receive-Msg
    if ($null -eq $m) { return $null }
    if ($m.type -eq 'state' -and (& $pred $m)) { return $m }
  }
  return $null
}

$script:pass = 0
$script:fail = 0
function Check([string]$name, [bool]$ok, [string]$detail = '') {
  if ($ok) { $script:pass++; Write-Host ("  [PASS] {0} {1}" -f $name, $detail) }
  else { $script:fail++; Write-Host ("  [FAIL] {0} {1}" -f $name, $detail) -ForegroundColor Red }
}

Write-Host "连接 $Uri ..."
$first = Receive-Msg
Check '初始快照' ($first.type -eq 'state') "source=$($first.state.source) online=$($first.state.device.online)"

# 快照结构：新增 device / reported / list_gen 字段
$deviceProps = $first.state.device.PSObject.Properties.Name
Check '快照含 device 链路字段' (
  $deviceProps -contains 'online' -and $deviceProps -contains 'port_open' -and
  $deviceProps -contains 'present' -and $deviceProps -contains 'source_reported' -and
  $deviceProps -contains 'volume_reported'
) "online=$($first.state.device.online) present=$($first.state.device.present)"
Check '快照含列表版本号' (
  $null -ne $first.state.usb.list_gen -and $null -ne $first.state.bt.devices_gen -and
  $null -ne $first.state.radio.stations_gen
) "usbGen=$($first.state.usb.list_gen) btGen=$($first.state.bt.devices_gen)"

# 无模块也能验证的路径：指令进入下发/拒下逻辑，不假装改状态
Send-Cmd @{ command = 'select_source'; source = 'usb' }
$s = Wait-State { param($m) $m.state.notice -like '*切换到 USB*' }
Check '切源进入下发路径' ($null -ne $s) "notice=$($s.state.notice) source=$($s.state.source)"

Send-Cmd @{ command = 'ping' }
$s = Wait-State { param($m) $m.state.notice -eq 'pong' }
Check 'ping 回执' ($null -ne $s) "notice=$($s.state.notice)"

Send-Cmd @{ command = 'select_source'; source = 'radio' }
$null = Wait-State { param($m) $m.state.source -eq 'radio' }
Send-Cmd @{ command = 'play_pause' }
$s = Wait-State { param($m) $m.state.notice -like '*无法暂停*' }
Check '收音机拒绝暂停' ($null -ne $s) "notice=$($s.state.notice)"

Send-Cmd @{ command = 'not_a_real_command' }
$s = Wait-State { param($m) $m.state.notice -like '*无法识别的指令*' }
Check '非法指令回推提示' ($null -ne $s) "notice=$($s.state.notice)"

if ($Radio) {
  # 等模块首屏：在线 + 电台 + USB 曲库 + 蓝牙设备
  $s = Wait-State {
    param($m) $m.state.device.online -and $m.state.radio.stations.Count -gt 0 -and
             $m.state.usb.tracks.Count -gt 0 -and $m.state.bt.devices.Count -gt 0
  }
  Check '模块上报首屏' ($null -ne $s) ("stations={0} usb={1} ipod={2} btTracks={3} btDevices={4} proto={5}" -f
    $s.state.radio.stations.Count, $s.state.usb.tracks.Count, $s.state.ipod.tracks.Count,
    $s.state.bt.tracks.Count, $s.state.bt.devices.Count, $s.state.device.proto)

  # USB 闭环
  Send-Cmd @{ command = 'select_source'; source = 'usb' }
  $s = Wait-State { param($m) $m.state.source -eq 'usb' -and $m.state.usb.reported }
  Check '切到 USB 并由模块上报' ($null -ne $s) "playing=$($s.state.usb.playing) now=$($s.state.now.title)"

  $from = $s.state.usb.index
  $expected = ($from + 1) % [Math]::Max(1, $s.state.usb.count)
  Send-Cmd @{ command = 'next' }
  $s = Wait-State { param($m) $m.state.usb.index -eq $expected }
  Check 'USB 下一曲' ($null -ne $s) "index $from -> $($s.state.usb.index)"

  Send-Cmd @{ command = 'seek'; position_ms = 60000 }
  $s = Wait-State { param($m) $m.state.now.position_ms -ge 59000 }
  Check 'USB 进度定位 60s' ($null -ne $s -and $s.state.now.position_ms -lt 62000) "position=$($s.state.now.position_ms)ms"

  Send-Cmd @{ command = 'select_track'; index = 3 }
  $s = Wait-State { param($m) $m.state.usb.index -eq 3 }
  Check 'USB 点选第 4 首' ($null -ne $s) "title=$($s.state.now.title)"

  Send-Cmd @{ command = 'toggle_shuffle' }
  $s = Wait-State { param($m) $m.state.usb.shuffle }
  Check 'USB 随机播放开启' ($null -ne $s) "shuffle=$($s.state.usb.shuffle)"

  Send-Cmd @{ command = 'cycle_repeat' }
  $s = Wait-State { param($m) $m.state.usb.repeat -ne 'all' }
  Check 'USB 循环模式切换' ($null -ne $s) "repeat=$($s.state.usb.repeat)"

  # 收音机闭环
  Send-Cmd @{ command = 'select_source'; source = 'radio' }
  $null = Wait-State { param($m) $m.state.source -eq 'radio' }
  Send-Cmd @{ command = 'select_preset'; slot = 5 }
  $s = Wait-State { param($m) $m.state.radio.band -eq 'am' -and $m.state.radio.freq -eq 720 }
  Check '预设 P5 -> AM 720' ($null -ne $s) "freq=$($s.state.radio.freq_text) station=$($s.state.radio.station)"

  Send-Cmd @{ command = 'tune'; direction = 'up' }
  $s = Wait-State { param($m) $m.state.radio.freq -eq 729 }
  Check 'AM 步进 +9kHz' ($null -ne $s) "freq=$($s.state.radio.freq_text) has_signal=$($s.state.radio.has_signal)"

  Send-Cmd @{ command = 'seek_station'; direction = 'up' }
  $s = Wait-State { param($m) $m.state.radio.freq -eq 900 }
  Check 'AM 搜台 -> 900kHz' ($null -ne $s) "station=$($s.state.radio.station)"

  # 音量 / 静音以模块上报为准
  Send-Cmd @{ command = 'set_volume'; value = 18 }
  $s = Wait-State { param($m) $m.state.volume -eq 18 }
  Check '音量随模块上报生效' ($null -ne $s) "volume=$($s.state.volume) muted=$($s.state.muted)"

  Send-Cmd @{ command = 'toggle_mute' }
  $s = Wait-State { param($m) $m.state.muted }
  Check '静音' ($null -ne $s) "muted=$($s.state.muted)"

  Send-Cmd @{ command = 'volume_step'; delta = -1 }
  $s = Wait-State { param($m) -not $m.state.muted }
  Check '调音量自动解除静音' ($null -ne $s) "volume=$($s.state.volume) muted=$($s.state.muted)"

  # 蓝牙：稳定 device_id 2 -> HUAWEI P60，并自动切源
  Send-Cmd @{ command = 'connect_device'; device_id = 2 }
  $s = Wait-State { param($m) $m.state.source -eq 'bluetooth' -and $m.state.bt.device_id -eq 2 }
  Check '蓝牙连接并切源' ($null -ne $s) "device=$($s.state.bt.device) now=$($s.state.now.title)"

  # AUX
  Send-Cmd @{ command = 'select_source'; source = 'aux' }
  $s = Wait-State { param($m) $m.state.source -eq 'aux' }
  Send-Cmd @{ command = 'set_aux_gain'; value = 80 }
  $s = Wait-State { param($m) $m.state.source -eq 'aux' -and $m.state.aux.gain -eq 80 }
  Check 'AUX 增益=80' ($null -ne $s) "gain=$($s.state.aux.gain) level=$($s.state.aux.level) present=$($s.state.aux.present)"

  # 导航：主机本地，但音源由模块确认
  Send-Cmd @{ command = 'select_destination'; index = 2 }
  $s = Wait-State { param($m) $m.state.source -eq 'navigation' -and $m.state.navigation.destination -eq '滨江花园 · 家' }
  Check '选择目的地并切到导航' ($null -ne $s) "address=$($s.state.navigation.address) total=$($s.state.navigation.total_text)"
  $p0 = $s.state.navigation.progress
  $s = Wait-State { param($m) $m.state.navigation.progress -gt $p0 }
  Check '导航里程自动推进' ($null -ne $s) ("progress {0} -> {1}" -f [math]::Round($p0, 4), [math]::Round($s.state.navigation.progress, 4))

  Send-Cmd @{ command = 'nav_zoom'; delta = 5 }
  $s = Wait-State { param($m) $m.state.navigation.zoom -eq 4 }
  Check '缩放钳制到 4x' ($null -ne $s) "zoom=$($s.state.navigation.zoom)"
  Send-Cmd @{ command = 'nav_zoom'; delta = -9 }
  $s = Wait-State { param($m) $m.state.navigation.zoom -eq 1 }
  Check '缩放钳制到 1x' ($null -ne $s) "zoom=$($s.state.navigation.zoom)"

  Send-Cmd @{ command = 'play_pause' }
  $s = Wait-State { param($m) -not $m.state.navigation.navigating }
  Check '暂停导航' ($null -ne $s) "notice=$($s.state.notice)"
} else {
  Write-Host '  [SKIP] 音频闭环：先起 tools/device-sim.py 并加 -Radio'
}

# 推送频率（1 秒内应收到约 4 帧）
$count = 0
$sw = [System.Diagnostics.Stopwatch]::StartNew()
while ($sw.ElapsedMilliseconds -lt 1000) { $null = Receive-Msg; $count++ }
Check '推送频率约 4Hz' ($count -ge 3 -and $count -le 6) "1s 内收到 $count 帧"

$ws.Dispose()
Write-Host ""
Write-Host "结果：$script:pass 通过 / $script:fail 失败"
if ($script:fail -gt 0) { exit 1 }