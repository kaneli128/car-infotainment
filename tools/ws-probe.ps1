# WebSocket 端到端探针：连接服务端，发送真实指令，校验回推状态。
# 用法：pwsh -File tools/ws-probe.ps1 [-Uri ws://127.0.0.1:8899/ws]

param([string]$Uri = "ws://127.0.0.1:8899/ws")

$ErrorActionPreference = 'Stop'
$ct = [System.Threading.CancellationToken]::None
$ws = [System.Net.WebSockets.ClientWebSocket]::new()
$ws.ConnectAsync([Uri]$Uri, $ct).GetAwaiter().GetResult()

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
  $ws.SendAsync($seg, [System.Net.WebSockets.WebSocketMessageType]::Text, $true, $ct).GetAwaiter().GetResult()
}

# 读到满足条件的快照为止（服务端 4Hz 推送，最多等 25 帧）
function Wait-State([scriptblock]$pred) {
  for ($i = 0; $i -lt 25; $i++) {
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
Check '初始快照' ($first.type -eq 'state') "source=$($first.state.source) stations=$($first.state.radio.stations.Count) usbTracks=$($first.state.usb.tracks.Count)"

# 1) 切换音源
Send-Cmd @{ command = 'select_source'; source = 'usb' }
$s = Wait-State { param($m) $m.state.source -eq 'usb' }
Check '切换到 USB' ($null -ne $s -and $s.state.usb.playing) "now=$($s.state.now.title) playing=$($s.state.now.playing)"

# 2) 下一曲（相对当前索引断言，避免依赖服务端初始状态）
$before = Wait-State { param($m) $m.state.source -eq 'usb' }
$from = $before.state.usb.index
$expected = ($from + 1) % $before.state.usb.count
Send-Cmd @{ command = 'next' }
$s = Wait-State { param($m) $m.state.usb.index -eq $expected }
Check '下一曲' ($null -ne $s) "index $from -> $($s.state.usb.index) title=$($s.state.now.title)"

# 3) 进度定位
Send-Cmd @{ command = 'seek'; position_ms = 60000 }
$s = Wait-State { param($m) $m.state.now.position_ms -ge 59000 }
Check '进度定位 60s' ($null -ne $s -and $s.state.now.position_ms -lt 62000) "position=$($s.state.now.position_ms)ms text=$($s.state.now.position_text)"

# 4) 暂停
Send-Cmd @{ command = 'play_pause' }
$s = Wait-State { param($m) -not $m.state.now.playing }
Check '暂停播放' ($null -ne $s) "playing=$($s.state.now.playing) notice=$($s.state.notice)"

# 5) 音量
Send-Cmd @{ command = 'set_volume'; value = 30 }
$s = Wait-State { param($m) $m.state.volume -eq 30 }
Check '设置音量=30' ($null -ne $s) "volume=$($s.state.volume)"

# 6) 静音 + 音量步进解除静音
Send-Cmd @{ command = 'toggle_mute' }
$s = Wait-State { param($m) $m.state.muted }
Check '静音' ($null -ne $s) "muted=$($s.state.muted)"
Send-Cmd @{ command = 'volume_step'; delta = -1 }
$s = Wait-State { param($m) -not $m.state.muted }
Check '音量步进自动解除静音' ($null -ne $s) "volume=$($s.state.volume) muted=$($s.state.muted)"

# 7) 收音机预设（AM 台）
Send-Cmd @{ command = 'select_preset'; slot = 5 }
$s = Wait-State { param($m) $m.state.radio.band -eq 'am' -and $m.state.radio.freq -eq 720 }
Check '预设 P5 → AM 720' ($null -ne $s) "freq=$($s.state.radio.freq_text) station=$($s.state.radio.station) stereo=$($s.state.radio.stereo)"

# 8) 调谐步进（AM 步长 9kHz）
Send-Cmd @{ command = 'tune'; direction = 'up' }
$s = Wait-State { param($m) $m.state.radio.freq -eq 729 }
Check 'AM 步进 +9kHz' ($null -ne $s) "freq=$($s.state.radio.freq_text)"

# 9) 搜台应跳过非法频点落到已知电台
Send-Cmd @{ command = 'seek_station'; direction = 'up' }
$s = Wait-State { param($m) $m.state.radio.freq -eq 900 }
Check 'AM 搜台 → 900kHz' ($null -ne $s) "station=$($s.state.radio.station) signal=$($s.state.radio.signal)"

# 10) 蓝牙连接（index=1 → HUAWEI P60），应自动切到蓝牙音源
Send-Cmd @{ command = 'connect_device'; index = 1 }
$s = Wait-State { param($m) $m.state.source -eq 'bluetooth' -and $m.state.bt.device -eq 'HUAWEI P60' }
Check '蓝牙连接并切源' ($null -ne $s) "device=$($s.state.bt.device) now=$($s.state.now.title)"

# 11) AUX 增益
Send-Cmd @{ command = 'select_source'; source = 'aux' }
Send-Cmd @{ command = 'set_aux_gain'; value = 80 }
$s = Wait-State { param($m) $m.state.source -eq 'aux' -and $m.state.aux.gain -eq 80 }
Check 'AUX 增益=80' ($null -ne $s) "title=$($s.state.now.title) gain=$($s.state.aux.gain)"

# 12) 收音机拒绝暂停
Send-Cmd @{ command = 'select_source'; source = 'radio' }
$null = Wait-State { param($m) $m.state.source -eq 'radio' }
Send-Cmd @{ command = 'play_pause' }
$s = Wait-State { param($m) $m.state.notice -like '*无法暂停*' }
Check '收音机拒绝暂停' ($null -ne $s) "notice=$($s.state.notice)"

# 13) 导航：切源后里程应自动推进
Send-Cmd @{ command = 'select_source'; source = 'navigation' }
$s = Wait-State { param($m) $m.state.source -eq 'navigation' }
Check '切换到导航' ($null -ne $s) "dest=$($s.state.navigation.destination) steps=$($s.state.navigation.steps.Count) routePts=$($s.state.navigation.route.Count)"
$p0 = $s.state.navigation.progress
$s = Wait-State { param($m) $m.state.navigation.progress -gt $p0 }
Check '导航里程自动推进' ($null -ne $s) ("progress {0} -> {1} remaining={2}" -f [math]::Round($p0, 4), [math]::Round($s.state.navigation.progress, 4), $s.state.navigation.remaining_text)

# 14) 选择目的地：自动切源、里程归零、指引与路段数一致
Send-Cmd @{ command = 'select_destination'; index = 2 }
$s = Wait-State { param($m) $m.state.navigation.destination -eq '滨江花园 · 家' }
Check '选择目的地并重规划' ($null -ne $s) "address=$($s.state.navigation.address) total=$($s.state.navigation.total_text) eta=$($s.state.navigation.eta_text)"
Check '里程从头开始' ($null -ne $s -and $s.state.navigation.traveled_m -lt 200) "traveled=$($s.state.navigation.traveled_m)m"
Check '指引条数 = 路段数' ($null -ne $s -and $s.state.navigation.steps.Count -eq $s.state.navigation.route.Count - 1) "steps=$($s.state.navigation.steps.Count) pts=$($s.state.navigation.route.Count)"

# 15) 地图缩放档位钳制 1..=4
Send-Cmd @{ command = 'nav_zoom'; delta = 5 }
$s = Wait-State { param($m) $m.state.navigation.zoom -eq 4 }
Check '缩放钳制到 4x' ($null -ne $s) "zoom=$($s.state.navigation.zoom)"
Send-Cmd @{ command = 'nav_zoom'; delta = -9 }
$s = Wait-State { param($m) $m.state.navigation.zoom -eq 1 }
Check '缩放钳制到 1x' ($null -ne $s) "zoom=$($s.state.navigation.zoom)"

# 16) 暂停导航：进度应停住
Send-Cmd @{ command = 'play_pause' }
$s = Wait-State { param($m) -not $m.state.navigation.navigating }
Check '暂停导航' ($null -ne $s) "notice=$($s.state.notice)"

# 17) 推送频率（1 秒内应收到约 4 帧）
$count = 0
$sw = [System.Diagnostics.Stopwatch]::StartNew()
while ($sw.ElapsedMilliseconds -lt 1000) { $null = Receive-Msg; $count++ }
Check '推送频率约 4Hz' ($count -ge 3 -and $count -le 6) "1s 内收到 $count 帧"

$ws.Dispose()
Write-Host ""
Write-Host "结果：$script:pass 通过 / $script:fail 失败"
if ($script:fail -gt 0) { exit 1 }


