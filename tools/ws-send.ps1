# Send JSON commands (one per line, from a file) to the running server over WebSocket.
# ASCII-only on purpose: Windows PowerShell 5.1 reads .ps1 as ANSI unless it has a BOM.
# Usage: powershell -NoProfile -File tools/ws-send.ps1 -CommandFile cmds.jsonl

param(
  [Parameter(Mandatory = $true)][string]$CommandFile,
  [string]$Uri = "ws://127.0.0.1:8899/ws"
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

$lines = Get-Content $CommandFile -Encoding UTF8 | Where-Object { $_.Trim().Length -gt 0 }
foreach ($cmd in $lines) {
  $bytes = [System.Text.Encoding]::UTF8.GetBytes($cmd.Trim())
  $seg = [System.ArraySegment[byte]]::new($bytes)
  $null = $ws.SendAsync($seg, [System.Net.WebSockets.WebSocketMessageType]::Text, $true, $ct).GetAwaiter().GetResult()
  Start-Sleep -Milliseconds 300
}

# While we were sending, the server kept pushing frames at 4Hz and they piled up
# in the socket buffer. Reading a fixed count therefore returned the *oldest*
# queued frame -- i.e. the snapshot from connect time, from before every command
# we just sent. Drain for a short window instead and keep the newest frame.
$last = $null
$sw = [System.Diagnostics.Stopwatch]::StartNew()
while ($sw.ElapsedMilliseconds -lt 900) {
  $m = Receive-Msg
  if ($null -eq $m) { break }
  $last = $m
}
$ws.Dispose()

if ($null -eq $last) { Write-Host 'no state frame received'; exit 1 }
$summary = 'rev={0} source={1} title={2} playing={3} radio={4}/{5} station={6} online={7} notice={8}' -f `
  $last.revision, $last.state.source, $last.state.now.title, $last.state.now.playing, `
  $last.state.radio.band, $last.state.radio.freq_display, $last.state.radio.station, `
  $last.state.radio.online, $last.state.notice
Write-Host $summary
