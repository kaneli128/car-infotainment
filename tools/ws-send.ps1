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

$null = Receive-Msg
$last = Receive-Msg
$ws.Dispose()

$summary = 'source={0} title={1} index={2} playing={3} notice={4}' -f $last.state.source, $last.state.now.title, $last.state.now.position_ms, $last.state.now.playing, $last.state.notice
Write-Host $summary
