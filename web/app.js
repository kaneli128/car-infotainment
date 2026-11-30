'use strict';

/* 客户端只做两件事：
   1. 把用户按键翻译成 {"command": ...} 指令发给服务端；
   2. 渲染服务端 4Hz 推送的状态快照（进度条在两次快照之间做本地插值，保证顺滑）。 */

const ICONS = {
  radio: `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round">
    <rect x="2.5" y="8.5" width="19" height="12" rx="2.5"/><path d="M7 5.5l10-3"/>
    <circle cx="8" cy="14.5" r="2.2"/><path d="M14 12.5h4M14 16.5h4"/></svg>`,
  usb: `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round">
    <path d="M12 21V4"/><path d="M12 7l3.5-2.5L19 7"/><circle cx="12" cy="20.2" r="1.2" fill="currentColor" stroke="none"/>
    <path d="M12 13.5l-4.5-3"/><rect x="5" y="8.4" width="3.4" height="3.4" rx="0.8"/><path d="M12 16l4-2.6"/></svg>`,
  bluetooth: `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round">
    <path d="M8 6.5l9 9-4.5 3.6V4.9L17 8.5l-9 9"/></svg>`,
  ipod: `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round">
    <rect x="6.5" y="2.5" width="11" height="19" rx="3"/><circle cx="12" cy="15" r="3.4"/><path d="M9 6.5h6"/></svg>`,
  aux: `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round">
    <circle cx="12" cy="12" r="8.2"/><circle cx="12" cy="12" r="3.2"/><path d="M12 3.8v2.4M12 17.8v2.4"/></svg>`,
  navigation: `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round">
    <path d="M12 21.2s6.2-5.5 6.2-10.2A6.2 6.2 0 0 0 5.8 11c0 4.7 6.2 10.2 6.2 10.2z"/>
    <circle cx="12" cy="10.6" r="2.2"/></svg>`,
};

const PLAY_PATH = '<path d="M8 5v14l11-7z"/>';
const PAUSE_PATH = '<path d="M7 5h3.6v14H7zM13.4 5H17v14h-3.6z"/>';
const PREV_S = `<svg viewBox="0 0 24 24" fill="currentColor"><path d="M7 5h2v14H7zM19 5v14L9.5 12z"/></svg>`;
const NEXT_S = `<svg viewBox="0 0 24 24" fill="currentColor"><path d="M15 5h2v14h-2zM5 5v14l9.5-7z"/></svg>`;

const $ = (id) => document.getElementById(id);

const S = {
  latest: null,
  at: 0,
  ws: null,
  retry: 0,
  panelKey: '',
  dragSeek: false,
  dragVol: false,
  lastNotice: '',
  volSentAt: 0,
};

const PRESENT_BITS = { radio: 1, usb: 2, bluetooth: 4, ipod: 8, aux: 16, navigation: 32 };
const hasSource = (st, key) => ((st.device?.present || 0) & (PRESENT_BITS[key] || 0)) !== 0;

function volumeReady() {
  const device = S.latest?.state?.device;
  return !!(device?.online && device?.volume_reported);
}

const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function fmt(ms) {
  const total = Math.max(0, Math.floor(ms / 1000));
  return `${Math.floor(total / 60)}:${String(total % 60).padStart(2, '0')}`;
}

function fmtUptime(ms) {
  const total = Math.max(0, Math.floor(ms / 1000));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  return h > 0
    ? `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
    : `${m}:${String(s).padStart(2, '0')}`;
}

/* ------------------------------------------------------------------ 连接 */

function setConn(state, text) {
  const el = $('conn');
  el.className = `conn ${state}`;
  el.querySelector('em').textContent = text;
}

function connect() {
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  const ws = new WebSocket(`${proto}://${location.host}/ws`);
  S.ws = ws;
  setConn('', '连接中');

  ws.onopen = () => {
    S.retry = 0;
    setConn('online', '实时连接');
  };

  ws.onmessage = (event) => {
    let msg;
    try { msg = JSON.parse(event.data); } catch { return; }
    if (msg.type === 'state') {
      S.latest = msg;
      S.at = performance.now();
      render(msg);
    }
  };

  ws.onclose = () => {
    S.ws = null;
    setConn('offline', '重新连接…');
    const delay = Math.min(4000, 300 * 2 ** S.retry++);
    setTimeout(connect, delay);
  };

  ws.onerror = () => ws.close();
}

function send(command) {
  if (S.ws && S.ws.readyState === WebSocket.OPEN) {
    S.ws.send(JSON.stringify(command));
  }
}

/* ---------------------------------------------------------------- 渲染 */

function currentPlayer(st) {
  if (st.source === 'usb') return st.usb;
  if (st.source === 'ipod') return st.ipod;
  if (st.source === 'bluetooth') return st.bt;
  return null;
}

function render(msg) {
  const st = msg.state;
  const device = st.device || {};
  const online = !!device.online;
  const sourceReported = !!device.source_reported;
  const ready = volumeReady();

  $('clients').textContent = `在线 ${msg.clients}`;

  // 音源轨：模块还没上报 source 时不高亮任何一项
  document.querySelectorAll('.src').forEach((btn) => {
    btn.classList.toggle('active', sourceReported && btn.dataset.source === st.source);
  });

  // 正在播放
  const now = st.now;
  $('badge').textContent = now.badge;
  $('title').textContent = now.title;
  $('artist').textContent = now.artist || '\u00a0';
  $('album').textContent = now.album || '\u00a0';
  $('artGlyph').innerHTML = ICONS[st.source] || ICONS.usb;
  $('artBadge').textContent = `${st.source_label}`;

  // 播放键：导航是本地应用，模块离线也能用；其余音源离线时禁用。
  const isNav = st.source === 'navigation';
  const nav = st.navigation;
  const player = currentPlayer(st);
  const mediaReady = online || isNav;
  // 导航源整块舞台交给地图：封面、曲目信息、进度条、transport 一并收起
  $('stage').classList.toggle('nav-mode', isNav);
  $('playIcon').innerHTML = now.playing ? PAUSE_PATH : PLAY_PATH;
  $('playBtn').classList.toggle('dim', !now.seekable && !isNav);
  $('playBtn').disabled = !mediaReady;
  $('playBtn').title = !online && !isNav
    ? '音频模块未连接'
    : isNav
      ? (nav.arrived ? '重新开始导航' : nav.navigating ? '暂停导航' : '继续导航')
      : now.seekable ? '播放 / 暂停' : `${st.source_label} 不支持暂停`;
  const noTrack = st.source === 'aux';
  $('prevBtn').classList.toggle('dim', noTrack);
  $('nextBtn').classList.toggle('dim', noTrack);
  $('prevBtn').disabled = !mediaReady;
  $('nextBtn').disabled = !mediaReady;
  $('prevBtn').title = isNav ? '上一个目的地' : '上一曲';
  $('nextBtn').title = isNav ? '下一个目的地' : '下一曲';

  // 服务端遥测
  $('tUptime').textContent = fmtUptime(msg.uptime_ms);
  $('tClients').textContent = String(msg.clients);
  $('tRev').textContent = `#${msg.revision}`;

  // 随机 / 循环
  $('shuffleBtn').classList.toggle('on', !!player?.shuffle);
  $('shuffleBtn').disabled = !player || !online;
  const repeat = player?.repeat ?? 'off';
  const repeatBtn = $('repeatBtn');
  repeatBtn.dataset.repeat = repeat;
  repeatBtn.classList.toggle('on', repeat !== 'off');
  repeatBtn.disabled = !player || !online;
  repeatBtn.title = player ? `播放模式：${player.repeat_label}` : '当前音源不支持';

  // 音量：模块没上报前没有合法数字，显示未连接并禁用
  if (!S.dragVol) $('volume').value = String(st.volume);
  $('volVal').textContent = ready ? (st.muted ? '静音' : String(st.volume)) : '未连接';
  $('muteBtn').classList.toggle('on', !!st.muted);
  $('muteBtn').disabled = !ready;
  $('volume').disabled = !ready;
  document.querySelectorAll('[data-action="volume_step"]').forEach((btn) => {
    btn.disabled = !ready;
  });

  // 服务端提示
  if (st.notice !== S.lastNotice) {
    S.lastNotice = st.notice;
    const notice = $('notice');
    notice.textContent = st.notice;
    notice.classList.remove('show');
    void notice.offsetWidth;
    notice.classList.add('show');
  }

  renderPanel(st);
}

/* ----------------------------------------------------------- 右侧面板 */

function panelKey(st) {
  const d = st.device || {};
  const playerKey = (p) =>
    [p.index, p.playing, p.shuffle, p.repeat, p.reported, p.loading, p.list_gen, p.count].join(':');
  return [
    st.source, d.online, d.source_reported, d.present,
    st.radio.band, st.radio.freq, st.radio.online, st.radio.loading,
    // 列表内容会变但条数可能不变，用模块侧递增的 gen 当指纹；
    // 不要把 position_ms / aux.level / signal 放进来，否则 4Hz 重建面板。
    st.radio.stations_gen, st.radio.presets_gen,
    playerKey(st.usb), playerKey(st.ipod),
    st.bt.connected, st.bt.device_id, st.bt.state_reported,
    st.bt.devices_reported, st.bt.devices_gen, st.bt.devices_loading,
    playerKey(st.bt),
    // aux.level 和 aux.gain 由 renderPanel 逐帧补丁，不能进 key，
    // 否则拖动增益滑杆时面板会被重建、焦点丢失。
    st.aux.reported, st.aux.present,
    // 目的地变了要整块重建面板：各目的地的指引条数和文案都不同，逐条打补丁容易漏。
    // 地图已经移到中央舞台，重建右侧面板不会再冲掉 canvas 位图。
    st.navigation.destination,
  ].join('|');
}

function renderPanel(st) {
  const key = panelKey(st);
  if (key !== S.panelKey) {
    S.panelKey = key;
    const scroller = $('panel').querySelector('.list');
    const scrollTop = scroller ? scroller.scrollTop : 0;
    $('panel').innerHTML = panelHtml(st);
    const next = $('panel').querySelector('.list');
    if (next) next.scrollTop = scrollTop;
  }

  const signal = $('panel').querySelector('[data-signal]');
  if (signal) signal.style.width = `${st.radio.signal}%`;

  const meter = $('panel').querySelector('[data-meter]');
  if (meter) {
    const total = meter.children.length;
    const lit = Math.round((st.aux.level / 100) * total);
    for (let i = 0; i < total; i += 1) meter.children[i].classList.toggle('on', i < lit);
    const level = $('auxLevel');
    if (level) level.textContent = `${st.aux.level}%`;
  }

  const gain = $('panel').querySelector('#auxGain');
  if (gain && document.activeElement !== gain) {
    gain.value = String(st.aux.gain);
    const label = $('auxGainVal');
    if (label) label.textContent = `${st.aux.gain}%`;
  }

  if (st.source === 'navigation') updateNav(st);
}

function panelHtml(st) {
  switch (st.source) {
    case 'radio': return radioPanel(st);
    case 'usb': return mediaPanel(st, 'USB 媒体库', st.usb);
    case 'ipod': return mediaPanel(st, 'iPod 曲库', st.ipod);
    case 'bluetooth': return btPanel(st);
    case 'aux': return auxPanel(st);
    case 'navigation': return navPanel(st);
    default: return '';
  }
}

function radioPanel(st) {
  const r = st.radio;
  const step = r.band === 'fm' ? '0.1' : '9';

  // 列表由模块经串口上报，没上报之前是空的 —— 要明说原因，
  // 留一片空白会让人以为是程序坏了，而不是模块没接上。
  const presets = r.presets.length
    ? r.presets.map((p) => `
    <button class="preset ${p.active ? 'active' : ''}" data-action="select_preset" data-slot="${p.slot}">
      <small>P${p.slot}</small><b>${esc(p.label)}</b><em>${esc(p.freq_text)}</em>
    </button>`).join('')
    : '<div class="slot-empty">预设未上报</div>';

  const stations = r.stations.length
    ? r.stations.map((s) => `
    <button class="row ${s.active ? 'active' : ''}" data-action="select_station" data-band="${s.band}" data-freq="${s.freq}">
      <span class="idx">${s.band.toUpperCase()}</span>
      <span class="tt"><b>${esc(s.name)}</b><small>${esc(s.freq_text)}</small></span>
      ${s.active ? '<span class="eq"><i></i><i></i><i></i></span>' : '<span class="dur">—</span>'}
    </button>`).join('')
    : `<div class="empty">${r.online
        ? (r.loading ? '正在接收模块电台列表…' : '模块尚未上报电台列表<br />可点搜台让模块重新扫描')
        : '音频模块未连接<br />串口数据不可用'}</div>`;

  const link = `<span class="chip ${r.online ? 'on' : ''}" title="${esc(r.port || '未启用串口')}${r.module ? ' · ' + esc(r.module) : ''}">${
    r.online ? '模块在线' : '模块未连接'}</span>`;

  return `
    <div class="panel-head">
      <h2>收音机 ${link}</h2>
      <div class="seg">
        <button data-action="set_band" data-band="fm" class="${r.band === 'fm' ? 'active' : ''}">FM</button>
        <button data-action="set_band" data-band="am" class="${r.band === 'am' ? 'active' : ''}">AM</button>
      </div>
    </div>

    <div class="freqbox">
      <div class="freq"><b>${esc(r.freq_display)}</b><small>${esc(r.unit)}</small></div>
      <div class="fmeta">
        <span class="dot ${r.stereo ? 'on' : ''}">${r.reported ? (r.stereo ? '立体声' : '单声道') : '未上报'}</span>
        <span class="sigbar"><i style="width:${r.signal}%" data-signal></i></span>
      </div>
    </div>

    <div class="tuner">
      <button class="tbtn" data-action="seek_station" data-direction="down" title="向下搜台">${PREV_S}</button>
      <button class="tbtn" data-action="tune" data-direction="down" title="减少频率">−${step}</button>
      <button class="tbtn" data-action="tune" data-direction="up" title="增加频率">+${step}</button>
      <button class="tbtn" data-action="seek_station" data-direction="up" title="向上搜台">${NEXT_S}</button>
    </div>

    <div class="presets">${presets}</div>
    <h3>电台列表</h3>
    <div class="list">${stations}</div>`;
}

function mediaPanel(st, title, player) {
  const online = !!st.device?.online;
  const present = hasSource(st, st.source);
  const chip = !online ? '未连接' : !present ? '未接入' : `${player.count} 首`;
  const head = `<div class="panel-head"><h2>${esc(title)}</h2><span class="chip">${chip}</span></div>`;

  if (!online) return `${head}<div class="empty">音频模块未连接<br />串口数据不可用</div>`;
  if (!present) {
    return `${head}<div class="empty">${st.source === 'usb' ? 'U 盘未插入' : 'iPod 未接入'}<br />接入后由模块上报曲库</div>`;
  }
  if (player.loading) return `${head}<div class="empty">正在同步曲库…<br />模块正在传输曲目列表</div>`;
  if (!player.tracks.length) {
    return `${head}<div class="empty">${player.reported ? '曲库为空' : '等待模块上报播放状态'}<br />${
      player.reported ? '模块已上报但没有曲目' : '音频模块在线'}</div>`;
  }

  const rows = player.tracks.map((t, i) => `
    <button class="row ${i === player.index ? 'active' : ''}" data-action="select_track" data-index="${i}">
      <span class="idx">${String(i + 1).padStart(2, '0')}</span>
      <span class="tt"><b>${esc(t.title)}</b><small>${esc(t.artist)} · ${esc(t.album)}</small></span>
      ${i === player.index && player.playing
        ? '<span class="eq"><i></i><i></i><i></i></span>'
        : `<span class="dur">${esc(t.duration_text)}</span>`}
    </button>`).join('');

  return `${head}
    <div class="flags">
      <span class="flag ${player.shuffle ? 'on' : ''}">${player.shuffle ? '随机播放' : '顺序播放'}</span>
      <span class="flag ${player.repeat !== 'off' ? 'on' : ''}">${esc(player.repeat_label)}</span>
    </div>
    <div class="list">${rows}</div>`;
}

function btPanel(st) {
  const bt = st.bt;
  const online = !!st.device?.online;
  const chip = !online
    ? '未连接'
    : !bt.state_reported
      ? '等待上报'
      : bt.connected ? '已连接' : '未连接';
  const head = `<div class="panel-head"><h2>蓝牙音乐</h2><span class="chip">${chip}</span></div>`;
  if (!online) return `${head}<div class="empty">音频模块未连接<br />串口数据不可用</div>`;

  let devices;
  if (bt.devices_loading) devices = '<div class="empty">正在同步设备列表…</div>';
  else if (!bt.devices_reported) devices = '<div class="empty">等待模块上报设备列表</div>';
  else if (!bt.devices.length) devices = '<div class="empty">没有可用蓝牙设备</div>';
  else {
    devices = bt.devices.map((d) => `
    <button class="row ${d.connected ? 'active' : ''}" data-action="connect_device" data-id="${d.id}">
      <span class="idx">${d.kind === 'speaker' ? 'SPK' : 'PHN'}</span>
      <span class="tt"><b>${esc(d.name)}</b><small>${d.connected ? '已连接' : '点击连接'}</small></span>
      <span class="dot ${d.connected ? 'on' : ''}" style="color:${d.connected ? 'var(--accent)' : 'var(--text-faint)'}">${d.connected ? '●' : '○'}</span>
    </button>`).join('');
  }

  let tracks;
  if (!bt.connected) {
    tracks = '<div class="empty">尚未连接手机<br />选择上方设备完成配对</div>';
  } else if (bt.loading) {
    tracks = '<div class="empty">正在同步曲库…</div>';
  } else if (!bt.tracks.length) {
    tracks = `<div class="empty">${bt.reported ? '手机媒体库为空' : '等待模块上报播放状态'}</div>`;
  } else {
    tracks = `<div class="list">${bt.tracks.map((t, i) => `
    <button class="row ${i === bt.index ? 'active' : ''}" data-action="select_track" data-index="${i}">
      <span class="idx">${String(i + 1).padStart(2, '0')}</span>
      <span class="tt"><b>${esc(t.title)}</b><small>${esc(t.artist)} · ${esc(t.album)}</small></span>
      ${i === bt.index && bt.playing
        ? '<span class="eq"><i></i><i></i><i></i></span>'
        : `<span class="dur">${esc(t.duration_text)}</span>`}
    </button>`).join('')}</div>`;
  }

  return `${head}
    <h3 style="margin-top:0">可用设备</h3>
    <div class="list devices">${devices}</div>
    <div class="flags">
      <span class="flag ${bt.shuffle ? 'on' : ''}">${bt.shuffle ? '随机播放' : '顺序播放'}</span>
      <span class="flag ${bt.repeat !== 'off' ? 'on' : ''}">${esc(bt.repeat_label)}</span>
    </div>
    <h3>手机媒体库</h3>
    ${tracks}`;
}

function auxPanel(st) {
  const online = !!st.device?.online;
  const aux = st.aux;
  const chip = !online ? '未连接' : !aux.reported ? '等待上报' : aux.present ? '模拟线路' : '未接入';
  const head = `<div class="panel-head"><h2>AUX 输入</h2><span class="chip">${chip}</span></div>`;

  if (!online) return `${head}<div class="empty">音频模块未连接<br />串口数据不可用</div>`;
  if (!aux.reported) return `${head}<div class="empty">等待模块上报 AUX 状态</div>`;
  if (!aux.present) return `${head}<div class="empty">AUX 未接入<br />请检查 3.5mm 线路</div>`;

  const segments = Array.from({ length: 20 }, () => '<i></i>').join('');
  return `${head}
    <div class="auxcard">
      <div class="field">
        <div class="field-head"><span>输入电平</span><b id="auxLevel">${aux.level}%</b></div>
        <div class="meter" data-meter>${segments}</div>
        <small class="field-note">电平由模块按增益与信号抖动实时上报</small>
      </div>
      <label class="slider-row">
        <span>输入增益</span>
        <input type="range" id="auxGain" min="0" max="100" step="1" value="${aux.gain}" data-role="auxgain" />
        <b id="auxGainVal">${aux.gain}%</b>
      </label>
      <div class="field-grid">
        <div><small>输入接口</small><b>3.5mm 立体声</b></div>
        <div><small>采样率</small><b>48 kHz / 16bit</b></div>
        <div><small>阻抗匹配</small><b>高阻 10kΩ</b></div>
        <div><small>线路状态</small><b class="ok">正常</b></div>
      </div>
      <p class="field-note">3.5mm 模拟音频输入，播放由外部设备控制，主机只调整增益。</p>
    </div>`;
}

/* ------------------------------------------------------------ 导航面板 */

function navPanel(st) {
  const nav = st.navigation;

  const dests = nav.destinations.map((d, i) => `
    <button class="row" data-action="select_destination" data-index="${i}" data-dest="${i}">
      <span class="idx">${i + 1}</span>
      <span class="tt"><b>${esc(d.name)}</b><small>${esc(d.category)} · ${esc(d.address)}</small></span>
      <span class="dur">${esc(d.distance_text)}</span>
    </button>`).join('');

  const steps = nav.steps.map((s, i) => `
    <div class="row step" data-step="${i}">
      <span class="idx">${i + 1}</span>
      <span class="tt"><b>${esc(s.text)}</b></span>
      <span class="dur">${esc(s.distance_text)}</span>
    </div>`).join('');

  // 地图本体在中央舞台（index.html 里的 .mapstage），右侧只留列表与途经指引。
  return `
    <div class="panel-head">
      <h2>高德地图 · 导航</h2>
      <span class="chip" id="navState">${nav.arrived ? '已到达' : nav.navigating ? '导航中' : '已暂停'}</span>
    </div>

    <div class="navscroll">
      <h3>目的地</h3>
      <div class="list">${dests}</div>
      <h3>途经指引</h3>
      <div class="list">${steps}</div>
      <p class="field-note map-note">地图显示在中间区域。路线由服务端按 8× 倍率推进，离线生成，不联网、无需 Key。</p>
    </div>`;
}

/* 地图浮层在中央舞台、列表在右侧面板，两边都只打文字 / 类名补丁，
   绝不重建 canvas，否则每 250ms 位图都会被冲掉一次。 */
function updateNav(st) {
  const nav = st.navigation;
  const panel = $('panel');

  const patch = (id, text) => {
    const el = document.getElementById(id);
    if (el) el.textContent = text;
  };

  patch('navDest', nav.destination);
  patch('navStep', nav.next_text);
  patch('navStepDist', nav.arrived ? '导航结束' : `前方 ${nav.next_distance_text}`);
  patch('navArrow', nav.arrived ? '✓' : '↱');
  patch('navRemain', nav.remaining_text);
  patch('navEta', nav.eta_text);
  patch('navSpeed', nav.arrived ? '—' : `${nav.speed_kmh} km/h`);
  patch('navZoom', `${nav.zoom}×`);

  const chip = panel.querySelector('#navState');
  if (chip) {
    chip.textContent = nav.arrived ? '已到达' : nav.navigating ? '导航中' : '已暂停';
    chip.classList.toggle('on', nav.navigating);
  }

  nav.destinations.forEach((d, i) => {
    const row = panel.querySelector(`[data-dest="${i}"]`);
    if (row) row.classList.toggle('active', d.active);
  });

  nav.steps.forEach((s, i) => {
    const row = panel.querySelector(`[data-step="${i}"]`);
    if (!row) return;
    row.classList.toggle('passed', s.passed);
    row.classList.toggle('active', s.active);
    const idx = row.querySelector('.idx');
    if (idx) idx.textContent = s.passed ? '✓' : String(i + 1);
    const dur = row.querySelector('.dur');
    if (dur) dur.textContent = s.distance_text;
  });
}

/* -------------------------------------------------------------- 地图绘制 */

const MAP_GRID_M = 200;

function mapPointAt(pts, dist) {
  let acc = 0;
  for (let i = 1; i < pts.length; i += 1) {
    const a = pts[i - 1];
    const b = pts[i];
    const seg = Math.hypot(b.x - a.x, b.y - a.y);
    if (dist <= acc + seg || i === pts.length - 1) {
      const t = seg > 0 ? Math.min(1, Math.max(0, (dist - acc) / seg)) : 0;
      return {
        x: a.x + (b.x - a.x) * t,
        y: a.y + (b.y - a.y) * t,
        angle: Math.atan2(b.y - a.y, b.x - a.x),
      };
    }
    acc += seg;
  }
  return { x: pts[0].x, y: pts[0].y, angle: 0 };
}

function fmtDist(m) {
  const v = Math.max(0, m);
  return v < 1000 ? `${Math.round(v)} 米` : `${(v / 1000).toFixed(1)} 公里`;
}

function drawMap() {
  if (!S.latest || S.latest.state.source !== 'navigation') return;
  const canvas = $('mapCanvas');
  if (!canvas) return;
  const rect = canvas.getBoundingClientRect();
  const w = Math.round(rect.width);
  const h = Math.round(rect.height);
  if (w < 8 || h < 8) return;

  const dpr = Math.min(2, window.devicePixelRatio || 1);
  if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
    canvas.width = Math.round(w * dpr);
    canvas.height = Math.round(h * dpr);
  }

  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  const nav = S.latest.state.navigation;
  const pts = nav.route;
  if (!pts || pts.length < 2) return;

  // 两次快照之间按服务端给的增长率插值，车标和路线才不会 4Hz 卡顿。
  const elapsed = nav.navigating ? (performance.now() - S.at) / 1000 : 0;
  const traveled = Math.min(nav.total_m, nav.traveled_m + elapsed * nav.advance_mps);
  const car = mapPointAt(pts, traveled);

  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  for (const p of pts) {
    minX = Math.min(minX, p.x); maxX = Math.max(maxX, p.x);
    minY = Math.min(minY, p.y); maxY = Math.max(maxY, p.y);
  }

  // 路线只铺在浮层之间的空白区，避免被左上转向卡片和左下 HUD 遮住
  const insetL = 20;
  const insetR = 20;
  const insetT = 104;
  const insetB = 88;
  const vw = Math.max(40, w - insetL - insetR);
  const vh = Math.max(40, h - insetT - insetB);
  const fit = Math.min(
    vw / Math.max(1, maxX - minX),
    vh / Math.max(1, maxY - minY),
  );
  const zoom = Math.max(1, nav.zoom);
  const scale = zoom === 1 ? fit : fit * (1 + (zoom - 1) * 0.85);
  const cx = zoom === 1 ? (minX + maxX) / 2 : car.x;
  const cy = zoom === 1 ? (minY + maxY) / 2 : car.y;
  const viewX = insetL + vw / 2;
  const viewY = zoom === 1 ? insetT + vh / 2 : insetT + vh * 0.62;
  const toX = (x) => viewX + (x - cx) * scale;
  const toY = (y) => viewY + (y - cy) * scale;

  ctx.clearRect(0, 0, w, h);
  ctx.fillStyle = '#0a1522';
  ctx.fillRect(0, 0, w, h);

  // 街区网格：细线为支路，每 4 格一条主干道
  const x0 = cx - viewX / scale;
  const x1 = cx + (w - viewX) / scale;
  const y0 = cy - viewY / scale;
  const y1 = cy + (h - viewY) / scale;

  const drawGrid = (from, to, vertical) => {
    const first = Math.ceil(from / MAP_GRID_M) * MAP_GRID_M;
    let guard = 0;
    for (let v = first; v <= to && guard < 60; v += MAP_GRID_M, guard += 1) {
      const major = Math.round(v / MAP_GRID_M) % 4 === 0;
      ctx.strokeStyle = major ? 'rgba(150, 182, 212, 0.17)' : 'rgba(150, 182, 212, 0.075)';
      ctx.lineWidth = major ? 2.4 : 1;
      ctx.beginPath();
      if (vertical) {
        ctx.moveTo(toX(v), 0);
        ctx.lineTo(toX(v), h);
      } else {
        ctx.moveTo(0, toY(v));
        ctx.lineTo(w, toY(v));
      }
      ctx.stroke();
    }
  };
  drawGrid(x0, x1, true);
  drawGrid(y0, y1, false);

  // 两条穿城干道的路名（避开顶部卡片与底部 HUD）
  ctx.font = '600 9px "Microsoft YaHei UI", "PingFang SC", sans-serif';
  ctx.fillStyle = 'rgba(178, 198, 220, 0.42)';
  if (toX(0) > 12 && toX(0) < w - 12) {
    ctx.save();
    ctx.translate(toX(0) + 5, h - insetB - 10);
    ctx.rotate(-Math.PI / 2);
    ctx.fillText('中山东一路', 0, 0);
    ctx.restore();
  }
  if (toY(0) > insetT + 8 && toY(0) < h - insetB - 8) {
    ctx.textAlign = 'right';
    ctx.fillText('延安东路', w - 12, toY(0) - 4);
    ctx.textAlign = 'left';
  }

  // 路线：先描边，再区分已行驶 / 剩余
  const trace = (from, to) => {
    ctx.beginPath();
    let acc = 0;
    let started = false;
    for (let i = 1; i < pts.length; i += 1) {
      const a = pts[i - 1];
      const b = pts[i];
      const seg = Math.hypot(b.x - a.x, b.y - a.y);
      const s = Math.max(from, acc);
      const e = Math.min(to, acc + seg);
      if (e > s && seg > 0) {
        const t0 = (s - acc) / seg;
        const t1 = (e - acc) / seg;
        const px0 = toX(a.x + (b.x - a.x) * t0);
        const py0 = toY(a.y + (b.y - a.y) * t0);
        const px1 = toX(a.x + (b.x - a.x) * t1);
        const py1 = toY(a.y + (b.y - a.y) * t1);
        if (!started) {
          ctx.moveTo(px0, py0);
          started = true;
        }
        ctx.lineTo(px1, py1);
      }
      acc += seg;
    }
    ctx.stroke();
  };

  ctx.lineJoin = 'round';
  ctx.lineCap = 'round';

  ctx.strokeStyle = 'rgba(4, 14, 24, 0.92)';
  ctx.lineWidth = 11;
  trace(0, nav.total_m);

  ctx.strokeStyle = 'rgba(126, 152, 184, 0.5)';
  ctx.lineWidth = 6.5;
  trace(0, traveled);

  ctx.save();
  ctx.shadowColor = 'rgba(47, 139, 255, 0.55)';
  ctx.shadowBlur = 10;
  ctx.strokeStyle = '#2f8bff';
  ctx.lineWidth = 6.5;
  trace(traveled, nav.total_m);
  ctx.restore();

  // 终点标记：紧凑圆点，贴边也不会被裁掉
  const end = pts[pts.length - 1];
  const ex = toX(end.x);
  const ey = toY(end.y);
  ctx.save();
  ctx.shadowColor = 'rgba(255, 89, 94, 0.65)';
  ctx.shadowBlur = 10;
  ctx.fillStyle = '#ff595e';
  ctx.beginPath();
  ctx.arc(ex, ey, 7.5, 0, Math.PI * 2);
  ctx.fill();
  ctx.shadowBlur = 0;
  ctx.strokeStyle = 'rgba(255, 255, 255, 0.92)';
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.arc(ex, ey, 4.2, 0, Math.PI * 2);
  ctx.stroke();
  ctx.restore();

  // 车标（本地坐标指向 -y，旋转后沿行进方向）
  ctx.save();
  ctx.translate(toX(car.x), toY(car.y));
  ctx.rotate(car.angle + Math.PI / 2);
  ctx.shadowColor = 'rgba(34, 211, 238, 0.8)';
  ctx.shadowBlur = 14;
  ctx.fillStyle = '#22d3ee';
  ctx.beginPath();
  ctx.moveTo(0, -10);
  ctx.lineTo(7.5, 8);
  ctx.lineTo(0, 4);
  ctx.lineTo(-7.5, 8);
  ctx.closePath();
  ctx.fill();
  ctx.strokeStyle = 'rgba(6, 20, 32, 0.65)';
  ctx.lineWidth = 1.2;
  ctx.stroke();
  ctx.restore();

  // 比例尺
  const targetM = 74 / scale;
  const pow = 10 ** Math.floor(Math.log10(Math.max(1, targetM)));
  const barM = [1, 2, 5, 10].map((k) => k * pow).find((v) => v >= targetM) || 10 * pow;
  const barPx = barM * scale;
  const bx = w - 10 - barPx;
  const by = h - 12;
  ctx.strokeStyle = 'rgba(200, 218, 236, 0.55)';
  ctx.lineWidth = 1.4;
  ctx.beginPath();
  ctx.moveTo(bx, by);
  ctx.lineTo(bx + barPx, by);
  ctx.moveTo(bx, by - 3);
  ctx.lineTo(bx, by + 3);
  ctx.moveTo(bx + barPx, by - 3);
  ctx.lineTo(bx + barPx, by + 3);
  ctx.stroke();
  ctx.fillStyle = 'rgba(200, 218, 236, 0.6)';
  ctx.font = '9px "Microsoft YaHei UI", "PingFang SC", sans-serif';
  ctx.textAlign = 'right';
  ctx.fillText(barM >= 1000 ? `${barM / 1000} 公里` : `${Math.round(barM)} 米`, w - 10, by - 6);
  ctx.textAlign = 'left';
}

/* ------------------------------------------------------- 交互：指令翻译 */

const COMMANDS = {
  select_source: (d) => ({ command: 'select_source', source: d.source }),
  play_pause: () => ({ command: 'play_pause' }),
  next: () => ({ command: 'next' }),
  prev: () => ({ command: 'prev' }),
  toggle_shuffle: () => ({ command: 'toggle_shuffle' }),
  cycle_repeat: () => ({ command: 'cycle_repeat' }),
  toggle_mute: () => ({ command: 'toggle_mute' }),
  volume_step: (d) => ({ command: 'volume_step', delta: Number(d.delta) }),
  set_band: (d) => ({ command: 'set_band', band: d.band }),
  tune: (d) => ({ command: 'tune', direction: d.direction }),
  seek_station: (d) => ({ command: 'seek_station', direction: d.direction }),
  select_preset: (d) => ({ command: 'select_preset', slot: Number(d.slot) }),
  select_station: (d) => ({ command: 'select_station', band: d.band, freq: Number(d.freq) }),
  select_track: (d) => ({ command: 'select_track', index: Number(d.index) }),
  connect_device: (d) => ({ command: 'connect_device', device_id: Number(d.id) }),
  select_destination: (d) => ({ command: 'select_destination', index: Number(d.index) }),
  nav_zoom: (d) => ({ command: 'nav_zoom', delta: Number(d.delta) }),
};

document.addEventListener('click', (event) => {
  const trigger = event.target.closest('[data-action]');
  if (!trigger || trigger.disabled) return;
  const build = COMMANDS[trigger.dataset.action];
  if (build) send(build(trigger.dataset));
});

/* 面板内的滑杆（AUX 增益） */
$('panel').addEventListener('input', (event) => {
  const input = event.target;
  if (input.dataset.role !== 'auxgain') return;
  if (!S.latest?.state?.device?.online) return;
  const value = Number(input.value);
  const label = $('auxGainVal');
  if (label) label.textContent = `${value}%`;
  send({ command: 'set_aux_gain', value });
});

/* 音量滑杆：拖动期间不让服务端快照覆盖本地值 */
const volume = $('volume');
volume.addEventListener('pointerdown', () => {
  if (!volumeReady()) return;
  S.dragVol = true;
});
volume.addEventListener('input', () => {
  if (!volumeReady()) return;
  S.dragVol = true;
  const value = Number(volume.value);
  $('volVal').textContent = String(value);
  const now = performance.now();
  if (now - S.volSentAt > 70) {
    S.volSentAt = now;
    send({ command: 'set_volume', value });
  }
});
const releaseVolume = () => {
  if (!S.dragVol) return;
  S.dragVol = false;
  if (!volumeReady()) return;
  send({ command: 'set_volume', value: Number(volume.value) });
};
volume.addEventListener('change', releaseVolume);
volume.addEventListener('pointerup', releaseVolume);

/* 进度条拖拽定位 */
const track = $('track');

function ratioAt(event) {
  const rect = track.getBoundingClientRect();
  return Math.min(1, Math.max(0, (event.clientX - rect.left) / rect.width));
}

function paintSeek(ratio) {
  const duration = S.latest ? S.latest.state.now.duration_ms : 0;
  $('fill').style.width = `${ratio * 100}%`;
  $('knob').style.left = `${ratio * 100}%`;
  $('cur').textContent = fmt(duration * ratio);
}

track.addEventListener('pointerdown', (event) => {
  if (!S.latest || !S.latest.state.now.seekable) return;
  track.setPointerCapture(event.pointerId);
  track.classList.add('dragging');
  S.dragSeek = true;
  paintSeek(ratioAt(event));
});

track.addEventListener('pointermove', (event) => {
  if (!S.dragSeek) return;
  paintSeek(ratioAt(event));
});

track.addEventListener('pointerup', (event) => {
  if (!S.dragSeek) return;
  const ratio = ratioAt(event);
  S.dragSeek = false;
  track.classList.remove('dragging');
  const duration = S.latest ? S.latest.state.now.duration_ms : 0;
  send({ command: 'seek', position_ms: Math.round(duration * ratio) });
});

/* 键盘控制 */
document.addEventListener('keydown', (event) => {
  if (event.target instanceof HTMLInputElement) return;
  const st = S.latest?.state;
  const device = st?.device;
  const online = !!device?.online;
  const isNav = st?.source === 'navigation';
  const ready = !!(device?.online && device?.volume_reported);
  switch (event.key) {
    case ' ':
      event.preventDefault();
      if (online || isNav) send({ command: 'play_pause' });
      break;
    case 'ArrowRight':
      if (online || isNav) send({ command: 'next' });
      break;
    case 'ArrowLeft':
      if (online || isNav) send({ command: 'prev' });
      break;
    case 'ArrowUp':
      event.preventDefault();
      if (ready) send({ command: 'volume_step', delta: 1 });
      break;
    case 'ArrowDown':
      event.preventDefault();
      if (ready) send({ command: 'volume_step', delta: -1 });
      break;
    default: break;
  }
});

/* ---------------------------------------------------- 逐帧插值 + 时钟 */

function frame() {
  if (S.latest && !S.dragSeek) {
    const st = S.latest.state;
    const now = st.now;
    if (st.source === 'navigation') {
      const nav = st.navigation;
      const elapsed = nav.navigating ? (performance.now() - S.at) / 1000 : 0;
      const traveled = Math.min(nav.total_m, nav.traveled_m + elapsed * nav.advance_mps);
      const ratio = nav.total_m > 0 ? traveled / nav.total_m : 1;
      $('fill').style.width = `${ratio * 100}%`;
      $('knob').style.left = `${ratio * 100}%`;
      $('cur').textContent = fmtDist(traveled);
      $('dur').textContent = now.duration_text;
    } else if (now.seekable && now.duration_ms > 0) {
      const elapsed = now.playing ? performance.now() - S.at : 0;
      const position = Math.min(now.duration_ms, now.position_ms + elapsed);
      const ratio = position / now.duration_ms;
      $('fill').style.width = `${ratio * 100}%`;
      $('knob').style.left = `${ratio * 100}%`;
      $('cur').textContent = fmt(position);
      $('dur').textContent = now.duration_text;
    } else {
      $('fill').style.width = '0%';
      $('knob').style.left = '0%';
      $('cur').textContent = now.position_text || '--:--';
      $('dur').textContent = now.duration_text || '--:--';
    }
  }
  drawMap();
  requestAnimationFrame(frame);
}

function clock() {
  const date = new Date();
  $('clock').textContent = `${String(date.getHours()).padStart(2, '0')}:${String(date.getMinutes()).padStart(2, '0')}`;
}

clock();
setInterval(clock, 1000);
requestAnimationFrame(frame);
connect();
