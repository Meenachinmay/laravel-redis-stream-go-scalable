<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Event pipeline lab · Laravel × Redis × Go</title>
<style>
:root {
  color-scheme: light;
  --page: #f9f9f9; --surface: #ffffff; --surface-2: #f3f3f3;
  --ink: #191919; --ink-2: #666666; --grid: #e7e7e7; --axis: #c2c2c2;
  --ring: rgba(11,11,11,0.10);
  --s-laravel: #257de0; --s-go-pubsub: #f47230; --s-go-stream: #00b894;
  --good: #0aac23; --warning: #fbb315; --serious: #f18a59; --critical: #dc3c3d;
  --good-ink: #006c10; --accent: #257de0;
  --mono: ui-monospace, SFMono-Regular, Menlo, monospace;
}
@media (prefers-color-scheme: dark) {
  :root {
    color-scheme: dark;
    --page: #0b0b0b; --surface: #191919; --surface-2: #222222;
    --ink: #efefef; --ink-2: #9c9c9c; --grid: #303030; --axis: #474747;
    --ring: rgba(255,255,255,0.10);
    --s-laravel: #338ced; --s-go-pubsub: #e76624; --s-go-stream: #00a888;
    --good-ink: #53c556; --accent: #338ced;
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--page); color: var(--ink); font: 14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; }
code, .mono { font-family: var(--mono); font-size: 12.5px; }
.wrap { max-width: 1320px; margin: 0 auto; padding: 20px 24px 48px; }
header { display: flex; align-items: center; gap: 16px; flex-wrap: wrap; margin-bottom: 18px; }
header h1 { font-size: 20px; margin: 0; }
header .sub { color: var(--ink-2); }
header .spacer { flex: 1; }
.conn { display: inline-flex; align-items: center; gap: 6px; color: var(--ink-2); font-size: 13px; }
.dot { width: 8px; height: 8px; border-radius: 50%; background: var(--axis); display: inline-block; }
.conn.live .dot { background: var(--good); }
.grid { display: grid; gap: 16px; }
.g-top { grid-template-columns: 380px 1fr; }
.g-2 { grid-template-columns: 1fr 1fr; }
.g-3 { grid-template-columns: 1.1fr 0.9fr 1.2fr; }
@media (max-width: 1100px) { .g-top, .g-2, .g-3 { grid-template-columns: 1fr; } }
.card { background: var(--surface); border: 1px solid var(--ring); border-radius: 10px; padding: 16px; min-width: 0; }
.card h2 { font-size: 13px; text-transform: uppercase; letter-spacing: .04em; color: var(--ink-2); margin: 0 0 12px; font-weight: 600; }
.card h2 .hint { text-transform: none; letter-spacing: 0; font-weight: 400; }
.muted { color: var(--ink-2); }
.small { font-size: 12.5px; }
button { font: inherit; cursor: pointer; border-radius: 8px; border: 1px solid var(--ring); background: var(--surface-2); color: var(--ink); padding: 7px 12px; }
button:hover { filter: brightness(0.97); }
button.primary { background: var(--accent); border-color: transparent; color: #fff; font-weight: 600; padding: 9px 14px; width: 100%; }
button:disabled { opacity: .55; cursor: progress; }
label.field { display: block; margin-bottom: 10px; }
label.field span { display: block; font-size: 12.5px; color: var(--ink-2); margin-bottom: 3px; }
input[type=number], select { width: 100%; font: inherit; padding: 6px 8px; border-radius: 7px; border: 1px solid var(--ring); background: var(--surface); color: var(--ink); }
.row2 { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
.pipes { display: grid; gap: 8px; margin-bottom: 12px; }
.pipe { display: grid; grid-template-columns: 18px 1fr; gap: 8px; align-items: start; border: 1px solid var(--ring); border-radius: 8px; padding: 8px 10px; cursor: pointer; }
.pipe:has(input:checked) { border-color: var(--accent); box-shadow: 0 0 0 1px var(--accent) inset; }
.pipe input { margin: 3px 0 0; }
.pipe b { display: inline-flex; align-items: center; gap: 6px; }
.pipe small { display: block; color: var(--ink-2); }
.swatch { width: 10px; height: 10px; border-radius: 3px; display: inline-block; flex: none; }
.badge { display: inline-flex; align-items: center; gap: 6px; white-space: nowrap; }
.cmd { margin-top: 10px; background: var(--surface-2); border-radius: 7px; padding: 8px 10px; font-family: var(--mono); font-size: 12px; word-break: break-all; position: relative; }
.cmd button { position: absolute; top: 4px; right: 4px; padding: 2px 8px; font-size: 11.5px; }
.client { margin-top: 8px; font-size: 12.5px; color: var(--ink-2); min-height: 18px; }
/* flow */
.flow { display: flex; flex-wrap: wrap; align-items: stretch; gap: 0; row-gap: 10px; }
.node { border: 1px solid var(--ring); border-radius: 8px; padding: 8px 10px; min-width: 118px; max-width: 170px; background: var(--surface); }
.node.on { border-color: var(--axis); box-shadow: 0 0 0 1px var(--pipe-color, var(--accent)) inset; }
.node.off { opacity: .38; }
.node .t { font-weight: 600; font-size: 13px; }
.node .d { font-size: 11.5px; color: var(--ink-2); }
.node .v { font-size: 13px; margin-top: 4px; font-variant-numeric: tabular-nums; }
.arrow { align-self: center; color: var(--ink-2); padding: 0 6px; font-size: 16px; }
.lesson { margin-top: 12px; padding: 10px 12px; border-radius: 8px; background: var(--surface-2); font-size: 13px; }
/* tiles */
.tiles { display: grid; grid-template-columns: repeat(6, 1fr); gap: 10px; }
@media (max-width: 1100px) { .tiles { grid-template-columns: repeat(3, 1fr); } }
.tile { background: var(--surface-2); border-radius: 8px; padding: 10px 12px; min-width: 0; }
.tile .k { font-size: 12px; color: var(--ink-2); }
.tile .n { font-size: 24px; font-weight: 650; line-height: 1.2; margin-top: 2px; }
.tile .s { font-size: 12px; color: var(--ink-2); }
.status { display: inline-flex; align-items: center; gap: 5px; font-weight: 600; font-size: 12.5px; white-space: nowrap; }
.status i { font-style: normal; width: 16px; height: 16px; border-radius: 50%; display: inline-grid; place-items: center; font-size: 10.5px; color: #fff; }
.st-done i, .st-ok i { background: var(--good); }
.st-retry i { background: var(--warning); color: #0b0b0b; }
.st-failed i { background: var(--critical); }
.st-stalled i { background: var(--serious); }
.st-processing i, .st-receiving i { background: var(--axis); }
/* tables */
table { width: 100%; border-collapse: collapse; font-size: 13px; }
th { text-align: left; font-weight: 600; color: var(--ink-2); font-size: 12px; padding: 6px 8px; border-bottom: 1px solid var(--axis); white-space: nowrap; }
td { padding: 6px 8px; border-bottom: 1px solid var(--grid); white-space: nowrap; font-variant-numeric: tabular-nums; }
td.num, th.num { text-align: right; }
tr.sel td { background: var(--surface-2); }
tbody tr.clickable { cursor: pointer; }
.meter { height: 6px; background: var(--grid); border-radius: 3px; overflow: hidden; min-width: 70px; }
.meter > span { display: block; height: 100%; border-radius: 3px; }
.tablewrap { overflow-x: auto; }
/* workers */
.workers { display: grid; grid-template-columns: repeat(auto-fill, minmax(150px, 1fr)); gap: 8px; }
.wk { border: 1px solid var(--ring); border-radius: 8px; padding: 8px 10px; font-size: 12.5px; }
.wk .name { font-family: var(--mono); font-weight: 600; font-size: 12px; }
.wk .kv { display: flex; justify-content: space-between; color: var(--ink-2); }
.wk .kv b { color: var(--ink); font-weight: 600; font-variant-numeric: tabular-nums; }
.compare { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-bottom: 12px; }
.kvlist { display: grid; grid-template-columns: 1fr auto; gap: 4px 12px; font-size: 13px; }
.kvlist b { font-variant-numeric: tabular-nums; text-align: right; }
.kvlist .sec { grid-column: 1 / -1; margin-top: 8px; font-weight: 600; display: flex; align-items: center; gap: 6px; }
.kvlist .sec:first-child { margin-top: 0; }
/* charts */
svg.chart { width: 100%; display: block; overflow: visible; }
svg.chart text { fill: var(--ink-2); font-size: 11px; font-family: system-ui, sans-serif; }
.legend { display: flex; gap: 14px; font-size: 12.5px; color: var(--ink-2); margin-bottom: 6px; flex-wrap: wrap; }
.empty { color: var(--ink-2); font-size: 13px; padding: 28px 0; text-align: center; }
#tip { position: fixed; pointer-events: none; z-index: 10; background: var(--ink); color: var(--surface); padding: 5px 8px; border-radius: 6px; font-size: 12px; display: none; max-width: 280px; white-space: pre-line; }
/* experiments */
.exp { display: grid; grid-template-columns: repeat(auto-fill, minmax(290px, 1fr)); gap: 10px; }
.exp .card { padding: 12px 14px; }
.exp h3 { margin: 0 0 4px; font-size: 14px; }
.exp p { margin: 0 0 8px; font-size: 13px; color: var(--ink-2); }
.exp ol { margin: 0 0 8px; padding-left: 18px; font-size: 13px; }
.exp li { margin-bottom: 3px; }
section { margin-top: 16px; }
</style>
</head>
<body>
<div id="tip"></div>
<div class="wrap">

<header>
  <div>
    <h1>Event pipeline lab</h1>
    <div class="sub">request → Laravel → Redis → worker → Redis Pub/Sub → Laravel → this page</div>
  </div>
  <div class="spacer"></div>
  <span class="conn" id="conn"><span class="dot"></span><span id="connText">connecting to Reverb…</span></span>
  <button id="reset" title="Delete queues, streams and run data">Reset</button>
</header>

<div class="grid g-top">
  <!-- Controls -->
  <div class="card">
    <h2>Start a run</h2>
    <form id="form">
      <div class="pipes">
        <label class="pipe"><input type="radio" name="pipeline" value="laravel">
          <span><b><span class="swatch" style="background:var(--s-laravel)"></span>A · Laravel queue</b>
          <small>Redis list → <code>queue:work</code> PHP processes, one job each</small></span></label>
        <label class="pipe"><input type="radio" name="pipeline" value="go-pubsub">
          <span><b><span class="swatch" style="background:var(--s-go-pubsub)"></span>B · Redis Pub/Sub → Go</b>
          <small>Fire-and-forget broadcast. The design you proposed; see what breaks</small></span></label>
        <label class="pipe"><input type="radio" name="pipeline" value="go-stream" checked>
          <span><b><span class="swatch" style="background:var(--s-go-stream)"></span>C · Redis Streams → Go</b>
          <small>Consumer group: durable, load-balanced, acked, retried, dead-lettered</small></span></label>
      </div>
      <div class="row2">
        <label class="field"><span>Events</span><input type="number" name="count" value="400" min="1" max="{{ $maxEvents }}"></label>
        <label class="field"><span>I/O wait per event (ms)</span><input type="number" name="work_ms" value="200" min="0" max="10000"></label>
      </div>
      <div class="row2">
        <label class="field"><span>CPU work (SHA-256 rounds)</span><input type="number" name="cpu_iters" value="0" min="0" max="200000"></label>
        <label class="field"><span>Failure rate per attempt (%)</span><input type="number" name="fail_pct" value="0" min="0" max="100"></label>
      </div>
      <div class="row2">
        <label class="field"><span>Ingress</span>
          <select name="ingress">
            <option value="burst">Server burst (1 API call)</option>
            <option value="http">Browser: 1 HTTP request per event (202)</option>
            <option value="http-sync">Browser: HTTP, wait for reply</option>
          </select></label>
        <label class="field"><span>Browser concurrency</span><input type="number" name="conc" value="6" min="1" max="64"></label>
      </div>
      <label class="field"><span>HTTP server the requests go to</span>
        <select name="edge">
          <option value="octane">Octane on Swoole: Laravel stays booted (:{{ $edges['octane'] }})</option>
          <option value="fpm">PHP-FPM: Laravel boots on every request (:{{ $edges['fpm'] }})</option>
        </select></label>
      <button class="primary" type="submit" id="start">Start run</button>
      <div class="client" id="client"></div>
      <div class="cmd" id="cmd"><button type="button" id="copy">Copy</button><span id="cmdText"></span></div>
      <div class="small muted" style="margin-top:6px">Same run from the terminal, through the same nginx and HTTP server, with real concurrency.</div>
    </form>
  </div>

  <!-- Flow + headline -->
  <div class="grid" style="gap:16px">
    <div class="card">
      <h2>Path of an event <span class="hint" id="flowFor"></span></h2>
      <div class="flow" id="flow"></div>
      <div class="lesson" id="lesson"></div>
    </div>
    <div class="card">
      <h2>Selected run <span class="hint" id="selHint">click a row below to switch</span></h2>
      <div class="tiles" id="tiles"><div class="empty" style="grid-column:1/-1">No run yet. Start one on the left.</div></div>
    </div>
  </div>
</div>

<section class="grid g-2">
  <div class="card">
    <h2>Throughput <span class="hint">events finished per second, selected run</span></h2>
    <div id="chartTimeline"><div class="empty">No data yet</div></div>
  </div>
  <div class="card">
    <h2>Who did the work <span class="hint">events handled per worker, selected run</span></h2>
    <div id="chartWorkers"><div class="empty">No data yet</div></div>
  </div>
</section>

<section class="card">
  <h2>Runs <span class="hint">newest first · end-to-end latency = accepted by Laravel → result back in Laravel</span></h2>
  <div class="tablewrap" id="runs"><div class="empty">No runs yet</div></div>
</section>

<section class="grid g-3">
  <div class="card">
    <h2>Workers <span class="hint">live heartbeats</span></h2>
    <div class="compare" id="compare"></div>
    <div class="workers" id="workers"><div class="empty">Waiting for heartbeats…</div></div>
  </div>
  <div class="card">
    <h2>Inside Redis</h2>
    <div class="kvlist" id="redis"><div class="empty" style="grid-column:1/-1">–</div></div>
  </div>
  <div class="card">
    <h2>Latest results <span class="hint">as the collector receives them</span></h2>
    <div class="tablewrap" id="recent"><div class="empty">–</div></div>
  </div>
</section>

<section>
  <div class="card" style="padding-bottom:12px">
    <h2>Experiments <span class="hint">each one tests a claim; "Load" fills in the form</span></h2>
    <div class="exp" id="experiments"></div>
  </div>
</section>

</div>

<script src="https://cdn.jsdelivr.net/npm/pusher-js@8/dist/web/pusher.min.js"></script>
<script>
const REVERB = @json($reverb);
const EDGES = @json($edges);
const EDGE_NAME = { fpm: 'PHP-FPM', octane: 'Octane' };
// Both servers run the same Laravel app behind the same nginx, on different ports.
const edgeBase = (edge) => `${location.protocol}//${location.hostname}:${EDGES[edge] ?? EDGES.octane}`;
const PIPES = {
  'laravel':   { name: 'A · Laravel queue', short: 'Laravel queue', color: 'var(--s-laravel)' },
  'go-pubsub': { name: 'B · Pub/Sub → Go', short: 'Pub/Sub → Go', color: 'var(--s-go-pubsub)' },
  'go-stream': { name: 'C · Streams → Go', short: 'Streams → Go', color: 'var(--s-go-stream)' },
};
const STATUS = {
  done: ['✓', 'done'], ok: ['✓', 'ok'], retry: ['↻', 'retry'], failed: ['✕', 'failed'],
  stalled: ['!', 'stalled'], processing: ['…', 'processing'], receiving: ['…', 'receiving'],
};
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt = (n, d = 0) => n == null ? '–' : Number(n).toLocaleString(undefined, { maximumFractionDigits: d, minimumFractionDigits: 0 });
const ms = (n) => n == null ? '–' : (n >= 1000 ? fmt(n / 1000, 2) + ' s' : fmt(n, n < 10 ? 1 : 0) + ' ms');
const pipeBadge = (p) => `<span class="badge"><span class="swatch" style="background:${PIPES[p]?.color}"></span>${esc(PIPES[p]?.short ?? p)}</span>`;
const statusChip = (s) => { const [i, l] = STATUS[s] ?? ['?', s]; return `<span class="status st-${esc(s)}"><i>${i}</i>${esc(l)}</span>`; };

let snap = null;          // latest snapshot from the collector
let selectedRun = null;   // run id the tiles and charts follow (null = newest)

/* ---------- Reverb (Pusher protocol) ---------- */
const pusher = new Pusher(REVERB.key, {
  wsHost: location.hostname, wsPort: REVERB.port, wssPort: REVERB.port,
  forceTLS: REVERB.scheme === 'https', enabledTransports: ['ws', 'wss'],
  cluster: 'mt1', disableStats: true,
});
pusher.connection.bind('state_change', ({ current }) => {
  $('#conn').classList.toggle('live', current === 'connected');
  $('#connText').textContent = current === 'connected' ? 'live via Reverb' : `Reverb: ${current}`;
});
pusher.subscribe('simulation').bind('snapshot', (s) => { snap = s; render(); });

/* ---------- form ---------- */
const form = $('#form');
function spec() {
  const f = new FormData(form);
  return {
    pipeline: f.get('pipeline'), count: +f.get('count'), work_ms: +f.get('work_ms'),
    cpu_iters: +f.get('cpu_iters'), fail_rate: Math.min(1, Math.max(0, +f.get('fail_pct') / 100)),
    ingress: f.get('ingress'), conc: +f.get('conc'), edge: f.get('edge'),
  };
}
function updateCmd() {
  const s = spec();
  $('#cmdText').textContent = `docker compose run --rm loadgen -pipeline ${s.pipeline} -n ${s.count} -c 50 -work-ms ${s.work_ms}`
    + (s.cpu_iters ? ` -cpu ${s.cpu_iters}` : '') + (s.fail_rate ? ` -fail ${s.fail_rate}` : '') + (s.ingress === 'http-sync' ? ' -sync' : '')
    + (s.edge === 'fpm' ? ' -via fpm' : '');
  renderFlow();
}
form.addEventListener('input', updateCmd);
$('#copy').addEventListener('click', () => navigator.clipboard?.writeText($('#cmdText').textContent));

async function api(path, body) {
  const res = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' }, body: body ? JSON.stringify(body) : null });
  const data = await res.json().catch(() => ({}));
  return { status: res.status, data };
}

form.addEventListener('submit', async (e) => {
  e.preventDefault();
  const s = spec();
  const btn = $('#start');
  btn.disabled = true;
  $('#client').textContent = s.ingress === 'burst' ? `Publishing ${fmt(s.count)} events…` : 'Creating run…';
  try {
    const t0 = performance.now();
    const { status, data } = await api(edgeBase(s.edge) + '/api/runs', s);
    if (status !== 201) { $('#client').textContent = `Error ${status}: ${data.message ?? ''}`; return; }
    selectedRun = data.id;
    if (s.ingress === 'burst') {
      $('#client').textContent = `Run ${data.id}: ${fmt(s.count)} events published in ${fmt(performance.now() - t0)} ms (one API call).`;
    } else {
      await browserIngress(data.id, s);
    }
  } finally { btn.disabled = false; }
});

// One real HTTP request per event, `conc` at a time. Browsers cap HTTP/1.1 at ~6
// connections per host; use the loadgen for real concurrency.
async function browserIngress(runId, s) {
  let next = 0, done = 0; const codes = {}; const t0 = performance.now();
  const tick = () => {
    const secs = (performance.now() - t0) / 1000;
    $('#client').textContent = `Run ${runId}: ${done}/${s.count} requests · ${fmt(done / Math.max(secs, 0.001))} req/s · `
      + Object.entries(codes).map(([k, v]) => `${k}×${v}`).join(' ');
  };
  const timer = setInterval(tick, 250);
  await Promise.all(Array.from({ length: Math.max(1, s.conc) }, async () => {
    while (next < s.count) {
      next++;
      const r = await api(`${edgeBase(s.edge)}/api/runs/${runId}/events`).catch(() => ({ status: 'error' }));
      codes[r.status] = (codes[r.status] ?? 0) + 1; done++;
    }
  }));
  clearInterval(timer); tick();
}

$('#reset').addEventListener('click', async () => {
  if (!confirm('Delete every queued/streamed event and all run data? Workers keep running.')) return;
  await api('/api/reset'); selectedRun = null; $('#client').textContent = 'Reset done.';
});

/* ---------- rendering ---------- */
function currentRun() {
  if (!snap?.runs?.length) return null;
  return snap.runs.find((r) => r.id === selectedRun) ?? snap.runs[0];
}

function render() {
  renderFlow(); renderTiles(); renderRuns(); renderWorkers(); renderRedis(); renderRecent();
  renderTimeline(); renderByWorker(); refreshTip();
}

function workersOf(kind) { return (snap?.workers ?? []).filter((w) => w.kind === kind); }

function renderFlow() {
  const p = currentRun()?.pipeline ?? spec().pipeline;
  const edge = currentRun()?.edge ?? spec().edge;
  const r = snap?.redis ?? {}; const run = currentRun();
  const php = workersOf('php'), go = workersOf('go');
  const sum = (ws, k) => ws.reduce((a, w) => a + (w[k] ?? 0), 0);
  const goStream = go.reduce((a, w) => a + (w.per_mode?.['go-stream']?.inflight ?? 0), 0);
  const goPubsub = go.reduce((a, w) => a + (w.per_mode?.['go-pubsub']?.inflight ?? 0), 0);
  const goSlots = go.reduce((a, w) => a + (w.per_mode?.[p]?.concurrency ?? 0), 0);
  const broker = {
    'laravel':   ['Redis list', 'queues:simulation', `${fmt(r.laravel_queued)} queued · ${fmt(r.laravel_delayed)} delayed`],
    'go-pubsub': ['Redis Pub/Sub', 'sim:pubsub · stores nothing', `${fmt(r.pubsub_subscribers)} subscriber(s) = copies per event`],
    'go-stream': ['Redis Stream', 'sim:stream · group go-workers', `${fmt(r.stream_len)} unacked · ${fmt(r.stream_pending)} pending`],
  }[p];
  const workers = p === 'laravel'
    ? ['PHP queue:work', `${php.length} processes × 1 job each`, `${fmt(sum(php, 'inflight'))} / ${php.length} busy`]
    : ['Go worker', `${go.length} replicas × goroutine pool`, `${fmt(p === 'go-stream' ? goStream : goPubsub)} / ${fmt(goSlots)} busy`];
  const nodes = [
    ['Client', 'browser or loadgen', run ? `${fmt(run.published)} sent` : ''],
    edge === 'octane' ? ['nginx + Octane', 'Swoole workers, app stays booted', ''] : ['nginx + PHP-FPM', 'boots Laravel per request', ''],
    broker, workers,
    ['Redis Pub/Sub', 'sim:results', run ? `${fmt(run.ok + run.failed + run.duplicates)} results` : ''],
    ['Collector', 'artisan sim:collect', 'aggregates'],
    ['Reverb', 'WebSocket server', ''],
    ['This page', '', ''],
  ];
  $('#flow').style.setProperty('--pipe-color', PIPES[p].color);
  $('#flow').innerHTML = nodes.map(([t, d, v], i) =>
    `${i ? '<span class="arrow">→</span>' : ''}<div class="node on"><div class="t">${esc(t)}</div><div class="d">${esc(d)}</div>${v ? `<div class="v">${esc(v)}</div>` : ''}</div>`).join('');
  $('#flowFor').innerHTML = '· ' + pipeBadge(p);
  $('#lesson').innerHTML = {
    'laravel': '<b>Laravel queue.</b> Durable and simple: Redis list, retries, <code>failed()</code>. Each <code>queue:work</code> process runs one job at a time, so concurrency = number of processes, and each process holds a full Laravel app in memory.',
    'go-pubsub': '<b>Pub/Sub is a broadcast, not a queue.</b> No storage, no ack, no retry. Every subscriber gets every message, so 2 replicas process each event twice. A worker that is down or restarting means lost events. Keep Pub/Sub for the return leg (live notifications).',
    'go-stream': '<b>Streams + consumer group.</b> Entries are stored until a worker XACKs them. Each one goes to one replica (add replicas, divide the work). Un-acked entries are reclaimed and retried, and repeated failures go to <code>sim:dlq</code>. Delivery is at-least-once, so handlers must be idempotent.',
  }[p];
}

function renderTiles() {
  const r = currentRun();
  if (!r) return;
  $('#selHint').innerHTML = `${esc(r.id)} · ${pipeBadge(r.pipeline)} · ${esc(r.ingress)} via ${esc(EDGE_NAME[r.edge] ?? r.edge)} · ${fmt(r.work_ms)} ms I/O` + (r.cpu_iters ? ` · ${fmt(r.cpu_iters)} CPU rounds` : '') + (r.fail_rate ? ` · ${fmt(r.fail_rate * 100)}% fail` : '');
  const done = r.ok + r.failed;
  const lost = r.pipeline === 'go-pubsub' ? r.pubsub_dropped : 0;
  const L = r.latency_ms ?? {};
  $('#tiles').innerHTML = [
    ['Status', statusChip(r.status), `${fmt(r.elapsed_s, 1)} s elapsed`],
    ['Finished / sent', `${fmt(done)}<span class="muted" style="font-size:15px"> / ${fmt(r.published)}</span>`, `${fmt(r.ok)} ok · ${fmt(r.failed)} failed`],
    ['Throughput', `${fmt(r.throughput, 1)}`, 'events / s'],
    ['Latency p95', ms(L.p95), `p50 ${ms(L.p50)} · p99 ${ms(L.p99)}`],
    ['Processed twice', fmt(r.duplicates), r.duplicates ? 'duplicates: every subscriber got it' : 'no duplicates'],
    [r.pipeline === 'go-pubsub' ? 'Lost at publish' : 'Not finished yet', fmt(r.pipeline === 'go-pubsub' ? lost : r.missing),
      r.pipeline === 'go-pubsub' ? `${fmt(r.missing)} unaccounted` : `${fmt(r.retries)} retries so far`],
  ].map(([k, n, s]) => `<div class="tile"><div class="k">${k}</div><div class="n">${n}</div><div class="s">${s}</div></div>`).join('');
}

function renderRuns() {
  if (!snap?.runs?.length) { $('#runs').innerHTML = '<div class="empty">No runs yet</div>'; return; }
  const cur = currentRun();
  const rows = snap.runs.map((r) => {
    const done = r.ok + r.failed;
    const pct = r.count ? Math.min(100, (done / r.count) * 100) : 0;
    const L = r.latency_ms ?? {};
    return `<tr class="clickable ${r.id === cur?.id ? 'sel' : ''}" data-run="${esc(r.id)}">
      <td class="mono">${esc(r.id)}</td><td>${pipeBadge(r.pipeline)}</td><td>${esc(r.ingress)} · ${esc(EDGE_NAME[r.edge] ?? r.edge)}</td>
      <td class="num">${fmt(r.work_ms)}${r.cpu_iters ? ` + ${fmt(r.cpu_iters)}c` : ''}${r.fail_rate ? ` · ${fmt(r.fail_rate * 100)}%` : ''}</td>
      <td class="num">${fmt(r.published)}</td><td class="num">${fmt(r.ok)}</td><td class="num">${fmt(r.failed)}</td>
      <td class="num">${fmt(r.retries)}</td><td class="num">${fmt(r.duplicates)}</td>
      <td class="num">${fmt(r.throughput, 1)}</td><td class="num">${ms(L.p50)}</td><td class="num">${ms(L.p95)}</td><td class="num">${ms(L.p99)}</td>
      <td class="num">${fmt(r.elapsed_s, 1)} s</td>
      <td><div class="meter" data-tip="${esc(`${fmt(done)} of ${fmt(r.count)} finished (${fmt(pct, 1)}%)`)}"><span style="width:${pct}%;background:${PIPES[r.pipeline]?.color}"></span></div></td>
      <td>${statusChip(r.status)}</td></tr>`;
  }).join('');
  $('#runs').innerHTML = `<table><thead><tr><th>Run</th><th>Pipeline</th><th>Ingress · server</th><th class="num">ms · cpu · fail</th>
    <th class="num">Sent</th><th class="num">OK</th><th class="num">Failed</th><th class="num">Retries</th><th class="num">Dupes</th>
    <th class="num">ev/s</th><th class="num">p50</th><th class="num">p95</th><th class="num">p99</th><th class="num">Elapsed</th><th>Progress</th><th>Status</th></tr></thead><tbody>${rows}</tbody></table>`;
}
$('#runs').addEventListener('click', (e) => {
  const tr = e.target.closest('tr[data-run]'); if (!tr) return;
  selectedRun = tr.dataset.run; render();
});

function renderWorkers() {
  const ws = snap?.workers ?? [];
  if (!ws.length) { $('#workers').innerHTML = '<div class="empty">Waiting for heartbeats…</div>'; $('#compare').innerHTML = ''; return; }
  const group = (kind) => {
    const list = workersOf(kind);
    const rss = list.reduce((a, w) => a + (w.rss_mb ?? 0), 0);
    const slots = list.reduce((a, w) => a + (w.concurrency ?? 0), 0);
    return { n: list.length, rss, slots, per: slots ? rss / slots : null };
  };
  const php = group('php'), go = group('go');
  const tile = (label, g) => `<div class="tile"><div class="k">${label}</div>
    <div class="n">${g.per == null ? '–' : (g.per < 1 ? fmt(g.per * 1024) + ' KB' : fmt(g.per, 1) + ' MB')}</div>
    <div class="s">memory per concurrent slot<br>${fmt(g.rss, 0)} MB RSS / ${fmt(g.slots)} slots · ${g.n} proc</div></div>`;
  $('#compare').innerHTML = tile('PHP queue:work', php) + tile('Go worker', go);
  $('#workers').innerHTML = ws.map((w) => {
    const busy = w.concurrency ? (w.inflight / w.concurrency) * 100 : 0;
    return `<div class="wk"><div class="name">${esc(w.worker)}</div>
      <div class="kv"><span>${w.kind === 'go' ? 'Go' : 'PHP'} · ${esc((w.modes ?? []).join(', '))}</span></div>
      <div class="kv"><span>RSS</span><b>${fmt(w.rss_mb, 1)} MB</b></div>
      <div class="kv"><span>busy</span><b>${fmt(w.inflight)} / ${fmt(w.concurrency)}</b></div>
      <div class="meter" style="margin:3px 0" data-tip="${esc(`${w.worker}: ${w.inflight} of ${w.concurrency} slots busy`)}"><span style="width:${busy}%;background:var(--accent)"></span></div>
      <div class="kv"><span>done</span><b>${fmt(w.processed)}</b></div>
      ${w.goroutines ? `<div class="kv"><span>goroutines</span><b>${fmt(w.goroutines)}</b></div>` : ''}
      <div class="kv"><span>seen</span><b>${fmt(w.age_s, 0)} s ago</b></div></div>`;
  }).join('');
}

function renderRedis() {
  const r = snap?.redis; if (!r) return;
  $('#redis').innerHTML = `
    <div class="sec">${pipeBadge('laravel')}</div>
    <span>queued in <code>queues:simulation</code></span><b>${fmt(r.laravel_queued)}</b>
    <span>reserved (running)</span><b>${fmt(r.laravel_running)}</b>
    <span>delayed (retry backoff)</span><b>${fmt(r.laravel_delayed)}</b>
    <div class="sec">${pipeBadge('go-pubsub')}</div>
    <span>subscribers on <code>sim:pubsub</code></span><b>${fmt(r.pubsub_subscribers)}</b>
    <span>messages stored</span><b>0, always</b>
    <div class="sec">${pipeBadge('go-stream')}</div>
    <span>unacked in <code>sim:stream</code></span><b>${fmt(r.stream_len)}</b>
    <span>delivered, not acked (PEL)</span><b>${fmt(r.stream_pending)}</b>
    <span>dead letters <code>sim:dlq</code></span><b>${fmt(r.dlq_len)}</b>`;
}

function renderRecent() {
  const rows = (snap?.recent ?? []).map((e) => `<tr><td class="mono">…${esc(e.id)}</td><td>${pipeBadge(e.pipeline)}</td>
    <td class="mono">${esc(e.worker)}</td><td>${statusChip(e.status)}</td><td class="num">#${e.attempt}</td><td class="num">${ms(e.e2e_ms)}</td></tr>`).join('');
  $('#recent').innerHTML = rows
    ? `<table><thead><tr><th>Event</th><th>Pipeline</th><th>Worker</th><th>Status</th><th class="num">Try</th><th class="num">E2E</th></tr></thead><tbody>${rows}</tbody></table>`
    : '<div class="empty">–</div>';
}

/* ---------- charts (thin marks, 2px gaps, rounded data-ends, hover tooltips) ---------- */
function barPath(x, y, w, h, r) {
  r = Math.min(r, w / 2, h);
  return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
}
function niceMax(v) { if (v <= 0) return 1; const p = 10 ** Math.floor(Math.log10(v)); return Math.ceil(v / p) * p; }

function renderTimeline() {
  const r = currentRun();
  const el = $('#chartTimeline');
  if (!r || !r.timeline?.length) { el.innerHTML = '<div class="empty">No finished events yet</div>'; return; }
  const data = r.timeline, W = 600, H = 190, L = 40, B = 22, T = 8, R = 6;
  const max = niceMax(Math.max(...data)), pw = W - L - R, ph = H - T - B;
  const slot = pw / Math.max(data.length, 8), bw = Math.max(2, slot - 2);
  const y = (v) => T + ph - (v / max) * ph;
  const color = PIPES[r.pipeline]?.color;
  const start = Math.max(0, Math.round(r.elapsed_s) - data.length);
  let g = '';
  for (const t of [0, max / 2, max]) g += `<line x1="${L}" x2="${W - R}" y1="${y(t)}" y2="${y(t)}" stroke="var(--grid)"/><text x="${L - 6}" y="${y(t) + 4}" text-anchor="end">${fmt(t)}</text>`;
  g += `<line x1="${L}" x2="${W - R}" y1="${T + ph}" y2="${T + ph}" stroke="var(--axis)"/>`;
  data.forEach((v, i) => {
    const x = L + i * slot + 1;
    if (v > 0) g += `<path d="${barPath(x, y(v), bw, T + ph - y(v), 4)}" fill="${color}"/>`;
    g += `<rect x="${L + i * slot}" y="${T}" width="${slot}" height="${ph}" fill="transparent" data-tip="${esc(`second ${i}: ${fmt(v)} events finished`)}"/>`;
  });
  g += `<text x="${L}" y="${H - 4}">0 s</text>`;
  if (data.length > 1) g += `<text x="${L + (data.length - 1) * slot + slot / 2}" y="${H - 4}" text-anchor="middle">${data.length - 1} s</text>`;
  el.innerHTML = `<div class="legend">${pipeBadge(r.pipeline)}<span>run ${esc(r.id)} · avg ${fmt(r.throughput, 1)} ev/s</span></div><svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="Events finished per second">${g}</svg>`;
}

function renderByWorker() {
  const r = currentRun();
  const el = $('#chartWorkers');
  const entries = Object.entries(r?.by_worker ?? {});
  if (!entries.length) { el.innerHTML = '<div class="empty">No finished events yet</div>'; return; }
  const total = entries.reduce((a, [, v]) => a + v, 0);
  const W = 600, rowH = 26, L = 120, R = 70, H = entries.length * rowH + 6;
  const max = Math.max(...entries.map(([, v]) => v), r.published || 0);
  const color = PIPES[r.pipeline]?.color;
  let g = '';
  entries.forEach(([name, v], i) => {
    const y = 3 + i * rowH, w = Math.max(2, ((W - L - R) * v) / max);
    g += `<text x="${L - 8}" y="${y + 16}" text-anchor="end" style="font-family:var(--mono)">${esc(name)}</text>`;
    g += `<path d="M${L},${y + 5}H${L + w - 4}Q${L + w},${y + 5} ${L + w},${y + 9}V${y + 17}Q${L + w},${y + 21} ${L + w - 4},${y + 21}H${L}Z" fill="${color}"/>`;
    g += `<text x="${L + w + 6}" y="${y + 16}" style="fill:var(--ink)">${fmt(v)}</text>`;
    g += `<rect x="0" y="${y}" width="${W}" height="${rowH}" fill="transparent" data-tip="${esc(`${name}: ${fmt(v)} events (${fmt((v / total) * 100, 1)}% of the handling)`)}"/>`;
  });
  g += `<line x1="${L}" x2="${L}" y1="0" y2="${H}" stroke="var(--axis)"/>`;
  const note = r.duplicates
    ? `<b>${fmt(total)}</b> handlings for <b>${fmt(r.published)}</b> events: every subscriber processed every event.`
    : `<b>${fmt(total)}</b> handlings for <b>${fmt(r.published)}</b> events, split across ${entries.length} worker(s).`;
  el.innerHTML = `<div class="legend">${pipeBadge(r.pipeline)}<span>${note}</span></div><svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="Events handled per worker">${g}</svg>`;
}

/* ---------- tooltip (survives re-renders) ---------- */
const tip = $('#tip'); let mouse = null;
function showTip(target, x, y) {
  const t = target?.closest?.('[data-tip]');
  if (!t) { tip.style.display = 'none'; return; }
  tip.textContent = t.dataset.tip; tip.style.display = 'block';
  tip.style.left = Math.min(x + 14, innerWidth - tip.offsetWidth - 8) + 'px'; tip.style.top = (y + 14) + 'px';
}
document.addEventListener('mousemove', (e) => { mouse = [e.clientX, e.clientY]; showTip(e.target, e.clientX, e.clientY); });
document.addEventListener('mouseleave', () => { mouse = null; tip.style.display = 'none'; });
function refreshTip() { if (mouse) showTip(document.elementFromPoint(...mouse), ...mouse); }

/* ---------- experiments ---------- */
const EXPERIMENTS = [
  { title: '1 · Is Go faster for I/O-bound work?', claim: '4 PHP workers × 1 job vs 2 Go replicas × 100 goroutines, each event waiting 200 ms.',
    steps: ['Load, then Start with pipeline A.', 'Switch to C, Start again.', 'Compare ev/s and p95. Then check "memory per concurrent slot".'],
    set: { pipeline: 'laravel', count: 400, work_ms: 200, cpu_iters: 0, fail_pct: 0, ingress: 'burst' } },
  { title: '2 · Pub/Sub does not load-balance', claim: 'With 2 Go replicas subscribed, how many times is each event processed?',
    steps: ['Load and Start (pipeline B).', 'Look at "Processed twice" and "Who did the work".', 'Run the same on C: each event goes to one replica.'],
    set: { pipeline: 'go-pubsub', count: 500, work_ms: 50, cpu_iters: 0, fail_pct: 0, ingress: 'burst' } },
  { title: '3 · Worker down: lost vs. waiting', claim: 'What happens to events published while no Go worker runs?',
    steps: ['In a terminal: <code>docker compose stop go-worker</code>', 'Start a run on B, then one on C.', 'B: "Lost at publish". C: entries wait in sim:stream.', '<code>docker compose start go-worker</code>: C drains, B never recovers.'],
    set: { pipeline: 'go-pubsub', count: 200, work_ms: 20, cpu_iters: 0, fail_pct: 0, ingress: 'burst' } },
  { title: '4 · Retries and dead letters', claim: '30% of attempts fail. Expect ≈ 300 × (0.3 + 0.09) = 117 retries and ≈ 300 × 0.3³ ≈ 8 dead letters.',
    steps: ['Load and Start on C, then on A.', 'Watch Retries, Failed and sim:dlq.', 'Retries land ~5 s later (backoff / claim idle), so p99 jumps.'],
    set: { pipeline: 'go-stream', count: 300, work_ms: 20, cpu_iters: 0, fail_pct: 30, ingress: 'burst' } },
  { title: '5 · CPU-bound: the gap narrows', claim: 'No I/O wait, only hashing. Goroutines can\'t sleep through this; it is cores vs cores.',
    steps: ['Load and Start on A, then on C.', 'Compare with experiment 1: Go still wins, by far less.', 'This box has 4 CPUs shared by every container.'],
    set: { pipeline: 'laravel', count: 400, work_ms: 0, cpu_iters: 20000, fail_pct: 0, ingress: 'burst' } },
  { title: '6 · Waiting for the reply holds a worker', claim: 'request → Laravel waits → Go → reply. Octane has 16 workers: at 200 ms per event the cap is 16 / 0.2 s = 80 req/s.',
    steps: ['Terminal: <code>docker compose run --rm loadgen -pipeline go-stream -n 800 -c 64 -work-ms 200 -sync</code>', 'Same without <code>-sync</code> (202 Accepted).', 'Compare req/s: the Go workers were never the limit.'],
    set: { pipeline: 'go-stream', count: 60, work_ms: 200, cpu_iters: 0, fail_pct: 0, ingress: 'http-sync' } },
  { title: '7 · Octane vs PHP-FPM at the HTTP edge', claim: 'Both have 16 workers. FPM boots Laravel on every request; Octane boots it once per worker. Which limits does that remove, and which does it keep?',
    steps: ['<code>docker compose run --rm loadgen -n 5000 -c 64 -work-ms 50</code> (Octane), then the same with <code>-via fpm</code>.', 'Repeat both with <code>-n 800 -work-ms 200 -sync</code>.', 'Async: Octane is faster per request. Sync: both stall at about 16 ÷ 0.2 s = 80 req/s, because an Octane worker also blocks while it waits.'],
    set: { pipeline: 'go-stream', count: 300, work_ms: 50, cpu_iters: 0, fail_pct: 0, ingress: 'http', edge: 'fpm' } },
];
$('#experiments').innerHTML = EXPERIMENTS.map((x, i) => `<div class="card"><h3>${esc(x.title)}</h3><p>${esc(x.claim)}</p>
  <ol>${x.steps.map((s) => `<li>${s}</li>`).join('')}</ol><button type="button" data-exp="${i}">Load into form</button></div>`).join('');
$('#experiments').addEventListener('click', (e) => {
  const b = e.target.closest('[data-exp]'); if (!b) return;
  const s = EXPERIMENTS[+b.dataset.exp].set;
  form.querySelector(`[name=pipeline][value="${s.pipeline}"]`).checked = true;
  for (const k of ['count', 'work_ms', 'cpu_iters', 'fail_pct', 'ingress']) form.elements[k].value = s[k];
  form.elements.edge.value = s.edge ?? 'octane';
  updateCmd(); window.scrollTo({ top: 0, behavior: 'smooth' });
});

updateCmd();
</script>
</body>
</html>
