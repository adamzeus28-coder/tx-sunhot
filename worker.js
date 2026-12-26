/**
 * ============================================================
 *  SUNHOT — Tài Xỉu API (Cloudflare Worker, 1 file, zero deps)
 *  Owner: @cskhzeuss9
 *  Mật khẩu admin mặc định: memayngonlam@123 (override qua ADMIN_PASSWORD / ADMIN_KEY)
 *  KV Binding: TX_KV (hoặc KEYS_KV / ZEUSS_KV)
 * ============================================================
 */

/**
 * ============================================================
 *  SUNHOT — Tài Xỉu API (Cloudflare Worker, 1 file, zero deps) v3 + Token Auth & Admin Panel
 *  Nguồn: web.sunhot1.win · acc cdmmsunhot · bàn Tài Xỉu #4225xxx
 *
 *  Cấu hình trên Cloudflare Worker (Secrets / Vars):
 *    ADMIN_PASSWORD : mật khẩu admin vào /admin/taotoken (mặc định nếu chưa set: "memayngonlam@123")
 *    KV Binding     : TX_KV (hoặc KEYS_KV / ZEUSS_KV)
 * ============================================================
 */

const CFG = {
  API: 'https://api.caithiaxaonam.fun',
  WS: 'wss://api.caithiaxaonam.fun/ws/mini',
  WS_HTTP: 'https://api.caithiaxaonam.fun/ws/mini',
  ORIGIN: 'https://web.sunhot1.win',
  CALLBACK: 'https://web.sunhot1.win/callback.html',
  BRAND: 'sun.win',
  CLIENT_ID: 'sun.win',
  PLATFORM_ID: 5,
  USER: 'cdmmsunhot',
  PASS: 'Huykhang@123',
};

const MAX_HIST = 1500;          // giữ tối đa bao nhiêu kỳ trong bộ nhớ
const SNAP_TTL = 20 * 1000;     // snapshot còn tươi trong bao lâu thì khỏi đồng bộ lại
const SYNC_BUDGET = 14000;      // thời gian tối đa 1 request bỏ ra để đồng bộ
const KV_TOKENS_KEY = 'sh:tokens';

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,POST,DELETE,OPTIONS',
  'Access-Control-Allow-Headers': '*',
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
};

const HTML_HEADERS = {
  'Content-Type': 'text/html; charset=utf-8',
  'Cache-Control': 'no-store',
};

/* ---------------------------- state ---------------------------- */
const S = () => (globalThis.__TX_SH_UNIFIED_SH_UNIFIED ??= {
  ws: null, transport: null, connecting: null,
  token: null, tokenAt: 0, info: null,
  hist: new Map(), sid: null, rmT: 0, gS: null, diceLive: null, lastResult: null, bets: null,
  connected: false, frames: 0, lastMsg: 0, lastErr: null, lastSnap: 0, polls: 0,
  steps: [], waiters: [], reqId: null,
  // Token store (RAM cache + KV sync)
  tokens: {},
  tokensHydrated: false,
  tokensDirty: false,
  lastTokenFlushAt: 0,
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function getKv(env) {
  return (env && (env.TX_KV || env.KEYS_KV || env.ZEUSS_KV)) || null;
}

function getAdminPass(env) {
  return (env && (env.ADMIN_PASSWORD || env.ADMIN_KEY)) || 'memayngonlam@123';
}

function logStep(name, ok, extra) {
  const s = S();
  s.steps.push({ t: new Date().toISOString(), name, ok: !!ok, extra: extra === undefined ? null : extra });
  if (s.steps.length > 40) s.steps.splice(0, s.steps.length - 40);
}

/* -------------------------- token auth ------------------------- */
async function hydrateTokens(env) {
  const s = S();
  if (s.tokensHydrated) return;
  const kv = getKv(env);
  if (kv) {
    try {
      const saved = await kv.get(KV_TOKENS_KEY, { type: 'json' });
      if (saved && typeof saved === 'object') s.tokens = saved;
    } catch (_) {}
  }
  s.tokensHydrated = true;
}

async function flushTokens(env, force = false) {
  const s = S();
  const kv = getKv(env);
  if (!kv || (!force && !s.tokensDirty)) return;
  try {
    await kv.put(KV_TOKENS_KEY, JSON.stringify(s.tokens));
    s.tokensDirty = false;
    s.lastTokenFlushAt = Date.now();
  } catch (_) {}
}

function genToken(prefix = 'SH_') {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnpqrstuvwxyz23456789';
  const buf = new Uint8Array(20);
  crypto.getRandomValues(buf);
  let out = prefix;
  for (let i = 0; i < buf.length; i++) out += chars[buf[i] % chars.length];
  return out;
}

function parseRouteAndToken(url, request) {
  let pathname = ('/' + url.pathname.replace(/^\/+|\/+$/g, '')).toLowerCase();
  if (pathname === '//') pathname = '/';
  let token = '';

  const m = pathname.match(/^(\/[^/]+(?:\/[^/]+)?)\/token=([^/]+)$/i);
  if (m) {
    pathname = m[1];
    token = decodeURIComponent(m[2]).trim();
  } else {
    token = (
      url.searchParams.get('token') ||
      request.headers.get('x-api-token') ||
      request.headers.get('authorization')?.replace(/^Bearer\s+/i, '') ||
      ''
    ).trim();
  }

  return { pathname, token };
}

async function verifyUserToken(token, env, ctx) {
  if (!token) {
    return { ok: false, status: 401, error: 'Vui lòng xác minh token để truy cập!' };
  }
  await hydrateTokens(env);
  const s = S();
  const rec = s.tokens[token];
  if (!rec) {
    return { ok: false, status: 403, error: 'Vui lòng xác minh token để truy cập!' };
  }
  if (rec.revoked) {
    return { ok: false, status: 403, error: 'Token đã bị admin thu hồi!' };
  }
  const now = Date.now();
  if (rec.expiresAt && now > rec.expiresAt) {
    return { ok: false, status: 403, error: 'Token đã hết hạn!' };
  }
  if (rec.limit > 0 && rec.used >= rec.limit) {
    return { ok: false, status: 429, error: 'Token đã hết lượt truy cập!' };
  }

  rec.used = (rec.used || 0) + 1;
  rec.lastUsedAt = now;
  s.tokensDirty = true;

  if ((rec.limit > 0 && rec.used >= rec.limit) || now - s.lastTokenFlushAt > 5000) {
    const p = flushTokens(env, true);
    if (ctx && typeof ctx.waitUntil === 'function') ctx.waitUntil(p);
  }

  return { ok: true, rec };
}

function adminHtml() {
  return `<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Admin - Tạo Token API SUNHOT</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif}
  body{margin:0;padding:24px;background:#0f172a;color:#e2e8f0}
  .wrap{max-width:860px;margin:0 auto}
  .card{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:20px;margin-bottom:18px}
  h1{margin:0 0 6px;font-size:20px;color:#38bdf8}
  p.sub{margin:0 0 16px;color:#94a3b8;font-size:13px}
  label{display:block;font-size:13px;color:#cbd5e1;margin:10px 0 4px}
  input,select{width:100%;padding:10px 12px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#f8fafc;font-size:14px}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px}
  button{margin-top:14px;padding:10px 16px;border:0;border-radius:8px;background:#0284c7;color:#fff;font-weight:600;cursor:pointer;font-size:14px}
  button:hover{background:#0369a1}
  button.danger{background:#dc2626;padding:6px 10px;font-size:12px;margin:0}
  button.copy{background:#334155;padding:6px 10px;font-size:12px;margin:0 6px 0 0}
  .out{margin-top:14px;padding:12px;border-radius:8px;background:#0f172a;border:1px solid #334155;font-size:13px;word-break:break-all;display:none}
  table{width:100%;border-collapse:collapse;font-size:13px;margin-top:10px}
  th,td{padding:8px;border-bottom:1px solid #334155;text-align:left}
  th{color:#94a3b8;font-weight:600}
  .badge{padding:2px 8px;border-radius:999px;font-size:11px;font-weight:600}
  .ok{background:#065f46;color:#6ee7b7}
  .exp{background:#7f1d1d;color:#fca5a5}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <h1>Admin Tạo Token - SUNHOT API</h1>
    <p class="sub">Người dùng truy cập bằng <code>/predict/token=TOKEN</code> hoặc <code>/history/token=TOKEN</code></p>

    <label>Mật khẩu Admin</label>
    <input id="pass" type="password" placeholder="Nhập ADMIN_PASSWORD">

    <div class="grid">
      <div>
        <label>Tên / Ghi chú</label>
        <input id="note" type="text" placeholder="vd: khach_A">
      </div>
      <div>
        <label>Giới hạn lượt (0 = không giới hạn)</label>
        <input id="limit" type="number" min="0" value="100">
      </div>
      <div>
        <label>Thời gian hết hạn (0 = vĩnh viễn)</label>
        <input id="expVal" type="number" min="0" value="24">
      </div>
      <div>
        <label>Đơn vị thời gian</label>
        <select id="expUnit">
          <option value="60000">Phút</option>
          <option value="3600000" selected>Giờ</option>
          <option value="86400000">Ngày</option>
        </select>
      </div>
    </div>

    <label>Token tùy chỉnh (để trống = tự random)</label>
    <input id="customToken" type="text" placeholder="Để trống để hệ thống tự tạo">

    <button onclick="createToken()">+ Tạo Token</button>
    <button style="background:#334155;margin-left:8px" onclick="loadTokens()">Tải danh sách</button>

    <div id="out" class="out"></div>
  </div>

  <div class="card">
    <h1 style="font-size:16px">Danh sách Token đã tạo</h1>
    <div id="listWrap"><p class="sub">Nhập mật khẩu Admin và bấm "Tải danh sách".</p></div>
  </div>
</div>

<script>
const origin = location.origin;
async function createToken(){
  const pass = document.getElementById('pass').value.trim();
  const note = document.getElementById('note').value.trim();
  const limit = Number(document.getElementById('limit').value || 0);
  const expVal = Number(document.getElementById('expVal').value || 0);
  const expUnit = Number(document.getElementById('expUnit').value || 3600000);
  const customToken = document.getElementById('customToken').value.trim();
  const ttlMs = expVal > 0 ? expVal * expUnit : 0;

  const res = await fetch('/admin/api/create', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'x-admin-password': pass },
    body: JSON.stringify({ note, limit, ttlMs, customToken })
  });
  const data = await res.json();
  const out = document.getElementById('out');
  out.style.display = 'block';
  if (!data.ok) {
    out.innerHTML = '<span style="color:#f87171">Lỗi: ' + (data.error || 'unknown') + '</span>';
    return;
  }
  const t = data.token;
  out.innerHTML =
    '<div><b>Token:</b> <code>' + t + '</code></div>' +
    '<div><b>Predict:</b> <code>' + origin + '/predict/token=' + encodeURIComponent(t) + '</code></div>' +
    '<div><b>History:</b> <code>' + origin + '/history/token=' + encodeURIComponent(t) + '</code></div>' +
    '<div><b>Hết hạn:</b> ' + (data.record.expiresAt ? new Date(data.record.expiresAt).toLocaleString('vi-VN') : 'Vĩnh viễn') + ' • <b>Giới hạn:</b> ' + (data.record.limit || '∞') + ' lượt</div>';
  loadTokens();
}

async function loadTokens(){
  const pass = document.getElementById('pass').value.trim();
  const res = await fetch('/admin/api/list', { headers: { 'x-admin-password': pass } });
  const data = await res.json();
  const wrap = document.getElementById('listWrap');
  if (!data.ok) {
    wrap.innerHTML = '<p style="color:#f87171">Lỗi: ' + (data.error || 'unknown') + '</p>';
    return;
  }
  const entries = Object.entries(data.tokens || {});
  if (!entries.length) {
    wrap.innerHTML = '<p class="sub">Chưa có token nào.</p>';
    return;
  }
  let html = '<table><tr><th>Token</th><th>Ghi chú</th><th>Lượt</th><th>Hết hạn</th><th>Trạng thái</th><th></th></tr>';
  const now = Date.now();
  for (const [k, r] of entries) {
    const expired = r.expiresAt && now > r.expiresAt;
    const exhausted = r.limit > 0 && r.used >= r.limit;
    const bad = r.revoked || expired || exhausted;
    const st = r.revoked ? 'Thu hồi' : expired ? 'Hết hạn' : exhausted ? 'Hết lượt' : 'Hoạt động';
    html += '<tr>' +
      '<td><code>' + k + '</code></td>' +
      '<td>' + (r.note || '-') + '</td>' +
      '<td>' + (r.used || 0) + ' / ' + (r.limit || '∞') + '</td>' +
      '<td>' + (r.expiresAt ? new Date(r.expiresAt).toLocaleString('vi-VN') : 'Vĩnh viễn') + '</td>' +
      '<td><span class="badge ' + (bad ? 'exp' : 'ok') + '">' + st + '</span></td>' +
      '<td><button class="copy" onclick="navigator.clipboard.writeText(\\'' + k + '\\')">Copy</button>' +
      '<button class="danger" onclick="delToken(\\'' + k + '\\')">Xóa</button></td>' +
      '</tr>';
  }
  html += '</table>';
  wrap.innerHTML = html;
}

async function delToken(token){
  const pass = document.getElementById('pass').value.trim();
  await fetch('/admin/api/delete?token=' + encodeURIComponent(token), {
    method: 'DELETE',
    headers: { 'x-admin-password': pass }
  });
  loadTokens();
}
</script>
</body>
</html>`;
}

/* -------------------------- helpers --------------------------- */
function randStr(n) {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
  const buf = new Uint8Array(n);
  crypto.getRandomValues(buf);
  let out = '';
  for (let i = 0; i < n; i++) out += alphabet[buf[i] % alphabet.length];
  return out;
}

function b64url(bytes) {
  let bin = '';
  const arr = new Uint8Array(bytes);
  for (let i = 0; i < arr.length; i++) bin += String.fromCharCode(arr[i]);
  return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function b64(str) {
  const bytes = new TextEncoder().encode(str);
  let bin = '';
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin);
}

function uid() {
  return `${randStr(8)}-${randStr(4)}-${randStr(4)}-${randStr(4)}-${randStr(12)}`;
}

/* ---------------------------- login ---------------------------- */
async function loginToken(cfg) {
  const verifier = randStr(43);
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier));
  const challenge = b64url(digest);
  const nonce = randStr(32);
  const ts = Date.now();

  const raw = {
    type: 'login',
    username: cfg.USER,
    password: cfg.PASS,
    brand: cfg.BRAND,
    deviceId: randStr(20),
    platformId: cfg.PLATFORM_ID,
    timestamp: ts,
    sid: `${ts}_${uid()}`,
    codeChallenge: challenge,
    clientId: cfg.CLIENT_ID,
    redirectUri: cfg.CALLBACK,
    origin: cfg.ORIGIN,
    nonce,
  };

  const authUrl = `${cfg.API}/api/auth/authorize?raw=${encodeURIComponent(b64(JSON.stringify(raw)))}`;
  const r1 = await fetch(authUrl, {
    redirect: 'manual',
    headers: { Origin: cfg.ORIGIN, 'User-Agent': 'Mozilla/5.0', Accept: 'text/html,*/*' },
  });
  const loc = r1.headers.get('location') || r1.headers.get('Location') || '';
  if (!/code=/.test(loc)) {
    let body = '';
    try { body = (await r1.text()).slice(0, 160); } catch {}
    throw new Error(`authorize fail (status ${r1.status}): ${body || loc || 'no code'}`);
  }
  const code = loc.split('code=')[1].split('&')[0];

  const r2 = await fetch(`${cfg.API}/api/auth/token`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Origin: cfg.ORIGIN, 'User-Agent': 'Mozilla/5.0' },
    body: JSON.stringify({ code, code_verifier: verifier, nonce }),
  });
  let j;
  try { j = await r2.json(); } catch { throw new Error('token: bad json'); }
  let d = (j && j.data) || {};
  if (d && d.data && typeof d.data === 'object') d = d.data;
  if (!d || !d.wsToken) throw new Error('login fail: ' + JSON.stringify(j).slice(0, 160));

  const s = S();
  s.token = d.wsToken;
  s.tokenAt = Date.now();
  s.info = d.info;
  logStep('login', true);
  return d;
}

/* --------------------------- ingest ---------------------------- */
const isBao = (d1, d2, d3) => d1 === d2 && d2 === d3;
const totalOf = (d1, d2, d3) => d1 + d2 + d3;
const resultOf = (d1, d2, d3) => {
  if (isBao(d1, d2, d3)) return 'BÃO';
  return totalOf(d1, d2, d3) >= 11 ? 'TÀI' : 'XỈU';
};

function addRound(d1, d2, d3, sid) {
  const s = S();
  sid = Number(sid); d1 = Number(d1); d2 = Number(d2); d3 = Number(d3);
  if (!sid || !d1 || !d2 || !d3) return;
  s.hist.set(sid, { sid, d1, d2, d3 });
}

function ingest(o) {
  const s = S();
  s.frames++;
  s.lastMsg = Date.now();
  const cmd = Number(o.cmd);

  if (Array.isArray(o.htr)) for (const r of o.htr) addRound(r.d1, r.d2, r.d3, r.sid);
  if (o.d1 && o.d2 && o.d3 && o.sid && cmd !== 1003 && cmd !== 1004) addRound(o.d1, o.d2, o.d3, o.sid);

  if (cmd === 1002) {
    if (o.sid) s.sid = Number(o.sid);
    s.diceLive = null; s.rmT = 0; s.gS = 1;
  } else if (cmd === 1008) {
    if (o.sid) s.sid = Number(o.sid);
    if (Array.isArray(o.gi)) s.bets = o.gi;
    s.gS = 1;
  } else if (cmd === 1003) {
    s.diceLive = { d1: Number(o.d1), d2: Number(o.d2), d3: Number(o.d3) };
    s.gS = 3;
  } else if (cmd === 1004) {
    const d = (o.d1 && o.d2 && o.d3)
      ? { d1: Number(o.d1), d2: Number(o.d2), d3: Number(o.d3) }
      : s.diceLive;
    if (d && d.d1 && d.d2 && d.d3) {
      const sid = Number(o.sid || s.sid);
      if (sid) { addRound(d.d1, d.d2, d.d3, sid); s.lastResult = { sid, ...d }; }
    }
    s.gS = 4;
    s.diceLive = null;
  } else if (cmd === 1005 && o.sid != null) {
    s.sid = Number(o.sid);
  } else if (o.sid != null && cmd !== 1003 && cmd !== 1004) {
    s.sid = Number(o.sid);
  }

  if (o.rmT != null) s.rmT = Number(o.rmT);
  if (o.gS != null) s.gS = o.gS;

  if (cmd === 1005 || Array.isArray(o.htr)) {
    s.lastSnap = Date.now();
    const waiters = s.waiters.splice(0, s.waiters.length);
    for (const w of waiters) { try { w(); } catch {} }
  }

  if (s.hist.size > MAX_HIST) {
    const keys = [...s.hist.keys()].sort((a, b) => a - b);
    for (const k of keys.slice(0, s.hist.size - MAX_HIST)) s.hist.delete(k);
  }
}

function histArr() {
  return [...S().hist.values()].sort((a, b) => a.sid - b.sid);
}

function shape(r) {
  const { d1, d2, d3, sid } = r;
  const total = totalOf(d1, d2, d3);
  const res = resultOf(d1, d2, d3);
  return {
    phien: sid,
    xuc_xac: [d1, d2, d3],
    tong: total,
    ket_qua: res,
    tai_xiu: res === 'BÃO' ? (total >= 11 ? 'TÀI' : 'XỈU') : res,
    chan_le: total % 2 === 0 ? 'CHẴN' : 'LẺ',
    bao: res === 'BÃO',
  };
}

/* --------------------------- predict --------------------------- */
const sideOf = (r) => (totalOf(r.d1, r.d2, r.d3) >= 11 ? 'T' : 'X');

function streakInfo(seq) {
  const n = seq.length, last = seq[n - 1];
  let L = 1;
  for (let i = n - 2; i >= 0 && seq[i] === last; i--) L++;
  return { side: last, len: L };
}
function patternProb(seq, k) {
  const n = seq.length;
  if (n < k + 4) return null;
  const j = seq.join('');
  const tail = j.slice(n - k);
  let hitT = 0, tot = 0;
  for (let i = k; i < n; i++) {
    if (j.slice(i - k, i) === tail) { tot++; if (j.charCodeAt(i) === 84) hitT++; }
  }
  if (!tot) return null;
  return { p: (hitT + 1) / (tot + 2), n: tot, k, tail };
}
function markovProb(seq) {
  const n = seq.length, last = seq[n - 1];
  let hitT = 0, tot = 0;
  for (let i = 1; i < n; i++) if (seq[i - 1] === last) { tot++; if (seq[i] === 'T') hitT++; }
  if (tot < 6) return null;
  return { p: (hitT + 1) / (tot + 2), n: tot };
}
function lagProb(seq, lag) {
  const n = seq.length;
  let hitT = 0, tot = 0;
  for (let i = lag; i < n; i++) if (seq[i - lag] === seq[n - 1]) { tot++; if (seq[i] === 'T') hitT++; }
  if (tot < 6) return null;
  return { p: (hitT + 1) / (tot + 2), n: tot };
}

function predict() {
  const rounds = histArr();
  const s = S();
  if (rounds.length < 12) return null;

  const seq = rounds.map(sideOf);
  const n = seq.length;

  let wsum = 0, psum = 0;
  const signals = [];
  const add = (p, w, name) => {
    if (p == null) return;
    signals.push({ n: name, p: +p.toFixed(3), w });
    wsum += w; psum += p * w;
  };

  const st = streakInfo(seq);
  const wK = { 6: 3.0, 5: 2.4, 4: 1.9, 3: 1.4, 2: 1.0 };
  let best = null;
  for (let k = 6; k >= 2; k--) {
    const m = patternProb(seq, k);
    if (m && m.n >= 2) {
      const w = wK[k] * Math.min(1 + Math.log(m.n) / 2, 2.2);
      add(m.p, w, `pattern${k}:${m.tail}`);
      if (!best || m.n * k > best.n * best.k) best = m;
    }
  }
  const mk = markovProb(seq);
  if (mk) add(mk.p, 3.0, 'markov1');
  for (let lg = 1; lg <= 4; lg++) {
    const lp = lagProb(seq, lg);
    if (lp) add(lp.p, lg === 1 ? 2.2 : 1.1, `lag${lg}`);
  }
  const last20 = seq.slice(-20);
  const t20 = last20.filter((x) => x === 'T').length;
  add(0.5 - (t20 / last20.length - 0.5) * 0.3, 1.2, 'momentum20');
  if (st.len >= 3) {
    add(st.side === 'T' ? 0.5 + Math.min(st.len, 8) * 0.022 : 0.5 - Math.min(st.len, 8) * 0.022, 2.4, 'streak');
  }
  if (!wsum) return null;

  let pT = psum / wsum;
  pT = Math.max(0.18, Math.min(0.82, pT));
  const pick = pT >= 0.5 ? 'T' : 'X';
  const edge = Math.abs(pT - 0.5) * 2;
  let conf = 50 + edge * 42;
  conf *= 0.82 + 0.18 * Math.min(n / 120, 1);
  conf = Math.max(51, Math.min(89, Math.round(conf)));

  const cau =
    st.len >= 3 ? `bệt ${st.side === 'T' ? 'TÀI' : 'XỈU'} ${st.len} tay`
    : (best ? `cầu khớp mẫu ${best.tail} (${best.n} lần)` : `${st.len} tay ${st.side === 'T' ? 'TÀI' : 'XỈU'}`);

  return {
    phien_tiep_theo: openSid(),
    du_doan: pick === 'T' ? 'TÀI' : 'XỈU',
    do_tin_cay: conf,
    cau_: cau,
    phien_dang_mo: openSid(),
    giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
    trang_thai_ban: ({ 1: 'MO_CUOC', 2: 'KHOA_CUOC', 3: 'LAC', 4: 'TRA_KET_QUA' })[s.gS] || null,
    ky_gan_nhat: shape(rounds[rounds.length - 1]),
    chi_tiet: {
      xac_suat_tai: Math.round(pT * 100),
      xac_suat_xiu: Math.round(100 - pT * 100),
      bet: st.len,
      bet_side: st.side === 'T' ? 'TÀI' : 'XỈU',
      mau_khop: best ? best.tail : null,
      so_lan_khop: best ? best.n : 0,
      last20: seq.slice(-20).join(''),
      so_ky_phan_tich: n,
      tin_hieu: signals,
    },
  };
}

/* ---------------------------- socket --------------------------- */
async function openSocket(url, timeoutMs = 8000) {
  let errA = null;
  const httpUrl = url.replace(/^wss:/, 'https:').replace(/^ws:/, 'http:');
  try {
    const r = await fetch(httpUrl, {
      headers: {
        Upgrade: 'websocket',
        Origin: CFG.ORIGIN,
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
      },
    });
    if (r.webSocket) {
      r.webSocket.accept();
      logStep('ws-open', true, 'fetch-upgrade');
      return { ws: r.webSocket, transport: 'fetch-upgrade' };
    }
    errA = `upgrade: status ${r.status}, không có webSocket`;
    try { await r.text(); } catch {}
  } catch (e) {
    errA = 'upgrade: ' + (e && e.message ? e.message : String(e));
  }
  logStep('ws-open-fetch', false, errA);

  if (typeof WebSocket !== 'undefined') {
    try {
      const ws = new WebSocket(url);
      await new Promise((res, rej) => {
        const to = setTimeout(() => rej(new Error('ws open timeout')), timeoutMs);
        const ok = () => { clearTimeout(to); res(); };
        const bad = (e) => { clearTimeout(to); rej(new Error('ws error' + (e && e.message ? ': ' + e.message : ''))); };
        if (typeof ws.addEventListener === 'function') {
          ws.addEventListener('open', ok);
          ws.addEventListener('error', bad);
        } else {
          ws.onopen = ok; ws.onerror = bad;
        }
      });
      logStep('ws-open', true, 'constructor');
      return { ws, transport: 'constructor' };
    } catch (e) {
      logStep('ws-open-ctor', false, e.message);
      throw new Error(`${errA} | ctor: ${e.message}`);
    }
  }

  throw new Error(errA || 'không mở được socket');
}

function wsOnMessage(ws, cb) {
  if (typeof ws.addEventListener === 'function') ws.addEventListener('message', cb);
  else ws.onmessage = cb;
}
function wsOnClose(ws, cb) {
  if (typeof ws.addEventListener === 'function') ws.addEventListener('close', cb);
  else ws.onclose = cb;
}
function wsSend(ws, obj) {
  try { ws.send(JSON.stringify(obj)); return true; } catch { return false; }
}

async function connect(cfg) {
  const s = S();
  if (!s.token || Date.now() - s.tokenAt > 9 * 60 * 1000) await loginToken(cfg);

  const { ws, transport } = await openSocket(`${cfg.WS}?token=${s.token}`);
  s.ws = ws;
  s.transport = transport;
  s.connected = true;
  s.lastErr = null;
  s.frames = 0;

  const infoStr = typeof s.info === 'string' ? s.info : JSON.stringify(s.info || { wsToken: s.token });
  wsSend(ws, [1, 'MiniGame', '', '', { info: infoStr }]);
  await sleep(120);
  wsSend(ws, [6, 'MiniGame', 'taixiuPlugin', { cmd: 1005 }]);
  s.polls++;
  logStep('ws-login-frame', true);

  wsOnMessage(ws, (ev) => {
    const raw = ev && ev.data !== undefined ? ev.data : ev;
    let j;
    try { j = JSON.parse(typeof raw === 'string' ? raw : String(raw)); } catch { return; }
    if (!Array.isArray(j)) return;
    const p = j[1];
    if (p && typeof p === 'object') ingest(p);
  });

  let closed = false;
  wsOnClose(ws, () => {
    closed = true;
    s.connected = false;
    if (s.ws === ws) s.ws = null;
  });

  const iv = setInterval(() => {
    if (closed) { clearInterval(iv); return; }
    if (s.ws !== ws) { clearInterval(iv); return; }
    wsSend(ws, [6, 'MiniGame', 'taixiuPlugin', { cmd: 1005 }]);
    s.polls++;
  }, 5000);
  s.iv = iv;

  return true;
}

async function ensureConnected(cfg) {
  const s = S();
  if (s.ws && s.connected && (s.ws.readyState === undefined || s.ws.readyState === 1)) return true;
  if (s.connecting) return s.connecting;
  s.connecting = connect(cfg)
    .catch((e) => { s.lastErr = String(e && e.message || e); logStep('connect-fail', false, s.lastErr); return false; })
    .finally(() => { s.connecting = null; });
  return s.connecting;
}

function waitSnap(maxMs) {
  const s = S();
  return new Promise((resolve) => {
    const timer = setTimeout(() => resolve(false), maxMs);
    s.waiters.push(() => { clearTimeout(timer); resolve(true); });
  });
}

async function refreshSnapshot(cfg, maxMs = 1500) {
  const s = S();
  if (!s.ws) return false;
  const before = s.lastSnap;
  const got = waitSnap(maxMs);
  wsSend(s.ws, [6, 'MiniGame', 'taixiuPlugin', { cmd: 1005 }]);
  s.polls++;
  const ok = await got;
  return ok || s.lastSnap > before;
}

async function syncData(cfg, budgetMs = SYNC_BUDGET, force = false) {
  const s = S();
  const t0 = Date.now();

  if (!force && s.hist.size > 0 && Date.now() - s.lastSnap < SNAP_TTL) return true;

  for (let attempt = 1; attempt <= 2 && Date.now() - t0 < budgetMs; attempt++) {
    const left = budgetMs - (Date.now() - t0);
    if (left < 1200) break;

    const okConn = await ensureConnected(cfg).catch(() => false);
    if (!okConn) { await sleep(250); continue; }

    if (await refreshSnapshot(cfg, Math.min(left, 6000))) return true;
    await sleep(300);
    if (await refreshSnapshot(cfg, Math.min(3000, budgetMs - (Date.now() - t0)))) return true;

    try { if (s.ws) s.ws.close(); } catch {}
    s.ws = null; s.connected = false; s.token = null;
  }

  return s.hist.size > 0;
}

function openSid() {
  const s = S();
  const arr = histArr();
  const lastDone = arr.length ? arr[arr.length - 1].sid : null;
  if (s.sid && lastDone != null && s.sid > lastDone) return s.sid;
  if (s.sid && lastDone == null) return s.sid;
  return lastDone != null ? lastDone + 1 : (s.sid || null);
}

/* ---------------------------- router --------------------------- */
const json = (obj, status = 200) =>
  new Response(JSON.stringify(obj, null, 2), { status, headers: CORS });

const SH_WORKER = {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

    const { pathname: rawPath, token } = parseRouteAndToken(url, request);
    const ALIAS = {
      '/health': '/health', '/heath': '/health', '/heal': '/health', '/api/health': '/health',
      '/history': '/api/history', '/api/history': '/api/history', '/lichsu': '/api/history',
      '/predict': '/api/predict', '/api/predict': '/api/predict', '/dudoan': '/api/predict',
      '/latest': '/api/latest', '/api/latest': '/api/latest', '/moinhat': '/api/latest',
      '/stats': '/api/stats', '/api/stats': '/api/stats', '/thongke': '/api/stats',
      '/debug': '/debug', '/api/debug': '/debug',
    };
    const path = ALIAS[rawPath] || rawPath;

    const s = S();

    // Admin UI
    if (rawPath === '/admin/taotoken') {
      return new Response(adminHtml(), { status: 200, headers: HTML_HEADERS });
    }

    // Admin API
    if (rawPath.startsWith('/admin/api/')) {
      const adminPass = getAdminPass(env);
      const given = (
        request.headers.get('x-admin-password') ||
        url.searchParams.get('admin_pass') ||
        ''
      ).trim();
      if (!given || given !== adminPass) {
        return json({ ok: false, error: 'Sai mật khẩu admin!' }, 401);
      }
      await hydrateTokens(env);

      if (rawPath === '/admin/api/list' && request.method === 'GET') {
        return json({ ok: true, service: 'SUNHOT', kv_bound: !!getKv(env), tokens: s.tokens });
      }
      if (rawPath === '/admin/api/create' && request.method === 'POST') {
        let body = {};
        try { body = await request.json(); } catch (_) {}
        const newToken = (body.customToken || '').trim() || genToken('SH_');
        const limit = Math.max(0, Number(body.limit || 0));
        const ttlMs = Math.max(0, Number(body.ttlMs || 0));
        const note = String(body.note || '').slice(0, 80);
        const now = Date.now();
        const rec = {
          note, limit, used: 0, createdAt: now,
          expiresAt: ttlMs > 0 ? now + ttlMs : 0,
          lastUsedAt: 0, revoked: false,
        };
        s.tokens[newToken] = rec;
        s.tokensDirty = true;
        await flushTokens(env, true);
        return json({
          ok: true, token: newToken, record: rec,
          examples: {
            predict: `${url.origin}/predict/token=${encodeURIComponent(newToken)}`,
            history: `${url.origin}/history/token=${encodeURIComponent(newToken)}`,
          },
        });
      }
      if (rawPath === '/admin/api/delete' && request.method === 'DELETE') {
        const t = (url.searchParams.get('token') || '').trim();
        if (t && s.tokens[t]) {
          delete s.tokens[t];
          s.tokensDirty = true;
          await flushTokens(env, true);
          return json({ ok: true, deleted: t });
        }
        return json({ ok: false, error: 'Không tìm thấy token' }, 404);
      }
      return json({ ok: false, error: 'not found' }, 404);
    }

    if (rawPath === '/') {
      return json({
        ok: true,
        owner: '@cskhzeuss9',
        services: ['sunhot'],
        routes: {
          sunhot_predict: '/sunhot/predict/token=TOKEN',
          sunhot_history: '/sunhot/history/token=TOKEN',
          sunhot_admin: '/sunhot/admin/taotoken',
          predict: '/predict/token=TOKEN',
          history: '/history/token=TOKEN',
          admin: '/admin/taotoken',
        },
        message: 'Vui lòng xác minh token để truy cập!',
      });
    }

    const NEED = ['/health', '/api/history', '/api/latest', '/api/predict', '/api/stats', '/debug'];
    if (NEED.includes(path)) {
      const auth = await verifyUserToken(token, env, ctx);
      if (!auth.ok) {
        return json({ ok: false, error: auth.error }, auth.status);
      }
    }

    const cfg = {
      ...CFG,
      USER: (env && env.TX_USER) || url.searchParams.get('user') || CFG.USER,
      PASS: (env && env.TX_PASS) || url.searchParams.get('pass') || CFG.PASS,
      BRAND: (env && env.TX_BRAND) || CFG.BRAND,
      PLATFORM_ID: Number((env && env.TX_PID) || CFG.PLATFORM_ID),
    };

    const rid = randStr(10);
    if (s.reqId !== rid) {
      s.reqId = rid;
      s.ws = null; s.connected = false; s.connecting = null; s.waiters = [];
    }

    if (url.searchParams.get('fresh') === '1') {
      s.hist.clear(); s.lastSnap = 0; s.token = null;
      try { if (s.ws) s.ws.close(); } catch {}
      s.ws = null; s.connected = false;
      s.steps.length = 0;
    }

    if (NEED.includes(path)) {
      await syncData(cfg, SYNC_BUDGET, path === '/health' || path === '/predict');
    }

    if (path === '/debug') {
      return json({
        ok: s.hist.size > 0,
        transport: s.transport,
        socket: s.connected ? 'CONNECTED' : 'DISCONNECTED',
        tong_ky: s.hist.size,
        frames: s.frames,
        polls: s.polls,
        last_snap_ago_ms: s.lastSnap ? Date.now() - s.lastSnap : null,
        last_err: s.lastErr,
        steps: s.steps,
        env: {
          user: cfg.USER,
          brand: cfg.BRAND,
          pid: cfg.PLATFORM_ID,
          has_ws_ctor: typeof WebSocket !== 'undefined',
        },
      });
    }

    if (path === '/health') {
      return json({
        ok: s.hist.size > 0,
        socket: s.connected ? 'CONNECTED' : 'DISCONNECTED',
        transport: s.transport,
        user: cfg.USER,
        token: s.token ? s.token.slice(0, 12) + '…' : null,
        phien_dang_mo: openSid(),
        giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
        trang_thai_ban: ({ 1: 'MO_CUOC', 2: 'KHOA_CUOC', 3: 'LAC', 4: 'TRA_KET_QUA' })[s.gS] || null,
        tong_ky: s.hist.size,
        xuc_xac_dang_lac: s.diceLive,
        cuoc: Array.isArray(s.bets) && s.bets[0]
          ? {
              tai: { so_nguoi: s.bets[0].B ? s.bets[0].B.tU : null, tong_cuoc: s.bets[0].B ? s.bets[0].B.tB : null },
              xiu: { so_nguoi: s.bets[0].S ? s.bets[0].S.tU : null, tong_cuoc: s.bets[0].S ? s.bets[0].S.tB : null },
            }
          : null,
        cap_nhat_luc: s.lastSnap ? new Date(s.lastSnap).toISOString() : null,
        frames: s.frames,
        polls: s.polls,
        last_msg_ago_ms: s.lastMsg ? Date.now() - s.lastMsg : null,
        last_err: s.lastErr,
      });
    }

    if (path === '/api/history') {
      const limit = Math.min(2000, Math.max(1, Number(url.searchParams.get('limit') || 30)));
      const order = (url.searchParams.get('order') || 'newest').toLowerCase();
      const arr = histArr();
      const picked = arr.slice(-limit).map(shape);
      const out = order === 'oldest' ? picked : picked.slice().reverse();
      const cnt = { 'TÀI': 0, 'XỈU': 0, 'BÃO': 0 };
      for (const r of out) cnt[r.ket_qua]++;
      const body = {
        ok: out.length > 0,
        phien_dang_mo: openSid(),
        giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
        tra_ve: out.length,
        thu_tu: order === 'oldest' ? 'cu_toi_moi' : 'moi_nhat_tren_cung',
        phien_moi_nhat: out.length ? out[0].phien : null,
        phien_cu_nhat: out.length ? out[out.length - 1].phien : null,
        tong_ky_co_du_lieu: arr.length,
        thong_ke: cnt,
        history: out,
      };
      if (!out.length) { body.error = 'chưa lấy được dữ liệu từ bàn'; body.last_err = s.lastErr; body.xem = '/debug'; }
      return json(body, out.length ? 200 : 503);
    }

    if (path === '/api/latest') {
      const arr = histArr();
      if (!arr.length) return json({ ok: false, error: 'chưa lấy được dữ liệu', last_err: s.lastErr, xem: '/debug' }, 503);
      return json({
        ok: true,
        ...shape(arr[arr.length - 1]),
        phien_dang_mo: openSid(),
        giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
      });
    }

    if (path === '/api/predict') {
      const p = predict();
      if (!p) return json({ ok: false, error: 'chưa đủ dữ liệu để dự đoán', so_ky: s.hist.size, last_err: s.lastErr, xem: '/debug' }, 503);
      return json({ ok: true, ...p });
    }

    if (path === '/api/stats') {
      const limit = Math.min(2000, Math.max(10, Number(url.searchParams.get('limit') || 300)));
      const arr = histArr().slice(-limit).map(shape);
      if (!arr.length) return json({ ok: false, error: 'chưa lấy được dữ liệu', last_err: s.lastErr, xem: '/debug' }, 503);
      const cnt = { 'TÀI': 0, 'XỈU': 0, 'BÃO': 0 };
      const chanle = { 'CHẴN': 0, 'LẺ': 0 };
      for (const r of arr) { cnt[r.ket_qua]++; chanle[r.chan_le]++; }
      return json({
        ok: true,
        so_ky: arr.length,
        tu_ky: arr[0] ? arr[0].phien : null,
        den_ky: arr.length ? arr[arr.length - 1].phien : null,
        thong_ke: cnt,
        chan_le: chanle,
        ty_le: {
          tai: +(cnt['TÀI'] / arr.length * 100).toFixed(2),
          xiu: +(cnt['XỈU'] / arr.length * 100).toFixed(2),
          bao: +(cnt['BÃO'] / arr.length * 100).toFixed(2),
        },
      });
    }

    return json({ ok: false, error: 'Not found. Dùng /sunhot/... hoặc /predict/token=TOKEN, /history/token=TOKEN' }, 404);
  },
};


const ROOT_CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,POST,DELETE,OPTIONS',
  'Access-Control-Allow-Headers': '*',
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
};

function rewriteRequest(request, newPathname) {
  const url = new URL(request.url);
  url.pathname = newPathname;
  return new Request(url.toString(), request);
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: ROOT_CORS });
    }

    const pathname = url.pathname.replace(/\/+$/, '') || '/';

    if (pathname === '/') {
      return new Response(JSON.stringify({
        ok: true,
        owner: '@cskhzeuss9',
        services: ['sunhot'],
        routes: {
          sunhot_predict: '/sunhot/predict/token=TOKEN',
          sunhot_history: '/sunhot/history/token=TOKEN',
          sunhot_admin: '/sunhot/admin/taotoken',
          predict: '/predict/token=TOKEN',
          history: '/history/token=TOKEN',
          admin: '/admin/taotoken',
        },
        message: 'Vui lòng xác minh token để truy cập!',
      }, null, 2), { status: 200, headers: ROOT_CORS });
    }

    if (pathname === '/sunhot' || pathname.startsWith('/sunhot/')) {
      const sub = pathname.slice('/sunhot'.length) || '/';
      return SH_WORKER.fetch(rewriteRequest(request, sub), env, ctx);
    }

    return SH_WORKER.fetch(request, env, ctx);
  },
};
