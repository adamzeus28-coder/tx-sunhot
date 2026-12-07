/**
 * ============================================================
 *  SUNHOT — Tài Xỉu API (Cloudflare Worker, 1 file, zero deps)
 *  Nguồn: web.sunhot1.win · acc cdmmsunhot · bàn Tài Xỉu #4225xxx
 * ============================================================
 *  LUỒNG THẬT (đã test, sàn đã đổi cổng/auth so với bản Sunwin cũ):
 *
 *  1) Login (OAuth + PKCE, KHÔNG còn POST /id hash md5):
 *     raw = base64(JSON{
 *        type:"login", username, password, brand:"sun.win", deviceId,
 *        platformId:5, timestamp, sid, codeChallenge, clientId:"sun.win",
 *        redirectUri:"https://web.sunhot1.win/callback.html",
 *        origin:"https://web.sunhot1.win", nonce })
 *     GET  https://api.caithiaxaonam.fun/api/auth/authorize?raw=<base64>
 *          -> 302  Location: ./callback.html?code=XXXX
 *     POST https://api.caithiaxaonam.fun/api/auth/token
 *          { code, code_verifier, nonce }
 *          -> data.data = { signature, wsToken, accessToken, refreshToken, info }
 *
 *  2) Socket (cổng mới: /ws/mini, token nằm trên query):
 *     wss://api.caithiaxaonam.fun/ws/mini?token=<wsToken>
 *     [1,"MiniGame","","", {"info": JSON.stringify(info)}]        -> login frame
 *     [6,"MiniGame","taixiuPlugin",{"cmd":1005}]                  -> snapshot
 *        -> { cmd:1005, sid (phiên đang mở), rmT (ms còn lại),
 *             gS (1 mở cược/2 khoá/3 lắc/4 trả kết quả),
 *             htr:[{d1,d2,d3,sid}, ...]  (toàn bộ lịch sử bàn) }
 *
 *  Endpoints:
 *    GET /health                 trạng thái socket + phiên đang mở
 *    GET /api/history?limit=30   lịch sử (MỚI NHẤT Ở TRÊN), max 2000
 *       &order=oldest            đổi sang cũ -> mới
 *    GET /api/latest             phiên vừa có kết quả
 *    GET /api/predict            dự đoán phiên tiếp theo + kiểu cầu
 *    GET /api/stats?limit=300    thống kê T/X/BÃO
 *
 *  Env (tuỳ chọn — Cloudflare > Settings > Variables):
 *    TX_USER, TX_PASS, TX_BRAND, TX_PID
 *  Query override:
 *    ?token=<wsToken>            dùng token có sẵn, khỏi login
 *    ?user=...&pass=...          login bằng acc khác
 * ============================================================
 */

const CFG = {
  API: 'https://api.caithiaxaonam.fun',
  WS: 'wss://api.caithiaxaonam.fun/ws/mini',
  ORIGIN: 'https://web.sunhot1.win',
  CALLBACK: 'https://web.sunhot1.win/callback.html',
  BRAND: 'sun.win',
  CLIENT_ID: 'sun.win',
  PLATFORM_ID: 5,
  USER: 'cdmmsunhot',
  PASS: 'Huykhang@123',
};

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,OPTIONS',
  'Access-Control-Allow-Headers': '*',
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
};

/* ---------------------------- state ---------------------------- */
const S = () => (globalThis.__TX ??= {
  ws: null, connecting: null, token: null, tokenAt: 0, info: null,
  hist: new Map(), sid: null, rmT: 0, gS: null, diceLive: null, lastResult: null, bets: null,
  connected: false, frames: 0, lastMsg: 0, lastErr: null,
  started: Date.now(), polls: 0, lastSnap: 0, waiters: [],
});

/* -------------------------- helpers --------------------------- */
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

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

const b64 = (str) => btoa(unescape(encodeURIComponent(str)));

function uid() {
  return `${randStr(8)}-${randStr(4)}-${randStr(4)}-${randStr(4)}-${randStr(12)}`;
}

/* ---------------------------- login ---------------------------- */
/* OAuth + PKCE: authorize -> 302 code -> token */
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
  return d;
}

/* --------------------------- ingest ---------------------------- */
const isBao = (d1, d2, d3) => d1 === d2 && d2 === d3;
const totalOf = (d1, d2, d3) => d1 + d2 + d3;
const resultOf = (d1, d2, d3) => {
  const t = totalOf(d1, d2, d3);
  if (isBao(d1, d2, d3)) return 'BÃO';
  return t >= 11 ? 'TÀI' : 'XỈU';   // bàn này: >= 11 là TÀI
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

  /* --- snapshot đầy đủ --- */
  if (Array.isArray(o.htr)) {
    for (const r of o.htr) addRound(r.d1, r.d2, r.d3, r.sid);
  }
  if (o.d1 && o.d2 && o.d3 && o.sid && cmd !== 1003 && cmd !== 1004) addRound(o.d1, o.d2, o.d3, o.sid);

  /* --- realtime của bàn --- */
  if (cmd === 1002) {                       // mở phiên mới -> đây là phiên đang mở
    if (o.sid) s.sid = Number(o.sid);
    s.diceLive = null;
    s.rmT = 0;
    s.gS = 1;
  } else if (cmd === 1008) {                // tiền cược realtime, có sid đang mở
    if (o.sid) s.sid = Number(o.sid);
    if (Array.isArray(o.gi)) s.bets = o.gi;
    s.gS = 1;
  } else if (cmd === 1003) {                // đang lắc / lộ xúc xắc
    s.diceLive = { d1: Number(o.d1), d2: Number(o.d2), d3: Number(o.d3) };
    s.gS = 3;
  } else if (cmd === 1004) {                // trả kết quả -> ghi vào đúng phiên đang mở
    const d = (o.d1 && o.d2 && o.d3)
      ? { d1: Number(o.d1), d2: Number(o.d2), d3: Number(o.d3) }
      : s.diceLive;
    if (d && d.d1 && d.d2 && d.d3) {
      const sid = Number(o.sid || s.sid);
      if (sid) {
        addRound(d.d1, d.d2, d.d3, sid);
        s.lastResult = { sid, ...d };
      }
    }
    s.gS = 4;
    s.diceLive = null;
  } else if (cmd === 1005 && o.sid != null) {   // snapshot: pid đang mở + trạng thái bàn
    s.sid = Number(o.sid);
  } else if (o.sid != null && cmd !== 1003 && cmd !== 1004) {
    s.sid = Number(o.sid);
  }

  if (o.rmT != null) s.rmT = Number(o.rmT);
  if (o.gS != null) s.gS = o.gS;

  // snapshot mới (cmd 1005) -> đánh thức mọi request đang đợi dữ liệu tươi
  if (o.cmd === 1005 || Array.isArray(o.htr)) {
    s.lastSnap = Date.now();
    const waiters = s.waiters.splice(0, s.waiters.length);
    for (const w of waiters) { try { w(); } catch {} }
  }

  if (s.hist.size > 5000) {
    const keys = [...s.hist.keys()].sort((a, b) => a - b);
    for (const k of keys.slice(0, s.hist.size - 5000)) s.hist.delete(k);
  }
}

/* lịch sử tăng dần theo sid (nội bộ) */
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
  const tail = seq.slice(n - k).join('');
  let hitT = 0, tot = 0;
  for (let i = k; i < n; i++) {
    if (seq.slice(i - k, i).join('') === tail) { tot++; if (seq[i] === 'T') hitT++; }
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
async function connect(cfg) {
  const s = S();

  if (!s.token || Date.now() - s.tokenAt > 9 * 60 * 1000) await loginToken(cfg);

  const ws = new WebSocket(`${cfg.WS}?token=${s.token}`);
  s.ws = ws;

  await new Promise((resolve, reject) => {
    const to = setTimeout(() => reject(new Error('ws open timeout')), 9000);
    ws.addEventListener('open', () => { clearTimeout(to); resolve(); });
    ws.addEventListener('error', () => { clearTimeout(to); reject(new Error('ws error')); });
  });

  s.connected = true;
  s.lastErr = null;

  const infoStr = typeof s.info === 'string'
    ? s.info
    : JSON.stringify(s.info || { wsToken: s.token });

  try {
    ws.send(JSON.stringify([1, 'MiniGame', '', '', { info: infoStr }]));
  } catch (e) { s.lastErr = 'send login: ' + e.message; }

  const ask = () => {
    try {
      if (ws.readyState === 1) {
        ws.send(JSON.stringify([6, 'MiniGame', 'taixiuPlugin', { cmd: 1005 }]));
        s.polls++;
      }
    } catch {}
  };
  setTimeout(ask, 400);
  const iv = setInterval(ask, 5000);
  s.iv = iv;

  ws.addEventListener('message', (ev) => {
    let j;
    try { j = JSON.parse(typeof ev.data === 'string' ? ev.data : String(ev.data)); } catch { return; }
    if (!Array.isArray(j)) return;
    const p = j[1];
    if (p && typeof p === 'object') ingest(p);
  });

  const dead = () => {
    s.connected = false;
    try { clearInterval(iv); } catch {}
    setTimeout(() => { connect(cfg).catch((e) => { S().lastErr = 'reconnect: ' + e.message; }); }, 3000);
  };
  ws.addEventListener('close', dead);
  ws.addEventListener('error', () => { S().lastErr = 'ws runtime error'; });

  return true;
}

async function ensureConnected(cfg) {
  const s = S();
  if (s.ws && s.connected && s.ws.readyState === 1) return true;
  if (s.connecting) return s.connecting;
  s.connecting = connect(cfg)
    .catch((e) => { s.lastErr = String(e.message || e); return false; })
    .finally(() => { s.connecting = null; });
  return s.connecting;
}

/* Xin snapshot mới ngay (cmd 1005) để phiên hiển thị luôn là phiên ĐANG MỞ thật,
   không bị lệch 1 kỳ do dữ liệu cũ trong isolate. */
async function refreshSnapshot(cfg, maxMs = 1300) {
  const s = S();
  if (!s.ws || s.ws.readyState !== 1) return false;

  const before = s.lastSnap;
  const got = new Promise((resolve) => {
    const timer = setTimeout(() => resolve(false), maxMs);
    s.waiters.push(() => { clearTimeout(timer); resolve(true); });
  });

  try { s.ws.send(JSON.stringify([6, 'MiniGame', 'taixiuPlugin', { cmd: 1005 }])); s.polls++; } catch {}
  const ok = await got;
  return ok || s.lastSnap > before;
}

/* phiên đang mở thật (ưu tiên socket, fallback: kỳ cuối + 1) */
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

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

    // chấp nhận cả path ngắn (/predict, /history) lẫn đầy đủ (/api/predict), có/không dấu / cuối
    const bare = ('/' + url.pathname.replace(/^\/+|\/+$/g, '')).replace(/\/+$/, '') || '/';
    const ALIAS = {
      '/health': '/health', '/heath': '/health', '/heal': '/health', '/api/health': '/health',
      '/history': '/api/history', '/api/history': '/api/history', '/lichsu': '/api/history',
      '/predict': '/api/predict', '/api/predict': '/api/predict', '/dudoan': '/api/predict',
      '/latest': '/api/latest', '/api/latest': '/api/latest', '/moinhat': '/api/latest',
      '/stats': '/api/stats', '/api/stats': '/api/stats', '/thongke': '/api/stats',
    };
    const path = ALIAS[bare.toLowerCase()] || bare;

    const cfg = {
      ...CFG,
      USER: (env && env.TX_USER) || url.searchParams.get('user') || CFG.USER,
      PASS: (env && env.TX_PASS) || url.searchParams.get('pass') || CFG.PASS,
      BRAND: (env && env.TX_BRAND) || CFG.BRAND,
      PLATFORM_ID: Number((env && env.TX_PID) || CFG.PLATFORM_ID),
    };

    const qt = url.searchParams.get('token');
    if (qt) {
      const s0 = S();
      s0.token = qt; s0.tokenAt = Date.now();
      if (!s0.info) s0.info = { wsToken: qt };
    }

    if (path === '/') {
      return json({
        ok: true,
        service: 'SUNHOT Tài Xỉu API · bàn #4225xxx',
        endpoints: [
          '/health  (hoặc /heath)',
          '/api/history?limit=30  (hoặc /history)',
          '/api/latest  (hoặc /latest)',
          '/api/predict  (hoặc /predict)',
          '/api/stats?limit=300  (hoặc /stats)',
        ],
        ghi_chu: 'lịch sử trả về MỚI NHẤT Ở TRÊN (thêm &order=oldest để đảo)',
      });
    }

    const s = S();

    if (s.hist.size === 0) {
      await ensureConnected(cfg);
      const t0 = Date.now();
      while (s.hist.size === 0 && Date.now() - t0 < 7000) await sleep(250);
    } else {
      await ensureConnected(cfg);
    }

    // luôn xin snapshot mới để phiên hiển thị = phiên đang mở hiện tại (không lệch kỳ)
    if (['/health', '/api/history', '/api/latest', '/api/predict', '/api/stats'].includes(path)) {
      await refreshSnapshot(cfg, 1300);
    }

    if (path === '/health') {
      return json({
        ok: s.hist.size > 0,
        socket: s.connected ? 'CONNECTED' : 'DISCONNECTED',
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
      const picked = arr.slice(-limit).map(shape);          // cũ -> mới
      const out = order === 'oldest' ? picked : picked.slice().reverse(); // mặc định mới nhất ở trên
      const cnt = { 'TÀI': 0, 'XỈU': 0, 'BÃO': 0 };
      for (const r of out) cnt[r.ket_qua]++;
      return json({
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
      });
    }

    if (path === '/api/latest') {
      const arr = histArr();
      if (!arr.length) return json({ ok: false, error: 'chưa có dữ liệu, thử lại sau 2-3s' }, 503);
      return json({
        ok: true,
        ...shape(arr[arr.length - 1]),
        phien_dang_mo: openSid(),
        giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
      });
    }

    if (path === '/api/predict') {
      const p = predict();
      if (!p) return json({ ok: false, error: 'chưa đủ dữ liệu, thử lại sau 2-3s' }, 503);
      return json({ ok: true, ...p });
    }

    if (path === '/api/stats') {
      const limit = Math.min(2000, Math.max(10, Number(url.searchParams.get('limit') || 300)));
      const arr = histArr().slice(-limit).map(shape);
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

    return json({
      ok: false,
      error: 'not found',
      duong_dan_ban_goi: url.pathname,
      goi_dung: [
        '/health hoặc /heath',
        '/api/history?limit=30 hoặc /history?limit=30',
        '/api/latest hoặc /latest',
        '/api/predict hoặc /predict',
        '/api/stats?limit=300 hoặc /stats?limit=300',
      ],
      vi_du: 'https://<worker>.workers.dev/predict',
    }, 404);
  },
};
