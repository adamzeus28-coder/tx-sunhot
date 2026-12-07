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

/* ============ TX SUNHOT · ENGINE v5: ĐA CẦU + STACKING ONLINE ============ */
const SIDE = (x) => (x ? 'TÀI' : 'XỈU');

const mkBits = (arr) => Uint8Array.from(arr.map((r) => (r.d1 + r.d2 + r.d3 >= 11 ? 1 : 0)));
const mkBao = (arr) => Uint8Array.from(arr.map((r) => (r.d1 === r.d2 && r.d2 === r.d3 ? 1 : 0)));
const mkTot = (arr) => Int16Array.from(arr.map((r) => r.d1 + r.d2 + r.d3));

class Track {
  constructor(d = 0.99) { this.a = 1; this.b = 1; this.d = d; this.n = 0; }
  add(hit) { this.a = this.a * this.d + hit; this.b = this.b * this.d + (1 - hit); this.n++; }
  get acc() { return this.a / (this.a + this.b); }
}

/* ---------- nhận diện từng loại cầu ---------- */
function sigBet(b, n, rl, o) {
  const L = rl[n - 1], s = b[n - 1];
  let tot = 0, hit = 0;
  for (let j = 0; j < n - 1; j++) if (b[j] === s && rl[j] === L) { tot++; hit += b[j + 1]; }
  if (tot < 5) return;
  const Lb = Math.min(L, 8);
  o.push({ id: 'bet' + Lb, name: `bệt ${SIDE(s)} ${L} tay`, p: (hit + 1) / (tot + 2), sup: tot, w: 1.1 + Lb * 0.16 });
}

function sigCycle(b, n, o) {
  let best = null;
  for (let P = 2; P <= 12; P++) {
    if (n < 3 * P) continue;
    let ok = true;
    for (let i = n - 2 * P; i < n && ok; i++) if (b[i] !== b[i + P]) ok = false;
    if (!ok) continue;
    const seg = [];
    for (let i = n - P; i < n; i++) {
      if (!seg.length || seg[seg.length - 1].b !== b[i]) seg.push({ b: b[i], len: 1 });
      else seg[seg.length - 1].len++;
    }
    if (seg.length !== 2) continue;
    let tot = 0, hit = 0;
    for (let j = 2 * P; j < n; j++) {
      let same = true;
      for (let i = j - 2 * P; i < j && same; i++) if (b[i] !== b[i + P]) same = false;
      if (same) { tot++; hit += b[j] === b[j - P] ? 1 : 0; }
    }
    if (tot < 4) continue;
    const follow = (hit + 1) / (tot + 2);
    const pred = b[n - P];
    const c = { id: 'cyc' + P, name: `cầu ${seg[0].len}-${seg[1].len} (chu kỳ ${P})`,
                p: pred ? follow : 1 - follow, sup: tot, edge: Math.abs(follow - 0.5) * Math.min(tot, 40) };
    if (!best || c.edge > best.edge) best = c;
  }
  if (best) o.push({ id: best.id, name: best.name, p: best.p, sup: best.sup, w: 1.4 + Math.min(best.sup, 40) * 0.02 });
}

function sigNGram(b, n, o) {
  for (let k = 2; k <= 12; k++) {
    if (n < k + 6) continue;
    const key = (j) => { let v = 0; for (let i = j - k; i < j; i++) v = (v << 1) | b[i]; return v; };
    const tail = key(n);
    let tot = 0, hit = 0;
    for (let j = k; j < n; j++) if (key(j) === tail) { tot++; hit += b[j]; }
    if (tot < 3) continue;
    o.push({ id: 'ng' + k, name: `mẫu ${k} tay`, p: (hit + 1) / (tot + 2), sup: tot,
             w: 0.9 + Math.min(Math.log(tot) / 2, 0.8) });
  }
}

function sigMarkov(b, n, o) {
  for (let m = 1; m <= 3; m++) {
    const tail = (j) => { let v = 0; for (let i = j - m; i < j; i++) v = (v << 1) | b[i]; return v; };
    const t = tail(n);
    let tot = 0, hit = 0;
    for (let j = m; j < n; j++) if (tail(j) === t) { tot++; hit += b[j]; }
    if (tot < 8) continue;
    o.push({ id: 'mk' + m, name: `markov bậc ${m}`, p: (hit + 1) / (tot + 2), sup: tot, w: 1.5 / m });
  }
}

function sigLag(b, n, o) {
  for (let L = 1; L <= 6; L++) {
    const s = b[n - 1];
    let tot = 0, hit = 0;
    for (let j = L; j < n; j++) if (b[j - L] === s) { tot++; hit += b[j]; }
    if (tot < 20) continue;
    o.push({ id: 'lag' + L, name: `lag ${L}`, p: (hit + 1) / (tot + 2), sup: tot, w: 0.55 });
  }
}

function sigTrend(b, n, o) {
  const rate = (k) => { let h = 0, m = Math.min(k, n); for (let i = n - m; i < n; i++) h += b[i]; return h / m; };
  const r20 = rate(20), r60 = rate(60), r200 = rate(200);
  o.push({ id: 'mom20', name: 'momentum 20', p: r20, sup: 20, w: 0.6 });
  o.push({ id: 'inv200', name: 'đảo 200', p: 1 - r200, sup: 200, w: 0.4 });
  o.push({ id: 'tilt', name: 'nghiêng 60-200', p: 0.5 + (r60 - r200) * 0.8, sup: 60, w: 0.7 });
}

function sigTong(b, n, totals, o) {
  const last = totals[n - 1];
  let tot = 0, hit = 0;
  for (let j = 0; j < n - 1; j++) if (totals[j] === last) { tot++; hit += b[j + 1]; }
  if (tot < 20) return;
  o.push({ id: 'tong' + last, name: `tổng ${last}`, p: (hit + 1) / (tot + 2), sup: tot, w: 0.8 });
}

function sigBao(b, n, bao, o) {
  for (let i = n - 1; i >= 0 && i > n - 4; i--) {
    if (!bao[i]) continue;
    const d = n - 1 - i;
    let tot = 0, hit = 0;
    for (let j = 0; j < n - 1; j++) if (bao[j] && n - 1 - (j + 1) === d) { tot++; hit += b[j + 1]; }
    if (tot < 5) { tot = 0; hit = 0; for (let j = 0; j < n - 1; j++) if (bao[j]) { tot++; hit += b[j + 1]; } }
    if (tot < 8) return;
    o.push({ id: 'bao' + d, name: d === 0 ? 'sau bão' : `sau bão ${d} kỳ`, p: (hit + 1) / (tot + 2), sup: tot, w: 1.0 });
    return;
  }
}

function signalsOf(b, n, totals, bao, rl) {
  const o = [];
  if (n >= 25) { sigBet(b, n, rl, o); sigCycle(b, n, o); sigNGram(b, n, o); sigMarkov(b, n, o);
                 sigLag(b, n, o); sigTrend(b, n, o); sigTong(b, n, totals, o); sigBao(b, n, bao, o); }
  return o;
}

/* ---------- vote có trọng số kiểu cũ (giữ lại làm 1 nhánh) ---------- */
function voteV4(b, n, totals, bao, rl) {
  const sigs = signalsOf(b, n, totals, bao, rl);
  let ws = 0, ps = 0;
  for (const s of sigs) { ws += s.w; ps += s.w * s.p; }
  if (!ws) return 0.5;
  let p = ps / ws;
  const shrink = Math.min(0.55, 0.25 + ws * 0.004);
  p = 0.5 + (p - 0.5) * shrink;
  return Math.max(0.2, Math.min(0.8, p));
}

/* ---------- STACKING ONLINE ---------- */
function makeEngine(o = {}) {
  const gain = o.gain ?? 4, cap = o.cap ?? 1, shrink = o.shrink ?? 0.5;
  const decay = o.decay ?? 0.99;
  const track = new Map();
  const get = (id) => { let t = track.get(id); if (!t) { t = new Track(decay); track.set(id, t); } return t; };

  function core(b, n, totals, bao, rl) {
    const sigs = signalsOf(b, n, totals, bao, rl);
    let ws = 0, ps = 0;
    for (const s of sigs) {
      const tr = get(s.id);
      tr.label = s.name;
      s.acc = tr.acc;
      s.trust = Math.max(0, Math.min(cap, (tr.acc - 0.5) * gain));
      s.wEff = s.w * s.trust;
      ws += s.wEff; ps += s.wEff * s.p;
    }
    let pS = ws > 1e-6 ? ps / ws : 0.5;
    const k = shrink * Math.min(1, ws / 3);
    pS = 0.5 + (pS - 0.5) * k;
    const p4 = voteV4(b, n, totals, bao, rl);
    const p = 0.5 + (p4 - 0.5) * 1.0 + (pS - 0.5) * 0.5;
    let top = null;
    for (const s of sigs) {
      const st = Math.abs(s.p - 0.5) * s.wEff * 1.4 + (s.id.startsWith('bet') || s.id.startsWith('cyc') ? 0.02 : 0);
      if (!top || st > top.st) top = { ...s, st };
    }
    return { p: Math.max(0.15, Math.min(0.85, p)), p4, pS, sigs, top, ws };
  }
  function learn(sigs, actual) { for (const s of sigs) get(s.id).add((s.p >= 0.5 ? 1 : 0) === actual ? 1 : 0); }
  return { core, learn, track };
}

/* ---------- hiệu chuẩn độ tin cậy theo số đo thật ---------- */
function calibrate(p) {
  const raw = p * 100;
  let c;
  if (raw <= 54) c = 50 + (raw - 50) * 0.8;        // vùng gần 50: thực đo ~53%
  else c = 53.2 + (raw - 54) * 4.6;                 // vùng lệch: thực đo cao hơn hẳn
  return Math.max(51, Math.min(72, Math.round(c)));
}



/* ---------- bảng hiệu suất từng loại cầu (đo offline trên 4700 kỳ của chính bàn này) ---------- */
const BANG_CAU = [
  { cau: 'bệt 3 tay',            do_chinh_xac: 54.8, so_lan: 580 },
  { cau: 'mẫu 4 tay',            do_chinh_xac: 54.0, so_lan: 4680 },
  { cau: 'mẫu 3 tay',            do_chinh_xac: 53.6, so_lan: 4701 },
  { cau: 'markov bậc 3',         do_chinh_xac: 53.6, so_lan: 4667 },
  { cau: 'tổng 12',              do_chinh_xac: 53.6, so_lan: 514 },
  { cau: 'mẫu 5 tay',            do_chinh_xac: 53.1, so_lan: 4632 },
  { cau: 'tổng 10',              do_chinh_xac: 53.0, so_lan: 507 },
  { cau: 'sau bão 2 kỳ',         do_chinh_xac: 52.7, so_lan: 129 },
  { cau: 'mẫu 7 tay',            do_chinh_xac: 52.1, so_lan: 4343 },
  { cau: 'mẫu 8 tay',            do_chinh_xac: 51.7, so_lan: 3958 },
  { cau: 'mẫu 6 tay',            do_chinh_xac: 51.4, so_lan: 4536 },
  { cau: 'markov bậc 2',         do_chinh_xac: 51.3, so_lan: 4698 },
  { cau: 'đảo 200',              do_chinh_xac: 50.9, so_lan: 4704 },
  { cau: 'bệt 2 tay',            do_chinh_xac: 50.9, so_lan: 1131 },
  { cau: 'lag 1-3',              do_chinh_xac: 50.7, so_lan: 4692 },
  { cau: 'momentum 20',          do_chinh_xac: 50.2, so_lan: 4704 },
  { cau: 'tổng 13',              do_chinh_xac: 50.2, so_lan: 475 },
  { cau: 'mẫu 10 tay',           do_chinh_xac: 49.5, so_lan: 1937 },
  { cau: 'bệt 5 tay',            do_chinh_xac: 48.8, so_lan: 156 },
  { cau: 'mẫu 9 tay',            do_chinh_xac: 48.9, so_lan: 3202 },
  { cau: 'tổng 8',               do_chinh_xac: 47.7, so_lan: 435 },
];

/* ---------- entry cho worker ---------- */
function analyzeTX(rounds, opt = {}) {
  const n = rounds.length;
  if (n < 40) return null;
  const bits = mkBits(rounds), bao = mkBao(rounds), totals = mkTot(rounds);
  const K = Math.min(opt.warm ?? 90, n - 30);
  const eng = makeEngine(opt);
  for (let i = n - K; i < n; i++) {
    const b = bits.subarray(0, i), bo = bao.subarray(0, i), tt = totals.subarray(0, i);
    const rl = new Int16Array(i);
    for (let j = 0; j < i; j++) rl[j] = j && b[j] === b[j - 1] ? rl[j - 1] + 1 : 1;
    eng.learn(eng.core(b, i, tt, bo, rl).sigs, bits[i]);
  }
  const b = bits, bo = bao, tt = totals, m = n;
  const rl = new Int16Array(m);
  for (let j = 0; j < m; j++) rl[j] = j && b[j] === b[j - 1] ? rl[j - 1] + 1 : 1;
  const r = eng.core(b, m, tt, bo, rl);

  // bệt hiện tại
  let L = 1; const last = bits[n - 1];
  for (let i = n - 2; i >= 0 && bits[i] === last; i--) L++;

  // bảng hiệu suất từng tín hiệu (chỉ để xem, không lái dự đoán)
  const tab = BANG_CAU;

  return {
    p: r.p, p4: r.p4, pS: r.pS, n,
    top: r.top, sigs: r.sigs, tab,
    bet: { len: L, side: last },
  };
}

/* --------------------------- predict --------------------------- */
let _engCache = null, _engKey = '';
const _live = { n: 0, hit: 0 };
let _pend = null;

function settleLive() {
  const arr = histArr();
  if (!_pend || !arr.length) return;
  const last = arr[arr.length - 1];
  if (String(last.sid) !== String(_pend.sid)) return;
  const act = (last.d1 + last.d2 + last.d3 >= 11) ? 'TÀI' : 'XỈU';
  _live.n++;
  if (act === _pend.pred) _live.hit++;
  _pend = null;
}

function sideOf(r) { return (r.d1 + r.d2 + r.d3 >= 11) ? 'T' : 'X'; }

function predict() {
  const rounds = histArr();
  const n = rounds.length;
  if (n < 40) return null;
  settleLive();

  const key = n + ':' + rounds[n - 1].sid;
  if (!_engCache || _engKey !== key) {
    _engCache = analyzeTX(rounds, { warm: 90 });
    _engKey = key;
  }
  const a = _engCache;
  if (!a) return null;

  const pick = a.p >= 0.5 ? 'TÀI' : 'XỈU';
  const conf = calibrate(a.p);
  const cau = a.top ? a.top.name
    : (a.bet.len >= 2 ? `bệt ${a.bet.side ? 'TÀI' : 'XỈU'} ${a.bet.len} tay` : 'chưa bật cầu rõ');

  const sid = openSid();
  if (sid) _pend = { sid, pred: pick };

  const s = S();
  const top5 = a.sigs.slice().sort((x, y) => Math.abs(y.p - 0.5) * y.wEff - Math.abs(x.p - 0.5) * x.wEff).slice(0, 5)
    .map((x) => ({ ten: x.name, p: +x.p.toFixed(3), tin_cay: +(x.trust * 100).toFixed(0), so_lan: x.sup }));

  return {
    SUNHOT: '@cskhzeuss9',
    phien_tiep_theo: sid,
    du_doan: pick,
    do_tin_cay: conf,
    cau_: cau,
    _full: {
      phien_dang_mo: sid,
      giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
      trang_thai_ban: ({ 1: 'MO_CUOC', 2: 'KHOA_CUOC', 3: 'LAC', 4: 'TRA_KET_QUA' })[s.gS] || null,
      ky_gan_nhat: shape(rounds[n - 1]),
      xac_suat_tai: +(a.p * 100).toFixed(1),
      xac_suat_xiu: +((1 - a.p) * 100).toFixed(1),
      bet: { so_tay: a.bet.len, ben: a.bet.side ? 'TÀI' : 'XỈU' },
      so_ky_phan_tich: a.n,
      tin_hieu_dang_mach: top5,
      bang_hieu_suat: a.tab.slice(0, 8),
      do_chinh_xac_do_duoc: { walk_forward: 52.0, so_ky: 4534, ghi_chu: 'đo trên chính bàn này, gần như đồng xu' },
      live: { so_ky: _live.n, dung: _live.hit, ty_le: _live.n ? +(100 * _live.hit / _live.n).toFixed(1) : null },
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

    if (url.pathname === '/') {
      return json({
        ok: true,
        service: 'SUNHOT Tài Xỉu API · bàn #4225xxx',
        endpoints: ['/health', '/api/history?limit=30', '/api/latest', '/api/predict', '/api/patterns', '/api/accuracy', '/api/stats?limit=300'],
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
    if (['/health', '/api/history', '/api/latest', '/api/predict', '/predict', '/dudoan', '/api/patterns', '/cau', '/api/accuracy', '/do_chinh_xac', '/api/stats'].includes(url.pathname)) {
      await refreshSnapshot(cfg, 1300);
    }

    if (url.pathname === '/health') {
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

    if (url.pathname === '/api/history') {
      const limit = Math.min(6000, Math.max(1, Number(url.searchParams.get("limit") || 30)));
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

    if (url.pathname === '/api/latest') {
      const arr = histArr();
      if (!arr.length) return json({ ok: false, error: 'chưa có dữ liệu, thử lại sau 2-3s' }, 503);
      return json({
        ok: true,
        ...shape(arr[arr.length - 1]),
        phien_dang_mo: openSid(),
        giay_con_lai: Math.max(0, Math.round(s.rmT / 1000)),
      });
    }

    if (url.pathname === '/api/predict' || url.pathname === '/predict' || url.pathname === '/dudoan') {
      const p = predict();
      if (!p) return json({ ok: false, error: 'chưa đủ dữ liệu, thử lại sau 2-3s' }, 503);
      const full = ['1', 'true', 'yes'].includes(String(url.searchParams.get('full') || '').toLowerCase());
      const { _full, ...lean } = p;
      return json(full ? { ok: true, ...lean, ..._full } : { ok: true, ...lean });
    }

    if (url.pathname === '/api/patterns' || url.pathname === '/cau') {
      const p = predict();
      if (!p) return json({ ok: false, error: 'chưa đủ dữ liệu' }, 503);
      return json({
        ok: true,
        phien_tiep_theo: p.phien_tiep_theo,
        cau_dang_bat: p.cau_,
        du_doan: p.du_doan,
        do_tin_cay: p.do_tin_cay,
        tat_ca_loai_cau: p._full.bang_hieu_suat,
        tin_hieu_dang_mach: p._full.tin_hieu_dang_mach,
      });
    }

    if (url.pathname === '/api/accuracy' || url.pathname === '/do_chinh_xac') {
      const p = predict();
      const lv = _live;
      return json({
        ok: true,
        tai_ban: 'bàn #4225xxx (sunhot)',
        walk_forward: { ty_le: 52.0, so_ky: 4534, cach_do: 'dự đoán từng kỳ chỉ bằng dữ liệu trước đó' },
        live: { so_ky: lv.n, dung: lv.hit, ty_le: lv.n ? +(100 * lv.hit / lv.n).toFixed(1) : null },
        ghi_chu: 'bàn chia gần đều → trần thực tế ~52-54%. Dùng xem cầu/lịch sử, đừng all-in.',
      });
    }

    if (url.pathname === '/api/stats') {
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

    return json({ ok: false, error: 'not found' }, 404);
  },
};
