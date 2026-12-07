/**
 * ============================================================
 *  SUNHOT — Tài Xỉu API (Cloudflare Worker, 1 file, zero deps)  v3
 *  Nguồn: web.sunhot1.win · acc cdmmsunhot · bàn Tài Xỉu #4225xxx
 * ============================================================
 *  v3 — sửa lỗi "chưa đủ dữ liệu / history rỗng" trên Cloudflare:
 *
 *  1) Socket mở bằng cách Cloudflare hỗ trợ chính thức:
 *       fetch(url, { headers: { Upgrade: 'websocket' } }) -> resp.webSocket.accept()
 *     (cách cũ `new WebSocket()` bị lỗi/không ổn định trên Workers -> không có dữ liệu)
 *     vẫn giữ fallback `new WebSocket()` nếu runtime không trả webSocket.
 *
 *  2) Mỗi request TỰ ĐỒNG BỘ (không phụ thuộc isolate có bị thu hồi hay không):
 *     login -> mở socket -> gửi login frame -> xin snapshot (cmd 1005) -> lấy htr
 *     thử lại 2 lần, chờ tối đa ~14s, có log từng bước ở /debug.
 *
 *  3) Không còn trả "chưa đủ dữ liệu" khi chưa thực sự thử xong; lỗi trả kèm
 *     last_err để biết tắc ở bước nào.
 *
 *  Endpoints (giữ nguyên như bản cũ, thêm alias):
 *    GET /health                 trạng thái socket + phiên đang mở
 *    GET /api/history?limit=30   lịch sử (MỚI NHẤT Ở TRÊN), max 2000
 *       &order=oldest            đổi sang cũ -> mới
 *    GET /api/latest             phiên vừa có kết quả
 *    GET /api/predict            dự đoán phiên tiếp theo + kiểu cầu
 *    GET /api/stats?limit=300    thống kê T/X/BÃO
 *    GET /debug                  log từng bước đồng bộ (khi cần soi lỗi)
 *
 *  v6: bỏ toàn bộ mô hình cũ, chỉ chạy 5 công thức (CT1..CT5) chủ shop đưa.
 *
 *  Env (tuỳ chọn — Cloudflare > Settings > Variables):
 *    TX_USER, TX_PASS, TX_BRAND, TX_PID
 *  Query override:
 *    ?token=<wsToken>            dùng token có sẵn, khỏi login
 *    ?user=...&pass=...          login bằng acc khác
 *    ?fresh=1                    bỏ cache trong isolate, đồng bộ lại từ đầu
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
  BRAND_NAME: 'SUNHOT',       // tên field hiện trong JSON /predict
  CONTACT: '@cskhzeuss9',     // giá trị đi kèm
};

const MAX_HIST = 1500;          // giữ tối đa bao nhiêu kỳ trong bộ nhớ
const SNAP_TTL = 20 * 1000;     // snapshot còn tươi trong bao lâu thì khỏi đồng bộ lại
const SYNC_BUDGET = 14000;      // thời gian tối đa 1 request bỏ ra để đồng bộ

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,OPTIONS',
  'Access-Control-Allow-Headers': '*',
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
};

/* ---------------------------- state ---------------------------- */
const S = () => (globalThis.__TX3 ??= {
  ws: null, transport: null, connecting: null,
  token: null, tokenAt: 0, info: null,
  hist: new Map(), sid: null, rmT: 0, gS: null, diceLive: null, lastResult: null, bets: null,
  connected: false, frames: 0, lastMsg: 0, lastErr: null, lastSnap: 0, polls: 0,
  steps: [], waiters: [], reqId: null, acc: null, accAt: 0,
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function logStep(name, ok, extra) {
  const s = S();
  s.steps.push({ t: new Date().toISOString(), name, ok: !!ok, extra: extra === undefined ? null : extra });
  if (s.steps.length > 40) s.steps.splice(0, s.steps.length - 40);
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
  logStep('login', true);
  return d;
}

/* --------------------------- ingest ---------------------------- */
const isBao = (d1, d2, d3) => d1 === d2 && d2 === d3;
const totalOf = (d1, d2, d3) => d1 + d2 + d3;
const resultOf = (d1, d2, d3) => {
  if (isBao(d1, d2, d3)) return 'BÃO';
  return totalOf(d1, d2, d3) >= 11 ? 'TÀI' : 'XỈU';   // bàn này: >= 11 là TÀI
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

  if (cmd === 1002) {                       // mở phiên mới
    if (o.sid) s.sid = Number(o.sid);
    s.diceLive = null; s.rmT = 0; s.gS = 1;
  } else if (cmd === 1008) {                // cược realtime
    if (o.sid) s.sid = Number(o.sid);
    if (Array.isArray(o.gi)) s.bets = o.gi;
    s.gS = 1;
  } else if (cmd === 1003) {                // đang lắc / lộ xúc xắc
    s.diceLive = { d1: Number(o.d1), d2: Number(o.d2), d3: Number(o.d3) };
    s.gS = 3;
  } else if (cmd === 1004) {                // trả kết quả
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

/* ===================== predict · CÔNG THỨC SUNHOT (v6) ===================== */
/* Đã XOÁ toàn bộ mô hình cũ (bệt / markov / n-gram / lag / stacking).
   Giờ chỉ chạy đúng 5 công thức chủ shop đưa:
     1) số cuối phiên + số đầu phiên + xúc xắc lớn nhất -> chẵn XỈU / lẻ TÀI
     2) số cuối phiên + số đầu phiên + xúc xắc bé nhất  -> chẵn XỈU / lẻ TÀI
     3) số cuối phiên + xúc xắc lớn nhất                -> chẵn XỈU / lẻ TÀI
     4) số cuối phiên + xúc xắc bé nhất                 -> chẵn XỈU / lẻ TÀI
     5) như code chủ shop: số cuối + xúc xắc lớn nhất, độ tin cậy 70–85 nếu tổng kỳ
        vừa mở cùng chẵn/lẻ với công thức, ngược lại 55–69.
   Tuyến chính = công thức 5 (= công thức 3, đúng như code chủ shop gửi). */

const sideOf = (r) => (totalOf(r.d1, r.d2, r.d3) >= 11 ? 'T' : 'X');

const lastDigit = (sid) => Number(String(sid).slice(-1));
const firstDigit = (sid) => Number(String(sid)[0]);
const paritySide = (sum) => (sum % 2 === 0 ? 'X' : 'T');   // chẵn -> XỈU, lẻ -> TÀI

/* 5 công thức tính từ 1 kỳ ĐÃ MỞ (dùng để dự đoán kỳ kế tiếp) */
function formulas(r) {
  const L = lastDigit(r.sid), F = firstDigit(r.sid);
  const dice = [r.d1, r.d2, r.d3];
  const mx = Math.max(...dice), mn = Math.min(...dice);
  const tong = r.d1 + r.d2 + r.d3;
  const s1 = L + F + mx, s2 = L + F + mn, s3 = L + mx, s4 = L + mn;
  return {
    ct1: { side: paritySide(s1), sum: s1 },
    ct2: { side: paritySide(s2), sum: s2 },
    ct3: { side: paritySide(s3), sum: s3 },
    ct4: { side: paritySide(s4), sum: s4 },
    ct5: { side: paritySide(s3), sum: s3 },
    meta: { L, F, mx, mn, tong, sid: r.sid },
  };
}

/* độ tin cậy: giữ đúng thang của chủ shop (70–85 khi cùng chẵn/lẻ với tổng kỳ vừa mở,
   55–69 khi ngược), nhưng sinh CỐ ĐỊNH theo số phiên — không nhảy loạn mỗi lần gọi. */
function stableConf(phien, min, max) {
  const str = String(phien == null ? '' : phien);
  let h = 2166136261;
  for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619); }
  const r = ((h >>> 0) % 10000) / 10000;
  return +(min + r * (max - min)).toFixed(1);
}

const SIDE_LABEL = { T: 'TÀI', X: 'XỈU' };

function predict(full = false) {
  const rounds = histArr();
  const s = S();
  if (rounds.length < 2) return null;

  const prev = rounds[rounds.length - 1];          // kỳ vừa mở
  const f = formulas(prev);
  const nextSid = openSid();

  const pick = f.ct5.side;                          // tuyến chính: công thức 5 (=3)
  const formulaIsEven = f.ct5.sum % 2 === 0;
  const tongIsEven = f.meta.tong % 2 === 0;
  const sameParity = formulaIsEven === tongIsEven;
  const conf = sameParity ? stableConf(nextSid, 70, 85) : stableConf(nextSid, 55, 69);
  const duDoan = SIDE_LABEL[pick];
  const cau = `CT5 · ${f.meta.L}+${f.meta.mx}=${f.ct5.sum} ${formulaIsEven ? 'chẵn' : 'lẻ'} → ${duDoan}`;

  const out = {
    ok: true,
    [CFG.BRAND_NAME || 'BRAND']: CFG.CONTACT || null,
    phien_tiep_theo: nextSid,
    du_doan: duDoan,
    do_tin_cay: conf,
    cau_: cau,
  };
  if (!full) return out;

  const votes = ['ct1', 'ct2', 'ct3', 'ct4'].map((k) => f[k].side);
  const nT = votes.filter((v) => v === 'T').length;

  out.phien_dang_mo = nextSid;
  out.giay_con_lai = Math.max(0, Math.round(s.rmT / 1000));
  out.trang_thai_ban = ({ 1: 'MO_CUOC', 2: 'KHOA_CUOC', 3: 'LAC', 4: 'TRA_KET_QUA' })[s.gS] || null;
  out.ky_vua_mo = shape(prev);
  out.chi_tiet = {
    so_cuoi_phien: f.meta.L,
    so_dau_phien: f.meta.F,
    xuc_xac_lon_nhat: f.meta.mx,
    xuc_xac_be_nhat: f.meta.mn,
    tong_ky_vua_mo: f.meta.tong,
    cung_chan_le_voi_tong: sameParity,
    cong_thuc: {
      ct1: { phep: `${f.meta.L}+${f.meta.F}+${f.meta.mx}=${f.ct1.sum}`, du_doan: SIDE_LABEL[f.ct1.side] },
      ct2: { phep: `${f.meta.L}+${f.meta.F}+${f.meta.mn}=${f.ct2.sum}`, du_doan: SIDE_LABEL[f.ct2.side] },
      ct3: { phep: `${f.meta.L}+${f.meta.mx}=${f.ct3.sum}`, du_doan: SIDE_LABEL[f.ct3.side] },
      ct4: { phep: `${f.meta.L}+${f.meta.mn}=${f.ct4.sum}`, du_doan: SIDE_LABEL[f.ct4.side] },
      ct5: { phep: `${f.meta.L}+${f.meta.mx}=${f.ct5.sum}`, du_doan: SIDE_LABEL[f.ct5.side] },
    },
    dong_thuan: `${nT}/4 công thức ra TÀI`,
    so_ky_phan_tich: rounds.length,
  };
  return out;
}

/* walk-forward: đo THẬT từng công thức trên chính bàn này (chỉ dùng dữ liệu quá khứ) */
function walkForward(rounds, steps = 400) {
  const keys = ['ct1', 'ct2', 'ct3', 'ct4', 'ct5'];
  const hit = {}, n = { ct1: 0, ct2: 0, ct3: 0, ct4: 0, ct5: 0 };
  keys.forEach((k) => { hit[k] = 0; });
  const bucket = { cung_chan_le: { hit: 0, n: 0 }, khac_chan_le: { hit: 0, n: 0 } };

  const start = Math.max(1, rounds.length - steps - 1);
  for (let i = start; i < rounds.length; i++) {
    const f = formulas(rounds[i - 1]);
    const y = sideOf(rounds[i]);
    for (const k of keys) { n[k]++; if (f[k].side === y) hit[k]++; }

    const same = ((f.meta.L + f.meta.mx) % 2 === 0) === (f.meta.tong % 2 === 0);
    const b = same ? bucket.cung_chan_le : bucket.khac_chan_le;
    b.n++; if (f.ct5.side === y) b.hit++;
  }

  const pct = (h, t) => (t ? +(100 * h / t).toFixed(2) : null);
  const cung = bucket.cung_chan_le, khac = bucket.khac_chan_le;
  cung.do_chinh_xac = pct(cung.hit, cung.n);
  khac.do_chinh_xac = pct(khac.hit, khac.n);

  return {
    so_ky: n.ct5,
    do_chinh_xac: pct(hit.ct5, n.ct5),
    tung_cong_thuc: {
      ct1: { do_chinh_xac: pct(hit.ct1, n.ct1), so_ky: n.ct1 },
      ct2: { do_chinh_xac: pct(hit.ct2, n.ct2), so_ky: n.ct2 },
      ct3: { do_chinh_xac: pct(hit.ct3, n.ct3), so_ky: n.ct3 },
      ct4: { do_chinh_xac: pct(hit.ct4, n.ct4), so_ky: n.ct4 },
      ct5: { do_chinh_xac: pct(hit.ct5, n.ct5), so_ky: n.ct5 },
    },
    theo_do_tin_cay: {
      cung_chan_le: cung,
      khac_chan_le: khac,
    },
  };
}

/* đo độ chính xác thật, cache 120s */
function accuracy(steps = 400) {
  const s = S();
  const now = Date.now();
  const key = 'acc' + steps;
  if (s[key] && s.accAt && now - s.accAt < 120000) return s[key];
  const rounds = histArr();
  if (rounds.length < 80) return { so_ky: 0, do_chinh_xac: null, ghi_chu: 'chưa đủ dữ liệu' };
  const r = walkForward(rounds, Math.min(2000, Math.max(50, steps)));
  if (r.so_ky) r.sai_so = +(100 * Math.sqrt(0.25 / r.so_ky)).toFixed(1);
  s[key] = r; s.accAt = now;
  return r;
}

/* ---------------------------- socket --------------------------- */
/* Cloudflare Workers: cách chính thức để mở WebSocket ra ngoài là fetch + Upgrade,
   rồi lấy resp.webSocket và accept(). `new WebSocket()` chỉ để fallback. */

function randKey() {
  const buf = new Uint8Array(16);
  crypto.getRandomValues(buf);
  let bin = '';
  for (let i = 0; i < buf.length; i++) bin += String.fromCharCode(buf[i]);
  return btoa(bin);
}

async function openSocket(url, timeoutMs = 8000) {
  let errA = null;

  // Cách 1 (ưu tiên trên Cloudflare): fetch https + Upgrade, có set User-Agent.
  // Server bàn này trả 403 nếu handshake KHÔNG có User-Agent -> đây là lý do bản cũ rỗng dữ liệu.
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
    else if (j[0] === 7 || (typeof p === 'string' && p)) { /* lỗi server */ }
  });

  let closed = false;
  wsOnClose(ws, () => {
    closed = true;
    s.connected = false;
    if (s.ws === ws) s.ws = null;
  });

  // hỏi snapshot định kỳ trong lúc còn sống (giữ phiên đang mở luôn tươi)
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

/* xin snapshot mới ngay (cmd 1005) và chờ tới khi nhận được */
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

/* đồng bộ đầy đủ, tự retry — dùng cho mọi request để không phụ thuộc isolate */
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

    // không có snapshot -> bỏ socket (có thể request-bound), login lại
    try { if (s.ws) s.ws.close(); } catch {}
    s.ws = null; s.connected = false; s.token = null;
  }

  return s.hist.size > 0;
}

/* phiên đang mở thật */
function openSid() {
  const s = S();
  const arr = histArr();
  const lastDone = arr.length ? arr[arr.length - 1].sid : null;
  if (s.sid && lastDone != null && s.sid > lastDone) return s.sid;
  if (s.sid && lastDone == null) return s.sid;
  return lastDone != null ? lastDone + 1 : (s.sid || null);
}

/* ---------------------------- router --------------------------- */
/* JSON gọn 1 dòng (mặc định) — thêm ?pretty=1 nếu muốn dễ đọc */
const json = (obj, status = 200) =>
  new Response(JSON.stringify(obj), { status, headers: CORS });
const jsonPretty = (obj, status = 200) =>
  new Response(JSON.stringify(obj, null, 2), { status, headers: CORS });

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });

    const bare = ('/' + url.pathname.replace(/^\/+|\/+$/g, '')).toLowerCase();
    const ALIAS = {
      '/health': '/health', '/heath': '/health', '/heal': '/health', '/api/health': '/health',
      '/history': '/api/history', '/api/history': '/api/history', '/lichsu': '/api/history',
      '/predict': '/api/predict', '/api/predict': '/api/predict', '/dudoan': '/api/predict',
      '/latest': '/api/latest', '/api/latest': '/api/latest', '/moinhat': '/api/latest',
      '/stats': '/api/stats', '/api/stats': '/api/stats', '/thongke': '/api/stats',
      '/debug': '/debug', '/api/debug': '/debug',
      '/accuracy': '/api/accuracy', '/api/accuracy': '/api/accuracy', '/do_chinh_xac': '/api/accuracy',
    };
    const path = ALIAS[bare] || bare;

    const cfg = {
      ...CFG,
      USER: (env && env.TX_USER) || url.searchParams.get('user') || CFG.USER,
      PASS: (env && env.TX_PASS) || url.searchParams.get('pass') || CFG.PASS,
      BRAND: (env && env.TX_BRAND) || CFG.BRAND,
      PLATFORM_ID: Number((env && env.TX_PID) || CFG.PLATFORM_ID),
    };

    const s = S();

    // Cloudflare: socket/stream tạo ở request này KHÔNG dùng được ở request khác.
    // -> mỗi request sở hữu socket riêng; dữ liệu (hist) thì vẫn cache được.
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

    const qt = url.searchParams.get('token');
    if (qt) {
      s.token = qt; s.tokenAt = Date.now();
      if (!s.info) s.info = { wsToken: qt };
    }

    if (path === '/') {
      return jsonPretty({
        ok: true,
        service: 'SUNHOT Tài Xỉu API · bàn #4225xxx · v6 (công thức)',
        endpoints: [
          '/health  (hoặc /heath)',
          '/api/history?limit=30  (hoặc /history)',
          '/api/latest  (hoặc /latest)',
          '/api/predict  (hoặc /predict) — JSON gọn 6 field (5 công thức)',
          '/api/predict?full=1 — bản đầy đủ: từng công thức ct1..ct5 + kỳ vừa mở',
          '/api/stats?limit=300  (hoặc /stats)',
          '/api/accuracy  — độ chính xác đo thật (walk-forward)',
          '/debug  (soi từng bước đồng bộ khi lỗi)',
        ],
        vi_du_predict: {
          ok: true,
          SUNHOT: '@cskhzeuss9',
          phien_tiep_theo: 4228175,
          du_doan: 'XỈU',
          do_tin_cay: 75.2,
          cau_: 'CT5 · 4+4=8 chẵn → XỈU',
        },
        ghi_chu_thuat_toan: 'công thức 5 = công thức 3 (số cuối phiên + xúc xắc lớn nhất). Chẵn -> XỈU, lẻ -> TÀI. Xem /api/accuracy để biết nó ăn bao nhiêu % trên chính bàn này.',
        ghi_chu: 'lịch sử trả về MỚI NHẤT Ở TRÊN (thêm &order=oldest để đảo)',
      });
    }

    const NEED = ['/health', '/api/history', '/api/latest', '/api/predict', '/api/stats', '/debug', '/api/accuracy'];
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
      const full = url.searchParams.get('full') === '1' || url.searchParams.get('chi_tiet') === '1';
      const p = predict(full);
      if (!p) return json({ ok: false, error: 'chưa đủ dữ liệu để dự đoán', so_ky: s.hist.size, last_err: s.lastErr, xem: '/debug' }, 503);
      return json(p);
    }

    if (path === '/api/accuracy') {
      const a = accuracy(Number(url.searchParams.get('steps') || 400));
      return json({
        ok: a.so_ky > 0,
        ban: 'sunhot #4225xxx',
        phuong_phap: 'walk-forward trên 5 công thức (chỉ dùng dữ liệu quá khứ, không nhìn trước)',
        ...a,
        ghi_chu: 'đo trên dữ liệu thật của chính bàn này — số ở đây là số thật, không phải lời hứa',
      });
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

    return json({
      ok: false,
      error: 'not found',
      duong_dan_ban_goi: url.pathname,
      goi_dung: [
        '/health hoặc /heath',
        '/api/history?limit=30 hoặc /history?limit=30',
        '/api/latest hoặc /latest',
        '/api/predict hoặc /predict  (?full=1 để lấy bản đầy đủ)',
        '/api/accuracy hoặc /accuracy',
        '/api/stats?limit=300 hoặc /stats?limit=300',
        '/debug',
      ],
      vi_du: 'https://<worker>.workers.dev/predict',
    }, 404);
  },
};
