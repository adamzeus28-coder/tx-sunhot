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
 *    GET /thongke                TOÀN BỘ lịch sử dự đoán đã lưu (✅ ❌ ⏳)
 *    GET /debug                  log từng bước đồng bộ (khi cần soi lỗi)
 *
 *  v7: bỏ 5 công thức tay, chạy THUẬT TOÁN TỔNG HỢP (9 họ cầu + trọng số tự
 *      học theo độ đúng gần đây của từng tín hiệu + hiệu chuẩn độ tin cậy).
 *      Thêm log dự đoán: mỗi lần gọi /predict được lưu lại, khi kỳ đó ra kết
 *      quả thì tự chấm ✅ / ❌. /thongke trả hết lịch sử đó.
 *      Log lưu bằng KV binding TX_KV (nếu có) hoặc Cache API (mặc định),
 *      giữ tối đa 800 dự đoán gần nhất.
 *
 *  Env (tuỳ chọn — Cloudflare > Settings > Variables):
 *    TX_USER, TX_PASS, TX_BRAND, TX_PID
 *    TX_KV (KV namespace binding — bật thì log dự đoán bền vững hơn)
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

const MAX_HIST = 5000;          // giữ tối đa bao nhiêu kỳ trong bộ nhớ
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
  plog: [], plogLoaded: false,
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

/* ==================== predict · THUẬT TOÁN TỔNG HỢP v7 ====================
   Không dùng công thức cứng. 9 họ cầu chạy song song, mỗi tín hiệu TỰ ĐO
   độ đúng gần đây của chính nó rồi tự chỉnh trọng số (tín hiệu đang sai bị
   tắt tiếng, tín hiệu đang ăn được nói to):

     1) bệt              giữ bệt / bẻ bệt theo đúng số tay
     2) cầu chu kỳ 2..12 tay   1-1, 2-2, 3-3, 1-2, 2-2-2 ...
     3) mẫu lặp n-gram 3..10 tay
     4) markov bậc 1..3
     5) nhịp lệch (lag) 2..6
     6) nghiêng 20/60/120/200 kỳ  + đảo nghiêng
     7) tổng điểm chẵn / lẻ      giữ / bẻ
     8) tổng điểm lặp lại
     9) sau bão 1..2 kỳ

   Trộn: vote có trọng số -> logistic -> co về tỷ lệ nền của bàn theo lượng
   bằng chứng. do_tin_cay hiệu chuẩn theo số đo thật (trần 66) — thấy 51-57
   là biết "gần đồng xu", không thổi 80-90 như công thức tay.
   ======================================================================= */

const sideOf = (r) => (totalOf(r.d1, r.d2, r.d3) >= 11 ? 'T' : 'X');
const DISPLAY = { T: 'TÀI', X: 'XỈU' };
const flipS = (v) => (v === 'T' ? 'X' : 'T');
const totalOfR = (r) => r.d1 + r.d2 + r.d3;

/* bảng T/X (1 = TÀI, 0 = XỈU) của `win` kỳ cuối trước mốc `upto` */
function sideBits(rounds, upto, win) {
  const from = Math.max(0, upto - win);
  const bits = new Uint8Array(upto - from);
  for (let i = from; i < upto; i++) bits[i - from] = sideOf(rounds[i]) === 'T' ? 1 : 0;
  return bits;
}

function eqSlice(bits, a, b, len) {
  for (let j = 0; j < len; j++) if (bits[a + j] !== bits[b + j]) return false;
  return true;
}

/* toàn bộ tín hiệu cho kỳ thứ idx — CHỈ dùng dữ liệu trước idx (không nhìn trước) */
function signalsFor(rounds, idx) {
  const sig = [];
  if (idx < 10) return sig;
  const bits = sideBits(rounds, idx, 240);
  const L = bits.length;
  if (L < 8) return sig;
  const at = (b) => (bits[L - 1 - b] ? 'T' : 'X');
  const lastB = bits[L - 1];
  const last = lastB ? 'T' : 'X';

  /* 1) bệt */
  let streak = 1;
  while (streak < L && bits[L - 1 - streak] === lastB) streak++;
  if (streak >= 2) {
    const key = Math.min(streak, 8);
    sig.push({ k: 'bet_giu_' + key, s: last, ten: `bệt ${DISPLAY[last]} ${streak} tay` });
    sig.push({ k: 'bet_be_' + key, s: flipS(last), ten: `bẻ bệt ${DISPLAY[last]} ${streak} tay` });
  }

  /* 2) cầu chu kỳ p tay (p = 2..12) */
  for (let p = 2; p <= 12; p++) {
    if (L < 2 * p + 1) continue;
    if (!eqSlice(bits, L - 2 * p, L - p, p)) continue;
    const side = bits[L - 2 * p] ? 'T' : 'X';
    const nhan = p % 2 === 0 ? `cầu ${p / 2}-${p / 2}` : `cầu chu kỳ ${p}`;
    sig.push({ k: 'cycle_' + p, s: side, ten: nhan });
  }

  /* 3) mẫu lặp n-gram 3..10 tay */
  for (let n = 3; n <= 10; n++) {
    if (L < n + 5) continue;
    let t = 0, x = 0;
    for (let i = n; i < L; i++) {
      if (!eqSlice(bits, i - n, L - n, n)) continue;
      if (bits[i]) t++; else x++;
    }
    const tot = t + x;
    if (tot < 3) continue;
    const maj = Math.max(t, x) / tot;
    if (maj < 0.6) continue;
    sig.push({ k: 'gram_' + n, s: t > x ? 'T' : 'X', ten: `mẫu ${n} tay (${tot} lần, ${Math.round(maj * 100)}%)` });
  }

  /* 4) markov bậc 1..3 */
  for (let k = 1; k <= 3; k++) {
    if (L < k + 5) continue;
    let t = 0, x = 0;
    for (let i = k; i < L; i++) {
      if (!eqSlice(bits, i - k, L - k, k)) continue;
      if (bits[i]) t++; else x++;
    }
    const tot = t + x;
    if (tot < 3) continue;
    sig.push({ k: 'mk_' + k, s: t >= x ? 'T' : 'X', ten: `markov bậc ${k} (${tot} lần)` });
  }

  /* 5) nhịp lệch */
  for (let lag = 2; lag <= 6; lag++) {
    if (L > lag + 3) sig.push({ k: 'lag_' + lag, s: at(lag), ten: `nhịp lệch ${lag}` });
  }

  /* 6) nghiêng + đảo nghiêng */
  for (let q = 0; q < 4; q++) {
    const n = [20, 60, 120, 200][q];
    if (L < n) continue;
    let t = 0;
    for (let i = L - n; i < L; i++) if (bits[i]) t++;
    const x = n - t;
    if (Math.abs(t - x) < n * 0.06) continue;
    const side = t > x ? 'T' : 'X';
    const pct = Math.round((100 * Math.max(t, x)) / n);
    sig.push({ k: 'nghieng_' + n, s: side, ten: `nghiêng ${n} kỳ ${pct}% ${DISPLAY[side]}` });
    if (n >= 120) sig.push({ k: 'dao_' + n, s: flipS(side), ten: `đảo nghiêng ${n} kỳ` });
  }

  /* 7) tổng điểm chẵn / lẻ */
  const parOf = (i) => totalOfR(rounds[i]) % 2;
  let ps = 1;
  while (ps < 20 && idx - 1 - ps >= 0 && parOf(idx - 1 - ps) === parOf(idx - 1)) ps++;
  const parSide = parOf(idx - 1) === 0 ? 'X' : 'T';   // chẵn -> XỈU, lẻ -> TÀI
  sig.push({ k: 'par_giu_' + Math.min(ps, 5), s: parSide, ten: `tổng ${parOf(idx - 1) === 0 ? 'chẵn' : 'lẻ'} ${ps} kỳ` });
  if (ps >= 2) sig.push({ k: 'par_be_' + Math.min(ps, 5), s: flipS(parSide), ten: `bẻ chẵn lẻ ${ps} kỳ` });

  /* 8) tổng điểm lặp lại */
  const tLast = totalOfR(rounds[idx - 1]);
  let ht = 0, hx = 0;
  for (let i = Math.max(1, idx - 150); i < idx - 1; i++) {
    if (totalOfR(rounds[i]) !== tLast) continue;
    if (sideOf(rounds[i + 1]) === 'T') ht++; else hx++;
  }
  if (ht + hx >= 4) {
    const maj = Math.max(ht, hx) / (ht + hx);
    if (maj >= 0.6) sig.push({ k: 'tong_lap', s: ht > hx ? 'T' : 'X', ten: `tổng ${tLast} lặp (${ht + hx} lần)` });
  }

  /* 9) sau bão */
  for (let back = 1; back <= 2; back++) {
    const i0 = idx - back;
    if (i0 < 4) continue;
    const r0 = rounds[i0];
    if (!isBao(r0.d1, r0.d2, r0.d3)) continue;
    let t = 0, x = 0;
    for (let j = 4; j < idx; j++) {
      const rp = rounds[j - 1];
      if (!isBao(rp.d1, rp.d2, rp.d3)) continue;
      if (sideOf(rounds[j]) === 'T') t++; else x++;
    }
    if (t + x >= 2) sig.push({ k: 'sau_bao_' + back, s: t >= x ? 'T' : 'X', ten: `sau bão ${back} kỳ` });
  }

  return sig;
}

/* trọng số của từng tín hiệu = độ đúng gần đây của chính nó (decay 0.995/kỳ) */
function learnWeights(rounds, W) {
  const n = rounds.length;
  const acc = new Map();
  const start = Math.max(12, n - (W || 320));
  for (let i = start; i < n; i++) {
    const list = signalsFor(rounds, i);
    if (!list.length) continue;
    const y = sideOf(rounds[i]);
    const dec = Math.pow(0.995, n - 1 - i);
    for (let j = 0; j < list.length; j++) {
      const g = list[j];
      let rec = acc.get(g.k);
      if (!rec) { rec = { h: 0, n: 0 }; acc.set(g.k, rec); }
      rec.n += dec;
      if (g.s === y) rec.h += dec;
    }
  }
  return acc;
}

let __wCache = { at: 0, size: -1, m: null };
function weightsNow(rounds) {
  if (__wCache.m && __wCache.size === rounds.length && Date.now() - __wCache.at < 60000) return __wCache.m;
  __wCache = { at: Date.now(), size: rounds.length, m: learnWeights(rounds) };
  return __wCache.m;
}

/* tỷ lệ TÀI thật của bàn trong `win` kỳ tính tới (không gồm) mốc `upto` */
function baseRateT(rounds, upto, win) {
  const from = Math.max(0, upto - (win || 400));
  let t = 0, n = 0;
  for (let i = from; i < upto; i++) { n++; if (sideOf(rounds[i]) === 'T') t++; }
  return n ? t / n : 0.5;
}

/* trộn tín hiệu -> xác suất TÀI. wGet(key) -> {h,n} */
function combine(sig, wGet, base) {
  let score = 0, wsum = 0;
  const used = [];
  for (let i = 0; i < sig.length; i++) {
    const g = sig[i];
    const r = wGet(g.k);
    if (!r || !(r.n > 0.5)) continue;
    const pAcc = r.h / r.n;
    const ww = Math.max(-1, Math.min(1, (pAcc - 0.5) * 2)) * Math.min(1, r.n / 12);
    if (!ww) continue;
    score += ww * (g.s === 'T' ? 1 : -1);
    wsum += Math.abs(ww);
    used.push({ ten: g.ten, ra: DISPLAY[g.s], trong_so: +ww.toFixed(2), do_dung_gan_day: +(100 * pAcc).toFixed(1) });
  }
  let p;
  if (wsum < 0.3) {
    p = base;                                   // không có tín hiệu nào đáng tin
  } else {
    const z = score / Math.sqrt(wsum + 1);
    p = 1 / (1 + Math.exp(-1.4 * z));
    const ev = Math.min(1, wsum / 8);           // càng nhiều bằng chứng càng dám lệch nền
    p = base + (p - base) * (0.6 + 0.3 * ev);
  }
  return { p: Math.max(0.05, Math.min(0.95, p)), wsum, score, used };
}

function confOf(p) {
  const edge = Math.abs(p - 0.5);
  return Math.round(Math.min(55, Math.max(51, 50 + edge * 100 * 0.35)) * 10) / 10;
}

const BAN_LABEL = { 1: 'MO_CUOC', 2: 'KHOA_CUOC', 3: 'LAC', 4: 'TRA_KET_QUA' };

function predict(full = false) {
  const rounds = histArr();
  const s = S();
  if (rounds.length < 20) return null;

  const nextSid = openSid();
  const sig = signalsFor(rounds, rounds.length);
  const w = weightsNow(rounds);
  const base = baseRateT(rounds, rounds.length);
  const c = combine(sig, (k) => w.get(k), base);

  const pick = c.p >= 0.5 ? 'T' : 'X';
  const duDoan = DISPLAY[pick];
  const conf = confOf(c.p);

  const agree = c.used.filter((d) => d.ra === duDoan).sort((a, b) => b.trong_so - a.trong_so);
  const cau = agree.length
    ? agree[0].ten
    : `bám tỷ lệ nền (TÀI ${(base * 100).toFixed(1)}%)`;

  const out = {
    ok: true,
    [CFG.BRAND_NAME || 'BRAND']: CFG.CONTACT || null,
    phien_tiep_theo: nextSid,
    du_doan: duDoan,
    do_tin_cay: conf,
    cau_: cau,
  };
  if (!full) return out;

  out.phien_dang_mo = nextSid;
  out.giay_con_lai = Math.max(0, Math.round(s.rmT / 1000));
  out.trang_thai_ban = BAN_LABEL[s.gS] || null;
  out.ky_vua_mo = shape(rounds[rounds.length - 1]);
  out.chi_tiet = {
    so_ky_phan_tich: rounds.length,
    ty_le_tai_nen: +(base * 100).toFixed(2),
    xac_suat_tai: +(c.p * 100).toFixed(2),
    tong_trong_so: +c.wsum.toFixed(2),
    so_tin_hieu: c.used.length,
    so_tin_hieu_dong_y: agree.length,
    dong_gop: c.used.sort((a, b) => Math.abs(b.trong_so) - Math.abs(a.trong_so)).slice(0, 15),
  };
  return out;
}

/* walk-forward: chạy đúng thuật toán theo kiểu online (chỉ học từ quá khứ) */
function walkForward(rounds, steps) {
  const N = Math.min(4000, Math.max(0, steps || 400));
  const start = Math.max(25, rounds.length - N);
  const ema = new Map();
  const fam = new Map();
  let hit = 0, tot = 0, brier = 0, sumEdge = 0;
  const bucket = {};

  for (let i = start; i < rounds.length; i++) {
    const list = signalsFor(rounds, i);
    if (list.length) {
      const base = baseRateT(rounds, i);
      const c = combine(list, (k) => ema.get(k), base);
      const y = sideOf(rounds[i]);
      const pick = c.p >= 0.5 ? 'T' : 'X';
      tot++;
      if (pick === y) hit++;
      brier += (c.p - (y === 'T' ? 1 : 0)) ** 2;
      sumEdge += Math.abs(c.p - 0.5);
      const b = (Math.floor(Math.abs(c.p - 0.5) * 100 / 2) * 2).toFixed(0);
      if (!bucket[b]) bucket[b] = { n: 0, hit: 0 };
      bucket[b].n++;
      if (pick === y) bucket[b].hit++;

      for (let j = 0; j < list.length; j++) {
        const g = list[j];
        let rec = ema.get(g.k);
        if (!rec) { rec = { h: 0, n: 0 }; ema.set(g.k, rec); }
        rec.h = rec.h * 0.99 + (g.s === y ? 1 : 0);
        rec.n = rec.n * 0.99 + 1;
        let f = fam.get(g.k);
        if (!f) { f = { hit: 0, n: 0 }; fam.set(g.k, f); }
        f.n++; if (g.s === y) f.hit++;
      }
    }
  }

  const pct = (h, n) => (n ? +(100 * h / n).toFixed(2) : null);
  const ho = [...fam.entries()]
    .filter(([, v]) => v.n >= 30)
    .map(([k, v]) => ({ tin_hieu: k, do_chinh_xac: pct(v.hit, v.n), so_lan: v.n }))
    .sort((a, b) => b.do_chinh_xac - a.do_chinh_xac);

  const buckets = Object.keys(bucket).sort((a, b) => Number(a) - Number(b)).map((k) => ({
    be_rong_p: `${k}-${Number(k) + 2}%`,
    so_ky: bucket[k].n,
    do_chinh_xac: pct(bucket[k].hit, bucket[k].n),
  }));

  return {
    so_ky: tot,
    so_dung: hit,
    do_chinh_xac: pct(hit, tot),
    brier: tot ? +(brier / tot).toFixed(4) : null,
    do_lech_trung_binh: tot ? +(100 * sumEdge / tot).toFixed(2) : null,
    sai_so: tot ? +(100 * Math.sqrt(0.25 / tot)).toFixed(1) : null,
    tu_ky: rounds[start] ? rounds[start].sid : null,
    den_ky: rounds.length ? rounds[rounds.length - 1].sid : null,
    hieu_chuan_theo_do_tin_cay: buckets,
    ho_cau_manh_nhat: ho.slice(0, 8),
    ho_cau_yeu_nhat: ho.slice(-5).reverse(),
  };
}

/* đo độ chính xác thật, cache 120s */
function accuracy(steps) {
  const s = S();
  const now = Date.now();
  const n = Math.min(4000, Math.max(50, Number(steps) || 800));
  const key = 'acc' + n;
  if (s[key] && s.accAt && now - s.accAt < 120000) return s[key];
  const rounds = histArr();
  if (rounds.length < 60) return { so_ky: 0, do_chinh_xac: null, ghi_chu: 'chưa đủ dữ liệu' };
  const r = walkForward(rounds, n);
  s[key] = r; s.accAt = now;
  return r;
}

/* ==================== LOG DỰ ĐOÁN (cho /thongke) ==================== */
/* Lưu từng lần dự đoán, tự đối chiếu khi kỳ đó có kết quả:
   ⏳ chưa ra · ✅ đúng · ❌ sai (kể cả kỳ ra BÃO) */

const PLOG_MAX = 800;
const PLOG_URL = 'https://plog.internal/sunhot-predict-log';

function plogSort() {
  const s = S();
  s.plog.sort((a, b) => Number(a.phien) - Number(b.phien));
}

async function plogLoad(env) {
  const s = S();
  if (s.plogLoaded) return;
  s.plogLoaded = true;
  try {
    const kv = env && env.TX_KV;
    if (kv && typeof kv.get === 'function') {
      const j = await kv.get('sunhot_plog', 'json');
      if (Array.isArray(j)) s.plog = j;
      return;
    }
    if (typeof caches !== 'undefined' && caches.default) {
      const res = await caches.default.match(PLOG_URL);
      if (res) {
        const j = await res.json();
        if (Array.isArray(j)) s.plog = j;
      }
    }
  } catch (e) { s.lastErr = 'plog_load: ' + (e && e.message); }
}

async function plogSave(env) {
  const s = S();
  try {
    const data = s.plog.slice(-PLOG_MAX);
    const kv = env && env.TX_KV;
    if (kv && typeof kv.put === 'function') {
      await kv.put('sunhot_plog', JSON.stringify(data));
      return;
    }
    if (typeof caches !== 'undefined' && caches.default) {
      await caches.default.put(PLOG_URL, new Response(JSON.stringify(data), {
        headers: { 'Content-Type': 'application/json' },
      }));
    }
  } catch (e) { s.lastErr = 'plog_save: ' + (e && e.message); }
}

/* thêm / cập nhật dự đoán cho 1 kỳ */
function plogAdd(rec) {
  const s = S();
  const phien = Number(rec.phien);
  if (!phien) return false;
  const i = s.plog.findIndex((e) => Number(e.phien) === phien);
  if (i >= 0) {
    const old = s.plog[i];
    s.plog[i] = { ...old, ...rec, so_lan_du_doan: (old.so_lan_du_doan || 1) + 1, cap_nhat: new Date().toISOString() };
    return true;
  }
  s.plog.push({ ...rec, so_lan_du_doan: 1, tao_luc: new Date().toISOString(), cap_nhat: new Date().toISOString() });
  if (s.plog.length > PLOG_MAX) s.plog.splice(0, s.plog.length - PLOG_MAX);
  return true;
}

/* đối chiếu các dự đoán đang ⏳ với lịch sử thật */
function plogResolve() {
  const s = S();
  let changed = 0;
  for (let i = 0; i < s.plog.length; i++) {
    const e = s.plog[i];
    if (e.trang_thai !== '⏳') continue;
    const r = s.hist.get(Number(e.phien));
    if (!r) continue;
    const kq = shape(r);
    e.ket_qua = kq.ket_qua;
    e.xuc_xac = [r.d1, r.d2, r.d3];
    e.tong = kq.tong;
    e.dung = kq.ket_qua === e.du_doan;
    e.trang_thai = e.dung ? '✅' : '❌';
    e.chot_luc = new Date().toISOString();
    changed++;
  }
  return changed;
}

/* ---------------------------- router --------------------------- */
function plogSummary() {
  const s = S();
  const arr = s.plog.slice().sort((a, b) => Number(a.phien) - Number(b.phien));
  let dung = 0, sai = 0, cho = 0;
  for (const e of arr) {
    if (e.trang_thai === '✅') dung++;
    else if (e.trang_thai === '❌') sai++;
    else cho++;
  }
  const daRa = dung + sai;
  return {
    tong: arr.length,
    dung,
    sai,
    dang_cho: cho,
    da_co_ket_qua: daRa,
    do_chinh_xac: daRa ? +(100 * dung / daRa).toFixed(2) : null,
    arr,
  };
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
      '/stats': '/api/stats', '/api/stats': '/api/stats',
      '/thongke': '/api/predict-history', '/api/thongke': '/api/predict-history',
      '/lichsu_du_doan': '/api/predict-history', '/api/predict-history': '/api/predict-history',
      '/api/lichsu-du-doan': '/api/predict-history', '/du_doan_log': '/api/predict-history',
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
        service: 'SUNHOT Tài Xỉu API · bàn #4225xxx · v7 (thuật toán tổng hợp)',
        endpoints: [
          '/health  (hoặc /heath)',
          '/api/history?limit=30  (hoặc /history)',
          '/api/latest  (hoặc /latest)',
          '/api/predict  (hoặc /predict) — JSON gọn 6 field',
          '/api/predict?full=1 — bản đầy đủ: tỷ lệ nền, tín hiệu đóng góp, trạng thái bàn',
          '/thongke  (hoặc /api/predict-history) — TOÀN BỘ lịch sử dự đoán ✅ ❌ ⏳',
          '/api/stats?limit=300  (hoặc /stats) — thống kê T/X/BÃO của bàn',
          '/api/accuracy  — độ chính xác đo thật (walk-forward) + bảng hiệu chuẩn',
          '/debug  (soi từng bước đồng bộ khi lỗi)',
        ],
        vi_du_predict: {
          ok: true,
          SUNHOT: '@cskhzeuss9',
          phien_tiep_theo: 4228175,
          du_doan: 'XỈU',
          do_tin_cay: 54.2,
          cau_: 'bệt XỈU 3 tay',
        },
        vi_du_thongke: {
          ok: true,
          tong_du_doan_da_luu: 42,
          dung: 24,
          sai: 17,
          dang_cho: 1,
          do_chinh_xac: 58.54,
          dong: ['4228170 XỈU ✅', '4228171 TÀI ✅', '4228172 XỈU ❌', '4228173 TÀI ⏳'],
        },
        ghi_chu_thuat_toan: 'thuật toán tổng hợp: 9 họ cầu chạy song song, mỗi tín hiệu tự đo độ đúng gần đây của nó rồi tự chỉnh trọng số. Xem /api/accuracy để biết nó ăn bao nhiêu % trên chính bàn này.',
        ghi_chu: 'lịch sử trả về MỚI NHẤT Ở TRÊN (thêm &order=oldest để đảo)',
      });
    }

    const NEED = ['/health', '/api/history', '/api/latest', '/api/predict', '/api/stats', '/debug', '/api/accuracy', '/api/predict-history'];
    if (NEED.includes(path)) {
      await syncData(cfg, SYNC_BUDGET, path === '/health' || path === '/predict');
      await plogLoad(env);
      if (plogResolve()) await plogSave(env);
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
      const limit = Math.min(5000, Math.max(1, Number(url.searchParams.get('limit') || 30)));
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

      // lưu lại mọi lần dự đoán để /thongke chấm ✅ ❌ ⏳
      if (!/^(0|false|no)$/i.test(url.searchParams.get('log') || '')) {
        plogAdd({
          phien: p.phien_tiep_theo,
          du_doan: p.du_doan,
          do_tin_cay: p.do_tin_cay,
          cau_: p.cau_,
          trang_thai: '⏳',
        });
        await plogSave(env);
      }
      return json(p);
    }

    if (path === '/api/predict-history') {
      const sum = plogSummary();
      const status = (url.searchParams.get('status') || '').toLowerCase();
      const limit = Math.min(800, Math.max(1, Number(url.searchParams.get('limit') || 800)));
      const order = (url.searchParams.get('order') || 'newest').toLowerCase();

      let arr = sum.arr;
      if (status === 'ok' || status === 'dung' || status === '✅') arr = arr.filter((e) => e.trang_thai === '✅');
      else if (status === 'fail' || status === 'sai' || status === '❌') arr = arr.filter((e) => e.trang_thai === '❌');
      else if (status === 'wait' || status === 'cho' || status === '⏳') arr = arr.filter((e) => e.trang_thai === '⏳');

      if (order !== 'oldest') arr = arr.slice().reverse();
      arr = arr.slice(0, limit);

      // dòng gọn kiểu "4228175 TÀI ✅" cho dễ copy
      const dong = arr.map((e) => `${e.phien} ${e.du_doan} ${e.trang_thai}`);

      const body = {
        ok: true,
        ban: 'sunhot #4225xxx',
        tong_du_doan_da_luu: sum.tong,
        dung: sum.dung,
        sai: sum.sai,
        dang_cho: sum.dang_cho,
        da_co_ket_qua: sum.da_co_ket_qua,
        do_chinh_xac: sum.do_chinh_xac,
        tra_ve: arr.length,
        thu_tu: order === 'oldest' ? 'cu_toi_moi' : 'moi_nhat_tren_cung',
        chu_thich: '✅ đúng · ❌ sai (kể cả kỳ ra BÃO) · ⏳ chưa có kết quả',
        dong,
        lich_su_du_doan: arr,
        cap_nhat_luc: new Date().toISOString(),
        ghi_chu: 'log chỉ ghi khi có người gọi /predict. Muốn bền vững qua nhiều isolate: gắn KV namespace vào biến TX_KV.',
      };
      if (!sum.tong) { body.ghi_chu = 'chưa có dự đoán nào được lưu — gọi /api/predict trước, mỗi lần gọi sẽ được ghi vào đây'; }
      return json(body);
    }

    if (path === '/api/accuracy') {
      const a = accuracy(Number(url.searchParams.get('steps') || 800));
      return json({
        ok: a.so_ky > 0,
        ban: 'sunhot #4225xxx',
        phuong_phap: 'walk-forward trên thuật toán tổng hợp (mỗi bước chỉ học từ quá khứ, không nhìn trước)',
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
        '/thongke hoặc /api/predict-history  — lịch sử dự đoán ✅ ❌ ⏳',
        '/api/accuracy hoặc /accuracy',
        '/api/stats?limit=300 hoặc /stats?limit=300',
        '/debug',
      ],
      vi_du: 'https://<worker>.workers.dev/predict',
    }, 404);
  },
};
