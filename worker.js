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

/* --------------------------- predict · v4 --------------------------- */
/* Nâng cấp so với bản cũ:
   1) do_tin_cay được HIỆU CHUẨN theo số đo walk-forward thật, không còn thổi lên 78–89%.
   2) Thêm tín hiệu chẵn/lẻ (parity) + Markov bậc 2.
   3) Co xác suất về tỷ lệ thật của bàn (mỗi bàn lệch một ít) thay vì co về 0.5.
   4) Tên cầu rõ nghĩa: bệt / cầu 1-1 / cầu 2-2 / khớp mẫu.
   5) /predict trả JSON gọn; muốn bản đầy đủ thêm ?full=1.
*/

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

function markovProb(seq, order) {
  const n = seq.length;
  if (n < order + 8) return null;
  const tail = seq.slice(n - order).join('');
  let hitT = 0, tot = 0;
  for (let i = order; i < n; i++) {
    if (seq.slice(i - order, i).join('') === tail) { tot++; if (seq[i] === 'T') hitT++; }
  }
  if (tot < 8) return null;
  return { p: (hitT + 1) / (tot + 2), n: tot, order, tail };
}

function lagProb(seq, lag) {
  const n = seq.length;
  if (n < 16) return null;
  let hitT = 0, tot = 0;
  for (let i = lag; i < n; i++) if (seq[i - lag] === seq[n - 1]) { tot++; if (seq[i] === 'T') hitT++; }
  if (tot < 8) return null;
  return { p: (hitT + 1) / (tot + 2), n: tot, lag };
}

/* chẵn / lẻ: học P(kỳ tới chẵn) + P(TÀI | chẵn) & P(TÀI | lẻ) của chính bàn này */
function parityProb(totals) {
  const n = totals.length;
  if (n < 30) return null;
  const par = totals.map((t) => (t % 2 === 0 ? 'E' : 'O'));
  const last = par[n - 1];
  let samePar = 0, sameTot = 0;
  let eT = 0, eN = 0, oT = 0, oN = 0;
  for (let i = 1; i < n; i++) {
    if (par[i - 1] === last) { sameTot++; if (par[i] === last) samePar++; }
    if (par[i] === 'E') { eN++; if (totals[i] >= 11) eT++; } else { oN++; if (totals[i] >= 11) oT++; }
  }
  if (sameTot < 10 || eN < 8 || oN < 8) return null;
  const pSame = (samePar + 1) / (sameTot + 2);
  const pEven = last === 'E' ? pSame : 1 - pSame;
  const pTifE = (eT + 1) / (eN + 2);
  const pTifO = (oT + 1) / (oN + 2);
  return { p: pEven * pTifE + (1 - pEven) * pTifO, n: sameTot };
}

/* mô hình lõi: trộn có trọng số các tín hiệu, rồi co về tỷ lệ thật của bàn */
function model(seq, totals) {
  const n = seq.length;
  if (n < 12) return null;

  const cT = seq.filter((x) => x === 'T').length;
  const marg = (cT + 1) / (n + 2);          // tỷ lệ TÀI thật của bàn

  let wsum = 0, psum = 0;
  const signals = [];
  const add = (p, w, name) => {
    if (p == null || !isFinite(p)) return;
    signals.push({ n: name, p: +p.toFixed(3), w: +w.toFixed(2) });
    wsum += w; psum += p * w;
  };

  // khớp mẫu cầu dài (2..6 tay) — trọng số cao nhất cho mẫu dài
  const wK = { 6: 3.0, 5: 2.4, 4: 1.9, 3: 1.4, 2: 1.0 };
  let best = null;
  for (let k = 6; k >= 2; k--) {
    const mm = patternProb(seq, k);
    if (mm && mm.n >= 2) {
      add(mm.p, wK[k] * Math.min(1 + Math.log(mm.n) / 2, 2.2), `pattern${k}`);
      if (!best || mm.n * mm.k > best.n * best.k) best = mm;
    }
  }

  const mk1 = markovProb(seq, 1);
  if (mk1) add(mk1.p, 3.0, 'markov1');
  const mk2 = markovProb(seq, 2);
  if (mk2) add(mk2.p, 0.8, 'markov2');

  for (let lg = 1; lg <= 4; lg++) {
    const lp = lagProb(seq, lg);
    if (lp) add(lp.p, lg === 1 ? 2.2 : 1.1, `lag${lg}`);
  }

  const last20 = seq.slice(-20);
  const t20 = last20.filter((x) => x === 'T').length / last20.length;
  add(0.5 - (t20 - 0.5) * 0.3, 1.2, 'momentum20');

  const st = streakInfo(seq);
  if (st.len >= 3) {
    add(st.side === 'T' ? 0.5 + Math.min(st.len, 8) * 0.022 : 0.5 - Math.min(st.len, 8) * 0.022, 2.4, 'streak');
  }

  const par = parityProb(totals);
  if (par) add(par.p, 1.5, 'parity');

  if (!wsum) return null;

  let p = psum / wsum;

  // co về tỷ lệ thật của bàn: ít dữ liệu thì co mạnh, đủ dữ liệu thì tin mô hình hơn
  const shrink = 0.7 + 0.3 * Math.min(n / 400, 1);
  p = marg + (p - marg) * shrink;
  p = Math.max(0.12, Math.min(0.88, p));

  return { p, marg, signals, best, st, parity: par, n, seq, totals };
}

/* độ tin cậy ĐÃ HIỆU CHUẨN: đo trên bàn này cho thấy sát thực tế chỉ ~53%,
   nên thang điểm bám theo sai lệch thật, tối đa 64 — không hứa 80–90% nữa. */
function confOf(p) {
  const edge = Math.abs(p - 0.5);
  const c = 50 + edge * 100 * 0.85;
  return Math.max(50, Math.min(64, Math.round(c)));
}

function pickCau(m) {
  const { seq, st, best } = m;
  const sideName = (x) => (x === 'T' ? 'TÀI' : 'XỈU');

  if (st.len >= 3) return `bệt ${sideName(st.side)} ${st.len} tay`;

  // cầu 1-1: T-X-T-X
  let alt = true;
  for (let i = seq.length - 1; i > seq.length - 5 && i > 0; i--) if (seq[i] === seq[i - 1]) alt = false;
  if (alt && seq.length >= 5) return `cầu 1-1 (${seq.slice(-4).join('-')})`;

  // cầu 2-2: TT-XX-TT
  if (seq.length >= 6) {
    const t = seq.slice(-6).join('');
    if (t === 'TTXXTT' || t === 'XXTTXX') return 'cầu 2-2';
  }

  // khớp mẫu chỉ tính khi mẫu đủ dài (>=3 tay) và không phải mẫu quá phổ biến
  if (best && best.k >= 3 && best.n >= 3 && best.n <= 60) {
    const pct = Math.round(best.p * 100);
    return `khớp mẫu ${best.tail} (${best.n} lần, ${pct}% ra TÀI)`;
  }

  return `cầu ngắn · ${sideName(st.side)} ${st.len} tay`;
}

/* walk-forward: đo đúng độ chính xác của mô hình trên chính bàn này (chỉ dùng dữ liệu quá khứ) */
function walkForward(rounds, steps = 400, win = 1500) {
  const seqAll = rounds.map(sideOf);
  const totAll = rounds.map((r) => totalOf(r.d1, r.d2, r.d3));
  const start = Math.max(40, seqAll.length - steps);
  let hit = 0, n = 0, brier = 0;
  for (let i = start; i < seqAll.length; i++) {
    const from = Math.max(0, i - win);
    const m = model(seqAll.slice(from, i), totAll.slice(from, i));
    if (!m) continue;
    const ok = (m.p >= 0.5 ? 'T' : 'X') === seqAll[i];
    hit += ok ? 1 : 0; n++;
    const y = seqAll[i] === 'T' ? 1 : 0;
    brier += (m.p - y) * (m.p - y);
  }
  return n
    ? { so_ky: n, do_chinh_xac: +(100 * hit / n).toFixed(2), brier: +(brier / n).toFixed(4) }
    : { so_ky: 0, do_chinh_xac: null, brier: null };
}

function predict(full = false) {
  const rounds = histArr();
  const s = S();
  const m = model(rounds.map(sideOf), rounds.map((r) => totalOf(r.d1, r.d2, r.d3)));
  if (!m) return null;

  const pick = m.p >= 0.5 ? 'T' : 'X';
  const conf = confOf(m.p);
  const cau = pickCau(m);

  const out = {
    ok: true,
    [CFG.BRAND_NAME || 'BRAND']: CFG.CONTACT || null,
    phien_tiep_theo: openSid(),
    du_doan: pick === 'T' ? 'TÀI' : 'XỈU',
    do_tin_cay: conf,
    cau_: cau,
  };
  if (!full) return out;

  const kq = m.seq.length ? shape(rounds[rounds.length - 1]) : null;
  out.phien_dang_mo = openSid();
  out.giay_con_lai = Math.max(0, Math.round(s.rmT / 1000));
  out.trang_thai_ban = ({ 1: 'MO_CUOC', 2: 'KHOA_CUOC', 3: 'LAC', 4: 'TRA_KET_QUA' })[s.gS] || null;
  out.ky_gan_nhat = kq;
  const accCache = s['acc400'] || s['acc200'];
  if (accCache && accCache.so_ky) {
    out.do_chinh_xac_do_duoc = accCache.do_chinh_xac;
    out.so_ky_kiem_chung = accCache.so_ky;
  }
  out.chi_tiet = {
    xac_suat_tai: +(m.p * 100).toFixed(1),
    xac_suat_xiu: +((1 - m.p) * 100).toFixed(1),
    ty_le_tai_cua_ban: +(m.marg * 100).toFixed(1),
    bet: m.st.len,
    bet_side: m.st.side === 'T' ? 'TÀI' : 'XỈU',
    mau_khop: m.best ? m.best.tail : null,
    so_lan_khop: m.best ? m.best.n : 0,
    last20: m.seq.slice(-20).join(''),
    so_ky_phan_tich: m.n,
    tin_hieu: m.signals,
  };
  return out;
}

/* đo độ chính xác thật, cache 120s cho nhẹ */
function accuracy(steps = 400) {
  const s = S();
  const now = Date.now();
  const key = 'acc' + steps;
  if (s[key] && s.accAt && now - s.accAt < 120000) return s[key];
  const rounds = histArr();
  if (rounds.length < 80) return { so_ky: 0, do_chinh_xac: null, ghi_chu: 'chưa đủ dữ liệu' };
  const r = walkForward(rounds, Math.min(1200, Math.max(50, steps)), 1500);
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
        service: 'SUNHOT Tài Xỉu API · bàn #4225xxx · v3',
        endpoints: [
          '/health  (hoặc /heath)',
          '/api/history?limit=30  (hoặc /history)',
          '/api/latest  (hoặc /latest)',
          '/api/predict  (hoặc /predict) — JSON gọn 6 field',
          '/api/predict?full=1 — bản đầy đủ (chi tiết tín hiệu)',
          '/api/stats?limit=300  (hoặc /stats)',
          '/api/accuracy  — độ chính xác đo thật (walk-forward)',
          '/debug  (soi từng bước đồng bộ khi lỗi)',
        ],
        vi_du_predict: {
          ok: true,
          SUNHOT: '@cskhzeuss9',
          phien_tiep_theo: 4228095,
          du_doan: 'TÀI',
          do_tin_cay: 53,
          cau_: 'bệt TÀI 3 tay',
        },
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
        phuong_phap: 'walk-forward (chỉ dùng dữ liệu quá khứ, không nhìn trước)',
        ...a,
        ghi_chu: 'bàn này chia gần đều: đừng all-in theo dự đoán',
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
