const UP = "#22c55e";
const DOWN = "#ef4444";
const ACCENT = "#60a5fa";
const GRID = "#262b36";
const MUTED = "#8b93a3";

if (typeof Chart !== "undefined") {
  Chart.defaults.color = MUTED;
  Chart.defaults.borderColor = GRID;
  Chart.defaults.font.family = "system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif";
}

const charts = {};
const windowsBySlug = {};
const SIGNAL_LEVEL = 0.55;
const TF_LABELS = { "5m": tr("5 minutes"), "15m": tr("15 minutes"), "1h": tr("1 hour"), "4h": tr("4 hours"), "1d": tr("1 day") };
let bucket = "day";
let selectedSlug = null;
let liveState = null;
const ASSETS = {
  btc: { name: "BTC", frames: ["5m", "15m", "1h", "4h", "1d"] },
  eth: { name: "ETH", frames: ["5m", "15m", "1h", "4h", "1d"] },
  sol: { name: "SOL", frames: ["5m", "15m", "1h", "4h", "1d"] },
  xrp: { name: "XRP", frames: ["5m", "15m", "1h", "4h", "1d"] },
  xau: { name: tr("gold"), frames: ["15m", "1h"] },
};
function frameOf(tf) {
  const i = String(tf || "").lastIndexOf("-");
  return i === -1 ? tf : tf.slice(i + 1);
}
function assetOf(tf) {
  const i = String(tf || "").lastIndexOf("-");
  return i === -1 ? "btc" : tf.slice(0, i);
}
function readLocation() {
  const raw = location.hash.replace(/^#/, "");
  if (TF_LABELS[raw]) return { asset: "btc", tf: raw };
  const m = raw.match(/^(eth|sol|xrp|xau)\/(5m|15m|1h|4h|1d)$/);
  if (m && ASSETS[m[1]].frames.includes(m[2])) return { asset: m[1], tf: `${m[1]}-${m[2]}` };
  return { asset: "btc", tf: "5m" };
}
const _opened = readLocation();
let currentAsset = _opened.asset;
let currentTf = _opened.tf;
function apiOrigin() {
  return "";
}
function apiUrl(url) {
  if (/^https?:/.test(url)) return url;
  return apiOrigin() + url;
}
function pageName() {
  return tr("{name} Up/Down {frame}", {
    name: ASSETS[currentAsset].name,
    frame: TF_LABELS[frameOf(currentTf)] || frameOf(currentTf),
  });
}
let windowSec = 300;
// Живой край сигналов системы (¢ на акцию) из /api/accuracy; ниже 2 ¢ — предупреждение в «Что делать».
let liveSignalEdge = null;
const EDGE_WARN = 0.02;
const alertSources = {};
const alertedKeys = new Set();
const alertSeen = (() => {
  try { return new Set(JSON.parse(localStorage.getItem("alertSeen") || "[]")); }
  catch { return new Set(); }
})();
const DEFAULT_ALERT_TF = { "5m": false, "15m": false, "1h": false, "4h": false, "1d": false };
// Раньше все режимы писались как «вкл», а отсутствующий ключ тоже считался включённым.
// Из-за этого новый тикер и каждая перечитка хранилища сами включали баннер.
const ALERT_PREFS_REV = "2";

function loadAlertTf() {
  try {
    if (localStorage.getItem("alertPrefsRev") !== ALERT_PREFS_REV) {
      localStorage.removeItem("alertTf");
      localStorage.setItem("alertPrefsRev", ALERT_PREFS_REV);
      return { ...DEFAULT_ALERT_TF };
    }
    const saved = JSON.parse(localStorage.getItem("alertTf") || "{}");
    if (!saved || typeof saved !== "object" || Array.isArray(saved)) return { ...DEFAULT_ALERT_TF };
    const out = { ...DEFAULT_ALERT_TF };
    for (const [key, value] of Object.entries(saved)) {
      if (value === true || value === false) out[key] = value;
    }
    return out;
  } catch {
    return { ...DEFAULT_ALERT_TF };
  }
}

let alertTf = loadAlertTf();
let watchByTf = {};
let alertUnverified = localStorage.getItem("alertUnverified") === "1";

const $ = (id) => document.getElementById(id);
const pct = (p, digits = 1) => (p == null ? "—" : `${(p * 100).toFixed(digits)}%`);
const num = (v, digits = 2) => (v == null ? "—" : Number(v).toLocaleString(LOCALE, { maximumFractionDigits: digits, minimumFractionDigits: digits }));
const usd = (v) => (v == null ? "—" : `$${num(v, 2)}`);
const hm = (ts) => new Date(ts * 1000).toLocaleTimeString(LOCALE, { hour: "2-digit", minute: "2-digit" });
const dt = (ts) => new Date(ts * 1000).toLocaleString(LOCALE, { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" });

function withTf(url) {
  const full = apiUrl(url);
  if (/[?&]tf=/.test(full)) return full;
  const join = full.includes("?") ? "&" : "?";
  return `${full}${join}tf=${encodeURIComponent(currentTf)}`;
}

function slowFetchText(e) {
  if (e && (e.name === "TimeoutError" || e.name === "AbortError")) return tr("the server did not answer in time");
  return (e && e.message) || String(e);
}

async function getJSON(url, timeoutMs = 8000) {
  const opts = typeof AbortSignal !== "undefined" && AbortSignal.timeout
    ? {signal: AbortSignal.timeout(timeoutMs), cache: "no-store"} : {cache: "no-store"};
  const r = await fetch(withTf(url), opts);
  if (!r.ok) throw new Error(`${url}: ${r.status}`);
  return r.json();
}

function formatLeft(sec) {
  const s = Math.max(0, Math.floor(sec));
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const r = s % 60;
  if (h > 0) return `${h}:${String(m).padStart(2, "0")}:${String(r).padStart(2, "0")}`;
  return `${m}:${String(r).padStart(2, "0")}`;
}

function axisUnit(seconds) {
  if (seconds >= 6 * 3600) return { div: 3600, label: tr("hours from the window start") };
  if (seconds >= 1800) return { div: 60, label: tr("minutes from the window start") };
  return { div: 1, label: tr("seconds from the window start") };
}

function resetViews() {
  selectedSlug = null;
  liveState = null;
  autoSnapshot = null;
  Object.keys(windowsBySlug).forEach((k) => delete windowsBySlug[k]);
  Object.keys(charts).forEach((id) => { charts[id].destroy(); delete charts[id]; });
}

function applyScreen() {
  const title = pageName();
  $("page-title").textContent = title;
  document.title = `${title} — ${tr("predictor")}`;
  const spot = $("spot-label");
  if (spot) spot.textContent = ASSETS[currentAsset].name;
  renderAssetTabs();
  renderTfTabs();
  renderAlertTfToggles();
  renderWatch(watchByTf[currentTf]);
  if (alertSources.origin !== apiOrigin()) {
    if (alertSources.all) {
      alertSources.all.close();
      delete alertSources.all;
    }
    connectAlerts();
  }
  refreshSelection();
  refreshLive().then(refreshSlow);
  refreshWatchAll();
  refreshAutotrade();
}

function setTf(tf) {
  const frame = frameOf(tf);
  if (!TF_LABELS[frame]) return;
  const next = currentAsset === "btc" ? frame : `${currentAsset}-${frame}`;
  if (!ASSETS[currentAsset].frames.includes(frame) || next === currentTf) return;
  currentTf = next;
  location.hash = currentAsset === "btc" ? frame : `${currentAsset}/${frame}`;
  resetViews();
  applyScreen();
}

function setAsset(key) {
  if (!ASSETS[key] || key === currentAsset) return;
  currentAsset = key;
  const frame = ASSETS[key].frames.includes(frameOf(currentTf)) ? frameOf(currentTf) : ASSETS[key].frames[0];
  currentTf = key === "btc" ? frame : `${key}-${frame}`;
  location.hash = key === "btc" ? frame : `${key}/${frame}`;
  resetViews();
  applyScreen();
}

function renderAssetTabs() {
  const el = $("asset-tabs");
  if (!el) return;
  el.innerHTML = "";
  Object.entries(ASSETS).forEach(([key, asset]) => {
    const b = document.createElement("button");
    b.type = "button";
    b.textContent = asset.name;
    b.classList.toggle("active", key === currentAsset);
    b.onclick = () => setAsset(key);
    el.appendChild(b);
  });
}

function renderTfTabs() {
  const el = $("tf-tabs");
  el.innerHTML = "";
  ASSETS[currentAsset].frames.forEach((frame) => {
    const key = currentAsset === "btc" ? frame : `${currentAsset}-${frame}`;
    const b = document.createElement("button");
    b.type = "button";
    b.dataset.tf = key;
    b.textContent = frame;
    b.title = TF_LABELS[frame];
    if (key === currentTf) b.classList.add("active");
    b.onclick = () => setTf(key);
    el.appendChild(b);
  });
  $("page-title").textContent = pageName();
  document.title = `${pageName()} — ${tr("predictor")}`;
}

function chart(id, config) {
  if (typeof Chart === "undefined") return null;
  Chart.defaults.color = MUTED;
  Chart.defaults.borderColor = GRID;
  Chart.defaults.font.family = "system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif";
  if (charts[id]) {
    charts[id].data = config.data;
    if (config.options) charts[id].options = config.options;
    charts[id].update("none");
    return charts[id];
  }
  charts[id] = new Chart($(id), config);
  return charts[id];
}

// --- живой блок -------------------------------------------------------------

function probRow(name, p, note) {
  const u = p == null ? 0 : p * 100;
  const val = p == null ? tr("no data yet") : `<span class="up">${pct(p)}</span> / <span class="down">${pct(1 - p)}</span>`;
  return `
    <div class="prob-row">
      <div class="prob-name">${name}</div>
      <div class="prob-bar" aria-label="${name}: Up ${pct(p)}">
        <div class="u" style="width:${u}%"></div><div class="d" style="width:${p == null ? 0 : 100 - u}%"></div>
      </div>
      <div class="prob-val">${val}</div>
      ${note ? `<div class="prob-note">${note}</div>` : ""}
    </div>`;
}

const cents = (v) => (v == null ? "—" : `${v >= 0 ? "+" : ""}${(v * 100).toFixed(1)} ¢`);
const arrow = (side) => (side === "up" ? '<span class="up">▲ Up</span>' : side === "down" ? '<span class="down">▼ Down</span>' : "—");

function renderAdvice(a) {
  if (!a) return "";
  const big = (side) => (side === "up" ? '<span class="up">UP</span>' : side === "down" ? '<span class="down">DOWN</span>' : "50/50");
  const outcome = a.side ? `${big(a.side)} <small>${pct(a.side_p)}</small>` : big(null);
  const todo = a.action === "bet" ? tr("BUY {side}", {side: big(a.pick)})
    : a.action === "wait" ? `<small>${tr("checking")}</small> ${big(a.pick)}`
    : a.action === "wait_entry" ? tr("WAIT FOR ENTRY")
    : tr("DO NOT BET");
  const st = a.strategy || {};
  const chance = st.success && st.success.p_profitable != null
    ? tr("; profitable with probability {p}, a bet wins {win}", {
        p: pct(st.success.p_profitable, 0), win: pct(st.success.win_rate, 0),
      })
    : "";
  const strategy = {
    verified: `<span class="up">${st.label}</span> — ${tr("confirmed")}${chance}`,
    testing: tr("best so far is “{label}”, on test", {label: st.label}) +
      (st.test && st.test.n ? ` ${st.test.n}, ROI ${roi(st.test.roi)}` : ` ${tr("no bets")}`) + chance,
    collecting: tr("collecting: {n} windows with an outcome", {n: st.windows || 0}),
  }[st.status] || "—";
  const v = a.votes || {};
  const votes = [["Chainlink", v.fair], [tr("market"), v.market], [tr("model"), v.model], [tr("history"), v.history], [tr("system"), v.system]]
    .map(([n, s]) => `${n} ${arrow(s)}`).join(" · ");
  const value = a.value ? `Up ${cents(a.value.up)} · Down ${cents(a.value.down)}` : "—";
  const valueSystem = a.value_system ? `Up ${cents(a.value_system.up)} · Down ${cents(a.value_system.down)}` : "—";
  const t = a.threshold;
  const gap = t ? t.p - t.need : null;
  const calib = t && t.calib
    ? tr(" · {prefix}when {basis} gave {lo}–{hi}, that side won ", {
        prefix: t.calib_prestart ? tr("before the start ") : "",
        basis: a.basis, lo: pct(t.calib.lo, 0), hi: pct(Math.min(t.calib.hi, 1), 0),
      }) +
      `<b>${pct(t.calib.win, 0)}</b> ` + tr("windows (n = {n}{extra})", {
        n: t.calib.n,
        extra: t.calib.n < 30 ? tr(", thin sample") : `, 95%: ${pct(t.calib.win_lo, 0)}–${pct(t.calib.win_hi, 0)}`,
      }) +
      (t.thin_edge ? ` <span class="down">${tr("no price cushion")}</span>` : "")
    : t ? tr(" · how often that side wins at this confidence is not known yet") : "";
  const thresholdText = t
    ? `${arrow(t.side)}: ` + tr("it pays if the probability is above {need} (buy price {price})", {
        need: pct(t.need, 0), price: t.need.toFixed(2),
      }) + ", " +
      (t.advise < 1 ? tr("the buy advice starts at {level}", {level: pct(t.advise, 0)}) : tr("a buy advice is impossible at this price")) +
      tr("; now {p} — ", {p: pct(t.p)}) +
      `<span class="${gap >= 0 ? "up" : "down"}">${tr(gap >= 0 ? "above the threshold by {pts} pp" : "below the threshold by {pts} pp", {pts: (Math.abs(gap) * 100).toFixed(1)})}</span>${calib}`
    : a.side ? tr("no buy price") : tr("the forecast is 50/50 — nothing to bet");
  const b = a.up_bias;
  const bias = b
    ? tr("Up price {price}, Up won {rate} → Up is {bias} by {pts} pp (n = {n})", {
        price: b.price.toFixed(3), rate: pct(b.win),
        bias: tr(b.bias >= 0 ? "overpriced" : "underpriced"),
        pts: (Math.abs(b.bias) * 100).toFixed(1), n: b.n,
      })
    : tr("no data yet");
  const edge = liveSignalEdge;
  const edgeWarn = edge && edge.n >= 30 && edge.per_share != null && edge.per_share < EDGE_WARN;
  const edgeLine = edge && edge.n
    ? (edgeWarn
      ? `<span class="down">${tr("do not bet on price: the system signal edge is about {cents} (n = {n}) — it can guess, but there is almost no room in the price", {cents: cents(edge.per_share), n: edge.n})}</span>`
      : tr("system signal edge {cents} per share (n = {n})", {cents: cents(edge.per_share), n: edge.n}))
    : tr("too few live signals with a price");
  return `
    <div class="advice advice-${a.action} pick-${a.action === "bet" ? a.pick : "none"}">
      <div class="advice-head">
        <span class="advice-label">${tr("What to do")}</span><span class="advice-verdict">${todo}</span>
        <span class="advice-label">${tr("more likely")}</span><span class="advice-outcome">${outcome}</span>
      </div>
      <div class="advice-title">${a.title}</div>
      <div class="advice-reason">${a.reason}</div>
      <dl class="advice-metrics">
        <dt>${tr("Votes")}</dt><dd>${votes} <span class="muted">(${a.agree} / ${a.total})</span></dd>
        <dt>${tr("Confidence")}</dt><dd>${pct(a.confidence)} ${arrow(a.raw_side)} <span class="muted">${a.basis}</span></dd>
        <dt>${tr("Entry threshold")}</dt><dd>${thresholdText}</dd>
        <dt>${a.basis}</dt><dd>${value}</dd>
        <dt>${tr("System")}</dt><dd>${valueSystem}</dd>
        <dt>${tr("Edge vs price")}</dt><dd>${edgeLine}</dd>
        <dt>7d</dt><dd>${bias}</dd>
        <dt>${tr("Strategy")}</dt><dd>${strategy}</dd>
      </dl>
    </div>`;
}

function renderContext(ctx, a) {
  if (!ctx) return "";
  const signed = (v) => `${v >= 0 ? "+" : ""}${(v * 100).toFixed(2)}%`;
  const trends = ctx.trends.length
    ? ctx.trends.map((t) => `${spanLabel(t.name)} <span class="${t.change >= 0 ? "up" : "down"}">${t.change >= 0 ? "▲" : "▼"} ${signed(t.change)}</span>`).join(" · ")
    : tr("no candles");
  const s = ctx.streak;
  const streak = s ? `${Math.abs(s)} ${s > 0 ? '<span class="up">Up</span>' : '<span class="down">Down</span>'} ${tr("in a row")}` : tr("none yet");
  const day = ctx.day.n ? `<span class="up">Up ${ctx.day.ups}</span> · <span class="down">Down ${ctx.day.n - ctx.day.ups}</span> ${tr("of {n}", {n: ctx.day.n})}` : "—";
  const longest = ctx.day && ctx.day.longest
    ? `<span class="up">Up — ${ctx.day.longest.up || 0}</span> · <span class="down">Down — ${ctx.day.longest.down || 0}</span>`
    : "—";
  const avgSide = (side, cls) => {
    const a = ctx.day && ctx.day.average && ctx.day.average[side];
    if (!a || a.avg == null) return `<span class="${cls}">${side === "up" ? "Up" : "Down"} — —</span>`;
    const n = a.n ? ` <span class="muted">(${a.n})</span>` : "";
    return `<span class="${cls}">${side === "up" ? "Up" : "Down"} — ${a.avg.toFixed(1)}</span>${n}`;
  };
  const average = ctx.day && ctx.day.average ? `${avgSide("up", "up")} · ${avgSide("down", "down")}` : "—";
  const rate = (r) => {
    if (!r) return "—";
    const strong = Math.abs(r.z) >= 2;
    const cls = strong ? (r.p > 0.5 ? "up" : "down") : "";
    return `<span class="${cls}">${pct(r.p)}</span> <span class="muted">n = ${r.n.toLocaleString(LOCALE)}${strong ? tr(", notable") : ""}</span>`;
  };
  const rows = ctx.facts.map((f) => `<tr><td>${f.label}</td><td>${rate(f.recent)}</td><td>${rate(f.all)}</td></tr>`).join("");
  const h = ctx.hint;
  let hint = tr("no steady tilt: in the last 30 days no condition moves the Up share away from 50% by a notable amount, or the all-time tilt points the other way");
  if (h) {
    const price = a && a.price && a.price[h.side] != null ? a.price[h.side] + 0.01 : null;
    const edge = price == null ? "" : tr(" · buy price ≈ {price}, gap ", {price: price.toFixed(2)}) +
      `<span class="${h.p >= price ? "up" : "down"}">${((h.p - price) * 100).toFixed(1)} ${tr("pp")}</span>`;
    hint = `${arrow(h.side)} ${tr("more often:")} ${h.label} — ${pct(h.p)} ${tr("over {days} days (n = {n})", {days: ctx.recent_days, n: h.n})}${edge}`;
  }
  return `
    <div class="context">
      <div class="advice-label">${tr("Trend and streak")}</div>
      <dl class="advice-metrics">
        <dt>${tr("BTC trend")}</dt><dd>${trends}</dd>
        <dt>${tr("Streak before the window")}</dt><dd>${streak}</dd>
        <dt>${tr("Outcomes in 24h")}</dt><dd>${day}</dd>
        <dt>${tr("Longest streaks in a day")}</dt><dd>${longest}</dd>
        <dt>${tr("Average streak length in a day")}</dt><dd>${average}</dd>
        <dt>${tr("Hint")}</dt><dd>${hint}</dd>
      </dl>
      <table class="context-table">
        <thead><tr><th>${tr("In similar windows")}</th><th>Up, ${ctx.recent_days}d</th><th>${tr("Up, all time")}</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
      <div class="muted small">${contextNote()}</div>
    </div>`;
}

function fairNote(fi) {
  if (!fi) {
    return liveState && liveState.chainlink_feed && liveState.chainlink_feed.alive
      ? tr("this window's start price is unknown: the server started after the open, and Gamma publishes it only after the close — the estimate appears from the next window")
      : tr("Chainlink feed is down");
  }
  const lead = fi.lead == null ? "" : `${fi.lead >= 0 ? "+" : ""}${num(fi.lead, 2)} $`;
  if (fi.until_start != null) {
    return fi.until_start > 60
      ? tr("without the market: the start price begins to form one minute before the window, still 50/50")
      : tr("without the market: the start price is forming, Chainlink spot {spot} versus it {lead}", {spot: usd(fi.spot), lead});
  }
  return tr("without the market: expected final TWAP minus the start price {lead}, spread ±{sd} $ · Chainlink {spot}, TWAP {twap}", {
    lead, sd: num(fi.sd, 2), spot: usd(fi.spot), twap: usd(fi.twap),
  });
}

function renderForecast(el, f) {
  if (!f) { el.innerHTML = `<div class="muted">${tr("waiting for data…")}</div>`; return; }
  const h = f.history;
  const histNote = h
    ? tr("by “{basis}”: n = {n}, 95% interval {lo}–{hi}", {
        basis: h.basis, n: h.n.toLocaleString(LOCALE), lo: pct(h.lo), hi: pct(h.hi),
      })
      + (h.signal ? "" : tr(" — the sample is small, not a signal"))
      + tr("; streak before the window: {streak}", {streak: `${h.streak > 0 ? "+" : ""}${h.streak}`})
    : "";
  el.innerHTML =
    renderAdvice(f.advice) +
    renderContext(f.context, f.advice) +
    probRow("Chainlink", f.fair, fairNote(f.fair_info)) +
    probRow(tr("Market"), f.market, tr("Up token price on Polymarket")) +
    probRow(tr("History"), h ? h.p : null, histNote) +
    probRow(tr("Model"), f.model, modelNote()) +
    probRow(tr("System"), f.system, f.system != null && Math.max(f.system, 1 - f.system) >= SIGNAL_LEVEL
      ? `<b>${tr("signal:")} ${f.system > 0.5 ? "Up" : "Down"}</b> · ${tr("model + market")}`
      : tr("model + market; confidence under 55% is not a signal")) +
    rsiEmaBlock(f.rsi_ema, frameOf(currentTf));
}

function contextNote() {
  const tail = " " + tr("“Notable” means the gap from 50% is more than two standard errors. It is not part of the advice.");
  const scale = frameOf(currentTf);
  if (scale === "1d") return tr("For the day we use daily RSI and EMA and the trend over 1, 3 and 7 days. The move inside the day is not fed to the model.") + tail;
  if (scale === "1h") return tr("For the hour we use RSI and EMA on hourly, 4-hour and daily candles, and the trend over 4 hours, 1 day and 3 days.") + tail;
  if (scale === "4h") return tr("For 4 hours we use RSI and EMA on 4-hour and daily candles, and the trend over 1 day and 3 days.") + tail;
  return tr("Across the whole history a strong rise over 1–4h was more often followed by a pullback, and a drop by a bounce, not a continuation; since October 2026 that tilt is gone. Trend made the model worse on the test, so the 5m and 15m models were left unchanged.") + tail;
}

function modelNote() {
  const scale = frameOf(currentTf);
  if (scale === "1d") return tr("logistic regression: BTC move from the start price, RSI, Bollinger and MACD on daily candles, streak, hour");
  if (scale === "1h") return tr("logistic regression: BTC move from the start price, RSI, Bollinger and MACD on hourly candles, streak, hour");
  if (scale === "4h") return tr("logistic regression: BTC move from the start price, RSI, Bollinger and MACD on 4-hour candles, streak, hour");
  return tr("logistic regression: BTC move from the start price, RSI, Bollinger, MACD, streak, hour");
}

const RSI_SCALES = {
  "5m": [["1м", "rsi_1m", "ema_gap_1m"], ["5м", "rsi_5m", "ema_gap_5m"], ["15м", "rsi_15m", "ema_gap_15m"]],
  "15m": [["1м", "rsi_1m", "ema_gap_1m"], ["5м", "rsi_5m", "ema_gap_5m"], ["15м", "rsi_15m", "ema_gap_15m"]],
  "1h": [["1ч", "rsi_1h", "ema_gap_1h"], ["4ч", "rsi_4h", "ema_gap_4h"], ["1д", "rsi_1d", "ema_gap_1d"]],
  "4h": [["4ч", "rsi_4h", "ema_gap_4h"], ["1д", "rsi_1d", "ema_gap_1d"]],
  "1d": [["1д", "rsi_1d", "ema_gap_1d"]],
};
const TREND_SCALES = {
  "5m": [["15 мин", "trend_15m"], ["1 ч", "trend_1h"], ["4 ч", "trend_4h"], ["24 ч", "trend_24h"]],
  "15m": [["15 мин", "trend_15m"], ["1 ч", "trend_1h"], ["4 ч", "trend_4h"], ["24 ч", "trend_24h"]],
  "1h": [["4 ч", "trend_4h"], ["24 ч", "trend_24h"], ["3 д", "trend_3d"]],
  "4h": [["24 ч", "trend_24h"], ["3 д", "trend_3d"]],
  "1d": [["1 д", "trend_1d"], ["3 д", "trend_3d"], ["7 д", "trend_7d"]],
};

function rsiEmaBlock(src, tf) {
  const bag = src && src.rsi_ema ? src.rsi_ema : src;
  const scales = RSI_SCALES[tf] || RSI_SCALES["5m"];
  if (!bag || scales.every(([, rsiKey]) => bag[rsiKey] == null)) return "";
  const rsi = (name, v) => {
    if (v == null) return `${name} —`;
    const cls = v > 50 ? "up" : v < 50 ? "down" : "";
    return `${name} <span class="${cls}">${Number(v).toFixed(1)}</span>`;
  };
  const gap = (name, v) => {
    if (v == null) return `${name} —`;
    const cls = v > 0 ? "up" : v < 0 ? "down" : "";
    return `${name} <span class="${cls}">${v > 0 ? "+" : ""}${(v * 100).toFixed(3)}%</span>`;
  };
  const rsis = scales.map(([name, key]) => rsi(spanLabel(name), bag[key])).join(" · ");
  const gaps = scales.map(([name, , key]) => gap(spanLabel(name), bag[key])).join(" · ");
  return `<div class="muted small">RSI ${rsis}<br>${tr("vs EMA")} ${gaps}</div>`;
}

function renderLive(data) {
  liveState = data;
  if (data.watch) watchByTf[currentTf] = data.watch;
  renderAlertTfToggles();
  renderWatch(watchByTf[currentTf] || data.watch);
  const c = data.current || {};
  const n = data.next || {};
  const s = data.summary || {};

  if (s.total) {
    $("summary").textContent =
      tr("{n} windows since {from} · Up {rate}", {
        n: s.total.toLocaleString(LOCALE), from: dt(s.first_ts), rate: pct(s.ups / (s.ups + s.downs)),
      }) +
      tr(" · updated {time}", {time: hm(data.updated_at || Date.now() / 1000)});
  }
  const staleEl = $("stale-banner");
  if (staleEl) {
    if (data.stale) {
      const mins = data.stale_for == null ? null : Math.max(1, Math.round(data.stale_for / 60));
      staleEl.hidden = false;
      staleEl.textContent = mins == null
        ? tr("The collector has not written a window yet. This is not a strategy status: “10s before” signals may not be saved.")
        : tr("The collector has not updated for {mins} min. This is not a strategy status: “10s before” signals may be skipped.", {mins});
    } else {
      staleEl.hidden = true;
      staleEl.textContent = "";
    }
  }
  if (!c.start_ts) return;

  windowSec = data.window || (c.end_ts - c.start_ts) || 300;
  $("live-range").textContent = `${hm(c.start_ts)}–${hm(c.end_ts)}`;
  $("next-range").textContent = n.start_ts ? `${hm(n.start_ts)}–${hm(n.end_ts || n.start_ts + windowSec)}` : "";
  updateCountdown();
  $("price-up").textContent = c.up == null ? "—" : c.up.toFixed(3);
  $("price-down").textContent = c.down == null ? "—" : c.down.toFixed(3);
  const ahead = c.leader
    ? `${tr("ahead:")} <span class="${c.leader}">${c.leader === "up" ? "Up" : "Down"}</span>` : "";
  const prevNote = c.price_previous ? tr("previous price") : "";
  const missing = c.market_missing ? tr("market not received") : "";
  $("leader").innerHTML = [ahead, prevNote, missing].filter(Boolean).join(" · ");
  const ptbLabel = c.price_to_beat_source === "gamma" ? tr("Start price (TWAP, Polymarket)")
    : c.price_to_beat_source === "rtds" ? tr("Start price (TWAP Chainlink, stream)")
    : c.price_to_beat_source === "chainlink" ? tr("Start price (Chainlink spot, a guide until TWAP)") : tr("Start price");
  $("btc-ptb").textContent = `${ptbLabel}: ${usd(c.price_to_beat)}`;
  const ch = c.spot_change;
  $("btc-spot").innerHTML = `Binance: ${usd(c.spot)}` +
    (ch == null ? "" : ` (<span class="${ch >= 0 ? "up" : "down"}">${ch >= 0 ? "+" : ""}${num(ch, 2)}</span> ${tr("since the window start")})`);

  renderForecast($("forecast-current"), c.forecast);
  renderForecast($("forecast-next"), n.forecast);
  // Запасной канал к SSE: подхватываем сигнал из обычного опроса /api/live.
  if (data.alert) handleAlert(data.alert, data.tf?.key || data.alert.tf || currentTf);
}

function updateCountdown() {
  updateAlertCountdown();
  const c = liveState && liveState.current;
  if (!c || !c.end_ts) return;
  const left = Math.max(0, c.end_ts - Date.now() / 1000);
  const span = Math.max(1, (c.end_ts - c.start_ts) || windowSec);
  $("countdown").textContent = formatLeft(left);
  $("progress-bar").style.width = `${Math.min(100, (1 - left / span) * 100)}%`;
}

let liveInflight = false;

async function refreshLive() {
  if (liveInflight) return;
  liveInflight = true;
  try { renderLive(await getJSON("/api/live")); } catch (e) { console.error(e); }
  finally { liveInflight = false; }
}

// --- лента исходов и график внутри окна --------------------------------------

function forecastText(w) {
  let system = tr("no system forecast");
  if (w.forecast_p != null) {
    const src = w.forecast_source === "live" ? tr("live forecast") : tr("backtest forecast");
    const side = w.forecast_side === "up" ? "Up" : w.forecast_side === "down" ? "Down" : "50/50";
    const guessed = w.forecast_side && w.result ? w.forecast_side === w.result : null;
    const verdict = guessed == null ? "" : guessed ? tr(" · {mark}", {mark: tr("guessed ✓")}) : tr(" · {mark}", {mark: tr("missed ✗")});
    system = tr("system forecast ({src}): {side}, Up {p}{extra}", {
      src, side, p: pct(w.forecast_p), extra: (w.signal ? tr(", signal") : "") + verdict,
    });
  }
  if (w.alert_side === "up" || w.alert_side === "down") {
    const side = w.alert_side === "up" ? "Up" : "Down";
    const verdict = w.hit == null ? "" : w.hit ? tr(" · {mark}", {mark: tr("guessed ✓")}) : tr(" · {mark}", {mark: tr("missed ✗")});
    return tr("alert: {side}{verdict}", {side, verdict}) + "\n" + system;
  }
  return system;
}

async function refreshRibbon() {
  const rows = await getJSON("/api/windows?limit=96");
  const ribbon = $("ribbon");
  ribbon.innerHTML = "";
  rows.forEach((w) => { windowsBySlug[w.slug] = w; });
  rows.slice().reverse().forEach((w) => {
    const b = document.createElement("button");
    b.className = `w-${w.result}` + (w.confirmed ? "" : " provisional") + (w.slug === selectedSlug ? " selected" : "");
    b.dataset.slug = w.slug;
    if (w.hit != null) b.dataset.hit = String(w.hit);
    if (w.signal) b.dataset.signal = "1";
    b.textContent = w.result === "up" ? "▲" : "▼";
    b.title = `${dt(w.start_ts)} — ${w.result === "up" ? "Up" : "Down"}` +
      (w.confirmed ? "" : tr(" (provisional, from the bet price; waiting for the market to close)")) +
      `\n${forecastText(w)}`;
    b.setAttribute("aria-label", b.title);
    b.onclick = () => selectWindow(w.slug);
    ribbon.appendChild(b);
  });
  const perHour = Math.max(1, Math.round(3600 / windowSec));
  const rate = (hours) => {
    const part = rows.slice(0, Math.min(rows.length, hours * perHour));
    return part.length ? part.filter((w) => w.result === "up").length / part.length : null;
  };
  if (windowSec >= 86400) {
    $("rolling").textContent = tr("Up share: last {n} windows {rate}", {n: Math.min(rows.length, 7), rate: pct(rate(7 * 24), 0)});
  } else {
    $("rolling").textContent = tr("Up share: 1 hour {a} · 4 hours {b} · 8 hours {c}", {a: pct(rate(1), 0), b: pct(rate(4), 0), c: pct(rate(8), 0)});
  }
  if (!selectedSlug) {
    const liveSlug = liveState && liveState.current && liveState.current.slug;
    if (liveSlug) selectWindow(liveSlug);
    else if (rows.length) selectWindow(rows[0].slug);
  }
}

async function selectWindow(slug) {
  selectedSlug = slug;
  document.querySelectorAll("#ribbon button").forEach((b) => b.classList.toggle("selected", b.dataset.slug === slug));
  const data = await getJSON(`/api/windows/${encodeURIComponent(slug)}/ticks`);
  const w = data.window;
  const span = Math.max(60, (w.end_ts - w.start_ts) || windowSec);
  const pad = Math.min(30, Math.floor(span / 10));
  const axis = axisUnit(span);
  const points = data.ticks
    .filter((t) => t.ts >= w.start_ts - pad && t.ts <= w.end_ts + pad)
    .map((t) => ({ x: (t.ts - w.start_ts) / axis.div, y: t.up }));
  const outcome = w.outcome === "up" ? "Up" : w.outcome === "down" ? "Down"
    : w.provisional ? `${w.provisional === "up" ? "Up" : "Down"} (${tr("provisional")})` : tr("still running");
  const inWindow = data.ticks.filter((t) => t.ts >= w.start_ts && t.ts < w.end_ts);
  const ups = inWindow.map((t) => t.up);
  const sources = new Set(inWindow.map((t) => t.source));
  const src = sources.has("live") ? tr("live tape") : sources.has("history") ? tr("CLOB history") : tr("no tape");
  $("ticks-title").textContent =
    `${dt(w.start_ts)} · ${tr("result:")} ${outcome} · min ${ups.length ? num(Math.min(...ups), 3) : "—"}` +
    ` · max ${ups.length ? num(Math.max(...ups), 3) : "—"} · ${points.length} ${tr("points")} (${src})` +
    (w.price_to_beat ? ` · BTC ${usd(w.price_to_beat)} → ${usd(w.final_price)}` : "") +
    (windowsBySlug[slug] ? ` · ${forecastText(windowsBySlug[slug])}` : "");
  const color = w.outcome === "down" ? DOWN : UP;
  const fairPoints = data.ticks
    .filter((t) => t.fair != null && t.ts >= w.start_ts && t.ts <= w.end_ts)
    .map((t) => ({ x: (t.ts - w.start_ts) / axis.div, y: t.fair }));
  const xMax = (span + pad) / axis.div;
  chart("ticks-chart", {
    type: "line",
    data: {
      datasets: [
        { label: tr("Up bet price"), data: points, borderColor: color, backgroundColor: color, pointRadius: points.length > 40 ? 0 : 3, tension: 0, stepped: false },
        { label: tr("Chainlink, no market"), data: fairPoints, borderColor: ACCENT, backgroundColor: ACCENT, borderWidth: 1.5, pointRadius: 0, tension: 0 },
        { label: "50%", data: [{ x: 0, y: 0.5 }, { x: span / axis.div, y: 0.5 }], borderColor: MUTED, borderDash: [4, 4], pointRadius: 0 },
      ],
    },
    options: {
      animation: false, maintainAspectRatio: false, parsing: false,
      scales: {
        x: { type: "linear", min: -pad / axis.div, max: xMax, title: { display: true, text: axis.label } },
        y: { min: 0, max: 1, title: { display: true, text: tr("Up price axis") } },
      },
      plugins: { legend: { display: fairPoints.length > 0, labels: { filter: (item) => item.text !== "50%" } } },
    },
  });
}

// --- агрегаты ---------------------------------------------------------------

async function refreshAggregates() {
  const limit = bucket === "day" ? 90 : bucket === "week" ? 60 : 24;
  const rows = await getJSON(`/api/aggregates?bucket=${bucket}&limit=${limit}`);
  chart("agg-chart", {
    data: {
      labels: rows.map((r) => r.bucket),
      datasets: [
        { type: "line", label: tr("Up share line"), data: rows.map((r) => r.up_rate), borderColor: ACCENT, backgroundColor: ACCENT, yAxisID: "y", pointRadius: 2, tension: 0 },
        { type: "line", label: "50%", data: rows.map(() => 0.5), borderColor: MUTED, borderDash: [4, 4], pointRadius: 0, yAxisID: "y" },
        { type: "bar", label: tr("Window count bar"), data: rows.map((r) => r.n), backgroundColor: "rgba(139,147,163,0.25)", yAxisID: "y2" },
      ],
    },
    options: {
      animation: false, maintainAspectRatio: false,
      scales: {
        y: { min: 0.4, max: 0.6, position: "left", ticks: { callback: (v) => pct(v, 0) } },
        y2: { position: "right", grid: { drawOnChartArea: false }, beginAtZero: true },
      },
      plugins: { tooltip: { callbacks: { label: (ctx) => ctx.dataset.yAxisID === "y" ? `${ctx.dataset.label}: ${pct(ctx.raw)}` : `${ctx.dataset.label}: ${ctx.raw}` } } },
    },
  });
  const head = `<tr><th>${tr("Period")}</th><th>${tr("Windows col")}</th><th>Up</th><th>${tr("Up share line")}</th><th>${tr("Average BTC move")}</th><th>${tr("Volume, $")}</th><th>${tr("Winner min price col")}</th></tr>`;
  const body = rows.slice().reverse().map((r) => `
    <tr><td>${r.bucket}</td><td>${r.n}</td><td>${r.ups}</td><td>${pct(r.up_rate)}</td>
    <td>${usd(r.avg_abs_move)}</td><td>${num(r.total_volume, 0)}</td>
    <td>${r.n_with_prices ? `${num(r.avg_winner_min, 3)} (${r.n_with_prices})` : "—"}</td></tr>`).join("");
  $("agg-table").innerHTML = head + body;
}

// --- закономерности и качество ---------------------------------------------

async function refreshPatterns() {
  const p = await getJSON("/api/patterns");
  if (!p.hour) return;
  const hours = Object.keys(p.hour).map(Number).sort((a, b) => a - b);
  const barColors = (vals) => vals.map((v) => (v == null ? MUTED : v >= 0.5 ? UP : DOWN));
  const hourVals = hours.map((h) => p.hour[h].p);
  const rateOpts = (min, max) => ({
    animation: false, maintainAspectRatio: false,
    scales: { y: { min, max, ticks: { callback: (v) => pct(v, 0) } } },
    plugins: { legend: { display: false }, tooltip: { callbacks: { label: (ctx) => `Up ${pct(ctx.raw)} · n = ${ctx.dataset.n[ctx.dataIndex]}` } } },
  });
  chart("hour-chart", {
    type: "bar",
    data: { labels: hours.map((h) => `${h}`), datasets: [{ data: hourVals, n: hours.map((h) => p.hour[h].n), backgroundColor: barColors(hourVals) }] },
    options: rateOpts(0.44, 0.56),
  });
  const streaks = Object.keys(p.streak).map(Number).sort((a, b) => a - b);
  const streakVals = streaks.map((s) => p.streak[s].p);
  chart("streak-chart", {
    type: "bar",
    data: { labels: streaks.map((s) => (s > 0 ? `+${s}` : `${s}`)), datasets: [{ data: streakVals, n: streaks.map((s) => p.streak[s].n), backgroundColor: barColors(streakVals) }] },
    options: rateOpts(0.4, 0.6),
  });
}

async function refreshWinnerMin() {
  const rows = await getJSON("/api/winner-min?days=30");
  chart("winner-chart", {
    type: "bar",
    data: { labels: rows.map((r) => `${r.from.toFixed(1)}–${r.to.toFixed(1)}`), datasets: [{ data: rows.map((r) => r.n), backgroundColor: ACCENT }] },
    options: {
      animation: false, maintainAspectRatio: false,
      scales: { x: { title: { display: true, text: tr("winner min price axis") } }, y: { beginAtZero: true, title: { display: true, text: tr("windows axis") } } },
      plugins: { legend: { display: false } },
    },
  });
}

function rateCell(r) {
  if (!r || !r.n) return `<span class="muted">${tr("no data cell")}</span>`;
  return `${pct(r.rate)} <span class="muted">(${r.hits}/${r.n}, ${pct(r.lo, 0)}–${pct(r.hi, 0)})</span>`;
}

function verdictText(r) {
  if (!r || !r.n) return tr("not enough data yet");
  if (r.significant && r.rate > 0.5) return `<span class="up">${tr("statistically better than a coin flip")}</span>`;
  if (r.significant) return `<span class="down">${tr("statistically worse than a coin flip")}</span>`;
  return tr("still a coin flip: the interval includes 50%");
}

function headline(label, r, basis) {
  return `<div class="headline">
      <div class="label">${label}</div>
      <div class="big">${pct(r.rate)}</div>
      <div class="muted">${tr("95% interval:")} ${r.n ? `${pct(r.lo)}–${pct(r.hi)}` : "—"} · ${basis}</div>
      <div class="verdict">${verdictText(r)}</div>
    </div>`;
}

let accuracyFlight = null;

async function refreshAccuracy() {
  if (accuracyFlight) return accuracyFlight;
  accuracyFlight = (async () => {
  let a;
  try {
    a = await getJSON("/api/accuracy", 30000);
  } catch (e) {
    const el = $("accuracy");
    if (el && !el.dataset.ready) el.innerHTML = `<p class="muted">${tr("could not load: {error}", {error: slowFetchText(e)})}</p>`;
    return;
  } finally {
    accuracyFlight = null;
  }
  const box = $("accuracy");
  if (box) box.dataset.ready = "1";
  liveSignalEdge = a.live && a.live.edge ? a.live.edge : null;
  // Обновить «Что делать» с актуальным краем, если живой блок уже на экране.
  if (liveState) {
    if (liveState.current && liveState.current.forecast) renderForecast($("forecast-current"), liveState.current.forecast);
    if (liveState.next && liveState.next.forecast) renderForecast($("forecast-next"), liveState.next.forecast);
  }
  const testDays = a.test_days || 7;
  const basis = tr("from {n} live forecasts — the same figure as Accuracy on the summary", {n: a.live.system.n});
  const sig = a.live.signals;
  const sigBasis = tr("{n} signals — {share} of windows", {n: sig.n, share: pct(sig.share, 0)});
  const e = a.live.edge;
  const edgeText = e.n
    ? `${e.per_share >= 0 ? "+" : ""}${(e.per_share * 100).toFixed(1)} ¢ на акцию за ${e.n} живых сигналов` +
      (e.per_share < EDGE_WARN ? " — ниже 2 ¢, ставить по сигналу системы невыгодно" : "")
    : "живых сигналов с ценой рынка пока нет";
  const names = {
    system: tr("System (model + market)"), signals: tr("System, only signals ≥{level}", {level: pct(a.signal_level, 0)}),
    fair: tr("Chainlink (without the market)"), model: tr("Model"), market: tr("Market"), history: tr("History"),
  };
  const ab = a.advice_bets;
  const betsText = ab.n
    ? `${ab.n} ставок в ${ab.windows} окнах, выиграно ${ab.wins} (${pct(ab.wins / ab.n, 0)}), ` +
      `в среднем ${cents(ab.per_share)} на акцию, всего ${cents(ab.total)}`
    : `пока не было: проверено ${ab.windows} окон с живым Chainlink`;
  const vsLine = (block, title) => {
    const v = block && block.vs_market;
    if (!v || v.accuracy == null) return "";
    const acc = `${v.accuracy >= 0 ? "+" : ""}${(v.accuracy * 100).toFixed(1)} п.`;
    const br = v.brier == null ? "" : `, Brier ${v.brier >= 0 ? "+" : ""}${v.brier.toFixed(4)}`;
    const note = v.prefer_market ? " Модель не точнее рынка: без подтверждённой стратегии совет опирается на рынок." : "";
    return `<div class="headline"><div class="label">${title}</div>
      <div class="muted">accuracy модели минус рынок ${acc}${br} (n модели ${v.n_model}, рынка ${v.n_market}).${note}</div></div>`;
  };
  const lvl = a.edge_level;
  const levelLine = lvl
    ? `<div class="headline"><div class="label">Порог по краю на проверке</div>
        <div class="muted">уверенность от ${pct(lvl.level, 0)}, край ${cents(lvl.edge)} (n = ${lvl.n}). Ниже этого сигнал не считается.</div></div>`
    : "";
  const rows = ["system", "signals", "fair", "model", "market", "history"].map((k) => `
    <tr><td>${names[k]}</td><td>${rateCell(a.live[k])}</td><td>${rateCell(a.live_24h[k])}</td><td>${rateCell(a.backtest[k])}</td></tr>`).join("");
  $("accuracy").innerHTML = `
    <div class="headlines">
      ${headline("Вероятность, что система угадает исход", a.live.system, basis)}
      ${headline(`Когда система даёт сигнал (уверенность ≥${pct(a.signal_level, 0)})`, sig, sigBasis)}
      <div class="headline">
        <div class="label">Преимущество над ценой ставки</div>
        <div class="muted">${edgeText}. Ноль и ниже — рынок уже учёл то, что знает система.</div>
      </div>
      ${vsLine(a.live, "Модель минус рынок, живые")}
      ${vsLine(a.backtest, "Модель минус рынок, проверка")}
      ${levelLine}
      <div class="headline">
        <div class="label">Ставки по совету «Ставить» (Chainlink против цены, от +5 ¢)</div>
        <div class="muted">${betsText}. Первая ставка в окне, покупка по цене + 1 ¢.</div>
      </div>
    </div>
    <div class="table-plain"><table>
      <tr><th>Метод</th><th>Живые, всё время</th><th>Живые, 24 часа</th><th>Проверка, ${testDays} дн.</th></tr>
      ${rows}
    </table>
    <p class="muted small">${tr("The headline and the System cell in Live, all time are Accuracy on the summary. The test column is a different sample.")}
      Живой прогноз фиксируется до старта окна — последний из блока «Следующее окно»
      за 30 с до старта; если сборщик его пропустил — в первые секунды окна. В проверке цена рынка в первые 10 секунд
      есть у немногих окон, поэтому там система почти везде равна модели. Рынок в проверке — первая точка истории
      (10–60 с после старта), то есть с форой.</p></div>`;
  })();
  return accuracyFlight;
}

const roi = (v) => (v == null ? "—" : `${v >= 0 ? "+" : ""}${(v * 100).toFixed(1)}%`);
const money = (v) => (v == null ? "—" : `${v >= 0 ? "+" : "−"}$${Math.abs(v).toFixed(0)}`);

function strategyStats(s, r) {
  if (!s || !s.n) return "ставок нет";
  return `${s.n} ставок, выиграно ${s.wins} (${pct(s.wins / s.n, 0)}), средняя цена ${s.avg_ask.toFixed(2)}; ` +
    `ROI ${roi(s.roi)} (95%: ${roi(s.roi_lo)}…${roi(s.roi_hi)}); по $${r.flat_stake}: ${money(s.flat_pnl)}, ` +
    `просадка до ${money(-s.flat_drawdown)}; ¼ Келли из $${r.bank}: $${s.kelly_bank.toFixed(0)}`;
}

function dipBlock(r) {
  const dips = r.dips;
  if (!dips || !(dips.rules || []).length) return "";
  const leader = dips.leader;
  const rows = dips.rules.map((rule) => {
    const tr = rule.train || {};
    const te = rule.test || {};
    const mark = leader && leader.key === rule.key ? " ★" : "";
    return `<tr><td>${rule.label}${mark}</td><td>${tr.n || 0}</td><td>${roi(tr.roi)}</td><td>${roi(tr.roi_lo)}</td>
      <td>${te.n || 0}</td><td>${roi(te.roi)}</td><td>${roi(te.roi_lo)}</td></tr>`;
  }).join("");
  const active = dips.active;
  const activeLine = active
    ? `<p class="muted small">Живое правило этого рынка: ${active.label}. Подбор ${active.train.n || 0} ставок, ROI ${roi(active.train.roi)}, низ ${roi(active.train.roi_lo)}. Проверка ${active.test.n || 0} ставок, ROI ${roi(active.test.roi)}, низ ${roi(active.test.roi_lo)}. Сигнал идёт, подтверждённым не считается.</p>`
    : "";
  const head = !leader
    ? "Ни одно правило не набрало на подборе 30 ставок с нижней границей ROI выше нуля."
    : leader.verified
      ? `Лидер «${leader.label}» прошёл проверку. Совет «Что делать» от этого не меняется.`
      : `Лидер подбора — «${leader.label}». На проверке нижняя граница не выше нуля, совет не меняется.`;
  return `<h3 class="small">Просадка фаворита, 15 правил</h3>
    ${activeLine}
    <p class="muted small">${head} Цена — середина стакана. Звезда — лидер подбора, не победитель проверки.
      Окон с ценой: ${dips.windows || 0}.</p>
    <div class="table-plain"><table>
      <tr><th>Правило</th><th>Подбор</th><th>ROI</th><th>низ</th><th>Проверка</th><th>ROI</th><th>низ</th></tr>
      ${rows}
    </table></div>`;
}

async function refreshStrategies() {
  const r = await getJSON("/api/strategies");
  const sumEl = $("strategies-summary");
  const cov = r.coverage || {};
  const since = (cov.since ? ` с ${dt(cov.since)}` : "") + (cov.gaps
    ? `; простои: ${cov.gaps}, −${(cov.lost_seconds / 3600).toFixed(1)} ч`
    : "");
  const intro = `<p class="muted small">Окон с исходом: <b>${r.windows}</b>${since}. Первый тик в 10 с от входа;
    подбор — 2/3 окон, проверка — треть. Подтверждение: ≥${r.min_bets} ставок на проверке и нижняя граница ROI &gt; 0.
    «Эффективность» — обзор журнала по всей выборке, ставку не разрешает. ${currentTf === "1h"
    ? "На часе уведомление: рынок, через 15 мин после старта, всегда вероятная сторона. Подбор выбирал первую минуту. Проверка 15-ю минуту не подтвердила."
    : "Уведомления идут по одному правилу: система за 15 с, только если котировка не выше её вероятности. Допуск цены остаётся на ордере. Новые окна после 25 ноября подтверждают правило при нижней границе ROI &gt; 0."}
    WATCH («модель за 10 с») в таблице сравнения остаётся, пока проверка режима его не подтвердит. Совет «Что делать» ждёт того же подтверждения.</p>`;
  const entryName = (e) => (e < 0 ? `${e} с` : e === 0 ? "старт" : `+${e} с`);
  const compare = (r.entry_compare || []).map((c) => {
    const tr = c.train || {};
    const te = c.test || {};
    const rule = c.rule && c.rule[0] === "fav_up" ? "только Up" : "fav";
    return `<tr><td>${entryName(c.entry)}</td><td>${rule}</td><td>${tr.n || 0}</td><td>${pct(tr.hit, 0)}</td>
      <td>${roi(tr.roi)}</td><td>${te.n || 0}</td><td>${pct(te.hit, 0)}</td><td>${roi(te.roi)}</td><td>${roi(te.roi_lo)}</td></tr>`;
  }).join("");
  const compareBlock = compare ? `<h3 class="small">Модель без тренда: входы −10 / 0 / +10 с</h3>
    <div class="table-plain"><table>
      <tr><th>Вход</th><th>Правило</th><th>Подбор</th><th>Угадано</th><th>ROI</th>
        <th>Проверка</th><th>Угадано</th><th>ROI</th><th>низ</th></tr>
      ${compare}
    </table></div>` : "";
  const edgeLv = r.edge_level;
  const edgeNote = edgeLv
    ? `<p class="muted small">Порог сигнала по краю на проверке: от ${pct(edgeLv.level, 0)}, край ${cents(edgeLv.edge)} (n = ${edgeLv.n}).</p>`
    : `<p class="muted small">Порога с положительным краем на проверке (n ≥ ${r.min_bets}) нет — сигнал по-прежнему от 55%.</p>`;
  const b = r.best;
  if (!b) {
    if (sumEl) sumEl.textContent = `сбор · ${r.windows || 0} окон`;
    $("strategies").innerHTML = `<p class="muted">Ни одна комбинация пока не набрала ${r.min_bets} ставок на подборе.</p>${intro}${edgeNote}${compareBlock}${dipBlock(r)}`;
    return;
  }
  const status = b.verified
    ? '<span class="up">подтверждена — «Что делать» следует ей</span>'
    : "на проверке; советы пока не меняет";
  if (sumEl) {
    sumEl.innerHTML = b.verified
      ? `<span class="up">✓ ${b.label}</span> · проверка ROI ${roi(b.test && b.test.roi)}`
      : `${b.label} · проверка ${b.test && b.test.n || 0} ставок, ROI ${roi(b.test && b.test.roi)}`;
  }
  const s = b.success;
  const successText = s
    ? `выигрыш <b>${pct(s.win_rate, 0)}</b> (95%: ${pct(s.win_lo, 0)}–${pct(s.win_hi, 0)}); ` +
      `прибыльна с вероятностью <b>${pct(s.p_profitable, 0)}</b>; день в плюсе ${pct(s.p_day, 0)}, неделя ${pct(s.p_week, 0)}`
    : "на проверке меньше двух ставок";
  const top = (r.top || []).slice(0, 10).map((c) => `
    <tr><td>${c.label}</td><td>${c.train.n}</td><td>${roi(c.train.roi)}</td>
      <td>${c.test.n || 0}</td><td>${roi(c.test.roi)}</td><td>${roi(c.test.roi_lo)}</td>
      <td>${money(c.all.flat_pnl)}</td><td>${c.all.kelly_bank ? `$${c.all.kelly_bank.toFixed(0)}` : "—"}</td></tr>`).join("");
  const entries = [...new Set((r.reliability || []).map((x) => x.entry))];
  const methods = { market: tr("Market"), history: tr("History"), model: tr("Model"), system: tr("System"), fair: "Chainlink" };
  const rel = Object.entries(methods).map(([m, name]) => `<tr><td>${name}</td>${entries.map((e) => {
    const x = (r.reliability || []).find((y) => y.method === m && y.entry === e) || {};
    return `<td title="Brier ${x.brier == null ? "—" : x.brier.toFixed(3)}, окон ${x.n || 0}">${pct(x.accuracy, 0)}</td>`;
  }).join("")}</tr>`).join("");
  const slices = (b.slices || []).map((sl) => sl.values.map((v, i) => `
    <tr>${i === 0 ? `<td rowspan="${sl.values.length}">${sl.name}</td>` : ""}<td>${v.value}</td><td>${v.windows}</td>
      <td>${pct(v.up_rate, 1)}</td><td>${v.bets.n || 0}</td><td>${roi(v.bets.roi)}</td><td>${roi(v.bets.roi_lo)}</td></tr>`)
    .join("")).join("");
  $("strategies").innerHTML = `
    <div class="headlines">
      <div class="headline"><div class="label">Лучшая</div><div><b>${b.label}</b></div>
        <div class="muted">${status}</div></div>
      <div class="headline"><div class="label">Подбор</div><div class="muted">${strategyStats(b.train, r)}</div></div>
      <div class="headline"><div class="label">Проверка</div><div class="muted">${strategyStats(b.test, r)}</div></div>
      <div class="headline"><div class="label">Успех</div><div class="muted">${successText}</div></div>
    </div>
    ${intro}
    ${edgeNote}
    ${compareBlock}
    ${dipBlock(r)}
    <div class="table-plain"><table>
      <tr><th>Топ-10 по подбору</th><th>Подбор</th><th>ROI</th><th>Проверка</th>
        <th>ROI</th><th>низ</th><th>По $${r.flat_stake}</th><th>Келли</th></tr>
      ${top}
    </table></div>
    ${slices ? `<h3 class="small">В разных условиях</h3>
    <div class="table-plain"><table>
      <tr><th>Условие</th><th>Значение</th><th>Окон</th><th>Up</th><th>Ставок</th><th>ROI</th><th>низ</th></tr>
      ${slices}
    </table></div>` : ""}
    <h3 class="small">Точность методов по моменту входа</h3>
    <div class="table-plain"><table>
      <tr><th>Метод</th>${entries.map((e) => `<th>${entryName(e)}</th>`).join("")}</tr>
      ${rel}
    </table></div>`;
}

function journalStats(s) {
  if (!s || !s.n) return "ставок нет";
  return `${s.n} ставок, побед ${s.wins} (${pct(s.win_rate, 0)}), ROI ${roi(s.roi)} (нижняя граница ${roi(s.roi_lo)})`;
}

function trendBestCell(item) {
  if (!item) return "—";
  const mark = item.verified ? " · проверка подтвердила" : "";
  return `${item.label}<br><span class="muted">подбор ${journalStats(item.train)}; проверка ${journalStats(item.test)}${mark}</span>`;
}

function exchangeCell(block) {
  if (!block || !block.n) return "—";
  const hit = block.rate == null ? "—" : `${(block.rate * 100).toFixed(0)}%`;
  return `${block.wins}/${block.n}, ${hit}<br>${roi(block.roi)}, граница ${roi(block.roi_lo)}`;
}

async function refreshExchangeRules() {
  const box = $("exchange-rules");
  if (!box) return;
  let report;
  try {
    const res = await fetch(apiUrl("/api/exchange-rules"));
    if (!res.ok) throw new Error(res.status);
    report = await res.json();
  } catch (e) {
    box.innerHTML = `<p class="muted">Не удалось загрузить: ${e.message || e}</p>`;
    return;
  }
  if (report.pending) {
    box.innerHTML = `<p class="muted">${report.note || tr("still computing")}</p>`;
    return;
  }
  const cards = (report.rules || []).map((rule) => {
    const slices = (rule.slices || []).map((part) =>
      `<tr><td>${part.label}</td><td colspan="3">${exchangeCell(part)}</td></tr>`).join("");
    const mark = rule.verified
      ? "Порог проверки пройден, в ордера всё равно не идёт"
      : "В ордера не идёт";
    return `<h3 class="small">${rule.title}</h3>
      <p class="muted small">${rule.text}</p>
      <div class="table-plain"><table>
        <tr><th></th><th>Вся история</th><th>Подбор</th><th>Проверка</th></tr>
        <tr><td>${rule.window}</td><td>${exchangeCell(rule.all)}</td><td>${exchangeCell(rule.fit)}</td><td>${exchangeCell(rule.test)}</td></tr>
        ${slices}
      </table></div>
      <p class="muted small">${mark}. ${rule.bybit}</p>`;
  }).join("");
  const when = report.generated_at ? `обновлено ${dt(report.generated_at)}` : "";
  box.innerHTML = `<p class="muted small">${report.note || ""} ${when}</p>${cards || "<p class=\"muted\">нет данных</p>"}`;
  const sum = $("exchange-rules-summary");
  if (sum) {
    const bits = (report.rules || []).map((rule) => {
      const test = rule.test || {};
      return `${rule.key} ${test.wins || 0}/${test.n || 0}`;
    });
    sum.textContent = bits.join(" · ") || tr("analysis only, no orders");
  }
}

async function refreshEffectiveness() {
  let r;
  try {
    const res = await fetch(apiUrl("/api/effectiveness"));
    if (!res.ok) throw new Error(res.status);
    r = await res.json();
  } catch (e) {
    $("effectiveness").innerHTML = `<p class="muted">Не удалось загрузить: ${e.message || e}</p>`;
    return;
  }
  if (r.pending) {
    $("effectiveness").innerHTML = `<p class="muted">${tr("still computing")}</p>`;
    return;
  }
  const minBets = r.min_bets || 30;
  const block = (r.by_tf && r.by_tf[currentTf]) || {};
  const methods = block.methods || {};
  const strat = block.strategies || {};
  const summaryRows = (r.summaries || []).map((s) => {
    const best = s.best;
    const data = s.verified
      ? '<span class="up">проверка пройдена</span>'
      : s.enough_data ? "на подборе" : `<span class="muted">мало окон</span>`;
    return `<tr${s.tf === currentTf ? ' class="row-active"' : ""}>
      <td>${s.label || s.tf}</td><td>${s.windows ?? 0}</td>
      <td>${best && best.test ? roi(best.test.roi) : "—"}</td>
      <td>${best ? best.label : "—"}</td><td>${data}</td></tr>`;
  }).join("");
  const methodNames = {
    system: tr("System"), fair: "Chainlink", model: tr("Model"), market: tr("Market"), history: tr("History"),
  };
  const methodRows = Object.keys(methodNames).map((k) => {
    const m = methods[k] || {};
    const edge = m.edge || {};
    return `<tr><td>${methodNames[k]}</td><td>${rateCell(m)}</td>
      <td>${m.brier == null ? "—" : m.brier.toFixed(3)}</td>
      <td>${edge.per_share == null ? "—" : `${edge.per_share >= 0 ? "+" : ""}${(edge.per_share * 100).toFixed(1)} ¢`}
        <span class="muted">(${edge.n || 0})</span></td></tr>`;
  }).join("");
  const top = (strat.top || []).slice(0, 8).map((c) => {
    const tr = c.train || {};
    const te = c.test || {};
    return `<tr><td>${c.label}</td><td>${tr.n || 0}</td><td>${roi(tr.roi)}</td><td>${roi(tr.roi_lo)}</td>
      <td>${te.n || 0}</td><td>${roi(te.roi)}</td><td>${roi(te.roi_lo)}</td></tr>`;
  }).join("");
  const trendCmp = `
    <tr><td>Без фильтра</td><td>${trendBestCell(strat.best_no_trend)}</td></tr>
    <tr><td>Только рост</td><td>${trendBestCell(strat.best_up)}</td></tr>
    <tr><td>Только падение</td><td>${trendBestCell(strat.best_down)}</td></tr>
    <tr><td>По тренду</td><td>${trendBestCell(strat.best_with_trend)}</td></tr>
    <tr><td>Против тренда</td><td>${trendBestCell(strat.best_against_trend)}</td></tr>`;
  const vectors = (r.vectors || []).map((v) => `<li>${v}</li>`).join("")
    || "<li class=\"muted\">Пока нет выводов — копим журнал ставок.</li>";
  const book = strat.ensemble || {};
  const bookTest = book.test || {};
  const weightRows = (book.weights || []).map((w) => `
    <tr><td>${w.label}</td><td>${pct(w.share, 0)}</td><td>${w.train_n}</td><td>${roi(w.train_lo)}</td></tr>`).join("");
  const bookText = book.status === "weighted"
    ? `На проверке ${bookTest.n || 0} окон, ROI ${roi(bookTest.roi)}, нижняя граница ${roi(bookTest.roi_lo)}. Вес — нижняя граница ROI на подборе, в совет «Что делать» не идёт.`
    : book.status === "no_edge"
      ? "На подборе ни у одной стратегии с достаточной выборкой нижняя граница ROI не выше нуля, поэтому веса в общем учёте нулевые."
      : "Для общего учёта пока мало окон.";
  const when = r.generated_at ? `обновлено ${dt(r.generated_at)}` : "";
  const curSummary = (r.summaries || []).find((s) => s.tf === currentTf);
  const sumEl = $("effectiveness-summary");
  if (sumEl) {
    sumEl.textContent = curSummary && curSummary.best
      ? `${curSummary.windows || 0} окон · проверка ROI ${roi(curSummary.best.test && curSummary.best.test.roi)} · ${curSummary.best.label}`
      : `${when || "журнал ставок по режимам"}`;
  }
  $("effectiveness").innerHTML = `
    <div class="headlines">
      <div class="headline"><div class="label">Куда смотреть</div>
        <ul class="vectors">${vectors}</ul>
        <div class="muted small">${when}</div></div>
    </div>
    <p class="muted small">Лидер выбран по первым 2/3 окон. Проверка — последняя треть. Подтверждение только у этого лидера,
      если на проверке ≥${minBets} ставок и нижняя граница ROI &gt; 0. Этот блок — обзор журнала, не разрешение торговать.
      Фильтры up и with, down и against считаются отдельно и сравниваются с той же связкой без фильтра.</p>
    <div class="table-plain"><table>
      <tr><th>Режим</th><th>Окон</th><th>ROI проверки</th><th>Лидер подбора</th><th>Статус</th></tr>
      ${summaryRows || "<tr><td colspan=\"5\" class=\"muted\">нет данных</td></tr>"}
    </table></div>
    <h3 class="small">Методы (${TF_LABELS[frameOf(currentTf)] || currentTf})</h3>
    <div class="table-plain"><table>
      <tr><th>Метод</th><th>Угадано</th><th>Brier</th><th>Край над ценой</th></tr>
      ${methodRows}
    </table></div>
    <h3 class="small">Общий учёт <span class="muted">вес по подбору, результат на проверке</span></h3>
    <p class="muted small">${bookText}</p>
    ${weightRows ? `<div class="table-plain"><table>
      <tr><th>Стратегия</th><th>Вес</th><th>Подбор, ставок</th><th>Нижняя граница подбора</th></tr>
      ${weightRows}
    </table></div>` : ""}
    <h3 class="small">Топ подбора</h3>
    <div class="table-plain"><table>
      <tr><th>Стратегия</th><th>Подбор</th><th>ROI</th><th>низ</th>
        <th>Проверка</th><th>ROI</th><th>низ</th></tr>
      ${top || "<tr><td colspan=\"7\" class=\"muted\">пока нет закрытых ставок</td></tr>"}
    </table></div>
    <h3 class="small">Фильтр тренда</h3>
    <div class="table-plain"><table>
      <tr><th>Группа</th><th>Лучшая</th></tr>
      ${trendCmp}
    </table></div>`;
}

async function refreshQuality() {
  const q = await getJSON("/api/calibration");
  const b = q.backtest;
  const fmt = (v) => (v == null ? "—" : v.toFixed(4));
  if (!b) {
    $("quality").innerHTML = '<p class="muted">Модель ещё не обучена: нужны исходы и свечи BTC. Обучение запускается фоном.</p>';
    return;
  }
  const same = b.same_set || {};
  const checkpointLabel = (e) => {
    const sec = Number(e);
    if (sec >= 3600 && sec % 3600 === 0) return `Модель, ${sec / 3600} ч от старта`;
    if (sec % 60 === 0) return `Модель, ${sec / 60} мин от старта`;
    return `Модель, ${sec} с от старта`;
  };
  const cps = Object.entries(b.model_by_checkpoint || {})
    .map(([e, v]) => `<tr><td>${checkpointLabel(e)}</td><td>${fmt(v.brier)}</td><td>${pct(v.accuracy)}</td><td>${v.n}</td></tr>`).join("");
  const live = q.live || {};
  const liveRows = ["market", "history", "model"].map((k) => {
    const name = { market: tr("Market"), history: tr("History"), model: tr("Model") }[k];
    return `<tr><td>${name}</td><td>${fmt(live[k] && live[k].brier)}</td><td></td><td>${live[k] ? live[k].n : 0}</td></tr>`;
  }).join("");
  const testDays = q.test_days || 7;
  const second = checkpointLabel(q.second_checkpoint ?? 60).replace("Модель, ", "");
  $("quality").innerHTML = `
    <p class="muted small">Brier score: меньше — лучше; 0.25 — уровень монетки. Проверка на последних ${testDays} днях
      (с ${dt(b.test_from)}), модель обучена ${dt(q.trained_at)} на более ранних окнах.</p>
    <div class="table-plain"><table>
      <tr><th>Метод</th><th>Brier</th><th>Точность</th><th>Окон</th></tr>
      <tr><td>Константа (доля Up ${pct(b.base_rate_train)})</td><td>${fmt(b.brier_constant)}</td><td></td><td>${b.test_windows}</td></tr>
      <tr><td>История</td><td>${fmt(b.brier_history)}</td><td></td><td>${b.test_windows}</td></tr>
      <tr><td>Рынок, первая точка истории (20–60 с)</td><td>${fmt(b.brier_market_first)}</td><td></td><td>${b.market_n}</td></tr>
      ${cps}
      <tr><th colspan="4">Тот же набор окон (${same.n || 0}), где есть цена рынка</th></tr>
      <tr><td>Рынок, первая точка (20–60 с)</td><td>${fmt(same.market)}</td><td></td><td>${same.n || 0}</td></tr>
      <tr><td>История</td><td>${fmt(same.history)}</td><td></td><td>${same.n || 0}</td></tr>
      <tr><td>Модель на старте</td><td>${fmt(same.model)}</td><td></td><td>${same.n || 0}</td></tr>
      <tr><td>Модель, ${second}</td><td>${fmt(same.model_60)}</td><td></td><td>${same.model_60_n ?? same.n ?? 0}</td></tr>
      <tr><th colspan="4">Живые прогнозы сборщика (до старта или в первую минуту)</th></tr>
      ${liveRows}
    </table></div>`;
}

// --- запуск -----------------------------------------------------------------

document.querySelectorAll(".tabs button").forEach((btn) => {
  btn.onclick = () => {
    document.querySelectorAll(".tabs button").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    bucket = btn.dataset.bucket;
    refreshAggregates();
  };
});

// --- уведомление: лидер подбора своего режима; баннер до подтверждения — по кнопке -----

let audioCtx = null;
let alertShown = null;
let titleTimer = null;
let beepTimer = null;
const baseTitle = () => `${pageName()} — ${tr("predictor")}`;
let alertVolume = (() => {
  const v = Number(localStorage.getItem("alertVolume"));
  return Number.isFinite(v) ? Math.min(1, Math.max(0, v)) : 0.7;
})();

function beepBurst() {
  if (!audioCtx || audioCtx.state !== "running" || alertVolume <= 0) return;
  const t0 = audioCtx.currentTime;
  const peak = 0.45 * alertVolume;
  [[523, 0], [784, 0.12], [1046, 0.24], [784, 0.4], [1046, 0.52]].forEach(([freq, delay]) => {
    const at = t0 + delay;
    const osc = audioCtx.createOscillator();
    const gain = audioCtx.createGain();
    osc.type = "square";
    osc.frequency.value = freq;
    gain.gain.setValueAtTime(0.0001, at);
    gain.gain.exponentialRampToValueAtTime(Math.max(0.0001, peak), at + 0.02);
    gain.gain.exponentialRampToValueAtTime(0.0001, at + 0.2);
    osc.connect(gain).connect(audioCtx.destination);
    osc.start(at);
    osc.stop(at + 0.22);
  });
  if (navigator.vibrate) navigator.vibrate([200, 80, 200, 80, 400]);
}

function startBeepLoop() {
  stopBeepLoop();
  beepBurst();
  beepTimer = setInterval(beepBurst, 1800);
}

function stopBeepLoop() {
  clearInterval(beepTimer);
  beepTimer = null;
}

// Браузер разрешает звук только после действия пользователя, поэтому его включают кнопкой
// (после перезагрузки страницы — любым щелчком, если звук уже включали).
async function enableSound() {
  audioCtx = audioCtx || new AudioContext();
  await audioCtx.resume();
  localStorage.setItem("alertSound", "1");
  if ("Notification" in window && Notification.permission === "default") await Notification.requestPermission();
  renderAlertControls();
}

function renderAlertControls() {
  const on = audioCtx && audioCtx.state === "running";
  $("alert-enable").textContent = on ? tr("Sound on") : tr("Enable sound");
  $("alert-enable").classList.toggle("on", Boolean(on));
  const uv = $("alert-unverified");
  if (uv) {
    uv.classList.toggle("on", alertUnverified);
    uv.textContent = alertUnverified ? tr("Show before confirmation: yes") : tr("Show before confirmation");
  }
  const slider = $("alert-volume");
  const label = $("alert-volume-label");
  if (slider) slider.value = String(Math.round(alertVolume * 100));
  if (label) label.textContent = `${Math.round(alertVolume * 100)}%`;
  renderAlertTfToggles();
}

function setAlertVolume(percent) {
  alertVolume = Math.min(1, Math.max(0, Number(percent) / 100));
  localStorage.setItem("alertVolume", String(alertVolume));
  const label = $("alert-volume-label");
  if (label) label.textContent = `${Math.round(alertVolume * 100)}%`;
}

function saveAlertTf() {
  localStorage.setItem("alertTf", JSON.stringify(alertTf));
}

function reloadAlertTf() {
  alertTf = loadAlertTf();
}

function alertEnabled(tf) {
  const frame = frameOf(tf);
  if (!TF_LABELS[frame] || assetOf(tf) !== currentAsset) return false;
  return alertTf[tf] === true;
}

function renderAlertTfToggles() {
  const el = $("alert-tf-toggles");
  if (!el) return;
  el.innerHTML = "";
  ASSETS[currentAsset].frames.forEach((frame) => {
    const tf = currentAsset === "btc" ? frame : `${currentAsset}-${frame}`;
    const w = watchByTf[tf];
    const ready = Boolean(w && w.verified);
    const b = document.createElement("button");
    b.type = "button";
    b.dataset.tf = tf;
    b.textContent = frame;
    b.classList.toggle("on", alertEnabled(tf));
    b.classList.toggle("ready", ready);
    b.classList.toggle("waiting", Boolean(w) && !ready);
    const t = (w && w.test) || {};
    b.title = (alertEnabled(tf) ? tr("notifications on") : tr("notifications off")) +
      ` · ${TF_LABELS[frame]}` +
      (w ? (ready ? ` · ${tr("signal ready")}` : ` · ${tr("waiting for confirmation")} ${t.n || 0}/${w.min_bets || 30}`) : "");
    b.onclick = () => {
      alertTf[tf] = !alertEnabled(tf);
      saveAlertTf();
      if (!alertTf[tf]) pruneDisabledAlerts();
      renderAlertTfToggles();
      renderWatch(watchByTf[currentTf]);
    };
    el.appendChild(b);
  });
}

function renderWatch(w) {
  const el = $("watch-status");
  if (!el) return;
  const enabled = ASSETS[currentAsset].frames
    .map((frame) => (currentAsset === "btc" ? frame : `${currentAsset}-${frame}`))
    .filter((tf) => alertEnabled(tf));
  if (!enabled.length) {
    el.textContent = tr("notifications are off for every market — turn on 5m / 15m / 1h / 4h / 1d with the buttons above");
    return;
  }
  const parts = enabled.map((tf) => {
    const s = watchByTf[tf] || (tf === currentTf ? w : null);
    if (!s) return `${tf}: …`;
    const t = s.test || {};
    const name = s.label || tr("model at 10s");
    const spare = s.alert_source === "watch" ? ` · ${tr("fallback rule, no leader")}` : "";
    if (s.verified) return `<b class="up">${tf}</b> ${name} · ${tr("ready")}`;
    const need = (s.min_bets || 30) - (t.n || 0);
    const roiPart = t.n ? `, ROI ${roi(t.roi)}${t.roi_lo != null && t.roi_lo <= 0 ? tr(", lower ROI bound ≤ 0") : ""}` : "";
    return `${tf}: ${name}${spare} · ${t.n || 0}/${s.min_bets || 30}${need > 0 ? ` (−${need})` : ""}${roiPart}`;
  });
  const mode = alertUnverified
    ? `<span class="up">${tr("banner before confirmation is on")}</span>`
    : `<span class="muted">${tr("banner only after confirmation — turn on Show before confirmation")}</span>`;
  const last = lastAlertSummary ? ` · последний: ${lastAlertSummary}` : "";
  const skips = enabled.map((tf) => {
    const s = watchByTf[tf] || (tf === currentTf ? w : null);
    return s && s.skip ? `${tf}: сигнал пропущен — ${s.skip}` : "";
  }).filter(Boolean);
  const skipLine = skips.length ? `<br>${skips.join("<br>")}` : "";
  el.innerHTML = `${parts.join("<br>")} · ${mode}${last}${skipLine}`;
}

function flashTitle(text) {
  clearInterval(titleTimer);
  let on = false;
  titleTimer = setInterval(() => { on = !on; document.title = on ? `!!! ${text} !!!` : baseTitle(); }, 500);
}

const activeAlerts = {}; // tf → сигнал, пока баннер открыт
const alertNotes = {};   // tf → системное уведомление, чтобы выключить его вместе с режимом

function closeAlertNote(tf) {
  const note = alertNotes[tf];
  if (!note) return;
  try { note.close(); } catch (_) { /* уже закрыто */ }
  delete alertNotes[tf];
}

function hideAlert() {
  $("alert-banner").hidden = true;
  $("alert-overlay").hidden = true;
  document.body.classList.remove("alert-active");
  alertShown = null;
  Object.keys(activeAlerts).forEach((k) => delete activeAlerts[k]);
  Object.keys(alertNotes).forEach(closeAlertNote);
  stopBeepLoop();
  clearInterval(titleTimer);
  document.title = baseTitle();
}

function pruneDisabledAlerts() {
  reloadAlertTf();
  if (!Object.keys(activeAlerts).length) return;
  renderAlertBanner(false);
}

function renderAlertBanner(test = false) {
  if (!test) {
    Object.keys(activeAlerts).forEach((tf) => {
      if (alertEnabled(tf)) return;
      delete activeAlerts[tf];
      closeAlertNote(tf);
    });
  }
  const list = Object.values(activeAlerts);
  if (!list.length && !test) {
    hideAlert();
    return;
  }
  const items = test ? [alertShown] : list;
  const primary = items[0];
  const side = primary.side === "up" ? "UP" : "DOWN";
  const draft = !test && items.some((a) => !a.verified);
  const prefix = test ? tr("CHECK: ") : draft ? tr("ON TEST: ") : "";
  const mixed = items.some((a) => a.side !== primary.side);
  const rows = items.map((a) => {
    const tf = a.tf || currentTf;
    const win = a.window || windowSec;
    const s = a.side === "up" ? '<span class="up">UP</span>' : '<span class="down">DOWN</span>';
    const rule = a.label ? `<div class="alert-rule">${a.label}</div>` : "";
    return `<div class="alert-row"><b>${tf}</b> ${s} · ${tr("price")} ${a.ask.toFixed(2)} · ${pct(a.p)} ·
      ${tr("window")} ${hm(a.start_ts)}–${hm(a.start_ts + win)}${rule}</div>`;
  }).join("");
  const banner = $("alert-banner");
  banner.className = `alert-banner alert-${mixed ? "mixed" : primary.side}${draft ? " alert-draft" : ""}`;
  banner.innerHTML = `
    <div class="alert-main">${prefix}${mixed ? tr("SIGNALS") : `${tr("BUY")} ${side}`}</div>
    <div class="alert-sub">${rows}
      <div><span id="alert-left"></span>${draft ? " · стратегия ещё не подтверждена" : ""}</div></div>
    <button type="button" id="alert-close">${tr("Close")}</button>`;
  $("alert-overlay").hidden = false;
  banner.hidden = false;
  document.body.classList.add("alert-active");
  $("alert-close").onclick = hideAlert;
  $("alert-overlay").onclick = hideAlert;
  alertShown = primary;
  updateAlertCountdown();
  if (!test) {
    const sides = [...new Set(items.map((x) => (x.side === "up" ? "UP" : "DOWN")))];
    flashTitle(`${items.map((a) => a.tf || currentTf).join("+")} ${sides.join("/")}`);
  }
}

function showAlert(a, test = false) {
  if (test) {
    alertShown = a;
    renderAlertBanner(true);
    startBeepLoop();
    flashTitle(`КУПИТЬ ${a.side === "up" ? "UP" : "DOWN"}`);
    return;
  }
  const tf = a.tf || currentTf;
  if (!alertEnabled(tf)) return;
  const isNew = !activeAlerts[tf] || activeAlerts[tf].start_ts !== a.start_ts;
  activeAlerts[tf] = { ...a, tf };
  renderAlertBanner(false);
  if (isNew) {
    startBeepLoop();
    if ("Notification" in window && Notification.permission === "granted") {
      closeAlertNote(tf);
      alertNotes[tf] = new Notification(`${tf}: КУПИТЬ ${a.side === "up" ? "UP" : "DOWN"}`, {
        body: `${a.label || "сигнал"} · цена ${a.ask.toFixed(2)} · ${pct(a.p)}`,
        tag: `polyhistory-signal-${tf}`, requireInteraction: true,
      });
    }
  }
}

function updateAlertCountdown() {
  const el = $("alert-left");
  if (!alertShown || !el) return;
  const left = Math.round(alertShown.start_ts - Date.now() / 1000);
  const n = Object.keys(activeAlerts).length;
  const extra = n > 1 ? `${n} режима · ` : "";
  el.textContent = extra + (left > 0 ? `до старта ${left} с` : `окно идёт ${-left} с — цена могла уйти`);
}

function rememberAlert(key) {
  alertSeen.add(key);
  alertedKeys.add(key);
  while (alertSeen.size > 80) alertSeen.delete(alertSeen.values().next().value);
  localStorage.setItem("alertSeen", JSON.stringify([...alertSeen].slice(-80)));
}

function handleAlert(a, tf) {
  if (!a) return;
  if (!a.verified && !alertUnverified) return;
  reloadAlertTf();
  // Канал (SSE, опрос, страница) и подпись сигнала должны быть оба включены:
  // иначе 5m, пришедший с подписью другого режима, проходит фильтр «только 1h».
  const known = (name) => (TF_LABELS[frameOf(name)] && ASSETS[assetOf(name)] ? name : null);
  const channel = known(tf);
  const payload = known(a.tf);
  const keyTf = payload || channel;
  if (!keyTf || (channel && !alertEnabled(channel)) || (payload && !alertEnabled(payload))) return;
  const key = `${keyTf}:${a.start_ts}`;
  if (alertSeen.has(key) || alertedKeys.has(key)) {
    // Уже видели, но баннер мог закрыть — если сигнал ещё активен и баннер открыт другим режимом, добавим строку.
    if (alertShown && !activeAlerts[keyTf]) {
      activeAlerts[keyTf] = { ...a, tf: keyTf };
      renderAlertBanner(false);
    }
    return;
  }
  rememberAlert(key);
  showAlert({ ...a, tf: keyTf });
}

let alertsInflight = false;

async function pollAlerts() {
  if (alertsInflight) return;
  alertsInflight = true;
  try {
    const r = await fetch(apiUrl("/api/alerts/active"), {cache: "no-store", signal: AbortSignal.timeout(8000)});
    if (!r.ok) return;
    const data = await r.json();
    Object.entries(data || {}).forEach(([tf, a]) => {
      if (a && typeof a === "object" && a.start_ts != null) handleAlert(a, tf);
    });
  } catch (_) { /* ignore */ }
  finally { alertsInflight = false; }
}

function connectAlerts() {
  // Один поток на все режимы выбранного актива. Четыре EventSource забивали лимит соединений.
  if (alertSources.all) return;
  const source = new EventSource(apiUrl("/api/alerts?tf=all"));
  alertSources.all = source;
  alertSources.origin = apiOrigin();
  source.onmessage = (e) => {
    try {
      const msg = JSON.parse(e.data);
      if (msg && typeof msg === "object" && Object.prototype.hasOwnProperty.call(msg, "alert")) {
        handleAlert(msg.alert, msg.tf);
      } else {
        handleAlert(msg, currentTf);
      }
    } catch (_) { /* ignore */ }
  };
  source.onerror = () => {
    source.close();
    delete alertSources.all;
    setTimeout(connectAlerts, 3000);
  };
}

let watchInflight = false;

async function refreshWatchAll() {
  if (watchInflight) return;
  watchInflight = true;
  try {
    const r = await fetch(apiUrl("/api/watch"), {cache: "no-store", signal: AbortSignal.timeout(8000)});
    if (!r.ok) return;
    const data = await r.json();
    watchByTf = data || {};
    renderAlertTfToggles();
    renderWatch(watchByTf[currentTf]);
  } catch (e) { console.error(e); }
  finally { watchInflight = false; }
}

$("alert-enable").onclick = enableSound;
$("alert-unverified").onclick = () => {
  alertUnverified = !alertUnverified;
  localStorage.setItem("alertUnverified", alertUnverified ? "1" : "0");
  renderAlertControls();
  renderWatch(watchByTf[currentTf]);
};
$("alert-volume").oninput = (e) => setAlertVolume(e.target.value);
$("alert-volume").onchange = (e) => setAlertVolume(e.target.value);
$("alert-test").onclick = async () => {
  await enableSound();
  const start = Math.ceil(Date.now() / (windowSec * 1000)) * windowSec;
  showAlert({ side: "up", ask: 0.54, p: 0.56, start_ts: start, tf: currentTf, window: windowSec, test: true }, true);
};
if (localStorage.getItem("alertSound")) {
  document.addEventListener("click", () => { if (!audioCtx || audioCtx.state !== "running") enableSound(); }, { once: true });
}
renderAlertControls();
window.addEventListener("storage", (e) => {
  if (e.key !== "alertTf") return;
  reloadAlertTf();
  pruneDisabledAlerts();
  renderAlertTfToggles();
  renderWatch(watchByTf[currentTf]);
});
window.addEventListener("hashchange", () => {
  const next = readLocation();
  if (next.asset === currentAsset && next.tf === currentTf) return;
  currentAsset = next.asset;
  currentTf = next.tf;
  resetViews();
  applyScreen();
});

let lastAlertSummary = "";

function alertIndicators(r, tf) {
  const mark = (p) => p == null ? "" : p > 0.5 ? ' <span class="up">▲</span>' : p < 0.5 ? ' <span class="down">▼</span>' : "";
  const prob = (name, p) => `${name} ${pct(p)}${mark(p)}`;
  const signed = (v) => `${v >= 0 ? "+" : ""}${(v * 100).toFixed(2)}%`;
  const trend = (name, v) => {
    if (v == null) return `${name} —`;
    const cls = v > 0 ? "up" : v < 0 ? "down" : "";
    const arrowMark = v > 0 ? "▲ " : v < 0 ? "▼ " : "";
    return `${name} <span class="${cls}">${arrowMark}${signed(v)}</span>`;
  };
  const probs = [
    prob(tr("market"), r.p_market), prob(tr("history"), r.p_history), prob(tr("model"), r.p_model),
    prob(tr("system"), r.p_system), prob("Chainlink", r.p_fair),
  ].join(" · ");
  const trends = (TREND_SCALES[frameOf(tf)] || TREND_SCALES["5m"]).map(([name, key]) => trend(spanLabel(name), r[key])).join(" · ");
  const bars = rsiEmaBlock(r, frameOf(tf));
  return `${probs}<br>${tr("trend")} ${trends}${bars ? `<br>${bars}` : ""}`;
}

let historyFlight = null;
let historyStamp = "";

function historyAnchor(list) {
  const edge = list.scrollTop;
  for (const card of list.children) {
    if (card.offsetTop + card.offsetHeight > edge + 1) {
      return {id: card.dataset.alert, delta: card.offsetTop - edge};
    }
  }
  return null;
}

function restoreHistoryAnchor(list, anchor, savedTop) {
  if (!list) return;
  const card = anchor && anchor.id ? list.querySelector(`[data-alert="${anchor.id}"]`) : null;
  list.scrollTop = card ? Math.max(0, card.offsetTop - anchor.delta) : savedTop;
}

async function refreshAlertHistory() {
  if (historyFlight) return historyFlight;
  const el = $("alert-history");
  if (!el) return;
  const tf = currentTf;
  historyFlight = (async () => {
  try {
    const data = await getJSON(`/api/alerts/history?tf=${encodeURIComponent(tf)}&limit=0`, 30000);
    if (tf !== currentTf) return;
    const rows = (data.rows || []).filter((r) => !r.tf || r.tf === tf);
    const mine = rows[0];
    if (mine) {
      const side = mine.side === "up" ? "UP" : "DOWN";
      const age = Math.max(0, Math.round(Date.now() / 1000 - mine.at));
      const ago = age < 120 ? `${age} с назад` : age < 3600 ? `${Math.round(age / 60)} мин назад` : dt(mine.at);
      lastAlertSummary = `<b class="${mine.side}">${side}</b> ${ago}, цена ${mine.ask.toFixed(2)}`;
      renderWatch(watchByTf[tf]);
      if (age < 180) {
        handleAlert({ ...mine, verified: Boolean(mine.verified) }, tf);
      }
    } else if (lastAlertSummary) {
      lastAlertSummary = "";
      renderWatch(watchByTf[tf]);
    }
    const label = TF_LABELS[frameOf(tf)] || tf;
    if (!rows.length) {
      el.innerHTML = `<p class="muted">Для ${label} пока пусто. Сигнал пишется в момент входа лучшей стратегии этого режима.
        Баннер: «Звук включён» и при необходимости «Показ до подтверждения».</p>`;
      return;
    }
    const t = data.total || {};
    const verifiedN = rows.filter((r) => r.verified).length;
    const settled = t.settled || 0;
    const wins = t.wins || 0;
    const hit = settled
      ? `${wins}/${settled} (${pct(wins / settled, 0)}), ROI ${roi(t.avg_ret)}`
      : `${t.n || rows.length}, ждут исход`;
    const span = t.first_at && t.last_at ? ` · с ${dt(t.first_at)} по ${dt(t.last_at)}` : "";
    const summary = `${label} · в базе ${t.n ?? rows.length} · подтверждено: ${verifiedN} · ${hit}${span}`;
    const stamp = `${summary}\n${rows.map((r) =>
      [r.start_ts, r.won, r.outcome, r.ret, r.ask, r.p, r.verified, r.label, r.rsi_1m, r.rsi_1d, r.ema_gap_1m, r.trend_15m, r.trend_7d].join(":")).join("\n")}`;
    const prev = el.querySelector(".alert-list");
    if (stamp === historyStamp && prev) return;
    const anchor = prev ? historyAnchor(prev) : null;
    const savedTop = prev ? prev.scrollTop : 0;
    historyStamp = stamp;
    const cards = rows.map((r) => {
      const up = r.side === "up";
      const side = up ? '<b class="up">UP</b>' : '<b class="down">DOWN</b>';
      const mark = r.won == null ? `<span class="muted">${tr("waiting")}</span>`
        : r.won ? `<span class="up">${tr("hit the outcome")}</span>` : `<span class="down">${tr("missed the outcome")}</span>`;
      const outcome = r.outcome == null ? tr("outcome —")
        : r.outcome === "up" ? `${tr("outcome")} <span class="up">Up</span>` : `${tr("outcome")} <span class="down">Down</span>`;
      const ret = r.ret != null ? roi(r.ret) : r.won == null ? "—" : r.won ? `+${((1 / r.ask - 1) * 100).toFixed(0)}%` : "−100%";
      const retClass = r.won == null ? "muted" : r.won ? "up" : "down";
      const check = r.verified ? tr("confirmed") : tr("on test");
      const rule = r.label || tr("strategy not saved");
      const hitClass = r.won == null ? "" : r.won ? " hit" : " miss";
      return `<article class="alert-card ${up ? "side-up" : "side-down"}${hitClass}" data-alert="${tf}-${r.start_ts}">
        <div class="alert-card-top">${side}${mark}<span class="muted">${dt(r.at)}</span><span class="muted">${tr("window")} ${hm(r.start_ts)}</span><span class="${retClass}">${ret}</span></div>
        <div class="alert-card-meta">${tr("price")} ${r.ask.toFixed(2)} · ${tr("probability")} ${pct(r.p)} · ${outcome} · ${check}</div>
        <div class="alert-card-indicators">${alertIndicators(r, tf)}</div>
        <div class="alert-card-rule">${rule}</div>
      </article>`;
    }).join("");
    el.innerHTML = `
      <p class="muted small">${summary}</p>
      <div class="alert-list">${cards}</div>`;
    restoreHistoryAnchor(el.querySelector(".alert-list"), anchor, savedTop);
  } catch (e) {
    historyStamp = "";
    el.innerHTML = `<p class="muted">Не удалось загрузить: ${slowFetchText(e)}</p>`;
  } finally {
    historyFlight = null;
  }
  })();
  return historyFlight;
}

async function refreshSlow() {
  await Promise.allSettled([refreshRibbon(), refreshAccuracy(), refreshAggregates(), refreshPatterns(),
    refreshWinnerMin(), refreshQuality(), refreshStrategies(), refreshEffectiveness(), refreshExchangeRules(),
    refreshWatchAll(), refreshAlertHistory(), refreshSelection()]);
}

function selectionPct(value) {
  if (value == null || Number.isNaN(value)) return "—";
  return `${value >= 0 ? "+" : ""}${(value * 100).toFixed(1)}%`;
}

let selectionFlight = null;

async function refreshSelection() {
  if (selectionFlight) return selectionFlight;
  const now = $("selection-now");
  const log = $("selection-log");
  const summary = $("selection-summary");
  if (!now || !log) return;
  const tf = currentTf;
  selectionFlight = (async () => {
    try {
      const data = await getJSON(`/api/selection?tf=${encodeURIComponent(tf)}`, 20000);
      if (tf !== currentTf) return;
      const leader = data.leader;
      if (summary) {
        summary.textContent = leader
          ? (leader.verified ? tr("confirmed") : tr("on test"))
          : tr("no leader");
      }
      if (!leader) {
        now.innerHTML = `<p class="muted">${tr("No rule has 30 bets on the fit.")}</p>`;
      } else {
        const cut = data.split_at ? tr("Split {time}", {time: dt(data.split_at)}) : tr("The split is not calculated yet");
        now.innerHTML = `<p><b>${esc(leader.label)}</b> · ${leader.verified ? tr("confirmed") : tr("on test")}</p>
          <p class="muted small">${tr("Fit {n} bets, return {roi}, lower bound {lo}.", {n: leader.train_n, roi: selectionPct(leader.train_roi), lo: selectionPct(leader.train_lo)})}
          ${tr("Test {n} bets, return {roi}, lower bound {lo}.", {n: leader.test_n, roi: selectionPct(leader.test_roi), lo: selectionPct(leader.test_lo)})}
          ${cut}, ${tr("windows {n}", {n: data.windows ?? "—"})}.</p>`;
      }
      const rows = data.rows || [];
      log.innerHTML = rows.length
        ? rows.map((row) => `<li><span class="muted">${dt(row.at)}</span> ${esc(row.message)}</li>`).join("")
        : `<li class="muted">${tr("The log appears after the next recalculation.")}</li>`;
    } catch (e) {
      if (tf !== currentTf) return;
      if (summary) summary.textContent = "";
      now.innerHTML = `<p class="muted">Не удалось загрузить: ${slowFetchText(e)}</p>`;
    } finally {
      selectionFlight = null;
    }
  })();
  return selectionFlight;
}

["strategies-card", "exchange-rules-card", "effectiveness-card"].forEach((id) => {
  const el = $(id);
  if (!el) return;
  const key = `open:${id}`;
  if (localStorage.getItem(key) === "1") el.open = true;
  el.addEventListener("toggle", () => localStorage.setItem(key, el.open ? "1" : "0"));
});

const AUTO_TF = ["5m", "15m", "1h", "4h", "1d"];
const AUTO_STATUS = {
  filled: tr("filled status"), skipped: tr("not placed"), rejected: tr("not filled"),
  unconfirmed: tr("unconfirmed"), reserved: tr("reserved"), sending: tr("sent"),
};
let autoSnapshot = null;
let autoSeenEvent = 0;
let autoEventsReady = false;
let autoBusy = false;
let autoBannerTimer = null;

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;", "'": "&#39;",
  }[ch]));
}

function signedUsd(value) {
  if (value == null || Number.isNaN(Number(value))) return "—";
  const n = Number(value);
  const body = usd(Math.abs(n));
  if (n > 0) return `+${body}`;
  if (n < 0) return `−${body}`;
  return body;
}

async function autoJSON(url, options) {
  const opts = {cache: "no-store", ...options};
  if (typeof AbortSignal !== "undefined" && AbortSignal.timeout && !opts.signal) {
    // Пока идёт фоновый пересчёт, снимок автоставок отвечает дольше 8 с.
    opts.signal = AbortSignal.timeout(25000);
  }
  const response = await fetch(apiUrl(url), opts);
  if (!response.ok) {
    let detail = "";
    try { detail = (await response.json()).detail || ""; } catch { /* тело не json */ }
    throw new Error(detail || `${response.status}`);
  }
  return response.json();
}

function dailyLimitHit(row) {
  if (!row) return false;
  const pnl = Number(row.today_pnl);
  const limit = Number(row.daily_loss_usd);
  return Number.isFinite(pnl) && Number.isFinite(limit) && pnl <= -limit;
}

function paintAuto(data) {
  autoSnapshot = data;
  const card = $("autotrade-card");
  if (card) card.classList.toggle("daily-hit", dailyLimitHit(data.timeframes[currentTf]));
  renderAutoBar(data);
  renderAutoControls(data);
  renderAutoEvents(data);
  renderAutoBets(data);
  announceAutoEvents(data);
}

async function postAuto(body) {
  autoBusy = true;
  try {
    const data = await autoJSON("/api/autotrade", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(body),
    });
    autoBusy = false;
    if (document.activeElement && document.activeElement.blur) document.activeElement.blur();
    paintAuto(data);
  } catch (error) {
    autoBusy = false;
    throw error;
  }
}

function renderAutoBar(data) {
  const button = $("auto-master");
  const text = $("autotrade-bar-text");
  if (!button || !text) return;
  const running = Boolean(data.master.running);
  const row = data.timeframes[currentTf];
  const shared = data.masters && data.masters.any !== data.masters.all;
  button.textContent = running ? tr("Stop") : tr("Start");
  button.classList.toggle("auto-stop", running);
  button.title = shared
    ? tr("BTC and the other coins are not on the same start. This button sets both.")
    : tr("Start and stop apply to BTC and the other coins together");
  const keys = data.keys.ready ? tr("keys are set") : tr("keys are not set");
  const balance = data.keys.balance != null ? tr(", balance {amount}", {amount: usd(data.keys.balance)}) : "";
  const client = data.keys.client === "not_installed" ? tr(", exchange client is not installed") : "";
  const own = !row ? "" : row.enabled
    ? ` · ${row.mode === "live" ? tr("live") : tr("paper")} ${usd(row.next_stake)}`
    : tr(" · off");
  text.textContent = `${TF_LABELS[frameOf(currentTf)] || currentTf} · ${running ? tr("running") : tr("stopped")} · ${tr("BTC and the other coins together")} · ${keys}${balance}${client}${own}`;
}

function renderAutoControls(data) {
  const root = $("autotrade-controls");
  const summary = $("autotrade-summary");
  if (!root) return;
  const row = data.timeframes[currentTf];
  const running = data.master.running ? tr("running") : tr("stopped");
  if (summary) summary.textContent = row ? `${TF_LABELS[frameOf(currentTf)]} · ${row.status} · ${running}` : running;
  const sameTab = root.dataset.tf === currentTf;
  if (sameTab && (autoBusy || root.contains(document.activeElement))) return;
  if (!row) return;
  root.dataset.tf = currentTf;
  root.innerHTML = autoCard(data, currentTf);
  const card = root.querySelector(".auto-tf");
  if (card) syncProgression(card);
}

function autoCard(data, tf) {
  const row = data.timeframes[tf];
  const check = row.strategy_verified ? tr("confirmed") : tr("on test");
  const strat = row.strategy_label ? `“${esc(row.strategy_label)}”, ${check}` : tr("strategy not calculated yet");
  const warn = row.enabled && data.master.running && !row.strategy_verified
    ? `<p class="auto-warn">${tr("The strategy is on test — this is not a confirmed rule.")}</p>` : "";
  const open = row.open
    ? ` · ${tr("open position")} ${usd(row.open.filled_usd)} ${row.open.side === "up" ? "Up" : "Down"}` : "";
  const skip = row.last_skip && row.last_skip.reason
    ? `<p class="muted small">${tr("last skip:")} ${esc(row.last_skip.reason)}</p>` : "";
  return `<article class="auto-tf${row.enabled ? " on" : ""}${row.mode === "live" ? " live" : ""}" data-tf="${tf}">
    <div class="auto-tf-head">
      <label><input type="checkbox" data-field="enabled" ${row.enabled ? "checked" : ""}> ${esc(TF_LABELS[frameOf(tf)] || tf)}</label>
      <b>${esc(row.status)}</b>
    </div>
    ${warn}
    <p class="muted small">${strat} · ${esc(row.ladder)}${open} · ${tr("today")} ${signedUsd(row.today_pnl)}${dayResetNote(row)}</p>
    <div class="auto-fields">
      <label>${tr("mode")}
        <select data-field="mode">
          <option value="paper" ${row.mode === "paper" ? "selected" : ""}>${tr("paper")}</option>
          <option value="live" ${row.mode === "live" ? "selected" : ""}>${tr("live")}</option>
        </select>
      </label>
      <label>${tr("base, $")} <input data-field="base_usd" type="number" min="0.01" max="10000" step="0.01" value="${row.base_usd}"></label>
      <label>${tr("progression")}
        <select data-field="progression">
          <option value="off" ${row.progression === "off" ? "selected" : ""}>${tr("none option")}</option>
          <option value="add" ${row.progression === "add" ? "selected" : ""}>${tr("add")}</option>
          <option value="multiply" ${row.progression === "multiply" ? "selected" : ""}>${tr("multiply")}</option>
        </select>
      </label>
      <label class="auto-add">${tr("add, $")} <input data-field="add_usd" type="number" min="0.01" step="0.01" value="${row.add_usd}"></label>
      <label class="auto-factor">${tr("multiplier")} <input data-field="factor" type="number" min="1.01" max="10" step="0.01" value="${row.factor}"></label>
      <label>${tr("cap, $")} <input data-field="max_usd" type="number" min="0.01" step="0.01" value="${row.max_usd}"></label>
      <label>${tr("daily stop, $")} <input data-field="daily_loss_usd" type="number" min="0.01" step="0.01" value="${row.daily_loss_usd}"></label>
      <button type="button" class="auto-span" data-reset-day="${tf}">${tr("Reset the daily limit")}</button>
      <label>${tr("price tolerance")} <input data-field="slippage" type="number" min="0" max="0.5" step="0.01" value="${row.slippage}"></label>
      <label>${tr("pause after a loss, h")} <input data-field="pause_hours" type="number" min="0" max="168" step="0.5" value="${row.pause_hours || 0}"></label>
      <label class="auto-check"><input type="checkbox" data-field="verified_only" ${row.verified_only ? "checked" : ""}> ${tr("confirmed only")}</label>
      <button type="button" data-save="${tf}">${tr("Save")}</button>
    </div>
    <p class="auto-error down" data-error></p>
    ${skip}
  </article>`;
}

function dayResetNote(row) {
  const since = Number(row.pnl_since) || 0;
  const day = Math.floor(Date.now() / 1000 / 86400) * 86400;
  return since >= day ? tr(", score since {time}", {time: hm(since)}) : "";
}

function syncProgression(card) {
  const kind = card.querySelector('[data-field="progression"]').value;
  card.querySelector(".auto-add").hidden = kind !== "add";
  card.querySelector(".auto-factor").hidden = kind !== "multiply";
}

function autoField(card, name) {
  return card.querySelector(`[data-field="${name}"]`);
}

function readAuto(card) {
  const num = (name) => autoField(card, name).value.trim().replace(",", ".");
  return {
    tf: card.dataset.tf,
    mode: autoField(card, "mode").value,
    base_usd: num("base_usd"),
    progression: autoField(card, "progression").value,
    add_usd: num("add_usd"),
    factor: num("factor"),
    max_usd: num("max_usd"),
    daily_loss_usd: num("daily_loss_usd"),
    slippage: num("slippage"),
    pause_hours: num("pause_hours"),
    verified_only: autoField(card, "verified_only").checked,
  };
}

async function saveAuto(tf) {
  const card = document.querySelector(`.auto-tf[data-tf="${tf}"]`);
  const error = card.querySelector("[data-error]");
  const body = readAuto(card);
  const prev = autoSnapshot && autoSnapshot.timeframes[tf];
  if (body.mode === "live" && prev && prev.mode !== "live") {
    if (!window.confirm(tr("Live bets spend money on Polymarket. Save this mode?"))) return;
  }
  error.textContent = "";
  try {
    await postAuto(body);
  } catch (e) {
    error.textContent = e.message || String(e);
  }
}

async function resetAutoDay(tf) {
  const card = document.querySelector(`.auto-tf[data-tf="${tf}"]`);
  const error = card.querySelector("[data-error]");
  const row = autoSnapshot && autoSnapshot.timeframes[tf];
  const now = row ? signedUsd(row.today_pnl) : "—";
  const limit = row ? usd(row.daily_loss_usd) : "—";
  const name = TF_LABELS[frameOf(tf)] || tf;
  if (!window.confirm(tr("Reset the daily score for {name}? It is {now} now, the limit {limit} stays. Only new results count after this. The market will not turn itself on.", {name, now, limit}))) return;
  error.textContent = "";
  try {
    const data = await autoJSON("/api/autotrade/day/reset", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({tf}),
    });
    if (document.activeElement && document.activeElement.blur) document.activeElement.blur();
    paintAuto(data);
  } catch (e) {
    error.textContent = e.message || String(e);
  }
}

async function toggleAutoTf(input) {
  const tf = input.closest(".auto-tf").dataset.tf;
  const error = input.closest(".auto-tf").querySelector("[data-error]");
  error.textContent = "";
  try {
    await postAuto({tf, enabled: input.checked});
  } catch (e) {
    input.checked = !input.checked;
    error.textContent = e.message || String(e);
  }
}

async function liveMarketNames() {
  try {
    const board = await autoJSON("/api/board");
    return (board.rows || []).filter((row) => row.auto && row.auto.enabled && row.auto.mode === "live")
      .map((row) => `${row.asset} ${row.frame_label || row.frame}`);
  } catch {
    return Object.keys(autoSnapshot.timeframes).filter((tf) => {
      const row = autoSnapshot.timeframes[tf];
      return row && row.enabled && row.mode === "live";
    });
  }
}

async function toggleAutoMaster() {
  if (!autoSnapshot) return;
  const running = !autoSnapshot.master.running;
  if (running) {
    const live = await liveMarketNames();
    if (live.length && !window.confirm(tr("Start auto-bets? Live markets: {list}. They will buy on Polymarket.", {list: live.join(", ")}))) return;
  }
  try {
    await postAuto({running, everywhere: true});
  } catch (e) {
    const text = $("autotrade-bar-text");
    if (text) text.textContent = e.message || String(e);
  }
}

function renderAutoEvents(data) {
  const list = $("autotrade-events");
  if (!list) return;
  const rows = [...(data.events || [])].filter((event) => event.tf === currentTf).reverse();
  if (!rows.length) {
    list.innerHTML = `<li class="muted">${tr("Nothing yet. An event appears when an alert arrives.")}</li>`;
    return;
  }
  list.innerHTML = rows.map((event) =>
    `<li><span class="muted">${dt(event.ts)}</span> ${esc(event.message)}</li>`).join("");
}

function announceAutoEvents(data) {
  const rows = data.events || [];
  const maxId = rows.reduce((max, event) => Math.max(max, event.id), 0);
  if (!autoEventsReady) {
    autoEventsReady = true;
    autoSeenEvent = maxId;
    return;
  }
  const fresh = rows.filter((event) => event.id > autoSeenEvent);
  autoSeenEvent = Math.max(autoSeenEvent, maxId);
  const broke = fresh.filter((event) => event.event === "broke");
  if (broke.length) showBalanceWindow(broke[broke.length - 1].message);
  const show = fresh.filter((event) => event.tf === currentTf && (
    ["filled", "won", "lost", "rejected", "unconfirmed", "sent", "paused", "reset"].includes(event.event)
    || (event.event === "skipped" && !/общий стоп|режим выключен|master stop|mode is off/.test(event.message))));
  if (show.length) showTradeBanner(show[show.length - 1]);
}

function showBalanceWindow(message) {
  const box = $("balance-window");
  const text = $("balance-window-text");
  const overlay = $("balance-overlay");
  if (!box || !text || !overlay) return;
  text.textContent = message || tr("Not enough balance to keep trading");
  overlay.hidden = false;
  box.hidden = false;
}

function hideBalanceWindow() {
  const box = $("balance-window");
  const overlay = $("balance-overlay");
  if (box) box.hidden = true;
  if (overlay) overlay.hidden = true;
}

function showTradeBanner(event) {
  const banner = $("trade-banner");
  if (!banner) return;
  banner.hidden = false;
  banner.className = `trade-banner trade-${event.event}`;
  banner.textContent = event.message;
  clearTimeout(autoBannerTimer);
  autoBannerTimer = setTimeout(() => { banner.hidden = true; }, 8000);
}

function renderAutoBets(data) {
  const table = $("autotrade-bets");
  if (!table) return;
  const rows = (data.bets || []).filter((row) => row.tf === currentTf);
  if (!rows.length) {
    table.innerHTML = `<tr><td class="muted">${tr("No bets yet.")}</td></tr>`;
    return;
  }
  const events = data.events || [];
  const head = `<tr><th>Время</th><th>Тип</th><th>Окно</th><th>Уведомление</th><th>План</th><th>Списано</th><th>Цена</th><th>Статус</th><th>Итог</th><th>Результат</th></tr>`;
  const body = rows.map((row) => {
    const side = row.side === "up" ? "UP" : "DOWN";
    const check = row.verified ? tr("confirmed") : tr("on test");
    const note = `${side} ${Number(row.ask).toFixed(2)} · ${pct(row.p)} · ${esc(row.label || tr("unsigned"))} · ${check}`;
    const result = row.status !== "filled" ? "—"
      : row.won == null ? tr("waiting") : row.won ? tr("won") : tr("lost");
    const resultClass = row.won == null ? "muted" : row.won ? "up" : "down";
    const price = row.fill_price != null ? Number(row.fill_price).toFixed(2) : "—";
    const own = events.filter((event) => event.bet_id === row.id).map((event) => esc(event.message)).join("<br>");
    const extra = [row.reason ? esc(row.reason) : "", row.order_id ? `order ${esc(row.order_id)}` : "", own].filter(Boolean).join("<br>");
    return `<tr>
      <td>${dt(row.created_at)}</td>
      <td>${row.mode === "live" ? tr("live") : tr("paper")}</td>
      <td>${hm(row.start_ts)}</td>
      <td class="auto-note">${note}<br><button type="button" data-open-alert="${esc(row.tf)}:${row.start_ts}">${tr("to the alert")}</button></td>
      <td>${usd(row.stake_usd)}${row.prog_note ? `<div class="muted small">${esc(row.prog_note)}</div>` : ""}</td>
      <td>${row.filled_usd != null && row.status === "filled" ? usd(row.filled_usd) : "—"}</td>
      <td>${price}</td>
      <td>${esc(AUTO_STATUS[row.status] || row.status)}</td>
      <td class="${resultClass}">${result}</td>
      <td class="${resultClass}">${row.pnl == null ? "—" : signedUsd(row.pnl)}</td>
    </tr>${extra ? `<tr><td class="auto-note muted" colspan="10">${extra}</td></tr>` : ""}`;
  }).join("");
  table.innerHTML = head + body;
}

async function openAutoAlert(tf, start) {
  if (tf !== currentTf && TF_LABELS[frameOf(tf)]) setTf(tf);
  await refreshAlertHistory();
  const card = document.querySelector(`[data-alert="${tf}-${start}"]`);
  if (!card) return;
  card.classList.add("alert-linked");
  card.scrollIntoView({behavior: "smooth", block: "center"});
}

async function refreshAutotrade() {
  try {
    paintAuto(await autoJSON(`/api/autotrade?tf=${encodeURIComponent(currentTf)}`));
  } catch (e) {
    const summary = $("autotrade-summary");
    if (summary) summary.textContent = tr("could not load");
    const text = $("autotrade-bar-text");
    if (text && !autoSnapshot) text.textContent = tr("could not load");
  }
}

$("autotrade-controls").addEventListener("change", (event) => {
  const field = event.target.dataset.field;
  if (field === "enabled") toggleAutoTf(event.target);
  if (field === "progression") syncProgression(event.target.closest(".auto-tf"));
});
$("autotrade-controls").addEventListener("click", (event) => {
  const save = event.target.closest("[data-save]");
  if (save) saveAuto(save.dataset.save);
  const reset = event.target.closest("[data-reset-day]");
  if (reset) resetAutoDay(reset.dataset.resetDay);
});
$("autotrade-bets").addEventListener("click", (event) => {
  const open = event.target.closest("[data-open-alert]");
  if (!open) return;
  const [tf, start] = open.dataset.openAlert.split(":");
  openAutoAlert(tf, Number(start));
});
async function testAutoKeys() {
  const button = $("auto-keys");
  const result = $("autotrade-key-result");
  if (!button || !result) return;
  button.disabled = true;
  result.className = "muted";
  result.textContent = tr("checking keys, not placing a bet…");
  try {
    const data = await autoJSON("/api/autotrade/keys/test", {
      method: "POST",
      signal: typeof AbortSignal !== "undefined" && AbortSignal.timeout
        ? AbortSignal.timeout(30000) : undefined,
    });
    result.textContent = data.message || (data.ok ? tr("keys work") : tr("keys failed"));
    result.className = data.ok ? "up" : "down";
    refreshAutotrade();
  } catch (e) {
    const aborted = e && (e.name === "TimeoutError" || e.name === "AbortError");
    result.textContent = aborted
      ? tr("the check did not answer in 30 seconds, no bet was sent")
      : (e.message || String(e));
    result.className = "down";
  } finally {
    button.disabled = false;
  }
}

$("auto-master").onclick = toggleAutoMaster;
$("balance-window-close").onclick = hideBalanceWindow;
$("auto-keys").onclick = testAutoKeys;

renderAssetTabs();
renderTfTabs();
const spotLabel = $("spot-label");
if (spotLabel) spotLabel.textContent = ASSETS[currentAsset].name;
connectAlerts();
pollAlerts();
refreshWatchAll();
refreshAutotrade();
refreshSelection();
refreshLive().then(refreshSlow);
setInterval(refreshLive, 3000);
setInterval(pollAlerts, 2000);
setInterval(refreshAutotrade, 2000);
setInterval(updateCountdown, 250);
setInterval(refreshSlow, 60000);
setInterval(() => Promise.allSettled([refreshRibbon(), refreshAccuracy(), refreshAlertHistory()]), 10000);
setInterval(() => {
  if (selectedSlug && liveState && liveState.current && selectedSlug === liveState.current.slug) selectWindow(selectedSlug);
}, 3000);
