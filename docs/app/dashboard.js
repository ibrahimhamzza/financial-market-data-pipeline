/* Live dashboard front end. No framework, no CDN: the charts are hand-drawn SVG so the
   page works offline during a demo. All data text goes through textContent. */
(function () {
  "use strict";

  const state = { symbol: null, days: 180, token: null, overview: null, series: null, lastRun: null };
  const STATIC_SNAPSHOT = window.STATIC_SNAPSHOT === true;
  const $ = (id) => document.getElementById(id);
  const SVG = "http://www.w3.org/2000/svg";
  const css = (name) => getComputedStyle(document.querySelector(".viz-root")).getPropertyValue(name).trim();

  // ------------------------------------------------------------------ formatting
  const nf2 = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const nf0 = new Intl.NumberFormat("en-US");
  const money = (v) => (v == null ? "–" : "$" + nf2.format(v));
  const pct = (v, digits = 2) => (v == null ? "–" : (v > 0 ? "+" : "") + (v * 100).toFixed(digits) + "%");
  const compact = (v) => {
    if (v == null) return "–";
    const a = Math.abs(v);
    if (a >= 1e9) return (v / 1e9).toFixed(1) + "B";
    if (a >= 1e6) return (v / 1e6).toFixed(1) + "M";
    if (a >= 1e3) return (v / 1e3).toFixed(1) + "K";
    return nf0.format(Math.round(v));
  };
  const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const parseDay = (iso) => { const [y, m, d] = iso.slice(0, 10).split("-").map(Number); return { y, m, d }; };
  const shortDay = (iso) => { const p = parseDay(iso); return MONTHS[p.m - 1] + " " + p.d; };
  const longDay = (iso) => { const p = parseDay(iso); return MONTHS[p.m - 1] + " " + p.d + ", " + p.y; };
  const clock = (iso) => (iso ? iso.replace("T", " ").slice(0, 19) : "–");
  const signClass = (v) => (v == null ? "muted" : v > 0 ? "pos" : v < 0 ? "neg" : "muted");

  function el(tag, attrs, text) {
    const node = document.createElement(tag);
    if (attrs) for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (text != null) node.textContent = text;
    return node;
  }
  function svg(tag, attrs, text) {
    const node = document.createElementNS(SVG, tag);
    if (attrs) for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (text != null) node.textContent = text;
    return node;
  }
  function setText(id, text) { $(id).textContent = text; }
  function flash(id) { const n = $(id).closest(".tile") || $(id); n.classList.remove("flash"); void n.offsetWidth; n.classList.add("flash"); }

  // ------------------------------------------------------------------ data access
  async function getJSON(url) {
    let res;
    try {
      res = await fetch(url, { cache: "no-store" });
    } catch (networkError) {
      const err = new Error("server unreachable"); err.network = true; throw err;
    }
    const body = await res.json().catch(() => ({}));
    if (!res.ok) {
      const err = new Error(body.error || ("HTTP " + res.status));
      err.status = res.status; err.detail = body.detail; err.reason = body.reason; err.hint = body.hint;
      throw err;
    }
    return body;
  }

  function showBanner(message) { const b = $("banner"); b.textContent = message; b.hidden = !message; }

  function setLive(kind, label, meta) {
    $("live").dataset.state = kind;
    setText("live-label", label);
    setText("live-meta", meta || "");
  }

  let toastTimer = null;
  function toast(message) {
    const t = $("toast");
    t.textContent = message; t.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { t.hidden = true; }, 6000);
  }

  async function refreshOverview(reason) {
    try {
      const data = await getJSON("/api/overview");
      const previous = state.overview;
      state.overview = data;
      state.token = data.version.token;
      showBanner("");
      renderOverview(data, previous, reason);
      if (!state.symbol && data.latest.length) state.symbol = data.latest[0].symbol;
      renderSymbols(data.latest);
      await refreshSeries();
      const now = new Date();
      if (STATIC_SNAPSHOT) setLive("snapshot", "Snapshot", "generated 4 Dec 2026");
      else setLive("live", "Live", "updated " + now.toLocaleTimeString());
    } catch (err) {
      handleError(err);
    }
  }

  async function refreshSeries() {
    if (!state.symbol) { drawCharts([]); return; }
    const card = document.querySelector(".card.wide");
    card.classList.add("loading"); // hold the previous render while refetching
    try {
      const data = await getJSON("/api/series?symbol=" + encodeURIComponent(state.symbol) + "&days=" + state.days);
      state.series = data.rows;
      drawCharts(data.rows);
      renderSeriesTable(data.rows);
    } catch (err) {
      if (err.status === 404) { state.series = []; drawCharts([]); renderSeriesTable([]); }
      else handleError(err);
    } finally {
      card.classList.remove("loading");
    }
  }

  function handleError(err) {
    if (err.network) {
      setLive("down", "Server unreachable", "retrying…");
      showBanner(STATIC_SNAPSHOT
        ? "The snapshot data files could not be loaded. Reload the page or check docs/app/data/."
        : "The dashboard server is not responding. Is `python -m live.server` still running?");
    } else if (err.status === 503 && err.reason === "schema") {
      setLive("down", "Schema out of date", "retrying…");
      showBanner("PostgreSQL answered, but its schema is older than the code (" + err.detail + "). " + (err.hint || "Run python -m database.init_db.") + " The page refreshes by itself afterwards.");
    } else if (err.status === 503) {
      setLive("down", "Database unreachable", "retrying…");
      showBanner("PostgreSQL is not reachable (" + (err.detail || err.message) + "). The page recovers by itself when it is back.");
    } else {
      console.error(err);
      showBanner("Could not load data: " + err.message);
    }
  }

  // ------------------------------------------------------------------ live updates (SSE)
  function connectEvents() {
    if (STATIC_SNAPSHOT || !("EventSource" in window)) { setInterval(pollVersion, 5000); return; }
    const source = new EventSource("/api/events");
    source.addEventListener("update", (ev) => {
      const version = JSON.parse(ev.data);
      if (version.token !== state.token) refreshOverview("update");
    });
    source.addEventListener("status", (ev) => {
      const s = JSON.parse(ev.data);
      if (s.database === "down") handleError(Object.assign(new Error(s.error || "database unavailable"), { status: 503, detail: s.detail, reason: s.reason, hint: s.hint }));
      else refreshOverview("recovered");
    });
    source.onopen = () => { if ($("live").dataset.state !== "live" && state.overview) setLive("live", "Live", "reconnected"); };
    source.onerror = () => { setLive("connecting", "Reconnecting…", ""); };
  }
  async function pollVersion() {
    try { const v = await getJSON("/api/version"); if (v.token !== state.token) refreshOverview("update"); }
    catch (err) { handleError(err); }
  }

  // ------------------------------------------------------------------ overview panels
  function renderOverview(data, previous, reason) {
    const v = data.version;
    const fresh = data.freshness;
    setText("t-symbols", String(fresh.length));
    setText("t-symbols-foot", fresh.map((f) => f.symbol).join(" · "));
    setText("t-rows", v.transformed_rows == null ? "–" : nf0.format(v.transformed_rows));
    setText("t-session", v.last_trade_date ? longDay(v.last_trade_date) : "–");
    const maxBehind = fresh.reduce((m, f) => Math.max(m, f.days_behind || 0), 0);
    setText("t-session-foot", fresh.length ? maxBehind + " calendar day(s) behind today" : "no data yet");

    const run = data.runs[0];
    if (run) {
      setText("t-run", "#" + run.id + " " + run.status);
      const dur = run.duration_seconds != null ? run.duration_seconds.toFixed(1) + "s" : "in progress";
      setText("t-run-foot", dur + " · " + nf0.format(run.rows_inserted || 0) + " new rows · " + clock(run.start_time));
    } else {
      setText("t-run", "none yet"); setText("t-run-foot", "run python pipeline.py");
    }

    const q = data.quality;
    setText("t-quality", q.status === "passed" ? "Passed" : q.status === "failed" ? "Failed" : "Unavailable");
    setText("t-quality-foot", q.status === "passed" ? "duplicates 0 · orphans 0 · invalid prices 0" : (q.detail || ""));
    $("t-quality").className = "tile-value " + (q.status === "passed" ? "pos" : q.status === "failed" ? "neg" : "muted");

    renderMovers(data.movers);
    renderRuns(data.runs);
    renderFreshness(fresh);
    renderSpikes(data.volume_spikes);
    renderQuality(q);

    if (previous && reason === "update") {
      ["t-rows", "t-session", "t-run", "t-quality"].forEach(flash);
      const prevRun = previous.runs[0];
      if (run && (!prevRun || prevRun.id !== run.id || prevRun.status !== run.status)) {
        if (run.status === "running") toast("Pipeline run #" + run.id + " started…");
        else if (run.status === "success") toast("Run #" + run.id + " finished: " + nf0.format(run.rows_inserted || 0) + " new bars loaded in " + (run.duration_seconds || 0).toFixed(1) + "s");
        else toast("Run #" + run.id + " failed: " + (run.error_message || "see logs/pipeline.log"));
      } else if (previous.version.transformed_rows !== v.transformed_rows) {
        toast("New data: " + nf0.format(v.transformed_rows - previous.version.transformed_rows) + " bars loaded");
      }
    }
  }

  function table(id, head, rows) {
    const t = $(id);
    t.replaceChildren();
    if (head) {
      const tr = el("tr");
      head.forEach(([label, cls]) => tr.append(el("th", cls ? { class: cls } : null, label)));
      const thead = el("thead"); thead.append(tr); t.append(thead);
    }
    const body = el("tbody");
    rows.forEach((cells) => {
      const tr = el("tr");
      cells.forEach((c) => {
        if (c instanceof Node) { const td = el("td"); td.append(c); tr.append(td); }
        else tr.append(el("td", c.cls ? { class: c.cls } : null, c.text));
      });
      body.append(tr);
    });
    if (!rows.length) { const tr = el("tr"); tr.append(el("td", { class: "muted", colspan: String((head || [1]).length) }, "No rows yet")); body.append(tr); }
    t.append(body);
  }

  function chip(cls, label) { return el("span", { class: "chip " + cls }, label); }

  function renderMovers(rows) {
    setText("movers-note", rows.length ? "v_top_gainers · " + longDay(rows[0].trade_date) : "v_top_gainers");
    table("movers", [["#", "num"], ["Symbol"], ["Close", "num"], ["Return", "num"]], rows.map((r) => [
      { text: String(r.gainer_rank), cls: "num muted" },
      { text: r.symbol },
      { text: money(r.close_price), cls: "num" },
      { text: pct(r.daily_return), cls: "num " + signClass(r.daily_return) },
    ]));
  }

  function renderRuns(rows) {
    table("runs", [["Run"], ["Status"], ["Rows", "num"], ["Time", "num"]], rows.slice(0, 8).map((r) => {
      const status = chip(r.status, r.status);
      if (r.error_message) status.title = r.error_message;
      return [
        { text: "#" + r.id + " · " + clock(r.start_time).slice(5, 16) },
        status,
        { text: nf0.format(r.rows_inserted || 0), cls: "num" },
        { text: r.duration_seconds != null ? r.duration_seconds.toFixed(1) + "s" : "…", cls: "num" },
      ];
    }));
  }

  function renderFreshness(rows) {
    table("freshness", [["Symbol"], ["Last bar"], ["Bars", "num"], ["Behind", "num"]], rows.map((r) => [
      { text: r.symbol },
      { text: r.last_date ? shortDay(r.last_date) : "–" },
      { text: nf0.format(r.bars_loaded), cls: "num" },
      chip(r.days_behind > 3 ? "late" : "ok", r.days_behind + "d"),
    ]));
  }

  function renderSpikes(rows) {
    table("spikes", [["Symbol"], ["Session"], ["× avg", "num"]], rows.map((r) => [
      { text: r.symbol },
      { text: shortDay(r.trade_date) },
      { text: r.volume_ratio.toFixed(2) + "×", cls: "num" },
    ]));
  }

  const QUALITY_LABELS = {
    raw_duplicates: "Duplicate raw keys",
    transformed_duplicates: "Duplicate metric keys",
    raw_close_nulls: "Null close prices",
    invalid_raw_prices: "Invalid OHLC / volume",
    orphan_transformed: "Metrics without raw row",
    transformed_close_mismatch: "Close mismatch raw ↔ metrics",
  };
  function renderQuality(q) {
    if (!q.checks) {
      table("quality", null, [[chip(q.status, q.status), { text: q.detail || "", cls: "err" }]]);
      return;
    }
    const rows = Object.entries(QUALITY_LABELS).map(([key, label]) => [
      { text: label },
      { text: nf0.format(q.checks[key] || 0), cls: "num" },
      chip(q.checks[key] ? "failed" : "passed", q.checks[key] ? "fail" : "pass"),
    ]);
    rows.push([{ text: "Raw rows / metric rows" }, { text: nf0.format(q.checks.raw_rows) + " / " + nf0.format(q.checks.transformed_rows), cls: "num" }, chip(q.checks.transformed_rows <= q.checks.raw_rows ? "passed" : "failed", q.checks.transformed_rows <= q.checks.raw_rows ? "pass" : "fail")]);
    table("quality", null, rows);
  }

  // ------------------------------------------------------------------ filters
  function renderSymbols(latest) {
    const box = $("symbols");
    box.replaceChildren();
    latest.forEach((r) => {
      const b = el("button", { role: "tab", "aria-selected": String(r.symbol === state.symbol) });
      b.append(el("span", null, r.symbol), el("span", { class: "chg " + signClass(r.daily_return) }, pct(r.daily_return, 1)));
      if (r.symbol === state.symbol) b.querySelector(".chg").className = "chg";
      b.addEventListener("click", () => { state.symbol = r.symbol; renderSymbols(latest); refreshSeries(); });
      box.append(b);
    });
  }
  document.querySelectorAll("#ranges button").forEach((b) => {
    b.addEventListener("click", () => {
      document.querySelectorAll("#ranges button").forEach((x) => x.setAttribute("aria-pressed", "false"));
      b.setAttribute("aria-pressed", "true");
      state.days = Number(b.dataset.days);
      refreshSeries();
    });
  });

  // ------------------------------------------------------------------ charts (SVG)
  const PRICE_SERIES = [
    { key: "close_price", label: "Close", color: "--series-1", width: 2 },
    { key: "ma_7", label: "MA 7", color: "--series-2", width: 1.5 },
    { key: "ma_20", label: "MA 20", color: "--series-3", width: 1.5 },
    { key: "ma_50", label: "MA 50", color: "--series-4", width: 1.5 },
  ];
  const M = { left: 56, right: 64, top: 10, bottom: 22 };

  function niceTicks(min, max, count) {
    if (min === max) { min -= 1; max += 1; }
    const span = max - min;
    const step0 = Math.pow(10, Math.floor(Math.log10(span / count)));
    const err = (span / count) / step0;
    const step = step0 * (err >= 7.5 ? 10 : err >= 3.5 ? 5 : err >= 1.5 ? 2 : 1);
    const lo = Math.floor(min / step) * step, hi = Math.ceil(max / step) * step;
    const ticks = [];
    for (let v = lo; v <= hi + step / 2; v += step) ticks.push(Number(v.toFixed(10)));
    return ticks;
  }

  function frame(container, rows, yTicks, yFmt, showX) {
    container.replaceChildren();
    const W = container.clientWidth || 600, H = container.clientHeight || 200;
    const root = svg("svg", { viewBox: `0 0 ${W} ${H}`, role: "img" });
    container.append(root);
    const iw = W - M.left - M.right, ih = H - M.top - (showX ? M.bottom : 6);
    const n = rows.length;
    const x = (i) => M.left + (n <= 1 ? iw / 2 : (i * iw) / (n - 1));
    const y0 = yTicks[0], y1 = yTicks[yTicks.length - 1];
    const y = (v) => M.top + ih - ((v - y0) / (y1 - y0 || 1)) * ih;
    yTicks.forEach((t, idx) => {
      root.append(svg("line", { class: idx === 0 ? "axis-line" : "grid-line", x1: M.left, x2: M.left + iw, y1: y(t), y2: y(t) }));
      root.append(svg("text", { class: "tick", x: M.left - 8, y: y(t) + 4, "text-anchor": "end" }, yFmt(t)));
    });
    if (showX && n) {
      const count = Math.min(6, n);
      const seen = new Set();
      for (let k = 0; k < count; k++) {
        const i = Math.round((k * (n - 1)) / Math.max(1, count - 1));
        if (seen.has(i)) continue; seen.add(i);
        const anchor = k === 0 ? "start" : k === count - 1 ? "end" : "middle";
        root.append(svg("text", { class: "tick", x: x(i), y: H - 6, "text-anchor": anchor }, shortDay(rows[i].trade_date)));
      }
    }
    return { root, x, y, W, H, iw, ih, n };
  }

  function emptyChart(container, message) {
    container.replaceChildren();
    const W = container.clientWidth || 600, H = container.clientHeight || 200;
    const root = svg("svg", { viewBox: `0 0 ${W} ${H}` });
    root.append(svg("text", { class: "empty", x: W / 2, y: H / 2, "text-anchor": "middle" }, message));
    container.append(root);
  }

  let charts = [];
  function drawCharts(rows) {
    hideHover();
    charts = [];
    const legend = $("price-legend");
    legend.replaceChildren();
    PRICE_SERIES.forEach((s) => {
      const item = el("span"); const key = el("i"); key.style.background = css(s.color);
      item.append(key, document.createTextNode(s.label)); legend.append(item);
    });
    if (!rows.length) {
      ["price-chart", "volume-chart", "return-chart"].forEach((id) => emptyChart($(id), "No data loaded yet — run the pipeline"));
      return;
    }
    $("price-title").textContent = state.symbol + " · close & moving averages";

    // Price + moving averages (one y-scale: all are prices)
    const vals = [];
    rows.forEach((r) => PRICE_SERIES.forEach((s) => { if (r[s.key] != null) vals.push(r[s.key]); }));
    const pTicks = niceTicks(Math.min(...vals), Math.max(...vals), 5);
    const p = frame($("price-chart"), rows, pTicks, (v) => "$" + nf0.format(v), true);
    const ends = [];
    PRICE_SERIES.forEach((s) => {
      let d = "", pen = false, last = null;
      rows.forEach((r, i) => {
        const v = r[s.key];
        if (v == null) { pen = false; return; }
        d += (pen ? "L" : "M") + p.x(i).toFixed(1) + "," + p.y(v).toFixed(1);
        pen = true; last = { i, v };
      });
      if (!d) return;
      p.root.append(svg("path", { d, fill: "none", stroke: css(s.color), "stroke-width": s.width, "stroke-linejoin": "round", "stroke-linecap": "round" }));
      if (last) ends.push({ label: s.label, y: p.y(last.v), color: css(s.color) });
    });
    // direct end labels, nudged apart so they never collide
    ends.sort((a, b) => a.y - b.y);
    for (let k = 1; k < ends.length; k++) if (ends[k].y - ends[k - 1].y < 13) ends[k].y = ends[k - 1].y + 13;
    ends.forEach((e) => {
      p.root.append(svg("line", { x1: M.left + p.iw + 3, x2: M.left + p.iw + 9, y1: e.y, y2: e.y, stroke: e.color, "stroke-width": 2 }));
      p.root.append(svg("text", { class: "end-label", x: M.left + p.iw + 12, y: e.y + 4 }, e.label));
    });
    charts.push({ f: p, dots: PRICE_SERIES.map((s) => ({ key: s.key, color: css(s.color) })) });

    // Volume (its own chart: never a second y-axis)
    const vMax = Math.max(...rows.map((r) => r.volume || 0));
    const vTicks = niceTicks(0, vMax, 2);
    const vf = frame($("volume-chart"), rows, vTicks, compact, false);
    const bw = Math.max(1, vf.iw / rows.length - (vf.iw / rows.length > 4 ? 2 : 0.5));
    rows.forEach((r, i) => {
      if (r.volume == null) return;
      const top = vf.y(r.volume), base = vf.y(0);
      vf.root.append(svg("rect", { x: vf.x(i) - bw / 2, y: top, width: bw, height: Math.max(0.5, base - top), fill: css("--volume"), rx: Math.min(2, bw / 2) }));
    });
    charts.push({ f: vf, dots: [] });

    // Daily return (diverging around zero: up vs down)
    const rets = rows.map((r) => r.daily_return).filter((v) => v != null);
    const rAbs = Math.max(0.01, ...rets.map(Math.abs));
    const rTicks = niceTicks(-rAbs, rAbs, 4);
    const rf = frame($("return-chart"), rows, rTicks, (v) => (v * 100).toFixed(0) + "%", true);
    rows.forEach((r, i) => {
      if (r.daily_return == null) return;
      const a = rf.y(Math.max(0, r.daily_return)), b = rf.y(Math.min(0, r.daily_return));
      rf.root.append(svg("rect", { x: rf.x(i) - bw / 2, y: a, width: bw, height: Math.max(0.5, b - a), fill: css(r.daily_return >= 0 ? "--up" : "--down") }));
    });
    rf.root.append(svg("line", { class: "axis-line", x1: M.left, x2: M.left + rf.iw, y1: rf.y(0), y2: rf.y(0) }));
    charts.push({ f: rf, dots: [] });

    charts.forEach((c) => attachHover(c, rows));
  }

  // One crosshair across the three stacked charts, one tooltip listing every value.
  function attachHover(chart, rows) {
    const f = chart.f;
    const hit = svg("rect", { x: M.left, y: 0, width: f.iw, height: f.H, fill: "transparent", tabindex: "0" });
    f.root.append(hit);
    const indexAt = (clientX) => {
      const box = f.root.getBoundingClientRect();
      const px = ((clientX - box.left) / box.width) * f.W;
      return Math.max(0, Math.min(f.n - 1, Math.round(((px - M.left) / f.iw) * (f.n - 1))));
    };
    hit.addEventListener("pointermove", (ev) => showAt(indexAt(ev.clientX), ev.clientX, ev.clientY, rows));
    hit.addEventListener("pointerleave", hideHover);
    hit.addEventListener("focus", () => { const box = f.root.getBoundingClientRect(); showAt(f.n - 1, box.right - 80, box.top + 20, rows); });
    hit.addEventListener("blur", hideHover);
  }

  function hideHover() {
    $("tooltip").hidden = true;
    charts.forEach((c) => c.f.root.querySelectorAll(".hover").forEach((n) => n.remove()));
  }

  function showAt(i, cx, cy, rows) {
    hideHover();
    const r = rows[i];
    charts.forEach((c) => {
      const f = c.f;
      f.root.insertBefore(svg("line", { class: "crosshair hover", x1: f.x(i), x2: f.x(i), y1: M.top, y2: M.top + f.ih }), f.root.lastChild);
      c.dots.forEach((d) => {
        if (r[d.key] == null) return;
        f.root.insertBefore(svg("circle", { class: "hover-dot hover", cx: f.x(i), cy: f.y(r[d.key]), r: 4, fill: d.color }), f.root.lastChild);
      });
    });
    const tip = $("tooltip");
    tip.replaceChildren(el("div", { class: "tt-date" }, longDay(r.trade_date)));
    const line = (label, value, color, cls) => {
      const row = el("div", { class: "tt-row" });
      const key = el("span", { class: "tt-key" });
      if (color) { const k = el("i"); k.style.background = color; key.append(k); }
      key.append(document.createTextNode(label));
      row.append(el("b", cls ? { class: cls } : null, value), key);
      tip.append(row);
    };
    PRICE_SERIES.forEach((s) => line(s.label, money(r[s.key]), css(s.color)));
    line("Volume", compact(r.volume));
    line("Daily return", pct(r.daily_return), null, signClass(r.daily_return));
    line("Volatility 20d", r.volatility_20d == null ? "–" : (r.volatility_20d * 100).toFixed(2) + "%");
    line("Max drawdown", r.max_drawdown == null ? "–" : (r.max_drawdown * 100).toFixed(2) + "%", null, signClass(r.max_drawdown));
    tip.hidden = false;
    const w = tip.offsetWidth, h = tip.offsetHeight;
    tip.style.left = Math.min(window.innerWidth - w - 8, cx + 14) + "px";
    tip.style.top = Math.max(8, Math.min(window.innerHeight - h - 8, cy - h / 2)) + "px";
  }

  function renderSeriesTable(rows) {
    const cols = [["trade_date", "Date"], ["close_price", "Close"], ["ma_7", "MA 7"], ["ma_20", "MA 20"], ["ma_50", "MA 50"], ["volume", "Volume"], ["daily_return", "Return"], ["volatility_20d", "Vol 20d"], ["max_drawdown", "Max DD"]];
    const t = $("series-table");
    t.replaceChildren();
    const head = el("tr"); cols.forEach(([, label]) => head.append(el("th", null, label)));
    const thead = el("thead"); thead.append(head); t.append(thead);
    const body = el("tbody");
    rows.slice().reverse().forEach((r) => {
      const tr = el("tr");
      cols.forEach(([k]) => {
        let v = r[k];
        if (k === "trade_date") v = v.slice(0, 10);
        else if (k === "volume") v = v == null ? "–" : nf0.format(v);
        else if (k === "daily_return" || k === "volatility_20d" || k === "max_drawdown") v = v == null ? "–" : (v * 100).toFixed(2) + "%";
        else v = v == null ? "–" : nf2.format(v);
        tr.append(el("td", null, v));
      });
      body.append(tr);
    });
    t.append(body);
  }

  let resizeTimer = null;
  window.addEventListener("resize", () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(() => drawCharts(state.series || []), 150); });

  // ------------------------------------------------------------------ start
  refreshOverview("initial").then(connectEvents);
})();
