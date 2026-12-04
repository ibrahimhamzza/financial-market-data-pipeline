/* Static snapshot mode: map the live dashboard's API calls onto exported JSON.
   Loaded before dashboard.js. GitHub Pages cannot run Flask or SSE. */
(function () {
  "use strict";
  window.STATIC_SNAPSHOT = true;

  const nativeFetch = window.fetch.bind(window);
  const jsonResponse = (payload, status) => new Response(JSON.stringify(payload), {
    status: status || 200,
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
  const cache = new Map();

  async function loadJSON(relativePath) {
    if (!cache.has(relativePath)) {
      cache.set(relativePath, nativeFetch(relativePath, { cache: "no-store" }).then(async (res) => {
        const body = await res.json().catch(() => ({}));
        if (!res.ok) throw Object.assign(new Error(body.error || ("HTTP " + res.status)), { status: res.status });
        return body;
      }));
    }
    return cache.get(relativePath);
  }

  // Same semantics as live.queries.symbol_series: last N calendar days of the
  // symbol's own data, anchored on that symbol's latest trade date.
  function lastDays(rows, days) {
    if (!rows.length) return rows;
    const latest = new Date(rows[rows.length - 1].trade_date.slice(0, 10) + "T00:00:00Z");
    const cutoff = new Date(latest.getTime() - days * 86400000).toISOString().slice(0, 10);
    return rows.filter((row) => row.trade_date.slice(0, 10) >= cutoff);
  }

  window.fetch = async function (input, init) {
    const url = new URL(typeof input === "string" ? input : input.url, document.baseURI);
    if (!url.pathname.startsWith("/api/")) return nativeFetch(input, init);

    if (url.pathname === "/api/overview") {
      return jsonResponse(await loadJSON("data/overview.json"));
    }
    if (url.pathname === "/api/version") {
      return jsonResponse(await loadJSON("data/version.json"));
    }
    if (url.pathname === "/api/series") {
      const symbol = (url.searchParams.get("symbol") || "").toUpperCase().trim();
      if (!/^[A-Z0-9][A-Z0-9.\-]{0,9}$/.test(symbol)) {
        return jsonResponse({ error: "symbol must be 1-10 characters: letters, digits, '.' or '-'" }, 400);
      }
      const parsed = parseInt(url.searchParams.get("days") || "180", 10);
      const days = Math.max(1, Math.min(3650, Number.isFinite(parsed) ? parsed : 180));
      let payload;
      try {
        payload = await loadJSON("data/series/" + encodeURIComponent(symbol) + ".json");
      } catch (err) {
        return jsonResponse({ error: "No data loaded for " + symbol }, 404);
      }
      return jsonResponse({ symbol: symbol, days: days, rows: lastDays(payload.rows || [], days) });
    }
    return jsonResponse({ error: "not found" }, 404);
  };

  // dashboard.js then falls back to its no-op version poll instead of opening SSE.
  try { delete window.EventSource; } catch (err) { /* already absent */ }
})();
