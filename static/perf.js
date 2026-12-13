(function (global) {
  function cls(v) {
    if (v == null || !Number.isFinite(Number(v))) return "";
    const n = Number(v);
    return n > 0 ? "up" : n < 0 ? "down" : "";
  }

  function fmtPct(v, digits = 1, capped = false) {
    if (v == null || !Number.isFinite(Number(v))) return "—";
    const n = Number(v);
    const sign = n > 0 ? "+" : "";
    const pref = capped ? ">" : "";
    const text = n.toLocaleString("ru-RU", { minimumFractionDigits: digits, maximumFractionDigits: digits });
    return `<span class="${cls(n)}">${pref}${sign}${text}%</span>`;
  }

  function fmtUsd(v) {
    if (v == null || !Number.isFinite(Number(v))) return "—";
    const n = Number(v);
    const sign = n > 0 ? "+" : n < 0 ? "-" : "";
    const text = Math.abs(n).toLocaleString("ru-RU", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    return `<span class="${cls(n)}">${sign}${text} $</span>`;
  }

  function fmtUsdPct(usd, pct, pctDigits = 1) {
    if (usd == null || !Number.isFinite(Number(usd))) return "—";
    return `${fmtUsd(usd)} <span class="muted small">(${fmtPct(pct, pctDigits)})</span>`;
  }

  function fmtDays(days) {
    if (days == null || !Number.isFinite(Number(days))) return "0 дн.";
    const d = Number(days);
    if (d < 1) return `${(d * 24).toFixed(1)} ч`;
    return `${d.toFixed(1)} дн.`;
  }

  function renderPerfBlock(elId, perf) {
    const el = document.getElementById(elId);
    if (!el) return;
    if (!perf) {
      el.innerHTML = "";
      return;
    }
    const period = fmtDays(perf.days);
    const note = perf.preliminary ? `предв., ${period}` : `за ${period}`;
    const items = [
      [`ROI (${note})`, fmtPct(perf.roiPct, 2)],
      ["APR (годовых)", perf.ready ? fmtPct(perf.aprPct, 1) : "—"],
      ["APY (сложн. %)", perf.ready ? fmtPct(perf.apyPct, 1, Boolean(perf.apyCapped)) : "—"],
      ["Потенциал / день", perf.ready ? fmtUsdPct(perf.dayUsd, perf.dayPct, 2) : "—"],
      ["Потенциал / неделя", perf.ready ? fmtUsdPct(perf.weekUsd, perf.weekPct, 1) : "—"],
      ["Потенциал / месяц", perf.ready ? fmtUsdPct(perf.monthUsd, perf.monthPct, 1) : "—"],
      ["Потенциал / год", perf.ready ? fmtUsdPct(perf.yearUsd, perf.yearPct, 1) : "—"],
    ];
    el.innerHTML = items
      .map(([k, v]) => `<article><span class="muted small">${k}</span><strong>${v}</strong></article>`)
      .join("");
  }

  function leaderPerfCols() {
    return [
      {
        label: "ROI",
        num: true,
        cell: (r) => {
          const p = r.perf;
          if (!p) return "—";
          return `<strong>${fmtPct(p.roiPct, 1)}</strong><div class="muted small">${fmtDays(p.days)}</div>`;
        },
      },
      {
        label: "APR / APY",
        num: true,
        cell: (r) => {
          const p = r.perf;
          if (!p || !p.ready) return "—";
          return `${fmtPct(p.aprPct, 0)}<div class="muted small">${fmtPct(p.apyPct, 0, Boolean(p.apyCapped))}</div>`;
        },
      },
      {
        label: "День / Нед",
        num: true,
        cell: (r) => {
          const p = r.perf;
          if (!p || !p.ready) return "—";
          return `${fmtUsd(p.dayUsd)}<div class="muted small">${fmtUsd(p.weekUsd)}</div>`;
        },
      },
      {
        label: "Мес / Год",
        num: true,
        cell: (r) => {
          const p = r.perf;
          if (!p || !p.ready) return "—";
          return `${fmtUsd(p.monthUsd)}<div class="muted small">${fmtUsd(p.yearUsd)}</div>`;
        },
      },
    ];
  }

  global.PerfUI = {
    renderPerfBlock,
    leaderPerfCols,
    fmtPct,
    fmtUsd,
  };
})(window);
