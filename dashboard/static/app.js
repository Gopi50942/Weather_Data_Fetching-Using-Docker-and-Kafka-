(() => {
  "use strict";

  const appState = {
    tab: "overview",
    overviewCity: "",
    chartLimit: 30,
    overview: null,
    trackedCities: [],
    cityPresets: ["Salem", "Chennai", "Coimbatore", "Madurai", "Bengaluru", "Hyderabad", "Mumbai", "Dubai", "London", "Tokyo", "Singapore", "New York"],
    ws: null,
    wsTimer: null,
    pollTimer: null,
    kafkaPaused: false,
    kafkaMessages: [],
    kafkaExpandedOffsets: new Set(),
    kafkaSearch: "",
    ledger: {
      city: "",
      search: "",
      sortBy: "id",
      sortDir: "desc",
      offset: 0,
      limit: 25,
      total: 0,
    },
    chartPoints: [],
    chartHoverIndex: null,
  };

  // ── Utilities ──────────────────────────────────────────────────────────

  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  function escapeHtml(val) {
    return String(val ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatNumber(n) {
    if (n === null || n === undefined || Number.isNaN(Number(n))) return "—";
    return Number(n).toLocaleString();
  }

  function formatTime(iso, withDate = false) {
    if (!iso) return "—";
    const d = new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`);
    if (Number.isNaN(d.getTime())) return String(iso);
    if (withDate) {
      return d.toLocaleString(undefined, {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      });
    }
    return d.toLocaleTimeString(undefined, {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  }

  function formatRelative(iso) {
    if (!iso) return "—";
    const d = new Date(iso.endsWith("Z") || iso.includes("+") ? iso : `${iso}Z`);
    if (Number.isNaN(d.getTime())) return "—";
    const sec = Math.max(0, Math.round((Date.now() - d.getTime()) / 1000));
    if (sec < 5) return "just now";
    if (sec < 60) return `${sec}s ago`;
    const min = Math.floor(sec / 60);
    if (min < 60) return `${min}m ago`;
    const hr = Math.floor(min / 60);
    return `${hr}h ago`;
  }

  function highlightJson(obj) {
    const raw = escapeHtml(JSON.stringify(obj, null, 2));
    return raw.replace(
      /("(\\u[a-zA-Z0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?|\b(true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+\-]?\d+)?)/g,
      (match) => {
        if (/^"/.test(match)) {
          if (/:$/.test(match)) return `<span class="j-key">${match}</span>`;
          return `<span class="j-str">${match}</span>`;
        }
        if (/true|false|null/.test(match)) return `<span class="j-bool">${match}</span>`;
        return `<span class="j-num">${match}</span>`;
      }
    );
  }

  function toast(message, type = "ok") {
    const region = $("#toast-region");
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = message;
    region.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 220ms ease";
      setTimeout(() => el.remove(), 240);
    }, 3600);
  }

  function getCssVar(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  // ── Theme ──────────────────────────────────────────────────────────────

  function initTheme() {
    const saved = localStorage.getItem("ws-theme");
    const theme = saved === "dark" || saved === "light" ? saved : "light";
    document.documentElement.setAttribute("data-theme", theme);
    $("#theme-toggle").addEventListener("click", () => {
      const next = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark";
      document.documentElement.setAttribute("data-theme", next);
      localStorage.setItem("ws-theme", next);
      drawChart();
    });
  }

  // ── Tabs ───────────────────────────────────────────────────────────────

  function switchTab(tabName) {
    appState.tab = tabName;
    $$(".tab-btn").forEach((btn) => {
      const active = btn.dataset.tab === tabName;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", String(active));
    });
    $$(".tab-panel").forEach((panel) => {
      panel.classList.toggle("active", panel.id === `tab-${tabName}`);
    });
    if (tabName === "overview") {
      requestAnimationFrame(drawChart);
    } else if (tabName === "kafka") {
      loadKafkaMessages();
    } else if (tabName === "ledger") {
      loadLedger();
    }
  }

  function initTabs() {
    $$(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => switchTab(btn.dataset.tab));
    });
    $$("[data-jump-tab]").forEach((btn) => {
      btn.addEventListener("click", () => switchTab(btn.dataset.jumpTab));
    });
  }

  // ── Overview Rendering ─────────────────────────────────────────────────

  function syncCitySelects(cities) {
    const opts = ['<option value="">All cities</option>']
      .concat(cities.map((c) => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`))
      .join("");

    const overviewSel = $("#overview-city-filter");
    const ledgerSel = $("#ledger-city-filter");

    if (overviewSel.dataset.sig !== cities.join("|")) {
      overviewSel.dataset.sig = cities.join("|");
      const current = appState.overviewCity;
      overviewSel.innerHTML = opts;
      if (cities.includes(current)) overviewSel.value = current;
    }

    if (ledgerSel.dataset.sig !== cities.join("|")) {
      ledgerSel.dataset.sig = cities.join("|");
      const current = appState.ledger.city;
      ledgerSel.innerHTML = opts;
      if (cities.includes(current)) ledgerSel.value = current;
    }

    renderCityStrip(cities, appState.trackedCities);
  }

  function renderCityStrip(cities, tracked) {
    const strip = $("#overview-city-strip");
    if (!strip) return;
    const trackedMap = new Map((tracked || []).map((t) => [t.name.toLowerCase(), t]));
    const activeCount = (tracked || []).filter((t) => t.active).length || cities.length || 0;
    const badge = $("#cities-count-badge");
    if (badge) badge.textContent = String(activeCount);

    const pills = [
      `<button type="button" class="city-pill ${appState.overviewCity === "" ? "active" : ""}" data-city="">All cities</button>`,
      ...cities.map((c) => {
        const t = trackedMap.get(c.toLowerCase());
        const dotHtml = t ? `<span class="pill-dot ${t.active ? "" : "paused"}"></span>` : "";
        const active = appState.overviewCity.toLowerCase() === c.toLowerCase();
        return `<button type="button" class="city-pill ${active ? "active" : ""}" data-city="${escapeHtml(c)}">${dotHtml}${escapeHtml(c)}</button>`;
      }),
      `<button type="button" class="city-pill add-pill" id="strip-add-city-btn">+ Add city</button>`,
    ];
    strip.innerHTML = pills.join("");

    strip.querySelectorAll(".city-pill[data-city]").forEach((btn) => {
      btn.addEventListener("click", () => {
        appState.overviewCity = btn.dataset.city;
        $("#overview-city-filter").value = appState.overviewCity;
        fetchOverviewFallback();
        connectWebSocket();
      });
    });

    const addBtn = $("#strip-add-city-btn");
    if (addBtn) {
      addBtn.addEventListener("click", openCitiesModal);
    }
  }

  function renderOverview(data) {
    appState.overview = data;
    const { kafka, postgres, metrics, latest, series, recent, conditions, cities, config } = data;

    // External Kafka UI link
    if (config && config.kafka_ui_url) {
      $("#kafka-ui-link").href = config.kafka_ui_url;
    }

    // Alert banner if a dependency is disconnected
    const issues = [];
    if (!kafka.connected) issues.push(`Kafka broker unreachable${kafka.error ? ` (${kafka.error})` : ""}`);
    if (!postgres.connected) issues.push(`PostgreSQL unreachable${postgres.error ? ` (${postgres.error})` : ""}`);
    const alertEl = $("#service-alert");
    if (issues.length > 0) {
      alertEl.classList.remove("hidden");
      $("#service-alert-text").textContent = issues.join(" · ");
    } else {
      alertEl.classList.add("hidden");
    }

    appState.trackedCities = data.tracked_cities || [];
    syncCitySelects(cities || []);

    $("#last-updated-text").textContent = `Updated ${formatTime(data.generated_at)}`;

    // KPI 1: Latest Reading
    if (latest) {
      $("#kpi-temp").textContent = latest.temperature !== null ? latest.temperature.toFixed(1) : "—";
      $("#kpi-temp-meta").textContent = `${latest.city} · ${latest.condition}`;
      $("#kpi-humidity").textContent = latest.humidity !== null ? `${latest.humidity}%` : "—";
      $("#kpi-wind").textContent = latest.wind_kph !== null ? `${latest.wind_kph} km/h` : "—";
      $("#kpi-feels").textContent = latest.feelslike_c !== null ? `${latest.feelslike_c}°C` : "—";
      const srcBadge = $("#kpi-source-badge");
      srcBadge.textContent = latest.source === "simulated" ? "Simulated" : "Live";
      srcBadge.className = `badge ${latest.source === "simulated" ? "simulated" : "live"}`;
    } else {
      $("#kpi-temp").textContent = "—";
      $("#kpi-temp-meta").textContent = "Waiting for telemetry…";
      $("#kpi-humidity").textContent = "—";
      $("#kpi-wind").textContent = "—";
      $("#kpi-feels").textContent = "—";
      $("#kpi-source-badge").textContent = "—";
      $("#kpi-source-badge").className = "badge";
    }

    // KPI 2: Kafka
    $("#kpi-kafka-offset").textContent = formatNumber(kafka.total_offsets);
    $("#kpi-topic-name").textContent = kafka.topic;
    $("#kpi-partitions").textContent = formatNumber(kafka.partitions);
    $("#kpi-lag").textContent = kafka.lag !== null && kafka.lag !== undefined ? formatNumber(kafka.lag) : "—";
    const kChip = $("#kpi-kafka-chip");
    kChip.textContent = kafka.connected ? "Connected" : "Offline";
    kChip.className = `status-chip ${kafka.connected ? "ok" : "err"}`;

    // KPI 3: Postgres
    $("#kpi-pg-total").textContent = formatNumber(postgres.total_records);
    $("#kpi-rate").textContent = formatNumber(postgres.throughput_per_min);
    $("#kpi-city-count").textContent = formatNumber((cities || []).length);
    const pgChip = $("#kpi-pg-chip");
    pgChip.textContent = postgres.connected ? "Connected" : "Offline";
    pgChip.className = `status-chip ${postgres.connected ? "ok" : "err"}`;

    // KPI 4: Mean & range
    $("#kpi-sample-count").textContent = `n=${formatNumber(metrics.filtered_count)}`;
    $("#kpi-avg-temp").textContent = metrics.avg_temp !== null ? metrics.avg_temp.toFixed(1) : "—";
    $("#kpi-min-temp").textContent = metrics.min_temp !== null ? `Min ${metrics.min_temp.toFixed(1)}°` : "Min —";
    $("#kpi-max-temp").textContent = metrics.max_temp !== null ? `Max ${metrics.max_temp.toFixed(1)}°` : "Max —";

    const fill = $("#kpi-range-fill");
    const marker = $("#kpi-range-marker");
    if (metrics.min_temp !== null && metrics.max_temp !== null && metrics.avg_temp !== null) {
      const span = Math.max(0.1, metrics.max_temp - metrics.min_temp);
      const pct = Math.max(6, Math.min(94, ((metrics.avg_temp - metrics.min_temp) / span) * 100));
      fill.style.left = "4%";
      fill.style.right = "4%";
      marker.style.left = `${pct}%`;
      marker.style.opacity = "1";
    } else {
      marker.style.opacity = "0";
    }

    // Topology
    const topoEl = $(".topology");
    topoEl.classList.toggle("flowing", Boolean(kafka.connected && postgres.connected));
    $("#topology-interval").textContent = `Interval: ${config.fetch_interval_seconds}s`;
    $("#topo-source-detail").textContent = latest ? `Active: ${latest.city}` : `Default: ${config.default_city}`;
    $("#topo-producer-detail").textContent = kafka.last_message_at ? `last ${formatRelative(kafka.last_message_at)}` : "weather-producer.py";
    $("#topo-kafka-detail").textContent = `offset ${formatNumber(kafka.total_offsets)} · ${kafka.partitions}p`;
    $("#topo-consumer-detail").textContent = kafka.lag !== null && kafka.lag !== undefined ? `${kafka.consumer_group} · lag ${kafka.lag}` : kafka.consumer_group;
    $("#topo-pg-detail").textContent = `${formatNumber(postgres.total_records)} rows`;
    $("#node-kafka").classList.toggle("offline", !kafka.connected);
    $("#node-postgres").classList.toggle("offline", !postgres.connected);

    // Spec card
    $("#spec-broker").textContent = kafka.bootstrap_servers;
    $("#spec-topic").textContent = kafka.topic;
    $("#spec-group").textContent = kafka.consumer_group;
    $("#spec-db").textContent = `${postgres.host} / ${postgres.database}`;
    $("#spec-last-insert").textContent = postgres.latest_insert_at ? formatRelative(postgres.latest_insert_at) : "—";
    $("#spec-api-key").innerHTML = config.weather_api_configured
      ? '<span class="status-chip ok">Configured</span>'
      : '<span class="status-chip err">Missing</span>';

    // Conditions breakdown
    renderConditions(conditions || [], metrics.filtered_count || 0);

    // Recent table
    renderRecentTable(recent || []);

    // Chart
    appState.chartPoints = series || [];
    drawChart();

    // Update Kafka summary strip even before opening tab
    $("#kview-topic").textContent = kafka.topic;
    $("#kview-partitions").textContent = formatNumber(kafka.partitions);
    $("#kview-offset").textContent = formatNumber(kafka.total_offsets);
    $("#kview-committed").textContent = kafka.consumer_offset !== null && kafka.consumer_offset !== undefined ? formatNumber(kafka.consumer_offset) : "—";
    $("#kview-lag").textContent = kafka.lag !== null && kafka.lag !== undefined ? formatNumber(kafka.lag) : "—";
    $("#kview-buffered").textContent = formatNumber(kafka.buffered_messages);

    if (appState.tab === "kafka" && !appState.kafkaPaused) {
      loadKafkaMessages();
    }
  }

  function renderConditions(conditions, total) {
    const el = $("#conditions-list");
    if (!conditions.length || !total) {
      el.innerHTML = '<div class="empty-inline">Waiting for records…</div>';
      return;
    }
    el.innerHTML = conditions
      .map((item, idx) => {
        const pct = Math.max(2, Math.round((item.count / total) * 100));
        return `
          <div class="bd-row">
            <div class="bd-meta">
              <span class="bd-name">${escapeHtml(item.condition)}</span>
              <span class="bd-val">${item.count} · ${pct}%</span>
            </div>
            <div class="bd-track">
              <div class="bd-bar tone-${idx}" style="width: ${pct}%"></div>
            </div>
          </div>
        `;
      })
      .join("");
  }

  function renderRecentTable(rows) {
    const tbody = $("#recent-table-body");
    if (!rows.length) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty-cell">No records ingested yet. Use “Publish Event” to test the pipeline.</td></tr>';
      return;
    }
    tbody.innerHTML = rows
      .map(
        (r) => `
          <tr>
            <td class="mono cell-muted">#${r.id}</td>
            <td class="city-cell">${escapeHtml(r.city)}</td>
            <td class="num temp-cell">${r.temperature !== null ? `${r.temperature.toFixed(1)}°C` : "—"}</td>
            <td>${escapeHtml(r.condition)}</td>
            <td class="num mono cell-muted">${r.humidity !== null ? `${r.humidity}%` : "—"}</td>
            <td class="num mono cell-muted">${r.wind_kph !== null ? `${r.wind_kph} km/h` : "—"}</td>
            <td><span class="badge ${r.source === "simulated" ? "simulated" : "live"}">${r.source === "simulated" ? "Simulated" : "Live"}</span></td>
            <td class="mono cell-muted">${formatTime(r.timestamp, true)}</td>
          </tr>
        `
      )
      .join("");
  }

  // ── Native Retina Canvas Temperature Chart ─────────────────────────────

  function drawChart() {
    const canvas = $("#temp-chart");
    const stage = $("#chart-stage");
    const emptyEl = $("#chart-empty");
    if (!canvas || !stage) return;

    const points = appState.chartPoints;
    if (!points || points.length === 0) {
      emptyEl.classList.remove("hidden");
      const ctxClear = canvas.getContext("2d");
      if (ctxClear) ctxClear.clearRect(0, 0, canvas.width, canvas.height);
      return;
    }
    emptyEl.classList.add("hidden");

    const rect = stage.getBoundingClientRect();
    const width = Math.max(260, rect.width - 40);
    const height = Math.max(180, rect.height - 22);
    const dpr = window.devicePixelRatio || 1;
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
    canvas.style.width = `${width}px`;
    canvas.style.height = `${height}px`;

    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const pad = { top: 18, right: 16, bottom: 30, left: 46 };
    const plotW = width - pad.left - pad.right;
    const plotH = height - pad.top - pad.bottom;

    const temps = points.map((p) => Number(p.temperature)).filter((v) => !Number.isNaN(v));
    if (!temps.length) return;

    let minV = Math.min(...temps);
    let maxV = Math.max(...temps);
    const rawSpan = maxV - minV;
    const margin = rawSpan < 1 ? 1.2 : rawSpan * 0.22;
    minV = Math.floor((minV - margin) * 2) / 2;
    maxV = Math.ceil((maxV + margin) * 2) / 2;
    const span = Math.max(1, maxV - minV);

    const gridColor = getCssVar("--chart-grid");
    const inkMuted = getCssVar("--ink-muted");
    const lineColor = getCssVar("--accent-line");
    const areaTop = getCssVar("--chart-area-top");
    const areaBottom = getCssVar("--chart-area-bottom");
    const pointRing = getCssVar("--chart-point-ring");
    const monoFont = getCssVar("--font-mono");

    // Horizontal gridlines & Y ticks
    const ticks = 4;
    ctx.font = `500 11px ${monoFont}`;
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    for (let i = 0; i <= ticks; i++) {
      const val = minV + (span * i) / ticks;
      const y = pad.top + plotH - (plotH * i) / ticks;
      ctx.strokeStyle = gridColor;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();

      ctx.fillStyle = inkMuted;
      ctx.fillText(`${val.toFixed(1)}°`, pad.left - 10, y);
    }

    // Coordinates
    const coords = points.map((p, idx) => {
      const x = points.length === 1 ? pad.left + plotW / 2 : pad.left + (plotW * idx) / (points.length - 1);
      const y = pad.top + plotH - ((Number(p.temperature) - minV) / span) * plotH;
      return { x, y, data: p };
    });
    canvas._coords = coords;
    canvas._pad = pad;

    // Area fill
    const grad = ctx.createLinearGradient(0, pad.top, 0, pad.top + plotH);
    grad.addColorStop(0, areaTop);
    grad.addColorStop(1, areaBottom);

    const traceLine = () => {
      ctx.moveTo(coords[0].x, coords[0].y);
      for (let i = 0; i < coords.length - 1; i++) {
        const p0 = coords[i];
        const p1 = coords[i + 1];
        const cx = (p0.x + p1.x) / 2;
        ctx.bezierCurveTo(cx, p0.y, cx, p1.y, p1.x, p1.y);
      }
    };

    if (coords.length > 1) {
      ctx.beginPath();
      traceLine();
      ctx.lineTo(coords[coords.length - 1].x, pad.top + plotH);
      ctx.lineTo(coords[0].x, pad.top + plotH);
      ctx.closePath();
      ctx.fillStyle = grad;
      ctx.fill();

      // Main line
      ctx.beginPath();
      traceLine();
      ctx.strokeStyle = lineColor;
      ctx.lineWidth = 2;
      ctx.lineJoin = "round";
      ctx.lineCap = "round";
      ctx.stroke();
    }

    // Subtle point markers when few points, always show latest dot
    if (coords.length <= 24) {
      coords.forEach((pt, idx) => {
        const isLast = idx === coords.length - 1;
        ctx.beginPath();
        ctx.arc(pt.x, pt.y, isLast ? 4 : 2.5, 0, Math.PI * 2);
        ctx.fillStyle = isLast ? lineColor : pointRing;
        ctx.fill();
        ctx.lineWidth = 1.6;
        ctx.strokeStyle = isLast ? pointRing : lineColor;
        ctx.stroke();
      });
    } else {
      const last = coords[coords.length - 1];
      ctx.beginPath();
      ctx.arc(last.x, last.y, 4, 0, Math.PI * 2);
      ctx.fillStyle = lineColor;
      ctx.fill();
      ctx.lineWidth = 2;
      ctx.strokeStyle = pointRing;
      ctx.stroke();
    }

    // X axis labels
    ctx.fillStyle = inkMuted;
    ctx.textBaseline = "top";
    const xCount = Math.min(5, coords.length);
    for (let i = 0; i < xCount; i++) {
      const idx = xCount === 1 ? 0 : Math.round(((coords.length - 1) * i) / (xCount - 1));
      const pt = coords[idx];
      ctx.textAlign = i === 0 ? "left" : i === xCount - 1 ? "right" : "center";
      ctx.fillText(formatTime(pt.data.timestamp), pt.x, pad.top + plotH + 10);
    }

    // Hover crosshair
    if (appState.chartHoverIndex !== null && coords[appState.chartHoverIndex]) {
      const h = coords[appState.chartHoverIndex];
      ctx.save();
      ctx.setLineDash([3, 3]);
      ctx.strokeStyle = getCssVar("--border-strong");
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(h.x, pad.top);
      ctx.lineTo(h.x, pad.top + plotH);
      ctx.stroke();
      ctx.restore();

      ctx.beginPath();
      ctx.arc(h.x, h.y, 5, 0, Math.PI * 2);
      ctx.fillStyle = lineColor;
      ctx.fill();
      ctx.lineWidth = 2;
      ctx.strokeStyle = pointRing;
      ctx.stroke();
    }
  }

  function initChartInteractions() {
    const canvas = $("#temp-chart");
    const tooltip = $("#chart-tooltip");
    const stage = $("#chart-stage");

    canvas.addEventListener("mousemove", (e) => {
      const coords = canvas._coords;
      if (!coords || !coords.length) return;
      const rect = canvas.getBoundingClientRect();
      const mx = e.clientX - rect.left;

      let best = 0;
      let bestDist = Infinity;
      coords.forEach((pt, idx) => {
        const d = Math.abs(pt.x - mx);
        if (d < bestDist) {
          bestDist = d;
          best = idx;
        }
      });

      if (appState.chartHoverIndex !== best) {
        appState.chartHoverIndex = best;
        drawChart();
      }

      const pt = coords[best];
      const d = pt.data;
      tooltip.innerHTML = `
        <div class="tt-head">
          <span class="tt-city">${escapeHtml(d.city)}</span>
          <span class="tt-temp">${d.temperature !== null ? `${Number(d.temperature).toFixed(1)}°C` : "—"}</span>
        </div>
        <div class="tt-cond">${escapeHtml(d.condition)}${d.humidity !== null ? ` · ${d.humidity}% RH` : ""}</div>
        <div class="tt-time">${formatTime(d.timestamp, true)}</div>
      `;
      tooltip.classList.remove("hidden");

      const stageRect = stage.getBoundingClientRect();
      const tw = tooltip.offsetWidth || 170;
      const left = Math.min(stageRect.width - tw - 12, Math.max(12, pt.x + 26));
      const top = Math.max(8, pt.y - 68);
      tooltip.style.left = `${left}px`;
      tooltip.style.top = `${top}px`;
    });

    canvas.addEventListener("mouseleave", () => {
      appState.chartHoverIndex = null;
      tooltip.classList.add("hidden");
      drawChart();
    });

    window.addEventListener("resize", () => {
      if (appState.tab === "overview") drawChart();
    });
  }

  // ── Kafka Stream Tab ───────────────────────────────────────────────────

  async function loadKafkaMessages() {
    try {
      const qs = new URLSearchParams({ limit: "60" });
      if (appState.kafkaSearch.trim()) qs.set("search", appState.kafkaSearch.trim());
      const res = await fetch(`/api/kafka/messages?${qs}`);
      if (!res.ok) return;
      const data = await res.json();
      appState.kafkaMessages = data.messages || [];
      const k = data.kafka || {};
      $("#kview-topic").textContent = k.topic || "weather";
      $("#kview-partitions").textContent = formatNumber(k.partitions);
      $("#kview-offset").textContent = formatNumber(k.total_offsets);
      $("#kview-committed").textContent = k.consumer_offset !== null && k.consumer_offset !== undefined ? formatNumber(k.consumer_offset) : "—";
      $("#kview-lag").textContent = k.lag !== null && k.lag !== undefined ? formatNumber(k.lag) : "—";
      $("#kview-buffered").textContent = formatNumber(k.buffered_messages);
      renderKafkaFeed();
    } catch (_) {
      // Transient fetch failure ignored during reconnect
    }
  }

  function renderKafkaFeed() {
    const feed = $("#kafka-feed");
    const msgs = appState.kafkaMessages;
    if (!msgs.length) {
      feed.innerHTML = '<div class="empty-cell">No buffered Kafka messages match the current filter.</div>';
      return;
    }

    feed.innerHTML = msgs
      .map((m) => {
        const key = `${m.partition}:${m.offset}`;
        const expanded = appState.kafkaExpandedOffsets.has(key);
        return `
          <div class="kafka-row ${expanded ? "expanded" : ""}" data-msg-key="${escapeHtml(key)}">
            <button type="button" class="kafka-row-summary" aria-expanded="${expanded}">
              <span class="mono cell-muted">#${m.offset}</span>
              <span class="mono cell-muted hide-md">p${m.partition}</span>
              <span class="city-cell">${escapeHtml(m.city)}</span>
              <span class="temp-cell">${m.temperature !== null && m.temperature !== undefined ? `${Number(m.temperature).toFixed(1)}°C` : "—"}</span>
              <span class="hide-md">${escapeHtml(m.condition)}</span>
              <span><span class="badge ${m.mode === "simulated" ? "simulated" : "live"}">${m.mode === "simulated" ? "Simulated" : "Live"}</span></span>
              <span class="mono cell-muted hide-md">${m.size_bytes} B</span>
              <span class="mono cell-muted">${formatTime(m.broker_timestamp)}</span>
            </button>
            <div class="kafka-payload-wrap">
              <div class="payload-bar">
                <span class="mono micro-muted">Partition ${m.partition} · Offset ${m.offset} · Source: ${escapeHtml(m.source)}</span>
                <button type="button" class="btn btn-secondary btn-sm copy-json-btn" data-copy-key="${escapeHtml(key)}">Copy JSON</button>
              </div>
              <pre class="json-pre">${highlightJson(m.payload)}</pre>
            </div>
          </div>
        `;
      })
      .join("");

    feed.querySelectorAll(".kafka-row-summary").forEach((btn) => {
      btn.addEventListener("click", () => {
        const row = btn.closest(".kafka-row");
        const key = row.dataset.msgKey;
        const isOpen = row.classList.toggle("expanded");
        btn.setAttribute("aria-expanded", String(isOpen));
        if (isOpen) appState.kafkaExpandedOffsets.add(key);
        else appState.kafkaExpandedOffsets.delete(key);
      });
    });

    feed.querySelectorAll(".copy-json-btn").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        const key = btn.dataset.copyKey;
        const found = msgs.find((m) => `${m.partition}:${m.offset}` === key);
        if (!found) return;
        navigator.clipboard?.writeText(JSON.stringify(found.payload, null, 2));
        toast(`Copied offset #${found.offset} payload to clipboard.`);
      });
    });
  }

  // ── Database Ledger Tab ────────────────────────────────────────────────

  async function loadLedger() {
    const l = appState.ledger;
    const qs = new URLSearchParams({
      limit: String(l.limit),
      offset: String(l.offset),
      sort_by: l.sortBy,
      sort_dir: l.sortDir,
    });
    if (l.city) qs.set("city", l.city);
    if (l.search.trim()) qs.set("search", l.search.trim());

    try {
      const res = await fetch(`/api/records?${qs}`);
      if (!res.ok) return;
      const data = await res.json();
      l.total = data.total || 0;

      // City summary cards
      const summaryEl = $("#city-summary-grid");
      const summaries = data.city_summary || [];
      if (summaries.length) {
        summaryEl.innerHTML = summaries
          .map(
            (s) => `
              <div class="city-card ${l.city.toLowerCase() === s.city.toLowerCase() ? "active" : ""}" data-city-pick="${escapeHtml(s.city)}">
                <div class="city-card-top">
                  <span class="city-card-name">${escapeHtml(s.city)}</span>
                  <span class="city-card-count">${formatNumber(s.count)} rows</span>
                </div>
                <div class="city-card-stats">
                  <span>Avg ${s.avg_temp !== null ? s.avg_temp.toFixed(1) : "—"}°</span>
                  <span>${s.min_temp !== null ? s.min_temp.toFixed(1) : "—"}°–${s.max_temp !== null ? s.max_temp.toFixed(1) : "—"}°</span>
                </div>
              </div>
            `
          )
          .join("");
        summaryEl.querySelectorAll(".city-card").forEach((card) => {
          card.addEventListener("click", () => {
            const picked = card.dataset.cityPick;
            l.city = l.city.toLowerCase() === picked.toLowerCase() ? "" : picked;
            l.offset = 0;
            $("#ledger-city-filter").value = l.city;
            loadLedger();
          });
        });
      } else {
        summaryEl.innerHTML = "";
      }

      // Table body
      const tbody = $("#ledger-table-body");
      const rows = data.rows || [];
      if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="8" class="empty-cell">${data.connected ? "No records match your filters." : `PostgreSQL unavailable: ${escapeHtml(data.error || "offline")}`}</td></tr>`;
      } else {
        tbody.innerHTML = rows
          .map(
            (r) => `
              <tr>
                <td class="mono cell-muted">#${r.id}</td>
                <td class="city-cell">${escapeHtml(r.city)}</td>
                <td class="num temp-cell">${r.temperature !== null ? `${r.temperature.toFixed(1)}°C` : "—"}</td>
                <td>${escapeHtml(r.condition)}</td>
                <td class="num mono cell-muted">${r.humidity !== null ? `${r.humidity}%` : "—"}</td>
                <td class="num mono cell-muted">${r.wind_kph !== null ? `${r.wind_kph} km/h` : "—"}</td>
                <td><span class="badge ${r.source === "simulated" ? "simulated" : "live"}">${r.source === "simulated" ? "Simulated" : "Live"}</span></td>
                <td class="mono cell-muted">${formatTime(r.timestamp, true)}</td>
              </tr>
            `
          )
          .join("");
      }

      $("#ledger-count-label").textContent = `${formatNumber(l.total)} rows`;
      const start = l.total === 0 ? 0 : l.offset + 1;
      const end = Math.min(l.total, l.offset + rows.length);
      $("#ledger-page-info").textContent = `Showing ${formatNumber(start)}–${formatNumber(end)} of ${formatNumber(l.total)}`;
      $("#ledger-prev").disabled = l.offset <= 0;
      $("#ledger-next").disabled = l.offset + l.limit >= l.total;
    } catch (_) {
      $("#ledger-table-body").innerHTML = '<tr><td colspan="8" class="empty-cell">Failed to query PostgreSQL ledger.</td></tr>';
    }
  }

  // ── Manage Tracked Cities ──────────────────────────────────────────────

  function openCitiesModal() {
    $("#city-modal-feedback").classList.add("hidden");
    $("#cities-modal").classList.remove("hidden");
    loadTrackedCities();
  }

  function closeCitiesModal() {
    $("#cities-modal").classList.add("hidden");
  }

  async function loadTrackedCities() {
    try {
      const res = await fetch("/api/cities");
      if (!res.ok) return;
      const data = await res.json();
      appState.trackedCities = data.cities || [];
      renderTrackedCitiesList();
      renderCityPresets();
      renderModalCityChips();
      const activeCount = appState.trackedCities.filter((c) => c.active).length;
      $("#cities-count-badge").textContent = String(activeCount);
      $("#tracked-summary-label").textContent = `${activeCount} of ${appState.trackedCities.length} active`;
    } catch (_) {
      $("#tracked-cities-list").innerHTML = '<div class="empty-inline">Failed to load tracked cities.</div>';
    }
  }

  function renderCityPresets() {
    const container = $("#city-preset-chips");
    if (!container) return;
    const existing = new Set(appState.trackedCities.map((c) => c.name.toLowerCase()));
    const quickList = ["Chennai", "Coimbatore", "Madurai", "Bengaluru", "Hyderabad", "Mumbai", "Dubai", "London", "Tokyo", "Singapore", "New York"];
    container.innerHTML = quickList
      .map((name) => {
        const added = existing.has(name.toLowerCase());
        return `<button type="button" class="preset-chip ${added ? "added" : ""}" data-preset="${escapeHtml(name)}" ${added ? "disabled" : ""}>${added ? "✓ " : "+ "}${escapeHtml(name)}</button>`;
      })
      .join("");
    container.querySelectorAll(".preset-chip:not(.added)").forEach((btn) => {
      btn.addEventListener("click", () => addCitiesBatch([btn.dataset.preset], $("#new-city-mode").value));
    });
  }

  function renderTrackedCitiesList() {
    const list = $("#tracked-cities-list");
    if (!list) return;
    const items = appState.trackedCities;
    if (!items.length) {
      list.innerHTML = '<div class="empty-inline">No tracked cities yet. Add one above.</div>';
      return;
    }
    list.innerHTML = items
      .map(
        (c) => `
          <div class="tracked-item" data-city-id="${c.id}">
            <div class="tracked-item-main">
              <span class="tracked-name">${escapeHtml(c.name)}</span>
              <span class="tracked-meta">${c.active ? "Streaming" : "Paused"} · ${formatNumber(c.row_count || 0)} rows${c.latest_temp !== null && c.latest_temp !== undefined ? ` · ${c.latest_temp}°C` : ""}</span>
            </div>
            <div class="tracked-actions">
              <button type="button" class="btn btn-secondary btn-sm fetch-city-btn" data-fetch-city="${escapeHtml(c.name)}">Fetch</button>
              <label class="switch" title="Toggle auto-streaming for ${escapeHtml(c.name)}">
                <input type="checkbox" class="toggle-city-chk" data-city-id="${c.id}" ${c.active ? "checked" : ""} />
                <span class="slider"></span>
              </label>
              <button type="button" class="icon-btn-sm delete-city-btn" data-city-id="${c.id}" data-city-name="${escapeHtml(c.name)}" title="Remove ${escapeHtml(c.name)}">
                <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round">
                  <path d="M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14"></path>
                </svg>
              </button>
            </div>
          </div>
        `
      )
      .join("");

    list.querySelectorAll(".toggle-city-chk").forEach((chk) => {
      chk.addEventListener("change", async () => {
        const id = Number(chk.dataset.cityId);
        const res = await fetch(`/api/cities/${id}`, {
          method: "PATCH",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ active: chk.checked }),
        });
        if (res.ok) {
          await loadTrackedCities();
          fetchOverviewFallback();
          toast(chk.checked ? "City streaming resumed." : "City streaming paused.");
        } else {
          chk.checked = !chk.checked;
          toast("Could not update city status.", "err");
        }
      });
    });

    list.querySelectorAll(".fetch-city-btn").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const city = btn.dataset.fetchCity;
        const mode = $("#new-city-mode").value;
        btn.disabled = true;
        btn.textContent = "…";
        await publishEvent({ city, mode }, $("#city-modal-feedback"), btn);
        btn.textContent = "Fetch";
        btn.disabled = false;
        setTimeout(loadTrackedCities, 800);
      });
    });

    list.querySelectorAll(".delete-city-btn").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const id = Number(btn.dataset.cityId);
        const name = btn.dataset.cityName;
        const res = await fetch(`/api/cities/${id}`, { method: "DELETE" });
        if (res.ok) {
          toast(`Removed ${name} from active tracking (history kept).`);
          await loadTrackedCities();
          fetchOverviewFallback();
        } else {
          toast(`Failed to remove ${name}.`, "err");
        }
      });
    });
  }

  async function addCitiesBatch(names, mode) {
    const clean = names.map((s) => s.trim()).filter(Boolean);
    if (!clean.length) return;
    const fb = $("#city-modal-feedback");
    const submitBtn = $("#add-city-submit");
    submitBtn.disabled = true;
    submitBtn.textContent = "Adding…";
    fb.classList.add("hidden");

    const added = [];
    const failed = [];
    for (const name of clean) {
      try {
        const res = await fetch("/api/cities", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ name, publish_now: true, mode }),
        });
        const body = await res.json();
        if (!res.ok) throw new Error(body.detail || "Failed");
        added.push(body.city.name);
      } catch (err) {
        failed.push(`${name}: ${err.message}`);
      }
    }

    if (added.length && !failed.length) {
      fb.className = "pub-feedback ok";
      fb.textContent = `Added & published to Kafka: ${added.join(", ")}`;
      fb.classList.remove("hidden");
      toast(`Added ${added.join(", ")} — now streaming live.`);
      $("#new-city-input").value = "";
    } else if (added.length && failed.length) {
      fb.className = "pub-feedback err";
      fb.textContent = `Added: ${added.join(", ")} | Failed: ${failed.join("; ")}`;
      fb.classList.remove("hidden");
    } else {
      fb.className = "pub-feedback err";
      fb.textContent = failed.join("; ");
      fb.classList.remove("hidden");
      toast(failed[0] || "Could not add city", "err");
    }

    submitBtn.disabled = false;
    submitBtn.textContent = "Add";
    await loadTrackedCities();
    setTimeout(fetchOverviewFallback, 700);
  }

  function renderModalCityChips() {
    const wrap = $("#modal-city-chips");
    if (!wrap) return;
    const names = [];
    const seen = new Set();
    for (const c of (appState.trackedCities || []).map((t) => t.name).concat((appState.overview?.cities || []))) {
      const low = c.toLowerCase();
      if (!seen.has(low)) {
        seen.add(low);
        names.push(c);
      }
    }
    if (!names.length) names.push("Salem");

    const currentChecked = new Set(
      Array.from(wrap.querySelectorAll('input[type="checkbox"]:checked')).map((i) => i.value.toLowerCase())
    );
    wrap.innerHTML = names
      .map((name, idx) => {
        const checked = currentChecked.size ? currentChecked.has(name.toLowerCase()) : idx === 0;
        return `
          <label class="select-chip">
            <input type="checkbox" value="${escapeHtml(name)}" ${checked ? "checked" : ""} />
            <span>${escapeHtml(name)}</span>
          </label>
        `;
      })
      .join("");
  }

  function initCitiesModal() {
    $("#open-cities-modal").addEventListener("click", openCitiesModal);
    $("#close-cities-modal").addEventListener("click", closeCitiesModal);
    $("#cities-modal").addEventListener("click", (e) => {
      if (e.target === $("#cities-modal")) closeCitiesModal();
    });
    $("#add-city-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const raw = $("#new-city-input").value;
      const parts = raw.split(",").map((s) => s.trim()).filter(Boolean);
      await addCitiesBatch(parts, $("#new-city-mode").value);
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape" && !$("#cities-modal").classList.contains("hidden")) closeCitiesModal();
    });
  }

  // ── Publishing (Modal & Inline) ────────────────────────────────────────

  async function publishEvent(payload, feedbackEl, submitBtn) {
    submitBtn.disabled = true;
    const origText = submitBtn.textContent;
    submitBtn.textContent = "Publishing…";
    feedbackEl.classList.add("hidden");

    try {
      const res = await fetch("/api/publish", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const body = await res.json();
      if (!res.ok) {
        throw new Error(body.detail || "Failed to publish event");
      }
      feedbackEl.className = "pub-feedback ok";
      if (body.count && body.count > 1) {
        const summary = body.results.map((r) => `${r.city} #${r.offset}`).join(", ");
        feedbackEl.textContent = `Published ${body.count} cities to Kafka: ${summary}`;
        toast(`Published ${body.count} city events to Kafka.`, "ok");
      } else {
        feedbackEl.textContent = `Published ${body.city} (${body.temperature}°C, ${body.condition}) -> ${body.topic}[p${body.partition}] @ offset #${body.offset}`;
        toast(`Event published to offset #${body.offset} (${body.city}).`, "ok");
      }
      feedbackEl.classList.remove("hidden");
      setTimeout(() => {
        fetchOverviewFallback();
        if (appState.tab === "kafka") loadKafkaMessages();
        if (appState.tab === "ledger") loadLedger();
      }, 650);
      return true;
    } catch (err) {
      feedbackEl.className = "pub-feedback err";
      feedbackEl.textContent = err.message || "Error publishing event";
      feedbackEl.classList.remove("hidden");
      toast(err.message || "Publish failed", "err");
      return false;
    } finally {
      submitBtn.disabled = false;
      submitBtn.textContent = origText;
    }
  }

  function initPublishControls() {
    const modal = $("#publish-modal");
    const openModal = () => {
      $("#modal-pub-feedback").classList.add("hidden");
      renderModalCityChips();
      modal.classList.remove("hidden");
    };
    const closeModal = () => modal.classList.add("hidden");

    $("#open-publish-modal").addEventListener("click", openModal);
    $("#close-publish-modal").addEventListener("click", closeModal);
    $("#cancel-publish-modal").addEventListener("click", closeModal);
    modal.addEventListener("click", (e) => {
      if (e.target === modal) closeModal();
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape" && !modal.classList.contains("hidden")) closeModal();
    });

    $("#modal-select-all-cities").addEventListener("click", () => {
      const boxes = $$("#modal-city-chips input[type='checkbox']");
      const allChecked = boxes.every((b) => b.checked);
      boxes.forEach((b) => { b.checked = !allChecked; });
    });

    // Modal mode toggle
    $$('input[name="modal-mode"]').forEach((radio) => {
      radio.addEventListener("change", () => {
        const isSim = radio.value === "simulated" && radio.checked;
        $("#modal-sim-fields").classList.toggle("hidden", !isSim);
      });
    });

    // Modal submit (multi-city aware)
    $("#modal-publish-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const mode = $('input[name="modal-mode"]:checked').value;
      const customRaw = $("#modal-city").value.trim();
      const customCities = customRaw ? customRaw.split(",").map((s) => s.trim()).filter(Boolean) : [];
      const chipCities = $$("#modal-city-chips input[type='checkbox']:checked").map((b) => b.value);
      const targets = customCities.length ? customCities : chipCities;

      if (!targets.length) {
        toast("Select at least one city or type a custom city name.", "err");
        return;
      }

      const body = { city: targets[0], cities: targets, mode };
      if (mode === "simulated" && targets.length === 1) {
        const t = $("#modal-temp").value;
        const h = $("#modal-humidity").value;
        const w = $("#modal-wind").value;
        const c = $("#modal-condition").value.trim();
        if (t !== "") body.temperature = Number(t);
        if (h !== "") body.humidity = Number(h);
        if (w !== "") body.wind_kph = Number(w);
        if (c) body.condition = c;
      }
      await publishEvent(body, $("#modal-pub-feedback"), $("#modal-publish-submit"));
    });

    // Inline mode toggle
    $("#inline-pub-mode").addEventListener("change", (e) => {
      const isSim = e.target.value === "simulated";
      $$(".sim-only").forEach((el) => el.classList.toggle("hidden", !isSim));
    });

    // Inline submit (also supports comma-separated cities)
    $("#inline-publish-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const mode = $("#inline-pub-mode").value;
      const parts = $("#inline-pub-city").value.split(",").map((s) => s.trim()).filter(Boolean);
      if (!parts.length) return;
      const body = { city: parts[0], cities: parts, mode };
      if (mode === "simulated" && parts.length === 1) {
        const t = $("#inline-pub-temp").value;
        const c = $("#inline-pub-cond").value.trim();
        if (t !== "") body.temperature = Number(t);
        if (c) body.condition = c;
      }
      await publishEvent(body, $("#inline-pub-feedback"), $("#inline-pub-submit"));
    });
  }

  // ── Live Connection (WebSocket + HTTP Fallback) ────────────────────────

  function setConnStatus(mode, label) {
    const pill = $("#connection-pill");
    pill.className = `conn-pill ${mode}`;
    $("#connection-label").textContent = label;
  }

  async function fetchOverviewFallback() {
    try {
      const qs = new URLSearchParams({ limit: String(appState.chartLimit) });
      if (appState.overviewCity) qs.set("city", appState.overviewCity);
      const res = await fetch(`/api/overview?${qs}`);
      if (!res.ok) return;
      const data = await res.json();
      renderOverview(data);
    } catch (_) {
      setConnStatus("offline", "Offline");
    }
  }

  function connectWebSocket() {
    if (appState.ws) {
      try { appState.ws.close(); } catch (_) {}
      appState.ws = null;
    }
    clearTimeout(appState.wsTimer);

    const proto = location.protocol === "https:" ? "wss" : "ws";
    const qs = new URLSearchParams({ limit: String(appState.chartLimit) });
    if (appState.overviewCity) qs.set("city", appState.overviewCity);
    const url = `${proto}://${location.host}/ws/live?${qs}`;

    try {
      const ws = new WebSocket(url);
      appState.ws = ws;

      ws.addEventListener("open", () => {
        setConnStatus("live", "Live");
      });

      ws.addEventListener("message", (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg.type === "snapshot" && msg.data) {
            renderOverview(msg.data);
            setConnStatus("live", "Live");
          }
        } catch (_) {}
      });

      ws.addEventListener("close", () => {
        if (appState.ws !== ws) return;
        setConnStatus("offline", "Reconnecting");
        appState.wsTimer = setTimeout(connectWebSocket, 3000);
      });

      ws.addEventListener("error", () => {
        try { ws.close(); } catch (_) {}
      });
    } catch (_) {
      setConnStatus("offline", "Polling");
      if (!appState.pollTimer) {
        appState.pollTimer = setInterval(fetchOverviewFallback, 3000);
      }
    }
  }

  // ── Filter & Control Listeners ─────────────────────────────────────────

  function initControls() {
    $("#overview-city-filter").addEventListener("change", (e) => {
      appState.overviewCity = e.target.value;
      fetchOverviewFallback();
      connectWebSocket();
    });

    $$(".seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        $$(".seg-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        appState.chartLimit = Number(btn.dataset.limit);
        fetchOverviewFallback();
        connectWebSocket();
      });
    });

    $("#kafka-pause-btn").addEventListener("click", (e) => {
      appState.kafkaPaused = !appState.kafkaPaused;
      e.target.textContent = appState.kafkaPaused ? "Resume Stream" : "Pause Stream";
      if (!appState.kafkaPaused) loadKafkaMessages();
    });

    $("#kafka-refresh-btn").addEventListener("click", loadKafkaMessages);

    let kSearchTimer = null;
    $("#kafka-search").addEventListener("input", (e) => {
      clearTimeout(kSearchTimer);
      appState.kafkaSearch = e.target.value;
      kSearchTimer = setTimeout(loadKafkaMessages, 180);
    });

    let lSearchTimer = null;
    $("#ledger-search").addEventListener("input", (e) => {
      clearTimeout(lSearchTimer);
      appState.ledger.search = e.target.value;
      appState.ledger.offset = 0;
      lSearchTimer = setTimeout(loadLedger, 220);
    });

    $("#ledger-city-filter").addEventListener("change", (e) => {
      appState.ledger.city = e.target.value;
      appState.ledger.offset = 0;
      loadLedger();
    });

    $$(".data-table.sortable th[data-sort]").forEach((th) => {
      th.addEventListener("click", () => {
        const col = th.dataset.sort;
        if (appState.ledger.sortBy === col) {
          appState.ledger.sortDir = appState.ledger.sortDir === "desc" ? "asc" : "desc";
        } else {
          appState.ledger.sortBy = col;
          appState.ledger.sortDir = col === "city" || col === "condition" ? "asc" : "desc";
        }
        $$(".data-table.sortable th[data-sort]").forEach((h) => h.classList.remove("sorted", "asc", "desc"));
        th.classList.add("sorted", appState.ledger.sortDir);
        appState.ledger.offset = 0;
        loadLedger();
      });
    });

    $("#ledger-prev").addEventListener("click", () => {
      appState.ledger.offset = Math.max(0, appState.ledger.offset - appState.ledger.limit);
      loadLedger();
    });

    $("#ledger-next").addEventListener("click", () => {
      if (appState.ledger.offset + appState.ledger.limit < appState.ledger.total) {
        appState.ledger.offset += appState.ledger.limit;
        loadLedger();
      }
    });

    $("#export-csv-btn").addEventListener("click", () => {
      const qs = new URLSearchParams();
      if (appState.ledger.city) qs.set("city", appState.ledger.city);
      window.location.href = `/api/records/export?${qs}`;
    });
  }

  // ── Bootstrap ──────────────────────────────────────────────────────────

  document.addEventListener("DOMContentLoaded", () => {
    initTheme();
    initTabs();
    initControls();
    initChartInteractions();
    initCitiesModal();
    initPublishControls();
    fetchOverviewFallback();
    connectWebSocket();
  });
})();
