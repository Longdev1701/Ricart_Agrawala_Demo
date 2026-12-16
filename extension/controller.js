/**
 * Master Controller — Distributed Cinema 0.01ms Simultaneous Click Tester.
 */
(function initController() {
  "use strict";

  const PT = globalThis.PrecisionTimer;
  const $ = (id) => document.getElementById(id);
  const CLIENT_ID = `ctrl-${Math.random().toString(36).slice(2, 10)}`;
  const clockRes = PT.measureClockResolution();

  const DEFAULT_SEATS = [];
  for (const row of ["A", "B", "C", "D", "E"]) {
    for (let c = 1; c <= 8; c += 1) {
      DEFAULT_SEATS.push(`${row}${String(c).padStart(2, "0")}`);
    }
  }

  const state = {
    mode: "LAN",
    hubUrl: "ws://127.0.0.1:8090/ws/sync",
    ws: null,
    wsStatus: "OFFLINE",
    wsError: "",
    calibrating: false,
    pendingPong: null,
    clockSync: null,

    lanPeers: [],
    localTabs: [],
    uncheckedKeys: new Set(),

    runs: new Map(),
    runOrder: [],
    activeRunId: null,
    lastInitiatedFireId: null,
    countdownTimer: null,
    activityLogs: [],
  };

  let copyCsvResetTimer = null;

  const MONITOR_LOCALHOST_403_MSG =
    "Monitor Dashboard API chỉ cho phép truy cập từ localhost trên Laptop 5 (HTTP 403). Hãy mở Bảng điều khiển trên Laptop 5 với ws://127.0.0.1:8090/ws/sync, hoặc nhập mã ghế thủ công (vd: A05).";

  function fetchWithTimeout(url, options = {}, timeoutMs = 4000) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    return fetch(url, { ...options, signal: ctrl.signal }).finally(() => {
      clearTimeout(timer);
    });
  }

  function ctrlLog(level, message, extra) {
    const now = new Date();
    const ts = `${String(now.getHours()).padStart(2, "0")}:${String(now.getMinutes()).padStart(2, "0")}:${String(now.getSeconds()).padStart(2, "0")}.${String(now.getMilliseconds()).padStart(3, "0")}`;
    const tag = level === "err" ? "ERR" : level === "warn" ? "WARN" : level === "ok" ? "OK" : "INFO";
    if (extra !== undefined) {
      console.log(`[RA-SYNC][CTRL][${tag}] ${message}`, extra);
    } else {
      console.log(`[RA-SYNC][CTRL][${tag}] ${message}`);
    }
    state.activityLogs.unshift({ ts, level, tag, message });
    if (state.activityLogs.length > 80) state.activityLogs.pop();
    renderActivityLog();
  }

  function renderActivityLog() {
    const cnt = $("log-count");
    const box = $("activity-log");
    if (!box) return;
    if (cnt) cnt.textContent = String(state.activityLogs.length);
    if (state.activityLogs.length === 0) {
      box.innerHTML = `<div class="empty-cell">Chưa có sự kiện</div>`;
      return;
    }
    box.innerHTML = state.activityLogs
      .map(
        (item) => `<div class="log-line">
          <span class="log-ts">${escapeHtml(item.ts)}</span>
          <span class="log-tag ${escapeHtml(item.level)}">[${escapeHtml(item.tag)}]</span>
          <span>${escapeHtml(item.message)}</span>
        </div>`
      )
      .join("");
  }

  function escapeHtml(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;");
  }

  function normalizeHubWsUrl(raw) {
    let s = String(raw || "").trim();
    if (!s) return "";
    if (!/^(ws|wss|http|https):\/\//i.test(s)) {
      if (!/:\d+(\/|$)/.test(s)) s = `${s}:8090`;
      s = `ws://${s}`;
    } else if (/^http:\/\//i.test(s)) {
      s = s.replace(/^http:\/\//i, "ws://");
    } else if (/^https:\/\//i.test(s)) {
      s = s.replace(/^https:\/\//i, "wss://");
    }
    try {
      const u = new URL(s);
      if (!u.pathname || u.pathname === "/") u.pathname = "/ws/sync";
      return u.toString();
    } catch {
      return "";
    }
  }

  function httpBaseFromWs(wsUrl) {
    try {
      const u = new URL(wsUrl);
      const proto = u.protocol === "wss:" ? "https:" : "http:";
      return `${proto}//${u.host}`;
    } catch {
      return "";
    }
  }

  function parseSeatLabels(raw) {
    return String(raw || "")
      .split(/[\s,;+]+/)
      .map((x) => x.trim().toUpperCase())
      .filter((x) => /^[A-Z]\d{1,2}$/.test(x))
      .slice(0, 40);
  }

  function populateSeatDatalist(labels) {
    const dl = $("seat-datalist");
    if (!dl) return;
    const list = labels && labels.length ? labels : DEFAULT_SEATS;
    dl.innerHTML = list.map((l) => `<option value="${escapeHtml(l)}"></option>`).join("");
  }

  async function loadShowtimesFromHttpBase(httpBase) {
    if (!httpBase) return;
    try {
      const r = await fetchWithTimeout(`${httpBase}/api/showtimes`, {}, 4000);
      if (r.status === 403) {
        $("time-err").textContent = MONITOR_LOCALHOST_403_MSG;
        ctrlLog("warn", MONITOR_LOCALHOST_403_MSG);
        return;
      }
      if (!r.ok) return;
      const list = await r.json();
      if (!Array.isArray(list) || list.length === 0) return;
      const sel = $("in-showtime");
      const currentVal = sel.value;
      sel.innerHTML =
        `<option value="">Mặc định</option>` +
        list
          .map(
            (st) =>
              `<option value="${escapeHtml(st.id)}">#${escapeHtml(st.id)} - ${escapeHtml(st.movie_title || st.room_name || "")}</option>`
          )
          .join("");
      if (currentVal) sel.value = currentVal;
    } catch {
      /* ignore when hub is standalone relay without cinema API or timed out */
    }
  }

  function fmtClockHms(d, withMs = false) {
    const hh = String(d.getHours()).padStart(2, "0");
    const mm = String(d.getMinutes()).padStart(2, "0");
    const ss = String(d.getSeconds()).padStart(2, "0");
    if (!withMs) return `${hh}:${mm}:${ss}`;
    const ms = String(d.getMilliseconds()).padStart(3, "0");
    return `${hh}:${mm}:${ss}.${ms}`;
  }

  function setStartTimeNextMinute() {
    const now = Date.now();
    // Next round minute (if < 5s left in this minute, jump to the minute after)
    const nextMin = Math.ceil((now + 5000) / 60000) * 60000;
    $("in-start-time").value = fmtClockHms(new Date(nextMin), true);
    $("time-err").textContent = "";
  }

  function setStartTimePlusSec(sec) {
    const target = Math.ceil((Date.now() + sec * 1000) / 1000) * 1000;
    $("in-start-time").value = fmtClockHms(new Date(target), true);
    $("time-err").textContent = "";
  }

  function parseStartTimeToEpochMs(raw) {
    const s = String(raw || "").trim();
    if (!/^\d{1,2}:\d{2}(:\d{2}(\.\d{1,3})?)?$/.test(s)) return null;
    const parts = s.split(":");
    const secParts = (parts[2] || "0").split(".");
    const d = new Date();
    d.setHours(
      Number(parts[0]),
      Number(parts[1]),
      Number(secParts[0]),
      secParts[1] ? Number(secParts[1].padEnd(3, "0")) : 0
    );
    let ts = d.getTime();
    // Handle midnight rollover (e.g. currently 23:59, user enters 00:00)
    if (ts <= Date.now() - 12 * 3600 * 1000) {
      ts += 24 * 3600 * 1000;
    }
    return ts;
  }

  function syncScheduleUi() {
    const isStart = $("sel-schedule").value === "START_TIME";
    $("wrap-start-time").classList.toggle("hidden", !isStart);
    $("wrap-delay").classList.toggle("hidden", isStart);
    const btns = $("time-presets-btns");
    if (btns) btns.classList.toggle("hidden", !isStart);
  }

  function syncSeatInputState() {
    const isCurrent = $("sel-seat-mode").value === "CURRENT";
    $("in-seats").disabled = isCurrent;
  }

  function getFormConfig() {
    const seatLabels = parseSeatLabels($("in-seats").value);
    const seatMode = $("sel-seat-mode").value;
    const stRaw = $("in-showtime").value.trim();
    const showtimeId = stRaw ? Number(stRaw) : null;
    const triggerMethod = $("sel-method").value;
    const scheduleMode = $("sel-schedule").value;
    const startTimeStr = $("in-start-time").value.trim();
    const delayMs = Math.round(
      Math.max(300, Math.min(3600000, Number($("in-delay").value) || 2500))
    );
    const perNodeOffsetMs = {
      "1": Number($("off-1").value) || 0,
      "2": Number($("off-2").value) || 0,
      "3": Number($("off-3").value) || 0,
      "4": Number($("off-4").value) || 0,
    };
    return {
      seatLabels,
      seatMode,
      showtimeId: Number.isFinite(showtimeId) && showtimeId > 0 ? showtimeId : null,
      triggerMethod,
      scheduleMode,
      startTimeStr,
      delayMs,
      perNodeOffsetMs,
    };
  }

  function persistFormSettings() {
    const cfg = getFormConfig();
    chrome.runtime
      .sendMessage({
        type: "SAVE_SETTINGS",
        patch: {
          syncMode: state.mode,
          hubUrl: state.hubUrl,
          seatLabels: cfg.seatLabels,
          seatMode: cfg.seatMode,
          showtimeId: cfg.showtimeId,
          triggerMethod: cfg.triggerMethod,
          scheduleMode: cfg.scheduleMode,
          delayMs: cfg.delayMs,
          perNodeOffsetMs: cfg.perNodeOffsetMs,
        },
      })
      .catch(() => {});
  }

  // ==================== LAN WEBSOCKET ====================

  function sendWs(obj) {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify(obj));
      return true;
    }
    return false;
  }

  function sendHello() {
    sendWs({
      type: "hello",
      client_id: CLIENT_ID,
      role: "CONTROLLER",
      node_id: null,
      node_label: "Controller",
      page_url: "chrome-extension://controller",
      clock_offset_ms: state.clockSync ? state.clockSync.offsetMs : null,
      rtt_min_ms: state.clockSync ? state.clockSync.minRttMs : null,
      jitter_ms: state.clockSync ? state.clockSync.jitterMs : null,
      clock_res_ms: clockRes.medianStepMs,
      selected_seats: [],
      ready: true,
    });
  }

  async function runCalibration(sampleCount = 25) {
    if (!state.ws || state.ws.readyState !== WebSocket.OPEN || state.calibrating) {
      return;
    }
    state.calibrating = true;
    renderHeader();

    const samples = [];
    for (let i = 0; i < sampleCount; i += 1) {
      if (!state.ws || state.ws.readyState !== WebSocket.OPEN) break;
      const seq = i + 1;
      const s = await new Promise((resolve) => {
        const timer = setTimeout(() => {
          if (state.pendingPong && state.pendingPong.seq === seq) {
            state.pendingPong = null;
          }
          resolve(null);
        }, 1200);
        const t0 = performance.now();
        state.pendingPong = {
          seq,
          resolve: (pong) => {
            clearTimeout(timer);
            resolve({
              t0,
              t1: performance.now(),
              serverMs: Number(pong.server_mono_ms),
            });
          },
        };
        sendWs({ type: "ping", seq, t0 });
      });
      if (s) samples.push(s);
      await new Promise((r) => setTimeout(r, 5));
    }

    state.calibrating = false;
    const stats = PT.computeCristianOffset(samples);
    if (stats) {
      state.clockSync = stats;
      sendHello();
    }
    renderHeader();
  }

  function disconnectHub() {
    if (state.ws) {
      try {
        state.ws.onclose = null;
        state.ws.onerror = null;
        state.ws.onmessage = null;
        state.ws.close();
      } catch {
        /* ignore */
      }
      state.ws = null;
    }
    state.wsStatus = "OFFLINE";
    state.clockSync = null;
    state.lanPeers = [];
    renderAll();
  }

  function connectHub(raw) {
    const wsUrl = normalizeHubWsUrl(raw || $("hub-url").value);
    if (!wsUrl) {
      state.wsError = "URL không hợp lệ";
      renderHeader();
      return;
    }
    disconnectHub();
    state.hubUrl = wsUrl;
    $("hub-url").value = wsUrl;
    state.wsStatus = "CONNECTING";
    state.wsError = "";
    persistFormSettings();
    renderHeader();

    let ws;
    try {
      ws = new WebSocket(wsUrl);
    } catch (e) {
      state.wsStatus = "ERROR";
      state.wsError = String(e);
      renderHeader();
      return;
    }
    state.ws = ws;

    ws.onopen = () => {
      if (state.ws !== ws) return;
      state.wsStatus = "ONLINE";
      state.wsError = "";
      ctrlLog("ok", `Đã kết nối Hub ${wsUrl}`);
      sendHello();
      runCalibration(25).then(() => {
        if (state.clockSync) {
          ctrlLog(
            "info",
            `Đồng bộ đồng hồ: RTT min ${state.clockSync.minRttMs.toFixed(2)}ms, lệch ±${state.clockSync.maxUncertaintyMs.toFixed(2)}ms`
          );
        }
      });
      loadShowtimesFromHttpBase(httpBaseFromWs(wsUrl));
      renderHeader();
    };

    ws.onmessage = (ev) => {
      let msg;
      try {
        msg = JSON.parse(ev.data);
      } catch {
        return;
      }
      if (!msg || !msg.type) return;

      if (msg.type === "pong") {
        if (state.pendingPong && state.pendingPong.seq === msg.seq) {
          const cb = state.pendingPong.resolve;
          state.pendingPong = null;
          cb(msg);
        }
        return;
      }
      if (msg.type === "welcome" || msg.type === "peers") {
        if (Array.isArray(msg.peers)) {
          state.lanPeers = msg.peers;
          const bookingNodes = msg.peers.filter(isBookingParticipant);
          ctrlLog("info", `Cập nhật danh sách LAN Hub: ${bookingNodes.length} Booking Node đang kết nối`);
          renderPeers();
        }
        return;
      }
      if (msg.type === "fire_command") {
        ctrlLog(
          "ok",
          `Nhận lệnh bắn [${msg.fire_id}] (${msg.trigger_method}, ghế: ${(msg.seat_labels || []).join(", ") || "đang chọn"}, delay: ${Math.round(msg.delay_ms || 0)}ms)`
        );
        const isInitiatedHere = state.lastInitiatedFireId === msg.fire_id;
        ensureRun(
          msg.fire_id,
          {
            fireId: msg.fire_id,
            mode: "LAN",
            seatLabels: msg.seat_labels || [],
            triggerMethod: msg.trigger_method || "DOM_CLICK",
            delayMs: msg.delay_ms || 2500,
            startedAt: msg.target_wall_time || new Date().toLocaleTimeString("vi-VN"),
          },
          { autoSelect: isInitiatedHere }
        );
        const labelPrefix = msg.target_wall_time ? `Lúc ${msg.target_wall_time} | ` : "";
        startVisualCountdown(
          msg.delay_ms || 2500,
          `${labelPrefix}LAN | ${(msg.seat_labels || []).join(", ") || "Đang chọn"}`
        );
        renderReports();
        renderHistory();
        return;
      }
      if (msg.type === "cancel_fire") {
        ctrlLog("warn", `Đã hủy lệnh bắn [${msg.fire_id || "all"}]`);
        stopVisualCountdown("CANCELLED");
        return;
      }
      if (msg.type === "fire_report") {
        ctrlLog(
          msg.outcome === "SUCCESS" ? "ok" : ["PENDING", "QUEUED", "WAITING", "PROCESSING"].includes(msg.outcome) ? "info" : "warn",
          `Báo cáo N${msg.node_id ?? "?"}: outcome=${msg.outcome || "?"}${msg.request_ts != null ? ` ts=${msg.request_ts}` : ""}${Number.isFinite(msg.spin_error_ms) ? ` spin=${msg.spin_error_ms.toFixed(3)}ms` : ""}`
        );
        upsertReport(msg);
      }
    };

    ws.onerror = () => {
      if (state.ws !== ws) return;
      state.wsStatus = "ERROR";
      state.wsError = "Không kết nối được Hub (:8090 hoặc :8095)";
      ctrlLog("err", `Lỗi WebSocket tới ${wsUrl} — kiểm tra Monitor (:8090) đã chạy bản mới có /ws/sync chưa!`);
      renderHeader();
    };

    ws.onclose = () => {
      if (state.ws !== ws) return;
      state.ws = null;
      if (state.wsStatus !== "ERROR") state.wsStatus = "OFFLINE";
      ctrlLog("warn", `Ngắt kết nối Hub ${wsUrl}`);
      renderHeader();
    };
  }

  // ==================== LOCAL MULTI-TAB ====================

  async function scanLocalTabs() {
    const resp = await chrome.runtime.sendMessage({ type: "DISCOVER_LOCAL_TABS" });
    if (resp && resp.ok && Array.isArray(resp.tabs)) {
      state.localTabs = resp.tabs.filter((t) => t.role === "NODE" || t.activated);
      const withMon = state.localTabs.find((t) => t.monitorUrl);
      if (withMon && withMon.monitorUrl) {
        if (!state.hubUrl || state.hubUrl === "ws://127.0.0.1:8090/ws/sync") {
          state.hubUrl = normalizeHubWsUrl(withMon.monitorUrl);
          $("hub-url").value = state.hubUrl;
        }
        loadShowtimesFromHttpBase(withMon.monitorUrl.replace(/\/$/, ""));
      }
    }
    renderPeers();
  }

  // ==================== RUNS & TELEMETRY ====================

  function ensureRun(fireId, meta, opts = {}) {
    const forceSelect = Boolean(opts.autoSelect);
    const prevNewestRunId = state.runOrder[0] || null;
    let created = false;
    if (!state.runs.has(fireId)) {
      created = true;
      state.runs.set(fireId, {
        meta: meta || {
          fireId,
          mode: state.mode,
          seatLabels: [],
          triggerMethod: "DOM_CLICK",
          startedAt: new Date().toLocaleTimeString("vi-VN"),
        },
        reportsByKey: {},
      });
      state.runOrder.unshift(fireId);
      if (state.runOrder.length > 20) {
        const old = state.runOrder.pop();
        state.runs.delete(old);
        if (state.activeRunId === old) {
          state.activeRunId = state.runOrder[0] || null;
        }
      }
    }
    const newestRunId = state.runOrder[0] || null;
    if (
      forceSelect ||
      state.activeRunId === null ||
      (created && state.activeRunId === prevNewestRunId && fireId === newestRunId)
    ) {
      state.activeRunId = fireId;
    }
    return state.runs.get(fireId);
  }

  function upsertReport(rep) {
    if (!rep || !rep.fire_id) return;
    const run = ensureRun(rep.fire_id, null, { autoSelect: false });
    const key = rep.client_id || `tab-${rep.tab_id ?? rep.node_id}`;
    run.reportsByKey[key] = {
      ...(run.reportsByKey[key] || {}),
      ...rep,
    };
    if (state.activeRunId === rep.fire_id) {
      renderReports();
    }
    renderHistory();
  }

  function startVisualCountdown(delayMs, subText) {
    if (state.countdownTimer) clearInterval(state.countdownTimer);
    const endPerf = performance.now() + delayMs;
    const box = $("live-countdown-box");
    const val = $("live-countdown-val");
    const sub = $("live-countdown-sub");
    const pill = $("countdown-pill");

    box.classList.remove("hidden");
    sub.textContent = subText;
    pill.textContent = "ARMED";
    pill.className = "status-tag warn mono";

    state.countdownTimer = setInterval(() => {
      const rem = endPerf - performance.now();
      if (rem <= 0) {
        clearInterval(state.countdownTimer);
        state.countdownTimer = null;
        val.textContent = "FIRED";
        pill.textContent = "FIRED";
        pill.className = "status-tag ok mono";
        setTimeout(() => {
          if (!state.countdownTimer) {
            box.classList.add("hidden");
            pill.textContent = "IDLE";
            pill.className = "status-tag mono";
          }
        }, 3000);
        return;
      }
      if (rem >= 60000) {
        const mins = Math.floor(rem / 60000);
        const secs = ((rem % 60000) / 1000).toFixed(1).padStart(4, "0");
        val.textContent = `Còn ${String(mins).padStart(2, "0")}:${secs}`;
      } else {
        val.textContent = `T-${(rem / 1000).toFixed(3)} s`;
      }
    }, 50);
  }

  function stopVisualCountdown(label) {
    if (state.countdownTimer) {
      clearInterval(state.countdownTimer);
      state.countdownTimer = null;
    }
    $("live-countdown-box").classList.add("hidden");
    $("countdown-pill").textContent = label || "IDLE";
    $("countdown-pill").className = "status-tag mono";
  }

  // ==================== ACTIONS ====================

  function isBookingParticipant(p) {
    if (!p) return false;
    if (p.role === "CONTROLLER") return false;
    if (/Monitor|Storage Gateway/i.test(p.node_label || "")) return false;
    if (p.role === "NODE" && p.node_id == null) return false;
    return true;
  }

  function getSelectedParticipants() {
    if (state.mode === "LAN") {
      const nodes = state.lanPeers.filter(isBookingParticipant);
      return nodes.filter((p) => !state.uncheckedKeys.has(p.client_id));
    }
    return state.localTabs.filter((t) => !state.uncheckedKeys.has(`tab-${t.tabId}`));
  }

  async function pickFirstAvailableSeat() {
    let httpBase = "";
    let isNodeOrigin = false;
    if (state.mode === "LOCAL_TABS" && state.localTabs.length > 0) {
      try {
        httpBase = new URL(state.localTabs[0].url).origin;
        isNodeOrigin = true;
      } catch {
        httpBase = "";
      }
    }
    if (!httpBase) {
      httpBase = httpBaseFromWs(state.hubUrl);
      isNodeOrigin = false;
    }
    if (!httpBase && state.localTabs.length > 0) {
      try {
        httpBase = new URL(state.localTabs[0].url).origin;
        isNodeOrigin = true;
      } catch {
        httpBase = "";
      }
    }
    if (!httpBase) {
      $("time-err").textContent = "Chưa có địa chỉ Monitor/Node để lấy danh sách ghế";
      ctrlLog("warn", "pickFirstAvailableSeat: không có httpBase");
      return;
    }
    try {
      let stId = Number($("in-showtime").value) || null;
      if (!stId) {
        const rSt = await fetchWithTimeout(`${httpBase}/api/showtimes`, {}, 4000);
        if (rSt.status === 403) {
          $("time-err").textContent = MONITOR_LOCALHOST_403_MSG;
          ctrlLog("warn", MONITOR_LOCALHOST_403_MSG);
          return;
        }
        if (rSt.ok) {
          const list = await rSt.json();
          if (Array.isArray(list) && list.length > 0) stId = list[0].id;
        }
      }
      if (!stId) {
        $("time-err").textContent = "Không lấy được suất chiếu từ " + httpBase;
        ctrlLog("err", `Không lấy được /api/showtimes từ ${httpBase}`);
        return;
      }
      const seatEndpoint = isNodeOrigin
        ? `${httpBase}/api/showtimes/${stId}/seats`
        : `${httpBase}/api/showtimes/${stId}/live-seats`;
      const r = await fetchWithTimeout(seatEndpoint, {}, 4000);
      if (r.status === 403) {
        $("time-err").textContent = MONITOR_LOCALHOST_403_MSG;
        ctrlLog("warn", MONITOR_LOCALHOST_403_MSG);
        return;
      }
      if (!r.ok) {
        $("time-err").textContent = `Lỗi lấy danh sách ghế (HTTP ${r.status})`;
        ctrlLog("err", `Lỗi lấy ghế từ ${seatEndpoint} (HTTP ${r.status})`);
        return;
      }
      const payload = await r.json();
      const seats = Array.isArray(payload) ? payload : Array.isArray(payload?.seats) ? payload.seats : [];
      const avail = seats
        .filter((s) => (s.db_status || s.status) === "AVAILABLE")
        .map((s) => s.label);
      if (avail.length > 0) {
        populateSeatDatalist(avail);
        $("sel-seat-mode").value = "SPECIFIED";
        syncSeatInputState();
        $("in-seats").value = avail[0];
        persistFormSettings();
        $("time-err").textContent = "";
        ctrlLog("ok", `Chọn ghế trống đầu tiên: ${avail[0]} (còn ${avail.length} ghế trống ở suất #${stId})`);
      } else {
        $("time-err").textContent = "Hết ghế trống ở suất này — hãy Reset cụm trên Monitor";
        ctrlLog("warn", `Hết ghế trống ở suất #${stId}`);
      }
    } catch (e) {
      $("time-err").textContent = `Không gọi được ${httpBase}: ${String(e)}`;
      ctrlLog("err", `pickFirstAvailableSeat lỗi: ${String(e)}`);
    }
  }

  async function preselectSeatsOnAll() {
    const cfg = getFormConfig();
    if (cfg.seatLabels.length === 0) {
      $("time-err").textContent = "Hãy nhập mã ghế (vd: A05) trước khi chọn trước";
      ctrlLog("warn", "Chọn trước ghế thất bại: chưa nhập mã ghế");
      return;
    }
    persistFormSettings();
    let parts = getSelectedParticipants();
    if (state.mode === "LOCAL_TABS" && parts.length === 0) {
      await scanLocalTabs();
      parts = getSelectedParticipants();
    }
    if (parts.length === 0) {
      $("time-err").textContent =
        state.mode === "LAN"
          ? "Chưa có Booking Node nào kết nối Hub LAN"
          : "Không tìm thấy tab Booking nào trên trình duyệt";
      ctrlLog("warn", `Chọn trước ghế: 0 mục tiêu (${state.mode})`);
      return;
    }
    if (state.mode === "LAN") {
      const targetNodeIds = parts.map((p) => p.node_id).filter((n) => n != null);
      const targetClientIds = parts.map((p) => p.client_id).filter(Boolean);
      const ok = sendWs({
        type: "select_seat",
        seat_labels: cfg.seatLabels,
        showtime_id: cfg.showtimeId,
        target_node_ids: targetNodeIds.length ? targetNodeIds : null,
        target_client_ids: targetClientIds.length ? targetClientIds : null,
      });
      ctrlLog(ok ? "ok" : "err", ok ? `Đã gửi chọn trước ghế [${cfg.seatLabels.join(", ")}] tới ${parts.length} máy LAN` : "Gửi select_seat thất bại (WS chưa mở)");
    } else {
      const resp = await chrome.runtime.sendMessage({
        type: "LOCAL_SELECT_SEAT",
        seatLabels: cfg.seatLabels,
        showtimeId: cfg.showtimeId,
        targetTabIds: parts.map((t) => t.tabId),
      });
      ctrlLog("ok", `Đã gửi chọn trước ghế [${cfg.seatLabels.join(", ")}] tới ${resp?.count ?? parts.length} tab cục bộ`);
      setTimeout(scanLocalTabs, 250);
    }
  }

  async function fireAll() {
    const cfg = getFormConfig();
    $("time-err").textContent = "";
    if (cfg.seatMode === "SPECIFIED" && cfg.seatLabels.length === 0) {
      $("time-err").textContent = "Hãy nhập mã ghế hợp lệ (vd: A05 hoặc A05, A06)";
      ctrlLog("warn", "Bắn đồng thời bị hủy: chưa nhập mã ghế");
      $("in-seats").focus();
      return;
    }

    let effectiveDelayMs = cfg.delayMs;
    let fireAtEpochMs = null;
    let targetWallTime = null;

    if (cfg.scheduleMode === "START_TIME") {
      const targetTs = parseStartTimeToEpochMs(cfg.startTimeStr);
      if (!targetTs) {
        $("time-err").textContent = "Giờ bắt đầu không hợp lệ";
        ctrlLog("warn", `Giờ bắt đầu không hợp lệ: "${cfg.startTimeStr}"`);
        $("in-start-time").focus();
        return;
      }
      const nowEpoch = performance.timeOrigin + performance.now();
      const diff = targetTs - nowEpoch;
      if (diff < 300) {
        $("time-err").textContent = "Mốc giờ đã qua — bấm '+10s' hoặc 'Phút tới' rồi bắn lại";
        ctrlLog("warn", `Mốc giờ ${cfg.startTimeStr} đã qua (${Math.round(diff)}ms) — hãy bấm +10s hoặc đổi sang Đếm ngược`);
        $("in-start-time").focus();
        return;
      }
      if (diff > 3600000) {
        $("time-err").textContent = "Tối đa hẹn trước 60 phút";
        ctrlLog("warn", "Mốc giờ vượt quá 60 phút");
        return;
      }
      effectiveDelayMs = diff;
      fireAtEpochMs = targetTs;
      targetWallTime = cfg.startTimeStr;
    }

    persistFormSettings();
    const fireId = `run-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
    let parts = getSelectedParticipants();

    if (state.mode === "LAN") {
      if (state.wsStatus !== "ONLINE") {
        state.wsError = "Chưa kết nối Hub — bấm Kết nối trước";
        $("time-err").textContent = state.wsError;
        ctrlLog("err", "Bắn LAN thất bại: WebSocket Hub đang OFFLINE/ERROR");
        renderHeader();
        return;
      }
      const targetNodeIds = parts.map((p) => p.node_id).filter((n) => n != null);
      const targetClientIds = parts.map((p) => p.client_id).filter(Boolean);
      if (targetClientIds.length === 0) {
        state.wsError = "Chưa có Booking Node nào được chọn — mở trang Booking trên Laptop 1–4 và kết nối Hub";
        $("time-err").textContent = state.wsError;
        ctrlLog("warn", "Bắn LAN thất bại: 0 Booking Node đang chọn");
        renderHeader();
        return;
      }
      state.lastInitiatedFireId = fireId;
      const ok = sendWs({
        type: "schedule_fire",
        fire_id: fireId,
        delay_ms: effectiveDelayMs,
        target_wall_time: targetWallTime,
        seat_labels: cfg.seatLabels,
        showtime_id: cfg.showtimeId,
        seat_mode: cfg.seatMode,
        trigger_method: cfg.triggerMethod,
        per_node_offset_ms: cfg.perNodeOffsetMs,
        target_node_ids: targetNodeIds.length ? targetNodeIds : null,
        target_client_ids: targetClientIds,
      });
      ctrlLog(
        ok ? "ok" : "err",
        ok
          ? `Đã phát schedule_fire [${fireId}] tới ${targetClientIds.length} máy LAN (ghế: ${cfg.seatLabels.join(",") || "đang chọn"}, sau ${Math.round(effectiveDelayMs)}ms)`
          : "Gửi schedule_fire qua WS thất bại"
      );
    } else {
      if (parts.length === 0) {
        await scanLocalTabs();
        parts = getSelectedParticipants();
      }
      const targetTabIds = parts.map((t) => t.tabId);
      if (targetTabIds.length === 0) {
        $("time-err").textContent = "Chưa tìm thấy tab Booking nào — hãy mở trang Booking (http://localhost:8080) rồi bấm Quét tab";
        ctrlLog("warn", "Bắn Multi-Tab thất bại: 0 tab Booking được tìm thấy");
        return;
      }
      ensureRun(
        fireId,
        {
          fireId,
          mode: "LOCAL_TABS",
          seatLabels: cfg.seatLabels,
          triggerMethod: cfg.triggerMethod,
          delayMs: effectiveDelayMs,
          startedAt: targetWallTime || new Date().toLocaleTimeString("vi-VN"),
        },
        { autoSelect: true }
      );
      const resp = await chrome.runtime.sendMessage({
        type: "LOCAL_MULTI_TAB_FIRE",
        fireId,
        delayMs: effectiveDelayMs,
        fireAtEpochMs,
        targetWallTime,
        seatLabels: cfg.seatLabels,
        showtimeId: cfg.showtimeId,
        seatMode: cfg.seatMode,
        triggerMethod: cfg.triggerMethod,
        perNodeOffsetMs: cfg.perNodeOffsetMs,
        targetTabIds,
      });
      if (resp && resp.ok) {
        ctrlLog(
          "ok",
          `Đã hẹn LOCAL_MULTI_TAB_FIRE [${fireId}] cho ${resp.targetCount} tab (ghế: ${cfg.seatLabels.join(",") || "đang chọn"}, sau ${Math.round(resp.delayMs || effectiveDelayMs)}ms)`
        );
        const prefix = targetWallTime ? `Lúc ${targetWallTime} | ` : "";
        startVisualCountdown(
          resp.delayMs || effectiveDelayMs,
          `${prefix}${resp.targetCount} tab | ${cfg.seatLabels.join(", ") || "Đang chọn"}`
        );
        renderReports();
        renderHistory();
      } else {
        const errTxt = (resp && resp.error) || "NO_TARGET_TABS";
        $("time-err").textContent = `Không bắn được Multi-Tab: ${errTxt}`;
        ctrlLog("err", `LOCAL_MULTI_TAB_FIRE thất bại: ${errTxt}`);
      }
    }
  }

  function cancelFire() {
    if (state.mode === "LAN") {
      sendWs({ type: "cancel_fire", fire_id: state.activeRunId });
    } else {
      chrome.runtime.sendMessage({ type: "LOCAL_CANCEL_FIRE", fireId: state.activeRunId });
    }
    stopVisualCountdown("CANCELLED");
  }

  // ==================== EXPORT CSV / JSON ====================

  function getActiveReportsList() {
    const run = state.activeRunId ? state.runs.get(state.activeRunId) : null;
    if (!run) return [];
    return Object.values(run.reportsByKey).sort(
      (a, b) => (a.node_id ?? 99) - (b.node_id ?? 99)
    );
  }

  function copyCsv() {
    const list = getActiveReportsList();
    if (list.length === 0) return;
    const stats = PT.computeSpreadStats(list);
    const header = [
      "fire_id",
      "node_id",
      "node_label",
      "sync_mode",
      "trigger_method",
      "seats",
      "target_offset_ms",
      "actual_fire_ms",
      "delta_vs_fastest_ms",
      "spin_error_ms",
      "clock_step_ms",
      "used_sub_tick",
      "rtt_min_ms",
      "lamport_request_ts",
      "outcome",
    ].join(",");
    const rows = list.map((r) => {
      const dt =
        stats.minFireMs != null && Number.isFinite(r.actual_fire_server_ms)
          ? (r.actual_fire_server_ms - stats.minFireMs).toFixed(4)
          : "";
      return [
        r.fire_id,
        r.node_id ?? "",
        `"${String(r.node_label || "").replace(/"/g, '""')}"`,
        r.sync_mode || "",
        r.trigger_method || "",
        `"${(r.seat_labels || []).join("+")}"`,
        Number(r.target_offset_ms || 0).toFixed(3),
        Number.isFinite(r.actual_fire_server_ms) ? r.actual_fire_server_ms.toFixed(4) : "",
        dt,
        Number.isFinite(r.spin_error_ms) ? r.spin_error_ms.toFixed(4) : "",
        Number.isFinite(r.clock_step_ms) ? r.clock_step_ms.toFixed(4) : "",
        Boolean(r.used_sub_tick),
        Number.isFinite(r.rtt_min_ms) ? r.rtt_min_ms.toFixed(3) : "",
        r.request_ts ?? "",
        r.outcome ?? "",
      ].join(",");
    });
    const lbl = $("btn-copy-csv-label");
    navigator.clipboard
      .writeText([header, ...rows].join("\n"))
      .then(() => {
        if (lbl) lbl.textContent = "Đã copy";
        if (copyCsvResetTimer) clearTimeout(copyCsvResetTimer);
        copyCsvResetTimer = setTimeout(() => {
          copyCsvResetTimer = null;
          if (lbl) lbl.textContent = "CSV";
        }, 1400);
        ctrlLog("ok", `Đã copy CSV (${list.length} dòng)`);
      })
      .catch((err) => {
        ctrlLog("err", `Không thể copy CSV: ${String(err)}`);
        if (lbl) lbl.textContent = "Lỗi copy";
        if (copyCsvResetTimer) clearTimeout(copyCsvResetTimer);
        copyCsvResetTimer = setTimeout(() => {
          copyCsvResetTimer = null;
          if (lbl) lbl.textContent = "CSV";
        }, 1800);
      });
  }

  function downloadJson() {
    const out = state.runOrder.map((id) => {
      const r = state.runs.get(id);
      const reps = Object.values(r.reportsByKey);
      return {
        ...r.meta,
        stats: PT.computeSpreadStats(reps),
        reports: reps,
      };
    });
    const blob = new Blob([JSON.stringify(out, null, 2)], {
      type: "application/json",
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `ra-sync-${new Date().toISOString().replace(/[:.]/g, "-")}.json`;
    a.click();
    URL.revokeObjectURL(url);
  }

  // ==================== RENDERING ====================

  function renderHeader() {
    $("mode-lan").classList.toggle("active", state.mode === "LAN");
    $("mode-local").classList.toggle("active", state.mode === "LOCAL_TABS");
    $("lan-bar").classList.toggle("hidden", state.mode !== "LAN");
    $("local-bar").classList.toggle("hidden", state.mode !== "LOCAL_TABS");

    const stEl = $("hub-status");
    stEl.textContent = state.calibrating ? "SYNCING" : state.wsStatus;
    stEl.className = `status-tag mono ${
      state.wsStatus === "ONLINE"
        ? "ok"
        : state.wsStatus === "ERROR"
        ? "err"
        : state.wsStatus === "CONNECTING"
        ? "warn"
        : ""
    }`;

    const clkEl = $("hub-clock-info");
    if (state.clockSync) {
      clkEl.textContent = `RTT ${state.clockSync.minRttMs.toFixed(2)}ms | ±${state.clockSync.maxUncertaintyMs.toFixed(2)}ms | Tick ${clockRes.medianStepMs.toFixed(3)}ms`;
    } else {
      clkEl.textContent = `Tick ${clockRes.medianStepMs.toFixed(3)}ms`;
    }

    const errEl = $("hub-error");
    errEl.classList.toggle("hidden", !state.wsError);
    errEl.textContent = state.wsError || "";
  }

  function renderPeers() {
    const tbody = $("peers-tbody");
    const items =
      state.mode === "LAN"
        ? state.lanPeers.filter(isBookingParticipant)
        : state.localTabs;
    $("peer-count").textContent = String(items.length);

    if (items.length === 0) {
      tbody.innerHTML = `<tr><td colspan="6" class="empty-cell">${
        state.mode === "LAN" ? "Chưa có máy kết nối" : "Chưa có tab Booking"
      }</td></tr>`;
      return;
    }

    tbody.innerHTML = items
      .map((item) => {
        const key = state.mode === "LAN" ? item.client_id : `tab-${item.tabId}`;
        const checked = !state.uncheckedKeys.has(key);
        const nid = state.mode === "LAN" ? item.node_id : item.nodeId;
        const lbl = state.mode === "LAN" ? item.node_label : item.nodeLabel;
        const fm = state.mode === "LAN" ? item.fault_mode : item.faultMode;
        const seats =
          state.mode === "LAN"
            ? (item.selected_seats || []).join(", ")
            : (item.selectedSeats || []).join(", ");
        const rttTxt =
          state.mode === "LAN"
            ? Number.isFinite(item.rtt_min_ms)
              ? `${item.rtt_min_ms.toFixed(2)} / ±${(item.jitter_ms || 0).toFixed(2)}ms`
              : "..."
            : "0.00ms";
        const tick =
          state.mode === "LAN"
            ? Number.isFinite(item.clock_res_ms)
              ? `${item.clock_res_ms.toFixed(3)}ms`
              : "—"
            : Number.isFinite(item.clockResMs)
            ? `${item.clockResMs.toFixed(3)}ms`
            : "—";
        return `<tr>
          <td><input type="checkbox" class="peer-chk" data-key="${escapeHtml(key)}" ${checked ? "checked" : ""} /></td>
          <td><b>N${escapeHtml(nid ?? "?")}</b> ${escapeHtml(lbl || "")}</td>
          <td>${escapeHtml(fm || "—")}</td>
          <td>${escapeHtml(rttTxt)}</td>
          <td>${escapeHtml(tick)}</td>
          <td>${escapeHtml(seats || "—")}</td>
        </tr>`;
      })
      .join("");

    tbody.querySelectorAll(".peer-chk").forEach((chk) => {
      chk.addEventListener("change", () => {
        const k = chk.getAttribute("data-key");
        if (chk.checked) state.uncheckedKeys.delete(k);
        else state.uncheckedKeys.add(k);
      });
    });
  }

  function renderReports() {
    const list = getActiveReportsList();
    const stats = PT.computeSpreadStats(list);
    $("v-spread").textContent =
      stats.spreadMs != null ? `${stats.spreadMs.toFixed(3)} ms` : "—";
    $("v-count").textContent = String(list.length);
    $("v-outcomes").textContent =
      list.length > 0 ? `${stats.successCount} / ${stats.seatTakenCount}` : "—";
    $("v-tie").textContent =
      stats.tieLamportTs != null
        ? `ts=${stats.tieLamportTs} (${stats.tieNodes.length})`
        : "—";

    const banner = $("verdict-banner");
    const isTerminalOutcome = (o) => {
      if (!o) return false;
      if (["PENDING", "QUEUED", "WAITING", "PROCESSING", "BLOCKED"].includes(o)) {
        return false;
      }
      return true;
    };
    const allTerminal =
      list.length > 0 && list.every((r) => isTerminalOutcome(r.outcome));

    if (list.length === 0) {
      banner.classList.add("hidden");
    } else if (stats.doubleBooked) {
      banner.className = "verdict-banner err";
      banner.textContent = `DOUBLE BOOKING: ${stats.successCount} máy cùng SUCCESS`;
    } else if (stats.tieLamportTs != null && stats.successCount === 1) {
      banner.className = "verdict-banner ok";
      banner.textContent = `TIE-BREAK ts=${stats.tieLamportTs} (Δmax ${stats.spreadMs.toFixed(3)} ms) — 1 SUCCESS, ${stats.seatTakenCount} SEAT_TAKEN`;
    } else if (allTerminal && stats.successCount === 1) {
      banner.className = "verdict-banner ok";
      banner.textContent = `OK: 1 SUCCESS${stats.seatTakenCount > 0 ? `, ${stats.seatTakenCount} SEAT_TAKEN` : ""} (Δmax ${stats.spreadMs?.toFixed(3) ?? "—"} ms)`;
    } else if (allTerminal) {
      banner.className = "verdict-banner err";
      banner.textContent = `Không có vé nào được đặt (${stats.successCount} SUCCESS / ${stats.seatTakenCount} TAKEN) — xem cột Kết quả`;
    } else {
      banner.className = "verdict-banner warn";
      banner.textContent = `Đang chờ RA (${list.length} máy | Δmax ${stats.spreadMs?.toFixed(3) ?? "—"} ms)`;
    }

    const tbody = $("reports-tbody");
    if (list.length === 0) {
      tbody.innerHTML = `<tr><td colspan="8" class="empty-cell">Chưa có dữ liệu</td></tr>`;
      return;
    }

    tbody.innerHTML = list
      .map((r) => {
        const dt =
          stats.minFireMs != null && Number.isFinite(r.actual_fire_server_ms)
            ? `+${(r.actual_fire_server_ms - stats.minFireMs).toFixed(3)}`
            : "—";
        const fireDisplay = Number.isFinite(r.actual_fire_server_ms)
          ? (r.actual_fire_server_ms % 100000).toFixed(3)
          : "—";
        const spinStr = Number.isFinite(r.spin_error_ms)
          ? PT.fmtSignedMs(r.spin_error_ms, 3).replace(" ms", "")
          : "—";
        const rttStr = Number.isFinite(r.rtt_min_ms)
          ? `${r.rtt_min_ms.toFixed(2)}`
          : "0.00";
        const outCls =
          r.outcome === "SUCCESS"
            ? "ok-txt"
            : ["PENDING", "QUEUED", "WAITING", "PROCESSING", "BLOCKED"].includes(r.outcome)
            ? "warn-txt"
            : "err-txt";
        return `<tr>
          <td><b>N${escapeHtml(r.node_id ?? "?")}</b></td>
          <td>${escapeHtml(PT.fmtSignedMs(Number(r.target_offset_ms || 0), 2).replace(" ms", ""))}</td>
          <td>${escapeHtml(fireDisplay)}</td>
          <td><b>${escapeHtml(dt)}</b></td>
          <td>${escapeHtml(spinStr)}</td>
          <td>${escapeHtml(rttStr)}</td>
          <td>${r.request_ts != null ? escapeHtml(r.request_ts) : "—"}</td>
          <td class="${outCls}">${escapeHtml(r.outcome || "PENDING")}</td>
        </tr>`;
      })
      .join("");
  }

  function renderHistory() {
    $("hist-count").textContent = String(state.runOrder.length);
    const box = $("history-list");
    if (state.runOrder.length === 0) {
      box.innerHTML = `<div class="empty-cell">Chưa có lượt test</div>`;
      return;
    }
    box.innerHTML = state.runOrder
      .map((id) => {
        const run = state.runs.get(id);
        const reps = Object.values(run.reportsByKey);
        const st = PT.computeSpreadStats(reps);
        const active = id === state.activeRunId;
        return `<div class="hist-item ${active ? "active" : ""}" data-run="${escapeHtml(id)}">
          <span><b>${escapeHtml(run.meta.startedAt)}</b> | ${escapeHtml((run.meta.seatLabels || []).join(",") || "—")} | ${escapeHtml(run.meta.mode)}</span>
          <span>Δmax ${st.spreadMs != null ? st.spreadMs.toFixed(3) + "ms" : "—"} | ${st.successCount}/${st.seatTakenCount}</span>
        </div>`;
      })
      .join("");
    box.querySelectorAll(".hist-item").forEach((el) => {
      el.addEventListener("click", () => {
        state.activeRunId = el.getAttribute("data-run");
        renderReports();
        renderHistory();
      });
    });
  }

  function renderAll() {
    renderHeader();
    renderPeers();
    renderReports();
    renderHistory();
  }

  // ==================== EVENT BINDINGS ====================

  $("mode-lan").addEventListener("click", () => {
    state.mode = "LAN";
    persistFormSettings();
    renderAll();
    if (!state.ws && state.hubUrl) connectHub(state.hubUrl);
  });

  $("mode-local").addEventListener("click", () => {
    state.mode = "LOCAL_TABS";
    persistFormSettings();
    renderAll();
    scanLocalTabs();
  });

  $("btn-connect").addEventListener("click", () => connectHub($("hub-url").value));
  $("hub-url").addEventListener("keydown", (e) => {
    if (e.key === "Enter") connectHub($("hub-url").value);
  });
  $("hub-url").addEventListener("blur", () => {
    const norm = normalizeHubWsUrl($("hub-url").value);
    if (norm) $("hub-url").value = norm;
  });

  $("in-seats").addEventListener("input", () => {
    $("in-seats").value = $("in-seats").value.toUpperCase().replace(/[^A-Z0-9,\s]/g, "");
  });
  $("sel-seat-mode").addEventListener("change", () => {
    syncSeatInputState();
    persistFormSettings();
  });
  $("sel-schedule").addEventListener("change", () => {
    syncScheduleUi();
    persistFormSettings();
  });
  $("btn-t-min").addEventListener("click", setStartTimeNextMinute);
  $("btn-t-10s").addEventListener("click", () => setStartTimePlusSec(10));
  $("btn-t-30s").addEventListener("click", () => setStartTimePlusSec(30));
  $("in-start-time").addEventListener("input", () => {
    $("time-err").textContent = "";
  });

  PT.bindStrictNumberInput($("in-delay"), {
    allowDecimal: false,
    allowNegative: false,
    min: 300,
    max: 3600000,
    step: 100,
    decimals: 0,
    fallback: 2500,
    onCommit: () => persistFormSettings(),
  });
  for (const n of ["1", "2", "3", "4"]) {
    PT.bindStrictNumberInput($(`off-${n}`), {
      allowDecimal: true,
      allowNegative: true,
      min: -5000,
      max: 5000,
      step: 0.01,
      decimals: 2,
      fallback: 0,
      onCommit: () => persistFormSettings(),
    });
  }

  $("btn-calib").addEventListener("click", () => runCalibration(25));
  $("btn-scan-local").addEventListener("click", scanLocalTabs);
  $("btn-sel-all").addEventListener("click", () => {
    state.uncheckedKeys.clear();
    renderPeers();
  });
  $("btn-pick-free").addEventListener("click", pickFirstAvailableSeat);
  $("btn-preselect").addEventListener("click", preselectSeatsOnAll);
  $("btn-fire").addEventListener("click", fireAll);
  $("btn-cancel").addEventListener("click", cancelFire);
  $("btn-copy-csv").addEventListener("click", copyCsv);
  $("btn-dl-json").addEventListener("click", downloadJson);
  $("btn-clear-hist").addEventListener("click", () => {
    state.runs.clear();
    state.runOrder = [];
    state.activeRunId = null;
    renderReports();
    renderHistory();
  });
  if ($("btn-clear-log")) {
    $("btn-clear-log").addEventListener("click", () => {
      state.activityLogs = [];
      renderActivityLog();
    });
  }

  document.querySelectorAll("[data-preset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = btn.getAttribute("data-preset");
      if (p === "rev0.01") {
        $("off-1").value = "0.03";
        $("off-2").value = "0.02";
        $("off-3").value = "0.01";
        $("off-4").value = "0.00";
      } else {
        const step = Number(p) || 0;
        $("off-1").value = "0.00";
        $("off-2").value = (step * 1).toFixed(2);
        $("off-3").value = (step * 2).toFixed(2);
        $("off-4").value = (step * 3).toFixed(2);
      }
      persistFormSettings();
    });
  });

  chrome.runtime.onMessage.addListener((msg) => {
    if (msg && msg.type === "LOCAL_FIRE_REPORT_BROADCAST" && msg.report) {
      const r = msg.report;
      ctrlLog(
        r.outcome === "SUCCESS" ? "ok" : ["PENDING", "QUEUED", "WAITING", "PROCESSING"].includes(r.outcome) ? "info" : "warn",
        `[Multi-Tab] N${r.node_id ?? "?"}: outcome=${r.outcome || "?"}${r.request_ts != null ? ` ts=${r.request_ts}` : ""}`
      );
      upsertReport(r);
    }
  });

  (async function boot() {
    populateSeatDatalist(DEFAULT_SEATS);
    setStartTimeNextMinute();
    const tickLiveClock = () => {
      const el = $("live-clock");
      if (el) el.textContent = fmtClockHms(new Date(), false);
    };
    tickLiveClock();
    setInterval(tickLiveClock, 500);

    const resp = await chrome.runtime.sendMessage({ type: "GET_SETTINGS" });
    if (resp && resp.ok && resp.settings) {
      const s = resp.settings;
      state.mode = s.syncMode === "LOCAL_TABS" ? "LOCAL_TABS" : "LAN";
      if (s.hubUrl) state.hubUrl = normalizeHubWsUrl(s.hubUrl);
      if (Array.isArray(s.seatLabels) && s.seatLabels.length) {
        $("in-seats").value = s.seatLabels.join(", ");
      }
      if (s.seatMode) $("sel-seat-mode").value = s.seatMode;
      if (s.triggerMethod) $("sel-method").value = s.triggerMethod;
      if (s.scheduleMode === "COUNTDOWN" || s.scheduleMode === "START_TIME") {
        $("sel-schedule").value = s.scheduleMode;
      }
      if (Number.isFinite(s.delayMs)) $("in-delay").value = String(Math.round(s.delayMs));
      if (s.perNodeOffsetMs) {
        for (const n of ["1", "2", "3", "4"]) {
          if (s.perNodeOffsetMs[n] != null) {
            $(`off-${n}`).value = Number(s.perNodeOffsetMs[n]).toFixed(2);
          }
        }
      }
    }
    syncSeatInputState();
    syncScheduleUi();
    $("hub-url").value = state.hubUrl;
    await scanLocalTabs();
    renderAll();
    if (state.mode === "LAN" && state.hubUrl) {
      connectHub(state.hubUrl);
    }
  })();
})();
