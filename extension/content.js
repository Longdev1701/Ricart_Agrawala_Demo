/**
 * Distributed Cinema — 0.01ms Simultaneous Click Tester (Content Script + Shadow-DOM HUD).
 *
 * Supports 3 synchronization modes:
 *   1) LAN Hub (WebSocket /ws/sync on Laptop 5 Monitor :8090 or extension/sync-server.mjs :8095)
 *      with 25-sample Cristian/NTP minimum-RTT clock offset calibration.
 *   2) Local Multi-Tab (Chrome MV3 Service Worker coordinator sharing OS monotonic clock across tabs,
 *      with T-65ms wake pulse to defeat Chrome background-tab timer clamping).
 *   3) Standalone Wall-Clock Timer (manual target HH:MM:SS.mmm + 0.01ms fine offset).
 */
(function initRaSyncContent() {
  "use strict";

  function isLocalOrLanHost(hostname) {
    const h = String(hostname || "").toLowerCase().replace(/^\[|\]$/g, "");
    if (!h) return false;
    if (h === "localhost" || h === "::1" || h === "0.0.0.0" || h.endsWith(".local")) {
      return true;
    }
    const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(h);
    if (!m) return false;
    const a = Number(m[1]);
    const b = Number(m[2]);
    const c = Number(m[3]);
    const d = Number(m[4]);
    if (a > 255 || b > 255 || c > 255 || d > 255) return false;
    return (
      a === 127 ||
      a === 10 ||
      (a === 192 && b === 168) ||
      (a === 172 && b >= 16 && b <= 31) ||
      (a === 169 && b === 254)
    );
  }

  // Zero work on public websites unless explicitly activated from popup on this tab
  if (!window.__RA_SYNC_MANUAL_INJECT__ && !isLocalOrLanHost(window.location.hostname)) {
    return;
  }

  if (window.__RA_SYNC_EXT_LOADED__) return;
  window.__RA_SYNC_EXT_LOADED__ = true;

  const PT = globalThis.PrecisionTimer;
  if (!PT) {
    console.warn("[RA 0.01ms Sync] PrecisionTimer missing");
    return;
  }

  const CLIENT_ID =
    "ext-" +
    (typeof crypto !== "undefined" && crypto.randomUUID
      ? crypto.randomUUID().slice(0, 12)
      : Math.random().toString(36).slice(2, 12));

  let clockRes = null;
  function getClockRes() {
    if (!clockRes) {
      clockRes = PT.measureClockResolution();
    }
    return clockRes;
  }

  function fetchWithTimeout(url, options = {}, timeoutMs = 4000) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    return fetch(url, { ...options, signal: ctrl.signal }).finally(() => {
      clearTimeout(timer);
    });
  }

  const state = {
    role: "UNKNOWN", // "NODE" | "CONTROLLER" | "CUSTOM"
    activated: false,
    hudMounted: false,
    panelOpen: false,

    // Booking Node live metadata (from /api/node/status)
    nodeId: null,
    nodeLabel: "",
    monitorUrl: "",
    faultMode: null,
    runId: null,
    clusterConnected: false,

    // Sync configuration
    syncMode: "LAN", // "LAN" | "LOCAL_TABS" | "STANDALONE"
    hubUrl: "",
    hubUrlUserEdited: false,
    seatMode: "SPECIFIED", // "SPECIFIED" | "CURRENT"
    seatLabels: ["A05"],
    showtimeId: null,
    triggerMethod: "DOM_CLICK", // "DOM_CLICK" | "DIRECT_API"
    delayMs: 2500,
    perNodeOffsetMs: { "1": 0, "2": 0, "3": 0, "4": 0 },
    standaloneTimeStr: "",
    standaloneOffsetMs: 0,
    customSelector: "",

    // LAN WebSocket & clock calibration
    ws: null,
    wsStatus: "DISCONNECTED", // "DISCONNECTED" | "CONNECTING" | "CONNECTED" | "ERROR"
    wsError: "",
    wsReconnectTimer: null,
    recalibTimer: null,
    calibrating: false,
    pendingPong: null,
    clockSync: null, // { offsetMs, minRttMs, medianRttMs, jitterMs, maxUncertaintyMs, sampleCount, usedCount }
    lanPeers: [],
    localTabs: [],

    // Active armed fire
    activeFire: null, // { fireId, handle, intendedServerMs, myOffsetMs, seatLabels, mode }
    bannerState: null, // { phase, text, sub, tone }
    bannerHideTimer: null,

    // Recent reports for current/last fire
    lastFireId: null,
    reportsByClient: {},
    pickerActive: false,
  };

  function extLog(...args) {
    console.log(`[RA-SYNC][${state.role}/N${state.nodeId ?? "?"}]`, ...args);
  }

  function isLoopbackWsUrl(wsUrl) {
    return /^wss?:\/\/(127\.0\.0\.1|localhost)(:|\/|$)/i.test(String(wsUrl || ""));
  }

  // ==================== HELPERS ====================

  function normalizeHubWsUrl(raw) {
    let s = String(raw || "").trim();
    if (!s) return "";
    if (!/^(ws|wss|http|https):\/\//i.test(s)) {
      // Bare IP or host:port
      if (!/:\d+(\/|$)/.test(s)) {
        s = `${s}:8090`;
      }
      s = `ws://${s}`;
    } else if (/^http:\/\//i.test(s)) {
      s = s.replace(/^http:\/\//i, "ws://");
    } else if (/^https:\/\//i.test(s)) {
      s = s.replace(/^https:\/\//i, "wss://");
    }
    try {
      const u = new URL(s);
      if (!u.pathname || u.pathname === "/") {
        u.pathname = "/ws/sync";
      }
      return u.toString();
    } catch {
      return "";
    }
  }

  function parseSeatLabels(raw) {
    return String(raw || "")
      .split(/[\s,;+]+/)
      .map((x) => x.trim().toUpperCase())
      .filter(Boolean)
      .slice(0, 40);
  }

  function safeUuid() {
    if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
      return crypto.randomUUID();
    }
    return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
      const r = (Math.random() * 16) | 0;
      return (c === "x" ? r : (r & 0x3) | 0x8).toString(16);
    });
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  // ==================== BOOKING DOM HELPERS ====================

  function getSeatButtons() {
    return Array.from(document.querySelectorAll("button.seat"));
  }

  function extractSeatLabel(btn) {
    const directText = Array.from(btn.childNodes)
      .filter((n) => n.nodeType === Node.TEXT_NODE)
      .map((n) => n.textContent || "")
      .join("")
      .trim()
      .toUpperCase();
    if (directText) return directText;
    return (btn.textContent || "").trim().split(/\s+/)[0].toUpperCase();
  }

  function getSelectedSeatLabels() {
    return getSeatButtons()
      .filter((b) => b.classList.contains("selected"))
      .map(extractSeatLabel)
      .filter(Boolean);
  }

  function getActiveShowtimeId() {
    const activeCard = document.querySelector(".movie-card.active");
    if (activeCard) {
      const m = (activeCard.textContent || "").match(/Suất\s*#(\d+)/i);
      if (m) return Number(m[1]);
    }
    const titleEl = document.querySelector(".seat-card .card-title");
    if (titleEl) {
      const m = (titleEl.textContent || "").match(/Suất\s*#(\d+)/i);
      if (m) return Number(m[1]);
    }
    return null;
  }

  function findBookingSubmitButton(customSel) {
    const sel = (customSel || state.customSelector || "").trim();
    if (sel) {
      try {
        const found = document.querySelector(sel);
        if (found) return found;
      } catch {
        /* invalid selector — fall through to auto-detect on Booking pages */
      }
      if (state.role !== "NODE") return null;
    }

    // 1) Exact structural match for Booking Client submit button (excludes modals, header, footer, job-strip)
    const bookingCard = document.querySelector(".body-grid .card:not(.seat-card)");
    if (bookingCard) {
      const cardBtns = Array.from(bookingCard.querySelectorAll("button.btn.primary")).filter(
        (b) => !b.closest(".job-strip")
      );
      const exact = cardBtns.find((b) => {
        const txt = (b.textContent || "").trim();
        const title = b.getAttribute("title") || "";
        return (
          /Xác nhận đặt vé|Đặt cụm|Đặt \d+ ghế|Gửi REQUEST/i.test(txt) ||
          /Gửi yêu cầu đặt vé/i.test(title)
        );
      });
      if (exact) return exact;
      if (cardBtns.length > 0) return cardBtns[0];
    }

    // 2) Broad fallback across document (still excluding modals, header, footer, job-strip)
    const candidates = Array.from(
      document.querySelectorAll("button.btn.primary")
    ).filter(
      (b) =>
        !b.closest(".modal-backdrop") &&
        !b.closest(".header") &&
        !b.closest(".footer") &&
        !b.closest(".job-strip")
    );
    const matched = candidates.find((b) => {
      const txt = (b.textContent || "").trim();
      const title = b.getAttribute("title") || "";
      return (
        /Xác nhận đặt vé|Đặt cụm|Đặt \d+ ghế|Gửi REQUEST/i.test(txt) ||
        /Gửi yêu cầu đặt vé/i.test(title)
      );
    });
    return matched || candidates[0] || null;
  }

  function detectNodeIdFromDom() {
    const pills = Array.from(document.querySelectorAll(".header .pill"));
    for (const p of pills) {
      const m = (p.textContent || "").match(/\bNode\s*0?([1-4])\b/i);
      if (m) return Number(m[1]);
    }
    return null;
  }

  async function selectSeatsInDom(seatLabels, showtimeId) {
    if (showtimeId) {
      const cards = Array.from(document.querySelectorAll("button.movie-card"));
      const targetCard = cards.find((c) =>
        new RegExp(`Suất\\s*#${showtimeId}\\b`, "i").test(c.textContent || "")
      );
      if (targetCard && !targetCard.classList.contains("active")) {
        targetCard.click();
        await new Promise((r) => setTimeout(r, 220));
      }
    }

    const wanted = new Set(seatLabels.map((s) => s.toUpperCase()));
    if (wanted.size === 0) return { ok: true, selected: getSelectedSeatLabels() };

    // Deselect seats not in target list
    for (const btn of getSeatButtons()) {
      const lbl = extractSeatLabel(btn);
      if (btn.classList.contains("selected") && !wanted.has(lbl)) {
        btn.click();
      }
    }

    // Select target seats
    const missing = [];
    const unavailable = [];
    const btns = getSeatButtons();
    for (const lbl of wanted) {
      const btn = btns.find((b) => extractSeatLabel(b) === lbl);
      if (!btn) {
        missing.push(lbl);
      } else if (btn.disabled) {
        unavailable.push(lbl);
      } else if (!btn.classList.contains("selected")) {
        btn.click();
      }
    }

    // Allow React 1 micro-frame to flush button enabled state
    await new Promise((r) => setTimeout(r, 40));
    return {
      ok: missing.length === 0 && unavailable.length === 0,
      missing,
      unavailable,
      selected: getSelectedSeatLabels(),
    };
  }

  // ==================== NODE / MONITOR AUTO-DETECTION ====================

  let lastReportedSeatsKey = "";

  async function pollNodeStatus() {
    if (state.role !== "NODE") return;
    const domId = state.nodeId == null ? detectNodeIdFromDom() : null;
    if (domId != null && state.nodeId == null) {
      state.nodeId = domId;
      sendHelloToHub();
      renderHud();
    }
    try {
      const res = await fetchWithTimeout("/api/node/status", {}, 1800);
      if (!res.ok) return;
      const d = await res.json();
      if (typeof d.node_id !== "number") return;

      const seatKey = getSelectedSeatLabels().join(",");
      const changed =
        state.nodeId !== d.node_id ||
        state.faultMode !== d.fault_mode ||
        state.monitorUrl !== (d.monitor_url || "") ||
        state.nodeLabel !== (d.node_label || "") ||
        seatKey !== lastReportedSeatsKey;

      state.nodeId = d.node_id;
      state.nodeLabel = d.node_label || `Máy N${d.node_id}`;
      state.monitorUrl = d.monitor_url || "";
      state.faultMode = d.fault_mode || null;
      state.runId = d.run_id || null;
      state.clusterConnected = Boolean(d.cluster_connected);
      lastReportedSeatsKey = seatKey;

      const detectedHub = state.monitorUrl ? normalizeHubWsUrl(state.monitorUrl) : "";
      const shouldAutoAdoptHub =
        Boolean(detectedHub) &&
        ((!state.hubUrlUserEdited && !state.hubUrl) ||
          (state.wsStatus !== "CONNECTED" &&
            isLoopbackWsUrl(state.hubUrl) &&
            !isLoopbackWsUrl(detectedHub)));
      if (shouldAutoAdoptHub) {
        extLog("Auto-adopting LAN Hub from /api/node/status:", detectedHub);
        state.hubUrl = detectedHub;
        if (state.syncMode === "LAN" && state.wsStatus !== "CONNECTING") {
          connectLanHub(state.hubUrl);
        }
      }

      if (changed) {
        sendHelloToHub();
        renderHud();
      }
    } catch {
      /* ignore transient fetch error */
    }
  }

  let settingsLoaded = false;

  async function ensureSettingsLoaded() {
    if (settingsLoaded) return;
    settingsLoaded = true;
    try {
      const resp = await chrome.runtime.sendMessage({ type: "GET_SETTINGS" });
      if (resp && resp.ok && resp.settings) {
        const s = resp.settings;
        state.syncMode = s.syncMode || "LAN";
        if (s.hubUrl) {
          state.hubUrl = normalizeHubWsUrl(s.hubUrl);
          state.hubUrlUserEdited = true;
        }
        state.seatMode = s.seatMode || "SPECIFIED";
        state.seatLabels = Array.isArray(s.seatLabels) && s.seatLabels.length ? s.seatLabels : ["A05"];
        state.showtimeId = s.showtimeId ?? null;
        state.triggerMethod = s.triggerMethod || "DOM_CLICK";
        state.delayMs = Number.isFinite(s.delayMs) ? s.delayMs : 2500;
        if (s.perNodeOffsetMs) {
          state.perNodeOffsetMs = { ...state.perNodeOffsetMs, ...s.perNodeOffsetMs };
        }
      }
    } catch {
      /* ignore */
    }
  }

  async function detectRoleAndInit() {
    const title = document.title || "";
    const hasSeatGrid = Boolean(document.querySelector(".seat-grid"));
    const isMonitorPage =
      /Distributed Cinema.*(Monitor|Storage Gateway)/i.test(title) ||
      (/Monitor|Storage Gateway/i.test(title) && Boolean(document.querySelector(".shell"))) ||
      Boolean(document.querySelector(".shell .topo-wrap, .topo-wrap"));
    if (isMonitorPage) {
      state.role = "CONTROLLER";
      state.activated = true;
      state.hubUrl = normalizeHubWsUrl(window.location.origin);
    } else if (title.includes("Booking Client") || hasSeatGrid) {
      state.role = "NODE";
      state.activated = true;
    } else {
      // Lightweight probe only on localhost / LAN ports 8080..8095
      const port = Number(window.location.port || 0);
      if (port >= 8080 && port <= 8095) {
        try {
          const r = await fetchWithTimeout("/api/node/status", {}, 4000);
          if (r.ok) {
            const d = await r.json();
            if (typeof d.node_id === "number") {
              state.role = "NODE";
              state.activated = true;
              state.nodeId = d.node_id;
              state.nodeLabel = d.node_label || `Máy N${d.node_id}`;
              state.monitorUrl = d.monitor_url || "";
              state.faultMode = d.fault_mode || null;
              state.clusterConnected = Boolean(d.cluster_connected);
            }
          }
        } catch {
          /* ignore */
        }
      }
    }

    if (!state.activated) {
      return;
    }

    // Measure clock resolution & load saved settings ONLY after confirming Distributed Cinema
    getClockRes();
    await ensureSettingsLoaded();

    if (state.role === "NODE") {
      await pollNodeStatus();
      setInterval(pollNodeStatus, 2500);
    } else if (state.role === "CONTROLLER" && !state.hubUrl) {
      state.hubUrl = normalizeHubWsUrl(window.location.origin);
    }

    extLog("Initialized:", { role: state.role, nodeId: state.nodeId, syncMode: state.syncMode, hubUrl: state.hubUrl });
    mountHud();
    if (state.syncMode === "LAN" && state.hubUrl) {
      connectLanHub(state.hubUrl);
    }
  }

  // ==================== LAN WEBSOCKET & 25-SAMPLE CLOCK SYNC ====================

  function sendWs(obj) {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      try {
        state.ws.send(JSON.stringify(obj));
        return true;
      } catch {
        return false;
      }
    }
    return false;
  }

  function sendHelloToHub() {
    sendWs({
      type: "hello",
      client_id: CLIENT_ID,
      role: state.role,
      node_id: state.nodeId,
      node_label:
        state.nodeLabel ||
        (state.role === "CONTROLLER"
          ? "Monitor L5"
          : state.nodeId
          ? `Node ${state.nodeId}`
          : document.title.slice(0, 24)),
      page_url: window.location.origin + window.location.pathname,
      fault_mode: state.faultMode,
      clock_offset_ms: state.clockSync ? state.clockSync.offsetMs : null,
      rtt_min_ms: state.clockSync ? state.clockSync.minRttMs : null,
      jitter_ms: state.clockSync ? state.clockSync.jitterMs : null,
      clock_res_ms: getClockRes().medianStepMs,
      selected_seats: getSelectedSeatLabels(),
      ready: true,
    });
  }

  async function runClockCalibration(sampleCount = 25) {
    if (!state.ws || state.ws.readyState !== WebSocket.OPEN || state.calibrating) {
      return state.clockSync;
    }
    state.calibrating = true;
    renderHud();

    const samples = [];
    for (let i = 0; i < sampleCount; i += 1) {
      if (!state.ws || state.ws.readyState !== WebSocket.OPEN) break;
      const seq = i + 1;
      const sample = await new Promise((resolve) => {
        const timer = setTimeout(() => {
          if (state.pendingPong && state.pendingPong.seq === seq) {
            state.pendingPong = null;
          }
          resolve(null);
        }, 1200);
        const t0 = performance.now();
        state.pendingPong = {
          seq,
          t0,
          resolve: (pong) => {
            clearTimeout(timer);
            const t1 = performance.now();
            resolve({
              t0,
              t1,
              serverMs: Number(pong.server_mono_ms),
            });
          },
        };
        sendWs({ type: "ping", seq, t0 });
      });
      if (sample) samples.push(sample);
      // Tiny 6ms gap between pings prevents TCP coalescing / burst distortion
      await new Promise((r) => setTimeout(r, 6));
    }

    state.calibrating = false;
    const stats = PT.computeCristianOffset(samples);
    if (stats) {
      state.clockSync = {
        ...stats,
        syncedAtPerf: performance.now(),
      };
      sendHelloToHub();
    }
    renderHud();
    return state.clockSync;
  }

  function disconnectLanHub() {
    if (state.wsReconnectTimer) {
      clearTimeout(state.wsReconnectTimer);
      state.wsReconnectTimer = null;
    }
    if (state.recalibTimer) {
      clearInterval(state.recalibTimer);
      state.recalibTimer = null;
    }
    if (state.ws) {
      const old = state.ws;
      state.ws = null;
      try {
        old.onclose = null;
        old.onerror = null;
        old.onmessage = null;
        old.close();
      } catch {
        /* ignore */
      }
    }
    state.wsStatus = "DISCONNECTED";
    state.clockSync = null;
    state.lanPeers = [];
    renderHud();
  }

  function connectLanHub(rawUrl) {
    const wsUrl = normalizeHubWsUrl(rawUrl || state.hubUrl);
    if (!wsUrl) {
      state.wsStatus = "ERROR";
      state.wsError = "Địa chỉ Hub WS không hợp lệ";
      renderHud();
      return;
    }
    disconnectLanHub();
    state.hubUrl = wsUrl;
    state.wsStatus = "CONNECTING";
    state.wsError = "";
    renderHud();

    let ws;
    try {
      ws = new WebSocket(wsUrl);
    } catch (e) {
      state.wsStatus = "ERROR";
      state.wsError = String(e);
      renderHud();
      return;
    }
    state.ws = ws;

    ws.onopen = () => {
      if (state.ws !== ws) return;
      state.wsStatus = "CONNECTED";
      state.wsError = "";
      extLog("WebSocket connected to Hub:", wsUrl);
      sendHelloToHub();
      runClockCalibration(25).then((cs) => {
        if (cs) extLog(`Clock calibrated: offset=${cs.offsetMs.toFixed(3)}ms, minRTT=${cs.minRttMs.toFixed(2)}ms, jitter=±${cs.jitterMs.toFixed(2)}ms`);
      });
      // Periodic drift re-calibration every 20s when idle
      state.recalibTimer = setInterval(() => {
        if (!state.activeFire && state.wsStatus === "CONNECTED") {
          runClockCalibration(15);
        }
      }, 20000);
      renderHud();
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
          renderHud();
        }
        return;
      }

      if (msg.type === "select_seat") {
        if (shouldParticipate(msg.target_node_ids, msg.target_client_ids)) {
          selectSeatsInDom(msg.seat_labels || [], msg.showtime_id ?? null).then(() =>
            sendHelloToHub()
          );
        }
        return;
      }

      if (msg.type === "fire_command") {
        handleIncomingFireCommand(msg, "LAN");
        return;
      }

      if (msg.type === "prepare") {
        if (state.activeFire && state.activeFire.fireId === msg.fire_id) {
          state.activeFire.handle.prepareNow();
        }
        return;
      }

      if (msg.type === "wake") {
        if (state.activeFire && state.activeFire.fireId === msg.fire_id) {
          state.activeFire.handle.wakeNow();
        }
        return;
      }

      if (msg.type === "cancel_fire") {
        cancelActiveFire("Hủy từ điều khiển");
        return;
      }

      if (msg.type === "fire_report") {
        recordReport(msg);
      }
    };

    ws.onerror = () => {
      if (state.ws !== ws) return;
      state.wsStatus = "ERROR";
      state.wsError = "Không kết nối được Hub (:8090 hoặc :8095)";
      extLog("WebSocket error on:", wsUrl);
      renderHud();
    };

    ws.onclose = () => {
      if (state.ws !== ws) return;
      state.ws = null;
      if (state.recalibTimer) {
        clearInterval(state.recalibTimer);
        state.recalibTimer = null;
      }
      if (state.wsStatus !== "ERROR") {
        state.wsStatus = "DISCONNECTED";
      }
      renderHud();
      if (state.syncMode === "LAN" && state.hubUrl) {
        state.wsReconnectTimer = setTimeout(() => {
          if (state.syncMode === "LAN" && !state.ws) {
            connectLanHub(state.hubUrl);
          }
        }, 3500);
      }
    };
  }

  // ==================== PRECISION FIRE EXECUTION ====================

  function shouldParticipate(targetNodeIds, targetClientIds) {
    if (state.role === "CONTROLLER") return false;
    if (Array.isArray(targetClientIds) && targetClientIds.length > 0) {
      return targetClientIds.includes(CLIENT_ID);
    }
    if (!Array.isArray(targetNodeIds) || targetNodeIds.length === 0) return true;
    if (state.nodeId == null) return false;
    return targetNodeIds.includes(state.nodeId);
  }

  function cancelActiveFire(reasonText = "Đã hủy") {
    if (state.activeFire) {
      try {
        state.activeFire.handle.cancel(reasonText);
      } catch {
        /* ignore */
      }
      state.activeFire = null;
      showBanner("CANCEL", reasonText, "", "warn", 2500, {
        icon: "cancel",
        label: "HỦY",
        cls: "warn",
      });
      renderHud();
    }
  }

  function recordReport(rep) {
    if (!rep || !rep.fire_id) return;
    if (state.lastFireId !== rep.fire_id) {
      state.lastFireId = rep.fire_id;
      state.reportsByClient = {};
    }
    const key = rep.client_id || `node-${rep.node_id}`;
    state.reportsByClient[key] = {
      ...(state.reportsByClient[key] || {}),
      ...rep,
    };
    renderHud();
  }

  function emitFireReport(mode, report) {
    recordReport(report);
    if (mode === "LAN") {
      sendWs({ type: "fire_report", ...report });
    } else if (mode === "LOCAL_TABS") {
      chrome.runtime
        .sendMessage({ type: "LOCAL_FIRE_REPORT", report })
        .catch(() => {});
    }
  }

  async function prepareForFire(cmd) {
    const prep = {
      ok: true,
      button: null,
      prebuiltBody: null,
      clientRequestId: null,
      resolvedSeatLabels: [],
      showtimeId: cmd.showtime_id ?? getActiveShowtimeId(),
      error: null,
    };

    const labels =
      cmd.seat_mode === "CURRENT"
        ? getSelectedSeatLabels()
        : Array.isArray(cmd.seat_labels)
        ? cmd.seat_labels.map((s) => String(s).toUpperCase())
        : [];
    prep.resolvedSeatLabels = labels;

    if (state.role === "CUSTOM" || cmd.custom_selector) {
      prep.button = findBookingSubmitButton(cmd.custom_selector);
      if (!prep.button) {
        prep.ok = false;
        prep.error = "NO_CUSTOM_BUTTON";
      }
      return prep;
    }

    if (cmd.trigger_method === "DIRECT_API") {
      try {
        let stId = prep.showtimeId;
        if (!stId) {
          const rSt = await fetchWithTimeout("/api/showtimes", {}, 4000);
          if (rSt.ok) {
            const list = await rSt.json();
            if (Array.isArray(list) && list.length > 0) stId = list[0].id;
          }
        }
        prep.showtimeId = stId;
        if (!stId) {
          prep.ok = false;
          prep.error = "NO_SHOWTIME";
          return prep;
        }
        const rSeats = await fetchWithTimeout(`/api/showtimes/${stId}/seats`, {}, 4000);
        if (!rSeats.ok) {
          prep.ok = false;
          prep.error = `SEATS_HTTP_${rSeats.status}`;
          return prep;
        }
        const seats = await rSeats.json();
        const wanted = new Set(labels);
        const matched = seats
          .filter((s) => wanted.has(String(s.label).toUpperCase()))
          .sort((a, b) => a.seat_id - b.seat_id);
        if (matched.length === 0) {
          prep.ok = false;
          prep.error = "SEAT_NOT_FOUND";
          return prep;
        }
        const seatIds = matched.map((s) => s.seat_id);
        const custInput = document.getElementById("customer-name-input");
        const customerName =
          (custInput && custInput.value && custInput.value.trim()) ||
          state.nodeLabel ||
          `Guest N${state.nodeId ?? 1}`;
        const cid = safeUuid();
        prep.clientRequestId = cid;
        prep.seatIds = seatIds;
        prep.prebuiltBody = JSON.stringify({
          showtime_id: stId,
          seat_id: seatIds[0],
          seat_ids: seatIds,
          customer_name: customerName,
          client_request_id: cid,
        });
        return prep;
      } catch (e) {
        prep.ok = false;
        prep.error = `PREP_ERR_${String(e).slice(0, 32)}`;
        return prep;
      }
    }

    // DOM_CLICK mode: pre-select seats in DOM so submit button is enabled BEFORE spin window.
    // Also fallback to cmd.seat_labels if seat_mode === "CURRENT" but no seat is selected on this machine!
    const fallbackLabels = Array.isArray(cmd.seat_labels)
      ? cmd.seat_labels.map((s) => String(s).toUpperCase()).filter(Boolean)
      : [];
    const needSelect =
      (cmd.seat_mode !== "CURRENT" && labels.length > 0) ||
      (cmd.seat_mode === "CURRENT" && labels.length === 0 && fallbackLabels.length > 0);
    const toSelect = labels.length > 0 ? labels : fallbackLabels;

    if (needSelect && toSelect.length > 0) {
      prep.seatCheck = await selectSeatsInDom(toSelect, cmd.showtime_id ?? null);
      prep.resolvedSeatLabels = prep.seatCheck.selected || toSelect;
    }

    // Wait up to 250ms for React to re-render and enable submit button after selecting seat(s)
    const waitEnd = Date.now() + 250;
    while (Date.now() < waitEnd) {
      prep.button = findBookingSubmitButton(cmd.custom_selector);
      if (prep.button && !prep.button.disabled) break;
      await new Promise((r) => setTimeout(r, 25));
    }
    prep.button = findBookingSubmitButton(cmd.custom_selector);
    if (!prep.button) {
      prep.ok = false;
      prep.error = "NO_BUTTON";
    }
    return prep;
  }

  async function trackBookingOutcome(
    mode,
    baseReport,
    prevJobId,
    directRequestId,
    directFetchPromise,
    directMeta
  ) {
    let requestId = directRequestId || null;

    if (directFetchPromise) {
      try {
        const res = await directFetchPromise;
        const body = await res.json().catch(() => ({}));
        if (res.ok && body.request_id) {
          requestId = body.request_id;
          try {
            localStorage.setItem("dc_active_request_id", requestId);
          } catch {
            /* ignore */
          }
          try {
            const showtimeId = Number.isFinite(directMeta?.showtimeId)
              ? Number(directMeta.showtimeId)
              : null;
            const seatIds = Array.isArray(directMeta?.seatIds)
              ? directMeta.seatIds.map((id) => Number(id)).filter(Number.isFinite)
              : [];
            window.dispatchEvent(
              new CustomEvent("dc-extension-job", {
                detail: {
                  requestId: String(requestId),
                  showtimeId,
                  seatIds,
                },
              })
            );
          } catch {
            /* ignore */
          }
        } else {
          const finalRep = {
            ...baseReport,
            http_status: res.status,
            outcome: body.error || `HTTP_${res.status}`,
          };
          emitFireReport(mode, finalRep);
          showBanner(
            "DONE",
            finalRep.outcome,
            `Spin err ${PT.fmtSignedMs(baseReport.spin_error_ms)}`,
            "err",
            6000,
            { icon: "err", label: "LỖI", cls: "err" }
          );
          return;
        }
      } catch (e) {
        const finalRep = {
          ...baseReport,
          outcome: "FETCH_ERROR",
          error_code: String(e).slice(0, 48),
        };
        emitFireReport(mode, finalRep);
        showBanner(
          "DONE",
          finalRep.error_code || "FETCH_ERROR",
          `Spin err ${PT.fmtSignedMs(baseReport.spin_error_ms)}`,
          "err",
          6000,
          { icon: "err", label: "LỖI", cls: "err" }
        );
        return;
      }
    } else if (state.role === "NODE") {
      // Wait up to 4s for Booking UI's submitBooking() to store the new request_id (or appear in /api/node/status)
      const deadline = Date.now() + 4000;
      let loops = 0;
      while (Date.now() < deadline && !requestId) {
        const cur = localStorage.getItem("dc_active_request_id");
        if (cur && cur !== prevJobId) {
          requestId = cur;
          break;
        }
        loops += 1;
        if (loops % 10 === 0) {
          try {
            const sr = await fetchWithTimeout("/api/node/status", {}, 4000);
            if (sr.ok) {
              const sd = await sr.json();
              const activeRes = (sd.resources || []).find((x) => x.active_request_id && x.active_request_id !== prevJobId);
              if (activeRes) {
                requestId = activeRes.active_request_id;
                break;
              }
            }
          } catch {
            /* ignore */
          }
        }
        await new Promise((r) => setTimeout(r, 45));
      }
    }

    if (!requestId) {
      emitFireReport(mode, {
        ...baseReport,
        outcome: "KHONG_TAO_DUOC_JOB",
      });
      return;
    }

    const terminal = new Set([
      "SUCCESS",
      "SEAT_TAKEN",
      "FAILED",
      "PARTITION_BLOCKED",
      "SYNCING",
    ]);
    const pollEnd = Date.now() + 20000;
    let lastRec = null;
    let lastReportedKey = null;

    while (Date.now() < pollEnd) {
      try {
        const r = await fetchWithTimeout(`/api/booking-requests/${requestId}`, {}, 4000);
        if (r.ok) {
          const rec = await r.json();
          lastRec = rec;
          const repliesReceived = rec.replies_received ?? null;
          const reportKey = JSON.stringify([
            rec.status ?? null,
            repliesReceived,
            rec.request_ts ?? null,
            rec.error_code ?? null,
          ]);
          const isTerminal = terminal.has(rec.status);

          if (reportKey !== lastReportedKey || isTerminal) {
            lastReportedKey = reportKey;
            const partial = {
              ...baseReport,
              request_id: requestId,
              request_ts: rec.request_ts ?? null,
              replies_received: repliesReceived,
              epoch: rec.epoch ?? null,
              fencing_token: rec.fencing_token ?? null,
              outcome: rec.status,
              error_code: rec.error_code ?? null,
            };
            emitFireReport(mode, partial);
          }

          if (isTerminal) {
            const tone = rec.status === "SUCCESS" ? "ok" : "err";
            const badge =
              rec.status === "SUCCESS"
                ? { icon: "ok", label: "OK", cls: "ok" }
                : rec.status === "SEAT_TAKEN"
                ? { icon: "err", label: "TAKEN", cls: "err" }
                : { icon: "warn", label: "WARN", cls: "warn" };
            showBanner(
              "DONE",
              `${rec.status}${rec.request_ts != null ? ` (Lamport ts=${rec.request_ts})` : ""}`,
              `Spin err ${PT.fmtSignedMs(baseReport.spin_error_ms)} | N${state.nodeId ?? "?"}`,
              tone,
              8000,
              badge
            );
            return;
          }
        }
      } catch {
        /* retry */
      }
      await new Promise((r) => setTimeout(r, 150));
    }

    if (lastRec) {
      const timeoutKey = JSON.stringify([
        lastRec.status || "TIMEOUT",
        lastRec.replies_received ?? null,
        lastRec.request_ts ?? null,
        lastRec.error_code ?? "POLL_TIMEOUT",
      ]);
      if (timeoutKey !== lastReportedKey) {
        emitFireReport(mode, {
          ...baseReport,
          request_id: requestId,
          request_ts: lastRec.request_ts ?? null,
          replies_received: lastRec.replies_received ?? null,
          error_code: lastRec.error_code ?? "POLL_TIMEOUT",
          outcome: lastRec.status || "TIMEOUT",
        });
      }
    }
  }

  function handleIncomingFireCommand(cmd, mode) {
    if (!cmd || !cmd.fire_id) return;

    // Reset report table for this new fire on ALL clients (including Controller!)
    if (state.lastFireId !== cmd.fire_id) {
      state.lastFireId = cmd.fire_id;
      state.reportsByClient = {};
    }

    if (!shouldParticipate(cmd.target_node_ids, cmd.target_client_ids)) {
      // Controller watches countdown too without clicking!
      if (state.role === "CONTROLLER" && mode === "LAN" && state.clockSync) {
        const targetPerf = cmd.fire_at_server_ms - state.clockSync.offsetMs;
        const left = Math.max(0, targetPerf - performance.now());
        showBanner(
          "WATCH",
          `ĐÃ PHÁT LỆNH BẮN (${(left / 1000).toFixed(2)}s)`,
          `Ghế: ${(cmd.seat_labels || []).join(", ") || "Đang chọn"} | ${cmd.trigger_method}`,
          "info",
          Math.max(3000, left + 2500)
        );
      }
      renderHud();
      return;
    }

    if (state.activeFire) {
      cancelActiveFire("Ghi đè lệnh bắn mới");
    }

    const offsetsMap = cmd.per_node_offset_ms || {};
    const nodeKey = state.nodeId != null ? String(state.nodeId) : CLIENT_ID;
    const rawOffset =
      offsetsMap[nodeKey] ??
      offsetsMap[CLIENT_ID] ??
      (Number.isFinite(cmd.local_offset_ms) ? cmd.local_offset_ms : 0);
    const myOffsetMs = Number.isFinite(Number(rawOffset)) ? Number(rawOffset) : 0;

    let intendedTimelineMs;
    let targetPerfMs;

    if (mode === "LAN") {
      if (!state.clockSync) {
        showBanner(
          "ERR",
          "Chưa đồng bộ đồng hồ LAN!",
          "Bấm Sync đồng hồ rồi thử lại",
          "err",
          4000
        );
        return;
      }
      intendedTimelineMs = Number(cmd.fire_at_server_ms) + myOffsetMs;
      targetPerfMs = intendedTimelineMs - state.clockSync.offsetMs;
    } else {
      // LOCAL_TABS or STANDALONE: shared OS epoch clock (performance.timeOrigin + performance.now())
      intendedTimelineMs = Number(cmd.fire_at_epoch_ms) + myOffsetMs;
      targetPerfMs = intendedTimelineMs - performance.timeOrigin;
    }

    const fireId = cmd.fire_id;
    let preparedPromise = null;
    let preparedResult = null;

    const seatText =
      cmd.seat_mode === "CURRENT"
        ? getSelectedSeatLabels().join(", ") || "ghế đang chọn"
        : (cmd.seat_labels || []).join(", ") || "nút mục tiêu";

    const handle = PT.scheduleSpinWait(targetPerfMs, {
      spinLeadMs: 28,
      prepareLeadMs: 1300,
      onPrepare: () => {
        preparedPromise = prepareForFire(cmd).then((res) => {
          preparedResult = res;
          return res;
        });
      },
      onTick: (remMs) => {
        if (remMs <= 45) {
          showBanner(
            "SPIN",
            `SPIN 0.01ms...`,
            `N${state.nodeId ?? "?"} | Offset ${PT.fmtSignedMs(myOffsetMs, 2)}`,
            "spin"
          );
        } else {
          const timeLbl =
            remMs >= 60000
              ? `${String(Math.floor(remMs / 60000)).padStart(2, "0")}:${((remMs % 60000) / 1000).toFixed(1).padStart(4, "0")}`
              : `${(remMs / 1000).toFixed(3)} s`;
          const prefix = cmd.target_wall_time ? `${cmd.target_wall_time} | ` : "";
          showBanner(
            "ARMED",
            `${prefix}T-${timeLbl}`,
            `N${state.nodeId ?? "?"} | ${seatText} | Offset ${PT.fmtSignedMs(myOffsetMs, 2)}`,
            "warn"
          );
        }
      },
    });

    state.activeFire = {
      fireId,
      handle,
      intendedTimelineMs,
      myOffsetMs,
      seatLabels: cmd.seat_labels || [],
      mode,
    };
    renderHud();

    handle.promise
      .then(async (spinRes) => {
        // If prepareForFire() is still in flight (e.g. very short delay or slow DOM render), await it briefly!
        if (!preparedResult && preparedPromise) {
          try {
            await Promise.race([
              preparedPromise,
              new Promise((r) => setTimeout(r, 450)),
            ]);
          } catch {
            /* ignore */
          }
        } else if (!preparedResult && !preparedPromise) {
          try {
            preparedResult = await prepareForFire(cmd);
          } catch {
            /* ignore */
          }
        }

        // ===== HOT PATH: T = 0.000 ms (measured honestly AFTER prepareForFire completes) =====
        const prevJobId =
          state.role === "NODE"
            ? localStorage.getItem("dc_active_request_id")
            : null;
        let triggerStatus = "PENDING";
        let directFetchPromise = null;
        let directRequestId = null;
        let firePerfMs = performance.now();

        const prep = preparedResult;
        if (cmd.trigger_method === "DIRECT_API" && state.role === "NODE") {
          if (prep && prep.ok && prep.prebuiltBody) {
            directRequestId = prep.clientRequestId;
            firePerfMs = performance.now();
            directFetchPromise = fetchWithTimeout(
              "/api/bookings",
              {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: prep.prebuiltBody,
              },
              4000
            );
            extLog(`FIRE [${fireId}] DIRECT_API POST /api/bookings`, {
              seats: prep.resolvedSeatLabels,
              spinErrMs: spinRes.spinErrorMs,
              fireErrMs: firePerfMs - targetPerfMs,
            });
          } else {
            firePerfMs = performance.now();
            triggerStatus = prep?.error || "DIRECT_PREP_FAILED";
            extLog(`FIRE [${fireId}] DIRECT_API skipped:`, triggerStatus, prep);
          }
        } else {
          const btn =
            findBookingSubmitButton(cmd.custom_selector) || (prep && prep.button);
          if (!btn) {
            firePerfMs = performance.now();
            triggerStatus = "NO_BUTTON";
            extLog(`FIRE [${fireId}] DOM_CLICK failed: NO_BUTTON`);
          } else if (btn.disabled) {
            firePerfMs = performance.now();
            const unavail = prep?.seatCheck?.unavailable || [];
            const missing = prep?.seatCheck?.missing || [];
            const btnTitle = (btn.getAttribute("title") || "").trim();
            if (unavail.length > 0) {
              triggerStatus = `GHE_DA_BAN(${unavail.join(",")})`;
            } else if (missing.length > 0) {
              triggerStatus = `KHONG_CO_GHE(${missing.join(",")})`;
            } else if (getSelectedSeatLabels().length === 0) {
              triggerStatus = "CHUA_CHON_GHE";
            } else if (btnTitle && btnTitle !== "Gửi yêu cầu đặt vé") {
              triggerStatus = `BI_CHAN: ${btnTitle.slice(0, 32)}`;
            } else {
              triggerStatus = "BUTTON_DISABLED";
            }
            extLog(`FIRE [${fireId}] DOM_CLICK blocked (btn.disabled):`, triggerStatus, { btnText: btn.textContent?.trim(), btnTitle });
          } else {
            firePerfMs = performance.now();
            btn.click();
            triggerStatus = state.role === "NODE" ? "PENDING" : "CLICKED";
            extLog(`FIRE [${fireId}] DOM_CLICK -> btn.click()`, {
              btnText: btn.textContent?.trim(),
              seats: getSelectedSeatLabels(),
              spinErrMs: spinRes.spinErrorMs,
              fireErrMs: firePerfMs - targetPerfMs,
            });
          }
        }
        // ===== END HOT PATH =====

        const actualTimelineMs =
          mode === "LAN" && state.clockSync
            ? firePerfMs + state.clockSync.offsetMs
            : performance.timeOrigin + firePerfMs;
        const prepDelayMs = Math.max(0, firePerfMs - spinRes.actualPerfMs);
        const fireErrorMs = firePerfMs - targetPerfMs;

        state.activeFire = null;

        const report = {
          fire_id: fireId,
          client_id: CLIENT_ID,
          node_id: state.nodeId,
          node_label: state.nodeLabel || (state.nodeId ? `Node ${state.nodeId}` : "Tab"),
          fault_mode: state.faultMode,
          sync_mode: mode,
          trigger_method: cmd.trigger_method || "DOM_CLICK",
          seat_labels: prep?.resolvedSeatLabels?.length
            ? prep.resolvedSeatLabels
            : cmd.seat_labels || [],
          target_offset_ms: myOffsetMs,
          intended_server_ms: intendedTimelineMs,
          actual_fire_server_ms: actualTimelineMs,
          spin_error_ms: spinRes.spinErrorMs,
          fire_error_ms: fireErrorMs,
          prep_delay_ms: prepDelayMs,
          estimated_sub_tick_ms: spinRes.estimatedSubTickMs ?? null,
          clock_step_ms: spinRes.clockStepMs,
          used_sub_tick: spinRes.usedSubTick,
          rtt_min_ms: state.clockSync ? state.clockSync.minRttMs : 0,
          jitter_ms: state.clockSync ? state.clockSync.jitterMs : 0,
          request_id: directRequestId,
          request_ts: null,
          outcome: triggerStatus,
        };

        emitFireReport(mode, report);

        if (triggerStatus === "PENDING" || triggerStatus === "CLICKED") {
          showBanner(
            "FIRED",
            `ĐÃ NHẤN! (${PT.fmtSignedMs(fireErrorMs, 3)})`,
            triggerStatus === "CLICKED"
              ? `Đã click nút mục tiêu`
              : `Đang chờ kết quả RA từ Node ${state.nodeId ?? "?"}...`,
            "ok",
            6000
          );
          if (state.role === "NODE") {
            trackBookingOutcome(
              mode,
              report,
              prevJobId,
              directRequestId,
              directFetchPromise,
              {
                showtimeId: prep?.showtimeId ?? null,
                seatIds: prep?.seatIds ?? [],
              }
            );
          }
        } else {
          showBanner(
            "ERR",
            `Không bấm được: ${triggerStatus}`,
            `Kiểm tra ghế trống / nút đặt vé đang mở`,
            "err",
            5500
          );
        }
        renderHud();
      })
      .catch(() => {
        /* cancelled */
        state.activeFire = null;
        renderHud();
      });

    // Ensure prepare starts immediately if delay <= 5s (helps background tabs pre-select seats early!)
    if (targetPerfMs - performance.now() <= 5000) {
      handle.prepareNow();
    }
  }

  async function triggerScheduleFireFromHud() {
    const fireId = `f-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
    if (state.seatMode === "SPECIFIED" && (!state.seatLabels || state.seatLabels.length === 0)) {
      showBanner("ERR", "Chưa nhập mã ghế (vd: A05)", "", "err", 3000);
      extLog("HUD fire aborted: empty seatLabels");
      return;
    }
    const payload = {
      fire_id: fireId,
      delay_ms: state.delayMs,
      seat_labels: state.seatLabels,
      showtime_id: state.showtimeId,
      seat_mode: state.seatMode,
      trigger_method: state.triggerMethod,
      per_node_offset_ms: state.perNodeOffsetMs,
      custom_selector: state.customSelector || null,
    };

    extLog("HUD triggerScheduleFire:", state.syncMode, payload);

    if (state.syncMode === "LAN") {
      if (state.wsStatus !== "CONNECTED") {
        showBanner("ERR", "Chưa kết nối LAN Sync Hub", "Nhập IP Laptop 5 (:8090) rồi bấm Nối", "err", 3500);
        extLog("HUD LAN fire aborted: wsStatus =", state.wsStatus);
        return;
      }
      const ok = sendWs({ type: "schedule_fire", ...payload });
      if (!ok) {
        showBanner("ERR", "Gửi lệnh qua WebSocket thất bại", "", "err", 3000);
      } else {
        showBanner("ARMED", "Đã phát lệnh bắn tới LAN Hub...", `Ghế: ${state.seatLabels.join(", ")}`, "info", 2000);
      }
    } else if (state.syncMode === "LOCAL_TABS") {
      try {
        const resp = await chrome.runtime.sendMessage({
          type: "LOCAL_MULTI_TAB_FIRE",
          fireId,
          delayMs: state.delayMs,
          seatLabels: state.seatLabels,
          showtimeId: state.showtimeId,
          seatMode: state.seatMode,
          triggerMethod: state.triggerMethod,
          perNodeOffsetMs: state.perNodeOffsetMs,
          customSelector: state.customSelector || null,
        });
        extLog("HUD LOCAL_MULTI_TAB_FIRE response:", resp);
        if (!resp || !resp.ok) {
          showBanner(
            "ERR",
            "Không tìm thấy tab Booking nào!",
            resp?.error || "Hãy mở trang Booking rồi thử lại",
            "err",
            4000
          );
        }
      } catch (e) {
        extLog("HUD LOCAL_MULTI_TAB_FIRE error:", e);
        showBanner("ERR", "Lỗi gọi Extension Service Worker", String(e).slice(0, 60), "err", 4000);
      }
    } else {
      // STANDALONE wall-clock target
      let targetEpochMs;
      const rawTime = (state.standaloneTimeStr || "").trim();
      if (rawTime && /^\d{1,2}:\d{2}(:\d{2}(\.\d{1,3})?)?$/.test(rawTime)) {
        const parts = rawTime.split(":");
        const secParts = (parts[2] || "0").split(".");
        const d = new Date();
        d.setHours(
          Number(parts[0]),
          Number(parts[1]),
          Number(secParts[0]),
          secParts[1] ? Number(secParts[1].padEnd(3, "0")) : 0
        );
        targetEpochMs = d.getTime();
        if (targetEpochMs <= Date.now() - 12 * 3600 * 1000) {
          targetEpochMs += 24 * 3600 * 1000;
        }
        if (targetEpochMs <= Date.now() + 200) {
          showBanner("ERR", "Mốc giờ đã qua", "", "err", 3000);
          return;
        }
      } else {
        targetEpochMs = performance.timeOrigin + performance.now() + state.delayMs;
      }
      handleIncomingFireCommand(
        {
          ...payload,
          fire_at_epoch_ms: targetEpochMs,
          target_wall_time: rawTime || null,
          local_offset_ms: state.standaloneOffsetMs || 0,
        },
        "STANDALONE"
      );
    }
  }

  // ==================== CUSTOM ELEMENT PICKER ====================

  let pickerOverlay = null;
  function cssPathForElement(el) {
    if (!el || el.nodeType !== 1) return "";
    if (el.id) return `#${CSS.escape(el.id)}`;
    const parts = [];
    let cur = el;
    while (cur && cur.nodeType === 1 && parts.length < 5) {
      let seg = cur.tagName.toLowerCase();
      if (cur.id) {
        parts.unshift(`#${CSS.escape(cur.id)}`);
        break;
      }
      const cls = Array.from(cur.classList || [])
        .filter((c) => c && !c.startsWith("ra-sync"))
        .slice(0, 2);
      if (cls.length) seg += "." + cls.map((c) => CSS.escape(c)).join(".");
      const parent = cur.parentElement;
      if (parent) {
        const same = Array.from(parent.children).filter(
          (ch) => ch.tagName === cur.tagName
        );
        if (same.length > 1) {
          seg += `:nth-of-type(${same.indexOf(cur) + 1})`;
        }
      }
      parts.unshift(seg);
      cur = parent;
    }
    return parts.join(" > ");
  }

  function startElementPicker() {
    if (state.pickerActive) return;
    state.pickerActive = true;
    pickerOverlay = document.createElement("div");
    Object.assign(pickerOverlay.style, {
      position: "fixed",
      pointerEvents: "none",
      zIndex: "2147483646",
      border: "2px solid #111111",
      background: "rgba(17,17,17,0.08)",
      borderRadius: "4px",
      transition: "all 40ms linear",
    });
    document.body.appendChild(pickerOverlay);

    const onMove = (e) => {
      const el = document.elementFromPoint(e.clientX, e.clientY);
      if (!el || el.id === "ra-sync-ext-root") return;
      const r = el.getBoundingClientRect();
      pickerOverlay.style.left = `${r.left}px`;
      pickerOverlay.style.top = `${r.top}px`;
      pickerOverlay.style.width = `${r.width}px`;
      pickerOverlay.style.height = `${r.height}px`;
    };
    const cleanup = () => {
      state.pickerActive = false;
      window.removeEventListener("mousemove", onMove, true);
      window.removeEventListener("click", onClick, true);
      window.removeEventListener("keydown", onKey, true);
      if (pickerOverlay) {
        pickerOverlay.remove();
        pickerOverlay = null;
      }
      renderHud();
    };
    const onClick = (e) => {
      if (e.target && e.target.id === "ra-sync-ext-root") return;
      e.preventDefault();
      e.stopPropagation();
      state.customSelector = cssPathForElement(e.target);
      cleanup();
      showBanner("OK", "Đã chọn nút mục tiêu", state.customSelector, "ok", 3000);
    };
    const onKey = (e) => {
      if (e.key === "Escape") cleanup();
    };
    window.addEventListener("mousemove", onMove, true);
    window.addEventListener("click", onClick, true);
    window.addEventListener("keydown", onKey, true);
    renderHud();
  }

  // ==================== SHADOW-DOM FLOATING HUD ====================

  let shadowRoot = null;
  let hudEls = {};

  const BANNER_BADGE_ICONS = {
    ok: `<svg class="b-ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><polyline points="9 12 11.5 14.5 16 9.5"/></svg>`,
    err: `<svg class="b-ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="15" y1="9" x2="9" y2="15"/><line x1="9" y1="9" x2="15" y2="15"/></svg>`,
    cancel: `<svg class="b-ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="4.93" y1="4.93" x2="19.07" y2="19.07"/></svg>`,
    warn: `<svg class="b-ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>`,
  };

  function showBanner(phase, text, sub = "", tone = "info", autoHideMs = 0, badge = null) {
    state.bannerState = { phase, text, sub, tone, badge };
    if (state.bannerHideTimer) {
      clearTimeout(state.bannerHideTimer);
      state.bannerHideTimer = null;
    }
    if (autoHideMs > 0) {
      state.bannerHideTimer = setTimeout(() => {
        state.bannerState = null;
        renderBannerOnly();
      }, autoHideMs);
    }
    renderBannerOnly();
  }

  function renderBannerOnly() {
    if (!hudEls.banner) return;
    if (!state.bannerState) {
      hudEls.banner.classList.add("hidden");
      return;
    }
    const { text, sub, tone, badge } = state.bannerState;
    hudEls.banner.className = `banner tone-${tone}`;
    if (badge && badge.label) {
      const svg = BANNER_BADGE_ICONS[badge.icon] || BANNER_BADGE_ICONS.warn;
      const cls = ["ok", "err", "warn", "info"].includes(badge.cls) ? badge.cls : "info";
      hudEls.bannerMain.innerHTML = `<span class="banner-badge ${cls}">${svg}<span>${escapeHtml(badge.label)}</span></span><span>${escapeHtml(text)}</span>`;
    } else {
      hudEls.bannerMain.textContent = text;
    }
    hudEls.bannerSub.textContent = sub || "";
  }

  function ensureInterFontLoaded() {
    if (document.getElementById("ra-sync-inter-font")) return;
    try {
      const style = document.createElement("style");
      style.id = "ra-sync-inter-font";
      const vi = chrome.runtime.getURL("fonts/inter-vietnamese-wght-normal.woff2");
      const le = chrome.runtime.getURL("fonts/inter-latin-ext-wght-normal.woff2");
      const la = chrome.runtime.getURL("fonts/inter-latin-wght-normal.woff2");
      style.textContent = `
        @font-face {
          font-family: "Inter";
          font-style: normal;
          font-weight: 100 900;
          font-display: swap;
          src: url("${vi}") format("woff2");
          unicode-range: U+0102-0103, U+0110-0111, U+0128-0129, U+0168-0169, U+01A0-01A1, U+01AF-01B0, U+0300-0301, U+0303-0304, U+0308-0309, U+0323, U+0329, U+1EA0-1EF9, U+20AB;
        }
        @font-face {
          font-family: "Inter";
          font-style: normal;
          font-weight: 100 900;
          font-display: swap;
          src: url("${le}") format("woff2");
          unicode-range: U+0100-02BA, U+02BD-02C5, U+02C7-02CC, U+02CE-02D7, U+02DD-02FF, U+0304, U+0308, U+0329, U+1D00-1DBF, U+1E00-1E9F, U+1EF2-1EFF, U+2020, U+20A0-20AB, U+20AD-20C0, U+2113, U+2C60-2C7F, U+A720-A7FF;
        }
        @font-face {
          font-family: "Inter";
          font-style: normal;
          font-weight: 100 900;
          font-display: swap;
          src: url("${la}") format("woff2");
          unicode-range: U+0000-00FF, U+0131, U+0152-0153, U+02BB-02BC, U+02C6, U+02DA, U+02DC, U+0304, U+0308, U+0329, U+2000-206F, U+20AC, U+2122, U+2191, U+2193, U+2212, U+2215, U+FEFF, U+FFFD;
        }
      `;
      (document.head || document.documentElement).appendChild(style);
    } catch {
      /* ignore if runtime URL unavailable */
    }
  }

  function mountHud() {
    if (state.hudMounted) return;
    state.hudMounted = true;
    ensureInterFontLoaded();

    const host = document.createElement("div");
    host.id = "ra-sync-ext-root";
    host.style.cssText = "position:fixed;inset:0;pointer-events:none;z-index:2147483645;";
    document.body.appendChild(host);

    shadowRoot = host.attachShadow({ mode: "open" });
    shadowRoot.innerHTML = `
      <style>
        * { box-sizing: border-box; font-family: "Inter", system-ui, -apple-system, "Segoe UI", sans-serif; }
        .mono { font-family: "Inter", system-ui, -apple-system, "Segoe UI", sans-serif; font-variant-numeric: tabular-nums; }
        .hidden { display: none !important; }
        .ic { width: 13px; height: 13px; flex-shrink: 0; }

        .banner {
          position: fixed; top: 14px; left: 50%; transform: translateX(-50%);
          pointer-events: auto; padding: 9px 18px; border-radius: 10px;
          background: #ffffff; color: #111111;
          border: 1.5px solid #111111; box-shadow: 0 8px 24px rgba(0,0,0,0.12);
          text-align: center; min-width: 240px;
        }
        .banner.tone-warn { border-color: #a16207; }
        .banner.tone-spin { border-color: #111111; background: #111111; color: #ffffff; }
        .banner.tone-spin .banner-sub { color: #d4d4d8; }
        .banner.tone-ok { border-color: #15803d; }
        .banner.tone-err { border-color: #b91c1c; }
        .banner-main { font-size: 16px; font-weight: 700; display: inline-flex; align-items: center; justify-content: center; gap: 7px; flex-wrap: wrap; }
        .banner-badge {
          display: inline-flex; align-items: center; gap: 4px;
          padding: 2px 7px; border-radius: 999px; font-size: 11px; font-weight: 700;
          border: 1px solid currentColor; line-height: 1.2; flex-shrink: 0;
        }
        .banner-badge.ok { color: #15803d; background: #f0fdf4; border-color: #86efac; }
        .banner-badge.err { color: #b91c1c; background: #fef2f2; border-color: #fca5a5; }
        .banner-badge.warn { color: #a16207; background: #fefce8; border-color: #fde047; }
        .banner-badge.info { color: #1d4ed8; background: #eff6ff; border-color: #93c5fd; }
        .b-ic { width: 12px; height: 12px; flex-shrink: 0; }
        .banner-sub { font-size: 11px; color: #52525b; margin-top: 2px; }

        .pill {
          position: fixed; left: 14px; top: 56px; pointer-events: auto;
          display: inline-flex; align-items: center; gap: 6px; cursor: grab;
          padding: 6px 11px 6px 8px; border-radius: 999px;
          background: #ffffff; color: #111111;
          border: 1px solid #111111; font-size: 12px; font-weight: 600;
          box-shadow: 0 4px 14px rgba(0,0,0,0.12);
          user-select: none; touch-action: none;
        }
        .pill:hover { background: #f4f4f5; }
        .pill.dragging { cursor: grabbing; box-shadow: 0 8px 22px rgba(0,0,0,0.2); }
        .grip { color: #71717a; display: inline-flex; align-items: center; }
        .dot { width: 7px; height: 7px; border-radius: 50%; display: inline-block; background: #a1a1aa; }
        .dot.ok { background: #15803d; }
        .dot.warn { background: #a16207; }
        .dot.err { background: #b91c1c; }

        .panel {
          position: fixed; left: 14px; top: 96px; width: 350px; max-height: calc(100vh - 24px);
          overflow-y: auto; pointer-events: auto;
          background: #ffffff; color: #111111;
          border: 1px solid #d4d4d8; border-radius: 10px; padding: 11px;
          box-shadow: 0 12px 32px rgba(0,0,0,0.14); font-size: 12px;
          display: flex; flex-direction: column; gap: 8px;
        }
        .hdr { display: flex; justify-content: space-between; align-items: center; gap: 6px; cursor: grab; user-select: none; touch-action: none; }
        .hdr.dragging { cursor: grabbing; }
        .title { font-weight: 700; font-size: 13px; color: #111111; display: inline-flex; align-items: center; gap: 5px; }
        .row { display: flex; gap: 6px; align-items: center; }
        .grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 6px; }
        .grid4 { display: grid; grid-template-columns: repeat(4, 1fr); gap: 5px; }
        .tabs { display: grid; grid-template-columns: repeat(3, 1fr); gap: 3px; background: #f4f4f5; padding: 3px; border-radius: 7px; border: 1px solid #e4e4e7; }
        .tab {
          border: none; background: transparent; color: #52525b; font-size: 11px;
          font-weight: 600; padding: 5px 4px; border-radius: 5px; cursor: pointer;
        }
        .tab.active { background: #111111; color: #ffffff; }
        .box { background: #fafafa; border: 1px solid #e4e4e7; border-radius: 8px; padding: 8px; display: flex; flex-direction: column; gap: 6px; }
        .lbl { font-size: 11px; font-weight: 600; color: #3f3f46; }
        input, select {
          width: 100%; background: #ffffff; color: #111111; border: 1px solid #d4d4d8;
          border-radius: 6px; padding: 5px 7px; font-size: 11.5px; outline: none;
        }
        input:focus, select:focus { border-color: #111111; }
        input:disabled { background: #f4f4f5; color: #71717a; cursor: not-allowed; }
        input:invalid { border-color: #b91c1c; }
        button.b {
          display: inline-flex; align-items: center; justify-content: center; gap: 4px;
          border: 1px solid #d4d4d8; background: #ffffff; color: #111111;
          border-radius: 6px; padding: 5px 8px; font-size: 11px; font-weight: 600;
          cursor: pointer; white-space: nowrap;
        }
        button.b:hover { background: #f4f4f5; border-color: #a1a1aa; }
        button.b.primary { background: #111111; border-color: #111111; color: #ffffff; }
        button.b.primary:hover { background: #27272a; }
        button.b.fire { background: #111111; border-color: #111111; color: #ffffff; font-size: 12px; padding: 7px 12px; }
        button.b.fire:hover { background: #27272a; }
        button.b.xs { padding: 3px 6px; font-size: 10.5px; }
        .chip {
          display: inline-flex; align-items: center; padding: 2px 7px;
          border-radius: 999px; font-size: 10.5px; background: #ffffff; border: 1px solid #d4d4d8; color: #3f3f46;
        }
        .chip.ok { border-color: #15803d; color: #15803d; }
        .chip.warn { border-color: #a16207; color: #a16207; }
        .chip.err { border-color: #b91c1c; color: #b91c1c; }
        .peers-list { display: flex; flex-wrap: wrap; gap: 4px; }
        .err-msg { color: #b91c1c; font-size: 11px; }
        .stats-bar { font-size: 10.5px; color: #52525b; }
        table.rep { width: 100%; border-collapse: collapse; font-size: 10.5px; }
        table.rep th, table.rep td { padding: 3px 4px; border-bottom: 1px solid #e4e4e7; text-align: left; }
        table.rep th { color: #52525b; font-weight: 600; }
      </style>

      <div id="banner" class="banner hidden">
        <div id="banner-main" class="banner-main mono"></div>
        <div id="banner-sub" class="banner-sub mono"></div>
      </div>

      <button id="pill" type="button" class="pill mono" title="Kéo để di chuyển — bấm để mở bảng">
        <span class="grip" aria-hidden="true">
          <svg width="10" height="14" viewBox="0 0 10 14" fill="currentColor"><circle cx="2.5" cy="2.5" r="1.1"/><circle cx="7.5" cy="2.5" r="1.1"/><circle cx="2.5" cy="7" r="1.1"/><circle cx="7.5" cy="7" r="1.1"/><circle cx="2.5" cy="11.5" r="1.1"/><circle cx="7.5" cy="11.5" r="1.1"/></svg>
        </span>
        <span id="pill-dot" class="dot"></span>
        <span id="pill-text">RA Sync</span>
      </button>

      <div id="panel" class="panel hidden">
        <div id="panel-hdr" class="hdr" title="Kéo để di chuyển bảng">
          <div class="title">
            <span class="grip" aria-hidden="true">
              <svg width="10" height="14" viewBox="0 0 10 14" fill="currentColor"><circle cx="2.5" cy="2.5" r="1.1"/><circle cx="7.5" cy="2.5" r="1.1"/><circle cx="2.5" cy="7" r="1.1"/><circle cx="7.5" cy="7" r="1.1"/><circle cx="2.5" cy="11.5" r="1.1"/><circle cx="7.5" cy="11.5" r="1.1"/></svg>
            </span>
            RA Sync 0.01ms
          </div>
          <div class="row">
            <button id="btn-open-ctrl" type="button" class="b xs">
              <svg class="ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>
              Mở lớn
            </button>
            <button id="btn-close" type="button" class="b xs" aria-label="Đóng">
              <svg class="ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
            </button>
          </div>
        </div>

        <div class="tabs">
          <button id="tab-lan" type="button" class="tab">LAN</button>
          <button id="tab-local" type="button" class="tab">Multi-Tab</button>
          <button id="tab-stand" type="button" class="tab">Hẹn giờ</button>
        </div>

        <div id="sec-lan" class="box">
          <div class="row" style="justify-content:space-between;">
            <span class="lbl">Hub URL</span>
            <span id="lan-badge" class="chip mono">—</span>
          </div>
          <div class="row">
            <input id="in-hub" class="mono" type="url" inputmode="url" spellcheck="false" placeholder="ws://192.168.1.x:8090/ws/sync" />
            <button id="btn-conn" type="button" class="b primary">Nối</button>
            <button id="btn-calib" type="button" class="b" title="Sync RTT (25 mẫu)">
              <svg class="ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><polyline points="23 4 23 10 17 10"/><path d="M20.49 15a9 9 0 1 1-2.12-9.36L23 10"/></svg>
            </button>
          </div>
          <div id="lan-err" class="err-msg hidden"></div>
          <div id="clock-stats" class="stats-bar mono"></div>
          <div class="lbl">Máy (<span id="peer-count">0</span>)</div>
          <div id="peers-list" class="peers-list mono"></div>
        </div>

        <div id="sec-local" class="box hidden">
          <div class="row" style="justify-content:space-between;">
            <span class="lbl">Tab cục bộ</span>
            <button id="btn-scan-tabs" type="button" class="b xs">Quét</button>
          </div>
          <div id="local-tabs-list" class="peers-list mono"></div>
        </div>

        <div id="sec-stand" class="box hidden">
          <div class="grid2">
            <div>
              <div class="lbl">Mốc giờ</div>
              <input id="in-stand-time" class="mono" type="time" step="0.001" />
            </div>
            <div>
              <div class="lbl">Offset (ms)</div>
              <input id="in-stand-off" class="mono" type="text" inputmode="decimal" pattern="^-?[0-9]+(\.[0-9]+)?$" spellcheck="false" autocomplete="off" value="0.00" />
            </div>
          </div>
          <div class="row">
            <button id="btn-round-min" type="button" class="b xs">Phút tới</button>
            <button id="btn-round-10s" type="button" class="b xs">+10s</button>
          </div>
        </div>

        <div class="box">
          <div class="grid2">
            <div>
              <div class="lbl">Ghế</div>
              <input id="in-seats" class="mono" type="text" list="hud-seat-list" pattern="^[A-Za-z][0-9]{1,2}(\s*,\s*[A-Za-z][0-9]{1,2})*$" spellcheck="false" placeholder="A05" />
              <datalist id="hud-seat-list"></datalist>
            </div>
            <div>
              <div class="lbl">Nguồn ghế</div>
              <select id="sel-seat-mode">
                <option value="SPECIFIED">Chỉ định</option>
                <option value="CURRENT">Đang chọn</option>
              </select>
            </div>
          </div>
          <div class="grid2">
            <div>
              <div class="lbl">Kích hoạt</div>
              <select id="sel-method">
                <option value="DOM_CLICK">DOM Click</option>
                <option value="DIRECT_API">Direct API</option>
              </select>
            </div>
            <div>
              <div class="lbl">Đếm ngược (ms)</div>
              <input id="in-delay" class="mono" type="text" inputmode="numeric" pattern="^[0-9]+$" spellcheck="false" autocomplete="off" value="2500" />
            </div>
          </div>

          <div class="row" style="justify-content:space-between;">
            <span class="lbl">Độ lệch (ms)</span>
            <div class="row" style="gap:3px;">
              <button id="pre-0" type="button" class="b xs">0.00</button>
              <button id="pre-001" type="button" class="b xs">+0.01</button>
              <button id="pre-005" type="button" class="b xs">+0.05</button>
              <button id="pre-01" type="button" class="b xs">+0.10</button>
            </div>
          </div>
          <div class="grid4">
            <div><span class="lbl">N1</span><input id="off-1" class="mono" type="text" inputmode="decimal" pattern="^-?[0-9]+(\.[0-9]+)?$" spellcheck="false" autocomplete="off" value="0.00" /></div>
            <div><span class="lbl">N2</span><input id="off-2" class="mono" type="text" inputmode="decimal" pattern="^-?[0-9]+(\.[0-9]+)?$" spellcheck="false" autocomplete="off" value="0.00" /></div>
            <div><span class="lbl">N3</span><input id="off-3" class="mono" type="text" inputmode="decimal" pattern="^-?[0-9]+(\.[0-9]+)?$" spellcheck="false" autocomplete="off" value="0.00" /></div>
            <div><span class="lbl">N4</span><input id="off-4" class="mono" type="text" inputmode="decimal" pattern="^-?[0-9]+(\.[0-9]+)?$" spellcheck="false" autocomplete="off" value="0.00" /></div>
          </div>

          <div class="row" style="justify-content:space-between;">
            <button id="btn-pick" type="button" class="b xs">
              <svg class="ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="8"/><line x1="12" y1="2" x2="12" y2="6"/><line x1="12" y1="18" x2="12" y2="22"/><line x1="2" y1="12" x2="6" y2="12"/><line x1="18" y1="12" x2="22" y2="12"/></svg>
              Chọn nút
            </button>
            <span id="pick-info" class="mono" style="font-size:10px;color:#52525b;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:210px;">Nút Đặt vé</span>
          </div>
        </div>

        <div class="row">
          <button id="btn-fire" type="button" class="b fire" style="flex:1;">
            <svg class="ic" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="5 3 19 12 5 21 5 3"/></svg>
            Bắn đồng thời
          </button>
          <button id="btn-cancel" type="button" class="b">Hủy</button>
        </div>

        <div id="rep-box" class="box hidden">
          <div class="row" style="justify-content:space-between;">
            <span class="lbl">Kết quả</span>
            <span id="rep-spread" class="chip mono"></span>
          </div>
          <table class="rep mono">
            <thead><tr><th>Node</th><th>Δt</th><th>Spin</th><th>ts</th><th>KQ</th></tr></thead>
            <tbody id="rep-body"></tbody>
          </table>
        </div>
      </div>
    `;

    const $ = (id) => shadowRoot.getElementById(id);
    hudEls = {
      banner: $("banner"),
      bannerMain: $("banner-main"),
      bannerSub: $("banner-sub"),
      pill: $("pill"),
      pillDot: $("pill-dot"),
      pillText: $("pill-text"),
      panel: $("panel"),
      tabLan: $("tab-lan"),
      tabLocal: $("tab-local"),
      tabStand: $("tab-stand"),
      secLan: $("sec-lan"),
      secLocal: $("sec-local"),
      secStand: $("sec-stand"),
      lanBadge: $("lan-badge"),
      inHub: $("in-hub"),
      lanErr: $("lan-err"),
      clockStats: $("clock-stats"),
      peerCount: $("peer-count"),
      peersList: $("peers-list"),
      localTabsList: $("local-tabs-list"),
      inStandTime: $("in-stand-time"),
      inStandOff: $("in-stand-off"),
      inSeats: $("in-seats"),
      selSeatMode: $("sel-seat-mode"),
      selMethod: $("sel-method"),
      inDelay: $("in-delay"),
      off1: $("off-1"),
      off2: $("off-2"),
      off3: $("off-3"),
      off4: $("off-4"),
      pickInfo: $("pick-info"),
      repBox: $("rep-box"),
      repSpread: $("rep-spread"),
      repBody: $("rep-body"),
    };

    // Draggable Pill + Smart-Positioned Draggable Panel
    const PILL_POS_KEY = "ra_sync_pill_pos_v1";
    const clampPos = (el, left, top) => {
      const rect = el.getBoundingClientRect();
      const w = rect.width || el.offsetWidth || 120;
      const h = rect.height || el.offsetHeight || 32;
      const maxL = Math.max(8, window.innerWidth - w - 8);
      const maxT = Math.max(8, window.innerHeight - h - 8);
      return {
        left: Math.round(Math.max(8, Math.min(maxL, left))),
        top: Math.round(Math.max(8, Math.min(maxT, top))),
      };
    };

    const setElPos = (el, left, top) => {
      const p = clampPos(el, left, top);
      el.style.left = `${p.left}px`;
      el.style.top = `${p.top}px`;
      return p;
    };

    const positionPanelNearPill = () => {
      if (hudEls.panel.classList.contains("hidden")) return;
      const pRect = hudEls.pill.getBoundingClientRect();
      const panelW = hudEls.panel.offsetWidth || 350;
      const panelH = hudEls.panel.offsetHeight || 420;
      const preferLeft = pRect.right - panelW;
      const spaceBelow = window.innerHeight - pRect.bottom - 12;
      const spaceAbove = pRect.top - 12;
      const preferTop =
        spaceBelow >= Math.min(panelH, 280) || spaceBelow >= spaceAbove
          ? pRect.bottom + 8
          : pRect.top - panelH - 8;
      setElPos(hudEls.panel, preferLeft, preferTop);
    };
    hudEls.positionPanelNearPill = positionPanelNearPill;

    // Restore saved pill position or place top-right below Booking header (never blocks footer buttons)
    const initPillPosition = () => {
      let saved = null;
      try {
        saved = JSON.parse(localStorage.getItem(PILL_POS_KEY) || "null");
      } catch {
        saved = null;
      }
      if (saved && Number.isFinite(saved.left) && Number.isFinite(saved.top)) {
        setElPos(hudEls.pill, saved.left, saved.top);
      } else {
        const w = hudEls.pill.offsetWidth || 140;
        setElPos(hudEls.pill, window.innerWidth - w - 14, 56);
      }
    };
    requestAnimationFrame(initPillPosition);

    let suppressPillClick = false;
    let pillDrag = null;
    hudEls.pill.addEventListener("pointerdown", (e) => {
      if (e.button !== 0) return;
      const rect = hudEls.pill.getBoundingClientRect();
      pillDrag = {
        pointerId: e.pointerId,
        startX: e.clientX,
        startY: e.clientY,
        origLeft: rect.left,
        origTop: rect.top,
        moved: false,
      };
      try {
        hudEls.pill.setPointerCapture(e.pointerId);
      } catch {
        /* ignore */
      }
    });
    hudEls.pill.addEventListener("pointermove", (e) => {
      if (!pillDrag || e.pointerId !== pillDrag.pointerId) return;
      const dx = e.clientX - pillDrag.startX;
      const dy = e.clientY - pillDrag.startY;
      if (!pillDrag.moved && Math.hypot(dx, dy) > 4) {
        pillDrag.moved = true;
        hudEls.pill.classList.add("dragging");
      }
      if (pillDrag.moved) {
        setElPos(hudEls.pill, pillDrag.origLeft + dx, pillDrag.origTop + dy);
      }
    });
    const finishPillDrag = (e) => {
      if (!pillDrag || e.pointerId !== pillDrag.pointerId) return;
      const wasMoved = pillDrag.moved;
      pillDrag = null;
      hudEls.pill.classList.remove("dragging");
      try {
        hudEls.pill.releasePointerCapture(e.pointerId);
      } catch {
        /* ignore */
      }
      if (wasMoved) {
        suppressPillClick = true;
        setTimeout(() => {
          suppressPillClick = false;
        }, 0);
        const rect = hudEls.pill.getBoundingClientRect();
        try {
          localStorage.setItem(
            PILL_POS_KEY,
            JSON.stringify({ left: Math.round(rect.left), top: Math.round(rect.top) })
          );
        } catch {
          /* ignore */
        }
        if (state.panelOpen) positionPanelNearPill();
      }
    };
    hudEls.pill.addEventListener("pointerup", finishPillDrag);
    hudEls.pill.addEventListener("pointercancel", finishPillDrag);

    // Drag panel by header bar
    const panelHdr = $("panel-hdr");
    let panelDrag = null;
    panelHdr.addEventListener("pointerdown", (e) => {
      if (e.button !== 0 || e.target.closest("button")) return;
      const rect = hudEls.panel.getBoundingClientRect();
      panelDrag = {
        pointerId: e.pointerId,
        startX: e.clientX,
        startY: e.clientY,
        origLeft: rect.left,
        origTop: rect.top,
      };
      panelHdr.classList.add("dragging");
      try {
        panelHdr.setPointerCapture(e.pointerId);
      } catch {
        /* ignore */
      }
    });
    panelHdr.addEventListener("pointermove", (e) => {
      if (!panelDrag || e.pointerId !== panelDrag.pointerId) return;
      setElPos(
        hudEls.panel,
        panelDrag.origLeft + (e.clientX - panelDrag.startX),
        panelDrag.origTop + (e.clientY - panelDrag.startY)
      );
    });
    const finishPanelDrag = (e) => {
      if (!panelDrag || e.pointerId !== panelDrag.pointerId) return;
      panelDrag = null;
      panelHdr.classList.remove("dragging");
      try {
        panelHdr.releasePointerCapture(e.pointerId);
      } catch {
        /* ignore */
      }
    };
    panelHdr.addEventListener("pointerup", finishPanelDrag);
    panelHdr.addEventListener("pointercancel", finishPanelDrag);

    window.addEventListener("resize", () => {
      const pRect = hudEls.pill.getBoundingClientRect();
      setElPos(hudEls.pill, pRect.left, pRect.top);
      if (state.panelOpen) {
        const pnl = hudEls.panel.getBoundingClientRect();
        setElPos(hudEls.panel, pnl.left, pnl.top);
      }
    });

    // Event bindings (strict MV3 — zero inline handlers)
    hudEls.pill.addEventListener("click", () => {
      if (suppressPillClick) return;
      state.panelOpen = !state.panelOpen;
      if (state.panelOpen && state.syncMode === "LOCAL_TABS") {
        refreshLocalTabs();
      }
      renderHud();
      if (state.panelOpen) {
        requestAnimationFrame(positionPanelNearPill);
      }
    });
    $("btn-close").addEventListener("click", () => {
      state.panelOpen = false;
      renderHud();
    });
    $("btn-open-ctrl").addEventListener("click", () => {
      chrome.runtime.sendMessage({ type: "OPEN_CONTROLLER" });
    });

    const switchMode = (m) => {
      state.syncMode = m;
      persistSettings();
      if (m === "LAN" && state.hubUrl && state.wsStatus !== "CONNECTED") {
        connectLanHub(state.hubUrl);
      } else if (m === "LOCAL_TABS") {
        refreshLocalTabs();
      }
      renderHud();
    };
    hudEls.tabLan.addEventListener("click", () => switchMode("LAN"));
    hudEls.tabLocal.addEventListener("click", () => switchMode("LOCAL_TABS"));
    hudEls.tabStand.addEventListener("click", () => switchMode("STANDALONE"));

    hudEls.inHub.addEventListener("input", () => {
      state.hubUrlUserEdited = true;
      state.hubUrl = hudEls.inHub.value.trim();
    });
    $("btn-conn").addEventListener("click", () => {
      state.hubUrlUserEdited = true;
      const u = normalizeHubWsUrl(hudEls.inHub.value);
      state.hubUrl = u;
      persistSettings();
      connectLanHub(u);
    });
    $("btn-calib").addEventListener("click", () => runClockCalibration(25));
    $("btn-scan-tabs").addEventListener("click", refreshLocalTabs);

    const setHudStandTime = (epochMs) => {
      const target = new Date(epochMs);
      const hh = String(target.getHours()).padStart(2, "0");
      const mm = String(target.getMinutes()).padStart(2, "0");
      const ss = String(target.getSeconds()).padStart(2, "0");
      state.standaloneTimeStr = `${hh}:${mm}:${ss}.000`;
      hudEls.inStandTime.value = state.standaloneTimeStr;
    };
    $("btn-round-min").addEventListener("click", () => {
      setHudStandTime(Math.ceil((Date.now() + 5000) / 60000) * 60000);
    });
    $("btn-round-10s").addEventListener("click", () => {
      setHudStandTime(Math.ceil((Date.now() + 10000) / 1000) * 1000);
    });
    setHudStandTime(Math.ceil((Date.now() + 5000) / 60000) * 60000);
    hudEls.inStandTime.addEventListener("input", () => {
      state.standaloneTimeStr = hudEls.inStandTime.value.trim();
    });
    PT.bindStrictNumberInput(hudEls.inStandOff, {
      allowDecimal: true,
      allowNegative: true,
      min: -5000,
      max: 5000,
      step: 0.01,
      decimals: 2,
      fallback: 0,
      onCommit: (v) => {
        state.standaloneOffsetMs = v;
      },
    });

    // Populate seat datalist for HUD seat input
    const seatDl = $("hud-seat-list");
    if (seatDl) {
      const opts = [];
      for (const r of ["A", "B", "C", "D", "E"]) {
        for (let c = 1; c <= 8; c += 1) {
          opts.push(`<option value="${r}${String(c).padStart(2, "0")}"></option>`);
        }
      }
      seatDl.innerHTML = opts.join("");
    }

    hudEls.inSeats.addEventListener("input", () => {
      hudEls.inSeats.value = hudEls.inSeats.value.toUpperCase().replace(/[^A-Z0-9,\s]/g, "");
    });
    hudEls.inSeats.addEventListener("change", () => {
      state.seatLabels = parseSeatLabels(hudEls.inSeats.value);
      persistSettings();
    });
    hudEls.selSeatMode.addEventListener("change", () => {
      state.seatMode = hudEls.selSeatMode.value;
      hudEls.inSeats.disabled = state.seatMode === "CURRENT";
      persistSettings();
    });
    hudEls.selMethod.addEventListener("change", () => {
      state.triggerMethod = hudEls.selMethod.value;
      persistSettings();
    });
    PT.bindStrictNumberInput(hudEls.inDelay, {
      allowDecimal: false,
      allowNegative: false,
      min: 300,
      max: 60000,
      step: 100,
      decimals: 0,
      fallback: 2500,
      onCommit: (v) => {
        state.delayMs = v;
        persistSettings();
      },
    });

    const applyPreset = (step) => {
      state.perNodeOffsetMs = {
        "1": 0,
        "2": Number((step * 1).toFixed(2)),
        "3": Number((step * 2).toFixed(2)),
        "4": Number((step * 3).toFixed(2)),
      };
      persistSettings();
      renderHud();
    };
    $("pre-0").addEventListener("click", () => applyPreset(0));
    $("pre-001").addEventListener("click", () => applyPreset(0.01));
    $("pre-005").addEventListener("click", () => applyPreset(0.05));
    $("pre-01").addEventListener("click", () => applyPreset(0.1));

    for (const n of ["1", "2", "3", "4"]) {
      PT.bindStrictNumberInput(hudEls[`off${n}`], {
        allowDecimal: true,
        allowNegative: true,
        min: -5000,
        max: 5000,
        step: 0.01,
        decimals: 2,
        fallback: 0,
        onCommit: (v) => {
          state.perNodeOffsetMs[n] = v;
          persistSettings();
        },
      });
    }

    $("btn-pick").addEventListener("click", () => {
      state.panelOpen = false;
      renderHud();
      startElementPicker();
    });
    $("btn-fire").addEventListener("click", triggerScheduleFireFromHud);
    $("btn-cancel").addEventListener("click", () => {
      if (state.syncMode === "LAN") {
        sendWs({ type: "cancel_fire", fire_id: state.activeFire?.fireId ?? null });
      } else if (state.syncMode === "LOCAL_TABS") {
        chrome.runtime.sendMessage({ type: "LOCAL_CANCEL_FIRE" });
      }
      cancelActiveFire("Đã hủy thủ công");
    });

    renderHud();
  }

  function persistSettings() {
    chrome.runtime
      .sendMessage({
        type: "SAVE_SETTINGS",
        patch: {
          syncMode: state.syncMode,
          hubUrl: state.hubUrl,
          seatMode: state.seatMode,
          seatLabels: state.seatLabels,
          showtimeId: state.showtimeId,
          triggerMethod: state.triggerMethod,
          delayMs: state.delayMs,
          perNodeOffsetMs: state.perNodeOffsetMs,
        },
      })
      .catch(() => {});
  }

  async function refreshLocalTabs() {
    try {
      const resp = await chrome.runtime.sendMessage({ type: "DISCOVER_LOCAL_TABS" });
      if (resp && resp.ok && Array.isArray(resp.tabs)) {
        state.localTabs = resp.tabs;
        renderHud();
      }
    } catch {
      /* ignore */
    }
  }

  function renderHud() {
    if (!state.hudMounted || !hudEls.panel) return;
    renderBannerOnly();

    // Pill summary
    const roleTag =
      state.role === "NODE"
        ? `N${state.nodeId ?? "?"}`
        : state.role === "CONTROLLER"
        ? "L5 Monitor"
        : "Custom";
    let dotCls = "dot";
    let pillSuffix = "0.01ms Sync";
    if (state.syncMode === "LAN") {
      if (state.wsStatus === "CONNECTED") {
        dotCls = "dot ok";
        pillSuffix = state.clockSync
          ? `LAN ±${state.clockSync.maxUncertaintyMs.toFixed(2)}ms (${state.lanPeers.filter((p) => p.role !== "CONTROLLER").length} máy)`
          : "LAN Đang đo RTT...";
      } else if (state.wsStatus === "CONNECTING") {
        dotCls = "dot warn";
        pillSuffix = "Đang nối Hub...";
      } else if (state.wsStatus === "ERROR") {
        dotCls = "dot err";
        pillSuffix = "Lỗi Hub";
      }
    } else if (state.syncMode === "LOCAL_TABS") {
      dotCls = "dot ok";
      pillSuffix = `Multi-Tab 0.01ms`;
    } else {
      dotCls = "dot warn";
      pillSuffix = "Hẹn giờ độc lập";
    }
    hudEls.pillDot.className = dotCls;
    hudEls.pillText.textContent = `${roleTag} | ${pillSuffix}`;

    hudEls.panel.classList.toggle("hidden", !state.panelOpen);
    if (!state.panelOpen) return;

    hudEls.tabLan.classList.toggle("active", state.syncMode === "LAN");
    hudEls.tabLocal.classList.toggle("active", state.syncMode === "LOCAL_TABS");
    hudEls.tabStand.classList.toggle("active", state.syncMode === "STANDALONE");

    hudEls.secLan.classList.toggle("hidden", state.syncMode !== "LAN");
    hudEls.secLocal.classList.toggle("hidden", state.syncMode !== "LOCAL_TABS");
    hudEls.secStand.classList.toggle("hidden", state.syncMode !== "STANDALONE");

    if (document.activeElement !== hudEls.inHub && shadowRoot.activeElement !== hudEls.inHub) {
      hudEls.inHub.value = state.hubUrl || "";
    }
    hudEls.lanBadge.textContent = state.calibrating
      ? "CALIB..."
      : state.wsStatus;
    hudEls.lanBadge.className = `chip mono ${
      state.wsStatus === "CONNECTED"
        ? "ok"
        : state.wsStatus === "ERROR"
        ? "err"
        : "warn"
    }`;

    hudEls.lanErr.classList.toggle("hidden", !state.wsError);
    hudEls.lanErr.textContent = state.wsError || "";

    const stepMs = getClockRes().medianStepMs;
    if (state.clockSync) {
      hudEls.clockStats.textContent = `RTT ${state.clockSync.minRttMs.toFixed(2)}ms | ±${state.clockSync.jitterMs.toFixed(2)}ms | Tick ${stepMs.toFixed(3)}ms`;
    } else {
      hudEls.clockStats.textContent = `Tick ${stepMs.toFixed(3)}ms`;
    }

    hudEls.peerCount.textContent = String(state.lanPeers.length);
    hudEls.peersList.innerHTML =
      state.lanPeers.length === 0
        ? `<span style="color:#71717a;">Chưa có máy</span>`
        : state.lanPeers
            .map((p) => {
              const isMe = p.client_id === CLIENT_ID;
              const tag = p.role === "CONTROLLER" ? "L5" : `N${p.node_id ?? "?"}`;
              const rtt = Number.isFinite(p.rtt_min_ms) ? ` ${p.rtt_min_ms.toFixed(1)}ms` : "";
              return `<span class="chip ${isMe ? "ok" : ""}">${escapeHtml(tag)} ${escapeHtml(p.node_label || "")}${escapeHtml(rtt)}</span>`;
            })
            .join("");

    hudEls.localTabsList.innerHTML =
      state.localTabs.length === 0
        ? `<span style="color:#71717a;">Chưa có tab</span>`
        : state.localTabs
            .map((t) => {
              const lbl = t.nodeId != null ? `N${t.nodeId}` : t.role;
              return `<span class="chip">${escapeHtml(lbl)} ${escapeHtml(t.nodeLabel || "")}</span>`;
            })
            .join("");

    if (shadowRoot.activeElement !== hudEls.inSeats) {
      hudEls.inSeats.value = state.seatLabels.join(", ");
    }
    hudEls.inSeats.disabled = state.seatMode === "CURRENT";
    hudEls.selSeatMode.value = state.seatMode;
    hudEls.selMethod.value = state.triggerMethod;
    if (shadowRoot.activeElement !== hudEls.inDelay) {
      hudEls.inDelay.value = String(Math.round(state.delayMs));
    }
    for (const n of ["1", "2", "3", "4"]) {
      const inp = hudEls[`off${n}`];
      if (shadowRoot.activeElement !== inp) {
        inp.value = Number(state.perNodeOffsetMs[n] ?? 0).toFixed(2);
      }
    }

    hudEls.pickInfo.textContent = state.pickerActive
      ? "Click nút cần chọn (Esc hủy)"
      : state.customSelector
      ? state.customSelector
      : "Nút Đặt vé";

    // Reports table
    const reps = Object.values(state.reportsByClient).sort(
      (a, b) => (a.node_id ?? 99) - (b.node_id ?? 99)
    );
    hudEls.repBox.classList.toggle("hidden", reps.length === 0);
    if (reps.length > 0) {
      const stats = PT.computeSpreadStats(reps);
      hudEls.repSpread.textContent =
        stats.spreadMs != null
          ? `Δmax ${stats.spreadMs.toFixed(3)}ms${stats.tieLamportTs != null ? ` | TIE ts=${stats.tieLamportTs}` : ""}`
          : `${reps.length}`;
      hudEls.repSpread.className = `chip mono ${
        stats.doubleBooked ? "err" : stats.spreadMs != null && stats.spreadMs < 1 ? "ok" : "warn"
      }`;
      hudEls.repBody.innerHTML = reps
        .map((r) => {
          const dt =
            stats.minFireMs != null && Number.isFinite(r.actual_fire_server_ms)
              ? `+${(r.actual_fire_server_ms - stats.minFireMs).toFixed(3)}`
              : "—";
          const sp = Number.isFinite(r.spin_error_ms)
            ? PT.fmtSignedMs(r.spin_error_ms, 3).replace(" ms", "")
            : "—";
          const ts = r.request_ts != null ? r.request_ts : "—";
          const okCls =
            r.outcome === "SUCCESS"
              ? "color:#15803d;font-weight:700"
              : r.outcome === "SEAT_TAKEN"
              ? "color:#b91c1c;font-weight:700"
              : "color:#a16207";
          return `<tr>
            <td>N${escapeHtml(r.node_id ?? "?")}</td>
            <td>${escapeHtml(dt)}</td>
            <td>${escapeHtml(sp)}</td>
            <td>${escapeHtml(ts)}</td>
            <td style="${okCls}">${escapeHtml(r.outcome || "...")}</td>
          </tr>`;
        })
        .join("");
    }
  }

  // ==================== CHROME RUNTIME MESSAGE HANDLER ====================

  chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
    if (!msg || typeof msg.type !== "string") return false;

    if (msg.type === "GET_TAB_INFO") {
      sendResponse({
        ok: true,
        clientId: CLIENT_ID,
        role: state.role,
        activated: state.activated,
        nodeId: state.nodeId,
        nodeLabel: state.nodeLabel,
        monitorUrl: state.monitorUrl,
        faultMode: state.faultMode,
        selectedSeats: getSelectedSeatLabels(),
        wsStatus: state.wsStatus,
        hubUrl: state.hubUrl,
        clockSync: state.clockSync,
        clockResMs: state.activated
          ? getClockRes().medianStepMs
          : clockRes
          ? clockRes.medianStepMs
          : null,
        customSelector: state.customSelector,
      });
      return false;
    }

    if (msg.type === "ACTIVATE_ON_PAGE") {
      if (state.role === "UNKNOWN") state.role = "CUSTOM";
      state.activated = true;
      getClockRes();
      ensureSettingsLoaded().then(() => {
        mountHud();
        state.panelOpen = true;
        renderHud();
        if (hudEls.positionPanelNearPill) requestAnimationFrame(hudEls.positionPanelNearPill);
      });
      sendResponse({ ok: true, role: state.role });
      return false;
    }

    if (msg.type === "TOGGLE_HUD") {
      if (!state.activated) {
        if (state.role === "UNKNOWN") state.role = "CUSTOM";
        state.activated = true;
        getClockRes();
        ensureSettingsLoaded().then(() => {
          mountHud();
          state.panelOpen = true;
          renderHud();
          if (hudEls.positionPanelNearPill) requestAnimationFrame(hudEls.positionPanelNearPill);
        });
        sendResponse({ ok: true, panelOpen: true });
        return false;
      }
      state.panelOpen = !state.panelOpen;
      renderHud();
      if (state.panelOpen && hudEls.positionPanelNearPill) {
        requestAnimationFrame(hudEls.positionPanelNearPill);
      }
      sendResponse({ ok: true, panelOpen: state.panelOpen });
      return false;
    }

    if (msg.type === "START_PICKER") {
      if (!state.activated) {
        if (state.role === "UNKNOWN") state.role = "CUSTOM";
        state.activated = true;
        getClockRes();
        ensureSettingsLoaded().then(() => {
          mountHud();
          state.panelOpen = false;
          renderHud();
          startElementPicker();
        });
        sendResponse({ ok: true });
        return false;
      }
      state.panelOpen = false;
      renderHud();
      startElementPicker();
      sendResponse({ ok: true });
      return false;
    }

    if (msg.type === "CONNECT_HUB") {
      state.syncMode = "LAN";
      state.hubUrlUserEdited = true;
      connectLanHub(msg.hubUrl);
      sendResponse({ ok: true });
      return false;
    }

    if (msg.type === "APPLY_SELECT_SEAT") {
      selectSeatsInDom(msg.seatLabels || [], msg.showtimeId ?? null).then((res) =>
        sendResponse({ ok: true, ...res })
      );
      return true;
    }

    if (msg.type === "LOCAL_FIRE_COMMAND") {
      handleIncomingFireCommand(msg, "LOCAL_TABS");
      sendResponse({ ok: true });
      return false;
    }

    if (msg.type === "LOCAL_PREPARE") {
      if (state.activeFire && state.activeFire.fireId === msg.fire_id) {
        state.activeFire.handle.prepareNow();
      }
      sendResponse({ ok: true });
      return false;
    }

    if (msg.type === "LOCAL_WAKE") {
      if (state.activeFire && state.activeFire.fireId === msg.fire_id) {
        state.activeFire.handle.wakeNow();
      }
      sendResponse({ ok: true });
      return false;
    }

    if (msg.type === "LOCAL_CANCEL_COMMAND") {
      cancelActiveFire("Hủy từ bộ điều phối");
      sendResponse({ ok: true });
      return false;
    }

    if (msg.type === "LOCAL_FIRE_REPORT_BROADCAST") {
      if (msg.report) recordReport(msg.report);
      return false;
    }

    return false;
  });

  detectRoleAndInit();
})();
