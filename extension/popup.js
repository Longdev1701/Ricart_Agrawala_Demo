(function initPopup() {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const roleBadge = $("role-badge");
  const tabStatus = $("tab-status");
  const tabMeta = $("tab-meta");
  const localCount = $("local-count");
  const localList = $("local-list");
  const quickSeat = $("quick-seat");
  const quickTime = $("quick-time");
  const quickMsg = $("quick-msg");

  let activeTabId = null;

  function fmtHmsMs(d) {
    const hh = String(d.getHours()).padStart(2, "0");
    const mm = String(d.getMinutes()).padStart(2, "0");
    const ss = String(d.getSeconds()).padStart(2, "0");
    const ms = String(d.getMilliseconds()).padStart(3, "0");
    return `${hh}:${mm}:${ss}.${ms}`;
  }

  function setNextMinute() {
    const t = Math.ceil((Date.now() + 5000) / 60000) * 60000;
    quickTime.value = fmtHmsMs(new Date(t));
  }

  function setPlus10s() {
    const t = Math.ceil((Date.now() + 10000) / 1000) * 1000;
    quickTime.value = fmtHmsMs(new Date(t));
  }

  function parseStartTime(raw) {
    const s = String(raw || "").trim();
    if (!/^\d{1,2}:\d{2}(:\d{2}(\.\d{1,3})?)?$/.test(s)) return null;
    const p = s.split(":");
    const sp = (p[2] || "0").split(".");
    const d = new Date();
    d.setHours(
      Number(p[0]),
      Number(p[1]),
      Number(sp[0]),
      sp[1] ? Number(sp[1].padEnd(3, "0")) : 0
    );
    let ts = d.getTime();
    if (ts <= Date.now() - 12 * 3600 * 1000) ts += 24 * 3600 * 1000;
    return ts;
  }

  function escapeHtml(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;");
  }

  function initSeatDatalist() {
    const dl = $("popup-seat-list");
    if (!dl) return;
    const opts = [];
    for (const r of ["A", "B", "C", "D", "E"]) {
      for (let c = 1; c <= 8; c += 1) {
        opts.push(`<option value="${r}${String(c).padStart(2, "0")}"></option>`);
      }
    }
    dl.innerHTML = opts.join("");
  }

  async function sendToActiveTab(payload) {
    if (!activeTabId) throw new Error("NO_ACTIVE_TAB");
    const resp = await chrome.runtime.sendMessage({
      type: "ENSURE_TAB_MESSAGE",
      tabId: activeTabId,
      payload,
    });
    if (!resp || !resp.ok) {
      throw new Error((resp && resp.error) || "SEND_FAILED");
    }
    return resp.data;
  }

  async function inspectActiveTab() {
    const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
    if (!tab || !tab.id) {
      roleBadge.textContent = "N/A";
      tabStatus.textContent = "-";
      return;
    }
    activeTabId = tab.id;
    try {
      const info = await sendToActiveTab({ type: "GET_TAB_INFO" });
      if (!info || !info.ok) throw new Error("NO_SCRIPT");
      console.log("[RA-SYNC][POPUP] Active tab info:", info);
      if (info.role === "NODE") {
        roleBadge.textContent = `N${info.nodeId ?? "?"}`;
        tabStatus.textContent = info.wsStatus === "CONNECTED" ? "ONLINE" : "LOCAL";
        const syncTxt = info.clockSync
          ? `RTT ${info.clockSync.minRttMs.toFixed(2)}ms`
          : `Tick ${Number(info.clockResMs || 0.1).toFixed(3)}ms`;
        tabMeta.textContent = `${info.nodeLabel || "Node"} | ${info.faultMode || "-"} | ${syncTxt}`;
      } else if (info.role === "CONTROLLER") {
        roleBadge.textContent = "L5";
        tabStatus.textContent = info.wsStatus === "CONNECTED" ? "ONLINE" : "LOCAL";
        tabMeta.textContent = info.hubUrl || "";
      } else {
        roleBadge.textContent = info.activated ? "CUSTOM" : "IDLE";
        tabStatus.textContent = info.activated ? "ACTIVE" : "OFF";
        tabMeta.textContent = info.customSelector || "Chưa chọn nút";
      }
    } catch (e) {
      console.warn("[RA-SYNC][POPUP] inspectActiveTab failed:", e);
      roleBadge.textContent = "N/A";
      tabStatus.textContent = "Trang nội bộ";
      tabMeta.textContent = "Mở trang Booking (http://...) hoặc mở Bảng điều khiển";
    }
  }

  async function scanLocalTabs() {
    const resp = await chrome.runtime.sendMessage({ type: "DISCOVER_LOCAL_TABS" });
    const tabs = (resp && resp.ok && resp.tabs) || [];
    const nodes = tabs.filter((t) => t.role === "NODE" || t.activated);
    localCount.textContent = String(nodes.length);
    if (nodes.length === 0) {
      localList.innerHTML = `<span class="small">Chưa có tab Booking</span>`;
      return;
    }
    localList.innerHTML = nodes
      .map((t) => {
        const lbl = t.nodeId != null ? `N${t.nodeId}` : t.role;
        const name = t.nodeLabel || `#${t.tabId}`;
        return `<span class="chip">${escapeHtml(lbl)} ${escapeHtml(name)}</span>`;
      })
      .join("");
  }

  async function loadSettings() {
    const resp = await chrome.runtime.sendMessage({ type: "GET_SETTINGS" });
    if (resp && resp.ok && resp.settings) {
      if (resp.settings.seatMode === "CURRENT") {
        quickSeat.value = "";
      } else if (Array.isArray(resp.settings.seatLabels) && resp.settings.seatLabels.length) {
        quickSeat.value = resp.settings.seatLabels.join(", ");
      }
    }
  }

  quickSeat.addEventListener("input", () => {
    quickSeat.value = quickSeat.value.toUpperCase().replace(/[^A-Z0-9,\s]/g, "");
  });

  $("btn-q-min").addEventListener("click", setNextMinute);
  $("btn-q-10s").addEventListener("click", setPlus10s);

  $("btn-toggle-hud").addEventListener("click", async () => {
    if (!activeTabId) return;
    try {
      await sendToActiveTab({ type: "TOGGLE_HUD" });
      window.close();
    } catch (e) {
      console.warn("[RA-SYNC][POPUP] TOGGLE_HUD error:", e);
      quickMsg.textContent = "Mở trang http:// (không chạy trên chrome://)";
    }
  });

  $("btn-pick-el").addEventListener("click", async () => {
    if (!activeTabId) return;
    try {
      await sendToActiveTab({ type: "START_PICKER" });
      window.close();
    } catch (e) {
      console.warn("[RA-SYNC][POPUP] START_PICKER error:", e);
      quickMsg.textContent = "Hãy mở trang http:// trước";
    }
  });

  $("btn-refresh").addEventListener("click", scanLocalTabs);

  $("btn-quick-fire").addEventListener("click", async () => {
    const seats = quickSeat.value
      .split(/[\s,;+]+/)
      .map((x) => x.trim().toUpperCase())
      .filter((x) => /^[A-Z]\d{1,2}$/.test(x));
    const targetTs = parseStartTime(quickTime.value);
    const nowEpoch = performance.timeOrigin + performance.now();
    if (!targetTs || targetTs - nowEpoch < 300) {
      quickMsg.textContent = "Chọn giờ trong tương lai";
      return;
    }
    const diffMs = targetTs - nowEpoch;
    if (diffMs > 3600000) {
      quickMsg.textContent = "Tối đa 60 phút";
      return;
    }
    const seatMode = seats.length > 0 ? "SPECIFIED" : "CURRENT";
    const settingsPatch =
      seatMode === "SPECIFIED"
        ? { seatLabels: seats, seatMode }
        : { seatMode };
    await chrome.runtime.sendMessage({
      type: "SAVE_SETTINGS",
      patch: settingsPatch,
    });
    const resp = await chrome.runtime.sendMessage({
      type: "LOCAL_MULTI_TAB_FIRE",
      fireAtEpochMs: targetTs,
      delayMs: diffMs,
      targetWallTime: quickTime.value,
      seatLabels: seatMode === "SPECIFIED" ? seats : [],
      seatMode,
      triggerMethod: "DOM_CLICK",
      perNodeOffsetMs: { "1": 0, "2": 0, "3": 0, "4": 0 },
    });
    if (resp && resp.ok) {
      quickMsg.textContent = `Hẹn ${quickTime.value} (${resp.targetCount} tab)`;
    } else {
      quickMsg.textContent = "Chưa có tab Booking";
    }
  });

  $("btn-open-controller").addEventListener("click", async () => {
    await chrome.runtime.sendMessage({ type: "OPEN_CONTROLLER" });
    window.close();
  });

  initSeatDatalist();
  setNextMinute();
  loadSettings();
  inspectActiveTab();
  scanLocalTabs();
})();
