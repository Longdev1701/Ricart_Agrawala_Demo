/**
 * Manifest V3 Service Worker — Local Multi-Tab 0.01ms Coordinator & Extension Router.
 *
 * - Discovers all open Distributed Cinema (or user-activated) tabs across Chrome windows.
 * - Coordinates true sub-millisecond (0.01ms) simultaneous firing across local tabs using
 *   shared OS monotonic epoch (`performance.timeOrigin + performance.now()`) + wake pulses
 *   at T-65ms so background tabs bypass Chrome's 1000ms timer clamp!
 * - Routes settings and reports between Popup, Master Controller tab, and Content Scripts.
 */

const DEFAULT_SETTINGS = {
  syncMode: "LAN", // "LAN" | "LOCAL_TABS" | "STANDALONE"
  hubUrl: "",
  autoConnect: true,
  seatMode: "SPECIFIED", // "SPECIFIED" | "CURRENT"
  seatLabels: ["A05"],
  showtimeId: null,
  triggerMethod: "DOM_CLICK", // "DOM_CLICK" | "DIRECT_API"
  scheduleMode: "START_TIME", // "START_TIME" | "COUNTDOWN"
  delayMs: 2500,
  perNodeOffsetMs: { "1": 0, "2": 0, "3": 0, "4": 0 },
};

const activeLocalWakeTimers = new Map();
let keepAliveInterval = null;

function updateKeepAlive() {
  if (activeLocalWakeTimers.size > 0 && !keepAliveInterval) {
    // Prevent MV3 Service Worker idle sleep while waiting for a scheduled start time
    keepAliveInterval = setInterval(() => {
      chrome.runtime.getPlatformInfo(() => {});
    }, 20000);
  } else if (activeLocalWakeTimers.size === 0 && keepAliveInterval) {
    clearInterval(keepAliveInterval);
    keepAliveInterval = null;
  }
}

async function getSettings() {
  const stored = await chrome.storage.local.get("ra_sync_settings");
  return {
    ...DEFAULT_SETTINGS,
    ...(stored.ra_sync_settings || {}),
    perNodeOffsetMs: {
      ...DEFAULT_SETTINGS.perNodeOffsetMs,
      ...((stored.ra_sync_settings && stored.ra_sync_settings.perNodeOffsetMs) || {}),
    },
  };
}

async function saveSettings(patch) {
  const current = await getSettings();
  const next = {
    ...current,
    ...patch,
    perNodeOffsetMs: {
      ...current.perNodeOffsetMs,
      ...(patch.perNodeOffsetMs || {}),
    },
  };
  await chrome.storage.local.set({ ra_sync_settings: next });
  return next;
}

function bgLog(...args) {
  console.log("[RA-SYNC][BG]", ...args);
}

function isInjectableUrl(url) {
  return typeof url === "string" && /^https?:\/\//i.test(url);
}

function isLocalOrLanUrl(url) {
  if (!isInjectableUrl(url)) return false;
  try {
    const h = new URL(url).hostname.toLowerCase().replace(/^\[|\]$/g, "");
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
  } catch {
    return false;
  }
}

async function sendMessageWithAutoInject(tabId, url, message, allowManualInject = false) {
  try {
    return await chrome.tabs.sendMessage(tabId, message);
  } catch (firstErr) {
    if (!isInjectableUrl(url) || !chrome.scripting) {
      throw firstErr;
    }
    if (!allowManualInject && !isLocalOrLanUrl(url)) {
      throw firstErr;
    }
    bgLog(`Auto-injecting content script into tab #${tabId} (${url})`);
    if (allowManualInject) {
      await chrome.scripting.executeScript({
        target: { tabId },
        func: () => {
          window.__RA_SYNC_MANUAL_INJECT__ = true;
        },
      });
    }
    await chrome.scripting.executeScript({
      target: { tabId },
      files: ["precision-timer.js", "content.js"],
    });
    // Wait briefly for content.js detectRoleAndInit() to register message listener
    await new Promise((r) => setTimeout(r, 120));
    return await chrome.tabs.sendMessage(tabId, message);
  }
}

async function discoverLocalTabs() {
  const tabs = await chrome.tabs.query({ url: ["http://*/*", "https://*/*"] });
  const results = await Promise.all(
    tabs.map(async (tab) => {
      if (!tab.id || !isInjectableUrl(tab.url)) return null;
      const looksLikeCinema =
        isLocalOrLanUrl(tab.url) &&
        (/Distributed Cinema|Booking Client|Monitor/i.test(tab.title || "") ||
          /:808\d|:809[0-5]/i.test(tab.url || ""));
      try {
        const info = looksLikeCinema
          ? await sendMessageWithAutoInject(tab.id, tab.url, { type: "GET_TAB_INFO" }, false)
          : await chrome.tabs.sendMessage(tab.id, { type: "GET_TAB_INFO" });
        if (!info || !info.ok) return null;
        return {
          tabId: tab.id,
          windowId: tab.windowId,
          active: tab.active,
          title: tab.title || "",
          url: tab.url || "",
          ...info,
        };
      } catch {
        return null;
      }
    })
  );
  const found = results
    .filter(Boolean)
    .filter((t) => t.role === "NODE" || t.role === "CONTROLLER" || t.activated)
    .sort((a, b) => {
      const na = a.nodeId ?? 99;
      const nb = b.nodeId ?? 99;
      if (na !== nb) return na - nb;
      return a.tabId - b.tabId;
    });
  bgLog(`discoverLocalTabs -> found ${found.length} tab(s)`, found.map((t) => `#${t.tabId}(${t.role}/N${t.nodeId ?? "?"})`));
  return found;
}

async function openOrFocusController() {
  const controllerUrl = chrome.runtime.getURL("controller.html");
  const existing = await chrome.tabs.query({ url: controllerUrl });
  if (existing.length > 0 && existing[0].id) {
    await chrome.tabs.update(existing[0].id, { active: true });
    if (existing[0].windowId) {
      await chrome.windows.update(existing[0].windowId, { focused: true });
    }
    return existing[0];
  }
  return chrome.tabs.create({ url: controllerUrl });
}

async function broadcastToTabs(tabIds, message) {
  await Promise.all(
    tabIds.map(async (tid) => {
      try {
        await chrome.tabs.sendMessage(tid, message);
      } catch {
        /* tab may have closed or reloaded */
      }
    })
  );
}

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (!msg || typeof msg.type !== "string") return false;

  if (msg.type === "GET_SETTINGS") {
    getSettings().then((settings) => sendResponse({ ok: true, settings }));
    return true;
  }

  if (msg.type === "SAVE_SETTINGS") {
    saveSettings(msg.patch || {}).then((settings) => {
      chrome.runtime
        .sendMessage({ type: "SETTINGS_UPDATED", settings })
        .catch(() => {});
      sendResponse({ ok: true, settings });
    });
    return true;
  }

  if (msg.type === "OPEN_CONTROLLER") {
    openOrFocusController().then((tab) =>
      sendResponse({ ok: true, tabId: tab?.id ?? null })
    );
    return true;
  }

  if (msg.type === "ENSURE_TAB_MESSAGE") {
    (async () => {
      try {
        const tab = await chrome.tabs.get(msg.tabId);
        const allowManualInject = Boolean(
          msg.payload &&
            ["TOGGLE_HUD", "START_PICKER", "ACTIVATE_ON_PAGE"].includes(msg.payload.type)
        );
        const resp = await sendMessageWithAutoInject(
          tab.id,
          tab.url,
          msg.payload,
          allowManualInject
        );
        sendResponse({ ok: true, data: resp });
      } catch (e) {
        bgLog("ENSURE_TAB_MESSAGE failed:", e);
        sendResponse({ ok: false, error: String(e) });
      }
    })();
    return true;
  }

  if (msg.type === "DISCOVER_LOCAL_TABS") {
    discoverLocalTabs().then((tabs) => sendResponse({ ok: true, tabs }));
    return true;
  }

  if (msg.type === "LOCAL_SELECT_SEAT") {
    (async () => {
      const tabs = await discoverLocalTabs();
      const targets = Array.isArray(msg.targetTabIds) && msg.targetTabIds.length > 0
        ? msg.targetTabIds
        : tabs.filter((t) => t.role === "NODE" || t.activated).map((t) => t.tabId);
      await broadcastToTabs(targets, {
        type: "APPLY_SELECT_SEAT",
        seatLabels: msg.seatLabels || [],
        showtimeId: msg.showtimeId ?? null,
      });
      sendResponse({ ok: true, count: targets.length });
    })();
    return true;
  }

  if (msg.type === "LOCAL_MULTI_TAB_FIRE") {
    (async () => {
      const tabs = await discoverLocalTabs();
      const targetTabs =
        Array.isArray(msg.targetTabIds) && msg.targetTabIds.length > 0
          ? tabs.filter((t) => msg.targetTabIds.includes(t.tabId))
          : tabs.filter((t) => t.role === "NODE" || t.activated);

      const targetTabIds = targetTabs.map((t) => t.tabId);
      if (targetTabIds.length === 0) {
        bgLog("LOCAL_MULTI_TAB_FIRE aborted: NO_TARGET_TABS");
        sendResponse({ ok: false, error: "NO_TARGET_TABS" });
        return;
      }
      bgLog(`LOCAL_MULTI_TAB_FIRE -> ${targetTabIds.length} tab(s)`, targetTabIds, "seats:", msg.seatLabels, "delayMs:", msg.delayMs);

      const issuedEpochMs = performance.timeOrigin + performance.now();
      let fireAtEpochMs;
      let delayMs;

      if (Number.isFinite(msg.fireAtEpochMs) && msg.fireAtEpochMs > issuedEpochMs + 200) {
        fireAtEpochMs = Math.min(msg.fireAtEpochMs, issuedEpochMs + 3600000);
        delayMs = fireAtEpochMs - issuedEpochMs;
      } else {
        delayMs = Math.max(
          250,
          Math.min(3600000, Number.isFinite(msg.delayMs) ? msg.delayMs : 2000)
        );
        fireAtEpochMs = issuedEpochMs + delayMs;
      }

      const fireId =
        msg.fireId ||
        `local-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`;

      const cmd = {
        type: "LOCAL_FIRE_COMMAND",
        fire_id: fireId,
        issued_at_epoch_ms: issuedEpochMs,
        fire_at_epoch_ms: fireAtEpochMs,
        delay_ms: delayMs,
        target_wall_time: msg.targetWallTime || null,
        seat_labels: Array.isArray(msg.seatLabels) ? msg.seatLabels : [],
        showtime_id: msg.showtimeId ?? null,
        seat_mode: msg.seatMode || "SPECIFIED",
        trigger_method: msg.triggerMethod || "DOM_CLICK",
        per_node_offset_ms: msg.perNodeOffsetMs || {},
        custom_selector: msg.customSelector || null,
      };

      await broadcastToTabs(targetTabIds, cmd);

      // Schedule prepare pulse at T-1500ms + wake pulse at T-65ms so background tabs never stall
      const prepTid =
        delayMs > 2000
          ? setTimeout(() => {
              broadcastToTabs(targetTabIds, {
                type: "LOCAL_PREPARE",
                fire_id: fireId,
              });
            }, Math.max(50, Math.floor(delayMs - 1500)))
          : null;

      if (delayMs > 150) {
        const wakeDelay = Math.max(15, Math.floor(delayMs - 65));
        const tid = setTimeout(() => {
          activeLocalWakeTimers.delete(fireId);
          updateKeepAlive();
          broadcastToTabs(targetTabIds, {
            type: "LOCAL_WAKE",
            fire_id: fireId,
            wake_epoch_ms: performance.timeOrigin + performance.now(),
          });
        }, wakeDelay);
        activeLocalWakeTimers.set(fireId, { tid, prepTid, targetTabIds });
        updateKeepAlive();
      }

      sendResponse({
        ok: true,
        fireId,
        fireAtEpochMs,
        delayMs,
        targetCount: targetTabIds.length,
        targetTabIds,
      });
    })();
    return true;
  }

  if (msg.type === "LOCAL_CANCEL_FIRE") {
    (async () => {
      for (const [fid, entry] of activeLocalWakeTimers.entries()) {
        if (!msg.fireId || msg.fireId === fid) {
          clearTimeout(entry.tid);
          if (entry.prepTid) clearTimeout(entry.prepTid);
          activeLocalWakeTimers.delete(fid);
          await broadcastToTabs(entry.targetTabIds, {
            type: "LOCAL_CANCEL_COMMAND",
            fire_id: fid,
          });
        }
      }
      updateKeepAlive();
      const tabs = await discoverLocalTabs();
      await broadcastToTabs(
        tabs.map((t) => t.tabId),
        { type: "LOCAL_CANCEL_COMMAND", fire_id: msg.fireId || null }
      );
      sendResponse({ ok: true });
    })();
    return true;
  }

  if (msg.type === "LOCAL_FIRE_REPORT") {
    const enriched = {
      ...msg.report,
      tab_id: sender?.tab?.id ?? msg.report?.tab_id ?? null,
    };
    // Forward to extension pages (controller.html / popup.html) and all open tabs
    chrome.runtime
      .sendMessage({ type: "LOCAL_FIRE_REPORT_BROADCAST", report: enriched })
      .catch(() => {});
    discoverLocalTabs().then((tabs) => {
      broadcastToTabs(
        tabs.map((t) => t.tabId),
        { type: "LOCAL_FIRE_REPORT_BROADCAST", report: enriched }
      );
    });
    sendResponse({ ok: true });
    return true;
  }

  return false;
});
