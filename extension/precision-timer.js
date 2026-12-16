/**
 * PrecisionTimer — 0.01ms (10 µs) spin-wait & Cristian/NTP clock calibration library.
 * Works identically in Chrome MV3 Content Scripts, Extension Pages, and Service Workers.
 */
(function initPrecisionTimer(root) {
  "use strict";

  let cachedClockInfo = null;

  /**
   * Measures the real tick granularity of `performance.now()` in this JS realm.
   * On cross-origin isolated / extension pages: ~0.005 ms (5 µs).
   * On standard HTTP pages (Spectre coarsening): ~0.100 ms (100 µs).
   */
  function measureClockResolution() {
    if (cachedClockInfo) return cachedClockInfo;
    const deltas = [];
    let prev = performance.now();
    let guard = 0;
    while (deltas.length < 18 && guard < 2_500_000) {
      guard += 1;
      const cur = performance.now();
      const d = cur - prev;
      if (d > 0) {
        deltas.push(d);
        prev = cur;
      }
    }
    deltas.sort((a, b) => a - b);
    const minStepMs = deltas.length > 0 ? deltas[0] : 0.1;
    const medianStepMs =
      deltas.length > 0 ? deltas[Math.floor(deltas.length / 2)] : 0.1;
    cachedClockInfo = {
      minStepMs,
      medianStepMs,
      crossOriginIsolated: Boolean(root.crossOriginIsolated),
    };
    return cachedClockInfo;
  }

  /**
   * Calibrates tight-loop iterations per millisecond right before firing
   * so sub-tick (0.01ms) fractional delays work even when performance.now()
   * is coarsened to 0.100ms on standard HTTP origins.
   */
  function calibrateSpinRate(durationMs = 4.0) {
    // Wait for a fresh tick edge so start measurement is aligned
    const t0 = performance.now();
    let tStart = t0;
    let edgeGuard = 0;
    while (tStart === t0 && edgeGuard < 500_000) {
      tStart = performance.now();
      edgeGuard += 1;
    }

    let iters = 0;
    let acc = 0;
    let tNow = tStart;
    while (tNow - tStart < durationMs && iters < 50_000_000) {
      // Exact same inner body as sub-tick spin loop for 1:1 timing ratio
      acc = (acc + 1) ^ (iters & 255);
      iters += 1;
      if ((iters & 1023) === 0) {
        tNow = performance.now();
      }
    }
    const elapsedMs = Math.max(0.05, tNow - tStart);
    return {
      itersPerMs: iters / elapsedMs,
      elapsedMs,
      acc,
    };
  }

  /**
   * Runs a hybrid coarse-sleep + calibrated busy-wait spin-loop until `targetPerfMs`.
   * Returns a handle `{ promise, cancel(), wakeNow() }` so an external WS/Runtime `wake`
   * pulse can break out of coarse sleep early (defeating Chrome background-tab throttling).
   */
  function scheduleSpinWait(targetPerfMs, options = {}) {
    const spinLeadMs = Number.isFinite(options.spinLeadMs)
      ? Math.max(8, Math.min(80, options.spinLeadMs))
      : 28;
    const onTick = typeof options.onTick === "function" ? options.onTick : null;
    const onPrepare =
      typeof options.onPrepare === "function" ? options.onPrepare : null;
    const prepareLeadMs = Number.isFinite(options.prepareLeadMs)
      ? options.prepareLeadMs
      : 1200;

    let cancelled = false;
    let prepared = false;
    let timerId = null;
    let resolvePromise = null;
    let rejectPromise = null;
    let finished = false;

    const clockInfo = measureClockResolution();
    const stepMs = clockInfo.medianStepMs;

    function clearTimer() {
      if (timerId !== null) {
        clearTimeout(timerId);
        timerId = null;
      }
    }

    function executeFinalSpin() {
      if (finished || cancelled) return;
      finished = true;
      clearTimer();

      const nowBeforeCal = performance.now();
      let itersPerMs = 200_000;
      let usedSubTick = false;
      let subTickTargetMs = 0;
      let subTickActualMs = 0;

      // Calibrate CPU spin rate while we still have >= 8ms left
      if (targetPerfMs - nowBeforeCal >= 8 && stepMs > 0.018) {
        const cal = calibrateSpinRate(4.0);
        itersPerMs = cal.itersPerMs;
      }

      if (stepMs <= 0.018) {
        // Native high-res clock (<= 18 us): direct tight spin on performance.now()
        let cur = performance.now();
        while (cur < targetPerfMs) {
          cur = performance.now();
        }
        const postSpinPerfMs = cur;
        resolvePromise({
          actualPerfMs: postSpinPerfMs,
          firedPerfMs: postSpinPerfMs,
          estimatedSubTickMs: null,
          targetPerfMs,
          spinErrorMs: postSpinPerfMs - targetPerfMs,
          clockStepMs: stepMs,
          usedSubTick: false,
          subTickTargetMs: 0,
          subTickActualMs: 0,
        });
        return;
      }

      // Coarsened HTTP clock (~0.100ms):
      // 1) Spin until ~2 ticks before targetPerfMs, then catch the exact tick edge immediately <= targetPerfMs
      const coarseApproach = targetPerfMs - stepMs * 2.2;
      let cur = performance.now();
      while (cur < coarseApproach) {
        cur = performance.now();
      }
      // Step cleanly from tick edge to tick edge while remaining >= 0.98 * stepMs
      while (targetPerfMs - cur >= stepMs * 0.98) {
        const prevTick = cur;
        while (cur === prevTick) {
          cur = performance.now();
        }
      }
      const tickEdge = cur;
      const remMs = targetPerfMs - tickEdge;

      let sink = 0;
      if (remMs > 0.001 && remMs < stepMs * 1.5) {
        usedSubTick = true;
        subTickTargetMs = remMs;
        const targetIters = Math.max(0, Math.round(remMs * itersPerMs));
        let doneIters = 0;
        for (let i = 0; i < targetIters; i += 1) {
          sink = (sink + 1) ^ (i & 255);
          doneIters = i + 1;
          // Exact same check cadence as calibrateSpinRate (1:1 ratio)
          if ((doneIters & 1023) === 0 && performance.now() >= targetPerfMs) {
            break;
          }
        }
        subTickActualMs = doneIters / itersPerMs;
      } else if (remMs > 0) {
        // Fallback: spin directly until performance.now() crosses targetPerfMs
        while (performance.now() < targetPerfMs) {
          sink = (sink + 1) ^ 7;
        }
      }

      const postSpinPerfMs = performance.now();
      // Reference `sink` so V8 cannot optimize away the sub-tick spin loop
      const actualPerfMs = postSpinPerfMs + (sink === -999999 ? 1 : 0);
      const spinErrorMs = actualPerfMs - targetPerfMs;
      const estimatedSubTickMs = usedSubTick ? tickEdge + subTickActualMs : null;

      resolvePromise({
        actualPerfMs,
        firedPerfMs: actualPerfMs,
        estimatedSubTickMs,
        targetPerfMs,
        spinErrorMs,
        clockStepMs: stepMs,
        usedSubTick,
        subTickTargetMs,
        subTickActualMs,
      });
    }

    function stepLoop() {
      if (finished || cancelled) return;
      const now = performance.now();
      const remaining = targetPerfMs - now;

      if (!prepared && remaining <= prepareLeadMs) {
        prepared = true;
        if (onPrepare) {
          try {
            onPrepare(remaining);
          } catch (_) {
            /* ignore prepare UI callback errors */
          }
        }
      }

      if (onTick) {
        try {
          onTick(Math.max(0, remaining));
        } catch (_) {
          /* ignore */
        }
      }

      if (remaining <= spinLeadMs) {
        executeFinalSpin();
        return;
      }

      // If tab is hidden/backgrounded, Chrome clamps setTimeout to >=1000ms:
      // jump straight into spin-wait once inside 120ms so we never miss T=0 by 1.5s!
      const isHidden =
        typeof document !== "undefined" && Boolean(document.hidden);
      if (isHidden && remaining <= 120) {
        executeFinalSpin();
        return;
      }

      const sleepMs =
        remaining > 3000
          ? 200
          : remaining > 200
          ? Math.min(40, remaining - spinLeadMs - 5)
          : Math.max(1, Math.min(10, remaining - spinLeadMs));
      timerId = setTimeout(stepLoop, sleepMs);
    }

    const promise = new Promise((resolve, reject) => {
      resolvePromise = resolve;
      rejectPromise = reject;
      stepLoop();
    });

    return {
      promise,
      prepareNow() {
        if (finished || cancelled || prepared) return;
        prepared = true;
        if (onPrepare) {
          try {
            onPrepare(Math.max(0, targetPerfMs - performance.now()));
          } catch (_) {
            /* ignore */
          }
        }
      },
      wakeNow() {
        if (finished || cancelled) return;
        const remaining = targetPerfMs - performance.now();
        if (remaining <= 220) {
          // NEVER schedule another setTimeout on wake (Chrome clamps background timers to ~1500ms!)
          clearTimer();
          executeFinalSpin();
        } else if (remaining <= 2500) {
          clearTimer();
          stepLoop();
        }
      },
      cancel(reason = "CANCELLED") {
        if (finished || cancelled) return;
        cancelled = true;
        finished = true;
        clearTimer();
        if (rejectPromise) {
          rejectPromise(new Error(reason));
        }
      },
    };
  }

  /**
   * Cristian / NTP minimum-delay filter over N ping/pong RTT samples.
   * Each sample: `{ t0, t1, serverMs }` where `t0`, `t1` are `performance.now()`.
   * Relationship: `serverTimeMs ≈ performance.now() + offsetMs`.
   */
  function computeCristianOffset(samples) {
    const valid = (samples || [])
      .filter(
        (s) =>
          Number.isFinite(s.t0) &&
          Number.isFinite(s.t1) &&
          Number.isFinite(s.serverMs) &&
          s.t1 >= s.t0
      )
      .map((s) => {
        const rttMs = s.t1 - s.t0;
        const midpoint = (s.t0 + s.t1) * 0.5;
        const offsetMs = s.serverMs - midpoint;
        return { rttMs, offsetMs };
      });

    if (valid.length === 0) {
      return null;
    }

    valid.sort((a, b) => a.rttMs - b.rttMs);
    const keepCount = Math.max(3, Math.ceil(valid.length * 0.3));
    const best = valid.slice(0, Math.min(keepCount, valid.length));

    const offsets = best.map((x) => x.offsetMs).sort((a, b) => a - b);
    const mid = Math.floor(offsets.length / 2);
    const medianOffset =
      offsets.length % 2 === 1
        ? offsets[mid]
        : (offsets[mid - 1] + offsets[mid]) * 0.5;

    const meanOffset =
      offsets.reduce((acc, v) => acc + v, 0) / offsets.length;
    const variance =
      offsets.reduce((acc, v) => acc + (v - meanOffset) ** 2, 0) /
      offsets.length;
    const jitterMs = Math.sqrt(variance);

    const allRtts = valid.map((x) => x.rttMs);
    const minRttMs = allRtts[0];
    const medianRttMs = allRtts[Math.floor(allRtts.length / 2)];

    return {
      offsetMs: medianOffset,
      meanOffsetMs: meanOffset,
      minRttMs,
      medianRttMs,
      jitterMs,
      maxUncertaintyMs: minRttMs * 0.5,
      sampleCount: valid.length,
      usedCount: best.length,
    };
  }

  /**
   * Computes simultaneous collision metrics across fire reports from multiple nodes.
   */
  function computeSpreadStats(reports) {
    const list = (reports || []).filter((r) =>
      Number.isFinite(r.actual_fire_server_ms)
    );
    if (list.length === 0) {
      return {
        count: 0,
        minFireMs: null,
        maxFireMs: null,
        spreadMs: null,
        successCount: 0,
        seatTakenCount: 0,
        tieLamportTs: null,
        tieNodes: [],
        doubleBooked: false,
      };
    }

    let minFireMs = Infinity;
    let maxFireMs = -Infinity;
    let successCount = 0;
    let seatTakenCount = 0;
    const tsBuckets = new Map();

    for (const r of list) {
      if (r.actual_fire_server_ms < minFireMs) minFireMs = r.actual_fire_server_ms;
      if (r.actual_fire_server_ms > maxFireMs) maxFireMs = r.actual_fire_server_ms;
      if (r.outcome === "SUCCESS") successCount += 1;
      if (r.outcome === "SEAT_TAKEN") seatTakenCount += 1;
      if (Number.isFinite(r.request_ts) && r.request_ts !== null) {
        const arr = tsBuckets.get(r.request_ts) || [];
        arr.push(r.node_id ?? r.client_id);
        tsBuckets.set(r.request_ts, arr);
      }
    }

    let tieLamportTs = null;
    let tieNodes = [];
    for (const [ts, nodes] of tsBuckets.entries()) {
      if (nodes.length >= 2 && nodes.length > tieNodes.length) {
        tieLamportTs = ts;
        tieNodes = nodes;
      }
    }

    return {
      count: list.length,
      minFireMs,
      maxFireMs,
      spreadMs: maxFireMs - minFireMs,
      successCount,
      seatTakenCount,
      tieLamportTs,
      tieNodes,
      doubleBooked: successCount > 1,
    };
  }

  function fmtMs(v, digits = 3) {
    if (!Number.isFinite(v)) return "—";
    return `${v.toFixed(digits)} ms`;
  }

  function fmtSignedMs(v, digits = 3) {
    if (!Number.isFinite(v)) return "—";
    const sign = v >= 0 ? "+" : "";
    return `${sign}${v.toFixed(digits)} ms`;
  }

  /**
   * Strips every non-numeric character from a string.
   * For integer mode: only [0-9].
   * For decimal mode: optional single leading '-' (if allowNegative), digits [0-9], at most one '.'.
   */
  function sanitizeNumericString(raw, opts = {}) {
    const allowDecimal = Boolean(opts.allowDecimal);
    const allowNegative = Boolean(opts.allowNegative);
    let s = String(raw ?? "");
    if (allowDecimal) {
      s = s.replace(/,/g, ".");
    }
    let out = "";
    let hasDot = false;
    for (let i = 0; i < s.length; i += 1) {
      const ch = s[i];
      if (ch >= "0" && ch <= "9") {
        out += ch;
      } else if (ch === "-" && allowNegative && out.length === 0) {
        out += "-";
      } else if (ch === "." && allowDecimal && !hasDot) {
        hasDot = true;
        out += ".";
      }
    }
    return out;
  }

  /**
   * Enforces strict numeric-only input on a text input (blocks letters, 'e', '+',
   * symbols, invalid paste/drop, AND Windows Vietnamese Telex/UniKey IME composition).
   */
  function bindStrictNumberInput(el, opts = {}) {
    if (!el || el.__strictNumBound) return;
    el.__strictNumBound = true;

    const allowDecimal = Boolean(opts.allowDecimal);
    const allowNegative = Boolean(opts.allowNegative);
    const min = Number.isFinite(opts.min) ? opts.min : -Infinity;
    const max = Number.isFinite(opts.max) ? opts.max : Infinity;
    const step = Number.isFinite(opts.step) && opts.step > 0 ? opts.step : allowDecimal ? 0.01 : 1;
    const decimals = Number.isInteger(opts.decimals) ? opts.decimals : allowDecimal ? 2 : 0;
    const fallback = Number.isFinite(opts.fallback) ? opts.fallback : 0;
    const onCommit = typeof opts.onCommit === "function" ? opts.onCommit : null;

    const cleanOpts = { allowDecimal, allowNegative };
    const navKeys = new Set([
      "Backspace",
      "Delete",
      "Tab",
      "Enter",
      "Escape",
      "ArrowLeft",
      "ArrowRight",
      "Home",
      "End",
    ]);

    let lastValid = sanitizeNumericString(el.value, cleanOpts);
    let cancelingIme = false;

    function formatValue(num) {
      const clamped = Math.max(min, Math.min(max, num));
      return decimals > 0 ? clamped.toFixed(decimals) : String(Math.round(clamped));
    }

    function commitValue() {
      if (cancelingIme) return;
      const cleaned = sanitizeNumericString(el.value, cleanOpts);
      const parsed =
        cleaned === "" || cleaned === "-" || cleaned === "." || cleaned === "-."
          ? fallback
          : Number(cleaned);
      const safe = Number.isFinite(parsed) ? Math.max(min, Math.min(max, parsed)) : fallback;
      const formatted = formatValue(safe);
      el.value = formatted;
      lastValid = formatted;
      if (onCommit) onCommit(Number(formatted));
    }

    function enforceNow(forceDropIme = false) {
      const raw = el.value;
      const cleaned = sanitizeNumericString(raw, cleanOpts);
      if (raw !== cleaned) {
        const selStart = el.selectionStart ?? cleaned.length;
        const prefixClean = sanitizeNumericString(raw.slice(0, selStart), cleanOpts);
        const caret = Math.min(prefixClean.length, cleaned.length);
        el.value = cleaned;
        lastValid = cleaned;
        if (forceDropIme) {
          // Force Windows Vietnamese IME (Telex/VNI) to immediately drop underlined text
          cancelingIme = true;
          try {
            el.blur();
            el.focus();
            el.setSelectionRange(caret, caret);
          } catch {
            /* ignore */
          }
          cancelingIme = false;
        } else {
          try {
            el.setSelectionRange(caret, caret);
          } catch {
            /* ignore */
          }
        }
      } else {
        lastValid = cleaned;
      }
    }

    el.addEventListener("keydown", (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey) return;

      if (e.key === "ArrowUp" || e.key === "ArrowDown") {
        e.preventDefault();
        const cur = Number(sanitizeNumericString(el.value, cleanOpts));
        const base = Number.isFinite(cur) ? cur : fallback;
        const delta = e.key === "ArrowUp" ? step : -step;
        const next = Math.round((base + delta) / step) * step;
        const formatted = formatValue(next);
        el.value = formatted;
        lastValid = formatted;
        if (onCommit) onCommit(Number(formatted));
        return;
      }

      if (e.key === "Enter") {
        commitValue();
        return;
      }

      if (navKeys.has(e.key)) return;

      // Immediately block physical letter keys even when IME reports key === "Process"
      if (typeof e.code === "string" && /^Key[A-Z]$/.test(e.code)) {
        e.preventDefault();
        return;
      }

      if (e.key === "Process" || e.isComposing) {
        const isDigitCode =
          typeof e.code === "string" &&
          (/^(Digit|Numpad)[0-9]$/.test(e.code) ||
            (allowDecimal && (e.code === "Period" || e.code === "NumpadDecimal" || e.code === "Comma")) ||
            (allowNegative && (e.code === "Minus" || e.code === "NumpadSubtract")));
        if (!isDigitCode) {
          e.preventDefault();
        }
        return;
      }

      if (e.key.length === 1) {
        const ch = e.key;
        if (ch >= "0" && ch <= "9") return;
        const selStart = el.selectionStart ?? 0;
        const selEnd = el.selectionEnd ?? 0;
        const remaining = el.value.slice(0, selStart) + el.value.slice(selEnd);

        if (allowDecimal && (ch === "." || ch === ",")) {
          if (remaining.includes(".")) {
            e.preventDefault();
          }
          return;
        }
        if (allowNegative && ch === "-") {
          if (selStart !== 0 || remaining.includes("-")) {
            e.preventDefault();
          }
          return;
        }
        e.preventDefault();
      }
    });

    el.addEventListener("beforeinput", (e) => {
      if (e.inputType && e.inputType.startsWith("delete")) return;
      if (typeof e.data === "string" && e.data.length > 0) {
        const allowedRe = allowDecimal
          ? allowNegative
            ? /^[0-9.,-]+$/
            : /^[0-9.,]+$/
          : allowNegative
          ? /^[0-9-]+$/
          : /^[0-9]+$/;
        if (!allowedRe.test(e.data)) {
          e.preventDefault();
        }
      }
    });

    el.addEventListener("compositionupdate", () => {
      enforceNow(true);
    });

    el.addEventListener("compositionend", () => {
      enforceNow(false);
    });

    el.addEventListener("input", (e) => {
      enforceNow(Boolean(e.isComposing));
    });

    el.addEventListener("paste", (e) => {
      e.preventDefault();
      const text = (e.clipboardData && e.clipboardData.getData("text")) || "";
      const selStart = el.selectionStart ?? el.value.length;
      const selEnd = el.selectionEnd ?? el.value.length;
      const before = el.value.slice(0, selStart);
      const merged = before + text + el.value.slice(selEnd);
      const cleaned = sanitizeNumericString(merged, cleanOpts);
      el.value = cleaned;
      lastValid = cleaned;
      const caret = Math.min(
        sanitizeNumericString(before + text, cleanOpts).length,
        cleaned.length
      );
      try {
        el.setSelectionRange(caret, caret);
      } catch {
        /* ignore */
      }
    });

    el.addEventListener("drop", (e) => {
      e.preventDefault();
    });

    el.addEventListener("blur", () => {
      commitValue();
    });

    return {
      commit: commitValue,
      getLastValid: () => lastValid,
    };
  }

  root.PrecisionTimer = {
    measureClockResolution,
    calibrateSpinRate,
    scheduleSpinWait,
    computeCristianOffset,
    computeSpreadStats,
    fmtMs,
    fmtSignedMs,
    sanitizeNumericString,
    bindStrictNumberInput,
  };
})(typeof globalThis !== "undefined" ? globalThis : self);
