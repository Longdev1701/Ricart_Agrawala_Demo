import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { CsConfigModal } from "./components/CsConfigModal";
import { DagDetailModal } from "./components/DagDetailModal";
import {
  Activity,
  AlertOctagon,
  AlertTriangle,
  ArrowRight,
  ArrowUpRight,
  Check,
  ChevronDown,
  Copy,
  Database,
  Download,
  Eye,
  FlaskConical,
  Gauge,
  Grid2x2,
  HeartPulse,
  Layers,
  Moon,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  Search,
  Server,
  Shield,
  ShieldAlert,
  ShieldCheck,
  ShieldOff,
  SlidersHorizontal,
  Sun,
  Terminal,
  Unlock,
  WifiOff,
  X
} from "./components/Icons";
import { TopologyPanel, type TopologyPanelHandle } from "./components/TopologyPanel";
import type {
  ConnectivityReportDto,
  CsConfigDraftPayload,
  CsMode,
  DemoResetResponse,
  FaultMode,
  IngestedEvent,
  LiveSeatDto,
  MonitorInfoDto,
  MonitorWsMessage,
  ResourceId,
  RunMetrics,
  RunSnapshot,
  SandboxRunResponse,
  ShowtimeDto,
  TelemetryEvent,
  TicketDto
} from "./types";

const THEME_STORAGE_KEY = "dc_theme";
const MAX_LIVE_EVENTS = 500;
const MAX_PAUSED_EVENTS = 500;
const MAX_PAUSED_HEARTBEATS = 50;
const MAX_LIVE_HEARTBEATS = 24;

type SandboxStatusKind = "idle" | "busy" | "safe" | "double_booked" | "violation" | "warn" | "error";

interface SandboxBannerState {
  status: SandboxStatusKind;
  text: string;
}

const INITIAL_SANDBOX_STATE: SandboxBannerState = {
  status: "idle",
  text: "Chưa chạy kiểm chứng tranh chấp 4 máy"
};

function shortHost(rawUrl?: string): string {
  if (!rawUrl) return "";
  return rawUrl.replace(/^https?:\/\//, "").replace(/:8080$/, "");
}

function parseBindPort(bindAddr?: string, fallback = "8090"): string {
  if (!bindAddr) return fallback;
  const idx = bindAddr.lastIndexOf(":");
  if (idx === -1) return fallback;
  const p = bindAddr.slice(idx + 1).trim();
  return /^\d+$/.test(p) ? p : fallback;
}

function resolveNodeUrl(rawUrl?: string): string | null {
  if (!rawUrl) return null;
  try {
    const u = new URL(rawUrl);
    if (u.hostname === "127.0.0.1" || u.hostname === "localhost") {
      u.hostname = window.location.hostname;
    }
    return u.toString();
  } catch {
    return rawUrl;
  }
}

/** Bounded fetch helper with AbortController timeout so slow/hung peers never pile up (#D8). */
async function fetchWithTimeout(
  url: string,
  init: RequestInit = {},
  timeoutMs = 5000
): Promise<Response> {
  const ctrl = new AbortController();
  const externalSignal = init.signal;
  const onExternalAbort = () => ctrl.abort();
  if (externalSignal) {
    if (externalSignal.aborted) {
      ctrl.abort();
    } else {
      externalSignal.addEventListener("abort", onExternalAbort, { once: true });
    }
  }
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    return await fetch(url, { ...init, signal: ctrl.signal });
  } finally {
    clearTimeout(timer);
    if (externalSignal) {
      externalSignal.removeEventListener("abort", onExternalAbort);
    }
  }
}

/** HTTP LAN-safe clipboard copy with textarea fallback (#98). */
async function copyTextReliable(text: string): Promise<boolean> {
  if (typeof navigator !== "undefined" && navigator.clipboard && window.isSecureContext) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      /* fallback below */
    }
  }
  try {
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.focus();
    ta.select();
    const ok = document.execCommand("copy");
    document.body.removeChild(ta);
    return ok;
  } catch {
    return false;
  }
}

function badgeStyle(kind: string, light: boolean): React.CSSProperties {
  if (kind.includes("REQUEST"))
    return light
      ? { background: "#e0f2fe", color: "#0369a1" }
      : { background: "rgba(56,189,248,0.16)", color: "#7dd3fc" };
  if (kind.includes("REPLY"))
    return light
      ? { background: "#f3e8ff", color: "#6b21a8" }
      : { background: "rgba(192,132,252,0.18)", color: "#e9d5ff" };
  if (["ENTER_CS", "BOOKING_SUCCESS", "EPOCH_CHANGED", "NODE_REJOINED"].includes(kind))
    return light
      ? { background: "#dcfce7", color: "#15803d" }
      : { background: "rgba(34,197,94,0.18)", color: "#86efac" };
  if (["DEMO_SESSION_RESET", "NODE_STARTED"].includes(kind))
    return light
      ? { background: "#f1f5f9", color: "#475569" }
      : { background: "rgba(148,163,184,0.16)", color: "#cbd5e1" };
  if (kind === "EXIT_CS")
    return light
      ? { background: "#e0e7ff", color: "#3730a3" }
      : { background: "rgba(99,102,241,0.2)", color: "#c7d2fe" };
  if (["PEER_SUSPECTED", "LEASE_EXPIRED", "NODE_JOINING", "WAIT_TIMEOUT", "TELEMETRY_DROPPED"].includes(kind))
    return light
      ? { background: "#fef3c7", color: "#b45309" }
      : { background: "rgba(245,158,11,0.18)", color: "#fcd34d" };
  if (["BOOKING_REJECTED", "BOOKING_ERROR", "FENCING_REJECTED", "FAULT_INJECTED", "REJOIN_REQUIRED"].includes(kind))
    return light
      ? { background: "#fee2e2", color: "#b91c1c" }
      : { background: "rgba(239,68,68,0.2)", color: "#fca5a5" };
  if (kind === "HEARTBEAT")
    return light
      ? { background: "#f0fdfa", color: "#0f766e" }
      : { background: "rgba(20,184,166,0.16)", color: "#5eead4" };
  return light
    ? { background: "#f1f5f9", color: "#475569" }
    : { background: "rgba(100,116,139,0.2)", color: "#cbd5e1" };
}

type SeatLabelResolver = (showtimeId: number, seatId: number) => string | undefined;

function formatResourceTag(res: ResourceId, resolveSeatLabel: SeatLabelResolver): string {
  const lbl = resolveSeatLabel(res.showtime_id, res.seat_id);
  return `#${res.showtime_id}:${lbl ?? res.seat_id}`;
}

/** Covers ALL 24 EventKind variants with human-readable Vietnamese diagnostics & real seat labels (#D7). */
function formatEventSummary(
  e: TelemetryEvent,
  resolveSeatLabel: SeatLabelResolver
): { actor: string; detail: string; seatLabel: string } {
  const d = e.data || {};
  const dataSeatLabel = typeof d.seat_label === "string" && d.seat_label.trim() ? d.seat_label.trim() : undefined;
  const resolvedLabel = e.resource
    ? dataSeatLabel ?? resolveSeatLabel(e.resource.showtime_id, e.resource.seat_id)
    : undefined;
  const resTag = e.resource ? `#${e.resource.showtime_id}:${resolvedLabel ?? e.resource.seat_id}` : "";
  const res = resTag ? `(${resTag}) ` : "";
  const seatLabel = resolvedLabel ?? "";

  switch (e.kind) {
    case "REQUEST_CREATED":
      return {
        actor: `N${e.node_id}→ALL`,
        detail: `${res}Tạo REQUEST(ts=${d.request_ts ?? e.clock}) • cần ${d.expected_replies ?? "?"} REPLY`,
        seatLabel
      };
    case "REQUEST_SENT":
      return {
        actor: `N${e.node_id}→N${e.peer_id ?? "?"}`,
        detail: `${res}Gửi REQUEST(ts=${d.request_ts ?? e.clock})`,
        seatLabel
      };
    case "REQUEST_RECEIVED":
      return {
        actor: `N${e.peer_id ?? "?"}→N${e.node_id}`,
        detail: `${res}Nhận REQUEST(ts=${d.request_ts ?? e.clock})`,
        seatLabel
      };
    case "REPLY_DEFERRED": {
      const ownInfo = d.own_state
        ? `đang ${String(d.own_state)}${d.own_ts != null ? `(ts=${d.own_ts})` : ""}`
        : "đang HELD/WANTED";
      return {
        actor: `N${e.node_id} DEFER N${e.peer_id ?? "?"}`,
        detail: `${res}Tranh chấp tài nguyên (${ownInfo}) → Trì hoãn REPLY cho N${e.peer_id ?? "?"}(ts=${d.request_ts ?? "?"})${d.deferred_count != null ? ` · Hàng đợi hoãn: ${d.deferred_count}` : ""}`,
        seatLabel
      };
    }
    case "REPLY_SENT":
      return {
        actor: `N${e.node_id}→N${e.peer_id ?? "?"}`,
        detail: `${res}Trả REPLY cho N${e.peer_id ?? "?"}${d.request_ts != null ? ` (req_ts=${d.request_ts})` : ""}`,
        seatLabel
      };
    case "REPLY_RECEIVED": {
      const gotArr = Array.isArray(d.received_peers) ? (d.received_peers as number[]).map((p) => `N${p}`).join(",") : "";
      const pendArr = Array.isArray(d.pending_peers) ? (d.pending_peers as number[]).map((p) => `N${p}`).join(",") : "";
      const prog =
        d.replies_received != null && d.replies_expected != null
          ? ` | REPLY ${d.replies_received}/${d.replies_expected} (OK:${gotArr || "—"}${pendArr ? ` | Chờ:${pendArr}` : " → Đủ điều kiện vào CS"})`
          : "";
      const tsTxt = d.request_ts != null ? ` (ts=${d.request_ts})` : "";
      return {
        actor: `N${e.peer_id ?? "?"}→N${e.node_id}`,
        detail: `${res}Nhận REPLY từ N${e.peer_id ?? "?"}${tsTxt}${prog}`,
        seatLabel
      };
    }
    case "ENTER_CS": {
      const gotArr = Array.isArray(d.received_peers) ? (d.received_peers as number[]).map((p) => `N${p}`).join(",") : "";
      const repInfo =
        d.replies_received != null && d.replies_expected != null
          ? ` • Đủ ${d.replies_received}/${d.replies_expected} REPLY${gotArr ? ` (${gotArr})` : ""}`
          : "";
      const tag =
        d.contention_detected === true
          ? " · Có tranh chấp (RA)"
          : d.contention_detected === false
          ? " · Không tranh chấp (Fast-Path)"
          : "";
      return {
        actor: `N${e.node_id}→PG`,
        detail: `${res}Vào CS (HELD) · ts=${d.request_ts ?? e.clock}${repInfo}${tag} · Fencing #${d.fencing_token ?? 0}`,
        seatLabel
      };
    }
    case "EXIT_CS":
      return {
        actor: `N${e.node_id}`,
        detail: `${res}Giải phóng CS (RELEASED) · Gửi ${d.deferred_count ?? 0} REPLY bị trì hoãn`,
        seatLabel
      };
    case "LEASE_EXPIRED":
      return {
        actor: `N${e.node_id}`,
        detail: `${res}Hết hạn CS Lease TTL → Thu hồi quyền CS & gửi ${d.deferred_count ?? 0} REPLY bị trì hoãn`,
        seatLabel
      };
    case "BOOKING_SUCCESS":
      return {
        actor: `N${e.node_id}→PG`,
        detail: `${res}COMMIT vé thành công vào PG 127.0.0.1`,
        seatLabel
      };
    case "BOOKING_REJECTED":
      return {
        actor: `N${e.node_id}→PG`,
        detail: `${res}Từ chối (${String(d.reason ?? d.outcome ?? "SEAT_TAKEN")})`,
        seatLabel
      };
    case "BOOKING_ERROR":
      return {
        actor: `N${e.node_id}→PG`,
        detail: `${res}Lỗi Storage/DB (${String(d.error_code ?? d.error ?? "DB_ERR")})`,
        seatLabel
      };
    case "FENCING_REJECTED":
      return {
        actor: `PG BLOCK N${e.node_id}`,
        detail: `${res}Từ chối ghi trễ (Zombie Write) qua Fencing Token #${d.fencing_token ?? "?"}`,
        seatLabel
      };
    case "WAIT_TIMEOUT":
      return {
        actor: `N${e.node_id}`,
        detail: `${res}Chờ REPLY quá ${d.waited_ms ?? 5000}ms → BLOCKED (vẫn giữ WANTED)`,
        seatLabel
      };
    case "TELEMETRY_DROPPED":
      return {
        actor: `N${e.node_id}`,
        detail: `Rơi ${d.dropped_count ?? "?"} sự kiện telemetry do quá tải kênh`,
        seatLabel
      };
    case "FAULT_INJECTED":
      return {
        actor: `N${e.node_id}`,
        detail: `Đổi trạng thái sự cố cục bộ: ${String(d.fault ?? "?")}`,
        seatLabel
      };
    case "PEER_SUSPECTED":
      return {
        actor: `N${e.node_id}`,
        detail: `Heartbeat N${e.peer_id ?? "?"} quá hạn (${d.elapsed_ms ?? 3000}ms) → SUSPECTED`,
        seatLabel
      };
    case "EPOCH_CHANGED":
      return {
        actor: `CLUSTER`,
        detail: `Đổi Epoch ${e.epoch} • Thành viên: (${Array.isArray(d.active_members) ? d.active_members.join(",") : ""})`,
        seatLabel
      };
    case "NODE_JOINING":
      return {
        actor: `N${e.node_id}→ALL`,
        detail: `Bước 1 Dynamic Re-join (is_synced=false): phát JOIN`,
        seatLabel
      };
    case "NODE_REJOINED":
      return {
        actor: `N${e.node_id}`,
        detail: `Hoàn tất Dynamic Re-join (Ep ${e.epoch}, Clk ${e.clock}, is_synced=true)`,
        seatLabel
      };
    case "REJOIN_REQUIRED":
      return {
        actor: `N${e.node_id}→N${e.peer_id ?? "?"}`,
        detail: `${res}Từ chối gói tin từ nút ngoài Epoch hiện hành → Gửi REJOIN_REQUIRED (Ep ${d.current_epoch ?? e.epoch})`,
        seatLabel
      };
    case "DEMO_SESSION_RESET":
      return {
        actor: `L5→N${e.node_id}`,
        detail: `Reset phiên ${e.run_id} (mode=${d.fault_mode ?? "?"}, cs=${d.cs_mode ?? "AUTO"})`,
        seatLabel
      };
    case "NODE_STARTED":
      return {
        actor: `N${e.node_id}`,
        detail: `Khởi động${d.node_label ? ` '${d.node_label}'` : ""} tại ${d.bind_addr ?? ""} (mode=${d.fault_mode ?? "?"})`,
        seatLabel
      };
    case "HEARTBEAT":
      return {
        actor: `N${e.node_id} HB ALL`,
        detail: `Heartbeat FD (1s) • active=(${Array.isArray(d.active_members) ? d.active_members.join(",") : ""})`,
        seatLabel
      };
    default:
      return {
        actor: `N${e.node_id}`,
        detail: `${res}${Object.keys(d).length ? JSON.stringify(d) : e.kind}`,
        seatLabel
      };
  }
}

function nextMonotonicRunId(currentRunId?: string | null, lastCounter = 1): { nextRunId: string; nextCounter: number } {
  const m = currentRunId?.match(/(\d+)$/);
  const parsed = m ? parseInt(m[1], 10) : 0;
  const nextCounter = Math.max(parsed, lastCounter) + 1;
  return { nextRunId: `demo-${String(nextCounter).padStart(3, "0")}`, nextCounter };
}

function mergeEventsDedup(lists: IngestedEvent[][], limit: number): IngestedEvent[] {
  const map = new Map<number, IngestedEvent>();
  for (const list of lists) {
    for (const ie of list) {
      map.set(ie.ingest_seq, ie);
    }
  }
  return Array.from(map.values())
    .sort((a, b) => b.ingest_seq - a.ingest_seq)
    .slice(0, limit);
}

export default function App() {
  const [light, setLight] = useState<boolean>(() => localStorage.getItem(THEME_STORAGE_KEY) !== "dark");
  const [toolsOpen, setToolsOpen] = useState(false);
  const [meshOpen, setMeshOpen] = useState(false);
  const toolsRef = useRef<HTMLDivElement | null>(null);
  const meshRef = useRef<HTMLDivElement | null>(null);
  const [snapshot, setSnapshot] = useState<RunSnapshot | null>(null);
  const [metrics, setMetrics] = useState<RunMetrics | null>(null);
  const [conn, setConn] = useState<ConnectivityReportDto | null>(null);
  const [monitorInfo, setMonitorInfo] = useState<MonitorInfoDto | null>(null);
  const [apiBanner, setApiBanner] = useState<string | null>(null);
  const [copiedIp, setCopiedIp] = useState(false);
  const [showtimes, setShowtimes] = useState<ShowtimeDto[]>([]);
  const [showtimeId, setShowtimeId] = useState<number | null>(null);
  const [seats, setSeats] = useState<LiveSeatDto[]>([]);
  const [seatLabelMap, setSeatLabelMap] = useState<Map<string, string>>(() => new Map());
  const [seatIdFallbackMap, setSeatIdFallbackMap] = useState<Map<number, string>>(() => new Map());

  // Authoritative cluster configuration synced from backend (NEVER mutated by cancelled modal drafts #D5)
  const [faultMode, setFaultMode] = useState<FaultMode>("STRICT_RA");
  const [liveCsMode, setLiveCsMode] = useState<CsMode>("AUTO");
  const [liveCsHoldMs, setLiveCsHoldMs] = useState<number>(0);
  const [liveLeaseTtlMs, setLiveLeaseTtlMs] = useState<number>(5000);

  // Event log filters & pause state (#D4)
  const [logNodeFilter, setLogNodeFilter] = useState("ALL");
  const [logCatFilter, setLogCatFilter] = useState("ALL");
  const [logSearch, setLogSearch] = useState("");
  const [logPaused, setLogPaused] = useState(false);
  const [frozenEvents, setFrozenEvents] = useState<IngestedEvent[] | null>(null);
  const [pausedEventCount, setPausedEventCount] = useState(0);
  const [pausedHbCount, setPausedHbCount] = useState(0);
  const [showHeartbeats, setShowHeartbeats] = useState(false);

  // Action busy flags & modals
  const [sandboxState, setSandboxState] = useState<SandboxBannerState>(INITIAL_SANDBOX_STATE);
  const [sandboxBusy, setSandboxBusy] = useState(false);
  const [resetBusy, setResetBusy] = useState(false);
  const [csBusy, setCsBusy] = useState(false);
  const [connBusy, setConnBusy] = useState(false);
  const [csModalOpen, setCsModalOpen] = useState(false);
  const [dagModalOpen, setDagModalOpen] = useState(false);

  const [wsConnected, setWsConnected] = useState(false);
  const [liveEvents, setLiveEvents] = useState<IngestedEvent[]>([]);
  const [liveHeartbeats, setLiveHeartbeats] = useState<IngestedEvent[]>([]);

  // Refs for isolated topology packets (#D8), pause buffering (#D4), watermark & run_id guards (#D3, #D6)
  const topoRef = useRef<TopologyPanelHandle | null>(null);
  const showtimeIdRef = useRef<number | null>(null);
  showtimeIdRef.current = showtimeId;
  const activeShowtimePriceRef = useRef<number>(0);
  const snapshotRunIdRef = useRef<string>("");
  snapshotRunIdRef.current = snapshot?.run_id ?? monitorInfo?.run_id ?? "";
  const runCounterRef = useRef(1);
  const lastWatermarkRef = useRef<{ runId: string; seq: number }>({ runId: "", seq: 0 });
  const refreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const refreshInFlightRef = useRef(false);
  const refreshDirtyRef = useRef(false);
  const copyTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const snapshotPollInFlightRef = useRef(false);
  const connPollInFlightRef = useRef(false);
  const clusterInfoInFlightRef = useRef(false);
  const seatsPollInFlightRef = useRef(false);
  const seatsReqSeqRef = useRef(0);
  const prevFaultModeRef = useRef<FaultMode | null>(null);

  const logPausedRef = useRef(false);
  logPausedRef.current = logPaused;
  const pausedBufferRef = useRef<IngestedEvent[]>([]);
  const pausedHbBufferRef = useRef<IngestedEvent[]>([]);

  const clearPauseBuffers = useCallback(() => {
    pausedBufferRef.current = [];
    pausedHbBufferRef.current = [];
    setPausedEventCount(0);
    setPausedHbCount(0);
    setFrozenEvents(null);
    setLogPaused(false);
  }, []);

  const registerSeatLabels = useCallback((stId: number, seatList: LiveSeatDto[]) => {
    if (!seatList.length) return;
    setSeatLabelMap((prev) => {
      let changed = false;
      const next = new Map(prev);
      for (const s of seatList) {
        const key = `${stId}:${s.seat_id}`;
        if (next.get(key) !== s.label) {
          next.set(key, s.label);
          changed = true;
        }
      }
      return changed ? next : prev;
    });
    setSeatIdFallbackMap((prev) => {
      let changed = false;
      const next = new Map(prev);
      for (const s of seatList) {
        if (next.get(s.seat_id) !== s.label) {
          next.set(s.seat_id, s.label);
          changed = true;
        }
      }
      return changed ? next : prev;
    });
  }, []);

  const resolveSeatLabel = useCallback<SeatLabelResolver>(
    (stId: number, seatId: number) => seatLabelMap.get(`${stId}:${seatId}`) ?? seatIdFallbackMap.get(seatId),
    [seatLabelMap, seatIdFallbackMap]
  );

  // Cleanup timers on unmount
  useEffect(() => {
    return () => {
      if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
      if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
    };
  }, []);

  useEffect(() => {
    document.body.classList.toggle("theme-dark", !light);
    localStorage.setItem(THEME_STORAGE_KEY, light ? "light" : "dark");
  }, [light]);

  useEffect(() => {
    const onStorage = (e: StorageEvent) => {
      if (e.key === THEME_STORAGE_KEY && e.newValue) {
        setLight(e.newValue !== "dark");
      }
    };
    window.addEventListener("storage", onStorage);
    return () => window.removeEventListener("storage", onStorage);
  }, []);

  useEffect(() => {
    if (!toolsOpen && !meshOpen) return;
    const onMouseDown = (e: MouseEvent) => {
      const target = e.target as Node;
      if (toolsOpen && toolsRef.current && !toolsRef.current.contains(target)) {
        setToolsOpen(false);
      }
      if (meshOpen && meshRef.current && !meshRef.current.contains(target)) {
        setMeshOpen(false);
      }
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setToolsOpen(false);
        setMeshOpen(false);
      }
    };
    document.addEventListener("mousedown", onMouseDown);
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("mousedown", onMouseDown);
      document.removeEventListener("keydown", onKeyDown);
    };
  }, [toolsOpen, meshOpen]);

  const applySnapshotMonotonic = useCallback((next: RunSnapshot) => {
    const prev = lastWatermarkRef.current;
    if (prev.runId === next.run_id && next.watermark_seq < prev.seq) {
      return;
    }
    lastWatermarkRef.current = { runId: next.run_id, seq: next.watermark_seq };
    snapshotRunIdRef.current = next.run_id;
    setSnapshot(next);
  }, []);

  const fetchSnapshot = useCallback(async (skipIfBusy = false) => {
    if (skipIfBusy && snapshotPollInFlightRef.current) return;
    snapshotPollInFlightRef.current = true;
    try {
      const [rSnap, rMet] = await Promise.all([
        fetchWithTimeout("/api/snapshot", {}, 4000),
        fetchWithTimeout("/api/metrics", {}, 4000).catch(() => null)
      ]);
      if (rSnap.ok) {
        const snap: RunSnapshot = await rSnap.json();
        applySnapshotMonotonic(snap);
        setApiBanner(null);
      } else {
        setApiBanner(`Monitor API /api/snapshot lỗi HTTP ${rSnap.status}`);
      }
      if (rMet && rMet.ok) {
        setMetrics(await rMet.json());
      }
    } catch {
      setApiBanner("Mất kết nối tới Monitor Backend");
    } finally {
      snapshotPollInFlightRef.current = false;
    }
  }, [applySnapshotMonotonic]);

  const fetchSeats = useCallback(
    async (stId: number | null, signal?: AbortSignal, skipIfBusy = false) => {
      if (!stId) return;
      if (skipIfBusy && seatsPollInFlightRef.current) return;
      seatsPollInFlightRef.current = true;
      const reqSeq = ++seatsReqSeqRef.current;
      try {
        const r = await fetchWithTimeout(`/api/showtimes/${stId}/live-seats`, { signal }, 4000);
        if (r.ok && showtimeIdRef.current === stId && reqSeq === seatsReqSeqRef.current) {
          const data = await r.json();
          const list: LiveSeatDto[] = Array.isArray(data.seats) ? data.seats : [];
          setSeats(list);
          registerSeatLabels(stId, list);
        }
      } catch {
        /* ignore abort or transient timeout */
      } finally {
        if (reqSeq === seatsReqSeqRef.current) {
          seatsPollInFlightRef.current = false;
        }
      }
    },
    [registerSeatLabels]
  );

  // 200ms trailing-debounced, single-in-flight refresh scheduler
  const scheduleRefresh = useCallback(() => {
    if (refreshInFlightRef.current) {
      refreshDirtyRef.current = true;
      return;
    }
    if (refreshTimerRef.current) return;
    refreshTimerRef.current = setTimeout(async () => {
      refreshTimerRef.current = null;
      refreshInFlightRef.current = true;
      refreshDirtyRef.current = false;
      try {
        await Promise.all([fetchSnapshot(), fetchSeats(showtimeIdRef.current)]);
      } finally {
        refreshInFlightRef.current = false;
        if (refreshDirtyRef.current) {
          scheduleRefresh();
        }
      }
    }, 200);
  }, [fetchSnapshot, fetchSeats]);

  // Authoritative cluster mode & CS config comes ONLY from `/api/cluster/info`
  const fetchClusterInfo = useCallback(async (skipIfBusy = false) => {
    if (skipIfBusy && clusterInfoInFlightRef.current) return;
    clusterInfoInFlightRef.current = true;
    try {
      const r = await fetchWithTimeout("/api/cluster/info", {}, 4000);
      if (r.ok) {
        const info: MonitorInfoDto = await r.json();
        setMonitorInfo(info);
        if (info.fault_mode) {
          const prevMode = prevFaultModeRef.current;
          prevFaultModeRef.current = info.fault_mode;
          setFaultMode(info.fault_mode);
          if (info.fault_mode === "FD_LEASE") {
            if (prevMode !== "FD_LEASE") setShowHeartbeats(true);
          } else {
            setShowHeartbeats(false);
            setLiveHeartbeats([]);
          }
        }
        if (info.cs_mode) setLiveCsMode(info.cs_mode);
        if (typeof info.cs_hold_ms === "number") setLiveCsHoldMs(info.cs_hold_ms);
        if (typeof info.lease_ttl_ms === "number") setLiveLeaseTtlMs(info.lease_ttl_ms);
      }
    } catch {
      /* ignore transient timeout */
    } finally {
      clusterInfoInFlightRef.current = false;
    }
  }, []);

  const fetchConnectivity = useCallback(async (forceLive = false, skipIfBusy = false) => {
    if (!forceLive && skipIfBusy && connPollInFlightRef.current) return;
    connPollInFlightRef.current = true;
    if (forceLive) setConnBusy(true);
    try {
      const r = await fetchWithTimeout(
        forceLive ? "/api/cluster/connectivity/check" : "/api/cluster/connectivity",
        { method: forceLive ? "POST" : "GET" },
        5000
      );
      if (r.ok) {
        const d: ConnectivityReportDto = await r.json();
        setConn(d);
      }
    } catch {
      /* ignore transient timeout */
    } finally {
      connPollInFlightRef.current = false;
      if (forceLive) setConnBusy(false);
    }
  }, []);

  const fetchShowtimes = useCallback(async () => {
    try {
      const r = await fetchWithTimeout("/api/showtimes", {}, 4000);
      if (!r.ok) return;
      const list: ShowtimeDto[] = await r.json();
      setShowtimes(list);
      if (list.length > 0) {
        setShowtimeId((prev) => (prev && list.some((s) => s.id === prev) ? prev : list[0].id));
        // Softly prefetch seat labels for secondary showtimes (max 6) so cross-showtime logs show real labels (#D7)
        list.slice(0, 6).forEach((st) => {
          fetchWithTimeout(`/api/showtimes/${st.id}/live-seats`, {}, 4000)
            .then((res) => (res.ok ? res.json() : null))
            .then((data) => {
              if (data && Array.isArray(data.seats)) {
                registerSeatLabels(st.id, data.seats as LiveSeatDto[]);
              }
            })
            .catch(() => {});
        });
      }
    } catch {
      /* ignore */
    }
  }, [registerSeatLabels]);

  useEffect(() => {
    fetchShowtimes();
    fetchSnapshot();
    fetchConnectivity(false);
    fetchClusterInfo();
    const t1 = setInterval(() => fetchSnapshot(true), 2000);
    const t2 = setInterval(() => fetchConnectivity(false, true), 3500);
    return () => {
      clearInterval(t1);
      clearInterval(t2);
    };
  }, [fetchShowtimes, fetchSnapshot, fetchConnectivity, fetchClusterInfo]);

  useEffect(() => {
    if (!showtimeId) return;
    const ctrl = new AbortController();
    fetchSeats(showtimeId, ctrl.signal, false);
    const t = setInterval(() => fetchSeats(showtimeId, ctrl.signal, true), 2500);
    return () => {
      ctrl.abort();
      clearInterval(t);
    };
  }, [showtimeId, fetchSeats]);

  // Live WebSocket subscription with reconnect catch-up (#D8), run_id guard (#D3), pause buffering (#D4)
  useEffect(() => {
    let closed = false;
    let ws: WebSocket | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;

    const connect = () => {
      if (closed) return;
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      ws = new WebSocket(`${proto}//${window.location.host}/ws/events`);
      ws.onopen = () => {
        setWsConnected(true);
        // Immediately catch up Seats, Connectivity, Cluster Info & Metrics on reconnect (#D8)
        fetchSeats(showtimeIdRef.current);
        fetchConnectivity(false);
        fetchClusterInfo();
        fetchSnapshot();
      };
      ws.onclose = () => {
        setWsConnected(false);
        if (!closed) reconnectTimer = setTimeout(connect, 1500);
      };
      ws.onmessage = (evt) => {
        try {
          const msg = JSON.parse(evt.data) as MonitorWsMessage;
          if (msg.type === "snapshot" && msg.snapshot) {
            applySnapshotMonotonic(msg.snapshot);
            return;
          }
          if (msg.type === "ingest_toggled" && typeof msg.enabled === "boolean") {
            setSnapshot((prev) => (prev ? { ...prev, ingest_enabled: msg.enabled } : prev));
            setConn((prev) => (prev ? { ...prev, ingest_enabled: msg.enabled } : prev));
            scheduleRefresh();
            return;
          }
          if (msg.type === "seat_updated") {
            // Bug #D3: Guard stale old-run seat_updated events!
            if (msg.run_id && snapshotRunIdRef.current && msg.run_id !== snapshotRunIdRef.current) {
              return;
            }
            if (msg.showtime_id === showtimeIdRef.current && msg.seat_id) {
              const nextStatus = msg.db_status ?? "SOLD";
              const actorNodeId = msg.ticket?.booked_by_node ?? msg.node_id;
              setSeats((prev) =>
                prev.map((s) => {
                  if (s.seat_id !== msg.seat_id) return s;
                  let nextTicket: TicketDto | null | undefined = s.ticket;
                  if (msg.ticket) {
                    nextTicket = msg.ticket;
                  } else if (typeof msg.node_id === "number") {
                    nextTicket = {
                      ticket_id: s.ticket?.ticket_id ?? `ws-${msg.showtime_id}-${msg.seat_id}-${msg.node_id}`,
                      request_id: s.ticket?.request_id ?? "",
                      showtime_id: msg.showtime_id,
                      seat_id: msg.seat_id,
                      seat_label: s.label,
                      booked_by_node: msg.node_id,
                      customer_name:
                        nextStatus === "DOUBLE_BOOKED"
                          ? `TRÙNG x${msg.success_count ?? 2} (N${msg.node_id})`
                          : `Guest N${msg.node_id}`,
                      price_vnd: s.ticket?.price_vnd ?? activeShowtimePriceRef.current,
                      created_at: new Date().toISOString()
                    };
                  }
                  const nextOverlay =
                    nextStatus === "SOLD" || nextStatus === "DOUBLE_BOOKED"
                      ? {
                          held_by: null,
                          wanted_by:
                            actorNodeId != null
                              ? s.ra_overlay.wanted_by.filter((w) => w.node_id !== actorNodeId)
                              : s.ra_overlay.wanted_by
                        }
                      : s.ra_overlay;
                  return {
                    ...s,
                    db_status: nextStatus,
                    ticket: nextTicket,
                    ra_overlay: nextOverlay
                  };
                })
              );
            }
            scheduleRefresh();
            return;
          }
          if (msg.type === "event" && msg.event) {
            const e: TelemetryEvent = msg.event;
            const topo = topoRef.current;
            if (topo) {
              if (e.kind === "REQUEST_SENT" && e.peer_id) topo.flashPacket(e.node_id, e.peer_id, "REQUEST");
              else if (e.kind === "REPLY_SENT" && e.peer_id) topo.flashPacket(e.node_id, e.peer_id, "REPLY");
              else if (e.kind === "ENTER_CS" || e.kind === "BOOKING_SUCCESS") topo.flashPacket(e.node_id, "STORAGE", "DB");
              else if (e.kind === "NODE_JOINING") {
                [1, 2, 3, 4].filter((p) => p !== e.node_id).forEach((p) => topo.flashPacket(e.node_id, p, "JOIN"));
              }
            }
            const item: IngestedEvent = { ingest_seq: msg.ingest_seq, event: e };
            if (logPausedRef.current) {
              // Bug #D4: Buffer up to 500 incoming WS events while paused instead of dropping them!
              if (e.kind === "HEARTBEAT") {
                if (!pausedHbBufferRef.current.some((x) => x.ingest_seq === item.ingest_seq)) {
                  pausedHbBufferRef.current = [item, ...pausedHbBufferRef.current].slice(0, MAX_PAUSED_HEARTBEATS);
                  setPausedHbCount(pausedHbBufferRef.current.length);
                }
              } else {
                if (!pausedBufferRef.current.some((x) => x.ingest_seq === item.ingest_seq)) {
                  pausedBufferRef.current = [item, ...pausedBufferRef.current].slice(0, MAX_PAUSED_EVENTS);
                  setPausedEventCount(pausedBufferRef.current.length);
                }
                scheduleRefresh();
              }
            } else {
              if (e.kind === "HEARTBEAT") {
                setLiveHeartbeats((prev) => {
                  if (prev.some((x) => x.ingest_seq === item.ingest_seq)) return prev;
                  return [item, ...prev].slice(0, MAX_LIVE_HEARTBEATS);
                });
              } else {
                setLiveEvents((prev) => {
                  if (prev.some((x) => x.ingest_seq === item.ingest_seq)) return prev;
                  return [item, ...prev].slice(0, MAX_LIVE_EVENTS);
                });
                scheduleRefresh();
              }
            }
            return;
          }
          if (msg.type === "cluster_updated") {
            fetchConnectivity(false);
            fetchClusterInfo();
            return;
          }
          if (msg.type === "cs_config_updated") {
            if (msg.target_node_id == null) {
              if (msg.cs_mode) setLiveCsMode(msg.cs_mode);
              if (typeof msg.cs_hold_ms === "number") setLiveCsHoldMs(msg.cs_hold_ms);
              if (typeof msg.lease_ttl_ms === "number") setLiveLeaseTtlMs(msg.lease_ttl_ms);
            }
            scheduleRefresh();
            return;
          }
          if (msg.type === "demo_reset") {
            const nextRunId = msg.run_id || "";
            lastWatermarkRef.current = { runId: nextRunId, seq: 0 };
            if (nextRunId) snapshotRunIdRef.current = nextRunId;
            setLiveEvents([]);
            setLiveHeartbeats([]);
            clearPauseBuffers();
            if (msg.fault_mode) {
              prevFaultModeRef.current = msg.fault_mode;
              setFaultMode(msg.fault_mode);
              setShowHeartbeats(msg.fault_mode === "FD_LEASE");
            }
            if (msg.cs_mode) setLiveCsMode(msg.cs_mode);
            if (typeof msg.cs_hold_ms === "number") setLiveCsHoldMs(msg.cs_hold_ms);
            if (typeof msg.lease_ttl_ms === "number") setLiveLeaseTtlMs(msg.lease_ttl_ms);
            scheduleRefresh();
            return;
          }
          scheduleRefresh();
        } catch {
          /* ignore malformed frame */
        }
      };
    };
    connect();
    return () => {
      closed = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      ws?.close();
    };
  }, [applySnapshotMonotonic, scheduleRefresh, fetchConnectivity, fetchClusterInfo, fetchSeats, fetchSnapshot, clearPauseBuffers]);

  async function resetCluster(nextMode?: FaultMode) {
    if (resetBusy) return;
    setResetBusy(true);
    setApiBanner(null);
    const modeToUse = nextMode ?? faultMode;
    const { nextRunId, nextCounter } = nextMonotonicRunId(snapshot?.run_id ?? monitorInfo?.run_id, runCounterRef.current);

    try {
      const res = await fetchWithTimeout(
        "/api/demo/reset",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            new_run_id: nextRunId,
            fault_mode: modeToUse,
            suspect_timeout_ms: 3000,
            lease_ttl_ms: liveLeaseTtlMs,
            artificial_delay_ms: 0,
            cs_mode: liveCsMode,
            cs_hold_ms: liveCsHoldMs,
            clear_showtime_id: null
          })
        },
        10000
      );
      const data: DemoResetResponse = await res.json().catch(() => ({}));
      // Bug #D6: Strictly check `res.ok && data.ok === true` BEFORE mutating local state!
      if (!res.ok || data.ok !== true) {
        const failedNodes = data.nodes
          ? Object.entries(data.nodes)
              .filter(([, ok]) => !ok)
              .map(([k]) => k)
              .join(", ")
          : "";
        const errDetail = data.error
          ? data.error
          : `db_ok=${String(data.db_truncated ?? false)}${failedNodes ? ` • Node lỗi: ${failedNodes}` : ""}`;
        setApiBanner(`Reset cụm thất bại (HTTP ${res.status}): ${errDetail}`);
        return;
      }

      runCounterRef.current = nextCounter;
      lastWatermarkRef.current = { runId: nextRunId, seq: 0 };
      snapshotRunIdRef.current = nextRunId;
      setLiveEvents([]);
      setLiveHeartbeats([]);
      clearPauseBuffers();
      prevFaultModeRef.current = modeToUse;
      setShowHeartbeats(modeToUse === "FD_LEASE");
      setSandboxState(INITIAL_SANDBOX_STATE);
      setFaultMode(modeToUse);
      await Promise.all([fetchSnapshot(), fetchSeats(showtimeIdRef.current), fetchConnectivity(true), fetchClusterInfo()]);
    } catch (e) {
      setApiBanner(`Lỗi mạng khi Reset cụm: ${String(e)}`);
    } finally {
      setResetBusy(false);
    }
  }

  const applyCsConfig = useCallback(
    async (draft: CsConfigDraftPayload) => {
      if (csBusy) return;
      setCsBusy(true);
      setApiBanner(null);
      try {
        const res = await fetchWithTimeout(
          "/api/demo/cs-config",
          {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              target_node_id: draft.targetNodeId,
              cs_mode: draft.csMode,
              cs_hold_ms: draft.csHoldMs,
              lease_ttl_ms: draft.leaseTtlMs,
              release_held: false
            })
          },
          6000
        );
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.ok === false) {
          setApiBanner(`Cập nhật cấu hình CS thất bại: ${data.error || `HTTP ${res.status}`}`);
        } else {
          if (draft.targetNodeId === null) {
            setLiveCsMode(draft.csMode);
            setLiveCsHoldMs(draft.csHoldMs);
            setLiveLeaseTtlMs(draft.leaseTtlMs);
          }
          setCsModalOpen(false);
        }
        scheduleRefresh();
      } catch (e) {
        setApiBanner(`Lỗi mạng khi cấu hình CS: ${String(e)}`);
      } finally {
        setCsBusy(false);
      }
    },
    [csBusy, scheduleRefresh]
  );

  // Bug #D5: Release HELD CS ALWAYS sends authoritative live CS config (NEVER cancelled modal drafts!)
  const releaseHeldCs = useCallback(
    async (targetNodeId: number | null = null) => {
      if (csBusy) return;
      setCsBusy(true);
      setApiBanner(null);
      try {
        const res = await fetchWithTimeout(
          "/api/demo/cs-config",
          {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              target_node_id: targetNodeId,
              cs_mode: liveCsMode,
              cs_hold_ms: liveCsHoldMs,
              lease_ttl_ms: liveLeaseTtlMs,
              release_held: true
            })
          },
          6000
        );
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.ok === false) {
          setApiBanner(`Giải phóng CS thất bại: ${data.error || `HTTP ${res.status}`}`);
        }
        scheduleRefresh();
      } catch (e) {
        setApiBanner(`Lỗi mạng khi giải phóng CS: ${String(e)}`);
      } finally {
        setCsBusy(false);
      }
    },
    [csBusy, liveCsMode, liveCsHoldMs, liveLeaseTtlMs, scheduleRefresh]
  );

  async function toggleIngest() {
    setApiBanner(null);
    const next = !(snapshot?.ingest_enabled ?? true);
    try {
      const res = await fetchWithTimeout(
        "/api/demo/ingest-toggle",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ enabled: next })
        },
        4000
      );
      if (!res.ok) {
        setApiBanner(`Không bật/tắt được Collector (HTTP ${res.status})`);
      }
      fetchSnapshot();
    } catch (e) {
      setApiBanner(`Lỗi mạng khi đổi Collector: ${String(e)}`);
    }
  }

  const firstAvailableSeat = useMemo(() => seats.find((s) => s.db_status === "AVAILABLE") ?? null, [seats]);

  async function runUnifiedFourContention() {
    if (sandboxBusy || !showtimeId || !firstAvailableSeat) return;
    setSandboxBusy(true);
    setApiBanner(null);
    const targetSeat = firstAvailableSeat;
    setSandboxState({
      status: "busy",
      text: `Đang thực thi kiểm thử tranh chấp đồng thời trên ghế ${targetSeat.label}...`
    });

    const sandboxMode = faultMode === "RA_OFF" ? "RA_OFF" : "RA_ON";
    // Bug #D3: Only flash DB flying packets for registered & online nodes (never fabricate for offline peers!)
    if (sandboxMode === "RA_OFF" && topoRef.current) {
      let activeIds: number[] = [];
      if (conn?.nodes) {
        activeIds = conn.nodes
          .filter((n) => Boolean(n.url) && n.monitor_reachable && n.active_fault !== "DEAD")
          .map((n) => n.node_id);
      } else if (monitorInfo?.registered_nodes) {
        activeIds = Object.keys(monitorInfo.registered_nodes)
          .map((k) => Number(k))
          .filter((n) => Number.isInteger(n) && n >= 1 && n <= 4);
      }
      activeIds.forEach((id) => topoRef.current?.flashPacket(id, "STORAGE", "DB"));
    }

    try {
      const r = await fetchWithTimeout(
        "/api/demo/sandbox-run",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            mode: sandboxMode,
            showtime_id: showtimeId,
            seat_id: targetSeat.seat_id
          })
        },
        20000
      );
      const d: SandboxRunResponse = await r.json().catch(() => ({}));
      if (!r.ok) {
        setSandboxState({
          status: "error",
          text: `Lỗi kiểm thử tranh chấp: ${d.error || `HTTP ${r.status}`}`
        });
        return;
      }

      const entries = Object.entries(d.outcomes || {});
      const total = Math.max(1, entries.length);
      const sc: number = d.success_count ?? 0;
      const participants =
        typeof d.participants === "number"
          ? d.participants
          : entries.filter(([, v]) => v !== "OFFLINE").length;

      if (sc === 0) {
        const detail = entries.map(([k, v]) => `${k}:${String(v)}`).join(", ");
        setSandboxState({
          status: "warn",
          text: `0/${total} nút thành công (${detail || "không có nút trực tuyến"})`
        });
      } else if (sc > 1) {
        if (sandboxMode === "RA_OFF") {
          setSandboxState({
            status: "double_booked",
            text: `RA_OFF (TC17): ${sc}/${total} nút ghi đồng thời trên ${targetSeat.label} — Vi phạm loại trừ tương hỗ (Double Booking)`
          });
        } else {
          setSandboxState({
            status: "violation",
            text: `VI PHẠM LOẠI TRỪ TƯƠNG HỖ (${faultMode}): ${sc}/${total} nút cùng ghi trên ${targetSeat.label}`
          });
        }
      } else if (sandboxMode === "RA_OFF") {
        // Bug #D3: Accurately distinguish <2 online nodes vs node errors vs REJECTED!
        const errorEntries = entries.filter(([, v]) => v !== "SUCCESS" && v !== "REJECTED" && v !== "OFFLINE");
        const rejectedEntries = entries.filter(([, v]) => v === "REJECTED");
        if (participants < 2) {
          setSandboxState({
            status: "warn",
            text: `RA_OFF: 1/${total} thành công — chỉ có 1 nút trực tuyến (cần ≥ 2 nút để tạo tranh chấp)`
          });
        } else if (errorEntries.length > 0) {
          const errList = errorEntries.map(([k, v]) => `${k}:${String(v)}`).join(", ");
          setSandboxState({
            status: "warn",
            text: `RA_OFF: 1/${total} thành công — ${errorEntries.length} nút phát sinh lỗi (${errList})`
          });
        } else if (rejectedEntries.length > 0) {
          setSandboxState({
            status: "warn",
            text: `RA_OFF: 1/${total} thành công — ${rejectedEntries.length} nút bị từ chối (không hội tụ đồng thời tại read-barrier)`
          });
        } else {
          setSandboxState({
            status: "warn",
            text: `RA_OFF: 1/${total} thành công (${participants} nút tham gia)`
          });
        }
      } else {
        setSandboxState({
          status: "safe",
          text: `${faultMode} (TC18): 1/${total} nút xác nhận trên ${targetSeat.label} — Đảm bảo loại trừ tương hỗ (0 Double Booking)`
        });
      }
      scheduleRefresh();
    } catch (e) {
      setSandboxState({
        status: "error",
        text: `Lỗi mạng khi thực thi kiểm thử: ${String(e)}`
      });
    } finally {
      setSandboxBusy(false);
    }
  }

  // Dynamic seat rows & column count from live seats
  const { seatRows, maxSeatCols } = useMemo(() => {
    const rowMap = new Map<string, LiveSeatDto[]>();
    for (const s of seats) {
      const letter = s.label.replace(/[0-9]+$/, "") || "A";
      const arr = rowMap.get(letter) ?? [];
      arr.push(s);
      rowMap.set(letter, arr);
    }
    const sortedLetters = Array.from(rowMap.keys()).sort();
    let maxCols = 8;
    const rows = sortedLetters.map((letter) => {
      const list = (rowMap.get(letter) ?? []).sort((a, b) => a.label.localeCompare(b.label, undefined, { numeric: true }));
      if (list.length > maxCols) maxCols = list.length;
      return { letter, list };
    });
    return { seatRows: rows, maxSeatCols: maxCols };
  }, [seats]);

  const activeShowtime = showtimes.find((s) => s.id === showtimeId);
  activeShowtimePriceRef.current = activeShowtime?.price_vnd ?? 0;

  const unpausedMergedEvents = useMemo(() => {
    const curRunId = snapshot?.run_id;
    const snapEvs = snapshot?.recent_events ?? [];
    const curLive = curRunId ? liveEvents.filter((ie) => ie.event.run_id === curRunId) : liveEvents;
    const curHb =
      faultMode === "FD_LEASE" && showHeartbeats
        ? curRunId
          ? liveHeartbeats.filter((ie) => ie.event.run_id === curRunId)
          : liveHeartbeats
        : [];
    return mergeEventsDedup([snapEvs, curLive, curHb], MAX_LIVE_EVENTS + MAX_LIVE_HEARTBEATS);
  }, [snapshot, liveEvents, liveHeartbeats, faultMode, showHeartbeats]);

  // Bug #D4: When paused, render from frozenEvents snapshot so snapshot polling NEVER mutates the log!
  const displayedBaseEvents = logPaused && frozenEvents !== null ? frozenEvents : unpausedMergedEvents;

  const toggleLogPause = useCallback(() => {
    if (!logPaused) {
      // Snapshot ALL current events (including heartbeats if any) so toggling filters while paused works smoothly
      const curRunId = snapshot?.run_id;
      const snapEvs = snapshot?.recent_events ?? [];
      const curLive = curRunId ? liveEvents.filter((ie) => ie.event.run_id === curRunId) : liveEvents;
      const curHb = curRunId ? liveHeartbeats.filter((ie) => ie.event.run_id === curRunId) : liveHeartbeats;
      setFrozenEvents(mergeEventsDedup([snapEvs, curLive, curHb], MAX_LIVE_EVENTS + MAX_LIVE_HEARTBEATS));
      pausedBufferRef.current = [];
      pausedHbBufferRef.current = [];
      setPausedEventCount(0);
      setPausedHbCount(0);
      setLogPaused(true);
    } else {
      // Flush buffered WS events seamlessly into liveEvents & liveHeartbeats without dropping events (#D4)
      const bufferedEvents = pausedBufferRef.current;
      const bufferedHbs = pausedHbBufferRef.current;
      if (bufferedEvents.length > 0) {
        setLiveEvents((prev) => mergeEventsDedup([bufferedEvents, prev], MAX_LIVE_EVENTS));
      }
      if (bufferedHbs.length > 0) {
        setLiveHeartbeats((prev) => mergeEventsDedup([bufferedHbs, prev], MAX_LIVE_HEARTBEATS));
      }
      pausedBufferRef.current = [];
      pausedHbBufferRef.current = [];
      setPausedEventCount(0);
      setPausedHbCount(0);
      setFrozenEvents(null);
      setLogPaused(false);
    }
  }, [logPaused, snapshot, liveEvents, liveHeartbeats]);

  const visiblePausedCount = pausedEventCount + (faultMode === "FD_LEASE" && showHeartbeats ? pausedHbCount : 0);

  // Pre-format & filter events in one memo pass so seat labels & full detail search work seamlessly (#D7)
  const formattedEvents = useMemo(() => {
    const q = logSearch.trim().toLowerCase();
    const out: { ie: IngestedEvent; fmt: { actor: string; detail: string; seatLabel: string } }[] = [];
    for (const ie of displayedBaseEvents) {
      const e = ie.event;
      if ((faultMode !== "FD_LEASE" || !showHeartbeats) && e.kind === "HEARTBEAT") continue;
      if (logNodeFilter !== "ALL" && `N${e.node_id}` !== logNodeFilter) continue;
      if (
        logCatFilter === "RA" &&
        !["REQUEST_CREATED", "REQUEST_SENT", "REQUEST_RECEIVED", "REPLY_DEFERRED", "REPLY_SENT", "REPLY_RECEIVED", "ENTER_CS", "EXIT_CS"].includes(
          e.kind
        )
      ) {
        continue;
      }
      if (
        logCatFilter === "DB" &&
        !["BOOKING_SUCCESS", "BOOKING_REJECTED", "BOOKING_ERROR", "FENCING_REJECTED"].includes(e.kind)
      ) {
        continue;
      }
      if (
        logCatFilter === "FD" &&
        ![
          "HEARTBEAT",
          "PEER_SUSPECTED",
          "EPOCH_CHANGED",
          "LEASE_EXPIRED",
          "NODE_JOINING",
          "NODE_REJOINED",
          "FAULT_INJECTED",
          "DEMO_SESSION_RESET",
          "REJOIN_REQUIRED"
        ].includes(e.kind)
      ) {
        continue;
      }
      const fmt = formatEventSummary(e, resolveSeatLabel);
      if (q) {
        const numericRes = e.resource ? `${e.resource.showtime_id}:${e.resource.seat_id}` : "";
        const hay = `${e.kind} n${e.node_id} ${e.request_id ?? ""} ${numericRes} ${fmt.seatLabel} ${fmt.actor} ${fmt.detail}`.toLowerCase();
        if (!hay.includes(q)) continue;
      }
      out.push({ ie, fmt });
    }
    return out;
  }, [displayedBaseEvents, faultMode, showHeartbeats, logNodeFilter, logCatFilter, logSearch, resolveSeatLabel]);

  const onlineNodes = (conn?.nodes ?? []).filter((n) => n.monitor_reachable && n.active_fault !== "DEAD").length;
  // Bug #D9: 3-way distributed systems theory semantics (NEVER conflate RA_OFF with >=3/4 quorum!)
  const modeRequirementLabel =
    faultMode === "RA_OFF"
      ? "Sandbox (không khóa)"
      : faultMode === "STRICT_RA"
      ? "RA 1981 · cần 4/4"
      : "Quorum ≥ 3/4";
  const nodesHealthy =
    faultMode === "RA_OFF" ? onlineNodes >= 1 : faultMode === "STRICT_RA" ? onlineNodes === 4 : onlineNodes >= 3;

  const anySeqGap = Boolean(snapshot?.nodes.some((n) => n.seq_gap_detected));
  const heldNodes = useMemo(() => (snapshot?.nodes ?? []).filter((n) => n.state === "HELD"), [snapshot]);
  const heldNodeIds = useMemo(() => heldNodes.map((n) => n.node_id), [heldNodes]);
  const wantedNodes = useMemo(() => (snapshot?.nodes ?? []).filter((n) => n.state === "WANTED"), [snapshot]);
  const activeSeats = useMemo(
    () => seats.filter((s) => s.ra_overlay.held_by || s.ra_overlay.wanted_by.length > 0),
    [seats]
  );
  const soldSeatsCount = useMemo(
    () => seats.filter((s) => s.db_status === "SOLD" || s.db_status === "DOUBLE_BOOKED").length,
    [seats]
  );
  const hasCsActivity = activeSeats.length > 0 || heldNodes.length > 0 || wantedNodes.length > 0;
  const monitorPort = parseBindPort(monitorInfo?.bind_addr, "8090");
  const meshTotalLinks = conn?.mesh_total_links ?? 12;
  const meshOkLinks = conn?.mesh_ok_links ?? 0;
  const meshHealthy = meshOkLinks >= meshTotalLinks;
  const ingestEnabled = snapshot?.ingest_enabled ?? true;
  const bookingSuccess = snapshot?.booking_success ?? 0;
  const bookingRejected = snapshot?.booking_rejected ?? 0;
  const bookingError = snapshot?.booking_error ?? 0;
  const retryCount = metrics?.retries ?? 0;

  const openNodeTab = useCallback((rawUrl?: string) => {
    const u = resolveNodeUrl(rawUrl);
    if (u) window.open(u, "_blank", "noopener,noreferrer");
  }, []);

  const csHoldSecLabel = (liveCsHoldMs / 1000).toFixed(1);
  const leaseSecLabel = (liveLeaseTtlMs / 1000).toFixed(1);

  const mutexStatus = snapshot?.mutex_status ?? "OBSERVING";
  const MutexStatusIcon =
    mutexStatus === "PASS"
      ? ShieldCheck
      : mutexStatus === "FAIL"
      ? AlertOctagon
      : mutexStatus === "INCONCLUSIVE"
      ? ShieldAlert
      : Eye;

  const SandboxStatusIcon =
    sandboxState.status === "double_booked" || sandboxState.status === "violation"
      ? AlertOctagon
      : sandboxState.status === "safe"
      ? ShieldCheck
      : sandboxState.status === "warn"
      ? ShieldAlert
      : sandboxState.status === "error"
      ? AlertTriangle
      : sandboxState.status === "busy"
      ? RefreshCw
      : FlaskConical;

  const sandboxStatusColor =
    sandboxState.status === "double_booked" || sandboxState.status === "violation" || sandboxState.status === "error"
      ? "var(--sold)"
      : sandboxState.status === "safe"
      ? "var(--held)"
      : sandboxState.status === "warn"
      ? "var(--wanted)"
      : "var(--muted)";

  return (
    <div className="shell">
      <div className="topbar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true">
            <Activity size={13} strokeWidth={2.4} />
          </span>
          <span className="brand-title">Distributed Cinema</span>
          <span className="brand-sub">Monitor</span>
          <span className="topbar-sep" aria-hidden="true" />
          <div className="session-meta">
            <span className="mono" style={{ fontWeight: 600 }}>
              {snapshot?.run_id ?? "..."}
            </span>
            <span className={`live-indicator ${wsConnected ? "" : "is-down"}`}>
              <span className={`status-dot ${wsConnected ? "ok" : "err"}`} />
              <span>{wsConnected ? "Live" : "Mất WS"}</span>
            </span>
            {monitorInfo?.lan_urls?.[0] && (
              <button
                type="button"
                className={`lan-copy-btn mono ${copiedIp ? "copied" : ""}`}
                onClick={async () => {
                  const addr = monitorInfo.lan_urls[0].replace(/^https?:\/\//, "");
                  const ok = await copyTextReliable(addr);
                  if (ok) {
                    setCopiedIp(true);
                    if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
                    copyTimerRef.current = setTimeout(() => setCopiedIp(false), 1500);
                  } else {
                    setApiBanner(`Không copy tự động được — hãy sao chép thủ công: ${addr}`);
                  }
                }}
                title="Địa chỉ LAN Laptop 5 để kết nối từ Laptop 1–4 (bấm để copy)"
              >
                {copiedIp ? <Check size={12} aria-hidden="true" /> : <Copy size={12} aria-hidden="true" />}
                <span>{copiedIp ? "Đã copy" : monitorInfo.lan_urls[0].replace(/^https?:\/\//, "")}</span>
              </button>
            )}
          </div>
        </div>

        <div className="mode-group" role="group" aria-label="Chế độ thuật toán">
          <button
            type="button"
            className={`mode-btn mode-off ${faultMode === "RA_OFF" ? "is-active" : ""}`}
            disabled={resetBusy}
            onClick={() => resetCluster("RA_OFF")}
            title="Tắt hoàn toàn Ricart–Agrawala (TC17 — không khóa CS, gây Double Booking)"
          >
            <ShieldOff size={12} aria-hidden="true" />
            <span>Tắt RA</span>
          </button>
          <button
            type="button"
            className={`mode-btn mode-strict ${faultMode === "STRICT_RA" ? "is-active" : ""}`}
            disabled={resetBusy}
            onClick={() => resetCluster("STRICT_RA")}
            title="Ricart–Agrawala 1981 nguyên bản (không chạy Heartbeat)"
          >
            <Shield size={12} aria-hidden="true" />
            <span>RA Thường</span>
          </button>
          <button
            type="button"
            className={`mode-btn mode-fd ${faultMode === "FD_LEASE" ? "is-active" : ""}`}
            disabled={resetBusy}
            onClick={() => resetCluster("FD_LEASE")}
            title="RA + Heartbeat FD + Majority Epoch ≥3/4 + CS Lease + Fencing Token"
          >
            <HeartPulse size={12} aria-hidden="true" />
            <span>FD/Lease</span>
          </button>
        </div>

        <div className="row">
          {!ingestEnabled && (
            <button
              type="button"
              className="btn warn btn-sm"
              onClick={toggleIngest}
              title="Collector đang tắt (TC11) — bấm để bật lại"
            >
              <WifiOff size={12} aria-hidden="true" />
              <span>Log OFF</span>
            </button>
          )}
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => setCsModalOpen(true)}
            title="Cấu hình thời gian giữ CS & Lease TTL"
          >
            <SlidersHorizontal size={12} aria-hidden="true" />
            <span className="mono">
              CS: {liveCsMode === "MANUAL_HOLD" ? "Thủ công" : `${csHoldSecLabel}s`}
              {faultMode === "FD_LEASE" ? ` · L:${leaseSecLabel}s` : ""}
            </span>
          </button>

          <div className="popover-anchor" ref={toolsRef}>
            <button
              type="button"
              className={`btn btn-sm ${toolsOpen ? "active" : ""}`}
              aria-expanded={toolsOpen}
              aria-haspopup="menu"
              onClick={() => {
                setToolsOpen((v) => !v);
                setMeshOpen(false);
              }}
            >
              <Download size={12} aria-hidden="true" />
              <span>Công cụ</span>
              <ChevronDown size={11} aria-hidden="true" />
            </button>
            {toolsOpen && (
              <div className="popover-menu" role="menu">
                <a
                  className="popover-item"
                  role="menuitem"
                  href={`/api/export/csv?run_id=${encodeURIComponent(snapshot?.run_id ?? "")}`}
                  target="_blank"
                  rel="noopener noreferrer"
                  onClick={() => setToolsOpen(false)}
                >
                  <span className="popover-item-left">
                    <Download size={13} aria-hidden="true" />
                    <span>Xuất CSV phiên hiện tại</span>
                  </span>
                  <span className="mono" style={{ fontSize: 10, color: "var(--muted)" }}>.csv</span>
                </a>
                <a
                  className="popover-item"
                  role="menuitem"
                  href={`/api/export/jsonl?run_id=${encodeURIComponent(snapshot?.run_id ?? "")}`}
                  target="_blank"
                  rel="noopener noreferrer"
                  onClick={() => setToolsOpen(false)}
                >
                  <span className="popover-item-left">
                    <Download size={13} aria-hidden="true" />
                    <span>Xuất JSONL sự kiện gốc</span>
                  </span>
                  <span className="mono" style={{ fontSize: 10, color: "var(--muted)" }}>.jsonl</span>
                </a>
                <div className="popover-divider" />
                <button
                  type="button"
                  className="popover-item"
                  role="menuitem"
                  onClick={() => {
                    toggleIngest();
                    setToolsOpen(false);
                  }}
                >
                  <span className="popover-item-left">
                    {ingestEnabled ? <Eye size={13} aria-hidden="true" /> : <WifiOff size={13} aria-hidden="true" />}
                    <span>Collector Log (TC11)</span>
                  </span>
                  <span className={`pill mono ${ingestEnabled ? "pill-held" : "pill-wanted"}`}>
                    {ingestEnabled ? "ON" : "OFF"}
                  </span>
                </button>
              </div>
            )}
          </div>

          <button
            type="button"
            className="btn btn-icon"
            onClick={() => setLight((v) => !v)}
            aria-label={light ? "Chuyển sang giao diện tối" : "Chuyển sang giao diện sáng"}
            title={light ? "Chuyển sang giao diện tối" : "Chuyển sang giao diện sáng"}
          >
            {light ? <Moon size={13} aria-hidden="true" /> : <Sun size={13} aria-hidden="true" />}
          </button>

          <button type="button" className="btn btn-sm primary" disabled={resetBusy} onClick={() => resetCluster()}>
            <RotateCcw size={12} className={resetBusy ? "spin" : undefined} aria-hidden="true" />
            <span>{resetBusy ? "Đang reset..." : "Reset cụm"}</span>
          </button>
        </div>
      </div>

      {apiBanner && (
        <div className="api-banner">
          <span className="row" style={{ gap: 6 }}>
            <AlertTriangle size={13} aria-hidden="true" />
            <span>{apiBanner}</span>
          </span>
          <button
            type="button"
            className="btn btn-ghost btn-icon"
            style={{ padding: "2px 4px" }}
            aria-label="Đóng cảnh báo"
            onClick={() => setApiBanner(null)}
          >
            <X size={12} aria-hidden="true" />
          </button>
        </div>
      )}

      <div className="main">
        <div className="metrics-strip">
          <div className="metric-cell">
            <div className="metric-meta">
              <div className="metric-lbl">
                <Server size={11} aria-hidden="true" />
                <span>Nodes</span>
              </div>
              <div className="metric-sub">{modeRequirementLabel}</div>
            </div>
            <div className="metric-val mono">
              <span className={`status-dot ${nodesHealthy ? "ok" : "err"}`} />
              <span style={{ color: nodesHealthy ? "var(--text)" : "var(--sold)" }}>{onlineNodes}/4</span>
            </div>
          </div>

          <div className="metric-cell">
            <div className="metric-meta">
              <div className="metric-lbl">
                <Activity size={11} aria-hidden="true" />
                <span>REQ / REP</span>
              </div>
              <div className="metric-sub mono">
                {retryCount > 0 ? `Retry: ${retryCount}` : "Logic RA"}
              </div>
            </div>
            <div className="metric-val mono">
              <span style={{ color: (snapshot?.unique_requests ?? 0) > 0 ? "var(--req)" : "var(--muted)" }}>
                {snapshot?.unique_requests ?? 0}
              </span>
              <span style={{ color: "var(--border-strong)", fontWeight: 400 }}>/</span>
              <span style={{ color: (snapshot?.unique_replies ?? 0) > 0 ? "var(--rep)" : "var(--muted)" }}>
                {snapshot?.unique_replies ?? 0}
              </span>
            </div>
          </div>

          <div className="metric-cell">
            <div className="metric-meta">
              <div className="metric-lbl">
                <Gauge size={11} aria-hidden="true" />
                <span>Wait p50/p95</span>
              </div>
              <div className="metric-sub mono">
                {(metrics?.p50_cs_ms ?? 0) > 0 ? `CS p50: ${metrics?.p50_cs_ms}ms` : "Độ trễ vào CS"}
              </div>
            </div>
            <div className="metric-val mono" style={{ fontSize: 13.5 }}>
              {metrics?.p50_wait_ms ?? 0}/{metrics?.p95_wait_ms ?? 0}
              <span style={{ fontSize: 11, fontWeight: 500, color: "var(--muted)" }}>ms</span>
            </div>
          </div>

          <div className="metric-cell">
            <div className="metric-meta">
              <div className="metric-lbl">
                <Layers size={11} aria-hidden="true" />
                <span>Vé (OK/Rej/Err)</span>
              </div>
              <div className="metric-sub">Kết quả đặt vé</div>
            </div>
            <div className="metric-val mono" style={{ fontSize: 14 }}>
              <span style={{ color: bookingSuccess > 0 ? "var(--held)" : "var(--muted)" }}>{bookingSuccess}</span>
              <span style={{ color: "var(--border-strong)", fontWeight: 400 }}>/</span>
              <span style={{ color: bookingRejected > 0 ? "var(--wanted)" : "var(--muted)" }}>{bookingRejected}</span>
              <span style={{ color: "var(--border-strong)", fontWeight: 400 }}>/</span>
              <span style={{ color: bookingError > 0 ? "var(--sold)" : "var(--muted)" }}>{bookingError}</span>
            </div>
          </div>

          <div className="metric-cell" title="PostgreSQL loopback nội bộ 127.0.0.1 (đóng cổng LAN 5432)">
            <div className="metric-meta">
              <div className="metric-lbl">
                <Database size={11} aria-hidden="true" />
                <span>PostgreSQL</span>
              </div>
              <div className="metric-sub mono">127.0.0.1</div>
            </div>
            <div className="metric-val mono" style={{ fontSize: 12.5 }}>
              <span className={`status-dot ${conn?.db_ready ? "ok" : "err"}`} />
              <span style={{ color: conn?.db_ready ? "var(--text)" : "var(--sold)" }}>
                {conn?.db_ready ? "READY" : "DOWN"}
              </span>
            </div>
          </div>

          <button
            type="button"
            className="metric-cell metric-clickable"
            onClick={() => setDagModalOpen(true)}
            title={`${snapshot?.mutex_detail ?? ""} (Bấm để xem chi tiết DAG happens-before)`}
          >
            <div className="metric-meta">
              <div className="metric-lbl">
                <MutexStatusIcon size={11} aria-hidden="true" />
                <span>DAG Mutex</span>
              </div>
              <div className="metric-sub">{anySeqGap ? "Phát hiện GAP" : "Chi tiết"}</div>
            </div>
            <div className="metric-val" style={{ fontSize: 12 }}>
              <span
                className={`pill mono ${
                  mutexStatus === "PASS"
                    ? "pill-held"
                    : mutexStatus === "FAIL"
                    ? "pill-sold"
                    : mutexStatus === "INCONCLUSIVE"
                    ? "pill-wanted"
                    : ""
                }`}
              >
                {mutexStatus}
              </span>
              <ArrowUpRight size={12} style={{ color: "var(--muted)" }} aria-hidden="true" />
            </div>
          </button>
        </div>

        <div className="bento">
          {/* COL 1: Live Seat Map + Event Log */}
          <div className="col">
            <div className="panel" style={{ flexShrink: 0 }}>
              <div className="panel-hd">
                <div className="panel-title">
                  <Layers size={14} aria-hidden="true" />
                  <span>Sơ đồ ghế</span>
                  {soldSeatsCount > 0 && (
                    <span className="panel-count mono">
                      {soldSeatsCount}/{seats.length}
                    </span>
                  )}
                </div>
                <select
                  id="monitor-showtime-select"
                  name="showtime_id"
                  className="select select-sm"
                  aria-label="Chọn suất chiếu"
                  value={showtimeId ?? ""}
                  onChange={(e) => setShowtimeId(Number(e.target.value))}
                >
                  {showtimes.map((s) => (
                    <option key={s.id} value={s.id}>
                      #{s.id} · {s.movie_title} ({s.room_name})
                    </option>
                  ))}
                </select>
              </div>
              <div className="panel-body">
                <div className="screen-bar">
                  Màn hình · {activeShowtime?.movie_title ?? "Cinema"}
                </div>
                <div className="seat-grid" style={{ gridTemplateColumns: `18px repeat(${maxSeatCols}, minmax(0, 1fr))` }}>
                  {seatRows.map(({ letter, list }) => (
                    <React.Fragment key={letter}>
                      <div className="seat-row-lbl mono">{letter}</div>
                      {list.map((s) => {
                        const cls =
                          s.db_status === "DOUBLE_BOOKED"
                            ? "double-booked"
                            : s.db_status === "SOLD"
                            ? "sold"
                            : s.ra_overlay.held_by
                            ? "held"
                            : s.ra_overlay.wanted_by.length > 0
                            ? "wanted"
                            : "avail";
                        const sub =
                          s.db_status === "DOUBLE_BOOKED"
                            ? "TRÙNG"
                            : s.db_status === "SOLD"
                            ? `N${s.ticket?.booked_by_node ?? "?"}`
                            : s.ra_overlay.held_by
                            ? `H:N${s.ra_overlay.held_by.node_id}`
                            : s.ra_overlay.wanted_by.length > 0
                            ? `W:${s.ra_overlay.wanted_by.length}`
                            : null;
                        return (
                          <div
                            key={s.seat_id}
                            className={`seat ${cls}`}
                            title={
                              s.ticket
                                ? `${s.label} · ${s.ticket.customer_name} (N${s.ticket.booked_by_node})`
                                : s.ra_overlay.held_by
                                ? `${s.label} · HELD bởi N${s.ra_overlay.held_by.node_id}`
                                : s.ra_overlay.wanted_by.length > 0
                                ? `${s.label} · WANTED (${s.ra_overlay.wanted_by.map((w) => `N${w.node_id}`).join(", ")})`
                                : `${s.label} · Trống`
                            }
                          >
                            <span className="seat-code mono">{s.label}</span>
                            {sub && <span className="seat-sub mono">{sub}</span>}
                          </div>
                        );
                      })}
                    </React.Fragment>
                  ))}
                </div>
                <div className="legend">
                  <span className="legend-item">
                    <span className="swatch" style={{ background: "var(--surface-subtle)", borderColor: "var(--muted)" }} />
                    Trống
                  </span>
                  <span className="legend-item">
                    <span className="swatch" style={{ background: "var(--wanted-bg)", borderColor: "var(--wanted-border)" }} />
                    Chờ CS
                  </span>
                  <span className="legend-item">
                    <span className="swatch" style={{ background: "var(--held-bg)", borderColor: "var(--held-border)" }} />
                    Giữ CS
                  </span>
                  <span className="legend-item">
                    <span className="swatch" style={{ background: "var(--sold-bg)", borderColor: "var(--sold-border)" }} />
                    Đã bán
                  </span>
                  <span className="legend-item">
                    <span className="swatch" style={{ background: "var(--double-bg)", borderColor: "var(--double-border)" }} />
                    Ghi trùng (Double)
                  </span>
                </div>
              </div>

              {hasCsActivity && (
                <div className={`cs-activity-bar mono ${heldNodes.length === 0 ? "is-wanted-only" : ""}`}>
                  <span>
                    {activeSeats.length > 0
                      ? activeSeats
                          .map((s) => {
                            const h = s.ra_overlay.held_by
                              ? `HELD N${s.ra_overlay.held_by.node_id}(ts=${s.ra_overlay.held_by.request_ts})`
                              : "";
                            const w =
                              s.ra_overlay.wanted_by.length > 0
                                ? `WAIT ${s.ra_overlay.wanted_by.map((x) => `N${x.node_id}(ts=${x.request_ts})`).join(",")}`
                                : "";
                            const isConflict = (s.ra_overlay.held_by ? 1 : 0) + s.ra_overlay.wanted_by.length >= 2;
                            return `${s.label}${isConflict ? "·TRANH CHẤP" : ""}: ${[h, w].filter(Boolean).join(" | ")}`;
                          })
                          .join(" • ")
                      : heldNodes.length > 0
                      ? `HELD: ${heldNodes.map((n) => `N${n.node_id}(ts=${n.request_ts ?? n.clock})`).join(", ")}${
                          wantedNodes.length ? ` → WAIT: ${wantedNodes.map((n) => `N${n.node_id}(ts=${n.request_ts ?? n.clock})`).join(", ")}` : ""
                        }`
                      : `WANTED: ${wantedNodes.map((n) => `N${n.node_id}(ts=${n.request_ts ?? n.clock})`).join(", ")}`}
                  </span>
                  {heldNodes.length > 0 && (
                    <button
                      type="button"
                      className="btn success btn-sm"
                      disabled={csBusy}
                      onClick={() => releaseHeldCs(null)}
                    >
                      <Unlock size={11} aria-hidden="true" />
                      <span>Commit &amp; Thoát CS</span>
                    </button>
                  )}
                </div>
              )}
            </div>

            <div className="panel" style={{ flex: 1 }}>
              <div className="panel-hd">
                <div className="panel-title">
                  <Terminal size={14} aria-hidden="true" />
                  <span>Event Log</span>
                  <span className="panel-count mono">{formattedEvents.length}</span>
                </div>
                <div className="log-controls">
                  <div className="seg-mini" role="tablist" aria-label="Lọc nhóm sự kiện">
                    {[
                      ["ALL", "Tất cả"],
                      ["RA", "RA"],
                      ["FD", "FD"],
                      ["DB", "DB"]
                    ].map(([k, lbl]) => (
                      <button
                        type="button"
                        key={k}
                        role="tab"
                        aria-selected={logCatFilter === k}
                        className={`seg-mini-btn ${logCatFilter === k ? "active" : ""}`}
                        onClick={() => setLogCatFilter(k)}
                      >
                        {lbl}
                      </button>
                    ))}
                  </div>
                  {faultMode === "FD_LEASE" && (
                    <button
                      type="button"
                      className={`btn btn-sm ${showHeartbeats ? "active" : ""}`}
                      onClick={() => setShowHeartbeats((v) => !v)}
                      title="Bật/tắt hiển thị gói Heartbeat FD (1s)"
                    >
                      <HeartPulse size={11} aria-hidden="true" />
                      <span>HB</span>
                    </button>
                  )}
                  <select
                    id="monitor-log-node-filter"
                    name="log_node_filter"
                    className="select select-sm"
                    value={logNodeFilter}
                    onChange={(e) => setLogNodeFilter(e.target.value)}
                    aria-label="Lọc theo Node"
                  >
                    <option value="ALL">4 máy</option>
                    {[1, 2, 3, 4].map((i) => (
                      <option key={i} value={`N${i}`}>
                        N{i}
                      </option>
                    ))}
                  </select>
                  <div className="search-wrap">
                    <Search size={11} className="search-icon" aria-hidden="true" />
                    <input
                      id="monitor-log-search"
                      name="log_search"
                      className="input search-input mono"
                      placeholder="Tìm ghế/req"
                      aria-label="Tìm theo ghế hoặc request"
                      value={logSearch}
                      onChange={(e) => setLogSearch(e.target.value)}
                    />
                  </div>
                  <button
                    type="button"
                    className={`btn btn-sm ${logPaused ? "warn" : ""}`}
                    onClick={toggleLogPause}
                    title="Tạm dừng hoặc tiếp tục luồng log (sự kiện mới vẫn được đệm)"
                  >
                    {logPaused ? <Play size={11} aria-hidden="true" /> : <Pause size={11} aria-hidden="true" />}
                    <span>
                      {logPaused
                        ? visiblePausedCount > 0
                          ? `Tiếp (+${visiblePausedCount})`
                          : "Tiếp"
                        : "Dừng"}
                    </span>
                  </button>
                </div>
              </div>
              <div className="log-box mono">
                <div className="log-hd">
                  <span>#</span>
                  <span>+s</span>
                  <span>Luồng</span>
                  <span>Ep·Clk</span>
                  <span>Sự kiện</span>
                  <span>Chi tiết</span>
                </div>
                {formattedEvents.length === 0 ? (
                  <div className="log-empty">Chưa có sự kiện nào phù hợp với bộ lọc</div>
                ) : (
                  formattedEvents.map(({ ie, fmt }) => {
                    const e = ie.event;
                    const shortKind = e.kind
                      .replace("BOOKING_", "")
                      .replace("REQUEST_", "REQ_")
                      .replace("REPLY_", "REP_")
                      .replace("DEMO_SESSION_", "DEMO_");
                    return (
                      <div key={ie.ingest_seq} className="log-rw">
                        <span style={{ color: "var(--muted)" }}>{ie.ingest_seq}</span>
                        <span style={{ color: "var(--muted)" }}>+{(e.mono_ms / 1000).toFixed(1)}s</span>
                        <span className="log-actor" title={fmt.actor}>
                          {fmt.actor}
                        </span>
                        <span style={{ color: "var(--accent)", fontWeight: 600 }}>
                          E{e.epoch}·C{e.clock}
                        </span>
                        <span>
                          <span className="log-tag" style={badgeStyle(e.kind, light)}>
                            {shortKind}
                          </span>
                        </span>
                        <span className="log-detail">{fmt.detail}</span>
                      </div>
                    );
                  })
                )}
              </div>
            </div>
          </div>

          {/* COL 2: Topology P2P + Unified 4-Node Cluster Table + Flush Sandbox */}
          <div className="col">
            <TopologyPanel
              ref={topoRef}
              light={light}
              nodes={snapshot?.nodes ?? []}
              conn={conn}
              nodeLabels={monitorInfo?.node_labels}
              ingestEnabled={ingestEnabled}
              monitorPort={monitorPort}
              onOpenNode={openNodeTab}
            />

            <div className="panel" style={{ flexShrink: 0, overflow: "visible" }}>
              <div className="panel-hd">
                <div className="panel-title">
                  <Server size={14} aria-hidden="true" />
                  <span>Cụm 4 Node</span>
                </div>
                <div className="row">
                  <div className="popover-anchor" ref={meshRef}>
                    <button
                      type="button"
                      className={`btn btn-sm ${!meshHealthy ? "warn" : meshOpen ? "active" : ""}`}
                      aria-expanded={meshOpen}
                      onClick={() => {
                        setMeshOpen((v) => !v);
                        setToolsOpen(false);
                      }}
                      title="Xem chi tiết ma trận kết nối Full-Mesh 4×4 (12 hướng)"
                    >
                      <Grid2x2 size={12} aria-hidden="true" />
                      <span className="mono">
                        Mesh {meshOkLinks}/{meshTotalLinks}
                      </span>
                      <ChevronDown size={11} aria-hidden="true" />
                    </button>
                    {meshOpen && (
                      <div className="popover-menu popover-mesh">
                        <div className="popover-hd">
                          <span>Ma trận Full-Mesh 4×4</span>
                          <span className="mono" style={{ color: meshHealthy ? "var(--held)" : "var(--wanted)" }}>
                            {meshOkLinks}/{meshTotalLinks} hướng
                          </span>
                        </div>
                        <table className="matrix mono">
                          <thead>
                            <tr>
                              <th>→</th>
                              {[1, 2, 3, 4].map((i) => (
                                <th key={i}>N{i}</th>
                              ))}
                            </tr>
                          </thead>
                          <tbody>
                            {[1, 2, 3, 4].map((i) => (
                              <tr key={i}>
                                <th>N{i}</th>
                                {[1, 2, 3, 4].map((j) => {
                                  if (i === j) return <td key={j} style={{ color: "var(--muted)" }}>—</td>;
                                  const ok = Boolean(conn?.mesh_matrix?.[String(i)]?.[String(j)]);
                                  return (
                                    <td key={j}>
                                      <span className={ok ? "cell-ok" : "cell-fail"}>{ok ? "OK" : "--"}</span>
                                    </td>
                                  );
                                })}
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                  <button
                    type="button"
                    className="btn btn-sm"
                    disabled={connBusy}
                    onClick={() => fetchConnectivity(true)}
                    title="Kiểm tra kết nối trực tiếp tới 4 Node và PostgreSQL"
                  >
                    <RefreshCw size={11} className={connBusy ? "spin" : undefined} aria-hidden="true" />
                    <span>Kiểm tra</span>
                  </button>
                </div>
              </div>

              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>Node</th>
                      <th>Kết nối</th>
                      <th>Ep·Clk</th>
                      <th>Trạng thái RA</th>
                      <th>REPLY</th>
                      <th>Sự cố</th>
                    </tr>
                  </thead>
                  <tbody>
                    {[1, 2, 3, 4].map((i) => {
                      const n = snapshot?.nodes.find((x) => x.node_id === i);
                      const c = conn?.nodes.find((x) => x.node_id === i);
                      const registered = Boolean(c?.url);
                      const alive = Boolean(c?.monitor_reachable && c?.active_fault !== "DEAD");
                      const runMismatch = Boolean(c?.monitor_reachable && !c?.run_id_match);
                      const lbl = c?.node_label || monitorInfo?.node_labels?.[String(i)] || "";
                      const ipText = shortHost(c?.url);
                      const fault = c?.active_fault ?? "NONE";
                      const raSt = n?.state ?? "RELEASED";
                      const resList =
                        n?.active_resources && n.active_resources.length > 0
                          ? n.active_resources
                          : n?.active_resource
                          ? [n.active_resource]
                          : [];
                      const resTxt =
                        resList.length > 0
                          ? resList
                              .slice(0, 2)
                              .map((r) => formatResourceTag(r, resolveSeatLabel))
                              .join(",") + (resList.length > 2 ? `+${resList.length - 2}` : "")
                          : "";
                      const gotPeers = n?.received_peers ?? [];
                      const pendPeers = n?.pending_peers ?? [];
                      const expectedReplies =
                        n?.replies_expected ?? Math.max(0, (n?.active_members?.length ?? 4) - 1);
                      const repTxt =
                        !registered || raSt === "RELEASED"
                          ? "—"
                          : `${n?.replies_received ?? gotPeers.length}/${expectedReplies}${
                              pendPeers.length ? ` (-${pendPeers.map((p) => `N${p}`).join(",")})` : ""
                            }`;
                      const hbTxt =
                        faultMode === "FD_LEASE" && c?.last_heartbeat_ms_ago != null
                          ? `${(c.last_heartbeat_ms_ago / 1000).toFixed(1)}s`
                          : "";
                      const rowTooltip = !registered
                        ? `Node ${i} chưa đăng ký`
                        : !c?.monitor_reachable
                        ? `${ipText} không phản hồi — kiểm tra Windows Firewall`
                        : runMismatch
                        ? `Lệch Run ID: Node đang ở ${c?.run_id ?? "?"}, Monitor ở ${conn?.expected_run_id}`
                        : `${lbl || `N${i}`} (${ipText}) · Storage :${monitorPort} ${
                            c?.storage_reachable ? "OK" : "ERR"
                          } — Bấm để mở giao diện Node`;

                      return (
                        <tr
                          key={i}
                          className="node-row mono"
                          style={{ cursor: registered ? "pointer" : "default" }}
                          onClick={() => openNodeTab(c?.url)}
                          title={rowTooltip}
                        >
                          <td style={{ maxWidth: 165, overflow: "hidden", textOverflow: "ellipsis" }}>
                            <b style={{ color: "var(--text)" }}>N{i}</b>{" "}
                            <span style={{ color: "var(--muted)", fontSize: 10.5 }}>
                              {registered ? lbl || ipText : "chưa kết nối"}
                            </span>
                            {registered && <ArrowUpRight size={11} className="node-open-icon" aria-hidden="true" />}
                          </td>
                          <td>
                            {!registered ? (
                              <span style={{ color: "var(--muted)" }}>Chờ</span>
                            ) : !c?.monitor_reachable ? (
                              <span className="pill pill-sold">FW/OFF</span>
                            ) : runMismatch ? (
                              <span className="pill pill-wanted">LỆCH RUN</span>
                            ) : fault === "DEAD" ? (
                              <span className="pill pill-sold">DEAD</span>
                            ) : (
                              <span className="row" style={{ gap: 5 }}>
                                <span className="status-dot ok" />
                                <span style={{ color: "var(--text-secondary)" }}>
                                  {c?.rtt_ms != null ? `${c.rtt_ms}ms` : "Alive"}
                                </span>
                                {!c?.storage_reachable && <span className="pill pill-sold">DB ERR</span>}
                              </span>
                            )}
                          </td>
                          <td style={{ color: "var(--text-secondary)" }}>
                            {registered ? `E${c?.epoch ?? n?.epoch ?? 1}·C${n?.clock ?? 0}` : "—"}
                          </td>
                          <td>
                            {!registered ? (
                              <span style={{ color: "var(--muted)" }}>—</span>
                            ) : !alive ? (
                              <span className="pill pill-sold">
                                {raSt !== "RELEASED" ? `OFF · ${raSt}` : "OFF"}
                              </span>
                            ) : raSt === "RELEASED" ? (
                              <span style={{ color: "var(--muted)", fontSize: 10.5 }}>RELEASED</span>
                            ) : (
                              <span className="row" style={{ gap: 5 }}>
                                <span className={`pill ${raSt === "HELD" ? "pill-held" : "pill-wanted"}`}>{raSt}</span>
                                <span style={{ fontSize: 10.5, color: "var(--text-secondary)" }}>
                                  {n?.request_ts != null ? `ts=${n.request_ts}` : ""}
                                  {resTxt ? ` · ${resTxt}` : ""}
                                </span>
                              </span>
                            )}
                          </td>
                          <td
                            style={{
                              color:
                                raSt === "HELD"
                                  ? "var(--held)"
                                  : raSt === "WANTED"
                                  ? "var(--wanted)"
                                  : "var(--muted)"
                            }}
                            title={
                              gotPeers.length > 0
                                ? `OK: ${gotPeers.map((p) => `N${p}`).join(", ")}${
                                    pendPeers.length ? ` | Chờ: ${pendPeers.map((p) => `N${p}`).join(", ")}` : ""
                                  }`
                                : undefined
                            }
                          >
                            {repTxt}
                          </td>
                          <td>
                            {!registered ? (
                              <span style={{ color: "var(--muted)" }}>—</span>
                            ) : fault !== "NONE" ? (
                              <span className="pill pill-sold">{fault}</span>
                            ) : hbTxt ? (
                              <span style={{ color: "var(--muted)", fontSize: 10.5 }}>HB {hbTxt}</span>
                            ) : (
                              <span style={{ color: "var(--muted)" }}>—</span>
                            )}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>

              <div className="sandbox-footer">
                <div className="sandbox-row">
                  <div className="sandbox-label">
                    <span className="sandbox-title">
                      <FlaskConical size={13} style={{ color: "var(--muted)" }} aria-hidden="true" />
                      <span>Kiểm thử tranh chấp đồng thời (4 nút / 1 ghế)</span>
                    </span>
                    {sandboxState.status === "idle" ? (
                      <span style={{ fontSize: 11, color: "var(--muted)" }}>
                        {firstAvailableSeat
                          ? faultMode === "RA_OFF"
                            ? `Thực thi đồng thời trên ${firstAvailableSeat.label} không qua RA để đối chứng Double Booking`
                            : `Thực thi đồng thời trên ${firstAvailableSeat.label} qua ${faultMode} (đảm bảo duy nhất 1 nút thành công)`
                          : "Đã hết ghế trống — thực hiện Reset cụm để khởi tạo phiên mới"}
                      </span>
                    ) : (
                      <div className="sandbox-result" style={{ color: sandboxStatusColor }}>
                        <SandboxStatusIcon
                          size={12}
                          className={sandboxState.status === "busy" ? "spin" : undefined}
                          aria-hidden="true"
                        />
                        <span>{sandboxState.text}</span>
                      </div>
                    )}
                  </div>
                  <button
                    type="button"
                    className={`btn btn-sm ${faultMode === "RA_OFF" ? "danger-solid" : "primary"}`}
                    disabled={sandboxBusy || !firstAvailableSeat}
                    onClick={runUnifiedFourContention}
                  >
                    {sandboxBusy ? (
                      <>
                        <RefreshCw size={12} className="spin" aria-hidden="true" />
                        <span>Đang kiểm thử...</span>
                      </>
                    ) : !firstAvailableSeat ? (
                      <>
                        <RotateCcw size={12} aria-hidden="true" />
                        <span>Hết ghế</span>
                      </>
                    ) : faultMode === "RA_OFF" ? (
                      <>
                        <span>Kiểm thử {firstAvailableSeat.label}</span>
                        <ArrowRight size={11} aria-hidden="true" />
                        <span>Đối chứng</span>
                      </>
                    ) : (
                      <>
                        <span>Kiểm thử {firstAvailableSeat.label}</span>
                        <ArrowRight size={11} aria-hidden="true" />
                        <span>Mutex</span>
                      </>
                    )}
                  </button>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>

      {csModalOpen && (
        <CsConfigModal
          initialCsMode={liveCsMode}
          initialCsHoldMs={liveCsHoldMs}
          initialLeaseTtlMs={liveLeaseTtlMs}
          heldNodeIds={heldNodeIds}
          busy={csBusy}
          onClose={() => setCsModalOpen(false)}
          onApply={applyCsConfig}
          onReleaseHeld={releaseHeldCs}
        />
      )}

      {dagModalOpen && (
        <DagDetailModal
          snapshot={snapshot}
          metrics={metrics}
          faultMode={faultMode}
          anySeqGap={anySeqGap}
          onClose={() => setDagModalOpen(false)}
        />
      )}
    </div>
  );
}
