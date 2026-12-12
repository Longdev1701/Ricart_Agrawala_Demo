import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type {
  ConnectivityReportDto,
  LiveSeatDto,
  MonitorInfoDto,
  RunMetrics,
  RunSnapshot,
  ShowtimeDto,
  TelemetryEvent
} from "./types";

const NODE_RADIUS = 20;
const NODE_POS: Record<number, { x: number; y: number }> = {
  1: { x: 96, y: 66 },
  2: { x: 218, y: 66 },
  3: { x: 218, y: 168 },
  4: { x: 96, y: 168 }
};
const STORAGE_BOX = { x: 330, y: 92, w: 128, h: 44 };

interface FlyingPacket {
  id: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  type: "REQUEST" | "REPLY" | "DB" | "JOIN";
  start: number;
  duration: number;
}

function shortHost(rawUrl?: string): string {
  if (!rawUrl) return "";
  return rawUrl.replace(/^https?:\/\//, "").replace(/:8080$/, "");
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

function computeSegment(fromId: number, toTarget: number | "STORAGE") {
  const a = NODE_POS[fromId];
  if (!a) return null;
  if (toTarget === "STORAGE") {
    const tx = STORAGE_BOX.x - 3;
    const ty = Math.max(STORAGE_BOX.y + 8, Math.min(STORAGE_BOX.y + STORAGE_BOX.h - 8, a.y));
    const dx = tx - a.x, dy = ty - a.y, dist = Math.hypot(dx, dy) || 1;
    return { x1: a.x + (dx / dist) * (NODE_RADIUS + 2), y1: a.y + (dy / dist) * (NODE_RADIUS + 2), x2: tx, y2: ty };
  }
  const b = NODE_POS[toTarget];
  if (!b) return null;
  const dx = b.x - a.x, dy = b.y - a.y, dist = Math.hypot(dx, dy) || 1;
  const ux = dx / dist, uy = dy / dist;
  const nx = -uy, ny = ux, lane = 4.2;
  return {
    x1: a.x + ux * (NODE_RADIUS + 2) + nx * lane,
    y1: a.y + uy * (NODE_RADIUS + 2) + ny * lane,
    x2: b.x - ux * (NODE_RADIUS + 4) + nx * lane,
    y2: b.y - uy * (NODE_RADIUS + 4) + ny * lane
  };
}

function badgeStyle(kind: string, light: boolean): React.CSSProperties {
  if (kind.includes("REQUEST"))
    return light
      ? { background: "#e0f2fe", color: "#075985", borderColor: "#0284c7" }
      : { background: "rgba(56,189,248,0.16)", color: "#7dd3fc", borderColor: "rgba(56,189,248,0.45)" };
  if (kind.includes("REPLY"))
    return light
      ? { background: "#f3e8ff", color: "#6b21a8", borderColor: "#7c3aed" }
      : { background: "rgba(192,132,252,0.18)", color: "#e9d5ff", borderColor: "rgba(192,132,252,0.45)" };
  if (["ENTER_CS", "BOOKING_SUCCESS", "EPOCH_CHANGED", "NODE_REJOINED", "DEMO_SESSION_RESET", "NODE_STARTED"].includes(kind))
    return light
      ? { background: "#dcfce7", color: "#14532d", borderColor: "#16a34a" }
      : { background: "rgba(34,197,94,0.18)", color: "#86efac", borderColor: "rgba(34,197,94,0.45)" };
  if (kind === "EXIT_CS")
    return light
      ? { background: "#e0e7ff", color: "#3730a3", borderColor: "#6366f1" }
      : { background: "rgba(99,102,241,0.2)", color: "#c7d2fe", borderColor: "rgba(129,140,248,0.5)" };
  if (["PEER_SUSPECTED", "LEASE_EXPIRED", "NODE_JOINING", "WAIT_TIMEOUT", "TELEMETRY_DROPPED"].includes(kind))
    return light
      ? { background: "#fef3c7", color: "#92400e", borderColor: "#d97706" }
      : { background: "rgba(245,158,11,0.18)", color: "#fcd34d", borderColor: "rgba(245,158,11,0.45)" };
  if (["BOOKING_REJECTED", "BOOKING_ERROR", "FENCING_REJECTED", "FAULT_INJECTED", "REJOIN_REQUIRED"].includes(kind))
    return light
      ? { background: "#fee2e2", color: "#991b1b", borderColor: "#dc2626" }
      : { background: "rgba(239,68,68,0.2)", color: "#fca5a5", borderColor: "rgba(239,68,68,0.5)" };
  if (kind === "HEARTBEAT")
    return light
      ? { background: "#ccfbf1", color: "#115e59", borderColor: "#0d9488" }
      : { background: "rgba(20,184,166,0.18)", color: "#5eead4", borderColor: "rgba(20,184,166,0.45)" };
  return light
    ? { background: "#f1f5f9", color: "#334155", borderColor: "#94a3b8" }
    : { background: "rgba(100,116,139,0.2)", color: "#cbd5e1", borderColor: "rgba(100,116,139,0.4)" };
}

/** Covers ALL 24 EventKind variants with human-readable Vietnamese diagnostics (#100). */
function formatEventSummary(e: TelemetryEvent): { actor: string; detail: string } {
  const res = e.resource ? `[#${e.resource.showtime_id}:ghế ${e.resource.seat_id}] ` : "";
  const d = e.data || {};
  switch (e.kind) {
    case "REQUEST_CREATED":
      return { actor: `N${e.node_id}→ALL`, detail: `${res}Tạo REQUEST(ts=${d.request_ts ?? e.clock}) • cần ${d.expected_replies ?? 3} REPLY` };
    case "REQUEST_SENT":
      return { actor: `N${e.node_id}→N${e.peer_id ?? "?"}`, detail: `${res}Gửi REQUEST(ts=${d.request_ts ?? e.clock})` };
    case "REQUEST_RECEIVED":
      return { actor: `N${e.peer_id ?? "?"}→N${e.node_id}`, detail: `${res}Nhận REQUEST(ts=${d.request_ts ?? e.clock})` };
    case "REPLY_DEFERRED": {
      const ownInfo = d.own_state
        ? `đang ${String(d.own_state)}${d.own_ts != null ? `(ts=${d.own_ts})` : ""}`
        : "đang HELD/WANTED";
      return {
        actor: `N${e.node_id} DEFER N${e.peer_id ?? "?"}`,
        detail: `${res}TRÙNG GHẾ (${ownInfo}) → HOÃN REPLY cho N${e.peer_id ?? "?"}(ts=${d.request_ts ?? "?"})${d.deferred_count != null ? ` [Hàng hoãn: ${d.deferred_count}]` : ""}`
      };
    }
    case "REPLY_SENT":
      return {
        actor: `N${e.node_id}→N${e.peer_id ?? "?"}`,
        detail: `${res}Trả REPLY cho N${e.peer_id ?? "?"}${d.request_ts != null ? ` (req_ts=${d.request_ts})` : ""}`
      };
    case "REPLY_RECEIVED": {
      const gotArr = Array.isArray(d.received_peers) ? (d.received_peers as number[]).map((p) => `N${p}`).join(",") : "";
      const pendArr = Array.isArray(d.pending_peers) ? (d.pending_peers as number[]).map((p) => `N${p}`).join(",") : "";
      const prog =
        d.replies_received != null && d.replies_expected != null
          ? ` | REPLY ${d.replies_received}/${d.replies_expected} [OK:${gotArr || "—"}${pendArr ? ` | Chờ:${pendArr}` : " → ĐỦ PHIẾU!"}]`
          : "";
      const tsTxt = d.request_ts != null ? ` (ts=${d.request_ts})` : "";
      return { actor: `N${e.peer_id ?? "?"}→N${e.node_id}`, detail: `${res}Nhận REPLY từ N${e.peer_id ?? "?"}${tsTxt}${prog}` };
    }
    case "ENTER_CS": {
      const gotArr = Array.isArray(d.received_peers) ? (d.received_peers as number[]).map((p) => `N${p}`).join(",") : "";
      const repInfo =
        d.replies_received != null && d.replies_expected != null
          ? ` • Đủ ${d.replies_received}/${d.replies_expected} REPLY${gotArr ? ` [${gotArr}]` : ""}`
          : "";
      const tag = d.contention_detected === true ? " • TRÙNG GHẾ (RA)" : d.contention_detected === false ? " • KHÔNG TRÙNG (Fast-Path)" : "";
      return {
        actor: `N${e.node_id}→PG`,
        detail: `${res}Vào CS (HELD) • ts=${d.request_ts ?? e.clock}${repInfo}${tag} • Fence #${d.fencing_token ?? 0}`
      };
    }
    case "EXIT_CS":
      return { actor: `N${e.node_id}`, detail: `${res}Thoát CS (RELEASED) • xả ${d.deferred_count ?? 0} deferred REPLY` };
    case "LEASE_EXPIRED":
      return { actor: `N${e.node_id}`, detail: `${res}Hết CS Lease TTL → thu hồi quyền CS & xả ${d.deferred_count ?? 0} deferred` };
    case "BOOKING_SUCCESS":
      return { actor: `N${e.node_id}→PG`, detail: `${res}COMMIT vé thành công vào PG 127.0.0.1` };
    case "BOOKING_REJECTED":
      return { actor: `N${e.node_id}→PG`, detail: `${res}Từ chối (${String(d.reason ?? d.outcome ?? "SEAT_TAKEN")})` };
    case "BOOKING_ERROR":
      return { actor: `N${e.node_id}→PG`, detail: `${res}Lỗi Storage/DB (${String(d.error_code ?? d.error ?? "DB_ERR")})` };
    case "FENCING_REJECTED":
      return { actor: `PG BLOCK N${e.node_id}`, detail: `${res}Chặn Zombie Write bằng Fencing Token #${d.fencing_token ?? "?"}` };
    case "WAIT_TIMEOUT":
      return { actor: `N${e.node_id}`, detail: `${res}Chờ REPLY quá ${d.waited_ms ?? 5000}ms → BLOCKED (vẫn giữ WANTED)` };
    case "TELEMETRY_DROPPED":
      return { actor: `N${e.node_id}`, detail: `Rơi ${d.dropped_count ?? "?"} sự kiện telemetry do quá tải kênh` };
    case "FAULT_INJECTED":
      return { actor: `N${e.node_id}`, detail: `Đổi trạng thái sự cố cục bộ: ${String(d.fault ?? "?")}` };
    case "PEER_SUSPECTED":
      return { actor: `N${e.node_id}`, detail: `Heartbeat N${e.peer_id ?? "?"} quá hạn (${d.elapsed_ms ?? 3000}ms) → SUSPECTED` };
    case "EPOCH_CHANGED":
      return { actor: `CLUSTER`, detail: `Đổi Epoch ${e.epoch} • Thành viên: [${Array.isArray(d.active_members) ? d.active_members.join(",") : ""}]` };
    case "NODE_JOINING":
      return { actor: `N${e.node_id}→ALL`, detail: `Bước 1 Dynamic Re-join (is_synced=false): phát JOIN` };
    case "NODE_REJOINED":
      return { actor: `N${e.node_id}`, detail: `Hoàn tất Dynamic Re-join (Ep ${e.epoch}, Clk ${e.clock}, is_synced=true)` };
    case "REJOIN_REQUIRED":
      return { actor: `N${e.node_id}→N${e.peer_id ?? "?"}`, detail: `${res}Chặn peer bị loại → ép REJOIN_REQUIRED (Ep ${d.current_epoch ?? e.epoch})` };
    case "DEMO_SESSION_RESET":
      return { actor: `L5→ALL`, detail: `Reset phiên ${e.run_id} (mode=${d.fault_mode ?? "?"}, cs=${d.cs_mode ?? "AUTO"})` };
    case "NODE_STARTED":
      return {
        actor: `N${e.node_id}`,
        detail: `Khởi động${d.node_label ? ` '${d.node_label}'` : ""} tại ${d.bind_addr ?? ""} (mode=${d.fault_mode ?? "?"})`
      };
    case "HEARTBEAT":
      return { actor: `N${e.node_id} HB ALL`, detail: `Heartbeat FD (1s) • active=[${Array.isArray(d.active_members) ? d.active_members.join(",") : ""}]` };
    default:
      return { actor: `N${e.node_id}`, detail: `${res}${Object.keys(d).length ? JSON.stringify(d) : e.kind}` };
  }
}

function nextMonotonicRunId(currentRunId?: string | null, lastCounter = 1): { nextRunId: string; nextCounter: number } {
  const m = currentRunId?.match(/(\d+)$/);
  const parsed = m ? parseInt(m[1], 10) : 0;
  const nextCounter = Math.max(parsed, lastCounter) + 1;
  return { nextRunId: `demo-${String(nextCounter).padStart(3, "0")}`, nextCounter };
}

export default function App() {
  const [light, setLight] = useState(false);
  const [snapshot, setSnapshot] = useState<RunSnapshot | null>(null);
  const [metrics, setMetrics] = useState<RunMetrics | null>(null);
  const [conn, setConn] = useState<ConnectivityReportDto | null>(null);
  const [monitorInfo, setMonitorInfo] = useState<MonitorInfoDto | null>(null);
  const [apiBanner, setApiBanner] = useState<string | null>(null);
  const [copiedIp, setCopiedIp] = useState(false);
  const [showtimes, setShowtimes] = useState<ShowtimeDto[]>([]);
  const [showtimeId, setShowtimeId] = useState<number | null>(null);
  const [seats, setSeats] = useState<LiveSeatDto[]>([]);
  const [faultMode, setFaultMode] = useState<"RA_OFF" | "STRICT_RA" | "FD_LEASE">("STRICT_RA");
  const [logNodeFilter, setLogNodeFilter] = useState("ALL");
  const [logCatFilter, setLogCatFilter] = useState("ALL");
  const [logSearch, setLogSearch] = useState("");
  const [logPaused, setLogPaused] = useState(false);
  const [showHeartbeats, setShowHeartbeats] = useState(false);
  const [sandboxMsg, setSandboxMsg] = useState("Chưa chạy");
  const [sandboxBusy, setSandboxBusy] = useState(false);
  const [resetBusy, setResetBusy] = useState(false);
  const [csBusy, setCsBusy] = useState(false);
  const [csModalOpen, setCsModalOpen] = useState(false);
  const [csTargetNode, setCsTargetNode] = useState<string>("ALL");
  const [csMode, setCsMode] = useState<"AUTO" | "MANUAL_HOLD">("AUTO");
  const [csHoldSec, setCsHoldSec] = useState("0");
  const [leaseSec, setLeaseSec] = useState("5");
  const [wsConnected, setWsConnected] = useState(false);
  const [liveEvents, setLiveEvents] = useState<RunSnapshot["recent_events"]>([]);
  const [liveHeartbeats, setLiveHeartbeats] = useState<RunSnapshot["recent_events"]>([]);

  // Refs for #90 (throttled refresh + watermark guard), #91 (monotonic run_id), #92 (stable WS lifecycle)
  const showtimeIdRef = useRef<number | null>(null);
  showtimeIdRef.current = showtimeId;
  const runCounterRef = useRef(1);
  const lastWatermarkRef = useRef<{ runId: string; seq: number }>({ runId: "", seq: 0 });
  const refreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const refreshInFlightRef = useRef(false);
  const refreshDirtyRef = useRef(false);
  const copyTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const logPausedRef = useRef(false);
  logPausedRef.current = logPaused;

  const packetsRef = useRef<FlyingPacket[]>([]);
  const [, setAnimTick] = useState(0);
  const rafRef = useRef<number | null>(null);

  const ensurePacketLoop = useCallback(() => {
    if (rafRef.current != null) return;
    const step = (now: number) => {
      packetsRef.current = packetsRef.current.filter((p) => now - p.start < p.duration);
      setAnimTick((t) => (t + 1) % 100000);
      if (packetsRef.current.length > 0) {
        rafRef.current = requestAnimationFrame(step);
      } else {
        rafRef.current = null;
      }
    };
    rafRef.current = requestAnimationFrame(step);
  }, []);

  const flashPacket = useCallback(
    (fromId: number, toTarget: number | "STORAGE", type: FlyingPacket["type"]) => {
      const seg = computeSegment(fromId, toTarget);
      if (!seg) return;
      packetsRef.current.push({
        id: Math.random().toString(36).slice(2),
        ...seg,
        type,
        start: performance.now(),
        duration: type === "DB" ? 650 : 620
      });
      if (packetsRef.current.length > 40) packetsRef.current.shift();
      ensurePacketLoop();
    },
    [ensurePacketLoop]
  );

  // Cleanup animation frames & timers on unmount (#92, #98)
  useEffect(() => {
    return () => {
      if (rafRef.current != null) cancelAnimationFrame(rafRef.current);
      if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
      if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
    };
  }, []);

  useEffect(() => {
    document.body.classList.toggle("theme-light", light);
  }, [light]);

  // Escape closes CS modal (#100)
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setCsModalOpen(false);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const applySnapshotMonotonic = useCallback((next: RunSnapshot) => {
    const prev = lastWatermarkRef.current;
    if (prev.runId === next.run_id && next.watermark_seq < prev.seq) {
      return; // Ignore stale out-of-order HTTP snapshot (#90)
    }
    lastWatermarkRef.current = { runId: next.run_id, seq: next.watermark_seq };
    setSnapshot(next);
  }, []);

  const fetchSnapshot = useCallback(async () => {
    try {
      const [rSnap, rMet] = await Promise.all([
        fetch("/api/snapshot"),
        fetch("/api/metrics").catch(() => null)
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
      setApiBanner("Mất kết nối tới Monitor Backend (:8090)");
    }
  }, [applySnapshotMonotonic]);

  const fetchSeats = useCallback(async (stId: number | null, signal?: AbortSignal) => {
    if (!stId) return;
    try {
      const r = await fetch(`/api/showtimes/${stId}/live-seats`, { signal });
      if (r.ok && showtimeIdRef.current === stId) {
        const data = await r.json();
        setSeats(data.seats || []);
      }
    } catch {
      /* ignore abort */
    }
  }, []);

  // Bug #90: 200ms trailing-debounced, single-in-flight refresh scheduler (eliminates 112-req HTTP/PG storm!)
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

  // Bug #93: Authoritative cluster mode & CS config comes ONLY from `/api/cluster/info`, never guessed from Node 1!
  const fetchClusterInfo = useCallback(async () => {
    try {
      const r = await fetch("/api/cluster/info");
      if (r.ok) {
        const info: MonitorInfoDto = await r.json();
        setMonitorInfo(info);
        if (info.fault_mode) {
          setFaultMode(info.fault_mode);
          if (info.fault_mode === "FD_LEASE") {
            setShowHeartbeats(true);
          } else {
            setShowHeartbeats(false);
            setLiveHeartbeats([]);
          }
        }
        if (info.cs_mode) setCsMode(info.cs_mode);
        if (typeof info.cs_hold_ms === "number") setCsHoldSec((info.cs_hold_ms / 1000).toFixed(1));
        if (typeof info.lease_ttl_ms === "number") setLeaseSec((info.lease_ttl_ms / 1000).toFixed(1));
      }
    } catch {
      /* ignore */
    }
  }, []);

  const fetchConnectivity = useCallback(async (forceLive = false) => {
    try {
      const r = await fetch(
        forceLive ? "/api/cluster/connectivity/check" : "/api/cluster/connectivity",
        { method: forceLive ? "POST" : "GET" }
      );
      if (r.ok) {
        const d: ConnectivityReportDto = await r.json();
        setConn(d);
      }
    } catch {
      /* ignore */
    }
  }, []);

  useEffect(() => {
    fetch("/api/showtimes")
      .then((r) => (r.ok ? r.json() : []))
      .then((list: ShowtimeDto[]) => {
        setShowtimes(list);
        if (list.length > 0) {
          setShowtimeId((prev) => (prev && list.some((s) => s.id === prev) ? prev : list[0].id));
        }
      })
      .catch(() => {});
    fetchSnapshot();
    fetchConnectivity(false);
    fetchClusterInfo();
    const t1 = setInterval(fetchSnapshot, 2000);
    const t2 = setInterval(() => fetchConnectivity(false), 3500);
    return () => {
      clearInterval(t1);
      clearInterval(t2);
    };
  }, [fetchSnapshot, fetchConnectivity, fetchClusterInfo]);

  useEffect(() => {
    if (!showtimeId) return;
    const ctrl = new AbortController();
    fetchSeats(showtimeId, ctrl.signal);
    const t = setInterval(() => fetchSeats(showtimeId, ctrl.signal), 2500);
    return () => {
      ctrl.abort();
      clearInterval(t);
    };
  }, [showtimeId, fetchSeats]);

  // Live WebSocket subscription — NO showtimeId in deps (#92), throttled refresh (#90), full event sync (#92)!
  useEffect(() => {
    let closed = false;
    let ws: WebSocket | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;

    const connect = () => {
      if (closed) return;
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      ws = new WebSocket(`${proto}//${window.location.host}/ws/events`);
      ws.onopen = () => setWsConnected(true);
      ws.onclose = () => {
        setWsConnected(false);
        if (!closed) reconnectTimer = setTimeout(connect, 1500);
      };
      ws.onmessage = (evt) => {
        try {
          const msg = JSON.parse(evt.data);
          if (msg.type === "snapshot" && msg.snapshot) {
            applySnapshotMonotonic(msg.snapshot);
            return;
          }
          if (msg.type === "seat_updated") {
            // Bug #90: Patch Live Seat Map directly from WS delta without firing extra SQL!
            if (msg.showtime_id === showtimeIdRef.current && msg.seat_id) {
              setSeats((prev) =>
                prev.map((s) =>
                  s.seat_id === msg.seat_id
                    ? {
                        ...s,
                        db_status: msg.db_status || "SOLD",
                        ticket: msg.ticket ?? s.ticket
                      }
                    : s
                )
              );
            }
            scheduleRefresh();
            return;
          }
          if (msg.type === "event" && msg.event) {
            const e: TelemetryEvent = msg.event;
            if (e.kind === "REQUEST_SENT" && e.peer_id) flashPacket(e.node_id, e.peer_id, "REQUEST");
            else if (e.kind === "REPLY_SENT" && e.peer_id) flashPacket(e.node_id, e.peer_id, "REPLY");
            else if (e.kind === "ENTER_CS" || e.kind === "BOOKING_SUCCESS") flashPacket(e.node_id, "STORAGE", "DB");
            else if (e.kind === "NODE_JOINING") {
              [1, 2, 3, 4].filter((p) => p !== e.node_id).forEach((p) => flashPacket(e.node_id, p, "JOIN"));
            }
            if (!logPausedRef.current) {
              if (e.kind === "HEARTBEAT") {
                setLiveHeartbeats((prev) => {
                  if (prev.some((x) => x.ingest_seq === msg.ingest_seq)) return prev;
                  return [{ ingest_seq: msg.ingest_seq, event: e }, ...prev].slice(0, 24);
                });
              } else {
                setLiveEvents((prev) => {
                  if (prev.some((x) => x.ingest_seq === msg.ingest_seq)) return prev;
                  return [{ ingest_seq: msg.ingest_seq, event: e }, ...prev].slice(0, 150);
                });
                scheduleRefresh();
              }
            } else if (e.kind !== "HEARTBEAT") {
              scheduleRefresh();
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
              if (msg.cs_mode) setCsMode(msg.cs_mode);
              if (typeof msg.cs_hold_ms === "number") setCsHoldSec((msg.cs_hold_ms / 1000).toFixed(1));
              if (typeof msg.lease_ttl_ms === "number") setLeaseSec((msg.lease_ttl_ms / 1000).toFixed(1));
            }
            scheduleRefresh();
            return;
          }
          if (msg.type === "demo_reset") {
            lastWatermarkRef.current = { runId: msg.run_id || "", seq: 0 };
            setLiveEvents([]);
            setLiveHeartbeats([]);
            if (msg.fault_mode) {
              setFaultMode(msg.fault_mode);
              setShowHeartbeats(msg.fault_mode === "FD_LEASE");
            }
            if (msg.cs_mode) setCsMode(msg.cs_mode);
            if (typeof msg.cs_hold_ms === "number") setCsHoldSec((msg.cs_hold_ms / 1000).toFixed(1));
            if (typeof msg.lease_ttl_ms === "number") setLeaseSec((msg.lease_ttl_ms / 1000).toFixed(1));
            scheduleRefresh();
            return;
          }
          scheduleRefresh();
        } catch {
          /* ignore */
        }
      };
    };
    connect();
    return () => {
      closed = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      ws?.close();
    };
  }, [applySnapshotMonotonic, scheduleRefresh, fetchConnectivity, fetchClusterInfo, flashPacket]);

  async function resetCluster(nextMode?: "RA_OFF" | "STRICT_RA" | "FD_LEASE") {
    if (resetBusy) return;
    setResetBusy(true);
    setApiBanner(null);
    const modeToUse = nextMode ?? faultMode;
    // Bug #91: Derive monotonic run_id from current backend snapshot run_id so F5 never collides!
    const { nextRunId, nextCounter } = nextMonotonicRunId(snapshot?.run_id ?? monitorInfo?.run_id, runCounterRef.current);
    runCounterRef.current = nextCounter;

    const holdMs = Math.round(Math.min(60, Math.max(0, parseFloat(csHoldSec) || 0)) * 1000);
    const leaseMs = Math.round(Math.min(60, Math.max(0.5, parseFloat(leaseSec) || 5)) * 1000);

    try {
      const res = await fetch("/api/demo/reset", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          new_run_id: nextRunId,
          fault_mode: modeToUse,
          suspect_timeout_ms: 3000,
          lease_ttl_ms: leaseMs,
          artificial_delay_ms: 0,
          cs_mode: csMode,
          cs_hold_ms: holdMs,
          clear_showtime_id: null
        })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.ok === false) {
        const failedNodes = data.nodes
          ? Object.entries(data.nodes)
              .filter(([, ok]) => !ok)
              .map(([k]) => k)
              .join(", ")
          : "";
        setApiBanner(
          `Reset cảnh báo (HTTP ${res.status}): db_ok=${String(data.db_truncated ?? false)}${
            failedNodes ? ` • Node lỗi: ${failedNodes}` : ""
          }`
        );
      }
      lastWatermarkRef.current = { runId: nextRunId, seq: 0 };
      setLiveEvents([]);
      setLiveHeartbeats([]);
      setShowHeartbeats(modeToUse === "FD_LEASE");
      setSandboxMsg("Chưa chạy");
      setFaultMode(modeToUse);
      await Promise.all([fetchSnapshot(), fetchSeats(showtimeIdRef.current), fetchConnectivity(true), fetchClusterInfo()]);
    } catch (e) {
      setApiBanner(`Lỗi mạng khi Reset cụm: ${String(e)}`);
    } finally {
      setResetBusy(false);
    }
  }

  async function applyCsConfig(releaseHeld = false) {
    if (csBusy) return;
    setCsBusy(true);
    setApiBanner(null);
    const holdMs = Math.round(Math.min(60, Math.max(0, parseFloat(csHoldSec) || 0)) * 1000);
    const leaseMs = Math.round(Math.min(60, Math.max(0.5, parseFloat(leaseSec) || 5)) * 1000);
    const targetId = csTargetNode === "ALL" ? null : Number(csTargetNode);
    try {
      const res = await fetch("/api/demo/cs-config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          target_node_id: releaseHeld ? null : targetId,
          cs_mode: csMode,
          cs_hold_ms: holdMs,
          lease_ttl_ms: leaseMs,
          release_held: releaseHeld
        })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.ok === false) {
        setApiBanner(`Cập nhật cấu hình CS thất bại: ${data.error || `HTTP ${res.status}`}`);
      } else {
        setCsModalOpen(false);
      }
      scheduleRefresh();
    } catch (e) {
      setApiBanner(`Lỗi mạng khi cấu hình CS: ${String(e)}`);
    } finally {
      setCsBusy(false);
    }
  }

  // Bug #53: Call public `/api/demo/ingest-toggle` instead of `/internal/monitor/ingest-toggle`!
  async function toggleIngest() {
    setApiBanner(null);
    const next = !(snapshot?.ingest_enabled ?? true);
    try {
      const res = await fetch("/api/demo/ingest-toggle", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled: next })
      });
      if (!res.ok) {
        setApiBanner(`Không bật/tắt được Collector (HTTP ${res.status})`);
      }
      fetchSnapshot();
    } catch (e) {
      setApiBanner(`Lỗi mạng khi đổi Collector: ${String(e)}`);
    }
  }

  const firstAvailableSeat = useMemo(
    () => seats.find((s) => s.db_status === "AVAILABLE") ?? null,
    [seats]
  );

  // Bug #74 & #94: Honest sandbox trigger (RA_OFF vs RA_ON, real outcomes, busy lock, no false "An toàn"!)
  async function runUnifiedFourContention() {
    if (sandboxBusy || !showtimeId || !firstAvailableSeat) return;
    setSandboxBusy(true);
    setApiBanner(null);
    setSandboxMsg(`Đang bắn thử trên ghế ${firstAvailableSeat.label}...`);
    const sandboxMode = faultMode === "RA_OFF" ? "RA_OFF" : "RA_ON";
    if (sandboxMode === "RA_OFF") {
      [1, 2, 3, 4].forEach((id) => flashPacket(id, "STORAGE", "DB"));
    }
    try {
      const r = await fetch("/api/demo/sandbox-run", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          mode: sandboxMode,
          showtime_id: showtimeId,
          seat_id: firstAvailableSeat.seat_id
        })
      });
      const d = await r.json().catch(() => ({}));
      if (!r.ok) {
        setSandboxMsg(`Lỗi bắn thử: ${d.error || `HTTP ${r.status}`}`);
        return;
      }
      const total = Math.max(1, Object.keys(d.outcomes || {}).length);
      const sc: number = d.success_count ?? 0;
      if (sc === 0) {
        const detail = Object.entries(d.outcomes || {})
          .map(([k, v]) => `${k}:${String(v)}`)
          .join(", ");
        setSandboxMsg(`0/${total} thành công (${detail || "không có máy online"})`);
      } else if (sc > 1) {
        setSandboxMsg(
          sandboxMode === "RA_OFF"
            ? `[RA_OFF TC17] ${sc}/${total} TRÙNG GHẾ ${firstAvailableSeat.label} (Double Booking!)`
            : `[VI PHẠM MUTEX] (${faultMode}): ${sc}/${total} cùng ghi ghế ${firstAvailableSeat.label}!`
        );
      } else {
        setSandboxMsg(
          sandboxMode === "RA_OFF"
            ? `[RA_OFF] ${sc}/${total} thành công (chỉ 1 máy chạm tới — cần ≥2 máy online)`
            : `[${faultMode} TC18] ${sc}/${total} AN TOÀN trên ghế ${firstAvailableSeat.label} — 0 trùng`
        );
      }
      scheduleRefresh();
    } catch (e) {
      setSandboxMsg(`Lỗi mạng: ${String(e)}`);
    } finally {
      setSandboxBusy(false);
    }
  }

  // Dynamic seat rows & column count from live seats (#74)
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

  const mergedEvents = useMemo(() => {
    const map = new Map<number, RunSnapshot["recent_events"][number]>();
    for (const ie of snapshot?.recent_events ?? []) map.set(ie.ingest_seq, ie);
    for (const ie of liveEvents) {
      if (!snapshot?.run_id || ie.event.run_id === snapshot.run_id) map.set(ie.ingest_seq, ie);
    }
    if (faultMode === "FD_LEASE" && showHeartbeats) {
      for (const ie of liveHeartbeats) {
        if (!snapshot?.run_id || ie.event.run_id === snapshot.run_id) map.set(ie.ingest_seq, ie);
      }
    }
    return Array.from(map.values()).sort((a, b) => b.ingest_seq - a.ingest_seq);
  }, [snapshot, liveEvents, liveHeartbeats, faultMode, showHeartbeats]);

  const events = useMemo(() => {
    const q = logSearch.trim().toLowerCase();
    return mergedEvents.filter((ie) => {
      const e = ie.event;
      if ((faultMode !== "FD_LEASE" || !showHeartbeats) && e.kind === "HEARTBEAT") return false;
      if (logNodeFilter !== "ALL" && `N${e.node_id}` !== logNodeFilter) return false;
      if (logCatFilter === "RA" && !["REQUEST_CREATED", "REQUEST_SENT", "REQUEST_RECEIVED", "REPLY_DEFERRED", "REPLY_SENT", "REPLY_RECEIVED", "ENTER_CS", "EXIT_CS"].includes(e.kind))
        return false;
      if (logCatFilter === "DB" && !["BOOKING_SUCCESS", "BOOKING_REJECTED", "BOOKING_ERROR", "FENCING_REJECTED"].includes(e.kind))
        return false;
      if (logCatFilter === "FD" && !["HEARTBEAT", "PEER_SUSPECTED", "EPOCH_CHANGED", "LEASE_EXPIRED", "NODE_JOINING", "NODE_REJOINED", "FAULT_INJECTED", "DEMO_SESSION_RESET", "REJOIN_REQUIRED"].includes(e.kind))
        return false;
      if (q) {
        const hay = `${e.kind} n${e.node_id} ${e.request_id ?? ""} ${e.resource ? `${e.resource.showtime_id}:${e.resource.seat_id}` : ""}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [mergedEvents, faultMode, showHeartbeats, logNodeFilter, logCatFilter, logSearch]);

  const onlineNodes = (conn?.nodes ?? []).filter((n) => n.monitor_reachable && n.active_fault !== "DEAD").length;
  // Bug #99: STRICT_RA requires ALL 4/4 online to be green; FD_LEASE requires >= 3/4!
  const nodesHealthy = faultMode === "STRICT_RA" ? onlineNodes === 4 : onlineNodes >= 3;
  const anySeqGap = Boolean(snapshot?.nodes.some((n) => n.seq_gap_detected));
  const heldNodes = (snapshot?.nodes ?? []).filter((n) => n.state === "HELD");
  const wantedNodes = (snapshot?.nodes ?? []).filter((n) => n.state === "WANTED");
  const now = performance.now();

  const openNodeTab = (rawUrl?: string) => {
    const u = resolveNodeUrl(rawUrl);
    if (u) window.open(u, "_blank", "noopener,noreferrer");
  };

  return (
    <div className="shell">
      <div className="topbar">
        <div className="brand">
          <span className="brand-logo">DC</span>
          <span>DISTRIBUTED CINEMA • MONITOR</span>
          <span className="pill pill-epoch mono">Run: {snapshot?.run_id ?? "..."}</span>
          <span className={`pill mono ${wsConnected ? "pill-held" : "pill-sold"}`}>{wsConnected ? "WS LIVE" : "RECONNECT"}</span>
          {monitorInfo?.lan_urls?.[0] && (
            <button
              type="button"
              className="btn mono"
              style={{ padding: "2px 7px", fontSize: 10 }}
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
              title="Nhập địa chỉ IP này trên Laptop 1–4 để kết nối vào cụm LAN (bấm để copy)"
            >
              {copiedIp ? "Đã copy IP" : `LAN: ${monitorInfo.lan_urls[0].replace(/^https?:\/\//, "")}`}
            </button>
          )}
        </div>
        <div className="row">
          <div className="mode-group">
            <button
              type="button"
              className={`btn ${faultMode === "RA_OFF" ? "danger active" : ""}`}
              style={{ padding: "3px 7px", fontSize: 10.2 }}
              disabled={resetBusy}
              onClick={() => resetCluster("RA_OFF")}
              title="Tắt hoàn toàn Ricart–Agrawala (TC17 — không Heartbeat, không khóa CS → gây Double Booking)"
            >
              Tắt RA
            </button>
            <button
              type="button"
              className={`btn ${faultMode === "STRICT_RA" ? "mode-strict active" : ""}`}
              style={{ padding: "3px 7px", fontSize: 10.2 }}
              disabled={resetBusy}
              onClick={() => resetCluster("STRICT_RA")}
              title="Ricart–Agrawala 1981 nguyên bản (không chạy Heartbeat)"
            >
              RA Thường
            </button>
            <button
              type="button"
              className={`btn ${faultMode === "FD_LEASE" ? "mode-fd active" : ""}`}
              style={{ padding: "3px 7px", fontSize: 10.2 }}
              disabled={resetBusy}
              onClick={() => resetCluster("FD_LEASE")}
              title="RA + Heartbeat Failure Detector + Majority Epoch + CS Lease + Fencing Token"
            >
              FD/Lease
            </button>
          </div>
          <button type="button" className="btn" onClick={() => setCsModalOpen(true)}>
            CS: {csMode === "MANUAL_HOLD" ? "Giữ tay" : `${csHoldSec}s`} | L:{leaseSec}s
          </button>
          <button type="button" className="btn" onClick={() => setLight((v) => !v)}>
            {light ? "Tối" : "Sáng"}
          </button>
          <a className="btn" href={`/api/export/csv?run_id=${encodeURIComponent(snapshot?.run_id ?? "")}`} target="_blank" rel="noopener noreferrer">
            CSV
          </a>
          <a className="btn" href={`/api/export/jsonl?run_id=${encodeURIComponent(snapshot?.run_id ?? "")}`} target="_blank" rel="noopener noreferrer">
            JSONL
          </a>
          <button type="button" className="btn primary" disabled={resetBusy} onClick={() => resetCluster()}>
            {resetBusy ? "Đang reset..." : "Reset cụm"}
          </button>
        </div>
      </div>

      {apiBanner && (
        <div className="pill pill-sold" style={{ borderRadius: 0, padding: "4px 12px", justifyContent: "space-between", width: "100%" }}>
          <span>Cảnh báo: {apiBanner}</span>
          <button type="button" className="btn" style={{ padding: "1px 6px", fontSize: 10 }} onClick={() => setApiBanner(null)}>x</button>
        </div>
      )}

      <div className="main">
        <div className="summary">
          <div className="stat">
            <div><div className="stat-lbl">Nodes Alive</div><div className="mono" style={{ fontSize: 9.5, color: "var(--muted)" }}>{faultMode === "STRICT_RA" ? "Cần 4/4" : "Quorum ≥3/4"}</div></div>
            <div className="stat-val mono" style={{ color: nodesHealthy ? "var(--held)" : "var(--sold)" }}>{onlineNodes}/4</div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">REQ / REP (Logic)</div><div className="mono" style={{ fontSize: 9.5, color: "var(--muted)" }}>Retry: {metrics?.retries ?? 0}</div></div>
            <div className="stat-val mono" style={{ fontSize: 15 }}>
              <span style={{ color: "var(--req)" }}>{snapshot?.unique_requests ?? 0}</span>/
              <span style={{ color: "var(--rep)" }}>{snapshot?.unique_replies ?? 0}</span>
            </div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">Wait p50 / p95</div><div className="mono" style={{ fontSize: 9.5, color: "var(--muted)" }}>CS p50: {metrics?.p50_cs_ms ?? 0}ms</div></div>
            <div className="stat-val mono" style={{ fontSize: 13.5, color: "var(--accent)" }}>
              {metrics?.p50_wait_ms ?? 0}/{metrics?.p95_wait_ms ?? 0}ms
            </div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">PostgreSQL 127.0.0.1</div><div style={{ fontSize: 9.5, color: "var(--muted)" }}>5432 đóng LAN</div></div>
            <div className="stat-val mono" style={{ color: conn?.db_ready ? "var(--held)" : "var(--sold)", fontSize: 13.5 }}>{conn?.db_ready ? "READY" : "DOWN"}</div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">SOLD / REJ / ERR</div><div style={{ fontSize: 9.5, color: "var(--muted)" }}>Storage Gateway</div></div>
            <div className="stat-val mono" style={{ fontSize: 14.5 }}>
              <span style={{ color: "var(--held)" }}>{snapshot?.booking_success ?? 0}</span>/
              <span style={{ color: "var(--wanted)" }}>{snapshot?.booking_rejected ?? 0}</span>/
              <span style={{ color: "var(--sold)" }}>{snapshot?.booking_error ?? 0}</span>
            </div>
          </div>
          <div className="stat" title={snapshot?.mutex_detail ?? ""}>
            <div style={{ minWidth: 0 }}>
              <div className="stat-lbl">DAG Mutex {anySeqGap ? "(GAP)" : ""}</div>
              <div style={{ fontSize: 9.2, color: "var(--muted)", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis", maxWidth: 130 }}>
                {snapshot?.mutex_detail ?? faultMode}
              </div>
            </div>
            <div className="stat-val" style={{ fontSize: 12.5, color: snapshot?.mutex_status === "PASS" ? "var(--held)" : snapshot?.mutex_status === "FAIL" ? "var(--sold)" : "var(--wanted)" }}>
              {snapshot?.mutex_status ?? "OBSERVING"}
            </div>
          </div>
        </div>

        <div className="bento">
          {/* COL 1: Live Seat Map + Event Log */}
          <div className="col">
            <div className="card" style={{ flexShrink: 0 }}>
              <div className="card-hd">
                <div className="card-title">Live Seat Map (PG + RA Overlay)</div>
                <select className="select" value={showtimeId ?? ""} onChange={(e) => setShowtimeId(Number(e.target.value))}>
                  {showtimes.map((s) => (
                    <option key={s.id} value={s.id}>Suất #{s.id} • {s.movie_title}</option>
                  ))}
                </select>
              </div>
              <div className="screen-bar">
                MÀN HÌNH — {(activeShowtime?.movie_title ?? "CINEMA").toUpperCase()} • {activeShowtime?.room_name ?? ""}
              </div>
              <div className="seat-grid" style={{ gridTemplateColumns: `16px repeat(${maxSeatCols}, minmax(0, 1fr))` }}>
                {seatRows.map(({ letter, list }) => (
                  <React.Fragment key={letter}>
                    <div className="mono" style={{ textAlign: "center", fontWeight: 800, color: "var(--muted)", fontSize: 10 }}>{letter}</div>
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
                          ? "TRÙNG!"
                          : s.db_status === "SOLD"
                          ? `N${s.ticket?.booked_by_node ?? "?"}`
                          : s.ra_overlay.held_by
                          ? `H:N${s.ra_overlay.held_by.node_id}`
                          : s.ra_overlay.wanted_by.length > 0
                          ? `W:${s.ra_overlay.wanted_by.length}`
                          : "Trống";
                      return (
                        <div key={s.seat_id} className={`seat ${cls}`} title={s.ticket?.customer_name ?? s.label}>
                          <div>{s.label}</div>
                          <div style={{ fontSize: 8 }}>{sub}</div>
                        </div>
                      );
                    })}
                  </React.Fragment>
                ))}
              </div>
              <div className="legend" style={{ justifyContent: "center" }}>
                <span className="legend-item"><span className="swatch" style={{ background: light ? "#f8fafc" : "#1e293b", borderColor: "#94a3b8" }} />Trống</span>
                <span className="legend-item"><span className="swatch" style={{ background: light ? "#fef3c7" : "rgba(245,158,11,0.35)", borderColor: "#f59e0b" }} />WANTED</span>
                <span className="legend-item"><span className="swatch" style={{ background: light ? "#bbf7d0" : "rgba(34,197,94,0.4)", borderColor: "#22c55e" }} />HELD</span>
                <span className="legend-item"><span className="swatch" style={{ background: light ? "#fee2e2" : "rgba(239,68,68,0.35)", borderColor: "#ef4444" }} />SOLD</span>
                <span className="legend-item"><span className="swatch" style={{ background: light ? "#fae8ff" : "rgba(217,70,239,0.35)", borderColor: "#f43f5e" }} />TRÙNG GHẾ</span>
              </div>
              <div className="cs-banner mono">
                <span>
                  {(() => {
                    const activeSeats = seats.filter((s) => s.ra_overlay.held_by || s.ra_overlay.wanted_by.length > 0);
                    if (activeSeats.length > 0) {
                      const lanes = activeSeats.map((s) => {
                        const h = s.ra_overlay.held_by
                          ? `HELD N${s.ra_overlay.held_by.node_id}(ts=${s.ra_overlay.held_by.request_ts})`
                          : "";
                        const w =
                          s.ra_overlay.wanted_by.length > 0
                            ? `WAIT ${s.ra_overlay.wanted_by.map((x) => `N${x.node_id}(ts=${x.request_ts})`).join(",")}`
                            : "";
                        const isConflict = (s.ra_overlay.held_by ? 1 : 0) + s.ra_overlay.wanted_by.length >= 2;
                        return `[${s.label}${isConflict ? "·TRÙNG" : ""}: ${[h, w].filter(Boolean).join(" | ")}]`;
                      });
                      return `CS song song (${activeSeats.length} ghế): ${lanes.join(" • ")}`;
                    }
                    if (heldNodes.length > 0) {
                      return `HELD: ${heldNodes.map((n) => `N${n.node_id}(ts=${n.request_ts ?? n.clock})`).join(", ")}${wantedNodes.length ? ` → WAIT: ${wantedNodes.map((n) => `N${n.node_id}(ts=${n.request_ts ?? n.clock})`).join(", ")}` : ""}`;
                    }
                    if (wantedNodes.length > 0) {
                      return `WANTED: ${wantedNodes.map((n) => `N${n.node_id}(ts=${n.request_ts ?? n.clock})`).join(", ")}`;
                    }
                    return "Sẵn sàng quan sát tranh chấp P2P realtime từ 4 Booking Node!";
                  })()}
                </span>
                {heldNodes.length > 0 && (
                  <button type="button" className="btn success" style={{ padding: "1.5px 7px", fontSize: 10 }} disabled={csBusy} onClick={() => applyCsConfig(true)}>
                    Commit &amp; Thoát CS
                  </button>
                )}
              </div>
            </div>

            <div className="card" style={{ flex: 1 }}>
              <div className="card-hd">
                <div className="card-title">Live Event Log ({events.length})</div>
                <div className="row">
                  {["ALL", "RA", "FD", "DB"].map((c) => (
                    <button type="button" key={c} className={`btn ${logCatFilter === c ? "active" : ""}`} style={{ padding: "1.5px 5px", fontSize: 9.2 }} onClick={() => setLogCatFilter(c)}>{c}</button>
                  ))}
                  <button
                    type="button"
                    className={`btn ${faultMode === "FD_LEASE" && showHeartbeats ? "active" : ""}`}
                    style={{ padding: "1.5px 5px", fontSize: 9 }}
                    disabled={faultMode !== "FD_LEASE"}
                    onClick={() => setShowHeartbeats((v) => !v)}
                  >
                    {faultMode !== "FD_LEASE" ? "HB:OFF" : showHeartbeats ? "HB:ON" : "HB"}
                  </button>
                  <button
                    type="button"
                    className={`btn ${logPaused ? "warn" : ""}`}
                    style={{ padding: "1.5px 5px", fontSize: 9 }}
                    onClick={() => setLogPaused((v) => !v)}
                    title="Tạm dừng / tiếp tục stream log"
                  >
                    {logPaused ? "Tiếp tục" : "Tạm dừng"}
                  </button>
                  <select className="select" style={{ padding: "1px 4px", fontSize: 9.2 }} value={logNodeFilter} onChange={(e) => setLogNodeFilter(e.target.value)}>
                    <option value="ALL">4 Máy</option>
                    {[1, 2, 3, 4].map((i) => <option key={i} value={`N${i}`}>N{i}</option>)}
                  </select>
                  <input
                    className="input mono"
                    style={{ width: 82, padding: "1.5px 5px", fontSize: 9.5 }}
                    placeholder="Lọc ghế/req"
                    value={logSearch}
                    onChange={(e) => setLogSearch(e.target.value)}
                  />
                </div>
              </div>
              <div className="log-box mono">
                <div className="log-hd">
                  <span>#</span><span>+ms</span><span>Nguồn</span><span>Ep·Clk</span><span>Sự kiện</span><span>Chi tiết (Resource / Kết quả)</span>
                </div>
                {events.map((ie) => {
                  const e = ie.event;
                  const fmt = formatEventSummary(e);
                  const shortKind = e.kind.replace("BOOKING_", "").replace("REQUEST_", "REQ_").replace("REPLY_", "REP_").replace("DEMO_SESSION_", "DEMO_");
                  return (
                    <div key={ie.ingest_seq} className="log-rw">
                      <span style={{ color: "var(--muted)" }}>{ie.ingest_seq}</span>
                      <span style={{ color: "var(--muted)" }}>+{(e.mono_ms / 1000).toFixed(1)}s</span>
                      <span style={{ fontWeight: 700 }}>{fmt.actor}</span>
                      <span style={{ color: "var(--accent)", fontWeight: 700 }}>E{e.epoch}·C{e.clock}</span>
                      <span><span className="log-tag" style={badgeStyle(e.kind, light)}>{shortKind}</span></span>
                      <span>{fmt.detail}</span>
                    </div>
                  );
                })}
              </div>
            </div>
          </div>

          {/* COL 2: Realtime 2-Layer SVG Topology + Node Table */}
          <div className="col">
            <div className="card" style={{ flex: 1.05 }}>
              <div className="card-hd">
                <div className="card-title">Kiến trúc 2 Tầng Realtime (:8080 &amp; :8090)</div>
                <div className="row">
                  <span className="pill pill-req">REQ</span>
                  <span className="pill pill-rep">REP</span>
                  <span className="pill pill-held">DB WRITE</span>
                </div>
              </div>
              <div className="topo-wrap">
                <svg viewBox="0 0 480 228" style={{ width: "100%", height: "100%", maxHeight: 245 }}>
                  <defs>
                    <marker id="arr-req" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto"><path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#38bdf8" /></marker>
                    <marker id="arr-rep" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto"><path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#c084fc" /></marker>
                    <marker id="arr-db" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto"><path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#22c55e" /></marker>
                    <marker id="arr-join" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto"><path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#818cf8" /></marker>
                    <filter id="glow-pkt" x="-40%" y="-40%" width="180%" height="180%">
                      <feGaussianBlur stdDeviation="2.2" result="blur" />
                      <feMerge><feMergeNode in="blur" /><feMergeNode in="SourceGraphic" /></feMerge>
                    </filter>
                  </defs>
                  <rect x="8" y="6" width="298" height="216" rx="10" fill={light ? "#f0f9ff" : "rgba(15,23,42,0.5)"} stroke="#0284c7" strokeDasharray="4 3" />
                  <text x="157" y="19" fill={light ? "#0369a1" : "#7dd3fc"} fontSize="8.5" fontWeight="800" textAnchor="middle">CONTROL PLANE: 4 PEER FULL-MESH (:8080) — REALTIME</text>

                  {[1, 2, 3, 4].map((i) =>
                    [1, 2, 3, 4].filter((j) => j > i).map((j) => {
                      const a = NODE_POS[i], b = NODE_POS[j];
                      const dx = b.x - a.x, dy = b.y - a.y, dist = Math.hypot(dx, dy) || 1;
                      const x1 = a.x + (dx / dist) * (NODE_RADIUS + 1), y1 = a.y + (dy / dist) * (NODE_RADIUS + 1);
                      const x2 = b.x - (dx / dist) * (NODE_RADIUS + 1), y2 = b.y - (dy / dist) * (NODE_RADIUS + 1);
                      const ok = Boolean(conn?.mesh_matrix?.[String(i)]?.[String(j)] && conn?.mesh_matrix?.[String(j)]?.[String(i)]);
                      return (
                        <g key={`${i}-${j}`}>
                          <line x1={x1} y1={y1} x2={x2} y2={y2} stroke={ok ? (light ? "#cbd5e1" : "rgba(71,85,105,0.55)") : "#dc2626"} strokeWidth="1.3" strokeDasharray={ok ? undefined : "4 4"} />
                          {ok && <line x1={x1} y1={y1} x2={x2} y2={y2} stroke={light ? "rgba(2,132,199,0.4)" : "rgba(56,189,248,0.32)"} strokeWidth="1.3" className="mesh-live" />}
                        </g>
                      );
                    })
                  )}

                  {packetsRef.current.map((p) => {
                    const tRaw = Math.max(0, Math.min(1, (now - p.start) / p.duration));
                    const t = 1 - Math.pow(1 - tRaw, 2);
                    const cx = p.x1 + (p.x2 - p.x1) * t;
                    const cy = p.y1 + (p.y2 - p.y1) * t;
                    const col = p.type === "DB" ? "#22c55e" : p.type === "JOIN" ? "#818cf8" : p.type === "REQUEST" ? "#38bdf8" : "#c084fc";
                    const mk = p.type === "DB" ? "url(#arr-db)" : p.type === "JOIN" ? "url(#arr-join)" : p.type === "REQUEST" ? "url(#arr-req)" : "url(#arr-rep)";
                    return (
                      <g key={p.id}>
                        <line x1={p.x1} y1={p.y1} x2={p.x2} y2={p.y2} stroke={col} strokeOpacity="0.45" strokeWidth="1.6" markerEnd={mk} />
                        <line x1={p.x1} y1={p.y1} x2={cx} y2={cy} stroke={col} strokeWidth="2.4" strokeLinecap="round" />
                        <circle cx={cx} cy={cy} r="3.6" fill="#fff" stroke={col} strokeWidth="2" filter="url(#glow-pkt)" />
                      </g>
                    );
                  })}

                  {[1, 2, 3, 4].map((i) => {
                    const obs = snapshot?.nodes.find((n) => n.node_id === i);
                    const c = conn?.nodes.find((n) => n.node_id === i);
                    const registered = Boolean(c?.url);
                    const alive = Boolean(c?.monitor_reachable && c?.active_fault !== "DEAD");
                    // Bug #99: Preserve last observed RA state when node goes offline (never erase HELD!)
                    const lastRaState = obs?.state ?? "RELEASED";
                    const stroke = !registered ? "#94a3b8" : !alive ? "#dc2626" : lastRaState === "HELD" ? "#16a34a" : lastRaState === "WANTED" ? "#d97706" : "#64748b";
                    const fill = !registered
                      ? light ? "#f8fafc" : "#0f172a"
                      : !alive
                      ? light ? "#fee2e2" : "#450a0a"
                      : lastRaState === "HELD"
                      ? light ? "#dcfce7" : "#14532d"
                      : lastRaState === "WANTED"
                      ? light ? "#fef3c7" : "#451a03"
                      : light ? "#ffffff" : "#1e293b";
                    const pos = NODE_POS[i];
                    const lbl = c?.node_label || monitorInfo?.node_labels?.[String(i)] || "";
                    const ipOnly = shortHost(c?.url);
                    const idCaption = lbl ? (lbl.length > 10 ? lbl.slice(0, 10) + "…" : lbl) : ipOnly;
                    const innerSub = !registered
                      ? "CHỜ"
                      : !alive
                      ? lastRaState !== "RELEASED"
                        ? `OFF·${lastRaState === "HELD" ? "H" : "W"}`
                        : "OFF"
                      : lastRaState === "HELD"
                      ? "HELD"
                      : lastRaState === "WANTED"
                      ? "WAIT"
                      : `C:${obs?.clock ?? 0}`;
                    return (
                      <g
                        key={i}
                        role={registered ? "button" : undefined}
                        tabIndex={registered ? 0 : undefined}
                        style={{ cursor: registered ? "pointer" : "default" }}
                        onClick={() => openNodeTab(c?.url)}
                        onKeyDown={(e) => (e.key === "Enter" || e.key === " ") && openNodeTab(c?.url)}
                      >
                        {alive && lastRaState === "WANTED" && (
                          <circle cx={pos.x} cy={pos.y} r={NODE_RADIUS + 5} fill="none" stroke="#f59e0b" strokeWidth="1.8" strokeDasharray="6 4" className="halo-wanted" />
                        )}
                        {alive && lastRaState === "HELD" && (
                          <circle cx={pos.x} cy={pos.y} r={NODE_RADIUS + 2} fill="none" stroke="#22c55e" className="halo-held-ripple" />
                        )}
                        <circle cx={pos.x} cy={pos.y} r={NODE_RADIUS} fill={fill} stroke={stroke} strokeWidth="2.4" strokeDasharray={!registered ? "4 3" : undefined} />
                        <text x={pos.x} y={pos.y - 1} fill={light ? "#0f172a" : "#f8fafc"} fontSize="11.5" fontWeight="800" textAnchor="middle">N{i}</text>
                        <text x={pos.x} y={pos.y + 10} fill={light ? "#334155" : "#cbd5e1"} fontSize="7.1" fontWeight="700" textAnchor="middle">
                          {innerSub}
                        </text>
                        {(lastRaState === "WANTED" || lastRaState === "HELD") && obs?.request_ts != null ? (
                          <>
                            <rect x={pos.x - 19} y={pos.y + NODE_RADIUS + 3} width="38" height="12" rx="6" fill={!alive ? "#dc2626" : lastRaState === "HELD" ? "#16a34a" : "#d97706"} />
                            <text x={pos.x} y={pos.y + NODE_RADIUS + 11.5} fill="#fff" fontSize="7.5" fontWeight="800" textAnchor="middle">({obs.request_ts},{i})</text>
                          </>
                        ) : registered && idCaption ? (
                          <text x={pos.x} y={pos.y + NODE_RADIUS + 11} fill={light ? "#475569" : "#94a3b8"} fontSize="7.4" fontWeight="700" textAnchor="middle">
                            {idCaption}
                          </text>
                        ) : null}
                      </g>
                    );
                  })}

                  <rect x="318" y="14" width="152" height="202" rx="10" fill={light ? "#eef2ff" : "rgba(23,37,84,0.6)"} stroke="#4f46e5" strokeDasharray="4 3" />
                  <text x="394" y="30" fill={light ? "#3730a3" : "#c7d2fe"} fontSize="9.5" fontWeight="800" textAnchor="middle">LAPTOP 5 (:8090)</text>
                  <rect x="330" y="42" width="128" height="38" rx="6" fill={light ? "#fff" : "#0f172a"} stroke="#6366f1" />
                  <text x="394" y="58" fill={light ? "#1e1b4b" : "#e0e7ff"} fontSize="9.5" fontWeight="700" textAnchor="middle">Monitor Collector</text>
                  <text x="394" y="71" fill={snapshot?.ingest_enabled ? "#16a34a" : "#d97706"} fontSize="8" fontWeight="700" textAnchor="middle">
                    /internal/events • {snapshot?.ingest_enabled ? "ON" : "OFF"}
                  </text>
                  <rect x="330" y="92" width="128" height="44" rx="6" fill={light ? "#fff" : "#0f172a"} stroke="#16a34a" />
                  <text x="394" y="109" fill={light ? "#14532d" : "#bbf7d0"} fontSize="9.5" fontWeight="700" textAnchor="middle">Storage Gateway</text>
                  <text x="394" y="122" fill={light ? "#475569" : "#94a3b8"} fontSize="8" textAnchor="middle">Stateless • Không khóa CS</text>
                  <line x1="394" y1="136" x2="394" y2="156" stroke="#16a34a" strokeWidth="1.8" markerEnd="url(#arr-db)" />
                  <rect x="330" y="158" width="128" height="48" rx="6" fill={light ? "#dcfce7" : "#064e3b"} stroke="#10b981" />
                  <text x="394" y="175" fill={light ? "#14532d" : "#ecfdf5"} fontSize="10" fontWeight="800" textAnchor="middle">PostgreSQL</text>
                  <text x="394" y="188" fill={light ? "#166534" : "#a7f3d0"} fontSize="8" textAnchor="middle">127.0.0.1 • pool=15</text>
                  <text x="394" y="200" fill={light ? "#92400e" : "#fcd34d"} fontSize="7.6" fontWeight="700" textAnchor="middle">5432 đóng ra LAN</text>
                </svg>
              </div>
            </div>

            <div className="card" style={{ flex: 0.95 }}>
              <div className="card-hd">
                <div className="card-title">Trạng thái 4 Peer Node (Bấm hàng để mở máy)</div>
                <span className="mono" style={{ fontSize: 9.5, color: "var(--muted)" }}>Epoch / Clock / RA / HB</span>
              </div>
              <div className="table-wrap">
                <table>
                  <thead><tr><th>Định danh / IP</th><th>Ep·Clk</th><th>ts</th><th>Ghế</th><th>REPLY (OK / Chờ)</th><th>RA State</th><th>Fault / HB</th></tr></thead>
                  <tbody>
                    {[1, 2, 3, 4].map((i) => {
                      const n = snapshot?.nodes.find((x) => x.node_id === i);
                      const c = conn?.nodes.find((x) => x.node_id === i);
                      const registered = Boolean(c?.url);
                      const alive = Boolean(c?.monitor_reachable && c?.active_fault !== "DEAD");
                      const lbl = c?.node_label || monitorInfo?.node_labels?.[String(i)] || "";
                      const ipText = shortHost(c?.url);
                      const fault = c?.active_fault ?? "NONE";
                      const raSt = n?.state ?? "RELEASED";
                      // Bug #99: Keep last RA state visible even when offline (e.g. OFF • HELD)!
                      const stateBadge = !registered
                        ? "CHỜ"
                        : !alive
                        ? raSt !== "RELEASED"
                          ? `OFF • ${raSt}`
                          : "OFF"
                        : raSt;
                      const resList = n?.active_resources && n.active_resources.length > 0
                        ? n.active_resources
                        : n?.active_resource
                        ? [n.active_resource]
                        : [];
                      const resTxt = resList.length > 0
                        ? resList.slice(0, 2).map((r) => `#${r.showtime_id}:${r.seat_id}`).join(",") + (resList.length > 2 ? `+${resList.length - 2}` : "")
                        : "—";
                      const tsTxt = n?.request_ts != null ? `ts=${n.request_ts}` : "—";
                      const gotPeers = n?.received_peers ?? [];
                      const pendPeers = n?.pending_peers ?? [];
                      const repTxt =
                        !registered || raSt === "RELEASED"
                          ? "—"
                          : `${n?.replies_received ?? gotPeers.length}/${n?.replies_expected ?? 3} [${gotPeers.map((p) => `N${p}`).join(",") || "—"}${pendPeers.length ? ` | -${pendPeers.map((p) => `N${p}`).join(",")}` : ""}]`;
                      const hbTxt =
                        c?.last_heartbeat_ms_ago != null ? ` · ${(c.last_heartbeat_ms_ago / 1000).toFixed(1)}s` : "";
                      return (
                        <tr
                          key={i}
                          className="mono"
                          style={{ cursor: registered ? "pointer" : "default" }}
                          onClick={() => openNodeTab(c?.url)}
                        >
                          <td style={{ maxWidth: 120, overflow: "hidden", textOverflow: "ellipsis" }}>
                            <b>N{i}</b>{" "}
                            <span style={{ fontSize: 9, color: "var(--muted)" }}>
                              {registered ? `${lbl ? `${lbl} · ` : ""}${ipText}` : "chưa kết nối"}
                            </span>
                          </td>
                          <td>{registered ? `E${c?.epoch ?? n?.epoch ?? 1}·C${n?.clock ?? 0}` : "—"}</td>
                          <td style={{ fontSize: 9.2, color: n?.request_ts != null ? "var(--accent)" : "var(--muted)", fontWeight: 700 }}>{tsTxt}</td>
                          <td style={{ fontSize: 9.2 }}>{resTxt}</td>
                          <td style={{ fontSize: 9, color: raSt === "HELD" ? "var(--held)" : raSt === "WANTED" ? "var(--wanted)" : "var(--muted)" }} title={repTxt}>{repTxt}</td>
                          <td>
                            <span
                              className={`pill ${
                                !alive && registered
                                  ? "pill-sold"
                                  : raSt === "HELD"
                                  ? "pill-held"
                                  : raSt === "WANTED"
                                  ? "pill-wanted"
                                  : ""
                              }`}
                            >
                              {stateBadge}
                            </span>
                          </td>
                          <td style={{ color: fault === "NONE" ? "var(--muted)" : "var(--sold)", fontWeight: fault === "NONE" ? 400 : 700, fontSize: 9.2 }}>
                            {registered ? `${fault}${hbTxt}` : "—"}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>
          </div>

          {/* COL 3: Connectivity Matrix + Sandbox */}
          <div className="col">
            <div className="card" style={{ flex: 1 }}>
              <div className="card-hd">
                <div className="card-title">Kết nối Cụm 5 Laptop</div>
                <div className="row">
                  <button type="button" className="btn" style={{ padding: "2px 6px", fontSize: 9.5 }} onClick={toggleIngest}>
                    Log: {snapshot?.ingest_enabled ? "ON" : "OFF"}
                  </button>
                  <button type="button" className="btn primary" style={{ padding: "2px 7px", fontSize: 9.5 }} onClick={() => fetchConnectivity(true)}>
                    Check
                  </button>
                </div>
              </div>
              <div className="table-wrap">
                <table>
                  <thead><tr><th>Node (Định danh)</th><th>Health / Run</th><th>RTT</th><th>Storage</th></tr></thead>
                  <tbody className="mono">
                    {(conn?.nodes ?? []).map((n) => {
                      const lbl = n.node_label || monitorInfo?.node_labels?.[String(n.node_id)] || "";
                      const ipText = shortHost(n.url);
                      const runMismatch = Boolean(n.monitor_reachable && !n.run_id_match);
                      const fwHint =
                        n.url && !n.monitor_reachable
                          ? `Máy ${ipText} đã đăng ký nhưng Monitor không ping được cổng 8080 — kiểm tra Windows Firewall!`
                          : runMismatch
                          ? `LỆCH RUN_ID: máy đang ở ${n.run_id ?? "?"}, Monitor ở ${conn?.expected_run_id}`
                          : n.url || "Chưa có laptop đăng ký slot này";
                      return (
                        <tr key={n.node_id} title={fwHint}>
                          <td style={{ maxWidth: 120, overflow: "hidden", textOverflow: "ellipsis" }}>
                            <b>N{n.node_id}</b>{" "}
                            <span style={{ fontSize: 9, color: "var(--muted)" }}>
                              {n.url ? (lbl ? `${lbl} (${ipText})` : ipText) : "—"}
                            </span>
                          </td>
                          <td>
                            <span
                              className={`pill ${
                                runMismatch
                                  ? "pill-wanted"
                                  : n.monitor_reachable && n.active_fault !== "DEAD"
                                  ? "pill-held"
                                  : !n.url
                                  ? ""
                                  : "pill-sold"
                              }`}
                            >
                              {!n.url
                                ? "CHỜ"
                                : !n.monitor_reachable
                                ? "FW/OFF"
                                : runMismatch
                                ? "LỆCH RUN"
                                : n.active_fault === "NONE"
                                ? "ALIVE"
                                : n.active_fault}
                            </span>
                          </td>
                          <td>{n.rtt_ms != null ? `${n.rtt_ms}ms` : "—"}</td>
                          <td style={{ color: !n.url ? "var(--muted)" : n.storage_reachable ? "var(--held)" : "var(--sold)", fontWeight: 700 }}>
                            {!n.url ? "—" : n.storage_reachable ? ":8090 OK" : "ERR"}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>

              <div style={{ fontSize: 10, fontWeight: 700, color: "var(--muted)", marginTop: 4 }}>
                Ma trận Full-Mesh 4×4 ({conn?.mesh_ok_links ?? 0}/12 hướng)
              </div>
              <table className="matrix mono">
                <thead><tr><th>→</th>{[1, 2, 3, 4].map((i) => <th key={i}>N{i}</th>)}</tr></thead>
                <tbody>
                  {[1, 2, 3, 4].map((i) => (
                    <tr key={i}>
                      <th>N{i}</th>
                      {[1, 2, 3, 4].map((j) => {
                        if (i === j) return <td key={j}>—</td>;
                        const ok = Boolean(conn?.mesh_matrix?.[String(i)]?.[String(j)]);
                        return <td key={j}><span className={ok ? "cell-ok" : "cell-fail"}>{ok ? "OK" : "--"}</span></td>;
                      })}
                    </tr>
                  ))}
                </tbody>
              </table>

              <div className="sandbox">
                <div style={{ display: "flex", justifyContent: "space-between", fontWeight: 800, marginBottom: 4 }}>
                  <span>Kiểm chứng 4 máy tranh 1 ghế ({faultMode})</span>
                  <span className="mono" style={{ fontSize: 9.5, color: faultMode === "RA_OFF" ? "var(--sold)" : "var(--held)" }}>
                    {faultMode === "FD_LEASE" ? "HB: ON" : "HB: OFF"}
                  </span>
                </div>
                <div style={{ fontSize: 9.6, color: "var(--muted)", marginBottom: 5 }}>{sandboxMsg}</div>
                <button
                  type="button"
                  className={`btn ${faultMode === "RA_OFF" ? "danger" : "primary"}`}
                  style={{ width: "100%", justifyContent: "center" }}
                  disabled={sandboxBusy || !firstAvailableSeat}
                  onClick={runUnifiedFourContention}
                >
                  {sandboxBusy
                    ? "Đang bắn thử..."
                    : !firstAvailableSeat
                    ? "Không còn ghế trống — bấm Reset cụm"
                    : faultMode === "RA_OFF"
                    ? `Bắn thử ghế ${firstAvailableSeat.label} (RA_OFF → Double Booking!)`
                    : `Bắn thử ghế ${firstAvailableSeat.label} (${faultMode} -> 1 máy thắng)`}
                </button>
              </div>
            </div>
          </div>
        </div>
      </div>

      {csModalOpen && (
        <div className="modal-bg" onClick={() => setCsModalOpen(false)}>
          <div
            className="modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="monitor-cs-title"
            onClick={(e) => e.stopPropagation()}
          >
            <div id="monitor-cs-title" style={{ fontWeight: 800, fontSize: 14 }}>
              Cấu hình CS &amp; Lease TTL
            </div>
            <div>
              <label htmlFor="cs-target-select" style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, display: "block", marginBottom: 3 }}>
                Phạm vi áp dụng
              </label>
              <select
                id="cs-target-select"
                className="select"
                style={{ width: "100%" }}
                value={csTargetNode}
                onChange={(e) => setCsTargetNode(e.target.value)}
              >
                <option value="ALL">Toàn cụm (4 Node)</option>
                {[1, 2, 3, 4].map((i) => (
                  <option key={i} value={String(i)}>Chỉ Node {i}</option>
                ))}
              </select>
            </div>
            <div className="row">
              <button type="button" className={`btn ${csMode === "AUTO" ? "primary" : ""}`} onClick={() => setCsMode("AUTO")}>Tự động (AUTO)</button>
              <button type="button" className={`btn ${csMode === "MANUAL_HOLD" ? "success" : ""}`} onClick={() => setCsMode("MANUAL_HOLD")}>Giữ tay (MANUAL_HOLD)</button>
            </div>
            <div>
              <label htmlFor="monitor-cs-hold" style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, display: "block" }}>
                CS Hold (giây — 0s đến 60s)
              </label>
              <input id="monitor-cs-hold" className="input mono" type="number" min="0" max="60" step="0.1" value={csHoldSec} onChange={(e) => setCsHoldSec(e.target.value)} />
            </div>
            <div>
              <label htmlFor="monitor-cs-lease" style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, display: "block" }}>
                CS Lease TTL — T_lease (giây — 0.5s đến 60s, FD_LEASE)
              </label>
              <input id="monitor-cs-lease" className="input mono" type="number" min="0.5" max="60" step="0.5" value={leaseSec} onChange={(e) => setLeaseSec(e.target.value)} />
            </div>
            <div className="row" style={{ justifyContent: "flex-end" }}>
              <button type="button" className="btn" onClick={() => setCsModalOpen(false)}>Đóng</button>
              <button type="button" className="btn primary" disabled={csBusy} onClick={() => applyCsConfig(false)}>
                {csBusy ? "Đang lưu..." : "Áp dụng ngay (Không reset)"}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
