import React, { useCallback, useEffect, useRef, useState } from "react";
import type { ConnectivityReportDto, LiveSeatDto, MonitorInfoDto, RunSnapshot, ShowtimeDto, TelemetryEvent } from "./types";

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
  if (["PEER_SUSPECTED", "LEASE_EXPIRED", "NODE_JOINING", "WAIT_TIMEOUT"].includes(kind))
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

function formatEventSummary(e: TelemetryEvent): { actor: string; detail: string } {
  const res = e.resource ? `[#${e.resource.showtime_id}:ghế ${e.resource.seat_id}] ` : "";
  const d = e.data || {};
  switch (e.kind) {
    case "REQUEST_CREATED":
      return { actor: `N${e.node_id}→ALL`, detail: `${res}Tạo yêu cầu đặt vé (ts=${d.request_ts ?? e.clock}, cần ${d.expected_replies ?? 3} REPLY)` };
    case "REQUEST_SENT":
      return { actor: `N${e.node_id}→N${e.peer_id ?? "?"}`, detail: `${res}Gửi REQUEST(ts=${d.request_ts ?? e.clock})` };
    case "REQUEST_RECEIVED":
      return { actor: `N${e.peer_id ?? "?"}→N${e.node_id}`, detail: `${res}Nhận REQUEST(ts=${d.request_ts ?? e.clock})` };
    case "REPLY_DEFERRED":
      return { actor: `N${e.node_id}⏸N${e.peer_id ?? "?"}`, detail: `${res}Hoãn (DEFER) REPLY cho N${e.peer_id ?? "?"}` };
    case "REPLY_SENT":
      return { actor: `N${e.node_id}→N${e.peer_id ?? "?"}`, detail: `${res}Trả REPLY cho N${e.peer_id ?? "?"}` };
    case "REPLY_RECEIVED":
      return { actor: `N${e.peer_id ?? "?"}→N${e.node_id}`, detail: `${res}Nhận REPLY từ N${e.peer_id ?? "?"}` };
    case "ENTER_CS":
      return { actor: `N${e.node_id}→PG`, detail: `${res}Vào CS (HELD) • Fence #${d.fencing_token ?? 0} → gọi Storage :8090` };
    case "EXIT_CS":
      return { actor: `N${e.node_id}`, detail: `${res}Thoát CS (RELEASED) • xả ${d.deferred_count ?? 0} deferred REPLY` };
    case "BOOKING_SUCCESS":
      return { actor: `N${e.node_id}→PG`, detail: `${res}COMMIT vé thành công vào PG 127.0.0.1 ✓` };
    case "BOOKING_REJECTED":
      return { actor: `N${e.node_id}→PG`, detail: `${res}Ghế đã có chủ (SEAT_TAKEN)` };
    case "FAULT_INJECTED":
      return { actor: `N${e.node_id}`, detail: `Bật sự cố cục bộ: ${d.fault ?? "?"}` };
    case "PEER_SUSPECTED":
      return { actor: `N${e.node_id}`, detail: `Heartbeat N${e.peer_id ?? "?"} quá hạn (${d.elapsed_ms ?? 3000}ms) → SUSPECTED` };
    case "EPOCH_CHANGED":
      return { actor: `CLUSTER`, detail: `Đổi Epoch ${e.epoch} • Thành viên: [${Array.isArray(d.active_members) ? d.active_members.join(",") : ""}]` };
    case "DEMO_SESSION_RESET":
      return { actor: `L5→ALL`, detail: `Reset phiên ${e.run_id} (mode=${d.fault_mode ?? "?"}, cs=${d.cs_mode ?? "AUTO"})` };
    case "NODE_STARTED":
      return {
        actor: `N${e.node_id}`,
        detail: `Khởi động${d.node_label ? ` '${d.node_label}'` : ""} tại ${d.bind_addr ?? ""} (mode=${d.fault_mode ?? "?"})`
      };
    case "HEARTBEAT":
      return { actor: `N${e.node_id}💓ALL`, detail: `Heartbeat FD (1s) • active=[${Array.isArray(d.active_members) ? d.active_members.join(",") : ""}]` };
    default:
      return { actor: `N${e.node_id}`, detail: `${res}${Object.keys(d).length ? JSON.stringify(d) : e.kind}` };
  }
}

export default function App() {
  const [light, setLight] = useState(false);
  const [snapshot, setSnapshot] = useState<RunSnapshot | null>(null);
  const [conn, setConn] = useState<ConnectivityReportDto | null>(null);
  const [monitorInfo, setMonitorInfo] = useState<MonitorInfoDto | null>(null);
  const [copiedIp, setCopiedIp] = useState(false);
  const [showtimes, setShowtimes] = useState<ShowtimeDto[]>([]);
  const [showtimeId, setShowtimeId] = useState(101);
  const [seats, setSeats] = useState<LiveSeatDto[]>([]);
  const [faultMode, setFaultMode] = useState<"RA_OFF" | "STRICT_RA" | "FD_LEASE">("STRICT_RA");
  const [runCounter, setRunCounter] = useState(1);
  const [logNodeFilter, setLogNodeFilter] = useState("ALL");
  const [logCatFilter, setLogCatFilter] = useState("ALL");
  const [showHeartbeats, setShowHeartbeats] = useState(false);
  const [sandboxMsg, setSandboxMsg] = useState("Chưa chạy");
  const [csModalOpen, setCsModalOpen] = useState(false);
  const [csMode, setCsMode] = useState<"AUTO" | "MANUAL_HOLD">("AUTO");
  const [csHoldSec, setCsHoldSec] = useState("0");
  const [leaseSec, setLeaseSec] = useState("5");
  const [wsConnected, setWsConnected] = useState(false);
  const [liveEvents, setLiveEvents] = useState<RunSnapshot["recent_events"]>([]);
  const [liveHeartbeats, setLiveHeartbeats] = useState<RunSnapshot["recent_events"]>([]);

  // Realtime requestAnimationFrame packet flight layer!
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

  useEffect(() => {
    document.body.classList.toggle("theme-light", light);
  }, [light]);

  const fetchSnapshot = useCallback(async () => {
    const r = await fetch("/api/snapshot").catch(() => null);
    if (r?.ok) setSnapshot(await r.json());
  }, []);

  const fetchSeats = useCallback(async (stId: number) => {
    const r = await fetch(`/api/showtimes/${stId}/live-seats`).catch(() => null);
    if (r?.ok) {
      const data = await r.json();
      setSeats(data.seats || []);
    }
  }, []);

  const fetchConnectivity = useCallback(async () => {
    const r = await fetch("/api/cluster/connectivity").catch(() => null);
    if (r?.ok) {
      const d: ConnectivityReportDto = await r.json();
      setConn(d);
      const liveMode = d.nodes.find((n) => n.monitor_reachable && n.fault_mode)?.fault_mode;
      if (liveMode === "RA_OFF" || liveMode === "STRICT_RA" || liveMode === "FD_LEASE") {
        setFaultMode(liveMode);
        if (liveMode !== "FD_LEASE") {
          setShowHeartbeats(false);
          setLiveHeartbeats([]);
        }
      }
    }
  }, []);

  const fetchClusterInfo = useCallback(async () => {
    const r = await fetch("/api/cluster/info").catch(() => null);
    if (r?.ok) setMonitorInfo(await r.json());
  }, []);

  useEffect(() => {
    fetch("/api/showtimes")
      .then((r) => (r.ok ? r.json() : []))
      .then((d) => setShowtimes(d))
      .catch(() => {});
    fetchSnapshot();
    fetchConnectivity();
    fetchClusterInfo();
    const t1 = setInterval(fetchSnapshot, 1200);
    const t2 = setInterval(fetchConnectivity, 3000);
    return () => {
      clearInterval(t1);
      clearInterval(t2);
    };
  }, [fetchSnapshot, fetchConnectivity, fetchClusterInfo]);

  useEffect(() => {
    fetchSeats(showtimeId);
    const t = setInterval(() => fetchSeats(showtimeId), 1500);
    return () => clearInterval(t);
  }, [showtimeId, fetchSeats]);

  // Live WebSocket subscription driving BOTH instant state refresh AND realtime SVG packet flight!
  useEffect(() => {
    let closed = false;
    let ws: WebSocket | null = null;
    const connect = () => {
      if (closed) return;
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      ws = new WebSocket(`${proto}//${window.location.host}/ws/events`);
      ws.onopen = () => setWsConnected(true);
      ws.onclose = () => {
        setWsConnected(false);
        if (!closed) setTimeout(connect, 1500);
      };
      ws.onmessage = (evt) => {
        try {
          const msg = JSON.parse(evt.data);
          if (msg.type === "snapshot" && msg.snapshot) {
            setSnapshot(msg.snapshot);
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
              fetchSnapshot();
              fetchSeats(showtimeId);
            }
            return;
          }
          if (msg.type === "cluster_updated") {
            fetchConnectivity();
            fetchClusterInfo();
            return;
          }
          if (msg.type === "demo_reset") {
            setLiveEvents([]);
            setLiveHeartbeats([]);
          }
          fetchSnapshot();
          fetchSeats(showtimeId);
        } catch {
          /* ignore */
        }
      };
    };
    connect();
    return () => {
      closed = true;
      ws?.close();
    };
  }, [fetchSnapshot, fetchSeats, fetchConnectivity, fetchClusterInfo, flashPacket, showtimeId]);

  async function resetCluster(nextMode?: "RA_OFF" | "STRICT_RA" | "FD_LEASE") {
    const modeToUse = nextMode ?? faultMode;
    const nextNum = runCounter + 1;
    setRunCounter(nextNum);
    const newRunId = `demo-${String(nextNum).padStart(3, "0")}`;
    setLiveEvents([]);
    setLiveHeartbeats([]);
    setShowHeartbeats(modeToUse === "FD_LEASE");
    setSandboxMsg("Chưa chạy");
    await fetch("/api/demo/reset", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        new_run_id: newRunId,
        fault_mode: modeToUse,
        suspect_timeout_ms: 3000,
        lease_ttl_ms: Math.round((parseFloat(leaseSec) || 5) * 1000),
        artificial_delay_ms: 0,
        cs_mode: csMode,
        cs_hold_ms: Math.round((parseFloat(csHoldSec) || 0) * 1000),
        clear_showtime_id: null
      })
    });
    setFaultMode(modeToUse);
    fetchSnapshot();
    fetchSeats(showtimeId);
    fetchConnectivity();
  }

  async function applyCsConfig(releaseHeld = false) {
    await fetch("/api/demo/cs-config", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        target_node_id: null,
        cs_mode: csMode,
        cs_hold_ms: Math.max(0, Math.round((parseFloat(csHoldSec) || 0) * 1000)),
        lease_ttl_ms: Math.max(2000, Math.round((parseFloat(leaseSec) || 5) * 1000)),
        release_held: releaseHeld
      })
    });
    setCsModalOpen(false);
    fetchSnapshot();
  }

  async function toggleIngest() {
    const next = !(snapshot?.ingest_enabled ?? true);
    await fetch("/internal/monitor/ingest-toggle", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: next })
    });
    fetchSnapshot();
  }

  async function runUnifiedFourContention() {
    setSandboxMsg("Đang chạy 4 máy cùng lúc...");
    if (faultMode === "RA_OFF") {
      [1, 2, 3, 4].forEach((id) => flashPacket(id, "STORAGE", "DB"));
    }
    const freeSeat = seats.find((s) => s.db_status === "AVAILABLE")?.seat_id ?? 5;
    const r = await fetch("/api/demo/sandbox-run", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ mode: faultMode, showtime_id: showtimeId, seat_id: freeSeat })
    });
    if (r.ok) {
      const d = await r.json();
      setSandboxMsg(
        faultMode === "RA_OFF"
          ? `⚡ RA_OFF (TC17): ${d.success_count}/4 TRÙNG GHẾ (Double Booking!)`
          : `🛡️ ${faultMode} (TC18): ${d.success_count}/4 AN TOÀN — 0 trùng ✓`
      );
      fetchSnapshot();
      fetchSeats(showtimeId);
    }
  }

  const rows = ["A", "B", "C", "D", "E"];
  const activeShowtime = showtimes.find((s) => s.id === showtimeId);
  // Merge snapshot events + live WebSocket events (dedup by ingest_seq) so logs NEVER vanish even if Heartbeats fill the ring!
  const mergedEvents = (() => {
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
  })();
  const events = mergedEvents.filter((ie) => {
    const e = ie.event;
    if ((faultMode !== "FD_LEASE" || !showHeartbeats) && e.kind === "HEARTBEAT") return false;
    if (logNodeFilter !== "ALL" && `N${e.node_id}` !== logNodeFilter) return false;
    if (logCatFilter === "RA" && !["REQUEST_CREATED", "REQUEST_SENT", "REQUEST_RECEIVED", "REPLY_DEFERRED", "REPLY_SENT", "REPLY_RECEIVED", "ENTER_CS", "EXIT_CS"].includes(e.kind))
      return false;
    if (logCatFilter === "DB" && !["BOOKING_SUCCESS", "BOOKING_REJECTED", "BOOKING_ERROR", "FENCING_REJECTED"].includes(e.kind))
      return false;
    if (logCatFilter === "FD" && !["HEARTBEAT", "PEER_SUSPECTED", "EPOCH_CHANGED", "LEASE_EXPIRED", "NODE_JOINING", "NODE_REJOINED", "FAULT_INJECTED", "DEMO_SESSION_RESET", "REJOIN_REQUIRED"].includes(e.kind))
      return false;
    return true;
  });

  const onlineNodes = (conn?.nodes ?? []).filter((n) => n.monitor_reachable && n.active_fault !== "DEAD").length;
  const heldNodes = (snapshot?.nodes ?? []).filter((n) => n.state === "HELD");
  const wantedNodes = (snapshot?.nodes ?? []).filter((n) => n.state === "WANTED");
  const now = performance.now();

  return (
    <div className="shell">
      <div className="topbar">
        <div className="brand">
          <span className="brand-logo">🎬</span>
          <span>DISTRIBUTED CINEMA • MONITOR</span>
          <span className="pill pill-epoch mono">Run: {snapshot?.run_id ?? "..."}</span>
          <span className={`pill mono ${wsConnected ? "pill-held" : "pill-sold"}`}>{wsConnected ? "WS LIVE" : "RECONNECT"}</span>
          {monitorInfo?.lan_urls?.[0] && (
            <button
              className="btn mono"
              style={{ padding: "2px 7px", fontSize: 10 }}
              onClick={() => {
                const addr = monitorInfo.lan_urls[0].replace(/^https?:\/\//, "");
                navigator.clipboard?.writeText(addr).catch(() => {});
                setCopiedIp(true);
                setTimeout(() => setCopiedIp(false), 1500);
              }}
              title="Nhập địa chỉ IP này trên Laptop 1–4 để kết nối vào cụm LAN (bấm để copy)"
            >
              {copiedIp ? "✓ Đã copy IP" : `📡 IP: ${monitorInfo.lan_urls[0].replace(/^https?:\/\//, "")}`}
            </button>
          )}
        </div>
        <div className="row">
          <div className="row" style={{ background: "rgba(15,23,42,0.5)", padding: 2, borderRadius: 8, border: "1px solid var(--border)" }}>
            <button
              className={`btn ${faultMode === "RA_OFF" ? "danger active" : ""}`}
              style={{ padding: "3px 7px", fontSize: 10.5 }}
              onClick={() => resetCluster("RA_OFF")}
              title="Tắt hoàn toàn Ricart–Agrawala (TC17 — không Heartbeat, không khóa CS → gây Double Booking)"
            >
              ⚡ Tắt RA
            </button>
            <button
              className={`btn ${faultMode === "STRICT_RA" ? "mode-strict active" : ""}`}
              style={{ padding: "3px 7px", fontSize: 10.5 }}
              onClick={() => resetCluster("STRICT_RA")}
              title="Ricart–Agrawala 1981 nguyên bản (không chạy Heartbeat)"
            >
              📘 RA Thường
            </button>
            <button
              className={`btn ${faultMode === "FD_LEASE" ? "mode-fd active" : ""}`}
              style={{ padding: "3px 7px", fontSize: 10.5 }}
              onClick={() => resetCluster("FD_LEASE")}
              title="RA + Heartbeat Failure Detector + Majority Epoch + CS Lease + Fencing Token"
            >
              🛡️ RA + FD/Lease
            </button>
          </div>
          <button className="btn" onClick={() => setCsModalOpen(true)}>
            ⚙️ CS: {csMode === "MANUAL_HOLD" ? "Giữ tay" : `${csHoldSec}s`} | Lease: {leaseSec}s
          </button>
          <button className="btn" onClick={() => setLight((v) => !v)}>
            {light ? "🌙 Tối" : "☀️ Sáng"}
          </button>
          <a className="btn" href={`/api/export/csv?run_id=${encodeURIComponent(snapshot?.run_id ?? "")}`} target="_blank" rel="noreferrer">
            ⬇ CSV
          </a>
          <button className="btn primary" onClick={() => resetCluster()}>
            🔄 Reset cụm
          </button>
        </div>
      </div>

      <div className="main">
        <div className="summary">
          <div className="stat">
            <div><div className="stat-lbl">Nodes Alive</div><div className="mono" style={{ fontSize: 10, color: "var(--muted)" }}>{snapshot?.run_id ?? "—"}</div></div>
            <div className="stat-val mono" style={{ color: onlineNodes >= 3 ? "var(--held)" : "var(--sold)" }}>{onlineNodes}/4</div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">REQUEST (Logic)</div><div style={{ fontSize: 10, color: "var(--muted)" }}>Unique msg_id</div></div>
            <div className="stat-val mono" style={{ color: "var(--req)" }}>{snapshot?.unique_requests ?? 0}</div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">REPLY (Logic)</div><div style={{ fontSize: 10, color: "var(--muted)" }}>Unique msg_id</div></div>
            <div className="stat-val mono" style={{ color: "var(--rep)" }}>{snapshot?.unique_replies ?? 0}</div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">PostgreSQL 127.0.0.1</div><div style={{ fontSize: 10, color: "var(--muted)" }}>5432 đóng LAN</div></div>
            <div className="stat-val mono" style={{ color: conn?.db_ready ? "var(--held)" : "var(--sold)", fontSize: 14 }}>{conn?.db_ready ? "READY ✓" : "DOWN"}</div>
          </div>
          <div className="stat">
            <div><div className="stat-lbl">SOLD / REJ</div><div style={{ fontSize: 10, color: "var(--muted)" }}>Storage Gateway</div></div>
            <div className="stat-val mono"><span style={{ color: "var(--held)" }}>{snapshot?.booking_success ?? 0}</span>/<span style={{ color: "var(--sold)" }}>{snapshot?.booking_rejected ?? 0}</span></div>
          </div>
          <div className="stat" title={snapshot?.mutex_detail ?? ""}>
            <div><div className="stat-lbl">DAG Mutex</div><div style={{ fontSize: 10, color: "var(--muted)" }}>{faultMode}</div></div>
            <div className="stat-val" style={{ fontSize: 13.5, color: snapshot?.mutex_status === "PASS" ? "var(--held)" : snapshot?.mutex_status === "FAIL" ? "var(--sold)" : "var(--wanted)" }}>
              {snapshot?.mutex_status ?? "OBSERVING"}
            </div>
          </div>
        </div>

        <div className="bento">
          {/* COL 1: Live Seat Map + Event Log */}
          <div className="col">
            <div className="card" style={{ flexShrink: 0 }}>
              <div className="card-hd">
                <div className="card-title">🎟️ Live Seat Map (PG + RA Overlay)</div>
                <select className="select" value={showtimeId} onChange={(e) => setShowtimeId(Number(e.target.value))}>
                  {showtimes.map((s) => (
                    <option key={s.id} value={s.id}>Suất #{s.id} • {s.movie_title}</option>
                  ))}
                </select>
              </div>
              <div className="screen-bar">
                MÀN HÌNH — {(activeShowtime?.movie_title ?? "CINEMA").toUpperCase()} • {activeShowtime?.room_name ?? ""}
              </div>
              <div className="seat-grid">
                {rows.map((r) => (
                  <React.Fragment key={r}>
                    <div className="mono" style={{ textAlign: "center", fontWeight: 800, color: "var(--muted)", fontSize: 10 }}>{r}</div>
                    {seats
                      .filter((s) => s.label.startsWith(r))
                      .map((s) => {
                        const cls =
                          s.db_status === "DOUBLE_BOOKED" || s.db_status === "SOLD"
                            ? "sold"
                            : s.ra_overlay.held_by
                            ? "held"
                            : s.ra_overlay.wanted_by.length > 0
                            ? "wanted"
                            : "avail";
                        const sub =
                          s.db_status === "DOUBLE_BOOKED"
                            ? "⚠ TRÙNG!"
                            : s.db_status === "SOLD"
                            ? `N${s.ticket?.booked_by_node ?? "?"}✓`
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
              <div className="cs-banner mono">
                <span>
                  {heldNodes.length > 0
                    ? `🔓 HELD: ${heldNodes.map((n) => `N${n.node_id}`).join(", ")}${wantedNodes.length ? ` → WAIT: ${wantedNodes.map((n) => `N${n.node_id}(${n.request_ts ?? n.clock},${n.node_id})`).join(", ")}` : ""}`
                    : wantedNodes.length > 0
                    ? `⏳ WANTED: ${wantedNodes.map((n) => `N${n.node_id}(${n.request_ts ?? n.clock},${n.node_id})`).join(", ")}`
                    : "Sẵn sàng quan sát tranh chấp P2P realtime từ 4 Booking Node!"}
                </span>
                {heldNodes.length > 0 && (
                  <button className="btn success" style={{ padding: "1.5px 7px", fontSize: 10 }} onClick={() => applyCsConfig(true)}>
                    ✅ Commit &amp; Thoát CS
                  </button>
                )}
              </div>
            </div>

            <div className="card" style={{ flex: 1 }}>
              <div className="card-hd">
                <div className="card-title">📜 Live Event Log ({events.length})</div>
                <div className="row">
                  {["ALL", "RA", "FD", "DB"].map((c) => (
                    <button key={c} className={`btn ${logCatFilter === c ? "active" : ""}`} style={{ padding: "1.5px 6px", fontSize: 9.5 }} onClick={() => setLogCatFilter(c)}>{c}</button>
                  ))}
                  <button
                    className={`btn ${faultMode === "FD_LEASE" && showHeartbeats ? "active" : ""}`}
                    style={{ padding: "1.5px 5px", fontSize: 9, opacity: faultMode === "FD_LEASE" ? 1 : 0.55 }}
                    disabled={faultMode !== "FD_LEASE"}
                    onClick={() => setShowHeartbeats((v) => !v)}
                    title={
                      faultMode === "FD_LEASE"
                        ? "Heartbeat FD đang chạy (1s/lần) — bấm để hiện/ẩn trong Log"
                        : "Heartbeat tắt (chỉ khởi động khi bật chế độ 🛡️ RA + FD/Lease)"
                    }
                  >
                    {faultMode !== "FD_LEASE" ? "HB: OFF" : showHeartbeats ? "💓 HB: ON" : "💓 HB"}
                  </button>
                  <select className="select" style={{ padding: "1px 4px", fontSize: 9.5 }} value={logNodeFilter} onChange={(e) => setLogNodeFilter(e.target.value)}>
                    <option value="ALL">4 Máy</option>
                    {[1, 2, 3, 4].map((i) => <option key={i} value={`N${i}`}>N{i}</option>)}
                  </select>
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
                <div className="card-title">🕸️ Kiến trúc 2 Tầng Realtime (:8080 &amp; :8090)</div>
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

                  {/* Realtime flying packets triggered by live WebSocket events */}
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
                    const st = !registered ? "WAIT_JOIN" : !alive ? "DEAD" : obs?.state ?? "RELEASED";
                    const stroke = !registered ? "#94a3b8" : !alive ? "#dc2626" : st === "HELD" ? "#16a34a" : st === "WANTED" ? "#d97706" : "#64748b";
                    const fill = !registered
                      ? light ? "#f8fafc" : "#0f172a"
                      : !alive
                      ? light ? "#fee2e2" : "#450a0a"
                      : st === "HELD"
                      ? light ? "#dcfce7" : "#14532d"
                      : st === "WANTED"
                      ? light ? "#fef3c7" : "#451a03"
                      : light ? "#ffffff" : "#1e293b";
                    const pos = NODE_POS[i];
                    const lbl = c?.node_label || monitorInfo?.node_labels?.[String(i)] || "";
                    const ipOnly = shortHost(c?.url);
                    const idCaption = lbl ? (lbl.length > 10 ? lbl.slice(0, 10) + "…" : lbl) : ipOnly;
                    return (
                      <g key={i} style={{ cursor: registered ? "pointer" : "default" }} onClick={() => { const u = resolveNodeUrl(c?.url); if (u) window.open(u, "_blank"); }}>
                        {alive && st === "WANTED" && (
                          <circle cx={pos.x} cy={pos.y} r={NODE_RADIUS + 5} fill="none" stroke="#f59e0b" strokeWidth="1.8" strokeDasharray="6 4" className="halo-wanted" />
                        )}
                        {alive && st === "HELD" && (
                          <circle cx={pos.x} cy={pos.y} r={NODE_RADIUS + 2} fill="none" stroke="#22c55e" className="halo-held-ripple" />
                        )}
                        <circle cx={pos.x} cy={pos.y} r={NODE_RADIUS} fill={fill} stroke={stroke} strokeWidth="2.4" strokeDasharray={!registered ? "4 3" : undefined} />
                        <text x={pos.x} y={pos.y - 1} fill={light ? "#0f172a" : "#f8fafc"} fontSize="11.5" fontWeight="800" textAnchor="middle">N{i}</text>
                        <text x={pos.x} y={pos.y + 10} fill={light ? "#334155" : "#cbd5e1"} fontSize="7.3" fontWeight="700" textAnchor="middle">
                          {!registered ? "CHỜ" : !alive ? "OFF" : st === "HELD" ? "HELD" : st === "WANTED" ? "WAIT" : `C:${obs?.clock ?? 0}`}
                        </text>
                        {alive && (st === "WANTED" || st === "HELD") && obs?.request_ts != null ? (
                          <>
                            <rect x={pos.x - 19} y={pos.y + NODE_RADIUS + 3} width="38" height="12" rx="6" fill={st === "HELD" ? "#16a34a" : "#d97706"} />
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
                  <text x="394" y="175" fill={light ? "#14532d" : "#ecfdf5"} fontSize="10" fontWeight="800" textAnchor="middle">🐘 PostgreSQL</text>
                  <text x="394" y="188" fill={light ? "#166534" : "#a7f3d0"} fontSize="8" textAnchor="middle">127.0.0.1 • pool=15</text>
                  <text x="394" y="200" fill={light ? "#92400e" : "#fcd34d"} fontSize="7.6" fontWeight="700" textAnchor="middle">🔒 5432 đóng ra LAN</text>
                </svg>
              </div>
            </div>

            <div className="card" style={{ flex: 0.95 }}>
              <div className="card-hd">
                <div className="card-title">📊 Trạng thái 4 Peer Node (Bấm hàng để mở máy)</div>
                <span className="mono" style={{ fontSize: 10, color: "var(--muted)" }}>Epoch / Clock / Fault</span>
              </div>
              <table>
                <thead><tr><th>Định danh / IP</th><th>Ep</th><th>Clk</th><th>TS</th><th>State</th><th>Fault</th></tr></thead>
                <tbody>
                  {[1, 2, 3, 4].map((i) => {
                    const n = snapshot?.nodes.find((x) => x.node_id === i);
                    const c = conn?.nodes.find((x) => x.node_id === i);
                    const registered = Boolean(c?.url);
                    const lbl = c?.node_label || monitorInfo?.node_labels?.[String(i)] || "";
                    const ipText = shortHost(c?.url);
                    const fault = c?.active_fault ?? "NONE";
                    const st = !registered ? "CHỜ" : fault === "DEAD" || !c?.monitor_reachable ? "OFF" : n?.state ?? "RELEASED";
                    return (
                      <tr key={i} className="mono" style={{ cursor: registered ? "pointer" : "default" }} onClick={() => { const u = resolveNodeUrl(c?.url); if (u) window.open(u, "_blank"); }}>
                        <td>
                          <b>N{i}</b>{" "}
                          <span style={{ fontSize: 9.5, color: "var(--muted)" }}>
                            {registered ? `${lbl ? `${lbl} · ` : ""}${ipText}` : "chưa kết nối"}
                          </span>
                        </td>
                        <td>{registered ? (c?.epoch ?? n?.epoch ?? 1) : "—"}</td>
                        <td><b>{registered ? (n?.clock ?? 0) : "—"}</b></td>
                        <td>{n?.request_ts ?? "—"}</td>
                        <td><span className={`pill ${st === "HELD" ? "pill-held" : st === "WANTED" ? "pill-wanted" : st === "OFF" ? "pill-sold" : ""}`}>{st}</span></td>
                        <td style={{ color: fault === "NONE" ? "var(--muted)" : "var(--sold)", fontWeight: fault === "NONE" ? 400 : 700 }}>{registered ? fault : "—"}</td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>

          {/* COL 3: Connectivity Matrix + Sandbox */}
          <div className="col">
            <div className="card" style={{ flex: 1 }}>
              <div className="card-hd">
                <div className="card-title">📡 Kết nối Cụm 5 Laptop</div>
                <div className="row">
                  <button className="btn" style={{ padding: "2px 6px", fontSize: 9.5 }} onClick={toggleIngest}>
                    Log: {snapshot?.ingest_enabled ? "ON" : "OFF"}
                  </button>
                  <button className="btn primary" style={{ padding: "2px 7px", fontSize: 9.5 }} onClick={fetchConnectivity}>
                    Check
                  </button>
                </div>
              </div>
              <table>
                <thead><tr><th>Node (Định danh)</th><th>Health</th><th>RTT</th><th>Storage</th></tr></thead>
                <tbody className="mono">
                  {(conn?.nodes ?? []).map((n) => {
                    const lbl = n.node_label || monitorInfo?.node_labels?.[String(n.node_id)] || "";
                    const ipText = shortHost(n.url);
                    const fwHint =
                      n.url && !n.monitor_reachable
                        ? `Máy ${ipText} đã đăng ký nhưng Monitor không ping được cổng 8080 — kiểm tra Windows Firewall cổng 8080 trên máy đó!`
                        : n.url || "Chưa có laptop đăng ký slot này";
                    return (
                      <tr key={n.node_id} title={fwHint}>
                        <td>
                          <b>N{n.node_id}</b>{" "}
                          <span style={{ fontSize: 9, color: "var(--muted)" }}>
                            {n.url ? (lbl ? `${lbl} (${ipText})` : ipText) : "—"}
                          </span>
                        </td>
                        <td>
                          <span className={`pill ${n.monitor_reachable && n.active_fault !== "DEAD" ? "pill-held" : !n.url ? "" : "pill-sold"}`}>
                            {n.monitor_reachable ? (n.active_fault === "NONE" ? "ALIVE" : n.active_fault) : !n.url ? "CHỜ" : "FW/OFF"}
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
                        return <td key={j}><span className={ok ? "cell-ok" : "cell-fail"}>{ok ? "✓" : "✗"}</span></td>;
                      })}
                    </tr>
                  ))}
                </tbody>
              </table>

              <div className="sandbox">
                <div style={{ display: "flex", justifyContent: "space-between", fontWeight: 800, marginBottom: 4 }}>
                  <span>🔥 Kiểm chứng 4 máy tranh 1 ghế ({faultMode})</span>
                  <span className="mono" style={{ fontSize: 9.5, color: faultMode === "RA_OFF" ? "var(--sold)" : "var(--held)" }}>
                    {faultMode === "FD_LEASE" ? "HB: ON" : "HB: OFF"}
                  </span>
                </div>
                <div style={{ fontSize: 9.6, color: "var(--muted)", marginBottom: 5 }}>{sandboxMsg}</div>
                <button
                  className={`btn ${faultMode === "RA_OFF" ? "danger" : "primary"}`}
                  style={{ width: "100%", justifyContent: "center" }}
                  onClick={runUnifiedFourContention}
                >
                  {faultMode === "RA_OFF"
                    ? "⚡ Bắn 4 máy cùng lúc (Tắt RA → Double Booking!)"
                    : `🛡️ Bắn 4 máy cùng lúc (${faultMode} → 1/4 An toàn ✓)`}
                </button>
              </div>
            </div>
          </div>
        </div>
      </div>

      {csModalOpen && (
        <div className="modal-bg" onClick={() => setCsModalOpen(false)}>
          <div className="modal" onClick={(e) => e.stopPropagation()}>
            <div style={{ fontWeight: 800, fontSize: 14 }}>⚙️ Tự cấu hình CS &amp; Lease TTL (Toàn cụm 4 Node)</div>
            <div className="row">
              <button className={`btn ${csMode === "AUTO" ? "primary" : ""}`} onClick={() => setCsMode("AUTO")}>⚡ Tự động (AUTO)</button>
              <button className={`btn ${csMode === "MANUAL_HOLD" ? "success" : ""}`} onClick={() => setCsMode("MANUAL_HOLD")}>✋ Giữ tay (MANUAL_HOLD)</button>
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700 }}>CS Hold (giây — 0s = chạy tốc độ thật)</div>
              <input className="input mono" type="number" min="0" max="60" step="0.1" value={csHoldSec} onChange={(e) => setCsHoldSec(e.target.value)} />
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700 }}>CS Lease TTL — T_lease (giây, FD_LEASE)</div>
              <input className="input mono" type="number" min="2" max="60" step="0.5" value={leaseSec} onChange={(e) => setLeaseSec(e.target.value)} />
            </div>
            <div className="row" style={{ justifyContent: "flex-end" }}>
              <button className="btn" onClick={() => setCsModalOpen(false)}>Đóng</button>
              <button className="btn primary" onClick={() => applyCsConfig(false)}>💾 Áp dụng ngay (Không reset)</button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
