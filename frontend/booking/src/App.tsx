import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { BookingJobRecord, MonitorProbeInfo, NodeStatusDto, SeatDto, ShowtimeDto } from "./types";

const JOB_STORAGE_KEY = "dc_active_request_id";

function safeUuid(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  if (typeof crypto !== "undefined" && typeof crypto.getRandomValues === "function") {
    const b = new Uint8Array(16);
    crypto.getRandomValues(b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    const h = Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
    return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
  }
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === "x" ? r : (r & 0x3) | 0x8).toString(16);
  });
}

function fmtVnd(v: number) {
  return v.toLocaleString("vi-VN") + "đ";
}

function PosterSvg({ showtimeId }: { showtimeId: number }) {
  if (showtimeId === 101) {
    return (
      <svg width="34" height="42" viewBox="0 0 40 50" style={{ borderRadius: 5, flexShrink: 0 }}>
        <rect width="40" height="50" fill="#0c4a6e" />
        <circle cx="20" cy="21" r="9" fill="none" stroke="#bae6fd" strokeWidth="1.6" />
        <ellipse cx="20" cy="21" rx="15" ry="4" fill="none" stroke="#38bdf8" strokeWidth="1.3" transform="rotate(-18 20 21)" />
        <text x="20" y="44" fill="#e0f2fe" fontSize="7" fontWeight="800" textAnchor="middle">101</text>
      </svg>
    );
  }
  if (showtimeId === 102) {
    return (
      <svg width="34" height="42" viewBox="0 0 40 50" style={{ borderRadius: 5, flexShrink: 0 }}>
        <rect width="40" height="50" fill="#4c1d95" />
        <polygon points="20,8 28,26 20,33 12,26" fill="none" stroke="#ddd6fe" strokeWidth="1.6" />
        <text x="20" y="44" fill="#ede9fe" fontSize="7" fontWeight="800" textAnchor="middle">102</text>
      </svg>
    );
  }
  return (
    <svg width="34" height="42" viewBox="0 0 40 50" style={{ borderRadius: 5, flexShrink: 0 }}>
      <rect width="40" height="50" fill="#78350f" />
      <circle cx="20" cy="18" r="8" fill="#fde68a" />
      <text x="20" y="44" fill="#fef3c7" fontSize="7" fontWeight="800" textAnchor="middle">103</text>
    </svg>
  );
}

export default function App() {
  const [light, setLight] = useState(false);
  const [status, setStatus] = useState<NodeStatusDto | null>(null);
  const [apiError, setApiError] = useState<string | null>(null);
  const [showtimes, setShowtimes] = useState<ShowtimeDto[]>([]);
  const [selectedShowtimeId, setSelectedShowtimeId] = useState<number>(101);
  const [seats, setSeats] = useState<SeatDto[]>([]);
  const [selectedSeatId, setSelectedSeatId] = useState<number | null>(null);
  const [customerName, setCustomerName] = useState("Guest N1");
  const [activeJobId, setActiveJobId] = useState<string | null>(() => localStorage.getItem(JOB_STORAGE_KEY));
  const [job, setJob] = useState<BookingJobRecord | null>(null);
  const [csModalOpen, setCsModalOpen] = useState(false);
  const [draftCsMode, setDraftCsMode] = useState<"AUTO" | "MANUAL_HOLD">("AUTO");
  const [draftHoldSec, setDraftHoldSec] = useState("0");
  const [draftLeaseSec, setDraftLeaseSec] = useState("5");
  const [connectModalOpen, setConnectModalOpen] = useState(false);
  const autoPromptedRef = useRef(false);
  const [draftNodeId, setDraftNodeId] = useState<number>(1);
  const [draftNodeLabel, setDraftNodeLabel] = useState<string>(
    () => localStorage.getItem("dc_node_label") || ""
  );
  const [draftMonitorIp, setDraftMonitorIp] = useState<string>(
    () => localStorage.getItem("dc_monitor_url") || "192.168.1.105:8090"
  );
  const [probeInfo, setProbeInfo] = useState<MonitorProbeInfo | null>(null);
  const [probeBusy, setProbeBusy] = useState(false);
  const [connectBusy, setConnectBusy] = useState(false);
  const [connectError, setConnectError] = useState<string | null>(null);

  const [, setLastRunId] = useState<string | null>(null);

  const probeMonitorSlots = useCallback(async (ipRaw: string, autoPickFree = false, ownUrl?: string | null) => {
    const trimmed = ipRaw.trim();
    if (!trimmed) return;
    setProbeBusy(true);
    try {
      const r = await fetch(`/api/cluster/probe?monitor_url=${encodeURIComponent(trimmed)}`);
      if (r.ok) {
        const info: MonitorProbeInfo = await r.json();
        setProbeInfo(info);
        if (autoPickFree) {
          const taken = info.registered_nodes || {};
          const freeId = [1, 2, 3, 4].find((id) => !taken[String(id)] || (ownUrl && taken[String(id)] === ownUrl));
          if (freeId) setDraftNodeId(freeId);
        }
      } else {
        setProbeInfo(null);
      }
    } catch {
      setProbeInfo(null);
    } finally {
      setProbeBusy(false);
    }
  }, []);

  useEffect(() => {
    document.body.classList.toggle("theme-light", light);
  }, [light]);

  const fetchStatus = useCallback(async () => {
    try {
      const r = await fetch("/api/node/status");
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const d: NodeStatusDto = await r.json();
      setStatus(d);
      setApiError(null);
      if (!d.cluster_connected && !autoPromptedRef.current) {
        autoPromptedRef.current = true;
        setDraftNodeId(d.node_id || 1);
        setDraftNodeLabel((prev) => prev || d.node_label || `Máy N${d.node_id || 1}`);
        setConnectModalOpen(true);
        const savedIp = localStorage.getItem("dc_monitor_url");
        if (savedIp) {
          probeMonitorSlots(savedIp, true, d.registered_url);
        }
      }
      setCustomerName((prev) => (/^Guest N[1-4]$/.test(prev) ? `Guest N${d.node_id}` : prev));
      setLastRunId((prev) => {
        if (prev && prev !== d.run_id) {
          localStorage.removeItem(JOB_STORAGE_KEY);
          setActiveJobId(null);
          setJob(null);
          setSelectedSeatId(null);
        }
        return d.run_id;
      });
    } catch (e) {
      setApiError(`Mất kết nối tới Booking Node API: ${String(e)}`);
    }
  }, []);

  const fetchShowtimes = useCallback(async () => {
    try {
      const r = await fetch("/api/showtimes");
      if (r.ok) {
        const list: ShowtimeDto[] = await r.json();
        setShowtimes(list);
      }
    } catch {
      /* handled by status error */
    }
  }, []);

  const fetchSeats = useCallback(async (stId: number) => {
    try {
      const r = await fetch(`/api/showtimes/${stId}/seats`);
      if (r.ok) {
        const list: SeatDto[] = await r.json();
        setSeats(list);
      }
    } catch {
      /* ignore transient */
    }
  }, []);

  useEffect(() => {
    fetchStatus();
    fetchShowtimes();
    const t = setInterval(fetchStatus, 800);
    return () => clearInterval(t);
  }, [fetchStatus, fetchShowtimes]);

  useEffect(() => {
    fetchSeats(selectedShowtimeId);
    const t = setInterval(() => fetchSeats(selectedShowtimeId), 2000);
    return () => clearInterval(t);
  }, [selectedShowtimeId, fetchSeats]);

  // Poll active booking job every 150ms until terminal state (SUCCESS / SEAT_TAKEN / FAILED)
  useEffect(() => {
    if (!activeJobId) return;
    let alive = true;
    let timer: ReturnType<typeof setInterval> | null = null;
    const poll = async () => {
      try {
        const r = await fetch(`/api/booking-requests/${activeJobId}`);
        if (r.status === 404) {
          localStorage.removeItem(JOB_STORAGE_KEY);
          if (alive) {
            setActiveJobId(null);
            setJob(null);
          }
          if (timer) clearInterval(timer);
          return;
        }
        if (r.ok) {
          const rec: BookingJobRecord = await r.json();
          if (alive) {
            setJob(rec);
            if (["SUCCESS", "SEAT_TAKEN", "FAILED", "PARTITION_BLOCKED"].includes(rec.status)) {
              fetchSeats(selectedShowtimeId);
              fetchStatus();
              localStorage.removeItem(JOB_STORAGE_KEY);
              if (timer) clearInterval(timer);
            }
          }
        }
      } catch {
        /* preserve job id on UI disconnect */
      }
    };
    poll();
    timer = setInterval(poll, 150);
    return () => {
      alive = false;
      if (timer) clearInterval(timer);
    };
  }, [activeJobId, fetchSeats, fetchStatus, selectedShowtimeId]);

  const activeShowtime = useMemo(
    () => showtimes.find((s) => s.id === selectedShowtimeId) ?? showtimes[0],
    [showtimes, selectedShowtimeId]
  );

  const selectedSeat = useMemo(
    () => seats.find((s) => s.seat_id === selectedSeatId) ?? null,
    [seats, selectedSeatId]
  );

  const isPending = Boolean(
    job && ["QUEUED", "WAITING", "BLOCKED", "PROCESSING"].includes(job.status)
  );
  const isHeldNow = Boolean(
    status?.resources.some((r) => r.state === "HELD") || job?.status === "PROCESSING"
  );

  async function submitBooking() {
    if (!selectedSeat || !status) return;
    const clientRequestId = safeUuid();
    // Immediately reset UI progress to 0 / expected so every booking visibly runs 0 -> N/N!
    setJob({
      request_id: clientRequestId,
      resource: { showtime_id: selectedShowtimeId, seat_id: selectedSeat.seat_id },
      customer_name: customerName.trim() || `Guest N${status.node_id}`,
      status: "WAITING",
      epoch: status.epoch,
      request_ts: null,
      replies_received: 0,
      replies_expected: status.replies_expected,
      received_peers: [],
      pending_peers: status.active_members.filter((id) => id !== status.node_id)
    });
    const res = await fetch("/api/bookings", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        showtime_id: selectedShowtimeId,
        seat_id: selectedSeat.seat_id,
        customer_name: customerName.trim() || `Guest N${status.node_id}`,
        client_request_id: clientRequestId
      })
    });
    if (res.ok) {
      const data = await res.json();
      localStorage.setItem(JOB_STORAGE_KEY, data.request_id);
      setActiveJobId(data.request_id);
    } else {
      setJob(null);
      const err = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
      alert(`Không thể tạo yêu cầu đặt vé: ${err.error || res.status}`);
    }
  }

  async function triggerFault(fault: string, triggerRejoin = false) {
    if (!status) return;
    const blockedPeers =
      fault === "PARTITION"
        ? status.node_id <= 3
          ? [4]
          : [1, 2, 3]
        : [];
    const res = await fetch("/api/node/fault", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        fault,
        delay_ms: fault === "LAG_TIMEOUT" ? 2500 : 0,
        drop_rate: fault === "LAG_TIMEOUT" ? 0.3 : 0,
        blocked_peers: blockedPeers,
        trigger_rejoin: triggerRejoin
      })
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
      alert(`Cảnh báo: ${err.error}`);
    }
    fetchStatus();
  }

  async function releaseCs() {
    await fetch("/api/node/cs/release", { method: "POST" });
    fetchStatus();
  }

  async function saveCsConfig() {
    const holdMs = Math.max(0, Math.round((parseFloat(draftHoldSec) || 0) * 1000));
    const leaseMs = Math.max(2000, Math.round((parseFloat(draftLeaseSec) || 5) * 1000));
    await fetch("/api/node/cs/config", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        target_node_id: status?.node_id ?? null,
        cs_mode: draftCsMode,
        cs_hold_ms: holdMs,
        lease_ttl_ms: leaseMs,
        release_held: false
      })
    });
    setCsModalOpen(false);
    fetchStatus();
  }

  async function submitClusterConnect(force = false) {
    if (!draftMonitorIp.trim()) {
      setConnectError("Vui lòng nhập IP của Laptop 5 (Monitor), ví dụ: 192.168.1.105:8090");
      return;
    }
    setConnectBusy(true);
    setConnectError(null);
    try {
      const labelToSend = draftNodeLabel.trim() || status?.node_label || `Máy N${draftNodeId}`;
      const res = await fetch("/api/cluster/connect", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          node_id: draftNodeId,
          monitor_url: draftMonitorIp.trim(),
          node_label: labelToSend,
          force
        })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        setConnectError(data.error || `Không kết nối được (HTTP ${res.status})`);
        probeMonitorSlots(draftMonitorIp.trim(), false, status?.registered_url);
        return;
      }
      localStorage.setItem("dc_monitor_url", draftMonitorIp.trim());
      localStorage.setItem("dc_node_label", labelToSend);
      setCustomerName(labelToSend);
      setConnectModalOpen(false);
      await fetchStatus();
      await fetchShowtimes();
      await fetchSeats(selectedShowtimeId);
    } catch (e) {
      setConnectError(`Lỗi mạng khi kết nối tới Monitor: ${String(e)}`);
    } finally {
      setConnectBusy(false);
    }
  }

  const rows = ["A", "B", "C", "D", "E"];
  const otherPeers = [1, 2, 3, 4].filter((p) => p !== (status?.node_id ?? 1));

  return (
    <div className="app-shell">
      <div className="header">
        <div className="row-flex">
          <span style={{ fontWeight: 800, fontSize: 14 }}>🎬 DISTRIBUTED CINEMA — BOOKING CLIENT</span>
          <span className="pill pill-held mono">
            Node {status ? String(status.node_id).padStart(2, "0") : "—"}
            {status?.node_label ? ` • ${status.node_label}` : ""}
            {status?.registered_url ? ` • ${status.registered_url.replace(/^https?:\/\//, "")}` : ` • ${status?.bind_addr ?? "..."}`}
          </span>
          <span className="pill pill-epoch mono">Epoch {status?.epoch ?? 1}</span>
          <span className={`pill mono ${status?.fault_mode === "RA_OFF" ? "pill-sold" : status?.fault_mode === "STRICT_RA" ? "pill-wanted" : "pill-held"}`}>
            {status?.fault_mode === "RA_OFF"
              ? "⚡ TẮT RA (HB OFF)"
              : status?.fault_mode === "STRICT_RA"
              ? "📘 RA THƯỜNG (HB OFF)"
              : "🛡️ FD_LEASE (HB ON)"}
          </span>
          <span className="pill mono">Run: {status?.run_id ?? "..."}</span>
        </div>
        <div className="row-flex">
          <button
            className={`btn ${status?.cluster_connected ? "" : "primary"}`}
            onClick={() => {
              if (status?.node_id) setDraftNodeId(status.node_id);
              if (status?.node_label) setDraftNodeLabel(status.node_label);
              const ipToUse =
                status?.monitor_url && status.cluster_connected
                  ? status.monitor_url.replace(/^https?:\/\//, "")
                  : draftMonitorIp;
              setDraftMonitorIp(ipToUse);
              setConnectError(null);
              setConnectModalOpen(true);
              probeMonitorSlots(ipToUse, false, status?.registered_url);
            }}
            title={
              status?.cluster_connected
                ? `Đang kết nối Monitor: ${status.monitor_url} (bấm để đổi IP/Node)`
                : "Kết nối Node này với Laptop 5 (Monitor)"
            }
          >
            {status?.cluster_connected ? "🟢 LAN Monitor" : "🔗 Kết nối Monitor"}
          </button>
          {status?.demo_fault_controls && (
            <button
              className="btn"
              onClick={() => {
                setDraftCsMode(status.cs_mode);
                setDraftHoldSec((status.cs_hold_ms / 1000).toFixed(1));
                setDraftLeaseSec((status.lease_ttl_ms / 1000).toFixed(1));
                setCsModalOpen(true);
              }}
            >
              ⚙️ CS: {status.cs_mode === "MANUAL_HOLD" ? "Giữ tay" : `${(status.cs_hold_ms / 1000).toFixed(1)}s`}
            </button>
          )}
          <button className="btn" onClick={() => setLight((v) => !v)}>
            {light ? "🌙 Tối" : "☀️ Sáng"}
          </button>
        </div>
      </div>

      {apiError && (
        <div className="pill pill-sold" style={{ borderRadius: 8, padding: "4px 10px" }}>
          ⚠️ {apiError}
        </div>
      )}

      <div className="movie-strip">
        {showtimes.map((st) => (
          <div
            key={st.id}
            className={`movie-card ${st.id === selectedShowtimeId ? "active" : ""}`}
            onClick={() => {
              setSelectedShowtimeId(st.id);
              setSelectedSeatId(null);
            }}
          >
            <PosterSvg showtimeId={st.id} />
            <div>
              <div style={{ fontWeight: 800, fontSize: 12 }}>
                {st.movie_title} • Suất #{st.id}
              </div>
              <div style={{ fontSize: 10.5, color: "var(--muted)" }}>
                {st.room_name} • <b>{fmtVnd(st.price_vnd)}</b>
              </div>
            </div>
          </div>
        ))}
      </div>

      <div className="body-grid">
        <div className="card" style={{ justifyContent: "center" }}>
          <div className="card-header">
            <div className="card-title">
              🪑 Sơ đồ ghế — {activeShowtime?.room_name ?? "Phòng 1"} • Suất #{selectedShowtimeId}
            </div>
            <span style={{ fontSize: 10.5, color: "var(--muted)" }}>Storage Gateway :8090</span>
          </div>
          <div className="screen-bar">
            MÀN HÌNH CHIẾU — {(activeShowtime?.movie_title ?? "CINEMA").toUpperCase()}
          </div>
          <div className="seat-grid">
            {rows.map((r) => (
              <React.Fragment key={r}>
                <div className="row-lbl">{r}</div>
                {seats
                  .filter((s) => s.label.startsWith(r))
                  .map((s) => {
                    const cls =
                      s.status === "SOLD"
                        ? "sold"
                        : s.seat_id === selectedSeatId
                        ? "selected"
                        : "available";
                    return (
                      <button
                        key={s.seat_id}
                        className={`seat ${cls}`}
                        disabled={s.status === "SOLD"}
                        onClick={() => {
                          setSelectedSeatId(s.seat_id);
                          if (!isPending) {
                            setActiveJobId(null);
                            setJob(null);
                          }
                        }}
                      >
                        {s.label}
                        <span className="seat-sub">
                          {s.status === "SOLD"
                            ? `N${s.ticket?.booked_by_node ?? "?"}✓`
                            : s.seat_id === selectedSeatId
                            ? "Chọn"
                            : "Trống"}
                        </span>
                      </button>
                    );
                  })}
              </React.Fragment>
            ))}
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div className="card-title">🎫 Đặt vé &amp; Tiến trình Ricart–Agrawala</div>
            <span className="pill pill-epoch mono">{job?.status ?? "IDLE"}</span>
          </div>

          <div style={{ display: "grid", gridTemplateColumns: "1.2fr 0.75fr 0.85fr", gap: 6 }}>
            <div>
              <div style={{ fontSize: 9.5, color: "var(--muted)", fontWeight: 700 }}>KHÁCH HÀNG</div>
              <input
                className="input"
                value={customerName}
                onChange={(e) => setCustomerName(e.target.value)}
              />
            </div>
            <div style={{ border: "1px solid var(--border)", borderRadius: 7, padding: "4px 8px" }}>
              <div style={{ fontSize: 9.5, color: "var(--muted)" }}>Ghế chọn</div>
              <div className="mono" style={{ fontWeight: 800, color: "var(--wanted)" }}>
                {selectedSeat?.label ?? "—"}
              </div>
            </div>
            <div style={{ border: "1px solid var(--border)", borderRadius: 7, padding: "4px 8px" }}>
              <div style={{ fontSize: 9.5, color: "var(--muted)" }}>Giá vé</div>
              <div className="mono" style={{ fontWeight: 800 }}>
                {activeShowtime ? fmtVnd(activeShowtime.price_vnd) : "—"}
              </div>
            </div>
          </div>

          <div className="row-flex">
            <button
              className="btn primary"
              style={{ flex: 1 }}
              disabled={!selectedSeat || isPending || status?.active_fault === "DEAD"}
              onClick={submitBooking}
            >
              Xác nhận đặt vé (Gửi REQUEST tới {status?.replies_expected ?? 3} Peer)
            </button>
            {isHeldNow && (
              <button className="btn success" onClick={releaseCs}>
                ✅ Commit &amp; Thoát CS
              </button>
            )}
          </div>

          <div style={{ border: "1px solid var(--border)", borderRadius: 8, padding: 6 }}>
            <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, fontWeight: 700, marginBottom: 4 }}>
              <span>
                {job?.status === "SUCCESS"
                  ? `✅ Vé ${job.ticket?.ticket_id.slice(0, 8)} đã COMMIT!`
                  : job?.status === "SEAT_TAKEN"
                  ? "❌ Ghế đã bán (SEAT_TAKEN)"
                  : job?.status === "PROCESSING"
                  ? `🔓 HELD — Fence #${job.fencing_token ?? 0}`
                  : job?.status === "BLOCKED"
                  ? "⚠️ BLOCKED — Chờ REPLY an toàn"
                  : "Sẵn sàng gửi REQUEST"}
              </span>
              <span className="mono">
                REPLY: {job?.replies_received ?? 0} / {job?.replies_expected ?? status?.replies_expected ?? 3}
              </span>
            </div>
            <div className="progress-bg">
              <div
                className="progress-fill"
                style={{
                  width: `${
                    (job?.replies_expected ?? status?.replies_expected ?? 3) > 0
                      ? Math.min(
                          100,
                          ((job?.replies_received ?? 0) /
                            (job?.replies_expected ?? status?.replies_expected ?? 3)) *
                            100
                        )
                      : 0
                  }%`
                }}
              />
            </div>
            <div className="peer-grid mono">
              {otherPeers.map((p) => {
                const ph = status?.peer_health.find((x) => x.peer_id === p);
                const got = job?.received_peers.includes(p);
                const excl = ph ? !ph.in_active_members : false;
                const cls = excl ? "excl" : got ? "ok" : ph && !ph.reachable ? "off" : isPending ? "wait" : "";
                return (
                  <div key={p} className={`peer-chip ${cls}`}>
                    N{p} {excl ? "(loại)" : got ? "✓ REP" : ph && !ph.reachable ? "✗ OFF" : isPending ? "⏳ chờ" : "•"}
                  </div>
                );
              })}
            </div>
          </div>

          <div style={{ fontSize: 10, fontWeight: 800, color: "var(--muted)", textTransform: "uppercase" }}>
            📜 Log RA / FD / Re-join cục bộ ({status?.local_ra_logs.length ?? 0} dòng)
          </div>
          <div className="log-box mono">
            <div className="log-head">
              <span>+ms</span>
              <span>Clk</span>
              <span>Sự kiện</span>
              <span>Chi tiết</span>
            </div>
            {(status?.local_ra_logs ?? []).map((l) => (
              <div key={l.seq} className="log-row">
                <span style={{ color: "var(--muted)" }}>+{(l.mono_ms / 1000).toFixed(1)}s</span>
                <span style={{ color: "var(--accent)", fontWeight: 700 }}>C{l.clock}</span>
                <span>
                  <span
                    className="pill"
                    style={{
                      padding: "0.5px 4px",
                      fontSize: 8.8,
                      borderRadius: 4,
                      background: l.kind.includes("REQ")
                        ? "rgba(56,189,248,0.18)"
                        : l.kind.includes("REPLY")
                        ? "rgba(192,132,252,0.18)"
                        : ["SUCCESS", "ENTER_CS", "RESET_OK", "SYNCED", "RECOVERED"].includes(l.kind)
                        ? "rgba(34,197,94,0.18)"
                        : ["SEAT_TAKEN", "FAULT_DEAD", "BLOCKED", "FENCING_REJ"].includes(l.kind)
                        ? "rgba(239,68,68,0.2)"
                        : "rgba(245,158,11,0.18)"
                    }}
                  >
                    {l.kind}
                  </span>
                </span>
                <span>{l.message}</span>
              </div>
            ))}
          </div>

          {job?.status === "SUCCESS" && job.ticket && (
            <div style={{ border: "1.5px dashed var(--held)", borderRadius: 8, padding: "6px 10px", background: "rgba(34,197,94,0.12)", flexShrink: 0 }}>
              <div style={{ display: "flex", justifyContent: "space-between", fontWeight: 800, color: "var(--held)" }}>
                <span>🎟️ VÉ ĐIỆN TỬ — {job.ticket.ticket_id.slice(0, 8).toUpperCase()}</span>
                <span className="mono">PG COMMITTED ✓</span>
              </div>
              <div style={{ fontSize: 11 }}>
                {activeShowtime?.movie_title} • Ghế <b>{job.ticket.seat_label}</b> • {job.ticket.customer_name} • {fmtVnd(job.ticket.price_vnd)}
              </div>
            </div>
          )}
          {job?.status === "SEAT_TAKEN" && (
            <div style={{ border: "1.5px dashed var(--sold)", borderRadius: 8, padding: "6px 10px", background: "rgba(239,68,68,0.12)", flexShrink: 0 }}>
              <div style={{ fontWeight: 800, color: "var(--sold)" }}>❌ GHẾ ĐÃ BÁN (SEAT_TAKEN)</div>
              <div style={{ fontSize: 11 }}>Máy khác đã vào CS trước và COMMIT ghế này. Hãy chọn ghế trống khác!</div>
            </div>
          )}
        </div>
      </div>

      <div className="footer">
        <div className="footer-top mono" style={{ fontSize: 11 }}>
          <div>
            <b>Node {status?.node_id ?? "—"}</b> • Sync: {status?.is_synced ? "✓" : "✗"}
          </div>
          <div>
            Clock: <b>{status?.clock ?? 0}</b> • Active: [{(status?.active_members ?? []).join(",")}]
          </div>
          <div>
            RA: <b>{status?.resources.find((r) => r.state !== "RELEASED")?.state ?? "RELEASED"}</b> • CS: <b>{status?.cs_mode ?? "AUTO"}</b> ({status ? (status.cs_hold_ms / 1000).toFixed(1) : "0"}s)
          </div>
          <div>
            Fault: <b style={{ color: status?.active_fault === "NONE" ? "var(--held)" : "var(--sold)" }}>{status?.active_fault ?? "NONE"}</b>
          </div>
        </div>
        {status?.demo_fault_controls && (
          <div className="footer-bottom">
            <span style={{ fontWeight: 800, fontSize: 11 }}>
              🎛️ Tự giả lập sự cố trên Node {status.node_id}:
            </span>
            <div className="row-flex">
              <button className={`btn ${status.active_fault === "DEAD" ? "primary" : "danger"}`} style={status.active_fault === "DEAD" ? { background: "#b91c1c", borderColor: "#f87171" } : undefined} onClick={() => triggerFault("DEAD")}>💀 Giả lập DEAD</button>
              <button className={`btn ${status.active_fault === "LAG_TIMEOUT" ? "primary" : "warn"}`} style={status.active_fault === "LAG_TIMEOUT" ? { background: "#b45309", borderColor: "#fbbf24" } : undefined} onClick={() => triggerFault("LAG_TIMEOUT")}>🐢 Lag / Timeout</button>
              <button className={`btn ${status.active_fault === "PARTITION" ? "primary" : "warn"}`} style={status.active_fault === "PARTITION" ? { background: "#b45309", borderColor: "#fbbf24" } : undefined} onClick={() => triggerFault("PARTITION")}>✂️ Tách mạng (3–1)</button>
              <button className="btn success" disabled={status.active_fault === "NONE"} onClick={() => triggerFault("NONE", true)}>🔄 Tắt lỗi &amp; Tái gia nhập</button>
            </div>
          </div>
        )}
      </div>

      {connectModalOpen && (
        <div className="modal-backdrop" onClick={() => status?.cluster_connected && setConnectModalOpen(false)}>
          <div className="modal" style={{ width: 470 }} onClick={(e) => e.stopPropagation()}>
            <div style={{ fontWeight: 800, fontSize: 15 }}>🔗 Kết nối máy này vào cụm 5 Laptop LAN</div>
            <div style={{ fontSize: 11.5, color: "var(--muted)", lineHeight: 1.45 }}>
              Nhập <b>IP Laptop 5 (Monitor)</b> để kiểm tra slot trống, đặt tên định danh máy và chọn <b>Node 1–4</b> chưa có người dùng.
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, marginBottom: 4 }}>
                1. Địa chỉ IP của Laptop 5 (Monitor — cổng 8090):
              </div>
              <div className="row-flex" style={{ gap: 6 }}>
                <input
                  className="input mono"
                  style={{ flex: 1 }}
                  placeholder="Ví dụ: 192.168.1.170 hoặc 192.168.1.170:8090"
                  value={draftMonitorIp}
                  onChange={(e) => setDraftMonitorIp(e.target.value)}
                  onBlur={() => probeMonitorSlots(draftMonitorIp, !status?.cluster_connected, status?.registered_url)}
                  onKeyDown={(e) => e.key === "Enter" && !connectBusy && submitClusterConnect(false)}
                />
                <button
                  className="btn"
                  disabled={probeBusy}
                  onClick={() => probeMonitorSlots(draftMonitorIp, !status?.cluster_connected, status?.registered_url)}
                  title="Kiểm tra các Node 1–4 nào đã có người chọn trên Monitor"
                >
                  {probeBusy ? "⏳..." : "🔍 Kiểm tra"}
                </button>
              </div>
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, marginBottom: 4 }}>
                2. Chọn vai trò Node của máy này {probeInfo ? `(Run: ${probeInfo.run_id})` : ""}:
              </div>
              <div style={{ display: "grid", gridTemplateColumns: "repeat(2, 1fr)", gap: 6 }}>
                {[1, 2, 3, 4].map((id) => {
                  const ownerUrl = probeInfo?.registered_nodes?.[String(id)];
                  const ownerLabel = probeInfo?.node_labels?.[String(id)];
                  const isSelf = Boolean(ownerUrl && status?.registered_url && ownerUrl === status.registered_url);
                  const takenByOther = Boolean(ownerUrl && !isSelf);
                  const selected = draftNodeId === id;
                  const shortHost = ownerUrl ? ownerUrl.replace(/^https?:\/\//, "").replace(/:8080$/, "") : "";
                  return (
                    <button
                      key={id}
                      className={`btn ${selected ? "primary" : takenByOther ? "danger" : ""}`}
                      style={{
                        flexDirection: "column",
                        alignItems: "flex-start",
                        padding: "6px 8px",
                        gap: 2,
                        opacity: takenByOther && !selected ? 0.8 : 1
                      }}
                      onClick={() => setDraftNodeId(id)}
                    >
                      <div style={{ fontWeight: 800, fontSize: 12, display: "flex", width: "100%", justifyContent: "space-between" }}>
                        <span>Node {id}</span>
                        <span style={{ fontSize: 9.5 }}>
                          {isSelf ? "✓ Máy này" : takenByOther ? "🔒 Đã dùng" : "🟢 Trống"}
                        </span>
                      </div>
                      <div className="mono" style={{ fontSize: 9.5, opacity: 0.85 }}>
                        {ownerUrl ? `${ownerLabel || `N${id}`} (${shortHost})` : "Sẵn sàng chọn"}
                      </div>
                    </button>
                  );
                })}
              </div>
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, marginBottom: 4 }}>
                3. Tên định danh máy / người dùng (hiển thị trên Monitor &amp; vé):
              </div>
              <input
                className="input"
                maxLength={32}
                placeholder={`Ví dụ: Laptop Long, Máy A... (mặc định Máy N${draftNodeId})`}
                value={draftNodeLabel}
                onChange={(e) => setDraftNodeLabel(e.target.value)}
                onKeyDown={(e) => e.key === "Enter" && !connectBusy && submitClusterConnect(false)}
              />
            </div>
            {connectError && (
              <div className="pill pill-sold" style={{ borderRadius: 6, padding: "6px 8px", fontSize: 11, whiteSpace: "normal", lineHeight: 1.4 }}>
                ⚠️ {connectError}
              </div>
            )}
            <div className="row-flex" style={{ justifyContent: "flex-end", marginTop: 4 }}>
              {status?.cluster_connected && (
                <button className="btn" onClick={() => setConnectModalOpen(false)}>Đóng</button>
              )}
              <button className="btn primary" disabled={connectBusy} onClick={() => submitClusterConnect(false)}>
                {connectBusy ? "⏳ Đang kết nối..." : `🔗 Kết nối làm Node ${draftNodeId}`}
              </button>
            </div>
          </div>
        </div>
      )}

      {csModalOpen && (
        <div className="modal-backdrop" onClick={() => setCsModalOpen(false)}>
          <div className="modal" onClick={(e) => e.stopPropagation()}>
            <div style={{ fontWeight: 800, fontSize: 14 }}>⚙️ Tự cấu hình CS cục bộ (Node {status?.node_id})</div>
            <div className="row-flex">
              <button
                className={`btn ${draftCsMode === "AUTO" ? "primary" : ""}`}
                onClick={() => setDraftCsMode("AUTO")}
              >
                ⚡ Tự động (AUTO)
              </button>
              <button
                className={`btn ${draftCsMode === "MANUAL_HOLD" ? "success" : ""}`}
                onClick={() => setDraftCsMode("MANUAL_HOLD")}
              >
                ✋ Giữ tay (MANUAL_HOLD)
              </button>
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700 }}>Thời gian giữ CS (giây — 0s = chạy thật)</div>
              <input className="input mono" type="number" min="0" max="60" step="0.1" value={draftHoldSec} onChange={(e) => setDraftHoldSec(e.target.value)} />
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700 }}>CS Lease TTL (giây, FD_LEASE)</div>
              <input className="input mono" type="number" min="2" max="60" step="0.5" value={draftLeaseSec} onChange={(e) => setDraftLeaseSec(e.target.value)} />
            </div>
            <div className="row-flex" style={{ justifyContent: "flex-end" }}>
              <button className="btn" onClick={() => setCsModalOpen(false)}>Đóng</button>
              <button className="btn primary" onClick={saveCsConfig}>💾 Áp dụng</button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
