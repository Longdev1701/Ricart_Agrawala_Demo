import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type {
  BookingJobRecord,
  JobStatus,
  MonitorProbeInfo,
  MovieDto,
  NodeStatusDto,
  SeatDto,
  ShowtimeDto
} from "./types";

const JOB_STORAGE_KEY = "dc_active_request_id";
const TERMINAL_JOB_STATUSES: JobStatus[] = [
  "SUCCESS",
  "SEAT_TAKEN",
  "FAILED",
  "PARTITION_BLOCKED",
  "SYNCING"
];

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

async function fetchWithTimeout(
  url: string,
  init: RequestInit = {},
  timeoutMs = 4500,
  externalSignal?: AbortSignal
): Promise<Response> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const onExtAbort = () => ctrl.abort();
  if (externalSignal) {
    if (externalSignal.aborted) ctrl.abort();
    else externalSignal.addEventListener("abort", onExtAbort, { once: true });
  }
  try {
    return await fetch(url, { ...init, signal: ctrl.signal });
  } finally {
    clearTimeout(timer);
    if (externalSignal) externalSignal.removeEventListener("abort", onExtAbort);
  }
}

function fmtVnd(v: number) {
  return v.toLocaleString("vi-VN") + "đ";
}

function fmtStartTime(iso?: string) {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleTimeString("vi-VN", { hour: "2-digit", minute: "2-digit" });
}

function PosterSvg({ showtimeId }: { showtimeId: number }) {
  const palette =
    showtimeId % 3 === 2
      ? { bg: "#0c4a6e", fg: "#bae6fd", acc: "#38bdf8", txt: "#e0f2fe" }
      : showtimeId % 3 === 0
      ? { bg: "#4c1d95", fg: "#ddd6fe", acc: "#a78bfa", txt: "#ede9fe" }
      : { bg: "#78350f", fg: "#fde68a", acc: "#f59e0b", txt: "#fef3c7" };
  return (
    <svg width="34" height="42" viewBox="0 0 40 50" style={{ borderRadius: 5, flexShrink: 0 }} aria-hidden="true">
      <rect width="40" height="50" fill={palette.bg} />
      <circle cx="20" cy="20" r="8" fill="none" stroke={palette.fg} strokeWidth="1.6" />
      <ellipse
        cx="20"
        cy="20"
        rx="14"
        ry="4"
        fill="none"
        stroke={palette.acc}
        strokeWidth="1.2"
        transform="rotate(-18 20 20)"
      />
      <text x="20" y="44" fill={palette.txt} fontSize="7" fontWeight="800" textAnchor="middle">
        #{showtimeId}
      </text>
    </svg>
  );
}

export default function App() {
  const [light, setLight] = useState(false);
  const [status, setStatus] = useState<NodeStatusDto | null>(null);
  const [apiError, setApiError] = useState<string | null>(null);
  const [actionNotice, setActionNotice] = useState<{ kind: "err" | "ok"; text: string } | null>(null);
  const [movies, setMovies] = useState<MovieDto[]>([]);
  const [showtimes, setShowtimes] = useState<ShowtimeDto[]>([]);
  const [selectedShowtimeId, setSelectedShowtimeId] = useState<number | null>(null);
  const [seats, setSeats] = useState<SeatDto[]>([]);
  const [selectedSeatIds, setSelectedSeatIds] = useState<number[]>([]);
  const [customerName, setCustomerName] = useState("Guest N1");
  const [jobsMap, setJobsMap] = useState<Record<string, BookingJobRecord>>({});
  const [jobOrder, setJobOrder] = useState<string[]>(() => {
    const saved = localStorage.getItem(JOB_STORAGE_KEY);
    return saved ? [saved] : [];
  });
  const [focusedJobId, setFocusedJobId] = useState<string | null>(() => localStorage.getItem(JOB_STORAGE_KEY));
  const [submitBusy, setSubmitBusy] = useState(false);
  const [logFilter, setLogFilter] = useState<"ALL" | "RA" | "CS" | "FD">("ALL");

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
  // Bug #72: Never hardcode LAN IP 192.168.1.105:8090!
  const [draftMonitorIp, setDraftMonitorIp] = useState<string>(
    () => localStorage.getItem("dc_monitor_url") || ""
  );
  const [probeInfo, setProbeInfo] = useState<MonitorProbeInfo | null>(null);
  const [probeError, setProbeError] = useState<string | null>(null);
  const [probeBusy, setProbeBusy] = useState(false);
  const [connectBusy, setConnectBusy] = useState(false);
  const [connectError, setConnectError] = useState<string | null>(null);

  // Refs to avoid StrictMode setState-in-updater (#80), WS/polling races (#81, #83), and preserve retry UUID (#79)
  const lastRunIdRef = useRef<string | null>(null);
  const wasConnectedRef = useRef(false);
  const selectedShowtimeIdRef = useRef<number | null>(null);
  selectedShowtimeIdRef.current = selectedShowtimeId;
  const restoredJobSyncedRef = useRef(false);
  const retryIdempotencyKeysRef = useRef<Map<string, string>>(new Map());

  const probeMonitorSlots = useCallback(async (ipRaw: string, autoPickFree = false, ownUrl?: string | null) => {
    const trimmed = ipRaw.trim();
    if (!trimmed) {
      setProbeInfo(null);
      setProbeError(null);
      return;
    }
    setProbeBusy(true);
    setProbeError(null);
    try {
      const r = await fetchWithTimeout(`/api/cluster/probe?monitor_url=${encodeURIComponent(trimmed)}`, {}, 4000);
      if (r.ok) {
        const info: MonitorProbeInfo = await r.json();
        setProbeInfo(info);
        setProbeError(null);
        if (autoPickFree) {
          const taken = info.registered_nodes || {};
          const freeId = [1, 2, 3, 4].find((id) => !taken[String(id)] || (ownUrl && taken[String(id)] === ownUrl));
          if (freeId) setDraftNodeId(freeId);
        }
      } else {
        const err = await r.json().catch(() => ({}));
        setProbeInfo(null);
        setProbeError(err.error || `Monitor trả lỗi HTTP ${r.status}`);
      }
    } catch {
      setProbeInfo(null);
      setProbeError(`Không chạm được tới Monitor (${trimmed}) — kiểm tra IP hoặc Firewall :8090`);
    } finally {
      setProbeBusy(false);
    }
  }, []);

  useEffect(() => {
    document.body.classList.toggle("theme-light", light);
  }, [light]);

  // Escape key closes open modals (#89)
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setCsModalOpen(false);
        setConnectModalOpen(false);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const fetchCatalog = useCallback(async (signal?: AbortSignal) => {
    try {
      const [rSt, rMv] = await Promise.all([
        fetchWithTimeout("/api/showtimes", {}, 4000, signal),
        fetchWithTimeout("/api/movies", {}, 4000, signal).catch(() => null)
      ]);
      if (rSt.ok) {
        const list: ShowtimeDto[] = await rSt.json();
        setShowtimes(list);
        if (list.length > 0) {
          setSelectedShowtimeId((prev) => (prev && list.some((s) => s.id === prev) ? prev : list[0].id));
        }
      }
      if (rMv && rMv.ok) {
        const mvList: MovieDto[] = await rMv.json();
        setMovies(mvList);
      }
    } catch {
      /* handled via status apiError */
    }
  }, []);

  const fetchSeats = useCallback(async (stId: number | null, signal?: AbortSignal) => {
    if (!stId) return;
    try {
      const r = await fetchWithTimeout(`/api/showtimes/${stId}/seats`, {}, 4000, signal);
      if (r.ok && selectedShowtimeIdRef.current === stId) {
        const list: SeatDto[] = await r.json();
        setSeats(list);
      }
    } catch {
      /* ignore aborted or transient */
    }
  }, []);

  const fetchStatus = useCallback(
    async (signal?: AbortSignal) => {
      try {
        const r = await fetchWithTimeout("/api/node/status", {}, 3500, signal);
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

        // Bug #73: Retry fetching catalog & seats when cluster_connected transitions false -> true!
        if (d.cluster_connected && !wasConnectedRef.current) {
          wasConnectedRef.current = true;
          fetchCatalog();
          fetchSeats(selectedShowtimeIdRef.current);
        } else if (!d.cluster_connected) {
          wasConnectedRef.current = false;
        }

        setCustomerName((prev) => (/^Guest N[1-4]$/.test(prev) ? `Guest N${d.node_id}` : prev));

        // Bug #80: Use lastRunIdRef instead of calling setState inside state updater!
        if (lastRunIdRef.current && lastRunIdRef.current !== d.run_id) {
          localStorage.removeItem(JOB_STORAGE_KEY);
          retryIdempotencyKeysRef.current.clear();
          setJobsMap({});
          setJobOrder([]);
          setFocusedJobId(null);
          setSelectedSeatIds([]);
          fetchCatalog();
          fetchSeats(selectedShowtimeIdRef.current);
        }
        lastRunIdRef.current = d.run_id;
      } catch (e) {
        if ((e as Error)?.name !== "AbortError") {
          setApiError(`Mất kết nối tới Booking Node API: ${String(e)}`);
        }
      }
    },
    [fetchCatalog, fetchSeats, probeMonitorSlots]
  );

  // Sequential status polling (450ms per spec, zero overlap #83)
  useEffect(() => {
    let alive = true;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const ctrl = new AbortController();
    fetchCatalog(ctrl.signal);
    const loop = async () => {
      if (!alive) return;
      await fetchStatus(ctrl.signal);
      if (alive) timer = setTimeout(loop, 450);
    };
    loop();
    return () => {
      alive = false;
      ctrl.abort();
      if (timer) clearTimeout(timer);
    };
  }, [fetchStatus, fetchCatalog]);

  // Sequential seat polling with AbortController on showtime change (#83)
  useEffect(() => {
    if (!selectedShowtimeId) return;
    let alive = true;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const ctrl = new AbortController();
    const loop = async () => {
      if (!alive) return;
      await fetchSeats(selectedShowtimeId, ctrl.signal);
      if (alive) timer = setTimeout(loop, 1000);
    };
    loop();
    return () => {
      alive = false;
      ctrl.abort();
      if (timer) clearTimeout(timer);
    };
  }, [selectedShowtimeId, fetchSeats]);

  // Poll ALL non-terminal booking jobs sequentially (includes SYNCING as terminal #82, no selectedShowtimeId dep #81)
  const pendingJobIds = useMemo(
    () =>
      jobOrder.filter((id) => {
        const j = jobsMap[id];
        return !j || !TERMINAL_JOB_STATUSES.includes(j.status);
      }),
    [jobOrder, jobsMap]
  );

  useEffect(() => {
    if (pendingJobIds.length === 0) return;
    let alive = true;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const ctrl = new AbortController();

    const pollAll = async () => {
      let anyTerminal = false;
      const updates: Record<string, BookingJobRecord> = {};
      const notFound: string[] = [];
      await Promise.all(
        pendingJobIds.map(async (id) => {
          try {
            const r = await fetchWithTimeout(`/api/booking-requests/${id}`, {}, 3000, ctrl.signal);
            if (r.status === 404) {
              notFound.push(id);
              return;
            }
            if (r.ok) {
              const rec: BookingJobRecord = await r.json();
              updates[id] = rec;
              if (TERMINAL_JOB_STATUSES.includes(rec.status)) {
                anyTerminal = true;
              } else if (!restoredJobSyncedRef.current) {
                // Bug #87: Sync showtime after F5 restore of a pending job!
                restoredJobSyncedRef.current = true;
                setSelectedShowtimeId(rec.resource.showtime_id);
              }
            }
          } catch {
            /* preserve on transient UI disconnect */
          }
        })
      );
      if (!alive) return;
      if (Object.keys(updates).length > 0 || notFound.length > 0) {
        setJobsMap((prev) => {
          const next = { ...prev, ...updates };
          for (const nf of notFound) delete next[nf];
          return next;
        });
        if (notFound.length > 0) {
          setJobOrder((prev) => prev.filter((id) => !notFound.includes(id)));
          const saved = localStorage.getItem(JOB_STORAGE_KEY);
          if (saved && notFound.includes(saved)) {
            localStorage.removeItem(JOB_STORAGE_KEY);
          }
        }
      }
      if (anyTerminal) {
        fetchSeats(selectedShowtimeIdRef.current);
        fetchStatus();
      }
      if (alive) timer = setTimeout(pollAll, 200);
    };

    pollAll();
    return () => {
      alive = false;
      ctrl.abort();
      if (timer) clearTimeout(timer);
    };
  }, [pendingJobIds, fetchSeats, fetchStatus]);

  const activeShowtime = useMemo(
    () => showtimes.find((s) => s.id === selectedShowtimeId) ?? showtimes[0] ?? null,
    [showtimes, selectedShowtimeId]
  );

  const movieById = useMemo(() => {
    const m = new Map<number, MovieDto>();
    for (const mv of movies) m.set(mv.id, mv);
    return m;
  }, [movies]);

  const seatLabelById = useMemo(() => {
    const m = new Map<number, string>();
    for (const s of seats) m.set(s.seat_id, s.label);
    return m;
  }, [seats]);

  // Dynamic seat rows & column count from DB data (#73)
  const { seatRows, maxSeatCols } = useMemo(() => {
    const rowMap = new Map<string, SeatDto[]>();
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

  // Remove seats that became SOLD/DOUBLE_BOOKED from current selection automatically
  useEffect(() => {
    setSelectedSeatIds((prev) =>
      prev.filter((id) => {
        const s = seats.find((x) => x.seat_id === id);
        return s && s.status === "AVAILABLE";
      })
    );
  }, [seats]);

  const selectedSeats = useMemo(
    () => seats.filter((s) => selectedSeatIds.includes(s.seat_id)),
    [seats, selectedSeatIds]
  );

  const job = useMemo(
    () => (focusedJobId ? jobsMap[focusedJobId] ?? null : jobOrder[0] ? jobsMap[jobOrder[0]] ?? null : null),
    [focusedJobId, jobsMap, jobOrder]
  );

  const focusedPending = Boolean(
    job && ["QUEUED", "WAITING", "BLOCKED", "PROCESSING"].includes(job.status)
  );
  // Bug #85: Only show Commit & Thoát CS when a resource is ACTUALLY HELD and demo_fault_controls is enabled!
  const isHeldNow = Boolean(
    status?.demo_fault_controls &&
      status?.fault_mode !== "RA_OFF" &&
      status?.resources.some((r) => r.state === "HELD")
  );

  // Bug #87: Guard booking button when not connected / not synced / DEAD / minority partition
  const bookingBlockReason = useMemo(() => {
    if (!status) return "Đang kết nối Booking Node...";
    if (!status.cluster_connected) return "Chưa kết nối cụm LAN Monitor";
    if (status.active_fault === "DEAD") return "Node đang ở trạng thái DEAD";
    if (status.fault_mode === "STRICT_RA" && !status.is_synced) {
      return "TREO TÁI HÒA NHẬP (STRICT_RA • Sync: NO) — cần Reset cụm hoặc đổi FD_LEASE";
    }
    if (status.fault_mode !== "RA_OFF" && !status.is_synced) return "Đang đồng bộ Dynamic Re-join (is_synced=false)";
    if (status.fault_mode === "STRICT_RA" && status.active_members.length < 2) {
      return `STRICT_RA cần ít nhất 2 Node kết nối (hiện có ${status.active_members.length})`;
    }
    if (status.fault_mode === "FD_LEASE" && status.active_members.length < 3) {
      return "Nhánh thiểu số (< 3/4) — bị khóa PARTITION_BLOCKED";
    }
    return null;
  }, [status]);

  const jobResources = useCallback((j: BookingJobRecord) => {
    return j.resources && j.resources.length > 0 ? j.resources : [j.resource];
  }, []);

  const formatJobSeats = useCallback(
    (j: BookingJobRecord, compact = false) => {
      const list = jobResources(j).map((r) => seatLabelById.get(r.seat_id) ?? `#${r.seat_id}`);
      if (compact && list.length > 3) {
        return `${list.slice(0, 2).join("+")}+…(${list.length})`;
      }
      return list.join(compact ? "+" : ", ");
    },
    [jobResources, seatLabelById]
  );

  async function submitBooking() {
    if (selectedSeats.length === 0 || !status || !selectedShowtimeId || bookingBlockReason || submitBusy) return;
    setSubmitBusy(true);
    setActionNotice(null);
    const toBook = [...selectedSeats].sort((a, b) => a.seat_id - b.seat_id);
    const seatIds = toBook.map((s) => s.seat_id);
    const resources = toBook.map((s) => ({ showtime_id: selectedShowtimeId, seat_id: s.seat_id }));
    const cust = customerName.trim() || status.node_label || `Guest N${status.node_id}`;
    const isRaOff = status.fault_mode === "RA_OFF";
    setSelectedSeatIds([]);

    // Keep stable idempotency client_request_id for retries of the exact same atomic seat group (#79)
    const idemKey = `${selectedShowtimeId}:${seatIds.join(",")}:${cust}`;
    let cid = retryIdempotencyKeysRef.current.get(idemKey);
    if (!cid) {
      cid = safeUuid();
      retryIdempotencyKeysRef.current.set(idemKey, cid);
    }

    const optimisticJob: BookingJobRecord = {
      request_id: cid,
      resource: resources[0],
      resources,
      customer_name: cust,
      status: isRaOff ? "PROCESSING" : "QUEUED",
      epoch: status.epoch,
      request_ts: null,
      replies_received: 0,
      replies_expected: isRaOff ? 0 : status.replies_expected,
      received_peers: [],
      pending_peers: isRaOff ? [] : status.active_members.filter((id) => id !== status.node_id),
      tickets: [],
      taken_seats: []
    };

    setJobsMap((prev) => ({ ...prev, [cid]: optimisticJob }));
    setJobOrder((prev) => [cid, ...prev.filter((id) => id !== cid)].slice(0, 20));
    setFocusedJobId(cid);

    try {
      const res = await fetchWithTimeout(
        "/api/bookings",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            showtime_id: selectedShowtimeId,
            seat_id: seatIds[0],
            seat_ids: seatIds,
            customer_name: cust,
            client_request_id: cid
          })
        },
        6000
      );
      if (res.ok) {
        const data = await res.json();
        localStorage.setItem(JOB_STORAGE_KEY, data.request_id);
        retryIdempotencyKeysRef.current.delete(idemKey);
      } else {
        const err = await res.json().catch(() => ({ error: `HTTP_${res.status}` }));
        const code = err.error || `HTTP_${res.status}`;
        const failStatus: JobStatus =
          code === "PARTITION_BLOCKED_MINORITY"
            ? "PARTITION_BLOCKED"
            : code === "NODE_SYNCING_REJOIN"
            ? "SYNCING"
            : "FAILED";
        setActionNotice({ kind: "err", text: `Lỗi gửi yêu cầu đặt cụm (${toBook.map((s) => s.label).join(", ")}): ${code}` });
        setJobsMap((prev) => ({
          ...prev,
          [cid]: { ...prev[cid], status: failStatus, error_code: code }
        }));
      }
    } catch (e) {
      const msg = (e as Error)?.name === "AbortError" ? "REQUEST_TIMEOUT" : "NETWORK_ERROR";
      setActionNotice({ kind: "err", text: `Lỗi mạng khi gửi yêu cầu: ${msg}` });
      setJobsMap((prev) => ({
        ...prev,
        [cid]: { ...prev[cid], status: "FAILED", error_code: msg }
      }));
    } finally {
      setSubmitBusy(false);
    }
  }

  async function triggerFault(fault: string, triggerRejoin = false) {
    if (!status) return;
    setActionNotice(null);
    // Bug #73: Partition isolates THIS node from all other peers so clicking Partition on N1 isolates N1!
    const blockedPeers =
      fault === "PARTITION" ? [1, 2, 3, 4].filter((id) => id !== status.node_id) : [];
    try {
      const res = await fetchWithTimeout(
        "/api/node/fault",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            fault,
            delay_ms: fault === "LAG_TIMEOUT" ? 2500 : 0,
            drop_rate: fault === "PACKET_LOSS" ? 0.5 : fault === "LAG_TIMEOUT" ? 0.3 : 0,
            blocked_peers: blockedPeers,
            trigger_rejoin: triggerRejoin
          })
        },
        5000
      );
      if (!res.ok) {
        const err = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
        setActionNotice({ kind: "err", text: `Không thể đổi sự cố: ${err.error}` });
      } else {
        const body = await res.json().catch(() => ({}));
        if (body.rejoin_hung_strict_ra) {
          setActionNotice({
            kind: "err",
            text: "Đã thoát DEAD nhưng BỊ TREO TÁI HÒA NHẬP (Sync: NO): RA thường (1981) không có giao thức JOIN/JOIN_ACK nên không thể tự đồng bộ và các máy đang chờ REPLY vẫn treo vĩnh viễn. Hãy bấm 'Reset cụm' trên Monitor hoặc chuyển sang FD_LEASE!"
          });
        } else {
          setActionNotice({
            kind: "ok",
            text:
              fault === "NONE"
                ? triggerRejoin
                  ? "Đã tắt sự cố và kích hoạt Dynamic Re-join"
                  : "Đã khôi phục trạng thái bình thường"
                : `Đã bật sự cố ${fault}`
          });
        }
      }
      fetchStatus();
    } catch (e) {
      setActionNotice({ kind: "err", text: `Lỗi mạng khi tiêm sự cố: ${String(e)}` });
    }
  }

  async function releaseCs() {
    setActionNotice(null);
    try {
      const res = await fetchWithTimeout("/api/node/cs/release", { method: "POST" }, 4000);
      if (!res.ok) {
        const err = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
        setActionNotice({ kind: "err", text: `Không xả được CS: ${err.error}` });
      }
      fetchStatus();
    } catch (e) {
      setActionNotice({ kind: "err", text: `Lỗi mạng khi xả CS: ${String(e)}` });
    }
  }

  async function saveCsConfig() {
    setActionNotice(null);
    const holdSec = Math.min(60, Math.max(0, parseFloat(draftHoldSec) || 0));
    const leaseSec = Math.min(60, Math.max(0.5, parseFloat(draftLeaseSec) || 5));
    const holdMs = Math.round(holdSec * 1000);
    const leaseMs = Math.round(leaseSec * 1000);
    try {
      const res = await fetchWithTimeout(
        "/api/node/cs/config",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            target_node_id: status?.node_id ?? null,
            cs_mode: draftCsMode,
            cs_hold_ms: holdMs,
            lease_ttl_ms: leaseMs,
            release_held: false
          })
        },
        4000
      );
      if (!res.ok) {
        const err = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
        setActionNotice({ kind: "err", text: `Lỗi lưu cấu hình CS: ${err.error}` });
        return;
      }
      setCsModalOpen(false);
      fetchStatus();
    } catch (e) {
      setActionNotice({ kind: "err", text: `Lỗi mạng khi lưu cấu hình CS: ${String(e)}` });
    }
  }

  async function submitClusterConnect(force = false) {
    if (!draftMonitorIp.trim()) {
      setConnectError("Vui lòng nhập IP của Laptop 5 (Monitor), ví dụ: 192.168.1.170:8090");
      return;
    }
    setConnectBusy(true);
    setConnectError(null);
    try {
      const labelToSend = draftNodeLabel.trim() || status?.node_label || `Máy N${draftNodeId}`;
      const res = await fetchWithTimeout(
        "/api/cluster/connect",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            node_id: draftNodeId,
            monitor_url: draftMonitorIp.trim(),
            node_label: labelToSend,
            force
          })
        },
        6000
      );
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
      await fetchCatalog();
      await fetchSeats(selectedShowtimeIdRef.current);
    } catch (e) {
      setConnectError(`Lỗi mạng khi kết nối tới Monitor: ${String(e)}`);
    } finally {
      setConnectBusy(false);
    }
  }

  const otherPeers = [1, 2, 3, 4].filter((p) => p !== (status?.node_id ?? 1));

  // Collect all currently deferred peer requests across all local resources so user sees who we are holding back
  const deferredEntries = useMemo(() => {
    if (!status) return [];
    const out: { peerId: number; seatLabel: string; showtimeId: number }[] = [];
    for (const r of status.resources) {
      if (r.deferred_peers.length === 0) continue;
      const lbl = seatLabelById.get(r.resource.seat_id) ?? `#${r.resource.seat_id}`;
      for (const pid of r.deferred_peers) {
        out.push({ peerId: pid, seatLabel: lbl, showtimeId: r.resource.showtime_id });
      }
    }
    return out;
  }, [status, seatLabelById]);

  const filteredLogs = useMemo(() => {
    const all = status?.local_ra_logs ?? [];
    if (logFilter === "ALL") return all;
    if (logFilter === "RA") {
      return all.filter((l) =>
        ["SEND_REQ", "RECV_REPLY", "SEND_REPLY", "FAST_REPLY", "DEFER", "RETRY_REQ", "RETRY_REP"].includes(l.kind)
      );
    }
    if (logFilter === "CS") {
      return all.filter((l) =>
        ["ENTER_CS", "EXIT_CS", "MANUAL_CS", "SUCCESS", "SEAT_TAKEN", "DOUBLE_BOOKED", "RA_OFF", "RA_OFF_OK", "RA_ON_OK", "CS_CONFIG"].includes(l.kind)
      );
    }
    return all.filter((l) =>
      ["BLOCKED", "FD_SUSPECT", "EPOCH_CHG", "JOIN_ACK", "REJOIN_REQ", "SYNCED", "FAULT_DEAD", "FAULT_INJ", "RECOVERED", "FENCING_REJ", "LEASE_EXP"].includes(l.kind)
    );
  }, [status?.local_ra_logs, logFilter]);

  // Bug #86: Match focused resource (or first non-RELEASED) for complete LocalNodePanel inspection
  const footerResource = useMemo(() => {
    if (!status) return null;
    if (job) {
      const m = status.resources.find(
        (r) =>
          r.resource.showtime_id === job.resource.showtime_id &&
          r.resource.seat_id === job.resource.seat_id
      );
      if (m) return m;
    }
    return status.resources.find((r) => r.state !== "RELEASED") ?? null;
  }, [status, job]);

  // Bug #81: Look up ticket's REAL showtime/movie by `job.ticket.showtime_id`!
  const ticketShowtime = useMemo(() => {
    if (!job?.ticket) return null;
    return showtimes.find((s) => s.id === job.ticket!.showtime_id) ?? null;
  }, [job, showtimes]);

  const statusPillMeta = (st?: JobStatus) => {
    switch (st) {
      case "SUCCESS":
      case "PROCESSING":
        return "pill-held";
      case "QUEUED":
      case "WAITING":
      case "BLOCKED":
      case "SYNCING":
        return "pill-wanted";
      case "SEAT_TAKEN":
      case "FAILED":
      case "PARTITION_BLOCKED":
        return "pill-sold";
      default:
        return "pill-epoch";
    }
  };

  const renderJobHeadline = (j: BookingJobRecord | null) => {
    if (!j) {
      return status?.fault_mode === "RA_OFF"
        ? "Chế độ RA_OFF: chọn ghế để ghi thẳng Storage (không qua RA)"
        : "Chọn 1 ghế hoặc 1 cụm ghế (All-or-Nothing) rồi bấm Đặt vé";
    }
    const resList = jobResources(j);
    const prefix = `[${formatJobSeats(j, true)}] `;
    const offlinePending = j.pending_peers.filter((p) => {
      const ph = status?.peer_health.find((x) => x.peer_id === p);
      return ph && (!ph.reachable || ph.suspected);
    });
    switch (j.status) {
      case "QUEUED":
        return `${prefix}[QUEUE] Đã vào hàng đợi cục bộ (QUEUED)...`;
      case "WAITING": {
        const tsPart = j.request_ts != null ? `ts=${j.request_ts} • ` : "";
        const okPart = j.received_peers.length ? `OK:[${j.received_peers.map((p) => `N${p}`).join(",")}]` : "OK:[]";
        const waitPart = j.pending_peers.length ? ` | Chờ:[${j.pending_peers.map((p) => `N${p}`).join(",")}]` : "";
        return `${prefix}[WAIT] ${tsPart}REPLY ${j.replies_received}/${j.replies_expected} (${okPart}${waitPart})`;
      }
      case "BLOCKED":
        if (status?.fault_mode === "STRICT_RA") {
          return offlinePending.length > 0
            ? `${prefix}[TREO] TREO VĨNH VIỄN (RA THƯỜNG) — ts=${j.request_ts ?? "?"} • N${offlinePending.join(",N")} đã sập, thiếu REPLY!`
            : `${prefix}[BLOCKED] (RA THƯỜNG) — ts=${j.request_ts ?? "?"} • Chờ peer thoát CS (nếu peer sập trong CS sẽ treo!)`;
        }
        return `${prefix}[FD_LEASE] ts=${j.request_ts ?? "?"} • đang chờ Heartbeat FD + Lease TTL → đổi Epoch ≥3/4...`;
      case "PROCESSING": {
        const isConflict = Boolean(footerResource?.contention_detected);
        return status?.fault_mode === "RA_OFF"
          ? `${prefix}[RA_OFF] Đã đọc ghế TRỐNG → Đang ghi không khóa CS${j.lease_remaining_ms != null ? ` (còn ${(j.lease_remaining_ms / 1000).toFixed(1)}s)` : ""} — bấm trùng lúc này sẽ gây DOUBLE BOOKING!`
          : `${prefix}[HELD] ts=${j.request_ts ?? "?"} • ${j.replies_received}/${j.replies_expected} REPLY • ${isConflict ? "TRÙNG GHẾ (RA)" : "KHÔNG TRÙNG (Fast-Path)"} • Fence #${j.fencing_token ?? 0}${j.lease_remaining_ms != null ? ` • Lease ${(j.lease_remaining_ms / 1000).toFixed(1)}s` : ""}`;
      }
      case "SUCCESS": {
        const tks = j.tickets && j.tickets.length > 0 ? j.tickets : j.ticket ? [j.ticket] : [];
        const dbl = j.double_booked_seats ?? [];
        const taken = j.taken_seats ?? [];
        if (dbl.length > 0) {
          return `${prefix}[TRÙNG VÉ!] DOUBLE BOOKING trên [${dbl.join(", ")}] (2+ máy cùng lấy đồng thời khi tắt RA!)`;
        }
        if (taken.length > 0) {
          return `${prefix}[VỠ NGUYÊN TỬ / MUA LẺ] Chỉ lấy được ${tks.length} ghế; [${taken.join(", ")}] đã bị máy nhanh hơn lấy trước!`;
        }
        return tks.length > 1
          ? `${prefix}[OK] Đã COMMIT cả cụm ${tks.length} ghế thành công!`
          : `${prefix}[OK] Vé ${j.ticket?.ticket_id.slice(0, 8) ?? ""} đã COMMIT!`;
      }
      case "SEAT_TAKEN":
        return resList.length > 1
          ? `${prefix}[TỪ CHỐI] CẢ CỤM (0 ghế đặt) — Đã bị đặt: ${(j.taken_seats ?? []).join(", ") || "có ghế trùng"}`
          : `${prefix}[HẾT GHẾ] Ghế đã bán (SEAT_TAKEN)`;
      case "PARTITION_BLOCKED":
        return `${prefix}[PARTITION] Bị chặn an toàn (PARTITION_BLOCKED${j.error_code ? `: ${j.error_code}` : ""})`;
      case "SYNCING":
        return `${prefix}[SYNC] Đang đồng bộ Dynamic Re-join (SYNCING${j.error_code ? `: ${j.error_code}` : ""})`;
      case "FAILED":
        return `${prefix}[LỖI] Thất bại (${j.error_code ?? "FAILED"})`;
    }
  };

  return (
    <div className="app-shell">
      <div className="header">
        <div className="row-flex">
          <span style={{ fontWeight: 800, fontSize: 14 }}>DISTRIBUTED CINEMA — BOOKING CLIENT</span>
          <span className="pill pill-held mono">
            Node {status ? String(status.node_id).padStart(2, "0") : "—"}
            {status?.node_label ? ` • ${status.node_label}` : ""}
            {status?.registered_url ? ` • ${status.registered_url.replace(/^https?:\/\//, "")}` : status ? ` • ${status.bind_addr}` : ""}
          </span>
          <span className="pill pill-epoch mono">Epoch {status?.epoch ?? "—"}</span>
          {/* Bug #85: Separate loading badge when !status */}
          {!status ? (
            <span className="pill mono">Đang kết nối Node...</span>
          ) : (
            <span
              className={`pill mono ${
                status.fault_mode === "RA_OFF"
                  ? "pill-sold"
                  : status.fault_mode === "STRICT_RA"
                  ? "pill-wanted"
                  : "pill-held"
              }`}
            >
              {status.fault_mode === "RA_OFF"
                ? "TẮT RA (HB OFF)"
                : status.fault_mode === "STRICT_RA"
                ? "RA THƯỜNG (HB OFF)"
                : "FD_LEASE (HB ON)"}
            </span>
          )}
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
              if (ipToUse.trim()) {
                probeMonitorSlots(ipToUse, false, status?.registered_url);
              }
            }}
            title={
              status?.cluster_connected
                ? `Đang kết nối Monitor: ${status.monitor_url} (bấm để đổi IP/Node)`
                : "Kết nối Node này với Laptop 5 (Monitor)"
            }
          >
            {status?.cluster_connected ? `ONLINE: ${status.monitor_url.replace(/^https?:\/\//, "")}` : "Kết nối Monitor"}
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
              CS: {status.cs_mode === "MANUAL_HOLD" ? "Giữ tay" : `${(status.cs_hold_ms / 1000).toFixed(1)}s`}
            </button>
          )}
          <button className="btn" onClick={() => setLight((v) => !v)}>
            {light ? "Giao diện Tối" : "Giao diện Sáng"}
          </button>
        </div>
      </div>

      {apiError && (
        <div className="pill pill-sold" style={{ borderRadius: 8, padding: "4px 10px" }}>
          Cảnh báo: {apiError}
        </div>
      )}
      {actionNotice && (
        <div
          className={`pill ${actionNotice.kind === "err" ? "pill-sold" : "pill-held"}`}
          style={{ borderRadius: 8, padding: "4px 10px", justifyContent: "space-between", width: "100%" }}
        >
          <span>{actionNotice.kind === "err" ? "[LỖI]" : "[OK]"} {actionNotice.text}</span>
          <button
            className="btn"
            style={{ padding: "1px 6px", fontSize: 10 }}
            onClick={() => setActionNotice(null)}
            aria-label="Đóng thông báo"
          >
            x
          </button>
        </div>
      )}

      <div className="movie-strip">
        {showtimes.map((st) => {
          const mv = movieById.get(st.movie_id);
          const tStr = fmtStartTime(st.starts_at);
          return (
            <button
              type="button"
              key={st.id}
              className={`movie-card ${st.id === selectedShowtimeId ? "active" : ""}`}
              onClick={() => {
                setSelectedShowtimeId(st.id);
                setSelectedSeatIds([]);
                // Bug #81: Clear finished job card when switching showtime so old ticket doesn't confuse user
                if (job && TERMINAL_JOB_STATUSES.includes(job.status)) {
                  setFocusedJobId(null);
                }
              }}
            >
              <PosterSvg showtimeId={st.id} />
              <div style={{ minWidth: 0 }}>
                <div style={{ fontWeight: 800, fontSize: 12, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
                  {st.movie_title} • Suất #{st.id}
                </div>
                <div style={{ fontSize: 10.5, color: "var(--muted)" }}>
                  {st.room_name}
                  {tStr ? ` • ${tStr}` : ""} • <b>{fmtVnd(st.price_vnd)}</b>
                </div>
                {mv && (
                  <div style={{ fontSize: 9.5, color: "var(--muted)" }}>
                    {mv.genre} • {mv.duration_minutes} phút
                  </div>
                )}
              </div>
            </button>
          );
        })}
      </div>

      <div className="body-grid">
        <div className="card seat-card">
          <div className="card-header">
            <div className="card-title">
              Sơ đồ ghế — {activeShowtime?.room_name ?? "Chưa chọn suất"} • Suất #{selectedShowtimeId ?? "—"} (Mỗi ghế 1 CS RA độc lập)
            </div>
            <span style={{ fontSize: 10, color: "var(--muted)" }}>Chọn nhiều ghế cùng lúc</span>
          </div>
          <div className="screen-bar">
            MÀN HÌNH CHIẾU — {(activeShowtime?.movie_title ?? "CINEMA").toUpperCase()}
          </div>
          <div
            className="seat-grid"
            style={{ gridTemplateColumns: `18px repeat(${maxSeatCols}, minmax(0, 1fr))` }}
          >
            {seatRows.map(({ letter, list }) => (
              <React.Fragment key={letter}>
                <div className="row-lbl">{letter}</div>
                {list.map((s) => {
                  const localRes = status?.resources.find(
                    (rs) => rs.resource.showtime_id === selectedShowtimeId && rs.resource.seat_id === s.seat_id
                  );
                  const seatJob = Object.values(jobsMap).find(
                    (j) =>
                      ["QUEUED", "WAITING", "BLOCKED", "PROCESSING"].includes(j.status) &&
                      jobResources(j).some(
                        (r) => r.showtime_id === selectedShowtimeId && r.seat_id === s.seat_id
                      )
                  );
                  const optimisticMineSold = Object.values(jobsMap).some(
                    (j) =>
                      j.status === "SUCCESS" &&
                      ((j.tickets &&
                        j.tickets.some(
                          (t) => t.showtime_id === selectedShowtimeId && t.seat_id === s.seat_id
                        )) ||
                        (j.ticket?.showtime_id === selectedShowtimeId &&
                          j.ticket?.seat_id === s.seat_id))
                  );
                  const isDoubleBooked = s.status === "DOUBLE_BOOKED";
                  const isSold = s.status === "SOLD" || isDoubleBooked || optimisticMineSold;
                  const isMineSold =
                    !isDoubleBooked &&
                    ((s.status === "SOLD" && s.ticket?.booked_by_node === status?.node_id) ||
                      (s.status === "AVAILABLE" && optimisticMineSold));
                  const isSeatHeld = localRes?.state === "HELD" || seatJob?.status === "PROCESSING";
                  const isSeatWaiting = localRes?.state === "WANTED" || Boolean(seatJob);
                  const isPicked = selectedSeatIds.includes(s.seat_id);
                  const cls = isDoubleBooked
                    ? "double-booked"
                    : isSold
                    ? isMineSold
                      ? "sold-mine"
                      : "sold"
                    : isSeatHeld
                    ? "held"
                    : isSeatWaiting
                    ? "waiting"
                    : isPicked
                    ? "selected"
                    : "available";
                  const subText = isDoubleBooked
                    ? "TRÙNG!"
                    : isSold
                    ? isMineSold
                      ? "Bạn"
                      : `N${s.ticket?.booked_by_node ?? "?"}`
                    : isSeatHeld
                    ? status?.fault_mode === "RA_OFF"
                      ? "WRITE"
                      : "HELD"
                    : isSeatWaiting
                    ? seatJob?.status === "BLOCKED"
                      ? "BLOCK"
                      : `W ${seatJob?.replies_received ?? 0}/${seatJob?.replies_expected ?? status?.replies_expected ?? 3}`
                    : isPicked
                    ? "Đã chọn"
                    : "Trống";
                  return (
                    <button
                      type="button"
                      key={s.seat_id}
                      className={`seat ${cls}`}
                      disabled={isSold || isSeatHeld || isSeatWaiting}
                      onClick={() => {
                        setSelectedSeatIds((prev) =>
                          prev.includes(s.seat_id) ? prev.filter((id) => id !== s.seat_id) : [...prev, s.seat_id]
                        );
                      }}
                    >
                      {s.label}
                      <span className="seat-sub">{subText}</span>
                    </button>
                  );
                })}
              </React.Fragment>
            ))}
          </div>
          <div className="seat-legend">
            <span><i className="sw" style={{ background: light ? "#f8fafc" : "#1e293b", borderColor: "#94a3b8" }} />Trống</span>
            <span><i className="sw" style={{ background: "#2563eb", borderColor: "#7dd3fc" }} />Đang chọn</span>
            <span><i className="sw" style={{ background: "#d97706", borderColor: "#fde047" }} />Chờ CS (WANTED)</span>
            <span><i className="sw" style={{ background: "#16a34a", borderColor: "#86efac" }} />Giữ CS (HELD)</span>
            <span><i className="sw" style={{ background: "#7c3aed", borderColor: "#d8b4fe" }} />Vé của bạn</span>
            <span><i className="sw" style={{ background: "#dc2626", borderColor: "#fca5a5" }} />Máy khác đặt</span>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div className="card-title">Đặt vé &amp; Tiến trình Ricart–Agrawala (Độc lập từng ghế)</div>
            <span className={`pill mono ${statusPillMeta(job?.status)}`}>{job?.status ?? "IDLE"}</span>
          </div>

          <div style={{ display: "grid", gridTemplateColumns: "1.1fr 1fr 0.85fr", gap: 6 }}>
            <div>
              <label htmlFor="customer-name-input" style={{ fontSize: 9.5, color: "var(--muted)", fontWeight: 700, display: "block" }}>
                KHÁCH HÀNG
              </label>
              <input
                id="customer-name-input"
                className="input"
                maxLength={40}
                disabled={submitBusy}
                value={customerName}
                onChange={(e) => setCustomerName(e.target.value)}
              />
            </div>
            <div style={{ border: "1px solid var(--border)", borderRadius: 7, padding: "4px 8px", overflow: "hidden" }}>
              <div style={{ fontSize: 9.5, color: "var(--muted)", display: "flex", justifyContent: "space-between", gap: 4 }}>
                <span>Ghế chọn ({selectedSeats.length})</span>
                <span style={{ display: "inline-flex", gap: 6 }}>
                  <button
                    type="button"
                    style={{ background: "none", border: "none", padding: 0, cursor: "pointer", color: "var(--held)", fontSize: 9.5, fontWeight: 700 }}
                    onClick={() => {
                      const avail = seats.filter((s) => s.status === "AVAILABLE").map((s) => s.seat_id);
                      setSelectedSeatIds(avail);
                    }}
                  >
                    Chọn hết
                  </button>
                  {selectedSeats.length > 0 && (
                    <button
                      type="button"
                      style={{ background: "none", border: "none", padding: 0, cursor: "pointer", color: "var(--req)", fontSize: 9.5, fontWeight: 700 }}
                      onClick={() => setSelectedSeatIds([])}
                    >
                      Xóa
                    </button>
                  )}
                </span>
              </div>
              <div className="mono" style={{ fontWeight: 800, color: "var(--req)", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
                {selectedSeats.length > 0
                  ? selectedSeats.length > 8
                    ? `${selectedSeats.slice(0, 6).map((s) => s.label).join(", ")}... (${selectedSeats.length} ghế)`
                    : selectedSeats.map((s) => s.label).join(", ")
                  : "-"}
              </div>
            </div>
            <div style={{ border: "1px solid var(--border)", borderRadius: 7, padding: "4px 8px" }}>
              <div style={{ fontSize: 9.5, color: "var(--muted)" }}>Tổng tiền</div>
              <div className="mono" style={{ fontWeight: 800 }}>
                {activeShowtime ? fmtVnd(activeShowtime.price_vnd * Math.max(1, selectedSeats.length)) : "—"}
              </div>
            </div>
          </div>

          <div className="row-flex">
            <button
              type="button"
              className="btn primary"
              style={{ flex: 1 }}
              disabled={selectedSeats.length === 0 || Boolean(bookingBlockReason) || submitBusy}
              title={bookingBlockReason ?? "Gửi yêu cầu đặt vé"}
              onClick={submitBooking}
            >
              {bookingBlockReason
                ? `${bookingBlockReason}`
                : status?.fault_mode === "RA_OFF"
                ? `Đặt ${selectedSeats.length || 1} ghế trực tiếp (RA_OFF — 0 REQUEST)`
                : selectedSeats.length > 1
                ? `Đặt cụm ${selectedSeats.length} ghế nguyên tử (All-or-Nothing • ${status?.replies_expected ?? 3} Peer)`
                : `Xác nhận đặt vé (Gửi REQUEST tới ${status?.replies_expected ?? 3} Peer)`}
            </button>
            {isHeldNow && (
              <button type="button" className="btn success" onClick={releaseCs}>
                Commit &amp; Thoát CS
              </button>
            )}
          </div>

          {jobOrder.length > 0 && (
            <div className="job-strip mono">
              {jobOrder.slice(0, 10).map((jid) => {
                const rec = jobsMap[jid];
                if (!rec) return null;
                const lbl = formatJobSeats(rec, true);
                const fullLbl = formatJobSeats(rec, false);
                const active = job?.request_id === jid;
                const icon =
                  rec.status === "SUCCESS"
                    ? "[OK]"
                    : rec.status === "SEAT_TAKEN"
                    ? "[X]"
                    : rec.status === "PROCESSING"
                    ? "[CS]"
                    : rec.status === "BLOCKED"
                    ? "[BLK]"
                    : rec.status === "PARTITION_BLOCKED"
                    ? "[NET]"
                    : rec.status === "SYNCING"
                    ? "[SYNC]"
                    : rec.status === "FAILED"
                    ? "[ERR]"
                    : "[...]";
                const cls =
                  rec.status === "SUCCESS" || rec.status === "PROCESSING"
                    ? "success"
                    : rec.status === "SEAT_TAKEN" || rec.status === "FAILED" || rec.status === "PARTITION_BLOCKED"
                    ? "danger"
                    : "warn";
                return (
                  <button
                    type="button"
                    key={jid}
                    className={`btn ${active ? "primary" : cls}`}
                    style={{ padding: "2px 6px", fontSize: 10 }}
                    onClick={() => setFocusedJobId(jid)}
                    title={`Xem tiến trình RA của ${fullLbl} (${rec.status})`}
                  >
                    {icon} {lbl} ({rec.replies_received}/{rec.replies_expected})
                  </button>
                );
              })}
            </div>
          )}

          <div style={{ border: "1px solid var(--border)", borderRadius: 8, padding: 6 }}>
            <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, fontWeight: 700, marginBottom: 4, gap: 6 }}>
              <span>{renderJobHeadline(job)}</span>
              <span className="mono" style={{ flexShrink: 0 }}>
                {status?.fault_mode === "RA_OFF"
                  ? "RA_OFF (0/0)"
                  : `REPLY: ${job?.replies_received ?? 0} / ${job?.replies_expected ?? status?.replies_expected ?? 3}`}
              </span>
            </div>

            {status?.fault_mode !== "RA_OFF" && (() => {
              const st = job?.status;
              const s1 = !st ? "" : st === "QUEUED" ? "active" : "done";
              const s2 =
                st === "WAITING"
                  ? "active-warn"
                  : st === "BLOCKED"
                  ? status?.fault_mode === "STRICT_RA"
                    ? "active-err"
                    : "active-warn"
                  : st === "PROCESSING" || st === "SUCCESS" || st === "SEAT_TAKEN"
                  ? "done"
                  : "";
              const s3 =
                st === "PROCESSING"
                  ? "active"
                  : st === "SUCCESS" || st === "SEAT_TAKEN"
                  ? "done"
                  : "";
              const s4 = st === "SUCCESS" || st === "SEAT_TAKEN" ? "done" : "";
              return (
                <div className="ra-steps mono">
                  <div className={`ra-step ${s1}`} title="Phát REQUEST mang Lamport Timestamp tới tất cả Peer">
                    1. REQUEST{job?.request_ts != null ? ` (ts=${job.request_ts})` : ""}
                  </div>
                  <div className={`ra-step ${s2}`} title="Thu thập đủ REPLY từ mọi Peer đang hoạt động">
                    2. REPLY {job ? `${job.replies_received}/${job.replies_expected}` : `0/${status?.replies_expected ?? 3}`}
                  </div>
                  <div className={`ra-step ${s3}`} title="Vào vùng găng (HELD) & ghi giao dịch PostgreSQL">
                    3. CS HELD{job?.lease_remaining_ms != null ? ` ${(job.lease_remaining_ms / 1000).toFixed(1)}s` : ""}
                  </div>
                  <div className={`ra-step ${s4}`} title="Thoát CS và xả REPLY đã hoãn cho các Peer đang đợi">
                    4. EXIT &amp; Xả
                  </div>
                </div>
              );
            })()}

            <div className="progress-bg">
              <div
                className="progress-fill"
                style={{
                  width: `${
                    status?.fault_mode === "RA_OFF"
                      ? job?.status === "SUCCESS"
                        ? 100
                        : 0
                      : (job?.replies_expected ?? status?.replies_expected ?? 3) > 0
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
                const registered = Boolean(ph);
                const got = job?.received_peers.includes(p);
                const excl = ph ? !ph.in_active_members : false;
                const suspected = Boolean(ph?.suspected);
                const peerDeferredSeats = deferredEntries
                  .filter((d) => d.peerId === p)
                  .map((d) => d.seatLabel);
                const batchRes = job ? jobResources(job) : [];
                let repliedSeatCount = 0;
                if (job && batchRes.length > 1 && status) {
                  for (const br of batchRes) {
                    const rs = status.resources.find(
                      (x) =>
                        x.resource.showtime_id === br.showtime_id &&
                        x.resource.seat_id === br.seat_id &&
                        x.active_request_id === job.request_id
                    );
                    if (rs && !rs.pending_peers.includes(p)) {
                      repliedSeatCount += 1;
                    }
                  }
                }
                const cls = !registered
                  ? ""
                  : excl
                  ? "excl"
                  : got
                  ? "ok"
                  : suspected
                  ? "suspected"
                  : ph && !ph.reachable
                  ? "off"
                  : focusedPending && status?.fault_mode !== "RA_OFF"
                  ? "wait"
                  : "";
                const topRight = !registered
                  ? "—"
                  : excl
                  ? "LOẠI"
                  : suspected
                  ? "FD?"
                  : ph && !ph.reachable
                  ? "OFF"
                  : ph?.rtt_ms != null
                  ? `${ph.rtt_ms}ms`
                  : "OK";
                const subStatus = !registered
                  ? "Chưa vào cụm"
                  : excl
                  ? `Đã loại (Ep ${status?.epoch ?? "?"})`
                  : status?.fault_mode === "RA_OFF"
                  ? "Bỏ qua (RA_OFF)"
                  : got
                  ? batchRes.length > 1
                    ? `Đã REPLY (${batchRes.length}/${batchRes.length})`
                    : "Đã nhận REPLY"
                  : focusedPending
                  ? suspected
                    ? "Nghi sập (chờ FD)"
                    : ph && !ph.reachable
                    ? "Không trả REPLY"
                    : batchRes.length > 1
                    ? `Chờ REP (${repliedSeatCount}/${batchRes.length})`
                    : "Đang chờ REPLY..."
                  : ph && !ph.reachable
                  ? "Mất kết nối"
                  : "Sẵn sàng";
                return (
                  <div key={p} className={`peer-chip ${cls}`}>
                    <div className="peer-chip-top">
                      <span>N{p}</span>
                      <span style={{ fontSize: 8.8, opacity: 0.85 }}>{topRight}</span>
                    </div>
                    <div className="peer-chip-sub">{subStatus}</div>
                    {peerDeferredSeats.length > 0 && (
                      <div className="peer-chip-defer">
                        Hoãn: {peerDeferredSeats.join(",")}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>

            {deferredEntries.length > 0 && (
              <div className="defer-banner mono">
                Đang giữ CS — Hoãn REPLY của:{" "}
                {deferredEntries.map((d) => `N${d.peerId}(${d.seatLabel})`).join(", ")} (tự xả khi thoát CS)
              </div>
            )}
          </div>

          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 6, flexShrink: 0 }}>
            <div style={{ fontSize: 10, fontWeight: 800, color: "var(--muted)", textTransform: "uppercase" }}>
              Log RA / REPLY / FD cục bộ ({filteredLogs.length}/{status?.local_ra_logs.length ?? 0})
            </div>
            <div className="log-filters mono">
              {(
                [
                  ["ALL", "Tất cả"],
                  ["RA", "REQ/REP"],
                  ["CS", "CS & Vé"],
                  ["FD", "FD/Lỗi"]
                ] as const
              ).map(([k, lbl]) => (
                <button
                  key={k}
                  type="button"
                  className={`log-filter-btn ${logFilter === k ? "active" : ""}`}
                  onClick={() => setLogFilter(k)}
                >
                  {lbl}
                </button>
              ))}
            </div>
          </div>
          <div className="log-box mono">
            <div className="log-head">
              <span>+ms</span>
              <span>Clk</span>
              <span>Sự kiện</span>
              <span>Chi tiết</span>
            </div>
            {filteredLogs.map((l) => (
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
                        : ["SEAT_TAKEN", "DOUBLE_BOOKED", "FAULT_DEAD", "BLOCKED", "FENCING_REJ"].includes(l.kind)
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

          {status?.fault_mode === "STRICT_RA" && status.active_fault !== "DEAD" && !status.is_synced && (
            <div
              style={{
                border: "1.5px dashed var(--sold)",
                borderRadius: 8,
                padding: "6px 10px",
                background: "rgba(239,68,68,0.12)",
                flexShrink: 0
              }}
            >
              <div style={{ fontWeight: 800, color: "var(--sold)" }}>
                ĐANG TREO TÁI HÒA NHẬP TRONG RA THƯỜNG (Sync: NO)
              </div>
              <div style={{ fontSize: 11 }}>
                Máy đã thoát trạng thái DEAD (Fault: NONE) nhưng bị treo vì thuật toán Ricart–Agrawala nguyên bản (1981) không có giao thức Dynamic Re-join (JOIN/JOIN_ACK) và Heartbeat. Máy này không thể xin CS và các máy khác đang chờ REPLY vẫn treo vĩnh viễn. Bấm &apos;Reset cụm&apos; trên Monitor hoặc chuyển sang FD_LEASE để khôi phục.
              </div>
            </div>
          )}

          {job?.status === "BLOCKED" && (
            <div
              style={{
                border: `1.5px dashed ${status?.fault_mode === "STRICT_RA" ? "var(--sold)" : "var(--wanted)"}`,
                borderRadius: 8,
                padding: "6px 10px",
                background: status?.fault_mode === "STRICT_RA" ? "rgba(239,68,68,0.12)" : "rgba(245,158,11,0.12)",
                flexShrink: 0
              }}
            >
              <div style={{ fontWeight: 800, color: status?.fault_mode === "STRICT_RA" ? "var(--sold)" : "var(--wanted)" }}>
                {status?.fault_mode === "STRICT_RA"
                  ? "RA THƯỜNG (1981) ĐANG TREO CHỜ ĐỦ REPLY (STRICT_RA)"
                  : "RA NÂNG CAO (FD_LEASE) ĐANG CHỜ TỰ PHỤC HỒI"}
              </div>
              <div style={{ fontSize: 11 }}>
                {status?.fault_mode === "STRICT_RA"
                  ? "Thuật toán Ricart–Agrawala nguyên bản KHÔNG có Heartbeat FD, KHÔNG có Lease TTL và KHÔNG tự bỏ Node chết. Nếu 1 máy chết trong CS (HELD), các máy còn lại bắt buộc giữ WANTED an toàn đến khi bấm 'Reset cụm' trên Monitor (hoặc chuyển sang FD_LEASE)."
                  : "Heartbeat FD (1s) đang phát hiện Node chết → chờ hết CS Lease TTL → đồng thuận đa số ≥3/4 tăng Epoch loại máy chết và gửi lại REQUEST ở Epoch mới để tự mở khóa!"}
              </div>
            </div>
          )}
          {job?.status === "SUCCESS" && (job.ticket || (job.tickets && job.tickets.length > 0)) && (() => {
            const committed = job.tickets && job.tickets.length > 0 ? job.tickets : job.ticket ? [job.ticket] : [];
            const first = committed[0];
            const totalPrice = committed.reduce((acc, t) => acc + t.price_vnd, 0);
            const fullSeatList = committed.map((t) => t.seat_label).join(", ");
            const seatSummary =
              committed.length > 10
                ? `${committed.slice(0, 8).map((t) => t.seat_label).join(", ")}... (tổng ${committed.length} ghế)`
                : fullSeatList;
            const dblSeats = job.double_booked_seats ?? [];
            const takenPartial = job.taken_seats ?? [];
            const isDbl = dblSeats.length > 0;
            return (
              <div
                style={{
                  border: `1.5px dashed ${isDbl ? "#d946ef" : "var(--held)"}`,
                  borderRadius: 8,
                  padding: "6px 10px",
                  background: isDbl ? "rgba(217,70,239,0.16)" : "rgba(34,197,94,0.12)",
                  flexShrink: 0
                }}
              >
                <div style={{ display: "flex", justifyContent: "space-between", fontWeight: 800, color: isDbl ? "#e879f9" : "var(--held)" }}>
                  <span>
                    {isDbl
                      ? `CẢNH BÁO TRÙNG VÉ (DOUBLE BOOKING): ${dblSeats.join(", ")}`
                      : committed.length > 1
                      ? `CỤM ${committed.length} VÉ ĐIỆN TỬ`
                      : "VÉ ĐIỆN TỬ"}{" "}
                    — {first.ticket_id.slice(0, 8).toUpperCase()}
                  </span>
                  <span className="mono">{isDbl ? "RA_OFF COLLISION" : "PG COMMITTED"}</span>
                </div>
                <div style={{ fontSize: 11 }} title={fullSeatList}>
                  {ticketShowtime?.movie_title ?? `Suất #${first.showtime_id}`}
                  {ticketShowtime?.starts_at ? ` (${fmtStartTime(ticketShowtime.starts_at)})` : ""} • Ghế{" "}
                  <b>{seatSummary}</b> • {first.customer_name} •{" "}
                  <b>{fmtVnd(totalPrice)}</b>
                  {takenPartial.length > 0 && (
                    <span style={{ color: "var(--sold)", fontWeight: 700 }}>
                      {" "}• Ghế bị máy nhanh hơn lấy trước: {takenPartial.join(", ")}
                    </span>
                  )}
                </div>
              </div>
            );
          })()}
          {job?.status === "SEAT_TAKEN" && (
            <div style={{ border: "1.5px dashed var(--sold)", borderRadius: 8, padding: "6px 10px", background: "rgba(239,68,68,0.12)", flexShrink: 0 }}>
              <div style={{ fontWeight: 800, color: "var(--sold)" }}>
                {jobResources(job).length > 1
                  ? `TỪ CHỐI TOÀN BỘ CỤM ${jobResources(job).length} GHẾ (ALL-OR-NOTHING — 0 GHẾ ĐƯỢC ĐẶT)`
                  : "GHẾ ĐÃ BÁN (SEAT_TAKEN)"}
              </div>
              <div style={{ fontSize: 11 }}>
                {job.taken_seats && job.taken_seats.length > 0 ? (
                  <>
                    Ghế đã bị máy khác đặt trước:{" "}
                    <b className="mono" style={{ color: "var(--sold)" }}>
                      {job.taken_seats.join(", ")}
                    </b>
                    {jobResources(job).length > 1
                      ? " — Toàn bộ cụm đã được rollback (không giữ ghế lẻ). Hãy bỏ các ghế đã bán và đặt lại!"
                      : " — Máy khác đã vào CS trước và COMMIT ghế này. Hãy chọn ghế trống khác!"}
                  </>
                ) : (
                  "Máy khác đã vào CS trước và COMMIT ghế này. Hãy chọn ghế trống khác!"
                )}
              </div>
            </div>
          )}
          {job && ["FAILED", "PARTITION_BLOCKED", "SYNCING"].includes(job.status) && (
            <div style={{ border: "1.5px dashed var(--sold)", borderRadius: 8, padding: "6px 10px", background: "rgba(239,68,68,0.12)", flexShrink: 0 }}>
              <div style={{ fontWeight: 800, color: "var(--sold)" }}>
                {job.status === "PARTITION_BLOCKED"
                  ? "KHÓA AN TOÀN NHÁNH THIỂU SỐ (PARTITION_BLOCKED)"
                  : job.status === "SYNCING"
                  ? "ĐANG ĐỒNG BỘ DYNAMIC RE-JOIN (SYNCING)"
                  : "ĐẶT VÉ THẤT BẠI (FAILED)"}
              </div>
              <div className="mono" style={{ fontSize: 10.5 }}>
                Mã lỗi: <b>{job.error_code ?? job.status}</b> — Hãy kiểm tra kết nối / chế độ rồi thử lại an toàn.
              </div>
            </div>
          )}
        </div>
      </div>

      <div className="footer">
        <div className="footer-top mono" style={{ fontSize: 10.5 }}>
          <div>
            <b>Node {status?.node_id ?? "—"}</b> • Sync:{" "}
            <b style={{ color: status?.is_synced ? "var(--held)" : "var(--sold)" }}>
              {status?.is_synced ? "OK" : "NO"}
            </b>{" "}
            • Ep {status?.epoch ?? "—"}
          </div>
          <div>
            Clock: <b>{status?.clock ?? 0}</b> • Active: [{(status?.active_members ?? []).join(",")}]
          </div>
          <div>
            RA:{" "}
            {(() => {
              const activeRes = (status?.resources ?? []).filter((r) => r.state !== "RELEASED");
              if (activeRes.length === 0) return <b>RELEASED</b>;
              return activeRes.slice(0, 3).map((r, idx) => {
                const lbl = seatLabelById.get(r.resource.seat_id) ?? `#${r.resource.seat_id}`;
                const got = r.received_peers?.length ?? 0;
                const exp = status?.replies_expected ?? 3;
                return (
                  <React.Fragment key={`${r.resource.showtime_id}:${r.resource.seat_id}`}>
                    {idx > 0 ? " | " : ""}
                    <b>{lbl}:{r.state}</b>
                    {r.request_ts != null ? `(ts=${r.request_ts}, ${got}/${exp})` : ""}
                    {r.contention_detected ? " [TRÙNG]" : ""}
                    {r.deferred_peers.length > 0 ? ` Def:[${r.deferred_peers.map((p) => `N${p}`).join(",")}]` : ""}
                  </React.Fragment>
                );
              });
            })()}
            {footerResource?.lease_remaining_ms != null
              ? ` • Lease:${(footerResource.lease_remaining_ms / 1000).toFixed(1)}s`
              : ""}
          </div>
          <div>
            CS: <b>{status?.cs_mode ?? "AUTO"}</b> ({status ? (status.cs_hold_ms / 1000).toFixed(1) : "0"}s) • Fault:{" "}
            <b style={{ color: status?.active_fault === "NONE" ? "var(--held)" : "var(--sold)" }}>
              {status?.active_fault ?? "NONE"}
            </b>
          </div>
        </div>
        {status?.demo_fault_controls && (
          <div className="footer-bottom">
            <span style={{ fontWeight: 800, fontSize: 11 }}>
              Giả lập sự cố trên Node {status.node_id}:
            </span>
            <div className="row-flex">
              <button
                type="button"
                className={`btn ${status.active_fault === "NONE" ? "success" : ""}`}
                disabled={status.active_fault === "NONE"}
                onClick={() => triggerFault("NONE", false)}
                title="Tắt sự cố lag/mất gói/tách mạng không xóa RAM"
              >
                Bình thường
              </button>
              <button
                type="button"
                className={`btn ${status.active_fault === "DEAD" ? "primary" : "danger"}`}
                style={status.active_fault === "DEAD" ? { background: "#b91c1c", borderColor: "#f87171" } : undefined}
                onClick={() => triggerFault("DEAD")}
              >
                DEAD
              </button>
              <button
                type="button"
                className={`btn ${status.active_fault === "LAG_TIMEOUT" ? "primary" : "warn"}`}
                style={status.active_fault === "LAG_TIMEOUT" ? { background: "#b45309", borderColor: "#fbbf24" } : undefined}
                onClick={() => triggerFault("LAG_TIMEOUT")}
              >
                Lag / Timeout
              </button>
              <button
                type="button"
                className={`btn ${status.active_fault === "PACKET_LOSS" ? "primary" : "warn"}`}
                style={status.active_fault === "PACKET_LOSS" ? { background: "#b45309", borderColor: "#fbbf24" } : undefined}
                onClick={() => triggerFault("PACKET_LOSS")}
              >
                Mất gói (50%)
              </button>
              <button
                type="button"
                className={`btn ${status.active_fault === "PARTITION" ? "primary" : "warn"}`}
                style={status.active_fault === "PARTITION" ? { background: "#b45309", borderColor: "#fbbf24" } : undefined}
                onClick={() => triggerFault("PARTITION")}
              >
                Tách mạng (3-1)
              </button>
              <button
                type="button"
                className="btn success"
                disabled={
                  status.active_fault === "NONE" &&
                  status.is_synced &&
                  status.active_members.includes(status.node_id)
                }
                onClick={() => triggerFault("NONE", true)}
                title={
                  status.fault_mode === "STRICT_RA"
                    ? "Thử tái hòa nhập sau khi DEAD trong RA thường (thoát DEAD nhưng vẫn treo Sync: NO vì RA 1981 không có JOIN/JOIN_ACK)"
                    : "Chạy giao thức Dynamic Re-join 4 bước để đồng bộ Clock & Epoch vào lại cụm"
                }
              >
                Tái gia nhập (Re-join)
              </button>
            </div>
          </div>
        )}
      </div>

      {connectModalOpen && (
        <div className="modal-backdrop" onClick={() => setConnectModalOpen(false)}>
          <div
            className="modal"
            style={{ width: 470 }}
            role="dialog"
            aria-modal="true"
            aria-labelledby="connect-modal-title"
            onClick={(e) => e.stopPropagation()}
          >
            <div id="connect-modal-title" style={{ fontWeight: 800, fontSize: 15 }}>
              Kết nối máy này vào cụm 5 Laptop LAN
            </div>
            <div style={{ fontSize: 11.5, color: "var(--muted)", lineHeight: 1.45 }}>
              Nhập <b>IP Laptop 5 (Monitor)</b> để kiểm tra slot trống, đặt tên định danh máy và chọn <b>Node 1–4</b> chưa có người dùng.
            </div>
            <div>
              <label htmlFor="monitor-ip-input" style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, marginBottom: 4, display: "block" }}>
                1. Địa chỉ IP của Laptop 5 (Monitor — cổng 8090):
              </label>
              <div className="row-flex" style={{ gap: 6 }}>
                <input
                  id="monitor-ip-input"
                  className="input mono"
                  style={{ flex: 1 }}
                  placeholder="Nhập IP Laptop 5, ví dụ: 192.168.1.170:8090"
                  value={draftMonitorIp}
                  onChange={(e) => setDraftMonitorIp(e.target.value)}
                  onBlur={() => probeMonitorSlots(draftMonitorIp, !status?.cluster_connected, status?.registered_url)}
                  onKeyDown={(e) => e.key === "Enter" && !connectBusy && submitClusterConnect(false)}
                />
                <button
                  type="button"
                  className="btn"
                  disabled={probeBusy || !draftMonitorIp.trim()}
                  onClick={() => probeMonitorSlots(draftMonitorIp, !status?.cluster_connected, status?.registered_url)}
                  title="Kiểm tra các Node 1–4 nào đã có người chọn trên Monitor"
                >
                  {probeBusy ? "Đang dò..." : "Kiểm tra"}
                </button>
              </div>
              {probeError && (
                <div className="pill pill-sold" style={{ marginTop: 6, borderRadius: 6, padding: "4px 8px", whiteSpace: "normal" }}>
                  Lỗi: {probeError}
                </div>
              )}
            </div>
            <div>
              <div style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, marginBottom: 4 }}>
                2. Chọn vai trò Node của máy này {probeInfo ? `(Run: ${probeInfo.run_id})` : "(chưa probe Monitor)"}:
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
                      type="button"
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
                          {!probeInfo ? "Chưa kiểm tra" : isSelf ? "Máy này" : takenByOther ? "Đã dùng" : "Trống"}
                        </span>
                      </div>
                      <div className="mono" style={{ fontSize: 9.5, opacity: 0.85 }}>
                        {!probeInfo
                          ? "Bấm 'Kiểm tra' để xem slot"
                          : ownerUrl
                          ? `${ownerLabel || `N${id}`} (${shortHost})`
                          : "Sẵn sàng chọn"}
                      </div>
                    </button>
                  );
                })}
              </div>
            </div>
            <div>
              <label htmlFor="node-label-input" style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, marginBottom: 4, display: "block" }}>
                3. Tên định danh máy / người dùng (hiển thị trên Monitor &amp; vé):
              </label>
              <input
                id="node-label-input"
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
                Lỗi: {connectError}
              </div>
            )}
            <div className="row-flex" style={{ justifyContent: "flex-end", marginTop: 4 }}>
              <button type="button" className="btn" onClick={() => setConnectModalOpen(false)}>
                Đóng
              </button>
              <button type="button" className="btn primary" disabled={connectBusy} onClick={() => submitClusterConnect(false)}>
                {connectBusy ? "Đang kết nối..." : `Kết nối làm Node ${draftNodeId}`}
              </button>
            </div>
          </div>
        </div>
      )}

      {csModalOpen && (
        <div className="modal-backdrop" onClick={() => setCsModalOpen(false)}>
          <div
            className="modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="cs-modal-title"
            onClick={(e) => e.stopPropagation()}
          >
            <div id="cs-modal-title" style={{ fontWeight: 800, fontSize: 14 }}>
              Cấu hình CS cục bộ (Node {status?.node_id})
            </div>
            <div className="row-flex">
              <button
                type="button"
                className={`btn ${draftCsMode === "AUTO" ? "primary" : ""}`}
                onClick={() => setDraftCsMode("AUTO")}
              >
                Tự động (AUTO)
              </button>
              <button
                type="button"
                className={`btn ${draftCsMode === "MANUAL_HOLD" ? "success" : ""}`}
                onClick={() => setDraftCsMode("MANUAL_HOLD")}
              >
                Giữ tay (MANUAL_HOLD)
              </button>
            </div>
            <div>
              <label htmlFor="cs-hold-input" style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, display: "block" }}>
                Thời gian giữ CS (giây — 0s đến 60s)
              </label>
              <input
                id="cs-hold-input"
                className="input mono"
                type="number"
                min="0"
                max="60"
                step="0.1"
                value={draftHoldSec}
                onChange={(e) => setDraftHoldSec(e.target.value)}
              />
            </div>
            <div>
              <label htmlFor="cs-lease-input" style={{ fontSize: 10.5, color: "var(--muted)", fontWeight: 700, display: "block" }}>
                CS Lease TTL (giây — 0.5s đến 60s, FD_LEASE)
              </label>
              <input
                id="cs-lease-input"
                className="input mono"
                type="number"
                min="0.5"
                max="60"
                step="0.5"
                value={draftLeaseSec}
                onChange={(e) => setDraftLeaseSec(e.target.value)}
              />
            </div>
            <div className="row-flex" style={{ justifyContent: "flex-end" }}>
              <button type="button" className="btn" onClick={() => setCsModalOpen(false)}>Đóng</button>
              <button type="button" className="btn primary" onClick={saveCsConfig}>Áp dụng</button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
