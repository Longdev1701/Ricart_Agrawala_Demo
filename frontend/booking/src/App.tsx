import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AlertCircle,
  AlertOctagon,
  AlertTriangle,
  Ban,
  Check,
  CheckCircle2,
  Clapperboard,
  Clock,
  FaultIcon,
  HeartPulse,
  JobStatusIcon,
  Loader2,
  Lock,
  ModeIcon,
  Moon,
  OctagonAlert,
  Plug,
  RefreshCw,
  Search,
  ShieldOff,
  SlidersHorizontal,
  Sun,
  Ticket,
  Unlock,
  Unplug,
  Wifi,
  X,
  XCircle
} from "./components/Icons";
import type {
  ApiErrorResponse,
  BookingJobRecord,
  ClusterConnectResponse,
  CreateBookingAccepted,
  CsMode,
  ExtensionJobEventDetail,
  FaultKind,
  JobStatus,
  MonitorProbeInfo,
  MovieDto,
  NodeFaultResponse,
  NodeStatusDto,
  ResourceStatusDto,
  SeatDto,
  ShowtimeDto
} from "./types";

const THEME_STORAGE_KEY = "dc_theme";
const JOB_STORAGE_KEY = "dc_active_request_id";
const MAX_JOB_HISTORY = 20;
const TERMINAL_JOB_STATUSES: JobStatus[] = [
  "SUCCESS",
  "SEAT_TAKEN",
  "FAILED",
  "PARTITION_BLOCKED",
  "SYNCING"
];

type LogFilterKind = "ALL" | "RA" | "CS" | "FD" | "SYS";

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

function arraysEqual<T>(a: readonly T[] | undefined, b: readonly T[] | undefined): boolean {
  const la = a?.length ?? 0;
  const lb = b?.length ?? 0;
  if (la !== lb) return false;
  if (!a || !b) return true;
  for (let i = 0; i < la; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function isJobRecordEqual(a: BookingJobRecord | undefined, b: BookingJobRecord): boolean {
  if (!a) return false;
  if (a === b) return true;
  return (
    a.request_id === b.request_id &&
    a.resource.showtime_id === b.resource.showtime_id &&
    a.resource.seat_id === b.resource.seat_id &&
    (a.resources?.length ?? 0) === (b.resources?.length ?? 0) &&
    a.customer_name === b.customer_name &&
    a.status === b.status &&
    a.epoch === b.epoch &&
    (a.request_ts ?? null) === (b.request_ts ?? null) &&
    a.replies_received === b.replies_received &&
    a.replies_expected === b.replies_expected &&
    (a.fencing_token ?? null) === (b.fencing_token ?? null) &&
    (a.lease_remaining_ms ?? null) === (b.lease_remaining_ms ?? null) &&
    (a.error_code ?? null) === (b.error_code ?? null) &&
    (a.updated_at ?? "") === (b.updated_at ?? "") &&
    (a.ticket?.ticket_id ?? null) === (b.ticket?.ticket_id ?? null) &&
    (a.tickets?.length ?? 0) === (b.tickets?.length ?? 0) &&
    arraysEqual(a.received_peers, b.received_peers) &&
    arraysEqual(a.pending_peers, b.pending_peers) &&
    arraysEqual(a.taken_seats, b.taken_seats) &&
    arraysEqual(a.double_booked_seats, b.double_booked_seats)
  );
}

function isSeatListEqual(a: SeatDto[], b: SeatDto[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    const sa = a[i];
    const sb = b[i];
    if (
      sa.seat_id !== sb.seat_id ||
      sa.status !== sb.status ||
      sa.label !== sb.label ||
      (sa.ticket?.ticket_id ?? null) !== (sb.ticket?.ticket_id ?? null) ||
      (sa.ticket?.booked_by_node ?? null) !== (sb.ticket?.booked_by_node ?? null)
    ) {
      return false;
    }
  }
  return true;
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
  const [light, setLight] = useState<boolean>(() => localStorage.getItem(THEME_STORAGE_KEY) !== "dark");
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
  const [hideFinishedCard, setHideFinishedCard] = useState(false);
  const [submitBusy, setSubmitBusy] = useState(false);
  const [logFilter, setLogFilter] = useState<LogFilterKind>("ALL");

  const [csModalOpen, setCsModalOpen] = useState(false);
  const [draftCsMode, setDraftCsMode] = useState<CsMode>("AUTO");
  const [draftHoldSec, setDraftHoldSec] = useState("0");
  const [draftLeaseSec, setDraftLeaseSec] = useState("5");

  const [connectModalOpen, setConnectModalOpen] = useState(false);
  const autoPromptedRef = useRef(false);
  const [draftNodeId, setDraftNodeId] = useState<number>(1);
  const [draftNodeLabel, setDraftNodeLabel] = useState<string>(
    () => localStorage.getItem("dc_node_label") || ""
  );
  const [draftMonitorIp, setDraftMonitorIp] = useState<string>(
    () => localStorage.getItem("dc_monitor_url") || ""
  );
  const [probeInfo, setProbeInfo] = useState<MonitorProbeInfo | null>(null);
  const [probeError, setProbeError] = useState<string | null>(null);
  const [probeBusy, setProbeBusy] = useState(false);
  const [connectBusy, setConnectBusy] = useState(false);
  const [connectError, setConnectError] = useState<string | null>(null);
  const [connectSlotTaken, setConnectSlotTaken] = useState(false);

  const lastRunIdRef = useRef<string | null>(null);
  const wasConnectedRef = useRef(false);
  const statusRef = useRef<NodeStatusDto | null>(null);
  statusRef.current = status;
  const selectedShowtimeIdRef = useRef<number | null>(null);
  selectedShowtimeIdRef.current = selectedShowtimeId;
  // Bug #D10: Only allow F5 restore showtime-sync if localStorage actually had a saved job on mount!
  const restoredJobSyncedRef = useRef(!localStorage.getItem(JOB_STORAGE_KEY));
  const retryIdempotencyKeysRef = useRef<Map<string, string>>(new Map());
  const submittingJobIdsRef = useRef<Set<string>>(new Set());
  const graceNotFoundUntilRef = useRef<Map<string, number>>(new Map());
  const timeoutVerifyMissesRef = useRef<Map<string, number>>(new Map());
  const jobsMapRef = useRef<Record<string, BookingJobRecord>>({});
  jobsMapRef.current = jobsMap;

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
        const err: ApiErrorResponse = await r.json().catch(() => ({}));
        setProbeInfo(null);
        setProbeError(err.error || `Monitor phản hồi lỗi HTTP ${r.status}`);
      }
    } catch {
      setProbeInfo(null);
      setProbeError(`Không thể kết nối tới Monitor (${trimmed}) — kiểm tra địa chỉ IP hoặc cấu hình Firewall cổng 8090`);
    } finally {
      setProbeBusy(false);
    }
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

  // Escape key closes open modals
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

  // Bug #D1: Keep jobsMap strictly pruned to the 20-item jobOrder cap so memory never leaks
  useEffect(() => {
    const keep = new Set(jobOrder);
    setJobsMap((prev) => {
      const keys = Object.keys(prev);
      if (keys.every((k) => keep.has(k))) return prev;
      const next: Record<string, BookingJobRecord> = {};
      for (const k of keys) {
        if (keep.has(k)) next[k] = prev[k];
      }
      return next;
    });
  }, [jobOrder]);

  // Bug #D11: Register DIRECT_API jobs dispatched by extension/content.js live without F5
  useEffect(() => {
    const onExtensionJob = (ev: Event) => {
      const custom = ev as CustomEvent<ExtensionJobEventDetail | null>;
      const detail = custom?.detail;
      const reqId = (detail?.requestId || detail?.request_id || "").trim();
      if (!reqId) return;

      const stId = detail?.showtimeId ?? detail?.showtime_id ?? selectedShowtimeIdRef.current ?? 0;
      const rawSeatIds = detail?.seatIds ?? detail?.seat_ids ?? [];
      const resources =
        detail?.resources && detail.resources.length > 0
          ? detail.resources
          : rawSeatIds.length > 0
          ? rawSeatIds.map((sid) => ({ showtime_id: stId, seat_id: sid }))
          : [{ showtime_id: stId, seat_id: 0 }];
      const curStatus = statusRef.current;
      const isRaOff = curStatus?.fault_mode === "RA_OFF";
      const cust =
        detail?.customerName ||
        detail?.customer_name ||
        curStatus?.node_label ||
        `Guest N${curStatus?.node_id ?? 1}`;

      localStorage.setItem(JOB_STORAGE_KEY, reqId);
      restoredJobSyncedRef.current = true;
      graceNotFoundUntilRef.current.set(reqId, Date.now() + 2500);
      setHideFinishedCard(false);
      setJobsMap((prev) => {
        if (prev[reqId]) return prev;
        return {
          ...prev,
          [reqId]: {
            request_id: reqId,
            resource: resources[0],
            resources,
            customer_name: cust,
            status: isRaOff ? "PROCESSING" : "QUEUED",
            epoch: curStatus?.epoch ?? 1,
            request_ts: null,
            replies_received: 0,
            replies_expected: isRaOff ? 0 : curStatus?.replies_expected ?? 3,
            received_peers: [],
            pending_peers: isRaOff
              ? []
              : (curStatus?.active_members ?? []).filter((id) => id !== curStatus?.node_id),
            tickets: [],
            taken_seats: []
          }
        };
      });
      setJobOrder((prev) => [reqId, ...prev.filter((id) => id !== reqId)].slice(0, MAX_JOB_HISTORY));
      setFocusedJobId(reqId);
    };

    window.addEventListener("dc-extension-job", onExtensionJob);
    return () => window.removeEventListener("dc-extension-job", onExtensionJob);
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
        setSeats((prev) => (isSeatListEqual(prev, list) ? prev : list));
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
          setConnectSlotTaken(false);
          setConnectModalOpen(true);
          const savedIp = localStorage.getItem("dc_monitor_url");
          if (savedIp) {
            probeMonitorSlots(savedIp, true, d.registered_url);
          }
        }

        if (d.cluster_connected && !wasConnectedRef.current) {
          wasConnectedRef.current = true;
          fetchCatalog();
          fetchSeats(selectedShowtimeIdRef.current);
        } else if (!d.cluster_connected) {
          wasConnectedRef.current = false;
        }

        setCustomerName((prev) => (/^Guest N[1-4]$/.test(prev) ? `Guest N${d.node_id}` : prev));

        if (lastRunIdRef.current && lastRunIdRef.current !== d.run_id) {
          localStorage.removeItem(JOB_STORAGE_KEY);
          restoredJobSyncedRef.current = true;
          retryIdempotencyKeysRef.current.clear();
          submittingJobIdsRef.current.clear();
          graceNotFoundUntilRef.current.clear();
          timeoutVerifyMissesRef.current.clear();
          setJobsMap({});
          setJobOrder([]);
          setFocusedJobId(null);
          setHideFinishedCard(false);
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

  // Sequential status polling (450ms, zero overlap)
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

  // Sequential seat polling with AbortController on showtime change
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

  // Bug #D1: Compute primitive pendingKey so useEffect does NOT restart & spin at 0ms on every setJobsMap!
  const pendingJobIds = useMemo(
    () =>
      jobOrder.filter((id) => {
        const j = jobsMap[id];
        return !j || !TERMINAL_JOB_STATUSES.includes(j.status);
      }),
    [jobOrder, jobsMap]
  );
  const pendingKey = pendingJobIds.join(",");

  useEffect(() => {
    if (!pendingKey) return;
    const idsToPoll = pendingKey.split(",");
    let alive = true;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const ctrl = new AbortController();

    const pollAll = async () => {
      let anyTerminal = false;
      const updates: Record<string, BookingJobRecord> = {};
      const notFound: string[] = [];

      await Promise.all(
        idsToPoll.map(async (id) => {
          try {
            const r = await fetchWithTimeout(`/api/booking-requests/${id}`, {}, 3000, ctrl.signal);
            if (r.status === 404) {
              // Avoid dropping brand-new jobs whose POST /api/bookings is still in-flight or just dispatched
              const graceUntil = graceNotFoundUntilRef.current.get(id) ?? 0;
              if (submittingJobIdsRef.current.has(id) || Date.now() < graceUntil) {
                return;
              }
              const cur = jobsMapRef.current[id];
              if (cur && cur.error_code === "CLIENT_TIMEOUT_VERIFYING") {
                const misses = (timeoutVerifyMissesRef.current.get(id) ?? 0) + 1;
                timeoutVerifyMissesRef.current.set(id, misses);
                if (misses < 4) return;
                timeoutVerifyMissesRef.current.delete(id);
                updates[id] = { ...cur, status: "FAILED", error_code: "REQUEST_TIMEOUT" };
                anyTerminal = true;
                return;
              }
              notFound.push(id);
              return;
            }
            if (r.ok) {
              graceNotFoundUntilRef.current.delete(id);
              timeoutVerifyMissesRef.current.delete(id);
              const rec: BookingJobRecord = await r.json();
              updates[id] = rec;
              if (TERMINAL_JOB_STATUSES.includes(rec.status)) {
                anyTerminal = true;
                restoredJobSyncedRef.current = true;
              } else if (!restoredJobSyncedRef.current) {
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
          let changed = false;
          for (const [id, rec] of Object.entries(updates)) {
            if (!isJobRecordEqual(prev[id], rec)) {
              changed = true;
              break;
            }
          }
          if (!changed) {
            for (const nf of notFound) {
              if (nf in prev) {
                changed = true;
                break;
              }
            }
          }
          if (!changed) return prev;
          const next = { ...prev, ...updates };
          for (const nf of notFound) delete next[nf];
          return next;
        });

        if (notFound.length > 0) {
          restoredJobSyncedRef.current = true;
          setJobOrder((prev) => {
            const next = prev.filter((id) => !notFound.includes(id));
            return next.length === prev.length ? prev : next;
          });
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
  }, [pendingKey, fetchSeats, fetchStatus]);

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

  const jobResources = useCallback((j: BookingJobRecord) => {
    return j.resources && j.resources.length > 0 ? j.resources : [j.resource];
  }, []);

  // Single source of truth for per-seat RA/job/booking state (used by grid, "Chọn hết", and selection cleanup)
  const seatMetaById = useMemo(() => {
    const map = new Map<
      number,
      {
        localRes?: ResourceStatusDto;
        seatJob?: BookingJobRecord;
        optimisticMineSold: boolean;
        isDoubleBooked: boolean;
        isSold: boolean;
        isMineSold: boolean;
        isSeatHeld: boolean;
        isSeatWaiting: boolean;
        bookable: boolean;
      }
    >();
    const allJobs = Object.values(jobsMap);
    for (const s of seats) {
      const localRes = status?.resources.find(
        (rs) => rs.resource.showtime_id === selectedShowtimeId && rs.resource.seat_id === s.seat_id
      );
      const seatJob = allJobs.find(
        (j) =>
          ["QUEUED", "WAITING", "BLOCKED", "PROCESSING"].includes(j.status) &&
          jobResources(j).some((r) => r.showtime_id === selectedShowtimeId && r.seat_id === s.seat_id)
      );
      const optimisticMineSold = allJobs.some(
        (j) =>
          j.status === "SUCCESS" &&
          ((j.tickets && j.tickets.some((t) => t.showtime_id === selectedShowtimeId && t.seat_id === s.seat_id)) ||
            (j.ticket?.showtime_id === selectedShowtimeId && j.ticket?.seat_id === s.seat_id))
      );
      const isDoubleBooked = s.status === "DOUBLE_BOOKED";
      const isSold = s.status === "SOLD" || isDoubleBooked || optimisticMineSold;
      const isMineSold =
        !isDoubleBooked &&
        ((s.status === "SOLD" && s.ticket?.booked_by_node === status?.node_id) ||
          (s.status === "AVAILABLE" && optimisticMineSold));
      const isSeatHeld = localRes?.state === "HELD" || seatJob?.status === "PROCESSING";
      const isSeatWaiting = localRes?.state === "WANTED" || Boolean(seatJob);
      const bookable = !isSold && !isSeatHeld && !isSeatWaiting;
      map.set(s.seat_id, {
        localRes,
        seatJob,
        optimisticMineSold,
        isDoubleBooked,
        isSold,
        isMineSold,
        isSeatHeld,
        isSeatWaiting,
        bookable
      });
    }
    return map;
  }, [seats, status?.resources, status?.node_id, jobsMap, selectedShowtimeId, jobResources]);

  // Dynamic seat rows & column count from DB data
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

  // Bug #D10: Remove unavailable seats from selection, returning prev unchanged if identical
  useEffect(() => {
    setSelectedSeatIds((prev) => {
      if (prev.length === 0) return prev;
      const next = prev.filter((id) => Boolean(seatMetaById.get(id)?.bookable));
      if (next.length === prev.length && next.every((id, idx) => id === prev[idx])) {
        return prev;
      }
      return next;
    });
  }, [seatMetaById]);

  const selectedSeats = useMemo(
    () => seats.filter((s) => selectedSeatIds.includes(s.seat_id)),
    [seats, selectedSeatIds]
  );

  // Bug #D10: Clear finished ticket cards when switching showtimes while preserving active pending jobs
  const job = useMemo(() => {
    if (focusedJobId) {
      return jobsMap[focusedJobId] ?? null;
    }
    const latest = jobOrder[0] ? jobsMap[jobOrder[0]] ?? null : null;
    if (!latest) return null;
    const isPending = !TERMINAL_JOB_STATUSES.includes(latest.status);
    if (isPending) return latest;
    if (hideFinishedCard) {
      const anyActive = jobOrder
        .map((id) => jobsMap[id])
        .find((j) => j && !TERMINAL_JOB_STATUSES.includes(j.status));
      return anyActive ?? null;
    }
    if (selectedShowtimeId != null && latest.resource.showtime_id !== selectedShowtimeId) {
      return null;
    }
    return latest;
  }, [focusedJobId, hideFinishedCard, jobsMap, jobOrder, selectedShowtimeId]);

  const focusedPending = Boolean(
    job && ["QUEUED", "WAITING", "BLOCKED", "PROCESSING"].includes(job.status)
  );
  const isHeldNow = Boolean(
    status?.demo_fault_controls &&
      status?.fault_mode !== "RA_OFF" &&
      status?.resources.some((r) => r.state === "HELD")
  );

  const bookingBlockReason = useMemo(() => {
    if (!status) return "Đang kết nối Booking Node...";
    if (!status.cluster_connected) return "Chưa kết nối cụm LAN Monitor";
    if (status.active_fault === "DEAD") return "Node đang ở trạng thái DEAD";
    if (status.fault_mode === "STRICT_RA" && !status.is_synced) {
      return "Bế tắc tái gia nhập (STRICT_RA · Sync: NO) — cần Reset cụm hoặc chuyển sang FD_LEASE";
    }
    if (status.fault_mode !== "RA_OFF" && !status.is_synced) return "Đang đồng bộ Dynamic Re-join (is_synced=false)";
    if (status.fault_mode === "STRICT_RA" && status.active_members.length < 2) {
      return `STRICT_RA yêu cầu tối thiểu 2 Node kết nối (hiện có ${status.active_members.length})`;
    }
    if (status.fault_mode === "FD_LEASE" && status.active_members.length < 3) {
      return "Phân vùng thiểu số (< 3/4) — tạm khóa an toàn (PARTITION_BLOCKED)";
    }
    return null;
  }, [status]);

  const formatJobSeats = useCallback(
    (j: BookingJobRecord, compact = false) => {
      const ticketLabelBySeat = new Map<number, string>();
      if (j.ticket) ticketLabelBySeat.set(j.ticket.seat_id, j.ticket.seat_label);
      if (j.tickets) {
        for (const t of j.tickets) ticketLabelBySeat.set(t.seat_id, t.seat_label);
      }
      const list = jobResources(j).map(
        (r) =>
          ticketLabelBySeat.get(r.seat_id) ??
          (r.showtime_id === selectedShowtimeId ? seatLabelById.get(r.seat_id) : undefined) ??
          seatLabelById.get(r.seat_id) ??
          `#${r.seat_id}`
      );
      if (compact && list.length > 3) {
        return `${list.slice(0, 2).join(", ")}… (${list.length})`;
      }
      return list.join(", ");
    },
    [jobResources, seatLabelById, selectedShowtimeId]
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

    restoredJobSyncedRef.current = true;
    submittingJobIdsRef.current.add(cid);
    setHideFinishedCard(false);
    setJobsMap((prev) => ({ ...prev, [cid]: optimisticJob }));
    setJobOrder((prev) => [cid, ...prev.filter((id) => id !== cid)].slice(0, MAX_JOB_HISTORY));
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
        const data: CreateBookingAccepted = await res.json();
        const finalId = data.request_id || cid;
        localStorage.setItem(JOB_STORAGE_KEY, finalId);
        retryIdempotencyKeysRef.current.delete(idemKey);
        // Bug #D11: Reconcile jobsMap/jobOrder/focusedJobId if server returned a different request_id
        if (finalId !== cid) {
          setJobsMap((prev) => {
            const existing = prev[cid] ?? optimisticJob;
            const next = { ...prev };
            delete next[cid];
            next[finalId] = {
              ...existing,
              request_id: finalId,
              status: data.status ?? existing.status,
              resource: data.resource ?? existing.resource,
              resources: data.resources && data.resources.length > 0 ? data.resources : existing.resources
            };
            return next;
          });
          setJobOrder((prev) => [finalId, ...prev.filter((id) => id !== cid && id !== finalId)].slice(0, MAX_JOB_HISTORY));
          setFocusedJobId((prev) => (prev === cid ? finalId : prev));
        }
      } else {
        const err: ApiErrorResponse = await res.json().catch(() => ({ error: `HTTP_${res.status}` }));
        const code = err.error || `HTTP_${res.status}`;
        const failStatus: JobStatus =
          code === "PARTITION_BLOCKED_MINORITY"
            ? "PARTITION_BLOCKED"
            : code === "NODE_SYNCING_REJOIN"
            ? "SYNCING"
            : "FAILED";
        setActionNotice({ kind: "err", text: `Lỗi gửi yêu cầu đặt cụm (${toBook.map((s) => s.label).join(", ")}): ${code}` });
        setJobsMap((prev) => {
          const cur = prev[cid] ?? optimisticJob;
          return {
            ...prev,
            [cid]: { ...cur, status: failStatus, error_code: code }
          };
        });
      }
    } catch (e) {
      const isTimeout = (e as Error)?.name === "AbortError";
      if (isTimeout) {
        // Bug #D11: Keep job non-terminal (QUEUED) so 200ms poller verifies GET /api/booking-requests/${cid}
        setActionNotice({
          kind: "err",
          text: "Quá thời gian phản hồi POST /api/bookings (6s) — trình duyệt đang xác minh trạng thái job với Booking Node..."
        });
        setJobsMap((prev) => {
          const cur = prev[cid] ?? optimisticJob;
          if (TERMINAL_JOB_STATUSES.includes(cur.status)) return prev;
          return {
            ...prev,
            [cid]: {
              ...cur,
              status: cur.status === "PROCESSING" ? "PROCESSING" : "QUEUED",
              error_code: "CLIENT_TIMEOUT_VERIFYING"
            }
          };
        });
      } else {
        setActionNotice({ kind: "err", text: "Lỗi mạng khi gửi yêu cầu: NETWORK_ERROR" });
        setJobsMap((prev) => {
          const cur = prev[cid] ?? optimisticJob;
          return {
            ...prev,
            [cid]: { ...cur, status: "FAILED", error_code: "NETWORK_ERROR" }
          };
        });
      }
    } finally {
      submittingJobIdsRef.current.delete(cid);
      setSubmitBusy(false);
    }
  }

  async function triggerFault(fault: FaultKind, triggerRejoin = false) {
    if (!status) return;
    setActionNotice(null);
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
        const err: ApiErrorResponse = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
        setActionNotice({ kind: "err", text: `Không thể đổi sự cố: ${err.error ?? `HTTP ${res.status}`}` });
      } else {
        const body: Partial<NodeFaultResponse> = await res.json().catch(() => ({}));
        if (body.rejoin_hung_strict_ra) {
          setActionNotice({
            kind: "err",
            text: "Đã thoát trạng thái DEAD nhưng phát sinh bế tắc tái gia nhập (Sync: NO): thuật toán Ricart–Agrawala nguyên bản (1981) không hỗ trợ giao thức JOIN/JOIN_ACK nên nút không thể tự đồng bộ và các nút đang chờ REPLY tiếp tục bị chặn. Thực hiện 'Reset cụm' trên Monitor hoặc chuyển sang FD_LEASE."
          });
        } else {
          setActionNotice({
            kind: "ok",
            text:
              fault === "NONE"
                ? triggerRejoin
                  ? "Đã vô hiệu hóa sự cố và kích hoạt giao thức Dynamic Re-join"
                  : "Đã khôi phục trạng thái vận hành bình thường"
                : `Đã kích hoạt mô phỏng sự cố: ${fault}`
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
        const err: ApiErrorResponse = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
        setActionNotice({ kind: "err", text: `Không thể giải phóng CS: ${err.error ?? `HTTP ${res.status}`}` });
      }
      fetchStatus();
    } catch (e) {
      setActionNotice({ kind: "err", text: `Lỗi mạng khi giải phóng CS: ${String(e)}` });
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
        const err: ApiErrorResponse = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
        setActionNotice({ kind: "err", text: `Lỗi lưu cấu hình CS: ${err.error ?? `HTTP ${res.status}`}` });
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
    if (force) setConnectSlotTaken(false);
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
      if (!res.ok) {
        const errData: ApiErrorResponse = await res.json().catch(() => ({}));
        const isTaken = res.status === 409 || errData.code === "SLOT_TAKEN";
        setConnectSlotTaken(isTaken);
        setConnectError(
          errData.error ||
            (isTaken
              ? `Node ${draftNodeId} hiện đang được nút khác sử dụng. Chọn Node khả dụng khác hoặc thực hiện 'Ghi đè slot (Force)'.`
              : `Không thể kết nối (HTTP ${res.status})`)
        );
        probeMonitorSlots(draftMonitorIp.trim(), false, status?.registered_url);
        return;
      }
      const data: Partial<ClusterConnectResponse> = await res.json().catch(() => ({}));
      const finalLabel = data.node_label?.trim() || labelToSend;
      localStorage.setItem("dc_monitor_url", draftMonitorIp.trim());
      localStorage.setItem("dc_node_label", finalLabel);
      setCustomerName(finalLabel);
      setConnectSlotTaken(false);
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

  // Bug #D11: Include JOIN_SENT & JOIN_ERR in FD, add SYS lifecycle tab (STARTED, WAIT_LAN, CONNECTED, PEERS_SYNC, RESET_OK)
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
    if (logFilter === "FD") {
      return all.filter((l) =>
        [
          "BLOCKED",
          "FD_SUSPECT",
          "EPOCH_CHG",
          "JOIN_SENT",
          "JOIN_ACK",
          "JOIN_ERR",
          "REJOIN_REQ",
          "SYNCED",
          "FAULT_DEAD",
          "FAULT_INJ",
          "RECOVERED",
          "FENCING_REJ",
          "LEASE_EXP"
        ].includes(l.kind)
      );
    }
    return all.filter((l) =>
      ["STARTED", "WAIT_LAN", "CONNECTED", "PEERS_SYNC", "RESET_OK"].includes(l.kind)
    );
  }, [status?.local_ra_logs, logFilter]);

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

  // Bug #D10: Fallback to job?.tickets?.[0] for multi-seat batch bookings
  const ticketShowtime = useMemo(() => {
    const firstTicket = job?.ticket ?? job?.tickets?.[0] ?? null;
    if (!firstTicket) return null;
    return showtimes.find((s) => s.id === firstTicket.showtime_id) ?? null;
  }, [job, showtimes]);

  const statusPillMeta = (st?: JobStatus) => {
    switch (st) {
      case "SUCCESS":
      case "PROCESSING":
        return "pill-held";
      case "QUEUED":
      case "WAITING":
      case "SYNCING":
        return "pill-wanted";
      case "BLOCKED":
        return status?.fault_mode === "STRICT_RA" ? "pill-sold" : "pill-wanted";
      case "SEAT_TAKEN":
      case "FAILED":
      case "PARTITION_BLOCKED":
        return "pill-sold";
      default:
        return "pill-idle";
    }
  };

  const logKindBadgeClass = (kind: string) => {
    if (kind === "SEND_REQ" || kind === "RETRY_REQ") return "log-tag-req";
    if (kind.includes("REPLY") || kind === "RETRY_REP") return "log-tag-rep";
    if (
      [
        "SUCCESS",
        "ENTER_CS",
        "EXIT_CS",
        "RESET_OK",
        "SYNCED",
        "RECOVERED",
        "CONNECTED",
        "STARTED",
        "RA_ON_OK",
        "RA_OFF_OK",
        "MANUAL_CS"
      ].includes(kind)
    ) {
      return "log-tag-ok";
    }
    if (
      [
        "SEAT_TAKEN",
        "DOUBLE_BOOKED",
        "FAULT_DEAD",
        "BLOCKED",
        "FENCING_REJ",
        "JOIN_ERR",
        "LEASE_EXP",
        "RA_OFF"
      ].includes(kind)
    ) {
      return "log-tag-err";
    }
    if (["WAIT_LAN", "PEERS_SYNC"].includes(kind)) return "log-tag-sys";
    return "log-tag-warn";
  };

  const raProgressTone = useMemo(() => {
    if (!job) return "is-idle";
    if (job.status === "PROCESSING") return "is-held";
    if (job.status === "SUCCESS") return (job.double_booked_seats?.length ?? 0) > 0 ? "is-danger" : "is-success";
    if (job.status === "BLOCKED") return status?.fault_mode === "STRICT_RA" ? "is-danger" : "is-waiting";
    if (job.status === "QUEUED" || job.status === "WAITING" || job.status === "SYNCING") return "is-waiting";
    return "is-danger";
  }, [job, status?.fault_mode]);

  const renderJobHeadline = (j: BookingJobRecord | null): React.ReactNode => {
    if (!j) {
      return (
        <span className="headline-row">
          {status?.fault_mode === "RA_OFF" ? (
            <>
              <ShieldOff size={14} style={{ color: "var(--sold)" }} aria-hidden="true" />
              <span>Chế độ RA_OFF: chọn ghế để ghi thẳng Storage (không qua RA)</span>
            </>
          ) : (
            <>
              <Ticket size={14} style={{ color: "var(--req)" }} aria-hidden="true" />
              <span>Chọn 1 ghế hoặc 1 cụm ghế (All-or-Nothing) rồi bấm Đặt vé</span>
            </>
          )}
        </span>
      );
    }

    const resList = jobResources(j);
    const seatTag = <span className="seat-job-tag mono">{formatJobSeats(j, true)}</span>;
    const offlinePending = j.pending_peers.filter((p) => {
      const ph = status?.peer_health.find((x) => x.peer_id === p);
      return ph && (!ph.reachable || ph.suspected);
    });

    switch (j.status) {
      case "QUEUED":
        return (
          <span className="headline-row">
            {seatTag}
            <Clock size={13} style={{ color: "var(--wanted)" }} aria-hidden="true" />
            <span>
              {j.error_code === "CLIENT_TIMEOUT_VERIFYING"
                ? "Đang xác minh trạng thái job với Booking Node..."
                : "Đã vào hàng đợi cục bộ (QUEUED)..."}
            </span>
          </span>
        );
      case "WAITING": {
        const tsPart = j.request_ts != null ? `ts=${j.request_ts} • ` : "";
        const okPart = j.received_peers.length ? `OK: ${j.received_peers.map((p) => `N${p}`).join(", ")}` : "OK: —";
        const waitPart = j.pending_peers.length ? ` | Chờ: ${j.pending_peers.map((p) => `N${p}`).join(", ")}` : "";
        return (
          <span className="headline-row">
            {seatTag}
            <Loader2 size={13} className="spin" style={{ color: "var(--wanted)" }} aria-hidden="true" />
            <span>
              Chờ REPLY • {tsPart}
              {j.replies_received}/{j.replies_expected} ({okPart}
              {waitPart})
            </span>
          </span>
        );
      }
      case "BLOCKED":
        if (status?.fault_mode === "STRICT_RA") {
          return (
            <span className="headline-row">
              {seatTag}
              <OctagonAlert size={13} style={{ color: "var(--sold)" }} aria-hidden="true" />
              <span>
                {offlinePending.length > 0
                  ? `Bế tắc chờ REPLY (STRICT_RA) · ts=${j.request_ts ?? "?"} · Nút ${offlinePending.map((p) => `N${p}`).join(", ")} ngừng hoạt động`
                  : `Đang bị chặn (STRICT_RA) · ts=${j.request_ts ?? "?"} · Chờ nút ngang hàng giải phóng CS (sẽ bế tắc nếu nút giữ CS ngừng hoạt động)`}
              </span>
            </span>
          );
        }
        return (
          <span className="headline-row">
            {seatTag}
            <HeartPulse size={13} style={{ color: "var(--wanted)" }} aria-hidden="true" />
            <span>
              FD_LEASE · ts={j.request_ts ?? "?"} · Đang chờ Heartbeat FD và Lease TTL hết hạn để đồng thuận chuyển Epoch (≥ 3/4)...
            </span>
          </span>
        );
      case "PROCESSING": {
        const isConflict = Boolean(footerResource?.contention_detected);
        if (status?.fault_mode === "RA_OFF") {
          return (
            <span className="headline-row">
              {seatTag}
              <ShieldOff size={13} style={{ color: "var(--sold)" }} aria-hidden="true" />
              <span>
                RA_OFF: Đã đọc trạng thái trống · Đang ghi không có loại trừ tương hỗ
                {j.lease_remaining_ms != null ? ` (còn ${(j.lease_remaining_ms / 1000).toFixed(1)}s)` : ""} — yêu cầu đồng thời trong cửa sổ này sẽ gây Double Booking
              </span>
            </span>
          );
        }
        return (
          <span className="headline-row">
            {seatTag}
            <Lock size={13} style={{ color: "var(--held)" }} aria-hidden="true" />
            <span>
              Đang giữ vùng găng (HELD) · ts={j.request_ts ?? "?"} · {j.replies_received}/{j.replies_expected} REPLY ·{" "}
              {isConflict ? "Có tranh chấp (RA)" : "Không tranh chấp (Fast-Path)"} · Fencing #{j.fencing_token ?? 0}
              {j.lease_remaining_ms != null ? ` · Lease ${(j.lease_remaining_ms / 1000).toFixed(1)}s` : ""}
            </span>
          </span>
        );
      }
      case "SUCCESS": {
        const tks = j.tickets && j.tickets.length > 0 ? j.tickets : j.ticket ? [j.ticket] : [];
        const dbl = j.double_booked_seats ?? [];
        const taken = j.taken_seats ?? [];
        if (dbl.length > 0) {
          return (
            <span className="headline-row">
              {seatTag}
              <AlertOctagon size={13} style={{ color: "#e879f9" }} aria-hidden="true" />
              <span>
                Vi phạm loại trừ tương hỗ (Double Booking) trên {dbl.join(", ")} — nhiều nút ghi đồng thời do không có điều phối RA
              </span>
            </span>
          );
        }
        if (taken.length > 0) {
          return (
            <span className="headline-row">
              {seatTag}
              <AlertTriangle size={13} style={{ color: "var(--wanted)" }} aria-hidden="true" />
              <span>
                Vi phạm tính nguyên tử (Partial Commit): chỉ xác nhận {tks.length} ghế; các ghế {taken.join(", ")} đã được nút khác ghi nhận trước
              </span>
            </span>
          );
        }
        return (
          <span className="headline-row">
            {seatTag}
            <CheckCircle2 size={13} style={{ color: "var(--held)" }} aria-hidden="true" />
            <span>
              {tks.length > 1
                ? `Xác nhận giao dịch thành công cụm ${tks.length} ghế (All-or-Nothing)`
                : `Xác nhận giao dịch thành công — mã vé ${j.ticket?.ticket_id.slice(0, 8) ?? ""}`}
            </span>
          </span>
        );
      }
      case "SEAT_TAKEN":
        return (
          <span className="headline-row">
            {seatTag}
            {resList.length > 1 ? (
              <>
                <Ban size={13} style={{ color: "var(--sold)" }} aria-hidden="true" />
                <span>
                  Hủy toàn bộ cụm (Rollback · 0 ghế) — Ghế đã được đặt trước: {(j.taken_seats ?? []).join(", ") || "tài nguyên xung đột"}
                </span>
              </>
            ) : (
              <>
                <XCircle size={13} style={{ color: "var(--sold)" }} aria-hidden="true" />
                <span>Từ chối giao dịch — Ghế đã được đặt trước (SEAT_TAKEN)</span>
              </>
            )}
          </span>
        );
      case "PARTITION_BLOCKED":
        return (
          <span className="headline-row">
            {seatTag}
            <Unplug size={13} style={{ color: "var(--sold)" }} aria-hidden="true" />
            <span>Tạm khóa an toàn phân vùng thiểu số (PARTITION_BLOCKED{j.error_code ? `: ${j.error_code}` : ""})</span>
          </span>
        );
      case "SYNCING":
        return (
          <span className="headline-row">
            {seatTag}
            <RefreshCw size={13} className="spin" style={{ color: "var(--wanted)" }} aria-hidden="true" />
            <span>Đang đồng bộ Dynamic Re-join (SYNCING{j.error_code ? `: ${j.error_code}` : ""})</span>
          </span>
        );
      case "FAILED":
        return (
          <span className="headline-row">
            {seatTag}
            <AlertCircle size={13} style={{ color: "var(--sold)" }} aria-hidden="true" />
            <span>Thất bại ({j.error_code ?? "FAILED"})</span>
          </span>
        );
    }
  };

  return (
    <div className="app-shell">
      <div className="header">
        <div className="row-flex">
          <span className="brand-mark" aria-hidden="true">
            <Clapperboard size={13} />
          </span>
          <span className="brand-title">Distributed Cinema</span>
          <span className="header-sep" aria-hidden="true" />
          <span className="pill mono" title={status?.registered_url || status?.bind_addr || ""}>
            <span className={`status-dot ${status?.cluster_connected ? "ok" : ""}`} />
            <span>
              Node {status ? String(status.node_id).padStart(2, "0") : "—"}
              {status?.node_label ? ` · ${status.node_label}` : ""}
            </span>
          </span>
          {!status ? (
            <span className="pill mono">
              <Loader2 size={11} className="spin" aria-hidden="true" />
              Đang kết nối...
            </span>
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
              <ModeIcon mode={status.fault_mode} size={12} />
              <span>
                {status.fault_mode === "RA_OFF"
                  ? "Tắt RA"
                  : status.fault_mode === "STRICT_RA"
                  ? "RA Thường"
                  : "FD/Lease"}
                {status.fault_mode !== "RA_OFF" ? ` · Ep ${status.epoch}` : ""}
              </span>
            </span>
          )}
          <span className="mono" style={{ fontSize: 11.5, color: "var(--muted)" }}>
            {status?.run_id ?? "..."}
          </span>
        </div>
        <div className="row-flex">
          <button
            type="button"
            className={`btn btn-sm ${status?.cluster_connected ? "" : "primary"}`}
            onClick={() => {
              if (status?.node_id) setDraftNodeId(status.node_id);
              if (status?.node_label) setDraftNodeLabel(status.node_label);
              const ipToUse =
                status?.monitor_url && status.cluster_connected
                  ? status.monitor_url.replace(/^https?:\/\//, "")
                  : draftMonitorIp;
              setDraftMonitorIp(ipToUse);
              setConnectError(null);
              setConnectSlotTaken(false);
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
            {status?.cluster_connected ? (
              <Wifi size={12} style={{ color: "var(--held)" }} aria-hidden="true" />
            ) : (
              <Plug size={12} aria-hidden="true" />
            )}
            <span className="mono">
              {status?.cluster_connected ? status.monitor_url.replace(/^https?:\/\//, "") : "Kết nối Monitor"}
            </span>
          </button>
          {status?.demo_fault_controls && (
            <button
              type="button"
              className="btn btn-sm"
              onClick={() => {
                setDraftCsMode(status.cs_mode);
                setDraftHoldSec((status.cs_hold_ms / 1000).toFixed(1));
                setDraftLeaseSec((status.lease_ttl_ms / 1000).toFixed(1));
                setCsModalOpen(true);
              }}
              title="Cấu hình giữ CS cục bộ"
            >
              <SlidersHorizontal size={12} aria-hidden="true" />
              <span className="mono">
                CS: {status.cs_mode === "MANUAL_HOLD" ? "Thủ công" : `${(status.cs_hold_ms / 1000).toFixed(1)}s`}
              </span>
            </button>
          )}
          <button
            type="button"
            className="btn btn-icon"
            onClick={() => setLight((v) => !v)}
            aria-label={light ? "Chuyển sang giao diện tối" : "Chuyển sang giao diện sáng"}
            title={light ? "Chuyển sang giao diện tối" : "Chuyển sang giao diện sáng"}
          >
            {light ? <Moon size={13} aria-hidden="true" /> : <Sun size={13} aria-hidden="true" />}
          </button>
        </div>
      </div>

      <div className="main-wrap">

      {apiError && (
        <div className="pill pill-sold" style={{ borderRadius: 8, padding: "4px 10px" }}>
          <AlertTriangle size={13} aria-hidden="true" />
          <span>Cảnh báo: {apiError}</span>
        </div>
      )}
      {actionNotice && (
        <div
          className={`pill ${actionNotice.kind === "err" ? "pill-sold" : "pill-held"}`}
          style={{ borderRadius: 8, padding: "4px 10px", justifyContent: "space-between", width: "100%" }}
        >
          <span className="icon-row">
            {actionNotice.kind === "err" ? (
              <AlertCircle size={13} aria-hidden="true" />
            ) : (
              <CheckCircle2 size={13} aria-hidden="true" />
            )}
            <span>{actionNotice.text}</span>
          </span>
          <button
            type="button"
            className="btn"
            style={{ padding: "2px 5px", fontSize: 10 }}
            onClick={() => setActionNotice(null)}
            aria-label="Đóng thông báo"
          >
            <X size={12} aria-hidden="true" />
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
                if (st.id === selectedShowtimeId) return;
                setSelectedShowtimeId(st.id);
                setSelectedSeatIds([]);
                setFocusedJobId(null);
                setHideFinishedCard(true);
              }}
            >
              <PosterSvg showtimeId={st.id} />
              <div style={{ minWidth: 0 }}>
                <div style={{ fontWeight: 800, fontSize: 12, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
                  {st.movie_title} • Suất #{st.id}
                </div>
                <div style={{ fontSize: 11, color: "var(--muted)" }}>
                  {st.room_name}
                  {tStr ? ` • ${tStr}` : ""} • <b>{fmtVnd(st.price_vnd)}</b>
                </div>
                {mv && (
                  <div style={{ fontSize: 10, color: "var(--muted)" }}>
                    {mv.genre ? `${mv.genre} • ` : ""}
                    {mv.duration_minutes} phút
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
              Sơ đồ ghế — {activeShowtime?.room_name ?? "Chưa chọn suất"} · Suất #{selectedShowtimeId ?? "—"}
            </div>
            {selectedSeats.length > 0 && (
              <span className="pill pill-epoch mono">Đã chọn {selectedSeats.length}</span>
            )}
          </div>
          <div className="seat-card-body">
            <div className="screen-bar">
              Màn hình · {activeShowtime?.movie_title ?? "Cinema"}
            </div>
            <div
              className="seat-grid"
              style={{ gridTemplateColumns: `18px repeat(${maxSeatCols}, minmax(0, 1fr))` }}
            >
              {seatRows.map(({ letter, list }) => (
                <React.Fragment key={letter}>
                  <div className="row-lbl mono">{letter}</div>
                  {list.map((s) => {
                    const meta = seatMetaById.get(s.seat_id);
                    const isDoubleBooked = meta?.isDoubleBooked ?? false;
                    const isSold = meta?.isSold ?? false;
                    const isMineSold = meta?.isMineSold ?? false;
                    const isSeatHeld = meta?.isSeatHeld ?? false;
                    const isSeatWaiting = meta?.isSeatWaiting ?? false;
                    const seatJob = meta?.seatJob;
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
                      ? "TRÙNG"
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
                      ? "Chọn"
                      : null;
                    return (
                      <button
                        type="button"
                        key={s.seat_id}
                        className={`seat mono ${cls}`}
                        disabled={!meta?.bookable}
                        onClick={() => {
                          setSelectedSeatIds((prev) =>
                            prev.includes(s.seat_id) ? prev.filter((id) => id !== s.seat_id) : [...prev, s.seat_id]
                          );
                        }}
                      >
                        {s.label}
                        {subText && <span className="seat-sub">{subText}</span>}
                      </button>
                    );
                  })}
                </React.Fragment>
              ))}
            </div>
            <div className="seat-legend">
              <span><i className="sw" style={{ background: "var(--surface-subtle)", borderColor: "var(--muted)" }} />Trống</span>
              <span><i className="sw" style={{ background: "var(--accent)", borderColor: "var(--accent)" }} />Đang chọn</span>
              <span><i className="sw" style={{ background: "var(--wanted-bg)", borderColor: "var(--wanted-border)" }} />Chờ CS</span>
              <span><i className="sw" style={{ background: "var(--held-bg)", borderColor: "var(--held-border)" }} />Giữ CS</span>
              <span><i className="sw" style={{ background: "var(--rep-bg)", borderColor: "var(--rep-border)" }} />Vé của bạn</span>
              <span><i className="sw" style={{ background: "var(--sold-bg)", borderColor: "var(--sold-border)" }} />Nút khác đặt</span>
            </div>
          </div>
        </div>

        <div className="card right-col">
          <div className="card-header">
            <div className="card-title">Đặt vé &amp; Tiến trình Ricart–Agrawala</div>
            <span className={`pill status-pill mono ${statusPillMeta(job?.status)}`}>
              {job ? <JobStatusIcon status={job.status} size={11} /> : <span className="status-dot" aria-hidden="true" />}
              <span>{job?.status ?? "IDLE"}</span>
            </span>
          </div>

          <div className="right-col-top">
            <div className="booking-meta-bar">
              <label htmlFor="customer-name-input" className="meta-cell meta-cell-input">
                <span className="meta-field-label">Khách hàng</span>
                <input
                  id="customer-name-input"
                  className="meta-input"
                  maxLength={40}
                  disabled={submitBusy}
                  value={customerName}
                  onChange={(e) => setCustomerName(e.target.value)}
                  placeholder="Nhập tên khách..."
                />
              </label>

              <div className="meta-cell">
                <div className="meta-field-head">
                  <span className="meta-field-label">Ghế ({selectedSeats.length})</span>
                  <span className="meta-actions">
                    <button
                      type="button"
                      className="meta-link meta-link-pick"
                      onClick={() => {
                        const avail = seats.filter((s) => Boolean(seatMetaById.get(s.seat_id)?.bookable)).map((s) => s.seat_id);
                        setSelectedSeatIds(avail);
                      }}
                    >
                      Chọn hết
                    </button>
                    {selectedSeats.length > 0 && (
                      <button
                        type="button"
                        className="meta-link meta-link-clear"
                        onClick={() => setSelectedSeatIds([])}
                      >
                        Xóa
                      </button>
                    )}
                  </span>
                </div>
                <div
                  className={`meta-field-value ${selectedSeats.length > 0 ? "is-selected mono" : "is-empty"}`}
                  title={selectedSeats.length > 0 ? selectedSeats.map((s) => s.label).join(", ") : "Chưa chọn ghế"}
                >
                  {selectedSeats.length > 0
                    ? selectedSeats.length > 8
                      ? `${selectedSeats.slice(0, 6).map((s) => s.label).join(", ")}… (${selectedSeats.length})`
                      : selectedSeats.map((s) => s.label).join(", ")
                    : "Chưa chọn"}
                </div>
              </div>

              <div className="meta-cell meta-field-price">
                <span className="meta-field-label">Tổng tiền</span>
                <div className={`meta-field-value meta-price-value mono ${selectedSeats.length > 0 ? "has-amount" : "is-empty"}`}>
                  {activeShowtime ? fmtVnd(activeShowtime.price_vnd * selectedSeats.length) : "—"}
                </div>
              </div>
            </div>

            <div className="row-flex booking-action-row">
              <button
                type="button"
                className={`btn primary booking-cta-btn ${status?.fault_mode === "RA_OFF" ? "is-ra-off" : ""}`}
                disabled={selectedSeats.length === 0 || Boolean(bookingBlockReason) || submitBusy}
                title={bookingBlockReason ?? "Gửi yêu cầu đặt vé"}
                onClick={submitBooking}
              >
                {submitBusy ? (
                  <Loader2 size={14} className="spin" aria-hidden="true" />
                ) : bookingBlockReason ? (
                  <AlertTriangle size={14} aria-hidden="true" />
                ) : (
                  <Ticket size={14} aria-hidden="true" />
                )}
                <span>
                  {bookingBlockReason
                    ? bookingBlockReason
                    : status?.fault_mode === "RA_OFF"
                    ? `Đặt ${selectedSeats.length || 1} ghế trực tiếp (RA_OFF)`
                    : selectedSeats.length > 1
                    ? `Đặt cụm ${selectedSeats.length} ghế (${status?.replies_expected ?? 3} Peer)`
                    : `Xác nhận đặt vé (Gửi REQUEST · ${status?.replies_expected ?? 3} Peer)`}
                </span>
              </button>
              {isHeldNow && (
                <button type="button" className="btn success cs-release-btn" onClick={releaseCs}>
                  <Unlock size={13} aria-hidden="true" />
                  <span>Commit &amp; Thoát CS</span>
                </button>
              )}
            </div>

          {jobOrder.length > 0 && (
            <div className="job-strip">
              {jobOrder.slice(0, 10).map((jid) => {
                const rec = jobsMap[jid];
                if (!rec) return null;
                const lbl = formatJobSeats(rec, true);
                const fullLbl = formatJobSeats(rec, false);
                const active = job?.request_id === jid;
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
                    className={`btn job-pill ${active ? "primary" : cls}`}
                    onClick={() => {
                      setFocusedJobId(jid);
                      setHideFinishedCard(false);
                    }}
                    title={`Xem tiến trình RA của ${fullLbl} (${rec.status})`}
                  >
                    <JobStatusIcon status={rec.status} size={11} />
                    <span className="mono">
                      {lbl} ({rec.replies_received}/{rec.replies_expected})
                    </span>
                  </button>
                );
              })}
            </div>
          )}

          <div className={`ra-progress-card ${raProgressTone}`}>
            <div className="ra-progress-head">
              <div className="ra-headline-wrap">{renderJobHeadline(job)}</div>
              {(() => {
                const isRaOff = status?.fault_mode === "RA_OFF";
                const gotCnt = job?.replies_received ?? 0;
                const expCnt = job?.replies_expected ?? status?.replies_expected ?? 3;
                const badgeCls = isRaOff
                  ? "is-danger"
                  : job && expCnt > 0 && gotCnt >= expCnt
                  ? "is-complete"
                  : focusedPending
                  ? "is-pending"
                  : "";
                return (
                  <span className={`reply-counter-badge ${badgeCls}`}>
                    {isRaOff ? (
                      <span className="mono">RA_OFF (0/0)</span>
                    ) : (
                      <>
                        <span className="reply-counter-lbl">REPLY</span>
                        <span className="reply-counter-val mono">
                          {gotCnt} / {expCnt}
                        </span>
                      </>
                    )}
                  </span>
                );
              })()}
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
                  ? "active-held"
                  : st === "SUCCESS" || st === "SEAT_TAKEN"
                  ? "done"
                  : "";
              const s4 = st === "SUCCESS" || st === "SEAT_TAKEN" ? "done" : "";
              return (
                <div className="ra-steps">
                  <div className={`ra-step ${s1}`} title="Phát REQUEST mang Lamport Timestamp tới tất cả Peer">
                    <span className="ra-step-num">1</span>
                    <span className="ra-step-text">
                      REQUEST{job?.request_ts != null ? ` (ts=${job.request_ts})` : ""}
                    </span>
                  </div>
                  <div className={`ra-step ${s2}`} title="Thu thập đủ REPLY từ mọi Peer đang hoạt động">
                    <span className="ra-step-num">2</span>
                    <span className="ra-step-text">
                      REPLY {job ? `${job.replies_received}/${job.replies_expected}` : `0/${status?.replies_expected ?? 3}`}
                    </span>
                  </div>
                  <div className={`ra-step ${s3}`} title="Vào vùng găng (HELD) & ghi giao dịch PostgreSQL">
                    <span className="ra-step-num">3</span>
                    <span className="ra-step-text">
                      CS HELD{job?.lease_remaining_ms != null ? ` ${(job.lease_remaining_ms / 1000).toFixed(1)}s` : ""}
                    </span>
                  </div>
                  <div className={`ra-step ${s4}`} title="Giải phóng CS và gửi các REPLY bị trì hoãn tới các Peer đang chờ">
                    <span className="ra-step-num">4</span>
                    <span className="ra-step-text">EXIT &amp; REPLY</span>
                  </div>
                </div>
              );
            })()}

            {(() => {
              const pct =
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
                  : 0;
              const fillTone =
                job?.status === "PROCESSING" || job?.status === "SUCCESS"
                  ? "is-held"
                  : job?.status === "BLOCKED" && status?.fault_mode === "STRICT_RA"
                  ? "is-err"
                  : focusedPending
                  ? "is-anim"
                  : "";
              return (
                <div className="progress-bg" role="progressbar" aria-valuenow={Math.round(pct)} aria-valuemin={0} aria-valuemax={100}>
                  <div className={`progress-fill ${fillTone}`} style={{ width: `${pct}%` }} />
                </div>
              );
            })()}

            <div className="peer-grid">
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
                // Bug #D11: Count seats that already received reply or transitioned out of WAITING while batch finalizes
                let repliedSeatCount = 0;
                if (job && batchRes.length > 1) {
                  if (got || job.status === "PROCESSING" || job.status === "SUCCESS" || job.status === "SEAT_TAKEN") {
                    repliedSeatCount = batchRes.length;
                  } else if (status) {
                    for (const br of batchRes) {
                      const rs = status.resources.find(
                        (x) =>
                          x.resource.showtime_id === br.showtime_id &&
                          x.resource.seat_id === br.seat_id
                      );
                      if (rs && rs.active_request_id === job.request_id) {
                        if (rs.state === "HELD" || rs.received_peers?.includes(p) || !rs.pending_peers.includes(p)) {
                          repliedSeatCount += 1;
                        }
                      } else if (!job.pending_peers.includes(p)) {
                        repliedSeatCount += 1;
                      }
                    }
                  }
                }
                const cls = !registered
                  ? "unreg"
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
                  : "ready";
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
                    ? "Nghi sự cố (FD)"
                    : ph && !ph.reachable
                    ? "Chưa phản hồi"
                    : batchRes.length > 1
                    ? `Chờ REP (${repliedSeatCount}/${batchRes.length})`
                    : "Đang chờ REPLY..."
                  : ph && !ph.reachable
                  ? "Mất kết nối"
                  : "Sẵn sàng";
                return (
                  <div key={p} className={`peer-chip ${cls}`}>
                    <div className="peer-chip-top">
                      <span className="peer-id-wrap">
                        <span className="peer-dot" aria-hidden="true" />
                        <span className="peer-id mono">N{p}</span>
                      </span>
                      <span className="peer-rtt mono">{topRight}</span>
                    </div>
                    <div className="peer-chip-sub" title={subStatus}>
                      {subStatus}
                    </div>
                    {peerDeferredSeats.length > 0 && (
                      <div className="peer-chip-defer">
                        Hoãn: <span className="mono">{peerDeferredSeats.join(", ")}</span>
                      </div>
                    )}
                  </div>
                );
              })}
            </div>

            {deferredEntries.length > 0 && (
              <div className="defer-banner">
                <Clock size={13} aria-hidden="true" />
                <span>
                  Đang giữ CS — Trì hoãn REPLY của:{" "}
                  <b className="mono">{deferredEntries.map((d) => `N${d.peerId}(${d.seatLabel})`).join(", ")}</b>{" "}
                  (tự động gửi khi thoát CS)
                </span>
              </div>
            )}
          </div>
          </div>

          <div className="log-section-head">
            <div className="log-section-title">
              <span>Log RA cục bộ</span>
              <span className="log-count-badge mono">
                {filteredLogs.length}/{status?.local_ra_logs.length ?? 0}
              </span>
            </div>
            <div className="log-filters" role="tablist" aria-label="Bộ lọc log cục bộ">
              {(
                [
                  ["ALL", "Tất cả"],
                  ["RA", "REQ/REP"],
                  ["CS", "CS & Vé"],
                  ["FD", "FD/Lỗi"],
                  ["SYS", "Hệ thống"]
                ] as const
              ).map(([k, lbl]) => (
                <button
                  key={k}
                  type="button"
                  role="tab"
                  aria-selected={logFilter === k}
                  className={`log-filter-btn ${logFilter === k ? "active" : ""}`}
                  onClick={() => setLogFilter(k)}
                >
                  {lbl}
                </button>
              ))}
            </div>
          </div>
          <div className="log-box">
            <div className="log-head">
              <span>+s</span>
              <span>Clk</span>
              <span>Sự kiện</span>
              <span>Chi tiết</span>
            </div>
            {filteredLogs.length === 0 ? (
              <div className="log-empty">Không có sự kiện nào trong bộ lọc này</div>
            ) : (
              filteredLogs.map((l) => (
                <div key={l.seq} className="log-row">
                  <span className="log-time mono">+{(l.mono_ms / 1000).toFixed(1)}s</span>
                  <span className="log-clk mono">C{l.clock}</span>
                  <span>
                    <span className={`log-tag mono ${logKindBadgeClass(l.kind)}`}>{l.kind}</span>
                  </span>
                  <span className="log-msg">{l.message}</span>
                </div>
              ))
            )}
          </div>

          {status?.fault_mode === "STRICT_RA" && status.active_fault !== "DEAD" && !status.is_synced && (
            <div className="result-banner is-danger">
              <div className="result-banner-title icon-row">
                <AlertOctagon size={14} aria-hidden="true" />
                <span>BẾ TẮC TÁI GIA NHẬP TRONG CHẾ ĐỘ STRICT_RA (Sync: NO)</span>
              </div>
              <div className="result-banner-body">
                Nút đã thoát trạng thái DEAD (Fault: NONE) nhưng không thể tự đồng bộ do thuật toán Ricart–Agrawala nguyên bản (1981) không hỗ trợ giao thức Dynamic Re-join (JOIN/JOIN_ACK) và Heartbeat. Nút hiện bị chặn xin vào CS và các nút đang chờ REPLY tiếp tục rơi vào trạng thái đình trệ. Thực hiện &apos;Reset cụm&apos; trên Monitor hoặc chuyển sang chế độ FD_LEASE để khôi phục.
              </div>
            </div>
          )}

          {job?.status === "BLOCKED" && (
            <div className={`result-banner ${status?.fault_mode === "STRICT_RA" ? "is-danger" : "is-warn"}`}>
              <div className="result-banner-title icon-row">
                {status?.fault_mode === "STRICT_RA" ? (
                  <OctagonAlert size={14} aria-hidden="true" />
                ) : (
                  <HeartPulse size={14} aria-hidden="true" />
                )}
                <span>
                  {status?.fault_mode === "STRICT_RA"
                    ? "CHỜ REPLY BỊ ĐÌNH TRỆ — RICART–AGRAWALA NGUYÊN BẢN (STRICT_RA)"
                    : "ĐANG KÍCH HOẠT CƠ CHẾ PHỤC HỒI LỖI (FD_LEASE)"}
                </span>
              </div>
              <div className="result-banner-body">
                {status?.fault_mode === "STRICT_RA"
                  ? "Thuật toán Ricart–Agrawala nguyên bản (1981) không trang bị Heartbeat Failure Detector, CS Lease TTL hay cơ chế loại trừ nút gặp sự cố. Khi một nút ngừng hoạt động trong khi giữ CS (HELD), các nút còn lại duy trì trạng thái WANTED nhằm bảo toàn tính an toàn (Safety) cho đến khi thực hiện Reset cụm hoặc chuyển sang FD_LEASE."
                  : "Heartbeat Failure Detector (chu kỳ 1s) đang giám sát nút nghi gặp sự cố → chờ CS Lease TTL hết hạn → đồng thuận đa số (≥ 3/4) tăng Epoch để loại nút sự cố và gửi lại REQUEST ở Epoch mới."}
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
                ? `${committed.slice(0, 8).map((t) => t.seat_label).join(", ")}… (tổng ${committed.length} ghế)`
                : fullSeatList;
            const dblSeats = job.double_booked_seats ?? [];
            const takenPartial = job.taken_seats ?? [];
            const isDbl = dblSeats.length > 0;
            return (
              <div className={`result-banner ${isDbl ? "is-collision" : "is-success"}`}>
                <div className="result-banner-head">
                  <span className="result-banner-title icon-row">
                    {isDbl ? (
                      <AlertOctagon size={14} aria-hidden="true" />
                    ) : (
                      <Ticket size={14} aria-hidden="true" />
                    )}
                    <span>
                      {isDbl
                        ? `VI PHẠM LOẠI TRỪ TƯƠNG HỖ (DOUBLE BOOKING): ${dblSeats.join(", ")}`
                        : committed.length > 1
                        ? `CỤM ${committed.length} VÉ ĐIỆN TỬ`
                        : "VÉ ĐIỆN TỬ"}{" "}
                      — {first.ticket_id.slice(0, 8).toUpperCase()}
                    </span>
                  </span>
                  <span className="result-banner-badge mono">{isDbl ? "MUTEX VIOLATION" : "PG COMMITTED"}</span>
                </div>
                <div className="result-banner-body" title={fullSeatList}>
                  {ticketShowtime?.movie_title ?? `Suất #${first.showtime_id}`}
                  {ticketShowtime?.starts_at ? ` (${fmtStartTime(ticketShowtime.starts_at)})` : ""} • Ghế{" "}
                  <b className="mono">{seatSummary}</b> • {first.customer_name} •{" "}
                  <b className="mono">{fmtVnd(totalPrice)}</b>
                  {takenPartial.length > 0 && (
                    <span className="result-partial-warn">
                      {" "}• Ghế đã được nút khác xác nhận trước: {takenPartial.join(", ")}
                    </span>
                  )}
                </div>
              </div>
            );
          })()}

          {job?.status === "SEAT_TAKEN" && (
            <div className="result-banner is-danger">
              <div className="result-banner-title icon-row">
                <Ban size={14} aria-hidden="true" />
                <span>
                  {jobResources(job).length > 1
                    ? `HỦY TOÀN BỘ CỤM ${jobResources(job).length} GHẾ (ALL-OR-NOTHING ROLLBACK)`
                    : "TỪ CHỐI GIAO DỊCH — GHẾ ĐÃ ĐẶT (SEAT_TAKEN)"}
                </span>
              </div>
              <div className="result-banner-body">
                {job.taken_seats && job.taken_seats.length > 0 ? (
                  <>
                    Các ghế đã được nút khác xác nhận trước:{" "}
                    <b className="mono result-partial-warn">{job.taken_seats.join(", ")}</b>
                    {jobResources(job).length > 1
                      ? " — Toàn bộ giao dịch cụm đã được hoàn tác (rollback) nhằm bảo toàn tính nguyên tử."
                      : " — Nút khác đã vào vùng găng (CS) trước và hoàn tất giao dịch cho ghế này."}
                  </>
                ) : (
                  "Nút khác đã vào vùng găng (CS) trước và hoàn tất giao dịch cho ghế này."
                )}
              </div>
            </div>
          )}

          {job && ["FAILED", "PARTITION_BLOCKED", "SYNCING"].includes(job.status) && (
            <div className={`result-banner ${job.status === "SYNCING" ? "is-warn" : "is-danger"}`}>
              <div className="result-banner-title icon-row">
                {job.status === "PARTITION_BLOCKED" ? (
                  <Unplug size={14} aria-hidden="true" />
                ) : job.status === "SYNCING" ? (
                  <RefreshCw size={14} className="spin" aria-hidden="true" />
                ) : (
                  <AlertCircle size={14} aria-hidden="true" />
                )}
                <span>
                  {job.status === "PARTITION_BLOCKED"
                    ? "TẠM KHÓA AN TOÀN PHÂN VÙNG THIỂU SỐ (PARTITION_BLOCKED)"
                    : job.status === "SYNCING"
                    ? "ĐANG ĐỒNG BỘ DYNAMIC RE-JOIN (SYNCING)"
                    : "GIAO DỊCH THẤT BẠI (FAILED)"}
                </span>
              </div>
              <div className="result-banner-body">
                Mã trạng thái: <b className="mono">{job.error_code ?? job.status}</b> — Kiểm tra trạng thái kết nối hoặc chế độ vận hành trước khi thử lại.
              </div>
            </div>
          )}
        </div>
      </div>
      </div>

      <div className="footer">
        <div className="footer-top mono">
          <div>
            <b style={{ color: "var(--text)" }}>Node {status?.node_id ?? "—"}</b> · Sync:{" "}
            <b style={{ color: status?.is_synced ? "var(--text)" : "var(--sold)" }}>
              {status?.is_synced ? "OK" : "NO"}
            </b>{" "}
            · Ep {status?.epoch ?? "—"}
          </div>
          <div>
            Clock: <b style={{ color: "var(--text)" }}>{status?.clock ?? 0}</b> · Active: [{(status?.active_members ?? []).join(",")}]
          </div>
          <div>
            RA:{" "}
            {(() => {
              const activeRes = (status?.resources ?? []).filter((r) => r.state !== "RELEASED");
              if (activeRes.length === 0) return <b style={{ color: "var(--muted)" }}>RELEASED</b>;
              return activeRes.slice(0, 3).map((r, idx) => {
                const lbl = seatLabelById.get(r.resource.seat_id) ?? `#${r.resource.seat_id}`;
                const got = r.received_peers?.length ?? 0;
                const exp = status?.replies_expected ?? 3;
                return (
                  <React.Fragment key={`${r.resource.showtime_id}:${r.resource.seat_id}`}>
                    {idx > 0 ? " | " : ""}
                    <b style={{ color: r.state === "HELD" ? "var(--held)" : "var(--wanted)" }}>{lbl}:{r.state}</b>
                    {r.request_ts != null ? `(ts=${r.request_ts}, ${got}/${exp})` : ""}
                    {r.contention_detected ? " (Tranh chấp)" : ""}
                    {r.deferred_peers.length > 0 ? ` Def:[${r.deferred_peers.map((p) => `N${p}`).join(",")}]` : ""}
                  </React.Fragment>
                );
              });
            })()}
            {footerResource?.lease_remaining_ms != null
              ? ` · Lease:${(footerResource.lease_remaining_ms / 1000).toFixed(1)}s`
              : ""}
          </div>
          <div>
            CS: <b style={{ color: "var(--text)" }}>{status?.cs_mode ?? "AUTO"}</b> ({status ? (status.cs_hold_ms / 1000).toFixed(1) : "0"}s) · Fault:{" "}
            <b style={{ color: status?.active_fault === "NONE" ? "var(--muted)" : "var(--sold)" }}>
              {status?.active_fault ?? "NONE"}
            </b>
          </div>
        </div>
        {status?.demo_fault_controls && (
          <div className="footer-bottom">
            <span style={{ fontWeight: 600, fontSize: 11.5, color: "var(--muted)" }}>
              Sự cố Node {status.node_id}:
            </span>
            <div className="row-flex">
              <button
                type="button"
                className={`btn btn-sm ${status.active_fault !== "NONE" ? "success" : ""}`}
                disabled={status.active_fault === "NONE"}
                onClick={() => triggerFault("NONE", false)}
                title="Tắt sự cố lag/mất gói/tách mạng không xóa RAM"
              >
                <FaultIcon fault="NONE" size={12} />
                Bình thường
              </button>
              <button
                type="button"
                className={`btn btn-sm ${status.active_fault === "DEAD" ? "danger" : ""}`}
                style={status.active_fault === "DEAD" ? { background: "#dc2626", borderColor: "#dc2626", color: "#fff" } : undefined}
                onClick={() => triggerFault("DEAD")}
              >
                <FaultIcon fault="DEAD" size={12} />
                DEAD
              </button>
              <button
                type="button"
                className={`btn btn-sm ${status.active_fault === "LAG_TIMEOUT" ? "warn" : ""}`}
                style={status.active_fault === "LAG_TIMEOUT" ? { background: "#d97706", borderColor: "#d97706", color: "#fff" } : undefined}
                onClick={() => triggerFault("LAG_TIMEOUT")}
              >
                <FaultIcon fault="LAG_TIMEOUT" size={12} />
                Lag / Timeout
              </button>
              <button
                type="button"
                className={`btn btn-sm ${status.active_fault === "PACKET_LOSS" ? "warn" : ""}`}
                style={status.active_fault === "PACKET_LOSS" ? { background: "#d97706", borderColor: "#d97706", color: "#fff" } : undefined}
                onClick={() => triggerFault("PACKET_LOSS")}
              >
                <FaultIcon fault="PACKET_LOSS" size={12} />
                Mất gói 50%
              </button>
              <button
                type="button"
                className={`btn btn-sm ${status.active_fault === "PARTITION" ? "warn" : ""}`}
                style={status.active_fault === "PARTITION" ? { background: "#d97706", borderColor: "#d97706", color: "#fff" } : undefined}
                onClick={() => triggerFault("PARTITION")}
              >
                <FaultIcon fault="PARTITION" size={12} />
                Tách mạng 3-1
              </button>
              <button
                type="button"
                className="btn btn-sm success"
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
                <FaultIcon fault="NONE" isRejoin size={12} />
                Tái gia nhập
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
            <div id="connect-modal-title" className="icon-row" style={{ fontWeight: 800, fontSize: 15 }}>
              <Plug size={16} style={{ color: "var(--req)" }} aria-hidden="true" />
              <span>Kết nối máy này vào cụm 5 Laptop LAN</span>
            </div>
            <div style={{ fontSize: 12, color: "var(--muted)", lineHeight: 1.45 }}>
              Nhập <b>IP Laptop 5 (Monitor)</b> để kiểm tra slot trống, đặt tên định danh máy và chọn <b>Node 1–4</b> chưa có người dùng.
            </div>
            <div>
              <label htmlFor="monitor-ip-input" style={{ fontSize: 11, color: "var(--muted)", fontWeight: 700, marginBottom: 4, display: "block" }}>
                1. Địa chỉ IP của Laptop 5 (Monitor — cổng 8090):
              </label>
              <div className="row-flex" style={{ gap: 6 }}>
                <input
                  id="monitor-ip-input"
                  className="input mono"
                  style={{ flex: 1 }}
                  placeholder="Nhập IP Laptop 5, ví dụ: 192.168.1.170:8090"
                  value={draftMonitorIp}
                  onChange={(e) => {
                    setDraftMonitorIp(e.target.value);
                    setConnectSlotTaken(false);
                  }}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && !probeBusy && draftMonitorIp.trim()) {
                      probeMonitorSlots(draftMonitorIp, !status?.cluster_connected, status?.registered_url);
                    }
                  }}
                />
                <button
                  type="button"
                  className="btn"
                  disabled={probeBusy || !draftMonitorIp.trim()}
                  onClick={() => probeMonitorSlots(draftMonitorIp, !status?.cluster_connected, status?.registered_url)}
                  title="Kiểm tra các Node 1–4 nào đã có người chọn trên Monitor"
                >
                  {probeBusy ? (
                    <Loader2 size={12} className="spin" aria-hidden="true" />
                  ) : (
                    <Search size={12} aria-hidden="true" />
                  )}
                  {probeBusy ? "Đang dò..." : "Kiểm tra"}
                </button>
              </div>
              {probeError && (
                <div className="pill pill-sold" style={{ marginTop: 6, borderRadius: 6, padding: "4px 8px", whiteSpace: "normal" }}>
                  <AlertCircle size={12} aria-hidden="true" />
                  <span>Lỗi: {probeError}</span>
                </div>
              )}
            </div>
            <div>
              <div style={{ fontSize: 11, color: "var(--muted)", fontWeight: 700, marginBottom: 4 }}>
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
                      onClick={() => {
                        setDraftNodeId(id);
                        setConnectSlotTaken(false);
                        setConnectError(null);
                      }}
                    >
                      <div style={{ fontWeight: 800, fontSize: 12, display: "flex", width: "100%", justifyContent: "space-between" }}>
                        <span>Node {id}</span>
                        <span style={{ fontSize: 10 }}>
                          {!probeInfo ? "Chưa kiểm tra" : isSelf ? "Máy này" : takenByOther ? "Đã dùng" : "Trống"}
                        </span>
                      </div>
                      <div className="mono" style={{ fontSize: 10, opacity: 0.85 }}>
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
              <label htmlFor="node-label-input" style={{ fontSize: 11, color: "var(--muted)", fontWeight: 700, marginBottom: 4, display: "block" }}>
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
                <AlertTriangle size={13} aria-hidden="true" />
                <span>Lỗi: {connectError}</span>
              </div>
            )}
            <div className="row-flex" style={{ justifyContent: "flex-end", marginTop: 4 }}>
              <button type="button" className="btn" onClick={() => setConnectModalOpen(false)}>
                <X size={12} aria-hidden="true" />
                Đóng
              </button>
              {connectSlotTaken && (
                <button
                  type="button"
                  className="btn danger"
                  disabled={connectBusy}
                  onClick={() => submitClusterConnect(true)}
                  title="Ghi đè quyền sở hữu slot Node này trên Laptop 5 Monitor (force=true)"
                >
                  {connectBusy ? (
                    <Loader2 size={12} className="spin" aria-hidden="true" />
                  ) : (
                    <AlertTriangle size={12} aria-hidden="true" />
                  )}
                  Ghi đè slot (Force)
                </button>
              )}
              <button type="button" className="btn primary" disabled={connectBusy} onClick={() => submitClusterConnect(false)}>
                {connectBusy ? (
                  <Loader2 size={12} className="spin" aria-hidden="true" />
                ) : (
                  <Plug size={12} aria-hidden="true" />
                )}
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
            <div id="cs-modal-title" className="icon-row" style={{ fontWeight: 800, fontSize: 14 }}>
              <SlidersHorizontal size={15} style={{ color: "var(--req)" }} aria-hidden="true" />
              <span>Cấu hình CS cục bộ (Node {status?.node_id})</span>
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
                Giữ thủ công (MANUAL_HOLD)
              </button>
            </div>
            <div>
              <label htmlFor="cs-hold-input" style={{ fontSize: 11, color: "var(--muted)", fontWeight: 700, display: "block" }}>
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
              <label htmlFor="cs-lease-input" style={{ fontSize: 11, color: "var(--muted)", fontWeight: 700, display: "block" }}>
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
              <button type="button" className="btn" onClick={() => setCsModalOpen(false)}>
                <X size={12} aria-hidden="true" />
                Đóng
              </button>
              <button type="button" className="btn primary" onClick={saveCsConfig}>
                <Check size={12} aria-hidden="true" />
                Áp dụng
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
