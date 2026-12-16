import React, { forwardRef, memo, useCallback, useEffect, useImperativeHandle, useRef, useState } from "react";
import type { ConnectivityReportDto, FlyingPacketType, ObservedNode } from "../types";
import { Network } from "./Icons";

const NODE_RADIUS = 22;
const NODE_POS: Record<number, { x: number; y: number }> = {
  1: { x: 88, y: 66 },
  2: { x: 222, y: 66 },
  3: { x: 222, y: 162 },
  4: { x: 88, y: 162 }
};
const STORAGE_BOX = { x: 334, y: 46, w: 146, h: 52 };

interface FlyingPacket {
  id: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  type: FlyingPacketType;
  start: number;
  duration: number;
}

export interface TopologyPanelHandle {
  flashPacket: (fromId: number, toTarget: number | "STORAGE", type: FlyingPacketType) => void;
}

interface TopologyPanelProps {
  light: boolean;
  nodes: ObservedNode[];
  conn: ConnectivityReportDto | null;
  nodeLabels?: Record<string, string>;
  ingestEnabled: boolean;
  monitorPort: string;
  onOpenNode: (rawUrl?: string) => void;
}

function shortHost(rawUrl?: string): string {
  if (!rawUrl) return "";
  return rawUrl.replace(/^https?:\/\//, "").replace(/:8080$/, "");
}

function computeSegment(fromId: number, toTarget: number | "STORAGE") {
  const a = NODE_POS[fromId];
  if (!a) return null;
  if (toTarget === "STORAGE") {
    const tx = STORAGE_BOX.x - 4;
    const ty = Math.max(STORAGE_BOX.y + 10, Math.min(STORAGE_BOX.y + STORAGE_BOX.h - 10, a.y));
    const dx = tx - a.x;
    const dy = ty - a.y;
    const dist = Math.hypot(dx, dy) || 1;
    return {
      x1: a.x + (dx / dist) * (NODE_RADIUS + 2),
      y1: a.y + (dy / dist) * (NODE_RADIUS + 2),
      x2: tx,
      y2: ty
    };
  }
  const b = NODE_POS[toTarget];
  if (!b) return null;
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const dist = Math.hypot(dx, dy) || 1;
  const ux = dx / dist;
  const uy = dy / dist;
  const nx = -uy;
  const ny = ux;
  const lane = 4.5;
  return {
    x1: a.x + ux * (NODE_RADIUS + 2) + nx * lane,
    y1: a.y + uy * (NODE_RADIUS + 2) + ny * lane,
    x2: b.x - ux * (NODE_RADIUS + 4) + nx * lane,
    y2: b.y - uy * (NODE_RADIUS + 4) + ny * lane
  };
}

/** Isolated 60fps SVG packet layer: ONLY this `<g>` re-renders during requestAnimationFrame. */
const PacketLayer = forwardRef<TopologyPanelHandle>(function PacketLayer(_props, ref) {
  const packetsRef = useRef<FlyingPacket[]>([]);
  const rafRef = useRef<number | null>(null);
  const [, setAnimTick] = useState(0);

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
    (fromId: number, toTarget: number | "STORAGE", type: FlyingPacketType) => {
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

  useImperativeHandle(ref, () => ({ flashPacket }), [flashPacket]);

  useEffect(() => {
    return () => {
      if (rafRef.current != null) cancelAnimationFrame(rafRef.current);
    };
  }, []);

  const now = performance.now();
  if (packetsRef.current.length === 0) return null;

  return (
    <g>
      {packetsRef.current.map((p) => {
        const tRaw = Math.max(0, Math.min(1, (now - p.start) / p.duration));
        const t = 1 - Math.pow(1 - tRaw, 2);
        const cx = p.x1 + (p.x2 - p.x1) * t;
        const cy = p.y1 + (p.y2 - p.y1) * t;
        const col =
          p.type === "DB"
            ? "#16a34a"
            : p.type === "JOIN"
            ? "#2563eb"
            : p.type === "REQUEST"
            ? "#0284c7"
            : "#7c3aed";
        const mk =
          p.type === "DB"
            ? "url(#arr-db)"
            : p.type === "JOIN"
            ? "url(#arr-join)"
            : p.type === "REQUEST"
            ? "url(#arr-req)"
            : "url(#arr-rep)";
        return (
          <g key={p.id}>
            <line x1={p.x1} y1={p.y1} x2={p.x2} y2={p.y2} stroke={col} strokeOpacity="0.35" strokeWidth="1.6" markerEnd={mk} />
            <line x1={p.x1} y1={p.y1} x2={cx} y2={cy} stroke={col} strokeWidth="2.4" strokeLinecap="round" />
            <circle cx={cx} cy={cy} r="3.8" fill="#ffffff" stroke={col} strokeWidth="2" />
          </g>
        );
      })}
    </g>
  );
});

const TopologyPanelInner = forwardRef<TopologyPanelHandle, TopologyPanelProps>(function TopologyPanel(
  { light, nodes, conn, nodeLabels, ingestEnabled, monitorPort, onOpenNode },
  ref
) {
  const dbReady = conn?.db_ready ?? false;
  const zoneBg = light ? "#ffffff" : "#111827";
  const zoneBorder = light ? "#e2e8f0" : "#1f2937";
  const labelMuted = light ? "#64748b" : "#8b9bb4";
  const textPrimary = light ? "#0f172a" : "#f1f5f9";
  const textSecondary = light ? "#475569" : "#94a3b8";

  return (
    <div className="panel" style={{ flex: 1, minHeight: 0 }}>
      <div className="panel-hd">
        <div className="panel-title">
          <Network size={14} aria-hidden="true" />
          <span>Topology P2P</span>
        </div>
        <div className="topo-legend" aria-label="Chú thích luồng gói tin">
          <span className="topo-legend-item">
            <span className="status-dot req" />
            REQ
          </span>
          <span className="topo-legend-item">
            <span className="status-dot rep" />
            REP
          </span>
          <span className="topo-legend-item">
            <span className="status-dot ok" />
            DB
          </span>
        </div>
      </div>
      <div className="topo-wrap">
        <svg viewBox="0 0 496 220" preserveAspectRatio="xMidYMid meet" style={{ width: "100%", height: "100%" }}>
          <defs>
            <marker id="arr-req" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto">
              <path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#0284c7" />
            </marker>
            <marker id="arr-rep" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto">
              <path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#7c3aed" />
            </marker>
            <marker id="arr-db" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto">
              <path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#16a34a" />
            </marker>
            <marker id="arr-join" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto">
              <path d="M 0 1.5 L 9.5 5 L 0 8.5 z" fill="#2563eb" />
            </marker>
          </defs>

          {/* Left Zone: P2P Full-Mesh (clean subtle surface, no nested dashed box) */}
          <rect x="6" y="8" width="298" height="204" rx="10" fill={zoneBg} stroke={zoneBorder} strokeWidth="1" />
          <text x="20" y="25" fill={labelMuted} fontSize="9.5" fontWeight="700" letterSpacing="0.06em">
            4 PEER MESH · P2P
          </text>

          {/* 6 bi-directional mesh links */}
          {[1, 2, 3, 4].map((i) =>
            [1, 2, 3, 4]
              .filter((j) => j > i)
              .map((j) => {
                const a = NODE_POS[i];
                const b = NODE_POS[j];
                const dx = b.x - a.x;
                const dy = b.y - a.y;
                const dist = Math.hypot(dx, dy) || 1;
                const x1 = a.x + (dx / dist) * (NODE_RADIUS + 2);
                const y1 = a.y + (dy / dist) * (NODE_RADIUS + 2);
                const x2 = b.x - (dx / dist) * (NODE_RADIUS + 2);
                const y2 = b.y - (dy / dist) * (NODE_RADIUS + 2);
                const ok = Boolean(
                  conn?.mesh_matrix?.[String(i)]?.[String(j)] && conn?.mesh_matrix?.[String(j)]?.[String(i)]
                );
                return (
                  <g key={`${i}-${j}`}>
                    <line
                      x1={x1}
                      y1={y1}
                      x2={x2}
                      y2={y2}
                      stroke={ok ? (light ? "#cbd5e1" : "#334155") : "#ef4444"}
                      strokeWidth={ok ? "1.35" : "1.6"}
                      strokeDasharray={ok ? undefined : "4 4"}
                    />
                    {ok && (
                      <line
                        x1={x1}
                        y1={y1}
                        x2={x2}
                        y2={y2}
                        stroke={light ? "rgba(37, 99, 235, 0.25)" : "rgba(56, 189, 248, 0.28)"}
                        strokeWidth="1.2"
                        className="mesh-live"
                      />
                    )}
                  </g>
                );
              })
          )}

          <PacketLayer ref={ref} />

          {/* 4 Peer Nodes */}
          {[1, 2, 3, 4].map((i) => {
            const obs = nodes.find((n) => n.node_id === i);
            const c = conn?.nodes.find((n) => n.node_id === i);
            const registered = Boolean(c?.url);
            const alive = Boolean(c?.monitor_reachable && c?.active_fault !== "DEAD");
            const lastRaState = obs?.state ?? "RELEASED";
            const stroke = !registered
              ? light
                ? "#cbd5e1"
                : "#334155"
              : !alive
              ? "#dc2626"
              : lastRaState === "HELD"
              ? "#16a34a"
              : lastRaState === "WANTED"
              ? "#d97706"
              : light
              ? "#94a3b8"
              : "#475569";
            const fill = !registered
              ? light
                ? "#f8fafc"
                : "#0f172a"
              : !alive
              ? light
                ? "#fef2f2"
                : "rgba(220,38,38,0.18)"
              : lastRaState === "HELD"
              ? light
                ? "#f0fdf4"
                : "rgba(22,163,74,0.22)"
              : lastRaState === "WANTED"
              ? light
                ? "#fffbeb"
                : "rgba(217,119,6,0.22)"
              : light
              ? "#ffffff"
              : "#1e293b";
            const pos = NODE_POS[i];
            const lbl = c?.node_label || nodeLabels?.[String(i)] || "";
            const ipOnly = shortHost(c?.url);
            const idCaption = lbl ? (lbl.length > 11 ? lbl.slice(0, 11) + "…" : lbl) : ipOnly;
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
              : `C${obs?.clock ?? 0}`;
            const subColor = !alive && registered
              ? "#dc2626"
              : lastRaState === "HELD"
              ? light ? "#15803d" : "#4ade80"
              : lastRaState === "WANTED"
              ? light ? "#b45309" : "#fbbf24"
              : textSecondary;

            return (
              <g
                key={i}
                role={registered ? "button" : undefined}
                tabIndex={registered ? 0 : undefined}
                style={{ cursor: registered ? "pointer" : "default" }}
                onClick={() => onOpenNode(c?.url)}
                onKeyDown={(e) => (e.key === "Enter" || e.key === " ") && onOpenNode(c?.url)}
              >
                <title>{registered ? `N${i} (${lbl || ipOnly}) — Bấm để mở giao diện Node` : `Node ${i}: chưa đăng ký`}</title>
                {alive && lastRaState === "WANTED" && (
                  <circle
                    cx={pos.x}
                    cy={pos.y}
                    r={NODE_RADIUS + 5}
                    fill="none"
                    stroke="#f59e0b"
                    strokeWidth="1.8"
                    strokeDasharray="5 4"
                    className="halo-wanted"
                  />
                )}
                {alive && lastRaState === "HELD" && (
                  <circle cx={pos.x} cy={pos.y} r={NODE_RADIUS + 2} fill="none" stroke="#22c55e" className="halo-held-ripple" />
                )}
                <circle
                  cx={pos.x}
                  cy={pos.y}
                  r={NODE_RADIUS}
                  fill={fill}
                  stroke={stroke}
                  strokeWidth={lastRaState !== "RELEASED" || !alive ? "2.2" : "1.6"}
                  strokeDasharray={!registered ? "3 3" : undefined}
                />
                {/* Tiny alive status dot on top-right edge */}
                {registered && (
                  <circle
                    cx={pos.x + 15}
                    cy={pos.y - 15}
                    r="3.6"
                    fill={alive ? "#16a34a" : "#dc2626"}
                    stroke={zoneBg}
                    strokeWidth="1.4"
                  />
                )}
                <text x={pos.x} y={pos.y - 1} fill={textPrimary} fontSize="12" fontWeight="700" textAnchor="middle">
                  N{i}
                </text>
                <text x={pos.x} y={pos.y + 11} fill={subColor} fontSize="8" fontWeight="700" textAnchor="middle">
                  {innerSub}
                </text>
                {(lastRaState === "WANTED" || lastRaState === "HELD") && obs?.request_ts != null ? (
                  <>
                    <rect
                      x={pos.x - 20}
                      y={pos.y + NODE_RADIUS + 4}
                      width="40"
                      height="13"
                      rx="6.5"
                      fill={!alive ? "#dc2626" : lastRaState === "HELD" ? "#16a34a" : "#d97706"}
                    />
                    <text x={pos.x} y={pos.y + NODE_RADIUS + 13} fill="#ffffff" fontSize="8" fontWeight="700" textAnchor="middle">
                      ({obs.request_ts},{i})
                    </text>
                  </>
                ) : registered && idCaption ? (
                  <text x={pos.x} y={pos.y + NODE_RADIUS + 13} fill={labelMuted} fontSize="8.2" fontWeight="600" textAnchor="middle">
                    {idCaption}
                  </text>
                ) : null}
              </g>
            );
          })}

          {/* Right Zone: Laptop 5 (Monitor & Storage) — clean, 2 stacked blocks only */}
          <rect x="318" y="8" width="172" height="204" rx="10" fill={zoneBg} stroke={zoneBorder} strokeWidth="1" />
          <text x="334" y="25" fill={labelMuted} fontSize="9.5" fontWeight="700" letterSpacing="0.06em">
            LAPTOP 5 · :{monitorPort}
          </text>

          {/* Block 1: Monitor & Storage API */}
          <g>
            <title>Stateless Storage Gateway &amp; Monitor Collector — tuyệt đối không khóa CS</title>
            <rect
              x={STORAGE_BOX.x}
              y={STORAGE_BOX.y}
              width={STORAGE_BOX.w}
              height={STORAGE_BOX.h}
              rx="8"
              fill={light ? "#f8fafc" : "#151e2e"}
              stroke={light ? "#cbd5e1" : "#334155"}
              strokeWidth="1"
            />
            <text x="407" y="67" fill={textPrimary} fontSize="10.5" fontWeight="700" textAnchor="middle">
              Monitor &amp; Storage
            </text>
            <circle cx="364" cy="83" r="3" fill={ingestEnabled ? "#16a34a" : "#d97706"} />
            <text x="411" y="86.5" fill={textSecondary} fontSize="8.5" fontWeight="600" textAnchor="middle">
              Log {ingestEnabled ? "ON" : "OFF"} · Stateless
            </text>
          </g>

          {/* Connector arrow to PG */}
          <line
            x1="407"
            y1="98"
            x2="407"
            y2="134"
            stroke={dbReady ? "#16a34a" : "#dc2626"}
            strokeWidth="1.6"
            markerEnd="url(#arr-db)"
          />

          {/* Block 2: PostgreSQL local */}
          <g>
            <title>PostgreSQL loopback 127.0.0.1 (đóng cổng LAN 5432, pool=15)</title>
            <rect
              x="334"
              y="138"
              width="146"
              height="56"
              rx="8"
              fill={dbReady ? (light ? "#f0fdf4" : "rgba(22,163,74,0.14)") : light ? "#fef2f2" : "rgba(220,38,38,0.16)"}
              stroke={dbReady ? (light ? "#86efac" : "rgba(34,197,94,0.45)") : "#ef4444"}
              strokeWidth="1"
            />
            <text
              x="407"
              y="161"
              fill={dbReady ? (light ? "#14532d" : "#86efac") : light ? "#991b1b" : "#fca5a5"}
              fontSize="11"
              fontWeight="700"
              textAnchor="middle"
            >
              PostgreSQL
            </text>
            <text x="407" y="178" fill={textSecondary} fontSize="8.5" fontWeight="600" textAnchor="middle">
              127.0.0.1 · pool 15 · {dbReady ? "READY" : "DOWN"}
            </text>
          </g>
        </svg>
      </div>
    </div>
  );
});

export const TopologyPanel = memo(TopologyPanelInner);
