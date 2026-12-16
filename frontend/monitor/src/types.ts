export type FaultMode = "RA_OFF" | "STRICT_RA" | "FD_LEASE";
export type CsMode = "AUTO" | "MANUAL_HOLD";
export type FaultKind = "NONE" | "DEAD" | "LAG_TIMEOUT" | "PACKET_LOSS" | "PARTITION";
export type MutexStatus = "OBSERVING" | "PASS" | "INCONCLUSIVE" | "FAIL";
export type SeatDbStatus = "AVAILABLE" | "SOLD" | "DOUBLE_BOOKED";
export type FlyingPacketType = "REQUEST" | "REPLY" | "DB" | "JOIN";

export interface ResourceId {
  showtime_id: number;
  seat_id: number;
}

export interface ShowtimeDto {
  id: number;
  movie_id: number;
  movie_title: string;
  room_id: number;
  room_name: string;
  starts_at: string;
  price_vnd: number;
}

export interface TicketDto {
  ticket_id: string;
  request_id: string;
  showtime_id: number;
  seat_id: number;
  seat_label: string;
  booked_by_node: number;
  customer_name: string;
  price_vnd: number;
  created_at: string;
}

export interface HolderOverlay {
  node_id: number;
  request_ts: number;
  request_id: string;
}

export interface WaiterOverlay {
  node_id: number;
  request_ts: number;
  request_id: string;
}

export interface RaSeatOverlay {
  held_by?: HolderOverlay | null;
  wanted_by: WaiterOverlay[];
}

export interface LiveSeatDto {
  seat_id: number;
  label: string;
  db_status: SeatDbStatus;
  ra_overlay: RaSeatOverlay;
  ticket?: TicketDto | null;
}

export interface LiveSeatMapResponse {
  showtime_id: number;
  run_id: string;
  seats: LiveSeatDto[];
}

export interface TelemetryEvent {
  event_id: string;
  run_id: string;
  node_id: number;
  node_seq: number;
  epoch: number;
  clock: number;
  mono_ms: number;
  kind: string;
  peer_id?: number | null;
  request_id?: string | null;
  message_id?: string | null;
  resource?: ResourceId | null;
  local_time: string;
  data: Record<string, unknown>;
}

export interface IngestedEvent {
  ingest_seq: number;
  event: TelemetryEvent;
}

export interface ObservedNode {
  node_id: number;
  epoch: number;
  clock: number;
  last_node_seq: number;
  seq_gap_detected: boolean;
  last_seen: string;
  active_members: number[];
  state: string;
  active_resource?: ResourceId | null;
  active_resources?: ResourceId[];
  request_ts?: number | null;
  replies_received?: number;
  replies_expected?: number;
  received_peers?: number[];
  pending_peers?: number[];
}

export interface RunSnapshot {
  run_id: string;
  watermark_seq: number;
  ingest_enabled: boolean;
  mutex_status: MutexStatus | string;
  mutex_detail: string;
  unique_requests: number;
  unique_replies: number;
  booking_success: number;
  booking_rejected: number;
  booking_error: number;
  nodes: ObservedNode[];
  overlays: Record<string, RaSeatOverlay>;
  recent_events: IngestedEvent[];
}

export interface RunMetrics {
  run_id: string;
  request_count: number;
  success: number;
  seat_taken: number;
  error: number;
  blocked: number;
  request_msgs: number;
  reply_msgs: number;
  retries: number;
  p50_wait_ms: number;
  p95_wait_ms: number;
  p50_cs_ms: number;
  p95_cs_ms: number;
  cs_check: MutexStatus | string;
}

export interface NodeConnectivityDto {
  node_id: number;
  node_label?: string;
  url: string;
  monitor_reachable: boolean;
  rtt_ms?: number | null;
  run_id?: string | null;
  run_id_match: boolean;
  storage_reachable: boolean;
  epoch?: number | null;
  fault_mode?: FaultMode | string | null;
  active_fault?: FaultKind | string | null;
  last_heartbeat_ms_ago?: number | null;
}

export interface ConnectivityReportDto {
  checked_at: string;
  expected_run_id: string;
  db_ready: boolean;
  ingest_enabled: boolean;
  nodes: NodeConnectivityDto[];
  mesh_matrix: Record<string, Record<string, boolean>>;
  mesh_ok_links: number;
  mesh_total_links: number;
}

export interface MonitorInfoDto {
  bind_addr: string;
  lan_urls: string[];
  run_id: string;
  fault_mode: FaultMode;
  cs_mode: CsMode;
  cs_hold_ms: number;
  lease_ttl_ms: number;
  registered_nodes: Record<string, string>;
  node_labels?: Record<string, string>;
}

export interface WsSnapshotMessage {
  type: "snapshot";
  snapshot: RunSnapshot;
}

export interface WsEventMessage {
  type: "event";
  ingest_seq: number;
  event: TelemetryEvent;
}

export interface WsSeatUpdatedMessage {
  type: "seat_updated";
  run_id?: string;
  showtime_id: number;
  seat_id: number;
  db_status?: SeatDbStatus;
  ticket?: TicketDto | null;
  sandbox_mode?: string;
  node_id?: number;
  success_count?: number;
}

export interface WsClusterUpdatedMessage {
  type: "cluster_updated";
  node_id?: number;
  node_label?: string;
  registered_url?: string;
  peers_version?: number;
  peers?: Record<string, string>;
  node_labels?: Record<string, string>;
}

export interface WsCsConfigUpdatedMessage {
  type: "cs_config_updated";
  target_node_id?: number | null;
  cs_mode?: CsMode;
  cs_hold_ms?: number;
  lease_ttl_ms?: number;
  release_held?: boolean;
}

export interface WsDemoResetMessage {
  type: "demo_reset";
  run_id?: string;
  fault_mode?: FaultMode;
  cs_mode?: CsMode;
  cs_hold_ms?: number;
  lease_ttl_ms?: number;
}

export interface WsIngestToggledMessage {
  type: "ingest_toggled";
  enabled: boolean;
}

export type MonitorWsMessage =
  | WsSnapshotMessage
  | WsEventMessage
  | WsSeatUpdatedMessage
  | WsClusterUpdatedMessage
  | WsCsConfigUpdatedMessage
  | WsDemoResetMessage
  | WsIngestToggledMessage;

export interface DemoResetResponse {
  ok?: boolean;
  error?: string;
  run_id?: string;
  db_truncated?: boolean;
  all_nodes_ok?: boolean;
  nodes?: Record<string, boolean>;
}

export interface CsConfigDraftPayload {
  targetNodeId: number | null;
  csMode: CsMode;
  csHoldMs: number;
  leaseTtlMs: number;
}

export interface SandboxRunResponse {
  mode?: string;
  showtime_id?: number;
  seat_id?: number;
  participants?: number;
  success_count?: number;
  outcomes?: Record<string, string>;
  error?: string;
}
