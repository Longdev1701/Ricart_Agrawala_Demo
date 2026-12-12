export type JobStatus =
  | "QUEUED"
  | "WAITING"
  | "BLOCKED"
  | "PROCESSING"
  | "SUCCESS"
  | "SEAT_TAKEN"
  | "FAILED"
  | "PARTITION_BLOCKED"
  | "SYNCING";

export interface MovieDto {
  id: number;
  title: string;
  genre: string;
  duration_minutes: number;
  poster_url: string;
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

export interface SeatDto {
  seat_id: number;
  room_id: number;
  label: string;
  status: "AVAILABLE" | "SOLD" | "DOUBLE_BOOKED";
  ticket?: TicketDto | null;
}

export interface BookingJobRecord {
  request_id: string;
  resource: { showtime_id: number; seat_id: number };
  resources?: { showtime_id: number; seat_id: number }[];
  customer_name: string;
  status: JobStatus;
  epoch: number;
  request_ts?: number | null;
  replies_received: number;
  replies_expected: number;
  received_peers: number[];
  pending_peers: number[];
  fencing_token?: number | null;
  lease_remaining_ms?: number | null;
  ticket?: TicketDto | null;
  tickets?: TicketDto[];
  taken_seats?: string[];
  double_booked_seats?: string[];
  error_code?: string | null;
  updated_at?: string;
}

export interface LocalLogEntry {
  seq: number;
  mono_ms: number;
  clock: number;
  kind: string;
  message: string;
}

export interface PeerHealthDto {
  peer_id: number;
  url: string;
  reachable: boolean;
  rtt_ms?: number | null;
  run_id_match: boolean;
  suspected: boolean;
  in_active_members: boolean;
}

export interface ResourceStatusDto {
  resource: { showtime_id: number; seat_id: number };
  state: "RELEASED" | "WANTED" | "HELD";
  active_request_id?: string | null;
  request_ts?: number | null;
  received_peers?: number[];
  pending_peers: number[];
  deferred_peers: number[];
  contention_detected?: boolean;
  lease_remaining_ms?: number | null;
}

export interface NodeStatusDto {
  node_id: number;
  node_label: string;
  bind_addr: string;
  registered_url?: string | null;
  monitor_url: string;
  cluster_connected: boolean;
  run_id: string;
  clock: number;
  epoch: number;
  is_synced: boolean;
  fault_mode: "RA_OFF" | "STRICT_RA" | "FD_LEASE";
  active_fault: "NONE" | "DEAD" | "LAG_TIMEOUT" | "PACKET_LOSS" | "PARTITION";
  cs_mode: "AUTO" | "MANUAL_HOLD";
  cs_hold_ms: number;
  lease_ttl_ms: number;
  demo_fault_controls: boolean;
  active_members: number[];
  replies_expected: number;
  peer_health: PeerHealthDto[];
  resources: ResourceStatusDto[];
  local_ra_logs: LocalLogEntry[];
}

export interface MonitorProbeInfo {
  bind_addr: string;
  lan_urls: string[];
  run_id: string;
  fault_mode?: "RA_OFF" | "STRICT_RA" | "FD_LEASE";
  cs_mode?: "AUTO" | "MANUAL_HOLD";
  cs_hold_ms?: number;
  lease_ttl_ms?: number;
  registered_nodes: Record<string, string>;
  node_labels?: Record<string, string>;
}
