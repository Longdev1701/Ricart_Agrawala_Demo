export interface ShowtimeDto {
  id: number;
  movie_id: number;
  movie_title: string;
  room_id: number;
  room_name: string;
  starts_at: string;
  price_vnd: number;
}

export interface LiveSeatDto {
  seat_id: number;
  label: string;
  db_status: "AVAILABLE" | "SOLD" | "DOUBLE_BOOKED";
  ra_overlay: {
    held_by?: { node_id: number; request_ts: number; request_id: string } | null;
    wanted_by: { node_id: number; request_ts: number; request_id: string }[];
  };
  ticket?: {
    ticket_id: string;
    booked_by_node: number;
    customer_name: string;
  } | null;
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
  resource?: { showtime_id: number; seat_id: number } | null;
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
  active_resource?: { showtime_id: number; seat_id: number } | null;
  request_ts?: number | null;
}

export interface RunSnapshot {
  run_id: string;
  watermark_seq: number;
  ingest_enabled: boolean;
  mutex_status: string;
  mutex_detail: string;
  unique_requests: number;
  unique_replies: number;
  booking_success: number;
  booking_rejected: number;
  booking_error: number;
  nodes: ObservedNode[];
  recent_events: IngestedEvent[];
}

export interface ConnectivityReportDto {
  checked_at: string;
  expected_run_id: string;
  db_ready: boolean;
  ingest_enabled: boolean;
  nodes: {
    node_id: number;
    node_label?: string;
    url: string;
    monitor_reachable: boolean;
    rtt_ms?: number | null;
    run_id?: string | null;
    run_id_match: boolean;
    storage_reachable: boolean;
    epoch?: number | null;
    fault_mode?: string | null;
    active_fault?: string | null;
  }[];
  mesh_matrix: Record<string, Record<string, boolean>>;
  mesh_ok_links: number;
  mesh_total_links: number;
}

export interface MonitorInfoDto {
  bind_addr: string;
  lan_urls: string[];
  run_id: string;
  registered_nodes: Record<string, string>;
  node_labels?: Record<string, string>;
}
