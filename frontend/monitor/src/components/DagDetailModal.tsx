import React, { useEffect } from "react";
import type { FaultMode, RunMetrics, RunSnapshot } from "../types";
import { AlertOctagon, Eye, ShieldAlert, ShieldCheck, X } from "./Icons";

interface DagDetailModalProps {
  snapshot: RunSnapshot | null;
  metrics: RunMetrics | null;
  faultMode: FaultMode;
  anySeqGap: boolean;
  onClose: () => void;
}

export const DagDetailModal: React.FC<DagDetailModalProps> = ({
  snapshot,
  metrics,
  faultMode,
  anySeqGap,
  onClose
}) => {
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  const status = snapshot?.mutex_status ?? "OBSERVING";
  const detail = snapshot?.mutex_detail ?? "Chưa có dữ liệu kiểm chứng từ Monitor Backend.";
  const ingestEnabled = snapshot?.ingest_enabled ?? true;

  const statusPillClass =
    status === "PASS"
      ? "pill-held"
      : status === "FAIL"
      ? "pill-sold"
      : status === "INCONCLUSIVE"
      ? "pill-wanted"
      : "pill-epoch";

  const StatusIcon =
    status === "PASS"
      ? ShieldCheck
      : status === "FAIL"
      ? AlertOctagon
      : status === "INCONCLUSIVE"
      ? ShieldAlert
      : Eye;

  return (
    <div className="modal-bg" onClick={onClose}>
      <div
        className="modal modal-wide"
        role="dialog"
        aria-modal="true"
        aria-labelledby="dag-detail-title"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="modal-hd">
          <div id="dag-detail-title" className="modal-title">
            <StatusIcon size={16} aria-hidden="true" />
            <span>Kiểm chứng Mutual Exclusion (Causal Happens-Before DAG)</span>
          </div>
          <button type="button" className="btn btn-icon" aria-label="Đóng cửa sổ" onClick={onClose}>
            <X size={13} aria-hidden="true" />
          </button>
        </div>

        <div className="row" style={{ justifyContent: "space-between" }}>
          <div className="row">
            <span className={`pill mono ${statusPillClass}`}>
              <StatusIcon size={11} aria-hidden="true" />
              <span>{status}</span>
            </span>
            <span className="pill pill-epoch mono">Run: {snapshot?.run_id ?? "—"}</span>
            <span className="pill mono">Mode: {faultMode}</span>
          </div>
          <span className="mono" style={{ fontSize: 10, color: "var(--muted)" }}>
            Watermark seq: #{snapshot?.watermark_seq ?? 0}
          </span>
        </div>

        <div className="dag-detail-box">
          <div className="field-label" style={{ marginBottom: 4 }}>
            Chi tiết kết luận DAG
          </div>
          <div style={{ fontSize: 12, lineHeight: 1.45, whiteSpace: "pre-wrap", wordBreak: "break-word" }}>
            {detail}
          </div>
          {(anySeqGap || !ingestEnabled) && (
            <div className="pill pill-wanted" style={{ marginTop: 8 }}>
              <ShieldAlert size={11} aria-hidden="true" />
              <span>
                {!ingestEnabled
                  ? "Collector đang tắt (TC11): không đủ bằng chứng để kết luận PASS"
                  : "Phát hiện khoảng trống node_seq trên ít nhất 1 Node — tránh kết luận sai"}
              </span>
            </div>
          )}
        </div>

        <div className="dag-metrics-grid mono">
          <div className="dag-metric-cell">
            <div className="metric-lbl">Wait p50 / p95</div>
            <div className="dag-metric-val" style={{ color: "var(--accent)" }}>
              {metrics?.p50_wait_ms ?? 0}ms / {metrics?.p95_wait_ms ?? 0}ms
            </div>
          </div>
          <div className="dag-metric-cell">
            <div className="metric-lbl">CS Hold p50 / p95</div>
            <div className="dag-metric-val" style={{ color: "var(--held)" }}>
              {metrics?.p50_cs_ms ?? 0}ms / {metrics?.p95_cs_ms ?? 0}ms
            </div>
          </div>
          <div className="dag-metric-cell">
            <div className="metric-lbl">REQ / REP Logic</div>
            <div className="dag-metric-val">
              <span style={{ color: "var(--req)" }}>{metrics?.request_msgs ?? snapshot?.unique_requests ?? 0}</span>
              {" / "}
              <span style={{ color: "var(--rep)" }}>{metrics?.reply_msgs ?? snapshot?.unique_replies ?? 0}</span>
            </div>
          </div>
          <div className="dag-metric-cell">
            <div className="metric-lbl">Outbox Retries</div>
            <div className="dag-metric-val" style={{ color: (metrics?.retries ?? 0) > 0 ? "var(--wanted)" : "var(--text)" }}>
              {metrics?.retries ?? 0}
            </div>
          </div>
          <div className="dag-metric-cell">
            <div className="metric-lbl">Requests / Blocked</div>
            <div className="dag-metric-val">
              {metrics?.request_count ?? 0} / {metrics?.blocked ?? 0}
            </div>
          </div>
          <div className="dag-metric-cell">
            <div className="metric-lbl">SOLD / REJ / ERR</div>
            <div className="dag-metric-val">
              <span style={{ color: "var(--held)" }}>{metrics?.success ?? snapshot?.booking_success ?? 0}</span>/
              <span style={{ color: "var(--wanted)" }}>{metrics?.seat_taken ?? snapshot?.booking_rejected ?? 0}</span>/
              <span style={{ color: "var(--sold)" }}>{metrics?.error ?? snapshot?.booking_error ?? 0}</span>
            </div>
          </div>
        </div>

        <div className="modal-note">
          <div className="field-label" style={{ marginBottom: 3 }}>
            Nguyên lý kiểm chứng Happens-Before (Không dùng Wall Clock)
          </div>
          <div style={{ fontSize: 11, color: "var(--muted)", lineHeight: 1.45 }}>
            Monitor dựng đồ thị có hướng DAG trên các đỉnh <span className="mono">(node_id, node_seq)</span> kết hợp cạnh
            thứ tự chương trình cục bộ và cạnh thông điệp <span className="mono">REQUEST_SENT → REQUEST_RECEIVED</span>,{" "}
            <span className="mono">REPLY_SENT → REPLY_RECEIVED</span>. Với mọi cặp CS trên cùng ghế, hệ thống xác minh tồn
            tại đúng một đường đi nhân quả nghiêm ngặt <span className="mono">EXIT_CS(A) → ENTER_CS(B)</span> hoặc{" "}
            <span className="mono">EXIT_CS(B) → ENTER_CS(A)</span> mà không tin vào đồng hồ vật lý giữa 4 laptop.
          </div>
        </div>

        <div className="row" style={{ justifyContent: "flex-end" }}>
          <button type="button" className="btn primary" onClick={onClose}>
            <X size={12} aria-hidden="true" />
            <span>Đóng</span>
          </button>
        </div>
      </div>
    </div>
  );
};
