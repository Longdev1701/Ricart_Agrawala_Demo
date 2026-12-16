import React, { useEffect, useState } from "react";
import type { CsConfigDraftPayload, CsMode } from "../types";
import { Check, RefreshCw, SlidersHorizontal, Unlock, X } from "./Icons";

interface CsConfigModalProps {
  initialCsMode: CsMode;
  initialCsHoldMs: number;
  initialLeaseTtlMs: number;
  heldNodeIds: number[];
  busy: boolean;
  onClose: () => void;
  onApply: (payload: CsConfigDraftPayload) => void;
  onReleaseHeld: (targetNodeId: number | null) => void;
}

export const CsConfigModal: React.FC<CsConfigModalProps> = ({
  initialCsMode,
  initialCsHoldMs,
  initialLeaseTtlMs,
  heldNodeIds,
  busy,
  onClose,
  onApply,
  onReleaseHeld
}) => {
  // Local draft state seeded ONLY on mount (when modal opens):
  // WS / polling updates to live config NEVER overwrite user edits in progress (#D5).
  const [draftTargetNode, setDraftTargetNode] = useState<string>("ALL");
  const [draftCsMode, setDraftCsMode] = useState<CsMode>(initialCsMode);
  const [draftHoldSec, setDraftHoldSec] = useState<string>((initialCsHoldMs / 1000).toFixed(1));
  const [draftLeaseSec, setDraftLeaseSec] = useState<string>((initialLeaseTtlMs / 1000).toFixed(1));

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    const parsedHold = Number.parseFloat(draftHoldSec);
    const parsedLease = Number.parseFloat(draftLeaseSec);
    const csHoldMs = Math.round(Math.min(60, Math.max(0, Number.isFinite(parsedHold) ? parsedHold : 0)) * 1000);
    const leaseTtlMs = Math.round(Math.min(60, Math.max(0.5, Number.isFinite(parsedLease) ? parsedLease : 5)) * 1000);
    const targetNodeId = draftTargetNode === "ALL" ? null : Number(draftTargetNode);
    onApply({
      targetNodeId,
      csMode: draftCsMode,
      csHoldMs,
      leaseTtlMs
    });
  };

  const selectedTargetId = draftTargetNode === "ALL" ? null : Number(draftTargetNode);

  return (
    <div className="modal-bg" onClick={onClose}>
      <form
        className="modal"
        role="dialog"
        aria-modal="true"
        aria-labelledby="monitor-cs-title"
        onClick={(e) => e.stopPropagation()}
        onSubmit={handleSubmit}
      >
        <div className="modal-hd">
          <div id="monitor-cs-title" className="modal-title">
            <SlidersHorizontal size={15} aria-hidden="true" />
            <span>Cấu hình CS &amp; Lease TTL</span>
          </div>
          <button type="button" className="btn btn-icon" aria-label="Đóng cửa sổ" onClick={onClose}>
            <X size={13} aria-hidden="true" />
          </button>
        </div>

        <div>
          <label htmlFor="cs-target-select" className="field-label">
            Phạm vi áp dụng
          </label>
          <select
            id="cs-target-select"
            className="select"
            style={{ width: "100%" }}
            value={draftTargetNode}
            onChange={(e) => setDraftTargetNode(e.target.value)}
          >
            <option value="ALL">Toàn cụm (4 Node)</option>
            {[1, 2, 3, 4].map((i) => (
              <option key={i} value={String(i)}>
                Chỉ Node {i}
              </option>
            ))}
          </select>
        </div>

        <div>
          <div className="field-label">Chế độ giữ Critical Section</div>
          <div className="row">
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
        </div>

        <div>
          <label htmlFor="monitor-cs-hold" className="field-label">
            CS Hold (giây — 0s đến 60s)
          </label>
          <input
            id="monitor-cs-hold"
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
          <label htmlFor="monitor-cs-lease" className="field-label">
            CS Lease TTL — T_lease (giây — 0.5s đến 60s, FD_LEASE)
          </label>
          <input
            id="monitor-cs-lease"
            className="input mono"
            type="number"
            min="0.5"
            max="60"
            step="0.5"
            value={draftLeaseSec}
            onChange={(e) => setDraftLeaseSec(e.target.value)}
          />
        </div>

        {heldNodeIds.length > 0 && (
          <div className="modal-note">
            <div style={{ fontSize: 10.5, fontWeight: 700, marginBottom: 4 }}>
              Đang giữ CS: {heldNodeIds.map((id) => `N${id}`).join(", ")}
            </div>
            <button
              type="button"
              className="btn success"
              disabled={busy}
              onClick={() => onReleaseHeld(selectedTargetId)}
            >
              <Unlock size={12} aria-hidden="true" />
              <span>
                {selectedTargetId == null
                  ? "Commit & Thoát CS (Toàn cụm)"
                  : `Commit & Thoát CS (Node ${selectedTargetId})`}
              </span>
            </button>
          </div>
        )}

        <div className="row" style={{ justifyContent: "flex-end", marginTop: 2 }}>
          <button type="button" className="btn" onClick={onClose}>
            <X size={12} aria-hidden="true" />
            <span>Đóng</span>
          </button>
          <button type="submit" className="btn primary" disabled={busy}>
            {busy ? (
              <RefreshCw size={12} className="spin" aria-hidden="true" />
            ) : (
              <Check size={12} aria-hidden="true" />
            )}
            <span>{busy ? "Đang lưu..." : "Áp dụng ngay (Không reset)"}</span>
          </button>
        </div>
      </form>
    </div>
  );
};
