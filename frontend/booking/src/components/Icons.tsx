import React from "react";
import {
  AlertCircle,
  AlertOctagon,
  AlertTriangle,
  ArrowRight,
  Ban,
  Check,
  CheckCircle2,
  Clapperboard,
  Clock,
  CloudOff,
  HeartPulse,
  Loader2,
  Lock,
  Moon,
  OctagonAlert,
  Plug,
  PowerOff,
  RefreshCw,
  RotateCw,
  Search,
  Shield,
  ShieldOff,
  SlidersHorizontal,
  Split,
  Sun,
  Ticket,
  TimerOff,
  Unlock,
  Unplug,
  Wifi,
  X,
  XCircle
} from "lucide-react";
import type { FaultKind, FaultMode, JobStatus } from "../types";

export {
  AlertCircle,
  AlertOctagon,
  AlertTriangle,
  ArrowRight,
  Ban,
  Check,
  CheckCircle2,
  Clapperboard,
  Clock,
  CloudOff,
  HeartPulse,
  Loader2,
  Lock,
  Moon,
  OctagonAlert,
  Plug,
  PowerOff,
  RefreshCw,
  RotateCw,
  Search,
  Shield,
  ShieldOff,
  SlidersHorizontal,
  Split,
  Sun,
  Ticket,
  TimerOff,
  Unlock,
  Unplug,
  Wifi,
  X,
  XCircle
};

interface IconHelperProps {
  size?: number;
  className?: string;
}

export function ModeIcon({
  mode,
  size = 13,
  className
}: IconHelperProps & { mode: FaultMode }): React.ReactElement {
  switch (mode) {
    case "RA_OFF":
      return <ShieldOff size={size} className={className} aria-hidden="true" />;
    case "STRICT_RA":
      return <Shield size={size} className={className} aria-hidden="true" />;
    case "FD_LEASE":
      return <HeartPulse size={size} className={className} aria-hidden="true" />;
  }
}

export function JobStatusIcon({
  status,
  size = 13,
  className
}: IconHelperProps & { status: JobStatus }): React.ReactElement {
  const joinClass = (extra: string) => (className ? `${extra} ${className}` : extra);
  switch (status) {
    case "SUCCESS":
      return <CheckCircle2 size={size} className={className} aria-hidden="true" />;
    case "SEAT_TAKEN":
      return <XCircle size={size} className={className} aria-hidden="true" />;
    case "PROCESSING":
      return <Lock size={size} className={className} aria-hidden="true" />;
    case "WAITING":
      return <Loader2 size={size} className={joinClass("spin")} aria-hidden="true" />;
    case "QUEUED":
      return <Clock size={size} className={className} aria-hidden="true" />;
    case "BLOCKED":
      return <OctagonAlert size={size} className={className} aria-hidden="true" />;
    case "PARTITION_BLOCKED":
      return <Unplug size={size} className={className} aria-hidden="true" />;
    case "SYNCING":
      return <RefreshCw size={size} className={joinClass("spin")} aria-hidden="true" />;
    case "FAILED":
      return <AlertCircle size={size} className={className} aria-hidden="true" />;
  }
}

export function FaultIcon({
  fault,
  isRejoin = false,
  size = 13,
  className
}: IconHelperProps & { fault: FaultKind; isRejoin?: boolean }): React.ReactElement {
  if (isRejoin) {
    return <RotateCw size={size} className={className} aria-hidden="true" />;
  }
  switch (fault) {
    case "NONE":
      return <CheckCircle2 size={size} className={className} aria-hidden="true" />;
    case "DEAD":
      return <PowerOff size={size} className={className} aria-hidden="true" />;
    case "LAG_TIMEOUT":
      return <TimerOff size={size} className={className} aria-hidden="true" />;
    case "PACKET_LOSS":
      return <CloudOff size={size} className={className} aria-hidden="true" />;
    case "PARTITION":
      return <Split size={size} className={className} aria-hidden="true" />;
  }
}
