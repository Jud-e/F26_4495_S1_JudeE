export type Role = "admin" | "nurse";

export interface User { username: string; name: string; role: Role; devices: string[]; online?: boolean }

export interface Device {
  device_id: string; device_type: string; patient_id?: string; unit?: string;
  risk_score: number; risk_reasons?: string[]; model_version?: string; flags: string[]; tips: string[];
  last_seen?: string; vitals: Record<string, number>; isolated?: boolean;
}

export interface HistoryPoint { t: number; score: number }
export interface History { device_id: string; minutes: number; bucket_s: number; raw?: boolean; from: number; to: number; points: HistoryPoint[] }

export interface Alert {
  id: number; device_id: string; device_type?: string; unit?: string; reasons: string[];
  severity: "high" | "medium"; risk_score: number; explanations?: string[]; tips: string[]; at: string;
  ack: { by: string; at: string } | null;
  remediation?: Remediation;
}

export interface Remediation {
  status: "open" | "fixed" | "verified" | "reopened";
  fixed: { by: string; at: string; note: string } | null;
  verified_at: string | null; clean: number; reopens: number;
}

export interface AuditEntry { id: number; at: string; user: string; role: string; action: string; target: string; detail: string }

export type LiveEvent =
  | { type: "snapshot"; devices: Device[]; alerts: Alert[] }
  | { type: "device"; device: Device }
  | { type: "alert"; alert: Alert }
  | { type: "alert_update"; alert: Alert; reopened?: boolean }
  | { type: "audit"; entry: AuditEntry };export interface SummaryFacts {
  period: { days: number; start: string; end: string; timezone: string; bucket: "hour" | "day" };
  alerts: {
    total: number; high: number; medium: number; previous_total: number; change_pct: number | null; unacknowledged: number;
    by_reason: { reason: string; count: number }[];
    by_device: { device_id: string; device_type: string; count: number; high: number }[];
    timeline: { label: string; count: number }[];
    peak: { label: string; count: number } | null;
  };
  remediation: { marked_fixed: number; verified: number; reopened_at_least_once: number; still_open: number; median_minutes_to_fix: number | null };
  actions: { isolations: number; restores: number; isolation_failures: number; failed_logins: number; lockouts: number; exports: number };
  fleet: { devices: number; isolated_now: number; high_risk_now: number };
}

export interface Summary {
  days: number;
  facts: SummaryFacts;
  narrative: { headline: string; findings: string[] };
  source: "ai" | "template";
  model: string | null;
  generated_at: string;
  ai: { enabled: boolean; status: "disabled" | "idle" | "generating" | "ready" | "failed"; model: string | null };
}