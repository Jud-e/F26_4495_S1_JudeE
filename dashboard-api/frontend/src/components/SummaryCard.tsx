import { useCallback, useEffect, useState } from "react";
import { api } from "../api";
import { ago } from "../format";
import type { Summary } from "../types";
import { ExportButtons } from "./parts";

const SPANS = [{ days: 1, label: "24 hours" }, { days: 7, label: "7 days" }, { days: 30, label: "30 days" }] as const;

function Bars({ s }: { s: Summary }) {
  const t = s.facts.alerts.timeline;
  const max = Math.max(1, ...t.map((b) => b.count));
  const W = 320, H = 48, gap = 2, bw = Math.max(2, (W - gap * (t.length - 1)) / t.length);
  return (
    <svg className="sumbars" viewBox={`0 0 ${W} ${H + 12}`} role="img"
         aria-label={`Alerts per ${s.facts.period.bucket}: ${t.map((b) => `${b.label} ${b.count}`).join(", ")}`}>
      {t.map((b, i) => {
        const h = b.count ? Math.max(2, (b.count / max) * H) : 1;
        return <rect key={b.label} x={i * (bw + gap)} y={H - h} width={bw} height={h} rx="1.5" opacity={b.count ? 1 : 0.35}><title>{`${b.label}: ${b.count}`}</title></rect>;
      })}
      <line x1="0" x2={W} y1={H + 0.5} y2={H + 0.5} />
      <text x="0" y={H + 11}>{t[0]?.label.slice(5)}</text>
      <text x={W} y={H + 11} textAnchor="end">{t[t.length - 1]?.label.slice(5)}</text>
    </svg>
  );
}

function Figure({ n, l, cls = "" }: { n: string | number; l: string; cls?: string }) {
  return <div className={"fig " + cls}><div className="n">{n}</div><div className="l">{l}</div></div>;
}

/** What happened in the last day, week or month, written for the admin. The counts come from the server; the wording
 *  is a local model's (checked against the counts) or a fixed template. Shown first on the admin overview. */
export default function SummaryCard() {
  const [days, setDays] = useState(7);
  const [s, setS] = useState<Summary | null>(null);
  const [err, setErr] = useState("");
  const [asking, setAsking] = useState(false);

  const load = useCallback(() => api<Summary>(`/api/summary?days=${days}`).then((r) => { setS(r); setErr(""); }).catch((e) => setErr((e as Error).message)), [days]);

  useEffect(() => { setS(null); load(); }, [load]);
  useEffect(() => {                                            // while the model is writing, look again every few seconds
    if (s?.ai.status !== "generating") return;
    const id = setTimeout(load, 4000);
    return () => clearTimeout(id);
  }, [s, load]);

  async function refresh() {
    setAsking(true);
    try { await api(`/api/summary/refresh?days=${days}`, { method: "POST" }); await load(); }
    catch (e) { window.alert((e as Error).message); }
    setAsking(false);
  }

  const f = s?.facts;
  const status = s?.ai.status;
  const badge = !s ? "" : s.source === "ai" ? `AI-written by ${s.model}, numbers checked against the counts`
    : status === "idle" ? "Nothing to describe in this period, so no AI summary was needed"
    : status === "generating" ? "Template wording; the AI summary is being written"
    : status === "failed" ? "Template wording; the AI summary could not be written"
    : "Template wording (no AI model configured)";

  return (
    <section className="panel summary" aria-label="Summary">
      <div className="toolbar">
        <h2 style={{ margin: 0 }}>Summary</h2>
        <div className="period" role="group" aria-label="Summary period">
          {SPANS.map((p) => <button key={p.days} aria-pressed={days === p.days} onClick={() => setDays(p.days)}>{p.label}</button>)}
        </div>
      </div>
      {err && <div className="empty">Could not load the summary: {err}</div>}
      {!s && !err && <div className="empty">Loading…</div>}
      {s && f && (
        <>
          <p className="headline">{s.narrative.headline}</p>
          <ul className="findings">{s.narrative.findings.map((t, i) => <li key={i}>{t}</li>)}</ul>
          <div className="figs">
            <Figure n={f.alerts.total} l="Alerts" />
            <Figure n={f.alerts.high} l="High severity" cls={f.alerts.high ? "crit" : ""} />
            <Figure n={f.alerts.change_pct === null ? "n/a" : `${f.alerts.change_pct > 0 ? "+" : ""}${f.alerts.change_pct}%`} l="vs previous period" />
            <Figure n={f.remediation.verified} l="Verified fixed" />
            <Figure n={f.remediation.still_open} l="Still open" cls={f.remediation.still_open ? "warn" : ""} />
            <Figure n={f.alerts.unacknowledged} l="Not acknowledged" cls={f.alerts.unacknowledged ? "warn" : ""} />
          </div>
          <Bars s={s} />
          <div className="toolbar" style={{ marginTop: 10, marginBottom: 0 }}>
            <span className="note" aria-live="polite">{badge}. Counts as of {ago(s.generated_at)} (times in UTC).</span>
            <span className="actions">
              {s.ai.enabled && <button className="small" disabled={asking || status === "generating"} onClick={refresh}>{status === "generating" ? "Writing…" : "Rewrite with AI"}</button>}
              <ExportButtons path="/api/summary/export" query={`days=${days}`} label="Export" />
            </span>
          </div>
        </>
      )}
    </section>
  );
}
