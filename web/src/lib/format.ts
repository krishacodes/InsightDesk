// Pure helpers (unit-tested in src/test/format.test.ts).

import type { Case, Topic } from "../api/types";

export function formatNumber(n: number | null | undefined): string {
  if (n === null || n === undefined || Number.isNaN(n)) return "–";
  return new Intl.NumberFormat("en-IN").format(n);
}

export function formatPercent(fraction: number | null | undefined, digits = 0): string {
  if (fraction === null || fraction === undefined || Number.isNaN(fraction)) return "–";
  return `${(fraction * 100).toFixed(digits)}%`;
}

export function formatDateTime(value: string | null | undefined): string {
  if (!value) return "–";
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return "–";
  return d.toLocaleString(undefined, { day: "2-digit", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" });
}

export function timeAgo(value: string | null | undefined, now: number = Date.now()): string {
  if (!value) return "–";
  const t = new Date(value).getTime();
  if (Number.isNaN(t)) return "–";
  const s = Math.max(0, Math.round((now - t) / 1000));
  if (s < 60) return "just now";
  const m = Math.round(s / 60);
  if (m < 60) return `${m} min ago`;
  const h = Math.round(m / 60);
  if (h < 48) return `${h} h ago`;
  return `${Math.round(h / 24)} d ago`;
}

export function normaliseSentiment(s: string | null | undefined): "positive" | "negative" | "neutral" | "unknown" {
  const v = (s ?? "").toLowerCase();
  if (v.startsWith("pos")) return "positive";
  if (v.startsWith("neg")) return "negative";
  if (v.startsWith("neu")) return "neutral";
  return "unknown";
}

export interface SentimentSummary {
  cases: Record<"positive" | "negative" | "neutral" | "unknown", number>;
  reports: Record<"positive" | "negative" | "neutral" | "unknown", number>;
  totalCases: number;
  totalReports: number;
  avgConfidence: number | null;
}

/** Sentiment per case and weighted by report count (each case = its reports). */
export function summariseSentiment(cases: Case[]): SentimentSummary {
  const blank = () => ({ positive: 0, negative: 0, neutral: 0, unknown: 0 });
  const out: SentimentSummary = { cases: blank(), reports: blank(), totalCases: 0, totalReports: 0, avgConfidence: null };
  let confSum = 0;
  let confN = 0;
  for (const c of cases) {
    const s = normaliseSentiment(c.sentiment);
    const reports = Math.max(1, c.report_count || 1);
    out.cases[s] += 1;
    out.reports[s] += reports;
    out.totalCases += 1;
    out.totalReports += reports;
    if (typeof c.confidence_score === "number") {
      confSum += c.confidence_score;
      confN += 1;
    }
  }
  out.avgConfidence = confN ? confSum / confN : null;
  return out;
}

export interface TopicSentimentRow {
  topic: string;
  positive: number;
  neutral: number;
  negative: number;
}

export function sentimentByTopic(cases: Case[], topics: Topic[]): TopicSentimentRow[] {
  const name = new Map(topics.map((t) => [t.topic_id, t.topic_name]));
  const rows = new Map<string, TopicSentimentRow>();
  for (const c of cases) {
    const topic = (c.topic_id !== null && c.topic_id !== undefined && name.get(c.topic_id)) || "Unassigned";
    const row = rows.get(topic) ?? { topic, positive: 0, neutral: 0, negative: 0 };
    const s = normaliseSentiment(c.sentiment);
    if (s !== "unknown") row[s] += Math.max(1, c.report_count || 1);
    rows.set(topic, row);
  }
  return [...rows.values()].sort((a, b) => b.negative + b.neutral + b.positive - (a.negative + a.neutral + a.positive));
}

export interface VolumeBucket {
  key: string;
  label: string;
  count: number;
}

/**
 * Daily counts -> chart series. Spans longer than `maxDays` are grouped by
 * month, so multi-year data (e.g. Play Store reviews since 2014) stays
 * readable and labels never drop the year.
 */
export function volumeSeries(days: { date: string; count: number }[], maxDays = 120): VolumeBucket[] {
  const valid = days.filter((d) => /^\d{4}-\d{2}-\d{2}/.test(d.date)).sort((a, b) => a.date.localeCompare(b.date));
  if (valid.length === 0) return [];
  const span = (Date.parse(valid[valid.length - 1].date) - Date.parse(valid[0].date)) / 86_400_000;
  if (span <= maxDays) {
    return valid.map((d) => ({ key: d.date, label: `${d.date.slice(8, 10)}/${d.date.slice(5, 7)}`, count: d.count }));
  }
  const months = new Map<string, number>();
  for (const d of valid) months.set(d.date.slice(0, 7), (months.get(d.date.slice(0, 7)) ?? 0) + d.count);
  const names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  return [...months.entries()].map(([ym, count]) => ({
    key: ym,
    label: `${names[Number(ym.slice(5, 7)) - 1]} ${ym.slice(2, 4)}`,
    count,
  }));
}

export type SortDir = "asc" | "desc";

export function sortBy<T>(rows: T[], key: (row: T) => string | number | null | undefined, dir: SortDir): T[] {
  const sign = dir === "asc" ? 1 : -1;
  return [...rows].sort((a, b) => {
    const x = key(a);
    const y = key(b);
    if (x === y) return 0;
    if (x === null || x === undefined) return 1;
    if (y === null || y === undefined) return -1;
    return x < y ? -sign : sign;
  });
}

/** Detector v2 p-value as a plain chance: "how likely is this many reports if nothing were wrong". */
export function formatChance(p: number | null | undefined): string {
  if (p == null || Number.isNaN(p)) return "–";
  if (p < 0.001) return "< 0.1%";
  if (p < 0.01) return `${(p * 100).toFixed(1)}%`;
  return `${Math.round(p * 100)}%`;
}

/** Expected reports per 6-hour window from the detector's baseline. */
export function formatExpected(rate: number | null | undefined): string {
  if (rate == null || Number.isNaN(rate)) return "–";
  return rate < 0.1 ? "< 0.1" : rate.toFixed(1);
}
