//! Live metric samples, bucketed client-side and merged onto a stored chart
//! (D-065).
//!
//! # Why any of this is needed
//!
//! History and live arrive in different shapes. The chart's stored half is
//! **already aggregated**: queryd runs `date_bin(...)` + `avg/sum/min/max/count`
//! and returns one value per (series, bucket). The tail pushes **raw samples**
//! — a timestamp and a float. So the client has to do the server's bucketing
//! and reduction itself for the live half, and it has to do it the *same way*
//! or the newest bucket would visibly jump when a live value is replaced by
//! the stored one on the next refresh.
//!
//! # Accumulate, don't pre-reduce
//!
//! Each (series, bucket) keeps `{sum, count, min, max}` rather than a running
//! reduced value. That is what makes `avg` exact: you cannot average a stream
//! of averages without their counts, and a bucket keeps receiving samples for
//! as long as it is the newest one. From these four numbers every reducer the
//! UI offers is a closed-form read.
//!
//! # The seam: live owns only strictly-newer buckets
//!
//! History covers up to some newest bucket `H`. A live sample landing *inside*
//! `H` would give that bucket two competing values — the server's (computed
//! over the whole bucket) and ours (computed over the sliver of it we saw).
//! Ours would be wrong and would flicker. So live only ever contributes
//! buckets **strictly after** `H`; a sample at or before it is dropped. `H`
//! keeps its stored value until the next history refresh, at which point the
//! bucket is complete and correct.
//!
//! This mirrors the logs seam (`store.ts`), and it is best-effort for the same
//! reason: the tail is lossy by construction, so the live tip of the chart is
//! "what is happening right now", not an exact aggregate.

import {
  MAX_SERIES,
  fpHex,
  labelsToName,
  type AggFn,
  type MetricSeriesLine,
  type MetricsChartData,
} from "./metricsChart";
import type { TailSample } from "./protocol/tail";

/** Per-(series, bucket) accumulator. Enough state to answer any `AggFn`
 *  exactly, unlike a single running reduced value. */
export interface BucketAcc {
  sum: number;
  count: number;
  min: number;
  max: number;
}

/** Per-(series, bucket) rate accumulator for counter derivatives. */
export interface RateAcc {
  dv: number;
  dtSec: number;
}

/** Reduce one accumulator with `agg`. `count` is the sample count, which is
 *  exactly what the server's `count(value)` returns for the same bucket. */
export function reduceAcc(acc: BucketAcc, agg: AggFn): number {
  switch (agg) {
    case "avg":
      return acc.count === 0 ? 0 : acc.sum / acc.count;
    case "sum":
      return acc.sum;
    case "min":
      return acc.min;
    case "max":
      return acc.max;
    case "count":
      return acc.count;
  }
}

/** The bucket a timestamp falls in, as unix **ms**, floored to `stepMs`.
 *  Matches DataFusion's `date_bin` origin (the unix epoch). */
export function bucketOf(tsUnixNano: bigint, stepMs: number): number {
  const ms = Number(tsUnixNano / 1_000_000n);
  return Math.floor(ms / stepMs) * stepMs;
}

/** The legend/identity key for a live sample, matching what
 *  `decodeMetricsChart` builds for the stored half: the fingerprint hex when
 *  grouped, the single aggregate line otherwise. */
export function liveSeriesKey(sample: TailSample, grouped: boolean): string {
  return grouped ? fpHex(sample.seriesFingerprint) : "agg";
}

/**
 * A rolling set of live buckets: `seriesKey → bucketMs → BucketAcc`.
 *
 * Deliberately dumb and synchronous — the store owns when to feed it and when
 * to re-derive a chart, so all the ordering and throttling policy lives in one
 * place and this stays trivially testable.
 */
export class LiveBuckets {
  private series = new Map<string, Map<number, BucketAcc>>();
  /** Per-series rate buckets (`fpHex -> bucketMs -> {dv, dtSec}`) used when
   *  the chart is in rate mode. */
  private rateSeries = new Map<string, Map<number, RateAcc>>();
  /** Most recent sample per fingerprint, kept even at/before the seam so the
   *  first post-seam sample has a baseline for delta calculation. */
  private lastByFp = new Map<string, { tsNs: bigint; value: number }>();
  /** Legend labels seen on the wire, so a series that appears *only* in the
   *  live half still gets a readable name instead of a bare fingerprint. */
  private names = new Map<string, string>();

  /** Number of distinct series currently held (for tests + diagnostics). */
  get seriesCount(): number {
    return Math.max(this.series.size, this.rateSeries.size);
  }

  /** Drop everything — a new query, a signal change, a stopped stream. */
  clear(): void {
    this.series.clear();
    this.rateSeries.clear();
    this.lastByFp.clear();
    this.names.clear();
  }

  /**
   * Fold one sample in. `seamBucket` is the newest bucket the stored history
   * covers; a sample at or before it is **dropped**, because history already
   * accounts for that bucket and does so over the whole of it.
   *
   * Pass `null` when there is no history at all (an empty result): then every
   * bucket is live-owned, since nothing else claims one.
   */
  push(
    sample: TailSample,
    stepMs: number,
    grouped: boolean,
    seamBucket: number | null,
    rate = false,
  ): boolean {
    if (stepMs <= 0) return false;
    const fp = fpHex(sample.seriesFingerprint);
    const prev = this.lastByFp.get(fp);
    if (!prev || sample.tsUnixNano > prev.tsNs) {
      this.lastByFp.set(fp, { tsNs: sample.tsUnixNano, value: sample.value });
    }

    const bucket = bucketOf(sample.tsUnixNano, stepMs);
    if (seamBucket !== null && bucket <= seamBucket) return false;

    if (rate) {
      if (!prev || sample.tsUnixNano <= prev.tsNs) return false;
      const dv =
        sample.value >= prev.value
          ? sample.value - prev.value
          : sample.value >= 0
            ? sample.value
            : 0;
      const dtSec = Number(sample.tsUnixNano - prev.tsNs) / 1e9;
      if (!(dtSec > 0)) return false;

      let buckets = this.rateSeries.get(fp);
      if (!buckets) {
        buckets = new Map();
        this.rateSeries.set(fp, buckets);
      }
      const acc = buckets.get(bucket);
      if (acc === undefined) {
        buckets.set(bucket, { dv, dtSec });
      } else {
        acc.dv += dv;
        acc.dtSec += dtSec;
      }
      if (grouped && !this.names.has(fp)) {
        const name = liveSampleName(sample);
        if (name !== "") this.names.set(fp, name);
      }
      return true;
    }

    const key = liveSeriesKey(sample, grouped);
    let buckets = this.series.get(key);
    if (!buckets) {
      buckets = new Map();
      this.series.set(key, buckets);
    }
    const acc = buckets.get(bucket);
    if (acc === undefined) {
      buckets.set(bucket, {
        sum: sample.value,
        count: 1,
        min: sample.value,
        max: sample.value,
      });
    } else {
      acc.sum += sample.value;
      acc.count += 1;
      if (sample.value < acc.min) acc.min = sample.value;
      if (sample.value > acc.max) acc.max = sample.value;
    }

    if (grouped && !this.names.has(key)) {
      const name = liveSampleName(sample);
      if (name !== "") this.names.set(key, name);
    }
    return true;
  }

  /** Forget buckets that start before `minBucketMs` — the chart's window has
   *  slid and they are off the left edge. Series left with no buckets are
   *  dropped so the legend doesn't accumulate ghosts. */
  evictBefore(minBucketMs: number): void {
    for (const [key, buckets] of this.series) {
      for (const b of Array.from(buckets.keys())) {
        if (b < minBucketMs) buckets.delete(b);
      }
      if (buckets.size === 0) {
        this.series.delete(key);
        if (!this.rateSeries.has(key)) this.names.delete(key);
      }
    }
    for (const [key, buckets] of this.rateSeries) {
      for (const b of Array.from(buckets.keys())) {
        if (b < minBucketMs) buckets.delete(b);
      }
      if (buckets.size === 0) {
        this.rateSeries.delete(key);
        if (!this.series.has(key)) this.names.delete(key);
      }
    }
  }

  /** A legend label observed on the wire for `key`, if any. */
  nameFor(key: string): string | undefined {
    return this.names.get(key);
  }

  /** Snapshot as plain maps, for merging and for tests. */
  snapshot(): Map<string, Map<number, BucketAcc>> {
    return this.series;
  }

  /** Per-series rate snapshot (`fpHex -> bucketMs -> RateAcc`). */
  rateSnapshot(): Map<string, Map<number, RateAcc>> {
    return this.rateSeries;
  }
}

/**
 * Build a legend label from a live sample's labels.
 *
 * Delegates to the stored half's `labelsToName` so a series named from the
 * wire is indistinguishable from one named by the `decodeSeriesNames` lookup.
 * They *can* both happen in one legend — `decodeSeriesNames` only resolves the
 * fingerprints its own (bounded) query returned, so a chart routinely mixes
 * resolved `{k="v"}` names with bare `#fp` fallbacks — and two spellings of the
 * same series would read as two different series.
 *
 * `__name__` is dropped, as it is there: it is the chart's subject, identical
 * on every line. Returns `""` when nothing distinguishing is left.
 */
export function liveSampleName(sample: TailSample): string {
  return labelsToName(sample.labels);
}

/**
 * Merge live buckets onto a stored chart, returning a new `MetricsChartData`.
 *
 * The stored half is never modified: every bucket it already has keeps its
 * server-computed value. Live contributes only buckets it owns (already
 * enforced on the way in by `LiveBuckets.push`), extending the axis to the
 * right and extending existing lines — or adding a line for a series that has
 * only appeared since the query ran.
 *
 * `history` may be `null` (no query has completed yet), in which case the
 * result is built entirely from live buckets.
 */
export function mergeLiveIntoChart(
  history: MetricsChartData | null,
  live: LiveBuckets,
  agg: AggFn,
  stepMs: number,
  grouped = false,
  rate = history?.rate === true,
): MetricsChartData | null {
  const snapshot = rate ? live.rateSnapshot() : live.snapshot();
  if (history === null && snapshot.size === 0) return null;

  const step = history?.stepMs ?? stepMs;
  const bucketSet = new Set<number>(history?.buckets ?? []);
  for (const buckets of snapshot.values()) {
    for (const b of buckets.keys()) bucketSet.add(b);
  }
  const allBuckets = Array.from(bucketSet).sort((a, b) => a - b);
  const bucketIndex = new Map<number, number>();
  allBuckets.forEach((b, i) => bucketIndex.set(b, i));

  // Start from the stored lines, re-indexed onto the widened axis.
  const lines = new Map<string, MetricSeriesLine>();
  for (const s of history?.series ?? []) {
    const points: (number | null)[] = new Array(allBuckets.length).fill(null);
    (history?.buckets ?? []).forEach((b, i) => {
      const at = bucketIndex.get(b);
      if (at !== undefined) points[at] = s.points[i] ?? null;
    });
    lines.set(s.key, { key: s.key, name: s.name, points });
  }

  // Overlay the live buckets.
  if (rate) {
    const rateSnap = live.rateSnapshot();
    if (grouped) {
      for (const [key, buckets] of rateSnap) {
        let line = lines.get(key);
        if (!line) {
          line = {
            key,
            name: live.nameFor(key) ?? key,
            points: new Array(allBuckets.length).fill(null),
          };
          lines.set(key, line);
        }
        for (const [b, acc] of buckets) {
          const at = bucketIndex.get(b);
          if (at !== undefined && acc.dtSec > 0) line.points[at] = acc.dv / acc.dtSec;
        }
      }
    } else {
      const byBucket = new Map<number, BucketAcc>();
      for (const buckets of rateSnap.values()) {
        for (const [b, acc] of buckets) {
          if (!(acc.dtSec > 0)) continue;
          const r = acc.dv / acc.dtSec;
          const aggAcc = byBucket.get(b);
          if (!aggAcc) {
            byBucket.set(b, { sum: r, count: 1, min: r, max: r });
          } else {
            aggAcc.sum += r;
            aggAcc.count += 1;
            if (r < aggAcc.min) aggAcc.min = r;
            if (r > aggAcc.max) aggAcc.max = r;
          }
        }
      }
      if (byBucket.size > 0) {
        let line = lines.get("agg");
        if (!line) {
          line = {
            key: "agg",
            name: "rate/s",
            points: new Array(allBuckets.length).fill(null),
          };
          lines.set("agg", line);
        }
        for (const [b, acc] of byBucket) {
          const at = bucketIndex.get(b);
          if (at !== undefined) line.points[at] = reduceAcc(acc, agg);
        }
      }
    }
  } else {
    for (const [key, buckets] of live.snapshot()) {
      let line = lines.get(key);
      if (!line) {
        // A series that exists only in the live half. Prefer a label seen on
        // the wire; fall back to the key so it is at least identifiable.
        line = {
          key,
          name: key === "agg" ? "value" : (live.nameFor(key) ?? key),
          points: new Array(allBuckets.length).fill(null),
        };
        lines.set(key, line);
      }
      for (const [b, acc] of buckets) {
        const at = bucketIndex.get(b);
        if (at !== undefined) line.points[at] = reduceAcc(acc, agg);
      }
    }
  }

  // Keep the stored ordering (peak-sorted by `decodeMetricsChart`) and append
  // live-only series after it, so colours stay put as lines arrive.
  const ordered: MetricSeriesLine[] = [];
  for (const s of history?.series ?? []) {
    const l = lines.get(s.key);
    if (l) {
      ordered.push(l);
      lines.delete(s.key);
    }
  }
  for (const l of lines.values()) ordered.push(l);

  const kept = ordered.slice(0, MAX_SERIES);
  return {
    buckets: allBuckets,
    series: kept,
    stepMs: step,
    total: history?.total ?? 0,
    truncated: (history?.truncated ?? 0) + (ordered.length - kept.length),
    rate,
  };
}
