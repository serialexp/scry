import { describe, expect, it } from "vitest";
import {
  buildMetricsChartSql,
  buildMetricsStatSql,
  chooseMetricsStepMs,
  computeMetricAxisSize,
  defaultMetricChartOptions,
  formatMetricAxisValue,
  isCounterMetricName,
} from "./metricsChart";

describe("counter detection and defaults", () => {
  it("identifies Prometheus/OTel counter suffixes and excludes _created gauges", () => {
    expect(isCounterMetricName("http_requests_total")).toBe(true);
    expect(isCounterMetricName("gothab_ssr_api_requests_per_render_count")).toBe(true);
    expect(isCounterMetricName("gothab_ssr_api_requests_per_render_sum")).toBe(true);
    expect(isCounterMetricName("http_request_duration_seconds_bucket")).toBe(true);

    expect(isCounterMetricName("http_requests_created")).toBe(false);
    expect(isCounterMetricName("process_resident_memory_bytes")).toBe(false);
    expect(isCounterMetricName("go_goroutines")).toBe(false);
    expect(isCounterMetricName("")).toBe(false);
  });

  it("defaults counters to rate + sum and gauges to raw + avg", () => {
    expect(defaultMetricChartOptions("http_requests_total")).toEqual({ rate: true, agg: "sum" });
    expect(defaultMetricChartOptions("go_goroutines")).toEqual({ rate: false, agg: "avg" });
  });
});

describe("chooseMetricsStepMs", () => {
  it("floors rate buckets to 30s on 5m and 15m windows to avoid scrape aliasing", () => {
    expect(chooseMetricsStepMs(5 * 60_000, false)).toBe(5_000);
    expect(chooseMetricsStepMs(5 * 60_000, true)).toBe(30_000);
    expect(chooseMetricsStepMs(15 * 60_000, false)).toBe(10_000);
    expect(chooseMetricsStepMs(15 * 60_000, true)).toBe(30_000);
    expect(chooseMetricsStepMs(60 * 60_000, true)).toBe(30_000);
    expect(chooseMetricsStepMs(24 * 60 * 60_000, true)).toBe(900_000);
    // Zoomed-in 2m range uses 15s floor; sub-minute uses raw step.
    expect(chooseMetricsStepMs(120_000, true)).toBe(15_000);
    expect(chooseMetricsStepMs(30_000, true)).toBe(1_000);
  });
});

describe("rate SQL builders", () => {
  it("builds counter-reset-safe aggregated rate SQL", () => {
    const sql = buildMetricsChartSql({ stepMs: 30_000, agg: "sum", grouped: false, rate: true });
    expect(sql).toContain("LAG(value) OVER (PARTITION BY series_fingerprint ORDER BY ts_unix_nano)");
    expect(sql).toContain("CASE WHEN value >= prev_v THEN value - prev_v WHEN value >= 0 THEN value ELSE 0 END AS dv");
    expect(sql).toContain("SUM(dv) / SUM(dt_s) AS r");
    expect(sql).toContain("SELECT bucket_ns, sum(r) AS v FROM per_series GROUP BY bucket_ns ORDER BY bucket_ns");
    expect(sql).toContain("INTERVAL '30 seconds'");
  });

  it("builds grouped per-series rate SQL without cross-series collapse", () => {
    const sql = buildMetricsChartSql({ stepMs: 30_000, agg: "sum", grouped: true, rate: true });
    expect(sql).toContain("SELECT bucket_ns, fp, r AS v FROM per_series ORDER BY bucket_ns");
  });

  it("builds raw non-rate SQL unchanged", () => {
    const sql = buildMetricsChartSql({ stepMs: 10_000, agg: "avg", grouped: false, rate: false });
    expect(sql).not.toContain("LAG(");
    expect(sql).toContain("avg(value) AS v FROM metrics WHERE point IS NULL GROUP BY bucket_ns");
  });

  it("builds stat rate SQL", () => {
    const sql = buildMetricsStatSql({ agg: "sum", rate: true });
    expect(sql).toContain("LAG(value)");
    expect(sql).toContain("SELECT sum(r) AS v FROM per_series");
  });
});

describe("axis formatting and dynamic width", () => {
  it("formats compact values with optional /s unit", () => {
    expect(formatMetricAxisValue(150_000)).toBe("150k");
    expect(formatMetricAxisValue(1_250_000)).toBe("1.3M");
    expect(formatMetricAxisValue(15.48, true)).toBe("15.48/s");
    expect(formatMetricAxisValue(0, true)).toBe("0/s");
  });

  it("widens axis gutter for longer tick labels", () => {
    expect(computeMetricAxisSize(["0", "50", "100"])).toBe(56);
    expect(computeMetricAxisSize(["0/s", "123.45k/s"])).toBeGreaterThan(70);
  });
});
