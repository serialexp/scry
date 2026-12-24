import { describe, expect, it } from "vitest";
import { tableFromArrays } from "apache-arrow";
import {
  buildPanelQuery,
  createDefaultPanel,
  createEmptyDashboard,
  decodeLogVolume,
  decodeStatValue,
  decodeTablePreview,
  formatStatNumber,
  groupDashboardsByFolder,
  parseDashboardDocument,
  slugifyDashboardId,
  validateDashboardId,
  type DashboardPanel,
} from "./dashboards";
import { Signal } from "./protocol/constants";

describe("dashboard IDs and document parsing", () => {
  it("validates IDs and rejects traversal or uppercase", () => {
    expect(validateDashboardId("service-red_1")).toBeNull();
    expect(validateDashboardId("")).not.toBeNull();
    expect(validateDashboardId("-bad")).not.toBeNull();
    expect(validateDashboardId("BadCase")).not.toBeNull();
    expect(validateDashboardId("../escape")).not.toBeNull();
    expect(validateDashboardId("a/b")).not.toBeNull();
  });

  it("slugifies human titles cleanly", () => {
    expect(slugifyDashboardId("  API Latency (p99)  ")).toBe("api-latency-p99");
    expect(slugifyDashboardId("---Foo___Bar---")).toBe("foo___bar");
  });

  it("round-trips a valid dashboard document", () => {
    const doc = createEmptyDashboard("API Overview", "Services");
    const parsed = parseDashboardDocument(JSON.stringify(doc));
    expect(parsed.id).toBe("api-overview");
    expect(parsed.folder).toBe("Services");
    expect(parsed.panels).toHaveLength(1);
  });

  it("rejects duplicate panel IDs and unsupported schema versions", () => {
    const doc = createEmptyDashboard("Dup");
    doc.panels.push({ ...doc.panels[0]! });
    expect(() => parseDashboardDocument(JSON.stringify(doc))).toThrow(/duplicate panel id/);

    const badVer = { ...createEmptyDashboard("Old"), version: 2 };
    expect(() => parseDashboardDocument(JSON.stringify(badVer))).toThrow(/unsupported/);
  });
});

describe("folder grouping", () => {
  it("groups unnamed dashboards under General first and sorts alphabetically", () => {
    const groups = groupDashboardsByFolder(
      [
        {
          id: "z",
          name: "Zeta",
          folder: "Infra",
          description: "",
          panel_count: 1,
          updated_at_ms: 1,
          etag: "1",
        },
        {
          id: "a",
          name: "Alpha",
          folder: "",
          description: "",
          panel_count: 2,
          updated_at_ms: 2,
          etag: "2",
        },
        {
          id: "b",
          name: "Beta",
          folder: "Apps",
          description: "",
          panel_count: 3,
          updated_at_ms: 3,
          etag: "3",
        },
      ],
      "",
    );
    expect(groups.map((g) => g.folder)).toEqual(["General", "Apps", "Infra"]);
    expect(groupDashboardsByFolder(groups.flatMap((g) => g.items), "zeta")).toHaveLength(1);
  });
});

describe("panel query builders and decoders", () => {
  const tsMin = 1_700_000_000_000_000_000n;
  const tsMax = tsMin + 3_600_000_000_000n;

  it("returns null for unconfigured metrics panel and builds date_bin SQL when configured", () => {
    const panel = createDefaultPanel("metrics");
    expect(buildPanelQuery(panel, tsMin, tsMax)).toBeNull();

    panel.metric = "http_requests_total";
    panel.agg = "sum";
    panel.grouped = true;
    panel.matchers = [{ name: "service", value: "api" }];
    const built = buildPanelQuery(panel, tsMin, tsMax);
    expect(built).not.toBeNull();
    expect(built!.spec.signal).toBe(Signal.Metrics);
    expect(built!.spec.matchers).toEqual([
      { name: "__name__", value: "http_requests_total" },
      { name: "service", value: "api" },
    ]);
    expect(built!.spec.sql).toContain("sum(value) AS v");
    expect(built!.spec.sql).toContain("GROUP BY fp, bucket_ns");
    expect(built!.rate).toBe(false);
    expect(built!.resolveSeriesNames).toBe(true);

    const ratePanel: DashboardPanel = { ...panel, grouped: false, rate: true };
    const builtRate = buildPanelQuery(ratePanel, tsMin, tsMax)!;
    expect(builtRate.rate).toBe(true);
    expect(builtRate.spec.sql).toContain("LAG(value)");
    expect(builtRate.spec.sql).toContain("sum(r) AS v FROM per_series");
  });

  it("decodes stat values with threshold severities and unit formatting", () => {
    expect(formatStatNumber(1234567, "req")).toBe("1.23M req");
    const tbl = tableFromArrays({ v: new Float64Array([92.4]) });
    const panel: Pick<DashboardPanel, "unit" | "warn_above" | "crit_above"> = {
      unit: "%",
      warn_above: 70,
      crit_above: 90,
    };
    const stat = decodeStatValue(tbl, panel);
    expect(stat.numeric).toBeCloseTo(92.4);
    expect(stat.display).toBe("92.4 %");
    expect(stat.severity).toBe("crit");
  });

  it("decodes log volume histogram buckets", () => {
    const tbl = tableFromArrays({
      bucket_ns: new BigInt64Array([1_700_000_000_000_000_000n, 1_700_000_060_000_000_000n]),
      severity: new Int32Array([9, 17]),
      n: new BigInt64Array([10n, 3n]),
    });
    const vol = decodeLogVolume(tbl, 60_000);
    expect(vol.total).toBe(13);
    expect(vol.buckets).toEqual([1_700_000_000_000, 1_700_000_060_000]);
    expect(vol.series.map((s) => s.label)).toEqual(["INFO", "ERROR"]);
  });

  it("decodes table preview rows with cap", () => {
    const tbl = tableFromArrays({
      service: ["api", "worker", "edge"],
      count: new Int32Array([10, 20, 30]),
    });
    const preview = decodeTablePreview(tbl, 2);
    expect(preview.columns).toEqual(["service", "count"]);
    expect(preview.totalRows).toBe(3);
    expect(preview.rows).toHaveLength(2);
    expect(preview.rows[0]).toEqual(["api", "10"]);
  });
});
