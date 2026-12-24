import { describe, expect, it } from "vitest";
import { Field, Float64, Int64, List, Struct, Table, Uint8, Utf8, tableFromArrays, vectorFromArray } from "apache-arrow";
import { appendStructuredCapped, decodeStructuredMetricRows, structuredPointFromTail } from "./structuredMetrics";

const descriptor = { id: 1, name: "latency", description: "", unit: "ms", metric_kind: 3, temporality: 2, monotonic: 0, resource_attrs: [], scope_name: "otel", scope_version: "1", scope_attrs: [] };
const common = { descriptor_id: 1, start_unix_nano: 1n, ts_unix_nano: 2n, flags: 0, attributes: [], exemplars: [] };

describe("structured metric boundary", () => {
  it("keeps wire integer scalars as bigint", () => {
    const point = structuredPointFromTail({ tag: 0x55, signal: 1, series_fingerprint: 0xffff_ffff_ffff_ffffn, labels: [], descriptor, point: { value: { type: "ScalarPointV2", value: { tag: 1, ...common, number: { value: { type: "IntegerValueV2", value: { tag: 1, value: -9_007_199_254_740_993n } } } } } } } as any);
    expect(point.kind).toBe("scalar");
    if (point.kind === "scalar") expect(point.number).toEqual({ kind: "integer", value: -9_007_199_254_740_993n });
    expect(point.seriesFingerprint).toBe(0xffff_ffff_ffff_ffffn);
  });

  it("preserves histogram counts and bounds without synthesizing a scalar", () => {
    const point = structuredPointFromTail({ tag: 0x55, signal: 1, series_fingerprint: 1n, labels: [], descriptor, point: { value: { type: "HistogramPointV2", value: { tag: 2, ...common, count: 9_007_199_254_740_993n, has_sum: 1, sum: 4.5, has_min: 0, min: 0, has_max: 1, max: 3, explicit_bounds: [1, 2], bucket_counts: [1n, 2n, 9_007_199_254_740_990n] } } } } as any);
    expect(point).toMatchObject({ kind: "histogram", count: 9_007_199_254_740_993n, sum: 4.5, min: null, max: 3, explicitBounds: [1, 2] });
    expect("value" in point).toBe(false);
  });

  it("decodes nested historical Arrow rows by point kind", () => {
    const table = tableFromArrays({ series_fingerprint: [7n], ts_unix_nano: [12n], descriptor: [{ ...descriptor, metric_kind: 4 }], point: [{ kind: 4, start_unix_nano: 2n, flags: 0, attributes: [], exemplars: [], scalar: null, histogram: null, exponential_histogram: null, summary: { count: 3n, sum: 6, quantiles: [{ quantile: 0.5, value: 2 }] } }] });
    expect(decodeStructuredMetricRows(table as any)).toMatchObject([{ kind: "summary", count: 3n, sum: 6, quantiles: [{ quantile: 0.5, value: 2 }], tsUnixNano: 12n }]);
  });

  it("decodes historical Arrow double scalars with null integer field and Arrow resource_attrs", () => {
    const kvType = new Struct([new Field("key", new Utf8()), new Field("value", new Utf8())]);
    const kvListType = new List(new Field("item", kvType));
    const scalarType = new Struct([
      new Field("kind", new Uint8()),
      new Field("integer", new Int64(), true),
      new Field("float", new Float64(), true),
    ]);
    const pointType = new Struct([
      new Field("kind", new Uint8()),
      new Field("start_unix_nano", new Int64()),
      new Field("flags", new Uint8()),
      new Field("attributes", kvListType),
      new Field("scalar", scalarType, true),
    ]);
    const descType = new Struct([
      new Field("name", new Utf8()),
      new Field("description", new Utf8()),
      new Field("unit", new Utf8()),
      new Field("metric_kind", new Uint8()),
      new Field("temporality", new Uint8()),
      new Field("monotonic", new Uint8()),
      new Field("resource_attrs", kvListType),
      new Field("scope_name", new Utf8()),
      new Field("scope_version", new Utf8()),
      new Field("scope_attrs", kvListType),
    ]);
    const table = new Table({
      series_fingerprint: vectorFromArray([11n, 12n]),
      ts_unix_nano: vectorFromArray([100n, 200n]),
      descriptor: vectorFromArray(
        [
          { name: "gothab_ssr_api_requests_per_render_count", description: "", unit: "", metric_kind: 1, temporality: 0, monotonic: 0, resource_attrs: [{ key: "host", value: "app-1" }, { key: "kind", value: "repo_history" }], scope_name: "", scope_version: "", scope_attrs: [] },
          { name: "int_counter_total", description: "", unit: "", metric_kind: 1, temporality: 0, monotonic: 1, resource_attrs: [{ key: "host", value: "app-2" }], scope_name: "", scope_version: "", scope_attrs: [] },
        ],
        descType,
      ),
      point: vectorFromArray(
        [
          { kind: 1, start_unix_nano: 0n, flags: 0, attributes: [{ key: "route", value: "/repo" }], scalar: { kind: 2, integer: null, float: 11673.5 } },
          { kind: 1, start_unix_nano: 0n, flags: 0, attributes: [], scalar: { kind: 1, integer: 42n, float: null } },
        ],
        pointType,
      ),
    });
    const decoded = decodeStructuredMetricRows(table as any);
    expect(decoded).toHaveLength(2);
    expect(decoded[0]).toMatchObject({
      kind: "scalar",
      number: { kind: "double", value: 11673.5 },
      attributes: [["route", "/repo"]],
      descriptor: {
        name: "gothab_ssr_api_requests_per_render_count",
        resourceAttrs: [["host", "app-1"], ["kind", "repo_history"]],
      },
    });
    expect(decoded[1]).toMatchObject({
      kind: "scalar",
      number: { kind: "integer", value: 42n },
      descriptor: { name: "int_counter_total", resourceAttrs: [["host", "app-2"]] },
    });
  });

  it("decodes historical Arrow exponential-histogram float counts when integer is null", () => {
    const table = tableFromArrays({
      series_fingerprint: [9n],
      ts_unix_nano: [300n],
      descriptor: [{ ...descriptor, metric_kind: 3 }],
      point: [{
        kind: 3,
        start_unix_nano: 0n,
        flags: 0,
        attributes: [],
        exemplars: [],
        scalar: null,
        histogram: null,
        summary: null,
        exponential_histogram: {
          count: { kind: 2, integer: null, float: 12.5 },
          has_sum: 1,
          sum: 30.25,
          has_min: 0,
          min: 0,
          has_max: 0,
          max: 0,
          scale: 2,
          zero_threshold: 0.001,
          zero_count: { kind: 2, integer: null, float: 1.5 },
          positive: { offset: 0, deltas: [1], counts: [{ kind: 2, integer: null, float: 11.0 }] },
          negative: { offset: 0, deltas: [], counts: [] },
          custom_bounds: [],
          reset_hint: 0,
        },
      }],
    });
    const decoded = decodeStructuredMetricRows(table as any);
    expect(decoded).toMatchObject([{
      kind: "exponential-histogram",
      count: { kind: "float", value: 12.5 },
      zeroCount: { kind: "float", value: 1.5 },
      positive: { offset: 0, deltas: [1], counts: [{ kind: "float", value: 11.0 }] },
    }]);
  });

  it("bounds snapshots without merging series", () => {
    const points = [1n, 2n, 3n].map((fp) => structuredPointFromTail({ tag: 0x55, signal: 1, series_fingerprint: fp, labels: [], descriptor, point: { value: { type: "ScalarPointV2", value: { tag: 1, ...common, number: { value: { type: "DoubleValueV2", value: { tag: 2, value: Number(fp) } } } } } } } as any));
    expect(appendStructuredCapped(points.slice(0, 1), points.slice(1), 2).map((p) => p.seriesFingerprint)).toEqual([2n, 3n]);
  });
});
