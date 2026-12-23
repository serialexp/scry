//! Reusable uPlot canvases for Dashboard panels (Metrics line chart and
//! stacked Log volume histogram).
//!
//! Each canvas keeps its `<div ref={host} />` permanently mounted (toggled via
//! CSS `display`) so `ResizeObserver` never detaches and uPlot instances are
//! cleanly rebuilt/destroyed without leaking canvases.

import { createEffect, onCleanup, onMount, type Component } from "solid-js";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";

import { seriesColor, type MetricsChartData } from "../../metricsChart";
import { severityColor } from "../../severity";
import type { VolumeData } from "../../volume";

const CHART_HEIGHT = 176;

function fmtAxisValue(v: number): string {
  const abs = Math.abs(v);
  if (abs >= 1_000_000_000) return `${(v / 1_000_000_000).toFixed(1)}G`;
  if (abs >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`;
  if (abs >= 1_000) return `${(v / 1_000).toFixed(1)}k`;
  if (Number.isInteger(v)) return String(v);
  return v.toFixed(2).replace(/\.?0+$/, "");
}

function buildMetricsPlot(
  mc: MetricsChartData,
): { data: uPlot.AlignedData; opts: Partial<uPlot.Options> } {
  const xs = mc.buckets.map((ms) => ms / 1000);
  const data: uPlot.AlignedData = [xs, ...mc.series.map((s) => s.points)];
  const series: uPlot.Series[] = [
    {},
    ...mc.series.map((s, i) => ({
      label: s.name || s.key,
      stroke: seriesColor(i),
      width: 1.5,
      points: { show: false },
      spanGaps: false,
    })),
  ];

  return {
    data,
    opts: {
      series,
      cursor: { drag: { x: false, y: false } },
      scales: { x: { time: true } },
      legend: { show: true, live: true },
      axes: [
        { stroke: "#9a9385", grid: { stroke: "#2b2822" }, ticks: { stroke: "#38342b" } },
        {
          size: 48,
          stroke: "#9a9385",
          grid: { stroke: "#2b2822" },
          ticks: { stroke: "#38342b" },
          values: (_u, splits) => splits.map((v) => fmtAxisValue(v)),
        },
      ],
    },
  };
}

function buildVolumePlot(
  vd: VolumeData,
): { data: uPlot.AlignedData; opts: Partial<uPlot.Options> } {
  const xs = vd.buckets.map((ms) => ms / 1000);
  const cumulative: number[][] = [];
  for (let i = 0; i < vd.series.length; i++) {
    const prev = i === 0 ? null : cumulative[i - 1];
    cumulative.push(vd.series[i]!.counts.map((c, b) => c + (prev ? prev[b]! : 0)));
  }
  const order = vd.series.map((_, i) => i).reverse();
  const barsPath = uPlot.paths.bars ? uPlot.paths.bars({ size: [0.85, 80], align: 0 }) : undefined;

  const data: uPlot.AlignedData = [xs, ...order.map((i) => cumulative[i]!)];
  const series: uPlot.Series[] = [
    {},
    ...order.map((i) => {
      const s = vd.series[i]!;
      const color = severityColor(s.label);
      const raw = s.counts;
      return {
        label: s.label,
        stroke: color,
        fill: color,
        width: 0,
        paths: barsPath,
        points: { show: false },
        value: (_u: uPlot, _v: number, _si: number, di: number | null) =>
          di == null ? "" : String(raw[di] ?? 0),
      } as uPlot.Series;
    }),
  ];

  return {
    data,
    opts: {
      series,
      cursor: { drag: { x: false, y: false } },
      scales: { x: { time: true }, y: { range: (_u, _min, max) => [0, max] } },
      legend: { show: true, live: true },
      axes: [
        { stroke: "#9a9385", grid: { stroke: "#2b2822" }, ticks: { stroke: "#38342b" } },
        {
          size: 44,
          stroke: "#9a9385",
          grid: { stroke: "#2b2822" },
          ticks: { stroke: "#38342b" },
          values: (_u, splits) => splits.map((v) => fmtAxisValue(v)),
        },
      ],
    },
  };
}

export const MetricsChartCanvas: Component<{ data: MetricsChartData | null }> = (props) => {
  let host!: HTMLDivElement;
  let plot: uPlot | null = null;
  let ro: ResizeObserver | null = null;

  const width = () => Math.max(200, host?.clientWidth || 360);
  const hasData = () => Boolean(props.data && props.data.buckets.length > 0);

  function destroy(): void {
    plot?.destroy();
    plot = null;
  }

  createEffect(() => {
    const mc = props.data;
    destroy();
    if (!mc || mc.buckets.length === 0 || !host) return;
    const { data, opts } = buildMetricsPlot(mc);
    plot = new uPlot(
      { width: width(), height: CHART_HEIGHT, ...opts } as uPlot.Options,
      data,
      host,
    );
  });

  onMount(() => {
    ro = new ResizeObserver(() => {
      if (plot && host.clientWidth > 0) {
        plot.setSize({ width: width(), height: CHART_HEIGHT });
      }
    });
    if (host) ro.observe(host);
  });

  onCleanup(() => {
    ro?.disconnect();
    destroy();
  });

  return (
    <div
      ref={host}
      class="dash-chart-host"
      style={{ display: hasData() ? "block" : "none" }}
    />
  );
};

export const VolumeChartCanvas: Component<{ data: VolumeData | null }> = (props) => {
  let host!: HTMLDivElement;
  let plot: uPlot | null = null;
  let ro: ResizeObserver | null = null;

  const width = () => Math.max(200, host?.clientWidth || 360);
  const hasData = () => Boolean(props.data && props.data.buckets.length > 0);

  function destroy(): void {
    plot?.destroy();
    plot = null;
  }

  createEffect(() => {
    const vd = props.data;
    destroy();
    if (!vd || vd.buckets.length === 0 || !host) return;
    const { data, opts } = buildVolumePlot(vd);
    plot = new uPlot(
      { width: width(), height: CHART_HEIGHT, ...opts } as uPlot.Options,
      data,
      host,
    );
  });

  onMount(() => {
    ro = new ResizeObserver(() => {
      if (plot && host.clientWidth > 0) {
        plot.setSize({ width: width(), height: CHART_HEIGHT });
      }
    });
    if (host) ro.observe(host);
  });

  onCleanup(() => {
    ro?.disconnect();
    destroy();
  });

  return (
    <div
      ref={host}
      class="dash-chart-host"
      style={{ display: hasData() ? "block" : "none" }}
    />
  );
};
