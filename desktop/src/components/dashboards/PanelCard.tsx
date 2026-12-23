//! One dashboard panel card in the 12-column grid.
//!
//! Reads runtime query results directly from `dashboardStore` (no prop drilling
//! of state or callbacks beyond the panel's index/id identity).

import { For, Show, type Component } from "solid-js";
import { useNavigate } from "@solidjs/router";

import { dashboardStore, loadPanelIntoExplore } from "../../store";
import type { DashboardPanel } from "../../dashboards";
import { MetricsChartCanvas, VolumeChartCanvas } from "./DashboardChart";

const KIND_LABELS: Record<DashboardPanel["kind"], string> = {
  metrics: "series",
  stat: "stat",
  volume: "volume",
  table: "table",
};

const PanelCard: Component<{ panel: DashboardPanel; index: number; total: number }> = (props) => {
  const navigate = useNavigate();

  const runtime = () => dashboardStore.state.panelResults[props.panel.id];
  const editing = () => dashboardStore.state.editing;
  const isEditingThis = () => dashboardStore.state.editingPanelId === props.panel.id;

  function openInExplore(): void {
    loadPanelIntoExplore(props.panel, dashboardStore.state.rangeLabel);
    navigate("/explore");
  }

  return (
    <article
      class="dash-panel"
      classList={{
        "dash-panel-editing": isEditingThis(),
        "dash-panel-stat": props.panel.kind === "stat",
      }}
      style={{ "--col-span": String(Math.min(12, Math.max(1, props.panel.col_span || 6))) }}
    >
      <header class="dash-panel-header">
        <div class="dash-panel-title-wrap">
          <h3 class="dash-panel-title" title={props.panel.description || props.panel.title}>
            {props.panel.title}
          </h3>
          <span class="dash-panel-badge">{props.panel.signal}</span>
          <span class="dash-panel-kind">{KIND_LABELS[props.panel.kind]}</span>
          <Show when={runtime()?.elapsedMs !== null && runtime()?.elapsedMs !== undefined}>
            <span class="dash-panel-meta">{Math.round(runtime()!.elapsedMs!)} ms</span>
          </Show>
        </div>

        <div class="dash-panel-actions">
          <button
            type="button"
            class="dash-icon-btn"
            title="Refresh panel"
            aria-label="Refresh panel"
            onClick={() => void dashboardStore.runSinglePanel(props.panel.id)}
          >
            ↻
          </button>
          <button
            type="button"
            class="dash-icon-btn"
            title="Open in Explore"
            aria-label="Open in Explore"
            onClick={openInExplore}
          >
            ↗
          </button>
          <Show when={editing()}>
            <button
              type="button"
              class="dash-icon-btn"
              classList={{ active: isEditingThis() }}
              title="Edit panel"
              onClick={() =>
                dashboardStore.setEditingPanelId(isEditingThis() ? null : props.panel.id)
              }
            >
              Edit
            </button>
            <button
              type="button"
              class="dash-icon-btn"
              title="Move left"
              disabled={props.index === 0}
              onClick={() => dashboardStore.movePanel(props.panel.id, -1)}
            >
              ←
            </button>
            <button
              type="button"
              class="dash-icon-btn"
              title="Move right"
              disabled={props.index >= props.total - 1}
              onClick={() => dashboardStore.movePanel(props.panel.id, 1)}
            >
              →
            </button>
            <button
              type="button"
              class="dash-icon-btn"
              title="Duplicate panel"
              onClick={() => dashboardStore.duplicatePanel(props.panel.id)}
            >
              ⧉
            </button>
            <button
              type="button"
              class="dash-icon-btn dash-icon-danger"
              title="Remove panel"
              onClick={() => dashboardStore.removePanel(props.panel.id)}
            >
              ×
            </button>
          </Show>
        </div>
      </header>

      <Show when={props.panel.description}>
        <p class="dash-panel-desc">{props.panel.description}</p>
      </Show>

      <div class="dash-panel-body">
        <Show when={props.panel.kind === "metrics"}>
          <MetricsChartCanvas data={runtime()?.metrics ?? null} />
          <Show when={(runtime()?.metrics?.truncated ?? 0) > 0}>
            <div class="dash-panel-footnote">
              Showing top {runtime()!.metrics!.series.length} series ({runtime()!.metrics!.truncated} omitted)
            </div>
          </Show>
        </Show>

        <Show when={props.panel.kind === "volume"}>
          <VolumeChartCanvas data={runtime()?.volume ?? null} />
          <Show when={(runtime()?.volume?.total ?? 0) > 0}>
            <div class="dash-panel-footnote">
              {runtime()!.volume!.total.toLocaleString("en-US")} log entries
            </div>
          </Show>
        </Show>

        <Show when={props.panel.kind === "stat" && runtime()?.status === "ready" && runtime()?.stat}>
          <div class="dash-stat-wrap">
            <div
              class="dash-stat-value"
              classList={{
                "dash-stat-warn": runtime()!.stat!.severity === "warn",
                "dash-stat-crit": runtime()!.stat!.severity === "crit",
              }}
            >
              {runtime()!.stat!.display}
            </div>
            <Show when={runtime()!.stat!.columnName}>
              <div class="dash-stat-caption">{runtime()!.stat!.columnName}</div>
            </Show>
          </div>
        </Show>

        <Show when={props.panel.kind === "table" && runtime()?.status === "ready" && runtime()?.table}>
          <div class="dash-table-wrap">
            <table class="dash-table">
              <thead>
                <tr>
                  <For each={runtime()!.table!.columns}>
                    {(col) => <th>{col}</th>}
                  </For>
                </tr>
              </thead>
              <tbody>
                <For each={runtime()!.table!.rows}>
                  {(row) => (
                    <tr>
                      <For each={row}>{(cell) => <td title={cell}>{cell}</td>}</For>
                    </tr>
                  )}
                </For>
              </tbody>
            </table>
            <Show when={runtime()!.table!.totalRows > runtime()!.table!.rows.length}>
              <div class="dash-panel-footnote">
                Showing {runtime()!.table!.rows.length} of {runtime()!.table!.totalRows} rows
              </div>
            </Show>
          </div>
        </Show>

        <Show when={runtime()?.status === "loading"}>
          <div class="dash-panel-state">Loading…</div>
        </Show>

        <Show when={runtime()?.status === "unconfigured"}>
          <div class="dash-panel-state">
            Configure a metric name or SQL query
            <Show when={editing()}>
              {" "}
              <button
                type="button"
                class="dash-link-btn"
                onClick={() => dashboardStore.setEditingPanelId(props.panel.id)}
              >
                Edit panel
              </button>
            </Show>
          </div>
        </Show>

        <Show when={runtime()?.status === "empty"}>
          <div class="dash-panel-state">No data in range</div>
        </Show>

        <Show when={runtime()?.status === "error"}>
          <div class="dash-panel-state dash-panel-error" role="alert">
            {runtime()?.error || "Query failed"}
          </div>
        </Show>
      </div>
    </article>
  );
};

export default PanelCard;
