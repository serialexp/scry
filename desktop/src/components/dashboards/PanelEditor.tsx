//! Panel configuration drawer shown while editing a dashboard panel.
//!
//! Reads and mutates `dashboardStore.state.draft` directly (no prop drilling).

import { For, Show, createEffect, type Component } from "solid-js";

import { dashboardStore } from "../../store";
import AutocompleteInput from "../AutocompleteInput";
import { AGG_FNS, defaultMetricChartOptions, type AggFn } from "../../metricsChart";
import { SIGNAL_NAMES, type SignalName } from "../../protocol/constants";
import {
  COL_SPAN_OPTIONS,
  PANEL_KINDS,
  type DashboardMatcher,
  type DashboardPanel,
  type DashboardPanelKind,
} from "../../dashboards";

const PanelEditor: Component = () => {
  const panel = (): DashboardPanel | null => {
    const id = dashboardStore.state.editingPanelId;
    const draft = dashboardStore.state.draft;
    if (!id || !draft) return null;
    return draft.panels.find((p) => p.id === id) ?? null;
  };

  // Warm metadata for autocomplete whenever the edited panel's signal changes.
  createEffect(() => {
    const p = panel();
    if (!p) return;
    void dashboardStore.ensureEditorLabelNames(p.signal);
    if (p.signal === "Metrics" && (p.kind === "metrics" || p.kind === "stat")) {
      void dashboardStore.ensureEditorLabelValues("Metrics", "__name__");
    }
  });

  function applyMetricChange(metric: string): void {
    const p = panel();
    if (!p) return;
    const next: Partial<DashboardPanel> = { metric };
    if (p.rate === undefined) {
      const defaults = defaultMetricChartOptions(metric);
      if (defaults.rate) {
        next.rate = true;
        next.agg = defaults.agg;
      }
    }
    patch(next);
  }

  function patch(changes: Partial<DashboardPanel>): void {
    const p = panel();
    if (!p) return;
    dashboardStore.updatePanel(p.id, changes);
  }

  function changeKind(kind: DashboardPanelKind): void {
    const p = panel();
    if (!p) return;
    const updates: Partial<DashboardPanel> = { kind };
    if (kind === "metrics") updates.signal = "Metrics";
    else if (kind === "volume") updates.signal = "Logs";
    patch(updates);
  }

  function updateMatcher(idx: number, field: keyof DashboardMatcher, value: string): void {
    const p = panel();
    if (!p) return;
    const next = p.matchers.map((m, i) => (i === idx ? { ...m, [field]: value } : m));
    patch({ matchers: next });
  }

  function addMatcher(): void {
    const p = panel();
    if (!p) return;
    patch({ matchers: [...p.matchers, { name: "", value: "" }] });
  }

  function removeMatcher(idx: number): void {
    const p = panel();
    if (!p) return;
    patch({ matchers: p.matchers.filter((_, i) => i !== idx) });
  }

  function parseOptionalNumber(raw: string): number | undefined {
    const trimmed = raw.trim();
    if (trimmed === "") return undefined;
    const n = Number(trimmed);
    return Number.isFinite(n) ? n : undefined;
  }

  return (
    <Show when={panel()}>
      {(p) => (
        <section class="dash-panel-editor" aria-label="Edit panel">
          <div class="dash-editor-head">
            <div>
              <strong>Edit panel</strong>
              <span class="dash-editor-id">{p().id}</span>
            </div>
            <div class="dash-editor-head-actions">
              <button
                type="button"
                class="dash-btn"
                onClick={() => void dashboardStore.runSinglePanel(p().id)}
              >
                Run preview
              </button>
              <button
                type="button"
                class="dash-btn"
                onClick={() => dashboardStore.setEditingPanelId(null)}
              >
                Done
              </button>
            </div>
          </div>

          <div class="dash-editor-grid">
            <label class="dash-field">
              <span>Title</span>
              <input
                type="text"
                value={p().title}
                onInput={(e) => patch({ title: e.currentTarget.value })}
              />
            </label>

            <label class="dash-field">
              <span>Visualization</span>
              <select
                value={p().kind}
                onChange={(e) => changeKind(e.currentTarget.value as DashboardPanelKind)}
              >
                <For each={PANEL_KINDS}>
                  {(k) => <option value={k.kind}>{k.label}</option>}
                </For>
              </select>
            </label>

            <label class="dash-field">
              <span>Signal</span>
              <select
                value={p().signal}
                disabled={p().kind === "metrics" || p().kind === "volume"}
                onChange={(e) => patch({ signal: e.currentTarget.value as SignalName })}
              >
                <For each={SIGNAL_NAMES}>
                  {(sig) => <option value={sig}>{sig}</option>}
                </For>
              </select>
            </label>

            <label class="dash-field">
              <span>Width</span>
              <select
                value={String(p().col_span)}
                onChange={(e) => patch({ col_span: Number(e.currentTarget.value) || 6 })}
              >
                <For each={COL_SPAN_OPTIONS}>
                  {(opt) => <option value={String(opt.value)}>{opt.label}</option>}
                </For>
              </select>
            </label>

            <label class="dash-field dash-field-wide">
              <span>Description</span>
              <input
                type="text"
                placeholder="Optional subtitle or runbook hint"
                value={p().description ?? ""}
                onInput={(e) => patch({ description: e.currentTarget.value || undefined })}
              />
            </label>

            <Show when={p().signal === "Metrics" && (p().kind === "metrics" || p().kind === "stat")}>
              <label class="dash-field">
                <span>Metric (__name__)</span>
                <AutocompleteInput
                  ariaLabel="Metric (__name__)"
                  placeholder="e.g. http_requests_total"
                  value={p().metric ?? ""}
                  options={dashboardStore.editorLabelValues("Metrics", "__name__")}
                  loading={dashboardStore.isEditorMetaLoading("Metrics", "__name__")}
                  onFocus={() => void dashboardStore.ensureEditorLabelValues("Metrics", "__name__")}
                  onInput={applyMetricChange}
                  onSelect={applyMetricChange}
                />
              </label>

              <label class="dash-field">
                <span>Aggregation</span>
                <select
                  value={p().agg ?? "avg"}
                  onChange={(e) => patch({ agg: e.currentTarget.value as AggFn })}
                >
                  <For each={AGG_FNS}>
                    {(fn) => <option value={fn}>{fn}</option>}
                  </For>
                </select>
              </label>

              <label class="dash-field dash-field-checkbox">
                <input
                  type="checkbox"
                  checked={p().rate === true}
                  onChange={(e) => patch({ rate: e.currentTarget.checked })}
                />
                <span>Rate (/s)</span>
              </label>

              <Show when={p().kind === "metrics"}>
                <label class="dash-field dash-field-checkbox">
                  <input
                    type="checkbox"
                    checked={p().grouped === true}
                    onChange={(e) => patch({ grouped: e.currentTarget.checked })}
                  />
                  <span>Split per series</span>
                </label>
              </Show>
            </Show>

            <Show when={p().signal === "Logs"}>
              <label class="dash-field">
                <span>Body contains</span>
                <input
                  type="text"
                  placeholder="Substring filter"
                  value={p().body_contains ?? ""}
                  onInput={(e) => patch({ body_contains: e.currentTarget.value || undefined })}
                />
              </label>
            </Show>

            <Show when={p().kind === "table"}>
              <label class="dash-field">
                <span>Row limit</span>
                <input
                  type="number"
                  min={1}
                  max={1000}
                  value={String(p().limit ?? 50)}
                  onInput={(e) => {
                    const n = Number(e.currentTarget.value);
                    patch({ limit: Number.isFinite(n) && n > 0 ? Math.min(1000, Math.floor(n)) : 50 });
                  }}
                />
              </label>
            </Show>

            <Show when={p().kind === "stat"}>
              <label class="dash-field">
                <span>Unit</span>
                <input
                  type="text"
                  placeholder="e.g. ms, %, req/s"
                  value={p().unit ?? ""}
                  onInput={(e) => patch({ unit: e.currentTarget.value || undefined })}
                />
              </label>
              <label class="dash-field">
                <span>Warn ≥</span>
                <input
                  type="number"
                  step="any"
                  placeholder="optional"
                  value={p().warn_above !== undefined ? String(p().warn_above) : ""}
                  onInput={(e) => patch({ warn_above: parseOptionalNumber(e.currentTarget.value) })}
                />
              </label>
              <label class="dash-field">
                <span>Crit ≥</span>
                <input
                  type="number"
                  step="any"
                  placeholder="optional"
                  value={p().crit_above !== undefined ? String(p().crit_above) : ""}
                  onInput={(e) => patch({ crit_above: parseOptionalNumber(e.currentTarget.value) })}
                />
              </label>
            </Show>
          </div>

          <div class="dash-editor-matchers">
            <div class="dash-editor-subhead">
              <span>Label matchers</span>
              <button type="button" class="dash-btn dash-btn-sm" onClick={addMatcher}>
                + Matcher
              </button>
            </div>
            <Show when={p().matchers.length > 0}>
              <div class="dash-matcher-list">
                <For each={p().matchers}>
                  {(m, idx) => (
                    <div class="dash-matcher-row">
                      <AutocompleteInput
                        class="dash-matcher-ac"
                        ariaLabel={`Matcher ${idx() + 1} label`}
                        placeholder="label"
                        value={m.name}
                        options={dashboardStore.editorLabelNames(p().signal)}
                        loading={dashboardStore.isEditorMetaLoading(p().signal)}
                        onFocus={() => void dashboardStore.ensureEditorLabelNames(p().signal)}
                        onInput={(val) => updateMatcher(idx(), "name", val)}
                        onSelect={(val) => {
                          updateMatcher(idx(), "name", val);
                          void dashboardStore.ensureEditorLabelValues(p().signal, val);
                        }}
                      />
                      <span class="dash-eq">=</span>
                      <AutocompleteInput
                        class="dash-matcher-ac"
                        ariaLabel={`Matcher ${idx() + 1} value`}
                        placeholder="value"
                        value={m.value}
                        options={dashboardStore.editorLabelValues(p().signal, m.name)}
                        loading={
                          m.name.trim() !== "" &&
                          dashboardStore.isEditorMetaLoading(p().signal, m.name)
                        }
                        onFocus={() => {
                          if (m.name.trim() !== "") {
                            void dashboardStore.ensureEditorLabelValues(p().signal, m.name);
                          }
                        }}
                        onInput={(val) => updateMatcher(idx(), "value", val)}
                        onSelect={(val) => updateMatcher(idx(), "value", val)}
                      />
                      <button
                        type="button"
                        class="dash-icon-btn dash-icon-danger"
                        title="Remove matcher"
                        onClick={() => removeMatcher(idx())}
                      >
                        ×
                      </button>
                    </div>
                  )}
                </For>
              </div>
            </Show>
          </div>

          <label class="dash-field dash-field-sql">
            <span>
              Custom SQL{" "}
              <em class="dash-hint">
                (optional override; for metrics return <code>bucket_ns, v</code> or{" "}
                <code>bucket_ns, fp, v</code>)
              </em>
            </span>
            <textarea
              rows={3}
              spellcheck={false}
              placeholder="Leave blank to use the signal/metric builder above"
              value={p().sql ?? ""}
              onInput={(e) => patch({ sql: e.currentTarget.value || undefined })}
            />
          </label>
        </section>
      )}
    </Show>
  );
};

export default PanelEditor;
