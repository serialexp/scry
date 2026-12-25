//! Dashboards (Phase 3) — saved telemetry dashboards persisted as v1 JSON in
//! object storage (`_scry/dashboards/v1/<id>.json`), indexed by `scry-catalog`,
//! and queried over the standard `QueryRequest` wire protocol.

import {
  For,
  Show,
  createEffect,
  createMemo,
  createSignal,
  onCleanup,
  untrack,
  type Component,
} from "solid-js";
import { useNavigate, useParams } from "@solidjs/router";

import { dashboardStore, inBrowser, state } from "../store";
import {
  DASHBOARD_REFRESH_OPTIONS,
  DASHBOARD_TIME_RANGES,
  PANEL_KINDS,
  groupDashboardsByFolder,
  slugifyDashboardId,
} from "../dashboards";
import PanelCard from "../components/dashboards/PanelCard";
import PanelEditor from "../components/dashboards/PanelEditor";

const Dashboards: Component = () => {
  const params = useParams<{ dashboardId?: string }>();
  const navigate = useNavigate();

  const [confirmDelete, setConfirmDelete] = createSignal(false);
  const [importOpen, setImportOpen] = createSignal(false);
  const [importText, setImportText] = createSignal("");
  const [importError, setImportError] = createSignal<string | null>(null);
  const [exportNotice, setExportNotice] = createSignal<string | null>(null);

  const dest = () => (inBrowser ? state.target.trim() : state.addr.trim());
  const routeId = createMemo(() => {
    const raw = params.dashboardId;
    if (!raw) return null;
    try {
      return decodeURIComponent(raw);
    } catch {
      return raw;
    }
  });
  const folderGroups = createMemo(() =>
    groupDashboardsByFolder(dashboardStore.state.summaries, dashboardStore.state.searchQuery),
  );
  const visibleDoc = () => dashboardStore.currentDoc();

  // Re-load dashboards whenever the selected target/address changes.
  let prevDest: string | null = null;
  createEffect(() => {
    const current = dest();
    if (prevDest !== null && prevDest !== current) {
      dashboardStore.resetForTargetChange();
      if (untrack(routeId)) {
        navigate("/dashboards", { replace: true });
      }
    }
    prevDest = current;
    void dashboardStore.refreshList(false, false);
  });

  // Track only route param changes so entering `+ New` or `Import` draft mode
  // (which clears `selectedId` before navigation settles) never re-selects the
  // previous dashboard.
  createEffect(() => {
    const id = routeId();
    if (!id) return;
    untrack(() => {
      if (
        dashboardStore.state.selectedId !== id ||
        (dashboardStore.state.docStatus === "idle" && !dashboardStore.state.isNew)
      ) {
        setConfirmDelete(false);
        void dashboardStore.selectDashboard(id);
      }
    });
  });

  // Redirect bare `/dashboards` to the first saved dashboard once loaded.
  createEffect(() => {
    if (routeId()) return;
    if (
      !dashboardStore.state.isNew &&
      !dashboardStore.state.editing &&
      dashboardStore.state.listStatus === "ready" &&
      dashboardStore.state.summaries.length > 0
    ) {
      const summaries = dashboardStore.state.summaries;
      const preferred =
        dashboardStore.state.selectedId &&
        summaries.some((s) => s.id === dashboardStore.state.selectedId)
          ? dashboardStore.state.selectedId
          : summaries[0]!.id;
      navigate(`/dashboards/${encodeURIComponent(preferred)}`, { replace: true });
    }
  });

  onCleanup(() => {
    dashboardStore.stopAutoRefresh();
  });

  function handleExport(): void {
    const json = dashboardStore.exportActiveDashboardJson();
    if (!json) return;
    const doc = visibleDoc();
    const filename = `${doc?.id || "dashboard"}.json`;
    const blob = new Blob([json], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
    setExportNotice(`Exported ${filename}`);
    window.setTimeout(() => setExportNotice(null), 2500);
  }

  function handleStartNew(): void {
    setConfirmDelete(false);
    dashboardStore.startNewDashboard();
    if (routeId()) navigate("/dashboards");
  }

  function handleImportSubmit(): void {
    const err = dashboardStore.importDashboardJson(importText());
    if (err) {
      setImportError(err);
      return;
    }
    setImportOpen(false);
    setImportText("");
    setImportError(null);
    if (routeId()) navigate("/dashboards");
  }

  function handleImportFile(e: Event): void {
    const input = e.currentTarget as HTMLInputElement;
    const file = input.files?.[0];
    if (!file) return;
    void file.text().then((txt) => {
      setImportText(txt);
      setImportError(null);
    });
  }

  async function handleSave(forceOverwrite: boolean): Promise<void> {
    const wasNew = dashboardStore.state.isNew;
    const ok = await dashboardStore.saveDraft(forceOverwrite);
    if (ok && dashboardStore.state.selectedId) {
      const savedId = dashboardStore.state.selectedId;
      if (routeId() !== savedId) {
        navigate(`/dashboards/${encodeURIComponent(savedId)}`, { replace: wasNew });
      }
    }
  }

  function handleCancelEdit(): void {
    const wasNew = dashboardStore.state.isNew;
    dashboardStore.cancelEditing();
    if (wasNew && dashboardStore.state.selectedId) {
      navigate(`/dashboards/${encodeURIComponent(dashboardStore.state.selectedId)}`, {
        replace: true,
      });
    }
  }

  async function handleConfirmDelete(): Promise<void> {
    const ok = await dashboardStore.deleteActiveDashboard();
    if (!ok) return;
    setConfirmDelete(false);
    const nextId = dashboardStore.state.selectedId;
    navigate(nextId ? `/dashboards/${encodeURIComponent(nextId)}` : "/dashboards", {
      replace: true,
    });
  }

  return (
    <div class="dash-page">
      <aside class="dash-sidebar" aria-label="Saved dashboards">
        <div class="dash-sidebar-head">
          <input
            type="search"
            class="dash-search"
            placeholder="Filter dashboards…"
            aria-label="Filter dashboards"
            value={dashboardStore.state.searchQuery}
            onInput={(e) => dashboardStore.setSearchQuery(e.currentTarget.value)}
          />
          <div class="dash-sidebar-actions">
            <button
              type="button"
              class="dash-btn dash-btn-primary"
              onClick={handleStartNew}
            >
              + New
            </button>
            <button
              type="button"
              class="dash-btn"
              onClick={() => {
                setImportError(null);
                setImportOpen(true);
              }}
            >
              Import
            </button>
            <button
              type="button"
              class="dash-icon-btn"
              title="Refresh dashboard list from object storage"
              onClick={() => void dashboardStore.refreshList(true, false)}
            >
              ↻
            </button>
          </div>
        </div>

        <div class="dash-tree">
          <Show when={dashboardStore.state.listStatus === "error"}>
            <div class="dash-sidebar-error" role="alert">
              {dashboardStore.state.listError}
            </div>
          </Show>

          <Show
            when={folderGroups().length > 0}
            fallback={
              <div class="dash-sidebar-empty">
                {dashboardStore.state.listStatus === "loading"
                  ? "Loading dashboards…"
                  : dashboardStore.state.searchQuery.trim()
                    ? "No matching dashboards."
                    : "No saved dashboards yet."}
              </div>
            }
          >
            <For each={folderGroups()}>
              {(group) => (
                <div class="dash-folder">
                  <div class="dash-folder-name">{group.folder}</div>
                  <ul class="dash-folder-list">
                    <For each={group.items}>
                      {(item) => (
                        <li>
                          <button
                            type="button"
                            class="dash-tree-item"
                            classList={{
                              active:
                                dashboardStore.state.selectedId === item.id &&
                                !dashboardStore.state.isNew,
                            }}
                            onClick={() => {
                              setConfirmDelete(false);
                              if (routeId() === item.id) {
                                void dashboardStore.selectDashboard(item.id);
                              } else {
                                navigate(`/dashboards/${encodeURIComponent(item.id)}`);
                              }
                            }}
                          >
                            <span class="dash-tree-title">{item.name}</span>
                            <span class="dash-tree-count" title="Panels">
                              {item.panel_count}
                            </span>
                          </button>
                        </li>
                      )}
                    </For>
                  </ul>
                </div>
              )}
            </For>
          </Show>
        </div>
      </aside>

      <main class="dash-main">
        <Show when={importOpen()}>
          <div class="dash-import-bar" role="dialog" aria-label="Import dashboard JSON">
            <div class="dash-import-head">
              <strong>Import dashboard JSON</strong>
              <label class="dash-btn dash-btn-sm">
                Choose file
                <input
                  type="file"
                  accept="application/json,.json"
                  style={{ display: "none" }}
                  onChange={handleImportFile}
                />
              </label>
            </div>
            <textarea
              rows={6}
              spellcheck={false}
              placeholder='Paste a v1 Scry dashboard JSON document…'
              value={importText()}
              onInput={(e) => setImportText(e.currentTarget.value)}
            />
            <Show when={importError()}>
              <div class="dash-error-inline" role="alert">
                {importError()}
              </div>
            </Show>
            <div class="dash-import-actions">
              <button type="button" class="dash-btn dash-btn-primary" onClick={handleImportSubmit}>
                Load into editor
              </button>
              <button
                type="button"
                class="dash-btn"
                onClick={() => {
                  setImportOpen(false);
                  setImportError(null);
                }}
              >
                Cancel
              </button>
            </div>
          </div>
        </Show>

        <Show
          when={visibleDoc()}
          fallback={
            <div class="dash-empty-canvas">
              <Show
                when={dashboardStore.state.docStatus === "loading"}
                fallback={
                  <>
                    <h2>Dashboards</h2>
                    <Show
                      when={dashboardStore.state.docError}
                      fallback={
                        <p>
                          Save metric charts, KPI stats, log volume histograms, and tables directly
                          to object storage under <code>_scry/dashboards/v1/</code>.
                        </p>
                      }
                    >
                      <p class="dash-error-inline">{dashboardStore.state.docError}</p>
                    </Show>
                    <button
                      type="button"
                      class="dash-btn dash-btn-primary"
                      onClick={handleStartNew}
                    >
                      Create your first dashboard
                    </button>
                  </>
                }
              >
                <p>Loading dashboard…</p>
              </Show>
            </div>
          }
        >
          {(doc) => (
            <>
              <header class="dash-toolbar">
                <div class="dash-toolbar-left">
                  <Show
                    when={!dashboardStore.state.editing}
                    fallback={
                      <div class="dash-meta-inputs">
                        <input
                          type="text"
                          class="dash-title-input"
                          aria-label="Dashboard name"
                          placeholder="Dashboard name"
                          value={doc().name}
                          onInput={(e) => {
                            const name = e.currentTarget.value;
                            const patch: { name: string; id?: string } = { name };
                            if (dashboardStore.state.isNew) {
                              patch.id = slugifyDashboardId(name);
                            }
                            dashboardStore.updateDraftMeta(patch);
                          }}
                        />
                        <input
                          type="text"
                          class="dash-meta-input"
                          aria-label="Dashboard ID"
                          placeholder="dashboard-id"
                          disabled={!dashboardStore.state.isNew}
                          value={doc().id}
                          onInput={(e) =>
                            dashboardStore.updateDraftMeta({ id: e.currentTarget.value })
                          }
                        />
                        <input
                          type="text"
                          class="dash-meta-input"
                          aria-label="Folder"
                          placeholder="Folder (optional)"
                          value={doc().folder}
                          onInput={(e) =>
                            dashboardStore.updateDraftMeta({ folder: e.currentTarget.value })
                          }
                        />
                        <input
                          type="text"
                          class="dash-meta-input dash-meta-desc"
                          aria-label="Description"
                          placeholder="Description (optional)"
                          value={doc().description}
                          onInput={(e) =>
                            dashboardStore.updateDraftMeta({ description: e.currentTarget.value })
                          }
                        />
                      </div>
                    }
                  >
                    <div class="dash-title-block">
                      <div class="dash-title-row">
                        <Show when={doc().folder}>
                          <span class="dash-folder-chip">{doc().folder}</span>
                        </Show>
                        <h1 class="dash-title">{doc().name}</h1>
                      </div>
                      <Show when={doc().description}>
                        <p class="dash-subtitle">{doc().description}</p>
                      </Show>
                    </div>
                  </Show>
                </div>

                <div class="dash-toolbar-right">
                  <div class="dash-range-pills" role="group" aria-label="Time range">
                    <For each={DASHBOARD_TIME_RANGES}>
                      {(r) => (
                        <button
                          type="button"
                          class="dash-pill"
                          classList={{ active: dashboardStore.state.rangeLabel === r.label }}
                          onClick={() => dashboardStore.setRangeLabel(r.label)}
                        >
                          {r.label}
                        </button>
                      )}
                    </For>
                  </div>

                  <select
                    class="dash-select"
                    aria-label="Auto refresh"
                    value={String(dashboardStore.state.refreshSecs)}
                    onChange={(e) =>
                      dashboardStore.setRefreshSecs(Number(e.currentTarget.value) || 0)
                    }
                  >
                    <For each={DASHBOARD_REFRESH_OPTIONS}>
                      {(opt) => <option value={String(opt.secs)}>Auto: {opt.label}</option>}
                    </For>
                  </select>

                  <button
                    type="button"
                    class="dash-btn"
                    title="Re-run all panels"
                    onClick={() => void dashboardStore.runAllPanels()}
                  >
                    ↻ Run
                  </button>

                  <Show
                    when={dashboardStore.state.editing}
                    fallback={
                      <>
                        <button type="button" class="dash-btn" onClick={handleExport}>
                          Export
                        </button>
                        <button
                          type="button"
                          class="dash-btn dash-btn-primary"
                          onClick={() => {
                            setConfirmDelete(false);
                            dashboardStore.startEditing();
                          }}
                        >
                          Edit
                        </button>
                        <Show
                          when={confirmDelete()}
                          fallback={
                            <button
                              type="button"
                              class="dash-btn dash-btn-danger"
                              onClick={() => setConfirmDelete(true)}
                            >
                              Delete
                            </button>
                          }
                        >
                          <button
                            type="button"
                            class="dash-btn dash-btn-danger"
                            disabled={dashboardStore.state.saving}
                            onClick={() => void handleConfirmDelete()}
                          >
                            Confirm delete
                          </button>
                          <button
                            type="button"
                            class="dash-btn"
                            onClick={() => setConfirmDelete(false)}
                          >
                            Cancel
                          </button>
                        </Show>
                      </>
                    }
                  >
                    <button
                      type="button"
                      class="dash-btn dash-btn-primary"
                      disabled={dashboardStore.state.saving}
                      onClick={() => void handleSave(false)}
                    >
                      {dashboardStore.state.saving ? "Saving…" : "Save"}
                    </button>
                    <button
                      type="button"
                      class="dash-btn"
                      disabled={dashboardStore.state.saving}
                      onClick={handleCancelEdit}
                    >
                      Cancel
                    </button>
                  </Show>
                </div>
              </header>

              <Show when={exportNotice()}>
                <div class="dash-notice">{exportNotice()}</div>
              </Show>

              <Show when={dashboardStore.state.saveError}>
                <div class="dash-error-banner" role="alert">
                  <span>{dashboardStore.state.saveError}</span>
                  <Show when={dashboardStore.state.conflict}>
                    <div class="dash-conflict-actions">
                      <Show when={dashboardStore.state.selectedId}>
                        <button
                          type="button"
                          class="dash-btn dash-btn-sm"
                          onClick={() =>
                            void dashboardStore.selectDashboard(dashboardStore.state.selectedId!)
                          }
                        >
                          Reload latest
                        </button>
                      </Show>
                      <button
                        type="button"
                        class="dash-btn dash-btn-sm dash-btn-danger"
                        onClick={() => void handleSave(true)}
                      >
                        Overwrite anyway
                      </button>
                    </div>
                  </Show>
                </div>
              </Show>

              <Show when={dashboardStore.state.editing}>
                <div class="dash-add-bar">
                  <span class="dash-add-label">Add panel:</span>
                  <For each={PANEL_KINDS}>
                    {(k) => (
                      <button
                        type="button"
                        class="dash-btn dash-btn-sm"
                        title={k.hint}
                        onClick={() => dashboardStore.addPanel(k.kind)}
                      >
                        + {k.label}
                      </button>
                    )}
                  </For>
                </div>
                <PanelEditor />
              </Show>

              <Show
                when={doc().panels.length > 0}
                fallback={
                  <div class="dash-empty-panels">
                    This dashboard has no panels yet.
                    <Show when={dashboardStore.state.editing}>
                      {" "}
                      Use the buttons above to add a chart, stat, log volume, or table panel.
                    </Show>
                  </div>
                }
              >
                <div class="dash-grid">
                  <For each={doc().panels}>
                    {(panel, idx) => (
                      <PanelCard
                        panel={panel}
                        index={idx()}
                        total={doc().panels.length}
                      />
                    )}
                  </For>
                </div>
              </Show>
            </>
          )}
        </Show>
      </main>
    </div>
  );
};

export default Dashboards;
