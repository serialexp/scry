//! Modal dialog for pinning the active Explore query or chart onto an
//! existing or newly created dashboard.

import { For, Show, createEffect, createMemo, createSignal, onCleanup, type Component } from "solid-js";
import { useNavigate } from "@solidjs/router";

import {
  activeRange,
  currentExplorePanelInput,
  dashboardStore,
} from "../../store";
import {
  DASHBOARD_TIME_RANGES,
  PANEL_KINDS,
  allowedPanelKindsForSignal,
  defaultExplorePanelKind,
  defaultExplorePanelTitle,
  groupDashboardsByFolder,
  slugifyDashboardId,
  type DashboardPanelKind,
} from "../../dashboards";

const PinToDashboardModal: Component<{ open: boolean; onClose: () => void }> = (props) => {
  const navigate = useNavigate();

  const [mode, setMode] = createSignal<"existing" | "new">("existing");
  const [selectedDashId, setSelectedDashId] = createSignal("");
  const [newName, setNewName] = createSignal("");
  const [newFolder, setNewFolder] = createSignal("");
  const [title, setTitle] = createSignal("");
  const [kind, setKind] = createSignal<DashboardPanelKind>("metrics");
  const [submitting, setSubmitting] = createSignal(false);
  const [error, setError] = createSignal<string | null>(null);
  const [saved, setSaved] = createSignal<{ id: string; name: string } | null>(null);

  const snapshot = createMemo(() => (props.open ? currentExplorePanelInput() : null));
  const allowedKinds = createMemo(() => {
    const snap = snapshot();
    return snap ? allowedPanelKindsForSignal(snap.signal) : (["table"] as DashboardPanelKind[]);
  });
  const folderGroups = createMemo(() =>
    groupDashboardsByFolder(dashboardStore.state.summaries, ""),
  );

  // Initialize form defaults whenever the modal opens.
  createEffect(() => {
    if (!props.open) return;
    const snap = currentExplorePanelInput();
    const defaultKind = defaultExplorePanelKind(snap);
    setKind(defaultKind);
    setTitle(defaultExplorePanelTitle(snap, defaultKind));
    setError(null);
    setSaved(null);
    setSubmitting(false);
    setNewName("");
    setNewFolder("");

    void dashboardStore.refreshList(false, false);
  });

  // Keep destination dashboard selection valid as the list finishes loading.
  createEffect(() => {
    if (!props.open) return;
    const summaries = dashboardStore.state.summaries;
    if (summaries.length === 0) {
      if (dashboardStore.state.listStatus === "ready") {
        setMode("new");
      }
      return;
    }
    const cur = selectedDashId();
    if (!cur || !summaries.some((s) => s.id === cur)) {
      const preferred =
        dashboardStore.state.selectedId &&
        summaries.some((s) => s.id === dashboardStore.state.selectedId)
          ? dashboardStore.state.selectedId
          : summaries[0]!.id;
      setSelectedDashId(preferred);
    }
  });

  // Close on Escape while open.
  createEffect(() => {
    if (!props.open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") props.onClose();
    };
    window.addEventListener("keydown", onKey);
    onCleanup(() => window.removeEventListener("keydown", onKey));
  });

  function resolveTimeRange(): string {
    const label = activeRange();
    if (label && DASHBOARD_TIME_RANGES.some((r) => r.label === label)) return label;
    return "1h";
  }

  async function handleSubmit(e: Event): Promise<void> {
    e.preventDefault();
    const snap = snapshot();
    if (!snap || submitting()) return;

    setSubmitting(true);
    setError(null);
    const res = await dashboardStore.pinPanelToDashboard({
      mode: mode(),
      dashboardId: mode() === "existing" ? selectedDashId() : undefined,
      newName: mode() === "new" ? newName() : undefined,
      newFolder: mode() === "new" ? newFolder() : undefined,
      timeRange: resolveTimeRange(),
      panelInput: {
        ...snap,
        kind: kind(),
        title: title().trim() || undefined,
      },
    });
    setSubmitting(false);

    if (!res.ok) {
      setError(res.error ?? "Failed to save panel to dashboard.");
      return;
    }
    setSaved({ id: res.dashboardId!, name: res.dashboardName ?? res.dashboardId! });
  }

  function openSavedDashboard(): void {
    const s = saved();
    if (!s) return;
    props.onClose();
    navigate(`/dashboards/${encodeURIComponent(s.id)}`);
  }

  return (
    <Show when={props.open && snapshot()}>
      {(snap) => (
        <div
          class="pin-backdrop"
          onPointerDown={(e) => {
            if (e.target === e.currentTarget) props.onClose();
          }}
        >
          <div class="pin-modal" role="dialog" aria-modal="true" aria-label="Add to dashboard">
            <div class="pin-modal-head">
              <strong>Add to dashboard</strong>
              <button
                type="button"
                class="dash-icon-btn"
                aria-label="Close"
                onClick={() => props.onClose()}
              >
                ×
              </button>
            </div>

            <div class="pin-summary">
              <span class="dash-panel-badge">{snap().signal}</span>
              <Show when={snap().metric}>
                <code>{snap().metric}</code>
              </Show>
              <Show when={snap().signal === "Metrics" && snap().rate}>
                <span class="pin-chip">rate/s</span>
              </Show>
              <Show when={snap().signal === "Metrics" && snap().agg}>
                <span class="pin-chip">{snap().agg}</span>
              </Show>
              <Show when={snap().signal === "Metrics" && snap().grouped}>
                <span class="pin-chip">per series</span>
              </Show>
              <Show when={snap().matchers.length > 0}>
                <span class="pin-chip">
                  {snap().matchers.length} matcher{snap().matchers.length === 1 ? "" : "s"}
                </span>
              </Show>
              <Show when={snap().sql}>
                <span class="pin-chip">custom SQL</span>
              </Show>
            </div>

            <Show
              when={!saved()}
              fallback={
                <div class="pin-saved">
                  <p>
                    Added <strong>{title().trim() || "panel"}</strong> to{" "}
                    <strong>{saved()!.name}</strong>.
                  </p>
                  <div class="pin-actions">
                    <button
                      type="button"
                      class="dash-btn dash-btn-primary"
                      onClick={openSavedDashboard}
                    >
                      Open dashboard →
                    </button>
                    <button type="button" class="dash-btn" onClick={() => props.onClose()}>
                      Done
                    </button>
                  </div>
                </div>
              }
            >
              <form class="pin-form" onSubmit={(e) => void handleSubmit(e)}>
                <div class="pin-row">
                  <label class="dash-field pin-grow">
                    <span>Panel title</span>
                    <input
                      type="text"
                      aria-label="Panel title"
                      value={title()}
                      onInput={(e) => setTitle(e.currentTarget.value)}
                      placeholder="Panel title"
                    />
                  </label>

                  <label class="dash-field">
                    <span>Visualization</span>
                    <select
                      aria-label="Panel visualization"
                      value={kind()}
                      onChange={(e) => {
                        const next = e.currentTarget.value as DashboardPanelKind;
                        setKind(next);
                        if (!title().trim()) {
                          setTitle(defaultExplorePanelTitle(snap(), next));
                        }
                      }}
                    >
                      <For each={PANEL_KINDS.filter((k) => allowedKinds().includes(k.kind))}>
                        {(k) => <option value={k.kind}>{k.label}</option>}
                      </For>
                    </select>
                  </label>
                </div>

                <div class="pin-mode-tabs" role="tablist" aria-label="Destination">
                  <button
                    type="button"
                    role="tab"
                    class="dash-pill"
                    classList={{ active: mode() === "existing" }}
                    aria-selected={mode() === "existing"}
                    disabled={dashboardStore.state.summaries.length === 0}
                    onClick={() => {
                      setMode("existing");
                      setError(null);
                    }}
                  >
                    Existing dashboard
                  </button>
                  <button
                    type="button"
                    role="tab"
                    class="dash-pill"
                    classList={{ active: mode() === "new" }}
                    aria-selected={mode() === "new"}
                    onClick={() => {
                      setMode("new");
                      setError(null);
                    }}
                  >
                    New dashboard
                  </button>
                </div>

                <Show
                  when={mode() === "existing"}
                  fallback={
                    <div class="pin-row">
                      <label class="dash-field pin-grow">
                        <span>Dashboard name</span>
                        <input
                          type="text"
                          aria-label="New dashboard name"
                          placeholder="e.g. Checkout Service"
                          value={newName()}
                          onInput={(e) => setNewName(e.currentTarget.value)}
                        />
                        <Show when={newName().trim() !== ""}>
                          <em class="dash-hint">ID: {slugifyDashboardId(newName())}</em>
                        </Show>
                      </label>
                      <label class="dash-field">
                        <span>Folder (optional)</span>
                        <input
                          type="text"
                          aria-label="New dashboard folder"
                          placeholder="e.g. Services"
                          value={newFolder()}
                          onInput={(e) => setNewFolder(e.currentTarget.value)}
                        />
                      </label>
                    </div>
                  }
                >
                  <label class="dash-field">
                    <span>Destination dashboard</span>
                    <select
                      aria-label="Destination dashboard"
                      value={selectedDashId()}
                      onChange={(e) => setSelectedDashId(e.currentTarget.value)}
                    >
                      <For each={folderGroups()}>
                        {(group) => (
                          <optgroup label={group.folder}>
                            <For each={group.items}>
                              {(item) => (
                                <option value={item.id}>
                                  {item.name} ({item.panel_count} panels)
                                </option>
                              )}
                            </For>
                          </optgroup>
                        )}
                      </For>
                    </select>
                  </label>
                </Show>

                <Show when={error()}>
                  <div class="dash-error-inline" role="alert">
                    {error()}
                  </div>
                </Show>

                <div class="pin-actions">
                  <button type="submit" class="dash-btn dash-btn-primary" disabled={submitting()}>
                    {submitting()
                      ? "Saving…"
                      : mode() === "new"
                        ? "Create & add panel"
                        : "Add panel"}
                  </button>
                  <button type="button" class="dash-btn" onClick={() => props.onClose()}>
                    Cancel
                  </button>
                </div>
              </form>
            </Show>
          </div>
        </div>
      )}
    </Show>
  );
};

export default PinToDashboardModal;
