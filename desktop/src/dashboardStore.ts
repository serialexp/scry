//! SolidJS store for the Dashboards view (Phase 3).
//!
//! Owns the dashboard index, selected document, edit draft, optimistic-etag
//! conflict state, shared time range / auto-refresh, and bounded-concurrency
//! panel execution. Follows the factory pattern from `issueStore.ts` so every
//! state transition and race guard is unit-tested in Vitest without DOM/Tauri.

import { createStore, reconcile } from "solid-js/store";
import {
  QueryError,
  type DashboardGetResult,
  type DashboardPutResult,
  type DashboardSummary,
  type MetaScope,
  type QueryResult,
  type QuerySpec,
} from "./protocol/client";
import { QueryErrCode, Signal, type SignalName } from "./protocol/constants";
import { decodeMetricsChart, decodeSeriesNames, type MetricsChartData } from "./metricsChart";
import { snapQuickRangeNs, type VolumeData } from "./volume";
import {
  MAX_DASHBOARD_PANELS,
  buildPanelQuery,
  cloneDashboard,
  createDefaultPanel,
  createEmptyDashboard,
  dashboardRangeMs,
  decodeLogVolume,
  decodeStatValue,
  decodeTablePreview,
  effectivePanelMatchers,
  panelFromExplore,
  parseDashboardDocument,
  slugifyDashboardId,
  validateDashboardId,
  type DashboardDocument,
  type DashboardPanel,
  type DashboardPanelKind,
  type ExplorePanelInput,
  type StatResult,
  type TablePreview,
} from "./dashboards";

export type PanelRunStatus = "idle" | "unconfigured" | "loading" | "ready" | "empty" | "error";

export interface PanelRuntimeState {
  status: PanelRunStatus;
  error: string | null;
  elapsedMs: number | null;
  metrics: MetricsChartData | null;
  volume: VolumeData | null;
  stat: StatResult | null;
  table: TablePreview | null;
}

export interface DashboardClient {
  list(dest: string, forceRefresh?: boolean): Promise<DashboardSummary[]>;
  get(dest: string, id: string): Promise<DashboardGetResult>;
  put(dest: string, id: string, expectedEtag: string, json: string): Promise<DashboardPutResult>;
  remove(dest: string, id: string, expectedEtag: string): Promise<boolean>;
  query(dest: string, spec: QuerySpec): Promise<QueryResult>;
  labelNames?: (dest: string, scope: MetaScope) => Promise<string[]>;
  labelValues?: (dest: string, scope: MetaScope, name: string) => Promise<string[]>;
}

export interface PinToDashboardRequest {
  mode: "existing" | "new";
  dashboardId?: string;
  newName?: string;
  newId?: string;
  newFolder?: string;
  timeRange?: string;
  panelInput: ExplorePanelInput;
}

export interface PinToDashboardResult {
  ok: boolean;
  dashboardId?: string;
  dashboardName?: string;
  error?: string;
}

export interface DashboardStoreState {
  summaries: DashboardSummary[];
  listStatus: "idle" | "loading" | "ready" | "error";
  listError: string | null;
  searchQuery: string;

  selectedId: string | null;
  activeDoc: DashboardDocument | null;
  activeEtag: string;
  docStatus: "idle" | "loading" | "ready" | "not-found" | "error";
  docError: string | null;

  editing: boolean;
  isNew: boolean;
  draft: DashboardDocument | null;
  dirty: boolean;
  saving: boolean;
  saveError: string | null;
  conflict: boolean;
  editingPanelId: string | null;

  rangeLabel: string;
  refreshSecs: number;
  lastRefreshedAt: number | null;

  panelResults: Record<string, PanelRuntimeState>;

  metaLabelNames: Record<string, string[]>;
  metaLabelValues: Record<string, string[]>;
  metaLoading: Record<string, boolean>;
}

const MAX_CONCURRENT_PANELS = 4;
const SERIES_NAME_SCAN_CAP = 5_000;

function emptyPanelRuntime(status: PanelRunStatus = "idle"): PanelRuntimeState {
  return {
    status,
    error: null,
    elapsedMs: null,
    metrics: null,
    volume: null,
    stat: null,
    table: null,
  };
}

export function createDashboardStore(
  client: DashboardClient,
  getDest: () => string,
  nowMs: () => number = () => Date.now(),
) {
  const [state, setState] = createStore<DashboardStoreState>({
    summaries: [],
    listStatus: "idle",
    listError: null,
    searchQuery: "",

    selectedId: null,
    activeDoc: null,
    activeEtag: "",
    docStatus: "idle",
    docError: null,

    editing: false,
    isNew: false,
    draft: null,
    dirty: false,
    saving: false,
    saveError: null,
    conflict: false,
    editingPanelId: null,

    rangeLabel: "1h",
    refreshSecs: 0,
    lastRefreshedAt: null,

    panelResults: {},

    metaLabelNames: {},
    metaLabelValues: {},
    metaLoading: {},
  });

  let listGen = 0;
  let docGen = 0;
  let runGen = 0;
  let metaGen = 0;
  const inflightMeta = new Map<string, Promise<string[]>>();
  let refreshTimer: ReturnType<typeof setInterval> | null = null;

  function signalSupportsLabels(signal: SignalName): boolean {
    return signal !== "Profiles";
  }

  function metaScopeFor(signal: SignalName): { dest: string; scope: MetaScope; key: string } {
    const dest = getDest().trim();
    const spanMs = dashboardRangeMs(state.rangeLabel);
    const { tsMinNs, tsMaxNs } = snapQuickRangeNs(nowMs(), spanMs);
    return {
      dest,
      scope: { signal: Signal[signal], tsMin: tsMinNs, tsMax: tsMaxNs },
      key: `${dest}|${signal}|${state.rangeLabel}`,
    };
  }

  function editorLabelNames(signal: SignalName): string[] {
    if (!signalSupportsLabels(signal)) return [];
    const { key } = metaScopeFor(signal);
    return state.metaLabelNames[key] ?? [];
  }

  function editorLabelValues(signal: SignalName, name: string): string[] {
    const clean = name.trim();
    if (!clean || !signalSupportsLabels(signal)) return [];
    const { key } = metaScopeFor(signal);
    return state.metaLabelValues[`${key}|${clean}`] ?? [];
  }

  function isEditorMetaLoading(signal: SignalName, labelName?: string): boolean {
    if (!signalSupportsLabels(signal)) return false;
    const { key } = metaScopeFor(signal);
    const fullKey = labelName !== undefined ? `v|${key}|${labelName.trim()}` : `n|${key}`;
    return state.metaLoading[fullKey] === true;
  }

  async function ensureEditorLabelNames(signal: SignalName): Promise<string[]> {
    if (!client.labelNames || !signalSupportsLabels(signal)) return [];
    const { dest, scope, key } = metaScopeFor(signal);
    const cached = state.metaLabelNames[key];
    if (cached !== undefined) return cached;
    const flightKey = `n|${key}`;
    const existing = inflightMeta.get(flightKey);
    if (existing) return existing;

    const gen = metaGen;
    setState("metaLoading", flightKey, true);
    const req = client
      .labelNames(dest, scope)
      .then((names) => {
        if (gen === metaGen) {
          setState("metaLabelNames", key, names);
        }
        return names;
      })
      .catch(() => [] as string[])
      .finally(() => {
        inflightMeta.delete(flightKey);
        if (gen === metaGen) setState("metaLoading", flightKey, false);
      });
    inflightMeta.set(flightKey, req);
    return req;
  }

  async function ensureEditorLabelValues(signal: SignalName, name: string): Promise<string[]> {
    const clean = name.trim();
    if (!client.labelValues || !clean || !signalSupportsLabels(signal)) return [];
    const { dest, scope, key } = metaScopeFor(signal);
    const valKey = `${key}|${clean}`;
    const cached = state.metaLabelValues[valKey];
    if (cached !== undefined) return cached;
    const flightKey = `v|${valKey}`;
    const existing = inflightMeta.get(flightKey);
    if (existing) return existing;

    const gen = metaGen;
    setState("metaLoading", flightKey, true);
    const req = client
      .labelValues(dest, scope, clean)
      .then((values) => {
        if (gen === metaGen) {
          setState("metaLabelValues", valKey, values);
        }
        return values;
      })
      .catch(() => [] as string[])
      .finally(() => {
        inflightMeta.delete(flightKey);
        if (gen === metaGen) setState("metaLoading", flightKey, false);
      });
    inflightMeta.set(flightKey, req);
    return req;
  }

  function currentDoc(): DashboardDocument | null {
    return state.editing && state.draft ? state.draft : state.activeDoc;
  }

  function stopAutoRefresh(): void {
    if (refreshTimer !== null) {
      clearInterval(refreshTimer);
      refreshTimer = null;
    }
  }

  function armAutoRefresh(secs: number): void {
    stopAutoRefresh();
    if (secs <= 0) return;
    refreshTimer = setInterval(() => {
      if (typeof document !== "undefined" && document.visibilityState === "hidden") return;
      if (currentDoc()) void runAllPanels();
    }, secs * 1000);
  }

  function setSearchQuery(q: string): void {
    setState("searchQuery", q);
  }

  function setRangeLabel(label: string): void {
    setState("rangeLabel", label);
    if (currentDoc()) void runAllPanels();
  }

  function setRefreshSecs(secs: number): void {
    const clean = Math.max(0, Math.floor(secs));
    setState("refreshSecs", clean);
    armAutoRefresh(clean);
  }

  async function refreshList(force = false, autoSelect = true): Promise<void> {
    const gen = ++listGen;
    const dest = getDest().trim();
    setState({ listStatus: "loading", listError: null });
    try {
      const summaries = await client.list(dest, force);
      if (gen !== listGen) return;
      setState("summaries", reconcile(summaries));
      setState({
        listStatus: "ready",
        listError: null,
      });
      // Auto-select the first dashboard if requested, none is selected, and we aren't creating a new one.
      if (autoSelect && !state.selectedId && !state.isNew && summaries.length > 0) {
        void selectDashboard(summaries[0]!.id);
      }
    } catch (err) {
      if (gen !== listGen) return;
      setState({
        listStatus: "error",
        listError: err instanceof Error ? err.message : String(err),
      });
    }
  }

  async function selectDashboard(id: string): Promise<void> {
    const gen = ++docGen;
    runGen++; // cancel any in-flight panel runs from the previous dashboard
    const dest = getDest().trim();
    setState({
      selectedId: id,
      editing: false,
      isNew: false,
      draft: null,
      dirty: false,
      saveError: null,
      conflict: false,
      editingPanelId: null,
      docStatus: "loading",
      docError: null,
    });
    setState("panelResults", reconcile({}));
    try {
      const res = await client.get(dest, id);
      if (gen !== docGen) return;
      if (!res.found) {
        setState({
          activeDoc: null,
          activeEtag: "",
          docStatus: "not-found",
          docError: `Dashboard "${id}" was not found.`,
        });
        return;
      }
      const doc = parseDashboardDocument(res.json);
      setState({
        activeDoc: doc,
        activeEtag: res.etag,
        docStatus: "ready",
        docError: null,
        rangeLabel: doc.time_range || "1h",
        refreshSecs: doc.refresh_secs || 0,
      });
      armAutoRefresh(doc.refresh_secs || 0);
      void runAllPanels();
    } catch (err) {
      if (gen !== docGen) return;
      setState({
        activeDoc: null,
        activeEtag: "",
        docStatus: "error",
        docError: err instanceof Error ? err.message : String(err),
      });
    }
  }

  function startNewDashboard(name = "New Dashboard", folder = ""): void {
    docGen++;
    runGen++;
    stopAutoRefresh();
    const fresh = createEmptyDashboard(name, folder);
    setState({
      selectedId: null,
      editing: true,
      isNew: true,
      draft: fresh,
      dirty: true,
      saving: false,
      saveError: null,
      conflict: false,
      editingPanelId: fresh.panels[0]?.id ?? null,
      rangeLabel: fresh.time_range,
      refreshSecs: fresh.refresh_secs,
    });
    setState("panelResults", reconcile({}));
  }

  function startEditing(): void {
    if (!state.activeDoc) return;
    setState({
      editing: true,
      isNew: false,
      draft: cloneDashboard(state.activeDoc),
      dirty: false,
      saveError: null,
      conflict: false,
      editingPanelId: null,
    });
  }

  function cancelEditing(): void {
    const wasNew = state.isNew;
    setState({
      editing: false,
      isNew: false,
      draft: null,
      dirty: false,
      saveError: null,
      conflict: false,
      editingPanelId: null,
    });
    if (wasNew && state.summaries.length > 0 && !state.activeDoc) {
      void selectDashboard(state.summaries[0]!.id);
    } else if (state.activeDoc) {
      setState({
        selectedId: state.activeDoc.id,
        rangeLabel: state.activeDoc.time_range || "1h",
        refreshSecs: state.activeDoc.refresh_secs || 0,
      });
      armAutoRefresh(state.activeDoc.refresh_secs || 0);
      void runAllPanels();
    }
  }

  function updateDraftMeta(
    patch: Partial<
      Pick<DashboardDocument, "id" | "name" | "folder" | "description" | "time_range" | "refresh_secs">
    >,
  ): void {
    if (!state.draft) return;
    setState("draft", (prev) => (prev ? { ...prev, ...patch } : prev));
    setState({ dirty: true, saveError: null, conflict: false });
    if (patch.time_range) setState("rangeLabel", patch.time_range);
    if (patch.refresh_secs !== undefined) {
      setState("refreshSecs", patch.refresh_secs);
      armAutoRefresh(patch.refresh_secs);
    }
  }

  function setEditingPanelId(panelId: string | null): void {
    setState("editingPanelId", panelId);
  }

  function addPanel(kind: DashboardPanelKind): void {
    if (!state.draft) return;
    const panel = createDefaultPanel(kind, state.draft.panels);
    setState("draft", "panels", (prev) => [...prev, panel]);
    setState({ dirty: true, saveError: null, editingPanelId: panel.id });
  }

  function updatePanel(panelId: string, patch: Partial<DashboardPanel>): void {
    if (!state.draft) return;
    const idx = state.draft.panels.findIndex((p) => p.id === panelId);
    if (idx < 0) return;
    setState("draft", "panels", idx, (prev) => ({ ...prev, ...patch }));
    setState({ dirty: true, saveError: null });
  }

  function removePanel(panelId: string): void {
    if (!state.draft) return;
    setState("draft", "panels", (prev) => prev.filter((p) => p.id !== panelId));
    if (state.editingPanelId === panelId) setState("editingPanelId", null);
    setState({ dirty: true, saveError: null });
  }

  function movePanel(panelId: string, delta: -1 | 1): void {
    if (!state.draft) return;
    const panels = state.draft.panels;
    const idx = panels.findIndex((p) => p.id === panelId);
    const nextIdx = idx + delta;
    if (idx < 0 || nextIdx < 0 || nextIdx >= panels.length) return;
    const reordered = [...panels];
    const [item] = reordered.splice(idx, 1);
    reordered.splice(nextIdx, 0, item!);
    setState("draft", "panels", reordered);
    setState({ dirty: true, saveError: null });
  }

  function duplicatePanel(panelId: string): void {
    if (!state.draft) return;
    const idx = state.draft.panels.findIndex((p) => p.id === panelId);
    if (idx < 0) return;
    const orig = state.draft.panels[idx]!;
    const copy: DashboardPanel = {
      ...orig,
      id: createDefaultPanel(orig.kind, state.draft.panels).id,
      title: `${orig.title} (copy)`,
      matchers: orig.matchers.map((m) => ({ ...m })),
    };
    const next = [...state.draft.panels];
    next.splice(idx + 1, 0, copy);
    setState("draft", "panels", next);
    setState({ dirty: true, saveError: null, editingPanelId: copy.id });
  }

  async function saveDraft(forceOverwrite = false): Promise<boolean> {
    const draft = state.draft;
    if (!draft) return false;
    const idErr = validateDashboardId(draft.id);
    if (idErr) {
      setState("saveError", idErr);
      return false;
    }
    if (draft.name.trim() === "") {
      setState("saveError", "Dashboard name is required.");
      return false;
    }

    const dest = getDest().trim();
    const expectedEtag = forceOverwrite ? "" : state.isNew ? "*" : state.activeEtag;
    const toSave: DashboardDocument = {
      ...cloneDashboard(draft),
      name: draft.name.trim(),
      folder: draft.folder.trim(),
      time_range: state.rangeLabel || draft.time_range || "1h",
      refresh_secs: state.refreshSecs,
    };

    setState({ saving: true, saveError: null, conflict: false });
    try {
      const res = await client.put(dest, toSave.id, expectedEtag, JSON.stringify(toSave));
      const persisted = parseDashboardDocument(res.json);
      setState({
        selectedId: persisted.id,
        activeDoc: persisted,
        activeEtag: res.etag,
        docStatus: "ready",
        docError: null,
        editing: false,
        isNew: false,
        draft: null,
        dirty: false,
        saving: false,
        saveError: null,
        conflict: false,
        editingPanelId: null,
      });
      void refreshList(true);
      void runAllPanels();
      return true;
    } catch (err) {
      const isConflict = err instanceof QueryError && err.code === QueryErrCode.CONFLICT;
      setState({
        saving: false,
        conflict: isConflict,
        saveError: err instanceof Error ? err.message : String(err),
      });
      return false;
    }
  }

  async function deleteActiveDashboard(): Promise<boolean> {
    const doc = state.activeDoc;
    if (!doc) return false;
    const dest = getDest().trim();
    setState({ saving: true, saveError: null, conflict: false });
    try {
      await client.remove(dest, doc.id, state.activeEtag);
      runGen++;
      stopAutoRefresh();
      const remaining = state.summaries.filter((s) => s.id !== doc.id);
      setState("summaries", reconcile(remaining));
      setState("panelResults", reconcile({}));
      setState({
        selectedId: null,
        activeDoc: null,
        activeEtag: "",
        docStatus: "idle",
        docError: null,
        editing: false,
        isNew: false,
        draft: null,
        dirty: false,
        saving: false,
        saveError: null,
        conflict: false,
        editingPanelId: null,
      });
      if (remaining.length > 0) {
        void selectDashboard(remaining[0]!.id);
      }
      return true;
    } catch (err) {
      const isConflict = err instanceof QueryError && err.code === QueryErrCode.CONFLICT;
      setState({
        saving: false,
        conflict: isConflict,
        saveError: err instanceof Error ? err.message : String(err),
      });
      return false;
    }
  }

  function importDashboardJson(raw: string): string | null {
    try {
      const parsed = parseDashboardDocument(raw);
      const exists = state.summaries.some((s) => s.id === parsed.id);
      docGen++;
      runGen++;
      stopAutoRefresh();
      setState({
        selectedId: exists ? parsed.id : null,
        editing: true,
        isNew: !exists,
        draft: parsed,
        dirty: true,
        saving: false,
        saveError: null,
        conflict: false,
        editingPanelId: null,
        rangeLabel: parsed.time_range || "1h",
        refreshSecs: parsed.refresh_secs || 0,
      });
      setState("panelResults", reconcile({}));
      return null;
    } catch (err) {
      return err instanceof Error ? err.message : String(err);
    }
  }

  function exportActiveDashboardJson(): string | null {
    const doc = currentDoc();
    if (!doc) return null;
    return JSON.stringify(doc, null, 2);
  }

  async function executePanel(
    panel: DashboardPanel,
    dest: string,
    tsMinNs: bigint,
    tsMaxNs: bigint,
    gen: number,
  ): Promise<void> {
    const built = buildPanelQuery(panel, tsMinNs, tsMaxNs);
    if (!built) {
      if (gen !== runGen) return;
      setState("panelResults", panel.id, emptyPanelRuntime("unconfigured"));
      return;
    }

    setState("panelResults", panel.id, (prev): PanelRuntimeState => ({
      ...(prev ?? emptyPanelRuntime()),
      status: "loading",
      error: null,
    }));

    const t0 = nowMs();
    try {
      const res = await client.query(dest, built.spec);
      if (gen !== runGen) return;

      let metrics: MetricsChartData | null = null;
      let volume: VolumeData | null = null;
      let stat: StatResult | null = null;
      let table: TablePreview | null = null;
      let isEmpty = false;

      if (panel.kind === "metrics") {
        let names: Map<string, string> | undefined;
        if (built.resolveSeriesNames) {
          try {
            const labelRes = await client.query(dest, {
              signal: Signal.Metrics,
              matchers: effectivePanelMatchers(panel),
              tsMin: tsMinNs,
              tsMax: tsMaxNs,
              sql: `SELECT series_fingerprint AS fp, labels FROM metrics LIMIT ${SERIES_NAME_SCAN_CAP}`,
              withLabels: true,
              requestId: `dash-${panel.id}-labels`,
            });
            if (gen !== runGen) return;
            names = decodeSeriesNames(labelRes.table);
          } catch {
            // Series name resolution is best-effort; never fail the chart.
          }
        }
        metrics = decodeMetricsChart(res.table, built.stepMs, built.grouped, names, built.rate);
        isEmpty = metrics.buckets.length === 0;
      } else if (panel.kind === "volume") {
        volume = decodeLogVolume(res.table, built.stepMs);
        isEmpty = volume.buckets.length === 0;
      } else if (panel.kind === "stat") {
        stat = decodeStatValue(res.table, panel);
        isEmpty = res.table.numRows === 0;
      } else {
        table = decodeTablePreview(res.table, panel.limit ?? 50);
        isEmpty = table.rows.length === 0;
      }

      setState("panelResults", panel.id, {
        status: isEmpty ? "empty" : "ready",
        error: null,
        elapsedMs: Math.max(0, nowMs() - t0),
        metrics,
        volume,
        stat,
        table,
      });
    } catch (err) {
      if (gen !== runGen) return;
      setState("panelResults", panel.id, {
        status: "error",
        error: err instanceof Error ? err.message : String(err),
        elapsedMs: Math.max(0, nowMs() - t0),
        metrics: null,
        volume: null,
        stat: null,
        table: null,
      });
    }
  }

  async function runAllPanels(): Promise<void> {
    const doc = currentDoc();
    if (!doc) return;
    const gen = ++runGen;
    const dest = getDest().trim();
    const spanMs = dashboardRangeMs(state.rangeLabel);
    const { tsMinNs, tsMaxNs } = snapQuickRangeNs(nowMs(), spanMs);

    const panels = [...doc.panels];
    let cursor = 0;
    const workerCount = Math.min(MAX_CONCURRENT_PANELS, panels.length);
    const workers: Promise<void>[] = [];
    for (let i = 0; i < workerCount; i++) {
      workers.push(
        (async () => {
          while (cursor < panels.length) {
            if (gen !== runGen) return;
            const panel = panels[cursor++]!;
            await executePanel(panel, dest, tsMinNs, tsMaxNs, gen);
          }
        })(),
      );
    }
    await Promise.all(workers);
    if (gen === runGen) {
      setState("lastRefreshedAt", nowMs());
    }
  }

  async function runSinglePanel(panelId: string): Promise<void> {
    const doc = currentDoc();
    if (!doc) return;
    const panel = doc.panels.find((p) => p.id === panelId);
    if (!panel) return;
    const gen = runGen;
    const dest = getDest().trim();
    const spanMs = dashboardRangeMs(state.rangeLabel);
    const { tsMinNs, tsMaxNs } = snapQuickRangeNs(nowMs(), spanMs);
    await executePanel(panel, dest, tsMinNs, tsMaxNs, gen);
  }

  async function pinPanelToDashboard(req: PinToDashboardRequest): Promise<PinToDashboardResult> {
    const dest = getDest().trim();
    try {
      if (req.mode === "existing") {
        const targetId = req.dashboardId?.trim() ?? "";
        if (!targetId) {
          return { ok: false, error: "Select a destination dashboard." };
        }
        const fetched = await client.get(dest, targetId);
        if (!fetched.found) {
          return { ok: false, error: `Dashboard "${targetId}" was not found.` };
        }
        const doc = parseDashboardDocument(fetched.json);
        if (doc.panels.length >= MAX_DASHBOARD_PANELS) {
          return {
            ok: false,
            error: `Dashboard "${doc.name}" already has the maximum of ${MAX_DASHBOARD_PANELS} panels.`,
          };
        }
        const panel = panelFromExplore(req.panelInput, doc.panels);
        const updated: DashboardDocument = {
          ...cloneDashboard(doc),
          panels: [...doc.panels, panel],
        };
        const putRes = await client.put(dest, doc.id, fetched.etag, JSON.stringify(updated));
        const persisted = parseDashboardDocument(putRes.json);
        if (state.selectedId === persisted.id && !state.editing) {
          setState({
            activeDoc: persisted,
            activeEtag: putRes.etag,
            docStatus: "ready",
            docError: null,
          });
          void runAllPanels();
        }
        void refreshList(true, false);
        return { ok: true, dashboardId: persisted.id, dashboardName: persisted.name };
      }

      const name = req.newName?.trim() ?? "";
      if (!name) {
        return { ok: false, error: "Dashboard name is required." };
      }
      const id = req.newId?.trim() ? req.newId.trim() : slugifyDashboardId(name);
      const idErr = validateDashboardId(id);
      if (idErr) {
        return { ok: false, error: idErr };
      }
      const folder = req.newFolder?.trim() ?? "";
      const fresh: DashboardDocument = {
        ...createEmptyDashboard(name, folder),
        id,
        time_range: req.timeRange?.trim() || "1h",
        panels: [panelFromExplore(req.panelInput, [])],
      };
      const putRes = await client.put(dest, fresh.id, "*", JSON.stringify(fresh));
      const persisted = parseDashboardDocument(putRes.json);
      void refreshList(true, false);
      return { ok: true, dashboardId: persisted.id, dashboardName: persisted.name };
    } catch (err) {
      if (err instanceof QueryError && err.code === QueryErrCode.CONFLICT) {
        return {
          ok: false,
          error:
            req.mode === "new"
              ? "A dashboard with that ID already exists. Choose a different name or add to the existing dashboard."
              : "This dashboard was modified concurrently. Please try again.",
        };
      }
      return {
        ok: false,
        error: err instanceof Error ? err.message : String(err),
      };
    }
  }

  function resetForTargetChange(): void {
    listGen++;
    docGen++;
    runGen++;
    metaGen++;
    inflightMeta.clear();
    stopAutoRefresh();
    setState("summaries", reconcile([]));
    setState("panelResults", reconcile({}));
    setState("metaLabelNames", reconcile({}));
    setState("metaLabelValues", reconcile({}));
    setState("metaLoading", reconcile({}));
    setState({
      listStatus: "idle",
      listError: null,
      selectedId: null,
      activeDoc: null,
      activeEtag: "",
      docStatus: "idle",
      docError: null,
      editing: false,
      isNew: false,
      draft: null,
      dirty: false,
      saving: false,
      saveError: null,
      conflict: false,
      editingPanelId: null,
    });
  }

  return {
    state,
    currentDoc,
    setSearchQuery,
    setRangeLabel,
    setRefreshSecs,
    stopAutoRefresh,
    refreshList,
    selectDashboard,
    startNewDashboard,
    startEditing,
    cancelEditing,
    updateDraftMeta,
    setEditingPanelId,
    addPanel,
    updatePanel,
    removePanel,
    movePanel,
    duplicatePanel,
    saveDraft,
    deleteActiveDashboard,
    importDashboardJson,
    exportActiveDashboardJson,
    runAllPanels,
    runSinglePanel,
    pinPanelToDashboard,
    editorLabelNames,
    editorLabelValues,
    isEditorMetaLoading,
    ensureEditorLabelNames,
    ensureEditorLabelValues,
    resetForTargetChange,
  };
}
