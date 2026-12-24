//! Valkey-aggregated fleet status, fetched through the selected queryd over the
//! normal query protocol. The web server remains a byte-pipe and Tauri gets the
//! same feature through its native transport.

import { For, Match, Show, Switch, createEffect, createMemo, on, onCleanup, onMount, type Component } from "solid-js";
import {
  fleetError,
  fleetInstances,
  fleetStatus,
  fleetUpdatedAt,
  refreshFleet,
  state,
} from "../store";
import type { FleetInstance } from "../protocol/client";
import { fleetFields, fleetProblems } from "./fleetFields";

const POLL_MS = 5_000;

function formatBytes(kib: number | null): string {
  if (kib === null) return "—";
  if (kib < 1024) return `${kib.toFixed(0)} KiB`;
  const mib = kib / 1024;
  return mib < 1024 ? `${mib.toFixed(1)} MiB` : `${(mib / 1024).toFixed(2)} GiB`;
}

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`;
  if (seconds < 86_400) return `${Math.floor(seconds / 3600)}h ${Math.floor((seconds % 3600) / 60)}m`;
  return `${Math.floor(seconds / 86_400)}d ${Math.floor((seconds % 86_400) / 3600)}h`;
}

export function fleetVersion(instance: FleetInstance): string {
  if (instance.version) return instance.version;
  const legacy = instance.data.version;
  return typeof legacy === "string" && legacy ? legacy : "—";
}

/** Memory the process holds and, where it reports that, how much it is using. */
export function fleetMemory(instance: FleetInstance): string {
  const held = formatBytes(instance.rss_kib);
  return instance.allocated_kib == null ? held : `${held} (${formatBytes(instance.allocated_kib)} in use)`;
}

const FleetCard: Component<{ instance: FleetInstance }> = (props) => {
  const fields = createMemo(() => fleetFields(props.instance));
  const problems = createMemo(() => fleetProblems(props.instance));
  const age = createMemo(() => Math.max(0, Date.now() - props.instance.now_unix_ms));

  return (
    <article class="fleet-card">
      <header class="fleet-card-header">
        <div>
          <span class={`fleet-role fleet-role-${props.instance.role}`}>{props.instance.role}</span>
          <h2>{props.instance.instance_id}</h2>
        </div>
        <span classList={{ "fleet-health": true, stale: age() > 15_000 }}>
          {age() > 15_000 ? "stale" : "live"}
        </span>
      </header>
      <div class="fleet-address">{props.instance.addr || "No advertised address"}</div>
      <Show when={problems().length > 0}>
        <ul class="fleet-problems" aria-label="Problems">
          <For each={problems()}>{(problem) => (
            <li><strong>{problem.title}</strong><span>{problem.detail}</span></li>
          )}</For>
        </ul>
      </Show>
      <dl class="fleet-basics">
        <div><dt>Version</dt><dd>{fleetVersion(props.instance)}</dd></div>
        <div><dt>Uptime</dt><dd>{formatDuration(props.instance.uptime_secs)}</dd></div>
        <div><dt>RSS</dt><dd>{fleetMemory(props.instance)}</dd></div>
        <div><dt>Report age</dt><dd>{Math.floor(age() / 1000)}s</dd></div>
      </dl>
      <Show when={fields().length > 0}>
        <dl class="fleet-data">
          <For each={fields()}>{([label, value]) => (
            <div><dt>{label}</dt><dd title={value}>{value}</dd></div>
          )}</For>
        </dl>
      </Show>
    </article>
  );
};

const Fleet: Component = () => {
  onMount(() => {
    void refreshFleet();
    const timer = window.setInterval(() => void refreshFleet(), POLL_MS);
    onCleanup(() => window.clearInterval(timer));
  });
  createEffect(
    on(
      () => [state.target, state.addr] as const,
      () => void refreshFleet(),
      { defer: true },
    ),
  );

  const grouped = createMemo(() => {
    const groups = new Map<string, FleetInstance[]>();
    for (const instance of fleetInstances()) {
      const entries = groups.get(instance.role) ?? [];
      entries.push(instance);
      groups.set(instance.role, entries);
    }
    return [...groups.entries()];
  });

  return (
    <main class="fleet-view">
      <header class="fleet-toolbar">
        <div>
          <h1>Fleet</h1>
          <p>Live status from every Scry process registered in Valkey.</p>
        </div>
        <div class="fleet-toolbar-actions">
          <Show when={fleetUpdatedAt()}>
            {(updated) => <span>Updated {new Date(updated()).toLocaleTimeString()}</span>}
          </Show>
          <button type="button" onClick={() => void refreshFleet()} disabled={fleetStatus() === "loading"}>
            {fleetStatus() === "loading" ? "Refreshing…" : "Refresh"}
          </button>
        </div>
      </header>

      <Show when={fleetError()}>
        {(error) => <div class="fleet-error">{error()}</div>}
      </Show>

      <Switch>
        <Match when={fleetStatus() === "loading" && fleetInstances().length === 0}>
          <div class="fleet-empty">Loading fleet status…</div>
        </Match>
        <Match when={fleetStatus() === "error" && fleetInstances().length === 0}>
          <div class="fleet-empty">Fleet status is unavailable. Select a Valkey-connected queryd and retry.</div>
        </Match>
        <Match when={fleetInstances().length === 0}>
          <div class="fleet-empty">No live Scry instances are registered.</div>
        </Match>
        <Match when={true}>
          <div class="fleet-groups">
            <For each={grouped()}>{([role, instances]) => (
              <section class="fleet-group">
                <h2>{role} <span>{instances.length}</span></h2>
                <div class="fleet-grid">
                  <For each={instances}>{(instance) => <FleetCard instance={instance} />}</For>
                </div>
              </section>
            )}</For>
          </div>
        </Match>
      </Switch>
    </main>
  );
};

export default Fleet;
