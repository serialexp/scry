import { For, Match, Show, Switch, createEffect, createMemo, createSignal, on, onCleanup, onMount, type Component } from "solid-js";
import { useSearchParams } from "@solidjs/router";

import { alertStore } from "../alertStore";
import { dateTime, toLocalInput } from "../alertTime";
import OptionPicker from "../components/OptionPicker";
import { pollWhileVisible } from "../issueStore";
import {
  MAX_SILENCED_MONITORS,
  MAX_SILENCE_REASON,
  SILENCE_PRESETS,
  compareSilences,
  draftFromSilence,
  endAfter,
  newSilenceDraft,
  silenceFromDraft,
  silenceStore,
  type Silence,
  type SilenceDraft,
} from "../silenceStore";
import { inBrowser, state, targets } from "../store";

const POLL_MS = 30_000;

const interval = (silence: Silence) => {
  if (silence.status === "scheduled") return `from ${dateTime(silence.starts_at_unix_nano)} until ${dateTime(silence.ends_at_unix_nano)}`;
  return `${silence.status === "active" ? "until" : "ended"} ${dateTime(silence.ends_at_unix_nano)}`;
};

const Silences: Component = () => {
  const [params, setParams] = useSearchParams<{ monitor?: string }>();
  const store = silenceStore.silences;
  const [editing, setEditing] = createSignal<Silence | null | undefined>(undefined);
  const [draft, setDraft] = createSignal<SilenceDraft>(newSilenceDraft());
  const [localError, setLocalError] = createSignal<string | null>(null);
  const capability = createMemo(() => targets().find((target) => target.id === state.target));
  const configured = () => capability()?.alerts === true;
  const canMutate = () => capability()?.alert_mutations === true;
  const isOpen = () => editing() !== undefined;
  const ended = () => editing()?.status === "ended";
  const editable = () => canMutate() && !ended();
  const sorted = createMemo(() => [...store.silences].sort(compareSilences));

  const monitors = createMemo(() => alertStore.alerts.monitors.map(({ monitor }) => ({
    id: monitor.id, name: monitor.name, note: monitor.enabled ? undefined : "disabled",
  })));
  const monitorNames = createMemo(() => new Map(monitors().map((monitor) => [monitor.id, monitor.name])));
  const scopeText = (silence: Silence) => silence.scope.kind === "all"
    ? "All monitors"
    : silence.scope.ids.map((id) => monitorNames().get(id) ?? `Monitor ${id.slice(0, 8)}`).join(", ");

  const refresh = async () => {
    if (!inBrowser || !configured()) return;
    await Promise.all([silenceStore.load(state.target), alertStore.load(state.target)]);
  };
  onMount(() => onCleanup(pollWhileVisible(() => (isOpen() ? Promise.resolve() : refresh()), POLL_MS)));
  createEffect(on([() => state.target, configured], () => {
    setEditing(undefined);
    void refresh();
  }, { defer: true }));

  const open = (silence: Silence | null, next: SilenceDraft) => {
    setDraft(next);
    setLocalError(null);
    // A copy: a refresh must not move the revision this edit is based on.
    setEditing(silence && { ...silence });
  };
  const close = () => {
    setEditing(undefined);
    if (params.monitor) setParams({ monitor: undefined }, { replace: true });
  };
  // `?monitor=` starts a silence for that monitor.
  const linked = createMemo(() => (canMutate() ? params.monitor : undefined));
  createEffect(on(linked, (id) => {
    if (id) open(null, newSilenceDraft([id]));
  }));

  const field = <K extends keyof SilenceDraft>(key: K, value: SilenceDraft[K]) =>
    setDraft((current) => ({ ...current, [key]: value }));

  const save = async () => {
    try {
      setLocalError(null);
      const existing = editing() ?? undefined;
      if (await silenceStore.save(state.target, silenceFromDraft(draft(), existing), existing)) close();
    } catch (error) {
      setLocalError(error instanceof Error ? error.message : String(error));
    }
  };
  const end = async () => {
    const silence = editing();
    if (!silence) return;
    const question = silence.status === "active"
      ? "End this silence now? Held notifications of alerts that are still firing are sent."
      : "Cancel this silence before it starts?";
    if (window.confirm(question) && await silenceStore.end(state.target, silence)) close();
  };

  return (
    <main class="alerts-view">
      <header class="alerts-toolbar">
        <div><h1>Silences</h1><p>Hold the notifications of some or all monitors for a while. Monitors keep evaluating.</p></div>
        <div class="alerts-toolbar-actions">
          <button type="button" onClick={() => void refresh()} disabled={!configured() || store.loading}>{store.loading ? "Refreshing…" : "Refresh"}</button>
          <button class="primary" type="button" onClick={() => open(null, newSilenceDraft())} disabled={!configured() || !canMutate()}>New silence</button>
        </div>
      </header>

      <Show when={!inBrowser}><div class="alerts-error">Silences are available only in the browser UI.</div></Show>
      <Show when={inBrowser && !configured()}>
        <div class="alerts-admin-notice"><strong>Alerting is not configured.</strong> The selected target does not advertise alerting capability.</div>
      </Show>
      <Show when={configured()}>
        <div class="alerts-admin-notice">
          <strong>{canMutate() ? "Shared administrator access." : "Read-only alert access."}</strong>{" "}
          {canMutate() ? "A silence applies to the whole deployment, for everyone." : "This target or session does not advertise mutation capability."}
        </div>
      </Show>
      <Show when={store.conflict}>{(message) => (
        <div class="alerts-conflict" role="alert"><span>{message()}</span><button type="button" onClick={() => { close(); void refresh(); }}>Reload silences</button></div>
      )}</Show>
      <Show when={localError() ?? store.error}>{(message) => <div class="alerts-error" role="alert">{message()}</div>}</Show>

      <Show when={configured()}>
        <Switch>
          <Match when={!isOpen() && store.silences.length === 0 && store.loading}><div class="alerts-empty">Loading silences…</div></Match>
          <Match when={!isOpen() && store.silences.length === 0}>
            <div class="alerts-empty"><strong>No silences</strong><span>Create one to keep a noisy monitor or planned maintenance from notifying anyone.</span></div>
          </Match>
          <Match when={true}>
            <div class="alerts-layout">
              <section class="alerts-list" aria-label="Silences">
                <For each={sorted()} fallback={<div class="alerts-empty">No silences yet.</div>}>{(silence) => (
                  <button class="alert-row" classList={{ selected: editing()?.id === silence.id }} type="button" onClick={() => open(silence, draftFromSilence(silence))}>
                    <span class={`alert-status status-${silence.status}`}>{silence.status}</span>
                    <span class="alert-row-main">
                      <strong>{scopeText(silence)}</strong>
                      <small>{interval(silence)}{silence.reason ? ` · ${silence.reason}` : ""}</small>
                    </span>
                  </button>
                )}</For>
              </section>

              <Show when={isOpen()}>
                <form class="alert-editor" onSubmit={(event) => { event.preventDefault(); void save(); }}>
                  <header>
                    <div>
                      <h2>{!editing() ? "New silence" : editable() ? "Edit silence" : "Silence"}</h2>
                      <Show when={editing()}>{(silence) => <small>Revision {silence().revision} · {silence().id}</small>}</Show>
                    </div>
                    <button class="icon-button" type="button" aria-label="Close editor" onClick={close}>×</button>
                  </header>

                  <fieldset class="alert-fields" disabled={!editable()}>
                    <label class="wide">Applies to<select value={draft().scope} onChange={(e) => field("scope", e.currentTarget.value as SilenceDraft["scope"])}>
                      <option value="monitors">Selected monitors</option><option value="all">All monitors</option>
                    </select></label>
                    <Show
                      when={draft().scope === "monitors"}
                      fallback={<small class="wide">Every monitor of this deployment ({monitors().length} now), including ones created while it lasts.</small>}
                    >
                      <OptionPicker
                        noun="monitors"
                        title="Monitors to silence"
                        items={monitors()}
                        missing={(id) => ({ id, name: `Monitor ${id.slice(0, 8)}`, note: "deleted" })}
                        loaded={alertStore.alerts.loadedTarget === state.target}
                        error={alertStore.alerts.error}
                        empty="No monitors exist yet."
                        max={MAX_SILENCED_MONITORS}
                        full={`A silence can name at most ${MAX_SILENCED_MONITORS} monitors. Silence all of them instead.`}
                        value={draft().monitorIds}
                        onChange={(ids) => field("monitorIds", ids)}
                      />
                    </Show>
                    <Show
                      when={editing()?.status === "active" || ended()}
                      fallback={
                        <>
                          <label>Starts<select value={draft().startsAt ? "later" : "now"} onChange={(e) => field("startsAt", e.currentTarget.value === "now" ? "" : toLocalInput(Date.now()))}>
                            <option value="now">Now</option><option value="later">At a set time</option>
                          </select></label>
                          <Show when={draft().startsAt} fallback={<span />}>
                            <label>Start time<input required type="datetime-local" value={draft().startsAt} onChange={(e) => field("startsAt", e.currentTarget.value || draft().startsAt)} /></label>
                          </Show>
                        </>
                      }
                    >
                      <small class="wide">Started {dateTime(editing()!.starts_at_unix_nano)}.</small>
                    </Show>
                    <label class="wide">Ends<input required type="datetime-local" value={draft().endsAt} onInput={(e) => field("endsAt", e.currentTarget.value)} /></label>
                    <Show when={editable()}>
                      <div class="silence-presets wide" role="group" aria-label="End after">
                        <For each={SILENCE_PRESETS}>{(preset) => (
                          <button type="button" onClick={() => field("endsAt", endAfter(editing()?.status === "active" ? "" : draft().startsAt, preset.ms))}>{preset.label}</button>
                        )}</For>
                      </div>
                    </Show>
                    <label class="wide">Reason (optional)<input maxlength={MAX_SILENCE_REASON} value={draft().reason} onInput={(e) => field("reason", e.currentTarget.value)} /></label>
                  </fieldset>
                  <small class="wide">An alert that is still firing when the silence ends is sent then. One that is over by then is not sent.</small>

                  <Show when={editable()}>
                    <footer class="wide">
                      <Show when={editing()}>{(silence) => (
                        <button class="danger-button" type="button" disabled={store.saving} onClick={() => void end()}>{silence().status === "active" ? "End now" : "Cancel silence"}</button>
                      )}</Show>
                      <span />
                      <button class="primary" type="submit" disabled={store.saving}>{store.saving ? "Saving…" : editing() ? "Save silence" : "Create silence"}</button>
                    </footer>
                  </Show>
                </form>
              </Show>
            </div>
          </Match>
        </Switch>
      </Show>
    </main>
  );
};

export default Silences;
