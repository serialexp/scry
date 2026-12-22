import { For, Match, Show, Switch, createEffect, createMemo, on, onCleanup, onMount, type Component } from "solid-js";
import { A, useSearchParams } from "@solidjs/router";

import { alertStore } from "../alertStore";
import {
  DELIVERY_STATUSES,
  deliveryStore,
  displayDelivery,
  explainFailure,
  explainResult,
  statusLabel,
  type Delivery,
  type DeliveryFilter,
  type DeliveryStatus,
} from "../deliveryStore";
import { dateTime } from "../alertTime";
import { formatIssueAge, pollWhileVisible } from "../issueStore";
import { inBrowser, state, targets } from "../store";

const POLL_MS = 10_000;

const DeliveryDetails: Component<{ delivery: Delivery }> = (props) => {
  const detail = () => deliveryStore.deliveries.detail;
  const expires = () => (props.delivery.expires_at_unix_nano ? dateTime(props.delivery.expires_at_unix_nano) : "—");
  return (
    <div class="delivery-detail">
      <Switch>
        <Match when={props.delivery.held && props.delivery.next_attempt_at_unix_nano}>
          {(until) => (
            <p>
              Held by a <A href="/alerts?section=silences">silence</A> until {dateTime(until())}.
              It is sent then if the alert is still firing, and dropped if it is not.
            </p>
          )}
        </Match>
        <Match when={props.delivery.paused}>
          <p>Waiting because its target is disabled. It is sent once the target is enabled, or fails at {expires()}.</p>
        </Match>
        <Match when={props.delivery.blocked}>
          <p>Waiting for an earlier notification of this alert to finish at the same target.</p>
        </Match>
        <Match when={props.delivery.next_attempt_at_unix_nano}>
          {(next) => <p>Next attempt {dateTime(next())}. Gives up at {expires()}.</p>}
        </Match>
      </Switch>
      <Show when={detail()} fallback={<p>Loading attempts…</p>}>
        {(loaded) => (
          <Show when={loaded().results.length > 0} fallback={<p>Not attempted yet.</p>}>
            <ol>
              <For each={loaded().results}>{(result) => (
                <li>
                  <time>{dateTime(result.finished_at_unix_nano)}</time>{" "}
                  {explainResult(result)}
                </li>
              )}</For>
            </ol>
          </Show>
        )}
      </Show>
      <p class="delivery-links">
        <A href={`/alerts?monitor=${props.delivery.monitor_id}`}>Open monitor</A>
        <small>Event {props.delivery.event_id}</small>
      </p>
    </div>
  );
};

const NotificationDeliveries: Component = () => {
  const [params, setParams] = useSearchParams<{ monitor?: string; status?: string }>();
  const store = deliveryStore.deliveries;
  const configured = createMemo(() => targets().find((target) => target.id === state.target)?.alerts === true);
  const filter = createMemo<DeliveryFilter>(() => {
    if (params.monitor) return { by: "monitor", value: params.monitor };
    const status = DELIVERY_STATUSES.find((entry) => entry === params.status);
    return status ? { by: "status", value: status } : { by: "all" };
  });
  const refresh = () => (inBrowser && configured() ? deliveryStore.load(state.target, filter()) : Promise.resolve());

  onMount(() => onCleanup(pollWhileVisible(refresh, POLL_MS)));
  createEffect(on([() => state.target, configured, filter], () => void refresh(), { defer: true }));

  const count = (status: DeliveryStatus) => store.counts.find((entry) => entry.status === status)?.count ?? 0;
  const monitorName = () =>
    alertStore.alerts.monitors.find((entry) => entry.monitor.id === params.monitor)?.monitor.name
    ?? store.deliveries.find((entry) => entry.monitor_id === params.monitor)?.monitor_name
    ?? params.monitor;

  return (
    <main class="alerts-view">
      <header class="alerts-toolbar">
        <div><h1>Deliveries</h1><p>Notifications sent for monitors in the last seven days.</p></div>
        <div class="alerts-toolbar-actions">
          <button type="button" onClick={() => void refresh()} disabled={!configured() || store.loading}>{store.loading ? "Refreshing…" : "Refresh"}</button>
        </div>
      </header>

      <Show when={!inBrowser}><div class="alerts-error">Notification deliveries are available only in the browser UI.</div></Show>
      <Show when={inBrowser && !configured()}>
        <div class="alerts-admin-notice"><strong>Alerting is not configured.</strong> The selected target does not advertise alerting capability.</div>
      </Show>
      <Show when={store.error}>{(message) => <div class="alerts-error" role="alert">{message()}</div>}</Show>

      <Show when={configured()}>
        <div class="delivery-filters" role="group" aria-label="Filter deliveries">
          <Show
            when={params.monitor}
            fallback={
              <>
                <button type="button" aria-pressed={filter().by === "all"} onClick={() => setParams({ status: undefined })}>All</button>
                <For each={DELIVERY_STATUSES}>{(status) => (
                  <button type="button" aria-pressed={params.status === status} onClick={() => setParams({ status })}>
                    {statusLabel(status)} <span>{count(status)}</span>
                  </button>
                )}</For>
              </>
            }
          >
            <button type="button" aria-pressed="true" onClick={() => setParams({ monitor: undefined })}>Monitor: {monitorName()} ×</button>
          </Show>
        </div>
        <Switch>
          <Match when={store.deliveries.length === 0 && store.loading}><div class="alerts-empty">Loading deliveries…</div></Match>
          <Match when={store.deliveries.length === 0}>
            <div class="alerts-empty">
              <strong>No deliveries</strong>
              <span>{filter().by === "all" ? "A notification appears here when a monitor with notification targets fires or resolves." : "Nothing matches this filter."}</span>
            </div>
          </Match>
          <Match when={true}>
            <section class="alerts-list" aria-label="Notification deliveries">
              <For each={store.deliveries}>{(delivery) => {
                const display = () => displayDelivery(delivery);
                const open = () => store.openId === delivery.event_id;
                return (
                  <>
                    <button class="alert-row" classList={{ selected: open() }} type="button" aria-expanded={open()} onClick={() => void deliveryStore.toggle(state.target, delivery.event_id)}>
                      <span class={`alert-status status-${display().tone}`}>{display().label}</span>
                      <span class="alert-row-main">
                        <strong>{delivery.transition === "firing" ? "Firing" : "Resolved"}: {delivery.monitor_name}</strong>
                        <small>
                          to {delivery.target_name ?? "a deleted target"} · {delivery.attempt_count} {delivery.attempt_count === 1 ? "attempt" : "attempts"}
                          <Show when={explainFailure(delivery.last_error_class, delivery.last_http_status)}>{(text) => ` · ${text()}`}</Show>
                        </small>
                      </span>
                      <span class="alert-row-value"><small title={dateTime(delivery.created_at_unix_nano)}>{formatIssueAge(Number(delivery.created_at_unix_nano))}</small></span>
                    </button>
                    <Show when={open()}><DeliveryDetails delivery={delivery} /></Show>
                  </>
                );
              }}</For>
            </section>
            <Show when={store.next}>
              <div class="delivery-more"><button type="button" disabled={store.loading} onClick={() => void deliveryStore.loadMore(state.target, filter())}>Load older</button></div>
            </Show>
          </Match>
        </Switch>
      </Show>
    </main>
  );
};

export default NotificationDeliveries;
