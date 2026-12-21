import { For, Show, createMemo, createSignal, type Component } from "solid-js";

import { MAX_NOTIFICATION_TARGETS } from "../alertStore";
import { notificationTargetStore, targetOptions } from "../notificationTargetStore";
import { state } from "../store";

/** Which notification targets a monitor notifies. */
const NotificationTargetPicker: Component<{ value: string[]; onChange: (ids: string[]) => void }> = (props) => {
  const store = notificationTargetStore.notificationTargets;
  const [filter, setFilter] = createSignal("");
  const loaded = () => store.loadedTarget === state.target;
  const view = createMemo(() => targetOptions(store.targets, props.value, filter()));
  const full = () => props.value.length >= MAX_NOTIFICATION_TARGETS;
  const toggle = (id: string, selected: boolean) =>
    props.onChange(selected ? [...props.value, id] : props.value.filter((entry) => entry !== id));

  return (
    <div class="target-picker wide" role="group" aria-label="Notification targets">
      <span class="target-picker-title">Notify when this monitor fires and when it resolves</span>
      <Show
        when={loaded()}
        fallback={<small>{store.error ? `Notification targets are unavailable: ${store.error}` : "Loading notification targets…"}</small>}
      >
        <Show when={store.targets.length > 10}>
          <input type="search" placeholder="Filter targets" aria-label="Filter targets" value={filter()} onInput={(e) => setFilter(e.currentTarget.value)} />
        </Show>
        <Show when={view().options.length > 0} fallback={<small>{filter() ? "No target matches." : "No notification targets exist yet. Add one under Notification targets."}</small>}>
          <div class="target-picker-options">
            <For each={view().options}>{(option) => (
              <label class="alert-enabled">
                <input
                  type="checkbox"
                  checked={option.selected}
                  disabled={!option.selected && full()}
                  onChange={(e) => toggle(option.id, e.currentTarget.checked)}
                />
                <span class="target-picker-name">{option.name}</span>
                <Show when={option.state !== "enabled"}>
                  <small>{option.state === "deleted" ? "deleted, notifies nobody" : "disabled, deliveries wait"}</small>
                </Show>
              </label>
            )}</For>
          </div>
        </Show>
        <Show when={view().hidden > 0}><small>{view().hidden} more; filter to find them.</small></Show>
        <Show when={full()}><small>A monitor can notify at most {MAX_NOTIFICATION_TARGETS} targets.</small></Show>
      </Show>
    </div>
  );
};

export default NotificationTargetPicker;
