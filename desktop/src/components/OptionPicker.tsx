import { For, Show, createMemo, createSignal, type Component } from "solid-js";

import { pickerOptions, type PickerItem } from "../pickerOptions";

/** Checkboxes for a bounded choice out of a list that may be long. */
const OptionPicker: Component<{
  /** What is picked, in the plural: "targets". */
  noun: string;
  title: string;
  items: readonly PickerItem[];
  missing: (id: string) => PickerItem;
  loaded: boolean;
  error: string | null;
  /** Shown when there is nothing to pick from. */
  empty: string;
  max: number;
  /** Shown when `max` are picked. */
  full: string;
  value: string[];
  onChange: (ids: string[]) => void;
}> = (props) => {
  const [filter, setFilter] = createSignal("");
  const view = createMemo(() => pickerOptions(props.items, props.value, props.missing, filter()));
  const full = () => props.value.length >= props.max;
  const toggle = (id: string, selected: boolean) =>
    props.onChange(selected ? [...props.value, id] : props.value.filter((entry) => entry !== id));

  return (
    <div class="option-picker wide" role="group" aria-label={props.title}>
      <span class="option-picker-title">{props.title}</span>
      <Show
        when={props.loaded}
        fallback={<small>{props.error ? `Unavailable: ${props.error}` : `Loading ${props.noun}…`}</small>}
      >
        <Show when={props.items.length > 10}>
          <input type="search" placeholder={`Filter ${props.noun}`} aria-label={`Filter ${props.noun}`} value={filter()} onInput={(e) => setFilter(e.currentTarget.value)} />
        </Show>
        <Show when={view().options.length > 0} fallback={<small>{filter() ? "Nothing matches." : props.empty}</small>}>
          <div class="option-picker-options">
            <For each={view().options}>{(option) => (
              <label class="alert-enabled">
                <input
                  type="checkbox"
                  checked={option.selected}
                  disabled={!option.selected && full()}
                  onChange={(e) => toggle(option.id, e.currentTarget.checked)}
                />
                <span class="option-picker-name">{option.name}</span>
                <Show when={option.note}><small>{option.note}</small></Show>
              </label>
            )}</For>
          </div>
        </Show>
        <Show when={view().hidden > 0}><small>{view().hidden} more; filter to find them.</small></Show>
        <Show when={full()}><small>{props.full}</small></Show>
      </Show>
    </div>
  );
};

export default OptionPicker;
