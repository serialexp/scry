//! Lightweight accessible autocomplete combobox for dashboard panel editors
//! (metric names, label keys, and label values). Allows freeform typing while
//! offering keyboard- and pointer-selectable suggestions from live metadata.

import { For, Show, createMemo, createSignal, type Component } from "solid-js";

const MAX_SUGGESTIONS = 200;

export interface AutocompleteInputProps {
  value: string;
  options: readonly string[];
  loading?: boolean;
  placeholder?: string;
  ariaLabel?: string;
  class?: string;
  onFocus?: () => void;
  onInput: (value: string) => void;
  onSelect?: (value: string) => void;
}

let nextListId = 1;

const AutocompleteInput: Component<AutocompleteInputProps> = (props) => {
  const listId = `ac-list-${nextListId++}`;
  const [open, setOpen] = createSignal(false);
  const [activeIdx, setActiveIdx] = createSignal(-1);

  const filtered = createMemo(() => {
    const q = props.value.trim().toLowerCase();
    const opts = props.options;
    if (q === "") {
      return {
        items: opts.slice(0, MAX_SUGGESTIONS),
        overflow: Math.max(0, opts.length - MAX_SUGGESTIONS),
      };
    }
    const prefix: string[] = [];
    const contains: string[] = [];
    for (const opt of opts) {
      const low = opt.toLowerCase();
      if (low.startsWith(q)) prefix.push(opt);
      else if (low.includes(q)) contains.push(opt);
    }
    const all = [...prefix, ...contains];
    return {
      items: all.slice(0, MAX_SUGGESTIONS),
      overflow: Math.max(0, all.length - MAX_SUGGESTIONS),
    };
  });

  function choose(val: string): void {
    setOpen(false);
    setActiveIdx(-1);
    if (props.onSelect) {
      props.onSelect(val);
    } else {
      props.onInput(val);
    }
  }

  return (
    <div class={`ac-wrap ${props.class ?? ""}`.trim()}>
      <input
        type="text"
        role="combobox"
        autocomplete="off"
        spellcheck={false}
        aria-label={props.ariaLabel}
        aria-autocomplete="list"
        aria-expanded={open()}
        aria-controls={open() ? listId : undefined}
        placeholder={props.placeholder}
        value={props.value}
        onFocus={() => {
          setOpen(true);
          setActiveIdx(-1);
          props.onFocus?.();
        }}
        onBlur={() => {
          setOpen(false);
          setActiveIdx(-1);
        }}
        onInput={(e) => {
          setOpen(true);
          setActiveIdx(-1);
          props.onInput(e.currentTarget.value);
        }}
        onKeyDown={(e) => {
          const items = filtered().items;
          if (e.key === "ArrowDown") {
            e.preventDefault();
            setOpen(true);
            if (items.length > 0) {
              setActiveIdx((idx) => (idx + 1) % items.length);
            }
          } else if (e.key === "ArrowUp") {
            e.preventDefault();
            setOpen(true);
            if (items.length > 0) {
              setActiveIdx((idx) => (idx <= 0 ? items.length - 1 : idx - 1));
            }
          } else if (e.key === "Enter" && open()) {
            const idx = activeIdx();
            if (idx >= 0 && idx < items.length) {
              e.preventDefault();
              choose(items[idx]!);
            } else if (items.length === 1 && items[0]!.toLowerCase() === props.value.trim().toLowerCase()) {
              e.preventDefault();
              choose(items[0]!);
            } else {
              setOpen(false);
            }
          } else if (e.key === "Escape" && open()) {
            e.preventDefault();
            setOpen(false);
            setActiveIdx(-1);
          }
        }}
      />

      <Show when={open() && (filtered().items.length > 0 || props.loading)}>
        <div id={listId} class="ac-menu" role="listbox">
          <Show
            when={filtered().items.length > 0}
            fallback={<div class="ac-empty">Loading suggestions…</div>}
          >
            <For each={filtered().items}>
              {(opt, idx) => (
                <button
                  type="button"
                  role="option"
                  class="ac-opt"
                  classList={{
                    active: activeIdx() === idx(),
                    selected: opt === props.value,
                  }}
                  aria-selected={opt === props.value}
                  onPointerDown={(e) => {
                    e.preventDefault();
                    choose(opt);
                  }}
                >
                  {opt}
                </button>
              )}
            </For>
            <Show when={filtered().overflow > 0}>
              <div class="ac-empty">+{filtered().overflow} more — type to filter</div>
            </Show>
          </Show>
        </div>
      </Show>
    </div>
  );
};

export default AutocompleteInput;
