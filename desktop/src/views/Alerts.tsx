import { For, Match, Switch, createEffect, type Component } from "solid-js";
import { useSearchParams } from "@solidjs/router";

import { setField, state, targets } from "../store";
import AlertMonitors from "./AlertMonitors";
import NotificationDeliveries from "./NotificationDeliveries";
import NotificationTargets from "./NotificationTargets";
import Silences from "./Silences";

const SECTIONS = [
  { id: "monitors", label: "Monitors" },
  { id: "silences", label: "Silences" },
  { id: "deliveries", label: "Deliveries" },
  { id: "targets", label: "Notification targets" },
] as const;

const Alerts: Component = () => {
  const [params, setParams] = useSearchParams<{ section?: string; target?: string }>();
  const section = () => SECTIONS.find((entry) => entry.id === params.section)?.id ?? "monitors";

  // Links in notifications name the connection their monitor is served by.
  // Select it once the configured connections are known; one that does not
  // exist here leaves the selection alone.
  createEffect(() => {
    const target = params.target;
    if (!target || targets().length === 0) return;
    if (target !== state.target && targets().some((entry) => entry.id === target)) setField("target", target);
    setParams({ target: undefined }, { replace: true });
  });

  return (
    <div class="alerts-page">
      <nav class="alerts-sections" aria-label="Alerts sections">
        <For each={SECTIONS}>{(entry) => (
          <button
            type="button"
            classList={{ active: section() === entry.id }}
            aria-current={section() === entry.id ? "page" : undefined}
            onClick={() => setParams({ section: entry.id === "monitors" ? undefined : entry.id, monitor: undefined, status: undefined })}
          >{entry.label}</button>
        )}</For>
      </nav>
      <Switch>
        <Match when={section() === "monitors"}><AlertMonitors /></Match>
        <Match when={section() === "silences"}><Silences /></Match>
        <Match when={section() === "deliveries"}><NotificationDeliveries /></Match>
        <Match when={section() === "targets"}><NotificationTargets /></Match>
      </Switch>
    </div>
  );
};

export default Alerts;
