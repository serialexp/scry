import { createMemo, type Component } from "solid-js";

import { MAX_NOTIFICATION_TARGETS } from "../alertStore";
import { notificationTargetStore } from "../notificationTargetStore";
import { state } from "../store";
import OptionPicker from "./OptionPicker";

/** Which notification targets a monitor notifies. */
const NotificationTargetPicker: Component<{ value: string[]; onChange: (ids: string[]) => void }> = (props) => {
  const store = notificationTargetStore.notificationTargets;
  const items = createMemo(() => store.targets.map((target) => ({
    id: target.id, name: target.name, note: target.enabled ? undefined : "disabled, deliveries wait",
  })));
  return (
    <OptionPicker
      noun="targets"
      title="Notify when this monitor fires and when it resolves"
      items={items()}
      missing={(id) => ({ id, name: `Target ${id.slice(0, 8)}`, note: "deleted, notifies nobody" })}
      loaded={store.loadedTarget === state.target}
      error={store.error}
      empty="No notification targets exist yet. Add one under Notification targets."
      max={MAX_NOTIFICATION_TARGETS}
      full={`A monitor can notify at most ${MAX_NOTIFICATION_TARGETS} targets.`}
      value={props.value}
      onChange={props.onChange}
    />
  );
};

export default NotificationTargetPicker;
