import { describe, expect, it } from "vitest";

import { pickerOptions } from "./pickerOptions";

const items = [{ id: "b", name: "Beta" }, { id: "c", name: "Gamma", note: "disabled" }, { id: "a", name: "Alpha" }];
const missing = (id: string) => ({ id, name: `Item ${id}`, note: "deleted" });

describe("picker options", () => {
  it("keeps every selected item visible, including missing ones, whatever the filter", () => {
    const { options } = pickerOptions(items, ["c", "gone"], missing, "alp");
    expect(options.map(({ id, note, selected }) => [id, note, selected])).toEqual([
      ["c", "disabled", true], ["gone", "deleted", true], ["a", undefined, false],
    ]);
  });

  it("bounds the unselected items and counts the rest", () => {
    const { options, hidden } = pickerOptions(items, [], missing, "", 2);
    expect(options.map((option) => option.name)).toEqual(["Alpha", "Beta"]);
    expect(hidden).toBe(1);
  });
});
