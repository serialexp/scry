export interface PickerItem {
  id: string;
  name: string;
  /** What to know before picking it. */
  note?: string;
}

export interface PickerOption extends PickerItem {
  selected: boolean;
}

/** Selected items first, in selection order, then up to `limit` others whose
 *  name matches `filter`. `missing` describes a selected ID without an item. */
export function pickerOptions(
  items: readonly PickerItem[],
  selected: readonly string[],
  missing: (id: string) => PickerItem,
  filter: string,
  limit = 50,
): { options: PickerOption[]; hidden: number } {
  const byId = new Map(items.map((item) => [item.id, item]));
  const chosen = new Set(selected);
  const needle = filter.trim().toLowerCase();
  const others = items
    .filter((item) => !chosen.has(item.id) && item.name.toLowerCase().includes(needle))
    .sort((a, b) => a.name.localeCompare(b.name));
  return {
    options: [
      ...selected.map((id) => ({ ...(byId.get(id) ?? missing(id)), selected: true })),
      ...others.slice(0, limit).map((item) => ({ ...item, selected: false })),
    ],
    hidden: Math.max(0, others.length - limit),
  };
}
