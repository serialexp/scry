//! The alert API's Unix-nanosecond strings, as text and as form fields.

export function nanosToMs(nanos: string): number {
  return Number(BigInt(nanos) / 1_000_000n);
}

export function msToNanos(ms: number): string {
  return (BigInt(ms) * 1_000_000n).toString();
}

export function dateTime(nanos: string): string {
  return new Date(nanosToMs(nanos)).toLocaleString();
}

/** The value of a `datetime-local` input: local time, to the minute. */
export function toLocalInput(ms: number): string {
  const at = new Date(ms);
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${at.getFullYear()}-${pad(at.getMonth() + 1)}-${pad(at.getDate())}T${pad(at.getHours())}:${pad(at.getMinutes())}`;
}

/** NaN when it is not a complete time. */
export function fromLocalInput(value: string): number {
  return new Date(value).getTime();
}
