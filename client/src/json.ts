/** Checked access into parsed JSON of unknown shape. */
export function field(value: unknown, key: string): unknown {
  if (value === null || typeof value !== "object" || Array.isArray(value) || !(key in value)) return undefined;
  return Reflect.get(value, key);
}
