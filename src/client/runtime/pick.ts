/**
 * Copy exactly `keys` of `source` into a new object, so a part wired from a shared context receives only the fields it
 * declares rather than the whole context.
 *
 * @param source The shared context.
 * @param keys The fields to copy.
 * @returns A new object holding only those fields.
 */
export function pick<T extends object, const K extends readonly (keyof T)[]>(
  source: T,
  keys: K,
): Pick<T, K[number]> {
  const picked = {} as Pick<T, K[number]>;
  for (const key of keys) picked[key as K[number]] = source[key as K[number]];
  return picked;
}
