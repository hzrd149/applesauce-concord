import meta from "../deno.json" with { type: "json" };

/** The CLI package version. */
export const VERSION: string = meta.version;
