/** Common file extensions and their MIME types; the first extension listed for a type is the one files are saved with. */
const TYPES: [string, string][] = [
  ["png", "image/png"],
  ["jpg", "image/jpeg"],
  ["jpeg", "image/jpeg"],
  ["gif", "image/gif"],
  ["webp", "image/webp"],
  ["avif", "image/avif"],
  ["svg", "image/svg+xml"],
  ["heic", "image/heic"],
  ["mp4", "video/mp4"],
  ["webm", "video/webm"],
  ["mov", "video/quicktime"],
  ["mp3", "audio/mpeg"],
  ["m4a", "audio/mp4"],
  ["ogg", "audio/ogg"],
  ["opus", "audio/opus"],
  ["wav", "audio/wav"],
  ["flac", "audio/flac"],
  ["pdf", "application/pdf"],
  ["txt", "text/plain"],
  ["log", "text/plain"],
  ["md", "text/markdown"],
  ["html", "text/html"],
  ["csv", "text/csv"],
  ["json", "application/json"],
  ["zip", "application/zip"],
  ["gz", "application/gzip"],
  ["tar", "application/x-tar"],
];

const BY_EXTENSION = new Map(TYPES);
const BY_TYPE = new Map<string, string>();
for (const [extension, type] of TYPES) if (!BY_TYPE.has(type)) BY_TYPE.set(type, extension);

/** The MIME type for a file name's extension, or `application/octet-stream`. */
export function mimeFor(name: string): string {
  const dot = name.lastIndexOf(".");
  const extension = dot > 0 ? name.slice(dot + 1).toLowerCase() : "";
  return BY_EXTENSION.get(extension) ?? "application/octet-stream";
}

/** The file extension (without the dot) for a MIME type, or `bin`. Parameters such as `; charset=…` are ignored. */
export function extensionFor(type: string | undefined): string {
  return BY_TYPE.get(type?.split(";")[0].trim().toLowerCase() ?? "") ?? "bin";
}
