/** Stable error codes shared by the daemon and the CLI. */
export type ErrorCode =
  | "BAD_REQUEST"
  | "UNKNOWN_METHOD"
  | "NO_SIGNER"
  | "NOT_READY"
  | "NOT_FOUND"
  | "AMBIGUOUS"
  | "PERMISSION"
  | "SIGNER_EXISTS"
  | "TIMEOUT"
  /** A remote server refused the request, and retrying will meet the same refusal. */
  | "REFUSED"
  | "DAEMON_UNAVAILABLE"
  | "INTERNAL";

/** An error that crosses the socket intact: a stable code, a message, and an optional next step for the user. */
export class CliError extends Error {
  override name = "CliError";
  constructor(readonly code: ErrorCode, message: string, readonly hint?: string, readonly data?: unknown) {
    super(message);
  }
}

/** Serialized form of a {@link CliError} inside a JSON-RPC error response's `data`. */
export interface ErrorData {
  code: ErrorCode;
  hint?: string;
  details?: unknown;
}

/** JSON-RPC error code used for every application error; the stable code rides in `data.code`. */
export const APP_ERROR = -32000;

/** Convert any thrown value to a {@link CliError}. */
export function toCliError(error: unknown): CliError {
  if (error instanceof CliError) return error;
  if (error instanceof Error) return new CliError("INTERNAL", error.message);
  return new CliError("INTERNAL", String(error));
}
