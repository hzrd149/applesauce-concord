import type { ErrorData } from "./errors.ts";

/** A JSON-RPC 2.0 request from the CLI. */
export interface RpcRequest {
  jsonrpc: "2.0";
  id: number;
  method: string;
  params?: unknown;
}

/** A JSON-RPC 2.0 response from the daemon; for a streaming method it also ends the stream. */
export type RpcResponse =
  /** `warnings` (an extension) flags a result that is usable but partial, such as a read made mid-sync. */
  | { jsonrpc: "2.0"; id: number; result: unknown; warnings?: string[] }
  | { jsonrpc: "2.0"; id: number; error: { code: number; message: string; data?: ErrorData } };

/** A stream event for the request `id`, sent zero or more times before that request's response. */
export interface RpcStreamEvent {
  jsonrpc: "2.0";
  method: "stream";
  params: { id: number; data: unknown };
}

/** Progress for the request `id` while it waits on something slow; shown to the user, never part of the result. */
export interface RpcProgress {
  jsonrpc: "2.0";
  method: "progress";
  params: { id: number; message: string };
}

/** Narrow an arbitrary parsed line to a progress note. */
export function isProgress(message: unknown): message is RpcProgress {
  if (typeof message !== "object" || message === null) return false;
  const m = message as Record<string, unknown>;
  const params = m.params as { id?: unknown; message?: unknown } | undefined;
  return m.method === "progress" && typeof params?.id === "number" && typeof params.message === "string";
}

/** Narrow an arbitrary parsed line to a request. */
export function isRequest(message: unknown): message is RpcRequest {
  if (typeof message !== "object" || message === null) return false;
  const m = message as Record<string, unknown>;
  return m.jsonrpc === "2.0" && typeof m.id === "number" && typeof m.method === "string";
}

/** Narrow an arbitrary parsed line to a stream event. */
export function isStreamEvent(message: unknown): message is RpcStreamEvent {
  if (typeof message !== "object" || message === null) return false;
  const m = message as Record<string, unknown>;
  return m.method === "stream" && typeof (m.params as { id?: unknown } | undefined)?.id === "number";
}

/** Narrow an arbitrary parsed line to a response. */
export function isResponse(message: unknown): message is RpcResponse {
  if (typeof message !== "object" || message === null) return false;
  const m = message as Record<string, unknown>;
  return m.jsonrpc === "2.0" && typeof m.id === "number" && ("result" in m || "error" in m);
}
