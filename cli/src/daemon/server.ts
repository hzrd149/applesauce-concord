import { APP_ERROR, CliError, toCliError } from "../rpc/errors.ts";
import { LineWriter, readLines } from "../rpc/framing.ts";
import { isRequest, type RpcRequest } from "../rpc/protocol.ts";

/** Per-request context handed to a method handler. */
export interface HandlerContext {
  /** Send a stream event to the caller before the final result. */
  emit(data: unknown): void;
  /** Aborted when the caller disconnects or the daemon shuts down. */
  signal: AbortSignal;
  /** Attach a warning to the result: it is usable but partial. Repeats are sent once. */
  warn(message: string): void;
  /** Tell the caller now what a slow request is waiting on. */
  progress(message: string): void;
}

/** A method handler: receives decoded params, returns the JSON-safe result. */
// deno-lint-ignore no-explicit-any
export type Handler = (params: any, ctx: HandlerContext) => unknown | Promise<unknown>;

/** Dispatches NDJSON JSON-RPC requests from Unix socket connections to handlers. */
export class RpcServer {
  readonly #handlers: Map<string, Handler>;
  readonly #connections = new Set<{ conn: Deno.Conn; abort: AbortController }>();
  #listener?: Deno.Listener;

  constructor(handlers: Record<string, Handler>) {
    this.#handlers = new Map(Object.entries(handlers));
  }

  /** Accept connections until {@link close} is called. */
  async serve(listener: Deno.Listener): Promise<void> {
    this.#listener = listener;
    const pending = new Set<Promise<void>>();
    try {
      for await (const conn of listener) {
        const task = this.#handle(conn).finally(() => pending.delete(task));
        pending.add(task);
      }
    } catch (error) {
      if (!(error instanceof Deno.errors.BadResource)) throw error;
    }
    await Promise.allSettled(pending);
  }

  /** Stop accepting, abort in-flight handlers and close every connection. */
  close(): void {
    try {
      this.#listener?.close();
    } catch {
      // already closed
    }
    for (const { conn, abort } of this.#connections) {
      abort.abort();
      try {
        conn.close();
      } catch {
        // already closed
      }
    }
  }

  async #handle(conn: Deno.Conn): Promise<void> {
    const entry = { conn, abort: new AbortController() };
    this.#connections.add(entry);
    const writer = new LineWriter(conn.writable.getWriter());
    const inflight = new Set<Promise<void>>();
    try {
      for await (const message of readLines(conn.readable)) {
        if (!isRequest(message)) {
          await writer.write({
            jsonrpc: "2.0",
            id: (message as { id?: unknown })?.id ?? null,
            error: { code: -32600, message: "Invalid request" },
          });
          continue;
        }
        const task = this.#dispatch(message, writer, entry.abort.signal).finally(() => inflight.delete(task));
        inflight.add(task);
      }
    } catch {
      // connection reset: fall through to cleanup
    } finally {
      entry.abort.abort();
      await Promise.allSettled(inflight);
      await writer.close();
      this.#connections.delete(entry);
      try {
        conn.close();
      } catch {
        // already closed by the writer or peer
      }
    }
  }

  async #dispatch(request: RpcRequest, writer: LineWriter, signal: AbortSignal): Promise<void> {
    const { id, method } = request;
    const handler = this.#handlers.get(method);
    try {
      if (!handler) {
        throw new CliError(
          "UNKNOWN_METHOD",
          `Unknown method: ${method}`,
          "Is the daemon older than the CLI? Run `concord daemon restart`.",
        );
      }
      const warnings = new Set<string>();
      const ctx: HandlerContext = {
        emit: (data) => void writer.write({ jsonrpc: "2.0", method: "stream", params: { id, data } }),
        signal,
        warn: (message) => warnings.add(message),
        progress: (message) => void writer.write({ jsonrpc: "2.0", method: "progress", params: { id, message } }),
      };
      const result = await handler(request.params ?? {}, ctx);
      await writer.write({
        jsonrpc: "2.0",
        id,
        result: result ?? null,
        ...(warnings.size ? { warnings: [...warnings] } : {}),
      });
    } catch (error) {
      const e = toCliError(error);
      await writer.write({
        jsonrpc: "2.0",
        id,
        error: { code: APP_ERROR, message: e.message, data: { code: e.code, hint: e.hint, details: e.data } },
      });
    }
  }
}
