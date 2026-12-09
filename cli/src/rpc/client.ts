import { CliError, type ErrorCode } from "./errors.ts";
import { LineWriter, readLines } from "./framing.ts";
import { isProgress, isResponse, isStreamEvent } from "./protocol.ts";
import type { MethodName, Params, Result } from "./methods.ts";

interface Pending {
  resolve(value: unknown): void;
  reject(error: unknown): void;
  onEvent?: (data: unknown) => void;
}

/** A connection to the daemon. Calls are multiplexed by JSON-RPC id over one socket. */
export class RpcClient implements Disposable {
  #nextId = 1;
  readonly #pending = new Map<number, Pending>();
  readonly #writer: LineWriter;
  readonly #reader: Promise<void>;
  #closed = false;

  /** Receives each warning the daemon attaches to a result. */
  onWarning: (message: string) => void = () => {};
  /** Receives progress notes while a request waits on something slow. */
  onProgress: (message: string) => void = () => {};

  private constructor(private readonly conn: Deno.UnixConn) {
    this.#writer = new LineWriter(conn.writable.getWriter());
    this.#reader = this.#read();
  }

  /** Connect to a listening daemon; throws `NotFound`/`ConnectionRefused` when none is listening. */
  static async connect(socket: string): Promise<RpcClient> {
    const conn = await Deno.connect({ transport: "unix", path: socket });
    return new RpcClient(conn);
  }

  /** Call a method and await its result. */
  call<M extends MethodName>(method: M, params: Params<M>): Promise<Result<M>> {
    return this.#send(method, params) as Promise<Result<M>>;
  }

  /** Call a streaming method; `onEvent` receives each event until the final result arrives. */
  stream<M extends MethodName>(method: M, params: Params<M>, onEvent: (data: unknown) => void): Promise<Result<M>> {
    return this.#send(method, params, onEvent) as Promise<Result<M>>;
  }

  #send(method: string, params: unknown, onEvent?: (data: unknown) => void): Promise<unknown> {
    if (this.#closed) return Promise.reject(new CliError("DAEMON_UNAVAILABLE", "Connection to the daemon is closed"));
    const id = this.#nextId++;
    return new Promise((resolve, reject) => {
      this.#pending.set(id, { resolve, reject, onEvent });
      void this.#writer.write({ jsonrpc: "2.0", id, method, params });
    });
  }

  async #read(): Promise<void> {
    try {
      for await (const message of readLines(this.conn.readable)) {
        if (isProgress(message)) {
          if (this.#pending.has(message.params.id)) this.onProgress(message.params.message);
        } else if (isStreamEvent(message)) {
          this.#pending.get(message.params.id)?.onEvent?.(message.params.data);
        } else if (isResponse(message)) {
          const pending = this.#pending.get(message.id);
          if (!pending) continue;
          this.#pending.delete(message.id);
          if ("error" in message) {
            const data = message.error.data;
            pending.reject(
              new CliError((data?.code ?? "INTERNAL") as ErrorCode, message.error.message, data?.hint, data?.details),
            );
          } else {
            for (const warning of message.warnings ?? []) this.onWarning(warning);
            pending.resolve(message.result);
          }
        }
      }
    } catch {
      // connection reset
    } finally {
      this.#closed = true;
      for (const pending of this.#pending.values()) {
        pending.reject(new CliError("DAEMON_UNAVAILABLE", "The daemon closed the connection"));
      }
      this.#pending.clear();
    }
  }

  /** Whether this connection has closed, including a disconnect initiated by the daemon. */
  get closed(): boolean {
    return this.#closed;
  }

  /** Close the connection; in-flight calls reject. */
  async close(): Promise<void> {
    this.#closed = true;
    await this.#writer.close().catch(() => {});
    try {
      this.conn.close();
    } catch {
      // already closed
    }
    await this.#reader;
  }

  [Symbol.dispose](): void {
    void this.close();
  }
}
