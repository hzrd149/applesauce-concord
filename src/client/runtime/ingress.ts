import type { NostrEvent } from "applesauce-core/helpers/event";
import { getSeenRelays } from "applesauce-core/helpers/relays";
import { checkChatBinding } from "../../helpers/chat.ts";
import { rumorExpiration } from "../../helpers/expiration.ts";
import { EPHEMERAL_GIFT_WRAP_KIND, GIFT_WRAP_KIND } from "../../helpers/gift-wrap.ts";
import type { PlaneInfo } from "../../helpers/keys.ts";
import type { DecodedEvent } from "../../types.ts";
import { createReceiveDecoder } from "../sync/receive.ts";
import type { Envelope, EnvelopeRelay, EnvelopeSource } from "../storage/envelopes/database.ts";
import { envelopeFromDecoded } from "../storage/envelopes/evidence.ts";

/** Authenticated admission; only durable wraps have an envelope row. */
export type IngressInput =
  | { kind: "durable"; envelope: Envelope; decoded: DecodedEvent }
  | { kind: "ephemeral"; decoded: DecodedEvent; plane: PlaneInfo };

/** Verify wire bytes and authority-independent admission before any retained evidence is constructed. */
export class Ingress {
  private readonly decode = createReceiveDecoder();
  private closed = false;

  constructor(private readonly now: () => number = Date.now) {}

  /** Authenticate against a held capability and retain its exact verified source coordinates. */
  open(
    wire: NostrEvent,
    plane: PlaneInfo,
    partition: string,
    source: (decoded: DecodedEvent) => readonly EnvelopeSource[],
    observations: readonly EnvelopeRelay[] = [],
  ): IngressInput | undefined {
    if (this.closed || (wire.kind !== GIFT_WRAP_KIND && wire.kind !== EPHEMERAL_GIFT_WRAP_KIND)) return;
    const decoded = this.decode(wire, plane);
    if (!decoded) return;
    const now = this.now();
    const expiresAt = plane.type === "channel" ? rumorExpiration(decoded.rumor) : undefined;
    // CORD-02 §5 / CORD-03 §3 / CORD-08 §3: current roster cannot override wire
    // binding, the future horizon or the author's own signed expiration.
    if (plane.type === "channel") {
      const epoch = decoded.readSource?.epoch ?? plane.epoch;
      if (epoch === undefined || !plane.channelId || !checkChatBinding(decoded.rumor.tags, plane.channelId, epoch)) {
        return;
      }
      const writer = decoded.rumor.tags.filter(([name]) => name === "wepoch");
      if (
        plane.writerEpoch === undefined
          ? writer.length !== 0
          : writer.length !== 1 || writer[0][1] !== String(plane.writerEpoch)
      ) return;
      if (expiresAt !== undefined && expiresAt <= now / 1000) return;
    }
    if ((plane.type === "channel" || plane.type === "guestbook") && decoded.ms > now + 3_600_000) return;
    const sources = source(decoded);
    if (!sources.length) return;
    if (wire.kind === EPHEMERAL_GIFT_WRAP_KIND) {
      if (plane.type !== "channel") return;
      return { kind: "ephemeral", decoded, plane };
    }
    const seen = [...getSeenRelays(wire) ?? []].map((url): EnvelopeRelay => ({ url, type: "returned" }));
    return {
      kind: "durable",
      decoded,
      envelope: envelopeFromDecoded(partition, wire, decoded, plane, sources, [...seen, ...observations], {
        receivedAt: now,
        expiresAt,
      }),
    };
  }

  /** Stop admitting arrivals, including on a retained handle. */
  dispose(): void {
    this.closed = true;
  }
}
