import {
  activeMemberTimeout,
  MAX_TIMEOUT_SECONDS,
  NICKNAME_KIND,
  timedGuestbookDraft,
  TIMEOUT_KIND,
} from "../../helpers/guestbook-policy.ts";
import { refoundAuthority, vacVerifier } from "../../helpers/permissions.ts";
import { PERM } from "../../types.ts";
import { sameActionCoordinate } from "../runtime/community-runtime.ts";
import type { Publisher } from "../runtime/publisher.ts";
import type { Authority, ConcordCommunityView } from "../state/authority.ts";
import type { ControlEditionWriter } from "./edition-writer.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";

/** Guestbook mutations use one authority coordinate; rank and standing are rechecked at publication. */
export class GuestbookActions {
  constructor(
    private readonly authority: Pick<Authority, "current">,
    private readonly control: Pick<ControlEditionWriter, "pubkey" | "vacFor">,
    private readonly publisher: Pick<Publisher, "publish">,
    private readonly clock: { now(): number } = Date,
  ) {}

  private stateAt(initial: ConcordCommunityView) {
    const current = this.authority.current;
    if (!sameActionCoordinate(initial.material, current.material)) {
      throw new Error("Guestbook scope changed during publication");
    }
    return current.state;
  }

  /** CORD-04 §8: timeout or lift a timeout only for a strictly lower-ranked member. */
  async timeoutMember(member: string, until: number, options?: ConcordWriteOptions): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    const initial = this.authority.current;
    const actor = this.control.pubkey;
    const now = this.clock.now();
    if (
      !initial.state.everyone || member === actor || !/^[0-9a-f]{64}$/.test(member) ||
      !Number.isSafeInteger(until) || until < 0 || until > Math.floor(now / 1000) + MAX_TIMEOUT_SECONDS
    ) throw new Error("invalid member timeout");
    const vac = await operation.wait(this.control.vacFor(actor));
    const assertCurrent = () => {
      if (!vacVerifier(this.stateAt(initial), PERM.MODERATE_MEMBERS)(actor, vac, member)) {
        throw new Error("cannot time out this member");
      }
    };
    assertCurrent();
    await this.publisher.publish(
      { plane: "guestbook" },
      timedGuestbookDraft(TIMEOUT_KIND, member, "", vac, now, until),
      {
        assertCurrent,
        operation,
      },
    );
  }

  /** CORD-04 §10: set a nickname or clear it with an empty name. */
  async setNickname(name: string, member: string = this.control.pubkey, options?: ConcordWriteOptions): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    const actor = this.control.pubkey;
    const initial = this.authority.current;
    const trimmed = name.trim();
    if (!/^[0-9a-f]{64}$/.test(member) || [...trimmed].length > 32 || /\p{Cc}/u.test(name)) {
      throw new Error("invalid nickname");
    }
    const vac = member === actor ? undefined : await operation.wait(this.control.vacFor(actor));
    const assertCurrent = () => {
      const state = this.stateAt(initial);
      if (member === actor) {
        if (
          activeMemberTimeout(state, member, Math.floor(this.clock.now() / 1000)) || state.banlist.has(member) ||
          (state.everyone && !refoundAuthority(state, PERM.CHANGE_NICKNAME)(member))
        ) throw new Error("cannot set a nickname while timed out or without permission");
      } else if (!state.everyone || !vacVerifier(state, PERM.MANAGE_NICKNAMES)(actor, vac, member)) {
        throw new Error("cannot rename this member");
      }
    };
    assertCurrent();
    await this.publisher.publish(
      { plane: "guestbook" },
      timedGuestbookDraft(NICKNAME_KIND, member, trimmed, vac, this.clock.now()),
      { assertCurrent, operation },
    );
  }
}
