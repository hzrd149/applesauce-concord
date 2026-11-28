import { finalizeEvent, type NostrEvent, verifyWrappedEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import type { PublishOptions, RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import {
  combineLatest,
  filter,
  firstValueFrom,
  lastValueFrom,
  map,
  merge,
  NEVER,
  type Observable,
  reduce,
  takeUntil,
  timer,
} from "rxjs";
import { DirectInviteFactory } from "../../factories/direct-invite.ts";
import { InviteBundleFactory } from "../../factories/invite-bundle.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import {
  buildInviteBundle,
  buildInviteLink,
  inviteBundleExpiryFromSeconds,
  newInviteToken,
  STOCK_RELAYS,
} from "../../helpers/invite-bundle.ts";
import { communityChannelPermissions } from "../../helpers/permissions.ts";
import { DM_RELAYS_KIND, inboxRelaysFrom, inviteDeliveryRelays, RELAY_LIST_KIND } from "../../helpers/relays.ts";
import { type ChannelKey, type JoinMaterial, PERM } from "../../types.ts";
import { type ActionAuthority, sameActionCoordinate } from "../runtime/community-runtime.ts";
import type { StreamSigners } from "../runtime/auth.ts";
import type { DiagnosticsSink } from "../runtime/diagnostics.ts";
import type { MaterialLedger } from "../runtime/material-ledger.ts";
import type { Publisher } from "../runtime/publisher.ts";
import type { ConcordInviteLink, CreateInviteOptions } from "./invite-manager.ts";
import { reportUnacknowledgedPublish, requirePublishAck } from "../runtime/required-publish.ts";
import { inviteAwarePublishError, InviteRevocationPublishError } from "./revocation.ts";
import { newestAtCoordinate } from "./invite-coordinate.ts";

interface InviteServiceOptions<S> {
  actor: string;
  signer: ISigner;
  signers: Pick<StreamSigners, "addSecretKey">;
  ledger: Pick<MaterialLedger<S>, "current" | "committed$">;
  authority: ActionAuthority;
  /** Successor authority may be temporarily unhydrated after the material commit requests a refresh. */
  refreshReady$: Observable<boolean>;
  /** Emits after the coherent authority view has been installed, including on a scope change. */
  refreshView$: Observable<unknown>;
  registry: {
    canDo(permission: bigint): boolean;
    registerInviteLink(linkPubkey: string): Promise<void>;
    unregisterInviteLink(linkPubkey: string): Promise<void>;
  };
  channels: {
    assertPrivateWrite(id: string): void;
    rotateChannel(id: string, options: { keep: string[] }): Promise<void>;
    deliverRead(id: string, key: ChannelKey, members: readonly string[], check: () => void): Promise<void>;
  };
  publisher: Pick<Publisher, "sendUnchanged">;
  relay: Pick<RelayPool, "request">;
  transport(): string[];
  protocolRelays(): string[];
  userOnAuthRequired: PublishOptions["onAuthRequired"];
  disposed$?: Observable<unknown>;
  store: { add(event: NostrEvent): unknown };
  diagnostics: Pick<DiagnosticsSink, "report">;
  onCreated?: (link: ConcordInviteLink) => void | Promise<void>;
  onRevoked?: (link: ConcordInviteLink) => void | Promise<void>;
}

/** Owns member-side link issuance, refresh and revocation, and access delivery. */
export class InviteService<S = never> {
  readonly #o: InviteServiceOptions<S>;
  constructor(options: InviteServiceOptions<S>) {
    this.#o = options;
  }

  #guard(initial: JoinMaterial, ids: string[], permission: bigint, reason: string): () => void {
    const { actor, authority, channels, ledger, registry } = this.#o;
    const selected = ids.map((id) => canonicalJson(initial.channels.find((channel) => channel.id === id)));
    const check = () => {
      authority.assertEffect();
      if (!registry.canDo(permission)) throw new Error(reason);
      const held = ledger.current.material;
      if (!sameActionCoordinate(initial, held)) throw new Error("invite material changed");
      const state = authority.current();
      for (const [index, id] of ids.entries()) {
        channels.assertPrivateWrite(id);
        if (
          canonicalJson(held.channels.find((channel) => channel.id === id)) !== selected[index] ||
          state.everyone && (!state.channels.some((channel) => channel.channel_id === id && channel.private) ||
              ((communityChannelPermissions(state, id, actor) ?? 0n) & PERM.VIEW_CHANNEL) === 0n)
        ) throw new Error("private channel capability changed");
      }
    };
    check();
    return check;
  }

  /** CORD-05 §§1–2, 5: publish a new bundle and register its public coordinate. */
  async createInvite(options: CreateInviteOptions): Promise<ConcordInviteLink> {
    const { actor, authority, ledger, registry, publisher, signers, diagnostics, store } = this.#o;
    const { base, expiresAt, label, channels } = options;
    const ids = [...new Set(channels)];
    await authority.ready();
    const initial = ledger.current.material;
    const check = this.#guard(initial, ids, PERM.CREATE_INVITE, "need CREATE_INVITE to create an invite");
    const token = newInviteToken();
    const secret = generateSecretKey();
    const signerPubkey = getPublicKey(secret);
    const metadata = authority.current().metadata;
    // The allowlisted bundle builder never serializes the ledger's local private_history inventory.
    const bundle = buildInviteBundle(initial, {
      name: metadata?.name,
      icon: metadata?.icon,
      banner: metadata?.banner,
      description: metadata?.description,
      creator_npub: actor,
      expires_at: inviteBundleExpiryFromSeconds(expiresAt),
      label,
      channels: ids,
    });
    const wire = finalizeEvent(await InviteBundleFactory.create(bundle, token), secret);
    const invite: ConcordInviteLink = {
      token: bytesToHex(token),
      signerSk: bytesToHex(secret),
      signerPubkey,
      communityId: initial.community_id,
      url: buildInviteLink(base, signerPubkey, token, this.#o.protocolRelays()),
      label,
      channels: channels === undefined ? undefined : ids,
      createdAt: Math.floor(Date.now() / 1000),
      expiresAt,
      revoked: false,
    };
    check();
    signers.addSecretKey(secret);
    store.add(wire);
    void reportUnacknowledgedPublish(
      "invite-bundle-publish",
      publisher.sendUnchanged(this.#o.transport(), wire, check),
      (error) => diagnostics.report({ stage: "invite-bundle-publish", key: signerPubkey, error }),
    );
    check();
    await registry.registerInviteLink(signerPubkey);
    await this.#o.onCreated?.(invite);
    return invite;
  }

  /** CORD-05 §2: refresh viable links independently, using only current shareable capabilities. */
  async refreshInviteBundles(links: ConcordInviteLink[]): Promise<void> {
    const { actor, authority, ledger, publisher, signers, diagnostics, store } = this.#o;
    if (!links.some(({ revoked }) => !revoked)) return;
    const scope = ledger.current.material;
    const ready = await firstValueFrom(
      combineLatest([this.#o.refreshReady$, this.#o.refreshView$]).pipe(
        filter(([value]) =>
          value && sameActionCoordinate(scope, ledger.current.material) &&
          sameActionCoordinate(scope, authority.current().material)
        ),
        map(() => true),
        takeUntil(merge(
          ledger.committed$.pipe(filter(({ material }) => !sameActionCoordinate(scope, material))),
          this.#o.disposed$ ?? NEVER,
        )),
      ),
      { defaultValue: false },
    );
    if (!ready) return;
    for (const link of links) {
      if (!sameActionCoordinate(scope, ledger.current.material)) return;
      if (link.revoked) continue;
      try {
        const initial = ledger.current.material;
        const ids = [...new Set(link.channels)];
        const check = this.#guard(initial, ids, PERM.CREATE_INVITE, "need CREATE_INVITE to refresh an invite");
        const secret = this.#linkSecret(link, initial);
        const metadata = authority.current().metadata;
        const bundle = buildInviteBundle(initial, {
          name: metadata?.name,
          icon: metadata?.icon,
          creator_npub: actor,
          label: link.label,
          expires_at: inviteBundleExpiryFromSeconds(link.expiresAt),
          channels: ids,
        });
        if (typeof link.token !== "string" || !/^[0-9a-f]{32}$/i.test(link.token)) {
          throw new Error("invalid invite token");
        }
        const wire = finalizeEvent(await InviteBundleFactory.create(bundle, hexToBytes(link.token)), secret);
        check();
        signers.addSecretKey(secret);
        store.add(wire);
        void reportUnacknowledgedPublish(
          "invite-bundle-refresh-publish",
          publisher.sendUnchanged(this.#o.transport(), wire, check),
          (error) => diagnostics.report({ stage: "invite-bundle-refresh-publish", key: wire.pubkey, error }),
        );
      } catch (error) {
        diagnostics.report({ stage: "invite-bundle-refresh-skipped", key: link.signerPubkey, error });
      }
    }
  }

  /** CORD-05 §§2, 5: tombstone with the link's own key before unregistering its coordinate. */
  async revokeInvite(invite: ConcordInviteLink): Promise<ConcordInviteLink> {
    const { authority, ledger, publisher, registry, signers, store } = this.#o;
    await authority.ready();
    authority.assertActive();
    const secret = this.#linkSecret(invite, ledger.current.material);
    const wire = finalizeEvent(await InviteBundleFactory.revoke(), secret);
    signers.addSecretKey(secret);
    let responses;
    try {
      responses = await publisher.sendUnchanged(this.#o.transport(), wire, () => authority.assertActive());
    } catch (cause) {
      throw inviteAwarePublishError("member bundle publication", [], { cause });
    }
    requirePublishAck("member bundle publication", responses, inviteAwarePublishError);
    authority.assertActive();
    store.add(wire);
    try {
      await registry.unregisterInviteLink(wire.pubkey);
    } catch (cause) {
      if (cause instanceof InviteRevocationPublishError) throw cause;
      throw new Error("invite registry unregister failed after bundle publication", { cause });
    }
    const revoked = { ...invite, revoked: true };
    await this.#o.onRevoked?.(revoked);
    return revoked;
  }

  /** CORD-05 §6 / CORD-03 §5: deliver a selected channel capability, not unrelated history. */
  async grantChannelAccess(channels: string | string[], member: string): Promise<void> {
    const { actor, authority, ledger, publisher, signer, store, diagnostics } = this.#o;
    const ids = [...new Set(Array.isArray(channels) ? channels : [channels])];
    await authority.ready();
    if (!ids.length) throw new Error("no channels to grant");
    const initial = ledger.current.material;
    const check = this.#guard(initial, ids, PERM.MANAGE_CHANNELS, "need MANAGE_CHANNELS to grant channel access");
    const state = authority.current();
    if (state.everyone) {
      for (const id of ids) {
        // The preceding grant can legitimately rotate a different channel.
        const current = ledger.current.material;
        if (!sameActionCoordinate(initial, current)) throw new Error("invite material changed");
        const guard = this.#guard(current, [id], PERM.MANAGE_CHANNELS, "need MANAGE_CHANNELS to grant channel access");
        const latest = authority.current();
        const key = current.channels.find((channel) => channel.id === id);
        const rights = communityChannelPermissions(latest, id, member) ?? 0n;
        if (!key || (rights & PERM.VIEW_CHANNEL) === 0n) throw new Error("member is not entitled to this channel");
        if ((rights & PERM.READ_MESSAGE_HISTORY) === 0n) {
          const keep = [...new Set([current.owner, actor, ...latest.members, member])].filter((pubkey) =>
            ((communityChannelPermissions(latest, id, pubkey) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n
          );
          await this.#o.channels.rotateChannel(id, { keep });
        } else {
          await this.#o.channels.deliverRead(id, key, [member], () => {
            guard();
            const required = PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY;
            if (((communityChannelPermissions(authority.current(), id, member) ?? 0n) & required) !== required) {
              throw new Error("channel delivery entitlement changed");
            }
          });
        }
      }
      return;
    }
    const bundle = buildInviteBundle(initial, {
      name: state.metadata?.name,
      icon: state.metadata?.icon,
      creator_npub: actor,
      channels: ids,
    });
    const checkLegacy = () => {
      check();
      if (authority.current().everyone) throw new Error("channel access policy changed");
    };
    const wire = await DirectInviteFactory.create(bundle, member, signer);
    checkLegacy();
    const inbox = await this.#recipientInboxRelays(member);
    checkLegacy();
    store.add(wire);
    const targets = [...new Set([...inviteDeliveryRelays(inbox), ...this.#o.transport()])];
    // The ephemeral NIP-59 wrap has no retained author key for NIP-42.
    await reportUnacknowledgedPublish(
      "channel-grant-publish",
      publisher.sendUnchanged(targets, wire, checkLegacy, {
        waitForAuth: true,
        onAuthRequired: this.#o.userOnAuthRequired,
      }),
      (error) => diagnostics.report({ stage: "channel-grant-publish", error }),
    );
  }

  #linkSecret(link: ConcordInviteLink, material: JoinMaterial): Uint8Array {
    if (link.communityId !== material.community_id) throw new Error("invite belongs to another community");
    try {
      const secret = hexToBytes(link.signerSk);
      if (getPublicKey(secret) === link.signerPubkey) return secret;
    } catch {
      // Never forward parsing errors for link secrets to diagnostics.
    }
    throw new Error("invalid invite signer");
  }

  async #recipientInboxRelays(member: string): Promise<string[]> {
    const received = await lastValueFrom(
      this.#o.relay.request([...new Set([...this.#o.transport(), ...STOCK_RELAYS])], [
        { kinds: [DM_RELAYS_KIND], authors: [member], limit: 1 },
        { kinds: [RELAY_LIST_KIND], authors: [member], limit: 1 },
      ]).pipe(
        filter((event) => {
          try {
            return event.pubkey === member && (event.kind === DM_RELAYS_KIND || event.kind === RELAY_LIST_KIND) &&
              verifyWrappedEvent(structuredClone(event));
          } catch {
            return false;
          }
        }),
        // Keep valid arrivals even if a discovery relay stays silent.
        takeUntil(merge(timer(6_000), this.#o.disposed$ ?? NEVER)),
        reduce((winners: NostrEvent[], event: NostrEvent) => {
          const current = winners.find((winner) => winner.kind === event.kind);
          const winner = newestAtCoordinate(current ? [current, event] : [event])!;
          return [...winners.filter((candidate) => candidate.kind !== event.kind), winner];
        }, []),
      ),
    ).catch(() => [] as NostrEvent[]);
    return inboxRelaysFrom(received);
  }
}
