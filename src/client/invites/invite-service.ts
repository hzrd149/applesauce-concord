import { errorMessage } from "../../logger.ts";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { mergeRelaySets } from "applesauce-core/helpers/relays";
import { finalizeEvent, generateSecretKey, getPublicKey, verifyWrappedEvent } from "../../helpers/crypto-provider.ts";
import type { PublishOptions, RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import {
  BehaviorSubject,
  combineLatest,
  filter,
  firstValueFrom,
  lastValueFrom,
  map,
  merge,
  NEVER,
  Observable,
  reduce,
  takeUntil,
  timer,
} from "rxjs";
import { DirectInviteFactory } from "../../factories/direct-invite.ts";
import { logger } from "../../logger.ts";
import { InviteBundleFactory } from "../../factories/invite-bundle.ts";
import { canonicalJson } from "../../helpers/community-list.ts";
import { inviteRetirementEpoch } from "../../helpers/local-material.ts";
import {
  buildInviteBundle,
  buildInviteLink,
  inviteBundleExpiryFromSeconds,
  newInviteToken,
  STOCK_RELAYS,
} from "../../helpers/invite-bundle.ts";
import { communityChannelPermissions } from "../../helpers/permissions.ts";
import { DM_RELAYS_KIND, inboxRelaysFrom, inviteDeliveryRelays, RELAY_LIST_KIND } from "../../helpers/relays.ts";
import { allowsURL, defaultNetworkPolicy, type NetworkPolicy } from "../../helpers/network-policy.ts";
import { type ChannelKey, type JoinMaterial, PERM } from "../../types.ts";
import { type ActionAuthority, sameActionCoordinate } from "../runtime/community-runtime.ts";
import type { StreamSigners } from "../runtime/auth.ts";
import { asValueStream, type ValueStream } from "../runtime/value-stream.ts";
import type { MaterialLedger } from "../runtime/material-ledger.ts";
import type { Publisher } from "../runtime/publisher.ts";
import type { ConcordInviteLink, CreateInviteOptions } from "./invite-manager.ts";
import { requirePublishAck } from "../runtime/required-publish.ts";
import { inviteAwarePublishError, InviteRevocationPublishError } from "./revocation.ts";
import { newestAtCoordinate } from "./invite-coordinate.ts";
import { type ConcordWriteOptions, WriteOperation } from "../runtime/write-operation.ts";

interface InviteServiceOptions<S> {
  /** Record only explicit, authority-checked legacy key deliveries, never a joiner's attribution claims. */
  legacyRecipients?: import("../storage/key-value/legacy-channel-recipients.ts").LegacyChannelRecipients;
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
    rotateChannel(id: string, options: { keep: string[] }, write?: ConcordWriteOptions): Promise<void>;
    deliverRead(
      id: string,
      key: ChannelKey,
      members: readonly string[],
      check: () => void,
      operation?: WriteOperation,
    ): Promise<void>;
  };
  publisher: Pick<Publisher, "sendUnchanged">;
  relay: Pick<RelayPool, "request">;
  /** Which of a recipient's own inbox relays may be dialed; defaults to `defaultNetworkPolicy`. */
  networkPolicy?: NetworkPolicy;
  transport(): string[];
  protocolRelays(): string[];
  userOnAuthRequired: PublishOptions["onAuthRequired"];
  disposed$?: Observable<unknown>;
  store: { add(event: NostrEvent): unknown };
  onCreated?: (link: ConcordInviteLink) => void | Promise<void>;
  onRevoked?: (link: ConcordInviteLink) => void | Promise<void>;
  /** Account-owned links, including late Invite List unlocks. */
  links$?: Observable<readonly ConcordInviteLink[]>;
  onCleanupError?: (error: unknown) => void;
  /** Creator-key tombstones need lifecycle validity, not community authority hydration. */
  assertLinkActive?: () => void;
  /** Keep accepted background cleanup owned by the community's drain. */
  holdCleanup?: (work: Promise<void>) => void;
}

/** Current failed bundle refreshes, indexed by public link identity rather than private tokens. */
export interface InviteBundleRefreshStatus {
  /** A successful refresh clears only that link's failure. */
  readonly failures: readonly { readonly signerPubkey: string; readonly error: unknown }[];
}

/** Owns member-side link issuance, refresh and revocation, and access delivery. */
export class InviteService<S = never> {
  readonly #refreshStatus = new BehaviorSubject<InviteBundleRefreshStatus>({ failures: [] });
  /** Current background refresh failures for this community's invite links. */
  readonly refreshStatus$: ValueStream<InviteBundleRefreshStatus> = asValueStream(this.#refreshStatus);
  readonly #refreshAttempts = new Map<string, symbol>();
  #disposed = false;
  readonly #o: InviteServiceOptions<S>;
  constructor(options: InviteServiceOptions<S>) {
    this.#o = options;
    options.disposed$?.subscribe(() => {
      this.#disposed = true;
      this.#refreshAttempts.clear();
      this.#refreshStatus.complete();
    });
    if (options.links$) {
      let latest: readonly ConcordInviteLink[] = [];
      let running = false;
      let pending = false;
      let epoch = 0;
      const attempted = new Set<string>();
      const reconcile = async () => {
        pending = true;
        if (running) return;
        running = true;
        try {
          while (pending && !this.#disposed) {
            pending = false;
            const watermark = inviteRetirementEpoch(options.ledger.current.material);
            if (watermark !== epoch) {
              epoch = watermark;
              attempted.clear();
            }
            for (const link of latest) {
              if (this.#disposed) break;
              if (link.revoked || !this.#retired(link) || attempted.has(link.signerPubkey)) continue;
              attempted.add(link.signerPubkey);
              try {
                await this.#revokeInvite(link, undefined, true);
              } catch (error) {
                options.onCleanupError?.(error);
              }
            }
          }
        } finally {
          running = false;
        }
      };
      combineLatest([options.links$, options.ledger.committed$])
        .pipe(takeUntil(options.disposed$ ?? NEVER))
        .subscribe(([links]) => {
          latest = links;
          if (running) {
            pending = true;
          } else {
            const work = reconcile();
            options.holdCleanup?.(work);
          }
        });
    }
  }

  #retired(link: ConcordInviteLink): boolean {
    return link.communityId === this.#o.ledger.current.material.community_id &&
      (link.epoch ?? 0) < inviteRetirementEpoch(this.#o.ledger.current.material);
  }

  #assertRefreshable(link: ConcordInviteLink): void {
    if (this.#retired(link)) throw new Error("invite retired by Severing Refounding");
  }

  #guard(
    initial: JoinMaterial,
    ids: string[],
    permission: bigint,
    reason: string,
    operation?: WriteOperation,
  ): () => void {
    const { actor, authority, channels, ledger, registry } = this.#o;
    const selected = ids.map((id) => canonicalJson(initial.channels.find((channel) => channel.id === id)));
    const check = () => {
      operation?.check();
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
    const operation = WriteOperation.from(options);
    operation.check();
    const { actor, authority, ledger, registry, publisher, signers, store } = this.#o;
    const { base, expiresAt, label, channels } = options;
    const ids = [...new Set(channels)];
    await operation.wait(authority.ready());
    const initial = ledger.current.material;
    const check = this.#guard(initial, ids, PERM.CREATE_INVITE, "need CREATE_INVITE to create an invite", operation);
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
    const wire = finalizeEvent(await operation.wait(InviteBundleFactory.create(bundle, token)), secret);
    const invite: ConcordInviteLink = {
      token: bytesToHex(token),
      signerSk: bytesToHex(secret),
      signerPubkey,
      communityId: initial.community_id,
      url: buildInviteLink(base, signerPubkey, token, this.#o.protocolRelays()),
      label,
      channels: channels === undefined ? undefined : ids,
      createdAt: Math.floor(Date.now() / 1000),
      epoch: initial.root_epoch,
      expiresAt,
      revoked: false,
    };
    check();
    signers.addSecretKey(secret);
    store.add(wire);
    requirePublishAck(
      "invite-bundle-publish",
      await publisher.sendUnchanged(this.#o.transport(), wire, check, undefined, operation),
    );
    check();
    await registry.registerInviteLink(signerPubkey);
    await this.#o.onCreated?.(invite);
    return invite;
  }

  /** CORD-05 §2: refresh viable links independently; reject with an AggregateError after attempting the batch if any fail. */
  async refreshInviteBundles(links: ConcordInviteLink[]): Promise<void> {
    const { actor, authority, ledger, publisher, signers, store } = this.#o;
    const current = () => !this.#disposed && sameActionCoordinate(scope, ledger.current.material);
    if (this.#disposed) return;
    const errors: unknown[] = [];
    // CORD-06 §3: refuse even while successor authority is still hydrating.
    links = links.filter((link) => {
      if (link.revoked || !this.#retired(link)) return true;
      errors.push(new Error("invite retired by Severing Refounding"));
      return false;
    });
    const revoked = new Set(links.filter((link) => link.revoked).map((link) => link.signerPubkey));
    if (revoked.size) {
      for (const key of revoked) this.#refreshAttempts.delete(key);
      this.#refreshStatus.next({
        failures: this.#refreshStatus.value.failures.filter((failure) => !revoked.has(failure.signerPubkey)),
      });
    }
    if (!links.some(({ revoked }) => !revoked)) {
      if (errors.length) throw new AggregateError(errors, "Invite bundle refresh refused: retired links");
      return;
    }
    const scope = ledger.current.material;
    const ready = await firstValueFrom(
      combineLatest([this.#o.refreshReady$, this.#o.refreshView$]).pipe(
        filter(([value]) =>
          value && sameActionCoordinate(scope, ledger.current.material) &&
          sameActionCoordinate(scope, authority.current().material)
        ),
        map(() => true),
        takeUntil(merge(
          ledger.committed$.pipe(
            filter(({ material }) =>
              !sameActionCoordinate(scope, material) || links.every((link) => link.revoked || this.#retired(link))
            ),
          ),
          this.#o.disposed$ ?? NEVER,
        )),
      ),
      { defaultValue: false },
    );
    if (!ready || !current()) {
      for (const link of links) if (!link.revoked) this.#assertRefreshable(link);
      return;
    }
    for (const link of links) {
      if (!current()) break;
      if (link.revoked) {
        this.#refreshStatus.next({
          failures: this.#refreshStatus.value.failures.filter((failure) => failure.signerPubkey !== link.signerPubkey),
        });
        continue;
      }
      const attempt = Symbol();
      this.#refreshAttempts.set(link.signerPubkey, attempt);
      const linkCurrent = () => current() && this.#refreshAttempts.get(link.signerPubkey) === attempt;
      try {
        const initial = ledger.current.material;
        const ids = [...new Set(link.channels)];
        this.#assertRefreshable(link);
        const guard = this.#guard(initial, ids, PERM.CREATE_INVITE, "need CREATE_INVITE to refresh an invite");
        const check = () => {
          this.#assertRefreshable(link);
          guard();
        };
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
        requirePublishAck(
          "invite-bundle-refresh-publish",
          await publisher.sendUnchanged(this.#o.transport(), wire, () => {
            if (!linkCurrent()) throw new Error("invite refresh superseded");
            check();
          }),
        );
        if (linkCurrent()) {
          this.#refreshStatus.next({
            failures: this.#refreshStatus.value.failures.filter((failure) =>
              failure.signerPubkey !== link.signerPubkey
            ),
          });
        }
      } catch (error) {
        errors.push(error);
        if (linkCurrent()) {
          this.#refreshStatus.next({
            failures: [
              ...this.#refreshStatus.value.failures.filter((failure) => failure.signerPubkey !== link.signerPubkey),
              { signerPubkey: link.signerPubkey, error },
            ],
          });
        }
      } finally {
        if (this.#refreshAttempts.get(link.signerPubkey) === attempt) this.#refreshAttempts.delete(link.signerPubkey);
      }
    }
    if (errors.length) throw new AggregateError(errors, "Invite bundle refresh failed");
  }

  /** CORD-05 §§2, 5: tombstone with the link's own key before unregistering its coordinate. */
  async revokeInvite(invite: ConcordInviteLink, options?: ConcordWriteOptions): Promise<ConcordInviteLink> {
    return await this.#revokeInvite(invite, options, false);
  }

  async #revokeInvite(
    invite: ConcordInviteLink,
    options: ConcordWriteOptions | undefined,
    severed: boolean,
  ): Promise<ConcordInviteLink> {
    const operation = WriteOperation.from(options);
    operation.check();
    const { authority, ledger, publisher, registry, signers, store } = this.#o;
    if (!severed) await operation.wait(authority.ready());
    const assertActive = severed
      ? this.#o.assertLinkActive ?? (() => authority.assertActive())
      : () => authority.assertActive();
    assertActive();
    const secret = this.#linkSecret(invite, ledger.current.material);
    const draft = await operation.wait(InviteBundleFactory.revoke());
    // CORD-05 §2: a tombstone must outrank a live bundle minted/refreshed in this second.
    const wire = finalizeEvent({
      ...draft,
      created_at: Math.max(draft.created_at, invite.createdAt) + 1,
    }, secret);
    signers.addSecretKey(secret);
    let responses;
    try {
      responses = await publisher.sendUnchanged(
        this.#o.transport(),
        wire,
        () => {
          operation.check();
          assertActive();
        },
        undefined,
        operation,
      );
    } catch (cause) {
      operation.check();
      throw inviteAwarePublishError("member bundle publication", [], { cause });
    }
    requirePublishAck("member bundle publication", responses, inviteAwarePublishError);
    assertActive();
    store.add(wire);
    const revoked = { ...invite, revoked: true };
    // A private tombstone succeeds independently of current registry authority.
    if (severed) {
      await this.#o.onRevoked?.(revoked);
      if (registry.canDo(PERM.CREATE_INVITE)) {
        // Registry hydration must not hold up tombstones for other creator links.
        const cleanup = registry.unregisterInviteLink(wire.pubkey).catch((error) => this.#o.onCleanupError?.(error));
        this.#o.holdCleanup?.(cleanup);
      }
      return revoked;
    }
    try {
      await registry.unregisterInviteLink(wire.pubkey);
    } catch (cause) {
      if (cause instanceof InviteRevocationPublishError) throw cause;
      throw new Error("invite registry unregister failed after bundle publication", { cause });
    }
    await this.#o.onRevoked?.(revoked);
    return revoked;
  }

  /** CORD-05 §6 / CORD-03 §5: deliver a selected channel capability, not unrelated history. */
  async grantChannelAccess(channels: string | string[], member: string, options?: ConcordWriteOptions): Promise<void> {
    const operation = WriteOperation.from(options);
    operation.check();
    const { actor, authority, ledger, publisher, signer, store } = this.#o;
    const ids = [...new Set(Array.isArray(channels) ? channels : [channels])];
    await operation.wait(authority.ready());
    if (!ids.length) throw new Error("no channels to grant");
    const initial = ledger.current.material;
    const check = this.#guard(
      initial,
      ids,
      PERM.MANAGE_CHANNELS,
      "need MANAGE_CHANNELS to grant channel access",
      operation,
    );
    const state = authority.current();
    if (state.everyone) {
      for (const id of ids) {
        // The preceding grant can legitimately rotate a different channel.
        const current = ledger.current.material;
        if (!sameActionCoordinate(initial, current)) throw new Error("invite material changed");
        const guard = this.#guard(
          current,
          [id],
          PERM.MANAGE_CHANNELS,
          "need MANAGE_CHANNELS to grant channel access",
          operation,
        );
        const latest = authority.current();
        const key = current.channels.find((channel) => channel.id === id);
        const rights = communityChannelPermissions(latest, id, member) ?? 0n;
        if (!key || (rights & PERM.VIEW_CHANNEL) === 0n) throw new Error("member is not entitled to this channel");
        if ((rights & PERM.READ_MESSAGE_HISTORY) === 0n) {
          const keep = [...new Set([current.owner, actor, ...latest.members, member])].filter((pubkey) =>
            ((communityChannelPermissions(latest, id, pubkey) ?? 0n) & PERM.VIEW_CHANNEL) !== 0n
          );
          await this.#o.channels.rotateChannel(id, { keep }, operation);
        } else {
          await this.#o.channels.deliverRead(id, key, [member], () => {
            guard();
            const required = PERM.VIEW_CHANNEL | PERM.READ_MESSAGE_HISTORY;
            if (((communityChannelPermissions(authority.current(), id, member) ?? 0n) & required) !== required) {
              throw new Error("channel delivery entitlement changed");
            }
          }, operation);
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
    const wire = await operation.wait(DirectInviteFactory.create(bundle, member, signer));
    checkLegacy();
    const inbox = await operation.wait(this.#recipientInboxRelays(member, operation));
    checkLegacy();
    store.add(wire);
    const targets = [...new Set([...inviteDeliveryRelays(inbox), ...this.#o.transport()])];
    // The ephemeral NIP-59 wrap has no retained author key for NIP-42.
    requirePublishAck(
      "channel-grant-publish",
      await publisher.sendUnchanged(targets, wire, checkLegacy, {
        waitForAuth: true,
        onAuthRequired: this.#o.userOnAuthRequired,
      }, operation),
    );
    checkLegacy();
    await this.#o.legacyRecipients?.record(
      initial.channels.filter(({ id }) => ids.includes(id)),
      [member],
      checkLegacy,
    );
  }

  #linkSecret(link: ConcordInviteLink, material: JoinMaterial): Uint8Array {
    if (link.communityId !== material.community_id) throw new Error("invite belongs to another community");
    try {
      const secret = hexToBytes(link.signerSk);
      if (getPublicKey(secret) === link.signerPubkey) return secret;
    } catch {
      // Parsing errors may contain secret input; expose only the sanitized failure below.
    }
    throw new Error("invalid invite signer");
  }

  async #recipientInboxRelays(member: string, operation?: WriteOperation): Promise<string[]> {
    const received = await lastValueFrom(
      this.#o.relay.request(mergeRelaySets(this.#o.transport(), STOCK_RELAYS), [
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
        takeUntil(new Observable<never>((subscriber) => operation?.onAbort((reason) => subscriber.error(reason)))),
        reduce((winners: NostrEvent[], event: NostrEvent) => {
          const current = winners.find((winner) => winner.kind === event.kind);
          const winner = newestAtCoordinate(current ? [current, event] : [event])!;
          return [...winners.filter((candidate) => candidate.kind !== event.kind), winner];
        }, []),
      ),
    ).catch((error) => {
      logger("invite inbox relay discovery failed; using delivery fallbacks: %s", errorMessage(error));
      return [] as NostrEvent[];
    });
    // Another person's relay list: refused hosts are dropped, and nothing left falls back like no list.
    const policy = this.#o.networkPolicy ?? defaultNetworkPolicy;
    return inboxRelaysFrom(received).filter((relay) => allowsURL(policy, relay, "relay"));
  }
}
