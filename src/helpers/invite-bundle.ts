// CORD-05 link codec and bundle validation, shared with Direct Invites.
// `$BASE/invite/<naddr>#<fragment>` locates a kind-33301 bundle; the fragment
// carries bootstrap relays and a 16-byte token deriving its decrypt key.

import { assertEnvelopeCap, DESCRIPTION_MAX_BYTES } from "./caps.ts";
import { bytesToHex, hexToBytes } from "@noble/hashes/utils.js";
import { nip44, randomBytes } from "./crypto-provider.ts";
import { base64urlnopad } from "@scure/base";
import { getCachedValue, getOrComputeCachedValue } from "applesauce-core/helpers/cache";
import { decodePointer, getAddressPointerForEvent, naddrEncode } from "applesauce-core/helpers/pointers";
import { type AddressPointer, type KnownEvent, type NostrEvent, notifyEventUpdate } from "applesauce-core/helpers";
import { isSafeRelayURL } from "applesauce-core/helpers/relays";
import { defaultNetworkPolicy, type NetworkPolicy } from "./network-policy.ts";
import { isHexKey } from "applesauce-core/helpers/string";
import { communityId, inviteBundleKey } from "./crypto.ts";
import type { BlobPointer, HeldKeyEntry, InviteBundle, JoinMaterial } from "../types.ts";

/** Concord invite bundle kind (CORD-05 §1). */
export const INVITE_BUNDLE_KIND = 33301;

/** The `vsk` tag value of a live invite bundle (CORD-05 §1). */
export const INVITE_BUNDLE_VSK_LIVE = 6;
/** The `vsk` tag value of a revoked invite bundle tombstone (CORD-05 §2). */
export const INVITE_BUNDLE_VSK_REVOKED = 9;

const FRAGMENT_VERSION = 4;
const FLAG_STOCK_SET = 0x01;

/** The CORD-05 §3 relay dictionary: single-byte ids for well-known relays, so a
 *  fragment can name bootstrap relays without spending their full URLs. */
export const RELAY_DICTIONARY: Record<number, string> = {
  1: "wss://jskitty.com/nostr",
  2: "wss://asia.vectorapp.io/nostr",
  3: "wss://relay.ditto.pub",
  4: "wss://relay.dreamith.to",
};
/** The whole {@link RELAY_DICTIONARY} in id order. A fragment carrying exactly
 *  this list is encoded as a single stock-set flag rather than four entries,
 *  which is the common case and keeps the link short (CORD-05 §3). */
export const STOCK_RELAYS: string[] = [1, 2, 3, 4].map((i) => RELAY_DICTIONARY[i]);

function relaysAreStock(relays: string[]): boolean {
  return relays.length === STOCK_RELAYS.length && relays.every((r, i) => r === STOCK_RELAYS[i]);
}

/** Encode the fragment: [version][flags][relays?][token:16], base64url no pad. */
export function encodeFragment(token: Uint8Array, relays: string[]): string {
  const bytes: number[] = [FRAGMENT_VERSION];
  if (relaysAreStock(relays)) {
    bytes.push(FLAG_STOCK_SET);
  } else {
    bytes.push(0x00);
    const boot = relays.slice(0, 3); // at most 3 bootstrap relays
    bytes.push(boot.length);
    for (const url of boot) {
      const dictId = Number(Object.keys(RELAY_DICTIONARY).find((k) => RELAY_DICTIONARY[Number(k)] === url));
      if (dictId) {
        bytes.push(dictId);
      } else if (url.startsWith("wss://")) {
        const host = url.slice("wss://".length);
        const enc = new TextEncoder().encode(host);
        bytes.push(0x00, enc.length, ...enc);
      } else {
        const enc = new TextEncoder().encode(url);
        bytes.push(0xff, enc.length, ...enc);
      }
    }
  }
  bytes.push(...token);
  return base64urlnopad.encode(new Uint8Array(bytes));
}

/** A well-formed `ws://` or `wss://` relay URL, regardless of host. */
function isRelayURLShape(entry: unknown): entry is string {
  return typeof entry === "string" && isSafeRelayURL(entry) &&
    (entry.startsWith("wss://") || entry.startsWith("ws://"));
}

/**
 * Whether a relay URL from untrusted input (an invite link or bundle, community metadata) may be dialed: a well-formed
 * `ws://` or `wss://` URL whose host `policy` allows. The scheme is the community's choice; the default policy refuses
 * loopback, `.local` and private or reserved addresses so a link cannot point this client at the user's own machine
 * or network. Trusted app configuration and `extraRelays` bypass this gate.
 *
 * @param entry The candidate relay URL.
 * @param policy The host policy; defaults to {@link defaultNetworkPolicy}.
 */
export function isSafeInviteRelayURL(entry: unknown, policy: NetworkPolicy = defaultNetworkPolicy): entry is string {
  if (!isRelayURLShape(entry)) return false;
  try {
    return policy(new URL(entry), "relay");
  } catch {
    return false;
  }
}

/**
 * Decode a link fragment back into its unlock token and bootstrap relays — the
 * inverse of {@link encodeFragment}. This is attacker-supplied input: the
 * version must match exactly (INVITE-05/D-12), the token must be exactly 16
 * bytes (IN-02), and every decoded relay is filtered through
 * {@link isSafeInviteRelayURL} with `policy` (CR-01). Throws on a fragment
 * that cannot be decoded at all.
 *
 * @param fragment The link fragment.
 * @param policy The host policy for bootstrap relays; defaults to {@link defaultNetworkPolicy}.
 */
export function decodeFragment(
  fragment: string,
  policy: NetworkPolicy = defaultNetworkPolicy,
): { token: Uint8Array; relays: string[] } {
  const bytes = base64urlnopad.decode(fragment);
  let i = 0;
  const version = bytes[i++];
  // INVITE-05/D-12: reject ANY version not exactly FRAGMENT_VERSION, not just a
  // lower one — the relay dictionary is designed to grow, so a future higher
  // version must never be decoded against today's (lower) dictionary table.
  if (version !== FRAGMENT_VERSION) throw new Error("unsupported invite fragment version");
  const flags = bytes[i++];
  const relays: string[] = [];
  if (flags & FLAG_STOCK_SET) {
    relays.push(...STOCK_RELAYS);
  } else {
    const count = bytes[i++];
    // CORD-05 §3: a fragment names at most 3 bootstrap relays.
    if (count === undefined || count > 3) throw new Error("invite fragment names more than 3 relays");
    for (let n = 0; n < count; n++) {
      const lead = bytes[i++];
      if (lead >= 1 && lead <= 254) {
        relays.push(RELAY_DICTIONARY[lead] ?? "");
      } else if (lead === 0x00) {
        const len = bytes[i++];
        const host = new TextDecoder().decode(bytes.slice(i, i + len));
        i += len;
        relays.push("wss://" + host);
      } else {
        const len = bytes[i++];
        relays.push(new TextDecoder().decode(bytes.slice(i, i + len)));
        i += len;
      }
    }
  }
  const token = bytes.slice(i, i + 16);
  // IN-02: once the byte cursor `i` runs past the buffer, an indexed read
  // (`bytes[i++]`) yields `undefined`, `i` becomes `NaN`, and `bytes.slice(NaN,
  // NaN + 16)` silently returns an empty array — a truncated fragment would
  // otherwise only fail much later, deep inside `nip44.decrypt`, with an
  // unrelated message. Assert the token is exactly 16 bytes here, at the
  // boundary that actually produced the short slice.
  if (token.length !== 16) throw new Error("invite fragment truncated: expected a 16-byte unlock token");
  // CORD-05 §3: the token ends the fragment; refuse bytes left after it.
  if (i + 16 !== bytes.length) throw new Error("invite fragment carries bytes after its unlock token");
  // CR-01: filter through the single isSafeInviteRelayURL predicate — not just
  // truthiness — so the lead === 0xff branch (arbitrary decoded string), the
  // lead === 0x00 host-reassembly branch, and the dictionary branch's miss-
  // yields-empty-string case are all covered by one gate before this array
  // reaches ParsedInvite.bootstrapRelays. Filtering AFTER accumulation (rather
  // than skipping entries during the decode loop above) is deliberate: the byte
  // cursor `i` must keep advancing exactly as it does today for every branch,
  // which is what keeps the trailing 16-byte token slice correctly positioned.
  return { token, relays: relays.filter((relay) => isSafeInviteRelayURL(relay, policy)) };
}

/** An invite link taken apart: the public naddr half, plus the fragment half
 *  that never reaches a server (CORD-05 §1). */
export interface ParsedInvite {
  /** The `link_signer` pubkey from the naddr — the bundle event's author. */
  linkSigner: string;
  /** The 16-byte unlock token the bundle decrypt key derives from. */
  token: Uint8Array;
  /** Relays to reach for the bundle event, already filtered to safe `ws://` or
   *  `wss://` URLs by {@link decodeFragment}. */
  bootstrapRelays: string[];
}

/** Split a `$BASE/invite/<naddr>#<fragment>` link into its {@link ParsedInvite}
 *  halves. Throws when the fragment or the naddr is absent or unreadable.
 *
 *  @param url The invite link.
 *  @param policy The host policy for bootstrap relays; defaults to {@link defaultNetworkPolicy}. */
export function parseInviteLink(url: string, policy: NetworkPolicy = defaultNetworkPolicy): ParsedInvite {
  const trimmed = url.trim();
  const hashIndex = trimmed.indexOf("#");
  if (hashIndex < 0) throw new Error("invite link missing fragment");
  const fragment = trimmed.slice(hashIndex + 1);
  // Drop any query string, then take the last path segment (a bare `naddr#fragment` is its own segment).
  const path = trimmed.slice(0, hashIndex).split("?")[0];
  let naddr = path.slice(path.lastIndexOf("/") + 1);
  try {
    naddr = decodeURIComponent(naddr);
  } catch {
    throw new Error("invalid invite naddr");
  }
  const decoded = decodePointer(naddr);
  // CORD-05 §2: the link names the bundle's addressable coordinate, kind 33301 with an empty `d`.
  if (decoded.type !== "naddr" || decoded.data.kind !== INVITE_BUNDLE_KIND || decoded.data.identifier !== "") {
    throw new Error("invalid invite naddr");
  }
  const { token, relays } = decodeFragment(fragment, policy);
  return { linkSigner: decoded.data.pubkey, token, bootstrapRelays: relays };
}

/** Build the shareable `$BASE/invite/<naddr>#<fragment>` link for a minted
 *  bundle. The naddr deliberately carries no relay hints — those ride the
 *  fragment, which a browser never sends to the server (CORD-05 §1). */
export function buildInviteLink(base: string, linkSignerPubkey: string, token: Uint8Array, relays: string[]): string {
  const naddr = naddrEncode({ identifier: "", pubkey: linkSignerPubkey, kind: INVITE_BUNDLE_KIND, relays: [] });
  return `${base.replace(/\/$/, "")}/invite/${naddr}#${encodeFragment(token, relays)}`;
}

/** Mint a fresh 16-byte unlock token — the secret half of a new invite link. */
export function newInviteToken(): Uint8Array {
  return randomBytes(16);
}

//
// A bundle is the same document whether it rides a link (§1) or a Direct Invite
// (§6), so both build it the same way and validate it the same way. The bundle
// is attacker-crafted input reached by following a link or unwrapping a giftwrap,
// so a client MUST bound it before use (CORD-05 §1).

/** The byte cap on a bundle's `label`, like every name (CORD-05 §1). */
export const INVITE_BUNDLE_MAX_LABEL_BYTES = 64;

function utf8Length(text: string): number {
  return new TextEncoder().encode(text).length;
}

/** A sane channel ceiling — a bundle carrying more is refused (CORD-05 §1). */
export const INVITE_BUNDLE_MAX_CHANNELS = 256;
/** Relay-set cap: a bundle's join-time relay snapshot is truncated (CORD-02 §6). */
export const INVITE_BUNDLE_RELAY_CAP = 5;
/**
 * Held-roots count ceiling (CR-01). `held_roots` flows unfiltered into
 * `JoinMaterial.held_roots` (`client.ts`'s `joinFromBundle`), which
 * `buildChain` (keys.ts) rebuilds into one chain element per entry (an O(N)
 * filter per element — O(N^2) total) and `syncEpochs` (sync.ts) then walks
 * with one full sequential, networked, NIP-42-authenticated epoch sync PER
 * chain element. Left uncapped, a ~40KB NIP-44-capped bundle fits roughly 800
 * entries — 800 sequential networked epoch syncs before the joining engine
 * can ever reach `phase: "live"`, across restarts.
 */
export const INVITE_BUNDLE_MAX_HELD_ROOTS = 64;
/**
 * Per-channel held-keys count ceiling (CR-01). Each `channels[].held` entry
 * costs one `channelGroupKey` X25519/ECDH derivation inside
 * `deriveChannelKeys` (keys.ts). Left uncapped, up to `INVITE_BUNDLE_MAX_CHANNELS`
 * channels each carrying an unbounded `held` array is a CPU storm on the
 * private-channel spawn path.
 */
export const INVITE_BUNDLE_MAX_HELD_CHANNEL_KEYS = 64;
/**
 * Text-length ceiling for attacker-controlled display/attribution strings
 * (CR-02): `name` (bundle-level and per-channel) and `label`/`creator_npub`
 * bound strings a joiner renders. The bundle-level `name` reaches
 * `JoinMaterial.name`, which a Community List entry serializes TWICE (`seed`
 * and `current`, via `MembershipTransactions.recordJoin`). The unit is UTF-16 code
 * units (JavaScript string `.length`); the worst-case UTF-8 expansion is 4
 * bytes per 2 code units.
 */
export const INVITE_BUNDLE_MAX_TEXT_LENGTH = 256;
/**
 * Per-relay-entry length ceiling (D-17/CR-01). `isSafeRelayURL`'s general
 * websocket-URL shape gate (`packages/core/src/helpers/relays.ts`) delegates to
 * a regex whose path group (`[-a-zA-Z0-9()@:%_+.~#?&/=]*`) is UNBOUNDED, so a
 * multi-kilobyte `wss://a.example.com/aaaa…` entry survives the shape gate
 * intact. This cap sits BESIDE that shape gate, in the `relay-list` rule kind,
 * closing the hop the shape check alone cannot.
 */
export const INVITE_BUNDLE_MAX_RELAY_URL_LENGTH = 512;

/** The inviter-chosen presentation and scope of one bundle. Everything else a
 *  bundle carries is copied from the inviter's own join material. */
export interface BuildInviteBundleOptions {
  /** Preview name; defaults to the material's `name`. */
  name?: string;
  /** Preview icon rendered before joining. */
  icon?: BlobPointer;
  /** Preview banner rendered before joining (Armada carries it too). */
  banner?: BlobPointer;
  /** Preview description rendered before joining (Armada carries it too). */
  description?: string;
  /** Attribution echoed in the joiner's Guestbook Join (CORD-05 §1). */
  creator_npub?: string;
  /** The inviter's own note for this link — bookkeeping, never presented to the
   *  joiner as authority. */
  label?: string;
  /** Optional unix-milliseconds expiry (CORD-05 §1); past it the preview renders but joining refuses. */
  expires_at?: number;
  /** Private channels this bundle grants, by channel id. Omit to grant none. */
  channels?: string[];
}

/**
 * Assemble the §1 `CommunityInvite` bundle from the inviter's own join material.
 * The single source of truth for both the link bundle (§1) and the Direct Invite
 * bundle (§6): explicitly selected channel keys travel so the joiner can read
 * the granted Channels, and the `community_id` self-certifies the owner (§1).
 *
 * `held_roots` is deliberately NOT carried — a joiner gets the current epoch only,
 * never the history. `refounder` IS carried: without it a joiner's `foldMembers`
 * discards the epoch's Guestbook snapshot (kind 3312), which — having no prior
 * epoch to walk — is the only thing that gives them the memberlist (CORD-02 §5).
 */
export function buildInviteBundle(material: JoinMaterial, opts: BuildInviteBundleOptions = {}): InviteBundle {
  const channelIds = opts.channels ?? [];
  const channels = channelIds.map((id) => {
    const channel = material.channels.find((c) => c.id === id);
    if (!channel) throw new Error(`not a private channel we hold a key for: ${id}`);
    return {
      id: channel.id,
      key: channel.key,
      epoch: channel.epoch,
      name: channel.name,
      // Carry prior channel keys so a joiner decodes messages under earlier channel
      // epochs (a channel that was rekeyed before they joined — CORD-06).
      ...(channel.held
        ? {
          held: channel.held.map((entry) => ({
            epoch: entry.epoch,
            key: entry.key,
            ...(entry.refounder !== undefined ? { refounder: entry.refounder } : {}),
          })),
        }
        : {}),
    };
  });

  const bundle: InviteBundle = {
    community_id: material.community_id,
    owner: material.owner,
    owner_salt: material.owner_salt,
    community_root: material.community_root,
    ...(material.control_pk !== undefined ? { control_pk: material.control_pk } : {}),
    root_epoch: material.root_epoch,
    refounder: material.refounder,
    channels,
    relays: material.relays,
    name: opts.name ?? material.name,
    icon: opts.icon,
    ...(opts.banner !== undefined ? { banner: opts.banner } : {}),
    ...(opts.description !== undefined ? { description: opts.description } : {}),
    creator_npub: opts.creator_npub,
    label: opts.label,
    expires_at: opts.expires_at,
  };
  return bundle;
}

// Exhaustive, type-derived rules rebuild an allowlisted bundle. New fields
// require a rule at compile time; unknown input keys never reach the output.

/**
 * The bound to apply to one field. Deliberately NO escape-hatch kind exists
 * for an unbounded pass-through field — a future field that genuinely cannot
 * be bounded must force its author to add a NEW kind here, which is exactly
 * the event {@link INVITE_BUNDLE_FIELD_RULES}'s conformance suite
 * (`invite-bundle.schema.test.ts`) is built to fail on.
 */
export type BundleFieldRule =
  | { kind: "hex-key"; canonical?: boolean; onInvalid: "reject" | "drop"; onAbsent: "reject" | "omit" }
  | {
    kind: "bounded-text";
    max: number;
    /** Measure `max` in UTF-8 bytes rather than UTF-16 code units. */
    unit?: "bytes";
    onInvalid: "reject" | "drop";
    onAbsent: "reject" | "omit" | "empty-string";
  }
  | { kind: "safe-integer"; onInvalid: "reject" | "drop"; onAbsent: "reject" | "omit" }
  | { kind: "relay-list"; countCap: number; urlMax: number; onInvalid: "reject"; onAbsent: "reject" | "empty-array" }
  | { kind: "channel-list"; countCap: number; onInvalid: "reject"; onAbsent: "reject" | "empty-array" }
  | { kind: "held-list"; countCap: number; onInvalid: "reject" | "drop"; onAbsent: "reject" | "omit" }
  | { kind: "blob-pointer"; onInvalid: "drop"; onAbsent: "omit" };

/**
 * Require a rule for every key of `T`. Derive `T` from the actual bundle
 * position, not a mirrored shape that could drift from the wire type.
 */
// Derived subject aliases (CR4-01): each is an INDEXED-ACCESS PATH rooted at
// `InviteBundle`, never an object literal declared in this file. A
// hand-written shape cannot be substituted for a path — the path IS the real
// position, by construction.
type BundleChannel = InviteBundle["channels"][number];
type BundleHeldRootEntry = NonNullable<InviteBundle["held_roots"]>[number];
type BundleIcon = NonNullable<InviteBundle["icon"]>;

/** Narrows {@link BundleFieldRule}'s union to the member(s) carrying the named
 *  `kind`(s), so one field's rule can be constrained to just the families its
 *  value type admits. Public because {@link RuleForPresent} resolves to it, and
 *  a public type may not reach a private one (D-80). */
export type RuleKind<Kind extends BundleFieldRule["kind"]> = Extract<BundleFieldRule, { kind: Kind }>;
/** Picks the rule family a field's PRESENT value type admits — the string,
 *  number, channel-array, held-array, relay-array and blob branches of
 *  {@link BundleFieldRule}. Resolves to `never` for a value type no rule kind
 *  covers, which is exactly what gives {@link BundleRuleMismatchAssertions}'s
 *  negative probes their meaning. Optional-key absence is layered on separately
 *  by {@link RuleFor}, so this type never sees `undefined`. */
export type RuleForPresent<Value> = Value extends string ? RuleKind<"hex-key" | "bounded-text">
  : Value extends number ? RuleKind<"safe-integer">
  : Value extends InviteBundle["channels"] ? RuleKind<"channel-list">
  : Value extends HeldKeyEntry[] ? RuleKind<"held-list">
  : Value extends string[] ? RuleKind<"relay-list">
  : Value extends BlobPointer ? RuleKind<"blob-pointer">
  : never;

/** Selects a rule family from the field's present value type, then applies
 * optional-key omission as a separate constraint. */
export type RuleFor<Value> =
  & RuleForPresent<Exclude<Value, undefined>>
  & (undefined extends Value ? { onAbsent: "omit" } : unknown);

/** A rule table that must name EVERY key of `T`. `Required<T>` is what forces an
 *  optional key to still carry an entry, so a field added to the subject type
 *  with no rule fails the build instead of silently passing through unbounded. */
export type ExhaustiveBundleRules<T> = { [K in keyof Required<T>]: RuleFor<T[K]> };

/** A compile-time negative probe: it accepts its argument ONLY while that
 *  argument is `never`. Used to pin that a value family cannot select the wrong
 *  rule kind — if a rule table or {@link RuleFor} ever broadens so that one of
 *  {@link BundleRuleMismatchAssertions}'s extractions becomes inhabited, this
 *  constraint stops being satisfiable and the package fails to build. */
export type AssertNever<Value extends never> = Value;

/** Compiler-negative probes: each tuple member must remain `never`. If a
 * value family or optional absence policy broadens, the package build fails. */
export type BundleRuleMismatchAssertions = [
  AssertNever<Extract<RuleFor<string>, { kind: "safe-integer" }>>,
  AssertNever<Extract<RuleFor<number>, { kind: "bounded-text" }>>,
  AssertNever<Extract<RuleFor<InviteBundle["channels"]>, { kind: "relay-list" }>>,
  AssertNever<Extract<RuleFor<BlobPointer>, { kind: "hex-key" }>>,
  AssertNever<Extract<RuleFor<string | undefined>, { onAbsent: "reject" }>>,
];

/**
 * Resolves to the literal `true` only when `Table`'s key set and `Shape`'s
 * key set are EXACTLY equal in both directions. When `Table` is missing a key
 * `Shape` has, resolves to an object naming the `missing` key(s); when
 * `Table` has an extra key `Shape` lacks, resolves to an object naming the
 * `extra` key(s) — so the compiler's own error text names the offending key.
 */
export type RuleTableKeysExactly<Table, Shape> = Exclude<keyof Required<Shape>, keyof Table> extends never
  ? Exclude<keyof Table, keyof Required<Shape>> extends never ? true
  : { error: "rule table has a key its subject type does not"; extra: Exclude<keyof Table, keyof Required<Shape>> }
  : {
    error: "rule table is missing a key its subject type has";
    missing: Exclude<keyof Required<Shape>, keyof Table>;
  };

/**
 * The bundle-level table — a mapped type over EVERY key of `InviteBundle`
 * (via `Required<...>`, so an optional key still needs an entry). `InviteBundle`
 * carries no index signature, so `keyof` here is a finite, closed union — the
 * property that makes this exhaustiveness check possible at all.
 */
export const INVITE_BUNDLE_FIELD_RULES: ExhaustiveBundleRules<InviteBundle> = {
  community_id: { kind: "hex-key", onInvalid: "reject", onAbsent: "reject" },
  // owner/owner_salt are the OUTLIERS this task corrects: every other key-shaped
  // field here already goes through isHexKey, but these two only ever passed a
  // `typeof === "string"` check. The owner proof below does NOT bound them —
  // `communityId` feeds both through `hexToBytes` (no maximum length), and the
  // attacker computes the matching `community_id` themselves — so the bundle
  // self-certifies at any size without this rule.
  owner: { kind: "hex-key", onInvalid: "reject", onAbsent: "reject" },
  owner_salt: { kind: "hex-key", onInvalid: "reject", onAbsent: "reject" },
  community_root: { kind: "hex-key", onInvalid: "reject", onAbsent: "reject" },
  // CORD-02 §5 / CORD-05 §1: ordinary bundles carry the read address, never its staff root. A
  // `control_pk` that isn't 64 lowercase hex characters reads as absent (CORD-05 §1).
  control_pk: { kind: "hex-key", canonical: true, onInvalid: "drop", onAbsent: "omit" },
  root_epoch: { kind: "safe-integer", onInvalid: "reject", onAbsent: "reject" },
  // Allocation bound: a non-array or over-count array rejects the whole
  // bundle; a malformed individual entry is dropped (channel-list's own
  // per-entry policy, see the walker below). `channels` and `relays` may be
  // absent (CORD-05 §1) and then read as empty.
  channels: {
    kind: "channel-list",
    countCap: INVITE_BUNDLE_MAX_CHANNELS,
    onInvalid: "reject",
    onAbsent: "empty-array",
  },
  // Non-array rejects; the per-entry length cap closes isSafeRelayURL's
  // unbounded path group (CR-01) beside the count cap on distinct entries.
  relays: {
    kind: "relay-list",
    countCap: INVITE_BUNDLE_RELAY_CAP,
    urlMax: INVITE_BUNDLE_MAX_RELAY_URL_LENGTH,
    onInvalid: "reject",
    onAbsent: "empty-array",
  },
  // `name` is required (CORD-05 §1): an absent, non-string or over-cap value
  // rejects the whole bundle.
  name: { kind: "bounded-text", max: INVITE_BUNDLE_MAX_TEXT_LENGTH, onInvalid: "reject", onAbsent: "reject" },
  // buildInviteBundle NEVER emits held_roots (see its own doc comment) — a
  // bundle carrying one is, by definition, not one this codebase minted. A
  // non-array, an over-cap array, or an entry whose identity-bearing
  // `epoch`/`key` cannot be rebuilt rejects the WHOLE bundle rather than
  // dropping — but an entry whose `epoch`/`key` are valid and whose
  // attribution-only `refounder` is malformed is NOT rejected: it is
  // accepted with `refounder` stripped, per that field's own drop/omit
  // disposition in HELD_KEY_FIELD_RULES (WR4-02; adjudicated correct as
  // shipped — round-4 review, Adjudication 1).
  held_roots: {
    kind: "held-list",
    countCap: INVITE_BUNDLE_MAX_HELD_ROOTS,
    onInvalid: "reject",
    onAbsent: "omit",
  },
  // refounder is an event-author pubkey everywhere it is produced (keys.ts's
  // rollForward) — the pre-D-17 bare string check admitted any length. Drop
  // (not reject) on invalid: it is attribution-only, mirroring label/creator_npub.
  refounder: { kind: "hex-key", onInvalid: "drop", onAbsent: "omit" },
  // CORD-05 §1: a label over 64 bytes, or a `creator_npub` that isn't a 64-hex
  // key, reads as absent so a hostile link can't bloat its joiners' Joins.
  label: {
    kind: "bounded-text",
    max: INVITE_BUNDLE_MAX_LABEL_BYTES,
    unit: "bytes",
    onInvalid: "drop",
    onAbsent: "omit",
  },
  creator_npub: { kind: "hex-key", canonical: true, onInvalid: "drop", onAbsent: "omit" },
  // Unix milliseconds (CORD-05 §1). A non-number silently no-ops the join-time
  // comparison (IN-02) — drop rather than let a bypassable expiry stand.
  expires_at: { kind: "safe-integer", onInvalid: "drop", onAbsent: "omit" },
  // Bounds LENGTH only (via the blob table below); which URL schemes/hosts an
  // app may render remains a blob-surface policy question, still deferred.
  icon: { kind: "blob-pointer", onInvalid: "drop", onAbsent: "omit" },
  // Armada's join preview fields: bounded like the community metadata they copy (CORD-02 §6); a bad one drops alone.
  banner: { kind: "blob-pointer", onInvalid: "drop", onAbsent: "omit" },
  description: {
    kind: "bounded-text",
    max: DESCRIPTION_MAX_BYTES,
    unit: "bytes",
    onInvalid: "drop",
    onAbsent: "omit",
  },
} satisfies ExhaustiveBundleRules<InviteBundle>;

/** Exhaustive rules for channel entries, typed directly from the public bundle shape. */
export const CHANNEL_KEY_FIELD_RULES: ExhaustiveBundleRules<InviteBundle["channels"][number]> = {
  // id/key both reach hexToBytes in deriveChannelKeys (keys.ts) and are minted
  // from 32 random bytes by addChannelKey — a malformed entry is dropped (this
  // channel excluded), never rejecting every OTHER legitimate grant.
  id: { kind: "hex-key", onInvalid: "reject", onAbsent: "reject" },
  key: { kind: "hex-key", onInvalid: "reject", onAbsent: "reject" },
  epoch: { kind: "safe-integer", onInvalid: "reject", onAbsent: "reject" },
  // A channel name never enters a key derivation, but it IS carried into
  // JoinMaterial.channels and serialized into the byte-capped document, so it
  // IS length-checked. Absent-name preserves the pre-D-17 predicate's
  // observable behavior (it never rejected a channel merely for lacking a
  // name) by OMITTING the key rather than rejecting the entry or the bundle.
  name: { kind: "bounded-text", max: INVITE_BUNDLE_MAX_TEXT_LENGTH, onInvalid: "reject", onAbsent: "omit" },
  // A bad `held` array invalidates the ENTRY (channel-list's own per-entry drop
  // policy then excludes this channel) — the existing per-entry policy.
  held: { kind: "held-list", countCap: INVITE_BUNDLE_MAX_HELD_CHANNEL_KEYS, onInvalid: "reject", onAbsent: "omit" },
} satisfies ExhaustiveBundleRules<BundleChannel>;

/** Shared rules for held roots and channel history; {@link RULE_TABLE_SUBJECT_PROOF}
 *  verifies coverage of both element types. */
export const HELD_KEY_FIELD_RULES: ExhaustiveBundleRules<NonNullable<InviteBundle["held_roots"]>[number]> = {
  epoch: { kind: "safe-integer", onInvalid: "reject", onAbsent: "reject" },
  key: { kind: "hex-key", onInvalid: "reject", onAbsent: "reject" },
  // The hop no prior round inspected at all. Drop (not reject) on invalid,
  // mirroring the top-level `refounder` field: it is attribution-only, and an
  // over-length value here does not need to sink the whole entry.
  refounder: { kind: "hex-key", onInvalid: "drop", onAbsent: "omit" },
  // Armada's read cutoff for a retired key; attribution-grade, so a bad value drops alone.
  retired_at: { kind: "safe-integer", onInvalid: "drop", onAbsent: "omit" },
} satisfies ExhaustiveBundleRules<BundleHeldRootEntry>;

/** Bound every icon field's length; a malformed field drops the icon, not the bundle. */
export const BLOB_POINTER_FIELD_RULES: ExhaustiveBundleRules<NonNullable<InviteBundle["icon"]>> = {
  url: { kind: "bounded-text", max: INVITE_BUNDLE_MAX_TEXT_LENGTH, onInvalid: "reject", onAbsent: "reject" },
  key: { kind: "bounded-text", max: INVITE_BUNDLE_MAX_TEXT_LENGTH, onInvalid: "reject", onAbsent: "reject" },
  nonce: { kind: "bounded-text", max: INVITE_BUNDLE_MAX_TEXT_LENGTH, onInvalid: "reject", onAbsent: "reject" },
  hash: { kind: "bounded-text", max: INVITE_BUNDLE_MAX_TEXT_LENGTH, onInvalid: "reject", onAbsent: "reject" },
} satisfies ExhaustiveBundleRules<BundleIcon>;

/**
 * Verify exact rule-table coverage at every bundle position, including both
 * `held_roots[]` and `channels[].held[]` governed by the shared held-key table.
 */
export const RULE_TABLE_SUBJECT_PROOF: [
  RuleTableKeysExactly<typeof INVITE_BUNDLE_FIELD_RULES, InviteBundle>,
  RuleTableKeysExactly<typeof CHANNEL_KEY_FIELD_RULES, InviteBundle["channels"][number]>,
  RuleTableKeysExactly<typeof HELD_KEY_FIELD_RULES, NonNullable<InviteBundle["held_roots"]>[number]>,
  RuleTableKeysExactly<typeof HELD_KEY_FIELD_RULES, NonNullable<InviteBundle["channels"][number]["held"]>[number]>,
  RuleTableKeysExactly<typeof BLOB_POINTER_FIELD_RULES, NonNullable<InviteBundle["icon"]>>,
] = [true, true, true, true, true];

/** One field rule's outcome against a raw value: a value to write, an
 *  instruction to omit the key entirely, or "reject" (the containing object
 *  this rule's table governs is invalid). */
type FieldOutcome = { outcome: "value"; value: unknown } | { outcome: "omit" } | { outcome: "reject" };

/** Whether `raw` satisfies `rule`'s KIND check, and if so, the value to write —
 *  independent of `onInvalid`/`onAbsent`, which {@link applyFieldRule} applies
 *  around this. The `default` branch is load-bearing (D-17): a rule kind with
 *  no case here fails `deno check` via the `never` assignment, so a new kind can never
 *  silently validate as a no-op pass-through. */
function checkKind(
  rule: BundleFieldRule,
  raw: unknown,
  policy: NetworkPolicy,
): { valid: true; value: unknown } | { valid: false } {
  switch (rule.kind) {
    case "hex-key":
      return typeof raw === "string" && (rule.canonical ? /^[0-9a-f]{64}$/.test(raw) : isHexKey(raw))
        ? { valid: true, value: raw }
        : { valid: false };
    case "bounded-text": {
      if (typeof raw !== "string") return { valid: false };
      const size = rule.unit === "bytes" ? utf8Length(raw) : raw.length;
      return size <= rule.max ? { valid: true, value: raw } : { valid: false };
    }
    case "safe-integer":
      return typeof raw === "number" && Number.isSafeInteger(raw) && raw >= 0
        ? { valid: true, value: raw }
        : { valid: false };
    case "relay-list": {
      // Keep the first `countCap` DISTINCT usable entries (CORD-02 §6,
      // CORD-05 §1), filtering each through isSafeInviteRelayURL (with the
      // caller's host policy) plus the per-URL length cap. Always "valid" once the shape is an array — a
      // bundle whose relays are entirely junk still validates (falls back to
      // the joining client's own default relays). Entries are filtered, never
      // normalized, so this stays a shape validator (D-01). The walk stops at
      // the cap, so a long array allocates nothing beyond it.
      if (!Array.isArray(raw)) return { valid: false };
      const kept: string[] = [];
      for (const entry of raw) {
        if (kept.length >= rule.countCap) break;
        if (!isSafeInviteRelayURL(entry, policy) || entry.length > rule.urlMax || kept.includes(entry)) continue;
        kept.push(entry);
      }
      return { valid: true, value: kept };
    }
    case "channel-list": {
      // The count cap MUST run on the RAW array, before any per-entry
      // rebuild — a count check placed after would be defeated by an
      // over-cap array whose entries are all individually malformed
      // (direct-invite.test.ts's existing regression pins this ordering).
      if (!Array.isArray(raw)) return { valid: false };
      if (raw.length > rule.countCap) return { valid: false };
      // channel-list DROPS an invalid entry (per-entry policy) rather than
      // invalidating the whole array — one bad grant should not deny every
      // other legitimate one.
      const entries: BundleChannel[] = [];
      for (const item of raw) {
        const built = rebuildByRules<BundleChannel>(CHANNEL_KEY_FIELD_RULES, item);
        if (built) entries.push(built);
      }
      return { valid: true, value: entries };
    }
    case "held-list": {
      // Same count-before-per-entry ordering as channel-list, above.
      if (!Array.isArray(raw)) return { valid: false };
      if (raw.length > rule.countCap) return { valid: false };
      // held-list rejects the containing object when an entry's
      // identity-bearing fields (`epoch`/`key`, both reject-disposition in
      // HELD_KEY_FIELD_RULES) cannot be rebuilt — not on any malformed
      // sub-field; a drop-disposition sub-field (`refounder`) is stripped
      // from the entry instead, per that field's own rule (WR4-02). The
      // asymmetry with channel-list's per-entry-drop policy is pre-existing
      // and deliberate: a `held_roots`/`held` array whose identity cannot be
      // rebuilt is either exactly what a legitimate device produced, or it
      // is not one this codebase minted.
      const entries: BundleHeldRootEntry[] = [];
      for (const item of raw) {
        const built = rebuildByRules<BundleHeldRootEntry>(HELD_KEY_FIELD_RULES, item);
        if (!built) return { valid: false };
        entries.push(built);
      }
      return { valid: true, value: entries };
    }
    case "blob-pointer": {
      const built = rebuildByRules<BundleIcon>(BLOB_POINTER_FIELD_RULES, raw);
      return built ? { valid: true, value: built } : { valid: false };
    }
    default: {
      // Exhaustiveness guard (D-17): a new BundleFieldRule kind with no case
      // above fails `deno check` here — `rule` would not be assignable to `never`.
      const exhaustive: never = rule;
      throw new Error(`unrecognised bundle field rule kind: ${(exhaustive as BundleFieldRule).kind}`);
    }
  }
}

/** Applies one field's full rule (kind check + `onInvalid`/`onAbsent`
 *  dispositions) to a raw value, producing what {@link rebuildByRules} does
 *  with it — write the value, omit the key, or reject the containing object. */
function applyFieldRule(rule: BundleFieldRule, raw: unknown, policy: NetworkPolicy): FieldOutcome {
  if (raw === undefined) {
    switch (rule.onAbsent) {
      case "reject":
        return { outcome: "reject" };
      case "omit":
        return { outcome: "omit" };
      case "empty-string":
        return { outcome: "value", value: "" };
      case "empty-array":
        return { outcome: "value", value: [] };
    }
  }
  const checked = checkKind(rule, raw, policy);
  if (checked.valid) return { outcome: "value", value: checked.value };
  return rule.onInvalid === "reject" ? { outcome: "reject" } : { outcome: "omit" };
}

/**
 * Rebuild only rule-named keys, or return `undefined` on a rejecting rule.
 * Omit absent fields rather than assigning `undefined`, which changes model
 * cache hashes. Keep the exhaustive parameter type; widen only for local iteration.
 *
 * @param rules The exhaustive field rule table.
 * @param value The untrusted object.
 * @param policy The host policy for relay-list fields; defaults to {@link defaultNetworkPolicy}.
 */
export function rebuildByRules<T>(
  rules: ExhaustiveBundleRules<T>,
  value: unknown,
  policy: NetworkPolicy = defaultNetworkPolicy,
): T | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
  const src = value as Record<string, unknown>;
  const table = rules as Record<string, BundleFieldRule>;
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(table)) {
    const result = applyFieldRule(table[key]!, src[key], policy);
    if (result.outcome === "reject") return undefined;
    if (result.outcome === "value") out[key] = result.value;
    // "omit": write nothing — never `out[key] = undefined`.
  }
  return out as T;
}

/**
 * Bound untrusted bundle fields through {@link INVITE_BUNDLE_FIELD_RULES}
 * and verify `community_id == sha256(owner || salt)` (CORD-05 §1).
 * Returns a rebuilt bundle, or `undefined` if unusable.
 *
 * @param bundle The untrusted bundle.
 * @param policy The host policy for the bundle's relays; defaults to {@link defaultNetworkPolicy}.
 */
export function validateInviteBundle(
  bundle: InviteBundle | undefined,
  policy: NetworkPolicy = defaultNetworkPolicy,
): InviteBundle | undefined {
  if (!bundle || typeof bundle !== "object") return undefined;
  const rebuilt = rebuildByRules<InviteBundle>(INVITE_BUNDLE_FIELD_RULES, bundle, policy);
  if (!rebuilt) return undefined;
  // Owner proof: community_id == sha256(owner || salt) (CORD-02). Both
  // operands are already known to be exactly-64-char hex (the `hex-key` rule
  // above), so `hexToBytes` cannot throw here — the try/catch is defense in
  // depth only.
  let expected: string;
  try {
    expected = bytesToHex(communityId(rebuilt.owner, hexToBytes(rebuilt.owner_salt)));
  } catch {
    return undefined;
  }
  if (expected !== rebuilt.community_id) return undefined;
  return rebuilt;
}

/** A bundle's expiry in whole Unix seconds, converted from Unix milliseconds (CORD-05 §1), or `undefined` if absent. */
export function getInviteBundleExpiry(bundle: Pick<InviteBundle, "expires_at">): number | undefined {
  const raw = bundle.expires_at;
  return raw === undefined ? undefined : Math.floor(raw / 1000);
}

/** Whether a bundle's expiry has passed as of `now` (unix seconds). Always false when it sets none. */
export function isInviteBundleExpired(bundle: Pick<InviteBundle, "expires_at">, now: number): boolean {
  const expiry = getInviteBundleExpiry(bundle);
  return expiry !== undefined && now > expiry;
}

/** Convert a unix-seconds expiry into the bundle's unix-milliseconds wire value (CORD-05 §1). */
export function inviteBundleExpiryFromSeconds(seconds: number | undefined): number | undefined {
  return seconds === undefined ? undefined : seconds * 1000;
}

/** NIP-44-encrypt a bundle under the key the link's unlock token derives. The
 *  bundle event sits on a public relay, so this is what makes it openable only
 *  by someone holding the link fragment (CORD-05 §1). */
export function encryptBundle(bundle: InviteBundle, token: Uint8Array): string {
  // CORD-05 §§1,6: the producer boundary must strip runtime staff fields,
  // including nested history, even when JoinMaterial structurally satisfies InviteBundle.
  const safe = buildInviteBundle(bundle, { ...bundle, channels: bundle.channels.map((channel) => channel.id) });
  const plaintext = JSON.stringify(safe);
  assertEnvelopeCap(plaintext);
  return nip44.encrypt(plaintext, inviteBundleKey(token));
}

/** Decrypt a bundle with the link's unlock token. The result is UNBOUNDED
 *  attacker-crafted JSON — pass it through {@link validateInviteBundle} before
 *  using any of it. Throws when the content cannot be decrypted or parsed. */
export function decryptBundle(content: string, token: Uint8Array): InviteBundle {
  const plaintext = nip44.decrypt(content, inviteBundleKey(token));
  assertEnvelopeCap(plaintext);
  return JSON.parse(plaintext) as InviteBundle;
}

/** A validated Concord invite bundle event (kind 33301). */
export type InviteBundleEvent = KnownEvent<typeof INVITE_BUNDLE_KIND>;

/** Validates that an event is a Concord invite bundle (kind 33301). */
export function isValidInviteBundle(event: NostrEvent): event is InviteBundleEvent {
  return event.kind === INVITE_BUNDLE_KIND;
}

/**
 * Read `vsk`: absent means live (CORD-05 §1), unparseable means revoked.
 * Other numeric values remain joinable unless equal to the revoked value.
 */
export function getInviteBundleVsk(event: NostrEvent): number {
  const raw = event.tags.find((t) => t[0] === "vsk")?.[1];
  if (raw === undefined) return INVITE_BUNDLE_VSK_LIVE;
  const n = Number(raw);
  return Number.isNaN(n) ? INVITE_BUNDLE_VSK_REVOKED : n;
}

/** Whether the bundle is a revocation tombstone (vsk 9, CORD-05 §2). */
export function isInviteBundleRevoked(event: NostrEvent): boolean {
  return getInviteBundleVsk(event) === INVITE_BUNDLE_VSK_REVOKED;
}

/** The addressable pointer (kind 33301, link_signer, `""`) locating this bundle. */
export function getInviteBundlePointer(event: NostrEvent): AddressPointer {
  return getAddressPointerForEvent(event)!;
}

/** Symbol for caching the decrypted invite bundle on an event. */
export const InviteBundleSymbol: unique symbol = Symbol.for("concord-invite-bundle");

/** Decrypts the invite bundle with the link's unlock token, caching the result on the event. */
export function getInviteBundle(event: NostrEvent, token: Uint8Array): InviteBundle {
  return getOrComputeCachedValue(event, InviteBundleSymbol, () => decryptBundle(event.content, token));
}

/**
 * Whether the decrypted invite bundle plaintext is cached (unlocked) on the event. Mirrors
 * {@link isInviteListUnlocked} for the token-encrypted bundle family.
 */
export function isInviteBundleUnlocked(event: NostrEvent): boolean {
  return getCachedValue(event, InviteBundleSymbol) !== undefined;
}

/** The decrypted invite bundle if the event has been unlocked, otherwise undefined. */
export function getInviteBundleContent(event: NostrEvent): InviteBundle | undefined {
  return getCachedValue(event, InviteBundleSymbol);
}

/**
 * Decrypts the invite bundle with the link's unlock token, caches it on the event, and notifies
 * subscribers so reactive readers re-emit — mirroring {@link unlockInviteList}. A no-op that returns
 * the cached bundle if already unlocked.
 */
export function unlockInviteBundle(event: NostrEvent, token: Uint8Array): InviteBundle {
  if (isInviteBundleUnlocked(event)) return getInviteBundleContent(event)!;
  const bundle = getInviteBundle(event, token);
  notifyEventUpdate(event);
  return bundle;
}
