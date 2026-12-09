import { parseMediaServerUrl } from "@applesauce/concord/helpers";
import { type Action, ActionRunner } from "applesauce-actions";
import { CreateProfile, UpdateProfile } from "applesauce-actions/actions";
import { castUser } from "applesauce-common/casts/user";
import { BlossomServerListFactory } from "applesauce-common/factories";
import { BLOSSOM_SERVER_LIST_KIND, getBlossomServersFromList } from "applesauce-common/helpers/blossom";
import type { EventStore } from "applesauce-core";
import { kinds, type NostrEvent } from "applesauce-core/helpers/event";
import { getProfileContent, type ProfileContent } from "applesauce-core/helpers/profile";
import { from, lastValueFrom, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import { type BlossomServersDto, PROFILE_FIELDS, type ProfileDto, type ProfileField } from "../../rpc/types.ts";
import { toNpub } from "../../signer.ts";
import type { Handlers } from "../main.ts";
import { resolveMember } from "../resolve.ts";
import type { SessionAccess } from "../session.ts";

/** How long to look for a user's relay list and profile on relays. */
const LOAD_WAIT = 10_000;

/** Wait for one store load to finish or time out. */
async function settle(
  load: ReturnType<NonNullable<EventStore["eventLoader"]>> | undefined,
  wait: number,
): Promise<void> {
  if (!load) return;
  await lastValueFrom(from(load).pipe(timeout({ first: wait, each: wait })), { defaultValue: undefined })
    .catch(() => undefined);
}

/**
 * Load `pubkey`'s NIP-65 outboxes, then their kind 0 with those outboxes as relay hints, and wait for that load to
 * finish so the store holds the newest profile the relays returned (an update must merge into it, not an older copy).
 */
export async function loadProfile(
  store: EventStore,
  pubkey: string,
  wait = LOAD_WAIT,
): Promise<{ event?: NostrEvent; outboxes: string[] }> {
  const outboxes = await castUser(pubkey, store).outboxes$.$first(wait, undefined) ?? [];
  await settle(store.eventLoader?.({ kind: kinds.Metadata, pubkey, relays: outboxes }), wait);
  return { event: store.getReplaceable(kinds.Metadata, pubkey), outboxes };
}

/**
 * Background load of a community member's profile: ask the fallback relays right away and, in parallel, the member's
 * outboxes once their relay list arrives, so a member without a relay list is still named within seconds.
 */
export async function loadMemberProfile(store: EventStore, pubkey: string, wait = LOAD_WAIT): Promise<void> {
  await Promise.all([
    settle(store.eventLoader?.({ kind: kinds.Metadata, pubkey }), wait),
    loadProfile(store, pubkey, wait),
  ]);
}

/** Load `pubkey`'s newest Blossom server list (kind 10063) from their outboxes and the fallback relays. */
async function loadBlossomServers(
  store: EventStore,
  pubkey: string,
  wait = LOAD_WAIT,
): Promise<{ event?: NostrEvent; outboxes: string[] }> {
  const outboxes = await castUser(pubkey, store).outboxes$.$first(wait, undefined) ?? [];
  await settle(store.eventLoader?.({ kind: BLOSSOM_SERVER_LIST_KIND, pubkey, relays: outboxes }), wait);
  return { event: store.getReplaceable(BLOSSOM_SERVER_LIST_KIND, pubkey), outboxes };
}

function blossomServersDto(pubkey: string, event: NostrEvent | undefined, outboxes: string[]): BlossomServersDto {
  return {
    pubkey,
    npub: toNpub(pubkey) ?? pubkey,
    found: event !== undefined,
    createdAt: event?.created_at,
    servers: event ? getBlossomServersFromList(event).map((url) => url.href) : [],
    outboxes,
  };
}

/** Normalize the servers to publish: http(s) URLs without credentials, duplicates dropped. */
export function blossomServerList(servers: readonly string[]): string[] {
  const out: string[] = [];
  for (const entry of servers) {
    const url = parseMediaServerUrl(entry);
    if (!url) throw new CliError("BAD_REQUEST", `Not an http(s) server URL: ${entry}`);
    if (!out.includes(url)) out.push(url);
  }
  if (!out.length) throw new CliError("BAD_REQUEST", "Pass at least one server URL");
  return out;
}

/** Replace the user's Blossom server list, keeping the stored list's other tags, and publish it to their outboxes. */
function SetBlossomServers(servers: string[]): Action {
  return async ({ events, self, user, signer, publish }) => {
    const existing = events.getReplaceable(BLOSSOM_SERVER_LIST_KIND, self);
    const factory = existing ? BlossomServerListFactory.modify(existing) : BlossomServerListFactory.create();
    const signed = await factory.servers(servers).sign(signer);
    await publish(signed, await user.outboxes$.$first(1000, undefined));
  };
}

function profileDto(pubkey: string, event: NostrEvent | undefined, outboxes: string[]): ProfileDto {
  return {
    pubkey,
    npub: toNpub(pubkey) ?? pubkey,
    found: event !== undefined,
    createdAt: event?.created_at,
    profile: (event && getProfileContent(event)) ?? {},
    outboxes,
  };
}

/** The patch `UpdateProfile`/`CreateProfile` apply: set fields, and `undefined` for unset ones (dropped on merge). */
export function profilePatch(
  fields: Partial<Record<ProfileField, string>> = {},
  unset: ProfileField[] = [],
): Partial<ProfileContent> {
  const patch: Record<string, string | undefined> = {};
  for (const [key, value] of Object.entries(fields)) {
    if (!PROFILE_FIELDS.includes(key as ProfileField)) {
      throw new CliError("BAD_REQUEST", `Unknown profile field: ${key}`);
    }
    if (value !== undefined) patch[key] = value;
  }
  for (const key of unset) {
    if (!PROFILE_FIELDS.includes(key)) {
      throw new CliError("BAD_REQUEST", `Unknown profile field: ${key}`, `Fields: ${PROFILE_FIELDS.join(", ")}`);
    }
    if (key in patch) throw new CliError("BAD_REQUEST", `Cannot both set and unset ${key}`);
    patch[key] = undefined;
  }
  if (!Object.keys(patch).length) throw new CliError("BAD_REQUEST", "Nothing to change", "Pass a field or --unset.");
  return patch as Partial<ProfileContent>;
}

/** Public (kind 0) profile handlers, built on Applesauce's profile actions. */
export function profileHandlers(session: SessionAccess, wait = LOAD_WAIT): Handlers {
  return {
    "profile.get": async ({ member }) => {
      const { store, pubkey: self } = await session.profiles();
      const pubkey = member ? resolveMember(member) : self;
      const { event, outboxes } = await loadProfile(store, pubkey, wait);
      return profileDto(pubkey, event, outboxes);
    },
    "profile.set": async ({ fields, unset, create }) => {
      const patch = profilePatch(fields, unset);
      const { store, signer, pubkey, publish } = await session.profiles();
      const { event: existing, outboxes } = await loadProfile(store, pubkey, wait);
      if (!existing && !create) {
        throw new CliError(
          "NOT_FOUND",
          "No existing profile was found on your relays",
          "Pass --create to publish a new profile, or retry if your relays were unreachable.",
        );
      }
      const publishedTo: string[] = [];
      const runner = new ActionRunner(store, signer, async (event: NostrEvent, relays?: string[]) => {
        publishedTo.push(...await publish(event, relays));
      });
      try {
        // UpdateProfile merges into the stored event (content and tags) and publishes to the user's outboxes.
        if (existing) await runner.run(UpdateProfile, patch);
        else await runner.run(CreateProfile, patch as ProfileContent);
      } catch (error) {
        if (error instanceof CliError) throw error;
        throw new CliError("INTERNAL", `Profile update failed: ${(error as Error).message}`);
      }
      return { ...profileDto(pubkey, store.getReplaceable(kinds.Metadata, pubkey), outboxes), publishedTo };
    },
    "profile.blossomServers": async ({ member }) => {
      const { store, pubkey: self } = await session.profiles();
      const pubkey = member ? resolveMember(member) : self;
      const { event, outboxes } = await loadBlossomServers(store, pubkey, wait);
      return blossomServersDto(pubkey, event, outboxes);
    },
    "profile.setBlossomServers": async ({ servers }) => {
      const list = blossomServerList(servers);
      const { store, signer, pubkey, publish, relays: configured } = await session.profiles();
      // Load the newest list first, so its other tags are kept.
      const { outboxes } = await loadBlossomServers(store, pubkey, wait);
      const publishedTo: string[] = [];
      // To the outboxes and the configured relays, where this daemon's own uploads look for the list.
      const runner = new ActionRunner(store, signer, async (event: NostrEvent, relays?: string[]) => {
        publishedTo.push(...await publish(event, [...new Set([...(relays ?? []), ...configured])]));
      });
      try {
        await runner.run(SetBlossomServers, list);
      } catch (error) {
        if (error instanceof CliError) throw error;
        throw new CliError("INTERNAL", `Blossom server list update failed: ${(error as Error).message}`);
      }
      const event = store.getReplaceable(BLOSSOM_SERVER_LIST_KIND, pubkey);
      return { ...blossomServersDto(pubkey, event, outboxes), publishedTo };
    },
  };
}
