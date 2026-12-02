import { ActionRunner } from "applesauce-actions";
import { CreateProfile, UpdateProfile } from "applesauce-actions/actions";
import { castUser } from "applesauce-common/casts/user";
import type { EventStore } from "applesauce-core";
import { kinds, type NostrEvent } from "applesauce-core/helpers/event";
import { getProfileContent, type ProfileContent } from "applesauce-core/helpers/profile";
import { from, lastValueFrom, timeout } from "rxjs";
import { CliError } from "../../rpc/errors.ts";
import { PROFILE_FIELDS, type ProfileDto, type ProfileField } from "../../rpc/types.ts";
import { toNpub } from "../../signer.ts";
import type { Handlers } from "../main.ts";
import { resolveMember } from "../resolve.ts";
import type { SessionAccess } from "../session.ts";

/** How long to look for a user's relay list and profile on relays. */
const LOAD_WAIT = 10_000;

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
  const load = store.eventLoader?.({ kind: kinds.Metadata, pubkey, relays: outboxes });
  if (load) {
    await lastValueFrom(from(load).pipe(timeout({ first: wait, each: wait })), { defaultValue: undefined })
      .catch(() => undefined);
  }
  return { event: store.getReplaceable(kinds.Metadata, pubkey), outboxes };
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
  };
}
