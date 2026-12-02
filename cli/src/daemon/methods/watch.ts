import { debounceTime, distinctUntilChanged, EMPTY, map, merge, switchMap } from "rxjs";
import type { WatchEvent } from "../../rpc/types.ts";
import { channelDto, messageDto } from "../dto.ts";
import type { Handlers } from "../main.ts";
import { resolveCommunity } from "../resolve.ts";
import { clientStatus, type SessionAccess } from "../session.ts";

const same = <T>(a: T, b: T): boolean => JSON.stringify(a) === JSON.stringify(b);

/** `watch`: stream client/community status, and for one community its channel list and new messages. */
export function watchHandlers(session: SessionAccess): Handlers {
  return {
    "watch": async ({ community: ref }, ctx) => {
      const client = await session.client();
      const emit = (event: WatchEvent) => ctx.emit(event);
      // Only messages created after the stream started are news; history fills in unevenly.
      const startedAt = Math.floor(Date.now() / 1000) - 2;
      const subs = [
        client.status$.pipe(debounceTime(100)).subscribe(async () =>
          emit({ type: "client", status: await clientStatus(client) })
        ),
        client.communities$.pipe(
          map((states) => states.map((s) => s.material.community_id)),
          distinctUntilChanged(same),
          switchMap((ids) =>
            merge(...ids.map((id) => {
              const community = client.getCommunity(id);
              if (!community) return EMPTY;
              return community.status$.pipe(
                map((s) => ({ phase: s.phase, epoch: s.epoch, connected: s.connected, error: s.error ?? undefined })),
                distinctUntilChanged(same),
                map((status): WatchEvent => ({ type: "community", id, status })),
              );
            }))
          ),
        ).subscribe(emit),
      ];
      if (ref) {
        const community = resolveCommunity(client, ref);
        const id = community.communityId;
        subs.push(
          community.channelViews$.pipe(map((views) => views.map(channelDto)), distinctUntilChanged(same)).subscribe(
            (channels) => emit({ type: "channels", id, channels }),
          ),
          community.channels$.pipe(
            switchMap((channels) =>
              merge(...channels.map((channel) => {
                const seen = new Set<string>();
                return channel.messages$.pipe(
                  switchMap((messages) => {
                    const fresh = messages.filter((m) => m.rumor.created_at >= startedAt && !seen.has(m.rumor.id));
                    for (const m of fresh) seen.add(m.rumor.id);
                    return fresh.reverse().map((m): WatchEvent => ({
                      type: "message",
                      community: id,
                      channel: channel.id,
                      message: messageDto(m),
                    }));
                  }),
                );
              }))
            ),
          ).subscribe(emit),
        );
      }
      await new Promise<void>((resolve) => ctx.signal.addEventListener("abort", () => resolve(), { once: true }));
      for (const sub of subs) sub.unsubscribe();
      return null;
    },
  };
}
