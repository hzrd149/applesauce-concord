import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { BehaviorSubject } from "rxjs";

import { logger } from "@/logger.ts";
import type { CommunityListCommunity } from "@/types.ts";
import { type ConcordDiagnostic, DiagnosticsSink } from "@/client/runtime/diagnostics.ts";
import { CleanupPendingError } from "@/client/storage/cleanup-coordinator.ts";
import { communityListMirrorKey } from "@/client/storage/key-value/keys.ts";
import { memoryStorage } from "@/client/storage/key-value/memory.ts";
import { normalizeStorage } from "@/client/storage/key-value/storage.ts";
import { CommunityListDocument } from "@/client/community-list/community-list-document.ts";
import type { ConcordMemberships } from "@/client/community-list/memberships.ts";
import type { ConcordCommunityListStatus } from "@/client/community-list/sync.ts";

function entry(id: string, added_at = 1): CommunityListCommunity {
  const material = { community_id: id, relays: [], channels: [] } as unknown as CommunityListCommunity["current"];
  return { community_id: id, seed: material, current: material, added_at };
}

function fixture() {
  const status$ = new BehaviorSubject<ConcordCommunityListStatus>({ knowledge: "unknown", pending: false });
  const locked$ = new BehaviorSubject(false);
  const sync = {
    get status() {
      return status$.value;
    },
    status$,
    get locked() {
      return locked$.value;
    },
    locked$,
  };
  const diagnostics: ConcordDiagnostic[] = [];
  const storage = memoryStorage();
  const document = new CommunityListDocument({
    storage: normalizeStorage(storage),
    sync: sync as never,
    diagnostics: new DiagnosticsSink(logger.extend("document-test"), (diagnostic) => diagnostics.push(diagnostic)),
  });
  return { document, storage, diagnostics, status$ };
}

describe("CommunityListDocument", () => {
  it("serializes mutations, retires publication on each and marks changed content dirty", async () => {
    const { document } = fixture();
    const order: string[] = [];
    const retirement = document.retirement();
    const revision = document.revision;
    const first = document.mutate(async () => {
      await Promise.resolve();
      order.push("first");
      document.replace({ entries: [entry("a")] });
    });
    const second = document.mutate(() => void order.push("second"));
    expect(retirement.aborted).toBe(true);
    expect(document.revision).toBe(revision + 2);
    await Promise.all([first, second]);
    expect(order).toEqual(["first", "second"]);
    expect(document.dirty$.value).toBe(true);
    document.markPublished(document.fingerprint());
    expect(document.dirty$.value).toBe(false);
    // An untracked mutation never marks the list dirty.
    await document.mutate(() => document.replace({ entries: [entry("a"), entry("b")] }), false);
    expect(document.dirty$.value).toBe(false);
  });

  it("refuses mutations while a mirror outcome is unknown, except that operation's recovery", async () => {
    const { document } = fixture();
    document.mirrorOutcomeUnknown = "op";
    await expect(document.mutate(() => 1)).rejects.toBeInstanceOf(CleanupPendingError);
    expect(await document.mutate(() => 2, true, "op")).toBe(2);
  });

  it("exposes memberships as a value stream that emits on document and status changes and completes on dispose", async () => {
    const { document, status$ } = fixture();
    const seen: ConcordMemberships[] = [];
    let completed = false;
    const subscription = document.memberships$.subscribe({
      next: (value) => seen.push(value),
      complete: () => completed = true,
    });
    try {
      expect(seen.at(-1)?.entries).toEqual([]);
      await document.mutate(() => document.replace({ entries: [entry("a")] }));
      expect(seen.at(-1)?.entries.map((e) => e.community_id)).toEqual(["a"]);
      expect(document.memberships$.value.entries.map((e) => e.community_id)).toEqual(["a"]);
      // Values are copies: changing them never changes the document.
      document.memberships$.value.entries.pop();
      expect(document.entries).toHaveLength(1);
      status$.next({ knowledge: "complete", pending: false });
      expect(seen.at(-1)?.knowledge).toBe("complete");
      document.dispose();
      expect(completed).toBe(true);
    } finally {
      subscription.unsubscribe();
    }
  });

  it("defers saves over an unreconciled selected edition and carries reconciliation across a stop", () => {
    const { document } = fixture();
    expect(document.deferSave(undefined, 1)).toBe(false);
    expect(document.deferSave("edition", 1)).toBe(true);
    expect(document.deferredSaveLifecycle).toBe(1);
    expect(document.dirty$.value).toBe(true);
    document.markReconciled("edition", 1);
    expect(document.deferSave("edition", 1)).toBe(false);
    let read = 0;
    document.carryReconciled(0, () => (read++, "edition"), 2);
    expect(read).toBe(0); // the selected edition is read only when a reconciliation of the ended lifecycle stands
    document.carryReconciled(1, () => "edition", 2);
    expect(document.reconciled).toEqual({ id: "edition", lifecycle: 2 });
  });

  it("round-trips the mirror with its extra document fields", async () => {
    const { document, storage } = fixture();
    document.replace({ entries: [entry("a")], extras: { extra: true } });
    await document.saveMirror("account");
    const restored = fixture();
    await restored.storage.setItem(
      communityListMirrorKey("account"),
      (await storage.getItem(communityListMirrorKey("account")))!,
    );
    await restored.document.restoreMirror("account");
    expect(restored.document.entries.map((e) => e.community_id)).toEqual(["a"]);
    expect(restored.document.extras.extra).toBe(true);
  });
});
