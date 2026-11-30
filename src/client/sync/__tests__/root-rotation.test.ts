import { expect } from "@std/expect";
import { rotationReads } from "@/client/__tests__/test-utils.ts";
import { it } from "@std/testing/bdd";
import { EventStore, logger } from "applesauce-core";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { RelayPool } from "applesauce-relay";
import { type ISigner, PrivateKeySigner } from "applesauce-signers";
import { EMPTY, firstValueFrom, from, Observable, Subject, timeout } from "rxjs";
import { createLegacyCommunity, historicalBaseRotation } from "@/helpers/__tests__/test-utils.ts";
import { foldControl } from "@/helpers/control.ts";
import { deriveConcordKeys, rollForward } from "@/helpers/keys.ts";
import { parseRekeyResult, type RekeyBlob, rekeyLocator, ROOT_SCOPE_HEX } from "@/helpers/rekey.ts";
import { giftWrap } from "@/operations/gift-wrap.ts";
import { includeRekeyChunk } from "@/operations/rekey.ts";
import type { DecodedEvent, JoinMaterial } from "@/types.ts";
import { MaterialLedger } from "@/client/runtime/material-ledger.ts";
import { StreamSigners } from "@/client/runtime/auth.ts";
import { decodeReceivedWrap } from "@/client/sync/receive.ts";
import { RootRotation, rootRotationInputs, type RootRotationView } from "@/client/sync/root-rotation.ts";

function gate() {
  let release!: () => void;
  const done = new Promise<void>((resolve) => release = resolve);
  return { done, release };
}

async function fixture() {
  const owner = new PrivateKeySigner(new Uint8Array(32).fill(4));
  const reader = new PrivateKeySigner(new Uint8Array(32).fill(5));
  const self = await reader.getPublicKey();
  const ownerPk = await owner.getPublicKey();
  const { material } = await createLegacyCommunity({ ownerPubkey: ownerPk, name: "root rotation engine", relays: [] });
  const keys = deriveConcordKeys(material, []);
  const plane = keys.planes.get(keys.nextBaseRekey.key.pk)!;
  const rotation = async (value: number, recipients = [self]): Promise<DecodedEvent> => {
    const plan = await historicalBaseRotation(keys, owner, {
      self: ownerPk,
      recipients,
      heads: [],
      channels: [],
      newRoot: new Uint8Array(32).fill(value),
    });
    return decodeReceivedWrap(plan.rekeyWraps[0], plane)!;
  };
  return { material, keys, rotation, self, reader, owner, plane };
}

it("does not reread or redecrypt an unchanged predecessor on repeated history progress", async () => {
  const { keys, rotation, self, reader, owner } = await fixture();
  const candidate = await rotation(0x55);
  // The held epoch-1 root wins over this genuine, decryptable epoch-0 predecessor's higher sibling.
  const held = rollForward(keys, new Uint8Array(32).fill(0x11), 1, await owner.getPublicKey(), []);
  const view: RootRotationView = {
    keys: held,
    state: foldControl([], held.material),
    live: true,
    pending: false,
    predecessors: new Set([keys.nextBaseRekey.key.pk]),
  };
  const state$ = new Subject<void>();
  const historyChanges$ = new Subject<void>();
  const rootProofChanges$ = new Subject<"installed" | "invalidated" | "capability-changed" | "retry-ready">();
  const controlEvidence$ = new Subject<void>();
  const authoritative$ = new Subject<boolean>();
  const envelopeChanges$ = new Subject<{ partition: string; evidenceChanged: boolean }>();
  const routedRekeys$ = new Subject<{ wrapAuthor?: string }>();
  const until$ = new Subject<void>();
  const counts = { reads: 0, decrypts: 0, commits: 0, retains: 0 };
  const engine = new RootRotation({
    ...rotationReads(() => view),
    ...rootRotationInputs({
      state$,
      historyChanges$,
      rootProofChanges$,
      controlEvidence$,
      authoritative$,
      envelopeChanges$,
      routedRekeys$,
      until$,
      active: () => true,
      live: () => true,
      hydrated: () => true,
      predecessors: () => view.predecessors,
    }),
    readEvidence: (source) => {
      counts.reads++;
      return source.material.root_epoch === 0 ? [candidate] : [];
    },
    admittedEvidence: (source) => source.material.root_epoch === 0 ? [candidate] : [],
    controlEvidence: () => [],
    signer: {
      getPublicKey: () => reader.getPublicKey(),
      signEvent: () => {
        throw new Error("No signing permitted in the rotation regression");
      },
      nip44: {
        encrypt: () => {
          throw new Error("No encryption permitted in the rotation regression");
        },
        decrypt: (author, cipher) => {
          counts.decrypts++;
          return reader.nip44!.decrypt(author, cipher);
        },
      },
    },
    self,
    predecessorReadable: (author) => view.predecessors.has(author),
    stageSibling: () => {
      throw new Error("A higher sibling must not be staged");
    },
    commit: () => {
      counts.commits++;
      return Promise.resolve(false);
    },
    retain: () => {
      counts.retains++;
      return Promise.resolve(true);
    },
    removed: () => {
      throw new Error("The held successor is positive evidence, not removal");
    },
    adopted: () => {
      throw new Error("A higher sibling must not be adopted");
    },
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    state$.next();
    await engine.drain();
    const settled = { ...counts };
    expect(settled.reads).toBeGreaterThan(0);
    expect(settled.decrypts).toBeGreaterThan(0);
    expect(settled.commits).toBe(0);
    // Each round is a different settled task, not a same-turn burst that coalescing already handles.
    for (let round = 0; round < 4; round++) {
      historyChanges$.next();
      state$.next();
      await engine.drain();
    }
    expect(counts, `Unchanged progress repeated actual rotation work; baseline=${JSON.stringify(settled)}`)
      .toEqual(settled);
    for (const reason of ["installed", "invalidated", "capability-changed", "retry-ready"] as const) {
      const previous = { ...counts };
      rootProofChanges$.next(reason);
      await engine.drain();
      expect(counts.reads).toBe(previous.reads + 2);
      expect(counts.decrypts).toBe(previous.decrypts + 1);
    }
  } finally {
    engine.dispose();
    until$.next();
    for (
      const source of [
        state$,
        historyChanges$,
        rootProofChanges$,
        controlEvidence$,
        authoritative$,
        envelopeChanges$,
        routedRekeys$,
        until$,
      ]
    ) source.complete();
    await engine.drain();
  }
});

it("retries a signer refusal on explicit notify without retrying it on unchanged history progress", async () => {
  const { material, keys, rotation, self, reader } = await fixture();
  const candidate = await rotation(0x33);
  const view: RootRotationView = {
    keys,
    state: foldControl([], material),
    live: true,
    pending: false,
    predecessors: new Set(),
  };
  const historyChanges$ = new Subject<void>();
  const state$ = new Subject<void>();
  const until$ = new Subject<void>();
  const unused$ = new Subject<never>();
  let refused = true;
  let decrypts = 0;
  let commits = 0;
  const engine = new RootRotation({
    ...rotationReads(() => view),
    ...rootRotationInputs({
      state$,
      historyChanges$,
      envelopeChanges$: unused$,
      routedRekeys$: unused$,
      controlEvidence$: unused$,
      authoritative$: unused$,
      until$,
      active: () => true,
      live: () => true,
      hydrated: () => true,
      predecessors: () => view.predecessors,
    }),
    readEvidence: () => [candidate],
    admittedEvidence: () => [candidate],
    controlEvidence: () => [],
    signer: {
      getPublicKey: () => reader.getPublicKey(),
      signEvent: () => {
        throw new Error("No signing");
      },
      nip44: {
        encrypt: () => {
          throw new Error("No encryption");
        },
        decrypt: (author, cipher) => {
          decrypts++;
          if (refused) return Promise.reject(new Error("Signer temporarily refused"));
          return reader.nip44!.decrypt(author, cipher);
        },
      },
    },
    self,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: async (_next, _initial, proof) => {
      expect(await proof!.preflight!()).toBe(true);
      expect(proof!.current!()).toBe(true);
      commits++;
      return true;
    },
    retain: () => Promise.resolve(true),
    removed: () => {
      throw new Error("Refusal cannot establish removal");
    },
    adopted: () => {},
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    state$.next();
    await engine.drain();
    expect(decrypts).toBe(1);
    expect(commits).toBe(0);
    for (let round = 0; round < 3; round++) {
      historyChanges$.next();
      await engine.drain();
    }
    expect(decrypts).toBe(1);
    refused = false;
    engine.notify();
    await engine.drain();
    expect(decrypts).toBeGreaterThan(1);
    expect(commits).toBe(1);
  } finally {
    engine.dispose();
    until$.next();
    for (const source of [state$, historyChanges$, until$, unused$]) source.complete();
    await engine.drain();
  }
});

it("cancels a bounded durable proof read on disposal without publishing or removing", async () => {
  const { material, keys, self, reader } = await fixture();
  const reading = gate();
  let cancelled = false;
  let proposed = false;
  const engine = new RootRotation({
    ...rotationReads(() => ({
      keys,
      state: foldControl([], material),
      live: true,
      pending: false,
      predecessors: new Set(),
    })),
    maxEvidenceRecords: 2,
    readEvidence: (_keys, limit, signal) => {
      expect(limit).toBe(3); // One sentinel beyond the accepted record budget.
      return new Promise<DecodedEvent[]>((_resolve, reject) => {
        signal.addEventListener("abort", () => {
          cancelled = true;
          reject(signal.reason);
        }, { once: true });
        reading.release();
      });
    },
    admittedEvidence: () => [],
    controlEvidence: () => [],
    signer: reader,
    self,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: () => {
      proposed = true;
      return Promise.resolve(false);
    },
    retain: () => Promise.resolve(false),
    removed: () => {
      proposed = true;
    },
    adopted: () => {
      proposed = true;
    },
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    engine.notify();
    expect(await Promise.race([reading.done.then(() => true), engine.drain().then(() => false)])).toBe(true);
    engine.dispose();
    await engine.drain();
    expect(cancelled).toBe(true);
    expect(proposed).toBe(false);
  } finally {
    engine.dispose();
    await engine.drain();
  }
});

it("restores a saved root when lower signed evidence arrives mid-save, then adopts only the fresh proof", async () => {
  const { material, keys, rotation, self, reader } = await fixture();
  const high = await rotation(0x55);
  // Explicitly distinguish independent signed generations even on a coarse clock.
  await new Promise<void>((resolve) => setTimeout(resolve, 2));
  const low = await rotation(0x44);
  const saving = gate();
  const release = gate();
  const saved: string[] = [];
  let records = [high];
  let adopted = 0;
  let view: RootRotationView = {
    keys,
    state: foldControl([], material),
    live: true,
    pending: false,
    predecessors: new Set(),
  };
  const ledger = new MaterialLedger(material, {
    save: async (next, context) => {
      saved.push(next.community_root);
      if (saved.length === 1 && context.phase === "save") {
        saving.release();
        await release.done;
      }
    },
    install: ({ material: next }) => {
      view = { ...view, keys: deriveConcordKeys(next, []), state: foldControl([], next) };
    },
  });
  const engine = new RootRotation({
    ...rotationReads(() => view),
    readEvidence: () => records,
    admittedEvidence: () => records,
    controlEvidence: () => [],
    self,
    signer: reader,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: async (next, initial, proof) => {
      if (proof?.preflight && !await proof.preflight()) return false;
      const result = await ledger.propose({
        initial,
        validate: () => proof?.current?.() !== false,
        reconcile: () => ({ material: next.material }),
      });
      return result.kind === "installed";
    },
    retain: () => Promise.resolve(false),
    removed: () => {
      throw new Error("unexpected removal");
    },
    adopted: () => adopted++,
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    engine.notify();
    // A failed fold must fail the test rather than silently waiting for the save.
    expect(await Promise.race([saving.done.then(() => true), engine.drain().then(() => false)])).toBe(true);
    records = [high, low];
    engine.notify();
    release.release();
    await engine.drain();
    expect(saved).toEqual(["55".repeat(32), material.community_root, "44".repeat(32)]);
    expect(ledger.current.material.community_root).toBe("44".repeat(32));
    expect(adopted).toBe(1);
  } finally {
    release.release();
    engine.dispose();
    ledger.dispose();
    await engine.drain();
  }
});

it("coalesces ordinary membership emissions and cancels a staged adoption on disposal", async () => {
  const { material, keys, rotation, self, reader } = await fixture();
  const expected = await rotation(0x33);
  const committing = gate();
  const release = gate();
  const changes = new Subject<JoinMaterial>();
  let reads = 0;
  let validated = true;
  let adopted = 0;
  let view: RootRotationView = {
    keys,
    state: foldControl([], material),
    live: true,
    pending: false,
    predecessors: new Set(),
  };
  const engine = new RootRotation({
    ...rotationReads(() => view),
    changes$: changes,
    readEvidence: () => {
      reads++;
      return [expected];
    },
    admittedEvidence: () => [expected],
    controlEvidence: () => [],
    signer: reader,
    self,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: async (_next, _initial, proof) => {
      if (proof?.preflight && !await proof.preflight()) return false;
      committing.release();
      await release.done;
      validated = proof?.current?.() !== false;
      return validated;
    },
    retain: () => Promise.resolve(false),
    removed: () => {},
    adopted: () => adopted++,
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    changes.next(material);
    expect(await Promise.race([committing.done.then(() => true), engine.drain().then(() => false)])).toBe(true);
    const before = reads;
    for (let i = 0; i < 50; i++) {
      view = { ...view, state: { ...foldControl([], material), members: new Set([`${i}`]) } };
      changes.next(material);
    }
    engine.dispose();
    release.release();
    await engine.drain();
    expect(reads).toBe(before);
    expect(validated).toBe(false);
    expect(adopted).toBe(0);
  } finally {
    release.release();
    engine.dispose();
    await engine.drain();
  }
});

it("does not rerun root selection when a durable fold rebuilds equivalent Control authority", async () => {
  const { material, keys, self, reader } = await fixture();
  const changes = new Subject<void>();
  let view: RootRotationView = {
    keys,
    state: foldControl([], material),
    live: true,
    pending: false,
    predecessors: new Set(),
  };
  let reads = 0;
  const engine = new RootRotation({
    ...rotationReads(() => view),
    changes$: changes,
    readEvidence: () => {
      reads++;
      return [];
    },
    admittedEvidence: () => [],
    controlEvidence: () => [],
    self,
    signer: reader,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: () => Promise.resolve(false),
    retain: () => Promise.resolve(false),
    removed: () => {},
    adopted: () => {},
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    changes.next();
    await engine.drain();
    expect(reads).toBe(1);
    view = { ...view, state: foldControl([], material) };
    changes.next();
    await engine.drain();
    expect(reads).toBe(1);
    view = { ...view, state: { ...view.state, banlist: new Set([self]) } };
    changes.next();
    await engine.drain();
    expect(reads).toBe(2);
  } finally {
    engine.dispose();
    await engine.drain();
  }
});

it("stops observing a stalled signer when exact predecessor evidence changes", async () => {
  const { material, keys, rotation, self, reader } = await fixture();
  const obsolete = await rotation(0x55);
  const replacement = await rotation(0x44);
  const parsed = parseRekeyResult(obsolete);
  if (parsed.kind !== "parsed") throw new Error("fixture must have a valid rekey");
  const locator = rekeyLocator(material.owner, self, ROOT_SCOPE_HEX, parsed.value.newEpoch);
  const stalled = parsed.value.blobs.find((blob) => blob.locator === locator)!.wrapped;
  const waiting = gate();
  const signer: ISigner = {
    getPublicKey: () => reader.getPublicKey(),
    signEvent: (event) => reader.signEvent(event),
    nip44: {
      encrypt: (peer, text) => reader.nip44.encrypt(peer, text),
      decrypt: (peer, ciphertext) => {
        if (ciphertext !== stalled) return reader.nip44.decrypt(peer, ciphertext);
        waiting.release();
        return new Promise<never>(() => {}); // Cannot cancel the underlying signer operation.
      },
    },
  };
  let records = [obsolete];
  let view: RootRotationView = {
    keys,
    state: foldControl([], material),
    live: true,
    pending: false,
    predecessors: new Set(),
  };
  const adopted = new Subject<string>();
  const engine = new RootRotation({
    ...rotationReads(() => view),
    readEvidence: () => records,
    admittedEvidence: () => records,
    controlEvidence: () => [],
    self,
    signer,
    signerTimeoutMs: 15_000,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: async (next, _initial, proof) => {
      if (proof?.preflight && !await proof.preflight()) return false;
      if (proof?.current?.() === false) return false;
      view = { ...view, keys: next, state: foldControl([], next.material) };
      return true;
    },
    retain: () => Promise.resolve(false),
    removed: () => {},
    adopted: () => adopted.next(view.keys.material.community_root),
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    engine.notify();
    expect(await Promise.race([waiting.done.then(() => true), engine.drain().then(() => false)])).toBe(true);
    const result = firstValueFrom(adopted.pipe(timeout(1000)));
    records = [replacement];
    engine.notify();
    expect(await result).toBe("44".repeat(32));
  } finally {
    engine.dispose();
    await engine.drain();
  }
});

it("streams a recovered recipient chunk into selection before a silent relay settles", async () => {
  const { material, keys, rotation, self, reader, owner, plane } = await fixture();
  const complete = await rotation(0x33);
  const parsed = parseRekeyResult(complete);
  if (parsed.kind !== "parsed") throw new Error("fixture must have a valid rekey");
  const { newEpoch, prevCommit, prevEpoch, blobs, ms } = parsed.value;
  const rekey = keys.nextBaseRekey.key;
  const make = async (index: number, blobs: RekeyBlob[]) =>
    await giftWrap(rekey.sk, rekey.convKey, owner)(
      await includeRekeyChunk({ scope: { kind: "root" }, prevEpoch, newEpoch, prevCommit }, blobs, index, 2, ms)({
        kind: 3303,
        created_at: 0,
        content: "",
        tags: [],
      }),
    );
  const first = await make(1, []);
  const second = await make(2, blobs);
  const records = [decodeReceivedWrap(first, plane)!];
  const cache = new EventStore();
  const sawSlow = gate();
  let silent = 0;
  let delivered = false;
  const pool = {
    relay: (url: string) => ({
      url,
      request: () => {
        if (url.includes("silent")) {
          return new Observable<NostrEvent>(() => {
            silent++;
            sawSlow.release();
            return () => silent--;
          });
        }
        if (delivered) return EMPTY;
        delivered = true;
        return from([second]);
      },
    }),
  } as unknown as RelayPool;
  const signers = new StreamSigners();
  let view: RootRotationView = {
    keys,
    state: foldControl([], material),
    live: true,
    pending: false,
    predecessors: new Set(),
  };
  const adopted = new Subject<string>();
  const engine = new RootRotation({
    ...rotationReads(() => view),
    readEvidence: () => records,
    admittedEvidence: () => records,
    controlEvidence: () => [],
    self,
    signer: reader,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: async (next, _initial, proof) => {
      if (proof?.preflight && !await proof.preflight()) return false;
      if (proof?.current?.() === false) return false;
      view = { ...view, keys: next, state: foldControl([], next.material) };
      return true;
    },
    retain: () => Promise.resolve(false),
    removed: () => {
      throw new Error("a partial chunk cannot cause removal");
    },
    adopted: () => adopted.next(view.keys.material.community_root),
    recovery: () => ({
      context: {
        eventStore: cache,
        pool,
        self,
        signer: reader,
        signers,
        logger: logger.extend("root-recovery"),
        decodeLogger: logger.extend("root-recovery:decode"),
        signal: new AbortController().signal,
        relays: ["wss://healthy.test/", "wss://silent.test/"],
        route: (_info, event, report) => {
          report?.("retained");
          records.push(event);
        },
      },
      authors: [rekey.pk],
      planes: keys.planes,
    }),
    onFailure: (cause) => {
      throw cause;
    },
  });
  try {
    const result = firstValueFrom(adopted.pipe(timeout(1500)));
    engine.notify();
    expect(await result).toBe("33".repeat(32));
    await sawSlow.done;
    expect(silent).toBe(1);
  } finally {
    engine.dispose();
    await engine.drain();
    cache.dispose();
    expect(silent).toBe(0);
  }
});

it("does not decide removal or adoption from an over-budget predecessor source", async () => {
  const { material, keys, rotation, self, reader, owner } = await fixture();
  const excluding = await rotation(0x33, [await owner.getPublicKey()]);
  const retaining = await rotation(0x44);
  const view: RootRotationView = {
    keys,
    state: foldControl([], material),
    live: true,
    pending: false,
    predecessors: new Set(),
  };
  const failures: unknown[] = [];
  let removed = false;
  let commit = false;
  const engine = new RootRotation({
    ...rotationReads(() => view),
    readEvidence: (_keys, limit) => {
      expect(limit).toBe(2);
      return [excluding, retaining]; // Exact-source bounded read returned its sentinel.
    },
    admittedEvidence: () => [excluding],
    controlEvidence: () => [],
    self,
    signer: reader,
    maxEvidenceRecords: 1,
    predecessorReadable: () => false,
    stageSibling: () => undefined,
    commit: () => Promise.resolve(commit = true),
    retain: () => Promise.resolve(false),
    removed: () => {
      removed = true;
    },
    adopted: () => {},
    onFailure: (cause) => failures.push(cause),
  });
  try {
    engine.notify();
    await engine.drain();
    expect(await engine.removeIfCurrent(keys, material)).toBe(false);
    expect(removed || commit).toBe(false);
    expect(failures.map(String)).toEqual([
      "Error: Root rekey evidence budget exceeded",
      "Error: Root rekey evidence budget exceeded",
    ]);
  } finally {
    engine.dispose();
    await engine.drain();
  }
});
