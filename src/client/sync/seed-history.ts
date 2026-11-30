// CORD-02 §8 / CORD-06 §§2–3: recover readable segments without changing the accepted enrollment.
import type { Subscription } from "rxjs";
import type { NostrEvent } from "applesauce-core/helpers/event";
import { type HistoryCheckpoints, historyReadScope } from "./history-checkpoints.ts";
import type { ConcordKeys } from "../../helpers/keys.ts";
import { canonicalJson, mergeCommunities } from "../../helpers/community-list.ts";
import { foldControl, isDissolution } from "../../helpers/control.ts";
import {
  deriveChannelKeys,
  deriveConcordKeys,
  type PlaneInfo,
  readChannelRekey,
  readRekey,
} from "../../helpers/keys.ts";
import {
  channelRotationAuthority,
  channelRotationVac,
  refoundAuthority,
  vacVerifier,
} from "../../helpers/permissions.ts";
import { type ChannelMetadata, type DecodedEvent, type HeldRootEntry, type JoinMaterial, PERM } from "../../types.ts";
import { foldAt } from "../runtime/clock.ts";
import type { NormalizedConcordStorage } from "../storage/key-value/storage.ts";
import type { EpochWalkInputs, SyncRead } from "./context.ts";
import { archiveMaterial } from "./historical.ts";
import { historicalSigner, sameHistoryPair } from "./history-proof.ts";
import { MAX_CONTROL_PROOF_BYTES, MAX_CURRENT_EVIDENCE } from "./epoch-selection.ts";
import { streamAuthorIngress } from "./sync-stream.ts";

const MAX_SEGMENTS = 64;

interface Segment {
  material: JoinMaterial;
  control: Map<string, DecodedEvent>;
  rekeys: Map<string, DecodedEvent>;
  revision: number;
  running?: Promise<void>;
  pending: boolean;
  stopped: boolean;
  parent?: Segment;
  retiredAt?: number;
  sources: Set<string>;
}

/** Isolated historical capabilities; none of these callbacks may install current authority. */
export interface SeedHistoryOptions {
  seed?: JoinMaterial;
  mode: "background" | "off";
  current(): JoinMaterial;
  transport: SyncRead;
  identity: Pick<EpochWalkInputs, "signer" | "self" | "now">;
  storage?: { store: NormalizedConcordStorage; key: string };
  changed(): void;
  log?(message: string): void;
  checkpoints?: (info: PlaneInfo) => HistoryCheckpoints;
  replay?: (
    keys: ConcordKeys,
    author: string,
    signal: AbortSignal,
  ) => Promise<readonly { wrap: NostrEvent; decoded: DecodedEvent }[] | undefined>;
  retain?: (keys: ConcordKeys, info: PlaneInfo, wrap: NostrEvent) => Promise<void>;
}

/**
 * Incremental, bounded history recovery. Each held segment can progress independently of missing epochs,
 * current readiness and other relays. Removal ends only a historical continuation, never the live membership.
 */
export class SeedHistory {
  readonly #options: SeedHistoryOptions;
  readonly #scope = new AbortController();
  readonly #segments = new Map<string, Segment>();
  readonly #work = new Set<Promise<unknown>>();
  readonly #subscriptions = new Set<Subscription>();
  readonly #channels = new Map<string, ChannelMetadata[]>();
  #started = false;
  #write?: Promise<void>;
  #dirty = false;
  #restoring = false;
  #sourceCount = 0;
  #evidenceRows = 0;
  #evidenceBytes = 0;
  #relays?: string;
  #networkScope = new AbortController();

  constructor(options: SeedHistoryOptions) {
    this.#options = options;
  }

  /** Retry each recovered segment without forgetting its locally reconstructed capabilities. */
  retry(): void {
    this.#options.mode = "background";
    this.#sourceCount = 0;
    for (const segment of this.#segments.values()) {
      segment.sources.clear();
      const keys = deriveConcordKeys(segment.material, []);
      this.#read(segment, [keys.control.pk, keys.nextBaseRekey.key.pk, keys.dissolved.pk], keys.planes);
    }
    this.start();
  }

  #id(material: JoinMaterial): string {
    return canonicalJson([material.root_epoch, material.community_root, material.control_pk]);
  }

  #eligible(material: JoinMaterial): boolean {
    const current = this.#options.current();
    return material.community_id === current.community_id && material.owner === current.owner &&
      material.owner_salt === current.owner_salt && Number.isSafeInteger(material.root_epoch) &&
      material.root_epoch >= 0 && material.root_epoch < current.root_epoch;
  }

  /** Start independently of the accepted-current authority read; repeated calls admit newly held archives. */
  start(): void {
    if (this.#scope.signal.aborted) return;
    const relays = canonicalJson([...new Set(this.#options.transport.relays)].sort());
    if (this.#relays !== undefined && this.#relays !== relays && this.#options.mode !== "off") {
      this.#networkScope.abort();
      this.#networkScope = new AbortController();
      this.#sourceCount = 0;
      for (const segment of this.#segments.values()) {
        segment.sources.clear();
        const keys = deriveConcordKeys(segment.material, []);
        this.#read(segment, [keys.control.pk, keys.nextBaseRekey.key.pk, keys.dissolved.pk], keys.planes);
        this.#schedule(segment);
      }
    }
    this.#relays = relays;
    if (!this.#started) this.#restoring = !!this.#options.storage;
    if (this.#options.seed) this.#add(this.#options.seed);
    if (this.#options.seed) {
      const current = this.#options.current();
      for (const held of current.held_roots ?? []) {
        if (held.candidate_id === undefined) this.#add(archiveMaterial(current, held));
      }
    }
    if (this.#started) return;
    this.#started = true;
    const storage = this.#options.storage;
    if (storage) {
      this.#hold(
        (async () => {
          const value = await storage.store.getItem(storage.key);
          if (!value || this.#scope.signal.aborted) return;
          const cache = JSON.parse(value);
          // The seed binds the cache to this history enrollment, not merely the community id.
          if (cache.seed !== this.#anchor() || !Array.isArray(cache.materials)) return;
          for (const entry of cache.materials.slice(0, MAX_SEGMENTS)) {
            this.#add(entry.material, undefined, entry.retiredAt);
          }
          for (const entry of cache.materials.slice(0, MAX_SEGMENTS)) {
            const segment = this.#segments.get(this.#id(entry.material));
            const parent = this.#segments.get(entry.parent);
            if (segment && parent && parent.material.root_epoch < segment.material.root_epoch) segment.parent = parent;
          }
        })().catch(() => this.#options.log?.("Historical key cache unavailable")).finally(() => {
          this.#restoring = false;
          this.#save();
        }),
      );
    }
  }

  /** An earlier same-community seed can arrive from another device after startup. */
  restoreSeed(seed: JoinMaterial): void {
    if (!this.#eligible(seed)) return;
    if (
      this.#options.seed && (seed.root_epoch > this.#options.seed.root_epoch ||
        canonicalJson(seed) === canonicalJson(this.#options.seed))
    ) return;
    this.#options.seed = structuredClone(seed);
    if (this.#started) this.start();
  }

  #anchor(): string {
    const seed = this.#options.seed ?? this.#options.current();
    return this.#id(seed);
  }

  #hold(work: Promise<unknown>): void {
    this.#work.add(work);
    void work.finally(() => this.#work.delete(work));
  }

  #add(input: JoinMaterial, parent?: Segment, retiredAt?: number): void {
    if (!input || this.#scope.signal.aborted || !this.#eligible(input)) return;
    const id = this.#id(input);
    const existing = this.#segments.get(id);
    if (existing) {
      try {
        deriveConcordKeys(input, []);
        const entry = (material: JoinMaterial) => ({
          community_id: material.community_id,
          current: material,
          seed: material,
          added_at: 0,
        });
        const channels = mergeCommunities([entry(existing.material)], [entry(input)])[0].current.channels;
        const changed = canonicalJson(channels) !== canonicalJson(existing.material.channels);
        const cutoff = existing.retiredAt === undefined && Number.isSafeInteger(retiredAt) && retiredAt! >= 0;
        if (parent && !existing.parent) existing.parent = parent;
        if (changed || cutoff) {
          existing.material = { ...existing.material, channels };
          if (cutoff) existing.retiredAt = retiredAt;
          existing.revision++;
          this.#save();
          if (this.#options.mode !== "off") this.#schedule(existing);
          else this.#options.changed();
        }
      } catch { /* A malformed cached capability cannot replace an already held snapshot. */ }
      return;
    }
    if (this.#segments.size >= MAX_SEGMENTS) {
      this.#options.log?.("Historical segment budget exhausted");
      return;
    }
    try {
      // Do not borrow a later enrollment's private keys, authority floors or predecessor links.
      const material = structuredClone({ ...input, held_roots: [] });
      const keys = deriveConcordKeys(material, []);
      const segment: Segment = {
        material,
        control: new Map(),
        rekeys: new Map(),
        revision: 0,
        pending: false,
        stopped: false,
        parent,
        retiredAt: Number.isSafeInteger(retiredAt) && retiredAt! >= 0 ? retiredAt : undefined,
        sources: new Set(),
      };
      this.#segments.set(id, segment);
      if (this.#options.mode === "off") {
        this.#options.changed();
        return;
      }
      this.#options.transport.signers.register([
        keys.nextBaseRekey.key,
        keys.dissolved,
        ...(keys.control.signing ? [keys.control.signing] : []),
      ]);
      this.#read(segment, [keys.control.pk, keys.nextBaseRekey.key.pk, keys.dissolved.pk], keys.planes);
      this.#schedule(segment);
      this.#save();
    } catch {
      this.#options.log?.("Historical capability unavailable");
    }
  }

  #read(segment: Segment, authors: string[], planes: ReadonlyMap<string, PlaneInfo>): void {
    if (authors.length > 1) {
      for (const author of authors) this.#read(segment, [author], planes);
      return;
    }
    const needed = authors.filter((author) => !segment.sources.has(author));
    if (!needed.length || this.#scope.signal.aborted) return;
    if (this.#sourceCount + needed.length > 256) {
      this.#options.log?.("Historical source budget exhausted");
      return;
    }
    this.#sourceCount += needed.length;
    for (const author of needed) segment.sources.add(author);
    const signal = AbortSignal.any([this.#scope.signal, this.#networkScope.signal, this.#options.transport.signal]);
    const keys = deriveConcordKeys(segment.material, []);
    const info = planes.get(needed[0])!;
    const process = async (info: PlaneInfo, event: DecodedEvent, wrap?: NostrEvent) => {
      if (signal.aborted || segment.stopped) return;
      if (wrap && this.#options.retain) await this.#options.retain(keys, info, wrap);
      if (signal.aborted) return;
      if (info.type === "dissolved") {
        if (isDissolution(event.rumor, segment.material)) {
          for (const candidate of this.#segments.values()) {
            for (let ancestor: Segment | undefined = candidate; ancestor; ancestor = ancestor.parent) {
              if (ancestor === segment) candidate.stopped = true;
            }
          }
        }
      } else {
        const rows = info.type === "control" ? segment.control : segment.rekeys;
        if (!rows.has(event.wrapId)) {
          const bytes = JSON.stringify(event).length * 3;
          if (this.#evidenceRows >= MAX_CURRENT_EVIDENCE || this.#evidenceBytes + bytes > MAX_CONTROL_PROOF_BYTES) {
            segment.stopped = true;
            throw new Error("Historical segment evidence budget exceeded");
          }
          this.#evidenceRows++;
          this.#evidenceBytes += bytes;
          rows.set(event.wrapId, event);
          segment.revision++;
          this.#schedule(segment);
        }
      }
    };
    const run = (readSignal: AbortSignal) => {
      const stream = streamAuthorIngress(
        {
          ...this.#options.transport,
          signal: readSignal,
          route: async (info, event, report, wrap) => {
            await process(info, event, wrap);
            report?.("retained");
          },
        },
        needed,
        planes,
        {
          requireAcknowledgment: true,
          proof: { select: () => true, maxScannedPerRelay: MAX_CURRENT_EVIDENCE, replay: true },
        },
        "incoming",
      );
      const sub = stream.events$.subscribe();
      this.#subscriptions.add(sub);
      return stream.settled
        .finally(() => {
          sub.unsubscribe();
          this.#subscriptions.delete(sub);
        });
    };
    this.#hold(
      (async () => {
        const local = await this.#options.replay?.(keys, needed[0], signal);
        for (const row of local ?? []) await process(info, row.decoded);
        signal.throwIfAborted();
        // A failed local reconstruction must never make a saved receipt suppress acquisition.
        const checkpoints = local && this.#options.retain ? this.#options.checkpoints?.(info) : undefined;
        if (checkpoints) await checkpoints.run(`seed:${historyReadScope(needed[0], info)}`, signal, run);
        else await run(signal);
      })().catch(() => this.#options.log?.("Historical segment coverage incomplete")),
    );
  }

  #schedule(segment: Segment): void {
    segment.pending = true;
    if (segment.running || this.#scope.signal.aborted || segment.stopped) return;
    segment.running = (async () => {
      while (segment.pending && !this.#scope.signal.aborted && !segment.stopped) {
        segment.pending = false;
        const revision = segment.revision;
        const material = segment.material;
        const prior: DecodedEvent[] = [];
        for (let ancestor = segment.parent; ancestor; ancestor = ancestor.parent) {
          prior.push(...ancestor.control.values());
        }
        const state = foldControl(
          [...prior, ...segment.control.values()],
          material,
          undefined,
          foldAt(this.#options.identity.now),
        );
        const keys = deriveConcordKeys(material, state.channels);
        this.#channels.set(this.#id(material), state.channels);
        for (const channel of material.channels) {
          const privateKeys = deriveChannelKeys(material, channel);
          this.#options.transport.signers.register([
            privateKeys.current,
            ...privateKeys.held.map(({ key }) => key),
            ...privateKeys.nextRekey.map(({ key }) => key),
          ]);
          this.#read(segment, privateKeys.nextRekey.map(({ key }) => key.pk), privateKeys.planes);
        }
        this.#options.changed();
        if (!this.#options.identity.signer.nip44) continue;
        const signer = historicalSigner(this.#options.identity.signer, this.#scope.signal);
        for (const channel of material.channels) {
          const next = await readChannelRekey(
            channel,
            segment.rekeys.values(),
            channelRotationAuthority(state),
            this.#options.identity.self,
            signer,
            channelRotationAuthority(state, this.#options.identity.self),
            channelRotationVac(state),
          );
          if (this.#scope.signal.aborted || segment.stopped || revision !== segment.revision) break;
          if (next.kind === "adopt") {
            segment.material = {
              ...segment.material,
              channels: segment.material.channels.map((held) => held.id === channel.id ? next.next : held),
            };
            segment.revision++;
            segment.pending = true;
            this.#save();
            break;
          }
        }
        if (revision !== segment.revision) continue;
        const outcome = await readRekey(
          keys,
          segment.rekeys.values(),
          refoundAuthority(state),
          this.#options.identity.self,
          signer,
          state.channels,
          refoundAuthority(state, PERM.BAN, this.#options.identity.self),
          vacVerifier(state, PERM.BAN),
          undefined,
          state,
        );
        if (this.#scope.signal.aborted || segment.stopped || revision !== segment.revision) continue;
        // A missing recipient or unavailable delivery never revokes the independently accepted current epoch.
        if (outcome.kind === "adopt") {
          const retired = outcome.next.material.held_roots?.find((root) =>
            root.epoch === material.root_epoch && root.key === material.community_root &&
            root.control_pk === material.control_pk
          )?.retired_at;
          if (retired !== undefined && segment.retiredAt !== retired) {
            segment.retiredAt = retired;
            this.#save();
            this.#options.changed();
          }
          this.#add(outcome.next.material, segment);
        }
        for (const child of this.#segments.values()) {
          if (child.parent === segment) {
            child.revision++;
            this.#schedule(child);
          }
        }
      }
    })().catch(() => {
      segment.pending = false;
      this.#options.log?.("Historical continuation unavailable");
    }).finally(() => {
      segment.running = undefined;
      if (segment.pending) this.#schedule(segment);
    });
    this.#hold(segment.running);
  }

  /** Held read roots only; these do not prove continuity to the accepted current enrollment. */
  materials(): JoinMaterial[] {
    return [...this.#segments.values()].map(({ material }) => material);
  }

  /** Historical read capabilities and their verified retirement bounds, without claimed live ancestry. */
  roots(): HeldRootEntry[] {
    return [...this.#segments.values()].map(({ material, retiredAt }) => ({
      epoch: material.root_epoch,
      key: material.community_root,
      control_pk: material.control_pk,
      control_root: material.control_root,
      ...(retiredAt !== undefined ? { retired_at: retiredAt } : {}),
    }));
  }

  /** Exact archived message routes, independent of current metadata hydration. */
  planes(): Map<string, PlaneInfo> {
    const planes = new Map<string, PlaneInfo>();
    for (const segment of this.#segments.values()) {
      if (sameHistoryPair(segment.material, this.#options.current())) continue;
      const keys = deriveConcordKeys(segment.material, this.#channels.get(this.#id(segment.material)) ?? []);
      this.#options.transport.signers.register([...keys.channels.values()]);
      for (const [author, info] of keys.planes) {
        if (info.type === "channel") {
          planes.set(
            author,
            info.privateChannel || segment.retiredAt === undefined ? info : { ...info, retiredAt: segment.retiredAt },
          );
        }
      }
      for (const channel of segment.material.channels) {
        const privateKeys = deriveChannelKeys(segment.material, channel);
        this.#options.transport.signers.register([privateKeys.current, ...privateKeys.held.map(({ key }) => key)]);
        for (const [author, info] of privateKeys.planes) {
          if (info.type === "channel") planes.set(author, info);
        }
      }
    }
    return planes;
  }

  #save(): void {
    const storage = this.#options.storage;
    if (!storage || this.#scope.signal.aborted || this.#restoring || this.#options.mode === "off") return;
    this.#dirty = true;
    if (this.#write) return;
    this.#write = Promise.resolve().then(async () => {
      while (this.#dirty && !this.#scope.signal.aborted) {
        this.#dirty = false;
        await storage.store.setItem(
          storage.key,
          JSON.stringify({
            seed: this.#anchor(),
            materials: [...this.#segments.values()].map(({ material, retiredAt, parent }) => ({
              material,
              retiredAt,
              parent: parent ? this.#id(parent.material) : undefined,
            })),
          }),
        );
      }
    }).catch(() => this.#options.log?.("Historical key cache write failed")).finally(() => {
      this.#write = undefined;
      if (this.#dirty) this.#save();
    });
    this.#hold(this.#write);
  }

  /** Stop transport and discard late signer results. */
  dispose(): void {
    this.#scope.abort();
    for (const sub of this.#subscriptions) sub.unsubscribe();
    this.#subscriptions.clear();
  }

  /** Drain all admitted reads and cache writes before storage cleanup. */
  async drain(): Promise<void> {
    while (this.#work.size) await Promise.allSettled([...this.#work]);
  }
}
