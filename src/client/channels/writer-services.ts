import type { ISigner } from "applesauce-signers";
import { merge } from "rxjs";
import type { ValueStream } from "../runtime/value-stream.ts";
import { pick } from "../runtime/pick.ts";
import type { AccountCleanupCoordinator } from "../storage/cleanup-coordinator.ts";
import type { ConcordEnvelopePartition } from "../storage/envelopes/store.ts";
import type { ConcordPlaneSyncCoverage } from "../../types.ts";
import {
  WriterEvidenceReread,
  type WriterRereadIngress,
  type WriterRereadSource,
} from "../sync/writer-evidence-reread.ts";
import { openChannelAccess } from "./access-delivery.ts";
import { ChannelAccessIngest } from "./channel-access-ingest.ts";
import type { PrivateChannelHost } from "./private-channel-host.ts";
import { WriterBackstopService, type WriterBackstopServiceOptions } from "./writer-backstop-service.ts";
import type { WriterContext } from "./writer-context.ts";
import { WriterDeliveryService, type WriterDeliveryServiceOptions } from "./writer-delivery-service.ts";
import { WriterLedger, type WriterLedgerOptions } from "./writer-ledger.ts";
import { ChannelAccessEvidence, channelAccessPlane, WriterSnapshots } from "./writer-snapshot.ts";
import { WriterWriteRoute, type WriterWriteRouteOptions } from "./writer-write-route.ts";

/** What the community writer services read beyond their shared {@link WriterContext}. */
export interface WriterServicesOptions {
  /** Opens Access deliveries and bootstrap blobs. */
  readonly signer: ISigner;
  /** Per-author current-lane sync coverage. */
  readonly coverage: ValueStream<ReadonlyMap<string, ConcordPlaneSyncCoverage>>;
  /** The private engines writers adopt keys into, read posts from and route private writes through. */
  readonly privateChannels: Pick<
    PrivateChannelHost,
    "get" | "fenced" | "adoptDeliveredKey" | "assertPrivateWrite" | "status$"
  >;
  /** Account cleanup: blocks a channel's writers while it runs, and fences writes. */
  readonly cleanup: AccountCleanupCoordinator;
  /** Where evidence rereads are scheduled and read from. */
  readonly source: WriterRereadSource;
  /** The community's plane ingress rereads hand retained arrivals to. */
  readonly ingress: WriterRereadIngress;
  /** Opens a retained partition. */
  partition(name: string): Promise<ConcordEnvelopePartition>;
  /** The Control edition writer the writer ledger publishes through. */
  readonly editions: WriterLedgerOptions["editions"];
  /** Rotates a channel when delivery must replace its read key. */
  readonly channelAdministration: WriterDeliveryServiceOptions["channelAdministration"];
  /** Proves a retained self-delete for a public write route. */
  readonly selfDeleteProof: WriterWriteRouteOptions["selfDeleteProof"];
  /** The backstop's durable attempt storage and error sink. */
  readonly backstop: WriterBackstopServiceOptions["backstop"];
}

/** The assembled writer services, each already owned by the shared {@link WriterContext.work}. */
export interface WriterServices {
  readonly ingest: ChannelAccessIngest;
  readonly ledger: WriterLedger;
  readonly delivery: WriterDeliveryService;
  readonly writeRoute: WriterWriteRoute;
  readonly backstop: WriterBackstopService;
}

/**
 * Build the community writer services over one shared context, handing each exactly the fields its options declare,
 * and register their teardown with the shared work in the order the writers always tore down: delivery, ledger
 * effects, then the backstop.
 *
 * @param writer The context the writer services share.
 * @param options The ports beyond that context.
 * @returns The assembled services.
 */
export function buildWriterServices(writer: WriterContext, options: WriterServicesOptions): WriterServices {
  const { runtime } = writer;
  const accessEvidence = new ChannelAccessEvidence();
  const { privateChannels, cleanup } = options;
  const channels = {
    get: (id: string) => privateChannels.get(id),
    fenced: (id: string) => privateChannels.fenced(id) || cleanup.blocked(runtime.material.value.community_id, id),
  };
  const snapshots = new WriterSnapshots({
    ...pick(writer, ["runtime", "keys", "membership", "work", "policy", "capabilities"]),
    coverage: options.coverage,
    evidence: accessEvidence,
    privateChannels,
  });
  const ingest = new ChannelAccessIngest({
    ...pick(writer, ["runtime", "work", "policy", "capabilities", "channelAccess", "history", "log"]),
    signer: options.signer,
    snapshots,
    evidence: accessEvidence,
    channels: { ...channels, adoptDeliveredKey: (key, branch) => privateChannels.adoptDeliveredKey(key, branch) },
    accessPartition: () => options.partition("access"),
  });
  const reread = new WriterEvidenceReread({
    ...pick(writer, ["runtime", "work", "keys", "changes$", "waitForAuthorityView"]),
    source: options.source,
    ingress: options.ingress,
    evidence: {
      planes: () => ingest.rolesV2Planes(),
      open: (wrap, channelId) => openChannelAccess(wrap, channelAccessPlane(runtime.material.value, channelId)),
      record: (opened) => accessEvidence.record(opened.accessAddress, opened.delivery),
      snapshot: (id) => snapshots.writerBackstopSnapshot(id, true),
    },
  });
  const ledger = new WriterLedger({
    ...pick(writer, ["runtime", "keys", "membership", "changes$", "work", "outbox"]),
    snapshots,
    reread,
    editions: options.editions,
    partition: (name) => options.partition(name),
  });
  const delivery = new WriterDeliveryService({
    ...pick(writer, ["runtime", "waitForAuthorityView", "work", "policy", "capabilities", "outbox", "log"]),
    snapshots,
    ingest,
    ledger,
    channelAdministration: options.channelAdministration,
    changes$: writer.changes$,
  });
  const writeRoute = new WriterWriteRoute({
    ...pick(writer, ["runtime", "keys", "work", "policy", "capabilities", "channelAccess", "history", "membership"]),
    delivery,
    channels: { ...channels, assertPrivateWrite: (id) => privateChannels.assertPrivateWrite(id) },
    cleanup,
    selfDeleteProof: options.selfDeleteProof,
    changes$: merge(writer.changes$, writer.capabilities.changes$, writer.membership.view$, privateChannels.status$),
  });
  const backstop = new WriterBackstopService({
    ...pick(writer, ["runtime", "policy"]),
    snapshots,
    reread,
    delivery,
    ledger,
    events: { adopted$: ingest.adopted$, removed$: writer.capabilities.removed$ },
    backstop: options.backstop,
  });
  writer.work.own(delivery);
  writer.work.own(ledger);
  writer.work.own(backstop);
  return { ingest, ledger, delivery, writeRoute, backstop };
}
