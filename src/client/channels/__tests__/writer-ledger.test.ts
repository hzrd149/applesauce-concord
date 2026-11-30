import { expect } from "@std/expect";
import { it } from "@std/testing/bdd";
import { defer, EMPTY, of } from "rxjs";
import { valueStream } from "@/client/runtime/value-stream.ts";
import { WriterLedger } from "@/client/channels/writer-ledger.ts";
import { channelId, neverExpected, writerFixture } from "./writer-fixture.ts";

async function fixture() {
  let rolloverEntered!: () => void;
  const rolloverWait = new Promise<void>((resolve) => rolloverEntered = resolve);
  // The rollover's coordinate watch is the only subscriber to material.
  const f = await writerFixture((material) =>
    valueStream(
      () => material,
      defer(() => {
        rolloverEntered();
        return of(material);
      }),
    )
  );
  const ledger = new WriterLedger({
    runtime: f.runtime,
    keys: () => f.keys,
    membership: f.membership,
    changes$: EMPTY,
    work: f.work,
    snapshots: f.snapshots,
    reread: { reread: neverExpected },
    editions: { publishEdition: neverExpected },
    outbox: {
      signer: f.signer,
      publisher: { sendUnchanged: neverExpected },
      signers: { register: neverExpected },
      relays: () => [],
      echo: neverExpected,
    },
    partition: (name) => f.store.partition(name),
  });
  f.work.own(ledger);
  return { ...f, ledger, rolloverWait };
}

it("writer rollover waits for the successor member proof and cancels without signing on teardown", async () => {
  const f = await fixture();
  try {
    const rollover = f.ledger.finishRootWriter(channelId, () => {});
    await f.rolloverWait;
    f.work.dispose();
    await expect(rollover).rejects.toThrow("authority was cancelled");
  } finally {
    await f.close();
  }
});
