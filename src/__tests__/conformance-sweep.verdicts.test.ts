// The tracked, reproducible REL-01 verdict table (D-04). Each entry records that a guard mutation made a ledger row's own
// cited test fail, with the digest of the mutation that did it, so anyone can re-check the proof from a clone. Entries
// are produced by the sweep runner's `--verdicts` mode after a confirmed sweep (see conformance-sweep.ts) and pasted
// into `CONFORMANCE_VERDICTS`. `exempt-approved` is allowed only for a row the user explicitly approved, relayed by the
// orchestrator and recorded in `MUTATION_EXEMPTIONS`; it is a recorded deviation from ROADMAP SC3, never a default.
// Per-group completeness tests are added by the plans that prove each group (A3-offline: plan 06-06; A3-recovery: plan 06-08; A5: plan 06-10; A4: plan 06-11; A8: plan 06-12; A9: plan 06-14).
// The all-group completeness test and the re-proof of verdicts whose cited tests changed after their sweep: plan 06-15.
// A verdict whose recorded failing testcase is no longer one of its row's cited tests is reported as stale (06-REVIEW
// WR-03); an edit inside a still-cited test's body is not detected here, so re-sweep the rows that cite an edited test.
// That staleness check compares names only (iteration-2 IN-01): a verdict records no file, so a citation moved to a test
// or describe of the same name in another file still passes. Recording the file soundly would mean re-sweeping every
// kill, because the results files keep no testcase file and filling it in from today's ledger would only restate the
// current citations. No recorded `failing` name matches citations in two files today; when re-pointing a citation to a
// same-named test in another file, re-sweep that row.
// Client subsystem relocation (fab3524): digests were migrated after checking all 307 mutation definitions against
// fab3524^, allowing only the moved file paths and three barrel-import paths to differ. Test bodies and mutation
// behavior are unchanged; `sweptAt` and `failing` retain the original sweep evidence, not a claim of a new sweep.
// Ingress move (991283d): the four verdicts on mutations of `client/sync/ingress.ts` were re-swept at that commit
// and killed again; only the mutated file path changed.
// Envelope-store cutover: refreshed entries tagged with the 58320c9, 221e3bc or 98f43c1 bases are from isolated
// working-tree snapshots.
// Each cited test passed the typed baseline and failed with an assertion in two typed mutant runs.

/// <reference lib="deno.ns" />
// Test-only: see conformance-ledger.test.ts for why this guard opts into the Deno namespace.

import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";

import { CONFORMANCE_LEDGER, type LedgerEntry } from "./conformance-ledger.ts";
import {
  GUARD_MUTATIONS,
  type GuardMutation,
  MUTATION_EXEMPTIONS,
  mutationDigest,
  type MutationExemption,
  SWEEP_GROUPS,
  type SweepGroup,
  sweepGroupOf,
} from "./conformance-mutations.ts";
import { failingIsCited } from "./conformance-sweep.ts";

/** One recorded sweep verdict. */
interface RecordedVerdict {
  /** Ledger row id. */
  row: string;
  /** `killed`: a mutation made one of the row's own cited tests fail. `exempt-approved`: the user approved an exemption. */
  verdict: "killed" | "exempt-approved";
  /** Id of the mutation that killed the row. */
  mutation?: string;
  /** `mutationDigest` of that mutation when it was swept. */
  digest?: string;
  /** The failing testcase, `<describe> > <it>`. */
  failing?: string;
  /** The 40-character base commit id when measured; working-tree measurements are identified beside their entry. */
  sweptAt: string;
}

const SUPPLEMENTAL_VERDICTS: readonly RecordedVerdict[] = [
  {
    row: "EXP-01.every-folded-channel",
    verdict: "killed",
    mutation: "exp-purge-opened-stores-only",
    digest: "f6fc0e4c1f45026494c87b5e76c16204d08bde2812d383d1c0922315e5e33221",
    failing:
      "community envelope expiry (CORD-08 §§2–3) > purge sweeps a persistent channel store never opened this session",
    sweptAt: "15eda3b1af708cee18dbc2737021206dcf70c1f8",
  },
  {
    row: "EXP-01.private-and-held-epochs",
    verdict: "killed",
    mutation: "exp-purge-held-epochs-missed",
    digest: "5a0a40c6d8f074ec44b681df2ff0cb54a826ba8316aa68674c01e1263ae024bf",
    failing:
      "community envelope expiry (CORD-08 §§2–3) > purge removes expired wraps under an older private epoch after a restart (D-02, D-18)",
    sweptAt: "f9c5bb7e4d03bb7ef465afb499739c2200db6e77",
  },
];

const CONFORMANCE_VERDICTS: readonly RecordedVerdict[] = [
  // The envelope and media cleanup witnesses both failed after suppressing the two erasure sites.
  {
    row: "EXP-01.private-leave-erasure",
    verdict: "killed",
    mutation: "private-leave-persistence-retained",
    digest: "da2a096df18b5e44528dba046928fedc35cef162ff0810e793c54e89d79d086a",
    failing:
      "community envelope expiry (CORD-08 §§2–3) > private channel leave erases its database and later purges do not reopen it",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  {
    row: "LIST-01.dirty-reflects-relay-copy",
    verdict: "killed",
    mutation: "list-dirty-flag-not-cleared",
    digest: "daca150d073d758a16946729e56b3ff1d13e3b3ed61bb07b35a8e6856482115c",
    failing:
      "Community List lane regressions (D-31, REVIEW-FOCUSED-2) > communityListDirty$ returns to false after a held save across three fragments is released",
    sweptAt: "ad692710e8a3ff8d3ccdeca755dffa064f072299",
  },
  {
    row: "LIST-01.held-write-release",
    verdict: "killed",
    mutation: "list-held-write-release-paths",
    digest: "27151dd796aa750042bed1f8e314fc0b9c2d8d89292ec472c24a4e706bfbd1da",
    failing:
      "Community List pending-write retry (LIST-01, D-15, D-24, D-26) > a pending write is released automatically once a relay completes the read",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-01.motions-in-call-order",
    verdict: "killed",
    mutation: "list-motions-not-in-call-order",
    digest: "925ceef51e13c387bf2d9f1aa1149af2beff6727d0d0a952695ecd81e809eddd",
    failing:
      "Resumable joins (D-34) > a join called while a leave is publishing, the newest prompt answered first: the motions and the list take effect in call order and agree (D-34, 01-REVIEW-GAPS-3 CR-02)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-01.no-local-only-fragment",
    verdict: "killed",
    mutation: "list-read-complete-always",
    digest: "31682fb5c9667df470b5fd5b4809be8ffa7bcf554f9c49c33031dec41c7f3709",
    failing:
      "Community List offline-write gate (LIST-01, LIST-02) > a client restarted offline never publishes a fresh fragment 0 over a fragmented vault",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-01.no-stranded-held-write",
    verdict: "killed",
    mutation: "list-lane-retired-save-dropped",
    digest: "1d2d5fc79ea9df9aa46fcef493eee172599e8502e51561dc57b577304c92f7fd",
    failing:
      "Community List gap regressions (01-REVIEW-GAPS) > a save retired by another device's fragment is retried, so the held join is published while relays answer (WR-01)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-01.publish-needs-current-evidence",
    verdict: "killed",
    mutation: "list-publish-evidence-recheck-skipped",
    digest: "312e455a504ff590251b5b99f428d131fbb80371d39c097f60b523bd3bf91c9b",
    failing:
      "completed-read gate (D-15, D-23) > a write whose read evidence is withdrawn while it signs publishes nothing (D-31)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-01.restart-safe-pending",
    verdict: "killed",
    mutation: "list-held-write-release-paths",
    digest: "27151dd796aa750042bed1f8e314fc0b9c2d8d89292ec472c24a4e706bfbd1da",
    failing:
      "Community List offline-write gate (LIST-01, LIST-02) > a pending write survives a process restart and is published once by the next client",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-01.resumable-join",
    verdict: "killed",
    mutation: "list-join-save-skipped-after-failed-publish",
    digest: "58a21afdb9fa2fececf21feb552540bdc6d3cceffb330f153f18d7b89f7de1fe",
    failing:
      "Resumable joins (D-34) > a join rejected after it recorded the membership keeps it saved, and a retried join publishes exactly one Join and resolves (D-34, model seed 40)",
    sweptAt: "609d35641267a661546bc5b187488c39608ec121",
  },
  {
    row: "LIST-01.save-view-current",
    verdict: "killed",
    mutation: "list-lane-retired-save-dropped",
    digest: "1d2d5fc79ea9df9aa46fcef493eee172599e8502e51561dc57b577304c92f7fd",
    failing:
      "Community List gap regressions (01-REVIEW-GAPS) > a save retired by another device's fragment is retried, so the held join is published while relays answer (WR-01)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-01.single-lane",
    verdict: "killed",
    mutation: "list-lane-serial-tail",
    digest: "464654bb4bff212ea49a49199663ffc8a2fa2b4753fa53a49e0155a99e59055b",
    failing:
      "Community List lane regressions (D-31, REVIEW-FOCUSED-2) > a membership change made while start()'s read is still open waits for that read instead of superseding it (IN-01)",
    sweptAt: "609d35641267a661546bc5b187488c39608ec121",
  },
  {
    row: "LIST-02.newest-seen-governs",
    verdict: "killed",
    mutation: "list-sign-timestamp-not-above-winner",
    digest: "b640b2600d46df4562dfbcd11401906da80341d23fa3f2f892eb82309fac537c",
    failing: "fragment state and publication > timestamps every coordinate strictly above the known winner",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-02.no-demotion-under-interleaving",
    verdict: "killed",
    mutation: "list-lane-stored-view-not-checked",
    digest: "fca2c9db835db46fbdf7b32b4f2c5135b5636df7933897115b1a9d443af206fa",
    failing:
      "Community List gap regressions (01-REVIEW-GAPS) > a save queued behind a parked unlock ingests the fragment that arrived while it waited and holds instead of publishing frags: 1 over frags: 2 (CR-01)",
    sweptAt: "609d35641267a661546bc5b187488c39608ec121",
  },
  {
    row: "LIST-02.sync-api-needs-open-lane",
    verdict: "killed",
    mutation: "list-sync-view-runs-without-lane",
    digest: "d32a38cdebe08882cc130b3a4465301b4bd0594fa958ee3de33075f64c64f6bd",
    failing:
      "Community List sync API on the lane (D-35) > client.communityListSync.write() called on a stopped client rejects with ConcordClientNotStartedError and never publishes after a restart (D-30, D-35, 01-REVIEW-GAPS-3 CR-01)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-02.sync-api-on-lane",
    verdict: "killed",
    mutation: "list-sync-view-bypasses-lane",
    digest: "4d6ede72ad6ecd9b097c641c8303d031ad2fe49ca295ffa3ff4097c51f914af3",
    failing:
      "Community List sync API on the lane (D-35) > client.communityListSync.repack() queued behind a parked lane step ingests the arrived fragment first and never erases its membership (D-35, 01-REVIEW-GAPS-2 CR-03)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-03.persist-verified-winners",
    verdict: "killed",
    mutation: "list-persist-skipped",
    digest: "97191e688275638dfc10f4d4fa4edcf92790f774e19834ff58f795095bd4825a",
    failing:
      "fragment persistence seam (LIST-03) > every new winner is handed to persist as signed events with the advisory count (D-01)",
    sweptAt: "22d112afc3d86d000e2a7ab1caa2be73a60879b4",
  },
  {
    row: "LIST-03.restore-before-relay",
    verdict: "killed",
    mutation: "list-restore-skipped-at-start",
    digest: "127a272b43ca7b149c59980aebf8726605a8bf44def66bbc94afdc10f46dc881",
    failing:
      "Community List restart recovery (LIST-03) > a restarted client restores its stored fragments before any relay answers and unlocks them on request (LIST-03)",
    sweptAt: "609d35641267a661546bc5b187488c39608ec121",
  },
  {
    row: "LIST-03.restore-verified",
    verdict: "killed",
    mutation: "list-restore-skips-authentication",
    digest: "7540b784887d7ec69e442d1be257f17679c008e12d2249495a74ed277018008c",
    failing:
      "fragment persistence seam (LIST-03) > restore() drops forged, foreign, wrong-kind and non-canonical events and reports one fragment-restore diagnostic (D-03)",
    sweptAt: "609d35641267a661546bc5b187488c39608ec121",
  },
  {
    row: "LIST-03.restored-not-evidence",
    verdict: "killed",
    mutation: "list-restore-counts-as-read-evidence",
    digest: "104c92c0c7add387129e29bc1355f811365f7139f6339d44d3cba3992adda46f",
    failing:
      "fragment persistence seam (LIST-03) > restore() keeps stored winners locked and never counts them as read evidence (D-04)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-03.unlock-retained",
    verdict: "killed",
    mutation: "list-locked-never-reported",
    digest: "6f0ac76eb7cf252dcfd80173d8915fbec37d8f109dc82ec27ce43108e3ffdced",
    failing:
      "fragment persistence seam (LIST-03) > a restored fragment decrypts on an explicit receive and a newer relay copy replaces it (D-04)",
    sweptAt: "024cf60f5b1277f69a47e7154a09b9d1d9949440",
  },
  {
    row: "LIST-04.baseline-recheck",
    verdict: "killed",
    mutation: "list-repack-baseline-recheck-skipped",
    digest: "40375738dd5ad266f4179de472a57d66b52b382dcbc9beb92309a27f9f481c26",
    failing: "retires a staged repack when another device adds content between phases",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "LIST-04.dormant-merged",
    verdict: "killed",
    mutation: "list-repack-drops-dormant-content",
    digest: "5b8e07b260a44299b331ed77246e5645b395737c1c05c0f749467902ae02c87f",
    failing:
      "fragment state and publication > a repack plan includes dormant memberships and empties every non-empty dormant index (D-20)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-04.never-infer-missing",
    verdict: "killed",
    mutation: "list-repack-ignores-incomplete",
    digest: "774191b484725b72788cdb65a6f12d34fb0c4d07fdfc9077c589795445362379",
    failing:
      "repack restart prefixes (LIST-04, D-17, D-20) > missing declared indexes keep a List partial and a repack is refused (D-05)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-04.prefix-complete",
    verdict: "killed",
    mutation: "list-repack-staging-raises-count",
    digest: "817edb85ef08a67cd4c0220edb9625767e2da28d75b30bec1f1983519b935228",
    failing:
      "repack restart prefixes (LIST-04, D-17, D-20) > every acknowledged prefix of a repack is a complete List that keeps every membership, key and tombstone (D-17)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-04.repair-converges",
    verdict: "killed",
    mutation: "list-repack-cleanup-skipped",
    digest: "a6cf64f70d1fc93e7643394cb5259d781cb9f90dfc520add663dc275747dc627",
    failing:
      "repack restart prefixes (LIST-04, D-17, D-20) > a repair repack from every acknowledged prefix converges to a clean List with no dormant content or duplicates (LIST-04)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-05.cancel-across-lifecycles",
    verdict: "killed",
    mutation: "list-publish-assert-current-skipped",
    digest: "9e9de4a0f5840071d796d2940a94e561745320d08f24499f3fb46cf65d0cf156",
    failing:
      "fragment persistence seam (LIST-03) > a write refused while it waits on persist publishes nothing more (CR-01, D-30)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "LIST-05.durable-before-publish",
    verdict: "killed",
    mutation: "list-repack-durable-wait-skipped",
    digest: "29df478159b37316691ab2eb8b3600364abbc701b74003bdb9d847948d276882",
    failing:
      "repack restart prefixes (LIST-04, D-17, D-20) > a repack prompts the signer for nothing when the fragment record cannot be stored (D-08)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-05.repair-consent",
    verdict: "killed",
    mutation: "list-repair-without-consent",
    digest: "10204dc88f9baec3f2a95d6fc2b0676af63fde5bc2d798dcb6884363e5bbf1bd",
    failing:
      "Community List repair duty (LIST-05, D-07, D-19) > with autoRepair off, residue is reported once per held state and an explicit save arms the repair (D-19)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-05.single-repair-owner",
    verdict: "killed",
    mutation: "list-repair-rearmed-by-automatic-trigger",
    digest: "f94cd369138d29ce3e69697168c5e849b91a6744dd06165e69e5c0d8f421f7b2",
    failing:
      "Community List repair duty (LIST-05, D-07, D-19) > a repair is never re-armed by its own publications and stays quiet once its budget is spent (LIST-05)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "LIST-06.no-fragment-fields-above-zero",
    verdict: "killed",
    mutation: "list-scoped-write-keeps-fields-above-zero",
    digest: "48508207d3c163b4275c4ad38f8db3778096fe5031c6372c4124262c0e838e77",
    failing:
      "fragment-level extension placement (LIST-06) > a scoped write to fragment 1 drops fragment-level fields that fragment 0 already carries (D-09)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "LIST-06.stranded-to-zero",
    verdict: "killed",
    mutation: "list-stranded-extension-keys-hidden",
    digest: "0e4d9b57a03f8c438e1952d3e85eac74a1a95537d6b37656e5b79b1c5b0aa1cc",
    failing:
      "fragment-level extension placement (LIST-06) > a scoped write to fragment 1 writes fragment 0 first with stranded fields, then fragment 1 without them (D-18)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "LIST-06.unknown-fields-survive",
    verdict: "killed",
    mutation: "list-wire-fragment-extras-dropped",
    digest: "f5f51f8becefa4c07ba2b547370607ed8b96c51992821f84fef4b997d488bd2c",
    failing:
      "unknown fields survive every write (LIST-06, D-11) > a scoped write keeps every entry, snapshot, tombstone and channel-entry unknown field byte for byte (D-11)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-07.legacy-read-only",
    verdict: "killed",
    mutation: "list-legacy-import-skipped",
    digest: "e35d01d06b41cedeb169494d0626ba2958311082836f2d4838bb28c71baab832",
    failing:
      "legacy Community List surfaces (D-14, D-15) > a legacy kind-13302 list is still read and imported through communityList$ (D-15)",
    sweptAt: "ad692710e8a3ff8d3ccdeca755dffa064f072299",
  },
  {
    row: "LIST-07.memberships-api",
    verdict: "killed",
    mutation: "list-memberships-runtime-export",
    digest: "2f21f03f279f4763248f3db46a91d17f55ed6ceed738cf0cfe5bd1ab3841e87a",
    failing: "concord exports > client barrel exposes the ConcordMemberships type for memberships$ (D-13)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "LIST-08.no-lost-keys",
    verdict: "killed",
    mutation: "list-repack-staging-raises-count",
    digest: "817edb85ef08a67cd4c0220edb9625767e2da28d75b30bec1f1983519b935228",
    failing:
      "repack restart prefixes (LIST-04, D-17, D-20) > every acknowledged prefix of a repack is a complete List that keeps every membership, key and tombstone (D-17)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-08.no-overwritten-unread",
    verdict: "killed",
    mutation: "list-assert-readable-disabled",
    digest: "9430923832524f6f926c6a35f000a97c8d9c06859376284d1c2d8c0f0ccf62a0",
    failing:
      "repack restart prefixes (LIST-04, D-17, D-20) > a locked dormant copy blocks a repack and nothing is published (D-05)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "LIST-08.no-revived-tombstones",
    verdict: "killed",
    mutation: "list-repack-drops-tombstones",
    digest: "c6d49113acd83fb4be22413ebcb01deef2a215953cdc9c87689834dede19d53a",
    failing:
      "fragment state and publication > a dormant membership never revives a community tombstoned in range (D-20)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "LIST-08.no-wedged-cleanup",
    verdict: "killed",
    mutation: "list-repack-cleanup-skipped",
    digest: "a6cf64f70d1fc93e7643394cb5259d781cb9f90dfc520add663dc275747dc627",
    failing:
      "repack restart prefixes (LIST-04, D-17, D-20) > a repack empties a non-empty dormant fragment beyond its staging range (LIST-08)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-base64url-named-fields",
    verdict: "killed",
    mutation: "list-wire-keys-not-reencoded",
    digest: "9326b40f5db12e7ab22c58dc781d79a9e99a304a3b8206187a426f2ed4985c3d",
    failing:
      "CORD-02 §8 fragment wire boundary > uses base64url, inherits identity, elides equal seeds and preserves staff roots",
    sweptAt: "c2c797361a74417ade3208b9d2c47bc2fe8b90f6",
  },
  {
    row: "REL-01.list-count-governs-newest-larger-wins",
    verdict: "killed",
    mutation: "list-count-ties-resolve-smaller",
    digest: "f698a5c3945ec1ff74de49755a376f07ddaf0af2c51879950ecba6c1fbd434ad",
    failing: "fragment state and publication > tracks mixed-age completeness and resolves count ties upward",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-event-ceiling",
    verdict: "killed",
    mutation: "list-event-overflow-ignored",
    digest: "f4521bcc60ba92d613c7d5c3da3a83e8547464ebf0d2261b3dfe24a23d2de2c3",
    failing:
      "Community List event ceiling (CORD-02 §8) > a join that would push a nearly full fragment past 65,536 bytes starts a new fragment and every published event stays within the ceiling (CORD-02 §8)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "REL-01.list-liveness-newest-wins",
    verdict: "killed",
    mutation: "list-tombstone-keeps-older-removal",
    digest: "814bd001c10264fa8c7c6cc002ee329edaa4d491eb107f1b3be1e95098ed9e16",
    failing: "community-list CRDT > tombstone merge keeps the newest removal",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-lowering-empties-dropped",
    verdict: "killed",
    mutation: "list-repack-cleanup-skipped",
    digest: "a6cf64f70d1fc93e7643394cb5259d781cb9f90dfc520add663dc275747dc627",
    failing: "fragment state and publication > empties dropped coordinates and carries extensions on fragment zero",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-no-shed-for-ceiling",
    verdict: "killed",
    mutation: "list-repack-sheds-unknown-fields",
    digest: "c5f8b1b3beb50b474fdc397a17eef957b57f50d2f86fd21cd0652f8540253747",
    failing:
      "Community List event ceiling (CORD-02 §8) > starting a new fragment to fit the ceiling keeps every unknown field instead of shedding it (CORD-02 §8)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-scoped-write-one-fragment",
    verdict: "killed",
    mutation: "list-scoped-write-needs-complete-list",
    digest: "cb0d95c50e2f37631698c5ba11700fdafbecedf0d94bf147610f742ff8624d73",
    failing:
      "fragment state and publication > allows scoped writes during incomplete reads and keeps remote memberships",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-seed-absent-when-equal",
    verdict: "killed",
    mutation: "list-wire-seed-always-written",
    digest: "ed9f21490b8a3af1940f3b3de9cf0119388827892b3c7ffb27b81cb2aa34d959",
    failing:
      "CORD-02 §8 fragment wire boundary > uses base64url, inherits identity, elides equal seeds and preserves staff roots",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-seed-cosmetics-from-current",
    verdict: "killed",
    mutation: "list-wire-seed-name-not-rewritten",
    digest: "33fec524089ac5fc1f39c63d4e1c6cafca479c295ab471bc5f812f1ca7fdcad9",
    failing:
      "CORD-02 §8 fragment wire boundary > rewrites seed cosmetics and excludes local lineage without modifying recovery state",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-shrink-exempt",
    verdict: "killed",
    mutation: "list-shrink-exemption-removed",
    digest: "d1172e8ca777299f148913bd2e4a0bf79ba487a7147226c258dcc5bc0b49e2dc",
    failing:
      "Community List event ceiling (CORD-02 §8) > a write that strictly shrinks a fragment already past the ceiling is published in place, while one that grows it splits (CORD-02 §8)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "REL-01.list-snapshot-membership-subset",
    verdict: "killed",
    mutation: "list-wire-local-fields-written",
    digest: "3074b2357746785de9d6b3b5b62647ca7397794328e25c63b629c0c76e5983e6",
    failing:
      "CORD-02 §8 fragment wire boundary > rewrites seed cosmetics and excludes local lineage without modifying recovery state",
    sweptAt: "2d985abfbc40370d20ddd957ee93272fa87b50d2",
  },
  {
    row: "REL-01.list-snapshot-merge-order",
    verdict: "killed",
    mutation: "list-merge-current-keeps-lower-epoch",
    digest: "4e7bbf4c179c46af7f4ae4a525f640436a451925d14ed746fbdaa12bfcb068da",
    failing:
      "snapshot merge convergence > keeps the lower-epoch seed and the higher-epoch current in either merge order (CORD-02 §8)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-snapshot-omits-community-id",
    verdict: "killed",
    mutation: "list-wire-embedded-keeps-community-id",
    digest: "56de00bc6ed73162a75895e059c92c8770047257ccee3b54445ca7200bf1150d",
    failing:
      "CORD-02 §8 fragment wire boundary > uses base64url, inherits identity, elides equal seeds and preserves staff roots",
    sweptAt: "c2c797361a74417ade3208b9d2c47bc2fe8b90f6",
  },
  {
    row: "REL-01.list-tombstone-wins-omit-entry",
    verdict: "killed",
    mutation: "list-covered-entry-written",
    digest: "f67011e3d0178de2bc16f4676f034db9106a21803cadb88425b43a720420e624",
    failing:
      "CORD-02 §8 fragment wire boundary > omits covered entries but retains tombstones and local backfill material",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "REL-01.list-unknown-fields-codec",
    verdict: "killed",
    mutation: "list-wire-fragment-extras-dropped",
    digest: "f5f51f8becefa4c07ba2b547370607ed8b96c51992821f84fef4b997d488bd2c",
    failing:
      "unknown fields survive every write (LIST-06, D-11) > a scoped write keeps every entry, snapshot, tombstone and channel-entry unknown field byte for byte (D-11)",
    sweptAt: "6e5c400e4e45c393c826407b000f967e1a878c72",
  },
  {
    row: "DEC-01.expired-hidden-reader-side",
    verdict: "killed",
    mutation: "pin-model-no-expiry-boundary",
    digest: "b19f5bac5b48d9c9d44b613a54f0537378a4be279340603a8ac61714ec067408",
    failing:
      "ConcordPinsModel > ConcordPinsModel re-emits at the next expiry boundary and leaves no timer after unsubscribe",
    sweptAt: "0adb90c57503376efce6baf030f02db2e315fd7c",
  },
  {
    row: "DEC-01.no-publication-on-expiry",
    verdict: "killed",
    mutation: "pin-expiry-counts-as-omission",
    digest: "7584017ca0bd0c0636dca8fb0021f73989e0fa7d4c54e04c7c61d0d6ca678a29",
    failing: "PinMaintainer upkeep > expiry never schedules upkeep (D-02)",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "DEC-02.first-pin-after-proven-absence",
    verdict: "killed",
    mutation: "pin-first-write-absence-not-proved",
    digest: "84965c9f0f6b956a0828613572a434da64400428b8fcb49e370284eae5c2f696",
    failing:
      "ConcordChannel setPins bootstrap > setPins rejects with unverified-edition while live when a retained edition may still verify (D-33)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "DEC-02.setpins-head-guard",
    verdict: "killed",
    mutation: "pin-setpins-head-unguarded",
    digest: "7ed01a335e6d05cd59cd7c5c586f68811454bcce0987e0aa8d69a23d63472397",
    failing:
      "ConcordCommunity setPins bootstrap > setPins rejects with reason changed when the head moves while signing",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "PIN-01.apply-newest-edit",
    verdict: "killed",
    mutation: "pin-projection-ignores-local-edits",
    digest: "1cada84e8740ee816b78f9b2554383244e5feed46cad2ad16bc013bb4ef815d8",
    failing: "pin projection > a newer local Edit replaces the bundled text and marks the pin edited and behind",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-01.deleted-edit-ignored",
    verdict: "killed",
    mutation: "pin-edit-deletions-ignored",
    digest: "6b3ddec44cbfdc51e13f756a4012b4bcc2c3141faea1e5f44f5b886cf3a6985b",
    failing:
      "edit helpers > newestValidEdit > newestValidEdit skips an Edit its own author deleted and falls back to the next undeleted Edit (D-31)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "PIN-01.duplicate-entries-newest-bundle",
    verdict: "killed",
    mutation: "pin-edit-deletions-ignored",
    digest: "6b3ddec44cbfdc51e13f756a4012b4bcc2c3141faea1e5f44f5b886cf3a6985b",
    failing:
      "pin projection > a message listed more than once > a duplicate whose bundled Edit its author deleted never wins over an undeleted bundle (D-32)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "PIN-01.never-older-edit",
    verdict: "killed",
    mutation: "pin-edit-chooser-takes-oldest",
    digest: "b08a7ef4f0a4d70e859eace0644234f12320cd973214aef825674a961f5f486e",
    failing: "pin projection > a local Edit older than the bundled proof never replaces it",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-01.never-superseded-text",
    verdict: "killed",
    mutation: "pin-projection-shows-expired",
    digest: "4c484afe40dbb58cd42e589ec6b64dc1c757a26de7919b13d09da21332bbf848",
    failing:
      "pin projection > an expired newest Edit hides the pin by default and showExpired shows only that Edit's text (D-11)",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-02.hide-self-deleted",
    verdict: "killed",
    mutation: "pin-deletion-matches-any-author",
    digest: "f778edfe871e4a3feced923ddd99340a0079eafccd9fab8258dccadf1c47e8d6",
    failing: "pin projection > a self-deletion by the proven author hides the pin; one by another pubkey does not",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-03.no-storm",
    verdict: "killed",
    mutation: "pin-rate-limit-never-defers",
    digest: "36372d6b2cdba4a41cc0538322a84ca430daa6ceb2d310f7917dab28a8bdae6a",
    failing: "PinMaintainer upkeep > rate limiting defers upkeep and reports pin-upkeep-skipped",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-03.opt-out",
    verdict: "killed",
    mutation: "pin-upkeep-opt-out-ignored",
    digest: "67ac903a7750078e68e9ecf5813770f50cc74366afeb330973d18aab7b070865",
    failing: "pinUpkeep opt-out (D-07) > pinUpkeep false publishes no automatic Pin List edition",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "PIN-03.replay-rearms",
    verdict: "killed",
    mutation: "pin-duty-key-drops-head",
    digest: "f4fdabade343a1f5f08caf2587abaaf92b86e9e1f2548b58c9f8617ddd61b9da",
    failing:
      "PinMaintainer upkeep > a replayed head that re-seats a deleted entry re-arms and builds on the current head",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-04.coalesced",
    verdict: "killed",
    mutation: "pin-pinner-waits-witness-delay",
    digest: "d562cc35e614b93f9a185e5a20af9ef0de6867d0bdb3c733fe78214c9c6100f5",
    failing: "PinMaintainer edit-proof refresh > the pinner refreshes an edit immediately (D-08)",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-04.duplicate-entries-never-regress",
    verdict: "killed",
    mutation: "pin-collapse-last-copy-wins",
    digest: "a6fcfdac014dbaa27d56d873db77a3c666f3f80a7ae7d2f2b60864156494d0f6",
    failing:
      "planPinUpkeep duplicate entries > an omission rewrite keeps the duplicate whose bundled Edit is newest (D-32)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "PIN-04.never-bundle-deleted-edit",
    verdict: "killed",
    mutation: "pin-setpins-republishes-retracted-edit",
    digest: "4242dbf5b9b61e1506422e23a2c397e82bf5e90f42086ed212aa93edc3667a6e",
    failing:
      "ConcordCommunity setPins bootstrap > setPins drops a bundled Edit its author deleted instead of republishing it (D-31)",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "PIN-04.never-regress",
    verdict: "killed",
    mutation: "pin-refresh-regresses-to-older-edit",
    digest: "4a068c8e7032ba1b72c23a679ec1e5b0b993690554dd161d2734272fb61638d3",
    failing: "PinMaintainer edit-proof refresh > refresh never attaches an Edit older than the entry carries",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "PIN-04.no-other-form",
    verdict: "killed",
    mutation: "pin-refresh-attaches-unproven-edit",
    digest: "d49b30bb976fc03a7a62a5745b07a1c4d1e15ae595cf7d22692f36fb03fdf158",
    failing: "planPinUpkeep edit-proof refresh > a refresh replaces only the entry's edit bundle with a verified proof",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "PIN-05.seal-from-retained-wraps",
    verdict: "killed",
    mutation: "pin-edit-proof-never-built",
    digest: "181f4360d79996f6e8ff7f6468bbb53f927672ca437e90795dc5b5dbf5409dc5",
    failing:
      "ConcordCommunity pin edit refresh after restart and in private channels > after a restart streaming sync recovers Edit proofs independently of live readiness",
    sweptAt: "15eda3b1af708cee18dbc2737021206dcf70c1f8",
  },
  {
    row: "PIN-06.over-cap-terminal",
    verdict: "killed",
    mutation: "pin-rewrite-over-ceiling-published",
    digest: "87c67236dd6f68582ed311b986af52702f7bcb8f83dbfeb7be14358de51f77f6",
    failing: "PinMaintainer upkeep > a rewrite over the byte ceiling reports over-cap once and publishes nothing",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-06.unavailable-old-epoch",
    verdict: "killed",
    mutation: "pin-missing-epoch-key-reads-empty",
    digest: "e9eaef22f2ed7a14eecd6309c1ea9271e839cbb1e79999e02ebd01a8f466b9c2",
    failing:
      "ConcordCommunity pin conversion, missing keys and rekey safety > a holder lacking the old channel epoch key leaves the sealed Pin List unavailable and publishes nothing",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-07.no-mechanical-conversion",
    verdict: "killed",
    mutation: "pin-sealed-head-reformed-public",
    digest: "89e02fc58f289a606eae17622ea812289f6a53cfae79cc62c5c70331affc8509",
    failing:
      "ConcordCommunity pin conversion, missing keys and rekey safety > a private-to-public conversion never re-forms the sealed Pin List as public, even with upkeep due",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-07.no-public-reform-by-automation",
    verdict: "killed",
    mutation: "pin-sealed-head-reformed-public",
    digest: "89e02fc58f289a606eae17622ea812289f6a53cfae79cc62c5c70331affc8509",
    failing: "planPinUpkeep > planPinUpkeep never re-forms a sealed head as public on a public channel",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-07.no-write-from-unreadable-list",
    verdict: "killed",
    mutation: "pin-write-readiness-ignores-availability",
    digest: "e3ad1d6b1f337631866fb62cee5d46d820337cbd58a204abbecc4a02bb2b2bff",
    failing: "pinWriteReadiness > pinWriteReadiness refuses an unreadable head",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-07.unreadable-never-rebuilt",
    verdict: "killed",
    mutation: "pin-missing-epoch-key-reads-empty",
    digest: "e9eaef22f2ed7a14eecd6309c1ea9271e839cbb1e79999e02ebd01a8f466b9c2",
    failing:
      "ConcordCommunity pin conversion, missing keys and rekey safety > a holder lacking the old channel epoch key leaves the sealed Pin List unavailable and publishes nothing",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-08.dissolved-self-scrub-only",
    verdict: "killed",
    mutation: "pin-dissolved-self-scrub-not-retained",
    digest: "7823a5139cb6112a8c5481e8d061080fa90e980a56663dfcb61d80dd7324c219",
    failing:
      "ConcordCommunity pins after dissolution > after dissolution a self-deletion of a stored pinned message hides the pin and publishes no Pin List edition",
    sweptAt: "b1ebc9eba63d31480761a87650bc1a29b541e556",
  },
  {
    row: "PIN-08.stops-on-authority-loss",
    verdict: "killed",
    mutation: "pin-duty-eligible-ignores-write-authority",
    digest: "fcac9585fa9597effd7850871241f671ac4282bbb72f170d283329e171c132ae",
    failing: "PinMaintainer upkeep > demotion during publication aborts before the edition is published",
    sweptAt: "d161ea992e47454a728482b2ce8dd4cd50b605ba",
  },
  {
    row: "PIN-09.reactive-pins",
    verdict: "killed",
    mutation: "pin-model-ignores-edits",
    digest: "650c0a6f96669648e4fffa461efa3d88d2fe22054f3266ef515589ed52fd2ba9",
    failing: "ConcordPinsModel > ConcordPinsModel re-emits when a newer Edit arrives",
    sweptAt: "0adb90c57503376efce6baf030f02db2e315fd7c",
  },
  {
    row: "PIN-10.collision-re-heal",
    verdict: "killed",
    mutation: "pin-duty-key-drops-head",
    digest: "f4fdabade343a1f5f08caf2587abaaf92b86e9e1f2548b58c9f8617ddd61b9da",
    failing:
      "ConcordCommunity pin regressions across heads and Refoundings > an omission lost to a concurrent sibling edition is re-applied on the winning head",
    sweptAt: "c0f4bdccab421a6df22e97d89aa2505db93e4781",
  },
  {
    row: "PIN-10.deleted-channels",
    verdict: "killed",
    mutation: "pin-duty-for-deleted-channel",
    digest: "e551b44dc0d3dbfefc02c16ccab310f59fdb55ef70a79caf89724499a9c369a5",
    failing: "PinMaintainer upkeep > a channel deleted while armed is not maintained",
    sweptAt: "dc34a7f7e65a116f9848e7665eaf6c76ab9eb58d",
  },
  {
    row: "PIN-10.demotion",
    verdict: "killed",
    mutation: "pin-duty-eligible-ignores-write-authority",
    digest: "fcac9585fa9597effd7850871241f671ac4282bbb72f170d283329e171c132ae",
    failing: "PinMaintainer upkeep > demotion during publication aborts before the edition is published",
    sweptAt: "d161ea992e47454a728482b2ce8dd4cd50b605ba",
  },
  {
    row: "PIN-10.fresh-post-rotation-reader",
    verdict: "killed",
    mutation: "pin-projection-ignores-bundled-edit",
    digest: "8fb88fe703a0923e7995a4ed1fddf3167ebad815e817cf4252c85f8cf528de8b",
    failing: "pin projection > a keyless reader verifies a public pin and shows its bundled Edit as edited",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-10.post-dissolution",
    verdict: "killed",
    mutation: "pin-dissolved-self-scrub-not-retained",
    digest: "7823a5139cb6112a8c5481e8d061080fa90e980a56663dfcb61d80dd7324c219",
    failing:
      "ConcordCommunity pins after dissolution > after dissolution a self-deletion of a stored pinned message hides the pin and publishes no Pin List edition",
    sweptAt: "b1ebc9eba63d31480761a87650bc1a29b541e556",
  },
  {
    row: "PIN-10.replayed-heads",
    verdict: "killed",
    mutation: "pin-duty-key-drops-head",
    digest: "f4fdabade343a1f5f08caf2587abaaf92b86e9e1f2548b58c9f8617ddd61b9da",
    failing:
      "PinMaintainer upkeep > a replayed head that re-seats a deleted entry re-arms and builds on the current head",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "PIN-11.admin-preset-omits-pin-messages",
    verdict: "killed",
    mutation: "pin-11-admin-preset-grants-pins",
    digest: "397053bdb2e385eabde1d8a357aa1589d73ec6f92b7a85c5f0e6bda96d7ef309",
    failing: "permissions > ADMIN_PERMS deliberately omits PIN_MESSAGES (PIN-11)",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "REL-01.pin-edit-bundle-verified",
    verdict: "killed",
    mutation: "pin-proof-channel-binding-unchecked",
    digest: "9cd0f1aee19d0e747954ab109358a98bad64a021dd7f27e23bae6879ff78408d",
    failing:
      "pin verifier steps (CORD-04 §7 proof bundle) > an edit bundle is accepted only as kind 3302 by the original's author, naming the original, in this channel (CORD-04 §7)",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "REL-01.pin-invalid-entry-dropped",
    verdict: "killed",
    mutation: "pin-collapse-stops-at-invalid-entry",
    digest: "948520a3615a3e05051e6923629ffcb16b5e1928113fffed2de177bd8f0f375b",
    failing:
      "pin verifier steps (CORD-04 §7 proof bundle) > an entry failing any verifier step is invalid and dropped alone (CORD-04 §7 proof bundle)",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "REL-01.pin-violating-edition-empty-list",
    verdict: "killed",
    mutation: "pin-oversize-edition-unavailable",
    digest: "3b4124d2c5173953cade95d740691fc893b2f2aa37387d9970a6bd954f703502",
    failing:
      "ConcordCommunity Pin List limits and form (CORD-04 §7) > an over-cap Pin List edition still folds and chains but reads as an empty list (CORD-04 §7 Limits)",
    sweptAt: "dc34a7f7e65a116f9848e7665eaf6c76ab9eb58d",
  },
  {
    row: "REL-01.pin-wrap-hint-untrusted",
    verdict: "killed",
    mutation: "pin-wrap-hint-validated",
    digest: "593946eb66f4a6fd111c3b83cf4dba4d5c9cc635328458a64f999497036d2926",
    failing:
      "pin verifier steps (CORD-04 §7 proof bundle) > a wrap hint is never trusted: verification, identity and deduplication ignore it (CORD-04 §7)",
    sweptAt: "cd17076bc0818e6200e38696215648177e6e46c7",
  },
  {
    row: "REL-01.pin-writer-form-follows-channel-type",
    verdict: "killed",
    mutation: "pin-writer-ignores-channel-form",
    digest: "a28ee337eab9bf4bc660f3c046a46c6f67904a4366639e9802573a28ee08ca97",
    failing:
      "ConcordCommunity Pin List limits and form (CORD-04 §7) > setPins writes the plaintext form for a public channel and the sealed form for a private one (CORD-04 §7)",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "EXP-01.bounded-sweep",
    verdict: "killed",
    mutation: "exp-purge-wall-clock",
    digest: "5d86800517d297378cb3b0389e47ef75ad912111a0670dd397cdb938eaee3380",
    failing: "expiry reconciles its own batch deletes and keeps newer inserts outside that sweep",
    sweptAt: "f9c5bb7e4d03bb7ef465afb499739c2200db6e77",
  },
  {
    row: "EXP-02.never-displayed",
    verdict: "killed",
    mutation: "exp-window-shows-cached-expired",
    digest: "567b7f76be3507b8532e8de714c74cdcd19582fb1a69cb9a2e6994e4e528a772",
    failing: "hides an expired visible message at the exact signed boundary and refills without relay input",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  {
    row: "EXP-02.never-retained",
    verdict: "killed",
    mutation: "exp-retain-gate-removed",
    digest: "c0dc9c9f6ec868832bd488a575fa16d67bd9707987919b91f1fbc6c996a1ad44",
    failing: "retention rechecks a verified Edit's signed expiry at admission",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  {
    row: "EXP-03.bounded",
    verdict: "killed",
    mutation: "exp-schedule-never-rearms",
    digest: "90da0fefe0b76248128ce6ed52a20009fba95f4d6104602094fee17918db6d71",
    failing: "community.schedulePurge (EXP-03, D-09..D-12) > a scheduled sweep never overlaps another sweep",
    sweptAt: "5f3b586e195d3214ac176b96a71557f5a7dfe3e6",
  },
  {
    row: "EXP-03.client-fan-out",
    verdict: "killed",
    mutation: "exp-client-schedule-misses-later-joined",
    digest: "a2aa9c7488e8eaa567938833c2986ce519c43ddee694c2f7bffd7f73be92c028",
    failing:
      "client.schedulePurge (EXP-03, D-09, D-20) > client.schedulePurge reaches current and later-joined communities and survives stop and start",
    sweptAt: "ad692710e8a3ff8d3ccdeca755dffa064f072299",
  },
  {
    row: "EXP-03.opt-in-owned",
    verdict: "killed",
    mutation: "exp-schedule-default-on",
    digest: "25713355d0af0de47b5d386540aba2e409d1ebabcb7e248b1503b63d9ecef3e5",
    failing: "community.schedulePurge (EXP-03, D-09..D-12) > no purge is scheduled by default",
    sweptAt: "15eda3b1af708cee18dbc2737021206dcf70c1f8",
  },
  {
    row: "EXP-03.options-type-only",
    verdict: "killed",
    mutation: "exp-purge-options-exported-as-value",
    digest: "b9e8286ee1e478d91780162d37dc282e48e601baa2cc66abc11316124efb3327",
    failing: "concord exports > client barrel exposes the ConcordPurgeScheduleOptions type for schedulePurge (D-09)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "EXP-04.signed-tag-only",
    verdict: "killed",
    mutation: "exp-strict-tag-rule-lenient",
    digest: "1714829ae118ca10e0eb92435a876e59856419eb22e29559acc8d3977f243962",
    failing: "disappearing Chat > judges the expiration tag by the library's strict rule (D-21)",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "EXP-05.exempt-unstamped",
    verdict: "killed",
    mutation: "exp-stamp-keeps-caller-tag",
    digest: "da560990353e5ce437e0d310b62f0f8192400403c59b73d0bf812ba5741b85b0",
    failing: "disappearing Chat > stamps final Unix-second time and strips tags from exempt kinds",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "EXP-05.forged-outer-hide",
    verdict: "killed",
    mutation: "exp-community-addwrap-plain",
    digest: "d36af139967d330349e62a8c15c4e4e33ffd1c15fc9a40b41c1f379e8800b095",
    failing:
      "community envelope expiry (CORD-08 §§2–3) > a live rumor under a forged past outer tag is retained and displayed",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  {
    row: "EXP-05.forged-outer-revive",
    verdict: "killed",
    mutation: "exp-ingest-accepts-expired",
    digest: "954f5aea25fa8bde5cee66fb925c2658501098855e177dbcbf50e8c4875a4627",
    failing: "the receive boundary refuses an already-expired Chat rumor whatever its outer tag says (CORD-08 §2, §3)",
    sweptAt: "991283d76f5aedb646f9e9cbf71990a55b415974",
  },
  // Rechecked the purge guard in an isolated working-tree snapshot over this base: the unmodified test
  // passed, and applying the timer to older Chat removed the unstamped message.
  {
    row: "EXP-05.non-retroactive",
    verdict: "killed",
    mutation: "exp-purge-applies-current-timer",
    digest: "c83dd8023c10e21e1da71507b479ee8f814ee296db8ea81f38a1626b6af42221",
    failing:
      "the timer and its notices (CORD-08 §§1, 4) > timer changes are not retroactive and announce the change in the readable channel",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  {
    row: "EXP-05.stamp-durable",
    verdict: "killed",
    mutation: "exp-stamp-skipped",
    digest: "bdea5fd3053e373a6d725ce9a6524ff7c4bb3ca8d9e1a0ad2866eb43d721851c",
    failing: "copies author expiration onto the durable wrap and rechecks cached receives as time advances",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "EXP-05.tombstones",
    verdict: "killed",
    mutation: "exp-tombstones-expire",
    digest: "2b322e0348252e992b000df0d7db6f47460a82eb9482c30e3f0d49be6d07ec00",
    failing:
      "community envelope expiry (CORD-08 §§2–3) > retained deletion tombstones survive purge and hydration and a purged target is never resurrected (D-15)",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  // Both EXP-06 purge guards were rechecked separately in isolated working-tree snapshots over this base:
  // the unmodified cases passed, and each mutation failed its cited purge removal assertion.
  {
    row: "EXP-06.purge-pinned",
    verdict: "killed",
    mutation: "exp-purge-skips-chat-messages",
    digest: "8ddd796c61bd56f39406c8b2a66702db62f06bb489cc617eaf0f786d5ff491de",
    failing:
      "ConcordCommunity pins and expiration purge (EXP-06) > purge removes an expired pinned message while the pin stays hidden and no Control edition is published (EXP-06)",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  {
    row: "EXP-06.purge-wins",
    verdict: "killed",
    mutation: "exp-purge-skips-edits",
    digest: "c725c825038e8b7a849d13a4da04f0a59c548518c2198ff5dcad57a7733c0fe0",
    failing:
      "ConcordCommunity pins and expiration purge (EXP-06) > purge removes an expired newest Edit even when a pin then shows older bundled text (D-19)",
    sweptAt: "974cbdaa77f4484f9f9e766e3ecdbef6ab1f20db",
  },
  {
    row: "EXP-06.edit-proof-expiry",
    verdict: "killed",
    mutation: "exp-edit-proof-past-expiry",
    digest: "4619d2495e46684859e095985b9ab0c3e547cb3a139136481a8effc518e3d505",
    failing:
      "ConcordCommunity pins and expiration purge (EXP-06) > keeps an Edit through its last half-second and purges its proof at exact expiry (CORD-08 §3)",
    sweptAt: "974cbdaa77f4484f9f9e766e3ecdbef6ab1f20db",
  },
  {
    row: "REL-01.exp-malformed-timer-off",
    verdict: "killed",
    mutation: "exp-timer-coerced",
    digest: "16b6cd29012b9ddde5e685a110a433759388a7703a44265d2aea50646a1979a7",
    failing:
      "the timer and its notices (CORD-08 §§1, 4) > a malformed message_expiration in the folded metadata reads as off, so a send carries no expiration (CORD-08 §1)",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  {
    row: "REL-01.exp-notice-gated",
    verdict: "killed",
    mutation: "exp-notice-authority-open",
    digest: "f415e015a76705dcecd6f544de0d3814f577a47182a2fa1e00f426363909c912",
    failing:
      "the timer and its notices (CORD-08 §§1, 4) > a timer notice is displayed only when its author holds MANAGE_METADATA in the fold (CORD-08 §4)",
    sweptAt: "221e3bc5b54637d0c9365646b7b660f00216dd71",
  },
  // Confirmed A8 group sweep on the frozen migration source; existing end-to-end witnesses retained.
  {
    row: "DEC-03.send-thread-alias",
    verdict: "killed",
    mutation: "forum-send-message-thread-title-dropped",
    digest: "f06c0cf73a44cb0c12fd9a59fe07e13c3619fb9fbb60bf56f112d3cd2bc2d75a",
    failing:
      "titled forum posts (FORUM-01, FORUM-02, DEC-03) > a new forum thread publishes a titled kind 9 and never a kind 11 (DEC-03, D-02)",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "FORUM-01.subject-cap",
    verdict: "killed",
    mutation: "forum-subject-cap-unchecked",
    digest: "f0f85d4d026ce7ba496c84f36b62a08ced09c000bd3312afcdbb23b528a028a0",
    failing:
      "forum subjects (CORD-03 §3, FORUM-01, FORUM-02) > assertSubject accepts exactly 256 UTF-8 bytes and rejects 257 with a RangeError (D-03)",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "FORUM-01.subject-wire",
    verdict: "killed",
    mutation: "forum-subject-tag-omitted",
    digest: "31c3bc8419ba13592c53056cebdaa1e548263040d8217e84124d92dd8e22af46",
    failing:
      "titled forum posts (FORUM-01, FORUM-02, DEC-03) > sendMessage with a subject publishes kind 9 with one subject tag and the channel binding (CORD-03 §3)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "FORUM-02.display-truncation",
    verdict: "killed",
    mutation: "forum-overlong-subject-dropped",
    digest: "2e5fd26e0e1fea3797aba3bfdef96533b0b3e0c7b3a523c6234b33ce5733e92d",
    failing:
      "titled forum posts (FORUM-01, FORUM-02, DEC-03) > a received post with an overlong subject is kept and displays truncated on a code-point boundary (FORUM-02, D-04)",
    sweptAt: "991283d76f5aedb646f9e9cbf71990a55b415974",
  },
  {
    row: "FORUM-03.channels-reemit",
    verdict: "killed",
    mutation: "forum-channel-views-always-chat",
    digest: "06bb5b60346c0b18e63e82b86df31f8d9642e0a74c2b9d41a4563d3162b662d9",
    failing: "channel view mode (FORUM-03, D-05, D-06, D-23) > channels$ re-emits when a channel's view changes (D-06)",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "FORUM-03.create-view",
    verdict: "killed",
    mutation: "forum-create-view-validated-after-mint",
    digest: "5deec8d8c1e69712acb16d37e928b41922f2bb7b56327692e7dd7ae9c454488d",
    failing:
      "channel view mode (FORUM-03, D-05, D-06, D-23) > createChannel rejects an unknown view before minting a key",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "FORUM-03.view-preserved",
    verdict: "killed",
    mutation: "forum-fold-rejects-unknown-view",
    digest: "eafe86609af27585e6c37e6fdbf1abeece1bc5f7d09c3ee7b8bcfe33f8ccf857",
    failing:
      "channel view mode (FORUM-03, D-05, D-06, D-23) > an unknown view value presents as chat and survives deleteChannel unchanged (D-05)",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "FORUM-03.view-typed",
    verdict: "killed",
    mutation: "forum-view-unknown-presented",
    digest: "2e448a9443898fff3c4764677757db77ee886c265449a7fe3233d23432dc44cd",
    failing:
      "channel view mode (CORD-03 §2, FORUM-03) > channelViewMode presents forum only for the exact value and chat for anything else (D-05)",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "FORUM-04.receiver-ignores-k",
    verdict: "killed",
    mutation: "forum-edit-requires-k",
    digest: "5a67ff77207dc6779b096868fbdcf572a633805201c2553c48200728ffdb6c70",
    failing: "edit target kinds (FORUM-04, D-07) > an Edit with no k, a wrong k or k=11 still applies to its target",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "FORUM-05.kind-11-readable",
    verdict: "killed",
    mutation: "forum-kind-11-dropped-on-receive",
    digest: "a1dfa1df242f115c486c8c43fa3b93cd663505d0f88b37e370c849579aa5f936",
    failing:
      "legacy kind 11 history (FORUM-05, D-08) > a retained kind 11 thread root stays readable in channelTimeline",
    sweptAt: "991283d76f5aedb646f9e9cbf71990a55b415974",
  },
  {
    row: "FORUM-06.subject-exports",
    verdict: "killed",
    mutation: "forum-export-subject-max-bytes-hidden",
    digest: "746c3b8c040e12bc3c340a2a7e962e7bddac8393099077d7f62b54c562cec33b",
    failing: "concord exports > forum subject helpers and includeSubject are public runtime exports (FORUM-06)",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "FORUM-06.view-exports",
    verdict: "killed",
    mutation: "forum-export-channel-view-mode-hidden",
    digest: "a5c2a274aa61583b7485aad463fef0b3e59ce6d0fdf451426ea8886e47646832",
    failing: "concord exports > channelViewMode is a public runtime export (FORUM-06)",
    sweptAt: "774146db078cef257f574d546224c05d4af9a51f",
  },
  {
    row: "REL-01.forum-binding-commit",
    verdict: "killed",
    mutation: "forum-binding-channel-tag-omitted",
    digest: "e15726d770062c4fe7281db790a0e2aec1887461c607d4147a360cc99b29581a",
    failing: "chat operations > includeChannelBinding adds channel + epoch tags",
    sweptAt: "ff1e03d0b5f15d815dcaa574871fe074e13b5f9a",
  },
  {
    row: "REL-01.forum-binding-drop",
    verdict: "killed",
    mutation: "forum-community-route-skips-binding",
    digest: "c2f5456137b8e4c0696e4874e81852eeb5570f3e90600cd6fc294e0ce4d5b85c",
    failing:
      "channel and epoch binding (CORD-03 §3) > a received rumor whose channel or epoch tag does not strict-equal its plane is dropped (CORD-03 §3)",
    sweptAt: "991283d76f5aedb646f9e9cbf71990a55b415974",
  },
  {
    row: "BAN-01.exports",
    verdict: "killed",
    mutation: "ban-export-rate-limit-error-hidden",
    digest: "36e736b21c573235fd0010f113a18913794a4a5db731bc8691a0d40d8b0d7a92",
    failing:
      "concord exports > Banlist write errors are public runtime exports of the client and root barrels (BAN-01)",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "BAN-01.validated-first",
    verdict: "killed",
    mutation: "ban-validation-skipped",
    digest: "e82ee0f131903d7150268e8e2d135eeecaff2587e9f9b8585f66a5da250dc9e2",
    failing:
      "batch bans (BAN-01, D-09) > banMembers validates every target first and publishes nothing when any fails (D-09)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "BAN-02.last-intent-wins",
    verdict: "killed",
    mutation: "ban-unban-lost-own-not-republished",
    digest: "e30a6738b34de666ededf7261b33b5d434ef9574a4df9cfa3a39dfed002274db",
    failing:
      "serialized and rate-limited Banlist writes (BAN-02, D-10, D-11, D-12) > unban of a lost own ban republishes the head unchanged so the ban cannot be revived (D-12, D-21)",
    sweptAt: "22d112afc3d86d000e2a7ab1caa2be73a60879b4",
  },
  {
    row: "BAN-02.serialized",
    verdict: "killed",
    mutation: "ban-writes-not-serialized",
    digest: "1befd776bdeabd4b44174242dc11f74d0dfb1c7c1161018f9271d35a9f695543",
    failing:
      "serialized and rate-limited Banlist writes (BAN-02, D-10, D-11, D-12) > parallel ban calls chain into consecutive editions and keep every ban (D-10)",
    sweptAt: "22d112afc3d86d000e2a7ab1caa2be73a60879b4",
  },
  {
    row: "BAN-03.no-revive-removal",
    verdict: "killed",
    mutation: "ban-heal-revives-removed-ban",
    digest: "7ce5208dcbadcd593c43cc73f0784a32b1022c0e94ca9a500c779a1c3e4129fc",
    failing:
      "planBanlistReHeal (CORD-04 §4, BAN-03, D-12..D-15, D-19, D-21) > a ban that appeared on the head chain and was later removed is never revived (BAN-03)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "BAN-03.no-revive-unban",
    verdict: "killed",
    mutation: "ban-unban-intent-not-recorded",
    digest: "6b7137b27c263cde12542ed6e52ef9f684243b56475c9f819af765761453f560",
    failing:
      "ban re-heal (BAN-03, BAN-04, D-11..D-15) > a refused unban never lets a waiting heal revive the ban (D-12)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "BAN-03.own-bans-only",
    verdict: "killed",
    mutation: "ban-heal-seeds-foreign-edition",
    digest: "ec52d108844899163aaef1d49d2e3368573d345b7dc89baf889b5076abfeb834",
    failing:
      "planBanlistReHeal (CORD-04 §4, BAN-03, D-12..D-15, D-19, D-21) > only editions this client authored seed candidates (D-14)",
    sweptAt: "22d112afc3d86d000e2a7ab1caa2be73a60879b4",
  },
  {
    row: "BAN-04.bounded-owned",
    verdict: "killed",
    mutation: "ban-heal-attempts-cut-to-one",
    digest: "b9134c92321ae88ed4c367a7a10b7c6f433c1d3773e813024e9a97b197b954fa",
    failing:
      "ban re-heal (BAN-03, BAN-04, D-11..D-15) > a rejected heal acknowledgment retries with backoff, then reports duty-exhausted",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "BAN-04.exports",
    verdict: "killed",
    mutation: "ban-export-reheal-error-hidden",
    digest: "129dbcd863b95d3bd3d909de6383c054d8becd6316111a07e8789e012e606cd9",
    failing: "concord exports > BanlistReHealError is a public runtime export of the client and root barrels (BAN-04)",
    sweptAt: "d86edbe4de516f50f777a11240b8e993d132572a",
  },
  {
    row: "BAN-04.stops-on-authority-loss",
    verdict: "killed",
    mutation: "ban-heal-authority-loss-unchecked",
    digest: "9ff0d3765149f6b42b634472637ab93e620d81502c1d1f1b9a0e2cba818e7ae8",
    failing: "ban re-heal (BAN-03, BAN-04, D-11..D-15) > demotion while a heal waits cancels it (D-15)",
    sweptAt: "d161ea992e47454a728482b2ce8dd4cd50b605ba",
  },
  {
    row: "BAN-04.stops-on-lifecycle",
    verdict: "killed",
    mutation: "ban-heal-runs-during-refounding",
    digest: "177d53f53d587faecaed3eb3e2cae5ebb8c70b29d814c93acfd7138e9d08d75e",
    failing:
      "ban re-heal (BAN-03, BAN-04, D-11..D-15) > no heal runs while a Refounding is in flight, and a failed Refounding lets it resume",
    sweptAt: "d161ea992e47454a728482b2ce8dd4cd50b605ba",
  },
  {
    row: "BAN-04.typed-non-convergence",
    verdict: "killed",
    mutation: "ban-heal-never-gives-up",
    digest: "341186cae9030a2ff2c98b4e1ae93b12e49c2a3282e0a7670fae8c4fbfe60661",
    failing:
      "ban re-heal (BAN-03, BAN-04, D-11..D-15) > three heal publications without convergence report BanlistReHealError non-convergence once (D-15)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "BAN-05.devices",
    verdict: "killed",
    mutation: "ban-heal-not-keyed-to-head",
    digest: "54ee137d598e54aad847ddec7d8687a42a6f1c03fec7a469085c96991f8828eb",
    failing:
      "ban re-heal across restarts, devices and ranks (BAN-05, D-14, D-15, D-19, D-21) > two engines with one signer publish at most one heal between them",
    sweptAt: "bcd2dbefe0c3c7dd79682a980507db890f3ef3f6",
  },
  {
    row: "BAN-05.mixed-rank-heal",
    verdict: "killed",
    mutation: "ban-heal-blocked-plan-skipped",
    digest: "3979bdcd360741b6f305bf64c8600a1adfb6ff7cfc8f888387f05f6ed37812c7",
    failing:
      "ban re-heal across restarts, devices and ranks (BAN-05, D-14, D-15, D-19, D-21) > a junior whose lost ban sits under a senior's head is blocked and reports BanlistReHealError (mixed rank)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "BAN-05.mixed-rank-write",
    verdict: "killed",
    mutation: "ban-write-carries-unvouched",
    digest: "681e037b7d357ea312a78b1b92aea75686c1accf988fdeeda78cc6d1da2c9d71",
    failing:
      "acknowledged and rank-safe Banlist writes (D-13, D-19, D-20) > a junior writer refuses to carry a senior's ban it cannot vouch for (D-19)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "BAN-05.other-holders",
    verdict: "killed",
    mutation: "ban-heal-seeds-foreign-edition",
    digest: "ec52d108844899163aaef1d49d2e3368573d345b7dc89baf889b5076abfeb834",
    failing:
      "ban re-heal across restarts, devices and ranks (BAN-05, D-14, D-15, D-19, D-21) > another BAN holder never re-applies a ban it did not write (D-14)",
    sweptAt: "22d112afc3d86d000e2a7ab1caa2be73a60879b4",
  },
  {
    row: "BAN-05.refounding-scope",
    verdict: "killed",
    mutation: "ban-heal-ignores-epoch-address",
    digest: "8bc242eb3cdbcf3343cf665a5f35893665ee41766828b6437f17cfd4c646bbd1",
    failing:
      "ban re-heal across restarts, devices and ranks (BAN-05, D-14, D-15, D-19, D-21) > a ban lost before a Refounding is not re-applied after a restart into the new epoch (D-15)",
    sweptAt: "c0f4bdccab421a6df22e97d89aa2505db93e4781",
  },
  {
    row: "BAN-05.rejected-ack",
    verdict: "killed",
    mutation: "ban-publish-not-acknowledged",
    digest: "d81b5386e744d554e78301170307e1dc12190ef098815608121a0d3d70e24515",
    failing:
      "acknowledged and rank-safe Banlist writes (D-13, D-19, D-20) > a rejected acknowledgment rejects with RequiredPublishError and changes no local state (D-20)",
    sweptAt: "22d112afc3d86d000e2a7ab1caa2be73a60879b4",
  },
  {
    row: "BAN-05.restart",
    verdict: "killed",
    mutation: "ban-retained-heal-immediate",
    digest: "e4cdfe68316d7981086679b3dd1d93d3918e162f02c518200240f085e7efe8dd",
    failing:
      "ban re-heal across restarts, devices and ranks (BAN-05, D-14, D-15, D-19, D-21) > a restarted engine heals a lost newest own ban once (D-21)",
    sweptAt: "c0f4bdccab421a6df22e97d89aa2505db93e4781",
  },
  {
    row: "DEC-04.banned-self-delete",
    verdict: "killed",
    mutation: "ban-self-delete-ignored-by-upkeep",
    digest: "a530d866de856dabec67d58b865c5bea06788991e767ff3600a3c6123a0d1468",
    failing:
      "banned pinners (DEC-04, D-16) > a banned author's own deletion of a pinned message still hides it and is upkept once (D-16)",
    sweptAt: "609d35641267a661546bc5b187488c39608ec121",
  },
  {
    row: "DEC-04.fallback-no-republish",
    verdict: "killed",
    mutation: "ban-pinner-edition-kept-after-ban",
    digest: "9fdd2119c709fa1e37c6e70d1aaa9eba11c22b6982d76c353e521aa8792fc470",
    failing:
      "banned pinners (DEC-04, D-16) > banning a pinner who edited the Pin List falls back to the earlier list and publishes no Pin List edition (D-16)",
    sweptAt: "bcd2dbefe0c3c7dd79682a980507db890f3ef3f6",
  },
  {
    row: "DEC-04.writer-replaces-reverted-head",
    verdict: "killed",
    mutation: "ban-writer-chains-over-rejected-edition",
    digest: "89ea2f79b122733db38af78176a0b3cfb56e71b54534f474614aad7845258e1a",
    failing:
      "banned pinners (DEC-04, D-16) > the next authorized writer replaces a reverted Pin List head after a pinner is banned (D-16)",
    sweptAt: "b02c8b25072d0a50e2b8bf6e5886c149a1c0dbe4",
  },
  {
    row: "REL-01.ban-derived-coordinate",
    verdict: "killed",
    mutation: "ban-coordinate-unchecked",
    digest: "499e4fb5fb1761c9e939c385b6c2318449a62ece5e0457962b68c7dca6c0c02a",
    failing: "control fold > folds the banlist only at its derived coordinate",
    sweptAt: "50a7b1da2b6fadc3bbc7d438622a5458811edaf3",
  },
  {
    row: "REL-01.ban-drops-authority-actions",
    verdict: "killed",
    mutation: "ban-authority-actions-not-dropped",
    digest: "b84346e825054d9213a0b9cd2ee03eebe3d8be6ef9ec26b01880bb19d40900bf",
    failing: "Banlist fold (CORD-04 §§1, 3, 4, 5) > drops the authority actions of a banned npub (CORD-04 §4)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "REL-01.ban-drops-chat-events",
    verdict: "killed",
    mutation: "ban-timeline-keeps-banned",
    digest: "d71c8d2c4da5cb2b7706bdde3b1bc040e7d9e0119364cfa4427b3f1bd2a749ce",
    failing:
      "the ban-aware channel timeline (CORD-04 §4) > drops a banned author's message, reaction, edit and comment, and keeps everyone else's",
    sweptAt: "639a08782075044ae5b7cb07c2435acc95b42ea6",
  },
  {
    row: "REL-01.ban-head-replaces-list",
    verdict: "killed",
    mutation: "ban-head-lowest-version",
    digest: "7c552a95b2279ffd869b22c645b98e3785ffa16b5c1704bf4869577a54fb4758",
    failing:
      "Banlist fold (CORD-04 §§1, 3, 4, 5) > replaces the whole list with the highest version and refuses to downgrade (CORD-04 §1, §4)",
    sweptAt: "50a7b1da2b6fadc3bbc7d438622a5458811edaf3",
  },
  {
    row: "REL-01.ban-member-vanishes",
    verdict: "killed",
    mutation: "ban-guestbook-banned-counted",
    digest: "443816ddad340d0e58dcfb51ca805b0b52eae9ea0836168ee6d35996b341f6be",
    failing:
      "a banned npub vanishes from membership (CORD-04 §4) > ignores the membership effects of a banned author, including a secondhand Snapshot",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "REL-01.ban-owner-unbannable",
    verdict: "killed",
    mutation: "ban-fold-owner-bannable",
    digest: "ebc93dacec0c67d1a75ba6f360b3803c0321da18e2607467fe650877e95ff6ef",
    failing: "Banlist fold (CORD-04 §§1, 3, 4, 5) > never bans the owner, whoever signs the list (CORD-04 §2)",
    sweptAt: "2d985abfbc40370d20ddd957ee93272fa87b50d2",
  },
  {
    row: "REL-01.ban-same-version-converges",
    verdict: "killed",
    mutation: "ban-tie-higher-rumor-id",
    digest: "6f97f15f1f4045040ffa6afaa4658dfb9cb9352e52d2a787b98eb97ded9aaf52",
    failing:
      "Banlist fold (CORD-04 §§1, 3, 4, 5) > breaks a same-version tie between equal authorities by the lower rumor id (CORD-04 §1)",
    sweptAt: "c0f4bdccab421a6df22e97d89aa2505db93e4781",
  },
  {
    row: "REL-01.ban-signer-holds-ban",
    verdict: "killed",
    mutation: "ban-fold-bit-unchecked",
    digest: "43c17b4222036dec40ea54b4edc6bd9bb50b004da8b45e3509cf3574e482ad53",
    failing: "Banlist fold (CORD-04 §§1, 3, 4, 5) > honors a Banlist only when its signer holds BAN (CORD-04 §4)",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
  {
    row: "REL-01.ban-strict-outrank",
    verdict: "killed",
    mutation: "ban-fold-rank-not-strict",
    digest: "29c0afecce7ee8eefbde361269115cd1f11c04e6a2c8b85f02c3502e77bbe2d2",
    failing:
      "Banlist fold (CORD-04 §§1, 3, 4, 5) > honors a Banlist entry only when its signer strictly outranks the target: a peer is not banned (CORD-04 §3)",
    sweptAt: "50a7b1da2b6fadc3bbc7d438622a5458811edaf3",
  },
  {
    row: "REL-01.ban-wire-lowercase-hex",
    verdict: "killed",
    mutation: "ban-targets-not-lowercased",
    digest: "ff1af101344ed596dd4c12a0391a3004ac837e998887fa9cac11362d66a50f71",
    failing:
      "Banlist write planning (CORD-04 §§4, 6, BAN-01, D-09, D-19) > normalizeBanTargets lowercases, dedupes and reports invalid keys",
    sweptAt: "2591e500a8c1b786b0974c2174b752e097916a07",
  },
];

/**
 * Returns one message per problem: a verdict for an unknown or repeated row, a `sweptAt` that is not a commit id, a
 * `killed` verdict whose mutation is gone, no longer lists the row or changed since the sweep, a `killed` verdict whose
 * recorded `failing` testcase is missing or is no longer one of the row's current cited tests, or an `exempt-approved`
 * verdict without an approved exemption.
 */
async function verdictProblems(
  verdicts: readonly RecordedVerdict[],
  mutations: readonly GuardMutation[],
  exemptions: readonly MutationExemption[],
  ledger: readonly LedgerEntry[],
): Promise<string[]> {
  const problems: string[] = [];
  const seen = new Set<string>();
  for (const verdict of verdicts) {
    const label = verdict.row;
    const entry = ledger.find((candidate) => candidate.id === verdict.row);
    if (!entry) {
      problems.push(`${label}: not a ledger row`);
      continue;
    }
    if (seen.has(verdict.row)) problems.push(`${label}: recorded more than once`);
    seen.add(verdict.row);
    if (!/^[0-9a-f]{40}$/.test(verdict.sweptAt)) problems.push(`${label}: sweptAt is not a 40-character commit id`);
    if (verdict.verdict === "killed") {
      const mutation = mutations.find((candidate) => candidate.id === verdict.mutation);
      if (!mutation) problems.push(`${label}: mutation "${verdict.mutation}" does not exist`);
      else if (!mutation.rows.includes(verdict.row)) {
        problems.push(`${label}: mutation ${mutation.id} no longer lists it`);
      } else if (verdict.digest !== await mutationDigest(mutation)) {
        problems.push(`${label}: mutation ${mutation.id} changed since the sweep`);
      }
      // A kill proves the row only through one of its own cited tests; a citation re-pointed or dropped after the sweep
      // leaves the recorded failure proving nothing about the current row, so it needs a re-sweep.
      if (!failingIsCited(verdict.failing ?? "", entry.tests)) {
        problems.push(`${label}: failing testcase is not one of the row's current cited tests`);
      }
    } else {
      const exemption = exemptions.find((candidate) => candidate.row === verdict.row);
      if (!exemption || !exemption.reason.trim() || !exemption.approval.trim()) {
        problems.push(`${label}: exempt-approved without an approved exemption`);
      }
    }
  }
  return problems;
}

const SWEPT_AT = "0123456789abcdef0123456789abcdef01234567";

const row = (id: string): LedgerEntry => ({
  id,
  requirement: "PIN-99",
  level: "MUST",
  rule: "synthetic",
  phase: 6,
  status: "covered",
  tests: [{ file: "helpers/__tests__/sample.test.ts", name: "x" }],
});

const mutation = (overrides: Partial<GuardMutation> = {}): GuardMutation => ({
  id: "m",
  group: "A5",
  rows: ["PIN-99.a"],
  sites: [{ file: "helpers/sample.ts", find: "alpha", replace: "omega" }],
  note: "synthetic",
  ...overrides,
});

describe("recorded sweep verdicts (REL-01, D-04)", () => {
  it("every recorded verdict names a ledger row and a current mutation or an approved exemption", async () => {
    expect(
      await verdictProblems(CONFORMANCE_VERDICTS, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER),
    ).toEqual([]);
    // Non-vacuity: the table holds the 157 kills of the swept groups, each naming the testcase that failed, so the
    // citation check above compares real names rather than passing over an emptied table.
    const kills = CONFORMANCE_VERDICTS.filter((verdict) => verdict.verdict === "killed");
    expect(kills.length).toBeGreaterThanOrEqual(157);
    expect(kills.filter((verdict) => !verdict.failing)).toEqual([]);
  });

  it("every A3-offline MUST row has a killed verdict or a user-approved exemption", async () => {
    const rows = CONFORMANCE_LEDGER.filter((entry) =>
      entry.status === "covered" && entry.level === "MUST" && sweepGroupOf(entry) === "A3-offline"
    ).map((entry) => entry.id);
    // Non-vacuity: LIST-01, LIST-02 and LIST-03 each contribute rows, so an emptied group cannot pass.
    expect(rows.length).toBeGreaterThanOrEqual(19);
    const recorded = CONFORMANCE_VERDICTS.filter((verdict) => rows.includes(verdict.row));
    expect(recorded.map((verdict) => verdict.row).sort()).toEqual([...rows].sort());
    expect(await verdictProblems(recorded, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER)).toEqual([]);
  });

  it("every A3-recovery MUST row has a killed verdict or a user-approved exemption", async () => {
    const rows = CONFORMANCE_LEDGER.filter((entry) =>
      entry.status === "covered" && entry.level === "MUST" && sweepGroupOf(entry) === "A3-recovery"
    ).map((entry) => entry.id);
    // Non-vacuity: LIST-04 to LIST-08 and the CORD-02 §8 spec-sweep rows each contribute rows, so an emptied group
    // cannot pass.
    expect(rows.length).toBeGreaterThanOrEqual(33);
    const recorded = CONFORMANCE_VERDICTS.filter((verdict) => rows.includes(verdict.row));
    expect(recorded.map((verdict) => verdict.row).sort()).toEqual([...rows].sort());
    expect(await verdictProblems(recorded, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER)).toEqual([]);
  });

  it("every A5 MUST row has a killed verdict or a user-approved exemption", async () => {
    const rows = CONFORMANCE_LEDGER.filter((entry) =>
      entry.status === "covered" && entry.level === "MUST" && sweepGroupOf(entry) === "A5"
    ).map((entry) => entry.id);
    // Non-vacuity: PIN-01 to PIN-11, DEC-01, DEC-02 and the CORD-04 §7 spec-sweep rows each contribute rows, so an
    // emptied group cannot pass. (PIN-05.newest-seal-retained left with the in-memory Edit seal index.)
    expect(rows.length).toBeGreaterThanOrEqual(40);
    const recorded = CONFORMANCE_VERDICTS.filter((verdict) => rows.includes(verdict.row));
    expect(recorded.map((verdict) => verdict.row).sort()).toEqual([...rows].sort());
    expect(await verdictProblems(recorded, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER)).toEqual([]);
  });

  it("every A4 MUST row has a killed verdict or a user-approved exemption", async () => {
    const rows = CONFORMANCE_LEDGER.filter((entry) =>
      entry.status === "covered" && entry.level === "MUST" && sweepGroupOf(entry) === "A4"
    ).map((entry) => entry.id);
    // Non-vacuity: EXP-01 to EXP-06 and the CORD-08 spec-sweep rows each contribute rows, so an emptied group cannot
    // pass. (EXP-06.edit-proof-expiry split from EXP-06.purge-wins so each clause keeps its own kill.)
    expect(rows.length).toBeGreaterThanOrEqual(19);
    const recorded = CONFORMANCE_VERDICTS.filter((verdict) => rows.includes(verdict.row));
    expect(recorded.map((verdict) => verdict.row).sort()).toEqual([...rows].sort());
    expect(await verdictProblems(recorded, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER)).toEqual([]);
  });

  it("every A8 MUST row has a killed verdict or a user-approved exemption", async () => {
    const rows = CONFORMANCE_LEDGER.filter((entry) =>
      entry.status === "covered" && entry.level === "MUST" && sweepGroupOf(entry) === "A8"
    ).map((entry) => entry.id);
    // Non-vacuity: FORUM-01 to FORUM-06, DEC-03 and the CORD-03 spec-sweep rows each contribute rows, so an emptied
    // group cannot pass.
    expect(rows.length).toBeGreaterThanOrEqual(14);
    const recorded = CONFORMANCE_VERDICTS.filter((verdict) => rows.includes(verdict.row));
    expect(recorded.map((verdict) => verdict.row).sort()).toEqual([...rows].sort());
    expect(await verdictProblems(recorded, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER)).toEqual([]);
  });

  it("every A9 MUST row has a killed verdict or a user-approved exemption", async () => {
    const rows = CONFORMANCE_LEDGER.filter((entry) =>
      entry.status === "covered" && entry.level === "MUST" && sweepGroupOf(entry) === "A9"
    ).map((entry) => entry.id);
    // Non-vacuity: BAN-01 to BAN-05, DEC-04 and the CORD-04 §4 spec-sweep rows each contribute rows, so an emptied
    // group cannot pass.
    expect(rows.length).toBeGreaterThanOrEqual(32);
    const recorded = CONFORMANCE_VERDICTS.filter((verdict) => rows.includes(verdict.row));
    expect(recorded.map((verdict) => verdict.row).sort()).toEqual([...rows].sort());
    expect(await verdictProblems(recorded, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER)).toEqual([]);
  });

  it("every in-scope MUST row of A3, A4, A5, A8 and A9 has a killed verdict or a user-approved exemption", async () => {
    // Non-vacuity: the covered MUST rows each group held when it was proven (plans 06-06 to 06-14); spec-sweep rows only
    // add to them, so an emptied or dropped group cannot pass.
    const minimum: Record<SweepGroup, number> = {
      "A3-offline": 19,
      "A3-recovery": 33,
      A4: 19,
      A5: 40,
      A8: 14,
      A9: 32,
    };
    expect(SWEEP_GROUPS).toEqual(["A3-offline", "A3-recovery", "A4", "A5", "A8", "A9"]);
    const inScope: string[] = [];
    for (const group of SWEEP_GROUPS) {
      const rows = CONFORMANCE_LEDGER.filter((entry) =>
        entry.status === "covered" && entry.level === "MUST" && sweepGroupOf(entry) === group
      ).map((entry) => entry.id);
      expect({ group, rows: rows.length >= minimum[group] }).toEqual({ group, rows: true });
      inScope.push(...rows);
    }
    const recorded = CONFORMANCE_VERDICTS.filter((verdict) => inScope.includes(verdict.row));
    expect(recorded.map((verdict) => verdict.row).sort()).toEqual([...inScope].sort());
    expect(await verdictProblems(recorded, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER)).toEqual([]);
    // A row is proven only by a mutation of its own group.
    for (const verdict of recorded.filter((candidate) => candidate.verdict === "killed")) {
      const entry = CONFORMANCE_LEDGER.find((candidate) => candidate.id === verdict.row)!;
      const mutation = GUARD_MUTATIONS.find((candidate) => candidate.id === verdict.mutation)!;
      expect({ row: verdict.row, group: mutation.group }).toEqual({ row: verdict.row, group: sweepGroupOf(entry) });
    }
    // The table claims nothing outside the in-scope MUST rows.
    expect(CONFORMANCE_VERDICTS.filter((verdict) => !inScope.includes(verdict.row)).map((verdict) => verdict.row))
      .toEqual([]);
  });

  it("supplemental kills only document covered SHOULD rows in their own sweep groups", async () => {
    expect(SUPPLEMENTAL_VERDICTS.map(({ row }) => row)).toEqual([
      "EXP-01.every-folded-channel",
      "EXP-01.private-and-held-epochs",
    ]);
    expect(await verdictProblems(SUPPLEMENTAL_VERDICTS, GUARD_MUTATIONS, MUTATION_EXEMPTIONS, CONFORMANCE_LEDGER))
      .toEqual([]);
    for (const verdict of SUPPLEMENTAL_VERDICTS) {
      const entry = CONFORMANCE_LEDGER.find((candidate) => candidate.id === verdict.row)!;
      const mutation = GUARD_MUTATIONS.find((candidate) => candidate.id === verdict.mutation);
      expect({ verdict: verdict.verdict, status: entry.status, level: entry.level, group: mutation?.group }).toEqual({
        verdict: "killed",
        status: "covered",
        level: "SHOULD",
        group: sweepGroupOf(entry),
      });
      expect(SWEEP_GROUPS).toContain(mutation!.group);
    }
  });

  it("the verdict checker rejects stale or malformed entries", async () => {
    const ledger = [row("PIN-99.a"), row("PIN-99.b")];
    const mutations = [mutation()];
    const digest = await mutationDigest(mutations[0]);
    const killed: RecordedVerdict = {
      row: "PIN-99.a",
      verdict: "killed",
      mutation: "m",
      digest,
      failing: "sample > x",
      sweptAt: SWEPT_AT,
    };
    const check = (verdicts: readonly RecordedVerdict[], exemptions: readonly MutationExemption[] = []) =>
      verdictProblems(verdicts, mutations, exemptions, ledger);

    // The synthetic baseline and the empty table are clean, so each rejection below has exactly one cause.
    expect(await check([])).toEqual([]);
    expect(await check([killed])).toEqual([]);

    expect(await check([{ ...killed, row: "PIN-99.missing" }])).toHaveLength(1);
    expect(await check([{ ...killed, mutation: "gone" }])).toHaveLength(1);
    expect(await check([{ ...killed, row: "PIN-99.b" }])).toHaveLength(1);
    expect(await check([{ ...killed, digest: "0".repeat(64) }])).toHaveLength(1);
    expect(await check([{ ...killed, digest: undefined }])).toHaveLength(1);
    expect(await check([{ ...killed, sweptAt: "abc123" }])).toHaveLength(1);
    expect(await check([killed, killed])).toHaveLength(1);

    // A mutation whose sites changed after the sweep no longer vouches for the verdict.
    const edited = [mutation({ sites: [{ file: "helpers/sample.ts", find: "alpha", replace: "sigma" }] })];
    expect(await verdictProblems([killed], edited, [], ledger)).toHaveLength(1);

    // A kill must name one of the row's current cited tests: a missing or uncited failing name, or a row whose citation
    // moved to another test after the sweep, no longer vouches for the verdict.
    expect(await check([{ ...killed, failing: undefined }])).toHaveLength(1);
    expect(await check([{ ...killed, failing: "" }])).toHaveLength(1);
    expect(await check([{ ...killed, failing: "sample > y" }])).toHaveLength(1);
    const repointed = [{ ...row("PIN-99.a"), tests: [{ file: "helpers/__tests__/sample.test.ts", name: "z" }] }];
    expect(await verdictProblems([killed], mutations, [], repointed)).toHaveLength(1);
    const dropped = [{ ...row("PIN-99.a"), tests: [] }];
    expect(await verdictProblems([killed], mutations, [], dropped)).toHaveLength(1);
    // A row that cites `__tests__/index.test.ts` is killed only through that file's citations, as the runner judges it.
    const pinned = [{
      ...row("PIN-99.a"),
      tests: [{ file: "helpers/__tests__/sample.test.ts", name: "x" }, {
        file: "__tests__/index.test.ts",
        name: "e",
      }],
    }];
    expect(await verdictProblems([killed], mutations, [], pinned)).toHaveLength(1);
    expect(await verdictProblems([{ ...killed, failing: "exports > e" }], mutations, [], pinned)).toEqual([]);

    const exempt: RecordedVerdict = { row: "PIN-99.b", verdict: "exempt-approved", sweptAt: SWEPT_AT };
    const approved: MutationExemption = {
      row: "PIN-99.b",
      reason: "the guard cannot be disabled offline",
      approval: "approved by the user, 2026-10-30",
    };
    expect(await check([exempt])).toHaveLength(1);
    expect(await check([exempt], [approved])).toEqual([]);
    expect(await check([exempt], [{ ...approved, approval: " " }])).toHaveLength(1);
  });
});
