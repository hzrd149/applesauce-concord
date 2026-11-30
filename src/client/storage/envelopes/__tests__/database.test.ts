import "fake-indexeddb/auto";
import { createIndexedDBEnvelopeDatabaseFactory } from "@/client/storage/envelopes/indexeddb/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "@/client/storage/envelopes/memory/database.ts";
import { envelopeDatabaseConformance } from "./conformance.ts";

envelopeDatabaseConformance("memory", createMemoryEnvelopeDatabaseFactory);
envelopeDatabaseConformance("IndexedDB", () => createIndexedDBEnvelopeDatabaseFactory({ prefix: crypto.randomUUID() }));
