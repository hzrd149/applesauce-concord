import "fake-indexeddb/auto";
import { createIndexedDBEnvelopeDatabaseFactory } from "../indexeddb/database.ts";
import { createMemoryEnvelopeDatabaseFactory } from "../memory/database.ts";
import { envelopeDatabaseConformance } from "./conformance.ts";

envelopeDatabaseConformance("memory", createMemoryEnvelopeDatabaseFactory);
envelopeDatabaseConformance("IndexedDB", () => createIndexedDBEnvelopeDatabaseFactory({ prefix: crypto.randomUUID() }));
