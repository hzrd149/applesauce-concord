/**
 * Native SQLite storage for envelopes and rumors: real columns, child tables for sources and tags, composite indexes
 * per order, and ranges answered with `WHERE`, `EXISTS` and keyset pagination. The payload is stored once, as JSON,
 * and parsed only for rows a range returns.
 * @module
 */
import type { Filter } from "applesauce-core/helpers/filter";
import type { ConcordSQLiteValue } from "../../drafts/sqlite/store.ts";
import type { EnvelopeRange, EnvelopeRow, Key, RangeEntry, RumorRange, RumorRow, RumorScope } from "../backend.ts";
import type { StoredEnvelope } from "../database.ts";
import { sourceKey } from "../evidence.ts";
import { hasHeldSource } from "../query.ts";

/** Run one statement on the transaction's connection. */
export type Run = (sql: string, params?: ConcordSQLiteValue[]) => Promise<Record<string, unknown>[]>;

/** Rows fetched per range batch; a write in the same transaction makes the rest of a batch re-read. */
const rangeBatch = 32;

/** Tables and indexes of the native layout. Times are stored negated as `*_order`, so every order is ascending. */
export const nativeSchema: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS envelopes (
    partition TEXT NOT NULL,
    id TEXT NOT NULL,
    rumor_id TEXT NOT NULL,
    added_revision INTEGER NOT NULL,
    wrap_order INTEGER NOT NULL,
    ms_order INTEGER NOT NULL,
    wrap_address TEXT NOT NULL,
    plane_type TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    epoch INTEGER,
    disposition TEXT NOT NULL,
    author TEXT NOT NULL,
    held INTEGER NOT NULL,
    expires_at INTEGER,
    value TEXT NOT NULL,
    PRIMARY KEY (partition, id)
  )`,
  "CREATE INDEX IF NOT EXISTS envelopes_by_wrap ON envelopes (partition, wrap_order, id)",
  "CREATE INDEX IF NOT EXISTS envelopes_by_added ON envelopes (partition, added_revision, id)",
  "CREATE INDEX IF NOT EXISTS envelopes_by_channel_added ON envelopes (partition, channel_id, added_revision, id)",
  "CREATE INDEX IF NOT EXISTS envelopes_by_rumor ON envelopes (partition, rumor_id, wrap_order, id)",
  "CREATE INDEX IF NOT EXISTS envelopes_by_address ON envelopes (partition, wrap_address, wrap_order, id)",
  "CREATE INDEX IF NOT EXISTS envelopes_by_channel ON envelopes (partition, channel_id, disposition, wrap_order, id)",
  `CREATE INDEX IF NOT EXISTS envelopes_by_author
    ON envelopes (partition, channel_id, disposition, author, wrap_order, id)`,
  `CREATE INDEX IF NOT EXISTS envelopes_by_plane
    ON envelopes (partition, plane_type, channel_id, epoch, wrap_order, id)`,
  "CREATE INDEX IF NOT EXISTS envelopes_by_disposition ON envelopes (partition, disposition, wrap_order, id)",
  "CREATE INDEX IF NOT EXISTS envelopes_by_held_source ON envelopes (partition, held, channel_id, wrap_order, id)",
  `CREATE INDEX IF NOT EXISTS envelopes_by_expiry
    ON envelopes (partition, expires_at, wrap_order, id) WHERE expires_at IS NOT NULL`,
  `CREATE INDEX IF NOT EXISTS envelopes_by_held
    ON envelopes (partition, channel_id, author, ms_order, rumor_id, id) WHERE disposition = 'held'`,
  `CREATE TABLE IF NOT EXISTS envelope_sources (
    partition TEXT NOT NULL,
    source TEXT NOT NULL,
    wrap_order INTEGER NOT NULL,
    wrap_id TEXT NOT NULL,
    PRIMARY KEY (partition, source, wrap_order, wrap_id)
  ) WITHOUT ROWID`,
  "CREATE INDEX IF NOT EXISTS envelope_sources_by_wrap ON envelope_sources (partition, wrap_id)",
  `CREATE TABLE IF NOT EXISTS rumors (
    partition TEXT NOT NULL,
    id TEXT NOT NULL,
    added_revision INTEGER NOT NULL,
    ms INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    created_order INTEGER NOT NULL,
    ms_order INTEGER NOT NULL,
    pubkey TEXT NOT NULL,
    kind INTEGER NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (partition, id)
  )`,
  "CREATE INDEX IF NOT EXISTS rumors_by_created ON rumors (partition, created_order, id)",
  "CREATE INDEX IF NOT EXISTS rumors_by_ms ON rumors (partition, ms_order, id)",
  "CREATE INDEX IF NOT EXISTS rumors_by_author ON rumors (partition, pubkey, created_order, id)",
  "CREATE INDEX IF NOT EXISTS rumors_by_kind ON rumors (partition, kind, created_order, id)",
  `CREATE TABLE IF NOT EXISTS rumor_tags (
    partition TEXT NOT NULL,
    name TEXT NOT NULL,
    value TEXT NOT NULL,
    created_order INTEGER NOT NULL,
    ms_order INTEGER NOT NULL,
    rumor_id TEXT NOT NULL,
    PRIMARY KEY (partition, name, value, created_order, rumor_id)
  ) WITHOUT ROWID`,
  "CREATE INDEX IF NOT EXISTS rumor_tags_by_ms ON rumor_tags (partition, name, value, ms_order, rumor_id)",
  "CREATE INDEX IF NOT EXISTS rumor_tags_by_rumor ON rumor_tags (partition, rumor_id)",
];

const envelopeColumns = "e.partition AS partition, e.id AS id, e.rumor_id AS rumor_id, " +
  "e.added_revision AS added_revision, e.value AS value";
const rumorColumns = "r.partition AS partition, r.id AS id, r.added_revision AS added_revision, r.ms AS ms, " +
  "r.value AS value";

function integer(value: unknown): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result)) throw new Error("Invalid SQLite envelope integer");
  return result;
}

function text(value: unknown): string {
  if (typeof value !== "string") throw new Error("Invalid SQLite envelope record");
  return value;
}

function envelopeRow(row: Record<string, unknown>): EnvelopeRow {
  return {
    partition: text(row.partition),
    id: text(row.id),
    rumorId: text(row.rumor_id),
    addedRevision: integer(row.added_revision),
    value: JSON.parse(text(row.value)) as StoredEnvelope,
  };
}

function rumorRow(row: Record<string, unknown>): RumorRow {
  return {
    partition: text(row.partition),
    id: text(row.id),
    addedRevision: integer(row.added_revision),
    ms: integer(row.ms),
    value: JSON.parse(text(row.value)),
  };
}

/** A `SELECT` over one ordered source, filtered, and paged by a keyset over its order columns. */
interface Plan {
  from: string;
  where: string[];
  params: ConcordSQLiteValue[];
  order: string[];
}

/** `(a, b) > (?, ?)`: strictly after a logical key in the plan's order. */
function keyset(plan: Plan, after: Key): Plan {
  return {
    ...plan,
    where: [...plan.where, `(${plan.order.join(", ")}) > (${plan.order.map(() => "?").join(", ")})`],
    params: [...plan.params, ...after],
  };
}

/** Walk a plan in batches, re-querying after the last key, so writes between steps are seen. */
async function* walk<T>(
  run: Run,
  plan: Plan,
  columns: string,
  map: (row: Record<string, unknown>) => T,
  writes: () => number,
  reread: (row: Record<string, unknown>) => Promise<Record<string, unknown> | undefined>,
  after?: Key,
): AsyncGenerator<RangeEntry<T>> {
  let last = after;
  for (;;) {
    const page = last ? keyset(plan, last) : plan;
    const keys = plan.order.map((column, index) => `${column} AS k${index}`).join(", ");
    const rows = await run(
      `SELECT ${columns}, ${keys} FROM ${page.from} WHERE ${page.where.join(" AND ")} ` +
        `ORDER BY ${plan.order.join(", ")} LIMIT ${rangeBatch}`,
      page.params,
    );
    const seen = writes();
    for (const row of rows) {
      last = plan.order.map((_, index) => row[`k${index}`] as string | number).map((part) =>
        typeof part === "bigint" ? Number(part) : part
      );
      // A write in this transaction since the batch was read may have removed or changed the row.
      const current = writes() === seen ? row : await reread(row);
      if (current) yield { key: last, row: map(current) };
    }
    if (rows.length < rangeBatch) return;
  }
}

/** `EXISTS` clause and parameters matching an envelope in a scope by its source keys. */
function sourcesClause(alias: string, sources: readonly string[]): [string, ConcordSQLiteValue[]] {
  const condition = sources.length === 1 ? "s.source = ?" : "s.source IN (SELECT value FROM json_each(?))";
  return [
    `EXISTS (SELECT 1 FROM envelope_sources s WHERE s.partition = ${alias}.partition AND s.wrap_id = ${alias}.id ` +
    `AND ${condition})`,
    [sources.length === 1 ? sources[0] : JSON.stringify(sources)],
  ];
}

function envelopePlan(range: EnvelopeRange): Plan {
  const where: string[] = ["e.partition = ?"];
  const params: ConcordSQLiteValue[] = [range.partition];
  const equal = (column: string, value: ConcordSQLiteValue | undefined) => {
    if (value === undefined) return;
    where.push(`e.${column} = ?`);
    params.push(value);
  };
  equal("channel_id", range.channelId);
  equal("disposition", range.disposition);
  equal("plane_type", range.planeType);
  equal("epoch", range.epoch);
  equal("held", range.held === undefined ? undefined : Number(range.held));
  equal("author", range.author);
  equal("rumor_id", range.rumorId);
  equal("wrap_address", range.wrapAddress);
  const bound = (clause: string, value: number | undefined) => {
    if (value === undefined) return;
    where.push(clause);
    params.push(value);
  };
  bound("e.added_revision > ?", range.addedAfter);
  bound("e.added_revision <= ?", range.addedThrough);
  bound("e.expires_at <= ?", range.expiresBy);
  bound("e.wrap_order <= ?", range.since === undefined ? undefined : -range.since);
  bound("e.wrap_order >= ?", range.until === undefined ? undefined : -range.until);
  switch (range.order) {
    case "added":
      return withSource({ from: "envelopes e", where, params, order: ["e.added_revision", "e.id"] }, range.source);
    case "expiry":
      where.push("e.expires_at IS NOT NULL");
      return withSource(
        { from: "envelopes e", where, params, order: ["e.expires_at", "e.wrap_order", "e.id"] },
        range.source,
      );
    case "held":
      where.push("e.disposition = 'held'");
      return withSource(
        {
          from: "envelopes e",
          where,
          params,
          order: ["e.channel_id", "e.author", "e.ms_order", "e.rumor_id", "e.id"],
        },
        range.source,
      );
  }
  if (range.source !== undefined) {
    // Drive a source-scoped wrap walk from the source table, whose key is already in wrap order.
    return {
      from: "envelope_sources s JOIN envelopes e ON e.partition = s.partition AND e.id = s.wrap_id",
      where: ["s.partition = ?", "s.source = ?", ...where],
      params: [range.partition, range.source, ...params],
      order: ["s.wrap_order", "s.wrap_id"],
    };
  }
  return { from: "envelopes e", where, params, order: ["e.wrap_order", "e.id"] };
}

function withSource(plan: Plan, source: string | undefined): Plan {
  if (source === undefined) return plan;
  const [clause, params] = sourcesClause("e", [source]);
  return { ...plan, where: [...plan.where, clause], params: [...plan.params, ...params] };
}

/** `EXISTS` clause and parameters for the rumor-to-envelope scope join. */
function scopeClause(scope: RumorScope): [string, ConcordSQLiteValue[]] {
  const where = ["e.partition = r.partition", "e.rumor_id = r.id"];
  const params: ConcordSQLiteValue[] = [];
  const equal = (column: string, value: ConcordSQLiteValue | undefined) => {
    if (value === undefined) return;
    where.push(`e.${column} = ?`);
    params.push(value);
  };
  equal("plane_type", scope.planeType);
  equal("channel_id", scope.channelId);
  equal("epoch", scope.epoch);
  equal("disposition", scope.disposition);
  equal("held", scope.held === undefined ? undefined : Number(scope.held));
  if (scope.sources) {
    const [clause, sourceParams] = sourcesClause("e", scope.sources);
    where.push(clause);
    params.push(...sourceParams);
  }
  // A rumor has few envelopes, so always seek them by rumor; the planner would otherwise pick a channel or held index
  // and filter every envelope of that channel per rumor.
  return [`EXISTS (SELECT 1 FROM envelopes e INDEXED BY envelopes_by_rumor WHERE ${where.join(" AND ")})`, params];
}

function rumorPlan(range: RumorRange): Plan {
  const protocol = range.order === "protocol";
  // A tag seek or tag grouping walks the tag table, whose rows carry the rumor's time keys; bounds go on the driving
  // table's columns so the walk stays an index seek.
  const byTag = range.order === "tag" || (range.tag !== undefined && range.order !== "author");
  const [d, id] = byTag ? ["t", "t.rumor_id"] : ["r", "r.id"];
  const where: string[] = [];
  const params: ConcordSQLiteValue[] = [];
  const add = (clause: string, ...values: ConcordSQLiteValue[]) => {
    where.push(clause);
    params.push(...values);
  };
  if (byTag) {
    add("t.partition = ?", range.partition);
    if (range.order === "tag") add("t.name = ?", range.groupTag!);
    else add("t.name = ? AND t.value = ?", ...range.tag!);
  } else add("r.partition = ?", range.partition);
  if (range.author !== undefined) add("r.pubkey = ?", range.author);
  if (range.kind !== undefined) add("r.kind = ?", range.kind);
  if (range.since !== undefined) add(`${d}.created_order <= ?`, -range.since);
  if (range.until !== undefined) add(`${d}.created_order >= ?`, -range.until);
  if (range.beforeProtocol !== undefined) add(`(${d}.ms_order, ${id}) > (?, ?)`, ...range.beforeProtocol);
  if (range.tag && (range.order === "tag" || range.order === "author")) {
    add(
      "EXISTS (SELECT 1 FROM rumor_tags x INDEXED BY rumor_tags_by_rumor WHERE x.partition = r.partition " +
        "AND x.rumor_id = r.id " +
        "AND x.name = ? AND x.value = ?)",
      ...range.tag,
    );
  }
  if (range.scope) {
    const [clause, scopeParams] = scopeClause(range.scope);
    add(clause, ...scopeParams);
  }
  const order = range.order === "tag"
    ? ["t.value", "t.created_order", "t.rumor_id"]
    : range.order === "author"
    ? ["r.pubkey", "r.created_order", "r.id"]
    : [protocol ? `${d}.ms_order` : `${d}.created_order`, id];
  const from = byTag ? "rumor_tags t JOIN rumors r ON r.partition = t.partition AND r.id = t.rumor_id" : "rumors r";
  return { from, where, params, order };
}

/** Compile a single filter to matching IDs. Only limited branches need ordering before the union. */
function filteredIds(range: RumorRange, filter: Filter): [string, ConcordSQLiteValue[]] {
  const plan = rumorPlan({ ...range, since: filter.since, until: filter.until });
  for (
    const [column, values] of [["r.id", filter.ids], ["r.pubkey", filter.authors], ["r.kind", filter.kinds]] as const
  ) {
    if (values === undefined) continue;
    plan.where.push(`${column} IN (SELECT value FROM json_each(?))`);
    plan.params.push(JSON.stringify(values));
  }

  // Every group must have a witness. An &tag contributes one group per required value;
  // a #tag contributes one group containing its remaining alternatives. Bind as JSON so
  // valid wide filters don't exhaust SQLite's expression-depth or parameter limit.
  const groups: [string, readonly string[]][] = [];
  for (const [key, input] of Object.entries(filter)) {
    if (key.length < 2 || (!key.startsWith("&") && !key.startsWith("#"))) continue;
    const values = input as readonly string[] | undefined;
    if (!values?.length) continue;
    const name = key.slice(1);
    if (key.startsWith("&")) {
      for (const value of values) groups.push([name, [value]]);
    } else if (key.startsWith("#")) {
      const required = new Set(Reflect.get(filter, `&${name}`) as string[] | undefined);
      const alternatives = values.filter((value) => !required.has(value));
      if (alternatives.length) groups.push([name, alternatives]);
    }
  }
  if (groups.length) {
    plan.where.push(`NOT EXISTS (SELECT 1 FROM json_each(?) g WHERE NOT EXISTS (
      SELECT 1 FROM rumor_tags t WHERE t.partition = r.partition AND t.rumor_id = r.id
      AND t.name = json_extract(g.value, '$[0]') AND t.value IN (SELECT value FROM json_each(g.value, '$[1]'))))`);
    plan.params.push(JSON.stringify(groups));
  }
  let sql = `SELECT r.id FROM ${plan.from} WHERE ${plan.where.join(" AND ")}`;
  if (filter.limit !== undefined) {
    sql = `SELECT id FROM (${sql} ORDER BY ${plan.order.join(", ")} LIMIT ?)`;
    plan.params.push(filter.limit);
  }
  return [sql, plan.params];
}

/** Distinct `[name, value]` pairs of a rumor's tags. */
function tagPairs(tags: string[][]): [string, string][] {
  const pairs = new Map<string, [string, string]>();
  for (const [name, value] of tags) if (value !== undefined) pairs.set(JSON.stringify([name, value]), [name, value]);
  return [...pairs.values()];
}

/** Envelope and rumor operations of one SQLite transaction on the native tables. */
export class NativeTables {
  private writes = 0;

  constructor(private readonly run: Run) {}

  async getEnvelope(partition: string, id: string): Promise<EnvelopeRow | undefined> {
    const [row] = await this.run(`SELECT ${envelopeColumns} FROM envelopes e WHERE e.partition = ? AND e.id = ?`, [
      partition,
      id,
    ]);
    return row && envelopeRow(row);
  }

  async getRumor(partition: string, id: string): Promise<RumorRow | undefined> {
    const [row] = await this.run(`SELECT ${rumorColumns} FROM rumors r WHERE r.partition = ? AND r.id = ?`, [
      partition,
      id,
    ]);
    return row && rumorRow(row);
  }

  async putEnvelope(row: EnvelopeRow): Promise<void> {
    this.writes++;
    const { partition, id, rumorId, addedRevision, value } = row;
    const wrapOrder = -value.wrapCreatedAt;
    await this.run(
      `INSERT OR REPLACE INTO envelopes (partition, id, rumor_id, added_revision, wrap_order, ms_order, wrap_address,
        plane_type, channel_id, epoch, disposition, author, held, expires_at, value)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        partition,
        id,
        rumorId,
        addedRevision,
        wrapOrder,
        -value.ms,
        value.wrapAddress,
        value.plane.type,
        value.plane.channelId ?? "",
        value.plane.epoch ?? null,
        value.projection.disposition,
        value.author,
        Number(hasHeldSource(value)),
        value.expiresAt ?? null,
        JSON.stringify(value),
      ],
    );
    await this.run("DELETE FROM envelope_sources WHERE partition = ? AND wrap_id = ?", [partition, id]);
    const sources = [...new Set(value.sources.map(sourceKey))];
    if (sources.length) {
      await this.run(
        `INSERT OR IGNORE INTO envelope_sources (partition, source, wrap_order, wrap_id) VALUES ${
          sources.map(() => "(?, ?, ?, ?)").join(", ")
        }`,
        sources.flatMap((source) => [partition, source, wrapOrder, id]),
      );
    }
  }

  async putRumor(row: RumorRow): Promise<void> {
    this.writes++;
    const { partition, id, addedRevision, ms, value } = row;
    await this.run(
      `INSERT OR REPLACE INTO rumors (partition, id, added_revision, ms, created_at, created_order, ms_order, pubkey,
        kind, value) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        partition,
        id,
        addedRevision,
        ms,
        value.created_at,
        -value.created_at,
        -ms,
        value.pubkey,
        value.kind,
        JSON.stringify(value),
      ],
    );
    await this.run("DELETE FROM rumor_tags INDEXED BY rumor_tags_by_rumor WHERE partition = ? AND rumor_id = ?", [
      partition,
      id,
    ]);
    const pairs = tagPairs(value.tags);
    // Bounded statement size: 6 parameters per tag row.
    for (let start = 0; start < pairs.length; start += 128) {
      const batch = pairs.slice(start, start + 128);
      await this.run(
        `INSERT OR IGNORE INTO rumor_tags (partition, name, value, created_order, ms_order, rumor_id) VALUES ${
          batch.map(() => "(?, ?, ?, ?, ?, ?)").join(", ")
        }`,
        batch.flatMap(([name, tagValue]) => [partition, name, tagValue, -value.created_at, -ms, id]),
      );
    }
  }

  async deleteEnvelope(partition: string, id: string): Promise<void> {
    this.writes++;
    await this.run("DELETE FROM envelope_sources WHERE partition = ? AND wrap_id = ?", [partition, id]);
    await this.run("DELETE FROM envelopes WHERE partition = ? AND id = ?", [partition, id]);
  }

  async deleteRumor(partition: string, id: string): Promise<void> {
    this.writes++;
    await this.run("DELETE FROM rumor_tags INDEXED BY rumor_tags_by_rumor WHERE partition = ? AND rumor_id = ?", [
      partition,
      id,
    ]);
    await this.run("DELETE FROM rumors WHERE partition = ? AND id = ?", [partition, id]);
  }

  /** Count rows of a partition, or check one primary key, without reading payloads. */
  async countPrimary(table: "envelopes" | "rumors", prefix: Key): Promise<number> {
    const [partition, id] = prefix;
    const [row] = await this.run(
      `SELECT COUNT(1) AS total FROM ${table} WHERE partition = ?${id === undefined ? "" : " AND id = ?"}`,
      id === undefined ? [partition] : [partition, id],
    );
    return integer(row?.total ?? 0);
  }

  /** Walk a partition in primary-key order, `[partition, id]`, strictly after `after`. */
  async *scanPrimary(
    table: "envelopes" | "rumors",
    partition: string,
    after?: Key,
  ): AsyncGenerator<{ key: Key; row: EnvelopeRow | RumorRow }> {
    const envelopes = table === "envelopes";
    const plan: Plan = {
      from: envelopes ? "envelopes e" : "rumors r",
      where: [`${envelopes ? "e" : "r"}.partition = ?`],
      params: [partition],
      order: [`${envelopes ? "e" : "r"}.id`],
    };
    const map = (row: Record<string, unknown>): EnvelopeRow | RumorRow => envelopes ? envelopeRow(row) : rumorRow(row);
    const columns = envelopes ? envelopeColumns : rumorColumns;
    for await (
      const { key, row } of walk(
        this.run,
        plan,
        columns,
        map,
        () => this.writes,
        (row) => this.reread(table, row),
        after && after.length > 1 ? [after[1]] : undefined,
      )
    ) {
      yield { key: [partition, ...key], row: row! };
    }
  }

  envelopeRange(range: EnvelopeRange, after?: Key): AsyncGenerator<RangeEntry<EnvelopeRow>> {
    return walk(
      this.run,
      envelopePlan(range),
      envelopeColumns,
      envelopeRow,
      () => this.writes,
      (row) => this.reread("envelopes", row),
      after,
    );
  }

  rumorRange(range: RumorRange, after?: Key): AsyncGenerator<RangeEntry<RumorRow>> {
    return walk(
      this.run,
      rumorPlan(range),
      rumorColumns,
      rumorRow,
      () => this.writes,
      (row) => this.reread("rumors", row),
      after,
    );
  }

  async countRumors(range: RumorRange): Promise<number> {
    const plan = rumorPlan(range);
    const [row] = await this.run(
      `SELECT COUNT(1) AS total FROM ${plan.from} WHERE ${plan.where.join(" AND ")}`,
      plan.params,
    );
    return integer(row?.total ?? 0);
  }

  async countFilteredRumors(range: RumorRange, filters: readonly Filter[]): Promise<number> {
    const branches = filters.filter((f) => !f.search && f.limit !== 0).map((f) => filteredIds(range, f));
    if (!branches.length) return 0;
    const [row] = await this.run(
      `SELECT COUNT(*) AS total FROM (${branches.map(([sql]) => sql).join(" UNION ")})`,
      branches.flatMap(([, params]) => params),
    );
    return integer(row.total);
  }

  private async reread(
    table: "envelopes" | "rumors",
    row: Record<string, unknown>,
  ): Promise<Record<string, unknown> | undefined> {
    const [current] = await this.run(
      `SELECT ${table === "envelopes" ? envelopeColumns : rumorColumns} FROM ${table} ${
        table === "envelopes" ? "e" : "r"
      } WHERE partition = ? AND id = ?`,
      [row.partition as string, row.id as string],
    );
    return current;
  }
}
