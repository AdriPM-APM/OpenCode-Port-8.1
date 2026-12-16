export * as HistoryStorage from "./history-storage.js"

import { eq, sql } from "drizzle-orm"
import { Clock, Effect, Schema } from "effect"
import type { Database } from "../database/database.js"
import { KVTable } from "../kv/sql.js"
import { HistoryCodec } from "./history-codec.js"

type Db = Database.Interface["db"]
const key = "session.history.zstd.v1"
const State = Schema.Struct({
  phase: Schema.Literals(["off", "packing", "paused", "ready", "restoring", "failed"]),
  direction: Schema.Literals(["pack", "restore"]),
  revision: Schema.Int,
  inline: Schema.Boolean,
  cursor: Schema.Number,
  scanned: Schema.Number,
  total: Schema.Number,
  changed: Schema.Number,
  errors: Schema.Number.pipe(Schema.withDecodingDefaultKey(Effect.succeed(0))),
  before: Schema.Number,
  after: Schema.Number,
  elapsed: Schema.Number,
})
export type State = typeof State.Type
const initial: State = {
  phase: "off",
  direction: "pack",
  revision: 0,
  inline: false,
  cursor: 0,
  scanned: 0,
  total: 0,
  changed: 0,
  errors: 0,
  before: 0,
  after: 0,
  elapsed: 0,
}
const read = Schema.decodeUnknownSync(State)
export const state = Effect.fnUntraced(function* (db: Db) {
  const row = yield* db
    .select({ value: KVTable.value })
    .from(KVTable)
    .where(eq(KVTable.key, key))
    .get()
    .pipe(Effect.orDie)
  return row ? read(row.value) : initial
})

const save = (db: Db, value: State) =>
  db
    .insert(KVTable)
    .values({ key, value })
    .onConflictDoUpdate({ target: KVTable.key, set: { value } })
    .run()
    .pipe(Effect.orDie, Effect.asVoid)

export const report = Effect.fnUntraced(function* (db: Db) {
  const current = yield* state(db)
  const size = yield* db
    .get<{ file: number; free: number }>(
      sql`
    SELECT page_size * page_count AS file, page_size * freelist_count AS free
    FROM pragma_page_size, pragma_page_count, pragma_freelist_count`,
    )
    .pipe(Effect.orDie)
  const { cursor, inline, ...publicState } = current
  return { ...publicState, file: size?.file ?? 0, free: size?.free ?? 0 }
})

export type Action = "enable" | "disable" | "pause" | "resume" | "restore"
export const change = (db: Db, action: Action, allowPack = true) =>
  db
    .transaction(() =>
      Effect.gen(function* () {
        const current = yield* state(db)
        // Resume follows the durable direction. Check it in the same transaction as the transition.
        if (!allowPack && (action === "enable" || (action === "resume" && current.direction === "pack")))
          return "disabled" as const
        const revision = current.revision + 1
        if (action === "disable") {
          if (current.phase === "restoring" || current.direction === "restore") return
          return yield* save(db, { ...current, revision, phase: "off" })
        }
        if (action === "pause") {
          if (current.phase === "packing" || current.phase === "restoring")
            yield* save(db, { ...current, revision, phase: "paused" })
          return
        }
        if (action === "resume") {
          if (current.phase === "failed" && current.errors > 0) {
            // Revisit the records that failed verification after the caller repairs them.
            yield* save(db, {
              ...current,
              revision,
              inline: false,
              cursor: 0,
              scanned: 0,
              errors: 0,
              phase: current.direction === "pack" ? "packing" : "restoring",
            })
            return
          }
          if (current.phase === "paused" || current.phase === "failed")
            yield* save(db, { ...current, revision, phase: current.direction === "pack" ? "packing" : "restoring" })
          return
        }
        if (action === "enable" && (current.phase !== "off" || (current.direction === "restore" && current.errors > 0)))
          return
        if (action === "restore" && current.phase !== "off" && current.phase !== "failed") return
        const count = yield* db.get<{ n: number }>(
          sql`SELECT (SELECT count(*) FROM session_part)+(SELECT count(*) FROM session_message) AS n`,
        )
        // Packing metrics cover verified rewrites since the last restore. A new
        // scan skips previously packed rows, even after disabling and re-enabling.
        const previous = action === "enable" && current.direction === "pack" ? current : initial
        yield* save(db, {
          ...initial,
          revision,
          changed: previous.changed,
          before: previous.before,
          after: previous.after,
          elapsed: previous.elapsed,
          total: count?.n ?? 0,
          phase: action === "enable" ? "packing" : "restoring",
          direction: action === "enable" ? "pack" : "restore",
        })
      }),
    )
    .pipe(Effect.orDie)

type Row = { rid: number; data: string | null }
type Update = { rid: number; data: string; next: string }

// A malformed parent cannot prove settlement. Count its error once in the inline pass.
const completed = sql`CASE WHEN json_valid(m.data) THEN json_extract(m.data,'$.time.completed') IS NOT NULL END`

// Scan a bounded number of physical rows, even on a database with no candidates.
// Do not send huge attachments or uncompleted steps to the codec.
function rows(db: Db, s: State, messageID?: string) {
  const table = s.inline ? sql`session_message` : sql`session_part`
  const where =
    messageID === undefined
      ? sql`r.rowid > ${s.cursor}`
      : s.inline
        ? sql`r.id = ${messageID}`
        : sql`r.message_id = ${messageID} AND r.rowid > ${s.cursor}`
  const candidate =
    s.direction === "restore"
      ? sql`instr(r.data, '"_oc_zstd"')`
      : sql`length(CAST(r.data AS blob)) BETWEEN 256 AND ${HistoryCodec.maxBytes} AND ${
          s.inline
            ? sql`r.type = 'assistant' AND CASE WHEN json_valid(r.data)
                THEN json_extract(r.data,'$.time.completed') IS NOT NULL AND json_array_length(r.data,'$.content') > 0
                ELSE 1 END`
            : sql`r.type IN ('tool','reasoning') AND EXISTS (
        SELECT 1 FROM session_message m WHERE m.id = r.message_id AND m.type = 'assistant'
          AND ${completed})`
        }`
  // Bound the bytes crossing the driver too. Always admit the first candidate,
  // even if that one row exceeds the batch budget. Restore has no input cap:
  // an envelope may have grown since its content was packed.
  return db
    .all<Row>(
      sql`WITH batch AS MATERIALIZED (
      SELECT r.rowid AS rid, CASE WHEN ${candidate} THEN length(CAST(r.data AS blob)) ELSE 0 END AS bytes
      FROM ${table} r WHERE ${where} ORDER BY r.rowid LIMIT 64
    ), budget AS (
      SELECT rid, bytes, sum(bytes) OVER (ORDER BY rid) - bytes AS prior FROM batch
    )
    SELECT rid, CASE WHEN bytes > 0 THEN (SELECT data FROM ${table} WHERE rowid=rid) END AS data
    FROM budget WHERE prior < 524288 ORDER BY rid`,
    )
    .pipe(Effect.orDie)
}

const prepare = Effect.fnUntraced(function* (s: State, batch: Row[]) {
  const pending: Update[] = []

  let cursor = s.cursor
  let scanned = 0
  let rewritten = 0
  let errors = 0
  for (const row of batch) {
    cursor = row.rid
    scanned++
    if (!row.data) continue
    const raw = row.data
    const next = yield* Effect.tryPromise({
      try: async () =>
        s.direction === "restore" ? HistoryCodec.restore(raw, s.inline) : HistoryCodec.encode(raw, s.inline),
      catch: (cause) => cause,
    }).pipe(
      Effect.catch((cause) => {
        if (!(cause instanceof HistoryCodec.CodecError)) return Effect.die(cause)
        // Keep the bad row untouched, but still restore all other readable rows.
        errors++
        return Effect.succeed(undefined)
      }),
    )
    if (!next) continue
    pending.push({ rid: row.rid, data: raw, next })
    rewritten += Buffer.byteLength(next)
    if (rewritten >= 512 * 1024) break
  }
  return { cursor, scanned, pending, errors }
})

// Compression runs outside the write lock. A command or another worker invalidates
// outstanding work. Match the exact source bytes so a concurrent edit always wins.
const apply = Effect.fnUntraced(function* (db: Db, s: State, updates: Update[]) {
  const parent =
    s.inline || s.direction === "restore"
      ? sql``
      : sql`AND EXISTS (SELECT 1 FROM session_message m WHERE m.id=session_part.message_id AND ${completed})`
  const table = s.inline ? sql`session_message` : sql`session_part`
  const totals = { before: 0, after: 0, changed: 0 }
  for (const row of updates) {
    const updated = yield* db
      .get<{ rid: number }>(
        sql`UPDATE ${table} SET data=${row.next}
      WHERE rowid=${row.rid} AND data=${row.data} ${parent} RETURNING rowid AS rid`,
      )
      .pipe(Effect.orDie)
    if (!updated) continue
    totals.before += Buffer.byteLength(row.data)
    totals.after += Buffer.byteLength(row.next)
    totals.changed++
  }
  return totals
})

export const active = (s: State) => s.phase === "packing" || s.phase === "restoring"
export const step = Effect.fn("HistoryStorage.step")(function* (db: Db, s: State) {
  if (!active(s)) return
  const start = yield* Clock.currentTimeMillis
  const batch = yield* rows(db, s)
  const work = yield* prepare(s, batch)
  yield* db
    .transaction(() =>
      Effect.gen(function* () {
        const current = yield* state(db)
        if (current.revision !== s.revision) return
        const totals = yield* apply(db, s, work.pending)
        // An envelope update can preserve packed content. Re-read a contested restore batch.
        const contested = s.direction === "restore" && totals.changed !== work.pending.length
        const done = batch.length === 0 && s.inline
        const errors = s.errors + (contested ? 0 : work.errors)
        const next: State = {
          ...s,
          errors,
          revision: s.revision + 1,
          inline: s.inline || batch.length === 0,
          cursor: contested ? s.cursor : batch.length === 0 ? 0 : work.cursor,
          phase: done ? (s.direction === "pack" ? "ready" : "off") : s.phase,
          scanned: contested ? s.scanned : s.scanned + work.scanned,
          changed: s.changed + totals.changed,
          before: s.before + totals.before,
          after: s.after + totals.after,
          elapsed: s.elapsed + Math.max(0, (yield* Clock.currentTimeMillis) - start),
        }
        // Keep final restoration totals visible even when the last batch finishes between polls.
        yield* save(db, next)
      }),
    )
    .pipe(Effect.orDie)
})

export const failed = (db: Db, revision: number) =>
  db
    .transaction(() =>
      Effect.gen(function* () {
        const s = yield* state(db)
        if (s.revision === revision) yield* save(db, { ...s, phase: "failed", revision: revision + 1 })
      }),
    )
    .pipe(Effect.orDie)

// A completed step may be behind the scan cursor. Never wait for compression in the projector.
export const settled = Effect.fn("HistoryStorage.settled")(function* (db: Db, messageID: string) {
  const s = yield* state(db)
  if (s.phase !== "packing" && s.phase !== "ready") return
  for (const inline of [false, true]) {
    let cursor = 0
    while (true) {
      const started = yield* Clock.currentTimeMillis
      const current = { ...s, inline, cursor }
      const batch = yield* rows(db, current, messageID)
      if (!batch.length) break
      const work = yield* prepare(current, batch)
      cursor = work.cursor
      // The migration scan counts verification failures once per physical row.
      // Terminal events can revisit the same damaged row several times.
      if (work.pending.length)
        yield* db
          .transaction(() =>
            Effect.gen(function* () {
              const latest = yield* state(db)
              if (latest.phase !== "packing" && latest.phase !== "ready") return
              const totals = yield* apply(db, current, work.pending)
              if (totals.changed)
                yield* save(db, {
                  ...latest,
                  elapsed: latest.elapsed + Math.max(0, (yield* Clock.currentTimeMillis) - started),
                  revision: latest.revision + 1,
                  changed: latest.changed + totals.changed,
                  before: latest.before + totals.before,
                  after: latest.after + totals.after,
                })
            }),
          )
          .pipe(Effect.orDie)
      if (inline) break
      yield* Effect.yieldNow
    }
  }
})

export const forked = Effect.fn("HistoryStorage.forked")(function* (db: Db, sessionID: string) {
  let cursor = 0
  while (true) {
    const current = yield* state(db)
    if (current.phase !== "ready" && current.phase !== "packing") return
    const messages = yield* db
      .all<{ id: string; seq: number }>(
        sql`SELECT id,seq FROM session_message WHERE session_id=${sessionID}
      AND seq>=${cursor} AND type='assistant' ORDER BY seq LIMIT 32`,
      )
      .pipe(Effect.orDie)
    if (!messages.length) return
    for (const message of messages) {
      yield* settled(db, message.id)
      cursor = message.seq + 1
    }
    yield* Effect.sleep("5 millis")
  }
})

// An execution may have settled its final assistant without a Step.Ended.
// Use the idle marker's sequence so later steps cannot hide the interrupted one.
export const ended = Effect.fn("HistoryStorage.ended")(function* (db: Db, sessionID: string, idleID: string) {
  const s = yield* state(db)
  if (s.phase !== "ready" && s.phase !== "packing") return
  const message = yield* db
    .get<{ id: string }>(
      sql`SELECT id FROM session_message
    WHERE session_id=${sessionID} AND type='assistant'
    AND seq < (SELECT seq FROM session_message WHERE id=${idleID})
    ORDER BY seq DESC LIMIT 1`,
    )
    .pipe(Effect.orDie)
  if (message) yield* settled(db, message.id)
})
