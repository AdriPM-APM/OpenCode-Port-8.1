import { expect } from "bun:test"
import { Effect } from "effect"
import { sql } from "drizzle-orm"
import { HistoryStorage } from "@opencode/core/session/history-storage"
import { TestDatabase } from "./lib/database"
import { testEffect } from "./lib/effect"
import { fixture } from "./fixture/history-storage"

const it = testEffect(TestDatabase.layer)
it.live("pack, pause, resume and restore mixed history without changing replay", () =>
  Effect.gen(function* () {
    const f = yield* fixture
    const before = yield* f.raw
    const full = yield* f.read
    yield* f.change("enable")
    yield* f.tick
    expect((yield* f.raw)?.part).toContain("_oc_zstd")
    yield* f.change("pause")
    // The first v1 migration checkpoints predate the per-row error counter.
    yield* f.db.run(sql`UPDATE kv SET value=json_remove(value,'$.errors') WHERE key='session.history.zstd.v1'`)
    expect(yield* HistoryStorage.report(f.db)).toMatchObject({ phase: "paused", errors: 0, changed: 1 })
    expect((yield* f.finish).phase).toBe("paused")
    expect(yield* f.read).toBe(full)
    yield* f.change("resume")
    const done = yield* f.finish
    expect(done.phase).toBe("ready")
    expect(done.changed).toBe(2)
    expect(done.before).toBeGreaterThan(done.after)
    expect((yield* HistoryStorage.report(f.db)).file).toBeGreaterThan(0)
    expect(yield* f.read).toBe(full)
    yield* f.change("disable")
    expect(yield* f.read).toBe(full)
    yield* f.change("enable")
    expect(yield* f.finish).toMatchObject({
      phase: "ready",
      changed: done.changed,
      before: done.before,
      after: done.after,
    })
    yield* f.change("disable")
    yield* f.change("restore")
    expect(yield* f.finish).toMatchObject({
      phase: "off",
      direction: "restore",
      errors: 0,
      changed: done.changed,
      before: done.after,
      after: done.before,
    })
    expect(yield* f.raw).toEqual(before)
    yield* f.change("enable")
    expect(yield* f.finish).toMatchObject({ phase: "ready", direction: "pack", changed: done.changed })
  }),
)

it.live("recovery mode only resumes a restore", () =>
  Effect.gen(function* () {
    const f = yield* fixture
    yield* f.change("enable")
    yield* f.tick
    yield* f.change("pause")
    expect(yield* HistoryStorage.change(f.db, "resume", false)).toBe("disabled")
    expect(yield* f.finish).toMatchObject({ phase: "paused", direction: "pack" })
    yield* HistoryStorage.change(f.db, "disable", false)
    yield* HistoryStorage.change(f.db, "restore", false)
    yield* f.change("pause")
    yield* HistoryStorage.change(f.db, "resume", false)
    expect(yield* f.finish).toMatchObject({ phase: "off", direction: "restore", errors: 0, changed: 1 })
    expect((yield* f.raw)?.part).toBe(f.original)
  }),
)

it.live("rejects stale writes, streams and corrupted frames", () =>
  Effect.gen(function* () {
    const f = yield* fixture
    yield* f.change("enable")
    const stale = yield* HistoryStorage.state(f.db)
    yield* f.change("disable")
    yield* HistoryStorage.step(f.db, stale)
    yield* HistoryStorage.settled(f.db, f.id)
    yield* HistoryStorage.forked(f.db, f.sid)
    expect((yield* f.raw)?.part).toBe(f.original)
    expect((yield* f.raw)?.message).not.toContain("_oc_zstd")
    yield* f.db.run("UPDATE session_message SET data=json_remove(data, '$.time.completed')")
    yield* f.change("enable")
    expect((yield* f.finish).changed).toBe(0)
    yield* f.db.run("UPDATE session_message SET data=json_set(data, '$.time.completed',3)")
    yield* HistoryStorage.settled(f.db, f.id)
    yield* f.db.run(sql`UPDATE session_part SET data=json_set(data,'$._oc_zstd.sha256','broken')`)
    yield* f.change("disable")
    yield* f.change("enable")
    expect(yield* f.finish).toMatchObject({ phase: "ready", errors: 1 })
    yield* HistoryStorage.settled(f.db, f.id)
    yield* HistoryStorage.forked(f.db, f.sid)
    expect((yield* HistoryStorage.report(f.db)).errors).toBe(1)
    yield* f.change("disable")
    yield* f.change("restore")
    const bytes = yield* f.raw
    expect(yield* f.finish).toMatchObject({ phase: "off", direction: "restore", errors: 1, changed: 1 })
    yield* f.change("enable")
    expect(yield* f.finish).toMatchObject({ phase: "off", direction: "restore", errors: 1, changed: 1 })
    expect((yield* f.raw)?.part).toEqual(bytes?.part)
    expect((yield* f.raw)?.message).not.toContain("_oc_zstd")
    yield* f.db.run(sql`UPDATE session_part SET data=${f.original}`)
    yield* f.change("restore")
    expect(yield* f.finish).toMatchObject({ phase: "off", errors: 0 })
  }),
)

it.live("skips a malformed assistant envelope without stopping later rows", () =>
  Effect.gen(function* () {
    const f = yield* fixture
    const broken = `{"time":{"completed":3},"content":[{"text":"${"x".repeat(512)}`
    yield* f.db.run(sql`INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
      VALUES('msg_broken',${f.sid},'assistant',2,1,3,${broken})`)
    yield* f.db.run(sql`INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data)
      VALUES('msg_broken',${f.sid},0,'tool',1,2,${f.original})`)
    yield* f.change("enable")
    expect(yield* f.finish).toMatchObject({ phase: "ready", changed: 2, errors: 1 })
    const row = yield* f.db.get<{ part: string; message: string }>(
      sql`SELECT p.data part,m.data message FROM session_part p JOIN session_message m ON p.message_id=m.id
      WHERE m.id='msg_broken'`,
    )
    expect(row).toEqual({ part: f.original, message: broken })
  }),
)
