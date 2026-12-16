import path from "node:path"
import { describe, expect } from "bun:test"
import { asc, eq, sql } from "drizzle-orm"
import { Effect, Layer } from "effect"
import { Agent } from "@opencode/core/agent"
import { BlobStore } from "@opencode/core/blob-store"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Model } from "@opencode/core/model"
import { Provider } from "@opencode/core/provider"
import { Session } from "@opencode/core/session"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionBlob } from "@opencode/core/session/blob"
import { SessionHistory } from "@opencode/core/session/history"
import { HistoryStorage } from "@opencode/core/session/history-storage"
import { HistoryWorker } from "@opencode/core/session/history-worker"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionMessageTable, SessionPartTable } from "@opencode/core/session/sql"
import { SessionStore } from "@opencode/core/session/store"
import { Money } from "@opencode/schema/money"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { attach, fixture } from "./fixture/history-storage"
import { tmpdirScoped } from "./fixture/tmpdir"
import { TestDatabase } from "./lib/database"
import { testEffect } from "./lib/effect"

const memory = testEffect(TestDatabase.layer)

const nodes = LayerNode.group([
  Database.node,
  Bus.node,
  SessionProjector.node,
  SessionInbox.node,
  SessionStore.node,
  BlobStore.node,
  HistoryWorker.node,
])
const projected = testEffect(
  AppNodeBuilder.build(nodes, [TestDatabase.replacement, Bus.node.replace(Bus.configured({ persist: true }))]),
)

// The worker compresses off the caller's fiber, so its result is awaited against a real deadline.
const eventually = <A, E, R>(effect: Effect.Effect<A, E, R>, done: (value: A) => boolean) =>
  Effect.gen(function* () {
    while (true) {
      const value = yield* effect
      if (done(value)) return value
      yield* Effect.sleep("5 millis")
    }
  }).pipe(Effect.timeout("15 seconds"), Effect.orDie)

const packed = (raw: string | undefined) => raw?.includes('"_oc_zstd"') ?? false

describe("HistoryStorage on SQLite", () => {
  memory.live("reads packed rows through Drizzle and keeps the fields SQL readers query", () =>
    Effect.gen(function* () {
      const f = yield* fixture
      const part = JSON.parse(f.original)
      const before = yield* SessionHistory.load(f.db, f.sid, "latest")
      const message = yield* f.db.select().from(SessionMessageTable).get()
      yield* f.change("enable")
      expect((yield* f.finish).phase).toBe("ready")
      const raw = yield* f.raw
      expect(packed(raw?.part)).toBeTrue()
      expect(packed(raw?.message)).toBeTrue()

      // Full selects, partial selects and returning() all decode; the driver row stays packed.
      expect((yield* f.db.select().from(SessionPartTable).get())?.data).toEqual(part)
      expect((yield* f.db.select({ data: SessionPartTable.data }).from(SessionPartTable).get())?.data).toEqual(part)
      expect((yield* f.db.select().from(SessionMessageTable).get())?.data).toEqual(message!.data)
      expect(yield* SessionHistory.load(f.db, f.sid, "latest")).toEqual(before)
      expect(yield* SessionHistory.incompleteAssistants(f.db, f.sid)).toEqual([])

      // Stats, restart recovery and the projector read these paths with json_extract, never through the codec.
      expect(
        yield* f.db.get(sql`SELECT json_valid(data) valid, json_extract(data,'$.name') name,
          json_extract(data,'$.state.status') status, json_extract(data,'$.state.metadata.jobID') job,
          json_extract(data,'$.time.created') created, json_extract(data,'$.time.completed') completed
          FROM session_part`),
      ).toEqual({ valid: 1, name: "execute", status: "completed", job: "job_test", created: 1, completed: 2 })
      expect(
        yield* f.db
          .get(sql`SELECT json_extract(data,'$.time.completed') completed, json_extract(data,'$.model.id') model,
          json_array_length(data,'$.content') parts, json_extract(data,'$.content[0].text') text,
          json_extract(data,'$.content[1].type') type, json_extract(data,'$.content[1].text') hidden
          FROM session_message`),
      ).toEqual({ completed: 3, model: "x", parts: 2, text: "stay searchable", type: "reasoning", hidden: null })

      // The projector's envelope update carries stored content over with json_set, frames included.
      const { content: _, ...envelope } = message!.data as Record<string, unknown>
      yield* f.db
        .update(SessionMessageTable)
        .set({
          data: sql`json_set(${JSON.stringify({ ...envelope, finish: "stop" })}, '$.content', json(coalesce(json_extract(${SessionMessageTable.data}, '$.content'), '[]')))`,
        })
        .where(eq(SessionMessageTable.id, f.id))
        .run()
      expect(packed((yield* f.raw)?.message)).toBeTrue()
      expect((yield* f.db.select().from(SessionMessageTable).get())?.data).toEqual({
        ...message!.data,
        finish: "stop",
      })

      // An ordinary Drizzle write stores plain JSON again, byte for byte, and a settled message is repacked.
      const written = yield* f.db
        .update(SessionPartTable)
        .set({ data: part })
        .where(eq(SessionPartTable.message_id, f.id))
        .returning({ data: SessionPartTable.data })
        .get()
      expect(written?.data).toEqual(part)
      expect((yield* f.raw)?.part).toBe(f.original)
      yield* HistoryStorage.settled(f.db, f.id)
      expect(packed((yield* f.raw)?.part)).toBeTrue()
      expect((yield* f.db.select().from(SessionPartTable).get())?.data).toEqual(part)
    }),
  )

  memory.live("resumes packing and restoring from a database file reopened after each interruption", () =>
    Effect.gen(function* () {
      const filename = path.join((yield* tmpdirScoped()).path, "history.db")
      const database = Database.layer({ path: filename }).pipe(
        Layer.provide(Layer.succeed(Global.Service, Global.make({ data: path.dirname(filename) }))),
      )
      const resume = (phase: "ready" | "off") =>
        Effect.gen(function* () {
          const worker = yield* HistoryWorker.Service
          return yield* eventually(worker.report, (report) => report.phase === phase)
        }).pipe(Effect.provide(AppNodeBuilder.build(nodes, [Database.node.replace(database)])), Effect.scoped)
      // One process lifetime: the connection closes with the scope, so the next one reads what reached the file.
      const lifetime = <A, E>(body: (f: ReturnType<typeof attach>) => Effect.Effect<A, E, Database.Service>) =>
        Effect.gen(function* () {
          return yield* body(attach((yield* Database.Service).db))
        }).pipe(Effect.provide(database), Effect.scoped)

      const seeded = yield* Effect.gen(function* () {
        const f = yield* fixture
        const seeded = { raw: yield* f.raw, read: yield* f.read }
        yield* f.change("enable")
        yield* f.tick
        return seeded
      }).pipe(Effect.provide(database), Effect.scoped)

      yield* lifetime((f) =>
        Effect.gen(function* () {
          const state = yield* HistoryStorage.state(f.db)
          expect(state).toMatchObject({ phase: "packing", direction: "pack", changed: 1 })
          expect(state.cursor).toBeGreaterThan(0)
          expect(packed((yield* f.raw)?.part)).toBeTrue()
          expect((yield* f.raw)?.message).toBe(seeded.raw!.message)
          expect(yield* f.read).toBe(seeded.read)
        }),
      )
      expect(yield* resume("ready")).toMatchObject({ changed: 2, errors: 0 })

      yield* lifetime((f) =>
        Effect.gen(function* () {
          expect((yield* HistoryStorage.state(f.db)).phase).toBe("ready")
          expect(packed((yield* f.raw)?.message)).toBeTrue()
          expect(yield* f.read).toBe(seeded.read)
          expect((yield* HistoryStorage.report(f.db)).file).toBeGreaterThan(0)
          yield* f.change("disable")
          yield* f.change("restore")
          yield* f.tick
        }),
      )

      yield* lifetime((f) =>
        Effect.gen(function* () {
          expect(yield* HistoryStorage.state(f.db)).toMatchObject({ phase: "restoring", direction: "restore" })
          expect((yield* f.raw)?.part).toBe(seeded.raw!.part)
          expect(packed((yield* f.raw)?.message)).toBeTrue()
          expect(yield* f.read).toBe(seeded.read)
        }),
      )
      expect(yield* resume("off")).toMatchObject({ changed: 2, errors: 0 })

      yield* lifetime((f) =>
        Effect.gen(function* () {
          expect(yield* f.raw).toEqual(seeded.raw)
          expect(yield* f.read).toBe(seeded.read)
        }),
      )
    }),
  )

  projected.live("packed tools keep original media bytes on page, expansion and restore", () =>
    Effect.gen(function* () {
      const f = yield* fixture
      const store = yield* SessionStore.Service
      const data = Buffer.from("synthetic document contents")
      const uri = `data:application/pdf;base64,${data.toString("base64")}`
      const text = "output".repeat(4096)
      const split = SessionBlob.split({
        type: "tool",
        id: "test",
        name: "execute",
        time: { created: 1, completed: 2 },
        state: {
          status: "completed",
          input: { code: "report()" },
          content: [
            { type: "text", text },
            { type: "file", uri, mime: "application/pdf" },
          ],
        },
      })
      expect(split.moved).toBeTrue()
      yield* SessionBlob.save(split.blobs)
      yield* f.db.run(sql`UPDATE session_part SET data=${JSON.stringify(split.data)}`)
      yield* SessionBlob.recordRefs(f.db, { sessionID: f.sid, messageID: f.id, seq: 1 }, split.data)
      const before = yield* f.raw
      const check = Effect.gen(function* () {
        const refs = yield* store.messagesWithRefs({ sessionID: f.sid, lazy: true })
        expect(JSON.stringify(refs)).toContain(`media:${split.blobs[0]!.hash}`)
        const expanded = yield* store.message(f.id)
        expect(JSON.stringify(expanded)).toContain(uri)
        expect((yield* SessionBlob.read(f.db, split.blobs[0]!.hash))?.data).toEqual(data)
      })
      yield* check
      yield* f.change("enable")
      yield* f.finish
      expect(packed((yield* f.raw)?.part)).toBeTrue()
      yield* check
      yield* f.change("disable")
      yield* f.change("restore")
      yield* f.finish
      expect(yield* f.raw).toEqual(before)
      yield* check
    }),
  )
  projected.live("shutdown leaves a step live; a user interruption settles it for packing", () =>
    Effect.gen(function* () {
      const f = yield* fixture
      const bus = yield* Bus.Service
      const worker = yield* HistoryWorker.Service
      yield* worker.change("enable", true)
      yield* eventually(worker.report, (report) => report.phase === "ready")
      const step = { sessionID: f.sid, assistantMessageID: SessionMessage.ID.make("msg_history_interrupted") }
      yield* bus.publish(SessionEvent.Step.Started, {
        ...step,
        agent: Agent.defaultID,
        model: { id: Model.ID.make("model"), providerID: Provider.ID.make("provider") },
        started: 4,
      })
      yield* bus.publish(SessionEvent.Tool.Input.Started, { ...step, id: "call_log", name: "shell" })
      yield* bus.publish(SessionEvent.Tool.Called, {
        ...step,
        id: "call_log",
        input: { command: "echo hello" },
        executed: true,
      })
      yield* bus.publish(SessionEvent.Tool.Success, {
        ...step,
        id: "call_log",
        content: [{ type: "text", text: "complete".repeat(1024) }],
        executed: true,
      })
      const row = f.db.get<{ data: string }>(
        sql`SELECT data FROM session_part WHERE message_id=${step.assistantMessageID}`,
      )
      yield* bus.publish(SessionEvent.Execution.Interrupted, { sessionID: f.sid, reason: "shutdown" })
      yield* HistoryStorage.settled(f.db, step.assistantMessageID)
      expect(packed((yield* row)?.data)).toBeFalse()
      yield* bus.publish(SessionEvent.Execution.Interrupted, { sessionID: f.sid, reason: "user" })
      const after = yield* eventually(row, (item) => packed(item?.data))
      expect(packed(after?.data)).toBeTrue()
    }),
  )

  projected.live("packs a projected step once it ends and forks the packed history unchanged", () =>
    Effect.gen(function* () {
      const f = yield* fixture
      const bus = yield* Bus.Service
      const store = yield* SessionStore.Service
      const worker = yield* HistoryWorker.Service
      yield* worker.change("enable", true)
      yield* eventually(worker.report, (report) => report.phase === "ready")

      const assistantMessageID = SessionMessage.ID.make("msg_history_step")
      const output = "line of tool output\n".repeat(4096)
      const step = { sessionID: f.sid, assistantMessageID }
      yield* bus.publish(SessionEvent.Step.Started, {
        ...step,
        agent: Agent.defaultID,
        model: { id: Model.ID.make("model"), providerID: Provider.ID.make("provider") },
        started: 4,
      })
      yield* bus.publish(SessionEvent.Text.Started, { ...step, ordinal: 0 })
      yield* bus.publish(SessionEvent.Text.Ended, { ...step, ordinal: 0, text: "reading" })
      yield* bus.publish(SessionEvent.Tool.Input.Started, { ...step, id: "call_read", name: "read" })
      yield* bus.publish(SessionEvent.Tool.Called, {
        ...step,
        id: "call_read",
        input: { file: "a.ts" },
        executed: true,
      })
      const rows = f.db
        .select({ type: SessionPartTable.type, raw: sql<string>`${SessionPartTable.data}` })
        .from(SessionPartTable)
        .where(eq(SessionPartTable.message_id, assistantMessageID))
        .orderBy(asc(SessionPartTable.ordinal))
        .all()
      yield* bus.publish(SessionEvent.Tool.Success, {
        ...step,
        id: "call_read",
        content: [{ type: "text", text: output }],
        executed: true,
      })
      expect((yield* rows).some((row) => packed(row.raw))).toBeFalse()
      yield* bus.publish(SessionEvent.Step.Ended, {
        ...step,
        finish: "stop",
        cost: Money.USD.make(0),
        tokens: { input: 10, output: 5, reasoning: 0, cache: { read: 0, write: 0 } },
      })

      const stored = yield* eventually(rows, (rows) => rows.some((row) => packed(row.raw)))
      expect(stored.map((row) => [row.type, packed(row.raw)])).toEqual([
        ["text", false],
        ["tool", true],
      ])
      const parent = yield* store.messages({ sessionID: f.sid, order: "asc" })
      expect(parent).toMatchObject([
        {
          id: f.id,
          content: [
            { type: "tool", id: "test", state: JSON.parse(f.original).state },
            { type: "text", text: "stay searchable" },
            { type: "reasoning", text: "thought\n".repeat(2048) },
          ],
        },
        {
          id: assistantMessageID,
          content: [
            { type: "text", text: "reading" },
            {
              type: "tool",
              id: "call_read",
              state: { status: "completed", content: [{ type: "text", text: output }] },
            },
          ],
        },
      ])

      const childID = Session.ID.make("ses_history_fork")
      yield* bus.publish(SessionEvent.Forked, {
        sessionID: childID,
        parentID: f.sid,
        boundary: { type: "through", messageID: assistantMessageID },
      })
      const content = (messages: ReadonlyArray<SessionMessage.Info>) =>
        messages.map((message) => (message.type === "assistant" ? message.content : message.type))
      expect(content(yield* store.messages({ sessionID: childID, order: "asc" }))).toEqual(content(parent))
      expect(content(yield* store.context(childID))).toEqual(content(yield* store.context(f.sid)))
      // Forking reads the parent through the codec and leaves its packed rows as they were.
      expect((yield* rows).map((row) => packed(row.raw))).toEqual([false, true])
    }),
  )
})
