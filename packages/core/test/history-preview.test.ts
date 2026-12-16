import { expect } from "bun:test"
import { Effect } from "effect"
import { sql } from "drizzle-orm"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { SessionStore } from "@opencode/core/session/store"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { testEffect } from "./lib/effect"
import { fixture } from "./fixture/history-storage"

const it = testEffect(AppNodeBuilder.build(LayerNode.group([Database.node, SessionStore.node]), []))

it.live("short reasoning stays visible even when it compresses well", () =>
  Effect.gen(function* () {
    const f = yield* fixture
    const store = yield* SessionStore.Service
    const text = "思".repeat(2048)
    yield* f.db.run(sql`UPDATE session_message SET data=json_set(data,'$.content[1].text',${text})`)
    const input = { sessionID: f.sid, lazy: true }
    const before = yield* store.messages(input)
    expect(JSON.stringify(before)).toContain(text)
    yield* f.change("enable")
    yield* f.finish
    expect((yield* f.raw)?.message).toContain('"_oc_zstd"')
    expect(yield* store.messages(input)).toEqual(before)
    yield* f.db.run("UPDATE session_message SET data=json_remove(data,'$.content[1]._oc_zstd.textLength')")
    expect(yield* store.messages(input)).toEqual(before)
  }),
)

it.live("failed scripts and shells keep their inline error reports before and after compression", () =>
  Effect.gen(function* () {
    const f = yield* fixture
    const store = yield* SessionStore.Service
    const report = "failure details\n".repeat(512)
    const tool = f.tool(report)
    yield* f.db.run("UPDATE session_message SET data=json_set(data,'$.content',json('[]'))")
    for (const [name, metadata] of [
      ["execute", { error: true }],
      ["execute", { toolCalls: [{ tool: "read", status: "error" }] }],
      ["shell", { exit: 1 }],
      ["bash", { timeout: true }],
    ] as const) {
      const raw = JSON.stringify({ ...tool, name, state: { ...tool.state, metadata } })
      yield* f.db.run(sql`UPDATE session_part SET data=${raw}`)
      const input = { sessionID: f.sid }
      const full = yield* store.messages(input)
      expect(yield* store.messages({ ...input, lazy: true })).toEqual(full)
      yield* f.change("enable")
      expect((yield* f.finish).phase).toBe("ready")
      expect((yield* f.raw)?.part).toContain('"_oc_zstd"')
      expect(yield* store.messages({ ...input, lazy: true })).toEqual(full)
      yield* f.change("disable")
    }
  }),
)

it.live("only negotiated pages defer settled details, with either storage format or media mode", () =>
  Effect.gen(function* () {
    const f = yield* fixture
    const store = yield* SessionStore.Service
    const input = { sessionID: f.sid }
    const full = yield* store.messages(input)
    const check = Effect.gen(function* () {
      for (const read of [store.messages, store.messagesWithRefs]) {
        const preview = yield* read({ ...input, lazy: true })
        expect(preview[0]?.metadata).toMatchObject({ experimental: { opencodeDeferred: true } })
        expect(JSON.stringify(preview)).toContain("stay searchable")
        expect(JSON.stringify(preview)).toContain("hello")
        expect(JSON.stringify(preview)).toContain("job_test")
        expect(JSON.stringify(preview).length).toBeLessThan(1000)
        expect(yield* read(input)).toEqual(full)
      }
      expect((yield* store.message(f.id))?.message).toEqual(full[0])
    })
    yield* check
    yield* f.change("enable")
    yield* f.finish
    yield* check
    yield* f.change("disable")
    yield* f.change("restore")
    yield* f.finish
    yield* f.db.run("UPDATE session_message SET data=json_remove(data,'$.time.completed')")
    expect(yield* store.messages({ ...input, lazy: true })).toEqual(yield* store.messages(input))
  }),
)
