import { expect, test } from "bun:test"
import zlib from "node:zlib"
import { gen, property } from "@anomaly/tear/pbt"
import { propTest } from "@anomaly/tear/pbt/bun"
import { sql } from "drizzle-orm"
import { DateTime, Effect, Exit, Layer } from "effect"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { Environment } from "@opencode/core/environment/index"
import { Environments } from "@opencode/core/environments"
import { Machines } from "@opencode/core/machine/machines"
import { ProjectTable } from "@opencode/core/project/sql"
import { AbsolutePath } from "@opencode/core/schema"
import { SessionAsset } from "@opencode/core/session/asset"
import { SessionHistory } from "@opencode/core/session/history"
import { HistoryCodec } from "@opencode/core/session/history-codec"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionStats } from "@opencode/core/session/stats"
import { SessionMessageTable, SessionPartTable, SessionTable } from "@opencode/core/session/sql"
import { Project } from "@opencode/schema/project"
import { Session } from "@opencode/schema/session"
import { SessionID } from "@opencode/schema/session-id"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { testEffect } from "./lib/effect"

propTest("restores exact inline and split history through independent frames", { seed: 4821, maxRuns: 128 }, () =>
  property(
    gen.bool(),
    gen.constantFrom("completed", "error", "reasoning"),
    gen.string({ maxLength: 64 }),
    gen.constantFrom(2048, 4096, 131070, 131072, 262145),
    async (inline, kind, prefix, size) => {
      const text = prefix + "😀\n\u0000a".repeat(Math.ceil(size / 7))
      const part =
        kind === "reasoning"
          ? { type: "reasoning", text, time: { created: 1, completed: 2 }, native: { key: prefix } }
          : kind === "error"
            ? {
                type: "tool",
                id: "call_err",
                name: "shell",
                time: { created: 1, ran: 1, completed: 2 },
                state: {
                  status: "error",
                  input: { command: prefix },
                  error: { type: "unknown", message: "exit 1" },
                  content: [{ type: "text", text }],
                },
              }
            : {
                type: "tool",
                id: "call_1",
                name: "execute",
                time: { created: 1, ran: 1, completed: 2 },
                state: {
                  status: "completed",
                  input: { code: prefix },
                  metadata: { jobID: "job_1" },
                  content: [{ type: "text", text }],
                },
              }
      const raw = JSON.stringify(
        inline ? { content: [{ type: "text", text: prefix }, part], time: { created: 1, completed: 2 } } : part,
      )
      const packed = await HistoryCodec.encode(raw, inline)
      if (!packed) throw new Error("Compressible history was skipped")
      expect(packed.length).toBeLessThan(raw.length)
      if (kind === "error") expect(packed).not.toContain('"metadata":{}')
      expect(HistoryCodec.restore(packed, inline) === raw).toBe(true)
      expect(await HistoryCodec.encode(packed, inline)).toBeUndefined()
      expect(HistoryCodec.restore(raw, inline)).toBeUndefined()
    },
  ),
)

test("fails closed with typed CodecError on corrupt frames, oversized blocks and invalid metadata", async () => {
  const raw = JSON.stringify({ type: "reasoning", text: "x".repeat(4096) })
  const packed = await HistoryCodec.encode(raw, false)
  if (!packed) throw new Error("Expected packed history")

  const expectCodecError = (fn: () => unknown, reason: HistoryCodec.CodecError["reason"], match?: string) => {
    let caught: unknown
    try {
      fn()
    } catch (error) {
      caught = error
    }
    expect(caught).toBeInstanceOf(HistoryCodec.CodecError)
    if (caught instanceof HistoryCodec.CodecError) {
      expect(caught.reason).toBe(reason)
      if (match) expect(caught.message.toLowerCase()).toContain(match)
    }
  }

  expectCodecError(
    () => HistoryCodec.decode(packed.replace(/"sha256":"[^"]+"/, '"sha256":"bad"'), false),
    "checksum_mismatch",
    "checksum",
  )
  expectCodecError(
    () => HistoryCodec.decode(packed.replace('"version":1', '"version":2'), false),
    "invalid_record",
  )
  expectCodecError(
    () => HistoryCodec.decode(packed.replace(/"frames":\[[^\]]+\]/, '"frames":[]'), false),
    "invalid_record",
  )
  expectCodecError(
    () => HistoryCodec.decode(packed.replace(/"frames":\[[^\]]+\]/, `"frames":[${Array(65).fill('"AAAA"').join(",")}]`), false),
    "invalid_record",
  )
  expectCodecError(
    () => HistoryCodec.decode(packed.replace(/"frames":\["[^"]+"\]/, '"frames":["not-valid-base64!"]'), false),
    "invalid_frame",
  )

  const oversized = zlib.zstdCompressSync(Buffer.alloc(HistoryCodec.block + 1, 97)).toString("base64")
  expectCodecError(
    () =>
      HistoryCodec.decode(
        JSON.stringify({
          type: "reasoning",
          _oc_zstd: { version: 1, frames: [oversized], sha256: "0".repeat(64) },
        }),
        false,
      ),
    "decompress_failed",
  )

  // Partially packed inline message with a corrupted existing frame must fail closed during encode too.
  const badInline = JSON.stringify({
    time: { created: 1, completed: 2 },
    content: [
      JSON.parse(packed.replace(/"sha256":"[^"]+"/, '"sha256":"bad"')),
      { type: "reasoning", text: "y".repeat(4096), time: { created: 1, completed: 2 } },
    ],
  })
  let encodeCaught: unknown
  try {
    await HistoryCodec.encode(badInline, true)
  } catch (error) {
    encodeCaught = error
  }
  expect(encodeCaught).toBeInstanceOf(HistoryCodec.CodecError)
})

test("skips plain text, unprofitable, noncanonical, unsettled reasoning, unsettled inline and literal _oc_zstd mentions", async () => {
  for (const part of [
    { type: "text", text: "x".repeat(8192) },
    { type: "tool", state: { status: "running", input: "x".repeat(8192) } },
    { type: "tool", state: { status: "streaming", input: "x".repeat(8192) } },
    { type: "reasoning", text: "x".repeat(8192), time: { created: 1 } },
    { type: "reasoning", text: "x".repeat(8192), time: { created: 1, completed: null } },
    { type: "reasoning", text: "small" },
  ]) {
    expect(await HistoryCodec.encode(JSON.stringify(part), false)).toBeUndefined()
  }

  // Unsettled inline assistant envelope (time.completed omitted) is skipped even when it holds a completed tool part.
  const unsettledInline = JSON.stringify({
    time: { created: 1 },
    content: [
      {
        type: "tool",
        id: "call_1",
        name: "shell",
        time: { created: 1, completed: 2 },
        state: { status: "completed", input: {}, content: [{ type: "text", text: "x".repeat(4096) }] },
      },
    ],
  })
  expect(await HistoryCodec.encode(unsettledInline, true)).toBeUndefined()

  expect(
    await HistoryCodec.encode(" " + JSON.stringify({ type: "reasoning", text: "x".repeat(4096) }), false),
  ).toBeUndefined()

  // Uncompressed noncanonical JSON mentioning "_oc_zstd" in user/tool text must not be rewritten by restore.
  const noncanonicalMention = `{ "type": "user", "text": "discussing \\"_oc_zstd\\" format" }`
  expect(HistoryCodec.restore(noncanonicalMention, true)).toBeUndefined()
  expect(HistoryCodec.restore(noncanonicalMention, false)).toBeUndefined()
})

const memoryDriver = Environment.makeMemoryDriver()
const localEnv = Environment.make(Environment.localID, memoryDriver)
const envService = Environments.Service.of({
  get: () => Effect.succeed(localEnv),
  lookup: (id) => Effect.fail(new Machines.NotFound({ machine: id })),
  has: (id) => Effect.succeed(id === Environment.localID),
  availability: () => Effect.succeed({ _tag: "Ready" }),
})

const it = testEffect(
  AppNodeBuilder.build(LayerNode.group([Database.node, Bus.node, SessionAsset.node]), [
    Environments.node.replace(Layer.succeed(Environments.Service, envService)),
  ]),
)

it.effect("round-trips Drizzle reads, stats SQL, asset hints, and blocks writing stubs via Drizzle", () =>
  Effect.gen(function* () {
    const { db } = yield* Database.Service
    const assets = yield* SessionAsset.Service
    const dir = AbsolutePath.make("/project")
    const sid = SessionID.make("ses_codec_sql")
    const msgSplit = SessionMessage.ID.make("msg_codec_split")
    const msgInline = SessionMessage.ID.make("msg_codec_inline")

    yield* localEnv.files.write("/project/chart.png", new Uint8Array([137, 80, 78, 71]))
    yield* localEnv.files.write("/project/report.pdf", new Uint8Array([37, 80, 68, 70]))

    yield* db.insert(ProjectTable).values({ id: Project.ID.global, worktree: dir, sandboxes: [] }).run()
    yield* db
      .insert(SessionTable)
      .values({ id: sid, project_id: Project.ID.global, slug: "codec", directory: dir, version: "test" })
      .run()

    // Drizzle toDriver must fail closed if given a raw string or an object containing _oc_zstd.
    const invalidStubWrite = yield* Effect.exit(
      Effect.suspend(() =>
        db
          .insert(SessionPartTable)
          .values({
            message_id: msgSplit,
            session_id: sid,
            ordinal: 99,
            type: "reasoning",
            data: {
              type: "reasoning",
              _oc_zstd: { version: 1, frames: ["AAAA"], sha256: "bad" },
            } as unknown as (typeof SessionPartTable.$inferInsert)["data"],
          })
          .run(),
      ),
    )
    expect(Exit.isFailure(invalidStubWrite)).toBe(true)

    const splitEnvelope = JSON.stringify({
      agent: "build",
      model: { providerID: "test", id: "m1" },
      content: [],
      time: { created: 10, completed: 30 },
    })
    const plainShellPart = JSON.stringify({
      type: "tool",
      id: "call_shell",
      name: "shell",
      time: { created: 10, ran: 11, completed: 25 },
      state: {
        status: "error",
        input: { command: "bun test" },
        error: { type: "unknown", message: "failed" },
        content: [{ type: "text", text: "err output\n".repeat(400) }],
      },
    })
    const writeAssetPart = JSON.stringify({
      type: "tool",
      id: "call_write_img",
      name: "execute",
      time: { created: 12, ran: 13, completed: 28 },
      state: {
        status: "completed",
        input: { code: "write image" },
        metadata: {
          toolCalls: [{ tool: "write", status: "completed", input: { path: "chart.png" } }],
        },
        content: [{ type: "text", text: "wrote image\n".repeat(400) }],
      },
    })
    const inlineAssetMessage = JSON.stringify({
      agent: "build",
      model: { providerID: "test", id: "m1" },
      time: { created: 40, completed: 60 },
      content: [
        {
          type: "tool",
          id: "call_read_pdf",
          name: "read",
          time: { created: 41, ran: 42, completed: 55 },
          state: {
            status: "completed",
            input: { path: "report.pdf" },
            content: [{ type: "text", text: "pdf text\n".repeat(400) }],
          },
        },
      ],
    })

    const packedShell = yield* Effect.promise(() => HistoryCodec.encode(plainShellPart, false))
    const packedWrite = yield* Effect.promise(() => HistoryCodec.encode(writeAssetPart, false))
    const packedInline = yield* Effect.promise(() => HistoryCodec.encode(inlineAssetMessage, true))
    if (!packedShell || !packedWrite || !packedInline) throw new Error("Expected packed test fixtures")

    expect(packedShell).not.toContain('"asset":true')
    expect(packedWrite).toContain('"asset":true')
    expect(packedInline).toContain('"asset":true')

    yield* db.run(
      sql`INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
          VALUES (${msgSplit}, ${sid}, 'assistant', 1, 10, 30, ${splitEnvelope}),
                 (${msgInline}, ${sid}, 'assistant', 2, 40, 60, ${packedInline})`,
    )
    yield* db.run(
      sql`INSERT INTO session_part (message_id, session_id, ordinal, type, call_id, time_created, time_updated, data)
          VALUES (${msgSplit}, ${sid}, 0, 'tool', 'call_shell', 10, 25, ${packedShell}),
                 (${msgSplit}, ${sid}, 1, 'tool', 'call_write_img', 12, 28, ${packedWrite})`,
    )

    const rows = yield* db.select().from(SessionMessageTable).orderBy(SessionMessageTable.seq).all()
    const decoded = yield* SessionHistory.decodeMessageRows(db, rows)
    expect(decoded).toHaveLength(2)

    const stats = yield* SessionStats.get({ from: 0, to: 1000, tools: "detail" })
    expect(stats.tools.mode).toBe("detail")
    if (stats.tools.mode === "detail") {
      expect(stats.tools.totals).toEqual({ calls: 3, succeeded: 2, failed: 1, unfinished: 0 })
    }

    const sessionInfo = Session.Info.make({
      id: sid,
      projectID: Project.ID.global,
      location: { directory: dir },
      cost: 0 as Session.Info["cost"],
      tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
      time: { created: DateTime.makeUnsafe(1), updated: DateTime.makeUnsafe(60) },
    })
    const listed = yield* assets.list(sessionInfo)
    expect(listed.data.map((item) => item.name)).toEqual(["chart.png", "report.pdf"])
  }),
)
