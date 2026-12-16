import { Effect, Schema } from "effect"
import { Database } from "@opencode/core/database/database"
import { ProjectTable } from "@opencode/core/project/sql"
import { Project } from "@opencode/schema/project"
import { AbsolutePath } from "@opencode/core/schema"
import { SessionID } from "@opencode/schema/session-id"
import { SessionMessageTable, SessionPartTable, SessionTable } from "@opencode/core/session/sql"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionHistory } from "@opencode/core/session/history"
import { HistoryStorage } from "@opencode/core/session/history-storage"
import { sql } from "drizzle-orm"

const sid = SessionID.make("ses_history")
const id = SessionMessage.ID.make("msg_history")
const tool = (text: string) => ({
  type: "tool",
  name: "execute",
  id: "test",
  time: { created: 1, completed: 2 },
  state: {
    status: "completed",
    input: { code: "hello" },
    metadata: { jobID: "job_test" },
    content: [{ type: "text", text }],
  },
})
const original = JSON.stringify(tool("data😀".repeat(4096)))

/** Handles over a database the fixture already seeded, such as a connection opened after a restart. */
export const attach = (db: Database.Interface["db"]) => {
  const raw = db.get<{
    part: string
    message: string
  }>(sql`SELECT p.data part,m.data message FROM session_part p JOIN session_message m ON p.message_id=m.id
    WHERE m.id=${id} AND p.ordinal=0`)
  const read = Effect.gen(function* () {
    const rows = yield* db.select().from(SessionMessageTable).all()
    const full = yield* SessionHistory.decodeMessageRows(db, rows)
    const part = yield* db.select().from(SessionPartTable).get()
    return JSON.stringify({ full: full.map((item) => Schema.encodeSync(SessionMessage.Info)(item)), data: part?.data })
  })
  const tick = Effect.flatMap(HistoryStorage.state(db), (s) => HistoryStorage.step(db, s))
  const finish = Effect.gen(function* () {
    for (let i = 0; i < 12; i++) {
      const s = yield* HistoryStorage.state(db)
      if (!HistoryStorage.active(s)) return s
      yield* tick
    }
    throw new Error("History did not finish")
  })
  const change = (action: HistoryStorage.Action) => HistoryStorage.change(db, action)
  return { db, id, sid, read, raw, tick, finish, change, original, tool }
}

export const fixture = Effect.gen(function* () {
  const database = yield* Database.Service
  const db = database.db
  const directory = AbsolutePath.make("/project")
  yield* db.insert(ProjectTable).values({ id: Project.ID.global, worktree: directory, sandboxes: [] }).run()
  yield* db
    .insert(SessionTable)
    .values({ id: sid, project_id: Project.ID.global, slug: "test", directory, version: "test" })
    .run()
  const message = {
    time: { created: 1, completed: 3 },
    agent: "build",
    model: { id: "x", providerID: "test" },
    content: [
      { type: "text", text: "stay searchable" },
      { type: "reasoning", text: "thought\n".repeat(2048) },
    ],
  }
  yield* db.run(sql`INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
    VALUES(${id},${sid},'assistant',1,1,3,${JSON.stringify(message)})`)
  yield* db.run(sql`INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data)
    VALUES(${id},${sid},0,'tool',1,2,${original})`)
  return attach(db)
})
