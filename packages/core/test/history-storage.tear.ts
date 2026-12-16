import { assert, choice, host, test } from "@anomaly/tear/mbt"
import { sql } from "drizzle-orm"
import { Effect, Fiber, ManagedRuntime } from "effect"
import { HistoryStorage } from "@opencode/core/session/history-storage"
import { TestDatabase } from "./lib/database"
import { fixture } from "./fixture/history-storage"

type Action = HistoryStorage.Action | "edit" | "step" | "settle" | "race" | "interrupt" | "finish"
async function open() {
  const runtime = ManagedRuntime.make(TestDatabase.layer)
  const f = await runtime.runPromise(fixture)
  const before = await runtime.runPromise(f.read)
  const raw = await runtime.runPromise(f.raw)
  const replacement = JSON.stringify(f.tool("edited".repeat(2048)))
  const update = (data: string) => f.db.run(sql`UPDATE session_part SET data=${data}`)
  await runtime.runPromise(update(replacement))
  const edited = await runtime.runPromise(f.read)
  await runtime.runPromise(update(f.original))
  const run = (action: Action) =>
    runtime.runPromise(
      Effect.gen(function* () {
        if (action === "edit") return yield* update(replacement).pipe(Effect.asVoid)
        if (action === "step") yield* f.tick
        else if (action === "finish") yield* f.finish
        else if (action === "settle") yield* HistoryStorage.settled(f.db, f.id)
        else if (action === "interrupt") {
          const fiber = yield* Effect.forkChild(f.tick, { startImmediately: true })
          yield* Fiber.interrupt(fiber)
        } else if (action === "race")
          yield* Effect.all([f.tick, f.change("disable"), f.tick], { concurrency: "unbounded" })
        else yield* f.change(action)
      }),
    )
  const verify = () =>
    runtime.runPromise(
      Effect.gen(function* () {
        const state = yield* HistoryStorage.state(f.db)
        const bytes = yield* f.raw
        const read = yield* f.read
        return {
          phase: state.phase,
          original: read === before,
          edited: read === edited,
          clean:
            state.phase !== "off" ||
            state.direction !== "restore" ||
            ((bytes?.part === raw?.part || bytes?.part === replacement) && bytes?.message === raw?.message),
        }
      }),
    )
  return { runtime, run, verify }
}
const db = host<
  Awaited<ReturnType<typeof open>>,
  Action,
  null,
  Awaited<ReturnType<Awaited<ReturnType<typeof open>>["verify"]>>
>({
  open,
  async act(app, action) {
    await app.run(action)
    return null
  },
  async round(app, actions) {
    return Promise.all(
      actions.map(async (action) => {
        await app.run(action)
        return null
      }),
    )
  },
  observe: (app) => app.verify(),
  close: (app) => app.runtime.dispose(),
})
export default test<Action, { edited: boolean }, { db: typeof db }>({
  id: "history-storage",
  description: "History remains readable across migration, cancellation and restoration",
  state: () => ({ edited: false }),
  hosts: { db },
  maxSteps: 16,
  concurrency: 2,
  choices() {
    return (
      [
        "edit",
        "enable",
        "disable",
        "pause",
        "resume",
        "restore",
        "step",
        "settle",
        "race",
        "interrupt",
        "finish",
      ] as const
    ).map((a) => choice<Action>(a, a === "step" || a === "enable" ? 4 : 1))
  },
  act(w, action) {
    if (action === "edit") w.state.edited = true
    w.hosts.db.send(action)
  },
  check(w) {
    const snapshot = w.snapshots.db
    assert(snapshot.clean, "restore leaves no frames")
    assert(w.state.edited ? snapshot.edited : snapshot.original, "replay unchanged")
    assert(snapshot.phase !== "failed", "no unexpected migration failure")
  },
})
