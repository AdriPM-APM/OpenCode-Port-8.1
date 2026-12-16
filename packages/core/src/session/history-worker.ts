export * as HistoryWorker from "./history-worker.js"

import { Cause, Context, Effect, Latch, Layer, Stream } from "effect"
import { SessionMessage } from "@opencode/schema/session-message"
import { SessionEvent } from "@opencode/schema/session-event"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
import { Bus } from "../bus.js"
import { Database } from "../database/database.js"
import { EffectDrizzleSqlite } from "../database/drizzle.js"
import { StorageFailure } from "../database/storage-failure.js"
import { HistoryStorage } from "./history-storage.js"

export class Service extends Context.Service<
  Service,
  {
    readonly supported: boolean
    readonly report: Effect.Effect<Effect.Success<ReturnType<typeof HistoryStorage.report>>>
    readonly change: (action: HistoryStorage.Action, allowPack: boolean) => Effect.Effect<void | "disabled">
  }
>()("@opencode/HistoryWorker") {}

// This switch belongs to the database. Loading a project's config must never
// opt every other project into a storage rewrite.
export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const database = yield* Database.Service
    const db = database.db
    const bus = yield* Bus.Service
    if (EffectDrizzleSqlite.managesTransactionsNatively(db.$client)) {
      const unavailable = Effect.die(new Error("History compression requires local SQLite"))
      return Service.of({ supported: false, report: unavailable, change: () => unavailable })
    }
    const wake = yield* Latch.make(true)
    const work = Effect.gen(function* () {
      yield* wake.await
      yield* wake.close
      while (true) {
        const current = yield* HistoryStorage.state(db)
        if (!HistoryStorage.active(current)) break
        yield* HistoryStorage.step(db, current).pipe(
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterrupts(cause),
            (cause) =>
              StorageFailure.busy(cause) ? Effect.sleep("500 millis") : HistoryStorage.failed(db, current.revision),
          ),
        )
        yield* Effect.sleep("5 millis")
      }
    })
    yield* work.pipe(
      Effect.catchCauseIf(
        (cause) => !Cause.hasInterrupts(cause),
        () =>
          Effect.logError("History migration interrupted; retrying").pipe(
            Effect.andThen(Effect.sleep("5 seconds")),
            Effect.andThen(wake.open),
          ),
      ),
      Effect.forever,
      Effect.forkScoped,
    )
    yield* bus
      .subscribe([
        SessionEvent.Step.Ended,
        SessionEvent.Step.Failed,
        SessionEvent.Forked,
        SessionEvent.Execution.Succeeded,
        SessionEvent.Execution.Failed,
        SessionEvent.Execution.Interrupted,
      ])
      .pipe(
        Stream.runForEach((event) =>
          (event.type === SessionEvent.Forked.type
            ? HistoryStorage.forked(db, event.data.sessionID)
            : event.type === SessionEvent.Step.Ended.type || event.type === SessionEvent.Step.Failed.type
              ? HistoryStorage.settled(db, event.data.assistantMessageID)
              : HistoryStorage.ended(db, event.data.sessionID, SessionMessage.ID.fromEvent(event.id))
          ).pipe(
            Effect.catchCauseIf(
              (cause) => !Cause.hasInterrupts(cause),
              () => Effect.logWarning("History compression skipped a message"),
            ),
          ),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )
    return Service.of({
      supported: true,
      report: HistoryStorage.report(db),
      change: (action, allowPack) => HistoryStorage.change(db, action, allowPack).pipe(Effect.tap(wake.open)),
    })
  }),
)

export const node = makeGlobalNode({ service: Service, layer, deps: [Database.node, Bus.node] })
