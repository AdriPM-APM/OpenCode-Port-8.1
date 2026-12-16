import { Flag } from "@opencode/core/flag"
import { Location } from "@opencode/core/location"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { AbsolutePath } from "@opencode/core/schema"
import { HistoryWorker } from "@opencode/core/session/history-worker"
import { ServiceUnavailableError } from "@opencode/protocol/errors"
import { Global } from "@opencode/util/global"
import { Effect } from "effect"
import { HttpApiBuilder } from "effect/http-api"
import { Api } from "../api"

// Only the server's base config can expose the controls. Enabling the flag
// never starts a migration, and switching it off must not strand packed rows.
export const historyAvailable = Effect.gen(function* () {
  const global = yield* Global.Service
  const locations = yield* LocationServiceMap.Service
  return Flag.enabled("history_storage").pipe(
    Effect.provide(locations.get(Location.Ref.make({ directory: AbsolutePath.make(global.config) }))),
    Effect.orElseSucceed(() => false),
  )
})

export const HistoryHandler = HttpApiBuilder.group(Api, "server.history", (handlers) =>
  Effect.gen(function* () {
    const worker = yield* HistoryWorker.Service
    const enabled = yield* historyAvailable
    const unsupported = new ServiceUnavailableError({ message: "History compression requires local SQLite" })
    const status = (available: boolean) => worker.report.pipe(Effect.map((report) => ({ ...report, available })))
    return handlers
      .handle("experimental.history.status", () =>
        worker.supported ? enabled.pipe(Effect.flatMap(status)) : Effect.fail(unsupported),
      )
      .handle(
        "experimental.history.change",
        Effect.fnUntraced(function* (ctx) {
          if (!worker.supported) return yield* unsupported
          const available = yield* enabled
          if ((yield* worker.change(ctx.payload.action, available)) === "disabled")
            return yield* new ServiceUnavailableError({ message: "The history_storage experiment is disabled" })
          return yield* status(available)
        }),
      )
  }),
)
