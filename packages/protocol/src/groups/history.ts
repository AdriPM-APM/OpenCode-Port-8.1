import { NonNegativeInt } from "@opencode/schema/schema"
import { ServiceUnavailableError } from "../errors.js"
import { Schema } from "effect"
import { HttpApiEndpoint, HttpApiGroup, OpenApi } from "effect/http-api"

const Status = Schema.Struct({
  available: Schema.Boolean,
  phase: Schema.Literals(["off", "packing", "ready", "restoring", "paused", "failed"]),
  direction: Schema.Literals(["pack", "restore"]),
  revision: Schema.Int,
  scanned: NonNegativeInt,
  total: NonNegativeInt,
  changed: NonNegativeInt,
  errors: NonNegativeInt,
  before: NonNegativeInt,
  after: NonNegativeInt,
  elapsed: NonNegativeInt,
  file: NonNegativeInt,
  free: NonNegativeInt,
}).annotate({ identifier: "HistoryStorageStatus" })

export const HistoryGroup = HttpApiGroup.make("server.history")
  .add(
    HttpApiEndpoint.get("experimental.history.status", "/api/experimental/history", {
      error: [ServiceUnavailableError],
      success: Status,
    }).annotateMerge(
      OpenApi.annotations({
        identifier: "experimental.history.status",
        summary: "Get history storage status",
        description:
          "Experimental: may change without compatibility guarantees. Byte counts cover rewritten JSON; file and free are SQLite page bytes.",
      }),
    ),
    HttpApiEndpoint.post("experimental.history.change", "/api/experimental/history", {
      error: [ServiceUnavailableError],
      payload: Schema.Struct({ action: Schema.Literals(["enable", "disable", "pause", "resume", "restore"]) }),
      success: Status,
    }).annotateMerge(
      OpenApi.annotations({
        identifier: "experimental.history.change",
        summary: "Change history compression for this database",
        description:
          "Experimental: may change without compatibility guarantees. Disabling stops compression. Restore before using an older binary.",
      }),
    ),
  )
  .annotateMerge(OpenApi.annotations({ title: "history" }))
