import { Flag } from "@opencode/core/flag"
import { expect } from "bun:test"
import { Effect } from "effect"
import { it } from "../../core/test/lib/effect"
import { ServerFetch } from "../src/fetch"

it.live("history compression is opt-in and returns aggregate progress only", () =>
  Effect.gen(function* () {
    const handler = yield* ServerFetch.make({
      app: { version: "test-version", channel: "local" },
      database: { path: ":memory:" },
      config: { project: false },
      models: { fetch: false },
      fs: { filewatcher: false },
    })
    const call = (action?: string) =>
      Effect.promise(async () => {
        const response = await handler(
          new Request(
            "http://opencode.local/api/experimental/history",
            action
              ? {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({ action }),
                }
              : {},
          ),
        )
        expect(response.status).toBe(200)
        return response.json()
      })
    const report = yield* call()
    expect(report).toMatchObject({ phase: "off", changed: 0 })
    expect(Object.keys(report).sort()).toEqual([
      "after",
      "available",
      "before",
      "changed",
      "direction",
      "elapsed",
      "errors",
      "file",
      "free",
      "phase",
      "revision",
      "scanned",
      "total",
    ])
    expect(yield* call("enable")).toMatchObject({ available: true, direction: "pack", phase: "packing" })
    expect(yield* call("disable")).toMatchObject({ phase: "off" })
    expect(yield* call("restore")).toMatchObject({ direction: "restore" })
  }),
)

it.live("a release keeps the experiment off but still permits restoration", () =>
  Effect.gen(function* () {
    const handler = yield* ServerFetch.make({
      app: { version: "test", channel: "latest" },
      database: { path: ":memory:" },
      config: { project: false },
      models: { fetch: false },
      fs: { filewatcher: false },
    }).pipe(Effect.provideService(Flag.Overrides, undefined))
    const call = (action: string) =>
      Effect.promise(() =>
        handler(
          new Request("http://opencode.local/api/experimental/history", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ action }),
          }),
        ),
      )
    expect((yield* call("enable")).status).toBe(503)
    expect((yield* call("resume")).status).toBe(503)
    expect((yield* call("restore")).status).toBe(200)
    expect((yield* call("resume")).status).toBe(200)
  }),
)
