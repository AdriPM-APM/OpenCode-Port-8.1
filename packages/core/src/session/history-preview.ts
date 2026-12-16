export * as HistoryPreview from "./history-preview.js"

import { getTableColumns, sql } from "drizzle-orm"
import { isRecord } from "@opencode/util/record"
import { HistoryCodec } from "./history-codec.js"
import { SessionMessageTable, SessionPartTable } from "./sql.js"

// These projections are used only for display pages that negotiated lazy history.
// A symbol cannot collide with a tool's own fields or survive JSON encoding.
const deferred = Symbol("deferred")
const hint = "Expand to load details"
const limit = 4096

function part(value: unknown) {
  if (!isRecord(value)) return value
  const packed = isRecord(value._oc_zstd) ? value._oc_zstd : undefined
  if (value.type === "reasoning") {
    // Older frames have no length hint. Read them once to apply the same
    // character threshold as an ordinary JSON row.
    const body = packed && typeof packed.textLength !== "number" ? HistoryCodec.readPart(value) : value
    const length = isRecord(body) && typeof body.text === "string" ? body.text.length : packed?.textLength
    if (typeof length !== "number" || length < limit) return HistoryCodec.readPart(body)
    return { [deferred]: true, type: value.type, ...(value.time ? { time: value.time } : {}), text: hint }
  }
  const preview = packed ? packed.preview : HistoryCodec.summary(value)
  if (
    !isRecord(preview) ||
    !isRecord(preview.input) ||
    value.type !== "tool" ||
    !isRecord(value.state) ||
    value.state.status !== "completed"
  )
    return HistoryCodec.readPart(value)
  // Failed calls can be shown inline even when their category is hidden. Check
  // the stored preview too, so already packed failures stay readable.
  const meta = preview.metadata
  if (
    isRecord(meta) &&
    (meta.error === true ||
      meta.timeout === true ||
      meta.killed === true ||
      meta.signal != null ||
      (typeof meta.exit === "number" && meta.exit !== 0) ||
      (Array.isArray(meta.toolCalls) && meta.toolCalls.some((call) => isRecord(call) && call.status === "error")))
  )
    return HistoryCodec.readPart(value)
  return {
    [deferred]: true,
    type: value.type,
    id: value.id,
    name: value.name,
    ...(value.time ? { time: value.time } : {}),
    state: { ...preview, status: "completed", content: [{ type: "text", text: hint }] },
  }
}

export const messages = {
  ...getTableColumns(SessionMessageTable),
  data: sql`${SessionMessageTable.data}`.mapWith((raw: unknown): typeof SessionMessageTable.$inferSelect.data => {
    const data = JSON.parse(String(raw))
    if (!Array.isArray(data?.content)) return data
    if (data.time?.completed != null) return { ...data, content: data.content.map(part) }
    if (String(raw).includes('"_oc_zstd"')) data.content = data.content.map(HistoryCodec.readPart)
    return data
  }),
}

export const parts = {
  message_id: SessionPartTable.message_id,
  data: sql`${SessionPartTable.data}`.mapWith(
    (raw: unknown): typeof SessionPartTable.$inferSelect.data =>
      part(JSON.parse(String(raw))) as typeof SessionPartTable.$inferSelect.data,
  ),
}

export function annotate(rows: ReadonlyArray<typeof SessionMessageTable.$inferSelect>) {
  return rows.map((row) => {
    if (
      row.type !== "assistant" ||
      !("content" in row.data) ||
      !Array.isArray(row.data.content) ||
      !row.data.content.some((p) => isRecord(p) && deferred in p)
    )
      return row
    const experimental = row.data.metadata?.experimental
    const metadata = {
      ...row.data.metadata,
      experimental: { ...(isRecord(experimental) ? experimental : {}), opencodeDeferred: true },
    }
    return { ...row, data: { ...row.data, metadata } }
  })
}
