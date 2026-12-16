export * as HistoryCodec from "./history-codec.js"

import { createHash } from "node:crypto"
import zlib from "node:zlib"
import { customType } from "drizzle-orm/sqlite-core"
import { Option, Schema } from "effect"
import { ASSET_EXTENSIONS } from "@opencode/util/media"
import { isRecord } from "@opencode/util/record"
import { Zstd } from "#zstd"

// Each part owns its frames. An ordinary projector update can replace or move a part
// without coordinating another table, and json_set(..., '$.content', ...) keeps inline frames.
export const block = 128 * 1024
export const maxBytes = 8 * 1024 * 1024

const maxFrames = maxBytes / block
const digest = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex")
const parseJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown))

const Base64Frame = Schema.String.check(
  Schema.isMinLength(4),
  Schema.isPattern(/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/),
)
const decodeBase64Frame = Schema.decodeUnknownOption(Base64Frame)

const mediaExtension = new RegExp(
  Object.keys(ASSET_EXTENSIONS)
    .map((ext) => ext.replace(".", "\\."))
    .join("|"),
  "i",
)

export class CodecError extends Schema.TaggedError<CodecError>()("Session.HistoryCodecError", {
  reason: Schema.Literals([
    "invalid_record",
    "invalid_frame",
    "decompress_failed",
    "checksum_mismatch",
    "invalid_json",
  ]),
  message: Schema.String,
}) {}

function decompressFrame(frame: string) {
  try {
    return zlib.zstdDecompressSync(Buffer.from(frame, "base64"), { maxOutputLength: block })
  } catch (cause) {
    throw new CodecError({
      reason: "decompress_failed",
      message: cause instanceof Error ? cause.message : "Failed to decompress history frame",
    })
  }
}

function decodePart(part: unknown): { readonly value: unknown; readonly unpacked: boolean } {
  if (!isRecord(part) || !("_oc_zstd" in part)) return { value: part, unpacked: false }
  const packed = part._oc_zstd
  if (
    !isRecord(packed) ||
    packed.version !== 1 ||
    !Array.isArray(packed.frames) ||
    packed.frames.length < 1 ||
    packed.frames.length > maxFrames ||
    typeof packed.sha256 !== "string" ||
    (packed.asset !== undefined && typeof packed.asset !== "boolean")
  ) {
    throw new CodecError({ reason: "invalid_record", message: "Invalid compressed history record" })
  }
  const frames = packed.frames.map((frame) => {
    const valid = decodeBase64Frame(frame)
    if (Option.isNone(valid)) {
      throw new CodecError({ reason: "invalid_frame", message: "Invalid compressed history frame" })
    }
    return decompressFrame(valid.value)
  })
  const bytes = Buffer.concat(frames)
  if (bytes.byteLength > maxBytes || digest(bytes) !== packed.sha256) {
    throw new CodecError({ reason: "checksum_mismatch", message: "History checksum mismatch" })
  }
  const parsed = parseJson(bytes.toString("utf8"))
  if (Option.isNone(parsed) || !isRecord(parsed.value) || "_oc_zstd" in parsed.value) {
    throw new CodecError({ reason: "invalid_json", message: "Invalid compressed history payload" })
  }
  if (parsed.value.type !== part.type || parsed.value.id !== part.id || parsed.value.name !== part.name) {
    throw new CodecError({ reason: "invalid_record", message: "History frame identity mismatch" })
  }
  return { value: parsed.value, unpacked: true }
}

function decodeWithMeta(raw: string, inline: boolean) {
  const parsed = parseJson(raw)
  if (Option.isNone(parsed)) {
    throw new CodecError({ reason: "invalid_json", message: "Invalid history JSON" })
  }
  const data = parsed.value
  if (!inline) {
    const decoded = decodePart(data)
    return { data: decoded.value, unpacked: decoded.unpacked }
  }
  if (!isRecord(data) || !Array.isArray(data.content) || !raw.includes('"_oc_zstd"')) {
    return { data, unpacked: false }
  }
  const parts = data.content.map(decodePart)
  if (!parts.some((item) => item.unpacked)) return { data, unpacked: false }
  return {
    data: { ...data, content: parts.map((item) => item.value) },
    unpacked: true,
  }
}

export function decode<T = unknown>(raw: string, inline: boolean): T {
  return decodeWithMeta(raw, inline).data as T
}

// Keep input and nested Code Mode calls intact. If those fields alone are
// large, serve the full part: a shortened command could be copied and run.
export function summary(part: Record<string, unknown>) {
  const state = part.state
  if (
    part.type !== "tool" ||
    !["shell", "bash", "execute"].includes(String(part.name)) ||
    !isRecord(state) ||
    state.status !== "completed" ||
    !isRecord(state.input) ||
    !Array.isArray(state.content) ||
    !state.content.every((item) => isRecord(item) && item.type === "text" && typeof item.text === "string") ||
    !state.content.some((item) => item.text.length >= 4096)
  )
    return
  const fields = { input: state.input, ...(state.metadata !== undefined ? { metadata: state.metadata } : {}) }
  if (Buffer.byteLength(JSON.stringify(fields)) <= 4096) return fields
}

export function readPart(part: unknown) {
  try {
    return decodePart(part).value
  } catch (error) {
    // Let the session decoder report the affected message. Stubs lack required
    // content, and assertWritable forbids copying them as ordinary data.
    if (error instanceof CodecError) return part
    throw error
  }
}

function read(raw: string, inline: boolean) {
  const data = JSON.parse(raw)
  if (!raw.includes('"_oc_zstd"')) return data
  if (!inline) return readPart(data)
  if (Array.isArray(data?.content)) data.content = data.content.map(readPart)
  return data
}

function assertWritable(data: unknown, inline: boolean) {
  if (!isRecord(data)) {
    throw new CodecError({ reason: "invalid_record", message: "History column requires an object value" })
  }
  const hasStub = inline
    ? Array.isArray(data.content) && data.content.some((item) => isRecord(item) && "_oc_zstd" in item)
    : "_oc_zstd" in data
  if (hasStub) {
    throw new CodecError({
      reason: "invalid_record",
      message: "Compressed history stubs cannot be written via Drizzle",
    })
  }
}

// Drizzle's synchronous column reader is also used inside projection transactions.
// Reading old and new rows must never depend on whether new writes are enabled.
export const column = (inline: boolean) =>
  customType<{ data: unknown; driverData: string; driverOutput: string }>({
    dataType: () => "text",
    toDriver: (data) => {
      assertWritable(data, inline)
      return JSON.stringify(data)
    },
    fromDriver: (raw) => read(raw, inline),
  })()

function hasAssetHint(part: Record<string, unknown>, rawText: string, inline: boolean) {
  if (inline && mediaExtension.test(rawText)) return true
  if (part.type !== "tool") return false
  if (rawText.includes('"type":"file"')) return true
  if (part.name === "write" || rawText.includes('"tool":"write"')) return true
  return (part.name === "read" || rawText.includes('"tool":"read"')) && mediaExtension.test(rawText)
}

function isSettledPart(part: Record<string, unknown>, state: Record<string, unknown> | undefined) {
  if (part.type === "reasoning") return !isRecord(part.time) || part.time.completed != null
  if (part.type === "tool") return state?.status === "completed" || state?.status === "error"
  return false
}

async function encodePart(part: unknown, inline: boolean) {
  if (!isRecord(part)) return part
  if ("_oc_zstd" in part) {
    decodePart(part)
    return part
  }
  const state = isRecord(part.state) ? part.state : undefined
  if (!isSettledPart(part, state)) return part
  const rawText = JSON.stringify(part)
  const raw = Buffer.from(rawText)
  if (raw.length < 1024 || raw.length > maxBytes) return part
  const offsets = Array.from({ length: Math.ceil(raw.length / block) }, (_, index) => index * block)
  const frames = await offsets.reduce<Promise<string[]>>(async (pending, offset) => {
    const list = await pending
    const frame = await Zstd.compress(raw.subarray(offset, offset + block), 3)
    list.push(frame.toString("base64"))
    return list
  }, Promise.resolve([]))
  // Keep fields queried by SQL (projector, stats, sweep, restart). Omit required detail fields so
  // an older binary cannot silently interpret a partial tool result as a complete one.
  const metadata = isRecord(state?.metadata) ? state.metadata : undefined
  const jobID = typeof metadata?.jobID === "string" ? metadata.jobID : undefined
  const asset = hasAssetHint(part, rawText, inline)
  const packed = {
    type: part.type,
    ...(part.id !== undefined ? { id: part.id } : {}),
    ...(part.name !== undefined ? { name: part.name } : {}),
    ...(part.time !== undefined ? { time: part.time } : {}),
    ...(part.type === "tool"
      ? {
          state: {
            status: state?.status,
            ...(jobID !== undefined ? { metadata: { jobID } } : {}),
          },
        }
      : {}),
    _oc_zstd: {
      version: 1,
      ...(part.type === "reasoning" && typeof part.text === "string" ? { textLength: part.text.length } : {}),
      preview: summary(part),
      ...(asset ? { asset: true } : {}),
      frames,
      sha256: digest(raw),
    },
  }
  if (Buffer.byteLength(JSON.stringify(packed)) >= (raw.length * 7) / 8) return part
  if (JSON.stringify(decodePart(packed).value) !== rawText) {
    throw new CodecError({ reason: "checksum_mismatch", message: "Compressed history round-trip mismatch" })
  }
  return packed
}

export async function encode(raw: string, inline: boolean) {
  if (raw.length < 256 || Buffer.byteLength(raw) > maxBytes) return
  const parsed = parseJson(raw)
  if (Option.isNone(parsed)) throw new CodecError({ reason: "invalid_json", message: "Invalid history JSON" })
  if (!isRecord(parsed.value)) return
  // Preserve even the byte representation of legacy JSON. Skip noncanonical rows.
  if (JSON.stringify(parsed.value) !== raw) return
  const data = parsed.value
  if (inline) {
    if (!isRecord(data.time) || data.time.completed == null) return
    if (!Array.isArray(data.content) || data.content.length === 0) return
    const content = await data.content.reduce<Promise<unknown[]>>(async (pending, item) => {
      const list = await pending
      list.push(await encodePart(item, true))
      return list
    }, Promise.resolve([]))
    const next = JSON.stringify({ ...data, content })
    if (next === raw || Buffer.byteLength(next) >= Buffer.byteLength(raw)) return
    return next
  }
  const encoded = await encodePart(data, false)
  if (encoded === data) return
  const next = JSON.stringify(encoded)
  if (next === raw || Buffer.byteLength(next) >= Buffer.byteLength(raw)) return
  return next
}

export function restore(raw: string, inline: boolean) {
  if (!raw.includes('"_oc_zstd"')) return
  const decoded = decodeWithMeta(raw, inline)
  if (!decoded.unpacked) return
  const next = JSON.stringify(decoded.data)
  if (next !== raw) return next
}
