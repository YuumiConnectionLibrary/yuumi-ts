import { decode, encode } from "@msgpack/msgpack";

import { ProtocolFailure } from "./error.js";
import { Encoding, ErrorPhase, StatusCode } from "./types.js";

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });

function rejectNonFinite(_key: string, value: unknown): unknown {
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new TypeError("non-finite JSON numbers are not permitted");
  }
  return value;
}

export function encodePayload(value: unknown, encoding: Encoding): Buffer {
  try {
    if (encoding === Encoding.MessagePack) {
      return Buffer.from(encode(value));
    }
    if (encoding === Encoding.Json) {
      const output = JSON.stringify(value, rejectNonFinite);
      if (output === undefined) {
        throw new TypeError("value has no JSON representation");
      }
      return Buffer.from(output, "utf8");
    }
  } catch (cause) {
    throw new ProtocolFailure(
      StatusCode.ErrProtocolViolation,
      ErrorPhase.ApplicationSend,
      `payload serialization failed: ${cause instanceof Error ? cause.message : String(cause)}`,
    );
  }
  throw new ProtocolFailure(
    StatusCode.ErrEncodingUnsupported,
    ErrorPhase.ApplicationSend,
    "selected encoding is unsupported",
  );
}

export function decodePayload(payload: Buffer, encoding: Encoding): unknown {
  try {
    if (encoding === Encoding.MessagePack) {
      return decode(payload);
    }
    if (encoding === Encoding.Json) {
      return JSON.parse(UTF8_DECODER.decode(payload));
    }
  } catch {
    throw new ProtocolFailure(
      StatusCode.ErrProtocolViolation,
      ErrorPhase.FrameDecode,
      "application payload cannot be decoded with the negotiated encoding",
    );
  }
  throw new ProtocolFailure(
    StatusCode.ErrEncodingUnsupported,
    ErrorPhase.FrameDecode,
    "selected encoding is unsupported",
  );
}

export function encodeControl(value: Readonly<Record<string, unknown>>): Buffer {
  return encodePayload(value, Encoding.Json);
}

export function decodeControl(payload: Buffer): Readonly<Record<string, unknown>> {
  const value = decodePayload(payload, Encoding.Json);
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new ProtocolFailure(
      StatusCode.ErrProtocolViolation,
      ErrorPhase.FrameDecode,
      "Control payload must be an object with a string type",
    );
  }
  const record = value as Record<string, unknown>;
  if (typeof record.type !== "string") {
    throw new ProtocolFailure(
      StatusCode.ErrProtocolViolation,
      ErrorPhase.FrameDecode,
      "Control payload must be an object with a string type",
    );
  }
  return record;
}
