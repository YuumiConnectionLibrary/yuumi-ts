import * as msgpack from '@msgpack/msgpack';
import {
  Channel, Encoding, StatusCode, YuumiError,
  MAGIC, MAX_MESSAGE_SIZE, MAX_PIPE_NAME_BYTES, PROTOCOL_VERSION,
} from './types.js';

// ── Handshake ─────────────────────────────────────────────────────────────

export function buildHandshakePacket(pid: number): Buffer {
  const buf = Buffer.alloc(16);
  buf.writeUInt32BE(MAGIC, 0);
  buf.writeUInt32BE(PROTOCOL_VERSION, 4);
  buf.writeUInt32BE(pid >>> 0, 8);   // u32 BE
  buf[12] = 0x03;                    // EncodingCaps: JSON | MsgPack
  // buf[13..15] = 0 (reserved)
  return buf;
}

// ── Payload encode / decode ───────────────────────────────────────────────

export function encodePayload(data: unknown, encoding: Encoding): Buffer {
  if (encoding === Encoding.MsgPack) {
    return Buffer.from(msgpack.encode(data));
  }
  return Buffer.from(JSON.stringify(data), 'utf8');
}

export function decodePayload(bytes: Buffer, encoding: Encoding): unknown {
  if (encoding === Encoding.MsgPack) {
    return msgpack.decode(bytes);
  }
  return JSON.parse(bytes.toString('utf8'));
}

// ── Frame builder ─────────────────────────────────────────────────────────

export function buildFrame(data: unknown, channel: Channel, encoding: Encoding): Buffer {
  const payload = encodePayload(data, encoding);
  const header = Buffer.alloc(6);
  header.writeUInt32BE(payload.length, 0);
  header[4] = channel;
  header[5] = 0; // flags
  return Buffer.concat([header, payload]);
}

// ── Frame size guard (used inline by Client) ──────────────────────────────

export function checkFrameHeader(length: number, flags: number): void {
  if (length > MAX_MESSAGE_SIZE) {
    throw new YuumiError(StatusCode.ErrProtocolViolation, 'payload too large');
  }
  if (flags !== 0) {
    throw new YuumiError(
      StatusCode.ErrProtocolViolation,
      `frame flags must be 0x00, got 0x${flags.toString(16).padStart(2, '0')}`,
    );
  }
}
