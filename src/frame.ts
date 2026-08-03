import { ProtocolFailure } from "./error.js";
import { encodeControl } from "./encoding.js";
import { Channel, ErrorPhase, MAX_MESSAGE_SIZE, StatusCode } from "./types.js";

export const FLAG_FRAGMENT = 0x01;
export const FLAG_LAST_FRAGMENT = 0x02;
export const FLAG_CORRELATED = 0x04;
export const KNOWN_FLAGS = FLAG_FRAGMENT | FLAG_LAST_FRAGMENT | FLAG_CORRELATED;
export const FRAME_HEADER_SIZE = 6;

export function buildFrame(channel: Channel, flags: number, payload: Buffer): Buffer {
  if (payload.length > MAX_MESSAGE_SIZE) {
    throw new ProtocolFailure(
      StatusCode.ErrPayloadTooLarge,
      ErrorPhase.ApplicationSend,
      "frame payload exceeds 16 MiB",
    );
  }
  const packet = Buffer.allocUnsafe(FRAME_HEADER_SIZE + payload.length);
  packet.writeUInt32BE(payload.length, 0);
  packet[4] = channel;
  packet[5] = flags;
  payload.copy(packet, FRAME_HEADER_SIZE);
  return packet;
}

export function buildControlFrame(value: Readonly<Record<string, unknown>>): Buffer {
  return buildFrame(Channel.Control, 0, encodeControl(value));
}
