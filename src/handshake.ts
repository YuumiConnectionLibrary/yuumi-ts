import { Encoding, IMPLEMENTED_CAPABILITIES, MAGIC, PROTOCOL_VERSION } from "./types.js";

export interface Handshake {
  readonly magic: number;
  readonly version: number;
  readonly pid: number;
  readonly encodingMask: number;
  readonly capabilities: number;
}

export function parseHandshake(packet: Buffer): Handshake {
  return {
    magic: packet.readUInt32BE(0),
    version: packet.readUInt32BE(4),
    pid: packet.readUInt32BE(8),
    encodingMask: packet[12],
    capabilities: packet.readUIntBE(13, 3),
  };
}

export function selectEncoding(
  supported: readonly Encoding[],
  advertisedMask: number,
): Encoding | undefined {
  return supported.find((encoding) => (advertisedMask & encoding) !== 0);
}

export function buildAck(encoding: Encoding, capabilities: number): Buffer {
  const ack = Buffer.alloc(4);
  ack[0] = encoding;
  ack.writeUIntBE(capabilities & IMPLEMENTED_CAPABILITIES, 1, 3);
  return ack;
}

export { MAGIC, PROTOCOL_VERSION };
