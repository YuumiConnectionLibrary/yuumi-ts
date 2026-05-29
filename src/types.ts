// Planned type definitions — implementation pending

export const MAGIC = 0x59554d49;
export const PROTOCOL_VERSION = 2;
export const MAX_MESSAGE_SIZE = 16 * 1024 * 1024;

export enum Channel {
  Control = 0x00,
  Command = 0x01,
  Log = 0x02,
  Data = 0x03,
}

export enum Encoding {
  JSON = 0x01,
  MsgPack = 0x02,
}

export enum StatusCode {
  OK = 200,
  ERR_PROTOCOL_VIOLATION = 403,
  ERR_PAYLOAD_TOO_LARGE = 413,
  ERR_ENCODING_UNSUPPORTED = 415,
}

export interface ReconnectPolicy {
  maxAttempts: number;
  initialDelay: number; // seconds
  maxDelay: number;     // seconds
  jitter?: number;      // default 0.10
}

export type MessageHandler = (data: unknown, channel: Channel) => void;
export type HeartbeatHandler = (ts: number) => void;
export type ErrorHandler = (err: Error) => void;
