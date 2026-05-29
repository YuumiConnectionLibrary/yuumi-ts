// Yuumi type definitions — wire protocol v2

export const MAGIC = 0x59554d49;
export const PROTOCOL_VERSION = 2;
export const MAX_MESSAGE_SIZE = 16 * 1024 * 1024;
export const MAX_PIPE_NAME_BYTES = 64;

export enum Channel {
  Control = 0x00,
  Command = 0x01,
  Log     = 0x02,
  Data    = 0x03,
}

export enum Encoding {
  Json    = 0x01,
  MsgPack = 0x02,
}

export enum StatusCode {
  HandshakeStart    = 100,
  Connecting        = 101,
  OkConnected       = 200,
  OkMessageReceived = 201,
  OkHeartbeat       = 202,
  ErrMagicMismatch     = 400,
  ErrVersionMismatch   = 401,
  ErrPidMismatch       = 402,
  ErrProtocolViolation = 403,
  ErrPipeFailed      = 500,
  ErrReadTimeout     = 501,
  ErrWriteFailed     = 502,
  ErrConnectionLost  = 503,
  ErrInternal        = 599,
}

export class YuumiError extends Error {
  constructor(public readonly code: StatusCode, public readonly detail: string) {
    super(`[YUUMI_ERR][${code}] ${detail}`);
    this.name = 'YuumiError';
  }
}

export interface ReconnectPolicy {
  maxAttempts: number;
  initialDelay: number; // seconds
  maxDelay: number;     // seconds
  jitter?: number;      // default 0.10
}

export type MessageHandler   = (data: unknown, channel: Channel) => void;
export type HeartbeatHandler = (ts: number) => void;
export type ErrorHandler     = (err: YuumiError) => void;
