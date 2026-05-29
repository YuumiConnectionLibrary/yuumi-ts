// Planned Client class — implementation pending
import type { ReconnectPolicy, MessageHandler, HeartbeatHandler, ErrorHandler } from './types.js';

export interface Client {
  send(data: unknown, channel: import('./types.js').Channel): Promise<void>;
  receive(): Promise<[unknown, import('./types.js').Channel]>;
  listen(): void;
  onMessage(fn: MessageHandler): void;
  onHeartbeat(fn: HeartbeatHandler): void;
  onError(fn: ErrorHandler): void;
  close(): Promise<void>;
}

/** Dial a Yuumi server and return an authenticated Client. */
export async function connect(
  _pipeName: string,
  _policy?: ReconnectPolicy,
): Promise<Client> {
  throw new Error('yuumi-ts: implementation pending');
}
