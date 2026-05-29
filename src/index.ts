/**
 * yuumi-ts
 *
 * TypeScript/Node.js SDK for the Yuumi IPC protocol v2.
 * See https://github.com/YuumiConnectionLibrary/yuumi-spec for the wire format.
 *
 * Implementation pending.
 */

// Planned exports — implementation pending
export type { Client } from './client.js';
export { Channel, Encoding, StatusCode } from './types.js';
export type { ReconnectPolicy, MessageHandler, HeartbeatHandler, ErrorHandler } from './types.js';
export { connect } from './client.js';
