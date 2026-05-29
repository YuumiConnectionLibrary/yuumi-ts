/**
 * yuumi-ts — TypeScript/Node.js SDK for the Yuumi IPC protocol v2.
 * See https://github.com/YuumiConnectionLibrary/yuumi-spec
 */

export { Client, connect } from './client.js';
export { Diagnostic } from './diagnostic.js';
export { buildHandshakePacket, buildFrame, encodePayload, decodePayload } from './protocol.js';
export { resolveTransportAddress } from './transport.js';
export {
  Channel, Encoding, StatusCode, YuumiError,
  MAGIC, PROTOCOL_VERSION, MAX_MESSAGE_SIZE, MAX_PIPE_NAME_BYTES,
} from './types.js';
export type { ReconnectPolicy, MessageHandler, HeartbeatHandler, ErrorHandler } from './types.js';
