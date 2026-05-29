import * as net from 'net';
import * as os from 'os';
import { buildFrame, buildHandshakePacket, checkFrameHeader, decodePayload, encodePayload } from './protocol.js';
import { dialTransport, resolveTransportAddress } from './transport.js';
import {
  Channel, Encoding, ErrorHandler, HeartbeatHandler, MessageHandler,
  ReconnectPolicy, StatusCode, YuumiError,
} from './types.js';

function isHeartbeat(data: unknown): data is { type: 'heartbeat'; ts: number } {
  return (
    typeof data === 'object' &&
    data !== null &&
    (data as Record<string, unknown>)['type'] === 'heartbeat' &&
    typeof (data as Record<string, unknown>)['ts'] === 'number'
  );
}

function backoffDelay(attempt: number, policy: ReconnectPolicy): number {
  const jitter = policy.jitter ?? 0.1;
  const base = Math.min(policy.initialDelay * Math.pow(2, attempt - 1), policy.maxDelay);
  const sign = attempt % 2 === 0 ? 1 : -1;
  return Math.max(0, base + sign * base * jitter * 0.5);
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

type PendingReceive = {
  resolve: (v: [unknown, Channel]) => void;
  reject:  (e: YuumiError) => void;
};

export class Client {
  private socket: net.Socket;
  private encoding: Encoding;
  private buffer: Buffer = Buffer.alloc(0);

  private messageHandler?:   MessageHandler;
  private heartbeatHandler?: HeartbeatHandler;
  private errorHandler?:     ErrorHandler;

  // Queue for pending receive() promises
  private receiveQueue: PendingReceive[] = [];
  // Queue for early frames (arrived before any receive() or listen())
  private frameQueue: Array<[unknown, Channel]> = [];
  // Queue for early errors
  private errorQueue: YuumiError[] = [];

  // ── Constructor ───────────────────────────────────────────────────────────

  /** Low-level constructor — no handshake (use in tests). */
  constructor(socket: net.Socket, encoding: Encoding = Encoding.Json) {
    this.socket = socket;
    this.encoding = encoding;

    socket.on('data', (chunk: Buffer) => this.onData(chunk));
    socket.on('error', (err: Error) => this.onSocketError(err));
    socket.on('close', () => this.onSocketClose());
  }

  // ── Factories ──────────────────────────────────────────────────────────────

  static async connect(pipeName: string, timeoutMs = 5000): Promise<Client> {
    const sock = await dialTransport(pipeName, timeoutMs);
    const encoding = await Client.performHandshake(sock);
    return new Client(sock, encoding);
  }

  static async connectWithPolicy(
    pipeName: string,
    policy: ReconnectPolicy,
    timeoutMs = 5000,
  ): Promise<Client> {
    if (policy.maxAttempts <= 0) {
      return Client.connect(pipeName, timeoutMs);
    }
    let lastErr!: YuumiError;
    for (let attempt = 1; attempt <= policy.maxAttempts; attempt++) {
      try {
        return await Client.connect(pipeName, timeoutMs);
      } catch (e) {
        lastErr = e as YuumiError;
        if (attempt < policy.maxAttempts) {
          await sleep(backoffDelay(attempt, policy) * 1000);
        }
      }
    }
    throw lastErr;
  }

  // ── Callbacks ──────────────────────────────────────────────────────────────

  onMessage(fn: MessageHandler): void  { this.messageHandler   = fn; }
  onHeartbeat(fn: HeartbeatHandler): void { this.heartbeatHandler = fn; }
  onError(fn: ErrorHandler): void      { this.errorHandler     = fn; }

  // ── I/O ───────────────────────────────────────────────────────────────────

  /** Start dispatching frames to on_message (no-op — data flows automatically). */
  listen(): void { /* event loop already running */ }

  send(data: unknown, channel: Channel = Channel.Command): Promise<void> {
    return new Promise((resolve, reject) => {
      const frame = buildFrame(data, channel, this.encoding);
      this.socket.write(frame, (err) => {
        if (err) reject(new YuumiError(StatusCode.ErrWriteFailed, err.message));
        else resolve();
      });
    });
  }

  receive(): Promise<[unknown, Channel]> {
    if (this.errorQueue.length > 0) {
      return Promise.reject(this.errorQueue.shift()!);
    }
    if (this.frameQueue.length > 0) {
      return Promise.resolve(this.frameQueue.shift()!);
    }
    return new Promise<[unknown, Channel]>((resolve, reject) => {
      this.receiveQueue.push({ resolve, reject });
    });
  }

  close(): Promise<void> {
    return new Promise(resolve => {
      this.socket.destroy();
      resolve();
    });
  }

  // ── Socket events ─────────────────────────────────────────────────────────

  private onData(chunk: Buffer): void {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    this.processFrames();
  }

  private processFrames(): void {
    while (this.buffer.length >= 6) {
      const length  = this.buffer.readUInt32BE(0);
      const channel = this.buffer[4] as Channel;
      const flags   = this.buffer[5];

      // Check oversized before waiting for body (length only in header)
      if (length > 16 * 1024 * 1024) {
        this.buffer = this.buffer.slice(6);
        this.dispatchError(new YuumiError(StatusCode.ErrProtocolViolation, 'payload too large'));
        return;
      }

      if (this.buffer.length < 6 + length) break; // wait for more data

      if (flags !== 0) {
        this.buffer = this.buffer.slice(6 + length);
        this.dispatchError(new YuumiError(
          StatusCode.ErrProtocolViolation,
          `frame flags must be 0x00, got 0x${flags.toString(16).padStart(2, '0')}`,
        ));
        return;
      }

      const payload = this.buffer.slice(6, 6 + length);
      this.buffer = this.buffer.slice(6 + length);

      let data: unknown;
      try {
        data = decodePayload(payload, this.encoding);
      } catch (e) {
        this.dispatchError(new YuumiError(StatusCode.ErrInternal, String(e)));
        continue;
      }

      this.dispatchFrame(data, channel);
    }
  }

  private dispatchFrame(data: unknown, channel: Channel): void {
    // Intercept heartbeat on ChannelControl
    if (channel === Channel.Control && isHeartbeat(data)) {
      this.heartbeatHandler?.(data.ts);
      return;
    }

    // Pending receive() takes priority
    const pending = this.receiveQueue.shift();
    if (pending) { pending.resolve([data, channel]); return; }

    // Registered on_message handler
    if (this.messageHandler) { this.messageHandler(data, channel); return; }

    // Buffer for a future receive()
    this.frameQueue.push([data, channel]);
  }

  private dispatchError(err: YuumiError): void {
    const pending = this.receiveQueue.shift();
    if (pending) { pending.reject(err); return; }

    this.errorHandler?.(err);
    this.errorQueue.push(err);
  }

  private onSocketError(err: Error): void {
    const yuumiErr = new YuumiError(StatusCode.ErrConnectionLost, err.message);
    this.dispatchError(yuumiErr);
  }

  private onSocketClose(): void {
    const yuumiErr = new YuumiError(StatusCode.ErrConnectionLost, 'connection closed');
    // Reject all pending receives
    for (const pending of this.receiveQueue) { pending.reject(yuumiErr); }
    this.receiveQueue = [];
    // Notify error handler once
    this.errorHandler?.(yuumiErr);
  }

  // ── Handshake (static internal) ───────────────────────────────────────────

  private static performHandshake(socket: net.Socket): Promise<Encoding> {
    return new Promise((resolve, reject) => {
      const pid = process.pid;
      const packet = buildHandshakePacket(pid);

      socket.write(packet, (writeErr) => {
        if (writeErr) {
          reject(new YuumiError(StatusCode.ErrWriteFailed, writeErr.message));
          return;
        }

        let ackBuf = Buffer.alloc(0);
        const onData = (chunk: Buffer) => {
          ackBuf = Buffer.concat([ackBuf, chunk]);
          if (ackBuf.length < 4) return;
          socket.off('data', onData);
          socket.off('error', onError);

          const ack = ackBuf.slice(0, 4);
          if (ack[1] !== 0 || ack[2] !== 0 || ack[3] !== 0) {
            reject(new YuumiError(StatusCode.ErrProtocolViolation, 'ACK reserved bytes must be 0x00'));
            return;
          }
          const enc = ack[0];
          if (enc !== Encoding.Json && enc !== Encoding.MsgPack) {
            reject(new YuumiError(StatusCode.ErrProtocolViolation, `unknown encoding in ACK: 0x${enc.toString(16)}`));
            return;
          }
          // Push leftover bytes back to processing
          if (ackBuf.length > 4) {
            socket.unshift(ackBuf.slice(4));
          }
          resolve(enc as Encoding);
        };
        const onError = (e: Error) => {
          socket.off('data', onData);
          reject(new YuumiError(StatusCode.ErrMagicMismatch, `ACK not received: ${e.message}`));
        };

        socket.on('data', onData);
        socket.once('error', onError);
      });
    });
  }
}

// ── Top-level connect helper ──────────────────────────────────────────────────

export async function connect(
  pipeName: string,
  policy?: ReconnectPolicy,
  timeoutMs = 5000,
): Promise<Client> {
  if (policy && policy.maxAttempts > 0) {
    return Client.connectWithPolicy(pipeName, policy, timeoutMs);
  }
  return Client.connect(pipeName, timeoutMs);
}
