import * as fs from 'fs';
import * as net from 'net';
import * as os from 'os';
import * as path from 'path';

import { Client, connect } from '../src/client';
import { buildHandshakePacket, buildFrame, decodePayload } from '../src/protocol';
import { resolveTransportAddress } from '../src/transport';
import {
  Channel, Encoding, ReconnectPolicy, StatusCode, YuumiError,
  MAX_MESSAGE_SIZE,
} from '../src/types';

// ── Helpers ───────────────────────────────────────────────────────────────────

const VECTORS = path.join(__dirname, '..', '..', 'yuumi-spec', 'test-vectors');

function readVector(name: string): Buffer {
  return fs.readFileSync(path.join(VECTORS, name));
}

const IS_UNIX = process.platform !== 'win32';

/** Create a real Unix socket pair for mock tests (Unix only). */
function createSocketPair(): Promise<[net.Socket, net.Socket]> {
  return new Promise((resolve, reject) => {
    const sockPath = path.join(os.tmpdir(), `yuumi-ts-pair-${Date.now()}.sock`);
    try { fs.unlinkSync(sockPath); } catch { /* ignore */ }

    const server = net.createServer();
    server.listen(sockPath, () => {
      const client = net.createConnection(sockPath);
      server.once('connection', (serverConn) => {
        server.close();
        client.once('connect', () => resolve([client, serverConn]));
      });
    });
    server.once('error', reject);
  });
}

function uniquePipe(tag: string): string {
  return `yuumi-ts-${tag}-${Date.now()}`;
}

function mkFrame(payload: Buffer, channel: Channel, flags = 0): Buffer {
  const header = Buffer.alloc(6);
  header.writeUInt32BE(payload.length, 0);
  header[4] = channel;
  header[5] = flags;
  return Buffer.concat([header, payload]);
}

// ─── 1. Handshake vector ─────────────────────────────────────────────────────

test('handshake_packet_matches_vector', () => {
  const got = buildHandshakePacket(1234);
  const expected = readVector('handshake_valid.bin');
  expect(got).toEqual(expected);
});

// ─── 2. Frame decode round-trip ───────────────────────────────────────────────

(IS_UNIX ? test : test.skip)('frame_decode_roundtrip_from_vector', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);

  serverSock.write(readVector('frame_channel_command.bin'));

  const [data, channel] = await client.receive();
  expect(channel).toBe(Channel.Command);
  expect((data as Record<string, unknown>)['action']).toBe('test');

  await client.close();
  serverSock.destroy();
});

// ─── 3. Oversized frame guard ────────────────────────────────────────────────

(IS_UNIX ? test : test.skip)('frame_max_size_guard_from_vector', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);

  serverSock.write(readVector('frame_oversized.bin'));

  await expect(client.receive()).rejects.toMatchObject({
    code: StatusCode.ErrProtocolViolation,
  });

  serverSock.destroy();
});

// ─── 4. Channel dispatch ─────────────────────────────────────────────────────

(IS_UNIX ? test : test.skip)('channel_dispatch', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);

  const received: Channel[] = [];
  const done = new Promise<void>(resolve => {
    client.onMessage((_data, ch) => { received.push(ch); resolve(); });
  });
  client.listen();

  const payload = Buffer.from('{"msg":"hello"}');
  serverSock.write(mkFrame(payload, Channel.Log));

  await done;
  expect(received).toEqual([Channel.Log]);

  await client.close();
  serverSock.destroy();
});

// ─── 5. Pipe name truncation ─────────────────────────────────────────────────

test('resolve_transport_address_pipe_name_limit', () => {
  const long = 'a'.repeat(96);
  const expected = resolveTransportAddress('a'.repeat(64));
  expect(resolveTransportAddress(long)).toBe(expected);
});

// ─── 6. Connect / send / receive / close ─────────────────────────────────────

(IS_UNIX ? test : test.skip)('connect_send_receive_close', async () => {
  const pipeName = uniquePipe('csrc');
  const sockPath = resolveTransportAddress(pipeName);
  try { fs.unlinkSync(sockPath); } catch { /* ignore */ }

  const serverReady = new Promise<void>((resolve) => {
    const server = net.createServer(async (conn) => {
      server.close();

      // read handshake
      const hs = await new Promise<Buffer>(r => conn.once('data', r));
      expect(hs).toEqual(buildHandshakePacket(process.pid));

      // send ACK
      conn.write(Buffer.from([Encoding.Json, 0, 0, 0]));

      // read one data frame
      const frameData = await new Promise<Buffer>(r => conn.once('data', r));
      const len = frameData.readUInt32BE(0);
      expect(frameData[4]).toBe(Channel.Command);
      const body = frameData.slice(6, 6 + len);
      expect(JSON.parse(body.toString())).toEqual({ ping: 'pong' });

      // send reply
      conn.write(mkFrame(Buffer.from('{"ok":true}'), Channel.Data));
    });
    server.listen(sockPath, () => resolve());
  });

  await serverReady;
  const client = await connect(pipeName);
  await client.send({ ping: 'pong' }, Channel.Command);
  const [data, channel] = await client.receive();
  await client.close();

  expect(channel).toBe(Channel.Data);
  expect((data as Record<string, unknown>)['ok']).toBe(true);

  try { fs.unlinkSync(sockPath); } catch { /* ignore */ }
});

// ─── 7. Heartbeat callback ───────────────────────────────────────────────────

(IS_UNIX ? test : test.skip)('heartbeat_callback', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);

  const ts = await new Promise<number>(resolve => {
    client.onHeartbeat(t => resolve(t));
    client.listen();
    const payload = Buffer.from('{"type":"heartbeat","ts":1717000000}');
    serverSock.write(mkFrame(payload, Channel.Control));
  });

  expect(ts).toBe(1_717_000_000);
  await client.close();
  serverSock.destroy();
});

// ─── 8. Heartbeat not dispatched to on_message ───────────────────────────────

(IS_UNIX ? test : test.skip)('heartbeat_not_dispatched_to_on_message', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);

  let messageCalled = false;
  client.onMessage(() => { messageCalled = true; });
  client.onHeartbeat(() => {});
  client.listen();

  const payload = Buffer.from('{"type":"heartbeat","ts":1717000000}');
  serverSock.write(mkFrame(payload, Channel.Control));

  await new Promise(r => setTimeout(r, 100));
  expect(messageCalled).toBe(false);

  await client.close();
  serverSock.destroy();
});

// ─── 9. on_error called on connection lost ───────────────────────────────────

(IS_UNIX ? test : test.skip)('on_error_called_on_connection_lost', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);

  const errReceived = new Promise<YuumiError>(resolve => {
    client.onError(e => resolve(e));
  });
  client.listen();

  serverSock.destroy(); // close server side

  const err = await errReceived;
  expect(err.code).toBe(StatusCode.ErrConnectionLost);

  clientSock.destroy();
});

// ─── 10. Frame flags violation ───────────────────────────────────────────────

(IS_UNIX ? test : test.skip)('frame_flags_violation', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);

  const payload = Buffer.from('{"x":1}');
  serverSock.write(mkFrame(payload, Channel.Command, 0xFF));

  await expect(client.receive()).rejects.toMatchObject({
    code: StatusCode.ErrProtocolViolation,
  });

  serverSock.destroy();
  clientSock.destroy();
});

// ─── 11. ACK reserved bytes rejected ────────────────────────────────────────

(IS_UNIX ? test : test.skip)('ack_reserved_bytes_rejected', async () => {
  const pipeName = uniquePipe('ack-bad');
  const sockPath = resolveTransportAddress(pipeName);
  try { fs.unlinkSync(sockPath); } catch { /* ignore */ }

  const serverReady = new Promise<void>(resolve => {
    const server = net.createServer((conn) => {
      server.close();
      conn.once('data', () => {
        conn.write(Buffer.from([Encoding.Json, 0x00, 0x00, 0xFF])); // bad reserved
        conn.end();
      });
    });
    server.listen(sockPath, () => resolve());
  });

  await serverReady;
  await expect(Client.connect(pipeName)).rejects.toMatchObject({
    code: StatusCode.ErrProtocolViolation,
  });

  try { fs.unlinkSync(sockPath); } catch { /* ignore */ }
});

// ─── 12. Close (RAII equivalent) ────────────────────────────────────────────

(IS_UNIX ? test : test.skip)('close_destroys_socket', async () => {
  const [clientSock, serverSock] = await createSocketPair();
  const client = new Client(clientSock, Encoding.Json);
  await client.close();
  // Should not throw — socket is destroyed
  serverSock.destroy();
});

// ─── 13. Reconnect policy — no retry ────────────────────────────────────────

(IS_UNIX ? test : test.skip)('reconnect_policy_no_retry', async () => {
  const pipeName = uniquePipe('no-retry');
  const policy: ReconnectPolicy = { maxAttempts: 0, initialDelay: 0.05, maxDelay: 0.1 };
  const start = Date.now();
  await expect(connect(pipeName, policy, 100)).rejects.toMatchObject({
    code: StatusCode.ErrPipeFailed,
  });
  expect(Date.now() - start).toBeLessThan(500);
});

// ─── 14. Reconnect policy — max attempts ────────────────────────────────────

(IS_UNIX ? test : test.skip)('reconnect_policy_max_attempts', async () => {
  const pipeName = uniquePipe('max-retry');
  const policy: ReconnectPolicy = { maxAttempts: 3, initialDelay: 0.02, maxDelay: 0.02 };
  const start = Date.now();
  await expect(connect(pipeName, policy, 50)).rejects.toMatchObject({
    code: StatusCode.ErrPipeFailed,
  });
  // Must have waited at least 2 backoff intervals
  expect(Date.now() - start).toBeGreaterThan(20);
});
