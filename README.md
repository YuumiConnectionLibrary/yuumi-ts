# yuumi-ts

> **Work in progress** — TypeScript/Node.js SDK for the [Yuumi IPC protocol](https://github.com/YuumiConnectionLibrary/yuumi-spec).

## Planned API

```typescript
import { connect, Channel } from 'yuumi';

const client = await connect('my-service');

client.onMessage((data, channel) => {
  console.log(`received on ${Channel[channel]}:`, data);
});

client.onHeartbeat((ts) => console.log('heartbeat ts=', ts));
client.onError((err) => console.error('error:', err));

client.listen();

await client.send({ status: 'ready' }, Channel.Command);
const [data, channel] = await client.receive();
console.log(data, channel);

await client.close();
```

## Planned reconnect policy

```typescript
import { connect, ReconnectPolicy } from 'yuumi';

const client = await connect('my-service', {
  maxAttempts: 5,
  initialDelay: 0.1,
  maxDelay: 2.0,
  jitter: 0.10,
} satisfies ReconnectPolicy);
```

## Planned API surface

| Symbol | Description |
|---|---|
| `connect(pipeName, policy?)` | Dial, handshake, return `Client` |
| `client.send(data, channel)` | Encode and send a data frame |
| `client.receive()` | Read one frame → `[data, Channel]` |
| `client.listen()` | Start background read loop |
| `client.onMessage(fn)` | `fn(data, channel)` |
| `client.onHeartbeat(fn)` | `fn(ts: number)` |
| `client.onError(fn)` | `fn(err: Error)` |
| `client.close()` | Graceful shutdown |
| `ReconnectPolicy` | Backoff config: `maxAttempts`, `initialDelay`, `maxDelay`, `jitter` |

## Channels

| Constant | Value | Purpose |
|---|---|---|
| `Channel.Control` | `0` | Heartbeat, lifecycle |
| `Channel.Command` | `1` | Commands |
| `Channel.Log` | `2` | Log output |
| `Channel.Data` | `3` | Application payload |

## Planned dependencies

- [`@msgpack/msgpack`](https://github.com/msgpack/msgpack-javascript) — MsgPack encoding
- Node.js `net` built-in — Unix domain socket I/O

## Requirements

- Node.js 20+
- TypeScript 5.4+

## Wire protocol

See [yuumi-spec](https://github.com/YuumiConnectionLibrary/yuumi-spec) for the canonical wire format and conformance test vectors.

## Issues

Questions or design suggestions? [Open an issue](https://github.com/YuumiConnectionLibrary/yuumi-ts/issues).
