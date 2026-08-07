# yuumi-ts

`yuumi-ts` is the TypeScript/Node.js Engine SDK for Yuumi wire protocol
version `1`. The Go application is the only client and owns the local
listener. A TypeScript engine derives the same address and performs one
explicit outbound connection.

The SDK does not expose a listener, client, Runner, process launcher,
reconnection policy, or application payload schema.

## Requirements

- Node.js 24 LTS or newer
- Current stable Go only for the real cross-SDK integration test
- Linux, macOS, or Windows
- `@msgpack/msgpack`, the only runtime dependency

Windows uses a byte-stream Named Pipe. Linux and macOS use a Unix domain stream
socket. Both are dialed through Node's standard `net.createConnection` API;
there is no TCP fallback, native addon, precompiled binary, or install-time
native build.

## Install

```bash
npm install yuumi
```

## Engine example

```ts
import { Channel, Engine, EngineConfig } from "yuumi";

const engine = new Engine(new EngineConfig(
  "example",
  "0123456789abcdef0123456789abcdef",
));

engine.onSessionConnected((session) => {
  console.log(`connected: ${session.sessionId} epoch=${session.epoch}`);
});

engine.onMessage(async (event) => {
  if (event.responder !== undefined) {
    await event.responder.respond({ ok: true });
    return;
  }
  await engine.send(Channel.Data, { observed: event.payload });
});

engine.onError((error) => {
  console.error(`${error.kind}: ${error.cause}`);
});

engine.onSessionDisconnected((event) => {
  console.log(`disconnected: ${event.terminal.reason}`);
});

try {
  await engine.connect();
  await runApplicationLoop();
} finally {
  await engine.close();
}
```

`connect()` performs one dial and handshake attempt and never retries.
After disconnect, the same object returns to `idle`; a new session requires a
new application call to `connect()`.

Applications may send only `Channel.Log` and `Channel.Data`. A responder is
available only on correlated input, is single-use and epoch-bound, and always
writes its correlated response on `Channel.Data`.

## Configuration

`EngineConfig` requires an endpoint name and a 32-character lowercase
hexadecimal token. Defaults are:

- MessagePack preferred over JSON;
- `CAP_CORRELATION` enabled;
- 10-second complete dial and handshake timeout;
- bounded application queue capacity of 64;
- heartbeat every 30 seconds with a three-interval miss limit;
- fragment expiry after 15 seconds and at most 16 active sequences.

Durations are milliseconds. `heartbeat.disabled` is the explicit opt-out.
`expectedGoPid` is an optional check of the PID carried by the handshake; zero
is distinct from absence.

The canonical address is:

```text
Windows: \\.\pipe\yuumi-<endpointName>-<token>
Unix:   <os-temp-dir>/yuumi-<first-32-hex-of-SHA-256>.sock
```

The Unix digest input is the exact UTF-8 byte sequence
`yuumi NUL endpointName NUL token`. The temporary directory comes from
`os.tmpdir()`. macOS rejects a pathname longer than 103 encoded bytes before
dialing; addresses are never truncated or relocated.

## Event loop and backpressure

Socket reads, frame parsing, heartbeat, writes, and close never await
application handlers. Application events use a bounded logical queue and are
delivered in order without overlapping handlers. Each callback begins in a
separate `setImmediate` turn, and a returned Promise is awaited only by the
application dispatcher.

If the configured queue is full, the session closes terminally. Already
accepted events drain in order, followed by the reserved `backpressure` error
and disconnected event. Callback throws and rejections become observable
`application` errors.

A synchronous CPU-bound callback still blocks JavaScript's single event-loop
thread. The SDK cannot provide thread isolation; applications that need it
must move CPU work to worker threads.

`close()` is idempotent. It cancels a connecting attempt, closes the socket,
stops timers, rejects new work, invalidates responders, and clears
fragment/session state. It does not wait for a user-owned callback Promise that
cannot be cancelled by JavaScript.

## Protocol and conformance

The suite implements the 25 canonical Engine cases and consumes the frozen
vectors from [`yuumi-spec/test-vectors`](../yuumi-spec/test-vectors). It also
starts the private TypeScript fixture and delegates the common end-to-end
scenarios to the tagged Go driver over the platform-native transport. Files
under tests/ are excluded from the published package.

```bash
npm run typecheck
npm test
```

On WSL, the repository can install the pinned native Linux Node.js LTS archive
under the ignored `.tools/` directory, verify its checksum, install dependencies
in an isolated WSL workspace and run the complete suite, including the real
Go-to-TypeScript cell. The Windows `node_modules/` directory is left untouched:

```bash
bash scripts/verify-wsl.sh
```

The authoritative contracts are
[`ENGINE_API.md`](../yuumi-spec/ENGINE_API.md) and
[`PROTOCOL.md`](../yuumi-spec/PROTOCOL.md).

The required CI matrix, immutable spec pin, artifacts, timeout, cleanup, and
local equivalents are documented in [`CI.md`](CI.md).
