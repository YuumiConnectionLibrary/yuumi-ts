const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const yuumi = require("../dist/index.js");
const { encodePayload } = require("../dist/encoding.js");
const {
  TOKEN, endpoint, establish, frame, handshake, openGoListener,
  resolveTransportAddress, vector, waitFor,
} = require("./testkit.js");

function config(options = {}, name = endpoint()) {
  return new yuumi.EngineConfig(name, TOKEN, {
    heartbeat: { disabled: true },
    ...options,
  });
}

function engine(options = {}, name) {
  const value = config(options, name);
  return { value, engine: new yuumi.Engine(value) };
}

async function connected(t, options = {}, handshakeOptions = {}) {
  const item = engine(options);
  const session = await establish(item.engine, item.value, handshakeOptions);
  t.after(async () => {
    await item.engine.close();
    await session.peer.close();
  });
  return { ...item, ...session };
}

function decodeJson(frameValue) {
  return JSON.parse(frameValue.payload.toString("utf8"));
}

test("EC-001 configuration is pure, frozen, and validated before dial", async () => {
  const invalid = [
    new yuumi.EngineConfig("bad/name", TOKEN),
    new yuumi.EngineConfig("ok", "ABCDEF0123456789ABCDEF0123456789"),
    config({ supportedEncodings: [] }),
    config({ supportedEncodings: [yuumi.Encoding.Json, yuumi.Encoding.Json] }),
    config({ supportedCapabilities: 2 }),
    config({ expectedGoPid: -1 }),
    config({ connectTimeoutMs: 0 }),
    config({ applicationQueueCapacity: 0 }),
    config({ heartbeat: { intervalMs: 0 } }),
    config({ fragmentation: { timeoutMs: 0 } }),
  ];
  for (const value of invalid) {
    const target = new yuumi.Engine(value);
    assert.equal(target.state, "idle");
    await assert.rejects(target.connect(), (error) => error.kind === yuumi.ErrorKind.Configuration);
    assert.equal(target.state, "idle");
  }
  const defaults = new yuumi.EngineConfig("defaults", TOKEN);
  assert.deepEqual(defaults.supportedEncodings, [yuumi.Encoding.MessagePack, yuumi.Encoding.Json]);
  assert.equal(defaults.connectTimeoutMs, 10000);
  assert.equal(defaults.applicationQueueCapacity, 64);
  assert.equal(Object.isFrozen(defaults), true);
});

test("EC-002 canonical address matches every frozen vector", () => {
  const data = JSON.parse(fs.readFileSync(
    path.join(__dirname, "..", "..", "yuumi-spec", "test-vectors", "address_derivation.json"),
    "utf8",
  ));
  for (const item of data.cases) {
    assert.equal(
      resolveTransportAddress(
        item.input.endpoint_name,
        item.input.token,
        item.input.os_temp_dir,
        "win32",
      ),
      item.expected.windows_address,
    );
    if (item.expected.macos_outcome === "accept") {
      assert.equal(
        resolveTransportAddress(
          item.input.endpoint_name,
          item.input.token,
          item.input.os_temp_dir,
          "darwin",
        ),
        item.expected.unix_address,
      );
    } else {
      assert.throws(() => resolveTransportAddress(
        item.input.endpoint_name,
        item.input.token,
        item.input.os_temp_dir,
        "darwin",
      ));
    }
  }
});

test("EC-003 engine uses only the platform-native dialer", async (t) => {
  const item = await connected(t);
  assert.equal("open" in yuumi.Engine.prototype, false);
  assert.equal("listen" in yuumi.Engine.prototype, false);
  assert.equal("address" in item.engine, false);
  assert.equal(item.engine.state, "connected");
});

test("EC-004 dial failure is typed and never creates an endpoint", async () => {
  const item = engine({ connectTimeoutMs: 100 });
  const address = resolveTransportAddress(item.value.endpointName, item.value.token);
  await assert.rejects(item.engine.connect(), (error) => error.kind === yuumi.ErrorKind.Dial);
  assert.equal(item.engine.state, "idle");
  if (process.platform !== "win32") assert.equal(fs.existsSync(address), false);
});

test("EC-005 handshake is exact and invalid input writes nothing", async () => {
  for (const [packet, status] of [
    [handshake({ magic: 0 }), yuumi.StatusCode.ErrMagicMismatch],
    [handshake({ version: 2 }), yuumi.StatusCode.ErrVersionMismatch],
    [handshake({ encodings: 0 }), yuumi.StatusCode.ErrEncodingUnsupported],
  ]) {
    const item = engine();
    const listener = await openGoListener(item.value);
    const attempt = item.engine.connect();
    const peer = await listener.peerPromise;
    await peer.write(packet);
    await assert.rejects(attempt, (error) => error.code === status);
    await assert.rejects(peer.read(1));
    listener.server.close();
  }
});

test("EC-006 encoding preference and capabilities intersect deterministically", async (t) => {
  const item = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json, yuumi.Encoding.MessagePack],
  }, { encodings: 3, capabilities: 0x800001 });
  assert.deepEqual(item.ack, vector("ack_cap_correlation.bin"));
  assert.equal(item.view.encoding, yuumi.Encoding.Json);
  assert.equal(item.view.capabilities, yuumi.CAP_CORRELATION);
});

test("EC-007 ACK and assignment establish in exact order", async (t) => {
  const item = await connected(t, {}, { fragmentHandshake: true });
  assert.deepEqual(item.ack, Buffer.from([yuumi.Encoding.MessagePack, 0, 0, 1]));
  assert.equal(item.assignment.channel, yuumi.Channel.Control);
  assert.equal(decodeJson(item.assignment).type, "session");
  assert.equal(decodeJson(item.assignment).session_id, item.view.sessionId);
  assert.equal(item.engine.session, item.view);
  assert.equal(Object.isFrozen(item.view), true);
});

test("EC-008 establishment write failure creates no session", async () => {
  const item = engine();
  const listener = await openGoListener(item.value);
  const attempt = item.engine.connect();
  const peer = await listener.peerPromise;
  peer.socket.destroy();
  await assert.rejects(attempt);
  assert.equal(item.engine.session, undefined);
  assert.equal(item.engine.state, "idle");
  listener.server.close();
});

test("EC-009 duplicate connect is rejected by state", async (t) => {
  const item = engine();
  const listener = await openGoListener(item.value);
  const first = item.engine.connect();
  await assert.rejects(item.engine.connect(), (error) => error.kind === yuumi.ErrorKind.State);
  const peer = await listener.peerPromise;
  await peer.write(handshake());
  await peer.read(4);
  await peer.readFrame();
  await first;
  await assert.rejects(item.engine.connect(), (error) => error.kind === yuumi.ErrorKind.State);
  await item.engine.close();
  await peer.close();
  listener.server.close();
});

test("EC-010 close is idempotent and reconnect is explicit", async (t) => {
  const item = await connected(t);
  const firstEpoch = item.view.epoch;
  await item.engine.close();
  await item.engine.close();
  assert.equal(item.engine.state, "idle");
  const replacement = await establish(item.engine, item.value);
  assert.ok(replacement.view.epoch > firstEpoch);
  await replacement.peer.close();
  await item.engine.close();
});

test("EC-011 frames and oversize bounds are exact", { timeout: 5000 }, async (t) => {
  const item = engine({ supportedEncodings: [yuumi.Encoding.Json] });
  const session = await establish(item.engine, item.value, { encodings: 1 });
  Object.assign(item, session);
  const errors = [];
  item.engine.onError((error) => errors.push(error));
  await item.peer.write(vector("frame_oversized.bin"));
  const control = await item.peer.readFrame();
  assert.equal(decodeJson(control).code, yuumi.StatusCode.ErrPayloadTooLarge);
  assert.equal(
    (await waitFor(() => errors[0], "EC-011 protocol diagnostic")).kind,
    yuumi.ErrorKind.Protocol,
  );
  await assert.rejects(item.peer.read(1));
});

test("EC-012 malformed frames never partially deliver", async (t) => {
  const item = await connected(t, { supportedEncodings: [yuumi.Encoding.Json] }, { encodings: 1 });
  const messages = [];
  item.engine.onMessage((event) => messages.push(event));
  await item.peer.write(frame(yuumi.Channel.Command, 0x80, Buffer.from("{}")));
  await item.peer.readFrame();
  await assert.rejects(item.peer.read(1));
  assert.deepEqual(messages, []);
});

test("EC-013 fragmentation is bounded and epoch-local", async (t) => {
  const valid = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
  }, { encodings: 1 });
  const messages = [];
  valid.engine.onMessage((event) => messages.push(event));
  await valid.peer.write(vector("frame_fragment_first.bin"));
  await valid.peer.write(vector("frame_fragment_last.bin"));
  assert.equal(
    (await waitFor(() => messages[0], "EC-013 fragmented message")).payload,
    "Hello World",
  );

  const expiring = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
    fragmentation: { timeoutMs: 20 },
  }, { encodings: 1 });
  const errors = [];
  expiring.engine.onError((error) => errors.push(error));
  await expiring.peer.write(vector("frame_fragment_first.bin"));
  assert.equal(
    (await waitFor(
      () => errors.find((error) => error.status === yuumi.StatusCode.ErrFragmentTimeout),
      "EC-013 fragment timeout",
    )).kind,
    yuumi.ErrorKind.Timeout,
  );
});

test("EC-014 responder uses Data, repeats ID, and is single-use", async (t) => {
  const item = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
  }, { encodings: 1, capabilities: 1 });
  let received;
  item.engine.onMessage((event) => {
    received = event;
  });
  await item.peer.write(vector("frame_correlated_request.bin"));
  const event = await waitFor(() => received, "EC-014 correlated responder");
  await event.responder.respond({ ok: true });
  const response = await item.peer.readFrame();
  assert.equal(response.channel, yuumi.Channel.Data);
  assert.equal(response.flags, 4);
  assert.equal(response.payload.readUInt32BE(0), 42);
  assert.deepEqual(JSON.parse(response.payload.subarray(4)), { ok: true });
  await assert.rejects(
    event.responder.respond({ again: true }),
    (error) => error.kind === yuumi.ErrorKind.StaleEpoch,
  );
});

test("EC-015 public sends are directional, ordered, and await writes", async (t) => {
  const item = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
  }, { encodings: 1 });
  await Promise.all([
    item.engine.send(yuumi.Channel.Data, { n: 1 }),
    item.engine.send(yuumi.Channel.Log, { n: 2 }),
  ]);
  const first = await item.peer.readFrame();
  const second = await item.peer.readFrame();
  assert.deepEqual(
    [[first.channel, decodeJson(first).n], [second.channel, decodeJson(second).n]],
    [[yuumi.Channel.Data, 1], [yuumi.Channel.Log, 2]],
  );
  await assert.rejects(
    item.engine.send(yuumi.Channel.Command, {}),
    (error) => error.kind === yuumi.ErrorKind.Protocol,
  );
  const circular = {};
  circular.self = circular;
  await assert.rejects(item.engine.send(yuumi.Channel.Data, circular));
});

test("EC-016 Control and fatal ordering are exact", async (t) => {
  const item = await connected(t);
  await item.peer.write(vector("control_ping.bin"));
  assert.deepEqual(decodeJson(await item.peer.readFrame()), { type: "pong", seq: 1 });
  await item.peer.write(frame(yuumi.Channel.Control, 0, Buffer.from('{"type":"future"}')));
  await item.peer.write(vector("frame_oversized.bin"));
  assert.equal(decodeJson(await item.peer.readFrame()).type, "error");
  await assert.rejects(item.peer.read(1));
});

test("EC-017 IPC progresses independently of slow handlers", async (t) => {
  const item = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
  }, { encodings: 1 });
  let release;
  const blocked = new Promise((resolve) => { release = resolve; });
  let started = false;
  item.engine.onMessage(async () => {
    started = true;
    await blocked;
  });
  await item.peer.write(vector("frame_channel_command.bin"));
  await waitFor(() => started, "EC-017 slow handler barrier");
  await item.peer.write(vector("control_ping.bin"));
  assert.deepEqual(decodeJson(await item.peer.readFrame()), { type: "pong", seq: 1 });
  const send = item.engine.send(yuumi.Channel.Data, { while: "blocked" });
  assert.deepEqual(decodeJson(await item.peer.readFrame()), { while: "blocked" });
  await send;
  release();
});

test("EC-018 backpressure is terminal and reserved events drain last", async (t) => {
  const item = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
    applicationQueueCapacity: 2,
  }, { encodings: 1 });
  await new Promise((resolve) => setImmediate(resolve));
  let release;
  const barrier = new Promise((resolve) => { release = resolve; });
  const order = [];
  item.engine.onMessage(async (event) => {
    order.push(event.payload.n);
    await barrier;
  });
  item.engine.onError((error) => order.push(error.kind));
  item.engine.onSessionDisconnected((event) => order.push(event.terminal.reason));
  for (let n = 1; n <= 3; n += 1) {
    await item.peer.write(frame(
      yuumi.Channel.Command,
      0,
      Buffer.from(JSON.stringify({ n })),
    )).catch(() => {});
  }
  await waitFor(() => item.peer.closed, "EC-018 peer close");
  release();
  await waitFor(
    () => order.includes(yuumi.DisconnectReason.Backpressure),
    "EC-018 reserved terminal events",
  );
  assert.deepEqual(order, [
    1,
    2,
    yuumi.ErrorKind.Backpressure,
    yuumi.DisconnectReason.Backpressure,
  ]);
});

test("EC-019 callback rejection is observable and callbacks use separate turns", async (t) => {
  const item = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
  }, { encodings: 1 });
  const errors = [];
  const turns = [];
  let ordinal = 0;
  item.engine.onError((error) => errors.push(error));
  item.engine.onMessage(async () => {
    ordinal += 1;
    turns.push(ordinal);
    if (ordinal === 1) throw new Error("handler rejected");
  });
  await item.peer.write(Buffer.concat([
    vector("frame_channel_command.bin"),
    vector("frame_channel_command.bin"),
  ]));
  assert.equal(
    (await waitFor(
      () => errors.find((error) => error.kind === yuumi.ErrorKind.Application),
      "EC-019 application diagnostic",
    )).cause,
    "handler rejected",
  );
  await waitFor(() => turns.length === 2, "EC-019 callback turns");
  assert.deepEqual(turns, [1, 2]);
});

test("EC-020 disconnect clears session state before idle", async (t) => {
  const item = await connected(t);
  const disconnected = [];
  item.engine.onSessionDisconnected((event) => disconnected.push(event));
  await item.peer.close();
  await waitFor(() => item.engine.state === "idle", "EC-020 idle state");
  assert.equal(item.engine.session, undefined);
  assert.equal(
    (await waitFor(() => disconnected[0], "EC-020 disconnect event")).terminal.reason,
    yuumi.DisconnectReason.PeerClose,
  );
});

test("EC-021 replacement epoch rejects stale responder authority", async (t) => {
  const item = await connected(t, {
    supportedEncodings: [yuumi.Encoding.Json],
  }, { encodings: 1, capabilities: 1 });
  let oldResponder;
  item.engine.onMessage((event) => {
    oldResponder = event.responder;
  });
  await item.peer.write(vector("frame_correlated_request.bin"));
  await waitFor(() => oldResponder, "EC-021 stale responder capture");
  await item.peer.close();
  await waitFor(() => item.engine.state === "idle", "EC-021 replacement idle state");
  const replacement = await establish(item.engine, item.value, { encodings: 1, capabilities: 1 });
  assert.ok(replacement.view.epoch > item.view.epoch);
  await assert.rejects(
    oldResponder.respond({ stale: true }),
    (error) => error.kind === yuumi.ErrorKind.StaleEpoch,
  );
  await item.engine.send(yuumi.Channel.Data, { live: true });
  assert.deepEqual(decodeJson(await replacement.peer.readFrame()), { live: true });
  await replacement.peer.close();
});

test("EC-022 every Engine error kind is stable and distinguishable", () => {
  assert.deepEqual(Object.values(yuumi.ErrorKind).sort(), [
    "address_derivation", "application", "backpressure", "capability",
    "configuration", "dial", "encoding", "handshake", "internal",
    "protocol", "session_closed", "stale_epoch", "state", "timeout",
    "transport",
  ].sort());
});

test("EC-023 public surface has no listener, client, Runner, or schema policy", () => {
  assert.equal(typeof yuumi.Engine, "function");
  assert.equal(typeof yuumi.EngineConfig, "function");
  for (const name of [
    "Client", "Runner", "open", "listen", "request", "respond", "maxSessions",
  ]) {
    assert.equal(name in yuumi, false);
    assert.equal(name in yuumi.Engine.prototype, false);
  }
  assert.equal(yuumi.Engine.prototype.connect instanceof Function, true);
  assert.equal(yuumi.Engine.prototype.send instanceof Function, true);
});

test("EC-024 environment adapter is explicitly absent", () => {
  assert.equal("configFromEnv" in yuumi, false);
});

test("EC-025 cleanup and Node runtime constraints hold", async () => {
  const item = engine({ connectTimeoutMs: 5000 });
  const listener = await openGoListener(item.value);
  const connecting = item.engine.connect();
  await listener.peerPromise;
  const close = item.engine.close();
  await assert.rejects(
    connecting,
    (error) => error.kind === yuumi.ErrorKind.SessionClosed,
  );
  await close;
  await item.engine.close();
  assert.equal(item.engine.state, "idle");
  listener.server.close();
  const manifest = JSON.parse(fs.readFileSync(
    path.join(__dirname, "..", "package.json"),
    "utf8",
  ));
  assert.deepEqual(Object.keys(manifest.dependencies), ["@msgpack/msgpack"]);
  assert.equal(JSON.stringify(manifest).match(/node-gyp|prebuild|n-api/gi), null);
  const source = fs.readFileSync(require.resolve("../dist/engine.js"), "utf8");
  assert.match(source, /Synchronous CPU-bound callbacks still block/);
});
