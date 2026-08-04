const fs = require("node:fs");
const net = require("node:net");
const path = require("node:path");

const { resolveTransportAddress } = require("../dist/transport.js");

const TOKEN = "0123456789abcdef0123456789abcdef";
const VECTOR_DIR = path.join(__dirname, "..", "..", "yuumi-spec", "test-vectors");
const TEST_TIMEOUT_MS = 2000;
const POLL_INTERVAL_MS = 5;
let sequence = 0;

function vector(name) {
  return fs.readFileSync(path.join(VECTOR_DIR, name));
}

function endpoint() {
  sequence += 1;
  return `t${process.pid.toString(36)}${sequence.toString(36)}`;
}

function handshake({
  pid = process.pid,
  encodings = 3,
  capabilities = 1,
  magic = 0x59554d49,
  version = 1,
} = {}) {
  const output = Buffer.alloc(16);
  output.writeUInt32BE(magic, 0);
  output.writeUInt32BE(version, 4);
  output.writeUInt32BE(pid >>> 0, 8);
  output[12] = encodings;
  output.writeUIntBE(capabilities, 13, 3);
  return output;
}

function frame(channel, flags, payload) {
  const output = Buffer.alloc(6 + payload.length);
  output.writeUInt32BE(payload.length, 0);
  output[4] = channel;
  output[5] = flags;
  payload.copy(output, 6);
  return output;
}

class Peer {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.waiters = [];
    this.closed = false;
    socket.on("data", (chunk) => {
      this.buffer = this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);
      this.pump();
    });
    socket.on("close", () => {
      this.closed = true;
      this.pump();
    });
    socket.on("error", () => {});
  }

  pump() {
    while (this.waiters.length > 0) {
      const waiter = this.waiters[0];
      if (this.buffer.length >= waiter.size) {
        clearTimeout(waiter.timer);
        this.waiters.shift();
        const value = this.buffer.subarray(0, waiter.size);
        this.buffer = this.buffer.subarray(waiter.size);
        waiter.resolve(value);
      } else if (this.closed) {
        clearTimeout(waiter.timer);
        this.waiters.shift();
        waiter.reject(new Error("peer transport closed"));
      } else {
        break;
      }
    }
  }

  read(size, timeoutMs = TEST_TIMEOUT_MS) {
    if (this.buffer.length >= size) {
      const value = this.buffer.subarray(0, size);
      this.buffer = this.buffer.subarray(size);
      return Promise.resolve(value);
    }
    if (this.closed) return Promise.reject(new Error("peer transport closed"));
    return new Promise((resolve, reject) => {
      const waiter = { size, resolve, reject };
      waiter.timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error(`timed out reading ${size} bytes`));
      }, timeoutMs);
      this.waiters.push(waiter);
      this.pump();
    });
  }

  async readFrame(timeoutMs = TEST_TIMEOUT_MS) {
    const header = await this.read(6, timeoutMs);
    const length = header.readUInt32BE(0);
    return {
      channel: header[4],
      flags: header[5],
      payload: await this.read(length, timeoutMs),
    };
  }

  write(data) {
    return new Promise((resolve, reject) => {
      this.socket.write(data, (error) => error ? reject(error) : resolve());
    });
  }

  async writeParts(data, offsets) {
    let start = 0;
    for (const end of offsets) {
      await this.write(data.subarray(start, end));
      start = end;
    }
    if (start < data.length) await this.write(data.subarray(start));
  }

  close() {
    if (this.closed) return Promise.resolve();
    return new Promise((resolve) => {
      this.socket.once("close", resolve);
      this.socket.destroy();
    });
  }
}

async function openGoListener(config) {
  const address = resolveTransportAddress(config.endpointName, config.token);
  const server = net.createServer({ allowHalfOpen: false });
  const peerPromise = new Promise((resolve, reject) => {
    server.once("connection", (socket) => resolve(new Peer(socket)));
    server.once("error", reject);
  });
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen({ path: address, exclusive: true }, resolve);
  });
  return {
    address,
    server,
    peerPromise,
    async close() {
      await new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

async function establish(engine, config, options = {}) {
  const listener = await openGoListener(config);
  const connectPromise = engine.connect();
  const peer = await listener.peerPromise;
  const packet = handshake(options);
  if (options.fragmentHandshake) {
    await peer.writeParts(packet, [...Array(15)].map((_, index) => index + 1));
  } else {
    await peer.write(packet);
  }
  const ack = await peer.read(4);
  const assignment = await peer.readFrame();
  const view = await connectPromise;
  listener.server.close();
  return { peer, ack, assignment, view };
}

async function waitFor(probe, diagnostic = "condition", timeoutMs = TEST_TIMEOUT_MS) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = probe();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }
  throw new Error(`timed out waiting for ${diagnostic}`);
}

module.exports = {
  Peer,
  TOKEN,
  endpoint,
  establish,
  frame,
  handshake,
  openGoListener,
  resolveTransportAddress,
  vector,
  waitFor,
};
