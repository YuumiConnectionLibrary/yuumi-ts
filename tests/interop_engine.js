const yuumi = require("../dist/index.js");

const endpoint = process.env.YUUMI_ENDPOINT_NAME;
const token = process.env.YUUMI_TOKEN;
const scenario = process.env.YUUMI_INTEROP_SCENARIO;
const engineName = process.env.YUUMI_INTEROP_ENGINE_NAME;
if (!endpoint || !token || !scenario || !engineName) {
  throw new Error("interop fixture environment is incomplete");
}

const engine = new yuumi.Engine(new yuumi.EngineConfig(endpoint, token, {
  connectTimeoutMs: 5000,
  heartbeat: scenario === "slow"
    ? { disabled: false, intervalMs: 50, missedIntervalLimit: 20 }
    : { disabled: true },
  fragmentation: { timeoutMs: 150, activeSequenceLimit: 16 },
  applicationQueueCapacity: scenario === "backpressure" ? 1 : 64,
}));
let capturedResponder;
let connectionCount = 0;
let terminalKind;
let resolveFinished;
let rejectFinished;
const finished = new Promise((resolve, reject) => {
  resolveFinished = resolve;
  rejectFinished = reject;
});
const event = (name, extra = {}) => ({ event: name, engine: engineName, ...extra });
const causeKind = (error) => error?.kind ?? error?.info?.kind ?? "unknown";

engine.onSessionConnected(async () => {
  connectionCount += 1;
  if (scenario !== "reconnect" || connectionCount !== 2) return;
  let responder = "not_rejected";
  let send = "not_rejected";
  try {
    await capturedResponder.respond({ unexpected: true });
  } catch (error) {
    responder = causeKind(error);
  }
  try {
    await engine.send(yuumi.Channel.Command, { unexpected: true });
  } catch (error) {
    send = causeKind(error);
  }
  await engine.send(yuumi.Channel.Data, event("stale", { responder, send }));
});

engine.onMessage(async (message) => {
  if (typeof message.payload === "string") {
    await engine.send(yuumi.Channel.Data, event("limit", { size: message.payload.length }));
    return;
  }
  const operation = message.payload?.op;
  if (operation === "roundtrip") {
    await message.responder.respond(event("response", { opaque: message.payload.opaque }));
    await engine.send(yuumi.Channel.Log, event("uncorrelated"));
  } else if (operation === "fragmented") {
    await engine.send(yuumi.Channel.Data, event("fragmented", {
      size: String(message.payload.payload ?? "").length,
    }));
  } else if (operation === "slow") {
    await new Promise((resolve) => setTimeout(resolve, 300));
    await message.responder.respond(event("slow_complete"));
  } else if (operation === "hold") {
    await new Promise((resolve) => setTimeout(resolve, 500));
  } else if (operation === "capture") {
    capturedResponder = message.responder;
    await engine.send(yuumi.Channel.Data, event("captured"));
  } else if (operation === "reuse") {
    await message.responder.respond(event("reuse_response"));
    let kind = "not_rejected";
    try {
      await message.responder.respond({ unexpected: true });
    } catch (error) {
      kind = causeKind(error);
    }
    await engine.send(yuumi.Channel.Data, event("responder_reuse", { kind }));
  } else if (operation === "engine_close") {
    await message.responder.respond(event("closing"));
    setImmediate(() => void engine.close());
  }
});

engine.onError(async (error) => {
  terminalKind = error.kind;
  if (error.status === yuumi.StatusCode.ErrFragmentTimeout) {
    await engine.send(yuumi.Channel.Data, event("fragment_timeout", { code: error.status }));
  }
});

engine.onSessionDisconnected(() => {
  if (scenario === "reconnect" && connectionCount === 1) {
    setTimeout(() => void engine.connect().catch(rejectFinished), 20);
    return;
  }
  if (scenario === "oversize" && terminalKind !== yuumi.ErrorKind.Protocol) {
    rejectFinished(new Error(`oversize terminal kind was ${terminalKind}`));
    return;
  }
  if (scenario === "backpressure" && terminalKind !== yuumi.ErrorKind.Backpressure) {
    rejectFinished(new Error(`backpressure terminal kind was ${terminalKind}`));
    return;
  }
  resolveFinished();
});

async function main() {
  await engine.connect();
  await finished;
  await engine.close();
}

main().catch((error) => {
  console.error(error?.stack ?? String(error));
  process.exitCode = 1;
});

/*
This executable is a private integration fixture. Scenario policy belongs to
the test application; the TypeScript SDK remains a single-attempt dialer.
*/
