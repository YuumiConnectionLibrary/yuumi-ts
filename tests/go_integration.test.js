const assert = require("node:assert/strict");
const { execFileSync, spawn } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const readline = require("node:readline");
const test = require("node:test");

const yuumi = require("../dist/index.js");
const { TOKEN, endpoint } = require("./testkit.js");

test("real Go listener and TypeScript engine complete a correlated exchange", {
  timeout: 30000,
}, async (t) => {
  const endpointName = endpoint();
  const helperDirectory = path.join(__dirname, "go-integration");
  const helperPath = path.join(
    os.tmpdir(),
    `yuumi-go-integration-${process.pid}${process.platform === "win32" ? ".exe" : ""}`,
  );
  execFileSync("go", ["build", "-o", helperPath, "."], {
    cwd: helperDirectory,
    windowsHide: true,
  });
  const child = spawn(helperPath, [], {
    cwd: helperDirectory,
    env: {
      ...process.env,
      YUUMI_ENDPOINT_NAME: endpointName,
      YUUMI_TOKEN: TOKEN,
    },
    stdio: ["ignore", "pipe", "pipe"],
    windowsHide: true,
  });
  let engine;
  t.after(async () => {
    await engine?.close();
    if (child.exitCode === null) child.kill();
    fs.rmSync(helperPath, { force: true });
  });
  let stderr = "";
  const queuedLines = [];
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    stderr += chunk;
  });
  const lines = readline.createInterface({ input: child.stdout });
  const pending = [];
  lines.on("line", (line) => {
    const waiter = pending.shift();
    if (waiter !== undefined) waiter.resolve(line);
    else queuedLines.push(line);
  });
  child.once("error", (error) => {
    const waiter = pending.shift();
    waiter?.reject(error);
  });
  const exited = new Promise((resolve, reject) => child.once("exit", (code) => {
    if (code !== 0) {
      const waiter = pending.shift();
      waiter?.reject(new Error(`Go helper exited ${code}: ${stderr}`));
      reject(new Error(`Go helper exited ${code}: ${stderr}`));
    } else {
      resolve();
    }
  }));
  const nextLine = (phase) => new Promise((resolve, reject) => {
    if (queuedLines.length > 0) {
      resolve(queuedLines.shift());
      return;
    }
    const timer = setTimeout(() => {
      const index = pending.indexOf(waiter);
      if (index >= 0) pending.splice(index, 1);
      reject(new Error(`timed out waiting for ${phase}: ${stderr}`));
    }, 15000);
    const waiter = {
      resolve(value) {
        clearTimeout(timer);
        resolve(value);
      },
      reject(error) {
        clearTimeout(timer);
        reject(error);
      },
    };
    pending.push(waiter);
  });

  assert.equal(await nextLine("Go READY"), "READY");
  engine = new yuumi.Engine(new yuumi.EngineConfig(endpointName, TOKEN, {
    connectTimeoutMs: 5000,
    heartbeat: { disabled: true },
  }));
  let received;
  engine.onMessage(async (event) => {
    received = event.payload;
    await event.responder.respond({ from: "typescript" });
  });
  await engine.connect();
  assert.equal(await nextLine("correlated PASS"), "PASS");
  assert.deepEqual(received, { from: "go", opaque: [1, "two", true] });
  await engine.close();
  await Promise.race([
    exited,
    new Promise((_, reject) => setTimeout(
      () => reject(new Error(`Go helper did not exit after PASS: ${stderr}`)),
      5000,
    )),
  ]);
});
