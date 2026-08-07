const { execFileSync } = require("node:child_process");
const path = require("node:path");
const test = require("node:test");

test("real Go listener and TypeScript engine pass the canonical interop scenarios", {
  timeout: 180000,
}, () => {
  const command = JSON.stringify({
    executable: process.execPath,
    arguments: [path.join(__dirname, "interop_engine.js")],
    engine: "typescript",
  });
  execFileSync("go", [
    "test", "-v", "-tags=interop", "-run", "^TestGoEngineInterop$", "-count=1", "-timeout", "150s",
  ], {
    cwd: path.resolve(__dirname, "..", "..", "Yuumi"),
    env: { ...process.env, YUUMI_INTEROP_COMMAND: command },
    stdio: "inherit",
    windowsHide: true,
  });
});
