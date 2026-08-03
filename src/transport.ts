import { createHash } from "node:crypto";
import * as net from "node:net";
import * as os from "node:os";

const ENDPOINT_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$/;
const TOKEN_PATTERN = /^[0-9a-f]{32}$/;

export function isValidEndpointName(value: unknown): value is string {
  return typeof value === "string" && ENDPOINT_PATTERN.test(value);
}

export function isValidToken(value: unknown): value is string {
  return typeof value === "string" && TOKEN_PATTERN.test(value);
}

export function resolveTransportAddress(
  endpointName: string,
  token: string,
  tempDirectory = os.tmpdir(),
  platform: NodeJS.Platform = process.platform,
): string {
  if (!isValidEndpointName(endpointName)) {
    throw new TypeError("endpointName must match [A-Za-z0-9][A-Za-z0-9_-]{0,31}");
  }
  if (!isValidToken(token)) {
    throw new TypeError("token must contain exactly 32 lowercase hexadecimal characters");
  }
  if (platform === "win32") {
    return `\\\\.\\pipe\\yuumi-${endpointName}-${token}`;
  }
  const digest = createHash("sha256")
    .update("yuumi", "utf8")
    .update(Buffer.from([0]))
    .update(endpointName, "utf8")
    .update(Buffer.from([0]))
    .update(token, "utf8")
    .digest("hex")
    .slice(0, 32);
  const base = tempDirectory.replace(/\/+$/u, "");
  const address = `${base}/yuumi-${digest}.sock`;
  const maximumBytes = platform === "darwin" ? 103 : 107;
  if (Buffer.byteLength(address) > maximumBytes) {
    throw new TypeError("canonical Unix socket address exceeds the platform byte bound");
  }
  return address;
}

export function dialLocal(address: string, signal: AbortSignal): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ path: address });
    let settled = false;
    const finish = (error?: Error) => {
      if (settled) return;
      settled = true;
      signal.removeEventListener("abort", onAbort);
      socket.off("connect", onConnect);
      socket.off("error", onError);
      if (error !== undefined) {
        socket.destroy();
        reject(error);
      } else {
        resolve(socket);
      }
    };
    const onConnect = () => finish();
    const onError = (error: Error) => finish(error);
    const onAbort = () => finish(signal.reason instanceof Error
      ? signal.reason
      : new Error("dial cancelled"));
    socket.once("connect", onConnect);
    socket.once("error", onError);
    signal.addEventListener("abort", onAbort, { once: true });
    if (signal.aborted) onAbort();
  });
}
