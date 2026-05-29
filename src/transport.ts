import * as net from 'net';
import * as os from 'os';
import * as path from 'path';
import { StatusCode, YuumiError, MAX_PIPE_NAME_BYTES } from './types.js';

export function resolveTransportAddress(pipeName: string): string {
  const bytes = Buffer.from(pipeName, 'utf8');
  let safeName: string;
  if (bytes.length <= MAX_PIPE_NAME_BYTES) {
    safeName = pipeName;
  } else {
    // Truncate to MAX_PIPE_NAME_BYTES UTF-8 bytes, then back to valid string
    let end = MAX_PIPE_NAME_BYTES;
    const truncated = bytes.slice(0, end);
    safeName = truncated.toString('utf8').replace(/\uFFFD/g, '').trimEnd();
    // Re-encode and trim to ensure valid UTF-8 boundary
    while (Buffer.byteLength(safeName, 'utf8') > MAX_PIPE_NAME_BYTES) {
      safeName = safeName.slice(0, -1);
    }
  }
  return path.join(os.tmpdir(), `${safeName}.sock`);
}

export function dialTransport(
  pipeName: string,
  timeoutMs = 5000,
): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    const address = resolveTransportAddress(pipeName);
    const sock = net.createConnection(address);

    const timer = setTimeout(() => {
      sock.destroy();
      reject(new YuumiError(StatusCode.ErrPipeFailed, `connection timeout to ${address}`));
    }, timeoutMs);

    sock.once('connect', () => {
      clearTimeout(timer);
      resolve(sock);
    });

    sock.once('error', (err) => {
      clearTimeout(timer);
      reject(new YuumiError(StatusCode.ErrPipeFailed, `dial failed: ${err.message}`));
    });
  });
}
