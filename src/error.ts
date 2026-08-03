import { ErrorInfo, ErrorKind, ErrorPhase, StatusCode } from "./types.js";

export function errorInfo(
  kind: ErrorKind,
  cause: string,
  options: {
    readonly status?: StatusCode;
    readonly phase?: ErrorPhase;
    readonly epoch?: number;
  } = {},
): ErrorInfo {
  return Object.freeze({ kind, cause, ...options });
}

export class EngineError extends Error {
  readonly info: ErrorInfo;

  constructor(info: ErrorInfo) {
    super(`[YUUMI_ERR][${info.kind}] ${info.cause}`);
    this.name = "EngineError";
    this.info = info;
  }

  get kind(): ErrorKind {
    return this.info.kind;
  }

  get code(): StatusCode | undefined {
    return this.info.status;
  }
}

export class ProtocolFailure extends Error {
  constructor(
    readonly status: StatusCode,
    readonly phase: ErrorPhase,
    readonly cause: string,
  ) {
    super(cause);
    this.name = "ProtocolFailure";
  }
}
