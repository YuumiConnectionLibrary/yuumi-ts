import { randomUUID } from "node:crypto";
import * as net from "node:net";

import { decodeControl, decodePayload, encodePayload } from "./encoding.js";
import { EngineError, errorInfo, ProtocolFailure } from "./error.js";
import {
  buildControlFrame, buildFrame, FLAG_CORRELATED, FLAG_FRAGMENT,
  FLAG_LAST_FRAGMENT, FRAME_HEADER_SIZE, KNOWN_FLAGS,
} from "./frame.js";
import { buildAck, parseHandshake, selectEncoding } from "./handshake.js";
import {
  dialLocal, isValidEndpointName, isValidToken, resolveTransportAddress,
} from "./transport.js";
import {
  CAP_CORRELATION, Channel, DisconnectEvent, DisconnectReason, Encoding,
  EngineConfig, EngineState, ErrorHandler, ErrorInfo, ErrorKind, ErrorPhase,
  HeartbeatHandler, IMPLEMENTED_CAPABILITIES, MAGIC, MAX_MESSAGE_SIZE,
  MessageEvent, MessageHandler, PROTOCOL_VERSION, Responder,
  SessionConnectedHandler, SessionDisconnectedHandler, SessionView,
  StatusCode, TerminalResult,
} from "./types.js";

interface FragmentState {
  readonly id: number;
  readonly correlationId?: number;
  readonly chunks: Buffer[];
  size: number;
  readonly deadline: number;
}

type DispatchEvent =
  | { readonly type: "connected"; readonly value: SessionView; readonly capacity: boolean }
  | { readonly type: "message"; readonly value: MessageEvent; readonly capacity: boolean }
  | { readonly type: "heartbeat"; readonly value: { session: SessionView; timestamp: number }; readonly capacity: boolean }
  | { readonly type: "error"; readonly value: ErrorInfo; readonly capacity: boolean }
  | { readonly type: "disconnected"; readonly value: DisconnectEvent; readonly capacity: boolean };

interface Session {
  readonly socket: net.Socket;
  readonly view: SessionView;
  readonly config: EngineConfig;
  buffer: Buffer;
  processing: boolean;
  finalized: boolean;
  acceptingEvents: boolean;
  closeRequested: boolean;
  fragments: Map<Channel, FragmentState>;
  responders: Set<EventResponder>;
  lastActivity: number;
  lastHeartbeat: number;
  writeChain: Promise<void>;
  terminal: TerminalResult;
  readonly events: DispatchEvent[];
  capacityUsed: number;
  dispatching: boolean;
  transportFinalized: boolean;
  readonly closed: Promise<void>;
  resolveClosed: () => void;
  readonly dispatchDrained: Promise<void>;
  resolveDispatchDrained: () => void;
}

function causeOf(value: unknown): string {
  return value instanceof Error ? value.message : String(value);
}

function isUint32(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value)
    && value >= 0 && value <= 0xffffffff;
}

function immutableSession(
  sessionId: string,
  epoch: number,
  encoding: Encoding,
  capabilities: number,
): SessionView {
  return Object.freeze({ sessionId, epoch, encoding, capabilities });
}

function engineError(
  kind: ErrorKind,
  cause: string,
  status?: StatusCode,
  phase?: ErrorPhase,
  epoch?: number,
): EngineError {
  return new EngineError(errorInfo(kind, cause, { status, phase, epoch }));
}

function readExactly(socket: net.Socket, size: number, signal: AbortSignal): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    let settled = false;
    const cleanup = () => {
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("close", onClose);
      signal.removeEventListener("abort", onAbort);
    };
    const finish = (error?: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      if (error !== undefined) {
        reject(error);
        return;
      }
      const packet = Buffer.concat(chunks, total);
      if (packet.length > size) {
        socket.pause();
        socket.unshift(packet.subarray(size));
      }
      resolve(packet.subarray(0, size));
    };
    const onData = (chunk: Buffer) => {
      chunks.push(chunk);
      total += chunk.length;
      if (total >= size) finish();
    };
    const onError = (error: Error) => finish(error);
    const onClose = () => finish(new Error(
      `connection closed after ${total} of ${size} handshake bytes`,
    ));
    const onAbort = () => finish(signal.reason instanceof Error
      ? signal.reason : new Error("connection attempt cancelled"));
    socket.on("data", onData);
    socket.once("error", onError);
    socket.once("close", onClose);
    signal.addEventListener("abort", onAbort, { once: true });
    if (signal.aborted) onAbort();
  });
}

function writeSocket(socket: net.Socket, packet: Buffer, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const finish = (error?: Error | null) => {
      if (settled) return;
      settled = true;
      signal?.removeEventListener("abort", onAbort);
      error ? reject(error) : resolve();
    };
    const onAbort = () => finish(signal?.reason instanceof Error
      ? signal.reason : new Error("write cancelled"));
    if (socket.destroyed || !socket.writable) {
      finish(new Error("transport is closed"));
      return;
    }
    signal?.addEventListener("abort", onAbort, { once: true });
    if (signal?.aborted) {
      onAbort();
      return;
    }
    socket.write(packet, finish);
  });
}

class EventResponder implements Responder {
  private used = false;

  constructor(
    readonly epoch: number,
    readonly correlationId: number,
    private readonly sendResponse: (responder: EventResponder, payload: unknown) => Promise<void>,
  ) {}

  respond(payload: unknown): Promise<void> {
    if (this.used) {
      return Promise.reject(engineError(
        ErrorKind.StaleEpoch, "responder is single-use",
        StatusCode.ErrProtocolViolation, ErrorPhase.ApplicationSend, this.epoch,
      ));
    }
    this.used = true;
    return this.sendResponse(this, payload);
  }

  invalidate(): void {
    this.used = true;
  }
}

export class Engine {
  readonly #sourceConfig: EngineConfig;
  private currentState: EngineState = "idle";
  private current?: Session;
  private candidateSocket?: net.Socket;
  private connectController?: AbortController;
  private connectTask?: Promise<SessionView>;
  private closeTask?: Promise<void>;
  private nextEpoch = 0;
  private maintenanceTimer?: NodeJS.Timeout;
  private connectedHandler?: SessionConnectedHandler;
  private messageHandler?: MessageHandler;
  private heartbeatHandler?: HeartbeatHandler;
  private errorHandler?: ErrorHandler;
  private disconnectedHandler?: SessionDisconnectedHandler;

  constructor(config: EngineConfig) {
    this.#sourceConfig = config;
  }

  get state(): EngineState {
    return this.currentState;
  }

  get session(): SessionView | undefined {
    return this.current?.view;
  }

  onSessionConnected(handler?: SessionConnectedHandler): void {
    this.connectedHandler = handler;
  }

  onMessage(handler?: MessageHandler): void {
    this.messageHandler = handler;
  }

  onHeartbeat(handler?: HeartbeatHandler): void {
    this.heartbeatHandler = handler;
  }

  onError(handler?: ErrorHandler): void {
    this.errorHandler = handler;
  }

  onSessionDisconnected(handler?: SessionDisconnectedHandler): void {
    this.disconnectedHandler = handler;
  }

  connect(): Promise<SessionView> {
    if (this.currentState !== "idle") {
      return Promise.reject(engineError(
        ErrorKind.State,
        this.currentState === "connecting"
          ? "engine is already connecting"
          : "engine is already connected or closing",
        StatusCode.ErrProtocolViolation,
        ErrorPhase.Dial,
      ));
    }
    let config: EngineConfig;
    let address: string;
    try {
      config = this.snapshotAndValidateConfig();
      address = resolveTransportAddress(config.endpointName, config.token);
    } catch (cause) {
      const failure = cause instanceof EngineError ? cause : engineError(
        ErrorKind.AddressDerivation, causeOf(cause),
        StatusCode.ErrPipeFailed, ErrorPhase.AddressDerivation,
      );
      this.emitPreSessionError(failure.info);
      return Promise.reject(failure);
    }
    this.currentState = "connecting";
    const controller = new AbortController();
    this.connectController = controller;
    const task = this.performConnect(config, address, controller);
    this.connectTask = task;
    void task.finally(() => {
      if (this.connectTask === task) this.connectTask = undefined;
      if (this.connectController === controller) this.connectController = undefined;
    }).catch(() => {});
    return task;
  }

  close(): Promise<void> {
    if (this.currentState === "idle") return Promise.resolve();
    if (this.currentState === "closing") return this.closeTask ?? Promise.resolve();
    this.currentState = "closing";
    this.closeTask = this.performClose();
    return this.closeTask;
  }

  send(channel: Channel, payload: unknown): Promise<void> {
    if (channel !== Channel.Log && channel !== Channel.Data) {
      return Promise.reject(engineError(
        ErrorKind.Protocol, "engine applications may send only Log or Data",
        StatusCode.ErrProtocolViolation, ErrorPhase.ApplicationSend,
        this.current?.view.epoch,
      ));
    }
    return this.sendPacket(this.requireSession(), channel, payload);
  }

  async #respond(responder: EventResponder, payload: unknown): Promise<void> {
    const session = this.current;
    if (session === undefined || session.view.epoch !== responder.epoch) {
      throw engineError(
        ErrorKind.StaleEpoch, "responder belongs to an earlier or closed epoch",
        StatusCode.ErrConnectionLost, ErrorPhase.ApplicationSend, responder.epoch,
      );
    }
    if ((session.view.capabilities & CAP_CORRELATION) === 0) {
      throw engineError(
        ErrorKind.Capability, "correlation was not negotiated",
        StatusCode.ErrProtocolViolation, ErrorPhase.ApplicationSend, responder.epoch,
      );
    }
    await this.sendPacket(session, Channel.Data, payload, responder.correlationId);
    session.responders.delete(responder);
  }

  private snapshotAndValidateConfig(): EngineConfig {
    const source = this.#sourceConfig;
    const config = new EngineConfig(source.endpointName, source.token, {
      supportedEncodings: source.supportedEncodings,
      supportedCapabilities: source.supportedCapabilities,
      expectedGoPid: source.expectedGoPid,
      connectTimeoutMs: source.connectTimeoutMs,
      applicationQueueCapacity: source.applicationQueueCapacity,
      heartbeat: source.heartbeat,
      fragmentation: source.fragmentation,
    });
    let cause: string | undefined;
    if (!isValidEndpointName(config.endpointName)) {
      cause = "invalid endpointName";
    } else if (!isValidToken(config.token)) {
      cause = "invalid token";
    } else if (config.supportedEncodings.length === 0) {
      cause = "supportedEncodings must not be empty";
    } else if (config.supportedEncodings.some(
      (encoding) => encoding !== Encoding.Json && encoding !== Encoding.MessagePack,
    )) {
      cause = "supportedEncodings contains an unknown value";
    } else if (new Set(config.supportedEncodings).size !== config.supportedEncodings.length) {
      cause = "supportedEncodings contains a duplicate";
    } else if (!Number.isInteger(config.supportedCapabilities)
      || config.supportedCapabilities < 0
      || (config.supportedCapabilities & ~IMPLEMENTED_CAPABILITIES) !== 0) {
      cause = "supportedCapabilities enables an unimplemented bit";
    } else if (config.expectedGoPid !== undefined && !isUint32(config.expectedGoPid)) {
      cause = "expectedGoPid must be absent or a uint32";
    } else if (!Number.isFinite(config.connectTimeoutMs) || config.connectTimeoutMs <= 0) {
      cause = "connectTimeoutMs must be positive";
    } else if (!Number.isInteger(config.applicationQueueCapacity)
      || config.applicationQueueCapacity <= 0) {
      cause = "applicationQueueCapacity must be a positive integer";
    } else if (!config.heartbeat.disabled && (
      !Number.isFinite(config.heartbeat.intervalMs)
      || config.heartbeat.intervalMs <= 0
      || !Number.isInteger(config.heartbeat.missedIntervalLimit)
      || config.heartbeat.missedIntervalLimit <= 0
    )) {
      cause = "enabled heartbeat values must be positive";
    } else if (!Number.isFinite(config.fragmentation.timeoutMs)
      || config.fragmentation.timeoutMs <= 0
      || !Number.isInteger(config.fragmentation.activeSequenceLimit)
      || config.fragmentation.activeSequenceLimit <= 0) {
      cause = "fragmentation values must be positive";
    }
    if (cause !== undefined) {
      throw engineError(
        ErrorKind.Configuration, cause,
        StatusCode.ErrProtocolViolation, ErrorPhase.Configuration,
      );
    }
    return config;
  }

  private async performConnect(
    config: EngineConfig,
    address: string,
    controller: AbortController,
  ): Promise<SessionView> {
    let phase = ErrorPhase.Dial;
    let socket: net.Socket | undefined;
    const timeout = setTimeout(() => {
      controller.abort(engineError(
        ErrorKind.Timeout, "connect and handshake attempt timed out",
        StatusCode.ErrReadTimeout, phase,
      ));
    }, config.connectTimeoutMs);
    try {
      socket = await dialLocal(address, controller.signal);
      this.candidateSocket = socket;
      phase = ErrorPhase.HandshakeRead;
      const packet = await readExactly(socket, 16, controller.signal);
      phase = ErrorPhase.HandshakeValidate;
      const handshake = parseHandshake(packet);
      if (handshake.magic !== MAGIC) {
        throw engineError(
          ErrorKind.Handshake, "handshake magic is invalid",
          StatusCode.ErrMagicMismatch, phase,
        );
      }
      if (handshake.version !== PROTOCOL_VERSION) {
        throw engineError(
          ErrorKind.Handshake, "handshake protocol version is incompatible",
          StatusCode.ErrVersionMismatch, phase,
        );
      }
      if (config.expectedGoPid !== undefined && handshake.pid !== config.expectedGoPid) {
        throw engineError(
          ErrorKind.Handshake, "Go PID does not match expectedGoPid",
          StatusCode.ErrPidMismatch, phase,
        );
      }
      const encoding = selectEncoding(config.supportedEncodings, handshake.encodingMask);
      if (encoding === undefined) {
        throw engineError(
          ErrorKind.Encoding, "no common encoding exists",
          StatusCode.ErrEncodingUnsupported, phase,
        );
      }
      const capabilities = handshake.capabilities
        & config.supportedCapabilities & IMPLEMENTED_CAPABILITIES;
      phase = ErrorPhase.AckWrite;
      await writeSocket(socket, buildAck(encoding, capabilities), controller.signal);
      const sessionId = randomUUID().replaceAll("-", "");
      const view = immutableSession(sessionId, this.nextEpoch + 1, encoding, capabilities);
      phase = ErrorPhase.SessionWrite;
      await writeSocket(
        socket,
        buildControlFrame({ type: "session", session_id: sessionId }),
        controller.signal,
      );
      if (controller.signal.aborted || this.currentState !== "connecting") {
        throw engineError(
          ErrorKind.SessionClosed, "connection attempt was closed locally",
          StatusCode.ErrConnectionLost, ErrorPhase.Close,
        );
      }
      const session = this.createSession(socket, view, config);
      this.nextEpoch = view.epoch;
      this.current = session;
      this.candidateSocket = undefined;
      this.currentState = "connected";
      this.startMaintenance(session);
      this.enqueueApplication(session, { type: "connected", value: view, capacity: true });
      socket.resume();
      return view;
    } catch (cause) {
      socket?.destroy();
      const failure = cause instanceof EngineError ? cause : engineError(
        phase === ErrorPhase.Dial ? ErrorKind.Dial : ErrorKind.Handshake,
        causeOf(cause),
        phase === ErrorPhase.Dial ? StatusCode.ErrPipeFailed : StatusCode.ErrConnectionLost,
        phase,
      );
      if (this.currentState !== "closing") this.emitPreSessionError(failure.info);
      this.currentState = "idle";
      throw failure;
    } finally {
      clearTimeout(timeout);
      if (this.candidateSocket === socket) this.candidateSocket = undefined;
    }
  }

  private createSession(socket: net.Socket, view: SessionView, config: EngineConfig): Session {
    let resolveClosed = () => {};
    const closed = new Promise<void>((resolve) => { resolveClosed = resolve; });
    let resolveDispatchDrained = () => {};
    const dispatchDrained = new Promise<void>((resolve) => { resolveDispatchDrained = resolve; });
    const now = Date.now();
    const session: Session = {
      socket, view, config,
      buffer: Buffer.alloc(0),
      processing: false,
      finalized: false,
      acceptingEvents: true,
      closeRequested: false,
      fragments: new Map(),
      responders: new Set(),
      lastActivity: now,
      lastHeartbeat: now,
      writeChain: Promise.resolve(),
      terminal: Object.freeze({ reason: DisconnectReason.PeerClose }),
      events: [],
      capacityUsed: 0,
      dispatching: false,
      transportFinalized: false,
      closed, resolveClosed, dispatchDrained, resolveDispatchDrained,
    };
    socket.on("data", (chunk) => {
      if (session.finalized) return;
      session.buffer = session.buffer.length === 0
        ? chunk : Buffer.concat([session.buffer, chunk]);
      this.scheduleProcessing(session);
    });
    socket.on("error", (cause) => {
      if (!session.closeRequested && !session.finalized) {
        this.setTerminal(session, DisconnectReason.TransportFailure, errorInfo(
          ErrorKind.Transport, cause.message, {
            status: StatusCode.ErrConnectionLost,
            phase: ErrorPhase.FrameRead,
            epoch: session.view.epoch,
          },
        ));
      }
    });
    socket.once("close", () => this.finalize(session));
    return session;
  }

  private async performClose(): Promise<void> {
    if (this.connectController !== undefined) {
      this.connectController.abort(engineError(
        ErrorKind.SessionClosed, "connection attempt was closed locally",
        StatusCode.ErrConnectionLost, ErrorPhase.Close,
      ));
      this.candidateSocket?.destroy();
      try {
        await this.connectTask;
      } catch {}
      this.currentState = "idle";
      this.closeTask = undefined;
      return;
    }
    const session = this.current;
    if (session === undefined) {
      this.currentState = "idle";
      this.closeTask = undefined;
      return;
    }
    session.closeRequested = true;
    session.acceptingEvents = false;
    this.setTerminal(session, DisconnectReason.LocalClose);
    session.socket.destroy();
    await session.closed;
    this.currentState = "idle";
    this.closeTask = undefined;
  }

  private requireSession(): Session {
    const session = this.current;
    if (session === undefined || this.currentState !== "connected"
      || session.finalized || session.closeRequested) {
      throw engineError(
        ErrorKind.SessionClosed, "engine has no live session",
        StatusCode.ErrConnectionLost, ErrorPhase.ApplicationSend,
        session?.view.epoch,
      );
    }
    return session;
  }

  private scheduleProcessing(session: Session): void {
    if (session.processing || session.finalized) return;
    session.processing = true;
    void this.processBuffered(session).catch((cause) => {
      if (!session.finalized && !session.closeRequested) {
        this.setTerminal(session, DisconnectReason.TransportFailure, errorInfo(
          ErrorKind.Internal, causeOf(cause), {
            status: StatusCode.ErrInternal,
            phase: ErrorPhase.FrameDecode,
            epoch: session.view.epoch,
          },
        ));
        session.socket.destroy();
      }
    }).finally(() => {
      session.processing = false;
      const declaredLength = session.buffer.length >= FRAME_HEADER_SIZE
        ? session.buffer.readUInt32BE(0)
        : undefined;
      if (!session.finalized
        && !session.closeRequested
        && declaredLength !== undefined
        && (declaredLength > MAX_MESSAGE_SIZE
          || session.buffer.length >= FRAME_HEADER_SIZE + declaredLength)) {
        this.scheduleProcessing(session);
      }
    });
  }

  private async processBuffered(session: Session): Promise<void> {
    while (!session.closeRequested && session.buffer.length >= FRAME_HEADER_SIZE) {
      const length = session.buffer.readUInt32BE(0);
      if (length > MAX_MESSAGE_SIZE) {
        session.closeRequested = true;
        session.acceptingEvents = false;
        await this.protocolFailure(session, new ProtocolFailure(
          StatusCode.ErrPayloadTooLarge,
          ErrorPhase.FrameDecode,
          "frame payload exceeds 16 MiB",
        ));
        return;
      }
      if (session.buffer.length < FRAME_HEADER_SIZE + length) return;
      const channel = session.buffer[4];
      const flags = session.buffer[5];
      const payload = session.buffer.subarray(FRAME_HEADER_SIZE, FRAME_HEADER_SIZE + length);
      session.buffer = session.buffer.subarray(FRAME_HEADER_SIZE + length);
      try {
        await this.processFrame(session, channel, flags, payload);
      } catch (cause) {
        if (!(cause instanceof ProtocolFailure)) throw cause;
        session.closeRequested = true;
        session.acceptingEvents = false;
        await this.protocolFailure(session, cause);
        return;
      }
      session.lastActivity = Date.now();
    }
  }

  private async processFrame(
    session: Session,
    rawChannel: number,
    flags: number,
    payload: Buffer,
  ): Promise<void> {
    if (![Channel.Control, Channel.Command, Channel.Log, Channel.Data].includes(rawChannel)) {
      throw new ProtocolFailure(
        StatusCode.ErrProtocolViolation,
        ErrorPhase.FrameDecode,
        "frame channel is unknown",
      );
    }
    const channel = rawChannel as Channel;
    if ((flags & ~KNOWN_FLAGS) !== 0
      || ((flags & FLAG_LAST_FRAGMENT) !== 0 && (flags & FLAG_FRAGMENT) === 0)) {
      throw new ProtocolFailure(
        StatusCode.ErrProtocolViolation,
        ErrorPhase.FrameDecode,
        "frame flags are invalid",
      );
    }
    if (channel === Channel.Log) {
      throw new ProtocolFailure(
        StatusCode.ErrProtocolViolation,
        ErrorPhase.FrameDecode,
        "Log is not valid Go-to-engine traffic",
      );
    }
    if (channel === Channel.Control) {
      if (flags !== 0) {
        throw new ProtocolFailure(
          StatusCode.ErrProtocolViolation,
          ErrorPhase.FrameDecode,
          "Control frames cannot carry application flags",
        );
      }
      await this.processControl(session, payload);
      return;
    }
    const fragmented = (flags & FLAG_FRAGMENT) !== 0;
    const correlated = (flags & FLAG_CORRELATED) !== 0;
    if (correlated && (session.view.capabilities & CAP_CORRELATION) === 0) {
      throw new ProtocolFailure(
        StatusCode.ErrProtocolViolation,
        ErrorPhase.FrameDecode,
        "correlation was not negotiated",
      );
    }
    let offset = 0;
    let fragmentId: number | undefined;
    let correlationId: number | undefined;
    if (fragmented) {
      if (payload.length < 4) {
        throw new ProtocolFailure(
          StatusCode.ErrProtocolViolation,
          ErrorPhase.FrameDecode,
          "fragment prefix is shorter than four bytes",
        );
      }
      fragmentId = payload.readUInt32BE(offset);
      offset += 4;
    }
    if (correlated) {
      if (payload.length - offset < 4) {
        throw new ProtocolFailure(
          StatusCode.ErrProtocolViolation,
          ErrorPhase.FrameDecode,
          "correlation prefix is shorter than four bytes",
        );
      }
      correlationId = payload.readUInt32BE(offset);
      offset += 4;
    }
    const data = payload.subarray(offset);
    if (fragmented) {
      this.processFragment(session, channel, flags, fragmentId!, correlationId, data);
      return;
    }
    if (session.fragments.has(channel)) {
      throw new ProtocolFailure(
        StatusCode.ErrProtocolViolation,
        ErrorPhase.Fragmentation,
        "fragment sequences cannot be interleaved on one channel",
      );
    }
    this.deliverMessage(
      session, channel, decodePayload(data, session.view.encoding), correlationId,
    );
  }

  private processFragment(
    session: Session,
    channel: Channel,
    flags: number,
    fragmentId: number,
    correlationId: number | undefined,
    data: Buffer,
  ): void {
    let fragment = session.fragments.get(channel);
    if (fragment === undefined) {
      if (session.fragments.size >= session.config.fragmentation.activeSequenceLimit) {
        throw new ProtocolFailure(
          StatusCode.ErrProtocolViolation,
          ErrorPhase.Fragmentation,
          "active fragment-sequence limit exceeded",
        );
      }
      fragment = {
        id: fragmentId,
        correlationId,
        chunks: [],
        size: 0,
        deadline: Date.now() + session.config.fragmentation.timeoutMs,
      };
      session.fragments.set(channel, fragment);
    } else if (fragment.id !== fragmentId || fragment.correlationId !== correlationId) {
      session.fragments.delete(channel);
      throw new ProtocolFailure(
        StatusCode.ErrProtocolViolation,
        ErrorPhase.Fragmentation,
        "fragment sequence prefixes changed or interleaved",
      );
    }
    if (fragment.size > MAX_MESSAGE_SIZE - data.length) {
      session.fragments.delete(channel);
      throw new ProtocolFailure(
        StatusCode.ErrPayloadTooLarge,
        ErrorPhase.Fragmentation,
        "reassembled message exceeds 16 MiB",
      );
    }
    fragment.chunks.push(data);
    fragment.size += data.length;
    if ((flags & FLAG_LAST_FRAGMENT) === 0) return;
    session.fragments.delete(channel);
    const decoded = decodePayload(
      Buffer.concat(fragment.chunks, fragment.size),
      session.view.encoding,
    );
    this.deliverMessage(session, channel, decoded, correlationId);
  }

  private deliverMessage(
    session: Session,
    channel: Channel,
    payload: unknown,
    correlationId?: number,
  ): void {
    let responder: EventResponder | undefined;
    if (correlationId !== undefined) {
      responder = new EventResponder(
        session.view.epoch,
        correlationId,
        (captured, responsePayload) => this.#respond(captured, responsePayload),
      );
      session.responders.add(responder);
    }
    const event = Object.freeze({
      session: session.view,
      channel,
      payload,
      ...(correlationId === undefined ? {} : { correlationId, responder }),
    });
    this.enqueueApplication(session, { type: "message", value: event, capacity: true });
  }

  private async processControl(session: Session, payload: Buffer): Promise<void> {
    const value = decodeControl(payload);
    if (value.type === "heartbeat") {
      const timestamp = typeof value.ts === "number" ? value.ts : Date.now();
      this.enqueueApplication(session, {
        type: "heartbeat",
        value: Object.freeze({ session: session.view, timestamp }),
        capacity: true,
      });
    } else if (value.type === "ping") {
      await this.writeControl(session, { type: "pong", seq: value.seq });
    } else if (value.type === "error") {
      const code = value.code;
      if (typeof code !== "number" || !Number.isInteger(code)) {
        throw new ProtocolFailure(
          StatusCode.ErrProtocolViolation,
          ErrorPhase.FrameDecode,
          "Control error code is invalid",
        );
      }
      const cause = typeof value.message === "string"
        ? value.message : "Go peer reported a protocol error";
      this.setTerminal(session, DisconnectReason.ProtocolFailure, errorInfo(
        ErrorKind.Protocol, cause, {
          status: code as StatusCode,
          phase: ErrorPhase.FrameDecode,
          epoch: session.view.epoch,
        },
      ));
      session.socket.destroy();
    }
  }

  private sendPacket(
    session: Session,
    channel: Channel,
    payload: unknown,
    correlationId?: number,
  ): Promise<void> {
    if (this.current !== session || this.currentState !== "connected"
      || session.closeRequested || session.finalized) {
      return Promise.reject(engineError(
        ErrorKind.StaleEpoch, "operation belongs to an earlier or closed epoch",
        StatusCode.ErrConnectionLost, ErrorPhase.ApplicationSend, session.view.epoch,
      ));
    }
    let packet: Buffer;
    try {
      const encoded = encodePayload(payload, session.view.encoding);
      const prefixSize = correlationId === undefined ? 0 : 4;
      if (encoded.length > MAX_MESSAGE_SIZE - prefixSize) {
        throw new ProtocolFailure(
          StatusCode.ErrPayloadTooLarge,
          ErrorPhase.ApplicationSend,
          "encoded frame exceeds 16 MiB",
        );
      }
      const framedPayload = Buffer.allocUnsafe(prefixSize + encoded.length);
      if (correlationId !== undefined) framedPayload.writeUInt32BE(correlationId, 0);
      encoded.copy(framedPayload, prefixSize);
      packet = buildFrame(
        channel,
        correlationId === undefined ? 0 : FLAG_CORRELATED,
        framedPayload,
      );
    } catch (cause) {
      const failure = cause instanceof ProtocolFailure ? cause : new ProtocolFailure(
        StatusCode.ErrProtocolViolation,
        ErrorPhase.ApplicationSend,
        causeOf(cause),
      );
      return Promise.reject(engineError(
        failure.status === StatusCode.ErrEncodingUnsupported
          ? ErrorKind.Encoding : ErrorKind.Protocol,
        failure.cause, failure.status, failure.phase, session.view.epoch,
      ));
    }
    const operation = session.writeChain.then(() => writeSocket(session.socket, packet));
    session.writeChain = operation.catch(() => {});
    return operation.catch((cause) => {
      const failure = errorInfo(ErrorKind.Transport, causeOf(cause), {
        status: StatusCode.ErrWriteFailed,
        phase: ErrorPhase.FrameWrite,
        epoch: session.view.epoch,
      });
      this.setTerminal(session, DisconnectReason.TransportFailure, failure);
      session.socket.destroy();
      throw new EngineError(failure);
    });
  }

  private writeControl(
    session: Session,
    value: Readonly<Record<string, unknown>>,
  ): Promise<void> {
    const operation = session.writeChain.then(
      () => writeSocket(session.socket, buildControlFrame(value)),
    );
    session.writeChain = operation.catch(() => {});
    return operation;
  }

  private async protocolFailure(session: Session, failure: ProtocolFailure): Promise<void> {
    this.setTerminal(session, DisconnectReason.ProtocolFailure, errorInfo(
      ErrorKind.Protocol, failure.cause, {
        status: failure.status,
        phase: failure.phase,
        epoch: session.view.epoch,
      },
    ));
    try {
      await this.writeControl(session, {
        type: "error",
        code: failure.status,
        message: failure.cause,
      });
    } catch {}
    session.socket.destroy();
  }

  private startMaintenance(session: Session): void {
    const period = Math.max(1, Math.min(
      50,
      session.config.fragmentation.timeoutMs,
      session.config.heartbeat.disabled ? 50 : session.config.heartbeat.intervalMs,
    ));
    this.maintenanceTimer = setInterval(() => this.maintain(session), period);
  }

  private maintain(session: Session): void {
    if (this.current !== session || session.finalized || session.closeRequested) return;
    const now = Date.now();
    for (const [channel, fragment] of session.fragments) {
      if (fragment.deadline <= now) {
        session.fragments.delete(channel);
        this.enqueueApplication(session, {
          type: "error",
          value: errorInfo(ErrorKind.Timeout, "incomplete fragment sequence expired", {
            status: StatusCode.ErrFragmentTimeout,
            phase: ErrorPhase.Fragmentation,
            epoch: session.view.epoch,
          }),
          capacity: true,
        });
      }
    }
    if (session.config.heartbeat.disabled) return;
    if (now - session.lastActivity
      >= session.config.heartbeat.intervalMs * session.config.heartbeat.missedIntervalLimit) {
      this.setTerminal(session, DisconnectReason.HeartbeatTimeout, errorInfo(
        ErrorKind.Timeout, "session heartbeat deadline expired", {
          status: StatusCode.ErrReadTimeout,
          phase: ErrorPhase.Heartbeat,
          epoch: session.view.epoch,
        },
      ));
      session.socket.destroy();
    } else if (now - session.lastHeartbeat >= session.config.heartbeat.intervalMs) {
      session.lastHeartbeat = now;
      void this.writeControl(session, { type: "heartbeat", ts: now }).catch((cause) => {
        this.setTerminal(session, DisconnectReason.TransportFailure, errorInfo(
          ErrorKind.Transport, causeOf(cause), {
            status: StatusCode.ErrWriteFailed,
            phase: ErrorPhase.Heartbeat,
            epoch: session.view.epoch,
          },
        ));
        session.socket.destroy();
      });
    }
  }

  private setTerminal(
    session: Session,
    reason: DisconnectReason,
    failure?: ErrorInfo,
  ): void {
    if (session.terminal.error !== undefined
      || session.terminal.reason !== DisconnectReason.PeerClose) return;
    session.terminal = Object.freeze({
      reason,
      ...(failure === undefined ? {} : { error: failure }),
    });
  }

  private enqueueApplication(session: Session, event: DispatchEvent): void {
    if (!session.acceptingEvents || session.finalized) return;
    if (event.capacity && session.capacityUsed >= session.config.applicationQueueCapacity) {
      session.acceptingEvents = false;
      session.closeRequested = true;
      this.setTerminal(session, DisconnectReason.Backpressure, errorInfo(
        ErrorKind.Backpressure, "application queue capacity exhausted", {
          status: StatusCode.ErrInternal,
          phase: ErrorPhase.ApplicationDispatch,
          epoch: session.view.epoch,
        },
      ));
      session.socket.destroy();
      return;
    }
    session.events.push(event);
    if (event.capacity) session.capacityUsed += 1;
    this.scheduleDispatch(session);
  }

  private enqueueTerminal(session: Session, event: DispatchEvent): void {
    session.events.push(event);
    this.scheduleDispatch(session);
  }

  private scheduleDispatch(session: Session): void {
    if (session.dispatching) return;
    session.dispatching = true;
    setImmediate(() => void this.dispatchOne(session));
  }

  private async dispatchOne(session: Session): Promise<void> {
    const event = session.events.shift();
    if (event === undefined) {
      session.dispatching = false;
      if (session.transportFinalized) session.resolveDispatchDrained();
      return;
    }
    try {
      if (event.type === "connected") {
        await this.connectedHandler?.(event.value);
      } else if (event.type === "message") {
        await this.messageHandler?.(event.value);
      } else if (event.type === "heartbeat") {
        await this.heartbeatHandler?.(event.value);
      } else if (event.type === "error") {
        await this.errorHandler?.(event.value);
      } else {
        await this.disconnectedHandler?.(event.value);
      }
    } catch (cause) {
      if (event.type === "error" || event.type === "disconnected") {
        queueMicrotask(() => {
          throw cause;
        });
      } else {
        this.enqueueTerminal(session, {
          type: "error",
          value: errorInfo(ErrorKind.Application, causeOf(cause), {
            status: StatusCode.ErrInternal,
            phase: ErrorPhase.ApplicationDispatch,
            epoch: session.view.epoch,
          }),
          capacity: false,
        });
      }
    } finally {
      if (event.capacity) session.capacityUsed -= 1;
      setImmediate(() => void this.dispatchOne(session));
    }
  }

  private emitPreSessionError(failure: ErrorInfo): void {
    if (this.errorHandler === undefined) return;
    setImmediate(() => {
      void Promise.resolve(this.errorHandler?.(failure)).catch((cause) => {
        queueMicrotask(() => {
          throw cause;
        });
      });
    });
  }

  private finalize(session: Session): void {
    if (session.finalized) return;
    session.finalized = true;
    session.acceptingEvents = false;
    session.transportFinalized = true;
    if (this.maintenanceTimer !== undefined) {
      clearInterval(this.maintenanceTimer);
      this.maintenanceTimer = undefined;
    }
    session.fragments.clear();
    session.buffer = Buffer.alloc(0);
    for (const responder of session.responders) responder.invalidate();
    session.responders.clear();
    if (this.current === session) this.current = undefined;
    if (this.currentState !== "closing") this.currentState = "idle";
    if (session.terminal.error !== undefined) {
      this.enqueueTerminal(session, {
        type: "error",
        value: session.terminal.error,
        capacity: false,
      });
    }
    this.enqueueTerminal(session, {
      type: "disconnected",
      value: Object.freeze({ session: session.view, terminal: session.terminal }),
      capacity: false,
    });
    session.resolveClosed();
  }
}

/*
Node's standard net.createConnection API dials both Windows Named Pipes and
Unix domain stream sockets. Application callbacks are dispatched serially and
awaited, one per setImmediate turn; the IPC path only enqueues them and keeps
parsing, heartbeat, writes, and close independent of application Promises.
Synchronous CPU-bound callbacks still block JavaScript's single event-loop
thread and must be moved to worker threads by the application when isolation is
required.
*/
