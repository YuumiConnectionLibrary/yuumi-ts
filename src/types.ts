export const MAGIC = 0x59554d49;
export const PROTOCOL_VERSION = 1;
export const CAP_CORRELATION = 0x000001;
export const IMPLEMENTED_CAPABILITIES = CAP_CORRELATION;
export const MAX_MESSAGE_SIZE = 16 * 1024 * 1024;

export enum Encoding {
  Json = 0x01,
  MessagePack = 0x02,
}

export enum Channel {
  Control = 0x00,
  Command = 0x01,
  Log = 0x02,
  Data = 0x03,
}

export enum StatusCode {
  HandshakeStart = 100,
  Connecting = 101,
  OkConnected = 200,
  OkMessageReceived = 201,
  OkHeartbeat = 202,
  ErrMagicMismatch = 400,
  ErrVersionMismatch = 401,
  ErrPidMismatch = 402,
  ErrProtocolViolation = 403,
  ErrFragmentTimeout = 404,
  ErrPayloadTooLarge = 413,
  ErrEncodingUnsupported = 415,
  ErrPipeFailed = 500,
  ErrReadTimeout = 501,
  ErrWriteFailed = 502,
  ErrConnectionLost = 503,
  ErrInternal = 599,
}

export enum ErrorKind {
  Configuration = "configuration",
  AddressDerivation = "address_derivation",
  Dial = "dial",
  Timeout = "timeout",
  Handshake = "handshake",
  Protocol = "protocol",
  Encoding = "encoding",
  Capability = "capability",
  Backpressure = "backpressure",
  SessionClosed = "session_closed",
  StaleEpoch = "stale_epoch",
  Application = "application",
  Transport = "transport",
  Internal = "internal",
  State = "state",
}

export enum ErrorPhase {
  Configuration = "configuration",
  AddressDerivation = "address_derivation",
  Dial = "dial",
  HandshakeRead = "handshake_read",
  HandshakeValidate = "handshake_validate",
  AckWrite = "ack_write",
  SessionWrite = "session_write",
  FrameRead = "frame_read",
  FrameDecode = "frame_decode",
  FrameWrite = "frame_write",
  Heartbeat = "heartbeat",
  Fragmentation = "fragmentation",
  ApplicationDispatch = "application_dispatch",
  ApplicationSend = "application_send",
  Close = "close",
}

export enum DisconnectReason {
  LocalClose = "local_close",
  PeerClose = "peer_close",
  HeartbeatTimeout = "heartbeat_timeout",
  ProtocolFailure = "protocol_failure",
  TransportFailure = "transport_failure",
  Backpressure = "backpressure",
}

export type EngineState = "idle" | "connecting" | "connected" | "closing";

export interface SessionView {
  readonly sessionId: string;
  readonly epoch: number;
  readonly encoding: Encoding;
  readonly capabilities: number;
}

export interface Responder {
  respond(payload: unknown): Promise<void>;
}

export interface MessageEvent {
  readonly session: SessionView;
  readonly channel: Channel;
  readonly payload: unknown;
  readonly correlationId?: number;
  readonly responder?: Responder;
}

export interface HeartbeatEvent {
  readonly session: SessionView;
  readonly timestamp: number;
}

export interface ErrorInfo {
  readonly kind: ErrorKind;
  readonly cause: string;
  readonly status?: StatusCode;
  readonly phase?: ErrorPhase;
  readonly epoch?: number;
}

export interface TerminalResult {
  readonly reason: DisconnectReason;
  readonly error?: ErrorInfo;
}

export interface DisconnectEvent {
  readonly session: SessionView;
  readonly terminal: TerminalResult;
}

export interface HeartbeatOptions {
  readonly disabled?: boolean;
  readonly intervalMs?: number;
  readonly missedIntervalLimit?: number;
}

export interface FragmentationOptions {
  readonly timeoutMs?: number;
  readonly activeSequenceLimit?: number;
}

export interface EngineConfigOptions {
  readonly supportedEncodings?: readonly Encoding[];
  readonly supportedCapabilities?: number;
  readonly expectedGoPid?: number;
  readonly connectTimeoutMs?: number;
  readonly applicationQueueCapacity?: number;
  readonly heartbeat?: HeartbeatOptions;
  readonly fragmentation?: FragmentationOptions;
}

export class EngineConfig {
  readonly endpointName: string;
  readonly token: string;
  readonly supportedEncodings: readonly Encoding[];
  readonly supportedCapabilities: number;
  readonly expectedGoPid?: number;
  readonly connectTimeoutMs: number;
  readonly applicationQueueCapacity: number;
  readonly heartbeat: Readonly<Required<HeartbeatOptions>>;
  readonly fragmentation: Readonly<Required<FragmentationOptions>>;

  constructor(endpointName: string, token: string, options: EngineConfigOptions = {}) {
    this.endpointName = endpointName;
    this.token = token;
    this.supportedEncodings = Object.freeze([
      ...(options.supportedEncodings ?? [Encoding.MessagePack, Encoding.Json]),
    ]);
    this.supportedCapabilities = options.supportedCapabilities ?? CAP_CORRELATION;
    this.expectedGoPid = options.expectedGoPid;
    this.connectTimeoutMs = options.connectTimeoutMs ?? 10_000;
    this.applicationQueueCapacity = options.applicationQueueCapacity ?? 64;
    this.heartbeat = Object.freeze({
      disabled: options.heartbeat?.disabled ?? false,
      intervalMs: options.heartbeat?.intervalMs ?? 30_000,
      missedIntervalLimit: options.heartbeat?.missedIntervalLimit ?? 3,
    });
    this.fragmentation = Object.freeze({
      timeoutMs: options.fragmentation?.timeoutMs ?? 15_000,
      activeSequenceLimit: options.fragmentation?.activeSequenceLimit ?? 16,
    });
    Object.freeze(this);
  }
}

export type SessionConnectedHandler = (session: SessionView) => void | Promise<void>;
export type MessageHandler = (event: MessageEvent) => void | Promise<void>;
export type HeartbeatHandler = (event: HeartbeatEvent) => void | Promise<void>;
export type ErrorHandler = (error: ErrorInfo) => void | Promise<void>;
export type SessionDisconnectedHandler = (event: DisconnectEvent) => void | Promise<void>;
