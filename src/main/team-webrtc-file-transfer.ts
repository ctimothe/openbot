import { createHash, randomUUID } from "node:crypto";
import type { EventEmitter } from "node:events";
import { createWriteStream } from "node:fs";
import { type FileHandle, mkdir, open, readFile, rm } from "node:fs/promises";
import type { Socket } from "node:net";
import { basename, join } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { isString } from "@openbot/contracts/runtime-values";
import {
  decodeTeamProtocolV2FileChunk,
  decodeTeamProtocolV2FileControlFrame,
  encodeTeamProtocolV2FileChunk,
  encodeTeamProtocolV2Frame,
  TEAM_PROTOCOL_V2_MAX_FILE_BYTES,
  TEAM_PROTOCOL_V2_MAX_FILE_SET_BYTES,
  type TeamProtocolV2FileControlFrame,
} from "@openbot/contracts/team-protocol/v2";
import { sourceText } from "@openbot/i18n/source";
import { createOpenBotLogger } from "@openbot/logging";
import { Deferred, Effect, Result, Semaphore } from "effect";
import { sha256File } from "../backend/file-hash";
import { recordRestartActivity } from "../backend/restart-activity";
import { RemoteWorkflowError, remoteCall, remoteDecode, toRemoteWorkflowError } from "./remote-service-effects";
import {
  connectDownload,
  DownloadSockets,
  MAX_STREAMS,
  RANGE_IDLE_MILLISECONDS,
  requestsTcpUpload,
  requestsTcpUploads,
  sendTcpUpload,
  type TcpUploadConnection,
  TcpUploadListener,
  type TcpUploadMode,
  type TcpUploadNetwork,
  type TcpUploadOffer,
  tailnetUploadNetwork,
  tcpArrivalOf,
  tcpUploadOfferOf,
  tcpUploadsEnabled,
  withTcpArrival,
  withTcpUploadOffer,
  withTcpUploadRequest,
} from "./team-tcp-upload";
import type { TeamWebRtcBridge } from "./team-webrtc-bridge";

const logger = createOpenBotLogger("team-file-transfer");

const FILE_CHUNK_BYTES = 60 * 1024;
const FILE_PART_BYTES = FILE_CHUNK_BYTES * 16;
const TCP_ACK_WAIT_MILLISECONDS = 15_000;
// Let each negotiated range finish independently, even at the protocol file limit.
const TCP_RANGE_BUFFER_BYTES = Math.ceil(TEAM_PROTOCOL_V2_MAX_FILE_BYTES / MAX_STREAMS);
// Small enough for a live progress line (about 15 acks for a 4 MB picture), large enough to stay cheap.
const ACK_INTERVAL_BYTES = 256 * 1024;
const TCP_ARRIVAL_REPORT_BYTES = 256 * 1024;
const TRANSFER_RESUME_MILLISECONDS = 10 * 60_000;
const STOPPED_WATCH_MILLISECONDS = 60_000;
const SPOOL_BYTES = TEAM_PROTOCOL_V2_MAX_FILE_SET_BYTES + TEAM_PROTOCOL_V2_MAX_FILE_BYTES;

interface SpoolReservation {
  peerId: string;
  size: number;
  reserved: number;
}

function spoolReservation(expectedSize: number | undefined): number {
  if (expectedSize === undefined || !Number.isSafeInteger(expectedSize) || expectedSize < 0)
    return TEAM_PROTOCOL_V2_MAX_FILE_BYTES;
  return Math.min(expectedSize, TEAM_PROTOCOL_V2_MAX_FILE_BYTES);
}

type BridgeEvents = TeamWebRtcBridge extends EventEmitter<infer Events> ? Events : never;
type FileOpenFrame = Extract<TeamProtocolV2FileControlFrame, { type: "file-open" }>;
type FileTransferBridge = Pick<EventEmitter<BridgeEvents>, "on" | "off"> &
  Pick<TeamWebRtcBridge, "send" | "disconnectPeer">;

interface IncomingTransfer {
  peerId: string;
  transferId: string;
  name: string;
  mimeType: string;
  size: number;
  sha256: string;
  path: string;
  file: FileHandle;
  received: number;
  lastAcknowledged: number;
  openedAt: number;
  via: "webrtc" | "tcp";
}

interface TcpRange {
  start: number;
  end: number;
  fedTo: number;
  pending: Buffer[];
  pendingBytes: number;
  socket: Socket;
  done: boolean;
}

interface TcpSession {
  peerId: string;
  key: string;
  transfer: IncomingTransfer;
  ranges: TcpRange[];
  pumping: boolean;
  again: boolean;
  failed: boolean;
  reportedArrival: number;
}

function takePending(range: TcpRange, limit: number): Buffer {
  const parts: Buffer[] = [];
  const total = Math.min(limit, range.pendingBytes);
  let needed = total;
  while (needed > 0) {
    const head = range.pending.shift();
    if (!head) break;
    if (head.byteLength > needed) {
      parts.push(head.subarray(0, needed));
      range.pending.unshift(head.subarray(needed));
      needed = 0;
    } else {
      parts.push(head);
      needed -= head.byteLength;
    }
  }
  range.pendingBytes -= total;
  return Buffer.concat(parts, total);
}

interface OutgoingTransfer {
  peerId: string;
  transferId: string;
  name: string;
  mimeType: string;
  size: number;
  read: (offset: number, length: number) => Promise<Uint8Array>;
  sha256: string;
  acknowledged: number;
  acknowledgementGeneration: number;
  awaitingOpenReply: boolean;
  lastProgressAt: number;
  cancelled: Error | null;
  onProgress?: ((acknowledged: number, size: number) => void) | undefined;
  // Highest byte count shown to onProgress: acknowledged bytes or, on TCP, bytes the receiver holds.
  reported: number;
  requestId?: string | undefined;
  allowDownload?: boolean | undefined;
  activeSockets?: Set<Socket> | undefined;
  downloadAccepted?: boolean;
  tcpOffer?: TcpUploadOffer | null;
}

interface IncomingWatch {
  peerId: string;
  size: number;
  onProgress: (received: number, size: number) => void;
  reported: number;
  transferId: string | null;
  taken: string[];
  stopped: boolean;
}

export interface IncomingFileWatch {
  end: (answered: string | null) => void;
  stop: Effect.Effect<void>;
}

export interface ReceivedWebRtcFile {
  peerId: string;
  transferId: string;
  name: string;
  mimeType: string;
  size: number;
  path: string;
}

export class TeamFileTooLargeError extends Error {}

export class TeamWebRtcFileTransfer {
  readonly #bridge: FileTransferBridge;
  readonly #writingAbort = new AbortController();
  readonly #operations = new Set<Deferred.Deferred<void>>();
  readonly #directory: string;
  readonly #resumeMilliseconds: number;
  readonly #acceptPeer: (peerId: string) => boolean;
  readonly #incoming = new Map<string, IncomingTransfer>();
  readonly #outgoing = new Map<string, OutgoingTransfer>();
  readonly #writing = new Set<SpoolReservation>();
  readonly #spoolWaiting = new Set<SpoolReservation>();
  readonly #completed = new Map<string, ReceivedWebRtcFile>();
  readonly #waitingOpens = new Map<string, { peerId: string; frame: FileOpenFrame }>();
  readonly #watches = new Set<IncomingWatch>();
  readonly #expirationTimers = new Map<string, ReturnType<typeof setTimeout>>();
  readonly #waiters = new Map<
    string,
    {
      resolve: (file: ReceivedWebRtcFile) => void;
      reject: (error: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();
  #frames = Semaphore.makeUnsafe(1);
  #lastFrame: Deferred.Deferred<void> | null = null;
  readonly #connectedPeers = new Set<string>();
  readonly #stateWaiters = new Set<() => void>();
  readonly #tcpMode: TcpUploadMode;
  readonly #tcpNetwork: TcpUploadNetwork;
  readonly #retryDownloadsAfter = new Map<string, number>();
  #tcpListener: TcpUploadListener | null = null;
  readonly #tcpSessions = new Map<string, TcpSession>();
  #stopped = false;

  constructor(
    bridge: FileTransferBridge,
    directory: string,
    resumeMilliseconds = TRANSFER_RESUME_MILLISECONDS,
    acceptPeer: (peerId: string) => boolean = () => true,
    tcpUploads: TcpUploadMode = "off",
    tcpNetwork: TcpUploadNetwork = tailnetUploadNetwork,
  ) {
    this.#bridge = bridge;
    this.#tcpMode = tcpUploadsEnabled() ? tcpUploads : "off";
    this.#tcpNetwork = tcpNetwork;
    this.#directory = directory;
    this.#resumeMilliseconds = resumeMilliseconds;
    this.#acceptPeer = acceptPeer;
    bridge.on("data", this.#onData);
    bridge.on("disconnected", this.#onDisconnected);
  }

  setPeerAuthenticated(peerId: string, authenticated: boolean): void {
    if (authenticated) this.#connectedPeers.add(peerId);
    else {
      this.#connectedPeers.delete(peerId);
      this.#retryDownloadsAfter.delete(peerId);
    }
    this.#notifyStateChange();
  }

  hasActiveTransfers(): boolean {
    return (
      this.#incoming.size > 0 ||
      this.#outgoing.size > 0 ||
      this.#writing.size > 0 ||
      this.#spoolWaiting.size > 0 ||
      this.#waitingOpens.size > 0
    );
  }

  readonly send = Effect.fn("TeamFileTransfer.send")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    input: {
      name: string;
      mimeType: string;
      bytes: Uint8Array;
      onProgress?: ((acknowledged: number, size: number) => void) | undefined;
    },
  ): Effect.fn.Return<string, RemoteWorkflowError> {
    return yield* this.#owned(
      Effect.gen({ self: this }, function* () {
        const { bytes } = input;
        yield* remoteDecode(() => this.#checkOutgoing(bytes.byteLength));
        return yield* this.#sendOutgoingEffect(peerId, {
          name: input.name,
          mimeType: input.mimeType,
          size: bytes.byteLength,
          sha256: createHash("sha256").update(bytes).digest("hex"),
          read: async (offset, length) => bytes.subarray(offset, offset + length),
          onProgress: input.onProgress,
        });
      }),
    );
  }).bind(this);

  canDownloadDirectly() {
    return this.#tcpMode === "request" && this.#tcpNetwork.localAddress() !== null;
  }

  readonly sendStream = Effect.fn("TeamFileTransfer.sendStream")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    input: {
      name: string;
      mimeType: string;
      body: AsyncIterable<Uint8Array> | Iterable<Uint8Array>;
      allowDownload?: boolean;
      expectedSize?: number | undefined;
      requestId?: string | undefined;
    },
  ): Effect.fn.Return<{ transferId: string; size: number }, RemoteWorkflowError> {
    return yield* this.#owned(
      Effect.gen({ self: this }, function* () {
        if (this.#stopped)
          return yield* new RemoteWorkflowError({
            cause: new Error(sourceText("error.remote.fileTransportIsStopped")),
          });
        const { expectedSize } = input;
        if (expectedSize !== undefined) yield* remoteDecode(() => this.#checkOutgoing(expectedSize));
        yield* remoteCall(() => mkdir(this.#directory, { recursive: true, mode: 0o700 }));
        const path = join(this.#directory, `${randomUUID()}.outgoing`);
        let file: FileHandle | null = null;
        const deadline = Date.now() + this.#resumeMilliseconds;
        const pending: SpoolReservation = { peerId, size: 0, reserved: spoolReservation(input.expectedSize) };
        return yield* Effect.acquireUseRelease(
          Effect.sync(() => {
            this.#spoolWaiting.add(pending);
            recordRestartActivity();
          }),
          () =>
            Effect.gen({ self: this }, function* () {
              yield* this.#waitUntilEffect(() => this.#reserveSpool(pending), deadline).pipe(
                Effect.mapError((error) => this.#noRoomError(error)),
              );
              const hash = createHash("sha256");
              const check = (size: number) => this.#checkSpool(pending, size);
              yield* remoteCall(() =>
                pipeline(
                  Readable.from(input.body),
                  async function* (chunks: AsyncIterable<Uint8Array>) {
                    for await (const chunk of chunks) {
                      pending.size += chunk.byteLength;
                      check(pending.size);
                      hash.update(chunk);
                      yield chunk;
                    }
                  },
                  createWriteStream(path, { flags: "wx", mode: 0o600 }),
                  { signal: this.#writingAbort.signal },
                ),
              );
              const size = pending.size;
              const source = yield* remoteCall(() => open(path, "r"));
              file = source;
              yield* remoteDecode(() => this.#checkOutgoing(size));
              const transferId = yield* this.#sendOutgoingEffect(
                peerId,
                {
                  name: input.name,
                  mimeType: input.mimeType,
                  size,
                  allowDownload: input.allowDownload,
                  sha256: hash.digest("hex"),
                  requestId: input.requestId,
                  read: async (offset, length) => {
                    const bytes = new Uint8Array(length);
                    const { bytesRead } = await source.read(bytes, 0, length, offset);
                    if (bytesRead !== length) throw new Error("The outgoing WebRTC file is incomplete.");
                    return bytes;
                  },
                },
                deadline,
              );
              return { transferId, size };
            }),
          () =>
            Effect.gen({ self: this }, function* () {
              this.#spoolWaiting.delete(pending);
              this.#writing.delete(pending);
              this.#notifyStateChange();
              yield* remoteCall(() => (file ? file.close() : Promise.resolve())).pipe(Effect.catch(() => Effect.void));
              yield* remoteCall(() => rm(path, { force: true }));
            }),
        );
      }),
    );
  }).bind(this);

  #checkOutgoing(size: number): void {
    if (this.#stopped) throw new Error(sourceText("error.remote.fileTransportIsStopped"));
    if (size > TEAM_PROTOCOL_V2_MAX_FILE_BYTES)
      throw new TeamFileTooLargeError(sourceText("error.remote.fileTooLarge"));
  }

  #heldSpoolBytes(peerId: string, except: SpoolReservation): number {
    return [...this.#writing]
      .filter((item) => item !== except && item.peerId === peerId)
      .reduce((sum, item) => sum + Math.max(item.size, item.reserved), 0);
  }

  #reserveSpool(pending: SpoolReservation): boolean {
    if (this.#heldSpoolBytes(pending.peerId, pending) + pending.reserved > SPOOL_BYTES) return false;
    this.#spoolWaiting.delete(pending);
    this.#writing.add(pending);
    return true;
  }

  #checkSpool(own: SpoolReservation, size: number): void {
    this.#checkOutgoing(size);
    if (this.#heldSpoolBytes(own.peerId, own) + size > SPOOL_BYTES)
      throw new Error(sourceText("error.remote.fileSetBusy"));
  }

  #noRoomError(error: RemoteWorkflowError): RemoteWorkflowError {
    return this.#stopped
      ? error
      : new RemoteWorkflowError({ cause: new Error(sourceText("error.remote.fileSetBusy")) });
  }

  #reserveOutgoing(transfer: OutgoingTransfer): boolean {
    const activeBytes = [...this.#outgoing.values()]
      .filter((item) => item.peerId === transfer.peerId)
      .reduce((sum, item) => sum + item.size, 0);
    if (activeBytes + transfer.size > TEAM_PROTOCOL_V2_MAX_FILE_SET_BYTES) return false;
    transfer.lastProgressAt = Date.now();
    this.#outgoing.set(transferKey(transfer.peerId, transfer.transferId), transfer);
    return true;
  }

  readonly #sendOutgoingEffect = Effect.fn("TeamFileTransfer.sendOutgoing")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    input: Pick<
      OutgoingTransfer,
      "name" | "mimeType" | "size" | "sha256" | "read" | "onProgress" | "requestId" | "allowDownload"
    >,
    deadline?: number,
  ): Effect.fn.Return<string, RemoteWorkflowError> {
    const transferId = randomUUID();
    const transfer: OutgoingTransfer = {
      peerId,
      transferId,
      name: basename(input.name) || "file",
      mimeType: input.mimeType || "application/octet-stream",
      size: input.size,
      read: input.read,
      sha256: input.sha256,
      allowDownload: input.allowDownload,
      acknowledged: 0,
      acknowledgementGeneration: 0,
      awaitingOpenReply: false,
      lastProgressAt: Date.now(),
      cancelled: null,
      onProgress: input.onProgress,
      reported: 0,
      requestId: input.requestId,
    };
    return yield* Effect.gen({ self: this }, function* () {
      yield* this.#waitUntilEffect(
        () => this.#reserveOutgoing(transfer),
        deadline ?? Date.now() + this.#resumeMilliseconds,
      ).pipe(Effect.mapError((error) => this.#noRoomError(error)));
      recordRestartActivity();
      yield* this.#sendWithResumeEffect(transfer);
      return transferId;
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          this.#outgoing.delete(transferKey(peerId, transferId));
          this.#notifyStateChange();
        }),
      ),
    );
  });

  watchIncoming(peerId: string, size: number, onProgress: (received: number, size: number) => void): IncomingFileWatch {
    const watch: IncomingWatch = { peerId, size, onProgress, reported: 0, transferId: null, taken: [], stopped: false };
    for (const item of this.#watches)
      if (item.stopped && item.peerId === peerId && item.size === size && item.transferId === null)
        this.#watches.delete(item);
    this.#watches.add(watch);
    return {
      end: (answered) => {
        if (watch.stopped || !this.#watches.delete(watch)) return;
        const shared = [...this.#watches].some((item) => !item.stopped && item.peerId === peerId && item.size === size);
        const others = shared ? [] : watch.taken.filter((transferId) => transferId !== answered);
        for (const transferId of others)
          void Effect.runPromise(
            this.#owned(
              this.#frames.withPermit(
                this.#refuse(peerId, transferId, new Error(sourceText("error.remote.downloadStopped"))),
              ),
            ),
          ).catch(() => undefined);
      },
      stop: Effect.suspend(() => {
        if (watch.stopped) return Effect.void;
        watch.stopped = true;
        const { transferId } = watch;
        if (transferId === null) {
          const timer = setTimeout(() => this.#watches.delete(watch), STOPPED_WATCH_MILLISECONDS);
          timer.unref?.();
          return Effect.void;
        }
        this.#watches.delete(watch);
        return this.#owned(
          this.#frames.withPermit(
            this.#refuse(peerId, transferId, new Error(sourceText("error.remote.downloadStopped"))),
          ),
        ).pipe(Effect.catch(() => Effect.void));
      }),
    };
  }

  readonly receive = Effect.fn("TeamFileTransfer.receive")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    transferId: string,
    timeoutMs = 60_000,
  ): Effect.fn.Return<ReceivedWebRtcFile, RemoteWorkflowError> {
    return yield* this.#owned(
      Effect.gen({ self: this }, function* () {
        const key = transferKey(peerId, transferId);
        const completed = this.#completed.get(key);
        if (completed) return completed;
        if (this.#stopped)
          return yield* new RemoteWorkflowError({ cause: new Error(sourceText("error.remote.fileTransportStopped")) });
        if (this.#waiters.has(key))
          return yield* new RemoteWorkflowError({ cause: new Error("The WebRTC file is already being received.") });
        return yield* Effect.callback<ReceivedWebRtcFile, RemoteWorkflowError>((resume) => {
          const timer = setTimeout(() => {
            this.#waiters.delete(key);
            resume(
              Effect.fail(
                new RemoteWorkflowError({ cause: new Error(sourceText("error.remote.fileTransferTimeout")) }),
              ),
            );
          }, timeoutMs);
          timer.unref?.();
          this.#waiters.set(key, {
            timer,
            resolve: (file) => resume(Effect.succeed(file)),
            reject: (cause) => resume(Effect.fail(new RemoteWorkflowError({ cause }))),
          });
          return Effect.sync(() => {
            clearTimeout(timer);
            this.#waiters.delete(key);
          });
        });
      }),
    );
  }).bind(this);

  readonly consume = Effect.fn("TeamFileTransfer.consume")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    transferId: string,
  ): Effect.fn.Return<{ bytes: Uint8Array; name: string; mimeType: string }, RemoteWorkflowError> {
    return yield* this.#owned(
      Effect.gen({ self: this }, function* () {
        return yield* this.useReceived(peerId, transferId, (file) =>
          remoteCall(() => readFile(file.path)).pipe(
            Effect.map((bytes) => ({
              bytes: new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength),
              name: file.name,
              mimeType: file.mimeType,
            })),
          ),
        );
      }),
    );
  }).bind(this);

  readonly useReceived = Effect.fn("TeamFileTransfer.useReceived")(function* <T, E, R>(
    this: TeamWebRtcFileTransfer,
    peerId: string,
    transferId: string,
    use: (file: ReceivedWebRtcFile) => Effect.Effect<T, E, R>,
  ): Effect.fn.Return<T, E | RemoteWorkflowError, R> {
    return yield* this.#owned(
      Effect.gen({ self: this }, function* () {
        return yield* Effect.acquireUseRelease(this.receive(peerId, transferId), use, (file) =>
          Effect.gen({ self: this }, function* () {
            const key = transferKey(peerId, transferId);
            this.#clearExpiration(key);
            this.#completed.delete(key);
            this.#admitWaitingOpensLater();
            yield* remoteCall(() => rm(file.path, { force: true }));
          }),
        );
      }),
    );
  });

  #owned<A, E, R>(operation: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
    return Effect.suspend(() => {
      const done = Deferred.makeUnsafe<void>();
      this.#operations.add(done);
      return operation.pipe(
        Effect.ensuring(
          Effect.sync(() => this.#operations.delete(done)).pipe(Effect.andThen(Deferred.succeed(done, undefined))),
        ),
      );
    });
  }

  readonly stop = Effect.fn("TeamFileTransfer.stop")(function* (this: TeamWebRtcFileTransfer) {
    this.#stopped = true;
    this.#writingAbort.abort();
    this.#tcpListener?.close();
    this.#tcpListener = null;
    for (const session of [...this.#tcpSessions.values()]) this.#failTcpSession(session);
    for (const waiter of this.#waiters.values()) {
      clearTimeout(waiter.timer);
      waiter.reject(new Error(sourceText("error.remote.fileTransportStopped")));
    }
    this.#waiters.clear();
    this.#waitingOpens.clear();
    this.#notifyStateChange();
    this.#bridge.off("data", this.#onData);
    this.#bridge.off("disconnected", this.#onDisconnected);
    for (const timer of this.#expirationTimers.values()) clearTimeout(timer);
    this.#expirationTimers.clear();
    while (this.#operations.size)
      yield* Effect.forEach([...this.#operations], Deferred.await, { concurrency: "unbounded" });
    yield* Effect.forEach(
      [...this.#incoming.values()],
      (transfer) => remoteCall(() => transfer.file.close()).pipe(Effect.catch(() => Effect.void)),
      { concurrency: "unbounded" },
    );
    yield* Effect.forEach(
      [...this.#incoming.values(), ...this.#completed.values()],
      (transfer) => remoteCall(() => rm(transfer.path, { force: true })),
      { concurrency: "unbounded" },
    );
    for (const timer of this.#expirationTimers.values()) clearTimeout(timer);
    this.#incoming.clear();
    this.#outgoing.clear();
    this.#completed.clear();
    this.#expirationTimers.clear();
  }).bind(this);

  readonly #onDisconnected = (peerId: string): void => {
    this.setPeerAuthenticated(peerId, false);
  };

  readonly #onData = (
    peerId: string,
    channel: "rpc" | "events" | "files" | "desktop",
    data: string | ArrayBuffer,
  ): void => {
    if (channel !== "files" || !this.#connectedPeers.has(peerId) || !this.#acceptPeer(peerId)) return;
    void this.#enqueueData(peerId, data);
  };

  #enqueueData(peerId: string, data: string | ArrayBuffer): Promise<void> {
    const previous = this.#lastFrame;
    const done = Deferred.makeUnsafe<void>();
    this.#lastFrame = done;
    return Effect.runPromise(
      this.#owned(
        (previous ? Deferred.await(previous) : Effect.void).pipe(
          Effect.andThen(
            this.#frames.withPermit(
              this.#handleData(peerId, data).pipe(
                Effect.catch((error) => this.#failFrame(peerId, fileTransferId(data), error.cause)),
              ),
            ),
          ),
          Effect.ensuring(Deferred.succeed(done, undefined)),
        ),
      ),
    ).catch(() => undefined);
  }

  readonly #handleData = Effect.fn("TeamFileTransfer.handleData")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    data: string | ArrayBuffer,
  ): Effect.fn.Return<void, RemoteWorkflowError> {
    if (isString(data)) {
      const frame = yield* remoteDecode(() => decodeTeamProtocolV2FileControlFrame(data));
      const key = transferKey(peerId, frame.transferId);
      if (frame.type === "file-open") {
        const existing = this.#incoming.get(key);
        if (existing) {
          if (existing.size !== frame.size || existing.sha256 !== frame.sha256)
            return yield* new RemoteWorkflowError({ cause: new Error("The resumed WebRTC file metadata changed.") });
          yield* this.#bridge.send(
            peerId,
            "files",
            encodeTeamProtocolV2Frame({
              version: 2,
              type: "file-ack",
              transferId: frame.transferId,
              receivedThrough: existing.received,
            }),
          );
          return;
        }
        if (this.#waitingOpens.has(key)) {
          this.#waitingOpens.set(key, { peerId, frame });
          this.#scheduleExpiration(key);
          return;
        }
        const watch = [...this.#watches].find(
          (item) => item.peerId === peerId && item.transferId === null && item.size === frame.size,
        );
        if (watch?.stopped) {
          this.#watches.delete(watch);
          return yield* this.#refuse(peerId, frame.transferId, new Error(sourceText("error.remote.downloadStopped")));
        }
        if (watch) {
          watch.transferId = frame.transferId;
          watch.taken.push(frame.transferId);
          watch.reported = 0;
          watch.onProgress(0, frame.size);
        }
        if (!this.#hasIncomingRoom(peerId, frame.size)) {
          this.#waitingOpens.set(key, { peerId, frame });
          this.#scheduleExpiration(key);
          return;
        }
        yield* this.#startIncoming(
          peerId,
          frame,
          this.#tcpMode === "offer" && frame.size > 0 && requestsTcpUpload(data),
          this.#tcpMode === "request" && frame.size >= 128 * 1024 && this.#tcpNetwork.localAddress()
            ? tcpUploadOfferOf(data, this.#tcpNetwork)
            : null,
        );
      } else if (frame.type === "file-ack") {
        const outgoing = this.#outgoing.get(key);
        if (!outgoing || frame.receivedThrough > outgoing.size) return;
        const arrived = outgoing.awaitingOpenReply ? null : tcpArrivalOf(data, outgoing.size);
        if (arrived !== null && frame.receivedThrough <= outgoing.acknowledged) {
          // A progress-only ack from a receiver that holds parallel TCP ranges.
          if (arrived > outgoing.reported) {
            outgoing.reported = arrived;
            outgoing.lastProgressAt = Date.now();
            outgoing.onProgress?.(arrived, outgoing.size);
          }
          return;
        }
        if (frame.receivedThrough < outgoing.acknowledged && !outgoing.awaitingOpenReply) return;
        if (outgoing.awaitingOpenReply && this.#tcpMode === "offer")
          outgoing.downloadAccepted = requestsTcpUpload(data);
        if (outgoing.awaitingOpenReply && this.#tcpMode === "request")
          outgoing.tcpOffer = tcpUploadOfferOf(data, this.#tcpNetwork);
        if (frame.receivedThrough > outgoing.acknowledged) {
          outgoing.lastProgressAt = Date.now();
          // Later ranges can wait for earlier data. Progress belongs to the whole file.
          for (const socket of outgoing.activeSockets ?? []) socket.setTimeout(RANGE_IDLE_MILLISECONDS);
        }
        outgoing.awaitingOpenReply = false;
        outgoing.acknowledged = frame.receivedThrough;
        outgoing.acknowledgementGeneration += 1;
        const shown = Math.max(outgoing.acknowledged, arrived ?? 0);
        if (shown > outgoing.reported || shown === 0) {
          outgoing.reported = shown;
          outgoing.onProgress?.(shown, outgoing.size);
        }
        this.#notifyStateChange();
      } else if (frame.type === "file-complete") {
        const transfer = this.#incoming.get(key);
        if (!transfer || transfer.received !== transfer.size)
          return yield* new RemoteWorkflowError({ cause: new Error("The WebRTC file is incomplete.") });
        yield* remoteCall(() => transfer.file.close());
        if ((yield* sha256File(transfer.path, transfer.size).pipe(toRemoteWorkflowError)) !== transfer.sha256) {
          const error = new Error("The WebRTC file hash is invalid.");
          yield* this.#bridge
            .send(
              peerId,
              "files",
              encodeTeamProtocolV2Frame({
                version: 2,
                type: "file-cancel",
                transferId: transfer.transferId,
                reason: error.message,
              }),
            )
            .pipe(Effect.catch(() => Effect.void));
          yield* this.#cancelEffect(key, error);
          return yield* new RemoteWorkflowError({ cause: error });
        }
        this.#incoming.delete(key);
        logger.info(
          `Received a ${transfer.size}-byte file over ${transfer.via} in ${Date.now() - transfer.openedAt} ms.`,
        );
        const completed = {
          peerId,
          transferId: transfer.transferId,
          name: transfer.name,
          mimeType: transfer.mimeType,
          size: transfer.size,
          path: transfer.path,
        };
        this.#completed.set(key, completed);
        this.#scheduleExpiration(key);
        for (const watch of this.#watches)
          if (watch.peerId === peerId && watch.transferId === frame.transferId) watch.transferId = null;
        const waiter = this.#waiters.get(key);
        if (waiter) {
          clearTimeout(waiter.timer);
          this.#waiters.delete(key);
          waiter.resolve(completed);
        }
      } else if (frame.type === "file-cancel") {
        const outgoing = this.#outgoing.get(key);
        if (outgoing) {
          outgoing.cancelled = new Error(frame.reason);
          this.#notifyStateChange();
        }
        yield* this.#cancelEffect(key, new Error(frame.reason));
      }
      return;
    }
    const chunk = yield* remoteDecode(() => decodeTeamProtocolV2FileChunk(data));
    const key = transferKey(peerId, chunk.transferId);
    const transfer = this.#incoming.get(key);
    const end = chunk.offset + chunk.bytes.byteLength;
    if (!transfer || chunk.offset > transfer.received || end > transfer.size) {
      return yield* new RemoteWorkflowError({ cause: new Error("The WebRTC file offset is invalid.") });
    }
    if (end <= transfer.received) {
      this.#scheduleExpiration(key);
      return;
    }
    const skipped = transfer.received - chunk.offset;
    yield* remoteCall(() =>
      transfer.file.write(chunk.bytes, skipped, chunk.bytes.byteLength - skipped, transfer.received),
    );
    transfer.received = end;
    this.#scheduleExpiration(key);
    for (const watch of this.#watches)
      if (watch.peerId === peerId && watch.transferId === chunk.transferId && transfer.received > watch.reported) {
        watch.reported = transfer.received;
        watch.onProgress(transfer.received, transfer.size);
      }
    if (transfer.received === transfer.size || transfer.received - transfer.lastAcknowledged >= ACK_INTERVAL_BYTES) {
      transfer.lastAcknowledged = transfer.received;
      const session = this.#tcpSessions.get(key);
      if (session)
        for (const range of session.ranges) if (!range.done) range.socket.setTimeout(RANGE_IDLE_MILLISECONDS);
      yield* this.#bridge.send(
        peerId,
        "files",
        encodeTeamProtocolV2Frame({
          version: 2,
          type: "file-ack",
          transferId: transfer.transferId,
          receivedThrough: transfer.received,
        }),
      );
    }
  });

  #hasIncomingRoom(peerId: string, size: number): boolean {
    const activeBytes = [...this.#incoming.values(), ...this.#completed.values()]
      .filter((item) => item.peerId === peerId)
      .reduce((sum, item) => sum + item.size, 0);
    return activeBytes + size <= TEAM_PROTOCOL_V2_MAX_FILE_SET_BYTES;
  }

  readonly #startIncoming = Effect.fn("TeamFileTransfer.startIncoming")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    frame: FileOpenFrame,
    tcpRequested = false,
    download: TcpUploadOffer | null = null,
  ): Effect.fn.Return<void, RemoteWorkflowError> {
    const key = transferKey(peerId, frame.transferId);
    yield* remoteCall(() => mkdir(this.#directory, { recursive: true, mode: 0o700 }));
    const path = join(this.#directory, `${frame.transferId}.part`);
    const file = yield* remoteCall(() => open(path, "w", 0o600));
    recordRestartActivity();
    this.#incoming.set(key, {
      peerId,
      transferId: frame.transferId,
      name: frame.name,
      mimeType: frame.mimeType,
      size: frame.size,
      sha256: frame.sha256,
      path,
      file,
      received: 0,
      lastAcknowledged: 0,
      openedAt: Date.now(),
      via: "webrtc",
    });
    this.#scheduleExpiration(key);
    const ack = encodeTeamProtocolV2Frame({
      version: 2,
      type: "file-ack",
      transferId: frame.transferId,
      receivedThrough: 0,
    });
    const offer =
      tcpRequested && !this.#stopped
        ? yield* remoteCall(() => this.#tcpUploadListener().offer(peerId, frame.transferId)).pipe(
            Effect.catch(() => Effect.succeed(null)),
          )
        : null;
    if (download?.streams === MAX_STREAMS && !this.#stopped) {
      connectDownload(download, peerId, frame.transferId, frame.size, (connection) =>
        this.#receiveTcpUpload(connection),
      );
      yield* this.#bridge.send(peerId, "files", withTcpUploadRequest(ack));
      return;
    }
    yield* this.#bridge.send(peerId, "files", offer ? withTcpUploadOffer(ack, offer) : ack);
  });

  #tcpUploadListener(): TcpUploadListener {
    this.#tcpListener ??= new TcpUploadListener((connection) => this.#receiveTcpUpload(connection), this.#tcpNetwork);
    return this.#tcpListener;
  }

  // Receiver: each TCP connection carries one contiguous range of the file. Ranges are buffered
  // until the bytes before them are in, then fed in order through the same serialized chunk
  // handler as WebRTC chunks, so offsets, writes, acks and the final hash check stay unchanged.
  #receiveTcpUpload({ peerId, transferId, start, end, socket, head }: TcpUploadConnection): void {
    const key = transferKey(peerId, transferId);
    const transfer = this.#incoming.get(key);
    if (
      !transfer ||
      this.#stopped ||
      !this.#connectedPeers.has(peerId) ||
      !this.#acceptPeer(peerId) ||
      end > transfer.size
    ) {
      socket.destroy();
      return;
    }
    let session = this.#tcpSessions.get(key);
    if (session && session.transfer !== transfer) {
      this.#failTcpSession(session);
      session = undefined;
    }
    if (!session) {
      session = { peerId, key, transfer, ranges: [], pumping: false, again: false, failed: false, reportedArrival: 0 };
      this.#tcpSessions.set(key, session);
    }
    if (session.ranges.some((range) => start < range.end && range.start < end)) {
      socket.destroy();
      return;
    }

    const owner = session;
    const range: TcpRange = { start, end, fedTo: start, pending: [], pendingBytes: 0, socket, done: false };
    owner.ranges.push(range);
    const take = (piece: Buffer) => {
      if (range.done || owner.failed) return;
      if (range.fedTo + range.pendingBytes + piece.byteLength > range.end) {
        this.#failTcpSession(owner);
        return;
      }
      if (piece.byteLength > 0) {
        transfer.via = "tcp";
        range.pending.push(piece);
        range.pendingBytes += piece.byteLength;
      }
      if (range.pendingBytes >= TCP_RANGE_BUFFER_BYTES) socket.pause();
      this.#reportTcpArrival(owner);
      this.#pumpTcpSession(owner);
    };
    socket.on("data", take);
    socket.on("end", () => {
      if (!range.done && range.fedTo + range.pendingBytes < range.end) this.#failTcpSession(owner);
    });
    socket.on("close", () => {
      if (!range.done) this.#failTcpSession(owner);
    });
    take(head);
    socket.resume();
  }

  #pumpTcpSession(session: TcpSession): void {
    if (session.pumping) {
      session.again = true;
      return;
    }
    session.pumping = true;
    void (async () => {
      do {
        session.again = false;
        for (;;) {
          if (session.failed) return;
          const { transfer } = session;
          const range = session.ranges.find(
            (item) =>
              !item.done &&
              item.fedTo <= transfer.received &&
              item.pendingBytes > 0 &&
              (item.pendingBytes >= FILE_CHUNK_BYTES || item.fedTo + item.pendingBytes === item.end),
          );
          if (!range) break;
          if (this.#stopped || !this.#connectedPeers.has(session.peerId) || !this.#acceptPeer(session.peerId))
            throw new Error("The TCP upload peer is gone.");
          const offset = range.fedTo;
          const bytes = takePending(range, FILE_CHUNK_BYTES);
          const chunk = encodeTeamProtocolV2FileChunk({ transferId: transfer.transferId, offset, bytes });
          const frame = new Uint8Array(chunk.byteLength);
          frame.set(chunk);
          await this.#enqueueData(session.peerId, frame.buffer);
          if (this.#incoming.get(session.key) !== transfer || transfer.received < offset + bytes.byteLength)
            throw new Error("The TCP upload transfer ended.");
          range.fedTo = offset + bytes.byteLength;
          if (range.pendingBytes < TCP_RANGE_BUFFER_BYTES && range.socket.isPaused()) range.socket.resume();
          if (range.fedTo === range.end) {
            range.done = true;
            range.socket.end("ok\n");
          }
        }
      } while (session.again);
      if (session.ranges.every((range) => range.done) && this.#tcpSessions.get(session.key) === session)
        this.#tcpSessions.delete(session.key);
    })()
      .catch(() => this.#failTcpSession(session))
      .finally(() => {
        session.pumping = false;
      });
  }

  // Parallel ranges reach the receiver out of order, while acks only cover the in-order prefix.
  // Report every byte held so both sides can show a smooth progress line and speed.
  #reportTcpArrival(session: TcpSession): void {
    if (session.failed) return;
    const { transfer } = session;
    let arrived = transfer.received;
    for (const range of session.ranges) arrived += range.pendingBytes;
    arrived = Math.min(arrived, transfer.size);
    for (const watch of this.#watches)
      if (watch.peerId === session.peerId && watch.transferId === transfer.transferId && arrived > watch.reported) {
        watch.reported = arrived;
        watch.onProgress(arrived, transfer.size);
      }
    if (arrived >= transfer.size || arrived - session.reportedArrival < TCP_ARRIVAL_REPORT_BYTES) return;
    session.reportedArrival = arrived;
    const ack = encodeTeamProtocolV2Frame({
      version: 2,
      type: "file-ack",
      transferId: transfer.transferId,
      receivedThrough: transfer.received,
    });
    void Effect.runPromise(this.#owned(this.#bridge.send(session.peerId, "files", withTcpArrival(ack, arrived)))).catch(
      () => undefined,
    );
  }

  #failTcpSession(session: TcpSession): void {
    if (session.failed) return;
    session.failed = true;
    for (const range of session.ranges) range.socket.destroy();
    if (this.#tcpSessions.get(session.key) === session) this.#tcpSessions.delete(session.key);
  }

  #admitWaitingOpensLater(): void {
    if (this.#waitingOpens.size === 0 || this.#stopped) return;
    void Effect.runPromise(this.#owned(this.#frames.withPermit(this.#admitWaitingOpens()))).catch(() => undefined);
  }

  readonly #admitWaitingOpens = Effect.fn("TeamFileTransfer.admitWaitingOpens")(function* (
    this: TeamWebRtcFileTransfer,
  ) {
    for (const [key, { peerId, frame }] of this.#waitingOpens) {
      if (this.#stopped) return;
      if (!this.#hasIncomingRoom(peerId, frame.size)) continue;
      this.#waitingOpens.delete(key);
      yield* this.#startIncoming(peerId, frame).pipe(
        Effect.catch((error) => this.#failFrame(peerId, frame.transferId, error.cause)),
        Effect.catch(() => Effect.void),
      );
    }
  });

  readonly #cancelEffect = Effect.fn("TeamFileTransfer.cancel")(function* (
    this: TeamWebRtcFileTransfer,
    key: string,
    error: Error,
  ): Effect.fn.Return<void, RemoteWorkflowError> {
    this.#clearExpiration(key);
    this.#waitingOpens.delete(key);
    const session = this.#tcpSessions.get(key);
    if (session) this.#failTcpSession(session);
    const transfer = this.#incoming.get(key);
    if (transfer) {
      this.#incoming.delete(key);
      yield* remoteCall(() => transfer.file.close()).pipe(Effect.catch(() => Effect.void));
      yield* remoteCall(() => rm(transfer.path, { force: true }));
    }
    const completed = this.#completed.get(key);
    if (completed) {
      this.#completed.delete(key);
      yield* remoteCall(() => rm(completed.path, { force: true }));
    }
    const waiter = this.#waiters.get(key);
    if (waiter) {
      clearTimeout(waiter.timer);
      this.#waiters.delete(key);
      waiter.reject(error);
    }
    this.#admitWaitingOpensLater();
  });

  readonly #refuse = Effect.fn("TeamFileTransfer.refuse")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    transferId: string,
    error: Error,
  ): Effect.fn.Return<void, RemoteWorkflowError> {
    yield* this.#bridge
      .send(
        peerId,
        "files",
        encodeTeamProtocolV2Frame({ version: 2, type: "file-cancel", transferId, reason: error.message }),
      )
      .pipe(Effect.catch(() => Effect.void));
    yield* this.#cancelEffect(transferKey(peerId, transferId), error);
  });

  readonly #failFrame = Effect.fn("TeamFileTransfer.failFrame")(function* (
    this: TeamWebRtcFileTransfer,
    peerId: string,
    transferId: string | null,
    error: unknown,
  ): Effect.fn.Return<void, RemoteWorkflowError> {
    if (!transferId) {
      this.setPeerAuthenticated(peerId, false);
      yield* this.#bridge.disconnectPeer(peerId).pipe(Effect.catch(() => Effect.void));
      return;
    }
    const failure = error instanceof Error ? error : new Error(sourceText("error.remote.fileTransferFailed"));
    yield* this.#bridge
      .send(
        peerId,
        "files",
        encodeTeamProtocolV2Frame({
          version: 2,
          type: "file-cancel",
          transferId,
          reason: failure.message.slice(0, 512),
        }),
      )
      .pipe(Effect.catch(() => Effect.void));
    yield* this.#cancelEffect(transferKey(peerId, transferId), failure);
  });

  readonly #sendWithResumeEffect = Effect.fn("TeamFileTransfer.sendWithResume")(function* (
    this: TeamWebRtcFileTransfer,
    transfer: OutgoingTransfer,
  ): Effect.fn.Return<void, RemoteWorkflowError> {
    while (Date.now() < transfer.lastProgressAt + this.#resumeMilliseconds) {
      if (transfer.cancelled) return yield* new RemoteWorkflowError({ cause: transfer.cancelled });
      yield* this.#waitUntilEffect(
        () => this.#connectedPeers.has(transfer.peerId),
        transfer.lastProgressAt + this.#resumeMilliseconds,
      );
      const generation = transfer.acknowledgementGeneration;
      transfer.awaitingOpenReply = true;
      const download =
        transfer.allowDownload &&
        (this.#retryDownloadsAfter.get(transfer.peerId) ?? 0) <= Date.now() &&
        this.#outgoing.size <= 2 &&
        this.#tcpMode === "offer" &&
        transfer.size >= 128 * 1024 &&
        generation === 0 &&
        this.#tcpNetwork.localAddress()
          ? new DownloadSockets(transfer.size, this.#tcpNetwork)
          : null;
      const attempt = yield* Effect.gen({ self: this }, function* () {
        const open = encodeTeamProtocolV2Frame(
          {
            version: 2,
            type: "file-open",
            transferId: transfer.transferId,
            name: transfer.name,
            size: transfer.size,
            mimeType: transfer.mimeType,
            sha256: transfer.sha256,
            ...(transfer.requestId === undefined ? {} : { requestId: transfer.requestId }),
          },
          transfer.requestId !== undefined,
        );
        const askTcp =
          requestsTcpUploads(this.#tcpMode) && transfer.size > 0 && this.#tcpNetwork.localAddress() !== null;
        transfer.tcpOffer = null;
        transfer.downloadAccepted = false;
        const ticket = download
          ? yield* remoteCall(() => download.offer(transfer.peerId, transfer.transferId)).pipe(
              Effect.catch(() => Effect.succeed(null)),
            )
          : null;
        yield* this.#bridge.send(
          transfer.peerId,
          "files",
          ticket ? withTcpUploadOffer(open, ticket) : askTcp ? withTcpUploadRequest(open) : open,
        );
        yield* this.#waitUntilEffect(
          () =>
            Boolean(transfer.cancelled) ||
            transfer.acknowledgementGeneration > generation ||
            !this.#connectedPeers.has(transfer.peerId),
          transfer.lastProgressAt + this.#resumeMilliseconds,
        );
        if (transfer.cancelled) return yield* new RemoteWorkflowError({ cause: transfer.cancelled });
        if (!this.#connectedPeers.has(transfer.peerId)) return false;
        const offer = transfer.tcpOffer ?? null;
        transfer.tcpOffer = null;
        if (download && ticket && transfer.downloadAccepted && transfer.acknowledged === 0) {
          yield* this.#sendOverTcpEffect(transfer, ticket, download);
        }
        download?.close();
        if (offer && transfer.acknowledged < transfer.size) yield* this.#sendOverTcpEffect(transfer, offer);
        if (transfer.cancelled) return yield* new RemoteWorkflowError({ cause: transfer.cancelled });
        if (!this.#connectedPeers.has(transfer.peerId)) return false;
        for (let start = transfer.acknowledged; start < transfer.size; start += FILE_PART_BYTES) {
          const part = yield* remoteCall(() => transfer.read(start, Math.min(transfer.size - start, FILE_PART_BYTES)));
          for (let index = 0; index < part.length; index += FILE_CHUNK_BYTES) {
            const chunk = yield* remoteDecode(() =>
              encodeTeamProtocolV2FileChunk({
                transferId: transfer.transferId,
                offset: start + index,
                bytes: part.subarray(index, index + FILE_CHUNK_BYTES),
              }),
            );
            yield* this.#bridge.send(
              transfer.peerId,
              "files",
              chunk.buffer instanceof ArrayBuffer ? chunk.buffer : new Uint8Array(chunk).buffer,
            );
          }
        }
        yield* this.#bridge.send(
          transfer.peerId,
          "files",
          encodeTeamProtocolV2Frame({ version: 2, type: "file-complete", transferId: transfer.transferId }),
        );
        yield* this.#waitUntilEffect(
          () =>
            Boolean(transfer.cancelled) ||
            transfer.acknowledged === transfer.size ||
            !this.#connectedPeers.has(transfer.peerId),
          transfer.lastProgressAt + this.#resumeMilliseconds,
        );
        if (transfer.cancelled) return yield* new RemoteWorkflowError({ cause: transfer.cancelled });
        return this.#connectedPeers.has(transfer.peerId);
      }).pipe(Effect.ensuring(Effect.sync(() => download?.close())), Effect.result);
      if (Result.isSuccess(attempt)) {
        if (attempt.success) return;
        continue;
      }
      if (Date.now() >= transfer.lastProgressAt + this.#resumeMilliseconds) break;
      yield* this.#waitUntilEffect(
        () => !this.#connectedPeers.has(transfer.peerId),
        Math.min(transfer.lastProgressAt + this.#resumeMilliseconds, Date.now() + 2_000),
      ).pipe(Effect.catch(() => Effect.void));
    }
    return yield* new RemoteWorkflowError({ cause: new Error(sourceText("error.remote.fileResumeFailed")) });
  });

  // Sender: try the tailnet TCP fast path; on any failure the caller resumes over WebRTC
  // from the last acknowledged byte.
  readonly #sendOverTcpEffect = Effect.fn("TeamFileTransfer.sendOverTcp")(function* (
    this: TeamWebRtcFileTransfer,
    transfer: OutgoingTransfer,
    offer: TcpUploadOffer,
    download?: DownloadSockets,
  ): Effect.fn.Return<void> {
    const startedAt = Date.now();
    const offset = transfer.acknowledged;
    const sent = yield* remoteCall(async () =>
      sendTcpUpload({
        accepted: await download?.accept(),
        track: (sockets) => {
          transfer.activeSockets = sockets;
        },
        offer,
        offset,
        size: transfer.size,
        read: transfer.read,
        cancelled: () =>
          Boolean(transfer.cancelled) ||
          this.#stopped ||
          !this.#connectedPeers.has(transfer.peerId) ||
          !this.#acceptPeer(transfer.peerId),
        acknowledged: () => transfer.reported,
      }),
    ).pipe(Effect.result);
    transfer.activeSockets = undefined;
    if (Result.isFailure(sent)) {
      if (download && !transfer.cancelled && this.#connectedPeers.has(transfer.peerId))
        this.#retryDownloadsAfter.set(transfer.peerId, Date.now() + 60_000);
      logger.warn(`The TCP transfer failed after ${Date.now() - startedAt} ms; continuing over WebRTC.`);
      return;
    }
    yield* this.#waitUntilEffect(
      () =>
        Boolean(transfer.cancelled) ||
        transfer.acknowledged === transfer.size ||
        !this.#connectedPeers.has(transfer.peerId),
      Math.min(transfer.lastProgressAt + this.#resumeMilliseconds, Date.now() + TCP_ACK_WAIT_MILLISECONDS),
    ).pipe(Effect.catch(() => Effect.void));
    logger.info(`Sent ${transfer.size - offset} bytes over TCP in ${Date.now() - startedAt} ms.`);
  });

  #waitUntilEffect(predicate: () => boolean, deadline: number): Effect.Effect<void, RemoteWorkflowError> {
    return Effect.callback((resume) => {
      if (this.#stopped) {
        resume(
          Effect.fail(new RemoteWorkflowError({ cause: new Error(sourceText("error.remote.fileTransportStopped")) })),
        );
        return;
      }
      if (predicate()) {
        resume(Effect.void);
        return;
      }
      let timer: ReturnType<typeof setTimeout>;
      const cleanup = () => {
        clearTimeout(timer);
        this.#stateWaiters.delete(check);
      };
      const check = () => {
        if (this.#stopped) {
          cleanup();
          resume(
            Effect.fail(new RemoteWorkflowError({ cause: new Error(sourceText("error.remote.fileTransportStopped")) })),
          );
          return;
        }
        if (!predicate()) return;
        cleanup();
        resume(Effect.void);
      };
      timer = setTimeout(
        () => {
          cleanup();
          resume(
            Effect.fail(new RemoteWorkflowError({ cause: new Error(sourceText("error.remote.fileTransferTimeout")) })),
          );
        },
        Math.max(1, deadline - Date.now()),
      );
      this.#stateWaiters.add(check);
      check();
      return Effect.sync(cleanup);
    });
  }

  #notifyStateChange(): void {
    for (const waiter of [...this.#stateWaiters]) waiter();
  }

  #scheduleExpiration(key: string): void {
    this.#clearExpiration(key);
    const timer = setTimeout(() => {
      this.#expirationTimers.delete(key);
      void Effect.runPromise(this.#owned(this.#frames.withPermit(this.#expire(key)))).catch(() => undefined);
    }, this.#resumeMilliseconds);
    timer.unref?.();
    this.#expirationTimers.set(key, timer);
  }

  #clearExpiration(key: string): void {
    const timer = this.#expirationTimers.get(key);
    if (timer) clearTimeout(timer);
    this.#expirationTimers.delete(key);
  }

  readonly #expire = Effect.fn("TeamFileTransfer.expire")(function* (
    this: TeamWebRtcFileTransfer,
    key: string,
  ): Effect.fn.Return<void, RemoteWorkflowError> {
    const error = new Error(sourceText("error.remote.fileResumeExpired"));
    this.#waitingOpens.delete(key);
    const session = this.#tcpSessions.get(key);
    if (session) this.#failTcpSession(session);
    const transfer = this.#incoming.get(key);
    if (transfer) {
      this.#incoming.delete(key);
      yield* remoteCall(() => transfer.file.close()).pipe(Effect.catch(() => Effect.void));
      yield* remoteCall(() => rm(transfer.path, { force: true }));
    }
    const completed = this.#completed.get(key);
    if (completed) {
      this.#completed.delete(key);
      yield* remoteCall(() => rm(completed.path, { force: true }));
    }
    const waiter = this.#waiters.get(key);
    if (waiter) {
      clearTimeout(waiter.timer);
      this.#waiters.delete(key);
      waiter.reject(error);
    }
    this.#admitWaitingOpensLater();
  });
}

function transferKey(peerId: string, transferId: string): string {
  return `${peerId}\0${transferId}`;
}

function fileTransferId(data: string | ArrayBuffer): string | null {
  try {
    return isString(data)
      ? decodeTeamProtocolV2FileControlFrame(data).transferId
      : decodeTeamProtocolV2FileChunk(data).transferId;
  } catch {
    return null;
  }
}
