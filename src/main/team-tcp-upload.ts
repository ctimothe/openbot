import { randomBytes } from "node:crypto";
import { connect, createServer, type Server, type Socket } from "node:net";
import { networkInterfaces } from "node:os";
import { type DynamicRecord, isDynamicRecord, isNumber, isString } from "@openbot/contracts/runtime-values";

// Fast path for client-to-host file uploads over a private tailnet (Tailscale, 100.64.0.0/10).
// WebRTC data channels stay the control path: the client asks for TCP in its file-open frame,
// the host answers in its first file-ack with a one-time token for a listener bound to its
// tailnet address, and the client streams the bytes over plain TCP inside the encrypted tailnet,
// split into up to MAX_STREAMS parallel connections so one stream's loss or delay spike does not
// stall the whole file.
// The host feeds the bytes through the same chunk checks and acknowledgements as WebRTC chunks,
// and any failure falls back to the WebRTC data channel from the last acknowledged byte.
// The same path works in the other direction (host-to-client downloads) when both sides run
// "both": the receiver always offers and the sender always asks.

export type TcpUploadMode = "offer" | "request" | "both" | "off";

export function offersTcpUploads(mode: TcpUploadMode): boolean {
  return mode === "offer" || mode === "both";
}

export function requestsTcpUploads(mode: TcpUploadMode): boolean {
  return mode === "request" || mode === "both";
}

export interface TcpUploadOffer {
  host: string;
  port: number;
  token: string;
  streams?: number;
}

const TOKEN_BYTES = 32;
const TOKEN_PATTERN = /^[A-Za-z0-9_-]{43}$/u;
const TOKEN_LIFETIME_MILLISECONDS = 60_000;
const HEADER_LIMIT_BYTES = 128;
// The sender gives up on TCP when no range wrote a byte and the receiver acknowledged nothing for
// this long. One range waiting for earlier ranges is normal and does not count as a stall.
const STALL_MILLISECONDS = 8_000;
const STALL_CHECK_MILLISECONDS = 500;
const HEADER_MILLISECONDS = 15_000;
// After the header the receiver keeps a paused range open while earlier ranges are fed.
export const RANGE_IDLE_MILLISECONDS = 60_000;
const LISTENER_IDLE_MILLISECONDS = 5 * 60_000;
const CONNECT_MILLISECONDS = 2_000;
const READ_BYTES = 256 * 1024;
export const MAX_STREAMS = 24;
const STREAM_MIN_BYTES = 144 * 1024;

export function tcpUploadsEnabled(environment: NodeJS.ProcessEnv = process.env): boolean {
  return environment.OPENBOT_LAG_TCP_UPLOAD !== "0";
}

export function isTailnetAddress(address: string): boolean {
  const ipv4 = address.startsWith("::ffff:") ? address.slice(7) : address;
  const parts = ipv4.split(".");
  if (parts.length !== 4 || parts.some((part) => !/^\d{1,3}$/u.test(part) || Number(part) > 255)) return false;
  const [first, second] = parts.map(Number);
  return first === 100 && second !== undefined && second >= 64 && second <= 127;
}

export function tailnetAddress(interfaces: ReturnType<typeof networkInterfaces> = networkInterfaces()): string | null {
  for (const addresses of Object.values(interfaces)) {
    for (const item of addresses ?? []) {
      if (item.family === "IPv4" && !item.internal && isTailnetAddress(item.address)) return item.address;
    }
  }
  return null;
}

// Where the fast path may run. Production uses the tailnet only; tests use loopback.
export interface TcpUploadNetwork {
  localAddress(): string | null;
  allows(address: string): boolean;
}

export const tailnetUploadNetwork: TcpUploadNetwork = {
  localAddress: () => tailnetAddress(),
  allows: isTailnetAddress,
};

export function parseTcpUploadOffer(
  value: unknown,
  network: TcpUploadNetwork = tailnetUploadNetwork,
): TcpUploadOffer | null {
  if (!isDynamicRecord(value)) return null;
  const { host, port, token } = value;
  if (!isString(host) || !network.allows(host)) return null;
  if (!isNumber(port) || !Number.isInteger(port) || port < 1 || port > 65_535) return null;
  if (!isString(token) || !TOKEN_PATTERN.test(token)) return null;
  return { host, port, token, ...(value.streams === MAX_STREAMS ? { streams: MAX_STREAMS } : {}) };
}

function jsonRecord(text: string): DynamicRecord | null {
  try {
    const parsed = JSON.parse(text);
    return isDynamicRecord(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

// The extra fields ride on standard control frames; peers without this fork ignore them.
export function requestsTcpUpload(fileOpen: string): boolean {
  return jsonRecord(fileOpen)?.tcpUpload === 1;
}

export function tcpUploadOfferOf(
  fileAck: string,
  network: TcpUploadNetwork = tailnetUploadNetwork,
): TcpUploadOffer | null {
  return parseTcpUploadOffer(jsonRecord(fileAck)?.tcp, network);
}

export function withTcpUploadRequest(fileOpen: string): string {
  const record = jsonRecord(fileOpen);
  return record ? JSON.stringify({ ...record, tcpUpload: 1 }) : fileOpen;
}

export function withTcpUploadOffer(fileAck: string, offer: TcpUploadOffer): string {
  const record = jsonRecord(fileAck);
  return record ? JSON.stringify({ ...record, tcp: offer }) : fileAck;
}

// Bytes the receiver holds across all TCP ranges, including ranges it has not fed in order yet.
// It rides on a file-ack so the sender can show live progress while parallel ranges arrive.
export function withTcpArrival(fileAck: string, arrived: number): string {
  const record = jsonRecord(fileAck);
  return record ? JSON.stringify({ ...record, tcpArrived: arrived }) : fileAck;
}

export function tcpArrivalOf(fileAck: string, size: number): number | null {
  const arrived = jsonRecord(fileAck)?.tcpArrived;
  return isNumber(arrived) && Number.isSafeInteger(arrived) && arrived >= 0 && arrived <= size ? arrived : null;
}

// Contiguous ranges that cover [offset, size): one per connection.
export function uploadRanges(offset: number, size: number, streams = 8): Array<{ start: number; end: number }> {
  const remaining = size - offset;
  if (remaining <= 0) return [];
  const count = Math.min(
    streams,
    Math.max(1, Math.ceil(remaining / (streams === MAX_STREAMS ? STREAM_MIN_BYTES : 512 * 1024))),
  );
  return Array.from({ length: count }, (_, index) => ({
    start: offset + Math.floor((remaining * index) / count),
    end: offset + Math.floor((remaining * (index + 1)) / count),
  }));
}

export interface TcpUploadConnection {
  peerId: string;
  transferId: string;
  start: number;
  end: number;
  socket: Socket;
  head: Buffer;
}

// Host side: one listener on the tailnet address, single-use tokens per transfer.
export class TcpUploadListener {
  readonly #onUpload: (connection: TcpUploadConnection) => void;
  readonly #network: TcpUploadNetwork;
  readonly #tokens = new Map<
    string,
    { peerId: string; transferId: string; uses: number; timer: ReturnType<typeof setTimeout> }
  >();
  #server: Server | null = null;
  #listening: Promise<{ host: string; port: number } | null> | null = null;
  #idleTimer: ReturnType<typeof setTimeout> | null = null;
  #closed = false;

  constructor(onUpload: (connection: TcpUploadConnection) => void, network: TcpUploadNetwork = tailnetUploadNetwork) {
    this.#onUpload = onUpload;
    this.#network = network;
  }

  async offer(peerId: string, transferId: string): Promise<TcpUploadOffer | null> {
    if (this.#closed) return null;
    const address = await this.#listen();
    if (!address || this.#closed) return null;
    const token = randomBytes(TOKEN_BYTES).toString("base64url");
    const timer = setTimeout(() => {
      this.#tokens.delete(token);
      this.#scheduleIdleClose();
    }, TOKEN_LIFETIME_MILLISECONDS);
    timer.unref?.();
    this.#tokens.set(token, { peerId, transferId, uses: 0, timer });
    this.#clearIdleClose();
    return { host: address.host, port: address.port, token, streams: MAX_STREAMS };
  }

  close(): void {
    this.#closed = true;
    this.#clearIdleClose();
    for (const { timer } of this.#tokens.values()) clearTimeout(timer);
    this.#tokens.clear();
    this.#server?.close();
    this.#server = null;
    this.#listening = null;
  }

  #listen(): Promise<{ host: string; port: number } | null> {
    if (this.#listening) return this.#listening;
    const host = this.#network.localAddress();
    if (!host) return Promise.resolve(null);
    const server = createServer({ pauseOnConnect: true }, (socket) => this.#accept(socket));
    this.#server = server;
    this.#listening = new Promise((resolve) => {
      server.once("error", () => {
        if (this.#server === server) {
          this.#server = null;
          this.#listening = null;
        }
        resolve(null);
      });
      server.listen({ host, port: 0, exclusive: true }, () => {
        const address = server.address();
        resolve(typeof address === "object" && address ? { host, port: address.port } : null);
      });
    });
    return this.#listening;
  }

  #accept(socket: Socket): void {
    if (this.#closed || !this.#network.allows(socket.remoteAddress ?? "")) {
      socket.destroy();
      return;
    }
    socket.setNoDelay(true);
    socket.setTimeout(HEADER_MILLISECONDS, () => socket.destroy());
    socket.on("error", () => socket.destroy());
    let header = Buffer.alloc(0);
    const onData = (piece: Buffer) => {
      header = Buffer.concat([header, piece]);
      const end = header.indexOf(0x0a);
      if (end < 0) {
        if (header.byteLength > HEADER_LIMIT_BYTES) socket.destroy();
        return;
      }
      socket.off("data", onData);
      socket.pause();
      const [token = "", startText = "", endText = ""] = header.subarray(0, end).toString("utf8").split(" ");
      const entry = TOKEN_PATTERN.test(token) ? this.#tokens.get(token) : undefined;
      const start = Number(startText);
      const stop = Number(endText);
      if (!entry || !Number.isSafeInteger(start) || !Number.isSafeInteger(stop) || start < 0 || stop <= start) {
        socket.destroy();
        return;
      }
      socket.setTimeout(RANGE_IDLE_MILLISECONDS);
      entry.uses += 1;
      if (entry.uses >= MAX_STREAMS) {
        clearTimeout(entry.timer);
        this.#tokens.delete(token);
        this.#scheduleIdleClose();
      }
      this.#onUpload({
        peerId: entry.peerId,
        transferId: entry.transferId,
        start,
        end: stop,
        socket,
        head: header.subarray(end + 1),
      });
    };
    socket.on("data", onData);
    socket.resume();
  }

  #scheduleIdleClose(): void {
    if (this.#tokens.size > 0 || this.#idleTimer || !this.#server) return;
    this.#idleTimer = setTimeout(() => {
      this.#idleTimer = null;
      if (this.#tokens.size > 0) return;
      this.#server?.close();
      this.#server = null;
      this.#listening = null;
    }, LISTENER_IDLE_MILLISECONDS);
    this.#idleTimer.unref?.();
  }

  #clearIdleClose(): void {
    if (this.#idleTimer) clearTimeout(this.#idleTimer);
    this.#idleTimer = null;
  }
}

// Client side: send [offset, size) over parallel connections and wait for every "ok" line,
// which the host writes only after that range passed its chunk checks.
export async function sendTcpUpload(input: {
  track: (sockets: Set<Socket>) => void;
  accepted?: Map<number, Socket> | undefined;
  offer: TcpUploadOffer;
  offset: number;
  size: number;
  read: (offset: number, length: number) => Promise<Uint8Array>;
  cancelled: () => boolean;
  // Grows whenever the receiver confirms bytes; any change counts as progress.
  acknowledged?: () => number;
}): Promise<void> {
  const sockets = new Set<Socket>();
  input.track(sockets);
  const failures: Error[] = [];
  const fail = (error: Error) => {
    failures.push(error);
    for (const socket of sockets) socket.destroy(error);
  };
  let activeAt = Date.now();
  let acknowledged = input.acknowledged?.() ?? 0;
  const touch = () => {
    activeAt = Date.now();
  };
  const watchdog = setInterval(() => {
    const current = input.acknowledged?.() ?? 0;
    if (current !== acknowledged) {
      acknowledged = current;
      touch();
    }
    if (Date.now() - activeAt >= STALL_MILLISECONDS) fail(new Error("TCP upload stalled."));
  }, STALL_CHECK_MILLISECONDS);
  watchdog.unref?.();
  try {
    await Promise.all(
      uploadRanges(input.offset, input.size, input.offer.streams).map((range) =>
        sendRange({ ...input, ...range, sockets, touch, acceptedSocket: input.accepted?.get(range.start) }).catch(
          (error: unknown) => {
            fail(error instanceof Error ? error : new Error(String(error)));
          },
        ),
      ),
    );
  } finally {
    clearInterval(watchdog);
  }
  const [failure] = failures;
  if (failure) throw failure;
}

function sendRange(input: {
  offer: TcpUploadOffer;
  start: number;
  end: number;
  read: (offset: number, length: number) => Promise<Uint8Array>;
  cancelled: () => boolean;
  sockets: Set<Socket>;
  touch: () => void;
  acceptedSocket: Socket | undefined;
}): Promise<void> {
  return new Promise((resolve, reject) => {
    let settled = false;
    let reply = "";
    const socket = input.acceptedSocket ?? connect({ host: input.offer.host, port: input.offer.port });
    input.sockets.add(socket);
    const finish = (error?: Error) => {
      if (settled) return;
      settled = true;
      clearTimeout(connectTimer);
      input.sockets.delete(socket);
      if (error) {
        socket.destroy();
        reject(error);
      } else {
        socket.end();
        resolve();
      }
    };
    const connectTimer = setTimeout(() => finish(new Error("TCP upload connect timed out.")), CONNECT_MILLISECONDS);
    socket.setNoDelay(true);
    socket.on("error", (error) => finish(error));
    socket.on("close", () => finish(new Error("TCP upload closed before the host confirmed it.")));
    socket.on("data", (piece: Buffer) => {
      input.touch();
      if (reply.length + piece.length > HEADER_LIMIT_BYTES) return finish(new Error("Invalid transfer reply."));
      reply += piece.toString("utf8");
      if (reply.includes("\n")) {
        if (reply.startsWith("ok\n")) finish();
        else finish(new Error("The host refused the TCP upload."));
      }
    });
    const startWriting = () => {
      clearTimeout(connectTimer);
      input.touch();
      void (async () => {
        if (!input.acceptedSocket) socket.write(`${input.offer.token} ${input.start} ${input.end}\n`);
        for (let offset = input.start; offset < input.end; ) {
          if (settled) return;
          if (input.cancelled()) throw new Error("TCP upload cancelled.");
          const length = Math.min(READ_BYTES, input.end - offset);
          const bytes = await input.read(offset, length);
          if (bytes.byteLength !== length) throw new Error("The upload source changed.");
          offset += length;
          input.touch();
          if (!socket.write(bytes, () => input.touch()))
            await new Promise<void>((done) => {
              const release = () => {
                socket.off("drain", release);
                socket.off("close", release);
                done();
              };
              socket.on("drain", release);
              socket.on("close", release);
            });
        }
      })().catch((error: unknown) => finish(error instanceof Error ? error : new Error(String(error))));
    };
    if (input.acceptedSocket) {
      socket.resume();
      startWriting();
    } else socket.once("connect", startWriting);
  });
}

// A download uses the same range writer, but only the desktop opens connections.
// Each ticket has a dedicated listener. Reject repeated or unexpected ranges.
export class DownloadSockets {
  readonly #listener: TcpUploadListener;
  readonly #sockets = new Map<number, Socket>();
  readonly #ranges: Map<number, number>;
  #ready: (() => void) | undefined;
  #closed = false;
  constructor(size: number, network: TcpUploadNetwork) {
    this.#ranges = new Map(uploadRanges(0, size, MAX_STREAMS).map(({ start, end }) => [start, end]));
    this.#listener = new TcpUploadListener(({ start, end, socket, head }) => {
      if (this.#closed || head.length || this.#ranges.get(start) !== end || this.#sockets.has(start)) {
        socket.destroy();
        return;
      }
      this.#sockets.set(start, socket);
      if (this.#sockets.size === this.#ranges.size) this.#ready?.();
    }, network);
  }
  offer(peerId: string, transferId: string) {
    return this.#listener.offer(peerId, transferId);
  }
  async accept(): Promise<Map<number, Socket>> {
    if (this.#sockets.size !== this.#ranges.size)
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, CONNECT_MILLISECONDS);
        this.#ready = () => {
          clearTimeout(timer);
          resolve();
        };
      });
    if (
      this.#closed ||
      this.#sockets.size !== this.#ranges.size ||
      [...this.#sockets.values()].some((s) => s.destroyed)
    )
      throw new Error("Incomplete download connections.");
    return this.#sockets;
  }
  close() {
    if (this.#closed) return;
    this.#closed = true;
    this.#ready?.();
    this.#listener.close();
    for (const socket of this.#sockets.values()) socket.destroy();
  }
}

export function connectDownload(
  offer: TcpUploadOffer,
  peerId: string,
  transferId: string,
  size: number,
  receive: (connection: TcpUploadConnection) => void,
) {
  for (const { start, end } of uploadRanges(0, size, offer.streams)) {
    const socket = connect({ host: offer.host, port: offer.port });
    socket.on("error", () => socket.destroy());
    socket.setNoDelay(true);
    const timer = setTimeout(() => socket.destroy(), CONNECT_MILLISECONDS);
    socket.once("close", () => clearTimeout(timer));
    socket.once("connect", () => {
      clearTimeout(timer);
      socket.setTimeout(RANGE_IDLE_MILLISECONDS, () => socket.destroy());
      socket.write(`${offer.token} ${start} ${end}\n`);
      receive({ peerId, transferId, start, end, socket, head: Buffer.alloc(0) });
    });
  }
}
