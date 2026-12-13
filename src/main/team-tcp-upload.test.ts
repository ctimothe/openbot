import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { decodeTeamProtocolV2FileControlFrame, encodeTeamProtocolV2Frame } from "@openbot/contracts/team-protocol/v2";
import { Effect } from "effect";
import { afterEach, describe, expect, it } from "vitest";
import {
  isTailnetAddress,
  parseTcpUploadOffer,
  requestsTcpUpload,
  type TcpUploadMode,
  type TcpUploadNetwork,
  tcpUploadOfferOf,
  uploadRanges,
  withTcpUploadOffer,
  withTcpUploadRequest,
} from "./team-tcp-upload";
import type { TeamWebRtcBridge, TeamWebRtcChannel } from "./team-webrtc-bridge";
import { TeamWebRtcFileTransfer } from "./team-webrtc-file-transfer";

const TOKEN = "A".repeat(43);

describe("tcp upload helpers", () => {
  it("accepts only tailnet addresses", () => {
    expect(isTailnetAddress("100.106.80.65")).toBe(true);
    expect(isTailnetAddress("::ffff:100.64.0.1")).toBe(true);
    expect(isTailnetAddress("100.128.0.1")).toBe(false);
    expect(isTailnetAddress("10.0.0.1")).toBe(false);
    expect(isTailnetAddress("100.64.0.256")).toBe(false);
  });

  it("splits the remaining bytes into contiguous ranges", () => {
    expect(uploadRanges(0, 100)).toEqual([{ start: 0, end: 100 }]);
    expect(uploadRanges(100, 100)).toEqual([]);
    const ranges = uploadRanges(1000, 3_803_412);
    expect(ranges).toHaveLength(8);
    expect(ranges[0]?.start).toBe(1000);
    expect(ranges.at(-1)?.end).toBe(3_803_412);
    for (let index = 1; index < ranges.length; index += 1) expect(ranges[index]?.start).toBe(ranges[index - 1]?.end);
  });

  it("parses only well-formed offers", () => {
    expect(parseTcpUploadOffer({ host: "100.106.80.65", port: 4100, token: TOKEN })).toEqual({
      host: "100.106.80.65",
      port: 4100,
      token: TOKEN,
    });
    expect(parseTcpUploadOffer({ host: "203.0.113.5", port: 4100, token: TOKEN })).toBeNull();
    expect(parseTcpUploadOffer({ host: "100.106.80.65", port: 0, token: TOKEN })).toBeNull();
    expect(parseTcpUploadOffer({ host: "100.106.80.65", port: 4100, token: "short" })).toBeNull();
    expect(parseTcpUploadOffer("nope")).toBeNull();
  });

  it("keeps extended control frames readable by standard peers", () => {
    const open = encodeTeamProtocolV2Frame({
      version: 2,
      type: "file-open",
      transferId: "t1",
      name: "a.png",
      size: 10,
      mimeType: "image/png",
      sha256: "0".repeat(64),
    });
    const extended = withTcpUploadOffer(open, { host: "100.106.80.65", port: 4100, token: TOKEN, streams: 24 });
    expect(decodeTeamProtocolV2FileControlFrame(extended)).toEqual(decodeTeamProtocolV2FileControlFrame(open));
    expect(uploadRanges(0, 3800986, tcpUploadOfferOf(extended)?.streams)).toHaveLength(24);
    const asked = withTcpUploadRequest(open);
    expect(requestsTcpUpload(open)).toBe(false);
    expect(requestsTcpUpload(asked)).toBe(true);
    expect(decodeTeamProtocolV2FileControlFrame(asked)).toEqual(decodeTeamProtocolV2FileControlFrame(open));

    const ack = encodeTeamProtocolV2Frame({ version: 2, type: "file-ack", transferId: "t1", receivedThrough: 0 });
    const offered = withTcpUploadOffer(ack, { host: "100.106.80.65", port: 4100, token: TOKEN });
    expect(tcpUploadOfferOf(ack)).toBeNull();
    expect(tcpUploadOfferOf(offered)?.port).toBe(4100);
    expect(decodeTeamProtocolV2FileControlFrame(offered)).toEqual(decodeTeamProtocolV2FileControlFrame(ack));
  });
});

// Two file transfers joined by an in-memory "files" channel; the TCP fast path runs over loopback.
type BridgeEvents = TeamWebRtcBridge extends EventEmitter<infer Events> ? Events : never;

class FakeBridge extends EventEmitter<BridgeEvents> {
  peer: FakeBridge | null = null;
  binaryFrames = 0;
  readonly send = (peerId: string, channel: TeamWebRtcChannel, data: string | ArrayBuffer) =>
    Effect.sync(() => {
      if (typeof data !== "string") this.binaryFrames += 1;
      const target = this.peer;
      setTimeout(() => target?.emit("data", peerId, channel, data), 1);
    });
  readonly disconnectPeer = () => Effect.void;
}

const loopback = (allowRemote = true): TcpUploadNetwork => ({
  localAddress: () => "127.0.0.1",
  allows: (address) => allowRemote && (address === "127.0.0.1" || address === "::ffff:127.0.0.1"),
});

const directories: string[] = [];
afterEach(async () => {
  await Promise.all(directories.splice(0).map((directory) => rm(directory, { recursive: true, force: true })));
});

async function upload(options: {
  hostNetwork: TcpUploadNetwork;
  clientMode: TcpUploadMode;
  hostMode?: TcpUploadMode;
  download?: boolean;
  size?: number;
  repeat?: boolean;
}) {
  const directory = await mkdtemp(join(tmpdir(), "tcp-upload-"));
  directories.push(directory);
  const hostBridge = new FakeBridge();
  const clientBridge = new FakeBridge();
  hostBridge.peer = clientBridge;
  clientBridge.peer = hostBridge;
  const host = new TeamWebRtcFileTransfer(
    hostBridge,
    join(directory, "host"),
    undefined,
    undefined,
    options.hostMode ?? "offer",
    options.hostNetwork,
  );
  const client = new TeamWebRtcFileTransfer(
    clientBridge,
    join(directory, "client"),
    undefined,
    undefined,
    options.clientMode,
    loopback(),
  );
  host.setPeerAuthenticated("peer", true);
  client.setPeerAuthenticated("peer", true);
  const bytes = new Uint8Array(options.size ?? 3 * 1024 * 1024 + 12_345);
  for (let index = 0; index < bytes.length; index += 1) bytes[index] = (index * 31) % 251;
  const [receiver, senderBridge] = options.download ? [client, hostBridge] : [host, clientBridge];
  const sent: number[] = [];
  const received: number[] = [];
  const watch = receiver.watchIncoming("peer", bytes.byteLength, (value) => received.push(value));
  try {
    const transferId = options.download
      ? (
          await Effect.runPromise(
            host.sendStream("peer", {
              allowDownload: options.clientMode === "request",
              name: "video.mp4",
              mimeType: "video/mp4",
              body: [bytes],
              expectedSize: bytes.length,
            }),
          )
        ).transferId
      : await Effect.runPromise(
          client.send("peer", {
            name: "photo.png",
            mimeType: "image/png",
            bytes,
            onProgress: (value) => sent.push(value),
          }),
        );
    const file = await Effect.runPromise(receiver.receive("peer", transferId, 10_000));
    watch.end(transferId);
    const stored = await readFile(file.path);
    if (options.repeat) {
      const again = await Effect.runPromise(
        host.sendStream("peer", { allowDownload: true, name: "second.mp4", mimeType: "video/mp4", body: [bytes] }),
      );
      await Effect.runPromise(client.receive("peer", again.transferId, 10000));
    }
    return {
      matches: createHash("sha256").update(stored).digest("hex") === createHash("sha256").update(bytes).digest("hex"),
      clientBinaryFrames: clientBridge.binaryFrames,
      senderBinaryFrames: senderBridge.binaryFrames,
      sent,
      received,
    };
  } finally {
    await Effect.runPromise(client.stop());
    await Effect.runPromise(host.stop());
  }
}

describe("tcp upload fast path", () => {
  it("moves the file bytes over TCP and keeps the WebRTC handshake", async () => {
    const result = await upload({ hostNetwork: loopback(), clientMode: "request" });
    expect(result.matches).toBe(true);
    expect(result.clientBinaryFrames).toBe(0);
  });

  it("falls back to WebRTC chunks when the host refuses the TCP connection", async () => {
    const result = await upload({ hostNetwork: loopback(false), clientMode: "request" });
    expect(result.matches).toBe(true);
    expect(result.clientBinaryFrames).toBeGreaterThan(0);
  });

  it("finishes over WebRTC when only some TCP streams get through", async () => {
    let accepted = 0;
    const flaky: TcpUploadNetwork = {
      localAddress: () => "127.0.0.1",
      allows: () => {
        accepted += 1;
        return accepted <= 3;
      },
    };
    const result = await upload({ hostNetwork: flaky, clientMode: "request" });
    expect(result.matches).toBe(true);
    expect(result.clientBinaryFrames).toBeGreaterThan(0);
  });

  it("stays on WebRTC when the client does not ask", async () => {
    const result = await upload({ hostNetwork: loopback(), clientMode: "off" });
    expect(result.matches).toBe(true);
    expect(result.clientBinaryFrames).toBeGreaterThan(0);
  });

  it("reports rising progress on both sides, several steps per file", async () => {
    const result = await upload({ hostNetwork: loopback(), clientMode: "request" });
    expect(result.matches).toBe(true);
    const size = 3 * 1024 * 1024 + 12_345;
    for (const values of [result.sent, result.received]) {
      expect(values.at(-1)).toBe(size);
      expect(values.every((value, index) => index === 0 || value > (values[index - 1] ?? 0))).toBe(true);
    }
    expect(result.sent.length).toBeGreaterThanOrEqual(4);
  });

  it("does not give up on a range that waits behind earlier ranges", async () => {
    const result = await upload({ hostNetwork: loopback(), clientMode: "request", size: 24 * 1024 * 1024 });
    expect(result.matches).toBe(true);
    expect(result.clientBinaryFrames).toBe(0);
  }, 25_000);
});

describe("tailnet media downloads", () => {
  it("streams a host response without binary WebRTC frames and reports progress", async () => {
    const result = await upload({ hostNetwork: loopback(), clientMode: "request", download: true });
    expect(result.matches).toBe(true);
    expect(result.senderBinaryFrames).toBe(0);
    expect(result.received.at(-1)).toBe(3 * 1024 * 1024 + 12_345);
  });
  it("skips a second direct attempt after a network failure", async () => {
    let rejected = 0;
    await upload({
      hostNetwork: {
        ...loopback(),
        allows: () => {
          rejected++;
          return false;
        },
      },
      clientMode: "request",
      download: true,
      repeat: true,
    });
    expect(rejected).toBe(uploadRanges(0, 3 * 1024 * 1024 + 12345, 24).length);
  }, 10000);
  it("falls back after partial connection setup", async () => {
    let count = 0;
    const result = await upload({
      hostNetwork: { ...loopback(), allows: () => ++count < 4 },
      clientMode: "request",
      download: true,
    });
    expect(result.matches).toBe(true);
    expect(result.senderBinaryFrames).toBeGreaterThan(0);
  });
  it.each(["off", "request"] as const)("falls back for %s when direct connections fail", async (clientMode) => {
    const result = await upload({ hostNetwork: loopback(false), clientMode, download: true });
    expect(result.matches).toBe(true);
    expect(result.senderBinaryFrames).toBeGreaterThan(0);
  });
});
