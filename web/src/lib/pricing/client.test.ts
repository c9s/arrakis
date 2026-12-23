import { afterEach, describe, expect, it } from "vitest";

import { PricingClient } from "./client";
import type { IndexPrice, RequestBody } from "./protocol";

type Sent = RequestBody & { id: number };

class FakeSocket {
  static all: FakeSocket[] = [];
  sent: Sent[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  onclose: ((e: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  constructor(readonly url: string) {
    FakeSocket.all.push(this);
  }
  send(text: string) {
    this.sent.push(JSON.parse(text) as Sent);
  }
  close() {}
  open() {
    this.onopen?.();
  }
  push(message: object) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
  drop() {
    this.onclose?.({ code: 1006, reason: "" });
  }
  answer() {
    for (const r of this.sent.splice(0)) {
      const reply =
        r.op === "topics"
          ? { type: "topics", topics: ["quote:binance:spot:BTCUSDT", "index:BTCUSDT", "index:ETHUSDT"] }
          : r.op === "subscribe"
            ? { type: "subscribed", topics: r.topics }
            : r.op === "ping"
              ? { type: "pong" }
              : undefined;
      if (reply) this.push({ ...reply, id: r.id });
    }
  }
}

function index(at: number, price: string): IndexPrice {
  return {
    type: "index",
    name: "BTCUSDT",
    quote: "USDT",
    at,
    median: price,
    index: price,
    converted: { TWD: String(Number(price) * 33) },
    sources: [
      { topic: "binance:spot:depth:BTCUSDT", price: String(Number(price) + 1), weight: "0.5", status: "included" },
      { topic: "max:spot:depth:BTCUSDT", price: null, weight: "0", status: "no_book" },
    ],
  };
}

function connected(keep?: (t: string) => boolean) {
  const client = new PricingClient("ws://test/ws", {
    WebSocket: FakeSocket as unknown as new (url: string) => WebSocket,
    schedule: (run) => run(),
    keep,
  });
  client.start();
  const ws = FakeSocket.all.at(-1)!;
  ws.open();
  return { client, ws };
}

afterEach(() => {
  FakeSocket.all = [];
});

describe("PricingClient", () => {
  it("applies a snapshot then updates in order, and records history per second", () => {
    const { client, ws } = connected();
    client.retain(["index:BTCUSDT"]);
    expect(ws.sent.some((r) => r.op === "subscribe" && r.topics[0] === "index:BTCUSDT")).toBe(true);
    ws.answer();
    // Updates before the snapshot are ignored.
    ws.push({ type: "update", topic: "index:BTCUSDT", seq: 4, value: index(1_000, "100") });
    expect(client.state("index:BTCUSDT")!.value).toBeNull();
    ws.push({ type: "snapshot", topic: "index:BTCUSDT", seq: 5, value: index(1_000, "100") });
    ws.push({ type: "update", topic: "index:BTCUSDT", seq: 6, value: index(1_500, "101") });
    ws.push({ type: "update", topic: "index:BTCUSDT", seq: 7, value: index(2_100, "102") });
    const s = client.state("index:BTCUSDT")!;
    expect(s.status).toBe("live");
    expect(s.seq).toBe(7);
    expect(s.history.get("index")).toEqual({ t: [1, 2], v: [101, 102] });
    expect(s.history.get("fx:TWD")!.v.at(-1)).toBe(102 * 33);
    // +1 from the index, in bps; a source with no book has no deviation and weight 0.
    expect(s.history.get("dev:binance:spot:depth:BTCUSDT")!.v.at(-1)).toBeCloseTo((1 / 102) * 10_000);
    expect(s.history.get("dev:max:spot:depth:BTCUSDT")).toBeUndefined();
    expect(s.history.get("w:max:spot:depth:BTCUSDT")!.v.at(-1)).toBe(0);
  });

  it("resubscribes on a gap, and counts a jumped snapshot as a resync", () => {
    const { client, ws } = connected();
    client.retain(["index:BTCUSDT"]);
    ws.answer();
    ws.push({ type: "snapshot", topic: "index:BTCUSDT", seq: 1, value: index(1_000, "100") });
    ws.push({ type: "update", topic: "index:BTCUSDT", seq: 3, value: index(2_000, "101") });
    const s = client.state("index:BTCUSDT")!;
    expect(s.gaps).toBe(1);
    expect(s.value).toEqual(index(1_000, "100"));
    expect(ws.sent.filter((r) => r.op === "subscribe")).toHaveLength(1);
    ws.answer();
    // Asked for: not a resync.
    ws.push({ type: "snapshot", topic: "index:BTCUSDT", seq: 9, value: index(3_000, "103") });
    expect(s.resyncs).toBe(0);
    expect(s.seq).toBe(9);
    // The server starting it again because we fell behind: a resync.
    ws.push({ type: "snapshot", topic: "index:BTCUSDT", seq: 20, value: index(4_000, "104") });
    expect(s.resyncs).toBe(1);
    expect(s.gaps).toBe(1);
  });

  it("waits for snapshots again after a reconnect", () => {
    const { client, ws } = connected();
    client.retain(["index:BTCUSDT"]);
    ws.answer();
    ws.push({ type: "snapshot", topic: "index:BTCUSDT", seq: 1, value: index(1_000, "100") });
    ws.drop();
    expect(client.state("index:BTCUSDT")!.status).toBe("pending");
    expect(client.status).toBe("reconnecting");
  });

  it("keeps the topics `keep` picks once the list is known, and lets others go", async () => {
    const { client, ws } = connected((t) => t.startsWith("index:"));
    ws.answer(); // topics, ping
    await Promise.resolve();
    expect(client.topics).toEqual(["index:BTCUSDT", "index:ETHUSDT", "quote:binance:spot:BTCUSDT"]);
    expect(client.state("index:ETHUSDT")).toBeDefined();
    const release = client.retain(["index:BTCUSDT", "quote:binance:spot:BTCUSDT"]);
    release();
    expect(client.state("index:BTCUSDT")).toBeDefined();
    expect(client.state("quote:binance:spot:BTCUSDT")).toBeUndefined();
    expect(ws.sent.some((r) => r.op === "unsubscribe" && r.topics.join() === "quote:binance:spot:BTCUSDT")).toBe(true);
  });

  it("marks a refused topic", () => {
    const { client, ws } = connected();
    client.retain(["index:NOPE"]);
    const sub = ws.sent.find((r) => r.op === "subscribe")!;
    ws.sent = [];
    ws.push({ type: "error", id: sub.id, code: "not_found", message: "unknown topic" });
    return Promise.resolve().then(() => {
      expect(client.state("index:NOPE")!.status).toBe("error");
    });
  });
});
