import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { MarketDataClient } from "./client";
import type { Request } from "./protocol";

/** Just enough of a WebSocket: records what is sent, lets the test play the server. */
class FakeSocket {
  static all: FakeSocket[] = [];
  sent: Request[] = [];
  closed?: { code?: number; reason?: string };
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  onclose: ((e: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;

  constructor(readonly url: string) {
    FakeSocket.all.push(this);
  }
  send(text: string) {
    this.sent.push(JSON.parse(text) as Request);
  }
  close(code?: number, reason?: string) {
    this.closed = { code, reason };
  }
  // --- server side ---
  open() {
    this.onopen?.();
  }
  push(message: object) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
  drop(code = 1006, reason = "") {
    this.onclose?.({ code, reason });
  }
  /** Answers every request so far that has no answer yet. */
  answer(reply: (r: Request) => object | undefined) {
    for (const r of this.sent.splice(0)) {
      const m = reply(r);
      if (m) this.push({ ...m, id: r.id });
    }
  }
}

const BOOK = "binance:spot:depth:BTCUSDT";
const KLINE = "binance:spot:kline:BTCUSDT:1m";

function serve(r: Request): object | undefined {
  switch (r.op) {
    case "topics":
      return { type: "topics", topics: [KLINE, BOOK] };
    case "subscribe":
      return { type: "subscribed", topics: r.topics };
    case "unsubscribe":
      return { type: "unsubscribed", topics: r.topics };
    case "ping":
      return { type: "pong" };
    default:
      return undefined;
  }
}

const levels = (bids: [string, string][], asks: [string, string][], update_id: number) => ({ bids, asks, update_id, event_time: 1 });

function connected() {
  const client = new MarketDataClient("ws://test/ws", {
    WebSocket: FakeSocket as unknown as new (url: string) => WebSocket,
    schedule: (run) => run(),
  });
  client.start();
  const ws = FakeSocket.all.at(-1)!;
  ws.open();
  return { client, ws };
}

beforeEach(() => {
  vi.useFakeTimers();
  FakeSocket.all = [];
});
afterEach(() => {
  vi.useRealTimers();
});

describe("MarketDataClient", () => {
  it("asks for topics on connect and subscribes retained topics, one request each", async () => {
    const { client, ws } = connected();
    client.retain([BOOK, KLINE]);
    expect(ws.sent.map((r) => r.op)).toEqual(["topics", "ping", "subscribe", "subscribe"]);
    expect(ws.sent.find((r) => r.op === "subscribe" && r.topics[0] === KLINE)).toMatchObject({ kline_history: 500 });
    ws.answer(serve);
    await vi.runOnlyPendingTimersAsync();
    expect(client.status).toBe("open");
    expect(client.topics).toEqual([BOOK, KLINE]);
    expect(client.rtt).toBeTypeOf("number");
    expect(client.events.map((e) => e.kind)).toContain("subscribed");
  });

  it("applies a snapshot and following deltas", () => {
    const { client, ws } = connected();
    client.retain([BOOK]);
    ws.push({ type: "book_snapshot", topic: BOOK, seq: 10, ...levels([["100", "1"]], [["101", "1"]], 5) });
    ws.push({ type: "book_delta", topic: BOOK, seq: 11, ...levels([["100.5", "2"]], [], 6) });
    const s = client.state(BOOK)!;
    expect(s.status).toBe("live");
    expect(s.seq).toBe(11);
    expect(s.book!.bestBid()?.price).toBe("100.5");
    expect(s.book!.updateId).toBe(6);
  });

  it("ignores updates before the snapshot, resubscribes on a gap", () => {
    const { client, ws } = connected();
    client.retain([BOOK]);
    ws.sent = [];
    ws.push({ type: "book_delta", topic: BOOK, seq: 3, ...levels([["1", "1"]], [], 1) });
    expect(client.state(BOOK)!.book!.size.bids).toBe(0);
    ws.push({ type: "book_snapshot", topic: BOOK, seq: 10, ...levels([["100", "1"]], [["101", "1"]], 5) });
    ws.push({ type: "book_delta", topic: BOOK, seq: 12, ...levels([["99", "1"]], [], 7) });
    const s = client.state(BOOK)!;
    expect(s.gaps).toBe(1);
    expect(s.book!.size.bids).toBe(1);
    expect(ws.sent).toEqual([expect.objectContaining({ op: "subscribe", topics: [BOOK] })]);
  });

  it("counts a server resync (seq jump with a snapshot) and recovers from stale", () => {
    const { client, ws } = connected();
    client.retain([BOOK]);
    ws.push({ type: "book_snapshot", topic: BOOK, seq: 1, ...levels([["100", "1"]], [["101", "1"]], 1) });
    ws.push({ type: "book_snapshot", topic: BOOK, seq: 40, ...levels([["100", "1"]], [["101", "1"]], 2) });
    expect(client.state(BOOK)!.resyncs).toBe(1);
    ws.push({ type: "book_stale", topic: BOOK, seq: 41 });
    expect(client.state(BOOK)!.status).toBe("stale");
    expect(client.state(BOOK)!.book!.mid()).toBeUndefined();
    ws.push({ type: "book_snapshot", topic: BOOK, seq: 42, ...levels([["100", "1"]], [["101", "1"]], 3) });
    expect(client.state(BOOK)!.status).toBe("live");
    expect(client.state(BOOK)!.resyncs).toBe(1);
    expect(client.events.map((e) => e.kind)).toEqual(expect.arrayContaining(["resync", "stale", "recovered"]));
  });

  it("keeps klines: snapshot, forming update, next kline", () => {
    const { client, ws } = connected();
    client.retain([KLINE]);
    const k = (start: number, close: string, closed: boolean) => ({
      start_time: start, end_time: start + 59_999, open: "1", high: close, low: "1", close, volume: "1", quote_volume: "1", trade_count: 1, closed,
    });
    ws.push({ type: "kline_snapshot", topic: KLINE, seq: 5, klines: [k(0, "1", true), k(60_000, "2", false)] });
    ws.push({ type: "kline", topic: KLINE, seq: 6, kline: k(60_000, "2.5", true) });
    ws.push({ type: "kline", topic: KLINE, seq: 7, kline: k(120_000, "3", false) });
    expect(client.state(KLINE)!.klines!.list.map((x) => x.close)).toEqual(["1", "2.5", "3"]);
  });

  it("keeps trades and the last ticker", () => {
    const TRADE = "binance:spot:trade:BTCUSDT";
    const TICKER = "binance:spot:ticker:BTCUSDT";
    const { client, ws } = connected();
    client.retain([TRADE, TICKER]);
    const t = (id: number, side: "buy" | "sell") => ({ id: String(id), price: "100", quantity: "1", side, time: id });
    const tk = (last: string, at: number) => ({
      open: "100", high: "110", low: "90", last, volume: "5", quote_volume: "500", trade_count: 3, window_start: 0, event_time: at,
    });
    ws.push({ type: "trade_snapshot", topic: TRADE, seq: 3, trades: [t(1, "buy"), t(2, "sell")] });
    ws.push({ type: "trade", topic: TRADE, seq: 4, trade: t(3, "buy") });
    expect(client.state(TRADE)!.trades!.recent(5).map((x) => x.id)).toEqual(["3", "2", "1"]);

    expect(client.state(TICKER)!.ticker).toBeNull();
    ws.push({ type: "ticker_snapshot", topic: TICKER, seq: 0, ticker: null });
    expect(client.state(TICKER)!.status).toBe("live");
    ws.push({ type: "ticker", topic: TICKER, seq: 1, ticker: tk("105", 1) });
    ws.push({ type: "ticker", topic: TICKER, seq: 2, ticker: tk("106", 2) });
    expect(client.state(TICKER)!.ticker?.last).toBe("106");
    ws.push({ type: "trade", topic: TRADE, seq: 6, trade: t(5, "sell") });
    expect(client.state(TRADE)!.gaps).toBe(1);
  });

  it("marks a refused topic as an error without touching the others", () => {
    const { client, ws } = connected();
    client.retain([BOOK, KLINE]);
    ws.answer((r) =>
      r.op === "subscribe" && r.topics[0] === BOOK ? { type: "error", code: "not_found", message: "no such topic" } : serve(r),
    );
    return vi.runOnlyPendingTimersAsync().then(() => {
      expect(client.state(BOOK)!.status).toBe("error");
      expect(client.state(BOOK)!.error).toBe("not_found: no such topic");
      expect(client.state(KLINE)!.status).toBe("pending");
    });
  });

  it("unsubscribes when the last holder lets go", () => {
    const { client, ws } = connected();
    const a = client.retain([BOOK]);
    const b = client.retain([BOOK]);
    ws.sent = [];
    a();
    expect(ws.sent).toEqual([]);
    b();
    b();
    expect(ws.sent).toEqual([expect.objectContaining({ op: "unsubscribe", topics: [BOOK] })]);
    expect(client.state(BOOK)).toBeUndefined();
  });

  it("reconnects after a drop and resubscribes from a snapshot", async () => {
    const { client, ws } = connected();
    client.retain([BOOK]);
    ws.push({ type: "book_snapshot", topic: BOOK, seq: 1, ...levels([["100", "1"]], [["101", "1"]], 1) });
    ws.drop(1001, "server shutting down");
    expect(client.status).toBe("reconnecting");
    expect(client.state(BOOK)!.status).toBe("pending");
    expect(client.events[0]).toMatchObject({ kind: "closed", text: "1001 server shutting down" });
    await vi.advanceTimersByTimeAsync(1000);
    const next = FakeSocket.all.at(-1)!;
    expect(next).not.toBe(ws);
    next.open();
    expect(next.sent.filter((r) => r.op === "subscribe")).toEqual([expect.objectContaining({ topics: [BOOK] })]);
    next.push({ type: "book_snapshot", topic: BOOK, seq: 0, ...levels([["99", "1"]], [["100", "1"]], 1) });
    expect(client.state(BOOK)!.status).toBe("live");
    expect(client.state(BOOK)!.resyncs).toBe(0);
    client.stop();
    expect(next.closed?.code).toBe(1000);
  });

  it("tells every listener even when one throws, and still reports the error", () => {
    const { client, ws } = connected();
    const failure = new Error("listener failed");
    let heard = 0;
    const unlisten = client.listen(() => {
      throw failure;
    });
    client.listen(() => heard++);
    const reported: unknown[] = [];
    const queue = vi.spyOn(globalThis, "queueMicrotask").mockImplementation((run) => {
      try {
        run();
      } catch (e) {
        reported.push(e);
      }
    });
    client.retain([BOOK]);
    ws.push({ type: "book_snapshot", topic: BOOK, seq: 1, ...levels([["100", "1"]], [["101", "1"]], 1) });
    expect(heard).toBe(1);
    expect(reported).toContain(failure);
    queue.mockRestore();
    unlisten();
    client.stop();
  });
});

