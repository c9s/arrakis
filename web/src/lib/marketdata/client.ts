import { OrderBook } from "./book";
import { KLineSeries } from "./klines";
import { TradeTape } from "./trades";
import {
  isUpdate,
  parseTopic,
  type Reply,
  type RequestBody,
  type ServerMessage,
  type Ticker,
  type TopicInfo,
  type Update,
} from "./protocol";

export type ConnectionStatus = "idle" | "connecting" | "open" | "reconnecting" | "closed";

/** pending: subscribed, no snapshot yet; stale: the source lost sync; error: refused. */
export type TopicStatus = "pending" | "live" | "stale" | "error";

export type EventKind = "connected" | "closed" | "subscribed" | "resync" | "recovered" | "stale" | "gap" | "error";

export interface ClientEvent {
  at: number;
  kind: EventKind;
  text: string;
  topic?: string;
}

/** What one subscribed topic holds, mutated in place; `version` changes with it. */
export class TopicState {
  readonly info: TopicInfo | null;
  readonly book?: OrderBook;
  readonly klines?: KLineSeries;
  readonly trades?: TradeTape;
  /** Ticker topics: the last ticker, null until the exchange has sent one. */
  ticker?: Ticker | null;

  version = 0;
  status: TopicStatus = "pending";
  error?: string;
  /** Last `seq` applied; -1 before the first snapshot. */
  seq = -1;
  /** Updates are ignored until the snapshot that (re)starts the topic. */
  awaitingSnapshot = true;
  messages = 0;
  /** Messages in the last full second. */
  rate = 0;
  /** Snapshots the server sent because we fell behind (its `seq` jumped). */
  resyncs = 0;
  /** Gaps we saw ourselves and resubscribed for (should stay 0). */
  gaps = 0;
  lastAt?: number;
  windowCount = 0;

  constructor(readonly key: string) {
    this.info = parseTopic(key);
    if (this.info?.channel === "depth") this.book = new OrderBook();
    if (this.info?.channel === "kline") this.klines = new KLineSeries();
    if (this.info?.channel === "trade") this.trades = new TradeTape();
    if (this.info?.channel === "ticker") this.ticker = null;
  }
}

export interface ClientOptions {
  /** Closed klines sent with each kline topic's snapshot. */
  klineHistory?: number;
  /** For tests: a WebSocket-compatible constructor. */
  WebSocket?: new (url: string) => WebSocket;
  now?: () => number;
  /** Runs listener notifications; batched to one per animation frame by default. */
  schedule?: (run: () => void) => void;
  pingEvery?: number;
  requestTimeout?: number;
  maxEvents?: number;
}

interface Pending {
  resolve: (reply: Reply) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

/**
 * One WebSocket to the market data service, shared by every dashboard.
 *
 * Components `retain` the topics they show; the client subscribes while
 * anyone holds a topic, resubscribes after a reconnect (each topic starts
 * again from a snapshot) and unsubscribes when the last holder lets go.
 * Updates are applied to per-topic state as they arrive; listeners hear
 * about it at most once per animation frame.
 */
export class MarketDataClient {
  status: ConnectionStatus = "idle";
  /** Round trip of the last `ping` request, ms. */
  rtt?: number;
  /** Topics the server publishes, from the `topics` request on each connect. */
  topics: string[] | null = null;
  /** Newest first. */
  events: ClientEvent[] = [];
  /** Changes with status, rtt, topics and events. */
  metaVersion = 0;
  connectedAt?: number;

  private readonly opts: Required<Omit<ClientOptions, "WebSocket">> & { WebSocket?: ClientOptions["WebSocket"] };
  private ws: WebSocket | null = null;
  private running = false;
  private attempt = 0;
  private reconnectTimer?: ReturnType<typeof setTimeout>;
  private pingTimer?: ReturnType<typeof setInterval>;
  private rateTimer?: ReturnType<typeof setInterval>;
  private nextId = 1;
  private versions = 0;
  private readonly pending = new Map<number, Pending>();
  private readonly wanted = new Map<string, number>();
  private readonly states = new Map<string, TopicState>();
  private readonly listeners = new Set<() => void>();
  private notifyQueued = false;
  private resolvedUrl = "";

  constructor(
    private readonly url: string | (() => string),
    options: ClientOptions = {},
  ) {
    this.opts = {
      klineHistory: options.klineHistory ?? 500,
      WebSocket: options.WebSocket,
      now: options.now ?? Date.now,
      schedule: options.schedule ?? defaultSchedule,
      pingEvery: options.pingEvery ?? 15_000,
      requestTimeout: options.requestTimeout ?? 10_000,
      maxEvents: options.maxEvents ?? 200,
    };
  }

  get endpoint(): string {
    return this.resolvedUrl;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.attempt = 0;
    this.resolvedUrl = typeof this.url === "function" ? this.url() : this.url;
    this.connect();
    this.rateTimer = setInterval(() => this.tickRates(), 1000);
  }

  stop(): void {
    if (!this.running) return;
    this.running = false;
    clearTimeout(this.reconnectTimer);
    clearInterval(this.pingTimer);
    clearInterval(this.rateTimer);
    const ws = this.ws;
    this.ws = null;
    ws?.close(1000, "client stopped");
    this.rejectPending("client stopped");
    this.status = "closed";
    this.touchMeta();
  }

  // --- subscriptions -------------------------------------------------------

  /** Holds `topics` until the returned function is called. */
  retain(topics: readonly string[]): () => void {
    const added: string[] = [];
    for (const topic of new Set(topics)) {
      const count = this.wanted.get(topic) ?? 0;
      this.wanted.set(topic, count + 1);
      if (count === 0) {
        this.states.set(topic, new TopicState(topic));
        added.push(topic);
      }
    }
    if (this.status === "open") for (const topic of added) this.subscribe(topic);

    let released = false;
    return () => {
      if (released) return;
      released = true;
      const removed: string[] = [];
      for (const topic of new Set(topics)) {
        const count = (this.wanted.get(topic) ?? 0) - 1;
        if (count > 0) this.wanted.set(topic, count);
        else {
          this.wanted.delete(topic);
          this.states.delete(topic);
          removed.push(topic);
        }
      }
      if (removed.length && this.status === "open") {
        this.request({ op: "unsubscribe", topics: removed }).catch(() => {});
      }
    };
  }

  state(topic: string): TopicState | undefined {
    return this.states.get(topic);
  }

  /** Every retained topic's state, in key order. */
  allStates(): TopicState[] {
    return [...this.states.values()].sort((a, b) => a.key.localeCompare(b.key));
  }

  versionOf(topic: string): number {
    return this.states.get(topic)?.version ?? -1;
  }

  // --- listeners (for useSyncExternalStore) --------------------------------

  readonly listen = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  // --- requests ------------------------------------------------------------

  request(body: RequestBody): Promise<Reply> {
    const ws = this.ws;
    if (!ws || this.status !== "open") return Promise.reject(new Error("not connected"));
    const id = this.nextId++;
    return new Promise<Reply>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`request ${body.op} timed out`));
      }, this.opts.requestTimeout);
      this.pending.set(id, { resolve, reject, timer });
      ws.send(JSON.stringify({ ...body, id }));
    });
  }

  // --- connection ----------------------------------------------------------

  private connect(): void {
    this.status = this.attempt === 0 ? "connecting" : "reconnecting";
    this.touchMeta();
    const WS = this.opts.WebSocket ?? WebSocket;
    let ws: WebSocket;
    try {
      ws = new WS(this.resolvedUrl);
    } catch (error) {
      this.log("error", `cannot connect: ${(error as Error).message}`);
      this.scheduleReconnect();
      return;
    }
    this.ws = ws;
    ws.onopen = () => {
      if (this.ws !== ws) return;
      this.attempt = 0;
      this.status = "open";
      this.connectedAt = this.opts.now();
      this.log("connected", this.resolvedUrl);
      this.refreshTopics();
      for (const topic of this.wanted.keys()) this.subscribe(topic);
      this.ping();
      this.pingTimer = setInterval(() => this.ping(), this.opts.pingEvery);
    };
    ws.onmessage = (event: MessageEvent) => {
      if (this.ws !== ws || typeof event.data !== "string") return;
      this.receive(event.data);
    };
    ws.onclose = (event: CloseEvent) => {
      if (this.ws !== ws) return;
      this.ws = null;
      clearInterval(this.pingTimer);
      this.rejectPending("connection closed");
      for (const state of this.states.values()) {
        state.awaitingSnapshot = true;
        if (state.status !== "error") state.status = "pending";
        state.book?.stale();
        state.version = ++this.versions;
      }
      const reason = event.reason ? ` ${event.reason}` : "";
      this.log("closed", `${event.code}${reason}`);
      if (this.running) this.scheduleReconnect();
    };
    // An error is followed by close, which does the work.
    ws.onerror = () => {};
  }

  private scheduleReconnect(): void {
    const base = Math.min(10_000, 500 * 2 ** this.attempt);
    const delay = base * (0.75 + Math.random() * 0.5);
    this.attempt++;
    this.status = "reconnecting";
    this.touchMeta();
    this.reconnectTimer = setTimeout(() => {
      if (this.running) this.connect();
    }, delay);
  }

  private rejectPending(reason: string): void {
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timer);
      pending.reject(new Error(reason));
    }
    this.pending.clear();
  }

  private refreshTopics(): void {
    this.request({ op: "topics" })
      .then((reply) => {
        if (reply.type === "topics") {
          this.topics = [...reply.topics].sort();
          this.touchMeta();
        }
      })
      .catch(() => {});
  }

  private ping(): void {
    const sent = performanceNow();
    this.request({ op: "ping" })
      .then(() => {
        this.rtt = Math.round(performanceNow() - sent);
        this.touchMeta();
      })
      .catch(() => {});
  }

  /**
   * One request per topic, so a topic the server refuses (`not_found`)
   * does not take the others with it.
   */
  private subscribe(topic: string): void {
    const state = this.states.get(topic);
    if (!state) return;
    state.awaitingSnapshot = true;
    state.status = "pending";
    state.error = undefined;
    const body: RequestBody =
      state.info?.channel === "kline"
        ? { op: "subscribe", topics: [topic], kline_history: this.opts.klineHistory }
        : { op: "subscribe", topics: [topic] };
    this.request(body)
      .then((reply) => {
        if (this.states.get(topic) !== state) return;
        if (reply.type === "error") {
          state.status = "error";
          state.error = `${reply.code}: ${reply.message}`;
          state.version = ++this.versions;
          this.log("error", state.error, topic);
        } else if (reply.type === "subscribed") {
          this.log("subscribed", topic, topic);
        }
      })
      .catch(() => {});
  }

  // --- incoming ------------------------------------------------------------

  private receive(text: string): void {
    let message: ServerMessage;
    try {
      message = JSON.parse(text) as ServerMessage;
    } catch {
      this.log("error", "unreadable frame from the server");
      return;
    }
    if (isUpdate(message)) {
      this.apply(message);
      return;
    }
    const pending = message.id === undefined ? undefined : this.pending.get(message.id);
    if (pending) {
      this.pending.delete(message.id!);
      clearTimeout(pending.timer);
      pending.resolve(message);
    } else if (message.type === "error") {
      this.log("error", `${message.code}: ${message.message}`);
    }
  }

  private apply(update: Update): void {
    const state = this.states.get(update.topic);
    if (!state) return; // late update for a topic we let go of
    state.messages++;
    state.windowCount++;
    state.lastAt = this.opts.now();

    switch (update.type) {
      case "kline_snapshot":
        this.snapshotArrived(state, update.seq);
        state.klines?.snapshot(update.klines);
        break;
      case "book_snapshot":
        this.snapshotArrived(state, update.seq);
        state.book?.snapshot(update);
        break;
      case "trade_snapshot":
        this.snapshotArrived(state, update.seq);
        state.trades?.snapshot(update.trades);
        break;
      case "ticker_snapshot":
        this.snapshotArrived(state, update.seq);
        if (state.ticker !== undefined) state.ticker = update.ticker;
        break;
      case "kline":
      case "book_delta":
      case "book_stale":
      case "trade":
      case "ticker":
        if (state.awaitingSnapshot) return;
        if (update.seq !== state.seq + 1) {
          state.gaps++;
          this.log("gap", `seq ${state.seq} → ${update.seq}, resubscribing`, state.key);
          this.subscribe(state.key);
          state.version = ++this.versions;
          this.notify();
          return;
        }
        state.seq = update.seq;
        if (update.type === "kline") state.klines?.upsert(update.kline);
        else if (update.type === "book_delta") state.book?.delta(update);
        else if (update.type === "trade") state.trades?.push(update.trade);
        else if (update.type === "ticker") {
          if (state.ticker !== undefined) state.ticker = update.ticker;
        } else {
          state.book?.stale();
          state.status = "stale";
          this.log("stale", "source lost sync, waiting for a snapshot", state.key);
        }
        break;
    }
    state.version = ++this.versions;
    this.notify();
  }

  private snapshotArrived(state: TopicState, seq: number): void {
    if (!state.awaitingSnapshot) {
      if (seq !== state.seq + 1) {
        state.resyncs++;
        this.log("resync", `fell behind, seq ${state.seq} → ${seq}`, state.key);
      } else if (state.status === "stale") {
        this.log("recovered", "back in sync", state.key);
      }
    }
    state.awaitingSnapshot = false;
    state.seq = seq;
    state.status = "live";
    state.error = undefined;
  }

  private tickRates(): void {
    let changed = false;
    for (const state of this.states.values()) {
      if (state.rate !== state.windowCount) {
        state.rate = state.windowCount;
        state.version = ++this.versions;
        changed = true;
      }
      state.windowCount = 0;
    }
    if (changed) this.notify();
  }

  // --- bookkeeping ---------------------------------------------------------

  private log(kind: EventKind, text: string, topic?: string): void {
    this.events.unshift({ at: this.opts.now(), kind, text, topic });
    if (this.events.length > this.opts.maxEvents) this.events.length = this.opts.maxEvents;
    this.touchMeta();
  }

  private touchMeta(): void {
    this.metaVersion = ++this.versions;
    this.notify();
  }

  private notify(): void {
    if (this.notifyQueued) return;
    this.notifyQueued = true;
    this.opts.schedule(() => {
      this.notifyQueued = false;
      for (const listener of this.listeners) {
        // One failing view must not keep the others from hearing about it.
        try {
          listener();
        } catch (error) {
          queueMicrotask(() => {
            throw error;
          });
        }
      }
    });
  }
}

function defaultSchedule(run: () => void): void {
  if (typeof requestAnimationFrame === "function" && typeof document !== "undefined" && !document.hidden) {
    requestAnimationFrame(run);
  } else {
    setTimeout(run, 50);
  }
}

function performanceNow(): number {
  return typeof performance === "undefined" ? Date.now() : performance.now();
}
