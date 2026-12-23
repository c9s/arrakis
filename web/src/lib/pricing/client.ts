import type { ConnectionStatus } from "../marketdata/client";

import { History, sample } from "./history";
import { isFrame, type PriceFrame, type PriceValue, type Reply, type RequestBody, type ServerMessage } from "./protocol";

/** pending: no snapshot yet; live: snapshot applied; error: refused. */
export type PriceTopicStatus = "pending" | "live" | "error";

/** One held topic: its latest value and its history, mutated in place; `version` changes with it. */
export class PriceTopic {
  value: PriceValue | null = null;
  version = 0;
  status: PriceTopicStatus = "pending";
  error?: string;
  /** Last `seq` applied; -1 before the first snapshot. */
  seq = -1;
  awaitingSnapshot = true;
  /** Snapshots the server sent because we fell behind. */
  resyncs = 0;
  /** Gaps we saw ourselves and resubscribed for (should stay 0). */
  gaps = 0;
  /** When the last frame arrived (client clock). */
  lastAt?: number;
  /** Frames applied, and in the last full second. */
  messages = 0;
  rate = 0;
  windowCount = 0;

  constructor(
    readonly key: string,
    readonly history: History,
  ) {}
}

export interface PricingClientOptions {
  WebSocket?: new (url: string) => WebSocket;
  now?: () => number;
  schedule?: (run: () => void) => void;
  pingEvery?: number;
  requestTimeout?: number;
  /** Topics held for as long as the client runs (so their history spans pages), once the topic list is known. */
  keep?: (topic: string) => boolean;
  /** Points kept per history series (one a second). */
  historyPoints?: number;
}

interface Pending {
  resolve: (reply: Reply) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

/**
 * One WebSocket to the pricing service, shared by the pricing pages.
 * Topics are retained by the views that show them (as with the market data
 * client): subscribed while held, resubscribed after a reconnect, and each
 * starts again from a snapshot. A topic's history is kept until it is let
 * go of; `keep` topics are never let go of.
 */
export class PricingClient {
  status: ConnectionStatus = "idle";
  rtt?: number;
  topics: string[] | null = null;
  /** Changes with status, rtt and topics. */
  metaVersion = 0;

  private readonly opts: Required<Omit<PricingClientOptions, "WebSocket" | "keep">> &
    Pick<PricingClientOptions, "WebSocket" | "keep">;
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
  private readonly states = new Map<string, PriceTopic>();
  private readonly listeners = new Set<() => void>();
  private notifyQueued = false;
  private resolvedUrl = "";
  private kept: (() => void) | null = null;

  constructor(
    private readonly url: string | (() => string),
    options: PricingClientOptions = {},
  ) {
    this.opts = {
      WebSocket: options.WebSocket,
      now: options.now ?? Date.now,
      schedule: options.schedule ?? defaultSchedule,
      pingEvery: options.pingEvery ?? 15_000,
      requestTimeout: options.requestTimeout ?? 10_000,
      keep: options.keep,
      historyPoints: options.historyPoints ?? 3600,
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

  /** Every held topic, in key order. */
  allStates(): PriceTopic[] {
    return [...this.states.values()].sort((a, b) => a.key.localeCompare(b.key));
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

  /** Holds `topics` until the returned function is called. */
  retain(topics: readonly string[]): () => void {
    const added: string[] = [];
    for (const topic of new Set(topics)) {
      const count = this.wanted.get(topic) ?? 0;
      this.wanted.set(topic, count + 1);
      if (count === 0) {
        this.states.set(topic, new PriceTopic(topic, new History(this.opts.historyPoints)));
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

  state(topic: string): PriceTopic | undefined {
    return this.states.get(topic);
  }

  versionOf(topic: string): number {
    return this.states.get(topic)?.version ?? -1;
  }

  readonly listen = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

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
    } catch {
      this.scheduleReconnect();
      return;
    }
    this.ws = ws;
    ws.onopen = () => {
      if (this.ws !== ws) return;
      this.attempt = 0;
      this.status = "open";
      this.touchMeta();
      this.refreshTopics();
      for (const topic of this.wanted.keys()) this.subscribe(topic);
      this.ping();
      this.pingTimer = setInterval(() => this.ping(), this.opts.pingEvery);
    };
    ws.onmessage = (event: MessageEvent) => {
      if (this.ws !== ws || typeof event.data !== "string") return;
      this.receive(event.data);
    };
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      clearInterval(this.pingTimer);
      this.rejectPending("connection closed");
      for (const state of this.states.values()) {
        state.awaitingSnapshot = true;
        if (state.status !== "error") state.status = "pending";
        state.version = ++this.versions;
      }
      this.touchMeta();
      if (this.running) this.scheduleReconnect();
    };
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
        if (reply.type !== "topics") return;
        this.topics = [...reply.topics].sort();
        const keep = this.opts.keep;
        if (keep && !this.kept) this.kept = this.retain(this.topics.filter(keep));
        this.touchMeta();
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

  private subscribe(topic: string): void {
    const state = this.states.get(topic);
    if (!state) return;
    state.awaitingSnapshot = true;
    state.status = "pending";
    state.error = undefined;
    this.request({ op: "subscribe", topics: [topic] })
      .then((reply) => {
        if (this.states.get(topic) !== state || reply.type !== "error") return;
        state.status = "error";
        state.error = `${reply.code}: ${reply.message}`;
        state.version = ++this.versions;
        this.notify();
      })
      .catch(() => {});
  }

  // --- incoming ------------------------------------------------------------

  private receive(text: string): void {
    let message: ServerMessage;
    try {
      message = JSON.parse(text) as ServerMessage;
    } catch {
      return;
    }
    if (isFrame(message)) {
      this.apply(message);
      return;
    }
    const pending = message.id === undefined ? undefined : this.pending.get(message.id);
    if (pending) {
      this.pending.delete(message.id!);
      clearTimeout(pending.timer);
      pending.resolve(message);
    }
  }

  private apply(frame: PriceFrame): void {
    const state = this.states.get(frame.topic);
    if (!state) return;
    if (frame.type === "snapshot") {
      if (!state.awaitingSnapshot && frame.seq !== state.seq + 1) state.resyncs++;
      state.awaitingSnapshot = false;
      state.status = "live";
    } else {
      if (state.awaitingSnapshot) return;
      if (frame.seq !== state.seq + 1) {
        state.gaps++;
        this.subscribe(state.key);
        state.version = ++this.versions;
        this.notify();
        return;
      }
    }
    state.seq = frame.seq;
    state.lastAt = this.opts.now();
    state.messages++;
    state.windowCount++;
    state.value = frame.value;
    if (frame.value) state.history.record(Math.floor(frame.value.at / 1000), sample(frame.value));
    state.version = ++this.versions;
    this.notify();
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
