#!/usr/bin/env node
// Main-thread cost and on-screen freshness of the dashboards, in headless
// Chromium (Playwright). See "Performance" in web/README.md.
//
//   node scripts/perf.mjs [--base http://localhost:3000] [--pages /markets,/compare]
//                         [--seconds 60] [--warmup 15] [--refresh 100] [--cpu 1]
//                         [--budget 50] [--json]
//
// For each page, at 1440×900 with the refresh setting at --refresh ms:
// - long tasks: the main thread's long tasks (> 50 ms each), summed per
//   wall-clock second over the measured --seconds (after --warmup);
// - dropped data: the client's gaps (seq jumps it saw), resyncs (snapshots
//   the server sent because the page fell behind) and closed connections;
// - screen lag: every order book and trades panel carries the version of
//   the topic it rendered (data-version). Each update's arrival is recorded;
//   every 50 ms the oldest update a panel does not show yet is aged. The
//   newest data must reach the screen within --refresh + 100 ms.
// Exits 1 when a page misses any of these.

import { chromium } from "playwright-core";

const args = parseArgs(process.argv.slice(2), {
  base: "http://localhost:3000",
  pages: "/markets,/compare",
  seconds: "60",
  warmup: "15",
  refresh: "100",
  cpu: "1",
  budget: "50",
  json: false,
});
const seconds = Number(args.seconds);
const warmup = Number(args.warmup);
const refresh = Number(args.refresh);
const budget = Number(args.budget);
const lagLimit = refresh + 100;

const browser = await chromium.launch();
const results = [];
try {
  for (const path of String(args.pages).split(",").filter(Boolean)) {
    results.push(await measure(path));
  }
} finally {
  await browser.close();
}

if (args.json) console.log(JSON.stringify(results, null, 2));
else for (const r of results) print(r);
process.exit(results.every((r) => r.pass) ? 0 : 1);

async function measure(path) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 });
  await context.addInitScript((ms) => {
    localStorage.setItem("arrakis.refreshInterval", String(ms));
  }, refresh);
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(new URL(path, args.base).href);
  // After the navigation: a new renderer process would not keep the throttling.
  const cdp = await context.newCDPSession(page);
  await cdp.send("Performance.enable");
  if (Number(args.cpu) > 1) await cdp.send("Emulation.setCPUThrottlingRate", { rate: Number(args.cpu) });
  const taskSeconds = async () =>
    (await cdp.send("Performance.getMetrics")).metrics.find((m) => m.name === "TaskDuration").value;
  await page.waitForFunction(() => window.__arrakis?.topics?.length > 0, null, { timeout: 30_000 });
  await page.waitForTimeout(warmup * 1000);

  await page.evaluate(installProbe);
  const busyBefore = await taskSeconds();
  await page.waitForTimeout(seconds * 1000);
  const busy = (await taskSeconds()) - busyBefore;
  const probe = await page.evaluate(() => window.__perfProbe.finish());
  await context.close();

  const buckets = new Array(seconds).fill(0);
  for (const { start, duration } of probe.longTasks) {
    // Split each task over the seconds it overlaps.
    let t = start;
    const end = start + duration;
    while (t < end) {
      const i = Math.floor(t / 1000);
      const next = Math.min(end, (i + 1) * 1000);
      if (i >= 0 && i < seconds) buckets[i] += next - t;
      t = next;
    }
  }
  const total = buckets.reduce((a, b) => a + b, 0);
  const worst = Math.max(...buckets);
  const dropped = probe.gaps + probe.resyncs + probe.closed;
  const pass = worst < budget && dropped === 0 && probe.maxLag <= lagLimit && probe.panels > 0 && errors.length === 0;
  return {
    path,
    pass,
    seconds,
    refresh,
    cpu: Number(args.cpu),
    longTask: {
      perSecondMean: round(total / seconds),
      perSecondMax: round(worst),
      secondsOverBudget: buckets.filter((b) => b >= budget).length,
      count: probe.longTasks.length,
      longest: round(Math.max(0, ...probe.longTasks.map((t) => t.duration))),
    },
    // All main-thread work, long tasks or not (CDP TaskDuration), ms per second.
    busyPerSecond: round((busy * 1000) / seconds),
    dropped: { gaps: probe.gaps, resyncs: probe.resyncs, closed: probe.closed },
    screen: { panels: probe.panels, maxLagMs: round(probe.maxLag), p99LagMs: round(probe.p99Lag), limitMs: lagLimit },
    updatesPerSecond: round(probe.updates / seconds),
    topics: probe.topics,
    errors,
  };
}

/** Runs in the page: records long tasks, update arrivals and panel lag until finish(). */
function installProbe() {
  const client = window.__arrakis;
  const t0 = performance.now();
  const counters = () => {
    let gaps = 0;
    let resyncs = 0;
    for (const s of client.allStates()) {
      gaps += s.gaps;
      resyncs += s.resyncs;
    }
    return { gaps, resyncs, closed: client.events.filter((e) => e.kind === "closed").length };
  };
  const before = counters();

  const longTasks = [];
  const observer = new PerformanceObserver((list) => {
    for (const e of list.getEntries()) longTasks.push({ start: e.startTime - t0, duration: e.duration });
  });
  observer.observe({ type: "longtask" });

  // topic -> [[arrival ms, version after it], ...], oldest first.
  const arrivals = new Map();
  let updates = 0;
  const apply = client.apply;
  client.apply = function (update) {
    apply.call(this, update);
    const state = this.state(update.topic);
    if (!state) return;
    updates++;
    let list = arrivals.get(update.topic);
    if (!list) arrivals.set(update.topic, (list = []));
    list.push([performance.now(), state.version]);
  };

  const lags = [];
  let maxLag = 0;
  const panels = new Set();
  const check = setInterval(() => {
    const now = performance.now();
    for (const el of document.querySelectorAll("[data-topic][data-version]")) {
      const topic = el.dataset.topic;
      const shown = Number(el.dataset.version);
      panels.add(topic);
      const list = arrivals.get(topic);
      if (!list) continue;
      // Updates the panel shows are done with.
      let i = 0;
      while (i < list.length && list[i][1] <= shown) i++;
      if (i > 0) list.splice(0, i);
      const lag = list.length ? now - list[0][0] : 0;
      lags.push(lag);
      if (lag > maxLag) maxLag = lag;
    }
  }, 50);

  window.__perfProbe = {
    finish() {
      observer.disconnect();
      clearInterval(check);
      client.apply = apply;
      const after = counters();
      lags.sort((a, b) => a - b);
      return {
        longTasks,
        updates,
        maxLag,
        p99Lag: lags[Math.floor(lags.length * 0.99)] ?? 0,
        panels: panels.size,
        topics: client.allStates().length,
        gaps: after.gaps - before.gaps,
        resyncs: after.resyncs - before.resyncs,
        closed: after.closed - before.closed,
      };
    },
  };
}

function print(r) {
  const lt = r.longTask;
  console.log(`${r.pass ? "PASS" : "FAIL"} ${r.path}  (${r.seconds}s at ${r.refresh} ms refresh, cpu ×${r.cpu}, ${r.topics} topics, ${r.updatesPerSecond} updates/s)`);
  console.log(`  long tasks: ${lt.perSecondMean} ms/s mean, ${lt.perSecondMax} ms worst second (budget < ${budget}), ${lt.secondsOverBudget} seconds over; ${lt.count} tasks, longest ${lt.longest} ms`);
  console.log(`  busy:       ${r.busyPerSecond} ms/s of main-thread work in all`);
  console.log(`  dropped:    ${r.dropped.gaps} gaps, ${r.dropped.resyncs} resyncs, ${r.dropped.closed} disconnects`);
  console.log(`  screen lag: ${r.screen.maxLagMs} ms max, ${r.screen.p99LagMs} ms p99 over ${r.screen.panels} panels (limit ${r.screen.limitMs} ms)`);
  for (const e of r.errors) console.log(`  page error: ${e}`);
}

function round(n) {
  return Math.round(n * 10) / 10;
}

function parseArgs(argv, defaults) {
  const out = { ...defaults };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].replace(/^--/, "");
    if (!(key in defaults)) throw new Error(`unknown option --${key}`);
    if (typeof defaults[key] === "boolean") out[key] = true;
    else out[key] = argv[++i];
  }
  return out;
}
