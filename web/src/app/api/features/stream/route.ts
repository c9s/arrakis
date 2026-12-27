/**
 * `/api/features/stream`: every feature topic as Server-Sent Events, relayed
 * by this server from the feature service's `/ws` (`FEATURE_URL`, default
 * `ws://127.0.0.1:50071/ws`), which has no public hostname. Each event's data
 * is one frame of the service's protocol as it sent it (topic list, then
 * snapshots and updates), plus `{"type":"relay"}` frames saying whether the
 * relay's own connection is open. The topic list is asked for again every
 * minute, so topics a reload adds get their kind. One upstream connection
 * per browser stream, closed with it; the browser's EventSource reconnects.
 */

export const dynamic = "force-dynamic";

const TOPICS_EVERY_MS = 60_000;
const KEEPALIVE_MS = 15_000;

export function GET(request: Request): Response {
  const url = process.env.FEATURE_URL || "ws://127.0.0.1:50071/ws";
  const encoder = new TextEncoder();
  let ws: WebSocket | undefined;
  let timers: ReturnType<typeof setInterval>[] = [];
  let done = false;

  const stop = () => {
    if (done) return;
    done = true;
    timers.forEach(clearInterval);
    timers = [];
    try {
      ws?.close();
    } catch {
      // already closed
    }
  };

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const write = (text: string) => {
        if (done) return;
        try {
          controller.enqueue(encoder.encode(text));
        } catch {
          stop();
        }
      };
      const event = (data: string) => write(`data: ${data}\n\n`);
      const end = (message: string) => {
        event(JSON.stringify({ type: "relay", status: "closed", message }));
        stop();
        try {
          controller.close();
        } catch {
          // already closed
        }
      };

      ws = new WebSocket(url);
      ws.onopen = () => {
        event(JSON.stringify({ type: "relay", status: "open" }));
        ws!.send(JSON.stringify({ op: "topics", id: 1 }));
        ws!.send(JSON.stringify({ op: "subscribe", id: 2 }));
        timers.push(setInterval(() => ws?.readyState === WebSocket.OPEN && ws.send(JSON.stringify({ op: "topics" })), TOPICS_EVERY_MS));
      };
      ws.onmessage = (e) => {
        if (typeof e.data === "string") event(e.data);
      };
      ws.onerror = () => end("feature service unreachable");
      ws.onclose = () => end("feature service closed the connection");
      timers.push(setInterval(() => write(": keepalive\n\n"), KEEPALIVE_MS));
      request.signal.addEventListener("abort", stop);
    },
    cancel: stop,
  });

  return new Response(stream, {
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      "x-accel-buffering": "no",
    },
  });
}
