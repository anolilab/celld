// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// A Worker whose Queue consumer a full isolate can refuse.
//
// `/fill` keeps ArrayBuffer memory in module scope, so it outlives the request
// that made it: the pool reuses that warm isolate for the next queue dispatch,
// and the batch bodies then do not fit its ArrayBuffer budget until `/free`
// drops the buffers. The dispatch never reaches the handler.
//
// `refuse-src` has `max_retries: 0` and a dead-letter queue, so a refusal that
// is charged as a delivery attempt moves the message to `refuse-dst` without
// the handler having run. `retry-src` always throws, which is a consumer
// failure and keeps spending attempts.
const held = [];
const deliveries = [];

// A test sets this to start every isolate of the Worker full, so an isolate
// the pool replaces is as full as the one it replaced.
const FILL_AT_LOAD_MIB = 0;
if (FILL_AT_LOAD_MIB > 0) held.push(new Uint8Array(FILL_AT_LOAD_MIB * 1024 * 1024));

export default {
  async queue(batch) {
    for (const message of batch.messages) {
      const body = message.body;
      deliveries.push({
        queue: batch.queue,
        id: message.id,
        attempts: message.attempts,
        size: typeof body === "string" ? body.length : body.byteLength,
      });
    }
    if (batch.queue === "retry-src") throw new Error("retry-src fails on purpose");
    // A burst message names how long its consumer holds a request, so a test
    // can keep a node's slots busy.
    if (batch.queue === "burst-src") {
      const hold = Number(String(batch.messages[0].body).replace("hold:", "")) || 0;
      await new Promise((resolve) => setTimeout(resolve, hold));
    }
    batch.ackAll();
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    // `/free` answers without a body: the buffers are released by the collector
    // at a later turn boundary, so at this instant the isolate is still at its
    // ceiling and even a small body would be refused.
    if (url.pathname === "/free") {
      held.length = 0;
      return new Response(null, { status: 204 });
    }
    switch (url.pathname) {
      case "/__ready":
        return new Response("ready");
      case "/fill": {
        const mib = Number(url.searchParams.get("mib") ?? "1");
        held.push(new Uint8Array(mib * 1024 * 1024));
        return Response.json({ held: held.length });
      }
      case "/held":
        return Response.json({ bytes: held.reduce((sum, buffer) => sum + buffer.byteLength, 0) });
      case "/send": {
        const queue = url.searchParams.get("queue");
        const binding = queue === "retry-src" ? env.Q_RETRY : queue === "burst-src" ? env.Q_BURST : env.Q_SRC;
        const body = url.searchParams.get("text") ?? "x".repeat(Number(url.searchParams.get("size") ?? "16"));
        // Eight at a time: one commit for each message is slow on a busy
        // machine, and all of them at once do not fit a filled isolate.
        let left = Number(url.searchParams.get("n") ?? "1");
        for (; left > 0; left -= 8) {
          await Promise.all(
            Array.from({ length: Math.min(left, 8) }, () =>
              binding.send(body, { contentType: "text" })),
          );
        }
        return Response.json({ sent: true });
      }
      case "/deliveries":
        return Response.json(deliveries);
      case "/metrics":
        return Response.json({
          source: (await env.Q_SRC.metrics()).backlogCount,
          deadLetter: (await env.Q_DST.metrics()).backlogCount,
          retryDeadLetter: (await env.Q_RETRY_DST.metrics()).backlogCount,
          burstDeadLetter: (await env.Q_BURST_DST.metrics()).backlogCount,
        });
      default:
        return new Response("not found", { status: 404 });
    }
  },
};
