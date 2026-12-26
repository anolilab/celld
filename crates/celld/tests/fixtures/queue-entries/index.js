// A Worker that holds a queue binding can reach the queue's own cell through
// the binding's stub and call `__queueSend` with entries it built itself. The
// cell answers for what it stores, so each case here sends one hand-built
// batch and reports what the cell said.

const bytes = (length) => new Uint8Array(length).fill(97);
const entry = (overrides = {}) => ({
  body: bytes(4),
  contentType: "bytes",
  size: 4,
  delaySeconds: 0,
  ...overrides,
});

const MAX_MESSAGE_BYTES = 128_000;
const MAX_BATCH_MESSAGES = 100;

const CASES = {
  valid: () => [entry()],
  "unknown-content-type": () => [entry({ contentType: "pickle" })],
  "missing-content-type": () => [entry({ contentType: undefined })],
  "size-smaller-than-body": () => [entry({ body: bytes(10), size: 1 })],
  "size-larger-than-body": () => [entry({ body: bytes(10), size: 1000 })],
  "size-not-a-number": () => [entry({ size: "4" })],
  "body-is-text": () => [entry({ body: "text", size: 4 })],
  "body-over-the-limit": () => [
    entry({ body: bytes(MAX_MESSAGE_BYTES + 1), size: MAX_MESSAGE_BYTES + 1 }),
  ],
  "body-over-the-limit-with-small-size": () => [
    entry({ body: bytes(MAX_MESSAGE_BYTES + 1), size: 1 }),
  ],
  "no-entries": () => [],
  "too-many-entries": () => Array.from({ length: MAX_BATCH_MESSAGES + 1 }, () => entry()),
  "batch-over-the-limit": () => [
    entry({ body: bytes(100_000), size: 100_000 }),
    entry({ body: bytes(100_000), size: 100_000 }),
    entry({ body: bytes(100_000), size: 100_000 }),
  ],
  "negative-delay": () => [entry({ delaySeconds: -1 })],
  "delay-over-the-limit": () => [entry({ delaySeconds: 86_401 })],
  "entry-is-null": () => [null],
  "undecodable-v8": () => [entry({ contentType: "v8" })],
  "undecodable-json": () => [entry({ contentType: "json" })],
  "entries-is-not-a-list": () => ({ 0: entry(), length: 1 }),
};

// The same checks hold for a transfer a stub holder hands to the cell directly.
const transfer = (id, overrides = {}) => ({
  transferId: `transfer-${id}`,
  deadLetterSource: null,
  entry: { id: `message-${id}`, body: bytes(4), contentType: "bytes", size: 4, ...overrides },
});
const TRANSFERS = {
  valid: () => [transfer("valid")],
  "unknown-content-type": () => [transfer("a", { contentType: "pickle" })],
  "size-smaller-than-body": () => [transfer("b", { body: bytes(10), size: 1 })],
  "body-is-text": () => [transfer("c", { body: "text", size: 4 })],
  "body-over-the-limit": () => [
    transfer("d", { body: bytes(MAX_MESSAGE_BYTES + 1), size: MAX_MESSAGE_BYTES + 1 }),
  ],
  "no-id": () => [transfer("e", { id: undefined })],
  "entry-is-null": () => [{ transferId: "transfer-f", deadLetterSource: null, entry: null }],
  "one-bad-in-two": () => [transfer("g"), transfer("h", { contentType: "pickle" })],
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/send") {
      const make = CASES[url.searchParams.get("case")];
      try {
        const reply = await env.JOBS._stub.__queueSend({ entries: make() });
        return Response.json({ ok: true, backlog: reply.backlogCount });
      } catch (error) {
        return Response.json({ ok: false, name: error.name, message: String(error.message) });
      }
    }
    if (url.pathname === "/transfer") {
      const make = TRANSFERS[url.searchParams.get("case")];
      try {
        await env.JOBS._stub.__queueDlqAcceptBatch({ transfers: make() });
        return Response.json({ ok: true });
      } catch (error) {
        return Response.json({ ok: false, name: error.name, message: String(error.message) });
      }
    }
    // What the binding itself sends: every content type, alone and in a batch.
    if (url.pathname === "/binding") {
      await env.JOBS.send("text", { contentType: "text" });
      await env.JOBS.send({ a: 1 }, { contentType: "json" });
      await env.JOBS.send(new Uint8Array([1, 2, 3]), { contentType: "bytes" });
      await env.JOBS.send(new Map([["k", 1]]), { contentType: "v8" });
      await env.JOBS.sendBatch([{ body: "one" }, { body: "two", delaySeconds: 5 }]);
      return new Response("sent");
    }
    if (url.pathname === "/metrics") {
      const { backlogCount, backlogBytes } = await env.JOBS.metrics();
      return Response.json({ backlogCount, backlogBytes });
    }
    return new Response("not found", { status: 404 });
  },
};
