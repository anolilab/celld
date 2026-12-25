// Sends request bodies that are streams to this Worker's own `/sink`, which
// reports how each arrived.
const encoder = new TextEncoder();
const bytes = (text) => encoder.encode(text);

const failure = (error) => ({
  ok: false,
  type: error instanceof TypeError,
  message: String(error?.message ?? error),
});

const settle = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return failure(error);
  }
};

const sink = async (request) => {
  const body = await request.text();
  return Response.json({
    method: request.method,
    contentLength: request.headers.get("content-length"),
    transferEncoding: request.headers.get("transfer-encoding"),
    body,
  });
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    const own = (path) => new URL(path, request.url).toString();
    if (url.pathname === "/__ready") return new Response("ready");

    if (url.pathname === "/sink" || url.pathname === "/final") return sink(request);
    if (url.pathname === "/source") {
      return new Response(new ReadableStream({
        start(controller) {
          for (const piece of ["alpha-", "beta-", "gamma"]) controller.enqueue(bytes(piece));
          controller.close();
        },
      }));
    }
    if (url.pathname === "/moved") {
      return new Response(null, {
        status: Number(url.searchParams.get("status")),
        headers: { location: "/final" },
      });
    }

    if (url.pathname === "/fixed-length") {
      const fixed = new FixedLengthStream(10);
      const writer = fixed.writable.getWriter();
      writer.write(bytes("0123456789"));
      writer.close();
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body: fixed.readable })).json());
      return Response.json(result);
    }
    if (url.pathname === "/unknown-length") {
      const body = new ReadableStream({
        start(controller) {
          controller.enqueue(bytes("01234"));
          controller.enqueue(bytes("56789"));
          controller.close();
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      return Response.json(result);
    }
    // A body that states a length it does not keep: short of it is a lost
    // connection, past it is cut at the length.
    if (url.pathname === "/short-length" || url.pathname === "/long-length") {
      const short = url.pathname === "/short-length";
      const body = new ReadableStream({
        expectedLength: short ? 10 : 4,
        start(controller) {
          controller.enqueue(bytes(short ? "0123" : "0123456789"));
          controller.close();
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      return Response.json(result);
    }
    // Chunks that are strings are sent as UTF-8.
    if (url.pathname === "/string-chunks") {
      const body = new ReadableStream({
        start(controller) {
          controller.enqueue("01234");
          controller.enqueue("5€");
          controller.close();
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      return Response.json(result);
    }
    // A producer that fails ends the body, and the request still completes.
    if (url.pathname === "/failing-producer") {
      const body = new ReadableStream({
        pull(controller) {
          controller.error(new RangeError("boom"));
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      return Response.json(result);
    }
    // A producer that fails after it has given a chunk.
    if (url.pathname === "/failing-after-chunk") {
      let pulls = 0;
      const body = new ReadableStream({
        pull(controller) {
          pulls += 1;
          if (pulls === 1) controller.enqueue(bytes("ab"));
          else controller.error(new RangeError("boom"));
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      return Response.json(result);
    }
    // A Content-Length the Worker states does not frame the request.
    if (url.pathname === "/stated-length") {
      const body = new ReadableStream({
        start(controller) {
          controller.enqueue(bytes("0123456789"));
          controller.close();
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), {
          method: "POST", body, headers: { "content-length": "3" },
        })).json());
      return Response.json(result);
    }
    // The peers of the cases below: one that reads its whole body, then
    // answers; and one that answers at once.
    if (url.pathname === "/slow-sink") {
      await request.text();
      return new Response("late");
    }
    if (url.pathname === "/early") return new Response("early");

    // A body that was read in part is refused.
    if (url.pathname === "/partly-read" || url.pathname === "/partly-read-fixed") {
      let body;
      if (url.pathname === "/partly-read") {
        body = new ReadableStream({
          start(controller) {
            controller.enqueue(bytes("ab"));
            controller.enqueue(bytes("cd"));
            controller.close();
          },
        });
      } else {
        const fixed = new FixedLengthStream(4);
        const writer = fixed.writable.getWriter();
        writer.write(bytes("ab"));
        writer.write(bytes("cd"));
        writer.close();
        body = fixed.readable;
      }
      const reader = body.getReader();
      await reader.read();
      reader.releaseLock();
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      return Response.json(result);
    }
    // A fixed-length producer that fails before its length is whole.
    if (url.pathname === "/failing-fixed-length") {
      const fixed = new FixedLengthStream(10);
      const writer = fixed.writable.getWriter();
      writer.write(bytes("abcd")).catch(() => {});
      writer.abort(new RangeError("boom")).catch(() => {});
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body: fixed.readable })).json());
      return Response.json(result);
    }
    // After a successful upload the body stays locked.
    if (url.pathname === "/locked-after-success") {
      const body = new ReadableStream({
        start(controller) {
          controller.enqueue(bytes("ab"));
          controller.close();
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      await new Promise((resolve) => setTimeout(resolve, 100));
      return Response.json({ result, locked: body.locked });
    }
    // A producer that never ends, past the length it stated, is not read on.
    if (url.pathname === "/endless-producer") {
      let pulls = 0;
      const body = new ReadableStream({
        expectedLength: 4,
        pull(controller) {
          pulls += 1;
          controller.enqueue(bytes("0123456789"));
        },
      });
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body })).json());
      await new Promise((resolve) => setTimeout(resolve, 100));
      return Response.json({ result, fewPulls: pulls <= 5 });
    }
    // What the producer is told when the upload stops: nothing for an abort by
    // the caller, a lost connection when the peer answered before it was done.
    if (url.pathname === "/abort-mid-upload" || url.pathname === "/early-answer" ||
        url.pathname === "/early-answer-stalled") {
      let cancels = 0;
      let reason = null;
      const early = url.pathname !== "/abort-mid-upload";
      const stalled = url.pathname === "/early-answer-stalled";
      const body = new ReadableStream({
        pull(controller) {
          controller.enqueue(bytes("x"));
          return new Promise((resolve) => setTimeout(resolve, stalled || !early ? 3600000 : 50));
        },
        cancel(why) {
          cancels += 1;
          reason = why === undefined
            ? "undefined"
            : { name: why.name, message: String(why.message) };
        },
      });
      const controller = new AbortController();
      const sent = settle(async () => {
        const peer = early ? "/early" : "/slow-sink";
        return (await fetch(own(peer), { method: "POST", body, signal: controller.signal })).text();
      });
      if (!early) {
        await new Promise((resolve) => setTimeout(resolve, 300));
        controller.abort(new Error("stop"));
      }
      const result = await sent;
      await new Promise((resolve) => setTimeout(resolve, 600));
      return Response.json({ result, cancels, reason, locked: body.locked });
    }

    if (url.pathname === "/passthrough") {
      const source = await fetch(own("/source"));
      const result = await settle(async () =>
        (await fetch(own("/sink"), { method: "POST", body: source.body })).json());
      return Response.json(result);
    }
    if (url.pathname === "/redirect") {
      const status = url.searchParams.get("status");
      const body = url.searchParams.get("body") === "buffer"
        ? "payload"
        : new ReadableStream({
          start(controller) {
            controller.enqueue(bytes("payload"));
            controller.close();
          },
        });
      const result = await settle(async () =>
        (await fetch(own(`/moved?status=${status}`), { method: "POST", body })).json());
      return Response.json(result);
    }
    return new Response("not found", { status: 404 });
  },
};
