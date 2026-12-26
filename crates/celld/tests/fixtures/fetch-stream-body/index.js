import { DurableObject } from "cloudflare:workers";

// Outbound fetch with streamed request bodies. Every route reports what the
// Worker saw as JSON; what the origin saw is the test's to read.

const encoder = new TextEncoder();
const bytes = (text) => encoder.encode(text);

const failure = (error) => ({
  ok: false,
  type: error instanceof TypeError,
  message: String(error?.message ?? error),
});

const settle = (promise) =>
  promise.then(
    (value) => ({ ok: true, value }),
    (error) => failure(error),
  );

// Two events of one object: `/do/wait` parks on a promise that `/do/wake`
// resolves, and then sends a streamed body.
export class Waiter extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/do/wake") {
      if (this.wake === undefined) return Response.json({ woke: false });
      this.wake();
      this.wake = undefined;
      return Response.json({ woke: true });
    }
    await new Promise((resolve) => { this.wake = resolve; });
    const body = new ReadableStream({
      start(controller) {
        controller.enqueue(bytes("one-"));
        controller.enqueue(bytes("two"));
        controller.close();
      },
    });
    return Response.json(await settle(
      fetch(url.searchParams.get("origin"), { method: "POST", body })
        .then((r) => r.text()),
    ));
  }
}

// A producer that waits `ms` for its second piece, sent to `origin`, which
// answers at once.
const earlyReturn = async (q) => {
  let sent = false;
  const body = new ReadableStream({
    async pull(controller) {
      if (!sent) {
        sent = true;
        controller.enqueue(bytes("first"));
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, Number(q.get("ms"))));
      controller.enqueue(bytes("-last"));
      controller.close();
    },
  });
  const answer = await fetch(q.get("origin"), { method: "POST", body });
  if (q.has("slow")) {
    await answer.text();
    const wait = Number(q.get("slow"));
    return new Response(new ReadableStream({
      async pull(controller) {
        await new Promise((resolve) => setTimeout(resolve, wait));
        controller.enqueue(bytes("late"));
        controller.close();
      },
    }));
  }
  if (q.has("streamed")) return answer;
  await answer.text();
  return new Response("returned");
};

// An object whose event returns while an upload of its own goes on.
export class Uploader extends DurableObject {
  fetch(request) {
    return earlyReturn(new URL(request.url).searchParams);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const q = url.searchParams;
    if (url.pathname === "/__ready") return new Response("ready");

    // The first chunk goes out at once, the second only after the origin has
    // answered `hold`, which the test lets it do once it has seen the first:
    // an origin that sees "first" while the producer still waits was sent the
    // body as it was produced.
    if (url.pathname === "/gated") {
      let step = 0;
      const body = new ReadableStream({
        async pull(controller) {
          if (step === 0) {
            step = 1;
            controller.enqueue(bytes("first"));
          } else if (step === 1) {
            step = 2;
            await (await fetch(q.get("hold"))).text();
            controller.enqueue(bytes("-second"));
          } else {
            controller.close();
          }
        },
      });
      const result = await settle(
        fetch(q.get("origin"), { method: "POST", body }).then((r) => r.text()),
      );
      return Response.json(result);
    }

    // A fetched response's body handed on as a request body.
    if (url.pathname === "/passthrough") {
      const source = await fetch(q.get("from"));
      const result = await settle(
        fetch(q.get("to"), { method: "POST", body: source.body })
          .then((r) => r.text()),
      );
      return Response.json({ ...result, sourceLocked: source.body.locked });
    }

    // How a body of a known and of an unknown length is framed, and one that
    // ends short of the length it stated.
    if (url.pathname === "/length") {
      const mode = q.get("mode");
      let body;
      if (mode === "fixed") {
        const fixed = new FixedLengthStream(10);
        const writer = fixed.writable.getWriter();
        writer.write(bytes("0123456789"));
        writer.close();
        body = fixed.readable;
      } else if (mode === "chunked") {
        body = new ReadableStream({
          start(controller) {
            controller.enqueue(bytes("01234"));
            controller.enqueue(bytes("56789"));
            controller.close();
          },
        });
      } else if (mode === "short") {
        body = new ReadableStream({
          expectedLength: 10,
          start(controller) {
            controller.enqueue(bytes("0123"));
            controller.close();
          },
        });
      } else if (mode === "long") {
        body = new ReadableStream({
          expectedLength: 4,
          start(controller) {
            controller.enqueue(bytes("0123456789"));
            controller.close();
          },
        });
      } else if (mode === "text") {
        body = new ReadableStream({
          start(controller) {
            controller.enqueue("01234");
            controller.enqueue("5€");
            controller.close();
          },
        });
      } else if (mode === "failing") {
        body = new ReadableStream({
          pull(controller) {
            controller.error(new RangeError("boom"));
          },
        });
      } else if (mode === "header") {
        // The Worker's own Content-Length does not frame the request.
        body = new ReadableStream({
          start(controller) {
            controller.enqueue(bytes("0123456789"));
            controller.close();
          },
        });
      }
      const init = { method: "POST", body };
      if (mode === "header") init.headers = { "content-length": "3" };
      const result = await settle(
        fetch(q.get("origin"), init).then((r) => r.text()),
      );
      return Response.json(result);
    }

    // A body whose producer stalls after one chunk, sent where the request is
    // refused. The refusal must not wait for the producer, must cancel it once,
    // and leaves the body locked.
    if (url.pathname === "/refused") {
      let cancels = 0;
      let sent = false;
      const body = new ReadableStream({
        pull(controller) {
          if (!sent) {
            sent = true;
            controller.enqueue(bytes("chunk"));
            return undefined;
          }
          return new Promise(() => {});
        },
        // A cancel that never settles must not hold the fetch.
        cancel() {
          cancels += 1;
          return new Promise(() => {});
        },
      });
      const result = await settle(
        fetch("http://127.0.0.1:9/", { method: "POST", body }),
      );
      await new Promise((resolve) => setTimeout(resolve, 100));
      let getReaderThrows = false;
      try { body.getReader(); } catch { getReaderThrows = true; }
      return Response.json({
        ...result, cancels, locked: body.locked, getReaderThrows,
      });
    }

    // A one-time body and a redirect that needs it sent again.
    if (url.pathname === "/redirect") {
      const mode = q.get("mode");
      const body = mode === "buffered"
        ? "payload"
        : new ReadableStream({
          start(controller) {
            controller.enqueue(bytes("payload"));
            controller.close();
          },
        });
      const result = await settle(
        fetch(q.get("origin"), { method: "POST", body })
          .then(async (r) => ({
            status: r.status, redirected: r.redirected, text: await r.text(),
          })),
      );
      return Response.json(result);
    }

    if (url.pathname.startsWith("/do/"))
      return env.WAITER.get(env.WAITER.idFromName("one")).fetch(request);

    // An incoming body passed on with the request that carried it.
    if (url.pathname === "/proxy")
      return fetch(new Request(q.get("origin"), request));

    // The origin answers at once and the Worker returns while its producer
    // still has `ms` to go. With `streamed` the Worker answers with the origin's
    // answer, a stream, and with `slow` with a stream of its own that ends after
    // `slow` milliseconds.
    if (url.pathname === "/early-return") return earlyReturn(q);

    // A body that arrives in pieces is passed on as it arrives.
    if (url.pathname === "/duplex")
      return fetch(q.get("origin"), { method: "POST", body: request.body });

    // A producer that never ends, sent to a peer that never answers.
    if (url.pathname === "/never-answered") {
      const started = Date.now();
      const body = new ReadableStream({
        async pull(controller) {
          await new Promise((resolve) => setTimeout(resolve, 200));
          controller.enqueue(bytes("x"));
        },
      });
      const result = await settle(fetch(q.get("origin"), { method: "POST", body }));
      return Response.json({ ...result, ms: Date.now() - started });
    }

    if (url.pathname === "/object-upload")
      return env.UPLOADER.get(env.UPLOADER.idFromName("one")).fetch(request);

    return new Response("not found", { status: 404 });
  },
};
