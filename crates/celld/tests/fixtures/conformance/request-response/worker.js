// Constructs Requests and Responses in the ways that have a rule of their own
// and reports what each gave or how it failed. Every case is one path.
const describe = (error) => ({
  threw: true,
  type: error?.constructor?.name,
  message: String(error?.message ?? error),
});

const settle = async (run) => {
  try {
    return { value: await run() };
  } catch (error) {
    return describe(error);
  }
};

const encoder = new TextEncoder();
const stream = (text) =>
  new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode(text));
      controller.close();
    },
  });

const cases = {
  // A Request used as the init of another.
  "/request-as-init": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload", headers: { "x-a": "1" } });
    const lent = new Request("http://b/", source);
    return {
      method: lent.method,
      header: lent.headers.get("x-a"),
      body: await lent.text(),
      sourceUsed: source.bodyUsed,
    };
  },
  "/request-copy-takes-the-body": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    const copy = new Request(source);
    return { sourceUsed: source.bodyUsed, copy: await copy.text() };
  },
  "/request-copy-of-a-used-request": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    await source.text();
    return settle(() => new Request(source).method);
  },
  "/request-copy-of-a-used-request-with-body-init": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    await source.text();
    return settle(async () => await new Request(source, { body: "new" }).text());
  },
  "/request-copy-of-a-streamed-request-twice": async () => {
    const source = new Request("http://a/", { method: "POST", body: stream("payload") });
    new Request(source);
    return settle(() => new Request(source).method);
  },
  "/request-clone-of-a-used-request": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    await source.text();
    return settle(() => source.clone().method);
  },
  // A body is consumed once.
  "/text-twice": async () => {
    const response = new Response("payload");
    await response.text();
    return settle(() => response.text());
  },
  "/json-twice": async () => {
    const response = new Response('{"a":1}');
    await response.json();
    return settle(() => response.json());
  },
  "/array-buffer-after-text": async () => {
    const request = new Request("http://a/", { method: "POST", body: "payload" });
    await request.text();
    return settle(() => request.arrayBuffer());
  },
  "/bytes": async () => settle(async () => Array.from(await new Response("ab").bytes())),
  "/bytes-twice": async () => {
    const response = new Response("ab");
    await response.bytes();
    return settle(() => response.bytes());
  },
  "/request-bytes": async () =>
    settle(async () => Array.from(await new Request("http://a/", { method: "POST", body: "ab" }).bytes())),
  "/clone-of-a-used-response": async () => {
    const response = new Response("payload");
    await response.text();
    return settle(() => response.clone().status);
  },
  "/clone-of-a-locked-response": async () => {
    const response = new Response("payload");
    response.body.getReader();
    return settle(() => response.clone().status);
  },
  // The status of a Response.
  "/status-204-with-body": async () => settle(() => new Response("x", { status: 204 }).status),
  "/status-204-null-body": async () => settle(() => new Response(null, { status: 204 }).status),
  "/status-205-with-body": async () => settle(() => new Response("x", { status: 205 }).status),
  "/status-304-with-body": async () => settle(() => new Response("x", { status: 304 }).status),
  "/status-101": async () => settle(() => new Response(null, { status: 101 }).status),
  "/status-199": async () => settle(() => new Response(null, { status: 199 }).status),
  "/status-600": async () => settle(() => new Response(null, { status: 600 }).status),
  "/status-99": async () => settle(() => new Response(null, { status: 99 }).status),
  "/status-0": async () => settle(() => new Response(null, { status: 0 }).status),
  "/status-fraction": async () => settle(() => new Response(null, { status: 200.5 }).status),
  "/status-string": async () => settle(() => new Response(null, { status: "201" }).status),
  "/status-text-newline": async () => settle(() => new Response(null, { statusText: "a\nb" }).statusText),
  "/status-text-non-latin": async () => settle(() => new Response(null, { statusText: "é€" }).statusText),
  "/status-text-default": async () => settle(() => new Response(null).statusText),
  "/status-text-of-known": async () => settle(() => new Response(null, { status: 404 }).statusText),
  "/status-text-given": async () => settle(() => new Response(null, { status: 404, statusText: "Nope" }).statusText),
  "/ok": async () => settle(() => [new Response(null, { status: 299 }).ok, new Response(null, { status: 300 }).ok]),
  "/redirect-status": async () => settle(() => Response.redirect("http://a/b", 200).status),
  "/redirect-ok": async () => settle(() => {
    const response = Response.redirect("http://a/b", 307);
    return [response.status, response.headers.get("location")];
  }),
  "/error-response": async () => settle(() => {
    const response = Response.error();
    return [response.status, response.type, response.ok];
  }),
  "/json-static": async () => settle(async () => {
    const response = Response.json({ a: 1 }, { status: 201 });
    return [response.status, response.headers.get("content-type"), await response.text()];
  }),
  // The content type that a body gives.
  "/content-type-string": async () => settle(() => new Response("x").headers.get("content-type")),
  "/content-type-given": async () => settle(() => new Response("x", { headers: { "content-type": "text/x-y" } }).headers.get("content-type")),
  "/content-type-buffer": async () => settle(() => new Response(new Uint8Array(2)).headers.get("content-type")),
  "/content-type-blob": async () => settle(() => new Response(new Blob(["x"], { type: "text/x-b" })).headers.get("content-type")),
  "/content-type-form": async () => settle(() => {
    const form = new FormData();
    form.append("a", "1");
    return new Response(form).headers.get("content-type").replace(/boundary=.*/, "boundary=<b>");
  }),
  "/content-type-search": async () => settle(() => new Response(new URLSearchParams({ a: "1" })).headers.get("content-type")),
  "/content-type-stream": async () => settle(() => new Response(stream("x")).headers.get("content-type")),
  "/content-type-null": async () => settle(() => new Response(null).headers.get("content-type")),
  "/request-content-type-string": async () => settle(() =>
    new Request("http://a/", { method: "POST", body: "x" }).headers.get("content-type")),
  "/request-content-type-search": async () => settle(() =>
    new Request("http://a/", { method: "POST", body: new URLSearchParams({ a: "1" }) }).headers.get("content-type")),
  "/request-content-type-get": async () => settle(() => new Request("http://a/").headers.get("content-type")),
  "/get-with-body": async () => settle(() => new Request("http://a/", { method: "GET", body: "x" }).method),
  "/head-with-body": async () => settle(() => new Request("http://a/", { method: "HEAD", body: "x" }).method),
  // The reasons that a fetch fails.
  "/request-as-init-used": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    await source.text();
    return settle(async () => await new Request("http://b/", source).text());
  },
  "/request-copy-of-a-locked-request": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    source.body.getReader();
    return settle(() => new Request(source).method);
  },
  "/response-null-body-status": async () => settle(() => new Response(null, { status: 204 }).body),
  "/response-rebuilt-from-another": async () => settle(async () => {
    const source = new Response("payload", { status: 404, headers: { "x-a": "1" } });
    const copy = new Response(source.body, source);
    return [copy.status, copy.headers.get("x-a"), await copy.text()];
  }),
  "/fetched-204": async () => settle(async () => {
    const response = await fetch(new URL("/__204", self.__origin));
    return [response.status, response.body === null, await response.text()];
  }),
  "/fetched-304": async () => settle(async () => {
    const response = await fetch(new URL("/__304", self.__origin));
    return [response.status, response.body === null];
  }),
  "/fetched-deflate": async () => settle(async () => {
    const response = await fetch(new URL("/__deflated", self.__origin));
    return [response.headers.get("content-encoding"), await response.text()];
  }),
  "/fetched-deflate-manual": async () => settle(async () => {
    const response = await fetch(new URL("/__deflated", self.__origin), { encodeResponseBody: "manual" });
    return [response.headers.get("content-encoding"), (await response.arrayBuffer()).byteLength > 0];
  }),
  "/fetch-refused": async () => settle(() => fetch("http://127.0.0.1:1/")),
  "/fetch-unresolvable": async () => settle(() => fetch("http://no-such-host.invalid/")),
  "/fetch-bad-scheme": async () => settle(() => fetch("ftp://example.test/")),
  "/fetch-relative": async () => settle(() => fetch("/relative")),
  "/fetch-bad-url": async () => settle(() => fetch("http://")),
  "/fetch-used-request": async () => {
    const request = new Request("http://127.0.0.1:1/", { method: "POST", body: "x" });
    await request.text();
    return settle(() => fetch(request));
  },
  "/fetch-twice-the-same-request": async () => {
    const request = new Request("http://127.0.0.1:1/", { method: "POST", body: "x" });
    await settle(() => fetch(request));
    return settle(() => fetch(request));
  },
  "/fetch-request-keeps-body-when-init-has-one": async () => {
    const request = new Request("http://127.0.0.1:1/", { method: "POST", body: "x" });
    await settle(() => fetch(request, { body: "y" }));
    return { used: request.bodyUsed };
  },
  // A refused init leaves the Request it was given alone, and a Request with
  // no body is not marked as used by a copy.
  "/request-copy-refused-init-leaves-the-input": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    const refused = await settle(() => new Request(source, { method: "GET" }));
    return { refused, used: source.bodyUsed, text: await source.text() };
  },
  "/request-copy-of-a-bodyless-request": async () => {
    const source = new Request("http://a/");
    const copy = new Request(source);
    return { sourceUsed: source.bodyUsed, copyUsed: copy.bodyUsed, body: copy.body };
  },
  "/request-signal-pre-aborted": async () => {
    const request = new Request("http://a/", { signal: AbortSignal.abort() });
    return { aborted: request.signal.aborted, name: request.signal.reason?.name };
  },
  "/request-signal-reason": async () => {
    const controller = new AbortController();
    controller.abort("why");
    const request = new Request("http://a/", { signal: controller.signal });
    return { aborted: request.signal.aborted, reason: request.signal.reason };
  },
  "/request-url-normalised": async () => settle(() => new Request("HTTP://A.test:80/x y?q=1#f").url),
  "/request-url-of-a-copy": async () => settle(() => new Request(new Request("HTTP://A.test:80/x y"), { method: "POST" }).url),
  // Keys that only the host may use are keys like any other to a Worker.
  "/response-init-with-internal-keys": async () => settle(
    () => new Response("x", { status: 204, __trusted: true, __lend: true }).status),
  "/request-init-with-internal-keys": async () => {
    const source = new Request("http://a/", { method: "POST", body: "payload" });
    const copy = new Request(source, { __lend: true, __trusted: true });
    return { sourceUsed: source.bodyUsed, copy: await copy.text() };
  },
  // The body of a message that is none of the body types is made a string, and
  // the string gives its content type.
  "/content-type-of-other-bodies": async () => {
    const bodies = {
      number: () => 5, boolean: () => true, bigint: () => 5n, object: () => ({ a: 1 }),
      array: () => [1, 2], date: () => new Date(NaN), "string-object": () => new String("x"),
      null: () => null, undefined: () => undefined, "number-object": () => new Number(7),
      symbol: () => Symbol("s"), function: () => () => 1,
      "plain-null-prototype": () => Object.create(null),
    };
    const out = {};
    for (const [name, make] of Object.entries(bodies)) {
      out[name] = {
        response: await settle(async () => {
          const r = new Response(make());
          return { type: r.headers.get("content-type"), text: await r.text() };
        }),
        request: await settle(async () => {
          const r = new Request("http://a/", { method: "POST", body: make() });
          return { type: r.headers.get("content-type"), text: await r.text() };
        }),
      };
    }
    return out;
  },
  "/request-relative-url": async () => settle(() => new Request("/relative").url),
  "/request-bad-url": async () => settle(() => new Request("http://").url),
  // A stream that is used as a body in each state it can be in.
  "/body-stream-states": async () => {
    const states = {
      fresh: () => stream("x"),
      locked: () => { const s = stream("x"); s.getReader(); return s; },
      "locked-and-read": async () => { const s = stream("xy"); const r = s.getReader(); await r.read(); return s; },
      released: () => { const s = stream("x"); s.getReader().releaseLock(); return s; },
      read: async () => { const s = stream("xy"); const r = s.getReader(); await r.read(); r.releaseLock(); return s; },
      drained: async () => { const s = stream("x"); const r = s.getReader(); await r.read(); await r.read(); r.releaseLock(); return s; },
      cancelled: async () => { const s = stream("x"); await s.cancel("no"); return s; },
      errored: async () => {
        return new ReadableStream({ start(c) { c.error(new Error("boom")); } });
      },
      "cancelled-then-released": async () => { const s = stream("x"); const r = s.getReader(); await r.cancel("no"); r.releaseLock(); return s; },
    };
    const out = {};
    for (const [name, make] of Object.entries(states)) {
      const request = await settle(async () => {
        const request = new Request("http://a/", { method: "POST", body: await make() });
        return await request.text();
      });
      const response = await settle(async () => await new Response(await make()).text());
      const sent = await settle(async () => {
        const body = await make();
        await fetch("http://127.0.0.1:1/", { method: "POST", body });
      });
      out[name] = { request, response, sent: sent.message ?? sent.value ?? sent.type };
    }
    return out;
  },
  // A stream that was cancelled after it had ended or failed is a used body.
  "/body-stream-cancelled-after-the-end": async () => {
    const make = {
      closed: async () => {
        const s = new ReadableStream({ start: (c) => c.close() });
        await s.cancel("done");
        return s;
      },
      bytes: async () => {
        const s = new ReadableStream({ type: "bytes", start: (c) => c.close() });
        await s.cancel("done");
        return s;
      },
      identity: async () => {
        const identity = new IdentityTransformStream();
        await identity.writable.getWriter().close();
        await identity.readable.cancel("done");
        return identity.readable;
      },
      errored: async () => {
        let controller;
        const s = new ReadableStream({ start: (c) => (controller = c) });
        controller.error(new Error("boom"));
        await s.cancel("done").catch(() => {});
        return s;
      },
    };
    const out = {};
    for (const [name, build] of Object.entries(make)) {
      out[name] = {
        request: await settle(async () => (await new Request("http://a/", { method: "POST", body: await build() }).text())),
        response: await settle(async () => await new Response(await build()).text()),
      };
    }
    return out;
  },
  // An abort while the body of an answer is read.
  "/abort-during-body-read": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
    const reader = response.body.getReader();
    const first = await reader.read();
    const started = Date.now();
    const next = reader.read();
    controller.abort(new Error("stop"));
    const outcome = await settle(() => next);
    return { first: first.done ? "done" : first.value.length, outcome, quick: Date.now() - started < 3000 };
  },
  "/abort-during-body-text": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
    const started = Date.now();
    const text = response.text();
    setTimeout(() => controller.abort("late"), 50);
    const outcome = await settle(() => text);
    return { outcome, quick: Date.now() - started < 3000 };
  },
  "/abort-between-reads": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
    const reader = response.body.getReader();
    await reader.read();
    controller.abort(new Error("between"));
    await new Promise((resolve) => setTimeout(resolve, 20));
    const started = Date.now();
    const outcome = await settle(() => reader.read());
    return { outcome, quick: Date.now() - started < 3000 };
  },
  // What a read fails with, for each kind of reason an abort can carry.
  "/abort-reasons": async () => {
    const out = {};
    const reasons = {
      error: () => new Error("an error"),
      "type-error": () => new TypeError("a type error"),
      string: () => "a string",
      undefined: () => undefined,
      number: () => 7,
      object: () => ({ a: 1 }),
      dom: () => new DOMException("a dom exception", "DataCloneError"),
      "dom-abort": () => new DOMException("stopped", "AbortError"),
      "dom-timeout": () => new DOMException("too slow", "TimeoutError"),
      range: () => new RangeError("a range error"),
      syntax: () => new SyntaxError("a syntax error"),
      reference: () => new ReferenceError("a reference error"),
      custom: () => new (class Custom extends Error { constructor(m) { super(m); this.name = "Custom"; } })("a custom error"),
      named: () => Object.assign(new Error("a named error"), { name: "Named" }),
      null: () => null,
      boolean: () => false,
      empty: () => "",
      "error-with-cause": () => new Error("outer", { cause: new Error("inner") }),
    };
    for (const [name, make] of Object.entries(reasons)) {
      for (const how of ["read", "text"]) {
        const controller = new AbortController();
        const reason = make();
        const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
        let pending;
        if (how === "read") {
          const reader = response.body.getReader();
          await reader.read();
          pending = reader.read();
        } else pending = response.text();
        controller.abort(reason);
        try {
          await pending;
          out[`${name}-${how}`] = "no error";
        } catch (error) {
          out[`${name}-${how}`] = {
            same: error === reason,
            type: error?.constructor?.name,
            name: error?.name,
            message: String(error?.message ?? error),
            cause: error?.cause === undefined ? undefined : String(error.cause?.message ?? error.cause),
          };
        }
      }
    }
    return out;
  },
  "/abort-with-no-reason": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
    const reader = response.body.getReader();
    await reader.read();
    const next = reader.read();
    controller.abort();
    const outcome = await settle(() => next);
    return { type: outcome.type, name: controller.signal.reason?.name };
  },
  // A body that was tee'd, and one that was cloned, both fail with the reason.
  "/abort-after-tee": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
    const [a, b] = response.body.tee();
    const reads = [a, b].map((branch) => {
      const reader = branch.getReader();
      return reader.read().then(() => reader.read());
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    controller.abort(new Error("tee"));
    return [await settle(() => reads[0]), await settle(() => reads[1])];
  },
  "/abort-after-clone": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
    const copy = response.clone();
    const first = response.text();
    const second = copy.text();
    await new Promise((resolve) => setTimeout(resolve, 20));
    controller.abort(new Error("clone"));
    return [await settle(() => first), await settle(() => second)];
  },
  // The answer to a request that was redirected: the signal is the caller's.
  "/abort-during-the-body-of-a-redirected-answer": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__to-slow", self.__origin), { signal: controller.signal });
    const reader = response.body.getReader();
    await reader.read();
    const next = reader.read();
    controller.abort(new Error("hop"));
    return { redirected: response.redirected, outcome: await settle(() => next) };
  },
  "/abort-after-the-body-ended": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__204x", self.__origin), { signal: controller.signal });
    const text = await response.text();
    controller.abort("after");
    return { text, again: await settle(() => response.text()) };
  },
  "/abort-before-the-first-read": async () => {
    const controller = new AbortController();
    const response = await fetch(new URL("/__slow", self.__origin), { signal: controller.signal });
    controller.abort("early");
    const started = Date.now();
    const outcome = await settle(() => response.text());
    return { outcome, quick: Date.now() - started < 3000 };
  },
};

export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    self.__origin = request.url;
    if (url.pathname === "/__204") return new Response(null, { status: 204 });
    if (url.pathname === "/__to-slow") {
      return new Response(null, { status: 302, headers: { location: "/__slow" } });
    }
    if (url.pathname === "/__204x") return new Response("whole");
    if (url.pathname === "/__slow") {
      return new Response(new ReadableStream({
        start(controller) { controller.enqueue(new TextEncoder().encode("first")); },
        pull() { return new Promise((resolve) => setTimeout(resolve, 20000)); },
      }));
    }
    if (url.pathname === "/__304") return new Response(null, { status: 304 });
    if (url.pathname === "/__deflated") {
      const compressed = new Response("payload payload payload").body
        .pipeThrough(new CompressionStream("deflate"));
      return new Response(compressed, { headers: { "content-encoding": "deflate" } });
    }
    const run = cases[url.pathname];
    if (run === undefined) return new Response("not found", { status: 404 });
    return Response.json(await run());
  },
};
