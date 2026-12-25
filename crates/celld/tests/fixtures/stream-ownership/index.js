import { DurableObject } from "cloudflare:workers";

// An object that reads the bodies of the events that wait for it in one batch.
export class Host extends DurableObject {
  queue = [];
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/do/join") {
      return await new Promise((resolve) => this.queue.push({ request, resolve }));
    }
    if (path === "/do/run") {
      const lengths = [];
      for (const { request: held, resolve } of this.queue.splice(0)) {
        const length = (await held.text()).length;
        lengths.push(length);
        resolve(new Response("joined " + length));
      }
      return Response.json(lengths);
    }
    return new Response("not found", { status: 404 });
  }
}

const kept = {};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname.startsWith("/do/")) return env.HOST.getByName("h").fetch(request);
    // Holds its own streamed body unread for a while, then reads it.
    if (url.pathname === "/holder") {
      await new Promise((resolve) => setTimeout(resolve, 3000));
      const bytes = await request.arrayBuffer();
      return new Response(`held ${bytes.byteLength}`);
    }
    // Answers with its own body stream, after naming the stream the way a
    // script that read the name off a property would.
    if (url.pathname === "/forward") {
      const stream = request.body;
      const own = stream?.__celldStreamId;
      const shift = Number(url.searchParams.get("shift"));
      if (typeof own === "number") stream.__celldStreamId = own + shift;
      return new Response(stream);
    }
    // A request that waits for another to open a gate, then reads its own body.
    // The one that opens it goes on running, so the first resumes in its turn.
    if (url.pathname === "/gate-wait") {
      await new Promise((resolve) => { kept.open = resolve; });
      return new Response("gated " + (await request.text()).length);
    }
    if (url.pathname === "/gate-open") {
      kept.open();
      await new Promise((resolve) => setTimeout(resolve, 1500));
      return new Response("opened");
    }
    // A body that streams until its client goes.
    if (url.pathname === "/slow-out") {
      return new Response(new ReadableStream({
        async pull(controller) {
          controller.enqueue(new Uint8Array(65536));
          await new Promise((resolve) => setTimeout(resolve, 5));
        },
        cancel() { kept.cancelled = (kept.cancelled ?? 0) + 1; },
      }));
    }
    if (url.pathname === "/cancelled") return new Response(String(kept.cancelled ?? 0));
    return new Response("not found", { status: 404 });
  },
};
