// Objects of one isolate that stream to each other while another fills the heap.
import { DurableObject } from "cloudflare:workers";

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// What a holder fetched and has not read, kept where only its isolate reaches it.
const held = [];

export class Far extends DurableObject {
  async fetch(request) {
    if (new URL(request.url).pathname.endsWith("/stream")) {
      let sent = 0;
      return new Response(
        new ReadableStream({
          async pull(controller) {
            await pause(100);
            if (sent++ === 100) return controller.close();
            controller.enqueue(new TextEncoder().encode("x"));
          },
        }),
      );
    }
    return new Response("far");
  }
}

export class Holder extends DurableObject {
  async fetch() {
    const far = this.env.FAR.get(this.env.FAR.idFromName("far"));
    held.push(await far.fetch("http://far/stream"));
    return new Response("held");
  }
}

export class Grower extends DurableObject {
  async fetch() {
    for (const a = []; ; ) a.push({});
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    // A stateless handler, in an isolate of its own: a slow body of forty chunks
    // from script, and a loop that fills the heap.
    if (url.pathname === "/stateless/stream") {
      let sent = 0;
      return new Response(
        new ReadableStream({
          async pull(controller) {
            await pause(100);
            if (sent++ === 40) return controller.close();
            controller.enqueue(new TextEncoder().encode("x"));
          },
        }),
      );
    }
    if (url.pathname === "/stateless/grow") {
      for (const a = []; ; ) a.push({});
    }
    const [, kind, name] = url.pathname.split("/");
    const binding = { far: env.FAR, hold: env.HOLDER, grow: env.GROWER }[kind];
    if (!binding) return new Response("not found", { status: 404 });
    return binding.get(binding.idFromName(name ?? "x")).fetch(request);
  },
};
