import { DurableObject, RpcTarget } from "cloudflare:workers";

class Probe extends RpcTarget {
  ping() {
    return "pong";
  }
}

export class Cell extends DurableObject {
  held = null;

  // Keeps the stream it was given past the end of the call.
  hold(stream) {
    this.held = stream;
  }

  async readHeld() {
    return await new Response(this.held).text();
  }

  // Returns a stream that `waitUntil` work feeds for six seconds, after the
  // call has returned.
  export() {
    const encoder = new TextEncoder();
    let controller;
    const stream = new ReadableStream({
      start(c) {
        controller = c;
      },
    });
    this.ctx.waitUntil((async () => {
      for (let i = 0; i < 6; i++) {
        await new Promise((resolve) => setTimeout(resolve, 1000));
        controller.enqueue(encoder.encode(String(i)));
      }
      controller.close();
    })());
    return stream;
  }

  // Returns only a stub, and leaves `waitUntil` work that nothing settles.
  exportStub() {
    this.ctx.waitUntil(new Promise(() => {}));
    return new Probe();
  }

  // Starts reading B's stream and answers at once, so the read runs on after
  // this call, as long as the stream is fed.
  async startReading() {
    const stream = await this.env.CELL.getByName("source").export();
    this.read = "pending";
    new Response(stream).text().then(
      (text) => { this.read = text; },
      (error) => { this.read = "error: " + String(error && error.message || error); },
    );
    return "started";
  }

  readResult() {
    return this.read ?? "unset";
  }

  async useAndDropStub() {
    const source = this.env.CELL.getByName("source");
    const probe = await source.exportStub();
    const answer = await probe.ping();
    probe[Symbol.dispose]();
    return answer;
  }

  // Runs in a cell of its own, which shares an isolate with the cell it calls.
  async run() {
    const other = this.env.CELL.getByName("holder");
    let controller;
    const stream = new ReadableStream({
      start(c) {
        controller = c;
      },
    });
    await other.hold(stream);
    // The call has returned; the sender still feeds the stream.
    try {
      controller.enqueue(new TextEncoder().encode("sent after the call"));
      controller.close();
    } catch (error) {
      return "the sender's stream was cancelled: " + String(error && error.message || error);
    }
    try {
      return await other.readHeld();
    } catch (error) {
      return "error: " + String(error && error.message || error);
    }
  }
}

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === "/__ready") {
      return new Response("ready");
    }
    const path = new URL(request.url).pathname;
    if (path === "/exported-stream-start") {
      return new Response(await env.CELL.getByName("reader").startReading());
    }
    if (path === "/exported-stream-result") {
      return new Response(await env.CELL.getByName("reader").readResult());
    }
    if (path === "/exported-stub") {
      return new Response(await env.CELL.getByName("reader").useAndDropStub());
    }
    return new Response(await env.CELL.getByName("caller").run());
  },
};
