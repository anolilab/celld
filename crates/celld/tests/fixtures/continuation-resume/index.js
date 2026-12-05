// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
import { DurableObject } from "cloudflare:workers";

// Starts a task loop in the constructor without keeping that event alive. A
// later event resolves the gate the loop waits on, and the continuation must
// then still call another object and make an input-gated storage write.
export class Repro extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.results = [];
    this.job = new Promise((resolve) => {
      this.resolveJob = resolve;
    });
    state.blockConcurrencyWhile(async () => {
      void this.runJob();
    });
  }

  async runJob() {
    try {
      await this.job;
      this.results.push("awaited");
      // A real subrequest from the resumed continuation, to another object
      // so the test needs no network.
      await this.env.REPRO.get(this.env.REPRO.idFromName("callee")).fetch(
        "http://do/plain",
      );
      this.results.push("called");
      await this.ctx.storage.put("result", "ok");
      this.results.push("stored");
    } catch (error) {
      this.results.push(`error: ${error.message}`);
    }
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/resolve") {
      this.resolveJob();
      return Response.json({ resolved: true });
    }
    if (url.pathname === "/log") {
      return Response.json(this.results);
    }
    if (url.pathname === "/plain") {
      return new Response("plain");
    }
    return new Response("ok");
  }
}

export default {
  fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    return env.REPRO.get(env.REPRO.idFromName("repro")).fetch(request);
  },
};
