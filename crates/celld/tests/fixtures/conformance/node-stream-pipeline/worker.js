// node:stream pipeline() with web streams in it: a web WritableStream or a
// TransformStream as the destination or in the middle, a web ReadableStream as
// the source, and what each does when it fails. Each route reports the outcome
// of the pipeline and what the destination saw, as JSON; a pipeline that does
// not settle shows as `hang`.
import { pipeline, Readable, Writable, PassThrough } from "node:stream";
import { pipeline as pipelineP } from "node:stream/promises";

const info = (e) => (e instanceof Error || (e && typeof e === "object" && "message" in e) ? `${e.name}${e.code ? "[" + e.code + "]" : ""}: ${e.message}` : String(e));
const race = (p) => Promise.race([p.then((v) => ({ ok: v === undefined ? "undef" : String(v) }), (e) => ({ err: info(e) })), new Promise((r) => setTimeout(() => r({ hang: true }), 400))]);
const cbp = (...streams) => new Promise((resolve, reject) => { try { pipeline(...streams, (e) => (e ? reject(e) : resolve())); } catch (e) { reject(e); } });
const show = (v) => (typeof v === "string" ? v : ArrayBuffer.isView(v) ? `bytes(${v.byteLength})` : JSON.stringify(v));
const enc = new TextEncoder();
const sinkWeb = (log, opts = {}) => new WritableStream({
  write(c) { log.push("w:" + show(c)); if (opts.throw) throw new Error("sink-threw"); },
  close() { log.push("close"); },
  abort(r) { log.push("abort:" + info(r)); },
});
const nodeSink = (log) => new Writable({ write(c, e, n) { log.push("nw:" + show(c)); n(); }, final(n) { log.push("nfinal"); n(); } });
const settle = async (name, out, fn, log) => { out[name] = { ...(await race(fn())), log: log.slice() }; };

const routes = {
  async "/to-web-writable"() {
    const out = {};
    for (const form of ["cb", "promise"]) {
      const log = [];
      const run = form === "cb" ? cbp : pipelineP;
      await settle(form, out, () => run(Readable.from(["a", "b"]), sinkWeb(log)), log);
    }
    {
      const log = [];
      await settle("bytes", out, () => pipelineP(Readable.from([enc.encode("xy")], { objectMode: false }), sinkWeb(log)), log);
    }
    {
      const log = [];
      await settle("objectMode", out, () => pipelineP(Readable.from([{ a: 1 }]), sinkWeb(log)), log);
    }
    {
      const log = [];
      await settle("sinkThrows", out, () => pipelineP(Readable.from(["a", "b"]), sinkWeb(log, { throw: true })), log);
    }
    {
      const log = [];
      const source = new Readable({ read() { this.destroy(new Error("src-broke")); } });
      await settle("sourceFails", out, () => pipelineP(source, sinkWeb(log)), log);
    }
    {
      const log = [];
      await settle("empty", out, () => pipelineP(Readable.from([]), sinkWeb(log)), log);
    }
    return Response.json(out);
  },

  async "/through-transform"() {
    const out = {};
    {
      const log = [];
      await settle("upper", out, () => pipelineP(Readable.from(["ab", "cd"]), new TransformStream({ transform(c, ctl) { ctl.enqueue(String(c).toUpperCase()); } }), nodeSink(log)), log);
    }
    {
      const log = [];
      await settle("identityToNode", out, () => pipelineP(Readable.from([enc.encode("hello")]), new IdentityTransformStream(), nodeSink(log)), log);
    }
    {
      const log = [];
      await settle("gzipToNode", out, () => pipelineP(Readable.from([enc.encode("hello hello hello")]), new CompressionStream("gzip"), nodeSink(log)), log);
      // How the compressed bytes are cut into chunks is not what is compared.
      const total = out.gzipToNode.log.reduce((sum, line) => sum + (/^nw:bytes\((\d+)\)$/.exec(line)?.[1] ?? 0) * 1, 0);
      out.gzipToNode.log = [`total:${total}`, out.gzipToNode.log.at(-1)];
    }
    {
      const log = [];
      await settle("transformErrors", out, () => pipelineP(Readable.from(["ab"]), new TransformStream({ transform() { throw new Error("t-threw"); } }), nodeSink(log)), log);
    }
    {
      const log = [];
      await settle("nodeThenWebThenNode", out, () => pipelineP(Readable.from(["x"]), new PassThrough(), new TransformStream(), nodeSink(log)), log);
    }
    return Response.json(out);
  },

  async "/transform-writable-only"() {
    const out = {};
    const log = [];
    const ts = new TransformStream();
    const reading = (async () => { const r = ts.readable.getReader(); const got = []; for (;;) { const { done, value } = await r.read(); if (done) return got; got.push(show(value)); } })();
    await settle("pipe", out, () => pipelineP(Readable.from(["p", "q"]), ts.writable), log);
    out.read = await Promise.race([reading, new Promise((r) => setTimeout(() => r("HANG"), 400))]);
    return Response.json(out);
  },

  async "/web-to-web"() {
    const out = {};
    {
      const log = [];
      await settle("readableToWritable", out, () => pipelineP(new ReadableStream({ start(c) { c.enqueue("q"); c.close(); } }), sinkWeb(log)), log);
    }
    {
      const log = [];
      await settle("readableThroughToWritable", out, () => pipelineP(new ReadableStream({ start(c) { c.enqueue("q"); c.close(); } }), new TransformStream(), sinkWeb(log)), log);
    }
    {
      const log = [];
      await settle("readableToNode", out, () => pipelineP(new ReadableStream({ start(c) { c.enqueue("q"); c.close(); } }), nodeSink(log)), log);
    }
    return Response.json(out);
  },

  // A function after a TransformStream reads what the transform emits; a
  // destination that is locked refuses the pipeline and the source is told.
  async "/function-and-locked"() {
    const out = {};
    const text = async (iterable) => { let all = ""; for await (const chunk of iterable) all += new TextDecoder().decode(chunk); return all; };
    {
      const log = [];
      await settle("functionAfterTransform", out, () => pipelineP(Readable.from([enc.encode("ab")]), new TransformStream(), async (iterable) => { log.push("saw:" + await text(iterable)); }), log);
    }
    {
      const log = [];
      await settle("functionBetweenTransforms", out, () => pipelineP(Readable.from([enc.encode("ab")]), new TransformStream(), async function* (iterable) { for await (const chunk of iterable) yield chunk; }, nodeSink(log)), log);
    }
    for (const kind of ["node", "web"]) {
      const log = [];
      const destination = sinkWeb(log);
      destination.getWriter();
      const source = kind === "node"
        ? Readable.from(["a"])
        : new ReadableStream({ start: (c) => c.enqueue("a"), cancel: (reason) => log.push("src cancel " + info(reason).message) });
      await settle(`lockedDestination ${kind} source`, out, () => pipelineP(source, destination), log);
    }
    return Response.json(out);
  },

  // A signal that aborts ends a pipeline whose source is idle, cancelling a web
  // source with the abort, in each place the signal can come.
  async "/abort-idle-source"() {
    const out = {};
    const idleWeb = (log) => new ReadableStream({ cancel: (reason) => log.push("src cancel " + info(reason).message) });
    for (const when of ["before", "later"]) {
      for (const destination of ["node", "web", "transform then node"]) {
        const log = [];
        const controller = new AbortController();
        if (when === "before") controller.abort();
        const target = destination === "web" ? sinkWeb(log) : nodeSink(log);
        const stages = destination === "transform then node" ? [new TransformStream(), target] : [target];
        const run = race(pipelineP(idleWeb(log), ...stages, { signal: controller.signal }));
        if (when === "later") setTimeout(() => controller.abort(), 20);
        out[`${when}, idle web source, ${destination}`] = { ...(await run), log: log.slice() };
      }
    }
    return Response.json(out);
  },

  // A pipeline of one stream, or none, is refused.
  async "/arguments"() {
    const out = {};
    const log = [];
    await settle("single", out, () => pipelineP(sinkWeb(log)), log);
    await settle("none", out, () => pipelineP(), log);
    return Response.json(out);
  },
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    const route = routes[pathname];
    if (!route) return new Response("not found", { status: 404 });
    try { return await route(); } catch (e) { return Response.json({ uncaught: info(e) }); }
  },
};
