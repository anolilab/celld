// node:stream pipeline() with web streams in it: a web WritableStream or a
// TransformStream as the destination or in the middle, a web ReadableStream as
// the source, and what each does when it fails. Each route reports the outcome
// of the pipeline and what the destination saw, as JSON; a pipeline that does
// not settle shows as `hang`.
import { pipeline, Readable, Writable, Transform, PassThrough } from "node:stream";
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
