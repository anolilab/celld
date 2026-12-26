// Random sequences of operations on one stream: writes, closes, aborts, reads,
// cancels, and waits of different lengths, against a sink or source that
// answers at once, late, never, or with an error. A request posts a list of
// `{ kind, opts, ops }` cases and gets one result per case: a log of how each
// operation settled, in the order it did, and the operations still pending.
const enc = new TextEncoder();
const show = (v) => {
  if (v === undefined) return "undef";
  if (v instanceof Error || (v && typeof v === "object" && "message" in v)) return `${v.name}: ${v.message}`;
  if (ArrayBuffer.isView(v)) return v.byteLength === 2 && v[1] === 1 ? `bytes(2)<c${v[0]}>` : `bytes(${v.byteLength})`;
  if (Array.isArray(v)) return "[" + v.map(show).join(",") + "]";
  if (v && typeof v === "object") return JSON.stringify(v);
  return String(v);
};
const macro = (ms = 1) => new Promise((r) => setTimeout(r, ms));
const unhandled = [];
globalThis.addEventListener?.("unhandledrejection", (e) => { unhandled.push(show(e.reason)); });

async function run({ kind, opts = {}, ops }) {
  const log = [], open = new Map();
  let n = 0;
  const ev = (s) => log.push(s);
  const track = (name, fn) => {
    const id = `${n++}:${name}`;
    let p;
    try { p = fn(); } catch (e) { ev(`${id} threw ${show(e)}`); return; }
    if (!p || typeof p.then !== "function") { ev(`${id} = ${show(p)}`); return; }
    open.set(id, true);
    p.then((v) => { open.delete(id);
      if (v && typeof v === "object" && "done" in v) ev(`${id} ok ${v.done ? "done" : "value"} ${show(v.value)}`);
      else ev(`${id} ok${v === undefined ? "" : " " + show(v)}`); },
      (e) => { open.delete(id); ev(`${id} rej ${show(e)}`); });
  };
  let gateOpen; const gate = new Promise((r) => (gateOpen = r));
  const gates = [];
  const mode = (m, tag) => (arg) => {
    ev(`${tag}(${tag === "sinkwrite" || tag === "transform" || tag === "sinkabort" || tag === "srccancel" || tag === "tcancel" ? show(arg) : ""})`);
    if (m === "throw") throw new Error(tag + "-threw");
    if (m === "reject") return Promise.reject(new Error(tag + "-rejected"));
    if (m === "gate") return new Promise((r) => gates.push(r));
    if (m === "never") return new Promise(() => {});
    if (m === "async") return Promise.resolve();
  };
  let writable, readable, ctl, branches;
  if (kind === "ws") {
    const sink = {};
    sink.start = opts.start ? (c) => { ctl = c; return mode(opts.start, "start")(); } : undefined;
    if (!opts.start) delete sink.start;
    for (const [k, t] of [["write", "sinkwrite"], ["close", "sinkclose"], ["abort", "sinkabort"]])
      if (opts[k]) sink[k] = mode(opts[k], t);
    writable = new WritableStream(sink, { highWaterMark: opts.hwm ?? 1 });
  } else if (kind === "ts") {
    const t = {};
    if (opts.start) t.start = (c) => { ctl = c; return mode(opts.start, "start")(); };
    if (opts.transform) t.transform = (chunk, c) => { const r = mode(opts.transform, "transform")(chunk); const go = () => c.enqueue(chunk); if (r && r.then) return r.then(go); go(); };
    if (opts.flush) t.flush = mode(opts.flush, "flush");
    if (opts.cancel) t.cancel = mode(opts.cancel, "tcancel");
    const s = Object.keys(t).length ? new TransformStream(t, { highWaterMark: opts.hwm ?? 1 }, { highWaterMark: opts.rhwm ?? 0 }) : new TransformStream();
    ({ writable, readable } = s);
  } else if (kind === "id") ({ writable, readable } = new IdentityTransformStream());
  else if (kind === "fixed") ({ writable, readable } = new FixedLengthStream(opts.length ?? 6));
  else if (kind === "gzip") ({ writable, readable } = new CompressionStream("gzip"));
  else if (kind === "gunzip") ({ writable, readable } = new DecompressionStream("gzip"));
  else if (kind === "tenc") ({ writable, readable } = new TextEncoderStream());
  else if (kind === "rs" || kind === "tee") {
    let i = 0;
    const src = { start: (c) => { ctl = c; if (opts.start) return mode(opts.start, "start")(); } };
    if (opts.bytes) src.type = "bytes";
    if (opts.pull) src.pull = (c) => { ev("pull"); if (i++ > 20) return; if (opts.pull === "gate") return new Promise((r) => gates.push(() => { try { c.enqueue(enc.encode("p" + i)); } catch (e) { ev("enqueue threw " + show(e)); } r(); })); c.enqueue(enc.encode("p" + i)); };
    if (opts.cancel) src.cancel = mode(opts.cancel, "srccancel");
    readable = new ReadableStream(src);
    if (kind === "tee") branches = readable.tee();
  }
  let w = writable?.getWriter(), r = kind !== "tee" ? readable?.getReader() : undefined;
  let rs = branches ? branches.map((b) => b.getReader()) : [r, r];
  if (w) { track("closed", () => w.closed); track("ready", () => w.ready); }
  if (r) track("rclosed", () => r.closed);
  let k = 0;
  for (const op of ops) {
    k++;
    switch (op) {
      case "write": track(`write<c${k}>`, () => w.write(new Uint8Array([k, 1]))); break;
      case "bad": track("bad", () => w.write(42)); break;
      case "close": track("close", () => w.close()); break;
      case "abort": track("abort", () => w.abort(new Error("A" + k))); break;
      case "ready": track("ready", () => w.ready); break;
      case "closedp": track("closed", () => w.closed); break;
      case "size": ev("size " + show((() => { try { return w.desiredSize; } catch (e) { return e; } })())); break;
      case "relw": track("relw", () => { w.releaseLock(); w = writable.getWriter(); }); break;
      case "read": track("read", () => rs[0].read()); break;
      case "read2": track("read2", () => rs[1].read()); break;
      case "cancel": track("cancel", () => rs[0].cancel(new Error("C" + k))); break;
      case "cancel2": track("cancel2", () => rs[1].cancel(new Error("D" + k))); break;
      case "error": if (ctl) track("cerror", () => ctl.error(new Error("E" + k))); break;
      case "enqueue": if (ctl?.enqueue) track("enqueue", () => ctl.enqueue(new Uint8Array([1, 2]))); break;
      case "cclose": if (ctl?.close) track("cclose", () => ctl.close()); break;
      case "gate": { const g = gates.shift(); if (g) g(); break; }
      case "tick": await null; break;
      case "flip": for (let i = 0; i < 24; i++) await null; break;
      case "macro": await macro(); break;
    }
  }
  await macro(2); 
  await macro(2);
  return { log, pending: [...open.keys()] };
}

async function pipe({ src, dst, opts = {}, dopts = {}, abort }) {
  // One pipe: what the pipe says, what came out, what the source and sink heard.
  const log = [], out = [];
  let i = 0;
  const chunks = src.chunks ?? ["bytes", "bytes"];
  const make = (c) => c === "bytes" ? new Uint8Array([65 + i, 66]) : c === "str" ? "strchunk" : c === "num" ? 42 : c === "obj" ? { a: 1 } : c === "ab" ? new Uint8Array([1, 2, 3]).buffer : null;
  const source = new ReadableStream({
    async pull(c) {
      if (src.slow) await macro();
      if (i >= chunks.length) { if (src.end === "error") c.error(new Error("src-failed")); else if (src.end !== "open") c.close(); else await macro(1000); return; }
      const v = make(chunks[i]); i++; 
      c.enqueue(v);
    },
    cancel(r) { log.push("srccancel " + show(r)); },
  });
  let writable, readable;
  if (dst === "ws") writable = new WritableStream({ write(c) { log.push("sink " + show(c)); if (dopts.write === "throw") throw new Error("sink-threw"); }, abort(r) { log.push("sinkabort " + show(r)); if (dopts.abort === "throw") throw new Error("abort-threw"); }, close() { log.push("sinkclose"); } });
  else ({ writable, readable } = dst === "id" ? new IdentityTransformStream() : dst === "fixed" ? new FixedLengthStream(dopts.length ?? 4) : dst === "gzip" ? new CompressionStream("gzip") : dst === "gunzip" ? new DecompressionStream("gzip") : dst === "ts" ? new TransformStream() : dst === "tenc" ? new TextEncoderStream() : new TextDecoderStream());
  if (src.error) { }
  const ac = new AbortController();
  if (abort === "before") ac.abort(new Error("signal"));
  const o = { ...opts }; if (abort) o.signal = ac.signal;
  let result = "pending", read = "pending";
  const p = source.pipeTo(writable, o).then(() => { result = "ok"; }, (e) => { result = "rej " + show(e); });
  if (readable && !dopts.noread) {
    const r = readable.getReader();
    (async () => { try { let k = 0; for (;;) { const { done, value } = await r.read(); if (done) { read = "done"; break; } out.push(show(value)); if (dopts.cancelAfter && ++k >= dopts.cancelAfter) { await r.cancel(new Error("consumer")); read = "cancelled"; break; } } } catch (e) { read = "rej " + show(e); } })();
  }
  if (abort === "mid") { await macro(1); ac.abort(new Error("signal")); }
  await macro(30);
  return { result, read, out: dst === "gzip" ? out.length > 0 : out, log };
}
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/unhandled") { const u = unhandled.splice(0); return Response.json(u); }
    const cases = await request.json();
    const out = [];
    for (const c of cases) {
      const before = unhandled.length;
      let r; try { r = c.type === "pipe" ? await pipe(c) : await run(c); } catch (e) { r = { uncaught: show(e) }; }
      await macro(0);
      r.unhandled = unhandled.splice(0).length;
      out.push(r);
    }
    return Response.json(out);
  },
};
