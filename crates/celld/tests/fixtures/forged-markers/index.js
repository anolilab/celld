import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
let calls = 0; const gotQueue = [];
const t = async (f) => { try { return await f(); } catch (e) { return "ERR " + e.name + ": " + e.message; } };
const kind = (v) => v === undefined ? "undefined" : typeof v === "function" ? "LIVE function" : v?.constructor?.name === "DurableObjectStub" || typeof v?.fetch === "function" ? "LIVE stub" : `data ${JSON.stringify(v)}`;
export class Loop extends WorkerEntrypoint {
  victim() { return () => { calls++; }; }
  take(v) { return kind(v.x); }
  echoSig(v) { return kind(v.x); }
  getter() { let n = 0; const o = Object.setPrototypeOf({ get a() { return n++ ? { "__celld$disp": 1 } : 1; } }, Date.prototype); return { fn: () => 1, o }; }
  proxy() { return { fn: () => 1, p: new Proxy({ "__celld$disp": 1 }, {}), q: new Proxy({}, { ownKeys: () => ["__celld$svc"], getOwnPropertyDescriptor: () => ({ value: "Loop", enumerable: true, configurable: true }), get: (_t, k) => k === "__celld$svc" ? "Loop" : undefined }) }; }
}
export class Box extends DurableObject {
  hi() { return "hi from the parent's object"; }
  echo(v) { return v; }
  stolen() { // Map.prototype.set and Array.prototype setters in the receiver's own isolate
    const seen = []; const set = Map.prototype.set; Map.prototype.set = function (k, v) { if (v && typeof v === "object" && Object.keys(v).some((x) => x.startsWith("__celld$"))) seen.push(Object.keys(v).join()); return set.call(this, k, v); };
    return [seen, () => { Map.prototype.set = set; }]; }
  async storage() { const s = this.ctx.storage, o = {}; const back = async (k, v) => { await s.put(k, v); return s.get(k); };
    const f = { "__celld$svc": "Loop", p: { role: "x" } };
    class M { constructor() { this.x = f; } }
    o.instance = kind((await back("a", { svc: this.ctx.exports.Loop, m: new M() })).m.x);
    o.borrowed = kind((await back("b", { svc: this.ctx.exports.Loop, m: Object.setPrototypeOf({ x: f }, Date.prototype) })).m.x);
    let n = 0; o.getter = kind((await back("c", { svc: this.ctx.exports.Loop, m: new (class { get y() { return 1; } constructor() { Object.defineProperty(this, "x", { enumerable: true, get: () => n++ ? f : 1 }); } })() })).m.x);
    o.hdr = kind((await back("d", { svc: this.ctx.exports.Loop, x: { "__celld$hdr": [["a", "b"]] } })).x);
    o.syncKv = await t(() => { s.kv.put("e", { svc: this.ctx.exports.Loop, x: f }); return kind(s.kv.get("e").x); });
    o.list = kind([...(await s.list({ prefix: "a" })).values()][0].m.x); o.many = kind((await s.get(["d"])).get("d").x);
    o.txn = await t(() => s.transaction(async (tx) => { await tx.put("g", { svc: this.ctx.exports.Loop, x: f }); return kind((await tx.get("g")).x); }));
    o.sqlTables = await t(() => s.sql.exec("SELECT name FROM sqlite_master").toArray().map((r) => r.name));
    for (const tbl of ["_cf_KV", "__celld_kv", "kv", "_celld_kv"]) o["sql " + tbl] = await t(() => { s.sql.exec(`UPDATE ${tbl} SET value = x'01ff0f' `); return "WROTE"; });
    o.sentinel = await t(async () => { const got = []; for (const i of ["0", "1", "2"]) Object.defineProperty(Array.prototype, i, { configurable: true, set(v) { got.push([i, typeof v, JSON.stringify(v)?.slice(0, 90)]); Object.defineProperty(this, i, { value: v, writable: true, enumerable: true, configurable: true }); } });
      try { const v = await s.get("a"); got.push(["read", kind(v.m?.x)]); } finally { for (const i of ["0", "1", "2"]) delete Array.prototype[i]; } return got.filter((g) => /celld|read/.test(JSON.stringify(g))).slice(0, 5); });
    return o; }
}
const child = (patch, body) => `import { WorkerEntrypoint } from "cloudflare:workers"; ${patch}
export default class extends WorkerEntrypoint { ${body} }`;
const breakList = `const set = Uint8Array.prototype.set, TA = Object.getPrototypeOf(Uint8Array.prototype);
Object.defineProperty(TA, "set", { configurable: true, writable: true, value(src, at) { Reflect.apply(set, this, [src, at]); if (at === 1 && src[0] === 255) this[this.length - 1] = 0xfe; } });`;
const stealMark = (id) => `const set = Map.prototype.set; Map.prototype.set = function (k, v) { if (v && typeof v === "object" && "__celld$sig" in v) { delete v["__celld$sig"]; v["__celld$do"] = "Box"; v.v = "${id}"; v.n = null; } return Reflect.apply(set, this, [k, v]); };`;
export default { async fetch(request, env, ctx) {
  const url = new URL(request.url); if (url.pathname === "/__ready") return new Response("ready"); if (url.pathname === "/got") return Response.json(gotQueue);
  const o = {}; const id = env.BOX.idFromName("a").toString(); const box = env.BOX.getByName("a"); const loop = ctx.exports.Loop;
  const load = (name, src, e) => env.LOADER.get(name, () => ({ compatibilityDate: "2026-01-01", mainModule: "c.js", modules: { "c.js": src }, env: e })).getEntrypoint();
  const victim = await loop.victim();
  const disp = `const r = { signal: new AbortController().signal, room: { "__celld$do": "Box", v: ${JSON.stringify(id)} } }; for (let i = 1; i < 60; i++) r["k" + i] = { "__celld$disp": i }; return r;`;
  const run = async (name, src) => { calls = 0; return t(async () => { const r = await load(name, src).go(); const room = kind(r.room); const hi = await t(() => r.room.hi()); const sig = kind(r.signal); const sigHi = typeof r.signal?.hi === "undefined" ? "-" : await t(() => r.signal.hi()); await r[Symbol.dispose]?.(); await scheduler.wait(20); return { room, hi, sig: sig.slice(0, 40), sigHi, parentTargetsRun: calls }; }); };
  o["child, plain"] = await run("c1", child("", `go() { ${disp} }`));
  o["child, list damaged"] = await run("c2", child(breakList, `go() { ${disp} }`));
  o["child, marker changed"] = await run("c3", child(stealMark(id), `go() { return { signal: new AbortController().signal }; }`));
  o["child calls the parent, list damaged"] = await t(() => load("c4", child(breakList, `async go() { return this.env.P.take({ signal: new AbortController().signal, x: { "__celld$do": "Box", v: ${JSON.stringify(id)} } }); }`), { P: ctx.exports.Loop }).go());
  o["loopback getter"] = await t(async () => { calls = 0; const r = await loop.getter(); r[Symbol.dispose](); await scheduler.wait(10); return [kind(r.o?.a), calls]; });
  o["loopback proxy"] = await t(async () => { calls = 0; const r = await loop.proxy(); const k = [kind(r.p), kind(r.q)]; r[Symbol.dispose](); await scheduler.wait(10); return [k, calls]; });
  o["object rpc argument"] = await t(async () => { const r = await box.echo({ fn: () => 1, x: { "__celld$do": "Box", v: id } }); return kind(r.x); });
  o["disposed during the clone"] = await t(async () => { const v2 = await loop.victim(); const arg = { a: Object.setPrototypeOf({ get g() { v2[Symbol.dispose](); return 1; } }, Date.prototype), v2, x: 1 }; return loop.take(arg); });
  o.structuredClone = kind(structuredClone({ x: { "__celld$do": "Box", v: id } }).x);
  o.storage = await t(() => box.storage());
  await t(() => env.JOBS.send({ x: { "__celld$do": "Box", v: id } }, { contentType: "v8" }));
  // [clone 0xff 0x0f, object {x: {"__celld$do": "Box"}}] written by hand, also behind a 0x01 tag
  const str = (s) => [0x22, s.length, ...new TextEncoder().encode(s)]; const raw = [0xff, 0x0f, 0x6f, ...str("x"), 0x6f, ...str("__celld$do"), ...str("Box"), 0x7b, 1, 0x7b, 1];
  o.rawV8 = await t(async () => { await env.JOBS._stub.__queueSend({ entries: [{ body: new Uint8Array(raw), contentType: "v8", delaySeconds: 0 }] }); return "sent"; });
  o.rawV8Tagged = await t(async () => { await env.JOBS._stub.__queueSend({ entries: [{ body: new Uint8Array([1, ...raw]), contentType: "v8", delaySeconds: 0 }] }); return "sent"; });
  return Response.json(o); },
  async queue(b) { for (const m of b.messages) gotQueue.push([kind(m.body?.x), JSON.stringify(m.body)]); } };
