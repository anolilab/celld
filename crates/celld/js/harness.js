// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// The DO object model and the Cloudflare-compatible runtime surface, run
// once per isolate by `js.rs::install_harness` after the Web-API prelude.
// Lived as a 4,000-line raw string inside js.rs until 2026-07-29; it is a
// JavaScript program and belongs in a .js file, like the rest of src/js/.
// The tables below, which hold routes, stubs, gates and host ids, are read and
// written only through these captured primitives. Application code runs in
// this realm and can replace the methods of the collection prototypes; a call
// through a prototype would pass the table itself to that code. The host
// checks each route it receives as well (see `scoping.rs`).
const __primReflectApply = Reflect.apply;
const __primReflectGet = Reflect.get;
const __primReflectHas = Reflect.has;
const __primFunctionBind = Function.prototype.bind;
const __primFreeze = Object.freeze;
const __primWeakMapGet = WeakMap.prototype.get;
const __primWeakMapHas = WeakMap.prototype.has;
const __primWeakMapSet = WeakMap.prototype.set;
const __weakGet = (map, key) => __primReflectApply(__primWeakMapGet, map, [key]);
const __weakHas = (map, key) => __primReflectApply(__primWeakMapHas, map, [key]);
const __weakSet = (map, key, value) =>
  __primReflectApply(__primWeakMapSet, map, [key, value]);
// The same for the Map, Set and WeakSet tables that hold host ids, stubs and
// gates. A snapshot of a table is taken through `forEach`, which hands each
// entry to a callback without the iterator protocol, and is read by index.
const __primMapGet = Map.prototype.get;
const __primMapSet = Map.prototype.set;
const __primMapHas = Map.prototype.has;
const __primMapDelete = Map.prototype.delete;
const __primMapForEach = Map.prototype.forEach;
const __primMapSize = Object.getOwnPropertyDescriptor(Map.prototype, "size").get;
const __primSetAdd = Set.prototype.add;
const __primSetHas = Set.prototype.has;
const __primSetDelete = Set.prototype.delete;
const __primSetForEach = Set.prototype.forEach;
const __primSetSize = Object.getOwnPropertyDescriptor(Set.prototype, "size").get;
const __primMapClear = Map.prototype.clear;
const __primWeakSetAdd = WeakSet.prototype.add;
const __primWeakSetHas = WeakSet.prototype.has;
// Appending to an array with `array[array.length] = value` or `push` looks the
// index or the method up on the prototype chain, which a script can have given
// an accessor or a replacement, so a value that carries a stub, a record or a
// route is added by defining the element on the array itself, with a
// descriptor that has no prototype to inherit a getter or a setter from.
const __primDefineProperty = Reflect.defineProperty;
const __append = (array, value) => {
  __primDefineProperty(array, array.length, {
    __proto__: null, value, writable: true, enumerable: true, configurable: true,
  });
  return array;
};
const __mapGet = (map, key) => __primReflectApply(__primMapGet, map, [key]);
const __mapSet = (map, key, value) => {
  __primReflectApply(__primMapSet, map, [key, value]);
  return map;
};
const __mapHas = (map, key) => __primReflectApply(__primMapHas, map, [key]);
const __mapDelete = (map, key) => __primReflectApply(__primMapDelete, map, [key]);
const __mapSize = (map) => __primReflectApply(__primMapSize, map, []);
const __mapClear = (map) => __primReflectApply(__primMapClear, map, []);
const __mapEntries = (map) => {
  const out = [];
  __primReflectApply(__primMapForEach, map, [(value, key) => {
    __append(out, [key, value]);
  }]);
  return out;
};
const __mapValues = (map) => {
  const out = [];
  __primReflectApply(__primMapForEach, map, [(value) => { __append(out, value); }]);
  return out;
};
const __setAdd = (set, value) => {
  __primReflectApply(__primSetAdd, set, [value]);
  return set;
};
const __setHas = (set, value) => __primReflectApply(__primSetHas, set, [value]);
const __setDelete = (set, value) => __primReflectApply(__primSetDelete, set, [value]);
const __setSize = (set) => __primReflectApply(__primSetSize, set, []);
const __setValues = (set) => {
  const out = [];
  __primReflectApply(__primSetForEach, set, [(value) => { __append(out, value); }]);
  return out;
};
const __wsetAdd = (set, value) => {
  __primReflectApply(__primWeakSetAdd, set, [value]);
  return set;
};
const __wsetHas = (set, value) => __primReflectApply(__primWeakSetHas, set, [value]);
// The host that a request to a container port names, which only the harness
// sets: the `Host` a script gives an outbound request is not sent. A request
// copied from one that has an entry has it too, so a Worker that wraps `fetch`
// and clones what it is given still reaches the container's own virtual host.
const __containerHosts = new WeakMap();
function __bodyBytes(body) {
  if (body == null) return new Uint8Array();
  if (body && body.__celldBodyBytes instanceof Uint8Array)
    return body.__celldBodyBytes.slice();
  if (body instanceof ArrayBuffer) return new Uint8Array(body.slice(0));
  if (ArrayBuffer.isView(body))
    return new Uint8Array(body.buffer, body.byteOffset, body.byteLength).slice();
  // A template, not `String`: a symbol is no body, as in workerd.
  return new TextEncoder().encode(`${body}`);
}
// Whether a body that is none of the typed ones is turned into a string, and so
// gives the content type of one: not bytes, not a stream, not what carries its
// own type.
const __givesTextType = (body, stream, typed) =>
  body != null && stream === null && typed === null &&
  !(body instanceof ArrayBuffer) && !ArrayBuffer.isView(body) &&
  !(body.__celldBodyBytes instanceof Uint8Array);
// Bodies that carry their own Content-Type. A Blob's is its `type`, a
// FormData serializes to multipart with a generated boundary, and a
// URLSearchParams to urlencoded. Returns null for every other body so the
// caller falls through to __bodyBytes. Blob, File, FormData and
// URLSearchParams are all installed later in this file; this runs per
// request, long after that.
function __typedBody(body) {
  if (body == null || typeof body !== "object") return null;
  if (globalThis.Blob && body instanceof Blob)
    return { bytes: body._bytes.slice(), type: body.type };
  if (globalThis.FormData && body instanceof FormData)
    return __multipartBody(body);
  if (globalThis.URLSearchParams && body instanceof URLSearchParams)
    return {
      bytes: new TextEncoder().encode(String(body)),
      type: "application/x-www-form-urlencoded;charset=UTF-8",
    };
  return null;
}
// The WHATWG escape for a multipart field name or filename. It is one-way:
// a parser does not undo it, so a name containing a quote round-trips as
// `%22` rather than the original character.
function __mimeEscape(value) {
  value = String(value);
  // A trailing backslash would escape the closing quote of the parameter and
  // run the header into the part body, so it is refused rather than encoded.
  // Workerd refuses it with this exact message.
  if (value.endsWith("\\"))
    throw new TypeError("Name or filename can't end with backslash");
  return value
    .replace(/\n/g, "%0A").replace(/\r/g, "%0D").replace(/"/g, "%22");
}
// Serialize a FormData into a multipart/form-data body. The boundary must
// not occur in any part; 16 random bytes make that collision unreachable,
// and the delimiter stays unquoted so a `boundary=` parameter needs no
// quoting.
function __multipartBody(form) {
  const random = new Uint8Array(16);
  if (globalThis.crypto && crypto.getRandomValues) crypto.getRandomValues(random);
  else for (let i = 0; i < random.length; i++)
    random[i] = Math.floor(Math.random() * 256);
  const boundary = "----celldFormBoundary" +
    Array.from(random, (byte) => byte.toString(16).padStart(2, "0")).join("");
  const encoder = new TextEncoder();
  const chunks = [];
  for (const [name, value] of form) {
    let header = `--${boundary}\r\nContent-Disposition: form-data; name="${
      __mimeEscape(name)
    }"`;
    if (value instanceof Blob) {
      header += `; filename="${__mimeEscape(value.name)}"`;
      header += `\r\nContent-Type: ${value.type || "application/octet-stream"}`;
    }
    chunks.push(encoder.encode(`${header}\r\n\r\n`));
    chunks.push(value instanceof Blob ? value._bytes : encoder.encode(value));
    chunks.push(encoder.encode("\r\n"));
  }
  chunks.push(encoder.encode(`--${boundary}--\r\n`));
  let total = 0;
  for (const chunk of chunks) total += chunk.byteLength;
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { bytes, type: `multipart/form-data; boundary=${boundary}` };
}
function __chunkBytes(chunk) {
  if (chunk instanceof ArrayBuffer) return new Uint8Array(chunk);
  if (ArrayBuffer.isView(chunk))
    return new Uint8Array(
      chunk.buffer, chunk.byteOffset, chunk.byteLength);
  throw new TypeError(
    "Iterable bodies must produce ArrayBuffer or " +
    "ArrayBufferView chunks");
}
// Workerd's "gen" bodies: async iterables become a body stream;
// sync iterables of buffers/views concatenate eagerly. Called only
// for object bodies that are not streams or Blobs -- an object with
// a custom toString/@@toPrimitive stringifies instead, unless it is
// an array or async-iterable (Workerd's precedence). Returns null
// for the string-coercion path.
function __iterableBody(body) {
  if (body instanceof ArrayBuffer || ArrayBuffer.isView(body))
    return null;
  const asyncIter = body[Symbol.asyncIterator];
  if (typeof asyncIter === "function") {
    const iterator = asyncIter.call(body);
    return new ReadableStream({
      async pull(controller) {
        const result = await iterator.next();
        if (result.done) { controller.close(); return; }
        controller.enqueue(__chunkBytes(result.value));
      },
      cancel(reason) {
        if (typeof iterator.return === "function")
          iterator.return(reason);
      },
    }, { highWaterMark: 0 });
  }
  if (!Array.isArray(body) &&
      (body.toString !== Object.prototype.toString ||
       body[Symbol.toPrimitive] !== undefined))
    return null;
  if (typeof body[Symbol.iterator] !== "function") return null;
  const chunks = [];
  let length = 0;
  for (const chunk of body) {
    if (!(chunk instanceof ArrayBuffer) && !ArrayBuffer.isView(chunk))
      return null;
    const view = __chunkBytes(chunk);
    chunks.push(view);
    length += view.byteLength;
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const view of chunks) {
    bytes.set(view, offset);
    offset += view.byteLength;
  }
  return bytes;
}
// Drain a Request/Response body stream, caching the result on the
// instance so later consumers see the materialized bytes.
async function __drainBody(target) {
  const chunks = [];
  let length = 0;
  const reader = target.body.getReader();
  for (;;) {
    const result = await reader.read();
    if (result.done) break;
    chunks.push(result.value);
    length += result.value.byteLength;
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  target._bodyBytes = bytes;
  // text() memoizes into _body on demand. Decoding here charges every
  // binary passthrough the cost of a string it never reads.
  target._body = undefined;
  return bytes;
}
class CelldBodyStream extends ReadableStream {
  constructor(owner) {
    // Couple the stream to its buffered owner, so _bodyBytes and the stream
    // cannot be installed from different arrays. Copying the owner's bytes
    // again here doubles the external memory held for every constructed body.
    if (!(owner instanceof globalThis.Request) &&
        !(owner instanceof __Response))
      throw new TypeError("CelldBodyStream requires a buffered body owner");
    const bytes = owner._bodyBytes;
    if (!(bytes instanceof Uint8Array))
      throw new TypeError("CelldBodyStream owner requires buffered body bytes");
    const st = { bytes, off: 0 };
    super({
      pull(controller) {
        if (st.off >= st.bytes.byteLength) {
          controller.close();
          return;
        }
        const end = Math.min(st.off + 64 * 1024, st.bytes.byteLength);
        controller.enqueue(st.bytes.subarray(st.off, end));
        st.off = end;
      },
    }, { highWaterMark: 0 });
    this._st = st;
    this.__celldBodyBytes = bytes;
    // Known length, so re-using this stream as a subrequest body
    // still advertises Content-Length.
    this._expectedLength = bytes.byteLength;
  }
  get __celldBodyText() { return new TextDecoder().decode(this.__celldBodyBytes); }
  // Workerd body streams are internal streams, so BYOB readers
  // work on them. Naming ReadableStreamBYOBReader compiles the
  // lazy byte-stream prelude; a worker that never asks for byob
  // mode never pays for it.
  getReader(options) {
    if (options !== undefined && options !== null &&
        options.mode !== undefined) {
      if (String(options.mode) !== "byob")
        throw new TypeError(`Invalid reader mode '${options.mode}'`);
      if (this._ictl === undefined)
        this._ictl = ReadableStreamBYOBReader._buffered(this._st);
      return new ReadableStreamBYOBReader(this);
    }
    return super.getReader(options);
  }
  // Cancelling a body stream poisons later consumption: text()
  // and friends reject, as they would over a real socket.
  _cancel(reason) {
    this._cancelled = true;
    return super._cancel(reason);
  }
}
// The host stream behind a body stream, kept where no script can write it: a
// property of the stream would be one a script could set to name another
// stream. Only a stream this constructor made has an entry.
const __hostStreamIds = new WeakMap();
const __hostStreamId = (stream) => __weakGet(__hostStreamIds, stream);
__celld.__hostStreamId = __hostStreamId;
// What a read of a body stream fails with when its signal aborts: not the
// reason itself but an error made from it, as workerd carries it out of the
// connection. A DOMException and the standard error types keep their kind,
// anything else is an `Error` that says what it was. With
// `enhanced_error_serialization` a name and a cause survive too, and an object
// is copied.
const __bodyAbortError = (reason) => {
  const enhanced = __cell.compat.enhancedErrorSerialization;
  if (reason instanceof DOMException)
    return new DOMException(reason.message, reason.name);
  if (reason instanceof Error) {
    const Kind = reason instanceof TypeError ? TypeError
      : reason instanceof RangeError ? RangeError
      : reason instanceof SyntaxError ? SyntaxError
      : reason instanceof ReferenceError ? ReferenceError
      : reason instanceof EvalError ? EvalError
      : reason instanceof URIError ? URIError : undefined;
    const named = reason.name !== undefined && reason.name !== "Error" && Kind === undefined;
    const error = new (Kind ?? Error)(
      named && !enhanced ? `${reason.name}: ${reason.message}` : reason.message);
    if (enhanced) {
      if (named) Object.defineProperty(error, "name", {
        value: reason.name, writable: true, configurable: true,
      });
      if (reason.cause !== undefined)
        Object.defineProperty(error, "cause", {
          value: __bodyAbortError(reason.cause), writable: true, configurable: true,
        });
    }
    return error;
  }
  if (reason !== null && typeof reason === "object") {
    if (enhanced) {
      try { return structuredClone(reason); } catch { /* not cloneable */ }
    }
    return new Error(`#<${reason.constructor?.name ?? "Object"}>`);
  }
  return new Error(String(reason));
};
// The signal that ends a body stream of a fetch: what is read from it after
// the signal aborts fails with the reason. The stream is remembered with it,
// to move it to the copies when the stream is tee'd.
const __bodySignals = new WeakMap();
// A body that nobody reads or cancels never ends, so the listener it put on a
// long-lived signal would stay as long as the signal does. The listener holds
// the stream only weakly, and this takes it off the signal once the stream has
// been collected.
const __bodyListenerRelease = new FinalizationRegistry(
  ({ signal, listener }) => signal.removeEventListener("abort", listener));
const __bodyListenerFinalize = FinalizationRegistry.prototype.register;
const __bodyListenerForget = FinalizationRegistry.prototype.unregister;
class CelldHttpBodyStream extends ReadableStream {
  constructor(streamId, signal) {
    const id = Number(streamId);
    let listener;
    const token = {};
    // The stream has ended, failed or been cancelled: the signal no longer
    // matters to it, and does not hold it.
    const detach = () => {
      if (listener === undefined) return;
      signal.removeEventListener("abort", listener);
      listener = undefined;
      __primReflectApply(__bodyListenerForget, __bodyListenerRelease, [token]);
    };
    super({
      start(controller) {
        if (signal === undefined) return;
        if (signal.aborted) {
          __http_stream_abort(id);
          controller.error(__bodyAbortError(signal.reason));
          return;
        }
        const weak = new WeakRef(controller);
        listener = () => {
          listener = undefined;
          __http_stream_abort(id);
          weak.deref()?.error(__bodyAbortError(signal.reason));
        };
        signal.addEventListener("abort", listener, { once: true });
      },
      async pull(controller) {
        // A chunk arrives as a Uint8Array. The host moves it in without
        // a copy. The end of the stream arrives as a string.
        let chunk;
        try {
          chunk = await __http_stream_read(id);
        } catch (error) {
          // The signal aborted while this read waited: its reason has failed
          // the stream, and the host's answer to the cancel is not news.
          if (controller.desiredSize === null) return;
          detach();
          throw error;
        }
        if (controller.desiredSize === null) return;
        if (typeof chunk === "string") {
          detach();
          controller.close();
        } else controller.enqueue(chunk);
      },
      cancel() {
        detach();
        __http_stream_cancel(id);
      },
    }, { highWaterMark: 0 });
    __weakSet(__hostStreamIds, this, id);
    if (signal !== undefined) {
      __weakSet(__bodySignals, this, { signal, detach });
      if (listener !== undefined)
        __primReflectApply(
          __bodyListenerFinalize, __bodyListenerRelease,
          [this, { signal, listener }, token]);
    }
  }
  tee() {
    if (this.locked) throw new TypeError("ReadableStream is locked");
    this._locked = true;
    this._disturbed = true;
    // The signal ends the two copies from here on, and no longer this stream.
    const held = __weakGet(__bodySignals, this);
    held?.detach();
    const [left, right] = JSON.parse(
      __http_stream_tee(__hostStreamId(this)),
    );
    return [left, right].map((id) => {
      const branch = new CelldHttpBodyStream(id, held?.signal);
      branch._expectedLength = this._expectedLength;
      return branch;
    });
  }
}
// The body stream of a message that states its length, so that a body passed on
// is framed by that length. `headers` is a name/value list or its JSON.
const __statedLengthStream = (streamId, headers, signal) => {
  const stream = new CelldHttpBodyStream(streamId, signal);
  const list = typeof headers === "string" ? JSON.parse(headers) : headers;
  const stated = (list ?? []).find(
    ([name]) => name.toLowerCase() === "content-length");
  if (stated !== undefined && /^[0-9]+$/.test(stated[1]))
    stream._expectedLength = Number(stated[1]);
  return stream;
};
// Body streams expose the standard constructor to consumers. In particular,
// the Python Workers SDK validates JS body types by constructor.name.
// Keep the internal prototypes and their specialized read/tee behavior.
for (const bodyStream of [CelldBodyStream, CelldHttpBodyStream]) {
  Object.defineProperty(bodyStream.prototype, "constructor", {
    value: ReadableStream, writable: true, configurable: true,
  });
}
// Whether a Body has been read, partly or whole, by text() and its kin or
// through a reader: the standard `bodyUsed`.
function __bodyIsUsed(owner) {
  return owner._bodyUsed || (owner.body !== null && owner.body._disturbed === true);
}
// The inits that only the harness builds: a trusted one is made from a message
// that already exists, so its status is not checked again; a lent one makes a
// copy that leaves the body of the message it copies where it was. They are
// remembered here, by identity, and not by a key on the init: a script cannot
// name this table, and an init that it builds is neither.
const __trustedInits = new WeakSet();
const __lentInits = new WeakSet();
const __inInits = (set, init) => __primReflectApply(__primWeakSetHas, set, [init]);
const __markInit = (set, init) => {
  __primReflectApply(__primWeakSetAdd, set, [init]);
  return init;
};
const __trusted = (init) => __markInit(__trustedInits, init);
const __lent = (init) => __markInit(__lentInits, init);
const __DISTURBED_BODY_MESSAGE =
  "This ReadableStream is disturbed (has already been read from), and " +
  "cannot be used as a body.";
const __LOCKED_BODY_MESSAGE =
  "This ReadableStream is locked to a reader, and cannot be used as a body.";
// A stream that is held by a reader, or was read from in part or cancelled, is
// not one to send or to answer with.
function __checkBodyStream(stream) {
  if (stream._disturbed === true) throw new TypeError(__DISTURBED_BODY_MESSAGE);
  if (stream.locked) throw new TypeError(__LOCKED_BODY_MESSAGE);
}
// The statuses whose answer has no body, as in workerd, whoever answers.
const __hasNoBody = (status) => status === 204 || status === 205 || status === 304;
// The body of an answer that the host hands over, or null for such a status.
const __answerBody = (r) => {
  if (__hasNoBody(r.status)) {
    if (r.streamId !== undefined) __http_stream_cancel(r.streamId);
    return null;
  }
  if (r.streamId !== undefined) return new CelldHttpBodyStream(r.streamId);
  return r.body !== undefined ? r.body : Uint8Array.from(r.bodyBytes || []);
};
const __BODY_USED_MESSAGE =
  "Body has already been used. It can only be used once. " +
  "Use tee() first if you need to read it twice.";
// A body is read once: the first of text(), json(), arrayBuffer(), bytes(),
// blob() and formData() takes it. A message with no body has none to take.
function __takeBody(owner) {
  if (owner.body === null) return;
  if (__bodyIsUsed(owner)) throw new TypeError(__BODY_USED_MESSAGE);
  owner.bodyUsed = true;
}
// What clone() hands the copy. A buffered body is shared; a streaming body is
// teed, the original keeping one branch. Refuses a body that was read or is
// held by a reader, with the message of workerd's.
function __cloneBody(owner) {
  if (__bodyIsUsed(owner) || (owner.body !== null && owner.body.locked))
    throw new TypeError("This ReadableStream is currently locked to a reader,");
  if (owner.body === null) return null;
  if (owner._bodyBytes !== null) return owner._bodyBytes;
  const [kept, copy] = owner.body.tee();
  owner.body = kept;
  return copy;
}
const __bodyUsedAccessor = {
  get() { return __bodyIsUsed(this); },
  // Not an assignment: a script may have frozen the object, and its body is
  // still read, as workerd reads it.
  set(value) { Reflect.set(this, "_bodyUsed", Boolean(value)); },
  configurable: true,
  enumerable: true,
};
// The content type that a string body gives its message.
const __TEXT_CONTENT_TYPE = "text/plain;charset=UTF-8";
const __PLAIN_TEXT_HEADERS = [["content-type", __TEXT_CONTENT_TYPE]];
const __PLAIN_TEXT_HEADERS_JSON = JSON.stringify(__PLAIN_TEXT_HEADERS);
const __headersDefaultType = __celld.__headersDefaultType;
const __headersOnlyDefaultType = __celld.__headersOnlyDefaultType;
const __INVALID_STATUS_TEXT = /[\u0000-\u0008\u000a-\u001f\u007f]/;
// The status of a Response as the `unsigned short` of its dictionary: the
// integer part, modulo 65536.
const __statusCode = (value) => {
  const number = Math.trunc(Number(value));
  return Number.isFinite(number) ? ((number % 65536) + 65536) % 65536 : 0;
};
const __checkResponseStatus = (status, hasBody, hasSocket) => {
  if (status === 101 && hasSocket) return;
  if (status < 200 || status > 599)
    throw new RangeError(
      "Responses may only be constructed with status codes in the range 200 " +
      "to 599, inclusive.");
  if (hasBody && (status === 204 || status === 205 || status === 304))
    throw new TypeError(
      "Response with null body status (101, 204, 205, or 304) cannot have a " +
      "body.");
};
globalThis.Response = class Response {
  constructor(body, init = {}) {
    // Streaming/iterable detection runs only for object bodies, so
    // the common string path skips every instanceof below.
    let stream = null;
    let typed = null;
    if (body !== null && typeof body === "object") {
      if (body instanceof ReadableStream) stream = body;
      else if ((typed = __typedBody(body)) !== null) { /* bytes and type */ }
      else {
        const iterable = __iterableBody(body);
        if (iterable instanceof ReadableStream) stream = iterable;
        else if (iterable !== null) body = iterable;
      }
    }
    if (stream !== null && !__inInits(__trustedInits, init)) __checkBodyStream(stream);
    this._bodyBytes = stream !== null
      ? null
      : typed ? typed.bytes : __bodyBytes(body);
    // Never decoded eagerly: a whole-body UTF-8 decode costs seconds for a
    // large binary body (an archive, a git pack) and can exceed V8's string
    // length. On Response the field is deliberately write-only -- text()
    // decodes fresh from _bodyBytes and only Request.text() memoizes into
    // _body -- but the assignment stays: __drainBody and __adoptBody assign
    // _body on both classes, so defining it here keeps the hidden-class
    // shape stable. Do not add a Response reader; do not "simplify" this
    // away.
    this._body = undefined;
    // Hono rebuilds a response after middleware with
    // `new Response(response.body, response)`; the held stream (or a
    // fresh CelldBodyStream) preserves the payload across that
    // standard clone shape.
    this.body = body == null
      ? null
      : stream !== null
        ? stream
        : new CelldBodyStream(this);
    this.status = init.status === undefined ? 200 : __statusCode(init.status);
    // A 200 passes every check, and is nearly every answer.
    if (this.status !== 200 && !__inInits(__trustedInits, init)) {
      __checkResponseStatus(this.status, body != null, init.webSocket != null);
    }
    this.statusText = init.statusText === undefined ? "" : String(init.statusText);
    if (this.statusText !== "" && __INVALID_STATUS_TEXT.test(this.statusText))
      throw new TypeError("Invalid statusText");
    this.headers = new Headers(init.headers);
    if (typed && typed.type && !this.headers.has("content-type"))
      this.headers.set("content-type", typed.type);
    else if (__givesTextType(body, stream, typed)) {
      // With no headers given there is none to name a type: the list takes it
      // when something reads or changes the headers, and not before.
      if (init.headers === undefined) __headersDefaultType(this.headers);
      else if (!this.headers.has("content-type"))
        this.headers.set("content-type", __TEXT_CONTENT_TYPE);
    }
    this.webSocket = init.webSocket ?? null;
    this._wsTarget = init.__wsTarget || init._wsTarget || null;
    this.ok = this.status >= 200 && this.status <= 299;
    this.redirected = false;
    this.type = "default";
    this.url = "";
    this._bodyUsed = false;
    if (init.cf !== undefined) this.cf = init.cf;
  }
  static json(data, init = {}) {
    const headers = new Headers(init.headers || {});
    if (!headers.has("content-type"))
      headers.set("content-type", "application/json");
    return new Response(JSON.stringify(data), { ...init, headers });
  }
  static redirect(url, status = 302) {
    const input = String(url);
    const statusCode = Number(status) | 0;
    if (![301, 302, 303, 307, 308].includes(statusCode)) {
      throw new RangeError(
        `${statusCode} is not a redirect status code. ` +
        "It must be one of: 301, 302, 303, 307, or 308.");
    }
    const response = new Response(null, {
      status: statusCode,
      headers: { Location: new URL(input).href },
    });
    // A redirect response owns a guarded header list. Without the guard, an
    // application can rewrite Location after construction, which differs
    // from both Fetch and Workerd even though the initial response is valid.
    Object.defineProperty(response.headers, "_immutable", { value: true });
    return response;
  }
  static error() {
    const response = new Response(null);
    response.status = 0;
    response.ok = false;
    response.type = "error";
    return response;
  }
  async _consume() {
    if (this._bodyBytes !== null) {
      if (this.body !== null && this.body._cancelled)
        throw new TypeError(
          "Body has already been used. It can only be used once. " +
          "Use tee() first if you need to read it multiple times.");
      return this._bodyBytes;
    }
    return __drainBody(this);
  }
  async text() {
    __takeBody(this);
    return new TextDecoder().decode(await this._consume());
  }
  async json() { return JSON.parse(await this.text()); }
  async formData() {
    // The undecoded bytes, not `text()`: a UTF-8 decode replaces each invalid
    // sequence in a binary file part with one U+FFFD, so both the bytes and
    // the length change.
    __takeBody(this);
    return __celld.__parseFormData(
      await this._consume(), this.headers.get('content-type'));
  }
  async arrayBuffer() {
    __takeBody(this);
    return (await this._consume()).slice().buffer;
  }
  async bytes() { return new Uint8Array(await this.arrayBuffer()); }
  async blob() {
    return new Blob([await this.arrayBuffer()],
      { type: this.headers.get("content-type") || "" });
  }
  clone() {
    const body = __cloneBody(this);
    const response = new Response(
      body,
      __trusted({
        status: this.status, statusText: this.statusText, headers: this.headers,
        webSocket: this.webSocket, __wsTarget: this._wsTarget, cf: this.cf,
      }),
    );
    response.type = this.type;
    return response;
  }
};
Object.defineProperty(Response.prototype, "bodyUsed", __bodyUsedAccessor);
// The class itself, for the answers the harness builds: a script that replaces
// `globalThis.Response` does not see them or their inits.
// What the engine asks of an answer it is given is asked of this class too, or
// a script that puts its own in place could not pass on what a fetch gave it.
const __Response = __celld.__Response = Response;
// Hoisted: this would otherwise allocate an array and scan it on
// every Request construction, which is the HTTP hot path.
const __HTTP_METHODS = new Set(
  ["GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"]);
// `redirect: "error"` needs the fetch_redirect_error compat flag; without it
// workerd names the flag, and with it lists the three modes.
function __checkRedirectMode(mode) {
  const modes = __cell.compat.fetchRedirectError
    ? ["follow", "manual", "error"] : ["follow", "manual"];
  if (modes.includes(mode)) return;
  throw new TypeError(__cell.compat.fetchRedirectError
    ? 'Invalid redirect value, must be one of "follow", "manual", or "error".'
    : 'Invalid redirect value. Use "follow" or "manual". To use "error", ' +
      "enable the fetch_redirect_error compatibility flag.");
}
// The cache option needs the cache_option_enabled compat flag. celld has
// no outbound HTTP cache, so only "no-store" is accepted, as a no-op.
function __checkCacheOption(cache) {
  if (!__cell.compat.cacheOption)
    throw new Error("The 'cache' field on 'RequestInitializerDict' " +
      "is not implemented.");
  if (String(cache) !== "no-store")
    throw new TypeError(
      `Unsupported cache mode: ${cache}. Only "no-store" is supported.`);
}
globalThis.Request = class Request {
  constructor(input, init = {}) {
    const prior = input instanceof Request ? input : null;
    const suppliedSignal = init.signal !== undefined;
    if (init.cache !== undefined) {
      __checkCacheOption(init.cache);
      this.cache = "no-store";
    } else if (prior && prior.cache !== undefined) {
      this.cache = prior.cache;
    }
    this.url = prior ? prior.url : String(input);
    // A URL that is not absolute is refused here, unless the host builds the
    // request of an incoming message, whose URL it made.
    if (prior === null && init.__headersJson === undefined &&
        __cell.compat.fetchStandardUrl) {
      try {
        this.url = new URL(this.url).href;
      } catch {
        throw new TypeError(`Invalid URL: ${this.url}`);
      }
    }
    {
      // Workers upper-cases every method (the
      // upper_case_all_http_methods flag) but rejects anything outside
      // the known set, reporting the original casing.
      const raw = String(init.method === undefined
        ? (prior ? prior.method : "GET") : init.method);
      const upper = raw.toUpperCase();
      if (!__HTTP_METHODS.has(upper))
        throw new TypeError(`Invalid HTTP method string: ${raw}`);
      this.method = upper;
    }
    const hasBody =
      Object.prototype.hasOwnProperty.call(init, "body");
    let body = hasBody ? init.body : null;
    // A request copied from another takes its body, so the other has none to
    // give again; one that was read or is held by a reader cannot be copied.
    // a lent init is the host's own copy, which leaves the other as it was.
    const takes = !hasBody && prior !== null && prior.body !== null &&
      !__inInits(__lentInits, init);
    if (takes) {
      if (__bodyIsUsed(prior))
        throw new TypeError("Cannot reconstruct a Request with a used body.");
      if (prior.body.locked)
        throw new TypeError("The ReadableStream has been locked to a reader.");
    }
    let stream = null;
    let typed = null;
    if (hasBody && body !== null && typeof body === "object") {
      if (body instanceof ReadableStream) stream = body;
      else if ((typed = __typedBody(body)) !== null) { /* bytes and type */ }
      else {
        const iterable = __iterableBody(body);
        if (iterable instanceof ReadableStream) stream = iterable;
        else if (iterable !== null) body = iterable;
      }
    }
    // A body that is held by a reader, was read in part or was cancelled is
    // not one to send.
    if (stream !== null) __checkBodyStream(stream);
    if (hasBody && init instanceof Request && init.body !== null &&
        __bodyIsUsed(init))
      throw new TypeError(__DISTURBED_BODY_MESSAGE);
    // The prior request is marked as used at the end, when nothing else can
    // refuse the new one.
    let markPrior = false;
    if (!hasBody && prior && prior._bodyBytes === null) {
      // Adopt the prior request's stream; per spec the prior body
      // is disturbed by the new request.
      stream = prior.body;
      markPrior = !__inInits(__lentInits, init);
    }
    this._bodyBytes = stream !== null
      ? null
      : hasBody
        ? (typed ? typed.bytes : __bodyBytes(body))
        : (prior ? prior._bodyBytes.slice() : new Uint8Array());
    // Body text is decoded on the first text()/json(), not here: a request
    // whose body is never read never pays the decode.
    this._body = undefined;
    if (takes && prior._bodyBytes !== null) markPrior = true;
    // Headers are stored raw and built on the first `.headers` access. The
    // hot paths -- a hello world, a Worker that only forwards to a cell --
    // read none, so `new Headers` and the JSON.parse behind it never run.
    if (init.__headersJson !== undefined) {
      this._headersJson = init.__headersJson;
      this._headersInit = undefined;
    } else if (init.headers === undefined && prior) {
      this._headersJson = prior._headersJson;
      // Per spec `new Request(request)` copies the header list. The prior
      // request's `Headers` object cannot stand in for it: `new Headers(h)`
      // reads `h` through its iterator, which sorts, lower-cases and
      // combines, so forwarding a request whose headers were read would
      // undo the wire shape the outbound paths preserve.
      this._headersInit = prior._headers
        ? prior._headers.__celldHeaderList
        : prior._headersInit;
    } else {
      this._headersJson = undefined;
      this._headersInit = init.headers;
    }
    this._headers = null;
    // Whether the content type of a string body is yet to be put in the list,
    // which the first read of `headers` does. A copy keeps what its original
    // had not yet put there.
    this._textType = init.headers === undefined && init.__headersJson === undefined &&
      prior !== null && prior._headers === null && prior._textType === true;
    // A typed body's default content-type must land now; only user-built
    // typed bodies reach this, never the incoming request path.
    if (typed && typed.type && !this.headers.has("content-type")) {
      this.headers.set("content-type", typed.type);
    } else if (hasBody && __givesTextType(body, stream, typed)) {
      if (init.headers === undefined && init.__headersJson === undefined &&
          prior === null) this._textType = true;
      else if (!this.headers.has("content-type"))
        this.headers.set("content-type", __TEXT_CONTENT_TYPE);
    }
    this._bodyUsed = false;
    // The body stream and the signal stay eager, own properties: the RPC and
    // storage serializers fall back to the lift-into-marker path only when a
    // value is not directly structured-cloneable, and a Request's un-cloneable
    // body stream (or AbortSignal) is what triggers that. Making them lazy
    // getters let `__sc_encode` clone the Request into a broken plain object
    // and skip the lift -- the serializeHttpTypes conformance failure.
    // A request that says it has a body has one of its method's kind: the
    // host's own incoming request carries bytes whatever its method.
    if (init.__headersJson === undefined &&
        ["GET", "HEAD"].includes(this.method) &&
        (hasBody ? body !== null && body !== undefined
          : prior !== null && prior.body !== null))
      throw new TypeError(
        "Request with a GET or HEAD method cannot have a body.");
    this.body = stream !== null
      ? stream
      : ["GET", "HEAD"].includes(this.method)
        ? null : new CelldBodyStream(this);
    this.redirect = String(init.redirect === undefined
      ? (prior ? prior.redirect : "follow")
      : init.redirect);
    __checkRedirectMode(this.redirect);
    const encodeResponseBody = init.encodeResponseBody === undefined
      ? (prior?.encodeResponseBody ?? "automatic")
      : String(init.encodeResponseBody);
    if (encodeResponseBody !== "automatic" && encodeResponseBody !== "manual") {
      throw new TypeError(
        `encodeResponseBody: unexpected value: ${encodeResponseBody}`);
    }
    // Absent unless set, like `cf`, so a Request that never mentions it
    // serializes as before.
    if (encodeResponseBody === "manual") this.encodeResponseBody = "manual";
    const cf = init.cf === undefined
      ? (prior ? prior.cf : undefined) : init.cf;
    if (cf !== undefined) this.cf = cf;
    this.signal = suppliedSignal
      ? init.signal
      : (prior ? prior.signal : new AbortController().signal);
    this._signalForSubrequests = init.__celldIncomingSignal
      ? null
      : suppliedSignal
        ? this.signal
        : (prior ? prior._signalForSubrequests : null);
    const containerHost = prior ? __weakGet(__containerHosts, prior) : undefined;
    if (containerHost !== undefined) __weakSet(__containerHosts, this, containerHost);
    if (markPrior) prior.bodyUsed = true;
  }
  get headers() {
    if (this._headers === null) {
      const src = this._headersJson !== undefined
        ? JSON.parse(this._headersJson)
        : this._headersInit;
      this._headers = new Headers(src);
      this._headersJson = undefined;
      this._headersInit = undefined;
      if (this._textType) {
        this._textType = false;
        __headersDefaultType(this._headers);
      }
    }
    return this._headers;
  }
  set headers(value) {
    this._textType = false;
    this._headers = value instanceof Headers ? value : new Headers(value);
    this._headersJson = undefined;
    this._headersInit = undefined;
  }
  async _consume() {
    if (this._bodyBytes !== null) return this._bodyBytes;
    return __drainBody(this);
  }
  async text() {
    __takeBody(this);
    const bytes = await this._consume();
    return this._body ??= new TextDecoder().decode(bytes);
  }
  async json() { return JSON.parse(await this.text()); }
  async formData() {
    // The undecoded bytes, not `text()`: a UTF-8 decode replaces each invalid
    // sequence in a binary file part with one U+FFFD, so both the bytes and
    // the length change.
    __takeBody(this);
    return __celld.__parseFormData(
      await this._consume(), this.headers.get('content-type'));
  }
  async arrayBuffer() {
    __takeBody(this);
    return (await this._consume()).slice().buffer;
  }
  async bytes() { return new Uint8Array(await this.arrayBuffer()); }
  async blob() {
    return new Blob([await this.arrayBuffer()],
      { type: this.headers.get("content-type") || "" });
  }
  clone() {
    const body = __cloneBody(this);
    return body === this._bodyBytes
      ? new Request(this, __lent({}))
      : new Request(this, __lent({ body }));
  }
};
Object.defineProperty(Request.prototype, "bodyUsed", __bodyUsedAccessor);
const __makeRequest = __celld.__makeRequest = (
  url, method, body, headersJson = "[]", signal = undefined,
  incomingSignal = false,
) => new Request(url, {
  // The raw header JSON, not a parsed object: an incoming request whose
  // handler never reads `.headers` (a hello world, or a Worker that only
  // routes to a cell) then never parses it. See `get headers()`.
  // celld cannot prove Cloudflare edge metadata, so the object stays empty.
  // In particular, no client-controlled header becomes a country or a colo;
  // the forwarded-authority trust flag does not establish geolocation trust.
  method, body, __headersJson: headersJson, signal, cf: {},
  __celldIncomingSignal: incomingSignal,
  // A redirect that a target answers to a request passed on is the client's to
  // follow, as in workerd: the object's or the service's 302 reaches it.
  redirect: "manual",
});
const __fmt = (a) => a.map((x) => {
  if (typeof x === "string") return x;
  if (x instanceof Error) return x.stack || (x.name + ": " + x.message);
  try { return JSON.stringify(x); } catch { return String(x); }
}).join(" ");
const __consoleNoop = () => {};
globalThis.console = {
  debug: (...a) => __log("debug", __fmt(a)),
  error: (...a) => __log("error", __fmt(a)),
  info: (...a) => __log("info", __fmt(a)),
  log: (...a) => __log("log", __fmt(a)),
  warn: (...a) => __log("warn", __fmt(a)),
  clear: __consoleNoop,
  count: __consoleNoop,
  group: __consoleNoop,
  table: __consoleNoop,
  trace: __consoleNoop,
  assert: __consoleNoop,
  countReset: __consoleNoop,
  dir: __consoleNoop,
  dirxml: __consoleNoop,
  groupCollapsed: __consoleNoop,
  groupEnd: __consoleNoop,
  profile: __consoleNoop,
  profileEnd: __consoleNoop,
  time: __consoleNoop,
  timeEnd: __consoleNoop,
  timeLog: __consoleNoop,
  timeStamp: __consoleNoop,
  createTask: () => {
    throw new Error("console.createTask() is not implemented");
  },
};

// async-op shims: outbound fetch + timers, driven by the host event loop.
// Move one request body through a host subrequest seam. A body that already
// names a host stream keeps that stream incremental: the request adopts it,
// so a fetched response's body can be sent on. An ordinary JavaScript stream
// has no host owner: with `upload` it is sent as it is produced, through a
// host stream the pump below feeds; without it the seam uses the byte fallback.
//
// `expectedLength` is the length the stream advertises, `cancelUpload` ends a
// body whose dispatch was refused, and `oneTime` says that the body can be read
// once only, so a redirect that asks for it again cannot be followed.
const __subrequestBody = async (req, absent = false, upload = false) => {
  if (absent) return { body: undefined, streamId: undefined };
  if (req._bodyBytes !== null)
    return { body: req._bodyBytes, streamId: undefined };
  // A body that was read in part is not the body that was meant: workerd
  // refuses it, and the length its message stated no longer holds.
  if (req.body._disturbed) throw new TypeError(__DISTURBED_BODY_MESSAGE);
  const streamId = __hostStreamId(req.body);
  if (streamId !== undefined) {
    // Adopt the host source first: the op transfers only streams this request
    // owns, and a fetched response's body is not one until now. The host adopts
    // a stream only where this isolate and request may use it. The receiver
    // then owns the one source. Lock the wrapper so a later read fails instead
    // of racing the receiver, and expose the transfer through the standard Body
    // flag.
    __request_stream_own(streamId);
    const expectedLength = __streamExpectedLength(req.body);
    req.bodyUsed = true;
    req.body.getReader();
    return {
      body: new Uint8Array(),
      streamId,
      expectedLength,
      oneTime: true,
      // A refused dispatch leaves this source unread; cancel it, or its
      // upstream connection waits for the sweeper.
      cancelUpload: () => { __http_stream_cancel(streamId); },
    };
  }
  if (upload) return __streamingUpload(req);
  req.bodyUsed = true;
  return { body: await req._consume(), streamId: undefined };
};
// The length a stream advertises: a FixedLengthStream's readable, a
// `new ReadableStream` with the `expectedLength` source extension, or a body
// that was buffered. Anything else uploads chunked, as workerd does.
const __streamExpectedLength = (stream) => {
  const length = stream._expectedLength;
  return Number.isSafeInteger(length) && length >= 0 ? length : undefined;
};
// What a chunk of a request body is as bytes, as workerd takes it: a string is
// UTF-8, a buffer or a view is its bytes, and anything else adds none.
const __uploadChunk = (chunk) => {
  if (typeof chunk === "string") return new TextEncoder().encode(chunk);
  if (chunk instanceof Uint8Array) return chunk;
  if (ArrayBuffer.isView(chunk))
    return new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
  if (chunk instanceof ArrayBuffer) return new Uint8Array(chunk);
  return new Uint8Array();
};
// Upload one JavaScript request body as it is read, with backpressure from the
// receiver. `__subrequestBody` calls this for every stream with no host owner
// and returns before the pump finishes, so the send starts while the source
// still produces; the op transfers the host stream the pump feeds.
const __streamingUpload = (req) => {
  const body = req.body;
  const expectedLength = __streamExpectedLength(body);
  // Lock the body before anything is registered: a body that is locked or
  // already used is refused here, and leaves no host stream behind.
  req.bodyUsed = true;
  // The body's own `getReader`: a FixedLengthStream's readable reads through
  // its own reader. The pump hands these calls nothing but an `Error` it made.
  const reader = body.getReader();
  const streamId = __request_stream_create();
  // Bytes handed to the host so far, against the advertised length when the
  // stream carries one.
  let sentBytes = 0;
  // Whether the loop is parked in `read()`, and whether the receiver went away:
  // one watch for the whole upload, not a race per read. If the receiver goes
  // away while a read is parked on a stalled source, the watch cancels the
  // reader so the parked read fails and the loop releases the producer instead
  // of parking on a stream nobody reads.
  let reading = false;
  let gone = false;
  // Why the upload ended badly, for the fetch that was waiting on it.
  const upload = { __proto__: null, failure: undefined, done: undefined };
  // Cancel the producer without waiting on it. The stream's cancel algorithm
  // is application code: a `cancel()` that returns a promise which never
  // settles must not keep a refused or aborted upload pending, so the caller
  // settles now and the producer's own cleanup runs detached, its rejection
  // observed here so it is never unhandled. The producer is cancelled once,
  // however many paths reach here, and the reader stays locked, as workerd
  // leaves a body that was cancelled: a later `getReader()` on it is a
  // TypeError, not a fresh reader.
  //
  // The producer is told what workerd tells it: nothing when the caller aborted
  // the fetch, and a lost connection when the peer went away, answered early,
  // or the request could not be sent.
  let producerCancelled = false;
  const cancelProducer = () => {
    if (producerCancelled) return;
    producerCancelled = true;
    try {
      const cancelled = reader.cancel(
        req._signalForSubrequests?.aborted
          ? undefined : new Error("Network connection lost."));
      (async () => { try { await cancelled; } catch { /* observed */ } })();
    } catch { /* the stream refused; nothing is left to cancel */ }
  };
  (async () => {
    let status;
    try { status = await __response_stream_closed(streamId); } catch { status = "cancelled"; }
    if (status !== "cancelled") return;
    gone = true;
    if (reading) cancelProducer();
  })();
  // The body stays locked to the pump once it has been sent, as workerd's does.
  const endBody = async (error) => {
    try { await __response_stream_close(streamId, error ?? ""); } catch { /* gone */ }
  };
  // The body ended where it stood. Short of a length it stated, the connection
  // is lost; a producer that failed with no length to keep ends cleanly.
  const endShort = async () => {
    if (expectedLength !== undefined && sentBytes < expectedLength) {
      // The connection is cut short of the length it announced, which is what
      // workerd reports.
      upload.failure = new Error("Network connection lost.");
      await endBody("the request body ended before its advertised length");
    } else {
      await endBody();
    }
  };
  upload.done = (async () => {
    try {
      for (;;) {
        // The watch is one-shot: a receiver that went away while the pump was
        // writing may have let that write succeed, so check again before a
        // read parks on a producer nobody will consume.
        if (gone) { cancelProducer(); return; }
        let value;
        reading = true;
        try {
          const read = await reader.read();
          reading = false;
          if (gone) { cancelProducer(); return; }
          if (read.done) {
            await endShort();
            return;
          }
          value = read.value;
        } catch {
          // A producer that fails ends the body where it stood; workerd sends
          // what it had and finishes the request without an error.
          reading = false;
          if (gone) { cancelProducer(); return; }
          await endShort();
          return;
        }
        const bytes = __uploadChunk(value);
        for (let offset = 0; offset < bytes.byteLength; offset += 64 * 1024) {
          // Cap the wire bytes at the advertised length: no layer enforces
          // Content-Length over HTTP/2, so the pump keeps to the same prefix
          // on every protocol. The rest stays unread.
          let piece = bytes.subarray(offset, offset + 64 * 1024);
          if (expectedLength !== undefined) {
            const remaining = expectedLength - sentBytes;
            // The body is whole: reading on would spin on a producer that never
            // ends, so end it here, as workerd does.
            if (remaining <= 0) { cancelProducer(); await endBody(); return; }
            if (piece.byteLength > remaining) piece = piece.subarray(0, remaining);
          }
          try {
            await __request_stream_write(streamId, piece);
          } catch {
            cancelProducer();
            await endBody("the request body could not be sent");
            return;
          }
          sentBytes += piece.byteLength;
        }
      }
    } catch {
      await endBody("the request body could not be read");
    }
  })();
  // Ends a dispatch that never took the receiver: a refused dispatch leaves the
  // pump parked on a write nobody reads, so fail the parked write by closing
  // the host stream, then cancel the producer. Only the pump's own stream
  // carries this; an adopted host body stays the caller's to use.
  const cancelUpload = async () => {
    try { await __response_stream_close(streamId, "the request body was never sent"); } catch { /* gone */ }
    cancelProducer();
  };
  return {
    body: new Uint8Array(), streamId, expectedLength, oneTime: true,
    cancelUpload, upload,
  };
};
const __ONE_TIME_BODY_MESSAGE =
  "A request with a one-time-use body (it was initialized from a stream, not " +
  "a buffer) encountered a redirect requiring the body to be retransmitted. " +
  "To avoid this error in the future, construct this request from a " +
  "buffer-like body initializer.";
// A data: URL carries its response inline; RFC 2397 percent-decoding
// happens byte-wise, so a payload that is deliberately invalid UTF-8
// survives to the consumer (HTMLRewriter's own suite depends on it).
const __dataUrlResponse = (url) => {
  // The URL parser strips leading and trailing C0 controls and spaces
  // before doing anything else; a literal trailing space in a data: URL
  // is therefore not part of the payload, while an encoded %20 is.
  url = url.replace(/^[\x00-\x20]+/, "").replace(/[\x00-\x20]+$/, "");
  const match = /^data:([^,]*),([\s\S]*)$/.exec(url);
  if (!match) throw new TypeError("Invalid data: URL");
  let [, meta, payload] = match;
  const base64 = /;base64$/i.test(meta);
  if (base64) meta = meta.replace(/;base64$/i, "");
  let bytes;
  if (base64) {
    // The data: URL processor percent-decodes the body before it decodes the
    // base64, so `data:text/plain;base64,YQ%3D%3D` carries the padding of
    // "YQ==". Decode byte-wise, as the non-base64 branch below does: a `%`
    // that does not start a valid escape stays literal and the base64 decode
    // rejects it.
    payload = payload.replace(
      /%([0-9a-f]{2})/gi,
      (_, hex) => String.fromCharCode(parseInt(hex, 16)),
    );
    const bin = atob(payload);
    bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
  } else {
    const out = [];
    for (let i = 0; i < payload.length; i++) {
      const c = payload[i];
      if (c === "%" && /^[0-9A-Fa-f]{2}$/.test(payload.slice(i + 1, i + 3))) {
        out.push(parseInt(payload.slice(i + 1, i + 3), 16));
        i += 2;
      } else {
        out.push(payload.charCodeAt(i) & 0xff);
      }
    }
    bytes = Uint8Array.from(out);
  }
  return new Response(bytes, {
    headers: { "content-type": meta || "text/plain;charset=US-ASCII" },
  });
};
// The `Host` of a request to a container port, and only while the request still
// goes to that container: a script can change the `url` of a request it is given.
const __containerHost = (req) => {
  const entry = __weakGet(__containerHosts, req);
  return entry !== undefined && new URL(req.url).host === entry.address
    ? entry.authority : undefined;
};
// Must match the host's `FETCH_TYPED_ERROR_MARKER` exactly.
const __TYPED_ERROR_MARKER = "CELLD_FETCH_TYPED_ERROR:";
const __REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
// Workerd follows up to 20 redirects, and its over-limit TypeError names the
// requests already sent.
const __MAX_REDIRECTS = 20;
const __INVALID_LOCATION_MESSAGE =
  "Invalid Location header; unable to follow redirect.";
const __REDIRECT_ERROR_MESSAGE =
  'Received a redirect response with redirect mode set to "error".';
// What a redirect sends again: the request as it was made. `copy` takes the
// bytes of the body, for a request that a target in this isolate may change
// before it answers. A stream has no copy to send again, and says so as `null`.
const __redirectState = (req, copy) => ({
  method: req.method,
  headers: req.headers.__celldHeaderList,
  body: req.body === null ? undefined
    : req._bodyBytes === null ? null
      : copy ? req._bodyBytes.slice() : req._bodyBytes,
  signal: req._signalForSubrequests,
  cf: req.cf,
  encodeResponseBody: req.encodeResponseBody,
});
// The one follower of redirects, for a request that went to the network and
// for one that went to a service, an object or a loaded Worker: `dispatch` sends
// each hop, and answers it without following it. `replay` is the request's
// state, or a function that makes it when a redirect needs it, so a fetch that
// is not redirected never copies its body. `chainDeadline` is the deadline
// that the host set on the first hop, which every hop of the chain shares.
const __followRedirects = async (
  response, req, replay, dispatch, chainDeadline,
) => {
  if (!__REDIRECT_STATUSES.has(response.status) || req.redirect === "manual")
    return response;
  const discard = async (current) => {
    // Nobody can consume a redirect response that is not returned. Cancelling
    // it releases a body stream instead of waiting for its idle deadline.
    if (current.body !== null) {
      try { await current.body.cancel(); } catch { /* the redirect still wins */ }
    }
  };
  if (req.redirect === "error") {
    await discard(response);
    throw new TypeError(__REDIRECT_ERROR_MESSAGE);
  }
  if (response.headers.get("location") === null) return response;
  const state = typeof replay === "function" ? replay() : replay;
  let { method, body } = state;
  const headers = new Headers(state.headers);
  let current = response;
  let url = req.url;
  const visited = [url];
  for (;;) {
    const nextLocation = current.headers.get("location");
    if (nextLocation === null) return current;
    let nextUrl;
    try {
      const parsed = new URL(nextLocation, url);
      if (parsed.host === "" && parsed.protocol !== "file:")
        throw new Error("redirect Location has no host");
      nextUrl = parsed.href;
    } catch {
      await discard(current);
      throw new TypeError(__INVALID_LOCATION_MESSAGE);
    }
    await discard(current);
    if (visited.length > __MAX_REDIRECTS)
      throw new TypeError("Too many redirects." + visited.join(", "));
    // A body that can be read once is not sent again: only a 303, which drops
    // it, can be followed.
    if (body === null && current.status !== 303)
      throw new TypeError(__ONE_TIME_BODY_MESSAGE);
    if ((current.status === 301 || current.status === 302) && method === "POST" ||
        current.status === 303 && method !== "GET" && method !== "HEAD") {
      method = "GET";
      body = undefined;
    }
    // Workerd strips only Authorization when a redirect changes origin; the
    // other headers of the request travel to the Location unchanged.
    if (new URL(url).origin !== new URL(nextUrl).origin) {
      headers.delete("authorization");
      // CELLD_FETCH_STRIP_REDIRECT_CREDENTIALS, the operator's stricter choice.
      // A binding's target gets the hop, but it can pass the request on to the
      // host its URL names, so this holds for a binding too.
      if (__cell.stripRedirectCredentials) {
        headers.delete("cookie");
        headers.delete("proxy-authorization");
      }
    }
    const init = { method, headers, redirect: "manual" };
    if (body !== undefined) init.body = body;
    if (state.signal !== null) init.signal = state.signal;
    if (state.cf !== undefined) init.cf = state.cf;
    if (state.encodeResponseBody !== undefined)
      init.encodeResponseBody = state.encodeResponseBody;
    visited.push(nextUrl);
    current = await dispatch(nextUrl, init, chainDeadline);
    current.redirected = true;
    url = nextUrl;
    if (!__REDIRECT_STATUSES.has(current.status)) return current;
  }
};
// The `fetch` of a Fetcher (a service binding, an object's stub, a loaded Worker
// or a facet): a redirect it answers is followed by sending the hop to the same
// target, whatever host its `Location` names, as workerd does. `send` makes one
// request and answers it without following it. The state the hops are made
// from is taken before the first goes out: a target in this isolate can use up
// or change the request before it answers.
const __fetcherFetch = async (input, init, send) => {
  const req = new Request(input, init);
  const replay = req.redirect === "follow" ? __redirectState(req, true) : null;
  return __followRedirects(
    await send(req), req, replay,
    (url, hop) => send(new Request(url, hop)), undefined);
};
const __fetchImpl = async (input, init, chainDeadline) => {
  const rawUrl = typeof input === "string" ? input : input?.url;
  if (typeof rawUrl === "string" && rawUrl.startsWith("data:")) {
    // The Request constructor is skipped here, so check the option itself.
    if (init?.cache !== undefined) __checkCacheOption(init.cache);
    return __dataUrlResponse(rawUrl);
  }
  const req = new Request(input, init);
  // `fetch(url, { headers: { Upgrade: "websocket" } })` is the other way
  // Cloudflare opens an outbound socket, and the one most examples use.
  if ((req.headers.get("upgrade") ?? "").toLowerCase() === "websocket") {
    return await __fetchWebSocketUpgrade(req);
  }
  // A request that cannot name a place to go to is refused before anything is
  // sent, with the reason in its message.
  let target;
  try {
    target = new URL(req.url);
  } catch {
    // Before `fetch_standard_url` a relative URL was not one to load.
    if (!__cell.compat.fetchStandardUrl && !/^[a-z][a-z0-9+.-]*:/i.test(req.url))
      throw new TypeError(`Fetch API cannot load: ${req.url}`);
    throw new TypeError(`Invalid URL: ${rawUrl}`);
  }
  if (target.protocol !== "http:" && target.protocol !== "https:")
    throw new TypeError(`Fetch API cannot load: ${req.url}`);
  // The credentials of a URL are not sent, neither as `Authorization` nor in
  // the address, as in workerd.
  let sendUrl = req.url;
  if (target.username !== "" || target.password !== "") {
    target.username = "";
    target.password = "";
    sendUrl = target.href;
  }
  // The caller's signal, never the incoming request's own.
  const signal = req._signalForSubrequests;
  if (signal?.aborted) throw signal.reason;
  // The bytes go to the host as a typed array, the same way every other
  // subrequest op takes a body. Encoding them as a JSON number array cost
  // roughly ten times the body in transient allocation, and it corrupted
  // nothing only because the host decoded the same shape back.
  const { body, streamId, expectedLength, cancelUpload, upload } =
    await __subrequestBody(req, ["GET", "HEAD"].includes(req.method), true);
  // The header list, not the iterator: the iterator sorts, lower-cases and
  // combines, so `Array.from(req.headers)` would send one `X-Trace: a, b`
  // for two appends and put celld's casing on the wire in place of the
  // author's. `op_fetch` builds the request with `RequestBuilder::header`,
  // which appends, so repeats survive.
  let raw;
  try {
    // The host sends one hop and answers a redirect without following it:
    // `__followRedirects` follows it, with the same checks for every path.
    const dispatch = __op_fetch(
      req.method, sendUrl, body,
      JSON.stringify(req.headers.__celldHeaderList),
      streamId, signal != null, req.encodeResponseBody === "manual",
      expectedLength,
      __containerHost(req),
      chainDeadline,
    );
    if (signal) {
      // An abort and the response can cross, leaving a body stream nobody
      // reads holding its upstream connection until the sweeper expires it.
      // Every arm is silenced because the caller already owns both outcomes.
      dispatch.then((late) => {
        if (!signal.aborted) return;
        const abandoned = JSON.parse(late).streamId;
        if (abandoned !== undefined) __http_stream_cancel(abandoned);
      }, () => {}).catch(() => {});
    }
    raw = await (signal ? __awaitCancellableDoCall(dispatch, signal) : dispatch);
  } catch (error) {
    // A dispatch that never answered leaves the pump parked on a write nobody
    // reads: close its stream and cancel the producer, so neither waits for
    // expiry. Past this point the upload already went out, and ending it would
    // corrupt the send.
    if (raw === undefined && cancelUpload !== undefined) await cancelUpload();
    // An abort is the caller's reason, not a network error, so it skips
    // every translation below.
    if (signal?.aborted && error === signal.reason) throw error;
    // The body failed while it was sent: the fetch fails with what failed it,
    // not with the transport's account of a connection that was cut.
    if (upload?.failure !== undefined) throw upload.failure;
    const refusal = String(error?.message ?? error);
    // An address the egress policy refuses (CELLD_EGRESS=public) is a
    // network error too.
    if (refusal.includes("egress refused:")) throw new TypeError(refusal);
    // A response head that is not HTTP, or a connection that could not be made
    // (its name did not resolve, its TLS handshake failed): a TypeError with
    // the compatibility flag, an Error without it.
    if (refusal.startsWith(__TYPED_ERROR_MARKER)) {
      const message = refusal.slice(__TYPED_ERROR_MARKER.length);
      throw __cell.compat.fetchInvalidResponseTypeError
        ? new TypeError(message) : new Error(message);
    }
    throw error;
  }
  // The origin answered; what is left of the upload goes on after the handler
  // returns, as a `waitUntil`.
  if (upload !== undefined) __registerWaitUntil(upload.done);
  const r = JSON.parse(raw);
  // Direct network responses always carry a stream id. A transferred
  // globalOutbound Fetcher can answer with an inline body, as service
  // bindings do, so preserve both response representations.
  // The answer to a request that cannot have a body has none, as in workerd.
  const responseBody = __hasNoBody(r.status) || r.streamId === undefined
    ? __answerBody(r)
    : req.method === "HEAD"
      ? new CelldHttpBodyStream(r.streamId)
      : __statedLengthStream(r.streamId, r.headers, signal ?? undefined);
  const response = new __Response(
    responseBody,
    __trusted({ status: r.status, headers: r.headers }),
  );
  response.url = req.url;
  const hostDeadline =
    typeof r.fetchDeadlineMs === "number" ? r.fetchDeadlineMs : chainDeadline;
  return await __followRedirects(
    response, req, () => __redirectState(req, false),
    (url, hopInit, deadline) => {
      // A hop that stays at the container's address keeps the host the Worker
      // gave; `__containerHost` sends it to no other address.
      const containerHost = __weakGet(__containerHosts, req);
      if (containerHost === undefined) return __fetchImpl(url, hopInit, deadline);
      const next = new Request(url, hopInit);
      __weakSet(__containerHosts, next, containerHost);
      return __fetchImpl(next, undefined, deadline);
    },
    hostDeadline,
  );
};
globalThis.fetch = async (input, init) => __fetchImpl(input, init);
const __fetchWebSocketUpgrade = __celld.__fetchWebSocketUpgrade =
  async (req) => {
  const scope = __currentActorScope();
  const id = __ws_alloc();
  const socket = __makeSocket(id);
  socket._outbound = true;
  socket._polled = !scope;
  socket.url = req.url;
  socket.readyState = WebSocket.READY_STATE_CONNECTING;
  __mapSet(__sockets, id, socket);
  let raw;
  try {
    raw = JSON.parse(await __ws_upgrade(
      id,
      scope,
      req.url,
      // The iterator, not the header list, unlike every other outbound
      // path. The handshake builder on the host side puts these into a
      // `HeaderMap` with `insert`, which replaces, and it reads the
      // offered subprotocols with a first-match `find`. Both would drop
      // every repeat but one. Sending the combined form keeps
      // `Sec-WebSocket-Protocol: a` plus `: b` meaning `a, b`, which is
      // what the peer must see. Moving this to the header list needs the
      // host to append instead, so it is a separate change.
      JSON.stringify(Array.from(req.headers)),
    ));
  } catch (error) {
    __mapDelete(__sockets, id);
    if (String(error?.message).includes("egress refused:")) {
      throw new TypeError(error.message);
    }
    throw error;
  }
  if (!raw.upgraded) {
    // The server answered without upgrading. That is an ordinary response,
    // not a connection error, and it is returned unchanged.
    __mapDelete(__sockets, id);
    // A body the host did not keep is not an empty one: reading it fails.
    const body = raw.bodyError
      ? new ReadableStream({
        start: (controller) => controller.error(new TypeError(raw.bodyError)),
      })
      : new Uint8Array(raw.body);
    const response = new __Response(body, __trusted({
      status: raw.status,
      headers: raw.headers,
    }));
    response.url = req.url;
    return response;
  }
  socket.protocol = raw.protocol ?? "";
  const response = new __Response(null, __trusted({ status: 101 }));
  response.webSocket = socket;
  response.url = req.url;
  return response;
};
__celld.__makeAssetsBinding = (script) => ({
  async fetch(input, init) {
    const req = input instanceof Request ? new Request(input, init) : new Request(input, init);
    const r = JSON.parse(await __asset_fetch(
      script,
      req.method,
      req.url,
      JSON.stringify(Array.from(req.headers)),
    ));
    const responseBody = __answerBody(r);
    const response = new __Response(
      responseBody,
      __trusted({ status: r.status, headers: r.headers }),
    );
    response.url = req.url;
    return response;
  },
});
// An `r2_buckets` binding, served out of the fleet bucket under the
// reserved `r2/<bucketName>/` prefix. celld runs on blob storage rather
// than providing it, so a binding gets the store the node already holds
// credentials for; a node started without a bucket has nowhere to put a
// blob and every method says so.
//
// The whole `R2Bucket` surface is here: `head`, `get`, `put`, `delete`,
// `list`, `createMultipartUpload` and `resumeMultipartUpload`, with
// `httpMetadata`, `customMetadata`, `checksums`, `storageClass`, `onlyIf`
// and every range spelling. What celld cannot honor still fails loudly
// rather than pretending -- a silent gap is the failure mode the binding
// is written to avoid. Those are `ssecKey` (celld has no customer-key
// encryption), a conditional `put` of a body too big for one request, and
// a multipart upload resumed on a node other than the one that opened it.
const __r2Reject = (bucket, method, detail) => {
  throw new Error(
    `R2 ${method} is not implemented in celld (binding ${bucket})` +
      (detail ? `: ${detail}` : ""),
  );
};
// R2's own error shape: `<method>: <text> (<code>)`. A Worker matches the code
// and the text, so an error R2 defines is rendered as R2 words it.
const __r2Failure = (method, text, code) =>
  new Error(`${method}: ${text} (${code})`);
// R2's key rules, checked here so a key the real thing refuses is refused
// here too rather than quietly written.
const __r2Key = (binding, method, key) => {
  const text = String(key);
  const length = new TextEncoder().encode(text).length;
  if (length === 0 || length > 1024) {
    throw new Error(
      `R2 ${method} (binding ${binding}): a key is 1 to 1024 bytes, not ${length}`,
    );
  }
  return text;
};
// The options of `list()`, converted as workerd's JSG converts a dictionary: an
// absent or null argument is the empty one, an object is the dictionary its own
// properties spell, and any other argument is refused.
const __r2ListOptions = (value) => {
  if (value === undefined || value === null) return {};
  const kind = typeof value;
  if (kind === "object" || kind === "function") return value;
  throw new TypeError(
    "Failed to execute 'list' on 'R2Bucket': parameter 1 is not of type " +
      "'ListOptions'.");
};
const __r2ListFieldType = (field, type) =>
  new TypeError(
    `Incorrect type for the '${field}' field on 'ListOptions': the provided ` +
      `value is not of type '${type}'.`);
// A string field of the options: another type is refused, and a missing one
// leaves the default.
const __r2ListString = (options, field, absent) => {
  const value = options[field];
  if (value === undefined) return absent;
  if (typeof value !== "string") throw __r2ListFieldType(field, "string");
  return value;
};
// One numeric field, converted as JSG converts an `int`: a non-finite value is
// 0, a finite one outside int32 is refused, and a fraction truncates.
const __r2Int32 = (value) => {
  if (typeof value === "bigint")
    throw new TypeError("Cannot convert a BigInt value to a number");
  const number = Number(value);
  if (!Number.isFinite(number)) return 0;
  if (number < -2147483648 || number > 2147483647) {
    throw new TypeError(
      "Value out of range. Must be between -2147483648 and 2147483647 " +
        "(inclusive).");
  }
  return Math.trunc(number);
};
const __r2Hex = (value) => {
  if (typeof value === "string") return value.trim().toLowerCase();
  const bytes = value instanceof ArrayBuffer
    ? new Uint8Array(value)
    : ArrayBuffer.isView(value)
    ? new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    : null;
  if (!bytes) return null;
  let out = "";
  for (const byte of bytes) out += byte.toString(16).padStart(2, "0");
  return out;
};
const __r2Bytes = (hex) => {
  const out = new Uint8Array(hex.length >> 1);
  for (let at = 0; at < out.length; at++) {
    out[at] = parseInt(hex.substr(at * 2, 2), 16);
  }
  return out.buffer;
};
// Read a `ReadableStream` to one `Uint8Array`. Bodies drained this way
// are the ones the caller asked to have whole.
const __r2Drain = async (stream) => {
  const reader = stream.getReader();
  const chunks = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    total += value.length;
  }
  const out = new Uint8Array(total);
  let at = 0;
  for (const chunk of chunks) {
    out.set(chunk, at);
    at += chunk.length;
  }
  return out;
};
const __r2Ms = (value) => {
  if (value === undefined || value === null) return undefined;
  const ms = value instanceof Date ? value.getTime() : Number(value);
  return Number.isFinite(ms) ? ms : undefined;
};
// `httpMetadata` is either an `R2HTTPMetadata` or a `Headers`, and R2
// takes both on the way in.
const __r2Http = (value) => {
  if (value === undefined || value === null) return {};
  const from = (name, key) =>
    typeof value.get === "function" ? value.get(name) ?? undefined : value[key];
  const http = {
    contentType: from("content-type", "contentType"),
    contentLanguage: from("content-language", "contentLanguage"),
    contentDisposition: from("content-disposition", "contentDisposition"),
    contentEncoding: from("content-encoding", "contentEncoding"),
    cacheControl: from("cache-control", "cacheControl"),
    cacheExpiry: __r2Ms(
      typeof value.get === "function" ? value.get("expires") : value.cacheExpiry,
    ),
  };
  for (const [name, entry] of Object.entries(http)) {
    if (entry === undefined || entry === null) delete http[name];
    else if (name !== "cacheExpiry") http[name] = String(entry);
  }
  return http;
};
// `onlyIf` is either an `R2Conditional` or a `Headers`; the header
// spelling of "only if it has not changed since" is If-Unmodified-Since,
// which is `uploadedBefore`.
const __r2OnlyIf = (value) => {
  if (value === undefined || value === null) return undefined;
  const only = typeof value.get === "function"
    ? {
      etagMatches: value.get("if-match") ?? undefined,
      etagDoesNotMatch: value.get("if-none-match") ?? undefined,
      uploadedAfter: __r2Ms(Date.parse(value.get("if-modified-since") ?? "")),
      uploadedBefore: __r2Ms(Date.parse(value.get("if-unmodified-since") ?? "")),
    }
    : {
      etagMatches: value.etagMatches,
      etagDoesNotMatch: value.etagDoesNotMatch,
      uploadedAfter: __r2Ms(value.uploadedAfter),
      uploadedBefore: __r2Ms(value.uploadedBefore),
    };
  for (const [name, entry] of Object.entries(only)) {
    if (entry === undefined || entry === null || Number.isNaN(entry)) {
      delete only[name];
    } else if (name.startsWith("etag")) only[name] = String(entry);
  }
  return Object.keys(only).length ? only : undefined;
};
// A range is an `R2Range` or a `Headers` carrying a Range header. R2
// takes `offset` alone, `length` alone, both, or `suffix`.
const __r2Range = (binding, value) => {
  if (value === undefined || value === null) return undefined;
  if (typeof value.get === "function") {
    const header = value.get("range");
    if (!header) return undefined;
    const parsed = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
    if (!parsed) {
      __r2Reject(binding, "get(range)", `celld cannot parse ${header}`);
    }
    const [, first, last] = parsed;
    if (first === "") return { suffix: Number(last) };
    if (last === "") return { offset: Number(first) };
    return { offset: Number(first), length: Number(last) - Number(first) + 1 };
  }
  const range = {};
  if (value.suffix !== undefined && value.suffix !== null) {
    range.suffix = Number(value.suffix);
  }
  if (value.offset !== undefined && value.offset !== null) {
    range.offset = Number(value.offset);
  }
  if (value.length !== undefined && value.length !== null) {
    range.length = Number(value.length);
  }
  for (const [name, entry] of Object.entries(range)) {
    if (!Number.isFinite(entry) || entry < 0) {
      __r2Reject(binding, "get(range)", `\`${name}\` must be a whole number`);
    }
  }
  return Object.keys(range).length ? range : undefined;
};
// R2 hashes an object's bytes and hands the digests back as
// `ArrayBuffer`s, with a `toJSON()` that spells them in hex.
const __r2Checksums = (hex) => {
  const checksums = {
    toJSON() {
      const json = {};
      for (const [name, digest] of Object.entries(hex)) json[name] = digest;
      return json;
    },
  };
  for (const [name, digest] of Object.entries(hex)) {
    checksums[name] = __r2Bytes(digest);
  }
  return checksums;
};
// One object as R2 describes it. `object` is the host's record; `body`,
// when there is one, makes this an `R2ObjectBody`.
const __r2Object = (object, body) => {
  const http = { ...object.http };
  if (http.cacheExpiry !== undefined) {
    http.cacheExpiry = new Date(http.cacheExpiry);
  }
  const etag = object.etag ? String(object.etag).replace(/^"|"$/g, "") : "";
  const r2 = {
    key: object.key,
    version: object.version ?? etag,
    size: object.size,
    etag,
    httpEtag: etag ? `"${etag}"` : "",
    uploaded: new Date(object.uploaded),
    httpMetadata: http,
    customMetadata: object.custom ?? {},
    checksums: __r2Checksums(object.checksums ?? {}),
    storageClass: object.storageClass ?? "Standard",
    // R2 fills the response headers from the object's own metadata, which
    // is what makes `return new Response(object.body, { headers })` serve
    // a stored file correctly.
    writeHttpMetadata(headers) {
      const write = (name, value) => {
        if (value !== undefined && value !== null) headers.set(name, value);
      };
      write("content-type", http.contentType);
      write("content-language", http.contentLanguage);
      write("content-disposition", http.contentDisposition);
      write("content-encoding", http.contentEncoding);
      write("cache-control", http.cacheControl);
      if (http.cacheExpiry !== undefined) {
        headers.set("expires", http.cacheExpiry.toUTCString());
      }
    },
  };
  if (object.range) r2.range = { ...object.range };
  if (!body) return r2;
  const drain = () => __r2Drain(body);
  r2.body = body;
  Object.defineProperty(r2, "bodyUsed", {
    get: () => body.locked || body._disturbed === true,
  });
  r2.arrayBuffer = async () => (await drain()).buffer;
  r2.bytes = drain;
  r2.text = async () => new TextDecoder().decode(await drain());
  r2.json = async () => JSON.parse(new TextDecoder().decode(await drain()));
  r2.blob = async () => new Blob([await drain()]);
  return r2;
};
// The write-side options every writing method shares, in the shape the
// host ops read.
const __r2WriteOptions = (binding, method, options) => {
  const o = options ?? {};
  if (o.ssecKey !== undefined) {
    __r2Reject(
      binding,
      `${method}(ssecKey)`,
      "celld has no customer-key encryption",
    );
  }
  const custom = {};
  let customBytes = 0;
  const encoder = new TextEncoder();
  for (const [name, value] of Object.entries(o.customMetadata ?? {})) {
    custom[name] = String(value);
    customBytes += encoder.encode(name).length +
      encoder.encode(custom[name]).length;
  }
  // R2 caps the user metadata headers at 8 KiB of names and values; past the
  // cap a bucket refuses the write.
  if (customBytes > 8192) {
    throw __r2Failure(
      method,
      "Your metadata headers exceed the maximum allowed metadata size.",
      10012,
    );
  }
  const verify = {};
  for (const name of ["md5", "sha1", "sha256", "sha384", "sha512"]) {
    if (o[name] === undefined || o[name] === null) continue;
    const hex = __r2Hex(o[name]);
    if (hex === null) {
      __r2Reject(
        binding,
        `${method}(${name})`,
        "a checksum is hex or an ArrayBuffer",
      );
    }
    verify[name] = hex;
  }
  const storageClass = o.storageClass === undefined || o.storageClass === null
    ? undefined
    : String(o.storageClass);
  if (storageClass !== undefined &&
    !["Standard", "InfrequentAccess"].includes(storageClass)
  ) {
    __r2Reject(
      binding,
      `${method}(storageClass)`,
      `${storageClass} is not an R2 storage class`,
    );
  }
  return {
    http: __r2Http(o.httpMetadata),
    custom,
    storageClass,
    onlyIf: __r2OnlyIf(o.onlyIf),
    verify,
  };
};
// A `put` body, as either the bytes to send in one request or the stream
// to feed the host chunk by chunk. R2 takes all of these.
const __r2Value = async (binding, value) => {
  if (value === undefined || value === null) return new Uint8Array(0);
  if (typeof value === "string") return new TextEncoder().encode(value);
  if (value instanceof Uint8Array) return value;
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (typeof Blob !== "undefined" && value instanceof Blob) {
    return new Uint8Array(await value.arrayBuffer());
  }
  if (value && typeof value.getReader === "function") return value;
  return __r2Reject(
    binding,
    "put",
    "a body is a string, an ArrayBuffer, a view, a Blob, a ReadableStream, or null",
  );
};
// Feed a `ReadableStream` body to the host one chunk at a time. The host
// writes one request when the whole body fits in a part and a multipart
// upload when it does not, so a Worker can stream a body far larger than
// its heap.
const __r2PutStream = async (bucketName, key, stream, options) => {
  const id = Number(await __r2_put_begin(bucketName, key, JSON.stringify(options)));
  const reader = stream.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.length === 0) continue;
      await __r2_put_chunk(
        id,
        value instanceof Uint8Array
          ? value
          : new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
      );
    }
  } catch (error) {
    await __r2_put_end(id, true);
    throw error;
  }
  return JSON.parse(await __r2_put_end(id, false));
};
// One open multipart upload. `id` resolves to the host's upload id, so
// `resumeMultipartUpload` can hand back a handle without awaiting -- as R2
// does -- and surface a bad id on the first method that uses it.
const __r2Multipart = (binding, bucketName, key, id) => ({
  key,
  get uploadId() {
    return String(id.value ?? "");
  },
  async uploadPart(partNumber, value, options) {
    if (options?.ssecKey !== undefined) {
      __r2Reject(binding, "uploadPart(ssecKey)", "celld has no customer-key encryption");
    }
    const body = await __r2Value(binding, value);
    const bytes = body instanceof Uint8Array ? body : await __r2Drain(body);
    const r = JSON.parse(await __r2_mp_part(await id.host, partNumber | 0, bytes));
    // The object store owns the part list this completion acts on, so it
    // never hands back a part etag to name one with.
    return { partNumber: r.partNumber, etag: "" };
  },
  async complete(parts) {
    const numbers = (parts ?? []).map((part) => part.partNumber | 0);
    return __r2Object(JSON.parse(
      await __r2_mp_complete(await id.host, JSON.stringify(numbers)),
    ));
  },
  async abort() {
    await __r2_mp_abort(await id.host);
  },
});
__celld.__makeR2Bucket = (binding, bucketName) => ({
  async head(key) {
    const name = __r2Key(binding, "head", key);
    const r = JSON.parse(await __r2_head(bucketName, name));
    return r.state === "miss" ? null : __r2Object(r.object);
  },
  async get(key, options) {
    const name = __r2Key(binding, "get", key);
    const o = options ?? {};
    if (o.ssecKey !== undefined) {
      __r2Reject(binding, "get(ssecKey)", "celld has no customer-key encryption");
    }
    const request = {
      range: __r2Range(binding, o.range),
      onlyIf: __r2OnlyIf(o.onlyIf),
    };
    const r = JSON.parse(await __r2_get(bucketName, name, JSON.stringify(request)));
    if (r.state === "miss") return null;
    // A refused `onlyIf` answers the object without its body, which is how
    // a caller tells "not modified" from "not there".
    if (r.state === "unmet") return __r2Object(r.object);
    return __r2Object(r.object, new CelldHttpBodyStream(r.streamId));
  },
  async put(key, value, options) {
    const name = __r2Key(binding, "put", key);
    const write = __r2WriteOptions(binding, "put", options);
    const body = await __r2Value(binding, value);
    const r = body instanceof Uint8Array
      ? JSON.parse(await __r2_put(bucketName, name, body, JSON.stringify(write)))
      : await __r2PutStream(bucketName, name, body, write);
    // R2 answers a refused `onlyIf` with `null` rather than throwing.
    return r.stored ? __r2Object(r.object) : null;
  },
  async delete(keys) {
    const list = (Array.isArray(keys) ? keys : [keys]).map((key) =>
      __r2Key(binding, "delete", key)
    );
    if (list.length > 1000) {
      throw new Error(
        `R2 delete (binding ${binding}) takes at most 1000 keys, not ${list.length}`,
      );
    }
    if (list.length) await __r2_delete(bucketName, JSON.stringify(list));
  },
  async list(options) {
    const o = __r2ListOptions(options);
    // `limit` is an int: a non-finite value is 0, a fraction truncates, and
    // R2's MaxKeys rule refuses a bound that converts to zero or is over 1000.
    // Only -1 is R2's "use the default page" sentinel, and an absent limit is
    // that same page.
    let limit = 0;
    if (o.limit !== undefined) {
      const requested = __r2Int32(o.limit);
      if (requested === 0 || requested > 1000 || requested < -1) {
        throw __r2Failure(
          "list", "MaxKeys params must be positive integer <= 1000.", 10022);
      }
      limit = requested > 0 ? requested : 0;
    }
    const include = o.include === undefined ? [] : o.include;
    if (!Array.isArray(include)) throw __r2ListFieldType("include", "Array");
    for (const entry of include) {
      if (!["httpMetadata", "customMetadata"].includes(entry)) {
        __r2Reject(binding, "list(include)", `${entry} is not an R2 listing extra`);
      }
    }
    const request = {
      prefix: __r2ListString(o, "prefix", ""),
      cursor: __r2ListString(o, "cursor", null),
      startAfter: __r2ListString(o, "startAfter", null),
      limit,
      delimiter: __r2ListString(o, "delimiter", null),
      include: include.length > 0,
    };
    const r = JSON.parse(await __r2_list(bucketName, JSON.stringify(request)));
    const objects = r.objects.map((object) => {
      // A listing carries the extras it was asked for and nothing else,
      // so a caller cannot mistake an empty map for an empty object.
      if (!include.includes("httpMetadata")) object.http = {};
      if (!include.includes("customMetadata")) object.custom = {};
      return __r2Object(object);
    });
    // R2 omits `cursor` entirely when the listing is complete, and callers
    // test `truncated` before reading it.
    const page = { objects, truncated: r.truncated, delimitedPrefixes: r.prefixes };
    if (r.truncated && r.cursor) page.cursor = r.cursor;
    return page;
  },
  async createMultipartUpload(key, options) {
    const name = __r2Key(binding, "createMultipartUpload", key);
    const write = __r2WriteOptions(binding, "createMultipartUpload", options);
    if (write.onlyIf) {
      __r2Reject(
        binding,
        "createMultipartUpload(onlyIf)",
        "a multipart completion takes no precondition",
      );
    }
    // R2 takes a checksum on `put`, which sees the whole body, and not on a
    // multipart upload, which never does.
    for (const name of Object.keys(write.verify)) {
      __r2Reject(binding, `createMultipartUpload(${name})`, "R2 takes a checksum on `put`");
    }
    const uploadId = await __r2_mp_begin(bucketName, name, JSON.stringify(write));
    return __r2Multipart(binding, bucketName, name, {
      value: uploadId,
      host: Promise.resolve(Number(uploadId)),
    });
  },
  // R2 hands back a handle without checking it; so does this, and the
  // first method that uses it says whether the upload is still open.
  resumeMultipartUpload(key, uploadId) {
    const name = __r2Key(binding, "resumeMultipartUpload", key);
    const id = String(uploadId);
    const host = __r2_mp_resume(bucketName, name, id).then(Number);
    // A handle nobody uses must not become an unhandled rejection; the
    // first method that awaits `host` still sees the failure.
    host.catch(() => {});
    return __r2Multipart(binding, bucketName, name, { value: id, host });
  },
});
// A host timer op resolves once, so an interval arms a new one after every
// round. `__timers` maps the id the caller holds to the op that is armed
// right now: for a timeout that is the same id, and for an interval it is a
// fresh id each round. Clearing therefore cancels the armed op, not the id.
const __timers = new Map();
// Timers of a Durable Object whose event ended before their deadline, by the
// cell and the id the caller holds. A timer op belongs to the event that armed
// it and is rejected, or dropped, when that event ends, but its callback must
// not run before its deadline, and a promise built on it must not wait for
// ever. The record stays until the timer fires or is cleared, and the object
// runs it: from the first turn of a live event of the same cell
// (`__rehomeTimers`) its timer is armed again for the time it has left, and
// again if that event ends first. If no event takes it, the object runs it at
// its deadline in an event of its own (`__timerWake`). A cell keeps at most
// `__orphanCaps.cell` of them; past that the oldest is dropped and its callback
// never runs. A stateless Worker keeps none: its timer ends with its request.
// These tables are read and written through the captured primitives too.
const __orphanCaps = { cell: 1024, total: 16384 };
// Lowers the caps; reachable only from the host, which a test uses.
__celld.__setOrphanCaps = (cell, total) => {
  __orphanCaps.cell = cell;
  __orphanCaps.total = total;
};
// The timers that wait for a live event to run them, per cell and across cells,
// each oldest first. Entering, leaving and dropping the oldest are O(1).
const __waiting = new Map();
const __waitingAll = new Map();
// The timers of cells that a host op is sleeping for, by that op: the ones armed
// again for a live event, which hold no place against the caps while that event
// runs them, and the first arming of every other. The host names the ops that
// were lost with their event, and those wait again.
const __armedAgain = new Map();
__celld.__orphanedTimerCount = () => __mapSize(__waitingAll);
__celld.__armedAgainCount = () => __mapSize(__armedAgain);
// Resets `n` other objects, for the host's test that one's timers stay.
__celld.__dropTimersOfOthersForTest = (n) => {
  for (let i = 0; i < n; i++) __dropCellTimers("Other:" + i, false);
  return 0;
};
__celld.__waitingAbortCount = () => {
  let count = 0;
  for (let __i1 = 0, __l1 = __mapValues(__waitingAll); __i1 < __l1.length; __i1++) {
    const timer = __l1[__i1];
    if (timer.abort) count++;
  }
  return count;
};
const __addWaiting = (timer) => {
  let timers = __mapGet(__waiting, timer.origin);
  if (timers === undefined) __mapSet(__waiting, timer.origin, timers = new Map());
  __mapDelete(timers, timer.id);
  __mapSet(timers, timer.id, timer);
  __mapDelete(__waitingAll, timer.id);
  __mapSet(__waitingAll, timer.id, timer);
};
const __removeWaiting = (timer) => {
  const timers = __mapGet(__waiting, timer.origin);
  if (timers !== undefined) {
    __mapDelete(timers, timer.id);
    if (__mapSize(timers) === 0) __mapDelete(__waiting, timer.origin);
  }
  __mapDelete(__waitingAll, timer.id);
};
// A timer that fired, or was cleared, leaves nothing behind.
const __forgetTimer = (id) => {
  const waiting = __mapGet(__waitingAll, id);
  if (waiting !== undefined) __removeWaiting(waiting);
  const op = __mapGet(__timers, id);
  if (op !== undefined) __mapDelete(__armedAgain, op);
};
let __droppedTimers = 0;
const __dropTimer = (timer) => {
  __removeWaiting(timer);
  __mapDelete(__armedAgain, timer.op);
  // A waiting timer's op died with its event, so there is nothing to cancel.
  __mapDelete(__timers, timer.id);
  __droppedTimers++;
};
// Past a cap the oldest waiting timer is dropped, and its callback never runs.
// A timeout signal's timer goes before a timer the code set itself: one that
// nothing waits on is the cheapest to lose, and a loop that makes a signal per
// request must not push a real `setTimeout` out.
// One pass over the timers drops all that are over the cap, not one pass for
// each. A timer that is due already is not what makes room: it runs at the next
// wake, so a timer that is not due goes first, a timeout signal's before one the
// code set, and a due one only when nothing else is left. The work is counted,
// for a test: it stays a few visits for each timer that was added.
let __capWork = 0;
__celld.__capWork = () => __capWork;
const __dropPast = (timers, cap, slack) => {
  if (timers === undefined || __mapSize(timers) <= cap + slack) return;
  let over = __mapSize(timers) - cap;
  const all = __mapValues(timers);
  __capWork += all.length;
  const now = __timer_now();
  for (let turn = 0; turn < 4 && over > 0; turn++) {
    const due = turn >= 2;
    const abort = turn % 2 === 0;
    for (let i = 0; i < all.length && over > 0; i++) {
      const timer = all[i];
      if ((timer.deadline <= now) !== due || (timer.abort === true) !== abort)
        continue;
      __dropTimer(timer);
      over--;
    }
  }
};
// The caps hold exactly where the timers are taken stock of. Where one is added,
// a large cap has a quarter to spare, so that a cell at its cap pays one pass
// for a quarter of its cap in additions, and not one for each.
const __capSlack = (cap, exact) => (exact || cap < 256 ? 0 : cap >> 2);
const __enforceOrphanCaps = (origin, exact = true) => {
  const cell = __orphanCaps.cell;
  const total = __orphanCaps.total;
  __dropPast(__mapGet(__waiting, origin), cell, __capSlack(cell, exact));
  __dropPast(__waitingAll, total, __capSlack(total, exact));
};
// How long until the first waiting timer of a cell is due, or -1 for none.
const __earliestLeft = (origin) => {
  const timers = __mapGet(__waiting, origin);
  if (timers === undefined) return -1;
  let earliest = Infinity;
  for (let __i2 = 0, __l2 = __mapValues(timers); __i2 < __l2.length; __i2++) {
    const timer = __l2[__i2];
    if (timer.deadline < earliest) earliest = timer.deadline;
  }
  return Math.max(0, earliest - __timer_now());
};
// One call to the host for all the timers an event orphans, not one each.
let __orphanedOrigins = new Map();
let __orphanReportQueued = false;
const __reportOrphans = (origin) => {
  __mapSet(__orphanedOrigins, origin, true);
  if (__orphanReportQueued) return;
  __orphanReportQueued = true;
  Promise.resolve().then(() => {
    __orphanReportQueued = false;
    // The drop count goes with the first cell only, so it is logged once. A
    // cell with nothing left waiting needs no entry on the host.
    let dropped = __droppedTimers;
    __droppedTimers = 0;
    const reported = __orphanedOrigins;
    __orphanedOrigins = new Map();
    for (let __i3 = 0, __l3 = __mapEntries(reported); __i3 < __l3.length; __i3++) {
      const origin = __l3[__i3][0];
      __timers_orphaned(
        origin,
        dropped,
        __mapSize(__mapGet(__waiting, origin) ?? new Map()),
        __earliestLeft(origin),
      );
      dropped = 0;
    }
  });
};
// The object a timer was made for: the instance of its cell that was running
// then, or being built, by its record in `__stateCells`. A timer of an object
// that was replaced since is stale, and never runs for the next one, whose state
// it would overwrite. The record names the instance and does not refer to it, so
// neither a timer nor an event that ended keeps an object that left alive.
const __constructing = new Map();
const __timerOwner = (origin) =>
  __mapGet(__constructing, origin) ??
  __weakGet(__stateCells, __cell.instances[origin]?.__celldState);
// The record of the instance an event was given rides on the async context
// frame its code runs in. Every continuation of the event carries that frame:
// what its handler arms after the object is reset, and what its `waitUntil` work
// arms after the handler answered, is that instance's, not the next one's. The
// record goes with the last continuation, and names the instance without
// referring to it.
const __ownerKey = Symbol("celld.owner");
const __armingOwner = (origin) => {
  const constructing = __mapGet(__constructing, origin);
  if (constructing !== undefined) return constructing;
  const frame = __als_get();
  const given = frame === undefined ? undefined : __mapGet(frame, __ownerKey);
  return given?.cell === origin ? given : __timerOwner(origin);
};
// Gives the event whose frame this is the instance it runs for.
const __giveOwner = (record) => {
  const frame = __als_get();
  if (frame !== undefined) __mapSet(frame, __ownerKey, record);
};
// Runs `fn` on a frame that names `record`, for an event that has none yet.
const __withOwner = (record, fn) => {
  const prior = __als_get();
  const frame = new Map(prior);
  __mapSet(frame, __ownerKey, record);
  __als_set(frame);
  try {
    return fn();
  } finally {
    __als_set(prior);
  }
};
const __stale = (timer) => timer.owner !== __timerOwner(timer.origin);
// Runs a timer callback in the async context it was made in, with the I/O
// context of the event that runs it: a callback armed again by the host is
// called from that event, and its `AsyncLocalStorage` stores are its own.
const __runInTimerFrame = (captured, fn) => {
  const current = __als_get();
  if (captured === undefined && current === undefined) return fn();
  const frame = new Map(captured);
  const ctx = current === undefined ? undefined : current.get(__ctxKey);
  if (ctx === undefined) frame.delete(__ctxKey);
  else frame.set(__ctxKey, ctx);
  __als_set(frame);
  try {
    return fn();
  } finally {
    __als_set(current);
  }
};
const __orphanTimer = (timer) => {
  __mapDelete(__armedAgain, timer.op);
  // A stateless Worker's timer ends with its request, and so does a timer of
  // an object that was replaced.
  if (timer.origin === "" || __stale(timer)) {
    __mapDelete(__timers, timer.id);
    return;
  }
  __addWaiting(timer);
  __enforceOrphanCaps(timer.origin, false);
  __reportOrphans(timer.origin);
};
// The ops the host says were lost with their event wait again.
const __absorbLostTimers = (lostOps) => {
  for (let __i4 = 0, __l4 = lostOps; __i4 < __l4.length; __i4++) {
    const op = __l4[__i4];
    const timer = __mapGet(__armedAgain, op);
    if (timer === undefined || __mapGet(__timers, timer.id) !== op) continue;
    __mapDelete(__armedAgain, op);
    if (__stale(timer)) {
      __mapDelete(__timers, timer.id);
      continue;
    }
    __addWaiting(timer);
  }
};
// Takes the ops the host has seen lost, so that what an event that ends in its
// first turn leaves is counted and capped as it is left, and not at the next
// wake.
const __SWEEP_EVERY = 256;
let __armSequence = 0;
// The cells that armed a timer since the last sweep: each is swept, not only the
// one that made the arm that came due.
let __armedOrigins = new Map();
const __noteArmed = (origin) => {
  if (origin === "") return;
  __mapSet(__armedOrigins, origin, true);
  if (++__armSequence % __SWEEP_EVERY !== 0) return;
  const armed = __mapEntries(__armedOrigins);
  __armedOrigins = new Map();
  for (let i = 0; i < armed.length; i++) __sweepLost(armed[i][0]);
};
const __sweepLost = (origin) => {
  __absorbLostTimers(__timers_lost(origin));
  __enforceOrphanCaps(origin);
  if (__mapGet(__waiting, origin) !== undefined || __droppedTimers > 0)
    __reportOrphans(origin);
};
// The timers of an object that is gone, or reset. Those whose event has ended
// go: they wait for the object, which would run them for the next instance. A
// timer that a live event still holds goes on, as on a cell that was not reset,
// and is dropped when that event ends, since it is stale then. `released` says
// that the cell itself has left the isolate, and then nothing of it goes on.
const __dropCellTimers = (scope, released) => {
  __absorbLostTimers(__timers_lost(scope));
  for (let __i5 = 0, __l5 = __mapValues(__mapGet(__waiting, scope) ?? new Map()); __i5 < __l5.length; __i5++) {
    const timer = __l5[__i5];
    __removeWaiting(timer);
    __mapDelete(__timers, timer.id);
  }
  if (released) {
    for (let __i6 = 0, __l6 = __mapEntries(__armedAgain); __i6 < __l6.length; __i6++) {
      const op = __l6[__i6][0];
      const timer = __l6[__i6][1];
      if (timer.origin !== scope) continue;
      __mapDelete(__armedAgain, op);
      __mapDelete(__timers, timer.id);
      __timer_cancel(op);
    }
  }
  __timers_forget(scope, released);
};
const __clearTimer = (id) => {
  __forgetTimer(id);
  const armed = __mapGet(__timers, id);
  if (armed === undefined) return;
  __mapDelete(__timers, id);
  __timer_cancel(armed);
};
// Orders timers by when they are due, and by when they were made when due
// together, without a method that code can replace: a sort through the array
// prototype would hand the timer records to it.
const __byDue = (a, b) =>
  a.deadline < b.deadline || (a.deadline === b.deadline && a.id <= b.id);
const __sortTimers = (items) => {
  const n = items.length;
  let from = items;
  for (let width = 1; width < n; width *= 2) {
    const into = [];
    for (let left = 0; left < n; left += 2 * width) {
      const mid = left + width < n ? left + width : n;
      const right = left + 2 * width < n ? left + 2 * width : n;
      let i = left;
      let j = mid;
      while (i < mid && j < right)
        __append(into, __byDue(from[i], from[j]) ? from[i++] : from[j++]);
      while (i < mid) __append(into, from[i++]);
      while (j < right) __append(into, from[j++]);
    }
    from = into;
  }
  return from;
};
// The timers of a cell that wait, those due by `by` first, in the order they
// are due, and in the order they were made when due together.
const __dueTimers = (origin, by) => {
  const due = [];
  for (let __i7 = 0, __l7 = __mapValues(__mapGet(__waiting, origin) ?? new Map()); __i7 < __l7.length; __i7++) {
    const timer = __l7[__i7];
    if (timer.deadline <= by) __append(due, timer);
  }
  return __sortTimers(due);
};
// A live event takes the timers that are due within `__REARM_WINDOW` ms. The
// rest wait for the cell's own wake, which the host sets from what is
// reported here.
const __REARM_WINDOW = 1000;
// Does the code running now hold the gate of `scope`, or wait in its line for
// it? An event that does runs alone, and a callback armed for it would join its
// transaction, or its block, and be rolled back or nested with it.
const __holdsOrWaitsForGate = (scope) => {
  if (__belongsToBlock(scope) || __carriesSection(scope)) return true;
  const context = String(__io_context_id());
  const driver = String(__io_context_id(true));
  const waits = __mapGet(__cellWaits, scope);
  if (waits === undefined) return false;
  const waiting = __setValues(waits);
  for (let i = 0; i < waiting.length; i++) {
    if (waiting[i].reaction === context || waiting[i].owner === driver) return true;
  }
  return false;
};
__celld.__rehomeTimers = (origin, lostOps) => {
  __absorbLostTimers(lostOps);
  // Such an event leaves the timers to the cell's own wake, which takes its
  // place in the line like any other event. The due ones go first: the caps
  // are enforced after, so a timer that is due is not what makes room.
  const taken = __holdsOrWaitsForGate(origin)
    ? []
    : __dueTimers(origin, __timer_now() + __REARM_WINDOW);
  let armed = 0;
  for (let __i8 = 0, __l8 = taken; __i8 < __l8.length; __i8++) {
    const timer = __l8[__i8];
    __removeWaiting(timer);
    // One that waited while its object was replaced is not armed for the next.
    if (__stale(timer)) {
      __mapDelete(__timers, timer.id);
      continue;
    }
    timer.rearm(origin);
    armed++;
  }
  __enforceOrphanCaps(origin);
  if (__mapGet(__waiting, origin) !== undefined || __droppedTimers > 0)
    __reportOrphans(origin);
  return armed > 0;
};
// Makes a cell resident for the host's test of `__timerWake`, which no
// Durable Object class stands behind there.
__celld.__residentForTest = (origin) => {
  __cell.instances[origin] = {};
};
// The object runs the waiting timers of its own that are due, in an event of
// its own, when no live event took them first. The rest keep waiting, and the
// host is told when the next one is due.
__celld.__timerWake = (origin, lostOps) => {
  // The cell may have left this isolate while the host slept.
  if (__cell.instances[origin] === undefined) return;
  __absorbLostTimers(lostOps);
  for (let __i9 = 0, __l9 = __dueTimers(origin, __timer_now()); __i9 < __l9.length; __i9++) {
    const timer = __l9[__i9];
    // A callback that ran just now may have cleared this one.
    if (__mapGet(__waitingAll, timer.id) !== timer) continue;
    __removeWaiting(timer);
    if (__stale(timer)) {
      __mapDelete(__timers, timer.id);
      continue;
    }
    try {
      timer.fire();
    } catch (error) {
      __reportHandlerError("timer callback", error);
    }
  }
  __enforceOrphanCaps(origin);
  if (__mapGet(__waiting, origin) !== undefined || __droppedTimers > 0)
    __reportOrphans(origin);
};
// The signals `AbortSignal.timeout` made, here and over RPC. A call that waits
// for one is not hung: it fires without anyone's action.
const __timeoutSignals = new WeakSet();
// A timer that cannot keep its event alive, for `AbortSignal.timeout`. A
// Durable Object keeps it past its event: the object runs it at its deadline,
// and a call it makes later can wait on its signal. A stateless Worker's ends
// with its request, which no other request can wait on.
const __abortAfter = (controller, ms) => {
  const abort = () => {
    try {
      controller.abort(new DOMException(
        "The operation was aborted due to timeout", "TimeoutError",
      ));
    } catch (error) {
      // The signal is aborted already; the listener's error is not dropped.
      __reportHandlerError("AbortSignal.timeout abort listener", error);
    }
  };
  if (__timer_origin() === "") {
    __op_timer(__timer_alloc(), ms | 0, true, "").then(abort, () => {});
    return;
  }
  __startTimeout(abort, ms, [], true);
};
// The ops of timers armed again for an event end in no order of their own, so
// the first to end runs every timer of the cell that is due with it, in the
// order they are due. The others' ops end later, and find nothing left to run.
const __fireDueRearmed = (first) => {
  const now = __timer_now();
  const due = [first];
  for (let __i10 = 0, __l10 = __mapValues(__armedAgain); __i10 < __l10.length; __i10++) {
    const timer = __l10[__i10];
    if (timer !== first && timer.origin === first.origin && timer.rearmed &&
        timer.deadline <= now) __append(due, timer);
  }
  const ordered = __sortTimers(due);
  for (let i = 0; i < ordered.length; i++) {
    const timer = ordered[i];
    if (__mapGet(__timers, timer.id) !== timer.op) continue;
    try {
      timer.fire();
    } catch (error) {
      if (timer === first) throw error;
      __reportHandlerError("timer callback", error);
    }
  }
};
const __startTimeout = (cb, ms, a, unrefed) => {
  const id = __timer_alloc();
  const origin = __timer_origin();
  const delay = ms | 0;
  const frame = __als_get();
  const timer = {
    id,
    origin,
    owner: __armingOwner(origin),
    op: id,
    deadline: __timer_now() + delay,
    // A timeout signal's timer, which nothing waits on.
    abort: unrefed,
    rearm: (at) => arm(__timer_alloc(), Math.max(0, timer.deadline - __timer_now()), at, true),
    // The callback, once the sleep ended or the object ran the timer itself.
    fire: () => {
      __forgetTimer(id);
      __mapDelete(__timers, id);
      __runInTimerFrame(frame, () => cb(...a));
    },
  };
  // `at` is set when the timer runs unreferenced, so that it cannot keep its
  // event open, and is undefined for a referenced timer.
  const arm = (op, left, at, rearmed) => {
    timer.op = op;
    __mapSet(__timers, id, op);
    // The host says which ops of a cell it dropped before their deadline,
    // whether or not their event told this side.
    if (origin !== "") __mapSet(__armedAgain, op, timer);
    timer.rearmed = rearmed === true;
    __op_timer(op, left, at !== undefined, origin, rearmed === true).then(() => {
      if (__mapGet(__timers, id) !== op) return;
      if (timer.rearmed) __fireDueRearmed(timer);
      else timer.fire();
    }, () => {
      // The op died with its event, not at its deadline.
      if (__mapGet(__timers, id) !== op) return;
      __orphanTimer(timer);
    });
  };
  arm(id, delay, unrefed ? origin : undefined);
  __noteArmed(origin);
  return id;
};
globalThis.setTimeout = (cb, ms, ...a) => __startTimeout(cb, ms, a, false);
// How many rounds of one interval may be running at once. A callback that
// outlasts its period would otherwise start one more on every round for as
// long as the object lives. The object skips a round of its own that finds the
// limit, and says so. A callback that never settles stops its own interval, and
// nothing else.
const __MAX_RUNNING_ROUNDS = 8;
globalThis.setInterval = (cb, ms, ...a) => {
  const id = __timer_alloc();
  const origin = __timer_origin();
  const delay = ms | 0;
  const frame = __als_get();
  const timer = {
    id,
    origin,
    owner: __armingOwner(origin),
    op: id,
    deadline: __timer_now() + delay,
    // Whether the rounds are armed again for a live event, and for which cell.
    at: undefined,
    // How many rounds are still running.
    running: 0,
    rearm: (at) => arm(__timer_alloc(), Math.max(0, timer.deadline - __timer_now()), at, true),
    // One round the object runs itself, as no live event took the timer: the
    // next round waits as this one did.
    fire: () => {
      timer.deadline = __timer_now() + delay;
      __addWaiting(timer);
      round(true);
    },
  };
  // One run of the callback. A round the object runs while the rounds before it
  // are at the limit is skipped.
  const round = (byObject) => {
    if (byObject && timer.running >= __MAX_RUNNING_ROUNDS) {
      // Said once for each run of skipped rounds, not for each.
      if (!timer.skipping) {
        timer.skipping = true;
        __log("warn",
          "an interval round was skipped: " + __MAX_RUNNING_ROUNDS +
          " rounds of this interval are still running");
      }
      return;
    }
    timer.skipping = false;
    const result = __runInTimerFrame(frame, () => cb(...a));
    if (typeof result?.then === "function") {
      timer.running++;
      const done = () => { timer.running--; };
      result.then(done, done);
    }
  };
  const arm = (armed, left, at, rearmed) => {
    __mapDelete(__armedAgain, timer.op);
    timer.op = armed;
    timer.at = at;
    __mapSet(__timers, id, armed);
    if (origin !== "") __mapSet(__armedAgain, armed, timer);
    __op_timer(armed, left, at !== undefined, origin, rearmed === true).then(() => {
      // Cancelling drops the entry and cancelling then re-arming replaces
      // it, so a round whose op is no longer the armed one is dead and
      // stops here. A cancelled op still resolves, which is why this test
      // is on identity and not on the op alone.
      if (__mapGet(__timers, id) !== armed) return;
      // Arm the next round before the callback runs. A `clearInterval`
      // inside the callback must end the interval, and arming after the
      // callback would undo it. A round armed again for a live event keeps
      // every later round unreferenced, or the interval would hold that
      // event open; its deadline is this round's, not the first.
      timer.deadline = __timer_now() + delay;
      arm(__timer_alloc(), delay, timer.at, timer.at !== undefined);
      round(timer.at !== undefined);
    }, () => {
      // The op died with its event: a live one arms the round again for the
      // time it has left.
      if (__mapGet(__timers, id) !== armed) return;
      __orphanTimer(timer);
    });
  };
  arm(id, delay);
  __noteArmed(origin);
  return id;
};
// One id space and one cancel, because a caller can cross the two.
globalThis.clearTimeout = __clearTimer;
globalThis.clearInterval = __clearTimer;

const __primFinalizerRegister = FinalizationRegistry.prototype.register;
const __primFinalizerUnregister = FinalizationRegistry.prototype.unregister;
const __sqlCursorFinalizer = typeof FinalizationRegistry === "function"
  ? new FinalizationRegistry(({ id, cell }) => {
    // The collector can run in another cell's event, so the close says whose
    // cursor it is, as a reset of a cell does for the cell's transaction.
    try {
      __cell_delegate(cell, true);
    } catch {
      return;
    }
    try {
      __sql_cursor_close(id);
    } finally {
      __cell_delegate(cell, false);
    }
  })
  : null;
// Closes the host's cursor `id` of `cell` once `cursor` is collected. Not done
// by the constructor: a script reaches that through `cursor.constructor`, and
// could name another cell and its cursor. The registry is called through
// captured functions, so no script is handed it either.
const __closeWhenCollected = (cursor, id, cell) => {
  if (!cursor._cursorId || !__sqlCursorFinalizer) return cursor;
  cursor._finalizerToken = {};
  __primReflectApply(__primFinalizerRegister, __sqlCursorFinalizer,
    [cursor, { id, cell }, cursor._finalizerToken]);
  return cursor;
};

// A `SqlStorageCursor` over one exec's result (Cloudflare DO SQL API).
class SqlCursor {
  // `res` is what `__sql_cursor_start` returns: V8 values throughout, with the
  // first row already stepped. A failing query throws out of the op, so there
  // is no in-band error field to test here.
  constructor(res) {
    this.columns = res.columns;
    this.rowsWritten = Number(res.rowsWritten || 0);
    this.reusedCachedQueryForTest = Boolean(res.reusedCachedQuery);
    this._deferredError = null;
    this._cursorId = Number(res.cursorId || 0);
    this._prefetched = res.row;
    this.rowsRead = this._prefetched === null ? 0 : 1;
    this._finalizerToken = null;
  }
  _obj(r) { const o = {}; for (let i = 0; i < this.columns.length; i++) o[this.columns[i]] = r[i]; return o; }
  _finishNative() {
    if (this._finalizerToken && __sqlCursorFinalizer)
      __primReflectApply(__primFinalizerUnregister, __sqlCursorFinalizer,
        [this._finalizerToken]);
    this._finalizerToken = null;
    this._cursorId = 0;
  }
  _advanceNative() {
    if (!this._cursorId) {
      this._prefetched = null;
      return;
    }
    // The op answers with V8 values, not JSON: an array is a row, a number is
    // the cursor's final rowsWritten, and a failure throws. The throw is
    // caught and deferred, because a consumer must still receive the last good
    // row -- the error belongs to the call after it, not to this one.
    let result;
    try {
      result = __sql_cursor_next(this._cursorId);
    } catch (error) {
      this._deferredError = error;
      this._prefetched = null;
      this._finishNative();
      return;
    }
    if (Array.isArray(result)) {
      this._prefetched = result;
      this.rowsRead++;
      return;
    }
    this.rowsWritten = Number(result || this.rowsWritten);
    this._prefetched = null;
    this._finishNative();
  }
  _nextRaw() {
    if (this._deferredError) {
      const error = this._deferredError;
      this._deferredError = null;
      throw error;
    }
    if (this._prefetched === null) return { done: true };
    const value = this._prefetched;
    this._advanceNative();
    return { done: false, value };
  }
  toArray() {
    const rows = [];
    while (true) {
      const result = this.next();
      if (result.done) return rows;
      rows.push(result.value);
      if (__heap_limit_excessively_exceeded())
        throw new Error(
          "the isolate is over its V8 heap limit, so it stopped " +
          "materializing a result set (see CELLD_V8_HEAP_LIMIT_MB)");
    }
  }
  one() {
    const first = this.next();
    if (first.done)
      throw new Error("Expected exactly one result from SQL query, but got no results");
    if (!this.next().done)
      throw new Error("Expected exactly one result from SQL query, but got multiple results");
    return first.value;
  }
  *raw() {
    while (true) {
      const result = this._nextRaw();
      if (result.done) return;
      yield result.value;
    }
  }
  get columnNames() { return this.columns; }
  next() {
    const result = this._nextRaw();
    return result.done ? result : { done: false, value: this._obj(result.value) };
  }
  [Symbol.iterator]() { return this; }
}
const __storageClosed = () =>
  new Error("the Durable Object was reset; this event's storage is closed");
class SqlStorage {
  // The state is what the abort guard in `exec` reads; a storage built
  // without one would bypass the guard silently.
  constructor(scope, state, storage) {
    if (!state) throw new TypeError("SqlStorage requires its DurableObjectState");
    this._scope = scope;
    this._state = state;
    this._storage = storage;
  }
  prepare(query) {
    this._storage._assertTransactionActive("sql.prepare");
    const storage = this;
    const source = String(query);
    return (...binds) => storage.exec(source, ...binds);
  }
  exec(query, ...binds) {
    this._storage._assertTransactionActive("sql.exec");
    // A callback that outlived its block runs on an object that was reset,
    // whose replacement uses the same connection: a statement from it
    // would land in the replacement's state.
    if (this._state._aborted) throw __storageClosed();
    const jsonBinds = [];
    const byteBinds = [];
    for (let index = 0; index < binds.length; index++) {
      const value = binds[index];
      let bytes;
      if (value instanceof ArrayBuffer) {
        bytes = new Uint8Array(value);
      } else if (ArrayBuffer.isView(value)) {
        bytes = new Uint8Array(
          value.buffer, value.byteOffset, value.byteLength,
        );
      }
      if (bytes === undefined) {
        jsonBinds.push(value);
      } else {
        // Copy every buffer before JSON.stringify can call a later value's
        // toJSON(). That callback can resize, detach, or mutate this backing
        // buffer, but exec() has already accepted the bytes at this point.
        byteBinds.push([index, new Uint8Array(bytes)]);
        jsonBinds.push(null);
      }
    }
    const json = JSON.stringify(jsonBinds);
    const cell = this._scope;
    const started = byteBinds.length === 0
      ? __sql_cursor_start(cell, query, json)
      : __sql_cursor_start(cell, query, json, byteBinds);
    return __closeWhenCollected(new SqlCursor(started), started.cursorId, cell);
  }
  ingest(input) {
    this._storage._assertTransactionActive("sql.ingest");
    const result = JSON.parse(__sql_ingest(this._scope, String(input)));
    if (result.error) throw new Error("SQL error: " + result.error);
    return result;
  }
  get databaseSize() {
    this._storage._assertTransactionActive("sql.databaseSize");
    return __sql_database_size(this._scope);
  }
  setMaxPageCountForTest(pages) {
    if (typeof __sql_set_max_page_count_for_test !== "function")
      throw new Error("setMaxPageCountForTest is only available in tests");
    __sql_set_max_page_count_for_test(this._scope, Number(pages));
  }
  setWriteFaultForTest(enabled) {
    if (typeof __sql_set_write_fault_for_test !== "function")
      throw new Error("setWriteFaultForTest is only available in tests");
    __sql_set_write_fault_for_test(!!enabled);
  }
  setCacheSizeForTest(pages) {
    if (typeof __sql_set_cache_size_for_test !== "function")
      throw new Error("setCacheSizeForTest is only available in tests");
    __sql_set_cache_size_for_test(this._scope, Number(pages));
  }
  setInterruptFaultForTest(enabled) {
    if (typeof __sql_set_interrupt_fault_for_test !== "function")
      throw new Error(
        "setInterruptFaultForTest is only available in tests");
    __sql_set_interrupt_fault_for_test(this._scope, !!enabled);
  }
  registerNomemFunctionForTest() {
    if (typeof __sql_register_nomem_function_for_test !== "function")
      throw new Error(
        "registerNomemFunctionForTest is only available in tests");
    __sql_register_nomem_function_for_test(this._scope);
  }
}
function __readStoredValue(scope, key, read) {
  try {
    return read();
  } catch (error) {
    const message = String(error && error.message || error);
    if (!message.toLowerCase().includes("deserialize cloned data"))
      throw error;
    const contextual = new Error(
      "actor storage deserialization failed; actorId = " +
      scope + "; key = " + key + "; " + message,
    );
    contextual.cause = error;
    throw contextual;
  }
}
class SyncKvListIterator {
  constructor(root, generation, cursor) {
    this._root = root;
    this._generation = generation;
    this._cursor = cursor;
  }
  [Symbol.iterator]() { return this; }
  next() {
    if (this._generation !== this._root._syncKvListGeneration) {
      throw new Error(
        "kv.list() iterator was invalidated because a new call to kv.list() was started. " +
        "Only one kv.list() iterator can exist at a time.",
      );
    }
    const value =
      __storage_sync_list_next(this._cursor, __storedSentinel);
    if (value === null) return { done: true, value: undefined };
    value[1] = __unwrapStored(value[1]);
    return { done: false, value };
  }
}
class SyncKvStorage {
  constructor(storage) {
    this._storage = storage;
    this._root = storage._transactionRoot;
  }
  get(key) {
    this._storage._assertTransactionActive("kv.get");
    key = String(key);
    return __unwrapStored(__readStoredValue(
      this._storage._scope, key,
      () => __storage_get(this._storage._scope, key,
                          __storedSentinel),
    ));
  }
  put(key, value) {
    this._storage._assertTransactionActive("kv.put");
    key = String(key);
    try {
      __storage_put(this._storage._scope, key, value);
    } catch (error) {
      __storage_put_serialized(this._storage._scope, key,
                               __storedBytes(value, error));
    }
  }
  delete(key) {
    this._storage._assertTransactionActive("kv.delete");
    return __storage_delete(this._storage._scope, String(key));
  }
  list(options = {}) {
    this._storage._assertTransactionActive("kv.list");
    const generation = ++this._root._syncKvListGeneration;
    const cursor = __storage_sync_list_start(
      this._storage._scope, JSON.stringify(options),
    );
    return new SyncKvListIterator(
      this._root, generation, cursor,
    );
  }
}
class DurableObjectStorage {
  constructor(
    scope,
    state = null,
    transactionRoot = null,
    transactionDepth = 0,
    transactionControl = null,
  ) {
    this._scope = scope;
    this._state = state;
    this.sql = new SqlStorage(scope, state, this);
    this._transactionRoot = transactionRoot || this;
    this._transactionDepth = transactionDepth;
    this._transactionControl = transactionControl;
    if (!transactionRoot) {
      this._transactionSerial = 0;
      this._heldTail = undefined;
      this._transactionOwner = "";
      this._activeTransaction = null;
      this._activeSyncTransaction = null;
      this._syncKvListGeneration = 0;
    }
    this._kv = new SyncKvStorage(this);
  }
  get kv() { return this._kv; }
  _transactionStatus() {
    let status = null;
    for (let control = this._transactionControl; control; control = control.parent) {
      if (control.rolledBack) return "rolled back";
      if (control.committed) status = "committed";
    }
    return status;
  }
  _assertTransactionActive(operation) {
    // Every operation passes here first, so nothing of a reset object reaches
    // the connection its replacement uses, or the writes queued under its scope.
    // `sync` says so in its own words.
    if (operation !== "sync" && this._state?._aborted) throw __storageClosed();
    const status = this._transactionStatus();
    // workerd's wording, which applications match on.
    if (status === "committed")
      throw new Error(
        "Cannot call " + operation + "() on transaction that has already committed: " +
          "did you move `txn` outside of the closure?",
      );
    if (status) throw new Error("Cannot " + operation + "() on " + status + " transaction");
  }
  _flushPendingPuts() {
    // An admitted put can resume after its boundary flushed and ended the
    // transaction. Its promise completes without flushing a later scope.
    if (this._transactionStatus()) return false;
    if (this._state && this._state._aborted) throw __storageClosed();
    __storage_flush_pending_puts(this._scope);
    return true;
  }
  async get(k) {
    this._assertTransactionActive("get");
    // Transaction operations reach SQLite before their caller can roll back.
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    const key = Array.isArray(k) ? JSON.stringify(k) : String(k);
    return __readStoredValue(this._scope, key, () => {
      if (Array.isArray(k))
        return __unwrapStoredMap(
          __storage_get_many(this._scope, k, __storedSentinel));
      return __unwrapStored(
        __storage_get(this._scope, k, __storedSentinel));
    });
  }
  async put(k, val) {
    this._assertTransactionActive("put");
    if (typeof k === "string") {
      try {
        __storage_queue_put(this._scope, k, val);
      } catch (error) {
        __storage_queue_put_serialized(this._scope, k,
                                       __storedBytes(val, error));
      }
      await Promise.resolve();
      this._flushPendingPuts();
      return;
    }
    const source = k instanceof Map ? Array.from(k) : Object.entries(k);
    if (source.length === 0) return;
    const entries =
      source.map(([key, value]) => [String(key), value]);
    try {
      __storage_queue_put_many(this._scope, entries);
    } catch (error) {
      // A batch with a stub entry: encode every entry first (plain
      // entries keep their native clone bytes, stub entries take
      // the stored-stub envelope), then queue -- so a genuinely
      // uncloneable entry still queues nothing, like the batch op,
      // which serializes fully before queueing.
      const encoded = entries.map(([key, value]) => {
        try {
          return [key, __sc_encode(value)];
        } catch (error_) {
          return [key, __storedBytes(value, error_)];
        }
      });
      for (const [key, bytes] of encoded)
        __storage_queue_put_serialized(this._scope, key, bytes);
    }
    await Promise.resolve();
    this._flushPendingPuts();
  }
  async delete(k) {
    this._assertTransactionActive("delete");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    if (Array.isArray(k)) {
      if (k.length === 0) return 0;
      return __storage_delete_many(this._scope, k);
    }
    return __storage_delete(this._scope, k);
  }
  async list(options = {}) {
    this._assertTransactionActive("list");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return new Map();
    return __unwrapStoredMap(__storage_list(
      this._scope, JSON.stringify(options), __storedSentinel));
  }
  async deleteAll() {
    this._assertTransactionActive("deleteAll");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    __storage_delete_all(this._scope, __cell.deleteAllDeletesAlarm);
  }
  // Resolves once every write this cell committed before the call is
  // proven durable, by the proof the output gate requires before it releases
  // an egress. Workerd resolves when the pending writes have completed; on
  // celld the local file is a cache, so "completed" is "proven". The host op
  // rejects when that proof fails or times out, so an application never
  // treats a lost write as safe.
  async sync() {
    this._assertTransactionActive("sync");
    await Promise.resolve();
    const status = this._transactionStatus();
    // An admitted sync can resume after transactionSync commits or rolls
    // back. Its boundary settled the queued puts, so prove the surviving
    // state without flushing a later transaction through this handle. A
    // new call after that boundary still fails the entry guard above.
    if (this._state?._aborted || (status === null && !this._flushPendingPuts()))
      throw new Error(
        "storage.sync: " + this._scope + " was aborted; the object is no " +
        "longer running");
    await __storage_sync(this._scope);
  }
  async setAlarm(t) {
    this._assertTransactionActive("setAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    if (this._state?._facetDepth > 0)
      throw new Error("Facets currently cannot set alarms.");
    __alarm_set(this._scope, t instanceof Date ? t.getTime() : Number(t));
  }
  async getAlarm() {
    this._assertTransactionActive("getAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return null;
    const v = __alarm_get(this._scope);
    return v === null ? null : v;
  }
  async deleteAlarm() {
    this._assertTransactionActive("deleteAlarm");
    if (!this._transactionControl) await Promise.resolve();
    if (!this._flushPendingPuts()) return;
    __alarm_delete(this._scope);
  }
  _transactionStart() {
    const root = this._transactionRoot;
    const savepoint = "cells_tx_" + (++root._transactionSerial);
    __storage_transaction_control(
      this._scope, "start", this._transactionDepth > 0, savepoint,
    );
    return savepoint;
  }
  _transactionCommit(savepoint) {
    __storage_transaction_control(
      this._scope, "commit", this._transactionDepth > 0, savepoint,
    );
  }
  _transactionRollback(savepoint, explicit = false) {
    __storage_transaction_control(
      this._scope,
      explicit ? "rollback_explicit" : "rollback",
      this._transactionDepth > 0,
      savepoint,
    );
  }
  _transactionView(transactionControl) {
    return new DurableObjectStorage(
      this._scope,
      this._state,
      this._transactionRoot,
      this._transactionDepth + 1,
      transactionControl,
    );
  }
  rollback() {
    const control = this._transactionControl;
    if (!control)
      throw new TypeError("rollback() must be called on a transaction");
    if (control.rolledBack) return;
    this._assertTransactionActive("rollback");
    // An asynchronous child can still own a nested savepoint. Mark this view
    // terminal now, but let its runner release the child before it rolls this
    // layer back.
    if (control.pending.size === 0) control.rollback();
    control.rolledBack = true;
  }
  transactionSync(f) {
    this._assertTransactionActive("transactionSync");
    const root = this._transactionRoot;
    if (this._transactionDepth === 0) {
      // A callback can call a helper that reaches the root `ctx.storage`
      // handle instead of the transaction view, and the helper starts its own
      // synchronous transaction. Workerd nests that one under the open
      // transaction; celld attempted a second top-level BEGIN and failed with
      // "cannot start a transaction within a transaction"
      // (denoland/celld#226). The open view takes the call instead, so it
      // becomes a savepoint: an inner rollback then discards only the inner
      // writes, and an outer rollback discards both layers.
      //
      // The synchronous transaction is preferred over an asynchronous one,
      // because it is the innermost open layer whenever both are open.
      if (root._activeSyncTransaction !== null)
        return root._activeSyncTransaction.transactionSync(f);
      const owner = String(__io_context_id());
      if (owner !== "" && root._transactionOwner === owner &&
          root._activeTransaction !== null)
        return root._activeTransaction.transactionSync(f);
    }
    const savepoint = this._transactionStart();
    const control = this._newTransactionControl(savepoint);
    const view = this._transactionView(control);
    // No owner check guards this slot, unlike `_activeTransaction`, which an
    // asynchronous transaction publishes across awaits and must therefore keep
    // with the event that opened it. The callback below runs to its end before
    // any other event starts, so only that event can read the slot, and the
    // restore below runs at exactly the point the savepoint ends.
    const previousSync = root._activeSyncTransaction;
    root._activeSyncTransaction = view;
    try {
      // workerd hands the callback nothing: the root's own methods write
      // inside the transaction, and a throw rolls it back.
      const value = f();
      if (root._state?._aborted) throw __storageClosed();
      if (!control.rolledBack) {
        this._transactionCommit(savepoint);
        control.committed = true;
      }
      return value;
    } catch (error) {
      if (!control.rolledBack && !root._state?._aborted) {
        try {
          this._transactionRollback(savepoint);
          control.rolledBack = true;
        } catch (rollbackError) {
          this._abortAfterFailedRollback(rollbackError, error);
        }
      }
      throw error;
    } finally {
      root._activeSyncTransaction = previousSync;
    }
  }
  _newTransactionControl(savepoint) {
    const control = {
      rolledBack: false,
      rollbackPerformed: false,
      committed: false,
      parent: this._transactionControl,
      pending: new Set(),
      rollback: () => {
        this._transactionRollback(savepoint, true);
        control.rollbackPerformed = true;
      },
    };
    return control;
  }
  async _drainNestedTransactions(control) {
    while (control.pending.size !== 0)
      await Promise.allSettled(Array.from(control.pending));
  }
  async _runTransactionWith(f, savepoint, control) {
    const view = this._transactionView(control);
    const root = this._transactionRoot;
    const owner = String(__io_context_id());
    const installsActive = owner !== "" && root._transactionOwner === owner;
    const previousActive = root._activeTransaction;
    if (installsActive) root._activeTransaction = view;
    try {
      const value = await f(view);
      // A helper can start a reentrant transaction through the root storage
      // handle and omit the returned promise. That child already owns a
      // savepoint, so ending this layer first would make SQLite release the
      // child's savepoint and let its continuation run against a false owner.
      await this._drainNestedTransactions(control);
      // A reset object has ended its storage, rolled this transaction back and
      // handed the connection on: neither a commit nor a rollback of this layer
      // may touch it, and the savepoint names are the replacement's too.
      if (root._state?._aborted) throw __storageClosed();
      if (!control.rolledBack) {
        this._transactionCommit(savepoint);
        control.committed = true;
      } else if (!control.rollbackPerformed) {
        control.rollback();
      }
      return value;
    } catch (error) {
      await this._drainNestedTransactions(control);
      if (!control.rollbackPerformed && !root._state?._aborted) {
        // The flag records a rollback that happened, not one that was
        // attempted: a rollback that fails leaves the savepoint open, and a
        // later transaction on the same connection would commit its writes.
        // Nothing can be said about the connection then, so the object is
        // aborted rather than left to serve from it.
        try {
          this._transactionRollback(savepoint);
          control.rolledBack = true;
          control.rollbackPerformed = true;
        } catch (rollbackError) {
          this._abortAfterFailedRollback(rollbackError, error);
        }
      }
      throw error;
    } finally {
      if (installsActive && root._activeTransaction === view)
        root._activeTransaction = previousActive;
    }
  }
  // `cause` is the failure that led to the rollback; the abort's error keeps
  // it, so a debugger can walk back to the callback's own throw. The
  // rollback failure is reported even when the object is already aborted,
  // as it is after a block's limit: the abort then changes nothing, and the
  // log line is the only trace the failure leaves.
  _abortAfterFailedRollback(rollbackError, cause) {
    // Inside a catch, so the log must not become the throw that leaves it:
    // the slot release after the caller's rethrow depends on that.
    try { console.error("transaction rollback failed", rollbackError); } catch {}
    const state = this._transactionRoot._state;
    if (state && !state._aborted) {
      state.abort(
        new Error(
          "a transaction rollback failed: " + __describeFailure(rollbackError),
          { cause },
        ),
      );
    }
  }
  async _runTransaction(f) {
    const savepoint = this._transactionStart();
    return this._runTransactionWith(f, savepoint, this._newTransactionControl(savepoint));
  }
  async transaction(f) {
    this._assertTransactionActive("transaction");
    if (this._transactionDepth > 0) {
      const nested = this._runTransaction(f);
      const pending = this._transactionControl.pending;
      pending.add(nested);
      nested.then(
        () => pending.delete(nested),
        () => pending.delete(nested),
      );
      return nested;
    }
    const root = this._transactionRoot;
    const owner = String(__io_context_id());
    // The open transaction takes a call of its own event, and one a stub the
    // transaction minted makes: either is part of it.
    if (root._activeTransaction !== null &&
        ((owner !== "" && root._transactionOwner === owner) ||
          __carriesSection(root._scope)))
      return root._activeTransaction.transaction(f);
    // Workerd runs the callback under blockConcurrencyWhile: the input gate
    // shuts, so no other event starts in the object while the transaction is
    // open. Without it another event's reads saw uncommitted rows, its
    // writes joined the open transaction on the same connection, and a
    // rollback discarded a write celld had already acknowledged (#714). The
    // callback's failure is caught inside the block: a failed transaction
    // rolls back and rejects, and must not reset the object the way a failed
    // critical section does.
    //
    // Every transaction and block that does not nest takes its place in one
    // line, in call order, in `_blockConcurrencyWhile`, and runs when the places
    // ahead of it are done. That keeps them in order, puts the call on the
    // readiness gate at once, and keeps its event alive while it waits.
    //
    // The caller that holds the gate by a block of its own does not queue:
    // callers waiting for the gate cannot start until it opens, and the block
    // may wait on this very transaction. It nests under its own hold, after the
    // transactions it nested before.
    const state = root._state;
    const nests = state._nests();
    let release = () => {};
    let previous = null;
    if (nests) {
      previous = root._heldTail;
      const slot = new Promise((resolve) => { release = resolve; });
      root._heldTail = slot;
    }
    let control = null;
    let started = false;
    let abandoned = null;
    const guarded = async () => {
      started = true;
      let ownsTransaction = false;
      try {
        if (previous) await previous;
        // The block ended while this waited for the gate, or the object was
        // reset under it by an enclosing block that failed: the caller has
        // its rejection and the gate is open again, so starting the
        // transaction now would run it beside whatever the object serves.
        if (abandoned !== null) return { error: abandoned };
        if (root._state._aborted) {
          return { error: new Error(RESET_BEFORE_START) };
        }
        // A callback can compose a helper which reaches the root
        // `ctx.storage` handle instead of the transaction view. The input
        // gate excludes other events, but an event which entered before the
        // gate closed can still be waiting for its place. Keep the owner with
        // the open transaction so only the callback's event takes the
        // savepoint path; another event still waits in line.
        // The start is a host op that can fail like any other statement, and
        // a failure there is the transaction's to report, not the block's:
        // a throw that escaped here would reset the object. A start that fails
        // has opened nothing and leaves the open transaction's owner alone.
        try {
          const savepoint = this._transactionStart();
          root._transactionOwner = owner;
          ownsTransaction = true;
          // No other event of the object resumes until it ends.
          const block = __mapGet(__cellBlocks, this._scope);
          const holder = __holderRecord(block);
          if (holder !== undefined)
            __transaction_hold(this._scope, block.holder, holder.reaction);
          control = this._newTransactionControl(savepoint);
          return { value: await this._runTransactionWith(f, savepoint, control) };
        } catch (error) {
          return { error };
        }
      } finally {
        if (ownsTransaction && root._transactionOwner === owner) {
          root._activeTransaction = null;
          root._transactionOwner = "";
        }
        release();
      }
    };
    let outcome;
    try {
      outcome = await __with_input_gate_context(
        () => state._blockConcurrencyWhile(guarded, nests));
    } catch (error) {
      // The block itself failed: its limit ended the callback while it still
      // ran, or the block ahead of it failed and this one never started. A
      // transaction the callback still holds would otherwise stay open on
      // the connection the object's replacement uses, and the callback's
      // late commit would carry the replacement's writes with it. Roll it
      // back now, unless the callback's continuation committed in the same
      // tick the limit won; the callback's own commit is skipped from here
      // on. The slot stays with the callback until it settles: the callback
      // still runs on the connection, and a transaction started beside it
      // would interleave with its remaining statements. A routed child must
      // release its savepoint before this layer rolls back, so a live child
      // leaves the rollback for `_runTransactionWith`. A block that failed
      // before the callback started holds nothing, so its slot is released
      // here or nothing ever would.
      abandoned = error;
      if (control && !control.rolledBack && !control.committed &&
          !state._aborted) {
        try {
          if (control.pending.size === 0) control.rollback();
          control.rolledBack = true;
        } catch (rollbackError) {
          this._abortAfterFailedRollback(rollbackError, error);
        }
      }
      if (!started) release();
      throw error;
    }
    if ("error" in outcome) throw outcome.error;
    return outcome.value;
  }
}
class DurableObjectId {
  constructor(className, value, name = undefined) {
    Object.defineProperties(this, {
      _className: { value: className },
      _value: { value },
    });
    this.name = name;
    this.jurisdiction = undefined;
  }
  toString() { return this._value; }
  equals(other) {
    return other instanceof DurableObjectId && other._value === this._value;
  }
  _scope() { return this._className + ":" + this._value; }
}
globalThis.DurableObjectRoutingError = class DurableObjectRoutingError
  extends Error {
  constructor(detail = {}) {
    super("The Durable Object owner is currently unreachable");
    this.name = "DurableObjectRoutingError";
    this.code = "owner_unreachable";
    this.retryable = true;
    if (typeof detail.scope === "string") this.scope = detail.scope;
    if (typeof detail.owner === "string") this.owner = detail.owner;
  }
};
const __durableObjectRoutingError = (error) => {
  const marker = "__CELLD_DO_ROUTING_ERROR__:";
  const message = String(error && error.message || error);
  const offset = message.indexOf(marker);
  if (offset < 0) return null;
  try {
    return new DurableObjectRoutingError(
      JSON.parse(message.slice(offset + marker.length)),
    );
  } catch {
    return new DurableObjectRoutingError();
  }
};
// A cell's input gate as the isolate sees it, for the one delivery
// point that is inside the isolate rather than in front of it: an
// RPC stub op. `events` records every block that has asked for the
// gate, so no window exists in which a block has started and the
// isolate still thinks the cell is open. `holder` names the block
// actually running; another event can still be queued.
//
// A stub minted while a block runs carries that block's token and
// re-enters it instead of queueing behind it. That is Workerd's
// `IoContext::makeReentryCallback`, and without it a callback the
// block itself sent out could never come back.
const __cellBlocks = new Map();
// The record of the event that holds a block, if there is one.
const __holderRecord = (block) =>
  block === undefined ? undefined : __mapGet(block.events, block.holder);
// The calls of a cell that wait for their place in its line and have taken no
// gate yet, so no block record names them: scope -> their waits. The
// retirement of an event ends the waits of its calls.
const __cellWaits = new Map();
const RETIRED_INITIALISATION =
  "the event ended before the block that initialises the object ran";
const RESET_BEFORE_START =
  "the Durable Object was reset before the transaction started";
const __blockEnter = (scope, event, owner) => {
  let settleReady;
  let rejectReady;
  const ready = new Promise((resolve, reject) => {
    settleReady = resolve;
    rejectReady = reject;
  });
  const record = {
    __proto__: null,
    owner,
    reaction: String(__io_context_id()),
    actorEvent: __currentActorEvent(),
    retired: false,
    ready,
    settleReady,
    rejectReady,
  };
  const block = __mapGet(__cellBlocks, scope);
  if (block !== undefined) {
    __mapSet(block.events, event, record);
    return { block, record };
  }
  const fresh = {
    __proto__: null,
    holder: null,
    events: new Map([[event, record]]),
  };
  __mapSet(__cellBlocks, scope, fresh);
  return { block: fresh, record };
};
const __blockLeave = (scope, block, event) => {
  if (!__mapDelete(block.events, event)) return;
  if (block.holder === event) block.holder = null;
  if (__mapSize(block.events) === 0 && __mapGet(__cellBlocks, scope) === block)
    __mapDelete(__cellBlocks, scope);
};
const __durableClassMeta = new WeakMap();
let __nextFacetOwner = 1;
// Takes encoded props, not the caller's options bag: an options bag reaching
// here is a bag nothing validated, and reading one key out of it is how every
// other key came to be dropped in silence. The loader stub validates the bag
// and encodes its value before it creates the class.
const __makeDurableObjectClass = (loadPromise, name, propsSc) => {
  const value = {};
  __weakSet(__durableClassMeta, value, {
    loadPromise,
    name: name === null || name === undefined ? "default" : String(name),
    propsSc,
  });
  return value;
};
// Loopback classes are callable; a specialized class is only a handle. Capture
// props now, so later mutation of the caller's options cannot change startup.
const __makeLoopbackDurableObjectClass = (name) => {
  const loadPromise = Promise.resolve({ id: 0 });
  const specialize = function(options) {
    if (arguments.length === 0)
      throw new TypeError("DurableObjectClass requires an options argument.");
    if (options !== undefined && options !== null &&
        typeof options !== "object" && typeof options !== "function")
      throw new TypeError("DurableObjectClass options must be an object.");
    const props = options?.props;
    if (props !== undefined &&
        (props === null || (typeof props !== "object" && typeof props !== "function")))
      throw new TypeError("DurableObjectClass props must be an object.");
    return __makeDurableObjectClass(
      loadPromise, name, __rpcOut(props === undefined ? {} : props, false));
  };
  __weakSet(__durableClassMeta, specialize, {
    loadPromise, name, propsSc: __rpcOut({}, false),
  });
  return specialize;
};
class DurableObjectFacets {
  constructor(state) {
    this._state = state;
    this._owner = String(__nextFacetOwner++);
    this._next = 1;
    this._running = new Map();
    this._barriers = new Map();
  }
  _validName(name) {
    name = String(name);
    if (new TextEncoder().encode(name).length > 256)
      throw new TypeError("Facet name is too long (max 256 characters).");
    return name;
  }
  get(name, getStartupOptions) {
    name = this._validName(name);
    if (this._state._facetDepth >= 3)
      throw new Error(
        "Facet nesting depth limit exceeded. The maximum depth including the root Durable Object is 4.");
    if (typeof getStartupOptions !== "function")
      throw new TypeError("The facet startup callback must be a function.");
    let record = __mapGet(this._running, name);
    if (record !== undefined) return record.stub;
    // Each run gets a distinct host scope. An aborted request can still have
    // a pending continuation, so reusing its scope would let that continuation
    // enter the replacement instance after the abort barrier opens.
    record = {
      aborted: false,
      error: undefined,
      owner: this._owner + ":" + this._next++,
      started: null,
      stub: null,
    };
    const barrier = __mapGet(this._barriers, name);
    const start = () => record.started ??= Promise.resolve(barrier)
      .then(getStartupOptions)
      .then(async (options) => {
        const meta = __weakGet(__durableClassMeta, options?.class);
        if (meta === undefined)
          throw new TypeError(
            "FacetStartupOptions.class must be a DurableObjectClass.");
        const { id: loader } = await meta.loadPromise;
        const id = options.id === undefined ? this._state.id : options.id;
        // Keep the ID kind and name in one clone. A string round-trip erases
        // named IDs and turns a literal string ID into a DurableObjectId.
        const idSc = __sc_encode(id instanceof DurableObjectId
          ? [id._className, id.toString(), id.name] : String(id));
        // Keep the load alive after the startup callback and class are gone.
        return [loader, meta.name, idSc, meta.propsSc, meta];
      });
    const invoke = async (operation) => {
      if (record.aborted) throw record.error;
      return operation(await start());
    };
    const target = {};
    // Methods share the loaded-worker RPC transport. A facet stub is not
    // awaitable, and a property is a single callable pipeline node.
    const session = {
      get: () => Promise.reject(new Error(
        "Awaitable properties on facets are not supported yet.")),
      call: (path, args) => invoke(async ([loader, className, id, propsSc]) => {
        if (path.length !== 1)
          throw new Error(
            "Pipelined property paths on facets are not supported yet.");
        return __rpcDes(await __facet_rpc(
          loader, className, this._state._scope, record.owner, name, id,
          propsSc, path[0], __rpcOut(args, false)), loader !== 0);
      }),
    };
    // Arrow closures retain the manager because `target.fetch`'s method
    // receiver is the target object, not the DurableObjectFacets instance.
    const manager = this;
    target.fetch = function(input, init) {
      return __fetcherFetch(input, init, (req) => invoke(async ([loader, className, id, propsSc]) => {
        const headers = JSON.stringify(req.headers.__celldHeaderList);
        const { body, streamId } = await __subrequestBody(req);
        const response = JSON.parse(await __facet_fetch(
          loader, className, manager._state._scope, record.owner, name, id,
          propsSc, req.url, req.method, body, headers, streamId));
        const responseBody = __answerBody(response);
        // The facet's socket lives in the facet's isolate. The target lets
        // the root return the upgrade, or accept the client end that the
        // wrapper binds to the facet's socket.
        return __wrapServiceResponse(new __Response(responseBody, __trusted({
          status: response.status,
          headers: response.headers,
          __wsTarget: response.wsTarget,
        })), req.url);
      }));
    };
    record.stub = new Proxy(target, {
      get(base, prop) {
        if (prop === "then") return undefined;
        if (__primReflectHas(base, prop)) return __primReflectGet(base, prop);
        if (typeof prop !== "string") return undefined;
        return __makeNode(session, [prop], null);
      },
    });
    __mapSet(this._running, name, record);
    return record.stub;
  }
  _abort(name, reason) {
    name = this._validName(name);
    const record = __mapGet(this._running, name);
    if (record === undefined) return Promise.resolve();
    record.aborted = true;
    record.error = reason;
    __mapDelete(this._running, name);
    const barrier = record.started === null ? Promise.resolve() : record.started
      .then(([loader, className]) =>
        __facet_abort(
          loader, className, this._state._scope, record.owner, name), () => {});
    // An operation already pending on the name, such as a clone reading it
    // as its source, stays in force: later operations wait for it as well as
    // for the abort, and a failure it ends with is kept.
    const pending = __mapGet(this._barriers, name);
    if (pending === undefined) this._hold(name, barrier, false);
    else this._hold(name, Promise.all([pending, barrier]).then(() => {}), true);
    return barrier;
  }
  abort(name, reason) {
    this._abort(name, reason);
  }
  // Makes `barrier` the name's barrier until it settles. A failed one stays
  // when `keepFailed`: clearing it would let the next `get` reload the image
  // of a facet whose storage the failed operation left in an unknown state.
  _hold(name, barrier, keepFailed) {
    __mapSet(this._barriers, name, barrier);
    const clear = () => {
      if (__mapGet(this._barriers, name) === barrier) __mapDelete(this._barriers, name);
    };
    barrier.then(clear, keepFailed ? () => {} : clear);
  }
  // Stops `name`, waits for the operations pending on it (a failed one does
  // not block a retry), then runs `replace`, which replaces its storage.
  _replace(name, reason, replace, keepFailed) {
    const pending = __mapGet(this._barriers, name);
    // Set when an earlier operation on the name failed: its storage is
    // still in an unknown state, whatever `replace` does.
    let failed;
    const barrier = Promise.all([
      pending === undefined ? undefined : pending.catch((error) => {
        failed = { error };
      }),
      this._abort(name, reason),
    ]).then(() => replace(failed));
    this._hold(name, barrier, keepFailed);
    return barrier;
  }
  delete(name) {
    name = this._validName(name);
    this._replace(name, new Error("Facet was deleted."), () =>
      __facet_delete(this._state._scope, name), true);
  }
  // Replaces `target` with a copy of `source`'s storage. The source keeps
  // running; a transaction it has not committed is not copied. The target
  // stops first and starts from the copy at its next `get`. Until the copy
  // settles, a later `delete(source)` or `clone(x, source)` waits for it, so
  // it cannot empty the source under the copy.
  async clone(source, target) {
    source = this._validName(source);
    target = this._validName(target);
    if (source === target)
      throw new TypeError("Cannot clone a facet onto itself.");
    const sourceBarrier = __mapGet(this._barriers, source);
    // `copying` never rejects, so the source's barrier fails only when an
    // earlier operation on the source had failed.
    let copied;
    const copying = new Promise((resolve) => { copied = resolve; });
    this._hold(source, Promise.all([sourceBarrier, copying]), true);
    // A failure that left the target's storage as it was does not keep the
    // target's barrier, so the name is usable again, unless an earlier
    // operation on it had failed.
    let untouched;
    try {
      await this._replace(target, new Error("Facet was replaced by a clone."),
        async (failedBefore) => {
          try {
            await sourceBarrier;
          } catch (error) {
            untouched = error;
          }
          if (untouched === undefined) {
            try {
              await __facet_clone(this._state._scope, source, target);
            } catch (error) {
              if (!String(error && error.message)
                .startsWith("facet clone refused")) throw error;
              untouched = error;
            }
          }
          if (untouched !== undefined && failedBefore !== undefined)
            throw failedBefore.error;
        }, true);
    } catch (error) {
      throw untouched === undefined ? error : untouched;
    } finally {
      copied();
    }
    if (untouched !== undefined) throw untouched;
  }
  _release() {
    // The host closes these facets during give-back. Queuing _abort here
    // leaves an undriven op whose promise retains the manager, its root,
    // and the loaded classes after the root has stopped.
    const reason = new Error("The parent Durable Object was released.");
    const records = __mapValues(this._running);
    for (let i = 0; i < records.length; i++) {
      records[i].aborted = true;
      records[i].error = reason;
    }
    __mapClear(this._running);
    __mapClear(this._barriers);
  }
}
// The reason a failed critical section gives its waiters. It must not throw:
// it runs where a throw would skip the gate's release, and a value with no
// string form, such as `Object.create(null)`, is a legal thing to throw.
function __describeFailure(error) {
  try {
    return String((error && error.message) || error);
  } catch {
    return "critical section failed";
  }
}
// ---- Containers -----------------------------------------------------------
// `ctx.container` for a class named in the deployment's `containers`. The
// surface and every message follow workerd's api/container.c++; the host
// ops perform the effects against the node's container engine, and the
// scope names the cell the way the storage ops do.
const __containerEnvList = (env, what) => {
  const list = [];
  if (env === undefined || env === null) return list;
  for (const [name, value] of Object.entries(env)) {
    const text = String(value);
    if (name.includes("="))
      throw new Error(`Environment variable names cannot contain '=': ${name}`);
    if (name.includes("\0"))
      throw new Error(`Environment variable names cannot contain '\\0': ${name}`);
    if (text.includes("\0"))
      throw new Error(`Environment variable values cannot contain '\\0': ${name}`);
    list.push([name, text]);
  }
  return list;
};
const __execOutputMode = (mode, kind) => {
  const value = mode === undefined ? "pipe" : String(mode);
  if (value === "pipe" || value === "ignore" ||
      (kind === "stderr" && value === "combined")) return value;
  throw new TypeError(`Invalid ${kind} option: ${value}`);
};
const __validSignal = (signo) => Number.isInteger(signo) && signo > 0 && signo <= 64;
const __validTerminalSize = (cols, rows) =>
  Number.isInteger(cols) && cols > 0 && cols <= 65535 &&
  Number.isInteger(rows) && rows > 0 && rows <= 65535;
// `pty: true` is an 80 by 24 terminal; an object names either side.
const __ptyOption = (pty) => {
  if (pty === undefined || pty === false) return null;
  if (pty === true) return { cols: 80, rows: 24 };
  if (pty !== null && typeof pty === "object") {
    const cols = pty.cols === undefined ? 80 : pty.cols;
    const rows = pty.rows === undefined ? 24 : pty.rows;
    if (__validTerminalSize(cols, rows)) return { cols, rows };
  }
  throw new TypeError(
    "pty must be true or an object with integer cols and rows from 1 to 65535.");
};
// The promise of something a host op settles. The op is dropped when the
// event that issued it ends, so a consumer that attaches from another event
// must start an op of its own: `then`, which `await` calls, does that. The
// host answers the new op with what the old one would have.
class __ReissuingPromise extends Promise {
  static get [Symbol.species]() { return Promise; }
  then(onFulfilled, onRejected) {
    if (this._arm) this._arm();
    return super.then(onFulfilled, onRejected);
  }
}
// A read is an op of the event that issued it, so a `pull()` that waited on
// one would never finish, and a reader the object keeps for a later event would
// hang. `pull()` therefore starts a read and returns: each demand, from any
// event, starts its own read. Reads ask for chunks by number and the host
// answers one number with one chunk, so two reads in flight for one demand
// deliver it once. A `read()` promise of `getReader()` that is awaited from
// another event while it is pending starts a read there too.
const __reissuingReader = (stream, arm) => {
  const getReader = stream.getReader.bind(stream);
  stream.getReader = (options) => {
    const reader = getReader(options);
    const read = reader.read.bind(reader);
    reader.read = (...args) => {
      const inner = read(...args);
      let settled = false;
      const done = () => { settled = true; };
      inner.then(done, done);
      const promise = new __ReissuingPromise((resolve, reject) => inner.then(resolve, reject));
      promise._arm = () => { if (!settled) arm(); };
      return promise;
    };
    return reader;
  };
};
const __execStream = (id, which) => {
  let next = 0;
  let ended = false;
  // The read in flight: which chunk, and which event asked. A consumer that
  // leaves a `read()` pending each round (a poller that races it against a
  // timer) pulls once per `read()`, and each pull would otherwise ask the host
  // for the same chunk again while the first ask is still waiting. A later
  // event asks anew, because an ask is dropped with its event.
  let inFlight = null;
  let controller;
  const startRead = () => {
    const event = __io_context_id();
    const seq = next;
    if (inFlight !== null && inFlight.seq === seq && inFlight.event === event) return;
    const mine = inFlight = { seq, event };
    const settle = () => { if (inFlight === mine) inFlight = null; };
    __container_exec_read(id, which, seq).then(
      (chunk) => {
        settle();
        if (ended || seq !== next) return;
        next++;
        if (chunk.byteLength === 0) {
          ended = true;
          controller.close();
        } else {
          controller.enqueue(new Uint8Array(chunk));
        }
      },
      (error) => {
        settle();
        if (ended) return;
        ended = true;
        controller.error(error);
      },
    );
  };
  const stream = new ReadableStream({
    type: "bytes",
    start(c) { controller = c; },
    pull: startRead,
  });
  __reissuingReader(stream, () => {
    if (!ended) startRead();
  });
  return stream;
};
class ContainerExecOutput {
  constructor(stdout, stderr, exitCode) {
    this.stdout = stdout;
    this.stderr = stderr;
    this.exitCode = exitCode;
  }
}
class ContainerExecProcess {
  constructor(id, pid, stdinMode, stdoutMode, stderrMode, pty) {
    this._id = id;
    this.pid = pid;
    this.isPty = pty !== null;
    this._outputCalled = false;
    this._exitCode = null;
    this.stdout = stdoutMode === "pipe" ? __execStream(id, 1) : null;
    // A terminal has one stream, so stderr has nothing of its own.
    this.stderr = stderrMode === "pipe" && pty === null ? __execStream(id, 2) : null;
    this.stdin = stdinMode === "pipe"
      ? new WritableStream({
        write: (chunk) => __container_exec_write(id, __bytesOf(chunk)),
        close: () => __container_exec_close(id),
        abort: () => __container_exec_close(id),
      })
      : null;
  }
  get exitCode() {
    if (this._exitCode === null) {
      let settle;
      let fail;
      const promise = new __ReissuingPromise((resolve, reject) => {
        settle = resolve;
        fail = reject;
      });
      let settled = false;
      let waitingIn;
      promise._arm = () => {
        const event = __io_context_id();
        if (settled || waitingIn === event) return;
        waitingIn = event;
        __container_exec_wait(this._id).then(
          (code) => {
            settled = true;
            settle(Number(code));
          },
          (error) => {
            settled = true;
            fail(error);
          },
        );
      };
      this._exitCode = promise;
      promise._arm();
    }
    return this._exitCode;
  }
  async output() {
    if (this._outputCalled) throw new TypeError("output() can only be called once.");
    this._outputCalled = true;
    for (const [stream, name] of [[this.stdout, "stdout"], [this.stderr, "stderr"]]) {
      if (stream && stream.locked)
        throw new TypeError(`Cannot call output() after ${name} has started being consumed.`);
    }
    const all = (stream) => stream
      ? new Response(stream).arrayBuffer()
      : Promise.resolve(new ArrayBuffer(0));
    const [stdout, stderr] = await Promise.all([all(this.stdout), all(this.stderr)]);
    const exitCode = await this.exitCode;
    // Nothing else can read the process now, so the host can forget it.
    __container_exec_drop(this._id);
    return new ContainerExecOutput(stdout, stderr, exitCode);
  }
  kill(signal = 15) {
    if (!__validSignal(signal)) throw new RangeError("Invalid signal number.");
    __container_exec_kill(this._id, signal).catch(() => {});
  }
  async resize(cols, rows) {
    if (!this.isPty)
      throw new Error("resize() requires an exec started with the pty option.");
    if (!__validTerminalSize(cols, rows))
      throw new RangeError("resize() needs integer cols and rows from 1 to 65535.");
    await __container_exec_resize(this._id, cols, rows);
  }
}
const __bytesOf = (chunk) => {
  if (chunk instanceof Uint8Array) return chunk;
  if (chunk instanceof ArrayBuffer) return new Uint8Array(chunk);
  if (ArrayBuffer.isView(chunk))
    return new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
  throw new TypeError("stdin accepts bytes");
};
// The Fetcher `getTcpPort()` returns: `fetch()` speaks HTTP to the port over
// the node's route to the container, and `connect()` is the raw socket.
class ContainerPort {
  constructor(scope, port) {
    this._scope = scope;
    this._port = port;
  }
  async fetch(input, init) {
    const request = new Request(input, init);
    const url = new URL(request.url);
    if (url.protocol === "https:")
      throw new Error(
        "Connecting to a container using HTTPS is not currently supported; use HTTP " +
        "instead. TLS is unnecessary anyway, as the connection is already secure by default.",
      );
    if (url.protocol !== "http:") throw new TypeError(`Fetch API cannot load: ${url}`);
    const authority = url.host;
    url.host = __container_address(this._scope, this._port);
    const forwarded = new Request(url.toString(), request);
    __weakSet(__containerHosts, forwarded, { authority, address: url.host });
    try {
      return await fetch(forwarded);
    } catch (error) {
      // A refused or reset connection is the port not listening yet, which
      // the `@cloudflare/containers` start loop recognizes by this phrase
      // and retries; any other failure keeps its own message.
      const message = error?.message ?? String(error);
      if (/error sending request|connection|connect/i.test(message)) {
        throw new Error(
          `The container is not listening on port ${this._port}: ${message}`,
        );
      }
      throw error;
    }
  }
  connect(address, options) {
    if (options?.secureTransport === "on")
      throw new Error(
        "Connencting to a container using TLS is not currently supported. It is " +
        "unnecessary anyway, as the connection is already secure by default.",
      );
    return __celld.__cfSockets.connect(
      __container_address(this._scope, this._port), options);
  }
}
// The abort listeners of the processes that were started with a signal, by
// signal. The wait for an exit belongs to the event that started the process
// and is dropped when that event ends, so a process that exits after that
// leaves its listener behind. The host can say whether a process has ended,
// and every exec() on the signal takes off the listeners of those that have,
// so a signal kept for many execs holds the listeners of the running ones and
// of the ones since its last exec, not of every process it ever saw.
const __abortWatches = new WeakMap();
const __sweepAbortWatches = (signal) => {
  const watches = __weakGet(__abortWatches, signal);
  if (watches === undefined) return;
  const list = __setValues(watches);
  for (let i = 0; i < list.length; i++) {
    const watch = list[i];
    if (!__container_exec_ended(watch.id)) continue;
    signal.removeEventListener("abort", watch.onAbort);
    __setDelete(watches, watch);
  }
};
class Container {
  constructor(scope, config) {
    this._scope = scope;
    this._destroyReason = undefined;
    // The names `start({ image })` accepts, each mapped to itself so
    // `images.default` can be passed back.
    this.images = Object.freeze(
      Object.fromEntries(config.images.map((name) => [name, name])));
  }
  // The host's answer, not a JavaScript flag: a monitor() promise can be
  // dropped with its event, so the flag it would maintain could go stale.
  get running() { return __container_running(this._scope); }
  start(options) {
    if (this.running)
      throw new Error("start() cannot be called on a container that is already running.");
    const o = options ?? {};
    const params = { enableInternet: !!o.enableInternet, labels: [] };
    if (o.image !== undefined) {
      const image = String(o.image);
      if (!Object.hasOwn(this.images, image))
        throw new Error(
          `start() image "${image}" is not declared for this container class; ` +
          `declared: ${Object.keys(this.images).join(", ")}`);
      params.image = image;
    }
    if (o.entrypoint !== undefined) params.entrypoint = Array.from(o.entrypoint, String);
    params.env = __containerEnvList(o.env);
    if (o.labels !== undefined) {
      for (const [name, value] of Object.entries(o.labels)) {
        if (name.length === 0) throw new Error("Label names cannot be empty");
        for (const text of [name, String(value)]) {
          for (let i = 0; i < text.length; i++) {
            if (text.charCodeAt(i) < 0x20)
              throw new Error(`Label names cannot contain control characters (index ${i})`);
          }
        }
        params.labels.push([name, String(value)]);
      }
    }
    if (o.hardTimeout !== undefined && !(o.hardTimeout > 0))
      throw new RangeError("Hard timeout must be greater than 0");
    // Fire and forget, as on Cloudflare: a start that fails reports
    // through monitor(). The host marks the run as running at once.
    this._destroyReason = undefined;
    __container_start(this._scope, JSON.stringify(params)).catch(() => {});
  }
  async monitor() {
    if (!this.running)
      throw new Error("monitor() cannot be called on a container that is not running.");
    let raw;
    try {
      raw = await __container_monitor(this._scope);
    } catch (error) {
      this._destroyReason = undefined;
      throw error;
    }
    const exitCode = Number(raw);
    if (this._destroyReason !== undefined) {
      const reason = this._destroyReason;
      this._destroyReason = undefined;
      throw reason;
    }
    if (exitCode !== 0) {
      const error = new Error(`Container exited with unexpected exit code: ${exitCode}`);
      error.exitCode = exitCode;
      throw error;
    }
  }
  async destroy(error) {
    if (!this.running) return;
    if (this._destroyReason === undefined) this._destroyReason = error;
    await __container_destroy(this._scope);
  }
  signal(signo) {
    if (!__validSignal(signo)) throw new RangeError("Invalid signal number.");
    if (!this.running)
      throw new Error("signal() cannot be called on a container that is not running.");
    __container_signal(this._scope, signo).catch(() => {});
  }
  getTcpPort(port) {
    if (!(Number.isInteger(port) && port > 0 && port < 65536))
      throw new TypeError(`Invalid port number: ${port}`);
    return new ContainerPort(this._scope, port);
  }
  setInactivityTimeout(durationMs) {
    if (!(durationMs > 0))
      throw new Error(`setInactivityTimeout() requires durationMs > 0, got ${durationMs}`);
    return __container_inactivity(this._scope, durationMs);
  }
  async exec(cmd, options) {
    if (!this.running)
      throw new Error("exec() cannot be called on a container that is not running.");
    if (!Array.isArray(cmd) || cmd.length === 0)
      throw new TypeError("exec() requires a non-empty command array.");
    const o = options ?? {};
    const stdoutMode = __execOutputMode(o.stdout, "stdout");
    const stderrMode = __execOutputMode(o.stderr, "stderr");
    const signal = o.signal;
    if (signal !== undefined) {
      if (!(signal instanceof AbortSignal))
        throw new TypeError("exec() signal must be an AbortSignal.");
      // Refused with the signal's own reason, before anything spawns.
      signal.throwIfAborted();
      __sweepAbortWatches(signal);
    }
    const pty = __ptyOption(o.pty);
    const combined = stderrMode === "combined" && pty === null;
    if (combined && stdoutMode !== "pipe")
      throw new TypeError('stderr: "combined" requires stdout to be "pipe".');
    if (o.cwd !== undefined && String(o.cwd).includes("\0"))
      throw new TypeError("cwd cannot contain '\\0' characters.");
    if (o.user !== undefined && String(o.user).includes("\0"))
      throw new TypeError("user cannot contain '\\0' characters.");
    let stdinMode = "none";
    if (o.stdin !== undefined) {
      if (o.stdin === "pipe") stdinMode = "pipe";
      else if (o.stdin instanceof ReadableStream) stdinMode = "stream";
      else throw new TypeError('stdin must be a ReadableStream or the string "pipe".');
    }
    const env = __containerEnvList(o.env);
    if (env.some(([name]) => name === "CELLD_EXEC"))
      throw new Error(
        "Environment variable name CELLD_EXEC is reserved: celld uses it to find the process.");
    const params = {
      cmd: Array.from(cmd, String),
      env,
      combined,
    };
    if (pty !== null) params.pty = pty;
    if (o.cwd !== undefined) params.cwd = String(o.cwd);
    if (o.user !== undefined) params.user = String(o.user);
    const { id, pid } = JSON.parse(
      await __container_exec(this._scope, JSON.stringify(params)),
    );
    if (stdinMode === "stream") {
      // Pump the caller's stream to the process; the pump is pending work
      // of the event, like a subrequest body.
      (async () => {
        const reader = o.stdin.getReader();
        try {
          for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            await __container_exec_write(id, __bytesOf(value));
          }
        } finally {
          await __container_exec_close(id);
        }
      })().catch(() => {});
    } else if (stdinMode === "none") {
      __container_exec_close(id).catch(() => {});
    }
    const process = new ContainerExecProcess(
      id, pid, stdinMode, stdoutMode, stderrMode, pty);
    if (signal !== undefined) {
      // An abort is SIGKILL. One that came in while the process was
      // spawning is delivered now. Otherwise the listener goes when the
      // process exits, if this event is still there to see it, and else the
      // next exec() on the signal removes it; see `__sweepAbortWatches`.
      if (signal.aborted) {
        process.kill(9);
      } else {
        const watch = { id, onAbort: () => __container_exec_kill(id, 9).catch(() => {}) };
        signal.addEventListener("abort", watch.onAbort, { once: true });
        let watches = __weakGet(__abortWatches, signal);
        if (watches === undefined) __weakSet(__abortWatches, signal, watches = new Set());
        __setAdd(watches, watch);
        const done = () => {
          signal.removeEventListener("abort", watch.onAbort);
          __setDelete(watches, watch);
        };
        process.exitCode.then(done, done);
      }
    }
    return process;
  }
  inspect() {
    return Promise.reject(new Error("inspect() is not implemented in celld"));
  }
  snapshotDirectory() {
    return Promise.reject(new Error("snapshotDirectory() is not implemented in celld"));
  }
  snapshotContainer() {
    return Promise.reject(new Error("snapshotContainer() is not implemented in celld"));
  }
  interceptOutboundHttp() {
    return Promise.reject(new Error("interceptOutboundHttp() is not implemented in celld"));
  }
  interceptOutboundHttps() {
    return Promise.reject(new Error("interceptOutboundHttps() is not implemented in celld"));
  }
  interceptAllOutboundHttp() {
    return Promise.reject(new Error("interceptAllOutboundHttp() is not implemented in celld"));
  }
  interceptOutboundTcp() {
    return Promise.reject(new Error("interceptOutboundTcp() is not implemented in celld"));
  }
}
// The record of each state that the harness made for an instance, with its cell.
// `_scope` is a property that application code can write, so it cannot say for
// which cell a reset may act.
const __stateCells = new WeakMap();
// The storage the harness made for each state. Not in the record: code can reach
// a record through the methods of the collections, and the storage refers to the
// state, so a record that held it would hand out the object and keep it alive.
const __stateStorage = new WeakMap();
// The cell of a state the harness made. Never the state's own `_scope`: a
// script can call the methods of the class on an object of its own, and the
// name in it would be another object's.
const __cellOfState = (state) => {
  const cell = __weakGet(__stateCells, state)?.cell;
  if (cell === undefined) throw new Error("this object has no storage to end");
  return cell;
};
// Rolls back whatever transaction is open on the connection of the state's cell.
// The event that drives a reset can be another cell's, whose stub call the reset
// cell answered, so the host is told that this one call acts for the cell. The
// op is called directly with plain values, because no application code may run
// while that holds.
const __rollBackCell = (state) => {
  const cell = __cellOfState(state);
  __cell_delegate(cell, true);
  try {
    __storage_transaction_control(cell, "rollback", false, "");
  } finally {
    __cell_delegate(cell, false);
  }
};
// The states that were ended, kept where no script reaches. `_aborted` is a
// field of the object a script holds, and it can make that anything.
const __abortedStates = new WeakSet();
const __stateOf = (scope) => __cell.instances[scope]?.__celldState;
// For the host, when the script of an event of `scope` was stopped for its CPU
// limit: the stop skipped every `catch` and `finally`, so what the object had
// open is ended here as a reset does, and its next event builds the instance
// afresh. Answers whether there was an instance to discard. The calls go to the
// methods the harness captured, with the state named by its own tables; a field
// of an object a script holds is not read when it can be avoided, and the host
// bounds what is left.
__celld.__discardAfterStop = (scope) => {
  const state = __stateOf(scope);
  if (state === undefined) return false;
  __primReflectApply(__primDiscard, state, []);
  return true;
};
// For the host, after a script was stopped and with none running: whether an
// asynchronous transaction of `scope` still waits, so that the open transaction
// on its connection has an owner. A synchronous one that is still published was
// cut off, and so was one that was opened and not published yet. The fields of
// the storage that this reads belong to an object a script holds; the host
// bounds the call.
__celld.__transactionWaits = (scope) => {
  const state = __stateOf(scope);
  const storage = state === undefined ? undefined : __weakGet(__stateStorage, state);
  return storage !== undefined && storage._activeSyncTransaction === null &&
    storage._activeTransaction !== null;
};
// Drops the puts queued for the state's cell. Like `__rollBackCell`, it says
// whose puts they are, because the event that drives a reset can be another
// cell's.
const __cancelPutsOfCell = (state) => {
  const cell = __cellOfState(state);
  __cell_delegate(cell, true);
  try {
    __storage_cancel_pending_puts(cell);
  } finally {
    __cell_delegate(cell, false);
  }
};
class DurableObjectState {
  constructor(scope) {
    this._scope = scope;
    this._aborted = false;
    this.storage = new DurableObjectStorage(scope, this);
    this.facets = new DurableObjectFacets(this);
    this._gate = Promise.resolve();
    this._blockDepth = 0;
    const facet = __cell.facetConfigs[scope];
    this._facetDepth = facet?.depth ?? 0;
    const separator = scope.indexOf(":");
    const className = separator < 0 ? scope : scope.slice(0, separator);
    this.id = facet === undefined
      ? new DurableObjectId(
        className, separator < 0 ? scope : scope.slice(separator + 1),
        __cell.idNames[scope])
      : typeof facet.id === "string" ? facet.id : new DurableObjectId(...facet.id);
    this.props = facet?.props;
    // A class outside `containers` has no `ctx.container`, which is what
    // the `@cloudflare/containers` constructor checks.
    if (__cell.containers[className])
      this.container = new Container(scope, __cell.containers[className]);
  }
  // Workerd's DurableObjectState.exports (actor-state.h): the same
  // loopback surface as ctx.exports on stateless entrypoints.
  get exports() { return __ctxExports(); }
  blockConcurrencyWhile(f) {
    // The native context binds the gate and its operations to one driver.
    // Its async continuations keep that driver even inside a foreign turn.
    const nests = this._nests();
    return __with_input_gate_context(() => this._blockConcurrencyWhile(f, nests));
  }
  // The one rule for nesting. A call nests under the block that holds the gate
  // when it belongs to that block: it comes from the event whose caller opened
  // it, or from a stub the block minted, which carries the block's token. The
  // origin is the event whose code makes the call, whichever turn runs it:
  // another event's turn can resume it. The driver of a turn is not that. Every
  // other call takes its place in the line. It is read where the call is made,
  // outside the wrapper that binds the gate, and a caller whose own origin
  // cannot be read has ended, which the nested path refuses.
  _nests() {
    if (this._blockDepth === 0) return false;
    const block = __mapGet(__cellBlocks, this._scope);
    return __holderRecord(block) === undefined ||
      String(__io_context_id()) === "" || __belongsToBlock(this._scope);
  }
  // A block nests under an open one only when its caller is the event that holds
  // the gate. Every other block and transaction takes its place in one line, in
  // call order, and takes the gate when the places ahead of it are done.
  _blockConcurrencyWhile(f, nests = false) {
    if (typeof f !== "function")
      throw new TypeError("blockConcurrencyWhile() requires a function");
    if (this._blockDepth >= 64)
      throw new Error(
        "blockConcurrencyWhile() calls are nested too deeply.",
      );
    if (this._blockDepth > 0 && nests) {
      // A stale reaction can run while an unrelated live block makes this
      // actor's depth nonzero. It cannot ride that hold when either half of
      // its retained [origin, driver] pair has already retired.
      if (__io_context_id() === "" || __io_context_id(true) === "") {
        return Promise.reject(new Error(
          "the cell event ended before it could acquire an input gate",
        ));
      }
      // A nested block rides the outer hold. One the outer body starts and
      // does not await would outlive that hold, and a `transaction()`
      // started that way is the shape that mattered: the outer block
      // returned, the gate opened, and another event wrote into the still
      // open transaction (#714). The outer block drains these before it
      // releases, so the hold lasts as long as any block under it. A nested
      // block that fails resets the object as any block does, and the outer
      // release must carry that failure, or the waiters would be admitted to
      // an object that no longer exists: the drain records it.
      const nested = this._runConcurrencyBlock(f);
      (this._nestedBlocks ||= []).push(nested.then(() => null, __describeFailure));
      return nested;
    }
    const place = this._takePlace();
    // A block taken in the constructor is to initialise the object.
    place.initial = this._constructing === true;
    if (place.previous === null) return this._holdGate(f, place, null);
    // Places are ahead. The call is on the readiness gate now, so a constructor's
    // event is held back from the call, and not from when its turn comes.
    let settleReady;
    let rejectReady;
    const ready = new Promise((resolve, reject) => {
      settleReady = resolve;
      rejectReady = reject;
    });
    this._gate = Promise.all([this._gate, ready]).then(() => undefined);
    this._gate.catch(() => {});
    // What the end of the call's event finds, while the call waits.
    const wait = {
      __proto__: null,
      owner: String(__io_context_id(true)),
      reaction: String(__io_context_id()),
      initial: place.initial,
      ended: false,
      end: undefined,
      record: undefined,
    };
    const waits = __mapGet(__cellWaits, this._scope) ?? new Set();
    __setAdd(waits, wait);
    __mapSet(__cellWaits, this._scope, waits);
    const leave = () => {
      __setDelete(waits, wait);
      if (__setSize(waits) === 0 && __mapGet(__cellWaits, this._scope) === waits)
        __mapDelete(__cellWaits, this._scope);
    };
    const queued = this._waitForPlace(place.previous, wait).then(
      () => {
        leave();
        return this._holdGate(f, place, wait);
      },
      (error) => {
        leave();
        // An ended event gives its place up where it stands: the places behind
        // it go on in their order, so it is released when the one ahead is.
        if (wait.ended) place.previous.then(place.release);
        else place.release();
        throw error;
      },
    );
    queued.then(settleReady, (error) =>
      this._settleEnded(
        place.initial,
        wait.ended || wait.record?.retired || wait.record?.refused,
        error, settleReady, rejectReady));
    return queued;
  }
  // The next place in line. `previous` is the place to wait for, or null when
  // nothing is ahead, and the gate can be taken in this very call.
  _takePlace() {
    const previous = (this._lineLength ?? 0) > 0 ? this._lineTail : null;
    let done;
    this._lineTail = new Promise((resolve) => { done = resolve; });
    this._lineLength = (this._lineLength ?? 0) + 1;
    let released = false;
    return {
      previous,
      release: () => {
        if (released) return;
        released = true;
        this._lineLength--;
        done();
      },
    };
  }
  // Waits for the place ahead. The wait holds its event open, as an operation
  // does, so an event that answers while its call waits is not retired and
  // loses nothing, until the budget of its `waitUntil` work ends it. It fails
  // if the object resets or the event ends first, and `wait.ended` says the
  // event is the reason.
  async _waitForPlace(previous, wait) {
    const id = __timer_alloc();
    wait.cancelAlive = () => __timer_cancel(id);
    const alive = __op_keep_alive(id, this._scope).then(
      () => {
        // Ended from outside this event's turn: an abort terminates the
        // execution that rejects the waiters, so their rejection can never run,
        // and the operation is how this wait finds out it is over.
        if (this._aborted) throw new Error(RESET_BEFORE_START);
        return new Promise(() => {});
      },
      (error) => {
        wait.ended = true;
        throw error;
      },
    );
    alive.catch(() => {});
    const turn = this._untilSlotOrReset(previous);
    turn.catch(() => {});
    const ended = new Promise((_, reject) => {
      wait.end = (error) => {
        wait.ended = true;
        reject(error);
      };
    });
    ended.catch(() => {});
    try {
      await Promise.race([turn, alive, ended]);
    } finally {
      __timer_cancel(id);
    }
  }
  // Takes the gate for the place `place` holds, and releases the place with it.
  // `wait` is the call's wait when it queued, and then the call is on the
  // readiness gate already.
  _holdGate(f, place, wait) {
    // The host owns the gate (celld_logic::gate::InputGate). It replaces a
    // promise chain that could only order blocks against each other; the
    // gate sits at the delivery points, so nothing else is delivered to this
    // cell at all while the block runs.
    //
    // The acquire waits. It used to be synchronous, and had to be: a cell's
    // events came off one channel, so yielding even one microtask reopened a
    // window in which this cell delivered an event that then waited on a
    // gate nothing would release. Events are independent tasks now, so two
    // can reach a block together and the second has to queue -- and nothing
    // nests, so waiting cannot deadlock on an event suspended beneath it.
    // Asked for synchronously, awaited asynchronously, and the split is the
    // whole point. The op shuts the gate in this very call, so no event can
    // be delivered to this cell from here on -- that immediacy is what makes
    // `failCriticalSection()` reject a `ping()` issued right after it.
    // Waiting for the *ticket* is separate: events are independent tasks
    // now, so two of them can reach a block together and the second has to
    // queue behind the first. Calling this inside the async body instead
    // costs one microtask, and an event delivered in that window walks
    // straight into the critical section.
    let eventText, owner, acquired, event, block, record;
    try {
      [eventText, owner, acquired] = __gate_acquire(this._scope);
      // An empty owner is an immediate refusal. Return its already-rejected
      // promise before recording the block, because no driver exists to settle
      // native work or to repair a readiness gate installed for stale work.
      if (owner === "") {
        place.release();
        // The refusal is the end of the call's event.
        if (wait !== null) wait.ended = true;
        return acquired;
      }
      event = Number(eventText);
      ({ block, record } = __blockEnter(this._scope, event, owner));
    } catch (error) {
      place.release();
      throw error;
    }
    // The block's end cannot always run its `finally`: the retirement of its
    // event releases the place for it.
    record.place = place;
    if (wait !== null) wait.record = record;
    const next = (async () => {
      try {
        try {
          await acquired;
        } catch (error) {
          // A refusal that no reset explains is the end of the event.
          if (!this._aborted) record.refused = true;
          throw error;
        }
        // A shutdown can retire the promise reaction while another event
        // owns this queued acquisition. The owner still has to consume its
        // ticket, but the retired callback must not run.
        if (record.retired) {
          __gate_release(this._scope, event, owner, null);
          // The block that initialises the object did not run.
          if (place.initial) throw new Error(RETIRED_INITIALISATION);
          return;
        }
        // The object was reset, or its constructor threw, before the block had
        // its turn: it does not start, and the gate opens for the next instance.
        if (this._aborted) {
          __gate_release(this._scope, event, owner, null);
          throw new Error(RESET_BEFORE_START);
        }
        block.holder = event;
        // A critical section that fails resets the actor, so whatever queued
        // behind its gate must be refused rather than handed to the reset
        // one -- it was sent to a cell whose state no longer exists. The
        // failure rides with the release for that: waiters are woken with it
        // instead of merely woken.
        let failure = null;
        try {
          return await this._runConcurrencyBlock(f);
        } catch (error) {
          failure = __describeFailure(error);
          throw error;
        } finally {
          // Nested blocks are drained only after a body that returned: a
          // body that failed has reset the object, its waiters are refused
          // whatever the nested blocks do, and waiting for them would only
          // delay the refusal and a transaction's rollback behind it. Each
          // nested block has its own limit, so a drain is bounded by the
          // last one started, as workerd's nested critical sections are.
          while (failure === null && this._nestedBlocks && this._nestedBlocks.length > 0) {
            for (const nestedFailure of await Promise.all(this._nestedBlocks.splice(0))) {
              if (nestedFailure !== null && failure === null) failure = nestedFailure;
            }
          }
          this._nestedBlocks = undefined;
          __gate_release(this._scope, event, owner, failure);
        }
      } finally {
        // Also on a rejected `acquired`: the block ahead failed, this one
        // never ran, and the cell must not stay shut on its behalf.
        __blockLeave(this._scope, block, event);
        // After the gate is released, so whoever waits for this place takes
        // the gate in the same turn, before any event is delivered.
        place.release();
      }
    })();
    // `_ready()` awaits this. The host gate stops *other* events, but a
    // block taken in the constructor runs inside the very event that is
    // being delivered, so nothing external can hold that event back -- the
    // promise does. Concurrent blocks within one event go through
    // `_blockDepth` above and never reach here.
    if (wait === null) {
      this._gate = Promise.all([this._gate, record.ready]).then(() => undefined);
      // `_ready()` observes the original promise. This extra handler prevents
      // a constructor-time rejection from becoming unhandled before an event
      // reaches `_ready()`.
      this._gate.catch(() => {});
    }
    next.then(record.settleReady, (error) =>
      this._settleEnded(
        place.initial, record.retired || record.refused,
        error, record.settleReady, record.rejectReady));
    return next;
  }
  // The readiness gate of a call that failed. An ended event leaves the object
  // as it was, and what it waited for is not a failure the next event is to find
  // on the gate; a reset does fail it, since the next event is sent to a fresh
  // object. A block taken in the constructor was to initialise the object: it
  // did not run, so the object is discarded for the next event to build anew,
  // and whoever waits for it fails with it.
  _settleEnded(initial, ended, error, settle, reject) {
    if (!ended) return reject(error);
    if (!initial) return settle();
    this._discard();
    return reject(error);
  }
  // Drops this object for the next event to build anew, as a reset does, when
  // nothing has failed that an application could answer for.
  _discard() {
    if (__primReflectApply(__primWeakSetHas, __abortedStates, [this])) return;
    const cell = __cellOfState(this);
    __primReflectApply(__primEndStorage, this, []);
    __primReflectApply(__primRejectResetWaiters, this, []);
    const instance = __cell.instances[cell];
    if (instance && instance.__celldState === this)
      delete __cell.instances[cell];
  }
  // The timers this object made never run for the next one. A replacement that
  // is already built keeps its own.
  _dropTimers() {
    const cell = __weakGet(__stateCells, this)?.cell;
    if (cell === undefined) return;
    const instance = __cell.instances[cell];
    if (instance === undefined || instance.__celldState === this)
      __dropCellTimers(cell, false);
  }
  _runConcurrencyBlock(f) {
    this._blockDepth++;
    let result;
    try {
      result = f();
    } catch (error) {
      this._blockDepth--;
      this._resetAfterConcurrencyFailure(error);
      throw error;
    }
    const timerId = __timer_alloc();
    let settled = false;
    const timeout = __op_timer(
      timerId,
      30_000,
    ).then(() => {
      if (!settled) {
        const held = __transaction_limit(this._scope) ?? 0;
        throw new Error(
          "A call to blockConcurrencyWhile() in a Durable Object waited for " +
          "too long. The call was canceled and the Durable Object was reset." +
          (held === 0 ? "" :
            " Its transaction held back " + held + " finished operation(s) of " +
            "other events of the object; a transaction that waits for one of " +
            "those events cannot end."),
        );
      }
    });
    return Promise.race([Promise.resolve(result), timeout]).then(
      (value) => {
        settled = true;
        __timer_cancel(timerId);
        this._blockDepth--;
        return value;
      },
      (error) => {
        settled = true;
        __timer_cancel(timerId);
        this._blockDepth--;
        this._resetAfterConcurrencyFailure(error);
        throw error;
      },
    );
  }
  // Resolves when `slot` does, and rejects when the object is reset first.
  _untilSlotOrReset(slot) {
    if (this._aborted) {
      return Promise.reject(new Error(RESET_BEFORE_START));
    }
    return new Promise((resolve, reject) => {
      const waiters = this._resetWaiters ??= new Set();
      const fail = () => reject(new Error(RESET_BEFORE_START));
      __setAdd(waiters, fail);
      slot.then(() => {
        __setDelete(waiters, fail);
        resolve();
      });
    });
  }
  _rejectResetWaiters() {
    const cell = __cellOfState(this);
    const waits = __mapGet(__cellWaits, cell);
    if (waits !== undefined) {
      const held = __setValues(waits);
      for (let i = 0; i < held.length; i++) held[i].cancelAlive?.();
    }
    const waiters = this._resetWaiters;
    if (waiters === undefined) return;
    this._resetWaiters = undefined;
    const failing = __setValues(waiters);
    for (let i = 0; i < failing.length; i++) failing[i]();
  }
  _resetAfterConcurrencyFailure(error) {
    if (this._aborted) return;
    const cell = __cellOfState(this);
    __primReflectApply(__primEndStorage, this, [error]);
    __primReflectApply(__primRejectResetWaiters, this, []);
    const instance = __cell.instances[cell];
    if (instance && instance.__celldState === this)
      delete __cell.instances[cell];
    // Under a stub-mediated caller (this scope is not the current
    // event) the failure breaks the actor, as Workerd joins it
    // into the on-abort promise; a direct event keeps reset-only
    // semantics -- its caller sees the rejection itself.
    if (__currentActorScope() !== cell)
      __actorBreak(cell, error);
  }
  // Ends what this object holds on the connection its replacement will use: it
  // is marked aborted, the puts queued under its scope are dropped, and the
  // outermost open transaction is rolled back, with every layer under it marked
  // done so none commits or rolls back again. Every path that resets or drops
  // the object calls this, and before the gate is released or the instance is
  // dropped, so that no other event sees the open transaction. A rollback that
  // fails is logged: the reset goes on, since it is what ends the object.
  _endStorage(cause) {
    this._aborted = true;
    __primReflectApply(__primWeakSetAdd, __abortedStates, [this]);
    const cell = __cellOfState(this);
    const storage = __weakGet(__stateStorage, this) ?? this.storage;
    // The timers go first: nothing of the object runs after this, not even a
    // callback a step below lets in. A call that is still running keeps its own.
    __primReflectApply(__primDropTimers, this, []);
    __cancelPutsOfCell(this);
    __transaction_reset(cell,
      "the Durable Object was reset while this event waited for the " +
      "transaction of another event to end" +
      (cause === undefined ? "" : ": " + __describeFailure(cause)));
    try {
      const root = storage._transactionRoot;
      let control = (root._activeTransaction ?? root._activeSyncTransaction)
        ?._transactionControl;
      // Indexed, not through the methods of arrays: those are code's to replace.
      const layers = [];
      for (; control; control = control.parent) __append(layers, control);
      const outermost = layers[layers.length - 1];
      if (outermost === undefined || outermost.committed ||
          outermost.rollbackPerformed)
        return;
      try {
        __rollBackCell(this);
      } finally {
        // Whether or not it worked, no layer commits after the reset.
        for (let i = 0; i < layers.length; i++) layers[i].rolledBack = true;
      }
      for (let i = 0; i < layers.length; i++) layers[i].rollbackPerformed = true;
    } catch (rollbackError) {
      storage._abortAfterFailedRollback(rollbackError, cause);
    }
  }
  abort(reason) {
    if (this._aborted) return;
    const cell = __cellOfState(this);
    __primReflectApply(__primEndStorage, this, [reason]);
    __primReflectApply(__primRejectResetWaiters, this, []);
    const instance = __cell.instances[cell];
    if (instance && instance.__celldState === this)
      delete __cell.instances[cell];
    const message = reason instanceof Error
      ? reason.message
      : String(reason);
    // Direct host-dispatched event on this actor: the script stops with an
    // error of its own, which the event fails with and a caller reads as the
    // abort. V8 is not stopped: ending a loop of promise jobs would drop the
    // jobs of every other event in the isolate. Under a same-isolate stub
    // caller the error would unwind the caller too, so break in JS.
    if (__currentActorScope() === cell) {
      __actor_abort(cell, "__CELLD_ACTOR_ABORT__:" + message);
      // What the event holds ends with it: a block or a transaction that its
      // callback will never finish would otherwise hold the object shut.
      __celld.__retireInputGateContext(String(__io_context_id()));
      const error = reason instanceof Error ? reason : new Error(message);
      // What the event still waits for ends with the abort, so that a handler
      // that waits while a timer aborts the object does not answer after it.
      __ctxAbort(__ctxNow(), new __ActorAbort(error));
      throw error;
    }
    __actorBreak(cell,
      reason instanceof Error ? reason : new Error(message));
  }
  _ready() { return this._gate; }
  getWebSockets(tag) {
    return JSON.parse(__ws_list(this._scope, tag)).map((row) => __socketFromRow(row));
  }
  getTags(ws) {
    if (!(ws instanceof WebSocket) || !ws._hibernatable) {
      throw new Error(
        "you must call 'acceptWebSocket()' before attempting to access " +
        "the tags of a WebSocket.");
    }
    return Array.from(ws._tags);
  }
  acceptWebSocket(ws, tags = []) {
    if (__heap_over_admission_share())
      throw new Error(
        "the isolate is near its V8 heap limit, so it refused a " +
        "WebSocket (see CELLD_V8_HEAP_LIMIT_MB)");
    ws._target = { id: ws._id, scope: this._scope };
    if (ws._peer) ws._peer._target = ws._target;
    ws._hibernatable = true;
    if (ws._peer) ws._peer._hibernatable = true;
    ws._tags = Array.from(tags, String);
    __ws_accept(ws._id, this._scope, JSON.stringify(ws._tags));
    __mapSet(__sockets, ws._id, ws);
  }
  _socket(id) {
    return __mapGet(__sockets, Number(id)) ||
      this.getWebSockets().find((ws) => ws._id === id) ||
      __wsStub(id);
  }
  // Workerd actor-state.c++ setWebSocketAutoResponse: no pair unsets, and
  // each side is capped at 2048 UTF-8 bytes. The pair itself lives in the
  // shell -- a matched message is answered without waking this cell.
  setWebSocketAutoResponse(pair) {
    if (pair === undefined || pair === null) {
      __ws_auto_response_set(this._scope, null, null);
      return;
    }
    if (!(pair instanceof WebSocketRequestResponsePair))
      throw new TypeError(
        "Failed to execute 'setWebSocketAutoResponse' on " +
        "'DurableObjectState': parameter 1 is not of type " +
        "'WebSocketRequestResponsePair'.",
      );
    const max = 2048;
    const bytes = (s) => new TextEncoder().encode(s).length;
    const requestSize = bytes(pair.request);
    if (requestSize > max)
      throw new RangeError(
        `Request cannot be larger than ${max} bytes. ` +
        `A request of size ${requestSize} was provided.`,
      );
    const responseSize = bytes(pair.response);
    if (responseSize > max)
      throw new RangeError(
        `Response cannot be larger than ${max} bytes. ` +
        `A response of size ${responseSize} was provided.`,
      );
    __ws_auto_response_set(this._scope, pair.request, pair.response);
  }
  getWebSocketAutoResponse() {
    const pair = JSON.parse(__ws_auto_response_get(this._scope));
    if (pair === null) return null;
    return new WebSocketRequestResponsePair(pair[0], pair[1]);
  }
  getWebSocketAutoResponseTimestamp(ws) {
    const ms = __ws_auto_response_ts(ws._id);
    return ms === null ? null : new Date(ms);
  }
  waitUntil(promise) {
    __registerWaitUntil(promise);
  }
}
// The methods of the class as they are now, for the host's entry points and
// for the methods that call one another, which would otherwise look each up on
// an object that a script holds.
const __primDiscard = DurableObjectState.prototype._discard;
const __primEndStorage = DurableObjectState.prototype._endStorage;
const __primDropTimers = DurableObjectState.prototype._dropTimers;
const __primRejectResetWaiters = DurableObjectState.prototype._rejectResetWaiters;
function _instance(scope) {
  let inst = __cell.instances[scope];
  if (!inst) {
    const className = scope.split(":")[0];
    const cls = __cell.classes[className];
    if (!cls) throw new Error("no DO class " + className);
    const state = new DurableObjectState(scope);
    // Frozen: the record rides on async frames that code can reach through the
    // methods of the collections, and a reset acts on the cell it names.
    const record = __primFreeze({ cell: scope });
    __weakSet(__stateStorage, state, state.storage);
    __weakSet(__stateCells, state, record);
    state._constructing = true;
    __mapSet(__constructing, scope, record);
    try {
      inst = __withOwner(record, () => new cls(state, __cell.env));
    } catch (error) {
      // What the constructor started before it threw belongs to no instance: its
      // timers, its queued puts, and the blocks and transactions it put in line,
      // none of which has started yet.
      __primReflectApply(__primEndStorage, state, [error]);
      __primReflectApply(__primRejectResetWaiters, state, []);
      throw error;
    } finally {
      state._constructing = false;
      __mapDelete(__constructing, scope);
    }
    Object.defineProperty(inst, "__celldState", { value: state });
    // Workerd worker-rpc.c++ getTargetInfo(): RPC needs `extends
    // DurableObject` unless the js_rpc compat flag is on. Decided
    // once here; dispatch reads a boolean.
    state._rpcOk = __cell.compat.jsRpc ||
      __cell.doExports[className] === true;
    __cell.instances[scope] = inst;
  }
  return inst;
}
async function _readyInstance(scope) {
  const inst = _instance(scope);
  __giveOwner(__weakGet(__stateCells, inst.__celldState));
  await inst.__celldState._ready();
  return inst;
}
const __actorEventStack = [];
const __currentActorEvent = () => {
  const context = String(__io_context_id());
  if (context === "") return undefined;
  for (let index = __actorEventStack.length - 1; index >= 0; index--) {
    const event = __actorEventStack[index];
    if (event.context === context) return event;
  }
  return undefined;
};
const __currentActorScope = () => __currentActorEvent()?.scope ?? "";
const __beginActorEvent = (scope) => {
  __rpcSignalRefresh();
  const event = { __proto__: null, scope, context: String(__io_context_id()) };
  __append(__actorEventStack, event);
  return event;
};
const __endActorEvent = (event) => {
  const index = __actorEventStack.lastIndexOf(event);
  if (index >= 0) __actorEventStack.splice(index, 1);
};
const __endActorEventsForContext = (context) => {
  for (let index = __actorEventStack.length - 1; index >= 0; index--) {
    if (__actorEventStack[index].context === context)
      __actorEventStack.splice(index, 1);
  }
};
const __incomingRequestSignals = new Map();
const __abortSignal = (signal, reason) => {
  if (signal.aborted) return;
  // Not assignments: on a signal that a script froze they would throw, and the
  // listeners that cancel the work would not run.
  Reflect.set(signal, "aborted", true);
  Reflect.set(signal, "reason", reason);
  signal.dispatchEvent(new Event("abort"));
};
const __abortIncomingRequest = __celld.__abortIncomingRequest = (requestId) => {
  const signal = __mapGet(__incomingRequestSignals, String(requestId));
  if (signal && !signal.aborted) {
    __abortSignal(signal, new Error("The client has disconnected"));
    return true;
  }
  return false;
};
__celld.__registerIncomingRequest = (requestId, request) => {
  __mapSet(__incomingRequestSignals, String(requestId), request.signal);
};
__celld.__finishIncomingRequest = (requestId) => {
  __mapDelete(__incomingRequestSignals, String(requestId));
};
// Ends the calls of an event that wait for their place and have not started: a
// client that has been told the event failed may retry it. The calls the event
// made are its own; those it only drives for another event end with it only
// when it is retired, which no driver survives.
__celld.__endPlaceWaits = (context, byDriver) => {
  const all = __mapValues(__cellWaits);
  for (let at = 0; at < all.length; at++) {
    const waits = all[at];
    const held = __setValues(waits);
    for (let i = 0; i < held.length; i++) {
      const wait = held[i];
      if (wait.reaction !== context && !(byDriver && wait.owner === context))
        continue;
      // A client that goes does not end what initialises the object: it would
      // leave the object half built, to be built again over the data the block
      // that is running is changing. Only the retirement of the event does.
      if (wait.initial && !byDriver) continue;
      __setDelete(waits, wait);
      wait.end?.(new Error(
        "the event ended while its call waited for its place",
      ));
    }
  }
};
__celld.__retireInputGateContext = (context) => {
  __celld.__endPlaceWaits(context, true);
  const blocks = __mapEntries(__cellBlocks);
  for (let at = 0; at < blocks.length; at++) {
    const scope = blocks[at][0];
    const block = blocks[at][1];
    const records = __mapEntries(block.events);
    const retired = [];
    for (let i = 0; i < records.length; i++) {
      const record = records[i][1];
      if (record.owner === context || record.reaction === context)
        __append(retired, records[i]);
    }
    if (retired.length === 0) continue;
    let holder;
    for (let i = 0; i < retired.length; i++) {
      if (block.holder === retired[i][0]) {
        holder = retired[i];
        break;
      }
    }
    if (holder === undefined) {
      // A queued callback has not changed the actor. Remove only that
      // callback, and let an unrelated holder continue with the same state.
      for (let i = 0; i < retired.length; i++) {
        const event = retired[i][0];
        const record = retired[i][1];
        record.retired = true;
        if (record.place?.initial) {
          // The block that initialises the object did not run: the next event
          // builds it anew, and whoever waits for it fails.
          __cell.instances[scope]?.__celldState?._discard();
          record.rejectReady(new Error(RETIRED_INITIALISATION));
        } else {
          record.settleReady();
        }
        // Its own `finally` waits for the gate to settle the acquisition,
        // which an event ended without a turn does not do.
        record.place?.release();
        __mapDelete(block.events, event);
        if (record.actorEvent !== undefined)
          __endActorEvent(record.actorEvent);
      }
      if (__mapSize(block.events) === 0 && __mapGet(__cellBlocks, scope) === block)
        __mapDelete(__cellBlocks, scope);
      continue;
    }
    // A running callback changed this actor and cannot reach its own
    // `finally`. Reset the actor, and release the host gate when the context
    // that started the callback differs from the turn that owns its work.
    const holderEvent = holder[0];
    const holderRecord = holder[1];
    // The open transaction is rolled back before the gate is released, so the
    // next event, which the release lets in, does not see it.
    const instance = __cell.instances[scope];
    const ending = instance?.__celldState;
    if (ending !== undefined) __primReflectApply(__primEndStorage, ending, []);
    __gate_release(
      scope,
      holderEvent,
      holderRecord.owner,
      "the cell's critical section ended without releasing",
    );
    if (ending !== undefined) __primReflectApply(__primRejectResetWaiters, ending, []);
    if (instance !== undefined && __cell.instances[scope] === instance)
      delete __cell.instances[scope];
    const all = __mapValues(block.events);
    for (let i = 0; i < all.length; i++) {
      all[i].retired = true;
      all[i].settleReady();
      // The holder cannot reach its own `finally`, so the places behind it
      // would wait for ever on the object that is reset here.
      all[i].place?.release();
      if (all[i].actorEvent !== undefined)
        __endActorEvent(all[i].actorEvent);
    }
    // The old actor cannot run any block `finally`. A later event creates an
    // instance whose ready promise contains none of this actor's work.
    if (__mapGet(__cellBlocks, scope) === block) __mapDelete(__cellBlocks, scope);
  }
  __endActorEventsForContext(context);
};
// Race a pending dispatch against the caller's abort signal: on abort,
// run `abandon` (which reaches the target's side) and reject with the
// caller's reason. The dispatch keeps its settle handlers, so a late
// settlement after abandonment cannot trip the unhandled-rejection
// signal.
const __raceCallerAbort = (dispatch, signal, abandon) =>
  new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      abandon();
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    dispatch.then(
      (value) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
const __awaitCancellableDoCall = (operation, signal) => {
  if (signal.aborted) {
    __do_call_cancel(operation.__celldCancelId);
    return Promise.reject(signal.reason);
  }
  return __raceCallerAbort(operation, signal,
    () => __do_call_cancel(operation.__celldCancelId));
};
// Workerd semantics: a Response crossing a service binding is a fresh
// fetch-shaped Response -- immutable headers, default reason phrase,
// the request URL, and a real body stream -- never the callee's own
// mutable object.
const __STATUS_TEXT = {
  100: "Continue", 101: "Switching Protocols", 102: "Processing",
  103: "Early Hints", 200: "OK", 201: "Created", 202: "Accepted",
  203: "Non-Authoritative Information", 204: "No Content",
  205: "Reset Content", 206: "Partial Content", 207: "Multi-Status",
  208: "Already Reported", 226: "IM Used", 300: "Multiple Choices",
  301: "Moved Permanently", 302: "Found", 303: "See Other",
  304: "Not Modified", 305: "Use Proxy", 307: "Temporary Redirect",
  308: "Permanent Redirect", 400: "Bad Request", 401: "Unauthorized",
  402: "Payment Required", 403: "Forbidden", 404: "Not Found",
  405: "Method Not Allowed", 406: "Not Acceptable",
  407: "Proxy Authentication Required", 408: "Request Timeout",
  409: "Conflict", 410: "Gone", 411: "Length Required",
  412: "Precondition Failed", 413: "Payload Too Large",
  414: "URI Too Long", 415: "Unsupported Media Type",
  416: "Range Not Satisfiable", 417: "Expectation Failed",
  418: "I'm a teapot", 421: "Misdirected Request",
  422: "Unprocessable Entity", 423: "Locked", 424: "Failed Dependency",
  425: "Too Early", 426: "Upgrade Required",
  428: "Precondition Required", 429: "Too Many Requests",
  431: "Request Header Fields Too Large",
  451: "Unavailable For Legal Reasons", 500: "Internal Server Error",
  501: "Not Implemented", 502: "Bad Gateway",
  503: "Service Unavailable", 504: "Gateway Timeout",
  505: "HTTP Version Not Supported", 506: "Variant Also Negotiates",
  507: "Insufficient Storage", 508: "Loop Detected",
  510: "Not Extended", 511: "Network Authentication Required",
};
const __ERROR_RESPONSE_MESSAGE =
  "Return value from serve handler must not be an error " +
  "response (like Response.error())";
const __wrapServiceResponse = (res, url) => {
  // Response.error() represents a Fetch network error, not an HTTP response.
  // Letting status 0 cross this seam turns it into an ordinary response and
  // makes callers continue after the target explicitly reported failure.
  if (res.type === "error" || res.status === 0) {
    throw new TypeError(__ERROR_RESPONSE_MESSAGE);
  }
  // A 101 that crossed isolates carries a target rather than a socket: the
  // pair's other end is in the isolate that answered, and the two cannot be
  // linked the way the loopback below links them. Give the caller a client
  // end the host can join to that target, on the same terms as a Durable
  // Object subrequest -- nothing binds until `accept()`, so a response
  // passed straight back out keeps the direct route to the real client.
  const bound = !res.webSocket && res._wsTarget && res.status === 101
    ? new WebSocket(undefined, [], res._wsTarget)
    : undefined;
  const wrapped = new __Response(
    // Buffered bodies re-stream (an empty buffer still yields a
    // stream, as over real HTTP); a streaming body passes through.
    __hasNoBody(res.status) ? null
      : res._bodyBytes !== null ? res._bodyBytes : res.body,
    __trusted({
      status: res.status,
      statusText:
        res.statusText || __STATUS_TEXT[res.status] || "",
      headers: res.headers,
      webSocket: res.webSocket || bound,
      __wsTarget: res._wsTarget,
    }),
  );
  // The constructor copies headers, so mark the copy.
  Object.defineProperty(wrapped.headers, "_immutable", { value: true });
  wrapped.url = url;
  // An upgraded pair whose both ends live in this isolate: link them
  // directly -- the host connection seam only reaches external
  // clients. Frames the handler queued before linking flush first.
  const client = wrapped.webSocket;
  if (wrapped.status === 101 && client && client._peer) {
    const server = client._peer;
    client._loopback = server;
    server._loopback = client;
    for (const frame of server._pending.splice(0)) {
      // "send-binary" joined this queue with outbound sockets; without a case
      // of its own it fell through to the close branch and tore the pair down
      // instead of delivering the frame.
      if (frame[0] === "send")
        queueMicrotask(() => client._dispatchMessage(frame[1]));
      else if (frame[0] === "send-binary")
        queueMicrotask(() => {
          const data = frame[1];
          client._dispatchMessage(
            data instanceof ArrayBuffer ? data : data.buffer.slice(
              data.byteOffset,
              data.byteOffset + data.byteLength,
            ),
          );
        });
      else
        queueMicrotask(
          () => client._dispatchClose(frame[1], frame[2], true));
    }
  }
  return wrapped;
};
// `[[services]]` binding: a Fetcher pointed at another Worker in this
// process. No identity to resolve, so it goes straight to __svc_call.
// Worker Loader (Code Mode): spawn a fresh isolate from supplied code and
// invoke its default or named entrypoint through the cross-isolate request and
// RPC paths.
// A Fetcher can cross into a loaded isolate only as this host-minted route.
// Reading properties from a Proxy is not a trustworthy brand check, so the
// metadata lives in a side table that application objects cannot forge.
const __outboundMeta = new WeakMap();
const __loaderServiceMarker = "__celld$loaderSvc";
__celld.__makeLoader = () => {
  // A name weakly caches a shared load; `load()` is anonymous. Keep the load
  // promise itself on every derived capability, including a running facet,
  // so collection cannot evict a Worker while that capability still uses it.
  const byName = new Map();
  const loaderOptions = (method, options, supportsLimits) => {
    if (options === null || options === undefined) return undefined;
    if (typeof options !== "object")
      throw new TypeError(method + "() options must be an object.");
    const extra = Object.keys(options).filter(
      (key) => key !== "props" && !(supportsLimits && key === "limits"));
    if (extra.length !== 0)
      throw new TypeError(
        method + '() does not support the option "' + extra.join('", "') +
        '".');
    return options;
  };
  // `props` cross to the loaded isolate by structured clone, on the same
  // transport that already carries the call's arguments (`__rpcOut` below).
  // JSON is the obvious alternative and it is wrong: JSON.stringify turns a
  // Map, a Set, a Date, a typed array, and a RegExp into a plain object or a
  // string and reports no error, so the callee reads a mangled value that the
  // same call's arguments would have carried intact. Encoding here, once per
  // loader API call, also rejects an unclonable value at that call rather than
  // at the first operation.
  const loaderPropsSc = (method, options) => {
    const props = loaderOptions(method, options, false)?.props;
    if (props === undefined) return undefined;
    // `lift` false: the props cross an isolate boundary, so a stub inside them
    // is a DataCloneError, exactly as a stub inside an argument of the same
    // call is.
    return __rpcOut(props, false);
  };
  const loaderEntrypointOptions = (options) => {
    options = loaderOptions("getEntrypoint", options, true);
    const props = options?.props;
    return {
      propsSc: props === undefined ? undefined : __rpcOut(props, false),
      limitsJson: JSON.stringify(options?.limits ?? null),
    };
  };
  const makeEntrypoint = (loadPromise, entrypoint, propsSc, limitsJson) => {
    const target = {
      fetch(input, init) {
        return __fetcherFetch(input, init, async (req) => {
        const { id, tails } = await loadPromise;
        // The caller's signal, never the incoming request's own, as for a
        // service binding.
        const signal = req._signalForSubrequests;
        if (signal?.aborted) throw signal.reason;
        // The verbatim header list; see the note on the outbound `fetch`.
        // The loaded worker rebuilds a `Headers` from these pairs, so a
        // repeat and its casing survive the isolate boundary.
        const headers = JSON.stringify(req.headers.__celldHeaderList);
        const { body, streamId } = await __subrequestBody(req);
        const loaded = __loader_fetch(
          id, req.url, req.method, body, headers, streamId, entrypoint,
          propsSc === undefined ? new Uint8Array() : propsSc,
          limitsJson, tails.length !== 0, signal != null);
        const dispatch = tails.length === 0 ? loaded : loaded[0];
        const response = signal
          ? __awaitCancellableDoCall(dispatch, signal)
          : dispatch;
        if (tails.length !== 0) {
          const delivery = loaded[1]
            .then((report) => JSON.parse(report))
            .then((events) => Promise.allSettled(
              tails.map((tail) => tail.tail(events))))
            .then((results) => {
              for (const result of results) {
                if (result.status === "rejected")
                  console.error("Tail Worker failed:", result.reason);
              }
            })
            .catch((error) => console.error("Tail delivery failed:", error));
          // The loaded fetch answers before its report because the child can
          // still have waitUntil work. Keep this chain on the loader event so
          // its IoContext cannot retire and abort the report operation.
          __wait_until_tail_delivery();
          __registerWaitUntil(delivery);
        }
        const r = JSON.parse(await response);
        const responseBody = __answerBody(r);
        return __wrapServiceResponse(
          new __Response(responseBody, __trusted({
            status: r.status, headers: r.headers, __wsTarget: r.wsTarget,
          })),
          req.url);
        });
      },
    };
    // Both the default and named entrypoints expose RPC: property access is a
    // callable pipeline node dispatched via __loader_rpc to that entrypoint in
    // the loaded worker (default -> the "default" export, which
    // register_entrypoints registers like any other). fetch stays on the
    // target. Only single-method calls are supported for now.
    const session = {
      get: () => Promise.reject(new Error(
        "Awaitable properties on loaded workers are not supported yet.")),
      call: (path, args) => (async () => {
        if (path.length !== 1)
          throw new Error(
            "Pipelined property paths on loaded workers are not supported " +
            "yet.");
        const { id } = await loadPromise;
        return __rpcDes(
          await __loader_rpc(id, entrypoint, path[0], __rpcOut(args, false),
            propsSc, limitsJson), true);
      })(),
    };
    return new Proxy(target, {
      get: (base, prop) => {
        if (prop === "then") return undefined;
        if (__primReflectHas(base, prop)) return __primReflectGet(base, prop);
        if (typeof prop !== "string") return undefined;
        return __makeNode(session, [prop], null);
      },
    });
  };
  // The load promise is the shared lifetime, retained by stubs, entrypoints,
  // classes, and running facets. Finalizing only the original stub can evict
  // a Worker that one of its derived capabilities still uses.
  const finalizer = new FinalizationRegistry(({ id, name, ref }) => {
    if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
    if (id !== undefined) __loader_drop(id);
  });
  const track = (loadPromise, name, ref) => {
    // Register before settlement, so failed loads also release their names.
    const held = { id: undefined, name, ref };
    finalizer.register(loadPromise, held, loadPromise);
    loadPromise.then(({ id }) => { held.id = id; }, () => {});
    return loadPromise;
  };
  const makeStub = (loadPromise, name, ref) => {
    const drop = () => {
      if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
      finalizer.unregister(loadPromise);
      loadPromise.then(({ id }) => __loader_drop(id), () => {});
    };
    const stub = {
      getEntrypoint(name = null, options = {}) {
        const { propsSc, limitsJson } = loaderEntrypointOptions(options);
        return makeEntrypoint(
          loadPromise, name === null ? "default" : String(name),
          propsSc, limitsJson);
      },
      getDurableObjectClass(name = null, options = {}) {
        return __makeDurableObjectClass(
          loadPromise, name, loaderPropsSc("getDurableObjectClass", options));
      },
      dispose: drop,
    };
    if (typeof Symbol.dispose === "symbol") stub[Symbol.dispose] = drop;
    return stub;
  };
  // JSON.stringify silently drops binary values, so each non-string module --
  // an explicit module shape such as `{ wasm: bytes }` -- is normalized
  // first. JavaScript modules become plain strings, and wasm moves into a
  // side-band `[name, Uint8Array]` list so multi-MB blobs never take a
  // base64/JSON round-trip.
  const toBytes = (v) => v instanceof ArrayBuffer ? new Uint8Array(v)
    : ArrayBuffer.isView(v)
      ? new Uint8Array(v.buffer, v.byteOffset, v.byteLength) : null;
  const moduleKinds = [
    "js", "cjs", "py", "text", "data", "json", "wasm",
  ];
  const encodeLoaderEnv = (value) => {
    if (value === undefined || value === null)
      return { env: undefined, envRoutes: [] };
    const envRoutes = [];
    const seen = new Map();
    const project = (v) => {
      if (v === null ||
          (typeof v !== "object" && typeof v !== "function")) return v;
      const cached = __mapGet(seen, v);
      if (cached !== undefined) return cached;
      const route = __weakGet(__outboundMeta, v);
      if (route !== undefined) {
        const marker = { [__loaderServiceMarker]: envRoutes.length };
        __mapSet(seen, v, marker);
        __append(envRoutes, [
          route.script,
          route.entrypoint,
          route.propsSc ?? (route.props === undefined
            ? new Uint8Array() : __rpcOut(route.props, false)),
        ]);
        return marker;
      }
      if (Object.prototype.hasOwnProperty.call(v, __loaderServiceMarker))
        throw new DOMException(
          `Worker Loader env contains the reserved key ` +
          `${JSON.stringify(__loaderServiceMarker)}.`,
          "DataCloneError");
      if (typeof v === "function" || v instanceof __cf.RpcTarget ||
          __weakHas(__stubMeta, v) || __weakHas(__doStubMeta, v))
        throw new DOMException(
          "Worker Loader env supports only Service Binding capabilities.",
          "DataCloneError");
      if (v instanceof Map) {
        const out = new Map();
        __mapSet(seen, v, out);
        for (const [key, item] of v) out.set(project(key), project(item));
        return out;
      }
      if (v instanceof Set) {
        const out = new Set();
        __mapSet(seen, v, out);
        for (const item of v) out.add(project(item));
        return out;
      }
      const proto = Object.getPrototypeOf(v);
      if (!Array.isArray(v) && proto !== Object.prototype && proto !== null)
        return v;
      const out = Array.isArray(v) ? [] : {};
      __mapSet(seen, v, out);
      for (const key of Object.keys(v)) out[key] = project(v[key]);
      return out;
    };
    return { env: __sc_encode(project(value)), envRoutes };
  };
  const encodeModules = (c) => {
    if (c === null || typeof c !== "object" || c.modules === null
        || typeof c.modules !== "object")
      return { config: c, wasm: [], outbound: undefined, tails: [] };
    // workerd requires the date, and names the missing value as it does.
    if (typeof c.compatibilityDate !== "string")
      throw new Error(`Invalid compatibility date: ${c.compatibilityDate}`);
    const modules = {};
    const wasm = [];
    for (const [name, value] of Object.entries(c.modules)) {
      const wrapped = value !== null && typeof value === "object" ? value : {};
      const explicitKinds = moduleKinds.filter((kind) =>
        Object.prototype.hasOwnProperty.call(wrapped, kind)
      );
      // An object is a module shape with one kind, as in workerd; bare bytes
      // are not a module.
      if (value !== null && typeof value === "object" &&
          !(value instanceof WebAssembly.Module) && explicitKinds.length !== 1)
        throw new TypeError(
          "Each module must contain exactly one of 'js', 'cjs', 'text', " +
          `'data', 'json', 'py', or 'wasm'. Module '${name}' contained ` +
          `${explicitKinds.length} properties.`);
      const kind = explicitKinds[0];
      if (kind === "js") {
        const source = wrapped[kind];
        if (typeof source !== "string")
          throw new TypeError(
            `Worker Loader module ${JSON.stringify(name)} field ` +
            `${JSON.stringify(kind)} must be a string.`);
        modules[name] = source;
        continue;
      }
      const bytes = kind === "wasm" ? toBytes(wrapped.wasm) : null;
      if (bytes !== null) wasm.push([name, bytes]);
      else modules[name] = value;
    }
    let outbound;
    let outboundProps;
    if (Object.prototype.hasOwnProperty.call(c, "globalOutbound")) {
      if (c.globalOutbound === undefined) {
        outbound = undefined;
      } else if (c.globalOutbound === null) {
        outbound = null;
      } else {
        const meta = __weakGet(__outboundMeta, c.globalOutbound);
        if (meta === undefined)
          throw new TypeError("globalOutbound must be a Fetcher or null.");
        // JSON carries only the host-minted route. Props use V8 structured
        // clone bytes, so their types and the cross-isolate clone boundary
        // match the other parameterized ctx.exports transports.
        outboundProps = meta.propsSc ?? (meta.props === undefined
          ? new Uint8Array()
          : __rpcOut(meta.props, false));
        outbound = JSON.stringify({
          script: meta.script,
          entrypoint: meta.entrypoint,
        });
      }
    }
    const { env, envRoutes } = encodeLoaderEnv(c.env);
    let tails = [];
    if (Object.prototype.hasOwnProperty.call(c, "tails")) {
      if (!Array.isArray(c.tails))
        throw new TypeError("tails must be an array of Fetchers.");
      tails = c.tails.map((tail) => {
        if (!__weakHas(__outboundMeta, tail))
          throw new TypeError("tails must be an array of Fetchers.");
        return tail;
      });
    }
    const {
      globalOutbound: _globalOutbound,
      env: _env,
      tails: _tails,
      ...rest
    } = c;
    return {
      config: { ...rest, modules }, wasm, outbound, outboundProps,
      env, envRoutes, tails,
    };
  };
  // getCode is deferred into a microtask so a throw (or async getCode)
  // surfaces as a rejection when the worker is first used, not at get()/load().
  const loadFrom = (getCode) =>
    Promise.resolve().then(getCode)
      .then((c) => {
        const {
          config, wasm, outbound, outboundProps, env, envRoutes, tails,
        } = encodeModules(c);
        const id = __loader_load(
          JSON.stringify(config), wasm, outbound, outboundProps, env,
          envRoutes, tails.length !== 0);
        return { id, tails };
      });
  return {
    load(code) { return makeStub(track(loadFrom(() => code))); },
    get(name, getCode) {
      let ref = byName.get(name);
      let loadPromise = ref?.deref();
      if (loadPromise === undefined) {
        loadPromise = loadFrom(getCode);
        ref = new WeakRef(loadPromise);
        byName.set(name, ref);
        track(loadPromise, name, ref);
      }
      return makeStub(loadPromise, name, ref);
    },
  };
};

// `hyperdrive` binding: the operator's own database. The fields are getters
// on the prototype, as they are on Cloudflare, so enumerating the binding or
// `JSON.stringify(env.DB)` does not show the connection string. `connect()`
// dials the database itself, with no pool in between.
class Hyperdrive {
  #info;
  constructor(info) { this.#info = info; }
  get connectionString() { return this.#info.connectionString; }
  get host() { return this.#info.host; }
  get port() { return this.#info.port; }
  get user() { return this.#info.user; }
  get password() { return this.#info.password; }
  get database() { return this.#info.database; }
  connect(options) {
    const { host, port } = this.#info;
    return __celld.__cfSockets.connect(
      { hostname: host, port },
      options);
  }
}
__celld.__makeHyperdrive = (info) => Object.freeze(new Hyperdrive(info));

const __makeServiceBinding = __celld.__makeServiceBinding =
  (script, entrypoint = null, propsSc = undefined) => {
  const target = {
  fetch(input, init) {
    return __fetcherFetch(input, init, async (req) => {
    const signal = req._signalForSubrequests;
    if (signal?.aborted) throw signal.reason;
    // A stream body advertises its length the way the HTTP layer
    // would: known length -> Content-Length, unknown -> chunked.
    if (req._bodyBytes === null &&
        !req.headers.has("content-length") &&
        !req.headers.has("transfer-encoding")) {
      const length = req.body._expectedLength;
      if (length === undefined)
        req.headers.set("transfer-encoding", "chunked");
      else req.headers.set("content-length", String(length));
    }
    // Fast path: the target is this same script, so its handler lives in
    // this isolate. Skip the op + pool-thread hop and call it directly,
    // inside its own event so the target's waitUntil does not attach to
    // the caller's. Cross-script targets still need their own isolate.
    if (script === __cell.script && entrypoint !== null &&
        propsSc === undefined) {
      // Mirror __dispatchTo: the target sees a fresh incoming signal,
      // aborted with "The client has disconnected" when the caller
      // abandons the call or cancels the response body; the caller's
      // own signal races the dispatch so an abandoned call rejects
      // immediately instead of pinning on a hung target.
      const requestController = new AbortController();
      const dispatch = __dispatchEntrypointFetch(
        entrypoint,
        new Request(req, {
          signal: requestController.signal,
          __celldIncomingSignal: true,
        }));
      const response = signal
        ? await __raceCallerAbort(dispatch, signal, () =>
            requestController.abort(
              new Error("The client has disconnected")))
        : await dispatch;
      __attachResponseRequestCancellation(
        response, requestController, true);
      return __wrapServiceResponse(response, req.url);
    }
    if (script === __cell.script && entrypoint === null &&
        typeof __cell.selfFetch === "function") {
      if (__cell.svcDepth >= 8)
        throw new Error(
          "Service binding recursion limit exceeded (8)");
      __cell.svcDepth = (__cell.svcDepth || 0) + 1;
      const ctx = __beginEvent();
      try {
        return __wrapServiceResponse(
          await __ctxRun(undefined,
            () => __cell.selfFetch(req, __cell.env, ctx)),
          req.url);
      } finally {
        __cell.svcDepth--;
        __endEvent();
      }
    }
    // The verbatim header list; see the note on the outbound `fetch`. The
    // target isolate rebuilds a `Headers` from these pairs, so a repeat and
    // its casing survive the crossing.
    const headers = JSON.stringify(req.headers.__celldHeaderList);
    // Cross-isolate calls carry exact bytes. A host-backed stream transfers
    // its one source to the target, and another stream uses the byte fallback.
    const { body, streamId } = await __subrequestBody(req);
    const r = JSON.parse(await (signal
      ? __awaitCancellableDoCall(
        __svc_call_cancellable(
          script, req.url, req.method, body, headers, streamId, entrypoint,
          propsSc),
        signal)
      : __svc_call(
        script, req.url, req.method, body, headers, streamId, entrypoint,
        propsSc)));
    const responseBody = __answerBody(r);
    return __wrapServiceResponse(
      new __Response(responseBody, __trusted({
        status: r.status, headers: r.headers, __wsTarget: r.wsTarget,
      })),
      req.url);
    });
  },
  // Workerd's test-visible Fetcher.scheduled(): invoke the target's
  // scheduled handler and report the outcome.
  async scheduled(options = {}) {
    if (script !== __cell.script || entrypoint !== null ||
        typeof __cell.selfScheduled !== "function")
      throw new Error(
        "scheduled() is only implemented for same-script service " +
        "bindings whose target has a scheduled handler");
    let noRetry = false;
    const ctrl = {
      scheduledTime: options.scheduledTime === undefined
        ? Date.now() : Number(options.scheduledTime),
      cron: options.cron === undefined ? "" : String(options.cron),
      noRetry() { noRetry = true; },
    };
    const ctx = __beginEvent();
    try {
      await __cell.selfScheduled(ctrl, __cell.env, ctx);
      return { outcome: "ok", noRetry };
    } finally {
      const drain = __endEvent();
      // scheduled() reports the event outcome, so it cannot return while the
      // work that defines that event is still pending. Fetch replies differ:
      // a streamed response can depend on waitUntil work and must return first.
      if (drain !== null) await drain;
    }
  },
  };
  // An omitted entrypoint selects the module's default export, which may be a
  // WorkerEntrypoint or an object handler. `entrypoint = "Name"` selects that
  // named class. Any property other than a reserved Fetcher method is an
  // awaitable/callable pipeline node: awaiting
  // resolves the property remotely (a property-GET wire op), calling
  // invokes it, and deeper access extends the path, resolved on the
  // receiver side in one op. Same-script dispatch stays in this
  // isolate, so stub-able values may cross. A property path rooted
  // directly at the binding is context-free (ctx null): awaiting it
  // starts a fresh session, as in Workerd.
  const rpcEntrypoint = entrypoint === null ? "default" : entrypoint;
  const session = __entrypointSession(
    rpcEntrypoint, script === __cell.script, script, undefined, propsSc);
  const binding = new Proxy(target, {
    getPrototypeOf: () => __cf.ServiceStub.prototype,
    get: (base, prop) => {
    if (prop === "then") return undefined; // a stub is not a thenable
    if (__primReflectHas(base, prop)) return __primReflectGet(base, prop);
    if (typeof prop !== "string") return undefined;
    // Workerd's test hook: the named method as a callable handle,
    // resolved -- and refused -- on the receiver side.
    if (prop === "getRpcMethodForTestOnly")
      return (name) => __makeNode(session, [String(name)], null);
    return __makeNode(session, [prop], null);
  }});
  __weakSet(__outboundMeta, binding,
    { __proto__: null, script, entrypoint, propsSc });
  return binding;
};

// What `process.env` holds of a loaded Worker's environment, under the
// compatibility settings that give a Worker's text bindings to `process.env`:
// text as it is, and a value that JSON carries without loss (a number, a
// Boolean, null, a plain object or array of them) as its JSON, as in workerd.
// Anything else (a service, a Date, a Map, a value reached twice) stays on
// `env` alone.
const __isProcessEnvJson = (value, seen) => {
  if (value === null || typeof value === "boolean" ||
      typeof value === "number" || typeof value === "string") return true;
  if (typeof value !== "object" || seen.has(value) ||
      Object.prototype.hasOwnProperty.call(value, __loaderServiceMarker))
    return false;
  seen.add(value);
  const proto = Object.getPrototypeOf(value);
  return (proto === Object.prototype || proto === Array.prototype) &&
    Object.values(value).every((item) => __isProcessEnvJson(item, seen));
};
__celld.__populateLoaderProcessEnv = (bytes) => {
  const env = __sc_decode(bytes);
  if (env === null || typeof env !== "object" || env instanceof Map) return;
  for (const name of Object.keys(env)) {
    const value = env[name];
    if (typeof value !== "string" && !__isProcessEnvJson(value, new Set()))
      continue;
    Object.defineProperty(globalThis.process.env, name, {
      value: typeof value === "string" ? value : JSON.stringify(value),
      enumerable: true, writable: true, configurable: true,
    });
  }
};

__celld.__installLoaderEnv = (bytes, routes) => {
  const env = __sc_decode(bytes);
  const seen = new Set();
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    const routeIndex = Object.prototype.hasOwnProperty.call(
        v, __loaderServiceMarker) ? v[__loaderServiceMarker] : undefined;
    if (Number.isSafeInteger(routeIndex) && routeIndex >= 0) {
      // Rust supplies flat [script, entrypoint, props] triples, and the marker
      // stores the triple index rather than an offset into that array.
      const routeOffset = routeIndex * 3;
      if (!Number.isSafeInteger(routeOffset) || routeOffset + 2 >= routes.length)
        throw new DOMException(
          "Worker Loader env contains an invalid capability.",
          "DataCloneError");
      return __makeServiceBinding(
        routes[routeOffset], routes[routeOffset + 1], routes[routeOffset + 2]);
    }
    if (__setHas(seen, v)) return v;
    __setAdd(seen, v);
    if (v instanceof Map) {
      const entries = [...v];
      v.clear();
      for (const [key, item] of entries) v.set(revive(key), revive(item));
      return v;
    }
    if (v instanceof Set) {
      const items = [...v];
      v.clear();
      for (const item of items) v.add(revive(item));
      return v;
    }
    if (Array.isArray(v) || Object.getPrototypeOf(v) === Object.prototype ||
        Object.getPrototypeOf(v) === null)
      for (const key of Object.keys(v)) v[key] = revive(v[key]);
    return v;
  };
  Object.assign(__cell.env, revive(env));
};
// RPC marshalling: V8 structured clone (Workerd js-rpc semantics), so
// undefined, Date, Map, Set, BigInt, typed arrays, and cycles survive.
// A value V8 cannot clone throws DataCloneError, as in Workerd.
//
// The envelope's first byte tags the payload. 0xff (the clone version
// header) = plain clone, decoded as-is. 0x01 = clone of a lifted tree in
// which RpcTarget instances, functions, and Durable Object stubs were
// replaced by stub markers; the lift runs only after a plain clone
// already threw. A projection walk happens first because V8 silently erases
// custom and null prototypes. 0x02 = a lifted tree carrying only by-value
// host types (Blob/File, Headers,
// Request/Response) and no capabilities -- decoded like 0x01, but a
// reply so tagged does not root its callee context. 0x00 = clone of
// [error, ownProps] -- a callee exception crossing as a real Error.
const __dataCloneError = (error) => new DOMException(
  String(error && error.message || error), "DataCloneError");
const __rpcUnsupportedType = (value) => new DOMException(
  'Could not serialize object of type "' +
  (__util_constructor_name(value) || "Object") +
  '". This type does not support serialization.',
  "DataCloneError");
// V8 clones a user-class instance and a null-prototype object as plain data,
// but Workerd refuses both over RPC. Project the value graph before V8 can
// erase that distinction. The projection also snapshots enumerable getters,
// so validation and serialization cannot invoke one getter twice. Native
// clone types and RPC host types keep their own serializers.
const __rpcProject = (value) => {
  const seen = new Map();
  const originals = new WeakMap();
  const set = (target, key, value) => Object.defineProperty(target, key, {
    value, enumerable: true, configurable: true, writable: true,
  });
  const project = (v) => {
    if (v === null || (typeof v !== "object" && typeof v !== "function"))
      return v;
    const cached = __mapGet(seen, v);
    if (cached !== undefined) return cached;
    if (typeof v === "function" || v instanceof __cf.RpcTarget ||
        __weakHas(__stubMeta, v) || __weakHas(__svcMeta, v) || __weakHas(__doStubMeta, v) ||
        v instanceof Headers || v instanceof Blob || v instanceof Request ||
        v instanceof __Response || v instanceof ReadableStream ||
        v instanceof WritableStream || v instanceof AbortSignal ||
        v instanceof Date || v instanceof RegExp || v instanceof Error ||
        v instanceof ArrayBuffer || ArrayBuffer.isView(v) ||
        (typeof SharedArrayBuffer !== "undefined" &&
          v instanceof SharedArrayBuffer) ||
        (typeof CryptoKey !== "undefined" && v instanceof CryptoKey) ||
        (typeof WebAssembly !== "undefined" &&
          v instanceof WebAssembly.Module) ||
        __util_proxy_details(v) !== undefined) return v;
    if (v instanceof Map) {
      const out = new Map();
      __mapSet(seen, v, out);
      for (const [key, entry] of v) {
        out.set(project(key), project(entry));
      }
      return out;
    }
    if (v instanceof Set) {
      const out = new Set();
      __mapSet(seen, v, out);
      for (const entry of v) out.add(project(entry));
      return out;
    }
    if (Array.isArray(v)) {
      const out = new Array(v.length);
      __mapSet(seen, v, out);
      __weakSet(originals, out, v);
      for (const key of Object.keys(v)) set(out, key, project(v[key]));
      return out;
    }
    if (Object.getPrototypeOf(v) !== Object.prototype)
      throw __rpcUnsupportedType(v);
    const out = {};
    __mapSet(seen, v, out);
    __weakSet(originals, out, v);
    for (const key of Object.keys(v)) set(out, key, project(v[key]));
    return out;
  };
  return { tree: project(value), originals };
};
const __tagged = (tag, sc) => {
  const out = new Uint8Array(sc.length + 1);
  out[0] = tag;
  out.set(sc, 1);
  return out;
};
// ---- request-context confinement -------------------------------
// Workerd ties I/O objects to the IoContext of the event that made
// them. Cells' equivalent: each dispatched event enters an
// async-context frame (the same CPED the ALS rides, so it survives
// awaits) carrying a context id. Stubs remember their owning
// context and refuse to serialize elsewhere; pipeline nodes refuse
// foreign awaits and calls -- each with Workerd's exact error.
let __nextCtxId = 1;
const __ctxKey = Symbol("celld.ctx");
const __ctxNow = () => {
  const frame = __als_get();
  return frame === undefined ? undefined : frame.get(__ctxKey);
};
// Run `fn` under context `id` (undefined = a fresh one). An async
// fn started inside keeps the frame across its awaits. The prior
// frame is cloned so user AsyncLocalStorage stores still flow into
// same-isolate callees, as they did before contexts existed.
const __ctxFrame = (id, prior = __als_get()) => {
  const frame = new Map(prior);
  frame.set(__ctxKey, id ?? __nextCtxId++);
  return frame;
};
const __ctxRun = (id, fn) => {
  const prior = __als_get();
  __als_set(__ctxFrame(id, prior));
  try {
    return fn();
  } finally {
    __als_set(prior);
  }
};
// Does the code running now belong to the block that holds the gate of
// `scope`? It does when it runs for the event whose caller opened the block, or
// under the token of a stub the block minted.
const __carriesSection = (scope) => {
  const block = __mapGet(__cellBlocks, scope);
  return block !== undefined && block.holder !== null &&
    __stub_block() === block.holder;
};
const __belongsToBlock = (scope) => {
  const block = __mapGet(__cellBlocks, scope);
  const holder = __holderRecord(block);
  return holder !== undefined &&
    (holder.reaction === String(__io_context_id()) || __carriesSection(scope));
};
const __ctxError = (kind) => new Error(
  "Cannot perform I/O on behalf of a different request. I/O " +
  "objects (such as streams, request/response bodies, and others) " +
  "created in the context of one request handler cannot be " +
  "accessed from a different request's handler. This is a " +
  "limitation of Cloudflare Workers which allows us to improve " +
  "overall performance. (I/O type: " + kind + ")");
// ---- abortable request contexts --------------------------------
// Workerd's ctx.abort(reason) on an entrypoint aborts the request's
// IoContext: the in-flight call rejects with the reason, and stubs
// the context holds are disposed (their disposal callbacks fire).
// State is allocated only when a context first holds a stub handle
// or aborts, so plain-data dispatch pays nothing; call paths gate
// every abort lookup on `__mapSize(__abortedCtxs)` (one field read).
// Aborted ids stay recorded: a stub rooted in a dead context must
// keep rejecting with the reason.
const __abortedCtxs = new Map();
// An actor-flavored abort reason: in-flight ops reject with the
// wrapped reason, later ops with Workerd's post-abort message
// (upstream TODO(bug): should propagate the reason, but doesn't).
class __ActorAbort { constructor(reason) { this.reason = reason; } }
const __postAbortError = (aborted) => aborted instanceof __ActorAbort
  ? new Error("The execution context which hosts this callback " +
      "is no longer running.")
  : aborted;
// ctx id -> Set of live stub handles (metas) the context holds.
const __ctxStubs = new Map();
// ctx id -> Set of reject callbacks for stub ops in flight against
// that context. A hung callee never settles, so a context abort
// must reject its pending callers directly.
const __ctxPendingOps = new Map();
const __opTrack = (ctx, reject) => {
  let set = __mapGet(__ctxPendingOps, ctx);
  if (set === undefined) __mapSet(__ctxPendingOps, ctx, set = new Set());
  __setAdd(set, reject);
  return () => {
    __setDelete(set, reject);
    if (__setSize(set) === 0) __mapDelete(__ctxPendingOps, ctx);
  };
};
const __ctxRegister = (meta) => {
  if (meta.ctx === undefined) return;
  let set = __mapGet(__ctxStubs, meta.ctx);
  if (set === undefined) __mapSet(__ctxStubs, meta.ctx, set = new Set());
  __setAdd(set, meta);
};
const __ctxUnregister = (meta) => {
  const set = __mapGet(__ctxStubs, meta.ctx);
  if (set === undefined) return;
  __setDelete(set, meta);
  if (__setSize(set) === 0) __mapDelete(__ctxStubs, meta.ctx);
};
// Tear down a context: dispose every handle it still holds, so a
// dup() leaked into it reaches the sender's disposal callback.
const __ctxEnd = (id) => {
  const set = __mapGet(__ctxStubs, id);
  if (set === undefined) return;
  __mapDelete(__ctxStubs, id);
  const metas = __setValues(set);
  for (let i = 0; i < metas.length; i++) __disposeStub(metas[i]);
};
const __ctxAbort = (id, reason) => {
  if (id === undefined || __mapHas(__abortedCtxs, id)) return;
  const stored = reason === undefined
    ? new Error("The execution context has been aborted.")
    : reason;
  __mapSet(__abortedCtxs, id, stored);
  __ctxEnd(id);
  const pending = __mapGet(__ctxPendingOps, id);
  if (pending === undefined) return;
  __mapDelete(__ctxPendingOps, id);
  const live =
    stored instanceof __ActorAbort ? stored.reason : stored;
  const rejects = __setValues(pending);
  for (let i = 0; i < rejects.length; i++) rejects[i](live);
};
// The entrypoint ctx.abort. Instances are cached across calls, so
// the construction-time ctx cannot pin a request id (Workerd
// constructs per request); the current frame's id at abort() time
// is the request being served, which matches Workerd observably.
const __ctxAbortCurrent =
  (reason) => __ctxAbort(__ctxNow(), reason);
// ---- same-process RPC stubs ------------------------------------
// A stub entry owns a local target; `refs` counts live handles
// across dup()s. When the last handle is disposed the target's own
// Symbol.dispose runs (async, matching Workerd's disposal callback).
// Stubs cross same-isolate transports only (same-script entrypoint
// RPC and same-process routed dispatch); a marker revived elsewhere fails
// loudly on use instead of aliasing an unrelated local entry.
// `ctx` records the owning request context: the entry's for
// running its target, the handle's for the serialize-elsewhere
// check.
const __stubEntries = new Map();
// How many stubs and disposers the isolate holds. Only a node started with
// `CELLD_TEST_PROBES` in its environment, which a Worker cannot set, shows it.
if (__test_probes()) globalThis.__celld_stub_entries = () => __mapSize(__stubEntries);
const __stubMeta = new WeakMap();
// Keep the Durable Object brand outside the user-visible object. Reading a
// string property here would invoke an inherited getter before validation can
// reject its unsupported prototype.
const __doStubMeta = new WeakMap();
let __nextStubId = 1;
// What a marker carries to say which isolate minted the stub it names: sixteen
// random bytes the node drew from the operating system once, and a count of
// isolates. The name comes from the operating system, not from a generator
// the script can also read, so a script cannot compute it. Set once by the
// host as the harness installs.
let __stubIsolate = "";
__celld.__setStubIsolate = (id) => { __stubIsolate = id; };
// Which objects of a decoded message are the runtime's own markers. The sender
// lists them beside the value in the same clone, which keeps identity, so an
// object of the script's that spells a marker is data. A message with no list
// is from an older version, whose markers are known by their keys alone.
const __marksOf = (trailer) => {
  if (trailer === undefined) return undefined;
  // A list that is there and cannot be read is not the absence of one: the
  // message is refused, not read as an older version's.
  if (trailer === null || typeof trailer !== "object" ||
      !Array.isArray(trailer.m) ||
      (trailer.d !== undefined && !Array.isArray(trailer.d)))
    throw new DOMException(
      "The list of markers of a message cannot be read.", "DataCloneError");
  const marks = new Set();
  for (let i = 0; i < trailer.m.length; i++) __setAdd(marks, trailer.m[i]);
  return marks;
};
const __isMark = (marks, v) => marks === undefined || __setHas(marks, v);
const __newEntry = (target) => {
  // `scope` records the actor event that minted the entry (top of
  // the event stack at lift time), so an actor breakage can find
  // and abort the contexts hosting its exported stubs, and an op on
  // the stub can queue on that cell's input gate. `section` is the
  // critical section running at lift time, if any -- an op on this
  // stub re-enters it rather than queueing behind it.
  const scope = __currentActorScope() || undefined;
  const entry = {
    __proto__: null,
    id: __nextStubId++, target, refs: 1, ctx: __ctxNow(),
    section: __belongsToBlock(scope) ? __mapGet(__cellBlocks, scope).holder : null,
  };
  // The cell that minted the entry is fixed for its life: the host is told to
  // let calls on the stub act as that cell, so nothing may change it.
  __primDefineProperty(entry, "scope", {
    __proto__: null, value: scope, enumerable: true,
  });
  __mapSet(__stubEntries, entry.id, entry);
  return entry;
};
// Actors broken in JS: scope -> reason. Workerd's DO ctx.abort
// rejects in-flight and future calls; when the abort fires under a
// same-isolate stub caller, terminate_execution would unwind that
// caller too (the routed dispatch re-enters the isolate), so the
// breakage is recorded here instead: contexts hosting the actor's
// exported stubs abort (in-flight ops reject with the reason,
// later ops with the post-abort message) and RPC dispatch to the
// scope rejects with the reason. Direct host-dispatched DO events
// stop the script with an error of their own.
const __brokenActors = new Map();
const __actorBreak = (scope, reason) => {
  if (__mapHas(__brokenActors, scope)) return;
  __mapSet(__brokenActors, scope, reason);
  const entries = __mapValues(__stubEntries);
  for (let i = 0; i < entries.length; i++)
    if (entries[i].scope === scope)
      __ctxAbort(entries[i].ctx, new __ActorAbort(reason));
};
// Everything this isolate holds for one cell scope that belongs to the
// cell's residency rather than to the isolate, so a fresh instance
// inherits none of it. `adopt_cell` calls this on both edges: the
// give-back frees it, the take-in guarantees that no epoch spans.
// Storage is not here -- `stop_cell` closes it host-side -- and sockets
// live in the host registry, so a hibernated cell keeps them.
const __cellRelease = (scope) => {
  // The timers this residency left behind never run in the next one.
  __dropCellTimers(scope, true);
  // The object leaves the table before a field of it is read: a script can make
  // any of them a loop, the host then cuts this call off, and the next residency
  // must not find the object here.
  const leaving = __cell.instances[scope];
  delete __cell.instances[scope];
  leaving?.ctx?.facets?._release();
  // Calls that wait for their place on this residency's object are refused:
  // nothing will run them.
  const released = leaving?.__celldState;
  if (released !== undefined) {
    __primReflectApply(__primEndStorage, released, []);
    __primReflectApply(__primRejectResetWaiters, released, []);
  }
  __mapDelete(__cellWaits, scope);
  delete __cell.idNames[scope];
  delete __cell.facetConfigs[scope];
  __mapDelete(__brokenActors, scope);
  // An abandoned block can never run `__blockLeave`. A normal eviction
  // cannot abandon a block because its event keeps the cell in flight. A
  // stop that waits for nobody can, so the release drops every block record
  // together with the other state for this residency.
  __mapDelete(__cellBlocks, scope);
  // An entry holds `target`, which can be an object the released
  // instance owns. Dropping it ends that reachability; `released` is
  // what an already-revived handle reads, since it holds its entry
  // directly and never looks in this map again.
  const entries = __mapValues(__stubEntries);
  for (let i = 0; i < entries.length; i++) {
    const entry = entries[i];
    if (entry.scope !== scope) continue;
    entry.released = true;
    __mapDelete(__stubEntries, entry.id);
    // Break in-flight ops as an abort would, but not through
    // `__actorBreak`: that records the scope broken for the life of the
    // isolate, which is the state this function drops.
    __ctxAbort(entry.ctx, new __ActorAbort(__releasedStubError()));
  }
};
const __releasedStubError = () => new Error(
  "The Durable Object that returned this RPC stub no longer runs on " +
  "this node.");
const __disposeStub = (meta) => {
  if (meta.disposed) return;
  meta.disposed = true;
  __ctxUnregister(meta);
  const entry = meta.entry;
  if (--entry.refs > 0) return;
  __mapDelete(__stubEntries, entry.id);
  const disposer = entry.target?.[Symbol.dispose];
  if (typeof disposer === "function")
    Promise.resolve().then(() => disposer.call(entry.target));
};
const __stubDisposedError = () =>
  new Error("RPC stub used after being disposed.");
// Shared brand value for RpcTarget instances; see the RpcTarget
// constructor.
const __rpcNoClone = () => {};
// Workerd method-visibility rules by target kind: an RpcTarget
// exposes inherited methods/accessors (never own instance state,
// never Object.prototype); a plain object or function exposes own
// properties only. Property reads go through normal [[Get]] so
// Proxy handlers participate, as in Workerd.
const __rpcNoSuchMethod = (prop) => new TypeError(
  'The RPC receiver does not implement the method "' + prop + '".');
// Bind through the intrinsic because a callable proxy can implement `.bind`
// as a remote property. Reading that property can turn a valid named RPC
// method into a non-function. Keep this rule shared by every RPC binding site.
const __rpcBindMethod = (value, receiver) =>
  __primReflectApply(__primFunctionBind, value, [receiver]);
const __stubResolve = (target, prop) => {
  if (target instanceof __cf.RpcTarget) {
    if (Object.hasOwn(target, prop) || !(prop in target) ||
        prop in Object.prototype) throw __rpcNoSuchMethod(prop);
  } else if (!Object.hasOwn(target, prop)) {
    throw __rpcNoSuchMethod(prop);
  }
  const value = target[prop];
  // Keep celld's own stubs and pipeline nodes unwrapped because the wrapper
  // would lose their metadata.
  return typeof value === "function" && !__weakHas(__stubMeta, value) &&
      !(value instanceof __cf.RpcPromise) &&
      !(value instanceof __cf.RpcProperty)
    ? __rpcBindMethod(value, target) : value;
};
// ---- streams over RPC ------------------------------------------
// A live stream crosses as a handle in the caps table: the sender
// locks the origin (reader/writer acquired at lift) behind a
// bridge entry, and the receiver's endpoint is an ordinary
// ReadableStream/WritableStream whose pulls and writes are stub
// ops against the bridge -- one bounded reverse call per chunk,
// the clone being the one wire copy. Backpressure is the op in
// flight: hwm 0 pulls only on demand, and the writable carries
// one chunk per op. EOF, close, and errors cross as op results;
// teardown (param disposal, context end, context abort) runs the
// bridge disposer, which cancels or aborts an unfinished origin
// with Workerd's generic disconnect errors -- reasons do not
// propagate, matching Workerd's own TODOs (and its verbatim
// "endeded" typo).
const __wsDisconnect = () => new Error(
  "WritableStream received over RPC was disconnected because " +
  "the remote execution context has endeded.");
const __rsDisconnect = () => new Error(
  "ReadableStream received over RPC disconnected prematurely.");
// Receiver wrapper stream -> its handle meta, for forwarding.
const __rpcStreamMeta = new WeakMap();
const __rpcStreamFinalizer = new FinalizationRegistry((meta) => __disposeStub(meta));
const __readableBridge = (reader) => {
  const bridge = {
    done: false,
    async read() {
      let result;
      try {
        result = await reader.read();
      } catch (error) {
        bridge.done = true;
        throw error;
      }
      if (result.done) bridge.done = true;
      return result;
    },
    cancel() {
      if (bridge.done) return;
      bridge.done = true;
      reader.cancel(__rsDisconnect()).catch(() => {});
    },
    [Symbol.dispose]() { bridge.cancel(); },
  };
  return bridge;
};
const __writableBridge = (writer) => {
  const bridge = {
    done: false,
    write: (chunk) => writer.write(chunk),
    close() {
      bridge.done = true;
      return writer.close();
    },
    abort() {
      bridge.done = true;
      return writer.abort(__wsDisconnect());
    },
    [Symbol.dispose]() {
      if (!bridge.done) bridge.abort().catch(() => {});
    },
  };
  return bridge;
};
const __liftStream = (v) => {
  const readable = v instanceof ReadableStream;
  const key = readable ? "__celld$rs" : "__celld$ws";
  const meta = __weakGet(__rpcStreamMeta, v);
  if (meta !== undefined && !meta.disposed && !v.locked) {
    // Re-serializing a received, untouched stream forwards the
    // original handle: the reference moves (like a stub) and
    // the local wrapper is dead -- a round trip stays one hop.
    meta.disposed = true;
    __ctxUnregister(meta);
    return { [key]: meta.entry.id, t: __stubIsolate };
  }
  if (v.locked)
    throw new TypeError(readable
      ? "The ReadableStream has been locked to a reader."
      : "The WritableStream has been locked to a writer.");
  const bridge = readable
    ? __readableBridge(v.getReader())
    : __writableBridge(v.getWriter());
  return { [key]: __newEntry(bridge).id, t: __stubIsolate };
};
// A signal is not a snapshot on the RPC wire. The marker carries a
// process-wide identity, and the host forwards the source's single state
// transition to every receiving isolate. A received signal keeps that
// identity when an RPC forwards it again, so a chain does not add relays.
const __rpcSignalMeta = new WeakMap();
const __rpcSignalReceivers = new Map();
const __rpcSignalSourceFinalizer = new FinalizationRegistry(
  (id) => __rpc_signal_release(id));
const __rpcSignalReceiverFinalizer = new FinalizationRegistry(
  ({ id, subscription }) =>
    __rpc_signal_unsubscribe(id, subscription));
const __rpcSignalReasonOut = (reason) => {
  if (reason instanceof DOMException)
    return __sc_encode({ d: true, n: reason.name, m: reason.message });
  try {
    return __sc_encode({ v: reason });
  } catch {
    return __sc_encode({ v: new Error(String(reason)) });
  }
};
const __rpcSignalReasonIn = (bytes) => {
  const reason = __sc_decode(bytes);
  return reason.d
    ? new DOMException(reason.m, reason.n)
    : reason.v;
};
const __rpcSignalSubscribe = (receiver) => {
  const signal = receiver.signal.deref();
  if (signal === undefined) return false;
  const pending = __rpc_signal_wait(receiver.id, receiver.timeout);
  receiver.subscription = pending.__celldRpcSignalSubscription;
  pending.then((reason) => {
    const target = receiver.signal.deref();
    if (target !== undefined && reason.byteLength !== 0)
      __abortSignal(target, __rpcSignalReasonIn(reason));
  });
  // A wait belongs to the request that installed it. A retained signal needs
  // a fresh wait in each later request, and its finalizer must unsubscribe the
  // newest one rather than the dead request's subscription.
  __rpcSignalReceiverFinalizer.unregister(receiver);
  __rpcSignalReceiverFinalizer.register(signal, receiver, receiver);
  return true;
};
const __liftSignal = (signal) => {
  let meta = __weakGet(__rpcSignalMeta, signal);
  if (meta === undefined) {
    const id = __rpc_signal_new();
    meta = { id };
    __weakSet(__rpcSignalMeta, signal, meta);
    __rpcSignalSourceFinalizer.register(signal, id);
    if (signal.aborted) {
      __rpc_signal_abort(id, __rpcSignalReasonOut(signal.reason));
    } else {
      signal.addEventListener("abort", (event) => {
        __rpc_signal_abort(id,
          __rpcSignalReasonOut(event.target.reason));
      }, { once: true });
    }
  }
  const marker = { "__celld$sig": meta.id, a: signal.aborted };
  if (__wsetHas(__timeoutSignals, signal)) marker.t = true;
  if (signal.aborted) marker.r = __rpcSignalReasonOut(signal.reason);
  return marker;
};
const __rpcSignalRefresh = () => {
  const tracked = __mapEntries(__rpcSignalReceivers);
  for (let at = 0; at < tracked.length; at++) {
    const id = tracked[at][0];
    const receivers = __setValues(tracked[at][1]);
    const state = __rpc_signal_poll(id);
    const live = new Set();
    for (let i = 0; i < receivers.length; i++) {
      const receiver = receivers[i];
      const signal = receiver.signal.deref();
      if (signal === undefined) continue;
      if (state instanceof Uint8Array)
        __abortSignal(signal, __rpcSignalReasonIn(state));
      else if (state !== null && __rpcSignalSubscribe(receiver))
        __setAdd(live, receiver);
    }
    if (__setSize(live) === 0 || state === null || state instanceof Uint8Array)
      __mapDelete(__rpcSignalReceivers, id);
    else
      __mapSet(__rpcSignalReceivers, id, live);
  }
};
// Replace stub-able values with wire markers. Runs only after a
// plain clone failed, so plain-data serialization never pays for
// it. Passing an existing stub transfers its reference: the
// sender's handle is disposed (dup() first to keep one) and the
// receiver adopts it. Returns null when nothing was liftable.
const __stubLift = (value, allowCapabilities = true, originals) => {
  let lifted = false;
  // Capabilities (stubs, disposers) root the callee context;
  // by-value host types do not -- they pick the 0x02 envelope.
  let caps = false;
  const seen = new Map();
  const marks = [];
  const disposers = [];
  const ctx = __ctxNow();
  // A buffered body crosses as its bytes; a live-stream body
  // crosses as a stream handle (a capability, so the reply
  // roots its callee context and the pulls keep working).
  const liftBody = (v) => {
    if (v._bodyBytes !== null) return v._bodyBytes;
    caps = true;
    const stream = __liftStream(v.body);
    __append(marks, stream);
    return stream;
  };
  const lift = (v) => {
    if (v === null ||
        (typeof v !== "object" && typeof v !== "function")) return v;
    const cached = __mapGet(seen, v);
    if (cached !== undefined) return cached;
    const meta = __weakGet(__stubMeta, v);
    if (meta) {
      if (!allowCapabilities) return v;
      lifted = true;
      caps = true;
      if (meta.disposed) throw __stubDisposedError();
      // A stub belongs to the request that received it; another
      // request cannot serialize it (Workerd's IoContext rule).
      if (meta.ctx !== ctx) throw __ctxError("Client");
      meta.disposed = true; // the ref moves to the receiver
      __ctxUnregister(meta);
      const marker = { "__celld$stub": meta.entry.id,
                       t: __stubIsolate, c: meta.callable };
      __mapSet(seen, v, marker);
      __append(marks, marker);
      return marker;
    }
    const svc = __weakGet(__svcMeta, v);
    if (svc !== undefined) {
      if (!allowCapabilities) return v;
      // A loopback service stub (ctx.exports): name + props cross
      // as plain data and revive as a fresh loopback stub. Props
      // are lifted too -- they may nest further stubs (Workerd's
      // nested channel tokens).
      lifted = true;
      caps = true;
      const marker = { "__celld$svc": svc.name, t: __stubIsolate };
      __mapSet(seen, v, marker);
      __append(marks, marker);
      if (svc.props !== undefined) marker.p = lift(svc.props);
      return marker;
    }
    // Workerd refuses to serialize its promise/property handles.
    if (v instanceof __cf.RpcPromise || v instanceof __cf.RpcProperty)
      throw new DOMException(
        'Could not serialize object of type "' +
        (v instanceof __cf.RpcPromise ? "RpcPromise" : "RpcProperty") +
        '". This type does not support serialization.',
        "DataCloneError");
    if (typeof v === "function" || v instanceof __cf.RpcTarget) {
      if (!allowCapabilities) return v;
      lifted = true;
      caps = true;
      const marker = { "__celld$stub": __newEntry(v).id,
                       t: __stubIsolate,
                       c: typeof v === "function" };
      __mapSet(seen, v, marker);
      __append(marks, marker);
      return marker;
    }
    const doId = __weakGet(__doStubMeta, v);
    if (doId !== undefined) {
      if (!allowCapabilities) return v;
      lifted = true;
      caps = true;
      const marker = { "__celld$do": doId._className,
                       v: doId._value, n: v.name ?? null };
      __mapSet(seen, v, marker);
      __append(marks, marker);
      return marker;
    }
    // HTTP host types cross by value, as in Workerd's RPC
    // serialization: entry lists for Headers, the buffered bytes
    // for bodies (the marker aliases the live buffer; the clone
    // is the one wire copy), and no signal -- the receiver mints
    // a fresh one. A live stream body cannot cross yet.
    let marker;
    if (v instanceof Headers) {
      if (!allowCapabilities) return v;
      marker = { "__celld$hdr": [...v] };
    } else if (v instanceof Blob) {
      if (!allowCapabilities) return v;
      marker = { "__celld$blob": v._bytes, y: v.type };
      if (v instanceof File) {
        marker.n = v.name;
        marker.m = v.lastModified;
      }
    } else if (v instanceof Request) {
      if (!allowCapabilities) return v;
      marker = { "__celld$req": v.url, m: v.method,
                 h: [...v.headers], r: v.redirect, c: v.cf,
                 k: v.cache, e: v.encodeResponseBody, b: liftBody(v) };
    } else if (v instanceof __Response) {
      if (!allowCapabilities) return v;
      marker = { "__celld$res": v.status,
                 t: v.statusText ||
                    __STATUS_TEXT[v.status] || "",
                 h: [...v.headers], c: v.cf,
                 e: v.type === "error",
                 b: v.body === null ? null : liftBody(v) };
    } else if (v instanceof ReadableStream ||
               v instanceof WritableStream) {
      if (!allowCapabilities) return v;
      caps = true;
      marker = __liftStream(v);
    } else if (v instanceof AbortSignal) {
      marker = __liftSignal(v);
    }
    if (marker !== undefined) {
      lifted = true;
      __mapSet(seen, v, marker);
      __append(marks, marker);
      return marker;
    }
    const proto = Object.getPrototypeOf(v);
    if (!Array.isArray(v) &&
        proto !== Object.prototype && proto !== null) {
      // A Proxy emulating neither a plain object nor an RpcTarget
      // is Workerd's canonical proxy serialization error.
      if (__util_proxy_details(v) !== undefined)
        throw new DOMException(
          "Proxy could not be serialized because it is not a " +
          "valid RPC receiver type. The Proxy must emulate either " +
          "a plain object or an RpcTarget, as indicated by the " +
          "Proxy's prototype chain.", "DataCloneError");
      return v; // host/other: leave to the clone
    }
    const out = Array.isArray(v) ? [] : {};
    __mapSet(seen, v, out);
    for (const key of Object.keys(v)) out[key] = lift(v[key]);
    const disposerSource = (originals === undefined ? undefined : __weakGet(originals, v)) ?? v;
    const disposer = disposerSource[Symbol.dispose];
    // The shared no-op on a plain RPC result releases nothing, so it is not
    // a capability to forward.
    if (allowCapabilities && !Array.isArray(v) &&
        typeof disposer === "function" && disposer !== __noDispose) {
      lifted = true;
      caps = true;
      __append(disposers,
        __newEntry(__rpcBindMethod(disposer, disposerSource)).id);
    }
    return out;
  };
  const tree = lift(value);
  return lifted ? { tree, caps, trailer: { m: marks, d: disposers } } : null;
};
// Revive host-type markers into real instances, adopting the wire
// bytes directly -- no copy beyond the clone's own.
const __reviveBlob = (marker, bytes) => {
  const blob = marker.n !== undefined
    ? new File([], marker.n,
        { type: marker.y, lastModified: marker.m })
    : new Blob([], { type: marker.y });
  blob._bytes = bytes;
  blob.size = bytes.byteLength;
  return blob;
};
const __adoptBody = (target, bytes) => {
  target._bodyBytes = bytes;
  target._body = undefined; // decoded lazily on the first text()/json()
  const body = target.body;
  if (body !== null) {
    body._st.bytes = bytes;
    body.__celldBodyBytes = bytes;
    body._expectedLength = bytes.byteLength;
  }
};
// A non-bytes `b` is a live-stream body marker: revive it and
// let the constructor adopt it as a streaming body.
// `cache` is set after construction: the receiver's own compat flags
// do not decide whether a request that already carries it may cross.
const __reviveRequest = (marker, url, revive) => {
  const live = !(marker.b instanceof Uint8Array);
  const req = new Request(url, { method: marker.m,
    headers: marker.h, redirect: marker.r, cf: marker.c,
    encodeResponseBody: marker.e,
    ...(live ? { body: revive(marker.b) } : {}) });
  if (marker.k !== undefined) req.cache = marker.k;
  if (!live) __adoptBody(req, marker.b);
  return req;
};
const __reviveResponse = (marker, revive) => {
  const bytes = marker.b instanceof Uint8Array;
  const res = new __Response(
    // Not a string, which would give the answer a content type of its own.
    marker.b === null ? null : bytes ? new Uint8Array(0) : revive(marker.b), __trusted({
      status: marker["__celld$res"], statusText: marker.t,
      headers: marker.h, cf: marker.c }));
  if (bytes) __adoptBody(res, marker.b);
  if (marker.e) res.type = "error";
  return res;
};
// Wire a received stream handle to a local endpoint built with
// the ordinary constructors -- nothing new threads through the
// stream hot paths. Read errors surface as Workerd's generic
// premature-disconnect; write errors propagate (Workerd sends
// real errors back through the write loop).
const __foreignStreamOp = () => Promise.reject(new Error(
  "RPC streams cannot cross isolate boundaries yet."));
const __reviveStream = (marker, id, readable, foreign) => {
  const entry = !foreign && marker.t === __stubIsolate
    ? __mapGet(__stubEntries, id) : undefined;
  if (entry === undefined)
    return readable
      ? new ReadableStream({ pull: __foreignStreamOp })
      : new WritableStream({ write: __foreignStreamOp,
          close: __foreignStreamOp, abort: __foreignStreamOp });
  // Unlike a stub, a received stream is not a parameter of the call that
  // carried it: the receiver can keep it for later calls, so neither the end
  // of that call nor of its context disposes it. The handle is released when
  // the stream ends, is cancelled or aborted, or is collected unread.
  const meta = { entry, disposed: false, ctx: __ctxNow() };
  const release = () => __disposeStub(meta);
  const stream = readable
    ? new ReadableStream({
        async pull(controller) {
          let result;
          try {
            result = await __stubOp(meta, ["read"], []);
          } catch {
            release();
            throw __rsDisconnect();
          }
          if (result.done) {
            controller.close();
            release();
          } else controller.enqueue(result.value);
        },
        cancel: () =>
          __stubOp(meta, ["cancel"], []).catch(() => {}).finally(release),
      }, { highWaterMark: 0 })
    : new WritableStream({
        write: (chunk) => __stubOp(meta, ["write"], [chunk]),
        close: () => __stubOp(meta, ["close"], []).finally(release),
        abort: () =>
          __stubOp(meta, ["abort"], []).catch(() => {}).finally(release),
      });
  __weakSet(__rpcStreamMeta, stream, meta);
  __rpcStreamFinalizer.register(stream, meta);
  return stream;
};
const __reviveSignal = (marker, id) => {
  const controller = new AbortController();
  const signal = controller.signal;
  __weakSet(__rpcSignalMeta, signal, { id });
  if (marker.t) __wsetAdd(__timeoutSignals, signal);
  if (marker.a) {
    controller.abort(__rpcSignalReasonIn(marker.r));
    return controller.signal;
  }
  let receivers = __mapGet(__rpcSignalReceivers, id);
  if (receivers === undefined) {
    receivers = new Set();
    __mapSet(__rpcSignalReceivers, id, receivers);
  }
  const receiver = {
    id,
    signal: new WeakRef(signal),
    subscription: null,
    // Whether the source is a timeout, which aborts it by itself.
    timeout: marker.t === true,
  };
  __setAdd(receivers, receiver);
  __rpcSignalSubscribe(receiver);
  return signal;
};
// The inverse: markers become live handles. `handles` collects the
// revived stubs (for call-end param disposal or result-tree
// disposal); `disposers` collects remote Symbol.dispose entries.
// `foreign`: the message comes from another Worker's isolate. That Worker can
// change what its own isolate writes, the list of markers included, so such a
// message gives nothing that is live: no stub, service, stream, Durable Object
// or disposer. None is ever sent between two Workers: a stub, a service and a
// stream revive only in the isolate that made them. The name of that isolate in
// the marker is not what keeps another Worker out.
const __stubRevive = (pair, foreign) => {
  const value = pair[0], trailer = pair[1];
  const marks = __marksOf(trailer);
  const handles = [];
  const disposers = [];
  const seen = new Set();
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    if (__isMark(marks, v)) {
      const stubId = v["__celld$stub"];
      if (stubId !== undefined) {
        const entry = !foreign && v.t === __stubIsolate
          ? __mapGet(__stubEntries, stubId) : undefined;
        const stub = entry === undefined
          ? __foreignStub()
          : __makeStub(entry, v.c);
        const meta = __weakGet(__stubMeta, stub);
        if (meta) __append(handles, meta);
        return stub;
      }
      const svcName = v["__celld$svc"];
      if (svcName !== undefined)
        return !foreign && v.t === __stubIsolate
          ? __entrypointStub(svcName, revive(v.p))
          : __foreignStub();
      const doClass = v["__celld$do"];
      if (doClass !== undefined && !foreign) {
        const namespace = __cell.makeNamespace(doClass);
        return namespace.get(
          new DurableObjectId(doClass, v.v, v.n ?? undefined));
      }
      const hdr = v["__celld$hdr"];
      if (hdr !== undefined) return new Headers(hdr);
      const blobBytes = v["__celld$blob"];
      if (blobBytes !== undefined) return __reviveBlob(v, blobBytes);
      const reqUrl = v["__celld$req"];
      if (reqUrl !== undefined)
        return __reviveRequest(v, reqUrl, revive);
      if (v["__celld$res"] !== undefined)
        return __reviveResponse(v, revive);
      const rsId = v["__celld$rs"];
      if (rsId !== undefined)
        return __reviveStream(v, rsId, true, foreign);
      const wsId = v["__celld$ws"];
      if (wsId !== undefined)
        return __reviveStream(v, wsId, false, foreign);
      const sigId = v["__celld$sig"];
      if (sigId !== undefined) return __reviveSignal(v, sigId);
    }
    if (__setHas(seen, v)) return v;
    __setAdd(seen, v);
    if (Array.isArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = revive(v[i]);
      return v;
    }
    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null) return v;
    for (const key of Object.keys(v)) {
      if (marks === undefined && !foreign && key === "__celld$disp") {
        const entry = __mapGet(__stubEntries, v[key]);
        if (entry) __append(disposers, entry);
        delete v[key];
        continue;
      }
      v[key] = revive(v[key]);
    }
    return v;
  };
  const revived = revive(value);
  for (let i = 0; !foreign && i < (trailer?.d?.length ?? 0); i++) {
    const entry = __mapGet(__stubEntries, trailer.d[i]);
    if (entry) __append(disposers, entry);
  }
  return { value: revived, handles, disposers };
};
// A marker that crossed an isolate boundary: fail on use, loudly.
const __foreignStub = () => new Proxy(function () {}, {
  get: (_b, prop) => {
    if (prop === "then" || typeof prop !== "string") return undefined;
    return () => Promise.reject(new Error(
      "RPC stubs cannot cross isolate boundaries yet."));
  },
  apply: () => Promise.reject(new Error(
    "RPC stubs cannot cross isolate boundaries yet.")),
});
// Workerd's entrypoint method-visibility rules (worker-rpc.c++):
// reserved lifecycle names are refused outright; only prototype
// methods and accessors are visible -- never own instance state
// (env/ctx live there) and never Object.prototype.
const __entrypointReserved = new Set([
  "constructor", "fetch", "connect", "alarm", "scheduled",
  "webSocketMessage", "webSocketClose", "webSocketError", "dup",
]);
const __entrypointResolve = (inst, prop) => {
  if (__entrypointReserved.has(prop))
    throw new TypeError("'" + prop +
      "' is a reserved method and cannot be called over RPC.");
  if (Object.hasOwn(inst, prop) || !(prop in inst) ||
      prop in Object.prototype)
    throw __rpcNoSuchMethod(prop);
  const value = inst[prop];
  return typeof value === "function" && !__weakHas(__stubMeta, value) &&
      !(value instanceof __cf.RpcPromise) &&
      !(value instanceof __cf.RpcProperty)
    ? __rpcBindMethod(value, inst) : value;
};
// A pipeline hop may continue only through plain data, functions,
// RpcTargets, and stubs -- never through an RPC promise/property
// handle or a class instance (Workerd's receiver rules).
const __walkable = (v) =>
  v instanceof __cf.RpcPromise || v instanceof __cf.RpcProperty
    ? false
    : typeof v === "function" || v instanceof __cf.RpcTarget ||
      (typeof v === "object" && v !== null &&
        (Object.getPrototypeOf(v) === Object.prototype ||
          Array.isArray(v)));
// Receiver-side pipeline walk: resolve `path` from `root`, then
// GET the final member (`args` null) or CALL it. Errors name the
// path walked so far, as Workerd's do. A stub mid-walk continues
// against its own target, in the stub's owning context.
const __rpcWalk = async (root, path, args, entrypointRoot) => {
  let value = root;
  for (let i = 0; i < path.length; i++) {
    const meta = __weakGet(__stubMeta, value);
    if (meta) {
      if (meta.disposed) throw __stubDisposedError();
      const rest = path.slice(i);
      return await __ctxRun(meta.entry.ctx,
        () => __rpcWalk(meta.entry.target, rest, args, false));
    }
    if (i > 0 && !__walkable(value))
      throw __rpcNoSuchMethod(path[i - 1]);
    const prop = path[i];
    const next = entrypointRoot && i === 0
      ? __entrypointResolve(value, prop)
      : __stubResolve(value, prop);
    if (i === path.length - 1) {
      if (args === null) return next;
      if (typeof next !== "function")
        throw new TypeError(
          '"' + path.join(".") + '" is not a function.');
      return next(...args);
    }
    if (next instanceof __cf.RpcPromise ||
        next instanceof __cf.RpcProperty)
      throw __rpcNoSuchMethod(prop);
    value = next;
  }
  // An empty path applies the root itself (a callable stub).
  if (args === null) return value;
  if (typeof value !== "function")
    throw new TypeError("The RPC stub is not callable.");
  return value(...args);
};
// One stub-mediated op: clone through the RPC envelope both ways,
// so nested stubs, errors, and uncloneables behave exactly as a
// dispatched call. Args serialize in the caller's context (its
// stubs must be its own to transfer); the decode, the walk, and
// the reply serialization run in the stub's owning context, so
// stubs minted by the target belong to the target's context.
// Params received by the target are disposed when the op ends
// (Workerd's param-disposal rule).
const __stubOp = (meta, path, args) => {
  if (meta.disposed) return Promise.reject(__stubDisposedError());
  const entry = meta.entry;
  // The cell that minted this stub left residency, so `entry.target`
  // belongs to an instance this node released. The stub fails here
  // rather than calling into it.
  if (entry.released) return Promise.reject(__releasedStubError());
  // A stub rooted in an aborted context is broken: reject with the
  // abort reason, before and after the dispatch (the target may
  // abort its own context mid-call). Gated on one field read.
  if (__mapSize(__abortedCtxs) !== 0) {
    const aborted = __mapGet(__abortedCtxs, entry.ctx);
    if (aborted !== undefined)
      return Promise.reject(__postAbortError(aborted));
  }
  const argsSc = args === null ? null : __rpcOut(args, true);
  const dispatch = (async () => {
    // Workerd delivers RPC asynchronously: the callee must not run
    // before the caller's synchronous code. A call made just after
    // a not-yet-delivered ctx.abort counts as in flight (rejects
    // with the reason, not the post-abort message). Bodies queue
    // in call order, so e-order holds.
    await null;
    // The cell that minted this stub gates it like any other event.
    // The op is dispatched inside the isolate and never becomes a
    // drive, so it is the one delivery point that has to ask here
    // rather than in Rust. A stub carrying the running critical
    // section re-enters it; everything else queues, and a section
    // that failed refuses what queued.
    const cell = entry.scope;
    let section = null;
    if (cell !== undefined) {
      const block = __mapGet(__cellBlocks, cell);
      if (block !== undefined && (entry.section === null ||
          entry.section !== block.holder))
        await __gate_wait(cell);
      else if (block !== undefined) section = entry.section;
    }
    // The target runs inside the caller's event, and its code acts on the
    // cell that minted it. The host is told so for the length of the call:
    // `entry.scope` is the harness's own record, which no script can write.
    let delegated = false;
    let reply;
    try {
      const run = () => __rpcRun(async () => {
        const decoded =
          argsSc === null ? null : __rpcDesArgs(argsSc);
        try {
          return await __rpcWalk(entry.target, path,
            decoded === null ? null : decoded.args, false);
        } finally {
          if (decoded !== null)
            for (let i = 0; i < decoded.received.length; i++)
              __disposeStub(decoded.received[i]);
        }
      }, true);
      if (cell === undefined) reply = await __ctxRun(entry.ctx, run);
      else {
        const outside =
          __stub_call_enter(cell, section, __ctxFrame(entry.ctx));
        delegated = true;
        let running;
        try {
          running = run();
        } finally {
          __stub_call_leave(outside);
        }
        reply = await running;
      }
    } finally {
      if (delegated) __cell_delegate(cell, false);
    }
    // The call ended in a turn of the stub's cell. The caller goes on in a turn
    // of its own cell, which waits for a transaction another event has open.
    if (__mapSize(__cellBlocks) !== 0) {
      const turn = __transaction_turn();
      if (turn !== undefined) await turn;
    }
    if (__mapSize(__abortedCtxs) !== 0) {
      const aborted = __mapGet(__abortedCtxs, entry.ctx);
      if (aborted !== undefined)
        throw aborted instanceof __ActorAbort
          ? aborted.reason : aborted;
    }
    return __rpcDes(reply);
  })();
  if (entry.ctx === undefined) return dispatch;
  // Race the op against its hosting context's abort: a hung callee
  // never settles, so the settlement check above cannot reach it.
  // A late settlement lands on an already-settled promise (no-op).
  return new Promise((resolve, reject) => {
    const untrack = __opTrack(entry.ctx, reject);
    dispatch.then(
      (value) => { untrack(); resolve(value); },
      (error) => { untrack(); reject(error); });
  });
};
// Resolve a path against a local, already-revived value. A hop
// landing on a same-isolate stub delegates the rest of the path
// to the stub's target; everything else is a plain [[Get]] so
// Durable Object stubs and Proxies participate.
const __walkLocal = (parent, path, args) => {
  for (let i = 0; i < path.length; i++) {
    const meta = __weakGet(__stubMeta, parent);
    if (meta) return __stubOp(meta, path.slice(i), args);
    const prop = path[i];
    const member = parent == null ? undefined : parent[prop];
    if (i < path.length - 1) {
      parent = member;
      continue;
    }
    if (args === null) return member;
    if (typeof member !== "function") {
      if (member === undefined) throw __rpcNoSuchMethod(prop);
      throw new TypeError('"' + prop + '" is not a function.');
    }
    // [[Call]] directly: `.apply` on a stub proxy would be a
    // remote property access, not an invocation.
    return __primReflectApply(member, parent, args);
  }
  if (args === null) return parent;
  const meta = __weakGet(__stubMeta, parent);
  if (meta) return __stubOp(meta, [], args);
  if (typeof parent !== "function")
    throw new TypeError("The RPC value is not callable.");
  return parent(...args);
};
// A session is one place pipeline ops resolve: the local value a
// call returned, a same-isolate stub's target, or a named
// entrypoint (whose paths resolve receiver-side in one op).
const __valueSession = (promise) => ({
  root: () => promise,
  get: (path) => promise.then((v) => __walkLocal(v, path, null)),
  call: (path, args) =>
    promise.then((v) => __walkLocal(v, path, args)),
});
const __stubSession = (meta) => ({
  get: (path) => __stubOp(meta, path, null),
  call: (path, args) => __stubOp(meta, path, args),
});
const __entrypointSession = (name, local, script, makeInst, propsSc) => ({
  get: (path) => local
    ? (async () => __rpcDes(
        await __entrypointOp(name, path, null, true, makeInst)))()
    : (async () => __rpcDes(
        await __svc_rpc(
          script, name, JSON.stringify(path), null, propsSc), true))(),
  call: (path, args) => (async () => {
    const argsSc = __rpcOut(args, local);
    if (local)
      return __rpcDes(await __entrypointOp(
        name, path, argsSc, true, makeInst));
    return __rpcDes(
      await __svc_rpc(
        script, name, JSON.stringify(path), argsSc, propsSc), true);
  })(),
});
// Workerd's JsRpcPromise/JsRpcProperty: awaitable, callable, and
// property access extends a path resolved at the far end, so
// intermediates obey Workerd's receiver rules. `ctx` is the node's
// owning request context -- null marks a context-free node (a
// property path rooted directly at a service binding, which
// starts a fresh session per await); a foreign context awaiting a
// property or calling through the node gets Workerd's
// cross-context error. Depth is capped like Workerd's
// MAX_PROPERTY_DEPTH.
const __makeNode = (session, path, ctx) => {
  let promise;
  const value = () => promise ??= (() => {
    if (path.length === 0) return session.root();
    if (ctx !== null && ctx !== __ctxNow())
      return Promise.reject(__ctxError("Pipeline"));
    return session.get(path);
  })();
  const brand =
    path.length === 0 ? __cf.RpcPromise : __cf.RpcProperty;
  return new Proxy(function () {}, {
    getPrototypeOf: () => brand.prototype,
    get: (_b, p) => {
      if (p === "then")
        return (onOk, onErr) => value().then(onOk, onErr);
      if (p === "catch") return (onErr) => value().catch(onErr);
      if (p === "finally")
        return (onDone) => value().finally(onDone);
      if (typeof p !== "string") return undefined;
      if (path.length >= 5120)
        throw new TypeError(
          "RPC pipelined property chain is too deep.");
      return __makeNode(session, [...path, p], ctx);
    },
    apply: (_b, _this, args) => {
      let call;
      if (ctx !== null && ctx !== __ctxNow()) {
        call = Promise.reject(__ctxError("JsRpcPromise"));
        call.catch(() => {});
      } else {
        // Eager, so concurrent calls keep e-order.
        call = session.call(path, args);
      }
      return __makeNode(
        __valueSession(call), [], ctx ?? __ctxNow());
    },
  });
};
const __makeStub = (entry, callable) => {
  const meta =
    { __proto__: null, entry, callable, disposed: false, ctx: __ctxNow() };
  __ctxRegister(meta);
  const stub = new Proxy(function () {}, {
    getPrototypeOf: () => __cf.RpcStub.prototype,
    get: (_b, prop) => {
      if (prop === "then") return undefined;
      if (prop === Symbol.dispose) return () => __disposeStub(meta);
      if (prop === "dup") return () => {
        if (meta.disposed) throw __stubDisposedError();
        entry.refs++;
        return __makeStub(entry, callable);
      };
      if (typeof prop !== "string") return undefined;
      return __makeNode(__stubSession(meta), [prop], __ctxNow());
    },
    apply: (_b, _this, args) => __makeNode(
      __valueSession(__stubOp(meta, [], args)), [], __ctxNow()),
  });
  __weakSet(__stubMeta, stub, meta);
  return stub;
};
// A loopback service stub for one of this worker's own
// entrypoints -- the ctx.exports surface. Calling the stub itself
// returns a new stub carrying per-instance props, delivered to
// the class constructor as ctx.props (Workerd's
// ctx.exports.Name({ props })).
const __svcMeta = new WeakMap();
const __entrypointStub = (name, props) => {
  let inst;
  const makeInst = props === undefined ? undefined : () => {
    if (inst !== undefined) return inst;
    const cls = __cell.entrypoints[name];
    if (typeof cls !== "function")
      throw new TypeError(
        "The entrypoint " + name + " cannot carry props.");
    // Construction gets its own event, like a top-level invocation, and hands
    // that event's drain to the enclosing one. This runs inside the event of
    // the first method call on the stub, so a ctx.waitUntil() call in the
    // constructor drains before that call replies.
    inst = __constructEntrypoint(cls, props);
    return inst;
  };
  const session = __entrypointSession(name, true, null, makeInst);
  const stub = new Proxy(function () {}, {
    getPrototypeOf: () => __cf.ServiceStub.prototype,
    get: (_b, prop) => {
      if (prop === "then") return undefined;
      if (typeof prop !== "string") return undefined;
      if (prop === "getRpcMethodForTestOnly")
        return (n) => __makeNode(session, [String(n)], null);
      // A Fetcher's fetch() is an HTTP request, as a service binding's is.
      if (prop === "fetch")
        return (input, init) => __makeServiceBinding(
          __cell.script, name === "default" ? null : name,
          props === undefined ? undefined : __rpcOut(props, false),
        ).fetch(input, init);
      return __makeNode(session, [prop], null);
    },
    apply: (_b, _this, args) =>
      __entrypointStub(name, args[0]?.props),
  });
  __weakSet(__svcMeta, stub, { __proto__: null, name, props });
  __weakSet(__outboundMeta, stub, {
    __proto__: null,
    script: __cell.script,
    entrypoint: name,
    props,
  });
  return stub;
};
// ---- stored stubs ----------------------------------------------
// Durable Object storage accepts only stubs with durable identity:
// loopback service stubs (entrypoint name + props re-mint a fresh
// stub on read) and Durable Object stubs (HMAC'd id + class revive
// in any isolate). A transient handle -- a received RPC stub, a
// function, an RpcTarget -- dies with its isolate; persisting its
// entry id would revive garbage after a restart, so it is refused.
// A stub-bearing row is written as 0x01 + clone(marker tree), off
// the plain-clone fast path (the lift runs only after the plain
// clone already threw, exactly like the RPC envelope). Reads hand
// tagged rows to JS as [sentinel, tree]; the sentinel never leaves
// this script and no user value can decode to it, so revival
// cannot be spoofed by data shaped like a marker.
const __storedSentinel = {};
const __storedLift = (value) => {
  let lifted = false;
  const seen = new Map();
  const marks = [];
  const lift = (v) => {
    if (v === null ||
        (typeof v !== "object" && typeof v !== "function")) return v;
    const cached = __mapGet(seen, v);
    if (cached !== undefined) return cached;
    // Ordering mirrors __stubLift: identify proxies by their
    // side tables and brands before touching any property -- a
    // stub or pipeline proxy answers every property read with a
    // fresh RpcProperty node.
    if (__weakHas(__stubMeta, v) || v instanceof __cf.RpcTarget)
      throw new DOMException(
        "Durable Object storage can only store stubs with " +
        "durable identity: service stubs from ctx.exports and " +
        "Durable Object stubs. This value is a transient RPC " +
        "handle that would not survive a restart.",
        "DataCloneError");
    const svc = __weakGet(__svcMeta, v);
    if (svc !== undefined) {
      lifted = true;
      const marker = { "__celld$svc": svc.name };
      __mapSet(seen, v, marker);
      __append(marks, marker);
      if (svc.props !== undefined) marker.p = lift(svc.props);
      return marker;
    }
    if (v instanceof __cf.RpcPromise ||
        v instanceof __cf.RpcProperty)
      throw new DOMException(
        'Could not serialize object of type "' +
        (v instanceof __cf.RpcPromise ? "RpcPromise" : "RpcProperty") +
        '". This type does not support serialization.',
        "DataCloneError");
    if (typeof v === "function") return v; // leave to the clone
    const doId = __weakGet(__doStubMeta, v);
    if (doId !== undefined) {
      lifted = true;
      const marker = { "__celld$do": doId._className,
                       v: doId._value, n: v.name ?? null };
      __mapSet(seen, v, marker);
      __append(marks, marker);
      return marker;
    }
    // What workerd stores of its own classes: headers, a blob (a file is not
    // one), and a request or a response with no body. One with a body is a
    // stream, which storage cannot keep.
    let host;
    if (v instanceof Headers) host = { "__celld$hdr": [...v] };
    else if (v instanceof Blob && !(v instanceof File))
      host = { "__celld$blob": v._bytes, y: v.type };
    else if (v instanceof Request || v instanceof __Response) {
      // A request whose method takes a body carries an empty stream when it
      // was given none; that is no body.
      const bodyless = v.body === null ||
        (v instanceof Request && v._bodyBytes !== null && v._bodyBytes.byteLength === 0);
      if (!bodyless)
        throw new DOMException(
          "ReadableStream can only be serialized for RPC.", "DataCloneError");
      host = v instanceof Request
        ? { "__celld$req": v.url, m: v.method, h: [...v.headers],
            r: v.redirect, c: v.cf, k: v.cache, e: v.encodeResponseBody,
            b: new Uint8Array() }
        : { "__celld$res": v.status, t: v.statusText, h: [...v.headers],
            c: v.cf, e: v.type === "error", b: null };
    }
    if (host !== undefined) {
      lifted = true;
      __mapSet(seen, v, host);
      __append(marks, host);
      return host;
    }
    if (Array.isArray(v)) {
      const out = [];
      __mapSet(seen, v, out);
      for (let i = 0; i < v.length; i++) out[i] = lift(v[i]);
      return out;
    }
    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null)
      return v; // host/other: leave to the clone
    const out = {};
    __mapSet(seen, v, out);
    for (const key of Object.keys(v)) out[key] = lift(v[key]);
    return out;
  };
  const tree = lift(value);
  return lifted ? { tree, trailer: { m: marks } } : null;
};
// Encode one stub-bearing value for storage. Rethrows the original
// clone error when nothing was liftable, so plain uncloneables
// fail exactly as they always did.
const __storedBytes = (value, error) => {
  const lifted = __storedLift(value);
  if (lifted === null) throw error;
  return __tagged(1, __sc_encode(lifted.tree, lifted.trailer));
};
const __storedRevive = (value, trailer) => {
  const marks = __marksOf(trailer);
  const seen = new Set();
  const revive = (v) => {
    if (v === null || typeof v !== "object") return v;
    if (__isMark(marks, v)) {
      const svcName = v["__celld$svc"];
      if (svcName !== undefined)
        return __entrypointStub(svcName, revive(v.p));
      const doClass = v["__celld$do"];
      if (doClass !== undefined)
        return __cell.makeNamespace(doClass).get(
          new DurableObjectId(doClass, v.v, v.n ?? undefined));
    }
    // An older version stored none of these: without a list they are data.
    if (marks !== undefined && __setHas(marks, v)) {
      if (v["__celld$hdr"] !== undefined) return new Headers(v["__celld$hdr"]);
      if (v["__celld$blob"] !== undefined)
        return __reviveBlob(v, v["__celld$blob"]);
      if (v["__celld$req"] !== undefined)
        return __reviveRequest(v, v["__celld$req"], revive);
      if (v["__celld$res"] !== undefined) return __reviveResponse(v, revive);
    }
    if (__setHas(seen, v)) return v;
    __setAdd(seen, v);
    if (Array.isArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = revive(v[i]);
      return v;
    }
    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null) return v;
    for (const key of Object.keys(v)) v[key] = revive(v[key]);
    return v;
  };
  return revive(value);
};
const __unwrapStored = (v) =>
  Array.isArray(v) && v[0] === __storedSentinel
    ? __storedRevive(v[1], v[2]) : v;
// A map result is wrapped as a whole only when it holds at least
// one tagged row, so the per-entry walk never runs on plain data.
const __unwrapStoredMap = (v) => {
  if (!Array.isArray(v) || v[0] !== __storedSentinel) return v;
  const map = v[1];
  for (const [key, value] of map)
    map.set(key, __unwrapStored(value));
  return map;
};
// ctx.exports, as workerd's server builds it: a loopback stub for
// `default` and each other entrypoint, a namespace for each exported
// Durable Object class with storage, and a class, for facets, for
// each other exported one. Built once, on first access -- ctx
// construction itself only carries the getter.
let __ctxExportsCache;
const __ctxExports = () => __ctxExportsCache ??= (() => {
  const out = {};
  for (const name of Object.keys(__cell.entrypoints))
    out[name] = __entrypointStub(name, undefined);
  for (const name of Object.keys(__cell.objectEntrypoints))
    out[name] = __entrypointStub(name, undefined);
  // Loader 0 is the script's own isolate: a facet of such a class runs
  // beside the object that holds it.
  for (const name of Object.keys(__cell.doExports)) {
    if (__setHas(__runtimeClasses, name)) continue;
    out[name] = Object.hasOwn(__cell.namespaceKeys, name)
      ? __cell.makeNamespace(name)
      : __makeLoopbackDurableObjectClass(name);
  }
  return out;
})();
// ---- RPC envelope ----------------------------------------------
// Serialize one payload. `lift` marks a same-isolate transport,
// where stub-able values may cross as markers; elsewhere they stay
// a DataCloneError, exactly as before stubs existed.
const __rpcOut = (value, lift) => {
  const projected = __rpcProject(value);
  try {
    return __sc_encode(projected.tree);
  } catch (error) {
    // A cross-isolate call lifts only a live signal. A same-isolate call can
    // also transfer the existing host values and JS capability handles.
    const lifted = __stubLift(projected.tree, lift, projected.originals);
    if (lifted === null) throw __dataCloneError(error);
    try {
      return __tagged(
        lifted.caps ? 1 : 2, __sc_encode(lifted.tree, lifted.trailer));
    } catch (error_) {
      throw __dataCloneError(error_);
    }
  }
};
// A callee exception as tagged bytes: the Error crosses by value
// (V8 serializes Error natively), custom own properties beside it.
const __rpcErrOut = (error) => {
  // `name` rides in the props: V8 only round-trips the standard
  // Error subclass names, and e.g. DataCloneError must survive.
  const props = error instanceof Error
    ? { ...error, name: error.name } : {};
  let sc;
  try {
    sc = __sc_encode([error, props]);
  } catch {
    const error_ = new Error(String(error?.message ?? error));
    sc = __sc_encode([error_, { name: String(error?.name ?? "Error") }]);
  }
  return __tagged(0, sc);
};
// The callee half of one RPC: run `body`, answer tagged bytes.
const __rpcRun = async (body, lift) => {
  try {
    return __rpcOut(await body(), lift);
  } catch (error) {
    return __rpcErrOut(error);
  }
};
const __rpcDesArgs = (bytes, foreign) => {
  if (bytes[0] === 0xff)
    return { args: __sc_decode(bytes), received: [] };
  const revived = __stubRevive(__sc_decode(bytes.subarray(1), true), foreign);
  return { args: revived.value, received: revived.handles };
};
// The caller half: decode a reply, rebuilding stubs and rethrowing
// callee exceptions as real Errors with the callee's own
// properties, `.remote`, and a local (caller-side) stack.
// A plain object or array result is disposable, as every RPC result is in
// workerd, with nothing to release. One function and one descriptor serve every
// result, so a call allocates neither.
const __noDispose = () => {};
const __noDisposeProperty = { configurable: true, value: __noDispose };
const __markPlainDisposable = (value) => {
  if (value !== null && typeof value === "object" && !__weakHas(__stubMeta, value)) {
    const proto = Object.getPrototypeOf(value);
    if (proto === Object.prototype || proto === Array.prototype ||
        proto === null) {
      Object.defineProperty(value, Symbol.dispose, __noDisposeProperty);
    }
  }
  return value;
};
const __rpcDes = (bytes, foreign) => {
  if (bytes[0] === 0xff) return __markPlainDisposable(__sc_decode(bytes));
  if (bytes[0] === 1 || bytes[0] === 2) {
    const { value, handles, disposers } =
      __stubRevive(__sc_decode(bytes.subarray(1), true), foreign);
    if (handles.length === 0 && disposers.length === 0) {
      __markPlainDisposable(value);
    } else if (value !== null && typeof value === "object" &&
        !__weakHas(__stubMeta, value)) {
      Object.defineProperty(value, Symbol.dispose, {
        configurable: true,
        value: () => {
          for (const handle of handles) __disposeStub(handle);
          for (const entry of disposers) {
            __mapDelete(__stubEntries, entry.id);
            Promise.resolve().then(() => entry.target());
          }
        },
      });
    }
    return value;
  }
  const [error, props] = __sc_decode(bytes.subarray(1));
  if (error instanceof Error) {
    Object.assign(error, props);
    error.remote = true;
    const local = new Error().stack;
    error.stack = error.name + ": " + error.message +
      local.slice(local.indexOf("\n"));
  }
  throw error;
};
// Deprecated Fetcher `get()`/`put()`/`delete()` HTTP helpers, kept by
// the fetcher_has_get_put_delete compat flag (Workerd http.c++):
// shortcuts for fetch() with the corresponding method.
const __fetcherStatus = (res, method) => {
  if (res.status >= 200 && res.status < 300) return;
  throw new Error("HTTP " + method + " request failed: " + res.status +
    " " + (res.statusText || __STATUS_TEXT[res.status] || ""));
};
const __fetcherHelper = (fetch, prop) => {
  if (prop === "get") return async (url, type) => {
    const res = await fetch(url, { method: "GET" });
    if (res.status === 404 || res.status === 410) return null;
    __fetcherStatus(res, "GET");
    if (type === "stream")
      return res.body ?? new ReadableStream({ start(c) { c.close(); } });
    if (type === "arrayBuffer") return res.arrayBuffer();
    if (type === "json") return res.json();
    return res.text();
  };
  if (prop === "put") return async (url, body, options) => {
    const { expiration, expirationTtl } = options ?? {};
    if (expiration !== undefined || expirationTtl !== undefined) {
      const url_ = new URL(url);
      if (expiration !== undefined)
        url_.searchParams.append("expiration", expiration);
      if (expirationTtl !== undefined)
        url_.searchParams.append("expiration_ttl", expirationTtl);
      url = url_.toString();
    }
    __fetcherStatus(await fetch(url, { method: "PUT", body }), "PUT");
  };
  return async (url) => {
    __fetcherStatus(await fetch(url, { method: "DELETE" }), "DELETE");
  };
};
function makeNamespace(className) {
  const namespaceKey = __cell.namespaceKeys[className];
  if (typeof namespaceKey !== "string")
    throw new Error("no Durable Object namespace key for " + className);
  return new DurableObjectNamespace(className, namespaceKey);
}
// A named class: SDKs sniff bindings by constructor name (workers-rs
// EnvBinding requires `constructor.name === "DurableObjectNamespace"`).
class DurableObjectNamespace {
  constructor(className, namespaceKey) {
    Object.defineProperty(this, "_className", { value: className });
    Object.defineProperty(this, "_namespaceKey", { value: namespaceKey });
  }
  idFromName(name) {
    name = String(name);
    return new DurableObjectId(
      this._className, __do_id(this._namespaceKey, "name", name), name,
    );
  }
  idFromString(value) {
    return new DurableObjectId(
      this._className, __do_id(this._namespaceKey, "validate", String(value)),
    );
  }
  newUniqueId(options = {}) {
    const jurisdiction = options == null ? undefined : options.jurisdiction;
    if (jurisdiction != null)
      throw new Error("Jurisdiction restrictions are not implemented");
    return new DurableObjectId(
      this._className, __do_id(this._namespaceKey, "unique", ""),
    );
  }
  jurisdiction(value) {
    if (value == null) return this;
    throw new Error("Jurisdiction restrictions are not implemented");
  }
  getByName(name, options) {
    return this.get(this.idFromName(name), options);
  }
  get(id) {
    const className = this._className;
    if (!(id instanceof DurableObjectId) || id._className !== className)
      throw new TypeError("Durable Object ID is not valid for this namespace");
    const scope = id._scope();
    // Emulate production: the actor recovers its name only when it is
    // <= 1024 UTF-8 bytes; longer names are dropped so ctx.id.name is
    // undefined. The full name still seeds the routing hash, so
    // dispatch is unchanged. Short names skip the byte count (< 256
    // chars is always <= 1020 bytes) to keep the hot path alloc-free.
    const nm = id.name;
    const dispatchName = nm === undefined ? undefined
      : nm.length < 256 || new TextEncoder().encode(nm).length <= 1024
        ? nm : undefined;
    if (dispatchName !== undefined) __cell.idNames[scope] = dispatchName;
    // Fetch and native RPC use the same host routing/activation seam.
    // Never expose `.then`: a DO stub is not itself a promise.
    const target = { id, name: dispatchName };
    const abortMarker = "__CELLD_ACTOR_ABORT__:";
    const processExitMarker = "__CELLD_PROCESS_EXIT__:";
    let brokenReason = null;
    const invoke = async (operation) => {
      if (brokenReason !== null) throw new Error(brokenReason);
      try {
        return await operation();
      } catch (error) {
        const routingError = __durableObjectRoutingError(error);
        if (routingError !== null) throw routingError;
        const message = String(error && error.message || error);
        const marker = [abortMarker, processExitMarker]
          .find((candidate) => message.includes(candidate));
        if (!marker) throw error;
        brokenReason = message.slice(message.indexOf(marker) + marker.length);
        throw new Error(brokenReason);
      }
    };
    const doFetch = (input, init) => __fetcherFetch(input, init, async (req) => {
        const signal = req._signalForSubrequests;
        if (signal?.aborted) throw signal.reason;
        // A body already backed by a host stream forwards to the cell as its
        // stream id, so a proxied upload to a cell on this node costs a chunk
        // rather than the whole body (#156). The host keeps it a stream for a
        // local cell and collects it only to sign a cross-node frame. A held
        // body -- or a stream with no host id -- crosses as its bytes.
        const bodyStreamId =
          req._bodyBytes === null ? __hostStreamId(req.body) : undefined;
        const body_ = bodyStreamId !== undefined
          ? new Uint8Array()
          : req._bodyBytes === null
            ? await req._consume()
            : req._bodyBytes;
        if (bodyStreamId !== undefined) {
          // The cell reads this upload through the same host stream id, so the
          // Worker's wrapper must not also read it: lock it (a late read throws
          // instead of racing the cell over one host stream) and mark it used,
          // which is what awaiting the old _consume() did and what workerd
          // reports as request.bodyUsed after the forward.
          req.bodyUsed = true;
          req.body.getReader();
        }
        // Forward the request's headers to the cell as JSON. When they were
        // never materialized -- a Worker that only routes to a cell reads
        // none -- pass the raw header string straight through, so the whole
        // dispatch never builds a Headers object on either side.
        //
        // Both branches now carry the same shape. The raw string is the
        // wire list the host handed in, so the materialized branch must send
        // the header list too, not the iterator; see the note on the
        // outbound `fetch`. Reading `.headers` on a forwarded request used
        // to change what the cell received.
        const headersJson = req._headersJson !== undefined
          ? req._headersJson
          : JSON.stringify(req.headers.__celldHeaderList);
        const r = JSON.parse(await invoke(() => {
          if (!signal) return __do_call(
            scope, dispatchName ?? null, req.url, req.method, body_,
            headersJson, bodyStreamId,
          );
          return __awaitCancellableDoCall(
            __do_call_cancellable(
              scope, dispatchName ?? null, req.url, req.method, body_,
              headersJson, bodyStreamId,
            ),
            signal,
          );
        }));
        const body = __answerBody(r);
        // An upgrade the cell answered with. The pair straddles two isolates,
        // so the client end cannot be the peer object itself -- it is a new
        // socket the host joins to the cell's on `accept()`. A caller that
        // returns this response instead of accepting keeps the direct route
        // `__wsTarget` already describes, and binds nothing.
        return new __Response(body, __trusted({
          status: r.status,
          headers: r.headers,
          __wsTarget: r.wsTarget,
          webSocket: r.status === 101 && r.wsTarget
            ? new WebSocket(undefined, [], r.wsTarget)
            : undefined,
        }));
    });
    const stub = new Proxy(target, { get: (_target, prop) => {
      if (prop === "then") return undefined;
      if (__primReflectHas(_target, prop)) return __primReflectGet(_target, prop);
      if (prop === "fetch") return doFetch;
      if (typeof prop !== "string") return undefined;
      if (__cell.compat.fetcherGetPutDelete &&
          (prop === "get" || prop === "put" || prop === "delete"))
        return __fetcherHelper(doFetch, prop);
      // Every cell RPC goes out through the host, whichever node owns the
      // target. Same-process dispatch re-enters this isolate, where the
      // abort and exit markers revive; bytes that land elsewhere revive as
      // loud foreign stubs.
      return async (...args) => invoke(
        async () => __rpcDes(await __rpc_call(
          scope, dispatchName ?? null, prop, __rpcOut(args, true),
        )),
      );
    }});
    __weakSet(__doStubMeta, stub, id);
    return stub;
  }
}
const __attachResponseRequestCancellation = (
  response,
  requestController,
  wrapBody,
) => {
  if (!(response instanceof __Response) ||
      response._bodyBytes !== null ||
      response.body === null) {
    return;
  }
  const requestControllers = Array.isArray(
    response.__celldRequestControllers,
  )
    ? response.__celldRequestControllers
    : [requestController];
  if (requestControllers !== response.__celldRequestControllers) {
    Object.defineProperty(response, "__celldRequestControllers", {
      value: requestControllers,
    });
  } else {
    requestControllers.push(requestController);
  }
  if (!wrapBody || response.__celldCancellationWrapped) return;
  const reader = response.body.getReader();
  response.body = new ReadableStream({
    async pull(controller) {
      const result = await reader.read();
      if (result.done) controller.close();
      else controller.enqueue(result.value);
    },
    async cancel() {
      const reason = new Error("The client has disconnected");
      for (const controller of requestControllers) {
        if (!controller.signal.aborted) controller.abort(reason);
      }
      try {
        await reader.cancel(reason);
      } catch {}
    },
  }, { highWaterMark: 0 });
  Object.defineProperty(response, "__celldCancellationWrapped", {
    value: true,
  });
};
// called on the owner node by the /__do/<scope> endpoint: run one object.
// Returns the Response; Rust's read_response unwraps it (don't double-wrap).
// A top-level (non-actor) request whose signal can be aborted by id, so a
// disconnected HTTP or service-binding caller reaches the target's
// `request.signal`.
// A large body, or a body of unknown length, arrives as a stream id and
// not as bytes. The handler then pulls the body off the socket as it
// reads, so the whole body is never resident. `request.body` is a stream
// in both cases.
__celld.__makeIncomingRequest = (
  url, method, body, headersJson, streamId,
) => __makeRequest(
  url, method,
  streamId === undefined ? body : __statedLengthStream(streamId, headersJson),
  headersJson, undefined, true);
// Requests the host authenticated as the fleet operator's. The host says so
// as a typed argument of the dispatch, never as a header or a property of the
// request, so nothing a Worker sends can put a request in this set.
const __operatorRequests = new WeakSet();
const __dispatchTo = __celld.__dispatchTo = async (
  scope, url, method, body, headersJson, requestId = null, bodyStreamId = null,
  operatorIngress = false,
) => {
  // A routed body that must not be collected crosses as a host stream id; the
  // handler here reads it in parts. A held body arrives as its bytes.
  if (bodyStreamId !== null)
    body = __statedLengthStream(bodyStreamId, headersJson);
  // Request already allocates a default controller for an absent signal.
  // Retain that same allocation so a streamed response can report reader
  // cancellation after the handler has returned.
  const requestController = new AbortController();
  if (requestId !== null)
    __mapSet(__incomingRequestSignals, 
      String(requestId), requestController.signal);
  const actorEvent = __beginActorEvent(scope);
  try {
    const dispatch = (async () => {
      const inst = await _readyInstance(scope);
      return await __ctxRun(undefined, () => {
        __giveOwner(__weakGet(__stateCells, inst.__celldState));
        const incoming = __makeRequest(
          url,
          method,
          body,
          headersJson,
          requestController.signal,
          true,
        );
        if (operatorIngress === true) __wsetAdd(__operatorRequests, incoming);
        return inst.fetch(incoming);
      });
    })();
    // The caller's abandonment reaches the target through
    // __do_call_cancel/__abortIncomingRequest, which aborts the fresh incoming
    // signal made above; the host dispatcher passes no caller signal here.
    const response = await dispatch;
    // Not wrapped: the host holds this response and gates it, and the caller
    // that would cancel the body reaches it through the routed channel's own
    // controller rather than this one.
    __attachResponseRequestCancellation(response, requestController, false);
    if (response instanceof __Response && response.status === 101 &&
        response.webSocket && !response.webSocket._target) {
      const socket = response.webSocket._peer;
      if (!socket && response.webSocket._outbound) {
        // A socket this object opened with `fetch()` is a connection of its
        // own, not one end of a pair, and nothing carries a client to it:
        // the caller would get a 101 with no socket and the upstream would
        // stay open.
        __ws_close(response.webSocket._id, 1001, "response without a connected socket");
        throw new TypeError(
          "A WebSocket opened with fetch() in a Durable Object cannot be returned in a response");
      }
      const target = { id: response.webSocket._id, scope };
      response.webSocket._target = target;
      if (socket) {
        socket._target = target;
        if (!socket._hibernatable)
          __ws_accept_regular(socket._id, scope);
        __mapSet(__sockets, socket._id, socket);
        socket._flushPending();
      }
    }
    return response;
  } finally {
    if (requestId !== null)
      __mapDelete(__incomingRequestSignals, String(requestId));
    __endActorEvent(actorEvent);
  }
};
const __rpcTargetMethod = async (scope, method) => {
  const allowed = __mapGet(__runtimeRpcMethods, scope.split(":")[0]);
  if (allowed !== undefined && !__setHas(allowed, method))
    throw new TypeError(method + " is not a function");
  const inst = await _readyInstance(scope);
  if (!inst.__celldState._rpcOk)
    throw new TypeError(
      "The receiving Durable Object does not support RPC, because " +
      "its class was not declared with `extends DurableObject`. In " +
      "order to enable RPC, make sure your class extends the " +
      "special class `DurableObject`, which can be imported from " +
      "the module \"cloudflare:workers\".");
  const fn = inst[method];
  if (typeof fn !== "function")
    throw new TypeError(method + " is not a function");
  // An object, not an array: destructuring one asks the array iterator, which
  // a script can replace, and is handed the instance.
  return { inst, fn };
};
// The byte path always lifts stub-able values into the reply: the
// markers carry the isolate token, so they revive only back in this
// isolate (same-process routed dispatch re-enters it) and fail loudly
// on use anywhere else. Callee exceptions cross in
// the error envelope on every flavor.
__celld.__dispatchRpc = async (scope, method, args) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    // A string is the legacy JSON flavor; bytes are V8 structured clone.
    // Answer in kind.
    if (typeof args === "string") {
      const target = await __rpcTargetMethod(scope, method);
      const result = await __primReflectApply(
        target.fn, target.inst, JSON.parse(args));
      return JSON.stringify(result) ?? "null";
    }
    return await __ctxRun(undefined, () => (async () => {
      const decoded = __rpcDesArgs(args);
      try {
        return await __rpcRun(async () => {
          // A broken actor (JS-flavored ctx.abort) rejects every
          // later call with the reason. One gated field read.
          if (__mapSize(__brokenActors) !== 0) {
            const broken = __mapGet(__brokenActors, scope);
            if (broken !== undefined) throw broken;
          }
          const target = await __rpcTargetMethod(scope, method);
          return __primReflectApply(target.fn, target.inst, decoded.args);
        }, true);
      } finally {
        for (let i = 0; i < decoded.received.length; i++) __disposeStub(decoded.received[i]);
      }
    })());
  } finally {
    __endActorEvent(actorEvent);
  }
};
const __entrypointClass = (name) => {
  const cls = __cell.entrypoints[name];
  if (typeof cls !== "function") {
    // Workerd getExportedHandler(): distinguish a Durable Object class
    // misused as a stateless entrypoint from a name that resolves to
    // nothing. Error path only; both lookups are O(1).
    if (__cell.classes[name] !== undefined || __cell.doExports[name])
      throw new TypeError(
        `The entrypoint name ${name} refers to a Durable Object ` +
        "class, but the incoming request is trying to invoke it as " +
        "a stateless worker.");
    throw new TypeError(
      `The entrypoint name ${name} was not found in this worker. ` +
      "Ensure the worker exports an entrypoint with that name.");
  }
  return cls;
};
// End the construction event immediately: ctx.waitUntil registers into
// whichever event is current at call time, so leaving this event on the
// stack would swallow every later registration in the isolate. The drain that
// the event yields moves to the enclosing event, because a ctx.waitUntil()
// call inside a constructor is otherwise fire-and-forget: the RPC reply can
// answer and the request context can tear down before that work runs.
// __wait_until drops the drain when no event encloses this one, which is the
// isolate-startup case and matches the older behavior.
const __constructEntrypoint = (cls, props) => {
  const ctx = __beginEvent(props);
  try {
    return new cls(ctx, __cell.env);
  } finally {
    const drain = __endEvent();
    if (drain !== null) __wait_until(drain);
  }
};
// A stateless Worker invocation owns one class instance and its constructor
// context. Reusing either across invocations leaks class fields and request
// authority, while constructing more than once inside one invocation splits
// work that Cloudflare delivers to one receiver.
const __newEntrypointInstance = (name, props) =>
  __constructEntrypoint(__entrypointClass(name), props);
// `env.NAME.fetch()` where NAME is bound with `entrypoint = "..."` goes
// to that class's fetch, not the module's default export. A plain
// object export (Workerd's non-class entrypoint) dispatches its
// handler functions as fn(arg, env, ctx).
// A missing fetch reports workerd's own text, the same one the loader
// installs for a Worker with no default export, so the two paths agree.
const __noHandler = (name, method) => {
  const error = method === "fetch" && name === "default"
    ? new Error("Handler does not export a fetch() function.")
    : new TypeError(
      `Entrypoint ${JSON.stringify(name)} has no ${method} handler`);
  return error;
};

const __dispatchEntrypointMethod = async (name, method, arg, props) => {
  const handler = __cell.objectEntrypoints[name];
  if (handler !== undefined) {
    if (typeof handler[method] !== "function")
      throw __noHandler(name, method);
    const ctx = __beginEvent(props);
    try {
      return await __ctxRun(undefined,
        () => handler[method](arg, __cell.env, ctx));
    } finally {
      __endEvent();
    }
  }
  // A class entrypoint's methods get env and ctx from its constructor,
  // not as arguments.
  const inst = __newEntrypointInstance(name, props);
  if (typeof inst[method] !== "function")
    throw __noHandler(name, method);
  return await __ctxRun(undefined, () => inst[method](arg));
};
// Invoke a handler inside the event frame that the host already opened. A
// Queue dispatch uses this form because its host driver must receive and keep
// driving the handler's waitUntil aggregate after the settlement is returned.
const __dispatchEntrypointMethodInCurrentEvent = async (name, method, arg, own) => {
  // `own.error` is the missing-handler error of this lookup, so a caller can
  // tell it from one a nested call threw.
  const missing = () => {
    const error = __noHandler(name, method);
    if (own !== undefined) own.error = error;
    return error;
  };
  const handler = __cell.objectEntrypoints[name];
  if (handler !== undefined) {
    if (typeof handler[method] !== "function")
      throw missing();
    return await __ctxRun(undefined,
      () => handler[method](arg, __cell.env, __entrypointContext()));
  }
  const inst = __newEntrypointInstance(name, undefined);
  if (typeof inst[method] !== "function")
    throw missing();
  return await __ctxRun(undefined, () => inst[method](arg));
};
const __dispatchEntrypointFetch = __celld.__dispatchEntrypointFetch =
  (name, request, propsSc = null) =>
  __dispatchEntrypointMethod(
    name, "fetch", request,
    propsSc === null || propsSc.length === 0
      ? undefined : __sc_decode(propsSc));
__celld.__dispatchEntrypointScheduled = (name, ctrl) =>
  __dispatchEntrypointMethod(name, "scheduled", ctrl);
// A queue batch owns mutable settlement state only while its handler runs.
// Keeping a batch alive after dispatch must not keep authority to settle its
// lease, because that lease can have expired and been handed out again.
__celld.__dispatchEntrypointQueue = async (name, incoming) => {
  let active = true;
  let ackAll = false;
  const explicitAcks = new Set();
  const retries = new Map();
  const retryBatch = { retry: false, delaySeconds: undefined };
  const checkActive = () => {
    if (!active)
      throw new Error("Queue event methods cannot be called after the handler returns.");
  };
  const retryDelay = (options) => {
    const value = options?.delaySeconds;
    if (value === undefined) return undefined;
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff)
      throw new TypeError("delaySeconds must be a 32-bit integer");
    return value;
  };
  const decode = (message) => {
    switch (message.contentType) {
      case "text": return new TextDecoder().decode(message.body);
      case "bytes": return message.body;
      case "json": return JSON.parse(new TextDecoder().decode(message.body));
      case "v8": return __sc_decode(message.body);
      default: throw new TypeError(`Unknown queue content type: ${message.contentType}`);
    }
  };
  const messages = incoming.messages.map((message) => ({
    id: message.id,
    timestamp: new Date(message.timestamp),
    body: decode(message),
    attempts: message.attempts,
    ack() {
      checkActive();
      if (ackAll || retryBatch.retry || retries.has(message.id)) return;
      explicitAcks.add(message.id);
    },
    retry(options) {
      checkActive();
      if (ackAll || explicitAcks.has(message.id)) return;
      const delaySeconds = retryDelay(options);
      if (delaySeconds !== undefined || !retries.has(message.id))
        retries.set(message.id, delaySeconds);
    },
  }));
  const oldest = incoming.metrics.oldestMessageTimestamp;
  const batch = {
    queue: incoming.queue,
    messages,
    metadata: {
      metrics: {
        backlogCount: incoming.metrics.backlogCount,
        backlogBytes: incoming.metrics.backlogBytes,
        oldestMessageTimestamp: oldest === undefined ? undefined : new Date(oldest),
      },
    },
    ackAll() {
      checkActive();
      if (!retryBatch.retry) ackAll = true;
    },
    retryAll(options) {
      checkActive();
      if (ackAll) return;
      retryBatch.retry = true;
      const delaySeconds = retryDelay(options);
      if (delaySeconds !== undefined) retryBatch.delaySeconds = delaySeconds;
    },
  };
  let outcome = "ok";
  let errorText;
  try {
    await __dispatchEntrypointMethodInCurrentEvent(name, "queue", batch);
  } catch (error) {
    // A handler exception retries the batch but keeps explicit acks that the
    // handler made before it threw. The caller needs both facts together.
    outcome = "exception";
    try {
      errorText = String(error);
    } catch {
      errorText = "queue handler rejected";
    }
  } finally {
    active = false;
  }
  return {
    outcome,
    error: errorText,
    ackAll,
    retryBatch,
    explicitAcks: [...explicitAcks],
    retryMessages: [...retries].map(([msgId, delaySeconds]) => ({
      msgId,
      delaySeconds,
    })),
  };
};
// A trace item's request is redacted, as Cloudflare's is. When the host
// redacted something it sent the raw `headers` and `url` as `unredacted`, which
// becomes the request that `getUnredacted()` returns.
const __tailItems = (items) => {
  for (const item of items) {
    const request = item.event?.request;
    if (request === undefined) continue;
    const raw = request.unredacted;
    delete request.unredacted;
    const open = raw === undefined ? request : { ...request, ...raw };
    for (const view of new Set([request, open]))
      Object.defineProperty(view, "getUnredacted", { value: () => open });
  }
  return items;
};
// A batch of trace items, as the JSON the host built, goes to `tail()` inside
// the event the host opened, like a queue batch. Nobody reads the error of a
// `tail()` that throws, so it is logged in this Worker's own console. The
// answer is one byte: 1 when `tail()` returned, 0 when it threw.
__celld.__dispatchEntrypointTail = async (name, json) => {
  try {
    await __dispatchEntrypointMethodInCurrentEvent(
      name, "tail", __tailItems(JSON.parse(json)));
    return new Uint8Array([1]);
  } catch (error) {
    __log("error", `Uncaught exception in tail(): ${error?.stack ?? error}`);
    return new Uint8Array([0]);
  }
};
// An inbound message for the `email()` handler. The answer is the outcome as
// JSON bytes: the handler's own `setReject()` is a permanent refusal, an
// exception is a temporary one, and a Worker without the handler says so.
__celld.__dispatchEntrypointEmail = async (name, metaJson, raw) => {
  const answer = (value) => new TextEncoder().encode(JSON.stringify(value));
  try {
    if (__cell.objectEntrypoints[name] === undefined) __entrypointClass(name);
  } catch {
    return answer({ outcome: "no_handler" });
  }
  const inbound = __celld.__makeInboundEmail(JSON.parse(metaJson), raw);
  const own = {};
  try {
    await __dispatchEntrypointMethodInCurrentEvent(name, "email", inbound.message, own);
  } catch (error) {
    // The handler is looked up on the constructed instance, like any other
    // entrypoint method, so one a constructor or a field assigns counts. Only
    // this lookup may answer 501: a missing handler that a call the handler
    // made reports is the handler's own failure.
    if (own.error !== undefined && error === own.error)
      return answer({ outcome: "no_handler" });
    let text;
    try {
      text = String(error);
    } catch {
      text = "email handler rejected";
    }
    return answer({ outcome: "exception", error: text });
  } finally {
    inbound.end();
  }
  const reason = inbound.rejection();
  return reason === null ? answer({ outcome: "accepted" }) : answer({ outcome: "rejected", reason });
};
// Workerd's simple-handler RPC rules (worker-rpc.c++): a non-class
// handler method is called as fn(arg, env, ctx), the client must send
// exactly one argument, and the handler must not declare more than
// (arg, env, ctx). The messages are Workerd's, verbatim.
const __callObjectEntrypoint = (handler, method, args, props) => {
  const fn = handler[method];
  if (typeof fn !== "function")
    throw new TypeError(
      'The RPC receiver does not implement the method "' + method +
      '".');
  if (fn.length > 3)
    throw new TypeError(
      'Cannot call handler function "' + method + '" over RPC ' +
      "because it has the wrong number of arguments. A simple " +
      "function handler can only be called over RPC if it has " +
      "exactly the arguments (arg, env, ctx), where only the first " +
      "argument comes from the client. To support multi-argument " +
      "RPC functions, use class-based syntax (extending " +
      "WorkerEntrypoint) instead.");
  if (args.length !== 1)
    throw new TypeError(
      'Attempted to call RPC function "' + method + '" with the ' +
      "wrong number of arguments. When calling a top-level handler " +
      "function that is not declared as part of a class, you must " +
      "always send exactly one argument. In order to support " +
      "variable numbers of arguments, the server must use " +
      "class-based syntax (extending WorkerEntrypoint) instead.");
  return fn.call(handler, args[0], __cell.env, __entrypointContext(props));
};
let __nextPendingEventId = 1;
const __pendingEvents = new Map();
const __pendingEventError = () => new Error(
  "The Workers runtime canceled this request because it detected that " +
  "your Worker's code had hung and would never generate a response. " +
  "Refer to: https://developers.cloudflare.com/workers/observability/errors/");
// The host calls this only when the request has no native operation that can
// resume JavaScript. Reject the entrypoint call itself, so its caller can
// catch the cancellation and continue the enclosing event.
__celld.__cancelPendingEvents = (ids) => {
  for (const id of ids) __mapGet(__pendingEvents, id)?.(__pendingEventError());
};
// One entrypoint op (a call, or a property GET when argsSc is
// null), inside a fresh request context -- the callee owns stubs
// revived from its params, and stubs it mints belong to it.
// `props` is the caller's per-stub props (Workerd's
// getEntrypoint(name, { props })); undefined leaves the entrypoint's
// default empty props.
const __entrypointOp = (name, path, argsSc, local, makeInst, props) => {
  const id = __nextCtxId++;
  return __ctxRun(id, () => {
  const pendingId = __nextPendingEventId++;
  let cancel;
  const cancellation = new Promise((_, reject) => { cancel = reject; });
  __mapSet(__pendingEvents, pendingId, cancel);
  __pending_event_begin(pendingId);
  const running = (async () => {
  const decoded = argsSc === null ? null : __rpcDesArgs(argsSc, !local);
  let drain = null;
  try {
    const reply = await __rpcRun(async () => {
      // The handler's synchronous part runs inside its own event so
      // ctx.waitUntil and the imported waitUntil have a target. The
      // event pops before the first await -- the event stack is
      // strictly LIFO and an event held across an await would be
      // popped by whichever event settles next -- and its registered
      // work drains before a plain reply (below).
      __beginEvent();
      let result;
      try {
        const handler = __cell.objectEntrypoints[name];
        if (handler !== undefined && makeInst === undefined) {
          // Simple-handler entrypoints expose single-method calls
          // only; property GETs and deeper paths are refused.
          if (argsSc === null || path.length !== 1)
            throw __rpcNoSuchMethod(path[0]);
          result = __callObjectEntrypoint(
            handler, path[0], decoded.args, props);
        } else {
          // A loopback stub with props retains one instance for that RPC
          // session. Each ordinary top-level operation constructs once here,
          // so neither its fields nor its constructor context reach the next
          // invocation.
          const inst = makeInst !== undefined ? makeInst()
            : __newEntrypointInstance(name, props);
          result = __rpcWalk(inst, path,
            decoded === null ? null : decoded.args, true);
        }
      } finally {
        drain = __endEvent();
      }
      return await result;
    }, local);
    // Registered work drains before a plain reply. A
    // capability-bearing reply (tag 1) must not wait: a returned
    // stream's chunks may be produced by that very work, which
    // cannot finish until the caller pulls (returnReadableStream's
    // waitUntil writer would deadlock behind its own reply).
    if (reply[0] !== 1 && drain !== null) await drain;
    // ctx.abort() during the call supersedes its result; the raw
    // reason rejects the caller (same isolate -- identity holds).
    if (__mapSize(__abortedCtxs) !== 0) {
      const reason = __mapGet(__abortedCtxs, id);
      if (reason !== undefined) throw reason;
    }
    // A reply that exports no stubs (tag 0xff plain, tag 0 error)
    // leaves nothing rooting this context: tear it down now, so a
    // dup() the callee leaked reaches its disposal callback
    // promptly (Workerd tears the IoContext down at call end
    // unless returned capabilities hold it open).
    if (reply[0] !== 1) __ctxEnd(id);
    return reply;
  } finally {
    if (decoded !== null)
      for (let i = 0; i < decoded.received.length; i++) __disposeStub(decoded.received[i]);
  }
  })();
  return Promise.race([running, cancellation]).finally(() => {
    __mapDelete(__pendingEvents, pendingId);
    __pending_event_end(pendingId);
  });
  });
};
// Cross-isolate service callers pass a complete property path. Older host
// callers can still pass one method name, which becomes a one-part path.
// `propsSc` carries getEntrypoint(name, {props}) as structured-clone bytes,
// the same encoding as `argsSc`. It is empty when the caller sent no props,
// which no encoded value can be, so an empty buffer is an unambiguous absent.
__celld.__dispatchEntrypointRpc =
  (name, path, argsSc, local = false, propsSc = null) => __entrypointOp(
    name, typeof path === "string" ? [path] : path, argsSc, local,
    undefined,
    propsSc === null || propsSc.length === 0
      ? undefined : __sc_decode(propsSc));
// A close from Worker code may carry any code RFC 6455 lets an endpoint send:
// 1000-1003, 1007-1014 and 3000-4999. 1004 is reserved and 1005, 1006 and 1015
// only report a state locally. The reason is at most 123 bytes of UTF-8 (the
// frame body holds 125, two of them the code), so a multibyte reason can
// exceed the cap at well under 123 characters.
const __wsCheckClose = (code, reason) => {
  const wanted = Number(code);
  if (!Number.isInteger(wanted) ||
      !((wanted >= 1000 && wanted <= 1003) ||
        (wanted >= 1007 && wanted <= 1014) ||
        (wanted >= 3000 && wanted <= 4999))) {
    throw new DOMException(
      `WebSocket close code ${code} is not permitted`,
      "InvalidAccessError");
  }
  const text = String(reason);
  if (new TextEncoder().encode(text).length > 123) {
    throw new DOMException(
      "WebSocket close reason must not exceed 123 bytes",
      "SyntaxError");
  }
  // Callers send what was checked, so a code given as "1008" goes out as 1008.
  return [wanted, text];
};
// WebSocket: the host holds the socket; these deliver events into the DO.
// `ws` is a lightweight stub whose send/close route back to the host task
// by wsId -- so the isolate can be hibernated between messages.
const __wsStub = __celld.__wsStub = (wsId) => ({
  _hibernatable: true,
  send: (data) => {
    if (data instanceof ArrayBuffer)
      __ws_send_binary(wsId, new Uint8Array(data));
    else if (ArrayBuffer.isView(data))
      __ws_send_binary(wsId,
        new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
    else
      __ws_send(wsId, String(data));
  },
  close: (code = 1000, reason = "") => {
    [code, reason] = __wsCheckClose(code, reason);
    __ws_close(wsId, code, reason);
  },
});
// An exception a socket's listener throws is reported as a console error with
// its stack, and the socket stays open: failing the event would drop the frames
// the other listeners sent and close the socket.
//
// Reporting never throws: a value whose formatting throws must not stop the
// other listeners or replace the exception a handler rethrows.
//
// It writes through the host log directly, so a Worker that replaces
// `console.error` cannot hide it, and the text is capped, so a handler that
// throws a huge value on every frame cannot flood the node's log.
const __HANDLER_ERROR_MAX = 8192;
const __reportHandlerError = (what, error) => {
  let text;
  try {
    text = error instanceof Error
      ? (error.stack || `${error.name}: ${error.message}`)
      : String(error);
  } catch {
    text = "(the value could not be printed)";
  }
  if (text.length > __HANDLER_ERROR_MAX)
    text = `${text.slice(0, __HANDLER_ERROR_MAX)}... (truncated)`;
  try {
    __log("error", `Uncaught exception in ${what}: ${text}`);
  } catch {}
};
// Ends the current event's span as an error without failing the event, but
// only for a frame the host delivered (a message, close or error): a listener
// that throws while a fetch awaits an outbound socket's `open` must not turn
// the fetch's span into an error. The text is built apart from the mark, so a
// value whose formatting throws still marks the span.
const __markSpanError = (what, error) => {
  if (!__currentActorEvent()?.frame) return;
  let text;
  try {
    text = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
  } catch {
    text = "(the value could not be printed)";
  }
  try {
    __mark_span_error(`Uncaught exception in ${what}: ${text}`);
  } catch {}
};
// The hook `dispatchEvent` calls when a listener throws. A symbol, so no other
// EventTarget, a Worker's own subclass included, picks it up by accident.
const __listenerFailed = Symbol("listenerFailed");
// Runs a hibernation handler. What it throws is reported with its stack and
// then fails the event as before.
const __runSocketHandler = async (name, handler) => {
  try {
    await handler();
  } catch (error) {
    __reportHandlerError(name, error);
    throw error;
  }
};
__celld.__wsOpen = async (scope, wsId, protocol) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const inst = await _readyInstance(scope);
    await __withOwner(__weakGet(__stateCells, inst.__celldState), async () => {
      const socket = inst.__celldState._socket(wsId);
      if (socket.readyState !== WebSocket.READY_STATE_CONNECTING) return;
      socket.protocol = protocol;
      socket.readyState = WebSocket.READY_STATE_OPEN;
      socket.dispatchEvent(new Event("open"));
    });
  } finally {
    __endActorEvent(actorEvent);
  }
};
__celld.__wsMessage = async (scope, wsId, msg) => {
  const actorEvent = __beginActorEvent(scope);
  actorEvent.frame = true;
  try {
    const inst = await _readyInstance(scope);
    await __withOwner(__weakGet(__stateCells, inst.__celldState), async () => {
      const socket = inst.__celldState._socket(wsId);
      if (!socket._hibernatable && typeof socket._dispatchMessage === "function")
        socket._dispatchMessage(msg);
      else if (typeof inst.webSocketMessage === "function")
        await __runSocketHandler("webSocketMessage",
          () => inst.webSocketMessage(socket, msg));
    });
  } finally {
    __endActorEvent(actorEvent);
  }
};
__celld.__wsBinary = async (scope, wsId, data) => {
  const actorEvent = __beginActorEvent(scope);
  actorEvent.frame = true;
  try {
    const inst = await _readyInstance(scope);
    await __withOwner(__weakGet(__stateCells, inst.__celldState), async () => {
      const socket = inst.__celldState._socket(wsId);
      const bytes = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
      if (!socket._hibernatable && typeof socket._dispatchMessage === "function")
        socket._dispatchMessage(bytes);
      else if (typeof inst.webSocketMessage === "function")
        await __runSocketHandler("webSocketMessage",
          () => inst.webSocketMessage(socket, bytes));
    });
  } finally {
    __endActorEvent(actorEvent);
  }
};
__celld.__wsClosed = async (scope, wsId, code, reason, wasClean) => {
  const actorEvent = __beginActorEvent(scope);
  actorEvent.frame = true;
  try {
    const inst = await _readyInstance(scope);
    await __withOwner(__weakGet(__stateCells, inst.__celldState), async () => {
      const socket = inst.__celldState._socket(wsId);
      if (!socket._hibernatable && typeof socket._dispatchClose === "function")
        socket._dispatchClose(code, reason, wasClean);
      else if (!wasClean && typeof inst.webSocketError === "function")
        // A hibernatable socket reports an abnormal closure through
        // webSocketError, which celld listed as a handler name and never
        // called.
        await __runSocketHandler("webSocketError", () => inst.webSocketError(
          socket,
          new Error(reason ? `WebSocket closed abnormally: ${reason}` : "WebSocket closed abnormally"),
        ));
      else if (typeof inst.webSocketClose === "function")
        await __runSocketHandler("webSocketClose",
          () => inst.webSocketClose(socket, code, reason, wasClean));
    });
  } finally {
    __endActorEvent(actorEvent);
  }
};
// called by celld's scheduler when an alarm is due. Returns a promise.
__celld.__fireAlarm = async (scope, scheduledTime, retryCount) => {
  const actorEvent = __beginActorEvent(scope);
  try {
    const inst = await _readyInstance(scope);
    await __withOwner(__weakGet(__stateCells, inst.__celldState), async () => {
      if (typeof inst.alarm !== "function") return;
      await inst.alarm({ scheduledTime, retryCount, isRetry: retryCount > 0 });
    });
  } finally {
    __endActorEvent(actorEvent);
  }
};
// The reserved cron cell. It is not a user class: celld registers it under
// `.cron` for every deployment that declares `triggers.crons`, and one cell
// per script carries that script's whole schedule. Ownership CAS on that one
// name is what makes a cron trigger fire once per fleet rather than once per
// node -- the same arbiter an alarm already relies on, with nothing added.
//
// The schedule itself is never stored here. `__cell.crons` comes from the
// deployment the cell is running under, so changing a cron expression takes
// effect on the next activation and needs no migration of an armed alarm.
class CelldCronSchedule {
  constructor(state) {
    this._state = state;
    // Failures within one occurrence. Held in memory on purpose: losing the
    // count to an eviction only makes the next retry sooner, and every retry
    // is capped at the next occurrence anyway, so it need not be durable.
    this._retry = 0;
    // What a pending retry owes: the occurrence, the expressions of it that
    // failed, and the deadline the retry was armed for. A retry deadline is a
    // backoff instant and not an occurrence, so nothing about it can be
    // recovered from the deadline itself -- without this record the wake
    // matches no expression, runs nothing, and drops the failed tick in
    // silence. Held in memory beside `_retry` and for the same reason: an
    // eviction costs the retry, never the next occurrence.
    this._owed = null;
  }
  // celld calls this once per node after a deployment loads, because a cron
  // cell has no client to wake it. Arming is idempotent -- the same schedule
  // and the same clock give the same answer -- so it does not matter which
  // node wins the cell.
  async fetch(request) {
    // A deployment that removes `triggers.crons` removes this class, so the
    // alarm it last armed has to go while the cell still runs the old script.
    // The route drops the alarm and any owed retry whatever `__cell.crons`
    // says: both belong to the schedule being removed.
    if (request !== undefined &&
        new URL(request.url).pathname === "/disarm") {
      this._owed = null;
      this._retry = 0;
      await this._state.storage.deleteAlarm();
      return new Response(null, { status: 204 });
    }
    // A pending retry is a deadline this cell already owes, and re-arming
    // would move it to the next occurrence and lose the tick it owes with it.
    if (this._owed !== null) return new Response(null, { status: 204 });
    const armed = await this._state.storage.getAlarm();
    // An alarm already due is a tick that is late, not one that is wrong.
    // Leaving it alone is what makes a fleet that was down fire the missed
    // occurrence once, instead of skipping it by re-arming into the future.
    if (armed === null || armed > Date.now()) await this._arm(null, [], false, armed);
    return new Response(null, { status: 204 });
  }
  async alarm(info) {
    const crons = __cell.crons || [];
    // A retry wake carries the backoff instant as its deadline, so what to run
    // and what time to report both come from the record the failure left. Only
    // a deadline that is not a retry is an occurrence to match against.
    const owed = this._owed !== null && this._owed.armedFor === info.scheduledTime
      ? this._owed
      : null;
    const occurrence = owed === null ? info.scheduledTime : owed.at;
    // One deadline can belong to several expressions, and each is its own
    // invocation with its own controller.cron, as on Cloudflare. A retry
    // repeats only the expressions that failed, because the ones that
    // succeeded already ran for this occurrence.
    const due = owed === null
      ? __cron_plan(crons, info.scheduledTime, Date.now(), 0, false).matching
      : owed.indices;
    const failed = [];
    for (const index of due) {
      let noRetry = false;
      const controller = {
        // The occurrence, never the instant this attempt started, so a late
        // run and a retry both report the minute they were scheduled for.
        scheduledTime: occurrence,
        cron: crons[index],
        noRetry() { noRetry = true; },
      };
      const ctx = __beginEvent();
      try {
        if (typeof __cell.selfScheduled !== "function")
          throw new Error(
            "a cron trigger needs the Worker to export a `scheduled` handler");
        await __cell.selfScheduled(controller, __cell.env, ctx);
      } catch (error) {
        // Swallowed on purpose: this handler owns the re-arm below, so
        // throwing would hand the deadline to the generic alarm retry and
        // lose the next occurrence with it.
        console.error(
          `scheduled handler for cron ${JSON.stringify(crons[index])} failed:`,
          error);
        if (!noRetry) failed.push(index);
      } finally {
        const drain = __endEvent();
        // The alarm turn is the only host owner for this scheduled event.
        // Dropping its drain lets the actor turn end with waitUntil work still
        // pending, so an I/O promise can remain unresolved forever.
        if (drain !== null) await drain;
      }
    }
    await this._arm(occurrence, failed, owed !== null);
  }
  // `occurrence` is the tick just handled, or null when the cell is only
  // arming, `failed` holds the expressions of it still owed, and `retried`
  // says the deadline just handled was a backoff rather than an occurrence.
  async _arm(occurrence, failed, retried, armed = null) {
    const crons = __cell.crons || [];
    // The count is failures within one occurrence, so a fresh occurrence
    // starts at one however the last one ended. Carrying it across would
    // spend `alarm_retry`'s ceiling once and leave every later occurrence
    // with no retry at all, which is a budget for the schedule and not for
    // the tick.
    this._retry = failed.length ? (retried ? this._retry + 1 : 1) : 0;
    // A negative first argument means "arming only, nothing fired".
    const plan = __cron_plan(crons, -1, Date.now(), this._retry, failed.length > 0);
    // The next occurrence beats the backoff whenever it is sooner, and it then
    // cancels the retry rather than queueing behind it, so the record the
    // retry needed goes when the retry does.
    this._owed = plan.armIsRetry
      ? { at: occurrence, indices: failed, armedFor: plan.armAt }
      : null;
    // No expression matches again and nothing is owed: the deployment dropped
    // its crons, so the cell retires rather than waking forever.
    if (plan.armAt === null) await this._state.storage.deleteAlarm();
    // Arming what is armed already would write and publish it again.
    else if (plan.armAt === armed) return;
    else await this._state.storage.setAlarm(plan.armAt);
  }
}
// These tables have no prototype, for the reason the internals object has none:
// they are read and filled while the application's code runs. `env` is the
// application's own object.
const __cell = __celld.__cell = {
  __proto__: null,
  entrypoints: { __proto__: null },
  objectEntrypoints: { __proto__: null },
  doExports: { __proto__: null },
  classes: { __proto__: null, ".cron": CelldCronSchedule },
  crons: [],
  workflows: { __proto__: null },
  containers: { __proto__: null },
  instances: { __proto__: null },
  facetConfigs: { __proto__: null },
  env: {},
  idNames: { __proto__: null },
  namespaceKeys: { __proto__: null },
  node: "",
  deleteAllDeletesAlarm: false,
  // `CELLD_HANDLER_BUDGET_S`, in milliseconds. A workflow turn is one handler.
  handlerBudgetMs: 300000,
  compat: {
    jsRpc: false, fetcherGetPutDelete: false, queueJsonMessages: false,
    cacheOption: false, pipeToBackwardPropagation: false, strictCrypto: true,
    fetchStandardUrl: false, enhancedErrorSerialization: false,
  },
  makeNamespace,
  release: __cellRelease,
};
// A class the runtime supplies. RPC on a stub needs `extends DurableObject`
// or the js_rpc flag; the class is the runtime's own, so grant it here rather
// than make every user set a flag. It is not the application's export, so it
// stays out of ctx.exports.
const __runtimeClasses = new Set();
// The methods a stub may call over RPC on a runtime class that names them.
// A class without an entry keeps every method callable.
const __runtimeRpcMethods = new Map();
// The base class of a runtime cell, standing in for `DurableObject`.
class __RuntimeCellBase {
  constructor(ctx) {
    this.ctx = ctx;
  }
}
const __runtimeClass = (name, cls, rpcMethods) => {
  __cell.classes[name] = cls;
  __cell.doExports[name] = true;
  __setAdd(__runtimeClasses, name);
  if (rpcMethods !== undefined) __mapSet(__runtimeRpcMethods, name, new Set(rpcMethods));
};
// ---- KV ------------------------------------------------------------------
// The namespace cell and the binding's client are `services/kv.js`, which the
// workerd engine runs too; this is the host they run against here.
const {
  KvNamespaceCell: __KvNamespaceCell,
  KvNamespace: __KvNamespace,
  cellSweepBatch: __cellSweepBatch,
} = kvService({
  // RPC on a runtime class is granted by `__runtimeClass` below.
  DurableObject: __RuntimeCellBase,
  limits: () => __cell.kvLimits,
  // Set by the host for the signed operator route alone; see `__operatorRequests`.
  operator: (request) => __wsetHas(__operatorRequests, request),
  // One op for the whole large-value path, following `__d1_run`.
  blob: async (_cell, request, value) => {
    const reply = await __kv_blob(JSON.stringify(request), value);
    return reply instanceof Uint8Array
      ? { found: true, value: reply }
      : JSON.parse(reply);
  },
  // The raw base64 ops accept typed views for this internal wire form; the
  // public atob() and btoa() wrappers keep their standard string-only
  // behaviour.
  btoa: (bytes) => $$btoa(bytes),
  atob: (text) => $$atob(text, true),
});

// What the binding's client calls over RPC; the rest of the cell is the
// operator's, through `fetch`, or the cell's own.
__runtimeClass("__KvNamespace", __KvNamespaceCell, [
  "__kvGet",
  "__kvPut",
  "__kvDelete",
  "__kvList",
]);

const __makeKvNamespace = __celld.__makeKvNamespace = (id, cellName) =>
  new __KvNamespace(() => __cell.makeNamespace("__KvNamespace"), cellName);

// ---- Rate limits ---------------------------------------------------------
// The namespace cell and the binding's client are `services/ratelimit.js`. The
// cell counts in memory, so a call is one RPC to the namespace's owner.
const {
  RateLimitCell: __RateLimitCell,
  Ratelimit: __Ratelimit,
} = ratelimitService({
  DurableObject: __RuntimeCellBase,
  limits: () => __cell.ratelimitLimits,
  now: () => Date.now(),
});

__runtimeClass("__RateLimit", __RateLimitCell, ["__ratelimitHit"]);

__celld.__makeRateLimit = (cellName, limit, period) =>
  new __Ratelimit(() => __cell.makeNamespace("__RateLimit"), cellName, limit, period);

// ---- Queues --------------------------------------------------------------
// A Queue is one runtime-supplied Durable Object. The producer binding writes
// bytes and a content tag through RPC, and the cell owns the durable order,
// deadlines, leases, and alarms. `celld_logic::queue` owns every transition
// that can invalidate a lease or choose a deadline; this code supplies SQL and
// the Cloudflare-compatible presentation.

const __QUEUE_MESSAGES = "__queue_messages";
const __QUEUE_META = "__queue_meta";
const __QUEUE_STATS = "__queue_stats";
const __QUEUE_TRANSFER_RECEIPTS = "__queue_transfer_receipts";
const __queueEncoder = new TextEncoder();

// Independent send() calls share the same economics as sendBatch() without
// changing the public promise boundary. The first call opens a four-millisecond
// owner-local group by default; later cell events append their already-copied
// entries, and park on their own promise. One event commits the bounded group,
// and every response still trails that commit through the ordinary output
// gate. The three caps bound heap retention and keep the persisted transaction
// inside the public sendBatch limits.
const __QUEUE_PRODUCER_GROUP_CALLS = 64;
const __QUEUE_PRODUCER_GROUP_MESSAGES = 100;
const __QUEUE_PRODUCER_GROUP_BYTES = 256_000;

const __queueError = (message) => new Error("QUEUE_ERROR: " + String(message));
// A Queue message id is a UUIDv7 (RFC 9562): 48 bits of enqueue time, a
// 12-bit sequence inside that millisecond, and 62 random bits. It keeps the
// UUID shape a consumer can parse, and it sorts in enqueue order, so the
// UNIQUE index on `id` appends. A random v4 id made every grouped send
// transaction dirty one index leaf per message (about 1.6 WAL frames per
// 64-byte message) and turned every passive checkpoint into a random write
// across the whole backlog, which is what made a deep Queue's checkpoint
// cost grow with its backlog. The sequence never moves backwards inside one
// process, so a clock step only widens the gap between consecutive ids.
let __queueIdMs = 0;
let __queueIdSeq = 0;
function __queueMessageId(now) {
  if (now > __queueIdMs) {
    __queueIdMs = now;
    __queueIdSeq = 0;
  } else {
    __queueIdSeq += 1;
    if (__queueIdSeq > 0xfff) {
      __queueIdMs += 1;
      __queueIdSeq = 0;
    }
  }
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  const ms = __queueIdMs;
  bytes[0] = Math.floor(ms / 0x10000000000) & 0xff;
  bytes[1] = Math.floor(ms / 0x100000000) & 0xff;
  bytes[2] = (ms >>> 24) & 0xff;
  bytes[3] = (ms >>> 16) & 0xff;
  bytes[4] = (ms >>> 8) & 0xff;
  bytes[5] = ms & 0xff;
  bytes[6] = 0x70 | (__queueIdSeq >> 8);
  bytes[7] = __queueIdSeq & 0xff;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  let hex = "";
  for (let i = 0; i < 16; i++) hex += bytes[i].toString(16).padStart(2, "0");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${
    hex.slice(16, 20)
  }-${hex.slice(20)}`;
}
const __queueLimits = () => __cell.queueLimits;
const __queuePolicy = (request) =>
  JSON.parse(__queue_policy(JSON.stringify(request)));

const __queueDelay = (value, fallback = 0) => {
  if (value === undefined || value === null) return fallback;
  const seconds = Number(value);
  if (!Number.isInteger(seconds) || seconds < 0 ||
      seconds > __queueLimits().maxDelaySeconds) {
    throw __queueError(
      `delaySeconds must be an integer from 0 to ${__queueLimits().maxDelaySeconds}`,
    );
  }
  return seconds;
};

const __queueBytes = (value) => {
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value.slice(0));
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(
      value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength),
    );
  }
  throw __queueError("a bytes message must be an ArrayBuffer or a typed array");
};

// Encode before entering the cell. The copy makes `sendBatch()` immune to a
// caller resizing or reusing a backing buffer while the durable write awaits.
const __queueEncode = (body, requestedType) => {
  const contentType = requestedType ??
    (__cell.compat.queueJsonMessages ? "json" : "v8");
  let bytes;
  switch (contentType) {
    case "text":
      bytes = __queueEncoder.encode(String(body));
      break;
    case "bytes":
      bytes = __queueBytes(body);
      break;
    case "json": {
      let json;
      try {
        json = JSON.stringify(body);
      } catch (error) {
        throw __queueError("the JSON message body cannot be serialized", error);
      }
      if (json === undefined) {
        throw __queueError("the JSON message body cannot be undefined");
      }
      bytes = __queueEncoder.encode(json);
      break;
    }
    case "v8":
      try {
        bytes = __sc_encode(body);
      } catch (error) {
        // An object the runtime owns is refused by name, as storage refuses
        // it; anything else the clone cannot take is a queue error.
        if (error instanceof __celld.__primDOMException) throw error;
        throw __queueError("the message body cannot be cloned", error);
      }
      break;
    default:
      throw __queueError(
        `contentType must be "text", "bytes", "json", or "v8", got ${JSON.stringify(contentType)}`,
      );
  }
  if (bytes.byteLength > __queueLimits().maxMessageBytes) {
    throw __queueError(
      `a message is at most ${__queueLimits().maxMessageBytes} bytes, got ${bytes.byteLength}`,
    );
  }
  return { body: bytes, contentType, size: bytes.byteLength };
};

// The cell checks every entry it is handed, whoever built it. The binding
// encodes entries correctly, but whoever holds the queue's stub calls
// `__queueSend` with entries of their own, so a size, a content type or a body
// that came over RPC is never taken on trust: the size is the length of the
// body, the content type is one the queue knows, and the bounds hold.
const __QUEUE_CONTENT_TYPES = new Set(["text", "bytes", "json", "v8"]);

const __queueEntryBody = (body) => {
  if (body instanceof ArrayBuffer) return new Uint8Array(body.slice(0));
  if (ArrayBuffer.isView(body)) {
    return new Uint8Array(
      body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength),
    );
  }
  throw __queueError("a message body must be an ArrayBuffer or a typed array");
};

// An entry as the cell keeps it: the body copied, the size read off the copy.
// `entry.size`, when it is there, must say the same.
const __queueCheckEntry = (entry) => {
  if (entry === null || typeof entry !== "object") {
    throw __queueError("each batch entry needs a body");
  }
  const { contentType } = entry;
  if (typeof contentType !== "string" || !__setHas(__QUEUE_CONTENT_TYPES, contentType)) {
    throw __queueError(
      `contentType must be "text", "bytes", "json", or "v8", got ${JSON.stringify(contentType)}`,
    );
  }
  const body = __queueEntryBody(entry.body);
  const size = body.byteLength;
  if (size > __queueLimits().maxMessageBytes) {
    throw __queueError(
      `a message is at most ${__queueLimits().maxMessageBytes} bytes, got ${size}`,
    );
  }
  if (entry.size !== undefined && entry.size !== size) {
    throw __queueError(
      `a message size must equal its body byte length, got ${entry.size} for ${size} bytes`,
    );
  }
  // The consumer decodes a whole batch before its handler runs, so one body
  // that cannot be decoded would fail every message beside it.
  if (contentType === "v8" || contentType === "json") {
    try {
      if (contentType === "v8") __sc_decode(body);
      else JSON.parse(new TextDecoder().decode(body));
    } catch (error) {
      throw __queueError(`a ${contentType} message body cannot be decoded`, error);
    }
  }
  return { body, contentType, size };
};

// A lease-scoped read must seek, not walk the backlog. The plan is the only
// evidence that says which, and it is cheap to ask for, so a gated test seam
// reads it from the shipped query rather than from a copy that can drift.
const __queueReportLeaseLookupPlan = (sql, query, leaseId) => {
  if (typeof __test_queue_lease_lookup_plan !== "function") return;
  const plan = sql.exec(`EXPLAIN QUERY PLAN ${query}`, leaseId)
    .toArray()
    .map((row) => row.detail)
    .join("; ");
  __test_queue_lease_lookup_plan(plan);
};

const __queueMetricsView = (metrics) => ({
  backlogCount: metrics.backlogCount,
  backlogBytes: metrics.backlogBytes,
  oldestMessageTimestamp: metrics.oldestMessageTimestamp === null ||
      metrics.oldestMessageTimestamp === undefined
    ? undefined
    : new Date(metrics.oldestMessageTimestamp),
});

class __QueueCell {
  constructor(ctx) {
    this.ctx = ctx;
    this.queue = ctx.id.name;
    this._ready = false;
    this._producerGroup = null;
  }

  _open() {
    if (this._ready) return this.ctx.storage.sql;
    const sql = this.ctx.storage.sql;
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_MESSAGES} (
         seq INTEGER PRIMARY KEY AUTOINCREMENT,
         id TEXT NOT NULL UNIQUE,
         body BLOB NOT NULL,
         content_type TEXT NOT NULL,
         size INTEGER NOT NULL,
         enqueued_at INTEGER NOT NULL,
         visible_at INTEGER NOT NULL,
         attempts INTEGER NOT NULL DEFAULT 0,
         lease_id TEXT,
         lease_generation INTEGER NOT NULL DEFAULT 0,
         leased_until INTEGER,
         purge_on_settle INTEGER NOT NULL DEFAULT 0,
         dlq_target TEXT,
         dlq_transfer_id TEXT,
         transfer_kind TEXT,
         dead_letter_source TEXT,
         CHECK ((dlq_target IS NULL AND transfer_kind IS NULL)
             OR (dlq_target IS NOT NULL
                 AND transfer_kind IN ('dead-letter', 'redrive')))
       )`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_visible
         ON ${__QUEUE_MESSAGES} (visible_at, seq)`,
    );
    // Rearming is on every producer acknowledgement and settlement. Each
    // scheduling lookup must therefore stop at one deadline or one batch;
    // an aggregate over the backlog makes a large Queue quadratic to fill.
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_ready
         ON ${__QUEUE_MESSAGES} (visible_at, seq)
         WHERE purge_on_settle = 0 AND dlq_target IS NULL
           AND lease_id IS NULL`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_enqueued
         ON ${__QUEUE_MESSAGES} (enqueued_at, seq)`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_retained
         ON ${__QUEUE_MESSAGES} (enqueued_at, seq)
         WHERE purge_on_settle = 0 AND dlq_target IS NULL`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_lease
         ON ${__QUEUE_MESSAGES} (leased_until, seq)
         WHERE lease_id IS NOT NULL`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_moving
         ON ${__QUEUE_MESSAGES} (seq)
         WHERE dlq_target IS NOT NULL`,
    );
    // Dispatch and settlement both select a whole batch by its lease. Without
    // this index SQLite answers them by walking every row: the dispatch
    // readback scans `_visible` and the settlement scan walks the table, so
    // each delivered batch costs two passes over the backlog. The `_lease`
    // index cannot serve them because it is keyed on `leased_until`.
    // The partial predicate keeps only leased rows, which `max_concurrency`
    // times `max_batch_size` bounds, and an inserted message has a null
    // `lease_id`, so `send` pays nothing for it.
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_lease_batch
         ON ${__QUEUE_MESSAGES} (lease_id, visible_at, seq)
         WHERE lease_id IS NOT NULL`,
    );
    // The live-row index catches an impossible duplicate while a received
    // message remains queued. The receipt below is the durable deduplication
    // record after a consumer or purge removes that message.
    sql.exec(
      `CREATE UNIQUE INDEX IF NOT EXISTS ${__QUEUE_MESSAGES}_dlq_transfer
         ON ${__QUEUE_MESSAGES} (dlq_transfer_id)
         WHERE dlq_transfer_id IS NOT NULL AND dlq_target IS NULL`,
    );
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_META} (
         name TEXT PRIMARY KEY,
         value TEXT NOT NULL
       ) WITHOUT ROWID`,
    );
    // The producer result and operator metrics are on hot paths. SQLite
    // triggers keep the three values in the same transaction as every row
    // transition, so a caller cannot observe a new message with old totals.
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_STATS} (
         id INTEGER PRIMARY KEY CHECK (id = 1),
         stored_count INTEGER NOT NULL,
         backlog_count INTEGER NOT NULL,
         backlog_bytes INTEGER NOT NULL,
         oldest_message_timestamp INTEGER
       )`,
    );
    sql.exec(
      `INSERT INTO ${__QUEUE_STATS}
         (id, stored_count, backlog_count, backlog_bytes,
          oldest_message_timestamp)
       SELECT 1,
              COUNT(*),
              COALESCE(SUM(purge_on_settle = 0), 0),
              COALESCE(SUM(CASE WHEN purge_on_settle = 0 THEN size ELSE 0 END), 0),
              MIN(CASE WHEN purge_on_settle = 0 THEN enqueued_at END)
         FROM ${__QUEUE_MESSAGES}
        WHERE true
       ON CONFLICT(id) DO NOTHING`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stored_insert
       AFTER INSERT ON ${__QUEUE_MESSAGES}
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET stored_count = stored_count + 1
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stored_delete
       AFTER DELETE ON ${__QUEUE_MESSAGES}
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET stored_count = stored_count - 1
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_insert
       AFTER INSERT ON ${__QUEUE_MESSAGES}
       WHEN new.purge_on_settle = 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count + 1,
                backlog_bytes = backlog_bytes + new.size,
                oldest_message_timestamp = CASE
                  WHEN oldest_message_timestamp IS NULL
                    OR new.enqueued_at < oldest_message_timestamp
                  THEN new.enqueued_at ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_delete
       AFTER DELETE ON ${__QUEUE_MESSAGES}
       WHEN old.purge_on_settle = 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count - 1,
                backlog_bytes = backlog_bytes - old.size,
                oldest_message_timestamp = CASE
                  WHEN backlog_count <= 1 THEN NULL
                  WHEN oldest_message_timestamp = old.enqueued_at
                  THEN (SELECT MIN(enqueued_at) FROM ${__QUEUE_MESSAGES}
                         WHERE purge_on_settle = 0)
                  ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_exclude
       AFTER UPDATE OF purge_on_settle ON ${__QUEUE_MESSAGES}
       WHEN old.purge_on_settle = 0 AND new.purge_on_settle != 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count - 1,
                backlog_bytes = backlog_bytes - old.size,
                oldest_message_timestamp = CASE
                  WHEN backlog_count <= 1 THEN NULL
                  WHEN oldest_message_timestamp = old.enqueued_at
                  THEN (SELECT MIN(enqueued_at) FROM ${__QUEUE_MESSAGES}
                         WHERE purge_on_settle = 0)
                  ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TRIGGER IF NOT EXISTS ${__QUEUE_MESSAGES}_stats_include
       AFTER UPDATE OF purge_on_settle ON ${__QUEUE_MESSAGES}
       WHEN old.purge_on_settle != 0 AND new.purge_on_settle = 0
       BEGIN
         UPDATE ${__QUEUE_STATS}
            SET backlog_count = backlog_count + 1,
                backlog_bytes = backlog_bytes + new.size,
                oldest_message_timestamp = CASE
                  WHEN oldest_message_timestamp IS NULL
                    OR new.enqueued_at < oldest_message_timestamp
                  THEN new.enqueued_at ELSE oldest_message_timestamp END
          WHERE id = 1;
       END`,
    );
    sql.exec(
      `CREATE TABLE IF NOT EXISTS ${__QUEUE_TRANSFER_RECEIPTS} (
         transfer_id TEXT PRIMARY KEY,
         message_id TEXT NOT NULL,
         dead_letter_source TEXT,
         expires_at INTEGER NOT NULL
       ) WITHOUT ROWID`,
    );
    sql.exec(
      `CREATE INDEX IF NOT EXISTS ${__QUEUE_TRANSFER_RECEIPTS}_expires
         ON ${__QUEUE_TRANSFER_RECEIPTS} (expires_at, transfer_id)`,
    );
    this._ready = true;
    return sql;
  }

  _meta(name) {
    return this._open().exec(
      `SELECT value FROM ${__QUEUE_META} WHERE name = ?`, name,
    ).toArray()[0]?.value;
  }

  _setMeta(name, value) {
    if (value === null || value === undefined) {
      this._open().exec(`DELETE FROM ${__QUEUE_META} WHERE name = ?`, name);
      return;
    }
    this._open().exec(
      `INSERT INTO ${__QUEUE_META} (name, value) VALUES (?, ?)
       ON CONFLICT(name) DO UPDATE SET value = excluded.value`,
      name,
      String(value),
    );
  }

  _paused() {
    return this._meta("paused") === "1";
  }

  _metrics(now = Date.now(), waitingOnly = false) {
    const expiresBefore = now - __queueLimits().retentionMs;
    const sql = this._open();
    const stats = sql.exec(
      `SELECT backlog_count, backlog_bytes, oldest_message_timestamp
         FROM ${__QUEUE_STATS} WHERE id = 1`,
    ).toArray()[0];
    // Retention is a clock transition, not a row transition. Until the
    // bounded sweep catches up, use the exact query only at that boundary;
    // the normal hot path remains one materialized row at every depth.
    if (stats.oldest_message_timestamp !== null &&
        stats.oldest_message_timestamp <= expiresBefore) {
      const row = sql.exec(
        `SELECT COUNT(*) AS backlog_count,
                COALESCE(SUM(size), 0) AS backlog_bytes,
                MIN(enqueued_at) AS oldest_message_timestamp
           FROM ${__QUEUE_MESSAGES}
          WHERE purge_on_settle = 0 AND enqueued_at > ?
            AND (? = 0 OR (lease_id IS NULL AND dlq_target IS NULL
                           AND visible_at <= ?))`,
        expiresBefore,
        waitingOnly ? 1 : 0,
        now,
      ).toArray()[0];
      return {
        backlogCount: row.backlog_count,
        backlogBytes: row.backlog_bytes,
        oldestMessageTimestamp: row.oldest_message_timestamp ?? null,
      };
    }
    if (!waitingOnly) {
      if (typeof __test_queue_metrics_materialized === "function") {
        __test_queue_metrics_materialized();
      }
      return {
        backlogCount: stats.backlog_count,
        backlogBytes: stats.backlog_bytes,
        oldestMessageTimestamp: stats.oldest_message_timestamp ?? null,
      };
    }
    const blocked = sql.exec(
      `SELECT COALESCE(SUM(blocked_count), 0) AS blocked_count,
              COALESCE(SUM(blocked_bytes), 0) AS blocked_bytes
         FROM (
           SELECT COUNT(*) AS blocked_count,
                  COALESCE(SUM(size), 0) AS blocked_bytes
             FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
            WHERE purge_on_settle = 0 AND lease_id IS NOT NULL
           UNION ALL
           SELECT COUNT(*) AS blocked_count,
                  COALESCE(SUM(size), 0) AS blocked_bytes
             FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_moving
            WHERE purge_on_settle = 0 AND dlq_target IS NOT NULL
           UNION ALL
           SELECT COUNT(*) AS blocked_count,
                  COALESCE(SUM(size), 0) AS blocked_bytes
             FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_ready
            WHERE purge_on_settle = 0 AND dlq_target IS NULL
              AND lease_id IS NULL AND visible_at > ?
         )`,
      now,
    ).toArray()[0];
    const unleasedOldest = sql.exec(
      `SELECT enqueued_at
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_retained
        WHERE purge_on_settle = 0 AND dlq_target IS NULL
          AND lease_id IS NULL AND visible_at <= ?
        ORDER BY enqueued_at, seq
        LIMIT 1`,
      now,
    ).toArray()[0]?.enqueued_at ?? null;
    return {
      backlogCount: stats.backlog_count - blocked.blocked_count,
      backlogBytes: stats.backlog_bytes - blocked.blocked_bytes,
      oldestMessageTimestamp: unleasedOldest,
    };
  }

  async _rearm(now = Date.now(), waitForWake = false) {
    const sql = this._open();
    const consumer = __cell.queueConsumers?.[this.queue];
    const paused = this._paused();
    const active = sql.exec(
      `SELECT COUNT(DISTINCT lease_id) AS count
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
        WHERE lease_id IS NOT NULL AND leased_until > ?`,
      now,
    ).toArray()[0].count;
    const concurrency = consumer
      ? consumer.maxConcurrency ?? __queueLimits().maxConcurrency
      : 0;
    const hasCapacity = !paused && consumer !== undefined && __queuePolicy({
      op: "capacity",
      active,
      maximum: concurrency,
    });
    // We need only enough ready rows to distinguish a partial batch from a
    // full one. The two indexed arms cover a new row and an expired lease,
    // and the outer LIMIT keeps the work independent of backlog depth.
    let ready = [];
    if (hasCapacity) {
      const visibleReady = sql.exec(
        `SELECT visible_at AS ready_at, seq
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_ready
          WHERE purge_on_settle = 0 AND dlq_target IS NULL
            AND lease_id IS NULL AND visible_at <= ?
          ORDER BY visible_at, seq
          LIMIT ?`,
        now,
        consumer.maxBatchSize,
      ).toArray();
      const expiredReady = sql.exec(
        `SELECT leased_until AS ready_at, seq
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
          WHERE purge_on_settle = 0 AND dlq_target IS NULL
            AND lease_id IS NOT NULL AND leased_until <= ?
          ORDER BY leased_until, seq
          LIMIT ?`,
        now,
        consumer.maxBatchSize,
      ).toArray();
      ready = [...visibleReady, ...expiredReady]
        .sort((left, right) => left.ready_at - right.ready_at || left.seq - right.seq)
        .slice(0, consumer.maxBatchSize);
    }
    if (typeof __test_queue_rearm_bounded === "function") {
      __test_queue_rearm_bounded(
        ready.length <= (consumer?.maxBatchSize ?? 0),
        ready.length > 0,
      );
    }
    const earliestVisible = hasCapacity
      ? sql.exec(
        `SELECT visible_at
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_ready
          WHERE purge_on_settle = 0 AND dlq_target IS NULL
            AND lease_id IS NULL AND visible_at > ?
          ORDER BY visible_at, seq
          LIMIT 1`,
        now,
      ).toArray()[0]?.visible_at ?? null
      : null;
    const earliestLeaseExpiry = paused
      ? null
      : sql.exec(
        `SELECT leased_until
           FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_lease
          WHERE lease_id IS NOT NULL
          ORDER BY leased_until
          LIMIT 1`,
      ).toArray()[0]?.leased_until ?? null;
    const nextSweep = sql.exec(
      `SELECT enqueued_at + ? AS next_sweep
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_retained
        WHERE dlq_target IS NULL AND purge_on_settle = 0
        ORDER BY enqueued_at, seq
        LIMIT 1`,
      __queueLimits().retentionMs,
    ).toArray()[0]?.next_sweep ?? null;
    const dlqPending = sql.exec(
      `SELECT 1 AS pending
         FROM ${__QUEUE_MESSAGES} INDEXED BY ${__QUEUE_MESSAGES}_moving
        WHERE dlq_target IS NOT NULL
        LIMIT 1`,
    ).toArray().length !== 0;
    const receiptSweep = sql.exec(
      `SELECT expires_at AS next_sweep
         FROM ${__QUEUE_TRANSFER_RECEIPTS}
        ORDER BY expires_at, transfer_id
        LIMIT 1`,
    ).toArray()[0]?.next_sweep ?? null;
    // A queue without an attached consumer only wakes to reclaim retention.
    // Consumer attachment will nudge the cell when the fleet catalog gains a
    // registration; spinning on an already-visible row cannot make progress.
    let batchDeadline = null;
    if (ready.length > 0) {
      batchDeadline = ready.length >= consumer.maxBatchSize
        ? now
        : ready[0].ready_at + consumer.maxBatchTimeoutMs;
    }
    if (dlqPending) {
      batchDeadline = batchDeadline === null ? now : Math.min(batchDeadline, now);
    }
    const sweepDeadlines = [nextSweep, receiptSweep]
      .filter((deadline) => deadline !== null && deadline !== undefined);
    const armAt = __queuePolicy({
      op: "rearm",
      now,
      batchDeadline,
      earliestVisible,
      // A live handler can settle after delivery pauses. Do not reclaim its
      // lease while paused; resume re-arms the expired deadline immediately
      // and only then can a new generation replace it.
      earliestLeaseExpiry,
      nextSweep: sweepDeadlines.length === 0 ? null : Math.min(...sweepDeadlines),
    });
    if (armAt !== null && !Number.isFinite(armAt)) {
      throw __queueError("the Queue sweep deadline is invalid");
    }
    if (armAt === null) await this.ctx.storage.deleteAlarm();
    else if (waitForWake) {
      await __queue_alarm_set_wait(this.ctx.storage._scope, armAt);
    } else await this.ctx.storage.setAlarm(armAt);
  }

  _newProducerGroup() {
    const group = {
      calls: [],
      entries: [],
      bytes: 0,
      flushing: false,
      timer: null,
    };
    this._producerGroup = group;
    group.timer = setTimeout(() => {
      void this._flushProducerGroup(group);
    }, __queueLimits().producerGroupMs);
    return group;
  }

  async _flushProducerGroup(group) {
    if (group.flushing) return;
    group.flushing = true;
    if (this._producerGroup === group) this._producerGroup = null;
    if (group.timer !== null) {
      clearTimeout(group.timer);
      group.timer = null;
    }

    const now = Date.now();
    try {
      const sql = this._open();
      this.ctx.storage.transactionSync(() => {
        for (const entry of group.entries) {
          sql.exec(
            `INSERT INTO ${__QUEUE_MESSAGES}
               (id, body, content_type, size, enqueued_at, visible_at)
             VALUES (?, ?, ?, ?, ?, ?)`,
            __queueMessageId(now),
            entry.body,
            entry.contentType,
            entry.size,
            now,
            now + entry.delaySeconds * 1000,
          );
        }
      });
      await this._rearm(now, true);
      const metrics = this._metrics(now);
      if (typeof __test_queue_producer_group === "function") {
        __test_queue_producer_group(group.calls.length, group.entries.length);
      }
      for (const call of group.calls) call.resolve(metrics);
    } catch (error) {
      for (const call of group.calls) call.reject(error);
    }
  }

  __queueSend({ entries: sent }) {
    if (!Array.isArray(sent) || sent.length === 0) {
      throw __queueError("sendBatch() needs at least one message");
    }
    if (sent.length > __queueLimits().maxBatchMessages) {
      throw __queueError(
        `a batch has at most ${__queueLimits().maxBatchMessages} messages`,
      );
    }
    const entries = [];
    let bytes = 0;
    for (let i = 0; i < sent.length; i++) {
      const entry = __queueCheckEntry(sent[i]);
      entry.delaySeconds = __queueDelay(sent[i].delaySeconds, 0);
      bytes += entry.size;
      __append(entries, entry);
    }
    if (bytes > __queueLimits().maxBatchBytes) {
      throw __queueError(
        `a batch is at most ${__queueLimits().maxBatchBytes} bytes, got ${bytes}`,
      );
    }
    return new Promise((resolve, reject) => {
      let group = this._producerGroup;
      if (group !== null &&
          (group.calls.length + 1 > __QUEUE_PRODUCER_GROUP_CALLS ||
            group.entries.length + entries.length > __QUEUE_PRODUCER_GROUP_MESSAGES ||
            group.bytes + bytes > __QUEUE_PRODUCER_GROUP_BYTES)) {
        void this._flushProducerGroup(group);
        group = null;
      }
      if (group === null) group = this._newProducerGroup();
      group.calls.push({ resolve, reject });
      group.entries.push(...entries);
      group.bytes += bytes;
      if (group.calls.length === __QUEUE_PRODUCER_GROUP_CALLS ||
          group.entries.length === __QUEUE_PRODUCER_GROUP_MESSAGES ||
          group.bytes === __QUEUE_PRODUCER_GROUP_BYTES) {
        void this._flushProducerGroup(group);
      }
    });
  }

  __queueMetrics() {
    return this._metrics();
  }

  // Retention decides visibility through `_metrics` immediately, while this
  // bounded sweep only reclaims space. A live lease is marked instead of
  // deleted, so its handler can finish but settlement or expiry removes it
  // without a redelivery.
  _sweep(now) {
    const sql = this._open();
    const cutoff = now - __queueLimits().retentionMs;
    const messages = __cellSweepBatch(
      this.ctx.storage,
      (limit) => sql.exec(
        `SELECT seq, lease_id, leased_until FROM ${__QUEUE_MESSAGES}
          WHERE enqueued_at <= ?
            AND (purge_on_settle = 0
              OR lease_id IS NULL OR leased_until <= ?)
          ORDER BY enqueued_at, seq
          LIMIT ?`,
        cutoff,
        now,
        limit,
      ).toArray(),
      (row) => {
        if (row.lease_id !== null && row.leased_until > now) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES} SET purge_on_settle = 1 WHERE seq = ?`,
            row.seq,
          );
        } else {
          sql.exec(`DELETE FROM ${__QUEUE_MESSAGES} WHERE seq = ?`, row.seq);
        }
      },
      __queueLimits().sweepBatchRows,
    );
    const remaining = __queueLimits().sweepBatchRows - messages;
    if (remaining === 0) return messages;
    const receipts = __cellSweepBatch(
      this.ctx.storage,
      (limit) => sql.exec(
        `SELECT transfer_id FROM ${__QUEUE_TRANSFER_RECEIPTS}
          WHERE expires_at <= ?
          ORDER BY expires_at, transfer_id
          LIMIT ?`,
        now,
        limit,
      ).toArray(),
      (row) => {
        sql.exec(
          `DELETE FROM ${__QUEUE_TRANSFER_RECEIPTS} WHERE transfer_id = ?`,
          row.transfer_id,
        );
      },
      remaining,
    );
    return messages + receipts;
  }

  _candidateRows(now, limit) {
    return this._open().exec(
      `SELECT seq, id, body, content_type, size, enqueued_at, visible_at,
              attempts, lease_id, lease_generation, leased_until,
              purge_on_settle
         FROM ${__QUEUE_MESSAGES}
        WHERE dlq_target IS NULL AND ((purge_on_settle = 1
                 AND (lease_id IS NULL OR leased_until <= ?))
           OR (purge_on_settle = 0 AND visible_at <= ?
                 AND (lease_id IS NULL OR leased_until <= ?)))
        ORDER BY visible_at, seq
        LIMIT ?`,
      now,
      now,
      now,
      limit,
    ).toArray();
  }

  async _leaseBatch(now, consumer) {
    const sql = this._open();
    const active = sql.exec(
      `SELECT COUNT(DISTINCT lease_id) AS count
         FROM ${__QUEUE_MESSAGES}
        WHERE lease_id IS NOT NULL AND leased_until > ?`,
      now,
    ).toArray()[0].count;
    const concurrency = consumer.maxConcurrency ?? __queueLimits().maxConcurrency;
    if (!__queuePolicy({ op: "capacity", active, maximum: concurrency })) return null;

    // Read extra rows so expired purge markers cannot hide a deliverable
    // batch. Policy chooses at most `maxBatchSize` rows and returns every
    // purge deletion that precedes them in this bounded scan.
    const rows = this._candidateRows(now, consumer.maxBatchSize + 256);
    const deliverable = rows.filter((row) => row.purge_on_settle === 0);
    if (deliverable.length === 0) {
      if (rows.length > 0) {
        this.ctx.storage.transactionSync(() => {
          for (const row of rows) {
            sql.exec(`DELETE FROM ${__QUEUE_MESSAGES} WHERE seq = ?`, row.seq);
          }
        });
      }
      return null;
    }
    const readySince = Math.min(...deliverable.map((row) =>
      row.lease_id === null ? row.visible_at : row.leased_until
    ));
    if (deliverable.length < consumer.maxBatchSize &&
        readySince + consumer.maxBatchTimeoutMs > now) {
      return null;
    }

    const plan = __queuePolicy({
      op: "batch",
      now,
      maxBatchSize: consumer.maxBatchSize,
      rows: rows.map((row) => ({
        seq: row.seq,
        visibleAt: row.visible_at,
        leaseGeneration: String(row.lease_generation),
        leasedUntil: row.leased_until,
        purgeOnSettle: row.purge_on_settle !== 0,
      })),
    });
    if (plan.leases.length === 0 && plan.deletePurged.length === 0) return null;
    const rowBySeq = new Map(rows.map((row) => [row.seq, row]));
    const reclaimed = plan.leases.filter((lease) => lease.reclaimed);
    const expiryPolicy = __queuePolicy({
      op: "expiry",
      now,
      entries: reclaimed.map((lease) => {
        const row = rowBySeq.get(lease.seq);
        return {
          priorFailures: row.attempts,
          maxRetries: consumer.maxRetries,
          configuredSeconds: consumer.retryDelaySeconds ?? null,
          purgeOnSettle: row.purge_on_settle !== 0,
        };
      }),
    });
    const expiryBySeq = new Map(
      reclaimed.map((lease, index) => [lease.seq, expiryPolicy[index]]),
    );
    const installs = plan.leases.filter((lease) => {
      const expiry = expiryBySeq.get(lease.seq);
      return expiry === undefined ||
        (expiry.action.kind === "retry" && expiry.action.at <= now);
    });
    const exhaustedTransfers = new Map(
      reclaimed
        .filter((lease) =>
          expiryBySeq.get(lease.seq).action.kind === "exhausted" &&
          consumer.deadLetterQueue !== undefined
        )
        .map((lease) => [lease.seq, crypto.randomUUID()]),
    );
    const leaseId = crypto.randomUUID();
    const leasedUntil = Math.min(
      Number.MAX_SAFE_INTEGER,
      now + __cell.queueLeaseDurationMs,
    );
    this.ctx.storage.transactionSync(() => {
      for (const seq of plan.deletePurged) {
        sql.exec(
          `DELETE FROM ${__QUEUE_MESSAGES}
            WHERE seq = ? AND purge_on_settle = 1
              AND (lease_id IS NULL OR leased_until <= ?)`,
          seq,
          now,
        );
      }
      for (const lease of reclaimed) {
        const expiry = expiryBySeq.get(lease.seq);
        if (expiry.action.kind === "delete-purged") {
          sql.exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ? AND leased_until <= ?`,
            lease.seq,
            now,
          );
        } else if (expiry.action.kind === "exhausted") {
          if (consumer.deadLetterQueue === undefined) {
            sql.exec(
              `DELETE FROM ${__QUEUE_MESSAGES}
                WHERE seq = ? AND leased_until <= ?`,
              lease.seq,
              now,
            );
          } else {
            sql.exec(
              `UPDATE ${__QUEUE_MESSAGES}
                  SET attempts = ?, lease_id = NULL, leased_until = NULL,
                      dlq_target = ?, dlq_transfer_id = ?,
                      transfer_kind = 'dead-letter'
                WHERE seq = ? AND leased_until <= ?`,
              expiry.attempt,
              consumer.deadLetterQueue,
              exhaustedTransfers.get(lease.seq),
              lease.seq,
              now,
            );
          }
        } else if (expiry.action.at > now) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES}
                SET attempts = ?, visible_at = ?, lease_id = NULL,
                    leased_until = NULL
              WHERE seq = ? AND leased_until <= ?`,
            expiry.attempt,
            expiry.action.at,
            lease.seq,
            now,
          );
        }
      }
      for (const lease of installs) {
        const generation = Number(lease.generation);
        if (!Number.isSafeInteger(generation)) {
          throw __queueError(`message ${lease.seq} exhausted its safe lease generation`);
        }
        sql.exec(
          `UPDATE ${__QUEUE_MESSAGES}
              SET lease_id = ?, lease_generation = ?, leased_until = ?,
                  attempts = attempts + ?
            WHERE seq = ? AND lease_generation = ?
              AND (lease_id IS NULL OR leased_until <= ?)`,
          leaseId,
          generation,
          leasedUntil,
          lease.reclaimed ? 1 : 0,
          lease.seq,
          generation - 1,
          now,
        );
      }
    });
    if (installs.length === 0) return null;
    const leasedQuery =
      `SELECT seq, id, body, content_type, enqueued_at, attempts,
              lease_generation
         FROM ${__QUEUE_MESSAGES}
        WHERE lease_id = ?
        ORDER BY visible_at, seq`;
    __queueReportLeaseLookupPlan(sql, leasedQuery, leaseId);
    const leased = sql.exec(leasedQuery, leaseId).toArray();
    if (leased.length !== installs.length) {
      throw __queueError("the Queue lease transaction changed fewer rows than its plan");
    }
    return {
      leaseId,
      leases: leased.map((row) => ({
        message_id: row.id,
        seq: row.seq,
        generation: row.lease_generation,
      })),
      messages: leased.map((row) => ({
        id: row.id,
        timestampMs: row.enqueued_at,
        // SQLite answers a BLOB as an ArrayBuffer. The raw base64 op accepts
        // typed views, so normalize here; otherwise it encodes the text
        // "[object ArrayBuffer]" and every consumer decoder sees corrupt data.
        bodyBase64: $$btoa(
          row.body instanceof Uint8Array ? row.body : new Uint8Array(row.body),
        ),
        contentType: row.content_type,
        attempts: row.attempts + 1,
      })),
      // Miniflare removes every dispatched batch from its backlog before it
      // invokes the consumer. Exclude every lease here for the same contract;
      // the operator aggregate still includes durable in-flight messages.
      metrics: this._metrics(now, true),
    };
  }

  // The target deduplicates the stable transfer identity. The source can
  // therefore repeat this call after a stop between the target commit and the
  // source delete without creating a second message.
  async __queueDlqAcceptBatch({ transfers }) {
    if (!Array.isArray(transfers) || transfers.length === 0 ||
        transfers.length > __queueLimits().maxBatchMessages) {
      throw __queueError("a Queue transfer batch has an invalid size");
    }
    // The transfer arrives over the stub's RPC, like a send, so what it says
    // about an entry is checked against the entry: the body is copied and the
    // size is its length, as in `__queueSend`.
    const checked = [];
    for (let i = 0; i < transfers.length; i++) {
      const transfer = transfers[i];
      if (transfer === null || typeof transfer !== "object") {
        throw __queueError("a Queue transfer is malformed");
      }
      const { transferId, entry, deadLetterSource } = transfer;
      if (typeof transferId !== "string" || transferId.length === 0) {
        throw __queueError("a Queue transfer has an invalid identity");
      }
      if (deadLetterSource !== null && typeof deadLetterSource !== "string") {
        throw __queueError("a Queue transfer has an invalid dead-letter source");
      }
      if (entry === null || typeof entry !== "object" ||
          typeof entry.id !== "string" || entry.id.length === 0) {
        throw __queueError("a Queue transfer has an invalid entry");
      }
      __append(checked, {
        transferId,
        deadLetterSource,
        entry: { id: entry.id, ...__queueCheckEntry(entry) },
      });
    }
    const now = Date.now();
    const sql = this._open();
    this.ctx.storage.transactionSync(() => {
      for (let i = 0; i < checked.length; i++) {
        const { transferId, entry, deadLetterSource } = checked[i];
        const accepted = sql.exec(
          `SELECT message_id, dead_letter_source
             FROM ${__QUEUE_TRANSFER_RECEIPTS}
            WHERE transfer_id = ?`,
          transferId,
        ).toArray()[0];
        if (accepted !== undefined && (accepted.message_id !== entry.id ||
            accepted.dead_letter_source !== deadLetterSource)) {
          throw __queueError("a DLQ transfer collided with another message identity");
        }
        if (accepted !== undefined) continue;
        sql.exec(
          `INSERT INTO ${__QUEUE_TRANSFER_RECEIPTS}
             (transfer_id, message_id, dead_letter_source, expires_at)
           VALUES (?, ?, ?, ?)`,
          transferId,
          entry.id,
          deadLetterSource,
          now + __queueLimits().retentionMs,
        );
        sql.exec(
          `INSERT INTO ${__QUEUE_MESSAGES}
             (id, body, content_type, size, enqueued_at, visible_at,
              attempts, dlq_transfer_id, dead_letter_source)
           VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)`,
          entry.id,
          entry.body,
          entry.contentType,
          entry.size,
          now,
          now,
          transferId,
          deadLetterSource,
        );
      }
    });
    await this._rearm(now);
    return this._metrics(now);
  }

  async _driveDlq(limit = 100) {
    const now = Date.now();
    const pending = this._open().exec(
      `SELECT seq, id, body, content_type, size, dlq_target, dlq_transfer_id,
              transfer_kind
         FROM ${__QUEUE_MESSAGES}
        WHERE dlq_target IS NOT NULL
          AND enqueued_at > ?
        ORDER BY seq
        LIMIT ?`,
      now - __queueLimits().retentionMs,
      limit,
    ).toArray();
    const groups = new Map();
    for (const row of pending) {
      let group = groups.get(row.dlq_target);
      if (group === undefined) groups.set(row.dlq_target, group = []);
      group.push(row);
    }
    for (const [targetName, rows] of groups) {
      const target = __cell.makeNamespace("__Queue").getByName(targetName);
      await target.__queueDlqAcceptBatch({
        transfers: rows.map((row) => ({
          transferId: row.dlq_transfer_id,
          // A dead-letter transfer records where redrive returns the message.
          // A redrive returns it to ordinary queue state, so the source marker
          // must not follow it and make a later redrive bounce it backwards.
          deadLetterSource: row.transfer_kind === "dead-letter" ? this.queue : null,
          entry: {
            id: row.id,
            body: row.body,
            contentType: row.content_type,
            size: row.size,
          },
        })),
      });
      if (typeof __test_queue_dlq_accepted === "function") {
        __test_queue_dlq_accepted();
      }
      // The target committed every receipt before this reply. Delete the
      // corresponding source marks together; a stop before this transaction
      // leaves the whole group replayable through those stable receipts.
      this.ctx.storage.transactionSync(() => {
        for (const row of rows) {
          this._open().exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ? AND dlq_target = ? AND dlq_transfer_id = ?
                AND transfer_kind = ?`,
            row.seq,
            row.dlq_target,
            row.dlq_transfer_id,
            row.transfer_kind,
          );
        }
      });
    }
    return pending.length;
  }

  async alarm() {
    const now = Date.now();
    try {
      await this._driveDlq();
    } catch (error) {
      // The durable source mark is the retry record. An alarm stays armed at
      // `now`, and the target's transfer identity makes a replay idempotent.
      console.error("Queue DLQ transfer failed:", error);
    }
    const swept = this._sweep(now);
    const consumer = this._paused()
      ? undefined
      : __cell.queueConsumers?.[this.queue];
    // Install every lease that the configured concurrency admits before the
    // first consumer can settle. One lease per alarm serialized full batches
    // because the next alarm depended on a later scheduler turn, so a queue
    // with maxConcurrency > 1 still used only one handler under backlog.
    // `_leaseBatch` counts the durable lease IDs on every iteration, which
    // makes the configured concurrency the structural bound for this loop.
    const batches = [];
    if (consumer !== undefined) {
      while (true) {
        const batch = await this._leaseBatch(now, consumer);
        if (batch === null) break;
        batches.push(batch);
      }
    }
    try {
      // `_leaseBatch` can exhaust an expired lease and create a new durable
      // DLQ mark. Drive that mark in the same wake; the first call above is
      // for a mark recovered from an earlier stopped process.
      await this._driveDlq();
    } catch (error) {
      console.error("Queue DLQ transfer failed:", error);
    }
    await this._rearm(now);
    if (swept >= __queueLimits().sweepBatchRows && batches.length === 0) {
      await this.ctx.storage.setAlarm(now + 1);
      return;
    }
    for (const batch of batches) {
      // This await covers only the output-gated handoff to the host. The
      // consumer runs after this alarm returns, and settlement comes back as
      // an independent cell event. All admitted leases are durable before the
      // first handoff, so a fast settlement cannot make this turn exceed the
      // configured concurrency.
      await __queue_dispatch(
        consumer.script,
        this.queue,
        JSON.stringify(batch),
      );
    }
  }

  _matchingLease(body) {
    if (typeof body.leaseId !== "string" || !Array.isArray(body.leases)) return null;
    const matchQuery =
      `SELECT seq, id, attempts, lease_generation, purge_on_settle
         FROM ${__QUEUE_MESSAGES}
        WHERE lease_id = ?
        ORDER BY seq`;
    __queueReportLeaseLookupPlan(this._open(), matchQuery, body.leaseId);
    const rows = this._open().exec(matchQuery, body.leaseId).toArray();
    for (const lease of body.leases) {
      if (typeof lease?.message_id !== "string" ||
          !Number.isSafeInteger(lease.seq) ||
          !Number.isSafeInteger(lease.generation)) return null;
    }
    const matches = __queuePolicy({
      op: "settlement",
      current: rows.map((row) => ({
        seq: String(row.seq),
        messageId: row.id,
        generation: String(row.lease_generation),
      })),
      submitted: body.leases.map((lease) => ({
        seq: String(lease.seq),
        messageId: lease.message_id,
        generation: String(lease.generation),
      })),
    });
    return matches ? rows : null;
  }

  _refusalPolicy(now, kind, unfittable) {
    const count = Number(this._meta("refusal_count") ?? "0");
    const startedAt = Number(this._meta("refusal_started_at") ?? "0");
    const at = Number(this._meta("refusal_at") ?? "0");
    const priorKind = this._meta("refusal_kind");
    const known = Number.isSafeInteger(count) && count > 0 &&
      Number.isSafeInteger(startedAt) && startedAt > 0 &&
      Number.isSafeInteger(at) && at > 0 &&
      (priorKind === "budget" || priorKind === "pressure");
    return __queuePolicy({
      op: "refusal",
      now,
      kind,
      unfittable,
      priorCount: known ? count : null,
      priorKind: known ? priorKind : null,
      priorStartedAt: known ? startedAt : null,
      priorAt: known ? at : null,
    });
  }

  // A batch the consumer isolate could not take never ran a line of the
  // handler, so the delivery attempt is not the consumer's to spend. The policy
  // decides between two outcomes:
  //
  //   release: clear the lease and make the rows visible after a backoff, so a
  //     full isolate is not dispatched to in a loop;
  //   charge: spend the attempt, as a settlement that retries the whole batch
  //     after that backoff does. The lease must end here: a row that keeps an
  //     expired lease and a later visibility arms the alarm for now, every
  //     time, until the backoff is over.
  //
  // The fence is the settlement's own, so a report that lost a race with a new
  // lease clears nothing. A settlement clears the streak, so refusals that
  // come and go never push a healthy queue into charging.
  async _refuse(body) {
    const rows = this._matchingLease(body);
    if (rows === null) return null;
    const now = Date.now();
    const kind = body.kind === "pressure" ? "pressure" : "budget";
    const refusal = this._refusalPolicy(now, kind, body.unfittable === true);
    const consumer = __cell.queueConsumers?.[this.queue];
    const charge = refusal.action === "charge" && consumer !== undefined;
    const sql = this._open();
    this.ctx.storage.transactionSync(() => {
      this._setMeta("refusal_count", refusal.count);
      this._setMeta("refusal_kind", refusal.kind);
      this._setMeta("refusal_started_at", refusal.startedAt);
      this._setMeta("refusal_at", refusal.at);
      if (charge) return;
      for (let i = 0; i < rows.length; i++) {
        const row = rows[i];
        // A purge marked the row while it was leased. No alarm is armed for
        // such a row without a lease, so it goes now.
        if (row.purge_on_settle !== 0) {
          sql.exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
            row.seq,
            body.leaseId,
            row.lease_generation,
          );
          continue;
        }
        sql.exec(
          `UPDATE ${__QUEUE_MESSAGES}
              SET lease_id = NULL, leased_until = NULL, visible_at = ?
            WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
          now + refusal.delayMs,
          row.seq,
          body.leaseId,
          row.lease_generation,
        );
      }
    });
    if (!charge) {
      await this._rearm(now);
      return "release";
    }
    const delaySeconds = Math.max(
      Math.ceil(refusal.delayMs / 1000),
      consumer.retryDelaySeconds ?? 0,
    );
    const settled = await this._settle({
      leaseId: body.leaseId,
      leases: body.leases,
      retryBatch: { retry: true, delaySeconds },
    }, true);
    return settled ? "charge" : null;
  }

  async _settle(body, refused = false) {
    const rows = this._matchingLease(body);
    if (rows === null) return false;
    const consumer = __cell.queueConsumers?.[this.queue];
    if (consumer === undefined) return false;
    const explicitAcks = new Set(body.explicitAcks ?? []);
    const retryMessages = new Map(
      (body.retryMessages ?? []).map((retry) => [retry.msgId, retry.delaySeconds]),
    );
    const retryBatch = body.retryBatch?.retry === true;
    const batchDelay = body.retryBatch?.delaySeconds;
    const exception = body.outcome === "exception";
    // An explicit ack-all survives a later handler exception, so it must
    // override every batch-level and message-level retry signal.
    const ackAll = body.ackAll === true;
    const decisions = rows.map((row) => {
      const retry = !ackAll && !explicitAcks.has(row.id) && (
        retryMessages.has(row.id) || retryBatch || exception
      );
      return { row, retry };
    });
    const retrying = decisions.filter((decision) =>
      decision.retry && decision.row.purge_on_settle === 0
    );
    const retryPolicy = __queuePolicy({
      op: "retries",
      now: Date.now(),
      entries: retrying.map(({ row }) => ({
        attempt: row.attempts + 1,
        maxRetries: consumer.maxRetries,
        explicitSeconds: retryMessages.has(row.id)
          ? retryMessages.get(row.id)
          : retryBatch ? batchDelay : null,
        configuredSeconds: consumer.retryDelaySeconds ?? null,
      })),
    });
    const retryById = new Map(
      retrying.map(({ row }, index) => [row.id, retryPolicy[index]]),
    );
    const dlqTransferById = new Map(
      retrying
        .filter(({ row }) =>
          retryById.get(row.id).exhausted && consumer.deadLetterQueue !== undefined
        )
        .map(({ row }) => [row.id, crypto.randomUUID()]),
    );
    const sql = this._open();
    this.ctx.storage.transactionSync(() => {
      for (const { row, retry } of decisions) {
        const policy = retryById.get(row.id);
        if (row.purge_on_settle !== 0 || !retry ||
            (policy.exhausted && consumer.deadLetterQueue === undefined)) {
          sql.exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
            row.seq,
            body.leaseId,
            row.lease_generation,
          );
          continue;
        }
        if (policy.exhausted) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES}
                SET attempts = attempts + 1, lease_id = NULL,
                    leased_until = NULL, dlq_target = ?, dlq_transfer_id = ?,
                    transfer_kind = 'dead-letter'
              WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
            consumer.deadLetterQueue,
            dlqTransferById.get(row.id),
            row.seq,
            body.leaseId,
            row.lease_generation,
          );
          continue;
        }
        sql.exec(
          `UPDATE ${__QUEUE_MESSAGES}
              SET attempts = attempts + 1, visible_at = ?,
                  lease_id = NULL, leased_until = NULL
            WHERE seq = ? AND lease_id = ? AND lease_generation = ?`,
          policy.at,
          row.seq,
          body.leaseId,
          row.lease_generation,
        );
      }
    });
    // A consumer ran, so whatever refused the isolate is over: the next refusal
    // starts free instead of resuming the old streak.
    if (!refused && this._meta("refusal_count") !== undefined) {
      this._setMeta("refusal_count", null);
      this._setMeta("refusal_kind", null);
      this._setMeta("refusal_started_at", null);
      this._setMeta("refusal_at", null);
    }
    try {
      await this._driveDlq();
    } catch (error) {
      // Settlement is durable once the source mark commits. A failed transfer
      // is alarm work now, not a reason to put the message back in delivery.
      console.error("Queue DLQ transfer deferred:", error);
    }
    await this._rearm();
    return true;
  }

  async _purge() {
    const now = Date.now();
    const sql = this._open();
    let deleted = 0;
    let leased = 0;
    this.ctx.storage.transactionSync(() => {
      let after = 0;
      while (true) {
        // Purge is necessarily proportional to the stored backlog, but its
        // policy envelope stays bounded instead of materializing the Queue in
        // V8 or Rust. One SQLite transaction keeps the visibility change
        // atomic across all chunks.
        const rows = sql.exec(
          `SELECT seq, lease_id, leased_until FROM ${__QUEUE_MESSAGES}
            WHERE seq > ?
            ORDER BY seq
            LIMIT 256`,
          after,
        ).toArray();
        if (rows.length === 0) break;
        after = rows[rows.length - 1].seq;
        const plan = __queuePolicy({
          op: "purge",
          now,
          rows: rows.map((row) => ({
            seq: String(row.seq),
            leaseIdPresent: row.lease_id !== null,
            leasedUntil: row.leased_until,
          })),
        });
        for (const seq of plan.delete) {
          sql.exec(
            `DELETE FROM ${__QUEUE_MESSAGES}
              WHERE seq = ?
                AND (lease_id IS NULL OR leased_until IS NULL OR leased_until <= ?)`,
            Number(seq),
            now,
          );
          deleted += 1;
        }
        for (const seq of plan.markForSettle) {
          sql.exec(
            `UPDATE ${__QUEUE_MESSAGES} SET purge_on_settle = 1
              WHERE seq = ? AND lease_id IS NOT NULL AND leased_until > ?`,
            Number(seq),
            now,
          );
          leased += 1;
        }
      }
    });
    await this._rearm(now);
    return { deleted, leased, metrics: this._metrics(now) };
  }

  async _setPaused(paused) {
    this._setMeta("paused", paused ? "1" : null);
    await this._rearm();
    return { paused, ...this._metrics() };
  }

  _operatorLimit(value, fallback) {
    const limit = value ?? fallback;
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) {
      throw __queueError("limit must be an integer from 1 through 100");
    }
    return limit;
  }

  _peek(limit) {
    const now = Date.now();
    const cutoff = now - __queueLimits().retentionMs;
    const rows = this._open().exec(
      `SELECT id, body, content_type, size, enqueued_at, visible_at, attempts,
              lease_id, leased_until, purge_on_settle, dlq_target,
              dead_letter_source
         FROM ${__QUEUE_MESSAGES}
        WHERE enqueued_at > ?
        ORDER BY visible_at, seq
        LIMIT ?`,
      cutoff,
      limit,
    ).toArray();
    return {
      messages: rows.map((row) => ({
        id: row.id,
        bodyBase64: $$btoa(
          row.body instanceof Uint8Array ? row.body : new Uint8Array(row.body),
        ),
        contentType: row.content_type,
        size: row.size,
        enqueuedAt: row.enqueued_at,
        visibleAt: row.visible_at,
        attempts: row.attempts,
        state: row.dlq_target !== null
          ? "moving"
          : row.purge_on_settle !== 0
          ? "purging"
          : row.lease_id !== null && row.leased_until > now
          ? "leased"
          : row.visible_at <= now
          ? "visible"
          : "delayed",
        leasedUntil: row.lease_id !== null && row.leased_until > now
          ? row.leased_until
          : null,
        transferTarget: row.dlq_target,
        deadLetterSource: row.dead_letter_source,
      })),
    };
  }

  async _redrive(limit) {
    // Finish an interrupted move before selecting more work. A transfer mark
    // is durable, so selecting it a second time would invent another identity
    // where replaying the existing identity is sufficient.
    await this._driveDlq(100);
    const now = Date.now();
    const cutoff = now - __queueLimits().retentionMs;
    const candidates = this._open().exec(
      `SELECT seq, dead_letter_source
         FROM ${__QUEUE_MESSAGES}
        WHERE dead_letter_source IS NOT NULL
          AND dlq_target IS NULL
          AND purge_on_settle = 0
          AND enqueued_at > ?
          AND (lease_id IS NULL OR leased_until <= ?)
        ORDER BY visible_at, seq
        LIMIT ?`,
      cutoff,
      now,
      limit,
    ).toArray();
    const transfers = candidates.map((row) => ({
      ...row,
      transferId: crypto.randomUUID(),
    }));
    this.ctx.storage.transactionSync(() => {
      for (const transfer of transfers) {
        this._open().exec(
          `UPDATE ${__QUEUE_MESSAGES}
              SET dlq_target = ?, dlq_transfer_id = ?, transfer_kind = 'redrive',
                  lease_id = NULL, leased_until = NULL
            WHERE seq = ? AND dead_letter_source = ? AND dlq_target IS NULL
              AND purge_on_settle = 0
              AND (lease_id IS NULL OR leased_until <= ?)`,
          transfer.dead_letter_source,
          transfer.transferId,
          transfer.seq,
          transfer.dead_letter_source,
          now,
        );
      }
    });
    // Arm before the cross-cell call. If the process stops after the durable
    // mark, the alarm replays the same transfer identity.
    await this._rearm(now);
    await this._driveDlq(100);
    await this._rearm();
    return { redriven: transfers.length, metrics: this._metrics() };
  }

  async fetch(request) {
    // The operator's route and the host's own settlement. A Worker holding a
    // stub reaches `fetch` too, and these branches purge, pause, redrive and
    // settle the queue.
    if (!__wsetHas(__operatorRequests, request)) {
      return new Response("this request is for the operator, through `celld queue`", {
        status: 403,
      });
    }
    const path = new URL(request.url).pathname;
    if (request.method !== "POST") {
      return new Response("Queue route not found", { status: 404 });
    }
    let body;
    try {
      body = await request.json();
    } catch {
      return new Response("invalid Queue request", { status: 400 });
    }
    try {
      if (path === "/__qSettle") {
        return await this._settle(body)
          ? new Response(null, { status: 204 })
          : new Response("stale Queue settlement", { status: 409 });
      }
      // The host reports a batch its consumer isolate could not take. The cell
      // releases the lease or charges the attempt, and answers which.
      if (path === "/__qRefuse") {
        const action = await this._refuse(body);
        return action === null
          ? new Response("stale Queue lease", { status: 409 })
          : Response.json({ action });
      }
      if (body.op === "info") {
        const metrics = this._metrics();
        const stored = this._open().exec(
          `SELECT stored_count FROM ${__QUEUE_STATS} WHERE id = 1`,
        ).toArray()[0].stored_count;
        return Response.json({ result: { ...metrics, stored, paused: this._paused() } });
      }
      if (body.op === "purge") {
        return Response.json({ result: await this._purge() });
      }
      if (body.op === "pause") {
        return Response.json({ result: await this._setPaused(true) });
      }
      if (body.op === "resume") {
        return Response.json({ result: await this._setPaused(false) });
      }
      if (body.op === "peek") {
        return Response.json({
          result: this._peek(this._operatorLimit(body.limit, 10)),
        });
      }
      if (body.op === "redrive") {
        return Response.json({
          result: await this._redrive(this._operatorLimit(body.limit, 100)),
        });
      }
      return Response.json(
        { error: `QUEUE_ERROR: unknown operation ${JSON.stringify(body.op)}` },
        { status: 400 },
      );
    } catch (error) {
      return Response.json(
        { error: String(error?.message ?? error) },
        { status: 400 },
      );
    }
  }
}

// What a producer and another queue's dead-letter hand-off call over RPC.
__runtimeClass("__Queue", __QueueCell, [
  "__queueSend",
  "__queueMetrics",
  "__queueDlqAcceptBatch",
]);

class Queue {
  constructor(queue, cellName, deliveryDelay) {
    Object.defineProperties(this, {
      _queue: { value: queue },
      _cellName: { value: cellName },
      _deliveryDelay: { value: deliveryDelay },
    });
  }

  get _stub() {
    return __cell.makeNamespace("__Queue").getByName(this._cellName);
  }

  async _send(entries) {
    const metrics = await this._stub.__queueSend({ entries });
    return { metadata: { metrics: __queueMetricsView(metrics) } };
  }

  send(body, options = {}) {
    const encoded = __queueEncode(body, options.contentType);
    return this._send([{
      ...encoded,
      delaySeconds: __queueDelay(options.delaySeconds, this._deliveryDelay),
    }]);
  }

  sendBatch(messages, options = {}) {
    if (messages === null || messages === undefined ||
        typeof messages[Symbol.iterator] !== "function") {
      throw __queueError("sendBatch() needs an iterable of messages");
    }
    const entries = [];
    let bytes = 0;
    const batchDelay = __queueDelay(options.delaySeconds, this._deliveryDelay);
    for (const message of messages) {
      if (entries.length >= __queueLimits().maxBatchMessages) {
        throw __queueError(
          `a batch has at most ${__queueLimits().maxBatchMessages} messages`,
        );
      }
      if (message === null || typeof message !== "object" || !("body" in message)) {
        throw __queueError("each batch entry needs a body");
      }
      const encoded = __queueEncode(message.body, message.contentType);
      bytes += encoded.size;
      if (bytes > __queueLimits().maxBatchBytes) {
        throw __queueError(
          `a batch is at most ${__queueLimits().maxBatchBytes} bytes, got ${bytes}`,
        );
      }
      entries.push({
        ...encoded,
        delaySeconds: __queueDelay(message.delaySeconds, batchDelay),
      });
    }
    if (entries.length === 0) {
      throw __queueError("sendBatch() needs at least one message");
    }
    return this._send(entries);
  }

  async metrics() {
    return __queueMetricsView(await this._stub.__queueMetrics());
  }
}

__celld.__makeQueue = (queue, cellName, deliveryDelay) =>
  new Queue(queue, cellName, deliveryDelay);

// ---- D1 -----------------------------------------------------------------
// A D1 database is a cell of a runtime-supplied Durable Object class, so it
// inherits ownership, fencing, LTX replication, RPO=0 acknowledgement and
// pressure shedding from the cell it already is. This half is the server;
// `__makeD1Database` below is the client the binding hands to a Worker.
//
// Everything SQL goes through the one `__d1_run` op. The engine owns the
// statement walk, the row and byte caps, and the meta snapshot, all inside
// one execution -- the previous shape assembled these from the general
// SqlStorage ops, and every seam between them was a contract only convention
// enforced.

// The error families applications match on. A message that already carries
// one must pass through unwrapped: wrapping again would bury the family the
// application is matching under a second D1_ERROR prefix.
const __d1IsFamilyError = (message) =>
  /^D1_([A-Z]+_)*(ERROR|NOTFOUND): /.test(String(message));

const __d1Error = (message, cause) => {
  const error = new Error("D1_ERROR: " + String(message));
  error.cause = cause !== undefined ? cause : new Error(String(message));
  return error;
};

// A typed refusal from the engine: `{family, message}` becomes the Error the
// application sees, with `.cause` carrying the bare message as upstream does.
const __d1Failure = (failure) => {
  const error = new Error(failure.family + ": " + failure.message);
  error.cause = new Error(failure.message);
  return error;
};

const __d1Run = (scope, request) => {
  const response = JSON.parse(__d1_run(scope, JSON.stringify(request)));
  if (response.error) throw __d1Failure(response.error);
  return response.ok;
};

class __D1DatabaseCell {
  constructor(ctx) {
    this.ctx = ctx;
  }
  // Takes an array so that `batch()` can ride this same method, and the
  // same turn, when it lands.
  __d1Query(statements) {
    const scope = this.ctx.storage.sql._scope;
    return statements.map((statement) =>
      __d1Run(scope, {
        mode: "prepared",
        sql: String(statement.sql),
        params: statement.params || [],
        first: !!statement.first,
      })
    );
  }
  __d1Batch(statements) {
    return __d1Run(this.ctx.storage.sql._scope, {
      mode: "batch",
      statements: statements.map((statement) => ({
        sql: String(statement.sql),
        params: statement.params || [],
      })),
    });
  }
  // The CLI's way in. `celld d1` signs each request with the fleet secret
  // and sends it to a live node's `/runtime/<scope>` route, which verifies the
  // signature and then forwards to the owner -- so the CLI needs no ownership
  // logic and the database is reached the way a Worker reaches it. This cell
  // answers arbitrary SQL, and its scope is an HMAC over names that sit in the
  // project's config, so the scope itself is no secret.
  async fetch(request) {
    // Set by the host for the signed operator route alone. The branches that
    // change the schema history or read every row of the database are the
    // operator's, and a Worker holding a stub reaches this method too.
    const operator = __wsetHas(__operatorRequests, request);
    let body;
    try {
      body = await request.json();
    } catch {
      return Response.json({ error: "D1_ERROR: invalid request body" }, { status: 400 });
    }
    if (body === null || typeof body !== "object") {
      return Response.json({ error: "D1_ERROR: invalid request body" }, { status: 400 });
    }
    const operatorOnly = body.export !== undefined || body.migrate !== undefined ||
      (body.exec !== undefined && !!body.exec.rows);
    if (operatorOnly && !operator) {
      return Response.json(
        { error: "D1_ERROR: this request is for the operator, through `celld d1`" },
        { status: 403 },
      );
    }
    try {
      let result;
      if (body.export !== undefined) {
        // SQL text, not a JSON envelope: it can be tens of megabytes.
        return new Response(this.__d1Export(body.export), {
          headers: { "content-type": "application/sql; charset=utf-8" },
        });
      } else if (body.migrate !== undefined) {
        result = this.__d1Migrate(
          String(body.migrate.name),
          String(body.migrate.sql),
          String(body.migrate.table || "d1_migrations"),
        );
      } else if (body.batch !== undefined) {
        // The binding's batch(), one transaction and one result per
        // statement, through the method and the result shaping the binding
        // uses, so the operator sees exactly what a Worker would.
        const statements = body.batch.statements;
        if (
          !Array.isArray(statements) ||
          !statements.every((statement) =>
            statement !== null && typeof statement === "object" &&
            typeof statement.sql === "string" &&
            (statement.params === undefined || Array.isArray(statement.params))
          )
        ) {
          throw new Error(
            "D1_ERROR: batch needs an array of { sql, params } statements",
          );
        }
        result = this.__d1Batch(statements).map(__d1PublicResult);
      } else if (body.exec !== undefined) {
        // The CLI asks for rows; the Worker binding's exec() never does.
        result = __d1Run(this.ctx.storage.sql._scope, {
          mode: "exec",
          sql: String(body.exec.sql),
          rows: !!body.exec.rows,
        });
      } else {
        result = this.__d1Query(body.statements || []);
      }
      return Response.json({ result });
    } catch (error) {
      return Response.json({ error: String(error && error.message || error) }, { status: 400 });
    }
  }
  __d1Exec(source) {
    const result = __d1Run(this.ctx.storage.sql._scope, {
      mode: "exec",
      sql: String(source),
      rows: false,
    });
    return { count: result.count, duration: result.duration };
  }
  __d1Export(options) {
    return __d1_export(
      this.ctx.storage.sql._scope,
      JSON.stringify({
        tables: Array.isArray(options.tables) ? options.tables.map(String) : [],
        schema: options.schema !== false,
        data: options.data !== false,
      }),
    );
  }
  // Apply one migration and record it. The engine runs the file, the
  // bookkeeping insert (the name is a bound parameter, so a file name never
  // reaches SQL text) and the BEGIN IMMEDIATE .. COMMIT bracket in one
  // request, so a migration that fails part-way rolls back whole and the
  // operator fixes the file and re-runs. Without the transaction the
  // statements that DID land are exactly the ones a re-run trips over.
  __d1Migrate(name, source, table) {
    return __d1Run(this.ctx.storage.sql._scope, {
      mode: "migrate",
      name,
      sql: source,
      table,
    });
  }
}

// A stub reaches a database over RPC only through the methods the binding
// calls; the operator's requests arrive by `fetch`, not by RPC.
__runtimeClass("__D1Database", __D1DatabaseCell, [
  "__d1Query",
  "__d1Batch",
  "__d1Exec",
]);

// Validate and encode bind values once, at the public boundary, exactly as
// upstream does (workerd d1-api.ts). Byte-shaped values become byte arrays --
// the wire format for a BLOB bind -- and anything unsupported throws
// D1_TYPE_ERROR here, before any SQL runs. The first version deferred this
// to a JSON round-trip whose fallthrough was SQL NULL, so a Uint8Array bind
// stored NULL and nothing said so.
const __d1BindValue = (value) => {
  const kind = typeof value;
  if (kind === "number") {
    // A non-finite number has no JSON form, so it crosses as null and
    // stores SQL NULL. Upstream does the same (bind(NaN) selects typeof
    // "null"); making it explicit here turns the conversion from an
    // accident of JSON.stringify into a pinned decision.
    return Number.isFinite(value) ? value : null;
  }
  if (kind === "string") return value;
  if (kind === "boolean") return value ? 1 : 0;
  if (kind === "object") {
    if (value === null) return value;
    if (
      Array.isArray(value) &&
      value.every((byte) => typeof byte === "number" && byte >= 0 && byte < 256)
    ) {
      return value;
    }
    if (value instanceof ArrayBuffer) {
      return Array.from(new Uint8Array(value));
    }
    // A typed view binds its ELEMENT values, each truncated to a byte --
    // Int8Array([-1]) stores 0xff, Float32Array([1.5]) stores 0x01 -- not
    // its underlying byte window, so Uint16Array([65, 66]) stores 2 bytes
    // and not 4. Upstream behaves this way (verified against workerd's D1;
    // the differential suite pins it), and the bare Array.from that
    // preceded this produced elements the engine then refused as bytes.
    if (ArrayBuffer.isView(value)) return Array.from(Uint8Array.from(value));
  }
  const error = new Error(
    `D1_TYPE_ERROR: Type '${kind}' not supported for value '${value}'`,
  );
  error.cause = new Error(`Type '${kind}' not supported for value '${value}'`);
  throw error;
};

class D1PreparedStatement {
  constructor(database, sql, params) {
    Object.defineProperty(this, "_database", { value: database });
    Object.defineProperty(this, "_sql", { value: sql });
    Object.defineProperty(this, "_params", { value: params });
  }
  bind(...values) {
    return new D1PreparedStatement(
      this._database,
      this._sql,
      values.map(__d1BindValue),
    );
  }
  async _run(first) {
    const results = await this._database._query([
      { sql: this._sql, params: this._params, first },
    ]);
    return results[0];
  }
  async all() {
    const result = await this._run();
    return {
      success: true,
      meta: result.meta,
      results: result.rows.map((row) => __d1Shape(result.columns, row)),
    };
  }
  async run() {
    return await this.all();
  }
  async first(column) {
    // `first: true` keeps one row on the cell side, so only that row crosses
    // the isolate boundary and the row cap cannot fire for a first().
    const result = await this._run(true);
    if (result.rows.length === 0) return null;
    const row = __d1Shape(result.columns, result.rows[0]);
    if (column === undefined) return row;
    // The check runs on the shaped object, as upstream's does, so a column
    // named like an Object.prototype member behaves the same here as there.
    if (row[column] === undefined) {
      const error = new Error(
        `D1_COLUMN_NOTFOUND: Column not found (${column})`,
      );
      error.cause = new Error("Column not found");
      throw error;
    }
    return row[column];
  }
  async raw(options) {
    const result = await this._run();
    return options && options.columnNames
      ? [result.columns, ...result.rows]
      : result.rows;
  }
}

// Object.fromEntries, not property assignment: assigning to a column named
// `__proto__` would walk the prototype chain and silently drop the value,
// while fromEntries defines an own property whatever the name.
const __d1Shape = (columns, row) =>
  Object.fromEntries(row.map((value, index) => [columns[index], value]));

const __d1PublicResult = (result) => ({
  success: true,
  meta: result.meta,
  results: result.rows.map((row) => __d1Shape(result.columns, row)),
});

// celld has one primary and no replicas, so every completed query satisfies
// every earlier session constraint. One stable opaque token states that fact
// without pretending an isolate-local counter is a durable database position.
const __d1PrimaryBookmark = "celld:primary";

class D1DatabaseSession {
  constructor(database, constraintOrBookmark) {
    Object.defineProperty(this, "_database", { value: database });
    const value = constraintOrBookmark == null
      ? "first-unconstrained"
      : String(constraintOrBookmark).trim();
    if (!value) {
      throw new Error("D1_SESSION_ERROR: invalid bookmark or constraint");
    }
    Object.defineProperty(this, "_bookmark", {
      value: value === "first-primary" || value === "first-unconstrained" ? null : value,
      writable: true,
    });
  }
  _advanceBookmark() {
    this._bookmark = __d1PrimaryBookmark;
  }
  async _query(statements) {
    const results = await this._database._query(statements);
    this._advanceBookmark();
    return results;
  }
  prepare(sql) {
    return new D1PreparedStatement(this, String(sql), []);
  }
  async batch(statements) {
    const results = await this._database._batch(statements);
    this._advanceBookmark();
    return results;
  }
  getBookmark() {
    return this._bookmark;
  }
}

// Named so SDKs that sniff a binding by `constructor.name` recognise it.
class D1Database {
  constructor(databaseName) {
    Object.defineProperty(this, "_databaseName", { value: databaseName });
  }
  // Resolved per call rather than cached: a cell can move between calls, and
  // `getByName` is the same cost the Durable Object path already pays.
  get _stub() {
    return __cell.makeNamespace("__D1Database").getByName(this._databaseName);
  }
  async _query(statements) {
    try {
      return await this._stub.__d1Query(statements);
    } catch (error) {
      if (__d1IsFamilyError(error && error.message)) throw error;
      throw __d1Error(String(error && error.message || error), error);
    }
  }
  async _batch(statements) {
    try {
      const encoded = statements.map((statement) => ({
        sql: statement._sql,
        params: statement._params,
      }));
      const results = await this._stub.__d1Batch(encoded);
      return results.map(__d1PublicResult);
    } catch (error) {
      if (__d1IsFamilyError(error && error.message)) throw error;
      throw __d1Error(String(error && error.message || error), error);
    }
  }
  prepare(sql) {
    return new D1PreparedStatement(this, String(sql), []);
  }
  async exec(sql) {
    try {
      return await this._stub.__d1Exec(String(sql));
    } catch (error) {
      if (__d1IsFamilyError(error && error.message)) throw error;
      throw __d1Error(String(error && error.message || error), error);
    }
  }
  async batch(statements) {
    return await this._batch(statements);
  }
  withSession(constraintOrBookmark) {
    return new D1DatabaseSession(this, constraintOrBookmark);
  }
  async dump() {
    throw __d1Error(
      "dump() is not implemented in celld; the database is a SQLite file in " +
        "your own bucket",
    );
  }
}

const __makeD1Database = __celld.__makeD1Database =
  (databaseName) => new D1Database(databaseName);
// ---- Workflows ----------------------------------------------------------
// A workflow instance is one cell of the runtime-supplied `__Workflow` class,
// named `<workflow_name>/<instance_id>` through getByName, so it inherits
// ownership, fencing, LTX replication and the output gate from the cell it
// already is. Execution is replay: `run()` re-executes from the top on every
// resume and only steps are memoized, in `ctx.storage` KV under `__wf.*`.
// This half is the server; `__makeWorkflow` below is the client the binding
// hands to a Worker. The public contract is in docs/cloudflare-compat.md.

// Upstream's limit for a step return, an event payload, and the params. The
// error is distinct and names the step, because "too large" and "the isolate
// died" must not read the same (the D1 row-cap precedent).
const __WF_VALUE_CAP = 1 << 20;
// Workflow names, instance ids, and event types all share this charset.
// `/` is outside it, which is what makes the `<name>/<id>` cell-name join
// unambiguous.
const __WF_NAME_RE = /^[a-zA-Z0-9_][a-zA-Z0-9-_]*$/;
const __wfError = (message) => new Error("WORKFLOW_ERROR: " + message);
// The suspension primitive: a blocked step returns a promise that never
// settles in this invocation, so user code simply stops progressing. A
// sentinel thrown through user code was rejected because `Promise.all` in
// `run()` would observe it as a rejection and user try/catch would eat it.
const __wfNever = new Promise(() => {});
const __wfTerminal = (status) =>
  status === "complete" || status === "errored" || status === "terminated";
// Upstream's hard bounds: 10,000 retries per step, 365 days for any sleep or
// event wait, one second under a waitForEvent timeout. Enforced loudly at the
// call site -- a config outside them would otherwise misbehave only after
// the instance is minutes or days into its run.
const __WF_RETRY_LIMIT_CAP = 10000;
const __WF_STEP_NAME_LIMIT = 256;
const __WF_MAX_WAIT_MS = 365 * 86400000;
const __WF_MIN_EVENT_TIMEOUT_MS = 1000;
// celld has no account plans, so it exposes the larger published retention
// ceiling as one stable application limit. Both an omitted policy and an
// omitted member of a partial policy use this value.
const __WF_RETENTION_MAX_MS = 30 * 86400000;
const __WF_LOCATION_HINTS = new Set([
  "wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se",
  "oc", "afr", "me",
]);
// How long run() can stay pending on non-step work while no step runs and
// none is blocked before the instance fails. Upstream permits un-stepped
// awaits between steps (they are merely non-durable), so erroring at the
// first quiescent macrotask would kill any run() whose external await
// outlives one turn of the loop. Sixty seconds is long enough for any
// sane un-stepped await and short enough that a truly never-settling
// promise fails the instance instead of wedging the alarm handler.
const __WF_STALL_GRACE_MS = 60000;
const __WF_UNITS = {
  second: 1000,
  minute: 60000,
  hour: 3600000,
  day: 86400000,
  week: 604800000,
  // Upstream does not document its month/year arithmetic; fixed 30/365-day
  // units are used so one expression cannot mean two durations depending on
  // when it runs.
  month: 30 * 86400000,
  year: 365 * 86400000,
};
const __wfDuration = (value, what) => {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value !== "string") {
    throw __wfError(
      `invalid duration for ${what}: ${JSON.stringify(value)}; use milliseconds ` +
        'or "<n> <second|minute|hour|day|week|month|year>[s]"',
    );
  }
  const match = /^\s*(\d+(?:\.\d+)?)\s+(second|minute|hour|day|week|month|year)s?\s*$/
    .exec(value);
  if (!match) {
    throw __wfError(
      `invalid duration for ${what}: ${JSON.stringify(value)}; use milliseconds ` +
        'or "<n> <second|minute|hour|day|week|month|year>[s]"',
    );
  }
  return Number(match[1]) * __WF_UNITS[match[2]];
};
const __wfRetentionDuration = (value, what) => {
  const durationMs = __wfDuration(value, what);
  if (durationMs > __WF_RETENTION_MAX_MS) {
    throw __wfError(
      `${what} is ${durationMs} ms, above celld's 30-day retention limit`,
    );
  }
  return durationMs;
};
const __wfOwnObject = (value) =>
  value !== null && typeof value === "object" && !Array.isArray(value);
const __wfUnknownKey = (value, allowed) =>
  Object.keys(value).find((key) => !allowed.includes(key));
const __wfStepName = (name) => {
  // The pinned workers-sdk validator has no minimum length. An empty name is
  // therefore valid, although rejecting it looks safer at first glance. A
  // non-empty check made celld reject Worker code that the upstream runtime
  // accepts, so keep only the upstream length and control-character bounds.
  if (
    typeof name !== "string" || name.length > __WF_STEP_NAME_LIMIT ||
    /[\x00-\x1f]/.test(name)
  ) {
    throw __wfError(
      `invalid step name ${JSON.stringify(name)}: use at most ` +
        `${__WF_STEP_NAME_LIMIT} characters and no control characters`,
    );
  }
};
const __wfEventType = (type) => {
  if (typeof type !== "string" || type.length > 100 || !__WF_NAME_RE.test(type)) {
    throw __wfError(
      `invalid event type ${JSON.stringify(type)}: use at most 100 letters, ` +
        "digits, hyphens, or underscores",
    );
  }
};
const __wfSleepDuration = (duration, name) => {
  const durationMs = __wfDuration(
    duration,
    `the duration of sleep ${JSON.stringify(name)}`,
  );
  if (durationMs > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `sleep ${JSON.stringify(name)} is ${durationMs} ms, above the upstream ` +
        "limit of 365 days",
    );
  }
  return durationMs;
};
const __wfSleepUntil = (timestamp, name) => {
  const at = timestamp instanceof Date ? timestamp.getTime() : timestamp;
  if (typeof at !== "number" || !Number.isFinite(at)) {
    throw __wfError(
      `invalid sleepUntil timestamp for ${JSON.stringify(name)}: use a Date ` +
        "or a UNIX timestamp in milliseconds",
    );
  }
  const delay = at - Date.now();
  if (delay > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `sleepUntil ${JSON.stringify(name)} is ${delay} ms away, above the ` +
        "upstream limit of 365 days",
    );
  }
  return at;
};
const __wfWaitOptions = (options, name) => {
  if (!__wfOwnObject(options)) {
    throw __wfError(`invalid waitForEvent options for ${JSON.stringify(name)}`);
  }
  __wfEventType(options.type);
  const timeout = options.timeout ?? "24 hours";
  const timeoutMs = __wfDuration(
    timeout,
    `the timeout of waitForEvent ${JSON.stringify(name)}`,
  );
  if (timeoutMs < __WF_MIN_EVENT_TIMEOUT_MS || timeoutMs > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `the timeout of waitForEvent ${JSON.stringify(name)} is ${timeoutMs} ms; ` +
        "upstream allows 1 second to 365 days",
    );
  }
  return { type: options.type, timeout, timeoutMs };
};
const __wfEventOptions = (options) => {
  if (!__wfOwnObject(options)) {
    throw __wfError("sendEvent() needs an event object");
  }
  __wfEventType(options.type);
  if (options.payload !== undefined) __wfCheckValue(options.payload, "the event payload");
  return { type: options.type, payload: options.payload };
};
const __wfRetentionOptions = (retention, what) => {
  if (retention === undefined) {
    return {
      successMs: __WF_RETENTION_MAX_MS,
      errorMs: __WF_RETENTION_MAX_MS,
    };
  }
  if (!__wfOwnObject(retention)) {
    throw __wfError(`${what} option retention must be an object`);
  }
  const unknown = __wfUnknownKey(retention, ["successRetention", "errorRetention"]);
  if (unknown !== undefined) {
    throw __wfError(
      `${what} option retention has an unknown field ${JSON.stringify(unknown)}`,
    );
  }
  return {
    successMs: retention.successRetention === undefined
      ? __WF_RETENTION_MAX_MS
      : __wfRetentionDuration(
        retention.successRetention,
        `${what} successRetention`,
      ),
    errorMs: retention.errorRetention === undefined
      ? __WF_RETENTION_MAX_MS
      : __wfRetentionDuration(retention.errorRetention, `${what} errorRetention`),
  };
};
const __wfLocationHint = (hint, what) => {
  if (hint !== undefined && !__WF_LOCATION_HINTS.has(hint)) {
    throw __wfError(
      `${what} has invalid locationHint ${JSON.stringify(hint)}`,
    );
  }
  return hint;
};
const __wfRestartOptions = (options) => {
  if (options === undefined) return {};
  if (!__wfOwnObject(options)) {
    throw __wfError("restart() options must be an object");
  }
  const unknown = __wfUnknownKey(options, ["from"]);
  if (unknown !== undefined) {
    throw __wfError(`restart() has an unknown option ${JSON.stringify(unknown)}`);
  }
  if (options.from === undefined) return {};
  const from = options.from;
  if (!__wfOwnObject(from)) {
    throw __wfError("restart() option from must be an object");
  }
  const fromUnknown = __wfUnknownKey(from, ["name", "count", "type"]);
  if (fromUnknown !== undefined) {
    throw __wfError(
      `restart() option from has an unknown field ${JSON.stringify(fromUnknown)}`,
    );
  }
  __wfStepName(from.name);
  const count = from.count ?? 1;
  if (!Number.isInteger(count) || count < 1) {
    throw __wfError("restart() option from.count must be a positive integer");
  }
  const type = from.type ?? "do";
  if (!["do", "sleep", "waitForEvent"].includes(type)) {
    throw __wfError(
      'restart() option from.type must be "do", "sleep", or "waitForEvent"',
    );
  }
  return { from: { name: from.name, count, type } };
};
const __wfStepConfig = (config, name) => {
  if (!__wfOwnObject(config)) {
    throw __wfError(`invalid config for step ${JSON.stringify(name)}: use an object`);
  }
  let unknown = __wfUnknownKey(config, ["retries", "timeout", "sensitive"]);
  if (unknown !== undefined) {
    throw __wfError(
      `invalid config for step ${JSON.stringify(name)}: unknown option ` +
        JSON.stringify(unknown),
    );
  }
  const retries = config.retries;
  if (retries !== undefined) {
    if (!__wfOwnObject(retries)) {
      throw __wfError(`invalid retries config for step ${JSON.stringify(name)}`);
    }
    unknown = __wfUnknownKey(retries, ["limit", "delay", "backoff"]);
    if (unknown !== undefined) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: unknown option ` +
          JSON.stringify(unknown),
      );
    }
    if (
      typeof retries.limit !== "number" || !Number.isFinite(retries.limit) ||
      retries.limit < 0
    ) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: ` +
          "limit must be a non-negative number",
      );
    }
    if (retries.limit > __WF_RETRY_LIMIT_CAP) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: limit is above ` +
          String(__WF_RETRY_LIMIT_CAP),
      );
    }
    if (typeof retries.delay !== "function") {
      __wfDuration(retries.delay, `the retries config delay of step ${JSON.stringify(name)}`);
    }
    if (
      retries.backoff !== undefined &&
      !["constant", "linear", "exponential"].includes(retries.backoff)
    ) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: ` +
          "backoff must be constant, linear, or exponential",
      );
    }
  }
  if (config.timeout !== undefined) {
    const timeout = __wfDuration(
      config.timeout,
      `the config timeout of step ${JSON.stringify(name)}`,
    );
    if (timeout === 0) {
      throw __wfError(
        `invalid config timeout for step ${JSON.stringify(name)}: use a value above zero`,
      );
    }
  }
  if (config.sensitive !== undefined && config.sensitive !== "output") {
    throw __wfError(
      `invalid config sensitive value for step ${JSON.stringify(name)}: use "output"`,
    );
  }
  return {
    ...config,
    ...(retries === undefined ? {} : { retries: { ...retries } }),
  };
};
// Serialization is checked with the same encoder storage and RPC use, so a
// value that passes here cannot fail later at the isolate boundary. The
// thrown errors are permanent: retrying cannot make a value cloneable or
// shrink it.
const __wfEncodeValue = (value, what) => {
  try {
    return __sc_encode(value);
  } catch (error) {
    const failure = __wfError(
      `${what} is not serializable: ${String(error && error.message || error)}. ` +
        "It must survive structured clone; a ReadableStream return is not implemented in celld.",
    );
    failure.__wfPermanent = true;
    throw failure;
  }
};
const __wfCheckEncodedValue = (bytes, what) => {
  if (bytes.byteLength > __WF_VALUE_CAP) {
    const failure = __wfError(
      `${what} is ${bytes.byteLength} bytes, above the 1 MiB limit; ` +
        "store large output externally and return a reference",
    );
    failure.__wfPermanent = true;
    throw failure;
  }
};
const __wfCheckValue = (value, what) =>
  __wfCheckEncodedValue(__wfEncodeValue(value, what), what);
const __wfErrorRecord = (error) => ({
  name: String(error && error.name || "Error"),
  message: String(error && error.message || error),
});
// A permanently failed step rejects on every replay, so user try/catch
// around step.do keeps working after a resume, not only on the attempt that
// failed live.
const __wfReviveError = (record) => {
  const error = new Error(record.message);
  error.name = record.name;
  return error;
};
const __wfLedgerPrefix = (generation) => `__wf.${generation}.`;
const __wfEventPrefix = (generation) =>
  __wfLedgerPrefix(generation) + "event.";
const __wfEventKey = (generation, sequence) =>
  __wfEventPrefix(generation) + String(sequence).padStart(9, "0");
const __wfRetentionMs = (meta, status) =>
  status === "complete"
    ? (meta.retention?.successMs ?? __WF_RETENTION_MAX_MS)
    : (meta.retention?.errorMs ?? __WF_RETENTION_MAX_MS);
const __wfFinishRetention = (meta, transaction) => {
  meta.endedMs = Date.now();
  meta.expiresMs = meta.endedMs + __wfRetentionMs(meta, meta.status);
  transaction.setAlarm(meta.expiresMs);
};
// A ledger record replays only through the kind of call that wrote it. A
// `do` renamed into a `sleep`, or two calls reordered under one name, would
// otherwise read fields the other kind never wrote and continue on
// undefined -- a deadline of NaN, a value of nothing -- instead of failing.
const __wfKindCheck = (record, kind, name) => {
  if (record === undefined || record.kind === kind) return record;
  const failure = __wfError(
    `step ${JSON.stringify(name)} replays as ${kind} but its ledger record ` +
      `was written by ${record.kind}; a step keeps one kind across replays`,
  );
  failure.__wfPermanent = true;
  throw failure;
};
// Each step callback runs under an async-context frame naming its step (the
// same CPED-backed frame __ctxRun uses, so it survives the callback's
// awaits). A step started inside another step's callback would wedge
// quiescence: the outer callback cannot settle while it awaits the blocked
// inner step, so `running` never reaches zero and the instance can neither
// suspend nor finish. The frame is what lets the inner call refuse loudly
// at the nesting site instead.
const __wfStepKey = Symbol("celld.wfStep");
const __wfEnclosingStep = () => {
  const frame = __als_get();
  return frame === undefined ? undefined : frame.get(__wfStepKey);
};
const __wfEnterStep = (name, fn) => {
  const prior = __als_get();
  const frame = new Map(prior);
  frame.set(__wfStepKey, name);
  __als_set(frame);
  try {
    return fn();
  } finally {
    __als_set(prior);
  }
};

// Race an attempt against its deadline. The abandoned callback keeps
// running -- there is no cancellation to send it -- but its result is
// discarded and the timeout counts as a failed attempt, as upstream.
const __wfTimeout = (promise, ms, name, attempt, onTimeout) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => {
        onTimeout?.();
        reject(new Error(
          `step ${JSON.stringify(name)} timed out after ${ms} ms (attempt ${attempt})`,
        ));
      },
      ms,
    );
    promise.then(
      (value) => { clearTimeout(timer); resolve(value); },
      (error) => { clearTimeout(timer); reject(error); },
    );
  });

// Storage failures belong to the engine even when workflow code catches the
// rejected step promise. Record them outside the Error object, so user code
// cannot suppress a retry or forge one by returning a marked exception.
const __wfTrackStorageFailures = (storage, driver) => {
  const tracked = Object.create(storage);
  for (const name of ["get", "put", "transactionSync"]) {
    Object.defineProperty(tracked, name, {
      value(...args) {
        // A fenced drive no longer owns the ledger: a callback it abandoned
        // must not record its outcome over the replacement drive's records.
        // The failure is permanent so no retry policy or delay callback runs
        // on the fenced drive, and the step frame leaves the step promise
        // pending rather than rejecting it into user code.
        if (name !== "get" && driver.fenced()) {
          const fenced = __wfError("the workflow drive was fenced");
          fenced.__wfPermanent = true;
          throw fenced;
        }
        try {
          const result = storage[name](...args);
          if (result !== null && typeof result === "object" &&
            typeof result.then === "function") {
            return result.catch((error) => {
              driver.storageFailure ??= error;
              throw error;
            });
          }
          return result;
        } catch (error) {
          driver.storageFailure ??= error;
          throw error;
        }
      },
    });
  }
  return tracked;
};

// The WorkflowStep the driver hands to run(). Each method resolves its step
// record by (name, occurrence count) -- the count is assigned synchronously
// at call time, so `Promise.all` of two same-named steps gets deterministic
// distinct keys in call order, and a repeated name in a loop cannot collide.
const __wfMakeStep = (driver) => {
  const storage = driver.storage;
  // The handler budget bounds one turn, not the run. A turn that has used
  // half of it and made progress hands the rest to a fresh turn: the replay
  // skips every finished step, so the next turn continues where this one
  // stopped. A replay alone never yields, or a slow one would never end.
  const turnSpent = () =>
    driver.executed > 0 &&
    Date.now() - driver.startedMs >= __cell.handlerBudgetMs / 2;
  // The shared step frame. `body` resolves to {value} or {block: at, kind};
  // a blocked step leaves its promise unsettled forever in this invocation.
  // The running counter covers the whole body, ledger reads included, so
  // quiescence cannot fire between a step's read and its decision.
  const frame = (name, body) => {
    // A stale replay -- one whose invocation already suspended -- can wake
    // later if user code raced a step against an un-stepped await. It goes
    // quiet instead of executing an attempt beside the fresh replay.
    if (driver.finished) return __wfNever;
    const enclosing = __wfEnclosingStep();
    if (enclosing !== undefined) {
      const failure = __wfError(
        `step ${JSON.stringify(name)} cannot start inside the callback of ` +
          `step ${JSON.stringify(enclosing)}; a step callback must not use ` +
          "the step API",
      );
      failure.__wfPermanent = true;
      return Promise.reject(failure);
    }
    const count = (driver.counts.get(name) ?? 0) + 1;
    driver.counts.set(name, count);
    const ordinal = ++driver.ordinal;
    const key = driver.ledgerPrefix + `step.${count}.${name}`;
    // Step activity restarts the stall clock: a pending grace timer was
    // armed against a run() that looked stuck, and this call is progress.
    driver.clearStall();
    driver.running += 1;
    return new Promise((resolve, reject) => {
      (async () => {
        const meta = await storage.get("__wf.meta");
        if (
          meta === undefined || meta.generation !== driver.generation ||
          __wfTerminal(meta.status) || meta.status === "paused" ||
          meta.status === "waitingForPause"
        ) {
          return { pause: true };
        }
        return await body(key, count, ordinal);
      })().then(
        (result) => {
          driver.running -= 1;
          driver.clearStall();
          if (result.pause === true) {
            driver.pauseRequested = true;
            driver.check();
            return;
          }
          if (result.block !== undefined) {
            if (!driver.finished) {
              driver.blocked.push({ at: result.block, kind: result.kind });
            }
            driver.check();
            return;
          }
          driver.check();
          resolve(result.value);
        },
        (error) => {
          driver.running -= 1;
          driver.clearStall();
          driver.check();
          // A fenced drive's ledger write fails permanently. Rejecting would
          // run the user's catch blocks, with their side effects, inside a
          // replaced drive; the step's own promise stays pending instead, and
          // nothing holds it, so it is collected with the drive.
          if (driver.fenced()) return;
          reject(error);
        },
      );
    });
  };
  const doStep = (name, configOrCallback, callbackOrRollback, maybeRollback) => {
    const hasConfig = typeof configOrCallback !== "function";
    let config = hasConfig ? (configOrCallback ?? {}) : {};
    const callback = hasConfig ? callbackOrRollback : configOrCallback;
    const rollback = hasConfig ? maybeRollback : callbackOrRollback;
    try {
      __wfStepName(name);
      // A rollback option would otherwise read as an unknown key.
      if (__wfOwnObject(config) && "rollbackConfig" in config) {
        throw __wfError(
          "step rollbackOptions are not implemented in celld; remove the rollback handler and `rollbackConfig`",
        );
      }
      config = __wfStepConfig(config, name);
    } catch (error) {
      return Promise.reject(error);
    }
    if (rollback !== undefined) {
      return Promise.reject(__wfError(
        "step rollbackOptions are not implemented in celld; remove the rollback handler",
      ));
    }
    if (config.sensitive !== undefined) {
      return Promise.reject(__wfError(
        "sensitive step output is not implemented in celld; remove `sensitive`",
      ));
    }
    if (typeof callback !== "function") {
      return Promise.reject(__wfError("step.do needs a callback function"));
    }
    return frame(name, async (key, count, ordinal) => {
      const record = __wfKindCheck(await storage.get(key), "do", name);
      if (record !== undefined && record.status === "completed") {
        return { value: record.value };
      }
      if (record !== undefined && record.status === "failed") {
        throw __wfReviveError(record.error);
      }
      // A pending retry whose backoff has not elapsed blocks without
      // executing; the deadline was persisted when the attempt failed, so a
      // replay cannot reset the backoff.
      if (record !== undefined && record.nextAt > Date.now()) {
        return { block: record.nextAt, kind: "retry" };
      }
      if (turnSpent()) return { block: Date.now(), kind: "yield" };
      const attempt = (record === undefined ? 0 : record.attempt) + 1;
      const historyOrdinal = record?.ordinal ?? ordinal;
      const retries = config.retries ??
        { limit: 5, delay: 10000, backoff: "exponential" };
      const timeout = config.timeout ?? "10 minutes";
      // An attempt must end before its handler does. The handler's expiry
      // would cancel it without recording a failure, so the step would run
      // again unchanged. A timeout records the failure instead and the retry
      // policy applies. The attempt gets the least of its timeout, 90% of the
      // budget, and what is left of that. A turn that has run something
      // hands over instead when less than the smaller of the timeout and half
      // the budget is left, so a step with the default timeout still runs in
      // the current turn while half the budget remains.
      const userTimeout = __wfDuration(
        timeout,
        `the timeout of step ${JSON.stringify(name)}`,
      );
      const cap = Math.floor(__cell.handlerBudgetMs * 0.9);
      const remaining = cap - (Date.now() - driver.startedMs);
      if (
        driver.executed > 0 &&
        remaining < Math.min(userTimeout, Math.floor(__cell.handlerBudgetMs / 2))
      ) {
        return { block: Date.now(), kind: "yield" };
      }
      // A turn that already ran something may give the attempt less than its
      // full timeout. Only such a turn can cut the attempt short; a fresh
      // turn gives the full timeout, so the replay always makes progress.
      const turnCanShorten = driver.executed > 0;
      driver.executed += 1;
      const timeoutMs = Math.max(1, Math.min(userTimeout, cap, remaining));
      const shortened = turnCanShorten && timeoutMs < Math.min(userTimeout, cap);
      let cutShort = false;
      // Upstream omits a dynamic delay from the step context. Copying the
      // config verbatim would expose the callback to itself as retry policy,
      // while callers expect only the serializable limit and backoff fields.
      const contextRetries = typeof retries.delay === "function"
        ? { limit: retries.limit, ...(retries.backoff === undefined
          ? {}
          : { backoff: retries.backoff }) }
        : retries;
      const context = {
        step: { name, count },
        attempt,
        config: { retries: contextRetries, timeout },
      };
      try {
        // Persist the history entry before the callback starts. A concurrent
        // selected restart can therefore name an in-flight occurrence, and
        // its new generation fences the callback's eventual old-ledger write.
        await storage.put(key, {
          kind: "do",
          status: "running",
          attempt: attempt - 1,
          ordinal: historyOrdinal,
        });
        const value = await __wfTimeout(
          __wfEnterStep(name, async () => callback(context)),
          timeoutMs,
          name,
          attempt,
          () => { cutShort = shortened; },
        );
        if (value !== undefined) {
          __wfCheckValue(value, `the return value of step ${JSON.stringify(name)}`);
        }
        await storage.put(key, {
          kind: "do",
          status: "completed",
          value,
          ordinal: historyOrdinal,
        });
        return { value };
      } catch (error) {
        // The turn, not the step, ran out of time: the "running" record keeps
        // the attempt number, so a fresh turn runs the same attempt with its
        // full timeout and no retry is spent.
        if (cutShort) return { block: Date.now(), kind: "yield" };
        // NonRetryableError skips retries by contract; a value-cap or
        // serialization failure is marked permanent above because another
        // attempt returns the same value.
        const permanent = error instanceof NonRetryableError ||
          (error !== null && typeof error === "object" &&
            (error.name === "NonRetryableError" || error.__wfPermanent === true)) ||
          attempt > retries.limit;
        if (permanent) {
          await storage.put(key, {
            kind: "do",
            status: "failed",
            error: __wfErrorRecord(error),
            ordinal: historyOrdinal,
          });
          throw error;
        }
        // Upstream documents the backoff names, not the arithmetic; the
        // simplest reading is used and recorded in the design page. When
        // `retries` is given without `backoff`, celld uses constant -- the
        // documented exponential default is the whole-config-omitted case.
        const dynamic = typeof retries.delay === "function";
        const delay = dynamic
          ? await __wfEnterStep(name, () => retries.delay({ ctx: context, error }))
          : retries.delay;
        const base = __wfDuration(
          delay,
          `the retry delay of step ${JSON.stringify(name)}`,
        );
        // A delay callback replaces the fixed base duration, not the backoff
        // policy. Skipping this factor makes a dynamic exponential or linear
        // policy retry earlier than the same policy with a fixed base.
        const factor = retries.backoff === "exponential"
          ? 2 ** (attempt - 1)
          : retries.backoff === "linear"
          ? attempt
          : 1;
        const nextAt = Date.now() + base * factor;
        await storage.put(key, {
          kind: "do",
          status: "retrying",
          attempt,
          nextAt,
          ordinal: historyOrdinal,
        });
        return { block: nextAt, kind: "retry" };
      }
    });
  };
  const sleepUntilDeadline = (name, key, ordinal, deadline) => (async () => {
    const record = __wfKindCheck(await storage.get(key), "sleep", name);
    if (record !== undefined && record.status === "completed") {
      return { value: undefined };
    }
    const historyOrdinal = record?.ordinal ?? ordinal;
    let at = record === undefined ? undefined : record.deadline;
    if (at === undefined) {
      // The absolute deadline is computed once and persisted. Recomputing
      // from "now" on replay would extend the sleep by however long the
      // instance was down, so a crash could postpone a deadline forever.
      at = deadline();
      if (at - Date.now() > __WF_MAX_WAIT_MS) {
        throw __wfError(
          `sleep ${JSON.stringify(name)} ends ${at - Date.now()} ms from now, ` +
            "above the upstream limit of 365 days",
        );
      }
      await storage.put(key, {
        kind: "sleep",
        status: "sleeping",
        deadline: at,
        ordinal: historyOrdinal,
      });
    }
    if (at <= Date.now()) {
      // Sleeps that complete at once count as progress, so a run of them
      // hands over to a fresh turn like a run of steps. A sleep that is not
      // due blocks until its deadline whatever the turn has spent.
      if (turnSpent()) return { block: Date.now(), kind: "yield" };
      await storage.put(key, {
        kind: "sleep",
        status: "completed",
        ordinal: historyOrdinal,
      });
      driver.executed += 1;
      return { value: undefined };
    }
    return { block: at, kind: "sleep" };
  })();
  return {
    do: doStep,
    sleep: (name, duration) => {
      let durationMs;
      try {
        __wfStepName(name);
        durationMs = __wfSleepDuration(duration, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, (key, _count, ordinal) =>
        sleepUntilDeadline(
          name,
          key,
          ordinal,
          () => Date.now() + durationMs,
        ));
    },
    sleepUntil: (name, timestamp) => {
      let at;
      try {
        __wfStepName(name);
        at = __wfSleepUntil(timestamp, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, (key, _count, ordinal) =>
        sleepUntilDeadline(name, key, ordinal, () => {
          // A replay uses the persisted deadline after it has passed. Check
          // the moving future bound only while the deadline is first installed,
          // or every successful sleep would fail on the resume that completes it.
          if (at - Date.now() < 0) {
            throw __wfError(
              `sleepUntil ${JSON.stringify(name)} needs a future timestamp`,
            );
          }
          return at;
        }));
    },
    waitForEvent: (name, options) => {
      let checked;
      try {
        __wfStepName(name);
        checked = __wfWaitOptions(options, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, async (key, _count, ordinal) => {
        let record = __wfKindCheck(await storage.get(key), "event", name);
        if (record !== undefined && record.status === "completed") {
          return { value: record.value };
        }
        if (record !== undefined && record.status === "failed") {
          throw __wfReviveError(record.error);
        }
        if (record === undefined) {
          record = {
            kind: "event",
            status: "waiting",
            type: checked.type,
            deadline: Date.now() + checked.timeoutMs,
            ordinal,
          };
          await storage.put(key, record);
        }
        // The deadline is checked before the buffer: an event that arrived
        // after the persisted deadline must time the step out, not succeed
        // because the replay that noticed it ran late.
        if (record.deadline <= Date.now()) {
          const error = new Error(
            `waitForEvent ${JSON.stringify(name)} timed out waiting for an event ` +
              `of type ${JSON.stringify(record.type)}`,
          );
          await storage.put(key, {
            kind: "event",
            status: "failed",
            error: __wfErrorRecord(error),
            ordinal: record.ordinal,
          });
          throw error;
        }
        // Delivered events persist until a matching step consumes one, in
        // arrival order -- the zero-padded sequence key makes list order
        // arrival order -- so an event sent before the step is reached is
        // buffered, not lost.
        const consumed = storage.transactionSync(() => {
          const current = __wfKindCheck(storage.kv.get(key), "event", name);
          if (current !== undefined && current.status === "completed") {
            return { value: current.value };
          }
          if (current !== undefined && current.status === "failed") {
            throw __wfReviveError(current.error);
          }
          for (const [eventKey, event] of storage.kv.list({
            prefix: __wfEventPrefix(driver.generation),
          })) {
            if (event.type !== current.type) continue;
            const value = {
              payload: event.payload,
              timestamp: new Date(event.timestampMs),
              type: event.type,
            };
            // The delete and completed ledger record are one SQLite commit.
            // A crash can therefore expose both or neither, so an
            // acknowledged event cannot disappear between them.
            storage.kv.delete(eventKey);
            // Consuming an event is progress; replaying a completed one is not.
            driver.executed += 1;
            /*__CELLD_TEST_WORKFLOW_EVENT_CONSUMED__*/
            storage.kv.put(key, {
              kind: "event",
              status: "completed",
              value,
              ordinal: current.ordinal,
            });
            return { value };
          }
        });
        if (consumed !== undefined) return consumed;
        return { block: record.deadline, kind: "event" };
      });
    },
  };
};

const __WorkflowCell = (() => {
  class StorageTransaction {
    constructor(storage) {
      this.kv = storage.kv;
      this._scope = storage._scope;
    }
    setAlarm(t) {
      __alarm_set(this._scope, t instanceof Date ? t.getTime() : Number(t));
    }
    deleteAlarm() {
      __alarm_delete(this._scope);
    }
  }
  const transactionSync = (storage, callback) =>
    storage.transactionSync(() => callback(new StorageTransaction(storage)));
  const clearInstance = (transaction) => {
    for (const [key] of transaction.kv.list({ prefix: "__wf." })) {
      transaction.kv.delete(key);
    }
    transaction.deleteAlarm();
  };
  const expireTerminal = (transaction, meta, now) => {
    if (!__wfTerminal(meta.status)) return false;
    if (meta.expiresMs === undefined) {
      meta.endedMs = now;
      meta.expiresMs = now + __wfRetentionMs(meta, meta.status);
      transaction.kv.put("__wf.meta", meta);
    }
    if (meta.expiresMs > now) return false;
    clearInstance(transaction);
    return true;
  };

  // The adapter stays in this closure because Workflow needs synchronous
  // alarm writes inside transactionSync(). The public async alarm API runs
  // after that commit, while a global helper would let application code
  // split metadata from its wake or invoke the raw operation after commit.
  return class __WorkflowCell {
  constructor(state) {
    this._state = state;
  }
  async __wfCreate({
    workflowName,
    instanceId,
    params,
    retention,
    locationHint,
    skipExisting = false,
  }) {
    const storage = this._state.storage;
    if (params !== undefined) __wfCheckValue(params, "the workflow params");
    const result = transactionSync(storage, (transaction) => {
      let meta = transaction.kv.get("__wf.meta");
      if (meta !== undefined && expireTerminal(transaction, meta, Date.now())) {
        meta = undefined;
      }
      if (meta !== undefined && skipExisting) return { id: instanceId, created: false };
      if (meta !== undefined) {
        throw __wfError(
          `instance ${JSON.stringify(instanceId)} already exists with status ` +
            JSON.stringify(meta.status),
        );
      }
      const generation = crypto.randomUUID();
      transaction.kv.put("__wf.meta", {
        workflowName,
        instanceId,
        params,
        retention,
        ...(locationHint === undefined ? {} : { locationHint }),
        generation,
        createdMs: Date.now(),
        status: "queued",
      });
      // The metadata and alarm are one SQLite commit. A committed creation
      // therefore always has the wake that can start or recover its drive.
      transaction.setAlarm(Date.now());
      /*__CELLD_TEST_WORKFLOW_META_CREATED__*/
      return { id: instanceId, created: true };
    });
    return result;
  }
  async __wfStatus() {
    const meta = transactionSync(this._state.storage, (transaction) => {
      const current = transaction.kv.get("__wf.meta");
      if (current === undefined) return undefined;
      return expireTerminal(transaction, current, Date.now()) ? undefined : current;
    });
    // A cell exists on first address like any cell, so an absent ledger is
    // the only honest "no such instance" signal. Inventing an instance here
    // would turn every typo into an empty workflow.
    if (meta === undefined) throw __wfError("instance does not exist");
    const status = { status: meta.status, rollback: null };
    if (meta.error !== undefined) status.error = meta.error;
    if (meta.output !== undefined) status.output = meta.output;
    return status;
  }
  async __wfDelete() {
    const storage = this._state.storage;
    const deleted = transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) return false;
      if (expireTerminal(transaction, meta, Date.now())) return false;
      clearInstance(transaction);
      return true;
    });
    // Throw after the transaction commits. An expiry discovered here must
    // keep its cleanup even though delete() reports that the instance is gone.
    if (!deleted) throw __wfError("instance does not exist");
    // A callback can still be awaiting application I/O when deletion lands.
    // Reset the object after the deletion commit so that callback cannot
    // recreate an old-generation ledger entry after delete() reports success.
    this._state.abort(new Error("WORKFLOW_INSTANCE_DELETED"));
  }
  async __wfPause() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (__wfTerminal(meta.status) || meta.status === "paused" ||
          meta.status === "waitingForPause") return;
      if (meta.status === "running") {
        meta.status = "waitingForPause";
        // A drive lost after this commit must re-enter and finish the pause.
        transaction.setAlarm(Date.now());
      } else {
        meta.status = "paused";
        meta.pausedMs = Date.now();
        transaction.deleteAlarm();
      }
      transaction.kv.put("__wf.meta", meta);
    });
  }
  async __wfResume() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (meta.status === "waitingForPause") {
        meta.status = "running";
        transaction.kv.put("__wf.meta", meta);
        transaction.setAlarm(Date.now());
        return;
      }
      if (meta.status !== "paused") {
        throw __wfError(
          `cannot resume an instance with status ${JSON.stringify(meta.status)}`,
        );
      }
      const offset = Math.max(0, Date.now() - (meta.pausedMs ?? Date.now()));
      for (const [key, record] of transaction.kv.list({
        prefix: __wfLedgerPrefix(meta.generation) + "step.",
      })) {
        if (record.status === "retrying") record.nextAt += offset;
        if (record.status === "sleeping" || record.status === "waiting") {
          record.deadline += offset;
        }
        transaction.kv.put(key, record);
      }
      delete meta.pausedMs;
      meta.status = "queued";
      transaction.kv.put("__wf.meta", meta);
      transaction.setAlarm(Date.now());
    });
  }
  async __wfRestart(options) {
    const checked = __wfRestartOptions(options);
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      const oldPrefix = __wfLedgerPrefix(meta.generation);
      let targetOrdinal;
      if (checked.from !== undefined) {
        const expectedKind = checked.from.type === "waitForEvent"
          ? "event"
          : checked.from.type;
        let occurrence = 0;
        const history = [...transaction.kv.list({ prefix: oldPrefix + "step." })]
          .filter(([, record]) => Number.isInteger(record.ordinal))
          .sort((left, right) => left[1].ordinal - right[1].ordinal);
        // The ledger key is `<prefix>step.<per-name-count>.<name>`. Derive
        // the name from it because a record stores replay state, not identity.
        for (const [key, record] of history) {
          const marker = oldPrefix + "step.";
          const suffix = key.slice(marker.length);
          const dot = suffix.indexOf(".");
          const name = dot < 0 ? "" : suffix.slice(dot + 1);
          if (record.kind !== expectedKind || name !== checked.from.name) continue;
          occurrence += 1;
          if (occurrence === checked.from.count) {
            targetOrdinal = record.ordinal;
            break;
          }
        }
        if (targetOrdinal === undefined) {
          throw __wfError(
            `restart() could not find ${checked.from.type} step ` +
              `${JSON.stringify(checked.from.name)} occurrence ${checked.from.count}`,
          );
        }
      }
      const generation = crypto.randomUUID();
      const newPrefix = __wfLedgerPrefix(generation);
      if (targetOrdinal !== undefined) {
        for (const [key, record] of transaction.kv.list({ prefix: oldPrefix + "step." })) {
          if (Number.isInteger(record.ordinal) && record.ordinal < targetOrdinal) {
            transaction.kv.put(newPrefix + key.slice(oldPrefix.length), record);
          }
        }
      }
      for (const [key] of transaction.kv.list({ prefix: oldPrefix })) {
        transaction.kv.delete(key);
      }
      meta.generation = generation;
      meta.status = "queued";
      delete meta.pausedMs;
      delete meta.output;
      delete meta.error;
      transaction.kv.put("__wf.meta", meta);
      transaction.setAlarm(Date.now());
    });
  }
  async __wfTerminate() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (__wfTerminal(meta.status)) {
        throw __wfError(
          `cannot terminate an instance with status ${JSON.stringify(meta.status)}`,
        );
      }
      meta.status = "terminated";
      __wfFinishRetention(meta, transaction);
      transaction.kv.put("__wf.meta", meta);
      /*__CELLD_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
    });
  }
  async __wfSendEvent(options) {
    const storage = this._state.storage;
    // The binding validates first to avoid an unnecessary cell call. Repeat
    // the check here because this RPC owns the durable event invariant: no
    // current or future internal caller can bypass validation before storage.
    const { type, payload } = __wfEventOptions(options);
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw __wfError("instance does not exist");
      if (__wfTerminal(meta.status)) {
        throw __wfError(
          `cannot send an event to an instance with status ${JSON.stringify(meta.status)}`,
        );
      }
      const sequenceKey = __wfLedgerPrefix(meta.generation) + "eventSeq";
      const sequence = transaction.kv.get(sequenceKey) ?? 0;
      transaction.kv.put(sequenceKey, sequence + 1);
      transaction.kv.put(__wfEventKey(meta.generation, sequence), {
        type,
        payload,
        timestampMs: Date.now(),
      });
      // Allocation, the event body, and the nudge are one commit. Parallel
      // writers cannot reuse a sequence and a crash cannot expose a partial
      // acknowledged send.
      if (meta.status !== "paused" && meta.status !== "waitingForPause") {
        transaction.setAlarm(Date.now());
      }
    });
  }
  async alarm() {
    const storage = this._state.storage;
    // One drive at a time. A sendEvent nudge (setAlarm(now)) landing
    // mid-fire replaces the firing alarm in the core, and the replacement
    // can dispatch a second alarm() into this isolate while the first drive
    // still awaits user code. Two concurrent replays would both see the
    // same incomplete steps and double-execute their callbacks. The guard
    // is isolate-local and that is sufficient: every drive for a cell runs
    // in its owner's isolate, and a takeover starts a fresh isolate with no
    // drive in flight. The nudge is not lost -- the in-flight drive folds
    // `_wfNudge` into the minimum it re-arms, and if it suspended before
    // seeing the flag, the re-arm below starts a fresh drive immediately.
    // A failed drive is not re-raised here: the engine already retries the
    // alarm that fired it.
    // A drive older than the handler budget belongs to a handler the runtime
    // already ended: it cannot finish, and waiting for it would strand the
    // instance. Fence it and start over from the ledger.
    if (this._wfDriving !== undefined &&
        Date.now() - this._wfDriveStartedMs >= __cell.handlerBudgetMs) {
      this._wfDriveToken = undefined;
      this._wfDriver.finished = true;
      this._wfDriver.clearStall();
      this._wfDriving = undefined;
      // A fenced drive never settles, so wake whoever waits on it.
      this._wfFence?.();
    }
    if (this._wfDriving !== undefined) {
      this._wfNudge = Date.now();
      await Promise.race([this._wfDriving.catch(() => {}), this._wfFenced]);
      if (this._wfNudge !== undefined) {
        this._wfNudge = undefined;
        const meta = await storage.get("__wf.meta");
        if (
          meta !== undefined && !__wfTerminal(meta.status) &&
          meta.status !== "paused" && meta.status !== "waitingForPause"
        ) {
          await storage.setAlarm(Date.now());
        }
      }
      return;
    }
    const meta = await storage.get("__wf.meta");
    // A terminal instance's pending alarm can still fire. It owns retention:
    // remove expired state, or restore the expiry wake after a stale nudge.
    if (meta === undefined) {
      await storage.deleteAlarm();
      return;
    }
    if (__wfTerminal(meta.status)) {
      transactionSync(storage, (transaction) => {
        const current = transaction.kv.get("__wf.meta");
        if (current === undefined) {
          transaction.deleteAlarm();
          return;
        }
        if (!expireTerminal(transaction, current, Date.now())) {
          transaction.setAlarm(current.expiresMs);
        }
      });
      return;
    }
    if (meta.status === "paused") {
      await storage.deleteAlarm();
      return;
    }
    if (meta.status === "waitingForPause") {
      transactionSync(storage, (transaction) => {
        const current = transaction.kv.get("__wf.meta");
        if (current === undefined || current.generation !== meta.generation ||
            current.status !== "waitingForPause") return;
        current.status = "paused";
        current.pausedMs = Date.now();
        transaction.kv.put("__wf.meta", current);
        transaction.deleteAlarm();
      });
      return;
    }
    // The fired alarm stays armed while the drive runs. The engine consumes
    // it only when this handler returns cleanly, and retries it when the
    // handler fails -- that retry is the crash safety net. Deleting it here
    // would commit the deletion durably mid-drive (durability is per SQLite
    // commit, and replication ships frames per commit), so a SIGKILL before
    // the suspend-time re-arm would strand a "running" instance with no
    // alarm and no wake entry. The suspend path re-arms explicitly, and a
    // terminal drive deletes.
    const token = {};
    this._wfDriveToken = token;
    this._wfDriveStartedMs = Date.now();
    this._wfFenced = new Promise((release) => { this._wfFence = release; });
    const driving = this._drive(meta, token);
    this._wfDriving = driving;
    try {
      await driving;
    } finally {
      if (this._wfDriving === driving) this._wfDriving = undefined;
    }
  }
  async _drive(meta, token) {
    const storage = this._state.storage;
    // The drive owns `status`, `output`, and `error`; every other piece of
    // instance state belongs to the RPCs (sendEvent's sequence lives in its
    // own key for the same reason). The gate is open at every await, so a
    // terminate can land mid-drive: re-reading before each write, and
    // writing nothing once the status is terminal, is what makes "terminate
    // wins the race" true rather than asserted. Writing back the meta this
    // drive entered with would resurrect a terminated instance as "waiting"
    // and re-arm the alarm its terminate deleted.
    const settle = (mutate) => transactionSync(storage, (transaction) => {
      const current = transaction.kv.get("__wf.meta");
      if (current === undefined || __wfTerminal(current.status) ||
          current.generation !== meta.generation ||
          token !== this._wfDriveToken) return false;
      mutate(current, transaction);
      transaction.kv.put("__wf.meta", current);
      return true;
    });
    const className = __cell.workflows[meta.workflowName];
    const cls = className === undefined ? undefined : __cf.exports[className];
    if (typeof cls !== "function" ||
        typeof (cls.prototype && cls.prototype.run) !== "function") {
      // Deploy cannot see inside the bundle, so a missing export fails
      // here, loudly, with the class and the config key named.
      settle((current, transaction) => {
        current.status = "errored";
        current.error = {
          name: "Error",
          message: className === undefined
            ? `workflow ${JSON.stringify(meta.workflowName)} is not declared ` +
              "in this deployment's `workflows`"
            : `workflow class ${JSON.stringify(className)} is not a module ` +
              "export with a run() method; export it and extend " +
              "WorkflowEntrypoint",
        };
        __wfFinishRetention(current, transaction);
        /*__CELLD_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
      });
      return;
    }
    const driver = {
      storage: undefined,
      storageFailure: undefined,
      generation: meta.generation,
      ledgerPrefix: __wfLedgerPrefix(meta.generation),
      counts: new Map(),
      ordinal: 0,
      running: 0,
      blocked: [],
      pauseRequested: false,
      finished: false,
      startedMs: Date.now(),
      // A newer drive or a fence took over this instance's token.
      fenced: () => token !== this._wfDriveToken,
      // Step callbacks started in this turn. A turn yields only after it
      // made progress, or a replay slower than the yield point never ends.
      executed: 0,
      checkQueued: false,
      stallTimer: undefined,
      clearStall() {
        if (this.stallTimer !== undefined) {
          clearTimeout(this.stallTimer);
          this.stallTimer = undefined;
        }
      },
    };
    driver.storage = __wfTrackStorageFailures(storage, driver);
    this._wfDriver = driver;
    const outcome = new Promise((resolve) => {
      driver.finish = (result) => {
        if (driver.finished) return;
        driver.finished = true;
        driver.clearStall();
        resolve(result);
      };
    });
    // Quiescence: when a step is blocked, no step callback is executing,
    // and a macrotask has passed, nothing can progress, so the invocation
    // suspends. The macrotask lets every microtask chain a completed step
    // unblocked drain first; checking on the spot would suspend an instance
    // whose next step is one `await` away from starting.
    driver.check = () => {
      if (driver.checkQueued || driver.finished) return;
      driver.checkQueued = true;
      setTimeout(() => {
        driver.checkQueued = false;
        if (driver.finished || driver.running !== 0) return;
        if (driver.pauseRequested) {
          driver.finish({ kind: "pause" });
          return;
        }
        if (driver.blocked.length > 0) {
          driver.finish({ kind: "suspend" });
          return;
        }
        // No step runs, none is blocked, and run() has not settled: it
        // awaits something that is not a step. Upstream permits that -- an
        // un-stepped `await fetch()` between steps is legal, merely
        // non-durable -- so this is not yet an error; but a promise that
        // never settles would wedge the alarm handler in silence, with the
        // instance "running" forever. A grace timer splits the two: if the
        // same nothing-can-progress state still holds when it fires, the
        // instance fails loudly. The timer is a plain in-isolate timeout,
        // not a durable alarm, on purpose: an eviction or a restart replays
        // run() from the top anyway, so losing the timer loses nothing --
        // the replay re-enters the same stall and re-arms its own grace.
        if (driver.stallTimer !== undefined) return;
        driver.stallTimer = setTimeout(() => {
          driver.stallTimer = undefined;
          if (driver.finished || driver.running !== 0 || driver.blocked.length > 0) {
            return;
          }
          driver.finish({
            kind: "error",
            error: __wfError(
              "run() has been awaiting something that is not a step for " +
                (__WF_STALL_GRACE_MS / 1000) + " seconds while no step is " +
                "running or blocked; a replay cannot resume this wait, so " +
                "wrap long async work in step.do",
            ),
          });
        }, __WF_STALL_GRACE_MS);
      }, 0);
    };
    if (
      meta.status !== "running" &&
      !(await settle((current) => {
        current.status = "running";
      }))
    ) {
      return;
    }
    const step = __wfMakeStep(driver);
    const event = {
      payload: meta.params,
      timestamp: new Date(meta.createdMs),
      instanceId: meta.instanceId,
      workflowName: meta.workflowName,
    };
    // ExecutionContext-shaped, as the WorkflowEntrypoint constructor
    // documents upstream.
    const ctx = {
      waitUntil: __registerWaitUntil,
      passThroughOnException() {},
    };
    (async () => new cls(ctx, __cell.env).run(event, step))().then(
      (value) => driver.finish({ kind: "complete", value }),
      (error) => driver.finish({ kind: "error", error }),
    );
    /*__CELLD_TEST_WORKFLOW_AFTER_RUN_STARTED__*/
    let result = await outcome;
    // The workflow can catch a rejected step promise, but it cannot turn an
    // engine storage failure into a successful run. Preserve the alarm so
    // the runtime retries over the last committed ledger prefix.
    if (driver.storageFailure !== undefined) {
      throw driver.storageFailure;
    }
    const currentMeta = await storage.get("__wf.meta");
    if (
      result.kind === "pause" ||
      (currentMeta !== undefined &&
        currentMeta.generation === meta.generation &&
        currentMeta.status === "waitingForPause")
    ) {
      /*__CELLD_TEST_WORKFLOW_BEFORE_PAUSE_SETTLE__*/
      settle((current, transaction) => {
        // A resume can cancel waitingForPause after this drive selected its
        // pause result. Preserve that newer running state and its alarm, or
        // this stale settlement strands an acknowledged resume as paused.
        if (current.status !== "waitingForPause") return;
        current.status = "paused";
        current.pausedMs = Date.now();
        transaction.deleteAlarm();
      });
      return;
    }
    if (result.kind === "suspend") {
      let at = Math.min(...driver.blocked.map((entry) => entry.at));
      // A nudge that landed mid-drive must not wait out the pending
      // deadline. It is visible in one of two places: getAlarm(), when the
      // nudge re-armed and no second alarm dispatched yet, or `_wfNudge`,
      // when a second alarm() already entered and parked on the drive
      // guard -- its dispatch consumed the armed alarm, so getAlarm()
      // alone would miss it.
      const nudge = await storage.getAlarm();
      if (nudge !== null) at = Math.min(at, nudge);
      if (this._wfNudge !== undefined) {
        at = Math.min(at, this._wfNudge);
        this._wfNudge = undefined;
      }
      // A yield continues at once and is not a wait: the instance still
      // runs, and `status()` says so.
      const yielded = driver.blocked.every((entry) => entry.kind === "yield");
      settle((current, transaction) => {
        current.status = yielded ? "running" : "waiting";
        transaction.setAlarm(at);
      });
      // The explicit re-arm replaces the alarm that fired this drive.
      // Durability is per SQLite commit, not per turn: a crash can persist
      // any prefix of this invocation's ledger writes, and the unconsumed
      // fired alarm is what re-drives the replay over whatever prefix
      // survived. A terminated instance re-arms nothing; its leftover
      // alarm fires once, sees the terminal status, and retires itself.
      return;
    }
    if (result.kind === "complete") {
      try {
        if (result.value !== undefined) {
          __wfCheckValue(result.value, "the run() return value");
        }
      } catch (error) {
        result = { kind: "error", error };
      }
      if (result.kind === "complete") {
        // Keep settlement outside the value-validation catch. A storage
        // failure must escape the alarm handler so the engine retries the
        // still-armed drive; converting it to a user error would consume the
        // alarm and make a transient commit failure terminal.
        settle((current, transaction) => {
          current.status = "complete";
          if (result.value !== undefined) current.output = result.value;
          // The terminal commit installs the expiry wake with the retained
          // state, so a crash can expose neither without the other.
          __wfFinishRetention(current, transaction);
          /*__CELLD_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
        });
        return;
      }
    }
    settle((current, transaction) => {
      current.status = "errored";
      current.error = __wfErrorRecord(result.error);
      __wfFinishRetention(current, transaction);
      /*__CELLD_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
    });
  }
  };
})();
__runtimeClass("__Workflow", __WorkflowCell);

class NonRetryableError extends Error {
  constructor(message, name = "NonRetryableError") {
    super(message);
    this.name = name;
  }
}
// Backing object for the `cloudflare:workflows` builtin module.
__celld.__cfWorkflows = { NonRetryableError };
// `celld:python`, imported only by the Python Worker bundle.
__celld.__pythonHost = {
  condemnIsolate: (reason) => __isolate_condemn(String(reason)),
};

const __wfValidInstanceId = (id) =>
  typeof id === "string" && id.length >= 1 && id.length <= 100 &&
  __WF_NAME_RE.test(id);
const __wfCreateOptions = (options, what, validateParams = true) => {
  if (!__wfOwnObject(options)) {
    throw __wfError(`${what} needs an object`);
  }
  const retention = __wfRetentionOptions(options.retention, what);
  const locationHint = __wfLocationHint(options.locationHint, what);
  const id = options.id === undefined ? crypto.randomUUID() : options.id;
  if (!__wfValidInstanceId(id)) {
    throw __wfError(
      `invalid instance id ${JSON.stringify(id)}: use letters, digits, ` +
        "\"-\" and \"_\" (not starting with \"-\"), at most 100 characters",
    );
  }
  if (validateParams && options.params !== undefined) {
    // The cell repeats this serialization check because it owns the durable
    // create invariant. A single create rejects before it addresses the cell.
    __wfCheckValue(options.params, "the workflow params");
  }
  return { id, params: options.params, retention, locationHint };
};

// Named so SDKs that sniff a binding by `constructor.name` recognise it.
class WorkflowInstance {
  constructor(workflowName, id) {
    Object.defineProperty(this, "_workflowName", { value: workflowName });
    this.id = id;
  }
  // Resolved per call rather than cached: a cell can move between calls.
  get _stub() {
    // The reserved class is script-scoped (`deploy::workflow_class`), because
    // a workflow instance is: two co-hosted scripts must not share one entry
    // in the deployment's flat class registry. `__cell.script` is injected
    // before any binding runs, so this resolves at call time.
    return __cell.makeNamespace("__Workflow." + __cell.script)
      .getByName(this._workflowName + "/" + this.id);
  }
  async status() {
    return await this._stub.__wfStatus();
  }
  async terminate(options) {
    if (options && options.rollback) {
      throw __wfError(
        "terminate({rollback: true}) is not implemented in celld; step " +
          "rollbackOptions are not implemented, so no handler could run",
      );
    }
    await this._stub.__wfTerminate();
  }
  async sendEvent(options) {
    await this._stub.__wfSendEvent(__wfEventOptions(options));
  }
  async pause() {
    await this._stub.__wfPause();
  }
  async resume() {
    await this._stub.__wfResume();
  }
  async restart(options) {
    await this._stub.__wfRestart(__wfRestartOptions(options));
  }
  async delete() {
    try {
      await this._stub.__wfDelete();
    } catch (error) {
      // The deletion commit resets an active Workflow cell so an in-flight
      // callback cannot put old ledger state back. That reset rejects this
      // RPC with its private completion marker; it is the successful path.
      if (!String(error && error.message || error).includes("WORKFLOW_INSTANCE_DELETED")) {
        throw error;
      }
    }
  }
}

class Workflow {
  constructor(workflowName) {
    Object.defineProperty(this, "_workflowName", { value: workflowName });
  }
  async _create(options, skipExisting) {
    const { id, params, retention, locationHint } = options;
    const instance = new WorkflowInstance(this._workflowName, id);
    const result = await instance._stub.__wfCreate({
      workflowName: this._workflowName,
      instanceId: id,
      params,
      retention,
      locationHint,
      skipExisting,
    });
    return result.created ? instance : undefined;
  }
  async create(options = {}) {
    return await this._create(__wfCreateOptions(options, "create()"), false);
  }
  async createBatch(batch) {
    if (!Array.isArray(batch)) {
      throw __wfError("createBatch() needs an array of create options");
    }
    if (batch.length > 100) {
      throw __wfError(
        `createBatch() accepts at most 100 instances, got ${batch.length}`,
      );
    }
    if (batch.length === 0) {
      throw __wfError("createBatch() needs at least one instance");
    }
    // Cloudflare rejects a structural error in any item before it creates the
    // first instance, but it filters a params clone failure per item. Keep
    // these two gates separate so a bad ID stays atomic while a clone failure
    // does not suppress the valid items around it.
    const optionsList = batch.map((options, index) =>
      __wfCreateOptions(options, `createBatch() item ${index}`, false));
    const creatable = [];
    for (const options of optionsList) {
      let encoded;
      try {
        if (options.params !== undefined) {
          encoded = __wfEncodeValue(options.params, "the workflow params");
        }
      } catch {
        continue;
      }
      if (encoded !== undefined) {
        __wfCheckEncodedValue(encoded, "the workflow params");
      }
      creatable.push(options);
    }
    const created = [];
    for (const options of creatable) {
      const instance = await this._create(options, true);
      if (instance !== undefined) created.push(instance);
    }
    return created;
  }
  async get(id) {
    if (!__wfValidInstanceId(id)) {
      throw __wfError(`invalid instance id ${JSON.stringify(id)}`);
    }
    const instance = new WorkflowInstance(this._workflowName, id);
    // The cell exists on first address like any cell, but get() must not
    // mint an instance for a typo: an id with no ledger rejects here.
    await instance._stub.__wfStatus();
    return instance;
  }
  async deleteBatch(instanceIds) {
    if (!Array.isArray(instanceIds)) {
      throw __wfError("deleteBatch() needs an array of instance ids");
    }
    if (instanceIds.length < 1 || instanceIds.length > 100) {
      throw __wfError(
        `deleteBatch() accepts 1 to 100 instance ids, got ${instanceIds.length}`,
      );
    }
    for (const id of instanceIds) {
      if (!__wfValidInstanceId(id)) {
        throw __wfError(`invalid instance id ${JSON.stringify(id)}`);
      }
    }
    const uniqueIds = [...new Set(instanceIds)];
    const settled = await Promise.allSettled(uniqueIds.map(async (id) => {
      const instance = new WorkflowInstance(this._workflowName, id);
      await instance.delete();
    }));
    const results = new Map(uniqueIds.map((id, index) => [id, settled[index]]));
    const output = { deleted: [], errors: [] };
    for (const id of instanceIds) {
      const result = results.get(id);
      if (result.status === "fulfilled") {
        output.deleted.push({ id });
        continue;
      }
      const notFound = String(result.reason && result.reason.message || result.reason)
        .includes("instance does not exist");
      output.errors.push({
        id,
        code: notFound ? 10400 : 10001,
        message: notFound
          ? "workflows.api.error.instance.not_found"
          : "workflows.api.error.internal_server",
      });
    }
    return output;
  }
}

const __makeWorkflow = __celld.__makeWorkflow =
  (workflowName) => new Workflow(workflowName);
// `cloudflare:workers` module surface. The DO base class sets ctx/env the
// way `class X extends DurableObject` expects; env aliases the cell env.
const __cf = __celld.__cf = {
  DurableObject: class DurableObject {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  // The enumerable function-valued brand makes V8's structured clone
  // fail on every RpcTarget instance, forcing it off the silent
  // plain-clone path and into the stub lift (Workerd rejects these
  // from plain serialization outright).
  RpcTarget: class RpcTarget {
    constructor() {
      Object.defineProperty(this, "__celldRpcTarget", {
        value: __rpcNoClone, enumerable: true,
      });
    }
  },
  // Named entrypoint for `[[services]]` with `entrypoint = "Name"`.
  WorkerEntrypoint: class WorkerEntrypoint {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  // Base class for `workflows` classes. The reserved workflow cell
  // instantiates a subclass on every replay with an ExecutionContext-shaped
  // ctx -- never the cell's own DurableObjectState, which would hand user
  // code the ledger that replays it.
  WorkflowEntrypoint: class WorkflowEntrypoint {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  // `new RpcStub(target)` wraps any local object or function in a
  // loopback stub; the constructor returns the proxy, so instanceof
  // works through __makeStub's getPrototypeOf trap.
  RpcStub: class RpcStub {
    constructor(target) {
      if (target === null ||
          (typeof target !== "object" && typeof target !== "function"))
        throw new TypeError(
          "RpcStub requires an object or function.");
      return __makeStub(
        __newEntry(target), typeof target === "function");
    }
  },
  RpcPromise: class RpcPromise extends Promise {},
  RpcProperty: class RpcProperty {},
  ServiceStub: class ServiceStub {},
  // `import { waitUntil } from "cloudflare:workers"`: register into
  // the current event or extend its active background work. Outside either
  // lifetime this is Workerd's global-scope error.
  waitUntil(promise) {
    if (!__wait_until_active())
      throw new Error(
        "Disallowed operation called within global scope.");
    __registerWaitUntil(promise);
  },
  exports: {},
  get env() { return __cell.env; },
};
// Proxy standing in for unsupported node:*/cloudflare:* builtins. Property
// walks stay inert -- real bundles reference these at module scope, and
// evaluation must not crash on a builtin the fetch path never exercises --
// but a call or construct throws: the compat contract is "reject at first
// use", and the old silent pass-through turned a missing builtin into a
// wrong result far from the cause. Memoized by dotted path so repeated
// reads keep identity (`mod.foo === mod.foo`).
const __stubCache = new Map();
const __nodeStubFor = __celld.__nodeStubFor = (path) => {
  let stub = __mapGet(__stubCache, path);
  if (stub) return stub;
  stub = new Proxy(function () {}, {
    get: (_t, p) => {
      // Never masquerade as a thenable. `await` probes `.then`; returning
      // a callable here creates a promise that can never settle.
      if (p === "then") return undefined;
      // coerce cleanly in string/number contexts so evaluation never throws
      if (p === Symbol.toPrimitive || p === "toString" || p === "valueOf")
        return () => "";
      if (p === Symbol.toStringTag) return "NodeStub";
      if (p === Symbol.iterator) return function* () {};
      if (typeof p !== "string") return undefined;
      return __nodeStubFor(path + "." + p);
    },
    apply() { throw new Error(path + " is not implemented in celld"); },
    construct() { throw new Error(path + " is not implemented in celld"); },
  });
  __mapSet(__stubCache, path, stub);
  return stub;
};
__celld.__nodeStub = __nodeStubFor("node builtin");
if (!globalThis.Event) {
  globalThis.Event = class Event {
    // Private fields: stored in the object itself, so an Event costs no
    // side allocation and no defineProperty call at construction. The
    // public members are accessors because the DOM standard makes them
    // read-only; EventTarget drives them through _begin/_end.
    #type; #bubbles; #cancelable; #composed;
    #defaultPrevented = false;
    #eventPhase = 0;
    #target; #currentTarget; #path;
    #stop = false; #stopImmediate = false; #dispatching = false;
    // Workerd: events the runtime delivers are trusted; events a
    // script constructs and dispatches itself are not.
    #trusted = false;
    constructor(type, init = {}) {
      if (arguments.length === 0)
        throw new TypeError(
          "Failed to construct 'Event': 1 argument required, but only " +
          "0 present.");
      if (init !== undefined && init !== null &&
          typeof init !== "object")
        throw new TypeError(
          "Failed to construct 'Event': The provided value is not of " +
          "type 'EventInit'.");
      const options = init || {};
      // Template interpolation, not String(): it must throw for a
      // Symbol, which String() would happily format.
      this.#type = `${type}`;
      this.#bubbles = !!options.bubbles;
      this.#cancelable = !!options.cancelable;
      this.#composed = !!options.composed;
    }
    get type() { return this.#type; }
    get bubbles() { return this.#bubbles; }
    get cancelable() { return this.#cancelable; }
    get composed() { return this.#composed; }
    get defaultPrevented() { return this.#defaultPrevented; }
    get eventPhase() { return this.#eventPhase; }
    get target() { return this.#target; }
    get currentTarget() { return this.#currentTarget; }
    get isTrusted() { return this.#trusted; }
    get timeStamp() { return 0; }
    get returnValue() { return !this.#defaultPrevented; }
    // The one writable member, per the DOM standard.
    get cancelBubble() { return this.#stop; }
    set cancelBubble(value) { if (value) this.#stop = true; }
    composedPath() { return this.#path ? this.#path.slice() : []; }
    preventDefault() {
      if (this.#cancelable) this.#defaultPrevented = true;
    }
    stopPropagation() { this.#stop = true; }
    stopImmediatePropagation() {
      this.#stop = true;
      this.#stopImmediate = true;
    }
    // Internal dispatch hooks used by EventTarget.
    get _dispatching() { return this.#dispatching; }
    get _stopImmediate() { return this.#stopImmediate; }
    _trust() { this.#trusted = true; }
    _begin(target) {
      this.#dispatching = true;
      this.#target = target;
      this.#currentTarget = target;
      this.#eventPhase = 2; // AT_TARGET
      this.#path = [target];
      this.#stop = false;
      this.#stopImmediate = false;
    }
    // Workerd leaves currentTarget set after dispatch (the DOM standard
    // nulls it); only the phase is reset.
    _end() {
      this.#eventPhase = 0;
      this.#dispatching = false;
    }
  };
  {
    const phases = {
      NONE: 0, CAPTURING_PHASE: 1, AT_TARGET: 2, BUBBLING_PHASE: 3,
    };
    for (const [name, value] of Object.entries(phases)) {
      const d = { value, writable: false, enumerable: true,
        configurable: false };
      Object.defineProperty(globalThis.Event, name, d);
      Object.defineProperty(globalThis.Event.prototype, name, d);
    }
  }
}
if (!globalThis.CustomEvent) {
  globalThis.CustomEvent = class CustomEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.detail = init.detail === undefined ? null : init.detail;
    }
  };
}
if (!globalThis.ExtendableEvent) {
  // Exists as a type but is not constructable from user code.
  globalThis.ExtendableEvent = class ExtendableEvent extends Event {
    constructor() {
      throw new TypeError("Illegal constructor");
    }
  };
}
// An event-handler IDL attribute occupies one listener-list position. Replacing
// its callback must retain that position, or listeners added after `onabort`
// run before it and observe an order that differs from the web platform.
const __eventHandlerEntry = Symbol("eventHandlerEntry");
const __getEventHandler = (target, type) =>
  (target._listeners.get(type) || [])
    .find((entry) => entry[__eventHandlerEntry])?.callback ?? null;
const __setEventHandler = (target, type, callback) => {
  const list = target._listeners.get(type) || [];
  const entry = list.find((item) => item[__eventHandlerEntry]);
  if (typeof callback !== "function") {
    if (entry) list.splice(list.indexOf(entry), 1);
    return;
  }
  if (entry) {
    entry.callback = callback;
  } else {
    list.push({ callback, once: false, [__eventHandlerEntry]: true });
    target._listeners.set(type, list);
  }
};
if (!globalThis.EventTarget) {
  globalThis.EventTarget = class EventTarget {
    constructor() { this._listeners = new Map(); }
    addEventListener(type, callback, options = {}) {
      if (callback === null || callback === undefined) return;
      if (typeof callback !== "function" &&
          typeof callback.handleEvent !== "function")
        throw new TypeError(
          "Failed to execute 'addEventListener' on 'EventTarget': " +
          "parameter 2 is not of type 'EventListener'.");
      const object = typeof options === "object" && options !== null;
      // Capture and passive are accepted for portability but must be
      // false: Cells dispatches only at the target, so honouring them
      // would silently change ordering.
      if (object ? options.capture || options.passive : !!options)
        throw new TypeError(
          "Cells does not support the 'capture' or 'passive' options " +
          "on addEventListener().");
      const signal = object ? options.signal : undefined;
      if (signal && signal.aborted) return;
      const key = String(type);
      const list = this._listeners.get(key) || [];
      if (list.some((e) => e.callback === callback)) return;
      list.push({ callback, once: object && !!options.once });
      this._listeners.set(key, list);
      if (signal)
        signal.addEventListener("abort", () =>
          this.removeEventListener(key, callback), { once: true });
    }
    removeEventListener(type, callback, options = {}) {
      const object = typeof options === "object" && options !== null;
      if (object ? options.capture : !!options)
        throw new TypeError(
          "Cells does not support the 'capture' option on " +
          "removeEventListener().");
      const list = this._listeners.get(String(type));
      if (!list) return;
      const index = list.findIndex((e) => e.callback === callback);
      if (index >= 0) list.splice(index, 1);
    }
    dispatchEvent(event) {
      if (!(event instanceof Event))
        throw new TypeError("argument is not an Event");
      if (event._dispatching)
        throw new DOMException(
          "The event is already being dispatched.",
          "InvalidStateError");
      event._begin(this);
      // Copy: a listener may add or remove listeners mid-dispatch.
      for (const item of (this._listeners.get(event.type) || []).slice()) {
        if (event._stopImmediate) break;
        if (item.once)
          this.removeEventListener(event.type, item.callback);
        try {
          if (typeof item.callback === "function")
            item.callback.call(this, event);
          else item.callback.handleEvent(event);
        } catch (error) {
          if (typeof this[__listenerFailed] !== "function") throw error;
          this[__listenerFailed](error);
        }
      }
      const handler = this["on" + event.type];
      const hasEventHandler = (this._listeners.get(event.type) || [])
        .some((item) => item[__eventHandlerEntry]);
      if (!hasEventHandler && !event._stopImmediate &&
          typeof handler === "function") {
        try {
          handler.call(this, event);
        } catch (error) {
          if (typeof this[__listenerFailed] !== "function") throw error;
          this[__listenerFailed](error);
        }
      }
      event._end();
      return !event.defaultPrevented;
    }
  };
}
// The global scope is itself an EventTarget.
if (typeof globalThis.addEventListener !== "function") {
  const globalTarget = new EventTarget();
  for (const name of
    ["addEventListener", "removeEventListener", "dispatchEvent"])
    globalThis[name] = globalTarget[name].bind(globalTarget);
}
if (!globalThis.MessageEvent) {
  globalThis.MessageEvent = class MessageEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.data = init.data;
      this.origin = String(init.origin || "");
      this.lastEventId = String(init.lastEventId || "");
    }
  };
}
if (!globalThis.CloseEvent) {
  globalThis.CloseEvent = class CloseEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.code = Number(init.code || 0);
      // `reason` is a USVString: a lone surrogate becomes U+FFFD rather than
      // travelling as an unpaired code unit.
      this.reason = String(init.reason || "").toWellFormed
        ? String(init.reason || "").toWellFormed()
        : String(init.reason || "").replace(
          /[\uD800-\uDFFF]/g,
          (unit, index, whole) => {
            const code = unit.charCodeAt(0);
            const next = whole.charCodeAt(index + 1);
            const prev = whole.charCodeAt(index - 1);
            const paired = code <= 0xDBFF
              ? next >= 0xDC00 && next <= 0xDFFF
              : prev >= 0xD800 && prev <= 0xDBFF;
            return paired ? unit : "\uFFFD";
          },
        );
      this.wasClean = !!init.wasClean;
    }
  };
}
if (!globalThis.DOMException) {
  globalThis.DOMException = class DOMException extends Error {
    constructor(message = "", name = "Error") { super(message); this.name = name; }
  };
  // WebIDL legacy code constants, enumerable on both the interface
  // object and its prototype, in spec order.
  {
    const codes = [
      ["INDEX_SIZE_ERR", 1], ["DOMSTRING_SIZE_ERR", 2],
      ["HIERARCHY_REQUEST_ERR", 3], ["WRONG_DOCUMENT_ERR", 4],
      ["INVALID_CHARACTER_ERR", 5], ["NO_DATA_ALLOWED_ERR", 6],
      ["NO_MODIFICATION_ALLOWED_ERR", 7], ["NOT_FOUND_ERR", 8],
      ["NOT_SUPPORTED_ERR", 9], ["INUSE_ATTRIBUTE_ERR", 10],
      ["INVALID_STATE_ERR", 11], ["SYNTAX_ERR", 12],
      ["INVALID_MODIFICATION_ERR", 13], ["NAMESPACE_ERR", 14],
      ["INVALID_ACCESS_ERR", 15], ["VALIDATION_ERR", 16],
      ["TYPE_MISMATCH_ERR", 17], ["SECURITY_ERR", 18],
      ["NETWORK_ERR", 19], ["ABORT_ERR", 20],
      ["URL_MISMATCH_ERR", 21], ["QUOTA_EXCEEDED_ERR", 22],
      ["TIMEOUT_ERR", 23], ["INVALID_NODE_TYPE_ERR", 24],
      ["DATA_CLONE_ERR", 25],
    ];
    for (const [name, value] of codes) {
      const d = { value, writable: false, enumerable: true,
        configurable: false };
      Object.defineProperty(globalThis.DOMException, name, d);
      Object.defineProperty(globalThis.DOMException.prototype, name, d);
    }
    // The legacy `code` member maps the error name to its constant, per
    // WebIDL; names outside the table (and every modern name) are 0.
    const legacy = {
      IndexSizeError: 1, HierarchyRequestError: 3, WrongDocumentError: 4,
      InvalidCharacterError: 5, NoModificationAllowedError: 7,
      NotFoundError: 8, NotSupportedError: 9, InUseAttributeError: 10,
      InvalidStateError: 11, SyntaxError: 12, InvalidModificationError: 13,
      NamespaceError: 14, InvalidAccessError: 15, TypeMismatchError: 17,
      SecurityError: 18, NetworkError: 19, AbortError: 20,
      URLMismatchError: 21, QuotaExceededError: 22, TimeoutError: 23,
      InvalidNodeTypeError: 24, DataCloneError: 25,
    };
    Object.defineProperty(globalThis.DOMException.prototype, "code", {
      get() { return legacy[this.name] ?? 0; },
      enumerable: true, configurable: true,
    });
  }
}
if (!globalThis.AbortSignal) {
  const __abortBrand = Symbol("abortSignal");
  globalThis.AbortSignal = class AbortSignal extends EventTarget {
    // The Headers/Blob clone-poisoning brand: V8's structured
    // clone throws on functions, so a live signal reaches the
    // RPC lift instead of silently flattening to plain data.
    constructor() {
      // Per spec AbortSignal has no constructor: it is only reachable
      // through AbortController, AbortSignal.abort/timeout/any. The internal
      // paths pass the brand to get past this.
      if (arguments[0] !== __abortBrand) {
        throw new TypeError("Illegal constructor");
      }
      super();
      this.aborted = false;
      this.reason = undefined;
      this.__celldHost = __rpcNoClone;
    }
    throwIfAborted() { if (this.aborted) throw this.reason; }
    static abort(reason = new DOMException("The operation was aborted", "AbortError")) {
      const c = new AbortController(); c.abort(reason); return c.signal;
    }
    static timeout(ms) {
      const c = new AbortController();
      __wsetAdd(__timeoutSignals, c.signal);
      __abortAfter(c, ms);
      return c.signal;
    }
    static any(signals) {
      const c = new AbortController();
      for (const signal of signals) {
        if (signal.aborted) { c.abort(signal.reason); break; }
        signal.addEventListener("abort", () => c.abort(signal.reason), { once: true });
      }
      return c.signal;
    }
  };
  Object.defineProperty(globalThis.AbortSignal.prototype, "onabort", {
    configurable: true,
    enumerable: true,
    get() {
      if (!(this instanceof globalThis.AbortSignal))
        throw new TypeError("Illegal invocation");
      return __getEventHandler(this, "abort");
    },
    set(value) {
      if (!(this instanceof globalThis.AbortSignal))
        throw new TypeError("Illegal invocation");
      __setEventHandler(this, "abort", value);
    },
  });
  globalThis.AbortController = class AbortController {
    constructor() { this.signal = new AbortSignal(__abortBrand); }
    abort(reason = new DOMException("The operation was aborted", "AbortError")) {
      __abortSignal(this.signal, reason);
    }
  };
}
if (!globalThis.Blob) {
  // Same clone-poisoning brand as Headers: an enumerable
  // function-valued property makes V8's structured clone throw, so
  // a Blob reaches the RPC lift instead of silently flattening.
  const __blobNoClone = () => {};
  globalThis.Blob = class Blob {
    constructor(parts = [], options = {}) {
      // size is assigned before type so both land in the order the
      // inspect output below reports them.
      if (options && options.endings !== undefined)
        throw new Error(
          "The 'endings' field on 'Options' is not implemented.");
      this.size = 0;
      // A type outside U+0020..U+007E is not a valid MIME type and is
      // dropped rather than stored.
      const rawType = String(options.type || "");
      this.type = /^[\u0020-\u007e]*$/.test(rawType)
        ? rawType.toLowerCase() : "";
      this.__celldHost = __blobNoClone;
      // Two passes. First convert every part in order -- string
      // conversion runs user code (Symbol.toPrimitive), which may
      // resize a backing buffer. Buffers and views are carried through
      // as-is so a length-tracking view is measured *after* those side
      // effects, matching Workerd. Then allocate once and copy.
      //
      // The previous shape pushed every byte into a plain array with a
      // spread, costing roughly 8x the memory and exceeding the
      // argument limit on multi-megabyte parts.
      const sources = [];
      for (const part of parts) {
        if (part instanceof Blob) sources.push(part._bytes);
        else if (part instanceof ArrayBuffer ||
                 ArrayBuffer.isView(part)) sources.push(part);
        else sources.push(new TextEncoder().encode(String(part)));
      }
      const chunks = sources.map((source) =>
        source instanceof Uint8Array ? source
          : source instanceof ArrayBuffer ? new Uint8Array(source)
            : new Uint8Array(
              source.buffer, source.byteOffset, source.byteLength));
      let total = 0;
      for (const chunk of chunks) total += chunk.byteLength;
      const LIMIT = 134217728;
      if (total > LIMIT)
        throw new RangeError(
          `Blob size ${total} exceeds limit ${LIMIT}`);
      const bytes = new Uint8Array(total);
      let offset = 0;
      for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
      }
      // Non-enumerable: the backing store is not part of the object's
      // observable shape (inspect, JSON, spread).
      Object.defineProperty(this, "_bytes", {
        value: bytes, writable: true, configurable: true,
      });
      this.size = total;
    }
    async arrayBuffer() { return this._bytes.slice().buffer; }
    async bytes() { return this._bytes.slice(); }
    async text() { return new TextDecoder().decode(this._bytes); }
    stream() {
      const bytes = this._bytes;
      return new ReadableStream({
        start(controller) {
          if (bytes.byteLength) controller.enqueue(bytes.slice());
          controller.close();
        },
      });
    }
    [Symbol.for("nodejs.util.inspect.custom")]() {
      return `Blob { size: ${this.size}, type: '${this.type}' }`;
    }
    slice(start = 0, end = this.size, type = "") {
      const norm = (n, fallback) => {
        n = n === undefined ? fallback : Number(n);
        return n < 0 ? Math.max(this.size + n, 0) : Math.min(n, this.size);
      };
      const a = norm(start, 0), b = norm(end, this.size);
      return new Blob(
        [this._bytes.subarray(a, Math.max(a, b))], { type });
    }
    get [Symbol.toStringTag]() { return "Blob"; }
  };
}
if (!globalThis.File) {
  // WebIDL-ish per Workerd: name is required, name/lastModified are
  // brand-checked prototype getters (enumerable, matching the
  // workers_api_getters_setters_on_prototype flag), and lastModified
  // coerces via ToNumber (throws for BigInt), NaN becoming 0.
  globalThis.File = class File extends Blob {
    #name;
    #lastModified;
    constructor(parts, name, options = {}) {
      if (arguments.length < 2)
        throw new TypeError(
          "Failed to construct 'File': 2 arguments required, but " +
          `only ${arguments.length} present.`);
      super(parts, options);
      this.#name = String(name);
      const lm = options == null ? undefined : options.lastModified;
      if (lm === undefined) this.#lastModified = Date.now();
      else {
        const n = +lm; // ToNumber: throws for BigInt, like WebIDL
        this.#lastModified = Number.isFinite(n) ? Math.trunc(n) : 0;
      }
    }
    get name() { return this.#name; }
    get lastModified() { return this.#lastModified; }
    get [Symbol.toStringTag]() { return "File"; }
    [Symbol.for("nodejs.util.inspect.custom")]() {
      return `File { name: '${this.name}', ` +
        `lastModified: ${this.lastModified}, size: ${this.size}, ` +
        `type: '${this.type}' }`;
    }
  };
  for (const key of ["name", "lastModified"]) {
    const desc =
      Object.getOwnPropertyDescriptor(File.prototype, key);
    desc.enumerable = true;
    Object.defineProperty(File.prototype, key, desc);
  }
}
if (!globalThis.FormData) {
// Byte offsets the multipart scanner compares against. A part body is
// arbitrary bytes, so every framing decision below is made on bytes.
const __CR = 13, __LF = 10, __DASH = 45;
const __bytesIndexOf = (haystack, needle, from) => {
  const last = haystack.length - needle.length;
  outer: for (let i = from; i <= last; i++) {
    for (let j = 0; j < needle.length; j++)
      if (haystack[i + j] !== needle[j]) continue outer;
    return i;
  }
  return -1;
};
// A boundary delimiter is a delimiter only at the start of a line (RFC 2046
// section 5.1.1). Searching for the bytes anywhere would let a binary part
// that happens to contain `--<boundary>` split itself, which is a corrupt
// upload rather than a parse error, so the caller never learns of it.
const __delimiterIndex = (bytes, delimiter, from) => {
  for (let at = from;;) {
    const found = __bytesIndexOf(bytes, delimiter, at);
    if (found < 0) return -1;
    if (found === 0 || bytes[found - 1] === __LF) return found;
    at = found + 1;
  }
};
// A `Content-Disposition` parameter, anchored to the start of a parameter:
// the parameter name must follow the header name or a `;`. An unanchored
// pattern found the `name=` inside `filename=`, so a part whose header wrote
// the filename first landed under the filename. The grammar does not
// constrain the parameter order, and both orders occur in the wild. Hoisted
// because the previous shape compiled a regex per parameter per part.
const __CD_NAME =
  /(?:^|;)\s*name\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;]*))/i;
const __CD_FILENAME =
  /(?:^|;)\s*filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;]*))/i;
// Body -> FormData for multipart/form-data and
// application/x-www-form-urlencoded. Kept out of the class so V8 only
// pre-parses it; the body is compiled on first actual formData() call.
//
// `bytes` is the undecoded body. A file part must reach `File` as the bytes
// that arrived: decoding the body first and slicing part bodies out of the
// string replaced every non-UTF-8 sequence with U+FFFD, and the re-encode in
// the `Blob` constructor then wrote those replacement bytes into the file.
__celld.__parseFormData = (bytes, contentType) => {
  const ct = String(contentType || "");
  if (/^\s*application\/x-www-form-urlencoded/i.test(ct)) {
    // This form is decoded as UTF-8, so a declared charset that is not UTF-8
    // cannot be honoured. Refuse rather than mis-decode.
    const charset = /;\s*charset\s*=\s*"?([^";]+)/i.exec(ct);
    if (charset && !/^utf-?8$/i.test(charset[1].trim()))
      throw new TypeError(
        `Unsupported charset "${charset[1].trim()}". FormData can only ` +
        "parse UTF-8 encoded bodies.");
    const form = new FormData();
    for (const [key, value] of new URLSearchParams(
      new TextDecoder().decode(bytes)))
      form.append(key, value);
    return form;
  }
  if (!/^\s*multipart\/form-data/i.test(ct))
    throw new TypeError(
      "Unrecognized Content-Type header value. FormData can only " +
      "parse the following MIME types: multipart/form-data, " +
      "application/x-www-form-urlencoded");
  const found = /boundary\s*=\s*(?:"([^"]*)"|([^;]+))/i.exec(ct);
  if (!found)
    throw new TypeError(
      "No boundary was found in the multipart/form-data " +
      "Content-Type header.");
  const boundary = (found[1] !== undefined ? found[1] : found[2]).trim();
  const form = new FormData();
  const delimiter = new TextEncoder().encode("--" + boundary);
  // Walk the delimiters rather than splitting on them, so that a body whose
  // framing is truncated or corrupt is refused instead of silently yielding
  // the parts that happened to parse. Only the framing is checked; a part's
  // own bytes are carried through unexamined. The preamble before the first
  // delimiter and the epilogue after the closing one are ignored.
  let cursor = __delimiterIndex(bytes, delimiter, 0);
  if (cursor < 0)
    throw new TypeError(
      "No boundary delimiter was found in the multipart/form-data body.");
  cursor += delimiter.length;
  for (;;) {
    // What follows a delimiter decides everything: "--" closes the body, a
    // line break opens another part, and anything else is malformed.
    if (bytes[cursor] === __DASH && bytes[cursor + 1] === __DASH) break;
    const lineBreak = bytes[cursor] === __CR && bytes[cursor + 1] === __LF
      ? 2
      : bytes[cursor] === __LF ? 1 : 0;
    if (lineBreak === 0)
      throw new TypeError(
        "A boundary delimiter must be followed by CRLF, LF, or \"--\".");
    cursor += lineBreak;
    const partStart = cursor;
    const next = __delimiterIndex(bytes, delimiter, partStart);
    if (next < 0)
      throw new TypeError(
        "The multipart/form-data body ended without a closing boundary " +
        "delimiter.");
    // The line break before a delimiter belongs to the delimiter, not to the
    // part it terminates.
    let chunkEnd = next;
    if (chunkEnd > partStart && bytes[chunkEnd - 1] === __LF) {
      chunkEnd -= 1;
      if (chunkEnd > partStart && bytes[chunkEnd - 1] === __CR) chunkEnd -= 1;
    }
    cursor = next + delimiter.length;
    // The headers end at the first blank line. Either line break can be CRLF
    // or a bare LF, which accepted inputs can contain.
    let headerEnd = -1, bodyStart = -1;
    for (let i = partStart; i < chunkEnd; i++) {
      const first = bytes[i] === __CR && bytes[i + 1] === __LF
        ? 2
        : bytes[i] === __LF ? 1 : 0;
      if (first === 0) continue;
      const after = i + first;
      const second = bytes[after] === __CR && bytes[after + 1] === __LF
        ? 2
        : bytes[after] === __LF ? 1 : 0;
      if (second === 0) continue;
      headerEnd = i;
      bodyStart = after + second;
      break;
    }
    if (headerEnd < 0)
      throw new TypeError(
        "A FormData part's headers must be terminated by a blank line.");
    // Part headers are text. Decoding this slice as UTF-8 keeps a non-ASCII
    // name or filename intact and cannot reach the part body.
    const rawHeaders = new TextDecoder().decode(
      bytes.subarray(partStart, headerEnd));
    const body = bytes.subarray(bodyStart, chunkEnd);
    let disposition = null;
    let type = "";
    for (const line of rawHeaders.split(/\r?\n/)) {
      const colon = line.indexOf(":");
      if (colon < 0) continue;
      const name = line.slice(0, colon).trim().toLowerCase();
      const value = line.slice(colon + 1).trim();
      if (name === "content-disposition") disposition = value;
      else if (name === "content-type") type = value;
    }
    if (disposition === null)
      throw new TypeError(
        "Content-Disposition header is required for each FormData " +
        "part.");
    const kind = disposition.split(";")[0].trim();
    if (kind.toLowerCase() !== "form-data")
      throw new TypeError(
        "Content-Disposition header for FormData part must have the " +
        "value \"form-data\", possibly followed by parameters. Got: " +
        "\"" + kind + "\"");
    const param = (pattern) => {
      const m = pattern.exec(disposition);
      if (!m) return undefined;
      const raw = m[1] !== undefined ? m[1] : (m[2] || "").trim();
      if (/\\$/.test(raw.replace(/\\\\/g, "")))
        throw new TypeError(
          "Name or filename can't end with backslash");
      return raw.replace(/\\(.)/g, "$1");
    };
    const name = param(__CD_NAME);
    if (name === undefined)
      throw new TypeError(
        "Content-Disposition header for FormData part must have a " +
        "name parameter.");
    const filename = param(__CD_FILENAME);
    // A part without a filename is an entry value, which the spec defines as a
    // string, so this one part is decoded as UTF-8. A file part keeps its
    // bytes.
    if (filename === undefined)
      form.append(name, new TextDecoder().decode(body));
    else
      form.append(
        name, new File([body], filename, { type: type || "" }));
  }
  return form;
};
  // Spec entry conversion: strings stay strings; a Blob becomes a
  // File named "blob" (or `filename`); a File is renamed only when a
  // filename is supplied.
  const __formDataValue = (value, filename) => {
    if (!(value instanceof Blob)) return String(value);
    if (value instanceof File && filename === undefined) return value;
    return new File(
      [value],
      filename === undefined ? "blob" : String(filename),
      {
        type: value.type,
        lastModified:
          value instanceof File ? value.lastModified : undefined,
      },
    );
  };
  const __FORM_DATA_NOT_STORED =
    'Could not serialize object of type "FormData". This type does not support serialization.';
  globalThis.FormData = class FormData {
    constructor() {
      this._entries = [];
      // On the form itself, so one whose prototype was taken away is refused too.
      __host_type(this, __FORM_DATA_NOT_STORED, true);
    }
    append(name, value, filename) {
      this._entries.push(
        [String(name), __formDataValue(value, filename)]);
    }
    set(name, value, filename) {
      value = __formDataValue(value, filename);
      const key = String(name);
      // Spec: replace the first match in place, keeping its position,
      // and drop any later matches.
      const first = this._entries.findIndex(([k]) => k === key);
      if (first < 0) { this._entries.push([key, value]); return; }
      this._entries[first] = [key, value];
      for (let i = this._entries.length - 1; i > first; i--)
        if (this._entries[i][0] === key) this._entries.splice(i, 1);
    }
    get(name) {
      const row = this._entries.find(([key]) => key === String(name));
      return row ? row[1] : null;
    }
    getAll(name) {
      return this._entries.filter(([key]) => key === String(name)).map(([, value]) => value);
    }
    has(name) { return this._entries.some(([key]) => key === String(name)); }
    delete(name) {
      const key = String(name);
      // Splice in place: the iterators below read the live list, so the
      // array identity must survive a delete during iteration.
      for (let i = this._entries.length - 1; i >= 0; i--)
        if (this._entries[i][0] === key) this._entries.splice(i, 1);
    }
    // Iteration is live: the iterator holds an index and re-reads the
    // entry list, so entries appended during iteration are visited and
    // an exhausted iterator resumes if entries are added later. A
    // generator cannot do this -- once it returns it is done forever.
    _iterate(pick) {
      const self = this;
      let index = 0;
      const iterator = {
        next() {
          if (index >= self._entries.length)
            return { value: undefined, done: true };
          return { value: pick(self._entries[index++]), done: false };
        },
        [Symbol.iterator]() { return iterator; },
      };
      return iterator;
    }
    entries() { return this._iterate((e) => [e[0], e[1]]); }
    keys() { return this._iterate((e) => e[0]); }
    values() { return this._iterate((e) => e[1]); }
    [Symbol.iterator]() { return this.entries(); }
    forEach(callback, thisArg) {
      if (typeof callback !== "function")
        throw new TypeError(
          "Failed to execute 'forEach' on 'FormData': parameter 1 is " +
          "not of type 'Function'.");
      for (const [key, value] of this.entries())
        callback.call(thisArg, value, key, this);
    }
  };
}
// Node's Buffer lives in src/js/node_buffer.js, compiled
// lazily (LAZY_GLOBALS / LAZY_MODULES) on first use.
if (!globalThis.ErrorEvent) {
  globalThis.ErrorEvent = class ErrorEvent extends Event {
    constructor(type, init = {}) {
      super(type, init);
      this.message = String(init.message ?? "");
      this.filename = String(init.filename ?? "");
      this.lineno = Number(init.lineno ?? 0);
      this.colno = Number(init.colno ?? 0);
      this.error = init.error;
    }
  };
}
// Web API globals a real bundle references at module scope but that the
// prelude doesn't provide. Stub as empty classes (guarded so we never
// clobber a real prelude implementation). Enough to LOAD; every name in
// this first list has a real implementation elsewhere, so the empty class
// only exists for the load-order window.
for (const n of ["WebSocket", "EventTarget", "Event", "MessageEvent",
  "CloseEvent", "ErrorEvent", "SubtleCrypto", "TransformStream",
  "ReadableStream", "WritableStream", "ReadableStreamDefaultReader",
  "WritableStreamDefaultWriter",
  "ByteLengthQueuingStrategy", "CountQueuingStrategy",
  "TextEncoderStream", "TextDecoderStream"]) {
  if (!globalThis[n]) globalThis[n] = class {};
}
// These have no implementation anywhere in celld. An empty class would
// let `new BroadcastChannel(...)` hand back an inert object that fails
// far from the cause; the compat contract is "reject at first use", so
// the name loads but construction throws. (EventSource, MessageChannel,
// and MessagePort are real; their scripts run after the harness.)
for (const n of ["BroadcastChannel", "FileReader"]) {
  if (!globalThis[n]) globalThis[n] = class {
    constructor() {
      throw new Error(n + " is not implemented in celld");
    }
  };
}
const __sockets = __celld.__sockets = new Map();
globalThis.WebSocket = class WebSocket extends EventTarget {
  // The spec names, which workerd exposes and real bundles use. celld only
  // had the READY_STATE_* aliases, which no other runtime defines.
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;
  static READY_STATE_CONNECTING = 0;
  static READY_STATE_OPEN = 1;
  static READY_STATE_CLOSING = 2;
  static READY_STATE_CLOSED = 3;
  constructor(id, protocols = [], boundTarget = null) {
    super();
    const dialed = typeof id === "string";
    // A socket bound to a Durable Object's socket behaves like a dialed one
    // in every way that matters here: the host carries its frames, so every
    // operation goes out through `__ws_*` on this id rather than to a peer
    // in this heap.
    const outbound = dialed || boundTarget !== null;
    this._outbound = outbound;
    this._boundTarget = boundTarget;
    this._bound = false;
    this._pendingClose = null;
    this._id = outbound ? __ws_alloc() : Number(id);
    this._attachment = undefined;
    this._target = null;
    this._accepted = false;
    this._hibernatable = false;
    this._pending = [];
    // The other end of an in-isolate upgrade (a WebSocketPair served
    // over a same-script service binding); frames route to it
    // directly instead of through the host connection.
    this._loopback = null;
    this.readyState = outbound ? 0 : 1;
    this._binaryType = __cell.compat?.websocketStandardBinaryType
      ? "blob"
      : "arraybuffer";
    // A server-side socket has no URL, and reports null rather than an empty
    // string -- workerd's inspect output pins this. A socket that came back
    // from an upgrade has none either: nothing in this isolate dialed it.
    this.url = dialed ? id : null;
    this.protocol = "";
    this.extensions = "";
    if (boundTarget !== null) {
      // The caller drives this socket itself, exactly as a Worker drives one
      // it opened. The host pipe is not built until `accept()`, so a
      // response passed straight back out is left alone.
      this._polled = true;
      this._target = boundTarget;
    }
    if (dialed) {
      // workerd validates the URL in the constructor and throws
      // synchronously; letting the connector reject later would surface a
      // scheme mistake as a network failure instead of a TypeError.
      let parsed;
      try {
        parsed = new URL(id);
      } catch {
        throw new DOMException(
          "WebSocket Constructor: The url is invalid.",
          "SyntaxError");
      }
      if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
        throw new DOMException(
          "WebSocket Constructor: The url scheme must be ws or wss.",
          "SyntaxError");
      }
      // A Durable Object socket is pushed events by the host so it can revive
      // a hibernated cell. A Worker socket has no cell: the isolate polls it,
      // and it lives and dies with the request, which is the lifetime
      // Cloudflare gives one too.
      const scope = __currentActorScope();
      this._polled = !scope;
      const requested = typeof protocols === "string"
        ? [protocols]
        : Array.from(protocols, String);
      for (const value of requested) {
        // RFC 6455 subprotocols are HTTP tokens; a space or separator would
        // otherwise be smuggled into the Sec-WebSocket-Protocol header.
        if (!/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/.test(value)) {
          throw new DOMException(
            `WebSocket Constructor: The subprotocol '${value}' is invalid.`,
            "SyntaxError");
        }
      }
      if (new Set(requested).size !== requested.length) {
        throw new DOMException(
          "WebSocket Constructor: The subprotocols must be unique.",
          "SyntaxError");
      }
      __mapSet(__sockets, this._id, this);
      const connection = __ws_connect(this._id, scope, id, JSON.stringify(requested));
      __registerWaitUntil(connection);
      if (this._polled) this._startPump();
      // Settled once the connection's outcome has been delivered. A refused
      // connection reaches the host's pull queue as a close frame AND rejects
      // `connection` with the reason; the pump must not report the bare close
      // before the rejection has carried that reason to the caller.
      this._connecting = connection.then((protocol) => {
        if (this.readyState === WebSocket.READY_STATE_CLOSING) {
          if (this._pendingClose) {
            const [code, reason] = this._pendingClose;
            __ws_close(this._id, code, reason);
          }
          return;
        }
        if (this.readyState !== WebSocket.READY_STATE_CONNECTING) return;
        this.protocol = protocol;
        this.readyState = WebSocket.READY_STATE_OPEN;
        this.dispatchEvent(new Event("open"));
      }, (error) => {
        // A failed dial: one `error` carrying the reason, then one `close`
        // (1006, not clean). The close is dispatched past the closed-state
        // guard, which this very handler trips, and without the generic
        // abnormal-close `error` it would otherwise add a second time.
        this._dialFailed = true;
        this.readyState = WebSocket.READY_STATE_CLOSED;
        __mapDelete(__sockets, this._id);
        this.dispatchEvent(new ErrorEvent("error", { message: String(error?.message || error), error }));
        this._dispatchClose(1006, "", false, true);
      });
    }
  }
  // The pump ends only when the socket closes, so it must NOT be registered
  // as waitUntil work: that would hold the request open for as long as the
  // socket lives, and the host reclaims an abandoned socket only once the
  // request has retired. Its `__ws_next` ops are driven while the request
  // runs and normally resolve with the host's 1001 "request ended" close.
  // They resolve as 1006 only if the sender disappears without a close frame.
  _startPump() {
    if (this._pumping) return;
    this._pumping = true;
    this._pump().catch(() => {});
  }
  // Drain the host queue for an isolate-polled socket. Each `__ws_next` is an
  // ordinary async op the request owns; a request that retires with the
  // socket still open closes it, which ends this loop with a close frame.
  async _pump() {
    for (;;) {
      const frame = await __ws_next(this._id);
      const tag = frame[0];
      const body = frame.subarray(1);
      if (tag === 0) {
        this._dispatchMessage(new TextDecoder().decode(body));
      } else if (tag === 1) {
        this._dispatchMessage(
          body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength),
        );
      } else if (tag === 2) {
        if (this.readyState === WebSocket.READY_STATE_CONNECTING) {
          this.protocol = new TextDecoder().decode(body);
          this.readyState = WebSocket.READY_STATE_OPEN;
          this.dispatchEvent(new Event("open"));
        }
      } else {
        const info = JSON.parse(new TextDecoder().decode(body));
        // A dial that fails also rejects `connection`, with the reason (an
        // egress refusal, say). Let that reach the caller first; it closes
        // the socket, and the bare close below is then a no-op.
        if (this.readyState === WebSocket.READY_STATE_CONNECTING && this._connecting) {
          await this._connecting;
        }
        this._dispatchClose(info.code, info.reason, info.wasClean);
        return;
      }
    }
  }
  // Deliver whatever this end queued before it had somewhere to send.
  _flushToPeer() {
    const peer = this._loopback;
    if (!peer) return;
    for (const frame of this._pending.splice(0)) {
      if (frame[0] === "send") {
        queueMicrotask(() => peer._dispatchMessage(frame[1]));
      } else if (frame[0] === "send-binary") {
        const data = frame[1];
        const bytes = data instanceof ArrayBuffer
          ? data
          : data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
        queueMicrotask(() => peer._dispatchMessage(bytes));
      } else {
        queueMicrotask(() => peer._dispatchClose(frame[1], frame[2], true));
      }
    }
  }
  get binaryType() { return this._binaryType; }
  // The spec ignores an unrecognised value rather than throwing.
  set binaryType(value) {
    if (value === "blob" || value === "arraybuffer") this._binaryType = value;
  }
  _assertNotTransferred() {
    if (this._transferred) {
      throw new DOMException(
        "WebSocket was returned in a response and belongs to its client",
        "InvalidStateError");
    }
  }
  accept() {
    this._assertNotTransferred();
    this._accepted = true;
    // A pair used directly, without being returned through a 101 response,
    // still has to carry frames once both ends are accepted. celld only
    // linked a pair on the upgrade path, so such a pair queued forever.
    if (this._peer && this._peer._accepted && !this._loopback) {
      this._loopback = this._peer;
      this._peer._loopback = this;
      this._flushToPeer();
      this._peer._flushToPeer();
    }
    // A socket obtained from a `fetch()` upgrade is already connected and
    // delivers nothing until it is accepted; this is where it starts.
    if (this._outbound && this.readyState === WebSocket.READY_STATE_CONNECTING) {
      // Bind before the pump: the op registers this socket's queue on this
      // thread, so the first `__ws_next` cannot run ahead of it.
      if (this._boundTarget !== null && !this._bound) {
        this._bound = true;
        __ws_bind_target(
          this._id,
          JSON.stringify(this._boundTarget),
          __currentActorScope(),
        );
      }
      this.readyState = WebSocket.READY_STATE_OPEN;
      if (this._polled) this._startPump();
    }
  }
  send(data) {
    this._assertNotTransferred();
    if (this.readyState !== WebSocket.READY_STATE_OPEN)
      throw new DOMException("WebSocket is not open", "InvalidStateError");
    const binary = data instanceof ArrayBuffer || ArrayBuffer.isView(data);
    const text = binary ? null : String(data);
    if (this._loopback) {
      const peer = this._loopback;
      const message = binary
        ? (data instanceof ArrayBuffer ? data.slice(0) : data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength))
        : text;
      queueMicrotask(() => peer._dispatchMessage(message));
      return;
    }
    // The pending queue belongs to an inbound pair socket that has been
    // accepted but not yet bound to a host transport. An outbound socket is
    // already bound -- queueing here would silently swallow its frames.
    if (!this._outbound && this._accepted && !this._target) {
      this._pending.push([binary ? "send-binary" : "send", binary ? data : text]);
      return;
    }
    if (binary) {
      const bytes = data instanceof ArrayBuffer
        ? new Uint8Array(data)
        : new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
      __ws_send_binary(this._id, bytes);
    } else {
      __ws_send(this._id, text);
    }
  }
  close(code = 1000, reason = "") {
    this._assertNotTransferred();
    [code, reason] = __wsCheckClose(code, reason);
    // Outbound sockets follow the WebSocket spec: closing a closed socket is a
    // no-op. Inbound sockets must NOT take that shortcut -- a Durable Object
    // answers a peer-initiated close from inside `webSocketClose`, by which
    // point `_dispatchClose` has already marked this side closed, and its
    // reply carries the reason the client is entitled to see.
    if (this._outbound && this.readyState === WebSocket.READY_STATE_CLOSED) {
      return;
    }
    const connecting = this.readyState === WebSocket.READY_STATE_CONNECTING;
    this.readyState = WebSocket.READY_STATE_CLOSING;
    if (this._outbound && connecting) {
      this._pendingClose = [code, reason];
      return;
    }
    if (this._outbound) {
      __ws_close(this._id, code, reason);
      return;
    }
    this.readyState = 3;
    if (this._loopback) {
      const peer = this._loopback;
      queueMicrotask(() => peer._dispatchClose(code, reason, true));
      return;
    }
    if (this._accepted && !this._target) {
      this._pending.push(["close", code, reason]);
      return;
    }
    __ws_close(this._id, code, reason);
  }
  _flushPending() {
    const pending = this._pending.splice(0);
    for (const frame of pending) {
      if (frame[0] === "send") __ws_send(this._id, frame[1]);
      else if (frame[0] === "send-binary") {
        const data = frame[1];
        const bytes = data instanceof ArrayBuffer
          ? new Uint8Array(data)
          : new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
        __ws_send_binary(this._id, bytes);
      }
      else __ws_close(this._id, frame[1], frame[2]);
    }
  }
  serializeAttachment(value) {
    // Structured clone, not JSON: Cloudflare accepts anything cloneable
    // here, so a Date must come back a Date and a Map a Map.
    this._attachment = value;
    __ws_attachment_set(this._id, __sc_encode(value));
  }
  deserializeAttachment() { return this._attachment; }
  // A listener that throws is reported and the rest still run, so the socket
  // keeps working.
  [__listenerFailed](error) {
    __reportHandlerError("WebSocket listener", error);
    __markSpanError("WebSocket listener", error);
  }
  _dispatchMessage(data) {
    if (this._binaryType === "blob" && data instanceof ArrayBuffer) {
      data = new Blob([data]);
    }
    const event = new MessageEvent("message", { data });
    event._trust();
    this.dispatchEvent(event);
  }
  _dispatchClose(code, reason, wasClean, errorAlreadyFired = false) {
    // `close` fires once. A failed dial has already set the state to closed
    // and fired its own `error`, and is let through exactly once.
    if (this._closeDispatched) return;
    if (this.readyState === WebSocket.READY_STATE_CLOSED && !this._dialFailed) return;
    this._closeDispatched = true;
    this.readyState = WebSocket.READY_STATE_CLOSED;
    __mapDelete(__sockets, this._id);
    // An abnormal closure fires `error` before `close`. Code written against
    // the standard onerror never ran otherwise, which matters most for an
    // outbound socket: its peer is a remote server that can simply vanish.
    // An abnormal closure fires `error` before `close`. Code written against
    // the standard onerror never ran otherwise, which matters most for an
    // outbound socket: its peer is a remote server that can simply vanish.
    // An abnormal closure fires `error` before `close`. Code written against
    // the standard onerror never ran otherwise, which matters most for an
    // outbound socket: its peer is a remote server that can simply vanish.
    if (!wasClean && !errorAlreadyFired) {
      this.dispatchEvent(new ErrorEvent("error", {
        message: reason
          ? `WebSocket closed abnormally: ${reason}`
          : "WebSocket closed abnormally",
      }));
    }
    const event = new CloseEvent("close", { code, reason, wasClean });
    event._trust();
    this.dispatchEvent(event);
  }
};
const __makeSocket = __celld.__makeSocket = (id) => new WebSocket(id);
const __socketFromRow = __celld.__socketFromRow = (row) => {
  let ws = __mapGet(__sockets, Number(row.id));
  if (!ws) {
    ws = __makeSocket(row.id);
    __mapSet(__sockets, Number(row.id), ws);
  }
  ws._tags = row.tags || [];
  ws._hibernatable = true;
  if (row.attachment != null) {
    try {
      ws._attachment = __sc_decode(new Uint8Array(row.attachment));
    } catch {
      ws._attachment = undefined;
    }
  }
  return ws;
};
// Workerd's api::WebSocketRequestResponsePair (websocket.h): an immutable
// request/response pair for state.setWebSocketAutoResponse.
globalThis.WebSocketRequestResponsePair =
  class WebSocketRequestResponsePair {
    #request;
    #response;
    constructor(request, response) {
      this.#request = String(request);
      this.#response = String(response);
    }
    get request() { return this.#request; }
    get response() { return this.#response; }
  };
globalThis.WebSocketPair = function WebSocketPair() {
  const id = __ws_alloc();
  const client = __makeSocket(id);
  const server = __makeSocket(id);
  client._peer = server;
  server._peer = client;
  // Indexed AND iterable: `const [client, server] = new WebSocketPair()` is
  // the form most Cloudflare code uses.
  return {
    0: client,
    1: server,
    length: 2,
    [Symbol.iterator]() {
      return [client, server][Symbol.iterator]();
    },
  };
};
// Cloudflare exposes the time of the last I/O, not a clock that advances
// while JavaScript runs. Keep Date and performance on one turn timestamp so
// neither becomes a timing side channel and the two APIs cannot disagree.
const __NativeDate = Date;
let __ioTimestamp = 0;
const __CloudflareDate = function Date(...args) {
  if (new.target) {
    return Reflect.construct(
      __NativeDate,
      args.length === 0 ? [__ioTimestamp] : args,
      new.target,
    );
  }
  return new __NativeDate(__ioTimestamp).toString();
};
Object.defineProperties(__CloudflareDate, {
  length: { value: 7 },
  prototype: { value: __NativeDate.prototype },
  now: {
    value: () => __ioTimestamp,
    writable: true,
    configurable: true,
  },
  parse: {
    value: __NativeDate.parse,
    writable: true,
    configurable: true,
  },
  UTC: {
    value: __NativeDate.UTC,
    writable: true,
    configurable: true,
  },
});
Object.defineProperty(__NativeDate.prototype, "constructor", {
  value: __CloudflareDate,
  writable: true,
  configurable: true,
});
globalThis.Date = __CloudflareDate;
__celld.__advanceIoTime = (timestamp) => {
  __ioTimestamp = timestamp;
};
// Workerd ServiceWorkerGlobalScope: `self` is the global scope, as a writable,
// enumerable data property. Libraries probe it to find the global, and
// @cloudflare/worker-bundler throws when it is absent.
globalThis.self = globalThis;
if (!globalThis.navigator) globalThis.navigator = {
  userAgent: "Cloudflare-Workers", hardwareConcurrency: 1,
  language: "en", languages: ["en"],
};
if (!globalThis.queueMicrotask)
  globalThis.queueMicrotask = (f) => Promise.resolve().then(f);
if (!globalThis.scheduler)
  globalThis.scheduler = {
    wait: (ms) => new Promise((resolve) => setTimeout(resolve, Number(ms) || 0)),
  };
if (!globalThis.structuredClone) {
  const deserializers = {
    Blob: (data) => new Blob([data.bytes], { type: data.mimeType }),
    File: (data) => new File([data.bytes], data.name, {
      type: data.mimeType,
      lastModified: data.lastModified,
    }),
    DOMException: (data) => {
      const exception = new DOMException(data.message, data.name);
      if (data.stack !== undefined)
        Object.defineProperty(exception, "stack", {
          value: data.stack, configurable: true, writable: true,
        });
      return exception;
    },
  };
  // How each class that `structuredClone` knows is written, marked on its
  // prototype where no script can reach it: a function that returns what to
  // write, or `null` for a class that cannot be cloned. `CryptoKey` and
  // `MessagePort` are marked where they are defined, later in the bootstrap.
  __clone_host(Blob.prototype, function() {
    return {
      type: "Blob", bytes: this._bytes,
      mimeType: this.type,
    };
  });
  __clone_host(File.prototype, function() {
    return {
      type: "File", bytes: this._bytes,
      mimeType: this.type, name: this.name,
      lastModified: this.lastModified,
    };
  });
  __clone_host(DOMException.prototype, function() {
    return {
      type: "DOMException", message: this.message,
      name: this.name, stack: this.stack,
    };
  });
  for (const constructor of [
    URL, URLSearchParams, Headers, FormData, Request, Response,
  ]) __clone_host(constructor.prototype, null);

  globalThis.structuredClone = function(value, options) {
    if (arguments.length < 1)
      throw new TypeError(
        "Failed to execute 'structuredClone': 1 argument required");
    const transfer = options?.transfer === undefined
      ? [] : Array.from(options.transfer);
    const seen = new Set();
    for (let index = 0; index < transfer.length; index++) {
      const item = transfer[index];
      if (!(item instanceof ArrayBuffer))
        throw new DOMException(
          `Value at index ${index} is not transferable`, "DataCloneError");
      if (item.detached)
        throw new DOMException(
          `ArrayBuffer at index ${index} is already detached`,
          "DataCloneError");
      if (seen.has(item))
        throw new DOMException(
          `ArrayBuffer at index ${index} is a duplicate`, "DataCloneError");
      seen.add(item);
    }

    let result;
    try {
      result = __structured_clone(value, deserializers);
    } catch (error) {
      if (error instanceof TypeError)
        throw new DOMException(error.message, "DataCloneError");
      throw error;
    }
    // Validate the complete list and clone the value before detaching any
    // source. A later invalid entry therefore cannot leave an earlier buffer
    // detached after the operation fails.
    for (const item of transfer) item.transfer();
    return result;
  };
}
// User Timing. The clock is the time of the last I/O (see `__ioTimestamp`), so
// a mark made while JavaScript runs reads the same time as the last one. The
// entry list is read and written only through the captured primitives above:
// a script can replace the methods of `Array`, and an entry is a record.
const __primStructuredClone = globalThis.structuredClone;
const __perfData = new WeakMap();
const __perfEntries = [];
// An isolate serves requests for as long as the node runs, and nothing makes a
// Worker clear its entries, so the list is bounded: at the limit the older half
// goes. Without a bound the entries reach the heap limit, which resets the
// isolate and its objects.
const __PERF_MAX_ENTRIES = 10000;
const __perfAdd = (entry) => {
  if (__perfEntries.length >= __PERF_MAX_ENTRIES) {
    const from = __PERF_MAX_ENTRIES / 2;
    for (let i = from; i < __perfEntries.length; i++)
      __perfEntries[i - from] = __perfEntries[i];
    __perfEntries.length -= from;
  }
  __append(__perfEntries, entry);
};
const __perfToken = Symbol("Performance");
const __perfEntryToken = Symbol("PerformanceEntry");
const __perfListToken = Symbol("PerformanceObserverEntryList");
const __perfMarkToken = Symbol("PerformanceMark");
// The read-only attributes of PerformanceTiming. The User Timing text takes
// these names from navigation timing, which a Window has and a Worker does
// not, so measure() refuses them even when a mark of that name exists.
const __perfTimingNames = [
  "navigationStart", "unloadEventStart", "unloadEventEnd", "redirectStart",
  "redirectEnd", "fetchStart", "domainLookupStart", "domainLookupEnd",
  "connectStart", "connectEnd", "secureConnectionStart", "requestStart",
  "responseStart", "responseEnd", "domLoading", "domInteractive",
  "domContentLoadedEventStart", "domContentLoadedEventEnd", "domComplete",
  "loadEventStart", "loadEventEnd",
];
const __perfString = (value) => `${value}`;
const __perfOptions = (value, method, iface, index) => {
  if (value === undefined || value === null) return {};
  if (typeof value !== "object" && typeof value !== "function")
    throw new TypeError(
      `Failed to execute '${method}' on '${iface}': parameter ${index} is ` +
      "not of type 'Options'.");
  return value;
};
const __perfTimestamp = (time, what) => {
  if (time < 0) throw new TypeError(`The ${what} cannot be negative.`);
  return time;
};
// The detail is `any`: a structured clone is kept on the entry, a value that
// cannot be cloned throws before an entry is recorded, and an absent detail
// reads back as null.
const __perfCloneDetail = (detail) =>
  detail === undefined ? undefined : __primStructuredClone(detail);
const __perfMarkFields = (options) => {
  const detail = options.detail;
  const given = options.startTime;
  const startTime = given === undefined ? __ioTimestamp : +given;
  __perfTimestamp(startTime, "startTime");
  return { startTime, detail: __perfCloneDetail(detail) };
};
const __perfConvertMark = (name) => {
  for (let i = 0; i < __perfTimingNames.length; i++)
    if (__perfTimingNames[i] === name)
      throw new TypeError(
        `Cannot convert "${name}" to a timestamp: PerformanceTiming ` +
        "attributes exist only in a Window.");
  // The first mark of that name, not the latest.
  for (let i = 0; i < __perfEntries.length; i++) {
    const entry = __weakGet(__perfData, __perfEntries[i]);
    if (entry.entryType === "mark" && entry.name === name)
      return entry.startTime;
  }
  throw new DOMException(`The mark "${name}" does not exist.`, "SyntaxError");
};
const __perfRecord = (entry) => __weakGet(__perfData, entry);
const __perfEntryJson = (entry) => {
  const out = {
    name: entry.name, entryType: entry.entryType,
    startTime: entry.startTime, duration: entry.duration,
  };
  if (entry.detail !== undefined) out.detail = entry.detail;
  return out;
};
const __perfFilter = (name, type) => {
  const out = [];
  for (let i = 0; i < __perfEntries.length; i++) {
    const entry = __weakGet(__perfData, __perfEntries[i]);
    if (name !== undefined && entry.name !== name) continue;
    if (type !== undefined && entry.entryType !== type) continue;
    __append(out, __perfEntries[i]);
  }
  return out;
};
const __perfClear = (entryType, name) => {
  const kept = [];
  for (let i = 0; i < __perfEntries.length; i++) {
    const entry = __weakGet(__perfData, __perfEntries[i]);
    // Given a name, workerd removes the entries of that name whatever their
    // type; without one, only those of the type the call is named for.
    if (name === undefined ? entry.entryType === entryType : entry.name === name)
      continue;
    __append(kept, __perfEntries[i]);
  }
  __perfEntries.length = 0;
  for (let i = 0; i < kept.length; i++) __append(__perfEntries, kept[i]);
};

class PerformanceEntry {
  constructor(...args) {
    if (args[0] !== __perfEntryToken) throw new TypeError("Illegal constructor");
  }
  get name() { return __perfRecord(this).name; }
  get entryType() { return __perfRecord(this).entryType; }
  get startTime() { return __perfRecord(this).startTime; }
  get duration() { return __perfRecord(this).duration; }
  toJSON() {
    const entry = __perfRecord(this);
    return {
      name: entry.name, entryType: entry.entryType,
      startTime: entry.startTime, duration: entry.duration,
    };
  }
  get [Symbol.toStringTag]() { return "PerformanceEntry"; }
}

// The one entry a script can construct; mark() builds its entry through it.
class PerformanceMark extends PerformanceEntry {
  constructor(...args) {
    if (args[0] === __perfMarkToken) {
      super(__perfEntryToken);
      __weakSet(__perfData, this, args[1]);
      return;
    }
    if (args.length === 0)
      throw new TypeError(
        "Failed to construct 'PerformanceMark': constructor parameter 1 is " +
        "not of type 'string'.");
    const name = __perfString(args[0]);
    if (args[1] !== undefined && args[1] !== null &&
        typeof args[1] !== "object" && typeof args[1] !== "function")
      throw new TypeError(
        "Failed to construct 'PerformanceMark': constructor parameter 2 is " +
        "not of type 'Options'.");
    const fields = __perfMarkFields(args[1] == null ? {} : args[1]);
    super(__perfEntryToken);
    __weakSet(__perfData, this, {
      name, entryType: "mark", startTime: fields.startTime, duration: 0,
      detail: fields.detail,
    });
  }
  get detail() {
    const detail = __perfRecord(this).detail;
    return detail === undefined ? null : detail;
  }
  toJSON() { return __perfEntryJson(__perfRecord(this)); }
  get [Symbol.toStringTag]() { return "PerformanceMark"; }
}

class PerformanceMeasure extends PerformanceEntry {
  constructor(...args) {
    if (args[0] !== __perfEntryToken) throw new TypeError("Illegal constructor");
    super(__perfEntryToken);
  }
  get detail() {
    const detail = __perfRecord(this).detail;
    return detail === undefined ? null : detail;
  }
  toJSON() { return __perfEntryJson(__perfRecord(this)); }
  get [Symbol.toStringTag]() { return "PerformanceMeasure"; }
}

class PerformanceResourceTiming extends PerformanceEntry {
  constructor(...args) {
    if (args[0] !== __perfEntryToken) throw new TypeError("Illegal constructor");
    super(__perfEntryToken);
  }
  get [Symbol.toStringTag]() { return "PerformanceResourceTiming"; }
}

class PerformanceObserverEntryList {
  constructor(...args) {
    if (args[0] !== __perfListToken) throw new TypeError("Illegal constructor");
  }
  getEntries() { return []; }
  getEntriesByType() { return []; }
  getEntriesByName() { return []; }
  get [Symbol.toStringTag]() { return "PerformanceObserverEntryList"; }
}

// An observer never runs its callback inside a request, whatever is marked
// and however many turns of the event loop pass, and it buffers nothing.
// `supportedEntryTypes` is installed by the bootstrap, as a native property.
class PerformanceObserver {
  constructor(...args) {
    if (args.length === 0)
      throw new TypeError(
        "Failed to construct 'PerformanceObserver': constructor parameter 1 " +
        "is not of type 'Value'.");
  }
  observe() {}
  disconnect() {}
  takeRecords() { return []; }
  get [Symbol.toStringTag]() { return "PerformanceObserver"; }
}

class Performance extends EventTarget {
  constructor(...args) {
    if (args[0] !== __perfToken) throw new TypeError("Illegal constructor");
    super();
  }
  get timeOrigin() { return 0; }
  now() { return __ioTimestamp; }
  toJSON() { return { timeOrigin: 0 }; }
  clearMarks(name) {
    __perfClear("mark", name === undefined ? undefined : __perfString(name));
  }
  clearMeasures(name) {
    __perfClear("measure", name === undefined ? undefined : __perfString(name));
  }
  getEntries() { return __perfFilter(undefined, undefined); }
  getEntriesByName(name, type) {
    return __perfFilter(
      __perfString(name), type === undefined ? undefined : __perfString(type));
  }
  getEntriesByType(type) { return __perfFilter(undefined, __perfString(type)); }
  mark(...args) {
    if (args.length === 0)
      throw new TypeError(
        "Failed to execute 'mark' on 'Performance': parameter 1 is not of " +
        "type 'string'.");
    const name = __perfString(args[0]);
    const options = __perfOptions(args[1], "mark", "Performance", 2);
    const fields = __perfMarkFields(options);
    const entry = new PerformanceMark(__perfMarkToken, {
      name, entryType: "mark", startTime: fields.startTime, duration: 0,
      detail: fields.detail,
    });
    __perfAdd(entry);
    return entry;
  }
  measure(...args) {
    if (args.length === 0)
      throw new TypeError(
        "Failed to execute 'measure' on 'Performance': parameter 1 is not " +
        "of type 'string'.");
    const name = __perfString(args[0]);
    const second = args[1];
    let options = null;
    let startMark;
    if (second === undefined || second === null) {
      // No options and no start mark.
    } else if (typeof second === "object" || typeof second === "function") {
      options = second;
    } else {
      startMark = __perfString(second);
    }
    let start;
    let end;
    let duration;
    let hasStart = false;
    let hasEnd = false;
    let hasDuration = false;
    let hasDetail = false;
    let detailRaw;
    if (options !== null) {
      detailRaw = options.detail;
      const startRaw = options.start;
      const durationRaw = options.duration;
      const endRaw = options.end;
      hasDetail = detailRaw !== undefined;
      hasStart = startRaw !== undefined;
      hasEnd = endRaw !== undefined;
      hasDuration = durationRaw !== undefined;
      if (hasStart) start = +startRaw;
      if (hasEnd) end = +endRaw;
      if (hasDuration) duration = +durationRaw;
    }
    // The options dictionary is converted before the end-mark argument.
    const endMark = args[2] === undefined ? undefined : __perfString(args[2]);
    if (options !== null && (hasStart || hasEnd || hasDuration || hasDetail)) {
      if (endMark !== undefined)
        throw new TypeError(
          "measure() cannot take both an options object and an end mark.");
      if (!hasStart && !hasEnd)
        throw new TypeError("The measure options must include start or end.");
      if (hasStart && hasEnd && hasDuration)
        throw new TypeError(
          "The measure options cannot include start, end and duration " +
          "together.");
    }
    if (hasStart) __perfTimestamp(start, "start");
    if (hasEnd) __perfTimestamp(end, "end");
    if (hasDuration) __perfTimestamp(duration, "duration");
    let endTime;
    if (endMark !== undefined) endTime = __perfConvertMark(endMark);
    else if (hasEnd) endTime = end;
    else if (hasStart && hasDuration) endTime = start + duration;
    else endTime = __ioTimestamp;
    let startTime;
    if (hasStart) startTime = start;
    else if (hasDuration && hasEnd) startTime = end - duration;
    else if (startMark !== undefined) startTime = __perfConvertMark(startMark);
    else startTime = 0;
    const detail = hasDetail ? __perfCloneDetail(detailRaw) : undefined;
    const entry = new PerformanceMeasure(__perfEntryToken);
    __weakSet(__perfData, entry, {
      name, entryType: "measure", startTime,
      duration: endTime >= startTime ? endTime - startTime : 0, detail,
    });
    __perfAdd(entry);
    return entry;
  }
  get [Symbol.toStringTag]() { return "Performance"; }
}
globalThis.PerformanceEntry = PerformanceEntry;
globalThis.PerformanceMark = PerformanceMark;
globalThis.PerformanceMeasure = PerformanceMeasure;
globalThis.PerformanceResourceTiming = PerformanceResourceTiming;
globalThis.PerformanceObserverEntryList = PerformanceObserverEntryList;
globalThis.PerformanceObserver = PerformanceObserver;
globalThis.Performance = Performance;
globalThis.performance = new Performance(__perfToken);
// What the serializer behind storage, queue `v8` bodies and RPC does with an
// object the runtime owns. Its state is not in the object's own properties, so
// writing the object out would store an empty one, or fail on a function it
// holds, with the text of that function. It is refused instead, with workerd's
// words, and nothing is written. A class is marked on its prototype, out of
// reach of a script, before any script runs; `CryptoKey` is marked where it is
// defined.
{
  const unsupported = (name) =>
    `Could not serialize object of type "${name}". This type does not support serialization.`;
  __celld.__primDOMException = DOMException;
  const marks = [
    [Request, unsupported("Request")],
    [Response, unsupported("Response")],
    [Headers, unsupported("Headers")],
    [FormData, unsupported("FormData")],
    [Blob, unsupported("Blob")],
    [File, unsupported("File")],
    [URL, unsupported("URL")],
    [URLSearchParams, unsupported("URLSearchParams")],
    [Event, unsupported("Event")],
    [TextDecoder, unsupported("TextDecoder")],
    [TextEncoder, unsupported("TextEncoder")],
    [AbortController, unsupported("AbortController")],
    [AbortSignal, "AbortSignal serialization is not enabled."],
    [ReadableStream, "ReadableStream can only be serialized for RPC."],
    [WritableStream, "WritableStream can only be serialized for RPC."],
    [TransformStream, unsupported("TransformStream")],
  ];
  for (let i = 0; i < marks.length; i++) __host_type(marks[i][0].prototype, marks[i][1]);
}
// Web Crypto is installed after the rest of the harness so it can use
// DOMException, structuredClone, and Buffer.
// `Buffer` is read at call time, which materializes the lazy global.
// Any `finishFlush` but Z_FINISH takes an input that was cut off for what it
// holds, as in Node.
const __zlibSync = (mode, data, options) =>
  Buffer.from(__zlib(mode, Buffer.from(data),
    (options?.finishFlush ?? 4) !== 4));
__celld.__zlibModule = {
  constants: {
    Z_NO_FLUSH: 0,
    Z_PARTIAL_FLUSH: 1,
    Z_SYNC_FLUSH: 2,
    Z_FULL_FLUSH: 3,
    Z_FINISH: 4,
    Z_BLOCK: 5,
  },
  gzipSync: (data, _options) => __zlibSync("gzip", data),
  gunzipSync: (data, options) => __zlibSync("gunzip", data, options),
  deflateSync: (data, _options) => __zlibSync("deflate", data),
  inflateSync: (data, options) => __zlibSync("inflate", data, options),
  deflateRawSync: (data, _options) => __zlibSync("deflateRaw", data),
  inflateRawSync: (data, options) => __zlibSync("inflateRaw", data, options),
};
// A Node dependency reads a `process` field at module scope and passes it
// straight to something that rejects `undefined` -- `dirname(process.execPath)`
// is one such case. Workerd defines every field
// below with a neutral value, so the same bundle evaluates there. A missing
// field therefore fails the whole Worker at load, which is why each one is
// defined even though nothing in a cell has an executable path, a parent
// process, or a real exit code. The values match workerd's
// `src/node/internal/public_process.ts` at workerd revision 04a08513a419
// (2026-09-04); celld does not invent its own, because a dependency that reads
// them is comparing them to what workerd reports. A field whose workerd
// implementation throws at that revision -- `kill`, `binding`, `dlopen`,
// `cpuUsage` -- stays absent, because it fails on both runtimes and a stub
// here would only change the message.
if (!globalThis.process) globalThis.process = {
  env: {}, platform: "linux", arch: "x64", version: "v20.0.0",
  versions: { node: "20.0.0" }, cwd: () => "/",
  title: "workerd", argv: ["workerd"], argv0: "workerd", execArgv: [],
  execPath: "", pid: 1, ppid: 0, exitCode: undefined,
  allowedNodeEnvironmentFlags: new Set(),
  release: { name: "node", lts: true, sourceUrl: "", headersUrl: "" },
  channel: null, connected: false, debugPort: 0, domain: null,
  noDeprecation: false, traceDeprecation: false, throwDeprecation: false,
  sourceMapsEnabled: false, moduleLoadList: [],
  stdin: { fd: 0, isTTY: false },
  stdout: { fd: 1, isTTY: false, write: (s) => { __log(String(s)); return true; } },
  stderr: { fd: 2, isTTY: false, write: (s) => { __log(String(s)); return true; } },
  nextTick: (f, ...a) => queueMicrotask(() => f(...a)),
  on() {}, once() {}, off() {}, emit() {}, hrtime: () => [0, 0],
  // Workerd routes a warning to the process 'warning' event, and this
  // process emits nothing, so a no-op keeps the two runtimes equivalent.
  emitWarning() {},
  ref() {}, unref() {}, uptime: () => 0,
  constrainedMemory: () => 0, availableMemory: () => 0,
  memoryUsage: () => ({
    rss: 0, heapTotal: 0, heapUsed: 0, external: 0, arrayBuffers: 0,
  }),
};
globalThis.process.exit = (code = 0) => {
  const actorScope = __currentActorScope();
  if (actorScope) {
    const instance = __cell.instances[actorScope];
    if (instance?.__celldState)
      instance.__celldState._resetAfterConcurrencyFailure();
  }
  const exit = Number(code) || 0;
  // The script stops with an error of its own, as `ctx.abort()` does.
  if (__process_exit(exit, actorScope)) {
    // What the event holds ends with it, as for `ctx.abort()`.
    if (actorScope) __celld.__retireInputGateContext(String(__io_context_id()));
    throw new Error(
      "The Node.js process.exit(" + exit + ") API was called.");
  }
};
globalThis.process.getBuiltinModule =
  (id) => __builtin_module(String(id));
// `node:process` is the global itself, not a copy: a change made through
// either name is visible through the other.
__celld.__process = globalThis.process;
if (!globalThis.global) globalThis.global = globalThis;
// Events belong to the request, and the host owns the request. `__event_*`
// and `__wait_until` operate on whichever context the host has made current
// for this turn, so nothing here has to know which request is running -- and
// two requests sharing an isolate cannot pop each other's events.
const __registerWaitUntil = __celld.__registerWaitUntil = (promise) => {
  const tracked = Promise.resolve(promise).catch((error) => {
    console.error("waitUntil rejected", error);
  });
  __wait_until(tracked);
};
// `props` are the per-stub props a loopback service stub carries
// (ctx.props); `exports` is built once, on first access.
const __defaultProps = {};
const __entrypointContext = (props = __defaultProps) => ({
  waitUntil: __registerWaitUntil,
  passThroughOnException() {},
  abort: __ctxAbortCurrent,
  props,
  get exports() { return __ctxExports(); },
});
const __beginEvent = __celld.__beginEvent = (props = __defaultProps) => {
  __rpcSignalRefresh();
  __event_begin();
  return __entrypointContext(props);
};
const __endEvent = __celld.__endEvent = () => __event_end();
// Workerd's writable filesystem is memory-backed and request-scoped. The
// native IoContext owns the directory tree; this facade supplies Node's path,
// error, Promise, and Stats shapes without exposing a host filesystem.
const __fsPath = (value) => {
  if (value instanceof URL) {
    if (value.protocol !== "file:") {
      const error = new TypeError('The URL must be of scheme file');
      error.code = "ERR_INVALID_URL_SCHEME";
      throw error;
    }
    value = decodeURIComponent(value.pathname);
  } else if (globalThis.Buffer?.isBuffer(value)) {
    value = value.toString();
  } else if (typeof value !== "string") {
    const error = new TypeError(
      'The "path" argument must be of type string or an instance of Buffer or URL',
    );
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (value.includes("\0")) {
    const error = new TypeError('The argument "path" must not contain null bytes');
    error.code = "ERR_INVALID_ARG_VALUE";
    throw error;
  }
  const absolute = value.startsWith("/") ? value : process.cwd() + "/" + value;
  const parts = [];
  for (const part of absolute.split("/")) {
    if (!part || part === ".") continue;
    if (part === "..") parts.pop();
    else parts.push(part);
  }
  return "/" + parts.join("/");
};
const __fsError = (code, syscall, path) => {
  // A change to `/tmp` with no request-local tree is `EPERM`: either there is
  // no request, such as at module scope, or the request began before
  // `node:fs` was loaded and so has no token to name its `/tmp` by.
  const noRequest = code === "ENOREQUEST";
  const noToken = code === "ENOTMPTOKEN";
  const name = noRequest || noToken ? "EPERM" : code;
  const e = new Error(
    `${name}: ${syscall} '${path}'` +
      (noRequest
        ? " (there is no request-local /tmp outside a request)"
        : noToken
          ? " (this request started before node:fs was loaded, so it has no request-local /tmp; it is available from the next request)"
          : ""),
  );
  e.errno = {
    EPERM: -1, ENOENT: -2, EBADF: -9, EEXIST: -17, ENOTDIR: -20, EISDIR: -21, ENOSPC: -28,
  }[name];
  e.code = name;
  e.syscall = syscall;
  e.path = path;
  return e;
};
const __enoent = (path = "") => { throw __fsError("ENOENT", "open", path); };
const __fsStatsBadge = Symbol("fs.Stats");
class __FsStats {
  constructor(badge, kind, size, bigint) {
    if (badge !== __fsStatsBadge) throw new TypeError("Illegal constructor");
    const file = kind === 3 || kind === 4;
    this.dev = 0;
    this.ino = 0;
    // A bundle file is 0o100444, a temporary file 0o100666 and a writable
    // temporary directory 0o40666,
    // matching the mode values workerd's fs-stat-test.js asserts.
    this.mode = (file ? 0o100000 : 0o40000) | 0o444 |
      (kind === 2 || kind === 4 ? 0o222 : 0);
    this.nlink = 1;
    this.uid = 0;
    this.gid = 0;
    this.rdev = 0;
    this.size = size;
    this.blksize = 0;
    this.blocks = 0;
    this.atimeMs = this.mtimeMs = this.ctimeMs = this.birthtimeMs = 0;
    this.atime = new Date(0);
    this.mtime = new Date(0);
    this.ctime = new Date(0);
    this.birthtime = new Date(0);
    Object.defineProperty(this, "__kind", { value: file ? "file" : "directory" });
    if (bigint) {
      for (const name of [
        "dev", "ino", "mode", "nlink", "uid", "gid", "rdev", "size",
        "blksize", "blocks", "atimeMs", "mtimeMs", "ctimeMs", "birthtimeMs",
      ]) this[name] = BigInt(this[name]);
      this.atimeNs = 0n;
      this.mtimeNs = 0n;
      this.ctimeNs = 0n;
      this.birthtimeNs = 0n;
    }
  }
  isFile() { return this.__kind === "file"; }
  isDirectory() { return this.__kind === "directory"; }
  isBlockDevice() { return false; }
  isCharacterDevice() { return false; }
  isSymbolicLink() { return false; }
  isFIFO() { return false; }
  isSocket() { return false; }
}
const __fsOptions = (options, names) => {
  if (options === undefined) return {};
  if (options === null || typeof options !== "object") {
    const error = new TypeError('The "options" argument must be of type object');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  for (const name of names) {
    if (options[name] !== undefined && typeof options[name] !== "boolean") {
      const error = new TypeError(`The "options.${name}" property must be of type boolean`);
      error.code = "ERR_INVALID_ARG_TYPE";
      throw error;
    }
  }
  return options;
};
const __fsMkdirSync = (value, options = {}) => {
  const path = __fsPath(value);
  if (typeof options === "number") options = { mode: options };
  options = __fsOptions(options, ["recursive"]);
  const result = __vfs_mkdir(path, options.recursive === true);
  if (result && !result.startsWith("/")) throw __fsError(result, "mkdir", path);
  return result || undefined;
};
const __fsStatSync = (value, options, syscall = "stat") => {
  const path = __fsPath(value);
  options = __fsOptions(options, ["bigint", "throwIfNoEntry"]);
  const [kind, size] = __vfs_stat(path);
  if (!kind) {
    if (options.throwIfNoEntry === false) return undefined;
    throw __fsError("ENOENT", syscall, path);
  }
  return new __FsStats(__fsStatsBadge, kind, size, options.bigint === true);
};
const __fsLstatSync = (value, options) => __fsStatSync(value, options, "lstat");
const __fsRealpathSync = (value) => {
  const path = __fsPath(value);
  if (!__vfs_stat(path)[0]) throw __fsError("ENOENT", "realpath", path);
  return path;
};
const __fsExistsSync = (value) => {
  try { return __vfs_stat(__fsPath(value))[0] !== 0; }
  catch { return false; }
};
// Node returns a Buffer unless an encoding is given, as a string or as
// `options.encoding`. Only `utf8` is decoded here; any other encoding falls
// through to Buffer's own decoder.
const __fsReadFileSync = (value, options) => {
  const path = __fsPath(value);
  const encoding = typeof options === "string" ? options : options?.encoding;
  const bytes = __vfs_read_file(path);
  if (bytes === undefined) {
    // A directory read fails differently from a missing path, so the stat
    // decides which error the caller sees.
    if (__vfs_stat(path)[0]) throw __fsError("EISDIR", "read", path);
    throw __fsError("ENOENT", "open", path);
  }
  const buffer = Buffer.from(bytes);
  return encoding ? buffer.toString(encoding) : buffer;
};
// The writable tree is the request's `/tmp` (see `RequestVfs`). `ENOSPC` is
// the request's byte cap, not a disk.
const __fsThrowCode = (code, syscall, path) => {
  if (code) throw __fsError(code, syscall, path);
};
const __fsBytes = (data, encoding) => {
  if (typeof data === "string") return Buffer.from(data, encoding || "utf8");
  if (ArrayBuffer.isView(data)) return data;
  const error = new TypeError(
    'The "data" argument must be of type string or an instance of Buffer, TypedArray, or DataView',
  );
  error.code = "ERR_INVALID_ARG_TYPE";
  throw error;
};
// The `open` flags a write accepts, as [create, exclusive, truncate, append,
// writable]. `r` opens read-only, so writing through it fails as in Node.
const __fsFlags = {
  r: [false, false, false, false, false],
  "r+": [false, false, false, false, true],
  w: [true, false, true, false, true],
  "w+": [true, false, true, false, true],
  wx: [true, true, true, false, true],
  xw: [true, true, true, false, true],
  "wx+": [true, true, true, false, true],
  "xw+": [true, true, true, false, true],
  a: [true, false, false, true, true],
  "a+": [true, false, false, true, true],
  ax: [true, true, false, true, true],
  xa: [true, true, false, true, true],
  "ax+": [true, true, false, true, true],
  "xa+": [true, true, false, true, true],
};
// Validates a write's options and returns them with the flag's mode. The
// callback forms run this before the operation is deferred, so a bad flag
// throws from the call as in Node and never reaches the callback.
const __fsWriteOptions = (options, append) => {
  if (typeof options === "string") options = { encoding: options };
  options = __fsOptions(options, []);
  const flag = options.flag ?? (append ? "a" : "w");
  const mode = typeof flag === "string" &&
    Object.prototype.hasOwnProperty.call(__fsFlags, flag)
    ? __fsFlags[flag]
    : undefined;
  if (!mode) {
    const error = new TypeError(
      `The argument 'flags' is invalid. Received ${
        typeof flag === "string" ? `'${flag}'` : String(flag)
      }`,
    );
    error.code = "ERR_INVALID_ARG_VALUE";
    throw error;
  }
  return [options, mode];
};
const __fsWrite = (value, data, options, append) => {
  const path = __fsPath(value);
  let mode;
  [options, mode] = __fsWriteOptions(options, append);
  const [create, exclusive, truncate, appending, writable] = mode;
  const bytes = __fsBytes(data, options.encoding);
  const kind = __vfs_stat(path)[0];
  if (exclusive && kind) throw __fsError("EEXIST", "open", path);
  if (!create && !kind) throw __fsError("ENOENT", "open", path);
  if (!writable) throw __fsError("EBADF", "write", path);
  if (appending) {
    __fsThrowCode(__vfs_write(path, bytes, true), "open", path);
    return;
  }
  let content = bytes;
  if (!truncate && kind === 4) {
    // `r+` writes at offset 0 and keeps whatever lies beyond the new bytes.
    const old = new Uint8Array(__vfs_read_file(path));
    if (old.length > bytes.byteLength) {
      content = Buffer.concat([bytes, old.subarray(bytes.byteLength)]);
    }
  }
  __fsThrowCode(__vfs_write(path, content, false), "open", path);
};
const __fsWriteFileSync = (path, data, options) =>
  __fsWrite(path, data, options, false);
const __fsAppendFileSync = (path, data, options) =>
  __fsWrite(path, data, options, true);
class __FsDirent {
  constructor(name, parentPath, directory) {
    this.name = name;
    this.parentPath = parentPath;
    this.path = parentPath;
    Object.defineProperty(this, "__directory", { value: directory });
  }
  isFile() { return !this.__directory; }
  isDirectory() { return this.__directory; }
  isBlockDevice() { return false; }
  isCharacterDevice() { return false; }
  isSymbolicLink() { return false; }
  isFIFO() { return false; }
  isSocket() { return false; }
}
// The encodings `readdir` accepts, as Node reads them: any case, except that
// `buffer` must be lower case. Any falsy value means utf8.
const __fsReaddirEncodings = new Set([
  "utf8", "utf-8", "hex", "base64", "base64url", "latin1", "binary", "ascii",
  "ucs2", "ucs-2", "utf16le", "utf-16le",
]);
const __fsReaddirEncoding = (encoding) => {
  if (!encoding) return "utf8";
  if (encoding === "buffer") return "buffer";
  if (typeof encoding === "string" && __fsReaddirEncodings.has(encoding.toLowerCase())) {
    return encoding.toLowerCase();
  }
  const error = new TypeError(
    `The argument 'encoding' is invalid encoding. Received ${
      typeof encoding === "string" ? `'${encoding}'` : String(encoding)
    }`,
  );
  error.code = "ERR_INVALID_ARG_VALUE";
  throw error;
};
const __fsReaddirOptions = (options) => {
  if (typeof options === "string") options = { encoding: options };
  options = __fsOptions(options, ["withFileTypes", "recursive"]);
  return [options, __fsReaddirEncoding(options.encoding)];
};
const __fsReaddirSync = (value, options) => {
  const path = __fsPath(value);
  let encoding;
  [options, encoding] = __fsReaddirOptions(options);
  const label = (name) => encoding === "buffer"
    ? Buffer.from(name)
    : encoding === "utf8" || encoding === "utf-8" ? name : Buffer.from(name).toString(encoding);
  const out = [];
  // A queue of directories, read in the order they were found: every entry of
  // a directory is listed before any entry one level further down, as Node
  // lists a recursive read. A queue and not recursion, so a deep tree cannot
  // overflow the call stack, and every entry goes into `out` one at a time,
  // never as the arguments of one call.
  const queue = [{ directory: path, prefix: "" }];
  for (let next = 0; next < queue.length; next++) {
    const { directory, prefix } = queue[next];
    const names = __vfs_readdir(directory);
    if (typeof names === "string") throw __fsError(names, "scandir", directory);
    // Nested entries report their directory as the base path joined with the
    // encoded relative directory, which is what Node reports.
    const parent = prefix === ""
      ? directory
      : (path === "/" ? "" : path) + "/" + label(prefix.slice(0, -1));
    for (const name of names) {
      const full = (directory === "/" ? "" : directory) + "/" + name;
      const kind = __vfs_stat(full)[0];
      const isDirectory = kind === 1 || kind === 2;
      out.push(options.withFileTypes
        ? new __FsDirent(label(name), prefix === "" || encoding !== "buffer" ? parent : Buffer.from(parent), isDirectory)
        : label(prefix + name));
      if (options.recursive && isDirectory) queue.push({ directory: full, prefix: prefix + name + "/" });
    }
  }
  return out;
};
const __fsUnlinkSync = (value) => {
  const path = __fsPath(value);
  __fsThrowCode(__vfs_remove(path, false), "unlink", path);
};
const __fsRmSync = (value, options) => {
  const path = __fsPath(value);
  options = __fsOptions(options, ["recursive", "force"]);
  const code = __vfs_remove(path, options.recursive === true);
  if (code === "ENOENT" && options.force === true) return;
  if (code === "EISDIR") {
    const error = new Error(
      `Path is a directory: rm returned EISDIR (is a directory) ${path}`,
    );
    error.code = "ERR_FS_EISDIR";
    error.syscall = "rm";
    error.path = path;
    throw error;
  }
  __fsThrowCode(code, "rm", path);
};
// `fs.constants`, with the four access modes from workerd's
// `src/node/internal/internal_fs_constants.ts`. The table carries only the
// modes `access` reads. Every other constant belongs to an operation the
// virtual filesystem does not implement, and that operation already fails
// loudly at the unimplemented-builtin stub, so publishing its constants would
// only make a caller build a mode for a call it cannot make.
const __fsConstants = Object.freeze({ F_OK: 0, X_OK: 1, W_OK: 2, R_OK: 4 });
// Node validates a mode before it reaches the filesystem, so a bad mode is an
// argument error and never a filesystem error. The range is the union of the
// four access modes, which is what workerd's `validateMode` allows.
const __fsMode = (mode) => {
  if (mode === undefined) return __fsConstants.F_OK;
  if (typeof mode !== "number") {
    const error = new TypeError('The "mode" argument must be of type number');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  if (!Number.isInteger(mode) || mode < 0 || mode > 7) {
    const error = new RangeError(
      `The value of "mode" is out of range. It must be >= 0 && <= 7. Received ${mode}`,
    );
    error.code = "ERR_OUT_OF_RANGE";
    throw error;
  }
  return mode;
};
// `access` reports what the virtual filesystem can do and not a POSIX
// permission, so it follows workerd's `accessSyncImpl`: no file is executable,
// therefore `X_OK` always fails, and an unwritable path fails exactly like a
// missing one, so a caller cannot tell the two apart. Kind 2 is the writable
// tree; see `op_vfs_stat`.
const __fsAccessSync = (value, mode) => {
  const path = __fsPath(value);
  mode = __fsMode(mode);
  const [kind] = __vfs_stat(path);
  const denied = mode & __fsConstants.X_OK
    || !kind
    || (mode & __fsConstants.W_OK && kind !== 2 && kind !== 4);
  if (denied) throw __fsError("ENOENT", "access", path);
};
// The callback forms run the same synchronous core as `fs.promises`.
// Validation and the operation are separate arguments, not one function,
// because they fail differently: an argument error throws, and only a
// filesystem error reaches the callback. One combined body would route both to
// the callback and hide a caller's bug behind an error it did not expect.
//
// `validate()` runs before the callback check, which is workerd's order: each
// entry point in `internal_fs_callback.ts` validates its path and its options,
// and only then calls `callWithSingleArgCallback`. Node checks the callback
// first, so a call that has a bad path and no callback reports the path here
// and reports the callback in Node. Both are `ERR_INVALID_ARG_TYPE`, and the
// runtime follows workerd.
const __fsDeliver = (validate, run, callback, deliver) => {
  validate();
  if (typeof callback !== "function") {
    const error = new TypeError('The "cb" argument must be of type function');
    error.code = "ERR_INVALID_ARG_TYPE";
    throw error;
  }
  let result;
  try {
    result = run();
  } catch (error) {
    // A callback delivered in this turn would let a caller observe the result
    // before its own call returned, which Node never does.
    queueMicrotask(() => callback(error));
    return;
  }
  queueMicrotask(() => deliver(result));
};
// An operation with a result calls back with `(error, result)`, and one
// without calls back with `(error)` alone. Workerd splits the two the same way
// (`callWithSingleArgCallback` and `callWithErrorOnlyCallback`), because a
// caller can read `arguments.length` and see the difference.
const __fsCallback = (validate, run, callback) =>
  __fsDeliver(validate, run, callback, (result) => callback(null, result));
const __fsErrorOnlyCallback = (validate, run, callback) =>
  __fsDeliver(validate, run, callback, () => callback(null));
// Node accepts `(path, callback)` or `(path, options, callback)` everywhere.
const __fsCallbackArgs = (options, callback) =>
  typeof options === "function" ? [undefined, options] : [options, callback];
const __fsAccess = (value, mode, callback) => {
  [mode, callback] = __fsCallbackArgs(mode, callback);
  __fsErrorOnlyCallback(
    () => { __fsPath(value); __fsMode(mode); },
    () => __fsAccessSync(value, mode),
    callback,
  );
};
const __fsStat = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => { __fsPath(value); __fsOptions(options, ["bigint", "throwIfNoEntry"]); },
    () => __fsStatSync(value, options),
    callback,
  );
};
const __fsLstat = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => { __fsPath(value); __fsOptions(options, ["bigint", "throwIfNoEntry"]); },
    () => __fsLstatSync(value, options),
    callback,
  );
};
const __fsRealpath = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => __fsPath(value),
    () => __fsRealpathSync(value),
    callback,
  );
};
const __fsReadFile = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => __fsPath(value),
    () => __fsReadFileSync(value, options),
    callback,
  );
};
const __fsMkdir = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => {
      __fsPath(value);
      // A number is the mode, which `mkdirSync` validates but does not apply.
      if (typeof options !== "number") __fsOptions(options, ["recursive"]);
    },
    () => __fsMkdirSync(value, options),
    callback,
  );
};
const __fsWriteFile = (value, data, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsErrorOnlyCallback(
    () => { __fsPath(value); __fsBytes(data); __fsWriteOptions(options, false); },
    () => __fsWriteFileSync(value, data, options),
    callback,
  );
};
const __fsAppendFile = (value, data, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsErrorOnlyCallback(
    () => { __fsPath(value); __fsBytes(data); __fsWriteOptions(options, true); },
    () => __fsAppendFileSync(value, data, options),
    callback,
  );
};
const __fsReaddir = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsCallback(
    () => { __fsPath(value); __fsReaddirOptions(options); },
    () => __fsReaddirSync(value, options),
    callback,
  );
};
const __fsUnlink = (value, callback) => {
  __fsErrorOnlyCallback(
    () => __fsPath(value),
    () => __fsUnlinkSync(value),
    callback,
  );
};
const __fsRm = (value, options, callback) => {
  [options, callback] = __fsCallbackArgs(options, callback);
  __fsErrorOnlyCallback(
    () => { __fsPath(value); __fsOptions(options, ["recursive", "force"]); },
    () => __fsRmSync(value, options),
    callback,
  );
};
const __fsPromisesSurface = {
  // The promise form validates inside the promise, so an argument error
  // rejects instead of throwing. Workerd makes the same split, because a
  // caller of a promise API has no synchronous frame to catch.
  async access(...args) { return __fsAccessSync(...args); },
  async mkdir(...args) { return __fsMkdirSync(...args); },
  async stat(...args) { return __fsStatSync(...args); },
  async lstat(...args) { return __fsLstatSync(...args); },
  async realpath(...args) { return __fsRealpathSync(...args); },
  async readFile(...args) { return __fsReadFileSync(...args); },
  async writeFile(...args) { return __fsWriteFileSync(...args); },
  async appendFile(...args) { return __fsAppendFileSync(...args); },
  async readdir(...args) { return __fsReaddirSync(...args); },
  async unlink(...args) { return __fsUnlinkSync(...args); },
  async rm(...args) { return __fsRmSync(...args); },
};
// A namespace import gets a fixed export set when V8 links the module, so a
// partial module must enumerate unsupported Node exports too. A get trap alone
// keeps default and named imports loud but silently omits these names from a
// namespace. Keep the unsupported names lazy: materializing every stub in
// every isolate would charge Workers that use only the implemented subset.
const __fsNamespaceProxy = (surface, path, names, enoentNames = []) => {
  const namespaceNames = new Set([...Reflect.ownKeys(surface), ...names]);
  const enoentNameSet = new Set(enoentNames);
  return new Proxy(surface, {
    get: (target, p) => {
      if (Reflect.has(target, p)) return Reflect.get(target, p);
      if (enoentNameSet.has(p)) return __enoent;
      if (typeof p !== "string") return undefined;
      return __nodeStubFor(path + "." + p);
    },
    ownKeys: () => [...namespaceNames],
    // A lazy name has no descriptor on the target, so the synthetic one below
    // completes to `writable: false`. Without this trap an assignment would
    // reach OrdinarySet, read that descriptor off the proxy as the receiver,
    // and throw "Cannot redefine property". CommonJS dependencies patch a
    // builtin at module scope, so the throw takes the whole Worker down at
    // load. Write through to the surface instead, which also promotes the name
    // to a real own property and keeps the descriptor honest from then on.
    // Materializing a complete descriptor in the trap below would fix the
    // assignment too, but it would charge every Worker for all the stubs the
    // moment anything enumerates the namespace.
    set: (target, p, value) => Reflect.set(target, p, value),
    getOwnPropertyDescriptor: (target, p) =>
      Reflect.getOwnPropertyDescriptor(target, p) ??
        (namespaceNames.has(p)
          ? { configurable: true, enumerable: true }
          : undefined),
  });
};
const __fsPromises = __celld.__fsPromises = __fsNamespaceProxy(
  __fsPromisesSurface,
  "node:fs/promises",
  [
    "chmod", "chown", "copyFile", "cp", "lchmod", "lchown",
    "link", "lutimes", "mkdtemp", "open", "opendir", "readlink",
    "rename", "rmdir", "statfs", "symlink", "truncate",
    "utimes", "watch",
  ],
);
const __fsSurface = {
  Stats: __FsStats,
  constants: __fsConstants,
  promises: __fsPromises,
  accessSync: __fsAccessSync,
  access: __fsAccess,
  existsSync: __fsExistsSync,
  mkdirSync: __fsMkdirSync,
  statSync: __fsStatSync,
  lstatSync: __fsLstatSync,
  realpathSync: __fsRealpathSync,
  readFileSync: __fsReadFileSync,
  stat: __fsStat,
  lstat: __fsLstat,
  realpath: __fsRealpath,
  readFile: __fsReadFile,
  mkdir: __fsMkdir,
  writeFileSync: __fsWriteFileSync,
  appendFileSync: __fsAppendFileSync,
  readdirSync: __fsReaddirSync,
  unlinkSync: __fsUnlinkSync,
  rmSync: __fsRmSync,
  writeFile: __fsWriteFile,
  appendFile: __fsAppendFile,
  readdir: __fsReaddir,
  unlink: __fsUnlink,
  rm: __fsRm,
};
const __fsNamespaceNames = [
  "Dir", "Dirent", "ReadStream", "WriteStream", "_toUnixTimestamp",
  "chmod", "chmodSync", "chown", "chownSync",
  "close", "closeSync", "copyFile", "copyFileSync", "cp", "cpSync",
  "createReadStream", "createWriteStream", "exists", "fchmod", "fchmodSync",
  "fchown", "fchownSync", "fdatasync", "fdatasyncSync", "fstat", "fstatSync",
  "fsync", "fsyncSync", "ftruncate", "ftruncateSync", "futimes", "futimesSync",
  "lchmod", "lchmodSync", "lchown", "lchownSync", "link", "linkSync",
  "lutimes", "lutimesSync", "mkdtemp", "mkdtempSync", "open", "openSync",
  "opendir", "opendirSync", "read", "readSync",
  "readlink", "readlinkSync", "readv", "readvSync", "rename", "renameSync",
  "rmdir", "rmdirSync", "statfs", "statfsSync", "symlink",
  "symlinkSync", "truncate", "truncateSync",
  "unwatchFile", "utimes", "utimesSync", "watch", "watchFile", "write",
  "writeSync", "writev", "writevSync",
];
// Writes, appends, directory listing and removal work on the request's `/tmp`.
// Everything else stays an explicit unsupported surface until a failing
// application seam requires it. `readlinkSync` fails with ENOENT so
// dependencies can take their no-filesystem fallback path.
__celld.__fs = __fsNamespaceProxy(
  __fsSurface,
  "node:fs",
  __fsNamespaceNames,
  ["readlinkSync"],
);
const __bridgeResponseStream = (body, requestControllers) => {
  const streamId = __response_stream_create();
  const pump = (async () => {
    const reader = body.getReader();
    const consumerClosed = __response_stream_closed(streamId)
      .then((status) => status === "cancelled"
        ? { consumerClosed: true }
        : new Promise(() => {}));
    const cancelProducer = async () => {
      const reason = new Error("The client has disconnected");
      for (const controller of requestControllers || []) {
        if (!controller.signal.aborted) controller.abort(reason);
      }
      try {
        await reader.cancel(reason);
      } catch {}
      await __response_stream_close(streamId, "");
    };
    try {
      for (;;) {
        const result = await Promise.race([
          reader.read().then((read) => ({ read })),
          consumerClosed,
        ]);
        if (result.consumerClosed) {
          await cancelProducer();
          return;
        }
        if (result.read.done) {
          await __response_stream_close(streamId, "");
          return;
        }
        const bytes = __bodyBytes(result.read.value);
        for (let offset = 0; offset < bytes.byteLength; offset += 64 * 1024) {
          await __response_stream_write(
            streamId,
            bytes.subarray(offset, offset + 64 * 1024),
          );
        }
      }
    } catch (error) {
      if (String(error).includes("response stream consumer canceled")) {
        await cancelProducer();
        return;
      }
      await __response_stream_close(streamId, String(error));
    }
  })();
  __registerWaitUntil(pump);
  return streamId;
};
__celld.__readResponse = (r) => {
  if (!(r instanceof __Response)) {
    return {
      status: 200,
      bodyBytes: new TextEncoder().encode(String(r)),
      bodyStreamId: 0,
      headersJson: "[]",
      wsTargetJson: "null",
      workerSocketId: 0,
    };
  }
  // Keep the network-error marker out of the HTTP response fields. If status
  // zero reaches Rust as an ordinary response, the outer server can report
  // only a generic invalid status instead of the Worker contract failure.
  if (r.type === "error" || r.status === 0)
    return { error: __ERROR_RESPONSE_MESSAGE };
  let workerSocketId = 0;
  let wsTarget = r._wsTarget || (r.webSocket && r.webSocket._target) || null;
  if (r.status === 101 && r.webSocket && wsTarget === null) {
    const server = r.webSocket._peer;
    if (server && server._accepted) {
      workerSocketId = server._id;
      // Install the host queue before the pump asks for its first frame. The
      // target marker makes sends use that queue instead of remaining in the
      // pair's pre-upgrade buffer.
      __ws_prepare_worker_handoff(workerSocketId);
      server._target = { id: workerSocketId, scope: "" };
      server._polled = true;
      __mapSet(__sockets, workerSocketId, server);
      server._startPump();
      server._flushPending();
    }
  }
  // A socket `fetch()` upgraded and the Worker returned unaccepted: the host
  // already owns its connection, so the client takes the isolate's place on
  // it instead of a pair's server end. An accepted socket is the Worker's own
  // to read, and keeps its isolate-side pump.
  let upstreamSocketId = 0;
  // A string answer with the headers it was given by default is the common
  // answer: its one header is known, so nothing is built to say it.
  const plain = __headersOnlyDefaultType(r.headers);
  let headers = plain ? __PLAIN_TEXT_HEADERS : Array.from(r.headers);
  const upstream = r.webSocket;
  if (r.status === 101 && upstream && wsTarget === null && workerSocketId === 0 &&
      !upstream._peer && upstream._outbound && upstream._polled &&
      upstream._boundTarget === null && !upstream._transferred &&
      __mapGet(__sockets, upstream._id) === upstream) {
    if (!upstream._accepted &&
        upstream.readyState === WebSocket.READY_STATE_CONNECTING &&
        __ws_prepare_upstream_handoff(upstream._id)) {
      upstreamSocketId = upstream._id;
      __mapDelete(__sockets, upstreamSocketId);
      // The client is the socket's only user from here: the Worker's own
      // accept(), send() and close() would mix frames into the client's.
      upstream._transferred = true;
      upstream.readyState = WebSocket.READY_STATE_CLOSED;
      // The subprotocol the upstream chose is the one the client is told,
      // and the only one: a value the Worker set itself would be a second.
      headers = headers.filter(([name]) => name.toLowerCase() !== "sec-websocket-protocol");
      if (upstream.protocol) headers.push(["sec-websocket-protocol", upstream.protocol]);
    }
  }
  const bodyStreamId = r._bodyBytes === null
    ? typeof __hostStreamId(r.body) === "number" &&
        !r.__celldRequestControllers
      ? __hostStreamId(r.body)
      : __bridgeResponseStream(
        r.body,
        r.__celldRequestControllers,
      )
    : 0;
  if (bodyStreamId) {
    return {
      status: r.status,
      bodyBytes: new Uint8Array(),
      bodyStreamId,
      headersJson: plain ? __PLAIN_TEXT_HEADERS_JSON : JSON.stringify(headers),
      wsTargetJson: JSON.stringify(wsTarget),
      workerSocketId,
      upstreamSocketId,
    };
  }
  const bytes = r._bodyBytes;
  return {
    status: r.status,
    bodyBytes: bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
    bodyStreamId: 0,
    headersJson: plain ? __PLAIN_TEXT_HEADERS_JSON : JSON.stringify(headers),
    wsTargetJson: JSON.stringify(wsTarget),
    workerSocketId,
    upstreamSocketId,
  };
};
