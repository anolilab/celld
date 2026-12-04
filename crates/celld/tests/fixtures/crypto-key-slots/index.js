import crypto from "node:crypto";

const data = new TextEncoder().encode("hello");
const hex = (buffer) =>
  [...new Uint8Array(buffer)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
// What a call did, as text: the outcome of an attack is its error name.
const outcome = async (run) => {
  try {
    return `ok: ${await run()}`;
  } catch (error) {
    return `${error.name}`;
  }
};
const hmacKey = (extractable, usages = ["sign", "verify"]) =>
  crypto.subtle.generateKey({ name: "HMAC", hash: "SHA-256" }, extractable, usages);

export default {
  async fetch(request) {
    if (new URL(request.url).pathname === "/__ready") return new Response("ready");
    const out = {};
    const key = await hmacKey(false);

    // Nothing on the key, or its prototype chain, holds the raw bytes.
    const names = new Set();
    for (let object = key; object; object = Object.getPrototypeOf(object)) {
      for (const name of Reflect.ownKeys(object)) names.add(String(name));
    }
    out.ownNames = Object.getOwnPropertyNames(key).sort();
    out.ownSymbols = Object.getOwnPropertySymbols(key).length;
    out.materialNames = [...names].filter((name) => /material/i.test(name));
    out.holdsBytes = [...names].some((name) => {
      try {
        const value = key[name];
        return value !== null && typeof value === "object" &&
          ("bytes" in value || "material" in value);
      } catch {
        return false;
      }
    });

    // The algorithm is frozen, and changing what it reports changes nothing.
    const before = hex(await crypto.subtle.sign("HMAC", key, data));
    out.algorithmFrozen = Object.isFrozen(key.algorithm) && Object.isFrozen(key.algorithm.hash);
    out.mutateHash = await outcome(() => {
      key.algorithm.hash.name = "SHA-1";
    });
    out.replaceAlgorithm = await outcome(() => {
      key.algorithm = { name: "HMAC", hash: { name: "SHA-512" } };
    });
    out.mutationChangedSignature = before !== hex(await crypto.subtle.sign("HMAC", key, data));

    // An object that only looks like a key is not one.
    const forged = Object.create(CryptoKey.prototype, {
      type: { value: "secret" },
      algorithm: { value: { name: "HMAC", hash: { name: "SHA-256" } } },
      extractable: { value: true },
      usages: { value: ["sign", "verify"] },
      __celldMaterial: { value: { bytes: new Uint8Array(32) } },
    });
    out.forgedSign = await outcome(async () => hex(await crypto.subtle.sign("HMAC", forged, data)));
    out.forgedExport = await outcome(() => crypto.subtle.exportKey("raw", forged));
    out.construct = await outcome(() => new CryptoKey());

    // A key is not cloned, alone or inside another value.
    out.clone = await outcome(() => structuredClone(key));
    out.cloneNested = await outcome(() => structuredClone({ inside: [key] }));

    // A guest that replaces `WeakMap.prototype.get` still sees no slot.
    let spied = 0;
    const get = WeakMap.prototype.get;
    WeakMap.prototype.get = function (target) {
      const value = get.call(this, target);
      if (value !== null && typeof value === "object" && "material" in value) spied++;
      return value;
    };
    try {
      await crypto.subtle.sign("HMAC", key, data);
    } finally {
      WeakMap.prototype.get = get;
    }
    out.slotsSeenByPatchedGet = spied;

    // Usages and extractability are enforced as before.
    const signOnly = await hmacKey(true, ["sign"]);
    out.verifyWithSignOnly = await outcome(() =>
      crypto.subtle.verify("HMAC", signOnly, new Uint8Array(32), data));
    out.exportNonExtractable = await outcome(() => crypto.subtle.exportKey("raw", key));
    const extractable = await hmacKey(true);
    out.exportExtractable = (await crypto.subtle.exportKey("raw", extractable)).byteLength;
    out.signVerify = await crypto.subtle.verify(
      "HMAC", key, await crypto.subtle.sign("HMAC", key, data), data);

    // The Web Crypto algorithms that read key material still work.
    const aes = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
      "encrypt",
      "decrypt",
    ]);
    const iv = new Uint8Array(12);
    const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, aes, data);
    out.aes = new TextDecoder().decode(await crypto.subtle.decrypt({ name: "AES-GCM", iv }, aes, sealed));
    const ec = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, [
      "sign",
      "verify",
    ]);
    const signature = await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, ec.privateKey, data);
    out.ecdsa = await crypto.subtle.verify(
      { name: "ECDSA", hash: "SHA-256" }, ec.publicKey, signature, data);
    const peer = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, [
      "deriveBits",
    ]);
    const mine = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, [
      "deriveBits",
    ]);
    const one = await crypto.subtle.deriveBits({ name: "ECDH", public: peer.publicKey }, mine.privateKey, 256);
    const two = await crypto.subtle.deriveBits({ name: "ECDH", public: mine.publicKey }, peer.privateKey, 256);
    out.ecdh = hex(one) === hex(two);
    out.ecdhForgedPeer = await outcome(() =>
      crypto.subtle.deriveBits({ name: "ECDH", public: forged }, mine.privateKey, 256));
    const hkdfBase = await crypto.subtle.importKey("raw", data, "HKDF", false, ["deriveBits"]);
    out.hkdf = (await crypto.subtle.deriveBits(
      { name: "HKDF", hash: "SHA-256", salt: data, info: data }, hkdfBase, 128)).byteLength;
    const wrapping = await crypto.subtle.generateKey({ name: "AES-KW", length: 256 }, false, [
      "wrapKey",
      "unwrapKey",
    ]);
    const wrapped = await crypto.subtle.wrapKey("raw", extractable, wrapping, "AES-KW");
    out.wrapUnwrap = (await crypto.subtle.unwrapKey(
      "raw", wrapped, wrapping, "AES-KW", { name: "HMAC", hash: "SHA-256" }, true, ["sign"],
    )).type;

    // And so do the node:crypto objects built on them.
    const secret = crypto.createSecretKey(Buffer.from("k".repeat(32)));
    // Building an Hmac reads the key's material first; whatever else it does
    // afterwards, it must not fail on the key.
    out.hmacWithKeyObject = await outcome(() =>
      crypto.createHmac("sha256", secret).update("x").digest("hex"));
    out.hmacWithCryptoKey = await outcome(() =>
      crypto.createHmac("sha256", extractable).update("x").digest("hex"));
    const fromWebCrypto = crypto.KeyObject.from(extractable);
    out.keyObjectType = fromWebCrypto.type;
    out.keyObjectExport = fromWebCrypto.export().length;
    out.keyObjectEquals = fromWebCrypto.equals(crypto.KeyObject.from(extractable));
    const asymmetric = crypto.KeyObject.from(ec.privateKey);
    out.asymmetric = `${asymmetric.type}/${asymmetric.asymmetricKeyType}`;
    out.toCryptoKey = (await crypto.subtle.sign(
      { name: "ECDSA", hash: "SHA-256" },
      asymmetric.toCryptoKey({ name: "ECDSA", namedCurve: "P-256" }, false, ["sign"]),
      data,
    )).byteLength > 0;

    return Response.json(out);
  },
};
