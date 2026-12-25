import { KeyObject } from "node:crypto";

// What a call did, as data: its result, or the error's name and message.
// Nothing recorded is key material.
const attempt = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};
const attemptSync = (run) => {
  try {
    return { ok: true, value: run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};

const text = new TextEncoder();
const bytes = (length, fill = 1) => new Uint8Array(length).fill(fill);
const hex = (buffer) =>
  [...new Uint8Array(buffer)].map((byte) => byte.toString(16).padStart(2, "0")).join("");

const USAGES = [
  "sign", "verify", "encrypt", "decrypt", "wrapKey", "unwrapKey", "deriveKey", "deriveBits", "bogus",
];
const shape = (key) => ({ type: key.type, usages: key.usages, extractable: key.extractable });

// One import (or generation) per single usage, and one with none.
async function importEach(format, data, algorithm, extractable) {
  const rows = {};
  for (const usage of [...USAGES, null]) {
    rows[usage ?? "none"] = await attempt(async () =>
      shape(await crypto.subtle.importKey(format, data, algorithm, extractable, usage === null ? [] : [usage])));
  }
  return rows;
}
async function generateEach(algorithm) {
  const rows = {};
  for (const usage of [...USAGES, null]) {
    rows[usage ?? "none"] = await attempt(async () => {
      const key = await crypto.subtle.generateKey(algorithm, true, usage === null ? [] : [usage]);
      return key.publicKey
        ? { publicUsages: key.publicKey.usages, privateUsages: key.privateKey.usages }
        : shape(key);
    });
  }
  return rows;
}
async function importPair(pair, algorithm) {
  const spki = await crypto.subtle.exportKey("spki", pair.publicKey);
  const pkcs8 = await crypto.subtle.exportKey("pkcs8", pair.privateKey);
  return {
    public: await importEach("spki", spki, algorithm, true),
    private: await importEach("pkcs8", pkcs8, algorithm, true),
  };
}

const RSA = { modulusLength: 1024, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" };
const HMAC = { name: "HMAC", hash: "SHA-256" };

const routes = {
  async "/import-usages"() {
    const pairs = {
      ECDSA: [{ name: "ECDSA", namedCurve: "P-256" }, ["sign", "verify"]],
      ECDH: [{ name: "ECDH", namedCurve: "P-256" }, ["deriveKey", "deriveBits"]],
      Ed25519: ["Ed25519", ["sign", "verify"]],
      X25519: ["X25519", ["deriveKey", "deriveBits"]],
      "RSA-OAEP": [{ name: "RSA-OAEP", ...RSA }, ["decrypt", "unwrapKey"]],
      "RSASSA-PKCS1-v1_5": [{ name: "RSASSA-PKCS1-v1_5", ...RSA }, ["sign", "verify"]],
      "RSA-PSS": [{ name: "RSA-PSS", ...RSA }, ["sign", "verify"]],
    };
    const out = {
      HMAC: await importEach("raw", text.encode("secret"), HMAC, true),
      "AES-GCM": await importEach("raw", bytes(16), "AES-GCM", true),
      "AES-CBC": await importEach("raw", bytes(16), "AES-CBC", true),
      "AES-CTR": await importEach("raw", bytes(16), "AES-CTR", true),
      "AES-KW": await importEach("raw", bytes(16), "AES-KW", true),
      HKDF: await importEach("raw", bytes(16), "HKDF", false),
      PBKDF2: await importEach("raw", bytes(16), "PBKDF2", false),
    };
    for (const [name, [algorithm, usages]] of Object.entries(pairs)) {
      const pair = await crypto.subtle.generateKey(algorithm, true, usages);
      out[name] = await importPair(pair, { ...(typeof algorithm === "string" ? { name: algorithm } : algorithm) });
    }
    return out;
  },

  async "/generate-usages"() {
    return {
      HMAC: await generateEach(HMAC),
      "AES-GCM": await generateEach({ name: "AES-GCM", length: 128 }),
      "AES-KW": await generateEach({ name: "AES-KW", length: 128 }),
      ECDSA: await generateEach({ name: "ECDSA", namedCurve: "P-256" }),
      ECDH: await generateEach({ name: "ECDH", namedCurve: "P-256" }),
      Ed25519: await generateEach("Ed25519"),
      X25519: await generateEach("X25519"),
    };
  },

  async "/operations"() {
    const out = {};
    const hmac = (usages) => crypto.subtle.importKey("raw", text.encode("secret"), HMAC, true, usages);
    const signOnly = await hmac(["sign"]);
    const verifyOnly = await hmac(["verify"]);
    const message = text.encode("message");
    const signature = await crypto.subtle.sign("HMAC", signOnly, message);
    out.hmac = {
      signWithVerifyOnly: await attempt(() => crypto.subtle.sign("HMAC", verifyOnly, message)),
      verifyWithSignOnly: await attempt(() => crypto.subtle.verify("HMAC", signOnly, signature, message)),
      verifyWithVerifyOnly: await attempt(() => crypto.subtle.verify("HMAC", verifyOnly, signature, message)),
      duplicateUsages: await attempt(async () => (await hmac(["sign", "sign"])).usages),
      wrongAlgorithm: await attempt(() => crypto.subtle.sign("ECDSA", signOnly, message)),
      wrongAlgorithmObject: await attempt(() => crypto.subtle.sign({ name: "AES-GCM" }, signOnly, message)),
    };

    const iv = bytes(12, 0);
    const aesEncrypt = await crypto.subtle.importKey("raw", bytes(16), "AES-GCM", true, ["encrypt"]);
    const aesDecrypt = await crypto.subtle.importKey("raw", bytes(16), "AES-GCM", true, ["decrypt"]);
    const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, aesEncrypt, text.encode("x"));
    const wrapped = await crypto.subtle.wrapKey("raw", aesDecrypt, aesEncrypt, { name: "AES-GCM", iv })
      .catch(() => null);
    out.aes = {
      decryptWithEncryptOnly: await attempt(() => crypto.subtle.decrypt({ name: "AES-GCM", iv }, aesEncrypt, sealed)),
      encryptWithDecryptOnly: await attempt(() => crypto.subtle.encrypt({ name: "AES-GCM", iv }, aesDecrypt, text.encode("x"))),
      wrapWithEncryptOnly: await attempt(() => crypto.subtle.wrapKey("raw", aesDecrypt, aesEncrypt, { name: "AES-GCM", iv })),
      unwrapWithEncryptOnly: await attempt(() =>
        crypto.subtle.unwrapKey("raw", wrapped ?? bytes(32), aesEncrypt, { name: "AES-GCM", iv }, "AES-GCM", true, ["encrypt"])),
      wrongAlgorithm: await attempt(() => crypto.subtle.encrypt({ name: "AES-CBC", iv: bytes(16) }, aesEncrypt, text.encode("x"))),
    };

    const wrapOnly = await crypto.subtle.importKey("raw", bytes(16), "AES-KW", true, ["wrapKey"]);
    out.aesKw = {
      encrypt: await attempt(() => crypto.subtle.encrypt({ name: "AES-KW" }, wrapOnly, bytes(16))),
      encryptWithAnotherKey: await attempt(() => crypto.subtle.encrypt({ name: "AES-KW" }, aesEncrypt, bytes(16))),
      wrap: await attempt(async () => (await crypto.subtle.wrapKey("raw", aesEncrypt, wrapOnly, "AES-KW")).byteLength),
      unwrapWithoutUsage: await attempt(async () => {
        const kwWrapped = await crypto.subtle.wrapKey("raw", aesEncrypt, wrapOnly, "AES-KW");
        return crypto.subtle.unwrapKey("raw", kwWrapped, wrapOnly, "AES-KW", "AES-GCM", true, ["encrypt"]);
      }),
    };

    const ecdsa = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
    const ecdsaParams = { name: "ECDSA", hash: "SHA-256" };
    const ecSignature = await crypto.subtle.sign(ecdsaParams, ecdsa.privateKey, message);
    out.ecdsa = {
      signWithPublic: await attempt(() => crypto.subtle.sign(ecdsaParams, ecdsa.publicKey, message)),
      verifyWithPrivate: await attempt(() => crypto.subtle.verify(ecdsaParams, ecdsa.privateKey, ecSignature, message)),
      verifyWithPublic: await attempt(() => crypto.subtle.verify(ecdsaParams, ecdsa.publicKey, ecSignature, message)),
    };

    const ed = await crypto.subtle.generateKey("Ed25519", true, ["sign", "verify"]);
    const edSignature = await crypto.subtle.sign("Ed25519", ed.privateKey, message);
    out.ed25519 = {
      signWithPublic: await attempt(() => crypto.subtle.sign("Ed25519", ed.publicKey, message)),
      encrypt: await attempt(() => crypto.subtle.encrypt("Ed25519", ed.publicKey, text.encode("x"))),
      verifyWithPublic: await attempt(() => crypto.subtle.verify("Ed25519", ed.publicKey, edSignature, message)),
      legacyName: await attempt(() => crypto.subtle.verify("NODE-ED25519", ed.publicKey, edSignature, message)),
    };
    return out;
  },

  async "/derive"() {
    const out = {};
    const ecdh = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveKey", "deriveBits"]);
    const aes = { name: "AES-GCM", length: 128 };
    out.ecdh = {
      deriveBitsWithPublic: await attempt(() =>
        crypto.subtle.deriveBits({ name: "ECDH", public: ecdh.publicKey }, ecdh.publicKey, 256)),
      deriveBits: await attempt(async () =>
        (await crypto.subtle.deriveBits({ name: "ECDH", public: ecdh.publicKey }, ecdh.privateKey, 256)).byteLength),
      deriveKey: await attempt(async () =>
        shape(await crypto.subtle.deriveKey({ name: "ECDH", public: ecdh.publicKey }, ecdh.privateKey, aes, true, ["encrypt"]))),
    };

    const hkdf = { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(), info: new Uint8Array() };
    const forBits = await crypto.subtle.importKey("raw", bytes(16), "HKDF", false, ["deriveBits"]);
    const forKey = await crypto.subtle.importKey("raw", bytes(16), "HKDF", false, ["deriveKey"]);
    out.hkdf = {
      deriveBits: await attempt(async () => hex(await crypto.subtle.deriveBits(hkdf, forBits, 128))),
      deriveKeyWithBitsOnly: await attempt(() => crypto.subtle.deriveKey(hkdf, forBits, { ...HMAC, length: 128 }, true, ["sign"])),
      deriveBitsWithKeyOnly: await attempt(() => crypto.subtle.deriveBits(hkdf, forKey, 128)),
      deriveKeyWithKeyOnly: await attempt(async () =>
        (await crypto.subtle.deriveKey(hkdf, forKey, { ...HMAC, length: 128 }, true, ["sign"])).usages),
    };

    const password = await crypto.subtle.importKey("raw", text.encode("password"), "PBKDF2", false, ["deriveBits", "deriveKey"]);
    const pbkdf2 = { name: "PBKDF2", hash: "SHA-256", salt: text.encode("salt"), iterations: 10 };
    out.pbkdf2 = {
      deriveBits: await attempt(async () => hex(await crypto.subtle.deriveBits(pbkdf2, password, 128))),
      deriveKeyWithOtherUsage: await attempt(() => crypto.subtle.deriveKey(pbkdf2, password, aes, true, ["sign"])),
      deriveKeyWithNoUsage: await attempt(() => crypto.subtle.deriveKey(pbkdf2, password, aes, true, [])),
    };
    return out;
  },

  async "/isolation"() {
    const out = {};
    const key = await crypto.subtle.importKey("raw", text.encode("s"), HMAC, false, ["sign"]);
    out.ownNames = Object.getOwnPropertyNames(key).sort();
    out.ownSymbols = Object.getOwnPropertySymbols(key).length;
    out.constructed = attemptSync(() => new CryptoKey());
    out.called = attemptSync(() => CryptoKey.call({}));
    out.constructorLength = CryptoKey.length;
    out.tag = String(key);

    // An object that only looks like a key is not one.
    const forged = Object.create(CryptoKey.prototype);
    Object.assign(forged, { type: "secret", algorithm: key.algorithm, extractable: false, usages: ["sign"] });
    out.forgedSign = await attempt(() => crypto.subtle.sign("HMAC", forged, text.encode("m")));
    out.forgedExport = await attempt(() => crypto.subtle.exportKey("raw", forged));

    // Reflecting on a key's algorithm cannot change what it does.
    const before = hex(await crypto.subtle.sign("HMAC", key, text.encode("m")));
    out.mutateHash = attemptSync(() => { key.algorithm.hash.name = "SHA-1"; });
    out.replaceAlgorithm = attemptSync(() => { key.algorithm = { name: "HMAC", hash: { name: "SHA-512" } }; });
    out.pushUsage = attemptSync(() => { key.usages.push("verify"); });
    out.usagesAfterPush = key.usages;
    out.frozen = [Object.isFrozen(key.algorithm), Object.isFrozen(key.algorithm.hash), Object.isFrozen(key.usages)];
    out.signatureUnchanged = before === hex(await crypto.subtle.sign("HMAC", key, text.encode("m")));
    const descriptor = Object.getOwnPropertyDescriptor(key, "algorithm");
    out.descriptor = { writable: descriptor.writable, enumerable: descriptor.enumerable, accessor: descriptor.get !== undefined };

    // A key is not cloned, and the material of one that cannot be exported
    // cannot be had through node:crypto either.
    out.cloneKey = await attempt(() => structuredClone(key));
    out.cloneNested = await attempt(() => structuredClone({ inside: [key] }));
    out.keyObjectExport = await attempt(() => new Uint8Array(KeyObject.from(key).export()).byteLength);
    out.exportNonExtractable = await attempt(() => crypto.subtle.exportKey("raw", key));
    return out;
  },
};

export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/__ready") return new Response("ready");
    const route = routes[path];
    if (route === undefined) return new Response("not found", { status: 404 });
    return Response.json(await route());
  },
};
