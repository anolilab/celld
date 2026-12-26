import nodeCrypto, { KeyObject } from "node:crypto";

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

  // The fields of a JSON Web Key that say what the key may be used for: they are
  // checked against the usages and the extractability asked for.
  async "/jwk"() {
    const out = {};
    const tryImport = (jwk, algorithm, extractable, usages) =>
      attempt(async () => shape(await crypto.subtle.importKey("jwk", jwk, algorithm, extractable, usages)));
    const pair = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
    const pub = await crypto.subtle.exportKey("jwk", pair.publicKey);
    const priv = await crypto.subtle.exportKey("jwk", pair.privateKey);
    const ec = { name: "ECDSA", namedCurve: "P-256" };
    out.ec = {
      public: await tryImport(pub, ec, true, ["verify"]),
      publicWithSign: await tryImport(pub, ec, true, ["sign"]),
      privateKeyOpsLack: await tryImport({ ...priv, key_ops: ["verify"] }, ec, true, ["sign"]),
      useEnc: await tryImport({ ...pub, use: "enc" }, ec, true, ["verify"]),
      useSig: await tryImport({ ...pub, use: "sig" }, ec, true, ["verify"]),
      extFalseExtractable: await tryImport({ ...pub, ext: false }, ec, true, ["verify"]),
      extFalseNot: await tryImport({ ...pub, ext: false }, ec, false, ["verify"]),
      keyOpsHave: await tryImport({ ...pub, key_ops: ["verify"] }, ec, true, ["verify"]),
      keyOpsNotAList: await tryImport({ ...pub, key_ops: "verify" }, ec, true, ["verify"]),
      // The two runtimes export different fields, so the ones that matter here
      // are given.
      useEncNoUsages: await tryImport({ ...pub, key_ops: undefined, use: "enc" }, ec, true, []),
      useEncKeyOpsNoUsages: await tryImport({ ...pub, key_ops: ["verify"], use: "enc" }, ec, true, []),
    };
    // A key that encrypts or derives is marked `enc`.
    for (const [name, algorithm, usages, publicUsages] of [
      ["RSA-OAEP", { name: "RSA-OAEP", ...RSA }, ["decrypt"], ["encrypt"]],
      ["ECDH", { name: "ECDH", namedCurve: "P-256" }, ["deriveBits"], []],
      ["X25519", { name: "X25519" }, ["deriveBits"], []],
    ]) {
      const keys = await crypto.subtle.generateKey(algorithm, true, [...usages, ...publicUsages]);
      const bare = async (key) => ({ ...(await crypto.subtle.exportKey("jwk", key)), key_ops: undefined });
      const [open, closed] = [await bare(keys.publicKey), await bare(keys.privateKey)];
      out[name] = {
        publicEnc: await tryImport({ ...open, use: "enc" }, algorithm, true, publicUsages),
        privateEnc: await tryImport({ ...closed, use: "enc" }, algorithm, true, usages),
        privateSig: await tryImport({ ...closed, use: "sig" }, algorithm, true, usages),
      };
    }
    return out;
  },

  // The bytes of a key that cannot be exported never pass through a function a
  // script can replace. The keys here are made from bytes the script knows, so
  // that it can tell when they are shown to it: each operation runs with the
  // functions that build, copy, iterate and write arrays and buffers replaced
  // by ones that look for those bytes in what they are given.
  async "/secrecy"() {
    const secrets = [];
    const toBytes = (value) => {
      if (value instanceof ArrayBuffer) return new Uint8Array(value);
      if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
      return null;
    };
    const holds = (haystack, needle) => {
      for (let at = 0; at + needle.length <= haystack.length; at++) {
        let i = 0;
        while (i < needle.length && haystack[at + i] === needle[i]) i++;
        if (i === needle.length) return true;
      }
      return false;
    };
    const shows = (value, depth = 0) => {
      try {
        let list = null;
        if (typeof value === "string") {
          if (value.length < 32 || value[0] !== "[" && value[0] !== "{") return false;
          list = (value.match(/\d+/g) ?? []).map(Number);
        } else if (Array.isArray(value)) {
          if (value.length < 16) {
            return depth < 2 && value.some((item) => shows(item, depth + 1));
          }
          list = value;
        } else if (toBytes(value)) {
          list = toBytes(value);
        } else if (value !== null && typeof value === "object" && depth < 2) {
          return Object.values(value).some((item) => shows(item, depth + 1));
        }
        return list !== null && secrets.some((secret) => holds(list, secret));
      } catch {
        return false; // A spy must not throw into what it watches.
      }
    };
    // Every function the language gives a script for arrays, buffers, views,
    // strings, maps, sets, promises and JSON, and every getter of those, is
    // replaced by one that looks for the known bytes in what it is handed. What
    // the replacements themselves use is held aside first, and a replacement
    // does nothing while another is running.
    const apply = Reflect.apply;
    const ownKeys = Reflect.ownKeys;
    const describe = Object.getOwnPropertyDescriptor;
    const define = Object.defineProperty;
    const TypedArray = Object.getPrototypeOf(Uint8Array);
    const holders = [
      Array, Array.prototype, TypedArray, TypedArray.prototype, Uint8Array.prototype,
      ArrayBuffer, ArrayBuffer.prototype, DataView.prototype, JSON, Map.prototype,
      Set.prototype, Promise.prototype, String.prototype, TextDecoder.prototype,
      TextEncoder.prototype, Object, Number, BigInt.prototype,
    ];
    const never = new Set(["constructor", "prototype", "name", "length", "caller", "arguments", "callee"]);
    const watched = [];
    for (const holder of holders) {
      for (const key of ownKeys(holder)) {
        if (never.has(key)) continue;
        const descriptor = describe(holder, key);
        if (!descriptor?.configurable) continue;
        if (typeof descriptor.value === "function") watched.push([holder, key, descriptor, "value"]);
        else if (typeof descriptor.get === "function") watched.push([holder, key, descriptor, "get"]);
      }
    }
    let busy = false;
    const spied = async (operation) => {
      let seen = 0;
      for (const [holder, key, descriptor, slot] of watched) {
        const original = descriptor[slot];
        define(holder, key, {
          ...descriptor,
          [slot]: function (...args) {
            if (!busy) {
              busy = true;
              try {
                if (shows(this) || shows(args[0])) seen++;
              } finally {
                busy = false;
              }
            }
            return apply(original, this, args);
          },
        });
      }
      try {
        await operation();
      } finally {
        for (const [holder, key, descriptor] of watched) define(holder, key, descriptor);
      }
      return seen;
    };
    const secret = (buffer) => {
      const found = new Uint8Array(buffer.slice(0));
      secrets.push(found);
      return found;
    };
    const small = new TextEncoder().encode("data");
    const out = {};
    const twin = async (algorithm, usages) => {
      const pair = await crypto.subtle.generateKey(algorithm, true, usages);
      const der = secret(await crypto.subtle.exportKey("pkcs8", pair.privateKey));
      return {
        publicKey: pair.publicKey,
        privateKey: await crypto.subtle.importKey("pkcs8", der, algorithm, false, pair.privateKey.usages),
      };
    };
    const ecdsa = await twin({ name: "ECDSA", namedCurve: "P-256" }, ["sign", "verify"]);
    const ecdh = await twin({ name: "ECDH", namedCurve: "P-256" }, ["deriveBits", "deriveKey"]);
    const oaep = await twin({ name: "RSA-OAEP", ...RSA }, ["encrypt", "decrypt", "wrapKey", "unwrapKey"]);
    const kekBytes = secret(bytes(16, 7));
    const kek = await crypto.subtle.importKey("raw", kekBytes, "AES-KW", false, ["wrapKey", "unwrapKey"]);
    const aesBytes = secret(bytes(16, 9));
    const aes = await crypto.subtle.importKey("raw", aesBytes, "AES-GCM", false, ["encrypt", "decrypt"]);
    const hmacBytes = secret(bytes(32, 11));
    const hmac = await crypto.subtle.importKey("raw", hmacBytes, HMAC, false, ["sign", "verify"]);
    const inner = await crypto.subtle.generateKey({ name: "AES-GCM", length: 128 }, true, ["encrypt"]);
    const innerBytes = secret(await crypto.subtle.exportKey("raw", inner));
    const kdf = await crypto.subtle.importKey("raw", bytes(6), "HKDF", false, ["deriveKey", "deriveBits"]);
    const hkdf = { name: "HKDF", hash: "SHA-256", salt: new Uint8Array(), info: new Uint8Array() };
    secret(await crypto.subtle.deriveBits(hkdf, kdf, 128));
    secret(await crypto.subtle.deriveBits({ name: "ECDH", public: ecdh.publicKey }, ecdh.privateKey, 256));
    const wrapped = await crypto.subtle.wrapKey("raw", inner, kek, "AES-KW");
    const sealedInner = await crypto.subtle.wrapKey("raw", inner, oaep.publicKey, { name: "RSA-OAEP" });
    const aesSealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv: bytes(12, 0) }, aes, small);
    const rsaSealed = await crypto.subtle.encrypt({ name: "RSA-OAEP" }, oaep.publicKey, small);
    const signature = await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, ecdsa.privateKey, small);
    const ecdsaParams = { name: "ECDSA", hash: "SHA-256" };
    out.sign = await spied(() => crypto.subtle.sign(ecdsaParams, ecdsa.privateKey, small));
    out.verify = await spied(() => crypto.subtle.verify(ecdsaParams, ecdsa.publicKey, signature, small));
    out.hmacSign = await spied(() => crypto.subtle.sign("HMAC", hmac, small));
    out.hmacVerify = await spied(() => crypto.subtle.verify("HMAC", hmac, bytes(32), small));
    out.encryptAes = await spied(() => crypto.subtle.encrypt({ name: "AES-GCM", iv: bytes(12, 0) }, aes, small));
    out.decryptAes = await spied(() => crypto.subtle.decrypt({ name: "AES-GCM", iv: bytes(12, 0) }, aes, aesSealed));
    out.decryptRsa = await spied(() => crypto.subtle.decrypt({ name: "RSA-OAEP" }, oaep.privateKey, rsaSealed));
    out.deriveKeyEcdh = await spied(() =>
      crypto.subtle.deriveKey({ name: "ECDH", public: ecdh.publicKey }, ecdh.privateKey, { name: "AES-GCM", length: 128 }, false, ["encrypt"]));
    out.deriveKeyHkdf = await spied(() =>
      crypto.subtle.deriveKey(hkdf, kdf, { name: "AES-GCM", length: 128 }, false, ["encrypt"]));
    out.unwrapWithKek = await spied(() =>
      crypto.subtle.unwrapKey("raw", wrapped, kek, "AES-KW", { name: "AES-GCM" }, false, ["encrypt"]));
    out.unwrapWithRsa = await spied(() =>
      crypto.subtle.unwrapKey("raw", sealedInner, oaep.privateKey, { name: "RSA-OAEP" }, { name: "AES-GCM" }, false, ["encrypt"]));
    out.unwrapJwk = await spied(async () => {
      const jwkWrapped = await crypto.subtle.wrapKey("jwk", inner, kek, "AES-KW").catch(() => null);
      if (jwkWrapped) await crypto.subtle.unwrapKey("jwk", jwkWrapped, kek, "AES-KW", { name: "AES-GCM" }, false, ["encrypt"]).catch(() => {});
    });
    // A secret key read from a JSON Web Key: the bytes decoded from `k` are the
    // key's, and no function a script can replace is handed them.
    const jwkBytes = secret(bytes(32, 13));
    const jwkOct = {
      kty: "oct",
      alg: "HS256",
      k: btoa(String.fromCharCode(...jwkBytes)).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", ""),
    };
    const hmacFromJwk = await crypto.subtle.importKey("jwk", jwkOct, HMAC, false, ["sign"]);
    out.importJwkOct = await spied(() => crypto.subtle.importKey("jwk", jwkOct, HMAC, false, ["sign"]));
    out.importJwkAes = await spied(() =>
      crypto.subtle.importKey("jwk", { ...jwkOct, alg: undefined, k: jwkOct.k.slice(0, 22) }, "AES-GCM", false, ["encrypt"]));
    out.signWithJwkKey = await spied(() => crypto.subtle.sign("HMAC", hmacFromJwk, small));
    out.generateEcdsa = await spied(() => crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, false, ["sign"]));
    out.generateAes = await spied(() => crypto.subtle.generateKey({ name: "AES-GCM", length: 128 }, false, ["encrypt"]));
    out.generateHmac = await spied(() => crypto.subtle.generateKey(HMAC, false, ["sign"]));
    // The same through node:crypto, which reads the key of a CryptoKey too.
    out.nodeHmac = await spied(async () => {
      try {
        nodeCrypto.createHmac("sha256", hmac).update("data").digest("hex");
      } catch {
        // Whether the key is accepted is not what is asked.
      }
    });
    out.nodeSign = await spied(async () => {
      try {
        nodeCrypto.sign("sha256", Buffer.from("data"), KeyObject.from(ecdsa.privateKey));
      } catch {
        // The same.
      }
    });
    out.nodeKeyObject = await spied(async () => {
      try {
        KeyObject.from(aes).export();
      } catch {
        // A key that cannot be exported says so.
      }
    });
    out.replaced = watched.length > 300;
    out.knownSecrets = secrets.length;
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
    const pair = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, false, ["sign", "verify"]);
    out.keyObjectToCryptoKey = attemptSync(() => {
      KeyObject.from(pair.privateKey).toCryptoKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign"]);
    });
    const wrapper = await crypto.subtle.importKey("raw", bytes(16), "AES-GCM", true, ["encrypt"]);
    out.wrapNonExtractableWithoutUsage = await attempt(() =>
      crypto.subtle.wrapKey("raw", key, wrapper, { name: "AES-GCM", iv: bytes(12) }));

    // No code of the script's own sees a key's bytes while the key is used.
    const seen = [];
    Object.defineProperty(Array.prototype, "toJSON", {
      configurable: true, value() { if (this.length > 32) seen.push(this.length); return this; },
    });
    try {
      await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, pair.privateKey, bytes(4));
    } finally {
      delete Array.prototype.toJSON;
    }
    out.bytesSeen = seen.length;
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
