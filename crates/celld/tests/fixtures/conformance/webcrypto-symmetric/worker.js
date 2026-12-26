// What a call did, as data: its result, or the error's name and message.
const attempt = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};

// The members that hold a value, in the order they are listed: workerd lists
// every member of the dictionary, the empty ones too.
const defined = (object) => Object.keys(object).filter((name) => object[name] !== undefined);
const hex = (buffer) =>
  [...new Uint8Array(buffer)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
const base64url = (bytes) =>
  btoa(String.fromCharCode(...bytes)).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
const ramp = (length) => Uint8Array.from({ length }, (_, index) => (index * 7 + 3) & 0xff);
const k = (length) => base64url(ramp(length));
const shape = (key) => ({
  type: key.type,
  extractable: key.extractable,
  usages: key.usages,
  algorithm: key.algorithm,
});

const HMAC = { name: "HMAC", hash: "SHA-256" };
const jwk = (fields) => ({ kty: "oct", k: k(32), ...fields });
const dropped = (fields, name) => {
  const { [name]: _, ...rest } = jwk(fields);
  return rest;
};

const importRow = (data, algorithm, extractable = true, usages = ["sign", "verify"]) =>
  attempt(async () => shape(await crypto.subtle.importKey("jwk", data, algorithm, extractable, usages)));

const routes = {
  async "/jwk-import"() {
    const out = {};
    // HMAC.
    out.hmacPlain = await importRow(jwk({}), HMAC);
    out.hmacAlg = await importRow(jwk({ alg: "HS256" }), HMAC);
    out.hmacAlgOtherHash = await importRow(jwk({ alg: "HS512" }), HMAC);
    out.hmacAlgOfAes = await importRow(jwk({ alg: "A256GCM" }), HMAC);
    out.hmacAlgNotText = await importRow(jwk({ alg: 7 }), HMAC);
    out.hmacLengthGiven = await importRow(jwk({}), { ...HMAC, length: 256 });
    out.hmacLengthShort = await importRow(jwk({}), { ...HMAC, length: 128 });
    out.hmacLengthLong = await importRow(jwk({}), { ...HMAC, length: 512 });
    out.hmacLength250 = await importRow(jwk({}), { ...HMAC, length: 250 });
    out.hmacLength249 = await importRow(jwk({}), { ...HMAC, length: 249 });
    out.hmacLength248 = await importRow(jwk({}), { ...HMAC, length: 248 });
    out.hmacLength255 = await importRow(jwk({}), { ...HMAC, length: 255 });
    out.hmacLength0 = await importRow(jwk({}), { ...HMAC, length: 0 });
    for (const hash of ["MD5", "SHA-224"]) {
      out[`hmac ${hash}`] = await importRow(jwk({}), { name: "HMAC", hash });
      out[`hmac ${hash} with alg`] = await importRow(jwk({ alg: "HS256" }), { name: "HMAC", hash });
      out[`hmac ${hash} raw`] = await attempt(async () =>
        shape(await crypto.subtle.importKey("raw", ramp(32), { name: "HMAC", hash }, true, ["sign"])));
      out[`hmac ${hash} export`] = await attempt(async () => {
        const key = await crypto.subtle.importKey("raw", ramp(32), { name: "HMAC", hash }, true, ["sign"]);
        return crypto.subtle.exportKey("jwk", key);
      });
    }
    out.hmacNoHash = await importRow(jwk({}), { name: "HMAC" });
    out.hmacSha1 = await importRow(jwk({ alg: "HS1" }), { name: "HMAC", hash: "SHA-1" });
    out.hmacSha384 = await importRow(jwk({ alg: "HS384" }), { name: "HMAC", hash: "SHA-384" });
    out.hmacSha512 = await importRow(jwk({ alg: "HS512" }), { name: "HMAC", hash: "SHA-512" });
    // The fields every key has.
    out.ktyMissing = await importRow(dropped({}, "kty"), HMAC);
    out.ktyRsa = await importRow(jwk({ kty: "RSA" }), HMAC);
    out.ktyNotText = await importRow(jwk({ kty: 5 }), HMAC);
    out.kMissing = await importRow(dropped({}, "k"), HMAC);
    out.kNotText = await importRow(jwk({ k: 12 }), HMAC);
    out.kNotBase64 = await importRow(jwk({ k: "***" }), HMAC);
    out.kPadded = await importRow(jwk({ k: k(32) + "=" }), HMAC);
    out.kStandardAlphabet = await importRow(jwk({ k: "+/+/+/+/" }), HMAC);
    out.kEmpty = await importRow(jwk({ k: "" }), HMAC);
    out.kOneByte = await importRow(jwk({ k: k(1) }), HMAC);
    out.kWrongLengthChar = await importRow(jwk({ k: "A" }), HMAC);
    // ext, use and key_ops.
    out.extFalseNotExtractable = await importRow(jwk({ ext: false }), HMAC, false);
    out.extFalseExtractable = await importRow(jwk({ ext: false }), HMAC, true);
    out.extTrue = await importRow(jwk({ ext: true }), HMAC, true);
    out.extNotBoolean = await importRow(jwk({ ext: "no" }), HMAC, true);
    out.useSig = await importRow(jwk({ use: "sig" }), HMAC);
    out.useEnc = await importRow(jwk({ use: "enc" }), HMAC);
    out.useEncNoUsages = await importRow(jwk({ use: "enc" }), HMAC, true, []);
    out.useOther = await importRow(jwk({ use: "other" }), HMAC);
    out.useNotText = await importRow(jwk({ use: 3 }), HMAC);
    out.keyOpsAll = await importRow(jwk({ key_ops: ["sign", "verify"] }), HMAC);
    out.keyOpsMissingOne = await importRow(jwk({ key_ops: ["sign"] }), HMAC);
    out.keyOpsExtra = await importRow(jwk({ key_ops: ["sign", "verify", "encrypt"] }), HMAC);
    out.keyOpsEmpty = await importRow(jwk({ key_ops: [] }), HMAC);
    out.keyOpsEmptyNoUsages = await importRow(jwk({ key_ops: [] }), HMAC, true, []);
    out.keyOpsDuplicate = await importRow(jwk({ key_ops: ["sign", "sign", "verify"] }), HMAC);
    out.keyOpsUnknown = await importRow(jwk({ key_ops: ["sign", "verify", "bogus"] }), HMAC);
    out.keyOpsNotList = await importRow(jwk({ key_ops: "sign" }), HMAC);
    out.keyOpsWithUse = await importRow(jwk({ key_ops: ["sign", "verify"], use: "sig" }), HMAC);
    out.keyOpsEncWithUseSig = await importRow(jwk({ key_ops: ["encrypt"], use: "sig" }), HMAC, true, []);
    // The usages that were asked for.
    out.noUsages = await importRow(jwk({}), HMAC, true, []);
    out.badUsage = await importRow(jwk({}), HMAC, true, ["encrypt"]);
    out.notExtractable = await importRow(jwk({}), HMAC, false);
    // Other members are ignored.
    out.extraMember = await importRow(jwk({ extra: "x", kid: "a" }), HMAC);
    // AES.
    for (const [name, size] of [
      ["AES-GCM", "GCM"], ["AES-CBC", "CBC"], ["AES-CTR", "CTR"], ["AES-KW", "KW"],
    ]) {
      const usages = name === "AES-KW" ? ["wrapKey", "unwrapKey"] : ["encrypt", "decrypt"];
      const row = {};
      row.k128 = await importRow(jwk({ k: k(16) }), { name }, true, usages);
      row.k128Alg = await importRow(jwk({ k: k(16), alg: `A128${size}` }), { name }, true, usages);
      row.k192Alg = await importRow(jwk({ k: k(24), alg: `A192${size}` }), { name }, true, usages);
      row.k256Alg = await importRow(jwk({ k: k(32), alg: `A256${size}` }), { name }, true, usages);
      row.k128Alg256 = await importRow(jwk({ k: k(16), alg: `A256${size}` }), { name }, true, usages);
      row.k256Alg128 = await importRow(jwk({ k: k(32), alg: `A128${size}` }), { name }, true, usages);
      row.k20 = await importRow(jwk({ k: k(20) }), { name }, true, usages);
      row.k0 = await importRow(jwk({ k: "" }), { name }, true, usages);
      row.algOfHmac = await importRow(jwk({ k: k(16), alg: "HS256" }), { name }, true, usages);
      row.useSig = await importRow(jwk({ k: k(16), use: "sig" }), { name }, true, usages);
      row.useEnc = await importRow(jwk({ k: k(16), use: "enc" }), { name }, true, usages);
      row.keyOps = await importRow(jwk({ k: k(16), key_ops: usages }), { name }, true, usages);
      row.keyOpsLacking = await importRow(jwk({ k: k(16), key_ops: usages.slice(0, 1) }), { name }, true, usages);
      row.useOther = await importRow(jwk({ k: k(16), use: "other" }), { name }, true, usages);
      row.useNotText = await importRow(jwk({ k: k(16), use: 3 }), { name }, true, usages);
      row.keyOpsEmpty = await importRow(jwk({ k: k(16), key_ops: [] }), { name }, true, usages);
      row.keyOpsReversed = await importRow(jwk({ k: k(16), key_ops: [...usages].reverse() }), { name }, true, [...usages].reverse());
      row.keyOpsDuplicate = await importRow(jwk({ k: k(16), key_ops: [...usages, ...usages] }), { name }, true, usages);
      const [first, second] = usages;
      row.keyOpsDuplicateEarly = await importRow(jwk({ k: k(16), key_ops: [first, first, second, second] }), { name }, true, usages);
      row.keyOpsDuplicateLate = await importRow(jwk({ k: k(16), key_ops: [first, second, second, first] }), { name }, true, usages);
      row.keyOpsDuplicateAndMissing = await importRow(jwk({ k: k(16), key_ops: [first, first] }), { name }, true, usages);
      row.keyOpsDuplicateAndUse = await importRow(jwk({ k: k(16), key_ops: [first, first, second], use: "sig" }), { name }, true, usages);
      row.keyOpsDuplicateUnknown = await importRow(jwk({ k: k(16), key_ops: ["x", "x", first, second] }), { name }, true, usages);
      row.keyOpsExtra = await importRow(jwk({ k: k(16), key_ops: [...usages, "sign", "bogus"] }), { name }, true, usages);
      row.keyOpsNotText = await importRow(jwk({ k: k(16), key_ops: [1, 2] }), { name }, true, usages);
      row.extFalse = await importRow(jwk({ k: k(16), ext: false }), { name }, false, usages);
      row.badUsage = await importRow(jwk({ k: k(16) }), { name }, true, ["sign"]);
      row.noUsages = await importRow(jwk({ k: k(16) }), { name }, true, []);
      out[name] = row;
    }
    // Algorithms that take no JSON Web Key as a secret.
    out.unknownAlgorithm = await importRow(jwk({}), { name: "AES-XX" }, true, ["encrypt"]);
    out.unknownAlgorithmRaw = await attempt(async () => shape(await crypto.subtle.importKey("raw", ramp(16), { name: "AES-XX" }, true, ["encrypt"])));
    out.hkdfSpki = await attempt(async () => shape(await crypto.subtle.importKey("spki", ramp(16), { name: "HKDF" }, false, ["deriveBits"])));
    out.hmacSpki = await attempt(async () => shape(await crypto.subtle.importKey("spki", ramp(32), HMAC, true, ["sign"])));
    out.aesPkcs8 = await attempt(async () => shape(await crypto.subtle.importKey("pkcs8", ramp(16), { name: "AES-GCM" }, true, ["encrypt"])));
    out.hkdf = await importRow(jwk({}), { name: "HKDF" }, false, ["deriveBits"]);
    out.pbkdf2 = await importRow(jwk({}), { name: "PBKDF2" }, false, ["deriveBits"]);
    out.notAnObject = await importRow("oct", HMAC);
    out.nullData = await importRow(null, HMAC);
    return out;
  },

  async "/jwk-export"() {
    const out = {};
    const cases = [
      ["hmac256", HMAC, ["sign", "verify"], 32],
      ["hmac384", { name: "HMAC", hash: "SHA-384" }, ["sign"], 48],
      ["hmac512", { name: "HMAC", hash: "SHA-512" }, ["verify"], 64],
      ["hmac1", { name: "HMAC", hash: "SHA-1" }, ["sign"], 20],
      ["gcm128", { name: "AES-GCM" }, ["encrypt", "decrypt"], 16],
      ["gcm192", { name: "AES-GCM" }, ["encrypt"], 24],
      ["gcm256", { name: "AES-GCM" }, ["decrypt"], 32],
      ["cbc128", { name: "AES-CBC" }, ["encrypt"], 16],
      ["ctr256", { name: "AES-CTR" }, ["encrypt"], 32],
      ["kw192", { name: "AES-KW" }, ["wrapKey", "unwrapKey"], 24],
    ];
    for (const [label, algorithm, usages, length] of cases) {
      out[label] = await attempt(async () => {
        const key = await crypto.subtle.importKey("raw", ramp(length), algorithm, true, usages);
        const exported = await crypto.subtle.exportKey("jwk", key);
        return { order: defined(exported), jwk: exported };
      });
    }
    // A key read from a JSON Web Key exports the fields it was given, as the
    // key's own, in the same order.
    out.roundTrip = await attempt(async () => {
      const key = await crypto.subtle.importKey(
        "jwk", jwk({ alg: "HS256", use: "sig", key_ops: ["verify", "sign"], ext: true, kid: "x" }), HMAC, true, ["sign"]);
      const exported = await crypto.subtle.exportKey("jwk", key);
      return { order: defined(exported), jwk: exported };
    });
    out.generated = await attempt(async () => {
      const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, true, ["encrypt", "decrypt"]);
      const exported = await crypto.subtle.exportKey("jwk", key);
      return { order: defined(exported), kty: exported.kty, alg: exported.alg, key_ops: exported.key_ops, ext: exported.ext, kLength: exported.k.length };
    });
    out.notExtractable = await attempt(async () => {
      const key = await crypto.subtle.importKey("raw", ramp(16), { name: "AES-GCM" }, false, ["encrypt"]);
      return crypto.subtle.exportKey("jwk", key);
    });
    // A key that was imported as a JSON Web Key behaves as one imported raw.
    out.sameBytes = await attempt(async () => {
      const key = await crypto.subtle.importKey("jwk", jwk({ k: k(16) }), { name: "AES-GCM" }, true, ["encrypt"]);
      return hex(await crypto.subtle.exportKey("raw", key));
    });
    out.works = await attempt(async () => {
      const key = await crypto.subtle.importKey("jwk", jwk({ k: k(16), alg: "A128GCM" }), { name: "AES-GCM" }, true, ["encrypt"]);
      return hex(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(12) }, key, ramp(5)));
    });
    out.hmacWorks = await attempt(async () => {
      const key = await crypto.subtle.importKey("jwk", jwk({}), HMAC, false, ["sign"]);
      return hex(await crypto.subtle.sign("HMAC", key, ramp(9)));
    });
    return out;
  },

  // Two faults at once, to see which one is reported: the order the checks run in.
  async "/jwk-order"() {
    const out = {};
    const base = (name) => name === "HMAC"
      ? { jwk: jwk({ k: k(32) }), algorithm: { name: "HMAC", hash: "SHA-256" }, extractable: true, usages: ["sign"] }
      : { jwk: jwk({ k: k(16) }), algorithm: { name }, extractable: true, usages: ["encrypt"] };
    const faults = {
      kty: (c) => { c.jwk.kty = "RSA"; },
      usage: (c) => { c.usages = ["deriveBits"]; },
      noUsages: (c) => { c.usages = []; },
      ext: (c) => { c.jwk.ext = false; },
      alg: (c) => { c.jwk.alg = "ZZ"; },
      k: (c) => { c.jwk.k = "***"; },
      keyOps: (c) => { c.jwk.key_ops = ["deriveBits"]; },
      use: (c) => { c.jwk.use = "sig"; },
      length: (c) => { c.algorithm = c.algorithm.name === "HMAC" ? { ...c.algorithm, length: 8 * 8 } : c.algorithm; c.jwk.k = k(c.algorithm.name === "HMAC" ? 32 : 20); },
      hash: (c) => { if (c.algorithm.name === "HMAC") delete c.algorithm.hash; else c.algorithm = { name: "AES-XX" }; },
    };
    const names = Object.keys(faults);
    for (const algorithm of ["HMAC", "AES-GCM"]) {
      for (let a = 0; a < names.length; a++) {
        for (let b = a + 1; b < names.length; b++) {
          const c = base(algorithm);
          faults[names[a]](c);
          faults[names[b]](c);
          out[`${algorithm} ${names[a]}+${names[b]}`] = await attempt(async () =>
            shape(await crypto.subtle.importKey("jwk", c.jwk, c.algorithm, c.extractable, c.usages)));
        }
      }
    }
    return out;
  },

  // The parameters of the block modes, and keys of each AES size in use.
  async "/block-params"() {
    const out = {};
    const keyOf = (name, length, usages = ["encrypt", "decrypt"], extractable = false) =>
      crypto.subtle.importKey("raw", ramp(length), { name }, extractable, usages);
    const cbc = await keyOf("AES-CBC", 16);
    const ctr = await keyOf("AES-CTR", 16);
    const run = (algorithm, key, data = ramp(20), operation = "encrypt") =>
      attempt(async () => hex(await crypto.subtle[operation](algorithm, key, data)));
    for (const length of [0, 1, 15, 16, 17, 32]) {
      out[`cbcIv${length}`] = await run({ name: "AES-CBC", iv: ramp(length) }, cbc);
    }
    out.cbcMissingIv = await run({ name: "AES-CBC" }, cbc);
    out.cbcIvNotBytes = await run({ name: "AES-CBC", iv: 4 }, cbc);
    out.cbcDecryptShort = await run({ name: "AES-CBC", iv: ramp(16) }, cbc, ramp(15), "decrypt");
    out.cbcDecryptUnpadded = await run({ name: "AES-CBC", iv: ramp(16) }, cbc, ramp(32), "decrypt");
    out.cbcDecryptEmpty = await run({ name: "AES-CBC", iv: ramp(16) }, cbc, new Uint8Array(0), "decrypt");
    out.cbcDecryptBad48 = await run({ name: "AES-CBC", iv: ramp(16) }, cbc, ramp(48), "decrypt");
    out.cbcEmptyPlain = await run({ name: "AES-CBC", iv: ramp(16) }, cbc, new Uint8Array(0));
    for (const length of [0, 1, 15, 16, 17]) {
      out[`ctrCounter${length}`] = await run({ name: "AES-CTR", counter: ramp(length), length: 64 }, ctr);
    }
    for (const length of [undefined, 0, 1, 64, 128, 129, 256, -1, 1.5, "64"]) {
      out[`ctrLength ${typeof length} ${String(length)}`] = await run({ name: "AES-CTR", counter: ramp(16), length }, ctr);
    }
    out.ctrMissingCounter = await run({ name: "AES-CTR", length: 64 }, ctr);
    out.ctrCounterNotBytes = await run({ name: "AES-CTR", counter: "x", length: 64 }, ctr);
    // The counter wraps inside `length` bits.
    out.ctrWrap = await run({ name: "AES-CTR", counter: Uint8Array.from({ length: 16 }, (_, i) => (i < 15 ? 0 : 255)), length: 8 }, ctr, ramp(48));
    out.ctrWrapTooLong = await run({ name: "AES-CTR", counter: Uint8Array.from({ length: 16 }, (_, i) => (i < 15 ? 0 : 255)), length: 8 }, ctr, ramp(16 * 257));
    // Each AES size works, and a key of one size says so.
    for (const name of ["AES-GCM", "AES-CBC", "AES-CTR"]) {
      for (const length of [16, 24, 32]) {
        const key = await keyOf(name, length);
        const algorithm = name === "AES-GCM" ? { name, iv: ramp(12) }
          : name === "AES-CBC" ? { name, iv: ramp(16) } : { name, counter: ramp(16), length: 64 };
        out[`${name}${length * 8}`] = await attempt(async () => {
          const sealed = await crypto.subtle.encrypt(algorithm, key, ramp(20));
          const opened = await crypto.subtle.decrypt(algorithm, key, sealed);
          return { sealed: hex(sealed), roundTrip: hex(opened) === hex(ramp(20)) };
        });
      }
    }
    out.generate192 = await attempt(async () => shape(await crypto.subtle.generateKey({ name: "AES-GCM", length: 192 }, true, ["encrypt"])));
    out.generate100 = await attempt(async () => shape(await crypto.subtle.generateKey({ name: "AES-GCM", length: 100 }, true, ["encrypt"])));
    out.generateMissing = await attempt(async () => shape(await crypto.subtle.generateKey({ name: "AES-GCM" }, true, ["encrypt"])));
    out.keyWrap192 = await attempt(async () => {
      const kek = await keyOf("AES-KW", 24, ["wrapKey", "unwrapKey"]);
      const wrapped = await crypto.subtle.wrapKey("raw", await keyOf("AES-GCM", 16, ["encrypt"], true), kek, "AES-KW");
      return hex(wrapped);
    });
    return out;
  },

  // An HMAC key whose `length` leaves bits of its last byte out, and the buffer it
  // was made from.
  async "/hmac-length"() {
    const out = {};
    for (const length of [128, 127, 125, 122, 121]) {
      for (const source of ["raw", "jwk"]) {
        out[`${source} ${length}`] = await attempt(async () => {
          const bytes = new Uint8Array(16).fill(0xff);
          const algorithm = { ...HMAC, length };
          const data = source === "raw" ? bytes : jwk({ k: base64url(bytes) });
          const key = await crypto.subtle.importKey(source, data, algorithm, true, ["sign"]);
          return {
            algorithm: key.algorithm,
            raw: hex(await crypto.subtle.exportKey("raw", key)),
            k: (await crypto.subtle.exportKey("jwk", key)).k,
            mac: hex(await crypto.subtle.sign("HMAC", key, ramp(9))),
            callerUnchanged: bytes.every((byte) => byte === 0xff),
          };
        });
      }
    }
    out.generateWithLength = await attempt(async () => {
      const key = await crypto.subtle.generateKey({ ...HMAC, length: 121 }, true, ["sign"]);
      return { length: key.algorithm.length, bytes: (await crypto.subtle.exportKey("raw", key)).byteLength };
    });
    // A generated HMAC key: the default length of each hash, and the lengths
    // that are not a whole number of bytes or are not lengths.
    for (const hash of ["SHA-1", "SHA-256", "SHA-384", "SHA-512", "MD5"]) {
      out[`generate default ${hash}`] = await attempt(async () => {
        const key = await crypto.subtle.generateKey({ name: "HMAC", hash }, true, ["sign"]);
        return { length: key.algorithm.length, bytes: (await crypto.subtle.exportKey("raw", key)).byteLength };
      });
    }
    out["generate no hash"] = await attempt(() => crypto.subtle.generateKey({ name: "HMAC" }, true, ["sign"]));
    for (const length of [0, 1, 7, 8, 9, 121, 4096, 4294967295, 4294967296, -1, 1.5, "x", null]) {
      out[`generate length ${typeof length} ${String(length)}`] = await attempt(async () => {
        const key = await crypto.subtle.generateKey({ ...HMAC, length }, true, ["sign"]);
        const raw = new Uint8Array(await crypto.subtle.exportKey("raw", key));
        return { length: key.algorithm.length, bytes: raw.byteLength, lastByteMasked: length > 0 && length < 4097 && length % 8 !== 0 ? (raw[raw.length - 1] & (0xff >> (length % 8))) === 0 : null };
      });
    }
    for (const hash of ["SHA-224", "MD5", "SHA-3", "none"]) {
      out[`import ${hash}`] = await attempt(async () => shape(await crypto.subtle.importKey("raw", new Uint8Array(32), { name: "HMAC", hash }, true, ["sign"])));
      out[`generate ${hash}`] = await attempt(async () => shape(await crypto.subtle.generateKey({ name: "HMAC", hash }, true, ["sign"])));
      out[`generate ${hash} length`] = await attempt(async () => shape(await crypto.subtle.generateKey({ name: "HMAC", hash, length: 256 }, true, ["sign"])));
    }
    return out;
  },

  // `k` as a JSON Web Key spells it: whitespace, padding, and the characters
  // that are neither.
  async "/jwk-k"() {
    const out = {};
    const spellings = {
      plain: "AAECAwQFBgcICQoLDA0ODw",
      padded: "AAECAwQFBgcICQoLDA0ODw==",
      spaces: "AAECAwQF BgcICQoL DA0ODw",
      newlines: "AAECAwQF\nBgcICQoL\r\nDA0ODw",
      tabs: "AAEC\tAwQFBgcICQoLDA0ODw",
      formFeed: "AAECAwQFBgcICQoLDA0ODw\f",
      verticalTab: "AAECAwQFBgcICQoLDA0ODw\v",
      nbsp: "AAECAwQFBgcICQoLDA0ODw\u00a0",
      paddingTooMuch: "AAECAwQFBgcICQoLDA0ODw===",
      paddingTooLittle: "AAECAwQFBgcICQoLDA0ODw=",
      paddingWhereNoneIsNeeded: "AAECAwQFBgcICQoL====",
      paddingInTheMiddle: "AAECAwQFBgcICQoL=DA0ODw",
      paddingSpaced: "AAECAwQFBgcICQoLDA0ODw= =",
      paddingAlone: "====",
      standardAlphabet: "+/+/+/+/+/+/+/+/+/+/+/",
      oneGroupOfThree: "AAA=",
      oneOfOne: "A===",
      leadingPadding: "=AAAAAAAAAAAAAAAAAAAAA",
      nonAscii: "AAECAwQFBgcICQoLDA0OD\u00e9",
    };
    for (const [label, k] of Object.entries(spellings)) {
      out[label] = await importRow(jwk({ k }), { name: "AES-GCM" }, true, ["encrypt"]);
    }
    return out;
  },

  // Each member of the parameters is read once, whatever it holds.
  async "/read-once"() {
    const out = {};
    const key = await crypto.subtle.importKey("raw", ramp(16), { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
    const counterKey = await crypto.subtle.importKey("raw", ramp(16), { name: "AES-CTR" }, false, ["encrypt"]);
    const counted = (base, field, value) => {
      const reads = { count: 0 };
      const params = { ...base };
      Object.defineProperty(params, field, { enumerable: true, get() { reads.count++; return value; } });
      return [params, reads];
    };
    for (const [label, field, value] of [
      ["tagLength", "tagLength", 128], ["additionalData", "additionalData", ramp(3)], ["iv", "iv", ramp(12)],
    ]) {
      const base = { name: "AES-GCM", iv: ramp(12) };
      const [params, reads] = counted(base, field, value);
      out[`gcm ${label}`] = await attempt(async () => {
        await crypto.subtle.encrypt(params, key, ramp(4));
        return reads.count;
      });
    }
    for (const field of ["length", "counter"]) {
      const base = { name: "AES-CTR", counter: ramp(16), length: 64 };
      const [params, reads] = counted(base, field, field === "length" ? 64 : ramp(16));
      out[`ctr ${field}`] = await attempt(async () => {
        await crypto.subtle.encrypt(params, counterKey, ramp(4));
        return reads.count;
      });
    }
    for (const field of ["length", "hash"]) {
      const base = { name: "HMAC", hash: "SHA-256", length: 256 };
      const [params, reads] = counted(base, field, field === "length" ? 256 : "SHA-256");
      out[`hmac import ${field}`] = await attempt(async () => {
        await crypto.subtle.importKey("raw", ramp(32), params, true, ["sign"]);
        return reads.count;
      });
    }
    return out;
  },

  // An AES key derived without the length it needs.
  async "/derive-aes"() {
    const out = {};
    const base = await crypto.subtle.importKey("raw", ramp(16), "PBKDF2", false, ["deriveKey", "deriveBits"]);
    const pbkdf2 = { name: "PBKDF2", hash: "SHA-256", salt: ramp(8), iterations: 10 };
    for (const [label, derived] of [
      ["gcm no length", { name: "AES-GCM" }],
      ["gcm 256", { name: "AES-GCM", length: 256 }],
      ["gcm 192", { name: "AES-GCM", length: 192 }],
      ["gcm 100", { name: "AES-GCM", length: 100 }],
      ["cbc no length", { name: "AES-CBC" }],
      ["ctr no length", { name: "AES-CTR" }],
      ["kw no length", { name: "AES-KW" }],
      ["gcm 128", { name: "AES-GCM", length: 128 }],
      ["gcm string 256", { name: "AES-GCM", length: "256" }],
      ["gcm 0", { name: "AES-GCM", length: 0 }],
      ["gcm null", { name: "AES-GCM", length: null }],
      ["kw 128", { name: "AES-KW", length: 128 }],
      ["kw 100", { name: "AES-KW", length: 100 }],
      ["hmac no length", HMAC],
      ["hmac 128", { ...HMAC, length: 128 }],
    ]) {
      out[label] = await attempt(async () => {
        const usages = derived.name === "AES-KW" ? ["wrapKey"] : derived.name === "HMAC" ? ["sign"] : ["encrypt"];
        const key = await crypto.subtle.deriveKey(pbkdf2, base, derived, true, usages);
        return { algorithm: key.algorithm, raw: hex(await crypto.subtle.exportKey("raw", key)) };
      });
    }
    return out;
  },

  async "/raw-import"() {
    const out = {};
    for (const length of [0, 1, 15, 16, 17, 20, 24, 31, 32, 33, 64]) {
      out[`gcm${length}`] = await importRowRaw(length, { name: "AES-GCM" }, ["encrypt"]);
      out[`cbc${length}`] = await importRowRaw(length, { name: "AES-CBC" }, ["encrypt"]);
      out[`ctr${length}`] = await importRowRaw(length, { name: "AES-CTR" }, ["encrypt"]);
      out[`kw${length}`] = await importRowRaw(length, { name: "AES-KW" }, ["wrapKey"]);
      out[`hmac${length}`] = await importRowRaw(length, HMAC, ["sign"]);
      out[`hmacLength${length}`] = await importRowRaw(length, { ...HMAC, length: 128 }, ["sign"]);
    }
    return out;
  },

  async "/gcm-iv"() {
    const out = {};
    const key = await crypto.subtle.importKey("raw", ramp(16), { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
    for (const length of [0, 1, 4, 8, 11, 12, 13, 15, 16, 17, 24, 32, 60, 100, 1000]) {
      out[`iv${length}`] = await attempt(async () => {
        const iv = ramp(length);
        const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, ramp(21));
        const opened = await crypto.subtle.decrypt({ name: "AES-GCM", iv }, key, sealed);
        return { sealed: hex(sealed), roundTrip: hex(opened) === hex(ramp(21)) };
      });
    }
    out.ivNotBytes = await attempt(() => crypto.subtle.encrypt({ name: "AES-GCM", iv: "iv" }, key, ramp(3)));
    out.ivMissing = await attempt(() => crypto.subtle.encrypt({ name: "AES-GCM" }, key, ramp(3)));
    out.ivArrayBuffer = await attempt(async () =>
      hex(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(12).buffer }, key, ramp(3))));
    out.ivDataView = await attempt(async () =>
      hex(await crypto.subtle.encrypt({ name: "AES-GCM", iv: new DataView(ramp(12).buffer) }, key, ramp(3))));
    out.ivDifferentFromPlain = await attempt(async () => {
      const a = hex(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(12) }, key, ramp(3)));
      const b = hex(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(13) }, key, ramp(3)));
      return a === b;
    });
    // A message sealed with one IV does not open with another.
    out.wrongIv = await attempt(async () => {
      const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(8) }, key, ramp(21));
      return hex(await crypto.subtle.decrypt({ name: "AES-GCM", iv: ramp(9) }, key, sealed));
    });
    out.additionalData = await attempt(async () =>
      hex(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(16), additionalData: ramp(5) }, key, ramp(21))));
    out.emptyPlaintext = await attempt(async () =>
      hex(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(16) }, key, new Uint8Array(0))));
    return out;
  },

  // Every key size with an IV, a tag and additional data that are not the usual.
  async "/gcm-mix"() {
    const out = {};
    for (const keyLength of [16, 24, 32]) {
      const key = await crypto.subtle.importKey("raw", ramp(keyLength), { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
      for (const ivLength of [1, 8, 12, 16, 61]) {
        for (const tagLength of [32, 64, 96, 128]) {
          out[`key${keyLength} iv${ivLength} tag${tagLength}`] = await attempt(async () => {
            const params = { name: "AES-GCM", iv: ramp(ivLength), tagLength, additionalData: ramp(7) };
            const sealed = new Uint8Array(await crypto.subtle.encrypt(params, key, ramp(70)));
            const opened = hex(await crypto.subtle.decrypt(params, key, sealed)) === hex(ramp(70));
            const flipped = sealed.slice();
            flipped[flipped.length - 1] ^= 1;
            const refused = await attempt(() => crypto.subtle.decrypt(params, key, flipped));
            const wrongData = await attempt(() =>
              crypto.subtle.decrypt({ ...params, additionalData: ramp(8) }, key, sealed));
            return { sealed: hex(sealed), opened, flipped: refused.name, wrongData: wrongData.name };
          });
        }
      }
    }
    return out;
  },

  async "/gcm-tag"() {
    const out = {};
    const key = await crypto.subtle.importKey("raw", ramp(32), { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
    for (const tagLength of [0, 8, 31, 32, 33, 64, 95, 96, 104, 112, 120, 127, 128, 129, 256, "128", null, undefined, 1.5]) {
      out[`tag ${typeof tagLength} ${String(tagLength)}`] = await attempt(async () => {
        const params = { name: "AES-GCM", iv: ramp(12), tagLength };
        const sealed = await crypto.subtle.encrypt(params, key, ramp(21));
        const opened = await crypto.subtle.decrypt(params, key, sealed);
        return { sealed: hex(sealed), roundTrip: hex(opened) === hex(ramp(21)) };
      });
    }
    // The tag of a message is cut short, or one byte of it changes.
    out.truncated = await attempt(async () => {
      const sealed = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(12) }, key, ramp(21)));
      return hex(await crypto.subtle.decrypt({ name: "AES-GCM", iv: ramp(12) }, key, sealed.slice(0, 10)));
    });
    out.flipped = await attempt(async () => {
      const sealed = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: ramp(12) }, key, ramp(21)));
      sealed[sealed.length - 1] ^= 1;
      return hex(await crypto.subtle.decrypt({ name: "AES-GCM", iv: ramp(12) }, key, sealed));
    });
    return out;
  },
};

async function importRowRaw(length, algorithm, usages) {
  return attempt(async () => shape(await crypto.subtle.importKey("raw", ramp(length), algorithm, true, usages)));
}

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    const route = routes[pathname];
    if (route === undefined) return new Response("not found", { status: 404 });
    return Response.json(await route());
  },
};
