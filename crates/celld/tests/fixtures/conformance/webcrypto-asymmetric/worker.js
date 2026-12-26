// What a call did, as data: its result, or the error's name and message. The
// text of a refusal that names a C++ type is the one macOS prints; Linux prints
// the mangled name, and the two are one message.
const plain = (message) =>
  String(message).replace("N7workerd3api12SubtleCrypto10JsonWebKeyE", "JsonWebKey");
const attempt = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: plain(error?.message) };
  }
};

const hex = (buffer) =>
  [...new Uint8Array(buffer)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
const defined = (object) => Object.keys(object).filter((name) => object[name] !== undefined);
const base64url = (bytes) =>
  btoa(String.fromCharCode(...bytes)).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
const unbase64url = (text) => {
  const padded = text.replaceAll("-", "+").replaceAll("_", "/") + "=".repeat((4 - (text.length % 4)) % 4);
  return Uint8Array.from(atob(padded), (c) => c.charCodeAt(0));
};
const shape = (key) => ({ type: key.type, extractable: key.extractable, usages: key.usages, algorithm: key.algorithm });

const RSA = { modulusLength: 1024, publicExponent: new Uint8Array([1, 0, 1]) };
const CASES = {
  "rsassa sha1": [{ name: "RSASSA-PKCS1-v1_5", hash: "SHA-1", ...RSA }, ["sign", "verify"]],
  "rsassa sha256": [{ name: "RSASSA-PKCS1-v1_5", hash: "SHA-256", ...RSA }, ["sign", "verify"]],
  "rsassa sha384": [{ name: "RSASSA-PKCS1-v1_5", hash: "SHA-384", ...RSA }, ["sign", "verify"]],
  "rsassa sha512": [{ name: "RSASSA-PKCS1-v1_5", hash: "SHA-512", ...RSA }, ["sign", "verify"]],
  "pss sha1": [{ name: "RSA-PSS", hash: "SHA-1", ...RSA }, ["sign", "verify"]],
  "pss sha256": [{ name: "RSA-PSS", hash: "SHA-256", ...RSA }, ["sign", "verify"]],
  "pss sha384": [{ name: "RSA-PSS", hash: "SHA-384", ...RSA }, ["sign", "verify"]],
  "pss sha512": [{ name: "RSA-PSS", hash: "SHA-512", ...RSA }, ["sign", "verify"]],
  "oaep sha1": [{ name: "RSA-OAEP", hash: "SHA-1", ...RSA }, ["encrypt", "decrypt"]],
  "oaep sha256": [{ name: "RSA-OAEP", hash: "SHA-256", ...RSA }, ["encrypt", "decrypt"]],
  "oaep sha384": [{ name: "RSA-OAEP", hash: "SHA-384", ...RSA }, ["encrypt", "decrypt"]],
  "oaep sha512": [{ name: "RSA-OAEP", hash: "SHA-512", ...RSA }, ["encrypt", "decrypt"]],
  "ecdsa p256": [{ name: "ECDSA", namedCurve: "P-256" }, ["sign", "verify"]],
  "ecdsa p384": [{ name: "ECDSA", namedCurve: "P-384" }, ["sign", "verify"]],
  "ecdsa p521": [{ name: "ECDSA", namedCurve: "P-521" }, ["sign", "verify"]],
  "ecdh p256": [{ name: "ECDH", namedCurve: "P-256" }, ["deriveBits", "deriveKey"]],
  "ecdh p384": [{ name: "ECDH", namedCurve: "P-384" }, ["deriveBits"]],
  "ecdh p521": [{ name: "ECDH", namedCurve: "P-521" }, ["deriveKey"]],
  "ed25519": [{ name: "Ed25519" }, ["sign", "verify"]],
  "node ed25519": [{ name: "NODE-ED25519", namedCurve: "NODE-ED25519" }, ["sign", "verify"]],
  "x25519": [{ name: "X25519" }, ["deriveBits", "deriveKey"]],
};

// The fields of a JSON Web Key and how long each one is, which is what two keys
// of one kind share; their values are not. The numbers of an RSA key are written
// in the fewest bytes, so a field is compared by the bound on its length and by
// not starting with a zero byte.
const BOUNDS = { d: 128, p: 64, q: 64, dp: 64, dq: 64, qi: 64 };
const describeJwk = (jwk) => ({
  order: defined(jwk),
  fields: Object.fromEntries(defined(jwk).map((name) => {
    const value = jwk[name];
    if (typeof value !== "string" || !["n", "e", "d", "p", "q", "dp", "dq", "qi", "x", "y", "k"].includes(name)) {
      return [name, value];
    }
    const bytes = unbase64url(value);
    if (name in BOUNDS && jwk.n !== undefined) {
      return [name, `base64url(<= ${BOUNDS[name]}, minimal ${bytes[0] !== 0 && bytes.length <= BOUNDS[name] && bytes.length >= BOUNDS[name] - 4})`];
    }
    return [name, `base64url(${bytes.length})`];
  })),
});

const generated = {};
async function pair(label) {
  generated[label] ??= await crypto.subtle.generateKey(CASES[label][0], true, CASES[label][1]);
  return generated[label];
}
const jwkOf = async (label, which) => {
  const keys = await pair(label);
  return crypto.subtle.exportKey("jwk", which === "public" ? keys.publicKey : keys.privateKey ?? keys);
};

const routes = {
  async "/jwk-export"() {
    const out = {};
    for (const label of Object.keys(CASES)) {
      out[label] = await attempt(async () => {
        const keys = await pair(label);
        const result = {};
        for (const [which, key] of [["public", keys.publicKey], ["private", keys.privateKey]]) {
          result[which] = describeJwk(await crypto.subtle.exportKey("jwk", key));
        }
        return result;
      });
    }
    // A key that is not extractable, and one that is imported as it was exported.
    out["not extractable"] = await attempt(async () => {
      const keys = await crypto.subtle.generateKey(CASES["ecdsa p256"][0], false, ["sign", "verify"]);
      return crypto.subtle.exportKey("jwk", keys.privateKey);
    });
    out["round trip usages"] = await attempt(async () => {
      const jwk = await jwkOf("ecdsa p256", "private");
      const key = await crypto.subtle.importKey("jwk", jwk, CASES["ecdsa p256"][0], true, ["sign"]);
      return describeJwk(await crypto.subtle.exportKey("jwk", key));
    });
    out["round trip other fields"] = await attempt(async () => {
      const jwk = { ...(await jwkOf("rsassa sha256", "public")), kid: "k", use: "sig", key_ops: ["verify"] };
      const key = await crypto.subtle.importKey("jwk", jwk, CASES["rsassa sha256"][0], true, ["verify"]);
      return describeJwk(await crypto.subtle.exportKey("jwk", key));
    });
    return out;
  },

  // An import with one thing wrong, and with two.
  async "/jwk-faults"() {
    const out = {};
    for (const [label, which] of [
      ["rsassa sha256", "public"], ["rsassa sha256", "private"], ["pss sha384", "public"], ["oaep sha1", "private"],
      ["ecdsa p256", "public"], ["ecdsa p256", "private"], ["ecdh p384", "private"],
      ["ed25519", "public"], ["ed25519", "private"], ["x25519", "private"],
    ]) {
      const base = await jwkOf(label, which);
      const [algorithm, pairUsages] = CASES[label];
      const usages = which === "public"
        ? pairUsages.filter((u) => ["verify", "encrypt", "wrapKey"].includes(u))
        : pairUsages.filter((u) => !["verify", "encrypt", "wrapKey"].includes(u));
      const rsa = base.kty === "RSA";
      const tryJwk = (change, askUsages = usages, extractable = true) => attempt(async () => {
        const jwk = { ...base };
        change(jwk);
        const key = await crypto.subtle.importKey("jwk", jwk, algorithm, extractable, askUsages);
        const reported = { ...key.algorithm };
        if (reported.publicExponent !== undefined) reported.publicExponent = hex(reported.publicExponent);
        return { type: key.type, usages: key.usages, algorithm: reported, exported: defined(await crypto.subtle.exportKey("jwk", key)) };
      });
      const row = {};
      row.plain = await tryJwk(() => {});
      row.ktyMissing = await tryJwk((j) => { delete j.kty; });
      row.ktyOct = await tryJwk((j) => { j.kty = "oct"; });
      row.ktyOther = await tryJwk((j) => { j.kty = rsa ? "EC" : "RSA"; });
      row.ktyNumber = await tryJwk((j) => { j.kty = 5; });
      row.algBogus = await tryJwk((j) => { j.alg = "ZZ"; });
      row.algNumber = await tryJwk((j) => { j.alg = 7; });
      row.algOther = await tryJwk((j) => { j.alg = rsa ? "ES256" : "RS256"; });
      row.algRs512 = await tryJwk((j) => { j.alg = "RS512"; });
      row.algPs256 = await tryJwk((j) => { j.alg = "PS256"; });
      row.algOaep = await tryJwk((j) => { j.alg = "RSA-OAEP"; });
      row.algOaep256 = await tryJwk((j) => { j.alg = "RSA-OAEP-256"; });
      row.algEdDsa = await tryJwk((j) => { j.alg = "EdDSA"; });
      row.algEs256 = await tryJwk((j) => { j.alg = "ES256"; });
      row.algEmpty = await tryJwk((j) => { j.alg = ""; });
      row.crvMissing = await tryJwk((j) => { delete j.crv; });
      row.crvOther = await tryJwk((j) => { j.crv = j.crv === "P-384" ? "P-256" : "P-384"; });
      row.crvBogus = await tryJwk((j) => { j.crv = "bogus"; });
      row.crvNumber = await tryJwk((j) => { j.crv = 5; });
      row.useSig = await tryJwk((j) => { j.use = "sig"; });
      row.useEnc = await tryJwk((j) => { j.use = "enc"; });
      row.useOther = await tryJwk((j) => { j.use = "other"; });
      row.useNumber = await tryJwk((j) => { j.use = 3; });
      row.keyOpsEmpty = await tryJwk((j) => { j.key_ops = []; });
      row.keyOpsSame = await tryJwk((j) => { j.key_ops = [...usages]; });
      row.keyOpsOther = await tryJwk((j) => { j.key_ops = ["wrapKey"]; });
      row.keyOpsDuplicate = await tryJwk((j) => { j.key_ops = [...usages, ...usages]; });
      row.keyOpsUnknown = await tryJwk((j) => { j.key_ops = [...usages, "bogus"]; });
      row.keyOpsNotList = await tryJwk((j) => { j.key_ops = "sign"; });
      row.extFalse = await tryJwk((j) => { j.ext = false; });
      row.extFalseNotExtractable = await tryJwk((j) => { j.ext = false; }, usages, false);
      row.extTrue = await tryJwk((j) => { j.ext = true; });
      row.noUsages = await tryJwk(() => {}, []);
      row.badUsage = await tryJwk(() => {}, ["bogus"]);
      row.notExtractable = await tryJwk(() => {}, usages, false);
      row.extra = await tryJwk((j) => { j.kid = "k"; j.x5c = []; });
      row.oth = await tryJwk((j) => { j.oth = []; });
      // An RSA private key that is not what its numbers say is refused here and
      // taken by workerd, which does not check them: see `/jwk-stricter`.
      const checked = !(rsa && which === "private");
      for (const field of ["n", "e", "d", "p", "q", "dp", "dq", "qi", "x", "y"]) {
        if (base[field] === undefined) continue;
        row[`drop ${field}`] = await tryJwk((j) => { delete j[field]; });
        row[`not base64 ${field}`] = await tryJwk((j) => { j[field] = "***"; });
        if (!checked) continue;
        row[`empty ${field}`] = await tryJwk((j) => { j[field] = ""; });
        row[`number ${field}`] = await tryJwk((j) => { j[field] = 12; });
        row[`longer ${field}`] = await tryJwk((j) => { j[field] = base64url(new Uint8Array([1, ...unbase64url(base[field])])); });
        row[`shorter ${field}`] = await tryJwk((j) => { j[field] = base64url(unbase64url(base[field]).slice(1)); });
        row[`zero ${field}`] = await tryJwk((j) => { j[field] = base64url(new Uint8Array(unbase64url(base[field]).length)); });
      }
      if (!rsa && which === "public") {
        row.withD = await tryJwk((j) => { j.d = "AAAA"; });
      }
      out[`${label} ${which}`] = row;
    }
    return out;
  },

  // What celld refuses of a private RSA key and workerd takes: numbers that do not
  // make a key. workerd stores them and fails at the first use, or answers an
  // internal error for a key without its factors; celld refuses the key.
  async "/jwk-stricter"() {
    const out = {};
    const base = await jwkOf("rsassa sha256", "private");
    const [algorithm] = CASES["rsassa sha256"];
    const tryJwk = (change) => attempt(async () => {
      const jwk = { ...base };
      change(jwk);
      return shape(await crypto.subtle.importKey("jwk", jwk, algorithm, true, ["sign"]));
    });
    out.crtNone = await tryJwk((j) => { delete j.p; delete j.q; delete j.dp; delete j.dq; delete j.qi; });
    out.crtSwapped = await tryJwk((j) => { [j.p, j.q] = [j.q, j.p]; });
    out.crtWrongDp = await tryJwk((j) => { j.dp = j.dq; });
    out.crtWrongQi = await tryJwk((j) => { j.qi = j.dq; });
    // A public key whose modulus is even is no key; workerd takes it.
    out.evenModulus = await attempt(async () => {
      const n = new Uint8Array(128).fill(0xab);
      n[n.length - 1] = 0xac;
      return (await crypto.subtle.importKey("jwk", { kty: "RSA", n: base64url(n), e: "AQAB" }, algorithm, true, ["verify"])).algorithm.modulusLength;
    });
    for (const field of ["n", "d", "p", "q", "dp", "dq", "qi"]) {
      out[`empty ${field}`] = await tryJwk((j) => { j[field] = ""; });
      out[`longer ${field}`] = await tryJwk((j) => { j[field] = base64url(new Uint8Array([1, ...unbase64url(base[field])])); });
      out[`zero ${field}`] = await tryJwk((j) => { j[field] = base64url(new Uint8Array(unbase64url(base[field]).length)); });
    }
    return out;
  },

  // The size and the exponent of an RSA key that is imported: as a JSON Web Key
  // and as SPKI, which a modulus of a given size and an exponent give.
  async "/rsa-policy"() {
    const out = {};
    const [algorithm] = CASES["rsassa sha256"];
    // A modulus of `bits` bits: odd, with its top bit set, and not a product of
    // primes; a public key is not checked for that.
    const modulus = (bits) => {
      const bytes = new Uint8Array(Math.ceil(bits / 8)).fill(0xab);
      bytes[0] = (1 << ((bits - 1) % 8)) | 0x01;
      bytes[bytes.length - 1] |= 1;
      return bytes;
    };
    const der = (tag, ...parts) => {
      const body = parts.reduce((all, part) => [...all, ...part], []);
      const length = body.length < 128 ? [body.length]
        : body.length < 256 ? [0x81, body.length] : [0x82, body.length >> 8, body.length & 0xff];
      return [tag, ...length, ...body];
    };
    const integer = (bytes) => der(0x02, bytes[0] & 0x80 ? [0, ...bytes] : [...bytes]);
    const spkiOf = (n, e) => {
      const rsaKey = der(0x30, integer(n), integer(e));
      const algorithmId = der(0x30, der(0x06, [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01]), [0x05, 0x00]);
      return new Uint8Array(der(0x30, algorithmId, der(0x03, [0, ...rsaKey])));
    };
    const exponents = {
      3: [3], 5: [5], 17: [17], 37: [37], 65537: [1, 0, 1], 65539: [1, 0, 3], 16777217: [1, 0, 0, 1],
      0: [0], 1: [1], 2: [2], 4: [4], 65536: [1, 0, 0], "2^32+1": [1, 0, 0, 0, 1], "2^40+1": [1, 0, 0, 0, 0, 1],
      "2^64+1": [1, 0, 0, 0, 0, 0, 0, 0, 1],
    };
    for (const bits of [128, 248, 255, 256, 257, 264, 511, 512, 513, 1000, 1023, 1024, 2048, 4096, 8192, 16384, 16385, 16392]) {
      for (const [format, make] of [
        ["jwk", (n, e) => ({ kty: "RSA", n: base64url(n), e: base64url(e) })],
        ["spki", (n, e) => spkiOf(n, e)],
      ]) {
        out[`${format} ${bits} bits`] = await attempt(async () => {
          const key = await crypto.subtle.importKey(format, make(modulus(bits), new Uint8Array([1, 0, 1])), algorithm, true, ["verify"]);
          return key.algorithm.modulusLength;
        });
      }
    }
    for (const [label, e] of Object.entries(exponents)) {
      for (const [format, make] of [
        ["jwk", (n, ex) => ({ kty: "RSA", n: base64url(n), e: base64url(ex) })],
        ["spki", (n, ex) => spkiOf(n, ex)],
      ]) {
        out[`${format} exponent ${label}`] = await attempt(async () => {
          const key = await crypto.subtle.importKey(format, make(modulus(1024), new Uint8Array(e)), algorithm, true, ["verify"]);
          return hex(key.algorithm.publicExponent);
        });
      }
    }
    out["spki not RSA"] = await attempt(async () => {
      const keys = await crypto.subtle.generateKey(CASES["ecdsa p256"][0], true, ["sign", "verify"]);
      const spki = await crypto.subtle.exportKey("spki", keys.publicKey);
      return crypto.subtle.importKey("spki", spki, algorithm, true, ["verify"]);
    });
    out["spki garbage"] = await attempt(() => crypto.subtle.importKey("spki", new Uint8Array(12), algorithm, true, ["verify"]));
    out["pkcs8 garbage"] = await attempt(() => crypto.subtle.importKey("pkcs8", new Uint8Array(12), algorithm, true, ["sign"]));
    out["spki empty"] = await attempt(() => crypto.subtle.importKey("spki", new Uint8Array(0), algorithm, true, ["verify"]));
    // A generated key round trips through DER, and its size is a whole number of bytes.
    for (const bits of [1024, 1032, 2048]) {
      out[`generate ${bits}`] = await attempt(async () => {
        const keys = await crypto.subtle.generateKey({ name: "RSASSA-PKCS1-v1_5", hash: "SHA-256", modulusLength: bits, publicExponent: new Uint8Array([1, 0, 1]) }, true, ["sign", "verify"]);
        const spki = await crypto.subtle.exportKey("spki", keys.publicKey);
        const pkcs8 = await crypto.subtle.exportKey("pkcs8", keys.privateKey);
        const again = await crypto.subtle.importKey("pkcs8", pkcs8, algorithm, true, ["sign"]);
        return { reported: keys.publicKey.algorithm.modulusLength, again: again.algorithm.modulusLength, spki: spki.byteLength > 0, pkcs8: pkcs8.byteLength > 0 };
      });
    }
    // A key of one family asked for as another.
    const kinds = ["rsassa sha256", "ecdsa p256", "ecdsa p384", "ed25519", "x25519"];
    for (const have of kinds) {
      const keys = await pair(have);
      for (const want of ["rsassa sha256", "oaep sha256", "ecdsa p256", "ecdh p384"]) {
        const [asked, usages] = CASES[want];
        out[`family spki ${have} as ${want}`] = await attempt(async () => shape(await crypto.subtle.importKey(
          "spki", await crypto.subtle.exportKey("spki", keys.publicKey), asked, true,
          usages.filter((u) => ["verify", "encrypt"].includes(u)))));
        out[`family pkcs8 ${have} as ${want}`] = await attempt(async () => shape(await crypto.subtle.importKey(
          "pkcs8", await crypto.subtle.exportKey("pkcs8", keys.privateKey), asked, true,
          usages.filter((u) => !["verify", "encrypt"].includes(u)))));
      }
    }
    for (const modulusLength of [0, 100, 255, 256, 257, 384, 1000, 1023, 1025, 1032, 1056, 1088, 1152, 1160, 1280, 2056, 3000, 4097, 16392, 16400]) {
      out[`generate odd ${modulusLength}`] = await attempt(async () => {
        const keys = await crypto.subtle.generateKey({ name: "RSASSA-PKCS1-v1_5", hash: "SHA-256", modulusLength, publicExponent: new Uint8Array([1, 0, 1]) }, true, ["sign", "verify"]);
        return keys.publicKey.algorithm.modulusLength;
      });
    }
    return out;
  },

  // ECDH and X25519 into an HMAC key, and into bits, of lengths that are not a
  // whole number of bytes.
  async "/derive-hmac"() {
    const out = {};
    for (const label of ["ecdh p256", "ecdh p384", "ecdh p521", "x25519"]) {
      const [algorithm] = CASES[label];
      const mine = await crypto.subtle.generateKey(algorithm, true, ["deriveBits", "deriveKey"]);
      const theirs = await crypto.subtle.generateKey(algorithm, true, ["deriveBits", "deriveKey"]);
      const params = { name: algorithm.name, public: theirs.publicKey };
      for (const length of [undefined, 8, 100, 121, 127, 128, 255, 256, 257, 0, 521, 528]) {
        out[`${label} hmac ${length}`] = await attempt(async () => {
          const hmac = { name: "HMAC", hash: "SHA-256", ...(length === undefined ? {} : { length }) };
          const key = await crypto.subtle.deriveKey(params, mine.privateKey, hmac, true, ["sign"]);
          const raw = new Uint8Array(await crypto.subtle.exportKey("raw", key));
          const last = raw[raw.length - 1];
          return {
            length: key.algorithm.length,
            bytes: raw.length,
            unusedBitsClear: length > 0 && length % 8 !== 0 ? (last & (0xff >> (length % 8))) === 0 : null,
          };
        });
        out[`${label} bits ${length}`] = await attempt(async () => {
          const bits = await crypto.subtle.deriveBits(params, mine.privateKey, length ?? null);
          const last = new Uint8Array(bits).at(-1);
          return {
            bytes: bits.byteLength,
            unusedBitsClear: length > 0 && length % 8 !== 0 ? (last & (0xff >> (length % 8))) === 0 : null,
          };
        });
      }
    }
    // Both sides derive one secret, whatever the length.
    out["same secret"] = await attempt(async () => {
      const [algorithm] = CASES["ecdh p256"];
      const a = await crypto.subtle.generateKey(algorithm, true, ["deriveBits", "deriveKey"]);
      const b = await crypto.subtle.generateKey(algorithm, true, ["deriveBits", "deriveKey"]);
      const hmac = { name: "HMAC", hash: "SHA-256", length: 121 };
      const one = await crypto.subtle.deriveKey({ name: "ECDH", public: b.publicKey }, a.privateKey, hmac, true, ["sign"]);
      const two = await crypto.subtle.deriveKey({ name: "ECDH", public: a.publicKey }, b.privateKey, hmac, true, ["sign"]);
      return hex(await crypto.subtle.exportKey("raw", one)) === hex(await crypto.subtle.exportKey("raw", two));
    });
    return out;
  },

  // What celld refuses and workerd takes of the kind and the size of a key: a key
  // of another kind imported as Ed25519 or X25519 (workerd takes any key and
  // fails at the first use), and an RSA key of 512 to 1016 bits generated.
  async "/stricter-keys"() {
    const out = {};
    for (const have of ["rsassa sha256", "ecdsa p256", "ed25519", "x25519"]) {
      const keys = await pair(have);
      for (const want of ["ed25519", "x25519"]) {
        if (have === want) continue;
        const [asked, usages] = CASES[want];
        out[`spki ${have} as ${want}`] = await attempt(async () => shape(await crypto.subtle.importKey(
          "spki", await crypto.subtle.exportKey("spki", keys.publicKey), asked, true,
          usages.filter((u) => ["verify"].includes(u)))));
        out[`pkcs8 ${have} as ${want}`] = await attempt(async () => shape(await crypto.subtle.importKey(
          "pkcs8", await crypto.subtle.exportKey("pkcs8", keys.privateKey), asked, true,
          usages.filter((u) => !["verify"].includes(u)))));
      }
    }
    for (const modulusLength of [512, 576, 640, 768, 896, 1016]) {
      out[`generate ${modulusLength}`] = await attempt(async () => {
        const keys = await crypto.subtle.generateKey({ name: "RSASSA-PKCS1-v1_5", hash: "SHA-256", modulusLength, publicExponent: new Uint8Array([1, 0, 1]) }, true, ["sign", "verify"]);
        return keys.publicKey.algorithm.modulusLength;
      });
    }
    return out;
  },

  // Two faults at once, to see which is reported: the order of the checks.
  async "/jwk-order"() {
    const out = {};
    for (const [label, which] of [
      ["rsassa sha256", "public"], ["oaep sha256", "private"], ["ecdsa p256", "public"],
      ["ecdh p256", "private"], ["ed25519", "private"], ["x25519", "public"],
    ]) {
      const base = await jwkOf(label, which);
      const [algorithm, pairUsages] = CASES[label];
      const usages = which === "public"
        ? pairUsages.filter((u) => ["verify", "encrypt", "wrapKey"].includes(u))
        : pairUsages.filter((u) => !["verify", "encrypt", "wrapKey"].includes(u));
      const faults = {
        kty: (c) => { c.jwk.kty = "oct"; },
        alg: (c) => { c.jwk.alg = "ZZ"; },
        crv: (c) => { c.jwk.crv = "bogus"; },
        use: (c) => { c.jwk.use = c.jwk.use === "sig" ? "enc" : "sig"; c.jwk.use = "other"; },
        keyOps: (c) => { c.jwk.key_ops = ["wrapKey", "bogus"]; },
        ext: (c) => { c.jwk.ext = false; },
        usage: (c) => { c.usages = ["bogus"]; },
        noUsages: (c) => { c.usages = []; },
        key: (c) => { for (const f of ["n", "x"]) if (c.jwk[f] !== undefined) c.jwk[f] = "***"; },
        missing: (c) => { for (const f of ["e", "y", "d"]) delete c.jwk[f]; },
        name: (c) => { c.algorithm = { ...c.algorithm, name: "AES-XX" }; },
        hash: (c) => { if (c.algorithm.hash !== undefined) c.algorithm = { ...c.algorithm, hash: "SHA-999" }; },
      };
      const names = Object.keys(faults);
      for (let a = 0; a < names.length; a++) {
        for (let b = a + 1; b < names.length; b++) {
          const c = { jwk: { ...base }, algorithm, usages: [...usages] };
          faults[names[a]](c);
          faults[names[b]](c);
          out[`${label} ${which} ${names[a]}+${names[b]}`] = await attempt(async () =>
            shape(await crypto.subtle.importKey("jwk", c.jwk, c.algorithm, true, c.usages)));
        }
      }
    }
    return out;
  },
};

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    const route = routes[pathname];
    if (route === undefined) return new Response("not found", { status: 404 });
    return Response.json(await route());
  },
};
