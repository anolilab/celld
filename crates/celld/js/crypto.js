// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.
// Web Crypto implementation for the embedded runtime.
//
// The common WebCrypto paths use typed-array host ops.
// Cells keeps a second, JSON-shaped op for Workers-compatible algorithms that
// require structured arguments (RSA-OAEP, ECDSA, and Ed25519).
(function () {
  const _randomValues = $$randomValues;
  const _digest = $$digest;
  const _hmacSign = $$hmacSign;
  const _hmacVerify = $$hmacVerify;
  const _aesEncrypt = $$aesEncrypt;
  const _aesDecrypt = $$aesDecrypt;

  // MD5 is not in the Web Crypto spec; Cloudflare accepts it for `digest`
  // and DigestStream, and the host op has always implemented it.
  const _CRC_ALGS = new Set(["CRC32", "CRC32C", "CRC64NVME"]);
  const _DIGEST_ALGS = new Set([
    "SHA-1", "SHA-256", "SHA-384", "SHA-512", "MD5",
  ]);
  const _SECRET_KEY_ALGS = new Set(
    ["HMAC", "AES-GCM", "AES-CBC", "AES-CTR", "AES-KW"],
  );
  // Cloudflare accepts its own pre-standard curve spellings beside the
  // standard ones.
  const _curveName = (curve) =>
    curve === "NODE-ED25519" ? "Ed25519" : String(curve ?? "");
  // The curves celld carries, under every spelling Web Crypto and Node use.
  const _EC_CURVES = {
    "P-256": "P-256", "prime256v1": "P-256", "secp256r1": "P-256",
    "P-384": "P-384", "secp384r1": "P-384",
    "P-521": "P-521", "secp521r1": "P-521",
  };
  const _canonicalEcCurve = (curve) => _EC_CURVES[_curveName(curve)];
  // AES key sizes in bytes.
  const _AES_KEY_BYTES = {
    "AES-GCM": [16, 24, 32], "AES-CBC": [16, 24, 32], "AES-CTR": [16, 24, 32],
    "AES-KW": [16, 24, 32],
  };
  const _aesKeySizes = (name) =>
    _AES_KEY_BYTES[name].map((bytes) => bytes * 8).join(", ")
      .replace(/, (\d+)$/, " or $1");
  // Key Wrap has no default size: `length` is required, and is 128, 192 or
  // 256 bits.
  const _kwLength = (length) => {
    if (length === undefined || length === null) {
      throw new TypeError("AES-KW requires a length");
    }
    const bits = Number(length);
    if (!_AES_KEY_BYTES["AES-KW"].includes(bits / 8)) {
      throw _operationError(`AES-KW length must be ${_aesKeySizes("AES-KW")}`);
    }
    return bits;
  };
  // The host reports a refusal Web Crypto names as `Name: message`.
  const _fromHost = (error) => {
    const named = /^(?:crypto: )?(NotSupportedError|DataError|OperationError|InvalidAccessError): ([^]*)$/
      .exec(String(error?.message ?? error));
    return named ? new DOMException(named[2], named[1]) : error;
  };
  // The asymmetric algorithms, as the uppercased name `_algorithmName`
  // produces mapped to the spelling `key.algorithm.name` reports. The
  // uppercased form is for lookup only: echoing it back names an algorithm
  // no library recognizes, because `RSASSA-PKCS1-V1_5` is not the Web
  // Crypto spelling of `RSASSA-PKCS1-v1_5`.
  const _ASYM_NAMES = {
    "RSASSA-PKCS1-V1_5": "RSASSA-PKCS1-v1_5",
    "RSA-OAEP": "RSA-OAEP",
    "RSA-PSS": "RSA-PSS",
    "ECDSA": "ECDSA",
    "ECDH": "ECDH",
    "ED25519": "Ed25519",
    // Cloudflare's pre-standard spelling reports itself back, because a
    // caller that asked with it matches on what it asked for -- which is
    // what the upstream `eddsa_test` group pins.
    "NODE-ED25519": "NODE-ED25519",
    "X25519": "X25519",
  };
  // The one signature algorithm over Curve25519, under both spellings. Its
  // two names share every host op, so sign, verify and generate look the
  // algorithm up here rather than testing two strings each.
  const _ED25519_ALGS = new Set(["ED25519", "NODE-ED25519"]);
  // The Secure Curves, whose `raw` Web Crypto form is the bare 32-byte
  // public point rather than a DER document.
  const _OKP_CURVES = { "ED25519": "Ed25519", "NODE-ED25519": "Ed25519",
    "X25519": "X25519" };
  // Algorithms whose keys are asymmetric, whatever celld can then *do* with
  // them: import validates the key, and an unsupported operation throws
  // later at sign/verify/encrypt rather than here. Derived from the table
  // above, not written twice: an algorithm that imports but has no reported
  // spelling would report the uppercased lookup key.
  const _ASYM_ALGS = new Set(Object.keys(_ASYM_NAMES));

  // The usages Web Crypto lets each algorithm's key carry, by the key's type.
  // A public ECDH or X25519 key has no operation of its own: it is passed as
  // `public` to a derive call, so it carries none.
  const _KEY_USAGES = {
    "HMAC": { secret: ["sign", "verify"] },
    "AES-GCM": { secret: ["encrypt", "decrypt", "wrapKey", "unwrapKey"] },
    "AES-CBC": { secret: ["encrypt", "decrypt", "wrapKey", "unwrapKey"] },
    "AES-CTR": { secret: ["encrypt", "decrypt", "wrapKey", "unwrapKey"] },
    "AES-KW": { secret: ["wrapKey", "unwrapKey"] },
    "HKDF": { secret: ["deriveKey", "deriveBits"] },
    "PBKDF2": { secret: ["deriveKey", "deriveBits"] },
    "RSASSA-PKCS1-V1_5": { public: ["verify"], private: ["sign"] },
    "RSA-PSS": { public: ["verify"], private: ["sign"] },
    "RSA-OAEP": { public: ["encrypt", "wrapKey"], private: ["decrypt", "unwrapKey"] },
    "ECDSA": { public: ["verify"], private: ["sign"] },
    "ECDH": { public: [], private: ["deriveKey", "deriveBits"] },
    "ED25519": { public: ["verify"], private: ["sign"] },
    "NODE-ED25519": { public: ["verify"], private: ["sign"] },
    "X25519": { public: [], private: ["deriveKey", "deriveBits"] },
  };

  // The usages a call asked for, as a list of strings without repeats.
  function _requestedUsages(usages) {
    return [...new Set(Array.from(usages || [], (usage) => String(usage)))];
  }

  // The usages a key of `name` and `type` is made with: every one asked for
  // must be one the algorithm defines for that type, and a secret or private
  // key must keep at least one. They are kept in the algorithm's own order,
  // whatever order they were asked in. `verb` is "import" or "generate".
  function _checkedUsages(name, type, usages, verb, deferEmpty = false) {
    const reported = _ASYM_NAMES[name] ?? name;
    const allowed = (_KEY_USAGES[name] ?? {})[type] ?? [];
    for (const usage of usages) {
      if (!allowed.includes(usage)) {
        const subject = verb === "generate" ? reported : `${type} ${reported}`;
        throw new DOMException(
          `Attempt to ${verb} ${subject} key with invalid usage "${usage}".`,
          "SyntaxError");
      }
    }
    const kept = allowed.filter((usage) => usages.includes(usage));
    if (!deferEmpty) _requireUsage(type, kept);
    return kept;
  }

  // A secret or private key keeps at least one usage.
  function _requireUsage(type, kept) {
    if (type !== "public" && kept.length === 0) {
      throw new DOMException(
        "Secret/private CryptoKeys must have at least one usage.",
        "SyntaxError");
    }
  }

  // The algorithms whose keys a JSON Web Key marks with `use: "enc"`. The
  // others sign, and are marked `sig`.
  const _JWK_ENC = new Set(["RSA-OAEP", "ECDH", "X25519"]);

  // The usages of the two halves of a generated pair: each asked-for usage
  // belongs to one half, and the private half keeps at least one.
  function _generatedPairUsages(name, usages) {
    const reported = _ASYM_NAMES[name] ?? name;
    const table = _KEY_USAGES[name] ?? {};
    const publicAllowed = table.public ?? [];
    const privateAllowed = table.private ?? [];
    for (const usage of usages) {
      if (!publicAllowed.includes(usage) && !privateAllowed.includes(usage)) {
        throw new DOMException(
          `Attempt to generate ${reported} key with invalid usage "${usage}".`,
          "SyntaxError");
      }
    }
    if (!usages.some((usage) => privateAllowed.includes(usage))) {
      throw new DOMException(
        "Attempt to generate asymmetric keys with no valid private key usages.",
        "SyntaxError");
    }
    return {
      publicUsages: publicAllowed.filter((usage) => usages.includes(usage)),
      privateUsages: privateAllowed.filter((usage) => usages.includes(usage)),
    };
  }

  // What reads a view is captured before any script runs: a getter or an
  // `instanceof` of the script's own is handed the view, which can hold a key.
  const _Bytes = Uint8Array;
  const _apply = Reflect.apply;
  const _isView = ArrayBuffer.isView;
  const _getters = (prototype) => {
    const get = (name) => Object.getOwnPropertyDescriptor(prototype, name).get;
    return { buffer: get("buffer"), offset: get("byteOffset"), length: get("byteLength") };
  };
  const _typed = _getters(Object.getPrototypeOf(Uint8Array.prototype));
  const _dataView = _getters(DataView.prototype);
  const _typedTag = Object.getOwnPropertyDescriptor(
    Object.getPrototypeOf(Uint8Array.prototype), Symbol.toStringTag).get;
  const _bufferLength = Object.getOwnPropertyDescriptor(
    ArrayBuffer.prototype, "byteLength").get;
  const _bufferOf = (bytes) => _apply(_typed.buffer, bytes, []);
  const _lengthOf = (bytes) => _apply(_typed.length, bytes, []);

  function _toBuf(data) {
    if (_isView(data)) {
      const view = _apply(_typedTag, data, []) === undefined ? _dataView : _typed;
      return new _Bytes(_apply(view.buffer, data, []),
        _apply(view.offset, data, []), _apply(view.length, data, []));
    }
    try {
      _apply(_bufferLength, data, []);
    } catch {
      throw new TypeError("expected an ArrayBuffer or ArrayBufferView");
    }
    return new _Bytes(data);
  }

  function _algorithmName(algorithm) {
    return String(
      typeof algorithm === "string" ? algorithm : algorithm?.name || "",
    ).toUpperCase();
  }

  function _hashName(hash) {
    return _algorithmName(
      typeof hash === "string" ? hash : hash?.name || "SHA-256",
    );
  }

  function _notSupported(message) {
    return new DOMException(message, "NotSupportedError");
  }

  function _operationError(message) {
    return new DOMException(message, "OperationError");
  }

  function _rsaOaepLabel(algorithm) {
    return Array.from(_toBuf(algorithm?.label ?? new Uint8Array()));
  }

  // A key's state lives only in these slots: its type, algorithm, usages and
  // the raw material. The properties a guest can read are copies built from
  // them, so code holding a non-extractable key cannot read its bytes, and
  // changing what `key.algorithm` reports cannot change what an operation uses
  // (`sign` takes the hash from the slot, not from the property).
  //
  // The map methods are captured here, before any guest code runs: a guest may
  // replace `WeakMap.prototype.get` and would otherwise see every slot.
  const _KEY_SLOTS = new WeakMap();
  const _KEY_SLOTS_GET = WeakMap.prototype.get;
  const _KEY_SLOTS_SET = WeakMap.prototype.set;
  const _KEY_SLOTS_HAS = WeakMap.prototype.has;
  const _APPLY = Reflect.apply;
  const _KEY_CONSTRUCTION = Symbol("CryptoKey construction");

  // The slots of a genuine key, or undefined for anything else: a plain
  // object, `Object.create(CryptoKey.prototype)` or a guest subclass instance
  // is not a key however its properties read.
  const _peekKey = (key) => _APPLY(_KEY_SLOTS_GET, _KEY_SLOTS, [key]);
  function _keySlots(key) {
    const slots = _peekKey(key);
    if (slots === undefined) {
      throw new TypeError("Illegal invocation");
    }
    return slots;
  }

  // A detached copy of a key algorithm dictionary, as deep as the dictionary.
  // The copy is not frozen: workerd's own `key.algorithm` is a decoy a script
  // can change (what it reports changes, what the key does does not), and the
  // operations read the slots.
  function _copyKeyAlgorithm(value) {
    if (ArrayBuffer.isView(value)) return value.slice();
    if (Array.isArray(value)) return value.map(_copyKeyAlgorithm);
    if (value !== null && typeof value === "object") {
      const copy = {};
      for (const [name, member] of Object.entries(value)) {
        copy[name] = _copyKeyAlgorithm(member);
      }
      return copy;
    }
    return value;
  }

  // A key is never written out: a copy would be a second handle to the same
  // material, and storage would keep an empty object in its place. The mark is
  // on the key itself, not on its prototype, so a key whose prototype was taken
  // away is still refused and an object that only has a key's prototype is
  // plain data. `structuredClone` refuses a key in the same words.
  const _KEY_NOT_CLONED =
    'Could not serialize object of type "CryptoKey". This type does not support serialization.';
  const _refuseKeyClone = function () {
    throw new DOMException(_KEY_NOT_CLONED, "DataCloneError");
  };

  // A function, not a class: `CryptoKey.call()` is an "Illegal constructor"
  // here as on workerd, where a class would say it cannot be invoked without
  // `new`, and the constructor takes no arguments a script can see.
  function CryptoKey(token, type, algorithm, extractable, usages, material) {
    // Only `_makeKey` holds the token, so a guest cannot construct a key.
    if (token !== _KEY_CONSTRUCTION) {
      throw new TypeError("Illegal constructor");
    }
    const slots = {
      type,
      algorithm,
      extractable: Boolean(extractable),
      usages: Object.freeze(Array.from(usages || [])),
      material,
    };
    _APPLY(_KEY_SLOTS_SET, _KEY_SLOTS, [this, slots]);
    __host_type(this, _KEY_NOT_CLONED, true);
    __clone_host(this, _refuseKeyClone);
    Object.defineProperties(this, {
      type: { value: slots.type, enumerable: true },
      algorithm: { value: _copyKeyAlgorithm(slots.algorithm), enumerable: true },
      extractable: { value: slots.extractable, enumerable: true },
      usages: { value: Array.from(slots.usages), enumerable: true },
    });
  }
  Object.defineProperty(CryptoKey, "length", { value: 0 });
  Object.defineProperty(CryptoKey.prototype, Symbol.toStringTag, {
    get() { return "CryptoKey"; }, configurable: true,
  });

  function _makeKey(type, algorithm, extractable, usages, material) {
    return new CryptoKey(
      _KEY_CONSTRUCTION, type, algorithm, extractable, usages, material);
  }

  // Web Crypto reports a key's algorithm as its *KeyAlgorithm dictionary,
  // built from the parsed key, not as the request the caller passed. An
  // RSA key carries RsaHashedKeyAlgorithm: the modulus length, the public
  // exponent as bytes, and the hash as `{ name }`. An EC key carries its
  // curve. A JOSE library reads `algorithm.hash.name` and `modulusLength`
  // to validate an RS256 key before it ever calls verify(), so a key that
  // echoes the request's hash string fails with a TypeError. The host
  // parses every asymmetric key, so its details are the source here.
  //
  // `algorithm` is the caller's request, or null when there is none -- a
  // node:crypto KeyObject crossing to Web Crypto has only the parsed key.
  // RSA is the one algorithm whose hash the key itself does not carry, so
  // the request is the only source for it and a missing one means SHA-256.
  function _keyAlgorithm(name, algorithm, keyType, details) {
    const reported = { name: _ASYM_NAMES[_algorithmName(name)] ?? name };
    if (keyType === "rsa") {
      // The exponent is reported as a Uint8Array, which is what
      // `crypto_preserve_public_exponent` fixed upstream -- an ArrayBuffer
      // here is the bug that flag names. The host sends a decimal string,
      // because JSON cannot carry the BigInt the exponent can reach.
      const exponent = [];
      for (let n = BigInt(details.publicExponent); n; n >>= 8n) {
        exponent.unshift(Number(n & 255n));
      }
      // The length of the modulus in whole bytes, as workerd reports it.
      reported.modulusLength = Math.ceil(details.modulusLength / 8) * 8;
      reported.publicExponent = Uint8Array.from(exponent);
      reported.hash = { name: _hashName(algorithm?.hash) };
    } else if (keyType === "ec") {
      // The host names the curve as node:crypto does; Web Crypto spells it
      // as the caller did, so map it back.
      reported.namedCurve =
        _canonicalEcCurve(details.namedCurve) ?? details.namedCurve;
    } else if (algorithm?.namedCurve !== undefined) {
      // Ed25519 and X25519 have one curve each, so the parsed key carries
      // no curve to report. Cloudflare still puts `namedCurve` on such a
      // key, and a caller that asked with `NODE-ED25519` matches on the
      // spelling it used, so the request's curve passes through.
      reported.namedCurve = algorithm.namedCurve;
    }
    return reported;
  }

  // Key bytes cross to these ops as a JSON list of numbers. What builds, writes
  // and reads that list is captured before any guest code runs, and neither the
  // list nor the object around it has a prototype: a guest that replaces
  // `Array.from`, `JSON.stringify` or a `toJSON` never sees the bytes.
  const _stringify = JSON.stringify;
  const _parse = JSON.parse;
  const _setPrototypeOf = Object.setPrototypeOf;
  function _keyList(bytes) {
    const list = _setPrototypeOf([], null);
    const length = _lengthOf(bytes);
    for (let i = 0; i < length; i++) list[i] = bytes[i];
    return list;
  }
  // A copy of a view's bytes in a new buffer, made by the constructor and not
  // by `slice`: what a key's bytes are copied with is not a method a script
  // can replace.
  function _copyBytes(view) {
    return new _Bytes(view);
  }
  function _keyBytes(list) {
    const bytes = new _Bytes(list.length);
    for (let i = 0; i < list.length; i++) bytes[i] = list[i];
    return bytes;
  }

  // `TextDecoder.prototype.decode` is the script's to replace; the op is not.
  const _decodeOnce = $$textDecoderDecodeOnce;
  const _utf8 = (buffer) => _decodeOnce("utf-8", new _Bytes(buffer), false, false);

  function _extra(operation, input) {
    return _parse(__crypto_operation(
      operation, _stringify(_setPrototypeOf(input, null))));
  }

  // The AES modes the host ops accept. `encrypt` and `decrypt` both test
  // against this one set, so neither can grow a mode the other refuses.
  const _AES_MODES = new Set(["AES-GCM", "AES-CBC", "AES-CTR"]);
  const _AES_GCM_TAG_LENGTHS = new Set([32, 64, 96, 104, 112, 120, 128]);
  const _RSA_OAEP_HASHES = new Set([
    "SHA-1", "SHA-256", "SHA-384", "SHA-512",
  ]);

  // All three modes take the same typed-array host ops: the key, the IV or
  // counter block, and the data are all bytes, so nothing here crosses as
  // JSON. CBC is PKCS#7-padded and CTR is its own inverse, so `encrypting`
  // only matters for CBC.
  //
  // AES-CTR names its IV `counter`, and that block belongs to the caller.
  // The host copies every view it is given, so nothing on this path can
  // increment the caller's block in place.
  //
  // AES-GCM reports a failure by returning nothing, and this turns that into
  // the `OperationError` the Web Crypto specification names. The block modes
  // throw from the host with the cause, so they never reach that branch.
  // Web Crypto names the algorithm and usage a key was made for, and a key
  // is only used with those. `usage` is the one the operation needs:
  // `encrypt` and `decrypt` for the operations of that name, `wrapKey` and
  // `unwrapKey` when the same cipher runs under them.
  // Answers the key's slots, which the caller reads from here on.
  // `requested` is the algorithm as the caller spelled it. The two spellings
  // of Ed25519 are two algorithms here, as the key's own name decides.
  function _checkKeyUse(name, key, usage, requested = name) {
    const slots = _keySlots(key);
    if (_algorithmName(slots.algorithm) !== name) {
      throw new DOMException(
        `Requested algorithm "${requested}" does not match this CryptoKey's ` +
          `algorithm "${slots.algorithm.name}".`,
        "InvalidAccessError");
    }
    if (!slots.usages.includes(usage)) {
      throw new DOMException(
        `Requested key usage "${usage}" does not match any usage listed in ` +
          "this CryptoKey.",
        "InvalidAccessError");
    }
    return slots;
  }

  // The algorithm as the caller spelled it, for the message of a mismatch.
  function _requestedName(algorithm) {
    return typeof algorithm === "string"
      ? algorithm
      : String(algorithm?.name ?? "");
  }

  // Web IDL's check of a `CryptoKey` argument, in workerd's words: a value
  // that is not a key, whatever prototype it has, is a TypeError. `index` is
  // the argument's place in the call, counting from one.
  function _requireKey(method, index, key) {
    if (_peekKey(key) === undefined) {
      throw new TypeError(
        `Failed to execute '${method}' on 'SubtleCrypto': parameter ${index} ` +
          "is not of type 'CryptoKey'.");
    }
  }

  // The derivation shared by `deriveBits` and `deriveKey`. Each asks for its
  // own usage, so a key granted only one of them cannot be used for the other.
  function _derive(algorithm, baseKey, length, usage) {
    _requireKey(usage, 2, baseKey);
    const base = _checkKeyUse(
      _algorithmName(algorithm), baseKey, usage, _requestedName(algorithm));
    const name = _algorithmName(algorithm);
    if (name === "HKDF" || name === "PBKDF2") {
      const bits = Number(length);
      if (!Number.isInteger(bits) || bits <= 0 || bits % 8 !== 0) {
        throw _operationError(
          name + " length must be a positive multiple of 8 bits");
      }
      const hash = _hashName(algorithm?.hash);
      if (!_DIGEST_ALGS.has(hash)) {
        throw _notSupported("unsupported " + name + " hash: " + hash);
      }
      const ikm = base.material.bytes;
      const salt = _toBuf(algorithm?.salt ?? new Uint8Array());
      let out;
      if (name === "HKDF") {
        out = $$hkdf(
          hash, ikm, salt,
          _toBuf(algorithm?.info ?? new Uint8Array()), bits / 8);
        if (!out) {
          throw _operationError("HKDF length is too large for the hash");
        }
      } else {
        const iterations = Number(algorithm?.iterations);
        if (!Number.isInteger(iterations) || iterations <= 0) {
          throw _operationError(
            "PBKDF2 iterations must be a positive integer");
        }
        out = $$pbkdf2(hash, ikm, salt, iterations, bits / 8);
      }
      return _bufferOf(_copyBytes(out));
    }
    if (name !== "ECDH" && name !== "X25519") {
      throw _notSupported("unsupported derive algorithm: " + name);
    }
    const peer = _peekKey(algorithm?.public);
    if (peer === undefined || peer.type !== "public") {
      throw new TypeError(name + " requires a public key in algorithm.public");
    }
    // X25519 carries no `namedCurve`, so it cannot ride the curve match
    // `ecdh-derive` runs; its op is separate for that reason alone. Both
    // answer the raw shared secret, so everything below is shared.
    const shared = _keyBytes(_extra(
      name === "X25519" ? "x25519-derive" : "ecdh-derive", {
        private: _keyList(base.material.bytes),
        public: _keyList(peer.material.bytes),
      }).bytes);
    if (length === null || length === undefined) return _bufferOf(shared);
    // The length is in bits, and need not be a whole number of bytes: the secret
    // is cut to the bytes that hold it, and the bits of the last byte past the
    // length are cleared.
    const bits = Math.trunc(Number(length));
    const secretBits = _lengthOf(shared) * 8;
    if (!(bits >= 0) || bits > secretBits) {
      throw _operationError(
        `Derived key length (${bits} bits) is too long (should be at most ` +
          `${secretBits} bits).`);
    }
    const bytes = Math.ceil(bits / 8);
    const out = _copyBytes(new _Bytes(_bufferOf(shared), 0, bytes));
    if (bits % 8 !== 0) out[bytes - 1] &= 0xff << (8 - (bits % 8));
    return _bufferOf(out);
  
  }

  // RSA-PSS `saltLength` is a required `[EnforceRange] unsigned long`: a
  // missing, non-finite, negative or oversized value is a TypeError, and a
  // fraction truncates.
  function _saltLength(algorithm) {
    const value = algorithm?.saltLength;
    const length = Math.trunc(Number(value));
    if (value === undefined || !(length >= 0 && length <= 4294967295)) {
      throw new TypeError(
        "RsaPssParams saltLength must be an unsigned long, got " +
          String(value));
    }
    return length;
  }

  // Whether `value` is an ArrayBuffer or a view of one.
  function _isBufferSource(value) {
    if (_isView(value)) return true;
    try {
      _apply(_bufferLength, value, []);
      return true;
    } catch {
      return false;
    }
  }

  // The `iv` or `counter` member of the parameters of an AES mode, as bytes.
  // The messages are workerd's, which words the missing member of the
  // counter mode differently.
  function _aesBlock(algorithm, member) {
    const value = algorithm[member];
    if (value === undefined) {
      throw new TypeError(member === "counter"
        ? `Missing "counter" member in "algorithm".`
        : `Missing field "${member}" in "algorithm".`);
    }
    if (!_isBufferSource(value)) {
      throw new TypeError(
        `Incorrect type for the '${member}' field on 'EncryptAlgorithm': ` +
          "the provided value is not of type 'BufferSource'.");
    }
    return _toBuf(value);
  }

  const _DECRYPT_FAILED =
    "Decryption failed. This could be due to a ciphertext authentication " +
    "failure, bad padding, incorrect CryptoKey, or another algorithm-specific reason.";

  function _aes(name, algorithm, key, data, encrypting, usage) {
    const slots = _checkKeyUse(name, key, usage, _requestedName(algorithm));
    const input = _toBuf(data);
    let block;
    // For AES-GCM the number of bytes of the tag, for AES-CTR the number of
    // bits of the counter.
    let extra = 16;
    let additional = new _Bytes(0);
    if (name === "AES-CTR") {
      block = _aesBlock(algorithm, "counter");
      if (_lengthOf(block) !== 16) {
        throw _operationError(
          `Counter must have length of 16 bytes (provided ${_lengthOf(block)}).`);
      }
      const { length } = algorithm;
      if (length === undefined) {
        throw new TypeError(`Missing "length" member in "algorithm".`);
      }
      extra = Math.trunc(Number(length));
      if (!(extra >= 1 && extra <= 128)) {
        throw _operationError(`Invalid counter of ${extra} bits length provided.`);
      }
      // A counter of `extra` bits repeats after 2 ** extra blocks.
      if (extra < 128 && BigInt(Math.ceil(_lengthOf(input) / 16)) > (1n << BigInt(extra))) {
        throw _operationError("Counter block values will repeat.");
      }
    } else {
      block = _aesBlock(algorithm, "iv");
      if (name === "AES-CBC" && _lengthOf(block) !== 16) {
        throw _operationError(
          `AES-CBC IV must be 16 bytes long (provided ${_lengthOf(block)} bytes).`);
      }
    }
    if (name === "AES-GCM") {
      if (_lengthOf(block) === 0) {
        throw _operationError("AES-GCM IV must not be empty.");
      }
      const { tagLength: asked, additionalData } = algorithm;
      const tagLength = asked === undefined ? 128 : Math.trunc(Number(asked));
      if (!_AES_GCM_TAG_LENGTHS.has(tagLength)) {
        throw _operationError(`Invalid AES-GCM tag length ${tagLength}.`);
      }
      if (!encrypting && _lengthOf(input) * 8 < tagLength) {
        throw _operationError(
          `Ciphertext length of ${_lengthOf(input) * 8} bits must be greater ` +
            `than or equal to the size of the AES-GCM tag length of ${tagLength} bits.`);
      }
      extra = tagLength / 8;
      if (additionalData !== undefined) additional = _toBuf(additionalData);
    }
    const run = encrypting ? _aesEncrypt : _aesDecrypt;
    let out;
    try {
      out = run(name, slots.material.bytes, block, input, additional, extra);
    } catch (error) {
      if (encrypting) throw error;
      out = undefined;
    }
    if (!out) {
      if (!encrypting) {
        // The length of what a block-mode decryption would have produced.
        const sized = name === "AES-GCM" ? _lengthOf(input) - extra : _lengthOf(input);
        const expected = name === "AES-CBC" ? Math.max(sized - 16, 0) : sized;
        throw _operationError(
          `${_DECRYPT_FAILED} Input length was ${sized}, output length ` +
            `expected to be ${expected} for ${name}`);
      }
      throw _operationError(name + " encrypt failed");
    }
    return _bufferOf(_copyBytes(out));
  }

  // RFC 3394 key wrap. `wrapKey` and `unwrapKey` are the only operations
  // Web Crypto defines for AES-KW.
  function _aesKw(key, data, wrapping, requested) {
    const slots = _checkKeyUse(
      "AES-KW", key, wrapping ? "wrapKey" : "unwrapKey", requested);
    let out;
    try {
      out = (wrapping ? _aesEncrypt : _aesDecrypt)(
        "AES-KW", slots.material.bytes, new Uint8Array(),
        _toBuf(data), new Uint8Array(), 0);
    } catch (error) {
      throw _operationError(String(error?.message ?? error));
    }
    if (!out) throw _operationError("AES-KW unwrap failed");
    return _bufferOf(_copyBytes(out));
  }

  // A JSON Web Key is an object. The messages are workerd's.
  function _checkJwkData(data) {
    if (data === undefined || data === null) {
      throw new TypeError(
        "Cannot initialize JsonWebKey with " +
          "required members from an undefined or null value.");
    }
    if (typeof data !== "object" && typeof data !== "function") {
      throw new TypeError(
        "Failed to execute 'importKey' on 'SubtleCrypto': parameter 2 is not " +
          "of type 'BufferSource or JsonWebKey'.");
    }
  }

  // The `alg` of a JSON Web Key that holds an HMAC key, by hash.
  const _HMAC_JWK_ALG = {
    "SHA-1": "HS1", "SHA-256": "HS256", "SHA-384": "HS384", "SHA-512": "HS512",
  };
  const _AES_JWK_ALG = {
    "AES-GCM": "GCM", "AES-CBC": "CBC", "AES-CTR": "CTR", "AES-KW": "KW",
  };

  // base64url, which also takes the standard alphabet, ASCII whitespace, and
  // padding that fills the last group of four, as workerd does. The table and
  // the loop touch no function a script can replace.
  const _BASE64 = (() => {
    const table = new Int8Array(128).fill(-1);
    const alphabet =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    for (let i = 0; i < 64; i++) table[alphabet.charCodeAt(i)] = i;
    table["+".charCodeAt(0)] = 62;
    table["/".charCodeAt(0)] = 63;
    return table;
  })();
  const _charCodeAt = String.prototype.charCodeAt;
  const _defineProperty = Object.defineProperty;
  // A data property, made by definition: an assignment would run a setter that a
  // script put on `Object.prototype`.
  const _defineData = (object, name, value) =>
    _defineProperty(object, name, {
      value, writable: true, enumerable: true, configurable: true,
    });
  function _decodeJwkKey(text) {
    const blank = (code) =>
      code === 32 || code === 9 || code === 10 || code === 12 || code === 13;
    let count = 0;
    let padding = 0;
    for (let i = 0; i < text.length; i++) {
      const code = _apply(_charCodeAt, text, [i]);
      if (blank(code)) continue;
      if (code === 61) padding++;
      else if (padding > 0) return undefined;
      else count++;
    }
    if (count % 4 === 1 ||
        (padding > 0 && (padding > 2 || (count + padding) % 4 !== 0))) return undefined;
    const out = new _Bytes((count * 6) >> 3);
    let buffer = 0;
    let bits = 0;
    let at = 0;
    for (let i = 0; i < text.length; i++) {
      const code = _apply(_charCodeAt, text, [i]);
      if (code === 61 || blank(code)) continue;
      const value = code < 128 ? _BASE64[code] : -1;
      if (value < 0) return undefined;
      buffer = (buffer << 6) | value;
      bits += 6;
      if (bits >= 8) {
        bits -= 8;
        out[at++] = (buffer >> bits) & 255;
        buffer &= (1 << bits) - 1;
      }
    }
    return out;
  }
  function _encodeJwkKey(bytes) {
    const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let out = "";
    let buffer = 0;
    let bits = 0;
    const length = _lengthOf(bytes);
    for (let i = 0; i < length; i++) {
      buffer = (buffer << 8) | bytes[i];
      bits += 8;
      while (bits >= 6) {
        bits -= 6;
        out += alphabet[(buffer >> bits) & 63];
      }
      buffer &= (1 << bits) - 1;
    }
    if (bits > 0) out += alphabet[(buffer << (6 - bits)) & 63];
    return out;
  }

  // What an HMAC key says of its hash and its length. `length` is a number of
  // bits that is no more than the bits of the key, and less than them by at
  // most seven. `bytes` is the key's own copy.
  function _hmacKeyAlgorithm(askedHash, askedLength, bytes) {
    const raw = _lengthOf(bytes) * 8;
    const length = askedLength === undefined ? raw : Math.trunc(Number(askedLength));
    if (!(length > 0 && length <= raw && raw - length < 8)) {
      throw new DOMException(
        `Imported HMAC key length (${length}) must be a non-zero value up to 7 ` +
          "bits less than, and no greater than, the bit length of the raw key " +
          `data (${raw}).`,
        "DataError");
    }
    const hash = _hashName(askedHash);
    // workerd refuses SHA-224 and any other hash it has no digest for, after the
    // length.
    if (!_DIGEST_ALGS.has(hash)) {
      throw _notSupported("Unrecognized or unimplemented digest algorithm requested.");
    }
    // The bits of the last byte that `length` leaves out are zero in the key.
    if (length < raw) bytes[_lengthOf(bytes) - 1] &= 0xff << (raw - length);
    return { name: "HMAC", hash: { name: hash }, length };
  }
  // A number as an IDL `long`: not finite is 0, out of range is refused, and
  // a fraction is cut off.
  function _int32(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) return 0;
    if (number < -2147483648 || number > 2147483647) {
      throw new TypeError(
        "Value out of range. Must be between -2147483648 and 2147483647 " +
          "(inclusive).");
    }
    return Math.trunc(number);
  }
  function _requireHash(askedHash) {
    if (askedHash === undefined) {
      throw new TypeError('Missing field "hash" in "algorithm".');
    }
  }
  function _aesKeyLength(bytes) {
    const bits = _lengthOf(bytes) * 8;
    if (bits !== 128 && bits !== 192 && bits !== 256) {
      throw new DOMException(
        `Imported AES key length must be 128, 192, or 256 bits but provided ${bits}.`,
        "DataError");
    }
    return bits;
  }

  function _importRawSecret(name, algorithm, keyData, extractable, requested) {
    const raw = _copyBytes(_toBuf(keyData));
    const keyUsages = _checkedUsages(name, "secret", requested, "import");
    if (name === "HMAC") {
      // Each member is read once, whatever it holds.
      const { hash, length } = algorithm;
      _requireHash(hash);
      return _makeKey("secret", _hmacKeyAlgorithm(hash, length, raw), extractable,
        keyUsages, { bytes: raw });
    }
    return _makeKey("secret", { name, length: _aesKeyLength(raw) }, extractable,
      keyUsages, { bytes: raw });
  }

  // A JSON Web Key of type `oct`. The checks run in workerd's order, and each
  // has its message: `ext`, the usages asked for, `kty`, `k`, the length of the
  // key, `alg`, then the fields that name its use. An HMAC key looks at none of
  // `use` and `key_ops`.
  function _importJwkSecret(name, algorithm, jwk, extractable, requested) {
    const refuse = (message) => { throw new DOMException(message, "DataError"); };
    const { kty, k, alg, use, ext } = jwk;
    const keyOps = jwk.key_ops;
    if (keyOps !== undefined && !Array.isArray(keyOps)) {
      throw new TypeError(
        "Incorrect type for the 'key_ops' field on 'JsonWebKey': the provided " +
          "value is not of type 'Array'.");
    }
    if (ext !== undefined && !ext && extractable) {
      refuse(`JWK ext field for "${_requestedName(algorithm)}" is set to false ` +
        "but extractable is true");
    }
    const hmac = name === "HMAC";
    const keyUsages = _checkedUsages(name, "secret", requested, "import", true);
    const { hash: askedHash, length: askedLength } = hmac ? algorithm : {};
    if (hmac) _requireHash(askedHash);
    if (`${kty}` !== "oct") {
      refuse(hmac
        ? 'HMAC "jwk" key import requires a JSON Web Key with Key Type ' +
          `parameter ("kty") equal to "oct" (encountered "${kty}").`
        : 'Symmetric "jwk" key import requires a JSON Web Key with Key Type ' +
          `parameter "kty" equal to "oct" (encountered "${kty}").`);
    }
    const bytes = k === undefined ? undefined : _decodeJwkKey(`${k}`);
    if (bytes === undefined) {
      refuse(hmac
        ? 'HMAC "jwk" key import requires a base64Url encoding of the key'
        : 'Symmetric "jwk" key import requires a base64Url encoding of the key.');
    }
    const checkAlg = (expected, message) => {
      if (alg !== undefined && `${alg}` !== expected) refuse(message(expected));
    };
    let reported;
    if (hmac) {
      const hash = _hashName(askedHash);
      if (hash === "MD5" && alg !== undefined) {
        throw _notSupported(`Unrecognized or unimplemented hash algorithm requested${alg}`);
      }
      checkAlg(_HMAC_JWK_ALG[hash] ?? (hash === "SHA-224" ? "HS224" : undefined),
        (expected) => 'HMAC "jwk" key import specifies "alg" that is ' +
          `incompatible with the hash name (encountered "${alg}", expected "${expected}").`);
      reported = _hmacKeyAlgorithm(askedHash, askedLength, bytes);
    } else {
      const bits = _aesKeyLength(bytes);
      checkAlg(`A${bits}${_AES_JWK_ALG[name]}`,
        (expected) => 'Symmetric "jwk" key contains invalid "alg" value ' +
          `"${alg}", expected "${expected}".`);
      reported = { name, length: bits };
    }
    _requireUsage("secret", keyUsages);
    if (!hmac) {
      if (use !== undefined && `${use}` !== "enc") {
        refuse(`Symmetric "jwk" key must have a "use" of "enc", not "${use}".`);
      }
      if (keyOps !== undefined) {
        const listed = keyOps.map((op) => `${op}`);
        // The list is looked through in sorted order, as workerd does, which
        // decides which value a list that repeats several is reported by.
        const sorted = [...listed].sort();
        for (let i = 1; i < sorted.length; i++) {
          if (sorted[i] === sorted[i - 1]) {
            refuse('Symmetric "jwk" key contains duplicate value ' +
              `"${sorted[i]}", in "key_op".`);
          }
        }
        for (const usage of keyUsages) {
          if (!listed.includes(usage)) {
            refuse(`"jwk" key missing usage "${usage}", in "key_ops".`);
          }
        }
      }
    }
    return _makeKey("secret", reported, extractable, keyUsages, { bytes });
  }

  // The `alg` of the JSON Web Key of an RSA key, by algorithm and hash.
  const _RSA_JWK_ALG = {
    "RSASSA-PKCS1-v1_5": { "SHA-1": "RS1", "SHA-256": "RS256", "SHA-384": "RS384", "SHA-512": "RS512" },
    "RSA-PSS": { "SHA-1": "PS1", "SHA-256": "PS256", "SHA-384": "PS384", "SHA-512": "PS512" },
    "RSA-OAEP": {
      "SHA-1": "RSA-OAEP", "SHA-256": "RSA-OAEP-256",
      "SHA-384": "RSA-OAEP-384", "SHA-512": "RSA-OAEP-512",
    },
  };
  // The members of a JSON Web Key after `kty`, `key_ops`, `alg` and `ext`, in the
  // order workerd writes them.
  const _JWK_MEMBERS = {
    RSA: ["d", "n", "e", "p", "q", "dp", "dq", "qi"],
    EC: ["crv", "x", "y", "d"],
    OKP: ["crv", "x", "d"],
  };
  // The numbers of an RSA key are written in the fewest bytes.
  function _fewestBytes(text) {
    const bytes = _decodeJwkKey(text);
    if (bytes === undefined || _lengthOf(bytes) === 0 || bytes[0] !== 0) return text;
    let first = 0;
    while (first < _lengthOf(bytes) - 1 && bytes[first] === 0) first++;
    return _encodeJwkKey(new _Bytes(_bufferOf(bytes), first));
  }
  // The `jwk` form of an asymmetric key: workerd's fields in its order (`kty`,
  // `key_ops`, `alg`, `ext`, then the key's own). The key's usages are its
  // `key_ops`, and `alg` names the algorithm and the hash of an RSA key and
  // Ed25519. `node:crypto` shares the host's JWK and none of this.
  function _exportJwkAsymmetric(host, slots) {
    const algorithm = slots.algorithm;
    let alg;
    if (host.kty === "RSA") alg = _RSA_JWK_ALG[algorithm.name]?.[algorithm.hash?.name];
    else if (algorithm.name === "Ed25519") alg = "EdDSA";
    const out = {};
    const put = (name, value) => _defineData(out, name, value);
    put("kty", host.kty);
    put("key_ops", [...slots.usages]);
    if (alg !== undefined) put("alg", alg);
    put("ext", slots.extractable);
    for (const name of _JWK_MEMBERS[host.kty]) {
      if (host[name] === undefined) continue;
      put(name, host.kty === "RSA" ? _fewestBytes(host[name]) : host[name]);
    }
    return out;
  }

  // The `jwk` form of a secret key: workerd's fields in its order. The key's
  // usages are its `key_ops`, whatever list it was imported with.
  function _exportJwkSecret(slots) {
    const algorithm = slots.algorithm;
    const alg = algorithm.name === "HMAC"
      ? _HMAC_JWK_ALG[algorithm.hash.name]
      : `A${algorithm.length}${_AES_JWK_ALG[algorithm.name]}`;
    if (alg === undefined) {
      throw _notSupported(
        `Unimplemented JWK key export format for key algorithm "${algorithm.hash.name}".`);
    }
    return {
      kty: "oct",
      key_ops: [...slots.usages],
      alg,
      ext: slots.extractable,
      k: _encodeJwkKey(slots.material.bytes),
    };
  }

  // The members of a JSON Web Key an asymmetric import reads, each read once and
  // made text, as Web IDL makes a `DOMString` of it; `key_ops` is a list of
  // text. The object has no prototype.
  const _JWK_TEXT = ["kty", "crv", "alg", "use", "x", "y", "d", "n", "e", "p", "q", "dp", "dq", "qi"];
  const _JWK_NUMBERS = ["x", "y", "d", "n", "e", "p", "q", "dp", "dq", "qi"];
  function _snapshotJwk(source) {
    const out = _setPrototypeOf({}, null);
    for (const member of _JWK_TEXT) {
      const value = source[member];
      if (value === undefined) continue;
      const text = `${value}`;
      // The numbers of a key are read as workerd reads them (the standard
      // alphabet, whitespace, and bits that do not matter at the end), and
      // handed to the host in the one spelling it takes.
      const bytes = _JWK_NUMBERS.includes(member) ? _decodeJwkKey(text) : undefined;
      out[member] = bytes === undefined ? text : _encodeJwkKey(bytes);
    }
    const ops = source.key_ops;
    if (ops !== undefined) {
      if (!Array.isArray(ops)) {
        throw new TypeError(
          "Incorrect type for the 'key_ops' field on 'JsonWebKey': the provided " +
            "value is not of type 'Array'.");
      }
      out.key_ops = ops.map((op) => `${op}`);
    }
    const other = source.oth;
    if (other !== undefined) {
      if (!Array.isArray(other)) {
        throw new TypeError(
          "Incorrect type for the 'oth' field on 'JsonWebKey': the provided " +
            "value is not of type 'Array'.");
      }
      out.oth = true;
    }
    const ext = source.ext;
    if (ext !== undefined) out.ext = Boolean(ext);
    return out;
  }

  const _RSA_ALG_HASH = {
    RS1: "SHA-1", RS256: "SHA-256", RS384: "SHA-384", RS512: "SHA-512",
    PS1: "SHA-1", PS256: "SHA-256", PS384: "SHA-384", PS512: "SHA-512",
    "RSA-OAEP": "SHA-1", "RSA-OAEP-256": "SHA-256",
    "RSA-OAEP-384": "SHA-384", "RSA-OAEP-512": "SHA-512",
  };
  const _EC_ALG_CURVE = { ES256: "P-256", ES384: "P-384", ES512: "P-521" };
  const _RSA_HASHES = ["SHA-1", "SHA-256", "SHA-384", "SHA-512"];

  // The hash of an RSA key: named, and one workerd has.
  function _rsaHashOf(algorithm) {
    const asked = algorithm.hash;
    if (asked === undefined) {
      throw new TypeError('Missing field "hash" in "algorithm".');
    }
    const hash = _hashName(asked);
    if (!_RSA_HASHES.includes(hash)) {
      throw _notSupported("Unrecognized or unimplemented digest algorithm requested.");
    }
    return hash;
  }

  // The `key_ops` and `use` of a JSON Web Key against the usages asked for, in
  // workerd's order and with its messages.
  function _checkJwkUses(name, data, usages) {
    const ops = data.key_ops;
    const use = data.use;
    const wanted = _JWK_ENC.has(name) ? "enc" : "sig";
    if (usages.length > 0 && use !== undefined && use !== wanted) {
      throw new DOMException(
        'Asymmetric "jwk" key import with usages requires a JSON Web Key with ' +
          `Public Key Use parameter "use" ("${use}") equal to "sig".`,
        "DataError");
    }
    if (ops === undefined) return;
    const sorted = [...ops].sort();
    for (let i = 1; i < sorted.length; i++) {
      if (sorted[i] === sorted[i - 1]) {
        throw new DOMException(
          'A JSON Web Key\'s Key Operations parameter ("key_ops") must not ' +
            "contain duplicates.",
          "DataError");
      }
    }
    if (use !== undefined) {
      if (use !== wanted) {
        throw new DOMException(
          'Asymmetric "jwk" import requires a JSON Web Key with Public Key Use ' +
            `"use" ("${use}") equal to "${wanted}".`,
          "DataError");
      }
      const reported = _ASYM_NAMES[name];
      const fitting = name === "RSA-OAEP" ? ["encrypt", "wrapKey"]
        : (name === "ECDH" || name === "X25519") ? [] : ["sign", "verify"];
      for (const op of ops) {
        if (fitting.length === 0) {
          throw new DOMException(
            "A JSON Web Key should have either a Public Key Use parameter " +
              '("use") or a Key Operations parameter ("key_ops"); otherwise, the ' +
              `parameters must be consistent with each other. For public ${reported} ` +
              'keys, there are no valid usages,so keys with a non-empty "key_ops" ' +
              "parameter are not allowed.",
            "DataError");
        }
        if (!fitting.includes(op)) {
          throw new DOMException(
            "A JSON Web Key should have either a Public Key Use parameter " +
              '("use") or a Key Operations parameter ("key_ops"); otherwise, the ' +
              "parameters must be consistent with each other. A Public Key Use " +
              `for ${reported} would allow a Key Operations array with only ` +
              `"${fitting[0]}" and/or "${fitting[1]}" values (not "${op}").`,
            "DataError");
        }
      }
    }
    for (const usage of usages) {
      if (!ops.includes(usage)) {
        throw new DOMException(
          "All specified key usages must be present in the JSON Web Key's Key " +
            'Operations parameter ("key_ops").',
          "DataError");
      }
    }
  }

  // The kind and the curve of the key a JSON Web Key must describe, checked in
  // workerd's order: `kty`, then the curve or hash, then `alg`.
  function _checkJwkFamily(name, algorithm, data, ecCurve, rsaHash) {
    const refuse = (message) => { throw new DOMException(message, "DataError"); };
    const alg = data.alg;
    if (name === "ECDSA" || name === "ECDH") {
      if (data.kty !== "EC") {
        refuse('Elliptic curve "jwk" key import requires a JSON Web Key with Key ' +
          `Type parameter "kty" ("${data.kty}") equal to "EC".`);
      }
      if (name === "ECDSA" && alg !== undefined) {
        const curve = _EC_ALG_CURVE[alg];
        if (curve === undefined) {
          throw _notSupported(
            `Unrecognized or unimplemented algorithm "${alg}" listed in JSON Web ` +
              "Key Algorithm parameter.");
        }
        if (curve !== ecCurve) {
          refuse(`JSON Web Key Algorithm parameter "alg" ("${alg}") does not ` +
            "match requested curve.");
        }
      }
    } else if (name === "X25519" || _ED25519_ALGS.has(name)) {
      const curveName = name === "X25519" ? "X25519" : "Ed25519";
      if (data.kty !== "OKP") {
        refuse(`${curveName} "jwk" key imports requires a JSON Web Key with Key ` +
          `Type parameter "kty" ("${data.kty}") equal to "OKP".`);
      }
      if (data.crv === undefined) refuse(`Missing field "crv" for ${curveName} key.`);
      if (data.crv !== curveName) {
        refuse(`Only ${curveName} is supported but "${data.crv}" was requested.`);
      }
      if (name !== "X25519" && alg !== undefined && alg !== "Ed25519" && alg !== "EdDSA") {
        refuse(`JSON Web Key Algorithm parameter "alg" ("${alg}") does not match ` +
          "requested Ed25519 curve.");
      }
    } else {
      if (data.kty !== "RSA") {
        refuse('RSASSA-PKCS1-v1_5 "jwk" key import requires a JSON Web Key with ' +
          `Key Type parameter "kty" ("${data.kty}") equal to "RSA".`);
      }
      if (alg !== undefined) {
        const hash = _RSA_ALG_HASH[alg];
        if (hash === undefined) {
          throw _notSupported(
            `Unrecognized or unimplemented algorithm "${alg}" listed in JSON Web ` +
              "Key Algorithm parameter.");
        }
        if (hash !== rsaHash) {
          refuse(`JSON Web Key Algorithm parameter "alg" ("${alg}") does not match ` +
            `requested hash algorithm "${alg}".`);
        }
      }
    }
  }

  // What the host says of a key it could not import, as workerd says it.
  function _asymmetricFailure(error, format, name, data, ecCurve) {
    let message = String(error?.message ?? error).replace(/^crypto: /, "");
    let errorName = "DataError";
    const isRsa = name === "RSASSA-PKCS1-V1_5" || name === "RSA-PSS" || name === "RSA-OAEP";
    if (isRsa && (message.startsWith(
        "The modulus length must be a multiple of 8 and between 256 and 16k, but ") ||
        message.startsWith("Imported RSA key has invalid publicExponent ") ||
        message === 'The "publicExponent" must be either 3 or 65537, but got a number ' +
          "larger than 2^32.")) {
      errorName = "OperationError";
    }
    const length = (member) => {
      const bytes = _decodeJwkKey(data?.[member] ?? "");
      return bytes === undefined ? "?" : _lengthOf(bytes);
    };
    if (format === "jwk") {
      if (name === "ECDSA" || name === "ECDH") {
        if (message.includes("JWK public point")) {
          const field = ecCurve === "P-384" ? 48 : ecCurve === "P-521" ? 66 : 32;
          let tooLarge = false;
          for (const member of ["x", "y"]) {
            const bytes = _decodeJwkKey(data?.[member] ?? "");
            if (bytes === undefined) continue;
            let first = 0;
            while (first < _lengthOf(bytes) && bytes[first] === 0) first++;
            if (_lengthOf(bytes) - first > field) tooLarge = true;
          }
          message = tooLarge
            ? 'Invalid EC key; public key coordinates "x" and "y" are invalid.'
            : 'Invalid EC key; public key coordinates "x" and "y" are invalid: ' +
              "Point is not on curve..";
        } else if (message.includes("JWK private scalar")) {
          message = 'Invalid EC key; private key component "d" is invalid.';
        } else if (message.includes("inconsistent with its public point")) {
          message = "Invalid EC key in JSON Web Key.";
        } else if (message.includes("missing x") || message.includes("invalid JWK x")) {
          message = 'Invalid EC key in JSON Web Key; missing "x".';
        } else if (message.includes("missing y") || message.includes("invalid JWK y")) {
          message = 'Invalid EC key in JSON Web Key; missing "y".';
        } else if (message.includes("missing d") || message.includes("invalid JWK d")) {
          message = "Invalid EC key in JSON Web Key; missing or invalid private key " +
            'component ("d").';
        }
      } else if (isRsa) {
        const labels = {
          n: "missing or invalid Modulus", e: "missing or invalid Exponent",
          d: "missing or invalid Private Exponent", p: "invalid First Prime Factor",
          q: "invalid Second Prime Factor", dp: "invalid First Factor CRT Exponent",
          dq: "invalid Second Factor CRT Exponent", qi: "invalid First CRT Coefficient",
        };
        for (const member of Object.keys(labels)) {
          if (message === `invalid RSA JWK ${member}` ||
              (message === `RSA JWK missing ${member} parameter` && "nde".includes(member))) {
            message = `Invalid RSA key in JSON Web Key; ${labels[member]} parameter ("${member}").`;
          }
        }
      } else {
        const curveName = name === "X25519" ? "X25519" : "Ed25519";
        if (message.includes("public key must be 32 bytes")) {
          message = `Invalid length ${length("x")} for public key`;
        } else if (message.includes("private key must be 32 bytes")) {
          message = `Invalid length ${length("d")} for private key`;
        } else if (message.includes("invalid Ed25519 JWK public key")) {
          message = "Invalid Ed25519 public key";
        } else if (/missing x parameter|invalid JWK x/.test(message)) {
          message = `Invalid ${curveName} key in JSON WebKey; missing or invalid ` +
            'public key component ("x").';
        } else if (/missing d parameter|invalid JWK d/.test(message)) {
          message = `Invalid ${curveName} key in JSON Web Key; missing or invalid ` +
            'private key component ("d").';
        }
      }
    } else if (message.includes("Failed to parse")) {
      message = format === "spki" ? "Invalid SPKI input." : "Invalid PKCS8 input.";
    }
    return new DOMException(message, errorName);
  }

  // The kind of key a DER document held, against the algorithm it is imported
  // for. An EC key is also held to the curve that was named. workerd takes an
  // Ed25519 or X25519 name for any key and fails when the key is used; celld
  // refuses it at import.
  function _checkKeyFamily(name, imported, ecCurve) {
    const refuse = (message) => { throw new DOMException(message, "DataError"); };
    const kind = imported.keyType;
    if (name === "RSASSA-PKCS1-V1_5" || name === "RSA-PSS" || name === "RSA-OAEP") {
      if (kind !== "rsa") refuse("Input was not an RSA key.");
    } else if (name === "ECDSA" || name === "ECDH") {
      if (kind !== "ec") {
        refuse(name === "ECDSA"
          ? "Input was not an EC key."
          : "Input was not an EC public key nor a DH key.");
      }
      if (_canonicalEcCurve(imported.details.namedCurve) !== ecCurve) {
        refuse(`"algorithm.namedCurve" "${ecCurve}"${name === "ECDH" ? "," : ""} ` +
          "does not match the curve specified by the input key data.");
      }
    } else if (name === "X25519") {
      if (kind !== "x25519") refuse("Input was not an X25519 key.");
    } else if (kind !== "ed25519") {
      refuse("Input was not an Ed25519 key.");
    }
  }

  // `spki`, `pkcs8` and `jwk` import of an asymmetric key. A JSON Web Key is
  // checked here, in workerd's order, before the host reads it: `ext`, the curve
  // or hash asked for, the usages that are valid, a key of many primes, `use`,
  // `key_ops`, then `kty`, the curve and `alg`. The usages asked for are
  // checked after a DER key parses.
  function _importAsymmetric(format, keyData, algorithm, name, extractable, requested) {
    const jwk = format === "jwk";
    const data = jwk ? _snapshotJwk(keyData) : undefined;
    if (jwk && data.ext === false && extractable) {
      throw new DOMException(
        `JWK ext field for "${_requestedName(algorithm)}" is set to false but ` +
          "extractable is true", "DataError");
    }
    let ecCurve;
    if (name === "ECDSA" || name === "ECDH") {
      if (algorithm.namedCurve === undefined) {
        throw new TypeError('Missing field "namedCurve" in "algorithm".');
      }
      ecCurve = _canonicalEcCurve(algorithm.namedCurve);
      if (ecCurve === undefined) {
        throw _notSupported(
          `Unrecognized or unimplemented EC curve "${algorithm.namedCurve}" requested.`);
      }
    }
    const isRsa = name === "RSASSA-PKCS1-V1_5" || name === "RSA-PSS" || name === "RSA-OAEP";
    const rsaHash = isRsa ? _rsaHashOf(algorithm) : undefined;
    const visibility = format === "pkcs8" || (jwk && data.d !== undefined)
      ? "private" : "public";
    let keyUsages;
    if (jwk) {
      keyUsages = _checkedUsages(name, visibility, requested, "import", true);
      if (visibility === "private" && data.oth !== undefined) {
        throw _notSupported("Multi-prime private keys not supported.");
      }
      _checkJwkUses(name, data, keyUsages);
      _checkJwkFamily(name, algorithm, data, ecCurve, rsaHash);
    }
    let imported;
    try {
      let key;
      if (jwk) {
        key = _setPrototypeOf({}, null);
        for (const member of _JWK_TEXT) if (data[member] !== undefined) key[member] = data[member];
        if (name === "ECDSA" || name === "ECDH") key.crv = ecCurve;
      } else {
        key = _keyList(_toBuf(keyData));
      }
      imported = _extra("asym-key-import", {
        key,
        format: jwk ? "jwk" : "der",
        type: jwk ? null : format,
        visibility,
        passphrase: null,
        webcrypto: { strict: __celld.__cell.compat.strictCrypto },
      });
    } catch (error) {
      throw _asymmetricFailure(error, format, name, data, ecCurve);
    }
    if (!jwk) _checkKeyFamily(name, imported, ecCurve);
    keyUsages ??= _checkedUsages(name, visibility, requested, "import", true);
    _requireUsage(visibility, keyUsages);
    return _makeKey(
      visibility,
      _keyAlgorithm(name, algorithm, imported.keyType, imported.details),
      extractable,
      keyUsages,
      {
        bytes: _keyBytes(imported.der),
        keyType: imported.keyType,
        details: imported.details,
      },
    );
  }

  function _importKey(format, keyData, algorithm, extractable, usages) {
    if (format === "jwk") _checkJwkData(keyData);
    const name = _algorithmName(algorithm);
    const requested = _requestedUsages(usages);
    if (_KEY_USAGES[name] === undefined) {
      if (format === "jwk" && keyData.ext !== undefined && !keyData.ext && extractable) {
        throw new DOMException(
          `JWK ext field for "${_requestedName(algorithm)}" is set to false ` +
            "but extractable is true", "DataError");
      }
      throw _notSupported(
        `Unrecognized key import algorithm "${_requestedName(algorithm)}" requested.`);
    }
    if ((name === "HKDF" || name === "PBKDF2") && format !== "raw") {
      throw _notSupported(
        `${name} key must be imported in "raw" format (requested "${format}")` +
          (name === "PBKDF2" ? "." : ""));
    }
    if (_SECRET_KEY_ALGS.has(name) && format !== "raw" && format !== "jwk") {
      throw _notSupported(`Unrecognized key import format "${format}".`);
    }
    if (format === "raw" && (name === "HKDF" || name === "PBKDF2")) {
      // The spec makes KDF secrets non-extractable, so the password
      // material cannot come back out through exportKey.
      if (extractable) {
        throw new DOMException(
          name + " keys must not be extractable", "SyntaxError");
      }
      return _makeKey(
        "secret", { name }, false,
        _checkedUsages(name, "secret", requested, "import"),
        { bytes: _copyBytes(_toBuf(keyData)) },
      );
    }
    if ((format === "raw" || format === "jwk") && _SECRET_KEY_ALGS.has(name)) {
      return format === "raw"
        ? _importRawSecret(name, algorithm, keyData, extractable, requested)
        : _importJwkSecret(name, algorithm, keyData, extractable, requested);
    }
    // A Secure Curves public key has a `raw` form: the 32-byte point on
    // its own. An EC public key's is the uncompressed point
    // `0x04 || X || Y`. Either is checked before the asymmetric block
    // below, because that block reads `raw` bytes as a DER document and
    // can only report a parse failure for them. The host reads the point;
    // the curve cannot be told from the bytes, so it goes in `type`.
    const ec = name === "ECDSA" || name === "ECDH";
    if (format === "raw" && (ec || _OKP_CURVES[name] !== undefined)) {
      let curve = _OKP_CURVES[name];
      const keyUsages = _checkedUsages(name, "public", requested, "import");
      if (ec) {
        curve = _canonicalEcCurve(algorithm?.namedCurve);
        if (curve === undefined) {
          throw _notSupported(
            "unsupported EC namedCurve: " + String(algorithm?.namedCurve));
        }
      }
      let imported;
      try {
        imported = _extra("asym-key-import", {
          key: Array.from(_toBuf(keyData)),
          format: "raw",
          type: curve,
          visibility: "public",
          passphrase: null,
        });
      } catch (error) {
        throw _fromHost(error);
      }
      return _makeKey(
        "public",
        _keyAlgorithm(name, algorithm, imported.keyType, imported.details),
        extractable,
        keyUsages,
        {
          bytes: _keyBytes(imported.der),
          keyType: imported.keyType,
          details: imported.details,
        },
      );
    }
    if ((format === "spki" || format === "pkcs8" || format === "jwk") &&
        _ASYM_ALGS.has(name)) {
      return _importAsymmetric(format, keyData, algorithm, name, extractable, requested);
    }
    throw _notSupported("unsupported key import");
  }

  class SubtleCrypto {
    get [Symbol.toStringTag]() { return "SubtleCrypto"; }

    async digest(algorithm, data) {
      const name = _algorithmName(algorithm);
      if (!_DIGEST_ALGS.has(name)) {
        throw _notSupported("unsupported digest algorithm: " + name);
      }
      const out = _digest(name, _toBuf(data));
      return out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength);
    }

    async importKey(format, keyData, algorithm, extractable, usages) {
      return _importKey(format, keyData, algorithm, extractable, usages);
    }

    async exportKey(format, key) {
      _requireKey("exportKey", 2, key);
      const slots = _peekKey(key);
      // Extractability is checked before the format is considered.
      if (!slots.extractable) {
        throw new DOMException(
          `Attempt to export non-extractable ${slots.algorithm.name} key.`,
          "InvalidAccessError");
      }
      // Only a public EC or Secure Curves key has a `raw` form.
      if (format === "raw" && slots?.type === "private" &&
          slots.material?.keyType !== undefined &&
          slots.material.keyType !== "rsa") {
        throw new DOMException(
          "a private key has no raw form", "InvalidAccessError");
      }
      // The `raw` form of a Secure Curves public key is its 32-byte point,
      // and an EC public key's is its uncompressed point. The branch below
      // answers every `raw` request from the stored bytes, which for an
      // asymmetric key are its SPKI document -- so without this arm an X25519
      // peer key exports as 44 bytes that no counterpart can read, and
      // nothing reports an error.
      if (format === "raw" && slots?.type === "public" &&
          ["ed25519", "x25519", "ec"].includes(slots.material?.keyType)) {
        if (!slots.extractable) {
          throw new DOMException(
            `Attempt to export non-extractable ${slots.algorithm.name} key.`,
            "InvalidAccessError");
        }
        return Uint8Array.from(_extra("asym-key-raw-public", {
          der: Array.from(slots.material.bytes),
        }).bytes).buffer;
      }
      // Only a secret key's stored bytes are its `raw` form. An asymmetric
      // key's are a DER document, and an RSA key has no `raw` form at all.
      if (format === "raw" && slots?.material?.bytes &&
          slots.material.keyType === undefined) {
        if (!slots.extractable) {
          throw new DOMException(
            `Attempt to export non-extractable ${slots.algorithm.name} key.`,
            "InvalidAccessError");
        }
        const raw = slots.material.bytes;
        return raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength);
      }
      if (format === "jwk" && slots?.type === "secret" &&
          slots.material?.bytes !== undefined &&
          slots.material.keyType === undefined &&
          _SECRET_KEY_ALGS.has(slots.algorithm.name)) {
        return _exportJwkSecret(slots);
      }
      if (format === "jwk" && slots?.material?.jwk) {
        if (!slots.extractable) {
          throw new DOMException(
            `Attempt to export non-extractable ${slots.algorithm.name} key.`,
            "InvalidAccessError");
        }
        return structuredClone(slots.material.jwk);
      }
      // Asymmetric keys export from their normalized DER: spki and pkcs8 as
      // they are stored, jwk through the host.
      const material = slots?.material;
      if (material?.keyType !== undefined) {
        if (!slots.extractable) {
          throw new DOMException(
            `Attempt to export non-extractable ${slots.algorithm.name} key.`,
            "InvalidAccessError");
        }
        const visibility = slots.type;
        if (format === "jwk") {
          const jwk = _extra("asym-key-export", {
            der: Array.from(material.bytes),
            visibility,
          }).jwk;
          return _exportJwkAsymmetric(jwk, slots);
        }
        if ((format === "spki" && visibility === "public") ||
            (format === "pkcs8" && visibility === "private")) {
          const der = material.bytes;
          return der.buffer.slice(der.byteOffset, der.byteOffset + der.byteLength);
        }
      }
      throw _notSupported("unsupported key export");
    }

    // Cloudflare's extension, not Web Crypto: a constant-time compare for
    // signatures and MACs, where `===` on a decoded string leaks by timing.
    // Equal lengths are required, so this cannot be used to probe length.
    timingSafeEqual(a, b) {
      const left = _toBuf(a), right = _toBuf(b);
      if (left.byteLength !== right.byteLength) {
        throw new TypeError(
          "Input buffers must have the same byte length");
      }
      return $$timingSafeEqual(left, right);
    }

    // ECDH. `length` may be null or undefined, a recent spec change: the
    // shared secret is the curve's field size, so there is a right answer
    // without being told one. A shorter length truncates, as the spec says.
    // HKDF and PBKDF2 have no natural output size, so for them a missing
    // or unaligned length is the OperationError the spec names.
    async deriveBits(algorithm, baseKey, length) {
      return _derive(algorithm, baseKey, length, "deriveBits");
    }

    async deriveKey(algorithm, baseKey, derived, extractable, usages) {
      const name = _algorithmName(derived);
      // An HMAC key with no stated length defaults to its hash's block
      // size, which is what the spec's getKeyLength returns.
      let length;
      if (_AES_KEY_BYTES[name] !== undefined) {
        // An AES key has no default size: the length is asked for, and it is
        // one of the three.
        const asked = derived.length;
        if (asked === undefined) {
          throw new TypeError('Missing field "length" in "derivedKeyParams".');
        }
        length = Math.trunc(Number(asked));
        if (length !== 128 && length !== 192 && length !== 256) {
          throw _operationError(
            "Derived AES key must be 128, 192, or 256 bits in length but " +
              `provided ${length}.`);
        }
      } else {
        if (name === "HMAC" && derived.length !== undefined && _int32(derived.length) <= 0) {
          throw new TypeError("HMAC key length must be a non-zero unsigned long integer.");
        }
        length = derived?.length ??
          (name === "HMAC"
            ? ({ "SHA-384": 1024, "SHA-512": 1024 }[
              _hashName(derived?.hash)] ?? 512)
            : null);
      }
      // Not awaited: `await` asks the bytes for a `then`.
      const bits = _derive(algorithm, baseKey, length, "deriveKey");
      return _importKey("raw", bits, derived, extractable, usages);
    }

    async generateKey(algorithm, extractable, usages) {
      const name = _algorithmName(algorithm);
      const requested = _requestedUsages(usages);
      if (_SECRET_KEY_ALGS.has(name)) {
        const keyUsages = _checkedUsages(name, "secret", requested, "generate");
        let byteLength;
        if (name === "HMAC") {
          if (algorithm.hash === undefined) {
            throw new TypeError('Missing field "hash" in "algorithm".');
          }
          const hash = _hashName(algorithm.hash);
          if (!_DIGEST_ALGS.has(hash)) {
            throw _notSupported("Unrecognized or unimplemented digest algorithm requested.");
          }
          // The length is the block size of the hash unless it is asked for, in
          // bits, and the bits of the last byte it leaves out are zero.
          const { length } = algorithm;
          let bits = hash === "SHA-384" || hash === "SHA-512" ? 1024 : 512;
          if (length !== undefined) {
            bits = _int32(length);
            if (bits <= 0) {
              throw _operationError(
                "HMAC key length must be a non-zero unsigned long integer " +
                  `(requested ${bits}).`);
            }
          }
          const raw = new _Bytes(Math.ceil(bits / 8));
          _randomValues(raw);
          if (bits % 8 !== 0) raw[_lengthOf(raw) - 1] &= 0xff << (8 - (bits % 8));
          return _makeKey(
            "secret",
            { name, hash: { name: hash }, length: bits },
            extractable,
            keyUsages,
            { bytes: raw },
          );
        }
        if (name === "AES-KW") {
          byteLength = _kwLength(algorithm?.length) / 8;
        } else {
          if (algorithm?.length === undefined) {
            throw new TypeError('Missing field "length" in "algorithm".');
          }
          byteLength = Number(algorithm.length) / 8;
        }
        if (!_AES_KEY_BYTES[name].includes(byteLength)) {
          throw _operationError(
            "Generated AES key length must be 128, 192, or 256 bits but " +
              `requested ${Number(algorithm.length)}.`);
        }
        const raw = new _Bytes(byteLength);
        _randomValues(raw);
        return _makeKey(
          "secret",
          { name, length: _lengthOf(raw) * 8 },
          extractable,
          keyUsages,
          { bytes: raw },
        );
      }
      // Asymmetric signing keys. `NODE-ED25519` is Cloudflare's pre-standard
      // spelling of Ed25519 and stays as the reported algorithm name, because
      // the caller matched on what it asked for.
      const ASYM_GENERATE = {
        "RSASSA-PKCS1-V1_5": "rsa",
        "RSA-OAEP": "rsa",
        "RSA-PSS": "rsa",
        "ED25519": "ed25519",
        "NODE-ED25519": "ed25519",
        "X25519": "x25519",
        "ECDSA": "ec",
        "ECDH": "ec",
      };
      const kind = ASYM_GENERATE[name];
      if (kind !== undefined) {
        const { publicUsages, privateUsages } = _generatedPairUsages(name, requested);
        const options = { type: kind };
        if (kind === "rsa") {
          // Only 3 and 65537 are legal exponents, and celld generates with
          // 65537. Rejecting the rest here is what stops a pathological
          // exponent reaching the prime search at all.
          const raw = algorithm?.publicExponent;
          const bytes = raw ? Array.from(_toBuf(raw)) : [1, 0, 1];
          let exponent = 0;
          for (const byte of bytes) exponent = exponent * 256 + byte;
          if (exponent !== 3 && exponent !== 65537) {
            throw new DOMException(
              `The "publicExponent" must be either 3 or 65537, but got ` +
                `${exponent}.`,
              "OperationError",
            );
          }
          if (exponent !== 65537) {
            throw _notSupported("publicExponent 3 is not implemented");
          }
          const asked = algorithm?.modulusLength;
          if (asked === undefined) {
            throw new TypeError('Missing field "modulusLength" in "algorithm".');
          }
          const bits = _int32(asked);
          // workerd's words for a size that is not one, and for one it cannot make:
          // a multiple of 64 under 1024 bits and of 128 from there. celld makes no
          // key under 1024 bits.
          if (bits <= 0) {
            throw _operationError(
              `modulusLength must be greater than zero (requested ${bits}).`);
          }
          if (bits % 8 !== 0 || bits < 256 || bits > 16384) {
            throw _operationError(
              "The modulus length must be a multiple of 8 and between 256 and " +
                `16k, but ${bits} was requested.`);
          }
          if (bits < 512) throw _operationError("RSA key size is too small.");
          if (bits % (bits >= 1024 ? 128 : 64) !== 0) {
            throw _operationError(
              "Can't generate key: RSA key size is required to be a multiple of 128");
          }
          if (bits < 1024) {
            throw _operationError(
              "RSA keys under 1024 bits are not generated: modulusLength must be " +
                "1024 or more.");
          }
          options.modulusLength = bits;
          const hash = _hashName(algorithm?.hash);
          if (name === "RSA-OAEP" && !_RSA_OAEP_HASHES.has(hash)) {
            throw _notSupported("unsupported RSA-OAEP hash: " + hash);
          }
        }
        if (kind === "ec") {
          const curve = _canonicalEcCurve(algorithm?.namedCurve);
          if (curve === undefined)
            throw _notSupported("unsupported curve: " + algorithm?.namedCurve);
          options.namedCurve = curve;
        }
        const pair = _extra("asym-key-generate", options);
        // A dictionary per half, not one shared between them. The reported
        // hash is what sign() then hashes with, so a caller that mutates
        // `publicKey.algorithm.hash.name` on a shared object would change
        // what the private key signs.
        const half = (der, type, keyUsages) =>
          _makeKey(type,
            _keyAlgorithm(name, algorithm, pair.keyType, pair.details),
            type === "public" ? true : extractable,
            keyUsages, {
              bytes: _keyBytes(der),
              keyType: pair.keyType,
              details: pair.details,
            });
        return {
          publicKey: half(pair.publicDer, "public", publicUsages),
          privateKey: half(pair.privateDer, "private", privateUsages),
        };
      }
      throw _notSupported("unsupported key algorithm: " + name);
    }

    async sign(algorithm, key, data) {
      _requireKey("sign", 2, key);
      const name = _algorithmName(algorithm || _peekKey(key)?.algorithm);
      const slots = _checkKeyUse(
        name, key, "sign", algorithm ? _requestedName(algorithm) : name);
      const bytes = _toBuf(data);
      if (name === "HMAC") {
        const hash = _hashName(slots.algorithm?.hash);
        const sig = _hmacSign(hash, slots.material.bytes, bytes);
        if (!sig) throw _operationError("HMAC sign failed");
        return sig.buffer.slice(sig.byteOffset, sig.byteOffset + sig.byteLength);
      }
      const operation = _ED25519_ALGS.has(name)
        ? "ed25519-sign"
        : name === "ECDSA"
          ? "ecdsa-sign"
          : name === "RSASSA-PKCS1-V1_5"
            ? "rsa-pkcs1-sign"
            : name === "RSA-PSS"
              ? "rsa-pss-sign"
              : null;
      if (!operation) throw _notSupported("unsupported sign algorithm: " + name);
      if (name === "ECDSA" && algorithm?.hash == null) {
        throw new TypeError("EcdsaParams requires a hash");
      }
      const saltLength = name === "RSA-PSS" ? _saltLength(algorithm) : null;
      let result;
      try {
        result = _extra(operation, {
          key: _keyList(slots.material.bytes),
          data: Array.from(bytes),
          // ECDSA carries its hash on the call, RSA on the key; Ed25519
          // ignores the field.
          hash: _hashName(name === "ECDSA" ? algorithm?.hash : slots.algorithm?.hash),
          saltLength,
        });
      } catch (error) {
        throw _fromHost(error);
      }
      return _bufferOf(_keyBytes(result.bytes));
    }

    async verify(algorithm, key, signature, data) {
      _requireKey("verify", 2, key);
      const name = _algorithmName(algorithm || _peekKey(key)?.algorithm);
      const slots = _checkKeyUse(
        name, key, "verify", algorithm ? _requestedName(algorithm) : name);
      if (name === "HMAC") {
        return _hmacVerify(
          _hashName(slots.algorithm?.hash),
          slots.material.bytes,
          _toBuf(signature),
          _toBuf(data),
        );
      }
      // Ed25519 signs through `ed25519-sign` above, so a key pair that can
      // be generated and signed with had no way to check its own signature
      // until this arm existed (denoland/celld#221). The host op is the one
      // node:crypto's `verify()` already calls.
      const operation = _ED25519_ALGS.has(name)
        ? "ed25519-verify"
        : name === "ECDSA"
        ? "ecdsa-verify"
        : name === "RSASSA-PKCS1-V1_5"
        ? "rsa-pkcs1-verify"
        : name === "RSA-PSS"
        ? "rsa-pss-verify"
        : null;
      if (!operation) {
        throw _notSupported("unsupported verify algorithm: " + name);
      }
      const material = slots.material?.bytes;
      if (!material) throw _notSupported("verify needs an spki public key");
      if (name === "ECDSA" && algorithm?.hash == null) {
        throw new TypeError("EcdsaParams requires a hash");
      }
      return _extra(operation, {
        key: Array.from(material),
        data: Array.from(_toBuf(data)),
        signature: Array.from(_toBuf(signature)),
        // RSA-PSS checks the salt length it is given.
        saltLength: name === "RSA-PSS" ? _saltLength(algorithm) : null,
        // ECDSA carries its hash on the call, RSASSA on the key.
        hash: _hashName(
          name === "ECDSA" ? algorithm?.hash : slots.algorithm?.hash,
        ),
      }).ok;
    }

    async encrypt(algorithm, key, data) {
      _requireKey("encrypt", 2, key);
      return _encrypt(algorithm, key, data, "encrypt");
    }

    async decrypt(algorithm, key, data) {
      _requireKey("decrypt", 2, key);
      return _decrypt(algorithm, key, data, "decrypt");
    }

    // wrapKey and unwrapKey compose the primitives exactly the way the
    // spec defines them: export + encrypt, and decrypt + import. A
    // jwk-format key crosses as its JSON bytes.
    async wrapKey(format, key, wrappingKey, wrapAlgorithm) {
      _requireKey("wrapKey", 2, key);
      _requireKey("wrapKey", 3, wrappingKey);
      _checkKeyUse(_algorithmName(wrapAlgorithm), wrappingKey, "wrapKey",
        _requestedName(wrapAlgorithm));
      const exported = await this.exportKey(format, key);
      let raw = format === "jwk"
        ? new TextEncoder().encode(JSON.stringify(exported))
        : _toBuf(exported);
      if (_algorithmName(wrapAlgorithm) === "AES-KW") {
        // AES-KW wraps whole 8-byte registers. Web Crypto pads a JWK with
        // spaces, which JSON ignores, to get there.
        if (format === "jwk" && raw.byteLength % 8 !== 0) {
          const padded = new Uint8Array(Math.ceil(raw.byteLength / 8) * 8)
            .fill(0x20);
          padded.set(raw);
          raw = padded;
        }
        return _aesKw(wrappingKey, raw, true, _requestedName(wrapAlgorithm));
      }
      return _encrypt(wrapAlgorithm, wrappingKey, raw, "wrapKey");
    }

    async unwrapKey(
      format, wrapped, unwrappingKey, unwrapAlgorithm,
      algorithm, extractable, usages,
    ) {
      _requireKey("unwrapKey", 3, unwrappingKey);
      const raw = _algorithmName(unwrapAlgorithm) === "AES-KW"
        ? _aesKw(unwrappingKey, wrapped, false, _requestedName(unwrapAlgorithm))
        : _decrypt(unwrapAlgorithm, unwrappingKey, wrapped, "unwrapKey");
      // The key read here has no prototype, so no accessor of the script's own
      // is asked for its members or handed it.
      const keyData = format === "jwk"
        ? _setPrototypeOf(_parse(_utf8(raw)), null)
        : raw;
      return _importKey(format, keyData, algorithm, extractable, usages);
    }
  }

  function _encrypt(algorithm, key, data, usage) {
    const name = _algorithmName(algorithm);
    if (_AES_MODES.has(name)) {
      return _aes(name, algorithm, key, data, true, usage);
    }
    if (name === "RSA-OAEP") {
      const slots = _checkKeyUse(name, key, usage, _requestedName(algorithm));
      const hash = _hashName(slots.algorithm?.hash);
      if (!_RSA_OAEP_HASHES.has(hash)) {
        throw _notSupported("unsupported RSA-OAEP hash: " + hash);
      }
      const result = _extra("rsa-oaep-encrypt", {
        key: _keyList(slots.material.bytes),
        data: Array.from(_toBuf(data)),
        hash,
        label: _rsaOaepLabel(algorithm),
      });
      return _bufferOf(_keyBytes(result.bytes));
    }
    // The key is asked first: a key that cannot be used for the operation says
    // so before the algorithm is found unsupported.
    _checkKeyUse(name, key, usage, _requestedName(algorithm));
    throw _notSupported("unsupported encrypt algorithm: " + name);
  }

  function _decrypt(algorithm, key, data, usage) {
    const name = _algorithmName(algorithm);
    if (_AES_MODES.has(name)) {
      return _aes(name, algorithm, key, data, false, usage);
    }
    if (name === "RSA-OAEP") {
      const slots = _checkKeyUse(name, key, usage, _requestedName(algorithm));
      const hash = _hashName(slots.algorithm?.hash);
      if (!_RSA_OAEP_HASHES.has(hash)) {
        throw _notSupported("unsupported RSA-OAEP hash: " + hash);
      }
      const result = _extra("rsa-oaep-decrypt", {
        key: _keyList(slots.material.bytes),
        data: Array.from(_toBuf(data)),
        hash,
        label: _rsaOaepLabel(algorithm),
      });
      return _bufferOf(_keyBytes(result.bytes));
    }
    _checkKeyUse(name, key, usage, _requestedName(algorithm));
    throw _notSupported("unsupported decrypt algorithm: " + name);
  }

  const subtle = new SubtleCrypto();
  const crypto = {
    getRandomValues(array) {
      // Web IDL brand check, observable via node:crypto's webcrypto alias.
      if (this !== crypto) throw new TypeError("Illegal invocation");
      if (
        !(array instanceof Int8Array) &&
        !(array instanceof Uint8Array) &&
        !(array instanceof Uint8ClampedArray) &&
        !(array instanceof Int16Array) &&
        !(array instanceof Uint16Array) &&
        !(array instanceof Int32Array) &&
        !(array instanceof Uint32Array) &&
        !(array instanceof BigInt64Array) &&
        !(array instanceof BigUint64Array)
      ) {
        throw new DOMException(
          "Argument is not an integer-typed array",
          "TypeMismatchError",
        );
      }
      if (array.byteLength > 65536) {
        throw new DOMException(
          "getRandomValues byteLength must be at most 65536",
          "QuotaExceededError",
        );
      }
      _randomValues(array);
      return array;
    },

    randomUUID() {
      const bytes = new Uint8Array(16);
      _randomValues(bytes);
      bytes[6] = (bytes[6] & 0x0f) | 0x40;
      bytes[8] = (bytes[8] & 0x3f) | 0x80;
      const h = (index) => bytes[index].toString(16).padStart(2, "0");
      return h(0) + h(1) + h(2) + h(3) + "-" +
        h(4) + h(5) + "-" + h(6) + h(7) + "-" +
        h(8) + h(9) + "-" + h(10) + h(11) +
        h(12) + h(13) + h(14) + h(15);
    },

    subtle,
    get [Symbol.toStringTag]() { return "Crypto"; },
  };

  // Cloudflare's DigestStream: a WritableStream that hashes what is written
  // to it and resolves `digest` when the stream closes. Not Web Crypto, and
  // the reason a Worker can hash a body it never has to hold whole -- though
  // celld buffers here, as its Hash already does.
  class DigestStream extends WritableStream {
    constructor(algorithm) {
      const name = _algorithmName(algorithm);
      // DigestStream takes the CRC checksums too; `subtle.digest` does not.
      if (!_DIGEST_ALGS.has(name) && !_CRC_ALGS.has(name)) {
        throw _notSupported("unsupported digest algorithm: " + name);
      }
      const state = { chunks: [], written: 0, resolve: null, reject: null };
      const digest = new Promise((resolve, reject) => {
        state.resolve = resolve;
        state.reject = reject;
      });
      super({
        write(chunk) {
          // A string is written as its UTF-8 bytes, as workerd does; every
          // other chunk must already be binary.
          if (typeof chunk !== "string" && !ArrayBuffer.isView(chunk) &&
              !(chunk instanceof ArrayBuffer)) {
            throw new TypeError(
              "DigestStream is a byte stream but received an object of " +
              "non-ArrayBuffer/ArrayBufferView/string type on its " +
              "writable side.");
          }
          const bytes = typeof chunk === "string"
            ? new TextEncoder().encode(chunk)
            : _toBuf(chunk);
          state.chunks.push(bytes);
          state.written += bytes.byteLength;
        },
        close() {
          const joined = new Uint8Array(state.written);
          let offset = 0;
          for (const chunk of state.chunks) {
            joined.set(chunk, offset);
            offset += chunk.byteLength;
          }
          state.chunks.length = 0;
          const out = _digest(name, joined);
          state.resolve(
            out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength));
        },
        abort(reason) {
          state.chunks.length = 0;
          state.reject(reason);
        },
      });
      // A stream that is written to and never closed is legal, and so is one
      // that is disposed. Neither should raise an unhandled rejection just
      // because nobody awaited `digest`.
      digest.catch(() => {});
      Object.defineProperties(this, {
        digest: { value: digest, enumerable: true },
        bytesWritten: { get: () => BigInt(state.written), enumerable: true },
      });
      this.__celldDigestState = state;
    }
    get [Symbol.toStringTag]() { return "DigestStream"; }
    [Symbol.dispose]() {
      const state = this.__celldDigestState;
      if (state.disposed) return; // disposing twice is a no-op
      state.disposed = true;
      state.chunks.length = 0;
      const error = new Error("The DigestStream was disposed.");
      state.reject(error);
      // Error the stream itself, so a later write() rejects with the same
      // reason rather than succeeding into a digest nobody will resolve.
      this.abort(error).catch(() => {});
    }
  }

  crypto.DigestStream = DigestStream;
  globalThis.DigestStream = DigestStream;
  globalThis.CryptoKey = CryptoKey;
  globalThis.SubtleCrypto = SubtleCrypto;
  globalThis.crypto = crypto;
  // `node_crypto.js` hands a parsed key to Web Crypto through
  // `KeyObject.toCryptoKey()`, so it reports the same dictionary. It built
  // a second one by hand, which drifted: it named every EC curve P-256 and
  // left the exponent off an RSA key. The loop below hides this name, and
  // the module is lazy, so it always resolves after this script runs.
  __celld.$$keyAlgorithm = _keyAlgorithm;
  __celld.$$canonicalEcCurve = _canonicalEcCurve;
  // node:crypto builds and reads keys through these. Guest modules cannot reach
  // `__celld`, and the slots never leave this file.
  __celld.$$makeCryptoKey = _makeKey;
  __celld.$$cryptoKeyMaterial = (key) => _peekKey(key)?.material;
  // node:crypto hands key bytes to the host the same way Web Crypto does.
  __celld.$$keyList = _keyList;
  __celld.$$keyBytes = _keyBytes;
  __celld.$$copyKeyBytes = _copyBytes;
  __celld.$$keyLength = _lengthOf;
  __celld.$$cryptoKeyExtractable = (key) => _peekKey(key)?.extractable === true;
})();
