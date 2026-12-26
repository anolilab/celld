// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Web Crypto and node:crypto: the key formats and the primitives.
//!
//! The JS layer in `crypto.js` and `node_crypto.js` validates the arguments,
//! so what arrives here is already well formed. This module holds the key
//! formats — SPKI, PKCS#8, JWK, raw — and the operations that use them. It
//! touches V8 only in its ops.
use super::v8_strings::return_string;
use super::*;

fn crypto_bytes(value: &serde_json::Value, name: &str) -> Result<Vec<u8>> {
    serde_json::from_value(value.get(name).cloned().unwrap_or_default())
        .map_err(|_| anyhow!("invalid {name} bytes"))
}

fn rsa_jwk_uint(value: &serde_json::Value, name: &str) -> Result<rsa::BoxedUint> {
    use base64::Engine;
    let encoded = value
        .get(name)
        .and_then(|value| value.as_str())
        .ok_or_else(|| anyhow!("RSA JWK missing {name} parameter"))?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| anyhow!("invalid RSA JWK {name}"))?;
    // The number is as wide as its bytes, and the arithmetic on a modulus costs
    // the square of its width, so the zeros in front of it are dropped.
    let start = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len());
    // A number far wider than the widest modulus is refused here, before
    // anything computes with it. One a little wider reaches the checks that
    // name the size.
    anyhow::ensure!(
        bytes.len() - start <= 2 * RSA_MAX_MODULUS_BITS / 8,
        "invalid RSA JWK {name}"
    );
    Ok(rsa::BoxedUint::from_be_slice_vartime(&bytes[start..]))
}

/// Workerd's RSA import validation: modulus bit length is reported per full
/// byte (`RSA_size() * 8`), must be 256..=16k, and the strict-crypto
/// exponent allowlist applies to imported keys. The even-modulus and p == q
/// refusals below stay stricter than workerd.
///
/// `strict` is `strict_crypto_checks`: without it workerd takes any exponent of
/// up to 32 bits.
fn validate_rsa_jwk_params(n: &rsa::BoxedUint, e: &rsa::BoxedUint, strict: bool) -> Result<()> {
    let modulus_length = (n.bit_width_vartime() as usize).div_ceil(8) * 8;
    if !modulus_length.is_multiple_of(8) || !(256..=16384).contains(&modulus_length) {
        return Err(anyhow!(
            "The modulus length must be a multiple of 8 and between 256 and \
             16k, but {modulus_length} was requested."
        ));
    }
    if e.bit_width_vartime() > 32 {
        return Err(anyhow!(
            "The \"publicExponent\" must be either 3 or 65537, but got a \
             number larger than 2^32."
        ));
    }
    let mut exponent: u32 = 0;
    for &byte in e.to_be_bytes_trimmed_vartime().iter() {
        exponent = (exponent << 8) | u32::from(byte);
    }
    if strict && !matches!(exponent, 3 | 17 | 37 | 65537) {
        return Err(anyhow!(
            "Imported RSA key has invalid publicExponent {exponent}."
        ));
    }
    Ok(())
}

const RSA_MAX_MODULUS_BITS: usize = 16384;

/// The longest DER document read as a key. The PKCS#8 of an RSA key of
/// [`RSA_MAX_MODULUS_BITS`] is under 10 KiB. A parser that checks an RSA key
/// computes with its numbers before anyone can look at their size, which takes
/// minutes, and the stack of the thread, for numbers of a megabyte.
const MAX_KEY_DER_BYTES: usize = 32 * 1024;

/// The most work a key's password-based encryption may ask of a decryption:
/// PBKDF2 rounds, the memory scrypt holds, and the bytes it goes through, which
/// its parallelization multiplies.
const MAX_PBKDF2_ITERATIONS: u32 = 10_000_000;
const MAX_SCRYPT_BYTES: u64 = 512 * 1024 * 1024;
const MAX_SCRYPT_WORK: u64 = 1024 * 1024 * 1024;

/// Decrypt an encrypted PKCS#8 document, once the cost its key derivation
/// states is known to be one a key import may spend.
fn decrypt_pkcs8(der: &[u8], passphrase: &[u8]) -> Result<Vec<u8>> {
    use pkcs8::pkcs5::pbes2::Kdf;
    let sealed = pkcs8::EncryptedPrivateKeyInfoRef::try_from(der)
        .map_err(|_| anyhow!("Failed to decrypt private key"))?;
    if let Some(parameters) = sealed.encryption_algorithm.pbes2() {
        let affordable = match &parameters.kdf {
            Kdf::Pbkdf2(pbkdf2) => pbkdf2.iteration_count <= MAX_PBKDF2_ITERATIONS,
            Kdf::Scrypt(scrypt) => {
                let block = 128 * u64::from(scrypt.block_size);
                let lanes = u64::from(scrypt.parallelization);
                let lane = block.saturating_mul(scrypt.cost_parameter);
                lane.saturating_add(block * lanes) <= MAX_SCRYPT_BYTES
                    && lane.saturating_mul(lanes) <= MAX_SCRYPT_WORK
            }
            _ => true,
        };
        anyhow::ensure!(
            affordable,
            "Failed to decrypt private key: its key derivation costs too much"
        );
    }
    let document = sealed
        .decrypt(passphrase)
        .map_err(|_| anyhow!("Failed to decrypt private key"))?;
    Ok(document.as_bytes().to_vec())
}

/// A PEM text is longer than the document it holds, by a third and its lines.
fn check_key_length(length: usize, pem: bool) -> Result<()> {
    let limit = if pem {
        MAX_KEY_DER_BYTES * 2
    } else {
        MAX_KEY_DER_BYTES
    };
    anyhow::ensure!(
        length <= limit,
        "Failed to parse the key: {length} bytes are too many"
    );
    Ok(())
}

fn check_der_length(der: &[u8]) -> Result<()> {
    check_key_length(der.len(), false)
}

/// An RSA public key from its SPKI, whatever the size of the modulus: Web Crypto
/// takes a key of 256 bits and up, where the `rsa` crate's own parser asks for
/// 1024 (the size a caller of `node:crypto` is held to).
fn rsa_public_key_from_spki(der: &[u8]) -> Result<rsa::PublicKey> {
    use rsa::pkcs8::der::Decode;
    let spki = rsa::pkcs8::SubjectPublicKeyInfoRef::from_der(der)?;
    spki.algorithm
        .assert_algorithm_oid(rsa::pkcs8::ObjectIdentifier::new_unwrap(
            "1.2.840.113549.1.1.1",
        ))?;
    let body = spki
        .subject_public_key
        .as_bytes()
        .ok_or_else(|| anyhow!("invalid RSA public key"))?;
    let key = rsa::pkcs1::RsaPublicKeyRef::try_from(body)?;
    let n = rsa::BoxedUint::from_be_slice_vartime(key.modulus.as_bytes());
    let e = rsa::BoxedUint::from_be_slice_vartime(key.public_exponent.as_bytes());
    rsa::PublicKey::new_with_size_limits(n, e, 0..=RSA_MAX_MODULUS_BITS).map_err(Into::into)
}

fn rsa_jwk_encode(value: &rsa::BoxedUint) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_be_bytes_trimmed_vartime())
}

/// `e` as a number. rsa refuses any key whose exponent exceeds 2^33 - 1, so
/// every parsed key's fits; `BoxedUint`'s own `Display` is zero-padded hex.
fn rsa_exponent(e: &rsa::BoxedUint) -> u64 {
    e.to_be_bytes_trimmed_vartime()
        .iter()
        .fold(0, |acc, byte| acc << 8 | u64::from(*byte))
}

/// The longest salt an RSA-PSS signature can carry:
/// `ceil((modBits - 1) / 8) - hLen - 2` (RFC 8017 section 9.1.1).
fn pss_max_salt_len(modulus_bits: u32, hash: &str) -> Result<u64> {
    let hash_len: u64 = match hash {
        "SHA-256" => 32,
        "SHA-384" => 48,
        "SHA-512" => 64,
        other => return Err(anyhow!("NotSupportedError: unsupported RSA hash {other}")),
    };
    let em_len = u64::from(modulus_bits.saturating_sub(1)).div_ceil(8);
    em_len
        .checked_sub(hash_len + 2)
        .ok_or_else(|| anyhow!("OperationError: RSA key is too small for {hash} PSS"))
}

/// The OS RNG in the `rand_core` 0.10 shape the RustCrypto crates take.
fn os_rng() -> getrandom::rand_core::UnwrapErr<getrandom::SysRng> {
    getrandom::rand_core::UnwrapErr(getrandom::SysRng)
}

/// Runs `$op` with the `rsa::Oaep` padding for a WebCrypto hash name. The
/// padding is generic over its digest, so the hash is picked here rather than
/// returned as one type.
macro_rules! with_oaep {
    ($hash:expr, $label:expr, |$padding:ident| $op:expr) => {{
        let label: Vec<u8> = $label;
        let label = (!label.is_empty()).then(|| label.into_boxed_slice());
        macro_rules! run {
            ($digest:ty) => {{
                let $padding = match label {
                    Some(label) => rsa::Oaep::<$digest>::new_with_label(label),
                    None => rsa::Oaep::<$digest>::new(),
                };
                $op
            }};
        }
        match $hash {
            "SHA-1" => run!(sha1::Sha1),
            "SHA-256" => run!(sha2::Sha256),
            "SHA-384" => run!(sha2::Sha384),
            "SHA-512" => run!(sha2::Sha512),
            other => return Err(anyhow!("unsupported RSA-OAEP hash {other}")),
        }
    }};
}

fn digest_bytes(hash: &str, data: &[u8]) -> Result<Vec<u8>> {
    use sha2::Digest as _;
    Ok(match hash {
        "SHA-256" => sha2::Sha256::digest(data).to_vec(),
        "SHA-384" => sha2::Sha384::digest(data).to_vec(),
        "SHA-512" => sha2::Sha512::digest(data).to_vec(),
        other => return Err(anyhow!("unsupported ECDSA hash {other}")),
    })
}

/// `digest` as the prehash for an ECDSA key whose field is `field` bytes.
/// A digest shorter than half the field (SHA-256 on P-521) is left-padded
/// with zeroes, which is the same integer FIPS 186 takes from it; the
/// signer would otherwise refuse it.
fn ecdsa_prehash(mut digest: Vec<u8>, field: usize) -> Vec<u8> {
    if digest.len() < field {
        digest.splice(0..0, std::iter::repeat_n(0, field - digest.len()));
    }
    digest
}

/// Algorithm OIDs, so a parsed key can say what it is. Same constants as
/// Node's, via deno's `ext/node_crypto/keys.rs`.
const RSA_ENCRYPTION_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");
const EC_PUBLIC_KEY_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.2.1");
const SECP256R1_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10045.3.1.7");
const SECP384R1_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.132.0.34");
const SECP521R1_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.132.0.35");

/// The NIST curves celld reads, as (OID, Node's `namedCurve`, JWK `crv`).
const EC_CURVES: &[(rsa::pkcs8::ObjectIdentifier, &str, &str)] = &[
    (SECP256R1_OID, "prime256v1", "P-256"),
    (SECP384R1_OID, "secp384r1", "P-384"),
    (SECP521R1_OID, "secp521r1", "P-521"),
];

/// Run `$body!(crate)` against whichever curve crate `$crv` names. The three
/// crates share an API, so this is the alternative to writing every EC arm
/// out three times.
macro_rules! ec_curve {
    ($crv:expr, $body:ident) => {
        match $crv {
            "P-256" => $body!(p256),
            "P-384" => $body!(p384),
            "P-521" => $body!(p521),
            other => return Err(anyhow!("unsupported EC curve {other}")),
        }
    };
}
const ED25519_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.101.112");
const X25519_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.3.101.110");
const DSA_OID: rsa::pkcs8::ObjectIdentifier =
    rsa::pkcs8::ObjectIdentifier::new_unwrap("1.2.840.10040.4.1");

/// A key normalized to one DER encoding: PKCS#8 for private, SPKI for public.
/// Every consumer — the sign and verify ops, `toCryptoKey`, export — then
/// reads one shape rather than five.
struct ParsedKey {
    kind: &'static str,
    der: Vec<u8>,
    details: serde_json::Value,
}

/// X25519 has no DER codec in `x25519-dalek`, and both structures are a
/// fixed shape for a 32-byte key, so they are written out directly. Verified
/// against the `x25519_private.pem` / `x25519_public.pem` fixtures.
fn x25519_pkcs8(scalar: &[u8; 32]) -> Vec<u8> {
    let mut der = vec![
        0x30, 0x2e, // SEQUENCE, 46 bytes
        0x02, 0x01, 0x00, // version 0
        0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, // AlgorithmIdentifier, X25519
        0x04, 0x22, 0x04, 0x20, // OCTET STRING(34) wrapping OCTET STRING(32)
    ];
    der.extend_from_slice(scalar);
    der
}

fn x25519_spki(point: &[u8; 32]) -> Vec<u8> {
    let mut der = vec![
        0x30, 0x2a, // SEQUENCE, 42 bytes
        0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x6e, // AlgorithmIdentifier, X25519
        0x03, 0x21, 0x00, // BIT STRING(33), no unused bits
    ];
    der.extend_from_slice(point);
    der
}

/// The 32 bytes of X25519 material inside a PKCS#8 or SPKI document, and the
/// one place that decides a document really is an X25519 key.
///
/// Two failures live here. First, import passes a document through without
/// re-encoding it, so a worker can hand this module a well-formed document
/// that names X25519 around a body of any length. Every consumer wants exactly
/// 32 bytes, and a tail slice on a shorter body panics — which aborts the
/// process, because a Rust panic cannot unwind through the v8
/// `FunctionCallback` frame above it. Returning the array makes the length a
/// property of the value, so no caller has to remember the rule.
///
/// Second, X25519 is the one algorithm in this file with no DER codec of its
/// own, so nothing else checks its algorithm OID. RFC 8410 gives Ed25519 the
/// identical PKCS#8 and SPKI body shape, and every other algorithm's codec
/// (`ed25519_dalek::SigningKey::from_pkcs8_der`, the `p*` curves, `rsa`)
/// rejects a foreign OID for free. Without the check below, `x25519-derive`
/// would accept an Ed25519 signing key and run its seed as a Montgomery
/// scalar, which is the Ed25519/X25519 key-reuse mistake the two algorithms
/// exist apart to prevent.
fn x25519_material(der: &[u8], private: bool) -> Result<[u8; 32]> {
    use rsa::pkcs8::der::Decode;

    let raw = if private {
        let info = rsa::pkcs8::PrivateKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid X25519 private key"))?;
        if info.algorithm.oid != X25519_OID {
            return Err(anyhow!("not an X25519 private key"));
        }
        // RFC 8410 wraps the scalar in a second OCTET STRING inside the
        // PKCS#8 privateKey field, so that header comes off before the
        // length test.
        <&rsa::pkcs8::der::asn1::OctetStringRef>::from_der(info.private_key.as_bytes())
            .map_err(|_| anyhow!("invalid X25519 private key"))?
            .as_bytes()
            .to_vec()
    } else {
        let info = rsa::pkcs8::SubjectPublicKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid X25519 public key"))?;
        if info.algorithm.oid != X25519_OID {
            return Err(anyhow!("not an X25519 public key"));
        }
        info.subject_public_key
            .as_bytes()
            .ok_or_else(|| anyhow!("invalid X25519 public key"))?
            .to_vec()
    };
    raw.as_slice()
        .try_into()
        .map_err(|_| anyhow!("an X25519 key must be 32 bytes"))
}

/// The JWK `crv` for a parsed EC key, from the `namedCurve` its details
/// already carry.
fn ec_jwk_crv(parsed: &ParsedKey) -> Result<&'static str> {
    let named = parsed.details["namedCurve"]
        .as_str()
        .ok_or_else(|| anyhow!("EC key has no named curve"))?;
    EC_CURVES
        .iter()
        .find(|(_, node, _)| *node == named)
        .map(|(.., crv)| *crv)
        .ok_or_else(|| anyhow!("unsupported EC curve {named}"))
}

/// PEM armour: 64-character base64 lines between the labelled delimiters.
fn pem_wrap(label: &str, bytes: &[u8]) -> String {
    use base64::Engine;
    let body = base64::engine::general_purpose::STANDARD.encode(bytes);
    let mut out = format!("-----BEGIN {label}-----\n");
    for line in body.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(line).unwrap());
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

fn base64url(value: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value)
}

fn jwk_bytes(value: &serde_json::Value, kty: &str, name: &str) -> Result<Vec<u8>> {
    use base64::Engine;
    let encoded = value
        .get(name)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow!("{kty} JWK missing {name} parameter"))?;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| anyhow!("invalid JWK {name}"))
}

/// Salt length OpenSSL uses for a PBES2 export, which is what Node inherits.
const PBES2_SALT_LEN: usize = 8;
/// PBKDF2 iteration count OpenSSL uses for a PBES2 export. Node inherits it,
/// so an encrypted key celld writes costs a reader the same as a Node one.
///
/// This is far weaker than the scrypt cost `pkcs5` reaches for on its own, and
/// deliberately so: an encrypted key is only as strong as the reader that has
/// to open it, and every Node and OpenSSL reader expects these parameters. Do
/// not raise it to harden the KDF -- that hardens celld's keys against celld
/// alone and desyncs the format from the one the ecosystem writes.
const PBES2_ITERATIONS: u32 = 2048;

/// PBES2 parameters for an encrypted PKCS#8 export.
///
/// `pkcs8::PrivateKeyInfo::encrypt` picks scrypt at its recommended cost
/// (2^15 rounds over 32 MiB) and AES-256-CBC, and it ignores the cipher the
/// caller asked for. Node derives with PBKDF2-HMAC-SHA256 over 2048
/// iterations and honours the cipher, so celld builds the parameters itself.
/// The scrypt default also made an export cost seconds, which is why the two
/// crypto suites were slow.
///
/// The cipher name arrives lower-cased from `node_crypto.js`, which is also
/// where an unwritable cipher is refused. A name that reaches the fallback
/// arm here is a bug on that side, not caller input.
fn pbes2_parameters(
    cipher: &str,
    salt: &[u8],
    iv: [u8; 16],
) -> Result<pkcs8::pkcs5::pbes2::Parameters> {
    use pkcs8::pkcs5::pbes2::{EncryptionScheme, Parameters, Pbkdf2Params};

    let encryption = match cipher {
        "aes-128-cbc" => EncryptionScheme::Aes128Cbc { iv },
        "aes-192-cbc" => EncryptionScheme::Aes192Cbc { iv },
        "aes-256-cbc" => EncryptionScheme::Aes256Cbc { iv },
        other => return Err(anyhow!("unsupported cipher {other}")),
    };
    let kdf = Pbkdf2Params::hmac_sha256(PBES2_ITERATIONS, salt)
        .map_err(|_| anyhow!("invalid PBKDF2 parameters"))?;
    Ok(Parameters {
        kdf: kdf.into(),
        encryption,
    })
}

/// Identify an already-normalized PKCS#8 or SPKI blob and describe it. Node
/// reports `asymmetricKeyType` and `asymmetricKeyDetails` from exactly this.
fn describe_key(der: &[u8], private: bool) -> Result<ParsedKey> {
    use rsa::pkcs8::der::Decode;
    use rsa::traits::PublicKeyParts;

    let (algorithm, curve) = if private {
        let info = rsa::pkcs8::PrivateKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid PKCS#8 private key"))?;
        (info.algorithm.oid, info.algorithm.parameters_oid().ok())
    } else {
        let info = rsa::pkcs8::SubjectPublicKeyInfoRef::from_der(der)
            .map_err(|_| anyhow!("invalid SPKI public key"))?;
        (info.algorithm.oid, info.algorithm.parameters_oid().ok())
    };

    match algorithm {
        RSA_ENCRYPTION_OID => {
            // Node reports the modulus length and exponent, so the key has to
            // be parsed rather than merely recognized.
            let (modulus, exponent) = if private {
                use rsa::pkcs8::DecodePrivateKey;
                let key = rsa::PrivateKey::from_pkcs8_der(der)
                    .map_err(|_| anyhow!("invalid RSA private key"))?;
                anyhow::ensure!(
                    key.n().bit_width_vartime() as usize <= RSA_MAX_MODULUS_BITS,
                    "modulus too large"
                );
                (key.n().bit_width_vartime(), rsa_exponent(key.e()))
            } else {
                let key =
                    rsa_public_key_from_spki(der).map_err(|_| anyhow!("invalid RSA public key"))?;
                (key.n().bit_width_vartime(), rsa_exponent(key.e()))
            };
            Ok(ParsedKey {
                kind: "rsa",
                der: der.to_vec(),
                details: serde_json::json!({
                    "modulusLength": modulus,
                    "publicExponent": exponent.to_string(),
                }),
            })
        }
        EC_PUBLIC_KEY_OID => {
            // Resolve the curve from the key, so every later operation uses
            // the matching implementation instead of assuming P-256.
            let curve = curve.ok_or_else(|| anyhow!("EC key has no named curve"))?;
            let named = EC_CURVES
                .iter()
                .find(|(oid, ..)| *oid == curve)
                .ok_or_else(|| anyhow!("unsupported EC curve {curve}"))?
                .1;
            Ok(ParsedKey {
                kind: "ec",
                der: der.to_vec(),
                details: serde_json::json!({ "namedCurve": named }),
            })
        }
        ED25519_OID => Ok(ParsedKey {
            kind: "ed25519",
            der: der.to_vec(),
            details: serde_json::json!({}),
        }),
        DSA_OID => {
            use dsa::pkcs8::DecodePrivateKey;
            use dsa::pkcs8::DecodePublicKey;
            use dsa::Components;
            let sizes =
                |components: &Components| (components.p().bit_width(), components.q().bit_width());
            let (modulus, divisor) = if private {
                let key = dsa::SigningKey::from_pkcs8_der(der)
                    .map_err(|_| anyhow!("invalid DSA private key"))?;
                sizes(key.verifying_key().components())
            } else {
                let key = dsa::VerifyingKey::from_public_key_der(der)
                    .map_err(|_| anyhow!("invalid DSA public key"))?;
                sizes(key.components())
            };
            Ok(ParsedKey {
                kind: "dsa",
                der: der.to_vec(),
                details: serde_json::json!({
                    "modulusLength": modulus,
                    "divisorLength": divisor,
                }),
            })
        }
        X25519_OID => {
            // Classify by the OID *and* the body. Import passes a document
            // through without re-encoding it, so without this call a
            // well-formed PKCS#8 naming X25519 around an empty OCTET STRING
            // becomes a `ParsedKey` of kind x25519 that holds no key, and
            // every consumer then has to re-check a length the type claims.
            x25519_material(der, private)?;
            Ok(ParsedKey {
                kind: "x25519",
                der: der.to_vec(),
                details: serde_json::json!({}),
            })
        }
        other => Err(anyhow!(
            "unsupported key algorithm {other}; celld implements RSA, EC P-256 and Ed25519"
        )),
    }
}

/// PEM label -> the DER structure inside it. Node keys the whole import off
/// this, because the label is the only self-description a PEM file carries.
fn pem_structure(label: &str) -> Result<&'static str> {
    Ok(match label {
        "PRIVATE KEY" => "pkcs8",
        "RSA PRIVATE KEY" => "pkcs1",
        "EC PRIVATE KEY" => "sec1",
        "DSA PRIVATE KEY" => "dsa-traditional",
        "PUBLIC KEY" => "spki",
        "RSA PUBLIC KEY" => "pkcs1-public",
        // Handled before this point, where the passphrase is in scope.
        "ENCRYPTED PRIVATE KEY" => "pkcs8",
        other => return Err(anyhow!("unsupported PEM label \"{other}\"")),
    })
}

/// Re-encode any accepted private structure as PKCS#8, and any public one as
/// SPKI.
fn normalize_key(der: &[u8], structure: &str) -> Result<(Vec<u8>, bool)> {
    check_der_length(der)?;
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::pkcs8::EncodePublicKey;
    match structure {
        "pkcs8" => Ok((der.to_vec(), true)),
        "spki" => Ok((der.to_vec(), false)),
        "pkcs1" => {
            use rsa::pkcs1::DecodeRsaPrivateKey;
            let key = rsa::PrivateKey::from_pkcs1_der(der)
                .map_err(|_| anyhow!("invalid PKCS#1 RSA private key"))?;
            Ok((key.to_pkcs8_der()?.as_bytes().to_vec(), true))
        }
        "pkcs1-public" => {
            use rsa::pkcs1::DecodeRsaPublicKey;
            let key = rsa::PublicKey::from_pkcs1_der(der)
                .map_err(|_| anyhow!("invalid PKCS#1 RSA public key"))?;
            Ok((key.to_public_key_der()?.as_bytes().to_vec(), false))
        }
        // OpenSSL's traditional DSA key: a bare SEQUENCE of six INTEGERs
        // with no algorithm identifier, so it has to be read field by field
        // and rebuilt as PKCS#8. Same shape deno parses.
        "dsa-traditional" => {
            use dsa::pkcs8::der::asn1::UintRef;
            use dsa::pkcs8::der::{Decode, Reader, SliceReader};
            use dsa::pkcs8::EncodePrivateKey;
            let mut reader =
                SliceReader::new(der).map_err(|_| anyhow!("invalid DSA private key"))?;
            let key = reader
                .sequence(|seq| {
                    let _version = UintRef::decode(seq)?;
                    let mut field = || UintRef::decode(seq).map(|uint| uint.as_bytes().to_vec());
                    let (p, q, g, y, x) = (field()?, field()?, field()?, field()?, field()?);
                    let bad = || {
                        dsa::pkcs8::der::Error::from(dsa::pkcs8::der::Tag::Sequence.value_error())
                    };
                    // Every DSA operation is mod p, so y and x take its
                    // precision, as dsa does when it decodes its own PKCS#8.
                    let p = dsa::BoxedUint::from_be_slice_vartime(&p);
                    let precision = p.bits_precision();
                    let at_p = |bytes: &[u8]| {
                        dsa::BoxedUint::from_be_slice(bytes, precision).map_err(|_| bad())
                    };
                    let (y, x) = (at_p(&y)?, at_p(&x)?);
                    let q = dsa::BoxedUint::from_be_slice_vartime(&q);
                    let g = dsa::BoxedUint::from_be_slice_vartime(&g);
                    let components =
                        dsa::Components::from_components(p, q, g).map_err(|_| bad())?;
                    let verifying =
                        dsa::VerifyingKey::from_components(components, y).map_err(|_| bad())?;
                    dsa::SigningKey::from_components(verifying, x).map_err(|_| bad())
                })
                .map_err(|_| anyhow!("invalid DSA private key"))?;
            Ok((key.to_pkcs8_der()?.as_bytes().to_vec(), true))
        }
        "sec1" => {
            // SEC1 names no algorithm. Each curve checks the key's curve
            // parameter and length, so the first one that parses it is the
            // key's own.
            macro_rules! pkcs8 {
                ($c:ident) => {
                    $c::SecretKey::from_sec1_der(der)
                        .ok()
                        .map(|key| $c::pkcs8::EncodePrivateKey::to_pkcs8_der(&key))
                };
            }
            let document = pkcs8!(p256)
                .or_else(|| pkcs8!(p384))
                .or_else(|| pkcs8!(p521))
                .ok_or_else(|| anyhow!("invalid SEC1 EC private key"))??;
            Ok((document.as_bytes().to_vec(), true))
        }
        other => Err(anyhow!("unsupported key structure \"{other}\"")),
    }
}

/// Node does not trust the caller's `type` for DER input — it sniffs, so the
/// same PKCS#1 blob imports whether the caller says `pkcs1`, `pkcs8` or
/// `sec1`. `crypto-keys-test.js` asserts exactly that ("All three of these
/// variations should work, despite the type being different"), so the stated
/// structure is only a hint about which decoder to try first.
fn normalize_key_sniffing(der: &[u8], stated: Option<&str>, want_private: bool) -> Result<Vec<u8>> {
    check_der_length(der)?;
    // `pkcs8` is exact; every other hint falls back. The suite pins both
    // halves: a PKCS#8 blob imports whether it is called pkcs1, pkcs8 or
    // sec1, but a PKCS#1 blob called `pkcs8` must fail -- "just like with
    // Node.js ... tho oddly sec1 is ok. Silly software."
    let candidates: &[&str] = match (want_private, stated) {
        (true, Some("pkcs8")) => &["pkcs8"],
        (true, _) => &["pkcs8", "pkcs1", "sec1"],
        (false, _) => &["spki", "pkcs1-public"],
    };
    let mut order: Vec<&str> = stated
        .into_iter()
        .filter(|s| candidates.contains(s))
        .collect();
    order.extend(candidates.iter().filter(|s| Some(**s) != stated));

    let mut last = None;
    for structure in order {
        // A structure that decodes but yields the wrong visibility is not a
        // match either, so validate all the way through identification.
        if let Ok((der, is_private)) = normalize_key(der, structure) {
            if is_private == want_private && describe_key(&der, is_private).is_ok() {
                return Ok(der);
            }
        }
        last = Some(structure);
    }
    let _ = last;
    // Node's wording, which the suite matches on exactly.
    Err(anyhow!("Failed to parse private key"))
}

/// A JWK becomes the same normalized DER, so JWK input costs nothing extra
/// downstream.
/// `webcrypto` is `Some(strict)` for an import through Web Crypto, see
/// [`validate_rsa_jwk_params`].
fn key_from_jwk(
    jwk: &serde_json::Value,
    want_private: bool,
    webcrypto: Option<bool>,
) -> Result<Vec<u8>> {
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::pkcs8::EncodePublicKey;
    let kty = jwk
        .get("kty")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let curve = jwk.get("crv").and_then(serde_json::Value::as_str);
    // A curve-bearing kty with no `crv` is a malformed JWK, not an
    // unsupported one, and Node distinguishes the two by message.
    if matches!(kty, "EC" | "OKP") && curve.is_none() {
        return Err(anyhow!("{kty} JWK missing crv parameter"));
    }
    match (kty, curve) {
        ("RSA", _) => {
            let n = rsa_jwk_uint(jwk, "n")?;
            let e = rsa_jwk_uint(jwk, "e")?;
            if let Some(strict) = webcrypto {
                validate_rsa_jwk_params(&n, &e, strict)?;
            }
            if want_private {
                use rsa::traits::PrivateKeyParts;
                // The CRT parameters are all-or-none, as in workerd, and
                // must match the values the key computes.
                anyhow::ensure!(
                    n.bit_width_vartime() as usize <= RSA_MAX_MODULUS_BITS,
                    "modulus too large"
                );
                // No private number is longer than the modulus.
                let private = |name: &str| {
                    let value = rsa_jwk_uint(jwk, name)?;
                    anyhow::ensure!(
                        value.bit_width_vartime() <= n.bit_width_vartime(),
                        "invalid RSA JWK {name}"
                    );
                    Ok(value)
                };
                let d = private("d")?;
                let crt_fields = ["p", "q", "dp", "dq", "qi"];
                let present = crt_fields
                    .iter()
                    .filter(|field| jwk.get(**field).is_some())
                    .count();
                if present == 0 {
                    // Web Crypto takes a key of `n`, `e` and `d` alone. The
                    // factors follow from them for an exponent over 2^16; Node
                    // asks for them, and so does a smaller exponent.
                    let missing = || anyhow!("RSA JWK missing p parameter");
                    webcrypto.ok_or_else(missing)?;
                    let key = rsa::PrivateKey::from_components_with_wide_primes(n, e, d, vec![])
                        .map_err(|_| missing())?;
                    return Ok(key.to_pkcs8_der()?.as_bytes().to_vec());
                }
                if present != 5 {
                    return Err(anyhow!(
                        "Invalid RSA private key in JSON Web Key; if one \
                         Prime Factor or CRT Exponent/Coefficient parameter \
                         is present, then they must all be present (\"p\", \
                         \"q\", \"dp\", \"dq\", \"qi\")."
                    ));
                }
                let p = private("p")?;
                let q = private("q")?;
                let dp = private("dp")?;
                let dq = private("dq")?;
                let qi = private("qi")?;
                let mut key =
                    rsa::PrivateKey::from_components_with_wide_primes(n, e, d, vec![p, q])?;
                key.precompute()?;
                let missing_crt = || anyhow!("RSA key has no CRT parameters");
                if key.dp().ok_or_else(missing_crt)? != &dp {
                    return Err(anyhow!("RSA JWK dp does not match key"));
                }
                if key.dq().ok_or_else(missing_crt)? != &dq {
                    return Err(anyhow!("RSA JWK dq does not match key"));
                }
                if key.crt_coefficient().ok_or_else(missing_crt)? != qi {
                    return Err(anyhow!("RSA JWK qi does not match key"));
                }
                Ok(key.to_pkcs8_der()?.as_bytes().to_vec())
            } else {
                let key = rsa::PublicKey::new_with_size_limits(n, e, 0..=RSA_MAX_MODULUS_BITS)?;
                Ok(key.to_public_key_der()?.as_bytes().to_vec())
            }
        }
        ("EC", Some(crv)) => {
            // x and y are checked even for a private key, and before d,
            // because that is the order Web Crypto reports an invalid JWK in:
            // the point is validated before the private scalar so a JWK with
            // both broken reports the coordinates (workerd #8770).
            let field_len = match crv {
                "P-256" => 32,
                "P-384" => 48,
                "P-521" => 66,
                _ => return Err(anyhow!("unsupported EC curve {crv}")),
            };
            let pad_coordinate = |bytes: Vec<u8>, error: String| -> Result<Vec<u8>> {
                let start = bytes
                    .iter()
                    .position(|byte| *byte != 0)
                    .unwrap_or(bytes.len());
                let trimmed = &bytes[start..];
                if trimmed.len() > field_len {
                    return Err(anyhow!("{error}"));
                }
                let mut padded = vec![0u8; field_len];
                padded[field_len - trimmed.len()..].copy_from_slice(trimmed);
                Ok(padded)
            };
            let x = pad_coordinate(
                jwk_bytes(jwk, "EC", "x")?,
                format!("invalid {crv} JWK public point"),
            )?;
            let y = pad_coordinate(
                jwk_bytes(jwk, "EC", "y")?,
                format!("invalid {crv} JWK public point"),
            )?;
            macro_rules! import {
                ($c:ident) => {{
                    let mut sec1 = Vec::with_capacity(1 + x.len() + y.len());
                    sec1.push(0x04); // uncompressed point
                    sec1.extend_from_slice(&x);
                    sec1.extend_from_slice(&y);
                    let public = $c::PublicKey::from_sec1_bytes(&sec1)
                        .map_err(|_| anyhow!("invalid {} JWK public point", crv))?;
                    if want_private {
                        let d = pad_coordinate(
                            jwk_bytes(jwk, "EC", "d")?,
                            format!("invalid {crv} JWK private scalar"),
                        )?;
                        let key = $c::SecretKey::from_slice(&d)
                            .map_err(|_| anyhow!("invalid {} JWK private scalar", crv))?;
                        // x and y are not decoration: a JWK whose public
                        // point does not match its scalar describes two
                        // different keys, and signing with it would produce
                        // signatures nobody can verify against the x/y the
                        // caller believes they imported.
                        use $c::elliptic_curve::sec1::ToSec1Point;
                        let point = key.public_key().to_sec1_point(false);
                        if point.x().map(|v| v.as_slice()) != Some(x.as_slice())
                            || point.y().map(|v| v.as_slice()) != Some(y.as_slice())
                        {
                            return Err(anyhow!(
                                "{} JWK private key is inconsistent with its public point",
                                crv
                            ));
                        }
                        $c::pkcs8::EncodePrivateKey::to_pkcs8_der(&key)?
                            .as_bytes()
                            .to_vec()
                    } else {
                        $c::pkcs8::EncodePublicKey::to_public_key_der(&public)?
                            .as_bytes()
                            .to_vec()
                    }
                }};
            }
            Ok(ec_curve!(crv, import))
        }
        ("OKP", Some("X25519")) => {
            // x25519-dalek has no DER codec, so the 32 raw bytes are wrapped
            // by hand. Both structures are fixed-shape for this algorithm:
            // PKCS#8 carries the scalar in an OCTET STRING inside an OCTET
            // STRING, SPKI the public point as a BIT STRING.
            let x = jwk_bytes(jwk, "OKP", "x")?;
            let point: [u8; 32] = x
                .as_slice()
                .try_into()
                .map_err(|_| anyhow!("X25519 JWK public key must be 32 bytes"))?;
            if want_private {
                let d = jwk_bytes(jwk, "OKP", "d")?;
                let seed: [u8; 32] = d
                    .as_slice()
                    .try_into()
                    .map_err(|_| anyhow!("X25519 JWK private key must be 32 bytes"))?;
                Ok(x25519_pkcs8(&seed))
            } else {
                Ok(x25519_spki(&point))
            }
        }
        ("OKP", Some("Ed25519")) => {
            let x = jwk_bytes(jwk, "OKP", "x")?;
            let point: [u8; 32] = x
                .as_slice()
                .try_into()
                .map_err(|_| anyhow!("Ed25519 JWK public key must be 32 bytes"))?;
            if want_private {
                let d = jwk_bytes(jwk, "OKP", "d")?;
                let seed: [u8; 32] = d
                    .as_slice()
                    .try_into()
                    .map_err(|_| anyhow!("Ed25519 JWK private key must be 32 bytes"))?;
                let key = ed25519_dalek::SigningKey::from_bytes(&seed);
                use ed25519_dalek::pkcs8::EncodePrivateKey;
                Ok(key.to_pkcs8_der()?.as_bytes().to_vec())
            } else {
                let key = ed25519_dalek::VerifyingKey::from_bytes(&point)
                    .map_err(|_| anyhow!("invalid Ed25519 JWK public key"))?;
                use ed25519_dalek::pkcs8::EncodePublicKey;
                Ok(key.to_public_key_der()?.as_bytes().to_vec())
            }
        }
        _ => Err(anyhow!(
            "JWK {} key import is not implemented for this key type",
            if want_private { "private" } else { "public" }
        )),
    }
}

fn crypto_operation(operation: &str, args: &serde_json::Value) -> Result<serde_json::Value> {
    match operation {
        "hmac-sign" => {
            use hmac::Mac;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let hash = args
                .get("hash")
                .and_then(|value| value.as_str())
                .unwrap_or("SHA-256");
            if !hash.eq_ignore_ascii_case("SHA-256") && !hash.eq_ignore_ascii_case("SHA256") {
                return Err(anyhow!("unsupported HMAC hash"));
            }
            let mut mac = <hmac::Hmac<sha2::Sha256> as hmac::KeyInit>::new_from_slice(&key)
                .map_err(|_| anyhow!("invalid HMAC key"))?;
            mac.update(&data);
            Ok(serde_json::json!({ "bytes": mac.finalize().into_bytes().to_vec() }))
        }
        // ECDH. Web Crypto's deriveBits returns the raw shared secret -- the
        // x coordinate of the shared point -- with no KDF applied. Its length
        // is the curve's field size, which is why a null `length` is
        // answerable at all.
        "ecdh-derive" => {
            let private = crypto_bytes(args, "private")?;
            let public = crypto_bytes(args, "public")?;
            let crv = ec_jwk_crv(&describe_key(&private, true)?)?;
            if crv != ec_jwk_crv(&describe_key(&public, false)?)? {
                return Err(anyhow!("ECDH keys are on different curves"));
            }
            macro_rules! derive {
                ($c:ident) => {{
                    use $c::pkcs8::DecodePrivateKey;
                    use $c::pkcs8::DecodePublicKey;
                    let secret = $c::SecretKey::from_pkcs8_der(&private)
                        .map_err(|_| anyhow!("invalid ECDH private key"))?;
                    let point = $c::PublicKey::from_public_key_der(&public)
                        .map_err(|_| anyhow!("invalid ECDH public key"))?;
                    $c::elliptic_curve::ecdh::diffie_hellman(
                        secret.to_nonzero_scalar(),
                        point.as_affine(),
                    )
                    .raw_secret_bytes()
                    .to_vec()
                }};
            }
            Ok(serde_json::json!({ "bytes": ec_curve!(crv, derive) }))
        }
        // X25519 key agreement, the Secure Curves half of `deriveBits`. The
        // secret is the raw 32-byte point with no KDF applied, so it answers
        // a null `length` the same way `ecdh-derive` does for a NIST curve.
        // The two ops stay separate because X25519 has no `namedCurve` and no
        // `elliptic_curve` codec, so nothing in the macro above applies.
        "x25519-derive" => {
            let private = crypto_bytes(args, "private")?;
            let public = crypto_bytes(args, "public")?;
            let secret = x25519_dalek::StaticSecret::from(x25519_material(&private, true)?);
            let point = x25519_dalek::PublicKey::from(x25519_material(&public, false)?);
            let shared = secret.diffie_hellman(&point);
            // A low-order peer point drives the result to all zeroes, which
            // carries none of our scalar: both sides would agree on a secret
            // the attacker also knows. Web Crypto names this failure, so it
            // must not reach the caller as bytes.
            if !shared.was_contributory() {
                return Err(anyhow!("X25519 derived a non-contributory shared secret"));
            }
            Ok(serde_json::json!({ "bytes": shared.as_bytes().to_vec() }))
        }
        "ed25519-sign" => {
            use ed25519_dalek::pkcs8::DecodePrivateKey;
            use ed25519_dalek::Signer;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let key = ed25519_dalek::SigningKey::from_pkcs8_der(&key)
                .map_err(|_| anyhow!("invalid Ed25519 PKCS#8 key"))?;
            Ok(serde_json::json!({ "bytes": key.sign(&data).to_bytes().to_vec() }))
        }
        // JWT verification is the reason these exist: RS256 and ES256 are what
        // token issuers sign with (denoland/celld#124). Both take an SPKI
        // public key, matching `importKey("spki", ...)`.
        // node:crypto's one-shot sign()/verify(). Web Crypto's ops above take
        // raw r||s for ECDSA; Node defaults to DER, so these are separate
        // entry points rather than flags on those.
        "ed25519-verify" => {
            use ed25519_dalek::pkcs8::DecodePublicKey;
            use ed25519_dalek::Verifier;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let key = ed25519_dalek::VerifyingKey::from_public_key_der(&key)
                .map_err(|_| anyhow!("invalid Ed25519 SPKI key"))?;
            let ok = ed25519_dalek::Signature::from_slice(&signature)
                .map(|signature| key.verify(&data, &signature).is_ok())
                .unwrap_or(false);
            Ok(serde_json::json!({ "ok": ok }))
        }
        "rsa-pkcs1-sign" => {
            use rsa::pkcs8::DecodePrivateKey;
            use rsa::signature::{RandomizedSigner, SignatureEncoding};
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key = rsa::PrivateKey::from_pkcs8_der(&key)
                .map_err(|_| anyhow!("invalid RSA private key"))?;
            macro_rules! sign {
                ($hash:ty) => {
                    rsa::pkcs1v15::SigningKey::<$hash>::new(key)
                        // PKCS#1 v1.5 produces the same signature with or
                        // without randomness. The RNG blinds the private-key
                        // operation, so its timing does not expose the key.
                        .try_sign_with_rng(&mut os_rng(), &data)
                        .map_err(|_| anyhow!("RSA signing failed"))?
                        .to_vec()
                };
            }
            let bytes = match hash {
                "SHA-256" => sign!(sha2::Sha256),
                "SHA-384" => sign!(sha2::Sha384),
                "SHA-512" => sign!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA sign hash {other}")),
            };
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        // ECDSA on any NIST curve with the call's hash. Web Crypto's
        // signatures are raw r||s at the curve's field size; Node's are DER
        // by default (`dsaEncoding`).
        "ecdsa-sign" | "ec-sign-der" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let digest = digest_bytes(hash, &data)?;
            let parsed = describe_key(&key, true)?;
            let crv = ec_jwk_crv(&parsed)?;
            macro_rules! sign {
                ($c:ident) => {{
                    use $c::ecdsa::signature::hazmat::PrehashSigner;
                    use $c::pkcs8::DecodePrivateKey;
                    let secret = $c::SecretKey::from_pkcs8_der(&key)
                        .map_err(|_| anyhow!("invalid {crv} PKCS#8 key"))?;
                    let key = $c::ecdsa::SigningKey::from_slice(secret.to_bytes().as_slice())
                        .map_err(|_| anyhow!("invalid {crv} signing key"))?;
                    let digest = ecdsa_prehash(digest, $c::FieldBytes::default().len());
                    let signature: $c::ecdsa::Signature = key
                        .sign_prehash(&digest)
                        .map_err(|_| anyhow!("could not sign with {crv}"))?;
                    if operation == "ecdsa-sign" {
                        signature.to_bytes().to_vec()
                    } else {
                        signature.to_der().as_bytes().to_vec()
                    }
                }};
            }
            Ok(serde_json::json!({ "bytes": ec_curve!(crv, sign) }))
        }
        "ecdsa-verify" | "ec-verify-der" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let digest = digest_bytes(hash, &data)?;
            let parsed = describe_key(&key, false)?;
            let crv = ec_jwk_crv(&parsed)?;
            macro_rules! verify {
                ($c:ident) => {{
                    use $c::ecdsa::signature::hazmat::PrehashVerifier;
                    use $c::elliptic_curve::sec1::ToSec1Point;
                    use $c::pkcs8::DecodePublicKey;
                    let public = $c::PublicKey::from_public_key_der(&key)
                        .map_err(|_| anyhow!("invalid {crv} SPKI key"))?;
                    let point = public.to_sec1_point(false);
                    let key = $c::ecdsa::VerifyingKey::from_sec1_bytes(point.as_bytes())
                        .map_err(|_| anyhow!("invalid {crv} verifying key"))?;
                    let digest = ecdsa_prehash(digest, $c::FieldBytes::default().len());
                    // A malformed signature is a failed verification, not an
                    // error.
                    let signature = if operation == "ecdsa-verify" {
                        $c::ecdsa::Signature::from_slice(&signature).ok()
                    } else {
                        $c::ecdsa::DerSignature::try_from(signature.as_slice())
                            .ok()
                            .and_then(|signature| $c::ecdsa::Signature::try_from(signature).ok())
                    };
                    signature
                        .map(|signature| key.verify_prehash(&digest, &signature).is_ok())
                        .unwrap_or(false)
                }};
            }
            let ok = ec_curve!(crv, verify);
            Ok(serde_json::json!({ "ok": ok }))
        }
        "rsa-pkcs1-verify" => {
            use rsa::signature::Verifier;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256")
                .to_string();
            let key =
                rsa_public_key_from_spki(&key).map_err(|_| anyhow!("invalid RSA SPKI key"))?;
            macro_rules! verify {
                ($hash:ty) => {{
                    let key = rsa::pkcs1v15::VerifyingKey::<$hash>::new(key);
                    rsa::pkcs1v15::Signature::from_bytes_with_max_len(
                        signature.as_slice(),
                        RSA_MAX_MODULUS_BITS / 8,
                    )
                    .map(|signature| key.verify(&data, &signature).is_ok())
                    .unwrap_or(false)
                }};
            }
            let ok = match hash.as_str() {
                "SHA-256" => verify!(sha2::Sha256),
                "SHA-384" => verify!(sha2::Sha384),
                "SHA-512" => verify!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA verify hash {other}")),
            };
            Ok(serde_json::json!({ "ok": ok }))
        }
        // RSA-PSS. Signing takes the caller's salt length (the spec makes it
        // an explicit parameter). Verification checks the salt length it is
        // given, and recovers it from the signature when none is given,
        // which accepts every salt the signer could legally have used.
        "rsa-pss-sign" => {
            use rsa::pkcs8::DecodePrivateKey;
            use rsa::signature::RandomizedSigner;
            use rsa::signature::SignatureEncoding;
            use rsa::traits::PublicKeyParts;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let salt_len = args
                .get("saltLength")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| anyhow!("RSA-PSS needs a saltLength"))?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key = rsa::PrivateKey::from_pkcs8_der(&key)
                .map_err(|_| anyhow!("InvalidAccessError: invalid RSA private key"))?;
            // A salt the modulus cannot hold is refused before the signer
            // allocates it or asserts on it.
            let max = pss_max_salt_len(key.n().bit_width_vartime(), hash)?;
            if salt_len > max {
                return Err(anyhow!(
                    "OperationError: RSA-PSS saltLength {salt_len} is larger than the {max} this key allows"
                ));
            }
            let salt_len = salt_len as usize;
            macro_rules! sign {
                ($hash:ty) => {
                    rsa::pss::SigningKey::<$hash>::new_with_salt_len(key, salt_len)
                        .try_sign_with_rng(&mut os_rng(), &data)
                        .map_err(|_| anyhow!("RSA signing failed"))?
                        .to_vec()
                };
            }
            let bytes = match hash {
                "SHA-256" => sign!(sha2::Sha256),
                "SHA-384" => sign!(sha2::Sha384),
                "SHA-512" => sign!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA sign hash {other}")),
            };
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        "rsa-pss-verify" => {
            use rsa::signature::Verifier;
            use rsa::traits::PublicKeyParts;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let signature = crypto_bytes(args, "signature")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256")
                .to_string();
            let salt_len = args.get("saltLength").and_then(serde_json::Value::as_u64);
            let key =
                rsa_public_key_from_spki(&key).map_err(|_| anyhow!("invalid RSA SPKI key"))?;
            // No signature carries a salt longer than the modulus allows, and
            // a modulus too small for the hash holds no signature at all.
            // Only an unsupported hash is an error.
            let max = match pss_max_salt_len(key.n().bit_width_vartime(), &hash) {
                Ok(max) => Some(max),
                Err(error) if error.to_string().starts_with("NotSupportedError") => {
                    return Err(error);
                }
                Err(_) => None,
            };
            let salt_len = match (salt_len, max) {
                (Some(_), None) => return Ok(serde_json::json!({ "ok": false })),
                (Some(len), Some(max)) if len > max => {
                    return Ok(serde_json::json!({ "ok": false }));
                }
                (other, _) => other.map(|len| len as usize),
            };
            macro_rules! verify {
                ($hash:ty) => {{
                    let key = match salt_len {
                        Some(len) => rsa::pss::VerifyingKey::<$hash>::new_with_salt_len(key, len),
                        None => rsa::pss::VerifyingKey::<$hash>::new_with_auto_salt_len(key),
                    };
                    rsa::pss::Signature::from_bytes_with_max_len(
                        signature.as_slice(),
                        RSA_MAX_MODULUS_BITS / 8,
                    )
                    .map(|signature| key.verify(&data, &signature).is_ok())
                    .unwrap_or(false)
                }};
            }
            let ok = match hash.as_str() {
                "SHA-256" => verify!(sha2::Sha256),
                "SHA-384" => verify!(sha2::Sha384),
                "SHA-512" => verify!(sha2::Sha512),
                other => return Err(anyhow!("unsupported RSA verify hash {other}")),
            };
            Ok(serde_json::json!({ "ok": ok }))
        }
        "rsa-oaep-encrypt" => {
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let label = crypto_bytes(args, "label")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key =
                rsa_public_key_from_spki(&key).map_err(|_| anyhow!("invalid RSA public key"))?;
            let bytes = with_oaep!(hash, label, |padding| key.encrypt(
                &mut os_rng(),
                padding,
                &data
            )?);
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        "rsa-oaep-decrypt" => {
            use rsa::pkcs8::DecodePrivateKey;
            let key = crypto_bytes(args, "key")?;
            let data = crypto_bytes(args, "data")?;
            let label = crypto_bytes(args, "label")?;
            let hash = args
                .get("hash")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("SHA-256");
            let key = rsa::PrivateKey::from_pkcs8_der(&key)
                .map_err(|_| anyhow!("invalid RSA private key"))?;
            // The plain decrypt API omits RSA blinding. Use the randomized
            // API so repeated attacker-controlled ciphertexts do not expose
            // the private key through operation timing.
            let bytes = with_oaep!(hash, label, |padding| key.decrypt_blinded(
                &mut os_rng(),
                padding,
                &data
            )?);
            Ok(serde_json::json!({ "bytes": bytes }))
        }
        // `createPublicKey` / `createPrivateKey`. Accepts every input shape
        // Node does — PEM, bare DER with a stated structure, or a JWK — and
        // answers with one normalized DER plus what Node reports as
        // `asymmetricKeyType` and `asymmetricKeyDetails`.
        "asym-key-import" => {
            let format = args
                .get("format")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("pem");
            let want_private = args
                .get("visibility")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|visibility| visibility == "private");
            // Web Crypto's import has its own rules for the size and exponent of
            // an RSA key; the `node:crypto` importer keeps its own.
            let webcrypto = args
                .get("webcrypto")
                .and_then(|webcrypto| webcrypto.get("strict"))
                .and_then(serde_json::Value::as_bool);

            let (der, is_private) = if format == "jwk" {
                let jwk = args.get("key").ok_or_else(|| anyhow!("missing JWK"))?;
                (key_from_jwk(jwk, want_private, webcrypto)?, want_private)
            } else if format == "raw" {
                // Web Crypto's `raw` format for the Secure Curves: a public
                // key is its 32-byte point, with no structure around it. The
                // curve therefore cannot be read off the bytes and arrives in
                // `type`. Only a public key has a `raw` form, so `visibility`
                // is not consulted.
                let key = crypto_bytes(args, "key")?;
                let curve = args
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                let point = || -> Result<[u8; 32]> {
                    key.as_slice()
                        .try_into()
                        .map_err(|_| anyhow!("a {curve} raw public key must be 32 bytes"))
                };
                let der = match curve {
                    "X25519" => x25519_spki(&point()?),
                    "Ed25519" => {
                        let point = point()?;
                        use ed25519_dalek::pkcs8::EncodePublicKey;
                        // Unlike X25519, an Ed25519 point has to decompress
                        // to a curve point, so a bad one fails here.
                        ed25519_dalek::VerifyingKey::from_bytes(&point)
                            .map_err(|_| anyhow!("invalid Ed25519 public key"))?
                            .to_public_key_der()?
                            .as_bytes()
                            .to_vec()
                    }
                    // An EC public key is the uncompressed point
                    // `0x04 || X || Y`. A compressed point is a different,
                    // valid encoding that celld does not read, so it is
                    // refused by name rather than reported as off the curve.
                    "P-256" | "P-384" | "P-521" => {
                        macro_rules! import {
                            ($c:ident) => {{
                                use $c::pkcs8::EncodePublicKey;
                                match key.first() {
                                    Some(2 | 3) => {
                                        return Err(anyhow!(
                                            "NotSupportedError: compressed EC points are not \
                                             supported; use the uncompressed 0x04 form"
                                        ))
                                    }
                                    Some(4) => {}
                                    _ => {
                                        return Err(anyhow!(
                                            "DataError: a {curve} raw public key is the \
                                             uncompressed point"
                                        ))
                                    }
                                }
                                $c::PublicKey::from_sec1_bytes(&key)
                                    .map_err(|_| {
                                        anyhow!(
                                            "DataError: the point is not a valid {curve} \
                                             point"
                                        )
                                    })?
                                    .to_public_key_der()?
                                    .as_bytes()
                                    .to_vec()
                            }};
                        }
                        ec_curve!(curve, import)
                    }
                    other => return Err(anyhow!("cannot import a raw {other} key")),
                };
                (der, false)
            } else {
                let key = crypto_bytes(args, "key")?;
                check_key_length(key.len(), format == "pem")?;
                let stated = args.get("type").and_then(serde_json::Value::as_str);
                let passphrase = args
                    .get("passphrase")
                    .filter(|value| !value.is_null())
                    .map(|_| crypto_bytes(args, "passphrase"))
                    .transpose()?;
                if format == "pem" {
                    let text = std::str::from_utf8(&key)
                        .map_err(|_| anyhow!("PEM key is not valid UTF-8"))?;
                    if text.contains("ENCRYPTED PRIVATE KEY") {
                        let passphrase = passphrase
                            .ok_or_else(|| anyhow!("Passphrase required for encrypted key"))?;
                        let (label, document) = rsa::pkcs8::Document::from_pem(text)
                            .map_err(|_| anyhow!("Failed to decrypt private key"))?;
                        anyhow::ensure!(
                            label == "ENCRYPTED PRIVATE KEY",
                            "Failed to decrypt private key"
                        );
                        (decrypt_pkcs8(document.as_bytes(), &passphrase)?, true)
                    } else {
                        let (label, document) = rsa::pkcs8::Document::from_pem(text)
                            .map_err(|_| anyhow!("invalid PEM key"))?;
                        normalize_key(document.as_bytes(), pem_structure(label)?)?
                    }
                } else if pkcs8::EncryptedPrivateKeyInfoRef::try_from(key.as_slice()).is_ok() {
                    // An encrypted PKCS#8 blob is its own structure, so it is
                    // recognized before the sniffer runs: the sniffer would
                    // read it as an unknown key and report a parse failure
                    // rather than a missing or wrong passphrase.
                    let passphrase = passphrase
                        .ok_or_else(|| anyhow!("Passphrase required for encrypted key"))?;
                    (decrypt_pkcs8(&key, &passphrase)?, true)
                } else {
                    (
                        normalize_key_sniffing(&key, stated, want_private)?,
                        want_private,
                    )
                }
            };

            if is_private != want_private {
                return Err(anyhow!(
                    "expected a {} key, got a {} key",
                    if want_private { "private" } else { "public" },
                    if is_private { "private" } else { "public" }
                ));
            }
            let parsed = describe_key(&der, is_private)?;
            if let (Some(strict), true) = (webcrypto, format != "jwk" && parsed.kind == "rsa") {
                use rsa::pkcs8::DecodePrivateKey;
                use rsa::traits::PublicKeyParts;
                let (n, e) = if is_private {
                    let key = rsa::PrivateKey::from_pkcs8_der(&der)?;
                    (key.n().as_ref().clone(), key.e().clone())
                } else {
                    let key = rsa_public_key_from_spki(&der)?;
                    (key.n().as_ref().clone(), key.e().clone())
                };
                // BoringSSL reads no RSA document whose modulus is under 512 bits, so
                // workerd calls such a key malformed before it asks about its size.
                if n.bit_width_vartime() < 512 {
                    return Err(anyhow!("Failed to parse the RSA key"));
                }
                validate_rsa_jwk_params(&n, &e, strict)?;
            }
            Ok(serde_json::json!({
                "keyType": parsed.kind,
                "der": parsed.der,
                "details": parsed.details,
            }))
        }
        // `createPublicKey(privateKeyObject)`: derive the public half from an
        // already-normalized PKCS#8 key, so the caller never re-parses.
        "asym-key-public-from-private" => {
            use rsa::pkcs8::EncodePublicKey;
            let der = crypto_bytes(args, "der")?;
            let parsed = describe_key(&der, true)?;
            let public = match parsed.kind {
                "rsa" => {
                    use rsa::pkcs8::DecodePrivateKey;
                    let key = rsa::PrivateKey::from_pkcs8_der(&der)
                        .map_err(|_| anyhow!("invalid RSA private key"))?;
                    rsa::PublicKey::from(&key)
                        .to_public_key_der()?
                        .as_bytes()
                        .to_vec()
                }
                "ec" => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! public_from_private {
                        ($c:ident) => {{
                            use $c::pkcs8::DecodePrivateKey;
                            let key = $c::SecretKey::from_pkcs8_der(&der)
                                .map_err(|_| anyhow!("invalid {crv} private key"))?;
                            key.public_key().to_public_key_der()?.as_bytes().to_vec()
                        }};
                    }
                    ec_curve!(crv, public_from_private)
                }
                "ed25519" => {
                    use ed25519_dalek::pkcs8::DecodePrivateKey;
                    use ed25519_dalek::pkcs8::EncodePublicKey;
                    let key = ed25519_dalek::SigningKey::from_pkcs8_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 private key"))?;
                    key.verifying_key().to_public_key_der()?.as_bytes().to_vec()
                }
                "x25519" => {
                    let secret = x25519_dalek::StaticSecret::from(x25519_material(&der, true)?);
                    x25519_spki(x25519_dalek::PublicKey::from(&secret).as_bytes())
                }
                other => return Err(anyhow!("cannot derive a public key for {other}")),
            };
            let parsed = describe_key(&public, false)?;
            Ok(serde_json::json!({
                "keyType": parsed.kind,
                "der": parsed.der,
                "details": parsed.details,
            }))
        }
        // `generateKeyPairSync`. Answers in the same normalized encodings as
        // import — PKCS#8 and SPKI — so the two paths share everything
        // downstream.
        "asym-key-generate" => {
            use ed25519_dalek::pkcs8::EncodePublicKey as _;
            use p256::pkcs8::EncodePrivateKey as _;
            let kind = args
                .get("type")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| anyhow!("missing key type"))?;
            let mut rng = os_rng();
            let (private, public) = match kind {
                "rsa" => {
                    let bits = args
                        .get("modulusLength")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or_else(|| anyhow!("missing modulusLength"))?
                        as usize;
                    anyhow::ensure!(
                        bits <= RSA_MAX_MODULUS_BITS,
                        "modulusLength {bits} is over {RSA_MAX_MODULUS_BITS}"
                    );
                    let mut key = rsa::PrivateKey::new(&mut rng, bits)?;
                    key.precompute()?;
                    let public = rsa::PublicKey::from(&key);
                    (
                        key.to_pkcs8_der()?.as_bytes().to_vec(),
                        public.to_public_key_der()?.as_bytes().to_vec(),
                    )
                }
                "ec" => {
                    // The JS layer maps Node's curve aliases and rejects
                    // anything not in EC_CURVES before reaching here.
                    let crv = args
                        .get("namedCurve")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("P-256");
                    macro_rules! generate {
                        ($c:ident) => {{
                            let key =
                                <$c::SecretKey as $c::elliptic_curve::Generate>::generate_from_rng(
                                    &mut rng,
                                );
                            (
                                $c::pkcs8::EncodePrivateKey::to_pkcs8_der(&key)?
                                    .as_bytes()
                                    .to_vec(),
                                $c::pkcs8::EncodePublicKey::to_public_key_der(&key.public_key())?
                                    .as_bytes()
                                    .to_vec(),
                            )
                        }};
                    }
                    ec_curve!(crv, generate)
                }
                "ed25519" => {
                    use ed25519_dalek::pkcs8::EncodePrivateKey as _;
                    let key = ed25519_dalek::SigningKey::generate(&mut rng);
                    (
                        key.to_pkcs8_der()?.as_bytes().to_vec(),
                        key.verifying_key().to_public_key_der()?.as_bytes().to_vec(),
                    )
                }
                "x25519" => {
                    let secret = x25519_dalek::StaticSecret::random_from_rng(&mut rng);
                    let public = x25519_dalek::PublicKey::from(&secret);
                    (
                        x25519_pkcs8(&secret.to_bytes()),
                        x25519_spki(public.as_bytes()),
                    )
                }
                other => return Err(anyhow!("cannot generate a {other} key pair")),
            };
            let described = describe_key(&private, true)?;
            Ok(serde_json::json!({
                "keyType": described.kind,
                "privateDer": private,
                "publicDer": public,
                "details": described.details,
            }))
        }
        // Re-encode a normalized key into one of Node's export structures.
        // Import converts every structure *to* PKCS#8/SPKI; this is the
        // inverse, and `generateKeyPairSync`'s encoding options need it.
        "asym-key-reencode" => {
            use rsa::pkcs1::EncodeRsaPrivateKey as _;
            use rsa::pkcs1::EncodeRsaPublicKey as _;
            let der = crypto_bytes(args, "der")?;
            let private = args
                .get("visibility")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|visibility| visibility == "private");
            let structure = args
                .get("type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(if private { "pkcs8" } else { "spki" });
            let described = describe_key(&der, private)?;
            // A passphrase turns the export into encrypted PKCS#8, whatever
            // structure was asked for -- that is the only structure the
            // encryption wrapper defines.
            if let Some(passphrase) = args
                .get("passphrase")
                .filter(|value| !value.is_null())
                .map(|_| crypto_bytes(args, "passphrase"))
                .transpose()?
            {
                if !private {
                    return Err(anyhow!("only a private key can be encrypted"));
                }
                let info = pkcs8::PrivateKeyInfoRef::try_from(der.as_slice())
                    .map_err(|_| anyhow!("invalid PKCS#8 private key"))?;
                let cipher = args
                    .get("cipher")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| anyhow!("an encrypted export needs a cipher"))?;
                use rand::RngCore as _;
                let mut salt = [0u8; PBES2_SALT_LEN];
                let mut iv = [0u8; 16];
                rand::rngs::OsRng.fill_bytes(&mut salt);
                rand::rngs::OsRng.fill_bytes(&mut iv);
                let params = pbes2_parameters(cipher, &salt, iv)?;
                let document = info
                    .encrypt_with_params(params, &passphrase)
                    .map_err(|_| anyhow!("could not encrypt the private key"))?;
                let pem = args
                    .get("format")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|format| format == "pem");
                return Ok(if pem {
                    serde_json::json!({
                        "pem": pem_wrap("ENCRYPTED PRIVATE KEY", document.as_bytes()),
                    })
                } else {
                    serde_json::json!({ "der": document.as_bytes() })
                });
            }
            let (label, bytes) = match (structure, described.kind) {
                ("pkcs8", _) => ("PRIVATE KEY", der.clone()),
                ("spki", _) => ("PUBLIC KEY", der.clone()),
                ("pkcs1", "rsa") if private => {
                    use rsa::pkcs8::DecodePrivateKey;
                    let key = rsa::PrivateKey::from_pkcs8_der(&der)?;
                    ("RSA PRIVATE KEY", key.to_pkcs1_der()?.as_bytes().to_vec())
                }
                ("pkcs1", "rsa") => {
                    let key = rsa_public_key_from_spki(&der)?;
                    ("RSA PUBLIC KEY", key.to_pkcs1_der()?.as_bytes().to_vec())
                }
                // With the curve named in `parameters`, as OpenSSL writes it:
                // a SEC1 key does not otherwise say which curve it is on.
                ("sec1", "ec") if private => {
                    use sec1::der::Encode as _;
                    let crv = ec_jwk_crv(&described)?;
                    let oid = EC_CURVES
                        .iter()
                        .find(|(.., name)| *name == crv)
                        .map(|(oid, ..)| *oid)
                        .ok_or_else(|| anyhow!("unsupported EC curve {crv}"))?;
                    macro_rules! sec1 {
                        ($c:ident) => {{
                            use $c::elliptic_curve::sec1::ToSec1Point;
                            use $c::pkcs8::DecodePrivateKey;
                            let key = $c::SecretKey::from_pkcs8_der(&der)?;
                            let private = key.to_bytes();
                            let public = key.public_key().to_sec1_point(false);
                            sec1::EcPrivateKey {
                                private_key: &private,
                                parameters: Some(sec1::EcParameters::NamedCurve(oid)),
                                public_key: Some(public.as_bytes()),
                            }
                            .to_der()?
                        }};
                    }
                    ("EC PRIVATE KEY", ec_curve!(crv, sec1))
                }
                (structure, kind) => {
                    return Err(anyhow!("cannot export a {kind} key as {structure}"))
                }
            };
            let pem = args
                .get("format")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|format| format == "pem");
            if pem {
                Ok(serde_json::json!({ "pem": pem_wrap(label, &bytes) }))
            } else {
                Ok(serde_json::json!({ "der": bytes }))
            }
        }
        // The inverse of the `raw` import above: the 32-byte point inside an
        // Ed25519 or X25519 SPKI document, or an EC key's uncompressed point. Web Crypto's `raw` export of a
        // Secure Curves public key is those bytes, not the document holding
        // them, and a peer that receives 44 bytes of SPKI where it expects a
        // point fails far from here.
        "asym-key-raw-public" => {
            let der = crypto_bytes(args, "der")?;
            let parsed = describe_key(&der, false)?;
            let point = match parsed.kind {
                "x25519" => x25519_material(&der, false)?.to_vec(),
                "ed25519" => {
                    use ed25519_dalek::pkcs8::DecodePublicKey;
                    ed25519_dalek::VerifyingKey::from_public_key_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 public key"))?
                        .to_bytes()
                        .to_vec()
                }
                "ec" => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! export {
                        ($c:ident) => {{
                            use $c::elliptic_curve::sec1::ToSec1Point;
                            use $c::pkcs8::DecodePublicKey;
                            $c::PublicKey::from_public_key_der(&der)?
                                .to_sec1_point(false)
                                .as_bytes()
                                .to_vec()
                        }};
                    }
                    ec_curve!(crv, export)
                }
                other => return Err(anyhow!("cannot export a {other} key as raw")),
            };
            Ok(serde_json::json!({ "bytes": point }))
        }
        // Export a normalized key back out. `jwk` is the shape `toCryptoKey`
        // and Node's `export({format:"jwk"})` both want.
        "asym-key-export" => {
            let der = crypto_bytes(args, "der")?;
            let private = args
                .get("visibility")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|visibility| visibility == "private");
            let parsed = describe_key(&der, private)?;
            let jwk = match (parsed.kind, private) {
                ("rsa", false) => {
                    use rsa::traits::PublicKeyParts;
                    let key = rsa_public_key_from_spki(&der)?;
                    serde_json::json!({
                        "kty": "RSA",
                        "n": rsa_jwk_encode(key.n()),
                        "e": rsa_jwk_encode(key.e()),
                    })
                }
                ("rsa", true) => {
                    use rsa::pkcs8::DecodePrivateKey;
                    use rsa::traits::{PrivateKeyParts, PublicKeyParts};
                    let key = rsa::PrivateKey::from_pkcs8_der(&der)?;
                    // The CRT parameters are part of the JWK, not an
                    // optimization detail: Node emits all of dp, dq and qi.
                    let missing = || anyhow!("RSA key has no CRT parameters");
                    serde_json::json!({
                        "kty": "RSA",
                        "n": rsa_jwk_encode(key.n()),
                        "e": rsa_jwk_encode(key.e()),
                        "d": rsa_jwk_encode(key.d()),
                        "p": rsa_jwk_encode(&key.primes()[0]),
                        "q": rsa_jwk_encode(&key.primes()[1]),
                        "dp": rsa_jwk_encode(key.dp().ok_or_else(missing)?),
                        "dq": rsa_jwk_encode(key.dq().ok_or_else(missing)?),
                        "qi": rsa_jwk_encode(&key.crt_coefficient().ok_or_else(missing)?),
                    })
                }
                ("ec", false) => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! export {
                        ($c:ident) => {{
                            use $c::elliptic_curve::sec1::ToSec1Point;
                            use $c::pkcs8::DecodePublicKey;
                            let key = $c::PublicKey::from_public_key_der(&der)?;
                            let point = key.to_sec1_point(false);
                            serde_json::json!({
                                "kty": "EC",
                                "crv": crv,
                                "x": base64url(point.x().ok_or_else(|| anyhow!("no x"))?),
                                "y": base64url(point.y().ok_or_else(|| anyhow!("no y"))?),
                            })
                        }};
                    }
                    ec_curve!(crv, export)
                }
                ("ec", true) => {
                    let crv = ec_jwk_crv(&parsed)?;
                    macro_rules! export {
                        ($c:ident) => {{
                            use $c::elliptic_curve::sec1::ToSec1Point;
                            use $c::pkcs8::DecodePrivateKey;
                            let key = $c::SecretKey::from_pkcs8_der(&der)?;
                            let point = key.public_key().to_sec1_point(false);
                            serde_json::json!({
                                "kty": "EC",
                                "crv": crv,
                                "x": base64url(point.x().ok_or_else(|| anyhow!("no x"))?),
                                "y": base64url(point.y().ok_or_else(|| anyhow!("no y"))?),
                                "d": base64url(&key.to_bytes()),
                            })
                        }};
                    }
                    ec_curve!(crv, export)
                }
                ("x25519", _) => {
                    let raw = x25519_material(&der, private)?;
                    let mut jwk = serde_json::json!({ "kty": "OKP", "crv": "X25519" });
                    if private {
                        let secret = x25519_dalek::StaticSecret::from(raw);
                        jwk["x"] = serde_json::Value::String(base64url(
                            x25519_dalek::PublicKey::from(&secret).as_bytes(),
                        ));
                        jwk["d"] = serde_json::Value::String(base64url(&raw));
                    } else {
                        jwk["x"] = serde_json::Value::String(base64url(&raw));
                    }
                    jwk
                }
                ("ed25519", false) => {
                    use ed25519_dalek::pkcs8::DecodePublicKey;
                    let key = ed25519_dalek::VerifyingKey::from_public_key_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 public key"))?;
                    serde_json::json!({
                        "kty": "OKP",
                        "crv": "Ed25519",
                        "x": base64url(key.as_bytes()),
                    })
                }
                ("ed25519", true) => {
                    use ed25519_dalek::pkcs8::DecodePrivateKey;
                    let key = ed25519_dalek::SigningKey::from_pkcs8_der(&der)
                        .map_err(|_| anyhow!("invalid Ed25519 private key"))?;
                    serde_json::json!({
                        "kty": "OKP",
                        "crv": "Ed25519",
                        "x": base64url(key.verifying_key().as_bytes()),
                        "d": base64url(&key.to_bytes()),
                    })
                }
                ("dsa", _) => return Err(anyhow!("Key type is invalid for JWK export")),
                (other, _) => return Err(anyhow!("cannot export {other} as JWK")),
            };
            Ok(serde_json::json!({
                "keyType": parsed.kind,
                "jwk": jwk,
                "details": parsed.details,
            }))
        }
        _ => Err(anyhow!("unsupported crypto operation")),
    }
}

pub(super) fn op_crypto_operation(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let operation = args.get(0).to_rust_string_lossy(scope);
    // An undecodable argument used to become `Value::Null`, and the operation
    // then ran against it. Every field lookup missed, so the caller was told
    // its key bytes were invalid when the real fault was the argument object
    // itself. Name the argument instead.
    let input: serde_json::Value =
        match serde_json::from_str(&args.get(1).to_rust_string_lossy(scope)) {
            Ok(input) => input,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!("crypto: the argument object is not JSON: {error}"),
                )
            }
        };
    match crypto_operation(&operation, &input) {
        Ok(value) => {
            let json = value.to_string();
            return_string(scope, &mut rv, &json);
        }
        Err(error) => {
            let message = super::v8_strings::message_string(scope, &format!("crypto: {error}"));
            let exception = v8::Exception::error(scope, message);
            scope.throw_exception(exception);
        }
    }
}

/// Fill an existing integer typed array in-place. JS performs the WebCrypto
/// type and 65,536-byte quota checks before entering this host op.
pub(super) fn op_webcrypto_random(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(args.get(0)) else {
        return;
    };
    let Some(buffer) = view.buffer(scope) else {
        return;
    };
    let store = buffer.get_backing_store();
    let offset = view.byte_offset();
    let len = view.byte_length();
    let bytes = unsafe {
        std::slice::from_raw_parts_mut(store[offset..offset + len].as_ptr() as *mut u8, len)
    };
    if getrandom::fill(bytes).is_err() {
        let message = v8::String::new(scope, "secure random generation failed").unwrap();
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
    }
}

// `crc::Crc::new` builds a 256-entry lookup table by value — 1 KiB for a
// `Crc<u32>`, 2 KiB for a `Crc<u64>`. Constructed inside `op_webcrypto_digest`,
// that table is rebuilt for every chunk an S3-uploading Worker checksums
// through `DigestStream`. `Crc::new` is a `const fn`, so a `static` initializer
// is a const context and the table is built at compile time instead. A
// `LazyLock` would also hoist the build out of the call, but it adds an atomic
// guard check to every use that a plain `static` does not need.
static CRC32: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
static CRC32C: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI);
static CRC64NVME: crc::Crc<u64> = crc::Crc::<u64>::new(&crc::CRC_64_NVME);

/// WebCrypto digest: (algorithm, ArrayBufferView) -> Uint8Array.
pub(super) fn op_webcrypto_digest(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    use sha2::Digest;
    let algorithm = args.get(0).to_rust_string_lossy(scope).to_ascii_uppercase();
    let Some(bytes) = view_bytes(args.get(1)) else {
        return;
    };
    let digest = match algorithm.as_str() {
        "MD5" => md5::Md5::digest(&bytes).to_vec(),
        // Not digests, but DigestStream accepts them: the AWS SDKs and S3
        // checksum with these, so a Worker computing an upload checksum
        // needs them. Big-endian, as the checksum headers carry them.
        "CRC32" => CRC32.checksum(&bytes).to_be_bytes().to_vec(),
        "CRC32C" => CRC32C.checksum(&bytes).to_be_bytes().to_vec(),
        "CRC64NVME" => CRC64NVME.checksum(&bytes).to_be_bytes().to_vec(),
        "SHA-1" => sha1::Sha1::digest(&bytes).to_vec(),
        "SHA-224" => sha2::Sha224::digest(&bytes).to_vec(),
        "SHA-256" => sha2::Sha256::digest(&bytes).to_vec(),
        "SHA-384" => sha2::Sha384::digest(&bytes).to_vec(),
        "SHA-512" => sha2::Sha512::digest(&bytes).to_vec(),
        _ => return,
    };
    webcrypto_return_bytes(scope, rv, &digest);
}

// Signing and verification must accept the same HMAC hashes. Separate match
// tables let MD5 and SHA-224 reach signing while verification returned no JS
// value, so keep the set in one dispatcher and supply only the operation.
macro_rules! dispatch_hmac_digest {
    ($name:expr, $operation:ident) => {
        match $name {
            "MD5" => $operation!(md5::Md5),
            "SHA-1" => $operation!(sha1::Sha1),
            "SHA-224" => $operation!(sha2::Sha224),
            "SHA-256" => $operation!(sha2::Sha256),
            "SHA-384" => $operation!(sha2::Sha384),
            "SHA-512" => $operation!(sha2::Sha512),
            _ => return,
        }
    };
}

pub(super) fn op_webcrypto_hmac_sign(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    use hmac::Mac;
    let algorithm = args.get(0).to_rust_string_lossy(scope).to_ascii_uppercase();
    let Some(key) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(data) = view_bytes(args.get(2)) else {
        return;
    };
    macro_rules! sign {
        ($digest:ty) => {{
            let Ok(mut mac) = <hmac::Hmac<$digest> as hmac::KeyInit>::new_from_slice(&key) else {
                return;
            };
            mac.update(&data);
            mac.finalize().into_bytes().to_vec()
        }};
    }
    let signature = dispatch_hmac_digest!(algorithm.as_str(), sign);
    webcrypto_return_bytes(scope, rv, &signature);
}

/// The most bytes one PBKDF2 call derives: 1 MiB, far past any key a caller
/// uses and small enough that a direct call cannot ask for gigabytes.
const MAX_KDF_OUTPUT: usize = 1 << 20;

/// PBKDF2 (RFC 2898) for node:crypto, over the `pbkdf2` crate.
///
/// This was a hand-rolled loop, justified in its own comment as avoiding an
/// extra dependency. That justification was false: `pbkdf2` already reaches
/// this build through `pkcs5`, which this file uses for encrypted PKCS#8, so
/// the crate was compiled either way and only the `Cargo.toml` line was
/// missing. The loop re-derived the HMAC key schedule from the password and
/// allocated a `Vec` on every one of the 100,000-plus iterations a real
/// caller asks for; the crate primes one HMAC and clones the primed state per
/// iteration, which is about twice as fast.
fn pbkdf2_kdf<D: hmac::EagerHash>(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    keylen: usize,
) -> Vec<u8> {
    let mut out = vec![0u8; keylen];
    pbkdf2::pbkdf2_hmac::<D>(password, salt, iterations, &mut out);
    out
}

/// HKDF (RFC 5869) for node:crypto, over the `hkdf` crate, which reaches this
/// build through `elliptic-curve` for the same reason.
///
/// `None` means the caller asked for more than the 255×hashLen RFC 5869
/// defines. The hand-rolled version counted output blocks in a `u8` starting
/// at 1 and trusted a comment saying the JS layer capped the length. The cap
/// is real — `getHkdf` in `node_crypto.js` throws a `RangeError` above
/// 255×hashLen — but it admits exactly 255×hashLen, and the old loop
/// incremented the counter once more after emitting block 255. So an ordinary
/// `hkdfSync(hash, ikm, salt, info, 255 * hashLen)` overflowed the counter: a
/// panic under `debug-assertions`, and a silent wrap without them. Returning
/// the length check from the KDF instead of asserting it in a doc comment
/// keeps the ops correct whatever JS does, which matters because the ops are
/// own properties of the user's `globalThis` and only non-enumerable.
fn hkdf_kdf<D: hmac::EagerHash>(
    ikm: &[u8],
    salt: &[u8],
    info: &[u8],
    length: usize,
) -> Option<Vec<u8>> {
    if length > 255 * <D as hmac::digest::OutputSizeUser>::output_size() {
        return None;
    }
    let mut out = vec![0u8; length];
    hkdf::Hkdf::<D>::new(Some(salt), ikm)
        .expand(info, &mut out)
        .ok()?;
    Some(out)
}

/// Routes a digest name to a KDF instantiated over that digest. `None` is an
/// unknown name, which leaves the calling op's return value unset. This list
/// must stay equal to `getHashes()` in `node_crypto.js`: that function is
/// what the JS layer validates a caller's digest name against, so a name it
/// advertises but this macro omits becomes an `undefined` return.
macro_rules! dispatch_digest {
    ($name:expr, $fn:ident, ($($arg:expr),*)) => {
        match $name {
            "MD5" => Some($fn::<md5::Md5>($($arg),*)),
            "SHA-1" => Some($fn::<sha1::Sha1>($($arg),*)),
            "SHA-224" => Some($fn::<sha2::Sha224>($($arg),*)),
            "SHA-256" => Some($fn::<sha2::Sha256>($($arg),*)),
            "SHA-384" => Some($fn::<sha2::Sha384>($($arg),*)),
            "SHA-512" => Some($fn::<sha2::Sha512>($($arg),*)),
            _ => None,
        }
    };
}

/// `$$pbkdf2(algorithm, password, salt, iterations, keylen)` -> Uint8Array
pub(super) fn op_node_pbkdf2(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let algorithm = args.get(0).to_rust_string_lossy(scope);
    let Some(password) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(salt) = view_bytes(args.get(2)) else {
        return;
    };
    let iterations = args.get(3).uint32_value(scope).unwrap_or(0).max(1);
    let keylen = args.get(4).uint32_value(scope).unwrap_or(0) as usize;
    if keylen > MAX_KDF_OUTPUT {
        throw_range_error(
            scope,
            &format!("PBKDF2 output of {keylen} bytes exceeds the limit of {MAX_KDF_OUTPUT}"),
        );
        return;
    }
    let out = dispatch_digest!(
        algorithm.as_str(),
        pbkdf2_kdf,
        (&password, &salt, iterations, keylen)
    );
    if let Some(out) = out {
        webcrypto_return_bytes(scope, rv, &out);
    }
}

/// `$$hkdf(algorithm, ikm, salt, info, length)` -> Uint8Array
pub(super) fn op_node_hkdf(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let algorithm = args.get(0).to_rust_string_lossy(scope);
    let Some(ikm) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(salt) = view_bytes(args.get(2)) else {
        return;
    };
    let Some(info) = view_bytes(args.get(3)) else {
        return;
    };
    let length = args.get(4).uint32_value(scope).unwrap_or(0) as usize;
    // The outer `Option` is an unknown digest, the inner one is a length above
    // 255xhashLen. Both leave the return value unset, which is what every
    // other reject in these ops does.
    let out = dispatch_digest!(algorithm.as_str(), hkdf_kdf, (&ikm, &salt, &info, length));
    if let Some(Some(out)) = out {
        webcrypto_return_bytes(scope, rv, &out);
    }
}

/// Why scrypt refused its parameters. The two cases carry the wording Node
/// gives each, so `$$scrypt` reports which one and the JS layer builds the
/// error.
#[derive(Debug, PartialEq, Eq)]
enum ScryptRefusal {
    /// `N` is below 2 or not a power of two, which OpenSSL rejects without
    /// naming a reason.
    Params,
    /// The parameters need more memory than `maxmem` allows, or break a bound
    /// RFC 7914 puts on `N`, `r` and `p`. OpenSSL reports all of them as
    /// "memory limit exceeded".
    MemoryLimit,
}

/// Memory scrypt may use however large a `maxmem` the caller asks for, and
/// the longest key it derives. Node has no such bound and lets a caller
/// allocate until the machine gives out; here the allocation happens inside
/// the host process, so a request past the cap is refused with the
/// memory-limit error instead.
const SCRYPT_HOST_MEMORY_CAP: u128 = 1 << 30;

/// scrypt (RFC 7914) for node:crypto, over the `scrypt` crate, with the
/// parameter rules OpenSSL enforces and Node surfaces: `N` a power of two of
/// at least 2, `p * r` below 2^30, `N` below 2^(16 * r), `128 * p * r` within
/// `i32`, and `128 * r * p + 128 * r * (N + 2)` bytes within `maxmem`. The
/// checks run in that order, which fixes which error a request that breaks
/// several gets.
fn scrypt_kdf(
    password: &[u8],
    salt: &[u8],
    n: u32,
    r: u32,
    p: u32,
    maxmem: u64,
    keylen: usize,
) -> Result<Vec<u8>, ScryptRefusal> {
    const PR_MAX: u32 = (1 << 30) - 1;
    if r == 0 || p == 0 || n < 2 || !n.is_power_of_two() {
        return Err(ScryptRefusal::Params);
    }
    if p > PR_MAX / r {
        return Err(ScryptRefusal::MemoryLimit);
    }
    let log_n = n.trailing_zeros();
    if u64::from(log_n) >= 16 * u64::from(r) {
        return Err(ScryptRefusal::MemoryLimit);
    }
    let block = 128 * u128::from(r);
    let blen = block * u128::from(p);
    if blen > i32::MAX as u128 {
        return Err(ScryptRefusal::MemoryLimit);
    }
    let needed = blen + block * (u128::from(n) + 2);
    if needed > u128::from(maxmem).min(SCRYPT_HOST_MEMORY_CAP) {
        return Err(ScryptRefusal::MemoryLimit);
    }
    // The derived key is memory too, but Node does not count it against
    // `maxmem`, so only the host cap bounds it.
    if keylen as u128 > SCRYPT_HOST_MEMORY_CAP {
        return Err(ScryptRefusal::MemoryLimit);
    }
    let mut out = vec![0u8; keylen];
    if keylen == 0 {
        return Ok(out);
    }
    let params = scrypt::Params::new(log_n as u8, r, p).map_err(|_| ScryptRefusal::Params)?;
    scrypt::scrypt(password, salt, &params, &mut out).map_err(|_| ScryptRefusal::Params)?;
    Ok(out)
}

/// `$$scrypt(password, salt, N, r, p, maxmem, keylen)` -> Uint8Array, or `1`
/// for a bad `N` or `2` for the memory limit.
pub(super) fn op_node_scrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let (Some(password), Some(salt)) = (view_bytes(args.get(0)), view_bytes(args.get(1))) else {
        return;
    };
    let n = args.get(2).uint32_value(scope).unwrap_or(0);
    let r = args.get(3).uint32_value(scope).unwrap_or(0);
    let p = args.get(4).uint32_value(scope).unwrap_or(0);
    let maxmem = args.get(5).number_value(scope).unwrap_or(0.0).max(0.0) as u64;
    let keylen = args.get(6).uint32_value(scope).unwrap_or(0) as usize;
    match scrypt_kdf(&password, &salt, n, r, p, maxmem, keylen) {
        Ok(out) => webcrypto_return_bytes(scope, rv, &out),
        Err(ScryptRefusal::Params) => rv.set(v8::Integer::new(scope, 1).into()),
        Err(ScryptRefusal::MemoryLimit) => rv.set(v8::Integer::new(scope, 2).into()),
    }
}

/// Constant-time equality for equal-length byte views. The JS surfaces own
/// their distinct argument and length errors; one native primitive owns the
/// security property both APIs promise.
pub(super) fn op_timing_safe_equal(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use subtle::ConstantTimeEq;
    let (Some(left), Some(right)) = (view_bytes(args.get(0)), view_bytes(args.get(1))) else {
        return;
    };
    rv.set(v8::Boolean::new(scope, bool::from(left.ct_eq(&right))).into());
}

pub(super) fn op_webcrypto_hmac_verify(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use hmac::Mac;
    let algorithm = args.get(0).to_rust_string_lossy(scope).to_ascii_uppercase();
    let Some(key) = view_bytes(args.get(1)) else {
        return;
    };
    let Some(signature) = view_bytes(args.get(2)) else {
        return;
    };
    let Some(data) = view_bytes(args.get(3)) else {
        return;
    };
    macro_rules! verify {
        ($digest:ty) => {{
            let Ok(mut mac) = <hmac::Hmac<$digest> as hmac::KeyInit>::new_from_slice(&key) else {
                return;
            };
            mac.update(&data);
            mac.verify_slice(&signature).is_ok()
        }};
    }
    let valid = dispatch_hmac_digest!(algorithm.as_str(), verify);
    rv.set(v8::Boolean::new(scope, valid).into());
}

/// AES-GCM for the Web Crypto ops.
///
/// Web Crypto permits any non-empty IV length; 96 bits is the recommendation,
/// not the rule. A 96-bit IV goes through the audited `aes-gcm` AEAD: the
/// crate's types fix the tag length, so the full 16-byte tag is truncated to
/// the caller's prefix. For a 4- or 8-byte tag the crate cannot verify a
/// truncated tag directly, so the plaintext is recovered with the counter and
/// re-encrypted through the crate, whose GHASH then authenticates it.
///
/// Any other IV length cannot be expressed in the crate's type, so it is
/// implemented here over the same `aes` and `ghash` crates, following NIST
/// SP 800-38D section 7.2 for J0 and the counter. Workerd accepts every length.
///
/// An empty IV and an unsupported tag length are rejected in the JS layer, by
/// name, before reaching here; the guards below keep the op safe to call
/// directly. A key is 128, 192 or 256 bits.
fn webcrypto_aes_gcm(
    key: &[u8],
    iv: &[u8],
    additional_data: &[u8],
    data: &[u8],
    tag_size: usize,
    encrypting: bool,
) -> Option<Vec<u8>> {
    if iv.is_empty() || !matches!(tag_size, 4 | 8 | 12 | 13 | 14 | 15 | 16) {
        return None;
    }
    match key.len() {
        16 => webcrypto_aes_gcm_with::<aes::Aes128>(
            key,
            iv,
            additional_data,
            data,
            tag_size,
            encrypting,
        ),
        24 => webcrypto_aes_gcm_with::<aes::Aes192>(
            key,
            iv,
            additional_data,
            data,
            tag_size,
            encrypting,
        ),
        32 => webcrypto_aes_gcm_with::<aes::Aes256>(
            key,
            iv,
            additional_data,
            data,
            tag_size,
            encrypting,
        ),
        _ => None,
    }
}

/// One key size of [`webcrypto_aes_gcm`]: the block cipher is the only part
/// the AES key length changes.
fn webcrypto_aes_gcm_with<C>(
    key: &[u8],
    iv: &[u8],
    additional_data: &[u8],
    data: &[u8],
    tag_size: usize,
    encrypting: bool,
) -> Option<Vec<u8>>
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::KeyInit
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    if iv.len() == 12 {
        return webcrypto_aes_gcm_96::<C>(key, iv, additional_data, data, tag_size, encrypting);
    }

    use aes::cipher::KeyInit;
    use ghash::universal_hash::UniversalHash;
    use subtle::ConstantTimeEq;

    let cipher = <C as KeyInit>::new_from_slice(key).ok()?;

    // H = E_K(0^128) keys GHASH; J0 is the initial counter block.
    let mut h = ghash::Key::default();
    cipher.encrypt_block(&mut h);
    let ghash = ghash::GHash::new(&h);
    let mut j0 = ghash::Block::default();
    {
        let mut hash = ghash.clone();
        hash.update_padded(iv);
        let mut length = ghash::Block::default();
        length[8..].copy_from_slice(&((iv.len() as u64) * 8).to_be_bytes());
        hash.update(&[length]);
        j0.copy_from_slice(&hash.finalize());
    }

    // The tag mask is the keystream block at J0 itself.
    let mut mask = j0;
    cipher.encrypt_block(&mut mask);

    let tag_for = |body: &[u8]| -> ghash::Tag {
        let mut hash = ghash.clone();
        hash.update_padded(additional_data);
        hash.update_padded(body);
        let mut lengths = ghash::Block::default();
        lengths[..8].copy_from_slice(&((additional_data.len() as u64) * 8).to_be_bytes());
        lengths[8..].copy_from_slice(&((body.len() as u64) * 8).to_be_bytes());
        hash.update(&[lengths]);
        let mut tag = hash.finalize();
        for (byte, mask) in tag.iter_mut().zip(mask.iter()) {
            *byte ^= *mask;
        }
        tag
    };

    if encrypting {
        let mut out = Vec::with_capacity(data.len() + tag_size);
        out.extend_from_slice(data);
        ctr32_apply(&cipher, &j0, &mut out);
        let tag = tag_for(&out);
        out.extend_from_slice(&tag[..tag_size]);
        Some(out)
    } else {
        let split = data.len().checked_sub(tag_size)?;
        let (body, provided) = data.split_at(split);
        let expected = tag_for(body);
        // The tag comparison is constant time: no early exit on a mismatch.
        if expected[..tag_size].ct_eq(provided).unwrap_u8() == 0 {
            return None;
        }
        let mut out = body.to_vec();
        ctr32_apply(&cipher, &j0, &mut out);
        Some(out)
    }
}

/// The 96-bit-IV arm, through the audited AEAD. The crate's tag types start at
/// 12 bytes; a shorter tag keeps the crate for the GHASH and compares the
/// truncated prefix in constant time.
fn webcrypto_aes_gcm_96<C>(
    key: &[u8],
    iv: &[u8],
    additional_data: &[u8],
    data: &[u8],
    tag_size: usize,
    encrypting: bool,
) -> Option<Vec<u8>>
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::KeyInit
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    use aes_gcm::aead::consts::{U12, U13, U14, U15, U16};
    use aes_gcm::aead::{AeadInOut, KeyInit};
    use subtle::ConstantTimeEq;

    let nonce = aes_gcm::Nonce::<U12>::try_from(iv).ok()?;
    if encrypting {
        let cipher = aes_gcm::AesGcm::<C, U12, U16>::new_from_slice(key).ok()?;
        let mut out = Vec::with_capacity(data.len() + tag_size);
        out.extend_from_slice(data);
        let tag = cipher
            .encrypt_inout_detached(&nonce, additional_data, out.as_mut_slice().into())
            .ok()?;
        out.extend_from_slice(&tag[..tag_size]);
        return Some(out);
    }

    let split = data.len().checked_sub(tag_size)?;
    let (body, provided) = data.split_at(split);
    if tag_size >= 12 {
        macro_rules! open {
            ($tag_size:ty) => {{
                let cipher = aes_gcm::AesGcm::<C, U12, $tag_size>::new_from_slice(key).ok()?;
                let tag = aes_gcm::Tag::<$tag_size>::try_from(provided).ok()?;
                let mut out = body.to_vec();
                cipher
                    .decrypt_inout_detached(
                        &nonce,
                        additional_data,
                        out.as_mut_slice().into(),
                        &tag,
                    )
                    .ok()?;
                Some(out)
            }};
        }
        return match tag_size {
            12 => open!(U12),
            13 => open!(U13),
            14 => open!(U14),
            15 => open!(U15),
            _ => open!(U16),
        };
    }

    // A 4- or 8-byte tag: recover the plaintext with the counter, then let the
    // crate authenticate the ciphertext by re-encrypting it, and compare the
    // tag's truncated prefix in constant time.
    let cipher = <C as KeyInit>::new_from_slice(key).ok()?;
    let mut j0 = ghash::Block::default();
    j0[..12].copy_from_slice(iv);
    j0[15] = 1;
    let mut plaintext = body.to_vec();
    ctr32_apply(&cipher, &j0, &mut plaintext);
    let gcm = aes_gcm::AesGcm::<C, U12, U16>::new_from_slice(key).ok()?;
    let mut check = plaintext.clone();
    let tag = gcm
        .encrypt_inout_detached(&nonce, additional_data, check.as_mut_slice().into())
        .ok()?;
    if tag[..tag_size].ct_eq(provided).unwrap_u8() == 0 {
        return None;
    }
    Some(plaintext)
}

/// XORs `buffer` with the GCM counter-mode keystream, which starts one block
/// past J0. The counter is the low 32 bits, big-endian, and wraps around
/// (`inc32` of SP 800-38D): the low word of a J0 that GHASH made is any value, so
/// a message can cross the wrap.
fn ctr32_apply<C>(cipher: &C, j0: &ghash::Block, buffer: &mut [u8])
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    let mut first = [0u8; 16];
    first.copy_from_slice(j0);
    let first = u128::from_be_bytes(first);
    let mask = u128::from(u32::MAX);
    ctr_apply(
        cipher,
        (first & !mask) | (first.wrapping_add(1) & mask),
        mask,
        buffer,
    );
}

/// XORs `buffer` with the keystream that starts at counter block `block`, of
/// which only the bits of `mask` count.
fn ctr_apply<C>(cipher: &C, mut block: u128, mask: u128, buffer: &mut [u8])
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    // Keystream blocks are made a batch at a time, so the cipher can work on
    // several at once, as the crate's own counter mode does.
    const BATCH: usize = 32;
    let mut stream = [aes::Block::default(); BATCH];
    for chunk in buffer.chunks_mut(16 * BATCH) {
        let blocks = chunk.len().div_ceil(16);
        for slot in &mut stream[..blocks] {
            slot.copy_from_slice(&block.to_be_bytes());
            block = (block & !mask) | (block.wrapping_add(1) & mask);
        }
        cipher.encrypt_blocks(&mut stream[..blocks]);
        for (part, key) in chunk.chunks_mut(16).zip(&stream) {
            for (byte, mask) in part.iter_mut().zip(key) {
                *byte ^= *mask;
            }
        }
    }
}

/// The AES modes the ops accept. The set is closed here, so a mode name is
/// checked once on the way in and every later `match` is exhaustive. The
/// earlier shape compared the name against a string literal at each branch,
/// which let the three places that knew the set drift apart.
#[derive(Clone, Copy)]
enum AesMode {
    Gcm,
    /// RFC 3394 key wrap. Like GCM it reports an integrity failure by
    /// returning nothing; `encrypting` means wrap.
    Kw,
    /// GCM reports a failure by returning nothing and the block modes report
    /// a cause, so the two answer to different callers and cannot share one
    /// branch.
    Block(AesBlockMode),
}

#[derive(Clone, Copy)]
enum AesBlockMode {
    Cbc,
    Ctr,
}

impl AesMode {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "AES-GCM" => Self::Gcm,
            "AES-KW" => Self::Kw,
            "AES-CBC" => Self::Block(AesBlockMode::Cbc),
            "AES-CTR" => Self::Block(AesBlockMode::Ctr),
            _ => return None,
        })
    }
}

/// AES-CBC with PKCS#7 padding, and AES-CTR. Both take 128-, 192- or 256-bit
/// keys, and CTR is its own inverse, so `encrypting` only matters for CBC.
/// `counter_bits` is the `length` of the CTR parameters.
///
/// The counter block belongs to the caller, and incrementing it in place is
/// an easy and invisible mistake. This function cannot make it: `iv` is a
/// copy the op already took out of V8, so the caller's block is not reachable
/// from here.
///
/// `mode` cannot name AES-GCM, because `AesBlockMode` does not hold it. The
/// GCM path therefore cannot arrive here by mistake, and this function needs
/// no arm to refuse it.
fn webcrypto_aes_block_mode(
    mode: AesBlockMode,
    key: &[u8],
    iv: &[u8],
    data: &[u8],
    encrypting: bool,
    counter_bits: usize,
) -> Result<Vec<u8>> {
    if let AesBlockMode::Ctr = mode {
        if iv.len() != 16 {
            return Err(anyhow!("AES-CTR requires a 16-byte counter block"));
        }
        return match key.len() {
            16 => Ok(aes_ctr::<aes::Aes128>(key, iv, counter_bits, data)),
            24 => Ok(aes_ctr::<aes::Aes192>(key, iv, counter_bits, data)),
            32 => Ok(aes_ctr::<aes::Aes256>(key, iv, counter_bits, data)),
            other => Err(anyhow!(
                "AES-CTR requires a 128-, 192- or 256-bit key, got {other} bytes"
            )),
        };
    }
    use cbc::cipher::block_padding::Pkcs7;
    use cbc::cipher::{BlockModeDecrypt, BlockModeEncrypt, KeyIvInit};
    if iv.len() != 16 {
        return Err(anyhow!("AES-CBC requires a 16-byte IV"));
    }
    macro_rules! run {
        ($aes:ty) => {{
            if encrypting {
                cbc::Encryptor::<$aes>::new_from_slices(key, iv)
                    .map_err(|_| anyhow!("invalid AES-CBC key or IV"))?
                    .encrypt_padded_vec::<Pkcs7>(data)
            } else {
                cbc::Decryptor::<$aes>::new_from_slices(key, iv)
                    .map_err(|_| anyhow!("invalid AES-CBC key or IV"))?
                    .decrypt_padded_vec::<Pkcs7>(data)
                    .map_err(|_| anyhow!("AES-CBC decryption failed"))?
            }
        }};
    }
    match key.len() {
        16 => Ok(run!(aes::Aes128)),
        24 => Ok(run!(aes::Aes192)),
        32 => Ok(run!(aes::Aes256)),
        other => Err(anyhow!(
            "AES-CBC requires a 128-, 192- or 256-bit key, got {other} bytes"
        )),
    }
}

/// AES-CTR where only the low `counter_bits` bits of the counter block count:
/// the block after the one that holds all ones in those bits starts again at
/// zero there, and the bits above are never touched. The caller has checked
/// that the message does not need more blocks than the counter can give.
fn aes_ctr<C>(key: &[u8], counter: &[u8], counter_bits: usize, data: &[u8]) -> Vec<u8>
where
    C: aes::cipher::BlockCipherEncrypt
        + aes::cipher::KeyInit
        + aes::cipher::BlockSizeUser<BlockSize = aes::cipher::consts::U16>,
{
    use aes::cipher::KeyInit;
    let cipher = <C as KeyInit>::new_from_slice(key).expect("a key of a length the caller checked");
    let block = u128::from_be_bytes(counter.try_into().expect("a 16-byte counter block"));
    let mask = if counter_bits >= 128 {
        u128::MAX
    } else {
        (1u128 << counter_bits) - 1
    };
    let mut out = data.to_vec();
    ctr_apply(&cipher, block, mask, &mut out);
    out
}

/// AES Key Wrap, RFC 3394: takes a multiple of 8 bytes, at least 16, and
/// returns 8 more.
fn aes_kw_wrap(key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    aes_kw(key, data, true)?.ok_or_else(|| anyhow!("AES-KW wrap failed"))
}

/// The inverse of [`aes_kw_wrap`]. `None` when the integrity register does not
/// come back as the default IV, which is what a wrong key or altered data
/// looks like.
fn aes_kw_unwrap(key: &[u8], data: &[u8]) -> Result<Option<Vec<u8>>> {
    aes_kw(key, data, false)
}

/// The cipher dispatch and the register walk both directions share.
fn aes_kw(key: &[u8], data: &[u8], wrapping: bool) -> Result<Option<Vec<u8>>> {
    use aes::cipher::consts::U16;
    use aes::cipher::{BlockCipherDecrypt, BlockCipherEncrypt, BlockSizeUser, KeyInit};
    const IV: [u8; 8] = [0xA6; 8];
    if !data.len().is_multiple_of(8) || data.len() < if wrapping { 16 } else { 24 } {
        return Err(anyhow!(
            "AES-KW data must be a multiple of 8 bytes, at least {}",
            if wrapping { 16 } else { 24 }
        ));
    }
    fn run<
        C: BlockCipherEncrypt + BlockCipherDecrypt + KeyInit + BlockSizeUser<BlockSize = U16>,
    >(
        key: &[u8],
        data: &[u8],
        wrapping: bool,
    ) -> Result<Option<Vec<u8>>> {
        let cipher = C::new_from_slice(key).map_err(|_| anyhow!("invalid AES-KW key"))?;
        let mut a: [u8; 8] = if wrapping {
            IV
        } else {
            data[..8].try_into().expect("8 bytes")
        };
        let mut r: Vec<[u8; 8]> = data[if wrapping { 0 } else { 8 }..].as_chunks().0.to_vec();
        let n = r.len() as u64;
        let mut block = aes::Block::default();
        for j in 0..6u64 {
            for i in 1..=n {
                // Unwrapping walks the rounds and the registers backwards.
                let (round, index) = if wrapping { (j, i) } else { (5 - j, n + 1 - i) };
                let t = (n * round + index).to_be_bytes();
                let slot = &mut r[(index - 1) as usize];
                if wrapping {
                    block[..8].copy_from_slice(&a);
                    block[8..].copy_from_slice(slot);
                    cipher.encrypt_block(&mut block);
                    a = block[..8].try_into().expect("8 bytes");
                    a.iter_mut().zip(t).for_each(|(byte, t)| *byte ^= t);
                } else {
                    block[..8]
                        .iter_mut()
                        .zip(a.iter().zip(t))
                        .for_each(|(byte, (a, t))| *byte = a ^ t);
                    block[8..].copy_from_slice(slot);
                    cipher.decrypt_block(&mut block);
                    a = block[..8].try_into().expect("8 bytes");
                }
                slot.copy_from_slice(&block[8..]);
            }
        }
        // The integrity check compares in constant time, so the unwrap does
        // not say how many bytes of a forged block matched.
        if !wrapping && !bool::from(subtle::ConstantTimeEq::ct_eq(&a[..], &IV[..])) {
            return Ok(None);
        }
        let mut out = Vec::with_capacity(data.len() + 8);
        if wrapping {
            out.extend_from_slice(&a);
        }
        out.extend(r.iter().flatten());
        Ok(Some(out))
    }
    match key.len() {
        16 => run::<aes::Aes128>(key, data, wrapping),
        24 => run::<aes::Aes192>(key, data, wrapping),
        32 => run::<aes::Aes256>(key, data, wrapping),
        other => Err(anyhow!(
            "AES-KW requires a 128-, 192- or 256-bit key, got {other} bytes"
        )),
    }
}

/// `$$aesEncrypt(mode, key, iv, data, additionalData, tagBytes)` and its
/// decrypt counterpart return a Uint8Array. The last two arguments apply only
/// to AES-GCM (the last one is the number of bits of the AES-CTR counter, for
/// that mode), so one typed-array op pair still serves every AES mode. AES-KW
/// is wrap on the encrypt op and unwrap on the decrypt op.
fn op_webcrypto_aes(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
    encrypting: bool,
) {
    let mode = args.get(0).to_rust_string_lossy(scope);
    let (Some(key), Some(iv), Some(data), Some(additional_data)) = (
        view_bytes(args.get(1)),
        view_bytes(args.get(2)),
        view_bytes(args.get(3)),
        view_bytes(args.get(4)),
    ) else {
        return;
    };
    let tag_size = args.get(5).uint32_value(scope).unwrap_or(16) as usize;
    let throw = |scope: &mut v8::PinScope, error: anyhow::Error| {
        let message = super::v8_strings::message_string(scope, &format!("crypto: {error}"));
        let exception = v8::Exception::error(scope, message);
        scope.throw_exception(exception);
    };
    let Some(parsed) = AesMode::parse(&mode) else {
        throw(scope, anyhow!("unsupported AES mode: {mode}"));
        return;
    };
    match parsed {
        // AES-GCM keeps reporting a failure by returning nothing, because
        // `crypto.js` turns that into the `OperationError` the Web Crypto
        // specification names. A host `Error` thrown from here would replace a
        // specified DOMException with an unspecified one. The block modes have
        // no such JS-side error, so they report the cause instead of returning
        // `undefined` for the JS layer to misread.
        AesMode::Gcm => {
            if let Some(out) =
                webcrypto_aes_gcm(&key, &iv, &additional_data, &data, tag_size, encrypting)
            {
                webcrypto_return_bytes(scope, rv, &out);
            }
        }
        AesMode::Kw => {
            let out = if encrypting {
                aes_kw_wrap(&key, &data).map(Some)
            } else {
                aes_kw_unwrap(&key, &data)
            };
            match out {
                Ok(Some(out)) => webcrypto_return_bytes(scope, rv, &out),
                Ok(None) => {}
                Err(error) => throw(scope, error),
            }
        }
        AesMode::Block(block) => {
            match webcrypto_aes_block_mode(block, &key, &iv, &data, encrypting, tag_size) {
                Ok(out) => webcrypto_return_bytes(scope, rv, &out),
                Err(error) => throw(scope, error),
            }
        }
    }
}

pub(super) fn op_webcrypto_aes_encrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    op_webcrypto_aes(scope, args, rv, true);
}

pub(super) fn op_webcrypto_aes_decrypt(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    op_webcrypto_aes(scope, args, rv, false);
}

#[cfg(test)]
mod scrypt_tests {
    use super::{scrypt_kdf, ScryptRefusal};

    const DEFAULT_MAXMEM: u64 = 32 * 1024 * 1024;

    #[test]
    fn matches_the_rfc_7914_vector() {
        let key = scrypt_kdf(b"", b"", 16, 1, 1, DEFAULT_MAXMEM, 16).unwrap();
        assert_eq!(
            key,
            [
                0x77, 0xd6, 0x57, 0x62, 0x38, 0x65, 0x7b, 0x20, 0x3b, 0x19, 0xca, 0x42, 0xc1, 0x8a,
                0x04, 0x97
            ]
        );
    }

    #[test]
    fn a_zero_length_key_is_empty() {
        assert_eq!(
            scrypt_kdf(b"a", b"b", 16, 1, 1, DEFAULT_MAXMEM, 0),
            Ok(vec![])
        );
    }

    #[test]
    fn refuses_a_bad_n_before_it_counts_memory() {
        for n in [0, 1, 3, 15, u32::MAX] {
            assert_eq!(
                scrypt_kdf(b"", b"", n, 8, 1, 1, 16),
                Err(ScryptRefusal::Params),
                "N={n}"
            );
        }
    }

    #[test]
    fn counts_memory_as_openssl_does() {
        // 128 * r * p + 128 * r * (N + 2) for N=16, r=1, p=1.
        assert!(scrypt_kdf(b"", b"", 16, 1, 1, 2432, 16).is_ok());
        assert_eq!(
            scrypt_kdf(b"", b"", 16, 1, 1, 2431, 16),
            Err(ScryptRefusal::MemoryLimit)
        );
    }

    #[test]
    fn enforces_the_rfc_bounds_on_n_r_and_p() {
        let huge = u64::MAX;
        // N must stay below 2^(16 * r).
        assert_eq!(
            scrypt_kdf(b"", b"", 65536, 1, 1, huge, 16),
            Err(ScryptRefusal::MemoryLimit)
        );
        // p * r must stay below 2^30.
        assert_eq!(
            scrypt_kdf(b"", b"", 2, 1 << 15, 1 << 15, huge, 16),
            Err(ScryptRefusal::MemoryLimit)
        );
        assert_eq!(
            scrypt_kdf(b"", b"", 2, u32::MAX, 1, huge, 16),
            Err(ScryptRefusal::MemoryLimit)
        );
    }

    #[test]
    fn the_derived_key_counts_against_the_host_cap_only() {
        assert_eq!(
            scrypt_kdf(b"", b"", 2, 1, 1, DEFAULT_MAXMEM, (1 << 30) + 1),
            Err(ScryptRefusal::MemoryLimit)
        );
        // A key longer than maxmem is fine: Node does not count it there.
        assert_eq!(
            scrypt_kdf(b"", b"", 2, 1, 1, 640, 4096).map(|key| key.len()),
            Ok(4096)
        );
    }

    #[test]
    fn a_huge_maxmem_does_not_lift_the_host_cap() {
        // 128 * 8 * (2^20 + 2) is just over the 1 GiB the host allows.
        assert_eq!(
            scrypt_kdf(b"", b"", 1 << 20, 8, 1, u64::MAX, 16),
            Err(ScryptRefusal::MemoryLimit)
        );
    }
}

#[cfg(test)]
mod aes_kw_tests {
    use super::{aes_kw_unwrap, aes_kw_wrap};

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    // RFC 3394 section 4: each case wraps key data under a KEK.
    const VECTORS: [(&str, &str, &str); 6] = [
        (
            "000102030405060708090A0B0C0D0E0F",
            "00112233445566778899AABBCCDDEEFF",
            "1FA68B0A8112B447AEF34BD8FB5A7B829D3E862371D2CFE5",
        ),
        (
            "000102030405060708090A0B0C0D0E0F1011121314151617",
            "00112233445566778899AABBCCDDEEFF",
            "96778B25AE6CA435F92B5B97C050AED2468AB8A17AD84E5D",
        ),
        (
            "000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F",
            "00112233445566778899AABBCCDDEEFF",
            "64E8C3F9CE0F5BA263E9777905818A2A93C8191E7D6E8AE7",
        ),
        (
            "000102030405060708090A0B0C0D0E0F1011121314151617",
            "00112233445566778899AABBCCDDEEFF0001020304050607",
            "031D33264E15D33268F24EC260743EDCE1C6C7DDEE725A936BA814915C6762D2",
        ),
        (
            "000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F",
            "00112233445566778899AABBCCDDEEFF0001020304050607",
            "A8F9BC1612C68B3FF6E6F4FBE30E71E4769C8B80A32CB8958CD5D17D6B254DA1",
        ),
        (
            "000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F",
            "00112233445566778899AABBCCDDEEFF000102030405060708090A0B0C0D0E0F",
            "28C9F404C4B810F4CBCCB35CFB87F8263F5786E2D80ED326CBC7F0E71A99F43BFB988B9B7A02DD21",
        ),
    ];

    #[test]
    fn matches_the_rfc_3394_vectors() {
        for (kek, data, wrapped) in VECTORS {
            let (kek, data, wrapped) = (hex(kek), hex(data), hex(wrapped));
            assert_eq!(aes_kw_wrap(&kek, &data).unwrap(), wrapped);
            assert_eq!(aes_kw_unwrap(&kek, &wrapped).unwrap(), Some(data));
        }
    }

    #[test]
    fn altered_data_or_a_wrong_key_does_not_unwrap() {
        let (kek, _, wrapped) = VECTORS[0];
        let mut wrapped = hex(wrapped);
        wrapped[3] ^= 1;
        assert_eq!(aes_kw_unwrap(&hex(kek), &wrapped).unwrap(), None);
    }

    #[test]
    fn refuses_data_that_is_not_whole_registers() {
        assert!(aes_kw_wrap(&[0; 16], &[0; 15]).is_err());
        assert!(aes_kw_wrap(&[0; 16], &[0; 8]).is_err());
        assert!(aes_kw_unwrap(&[0; 16], &[0; 16]).is_err());
    }
}

#[cfg(test)]
mod pss_tests {
    use super::{crypto_operation, pss_max_salt_len};

    #[test]
    fn the_salt_limit_follows_the_modulus_and_the_hash() {
        assert_eq!(pss_max_salt_len(2048, "SHA-256").unwrap(), 222);
        assert_eq!(pss_max_salt_len(2048, "SHA-512").unwrap(), 190);
        assert_eq!(pss_max_salt_len(1025, "SHA-256").unwrap(), 94);
        assert!(pss_max_salt_len(512, "SHA-512").is_err());
    }

    #[test]
    fn a_salt_the_key_cannot_hold_is_an_error_not_a_crash() {
        let pair = crypto_operation(
            "asym-key-generate",
            &serde_json::json!({ "type": "rsa", "modulusLength": 1024 }),
        )
        .unwrap();
        let sign = |salt: u64| {
            crypto_operation(
                "rsa-pss-sign",
                &serde_json::json!({
                    "key": pair["privateDer"], "data": [1, 2, 3],
                    "hash": "SHA-256", "saltLength": salt,
                }),
            )
        };
        // 128 - 32 - 2 = 94 bytes at most.
        assert!(sign(94).is_ok());
        assert!(sign(95).is_err());
        assert!(sign(u64::MAX).is_err());
        let verify = |signature: &serde_json::Value, salt: u64| {
            crypto_operation(
                "rsa-pss-verify",
                &serde_json::json!({
                    "key": pair["publicDer"], "data": [1, 2, 3], "signature": signature,
                    "hash": "SHA-256", "saltLength": salt,
                }),
            )
            .unwrap()["ok"]
                .as_bool()
        };
        let signature = sign(94).unwrap()["bytes"].clone();
        assert_eq!(verify(&signature, 94), Some(true));
        assert_eq!(verify(&signature, 95), Some(false));
        assert_eq!(verify(&signature, u64::MAX), Some(false));
    }

    #[test]
    fn verifying_with_an_unsupported_hash_is_still_an_error() {
        let pair = crypto_operation(
            "asym-key-generate",
            &serde_json::json!({ "type": "rsa", "modulusLength": 1024 }),
        )
        .unwrap();
        let verify = crypto_operation(
            "rsa-pss-verify",
            &serde_json::json!({
                "key": pair["publicDer"], "data": [1], "signature": vec![0u8; 128],
                "hash": "SHA-1", "saltLength": 20,
            }),
        );
        assert!(verify
            .unwrap_err()
            .to_string()
            .starts_with("NotSupportedError"));
    }
}

#[cfg(test)]
mod kdf_limit_tests {
    use super::*;
    use crate::js::{Compat, Worker, WorkerConfig, WorkerConfigOptions};

    fn on_engine_thread(test: impl FnOnce() + Send + 'static) {
        crate::runtime::init_v8();
        crate::asyncrt::install_test_host_runtime();
        std::thread::spawn(test).join().expect("engine thread");
    }

    fn eval(body: &str) -> String {
        let config = WorkerConfig::new(WorkerConfigOptions {
            src: "export default { fetch() { return new Response('ok'); } };".to_string(),
            script_name: "kdf-limits".to_string(),
            compat: Compat::default(),
            ..Default::default()
        });
        Worker::load_config(Arc::new(config))
            .expect("load worker")
            .eval_internal_for_test(body)
    }

    #[test]
    fn a_pbkdf2_output_past_the_ceiling_throws_a_range_error() {
        on_engine_thread(|| {
            let out = eval(&format!(
                r#"
                const derive = (keylen) => {{
                  try {{
                    const key = __celld.$$pbkdf2(
                      "SHA-256", new Uint8Array(1), new Uint8Array(1), 1, keylen);
                    return "derived " + key.length;
                  }} catch (error) {{ return error.name + ": " + error.message; }}
                }};
                return [derive({MAX_KDF_OUTPUT}), derive({MAX_KDF_OUTPUT} + 1), derive(4294967295)].join("\n");
                "#
            ));
            let lines: Vec<_> = out.lines().collect();
            assert_eq!(lines[0], format!("derived {MAX_KDF_OUTPUT}"), "{out}");
            for line in &lines[1..] {
                assert!(line.starts_with("RangeError: PBKDF2 output"), "{out}");
            }
        });
    }

    #[test]
    fn an_hkdf_length_past_255_blocks_is_refused_before_it_is_allocated() {
        assert!(hkdf_kdf::<sha2::Sha256>(b"ikm", b"salt", b"info", 255 * 32).is_some());
        assert!(hkdf_kdf::<sha2::Sha256>(b"ikm", b"salt", b"info", 255 * 32 + 1).is_none());
        assert!(hkdf_kdf::<sha2::Sha512>(b"ikm", b"salt", b"info", 255 * 64).is_some());
        assert!(hkdf_kdf::<sha2::Sha512>(b"ikm", b"salt", b"info", 255 * 64 + 1).is_none());
        assert!(hkdf_kdf::<sha2::Sha256>(b"ikm", b"salt", b"info", usize::MAX / 2).is_none());
    }
}

#[cfg(test)]
mod aes_gcm_tests {
    use super::{aes_ctr, ctr32_apply, webcrypto_aes_gcm};

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len() / 2)
            .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
            .collect()
    }

    /// The test case of the GCM specification with a 64-bit IV: no IV but 96
    /// bits goes through the arm that hashes it.
    #[test]
    fn a_64_bit_iv_gives_the_published_ciphertext_and_tag() {
        let key = unhex("feffe9928665731c6d6a8f9467308308");
        let iv = unhex("cafebabefacedbad");
        let aad = unhex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
        let plain = unhex(
            "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72\
             1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39",
        );
        let expected = unhex(
            "61353b4c2806934a777ff51fa22a4755699b2a714fcdc6f83766e5f97b6c7423\
             73806900e49f24b22b097544d4896b424989b5e1ebac0f07c23f4598\
             3612d2e79e3b0785561be14aaca2fccb",
        );
        let sealed = webcrypto_aes_gcm(&key, &iv, &aad, &plain, 16, true).unwrap();
        assert_eq!(sealed, expected);
        assert_eq!(
            webcrypto_aes_gcm(&key, &iv, &aad, &sealed, 16, false).unwrap(),
            plain
        );
    }

    #[test]
    fn every_key_iv_and_tag_size_opens_what_it_sealed_and_refuses_a_changed_tag() {
        for key_len in [16, 24, 32] {
            let key = vec![7u8; key_len];
            for iv_len in [1, 8, 12, 13, 16, 60] {
                let iv = vec![9u8; iv_len];
                for tag in [4, 8, 12, 13, 14, 15, 16] {
                    let plain = b"a message of some length that crosses blocks".to_vec();
                    let mut sealed =
                        webcrypto_aes_gcm(&key, &iv, b"aad", &plain, tag, true).unwrap();
                    assert_eq!(sealed.len(), plain.len() + tag);
                    assert_eq!(
                        webcrypto_aes_gcm(&key, &iv, b"aad", &sealed, tag, false).unwrap(),
                        plain,
                        "key {key_len} iv {iv_len} tag {tag}"
                    );
                    *sealed.last_mut().unwrap() ^= 1;
                    assert!(
                        webcrypto_aes_gcm(&key, &iv, b"aad", &sealed, tag, false).is_none(),
                        "key {key_len} iv {iv_len} tag {tag}: a changed tag opened"
                    );
                }
            }
        }
    }

    /// The low word of J0 is any value when GHASH made it, so a message can cross
    /// the wrap of `inc32`; the keystream there is the counter's, wrapped.
    #[test]
    fn the_gcm_counter_wraps_at_32_bits() {
        use aes::cipher::KeyInit;
        let key = [3u8; 16];
        let cipher = aes::Aes128::new_from_slice(&key).unwrap();
        let mut j0 = ghash::Block::default();
        j0[..12].copy_from_slice(&[0xAB; 12]);
        j0[12..].copy_from_slice(&0xFFFF_FFFEu32.to_be_bytes());
        let mut buffer = vec![0u8; 16 * 5];
        ctr32_apply(&cipher, &j0, &mut buffer);
        // Counters 0xFFFFFFFF, 0, 1, 2, 3 under the same 96 high bits.
        let mut start = j0;
        start[12..].copy_from_slice(&0xFFFF_FFFFu32.to_be_bytes());
        assert_eq!(
            buffer,
            aes_ctr::<aes::Aes128>(&key, &start, 32, &[0u8; 16 * 5])
        );
    }
}

/// Numbers and documents of a key come from outside, and an import must refuse
/// what is too big before it computes with it, in a time that does not depend
/// on how big it is.
#[cfg(test)]
mod key_size_tests {
    use super::*;
    use base64::Engine;
    use std::time::{Duration, Instant};

    /// A thread with the stack of a test thread, the smallest one imports run on.
    fn on_a_small_stack(test: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(test)
            .expect("spawn")
            .join()
            .expect("the import ended in a panic");
    }

    fn b64(bytes: &[u8]) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    }

    fn small_key() -> rsa::PrivateKey {
        let mut key = rsa::PrivateKey::new(&mut os_rng(), 1024).expect("a 1024-bit key");
        key.precompute().expect("precompute");
        key
    }

    fn number(value: &rsa::BoxedUint) -> Vec<u8> {
        value.to_be_bytes_trimmed_vartime().to_vec()
    }

    fn import(args: serde_json::Value) -> (Result<serde_json::Value>, Duration) {
        let started = Instant::now();
        let result = crypto_operation("asym-key-import", &args);
        (result, started.elapsed())
    }

    fn refused(args: serde_json::Value, wanted: &str) {
        let (result, elapsed) = import(args);
        let error = result.expect_err("a number over the limit is refused");
        assert!(error.to_string().contains(wanted), "{error}");
        assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    }

    fn der(tag: u8, content: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        match content.len() {
            length if length < 128 => out.push(length as u8),
            length => {
                let bytes = (length as u32).to_be_bytes();
                let bytes = &bytes[bytes.iter().position(|b| *b != 0).unwrap()..];
                out.push(0x80 | bytes.len() as u8);
                out.extend_from_slice(bytes);
            }
        }
        out.extend_from_slice(content);
        out
    }

    /// An SPKI document of an RSA key whose modulus is `modulus`.
    fn spki(modulus: &[u8]) -> Vec<u8> {
        let mut integer = vec![0];
        integer.extend_from_slice(modulus);
        let mut key = der(0x02, &integer);
        key.extend(der(0x02, &[1, 0, 1]));
        let mut bits = vec![0];
        bits.extend(der(0x30, &key));
        let mut info = der(
            0x30,
            &[
                0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00,
            ],
        );
        info.extend(der(0x03, &bits));
        der(0x30, &info)
    }

    #[test]
    fn zeros_in_front_of_a_modulus_do_not_make_it_wider() {
        on_a_small_stack(|| {
            let key = small_key();
            use rsa::traits::PublicKeyParts;
            let mut padded = vec![0; 400_000];
            padded.extend(number(key.n().as_ref()));
            let (result, elapsed) = import(serde_json::json!({
                "format": "jwk",
                "visibility": "public",
                "webcrypto": { "strict": true },
                "key": { "kty": "RSA", "n": b64(&padded), "e": "AQAB" },
            }));
            assert!(result.is_ok(), "{result:?}");
            assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
        });
    }

    #[test]
    fn a_number_of_a_megabyte_in_a_jwk_is_refused() {
        on_a_small_stack(|| {
            let key = small_key();
            use rsa::traits::{PrivateKeyParts, PublicKeyParts};
            let huge = b64(&vec![0xff; 1 << 20]);
            let n = b64(&number(key.n().as_ref()));
            // The modulus, in a public key and in a private one.
            for visibility in ["public", "private"] {
                for webcrypto in [
                    serde_json::json!({ "strict": true }),
                    serde_json::Value::Null,
                ] {
                    refused(
                        serde_json::json!({
                            "format": "jwk", "visibility": visibility, "webcrypto": webcrypto,
                            "key": { "kty": "RSA", "n": huge, "e": "AQAB",
                                     "d": n, "p": n, "q": n, "dp": n, "dq": n, "qi": n },
                        }),
                        "invalid RSA JWK",
                    );
                }
            }
            // The factors of a private key.
            let d = b64(&number(key.d()));
            for name in ["d", "p", "q", "dp", "dq", "qi"] {
                let mut jwk = serde_json::json!({
                    "kty": "RSA", "n": n, "e": "AQAB", "d": d,
                    "p": n, "q": n, "dp": n, "dq": n, "qi": n,
                });
                jwk[name] = huge.clone().into();
                refused(
                    serde_json::json!({
                        "format": "jwk", "visibility": "private",
                        "webcrypto": { "strict": true }, "key": jwk,
                    }),
                    "invalid RSA JWK",
                );
            }
        });
    }

    #[test]
    fn a_document_over_the_limit_is_refused() {
        on_a_small_stack(|| {
            let megabyte = vec![0x30_u8; 1 << 20];
            for (format, visibility) in
                [("pkcs8", "private"), ("spki", "public"), ("der", "public")]
            {
                for webcrypto in [
                    serde_json::json!({ "strict": true }),
                    serde_json::Value::Null,
                ] {
                    refused(
                        serde_json::json!({
                            "format": format, "visibility": visibility,
                            "webcrypto": webcrypto, "key": megabyte,
                        }),
                        "are too many",
                    );
                }
            }
            refused(
                serde_json::json!({
                    "format": "pem", "visibility": "private",
                    "key": vec![b'A'; 1 << 20],
                }),
                "are too many",
            );
        });
    }

    #[test]
    fn a_modulus_a_document_can_hold_is_refused_in_time() {
        on_a_small_stack(|| {
            let document = spki(&vec![0xff; 30_000]);
            assert!(document.len() < 32 * 1024);
            for webcrypto in [
                serde_json::json!({ "strict": true }),
                serde_json::Value::Null,
            ] {
                let (result, elapsed) = import(serde_json::json!({
                    "format": "spki", "visibility": "public",
                    "webcrypto": webcrypto, "key": document,
                }));
                assert!(result.is_err(), "{result:?}");
                assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
            }
        });
    }

    /// A public key of the widest modulus, and a signature of "a message to
    /// verify" by each padding with its private half, made by another
    /// implementation.
    fn widest_key() -> (Vec<u8>, serde_json::Value) {
        let vectors: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/rsa-16384.json")).unwrap();
        let spki = base64::engine::general_purpose::STANDARD
            .decode(vectors["spki"].as_str().unwrap())
            .unwrap();
        (spki, vectors)
    }

    fn signature(vectors: &serde_json::Value, name: &str) -> Vec<u8> {
        base64::engine::general_purpose::STANDARD
            .decode(vectors[name].as_str().unwrap())
            .unwrap()
    }

    #[test]
    fn a_signature_of_the_widest_modulus_verifies() {
        on_a_small_stack(|| {
            let (spki, vectors) = widest_key();
            let (imported, _) = import(serde_json::json!({
                "format": "spki", "visibility": "public",
                "webcrypto": { "strict": true }, "key": spki,
            }));
            let imported = imported.expect("a key of 16384 bits imports");
            assert_eq!(imported["details"]["modulusLength"], 16384);
            let data = b"a message to verify".to_vec();
            for (operation, name, extra) in [
                ("rsa-pkcs1-verify", "pkcs1", serde_json::json!({})),
                (
                    "rsa-pss-verify",
                    "pss",
                    serde_json::json!({ "saltLength": 32 }),
                ),
            ] {
                let mut args = serde_json::json!({
                    "key": spki, "data": data, "hash": "SHA-256",
                    "signature": signature(&vectors, name),
                });
                args.as_object_mut()
                    .unwrap()
                    .extend(extra.as_object().unwrap().clone());
                let verdict = crypto_operation(operation, &args).expect(operation);
                assert_eq!(verdict, serde_json::json!({ "ok": true }), "{operation}");
                let mut wrong = signature(&vectors, name);
                wrong[100] ^= 1;
                args["signature"] = serde_json::json!(wrong);
                let verdict = crypto_operation(operation, &args).expect(operation);
                assert_eq!(verdict, serde_json::json!({ "ok": false }), "{operation}");
            }
        });
    }

    /// The document of a key sealed with scrypt at this cost, and nothing in it.
    fn sealed_with_scrypt(cost: &[u8], block: &[u8], lanes: &[u8]) -> Vec<u8> {
        let kdf = [
            der(0x06, &[0x2b, 6, 1, 4, 1, 0xda, 0x47, 4, 11]),
            der(
                0x30,
                &[
                    der(0x04, &[1; 16]),
                    der(0x02, cost),
                    der(0x02, block),
                    der(0x02, lanes),
                ]
                .concat(),
            ),
        ]
        .concat();
        let cipher = [
            der(0x06, &[0x60, 0x86, 0x48, 1, 0x65, 3, 4, 1, 0x2a]),
            der(0x04, &[0; 16]),
        ]
        .concat();
        let scheme = [
            der(0x06, &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 5, 13]),
            der(0x30, &[der(0x30, &kdf), der(0x30, &cipher)].concat()),
        ]
        .concat();
        der(0x30, &[der(0x30, &scheme), der(0x04, &[7; 64])].concat())
    }

    #[test]
    fn the_lanes_of_scrypt_count_in_the_cost_of_a_key() {
        for (cost, block, lanes) in [
            // 2^17, 8, 60000: hours. 2, 16384, 6000: 12 GB.
            (&[2, 0, 0][..], &[8][..], &[0, 0xea, 0x60][..]),
            (&[2], &[0x40, 0], &[0x17, 0x70]),
        ] {
            refused(
                serde_json::json!({
                    "format": "der", "type": "pkcs8", "visibility": "private",
                    "passphrase": [112], "key": sealed_with_scrypt(cost, block, lanes),
                }),
                "costs too much",
            );
        }
    }

    #[test]
    fn a_key_to_generate_over_the_limit_is_refused() {
        let error = crypto_operation(
            "asym-key-generate",
            &serde_json::json!({ "type": "rsa", "modulusLength": 1 << 20 }),
        )
        .expect_err("refused");
        assert!(error.to_string().contains("modulusLength"), "{error}");
    }
}
