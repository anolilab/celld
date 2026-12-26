//! A `CryptoKey` keeps its state out of guest reach: the raw bytes are not a
//! readable property, `key.algorithm` is a copy that can change what it
//! reports and not what an operation uses, a look-alike object is not a key, and a key is not cloned.
//! The Web Crypto and `node:crypto` operations that read a key's material keep
//! working, and usages and extractability are enforced as before.

use serde_json::{json, Value};

use super::harness::Server;

#[tokio::test]
async fn a_crypto_key_keeps_its_state_out_of_guest_reach() {
    let server = Server::start("crypto-key-slots", &[]).await;
    let out: Value = server.get_json("/").await;

    // A key's own properties are exactly the four Web Crypto names, and no name
    // on it or its prototypes mentions its material.
    assert_eq!(
        out["ownNames"],
        json!(["algorithm", "extractable", "type", "usages"]),
        "{out:#}"
    );
    assert_eq!(out["ownSymbols"], 0, "{out:#}");
    assert_eq!(out["materialNames"], json!([]), "{out:#}");
    assert_eq!(out["holdsBytes"], false, "{out:#}");

    assert_eq!(out["algorithmFrozen"], false, "{out:#}");
    assert_eq!(out["mutateHash"], "ok: undefined", "{out:#}");
    assert_eq!(out["replaceAlgorithm"], "TypeError", "{out:#}");
    assert_eq!(out["mutationChangedSignature"], false, "{out:#}");

    assert_eq!(out["forgedSign"], "TypeError", "{out:#}");
    assert_eq!(out["forgedExport"], "TypeError", "{out:#}");
    assert_eq!(out["construct"], "TypeError", "{out:#}");

    assert_eq!(out["clone"], "DataCloneError", "{out:#}");
    assert_eq!(out["cloneNested"], "DataCloneError", "{out:#}");
    assert_eq!(out["slotsSeenByPatchedGet"], 0, "{out:#}");

    assert_eq!(out["verifyWithSignOnly"], "InvalidAccessError", "{out:#}");
    assert_eq!(out["exportNonExtractable"], "InvalidAccessError", "{out:#}");
    // An HMAC key made without a length is as long as the block of its hash.
    assert_eq!(out["exportExtractable"], 64, "{out:#}");
    assert_eq!(out["signVerify"], true, "{out:#}");

    assert_eq!(out["aes"], "hello", "{out:#}");
    assert_eq!(out["ecdsa"], true, "{out:#}");
    assert_eq!(out["ecdh"], true, "{out:#}");
    assert_eq!(out["ecdhForgedPeer"], "TypeError", "{out:#}");
    assert_eq!(out["hkdf"], 16, "{out:#}");
    assert_eq!(out["wrapUnwrap"], "secret", "{out:#}");

    // `createHmac` may fail for reasons of its own; it must not fail on the key.
    for field in ["hmacWithKeyObject", "hmacWithCryptoKey"] {
        assert_ne!(out[field], "TypeError", "{field}: {out:#}");
    }
    assert_eq!(out["keyObjectType"], "secret", "{out:#}");
    assert_eq!(out["keyObjectExport"], 64, "{out:#}");
    assert_eq!(out["keyObjectEquals"], true, "{out:#}");
    assert_eq!(out["asymmetric"], "private/ec", "{out:#}");
    assert_eq!(out["toCryptoKey"], true, "{out:#}");
}
