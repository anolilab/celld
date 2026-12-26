// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! Decoding of received HTTP header values into Worker `Headers` strings.
//!
//! A value that is not valid UTF-8 must not drop its header: a `Cookie` with
//! one non-ASCII byte would otherwise take every other cookie with it. Values
//! decode as UTF-8 with replacement, as workerd decodes a received value, so a
//! valid non-ASCII value stays visible and an undecodable byte becomes U+FFFD.
//! The way back out encodes the Worker's string as UTF-8, so a valid value
//! round-trips byte for byte.

/// A received value's bytes as the Worker's `Headers` string.
pub fn header_value_to_js(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::header_value_to_js;

    #[test]
    fn ascii_crosses_unchanged() {
        assert_eq!(header_value_to_js(b"a=b; c=d"), "a=b; c=d");
    }

    #[test]
    fn valid_utf8_stays_visible() {
        assert_eq!(header_value_to_js("x=café".as_bytes()), "x=café");
    }

    #[test]
    fn an_undecodable_byte_becomes_the_replacement_character() {
        assert_eq!(header_value_to_js(b"a\xe9b"), "a\u{fffd}b");
    }
}
