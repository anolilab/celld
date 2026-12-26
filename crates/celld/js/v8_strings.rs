// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Property-key strings the host builds from a literal, made once at compile
//! time instead of once per call.
//!
//! `v8::String::new` allocates a string in the isolate's heap and copies the
//! bytes into it. For a key the host reaches for on every request — `__cell`,
//! the nine components of a parsed URL — that allocation buys nothing, because
//! the bytes are fixed at compile time.
//! `v8::String::create_external_onebyte_const` builds the string resource as a
//! `const`, checking at compile time that the literal is ASCII and short
//! enough for V8, and [`key`] hands V8 a pointer to it. `OneByteConst` is
//! `Sync` and rusty_v8 allows several isolates to share one concurrently, so
//! one table serves the whole process.
//!
//! This removes the allocation and the copy, and nothing else. The result is
//! an *external* string, so V8 still hashes it and walks the receiver's shape
//! on every get and set. A function that the harness installs once and the
//! host calls on every event is therefore not solved here: it belongs in a
//! `v8::Global`, which skips the lookup as well. See `EventHooks` in `js.rs`.

/// Declare `&'static v8::OneByteConst` property keys from ASCII literals.
///
/// The literal is checked for ASCII and for length inside a `const fn`, so a
/// non-ASCII key fails the build rather than producing a corrupt string.
macro_rules! v8_static_strings {
    ($($ident:ident = $str:literal),* $(,)?) => {
        $(
            pub(crate) static $ident: v8::OneByteConst =
                v8::String::create_external_onebyte_const($str.as_bytes());
        )*
    };
}

// One table, declared here rather than beside each user: `OneByteConst` is
// `Sync` and isolate-independent, so a key declared twice would be two
// resources for one string with nothing to keep them in step.
v8_static_strings!(
    // The harness's runtime-state object, a property of the internals object.
    CELL = "__cell",
    // The internals object itself: the first parameter of every internal
    // script, and the only `__`-prefixed global a test build has.
    INTERNALS = "__celld",
    ENV = "env",
    // The stub call in an async frame of the harness.
    STUB_CALL = "celld.stubCall",
    // `op_url_parse` writes all nine on every `new URL(...)`.
    URL_PROTOCOL = "protocol",
    URL_USERNAME = "username",
    URL_PASSWORD = "password",
    URL_HOST = "host",
    URL_PORT = "port",
    URL_PATHNAME = "pathname",
    URL_SEARCH = "search",
    URL_HASH = "hash",
    URL_HREF = "href",
);

/// Materialise a constant key in this isolate.
///
/// Infallible in practice: V8 only refuses an external one-byte string when
/// the isolate cannot allocate the (pointer-sized) string object at all, and
/// every caller here is already inside a scope that would have failed first.
pub(crate) fn key<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    constant: &'static v8::OneByteConst,
) -> v8::Local<'s, v8::String> {
    v8::String::new_from_onebyte_const(scope, constant).expect("static key string")
}

/// Materialise a fixed internal JavaScript source without copying its bytes
/// into the isolate. The `OneByteConst` constructor checks the source encoding
/// at compile time, so this path also makes ASCII a structural invariant.
pub(super) fn source<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    constant: &'static v8::OneByteConst,
) -> v8::Local<'s, v8::String> {
    v8::String::new_from_onebyte_const(scope, constant).expect("static JavaScript source")
}

/// `text` as a V8 string, or a thrown `RangeError` when V8 will not hold it.
///
/// `v8::String::new` returns `None` for a string longer than V8 allows, which
/// an `unwrap` turns into a panic. A host op whose text a script controls (a
/// decoded body, a serialized URL, a JSON document) goes through here, so a
/// script that asks for too much gets the error V8 itself throws for the same
/// request and the op returns without a value.
///
/// Any exception V8 left pending is replaced, so the script sees one error.
pub(crate) fn string_or_throw<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    text: &str,
) -> Option<v8::Local<'s, v8::String>> {
    string_within(scope, text, usize::MAX)
}

/// [`string_or_throw`] with a ceiling of its own on the length of `text` in
/// bytes, below V8's, so the refusal can be tested without a half-gigabyte
/// string.
fn string_within<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    text: &str,
    most: usize,
) -> Option<v8::Local<'s, v8::String>> {
    if text.len() <= most {
        if let Some(string) = v8::String::new(scope, text) {
            return Some(string);
        }
    }
    let error = string_length_error(scope);
    scope.throw_exception(error);
    None
}

/// The `RangeError` V8 raises for a string it cannot build, for a promise to
/// reject with where nothing is thrown.
pub(crate) fn string_length_error<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> v8::Local<'s, v8::Value> {
    // A constant, so this one cannot fail the way the text just did.
    let message =
        v8::String::new(scope, "Invalid string length").unwrap_or_else(|| v8::String::empty(scope));
    v8::Exception::range_error(scope, message)
}

/// Return `text` from an op, or throw the `RangeError` of [`string_or_throw`].
pub(crate) fn return_string(
    scope: &mut v8::PinScope,
    rv: &mut v8::ReturnValue<v8::Value>,
    text: &str,
) {
    if let Some(string) = string_or_throw(scope, text) {
        rv.set(string.into());
    }
}

/// An error message as a V8 string. A message too long for V8 is replaced by
/// an empty one: the error is the point, and the thrower has no better place
/// to put the failure than the error it is already raising.
pub(crate) fn message_string<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    text: &str,
) -> v8::Local<'s, v8::String> {
    v8::String::new(scope, text).unwrap_or_else(|| v8::String::empty(scope))
}

/// `text` as a V8 string for host code that reports failure as an error, where
/// nothing can be thrown to a script: a request, message or event the host
/// hands to the Worker.
pub(crate) fn string_or_err<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    text: &str,
) -> anyhow::Result<v8::Local<'s, v8::String>> {
    v8::String::new(scope, text).ok_or_else(|| {
        anyhow::anyhow!(
            "a string of {} bytes is longer than V8 can hold",
            text.len()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_string_over_the_ceiling_throws_a_range_error_and_gives_nothing() {
        crate::js::Engine::init();
        let mut isolate = v8::Isolate::new(v8::CreateParams::default());
        v8::scope!(let handle, &mut isolate);
        let context = v8::Context::new(handle, Default::default());
        let scope = &mut v8::ContextScope::new(handle, context);
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let scope = &mut tc.init();
        assert!(string_within(scope, "abcdef", 3).is_none());
        let exception = scope.exception().expect("the helper threw");
        assert_eq!(
            exception.to_rust_string_lossy(scope),
            "RangeError: Invalid string length"
        );
    }

    #[test]
    fn a_string_within_the_ceiling_is_returned_and_throws_nothing() {
        crate::js::Engine::init();
        let mut isolate = v8::Isolate::new(v8::CreateParams::default());
        v8::scope!(let handle, &mut isolate);
        let context = v8::Context::new(handle, Default::default());
        let scope = &mut v8::ContextScope::new(handle, context);
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let scope = &mut tc.init();
        let string = string_within(scope, "abc", 3).expect("fits");
        assert_eq!(string.to_rust_string_lossy(scope), "abc");
        assert!(scope.exception().is_none());
    }
}
