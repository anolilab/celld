// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted from Cello (https://github.com/ryuzcorp/cello), Copyright 2026 Ryuz Corp., Apache-2.0.

//! ES module resolution and compilation.
//!
//! A specifier is either a builtin, whose source this module holds, or an
//! import of another worker, which resolves through the loader. Most builtins
//! are lazy: a module compiles the first time something reads its global, so
//! a worker that never touches `node:zlib` never compiles it.
use super::*;

macro_rules! static_source {
    ($name:ident, $file:literal) => {
        static $name: v8::OneByteConst =
            v8::String::create_external_onebyte_const(include_bytes!($file));
    };
}

static_source!(NODE_ASSERT_SOURCE, "node_assert.js");
static_source!(NODE_TIMERS_SOURCE, "node_timers.js");
static_source!(NODE_TEST_SOURCE, "node_test.js");
static_source!(NODE_UTIL_SOURCE, "node_util.js");
static_source!(NODE_EVENTS_SOURCE, "node_events.js");
static_source!(NODE_OS_SOURCE, "node_os.js");
static_source!(NODE_PATH_SOURCE, "node_path.js");
static_source!(NODE_URL_SOURCE, "node_url.js");
static_source!(NODE_BUFFER_SOURCE, "node_buffer.js");
static_source!(NODE_CRYPTO_SOURCE, "node_crypto.js");
static_source!(NODE_ASYNC_HOOKS_SOURCE, "node_async_hooks.js");
static_source!(
    NODE_DIAGNOSTICS_CHANNEL_SOURCE,
    "node_diagnostics_channel.js"
);
static_source!(NODE_STREAM_SOURCE, "node_stream.js");
static_source!(
    IDENTITY_TRANSFORM_STREAM_SOURCE,
    "identity_transform_stream.js"
);
static_source!(COMPRESSION_STREAMS_SOURCE, "compression_streams.js");
static_source!(BYTE_STREAMS_SOURCE, "byte_streams.js");
static_source!(SET_IMMEDIATE_SOURCE, "set_immediate.js");
static_source!(URL_PATTERN_SOURCE, "url_pattern.js");

pub(super) fn compile_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
    src: &str,
) -> Option<v8::Local<'s, v8::Module>> {
    let name = v8::String::new(scope, name)?;
    let source = v8::String::new(scope, src)?;
    let origin = v8::ScriptOrigin::new(
        scope,
        name.into(),
        0,
        0,
        false,
        0,
        None,
        false,
        false,
        true,
        None,
    );
    let mut src = v8::script_compiler::Source::new(source, Some(&origin));
    v8::script_compiler::compile_module(scope, &mut src)
}

/// specifier -> pre-compiled module. Plain keys serve static resolution, and
/// `dyn:` keys serve dynamic resolution and cache full-surface builtins.
///
/// **An isolate slot, not a thread-local.** These are `Global<Module>`
/// handles into *one* isolate's heap. Under D1 several isolates are built and
/// entered from the same tokio worker, so a thread-local made them share one
/// table: `register_stubs` clearing it for a new isolate wiped a live one's
/// stubs, and `dynamic_namespace` could localise a handle belonging to a
/// different isolate — not a wrong answer but an invalid one. The registry
/// belongs to the isolate because its contents do.
#[derive(Default)]
pub(super) struct ModuleRegistry {
    modules: Mutex<HashMap<String, v8::Global<v8::Module>>>,
    /// Canonical names for source modules. V8 passes only the referrer module
    /// to the static resolve callback, so the registry must retain the name
    /// that relative imports use as their base.
    source_names: Mutex<Vec<(v8::Global<v8::Module>, String)>>,
    /// The host-generated stubs: the only modules whose `celld:internals`
    /// import resolves. A user module that names the specifier is refused
    /// by [`resolve_external`], so the internals object stays out of reach
    /// of every bundle and every loaded worker.
    trusted: Mutex<Vec<v8::Global<v8::Module>>>,
    internals: Mutex<Option<v8::Global<v8::Module>>>,
}

impl ModuleRegistry {
    /// Register `module` under every spec in `specs`. `trusted` admits it to
    /// `celld:internals`, and is the only way in: every host-generated stub
    /// registers here, and a user module never passes `true`.
    fn register(
        &self,
        scope: &mut v8::PinScope,
        specs: impl IntoIterator<Item = String>,
        module: v8::Local<v8::Module>,
        trusted: bool,
        source_name: Option<&str>,
    ) {
        let global = v8::Global::new(scope, module);
        if trusted {
            self.trusted.lock().unwrap().push(global.clone());
        }
        if let Some(source_name) = source_name {
            self.source_names
                .lock()
                .unwrap()
                .push((global.clone(), source_name.to_string()));
        }
        let mut modules = self.modules.lock().unwrap();
        for spec in specs {
            modules.insert(spec, global.clone());
        }
    }

    fn source_name(
        &self,
        scope: &mut v8::PinScope,
        module: v8::Local<v8::Module>,
    ) -> Option<String> {
        self.source_names
            .lock()
            .unwrap()
            .iter()
            .find(|(registered, _)| v8::Local::new(scope, registered) == module)
            .map(|(_, name)| name.clone())
    }

    fn trusts(&self, scope: &mut v8::PinScope, module: v8::Local<v8::Module>) -> bool {
        self.trusted
            .lock()
            .unwrap()
            .iter()
            .any(|trusted| v8::Local::new(scope, trusted) == module)
    }
}

/// The specifier the stubs import the internals object from. It is not a
/// builtin: `is_external` does not know it, so a dynamic import() of it
/// rejects, and a static import from a user module fails to link.
const INTERNALS_SPECIFIER: &str = "celld:internals";

/// The host module of the Python Worker bundle that `celld deploy` builds.
/// Its one export condemns the calling isolate; see `op_isolate_condemn`.
const PYTHON_HOST_SPECIFIER: &str = "celld:python";

/// One synthetic module per isolate whose default export is the internals
/// object, built the first time a stub links.
fn internals_module<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Module> {
    let registry = modreg(scope);
    let cached = registry
        .internals
        .lock()
        .unwrap()
        .as_ref()
        .map(|module| v8::Local::new(scope, module));
    if let Some(module) = cached {
        return module;
    }
    let name = v8::String::new(scope, INTERNALS_SPECIFIER).unwrap();
    let default = v8::String::new(scope, "default").unwrap();
    let module =
        v8::Module::create_synthetic_module(scope, name, &[default], internals_evaluation_steps);
    *registry.internals.lock().unwrap() = Some(v8::Global::new(scope, module));
    module
}

fn internals_evaluation_steps<'s>(
    context: v8::Local<'s, v8::Context>,
    module: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Value>> {
    v8::callback_scope!(unsafe scope, context);
    let internals = internals(scope);
    let default = v8::String::new(scope, "default").unwrap();
    module.set_synthetic_module_export(scope, default, internals.into())?;
    Some(v8::undefined(scope).into())
}

/// Compile a host-generated stub that imports `celld:internals` and register
/// it under `spec` as a trusted referrer.
fn register_internal_stub(scope: &mut v8::PinScope, spec: &str, source: &str) {
    let Some(module) = compile_module(scope, spec, source) else {
        tracing::warn!(%spec, "module stub failed to compile");
        return;
    };
    modreg(scope).register(scope, [spec.to_string()], module, true, None);
}

fn modreg(scope: &mut v8::PinScope) -> Arc<ModuleRegistry> {
    scope
        .get_slot::<Arc<ModuleRegistry>>()
        .cloned()
        .expect("isolate has no module registry")
}

/// Is `spec` an external builtin (`node:*`, `cloudflare:*`, `celld:python`,
/// or a bare node builtin)? esbuild bundles every npm dep inline and leaves
/// only builtins external, so a remaining bare specifier is a node builtin.
fn is_external(spec: &str) -> bool {
    if spec.starts_with("node:") || spec.starts_with("cloudflare:") || spec == PYTHON_HOST_SPECIFIER
    {
        return true;
    }
    // bare builtin, or a builtin submodule like `stream/promises`
    BARE_NODE_BUILTINS.contains(&spec)
        || BARE_NODE_BUILTINS.contains(&spec.split('/').next().unwrap_or(""))
}

/// The import statement. Its clause is scanned for names by
/// [`import_clause_names`], not by a pattern, because a name may be a string
/// and the braces may hold comments.
///
/// `Regex::new` compiles the pattern to a program and builds the matcher
/// scaffolding around it, so it is far more expensive than the scan itself on
/// a small bundle. The pattern was a function local, so an isolate paid that
/// cost once for the main module and once more for each sibling module of a
/// Worker Loader bundle — on every isolate build.
static IMPORT_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    // A minifier can join `import` to `{` or `*`, but a default binding must
    // keep whitespace. Preserve that token boundary so an identifier that
    // starts with `import` cannot look like an import statement.
    regex::Regex::new(r#"\bimport(\s+[^;]*?|\s*[{*][^;]*?)\s*from\s*["']([^"']+)["']"#).unwrap()
});

/// External specifier -> the bindings a bundle pulls from it.
pub(crate) type ExternalImports =
    std::collections::BTreeMap<String, std::collections::BTreeSet<String>>;

/// Scan a bundle for its external (`cloudflare:*` / `node:*`) imports and the
/// named/default bindings pulled from each. V8 static-links these, so a stub
/// must provide exactly these names; namespace imports (`* as x`) need none.
///
/// The pattern also matches inside comments and strings, so a scanned name is
/// text from the bundle, not necessarily a binding. Only a well-formed name
/// is kept, and the stub quotes every name it emits ([`stub_source`]).
pub(crate) fn scan_external_imports(src: &str) -> ExternalImports {
    let mut map = ExternalImports::default();
    for cap in IMPORT_RE.captures_iter(src) {
        if !is_external(&cap[2]) {
            continue;
        }
        let clause = cap[1].trim();
        let set = map.entry(cap[2].to_string()).or_default();
        let (named, outside) = import_clause_names(clause);
        set.extend(named);
        let head = outside
            .split('*')
            .next()
            .unwrap_or("")
            .trim()
            .trim_end_matches(',')
            .trim();
        if !head.is_empty() {
            set.insert("default".into());
        } // default import
          // `import * as x` consumes the whole namespace; the stub must then
          // export the module's full surface, not just the scanned names.
        if outside.contains('*') {
            set.insert("*".into());
        }
    }
    map
}

/// The names an import clause takes from its module, and the text of the
/// clause outside its braces. `{ a, b as c, "d e" as f }` names `a`, `b` and
/// `d e`: the name the module exports, not the local binding.
///
/// A name is an identifier or a string literal, and comments may stand
/// between any two tokens. Anything else ends the list: V8 rejects such a
/// module itself, so no name after it is one the bundle can bind.
fn import_clause_names(clause: &str) -> (Vec<String>, String) {
    let Some(open) = open_brace(clause) else {
        return (Vec::new(), clause.to_string());
    };
    let mut names = Vec::new();
    let mut rest = &clause[open + 1..];
    let close = loop {
        rest = skip_trivia(rest);
        match rest.chars().next() {
            Some(',') => rest = &rest[1..],
            Some('}') => break clause.len() - rest.len() + 1,
            _ => {
                let Some((name, after)) = module_export_name(rest) else {
                    // Not a name: ignore the rest of the clause.
                    return (names, clause[..open].to_string());
                };
                rest = skip_trivia(after);
                // `name as local`; `as` is itself a name when nothing follows it
                // (`as` spelled with an escape is not the keyword.)
                if let Some(word) = identifier(rest) {
                    if word.text == "as" && !word.escaped {
                        rest = word.after;
                        // The local binding never reaches the stub: whatever
                        // it is made of, it only has to be skipped.
                        if let Some(local) = local_identifier(skip_trivia(rest)) {
                            rest = local.after;
                        }
                    }
                }
                // A name counts only when the list goes on or ends after it.
                if !skip_trivia(rest).starts_with([',', '}']) {
                    return (names, clause[..open].to_string());
                }
                names.push(name);
            }
        }
    };
    let outside = format!("{}{}", &clause[..open], &clause[close..]);
    (names, outside)
}

/// The first `{` in `clause` outside a comment and outside a name: a default
/// binding or a namespace alias can hold one in an escape (`\u{20BB7}`).
fn open_brace(clause: &str) -> Option<usize> {
    let mut rest = clause;
    loop {
        let trimmed = skip_trivia(rest);
        let at = clause.len() - trimmed.len();
        let c = trimmed.chars().next()?;
        if c == '{' {
            return Some(at);
        }
        rest = match local_identifier(trimmed) {
            Some(name) => name.after,
            None => &trimmed[c.len_utf8()..],
        };
    }
}

/// `text` without the whitespace and comments at its start.
fn skip_trivia(mut text: &str) -> &str {
    loop {
        text = text.trim_start();
        if let Some(line) = text.strip_prefix("//") {
            text = line
                .find(['\n', '\r', '\u{2028}', '\u{2029}'])
                .map_or("", |i| &line[i..]);
        } else if let Some(block) = text.strip_prefix("/*") {
            text = block.find("*/").map_or("", |i| &block[i + 2..]);
        } else {
            return text;
        }
    }
}

/// An identifier read from the start of a text.
struct Identifier<'a> {
    /// The name, with every escape decoded.
    text: String,
    /// What follows the identifier.
    after: &'a str,
    /// Whether any character was written as an escape.
    escaped: bool,
}

/// An identifier at the start of `text`. A character outside ASCII counts when
/// it is not whitespace: ID_Continue also admits combining marks and joiners,
/// so a stricter test would drop real bindings (`import { नमस्ते } from ...`).
/// The stub quotes the name, so the scanner need not be strict there.
///
/// A `\uXXXX` or `\u{X...}` escape is decoded, as bundlers write every
/// non-ASCII name that way (`Gr\u00F6\u00DFe`). A decoded character must be a
/// real identifier character (ID_Start, then ID_Continue, which is what the
/// language says and so what a JavaScript parser accepts), so an escape cannot
/// name a quote, a space, a control character or a lone surrogate, nor start a
/// name with a digit or a combining mark; such a name is not an identifier.
fn identifier(text: &str) -> Option<Identifier<'_>> {
    read_identifier(text, true)
}

/// A name that is only skipped, because it never reaches the stub (a local
/// binding): an escape in it must be well formed, and what it decodes to is not
/// checked.
fn local_identifier(text: &str) -> Option<Identifier<'_>> {
    read_identifier(text, false)
}

/// Whether `c` is an ID_Start character, which the identifier grammar admits
/// at the start of a name. The XID properties leave out a few characters the
/// grammar accepts (U+037A, U+309B, ...), so the `regex` crate's ID_Start is
/// used. Its tables are Unicode 16 and V8's are Unicode 17: a character added
/// in the newer version is unknown here. That matters only for an escaped name
/// of a built-in export, which no such character names today.
fn is_id_start(c: char) -> bool {
    static ID_START: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"^\p{ID_Start}$").unwrap());
    c.is_ascii_alphabetic() || (!c.is_ascii() && ID_START.is_match(c.encode_utf8(&mut [0; 4])))
}

/// Whether `c` is an ID_Continue character, which the identifier grammar admits
/// after the first one.
fn is_id_continue(c: char) -> bool {
    static ID_CONTINUE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"^\p{ID_Continue}$").unwrap());
    c.is_ascii_alphanumeric()
        || c == '_'
        || (!c.is_ascii() && ID_CONTINUE.is_match(c.encode_utf8(&mut [0; 4])))
}

fn read_identifier(text: &str, strict: bool) -> Option<Identifier<'_>> {
    let raw_char = |c: char| {
        c == '$' || c == '_' || c.is_ascii_alphanumeric() || (!c.is_ascii() && !c.is_whitespace())
    };
    let mut name = String::new();
    let mut escaped = false;
    let mut chars = text.char_indices();
    let mut end = text.len();
    while let Some((i, c)) = chars.next() {
        let next = if c == '\\' {
            if chars.next()?.1 != 'u' {
                return None;
            }
            escaped = true;
            let code = unicode_escape(&mut chars)?;
            if strict {
                let decoded = char::from_u32(code)?;
                let valid = if name.is_empty() {
                    decoded == '$' || decoded == '_' || is_id_start(decoded)
                } else {
                    decoded == '$'
                        || decoded == '\u{200c}'
                        || decoded == '\u{200d}'
                        || is_id_continue(decoded)
                };
                valid.then_some(decoded)
            } else {
                // Not a name anyone reads: any code point stands in.
                Some(char::from_u32(code).unwrap_or(char::REPLACEMENT_CHARACTER))
            }
        } else if raw_char(c) && !(name.is_empty() && c.is_ascii_digit()) {
            Some(c)
        } else {
            None
        };
        match next {
            Some(c) => name.push(c),
            None if c == '\\' => return None,
            None => {
                end = i;
                break;
            }
        }
    }
    if name.is_empty() {
        return None;
    }
    Some(Identifier {
        text: name,
        after: &text[end..],
        escaped,
    })
}

/// The name an import takes from its module at the start of `text`: an
/// identifier, or a string literal read to its value.
fn module_export_name(text: &str) -> Option<(String, &str)> {
    if let Some(name) = identifier(text) {
        return Some((name.text, name.after));
    }
    let quote = text.chars().next().filter(|c| matches!(c, '"' | '\''))?;
    let mut value = String::new();
    let mut chars = text[1..].char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            c if c == quote => return Some((value, &text[i + 2..])),
            '\n' | '\r' => return None,
            '\\' => value.push(string_escape(&mut chars)?),
            c => value.push(c),
        }
    }
    None
}

/// One escape sequence of a string literal, after its backslash. `None` for
/// a sequence that is not a well-formed string name, including a lone
/// surrogate.
fn string_escape(chars: &mut std::str::CharIndices) -> Option<char> {
    let (_, c) = chars.next()?;
    Some(match c {
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        'b' => '\u{8}',
        'f' => '\u{c}',
        'v' => '\u{b}',
        '0' => '\0',
        'x' => char::from_u32(hex_digits(chars, 2)?)?,
        'u' => {
            let code = unicode_escape(chars)?;
            match char::from_u32(code) {
                Some(c) => c,
                // A surrogate pair written as two escapes is one character.
                None if (0xd800..0xdc00).contains(&code) => {
                    let (_, backslash) = chars.next()?;
                    let (_, u) = chars.next()?;
                    let low = hex_digits(chars, 4)?;
                    if backslash != '\\' || u != 'u' || !(0xdc00..0xe000).contains(&low) {
                        return None;
                    }
                    char::from_u32(0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00))?
                }
                None => return None,
            }
        }
        c if c.is_ascii_digit() => return None,
        c => c,
    })
}

/// The code point of a `\\u` escape after its `u`: four hex digits, or hex
/// digits in braces.
fn unicode_escape(chars: &mut std::str::CharIndices) -> Option<u32> {
    if chars.clone().next()?.1 == '{' {
        chars.next();
        let mut code = 0u32;
        let mut digits = 0;
        loop {
            let (_, digit) = chars.next()?;
            if digit == '}' {
                return (digits > 0).then_some(code);
            }
            code = code.checked_mul(16)?.checked_add(digit.to_digit(16)?)?;
            digits += 1;
        }
    } else {
        hex_digits(chars, 4)
    }
}

fn hex_digits(chars: &mut std::str::CharIndices, count: usize) -> Option<u32> {
    (0..count).try_fold(0u32, |code, _| {
        Some(code * 16 + chars.next()?.1.to_digit(16)?)
    })
}

/// A stub ES module for `spec`. `cloudflare:workers` binds the real DO base
/// class from the harness; every other builtin routes to a pass-through proxy
/// so evaluation never crashes on an unsupported node/cf API.
/// A module Cells really implements in JS. Its source is injected into the
/// generated stub module, and `register_stubs` only builds stubs for
/// specifiers a bundle actually imports — so an isolate that never imports it
/// pays nothing at load. `global` is the internals property the source
/// defines and doubles as the redefinition guard when a bundle imports
/// several aliases.
struct LazyModule {
    specs: &'static [&'static str],
    global: &'static str,
    source: &'static v8::OneByteConst,
}

const LAZY_MODULES: &[LazyModule] = &[
    LazyModule {
        specs: &["assert", "node:assert"],
        global: "__assertModule",
        source: &NODE_ASSERT_SOURCE,
    },
    LazyModule {
        specs: &["assert/strict", "node:assert/strict"],
        global: "__assertStrictModule",
        source: &NODE_ASSERT_SOURCE,
    },
    LazyModule {
        specs: &["timers/promises", "node:timers/promises"],
        global: "__timersPromises",
        source: &NODE_TIMERS_SOURCE,
    },
    LazyModule {
        specs: &["test", "node:test", "node:test/reporters"],
        global: "__nodeTest",
        source: &NODE_TEST_SOURCE,
    },
    LazyModule {
        specs: &["util", "node:util"],
        global: "__utilModule",
        source: &NODE_UTIL_SOURCE,
    },
    // Same source, different namespace: node:util/types has the type
    // predicates as its named exports. The shared source defines both
    // globals, so either entry's guard covers the other.
    LazyModule {
        specs: &["util/types", "node:util/types"],
        global: "__utilTypesModule",
        source: &NODE_UTIL_SOURCE,
    },
    LazyModule {
        specs: &["events", "node:events"],
        global: "__eventsModule",
        source: &NODE_EVENTS_SOURCE,
    },
    LazyModule {
        specs: &["os", "node:os"],
        global: "__osModule",
        source: &NODE_OS_SOURCE,
    },
    LazyModule {
        specs: &["path", "node:path", "path/posix", "node:path/posix"],
        global: "__pathModule",
        source: &NODE_PATH_SOURCE,
    },
    LazyModule {
        specs: &["url", "node:url"],
        global: "__urlModule",
        source: &NODE_URL_SOURCE,
    },
    // Same source; either entry's guard covers the other.
    LazyModule {
        specs: &["path/win32", "node:path/win32"],
        global: "__pathWin32Module",
        source: &NODE_PATH_SOURCE,
    },
    // Shares its source with the `Buffer` LAZY_GLOBALS entry; the script
    // is self-guarded, so whichever seam runs first wins and the other
    // reuses the same classes.
    LazyModule {
        specs: &["buffer", "node:buffer"],
        global: "__buffer",
        source: &NODE_BUFFER_SOURCE,
    },
    LazyModule {
        specs: &["crypto", "node:crypto"],
        global: "__cryptoModule",
        source: &NODE_CRYPTO_SOURCE,
    },
    LazyModule {
        specs: &["async_hooks", "node:async_hooks"],
        global: "__asyncHooksModule",
        source: &NODE_ASYNC_HOOKS_SOURCE,
    },
    LazyModule {
        specs: &["diagnostics_channel", "node:diagnostics_channel"],
        global: "__diagnosticsChannelModule",
        source: &NODE_DIAGNOSTICS_CHANNEL_SOURCE,
    },
    // One source defines the whole stream family; whichever entry runs
    // first, its guard covers the others.
    LazyModule {
        specs: &["stream", "node:stream"],
        global: "__streamModule",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/promises", "node:stream/promises"],
        global: "__streamPromises",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/web", "node:stream/web"],
        global: "__streamWeb",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/consumers", "node:stream/consumers"],
        global: "__streamConsumers",
        source: &NODE_STREAM_SOURCE,
    },
];

/// A global whose definition only compiles when something reads the name.
/// One script may define several names; touching any of them installs them
/// all. A bundle that names none pays only the `SetLazyDataProperty` calls
/// at boot, so this is where a new global belongs unless the prelude has to
/// see it.
struct LazyGlobal {
    names: &'static [&'static str],
    source: &'static v8::OneByteConst,
}

const LAZY_GLOBALS: &[LazyGlobal] = &[
    LazyGlobal {
        names: &["IdentityTransformStream", "FixedLengthStream"],
        source: &IDENTITY_TRANSFORM_STREAM_SOURCE,
    },
    LazyGlobal {
        names: &["CompressionStream", "DecompressionStream"],
        source: &COMPRESSION_STREAMS_SOURCE,
    },
    LazyGlobal {
        names: &[
            "ReadableByteStreamController",
            "ReadableStreamBYOBReader",
            "ReadableStreamBYOBRequest",
        ],
        source: &BYTE_STREAMS_SOURCE,
    },
    LazyGlobal {
        names: &["Buffer"],
        source: &NODE_BUFFER_SOURCE,
    },
    LazyGlobal {
        names: &["setImmediate", "clearImmediate"],
        source: &SET_IMMEDIATE_SOURCE,
    },
    LazyGlobal {
        names: &["URLPattern"],
        source: &URL_PATTERN_SOURCE,
    },
];

/// Runs once per group, the first time one of its names is read. V8 then
/// replaces the accessor with the returned value, so the script never
/// compiles twice. A read that fails throws, and V8 keeps the accessor, so the
/// next read tries again: the first read of a name can come from a script that
/// has used up its stack, and that must cost the script, not the process.
fn lazy_global_getter(
    scope: &mut v8::PinScope,
    name: v8::Local<v8::Name>,
    args: v8::PropertyCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    v8::tc_scope!(let scope, scope);
    if let Some(value) = load_lazy_global(scope, name, args.data()) {
        rv.set(value);
        return;
    }
    if !scope.has_caught() {
        if let Some(message) = v8::String::new(scope, "a built-in global failed to load") {
            let exception = v8::Exception::error(scope, message);
            scope.throw_exception(exception);
        }
    }
    scope.rethrow();
}

/// The value of one lazy global, after running the script of its group. `None`
/// when V8 could not run it, with the exception pending.
fn load_lazy_global<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: v8::Local<v8::Name>,
    group: v8::Local<v8::Value>,
) -> Option<v8::Local<'s, v8::Value>> {
    let group = LAZY_GLOBALS.get(usize::try_from(group.integer_value(scope)?).ok()?)?;
    let code = v8_strings::source(scope, group.source);
    let arguments = internal_arguments(scope);
    let exports = super::bootstrap::run_internal_script(scope, None, code, &arguments).ok()?;
    let exports: v8::Local<v8::Object> = exports.try_into().ok()?;
    let value = exports.get(scope, name.into())?;
    // The group's other names are still lazy; define them now or reading one
    // would compile the same script again. Not this one — V8 asserts the
    // property is still an accessor when the getter returns.
    let global = scope.get_current_context().global(scope);
    for other in group.names {
        let key = v8::String::new(scope, other)?;
        if name.strict_equals(key.into()) {
            continue;
        }
        let value = exports.get(scope, key.into())?;
        global.create_data_property(scope, key.into(), value)?;
    }
    Some(value)
}

pub(super) fn install_lazy_globals(scope: &mut v8::PinScope) -> Result<()> {
    let global = scope.get_current_context().global(scope);
    for (i, group) in LAZY_GLOBALS.iter().enumerate() {
        let data = v8::Integer::new(scope, i as i32);
        for name in group.names {
            let key = v8::String::new(scope, name).unwrap();
            global.set_lazy_data_property_with_data(
                scope,
                key.into(),
                lazy_global_getter,
                data.into(),
                v8::PropertyAttribute::NONE,
                v8::SideEffectType::HasSideEffect,
                v8::SideEffectType::HasSideEffect,
            );
        }
    }
    Ok(())
}

/// Globals already installed by the src/js/harness for partially supported
/// builtins. These cost every isolate, so new modules belong in
/// `LAZY_MODULES` instead.
fn eager_module_global(spec: &str) -> Option<&'static str> {
    EAGER_MODULES
        .iter()
        .find(|(specs, _)| specs.contains(&spec))
        .map(|(_, global)| *global)
}

const EAGER_MODULES: &[(&[&str], &str)] = &[
    (&["fs", "node:fs"], "__fs"),
    (&["fs/promises", "node:fs/promises"], "__fsPromises"),
    (&["zlib", "node:zlib"], "__zlibModule"),
    (&["process", "node:process"], "__process"),
];

/// A `node:` import the runtime has no implementation for: its stub imports
/// fine and throws on the first call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnsupportedImport {
    /// The module as `node:name`, whichever form the bundle used.
    pub specifier: String,
    /// What to use instead, when there is something.
    pub alternative: Option<&'static str>,
}

/// Is `spec` a module the runtime serves? The lookup is the stub builder's,
/// on the specifier as written: `node:test/reporters` is served, a bare
/// `test/reporters` is not.
fn is_implemented_builtin(spec: &str) -> bool {
    LAZY_MODULES.iter().any(|m| m.specs.contains(&spec)) || eager_module_global(spec).is_some()
}

/// What a Worker can use in place of a module celld does not implement.
fn alternative(name: &str) -> Option<&'static str> {
    Some(match name.split('/').next().unwrap_or(name) {
        "http" | "https" | "http2" => "the global fetch()",
        "net" | "tls" => "connect() from cloudflare:sockets",
        "dns" => "DNS over HTTPS with fetch()",
        "querystring" => "URLSearchParams",
        "string_decoder" => "TextDecoder",
        "timers" => "the global setTimeout and node:timers/promises",
        "console" => "the global console",
        "perf_hooks" => "the global performance",
        "readline" => "streams over fetch() bodies",
        _ => return None,
    })
}

/// The `node:` built-ins among `specifiers` that celld does not implement,
/// once each and sorted. A specifier is judged as the runtime resolves it, as
/// written; a bare `https` is the same module as `node:https`.
/// `cloudflare:*` specifiers and everything the bundler inlined are not
/// Node.js built-ins and are skipped.
pub(crate) fn unsupported_node_imports<'a>(
    specifiers: impl IntoIterator<Item = &'a str>,
) -> Vec<UnsupportedImport> {
    let names: std::collections::BTreeSet<&str> = specifiers
        .into_iter()
        .filter(|spec| !is_implemented_builtin(spec))
        .filter_map(|spec| match spec.strip_prefix("node:") {
            Some(name) => Some(name),
            None => (!spec.contains(':') && is_external(spec)).then_some(spec),
        })
        .collect();
    names
        .into_iter()
        .map(|name| UnsupportedImport {
            specifier: format!("node:{name}"),
            alternative: alternative(name),
        })
        .collect()
}

/// Materialize an imported builtin from its external source before its small
/// ES module wrapper links. The old wrapper concatenated the full setup text,
/// which turned a shared static source back into one owned string per isolate.
///
/// `Ok(None)` is a specifier that is not a lazy module. A lazy module whose
/// source fails to run is an error: the import would otherwise bind a stub
/// over a backing object that does not exist.
fn install_lazy_module(
    scope: &mut v8::PinScope,
    spec: &str,
) -> Result<Option<&'static LazyModule>> {
    if matches!(eager_module_global(spec), Some("__fs" | "__fsPromises")) {
        actor_runtime_state(scope)
            .tmp_tokens
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let Some(module) = LAZY_MODULES
        .iter()
        .find(|module| module.specs.contains(&spec))
    else {
        return Ok(None);
    };
    if internal_value(scope, module.global).is_some() {
        return Ok(Some(module));
    }
    let code = v8_strings::source(scope, module.source);
    let arguments = internal_arguments(scope);
    super::bootstrap::run_internal_script(scope, None, code, &arguments)
        .with_context(|| format!("the built-in module {spec} failed to load"))?;
    Ok(Some(module))
}

fn stub_source(spec: &str, names: &std::collections::BTreeSet<String>) -> String {
    let cf = spec == "cloudflare:workers";
    let cf_sockets = spec == "cloudflare:sockets";
    let cf_email = spec == "cloudflare:email";
    // `cloudflare:workflows` is real, not a pass-through proxy: its one
    // export is `NonRetryableError`, and a proxy standing in for an Error
    // subclass would make `throw new NonRetryableError(...)` throw a value
    // the retry policy cannot recognize — the step would retry, silently.
    let cf_workflows = spec == "cloudflare:workflows";
    let python_host = spec == PYTHON_HOST_SPECIFIER;
    let lazy = LAZY_MODULES.iter().find(|m| m.specs.contains(&spec));
    let eager = eager_module_global(spec);
    let base = if cf {
        "__celld.__cf".to_string()
    } else if cf_sockets {
        "__celld.__cfSockets".to_string()
    } else if cf_email {
        "__celld.__cfEmail".to_string()
    } else if cf_workflows {
        "__celld.__cfWorkflows".to_string()
    } else if python_host {
        "__celld.__pythonHost".to_string()
    } else if let Some(m) = lazy {
        format!("__celld.{}", m.global)
    } else if let Some(global) = eager {
        format!("__celld.{global}")
    } else {
        // Unsupported: a path-carrying stub whose property walks stay
        // inert but whose calls throw, so first use fails loudly with the
        // specifier in the message instead of silently passing through.
        format!(
            "__celld.__nodeStubFor({})",
            serde_json::to_string(spec).unwrap()
        )
    };
    let mut out = internals_import();
    let mut index = 0usize;
    for n in names {
        if n == "*" {
            continue; // namespace imports take the full-surface path
        } else if n == "default" {
            out.push_str(&format!("export default {base};\n"));
        } else {
            // A scanned name is text from the bundle: it reaches the stub
            // only inside JSON strings, as `full_surface_source` does.
            let quoted = serde_json::to_string(n).unwrap();
            out.push_str(&format!(
                "const __e{index} = {base}[{quoted}]; export {{ __e{index} as {quoted} }};\n"
            ));
            index += 1;
        }
    }
    out
}

/// The first line of every host-generated stub.
fn internals_import() -> String {
    format!("import __celld from {INTERNALS_SPECIFIER:?};\n")
}

/// Compile one stub module per external specifier into the isolate's module
/// registry. Run before
/// instantiating a real bundle; `resolve_external` then serves them.
pub(super) fn register_stubs(scope: &mut v8::PinScope, config: &WorkerConfig) -> Result<()> {
    let registry = modreg(scope);
    registry.modules.lock().unwrap().clear();
    registry.trusted.lock().unwrap().clear();
    // One stub per builtin, exporting the names every module of the worker
    // imports from it: the main module and each sibling bind the same stub,
    // so a stub built from the main module's names alone would leave a
    // sibling's other named imports unresolved.
    let mut imports = config.main_imports.clone();
    for (_name, _source, sibling) in config.es_modules() {
        for (spec, names) in sibling {
            imports
                .entry(spec.clone())
                .or_default()
                .extend(names.iter().cloned());
        }
    }
    for (spec, names) in &imports {
        install_lazy_module(scope, spec)?;
        // `import * as x` binds the whole namespace, so the stub's exports
        // must be the module's full surface — probed from the backing
        // object, like dynamic import() — not just the scanned names.
        let s = if names.contains("*") {
            full_surface_source(scope, spec, names).unwrap_or_else(|| stub_source(spec, names))
        } else {
            stub_source(spec, names)
        };
        register_internal_stub(scope, spec, &s);
    }
    // sibling text modules (wrangler Text rule: `import md from './x.md'`)
    for (spec, source) in &config.modules {
        let ModuleSource::Text(content) = source else {
            continue;
        };
        let s = format!(
            "export default {};",
            serde_json::to_string(content).unwrap()
        );
        match compile_module(scope, spec, &s) {
            Some(m) => modreg(scope).register(scope, [spec.clone()], m, false, None),
            None => tracing::warn!(%spec, "text module failed to compile"),
        }
    }
    tracing::debug!(
        mods = modreg(scope).modules.lock().unwrap().len(),
        "registered import stubs + text modules"
    );
    Ok(())
}

/// Compile `source` and insert it into the isolate's module registry under
/// both `name` and `./name`, so bare and relative sibling imports resolve to
/// one module.
fn register_sibling_module(scope: &mut v8::PinScope, name: &str, source: &str, trusted: bool) {
    let Some(m) = compile_module(scope, name, source) else {
        tracing::warn!(%name, "sibling module failed to compile");
        return;
    };
    register_named_module(scope, name, m, trusted);
}

fn register_named_module(
    scope: &mut v8::PinScope,
    name: &str,
    module: v8::Local<v8::Module>,
    trusted: bool,
) {
    // The dynamic key makes the same module available to import() without
    // making a narrow static builtin stub look like a full namespace.
    let specs = [name.to_string(), format!("./{name}")]
        .into_iter()
        .flat_map(|spec| [format!("dyn:{spec}"), spec]);
    modreg(scope).register(scope, specs, module, trusted, Some(name));
}

/// Compiled-wasm modules shared process-wide: the first isolate to see a blob
/// compiles it and caches the `CompiledWasmModule`; every later isolate (each
/// pool thread, each DO cell activation) rehydrates that without recompiling,
/// as workerd does via `FromCompiledModule`. Bounded LRU: deployed modules
/// are fixed at startup (a redeploy restarts the process), but the Worker
/// Loader can stream in distinct wasm blobs at runtime, so modules that
/// evicted dynamic workers leave behind age out instead of accumulating
/// for the life of the daemon.
#[derive(Default)]
struct CompiledWasmCache {
    entries: HashMap<[u8; 32], (v8::CompiledWasmModule, u64)>,
    tick: u64,
}

const MAX_COMPILED_WASM_MODULES: usize = 32;

impl CompiledWasmCache {
    fn get(&mut self, hash: &[u8; 32]) -> Option<&v8::CompiledWasmModule> {
        self.tick += 1;
        let tick = self.tick;
        self.entries.get_mut(hash).map(|(module, used)| {
            *used = tick;
            &*module
        })
    }

    fn insert(&mut self, hash: [u8; 32], module: v8::CompiledWasmModule) {
        if self.entries.len() >= MAX_COMPILED_WASM_MODULES {
            let lru = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(hash, _)| *hash);
            if let Some(lru) = lru {
                self.entries.remove(&lru);
            }
        }
        self.tick += 1;
        self.entries.insert(hash, (module, self.tick));
    }
}

/// Compile wasm bytes behind a TryCatch (so invalid bytes cannot leave a
/// pending exception dangling over the rest of the load) and record the
/// compiled module in the shared cache for later isolates. The compile runs
/// outside the cache lock; only the insert takes it.
fn compile_wasm<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    bytes: &[u8],
    hash: [u8; 32],
    cache: &Mutex<CompiledWasmCache>,
) -> Result<v8::Local<'s, v8::WasmModuleObject>, String> {
    let compiled = {
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let tcs = &mut tc.init();
        match v8::WasmModuleObject::compile(tcs, bytes) {
            Some(module) => {
                cache
                    .lock()
                    .unwrap()
                    .insert(hash, module.get_compiled_module());
                Ok(v8::Global::new(tcs, module))
            }
            None => Err(exc!(tcs)),
        }
    };
    compiled.map(|module| v8::Local::new(scope, &module))
}

/// Register each sibling wasm module under its name and `./name` as a stub
/// whose default export is the compiled `WebAssembly.Module` — the shape
/// workerd gives a `CompiledWasm` module import, which is what
/// wasm-bindgen/workers-rs bundles expect from `import x from "./x.wasm"`.
/// Each stub reads its compiled module from `__celld.__wasmModules`, and
/// its one-time evaluation consumes that entry.
pub(super) fn register_wasm_modules(scope: &mut v8::PinScope, modules: &[(String, ModuleSource)]) {
    static COMPILED: OnceLock<Mutex<CompiledWasmCache>> = OnceLock::new();
    let wasm = modules.iter().filter_map(|(name, source)| match source {
        ModuleSource::Wasm(bytes) => Some((name, bytes)),
        _ => None,
    });
    let mut table = None;
    let cache = COMPILED.get_or_init(Default::default);
    for (name, bytes) in wasm {
        let table = *table.get_or_insert_with(|| {
            let internals = internals(scope);
            let table = v8::Object::new(scope);
            let table_key = v8::String::new(scope, "__wasmModules").unwrap();
            internals.set(scope, table_key.into(), table.into());
            table
        });
        use sha2::Digest;
        let hash: [u8; 32] = sha2::Sha256::digest(bytes).into();
        // `CompiledWasmModule` is not Clone, so the rehydrate reads the cache
        // entry in place; `from_compiled_module` shares the compiled code
        // rather than recompiling, so the lock is held only briefly.
        let cached = {
            let mut cache = cache.lock().unwrap();
            cache
                .get(&hash)
                .and_then(|compiled| v8::WasmModuleObject::from_compiled_module(scope, compiled))
        };
        let module = match cached {
            Some(module) => Ok(module),
            None => compile_wasm(scope, bytes, hash, cache),
        };
        let quoted = serde_json::to_string(name).unwrap();
        let source = match module {
            Ok(module) => {
                let key = v8::String::new(scope, name).unwrap();
                table.set(scope, key.into(), module.into());
                let mut source = internals_import();
                source.push_str(&format!(
                    "const m = __celld.__wasmModules[{quoted}];\n\
                     delete __celld.__wasmModules[{quoted}];\n\
                     export default m;"
                ));
                source
            }
            // The importing module reports the failure, matching the eager
            // `new WebAssembly.Module(bytes)` stub this replaces.
            Err(error) => {
                tracing::warn!(%name, %error, "wasm module failed to compile");
                let message =
                    serde_json::to_string(&format!("{name} failed to compile: {error}")).unwrap();
                format!("throw new WebAssembly.CompileError({message});")
            }
        };
        register_sibling_module(scope, name, &source, true);
    }
}

/// Register a loaded worker's sibling JS modules (Worker Loader multi-module
/// bundles), in addition to the builtins `register_stubs` already added for
/// every module. Each module is registered under its own name and `./name` so
/// both bare and relative sibling imports resolve; the whole graph links when
/// the main module instantiates.
pub(super) fn register_loader_modules(
    scope: &mut v8::PinScope,
    config: &WorkerConfig,
    main: v8::Local<v8::Module>,
) {
    register_named_module(scope, &config.main_module_name, main, false);
    for (name, source, _imports) in config.es_modules() {
        register_sibling_module(scope, name, source, false);
    }
}

/// Module resolve callback: serve a registered stub for `cloudflare:*`/`node:*`.
/// celld bundles are single-file, so anything else is genuinely unresolvable.
pub(super) fn resolve_external<'s>(
    context: v8::Local<'s, v8::Context>,
    specifier: v8::Local<'s, v8::String>,
    _a: v8::Local<'s, v8::FixedArray>,
    referrer: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Module>> {
    v8::callback_scope!(unsafe scope, context);
    let spec = specifier.to_rust_string_lossy(scope);
    let registry = modreg(scope);
    if spec == INTERNALS_SPECIFIER {
        if registry.trusts(scope, referrer) {
            return Some(internals_module(scope));
        }
        // A user module named the stubs' private specifier. Refuse with a
        // message: the bare miss below reports no exception, and a link
        // error that says nothing sends the author looking for a typo.
        let message = v8::String::new(scope, "celld:internals is not importable").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return None;
    }
    let resolved = registry
        .source_name(scope, referrer)
        .and_then(|referrer| resolve_relative_specifier(&referrer, &spec));
    let key = resolved.as_deref().unwrap_or(&spec);
    let m = registry
        .modules
        .lock()
        .unwrap()
        .get(key)
        .map(|module| v8::Local::new(scope, module));
    if m.is_none() {
        tracing::warn!(%spec, resolved = key, "resolve: no stub for specifier");
    }
    m
}

/// Resolve a relative module specifier against the importing module's name.
/// Module names use URL-style `/` separators even on Windows, so filesystem
/// path utilities would give platform-dependent answers here.
fn resolve_relative_specifier(referrer: &str, spec: &str) -> Option<String> {
    if !spec.starts_with("./") && !spec.starts_with("../") {
        return None;
    }
    let absolute = referrer.starts_with('/');
    let mut segments: Vec<&str> = referrer
        .rsplit_once('/')
        .map_or("", |(parent, _)| parent)
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    for segment in spec.split('/') {
        match segment {
            "" | "." => {}
            ".." if segments.last().is_some_and(|segment| *segment != "..") => {
                segments.pop();
            }
            ".." if !absolute => segments.push(segment),
            ".." => {}
            _ => segments.push(segment),
        }
    }
    let path = segments.join("/");
    Some(if absolute { format!("/{path}") } else { path })
}

/// The backing-object expression for a builtin specifier, or `None` if `spec`
/// is not one. A lazy module is materialized from its external source first.
fn builtin_source(scope: &mut v8::PinScope, spec: &str) -> Option<String> {
    if spec == "cloudflare:workers" {
        return Some("__celld.__cf".into());
    }
    if spec == "cloudflare:sockets" {
        return Some("__celld.__cfSockets".into());
    }
    if spec == "cloudflare:email" {
        return Some("__celld.__cfEmail".into());
    }
    if spec == "cloudflare:workflows" {
        return Some("__celld.__cfWorkflows".into());
    }
    if spec == PYTHON_HOST_SPECIFIER {
        return Some("__celld.__pythonHost".into());
    }
    match install_lazy_module(scope, spec) {
        Ok(Some(module)) => return Some(format!("__celld.{}", module.global)),
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(spec, error = %format!("{error:#}"), "a built-in module failed to load");
            return None;
        }
    }
    if let Some(global) = eager_module_global(spec) {
        return Some(format!("__celld.{global}"));
    }
    is_external(spec).then(|| {
        format!(
            "__celld.__nodeStubFor({})",
            serde_json::to_string(spec).unwrap()
        )
    })
}

/// Full-surface module source for a builtin: run the (guarded) setup, probe
/// the backing object's enumerable keys, and re-export each one. Serves both
/// `import * as x` stubs and dynamic import(). `extra` adds statically
/// scanned names the probe may have missed, so mixed named + namespace
/// imports still link. String export names sidestep identifier restrictions.
fn full_surface_source(
    scope: &mut v8::PinScope,
    spec: &str,
    extra: &std::collections::BTreeSet<String>,
) -> Option<String> {
    let expr = builtin_source(scope, spec)?;
    let probe = format!("return JSON.stringify(Object.keys(Object({expr})));");
    let keys = run_internal_snippet(scope, &probe)?.to_rust_string_lossy(scope);
    let mut names: Vec<String> = serde_json::from_str(&keys).unwrap_or_default();
    for name in extra {
        if name != "*" && !names.contains(name) {
            names.push(name.clone());
        }
    }
    let mut src = internals_import();
    src.push_str(&format!("const __b = {expr};\nexport default __b;\n"));
    for (i, name) in names.iter().enumerate() {
        if name == "default" {
            continue;
        }
        let name = serde_json::to_string(name).unwrap();
        src.push_str(&format!(
            "const __e{i} = __b[{name}]; export {{ __e{i} as {name} }};\n"
        ));
    }
    Some(src)
}

/// `process.getBuiltinModule(id)`: the builtin's backing object, or
/// undefined for anything that is not a node builtin.
pub(super) fn op_builtin_module(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let spec = args.get(0).to_rust_string_lossy(scope);
    if spec.starts_with("cloudflare:") || spec == PYTHON_HOST_SPECIFIER {
        return; // not a node builtin
    }
    let Some(expr) = builtin_source(scope, &spec) else {
        return;
    };
    if let Some(value) = run_internal_snippet(scope, &format!("return {expr};")) {
        rv.set(value);
    }
}

/// Return a registered sibling, or compile a full-namespace builtin once per
/// isolate. A `dyn:` key distinguishes both from a narrow static builtin stub.
fn dynamic_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    spec: &str,
) -> Result<v8::Local<'s, v8::Module>> {
    let key = format!("dyn:{spec}");
    let registry = modreg(scope);
    let cached = registry
        .modules
        .lock()
        .unwrap()
        .get(&key)
        .map(|module| v8::Local::new(scope, module));
    let module = match cached {
        Some(module) => module,
        None => {
            let src = full_surface_source(scope, spec, &Default::default())
                .ok_or_else(|| anyhow!("dynamic import of \"{spec}\" is not supported"))?;
            let module = compile_module(scope, spec, &src)
                .ok_or_else(|| anyhow!("dynamic module for {spec} did not compile"))?;
            modreg(scope).register(scope, [key], module, true, None);
            module
        }
    };
    if module.get_status() == v8::ModuleStatus::Uninstantiated {
        module
            .instantiate_module(scope, resolve_external)
            .filter(|linked| *linked)
            .ok_or_else(|| anyhow!("dynamic module for {spec} did not link"))?;
    }
    Ok(module)
}

fn return_callback_data(
    _scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(args.data());
}

/// Evaluate a dynamic module and translate V8's evaluation promise into the
/// namespace promise that import() requires. The chain preserves a top-level
/// await delay and forwards its rejection.
fn evaluate_dynamic_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    spec: &str,
) -> Result<v8::Local<'s, v8::Promise>> {
    let module = dynamic_module(scope, spec)?;
    let evaluated = module
        .evaluate(scope)
        .ok_or_else(|| anyhow!("dynamic module for {spec} threw"))?
        .try_cast::<v8::Promise>()
        .map_err(|_| anyhow!("dynamic module for {spec} returned no promise"))?;
    let namespace = module.get_module_namespace();
    let return_namespace = v8::Function::builder(return_callback_data)
        .data(namespace)
        .build(scope)
        .ok_or_else(|| anyhow!("dynamic module for {spec} created no namespace callback"))?;
    evaluated
        .then(scope, return_namespace)
        .ok_or_else(|| anyhow!("dynamic module for {spec} created no namespace promise"))
}

/// Dynamic `import()` host hook. A loaded Worker's registered siblings resolve
/// before builtins, so the lookup cannot escape into another Worker registry.
/// Anything absent from both sources rejects.
pub(super) fn host_import_module_dynamically<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    _host_defined_options: v8::Local<'s, v8::Data>,
    resource_name: v8::Local<'s, v8::Value>,
    specifier: v8::Local<'s, v8::String>,
    _import_attributes: v8::Local<'s, v8::FixedArray>,
) -> Option<v8::Local<'s, v8::Promise>> {
    let resolver = v8::PromiseResolver::new(scope)?;
    let promise = resolver.get_promise(scope);
    let spec = specifier.to_rust_string_lossy(scope);
    let referrer = resource_name.to_rust_string_lossy(scope);
    let resolved = resolve_relative_specifier(&referrer, &spec);
    let spec = resolved.as_deref().unwrap_or(&spec);
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    match evaluate_dynamic_module(tc, spec) {
        Ok(import) => return Some(import),
        Err(error) => {
            let caught = tc.exception();
            tc.reset();
            let exception = caught.unwrap_or_else(|| {
                let message = v8::String::new(tc, &error.to_string()).unwrap();
                v8::Exception::error(tc, message)
            });
            resolver.reject(tc, exception);
        }
    }
    Some(promise)
}

#[cfg(test)]
mod unsupported_import_tests {
    use super::*;

    #[test]
    fn an_implemented_module_is_not_reported_in_either_spelling() {
        assert!(unsupported_node_imports(["node:events", "buffer", "node:fs", "zlib"]).is_empty());
    }

    #[test]
    fn no_module_the_runtime_serves_is_reported() {
        let served = LAZY_MODULES
            .iter()
            .flat_map(|m| m.specs.iter())
            .chain(EAGER_MODULES.iter().flat_map(|(specs, _)| specs.iter()));
        for spec in served {
            assert!(
                unsupported_node_imports([*spec]).is_empty(),
                "{spec} is served but reported unsupported"
            );
        }
    }

    #[test]
    fn an_unimplemented_module_is_reported_once_with_its_alternative() {
        let found = unsupported_node_imports(["node:https", "https", "node:events"]);
        assert_eq!(
            found,
            [UnsupportedImport {
                specifier: "node:https".into(),
                alternative: Some("the global fetch()"),
            }]
        );
    }

    #[test]
    fn a_module_with_no_alternative_or_no_such_module_is_still_reported() {
        let found = unsupported_node_imports(["node:vm", "node:nonesuch", "cloudflare:workers"]);
        let names: Vec<_> = found
            .iter()
            .map(|f| (f.specifier.as_str(), f.alternative))
            .collect();
        assert_eq!(names, [("node:nonesuch", None), ("node:vm", None)]);
    }
}

#[cfg(test)]
mod import_scan_tests {
    use super::*;
    use std::collections::BTreeSet;

    fn scanned(src: &str, spec: &str) -> BTreeSet<String> {
        scan_external_imports(src)
            .remove(spec)
            .unwrap_or_else(|| panic!("no import of {spec} scanned in {src:?}"))
    }

    fn names(list: &[&str]) -> BTreeSet<String> {
        list.iter().map(|name| (*name).to_string()).collect()
    }

    /// A stub must give every export through a quoted member read; nothing
    /// scanned from a bundle may become code.
    fn assert_only_quoted_exports(stub: &str) {
        for line in stub.lines().skip(1) {
            assert!(
                line.starts_with("const __e") || line.starts_with("export default "),
                "a scanned name reached the stub as code: {line:?} in {stub:?}"
            );
        }
    }

    #[test]
    fn a_name_that_is_not_a_binding_does_not_reach_the_stub_as_code() {
        let src = "import { a=b// } from \"cloudflare:workers\";\n";
        let found = scanned(src, "cloudflare:workers");
        assert_only_quoted_exports(&stub_source("cloudflare:workers", &found));
    }

    #[test]
    fn a_commented_out_import_cannot_alias_the_internals() {
        let src = "/* import { a=b// } from \"cloudflare:workers\" */\n\
                   import { DurableObject as leak } from \"cloudflare:workers\";\n";
        let found = scanned(src, "cloudflare:workers");
        assert_eq!(found, names(&["DurableObject"]));
        assert_only_quoted_exports(&stub_source("cloudflare:workers", &found));
    }

    #[test]
    fn a_hostile_name_in_a_stub_is_data_not_code() {
        let stub = stub_source("node:buffer", &names(&["a=b//", "a\"; b"]));
        assert_only_quoted_exports(&stub);
        assert!(stub.contains(r#"as "a=b//""#), "{stub}");
    }

    #[test]
    fn plain_and_renamed_names_are_scanned() {
        let src = r#"import { WorkerEntrypoint, DurableObject as DO } from "cloudflare:workers";"#;
        assert_eq!(
            scanned(src, "cloudflare:workers"),
            names(&["DurableObject", "WorkerEntrypoint"])
        );
    }

    #[test]
    fn a_minified_clause_is_scanned() {
        let src = r#"import{a,b as c}from"node:buffer";import*as ns from"node:os""#;
        assert_eq!(scanned(src, "node:buffer"), names(&["a", "b"]));
        assert!(scanned(src, "node:os").contains("*"));
    }

    #[test]
    fn a_string_literal_name_is_scanned_by_its_value() {
        let src = r#"import { "a b" as x, 'default' as y, "q\"r", "\u{e9}\u0041" as z } from "node:buffer";"#;
        assert_eq!(
            scanned(src, "node:buffer"),
            names(&["a b", "default", "q\"r", "éA"])
        );
    }

    #[test]
    fn unicode_identifiers_are_scanned() {
        let src = "import { 変数, ünï as x, $a_1, _ } from \"node:buffer\";";
        assert_eq!(
            scanned(src, "node:buffer"),
            names(&["変数", "ünï", "$a_1", "_"])
        );
    }

    #[test]
    fn comments_inside_the_braces_do_not_hide_or_add_names() {
        let src = "import {\n  a, // b,\n  c /* d, */ as e,\n  /* f */ g,\n  // h\n} from \"node:buffer\";";
        assert_eq!(scanned(src, "node:buffer"), names(&["a", "c", "g"]));
    }

    #[test]
    fn a_comment_with_braces_or_commas_inside_the_braces_is_skipped() {
        let src = "import { a /* } , b */, c } from \"node:buffer\";";
        assert_eq!(scanned(src, "node:buffer"), names(&["a", "c"]));
    }

    #[test]
    fn a_multi_line_clause_with_a_default_binding_is_scanned() {
        let src = "import fs,\n  {\n    readFile,\n    writeFile\n  }\n  from \"node:fs\";";
        assert_eq!(
            scanned(src, "node:fs"),
            names(&["default", "readFile", "writeFile"])
        );
    }

    #[test]
    fn as_is_a_name_when_it_is_the_name() {
        let src = r#"import { as, as as b, as as as } from "node:buffer";"#;
        assert_eq!(scanned(src, "node:buffer"), names(&["as"]));
    }

    #[test]
    fn a_name_that_is_not_an_identifier_or_a_string_is_dropped() {
        let src = "import { a, 1b, c-d, e } from \"node:buffer\";";
        assert!(!scanned(src, "node:buffer")
            .iter()
            .any(|n| n == "1b" || n == "c-d"));
    }

    #[test]
    fn identifiers_with_combining_marks_and_joiners_are_scanned() {
        let src = "import { DurableObject as नमस्ते, e\u{301}, a\u{200d}b, RpcTarget } from \"cloudflare:workers\";";
        assert_eq!(
            scanned(src, "cloudflare:workers"),
            names(&["DurableObject", "e\u{301}", "a\u{200d}b", "RpcTarget"])
        );
    }

    #[test]
    fn a_renamed_local_with_combining_marks_does_not_hide_later_names() {
        let src = "import { A as नमस्ते, B } from \"node:buffer\";";
        assert_eq!(scanned(src, "node:buffer"), names(&["A", "B"]));
    }

    /// Output of esbuild 0.25 for `import { DurableObject as Größe, RpcTarget }`
    /// and `import { "a b" as q, Größe2 }`: it writes every non-ASCII
    /// identifier as a `\u` escape.
    const ESBUILD_ESCAPED: &str =
        "import { DurableObject as Gr\\u00F6\\u00DFe, RpcTarget } from \"cloudflare:workers\";\n\
        import { \"a b\" as q, Gr\\u00F6\\u00DFe2 } from \"node:buffer\";\n\
        var A = class extends DurableObject {\n};\n";

    /// Output of esbuild 0.25 for `import { Größe, 𝒜bc, éx, RpcTarget }`
    /// (the last `é` written as `e` and a combining accent).
    const ESBUILD_ESCAPED_NAMES: &str =
        "import { Gr\\u00F6\\u00DFe, \\u{1D49C}bc, e\\u0301x, RpcTarget } from \"node:buffer\";\n";

    #[test]
    fn an_escaped_alias_does_not_hide_the_names_after_it() {
        assert_eq!(
            scanned(ESBUILD_ESCAPED, "cloudflare:workers"),
            names(&["DurableObject", "RpcTarget"])
        );
        assert_eq!(
            scanned(ESBUILD_ESCAPED, "node:buffer"),
            names(&["a b", "Gr\u{f6}\u{df}e2"])
        );
    }

    #[test]
    fn an_escaped_import_name_is_scanned_by_its_value() {
        assert_eq!(
            scanned(ESBUILD_ESCAPED_NAMES, "node:buffer"),
            names(&["Gr\u{f6}\u{df}e", "\u{1d49c}bc", "e\u{301}x", "RpcTarget"])
        );
    }

    #[test]
    fn an_escaped_name_reaches_the_stub_quoted() {
        let found = scanned(ESBUILD_ESCAPED_NAMES, "node:buffer");
        let stub = stub_source("node:buffer", &found);
        assert_only_quoted_exports(&stub);
        assert!(stub.contains("\"Gr\u{f6}\u{df}e\""), "{stub}");
    }

    #[test]
    fn an_escape_of_an_ascii_letter_names_the_same_binding() {
        let src =
            r#"import { \u0044urableObject, \u{52}pcTarget as r } from "cloudflare:workers";"#;
        assert_eq!(
            scanned(src, "cloudflare:workers"),
            names(&["DurableObject", "RpcTarget"])
        );
    }

    #[test]
    fn an_escape_that_is_not_an_identifier_character_ends_the_list() {
        // Each is rejected by a JavaScript parser too, so the bundle cannot
        // load; the scan keeps what came before and nothing from the name on.
        for bad in [
            r"\u0022",        // a quote
            r"b\u0020c",      // a space
            r"b\u002Dc",      // a hyphen
            r"b\u0000",       // a control character
            r"\u0031b",       // a digit cannot start a name
            r"\u0301b",       // a combining mark cannot start a name
            r"b\uD835",       // a lone surrogate
            r"b\uD835\uDC9C", // a surrogate pair is not an escape of one character
            r"b\u{110000}",   // past the last code point
            r"b\u{}",
            r"b\u00",
            r"b\u{41",
            r"b\x41",
            r"b\\",
            r"b\",
        ] {
            let src = format!("import {{ a, {bad}, c }} from \"node:buffer\";");
            assert_eq!(scanned(&src, "node:buffer"), names(&["a"]), "{bad}");
        }
    }

    /// The `{` of a `\u{...}` escape in a default binding is part of the name,
    /// not the start of the import list: the names after the binding are still
    /// the list's.
    #[test]
    fn an_escaped_default_binding_does_not_start_the_import_list() {
        let src = r#"import \u{20BB7}, { join, "a b" as x } from "node:path";"#;
        assert_eq!(
            scanned(src, "node:path"),
            names(&["default", "join", "a b"])
        );
        // The same with the escape written with four digits, and with a name
        // that goes on after it.
        let src = r#"import Gr\u00F6\u00DFe, { join } from "node:path";"#;
        assert_eq!(scanned(src, "node:path"), names(&["default", "join"]));
        let src = r#"import \u{20BB7}bc, { join } from "node:path";"#;
        assert_eq!(scanned(src, "node:path"), names(&["default", "join"]));
    }

    /// The same default binding in front of a namespace import: the namespace is
    /// still taken whole, so the stub gives it every member.
    #[test]
    fn an_escaped_default_binding_does_not_hide_the_namespace_after_it() {
        let src = r#"import \u{20BB7}, * as ns from "node:path";"#;
        assert_eq!(scanned(src, "node:path"), names(&["default", "*"]));
        let src = r#"import \u{20BB7}, * as \u{20BB7}ns from "node:path";"#;
        assert_eq!(scanned(src, "node:path"), names(&["default", "*"]));
    }

    /// A name is valid as the language says it is: ID_Start and ID_Continue,
    /// which admit characters that XID_Start and XID_Continue leave out, and
    /// that a JavaScript parser accepts in a name written with an escape.
    #[test]
    fn an_escaped_name_may_hold_any_id_start_or_id_continue_character() {
        // U+037A and U+FF9E start a name; U+309B and U+FE70 continue one.
        let src = r#"import { \u037Aab, \uFF9Ex, c\u309B, d\uFE70e } from "node:buffer";"#;
        assert_eq!(
            scanned(src, "node:buffer"),
            names(&["\u{37a}ab", "\u{ff9e}x", "c\u{309b}", "d\u{fe70}e"])
        );
    }

    /// A local alias never reaches the stub, so what it is made of is not
    /// checked: an escape in it, valid or not as a character, does not hide the
    /// names around it.
    #[test]
    fn an_escaped_local_alias_is_not_checked_and_does_not_hide_the_names() {
        let src = r#"import { a as b\u{10FFFF}c, d, e as \u0301f, g } from "node:buffer";"#;
        assert_eq!(scanned(src, "node:buffer"), names(&["a", "d", "e", "g"]));
    }

    #[test]
    fn an_escaped_as_is_not_the_keyword() {
        let src = r"import { a \u0061s b } from 'node:buffer';";
        assert!(scanned(src, "node:buffer").is_empty());
    }

    #[test]
    fn the_stub_exports_each_name_by_a_quoted_read() {
        let stub = stub_source("cloudflare:workers", &names(&["DurableObject", "default"]));
        assert_only_quoted_exports(&stub);
        assert!(stub.contains("export default "), "{stub}");
        assert!(
            stub.contains(
                r#"= __celld.__cf["DurableObject"]; export { __e0 as "DurableObject" };"#
            ),
            "{stub}"
        );
    }
}

#[cfg(test)]
mod lazy_module_load_tests {
    use super::LAZY_MODULES;
    use crate::js::{Compat, Worker, WorkerConfig, WorkerConfigOptions};
    use std::sync::Arc;

    /// A Worker that imports a lazy built-in starts, for every one: none of
    /// them is allowed to fail to load, because a Worker whose import cannot
    /// bind the module it names fails its start.
    #[test]
    fn every_lazy_built_in_loads() {
        crate::runtime::init_v8();
        crate::asyncrt::install_test_host_runtime();
        std::thread::spawn(|| {
            // Node resolves `test` only as `node:test`.
            for spec in LAZY_MODULES
                .iter()
                .flat_map(|m| m.specs)
                .filter(|spec| **spec != "test")
            {
                let src = format!(
                    "import * as built_in from \"{spec}\";\n\
                     export default {{ fetch() {{ return new Response(String(typeof built_in)); }} }};\n"
                );
                let config = WorkerConfig::new(WorkerConfigOptions {
                    src,
                    script_name: "lazy-built-in".to_string(),
                    compat: Compat::default(),
                    ..Default::default()
                });
                if let Err(error) = Worker::load_config(Arc::new(config)) {
                    panic!("the built-in {spec} failed to load: {error:#}");
                }
            }
        })
        .join()
        .expect("engine thread");
    }
}
