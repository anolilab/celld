// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Deployment is an operator control-plane path outside the Actor execution
// domain.
#![allow(clippy::disallowed_methods)]
// Deploy narrates progress; every line of it is for a person.

//! `celld deploy` — build a Wrangler project and write it to the fleet bucket.
//!
//! Bundling is esbuild's job; this module does config, identity, and durable
//! bucket publication. Nothing here shells out to wrangler or speaks a
//! Cloudflare-shaped API. Config keys are an allowlist: anything we do not
//! model is refused, never silently dropped.
use crate::bucket::Bucket;
use crate::container::ContainerSpec;
use crate::note;
use crate::protocol::{
    asset_blob_key, AssetConfig, AssetEntry, AssetIndex, AssetManifestRef, ComponentPointer,
    DeployPointer, Manifest, ModuleKind, ModuleRef, QueueConsumerAttachment, QueueConsumerConfig,
    QueueConsumerDeployment, Rollout, RunWorkerFirst, FEATURE_AI_V1, FEATURE_ASSETS_V1,
    FEATURE_CONTAINERS_V1, FEATURE_CONTAINER_IMAGES_V1, FEATURE_CRON_V1, FEATURE_D1_V1,
    FEATURE_HYPERDRIVE_V1, FEATURE_KV_V1, FEATURE_PYTHON_WORKERS_V1, FEATURE_QUEUES_V1,
    FEATURE_R2_V1, FEATURE_RATELIMIT_V1, FEATURE_SECRETS_REQUIRED_V1, FEATURE_SECRETS_STORE_V1,
    FEATURE_SEND_EMAIL_V1, FEATURE_SQLITE_VEC_V1, FEATURE_TAIL_CONSUMERS_V1,
    FEATURE_VERSION_METADATA_V1, FEATURE_WASM_V1, FEATURE_WORKFLOWS_V1,
    QUEUE_CONSUMER_ATTACHMENT_SCHEMA_VERSION,
};
use anyhow::{anyhow, bail, Context};
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::{stream, StreamExt, TryStreamExt};
use serde_json::{json, Map, Value};
use sha2::Digest;
use sha2::Sha256;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

mod node_imports;
mod python;
mod ratelimit;
mod send_email;
mod sourcemap;

/// Config keys we understand. Anything else is an error: refusing is
/// compat-safe, guessing produces confusing activation failures later.
const SUPPORTED_KEYS: &[&str] = &[
    "$schema",
    "name",
    "main",
    "compatibility_date",
    "compatibility_flags",
    "durable_objects",
    "migrations",
    "assets",
    "services",
    "tail_consumers",
    "triggers",
    "vars",
    "d1_databases",
    "kv_namespaces",
    "queues",
    "ratelimits",
    "send_email",
    "workflows",
    "r2_buckets",
    "worker_loaders",
    "version_metadata",
    "secrets_store_secrets",
    "secrets",
    "hyperdrive",
    "ai",
    "containers",
    "no_bundle",
    "define",
    "rules",
];

/// The Durable Object class every D1 database runs as. It is supplied by the
/// runtime, not by the worker, so a config naming it in `durable_objects` or
/// `migrations` is refused: the harness registers this class in every isolate,
/// and a user binding onto it would silently reach a D1 database cell instead
/// of the user's class. A bare module export of this name is not refused —
/// the loader skips it rather than let it shadow the built-in.
pub const D1_CLASS: &str = "__D1Database";

/// The Durable Object class every workflow instance runs as. Like `D1_CLASS`,
/// it is supplied by the runtime and refused as a user class name.
pub const WORKFLOW_CLASS: &str = "__Workflow";

/// The Durable Object class every KV namespace runs as.
///
/// Fleet-wide, like `D1_CLASS` and unlike `workflow_class`: a namespace is a
/// resource several Workers bind, so two scripts naming one namespace mean to
/// reach one set of cells.
pub const KV_CLASS: &str = celld_logic::kv::RESERVED_CLASS;

/// The Durable Object class every Queue broker runs as.
pub const QUEUE_CLASS: &str = celld_logic::queue::RESERVED_CLASS;

/// The Durable Object class every Rate Limiting namespace runs as.
pub const RATELIMIT_CLASS: &str = celld_logic::ratelimit::RESERVED_CLASS;

/// Every runtime-supplied Durable Object class.
pub const RESERVED_CLASSES: &[&str] = &[
    D1_CLASS,
    WORKFLOW_CLASS,
    KV_CLASS,
    QUEUE_CLASS,
    RATELIMIT_CLASS,
];

/// The Durable Object class a script's workflow instances run as.
///
/// Script-scoped, because a workflow instance already is. Its namespace key is
/// `cells:v1:<len>:<script>:__Workflow`, so two co-hosted scripts address
/// different cells — but both used to register the *same* class name, and a
/// deployment's class registry is one flat map, so the second script collided
/// with the first and the node refused to start at all. The name now says what
/// the namespace key always said.
///
/// D1 deliberately does not get this treatment. Its namespace is fleet-wide so
/// that several Workers can bind one database and a Worker rename cannot rename
/// it, which means a D1 cell genuinely is shared and one entry is correct.
///
/// `.` is the separator for three reasons, and all three are constraints
/// rather than taste. A JavaScript class name cannot contain one, so no user
/// export can collide. It is not `:`, which is what the cell-scope parser
/// splits a class from an id on. And it is inside
/// `celld_logic::cell::valid_cell_scope`'s charset, which is a security fence
/// on a name that becomes a path component and an object-store key — `@` is
/// not, and a scope carrying one is refused before it reaches storage. Cron
/// picked `.` for the first of those reasons already.
pub fn workflow_class(script_name: &str) -> String {
    format!("{WORKFLOW_CLASS}.{script_name}")
}

/// Whether a reserved class names cells that several scripts share on purpose.
///
/// Only D1. Its namespace key is fleet-wide precisely so that a database
/// outlives the name of any one Worker that binds it, so two scripts declaring
/// `d1_databases` mean to reach the same cells, and one registry entry serving
/// both is correct rather than merely tolerated. A workflow class carries its
/// script, so it is never shared and a collision there is a real one.
pub fn is_shared_reserved_class(class: &str) -> bool {
    class == D1_CLASS || class == KV_CLASS || class == QUEUE_CLASS || class == RATELIMIT_CLASS
}

/// Whether a class name is a script-scoped workflow class.
///
/// One reading of the shape, because three call sites wanted it and three
/// copies of `strip_prefix(WORKFLOW_CLASS)` is how the separator comes to mean
/// two things.
pub fn is_workflow_class(class: &str) -> bool {
    class
        .strip_prefix(WORKFLOW_CLASS)
        .is_some_and(|rest| rest.starts_with('.'))
}

pub fn is_reserved_class(class: &str) -> bool {
    RESERVED_CLASSES.contains(&class) || is_workflow_class(class)
}

/// The reserved class a cell scope names, or `None` for an ordinary Durable
/// Object.
///
/// A scope is `<class>:<instance>` and the instance may itself contain a `:`,
/// so the class is everything before the first one — the same split
/// `Runtime::start_cell` makes when it resolves a cell to its Worker config.
pub fn reserved_class_of(scope: &str) -> Option<&str> {
    let (class, _) = scope.split_once(':')?;
    is_reserved_class(class).then_some(class)
}

/// Whether a cell scope names any runtime-supplied class.
///
/// The operator route refuses every scope this does not name, and it is
/// deliberately one question rather than one question per class: a forgotten
/// per-class check is a route onto a cell whose whole surface is an operator
/// protocol. Adding a class to `RESERVED_CLASSES` needs no new code.
pub fn is_reserved_scope(scope: &str) -> bool {
    reserved_class_of(scope).is_some()
}

const MAX_ASSET_FILES: usize = 20_000;
const MAX_ASSET_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_ASSET_DIRECTIVE_BYTES: u64 = 100 * 1024;
const ASSET_UPLOAD_CONCURRENCY: usize = 16;

/// Wrangler's Worker-name bound. The charset below is ASCII, so the byte and
/// character counts are identical. This also keeps a generated Workflow class
/// far below the cell-scope limit.
const MAX_SCRIPT_NAME_BYTES: usize = 63;
const _: () =
    assert!(WORKFLOW_CLASS.len() + 1 + MAX_SCRIPT_NAME_BYTES <= celld_logic::cell::MAX_CELL_SCOPE);

pub struct Options {
    pub config: Option<PathBuf>,
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub dry_run: bool,
    /// Fail the build when the bundle imports a `node:` module celld does
    /// not implement. Without it the imports are listed as a warning.
    pub strict: bool,
    /// Fail the build on a compatibility flag that celld does not know or only
    /// partly runs, or on a date that implies one it does not run. Without it
    /// each is a warning; an unsupported flag always fails the build.
    pub strict_compat_flags: bool,
    pub json: bool,
    /// Upload the version and validate it, but move no pointer and publish no
    /// queue consumer attachment. `celld activate` selects it later.
    pub no_activate: bool,
    /// Make this script the fleet's primary, the one that serves requests.
    /// Without it a deploy leaves the primary alone, unless the fleet has none.
    pub primary: bool,
    /// Worker variables that override the `vars` of the config. `celld dev`
    /// reads them from `.dev.vars` or the dotenv files; `celld deploy`
    /// supplies none, so a local credential cannot reach a fleet.
    pub vars: VarOverrides,
    /// Keep container images in the local engine instead of saving them to
    /// the bucket. `celld dev` runs its node on the same engine that built
    /// them; a fleet needs the tar.
    pub local_images: bool,
    /// Where to write the entry's source map, with `sources` relative to the
    /// project. The map stays out of the deployment.
    pub sourcemap: Option<PathBuf>,
    /// A label for the deployment, which a `version_metadata` binding reports
    /// as `tag`. It is not part of the version: the same bundle with another
    /// tag keeps its id.
    pub tag: Option<String>,
}

/// Local Worker variables, tagged with the kind of file that supplied them.
/// The kind decides what an entry that cannot become a var binding does, so
/// it travels with the entries instead of beside them.
#[derive(Default)]
pub enum VarOverrides {
    #[default]
    None,
    /// `.dev.vars` exists only for the Worker, so an entry that cannot become
    /// a binding is a mistake, and it fails the build.
    DevVars(BTreeMap<String, String>),
    /// `.env` and `.env.local` also serve other tools, such as a bundler or an
    /// ORM. An entry with a name that is not a valid binding, or a name that
    /// another binding of the config uses, is skipped with a warning. Failing
    /// instead stops a `celld dev` that `wrangler dev` runs, and the only
    /// workaround is an empty `.dev.vars`.
    DotEnv(BTreeMap<String, String>),
}

pub fn print_help() {
    let text = "celld deploy — build a Worker with esbuild and write it to the fleet bucket\n\n\
USAGE:\n  celld deploy [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]\n\n\
PROJECT is a directory or a Wrangler config; it defaults to the working\n\
directory, where celld looks for wrangler.jsonc or wrangler.json.\n\n\
OPTIONS:\n  --config PATH          Same as passing PROJECT positionally\n  --bucket [s3://|gs://|az://]NAME[/PREFIX]\n                         Fleet bucket and prefix; defaults to CELLD_BUCKET.\n                         gs:// selects a Google Cloud Storage bucket, az://\n                         an Azure Blob Storage container with its account in\n                         AZURE_STORAGE_ACCOUNT_NAME; celld then rejects\n                         --endpoint and ignores --region\n  --endpoint URL         S3-compatible endpoint; defaults to S3_ENDPOINT\n  --region REGION        Storage region; defaults to AWS_REGION\n  --sourcemap PATH       Write the entry's source map to PATH, with its sources\n                         relative to the project. The deployed module does not\n                         change. With `no_bundle`, the map is the file the\n                         entry's own build wrote beside it, <entry>.map\n  --tag TAG              Label the deployment; a `version_metadata` binding\n                         reports it as `tag`. It does not change the version\n  --dry-run              Bundle and print the version without writing\n  --strict               Fail when the bundle imports a node: module celld does\n                         not implement; without it they are listed as a warning\n  --strict-compat-flags\n                         Fail on a compatibility flag celld does not know or\n                         does not handle yet, instead of warning\n  --no-activate          Upload and validate the version but select nothing; the\n                         fleet keeps serving what it serves. `celld activate`\n                         selects the version later and `celld discard` removes it\n  --primary              Make this script the primary one, the script that\n                         serves requests. Without it a deploy keeps the serving\n                         primary and only updates this script's own version, so\n                         several scripts can share a fleet; an empty fleet takes\n                         the first script as its primary. Not with --no-activate\n  --json                 Print the deployment as one JSON object\n  -h, --help             Show this help\n\n\
Credentials come from the standard AWS credential chain, from Google\n\
Application Default Credentials for a gs:// bucket, or from an Azure storage\n\
account key, managed identity, or workload identity for an az:// bucket.\n\n\
Worker projects require `esbuild` on PATH; asset-only projects do not. Static\n\
assets, service bindings, and string vars are supported. Routes are not; use\n\
Wrangler for route configuration.\n\
A running node polls the deployment pointer and adopts the new version in\n\
place; nothing restarts."
    ;
    let text = format!(
        "{text}\nThe config `name` uses lowercase ASCII letters, digits, and internal hyphens. \
         It is at most {MAX_SCRIPT_NAME_BYTES} bytes."
    );
    let _ = crate::cli_output::Output::new(crate::cli_output::Format::Text).help(&text);
}

pub fn options_from_arguments(
    arguments: impl IntoIterator<Item = String>,
) -> anyhow::Result<Option<Options>> {
    let mut options = Options {
        config: None,
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        strict: false,
        strict_compat_flags: false,
        no_activate: false,
        primary: false,
        local_images: false,
        json: false,
        vars: VarOverrides::None,
        sourcemap: None,
        tag: None,
    };
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--help" | "-h" => return Ok(None),
            "--dry-run" => options.dry_run = true,
            "--strict" => options.strict = true,
            "--strict-compat-flags" => options.strict_compat_flags = true,
            "--no-activate" => options.no_activate = true,
            "--primary" => options.primary = true,
            "--json" => options.json = true,
            "--config" => {
                options.config = Some(PathBuf::from(
                    arguments.next().context("--config requires a value")?,
                ));
            }
            "--bucket" => {
                let value = arguments.next().context("--bucket requires a value")?;
                options.bucket = Some(value);
            }
            "--endpoint" => {
                options.endpoint = Some(arguments.next().context("--endpoint requires a value")?);
            }
            "--region" => {
                options.region = Some(arguments.next().context("--region requires a value")?);
            }
            "--sourcemap" => {
                options.sourcemap = Some(PathBuf::from(
                    arguments.next().context("--sourcemap requires a value")?,
                ));
            }
            "--tag" => {
                options.tag = Some(arguments.next().context("--tag requires a value")?);
            }
            other if other.starts_with('-') => {
                bail!("unknown argument for `celld deploy`: {other}")
            }
            other if options.config.is_none() => options.config = Some(PathBuf::from(other)),
            other => bail!("`celld deploy` takes one project path, and already has one: {other}"),
        }
    }
    if options.primary && options.no_activate {
        bail!(
            "--primary and --no-activate contradict each other: a staged version selects \
             nothing. Stage it, then run `celld activate SCRIPT=VERSION --primary SCRIPT`"
        );
    }
    Ok(Some(options))
}

/// What a config resolves to once the allowlist has been applied.
struct Project {
    script_name: String,
    /// `no_bundle: true` uploads the entry file as written instead of running
    /// esbuild. A Vite build has already bundled the Worker, and bundling it
    /// twice is what breaks that output.
    no_bundle: bool,
    /// Entry relative to the project root. esbuild stamps this path into the
    /// bundle, so it must not depend on the working directory celld was
    /// invoked from — identical source would otherwise hash two ways.
    entry: Option<String>,
    /// What the config's `define` and `rules` add to the esbuild run.
    bundle: BundleConfig,
    assets: Option<ProjectAssets>,
    metadata: Value,
    /// The config's `compatibility_flags` and `compatibility_date`, read once.
    compatibility_flags: Vec<String>,
    compatibility_date: Option<String>,
    do_classes: Vec<String>,
    sqlite_classes: Vec<String>,
    crons: Vec<String>,
    has_workflows: bool,
    has_kv: bool,
    queue_consumers: Vec<QueueConsumerConfig>,
    has_queues: bool,
    has_ratelimits: bool,
    has_r2: bool,
    containers: Vec<ContainerDecl>,
    /// Set when `main` is a `.py` file: the Python behavior its
    /// compatibility date and flags select.
    python: Option<python::PythonCompat>,
}

/// The two Wrangler bundling knobs that celld forwards to esbuild.
///
/// Both are pass-throughs, so celld validates their shape and leaves their
/// meaning to esbuild. They travel together because both are build inputs and
/// neither reaches the deployment metadata: a change to either changes the
/// bundle bytes, and the deployment version hashes those.
struct BundleConfig {
    /// `define` as `--define:KEY=VALUE`. Each value is a JavaScript
    /// expression, which is what Wrangler and esbuild both take.
    define: BTreeMap<String, String>,
    /// `rules` as `--loader:.EXT=LOADER`, plus celld's own default rule.
    loaders: BTreeMap<String, Loader>,
}

/// The esbuild loaders a Wrangler module rule can ask for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Loader {
    /// Wrangler's `Text`. The file becomes a string in the bundle.
    Text,
    /// Wrangler's `Data`. The file becomes a byte array in the bundle.
    Binary,
    /// Wrangler's `CompiledWasm`. The file becomes a sibling module that the
    /// runtime serves as a compiled `WebAssembly.Module`.
    Copy,
}

impl Loader {
    fn esbuild_name(self) -> &'static str {
        match self {
            Loader::Text => "text",
            Loader::Binary => "binary",
            Loader::Copy => "copy",
        }
    }

    /// The `rules[].type` a config writes for this loader. An error names the
    /// config's own word, not celld's internal one.
    fn rule_type(self) -> &'static str {
        match self {
            Loader::Text => "Text",
            Loader::Binary => "Data",
            Loader::Copy => "CompiledWasm",
        }
    }
}

impl Default for BundleConfig {
    fn default() -> Self {
        // Wasm is a sibling module (Wrangler's built-in `CompiledWasm` rule).
        // The `copy` loader makes esbuild resolve each wasm import like any
        // other import (importer-relative, node_modules, deduplicated) and
        // rewrite the specifier to the copied file, so the bundle and the
        // emitted files agree on names. It lives in the same map as the
        // configured rules, so a config that gives `.wasm` a conflicting rule
        // is refused by the same check that catches two conflicting rules,
        // rather than emitting two `--loader` arguments for one extension.
        Self {
            define: BTreeMap::new(),
            loaders: BTreeMap::from([(".wasm".to_string(), Loader::Copy)]),
        }
    }
}

/// One `containers[]` entry as written, before its image is resolved.
#[derive(Clone, Debug, serde::Serialize)]
struct ContainerDecl {
    class_name: String,
    /// A Dockerfile path relative to the project, or an image reference.
    image: String,
    /// The named images `start({ image })` can pick, each a Dockerfile path
    /// or an image reference like `image`.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    images: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_instances: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runtime: Option<String>,
}

struct ProjectAssets {
    directory: PathBuf,
    config: AssetConfig,
    raw_metadata: Value,
}

pub struct BuiltAssets {
    pub index: Vec<u8>,
    pub blobs: BTreeMap<String, Vec<u8>>,
    pub file_count: u32,
    pub total_bytes: u64,
}

/// The built deployment, before anything is written.
pub struct Built {
    pub script_name: String,
    pub version: String,
    pub prefix: String,
    pub manifest: Manifest,
    pub modules: Vec<(String, Vec<u8>)>,
    pub assets: Option<BuiltAssets>,
    pub bundled_in: Duration,
    /// The resolved image ids of `containers[]`, in config order, each
    /// class's default image before its named ones.
    pub images: Vec<String>,
    /// Save each image to the bucket. `celld dev` leaves them in the local
    /// engine, which is where the node loads them from.
    /// See `Manifest::fence_image`; saved beside `images`, reported apart.
    pub fence_image: Option<String>,
    pub upload_images: bool,
    /// The entry's source map, when `--sourcemap` asked for it.
    pub sourcemap: Option<Vec<u8>>,
}

impl Built {
    pub fn bytes(&self) -> usize {
        self.modules.iter().map(|(_, body)| body.len()).sum()
    }

    /// What the deployment weighs, the bindings it will have, and nothing we
    /// cannot stand behind: no URL, because celld routes nothing, and no
    /// startup time, because deploying does not start an isolate.
    pub fn report(&self) {
        note!(" celld {}", env!("CARGO_PKG_VERSION"));
        note!("{}", "─".repeat(47));
        note!(
            "Total Upload: {} / gzip: {}",
            kib(self.bytes()),
            kib(gzipped(&self.modules)),
        );
        if let Some(assets) = &self.assets {
            note!(
                "Static Assets: {} files / {} ({} unique bodies)",
                assets.file_count,
                kib(assets.total_bytes as usize),
                assets.blobs.len(),
            );
        }
        if !self.images.is_empty() {
            note!("Containers: {} image(s)", self.images.len());
        }
        let bindings = self.bindings();
        if bindings.is_empty() {
            note!("Your Worker has no bindings.");
        } else {
            let width = bindings
                .iter()
                .map(|(binding, _)| binding.len())
                .chain(std::iter::once("Binding".len()))
                .max()
                .unwrap_or_default()
                + 6;
            note!("Your Worker has access to the following bindings:");
            note!("{:width$}Resource", "Binding");
            for (binding, resource) in bindings {
                note!("{binding:width$}{resource}");
            }
        }
        note!(
            "Bundled {} ({})",
            self.script_name,
            seconds(self.bundled_in)
        );
    }

    /// `env.NAME (Class)` against the resource it resolves to, the way
    /// Wrangler renders it.
    fn bindings(&self) -> Vec<(String, String)> {
        self.manifest
            .raw_metadata
            .get("bindings")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .filter_map(|binding| {
                let name = binding.get("name").and_then(Value::as_str)?;
                match binding.get("type").and_then(Value::as_str) {
                    Some("assets") => {
                        Some((format!("env.{name} (Assets)"), "Static Assets".to_string()))
                    }
                    Some("durable_object_namespace") => {
                        let class = binding.get("class_name").and_then(Value::as_str)?;
                        let sqlite = self.manifest.sqlite_classes.iter().any(|c| c == class);
                        Some((
                            format!("env.{name} ({class})"),
                            match sqlite {
                                true => "Durable Object (SQLite)".to_string(),
                                false => "Durable Object".to_string(),
                            },
                        ))
                    }
                    Some("service") => {
                        let service = binding.get("service").and_then(Value::as_str)?;
                        let target = binding
                            .get("entrypoint")
                            .and_then(Value::as_str)
                            .map_or_else(
                                || service.to_string(),
                                |entrypoint| format!("{service}#{entrypoint}"),
                            );
                        Some((format!("env.{name} (Service)"), target))
                    }
                    Some("d1") => {
                        let database = binding.get("database_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (D1)"), database.to_string()))
                    }
                    Some("workflow") => {
                        let workflow = binding.get("workflow_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Workflow)"), workflow.to_string()))
                    }
                    Some("kv") => {
                        let id = binding.get("id").and_then(Value::as_str)?;
                        Some((format!("env.{name} (KV)"), id.to_string()))
                    }
                    Some("ratelimit") => {
                        let namespace = binding.get("namespace_id").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Rate Limit)"), namespace.to_string()))
                    }
                    Some(crate::email::BINDING_TYPE) => Some((
                        format!("env.{name} (Send Email)"),
                        "SMTP relay of the node".to_string(),
                    )),
                    Some("queue") => {
                        let queue = binding.get("queue").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Queue)"), queue.to_string()))
                    }
                    Some("r2_bucket") => {
                        let bucket = binding.get("bucket_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (R2)"), bucket.to_string()))
                    }
                    Some("worker_loader") => Some((
                        format!("env.{name} (Worker Loader)"),
                        "Dynamic Workers".to_string(),
                    )),
                    Some("version_metadata") => Some((
                        format!("env.{name} (Version Metadata)"),
                        "Deployment id, tag and timestamp".to_string(),
                    )),
                    Some("secrets_store_secret") => {
                        let secret = binding.get("secret_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Secrets Store)"), secret.to_string()))
                    }
                    Some("hyperdrive") => {
                        let id = binding.get("id").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Hyperdrive)"), id.to_string()))
                    }
                    Some("ai") => Some((format!("env.{name} (AI)"), "Workers AI".to_string())),
                    Some("plain_text") => Some((
                        format!("env.{name} (Text)"),
                        "Environment Variable".to_string(),
                    )),
                    _ => None,
                }
            })
            .collect()
    }
}

fn kib(bytes: usize) -> String {
    format!("{:.2} KiB", bytes as f64 / 1024.0)
}

fn seconds(elapsed: Duration) -> String {
    format!("{:.2} sec", elapsed.as_secs_f64())
}

fn gzipped(modules: &[(String, Vec<u8>)]) -> usize {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    for (_, body) in modules {
        encoder.write_all(body).ok();
    }
    encoder.finish().map(|out| out.len()).unwrap_or_default()
}

pub fn build(options: &Options) -> anyhow::Result<Built> {
    let config_path = resolve_config(options.config.clone())?;
    let root = config_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let mut project = read_project(
        &config_path,
        &root,
        &options.vars,
        options.strict_compat_flags,
    )?;
    // Resolve every image before the version is computed: the id is part of
    // the deployment's identity, so a rebuilt image is a new deployment.
    // A fleet deploy builds for the platform the nodes run, which Wrangler
    // also fixes at linux/amd64; a machine that builds for itself, as
    // `celld dev` does, passes none.
    let platform = (!options.local_images).then(|| {
        std::env::var("CELLD_CONTAINER_PLATFORM").unwrap_or_else(|_| "linux/amd64".to_string())
    });
    let mut container_specs: Vec<ContainerSpec> = Vec::new();
    let mut images: Vec<String> = Vec::new();
    for decl in &project.containers {
        let image = resolve_image(&root, &decl.image, platform.as_deref())?;
        let named = decl
            .images
            .iter()
            .map(|(name, source)| {
                Ok((
                    name.clone(),
                    resolve_image(&root, source, platform.as_deref())?,
                ))
            })
            .collect::<anyhow::Result<BTreeMap<_, _>>>()?;
        images.push(image.clone());
        images.extend(named.values().cloned());
        container_specs.push(ContainerSpec {
            class_name: decl.class_name.clone(),
            image,
            images: named,
            instance_type: decl.instance_type.clone(),
            max_instances: decl.max_instances,
            runtime: decl.runtime.clone(),
        });
    }
    if !container_specs.is_empty() {
        project.metadata["containers"] = json!(container_specs);
    }
    // The fence image rides with every deployment that has containers: a
    // node runs it once, privileged, to fence its bridges before the first
    // container starts. Built like an app image, keyed by content, so every
    // deployment made by one celld shares one tar.
    let fence_image = (!container_specs.is_empty())
        .then(|| resolve_fence_image(platform.as_deref()))
        .transpose()?;
    let started = Instant::now();
    let built_assets = project.assets.as_ref().map(build_assets).transpose()?;
    let want_map = options.sourcemap.is_some();
    if want_map && project.entry.is_none() {
        bail!("--sourcemap needs a Worker entry, and this project has none");
    }
    let bundle = project
        .entry
        .as_deref()
        .map(|entry| {
            if let Some(compat) = &project.python {
                if want_map {
                    bail!("--sourcemap is not available for a Python Worker");
                }
                let (output, descriptor) = python::build(&root, entry, compat)?;
                project.metadata["python_runtime"] = descriptor;
                Ok(output)
            } else if project.no_bundle {
                // Already bundled by the caller's toolchain. Read it as it is;
                // running esbuild over a Vite build is what corrupts it.
                let path = root.join(entry);
                let bundle = std::fs::read(&path)
                    .with_context(|| format!("read entry point {}", path.display()))?;
                let mut wasm = Vec::new();
                collect_unbundled_wasm(
                    path.parent().context("entry has no directory")?,
                    "",
                    &path,
                    &mut wasm,
                )?;
                // Directory iteration order must not change deployment identity.
                wasm.sort_by(|a, b| a.0.cmp(&b.0));
                let map = want_map
                    .then(|| {
                        let root = root
                            .canonicalize()
                            .with_context(|| format!("resolve {}", root.display()))?;
                        sourcemap::read_sibling(&root, &path)
                    })
                    .transpose()?;
                let (imports, unread) = node_imports::read(&root, &path, &bundle);
                Ok(BundleOutput {
                    bundle,
                    wasm,
                    map,
                    imports,
                    unread,
                })
            } else {
                run_esbuild(&root, entry, &project.bundle, want_map)
            }
        })
        .transpose()?;
    let bundled_in = started.elapsed();
    if let Some(output) = &bundle {
        node_imports::report(&output.imports, options.strict, output.unread.as_ref())?;
    }
    let sourcemap = bundle
        .as_ref()
        .and_then(|output| output.map.as_ref())
        .map(|(map, directory)| {
            let root = root
                .canonicalize()
                .with_context(|| format!("resolve {}", root.display()))?;
            sourcemap::rebase(map, directory, &root)
        })
        .transpose()?;

    // Both build paths emit one JS module and its sibling wasm modules.
    let module_name = "index.js".to_string();
    let (mut modules, wasm_modules) = match bundle {
        Some(output) => (vec![(module_name.clone(), output.bundle)], output.wasm),
        None => (Vec::new(), Vec::new()),
    };
    let wasm_names: BTreeSet<String> = wasm_modules.iter().map(|(name, _)| name.clone()).collect();
    modules.extend(wasm_modules);
    // Identity is over the exact metadata bytes the manifest retains, so the
    // serialization happens once and is reused for both.
    let metadata_json = serde_json::to_vec(&project.metadata)?;
    let version = crate::protocol::deployment_version(
        &modules,
        &metadata_json,
        built_assets.as_ref().map(|assets| assets.index.as_slice()),
    );
    let prefix = format!("deploy/{}/{}", project.script_name, version);
    let asset_reference = built_assets.as_ref().map(|assets| AssetManifestRef {
        index: "assets.json".to_string(),
        sha256: crate::control_plane::hex(&Sha256::digest(&assets.index)),
        file_count: assets.file_count,
        total_bytes: assets.total_bytes,
    });
    let sqlite_vec = crate::compat_flags::switch(
        "sqlite_vec",
        &project.compatibility_flags,
        project.compatibility_date.as_deref(),
    );
    let uses_d1 = project.do_classes.iter().any(|class| class == D1_CLASS);
    let python_runtime = project.python.is_some();
    let uses_version_metadata = has_binding_type(&project.metadata, "version_metadata");
    let uses_secrets_store =
        has_binding_type(&project.metadata, crate::secrets::STORE_BINDING_TYPE);
    let uses_hyperdrive = has_binding_type(&project.metadata, crate::hyperdrive::BINDING_TYPE);
    let uses_ai = has_binding_type(&project.metadata, "ai");
    let uses_send_email = has_binding_type(&project.metadata, crate::email::BINDING_TYPE);
    let manifest = Manifest {
        schema_version: if asset_reference.is_some() { 2 } else { 1 },
        version: version.clone(),
        script_name: project.script_name.clone(),
        main_module: project.entry.as_ref().map(|_| module_name.clone()),
        do_classes: project.do_classes,
        sqlite_classes: project.sqlite_classes,
        modules: modules
            .iter()
            .map(|(name, bytes)| ModuleRef {
                name: name.clone(),
                bytes: bytes.len(),
                sha256: crate::control_plane::hex(&Sha256::digest(bytes)),
                kind: wasm_names.contains(name).then_some(ModuleKind::Wasm),
            })
            .collect(),
        assets: asset_reference,
        crons: project.crons.clone(),
        containers: container_specs.clone(),
        fence_image: fence_image.clone(),
        queue_consumers: project.queue_consumers,
        tag: options.tag.clone(),
        created_at: Some(
            chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ),
        // Each capability the manifest depends on is named here, so a node
        // that predates it rejects the deployment up front instead of
        // partially deserializing the manifest and failing at worker load.
        required_features: {
            let mut features = Vec::new();
            if built_assets.is_some() {
                features.push(FEATURE_ASSETS_V1.to_string());
            }
            if !project.crons.is_empty() {
                features.push(FEATURE_CRON_V1.to_string());
            }
            if !container_specs.is_empty() {
                features.push(FEATURE_CONTAINERS_V1.to_string());
            }
            if container_specs.iter().any(|spec| !spec.images.is_empty()) {
                features.push(FEATURE_CONTAINER_IMAGES_V1.to_string());
            }
            if uses_d1 {
                features.push(FEATURE_D1_V1.to_string());
            }
            if project.has_workflows {
                features.push(FEATURE_WORKFLOWS_V1.to_string());
            }
            if project.has_kv {
                features.push(FEATURE_KV_V1.to_string());
            }
            if project.has_queues {
                features.push(FEATURE_QUEUES_V1.to_string());
            }
            if project.has_ratelimits {
                features.push(FEATURE_RATELIMIT_V1.to_string());
            }
            if project.has_r2 {
                features.push(FEATURE_R2_V1.to_string());
            }
            if sqlite_vec {
                features.push(FEATURE_SQLITE_VEC_V1.to_string());
            }
            if !wasm_names.is_empty() {
                features.push(FEATURE_WASM_V1.to_string());
            }
            if python_runtime {
                features.push(FEATURE_PYTHON_WORKERS_V1.to_string());
            }
            if uses_version_metadata {
                features.push(FEATURE_VERSION_METADATA_V1.to_string());
            }
            if uses_secrets_store {
                features.push(FEATURE_SECRETS_STORE_V1.to_string());
            }
            if uses_hyperdrive {
                features.push(FEATURE_HYPERDRIVE_V1.to_string());
            }
            if uses_ai {
                features.push(FEATURE_AI_V1.to_string());
            }
            if uses_send_email {
                features.push(FEATURE_SEND_EMAIL_V1.to_string());
            }
            if project.metadata.get("tail_consumers").is_some() {
                features.push(FEATURE_TAIL_CONSUMERS_V1.to_string());
            }
            if project.metadata["secrets"]["required"]
                .as_array()
                .is_some_and(|required| !required.is_empty())
            {
                features.push(FEATURE_SECRETS_REQUIRED_V1.to_string());
            }
            features
        },
        raw_metadata: project.metadata,
    };
    Ok(Built {
        script_name: project.script_name,
        version,
        prefix,
        manifest,
        modules,
        assets: built_assets,
        bundled_in,
        images,
        fence_image,
        upload_images: !options.local_images,
        sourcemap,
    })
}

/// Whether the project's `bindings` has an entry of `kind`.
fn has_binding_type(metadata: &Value, kind: &str) -> bool {
    metadata
        .get("bindings")
        .and_then(Value::as_array)
        .is_some_and(|bindings| {
            bindings
                .iter()
                .any(|binding| binding.get("type").and_then(Value::as_str) == Some(kind))
        })
}

/// Whether `image` names a Dockerfile in the project rather than an image
/// reference: the file exists. Wrangler draws the same line.
fn is_dockerfile(root: &Path, image: &str) -> bool {
    std::fs::symlink_metadata(root.join(image)).is_ok_and(|metadata| metadata.is_file())
}

fn engine_cli() -> String {
    std::env::var("CELLD_DOCKER").unwrap_or_else(|_| "docker".to_string())
}

fn run_engine(args: &[&str], what: &str) -> anyhow::Result<String> {
    let output = Command::new(engine_cli())
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .with_context(|| {
            format!(
                "{what}: run `{}`; is a Docker or Podman CLI on PATH?",
                engine_cli()
            )
        })?;
    if !output.status.success() {
        bail!(
            "{what} failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim_end()
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// The fleet reference of the image a `containers[].image` names: build
/// the Dockerfile, or pull the reference, then tag the result by its
/// content. A platform pins the build and the pull to the nodes'
/// architecture; without one the engine's own is used, and a reference the
/// engine already holds is not pulled again.
///
/// The engine's own image id is not the identity. Docker's containerd
/// image store mints a new id for every build of identical content, so an
/// id would make each deploy a new deployment version and a new tar in the
/// bucket. The layer digests and the image config are stable across such
/// builds, so their hash names the image everywhere: in the manifest, in
/// the bucket key, and as the tag every engine holds it under.
fn resolve_image(root: &Path, image: &str, platform: Option<&str>) -> anyhow::Result<String> {
    let platform_args = platform
        .map(|platform| vec!["--platform", platform])
        .unwrap_or_default();
    let id = if is_dockerfile(root, image) {
        let path = root.join(image);
        let context = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| root.to_path_buf());
        let path = path.display().to_string();
        let context = context.display().to_string();
        let mut args = vec!["build", "-q"];
        args.extend(&platform_args);
        args.extend(["-f", &path, &context]);
        run_engine(&args, "build container image")?
    } else {
        let inspect = ["image", "inspect", "--format", "{{.Id}}", image];
        let held = platform.is_none() && run_engine(&inspect, "inspect container image").is_ok();
        if !held {
            let mut args = vec!["pull"];
            args.extend(&platform_args);
            args.push(image);
            run_engine(&args, "pull container image")?;
        }
        run_engine(&inspect, "inspect container image")?
    };
    let content = run_engine(
        &["image", "inspect", "--format", IMAGE_CONTENT_FORMAT, &id],
        "inspect container image",
    )?;
    let reference =
        crate::container::image_reference(&crate::control_plane::hex(&Sha256::digest(&content)));
    tag_image(&run_engine, &id, &reference, &content)?;
    Ok(reference)
}

/// What an image's identity is made of: its layers and its config.
const IMAGE_CONTENT_FORMAT: &str = "{{json .RootFS.Layers}}{{json .Config}}";

/// Tag the image `id` as `reference`, the name its content hashes to.
///
/// Two deploys of the same content on one engine tag the same name. The
/// containerd image store refuses the second tag with an AlreadyExists error
/// even when it would point at the same image, so on that error the name is
/// inspected again: an image with this content under it is the tag the
/// caller wanted, and anything else is the refusal it was.
fn tag_image(
    engine: &dyn Fn(&[&str], &str) -> anyhow::Result<String>,
    id: &str,
    reference: &str,
    content: &str,
) -> anyhow::Result<()> {
    let Err(refused) = engine(&["tag", id, reference], "tag container image") else {
        return Ok(());
    };
    let message = format!("{refused:#}").to_ascii_lowercase();
    if !(message.contains("already exists") || message.contains("alreadyexists")) {
        return Err(refused);
    }
    let held = engine(
        &[
            "image",
            "inspect",
            "--format",
            IMAGE_CONTENT_FORMAT,
            reference,
        ],
        "inspect container image",
    );
    match held {
        Ok(held) if held == content => Ok(()),
        _ => Err(refused),
    }
}

/// The image the node fences its bridges with: `nft` and nothing else.
/// Pinned so the content key, and with it the tar in the bucket, is
/// stable across deployments.
const FENCE_DOCKERFILE: &str = "FROM alpine:3.20\nRUN apk add --no-cache nftables\n";

/// Build the fence image for `platform` and tag it by content, as
/// `resolve_image` does for an application image.
fn resolve_fence_image(platform: Option<&str>) -> anyhow::Result<String> {
    let context = tempfile::tempdir().context("fence image build context")?;
    std::fs::write(context.path().join("Dockerfile"), FENCE_DOCKERFILE)
        .context("write fence Dockerfile")?;
    resolve_image(context.path(), "Dockerfile", platform).context("build the celld-fence image")
}

/// Save the image to the bucket under its content key unless it is there.
/// Saving by the reference writes the tag into the tar, so a node's load
/// holds the image under the same name.
async fn ensure_image_tar(bucket: &Bucket, image: &str) -> anyhow::Result<()> {
    let key = crate::container::image_key(image);
    if bucket.head(&key).await?.is_some() {
        return Ok(());
    }
    let output = Command::new(engine_cli())
        .args(["save", image])
        .stdin(std::process::Stdio::null())
        .output()
        .context("save container image")?;
    if !output.status.success() {
        bail!(
            "save container image failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim_end()
        );
    }
    UploadInterrupts::begin();
    let uploaded = bucket
        .put_multipart_bytes(&key, &output.stdout, UploadInterrupts::received())
        .await;
    // A signal that came while the store completed the upload stops the deploy
    // here: nothing of the version is selected yet. The phase ends before the
    // look, so a signal is either seen here or ends the command itself.
    UploadInterrupts::enter(Phase::Idle);
    if uploaded.is_ok() && *INTERRUPTED.0.borrow() {
        bail!("the deploy was interrupted");
    }
    uploaded
}

/// Where a deploy is when a signal comes, and whether one came during an upload.
static INTERRUPTED: std::sync::LazyLock<(
    tokio::sync::watch::Sender<bool>,
    std::sync::atomic::AtomicU8,
)> = std::sync::LazyLock::new(|| (tokio::sync::watch::channel(false).0, Phase::Idle.into()));

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Phase {
    /// Nothing is selected and no upload is going: a signal ends the command.
    Idle,
    /// An image goes up: the first signal aborts the upload.
    Uploading,
    /// The pointers are being written: a signal ends the command in the middle.
    Publishing,
    /// The pointers name the version.
    Published,
}

impl From<Phase> for std::sync::atomic::AtomicU8 {
    fn from(phase: Phase) -> Self {
        Self::new(phase as u8)
    }
}

/// What Ctrl-C, and the TERM that a process manager sends, do from the first
/// image upload on. A process that exits in the middle of a multipart upload
/// leaves its parts in the bucket, where nothing lists or deletes them, so the
/// first signal during an upload aborts it. Once the process listens for a
/// signal, the signal no longer ends it by itself, so every other one, the
/// second during an upload included, ends the process here, with a status that
/// is not 0 and a line that says what state the fleet is in.
struct UploadInterrupts;

impl UploadInterrupts {
    /// The only phase that starts to listen: a command that uploads no image
    /// keeps the default action of a signal, and `celld dev`, which writes its
    /// deployments through the same code, keeps its own shutdown.
    fn begin() {
        use std::sync::atomic::Ordering;
        use tokio::signal::unix::{signal, SignalKind};
        static LISTENER: std::sync::Once = std::sync::Once::new();
        LISTENER.call_once(|| {
            for (kind, code) in [
                (SignalKind::interrupt(), 130),
                (SignalKind::terminate(), 143),
            ] {
                let Ok(mut signals) = signal(kind) else {
                    continue;
                };
                crate::asyncrt::spawn(async move {
                    while signals.recv().await.is_some() {
                        let first = !INTERRUPTED.0.send_replace(true);
                        let now = INTERRUPTED.1.load(Ordering::SeqCst);
                        if first && now == Phase::Uploading as u8 {
                            continue;
                        }
                        eprintln!("{}", interruption_note(now));
                        std::process::exit(code);
                    }
                })
                .detach();
            }
        });
        Self::enter(Phase::Uploading);
    }

    fn enter(phase: Phase) {
        INTERRUPTED
            .1
            .store(phase as u8, std::sync::atomic::Ordering::SeqCst);
    }

    async fn received() {
        let mut interrupted = INTERRUPTED.0.subscribe();
        if interrupted.wait_for(|received| *received).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// What a deploy tells of the fleet when a signal ends it in `phase`.
fn interruption_note(phase: u8) -> &'static str {
    if phase == Phase::Publishing as u8 {
        "interrupted while the deployment was being published: the fleet pointer may or may \
         not name the new version; deploy again to settle it"
    } else if phase == Phase::Published as u8 {
        "interrupted after the deployment was published: the fleet pointer names the new version"
    } else {
        "interrupted before the deployment was published: nothing is selected and the fleet \
         keeps serving what it served"
    }
}

/// What a deploy selects once the version is uploaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Selection {
    /// Nothing. The version is complete and validated but inert, and only
    /// `celld activate` can select it.
    Stage,
    /// The version becomes the one its script serves: queue consumers attach
    /// to it and the pointers move. The fleet's primary script stays what it
    /// is, except that an empty fleet has none yet, so this script becomes it.
    Activate,
    /// As [`Selection::Activate`], and the script also becomes the primary.
    Primary,
}

impl Options {
    /// What this deploy selects once the version is uploaded.
    pub fn selection(&self) -> Selection {
        Selection::from_flags(self.no_activate, self.primary)
    }
}

impl Selection {
    /// The selection `celld deploy` makes for its flags.
    pub fn from_flags(no_activate: bool, primary: bool) -> Self {
        match (no_activate, primary) {
            (true, _) => Self::Stage,
            (false, true) => Self::Primary,
            (false, false) => Self::Activate,
        }
    }
}

/// The refusals of [`write`] that read the bucket and write nothing: a
/// competing queue consumer, a secret that a binding would shadow, a Secrets
/// Store secret or Hyperdrive connection string that is missing. A caller that
/// writes several deployments runs it on all of them first, so one refusal
/// leaves every pointer as it was.
///
/// `batch` holds the manifests of every script written in the same run: a queue
/// that one of them holds now but does not consume in its new version is
/// released by that run, so it does not clash with a consumer another one adds.
pub async fn check_write(
    bucket: &Bucket,
    built: &Built,
    batch: &[&Manifest],
) -> anyhow::Result<()> {
    prepare_refusals(bucket, built, batch).await.map(drop)
}

/// Release the queues that `manifest` no longer consumes and that are in
/// `taken`, those another script of the same run consumes now. Only the queue
/// consumer attachments change: no pointer moves and nothing is uploaded, so
/// the version the script serves stays as it is. A run that hands a queue from
/// one script to another releases first, since a queue has one attachment and
/// the new consumer cannot take it while another script holds it.
pub async fn release_queue_consumers(
    bucket: &Bucket,
    manifest: &Manifest,
    batch: &[&Manifest],
    taken: &BTreeSet<String>,
) -> anyhow::Result<()> {
    let states = prepare_queue_attachments(bucket, manifest, batch)
        .await?
        .into_iter()
        .filter(|state| !state.desired && taken.contains(&state.queue))
        .collect();
    // Only released queues are published, so the prefix is not read.
    publish_queue_attachments(bucket, manifest, "", states).await
}

async fn prepare_refusals(
    bucket: &Bucket,
    built: &Built,
    batch: &[&Manifest],
) -> anyhow::Result<Vec<QueueAttachmentState>> {
    // Read every attachment before uploading immutable deployment objects.
    // A competing consumer is a deploy refusal, so it must not leave a new
    // version in the bucket that an operator can mistake for a published one.
    // A staged version is checked the same way, so activation cannot be the
    // first place that refusal appears.
    let queue_attachments = prepare_queue_attachments(bucket, &built.manifest, batch).await?;
    // A secret is bound as `env.NAME`, so a binding of the same name would be
    // shadowed. Refuse before anything is uploaded; this reads names only.
    crate::secrets::ensure_script_secrets(bucket, &built.manifest).await?;
    // A Secrets Store binding names a secret its store must already hold, so
    // a missing one is the deploy's error and not a Worker's first `get()`.
    crate::secrets::ensure_store_secrets(bucket, &built.manifest, true).await?;
    // A Hyperdrive binding needs its connection string as a secret of the
    // script, put before the deploy.
    crate::hyperdrive::ensure_connection_strings(bucket, &built.manifest, true).await?;
    Ok(queue_attachments)
}

/// Upload a deployment and select it as `selection` says.
/// Returns what happened to the manifest, see [`write_manifest`].
pub async fn write(
    bucket: &Bucket,
    built: &Built,
    selection: Selection,
) -> anyhow::Result<ManifestWrite> {
    let queue_attachments = prepare_refusals(bucket, built, &[]).await?;

    // Images are fleet-wide and content-addressed like asset bodies, and
    // they are what a node loads before a container class can start.
    if built.upload_images {
        for image in built.images.iter().chain(&built.fence_image) {
            ensure_image_tar(bucket, image).await?;
        }
    }
    // Asset bodies are fleet-wide and content-addressed. Finish every body
    // before publishing the deployment-local index or manifest so a reader
    // can never observe a pointer whose assets are incomplete.
    if let Some(assets) = &built.assets {
        stream::iter(&assets.blobs)
            .map(|(sha256, body)| ensure_asset_blob(bucket, sha256, body))
            .buffer_unordered(ASSET_UPLOAD_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
    }
    for (name, bytes) in &built.modules {
        bucket
            .put(&format!("{}/{name}", built.prefix), bytes.clone())
            .await?;
    }
    if let Some(assets) = &built.assets {
        bucket
            .put(
                &format!("{}/assets.json", built.prefix),
                assets.index.clone(),
            )
            .await?;
    }
    let manifest = write_manifest(bucket, &built.prefix, &built.manifest).await?;

    if selection == Selection::Stage {
        return Ok(manifest);
    }

    // Decide the primary before any write, so a refusal below leaves the
    // queue attachments and the named pointer as they were.
    let mut current = read_fleet_pointer_checked(bucket).await?;
    // A pointer that does not decode cannot be read by any node, so a deploy
    // repairs it and its script becomes the primary. A pointer that decodes
    // but names no script (an older fleet) is served by the script of its
    // manifest, which stays primary.
    let repairs = matches!(current, Some((None, _)));
    if let Some((Some(pointer), _)) = current.as_mut() {
        if pointer.script_name.is_none() {
            match serving_script(bucket, pointer).await? {
                Some(script) => pointer.script_name = Some(script),
                // The pointer decodes, so its components stay: the deployed
                // script takes the primary on top of them.
                None if selection == Selection::Primary => {
                    pointer.script_name = Some(built.script_name.clone());
                }
                None => bail!(
                    "the fleet pointer names no script and its manifest at {} cannot be read, \
                     so the serving script is unknown; deploy with --primary to take it",
                    pointer.prefix
                ),
            }
        }
    }
    let current =
        current.map(|(pointer, token)| (pointer.unwrap_or_else(unreadable_pointer), token));
    let target = crate::staged::Target {
        script: built.script_name.clone(),
        version: built.version.clone(),
    };
    let primary =
        (selection == Selection::Primary || repairs).then_some(built.script_name.as_str());
    // The fleet pointer is the one thing running nodes watch, so every
    // selection moves it, whichever script it names: a script that does not
    // serve is selected through the component map.
    let mut pointer = crate::staged::next_pointer(
        current
            .as_ref()
            .map(|(pointer, _)| pointer)
            .filter(|_| !repairs),
        std::slice::from_ref(&target),
        primary,
    )?;
    // A fleet that never stages keeps no component map when its script takes
    // the primary: the one it replaces resolves through its own pointer.
    if pointer.script_name.as_deref() == Some(built.script_name.as_str())
        && current
            .as_ref()
            .is_none_or(|(old, _)| old.components.is_empty())
    {
        pointer.components.clear();
    }
    // An attachment names this exact immutable prefix. Publish it only after
    // the prefix is complete, so a node can never resolve a consumer to a
    // half-uploaded deployment. The named and fleet pointers can move later
    // without tearing this queue-to-consumer relationship.
    UploadInterrupts::enter(Phase::Publishing);
    publish_queue_attachments(bucket, &built.manifest, &built.prefix, queue_attachments).await?;

    // The named pointer resolves service-binding components; the fleet-wide
    // one is the sole application selector, so it moves last. A concurrent
    // deploy must produce a loser, not a lost write.
    put_named_pointer(
        bucket,
        &built.script_name,
        &ComponentPointer {
            version: target.version.clone(),
            prefix: target.prefix(),
        },
    )
    .await?;
    write_fleet_pointer(bucket, current.map(|(_, token)| token), &pointer).await?;
    UploadInterrupts::enter(Phase::Published);
    Ok(manifest)
}

/// What [`write_manifest`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestWrite {
    /// First deploy of this version.
    Created,
    /// The version was deployed before and something outside its hash (the
    /// cron schedules) changed; the manifest now has the new content under
    /// the first deploy's tag and time.
    Updated,
    /// The version was deployed before with this same manifest; nothing written.
    Unchanged,
}

const MANIFEST_WRITE_ATTEMPTS: usize = 5;

/// Write a version's manifest. The first deploy creates it. A later deploy of
/// the same version keeps the first one's `tag` and `created_at`, so every
/// node reports the same metadata for a version, but still replaces anything
/// else that differs: the cron schedules are not an input of the version
/// hash, so a cron-only redeploy lands here. The replacement is conditional
/// on the manifest that was read, and is retried when a concurrent deploy
/// changed it first.
pub(crate) async fn write_manifest(
    bucket: &Bucket,
    prefix: &str,
    manifest: &Manifest,
) -> anyhow::Result<ManifestWrite> {
    const FIRST: [&str; 2] = ["tag", "created_at"];
    let key = format!("{prefix}/manifest.json");
    let body = serde_json::to_vec_pretty(manifest)?;
    if bucket.put_cas(&key, body, None).await?.is_some() {
        return Ok(ManifestWrite::Created);
    }
    let wanted = serde_json::to_value(manifest)?;
    for _ in 0..MANIFEST_WRITE_ATTEMPTS {
        let Some((existing_body, token)) = bucket.get(&key).await? else {
            // Deleted between the two requests: create it again.
            if bucket
                .put_cas(&key, serde_json::to_vec_pretty(manifest)?, None)
                .await?
                .is_some()
            {
                return Ok(ManifestWrite::Created);
            }
            continue;
        };
        let existing = serde_json::from_slice::<Value>(&existing_body).unwrap_or(Value::Null);
        let strip = |value: &Value| {
            let mut value = value.clone();
            if let Some(object) = value.as_object_mut() {
                for field in FIRST {
                    object.remove(field);
                }
            }
            value
        };
        if strip(&existing) == strip(&wanted) {
            return Ok(ManifestWrite::Unchanged);
        }
        let mut next = wanted.clone();
        if let Some(object) = next.as_object_mut() {
            for field in FIRST {
                match existing.get(field) {
                    Some(value) => object.insert(field.to_string(), value.clone()),
                    None => object.remove(field),
                };
            }
        }
        if bucket
            .put_cas(&key, serde_json::to_vec_pretty(&next)?, Some(&token))
            .await?
            .is_some()
        {
            return Ok(ManifestWrite::Updated);
        }
    }
    bail!("could not update {key}: it kept changing under concurrent deploys")
}

/// The fleet pointer and the token a conditional write must present, or
/// `None` when no deployment exists. A pointer that does not decode is
/// replaced rather than preserved: no node can read it, so a deploy is the
/// way to repair it.
pub(crate) async fn read_fleet_pointer(
    bucket: &Bucket,
) -> anyhow::Result<Option<(DeployPointer, String)>> {
    Ok(read_fleet_pointer_checked(bucket)
        .await?
        .map(|(pointer, token)| (pointer.unwrap_or_else(unreadable_pointer), token)))
}

/// As [`read_fleet_pointer`], but a pointer that does not decode is `None`
/// rather than an empty stand-in, so it cannot be mistaken for a valid
/// pointer that lacks the optional `script_name`.
async fn read_fleet_pointer_checked(
    bucket: &Bucket,
) -> anyhow::Result<Option<(Option<DeployPointer>, String)>> {
    let Some((body, token)) = bucket.get(crate::fleet::CURRENT_POINTER_KEY).await? else {
        return Ok(None);
    };
    Ok(Some((serde_json::from_slice(&body).ok(), token)))
}

fn unreadable_pointer() -> DeployPointer {
    DeployPointer {
        script_name: None,
        version: String::new(),
        prefix: String::new(),
        rollout: Rollout { percent: 100 },
        components: BTreeMap::new(),
        secrets_revisions: Default::default(),
    }
}

/// The script a fleet pointer without `script_name` serves: the one its
/// manifest names. `None` when the manifest is missing or does not decode; a
/// failed read is an error, not an absent manifest.
pub(crate) async fn serving_script(
    bucket: &Bucket,
    pointer: &DeployPointer,
) -> anyhow::Result<Option<String>> {
    let body = bucket
        .get(&format!("{}/manifest.json", pointer.prefix))
        .await?
        .map(|(body, _)| body);
    Ok(manifest_script(body.as_deref()))
}

fn manifest_script(body: Option<&[u8]>) -> Option<String> {
    Some(serde_json::from_slice::<Manifest>(body?).ok()?.script_name)
}

/// Replace the fleet pointer, only if it still holds what `token` read. A
/// concurrent deploy or activation produces a loser, never a lost write.
pub(crate) async fn write_fleet_pointer(
    bucket: &Bucket,
    token: Option<String>,
    pointer: &DeployPointer,
) -> anyhow::Result<()> {
    cas_pointer(
        bucket,
        crate::fleet::CURRENT_POINTER_KEY,
        token,
        serde_json::to_vec_pretty(pointer)?,
    )
    .await
}

/// What [`bump_secrets_revision`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum RevisionBump {
    /// The fleet pointer holds a fresh revision for the scope.
    Updated,
    /// There is no fleet pointer, so no node is running a deployment.
    NoPointer,
    /// The fleet pointer exists but is not a JSON object, so it was left as it is.
    Unreadable,
}

/// Tell running nodes that the secrets of `scope_key` (`secrets::script_revision_key`
/// or `store_revision_key`) changed: set a fresh random value for that key of the
/// fleet pointer's `secrets_revisions`, so only the generations that loaded the
/// scope rebuild. Call it after the secrets object is written.
///
/// The pointer is read and written back with a conditional write and a bounded
/// retry, as raw JSON, so every other field is kept, including ones this
/// version does not know. A deploy that reads the pointer before this write and
/// writes it after loses its conditional write, and must be run again.
pub async fn bump_secrets_revision(
    bucket: &Bucket,
    scope_key: &str,
) -> anyhow::Result<RevisionBump> {
    const ATTEMPTS: usize = 16;
    let key = crate::fleet::CURRENT_POINTER_KEY;
    for _ in 0..ATTEMPTS {
        let Some((body, token)) = bucket.get(key).await? else {
            return Ok(RevisionBump::NoPointer);
        };
        // A node reads the pointer only when it decodes, so an object that
        // does not is as unreadable as one that is not an object.
        if serde_json::from_slice::<DeployPointer>(&body).is_err() {
            return Ok(RevisionBump::Unreadable);
        }
        let Ok(Value::Object(mut pointer)) = serde_json::from_slice(&body) else {
            return Ok(RevisionBump::Unreadable);
        };
        let revisions = pointer
            .entry("secrets_revisions")
            .or_insert_with(|| Value::Object(Map::new()));
        let Value::Object(revisions) = revisions else {
            return Ok(RevisionBump::Unreadable);
        };
        revisions.insert(scope_key.to_string(), Value::String(new_revision()?));
        let body = serde_json::to_vec_pretty(&Value::Object(pointer))?;
        if bucket.put_cas(key, body, Some(&token)).await?.is_some() {
            return Ok(RevisionBump::Updated);
        }
    }
    bail!("{key} kept changing under this write; try again")
}

/// 16 random bytes as hex. Never derived from a secret value.
fn new_revision() -> anyhow::Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|_| anyhow!("the OS random source is unavailable"))?;
    Ok(crate::control_plane::hex(&bytes))
}

/// The per-script pointer that resolves a service binding of a node that
/// reads no component map, and any script the map does not list.
pub(crate) async fn put_named_pointer(
    bucket: &Bucket,
    script: &str,
    selection: &ComponentPointer,
) -> anyhow::Result<()> {
    let pointer = DeployPointer {
        script_name: Some(script.to_string()),
        version: selection.version.clone(),
        prefix: selection.prefix.clone(),
        rollout: Rollout { percent: 100 },
        components: BTreeMap::new(),
        secrets_revisions: Default::default(),
    };
    put_pointer(
        bucket,
        &format!("deploy/{script}/current.json"),
        serde_json::to_vec_pretty(&pointer)?,
    )
    .await
}

pub(crate) struct QueueAttachmentState {
    queue: String,
    key: String,
    current: Option<QueueConsumerAttachment>,
    token: Option<String>,
    desired: bool,
}

pub(crate) async fn prepare_queue_attachments(
    bucket: &Bucket,
    manifest: &Manifest,
    batch: &[&Manifest],
) -> anyhow::Result<Vec<QueueAttachmentState>> {
    let desired = manifest
        .queue_consumers
        .iter()
        .map(|consumer| consumer.queue.clone())
        .collect::<BTreeSet<_>>();
    let previous = current_queue_consumers(bucket, &manifest.script_name).await?;
    let queues = desired.union(&previous).cloned().collect::<Vec<_>>();
    let mut states = Vec::with_capacity(queues.len());

    for queue in queues {
        let key = crate::protocol::queue_consumer_attachment_key(&queue)
            .expect("deploy validated the queue name");
        let (current, token) = match bucket.get(&key).await? {
            Some((body, token)) => {
                let attachment: QueueConsumerAttachment = serde_json::from_slice(&body)
                    .with_context(|| format!("decode queue consumer attachment {key}"))?;
                crate::protocol::validate_queue_consumer_attachment(&queue, &attachment)?;
                (Some(attachment), Some(token))
            }
            None => (None, None),
        };
        let is_desired = desired.contains(&queue);
        if is_desired {
            if let Some(owner) = current
                .as_ref()
                .and_then(|attachment| attachment.consumer.as_ref())
                .filter(|consumer| consumer.script_name != manifest.script_name)
                // A script of the same run that no longer consumes the queue
                // releases it before this one takes it.
                .filter(|consumer| {
                    !batch.iter().any(|other| {
                        other.script_name == consumer.script_name
                            && other.queue_consumers.iter().all(|c| c.queue != queue)
                    })
                })
            {
                bail!(
                    "queue {:?} already has consumer script {:?}; remove that consumer before deploying {}",
                    queue,
                    owner.script_name,
                    manifest.script_name
                );
            }
        }
        states.push(QueueAttachmentState {
            queue,
            key,
            current,
            token,
            desired: is_desired,
        });
    }
    Ok(states)
}

/// The manifest of the deployment the fleet serves for `script_name`, or
/// `None` when it has no deployment yet.
pub(crate) async fn current_manifest(
    bucket: &Bucket,
    script_name: &str,
) -> anyhow::Result<Option<Manifest>> {
    // What serves is what the fleet pointer selects, so a script the
    // component map lists is read from there. The named pointer answers for
    // any script the map does not list.
    let selected = match read_fleet_pointer(bucket).await? {
        Some((fleet, _)) => fleet.selection_for(script_name),
        None => None,
    };
    let prefix = match selected {
        Some(selected) => selected.prefix,
        None => {
            let pointer_key = format!("deploy/{script_name}/current.json");
            let Some((pointer_body, _)) = bucket.get(&pointer_key).await? else {
                return Ok(None);
            };
            let pointer: DeployPointer = serde_json::from_slice(&pointer_body)
                .with_context(|| format!("decode {pointer_key}"))?;
            anyhow::ensure!(
                pointer.script_name.as_deref() == Some(script_name),
                "named deployment pointer {pointer_key} does not identify script {script_name:?}"
            );
            pointer.prefix
        }
    };
    let pointer_key = format!("deploy/{script_name}/current.json");
    let manifest_key = format!("{prefix}/manifest.json");
    let (manifest_body, _) = bucket
        .get(&manifest_key)
        .await?
        .with_context(|| format!("read {manifest_key}"))?;
    let manifest: Manifest =
        serde_json::from_slice(&manifest_body).with_context(|| format!("decode {manifest_key}"))?;
    anyhow::ensure!(
        manifest.script_name == script_name,
        "named deployment pointer {pointer_key} resolved script {:?}",
        manifest.script_name
    );
    Ok(Some(manifest))
}

async fn current_queue_consumers(
    bucket: &Bucket,
    script_name: &str,
) -> anyhow::Result<BTreeSet<String>> {
    Ok(current_manifest(bucket, script_name)
        .await?
        .into_iter()
        .flat_map(|manifest| manifest.queue_consumers)
        .map(|consumer| consumer.queue)
        .collect())
}

pub(crate) async fn publish_queue_attachments(
    bucket: &Bucket,
    manifest: &Manifest,
    prefix: &str,
    states: Vec<QueueAttachmentState>,
) -> anyhow::Result<()> {
    let consumer = QueueConsumerDeployment {
        script_name: manifest.script_name.clone(),
        version: manifest.version.clone(),
        prefix: prefix.to_string(),
    };
    for state in states {
        let next_consumer = if state.desired {
            Some(consumer.clone())
        } else if state
            .current
            .as_ref()
            .and_then(|attachment| attachment.consumer.as_ref())
            .is_some_and(|owner| owner.script_name == manifest.script_name)
        {
            None
        } else {
            continue;
        };
        let next = QueueConsumerAttachment {
            schema_version: QUEUE_CONSUMER_ATTACHMENT_SCHEMA_VERSION,
            queue: state.queue,
            consumer: next_consumer,
        };
        if state.current.as_ref() == Some(&next) {
            continue;
        }
        let body = serde_json::to_vec_pretty(&next)?;
        match bucket
            .put_cas(&state.key, body, state.token.as_deref())
            .await
        {
            Ok(Some(_)) => {}
            Ok(None) => {
                bail!(
                    "queue consumer attachment {} lost a race; another deploy or activation may have landed first; re-run the command",
                    state.key
                )
            }
            Err(error) => {
                return Err(error.context(
                    "a queue consumer attachment write may have committed; re-run the command",
                ));
            }
        }
    }
    Ok(())
}

async fn ensure_asset_blob(bucket: &Bucket, sha256: &str, body: &[u8]) -> anyhow::Result<()> {
    let key = asset_blob_key(sha256).expect("built asset digest is valid");
    if let Ok(Some((size, meta))) = bucket.head_with_meta(&key, "sha256").await {
        if size == body.len() as u64 && meta.as_deref() == Some(sha256) {
            return Ok(());
        }
    }
    bucket
        .put_with_meta(&key, body.to_vec(), &[("sha256", sha256)])
        .await
}

/// Compare-and-swap on a pointer: create it if absent, otherwise replace
/// exactly the value we read.
async fn put_pointer(bucket: &Bucket, key: &str, body: Vec<u8>) -> anyhow::Result<()> {
    let etag = bucket.head(key).await.ok().flatten().map(|(_, etag)| etag);
    cas_pointer(bucket, key, etag, body).await
}

async fn cas_pointer(
    bucket: &Bucket,
    key: &str,
    token: Option<String>,
    body: Vec<u8>,
) -> anyhow::Result<()> {
    match bucket.put_cas(key, body, token.as_deref()).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(anyhow!(
            "write {}://{}/{key} lost a race\n\
             Another deploy or activation may have landed first; re-run the command.",
            bucket.scheme(),
            bucket.name
        )),
        Err(error) => Err(error
            .context("Another deploy or activation may have landed first; re-run the command.")),
    }
}

/// What `celld d1` needs out of a project: the declared databases, so a name
/// the project never declared fails here instead of creating an empty one.
pub struct D1Project {
    /// The directory holding the config, resolved as `celld dev` resolves it,
    /// so `--local` finds the same local state.
    pub root: PathBuf,
    /// One entry per declaration, in config order.
    pub databases: Vec<D1Declaration>,
}

pub struct D1Declaration {
    pub database_name: String,
    /// Cloudflare's stable resource ID when present, otherwise the database
    /// name for a celld-only project.
    pub database_identity: String,
    /// Wrangler scopes `migrations_dir` to the binding, so this is per
    /// database and never shared. A single shared directory would apply one
    /// database's migrations to another.
    pub migrations_dir: PathBuf,
    /// The bookkeeping table, per binding as on wrangler
    /// (`migrations_table`). Hard-coding `d1_migrations` here made celld
    /// read an empty table on a project that had renamed it, and every
    /// already-applied migration re-ran.
    pub migrations_table: String,
}

/// The config file at `given` (a directory or a config), parsed as JSONC.
pub(crate) fn read_config(given: Option<PathBuf>) -> anyhow::Result<(PathBuf, Value)> {
    let path = resolve_config(given)?;
    let source =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    let config: Value = serde_json::from_str(&strip_jsonc(&source))
        .with_context(|| format!("parse {}", path.display()))?;
    Ok((path, config))
}

/// The Worker name of the project at `given` (a directory or a config), for a
/// command that acts on a deployed script without building it.
pub fn read_script_name(given: Option<PathBuf>) -> anyhow::Result<String> {
    let (path, config) = read_config(given)?;
    config
        .get("name")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| anyhow!("{} has no `name`", path.display()))
}

/// Read a project's D1 declarations. This reads the same config `build` reads,
/// but it does not bundle: `celld d1` acts on a database that is already
/// deployed, and a project that fails to build must still be migratable.
pub fn read_d1_project(given: Option<PathBuf>) -> anyhow::Result<D1Project> {
    let (path, config) = read_config(given)?;
    // The config itself is resolved, not only its directory, as `celld dev`
    // does: the project is where a link points, so its migrations and its
    // local state are too.
    let path = std::fs::canonicalize(&path)
        .with_context(|| format!("resolve Wrangler config {}", path.display()))?;
    let root = path
        .parent()
        .context("the Wrangler config has no project directory")?
        .to_path_buf();
    let object = config
        .as_object()
        .ok_or_else(|| anyhow!("{} is not a JSON object", path.display()))?;
    object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{} has no `name`", path.display()))?;
    let mut databases = Vec::new();
    if let Some(Value::Array(entries)) = object.get("d1_databases") {
        for entry in entries {
            let Some(name) = entry.get("database_name").and_then(Value::as_str) else {
                continue;
            };
            // Wrangler discovers migrations through more knobs than the two
            // celld reads. An unread knob must be a refusal, not a silent
            // default: honoring half of a project's migration config applies
            // the wrong files in the wrong order.
            if entry.get("migrations_pattern").is_some() {
                bail!(
                    "d1 database {name:?} sets `migrations_pattern`, which celld \
                     does not support; celld reads `*.sql` from `migrations_dir`"
                );
            }
            let migrations_table = match entry.get("migrations_table") {
                None => "d1_migrations".to_string(),
                Some(Value::String(table)) => table.clone(),
                Some(_) => bail!("d1 database {name:?} has a non-string `migrations_table`"),
            };
            // The table name is joined into SQL as an identifier, both here
            // and in the cell, so anything but a plain identifier is refused
            // before it can reach either.
            let mut characters = migrations_table.chars();
            let plain = characters
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
                && characters.all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !plain {
                bail!(
                    "d1 database {name:?} has a `migrations_table` that is not a \
                     plain identifier: {migrations_table:?}"
                );
            }
            let database_identity = match entry.get("database_id") {
                None => name.to_string(),
                Some(Value::String(identity)) if !identity.is_empty() => identity.clone(),
                Some(_) => bail!("d1 database {name:?} has an invalid `database_id`"),
            };
            let migrations_dir = match entry.get("migrations_dir") {
                None => root.join("migrations"),
                Some(Value::String(directory)) => {
                    root.join(project_relative_path(directory, "migrations_dir")?)
                }
                Some(_) => bail!("d1 database {name:?} has a non-string `migrations_dir`"),
            };
            databases.push(D1Declaration {
                database_name: name.to_string(),
                database_identity,
                migrations_dir,
                migrations_table,
            });
        }
    }
    let mut unique = Vec::<D1Declaration>::new();
    for declaration in databases {
        if let Some(previous) = unique
            .iter()
            .find(|candidate| candidate.database_name == declaration.database_name)
        {
            if previous.database_identity != declaration.database_identity
                || previous.migrations_dir != declaration.migrations_dir
                || previous.migrations_table != declaration.migrations_table
            {
                bail!(
                    "d1 database {:?} has ambiguous aliases with different database_id, \
                     migrations_dir, or migrations_table values",
                    declaration.database_name
                );
            }
            continue;
        }
        if let Some(previous) = unique
            .iter()
            .find(|candidate| candidate.database_identity == declaration.database_identity)
        {
            if previous.migrations_dir != declaration.migrations_dir
                || previous.migrations_table != declaration.migrations_table
            {
                bail!(
                    "d1 database identity {:?} has ambiguous aliases {:?} and {:?} with \
                     different migrations_dir or migrations_table values",
                    declaration.database_identity,
                    previous.database_name,
                    declaration.database_name
                );
            }
        }
        unique.push(declaration);
    }
    Ok(D1Project {
        root,
        databases: unique,
    })
}

/// A path may name the config itself or the directory holding it; with no
/// path at all, the working directory.
pub(crate) fn resolve_config(given: Option<PathBuf>) -> anyhow::Result<PathBuf> {
    let directory = match given {
        Some(path) if path.is_dir() => path,
        Some(path) if path.exists() => return Ok(path),
        Some(path) => bail!(
            "no Wrangler config or project directory at {}",
            path.display()
        ),
        None => PathBuf::from("."),
    };
    for candidate in ["wrangler.jsonc", "wrangler.json"] {
        let path = directory.join(candidate);
        if path.exists() {
            return Ok(path);
        }
    }
    if directory.join("wrangler.toml").exists() {
        bail!("wrangler.toml is not supported; convert it to wrangler.jsonc");
    }
    bail!(
        "no wrangler.jsonc or wrangler.json in {}",
        directory.display()
    )
}

/// Mark the Secrets Store binding `name` as one that `celld dev` fills from
/// `.dev.vars` or a dotenv file. The value stays out of the deployment, which
/// is written to disk; the node reads the file when it loads the deployment.
fn mark_dev_value(bindings: &mut [Value], name: &str) {
    if let Some(binding) = bindings
        .iter_mut()
        .find(|binding| binding.get("name").and_then(Value::as_str) == Some(name))
    {
        binding["dev_value"] = json!(true);
    }
}

/// The entries of the array-valued config key `key`, each an object with only
/// the `allowed` options.
fn config_entries<'a>(
    object: &'a serde_json::Map<String, Value>,
    key: &str,
    allowed: &[&str],
) -> anyhow::Result<Vec<&'a serde_json::Map<String, Value>>> {
    let entries = match object.get(key) {
        None => return Ok(Vec::new()),
        Some(Value::Array(entries)) => entries,
        Some(_) => bail!("config `{key}` must be an array"),
    };
    entries
        .iter()
        .map(|entry| {
            let entry = entry
                .as_object()
                .ok_or_else(|| anyhow!("each `{key}` entry must be an object"))?;
            if let Some(option) = entry
                .keys()
                .find(|option| !allowed.contains(&option.as_str()))
            {
                bail!("`{key}` sets `{option}`, which is not a supported option");
            }
            Ok(entry)
        })
        .collect()
}

/// The string `field` of an entry of `config_entries`.
fn entry_text<'a>(
    entry: &'a serde_json::Map<String, Value>,
    key: &str,
    field: &str,
) -> anyhow::Result<&'a str> {
    match entry.get(field) {
        None => bail!("a `{key}` entry has no `{field}`"),
        Some(Value::String(text)) => Ok(text.as_str()),
        Some(_) => bail!("`{key}` `{field}` must be a string"),
    }
}

/// The names in the config's `secrets.required`, or `None` when the config
/// lists none.
fn required_secrets(
    object: &serde_json::Map<String, Value>,
) -> anyhow::Result<Option<Vec<String>>> {
    Ok(object
        .get("secrets")
        .map(crate::secrets::parse_required)
        .transpose()?
        .filter(|required| !required.is_empty()))
}

/// The binding name of a config key that declares one env binding and nothing
/// else, as `{ "binding": "NAME" }`. `None` when the key is absent.
fn single_binding<'a>(
    object: &'a serde_json::Map<String, Value>,
    key: &str,
) -> anyhow::Result<Option<&'a str>> {
    let declaration = match object.get(key) {
        None => return Ok(None),
        Some(Value::Object(declaration)) => declaration,
        Some(_) => bail!("config `{key}` must be an object with a `binding` name"),
    };
    if let Some(option) = declaration
        .keys()
        .find(|option| option.as_str() != "binding")
    {
        bail!("`{key}` sets `{option}`, which is not a supported option");
    }
    let binding = match declaration.get("binding") {
        None => bail!("`{key}` has no `binding` name"),
        Some(Value::String(binding)) => binding.as_str(),
        Some(_) => bail!("`{key}` `binding` must be a string"),
    };
    if !valid_binding(binding) {
        bail!("invalid {key} binding name: {binding:?}");
    }
    Ok(Some(binding))
}

fn read_project(
    path: &Path,
    root: &Path,
    overrides: &VarOverrides,
    strict_compat_flags: bool,
) -> anyhow::Result<Project> {
    let source =
        std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let config: Value = serde_json::from_str(&strip_jsonc(&source))
        .with_context(|| format!("parse {}", path.display()))?;
    let object = config
        .as_object()
        .ok_or_else(|| anyhow!("{} is not a JSON object", path.display()))?;

    let unsupported = object
        .keys()
        .filter(|key| !SUPPORTED_KEYS.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        bail!(
            "`celld deploy` does not support these config keys: {}.\n\
             Deploy this project with Wrangler instead, or remove them.",
            unsupported.join(", ")
        );
    }

    let script_name = object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("config has no `name`"))?
        .to_string();
    if !valid_script_name(&script_name) {
        bail!(
            "config `name` must contain 1 to {MAX_SCRIPT_NAME_BYTES} bytes of lowercase \
             ASCII letters, digits, or internal hyphens: {script_name:?}"
        );
    }
    let (compatibility_flags, compatibility_date) = read_compatibility(object)?;
    // Before anything that rejects a flag for its own reason, so that one error
    // lists every flag celld does not run and the warnings print.
    crate::compat_flags::check(
        &compatibility_flags,
        compatibility_date.as_deref(),
        strict_compat_flags,
        object
            .get("main")
            .and_then(Value::as_str)
            .is_some_and(|main| main.ends_with(".py")),
    )?;
    let main = object
        .get("main")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| anyhow!("config `main` must be a string"))
                .and_then(|value| project_relative_path(value, "main"))
        })
        .transpose()?;
    if let Some(main) = &main {
        let entry = root.join(main);
        let metadata = std::fs::symlink_metadata(&entry)
            .with_context(|| format!("inspect entry point {}", entry.display()))?;
        if !metadata.file_type().is_file() {
            bail!("entry point {} is not a regular file", entry.display());
        }
    }
    let no_bundle = match object.get("no_bundle") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => bail!("config `no_bundle` must be a boolean"),
    };
    if no_bundle && main.is_none() {
        bail!("config sets `no_bundle` without `main`");
    }
    let python = main
        .as_deref()
        .filter(|main| main.ends_with(".py"))
        .map(|_| {
            python::check_supported_events(object)?;
            python::python_compat(&compatibility_flags, compatibility_date.as_deref())
        })
        .transpose()?;
    let bundle = read_bundle_config(object)?;
    // `define` and `rules` describe the esbuild run, and `no_bundle` is the
    // absence of one. Accepting both would produce a deployment that silently
    // omits every substitution the config asks for, which is the failure the
    // caller wrote those keys to prevent.
    if no_bundle {
        let ignored: Vec<&str> = ["define", "rules"]
            .into_iter()
            .filter(|key| object.contains_key(*key))
            .collect();
        if !ignored.is_empty() {
            bail!(
                "config sets `no_bundle` with `{}`; those keys only change the \
                 esbuild run, and `no_bundle` does not run esbuild",
                ignored.join("` and `")
            );
        }
    }
    let assets = object
        .get("assets")
        .map(|value| {
            read_asset_project(
                value,
                root,
                &compatibility_flags,
                compatibility_date.as_deref(),
            )
        })
        .transpose()?;
    if main.is_none() && assets.is_none() {
        bail!("config has neither `main` nor `assets`");
    }
    if main.is_none()
        && assets.as_ref().is_some_and(|assets| {
            matches!(
                &assets.config.run_worker_first,
                RunWorkerFirst::Bool(true) | RunWorkerFirst::Routes(_)
            )
        })
    {
        bail!("an asset-only project cannot set `assets.run_worker_first`");
    }

    let mut sqlite_classes = read_sqlite_classes(object)?;
    if let Some(class) = sqlite_classes.iter().find(|class| is_reserved_class(class)) {
        bail!("`{class}` is a runtime class; remove it from `migrations`");
    }
    let crons = read_crons(object)?;
    if !crons.is_empty() && main.is_none() {
        bail!("config sets `triggers.crons` without `main`; a cron trigger needs a `scheduled` handler to call");
    }

    // Wrangler-shaped upload metadata, so a manifest written here and one
    // written by the control plane describe a deployment the same way.
    let mut bindings = Vec::new();
    let mut do_classes = Vec::new();
    for binding in object
        .get("durable_objects")
        .and_then(|value| value.get("bindings"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
    {
        let name = binding
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("durable object binding has no `name`"))?;
        let class_name = binding
            .get("class_name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("durable object binding {name} has no `class_name`"))?;
        // The binding names the class of this script only: the runtime
        // resolves a class in the script that declares it, so a binding to
        // another script's class would silently reach this script's namespace.
        match binding.get("script_name") {
            None => {}
            Some(Value::String(script)) if *script == script_name => {}
            Some(Value::String(script)) => bail!(
                "durable object binding {name} sets `script_name` {script:?}; celld binds \
                 a Durable Object class only in the script that exports it"
            ),
            Some(_) => bail!("durable object binding {name} `script_name` must be a string"),
        }
        do_classes.push(class_name.to_string());
        bindings.push(json!({
            "type": "durable_object_namespace",
            "name": name,
            "class_name": class_name,
        }));
    }
    let services = match object.get("services") {
        None => &[][..],
        Some(Value::Array(services)) => services.as_slice(),
        Some(_) => bail!("config `services` must be an array"),
    };
    let mut service_count = 0_usize;
    for service in services {
        let binding = service
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("service binding has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid service binding name: {binding:?}");
        }
        let target = service
            .get("service")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("service binding {binding} has no `service`"))?;
        let entrypoint = service
            .get("entrypoint")
            .map(|value| {
                value.as_str().ok_or_else(|| {
                    anyhow!("service binding {binding} `entrypoint` must be a string")
                })
            })
            .transpose()?;
        let mut encoded = json!({
            "type": "service",
            "name": binding,
            "service": target,
        });
        if let Some(entrypoint) = entrypoint {
            encoded["entrypoint"] = json!(entrypoint);
        }
        bindings.push(encoded);
        service_count += 1;
    }
    let tail_consumers = read_tail_consumers(object, &script_name)?;
    let d1_databases = match object.get("d1_databases") {
        None => &[][..],
        Some(Value::Array(databases)) => databases.as_slice(),
        Some(_) => bail!("config `d1_databases` must be an array"),
    };
    // The reserved class must be refused whether or not the project declares
    // any `d1_databases`: the harness registers its own `__D1Database` class
    // in every isolate, so a durable_objects binding naming it would silently
    // resolve to the D1 database cell instead of the user's class.
    // The class of the cron cells is not in that predicate, but a class can be
    // exported under any string, and its objects would be taken for schedules.
    if let Some(class) = do_classes
        .iter()
        .find(|class| is_reserved_class(class) || *class == celld_logic::cron::RESERVED_CLASS)
    {
        bail!("`{class}` is a runtime class; rename the Durable Object class");
    }
    for database in d1_databases {
        let binding = database
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("d1 database has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid d1 binding name: {binding:?}");
        }
        let database_name = database
            .get("database_name")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow!("d1 binding {binding} has no `database_name`; celld uses the name to select the database from the CLI")
            })?;
        if database_name.is_empty() {
            bail!("d1 binding {binding} has an empty `database_name`");
        }
        let mut encoded = json!({
            "type": "d1",
            "name": binding,
            "database_name": database_name,
        });
        if let Some(database_id) = database.get("database_id") {
            let database_id = database_id
                .as_str()
                .filter(|database_id| !database_id.is_empty())
                .ok_or_else(|| anyhow!("d1 binding {binding} has an invalid `database_id`"))?;
            encoded["database_id"] = json!(database_id);
        }
        bindings.push(encoded);
    }
    if !d1_databases.is_empty() {
        // A D1 database is a cell of a runtime-supplied class. Declaring it
        // here is what registers its namespace key and marks it SQLite-backed;
        // it is never a worker export, so it stays out of `ctx.exports`.
        do_classes.push(D1_CLASS.to_string());
        sqlite_classes.push(D1_CLASS.to_string());
    }
    let kv_namespaces = match object.get("kv_namespaces") {
        None => &[][..],
        Some(Value::Array(namespaces)) => namespaces.as_slice(),
        Some(_) => bail!("config `kv_namespaces` must be an array"),
    };
    let mut kv_ids = BTreeSet::new();
    for namespace in kv_namespaces {
        // Every key celld does not model stops the deploy, per the loud-gap
        // rule. `preview_id` is the exception and is accepted below: it selects
        // a different namespace under `wrangler dev`, which celld does not run,
        // so ignoring it costs a developer nothing at deploy time.
        let unsupported = namespace
            .as_object()
            .map(|object| {
                object
                    .keys()
                    .filter(|key| !matches!(key.as_str(), "binding" | "id" | "preview_id"))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if let Some(key) = unsupported.first() {
            bail!(
                "kv namespace declares `{key}`, which celld does not model; \
                 celld models `binding`, `id`, and `preview_id`"
            );
        }
        let binding = namespace
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("kv namespace has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid kv binding name: {binding:?}");
        }
        // `id` is the namespace identity, verbatim, and celld invents no
        // `namespace_name` key beside it. Upstream's `kv_namespaces` carries no
        // human-readable name at all -- only `binding`, `id` and `preview_id` --
        // and celld's accepted configuration is a strict subset of Wrangler's:
        // a key celld accepts and Wrangler diagnoses would make the file
        // unportable, which is the one property the deploy story rests on. A
        // project ported from Cloudflare therefore keeps its hex id and works;
        // a project that was never there writes a readable string.
        let id = namespace.get("id").and_then(Value::as_str).ok_or_else(|| {
            anyhow!(
                "kv binding {binding} has no `id`; celld uses the id as the \
                     namespace identity, so any stable string serves"
            )
        })?;
        if id.is_empty() {
            bail!("kv binding {binding} has an empty `id`");
        }
        // The id becomes a cell name and therefore a path component and an
        // object-store key, so it answers to the same charset fence every cell
        // scope does rather than to a looser one invented here.
        if !celld_logic::cell::valid_cell_scope(id) {
            bail!(
                "kv binding {binding} has an `id` that cannot name a cell: {id:?}; \
                 use ASCII letters, digits, and `_ - . : $`"
            );
        }
        if !kv_ids.insert(id.to_string()) {
            bail!("duplicate kv namespace id: {id:?}");
        }
        bindings.push(json!({
            "type": "kv",
            "name": binding,
            "id": id,
        }));
    }
    if !kv_namespaces.is_empty() {
        // A KV namespace is a cell of a runtime-supplied class, declared here
        // so its namespace key is minted and its cells are SQLite-backed. Like
        // D1's, it is never a worker export and stays out of `ctx.exports`.
        do_classes.push(KV_CLASS.to_string());
        sqlite_classes.push(KV_CLASS.to_string());
    }
    let queues = match object.get("queues") {
        None => None,
        Some(Value::Object(queues)) => Some(queues),
        Some(_) => bail!("config `queues` must be an object"),
    };
    if let Some(key) = queues
        .into_iter()
        .flat_map(|queues| queues.keys())
        .find(|key| !matches!(key.as_str(), "producers" | "consumers"))
    {
        bail!("config `queues` declares `{key}`, which celld does not model");
    }
    let queue_producers = match queues.and_then(|queues| queues.get("producers")) {
        None => &[][..],
        Some(Value::Array(producers)) => producers.as_slice(),
        Some(_) => bail!("config `queues.producers` must be an array"),
    };
    for producer in queue_producers {
        reject_queue_keys(
            producer,
            &["binding", "queue", "delivery_delay"],
            "producer",
        )?;
        let binding = producer
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("queue producer has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid queue binding name: {binding:?}");
        }
        let queue = queue_name(producer, "producer")?;
        let delivery_delay = optional_queue_u32(producer, "delivery_delay")?.unwrap_or(0);
        if delivery_delay > celld_logic::queue::MAX_DELAY_SECONDS {
            bail!("queue producer delivery_delay must be between 0 and 86400 seconds");
        }
        let mut encoded = json!({
            "type": "queue",
            "name": binding,
            "queue": queue,
        });
        if producer.get("delivery_delay").is_some() {
            encoded["delivery_delay"] = json!(delivery_delay);
        }
        bindings.push(encoded);
    }
    let queue_consumers_raw = match queues.and_then(|queues| queues.get("consumers")) {
        None => &[][..],
        Some(Value::Array(consumers)) => consumers.as_slice(),
        Some(_) => bail!("config `queues.consumers` must be an array"),
    };
    let mut queue_consumers = Vec::new();
    let mut consumed_queues = BTreeSet::new();
    for consumer in queue_consumers_raw {
        if consumer.get("script_name").is_some() {
            bail!("queue consumer declares `script_name`; celld attaches it to the current script");
        }
        reject_queue_keys(
            consumer,
            &[
                "queue",
                "max_batch_size",
                "max_batch_timeout",
                "max_retries",
                "dead_letter_queue",
                "max_concurrency",
                "retry_delay",
            ],
            "consumer",
        )?;
        let queue = queue_name(consumer, "consumer")?.to_string();
        if !consumed_queues.insert(queue.clone()) {
            bail!("duplicate queue consumer: {queue:?}");
        }
        let dead_letter_queue = consumer
            .get("dead_letter_queue")
            .map(|value| {
                let name = value
                    .as_str()
                    .ok_or_else(|| anyhow!("queue consumer dead_letter_queue must be a string"))?;
                validate_queue_name(name, "dead-letter queue")?;
                anyhow::ensure!(
                    name != queue,
                    "a queue cannot use itself as its dead-letter queue"
                );
                Ok::<_, anyhow::Error>(name.to_string())
            })
            .transpose()?;
        let config = QueueConsumerConfig {
            queue,
            max_batch_size: optional_queue_u16(consumer, "max_batch_size")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_BATCH_SIZE),
            max_batch_timeout: optional_queue_u16(consumer, "max_batch_timeout")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_BATCH_TIMEOUT_SECONDS),
            max_retries: optional_queue_u16(consumer, "max_retries")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_RETRIES),
            dead_letter_queue,
            max_concurrency: optional_queue_u16(consumer, "max_concurrency")?,
            retry_delay: optional_queue_u32(consumer, "retry_delay")?,
        };
        celld_logic::queue::validate_config(&celld_logic::queue::QueueConfig {
            max_batch_size: config.max_batch_size,
            max_batch_timeout_seconds: config.max_batch_timeout,
            max_retries: config.max_retries,
            max_concurrency: config.max_concurrency,
            delivery_delay_seconds: 0,
            retry_delay_seconds: config.retry_delay,
        })
        .map_err(anyhow::Error::new)?;
        queue_consumers.push(config);
    }
    if !queue_producers.is_empty() || !queue_consumers.is_empty() {
        if !queue_consumers.is_empty() && main.is_none() {
            bail!("config declares a queue consumer without `main`; a consumer needs a Worker module with a queue handler");
        }
        do_classes.push(QUEUE_CLASS.to_string());
        sqlite_classes.push(QUEUE_CLASS.to_string());
    }
    let ratelimits = ratelimit::read_ratelimits(object.get("ratelimits"))?;
    bindings.extend(ratelimits.iter().cloned());
    if !ratelimits.is_empty() {
        // A namespace is a cell of a runtime-supplied class, like KV's, and
        // stays out of `ctx.exports`.
        do_classes.push(RATELIMIT_CLASS.to_string());
        sqlite_classes.push(RATELIMIT_CLASS.to_string());
    }
    // A `send_email` binding is a host-side call into the node's SMTP relay: no
    // cell and no class, only the restrictions the manifest carries.
    let send_emails = send_email::read_send_email(object)?;
    let declared_send_email = !send_emails.is_empty();
    bindings.extend(send_emails);
    let workflows = match object.get("workflows") {
        None => &[][..],
        Some(Value::Array(workflows)) => workflows.as_slice(),
        Some(_) => bail!("config `workflows` must be an array"),
    };
    let mut workflow_names = BTreeSet::new();
    for workflow in workflows {
        // Any key celld does not model stops the deploy, per the loud-gap
        // rule: an unread knob (`schedules` is the notable one) must be a
        // refusal, never a workflow that silently lacks the behavior it
        // declares.
        let unsupported = workflow
            .as_object()
            .map(|object| {
                object
                    .keys()
                    .filter(|key| {
                        !matches!(
                            key.as_str(),
                            "name" | "binding" | "class_name" | "script_name"
                        )
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if !unsupported.is_empty() {
            bail!(
                "`celld deploy` does not support these workflow keys: {}.\n\
                 celld models `name`, `binding`, `class_name`, and `script_name`; \
                 remove the rest (`schedules` included).",
                unsupported.join(", ")
            );
        }
        let binding = workflow
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("workflow has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid workflow binding name: {binding:?}");
        }
        let workflow_name = workflow
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("workflow binding {binding} has no `name`"))?;
        if !valid_resource_name(workflow_name) {
            bail!(
                "invalid workflow name {workflow_name:?}: use letters, digits, `-` and `_` \
                 (not starting with `-`), at most 64 characters"
            );
        }
        if !workflow_names.insert(workflow_name.to_string()) {
            bail!("duplicate workflow name: {workflow_name:?}");
        }
        let class_name = workflow
            .get("class_name")
            .and_then(Value::as_str)
            .filter(|class| !class.is_empty())
            .ok_or_else(|| anyhow!("workflow binding {binding} has no `class_name`"))?;
        if is_reserved_class(class_name) {
            bail!(
                "workflow {workflow_name:?} names the reserved class {class_name:?} as its \
                 `class_name`; export a WorkflowEntrypoint subclass of your own"
            );
        }
        if let Some(script) = workflow.get("script_name").and_then(Value::as_str) {
            if script != script_name {
                bail!(
                    "workflow {workflow_name:?} sets `script_name` {script:?}; celld runs a \
                     workflow only in the script that declares it"
                );
            }
        }
        bindings.push(json!({
            "type": "workflow",
            "name": binding,
            "workflow_name": workflow_name,
            "class_name": class_name,
        }));
    }
    if !workflows.is_empty() {
        if main.is_none() {
            bail!("config declares `workflows` without `main`; a workflow needs a Worker module to export its class");
        }
        do_classes.push(workflow_class(&script_name));
        sqlite_classes.push(workflow_class(&script_name));
    }
    let r2_buckets = match object.get("r2_buckets") {
        None => &[][..],
        Some(Value::Array(buckets)) => buckets.as_slice(),
        Some(_) => bail!("config `r2_buckets` must be an array"),
    };
    let mut r2_binding_names = BTreeSet::new();
    let mut r2_bucket_names = BTreeSet::new();
    for bucket in r2_buckets {
        let binding = bucket
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("r2 bucket has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid r2 binding name: {binding:?}");
        }
        if !r2_binding_names.insert(binding.to_string()) {
            bail!("duplicate r2 binding name: {binding:?}");
        }
        let bucket_name = bucket
            .get("bucket_name")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow!("r2 binding {binding} has no `bucket_name`; celld uses the name to place the bucket's keys in the fleet bucket")
            })?;
        if !valid_resource_name(bucket_name) {
            bail!(
                "invalid r2 bucket name {bucket_name:?}: use letters, digits, `-` and `_` \
                 (not starting with `-`), at most 64 characters"
            );
        }
        if !r2_bucket_names.insert(bucket_name.to_string()) {
            bail!("two r2 bindings name the same bucket: {bucket_name:?}");
        }
        // Cloudflare scopes a jurisdiction to an account's R2; celld has
        // neither, and silently ignoring it would put the keys somewhere
        // the operator did not ask for.
        if bucket.get("jurisdiction").is_some() {
            bail!("r2 binding {binding} sets `jurisdiction`, which celld does not have");
        }
        bindings.push(json!({
            "type": "r2_bucket",
            "name": binding,
            "bucket_name": bucket_name,
        }));
    }
    // `worker_loaders` is how a Dynamic Workers project asks for a Worker
    // Loader. workerd declares the loaders in a `List(Binding)`, so a config
    // can name more than one, and each one holds its own cache of the Workers
    // it loaded. Two loaders are therefore two cache namespaces and not a
    // duplicate of one namespace, so celld binds every entry. The shared
    // binding-name check below refuses two entries that carry the same name.
    let worker_loaders = match object.get("worker_loaders") {
        None => &[][..],
        Some(Value::Array(loaders)) => loaders.as_slice(),
        Some(_) => bail!("config `worker_loaders` must be an array"),
    };
    for loader in worker_loaders {
        let Value::Object(loader) = loader else {
            bail!("worker loader must be an object with a `binding` name");
        };
        let binding = match loader.get("binding") {
            None => bail!("worker loader has no `binding` name"),
            Some(Value::String(binding)) => binding.as_str(),
            Some(_) => bail!("worker loader `binding` must be a string"),
        };
        if !valid_binding(binding) {
            bail!("invalid worker loader binding name: {binding:?}");
        }
        // Wrangler's worker_loaders entries contain only a binding name.
        // Resource limits and tail Fetchers belong to WorkerCode, because the
        // loader can create Workers with different limits and tail targets.
        // Refuse misplaced options instead of deploying without their effect.
        for key in loader.keys() {
            if key != "binding" {
                match key.as_str() {
                    "limits" => bail!("worker loader {binding} sets `limits`; set limits in WorkerCode or getEntrypoint()"),
                    "tails" => bail!("worker loader {binding} sets `tails`; set tails in WorkerCode"),
                    "allowExperimental" => bail!("worker loader {binding} sets `allowExperimental`, which celld does not support"),
                    _ => bail!("worker loader {binding} sets `{key}`, which is not a supported worker_loaders option"),
                }
            }
        }
        bindings.push(json!({
            "type": "worker_loader",
            "name": binding,
        }));
    }
    // `version_metadata` names one env binding that reports the deployment's
    // id, tag and creation time. The values come from the manifest at load
    // time; the config carries only the name.
    let version_metadata = single_binding(object, "version_metadata")?;
    let declared_version_metadata = version_metadata.is_some();
    if let Some(binding) = version_metadata {
        bindings.push(json!({
            "type": "version_metadata",
            "name": binding,
        }));
    }
    // `secrets_store_secrets` binds one secret of a Secrets Store. The config
    // keeps Cloudflare's `store_id` and `secret_name`; the value comes from
    // the store in the fleet bucket (`celld secret put --store`), or from
    // `.dev.vars` under the binding name in `celld dev`.
    let mut secret_store_bindings = BTreeSet::new();
    for entry in config_entries(
        object,
        "secrets_store_secrets",
        &["binding", "store_id", "secret_name"],
    )? {
        let text = |field| entry_text(entry, "secrets_store_secrets", field);
        let binding = text("binding")?;
        let store_id = text("store_id")?;
        let secret_name = text("secret_name")?;
        if !valid_binding(binding) {
            bail!("invalid secrets_store_secrets binding name: {binding:?}");
        }
        if !valid_resource_name(store_id) {
            bail!(
                "invalid secrets store id {store_id:?}: use letters, digits, `-` and `_`, \
                 at most 64 characters"
            );
        }
        if !valid_resource_name(secret_name) {
            bail!(
                "invalid secrets store secret name {secret_name:?}: use letters, digits, \
                 `-` and `_`, at most 64 characters"
            );
        }
        secret_store_bindings.insert(binding.to_string());
        bindings.push(json!({
            "type": crate::secrets::STORE_BINDING_TYPE,
            "name": binding,
            "store_id": store_id,
            "secret_name": secret_name,
        }));
    }
    // `hyperdrive` binds the operator's own database. The config keeps
    // Cloudflare's `binding` and `id`; the connection string comes from a
    // secret of the script (`celld secret put HYPERDRIVE_<BINDING>`), or in
    // `celld dev` from `localConnectionString` or the local variable.
    let mut hyperdrive_bindings = BTreeSet::new();
    let mut hyperdrive_local = BTreeMap::new();
    for entry in config_entries(
        object,
        "hyperdrive",
        &["binding", "id", "localConnectionString"],
    )? {
        let text = |field| entry_text(entry, "hyperdrive", field);
        let binding = text("binding")?;
        let id = text("id")?;
        if !valid_binding(binding) {
            bail!("invalid hyperdrive binding name: {binding:?}");
        }
        if !valid_resource_name(id) {
            bail!(
                "invalid hyperdrive id {id:?}: use letters, digits, `-` and `_`, \
                 at most 64 characters"
            );
        }
        if let Some(local) = entry.get("localConnectionString") {
            let local = local
                .as_str()
                .ok_or_else(|| anyhow!("`hyperdrive` `localConnectionString` must be a string"))?;
            hyperdrive_local.insert(binding.to_string(), local.to_string());
        }
        hyperdrive_bindings.insert(binding.to_string());
        bindings.push(json!({
            "type": crate::hyperdrive::BINDING_TYPE,
            "name": binding,
            "id": id,
        }));
    }
    // `ai` names one env binding for Workers AI. The endpoint, key and model
    // map belong to the node, so the config carries only the name.
    let ai = single_binding(object, "ai")?;
    let declared_ai = ai.is_some();
    if let Some(binding) = ai {
        bindings.push(json!({
            "type": "ai",
            "name": binding,
        }));
    }
    let mut vars = BTreeMap::new();
    match object.get("vars") {
        None => {}
        Some(Value::Object(object)) => {
            for (name, value) in object {
                let value = value
                    .as_str()
                    .ok_or_else(|| anyhow!("var binding {name} must be a string"))?;
                vars.insert(name.as_str(), value);
            }
        }
        Some(_) => bail!("config `vars` must be an object"),
    }
    // The local variables of the Hyperdrive bindings are not Worker variables;
    // the node reads them when it loads the deployment.
    let hyperdrive_locals = hyperdrive_bindings
        .iter()
        .map(|binding| crate::hyperdrive::local_variable(binding))
        .collect::<BTreeSet<_>>();
    // An asset-only project has no Worker to hand a variable to, so a
    // `.dev.vars` or `.env` beside it is residue, not a binding the guard below
    // should refuse in the config's name.
    let declared_vars = !vars.is_empty();
    let config_vars = vars
        .keys()
        .map(|name| name.to_string())
        .collect::<BTreeSet<_>>();
    let required_secrets = required_secrets(object)?;
    if main.is_none() && required_secrets.is_some() {
        bail!("an asset-only project cannot require secrets");
    }
    // `celld dev` reads a listed key from `.dev.vars` or the dotenv files, and
    // warns for each one they lack. Only the entries that become plain `env`
    // variables are limited to the list: a Secrets Store or Hyperdrive dev
    // value is not an env secret and passes untouched.
    let for_dev = !matches!(overrides, VarOverrides::None);
    if let (Some(required), VarOverrides::DevVars(entries) | VarOverrides::DotEnv(entries)) =
        (&required_secrets, overrides)
    {
        for name in required.iter().filter(|name| !entries.contains_key(*name)) {
            note!(
                "warning: `secrets.required` lists {name}, which .dev.vars and the dotenv \
                 files do not set"
            );
        }
    }
    let plain_var = |name: &str| {
        required_secrets
            .as_ref()
            .is_none_or(|required| required.iter().any(|listed| listed == name))
    };
    if main.is_some() {
        match overrides {
            VarOverrides::None => {}
            VarOverrides::DevVars(entries) => {
                for (name, value) in entries {
                    if secret_store_bindings.contains(name) {
                        mark_dev_value(&mut bindings, name);
                    } else if !hyperdrive_locals.contains(name) && plain_var(name) {
                        vars.insert(name.as_str(), value.as_str());
                    }
                }
            }
            VarOverrides::DotEnv(entries) => {
                // A config var of the same name is the override the entry
                // exists for, and so is a Secrets Store binding's value;
                // every other binding owns its name.
                let taken = bindings
                    .iter()
                    .filter(|binding| {
                        binding.get("type").and_then(Value::as_str)
                            != Some(crate::secrets::STORE_BINDING_TYPE)
                    })
                    .filter_map(|binding| binding.get("name").and_then(Value::as_str))
                    .chain(
                        assets
                            .as_ref()
                            .and_then(|assets| assets.config.binding.as_deref()),
                    )
                    .collect::<BTreeSet<_>>();
                let mut store_values = Vec::new();
                for (name, value) in entries {
                    if !valid_binding(name) {
                        note!("warning: skipped the dotenv entry {name:?}, which is not a valid binding name");
                    } else if secret_store_bindings.contains(name) {
                        store_values.push(name);
                    } else if !hyperdrive_locals.contains(name) && plain_var(name) {
                        if taken.contains(name.as_str()) {
                            note!("warning: skipped the dotenv entry {name:?}, whose name another binding uses");
                        } else {
                            vars.insert(name, value);
                        }
                    }
                }
                for name in store_values {
                    mark_dev_value(&mut bindings, name);
                }
            }
        }
    }
    // `celld dev` fills a Hyperdrive binding locally. The mark tells the node
    // to look. The string itself, `localConnectionString` included, stays out
    // of the deployment, which is written to disk; the node reads it from the
    // config at each load.
    if let (true, VarOverrides::DevVars(entries) | VarOverrides::DotEnv(entries)) =
        (main.is_some(), overrides)
    {
        for binding in &hyperdrive_bindings {
            let variable = crate::hyperdrive::local_variable(binding);
            // An empty value is no source: the node ignores it, so the deploy
            // must still ask for the secret.
            let local = hyperdrive_local
                .get(binding)
                .filter(|local| !local.is_empty());
            if local.is_some()
                || std::env::var_os(&variable).is_some_and(|value| !value.is_empty())
                || entries
                    .get(&variable)
                    .is_some_and(|value| !value.is_empty())
            {
                mark_dev_value(&mut bindings, binding);
            }
        }
    }
    for (name, value) in &vars {
        if !valid_binding(name) {
            bail!("invalid var binding name: {name:?}");
        }
        bindings.push(json!({
            "type": "plain_text",
            "name": name,
            "text": value,
        }));
    }
    if main.is_none()
        && (!do_classes.is_empty()
            || !sqlite_classes.is_empty()
            || service_count > 0
            || declared_vars
            || declared_version_metadata
            || !secret_store_bindings.is_empty()
            || !hyperdrive_bindings.is_empty()
            || declared_ai
            || !r2_binding_names.is_empty()
            || !worker_loaders.is_empty()
            || declared_send_email)
    {
        bail!("an asset-only project cannot declare Worker bindings");
    }
    if let Some(binding) = assets
        .as_ref()
        .and_then(|assets| assets.config.binding.as_ref())
    {
        bindings.push(json!({
            "type": "assets",
            "name": binding,
        }));
    }
    // build_env installs every binding into one JavaScript object. Validate
    // that structural invariant once here, after every binding source has
    // contributed, so a new binding kind cannot silently shadow an old one.
    for binding in &bindings {
        let name = binding.get("name").and_then(Value::as_str).unwrap_or("");
        let kind = binding.get("type").and_then(Value::as_str).unwrap_or("");
        check_env_name(name).map_err(|error| anyhow!("a {kind} binding: {error}"))?;
    }
    // The secret of a Hyperdrive binding is not an `env` name, so no binding
    // may take it: the secret could never be put.
    for binding in &hyperdrive_bindings {
        let secret = crate::hyperdrive::secret_name(binding);
        if bindings
            .iter()
            .any(|other| other.get("name").and_then(Value::as_str) == Some(secret.as_str()))
        {
            bail!(
                "hyperdrive binding {binding} takes its connection string from the secret \
                 {secret}, so no var or binding may be named {secret}; rename it"
            );
        }
    }
    crate::secrets::ensure_unique_binding_names(&bindings)?;
    let mut metadata = Map::new();
    if main.is_some() {
        metadata.insert("main_module".into(), json!("index.js"));
    }
    if let Some(assets) = &assets {
        metadata.insert("assets".into(), assets.raw_metadata.clone());
    }
    if let Some(date) = object.get("compatibility_date") {
        metadata.insert("compatibility_date".into(), date.clone());
    }
    if let Some(flags) = object.get("compatibility_flags") {
        metadata.insert("compatibility_flags".into(), flags.clone());
    }
    // A deploy refuses, and a node refuses to load, a script that lacks a
    // listed secret. `celld dev` takes the values from `.dev.vars` instead and
    // only warns, so its deployment does not carry the requirement. Part of
    // the version, like the compatibility flags: a changed list is a new one.
    if let (Some(required), false) = (&required_secrets, for_dev) {
        metadata.insert("secrets".into(), json!({ "required": required }));
    }
    metadata.insert("bindings".into(), Value::Array(bindings));
    if !tail_consumers.is_empty() {
        // Part of the deployment identity, and the list `fleet` loads from.
        metadata.insert(
            "tail_consumers".into(),
            Value::Array(
                tail_consumers
                    .iter()
                    .map(|service| json!({ "service": service }))
                    .collect(),
            ),
        );
    }
    if !queue_consumers.is_empty() {
        // Include consumer policy in deployment identity. The typed manifest
        // field below is the runtime contract; this copy keeps a settings-only
        // deploy from reusing the previous code-and-bindings version.
        metadata.insert("queue_consumers".into(), json!(queue_consumers));
    }
    if !sqlite_classes.is_empty() {
        metadata.insert(
            "migrations".into(),
            json!({ "new_sqlite_classes": sqlite_classes }),
        );
    }

    let containers = read_containers(object, &do_classes, &sqlite_classes)?;
    let metadata = Value::Object(metadata);
    // A secret is bound as `env.NAME`, so a var or binding of the same name
    // would shadow it. A dev build does not carry the requirement, but checks
    // it all the same, ignoring the vars that `.dev.vars` made of the listed
    // names: those are the secrets themselves.
    match (&required_secrets, for_dev) {
        (Some(required), true) => {
            let mut checked = metadata.clone();
            if let Some(bindings) = checked["bindings"].as_array_mut() {
                bindings.retain(|binding| {
                    let name = binding["name"].as_str().unwrap_or("");
                    binding["type"] != "plain_text"
                        || !required.iter().any(|listed| listed == name)
                        || config_vars.contains(name)
                });
            }
            crate::secrets::ensure_not_shadowed(&required.iter().cloned().collect(), &checked)?;
        }
        _ => crate::secrets::ensure_required_unshadowed(&metadata)?,
    }
    Ok(Project {
        script_name,
        no_bundle,
        entry: main,
        bundle,
        assets,
        metadata,
        compatibility_flags,
        compatibility_date,
        do_classes,
        sqlite_classes,
        crons,
        has_workflows: !workflows.is_empty(),
        has_kv: !kv_namespaces.is_empty(),
        has_queues: !queue_producers.is_empty() || !queue_consumers.is_empty(),
        has_ratelimits: !ratelimits.is_empty(),
        queue_consumers,
        has_r2: !r2_buckets.is_empty(),
        containers,
        python,
    })
}

/// The config's `compatibility_flags` and `compatibility_date`.
fn read_compatibility(
    object: &Map<String, Value>,
) -> anyhow::Result<(Vec<String>, Option<String>)> {
    let flags = match object.get("compatibility_flags") {
        None => Vec::new(),
        Some(Value::Array(flags)) => flags
            .iter()
            .map(|flag| {
                flag.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("compatibility flags must be strings"))
            })
            .collect::<anyhow::Result<_>>()?,
        Some(_) => bail!("config `compatibility_flags` must be an array"),
    };
    let date = match object.get("compatibility_date") {
        None => None,
        Some(Value::String(date)) => {
            // Dates are compared as text, which orders only the canonical form.
            let canonical = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")
                .is_ok_and(|parsed| parsed.format("%Y-%m-%d").to_string() == *date);
            if !canonical {
                bail!("config `compatibility_date` {date:?} must be a real date as YYYY-MM-DD");
            }
            Some(date.clone())
        }
        Some(_) => bail!("config `compatibility_date` must be a string"),
    };
    Ok((flags, date))
}

/// The config's `define` and `rules`, as esbuild arguments.
///
/// Wrangler owns the spelling of both keys, so celld reads them as written
/// rather than inventing a celld-only escape hatch: a project keeps one
/// config, and a later move back to Wrangler bundles the same way.
fn read_bundle_config(object: &Map<String, Value>) -> anyhow::Result<BundleConfig> {
    let mut bundle = BundleConfig::default();
    match object.get("define") {
        None => {}
        Some(Value::Object(entries)) => {
            for (key, value) in entries {
                let Some(value) = value.as_str() else {
                    bail!("config `define` value for {key:?} must be a string");
                };
                // esbuild takes one `--define:KEY=VALUE` argument and splits
                // it at the first `=`. A key carrying `=` would move that
                // split and define a different name than the config names,
                // and a key carrying whitespace or a control character cannot
                // be a JavaScript reference at all.
                if key.is_empty()
                    || key.contains('=')
                    || key.chars().any(|c| c.is_whitespace() || c.is_control())
                {
                    bail!("invalid `define` key: {key:?}");
                }
                bundle.define.insert(key.clone(), value.to_string());
            }
        }
        Some(_) => bail!("config `define` must be an object"),
    }
    let rules = match object.get("rules") {
        None => &[][..],
        Some(Value::Array(rules)) => rules.as_slice(),
        Some(_) => bail!("config `rules` must be an array"),
    };
    for rule in rules {
        let Value::Object(rule) = rule else {
            bail!("module rule must be an object with a `type` and `globs`");
        };
        for key in rule.keys() {
            if !matches!(key.as_str(), "type" | "globs") {
                bail!("module rule sets `{key}`, which celld does not have");
            }
        }
        let Some(rule_type) = rule.get("type").and_then(Value::as_str) else {
            bail!("module rule has no `type` string");
        };
        let loader = match rule_type {
            "Text" => Loader::Text,
            "Data" => Loader::Binary,
            "CompiledWasm" => Loader::Copy,
            other => bail!(
                "module rule type {other:?} is not supported; celld supports \
                 Text, Data, and CompiledWasm"
            ),
        };
        let Some(Value::Array(globs)) = rule.get("globs") else {
            bail!("module rule {rule_type} must have a `globs` array");
        };
        if globs.is_empty() {
            bail!("module rule {rule_type} has no globs");
        }
        for glob in globs {
            let Some(glob) = glob.as_str() else {
                bail!("module rule glob must be a string");
            };
            let extension = rule_extension(glob)?;
            // Two rules that claim one extension have no single answer, and
            // picking either silently loads half the files the config lists
            // the wrong way.
            if let Some(previous) = bundle.loaders.insert(extension.clone(), loader) {
                if previous != loader {
                    bail!(
                        "two module rules claim {extension:?}: {} and {}",
                        previous.rule_type(),
                        loader.rule_type()
                    );
                }
            }
        }
    }
    Ok(bundle)
}

/// The file extension a Wrangler module glob selects.
///
/// esbuild chooses a loader by extension, and Wrangler chooses one by glob, so
/// only a glob that is exactly an extension match crosses that gap. celld
/// refuses every other glob rather than load a different set of files than the
/// config asks for.
fn rule_extension(glob: &str) -> anyhow::Result<String> {
    let extension = glob
        .strip_prefix("**/*")
        .or_else(|| glob.strip_prefix('*'))
        .filter(|extension| {
            extension.strip_prefix('.').is_some_and(|name| {
                !name.is_empty() && !name.contains(['*', '?', '.', '/', '\\', '[', '{'])
            })
        })
        .ok_or_else(|| {
            anyhow!(
                "module rule glob {glob:?} is not an extension match; celld \
                 supports a glob of the form `**/*.ext`"
            )
        })?;
    Ok(extension.to_string())
}

/// The config's `containers[]`. Each entry attaches a container to one
/// SQLite-backed Durable Object class of this Worker, which is what
/// Cloudflare requires too.
fn read_containers(
    object: &Map<String, Value>,
    do_classes: &[String],
    sqlite_classes: &[String],
) -> anyhow::Result<Vec<ContainerDecl>> {
    let Some(value) = object.get("containers") else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| anyhow!("config `containers` must be an array"))?;
    let mut declared: Vec<ContainerDecl> = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        let entry = entry
            .as_object()
            .ok_or_else(|| anyhow!("config `containers[{index}]` must be an object"))?;
        if let Some(key) = entry.keys().find(|key| {
            !matches!(
                key.as_str(),
                "class_name"
                    | "image"
                    | "images"
                    | "name"
                    | "instance_type"
                    | "max_instances"
                    | "runtime"
            )
        }) {
            bail!("config `containers[{index}]` declares `{key}`, which celld does not model");
        }
        let class_name = entry
            .get("class_name")
            .and_then(Value::as_str)
            .filter(|class| !class.is_empty())
            .ok_or_else(|| anyhow!("config `containers[{index}].class_name` must be a string"))?;
        if !do_classes.iter().any(|class| class == class_name) {
            bail!(
                "config `containers[{index}].class_name` {class_name:?} is not a Durable Object \
                 class of this Worker; declare it in `durable_objects.bindings`"
            );
        }
        if !sqlite_classes.iter().any(|class| class == class_name) {
            bail!(
                "config `containers[{index}].class_name` {class_name:?} must be SQLite-backed; \
                 add it to `migrations[].new_sqlite_classes`"
            );
        }
        if declared.iter().any(|decl| decl.class_name == class_name) {
            bail!("config `containers` names class {class_name:?} twice");
        }
        let image = entry
            .get("image")
            .and_then(Value::as_str)
            .filter(|image| !image.is_empty())
            .ok_or_else(|| anyhow!("config `containers[{index}].image` must be a string"))?;
        let images = read_container_images(entry.get("images"), index)?;
        let name = entry
            .get("name")
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("config `containers[{index}].name` must be a string"))
            })
            .transpose()?;
        let instance_type = entry
            .get("instance_type")
            .map(|value| {
                let name = value.as_str().ok_or_else(|| {
                    anyhow!("config `containers[{index}].instance_type` must be a string")
                })?;
                if crate::container::instance_resources(name).is_none() {
                    bail!(
                        "config `containers[{index}].instance_type` {name:?} is not an instance type"
                    );
                }
                Ok(name.to_string())
            })
            .transpose()?;
        let max_instances = entry
            .get("max_instances")
            .map(|value| {
                value.as_u64().ok_or_else(|| {
                    anyhow!(
                        "config `containers[{index}].max_instances` must be a non-negative integer"
                    )
                })
            })
            .transpose()?;
        let runtime = entry
            .get("runtime")
            .map(|value| {
                value
                    .as_str()
                    .filter(|runtime| !runtime.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| {
                        anyhow!(
                            "config `containers[{index}].runtime` must be a non-empty string, \
                             the name of an OCI runtime the node's daemon has, such as `runsc`"
                        )
                    })
            })
            .transpose()?;
        declared.push(ContainerDecl {
            class_name: class_name.to_string(),
            image: image.to_string(),
            images,
            name,
            instance_type,
            max_instances,
            runtime,
        });
    }
    Ok(declared)
}

/// `containers[].images`: the images beside `image` that `start({ image })`
/// can name. A name is what a Worker passes, so it is a short token and not
/// `default`, which already names `image`.
fn read_container_images(
    value: Option<&Value>,
    index: usize,
) -> anyhow::Result<BTreeMap<String, String>> {
    let Some(value) = value else {
        return Ok(BTreeMap::new());
    };
    let map = value.as_object().ok_or_else(|| {
        anyhow!("config `containers[{index}].images` must be an object of image names to images")
    })?;
    let mut images = BTreeMap::new();
    for (name, image) in map {
        let valid = !name.is_empty()
            && name.len() <= 64
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
        if !valid {
            bail!(
                "config `containers[{index}].images` name {name:?} must be 1 to 64 letters, \
                 digits, dots, dashes, or underscores"
            );
        }
        if name == crate::container::DEFAULT_IMAGE_NAME {
            bail!(
                "config `containers[{index}].images` cannot name an image `default`; \
                 `default` is the class's `image`"
            );
        }
        let image = image
            .as_str()
            .filter(|image| !image.is_empty())
            .ok_or_else(|| {
                anyhow!("config `containers[{index}].images.{name}` must be a non-empty string")
            })?;
        images.insert(name.clone(), image.to_string());
    }
    Ok(images)
}

/// The scripts named by `tail_consumers`. `environment` is accepted for a
/// config shared with Cloudflare and has no meaning here: a script has one
/// deployment on a node.
fn read_tail_consumers(
    object: &Map<String, Value>,
    script_name: &str,
) -> anyhow::Result<Vec<String>> {
    let consumers = match object.get("tail_consumers") {
        None => return Ok(Vec::new()),
        Some(Value::Array(consumers)) => consumers,
        Some(_) => bail!("config `tail_consumers` must be an array"),
    };
    let mut services = Vec::new();
    for consumer in consumers {
        let Value::Object(consumer) = consumer else {
            bail!("a tail consumer must be an object with a `service` name");
        };
        if let Some(key) = consumer
            .keys()
            .find(|key| !matches!(key.as_str(), "service" | "environment"))
        {
            bail!("tail consumer declares `{key}`, which celld does not model");
        }
        let service = consumer
            .get("service")
            .and_then(Value::as_str)
            .filter(|service| !service.is_empty())
            .ok_or_else(|| anyhow!("a tail consumer has no `service` name"))?;
        if consumer
            .get("environment")
            .is_some_and(|environment| !environment.is_string())
        {
            bail!("tail consumer {service} `environment` must be a string");
        }
        if service == script_name {
            bail!("tail consumer {service} is this Worker; a Worker cannot tail itself");
        }
        if services.iter().any(|seen| seen == service) {
            bail!("tail consumer {service} is listed twice");
        }
        services.push(service.to_string());
    }
    Ok(services)
}

fn reject_queue_keys(value: &Value, accepted: &[&str], kind: &str) -> anyhow::Result<()> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("queue {kind} must be an object"))?;
    if let Some(key) = object.keys().find(|key| !accepted.contains(&key.as_str())) {
        bail!("queue {kind} declares `{key}`, which celld does not model");
    }
    Ok(())
}

fn queue_name<'a>(value: &'a Value, kind: &str) -> anyhow::Result<&'a str> {
    let name = value
        .get("queue")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("queue {kind} has no `queue` name"))?;
    validate_queue_name(name, kind)?;
    Ok(name)
}

fn validate_queue_name(name: &str, kind: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!name.is_empty(), "queue {kind} has an empty queue name");
    anyhow::ensure!(
        celld_logic::cell::valid_cell_scope(name),
        "queue {kind} has a name that cannot name a cell: {name:?}; use ASCII letters, digits, and `_ - . : $`"
    );
    Ok(())
}

fn optional_queue_u64(value: &Value, field: &str) -> anyhow::Result<Option<u64>> {
    value
        .get(field)
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| anyhow!("queue {field} must be a non-negative integer"))
        })
        .transpose()
}

fn optional_queue_u16(value: &Value, field: &str) -> anyhow::Result<Option<u16>> {
    optional_queue_u64(value, field)?
        .map(|value| {
            u16::try_from(value).map_err(|_| anyhow!("queue {field} is too large: {value}"))
        })
        .transpose()
}

fn optional_queue_u32(value: &Value, field: &str) -> anyhow::Result<Option<u32>> {
    optional_queue_u64(value, field)?
        .map(|value| {
            u32::try_from(value).map_err(|_| anyhow!("queue {field} is too large: {value}"))
        })
        .transpose()
}

/// The upstream workflow-name rule (`^[a-zA-Z0-9_][a-zA-Z0-9-_]*$`, at most 64
/// characters). Instance ids follow the same rule; the harness validates those
/// because they arrive at run time, not at deploy. An R2 `bucket_name` takes
/// the same rule for a second reason: the name becomes a key prefix inside the
/// fleet bucket, and this rule is what keeps it a single path segment, so a
/// binding cannot address the fleet's own deployment, cell, or lease keys.
pub(crate) fn valid_resource_name(name: &str) -> bool {
    name.len() <= 64
        && name
            .chars()
            .next()
            .is_some_and(|first| first == '_' || first.is_ascii_alphanumeric())
        && name
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '-' || value.is_ascii_alphanumeric())
}

/// The Wrangler-compatible Worker name that is safe in every place where
/// celld reuses it. Checking only the generated Workflow class would leave
/// deployment keys and operator output with a different accepted language.
pub(crate) fn valid_script_name(name: &str) -> bool {
    name.len() <= MAX_SCRIPT_NAME_BYTES
        && name
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && name
            .bytes()
            .last()
            .is_some_and(|last| last.is_ascii_lowercase() || last.is_ascii_digit())
        && name
            .bytes()
            .all(|value| value.is_ascii_lowercase() || value.is_ascii_digit() || value == b'-')
}

/// `triggers.crons`, validated here so a malformed expression stops the deploy
/// the developer is watching instead of an activation an hour later. Wrangler
/// accepts `triggers` with other keys we do not model; only `crons` is read.
fn read_crons(project: &Map<String, Value>) -> anyhow::Result<Vec<String>> {
    let Some(value) = project.get("triggers") else {
        return Ok(Vec::new());
    };
    let triggers = value
        .as_object()
        .ok_or_else(|| anyhow!("config `triggers` must be an object"))?;
    let Some(value) = triggers.get("crons") else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| anyhow!("config `triggers.crons` must be an array of strings"))?;
    let mut crons = Vec::new();
    for entry in entries {
        let expression = entry
            .as_str()
            .ok_or_else(|| anyhow!("config `triggers.crons` must be an array of strings"))?;
        celld_logic::cron::parse(expression).map_err(|error| anyhow!("{error}"))?;
        crons.push(expression.trim().to_string());
    }
    Ok(crons)
}

fn read_sqlite_classes(project: &Map<String, Value>) -> anyhow::Result<Vec<String>> {
    let Some(value) = project.get("migrations") else {
        return Ok(Vec::new());
    };
    let migrations = value
        .as_array()
        .ok_or_else(|| anyhow!("config `migrations` must be an array"))?;
    let mut tags = BTreeSet::new();
    let mut classes = BTreeSet::new();
    let mut result = Vec::new();
    for (index, migration) in migrations.iter().enumerate() {
        let migration = migration
            .as_object()
            .ok_or_else(|| anyhow!("config `migrations[{index}]` must be an object"))?;
        let unsupported = migration
            .keys()
            .filter(|key| !matches!(key.as_str(), "tag" | "new_sqlite_classes"))
            .cloned()
            .collect::<Vec<_>>();
        if !unsupported.is_empty() {
            bail!(
                "`celld deploy` does not support these migration keys: {}.\n\
                 Class rename, delete, transfer, and non-SQLite migration semantics need an explicit persisted-state contract before deployment.",
                unsupported.join(", ")
            );
        }
        let tag = migration
            .get("tag")
            .and_then(Value::as_str)
            .filter(|tag| !tag.is_empty())
            .ok_or_else(|| {
                anyhow!("config `migrations[{index}].tag` must be a non-empty string")
            })?;
        if !tags.insert(tag.to_string()) {
            bail!("config has duplicate migration tag {tag:?}");
        }
        let Some(value) = migration.get("new_sqlite_classes") else {
            continue;
        };
        let new_classes = value.as_array().ok_or_else(|| {
            anyhow!("config `migrations[{index}].new_sqlite_classes` must be an array")
        })?;
        for (class_index, class) in new_classes.iter().enumerate() {
            let class = class.as_str().filter(|class| !class.is_empty()).ok_or_else(|| {
                anyhow!(
                    "config `migrations[{index}].new_sqlite_classes[{class_index}]` must be a non-empty string"
                )
            })?;
            if !classes.insert(class.to_string()) {
                bail!("SQLite class {class:?} is introduced by more than one migration");
            }
            result.push(class.to_string());
        }
    }
    Ok(result)
}

fn read_asset_project(
    value: &Value,
    root: &Path,
    compatibility_flags: &[String],
    compatibility_date: Option<&str>,
) -> anyhow::Result<ProjectAssets> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("config `assets` must be an object"))?;
    let supported = [
        "directory",
        "binding",
        "html_handling",
        "not_found_handling",
        "run_worker_first",
    ];
    let unsupported = object
        .keys()
        .filter(|key| !supported.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        bail!(
            "`celld deploy` does not support these assets keys: {}",
            unsupported.join(", ")
        );
    }
    let directory = object
        .get("directory")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("config `assets.directory` must be a string"))?;
    let directory = project_relative_path(directory, "assets.directory")?;
    let directory = root.join(directory);
    let metadata = std::fs::symlink_metadata(&directory)
        .with_context(|| format!("inspect asset directory {}", directory.display()))?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        bail!(
            "asset directory {} is not a regular directory",
            directory.display()
        );
    }

    let binding = object
        .get("binding")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| anyhow!("config `assets.binding` must be a string"))
                .and_then(|binding| {
                    if valid_binding(binding) {
                        Ok(binding.to_string())
                    } else {
                        bail!("invalid asset binding name: {binding:?}")
                    }
                })
        })
        .transpose()?;
    let html_handling = optional_asset_mode(
        object,
        "html_handling",
        "auto-trailing-slash",
        &[
            "auto-trailing-slash",
            "force-trailing-slash",
            "drop-trailing-slash",
            "none",
        ],
    )?;
    let not_found_handling = optional_asset_mode(
        object,
        "not_found_handling",
        "none",
        &["none", "single-page-application", "404-page"],
    )?;
    let run_worker_first = object
        .get("run_worker_first")
        .map(|value| {
            serde_json::from_value::<RunWorkerFirst>(value.clone())
                .context("config `assets.run_worker_first` must be a boolean or route list")
        })
        .transpose()?
        .unwrap_or_default();
    validate_worker_first(&run_worker_first)?;

    let headers = read_asset_directive(&directory, "_headers")?;
    let redirects = read_asset_directive(&directory, "_redirects")?;
    // Retain the Wrangler-shaped upload metadata as well as the normalized
    // index config. Defaults and compatibility settings belong in the index;
    // upload metadata includes only the values Wrangler would send.
    let mut upload_config = Map::new();
    for key in ["html_handling", "not_found_handling", "run_worker_first"] {
        if let Some(value) = object.get(key) {
            upload_config.insert(key.to_string(), value.clone());
        }
    }
    if let Some(headers) = &headers {
        upload_config.insert("_headers".to_string(), Value::String(headers.clone()));
    }
    if let Some(redirects) = &redirects {
        upload_config.insert("_redirects".to_string(), Value::String(redirects.clone()));
    }

    Ok(ProjectAssets {
        directory,
        config: AssetConfig {
            binding,
            html_handling: Some(html_handling),
            not_found_handling: Some(not_found_handling),
            run_worker_first,
            headers,
            redirects,
            compatibility_date: compatibility_date.map(str::to_string),
            compatibility_flags: compatibility_flags.to_vec(),
        },
        raw_metadata: json!({ "config": Value::Object(upload_config) }),
    })
}

fn project_relative_path(value: &str, key: &str) -> anyhow::Result<String> {
    let value = value.strip_prefix("./").unwrap_or(value);
    let path = Path::new(value);
    if value.is_empty()
        || path
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        bail!("config `{key}` must be a path inside the project");
    }
    Ok(value.to_string())
}

fn optional_asset_mode(
    object: &Map<String, Value>,
    key: &str,
    default: &str,
    supported: &[&str],
) -> anyhow::Result<String> {
    let value = match object.get(key) {
        Some(value) => value
            .as_str()
            .ok_or_else(|| anyhow!("config `assets.{key}` must be a string"))?,
        None => default,
    };
    if !supported.contains(&value) {
        bail!("unsupported assets.{key} value: {value:?}");
    }
    Ok(value.to_string())
}

/// Refuse a name that cannot be an own property of `env`. `e["__proto__"] = x`
/// sets the object's prototype and installs no binding.
pub(crate) fn check_env_name(name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(name != "__proto__", "`__proto__` cannot be a binding name");
    Ok(())
}

pub(crate) fn valid_binding(binding: &str) -> bool {
    binding.len() <= 128
        && binding
            .chars()
            .next()
            .is_some_and(|value| value == '_' || value == '$' || value.is_ascii_alphabetic())
        && binding
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '$' || value.is_ascii_alphanumeric())
}

fn validate_worker_first(value: &RunWorkerFirst) -> anyhow::Result<()> {
    let RunWorkerFirst::Routes(routes) = value else {
        return Ok(());
    };
    if routes.is_empty() || routes.len() > 100 {
        bail!("asset worker-first routes must contain between 1 and 100 rules");
    }
    let mut positive = false;
    let mut seen = std::collections::HashSet::new();
    for route in routes {
        if route.is_empty()
            || route.len() > 100
            || route.contains(['\\', '\0'])
            || (!route.starts_with('/') && !route.starts_with("!/"))
            || !seen.insert(route)
        {
            bail!("invalid asset worker-first route: {route:?}");
        }
        positive |= route.starts_with('/');
    }
    if !positive {
        bail!("asset worker-first routes require a positive rule");
    }
    Ok(())
}

fn read_asset_directive(directory: &Path, name: &str) -> anyhow::Result<Option<String>> {
    let path = directory.join(name);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("inspect {}", path.display())),
    };
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        bail!("asset directive {} is not a regular file", path.display());
    }
    if metadata.len() > MAX_ASSET_DIRECTIVE_BYTES {
        bail!("asset directive {} exceeds 100 KiB", path.display());
    }
    let contents =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    if contents.len() as u64 > MAX_ASSET_DIRECTIVE_BYTES {
        bail!("asset directive {} exceeds 100 KiB", path.display());
    }
    Ok(Some(contents))
}

fn build_assets(project: &ProjectAssets) -> anyhow::Result<BuiltAssets> {
    let max_file_bytes = crate::env_vars::max_asset_file_bytes()?;
    let mut files = Vec::new();
    collect_asset_files(&project.directory, "", &mut files)?;
    files.sort_by(|left, right| left.0.cmp(&right.0));
    if files.len() > MAX_ASSET_FILES {
        bail!("asset directory exceeds the {MAX_ASSET_FILES}-file limit");
    }

    let mut entries = BTreeMap::new();
    let mut blobs = BTreeMap::new();
    let mut total_bytes = 0_u64;
    for (relative, path) in files {
        let metadata =
            std::fs::metadata(&path).with_context(|| format!("inspect {}", path.display()))?;
        let asset_path = format!("/{relative}");
        crate::assets::validate_asset_file_size(&asset_path, metadata.len(), max_file_bytes)?;
        total_bytes = total_bytes
            .checked_add(metadata.len())
            .context("asset byte count overflow")?;
        if total_bytes > MAX_ASSET_BYTES {
            bail!("asset directory exceeds the 1 GiB deployment limit");
        }
        let body = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        if body.len() as u64 != metadata.len() {
            bail!("asset changed while being read: {}", path.display());
        }
        let sha256 = crate::control_plane::hex(&Sha256::digest(&body));
        blobs.entry(sha256.clone()).or_insert(body);
        entries.insert(
            asset_path,
            AssetEntry {
                sha256,
                bytes: metadata.len(),
                content_type: asset_content_type(&path).map(str::to_string),
            },
        );
    }
    let file_count = u32::try_from(entries.len()).context("asset file count overflow")?;
    let index = serde_json::to_vec(&AssetIndex {
        schema_version: 1,
        entries,
        config: project.config.clone(),
    })?;
    Ok(BuiltAssets {
        index,
        blobs,
        file_count,
        total_bytes,
    })
}

fn collect_asset_files(
    directory: &Path,
    relative: &str,
    files: &mut Vec<(String, PathBuf)>,
) -> anyhow::Result<()> {
    let mut entries = std::fs::read_dir(directory)
        .with_context(|| format!("read asset directory {}", directory.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    for entry in entries {
        let name = entry.file_name().into_string().map_err(|_| {
            anyhow!(
                "asset path contains a non-UTF-8 name under {}",
                directory.display()
            )
        })?;
        if relative.is_empty() && name == ".assetsignore" {
            bail!(
                "{} is not supported by `celld deploy`; remove it or deploy with Wrangler",
                entry.path().display()
            );
        }
        if relative.is_empty() && (name == "_worker.js" || name.starts_with("_worker.js/")) {
            bail!(
                "refusing to publish reserved Worker source as an asset: {}",
                entry.path().display()
            );
        }
        if relative.is_empty() && matches!(name.as_str(), "_headers" | "_redirects") {
            continue;
        }
        if name.contains(['\\', '\0']) {
            bail!("invalid asset path component: {name:?}");
        }
        let child_relative = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        if child_relative.len() + 1 > 1024 {
            bail!("asset path exceeds 1024 bytes: /{child_relative}");
        }
        let asset_path = format!("/{child_relative}");
        if !crate::assets::is_canonical_asset_path(&asset_path) {
            bail!("asset path is not canonical: {asset_path:?}");
        }
        let file_type = entry
            .file_type()
            .with_context(|| format!("inspect asset {}", entry.path().display()))?;
        if file_type.is_symlink() {
            bail!(
                "asset tree contains a symbolic link: {}",
                entry.path().display()
            );
        } else if file_type.is_dir() {
            collect_asset_files(&entry.path(), &child_relative, files)?;
        } else if file_type.is_file() {
            files.push((child_relative, entry.path()));
        } else {
            bail!(
                "asset tree contains a special file: {}",
                entry.path().display()
            );
        }
    }
    Ok(())
}

fn asset_content_type(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    Some(match extension.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" | "cjs" => "text/javascript; charset=utf-8",
        "json" | "map" => "application/json; charset=utf-8",
        "txt" => "text/plain; charset=utf-8",
        "xml" => "application/xml; charset=utf-8",
        "svg" => "image/svg+xml",
        "webmanifest" => "application/manifest+json; charset=utf-8",
        "wasm" => "application/wasm",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "ico" => "image/x-icon",
        "pdf" => "application/pdf",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "br" => "application/octet-stream",
        _ => return None,
    })
}

/// The entry module and wasm files, keyed by their deployed module names.
struct BundleOutput {
    bundle: Vec<u8>,
    wasm: Vec<(String, Vec<u8>)>,
    /// The entry's map as its build wrote it, and the directory its relative
    /// sources are relative to. Only set when a map was asked for.
    map: Option<(Vec<u8>, PathBuf)>,
    /// The specifiers the bundle leaves external. Empty for a build that
    /// does not list them.
    imports: Vec<String>,
    /// Set when the list was read from the source text, not from esbuild, so
    /// it can miss an import or name one that is only in a string or comment.
    unread: Option<node_imports::Unread>,
}

/// Wrangler's default unbundled WASM rule discovers `**/*.wasm` and
/// `**/*.wasm?module` below the entry directory. Discover files rather than
/// parsing JavaScript or running esbuild: the caller's toolchain owns the
/// source and its import spellings.
fn collect_unbundled_wasm(
    directory: &Path,
    relative: &str,
    entry_path: &Path,
    wasm: &mut Vec<(String, Vec<u8>)>,
) -> anyhow::Result<()> {
    for entry in std::fs::read_dir(directory)
        .with_context(|| format!("read wasm directory {}", directory.display()))?
    {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        // The entry already occupies the main-module slot. If it has a WASM
        // suffix, collecting it again creates two modules from one file.
        if path == entry_path {
            continue;
        }
        let is_wasm = path
            .extension()
            .is_some_and(|extension| extension == "wasm")
            || path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".wasm?module"));
        // Never follow directory symlinks or read special files. Unrelated
        // files do not participate in module discovery.
        if !file_type.is_dir() && !is_wasm {
            continue;
        }
        let name = entry.file_name().into_string().map_err(|_| {
            anyhow!(
                "wasm path contains a non-UTF-8 name under {}",
                directory.display()
            )
        })?;
        // Wrangler excludes its state tree. The other exclusions prevent a
        // project-root entry from turning repository or celld state into an
        // application module when celld performs the same recursive scan.
        if file_type.is_dir() && matches!(name.as_str(), ".git" | ".celld" | ".wrangler") {
            continue;
        }
        if name.contains(['\\', '\0']) {
            bail!("invalid wasm path component: {name:?}");
        }
        let name = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        if file_type.is_dir() {
            collect_unbundled_wasm(&path, &name, entry_path, wasm)?;
        } else if file_type.is_file() {
            let bytes = std::fs::read(&path)
                .with_context(|| format!("read wasm module {}", path.display()))?;
            wasm.push((name, bytes));
        } else {
            bail!("wasm module {} is not a regular file", path.display());
        }
    }
    Ok(())
}

fn run_esbuild(
    root: &Path,
    entry: &str,
    config: &BundleConfig,
    sourcemap: bool,
) -> anyhow::Result<BundleOutput> {
    // node: builtins stay external. Wrangler polyfills them with unenv; celld
    // implements the workerd `nodejs_compat` subset itself, so the runtime
    // provides them.
    let binary = std::env::var("CELLD_ESBUILD").unwrap_or_else(|_| "esbuild".to_string());
    let outdir = tempfile::tempdir().context("create esbuild output directory")?;
    // Kept apart from the output: a `copy` rule for `.json` would otherwise
    // deploy it.
    let metadir = tempfile::tempdir().context("create esbuild metafile directory")?;
    let metafile = metadir.path().join("meta.json");
    // esbuild writes the map's sources relative to its output directory's real
    // path, so that is the path it is given.
    let outdir_path = outdir
        .path()
        .canonicalize()
        .context("resolve the esbuild output directory")?;
    // esbuild leaves an external builtin from a CommonJS dependency behind
    // its synchronous __require helper. Workerd's Wrangler plugin rewrites
    // that call to an ESM import, but the esbuild CLI has no equivalent
    // plugin hook. Give only this generated bundle a lexical bridge to the
    // same builtin table. A runtime global would make require visible to raw
    // ESM Workers, which Workerd does not do.
    let commonjs_builtin_bridge = r#"var require = (id) => {
  const name = String(id);
  const builtin = process.getBuiltinModule(name);
  if (builtin === undefined) {
    const error = new Error(`Cannot find module '${name}'`);
    error.code = "MODULE_NOT_FOUND";
    throw error;
  }
  return builtin;
};"#;
    let mut esbuild = Command::new(&binary);
    crate::hardening::minimal_child_environment(&mut esbuild);
    let output =
        esbuild
            .current_dir(root)
            .arg(entry)
            .arg("--bundle")
            .arg("--format=esm")
            .arg("--platform=browser")
            .arg("--target=es2024")
            .arg("--conditions=workerd,worker,browser")
            .arg(format!("--banner:js={commonjs_builtin_bridge}"))
            .arg("--external:node:*")
            .arg("--external:cloudflare:*")
            .args(
                crate::js::BARE_NODE_BUILTINS
                    .iter()
                    .map(|specifier| format!("--external:{specifier}")),
            )
            .args(config.loaders.iter().map(|(extension, loader)| {
                format!("--loader:{extension}={}", loader.esbuild_name())
            }))
            .args(
                config
                    .define
                    .iter()
                    .map(|(key, value)| format!("--define:{key}={value}")),
            )
            .arg(format!("--outdir={}", outdir_path.display()))
            .arg("--entry-names=index")
            .arg(format!("--metafile={}", metafile.display()))
            // An external map leaves the bundle without a `sourceMappingURL`
            // line, so the module is the same bytes with or without one.
            .args(sourcemap.then_some("--sourcemap=external"))
            .output()
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    anyhow!(
                        "esbuild not found ({binary}).\n\
                     `celld deploy` bundles with esbuild; install it and retry,\n\
                     or set CELLD_ESBUILD to its path."
                    )
                } else {
                    anyhow!("run esbuild: {error}")
                }
            })?;
    if !output.status.success() {
        bail!(
            "esbuild failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let bundle =
        std::fs::read(outdir.path().join("index.js")).context("read esbuild output bundle")?;
    // The copied files land beside the bundle; each becomes its own deployed
    // module under the name the rewritten imports use. Only the `copy` loader
    // emits a sibling — `text` and `binary` put the file inside the bundle —
    // so the emitted set follows the same extension map the run used. It must
    // follow that map and not a fixed `.wasm` test: a config that gives
    // `.wasm` a different rule emits no wasm, and a `CompiledWasm` rule on
    // another extension emits one under that extension.
    let copied: BTreeSet<&str> = config
        .loaders
        .iter()
        .filter(|(_, loader)| **loader == Loader::Copy)
        .map(|(extension, _)| extension.as_str())
        .collect();
    let mut wasm = Vec::new();
    for dirent in std::fs::read_dir(outdir.path()).context("read esbuild output directory")? {
        let path = dirent?.path();
        let is_copied = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                // The bundle already holds the main-module slot. A rule that
                // claims `.js` would otherwise deploy it a second time.
                name != "index.js" && copied.iter().any(|extension| name.ends_with(extension))
            });
        if is_copied {
            let name = path
                .file_name()
                .expect("read_dir entries have a file name")
                .to_string_lossy()
                .into_owned();
            let bytes = std::fs::read(&path)
                .with_context(|| format!("read wasm module {}", path.display()))?;
            wasm.push((name, bytes));
        }
    }
    // read_dir order is platform-defined; the deployment version hashes the
    // module list, so keep it stable.
    wasm.sort();
    let map = sourcemap
        .then(|| {
            std::fs::read(outdir.path().join("index.js.map"))
                .map(|map| (map, outdir_path.clone()))
                .context("read esbuild source map")
        })
        .transpose()?;
    Ok(BundleOutput {
        bundle,
        wasm,
        map,
        imports: node_imports::from_metafile(&metafile)?,
        unread: None,
    })
}

/// Minimal JSONC support: line and block comments, and trailing commas.
/// String contents are preserved verbatim.
fn strip_jsonc(source: &str) -> String {
    let mut out = String::with_capacity(source.len());
    let mut chars = source.chars().peekable();
    let mut in_string = false;
    let mut escaped = false;
    while let Some(c) = chars.next() {
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => {
                in_string = true;
                out.push(c);
            }
            '/' if chars.peek() == Some(&'/') => {
                for c in chars.by_ref() {
                    if c == '\n' {
                        out.push('\n');
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut previous = '\0';
                for c in chars.by_ref() {
                    if previous == '*' && c == '/' {
                        break;
                    }
                    previous = c;
                }
            }
            '}' | ']' => {
                // The comma this closes is trailing; drop it, keep the layout.
                let trimmed = out.trim_end().len();
                if out[..trimmed].ends_with(',') {
                    out.remove(trimmed - 1);
                }
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod interruption_tests {
    use super::*;

    #[test]
    fn a_signal_says_what_state_the_fleet_is_in_by_the_phase_it_came_in() {
        let before = interruption_note(Phase::Idle as u8);
        assert_eq!(before, interruption_note(Phase::Uploading as u8));
        assert!(before.contains("nothing is selected"), "{before}");
        let during = interruption_note(Phase::Publishing as u8);
        assert!(during.contains("may or may not"), "{during}");
        let after = interruption_note(Phase::Published as u8);
        assert!(after.contains("names the new version"), "{after}");
        assert!(!after.contains("nothing is selected"), "{after}");
    }
}

#[cfg(test)]
mod image_tag_tests {
    use super::*;
    use std::cell::RefCell;

    const REFUSED: &str = "tag container image failed:\nimage \"celld/app:abc\": already exists";

    /// An engine that answers `tag` and `image inspect` as told, and records
    /// every call.
    fn engine<'a>(
        tag: Result<&'a str, &'a str>,
        inspect: Result<&'a str, &'a str>,
        calls: &'a RefCell<Vec<String>>,
    ) -> impl Fn(&[&str], &str) -> anyhow::Result<String> + 'a {
        move |args, _| {
            calls.borrow_mut().push(args[..2].join(" "));
            let answer = if args[0] == "tag" { tag } else { inspect };
            answer
                .map(str::to_string)
                .map_err(|message| anyhow!("{message}"))
        }
    }

    #[test]
    fn a_new_tag_needs_no_second_look() {
        let calls = RefCell::new(Vec::new());
        tag_image(
            &engine(Ok(""), Err("unused"), &calls),
            "id",
            "ref",
            "content",
        )
        .unwrap();
        assert_eq!(*calls.borrow(), ["tag id"]);
    }

    #[test]
    fn a_tag_that_already_holds_the_same_content_is_a_success() {
        let calls = RefCell::new(Vec::new());
        let run = engine(Err(REFUSED), Ok("content"), &calls);
        tag_image(&run, "id", "ref", "content").unwrap();
        assert_eq!(*calls.borrow(), ["tag id", "image inspect"]);
    }

    #[test]
    fn a_tag_that_holds_a_different_image_still_fails() {
        let calls = RefCell::new(Vec::new());
        let run = engine(Err(REFUSED), Ok("other content"), &calls);
        let error = tag_image(&run, "id", "ref", "content").unwrap_err();
        assert!(error.to_string().contains("already exists"), "{error}");
    }

    #[test]
    fn a_tag_that_cannot_be_inspected_fails_with_the_original_error() {
        let calls = RefCell::new(Vec::new());
        let run = engine(Err(REFUSED), Err("no such image"), &calls);
        let error = tag_image(&run, "id", "ref", "content").unwrap_err();
        assert!(error.to_string().contains("already exists"), "{error}");
    }

    #[test]
    fn any_other_refusal_is_not_looked_into() {
        let calls = RefCell::new(Vec::new());
        let run = engine(
            Err("tag container image failed:\ndaemon not running"),
            Ok("content"),
            &calls,
        );
        let error = tag_image(&run, "id", "ref", "content").unwrap_err();
        assert!(error.to_string().contains("daemon not running"), "{error}");
        assert_eq!(*calls.borrow(), ["tag id"]);
    }

    #[test]
    fn the_containerd_spelling_counts_too() {
        let calls = RefCell::new(Vec::new());
        let run = engine(
            Err("rpc error: code = AlreadyExists desc = image exists"),
            Ok("content"),
            &calls,
        );
        tag_image(&run, "id", "ref", "content").unwrap();
    }
}

#[cfg(test)]
mod container_image_tests {
    use super::*;

    fn read(value: Value) -> anyhow::Result<BTreeMap<String, String>> {
        read_container_images(Some(&value), 0)
    }

    #[test]
    fn named_images_are_read_by_name() {
        let images = read(json!({ "worker": "./Dockerfile.worker", "db": "postgres:16" })).unwrap();
        assert_eq!(images["worker"], "./Dockerfile.worker");
        assert_eq!(images["db"], "postgres:16");
        assert!(read_container_images(None, 0).unwrap().is_empty());
    }

    #[test]
    fn a_bad_name_or_image_is_refused() {
        for value in [
            json!([]),
            json!({ "default": "./Dockerfile" }),
            json!({ "": "./Dockerfile" }),
            json!({ "has space": "./Dockerfile" }),
            json!({ "a".repeat(65): "./Dockerfile" }),
            json!({ "worker": "" }),
            json!({ "worker": 1 }),
        ] {
            assert!(read(value.clone()).is_err(), "{value}");
        }
    }
}

#[cfg(test)]
mod version_metadata_config_tests {
    use super::*;

    pub(super) fn read(config: &str) -> anyhow::Result<Project> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(&path, config).unwrap();
        read_project(&path, dir.path(), &VarOverrides::None, false)
    }

    pub(super) fn base(extra: &str) -> String {
        format!(r#"{{ "name": "app", "main": "index.js", "no_bundle": true, {extra} }}"#)
    }

    #[test]
    fn the_binding_becomes_a_version_metadata_entry() {
        let project = read(&base(
            r#""version_metadata": { "binding": "CF_VERSION_METADATA" }"#,
        ))
        .unwrap();
        assert!(project.metadata["bindings"]
            .as_array()
            .unwrap()
            .contains(&json!({ "type": "version_metadata", "name": "CF_VERSION_METADATA" })));
    }

    #[test]
    fn jsonc_comments_and_trailing_commas_are_accepted() {
        let project = read(
            r#"{
              // the running build
              "name": "app", "main": "index.js", "no_bundle": true,
              "version_metadata": { "binding": "META", },
            }"#,
        )
        .unwrap();
        assert_eq!(project.metadata["bindings"][0]["name"], "META");
    }

    #[test]
    fn a_malformed_declaration_is_refused() {
        for extra in [
            r#""version_metadata": "META""#,
            r#""version_metadata": {}"#,
            r#""version_metadata": { "binding": 1 }"#,
            r#""version_metadata": { "binding": "not valid" }"#,
            r#""version_metadata": { "binding": "META", "id": "x" }"#,
        ] {
            assert!(read(&base(extra)).is_err(), "{extra}");
        }
    }

    fn build_with(extra: &str) -> Built {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(&path, base(extra)).unwrap();
        let options = options_from_arguments([
            "--config".to_string(),
            path.display().to_string(),
            "--dry-run".to_string(),
            "--tag".to_string(),
            "v7".to_string(),
        ])
        .unwrap()
        .unwrap();
        build(&options).unwrap()
    }

    #[test]
    fn a_declared_binding_requires_the_feature_an_older_node_lacks() {
        let built = build_with(r#""version_metadata": { "binding": "META" }"#);
        assert!(built
            .manifest
            .required_features
            .contains(&FEATURE_VERSION_METADATA_V1.to_string()));
        assert_eq!(built.manifest.tag.as_deref(), Some("v7"));
        assert!(built
            .bindings()
            .iter()
            .any(|(binding, _)| binding == "env.META (Version Metadata)"));
        crate::protocol::validate_required_features(&built.manifest.required_features).unwrap();
    }

    #[test]
    fn tail_consumers_are_recorded_and_require_the_feature() {
        let built = build_with(
            r#""tail_consumers": [{ "service": "logs" }, { "service": "audit", "environment": "production" }]"#,
        );
        assert_eq!(
            built.manifest.raw_metadata["tail_consumers"],
            serde_json::json!([{ "service": "logs" }, { "service": "audit" }])
        );
        assert!(built
            .manifest
            .required_features
            .contains(&FEATURE_TAIL_CONSUMERS_V1.to_string()));
        crate::protocol::validate_required_features(&built.manifest.required_features).unwrap();
        let without = build_with(r#""vars": { "A": "b" }"#);
        assert!(without
            .manifest
            .raw_metadata
            .get("tail_consumers")
            .is_none());
    }

    #[test]
    fn a_malformed_tail_consumer_is_refused() {
        for (extra, wanted) in [
            (r#""tail_consumers": "logs""#, "must be an array"),
            (r#""tail_consumers": ["logs"]"#, "must be an object"),
            (r#""tail_consumers": [{}]"#, "no `service` name"),
            (
                r#""tail_consumers": [{ "service": "logs", "binding": "X" }]"#,
                "declares `binding`",
            ),
            (
                r#""tail_consumers": [{ "service": "logs", "environment": 1 }]"#,
                "`environment` must be a string",
            ),
            (
                r#""tail_consumers": [{ "service": "app" }]"#,
                "cannot tail itself",
            ),
            (
                r#""tail_consumers": [{ "service": "logs" }, { "service": "logs" }]"#,
                "listed twice",
            ),
        ] {
            let error = read(&base(extra))
                .err()
                .unwrap_or_else(|| panic!("{extra} was accepted"));
            assert!(format!("{error:#}").contains(wanted), "{extra}: {error:#}");
        }
    }

    #[test]
    fn a_project_without_the_binding_does_not_require_it() {
        let built = build_with(r#""vars": { "A": "b" }"#);
        assert!(!built
            .manifest
            .required_features
            .contains(&FEATURE_VERSION_METADATA_V1.to_string()));
    }

    #[test]
    fn no_binding_may_be_named_proto() {
        for extra in [
            r#""vars": { "__proto__": "x" }"#,
            r#""version_metadata": { "binding": "__proto__" }"#,
        ] {
            let error = read(&base(extra)).err().expect("the name is refused");
            assert!(error.to_string().contains("__proto__"), "{error}");
        }
    }

    #[test]
    fn the_name_must_be_unique_among_bindings() {
        let error = read(&base(
            r#""vars": { "META": "x" }, "version_metadata": { "binding": "META" }"#,
        ))
        .err()
        .expect("a clash is refused");
        assert!(error.to_string().contains("META"), "{error}");
    }
}

#[cfg(test)]
mod compatibility_config_tests {
    use super::*;

    fn read(main: &str, config: &str) -> anyhow::Result<Project> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(main), "").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(&path, config).unwrap();
        read_project(&path, dir.path(), &VarOverrides::None, false)
    }

    #[test]
    fn a_python_entry_lists_every_offending_flag_before_its_own_checks() {
        let error = read(
            "main.py",
            r#"{ "name": "app", "main": "main.py", "compatibility_date": "2026-01-01",
                 "compatibility_flags": ["streaming_tail_worker", "no_global_navigator"] }"#,
        )
        .err()
        .expect("unsupported flags are refused")
        .to_string();
        assert!(
            error.contains("streaming_tail_worker: not supported"),
            "{error}"
        );
        assert!(
            error.contains("no_global_navigator: not supported"),
            "{error}"
        );
    }

    #[test]
    fn a_python_flag_is_refused_for_a_javascript_entry_only() {
        let config = |main: &str| {
            format!(
                r#"{{ "name": "app", "main": "{main}", "no_bundle": true,
                     "compatibility_flags": ["python_workers", "no_such_flag"] }}"#
            )
        };
        let error = read("index.js", &config("index.js"))
            .err()
            .expect("a Python flag is refused for JavaScript")
            .to_string();
        assert!(
            error.contains("python_workers: only a Python Worker"),
            "{error}"
        );
        let python = read("main.py", &config("main.py"));
        assert!(!python
            .err()
            .is_some_and(|error| error.to_string().contains("only a Python Worker")),);
    }

    #[test]
    fn a_flag_set_with_its_opt_out_is_refused() {
        let error = read(
            "index.js",
            r#"{ "name": "app", "main": "index.js", "no_bundle": true,
                 "compatibility_flags": ["queues_json_messages", "no_queues_json_messages"] }"#,
        )
        .err()
        .expect("a contradiction is refused")
        .to_string();
        assert!(
            error.contains("queues_json_messages and no_queues_json_messages contradict"),
            "{error}"
        );
    }

    #[test]
    fn the_flags_and_date_are_read_once_and_kept_on_the_project() {
        let project = read(
            "index.js",
            r#"{ "name": "app", "main": "index.js", "no_bundle": true,
                 "compatibility_date": "2026-01-01", "compatibility_flags": ["nodejs_compat"] }"#,
        )
        .unwrap();
        assert_eq!(project.compatibility_flags, ["nodejs_compat"]);
        assert_eq!(project.compatibility_date.as_deref(), Some("2026-01-01"));
        for bad in [
            r#""compatibility_flags": "nodejs_compat""#,
            r#""compatibility_flags": [1]"#,
            r#""compatibility_date": 20260101"#,
            r#""compatibility_date": "2026-8-4""#,
            r#""compatibility_date": "9999""#,
            r#""compatibility_date": "2026-02-30""#,
            r#""compatibility_date": "2025-02-29""#,
            r#""compatibility_date": " 2026-08-04""#,
        ] {
            let config =
                format!(r#"{{ "name": "app", "main": "index.js", "no_bundle": true, {bad} }}"#);
            assert!(read("index.js", &config).is_err(), "{bad}");
        }
        let leap = r#"{ "name": "app", "main": "index.js", "no_bundle": true,
                        "compatibility_date": "2024-02-29" }"#;
        assert!(read("index.js", leap).is_ok());
    }
}

#[cfg(all(test, unix))]
mod d1_project_root_tests {
    use super::*;

    #[test]
    fn a_linked_config_has_the_project_root_of_its_target() {
        let target = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let config = target.path().join("wrangler.jsonc");
        std::fs::write(
            &config,
            r#"{"name": "app", "d1_databases": [{"binding": "DB", "database_name": "ledger"}]}"#,
        )
        .unwrap();
        let link = elsewhere.path().join("wrangler.jsonc");
        std::os::unix::fs::symlink(&config, &link).unwrap();

        let project = read_d1_project(Some(link)).unwrap();
        let target = std::fs::canonicalize(target.path()).unwrap();
        assert_eq!(project.root, target);
        assert!(project
            .databases
            .iter()
            .all(|d| d.migrations_dir.starts_with(&target)));
    }
}

#[cfg(test)]
mod secrets_store_config_tests {
    use super::*;

    const ENTRY: &str = r#""secrets_store_secrets": [{ "binding": "KEY", "store_id": "st1", "secret_name": "api-key" }]"#;

    fn read(extra: &str, overrides: &VarOverrides) -> anyhow::Result<Project> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(
            &path,
            format!(r#"{{ "name": "app", "main": "index.js", "no_bundle": true, {extra} }}"#),
        )
        .unwrap();
        read_project(&path, dir.path(), overrides, false)
    }

    #[test]
    fn the_entry_keeps_the_store_id_and_secret_name() {
        let project = read(ENTRY, &VarOverrides::None).unwrap();
        assert_eq!(
            project.metadata["bindings"][0],
            json!({
                "type": "secrets_store_secret", "name": "KEY",
                "store_id": "st1", "secret_name": "api-key",
            })
        );
    }

    #[test]
    fn a_malformed_entry_is_refused() {
        for entry in [
            r#""secrets_store_secrets": {}"#,
            r#""secrets_store_secrets": [1]"#,
            r#""secrets_store_secrets": [{ "store_id": "s", "secret_name": "n" }]"#,
            r#""secrets_store_secrets": [{ "binding": "K", "secret_name": "n" }]"#,
            r#""secrets_store_secrets": [{ "binding": "K", "store_id": "s" }]"#,
            r#""secrets_store_secrets": [{ "binding": "K", "store_id": 1, "secret_name": "n" }]"#,
            r#""secrets_store_secrets": [{ "binding": "not valid", "store_id": "s", "secret_name": "n" }]"#,
            r#""secrets_store_secrets": [{ "binding": "K", "store_id": "../s", "secret_name": "n" }]"#,
            r#""secrets_store_secrets": [{ "binding": "K", "store_id": "s", "secret_name": "a/b" }]"#,
            r#""secrets_store_secrets": [{ "binding": "K", "store_id": "s", "secret_name": "n", "x": 1 }]"#,
        ] {
            assert!(read(entry, &VarOverrides::None).is_err(), "{entry}");
        }
    }

    #[test]
    fn a_binding_name_another_binding_uses_is_refused() {
        let clash = format!(r#""vars": {{ "KEY": "x" }}, {ENTRY}"#);
        let error = read(&clash, &VarOverrides::None)
            .err()
            .expect("a clash")
            .to_string();
        assert!(error.contains("KEY") && error.contains("unique"), "{error}");
        let twice = r#""secrets_store_secrets": [
            { "binding": "K", "store_id": "s", "secret_name": "a" },
            { "binding": "K", "store_id": "s", "secret_name": "b" }]"#;
        assert!(read(twice, &VarOverrides::None).is_err());
    }

    #[test]
    fn dev_vars_mark_the_binding_without_writing_the_value() {
        let overrides = VarOverrides::DevVars(BTreeMap::from([
            ("KEY".to_string(), "dev-value".to_string()),
            ("OTHER".to_string(), "plain".to_string()),
        ]));
        let project = read(ENTRY, &overrides).unwrap();
        let bindings = project.metadata["bindings"].as_array().unwrap();
        assert_eq!(bindings[0]["dev_value"], true);
        assert!(
            !project.metadata.to_string().contains("dev-value"),
            "the deployment on disk names the dev value"
        );
        // The entry is not also a var of the same name.
        assert_eq!(
            bindings
                .iter()
                .filter(|binding| binding["name"] == "KEY")
                .count(),
            1
        );
        assert!(
            bindings.contains(&json!({ "type": "plain_text", "name": "OTHER", "text": "plain" }))
        );
    }

    #[test]
    fn a_dotenv_entry_marks_the_binding_and_is_not_a_clash() {
        let overrides = VarOverrides::DotEnv(BTreeMap::from([
            ("KEY".to_string(), "env-value".to_string()),
            ("OTHER".to_string(), "plain".to_string()),
        ]));
        let project = read(ENTRY, &overrides).unwrap();
        let bindings = project.metadata["bindings"].as_array().unwrap();
        assert_eq!(bindings[0]["dev_value"], true);
        assert!(!project.metadata.to_string().contains("env-value"));
        assert_eq!(
            bindings
                .iter()
                .filter(|binding| binding["name"] == "KEY")
                .count(),
            1
        );
        assert!(
            bindings.contains(&json!({ "type": "plain_text", "name": "OTHER", "text": "plain" }))
        );
    }

    #[test]
    fn the_deployment_requires_the_secrets_store_feature() {
        let project = read(ENTRY, &VarOverrides::None).unwrap();
        assert!(has_binding_type(&project.metadata, "secrets_store_secret"));
    }
}

#[cfg(test)]
mod hyperdrive_config_tests {
    use super::*;

    const ENTRY: &str = r#""hyperdrive": [{ "binding": "HD", "id": "db-1" }]"#;

    fn read(extra: &str, overrides: &VarOverrides) -> anyhow::Result<Project> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(
            &path,
            format!(r#"{{ "name": "app", "main": "index.js", "no_bundle": true, {extra} }}"#),
        )
        .unwrap();
        read_project(&path, dir.path(), overrides, false)
    }

    #[test]
    fn the_entry_keeps_the_id_and_no_connection_string() {
        let entry = r#""hyperdrive": [{ "binding": "HD", "id": "db-1",
            "localConnectionString": "postgres://u:hunter2@localhost/d" }]"#;
        let project = read(entry, &VarOverrides::None).unwrap();
        assert_eq!(
            project.metadata["bindings"][0],
            json!({ "type": "hyperdrive", "name": "HD", "id": "db-1" })
        );
        assert!(!project.metadata.to_string().contains("hunter2"));
    }

    #[test]
    fn a_malformed_entry_is_refused() {
        for entry in [
            r#""hyperdrive": {}"#,
            r#""hyperdrive": [1]"#,
            r#""hyperdrive": [{ "id": "x" }]"#,
            r#""hyperdrive": [{ "binding": "HD" }]"#,
            r#""hyperdrive": [{ "binding": "HD", "id": 1 }]"#,
            r#""hyperdrive": [{ "binding": "not valid", "id": "x" }]"#,
            r#""hyperdrive": [{ "binding": "HD", "id": "../x" }]"#,
            r#""hyperdrive": [{ "binding": "HD", "id": "x", "localConnectionString": 1 }]"#,
            r#""hyperdrive": [{ "binding": "HD", "id": "x", "origin": "y" }]"#,
        ] {
            assert!(read(entry, &VarOverrides::None).is_err(), "{entry}");
        }
    }

    #[test]
    fn a_binding_name_another_binding_uses_is_refused() {
        let clash = format!(r#""vars": {{ "HD": "x" }}, {ENTRY}"#);
        let error = read(&clash, &VarOverrides::None)
            .err()
            .expect("a clash")
            .to_string();
        assert!(error.contains("HD") && error.contains("unique"), "{error}");
    }

    #[test]
    fn the_deployment_requires_the_hyperdrive_feature() {
        let project = read(ENTRY, &VarOverrides::None).unwrap();
        assert!(has_binding_type(&project.metadata, "hyperdrive"));
    }

    #[test]
    fn celld_dev_marks_the_binding_for_a_local_source_and_keeps_the_string_out() {
        let entry = r#""hyperdrive": [{ "binding": "HD", "id": "db-1",
            "localConnectionString": "postgres://u:hunter2@localhost/d" }]"#;
        let dev = VarOverrides::DevVars(BTreeMap::new());
        let project = read(entry, &dev).unwrap();
        let binding = &project.metadata["bindings"][0];
        assert_eq!(binding["dev_value"], true);
        assert!(binding.get("local_connection_string").is_none());
        assert!(!project.metadata.to_string().contains("hunter2"));
        // No source: no mark, so the deploy needs the secret.
        let project = read(ENTRY, &dev).unwrap();
        assert!(project.metadata["bindings"][0].get("dev_value").is_none());
    }

    #[test]
    fn a_dev_vars_entry_marks_the_binding_and_is_not_a_var() {
        let name = "CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_HD";
        for overrides in [
            VarOverrides::DevVars(BTreeMap::from([(
                name.to_string(),
                "postgres://h/d".into(),
            )])),
            VarOverrides::DotEnv(BTreeMap::from([(
                name.to_string(),
                "postgres://h/d".into(),
            )])),
        ] {
            let project = read(ENTRY, &overrides).unwrap();
            let bindings = project.metadata["bindings"].as_array().unwrap();
            assert_eq!(bindings[0]["dev_value"], true);
            assert!(bindings[0].get("local_connection_string").is_none());
            assert!(!project.metadata.to_string().contains("postgres://h/d"));
            assert!(bindings.iter().all(|binding| binding["name"] != name));
        }
    }

    #[test]
    fn an_empty_value_is_no_source_for_the_binding() {
        let name = "CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_HD";
        let empty_local = r#""hyperdrive": [{ "binding": "HD", "id": "db-1",
            "localConnectionString": "" }]"#;
        for (entry, overrides) in [
            (
                ENTRY,
                VarOverrides::DevVars(BTreeMap::from([(name.to_string(), String::new())])),
            ),
            (
                ENTRY,
                VarOverrides::DotEnv(BTreeMap::from([(name.to_string(), String::new())])),
            ),
            (empty_local, VarOverrides::DevVars(BTreeMap::new())),
        ] {
            let project = read(entry, &overrides).unwrap();
            let binding = &project.metadata["bindings"][0];
            assert!(binding.get("dev_value").is_none(), "{binding}");
            assert!(
                binding.get("local_connection_string").is_none(),
                "{binding}"
            );
        }
    }

    #[test]
    fn a_binding_named_like_the_secret_of_a_hyperdrive_binding_is_refused() {
        for extra in [
            format!(r#""vars": {{ "HYPERDRIVE_HD": "x" }}, {ENTRY}"#),
            r#""hyperdrive": [{ "binding": "HD", "id": "a" },
                { "binding": "HYPERDRIVE_HD", "id": "b" }]"#
                .to_string(),
        ] {
            let error = read(&extra, &VarOverrides::None)
                .err()
                .expect("refused")
                .to_string();
            assert!(
                error.contains("HYPERDRIVE_HD") && error.contains("rename"),
                "{error}"
            );
        }
    }

    #[test]
    fn an_asset_only_project_cannot_declare_one() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("public")).unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(
            &path,
            format!(r#"{{ "name": "app", "assets": {{ "directory": "public" }}, {ENTRY} }}"#),
        )
        .unwrap();
        assert!(read_project(&path, dir.path(), &VarOverrides::None, false).is_err());
    }
}

#[cfg(test)]
mod ai_config_tests {
    use super::version_metadata_config_tests::{base, read};
    use super::*;

    #[test]
    fn the_binding_becomes_an_ai_entry_and_requires_the_feature() {
        let project = read(&base(r#""ai": { "binding": "AI" }"#)).unwrap();
        assert!(project.metadata["bindings"]
            .as_array()
            .unwrap()
            .contains(&json!({ "type": "ai", "name": "AI" })));
    }

    #[test]
    fn a_malformed_declaration_is_refused() {
        for extra in [
            r#""ai": "AI""#,
            r#""ai": {}"#,
            r#""ai": { "binding": 1 }"#,
            r#""ai": { "binding": "not valid" }"#,
            r#""ai": { "binding": "AI", "staging": true }"#,
            r#""ai": { "binding": "X" }, "vars": { "X": "y" }"#,
        ] {
            assert!(read(&base(extra)).is_err(), "{extra}");
        }
    }
}

#[cfg(test)]
mod durable_object_binding_tests {
    use super::version_metadata_config_tests::{base, read};

    fn binding(extra: &str) -> String {
        base(&format!(
            r#""durable_objects": {{ "bindings": [{{ "name": "OBJ", "class_name": "Cell"{extra} }}] }},
               "migrations": [{{ "tag": "v1", "new_sqlite_classes": ["Cell"] }}]"#
        ))
    }

    #[test]
    fn a_binding_to_another_script_is_refused() {
        let error = read(&binding(r#", "script_name": "other""#))
            .err()
            .expect("a binding to another script is refused")
            .to_string();
        assert!(
            error.contains("OBJ") && error.contains("\"other\"") && error.contains("script_name"),
            "{error}"
        );
    }

    #[test]
    fn a_class_named_like_the_cron_cells_is_refused() {
        let config = base(
            r#""durable_objects": { "bindings": [{ "name": "OBJ", "class_name": ".cron" }] },
               "migrations": [{ "tag": "v1", "new_sqlite_classes": [".cron"] }]"#,
        );
        let error = read(&config)
            .err()
            .expect("the class of the cron cells is refused")
            .to_string();
        assert!(error.contains("`.cron` is a runtime class"), "{error}");
    }

    #[test]
    fn a_binding_whose_script_name_is_not_a_string_is_refused() {
        let error = read(&binding(r#", "script_name": 7"#))
            .err()
            .expect("a non-string script_name")
            .to_string();
        assert!(
            error.contains("OBJ") && error.contains("must be a string"),
            "{error}"
        );
    }

    #[test]
    fn a_binding_without_a_script_or_to_its_own_is_kept() {
        for extra in ["", r#", "script_name": "app""#] {
            let project = read(&binding(extra)).unwrap();
            assert!(project.metadata["bindings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|binding| binding["type"] == "durable_object_namespace"
                    && binding["class_name"] == "Cell"));
        }
    }
}

#[cfg(test)]
mod secrets_revision_tests {
    use super::*;
    use crate::fleet::CURRENT_POINTER_KEY;

    fn bucket(directory: &tempfile::TempDir) -> Bucket {
        crate::asyncrt::install_test_host_runtime();
        Bucket::open_dev(&directory.path().join("objects.sqlite3")).unwrap()
    }

    async fn read(bucket: &Bucket) -> Value {
        let (body, _) = bucket.get(CURRENT_POINTER_KEY).await.unwrap().unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn a_bump_sets_its_own_scope_and_keeps_every_other_field() {
        let directory = tempfile::tempdir().unwrap();
        let bucket = bucket(&directory);
        assert_eq!(
            bump_secrets_revision(&bucket, "script:app").await.unwrap(),
            RevisionBump::NoPointer
        );
        assert!(bucket.get(CURRENT_POINTER_KEY).await.unwrap().is_none());

        let original = json!({
            "script_name": "app",
            "version": "v1",
            "prefix": "deploy/app/v1",
            "rollout": { "percent": 100 },
            "components": { "b": { "version": "b1", "prefix": "deploy/b/b1" } },
            "from_a_newer_node": [1, 2],
        });
        let put = |value: &Value| {
            bucket.put_cas(
                CURRENT_POINTER_KEY,
                serde_json::to_vec(value).unwrap(),
                None,
            )
        };
        put(&original).await.unwrap().unwrap();

        let bump = |scope: &'static str| bump_secrets_revision(&bucket, scope);
        assert_eq!(bump("script:app").await.unwrap(), RevisionBump::Updated);
        let first = read(&bucket).await;
        let revision = first["secrets_revisions"]["script:app"].as_str().unwrap();
        assert_eq!(revision.len(), 32);
        assert!(revision.bytes().all(|byte| byte.is_ascii_hexdigit()));
        let mut without = first.clone();
        without.as_object_mut().unwrap().remove("secrets_revisions");
        assert_eq!(without, original, "every other field is kept");

        assert_eq!(bump("store:billing").await.unwrap(), RevisionBump::Updated);
        let second = read(&bucket).await;
        assert_eq!(
            second["secrets_revisions"]["script:app"], first["secrets_revisions"]["script:app"],
            "a bump of one scope leaves the others"
        );
        assert!(second["secrets_revisions"]["store:billing"].is_string());

        assert_eq!(bump("script:app").await.unwrap(), RevisionBump::Updated);
        assert_ne!(
            read(&bucket).await["secrets_revisions"]["script:app"],
            first["secrets_revisions"]["script:app"]
        );
    }

    #[tokio::test]
    async fn an_unreadable_pointer_is_left_as_it_is() {
        // Not an object, and an object no node can decode as a pointer.
        for unreadable in [&b"[1]"[..], &b"{}"[..]] {
            let directory = tempfile::tempdir().unwrap();
            let bucket = bucket(&directory);
            bucket
                .put_cas(CURRENT_POINTER_KEY, unreadable.to_vec(), None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                bump_secrets_revision(&bucket, "script:app").await.unwrap(),
                RevisionBump::Unreadable
            );
            let (body, _) = bucket.get(CURRENT_POINTER_KEY).await.unwrap().unwrap();
            assert_eq!(&body[..], unreadable);
        }
    }
}

#[cfg(test)]
mod secrets_required_config_tests {
    use super::version_metadata_config_tests::{base, read};
    use super::*;

    fn required(extra: &str) -> Option<Value> {
        read(&base(extra)).unwrap().metadata.get("secrets").cloned()
    }

    #[test]
    fn the_list_is_recorded_in_the_manifest_metadata() {
        let metadata = required(
            r#"/* the credentials */ "secrets": { "required": ["API_KEY", "DB_PASSWORD",], },"#,
        );
        assert_eq!(
            metadata,
            Some(json!({ "required": ["API_KEY", "DB_PASSWORD"] }))
        );
        assert_eq!(required(r#""vars": { "A": "b" }"#), None);
        assert_eq!(required(r#""secrets": {}"#), None);
        assert_eq!(required(r#""secrets": { "required": [] }"#), None);
    }

    #[test]
    fn a_malformed_list_is_refused() {
        for extra in [
            r#""secrets": ["API_KEY"]"#,
            r#""secrets": { "required": "API_KEY" }"#,
            r#""secrets": { "required": [1] }"#,
            r#""secrets": { "required": ["not valid"] }"#,
            r#""secrets": { "required": ["1ST"] }"#,
            r#""secrets": { "required": ["__proto__"] }"#,
            r#""secrets": { "required": ["A", "A"] }"#,
        ] {
            assert!(read(&base(extra)).is_err(), "{extra}");
        }
    }

    #[test]
    fn an_unknown_key_inside_secrets_is_refused() {
        let error = read(&base(r#""secrets": { "required": [], "optional": ["A"] }"#))
            .err()
            .expect("refused");
        assert!(
            format!("{error:#}").contains("`secrets` sets `optional`"),
            "{error:#}"
        );
    }

    #[test]
    fn a_name_that_a_var_or_binding_uses_is_refused() {
        for extra in [
            r#""vars": { "API_KEY": "x" }, "secrets": { "required": ["API_KEY"] }"#,
            r#""version_metadata": { "binding": "API_KEY" }, "secrets": { "required": ["API_KEY"] }"#,
        ] {
            let error = read(&base(extra)).err().expect("refused");
            assert!(format!("{error:#}").contains("API_KEY"), "{error:#}");
        }
    }

    #[test]
    fn dev_takes_only_the_listed_keys_and_the_requirement_stays_out_of_the_deployment() {
        let config = base(r#""secrets": { "required": ["LISTED", "ABSENT"] }"#);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(&path, config).unwrap();
        let entries = BTreeMap::from([
            ("LISTED".to_string(), "1".to_string()),
            ("UNLISTED".to_string(), "2".to_string()),
        ]);
        for overrides in [
            VarOverrides::DevVars(entries.clone()),
            VarOverrides::DotEnv(entries.clone()),
        ] {
            let project = read_project(&path, dir.path(), &overrides, false).unwrap();
            let names = crate::secrets::binding_names(&project.metadata);
            assert!(names.contains("LISTED") && !names.contains("UNLISTED"));
            assert!(project.metadata.get("secrets").is_none());
        }
        // Without the field every entry still becomes a var.
        std::fs::write(&path, base("")).unwrap();
        let project =
            read_project(&path, dir.path(), &VarOverrides::DevVars(entries), false).unwrap();
        let names = crate::secrets::binding_names(&project.metadata);
        assert!(names.contains("LISTED") && names.contains("UNLISTED"));
    }

    #[test]
    fn a_dev_build_refuses_the_clash_that_a_production_build_refuses() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        let entries = BTreeMap::from([("API_KEY".to_string(), "v".to_string())]);
        for extra in [
            r#""vars": { "API_KEY": "x" }, "secrets": { "required": ["API_KEY"] }"#,
            r#""version_metadata": { "binding": "API_KEY" }, "secrets": { "required": ["API_KEY"] }"#,
        ] {
            std::fs::write(&path, base(extra)).unwrap();
            for overrides in [
                VarOverrides::None,
                VarOverrides::DevVars(entries.clone()),
                VarOverrides::DotEnv(entries.clone()),
            ] {
                let error = read_project(&path, dir.path(), &overrides, false)
                    .err()
                    .expect("refused");
                assert!(format!("{error:#}").contains("API_KEY"), "{error:#}");
            }
        }
    }

    #[test]
    fn a_required_hyperdrive_secret_is_refused_at_build() {
        let extra = r#""hyperdrive": [{ "binding": "DB", "id": "db-1" }],
            "secrets": { "required": ["HYPERDRIVE_DB"] }"#;
        let error = read(&base(extra)).err().expect("refused");
        assert!(
            format!("{error:#}").contains("Hyperdrive binding consumes"),
            "{error:#}"
        );
    }

    #[test]
    fn dev_leaves_store_and_hyperdrive_values_untouched() {
        let config = base(
            r#""secrets": { "required": ["LISTED"] },
            "secrets_store_secrets": [
              { "binding": "STORE_KEY", "store_id": "st", "secret_name": "n" }
            ],
            "hyperdrive": [{ "binding": "HD", "id": "db-1" }]"#,
        );
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(&path, config).unwrap();
        let local = crate::hyperdrive::local_variable("HD");
        let entries = BTreeMap::from([
            ("LISTED".to_string(), "1".to_string()),
            ("UNLISTED".to_string(), "2".to_string()),
            ("STORE_KEY".to_string(), "3".to_string()),
            (local.clone(), "postgres://h/d".to_string()),
        ]);
        for overrides in [
            VarOverrides::DevVars(entries.clone()),
            VarOverrides::DotEnv(entries.clone()),
        ] {
            let project = read_project(&path, dir.path(), &overrides, false).unwrap();
            let marked = |kind| {
                crate::secrets::raw_bindings(&project.metadata, kind)
                    .all(|binding| binding["dev_value"] == true)
            };
            let names = crate::secrets::binding_names(&project.metadata);
            assert!(marked(crate::secrets::STORE_BINDING_TYPE), "{names:?}");
            assert!(marked(crate::hyperdrive::BINDING_TYPE), "{names:?}");
            assert!(names.contains("LISTED") && !names.contains("UNLISTED"));
            assert!(!names.contains(&local));
        }
    }

    fn build_with(extra: &str) -> Built {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
        let path = dir.path().join("wrangler.jsonc");
        std::fs::write(&path, base(extra)).unwrap();
        let options = options_from_arguments([
            "--config".to_string(),
            path.display().to_string(),
            "--dry-run".to_string(),
        ])
        .unwrap()
        .unwrap();
        build(&options).unwrap()
    }

    #[test]
    fn a_non_empty_list_requires_the_feature_an_older_node_lacks() {
        let required = |extra: &str| {
            build_with(extra)
                .manifest
                .required_features
                .contains(&crate::protocol::FEATURE_SECRETS_REQUIRED_V1.to_string())
        };
        assert!(required(r#""secrets": { "required": ["A"] }"#));
        assert!(!required(r#""secrets": { "required": [] }"#));
        assert!(!required(""));
        let built = build_with(r#""secrets": { "required": ["A"] }"#);
        crate::protocol::validate_required_features(&built.manifest.required_features).unwrap();
        // A node that predates the feature refuses the manifest at load.
        let error = crate::protocol::validate_required_features(&[
            "secrets-required-v1".to_string(),
            "from-the-future-v1".to_string(),
        ])
        .unwrap_err();
        assert!(format!("{error:#}").contains("from-the-future-v1"));
    }

    #[test]
    fn the_list_is_part_of_the_version() {
        let version = |extra: &str| {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("index.js"), "export default {}").unwrap();
            let path = dir.path().join("wrangler.jsonc");
            std::fs::write(&path, base(extra)).unwrap();
            let options = options_from_arguments([
                "--config".to_string(),
                path.display().to_string(),
                "--dry-run".to_string(),
            ])
            .unwrap()
            .unwrap();
            build(&options).unwrap().version
        };
        let plain = version("");
        let one = version(r#""secrets": { "required": ["A"] }"#);
        let two = version(r#""secrets": { "required": ["A", "B"] }"#);
        assert!(plain != one && one != two);
    }
}
