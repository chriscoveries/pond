//! dsh (DeepSeek Harness) adapter: ingest-only.
//!
//! dsh stores each session as `<root>/<cwd-bucket>/<session-uuid>/session.v3.jsonl.zstd`
//! — a zstd-compressed JSONL event log — plus an empty `session.lock` sidecar.
//! `<cwd-bucket>` encodes the session working directory (`--tmp-dshfixture-project--` for
//! `/tmp/dshfixture/project`, `--tmp--` for `/tmp`); the authoritative cwd is the `cwd`
//! field of the leading `session` header record. `root` defaults to
//! `~/.dsh/sessions`.
//!
//! ## Record mapping
//!
//! The log is an append-only event stream (`{type, seq, time, data}` envelopes;
//! the `session` header is a flat record). Ingested records:
//!
//! - `session` — the header; becomes the pond [`Session`] (id, `createdAt`,
//!   `cwd` -> `project`, `parentSession` -> `parent_session_id`,
//!   `origin`/`isSeeded`/`delegationDepth` -> `options.dsh`).
//! - `system/message` — `Message::System`; `content[]` flattens to the single
//!   string field (one text part -> its text, otherwise a compact JSON repr).
//! - `user/message` — `Message::User` + content parts. `source.kind == "user"`
//!   is [`Provenance::Conversational`]; `plugin`, `agent-instructions`,
//!   `agent-message`, `subagent-settled` and any other kind is
//!   [`Provenance::Injected`]. `surfaceOp` (`append` or a `replace` range) is
//!   preserved verbatim in `options.dsh` — pond has no delete/replace event,
//!   so a replaced earlier message remains visible alongside its replacement.
//! - `assistant/message` — `Message::Assistant` + content parts
//!   (`reasoning` -> Reasoning, `text` -> Text, `tool-call` -> ToolCall with
//!   `arguments` parsed from its JSON string). `usage`, `source`
//!   (provider/model/replayState), `turn`/`step` ride in `options.dsh`.
//!   `data.stream` chunk deltas are dropped: they are the transport encoding
//!   of the same content already assembled in `message.content`.
//! - `tool/result` — `Message::Tool` + one ToolResult part per `tool-result`
//!   content block. The tool name resolves through a per-file
//!   `toolCallId -> name` map fed by `tool/call` events and `tool-call`
//!   parts; a miss (e.g. the call predates the log window) is `name: None`,
//!   never a fabricated string.
//! - `compaction/summary` — `Message::System` carrier: the summary text is
//!   content the model actually saw after compaction.
//! - `session/title` — `Message::System` carrier preserving the title and its
//!   `messageSeqs`/`source` (UI metadata, not conversation).
//!
//! ## Deliberately not ingested
//!
//! These record types carry no conversation content and are not captured
//! (this is the adapter's documented contract, not a silent drop):
//!
//! - `tool/call` — an exact mirror of the `tool-call` parts already emitted
//!   from `assistant/message` (verified 1:1 on the reference corpus); it only
//!   feeds the tool-name map.
//! - `agent/inbox/spliced` — transport record for queued-message delivery;
//!   delivered messages reappear as `user/message`. Insertions never
//!   delivered before the session ended are not conversation records.
//! - `assistant/attempt`, `llm/retry`, `llm/retry-started` — failed or
//!   partial stream telemetry; successful attempts become `assistant/message`.
//! - `turn/start`, `turn/end`, `step/start`, `step/end` — lifecycle markers.
//! - `request/header`, `request/context` — per-request config snapshots;
//!   provider/model are captured per assistant message instead.
//! - `todo/write`, `permission/preset`, `sandbox/mode`, `approval/policy`,
//!   `session/title-llm-request` — agent state and session config snapshots.
//! - `compaction/start`, `compaction/end`, `compaction/prune` — compaction
//!   bookkeeping; the summary itself IS captured above.
//! - `subagent/descriptor`, `subagent/catalog` — delegation metadata; the
//!   parent link is captured on the child session's header.
//!
//! ## Freshness
//!
//! A zstd stream cannot be tail-read cheaply (frames carry no content-size
//! field), so the peek decompresses each file and scans for the latest `time`
//! among the ingested record types — the same "latest ingestible-content
//! timestamp" contract [`SourceWatermark::At`] documents. Unchanged files
//! cost one decompress per sync but no Lance writes; changed files decompress
//! twice (peek + emit). A frame index or sidecar cache is the documented
//! optimization path if this proves hot.

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use async_stream::stream;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use super::{
    Adapter, AdapterError, AdapterFactory, AdapterYield, AdapterYieldStream, DiscoverFuture, Env,
    PlanFuture, RestoreFidelity, RestoredFile, SkipOracle, SkipReason, SourceWatermark, SyncPlan,
    config_path,
    extract::{Extracted, extract_compact_repr, extract_self_str, extract_str},
    part_id, part_ordinal, source_in_sync, source_options,
    sqlite::CHANNEL_CAP,
};
use crate::{
    sessions::{IngestEvent, SessionWithMessages},
    wire::{Message, Part, PartKind, Provenance, ProviderOptions, Session},
};

fn join_error(join: tokio::task::JoinError) -> AdapterError {
    super::sqlite::join_error(NAME, join)
}

const NAME: &str = "dsh";

const RESTORE_UNSUPPORTED: &str = "dsh keeps each session as a zstd-compressed JSONL event \
     log whose compaction records rewrite model-visible context, so a rebuilt log would be a \
     synthesized stream rather than the source's; `pond resume <id> --to claude-code` (or any \
     other restore target) rebuilds the conversation in a client pond can write";

/// The only transcript file dsh writes per session directory.
const TRANSCRIPT_ZSTD: &str = "session.v3.jsonl.zstd";
/// Accepted alongside the zstd name so a future/plain-text writer is not
/// silently missed; no current dsh version emits it.
const TRANSCRIPT_PLAIN: &str = "session.v3.jsonl";

/// Record types that produce pond events; the freshness watermark tracks the
/// latest `time` among exactly these (a later non-ingested record must not
/// keep a file permanently stale).
const INGESTED_TYPES: [&str; 6] = [
    "user/message",
    "assistant/message",
    "system/message",
    "tool/result",
    "compaction/summary",
    "session/title",
];

/// `Session.source_agent` for a delegated (subagent) session.
const SUBAGENT_AGENT: &str = "dsh/subagent";

/// Stateless factory: opens [`DshAdapter`] instances and probes `~/.dsh`.
pub struct DshFactory;

impl AdapterFactory for DshFactory {
    fn name(&self) -> &'static str {
        NAME
    }

    fn open(&self, config: Value) -> Result<Box<dyn Adapter>, AdapterError> {
        Ok(Box::new(DshAdapter::new(config_path(NAME, config)?)))
    }

    /// `~/.dsh/sessions` existing is sufficient: dsh writes nothing else
    /// there, and an empty sessions dir probes as a valid (empty) source.
    fn probe_default(&self, env: &Env) -> Option<Value> {
        let root = env.home.join(".dsh").join("sessions");
        root.is_dir().then(|| json!({ "path": root }))
    }

    fn restore_unsupported(&self) -> Option<&'static str> {
        Some(RESTORE_UNSUPPORTED)
    }

    /// Unreachable through `pond resume`, which asks
    /// [`Self::restore_unsupported`] first; an error rather than a panic for a
    /// caller that skips the capability query.
    fn serialize(
        &self,
        _session: &SessionWithMessages,
        _fidelity: RestoreFidelity,
    ) -> Result<Vec<RestoredFile>, AdapterError> {
        Err(AdapterError::schema(NAME, NAME, RESTORE_UNSUPPORTED))
    }
}

/// One session transcript on disk.
#[derive(Debug, Clone)]
struct SessionFile {
    /// `<bucket>/<uuid>/<name>` relative to the root, for error locations.
    location: String,
    /// The uuid directory name; equals the header `id` on every observed file
    /// and is the fallback session id / freshness key.
    dir_id: String,
    path: PathBuf,
}

/// Configured reader, rooted at the dsh `sessions` directory.
#[derive(Debug, Clone)]
pub struct DshAdapter {
    root: PathBuf,
}

impl DshAdapter {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
}

impl Adapter for DshAdapter {
    fn discover(&self) -> DiscoverFuture<'_> {
        let root = self.root.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || list_sessions(&root).map(|sessions| sessions.len()))
                .await
                .map_err(join_error)?
        })
    }

    fn events_with<'a>(&'a self, oracle: &'a dyn SkipOracle) -> AdapterYieldStream<'a> {
        let root = self.root.clone();
        Box::pin(stream! {
            let peek = !oracle.is_empty();
            let heads = tokio::task::spawn_blocking(move || collect_heads(&root, peek)).await;
            let heads = match heads {
                Ok(Ok(heads)) => heads,
                Ok(Err(error)) => { yield Err(error); return; }
                Err(join) => { yield Err(join_error(join)); return; }
            };

            let mut survivors = Vec::with_capacity(heads.sessions.len());
            let mut fresh = 0usize;
            for (file, session_id, watermark) in heads.sessions {
                if watermark.is_some_and(|mark| {
                    source_in_sync(oracle, session_id.as_deref(), mark)
                }) {
                    fresh += 1;
                    continue;
                }
                survivors.push(file);
            }
            if fresh > 0 {
                yield Ok(AdapterYield::SkippedBatch { reason: SkipReason::Fresh, count: fresh });
            }

            let (tx, mut rx) = mpsc::channel(CHANNEL_CAP);
            let handle = tokio::task::spawn_blocking(move || {
                for file in survivors {
                    if !read_session(&file, &tx) {
                        return;
                    }
                }
            });
            while let Some(item) = rx.recv().await {
                yield item;
            }
            if let Err(join) = handle.await {
                yield Err(join_error(join));
            }
        })
    }

    fn plan<'a>(&'a self, oracle: &'a dyn SkipOracle) -> PlanFuture<'a> {
        let root = self.root.clone();
        Box::pin(async move {
            let peek = !oracle.is_empty();
            let heads = tokio::task::spawn_blocking(move || collect_heads(&root, peek))
                .await
                .map_err(join_error)??;
            if !peek {
                return Ok(Some(SyncPlan::all_pending(heads.sessions.len())));
            }
            Ok(Some(SyncPlan::from_heads(
                oracle,
                heads.sessions.iter().map(|(_, session_id, mark)| {
                    (
                        session_id.as_deref(),
                        mark.unwrap_or(SourceWatermark::Opaque),
                    )
                }),
            )))
        })
    }
}

// -- Enumeration ------------------------------------------------------------

/// Every `<bucket>/<uuid>/session.v3.jsonl.zstd` (or `.jsonl`) under the
/// root, sorted for deterministic ingest order.
fn list_sessions(root: &Path) -> Result<Vec<SessionFile>, AdapterError> {
    let mut sessions = Vec::new();
    let buckets = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(sessions),
        Err(error) => return Err(AdapterError::io(NAME, root.display().to_string(), error)),
    };
    for bucket in buckets {
        let bucket = bucket
            .map_err(|error| AdapterError::io(NAME, root.display().to_string(), error))?
            .path();
        if !bucket.is_dir() {
            continue;
        }
        let bucket_name = bucket
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_owned();
        let uuids = match std::fs::read_dir(&bucket) {
            Ok(entries) => entries,
            Err(error) => return Err(AdapterError::io(NAME, bucket.display().to_string(), error)),
        };
        for uuid in uuids {
            let dir = uuid
                .map_err(|error| AdapterError::io(NAME, bucket.display().to_string(), error))?
                .path();
            if !dir.is_dir() {
                continue;
            }
            let dir_id = dir
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default()
                .to_owned();
            for name in [TRANSCRIPT_ZSTD, TRANSCRIPT_PLAIN] {
                let path = dir.join(name);
                if path.is_file() {
                    sessions.push(SessionFile {
                        location: format!("{bucket_name}/{dir_id}/{name}"),
                        dir_id: dir_id.clone(),
                        path,
                    });
                    break;
                }
            }
        }
    }
    sessions.sort_by(|a, b| a.location.cmp(&b.location));
    Ok(sessions)
}

struct Heads {
    /// `(file, session id, freshness watermark)`; the id and watermark are
    /// `None` when the caller did not ask for peeks (empty oracle).
    sessions: Vec<(SessionFile, Option<String>, Option<SourceWatermark>)>,
}

fn collect_heads(root: &Path, peek: bool) -> Result<Heads, AdapterError> {
    let sessions = list_sessions(root)?;
    let mut heads = Vec::with_capacity(sessions.len());
    for file in sessions {
        let (session_id, watermark) = if peek {
            let (id, mark) = peek_head(&file);
            (id.or_else(|| Some(file.dir_id.clone())), Some(mark))
        } else {
            (None, None)
        };
        heads.push((file, session_id, watermark));
    }
    Ok(Heads { sessions: heads })
}

/// The cheap half of freshness: decompress the transcript and return the
/// header's session id plus the latest `time` among ingested record types.
/// Any decode/parse failure yields `Opaque` so the file is re-read and the
/// real error surfaces during emit rather than being hidden by a stale skip.
fn peek_head(file: &SessionFile) -> (Option<String>, SourceWatermark) {
    let Ok(meta) = std::fs::metadata(&file.path) else {
        return (None, SourceWatermark::Opaque);
    };
    if meta.len() == 0 {
        return (None, SourceWatermark::Empty);
    }
    let mut last_ms: Option<i64> = None;
    let mut session_id: Option<String> = None;
    let mut failed = false;
    if let Ok(lines) = transcript_lines(&file.path) {
        for line in lines.lines() {
            let Ok(line) = line else {
                failed = true;
                break;
            };
            let Ok(record) = serde_json::from_str::<PeekRecord>(&line) else {
                continue;
            };
            if record.r#type == "session" && session_id.is_none() {
                session_id = record.id;
            }
            if INGESTED_TYPES.contains(&record.r#type.as_str())
                && let Some(ms) = record.time
            {
                last_ms = Some(last_ms.map_or(ms, |current: i64| current.max(ms)));
            }
        }
    } else {
        failed = true;
    }
    if failed {
        return (session_id, SourceWatermark::Opaque);
    }
    (
        session_id,
        last_ms.map_or(SourceWatermark::Empty, |ms| {
            SourceWatermark::At(ms.saturating_mul(1_000))
        }),
    )
}

/// The two envelope fields the freshness scan needs; serde skips the
/// (potentially multi-MB) `data` payload without materializing it.
#[derive(Debug, Deserialize)]
struct PeekRecord {
    #[serde(rename = "type")]
    r#type: String,
    #[serde(default)]
    time: Option<i64>,
    #[serde(default)]
    id: Option<String>,
}

/// A streaming line reader over either transcript encoding. The read side is
/// boxed so both encodings share one concrete `BufRead` type (`BufReader`'s
/// `lines()` needs a sized reader).
fn transcript_lines(path: &Path) -> std::io::Result<BufReader<Box<dyn std::io::Read>>> {
    let file = std::fs::File::open(path)?;
    if path.extension().and_then(|ext| ext.to_str()) == Some("zstd") {
        let decoder = zstd::stream::read::Decoder::new(file)?;
        Ok(BufReader::new(Box::new(decoder) as Box<dyn std::io::Read>))
    } else {
        Ok(BufReader::new(Box::new(file) as Box<dyn std::io::Read>))
    }
}

// -- Session emit -----------------------------------------------------------

/// Per-file state threaded through the event loop: the running clock used
/// when a record lacks `time`, and the tool-name resolution map.
struct FileState {
    session_id: String,
    last_ts: DateTime<Utc>,
    tool_names: HashMap<String, Extracted<String>>,
}

/// `true` while the consumer wants more; `false` once the channel closed.
fn read_session(file: &SessionFile, tx: &mpsc::Sender<Result<AdapterYield, AdapterError>>) -> bool {
    let location = file.location.clone();
    let lines = match transcript_lines(&file.path) {
        Ok(lines) => lines,
        Err(error) => {
            return send(tx, Err(AdapterError::io(NAME, location, error)));
        }
    };

    let mut state: Option<FileState> = None;
    let mut saw_header = false;
    let empty = Value::Null;
    for (index, line) in lines.lines().enumerate() {
        let line = match line {
            Ok(line) => line,
            Err(error) => {
                return send_failed(tx, state.as_ref(), &location, index, error);
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let event: Value = match serde_json::from_str(&line) {
            Ok(event) => event,
            Err(error) => {
                return send(
                    tx,
                    Ok(AdapterYield::Failed {
                        session_id: state
                            .as_ref()
                            .map(|s| s.session_id.clone())
                            .unwrap_or_else(|| file.dir_id.clone()),
                        error: AdapterError::schema(
                            NAME,
                            format!("{location}#{}", index + 1),
                            format!("invalid JSON: {error}"),
                        ),
                    }),
                );
            }
        };
        let Some(kind) = event.get("type").and_then(Value::as_str) else {
            continue;
        };
        let ts = event_time(&event).unwrap_or_else(|| {
            state
                .as_ref()
                .map(|s| s.last_ts)
                .unwrap_or_else(|| file_mtime(&file.path))
        });
        // `data` is borrowed, not cloned: skipped record types (the bulk of
        // the log) never materialize their payload.
        let data = event.get("data").unwrap_or(&empty);

        match kind {
            "session" => {
                if saw_header {
                    continue;
                }
                saw_header = true;
                match build_session(file, &event, ts) {
                    Ok(session) => {
                        let session_id = session.id.clone();
                        state = Some(FileState {
                            session_id,
                            last_ts: ts,
                            tool_names: HashMap::new(),
                        });
                        if !send(tx, Ok(AdapterYield::Event(IngestEvent::Session(session)))) {
                            return false;
                        }
                    }
                    Err(error) => return send(tx, Err(error)),
                }
            }
            "system/message" => {
                let Some(state) = state.as_mut() else {
                    continue;
                };
                state.last_ts = ts;
                for item in system_message_events(state, &event, data, ts) {
                    if !send(tx, item) {
                        return false;
                    }
                }
            }
            "user/message" => {
                let Some(state) = state.as_mut() else {
                    continue;
                };
                state.last_ts = ts;
                for item in content_message_events(state, &event, data, ts, MessageRole::User) {
                    if !send(tx, item) {
                        return false;
                    }
                }
            }
            "assistant/message" => {
                let Some(state) = state.as_mut() else {
                    continue;
                };
                state.last_ts = ts;
                for item in content_message_events(state, &event, data, ts, MessageRole::Assistant)
                {
                    if !send(tx, item) {
                        return false;
                    }
                }
            }
            "tool/call" => {
                if let Some(state) = state.as_mut() {
                    remember_tool_name(state, data.get("callId"), data.get("name"));
                }
            }
            "tool/result" => {
                let Some(state) = state.as_mut() else {
                    continue;
                };
                state.last_ts = ts;
                for item in tool_result_events(state, &event, data, ts) {
                    if !send(tx, item) {
                        return false;
                    }
                }
            }
            "compaction/summary" => {
                let Some(state) = state.as_mut() else {
                    continue;
                };
                state.last_ts = ts;
                if let Some(item) = compaction_summary_event(state, &event, data, ts)
                    && !send(tx, item)
                {
                    return false;
                }
            }
            "session/title" => {
                let Some(state) = state.as_mut() else {
                    continue;
                };
                state.last_ts = ts;
                if let Some(item) = session_title_event(state, &event, data, ts)
                    && !send(tx, item)
                {
                    return false;
                }
            }
            _ => {}
        }
    }

    if !saw_header {
        // A non-empty transcript with no leading `session` record is corrupt
        // or from an unknown writer; surface it rather than borrowing the
        // directory name into a synthetic session.
        return send(
            tx,
            Ok(AdapterYield::Failed {
                session_id: file.dir_id.clone(),
                error: AdapterError::schema(
                    NAME,
                    location,
                    "transcript has no session header record",
                ),
            }),
        );
    }
    true
}

fn send(
    tx: &mpsc::Sender<Result<AdapterYield, AdapterError>>,
    item: Result<AdapterYield, AdapterError>,
) -> bool {
    tx.blocking_send(item).is_ok()
}

fn send_failed(
    tx: &mpsc::Sender<Result<AdapterYield, AdapterError>>,
    state: Option<&FileState>,
    location: &str,
    index: usize,
    error: std::io::Error,
) -> bool {
    send(
        tx,
        Ok(AdapterYield::Failed {
            session_id: state.map(|s| s.session_id.clone()).unwrap_or_default(),
            error: AdapterError::io(NAME, format!("{location}#{}", index + 1), error),
        }),
    )
}

fn file_mtime(path: &Path) -> DateTime<Utc> {
    std::fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|mtime| mtime.duration_since(std::time::UNIX_EPOCH).ok())
        .and_then(|dur| DateTime::from_timestamp(dur.as_secs() as i64, dur.subsec_nanos()))
        .unwrap_or_else(Utc::now)
}

/// Envelope `time` is epoch milliseconds.
fn event_time(event: &Value) -> Option<DateTime<Utc>> {
    event
        .get("time")
        .and_then(Value::as_i64)
        .and_then(DateTime::from_timestamp_millis)
}

fn ms_to_time(value: Option<&Value>) -> Option<DateTime<Utc>> {
    value
        .and_then(Value::as_i64)
        .and_then(DateTime::from_timestamp_millis)
}

/// `Session` from the flat `session` header record. `cwd` is the project;
/// when absent the `<bucket>` directory name decodes to the same path
/// (`--tmp-dshfixture-project--` -> `/tmp/dshfixture/project`).
fn build_session(
    file: &SessionFile,
    header: &Value,
    fallback_ts: DateTime<Utc>,
) -> Result<Session, AdapterError> {
    let location = file.location.clone();
    let id = header
        .get("id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| file.dir_id.clone());
    let created_at = ms_to_time(header.get("createdAt")).unwrap_or(fallback_ts);
    let (project, project_source) = extract_str(header, "cwd")
        .filter(|cwd| !cwd.is_empty())
        .map(|project| (project, "cwd"))
        .or_else(|| bucket_project(&file.location).map(|project| (project, "bucket")))
        .ok_or_else(|| {
            AdapterError::schema(
                NAME,
                &location,
                "session header has neither cwd nor a decodable bucket directory",
            )
        })?;

    let parent_session_id = header
        .get("parentSession")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let source_agent = if parent_session_id.is_some() {
        SUBAGENT_AGENT
    } else {
        NAME
    };

    let mut dsh = Map::new();
    dsh.insert("project_source".to_owned(), json!(project_source));
    for key in [
        "version",
        "isSeeded",
        "delegationDepth",
        "origin",
        "parentSession",
    ] {
        if let Some(value) = header.get(key) {
            dsh.insert(key.to_owned(), value.clone());
        }
    }
    let mut options = source_options(NAME, header);
    options.insert(NAME.to_owned(), Value::Object(dsh));

    Ok(Session {
        id,
        parent_session_id,
        parent_message_id: None,
        source_agent: source_agent.to_owned(),
        created_at,
        project,
        options,
    })
}

/// `<bucket>` (`--tmp-dshfixture-project--`) -> `/tmp/dshfixture/project`: outer `--` wraps a path
/// whose `/` separators were written `-`. Best-effort fallback only; the
/// header `cwd` is authoritative.
fn bucket_project(location: &str) -> Option<Extracted<String>> {
    let bucket = location.split('/').next()?;
    let inner = bucket.strip_prefix("--")?;
    let inner = inner.strip_suffix("--").unwrap_or(inner);
    if inner.is_empty() {
        return None;
    }
    extract_self_str(&Value::String(format!("/{}", inner.replace('-', "/"))))
}

// -- Message events ---------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MessageRole {
    User,
    Assistant,
}

/// `user/message` and `assistant/message` share the `{content[], source, id}`
/// message shape. user carries `content`/`id`/`source` at `data` level;
/// assistant nests them under `data.message` and adds `data.usage`.
fn content_message_events(
    state: &mut FileState,
    event: &Value,
    data: &Value,
    ts: DateTime<Utc>,
    role: MessageRole,
) -> Vec<Result<AdapterYield, AdapterError>> {
    let is_assistant = role == MessageRole::Assistant;
    let missing = Value::Null;
    let message = if is_assistant {
        data.get("message").unwrap_or(&missing)
    } else {
        data
    };
    let seq = event.get("seq").and_then(Value::as_i64).unwrap_or(-1);
    let message_id = message
        .get("id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("{}:{seq}", state.session_id));

    let source_kind = message
        .get("source")
        .and_then(|source| source.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    // spec.md#model-part-provenance: only a genuine human prompt is
    // conversational; plugin/agent-instructions/subagent traffic is injected.
    let text_provenance = if is_assistant || source_kind == "user" {
        Provenance::Conversational
    } else {
        Provenance::Injected
    };

    let mut parts = Vec::new();
    if let Some(items) = message.get("content").and_then(Value::as_array) {
        for (ordinal, item) in items.iter().enumerate() {
            if let Some(part) = content_part(state, &message_id, ordinal, item, text_provenance) {
                parts.push(part);
            }
        }
    }

    let mut dsh = Map::new();
    dsh.insert("seq".to_owned(), json!(seq));
    for key in ["turn", "step"] {
        if let Some(value) = data.get(key) {
            dsh.insert(key.to_owned(), value.clone());
        }
    }
    if let Some(surface) = event.get("surfaceOp") {
        dsh.insert("surface_op".to_owned(), surface.clone());
    }
    if let Some(source) = message.get("source") {
        dsh.insert("source".to_owned(), source.clone());
    }
    if is_assistant && let Some(usage) = data.get("usage") {
        dsh.insert("usage".to_owned(), usage.clone());
    }

    let mut options = event_options(event);
    options.extend(dsh_options(dsh));

    let message_out = match role {
        MessageRole::User => Message::User {
            id: message_id,
            session_id: state.session_id.clone(),
            timestamp: ts,
            options,
        },
        MessageRole::Assistant => Message::Assistant {
            id: message_id,
            session_id: state.session_id.clone(),
            timestamp: ts,
            options,
        },
    };
    let mut events = Vec::with_capacity(parts.len() + 1);
    events.push(Ok(AdapterYield::Event(IngestEvent::Message(message_out))));
    events.extend(
        parts
            .into_iter()
            .map(|part| Ok(AdapterYield::Event(IngestEvent::Part(part)))),
    );
    events
}

/// One `content[]` block -> one [`Part`]. `tool-call` blocks are
/// runtime-produced regardless of the enclosing message's provenance.
fn content_part(
    state: &mut FileState,
    message_id: &str,
    ordinal: usize,
    item: &Value,
    text_provenance: Provenance,
) -> Option<Part> {
    let kind = item.get("type").and_then(Value::as_str)?;
    let (provenance, part_kind) = match kind {
        "text" => (
            text_provenance,
            PartKind::Text {
                text: extract_str(item, "text"),
            },
        ),
        "reasoning" => (
            text_provenance,
            PartKind::Reasoning {
                text: extract_str(item, "text"),
            },
        ),
        "tool-call" => {
            remember_tool_name(state, item.get("id"), item.get("name"));
            (
                Provenance::Injected,
                PartKind::ToolCall {
                    call_id: extract_str(item, "id"),
                    name: extract_str(item, "name"),
                    params: tool_call_params(item),
                    provider_executed: false,
                },
            )
        }
        _ => return None,
    };
    Some(Part {
        session_id: state.session_id.clone(),
        id: part_id(message_id, ordinal),
        message_id: message_id.to_owned(),
        ordinal: part_ordinal(ordinal),
        provenance,
        options: ProviderOptions::new(),
        kind: part_kind,
    })
}

/// `arguments` is a JSON-encoded string; parse it into `params`. A malformed
/// payload stays a JSON string rather than being dropped.
fn tool_call_params(item: &Value) -> Value {
    match item.get("arguments") {
        Some(Value::String(raw)) => {
            serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.clone()))
        }
        Some(other) => other.clone(),
        None => Value::Null,
    }
}

/// `tool/call` events and embedded `tool-call` parts both feed the
/// `toolCallId -> name` map used by ToolResult resolution.
fn remember_tool_name(state: &mut FileState, id: Option<&Value>, name: Option<&Value>) {
    let (Some(id), Some(name)) = (id.and_then(Value::as_str), name.and_then(Value::as_str)) else {
        return;
    };
    if let Some(name) = extract_self_str(&Value::String(name.to_owned())) {
        state.tool_names.insert(id.to_owned(), name);
    }
}

/// `system/message`: `data.message{role, content[], id, source}` + turn/step.
fn system_message_events(
    state: &FileState,
    event: &Value,
    data: &Value,
    ts: DateTime<Utc>,
) -> Vec<Result<AdapterYield, AdapterError>> {
    let missing = Value::Null;
    let message = data.get("message").unwrap_or(&missing);
    let (message_id, options) = message_meta(state, event, data, message);
    vec![Ok(AdapterYield::Event(IngestEvent::Message(
        Message::System {
            id: message_id,
            session_id: state.session_id.clone(),
            timestamp: ts,
            content: message.get("content").and_then(system_content),
            options,
        },
    )))]
}

/// Shared id + options assembly for the `data.message`-nested record types.
fn message_meta(
    state: &FileState,
    event: &Value,
    data: &Value,
    message: &Value,
) -> (String, ProviderOptions) {
    let seq = event.get("seq").and_then(Value::as_i64).unwrap_or(-1);
    let message_id = message
        .get("id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("{}:{seq}", state.session_id));
    let mut dsh = Map::new();
    dsh.insert("seq".to_owned(), json!(seq));
    for key in ["turn", "step"] {
        if let Some(value) = data.get(key) {
            dsh.insert(key.to_owned(), value.clone());
        }
    }
    if let Some(source) = message.get("source") {
        dsh.insert("source".to_owned(), source.clone());
    }
    if let Some(surface) = event.get("surfaceOp") {
        dsh.insert("surface_op".to_owned(), surface.clone());
    }
    let mut options = event_options(event);
    options.extend(dsh_options(dsh));
    (message_id, options)
}

/// `content: Option<Extracted<String>>` is a single string; a lone text part
/// unwraps to its text, anything richer becomes a compact JSON repr of the
/// real parts (lossless, never a synthesized placeholder).
fn system_content(content: &Value) -> Option<Extracted<String>> {
    if let Value::Array(items) = content
        && let [item] = items.as_slice()
        && item.get("type").and_then(Value::as_str) == Some("text")
    {
        return extract_str(item, "text");
    }
    Some(extract_compact_repr(content))
}

/// `tool/result`: `data.message{source.callId, content[{type:tool-result}], id}`.
fn tool_result_events(
    state: &FileState,
    event: &Value,
    data: &Value,
    ts: DateTime<Utc>,
) -> Vec<Result<AdapterYield, AdapterError>> {
    let missing = Value::Null;
    let message = data.get("message").unwrap_or(&missing);
    let (message_id, mut options) = message_meta(state, event, data, message);
    if let Some(seqs) = event.get("sourceEventSeqs") {
        if let Some(dsh) = options.get_mut(NAME).and_then(Value::as_object_mut) {
            dsh.insert("source_event_seqs".to_owned(), seqs.clone());
        }
    }

    let mut parts = Vec::new();
    if let Some(items) = message.get("content").and_then(Value::as_array) {
        for (ordinal, item) in items.iter().enumerate() {
            if item.get("type").and_then(Value::as_str) != Some("tool-result") {
                continue;
            }
            let call_id = extract_str(item, "toolCallId");
            // Name resolution mirrors claude-code: a miss (compaction pruned
            // the originating call) is `None`, never a fabricated string.
            let name = item
                .get("toolCallId")
                .and_then(Value::as_str)
                .and_then(|id| state.tool_names.get(id).cloned());
            parts.push(Part {
                session_id: state.session_id.clone(),
                id: part_id(&message_id, ordinal),
                message_id: message_id.clone(),
                ordinal: part_ordinal(ordinal),
                provenance: Provenance::Injected,
                options: ProviderOptions::new(),
                kind: PartKind::ToolResult {
                    call_id,
                    name,
                    is_failure: item
                        .get("isError")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    result: item.get("content").cloned().unwrap_or(Value::Null),
                },
            });
        }
    }

    let mut events = Vec::with_capacity(parts.len() + 1);
    events.push(Ok(AdapterYield::Event(IngestEvent::Message(
        Message::Tool {
            id: message_id,
            session_id: state.session_id.clone(),
            timestamp: ts,
            options,
        },
    ))));
    events.extend(
        parts
            .into_iter()
            .map(|part| Ok(AdapterYield::Event(IngestEvent::Part(part)))),
    );
    events
}

/// `compaction/summary`: the summary text is content the model saw after
/// compaction, so it is carried as a System message rather than dropped.
fn compaction_summary_event(
    state: &FileState,
    event: &Value,
    data: &Value,
    ts: DateTime<Utc>,
) -> Option<Result<AdapterYield, AdapterError>> {
    let seq = event.get("seq").and_then(Value::as_i64).unwrap_or(-1);
    let compaction_id = data
        .get("compactionId")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| seq.to_string());
    let content = system_content(data.get("summary")?)?;
    let mut dsh = Map::new();
    dsh.insert("seq".to_owned(), json!(seq));
    dsh.insert("compaction_id".to_owned(), json!(compaction_id));
    if let Some(turn) = data.get("turn") {
        dsh.insert("turn".to_owned(), turn.clone());
    }
    let options = {
        let mut options = event_options(event);
        options.extend(dsh_options(dsh));
        options
    };
    Some(Ok(AdapterYield::Event(IngestEvent::Message(
        Message::System {
            id: format!("{}:compaction:{compaction_id}", state.session_id),
            session_id: state.session_id.clone(),
            timestamp: ts,
            content: Some(content),
            options,
        },
    ))))
}

/// `session/title`: UI metadata preserved as a System carrier.
fn session_title_event(
    state: &FileState,
    event: &Value,
    data: &Value,
    ts: DateTime<Utc>,
) -> Option<Result<AdapterYield, AdapterError>> {
    let seq = event.get("seq").and_then(Value::as_i64).unwrap_or(-1);
    let title = extract_str(data, "title")?;
    let mut dsh = Map::new();
    dsh.insert("seq".to_owned(), json!(seq));
    for key in ["messageSeqs", "source"] {
        if let Some(value) = data.get(key) {
            dsh.insert(key.to_owned(), value.clone());
        }
    }
    let options = {
        let mut options = event_options(event);
        options.extend(dsh_options(dsh));
        options
    };
    Some(Ok(AdapterYield::Event(IngestEvent::Message(
        Message::System {
            id: format!("{}:title:{seq}", state.session_id),
            session_id: state.session_id.clone(),
            timestamp: ts,
            content: Some(title),
            options,
        },
    ))))
}

/// `options.source = {adapter, raw_record}` with the whole event preserved.
/// `data.stream` (assistant chunk deltas) is removed first: it is the
/// transport encoding of content already present in `message.content`, and
/// keeping it would double every assistant message's raw record.
fn event_options(event: &Value) -> ProviderOptions {
    let mut raw = event.clone();
    if let Some(data) = raw.get_mut("data").and_then(Value::as_object_mut) {
        data.remove("stream");
    }
    source_options(NAME, &raw)
}

fn dsh_options(dsh: Map<String, Value>) -> ProviderOptions {
    let mut options = ProviderOptions::new();
    options.insert(NAME.to_owned(), Value::Object(dsh));
    options
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;
    use tempfile::TempDir;
    use tokio_stream::StreamExt;

    const SESSION_ID: &str = "11111111-2222-4333-8444-555555555555";

    /// A redacted transcript modeled on real dsh records: header, config
    /// snapshots, system prompt, a human prompt, a plugin-injected runtime
    /// context, an assistant turn with reasoning/text/tool-call, the mirrored
    /// `tool/call`, its `tool/result`, skipped lifecycle/telemetry records,
    /// a compaction summary and a title.
    fn fixture_lines() -> Vec<String> {
        [
            json!({"type":"session","version":3,"id":SESSION_ID,"createdAt":1794322344330,"cwd":"/tmp/dshfixture/project","isSeeded":false,"delegationDepth":0}).to_string(),
            json!({"type":"permission/preset","seq":1,"time":1794322344000,"data":{"preset":"default"}}).to_string(),
            json!({"type":"sandbox/mode","seq":2,"time":1794322344001,"data":{"mode":"danger-full-access"}}).to_string(),
            json!({"type":"system/message","seq":7,"time":1794322344565,"data":{"turn":1,"step":1,"message":{"role":"system","id":"sys-1","source":{"kind":"plugin"},"content":[{"type":"text","text":"You are a coding agent."}]}}}).to_string(),
            json!({"type":"user/message","seq":8,"time":1794322344566,"data":{"id":"user-1","role":"user","source":{"kind":"user"},"surfaceOp":"append","content":[{"type":"text","text":"Review the diff."}]}}).to_string(),
            json!({"type":"user/message","seq":9,"time":1794322344567,"data":{"id":"user-2","role":"user","source":{"kind":"plugin","plugin":"@dsh/system-prompt","form":"snapshot"},"surfaceOp":"append","content":[{"type":"text","text":"Current runtime context."}]}}).to_string(),
            json!({"type":"assistant/message","seq":14,"time":1794322352038,"data":{"turn":1,"step":1,"usage":{"inputTokens":100,"outputTokens":20,"totalTokens":120},"message":{"role":"assistant","id":"asst-1","source":{"kind":"model","provider":"cpa","model":"value"},"content":[{"type":"reasoning","text":"thinking"},{"type":"text","text":"I will look."},{"type":"tool-call","id":"call_1","name":"bash","arguments":"{\"command\":\"git status\"}"}]},"stream":[{"type":"chunk","chunk":{"type":"text"}}]}}).to_string(),
            json!({"type":"tool/call","seq":15,"time":1794322352043,"data":{"turn":1,"step":1,"callId":"call_1","name":"bash","arguments":"{\"command\":\"git status\"}"}}).to_string(),
            json!({"type":"tool/result","seq":16,"time":1794322352775,"data":{"turn":1,"step":1,"message":{"role":"user","id":"tool-1","source":{"kind":"tool","callId":"call_1"},"content":[{"type":"tool-result","toolCallId":"call_1","content":[{"type":"text","text":"clean"}],"isError":false}]},"sourceEventSeqs":[15],"surfaceOp":"append"}}).to_string(),
            json!({"type":"turn/end","seq":17,"time":1794322353000,"data":{"turn":1}}).to_string(),
            json!({"type":"todo/write","seq":18,"time":1794322353001,"data":{"todos":[{"content":"x","status":"pending"}]}}).to_string(),
            json!({"type":"agent/inbox/spliced","seq":19,"time":1794322353002,"data":{"inserted":[]}}).to_string(),
            json!({"type":"assistant/attempt","seq":20,"time":1794322353003,"data":{"turn":1,"stream":[]}}).to_string(),
            json!({"type":"compaction/start","seq":21,"time":1794322353004,"data":{"compactionId":"comp-1","turn":1}}).to_string(),
            json!({"type":"compaction/summary","seq":22,"time":1794322353005,"data":{"compactionId":"comp-1","turn":1,"summary":[{"type":"text","text":"Summary of earlier work."}]}}).to_string(),
            json!({"type":"session/title","seq":23,"time":1794322353006,"data":{"title":"Review task","messageSeqs":[8],"source":{"kind":"fallback"}}}).to_string(),
            json!({"type":"llm/retry","seq":24,"time":1794322353007,"data":{"attempt":1}}).to_string(),
        ]
        .into_iter()
        .collect()
    }

    fn write_transcript(dir: &Path, name: &str, lines: &[String]) {
        std::fs::create_dir_all(dir).unwrap();
        let file = std::fs::File::create(dir.join(name)).unwrap();
        let mut encoder = zstd::stream::write::Encoder::new(file, 0).unwrap();
        for line in lines {
            encoder.write_all(line.as_bytes()).unwrap();
            encoder.write_all(b"\n").unwrap();
        }
        encoder.finish().unwrap();
    }

    fn corpus(lines: &[String]) -> TempDir {
        let root = TempDir::new().unwrap();
        write_transcript(
            &root
                .path()
                .join("--tmp-dshfixture-project--")
                .join(SESSION_ID),
            TRANSCRIPT_ZSTD,
            lines,
        );
        root
    }

    struct Run {
        sessions: Vec<Session>,
        messages: Vec<Message>,
        parts: Vec<Part>,
        errors: Vec<String>,
    }

    async fn run(root: &Path) -> Run {
        let adapter = DshAdapter::new(root);
        let oracle = super::super::NoopOracle;
        let mut stream = adapter.events_with(&oracle);
        let mut run = Run {
            sessions: Vec::new(),
            messages: Vec::new(),
            parts: Vec::new(),
            errors: Vec::new(),
        };
        while let Some(item) = stream.next().await {
            match item {
                Ok(AdapterYield::Event(IngestEvent::Session(session))) => {
                    run.sessions.push(session);
                }
                Ok(AdapterYield::Event(IngestEvent::Message(message))) => {
                    run.messages.push(message);
                }
                Ok(AdapterYield::Event(IngestEvent::Part(part))) => run.parts.push(part),
                Ok(AdapterYield::Failed { error, .. }) => run.errors.push(error.to_string()),
                Ok(AdapterYield::Skipped { .. } | AdapterYield::SkippedBatch { .. }) => {}
                Err(error) => run.errors.push(error.to_string()),
            }
        }
        run
    }

    #[tokio::test]
    async fn ingests_session_messages_and_parts() {
        let root = corpus(&fixture_lines());
        let run = run(root.path()).await;
        assert!(run.errors.is_empty(), "errors: {:?}", run.errors);

        assert_eq!(run.sessions.len(), 1);
        let session = &run.sessions[0];
        assert_eq!(session.id, SESSION_ID);
        assert_eq!(session.project.as_ref(), "/tmp/dshfixture/project");
        assert_eq!(session.source_agent, NAME);
        assert_eq!(session.parent_session_id, None);
        assert_eq!(
            session.created_at.timestamp_millis(),
            1794322344330,
            "createdAt is epoch millis"
        );
        let dsh = &session.options[NAME];
        assert_eq!(dsh["project_source"], json!("cwd"));
        assert_eq!(dsh["delegationDepth"], json!(0));

        // system prompt + 2 user + assistant + tool + compaction + title = 7
        assert_eq!(
            run.messages.len(),
            7,
            "messages: {:?}",
            run.messages.iter().map(Message::id).collect::<Vec<_>>()
        );

        let system = &run.messages[0];
        assert!(matches!(system, Message::System { .. }));
        let Message::System { content, .. } = system else {
            unreachable!()
        };
        assert_eq!(
            content.as_ref().map(|c| c.as_str()),
            Some("You are a coding agent.")
        );

        let user = &run.messages[1];
        assert!(matches!(user, Message::User { .. }));

        let plugin = &run.messages[2];
        assert!(matches!(plugin, Message::User { .. }));

        let assistant = &run.messages[3];
        assert!(matches!(assistant, Message::Assistant { .. }));
        let Message::Assistant { options, .. } = assistant else {
            unreachable!()
        };
        assert_eq!(options[NAME]["usage"]["totalTokens"], json!(120));
        assert_eq!(options[NAME]["source"]["provider"], json!("cpa"));
        assert_eq!(options[NAME]["turn"], json!(1));

        let tool = &run.messages[4];
        assert!(matches!(tool, Message::Tool { .. }));

        assert!(
            matches!(&run.messages[5], Message::System { .. }),
            "compaction summary"
        );
        assert!(
            matches!(&run.messages[6], Message::System { .. }),
            "session title"
        );

        // Parts: user text x2, assistant reasoning+text+tool-call, tool-result.
        assert_eq!(
            run.parts.len(),
            6,
            "parts: {:?}",
            run.parts
                .iter()
                .map(|p| format!("{:?}", p.kind))
                .collect::<Vec<_>>()
        );

        // Human prompt part is conversational; plugin part is injected.
        assert_eq!(run.parts[0].provenance, Provenance::Conversational);
        assert_eq!(run.parts[1].provenance, Provenance::Injected);

        // Assistant parts keep source order: reasoning, text, tool-call.
        assert!(matches!(&run.parts[2].kind, PartKind::Reasoning { .. }));
        assert!(matches!(&run.parts[3].kind, PartKind::Text { .. }));
        let PartKind::ToolCall {
            call_id,
            name,
            params,
            provider_executed,
        } = &run.parts[4].kind
        else {
            panic!("expected tool call, got {:?}", run.parts[4].kind);
        };
        assert_eq!(call_id.as_ref().map(|c| c.as_str()), Some("call_1"));
        assert_eq!(name.as_ref().map(|n| n.as_str()), Some("bash"));
        assert_eq!(params, &json!({"command":"git status"}));
        assert!(!provider_executed);
        assert_eq!(run.parts[4].provenance, Provenance::Injected);

        // Tool result resolves its name through the tool/call mirror.
        let PartKind::ToolResult {
            call_id,
            name,
            is_failure,
            result,
        } = &run.parts[5].kind
        else {
            panic!("expected tool result, got {:?}", run.parts[5].kind);
        };
        assert_eq!(call_id.as_ref().map(|c| c.as_str()), Some("call_1"));
        assert_eq!(name.as_ref().map(|n| n.as_str()), Some("bash"));
        assert!(!is_failure);
        assert_eq!(result, &json!([{"type":"text","text":"clean"}]));

        // part_id convention: message_id:ordinal.
        assert!(run.parts[4].id.starts_with("asst-1:"));
        assert_eq!(run.parts[4].message_id, "asst-1");
        assert_eq!(run.parts[5].message_id, "tool-1");
    }

    #[tokio::test]
    async fn delegated_session_links_parent() {
        let mut lines = fixture_lines();
        lines[0] = json!({"type":"session","version":3,"id":"child-1","createdAt":1794322344330,"cwd":"/tmp/dshfixture/project","parentSession":"parent-9","origin":"subagent","isSeeded":false,"delegationDepth":1}).to_string();
        let root = TempDir::new().unwrap();
        write_transcript(
            &root
                .path()
                .join("--tmp-dshfixture-project--")
                .join("child-1"),
            TRANSCRIPT_ZSTD,
            &lines,
        );
        let run = run(root.path()).await;
        assert!(run.errors.is_empty(), "errors: {:?}", run.errors);
        let session = &run.sessions[0];
        assert_eq!(session.id, "child-1");
        assert_eq!(session.parent_session_id.as_deref(), Some("parent-9"));
        assert_eq!(session.source_agent, SUBAGENT_AGENT);
    }

    #[tokio::test]
    async fn missing_header_is_a_counted_failure() {
        let root = TempDir::new().unwrap();
        write_transcript(
            &root.path().join("--tmp--").join("noheader"),
            TRANSCRIPT_ZSTD,
            &[
                json!({"type":"user/message","seq":1,"time":1,"data":{"id":"u","content":[]}})
                    .to_string(),
            ],
        );
        let run = run(root.path()).await;
        assert_eq!(run.errors.len(), 1);
        assert!(run.errors[0].contains("no session header"));
        assert!(run.sessions.is_empty());
    }

    #[tokio::test]
    async fn bucket_decodes_when_cwd_absent() {
        let mut lines = fixture_lines();
        lines[0] = json!({"type":"session","version":3,"id":SESSION_ID,"createdAt":1794322344330,"isSeeded":false,"delegationDepth":0}).to_string();
        let root = corpus(&lines);
        let run = run(root.path()).await;
        assert!(run.errors.is_empty(), "errors: {:?}", run.errors);
        assert_eq!(run.sessions[0].project.as_ref(), "/tmp/dshfixture/project");
        assert_eq!(
            run.sessions[0].options[NAME]["project_source"],
            json!("bucket")
        );
    }

    struct FixedOracle {
        max_ts: Option<i64>,
    }

    impl super::super::SkipOracle for FixedOracle {
        fn session_max_ts(&self, _session_id: &str) -> Option<i64> {
            self.max_ts
        }
    }

    #[tokio::test]
    async fn fresh_sessions_are_skipped() {
        let root = corpus(&fixture_lines());
        let adapter = DshAdapter::new(root.path());
        // Last ingested record time is the session/title at ...3006 ms ->
        // micros 1794322353006000; a stored max at/after it means fresh.
        let oracle = FixedOracle {
            max_ts: Some(1_794_322_353_006_000),
        };
        let mut stream = adapter.events_with(&oracle);
        let mut events = 0usize;
        let mut batches = 0usize;
        while let Some(item) = stream.next().await {
            match item {
                Ok(AdapterYield::Event(_)) => events += 1,
                Ok(AdapterYield::SkippedBatch { count, .. }) => batches += count,
                _ => {}
            }
        }
        assert_eq!(events, 0, "fresh file must not re-emit");
        assert_eq!(batches, 1, "one skipped session");
    }

    #[tokio::test]
    async fn stale_sessions_reemit() {
        let root = corpus(&fixture_lines());
        let adapter = DshAdapter::new(root.path());
        let oracle = FixedOracle { max_ts: Some(1) };
        let mut stream = adapter.events_with(&oracle);
        let mut events = 0usize;
        while let Some(item) = stream.next().await {
            if matches!(item, Ok(AdapterYield::Event(_))) {
                events += 1;
            }
        }
        assert_eq!(events, 14, "1 session + 7 messages + 6 parts");
    }

    #[test]
    fn probe_default_finds_dsh_sessions() -> anyhow::Result<()> {
        crate::adapter::test_support::assert_probe_default(&DshFactory, &[".dsh", "sessions"])
    }

    #[tokio::test]
    async fn discover_counts_transcripts() {
        let root = corpus(&fixture_lines());
        let adapter = DshAdapter::new(root.path());
        assert_eq!(adapter.discover().await.unwrap(), 1);
        let empty = TempDir::new().unwrap();
        assert_eq!(DshAdapter::new(empty.path()).discover().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn plain_jsonl_variant_is_read() {
        let root = TempDir::new().unwrap();
        let dir = root.path().join("--tmp--").join("plain-1");
        std::fs::create_dir_all(&dir).unwrap();
        let mut file = std::fs::File::create(dir.join(TRANSCRIPT_PLAIN)).unwrap();
        for line in fixture_lines() {
            writeln!(file, "{line}").unwrap();
        }
        let run = run(root.path()).await;
        assert!(run.errors.is_empty(), "errors: {:?}", run.errors);
        assert_eq!(run.sessions.len(), 1);
        assert_eq!(run.sessions[0].project.as_ref(), "/tmp/dshfixture/project");
    }
}
