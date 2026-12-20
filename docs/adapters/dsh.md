# dsh

Last verified: 2026-12-20, against the dsh session writer observed on the reference corpus (173 session transcripts under `~/.dsh/sessions`, format `session.v3.jsonl.zstd`).

Format notes and the decision record for the `dsh` adapter, which reads the local session store of the dsh agent harness (DeepSeek Harness). The adapter code in `packages/pond/src/adapter/dsh.rs` stays authoritative for extraction behavior; this document records facts about the upstream format and the choices made against them.

## Upstream pointers

- Product: the dsh CLI harness; sessions are written by its session store as one zstd-compressed JSONL event log per session. The writer is closed-source in the sense that no public repo was consulted; every shape below was verified empirically against the reference corpus (decompressed and surveyed record-by-record).
- Layout: `<root>/<cwd-bucket>/<session-uuid>/session.v3.jsonl.zstd` plus an empty `session.lock` sidecar. `<root>` defaults to `~/.dsh/sessions`. `<cwd-bucket>` encodes the working directory (`--tmp-dshfixture-project--` for `/tmp/dshfixture/project`, `--tmp--` for `/tmp`); the authoritative cwd is the `cwd` field of the leading `session` header record.
- Record envelope: `{"type","seq","time","data"}` for every record after the flat `session` header. `time` is epoch milliseconds. `seq` is a per-file monotonic counter.

## Decision table

| # | Decision | Resolution | Evidence |
|---|----------|------------|----------|
| 1 | `source_agent` brand | `dsh`; delegated sessions carry `dsh/subagent`. | `AdapterFactory::name()`; header `origin: "subagent"` + `parentSession`. |
| 2 | Session identity | The `session` header's `id` (a UUID, identical to the session directory name on every observed file). Falls back to the directory name when the header lacks `id`. Composite ids are never built, so no separator question arises. | 169/169 headers carry `id`; dir name == `id` on all sampled files. |
| 3 | Project resolution | `Session.project` = header `cwd` (always present in the corpus). Fallback: decode the `<cwd-bucket>` directory name (`--` wrap, `-` for `/`), recorded as `options.dsh.project_source: "bucket"`. Neither present -> typed schema error for the file. | Header survey: `cwd` on every session record. |
| 4 | Ordering key | Envelope `time` (epoch ms -> `DateTime<Utc>`); ties keep file order, which is `seq` order. Records without `time` inherit the previous record's timestamp, then the file mtime. | Every enveloped record carries `time`; `seq` is monotonic per file. |
| 5 | Tool-call correlation | `tool-call` content parts carry `id` + `name` + `arguments` (a JSON-encoded string, parsed into `params`). `tool/result` blocks carry `toolCallId`; the name resolves through a per-file `toolCallId -> name` map fed by `tool/call` events and embedded `tool-call` parts. A miss is `name: None`. | Corpus: `tool/call` events are an exact 1:1 mirror of assistant `tool-call` parts (68752 == 68752, zero divergence); every `tool/result` `toolCallId` resolves. |
| 6 | Provenance | `user/message` text/reasoning parts: `Conversational` iff `source.kind == "user"`, else `Injected` (`plugin`, `agent-instructions`, `agent-message`, `subagent-settled`). `assistant/message` parts: `Conversational`. `tool-call`/`tool-result` parts and all tool output: `Injected`. | `source.kind` census on the corpus: user 4044, agent-instructions 1807, plugin 3209, agent-message 4, subagent-settled 4; assistant source kind is always `model`. |
| 7 | Lineage | `parentSession` header field -> `parent_session_id`; `origin`/`delegationDepth` preserved in `options.dsh`; `source_agent` = `dsh/subagent` when a parent is named. `parent_message_id` stays `None` (the link is session-level only). | Delegated headers carry `parentSession`, `origin: "subagent"`, `delegationDepth: 1`. |
| 8 | Deliberate non-capture | `tool/call` (exact mirror of assistant `tool-call` parts; feeds the name map only); `agent/inbox/spliced` (transport; deliveries resurface as `user/message`); `assistant/attempt`, `llm/retry*` (failed/partial stream telemetry); `turn/*`, `step/*` (lifecycle); `request/header`, `request/context` (per-request config; provider/model captured per assistant message); `todo/write`, `permission/preset`, `sandbox/mode`, `approval/policy`, `session/title-llm-request` (agent state/config snapshots); `compaction/start|end|prune` (bookkeeping — the summary IS captured); `subagent/descriptor`, `subagent/catalog` (delegation metadata). `data.stream` chunk deltas on `assistant/message` are dropped from `raw_record`: they are the transport encoding of the assembled `message.content`. Undelivered `agent/inbox/spliced` insertions are not conversation records. | Record-type census across 169 transcripts; module docs in `dsh.rs` carry the same list. |
| 9 | Restore face | `restore_unsupported`: the transcript is an append-only event log whose compaction/prune records rewrite model-visible context; a rebuilt log would be a synthesized stream, not the source's. The reason names `pond resume <id> --to <target>`. | Rows 8 and 10. |
| 10 | Freshness oracle | Peek decompresses the transcript and returns the latest `time` among ingested record types only (`SourceWatermark::At`, ms -> micros). A zstd stream cannot be tail-read (frames carry no content-size field), so unchanged files cost one decompress per sync but no Lance writes; changed files decompress twice. Any decode failure peeks `Opaque` so the real error surfaces at emit. | `zstd -lv` on the corpus: multi-frame files, `Frame_Content_Size` flag unset on every frame checked. |
| 11 | Windows | Not yet captured; dsh session paths and the `--` bucket encoding are platform-independent strings, and the adapter reads bytes only. A Windows capture is future work. | — |

## Field history

No public writer history exists; the format is at `version: 3` on every observed header. The adapter accepts `session.v3.jsonl.zstd` and, defensively, a plain `session.v3.jsonl` should a future writer drop compression.

## Extra format notes

- `surfaceOp` on `user/message` and `tool/result` is `"append"` or an object `{"op":"replace","startSeq":N,"endSeq":M}` — an in-place edit of earlier surface messages. Pond has no delete/replace event, so both the replaced and replacing messages ingest; the op is preserved verbatim in `options.dsh.surface_op`.
- `user/message` content can embed `reasoning` and `tool-call` parts (subagent closing messages carry the child's full transcript tail); the generic part mapper handles them and marks tool parts `Injected`.
- `tool/result` count exceeds `tool/call` count on the corpus (75557 vs 68752): retries and repeated results per call id are normal; name resolution is by id, not by count.
- `request/header` carries the full tool-schema snapshot per request — large and redundant across a session; deliberately not captured (row 8).
