# Remote embedding backfill experiment

An independent draft on main, using the existing synchronous Rust HTTP library already present via hf-hub. No service deployment or Python. Remote model identifiers include the provider and a versioned input policy, so hosted vectors cannot be silently mixed with the native Hindsight/Candding trial. Keep those distinct until pinned-revision numerical parity and matching truncation have been demonstrated.

## Models and prices

- `remote:hindsight/hs-embed-1-v1`: 384 dimensions; 128 texts per request; USD 0.005 per million input tokens.
- `remote:cloudflare/embeddinggemma-2-v1`: 128/256/512/768 dimensions; trial cap 32 texts per request; USD 0.0017 per million input tokens.

At two billion tokens the published input rates are USD 10 and USD 3.40 respectively. Rates/free allowances and quota should be checked before a real backfill. There is no asynchronous batch-job integration yet. The trial uses synchronous batched inference over HTTPS and existing Lance window commits. It sends only Pond's stored search_text (query text for remote search), never full session payloads, but that text may contain secrets or confidential information.

## Explicit consent and scratch store only

Review provider terms and the source data before using this feature. Do not upload restricted, legal, medical or credential-bearing material. Use a new scratch dataset/prefix of the correct width. Ingest with embeddings disabled; use a separate configuration for the embedding pass. For example:

```toml
[embeddings]
enabled = true
model = "remote:hindsight/hs-embed-1-v1"
dim = 384
```

Supply the key securely in the process environment as `POND_HINDSIGHT_API_KEY`; for Cloudflare use `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` and select its model/dimension. Never put keys into config, a command history or a repository.

```sh
POND_REMOTE_EMBEDDINGS=1 POND_REMOTE_MAX_INPUT_BYTES=1000000 pond optimize --only embed
pond optimize --only index
```

Use the correct scratch config/storage path for both commands. The byte budget limits the UTF-8 bytes of input sent, not the monetary cost or provider token count; it includes prefixes and is reserved before each call. Provider billing is authoritative. The fixed first-trial input policy caps each text (including any prefix) at 8192 UTF-8 bytes, with a valid character boundary. This is deliberately different from the native model's 512-token truncation. Adjusting this policy requires a distinct model identity or complete re-embedding. A batch failure stops the command; no automatic retries or provider fallback. Already committed windows are resumable, but work billed before an uncommitted window may be charged again. Budget resets when a new process starts. Use separate provider account limits for a true spend cap.

Ordinary sync with a remote model enabled and writable serve are refused. Remote queries require the same explicit per-process consent, key and budget. Never enable remote mode in scheduled services. Mixed-model stores are refused for remote backfill/search; the existing local model-swap workflow is unchanged. Do not switch the native reader to hosted vectors until numerical parity is established.

## Validation

```sh
cargo fmt --all
cargo check --locked -p pond-db
cargo test --locked -p pond-db --lib embed::remote::tests
```

CI uses only synthetic response fixtures. No API key, external inference request or private corpus is required. Follow up with a synthetic paid smoke request on an approved account, then a small explicitly approved real-data trial. Record throughput, billed tokens, commit time and retrieval quality; add bounded concurrency and provider-specific rate-limit handling only after measuring. Store-level safety and the additional API response shape must be verified against live provider replies before merging upstream.

References: https://docs.hindsight.ai/inference/self-hosted/ and https://developers.cloudflare.com/workers-ai/models/embeddinggemma-2/.
