# Candding / Hindsight native trial

This is a fork-only experiment until CPU, Metal and CUDA correctness and throughput are demonstrated. Keep the default E5 backend and BM25 behaviour unchanged. BGE is a known Candding catalog model used to validate the new adapter before trying the Hindsight custom ModernBERT descriptor.

## Build and resolve the lockfile

From the fork root using the repository's pinned Rust toolchain:

```sh
cargo fmt --all
cargo check -p pond-db --features candding-backend
git diff -- Cargo.lock
cargo test --locked -p pond-db --lib
cargo check --locked -p pond-db --features candding-backend
cargo clippy --locked -p pond-db --features candding-backend --all-targets -- -D warnings
cargo build --locked --release -p pond-db --features candding-backend
```

Commit the reviewed Cargo.lock change in PR 1 before submitting upstream. Inspect `cargo tree -p pond-db --features candding-backend -d`: Candding 0.1.0 uses Candle 0.11 while Pond uses 0.10. Resolve this deliberately after compatibility tests; do not silently update the rest of the lockfile. Candding is optional, and Windows has not been verified by its maintainers. Run the existing Windows/default-feature gate as well.

## Native model tests

CPU-only host:

```sh
POND_EXPECT_DEVICE=cpu cargo test --locked --release -p pond-db --lib --features candding-backend candding_bge_smoke -- --ignored --nocapture
POND_EXPECT_DEVICE=cpu cargo test --locked --release -p pond-db --lib --features candding-backend hindsight_native_smoke -- --ignored --nocapture
```

Apple Silicon: run the same commands with `POND_EXPECT_DEVICE=metal` (macOS target automatically enables Metal). NVIDIA host: use `POND_EXPECT_DEVICE=cuda` and `--features candding-backend,cuda`. The expected device assertion prevents a fallback from being mistaken for native GPU success.

Compare Hindsight vectors with a reference SentenceTransformers/TEI implementation using identical truncation, pooling and normalization. Require numerical agreement and check retrieval ranking before relying on the smoke test alone. Confirm Hindsight's exact mmBERT/ModernBERT checkpoint loads; a shared architecture label does not establish parity.

## Throughput and peak memory

Use a representative, locally retained UTF-8 text file with one nonempty message per line, ideally a fixed sample of 10,000 production search_text rows. Do not upload private conversations as CI artifacts. Run the same workload on each supported device:

```sh
POND_EXPECT_DEVICE=cpu POND_EMBED_BENCH_INPUT=/path/to/local/sample.txt \
  cargo test --locked --release -p pond-db --lib --features candding-backend compare_e5_hindsight_inference -- --ignored --nocapture
```

The benchmark warms each model separately, caps inputs at the existing 512 tokens and preserves the existing 32-message batch and 2,048-message window. It reports inference throughput including tokenization; it excludes model load and Lance/S3 writes. Record peak RSS separately (Linux: /usr/bin/time -v; macOS: /usr/bin/time -l plus phys_footprint where available). Measure full sync with embeddings disabled and enabled on two isolated scratch stores; record messages/s, peak memory, bytes transferred and commit counts. Compare retrieval quality on the same labelled agent queries. Do not change the context cap or defaults until data supports it.

## Local trial

Use a new local or S3 scratch store. The existing model selector is sufficient:

```toml
[embeddings]
enabled = true
model = "hindsight-ai/hs-embed-1"
dim = 384
```

Run `pond sync`, `pond optimize`, `pond status`, then `pond search --mode vector "how was the compiler configured"`. Repeat with BGE and the baseline E5 in separate stores. All have 384-dimensional vectors, but their distance spaces differ. For a future in-place production switch, first pause writers and vector readers, verify a restorable backup, then complete `pond optimize --force-embed` including index rebuild. Verify no stale-model rows before resuming. A failed or interrupted migration is not safe for vector queries. The forced maintenance path now counts stale rows exactly (including mixed-model retries), probes both query and document embeddings before dropping the old index, and refuses to continue to the index stage if stale rows remain. This does not replace pausing readers/writers; other paths still assume a single active model.

## Upstream review gates

1. PR 1: resolve lockfile, build on Linux/macOS, preserve E5 behaviour, prove BGE smoke and default Windows compatibility. Review dependency size and the duplicate Candle versions; seek a single version where feasible.
2. PR 2: verify Hindsight checkpoint, exact model revision, query/document equivalence, reference cosine parity, CPU/Metal/CUDA smoke. Keep the default unchanged.
3. PR 3: record real benchmark data and refine the operational trial, including safe model-switch/resume. Only promote upstream after these gates pass.

References: https://github.com/rust-dd/candding and https://huggingface.co/hindsight-ai/hs-embed-1.
