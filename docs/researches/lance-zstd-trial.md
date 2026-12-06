# Lance 15 native JSON compression trial

This branch updates the entire Lance crate family from 14.0.2 to 15.0.0 and the direct Arrow/Parquet dependencies from 58.3 to 59.2. The optional `json-zstd` feature puts native Zstd level 3 and a 16 KiB mini-chunk hint on the JSONB fields (`options` and `parts.variant_data`). All canonical JSON extension metadata is preserved. The normal build remains unchanged apart from dependency versions.

## Why this is experimental

Pond's historical test (#89) found little benefit from tiny independently compressed mini-blocks; full-window compression of the payloads reached 4.8–7.4x. That is not a measured ratio for this branch. Native Lance 2.1 still ignores binary metadata hints of 32 KiB or larger. Actual block sizes depend on structural layout and data; large values may use per-value fullzip compression. FSST and native Zstd must be compared on the same payloads. We keep file version 2.1 because Pond uses legacy blob columns. Do not opt into unstable 2.3 or switch to Blob v2 here.

## Build and local test

```sh
cargo fmt --all
cargo check -p pond-db --features json-zstd
cargo test --locked -p pond-db --lib --features json-zstd json_compression_keeps_extension_and_stable_format
cargo test --locked --release -p pond-db --lib --features json-zstd json_compression_storage_trial -- --ignored --nocapture
```

For a meaningful estimate, use a local representative JSONL sample of stored JSONB values (decoded to JSON text, one JSON value per line). The benchmark compares baseline, default Zstd, 16 KiB and 24 KiB Zstd, and FSST. It records data-file bytes, write time, three individual point reads (verified against the original values), and full scan/verification timings. It checks every value. The built-in synthetic fixture contains repetitive tool output and varied less-compressible content and is useful for smoke testing, not a forecast of production storage. Never upload private agent logs to CI.

## Scratch S3 trial

Build both baseline and trial binaries from the same commit (without and with `--features json-zstd`). Ingest identical locally retained logs into separate fresh S3 prefixes with embeddings disabled. Verify table schemas carry the expected codec metadata, compare actual object bytes, transfer bytes, sync time, point/session retrieval, SQL JSON extraction, compaction and restore. Confirm canonical values round-trip, including large binary attachment payloads. Test incompressible and oversized JSON, nullable values, interrupted compaction and concurrent reader behaviour. A native metadata hint does not necessarily cause every page to use the desired structural codec.

Existing stores are not automatically migrated by this PR. Keep their writers on the old version during testing. After validation, assess a separate explicit metadata change + re-encode plan using Lance's native APIs or a verified scratch copy. Preserve the JSON extension, schema, row IDs, and retention guarantees. Do not blindly rewrite or delete production data. Report live data/index bytes separately from historical versions. A large storage benefit is a target, not an established outcome.

The 15.0.0 release includes breaking transaction/index/compaction API changes. Resolve compilation and integration regressions before any merge or mixed-version writer deployment. The CI-generated Cargo.lock has been committed with its exact runner-verified Git hash. Review the dependency diff, run full upstream gates, and keep the upgrade independently reviewable from the earlier embedding stack.

References:
- https://github.com/lance-format/lance/releases/tag/v15.0.0
- https://lance.org/format/file/encoding/
- https://github.com/tenequm/pond/issues/89
