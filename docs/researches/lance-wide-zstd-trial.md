# Stable 2.2 wide-Zstd scratch-store trial

Stacked on the Lance 15 engine upgrade. This is a draft, not a production migration. The `json-zstd-wide` build feature selects stable format 2.2, native Blob v2 for part attachments, Zstd level 3 and explicitly forced 2 MiB miniblocks on the canonical JSON fields. It preserves the legacy 2.1 build when the feature is off. Existing 2.1 stores are refused for writable opens with this feature; existing 2.2 tables also need matching JSON codec metadata. Never mix writer builds. URL file-part values are still stored as literal UTF-8 bytes, not external blob references.

## Measured codec selection

Lance 15.0.0 released wheel; 212 public Pond adapter fixtures; 5,842 JSON records; 14,417,885 bytes of JSON text. All 21 tested modes verified every value and three individual point reads. No production data was uploaded. This isolated probe used Arrow JSON input converted by Lance to JSONB. It did not ingest complete canonical Pond tables or measure indexes, manifests, retained versions, peak RSS or S3 I/O.

| Format and codec | Data-file bytes | Baseline / size | Write ms | 3 local point reads ms | Scan/verify ms |
|---|---:|---:|---:|---:|---:|
| 2.1 default | 6,161,284 | 1.000 | 90.0 | 1.1 | 122.4 |
| 2.1 explicit Zstd 24 KiB L3 | 6,161,401 | 1.000 | 80.9 | 1.1 | 96.6 |
| 2.1 explicit Zstd 24 KiB L9 | 5,919,481 | 1.041 | 128.0 | 1.0 | 112.1 |
| 2.2 forced miniblock Zstd 256 KiB L3 | 3,395,367 | 1.815 | 74.5 | 1.3 | 85.8 |
| 2.2 forced miniblock Zstd 512 KiB L3 | 2,685,479 | 2.294 | 68.8 | 1.2 | 82.5 |
| 2.2 forced miniblock Zstd 1 MiB L3 | 2,197,671 | 2.804 | 63.9 | 1.7 | 87.5 |
| 2.2 forced miniblock Zstd 2 MiB L3 | 1,801,957 | 3.419 | 61.9 | 2.1 | 86.3 |
| 2.2 forced miniblock Zstd 4 MiB L3 | 1,718,437 | 3.585 | 60.6 | 3.9 | 95.9 |
| 2.2 forced miniblock Zstd 2 MiB L9 | 1,681,957 | 3.663 | 100.5 | 2.1 | 86.1 |

Full-window Zstd on JSON text: 1,554,694 bytes. This is not a queryable Lance dataset. Choose L3/2 MiB for the first scratch trial; 4 MiB saves little more and increases point-read cost. Smaller 256/512 KiB chunks are fallback candidates if the actual S3 read amplification or peak RSS is too high. The standalone fixture benchmark is reproducible at https://github.com/chriscoveries/pond/actions/runs/47690385444.

## Required validation

```sh
cargo build --locked --release -p pond-db --features json-zstd-wide
cargo test --locked -p pond-db --lib --features json-zstd-wide
```

Use a separate new local/S3 prefix. Do not run the trial on an existing archive. Verify stored schemas, file versions, canonical session/part restoration, all attachment variants (including empty, null, large, URL literal and mixed layouts), SQL JSON functions, copy/archive restore, compaction and full-text/vector index maintenance. Exercise an incompressible/oversized payload, interrupted writes and metadata mismatch refusal. Measure actual S3 object bytes, GET/transfer bytes, p95 point and session latency, sync speed and peak RSS against identical data using the normal 2.1 binary. This draft does not prove Blob v2 compatibility, does not implement in-place migration, and must not be deployed before these checks pass. Existing stores can be migrated only through a separately verified lossless copy/restore procedure after all clients are upgraded.
