//! dsh adapter integration suite: the shared conformance checks over the
//! committed sessions fixture (a parent session and its subagent child),
//! plus the lineage the store must hold after a real ingest. Single-record
//! mapping behavior (part kinds, provenance, tool-name resolution, the
//! freshness watermark, skipped record types) stays in the
//! `src/adapter/dsh.rs` unit tests.

use std::path::Path;

use pond::adapter::{DshAdapter, DshFactory};

use super::{Conformance, RoundTrip, ingest_into_temp_store, path_config};

const FIXTURE_ROOT: &str = "tests/fixtures/adapter/dsh";

const PARENT: &str = "3f8a1c2e-9b4d-4e5f-8a6b-1c2d3e4f5a6b";
const CHILD: &str = "7c9d2e4f-1a3b-4c5d-9e8f-0a1b2c3d4e5f";

fn conformance() -> Conformance<'static> {
    Conformance {
        factory: &DshFactory,
        fixture_root: Path::new(FIXTURE_ROOT),
        expected_sessions: 2,
        resync_rereads: &[],
        round_trip: RoundTrip::IngestOnly,
        config: path_config,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn full_fixture_ingest_counts_and_is_searchable() -> anyhow::Result<()> {
    conformance().assert_ingest_counts_and_searchable().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_sync_skips_every_unchanged_session() -> anyhow::Result<()> {
    conformance().assert_resync_is_noop().await
}

#[tokio::test(flavor = "multi_thread")]
async fn restore_is_declared_ingest_only() -> anyhow::Result<()> {
    conformance().assert_round_trip().await
}

/// Lineage survives the store: the delegated child names its parent session
/// and carries the subagent source-agent label.
#[tokio::test(flavor = "multi_thread")]
async fn subagent_lineage_resolves_in_the_store() -> anyhow::Result<()> {
    let (store, _guard) = ingest_into_temp_store(&DshAdapter::new(FIXTURE_ROOT)).await?;

    let child = store
        .get_session(CHILD)
        .await?
        .ok_or_else(|| anyhow::anyhow!("subagent child not stored"))?;
    anyhow::ensure!(child.session.source_agent == "dsh/subagent");
    anyhow::ensure!(child.session.parent_session_id.as_deref() == Some(PARENT));

    let parent = store
        .get_session(PARENT)
        .await?
        .ok_or_else(|| anyhow::anyhow!("parent not stored"))?;
    anyhow::ensure!(parent.session.parent_session_id.is_none());
    anyhow::ensure!(parent.session.source_agent == "dsh");
    Ok(())
}
