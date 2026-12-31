//! Repository lifecycle: a removal is a tombstone (never a DELETE), a create takes a tombstone
//! over with a new incarnation, and a handle or local copy of a removed repository is never
//! reused for a new one at the same path.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use prost::Message;
use walgit_git::{ObjectFormat, RepoId};
use walgit_proto::v1::Manifest;
use walgit_store::memory::MemoryStore;
use walgit_store::{DynStore, ObjectStoreExt};
use walgit_wal::{Registry, WalError};

fn config(cache: &Path) -> walgit_config::Config {
    let mut cfg = walgit_config::Config::default();
    cfg.cache.dir = cache.to_path_buf();
    cfg.wal.batch_window = Duration::ZERO;
    cfg.wal.freshness_ttl = Duration::ZERO;
    cfg.wal.snapshot_every_entries = 0;
    cfg.wal.checkpoint_interval = Duration::ZERO;
    cfg.wal.checkpoint_tail_bytes = walgit_config::ByteSize::b(0);
    cfg.store.bucket = "test".to_string();
    cfg
}

async fn keys(store: &DynStore) -> Vec<String> {
    let mut out = Vec::new();
    let mut stream = store.list("", None);
    while let Some(m) = stream.next().await {
        out.push(m.unwrap().key);
    }
    out.sort();
    out
}

async fn manifest(store: &DynStore, id: &RepoId) -> Manifest {
    let key = format!("{}{}", id.store_prefix(), walgit_proto::keys::MANIFEST);
    let (_, bytes) = store.get_bytes(&key).await.unwrap().unwrap();
    Manifest::decode(bytes).unwrap()
}

#[tokio::test]
async fn removal_is_a_tombstone_and_create_takes_it_over() {
    let store: DynStore = MemoryStore::shared();
    let cache = tempfile::tempdir().unwrap();
    let reg = Registry::new(store.clone(), Arc::new(config(cache.path())));
    let id = RepoId::new("o", "r").unwrap();
    reg.create(&id, ObjectFormat::Sha1).await.unwrap();
    let first = manifest(&store, &id).await.incarnation;
    assert!(!first.is_empty());
    let before = keys(&store).await;

    reg.delete(&id).await.unwrap();
    // Nothing deleted: the manifest is now a tombstone.
    assert_eq!(keys(&store).await, before);
    assert!(manifest(&store, &id).await.removed);
    assert!(matches!(reg.open(&id).await, Err(WalError::NotFound)));
    assert!(matches!(reg.delete(&id).await, Err(WalError::NotFound)));
    assert!(!reg.list().await.unwrap().contains(&id));

    let created = reg.create(&id, ObjectFormat::Sha1).await.unwrap();
    let m = manifest(&store, &id).await;
    assert!(!m.removed);
    assert_ne!(m.incarnation, first, "a recreate gets a new incarnation");
    assert_eq!(created.manifest().incarnation, m.incarnation);
    assert!(matches!(
        reg.create(&id, ObjectFormat::Sha1).await,
        Err(WalError::AlreadyExists)
    ));
}

#[tokio::test]
async fn a_handle_of_a_removed_repository_is_never_reused() {
    let store: DynStore = MemoryStore::shared();
    let (ca, cb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = Registry::new(store.clone(), Arc::new(config(ca.path())));
    let b = Registry::new(store.clone(), Arc::new(config(cb.path())));
    let id = RepoId::new("o", "stale").unwrap();
    a.create(&id, ObjectFormat::Sha1).await.unwrap();

    let held = b.open(&id).await.unwrap();
    let old = held.manifest().incarnation.clone();
    a.delete(&id).await.unwrap();
    assert!(matches!(held.sync_refs().await, Err(WalError::NotFound)));

    // Created again elsewhere: B's old handle still answers NotFound (another incarnation),
    // and B's next open is of the new repository.
    a.create(&id, ObjectFormat::Sha1).await.unwrap();
    assert!(matches!(held.sync_refs().await, Err(WalError::NotFound)));
    let fresh = b.open(&id).await.unwrap();
    assert_ne!(fresh.manifest().incarnation, old);
    drop(fresh.sync_refs().await.unwrap());
}
