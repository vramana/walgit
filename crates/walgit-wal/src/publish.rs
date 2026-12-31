//! Publish path: linearizable CAS with batching.
#![allow(clippy::needless_continue)]
//!
//! Design:
//!   Each `RepoHandle` has a single-flight publisher task. `publish_push` and
//!   `publish_ref_update` enqueue a [`PublishRequest`] onto an mpsc channel
//!   and await a oneshot response. The publisher collects requests within
//!   `cfg.wal.batch_window` (up to `max_batch`), then processes them as one
//!   batch:
//!
//!   1. Sync to get the current manifest + local refs.
//!   2. Build a working ref map from the local refs. Verify each txn's old
//!      values against this map. A rejected txn gets a `RefConflict` response
//!      but does not sink the batch.
//!   3. Build `LogEntry`s for valid txns with contiguous seqs starting at
//!      `head_seq + 1`.
//!   4. Write one log segment object under a key unique to this attempt
//!      (`log/<first_seq>-<uuid>.pb`, [`write_log_segment`]): an unconditional
//!      PUT, safe to retry, never contended.
//!   5. CAS the manifest: `head_seq = last_seq`, `packs += new PackRefs`,
//!      `log_segments += new segment`. Any failure, a 412 included (a lost
//!      response to a retried request looks the same), is decided from the
//!      bucket ([`cas_landed`]): if the manifest lists a segment of ours the
//!      publish committed; otherwise re-sync, re-verify and retry. Nothing is
//!      deleted: segments of attempts that lost are unreferenced garbage.
//!   6. On success: apply all valid txns locally, update handle state, send
//!      success responses.
//!
//!   Liveness of this protocol against crashed/partitioned writers is covered
//!   by the simulation suite (`crates/walgit-server/tests/sim.rs`).

use crate::error::{RefError, WalError};
use crate::handle::RepoHandle;
use prost::Message;
use std::collections::HashMap;
use std::sync::{Arc, atomic::Ordering};
use tokio::sync::{mpsc, oneshot};
use tracing::Instrument;
use walgit_git::{IngestedPack, PackInfo};
use walgit_proto::keys;
use walgit_proto::v1::PackKind;
use walgit_proto::v1::{EntryKind, LogEntry, LogSegmentRef, Manifest, PackRef, RefTransaction};
use walgit_proto::{frame, time};
use walgit_store::{ObjectStore, Prefixed, PutBody, PutMode, PutOptions, StoreError};

/// Per-ref result within a publish.
pub struct PublishResult {
    /// Committed entry, or zero for a no-op/rejection (inspect `per_ref`).
    pub seq: u64,
    pub per_ref: Vec<(String, Result<(), RefError>)>,
}

/// Request sent to the single-flight publisher.
pub(crate) struct PublishRequest {
    pub(crate) pack: Option<IngestedPack>,
    pub(crate) txn: RefTransaction,
    pub(crate) meta: HashMap<String, String>,
    /// True when receive-pack already performed the request freshness check.
    pub(crate) synced: bool,
    /// Explicit entry time (history replay); None = now. Validated monotonic
    /// (>= the head entry's `created_at`) before the batch is written.
    pub(crate) created_at: Option<prost_types::Timestamp>,
    pub(crate) response: oneshot::Sender<Result<PublishResult, WalError>>,
}

// ---- helpers ----

pub(crate) fn pack_ref_from_ingested(p: &IngestedPack, seq: u64) -> PackRef {
    PackRef {
        checksum: p.checksum.to_string(),
        pack_size: p.pack_size,
        idx_size: p.idx_size,
        has_rev: false,
        has_bitmap: false,
        has_commit_graph: false,
        object_count: p.object_count,
        seq,
        tier: 0,
        kind: PackKind::Objects as i32,
        derived_from: String::new(),
        published_at: Some(time::now()),
        ..Default::default()
    }
}

pub(crate) fn pack_ref_from_info(p: &PackInfo, seq: u64, tier: u32) -> PackRef {
    PackRef {
        checksum: p.checksum.to_string(),
        pack_size: p.pack_size,
        idx_size: p.idx_size,
        has_rev: p.has_rev,
        has_bitmap: p.has_bitmap,
        has_commit_graph: p.has_commit_graph,
        object_count: p.object_count,
        seq,
        tier,
        kind: if p.history_of.is_some() {
            PackKind::History as i32
        } else {
            PackKind::Objects as i32
        },
        derived_from: p.history_of.clone().unwrap_or_default(),
        published_at: Some(time::now()),
        ..Default::default()
    }
}

/// Upload a pack + idx to the store (immutable, skip if already present).
///
/// Both objects use create-if-absent directly. A precondition failure means
/// another publisher already uploaded the content-addressed object, so it is
/// success rather than a reason to spend another metadata round trip.
pub(crate) async fn upload_pack(store: &Prefixed, pack: &IngestedPack) -> Result<(), WalError> {
    let checksum = pack.checksum.to_string();
    let pack_key = keys::pack_key(&checksum);
    let idx_key = keys::idx_key(&checksum);

    let pack_put = put_immutable_create(store, pack_key, pack.pack_path.clone());
    let idx_put = put_immutable_create(store, idx_key, pack.idx_path.clone());
    tokio::try_join!(pack_put, idx_put)?;
    Ok(())
}

/// Above this size a pack upload is striped (`put_file_parallel`).
const PARALLEL_PUT_MIN_BYTES: u64 = 256 * 1024 * 1024;
const PARALLEL_PUT_STRIPES: usize = 8;

pub(crate) async fn put_immutable_create(
    store: &Prefixed,
    key: String,
    path: std::path::PathBuf,
) -> Result<(), WalError> {
    let opts = || PutOptions {
        mode: PutMode::Create,
        immutable: true,
        ..Default::default()
    };
    // Big packs go up striped (parts + server-side compose, ~8 × 100 MB/s):
    // a large repository's rebuilt base (32.4 GB) took 431 s single-stream at 75 MB/s in the
    // weekly dry run of 2026-08-21. Small packs (every push) stay one PUT.
    let size = tokio::fs::metadata(&path).await.map_or(0, |m| m.len());
    let put = if size >= PARALLEL_PUT_MIN_BYTES && store.supports_compose() {
        walgit_store::util::put_file_parallel(store, &key, &path, opts(), PARALLEL_PUT_STRIPES)
            .await
            .map(|_| ())
    } else {
        store
            .put(&key, PutBody::File(path.clone()), opts())
            .await
            .map(|_| ())
    };
    match put {
        Ok(()) => Ok(()),
        Err(error) => {
            // A 412 ("already exists"), or any error: the reply says nothing reliable (Hetzner
            // answers some conditional PUTs with 500; a reply can be lost after the write
            // landed). Decide from the bucket: the key is content-addressed, so an object of
            // the expected size there is ours. Otherwise write it unconditionally (whoever wins
            // wrote the same bytes).
            if store.head(&key).await?.is_some_and(|m| m.size == size) {
                Ok(())
            } else {
                tracing::warn!(
                    key,
                    %error,
                    "pack upload not confirmed; writing it unconditionally"
                );
                store
                    .put(
                        &key,
                        PutBody::File(path),
                        PutOptions {
                            mode: PutMode::Overwrite,
                            immutable: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .map(|_| ())
                    .map_err(WalError::Store)
            }
        }
    }
}

// ---- log slot claim (shared by push and compact publishers) ----

/// A log segment written and owned by this writer, awaiting the manifest CAS.
pub(crate) struct LogSlot {
    pub(crate) key: String,
    pub(crate) first_seq: u64,
    pub(crate) bytes: bytes::Bytes,
}

/// Write the log segment for entries starting at `head_seq + 1` under a key unique to this
/// attempt. Nothing else ever writes that key, so the PUT is unconditional and safe to retry;
/// which attempt wins a seq is decided by the manifest CAS. Segments of attempts that lose
/// are never referenced and never deleted here (garbage for a sweep).
pub(crate) async fn write_log_segment(
    store: &Prefixed,
    head_seq: u64,
    encode: impl FnOnce(u64) -> bytes::Bytes,
) -> Result<LogSlot, WalError> {
    let first_seq = head_seq + 1;
    let key = keys::log_segment_attempt_key(first_seq, &uuid::Uuid::new_v4().simple().to_string());
    let bytes = encode(first_seq);
    let (entries, consumed) = frame::decode_entries(&bytes)
        .map_err(|error| WalError::Corrupt(format!("candidate log: {error}")))?;
    if consumed != bytes.len() || entries.is_empty() {
        return Err(WalError::Corrupt("incomplete candidate log".into()));
    }
    // Same bytes to a key nobody else writes: retrying after an error is always safe.
    let mut attempt = 0;
    loop {
        match store
            .put(
                &key,
                PutBody::Bytes(bytes.clone()),
                PutMode::Overwrite.into(),
            )
            .await
        {
            Ok(_) => break,
            Err(e) if attempt >= 3 => return Err(e.into()),
            Err(e) => {
                attempt += 1;
                tracing::warn!(key, error = %e, "log segment write failed; writing it again");
            }
        }
    }
    Ok(LogSlot {
        key,
        first_seq,
        bytes,
    })
}

/// After a manifest CAS that did not return success (a 412 included: a lost response to a
/// request that was retried looks exactly like one): did one of our attempts commit? The
/// answer comes from the bucket: the manifest lists one of `ours` (segment keys only this
/// request wrote). `None` means not committed *yet*; the caller re-syncs and tries again
/// with a CAS on the version it then sees, so an earlier attempt and a new one can never
/// both land.
pub(crate) async fn cas_landed(
    store: &Prefixed,
    ours: &[String],
) -> Result<Option<(Manifest, walgit_store::Version)>, WalError> {
    // A manifest is never deleted: not being able to read one means we cannot tell.
    let Some((meta, manifest)) =
        crate::store_proto::get_message::<Manifest>(store, keys::MANIFEST).await?
    else {
        return Err(WalError::Corrupt(
            "the manifest is not readable to settle the CAS".into(),
        ));
    };
    crate::validate_manifest(&manifest)?;
    let listed = manifest.log_segments.iter().any(|s| ours.contains(&s.key));
    Ok(listed.then_some((manifest, meta.version)))
}

/// The log entry of a repository created with content (`Registry::create_with`): seq 1.
pub(crate) fn build_initial_entry(
    pack: Option<PackRef>,
    txn: &RefTransaction,
    writer: &str,
) -> LogEntry {
    build_log_entry_at(
        1,
        EntryKind::Push,
        pack,
        Some(txn),
        Vec::new(),
        &HashMap::new(),
        writer,
        None,
    )
}

/// Verify a ref transaction against a working ref map. Returns per-ref results.
pub(crate) fn verify_txn(
    txn: &RefTransaction,
    refs: &walgit_git::RefView,
) -> Vec<(String, Result<(), RefError>)> {
    txn.updates
        .iter()
        .map(|u| {
            // Symbolic ref update (HEAD -> target): oids empty, new_symbolic_target set
            if !u.new_symbolic_target.is_empty() {
                return (u.name.clone(), Ok(()));
            }
            let actual = refs.get(&u.name).unwrap_or_default();
            let expected = u.old_oid.clone();
            // old_oid empty or all-zero => ref must not exist (proto: "all-zero id
            // means does not exist"; the server normalizes to empty, the CLI sends zeros).
            if is_null_oid(&expected) {
                if actual.is_empty() {
                    (u.name.clone(), Ok(()))
                } else {
                    (
                        u.name.clone(),
                        Err(RefError::Conflict {
                            expected: "(new)".into(),
                            actual,
                        }),
                    )
                }
            } else if actual == expected {
                (u.name.clone(), Ok(()))
            } else {
                (u.name.clone(), Err(RefError::Conflict { expected, actual }))
            }
        })
        .collect()
}

/// Empty or all-zero hex = "no object" (create / delete / must-not-exist).
pub(crate) fn is_null_oid(hex: &str) -> bool {
    hex.is_empty() || hex.bytes().all(|b| b == b'0')
}

/// Update the working ref map with a txn's new values.
pub(crate) fn apply_txn_to_map(txn: &RefTransaction, refs: &mut walgit_git::RefView) {
    for u in &txn.updates {
        if !u.new_symbolic_target.is_empty() {
            refs.set(&u.name, u.new_symbolic_target.clone());
        } else if is_null_oid(&u.new_oid) {
            refs.remove(&u.name);
        } else {
            refs.set(&u.name, u.new_oid.clone());
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_log_entry_at(
    seq: u64,
    kind: EntryKind,
    pack: Option<PackRef>,
    txn: Option<&RefTransaction>,
    supersedes: Vec<String>,
    meta: &HashMap<String, String>,
    writer: &str,
    created_at: Option<prost_types::Timestamp>,
) -> LogEntry {
    LogEntry {
        seq,
        kind: kind as i32,
        pack,
        txn: txn.cloned(),
        supersedes,
        checkpoint: None,
        created_at: Some(created_at.unwrap_or_else(time::now)),
        writer: writer.to_string(),
        meta: meta.clone(),
        settings: None,
    }
}

// ---- publisher task ----

/// The single-flight publisher task. Runs until all senders are dropped.
pub(crate) async fn publisher_task(
    handle: Arc<RepoHandle>,
    mut rx: mpsc::UnboundedReceiver<PublishRequest>,
) {
    let batch_window = handle.cfg.wal.batch_window;
    let max_batch = handle.cfg.wal.max_batch;

    loop {
        let Some(first) = rx.recv().await else { break };

        let mut batch = Vec::with_capacity(max_batch.min(64));
        batch.push(first);

        // Do not unconditionally sleep for the batching window: a lone push
        // should enter the CAS immediately. If another request is queued or
        // still waiting to enqueue, wait briefly for concurrent pushes.
        if batch.len() < max_batch {
            let first_queued = rx.try_recv().ok();
            let concurrent = handle.publish_waiters.load(Ordering::Relaxed) > 1;
            if first_queued.is_some() || concurrent {
                if let Some(r) = first_queued {
                    batch.push(r);
                }
                if batch.len() < max_batch && batch_window > std::time::Duration::ZERO {
                    let deadline = tokio::time::sleep(batch_window);
                    tokio::pin!(deadline);
                    loop {
                        tokio::select! {
                            () = &mut deadline => break,
                            maybe_req = rx.recv() => {
                                match maybe_req {
                                    Some(r) => {
                                        batch.push(r);
                                        if batch.len() >= max_batch {
                                            break;
                                        }
                                    }
                                    None => break,
                                }
                            }
                        }
                    }
                }
            }
        }

        if let Err(e) = process_batch(&handle, batch).await {
            tracing::error!("publisher batch failed: {e}");
        }
    }

    *handle.publish_tx.lock() = None;
}

/// Per-request verification result.
struct Verified {
    per_ref: Vec<(String, Result<(), RefError>)>,
    valid: bool,
}

/// Process a batch of publish requests through the full CAS loop.
async fn process_batch(handle: &RepoHandle, batch: Vec<PublishRequest>) -> Result<(), WalError> {
    let batch_size = batch.len() as u64;
    let span = tracing::info_span!(
        "wal.publish",
        repo = %handle.id,
        batch_size,
        seq = 0u64,
        cas_retries = 0u32,
    );
    // Instrument awaited futures instead of carrying a thread-local span guard
    // across await points.

    let max_retries = handle.cfg.wal.cas_max_retries;
    let writer = crate::handle::instance_id();
    // Receive-pack has already checked freshness while it held its read guard.
    // Direct WAL callers still request the initial sync here.
    let needs_initial_sync = batch.iter().any(|req| !req.synced);

    let mut attempts = 0u32;
    // Segment keys of every attempt of this batch: a late attempt may be the one that landed.
    let mut ours: Vec<String> = Vec::new();

    loop {
        // 1. Sync to get current manifest + refs. CAS retries must re-sync;
        // the first attempt may reuse receive-pack's request sync.
        if (attempts > 0 || needs_initial_sync)
            && let Err(e) = handle.sync_impl().instrument(span.clone()).await
        {
            return finish_all_errors(batch, e);
        }
        // Pair the O(1) cached ref view with the CAS basis under the same
        // lock that applies refs. Release it before any store or bulk work.
        let (manifest, known_version, mut working_refs) = {
            let _sync = handle.sync_mutex.lock().await;
            let (manifest, version) = handle.manifest_pair();
            let refs = match handle.local.ref_view() {
                Ok(v) => v,
                Err(e) => return finish_all_errors(batch, WalError::from(e)),
            };
            (manifest, version, refs)
        };
        let head_seq = manifest.head_seq;

        // 2. Verify each txn against working ref map (+ explicit created_at
        //    must be monotonic: >= the head entry's time, >= earlier explicit
        //    times in this batch — the WAL's created_at order is history).
        let mut verified: Vec<Verified> = Vec::with_capacity(batch.len());
        let mut floor: Option<std::time::SystemTime> = *handle.last_entry_time.lock();
        for req in &batch {
            let mut per_ref = verify_txn(&req.txn, &working_refs);
            let changes = req.pack.is_some()
                || req.txn.updates.iter().any(|update| {
                    if !update.new_symbolic_target.is_empty() {
                        return update.name != "HEAD"
                            || update.new_symbolic_target != working_refs.head_target();
                    }
                    let current = working_refs.get(&update.name).unwrap_or_default();
                    if is_null_oid(&update.new_oid) {
                        !current.is_empty()
                    } else {
                        current != update.new_oid
                    }
                });
            if let Some(ts) = &req.created_at {
                let t = time::to_system(ts);
                if let Some(f) = floor
                    && t < f
                {
                    let msg = format!(
                        "created_at {} is before the WAL head's {} (entries must be monotonic)",
                        chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339(),
                        chrono::DateTime::<chrono::Utc>::from(f).to_rfc3339()
                    );
                    for (_, r) in &mut per_ref {
                        *r = Err(RefError::Rejected(msg.clone()));
                    }
                }
                if changes && per_ref.iter().all(|(_, r)| r.is_ok()) {
                    floor = Some(t);
                }
            }
            let all_ok = per_ref.iter().all(|(_, r)| r.is_ok());
            if all_ok {
                apply_txn_to_map(&req.txn, &mut working_refs);
            } else {
                for (_, status) in &mut per_ref {
                    if status.is_ok() {
                        *status = Err(RefError::Rejected(
                            "another ref in the submission was rejected".into(),
                        ));
                    }
                }
            }
            verified.push(Verified {
                per_ref,
                // A no-op still validates its preconditions and reports success,
                // but must not manufacture a log entry or claim a sibling's seq.
                valid: all_ok && changes,
            });
        }

        // 3. Collect valid indices
        let valid_indices: Vec<usize> = verified
            .iter()
            .enumerate()
            .filter(|(_, v)| v.valid)
            .map(|(i, _)| i)
            .collect();

        if valid_indices.is_empty() {
            // Only rejected/no-op submissions: settle without a bucket write.
            let responses: Vec<PublishResult> = verified
                .iter()
                .map(|v| PublishResult {
                    seq: 0,
                    per_ref: v.per_ref.clone(),
                })
                .collect();
            for (req, resp) in batch.into_iter().zip(responses) {
                let _ = req.response.send(Ok(resp));
            }
            return Ok(());
        }

        // 4. Build log entries for valid requests. Seqs are assigned by the
        // slot claim (an orphan at head+1 may push us forward), so building
        // is a function of `first_seq`.
        let published_at = time::now();
        let build = |first_seq: u64| -> (Vec<LogEntry>, Vec<PackRef>) {
            let mut entries = Vec::with_capacity(valid_indices.len());
            let mut new_packs = Vec::new();
            // Identical packs (concurrent requests with the same new objects) and packs
            // already live are listed once.
            let mut listed: std::collections::HashSet<String> =
                manifest.packs.iter().map(|p| p.checksum.clone()).collect();
            for (offset, (req, _)) in batch
                .iter()
                .zip(&verified)
                .filter(|(_, v)| v.valid)
                .enumerate()
            {
                let seq = first_seq + offset as u64;
                let pack_ref = req
                    .pack
                    .as_ref()
                    .map(|p| {
                        let mut descriptor = pack_ref_from_ingested(p, seq);
                        descriptor.published_at = Some(published_at);
                        descriptor
                    })
                    .filter(|d| listed.insert(d.checksum.clone()));
                if let Some(pr) = &pack_ref {
                    new_packs.push(pr.clone());
                }
                entries.push(build_log_entry_at(
                    seq,
                    EntryKind::Push,
                    pack_ref,
                    Some(&req.txn),
                    Vec::new(),
                    &req.meta,
                    &writer,
                    req.created_at,
                ));
            }
            (entries, new_packs)
        };

        // Pack uploads (idempotent, content-addressed) run alongside the slot claim.
        let upload_futures = batch.iter().filter_map(|req| {
            req.pack
                .as_ref()
                .map(|pack| upload_pack(&handle.store, pack))
        });
        let pack_uploads = async move {
            for result in futures::future::join_all(upload_futures).await {
                result?;
            }
            Ok::<(), WalError>(())
        }
        .instrument(span.clone());

        let claim = write_log_segment(&handle.store, head_seq, |first_seq| {
            let (entries, _) = build(first_seq);
            frame::encode_entries(entries.iter())
        })
        .instrument(span.clone());
        let (pack_result, claim_result) = tokio::join!(pack_uploads, claim);
        if let Err(e) = pack_result {
            return finish_all_errors(batch, e);
        }

        // 5. Our segment, under a key unique to this attempt.
        // If it cannot be written, nothing was committed (no manifest names it).
        let slot = match claim_result {
            Ok(slot) => slot,
            Err(e) => return finish_all_errors(batch, e),
        };
        let first_seq = slot.first_seq;
        let (entries, new_packs) = build(first_seq);
        let Some(last_seq) = entries.last().map(|e| e.seq) else {
            return finish_with_error(
                batch,
                &valid_indices,
                WalError::Corrupt("empty publish log batch".into()),
            );
        };

        // 6. Build updated manifest
        let mut updated: Manifest = (*manifest).clone();
        updated.head_seq = last_seq;
        updated.packs.extend(new_packs.iter().cloned());
        updated.packs.sort_by_key(|p| p.seq);
        let seg_ref = LogSegmentRef {
            key: slot.key.clone(),
            first_seq,
            last_seq,
            size: slot.bytes.len() as u64,
            sealed: true,
        };
        updated.log_segments.push(seg_ref);
        updated.log_segments.sort_by_key(|s| s.first_seq);
        updated.updated_at = Some(time::now());
        updated.writer = writer.clone();
        updated.revision += 1;

        // CAS manifest
        let buf = updated.encode_to_vec();
        let mode = match &known_version {
            Some(v) => PutMode::Update(v.clone()),
            None => PutMode::Create,
        };

        ours.push(slot.key.clone());
        let cas = handle
            .store
            .put(
                keys::MANIFEST,
                PutBody::Bytes(bytes::Bytes::from(buf)),
                mode.into(),
            )
            .instrument(span.clone())
            .await;
        // Any failure, a 412 included, is decided from the bucket (`cas_landed`).
        let committed: Option<(Manifest, walgit_store::Version)> = match cas {
            Ok(meta) => Some((updated, meta.version)),
            Err(e) => match cas_landed(&handle.store, &ours)
                .instrument(span.clone())
                .await
            {
                Ok(Some((fresh, version))) => {
                    tracing::warn!(repo = %handle.id, seq = last_seq, "manifest CAS errored but landed: {e}");
                    Some((fresh, version))
                }
                Ok(None) => None,
                Err(e2) => {
                    let msg = format!("{e} (and re-reading the manifest failed: {e2})");
                    return finish_with_error_msg(batch, &valid_indices, &msg, WalError::Store(e));
                }
            },
        };

        if let Some((committed, version)) = committed {
            // The local commit — ref txns applied, then the new manifest version advertised — happens
            // under `sync_mutex`, the lock the refs phase of every sync holds: a sync that already read
            // the committed manifest would otherwise replay the same entry concurrently (two
            // `git update-ref` on one ref → a lock collision: rig round 2447 of 2450, 2026-08-23) and a
            // reader between the two steps would see one without the other. Refs first: the
            // advertisement/ls-refs caches are keyed by the manifest version, and the reverse order let
            // a reader cache the OLD refs under the NEW version (1 round in 6 on the rig).
            //
            // The WAL commit already happened (CAS ok) and is the truth: whatever the local apply does,
            // every waiter is answered `ok`. A failed apply leaves the version unadvertised, so the next
            // sync sees a change and replays the entry — the copy repairs itself. (Answering an error
            // here produced a durable push that git reported as failed — "0 winners", commit fetchable.)
            let mut local_ok = true;
            {
                let _sync_guard = crate::lockwait::timed(
                    "sync_mutex",
                    &handle.id,
                    handle.cfg.telemetry.lock_wait_warn,
                    || handle.sync_mutex.try_lock().ok(),
                    handle.sync_mutex.lock(),
                )
                .await;
                let applied_seq = handle.state.lock().applied_seq;
                let already_applied = applied_seq >= last_seq;
                if applied_seq < committed.head_seq
                    && committed.head_seq > last_seq
                    && let Err(e) = crate::sync::apply_delta(handle, &committed, &version).await
                {
                    tracing::warn!(error = %e, "landed push catch-up failed; next sync repairs it");
                    local_ok = false;
                }
                for (req, _) in batch
                    .iter()
                    .zip(&verified)
                    .filter(|(_, v)| v.valid && !already_applied && committed.head_seq == last_seq)
                {
                    // The pack enters the local copy only now that the bucket has it: the copy
                    // never holds what no committed manifest references. A caller may have
                    // staged it there already (then this is a no-op).
                    if let Some(p) = &req.pack
                        && !handle.local.pack_path(&p.checksum).exists()
                        && let Err(e) = handle
                            .local
                            .install_pack(&p.pack_path, &p.idx_path, &[])
                            .await
                    {
                        tracing::warn!(repo = %handle.id, seq = last_seq, error = %e, "published (CAS ok), but installing the pack locally failed; the next sync downloads it");
                        local_ok = false;
                        break;
                    }
                    if let Err(e) = handle.local.apply_ref_txn(&req.txn, false) {
                        tracing::warn!(repo = %handle.id, seq = last_seq, error = %e, "published (CAS ok), but applying the ref txn to the local copy failed; the next sync replays it");
                        metrics::counter!("walgit_publish_local_apply_failed_total").increment(1);
                        local_ok = false;
                        break;
                    }
                }
                if local_ok && let Err(e) = handle.local.refresh_async().await {
                    tracing::warn!(repo = %handle.id, seq = last_seq, error = %e, "published (CAS ok), but refreshing the local copy failed; the next sync repairs it");
                    local_ok = false;
                }
                // Test hook: widen the gap between the two local-commit steps (harmless in this order
                // and under this lock; the poison window with the steps reversed and no lock).
                if let Some(ms) = std::env::var("WALGIT_TEST_PUBLISH_GAP_MS")
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                {
                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                }
                if local_ok && handle.adopt_manifest(Arc::new(committed.clone()), version.clone()) {
                    {
                        let mut state = handle.state.lock();
                        state.manifest_version = Some(version.as_str().to_string());
                        state.applied_seq = committed.head_seq;
                        let ready = state.packs_ready()
                            && state.revision == manifest.revision
                            && committed.revision == manifest.revision + 1;
                        state.revision = committed.revision;
                        if ready {
                            state.packs_revision = committed.revision;
                        }
                    }
                    if let Err(e) =
                        crate::state::save_state(handle.local.path(), &handle.state.lock().clone())
                    {
                        tracing::warn!(repo = %handle.id, error = %e, "published (CAS ok), but saving local state failed; the next sync repairs it");
                    }
                } else if !local_ok {
                    // Forget the known version so the next sync performs an unconditional GET and
                    // replays from the last applied seq.
                    handle.manifest_version.lock().take();
                }
            }
            for e in &entries {
                if let Some(t) = e.created_at.as_ref() {
                    note_entry_time(handle, e.seq, t);
                }
            }
            // Fold the pushed packs' commits into the local commit-graph
            // chain (cheap, incremental; off the client's critical path).
            if !new_packs.is_empty()
                && let Some(arc) = handle.self_arc.get().cloned()
            {
                let packs = new_packs.clone();
                tokio::spawn(async move {
                    let manifest = arc.manifest();
                    crate::sync::maintain_commit_graph(&arc, &manifest, &packs).await;
                });
            }

            // Build all responses (success for valid, rejection for invalid)
            let mut responses: Vec<PublishResult> = Vec::with_capacity(batch.len());
            let mut valid_offset = 0u64;
            for v in &verified {
                if v.valid {
                    let seq = first_seq + valid_offset;
                    valid_offset += 1;
                    responses.push(PublishResult {
                        seq,
                        per_ref: v.per_ref.clone(),
                    });
                } else {
                    responses.push(PublishResult {
                        seq: 0,
                        per_ref: v.per_ref.clone(),
                    });
                }
            }

            // Consume batch and send responses
            for (req, resp) in batch.into_iter().zip(responses) {
                let _ = req.response.send(Ok(resp));
            }

            // Maybe trigger checkpoint
            maybe_trigger_checkpoint(handle, last_seq);

            span.record("seq", last_seq);
            span.record("cas_retries", attempts);
            return Ok(());
        }
        // Not committed (yet): re-sync and retry. Our segment stays (unreferenced garbage).
        attempts += 1;
        if attempts >= max_retries {
            span.record("cas_retries", attempts);
            return finish_with_error(batch, &valid_indices, WalError::Retry { attempts });
        }
        continue;
    }
}

/// Send error responses to ALL request senders, then return the error.
/// Used when the batch fails before the CAS loop (upload, sync, refs).
fn finish_all_errors(batch: Vec<PublishRequest>, err: WalError) -> Result<(), WalError> {
    for req in batch {
        let _ = req.response.send(Err(waiter_error(&err)));
    }
    Err(err)
}
/// The batch error, for each waiter (`WalError` is not `Clone`), keeping its kind: a transient
/// store failure must reach the caller as retryable, never as corruption ("repository is
/// damaged").
fn waiter_error(err: &WalError) -> WalError {
    let msg = err.to_string();
    match err {
        WalError::Store(e) if e.is_retryable() => {
            WalError::Store(StoreError::Retryable(anyhow::anyhow!(msg)))
        }
        WalError::Retry { attempts } => WalError::Retry {
            attempts: *attempts,
        },
        WalError::NotFound => WalError::NotFound,
        WalError::Corrupt(m) => WalError::Corrupt(m.clone()),
        _ => WalError::Store(StoreError::Other(anyhow::anyhow!(msg))),
    }
}

/// Send error responses to valid request senders, then return the error.
/// Converts the error to a string for each sender since `WalError` is not Clone.
fn finish_with_error(
    batch: Vec<PublishRequest>,
    valid_indices: &[usize],
    err: WalError,
) -> Result<(), WalError> {
    // Every waiter gets an answer: the valid ones the batch error, the
    // rejected ones their per-ref rejection would be lost here — report the
    // batch error too rather than dropping the channel ("publisher dropped
    // response" told the caller nothing).
    let _ = valid_indices;
    for req in batch {
        let _ = req.response.send(Err(waiter_error(&err)));
    }
    Err(err)
}

fn finish_with_error_msg(
    batch: Vec<PublishRequest>,
    valid_indices: &[usize],
    msg: &str,
    err: WalError,
) -> Result<(), WalError> {
    let _ = valid_indices;
    for req in batch {
        let _ = req
            .response
            .send(Err(WalError::CommitUnknown(msg.to_owned())));
    }
    Err(err)
}

fn maybe_trigger_checkpoint(handle: &RepoHandle, _head_seq: u64) {
    // Opportunistic: the writer that crossed a trigger folds the log. The
    // `maintain` role covers repos nobody pushes to (age trigger).
    let due = crate::checkpoint::checkpoint_due(&handle.manifest.read(), &handle.cfg.wal);
    if let Some(trigger) = due
        && let Some(arc) = handle.self_arc.get().cloned()
    {
        tokio::spawn(async move {
            match crate::checkpoint::write_checkpoint_impl(&arc).await {
                Ok(cp) => {
                    tracing::info!(repo = %arc.id, seq = cp.seq, %trigger, "auto checkpoint written");
                }
                Err(e) => {
                    tracing::warn!(repo = %arc.id, %trigger, "auto checkpoint failed: {e}");
                }
            }
        });
    }
}

// ---- publish_compact ----

/// Every entry this process commits moves `last_entry_time`: the checkpoint's `as_of` (the time
/// of the newest folded entry, D22) is then known locally for COMPACT/SETTINGS entries too, not
/// only for pushes and replayed segments — no log read at checkpoint time.
fn note_entry_time(handle: &RepoHandle, seq: u64, at: &prost_types::Timestamp) {
    let t = time::to_system(at);
    let mut slot = handle.last_entry_time.lock();
    if slot.map(|p| t > p).unwrap_or(true) {
        *slot = Some(t);
    }
    drop(slot);
    // Seq 1 is the repository's first state: the checkpoint's `first_state_at` without a log read.
    if seq == 1 {
        *handle.first_seq_published_at.lock() = Some(t);
    }
}

pub(crate) async fn publish_compact_impl(
    handle: &RepoHandle,
    new_pack: PackInfo,
    supersedes: Vec<gix_hash::ObjectId>,
    tier: u32,
) -> Result<u64, WalError> {
    publish_compact_classified(handle, new_pack, supersedes, tier, None, &[]).await
}

pub(crate) async fn publish_compact_classified(
    handle: &RepoHandle,
    new_pack: PackInfo,
    supersedes: Vec<gix_hash::ObjectId>,
    tier: u32,
    classification: Option<&crate::PackClassification>,
    candidates: &[crate::CoverageSnapshot],
) -> Result<u64, WalError> {
    publish_compact_from(
        handle,
        new_pack,
        supersedes,
        tier,
        classification,
        candidates,
        None,
    )
    .await
}

/// [`publish_compact_classified`], with the pack read from `staged` (`pack-<hex>.pack`, its
/// `.idx` beside it) instead of the local copy: a pack of *new* objects enters the local copy
/// only after its commit, so the copy never holds objects no committed manifest references.
async fn publish_compact_from(
    handle: &RepoHandle,
    new_pack: PackInfo,
    supersedes: Vec<gix_hash::ObjectId>,
    tier: u32,
    classification: Option<&crate::PackClassification>,
    candidates: &[crate::CoverageSnapshot],
    staged: Option<&std::path::Path>,
) -> Result<u64, WalError> {
    let writer = crate::handle::instance_id();
    let max_retries = handle.cfg.wal.cas_max_retries;

    // Upload pack + idx + extras without metadata existence probes. All
    // immutable objects use create-if-absent and duplicate creates are
    // harmless; run every upload concurrently.
    let checksum = new_pack.checksum.to_string();
    let pack_path = staged.map_or_else(
        || handle.local.pack_path(&new_pack.checksum),
        std::path::Path::to_path_buf,
    );
    let idx_path = {
        let mut p = pack_path.clone();
        p.set_extension("idx");
        p
    };
    let pack_key = keys::pack_key(&checksum);
    let idx_key = keys::idx_key(&checksum);
    let mut upload_futures = vec![
        put_immutable_create(&handle.store, pack_key, pack_path.clone()),
        put_immutable_create(&handle.store, idx_key, idx_path),
    ];
    for (flag, ext, key) in [
        (new_pack.has_rev, "rev", keys::rev_key(&checksum)),
        (new_pack.has_bitmap, "bitmap", keys::bitmap_key(&checksum)),
        (
            new_pack.has_commit_graph,
            "commit-graph",
            keys::commit_graph_key(&checksum),
        ),
    ] {
        if !flag {
            continue;
        }
        let path = pack_path.with_extension(ext);
        if path.exists() {
            upload_futures.push(put_immutable_create(&handle.store, key, path));
        }
    }
    for result in futures::future::join_all(upload_futures).await {
        result?;
    }

    let pack_ref = pack_ref_from_info(&new_pack, 0, tier); // seq set below
    let supersedes_hex: Vec<String> = supersedes
        .iter()
        .map(std::string::ToString::to_string)
        .collect();

    let mut attempts = 0u32;
    let mut ours: Vec<String> = Vec::new();

    loop {
        if attempts > 0 {
            handle.sync_impl().await?;
        }

        let (manifest, known_version) = handle.manifest_pair();

        let mut pack_ref = pack_ref.clone();
        if let Some(classification) = classification {
            if classification.checksum != pack_ref.checksum {
                return Err(WalError::Invalid(
                    "classification names another output".into(),
                ));
            }
            classification.apply(&mut pack_ref);
        } else if let Some(previous) = manifest
            .packs
            .iter()
            .find(|p| p.checksum == pack_ref.checksum)
        {
            crate::PackClassification::from_pack(previous).apply(&mut pack_ref);
        }
        let entry_time = time::now();
        let make_entry = |seq: u64| LogEntry {
            seq,
            kind: EntryKind::Compact as i32,
            pack: Some(PackRef {
                seq,
                ..pack_ref.clone()
            }),
            txn: None,
            supersedes: supersedes_hex.clone(),
            checkpoint: None,
            created_at: Some(entry_time),
            writer: writer.clone(),
            meta: HashMap::new(),
            settings: None,
        };

        let slot = write_log_segment(&handle.store, manifest.head_seq, |seq| {
            frame::encode_entries(std::iter::once(&make_entry(seq)))
        })
        .await?;
        let seq = slot.first_seq;

        // Build updated manifest
        let mut updated: Manifest = (*manifest).clone();
        updated.head_seq = seq;
        let retired: Vec<_> = supersedes_hex
            .iter()
            .filter(|id| **id != pack_ref.checksum)
            .cloned()
            .collect();
        updated.retire_packs(&retired, seq);
        let sup_set: std::collections::HashSet<&str> = supersedes_hex
            .iter()
            .map(std::string::String::as_str)
            .collect();
        updated
            .packs
            .retain(|p| !sup_set.contains(p.checksum.as_str()) && p.checksum != pack_ref.checksum);
        updated.packs.push(PackRef {
            seq,
            ..pack_ref.clone()
        });
        updated.packs.sort_by_key(|p| p.seq);

        let changed = vec![pack_ref.checksum.clone()];
        let cfg = handle.validated_config_for_manifest(&manifest)?;
        crate::classification::prune_invalid_coverages(&mut updated, &cfg, &changed);
        crate::classification::validate_certificates(
            handle, &manifest, &updated, &changed, candidates,
        )
        .await?;

        let seg_ref = LogSegmentRef {
            key: slot.key.clone(),
            first_seq: seq,
            last_seq: seq,
            size: slot.bytes.len() as u64,
            sealed: true,
        };
        updated.log_segments.push(seg_ref);
        updated.log_segments.sort_by_key(|s| s.first_seq);
        updated.updated_at = Some(time::now());
        updated.writer = writer.clone();
        updated.revision += 1;

        let buf = updated.encode_to_vec();
        let mode = match &known_version {
            Some(v) => PutMode::Update(v.clone()),
            None => PutMode::Create,
        };

        let cas = handle
            .store
            .put(
                keys::MANIFEST,
                PutBody::Bytes(bytes::Bytes::from(buf)),
                mode.into(),
            )
            .await;
        ours.push(slot.key.clone());
        let committed = match cas {
            Ok(meta) => Some((updated, meta.version)),
            Err(e) => match cas_landed(&handle.store, &ours).await {
                Ok(Some((fresh, version))) => {
                    tracing::warn!(repo = %handle.id, seq, "compact manifest CAS errored but landed: {e}");
                    Some((fresh, version))
                }
                Ok(None) => None,
                Err(_) => return Err(WalError::Store(e)),
            },
        };
        if let Some((committed, version)) = committed {
            let _sync = handle.sync_mutex.lock().await;
            // Committed: now a staged pack enters the local copy. If that fails, forget the
            // known version so the next sync reconciles (and downloads it).
            if let Some(staged) = staged
                && !handle.local.pack_path(&new_pack.checksum).exists()
                && let Err(e) = handle
                    .local
                    .install_pack(staged, &staged.with_extension("idx"), &[])
                    .await
            {
                tracing::warn!(error = %e, "published (CAS ok), but installing the pack locally failed; the next sync downloads it");
                handle.manifest_version.lock().take();
                return Ok(seq);
            }
            let applied_seq = handle.state.lock().applied_seq;
            if committed.head_seq > seq
                && applied_seq < committed.head_seq
                && let Err(e) = crate::sync::apply_delta(handle, &committed, &version).await
            {
                tracing::warn!(error = %e, "landed compact catch-up failed; next sync repairs it");
                handle.manifest_version.lock().take();
                return Ok(seq);
            }
            if !handle.adopt_manifest(Arc::new(committed.clone()), version.clone()) {
                return Ok(seq);
            }
            note_entry_time(handle, seq, &entry_time);
            {
                let mut state = handle.state.lock();
                state.manifest_version = Some(version.as_str().to_string());
                state.applied_seq = committed.head_seq;
                // The publisher's own superseded packs are removed by the next pack sync like
                // everyone else's (a scratch-copy base rebuild leaves them in the serving copy;
                // a geometric fold already deleted them — the removal is then a no-op).
                for s in &supersedes_hex {
                    if !state.pending_pack_removals.contains(s) {
                        state.pending_pack_removals.push(s.clone());
                    }
                }
                let ready = state.packs_ready()
                    && state.revision == manifest.revision
                    && committed.revision == manifest.revision + 1;
                state.revision = committed.revision;
                if ready {
                    state.packs_revision = committed.revision;
                }
            }
            crate::state::save_state(handle.local.path(), &handle.state.lock().clone())?;
            return Ok(seq);
        }
        attempts += 1;
        if attempts >= max_retries {
            return Err(WalError::Retry { attempts });
        }
        continue;
    }
}

/// Attach side-files to an already published pack: upload each (immutable,
/// create-if-absent) and CAS the manifest so `PackRef` advertises them
/// (`has_rev` / `has_bitmap` / `has_commit_graph`). Used to retrofit a
/// commit-graph layer onto a base that was imported before layers existed.
pub(crate) async fn annotate_pack_impl(
    handle: &RepoHandle,
    checksum: &str,
    rev: Option<std::path::PathBuf>,
    bitmap: Option<std::path::PathBuf>,
    commit_graph: Option<std::path::PathBuf>,
) -> Result<PackRef, WalError> {
    let writer = crate::handle::instance_id();
    let max_retries = handle.cfg.wal.cas_max_retries;
    handle.sync_impl_level(crate::sync::SyncLevel::Refs).await?;
    if !handle
        .manifest
        .read()
        .packs
        .iter()
        .any(|p| p.checksum == checksum)
    {
        return Err(WalError::Corrupt(format!(
            "pack {checksum} is not in the live set"
        )));
    }
    let mut uploads = Vec::new();
    if let Some(p) = &rev {
        uploads.push(put_immutable_create(
            &handle.store,
            keys::rev_key(checksum),
            p.clone(),
        ));
    }
    if let Some(p) = &bitmap {
        uploads.push(put_immutable_create(
            &handle.store,
            keys::bitmap_key(checksum),
            p.clone(),
        ));
    }
    if let Some(p) = &commit_graph {
        uploads.push(put_immutable_create(
            &handle.store,
            keys::commit_graph_key(checksum),
            p.clone(),
        ));
    }
    for r in futures::future::join_all(uploads).await {
        r?;
    }
    let mut attempts = 0u32;
    loop {
        let (current, known_version) = handle.manifest_pair();
        let mut updated: Manifest = (*current).clone();
        let Some(p) = updated.packs.iter_mut().find(|p| p.checksum == checksum) else {
            return Err(WalError::Corrupt(format!(
                "pack {checksum} left the live set"
            )));
        };
        if rev.is_some() {
            p.has_rev = true;
        }
        if bitmap.is_some() {
            p.has_bitmap = true;
        }
        if commit_graph.is_some() {
            p.has_commit_graph = true;
        }
        let pack_ref = p.clone();
        updated.updated_at = Some(time::now());
        updated.writer = writer.clone();
        updated.revision += 1;
        let mode = match &known_version {
            Some(v) => PutMode::Update(v.clone()),
            None => PutMode::Create,
        };
        match handle
            .store
            .put(
                keys::MANIFEST,
                PutBody::Bytes(bytes::Bytes::from(updated.encode_to_vec())),
                mode.into(),
            )
            .await
        {
            Ok(meta) => {
                let _sync = handle.sync_mutex.lock().await;
                if !handle.adopt_manifest(Arc::new(updated.clone()), meta.version.clone()) {
                    return Ok(pack_ref);
                }
                {
                    let mut state = handle.state.lock();
                    state.manifest_version = Some(meta.version.as_str().to_string());
                    state.revision = updated.revision;
                }
                crate::state::save_state(handle.local.path(), &handle.state.lock().clone())?;
                return Ok(pack_ref);
            }
            Err(StoreError::PreconditionFailed { .. }) => {
                attempts += 1;
                if attempts >= max_retries {
                    return Err(WalError::Retry { attempts });
                }
                handle.sync_impl_level(crate::sync::SyncLevel::Refs).await?;
            }
            Err(e) => return Err(WalError::Store(e)),
        }
    }
}

/// Publish an already built pack (+ idx) as a COMPACT entry of `tier`
/// (supersedes nothing): e.g. a history pack derived from a base that was
/// imported before D18. The files are installed into this handle's local copy
/// (hard link or copy), then `publish_compact` uploads and CASes.
pub(crate) async fn add_pack_impl(
    handle: &RepoHandle,
    pack: &std::path::Path,
    idx: &std::path::Path,
    tier: u32,
    history_of: Option<String>,
) -> Result<u64, WalError> {
    let name = pack.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let hex = name
        .strip_prefix("pack-")
        .and_then(|n| n.strip_suffix(".pack"))
        .ok_or_else(|| {
            WalError::Corrupt(format!(
                "pack file must be named pack-<checksum>.pack: {name}"
            ))
        })?;
    let checksum = gix_hash::ObjectId::from_hex(hex.as_bytes())
        .map_err(|e| WalError::Corrupt(format!("bad pack name {name}: {e}")))?;
    if history_of.is_none() && idx == pack.with_extension("idx") {
        // New objects: published from where they are, moved into the local copy after the
        // commit.
        let info = PackInfo {
            checksum,
            pack_size: std::fs::metadata(pack)?.len(),
            idx_size: std::fs::metadata(idx)?.len(),
            object_count: idx_object_count(idx)?,
            has_rev: false,
            has_bitmap: false,
            has_commit_graph: false,
            history_of: None,
        };
        return publish_compact_from(handle, info, Vec::new(), tier, None, &[], Some(pack)).await;
    }
    let dest = handle.local.pack_path(&checksum);
    std::fs::create_dir_all(
        dest.parent()
            .ok_or_else(|| WalError::Corrupt("destination has no parent".into()))?,
    )?;
    for (src, dst) in [(pack, dest.clone()), (idx, dest.with_extension("idx"))] {
        if !dst.exists() && std::fs::hard_link(src, &dst).is_err() {
            std::fs::copy(src, &dst)?;
        }
    }
    if let Some(base) = &history_of {
        handle.local.mark_history_pack(&checksum, base).await?;
    }
    handle.local.refresh_async().await?;
    let info = handle
        .local
        .packs()?
        .into_iter()
        .find(|p| p.checksum == checksum)
        .ok_or_else(|| WalError::Corrupt(format!("pack {hex} not visible after install")))?;
    publish_compact_impl(handle, info, Vec::new(), tier).await
}

/// Object count of a pack index: its last fan-out entry (after the 8-byte version-2 header).
fn idx_object_count(idx: &std::path::Path) -> Result<u64, WalError> {
    let bytes = std::fs::read(idx)?;
    let fanout = if bytes.starts_with(b"\xfftOc") { 8 } else { 0 };
    let last: [u8; 4] = bytes
        .get(fanout + 255 * 4..fanout + 256 * 4)
        .and_then(|b| b.try_into().ok())
        .ok_or_else(|| WalError::Corrupt(format!("truncated pack index {}", idx.display())))?;
    Ok(u64::from(u32::from_be_bytes(last)))
}

/// D24: publish a settings document — one SETTINGS log entry (history) and the
/// manifest's inline `settings` (what readers use), committed by the manifest
/// CAS like every other write. Round trips on the happy path: log PUT + manifest
/// CAS (2); the slot protocol handles contention like compaction does.
pub(crate) async fn publish_settings_impl(
    handle: &RepoHandle,
    toml_text: &str,
    author: &str,
    message: &str,
) -> Result<u64, WalError> {
    let writer = crate::handle::instance_id();
    let max_retries = handle.cfg.wal.cas_max_retries;
    let mut attempts = 0u32;
    let mut ours: Vec<String> = Vec::new();
    loop {
        handle.sync_impl_level(crate::sync::SyncLevel::Refs).await?;
        let (manifest, known_version) = handle.manifest_pair();
        let revision = manifest.settings.as_ref().map_or(0, |s| s.revision) + 1;
        let settings = walgit_proto::v1::RepoSettings {
            toml: toml_text.to_string(),
            revision,
            author: author.to_string(),
            updated_at: Some(time::now()),
            message: message.to_string(),
        };
        let entry_time = time::now();
        let make_entry = |seq: u64| LogEntry {
            seq,
            kind: EntryKind::Settings as i32,
            pack: None,
            txn: None,
            supersedes: Vec::new(),
            checkpoint: None,
            created_at: Some(entry_time),
            writer: writer.clone(),
            meta: HashMap::from([
                ("author".to_string(), author.to_string()),
                ("message".to_string(), message.to_string()),
            ]),
            settings: Some(settings.clone()),
        };

        let slot = write_log_segment(&handle.store, manifest.head_seq, |seq| {
            frame::encode_entries(std::iter::once(&make_entry(seq)))
        })
        .await?;
        ours.push(slot.key.clone());
        let seq = slot.first_seq;
        let mut updated: Manifest = (*manifest).clone();
        updated.head_seq = seq;
        updated.settings = Some(settings);
        updated.log_segments.push(LogSegmentRef {
            key: slot.key.clone(),
            first_seq: seq,
            last_seq: seq,
            size: slot.bytes.len() as u64,
            sealed: true,
        });
        updated.log_segments.sort_by_key(|s| s.first_seq);
        updated.updated_at = Some(time::now());
        updated.writer = writer.clone();
        updated.revision += 1;
        let buf = updated.encode_to_vec();
        let mode = match &known_version {
            Some(v) => PutMode::Update(v.clone()),
            None => PutMode::Create,
        };
        let cas = handle
            .store
            .put(
                keys::MANIFEST,
                PutBody::Bytes(bytes::Bytes::from(buf)),
                mode.into(),
            )
            .await;
        let cas = match cas {
            Ok(meta) => Ok(meta.version),
            Err(e) => match cas_landed(&handle.store, &ours).await? {
                Some((fresh, version)) => {
                    updated = fresh;
                    Ok(version)
                }
                None => Err(e),
            },
        };
        match cas {
            Ok(version) => {
                let meta = walgit_store::ObjectMeta {
                    key: keys::MANIFEST.into(),
                    size: 0,
                    version,
                };
                let _sync = handle.sync_mutex.lock().await;
                if !handle.adopt_manifest(Arc::new(updated.clone()), meta.version.clone()) {
                    return Ok(revision);
                }
                note_entry_time(handle, seq, &entry_time);
                {
                    let mut state = handle.state.lock();
                    state.manifest_version = Some(meta.version.as_str().to_string());
                    let ready = state.packs_ready()
                        && state.revision == manifest.revision
                        && manifest.packs == updated.packs;
                    state.applied_seq = seq;
                    state.revision = updated.revision;
                    if ready {
                        state.packs_revision = updated.revision;
                    }
                }
                crate::state::save_state(handle.local.path(), &handle.state.lock().clone())?;
                *handle.effective.lock() = None;
                tracing::info!(repo = %handle.id, seq, revision, author, "settings published");
                return Ok(revision);
            }
            Err(StoreError::PreconditionFailed { .. } | StoreError::Retryable(_)) => {
                attempts += 1;
                if attempts >= max_retries {
                    return Err(WalError::Retry { attempts });
                }
                continue;
            }
            Err(e) => return Err(WalError::Store(e)),
        }
    }
}
