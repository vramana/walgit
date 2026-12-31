//! Registry: process-wide map of `RepoId` -> Arc<RepoHandle>.
#![allow(clippy::unnecessary_wraps)]

use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use futures::StreamExt;
use prost::Message;
use walgit_git::{LocalRepo, ObjectFormat, RepoId};
use walgit_proto::WAL_FORMAT_VERSION;
use walgit_proto::keys;
use walgit_proto::v1::Manifest;
use walgit_store::{DynStore, ObjectStore, Prefixed, PutBody, PutMode, StoreError};

use crate::error::WalError;
use crate::handle::RepoHandle;
use crate::state::{RepoState, load_state, save_state};
use crate::store_proto::get_message;

/// Initial content of a repository created with [`Registry::create_with`].
pub struct Initial {
    /// The objects, as a pack outside the local copy (it is moved in after the create commits).
    pub pack: Option<walgit_git::IngestedPack>,
    /// The refs to set (and HEAD), as a transaction from nothing.
    pub txn: walgit_proto::v1::RefTransaction,
}

/// Remove a local copy: renamed aside first (atomic, so it is never seen half-deleted), then
/// deleted. Only a crash in between leaves a `*.discarded-*` directory behind
/// ([`remove_discarded_dirs`] at the next start).
fn discard_local_dir(dir: &std::path::Path) -> Result<(), WalError> {
    if !dir.exists() {
        return Ok(());
    }
    let mut aside = dir.as_os_str().to_owned();
    aside.push(format!(".discarded-{}", uuid::Uuid::new_v4().simple()));
    let aside = std::path::PathBuf::from(aside);
    std::fs::rename(dir, &aside).map_err(WalError::Io)?;
    let _ = std::fs::remove_dir_all(&aside);
    Ok(())
}

/// Remove `<owner>/<name>.discarded-*` directories under `root`: local copies set aside by
/// [`discard_local_dir`] whose removal a crash interrupted.
fn remove_discarded_dirs(root: &std::path::Path) {
    let Ok(owners) = std::fs::read_dir(root) else {
        return;
    };
    for owner in owners.filter_map(Result::ok) {
        let Ok(entries) = std::fs::read_dir(owner.path()) else {
            continue;
        };
        for e in entries.filter_map(Result::ok) {
            if e.file_name().to_string_lossy().contains(".discarded-") {
                tracing::info!(path = %e.path().display(), "removing a local copy discarded before a restart");
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
}

pub struct Registry {
    store: DynStore,
    cfg: Arc<walgit_config::Config>,
    cache_root: std::path::PathBuf,
    repos: DashMap<RepoId, Arc<RepoHandle>>,
    /// Per-repo single-flight guard for open/create so two concurrent first
    /// requests never both `git init` / materialize the same repo.
    opening: DashMap<RepoId, Arc<tokio::sync::Mutex<()>>>,
    /// Background task log + (repo, kind) locks for this instance.
    tasks: Arc<crate::tasks::Tasks>,
    /// Pack-data block cache shared by every remote reader.
    blocks: Arc<crate::remote::BlockCache>,
    /// `list()` answer + when it was computed (`LIST_TTL`); single-flight refresh.
    listing: tokio::sync::Mutex<Option<(Instant, Arc<Vec<RepoId>>)>>,
}

/// How long a repository listing is served from memory before the bucket is asked again.
/// Owner/repo pages, the maintainer's pass and the bridge all call `list()`; a new repository
/// created on another host appears within this on every instance (on this one immediately).
const LIST_TTL: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Default, Debug)]
pub struct EvictReport {
    pub evicted: usize,
    pub remaining_bytes: u64,
}

impl Registry {
    pub fn new(store: DynStore, cfg: Arc<walgit_config::Config>) -> Arc<Self> {
        let cache_root = cfg.cache.dir.clone();
        remove_discarded_dirs(&cache_root);
        let blocks = crate::remote::BlockCache::new(cfg.cache.remote_block_bytes.as_u64());
        Arc::new(Registry {
            store,
            cfg,
            cache_root,
            repos: DashMap::new(),
            opening: DashMap::new(),
            tasks: crate::tasks::Tasks::new(),
            blocks,
            listing: tokio::sync::Mutex::new(None),
        })
    }

    pub fn store(&self) -> &DynStore {
        &self.store
    }

    pub fn tasks(&self) -> &Arc<crate::tasks::Tasks> {
        &self.tasks
    }

    pub fn blocks(&self) -> &Arc<crate::remote::BlockCache> {
        &self.blocks
    }

    pub fn config(&self) -> &Arc<walgit_config::Config> {
        &self.cfg
    }

    /// Open an existing repo. Err(NotFound) if manifest.pb is absent or a tombstone.
    pub async fn open(&self, id: &RepoId) -> Result<Arc<RepoHandle>, WalError> {
        // Every request that touches a repo goes through here: tag the
        // enclosing `http.request` span (no-op outside one).
        tracing::Span::current().record("repo", tracing::field::display(id));
        if let Some(h) = self.cached(id) {
            return Ok(h);
        }
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let _g = gate.lock().await;
        if let Some(h) = self.cached(id) {
            return Ok(h);
        }

        let prefix = id.store_prefix();
        let prefixed = Prefixed::new(self.store.clone(), prefix);

        // Read manifest (NotFound if absent or a tombstone)
        let Some((meta, manifest)) = get_message::<Manifest>(&prefixed, keys::MANIFEST).await?
        else {
            return Err(WalError::NotFound);
        };

        crate::validate_manifest(&manifest)?;

        // Open or init local repo (LocalRepo joins owner/name.git onto the root). A local copy
        // of another incarnation (a repository removed and created again at this path) is
        // discarded, never synced forward.
        let format = parse_object_format(&manifest.object_format);
        let local = match LocalRepo::open(&self.cache_root, id)? {
            Some(l) if load_state(l.path()).incarnation == manifest.incarnation => l,
            Some(_) => {
                discard_local_dir(&id.local_dir(&self.cache_root))?;
                LocalRepo::init(&self.cache_root, id, format)?
            }
            None => LocalRepo::init(&self.cache_root, id, format)?,
        };

        // Load state
        let mut state = load_state(local.path());
        state.incarnation.clone_from(&manifest.incarnation);
        // A persisted readiness counter is not evidence that inherited files
        // are intact. Reconcile nonempty inventories once after process open.
        state.packs_revision = 0;

        let state_is_behind =
            state.applied_seq < manifest.head_seq || state.revision != manifest.revision;
        let manifest_version = meta.version.clone();

        let handle = RepoHandle::new(
            id.clone(),
            local,
            prefixed,
            self.cfg.clone(),
            manifest.clone(),
            Some(manifest_version.clone()),
            state,
            self.tasks.clone(),
            self.blocks.clone(),
        );

        let handle = Arc::new(handle);
        handle.set_self_arc(handle.clone());

        // The manifest GET above is already fresh. Apply that exact value
        // directly instead of issuing a second manifest GET merely to learn
        // what we already hold. Cold open remains one manifest round, followed
        // by checkpoint/log objects in parallel/sequence as required.
        if state_is_behind {
            crate::sync::apply_delta(&handle, &manifest, &manifest_version).await?;
        }

        if manifest.packs.is_empty() {
            let mut state = handle.state.lock();
            state.packs_revision = state.revision;
        }
        self.repos.insert(id.clone(), handle.clone());
        Ok(handle)
    }

    /// The cached handle, unless a sync found its repository gone (then it is dropped).
    fn cached(&self, id: &RepoId) -> Option<Arc<RepoHandle>> {
        let h = self.repos.get(id)?.clone();
        if h.gone.load(std::sync::atomic::Ordering::SeqCst) {
            self.repos.remove_if(id, |_, v| Arc::ptr_eq(v, &h));
            return None;
        }
        Some(h)
    }

    /// Remove a repository: replace its manifest with a tombstone (a CAS on the version read).
    /// The manifest is never deleted and no object is deleted here: S3 has no conditional
    /// DELETE, and a DELETE that reached the bucket late could remove a newer repository's
    /// data. The removed repository's objects are unreferenced garbage for a sweep.
    /// Err(NotFound) if there is no repository (absent or already a tombstone).
    pub async fn delete(&self, id: &RepoId) -> Result<(), WalError> {
        let root = Prefixed::new(self.store.clone(), id.store_prefix());
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let _g = gate.lock().await;
        // Drop the handle so no request on this instance publishes into it; in-flight requests
        // hold their own Arc, and their CAS fails once the tombstone is there.
        self.repos.remove(id);
        self.invalidate_listing();
        let mut ours: Option<String> = None;
        let mut removed = false;
        for _ in 0..8 {
            // Presence, not contents: a repository whose manifest does not decode is damaged,
            // and must still be removable.
            let Some(head) = root.head(keys::MANIFEST).await? else {
                return Err(WalError::NotFound);
            };
            let current = get_message::<Manifest>(&root, keys::MANIFEST)
                .await
                .ok()
                .flatten()
                .map(|(_, m)| m);
            if current.as_ref().is_some_and(|m| m.removed) {
                // Ours (a lost reply), or someone else's removal: either way it is gone.
                if ours.is_some() && current.as_ref().map(|m| &m.incarnation) == ours.as_ref() {
                    removed = true;
                    break;
                }
                return Err(WalError::NotFound);
            }
            let incarnation = current
                .as_ref()
                .map(|m| m.incarnation.clone())
                .unwrap_or_default();
            if ours.as_ref().is_some_and(|o| *o != incarnation) {
                // Another repository at this path since we started: not ours to remove.
                return Err(WalError::NotFound);
            }
            ours = Some(incarnation.clone());
            let tombstone = Manifest {
                format_version: WAL_FORMAT_VERSION,
                repo: id.to_string(),
                incarnation,
                removed: true,
                revision: current.as_ref().map_or(1, |m| m.revision + 1),
                updated_at: Some(walgit_proto::time::now()),
                writer: crate::handle::instance_id(),
                ..Default::default()
            };
            // A failure is decided by the next read (ours landed, someone moved it, or retry).
            if root
                .put(
                    keys::MANIFEST,
                    PutBody::Bytes(bytes::Bytes::from(tombstone.encode_to_vec())),
                    PutMode::Update(head.version).into(),
                )
                .await
                .is_ok()
            {
                removed = true;
                break;
            }
        }
        if !removed {
            return Err(WalError::Retry { attempts: 8 });
        }
        self.repos.remove(id);
        self.invalidate_listing();
        discard_local_dir(&id.local_dir(&self.cache_root))?;
        Ok(())
    }

    /// Create an empty repository. Err(AlreadyExists) if one exists.
    pub async fn create(
        &self,
        id: &RepoId,
        format: ObjectFormat,
    ) -> Result<Arc<RepoHandle>, WalError> {
        self.create_with(id, format, None).await
    }

    /// Create a repository, optionally with initial content (a pack and the refs to set), in
    /// **one** manifest write: the pack and the first log segment are uploaded first, then the
    /// manifest is created (or a tombstone taken over) with a CAS. Before that write nothing is
    /// visible; after it the whole repository is. Err(AlreadyExists) if one exists.
    pub async fn create_with(
        &self,
        id: &RepoId,
        format: ObjectFormat,
        initial: Option<Initial>,
    ) -> Result<Arc<RepoHandle>, WalError> {
        // Never hand back a cached handle: the bucket decides whether the repository exists.
        // (The open gate is not held while uploading: a create that hangs must not block reads
        // of this path; it is taken below to install the local copy.)
        self.repos.remove(id);

        let prefixed = Prefixed::new(self.store.clone(), id.store_prefix());
        let (mode, revision) = match get_message::<Manifest>(&prefixed, keys::MANIFEST).await {
            Ok(None) => (PutMode::Create, 1),
            Ok(Some((meta, m))) if m.removed => (PutMode::Update(meta.version), m.revision + 1),
            // Live, or present but undecodable (a damaged repository still exists).
            Ok(Some(_)) | Err(walgit_store::coord::CoordError::Decode(_)) => {
                return Err(WalError::AlreadyExists);
            }
            Err(e) => return Err(e.into()),
        };
        let incarnation = uuid::Uuid::new_v4().simple().to_string();
        let writer = crate::handle::instance_id();
        let mut manifest = Manifest {
            format_version: WAL_FORMAT_VERSION,
            repo: id.to_string(),
            object_format: format.as_str().to_string(),
            updated_at: Some(walgit_proto::time::now()),
            writer: writer.clone(),
            revision,
            incarnation: incarnation.clone(),
            ..Default::default()
        };
        if let Some(init) = &initial {
            let pack_ref = init.pack.as_ref().map(|p| {
                let mut r = crate::publish::pack_ref_from_ingested(p, 1);
                r.published_at = Some(walgit_proto::time::now());
                r
            });
            if let Some(p) = &init.pack {
                crate::publish::upload_pack(&prefixed, p).await?;
            }
            let entry = crate::publish::build_initial_entry(pack_ref.clone(), &init.txn, &writer);
            let slot = crate::publish::write_log_segment(&prefixed, 0, |_| {
                walgit_proto::frame::encode_entries(std::iter::once(&entry))
            })
            .await?;
            manifest.head_seq = 1;
            manifest.packs.extend(pack_ref);
            manifest.log_segments.push(walgit_proto::v1::LogSegmentRef {
                key: slot.key,
                first_seq: 1,
                last_seq: 1,
                size: slot.bytes.len() as u64,
                sealed: true,
            });
        }

        let put = prefixed
            .put(
                keys::MANIFEST,
                PutBody::Bytes(bytes::Bytes::from(manifest.encode_to_vec())),
                mode.into(),
            )
            .await;
        let version = match put {
            Ok(meta) => meta.version,
            // Any failure is decided from the bucket: our incarnation there means ours landed.
            Err(error) => match get_message::<Manifest>(&prefixed, keys::MANIFEST).await? {
                Some((meta, m)) if m.incarnation == incarnation => meta.version,
                Some(_) if matches!(error, StoreError::PreconditionFailed { .. }) => {
                    return Err(WalError::AlreadyExists);
                }
                _ => return Err(WalError::Store(error)),
            },
        };
        self.invalidate_listing();

        let gate = self.opening.entry(id.clone()).or_default().clone();
        let _g = gate.lock().await;
        // An open on this instance may have got there first (it read our manifest).
        if let Some(h) = self.cached(id)
            && h.manifest().incarnation == incarnation
        {
            return Ok(h);
        }
        // The local copy starts empty; the initial pack and refs enter it only now that the
        // bucket has them. If that fails, the state says so and the first sync fills it in.
        self.repos.remove(id);
        discard_local_dir(&id.local_dir(&self.cache_root))?;
        let local = LocalRepo::init(&self.cache_root, id, format)?;
        let mut state = RepoState {
            incarnation,
            ..Default::default()
        };
        let installed = match &initial {
            None => true,
            Some(init) => {
                let pack_ok = match &init.pack {
                    Some(p) => local
                        .install_pack(&p.pack_path, &p.idx_path, &[])
                        .await
                        .is_ok(),
                    None => true,
                };
                pack_ok && local.apply_ref_txn(&init.txn, false).is_ok()
            }
        };
        if installed {
            state.manifest_version = Some(version.as_str().to_string());
            state.applied_seq = manifest.head_seq;
            state.revision = manifest.revision;
            state.packs_revision = manifest.revision;
        }
        save_state(local.path(), &state)?;
        let known = installed.then(|| version.clone());
        let handle = RepoHandle::new(
            id.clone(),
            local,
            prefixed,
            self.cfg.clone(),
            manifest,
            known,
            state,
            self.tasks.clone(),
            self.blocks.clone(),
        );
        let handle = Arc::new(handle);
        handle.set_self_arc(handle.clone());
        self.repos.insert(id.clone(), handle.clone());
        Ok(handle)
    }

    /// Open or create.
    pub async fn open_or_create(
        &self,
        id: &RepoId,
        format: ObjectFormat,
    ) -> Result<Arc<RepoHandle>, WalError> {
        match self.open(id).await {
            Ok(h) => Ok(h),
            Err(WalError::NotFound) => self.create(id, format).await,
            Err(e) => Err(e),
        }
    }

    /// Every repository (sorted owner, name), from memory for `LIST_TTL`, else recomputed with
    /// **delimited** listings — `repos/` → owners, `repos/<o>/` → names (one round, all owners
    /// in parallel) — and one HEAD of `manifest.pb` per candidate (parallel, one round) so a
    /// prefix whose manifest is gone (deleted repository) is not a repository. Never a walk over
    /// the objects under `repos/`: that was 122 k keys and 8–9 s per owners page (2026-08-22).
    pub async fn list(&self) -> Result<Vec<RepoId>, WalError> {
        let mut slot = self.listing.lock().await;
        if let Some((at, repos)) = slot.as_ref()
            && at.elapsed() < LIST_TTL
        {
            return Ok(repos.as_ref().clone());
        }
        let repos = Arc::new(self.list_uncached().await?);
        *slot = Some((Instant::now(), repos.clone()));
        Ok(repos.as_ref().clone())
    }

    /// Forget the cached listing (after this host created or deleted a repository).
    fn invalidate_listing(&self) {
        if let Ok(mut slot) = self.listing.try_lock() {
            *slot = None;
        }
    }

    async fn list_uncached(&self) -> Result<Vec<RepoId>, WalError> {
        let owners = self.store.list_prefixes("repos/").await?;
        let per_owner = futures::stream::iter(owners)
            .map(|owner_prefix| {
                let store = self.store.clone();
                async move { store.list_prefixes(&owner_prefix).await }
            })
            .buffer_unordered(16)
            .collect::<Vec<_>>()
            .await;
        let mut candidates = Vec::new();
        for r in per_owner {
            for repo_prefix in r? {
                // repos/<owner>/<repo>/
                if let Some(id) = repo_prefix
                    .strip_prefix("repos/")
                    .and_then(|s| s.strip_suffix('/'))
                    .and_then(|s| RepoId::from_str(s).ok())
                {
                    candidates.push(id);
                }
            }
        }
        let present = futures::stream::iter(candidates)
            .map(|id| {
                let store = self.store.clone();
                async move {
                    let key = format!("{}{}", id.store_prefix(), keys::MANIFEST);
                    // Read, not HEAD: a tombstone is present but is not a repository. A manifest
                    // that does not decode is a damaged repository, still listed.
                    match walgit_store::ObjectStoreExt::get_bytes(store.as_ref(), &key).await {
                        Ok(Some((_, bytes))) => {
                            let removed = Manifest::decode(bytes.as_ref()).is_ok_and(|m| m.removed);
                            Ok((!removed).then_some(id))
                        }
                        Ok(None) => Ok(None),
                        Err(e) => Err(e),
                    }
                }
            })
            .buffer_unordered(32)
            .collect::<Vec<_>>()
            .await;
        let mut repos = Vec::new();
        for r in present {
            if let Some(id) = r? {
                repos.push(id);
            }
        }
        repos.sort_by(|a, b| {
            a.owner()
                .cmp(b.owner())
                .then_with(|| a.name().cmp(b.name()))
        });
        Ok(repos)
    }

    /// Disk cache maintenance: evict idle repos beyond `cache.max_bytes` / `evict_idle_after`.
    pub async fn evict_idle(self: &Arc<Self>) -> Result<EvictReport, WalError> {
        let registry = Arc::clone(self);
        tokio::task::spawn_blocking(move || registry.evict_idle_blocking())
            .await
            .map_err(|e| WalError::Corrupt(format!("cache eviction task: {e}")))?
    }

    #[expect(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "Disk watermarks are approximate nonnegative fractions, with truncation to whole bytes"
    )]
    fn evict_idle_blocking(&self) -> Result<EvictReport, WalError> {
        let evict_after = self.cfg.cache.evict_idle_after;
        // D25: budget mode evicts past `cache.max_bytes`; disk mode only under
        // disk pressure (filesystem of `cache.dir` above `disk_high_watermark`)
        // — then down to the low mark (watermark − 10 %), oldest idle first.
        let max_bytes = if self.cfg.cache_is_disk() {
            match disk_usage(&self.cfg.cache.dir) {
                Some((used, total)) if total > 0 && self.cfg.cache.disk_high_watermark > 0.0 => {
                    let frac = used as f64 / total as f64;
                    metrics::gauge!("walgit_cache_disk_used_fraction").set(frac);
                    if frac <= self.cfg.cache.disk_high_watermark {
                        return Ok(EvictReport::default());
                    }
                    let low = ((self.cfg.cache.disk_high_watermark - 0.10).max(0.0) * total as f64)
                        as u64;
                    // Other data on the filesystem counts against us: target =
                    // cache bytes − (used − low).
                    let over = used.saturating_sub(low);
                    let cache_bytes: u64 = self
                        .repos
                        .iter()
                        .map(|e| dir_size(e.value().local.path()))
                        .sum();
                    tracing::warn!(
                        used,
                        total,
                        over,
                        "cache disk above high watermark: evicting idle repositories"
                    );
                    cache_bytes.saturating_sub(over)
                }
                _ => return Ok(EvictReport::default()),
            }
        } else {
            self.cfg.cache.max_bytes.as_u64()
        };
        let now = std::time::Instant::now();

        let mut evicted = 0;
        let mut candidates: Vec<(RepoId, Instant, Arc<RepoHandle>)> = Vec::new();

        // Collect idle repos. In-use checks happen again while evicting: a
        // request may acquire a ReadGuard after this snapshot.
        for entry in &self.repos {
            let handle = entry.value();
            let last_access = handle.last_access();
            if now.duration_since(last_access) > evict_after {
                candidates.push((entry.key().clone(), last_access, handle.clone()));
            }
        }

        // Sort by oldest access first.
        candidates.sort_by_key(|(_, t, _)| *t);

        // Calculate total cache size and evict as needed.
        let mut total_bytes: u64 = candidates
            .iter()
            .map(|(_, _, h)| dir_size(h.local.path()))
            .sum();

        for (id, _, handle) in &candidates {
            if total_bytes <= max_bytes {
                break;
            }
            // Hold both gates through removal. `sync_mutex` excludes a sync
            // beginning between the idle snapshot and removal; `rw.write`
            // excludes leaked/long-lived request ReadGuards. The old code only
            // probed sync_mutex and immediately dropped it, so it could delete
            // packs underneath an active reader.
            let Ok(_sync) = handle.sync_mutex.try_lock() else {
                continue;
            };
            let Ok(_write) = handle.rw.try_write() else {
                continue;
            };
            let path = handle.local.path().to_path_buf();
            let bytes = dir_size(&path);
            self.repos.remove(id);
            let _ = std::fs::remove_dir_all(&path);
            total_bytes = total_bytes.saturating_sub(bytes);
            evicted += 1;
        }

        Ok(EvictReport {
            evicted,
            remaining_bytes: total_bytes,
        })
    }
}

fn parse_object_format(s: &str) -> ObjectFormat {
    match s {
        "sha256" => ObjectFormat::Sha256,
        _ => ObjectFormat::Sha1,
    }
}

/// Bytes a repo directory occupies: symlinks (mount-linked base packs) count
/// as their link size, hard links (the pack index shared between the Serve
/// level and the remote reader) once.
fn dir_size(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    fn walk(p: &std::path::Path, seen: &mut std::collections::HashSet<(u64, u64)>) -> u64 {
        let mut total = 0;
        if let Ok(entries) = std::fs::read_dir(p) {
            for entry in entries.flatten() {
                let path = entry.path();
                // `DirEntry::metadata` does not follow symlinks: a linked base
                // pack is a few bytes here, as it should be.
                let Ok(meta) = entry.metadata() else { continue };
                if meta.is_dir() {
                    total += walk(&path, seen);
                } else if meta.nlink() <= 1 || seen.insert((meta.dev(), meta.ino())) {
                    total += meta.len();
                }
            }
        }
        total
    }
    walk(path, &mut std::collections::HashSet::new())
}

/// (used, total) bytes of the filesystem holding `path` (statvfs).
// statvfs's block fields are u32 on macOS and u64 on Linux, so `as u64` is the one spelling
// that is lossless on both; `From` would be a useless conversion on Linux.
#[allow(clippy::cast_lossless)]
fn disk_usage(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c = CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: statvfs is a C integer struct; all-zero is a valid initialized value.
    #[allow(unsafe_code)]
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: c is NUL-terminated and live; st is aligned writable storage for statvfs.
    #[allow(unsafe_code)]
    let result = unsafe { libc::statvfs(c.as_ptr(), &raw mut st) };
    if result != 0 {
        return None;
    }
    let total = st.f_blocks as u64 * st.f_frsize as u64;
    let avail = st.f_bavail as u64 * st.f_frsize as u64;
    Some((total.saturating_sub(avail), total))
}
