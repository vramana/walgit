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

    /// Open an existing repo. Err(NotFound) if manifest.pb absent.
    pub async fn open(&self, id: &RepoId) -> Result<Arc<RepoHandle>, WalError> {
        self.open_inner(id, false).await
    }

    /// [`open`](Self::open) that also opens a repository whose create is still pending
    /// (verifying a copy before it is sealed). Never caches the handle.
    pub async fn open_any(&self, id: &RepoId) -> Result<Arc<RepoHandle>, WalError> {
        self.open_inner(id, true).await
    }

    async fn open_inner(&self, id: &RepoId, pending_ok: bool) -> Result<Arc<RepoHandle>, WalError> {
        // Every request that touches a repo goes through here: tag the
        // enclosing `http.request` span (no-op outside one).
        tracing::Span::current().record("repo", tracing::field::display(id));
        if let Some(h) = self.repos.get(id) {
            return Ok(h.clone());
        }
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let _g = gate.lock().await;
        if let Some(h) = self.repos.get(id) {
            return Ok(h.clone());
        }

        let prefix = id.store_prefix();
        let prefixed = Prefixed::new(self.store.clone(), prefix);

        // Read manifest (NotFound if absent)
        let Some((meta, manifest)) = get_message::<Manifest>(&prefixed, keys::MANIFEST).await?
        else {
            return Err(WalError::NotFound);
        };

        crate::validate_manifest(&manifest)?;
        if manifest.removed {
            return Err(WalError::NotFound);
        }
        if manifest.pending_create && !pending_ok {
            // Being created (or a create that never finished): not a repository yet.
            return Err(WalError::NotFound);
        }
        let prefixed = repo_store(&self.store, id, &manifest);

        // Open or init local repo (LocalRepo joins owner/name.git onto the root). A local copy
        // made for another incarnation of this path (the repository was removed and created
        // again, here or on another instance) is not this repository's: start over.
        let format = parse_object_format(&manifest.object_format);
        let local = match LocalRepo::open(&self.cache_root, id)? {
            Some(l) if load_state(l.path()).incarnation == manifest.incarnation => l,
            Some(l) => {
                tracing::warn!(repo = %id, "local copy belongs to an earlier repository at this path; discarding it");
                let dir = l.path().to_path_buf();
                drop(l);
                discard_local_dir(&dir)?;
                LocalRepo::init(&self.cache_root, id, format)?
            }
            None => LocalRepo::init(&self.cache_root, id, format)?,
        };

        // Load state
        let mut state = load_state(local.path());
        state.incarnation.clone_from(&manifest.incarnation);
        drop_unreferenced(&local, &manifest, &state);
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
        if !pending_ok {
            self.repos.insert(id.clone(), handle.clone());
        }
        Ok(handle)
    }

    /// Delete a repository: every object under its store prefix, the cached
    /// handle and the local copy. Err(NotFound) if the manifest does not exist.
    /// Other instances notice on their next freshness check (manifest GET -> 404).
    pub async fn delete(&self, id: &RepoId) -> Result<(), WalError> {
        let root = Prefixed::new(self.store.clone(), id.store_prefix());
        // The incarnation this removal is about (the first manifest we see); a different one
        // later is a new repository, not ours to remove.
        let mut target: Option<Option<String>> = None;
        let mut attempts = 0;
        let manifest = loop {
            attempts += 1;
            // Presence, not contents: a repository whose manifest does not decode must still
            // be removable.
            let Some(meta) = root.head(keys::MANIFEST).await? else {
                return Err(WalError::NotFound);
            };
            let manifest = get_message::<Manifest>(&root, keys::MANIFEST)
                .await
                .ok()
                .flatten()
                .map(|(_, m)| m);
            let incarnation = manifest.as_ref().map(|m| m.incarnation.clone());
            if manifest.as_ref().is_some_and(|m| m.removed)
                || target.as_ref().is_some_and(|t| *t != incarnation)
            {
                return Err(WalError::NotFound);
            }
            target = Some(incarnation.clone());
            // Drop the handle so no request on this instance publishes into a repository that
            // is being removed; in-flight requests hold their own Arc (their CAS fails).
            self.repos.remove(id);
            self.invalidate_listing();
            // The removal commits by replacing the manifest with a tombstone, conditional on
            // the version we looked at. The manifest is never DELETEd: S3 has no conditional
            // delete, and a DELETE that reached the bucket late would remove whatever manifest
            // is there then, a newer repository's included. A PUT conditional on an old
            // version cannot. `cas_manifest` reads the write back: an acknowledgement alone
            // is not proof.
            let tombstone = Manifest {
                format_version: WAL_FORMAT_VERSION,
                repo: id.to_string(),
                incarnation: incarnation.clone().unwrap_or_default(),
                layout: manifest.as_ref().map_or(0, |m| m.layout),
                removed: true,
                revision: manifest.as_ref().map_or(1, |m| m.revision + 1),
                updated_at: Some(walgit_proto::time::now()),
                writer: crate::handle::instance_id(),
                ..Default::default()
            };
            let result = crate::publish::cas_manifest(
                &root,
                &tombstone,
                &tombstone,
                PutMode::Update(meta.version),
            )
            .await;
            match result {
                Ok(_) => break manifest,
                Err(
                    StoreError::PreconditionFailed { .. }
                    | StoreError::Retryable(_)
                    | StoreError::NotFound { .. },
                ) => {
                    // Ours may have landed, someone else may have removed it, or a writer
                    // moved the manifest: decide from the bucket.
                    let now = get_message::<Manifest>(&root, keys::MANIFEST)
                        .await?
                        .map(|(_, m)| m);
                    if now
                        .as_ref()
                        .is_some_and(|m| m.removed && Some(m.incarnation.clone()) == incarnation)
                    {
                        break manifest;
                    }
                    if attempts >= 8 {
                        return Err(WalError::Retry { attempts });
                    }
                }
                Err(e) => return Err(e.into()),
            }
        };
        self.repos.remove(id);
        self.invalidate_listing();
        // Now the removed incarnation's objects. Nothing can reference them again (a new
        // repository at this path gets a new incarnation and subtree), so a delete that lands
        // late harms nothing. Flat repositories (before layouts): their flat keys, never an
        // `i/` subtree. Interrupted here, they stay as garbage for the sweep.
        let objects = match &manifest {
            Some(m) if m.layout == LAYOUT_INCARNATION => repo_store(&self.store, id, m),
            _ => root.clone(),
        };
        let flat = manifest
            .as_ref()
            .is_none_or(|m| m.layout != LAYOUT_INCARNATION);
        let mut after: Option<String> = None;
        loop {
            let mut stream = objects.list("", after.as_deref());
            let mut last = None;
            while let Some(res) = stream.next().await {
                let m = res?;
                let keep = m.key == keys::MANIFEST || (flat && m.key.starts_with(INCARNATIONS_DIR));
                if !keep {
                    objects.delete(&m.key, None).await?;
                }
                last = Some(m.key);
            }
            match last {
                Some(k) => after = Some(k),
                None => break,
            }
        }
        discard_local_dir(&id.local_dir(&self.cache_root))?;
        self.repos.remove(id);
        Ok(())
    }

    /// Forget the cached handle of `id` (the repository was removed or recreated elsewhere):
    /// the next `open` reads the manifest again and checks the local copy's incarnation.
    pub fn forget(&self, id: &RepoId) {
        self.repos.remove(id);
    }

    /// CAS-create manifest.pb (`PutMode::Create`). Err(AlreadyExists) on 412.
    pub async fn create(
        &self,
        id: &RepoId,
        format: ObjectFormat,
    ) -> Result<Arc<RepoHandle>, WalError> {
        self.create_inner(id, format, false).await
    }

    /// Create a repository that stays invisible (`pending_create`: `open` answers `NotFound`
    /// everywhere) until the returned handle's [`RepoHandle::seal_create`]. Populate it in
    /// between; a create that fails or is abandoned is never seen half done, and is taken
    /// over by the next create of this path.
    pub async fn create_pending(
        &self,
        id: &RepoId,
        format: ObjectFormat,
    ) -> Result<Arc<RepoHandle>, WalError> {
        self.create_inner(id, format, true).await
    }

    async fn create_inner(
        &self,
        id: &RepoId,
        format: ObjectFormat,
        pending: bool,
    ) -> Result<Arc<RepoHandle>, WalError> {
        let gate = self.opening.entry(id.clone()).or_default().clone();
        let _g = gate.lock().await;
        // Never answer a create from memory: a cached handle may describe a repository that
        // has been removed since. The bucket decides (AlreadyExists, or ours).
        self.repos.remove(id);

        let incarnation = uuid::Uuid::new_v4().simple().to_string();
        let manifest = Manifest {
            format_version: WAL_FORMAT_VERSION,
            repo: id.to_string(),
            object_format: format.as_str().to_string(),
            head_seq: 0,
            min_seq: 0,
            checkpoint: None,
            log_segments: vec![],
            packs: vec![],
            updated_at: Some(walgit_proto::time::now()),
            writer: crate::handle::instance_id(),
            revision: 1,
            settings: None,
            retired_packs: Vec::new(),
            incarnation: incarnation.clone(),
            layout: LAYOUT_INCARNATION,
            pending_create: pending,
            removed: false,
        };
        let prefixed = repo_store(&self.store, id, &manifest);
        let buf = bytes::Bytes::from(manifest.encode_to_vec());
        let created = match prefixed
            .put(
                keys::MANIFEST,
                PutBody::Bytes(buf.clone()),
                PutMode::Create.into(),
            )
            .await
        {
            Err(StoreError::PreconditionFailed { .. }) => {
                match get_message::<Manifest>(&prefixed, keys::MANIFEST).await {
                    // Our own create, landed with its response lost (a retried request then
                    // finds the object present): the incarnation says whose manifest it is.
                    Ok(Some((meta, m))) if m.incarnation == incarnation => {
                        tracing::warn!(repo = %id, "manifest create answered 412 but the manifest is ours");
                        Ok(meta)
                    }
                    // A create that never finished: not a repository. Take it over (CAS on
                    // the version we read: a create racing us wins or loses cleanly). Its
                    // objects live in its own incarnation's subtree, unreferenced from now on.
                    Ok(Some((meta, m))) if m.pending_create || m.removed => {
                        tracing::warn!(repo = %id, previous = %m.incarnation, removed = m.removed, "taking over an unfinished create or a removed repository");
                        prefixed
                            .put(
                                keys::MANIFEST,
                                PutBody::Bytes(buf),
                                PutMode::Update(meta.version).into(),
                            )
                            .await
                    }
                    _ => Err(StoreError::PreconditionFailed {
                        key: keys::MANIFEST.into(),
                        current: None,
                    }),
                }
            }
            other => other,
        };
        match created {
            Ok(meta) => {
                // Init local repo. Whatever is on disk at this path belongs to an earlier
                // repository (a removal that never got to the local copy): never reuse it.
                discard_local_dir(&id.local_dir(&self.cache_root))?;
                let local = LocalRepo::init(&self.cache_root, id, format)?;

                let state = RepoState {
                    manifest_version: Some(meta.version.as_str().to_string()),
                    revision: manifest.revision,
                    packs_revision: manifest.revision,
                    incarnation,
                    ..Default::default()
                };
                save_state(local.path(), &state)?;

                let handle = RepoHandle::new(
                    id.clone(),
                    local,
                    prefixed,
                    self.cfg.clone(),
                    manifest,
                    Some(meta.version),
                    state,
                    self.tasks.clone(),
                    self.blocks.clone(),
                );
                let handle = Arc::new(handle);
                handle.set_self_arc(handle.clone());

                // A pending repository is not a repository yet: only its creator holds the
                // handle; everyone else opens it from the bucket once it is sealed.
                if !pending {
                    self.repos.insert(id.clone(), handle.clone());
                }
                self.invalidate_listing();
                Ok(handle)
            }
            Err(StoreError::PreconditionFailed { .. }) => Err(WalError::AlreadyExists),
            Err(e) => Err(WalError::Store(e)),
        }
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
                    // Read, not HEAD: a tombstone (a removed repository) is present but absent.
                    // A manifest that does not decode is a damaged repository, still listed.
                    let root = Prefixed::new(store, id.store_prefix());
                    match walgit_store::ObjectStoreExt::get_bytes(&root, keys::MANIFEST).await {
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

/// Remove a local copy: renamed aside first (atomic), so a crash mid-removal never leaves a
/// half-deleted directory where a repository is expected; then deleted.
fn discard_local_dir(dir: &std::path::Path) -> Result<(), WalError> {
    if !dir.exists() {
        return Ok(());
    }
    let aside = dir.with_extension(format!("discarded-{}", uuid::Uuid::new_v4().simple()));
    std::fs::rename(dir, &aside)?;
    std::fs::remove_dir_all(&aside)?;
    Ok(())
}

/// `Manifest.layout`: objects under `i/<incarnation>/` (everything but the manifest).
pub const LAYOUT_INCARNATION: u32 = 1;
/// Where incarnation subtrees live under a repository prefix.
pub const INCARNATIONS_DIR: &str = "i/";

/// The store a repository's handle uses: the manifest at the repository prefix, everything
/// else in its incarnation's subtree (layout 1) or directly under the prefix (older ones).
pub fn repo_store(store: &DynStore, id: &RepoId, manifest: &Manifest) -> Prefixed {
    if manifest.layout == LAYOUT_INCARNATION && !manifest.incarnation.is_empty() {
        Prefixed::with_pinned(
            store.clone(),
            id.store_prefix(),
            &format!("{INCARNATIONS_DIR}{}/", manifest.incarnation),
            keys::MANIFEST,
        )
    } else {
        Prefixed::new(store.clone(), id.store_prefix())
    }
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

/// Remove from a local copy what no manifest state of this process can vouch for: packs the
/// manifest does not reference (nor lists for later local removal or remote serving), and
/// loose objects (walgit never keeps any). A publish that was killed or dropped after it
/// ingested its pack leaves exactly these; anything built on the cache must not see them as
/// "already there" while the bucket lacks them.
fn drop_unreferenced(local: &LocalRepo, manifest: &Manifest, state: &RepoState) {
    let keep: std::collections::HashSet<&str> = manifest
        .packs
        .iter()
        .map(|p| p.checksum.as_str())
        .chain(state.pending_pack_removals.iter().map(String::as_str))
        .chain(state.remote_served.iter().map(String::as_str))
        .collect();
    if let Ok(packs) = local.packs() {
        for p in packs {
            let hex = p.checksum.to_hex().to_string();
            if !keep.contains(hex.as_str()) {
                tracing::info!(pack = %hex, "removing a local pack the manifest does not reference");
                let _ = local.remove_pack(&p.checksum);
            }
        }
    }
    let objects = local.path().join("objects");
    if let Ok(entries) = std::fs::read_dir(&objects) {
        for e in entries.filter_map(Result::ok) {
            let name = e.file_name();
            let name = name.to_string_lossy();
            if name.len() == 2 && name.bytes().all(|b| b.is_ascii_hexdigit()) {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
}
