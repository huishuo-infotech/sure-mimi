//! Inverted Subscription Index (`SubscriptionHub`) for non-blocking binary WebSocket COV fanout.
//!
//! Supports:
//! - Direct per-tag subscriptions (`subscribe`)
//! - Pending/late-bound exact path subscriptions (`subscribe_pending_path`) that auto-bind
//!   the moment a dynamic memory or derived tag is created without reconnecting
//! - Glob/wildcard pattern subscriptions (`subscribe_pattern`, e.g. `"Virtual/*"`, `"Plant/Paint/*"`)
//!   that match both existing tags and any future dynamically registered tags
//! - Full all-tag subscriptions (`subscribe_all`)

use crate::binary_proto::{encode_delta_batch, encode_string_delta_batch, StringDeltaEntry};
use bytes::Bytes;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use suremimi_core_types::{CovEvent, TagId};
use tokio::sync::{broadcast, mpsc};

/// Default bounded replay ring capacity for `last_seq` resume across reconnects.
pub const DEFAULT_REPLAY_RING_CAPACITY: usize = 4096;

/// Payload stored inside a sequence-numbered replay ring entry.
#[derive(Clone, Debug)]
pub enum SequencedPayload {
    Scalar(CovEvent),
    String(StringDeltaEntry),
}

/// One monotonically sequence-numbered COV delta retained in the replay ring.
#[derive(Clone, Debug)]
pub struct SequencedEvent {
    pub seq: u64,
    pub tag_id: TagId,
    pub payload: SequencedPayload,
}

/// Replay result returned by [`SubscriptionHub::replay_since`].
#[derive(Clone, Debug)]
pub struct ReplayBatch {
    pub events: Vec<SequencedEvent>,
    pub current_seq: u64,
    pub gap: bool,
}

/// Encode a slice of chronological [`SequencedEvent`]s into ordered `FrameType=1` / `FrameType=2`
/// binary frames by batching contiguous runs of scalars and strings.
pub fn encode_replay_frames(events: &[SequencedEvent]) -> Vec<Bytes> {
    let mut frames = Vec::new();
    let mut scalar_buf: Vec<CovEvent> = Vec::new();
    let mut string_buf: Vec<StringDeltaEntry> = Vec::new();

    for ev in events {
        match &ev.payload {
            SequencedPayload::Scalar(c) => {
                if !string_buf.is_empty() {
                    frames.push(encode_string_delta_batch(&string_buf));
                    string_buf.clear();
                }
                scalar_buf.push(*c);
            }
            SequencedPayload::String(s) => {
                if !scalar_buf.is_empty() {
                    frames.push(encode_delta_batch(&scalar_buf));
                    scalar_buf.clear();
                }
                string_buf.push(s.clone());
            }
        }
    }

    if !scalar_buf.is_empty() {
        frames.push(encode_delta_batch(&scalar_buf));
    }
    if !string_buf.is_empty() {
        frames.push(encode_string_delta_batch(&string_buf));
    }

    frames
}

/// Unique monotonic identifier assigned to each connected WebSocket client.
pub type ClientId = u64;

/// Returns `true` if `path_or_pattern` contains glob wildcards (`*` or `?`).
#[inline]
pub fn is_wildcard_pattern(path_or_pattern: &str) -> bool {
    path_or_pattern.contains('*') || path_or_pattern.contains('?')
}

/// UTF-8 safe glob pattern matcher supporting `*` (0+ any characters, including `/`)
/// and `?` (any single Unicode scalar value).
pub fn wildcard_matches(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    // Fast-path for common prefix wildcards like `"Virtual/*"` or `"Plant/Paint/*"`.
    if let Some(prefix) = pattern.strip_suffix('*') {
        if !prefix.contains('*') && !prefix.contains('?') {
            return text.starts_with(prefix);
        }
    }

    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_ti = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_ti += 1;
            ti = match_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Summary returned by [`SubscriptionHub::publish_cov_batch`].
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct FanoutStats {
    pub matched_clients: usize,
    pub frames_sent: usize,
    pub frames_dropped: usize,
}

/// Snapshot metrics exposed via `/api/v1/metrics`.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct HubMetrics {
    pub active_clients: usize,
    pub subscribed_tags: usize,
    pub all_subscribers: usize,
    #[serde(default)]
    pub pending_subscriptions: usize,
    #[serde(default)]
    pub wildcard_subscriptions: usize,
    pub total_frames_sent: u64,
    pub total_frames_dropped: u64,
    #[serde(default)]
    pub total_lagged_frames: u64,
    #[serde(default)]
    pub current_seq: u64,
}

#[derive(Default)]
struct HubInner {
    /// Unified dispatch index (`TagId -> clients` from explicit + wildcard subscriptions).
    tag_to_clients: FxHashMap<TagId, FxHashSet<ClientId>>,
    /// Per-client explicit `TagId` subscriptions (direct or promoted from pending paths).
    client_explicit_tags: FxHashMap<ClientId, FxHashSet<TagId>>,
    /// Per-client `TagId`s dynamically matched by active wildcard patterns.
    client_wildcard_tags: FxHashMap<ClientId, FxHashSet<TagId>>,
    /// Pending exact paths not yet registered when the client subscribed (`path -> clients`).
    pending_paths: FxHashMap<String, FxHashSet<ClientId>>,
    /// Reverse index for cleanup (`client -> pending paths`).
    client_pending_paths: FxHashMap<ClientId, FxHashSet<String>>,
    /// Active glob wildcard patterns per client (`client -> patterns`).
    client_wildcards: FxHashMap<ClientId, FxHashSet<String>>,
    /// Tags already checked against the current `pending_paths` / `client_wildcards` set.
    /// Cleared whenever any new pending path or wildcard pattern is registered.
    checked_tags: FxHashSet<TagId>,
    /// Clients subscribed to ALL current and future tags.
    all_clients: FxHashSet<ClientId>,
    /// Connected client channels.
    clients: FxHashMap<ClientId, mpsc::Sender<Bytes>>,
}

impl HubInner {
    fn attach_explicit_tag(&mut self, client_id: ClientId, tag_id: TagId) {
        self.client_explicit_tags
            .entry(client_id)
            .or_default()
            .insert(tag_id);
        self.tag_to_clients
            .entry(tag_id)
            .or_default()
            .insert(client_id);
    }

    fn attach_wildcard_tag(&mut self, client_id: ClientId, tag_id: TagId) {
        self.client_wildcard_tags
            .entry(client_id)
            .or_default()
            .insert(tag_id);
        self.tag_to_clients
            .entry(tag_id)
            .or_default()
            .insert(client_id);
    }

    fn remove_from_tag_dispatch_if_unsubscribed(&mut self, client_id: ClientId, tag_id: TagId) {
        let still_explicit = self
            .client_explicit_tags
            .get(&client_id)
            .map(|s| s.contains(&tag_id))
            .unwrap_or(false);
        let still_wildcard = self
            .client_wildcard_tags
            .get(&client_id)
            .map(|s| s.contains(&tag_id))
            .unwrap_or(false);
        if !still_explicit && !still_wildcard {
            if let Some(set) = self.tag_to_clients.get_mut(&tag_id) {
                set.remove(&client_id);
                if set.is_empty() {
                    self.tag_to_clients.remove(&tag_id);
                }
            }
        }
    }

    /// Bind a newly registered (or lazily discovered) `(tag_id, path)` against all
    /// matching pending exact-path subscriptions and active wildcard patterns.
    fn bind_tag_path(&mut self, tag_id: TagId, path: &str) {
        if let Some(waiters) = self.pending_paths.remove(path) {
            for cid in waiters {
                if let Some(p_set) = self.client_pending_paths.get_mut(&cid) {
                    p_set.remove(path);
                    if p_set.is_empty() {
                        self.client_pending_paths.remove(&cid);
                    }
                }
                if self.clients.contains_key(&cid) {
                    self.attach_explicit_tag(cid, tag_id);
                }
            }
        }

        if !self.client_wildcards.is_empty() {
            let matching_clients: Vec<ClientId> = self
                .client_wildcards
                .iter()
                .filter_map(|(&cid, patterns)| {
                    if self.clients.contains_key(&cid)
                        && patterns.iter().any(|pat| wildcard_matches(pat, path))
                    {
                        Some(cid)
                    } else {
                        None
                    }
                })
                .collect();
            for cid in matching_clients {
                self.attach_wildcard_tag(cid, tag_id);
            }
        }

        if !self.pending_paths.is_empty() || !self.client_wildcards.is_empty() {
            self.checked_tags.insert(tag_id);
        } else {
            self.checked_tags.clear();
        }
    }
}

/// Inverted subscription index mapping `TagId -> FxHashSet<ClientId>`, pending late-bound paths,
/// wildcard patterns, `all_clients`, and `ClientId -> mpsc::Sender<Bytes>`.
///
/// Dispatch uses non-blocking `try_send` so a stalled or slow consumer can NEVER create
/// backpressure on the real-time `TagEngine` COV pipeline.
pub struct SubscriptionHub {
    inner: RwLock<HubInner>,
    next_client_id: AtomicU64,
    total_frames_sent: AtomicU64,
    total_frames_dropped: AtomicU64,
    total_lagged_frames: AtomicU64,
    seq: AtomicU64,
    replay_ring: RwLock<VecDeque<SequencedEvent>>,
    replay_capacity: usize,
    tag_reg_tx: broadcast::Sender<(TagId, String)>,
}

impl Default for SubscriptionHub {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriptionHub {
    pub fn new() -> Self {
        Self::with_replay_capacity(DEFAULT_REPLAY_RING_CAPACITY)
    }

    pub fn with_replay_capacity(replay_capacity: usize) -> Self {
        let (tag_reg_tx, _) = broadcast::channel(1024);
        Self {
            inner: RwLock::new(HubInner::default()),
            next_client_id: AtomicU64::new(1),
            total_frames_sent: AtomicU64::new(0),
            total_frames_dropped: AtomicU64::new(0),
            total_lagged_frames: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            replay_ring: RwLock::new(VecDeque::with_capacity(replay_capacity.min(4096))),
            replay_capacity,
            tag_reg_tx,
        }
    }

    /// Subscribe to live `(TagId, path)` registration notifications emitted via [`Self::notify_tag_registered`].
    pub fn subscribe_tag_registrations(&self) -> broadcast::Receiver<(TagId, String)> {
        self.tag_reg_tx.subscribe()
    }

    /// Return the latest monotonically increasing sequence number published through this hub.
    #[inline]
    pub fn current_seq(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Replay all retained events with `seq > last_seq`, optionally filtered by `filter_tag_ids`.
    ///
    /// Sets `gap = true` whenever the bounded replay ring has already evicted one or more events
    /// after `last_seq` (`oldest_seq > last_seq + 1`).
    pub fn replay_since(
        &self,
        last_seq: u64,
        filter_tag_ids: Option<&FxHashSet<TagId>>,
    ) -> ReplayBatch {
        let ring = self.replay_ring.read();
        let current_seq = self.seq.load(Ordering::Acquire);

        if last_seq >= current_seq {
            return ReplayBatch {
                events: Vec::new(),
                current_seq,
                gap: false,
            };
        }

        let Some(oldest) = ring.front() else {
            return ReplayBatch {
                events: Vec::new(),
                current_seq,
                gap: true,
            };
        };

        let gap = oldest.seq > last_seq.saturating_add(1);
        let events = ring
            .iter()
            .filter(|ev| ev.seq > last_seq)
            .filter(|ev| {
                filter_tag_ids
                    .map(|allowed| allowed.contains(&ev.tag_id))
                    .unwrap_or(true)
            })
            .cloned()
            .collect();

        ReplayBatch {
            events,
            current_seq,
            gap,
        }
    }

    /// Return `true` if `client_id` currently holds a `subscribe_all` subscription.
    pub fn is_subscribed_all(&self, client_id: ClientId) -> bool {
        self.inner.read().all_clients.contains(&client_id)
    }

    /// Return the combined set of resolved `TagId`s currently subscribed by `client_id`
    /// (both explicit and wildcard-matched).
    pub fn client_subscribed_tags(&self, client_id: ClientId) -> FxHashSet<TagId> {
        let inner = self.inner.read();
        let mut out = FxHashSet::default();
        if let Some(explicit) = inner.client_explicit_tags.get(&client_id) {
            out.extend(explicit.iter().copied());
        }
        if let Some(wild) = inner.client_wildcard_tags.get(&client_id) {
            out.extend(wild.iter().copied());
        }
        out
    }

    fn record_scalar_events(&self, events: &[CovEvent]) {
        let mut ring = self.replay_ring.write();
        for &ev in events {
            let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
            if self.replay_capacity > 0 {
                if ring.len() >= self.replay_capacity {
                    ring.pop_front();
                }
                ring.push_back(SequencedEvent {
                    seq,
                    tag_id: ev.tag_id,
                    payload: SequencedPayload::Scalar(ev),
                });
            }
        }
    }

    fn record_string_events(&self, entries: &[StringDeltaEntry]) {
        let mut ring = self.replay_ring.write();
        for entry in entries {
            let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
            if self.replay_capacity > 0 {
                if ring.len() >= self.replay_capacity {
                    ring.pop_front();
                }
                ring.push_back(SequencedEvent {
                    seq,
                    tag_id: entry.tag_id,
                    payload: SequencedPayload::String(entry.clone()),
                });
            }
        }
    }

    /// Register a new client channel and return `(ClientId, Receiver<Bytes>)`.
    pub fn register_client(&self, buffer_size: usize) -> (ClientId, mpsc::Receiver<Bytes>) {
        let client_id = self.next_client_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(buffer_size.max(1));
        let mut inner = self.inner.write();
        inner.clients.insert(client_id, tx);
        inner
            .client_explicit_tags
            .insert(client_id, FxHashSet::default());
        (client_id, rx)
    }

    /// Unregister a disconnected client and remove all of its inverted index entries.
    pub fn unregister_client(&self, client_id: ClientId) {
        let mut inner = self.inner.write();
        inner.clients.remove(&client_id);
        inner.all_clients.remove(&client_id);
        inner.client_wildcards.remove(&client_id);

        if let Some(pending) = inner.client_pending_paths.remove(&client_id) {
            for path in pending {
                if let Some(waiters) = inner.pending_paths.get_mut(&path) {
                    waiters.remove(&client_id);
                    if waiters.is_empty() {
                        inner.pending_paths.remove(&path);
                    }
                }
            }
        }

        let mut tags_to_clean = FxHashSet::default();
        if let Some(tags) = inner.client_explicit_tags.remove(&client_id) {
            tags_to_clean.extend(tags);
        }
        if let Some(tags) = inner.client_wildcard_tags.remove(&client_id) {
            tags_to_clean.extend(tags);
        }
        for tag_id in tags_to_clean {
            if let Some(set) = inner.tag_to_clients.get_mut(&tag_id) {
                set.remove(&client_id);
                if set.is_empty() {
                    inner.tag_to_clients.remove(&tag_id);
                }
            }
        }

        if inner.pending_paths.is_empty() && inner.client_wildcards.is_empty() {
            inner.checked_tags.clear();
        }
    }

    /// Subscribe `client_id` to a list of resolved `TagId`s.
    pub fn subscribe(&self, client_id: ClientId, tag_ids: &[TagId]) {
        if tag_ids.is_empty() {
            return;
        }
        let mut inner = self.inner.write();
        if !inner.clients.contains_key(&client_id) {
            return;
        }
        for &tag_id in tag_ids {
            inner.attach_explicit_tag(client_id, tag_id);
        }
    }

    /// Register a pending/late-bound exact path subscription for a tag that does not exist yet.
    ///
    /// As soon as a tag with this exact `path` is created (e.g. a dynamic memory or derived tag),
    /// `client_id` is automatically bound and starts receiving binary deltas without reconnecting.
    pub fn subscribe_pending_path(&self, client_id: ClientId, path: impl Into<String>) {
        let path = path.into();
        if path.is_empty() {
            return;
        }
        let mut inner = self.inner.write();
        if !inner.clients.contains_key(&client_id) {
            return;
        }
        inner
            .pending_paths
            .entry(path.clone())
            .or_default()
            .insert(client_id);
        inner
            .client_pending_paths
            .entry(client_id)
            .or_default()
            .insert(path);
        inner.checked_tags.clear();
    }

    /// Register a wildcard/glob pattern subscription (e.g. `"Virtual/*"`, `"Plant/Paint/*"`)
    /// along with any currently matching `TagId`s.
    ///
    /// Future tags matching `pattern` are bound automatically via [`Self::notify_tag_registered`]
    /// or lazily on first COV via [`Self::publish_cov_batch_with_resolver`].
    pub fn subscribe_pattern(
        &self,
        client_id: ClientId,
        pattern: impl Into<String>,
        initial_matched_tag_ids: &[TagId],
    ) {
        let pattern = pattern.into();
        if pattern.is_empty() {
            return;
        }
        let mut inner = self.inner.write();
        if !inner.clients.contains_key(&client_id) {
            return;
        }
        inner
            .client_wildcards
            .entry(client_id)
            .or_default()
            .insert(pattern);
        for &tag_id in initial_matched_tag_ids {
            inner.attach_wildcard_tag(client_id, tag_id);
        }
        inner.checked_tags.clear();
    }

    /// Notify the hub that `(tag_id, path)` has been registered (or re-enabled) in `TagEngine`.
    ///
    /// Immediately promotes any pending exact-path subscriptions and matches active wildcard
    /// patterns before the tag's initial value write emits its first COV event.
    pub fn notify_tag_registered(&self, tag_id: TagId, path: &str) {
        let _ = self.tag_reg_tx.send((tag_id, path.to_string()));
        {
            let inner = self.inner.read();
            if inner.pending_paths.is_empty() && inner.client_wildcards.is_empty() {
                return;
            }
        }
        let mut inner = self.inner.write();
        inner.bind_tag_path(tag_id, path);
    }

    /// Subscribe `client_id` to ALL current and future tags (including dynamically created memory/derived tags).
    pub fn subscribe_all(&self, client_id: ClientId) {
        let mut inner = self.inner.write();
        if inner.clients.contains_key(&client_id) {
            inner.all_clients.insert(client_id);
        }
    }

    /// Remove `client_id` from the all-tag wildcard subscription set.
    pub fn unsubscribe_all(&self, client_id: ClientId) {
        let mut inner = self.inner.write();
        inner.all_clients.remove(&client_id);
    }

    /// Unsubscribe `client_id` from a list of `TagId`s.
    pub fn unsubscribe(&self, client_id: ClientId, tag_ids: &[TagId]) {
        if tag_ids.is_empty() {
            return;
        }
        let mut inner = self.inner.write();
        for &tag_id in tag_ids {
            if let Some(tag_set) = inner.client_explicit_tags.get_mut(&client_id) {
                tag_set.remove(&tag_id);
            }
            if let Some(tag_set) = inner.client_wildcard_tags.get_mut(&client_id) {
                tag_set.remove(&tag_id);
            }
            inner.remove_from_tag_dispatch_if_unsubscribed(client_id, tag_id);
        }
    }

    /// Unsubscribe `client_id` from a list of exact paths, pending paths, or wildcard patterns.
    ///
    /// Returns the resolved `TagId`s that were unsubscribed. Never invokes `lookup` or `resolve`
    /// while holding the hub lock.
    pub fn unsubscribe_paths<FLookup, FResolve>(
        &self,
        client_id: ClientId,
        paths: &[String],
        lookup: FLookup,
        resolve: FResolve,
    ) -> Vec<TagId>
    where
        FLookup: Fn(&str) -> Option<TagId>,
        FResolve: Fn(TagId) -> Option<String>,
    {
        if paths.is_empty() {
            return Vec::new();
        }

        let mut exact_paths = Vec::new();
        let mut exact_ids = Vec::new();
        let mut wildcard_patterns = Vec::new();

        for raw in paths {
            let p = raw.trim();
            if p.is_empty() {
                continue;
            }
            if is_wildcard_pattern(p) {
                wildcard_patterns.push(p.to_string());
            } else {
                exact_paths.push(p.to_string());
                if let Some(id) = lookup(p) {
                    exact_ids.push(id);
                }
            }
        }

        let mut removed_ids = Vec::new();
        let mut wc_recheck: Option<(Vec<String>, Vec<TagId>)> = None;

        {
            let mut inner = self.inner.write();

            for path in &exact_paths {
                if let Some(waiters) = inner.pending_paths.get_mut(path) {
                    waiters.remove(&client_id);
                    if waiters.is_empty() {
                        inner.pending_paths.remove(path);
                    }
                }
                if let Some(p_set) = inner.client_pending_paths.get_mut(&client_id) {
                    p_set.remove(path);
                    if p_set.is_empty() {
                        inner.client_pending_paths.remove(&client_id);
                    }
                }
            }

            for &tid in &exact_ids {
                let was_explicit = inner
                    .client_explicit_tags
                    .get_mut(&client_id)
                    .map(|s| s.remove(&tid))
                    .unwrap_or(false);
                if was_explicit {
                    inner.remove_from_tag_dispatch_if_unsubscribed(client_id, tid);
                    removed_ids.push(tid);
                }
            }

            if !wildcard_patterns.is_empty() {
                if let Some(wc_set) = inner.client_wildcards.get_mut(&client_id) {
                    for pat in &wildcard_patterns {
                        wc_set.remove(pat);
                    }
                    if wc_set.is_empty() {
                        inner.client_wildcards.remove(&client_id);
                    }
                }

                let remaining_patterns: Vec<String> = inner
                    .client_wildcards
                    .get(&client_id)
                    .map(|s| s.iter().cloned().collect())
                    .unwrap_or_default();
                let current_wc_tags: Vec<TagId> = inner
                    .client_wildcard_tags
                    .get(&client_id)
                    .map(|s| s.iter().copied().collect())
                    .unwrap_or_default();

                if !current_wc_tags.is_empty() {
                    wc_recheck = Some((remaining_patterns, current_wc_tags));
                }
            }
        }

        if let Some((remaining_patterns, current_wc_tags)) = wc_recheck {
            let mut stale_wc_tags = Vec::new();
            for tid in current_wc_tags {
                let keep = if remaining_patterns.is_empty() {
                    false
                } else if let Some(path) = resolve(tid) {
                    remaining_patterns
                        .iter()
                        .any(|pat| wildcard_matches(pat, &path))
                } else {
                    false
                };
                if !keep {
                    stale_wc_tags.push(tid);
                }
            }

            if !stale_wc_tags.is_empty() {
                let mut inner = self.inner.write();
                for tid in stale_wc_tags {
                    if let Some(wc_tags) = inner.client_wildcard_tags.get_mut(&client_id) {
                        wc_tags.remove(&tid);
                        if wc_tags.is_empty() {
                            inner.client_wildcard_tags.remove(&client_id);
                        }
                    }
                    inner.remove_from_tag_dispatch_if_unsubscribed(client_id, tid);
                    if !removed_ids.contains(&tid) {
                        removed_ids.push(tid);
                    }
                }
            }
        }

        removed_ids
    }

    /// Group a COV batch by subscribed client, encode one coalesced binary delta frame per
    /// affected client, and dispatch non-blockingly via `try_send`.
    pub fn publish_cov_batch(&self, events: &[CovEvent]) -> FanoutStats {
        self.publish_cov_batch_with_resolver(events, |_| None)
    }

    /// Same as [`Self::publish_cov_batch`], plus automatic lock-safe late-binding for any
    /// pending exact-path or wildcard pattern subscriptions when an unseen `TagId` emits COV.
    ///
    /// On the steady-state hot path (once tags are checked or when no dynamic subscriptions exist),
    /// this never acquires the write lock and never calls `resolve`.
    pub fn publish_cov_batch_with_resolver<FResolve>(
        &self,
        events: &[CovEvent],
        resolve: FResolve,
    ) -> FanoutStats
    where
        FResolve: Fn(TagId) -> Option<String>,
    {
        if events.is_empty() {
            return FanoutStats::default();
        }

        // Always record into the bounded sequence replay ring even if no live clients are attached.
        self.record_scalar_events(events);

        // Phase 1: check if any unseen TagIds need lazy dynamic binding against pending/wildcard subs
        let unchecked: Vec<TagId> = {
            let inner = self.inner.read();
            if inner.pending_paths.is_empty() && inner.client_wildcards.is_empty() {
                Vec::new()
            } else {
                let mut missing = Vec::new();
                let mut seen_local = FxHashSet::default();
                for ev in events {
                    if !inner.checked_tags.contains(&ev.tag_id) && seen_local.insert(ev.tag_id) {
                        missing.push(ev.tag_id);
                    }
                }
                missing
            }
        };

        if !unchecked.is_empty() {
            // Resolve tag paths strictly OUTSIDE the hub lock to avoid lock inversion.
            let resolved: Vec<(TagId, Option<String>)> = unchecked
                .into_iter()
                .map(|id| (id, resolve(id)))
                .collect();
            let mut inner = self.inner.write();
            for (tag_id, maybe_path) in resolved {
                if let Some(path) = maybe_path {
                    inner.bind_tag_path(tag_id, &path);
                } else if !inner.pending_paths.is_empty() || !inner.client_wildcards.is_empty() {
                    inner.checked_tags.insert(tag_id);
                }
            }
        }

        // Phase 2: normal O(1) inverted-index read-locked fanout
        let (all_senders, grouped): (Vec<mpsc::Sender<Bytes>>, Vec<(mpsc::Sender<Bytes>, Vec<CovEvent>)>) = {
            let inner = self.inner.read();
            if inner.tag_to_clients.is_empty() && inner.all_clients.is_empty() {
                return FanoutStats::default();
            }

            let all_senders: Vec<mpsc::Sender<Bytes>> = inner
                .all_clients
                .iter()
                .filter_map(|cid| inner.clients.get(cid).cloned())
                .collect();

            let mut per_client: FxHashMap<ClientId, Vec<CovEvent>> = FxHashMap::default();
            if !inner.tag_to_clients.is_empty() {
                for &ev in events {
                    if let Some(subscribers) = inner.tag_to_clients.get(&ev.tag_id) {
                        for &cid in subscribers {
                            if inner.all_clients.contains(&cid) {
                                continue; // already receives full batch via all_senders
                            }
                            per_client.entry(cid).or_default().push(ev);
                        }
                    }
                }
            }

            let grouped = per_client
                .into_iter()
                .filter_map(|(cid, evs)| inner.clients.get(&cid).cloned().map(|tx| (tx, evs)))
                .collect();

            (all_senders, grouped)
        };

        let mut stats = FanoutStats {
            matched_clients: all_senders.len() + grouped.len(),
            frames_sent: 0,
            frames_dropped: 0,
        };

        let mut lagged_drops = 0usize;

        if !all_senders.is_empty() {
            let full_frame = encode_delta_batch(events);
            for tx in all_senders {
                match tx.try_send(full_frame.clone()) {
                    Ok(()) => stats.frames_sent += 1,
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        stats.frames_dropped += 1;
                        lagged_drops += 1;
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        stats.frames_dropped += 1;
                    }
                }
            }
        }

        for (tx, client_events) in grouped {
            let frame = encode_delta_batch(&client_events);
            match tx.try_send(frame) {
                Ok(()) => stats.frames_sent += 1,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    stats.frames_dropped += 1;
                    lagged_drops += 1;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    stats.frames_dropped += 1;
                }
            }
        }

        if stats.frames_sent > 0 {
            self.total_frames_sent
                .fetch_add(stats.frames_sent as u64, Ordering::Relaxed);
        }
        if stats.frames_dropped > 0 {
            self.total_frames_dropped
                .fetch_add(stats.frames_dropped as u64, Ordering::Relaxed);
        }
        if lagged_drops > 0 {
            self.total_lagged_frames
                .fetch_add(lagged_drops as u64, Ordering::Relaxed);
        }

        stats
    }

    /// Group a batch of [`StringDeltaEntry`] deltas by subscribed client, encode one coalesced
    /// `FrameType = 2` binary delta frame per affected client, and dispatch non-blockingly.
    pub fn publish_string_batch(&self, entries: &[StringDeltaEntry]) -> FanoutStats {
        self.publish_string_batch_with_resolver(entries, |_| None)
    }

    /// Same as [`Self::publish_string_batch`], plus automatic lock-safe late-binding for any
    /// pending exact-path or wildcard pattern subscriptions when an unseen `TagId` emits string COV.
    pub fn publish_string_batch_with_resolver<FResolve>(
        &self,
        entries: &[StringDeltaEntry],
        resolve: FResolve,
    ) -> FanoutStats
    where
        FResolve: Fn(TagId) -> Option<String>,
    {
        if entries.is_empty() {
            return FanoutStats::default();
        }

        // Always record into the bounded sequence replay ring even if no live clients are attached.
        self.record_string_events(entries);

        // Phase 1: check if any unseen TagIds need lazy dynamic binding against pending/wildcard subs
        let unchecked: Vec<TagId> = {
            let inner = self.inner.read();
            if inner.pending_paths.is_empty() && inner.client_wildcards.is_empty() {
                Vec::new()
            } else {
                let mut missing = Vec::new();
                let mut seen_local = FxHashSet::default();
                for entry in entries {
                    if !inner.checked_tags.contains(&entry.tag_id)
                        && seen_local.insert(entry.tag_id)
                    {
                        missing.push(entry.tag_id);
                    }
                }
                missing
            }
        };

        if !unchecked.is_empty() {
            let resolved: Vec<(TagId, Option<String>)> = unchecked
                .into_iter()
                .map(|id| (id, resolve(id)))
                .collect();
            let mut inner = self.inner.write();
            for (tag_id, maybe_path) in resolved {
                if let Some(path) = maybe_path {
                    inner.bind_tag_path(tag_id, &path);
                } else if !inner.pending_paths.is_empty() || !inner.client_wildcards.is_empty() {
                    inner.checked_tags.insert(tag_id);
                }
            }
        }

        // Phase 2: O(1) inverted-index read-locked fanout for FrameType=2 string deltas
        let (all_senders, grouped): (
            Vec<mpsc::Sender<Bytes>>,
            Vec<(mpsc::Sender<Bytes>, Vec<StringDeltaEntry>)>,
        ) = {
            let inner = self.inner.read();
            if inner.tag_to_clients.is_empty() && inner.all_clients.is_empty() {
                return FanoutStats::default();
            }

            let all_senders: Vec<mpsc::Sender<Bytes>> = inner
                .all_clients
                .iter()
                .filter_map(|cid| inner.clients.get(cid).cloned())
                .collect();

            let mut per_client: FxHashMap<ClientId, Vec<StringDeltaEntry>> = FxHashMap::default();
            if !inner.tag_to_clients.is_empty() {
                for entry in entries {
                    if let Some(subscribers) = inner.tag_to_clients.get(&entry.tag_id) {
                        for &cid in subscribers {
                            if inner.all_clients.contains(&cid) {
                                continue;
                            }
                            per_client.entry(cid).or_default().push(entry.clone());
                        }
                    }
                }
            }

            let grouped = per_client
                .into_iter()
                .filter_map(|(cid, evs)| inner.clients.get(&cid).cloned().map(|tx| (tx, evs)))
                .collect();

            (all_senders, grouped)
        };

        let mut stats = FanoutStats {
            matched_clients: all_senders.len() + grouped.len(),
            frames_sent: 0,
            frames_dropped: 0,
        };

        let mut lagged_drops = 0usize;

        if !all_senders.is_empty() {
            let full_frame = encode_string_delta_batch(entries);
            for tx in all_senders {
                match tx.try_send(full_frame.clone()) {
                    Ok(()) => stats.frames_sent += 1,
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        stats.frames_dropped += 1;
                        lagged_drops += 1;
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        stats.frames_dropped += 1;
                    }
                }
            }
        }

        for (tx, client_entries) in grouped {
            let frame = encode_string_delta_batch(&client_entries);
            match tx.try_send(frame) {
                Ok(()) => stats.frames_sent += 1,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    stats.frames_dropped += 1;
                    lagged_drops += 1;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    stats.frames_dropped += 1;
                }
            }
        }

        if stats.frames_sent > 0 {
            self.total_frames_sent
                .fetch_add(stats.frames_sent as u64, Ordering::Relaxed);
        }
        if stats.frames_dropped > 0 {
            self.total_frames_dropped
                .fetch_add(stats.frames_dropped as u64, Ordering::Relaxed);
        }
        if lagged_drops > 0 {
            self.total_lagged_frames
                .fetch_add(lagged_drops as u64, Ordering::Relaxed);
        }

        stats
    }

    /// Snapshot current hub telemetry.
    pub fn metrics(&self) -> HubMetrics {
        let inner = self.inner.read();
        let wildcard_subscriptions: usize =
            inner.client_wildcards.values().map(FxHashSet::len).sum();
        let pending_subscriptions: usize =
            inner.client_pending_paths.values().map(FxHashSet::len).sum();
        HubMetrics {
            active_clients: inner.clients.len(),
            subscribed_tags: inner.tag_to_clients.len(),
            all_subscribers: inner.all_clients.len(),
            pending_subscriptions,
            wildcard_subscriptions,
            total_frames_sent: self.total_frames_sent.load(Ordering::Relaxed),
            total_frames_dropped: self.total_frames_dropped.load(Ordering::Relaxed),
            total_lagged_frames: self.total_lagged_frames.load(Ordering::Relaxed),
            current_seq: self.current_seq(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binary_proto::decode_delta_batch;
    use suremimi_core_types::{DataType, Quality};

    fn make_cov(tag_id: u32, val: f64) -> CovEvent {
        CovEvent {
            value_bits: val.to_bits(),
            timestamp_ns: 1_000_000 + i64::from(tag_id),
            tag_id: TagId::new(tag_id),
            quality: Quality::GOOD,
            data_type: DataType::F64,
            _reserved: 0,
        }
    }

    #[test]
    fn wildcard_glob_matching_handles_prefixes_infixes_and_utf8() {
        assert!(is_wildcard_pattern("Virtual/*"));
        assert!(is_wildcard_pattern("Plant/Paint/Oven/Zone?/ActTemp"));
        assert!(!is_wildcard_pattern("Plant/Paint/Oven/Zone1/ActTemp"));

        assert!(wildcard_matches("Virtual/*", "Virtual/Mem/Kpi"));
        assert!(wildcard_matches("Virtual/*", "Virtual/Derived/TempRounded"));
        assert!(!wildcard_matches("Virtual/*", "Plant/Paint/Oven/Zone1/ActTemp"));
        assert!(wildcard_matches("Plant/Paint/*", "Plant/Paint/Oven/Zone1/ActTemp"));
        assert!(wildcard_matches("Plant/*/Oven/*/ActTemp", "Plant/Paint/Oven/Zone1/ActTemp"));
        assert!(wildcard_matches("Plant/Paint/Oven/Zone?/ActTemp", "Plant/Paint/Oven/Zone1/ActTemp"));
        assert!(!wildcard_matches("Plant/Paint/Oven/Zone?/ActTemp", "Plant/Paint/Oven/Zone10/ActTemp"));
        assert!(wildcard_matches("*", "任意/路径/温度"));
        assert!(wildcard_matches("涂装/*", "涂装/烘房1区/温度"));
    }

    #[test]
    fn inverted_fanout_and_subscribe_all_work_without_blocking() {
        let hub = SubscriptionHub::new();

        let (cid_a, mut rx_a) = hub.register_client(8);
        let (cid_b, mut rx_b) = hub.register_client(8);
        let (cid_all, mut rx_all) = hub.register_client(8);
        let (cid_c, _rx_c) = hub.register_client(1);

        let tags_a: Vec<TagId> = (0..25).map(TagId::new).collect();
        let tags_b: Vec<TagId> = (75..100).map(TagId::new).collect();
        hub.subscribe(cid_a, &tags_a);
        hub.subscribe(cid_b, &tags_b);
        hub.subscribe(cid_c, &[TagId::new(0)]);
        hub.subscribe_all(cid_all);
        // Overlapping explicit subscribe + subscribe_all should NOT duplicate frames
        hub.subscribe(cid_all, &[TagId::new(0)]);

        let batch: Vec<CovEvent> = (0..100u32)
            .map(|id| make_cov(id, f64::from(id) * 1.5))
            .collect();

        let st1 = hub.publish_cov_batch(&batch);
        assert_eq!(st1.matched_clients, 4);
        assert_eq!(st1.frames_sent, 4);
        assert_eq!(st1.frames_dropped, 0);

        let decoded_a = decode_delta_batch(&rx_a.try_recv().unwrap()).unwrap();
        assert_eq!(decoded_a.len(), 25);

        let decoded_b = decode_delta_batch(&rx_b.try_recv().unwrap()).unwrap();
        assert_eq!(decoded_b.len(), 25);

        let decoded_all = decode_delta_batch(&rx_all.try_recv().unwrap()).unwrap();
        assert_eq!(decoded_all.len(), 100);
        assert!(rx_all.try_recv().is_err(), "no duplicate frame for subscribe_all client");

        // Second publish: slow client C drops non-blockingly
        let st2 = hub.publish_cov_batch(&batch);
        assert_eq!(st2.matched_clients, 4);
        assert_eq!(st2.frames_sent, 3);
        assert_eq!(st2.frames_dropped, 1);

        hub.unregister_client(cid_a);
        hub.unregister_client(cid_b);
        hub.unregister_client(cid_c);
        hub.unregister_client(cid_all);
        assert_eq!(hub.metrics().active_clients, 0);
        assert_eq!(hub.metrics().subscribed_tags, 0);
        assert_eq!(hub.metrics().all_subscribers, 0);
    }

    #[test]
    fn late_bound_pending_paths_and_wildcards_auto_bind_without_reconnect() {
        let hub = SubscriptionHub::new();

        let (cid_exact, mut rx_exact) = hub.register_client(16);
        let (cid_wc, mut rx_wc) = hub.register_client(16);

        // Subscribe BEFORE the memory and derived tags exist
        hub.subscribe_pending_path(cid_exact, "Virtual/Mem/Kpi");
        hub.subscribe_pending_path(cid_exact, "Virtual/Derived/TempRounded");
        hub.subscribe_pattern(cid_wc, "Virtual/*", &[]);

        assert_eq!(hub.metrics().pending_subscriptions, 2);
        assert_eq!(hub.metrics().wildcard_subscriptions, 1);

        // 1. Memory tag created and notified explicitly
        hub.notify_tag_registered(TagId::new(10), "Virtual/Mem/Kpi");
        assert_eq!(hub.metrics().pending_subscriptions, 1);

        let st1 = hub.publish_cov_batch(&[make_cov(10, 42.5)]);
        assert_eq!(st1.matched_clients, 2);
        assert_eq!(decode_delta_batch(&rx_exact.try_recv().unwrap()).unwrap()[0].tag_id.raw(), 10);
        assert_eq!(decode_delta_batch(&rx_wc.try_recv().unwrap()).unwrap()[0].tag_id.raw(), 10);

        // 2. Derived tag emits COV without explicit notify -> lazily bound via resolver!
        let st2 = hub.publish_cov_batch_with_resolver(&[make_cov(11, 188.46)], |id| match id.raw() {
            10 => Some("Virtual/Mem/Kpi".to_string()),
            11 => Some("Virtual/Derived/TempRounded".to_string()),
            _ => None,
        });
        assert_eq!(st2.matched_clients, 2);
        assert_eq!(hub.metrics().pending_subscriptions, 0);
        assert_eq!(decode_delta_batch(&rx_exact.try_recv().unwrap()).unwrap()[0].tag_id.raw(), 11);
        assert_eq!(decode_delta_batch(&rx_wc.try_recv().unwrap()).unwrap()[0].tag_id.raw(), 11);

        // 3. Unsubscribe wildcard pattern cleans up wildcard tags cleanly
        let removed = hub.unsubscribe_paths(
            cid_wc,
            &["Virtual/*".to_string()],
            |_| None,
            |id| match id.raw() {
                10 => Some("Virtual/Mem/Kpi".to_string()),
                11 => Some("Virtual/Derived/TempRounded".to_string()),
                _ => None,
            },
        );
        assert_eq!(removed.len(), 2);
        assert_eq!(hub.metrics().wildcard_subscriptions, 0);

        let st3 = hub.publish_cov_batch(&[make_cov(10, 50.0)]);
        assert_eq!(st3.matched_clients, 1); // only cid_exact remains
        assert!(rx_exact.try_recv().is_ok());
        assert!(rx_wc.try_recv().is_err());

        hub.unregister_client(cid_exact);
        hub.unregister_client(cid_wc);
        assert_eq!(hub.metrics().active_clients, 0);
        assert_eq!(hub.metrics().subscribed_tags, 0);
    }

    #[test]
    fn slow_subscriber_lag_recovers_gracefully_and_tracks_metrics() {
        let hub = SubscriptionHub::new();

        let (slow_id, mut slow_rx) = hub.register_client(2);
        let (fast_id, mut fast_rx) = hub.register_client(64);
        hub.subscribe(slow_id, &[TagId::new(1)]);
        hub.subscribe(fast_id, &[TagId::new(1)]);

        // Publish 20 bursts while slow subscriber does not drain -> 2 buffered, 18 lagged drops
        for i in 0..20 {
            let st = hub.publish_cov_batch(&[make_cov(1, i as f64)]);
            assert_eq!(st.matched_clients, 2);
        }

        let m = hub.metrics();
        assert_eq!(m.total_frames_dropped, 18);
        assert_eq!(m.total_lagged_frames, 18);
        assert_eq!(m.active_clients, 2, "slow client must NOT be disconnected on lag");

        // Fast client received every single burst without interruption
        let mut fast_count = 0usize;
        while fast_rx.try_recv().is_ok() {
            fast_count += 1;
        }
        assert_eq!(fast_count, 20);

        // Slow client drains its 2 buffered frames, then receives new live updates cleanly
        assert!(slow_rx.try_recv().is_ok());
        assert!(slow_rx.try_recv().is_ok());
        assert!(slow_rx.try_recv().is_err());

        let st_recover = hub.publish_cov_batch(&[make_cov(1, 999.5)]);
        assert_eq!(st_recover.frames_sent, 2);
        assert_eq!(st_recover.frames_dropped, 0);

        let recovered_frame = slow_rx.try_recv().expect("slow client should recover and receive new deltas");
        let deltas = decode_delta_batch(&recovered_frame).unwrap();
        assert_eq!(
            suremimi_core_types::TagValue::from_scalar_bits(deltas[0].data_type, deltas[0].value_bits),
            suremimi_core_types::TagValue::F64(999.5)
        );
    }

    #[test]
    fn string_batch_fanout_and_replay_ring_resume_and_gap_detection() {
        use crate::binary_proto::{
            decode_string_delta_batch, FRAME_TYPE_TAG_DELTA_BATCH,
            FRAME_TYPE_TAG_STRING_DELTA_BATCH,
        };
        use std::sync::Arc;

        let hub = SubscriptionHub::with_replay_capacity(4);
        assert_eq!(hub.current_seq(), 0);

        let (cid_str, mut rx_str) = hub.register_client(8);
        let (cid_all, mut rx_all) = hub.register_client(8);
        hub.subscribe_pending_path(cid_str, "Virtual/Mode/Label");
        hub.subscribe_all(cid_all);

        // 1. Publish scalar (seq 1) and string (seq 2)
        hub.publish_cov_batch(&[make_cov(1, 12.5)]);
        let s1 = StringDeltaEntry {
            tag_id: TagId::new(2),
            value: Arc::from("RUNNING"),
            quality: Quality::GOOD,
            timestamp_ns: 2_000_000,
        };
        let st = hub.publish_string_batch_with_resolver(&[s1.clone()], |id| match id.raw() {
            2 => Some("Virtual/Mode/Label".to_string()),
            _ => None,
        });
        assert_eq!(st.matched_clients, 2);
        assert_eq!(st.frames_sent, 2);
        assert_eq!(hub.current_seq(), 2);

        // cid_str only gets FrameType=2 for tag 2
        let f_str = rx_str.try_recv().unwrap();
        assert_eq!(f_str[3], FRAME_TYPE_TAG_STRING_DELTA_BATCH);
        let dec_str = decode_string_delta_batch(&f_str).unwrap();
        assert_eq!(dec_str, vec![s1]);

        // cid_all gets FrameType=1 then FrameType=2
        let f_all_1 = rx_all.try_recv().unwrap();
        assert_eq!(f_all_1[3], FRAME_TYPE_TAG_DELTA_BATCH);
        let f_all_2 = rx_all.try_recv().unwrap();
        assert_eq!(f_all_2[3], FRAME_TYPE_TAG_STRING_DELTA_BATCH);

        // 2. Replay since seq 0 (no gap) with and without filter
        let full = hub.replay_since(0, None);
        assert!(!full.gap);
        assert_eq!(full.current_seq, 2);
        assert_eq!(full.events.len(), 2);
        let frames = encode_replay_frames(&full.events);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0][3], FRAME_TYPE_TAG_DELTA_BATCH);
        assert_eq!(frames[1][3], FRAME_TYPE_TAG_STRING_DELTA_BATCH);

        let mut filter = FxHashSet::default();
        filter.insert(TagId::new(2));
        let filtered = hub.replay_since(0, Some(&filter));
        assert!(!filtered.gap);
        assert_eq!(filtered.events.len(), 1);
        assert_eq!(filtered.events[0].tag_id, TagId::new(2));

        // 3. Overflow capacity=4 by publishing 4 more events (seq 3, 4, 5, 6 -> ring retains 3..=6)
        for i in 3..=6u32 {
            hub.publish_cov_batch(&[make_cov(1, f64::from(i))]);
        }
        assert_eq!(hub.current_seq(), 6);

        // Requesting since seq 1 -> oldest is 3 (> 2), so gap=true!
        let gapped = hub.replay_since(1, None);
        assert!(gapped.gap);
        assert_eq!(gapped.current_seq, 6);
        assert_eq!(gapped.events.len(), 4);
        assert_eq!(gapped.events[0].seq, 3);
        assert_eq!(gapped.events[3].seq, 6);

        // Exact boundary: requesting since seq 2 -> wants 3..=6, oldest is 3 -> gap=false!
        let exact = hub.replay_since(2, None);
        assert!(!exact.gap);
        assert_eq!(exact.events.len(), 4);

        // Caught up: requesting since seq 6 -> empty, gap=false
        let caught_up = hub.replay_since(6, None);
        assert!(!caught_up.gap);
        assert!(caught_up.events.is_empty());
    }
}
