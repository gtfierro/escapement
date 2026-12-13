//! Resolve a stream name at a particular epoch without copying the catalog.
//! Each name points to its newest ID. Only a reused name needs a walk
//! through earlier lifetimes. An ID never changes its kind or name.
//! The store publishes the whole activation under one write lock before
//! announcing its epoch. Snapshot handles share the index and fix the
//! epoch used for lookups.

use crate::series::types::{Epoch, NewStream, StreamId, StreamInfo, StreamKind};
use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard};

/// A live or epoch-specific view of the shared stream catalog.
#[derive(Debug, Default)]
pub struct Streams {
    index: Arc<RwLock<Index>>,
    epoch: Option<Epoch>,
}

#[derive(Debug)]
struct Entry {
    name: Arc<str>,
    kind: StreamKind,
    since: Epoch,
    until: Option<Epoch>,
    previous: Option<StreamId>,
}

impl Entry {
    fn visible(&self, epoch: Option<Epoch>) -> bool {
        match epoch {
            None => self.until.is_none(),
            Some(q) => self.since <= q && self.until.is_none_or(|end| q < end),
        }
    }
}

#[derive(Debug, Default)]
struct Index {
    by_name: HashMap<Arc<str>, StreamId>,
    by_id: HashMap<StreamId, Entry>,
    /// One past the highest id.
    next: u32,
}

impl Streams {
    /// The streams in `streams`.
    pub fn new(streams: impl IntoIterator<Item = StreamInfo>) -> Self {
        Self::from_lifetimes(streams.into_iter().map(|s| (s, 0, None)), 0)
    }

    /// Load oldest first. The persisted allocator survives reclamation
    /// of the highest numbered stream.
    pub(crate) fn from_lifetimes(
        rows: impl IntoIterator<Item = (StreamInfo, Epoch, Option<Epoch>)>,
        next: u32,
    ) -> Self {
        let mut index = Index {
            next,
            ..Index::default()
        };
        for (s, since, until) in rows {
            index.insert(&s, since, until);
        }
        Self {
            index: Arc::new(RwLock::new(index)),
            epoch: None,
        }
    }

    /// Resolve names as of a retained epoch. The caller holds its lease.
    pub fn at(&self, epoch: Epoch) -> Arc<Self> {
        Arc::new(Self {
            index: Arc::clone(&self.index),
            epoch: Some(epoch),
        })
    }

    /// Add streams for a backend with a timeless name catalog.
    pub fn add(&self, streams: &[NewStream]) {
        self.publish(0, streams, &[]);
    }

    /// Install committed lifetimes. A concurrent first load may already
    /// have seen the commit, so applying the same delta twice is harmless.
    pub fn publish(&self, epoch: Epoch, streams: &[NewStream], ended: &[StreamId]) {
        if streams.is_empty() && ended.is_empty() {
            return;
        }
        let mut index = self.index.write().unwrap_or_else(|e| e.into_inner());
        for id in ended {
            if let Some(entry) = index.by_id.get_mut(id) {
                entry.until = Some(epoch);
            }
        }
        for s in streams {
            if !index.by_id.contains_key(&s.id) {
                index.insert(s, epoch, None);
            }
        }
    }

    /// Forget expired IDs after their rows have been reclaimed. The
    /// allocator and any newer use of the same name survive.
    pub(crate) fn forget(&self, expired: &[StreamId]) {
        let mut index = self.index.write().unwrap_or_else(|e| e.into_inner());
        for id in expired {
            let Some(entry) = index.by_id.remove(id) else {
                continue;
            };
            let mut newer = index.by_name[&entry.name];
            if newer == *id {
                if let Some(previous) = entry.previous {
                    index.by_name.insert(entry.name, previous);
                } else {
                    index.by_name.remove(&entry.name);
                }
            } else {
                while let Some(parent) = index.by_id.get_mut(&newer) {
                    if parent.previous == Some(*id) {
                        parent.previous = entry.previous;
                        break;
                    }
                    let Some(previous) = parent.previous else {
                        break;
                    };
                    newer = previous;
                }
            }
        }
    }

    /// The id of the stream named `name`.
    pub fn id(&self, name: &str) -> Option<StreamId> {
        self.get(name).map(|(id, _)| id)
    }

    /// The id and kind of the stream named `name`.
    pub fn get(&self, name: &str) -> Option<(StreamId, StreamKind)> {
        let index = self.read();
        let mut id = *index.by_name.get(name)?;
        loop {
            let entry = &index.by_id[&id];
            if entry.visible(self.epoch) {
                return Some((id, entry.kind));
            }
            // In a gap between two lifetimes, no earlier ID can match.
            if self.epoch.is_none_or(|q| q >= entry.since) {
                return None;
            }
            id = entry.previous?;
        }
    }

    /// The kind of stream `id`.
    pub fn kind(&self, id: StreamId) -> Option<StreamKind> {
        self.read().by_id.get(&id).map(|entry| entry.kind)
    }

    /// The name of stream `id`.
    pub fn name(&self, id: StreamId) -> Option<Arc<str>> {
        self.read()
            .by_id
            .get(&id)
            .map(|entry| Arc::clone(&entry.name))
    }

    /// The id after the highest, from which new streams are numbered; 0
    /// when there are none. It saturates rather than wraps, so that a store
    /// out of ids refuses the repeated id instead of reusing one.
    pub fn next(&self) -> StreamId {
        StreamId(self.read().next)
    }

    /// How many streams there are.
    pub fn len(&self) -> usize {
        self.read()
            .by_id
            .values()
            .filter(|s| s.visible(self.epoch))
            .count()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Every stream, ordered by id. Costs a copy of every name: for a
    /// listing, not for a lookup.
    pub fn list(&self) -> Vec<StreamInfo> {
        let index = self.read();
        let mut all: Vec<StreamInfo> = index
            .by_id
            .iter()
            .filter(|(_, s)| s.visible(self.epoch))
            .map(|(id, s)| StreamInfo {
                id: *id,
                name: s.name.to_string(),
                kind: s.kind,
            })
            .collect();
        all.sort_by_key(|s| s.id);
        all
    }

    fn read(&self) -> RwLockReadGuard<'_, Index> {
        self.index.read().unwrap_or_else(|e| e.into_inner())
    }
}

impl Index {
    fn insert(&mut self, s: &StreamInfo, since: Epoch, until: Option<Epoch>) {
        let name: Arc<str> = s.name.as_str().into();
        let previous = self.by_name.insert(Arc::clone(&name), s.id);
        self.by_id.insert(
            s.id,
            Entry {
                name,
                kind: s.kind,
                since,
                until,
                previous,
            },
        );
        self.next = self.next.max(s.id.0.saturating_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(id: u32, name: &str, kind: StreamKind) -> StreamInfo {
        StreamInfo {
            id: StreamId(id),
            name: name.to_owned(),
            kind,
        }
    }

    #[test]
    fn reclaiming_a_reused_name_preserves_the_newest_owner() {
        let streams = Streams::from_lifetimes(
            [
                (info(4, "out", StreamKind::Derived), 1, Some(2)),
                (info(6, "out", StreamKind::Derived), 3, Some(5)),
                (info(7, "out", StreamKind::Source), 6, None),
            ],
            10,
        );
        assert_eq!(streams.at(0).id("out"), None);
        assert_eq!(streams.at(1).id("out"), Some(StreamId(4)));
        assert_eq!(streams.at(2).id("out"), None);
        let held = streams.at(3);
        streams.forget(&[StreamId(4)]);
        assert_eq!(held.get("out"), Some((StreamId(6), StreamKind::Derived)));
        assert_eq!(streams.at(5).id("out"), None);
        streams.forget(&[StreamId(6)]);
        assert_eq!(streams.get("out"), Some((StreamId(7), StreamKind::Source)));
        assert_eq!(streams.next(), StreamId(10));
    }

    #[test]
    fn lookups_follow_what_is_added() {
        let streams = Streams::new([info(3, "b", StreamKind::Derived)]);
        assert_eq!(streams.next(), StreamId(4));
        streams.add(&[info(7, "a", StreamKind::Source)]);
        // A stream already here is not added again.
        streams.add(&[info(7, "a", StreamKind::Source)]);
        assert_eq!(streams.len(), 2);
        assert_eq!(streams.id("a"), Some(StreamId(7)));
        assert_eq!(streams.get("b"), Some((StreamId(3), StreamKind::Derived)));
        assert_eq!(streams.kind(StreamId(7)), Some(StreamKind::Source));
        assert_eq!(streams.name(StreamId(3)).as_deref(), Some("b"));
        assert_eq!(streams.id("c"), None);
        assert_eq!(streams.next(), StreamId(8));
        assert_eq!(
            streams.list(),
            vec![
                info(3, "b", StreamKind::Derived),
                info(7, "a", StreamKind::Source)
            ]
        );
        assert_eq!(Streams::default().next(), StreamId(0));
    }
}
