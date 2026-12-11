//! The streams a store holds, kept in memory by name and by id.
//!
//! A publication adds streams, and nothing removes or renames one: until
//! step 4 a removed instance's output stream stays, hidden by the read
//! rule. An id therefore keeps its name and kind for the life of the
//! store, and one [`Streams`] serves every reader. The store loads it once
//! and adds each publication's new streams after the publication commits
//! ([`Streams::add`]). Source epochs, passes and queries look up the names
//! and ids they need here instead of listing every stream, so the work
//! they do on streams follows what they name, not how many the store
//! holds. At Eichler, listing and mapping all 570,000 streams in every
//! source epoch and every pass cost a one-reading epoch 0.18 s at 300,000
//! instances.
//!
//! A handle sees every stream published so far, including streams
//! published after it was taken. No answer a reader relies on changes:
//! a reader looks up the streams of the epochs it reads, which are already
//! here and keep their ids, and a stream added later is one nothing at
//! those epochs names.

use crate::series::types::{NewStream, StreamId, StreamInfo, StreamKind};
use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard};

/// Every stream a store holds, shared by its readers and grown by its
/// publications. See the [module docs](self).
#[derive(Debug, Default)]
pub struct Streams {
    index: RwLock<Index>,
}

#[derive(Debug, Default)]
struct Index {
    by_name: HashMap<Arc<str>, StreamId>,
    by_id: HashMap<StreamId, (Arc<str>, StreamKind)>,
    /// One past the highest id.
    next: u32,
}

impl Streams {
    /// The streams in `streams`.
    pub fn new(streams: impl IntoIterator<Item = StreamInfo>) -> Self {
        let mut index = Index::default();
        for s in streams {
            index.insert(s.id, s.name.into(), s.kind);
        }
        Self {
            index: RwLock::new(index),
        }
    }

    /// Adds `streams`, which a publication has just committed. A stream
    /// already here is skipped: a store that loads its streams while a
    /// publication commits may find them before the publication adds them.
    pub fn add(&self, streams: &[NewStream]) {
        if streams.is_empty() {
            return;
        }
        let mut index = self.index.write().unwrap_or_else(|e| e.into_inner());
        for s in streams {
            if !index.by_id.contains_key(&s.id) {
                index.insert(s.id, s.name.as_str().into(), s.kind);
            }
        }
    }

    /// The id of the stream named `name`.
    pub fn id(&self, name: &str) -> Option<StreamId> {
        self.read().by_name.get(name).copied()
    }

    /// The id and kind of the stream named `name`.
    pub fn get(&self, name: &str) -> Option<(StreamId, StreamKind)> {
        let index = self.read();
        let id = *index.by_name.get(name)?;
        Some((id, index.by_id[&id].1))
    }

    /// The kind of stream `id`.
    pub fn kind(&self, id: StreamId) -> Option<StreamKind> {
        self.read().by_id.get(&id).map(|(_, kind)| *kind)
    }

    /// The name of stream `id`.
    pub fn name(&self, id: StreamId) -> Option<Arc<str>> {
        self.read().by_id.get(&id).map(|(name, _)| Arc::clone(name))
    }

    /// The id after the highest, from which new streams are numbered; 0
    /// when there are none. It saturates rather than wraps, so that a store
    /// out of ids refuses the repeated id instead of reusing one.
    pub fn next(&self) -> StreamId {
        StreamId(self.read().next)
    }

    /// How many streams there are.
    pub fn len(&self) -> usize {
        self.read().by_id.len()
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
            .map(|(id, (name, kind))| StreamInfo {
                id: *id,
                name: name.to_string(),
                kind: *kind,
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
    fn insert(&mut self, id: StreamId, name: Arc<str>, kind: StreamKind) {
        self.by_name.insert(Arc::clone(&name), id);
        self.by_id.insert(id, (name, kind));
        self.next = self.next.max(id.0.saturating_add(1));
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
