use std::{
    collections::{
        HashMap,
        hash_map::Entry::{Occupied, Vacant},
    },
    io,
    task::{Poll, Waker},
};

use crate::reactor::{
    interest::Interest,
    readiness::{Direction, Readiness, ReadinessSnapshot},
    resource_entry::ResourceEntry,
    token::Token,
};

pub(crate) struct ResourceRegistry {
    entries: HashMap<Token, ResourceEntry>,
}

impl ResourceRegistry {
    pub(crate) fn new() -> Self {
        let entries = HashMap::new();
        Self { entries }
    }

    pub(crate) fn insert(&mut self, entry: ResourceEntry) -> io::Result<()> {
        let token = entry.token();

        let hmap_entry = self.entries.entry(token);
        match hmap_entry {
            Vacant(s) => {
                s.insert_entry(entry);
                return Ok(());
            }
            Occupied(_) => return Err(io::ErrorKind::AlreadyExists.into()),
        }
    }

    pub(crate) fn get(&self, token: Token) -> Option<&ResourceEntry> {
        self.entries.get(&token)
    }

    pub(crate) fn set_interest(&mut self, token: Token, interest: Interest) -> io::Result<()> {
        let entry = self
            .entries
            .get_mut(&token)
            .ok_or(io::ErrorKind::NotFound)?;
        entry.set_interest(interest);
        Ok(())
    }

    pub(crate) fn remove(&mut self, token: Token) -> Option<ResourceEntry> {
        self.entries.remove(&token)
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn contains(&self, token: Token) -> bool {
        self.entries.contains_key(&token)
    }

    pub(crate) fn add_readiness(&mut self, token: Token, readiness: Readiness) -> bool {
        self.entries.get_mut(&token).map_or(false, |e| {
            e.add_readiness(readiness);
            true
        })
    }

    pub(crate) fn readiness(&self, token: Token) -> Option<Readiness> {
        self.entries.get(&token).map(|e| e.readiness())
    }

    pub(crate) fn clear_readiness(&mut self, token: Token, readiness: Readiness) -> bool {
        self.entries.get_mut(&token).map_or(false, |e| {
            e.clear_readiness(readiness);
            true
        })
    }

    pub(crate) fn poll_readiness(
        &mut self,
        token: Token,
        direction: Direction,
        waker: Waker,
    ) -> (Option<Poll<ReadinessSnapshot>>, Option<Waker>) {
        match self.entries.get_mut(&token) {
            Some(entry) => {
                let (poll, previous) = entry.poll_readiness(direction, waker);
                (Some(poll), previous)
            }
            None => (None, Some(waker)),
        }
    }

    pub(crate) fn clear_readiness_if_current(&mut self, snapshot: ReadinessSnapshot) -> bool {
        self.entries
            .get_mut(&snapshot.token())
            .map_or(false, |e| e.clear_readiness_if_current(snapshot))
    }

    pub(crate) fn process_event(
        &mut self,
        token: Token,
        readiness: Readiness,
    ) -> Option<(Option<Waker>, Option<Waker>)> {
        self.entries.get_mut(&token).map(|e| {
            e.add_readiness(readiness);
            e.take_ready_wakers(readiness)
        })
    }

    pub(crate) fn take_waker(&mut self, token: Token, direction: Direction) -> Option<Waker> {
        self.entries
            .get_mut(&token)
            .and_then(|e| e.take_waker(direction))
    }
}

#[cfg(test)]
mod tests {
    use std::{io, os::fd::RawFd};

    use static_assertions::{assert_impl_all, assert_not_impl_any};

    use crate::reactor::{
        interest::Interest, readiness::Readiness, resource_entry::ResourceEntry,
        resource_registry::ResourceRegistry, token::Token, trigger_mode::TriggerMode,
    };

    #[test]
    fn test_registry_creation() {
        let resource_registry = ResourceRegistry::new();
        assert_eq!(resource_registry.len(), 0);
        assert!(resource_registry.is_empty());
        assert!(!resource_registry.contains(Token::from_raw(42)));
        assert!(resource_registry.get(Token::from_raw(42)).is_none())
    }

    #[test]
    fn test_registry_insert() {
        let mut resource_registry = ResourceRegistry::new();

        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;

        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        assert_eq!(resource_registry.len(), 1);
        assert!(!resource_registry.is_empty());
        assert!(resource_registry.contains(Token::from_raw(42)));
    }

    #[test]
    fn test_registry_insert_multiple() {
        let mut resource_registry = ResourceRegistry::new();

        let token = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let token = Token::from_raw(2);
        let fd: RawFd = 6;
        let interest = Interest::WRITABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let token = Token::from_raw(3);
        let fd: RawFd = 7;
        let interest = Interest::READABLE | Interest::WRITABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();
        assert_eq!(resource_registry.len(), 3);

        assert!(resource_registry.contains(Token::from_raw(1)));
        assert!(resource_registry.contains(Token::from_raw(2)));
        assert!(resource_registry.contains(Token::from_raw(3)));
        assert!(!resource_registry.contains(Token::from_raw(33)));
    }

    #[test]
    fn test_registry_duplicate_token() {
        let mut resource_registry = ResourceRegistry::new();

        let token = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let token = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        let err = resource_registry.insert(re).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);

        let entry = resource_registry.get(token).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), interest)
    }

    #[test]
    fn test_registry_get_existing() {
        let mut resource_registry = ResourceRegistry::new();

        let token = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let entry = resource_registry.get(token).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), interest);

        let entry2 = resource_registry.get(Token::from_raw(1)).unwrap();
        assert_eq!(entry2.fd(), 5);
        assert_eq!(entry2.interest(), interest);

        assert!(std::ptr::eq(entry, entry2));
    }

    #[test]
    fn test_registry_get_missing() {
        let mut resource_registry = ResourceRegistry::new();

        let token = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let x = resource_registry.get(Token::from_raw(99));
        assert!(x.is_none());

        let x = resource_registry.get(Token::from_raw(0));
        assert!(x.is_none());

        let x = resource_registry.get(Token::from_raw(u64::MAX));
        assert!(x.is_none());

        assert_eq!(resource_registry.len(), 1);
        let _entry = resource_registry.get(token).unwrap();
    }

    #[test]
    fn test_registry_set_interest() {
        let mut resource_registry = ResourceRegistry::new();

        let token1 = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token1, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let token = Token::from_raw(2);
        let fd: RawFd = 6;
        let interest = Interest::WRITABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        resource_registry
            .set_interest(token1, Interest::READABLE | Interest::WRITABLE)
            .unwrap();

        let entry = resource_registry.get(token1).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), Interest::READABLE | Interest::WRITABLE);
        assert_eq!(entry.token(), Token::from_raw(1));

        let entry = resource_registry.get(token).unwrap();
        assert_eq!(entry.fd(), 6);
        assert_eq!(entry.interest(), Interest::WRITABLE);
        assert_eq!(entry.token(), Token::from_raw(2));
        assert_eq!(resource_registry.len(), 2)
    }

    #[test]
    fn test_registry_set_interest_missing() {
        let mut resource_registry = ResourceRegistry::new();

        let token1 = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token1, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let err = resource_registry
            .set_interest(Token::from_raw(99), Interest::READABLE | Interest::WRITABLE)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert_eq!(resource_registry.len(), 1);
        assert!(!resource_registry.contains(Token::from_raw(99)));

        let entry = resource_registry.get(token1).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), Interest::READABLE);
        assert_eq!(entry.token(), Token::from_raw(1));
    }

    #[test]
    fn test_registry_remove() {
        let mut resource_registry = ResourceRegistry::new();

        let token1 = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token1, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let token = Token::from_raw(2);
        let fd: RawFd = 6;
        let interest = Interest::WRITABLE;
        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let entry = resource_registry.remove(token1).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), Interest::READABLE);
        assert_eq!(entry.token(), Token::from_raw(1));

        assert_eq!(resource_registry.len(), 1);
        assert!(!resource_registry.contains(Token::from_raw(1)));

        let entry = resource_registry.get(token).unwrap();
        assert_eq!(entry.fd(), 6);
        assert_eq!(entry.interest(), Interest::WRITABLE);
        assert_eq!(entry.token(), Token::from_raw(2));
    }

    #[test]
    fn test_registry_remove_missing() {
        let mut resource_registry = ResourceRegistry::new();

        let token1 = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token1, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let entry = resource_registry.remove(Token::from_raw(111));
        assert!(entry.is_none());
        assert_eq!(resource_registry.len(), 1);

        let entry = resource_registry.get(token1).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), Interest::READABLE);
        assert_eq!(entry.token(), Token::from_raw(1));

        let entry = resource_registry.remove(token1).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), Interest::READABLE);
        assert_eq!(entry.token(), Token::from_raw(1));

        assert_eq!(resource_registry.len(), 0)
    }

    #[test]
    fn test_registry_lifecycle() {
        let mut resource_registry = ResourceRegistry::new();

        let token1 = Token::from_raw(1);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;
        let re = ResourceEntry::new(token1, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        resource_registry
            .set_interest(token1, Interest::READABLE | Interest::WRITABLE)
            .unwrap();

        let entry = resource_registry.get(token1).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), Interest::READABLE | Interest::WRITABLE);
        assert_eq!(entry.token(), Token::from_raw(1));

        let entry = resource_registry.remove(token1).unwrap();
        assert_eq!(entry.fd(), 5);
        assert_eq!(entry.interest(), Interest::READABLE | Interest::WRITABLE);
        assert_eq!(entry.token(), Token::from_raw(1));

        let token1 = Token::from_raw(2);
        let fd: RawFd = 6;
        let interest = Interest::READABLE | Interest::WRITABLE;
        let re = ResourceEntry::new(token1, fd, interest, TriggerMode::Level);
        resource_registry.insert(re).unwrap();

        let entry = resource_registry.remove(token1).unwrap();
        assert_eq!(entry.fd(), 6);
        assert_eq!(entry.interest(), Interest::READABLE | Interest::WRITABLE);
        assert_eq!(entry.token(), Token::from_raw(2));
    }

    #[test]
    fn test_registry_traits() {
        assert_impl_all!(ResourceRegistry:Send, Sync );
        assert_not_impl_any!(ResourceRegistry: Clone, Copy);
    }

    #[test]
    fn test_registry_readiness_lifecycle() {
        let mut registry = ResourceRegistry::new();

        let token1 = Token::from_raw(1);
        let token2 = Token::from_raw(2);

        registry
            .insert(ResourceEntry::new(
                token1,
                5,
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
            ))
            .unwrap();

        registry
            .insert(ResourceEntry::new(
                token2,
                6,
                Interest::READABLE,
                TriggerMode::Level,
            ))
            .unwrap();

        assert_eq!(registry.readiness(token1), Some(Readiness::EMPTY));
        assert_eq!(registry.readiness(token2), Some(Readiness::EMPTY));

        assert!(registry.add_readiness(token1, Readiness::READABLE));

        assert_eq!(registry.readiness(token1), Some(Readiness::READABLE));
        assert_eq!(registry.readiness(token2), Some(Readiness::EMPTY));

        assert!(registry.add_readiness(token1, Readiness::WRITABLE));

        let combined = Readiness::READABLE.union(Readiness::WRITABLE);

        assert_eq!(registry.readiness(token1), Some(combined));
        assert_eq!(registry.readiness(token2), Some(Readiness::EMPTY));

        assert!(registry.add_readiness(token2, Readiness::READABLE));

        assert_eq!(registry.readiness(token1), Some(combined));
        assert_eq!(registry.readiness(token2), Some(Readiness::READABLE));

        assert!(registry.clear_readiness(token1, Readiness::READABLE));

        assert_eq!(registry.readiness(token1), Some(Readiness::WRITABLE));
        assert_eq!(registry.readiness(token2), Some(Readiness::READABLE));

        assert!(registry.clear_readiness(token1, Readiness::WRITABLE));

        assert_eq!(registry.readiness(token1), Some(Readiness::EMPTY));
        assert_eq!(registry.readiness(token2), Some(Readiness::READABLE));

        assert_eq!(registry.len(), 2);
    }

    #[test]
    fn test_registry_readiness_missing_token() {
        let mut registry = ResourceRegistry::new();

        let token = Token::from_raw(1);
        let unknown = Token::from_raw(99);

        registry
            .insert(ResourceEntry::new(
                token,
                5,
                Interest::READABLE,
                TriggerMode::Level,
            ))
            .unwrap();

        assert!(registry.add_readiness(token, Readiness::READABLE));

        assert_eq!(registry.readiness(unknown), None);
        assert!(!registry.add_readiness(unknown, Readiness::WRITABLE));
        assert!(!registry.clear_readiness(unknown, Readiness::READABLE));

        assert_eq!(registry.len(), 1);
        assert_eq!(registry.readiness(token), Some(Readiness::READABLE));

        registry.remove(token).unwrap();

        assert_eq!(registry.readiness(token), None);
        assert!(!registry.add_readiness(token, Readiness::READABLE));
        assert!(!registry.clear_readiness(token, Readiness::READABLE));

        assert!(registry.is_empty());
    }
}
