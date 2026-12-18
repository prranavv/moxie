use std::{
    os::fd::RawFd,
    task::{Poll, Waker},
};

use crate::reactor::{
    interest::Interest,
    readiness::{Direction, Readiness, ReadinessSnapshot},
    token::Token,
};

pub(crate) struct ResourceEntry {
    token: Token,
    fd: RawFd,
    interest: Interest,
    readiness: Readiness,
    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
    read_generation: u64,
    write_generation: u64,
}

impl ResourceEntry {
    pub(crate) const fn new(token: Token, fd: RawFd, interest: Interest) -> Self {
        Self {
            token,
            fd,
            interest,
            readiness: Readiness::EMPTY,
            read_waker: None,
            write_waker: None,
            read_generation: 0,
            write_generation: 0,
        }
    }

    pub(crate) const fn token(&self) -> Token {
        self.token
    }

    pub(crate) const fn fd(&self) -> RawFd {
        self.fd
    }

    pub(crate) const fn interest(&self) -> Interest {
        self.interest
    }

    pub(crate) fn set_interest(&mut self, interest: Interest) {
        self.interest = interest;
    }

    pub(crate) const fn readiness(&self) -> Readiness {
        self.readiness
    }

    pub(crate) fn add_readiness(&mut self, readiness: Readiness) {
        self.readiness = self.readiness.union(readiness);

        if readiness.intersects(Direction::Read.readiness_mask()) {
            self.read_generation = self.read_generation.wrapping_add(1);
        }

        if readiness.intersects(Direction::Write.readiness_mask()) {
            self.write_generation = self.write_generation.wrapping_add(1);
        }
    }

    pub(crate) fn clear_readiness(&mut self, readiness: Readiness) {
        self.readiness = self.readiness.remove(readiness);
    }

    pub(crate) fn set_read_waker(&mut self, waker: Waker) -> Option<Waker> {
        self.read_waker.replace(waker)
    }

    pub(crate) fn set_write_waker(&mut self, waker: Waker) -> Option<Waker> {
        self.write_waker.replace(waker)
    }

    pub(crate) fn take_ready_wakers(
        &mut self,
        readiness: Readiness,
    ) -> (Option<Waker>, Option<Waker>) {
        let wake_both = readiness.is_error() || readiness.is_hangup();

        let read = if readiness.is_readable() || wake_both {
            self.read_waker.take()
        } else {
            None
        };

        let write = if readiness.is_writable() || wake_both {
            self.write_waker.take()
        } else {
            None
        };

        (read, write)
    }

    pub(crate) fn poll_readiness(
        &mut self,
        direction: Direction,
        waker: Waker,
    ) -> (Poll<ReadinessSnapshot>, Option<Waker>) {
        let ready = self.readiness.intersection(direction.readiness_mask());
        let generation = match direction {
            Direction::Read => self.read_generation,
            Direction::Write => self.write_generation,
        };
        let snapshot = ReadinessSnapshot::new(self.token, direction, ready, generation);
        if !ready.is_empty() {
            return (Poll::Ready(snapshot), Some(waker));
        }

        let previous = match direction {
            Direction::Read => self.set_read_waker(waker),
            Direction::Write => self.set_write_waker(waker),
        };
        (Poll::Pending, previous)
    }

    pub(crate) fn clear_readiness_if_current(&mut self, snapshot: ReadinessSnapshot) -> bool {
        if self.token() != snapshot.token() {
            return false;
        }

        let (generation, flag) = match snapshot.direction() {
            Direction::Read => (self.read_generation, Readiness::READABLE),
            Direction::Write => (self.write_generation, Readiness::WRITABLE),
        };

        if generation != snapshot.generation() {
            return false;
        }

        let to_clear = snapshot.readiness().intersection(flag);

        self.clear_readiness(to_clear);

        true
    }

    pub(crate) fn take_all_wakers(&mut self) -> (Option<Waker>, Option<Waker>) {
        (self.read_waker.take(), self.write_waker.take())
    }

    pub(crate) fn take_waker(&mut self, direction: Direction) -> Option<Waker> {
        match direction {
            Direction::Read => self.read_waker.take(),
            Direction::Write => self.write_waker.take(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::RawFd;

    use static_assertions::{assert_impl_all, assert_not_impl_any};

    use crate::reactor::{
        interest::Interest, readiness::Readiness, resource_entry::ResourceEntry, token::Token,
    };

    #[test]
    fn test_resource_entry_creation() {
        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;

        let re = ResourceEntry::new(token, fd, interest);
        assert_eq!(re.fd(), fd);
        assert_eq!(re.interest(), interest);
        assert_eq!(re.token(), token);
    }

    #[test]
    fn test_resource_entry_set_interest() {
        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;

        let mut re = ResourceEntry::new(token, fd, interest);
        re.set_interest(Interest::WRITABLE);

        assert_eq!(re.interest(), Interest::WRITABLE);
        assert!(re.interest.is_writable());
        assert!(!re.interest.is_readable());
    }

    #[test]
    fn test_resource_entry_combined_interests() {
        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;

        let mut re = ResourceEntry::new(token, fd, interest);
        re.set_interest(Interest::WRITABLE | Interest::READABLE);

        assert_eq!(re.interest(), Interest::WRITABLE | Interest::READABLE);
        assert!(re.interest.is_writable());
        assert!(re.interest.is_readable());

        re.set_interest(Interest::READABLE);

        assert_eq!(re.interest(), Interest::READABLE);
        assert!(!re.interest.is_writable());
        assert!(re.interest.is_readable());
    }

    #[test]
    fn test_resource_entry_identity_preservation() {
        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;

        let mut re = ResourceEntry::new(token, fd, interest);

        re.set_interest(Interest::WRITABLE);

        assert_eq!(re.interest(), Interest::WRITABLE);
        assert!(re.interest.is_writable());
        assert!(!re.interest.is_readable());

        re.set_interest(Interest::WRITABLE | Interest::READABLE);

        assert_eq!(re.interest(), Interest::WRITABLE | Interest::READABLE);
        assert!(re.interest.is_writable());
        assert!(re.interest.is_readable());

        re.set_interest(Interest::READABLE);

        assert_eq!(re.interest(), Interest::READABLE);
        assert!(!re.interest.is_writable());
        assert!(re.interest.is_readable());
    }

    #[test]
    fn test_resource_entry_traits() {
        assert_impl_all!(ResourceEntry: Send, Sync );
        assert_not_impl_any!(ResourceEntry: Copy, Clone);
    }

    #[test]
    fn test_resource_entry_initial_readiness() {
        let re1 = ResourceEntry::new(Token::from_raw(1), 5, Interest::READABLE);
        let re2 = ResourceEntry::new(Token::from_raw(2), 6, Interest::WRITABLE);
        let re3 = ResourceEntry::new(
            Token::from_raw(3),
            7,
            Interest::READABLE | Interest::WRITABLE,
        );

        assert_eq!(re1.readiness(), Readiness::EMPTY);
        assert!(re1.readiness().is_empty());

        assert_eq!(re2.readiness(), Readiness::EMPTY);
        assert!(re2.readiness().is_empty());

        assert_eq!(re3.readiness(), Readiness::EMPTY);
        assert!(re3.readiness().is_empty());
    }

    #[test]
    fn test_resource_entry_add_readiness() {
        let mut re1 = ResourceEntry::new(Token::from_raw(1), 5, Interest::READABLE);
        assert_eq!(re1.readiness(), Readiness::EMPTY);

        re1.add_readiness(Readiness::READABLE);
        assert!(re1.readiness().is_readable());

        re1.add_readiness(Readiness::WRITABLE);
        assert!(re1.readiness().is_readable());
        assert!(re1.readiness().is_writable());

        re1.add_readiness(Readiness::ERROR);
        assert!(re1.readiness().is_readable());
        assert!(re1.readiness().is_writable());
        assert!(re1.readiness().is_error());

        re1.add_readiness(Readiness::HANGUP);
        assert!(re1.readiness().is_readable());
        assert!(re1.readiness().is_writable());
        assert!(re1.readiness().is_error());
        assert!(re1.readiness().is_hangup());
    }

    #[test]
    fn test_resource_entry_add_readiness_idempotence() {
        let mut re1 = ResourceEntry::new(Token::from_raw(1), 5, Interest::READABLE);
        assert_eq!(re1.readiness(), Readiness::EMPTY);

        re1.add_readiness(Readiness::EMPTY);
        assert_eq!(re1.readiness(), Readiness::EMPTY);

        re1.add_readiness(Readiness::READABLE);
        assert_eq!(re1.readiness(), Readiness::READABLE);

        re1.add_readiness(Readiness::READABLE);
        assert_eq!(re1.readiness(), Readiness::READABLE);

        re1.add_readiness(Readiness::EMPTY);
        assert_eq!(re1.readiness(), Readiness::READABLE);

        re1.add_readiness(Readiness::WRITABLE);
        assert_eq!(
            re1.readiness(),
            Readiness::READABLE.union(Readiness::WRITABLE)
        );

        re1.add_readiness(Readiness::READABLE);
        re1.add_readiness(Readiness::WRITABLE);

        assert_eq!(
            re1.readiness(),
            Readiness::READABLE.union(Readiness::WRITABLE)
        );
    }

    #[test]
    fn test_resource_entry_clear_readiness() {
        let mut re1 = ResourceEntry::new(Token::from_raw(1), 5, Interest::READABLE);
        assert_eq!(re1.readiness(), Readiness::EMPTY);
        re1.add_readiness(Readiness::READABLE);
        re1.add_readiness(Readiness::WRITABLE);
        re1.add_readiness(Readiness::ERROR);
        re1.add_readiness(Readiness::HANGUP);

        assert_eq!(
            re1.readiness(),
            Readiness::READABLE
                .union(Readiness::WRITABLE)
                .union(Readiness::ERROR)
                .union(Readiness::HANGUP)
        );

        re1.clear_readiness(Readiness::READABLE);

        assert_eq!(
            re1.readiness(),
            Readiness::WRITABLE
                .union(Readiness::ERROR)
                .union(Readiness::HANGUP)
        );

        re1.clear_readiness(Readiness::WRITABLE);

        assert_eq!(re1.readiness(), Readiness::ERROR.union(Readiness::HANGUP));

        re1.clear_readiness(Readiness::ERROR);

        assert_eq!(re1.readiness(), Readiness::HANGUP);

        re1.clear_readiness(Readiness::HANGUP);

        assert_eq!(re1.readiness(), Readiness::EMPTY);
    }

    #[test]
    fn test_resource_entry_clear_readiness_idempotence() {
        let mut re1 = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE | Interest::WRITABLE,
        );

        let combined = Readiness::READABLE.union(Readiness::WRITABLE);

        assert_eq!(re1.readiness(), Readiness::EMPTY);

        re1.clear_readiness(Readiness::READABLE);
        assert_eq!(re1.readiness(), Readiness::EMPTY);

        re1.add_readiness(combined);
        assert_eq!(re1.readiness(), combined);

        re1.clear_readiness(Readiness::ERROR);
        assert_eq!(re1.readiness(), combined);

        re1.clear_readiness(Readiness::EMPTY);
        assert_eq!(re1.readiness(), combined);

        re1.clear_readiness(Readiness::READABLE);
        assert_eq!(re1.readiness(), Readiness::WRITABLE);

        re1.clear_readiness(Readiness::READABLE);
        assert_eq!(re1.readiness(), Readiness::WRITABLE);

        re1.clear_readiness(combined);
        assert_eq!(re1.readiness(), Readiness::EMPTY);

        re1.clear_readiness(Readiness::WRITABLE);
        assert_eq!(re1.readiness(), Readiness::EMPTY);

        assert!(re1.readiness().is_empty());
    }

    #[test]
    fn test_resource_entry_readiness_preserves_metadata() {
        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE | Interest::WRITABLE;

        let mut re1 = ResourceEntry::new(token, fd, interest);

        re1.add_readiness(Readiness::READABLE);
        assert_eq!(re1.readiness(), Readiness::READABLE);
        assert_eq!(re1.token(), token);
        assert_eq!(re1.fd(), fd);
        assert_eq!(re1.interest(), interest);

        re1.add_readiness(Readiness::WRITABLE);
        assert_eq!(
            re1.readiness(),
            Readiness::READABLE.union(Readiness::WRITABLE)
        );
        assert_eq!(re1.token(), token);
        assert_eq!(re1.fd(), fd);
        assert_eq!(re1.interest(), interest);

        re1.add_readiness(Readiness::ERROR);
        assert_eq!(
            re1.readiness(),
            Readiness::READABLE
                .union(Readiness::WRITABLE)
                .union(Readiness::ERROR)
        );
        assert_eq!(re1.token(), token);
        assert_eq!(re1.fd(), fd);
        assert_eq!(re1.interest(), interest);

        re1.clear_readiness(Readiness::READABLE);
        assert_eq!(re1.readiness(), Readiness::WRITABLE.union(Readiness::ERROR));
        assert_eq!(re1.token(), token);
        assert_eq!(re1.fd(), fd);
        assert_eq!(re1.interest(), interest);

        re1.clear_readiness(Readiness::WRITABLE);
        re1.clear_readiness(Readiness::ERROR);
        assert_eq!(re1.readiness(), Readiness::EMPTY);
        assert_eq!(re1.token(), token);
        assert_eq!(re1.fd(), fd);
        assert_eq!(re1.interest(), interest);
    }
}
