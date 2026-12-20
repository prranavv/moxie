use std::{
    os::fd::RawFd,
    task::{Poll, Waker},
};

use crate::reactor::{
    interest::Interest,
    readiness::{Direction, Readiness, ReadinessSnapshot},
    token::Token,
    trigger_mode::TriggerMode,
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
    mode: TriggerMode,
}

impl ResourceEntry {
    pub(crate) const fn new(
        token: Token,
        fd: RawFd,
        interest: Interest,
        mode: TriggerMode,
    ) -> Self {
        Self {
            token,
            fd,
            interest,
            readiness: Readiness::EMPTY,
            read_waker: None,
            write_waker: None,
            read_generation: 0,
            write_generation: 0,
            mode,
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

    pub(crate) const fn mode(&self) -> TriggerMode {
        self.mode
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
    use std::{
        os::fd::RawFd,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Poll, Wake, Waker},
    };

    use static_assertions::{assert_impl_all, assert_not_impl_any};

    use crate::reactor::{
        interest::Interest,
        readiness::{Direction, Readiness, ReadinessSnapshot},
        resource_entry::ResourceEntry,
        token::Token,
        trigger_mode::TriggerMode,
    };

    #[test]
    fn test_resource_entry_creation() {
        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;

        let re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
        assert_eq!(re.fd(), fd);
        assert_eq!(re.interest(), interest);
        assert_eq!(re.token(), token);
    }

    #[test]
    fn test_resource_entry_set_interest() {
        let token = Token::from_raw(42);
        let fd: RawFd = 5;
        let interest = Interest::READABLE;

        let mut re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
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

        let mut re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);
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

        let mut re = ResourceEntry::new(token, fd, interest, TriggerMode::Level);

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
        let re1 = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE,
            TriggerMode::Level,
        );
        let re2 = ResourceEntry::new(
            Token::from_raw(2),
            6,
            Interest::WRITABLE,
            TriggerMode::Level,
        );
        let re3 = ResourceEntry::new(
            Token::from_raw(3),
            7,
            Interest::READABLE | Interest::WRITABLE,
            TriggerMode::Level,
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
        let mut re1 = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE,
            TriggerMode::Level,
        );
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
        let mut re1 = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE,
            TriggerMode::Level,
        );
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
        let mut re1 = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE,
            TriggerMode::Level,
        );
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
            TriggerMode::Level,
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

        let mut re1 = ResourceEntry::new(token, fd, interest, TriggerMode::Level);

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

    #[test]
    fn test_resource_entry_initial_wakers() {
        let mut re = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE,
            TriggerMode::Level,
        );
        assert!(re.take_waker(Direction::Read).is_none());
        assert!(re.take_waker(Direction::Write).is_none());
        let (x, y) = re.take_all_wakers();
        assert!(x.is_none());
        assert!(y.is_none());
    }

    #[derive(Default)]
    struct CountingWaker {
        wakes: AtomicUsize,
    }

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn test_resource_entry_waker_registration_and_replacement() {
        let mut resource_entry = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE,
            TriggerMode::Level,
        );

        let read_counter1 = Arc::new(CountingWaker::default());
        let read_counter2 = Arc::new(CountingWaker::default());
        let write_counter = Arc::new(CountingWaker::default());

        let read_waker1 = Waker::from(read_counter1.clone());
        let read_waker2 = Waker::from(read_counter2.clone());
        let write_waker = Waker::from(write_counter.clone());
        let previous = resource_entry.set_read_waker(read_waker1.clone());
        assert!(previous.is_none());

        let previous = resource_entry.set_write_waker(write_waker.clone());
        assert!(previous.is_none());

        let previous = resource_entry.set_read_waker(read_waker2.clone());
        assert!(previous.unwrap().will_wake(&read_waker1));

        let current = resource_entry.take_waker(Direction::Read).unwrap();
        assert!(current.will_wake(&read_waker2));

        let current = resource_entry.take_waker(Direction::Write).unwrap();
        assert!(current.will_wake(&write_waker));

        assert!(resource_entry.take_waker(Direction::Read).is_none());
        assert!(resource_entry.take_waker(Direction::Write).is_none());

        assert_eq!(read_counter1.wakes.load(Ordering::Relaxed), 0);
        assert_eq!(read_counter2.wakes.load(Ordering::Relaxed), 0);
        assert_eq!(write_counter.wakes.load(Ordering::Relaxed), 0);
    }

    fn new_counting_waker() -> (Arc<CountingWaker>, Waker) {
        let counter = Arc::new(CountingWaker::default());
        let waker = Waker::from(counter.clone());
        (counter, waker)
    }

    fn wake_count(counter: &CountingWaker) -> usize {
        counter.wakes.load(Ordering::Relaxed)
    }

    fn expect_snapshot(poll: Poll<ReadinessSnapshot>) -> ReadinessSnapshot {
        match poll {
            Poll::Ready(snapshot) => snapshot,
            Poll::Pending => panic!("Expected readiness, got Pending"),
        }
    }

    #[test]
    fn test_resource_entry_take_ready_wakers() {
        let flags = [
            Readiness::READABLE,
            Readiness::WRITABLE,
            Readiness::ERROR,
            Readiness::HANGUP,
        ];

        for bits in 0_u8..16 {
            let mut readiness = Readiness::EMPTY;

            for (index, flag) in flags.iter().enumerate() {
                if bits & (1 << index) != 0 {
                    readiness = readiness.union(*flag);
                }
            }

            let mut entry = ResourceEntry::new(
                Token::from_raw(1),
                5,
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
            );

            let (read_counter, read_waker) = new_counting_waker();
            let (write_counter, write_waker) = new_counting_waker();

            entry.set_read_waker(read_waker.clone());
            entry.set_write_waker(write_waker.clone());

            let expect_read = bits & 0b1101 != 0;
            let expect_write = bits & 0b1110 != 0;

            let (read, write) = entry.take_ready_wakers(readiness);

            assert_eq!(read.is_some(), expect_read);
            assert_eq!(write.is_some(), expect_write);

            if let Some(waker) = read {
                assert!(waker.will_wake(&read_waker));
            }

            if let Some(waker) = write {
                assert!(waker.will_wake(&write_waker));
            }

            let remaining_read = entry.take_waker(Direction::Read);
            let remaining_write = entry.take_waker(Direction::Write);

            assert_eq!(remaining_read.is_some(), !expect_read);
            assert_eq!(remaining_write.is_some(), !expect_write);

            if let Some(waker) = remaining_read {
                assert!(waker.will_wake(&read_waker));
            }

            if let Some(waker) = remaining_write {
                assert!(waker.will_wake(&write_waker));
            }

            assert!(entry.take_waker(Direction::Read).is_none());
            assert!(entry.take_waker(Direction::Write).is_none());

            assert_eq!(wake_count(&read_counter), 0);
            assert_eq!(wake_count(&write_counter), 0);
        }
    }

    #[test]
    fn test_resource_entry_take_all_wakers() {
        let mut entry = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE | Interest::WRITABLE,
            TriggerMode::Level,
        );

        let (read_counter, read_waker) = new_counting_waker();
        let (write_counter, write_waker) = new_counting_waker();

        entry.set_read_waker(read_waker.clone());
        entry.set_write_waker(write_waker.clone());

        let (read, write) = entry.take_all_wakers();

        assert!(read.unwrap().will_wake(&read_waker));
        assert!(write.unwrap().will_wake(&write_waker));

        let (read, write) = entry.take_all_wakers();

        assert!(read.is_none());
        assert!(write.is_none());

        entry.set_read_waker(read_waker.clone());

        let (read, write) = entry.take_all_wakers();

        assert!(read.unwrap().will_wake(&read_waker));
        assert!(write.is_none());

        entry.set_write_waker(write_waker.clone());

        let (read, write) = entry.take_all_wakers();

        assert!(read.is_none());
        assert!(write.unwrap().will_wake(&write_waker));

        assert_eq!(wake_count(&read_counter), 0);
        assert_eq!(wake_count(&write_counter), 0);
    }

    #[test]
    fn test_resource_entry_poll_readiness() {
        let token = Token::from_raw(42);

        let mut entry = ResourceEntry::new(
            token,
            5,
            Interest::READABLE | Interest::WRITABLE,
            TriggerMode::Level,
        );

        let (counter1, waker1) = new_counting_waker();
        let (counter2, waker2) = new_counting_waker();
        let (write_counter, write_waker) = new_counting_waker();

        let (poll, previous) = entry.poll_readiness(Direction::Read, waker1.clone());

        assert!(matches!(poll, Poll::Pending));
        assert!(previous.is_none());

        let (poll, previous) = entry.poll_readiness(Direction::Read, waker2.clone());

        assert!(matches!(poll, Poll::Pending));
        assert!(previous.unwrap().will_wake(&waker1));

        let (poll, previous) = entry.poll_readiness(Direction::Write, write_waker.clone());

        assert!(matches!(poll, Poll::Pending));
        assert!(previous.is_none());

        entry.add_readiness(Readiness::READABLE);

        let (read, write) = entry.take_ready_wakers(Readiness::READABLE);

        assert!(read.unwrap().will_wake(&waker2));
        assert!(write.is_none());

        let (poll, returned) = entry.poll_readiness(Direction::Read, waker2.clone());

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.token(), token);
        assert_eq!(snapshot.direction(), Direction::Read);
        assert_eq!(snapshot.readiness(), Readiness::READABLE);
        assert_eq!(snapshot.generation(), 1);

        assert!(returned.unwrap().will_wake(&waker2));

        assert!(entry.take_waker(Direction::Read).is_none());

        let current_write = entry.take_waker(Direction::Write).unwrap();

        assert!(current_write.will_wake(&write_waker));

        assert_eq!(wake_count(&counter1), 0);
        assert_eq!(wake_count(&counter2), 0);
        assert_eq!(wake_count(&write_counter), 0);
    }

    #[test]
    fn test_resource_entry_poll_terminal_readiness() {
        let terminal_cases = [
            Readiness::ERROR,
            Readiness::HANGUP,
            Readiness::ERROR.union(Readiness::HANGUP),
        ];

        for readiness in terminal_cases {
            let token = Token::from_raw(42);

            let mut entry = ResourceEntry::new(
                token,
                5,
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
            );

            let (read_counter, read_waker) = new_counting_waker();
            let (write_counter, write_waker) = new_counting_waker();

            entry.add_readiness(readiness);

            let (poll, returned) = entry.poll_readiness(Direction::Read, read_waker.clone());

            let snapshot = expect_snapshot(poll);

            assert_eq!(snapshot.token(), token);
            assert_eq!(snapshot.direction(), Direction::Read);
            assert_eq!(snapshot.readiness(), readiness);
            assert_eq!(snapshot.generation(), 1);

            assert!(returned.unwrap().will_wake(&read_waker));

            let (poll, returned) = entry.poll_readiness(Direction::Write, write_waker.clone());

            let snapshot = expect_snapshot(poll);

            assert_eq!(snapshot.token(), token);
            assert_eq!(snapshot.direction(), Direction::Write);
            assert_eq!(snapshot.readiness(), readiness);
            assert_eq!(snapshot.generation(), 1);

            assert!(returned.unwrap().will_wake(&write_waker));

            assert!(entry.take_waker(Direction::Read).is_none());
            assert!(entry.take_waker(Direction::Write).is_none());

            assert_eq!(wake_count(&read_counter), 0);
            assert_eq!(wake_count(&write_counter), 0);
        }
    }

    #[test]
    fn test_resource_entry_readiness_generations() {
        let mut entry = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE | Interest::WRITABLE,
            TriggerMode::Level,
        );

        assert_eq!(entry.read_generation, 0);
        assert_eq!(entry.write_generation, 0);

        let cases = [
            (Readiness::EMPTY, 0, 0),
            (Readiness::READABLE, 1, 0),
            (Readiness::READABLE, 2, 0),
            (Readiness::WRITABLE, 2, 1),
            (Readiness::READABLE.union(Readiness::WRITABLE), 3, 2),
            (Readiness::ERROR, 4, 3),
            (Readiness::HANGUP, 5, 4),
            (Readiness::ERROR.union(Readiness::HANGUP), 6, 5),
            (Readiness::EMPTY, 6, 5),
        ];

        for (readiness, read_generation, write_generation) in cases {
            entry.add_readiness(readiness);

            assert_eq!(entry.read_generation, read_generation);
            assert_eq!(entry.write_generation, write_generation);
        }
    }

    #[test]
    fn test_resource_entry_directional_snapshots() {
        let token = Token::from_raw(42);

        let mut entry = ResourceEntry::new(
            token,
            5,
            Interest::READABLE | Interest::WRITABLE,
            TriggerMode::Level,
        );

        entry.add_readiness(Readiness::READABLE);
        entry.add_readiness(Readiness::READABLE);
        entry.add_readiness(Readiness::WRITABLE);
        entry.add_readiness(Readiness::ERROR);

        let (_, read_waker) = new_counting_waker();
        let (_, write_waker) = new_counting_waker();

        let (poll, _) = entry.poll_readiness(Direction::Read, read_waker);

        let read = expect_snapshot(poll);

        assert_eq!(read.token(), token);
        assert_eq!(read.direction(), Direction::Read);
        assert_eq!(read.generation(), 3);

        assert_eq!(
            read.readiness(),
            Readiness::READABLE.union(Readiness::ERROR),
        );

        let (poll, _) = entry.poll_readiness(Direction::Write, write_waker);

        let write = expect_snapshot(poll);

        assert_eq!(write.token(), token);
        assert_eq!(write.direction(), Direction::Write);
        assert_eq!(write.generation(), 2);

        assert_eq!(
            write.readiness(),
            Readiness::WRITABLE.union(Readiness::ERROR),
        );
    }

    #[test]
    fn test_resource_entry_clear_current_readiness() {
        let mut entry = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE | Interest::WRITABLE,
            TriggerMode::Level,
        );

        let terminal = Readiness::ERROR.union(Readiness::HANGUP);

        entry.add_readiness(
            Readiness::READABLE
                .union(Readiness::WRITABLE)
                .union(terminal),
        );

        let (_, read_waker) = new_counting_waker();
        let (_, write_waker) = new_counting_waker();

        let (poll, _) = entry.poll_readiness(Direction::Read, read_waker);

        let read_snapshot = expect_snapshot(poll);

        let (poll, _) = entry.poll_readiness(Direction::Write, write_waker);

        let write_snapshot = expect_snapshot(poll);

        assert!(entry.clear_readiness_if_current(read_snapshot));

        assert_eq!(entry.readiness(), Readiness::WRITABLE.union(terminal),);

        assert!(entry.clear_readiness_if_current(write_snapshot));

        assert_eq!(entry.readiness(), terminal);

        assert_eq!(entry.read_generation, 1);
        assert_eq!(entry.write_generation, 1);
    }

    #[test]
    fn test_resource_entry_rejects_stale_snapshot() {
        let mut entry = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE,
            TriggerMode::Level,
        );

        let (_, waker) = new_counting_waker();

        entry.add_readiness(Readiness::READABLE);

        let (poll, _) = entry.poll_readiness(Direction::Read, waker.clone());

        let old_snapshot = expect_snapshot(poll);

        assert_eq!(old_snapshot.generation(), 1);

        // A newer readiness notification arrives.
        entry.add_readiness(Readiness::READABLE);

        assert_eq!(entry.read_generation, 2);

        // The old snapshot must not clear the newer notification.
        assert!(!entry.clear_readiness_if_current(old_snapshot));

        assert!(entry.readiness().is_readable());

        let (poll, _) = entry.poll_readiness(Direction::Read, waker);

        let current_snapshot = expect_snapshot(poll);

        assert_eq!(current_snapshot.generation(), 2);

        assert!(entry.clear_readiness_if_current(current_snapshot));

        assert!(entry.readiness().is_empty());
    }

    #[test]
    fn test_resource_entry_independent_directional_generations() {
        let mut entry = ResourceEntry::new(
            Token::from_raw(1),
            5,
            Interest::READABLE | Interest::WRITABLE,
            TriggerMode::Level,
        );

        let (_, read_waker) = new_counting_waker();
        let (_, write_waker) = new_counting_waker();

        entry.add_readiness(Readiness::READABLE);

        let (poll, _) = entry.poll_readiness(Direction::Read, read_waker.clone());

        let read_snapshot = expect_snapshot(poll);

        entry.add_readiness(Readiness::WRITABLE);

        assert!(entry.clear_readiness_if_current(read_snapshot));

        assert!(!entry.readiness().is_readable());
        assert!(entry.readiness().is_writable());

        let (poll, _) = entry.poll_readiness(Direction::Write, write_waker.clone());

        let write_snapshot = expect_snapshot(poll);

        entry.add_readiness(Readiness::READABLE);

        assert!(entry.clear_readiness_if_current(write_snapshot));

        assert!(entry.readiness().is_readable());
        assert!(!entry.readiness().is_writable());

        // Terminal readiness affects both directions.
        entry.add_readiness(Readiness::WRITABLE);

        let (poll, _) = entry.poll_readiness(Direction::Read, read_waker);

        let read_snapshot = expect_snapshot(poll);

        let (poll, _) = entry.poll_readiness(Direction::Write, write_waker);

        let write_snapshot = expect_snapshot(poll);

        entry.add_readiness(Readiness::ERROR);

        assert!(!entry.clear_readiness_if_current(read_snapshot));
        assert!(!entry.clear_readiness_if_current(write_snapshot));

        assert!(entry.readiness().is_readable());
        assert!(entry.readiness().is_writable());
        assert!(entry.readiness().is_error());
    }

    #[test]
    fn test_resource_entry_trigger_mode(){
        for mode in [TriggerMode::Level, TriggerMode::Edge] {
            let mut  entry = ResourceEntry::new(Token::from_raw(11), 5, Interest::READABLE, mode);
            assert_eq!(entry.mode(), mode);

            entry.set_interest(Interest::WRITABLE);
            assert_eq!(entry.mode(), mode);

            entry.add_readiness(Readiness::READABLE);
            assert_eq!(entry.mode(), mode);

            entry.clear_readiness(Readiness::READABLE);
            assert_eq!(entry.mode(), mode);
        }
    }
}
