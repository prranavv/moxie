use crate::reactor::{event::Event, token::Token};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Readiness(u8);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadinessSnapshot {
    token: Token,
    direction: Direction,
    readiness: Readiness,
    generation: u64,
}

impl Readiness {
    pub(crate) const EMPTY: Self = Self(0b0000_0000);
    pub(crate) const READABLE: Self = Self(0b0000_0001);
    pub(crate) const WRITABLE: Self = Self(0b0000_0010);
    pub(crate) const ERROR: Self = Self(0b0000_0100);
    pub(crate) const HANGUP: Self = Self(0b0000_1000);

    pub(crate) const fn is_empty(self) -> bool {
        self.0 == Self::EMPTY.0
    }

    pub(crate) const fn is_readable(self) -> bool {
        (self.0 & Self::READABLE.0) != 0
    }

    pub(crate) const fn is_writable(self) -> bool {
        (self.0 & Self::WRITABLE.0) != 0
    }

    pub(crate) const fn is_error(self) -> bool {
        (self.0 & Self::ERROR.0) != 0
    }

    pub(crate) const fn is_hangup(self) -> bool {
        (self.0 & Self::HANGUP.0) != 0
    }

    pub(crate) const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    pub(crate) const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    pub(crate) const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub(crate) const fn intersection(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    pub(crate) const fn remove(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    pub(crate) const fn from_event(event: &Event) -> Self {
        let mut readiness = Self::EMPTY;
        if event.is_readable() {
            readiness = readiness.union(Self::READABLE);
        }

        if event.is_writable() {
            readiness = readiness.union(Self::WRITABLE);
        }

        if event.is_error() {
            readiness = readiness.union(Self::ERROR);
        }

        if event.is_hangup() {
            readiness = readiness.union(Self::HANGUP);
        }

        readiness
    }
}

impl Direction {
    pub(crate) const fn readiness_mask(self) -> Readiness {
        match self {
            Self::Read => Readiness::READABLE
                .union(Readiness::ERROR)
                .union(Readiness::HANGUP),
            Self::Write => Readiness::WRITABLE
                .union(Readiness::ERROR)
                .union(Readiness::HANGUP),
        }
    }
}

impl ReadinessSnapshot {
    pub(crate) const fn new(
        token: Token,
        direction: Direction,
        readiness: Readiness,
        generation: u64,
    ) -> Self {
        Self {
            token,
            direction,
            readiness,
            generation,
        }
    }

    pub(crate) const fn token(&self) -> Token {
        self.token
    }

    pub(crate) const fn direction(&self) -> Direction {
        self.direction
    }

    pub(crate) const fn readiness(&self) -> Readiness {
        self.readiness
    }

    pub(crate) const fn generation(&self) -> u64 {
        self.generation
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use static_assertions::assert_impl_all;

    use crate::reactor::{
        event::Event,
        interest::Interest,
        readiness::{Direction, Readiness, ReadinessSnapshot},
        resource_entry::ResourceEntry,
        token::Token,
    };

    #[test]
    fn test_readiness_empty() {
        let readiness = Readiness::EMPTY;
        assert!(readiness.is_empty());
        assert!(!readiness.is_readable());
        assert!(!readiness.is_writable());
        assert!(!readiness.is_error());
        assert!(!readiness.is_hangup());
    }

    #[test]
    fn test_readiness_readable() {
        let readiness = Readiness::READABLE;
        assert!(!readiness.is_empty());
        assert!(readiness.is_readable());
        assert!(!readiness.is_writable());
        assert!(!readiness.is_error());
        assert!(!readiness.is_hangup());
    }

    #[test]
    fn test_readiness_writable() {
        let readiness = Readiness::WRITABLE;
        assert!(!readiness.is_empty());
        assert!(!readiness.is_readable());
        assert!(readiness.is_writable());
        assert!(!readiness.is_error());
        assert!(!readiness.is_hangup());
    }

    #[test]
    fn test_readiness_error() {
        let readiness = Readiness::ERROR;
        assert!(!readiness.is_empty());
        assert!(!readiness.is_readable());
        assert!(!readiness.is_writable());
        assert!(readiness.is_error());
        assert!(!readiness.is_hangup());
    }

    #[test]
    fn test_readiness_hangup() {
        let readiness = Readiness::HANGUP;
        assert!(!readiness.is_empty());
        assert!(!readiness.is_readable());
        assert!(!readiness.is_writable());
        assert!(!readiness.is_error());
        assert!(readiness.is_hangup());
    }

    #[test]
    fn test_readiness_contains() {
        let readable = Readiness::READABLE;
        let writable = Readiness::WRITABLE;
        let error = Readiness::ERROR;
        let empty = Readiness::EMPTY;
        let combined = readable.union(writable);

        assert!(readable.contains(readable));
        assert!(!readable.contains(writable));

        assert!(combined.contains(readable));
        assert!(combined.contains(writable));
        assert!(combined.contains(combined));

        assert!(!readable.contains(combined));
        assert!(!combined.contains(error));

        assert!(readable.contains(empty));
        assert!(combined.contains(empty));
        assert!(empty.contains(empty));
        assert!(!empty.contains(readable));
    }

    #[test]
    fn test_readiness_intersects() {
        let readable = Readiness::READABLE;
        let writable = Readiness::WRITABLE;
        let error = Readiness::ERROR;
        let hangup = Readiness::HANGUP;
        let empty = Readiness::EMPTY;

        let rw = readable.union(writable);
        let eh = error.union(hangup);
        let we = writable.union(error);

        assert!(readable.intersects(readable));
        assert!(!readable.intersects(writable));

        assert!(rw.intersects(readable));
        assert!(rw.intersects(writable));
        assert!(readable.intersects(rw));
        assert!(rw.intersects(rw));

        assert!(!rw.intersects(eh));
        assert!(rw.intersects(we));

        assert!(!readable.intersects(empty));
        assert!(!empty.intersects(readable));
        assert!(!empty.intersects(empty));

        assert_eq!(rw.intersects(we), we.intersects(rw));
        assert_eq!(rw.intersects(eh), eh.intersects(rw));
    }

    #[test]
    fn test_readiness_union() {
        let readable = Readiness::READABLE;
        let writable = Readiness::WRITABLE;
        let error = Readiness::ERROR;
        let hangup = Readiness::HANGUP;
        let empty = Readiness::EMPTY;

        let rw = readable.union(writable);

        assert!(!rw.is_empty());
        assert!(rw.is_readable());
        assert!(rw.is_writable());
        assert!(!rw.is_error());
        assert!(!rw.is_hangup());

        let eh = error.union(hangup);

        assert!(!eh.is_empty());
        assert!(!eh.is_readable());
        assert!(!eh.is_writable());
        assert!(eh.is_error());
        assert!(eh.is_hangup());

        let all = rw.union(eh);

        assert!(!all.is_empty());
        assert!(all.is_readable());
        assert!(all.is_writable());
        assert!(all.is_error());
        assert!(all.is_hangup());

        assert_eq!(readable.union(empty), readable);
        assert_eq!(empty.union(readable), readable);
        assert_eq!(empty.union(empty), empty);
        assert_eq!(all.union(empty), all);

        assert_eq!(readable.union(writable), writable.union(readable));
        assert_eq!(rw.union(eh), eh.union(rw));

        assert_eq!(
            readable.union(writable).union(error),
            readable.union(writable.union(error))
        );

        assert_eq!(readable.union(readable), readable);
        assert_eq!(rw.union(rw), rw);
        assert_eq!(all.union(all), all);
    }

    #[test]
    fn test_readiness_intersection() {
        let readable = Readiness::READABLE;
        let writable = Readiness::WRITABLE;
        let error = Readiness::ERROR;
        let hangup = Readiness::HANGUP;
        let empty = Readiness::EMPTY;

        let rw = readable.union(writable);
        let eh = error.union(hangup);
        let we = writable.union(error);
        let all = rw.union(eh);

        assert_eq!(rw.intersection(readable), readable);
        assert_eq!(rw.intersection(writable), writable);
        assert_eq!(eh.intersection(error), error);
        assert_eq!(eh.intersection(hangup), hangup);

        assert_eq!(readable.intersection(writable), empty);
        assert_eq!(rw.intersection(eh), empty);

        assert_eq!(rw.intersection(we), writable);
        assert_eq!(all.intersection(rw), rw);
        assert_eq!(all.intersection(eh), eh);

        assert_eq!(readable.intersection(empty), empty);
        assert_eq!(empty.intersection(readable), empty);
        assert_eq!(empty.intersection(empty), empty);
        assert_eq!(all.intersection(empty), empty);

        assert_eq!(rw.intersection(we), we.intersection(rw));
        assert_eq!(rw.intersection(eh), eh.intersection(rw));

        assert_eq!(
            all.intersection(rw).intersection(we),
            all.intersection(rw.intersection(we))
        );

        assert_eq!(readable.intersection(readable), readable);
        assert_eq!(rw.intersection(rw), rw);
        assert_eq!(all.intersection(all), all);
    }

    #[test]
    fn test_readiness_remove() {
        let readable = Readiness::READABLE;
        let writable = Readiness::WRITABLE;
        let error = Readiness::ERROR;
        let hangup = Readiness::HANGUP;
        let empty = Readiness::EMPTY;

        let rw = readable.union(writable);
        let eh = error.union(hangup);
        let all = rw.union(eh);

        assert_eq!(rw.remove(readable), writable);
        assert_eq!(rw.remove(writable), readable);
        assert_eq!(eh.remove(error), hangup);
        assert_eq!(eh.remove(hangup), error);

        assert_eq!(rw.remove(error), rw);
        assert_eq!(readable.remove(writable), readable);
        assert_eq!(rw.remove(eh), rw);

        assert_eq!(all.remove(eh), rw);
        assert_eq!(all.remove(rw), eh);

        assert_eq!(readable.remove(readable), empty);
        assert_eq!(rw.remove(rw), empty);
        assert_eq!(all.remove(all), empty);

        assert_eq!(readable.remove(empty), readable);
        assert_eq!(empty.remove(readable), empty);
        assert_eq!(empty.remove(empty), empty);
        assert_eq!(all.remove(empty), all);

        assert_eq!(rw.remove(readable).remove(readable), rw.remove(readable));

        assert_eq!(all.remove(readable).remove(writable), all.remove(rw));

        let result = rw.remove(readable);

        assert!(result.is_writable());
        assert!(!result.is_readable());

        assert!(rw.is_readable());
        assert!(rw.is_writable());
    }

    #[test]
    fn test_readiness_const_evaluation() {
        const COMBINED: Readiness = Readiness::READABLE.union(Readiness::WRITABLE);

        const INTERSECTION: Readiness = COMBINED.intersection(Readiness::READABLE);

        const REMOVED: Readiness = COMBINED.remove(Readiness::READABLE);

        const CONTAINS: bool = COMBINED.contains(Readiness::READABLE);

        const INTERSECTS: bool = COMBINED.intersects(Readiness::WRITABLE);

        const IS_EMPTY: bool = COMBINED.is_empty();
        const IS_READABLE: bool = COMBINED.is_readable();
        const IS_WRITABLE: bool = COMBINED.is_writable();
        const IS_ERROR: bool = COMBINED.is_error();
        const IS_HANGUP: bool = COMBINED.is_hangup();

        assert!(COMBINED.is_readable());
        assert!(COMBINED.is_writable());
        assert_eq!(INTERSECTION, Readiness::READABLE);
        assert_eq!(REMOVED, Readiness::WRITABLE);

        assert!(CONTAINS);
        assert!(INTERSECTS);

        assert!(!IS_EMPTY);
        assert!(IS_READABLE);
        assert!(IS_WRITABLE);
        assert!(!IS_ERROR);
        assert!(!IS_HANGUP);
    }

    #[test]
    fn test_readiness_traits_and_size() {
        assert_impl_all!(Readiness: Debug, Clone, Copy, PartialEq, Eq, Send, Sync);
        let size = size_of::<Readiness>();
        let align = align_of::<Readiness>();
        assert_eq!(size, 1);
        assert_eq!(align, 1);
    }

    #[test]
    fn test_readiness_from_event_all_combinations() {
        for mask in 0_u8..16 {
            let readable = (mask & 0b0001) != 0;
            let writable = (mask & 0b0010) != 0;
            let error = (mask & 0b0100) != 0;
            let hangup = (mask & 0b1000) != 0;

            let event = Event::new(42, readable, writable, error, hangup);

            let readiness = Readiness::from_event(&event);

            assert_eq!(readiness.is_empty(), mask == 0);
            assert_eq!(readiness.is_readable(), readable);
            assert_eq!(readiness.is_writable(), writable);
            assert_eq!(readiness.is_error(), error);
            assert_eq!(readiness.is_hangup(), hangup);

            assert_eq!(readiness, Readiness(mask));

            assert_eq!(event.token(), 42);
            assert_eq!(event.is_readable(), readable);
            assert_eq!(event.is_writable(), writable);
            assert_eq!(event.is_error(), error);
            assert_eq!(event.is_hangup(), hangup);
        }
    }

    #[test]
    fn test_readiness_from_event_token_independence() {
        let tokens = [
            u64::MIN,
            1,
            42,
            u32::MAX as u64,
            u32::MAX as u64 + 1,
            u64::MAX,
        ];

        let expected = Readiness::READABLE.union(Readiness::ERROR);

        for token in tokens {
            let event = Event::new(token, true, false, true, false);

            let readiness = Readiness::from_event(&event);

            assert_eq!(readiness, expected);

            assert!(!readiness.is_empty());
            assert!(readiness.is_readable());
            assert!(!readiness.is_writable());
            assert!(readiness.is_error());
            assert!(!readiness.is_hangup());

            assert_eq!(event.token(), token);
        }
    }

    #[test]
    fn test_readiness_from_event_const_evaluation() {
        const EMPTY_EVENT: Event = Event::new(42, false, false, false, false);

        const COMBINED_EVENT: Event = Event::new(99, true, true, false, false);

        const ALL_EVENT: Event = Event::new(u64::MAX, true, true, true, true);

        const R1: Readiness = Readiness::from_event(&EMPTY_EVENT);
        const R2: Readiness = Readiness::from_event(&COMBINED_EVENT);
        const R3: Readiness = Readiness::from_event(&ALL_EVENT);

        assert_eq!(R1, Readiness::EMPTY);

        assert_eq!(R2, Readiness::READABLE.union(Readiness::WRITABLE));

        assert_eq!(
            R3,
            Readiness::READABLE
                .union(Readiness::WRITABLE)
                .union(Readiness::ERROR)
                .union(Readiness::HANGUP)
        );
    }

    #[test]
    fn test_direction_readiness_mask() {
        let read = Direction::Read.readiness_mask();
        assert_eq!(
            read,
            Readiness::READABLE
                .union(Readiness::ERROR)
                .union(Readiness::HANGUP)
        );

        let write = Direction::Write.readiness_mask();
        assert_eq!(
            write,
            Readiness::WRITABLE
                .union(Readiness::ERROR)
                .union(Readiness::HANGUP)
        );
    }

    #[test]
    fn test_readiness_snapshot_metadata() {
        let token = Token::from_raw(42);
        let direction = Direction::Read;
        let readiness = Readiness::READABLE.union(Readiness::ERROR);
        let generation = 10;
        let snapshot = ReadinessSnapshot::new(token, direction, readiness, generation);

        assert_eq!(snapshot.token(), token);
        assert_eq!(snapshot.direction(), direction);
        assert_eq!(snapshot.readiness(), readiness);
        assert_eq!(snapshot.generation(), generation);
    }
}
