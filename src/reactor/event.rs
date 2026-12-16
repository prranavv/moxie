#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Event {
    token: u64,
    readiness: u8,
}

impl Event {
    const READABLE: u8 = 0b0000_0001;
    const WRITABLE: u8 = 0b0000_0010;
    const ERROR: u8 = 0b0000_0100;
    const HANGUP: u8 = 0b0000_1000;

    pub(crate) const fn new(
        token: u64,
        readable: bool,
        writable: bool,
        error: bool,
        hangup: bool,
    ) -> Self {
        let mut bitmask: u8 = 0;
        if readable {
            bitmask |= Self::READABLE;
        }

        if writable {
            bitmask |= Self::WRITABLE;
        }

        if error {
            bitmask |= Self::ERROR;
        }

        if hangup {
            bitmask |= Self::HANGUP;
        }

        Self {
            token,
            readiness: bitmask,
        }
    }

    pub(crate) const fn token(&self) -> u64 {
        self.token
    }

    pub(crate) const fn is_readable(&self) -> bool {
        (self.readiness & Self::READABLE) != 0
    }

    pub(crate) const fn is_writable(&self) -> bool {
        (self.readiness & Self::WRITABLE) != 0
    }

    pub(crate) const fn is_error(&self) -> bool {
        (self.readiness & Self::ERROR) != 0
    }

    pub(crate) const fn is_hangup(&self) -> bool {
        (self.readiness & Self::HANGUP) != 0
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use static_assertions::assert_impl_all;

    use super::*;

    #[test]
    fn test_event_token() {
        let event = Event::new(42, true, false, false, false);
        assert_eq!(event.token(), 42);
    }

    #[test]
    fn test_event_token_boundaries() {
        let event = Event::new(u64::MIN, true, false, false, false);
        assert_eq!(event.token(), u64::MIN);

        let event = Event::new(u64::MAX, true, false, false, false);
        assert_eq!(event.token(), u64::MAX);
    }

    #[test]
    fn test_event_readable() {
        let event = Event::new(42, true, false, false, false);
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());
    }

    #[test]
    fn test_event_writable() {
        let event = Event::new(42, false, true, false, false);
        assert_eq!(event.token(), 42);
        assert!(event.is_writable());
        assert!(!event.is_readable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());
    }

    #[test]
    fn test_event_error() {
        let event = Event::new(42, false, false, true, false);
        assert_eq!(event.token(), 42);
        assert!(event.is_error());
        assert!(!event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
    }

    #[test]
    fn test_event_hangup() {
        let event = Event::new(42, false, false, false, true);
        assert_eq!(event.token(), 42);
        assert!(event.is_hangup());
        assert!(!event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
    }

    #[test]
    fn test_event_combined_readiness() {
        let event = Event::new(42, true, false, false, true);
        assert_eq!(event.token(), 42);
        assert!(event.is_hangup());
        assert!(event.is_readable());
        assert!(!event.is_error());
        assert!(!event.is_writable());
    }

    #[test]
    fn test_event_empty_readiness() {
        let event = Event::new(42, false, false, false, false);
        assert_eq!(event.token(), 42);
        assert!(!event.is_hangup());
        assert!(!event.is_readable());
        assert!(!event.is_error());
        assert!(!event.is_writable());
    }

    #[test]
    fn test_event_all_readiness_combinations() {
        for mask in 0u8..16 {
            let readable = (mask & 0b0001) != 0;
            let writable = (mask & 0b0010) != 0;
            let error = (mask & 0b0100) != 0;
            let hangup = (mask & 0b1000) != 0;

            let event = Event::new(42, readable, writable, error, hangup);

            assert_eq!(event.token(), 42);

            assert_eq!(event.is_readable(), readable);
            assert_eq!(event.is_writable(), writable);
            assert_eq!(event.is_error(), error);
            assert_eq!(event.is_hangup(), hangup);
        }
    }

    #[test]
    fn test_event_const_evaluation() {
        const EVENT: Event = Event::new(42, true, false, true, false);
        const T1: u64 = EVENT.token();
        const IS_READABLE: bool = EVENT.is_readable();
        const IS_WRITABLE: bool = EVENT.is_writable();
        const IS_ERROR: bool = EVENT.is_error();
        const IS_HANGUP: bool = EVENT.is_hangup();

        assert_eq!(T1, 42);
        const { assert!(IS_READABLE) };
        const { assert!(!IS_WRITABLE) };
        const { assert!(IS_ERROR) };
        const { assert!(!IS_HANGUP) };
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn test_event_size() {
        let size = std::mem::size_of::<Event>();
        assert_eq!(size, 16);

        let size = std::mem::align_of::<Event>();
        assert_eq!(size, 8);
    }

    #[test]
    fn test_event_traits() {
        assert_impl_all!(Event: Send,Sync,Copy,Clone,Debug,Eq,PartialEq);
    }
}
