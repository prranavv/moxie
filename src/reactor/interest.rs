use std::ops::BitOr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Interest(u8);

impl Interest {
    pub(crate) const READABLE: Self = Self(0b0000_0001);
    pub(crate) const WRITABLE: Self = Self(0b0000_0010);

    pub(crate) const fn is_readable(self) -> bool {
        let flags = self.0;
        (flags & Self::READABLE.0) != 0
    }

    pub(crate) const fn is_writable(self) -> bool {
        let flags = self.0;
        (flags & Self::WRITABLE.0) != 0
    }

    pub(crate) const fn add(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl BitOr for Interest {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        self.add(rhs)
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use static_assertions::assert_impl_all;

    use crate::reactor::interest::Interest;

    #[test]
    fn test_readable_interest() {
        let readable = Interest::READABLE;
        assert!(readable.is_readable());
        assert!(!readable.is_writable());
    }

    #[test]
    fn test_writable_interest() {
        let writable = Interest::WRITABLE;

        assert!(writable.is_writable());
        assert!(!writable.is_readable())
    }

    #[test]
    fn test_distinct_interests() {
        let readable = Interest::READABLE;
        let writable = Interest::WRITABLE;
        assert_ne!(readable, writable)
    }

    #[test]
    fn test_combined_interests() {
        let readable = Interest::READABLE;
        let writable = Interest::WRITABLE;
        let combined = readable.add(writable);
        assert!(combined.is_readable());
        assert!(combined.is_writable());

        assert_ne!(combined, readable);
        assert_ne!(combined, writable);
    }

    #[test]
    fn test_interest_add_commutativity() {
        let readable = Interest::READABLE;
        let writable = Interest::WRITABLE;
        let combined = readable.add(writable);
        let combined2 = writable.add(readable);

        assert_eq!(combined, combined2);
    }

    #[test]
    fn test_interest_add_idempotence() {
        let readable = Interest::READABLE;
        let writable = Interest::WRITABLE;
        let combined = readable.add(readable);
        assert!(combined.is_readable());
        let combined2 = writable.add(writable);
        assert!(combined2.is_writable());
        assert_eq!(combined, readable);
        assert_eq!(combined2, writable);

        let c = combined.add(combined2);
        let c2 = c.add(c);
        assert_eq!(c, c2)
    }

    #[test]
    fn test_interest_add_associativity() {
        let a = Interest::READABLE;
        let b = Interest::WRITABLE;
        let c = Interest::READABLE;

        let x = (a.add(b)).add(c);
        let y = a.add(b.add(c));

        assert_eq!(x, y);
    }

    #[test]
    fn test_interest_bitor() {
        let readable = Interest::READABLE;
        let writable = Interest::WRITABLE;
        let combined = readable | writable;

        assert!(combined.is_readable());
        assert!(combined.is_writable());

        let combined2 = writable.add(readable);

        assert_eq!(combined, combined2)
    }

    #[test]
    fn test_interest_const_evaluation() {
        const COMBINED: Interest = Interest::READABLE.add(Interest::WRITABLE);
        const IS_READABLE: bool = COMBINED.is_readable();
        const IS_WRITABLE: bool = COMBINED.is_writable();

        const { assert!(IS_READABLE) };
        const { assert!(IS_WRITABLE) };
    }

    #[test]
    fn test_interest_size() {
        let size = std::mem::size_of::<Interest>();
        assert_eq!(size, 1);

        let size = std::mem::align_of::<Interest>();
        assert_eq!(size, 1);
    }

    #[test]
    fn test_interest_traits() {
        assert_impl_all!(Interest: Send,Sync,Clone,Copy,Debug,Eq,PartialEq);
    }
}
