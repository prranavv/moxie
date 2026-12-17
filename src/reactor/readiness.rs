#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Readiness(u8);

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
}
