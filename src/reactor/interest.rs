use std::ops::BitOr;

#[derive(Debug,Clone, Copy, PartialEq, Eq)]
pub(crate) struct Interest(u8);

impl Interest{
    pub(crate) const READABLE:Self = Self(0b0000_0001);
    pub(crate) const WRITABLE:Self = Self(0b0000_0010);

    pub(crate) const fn is_readable(self) -> bool {
        let flags = self.0;
        (flags & Self::READABLE.0)!=0
    }

    pub(crate) const fn is_writable(self) -> bool {
        let flags = self.0;
        (flags & Self::WRITABLE.0)!=0
    }
    
    pub(crate) const fn add(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl BitOr for Interest{
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        self.add(rhs)
    }
}