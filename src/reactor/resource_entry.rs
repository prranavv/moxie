use std::os::fd::RawFd;

use crate::reactor::{interest::Interest, readiness::Readiness, token::Token};

pub(crate) struct ResourceEntry {
    token: Token,
    fd: RawFd,
    interest: Interest,
    readiness: Readiness,
}

impl ResourceEntry {
    pub(crate) const fn new(token: Token, fd: RawFd, interest: Interest) -> Self {
        Self {
            token,
            fd,
            interest,
            readiness: Readiness::EMPTY,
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
    }

    pub(crate) fn clear_readiness(&mut self, readiness: Readiness) {
        self.readiness = self.readiness.remove(readiness);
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
}
