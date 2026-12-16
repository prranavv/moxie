use std::{io, os::fd::BorrowedFd};

use crate::reactor::{epoll::Epoll, interest::Interest};

pub(crate) struct Reactor {
    epoll: Epoll,
}

impl Reactor {
    pub(crate) fn new() -> io::Result<Self> {
        let epoll = Epoll::new()?;
        Ok(Self { epoll })
    }

    pub(crate) fn register(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        token: u64,
    ) -> io::Result<()> {
        self.epoll.add(fd, interest, token)
    }

    pub(crate) fn reregister(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        token: u64,
    ) -> io::Result<()> {
        self.epoll.modify(fd, interest, token)
    }

    pub(crate) fn deregister(&self, fd: BorrowedFd<'_>) -> io::Result<()> {
        self.epoll.delete(fd)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::Write,
        os::{fd::AsFd, unix::net::UnixStream},
        time::Duration,
    };

    use crate::reactor::{epoll::EventBuffer, interest::Interest, reactor::Reactor};
    use libc::{EEXIST, ENOENT};
    use static_assertions::assert_impl_all;

    #[test]
    fn test_reactor_traits() {
        assert_impl_all!(Reactor: Send, Sync);
    }

    #[test]
    fn test_reactor_creation() {
        let _reactor = Reactor::new().unwrap();
    }

    #[test]
    fn test_independent_reactor_instances() {
        let r1 = Reactor::new().unwrap();
        let r2 = Reactor::new().unwrap();
        drop(r1);

        let mut ev = EventBuffer::new(4).unwrap();
        let result = r2.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0)
    }

    #[test]
    fn test_reactor_register() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        r1.register(sock1.as_fd(), Interest::WRITABLE, 42).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_reactor_reregister() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        r1.register(sock1.as_fd(), Interest::READABLE, 42).unwrap();
        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        r1.reregister(sock1.as_fd(), Interest::WRITABLE, 99)
            .unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_reactor_deregister() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        r1.register(sock1.as_fd(), Interest::WRITABLE, 42).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.deregister(sock1.as_fd()).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.iter().next(), None);
    }

    #[test]
    fn test_reactor_registration_errors() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let (sock3, _sock4) = UnixStream::pair().unwrap();

        r1.register(sock1.as_fd(), Interest::READABLE, 42).unwrap();
        let err = r1
            .register(sock1.as_fd(), Interest::READABLE, 42)
            .unwrap_err();

        assert_eq!(err.raw_os_error(), Some(EEXIST));

        let err = r1
            .reregister(sock3.as_fd(), Interest::WRITABLE, 44)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT));

        let err = r1.deregister(sock3.as_fd()).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT));
    }

    #[test]
    fn test_reactor_registration_lifecycle() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, mut sock2) = UnixStream::pair().unwrap();

        r1.register(sock1.as_fd(), Interest::WRITABLE, 42).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.reregister(sock1.as_fd(), Interest::READABLE, 99)
            .unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        sock2.write_all(b"HELLO").unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.deregister(sock1.as_fd()).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        r1.register(sock1.as_fd(), Interest::WRITABLE | Interest::READABLE, 100)
            .unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 100);
        assert!(event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);
    }
}
