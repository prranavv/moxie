use std::{
    io,
    os::fd::{AsRawFd, BorrowedFd, RawFd},
    sync::Mutex,
    task::{Poll, Waker},
    time::Duration,
};

use crate::reactor::{
    epoll::{Epoll, EventBuffer},
    interest::Interest,
    readiness::{Direction, Readiness, ReadinessSnapshot},
    resource_entry::ResourceEntry,
    resource_registry::ResourceRegistry,
    token::Token,
    token_allocator::TokenAllocator,
};

pub(crate) struct Reactor {
    epoll: Epoll,
    token_allocator: TokenAllocator,
    registry: Mutex<ResourceRegistry>,
}

impl Reactor {
    pub(crate) fn new() -> io::Result<Self> {
        let epoll = Epoll::new()?;
        let token_allocator = TokenAllocator::new();
        let registry = Mutex::new(ResourceRegistry::new());
        Ok(Self {
            epoll,
            token_allocator,
            registry,
        })
    }

    pub(crate) fn register(&self, fd: BorrowedFd<'_>, interest: Interest) -> io::Result<Token> {
        let token = self.token_allocator.allocate()?;
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        let resource_entry = ResourceEntry::new(token, fd.as_raw_fd(), interest);
        lock.insert(resource_entry)?;
        self.epoll
            .add(fd, interest, token.as_raw())
            .inspect_err(|_| {
                let _ = lock.remove(token);
            })?;
        Ok(token)
    }

    pub(crate) fn reregister(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        token: Token,
    ) -> io::Result<()> {
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        let entry = lock.get(token).ok_or(io::ErrorKind::NotFound)?;
        if entry.fd() != fd.as_raw_fd() {
            return Err(io::ErrorKind::InvalidInput.into());
        }

        self.epoll.modify(fd, interest, token.as_raw())?;
        lock.set_interest(token, interest)?;
        Ok(())
    }

    pub(crate) fn deregister(&self, fd: BorrowedFd<'_>, token: Token) -> io::Result<()> {
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        let entry = lock.get(token).ok_or(io::ErrorKind::NotFound)?;
        if entry.fd() != fd.as_raw_fd() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.epoll.delete(fd)?;
        let mut removed = lock.remove(token).expect("Validated resource must exist");
        drop(lock);
        let (read, write) = removed.take_all_wakers();
        if let Some(r) = read {
            r.wake();
        }
        if let Some(w) = write {
            w.wake();
        }
        Ok(())
    }

    pub(crate) fn lookup(&self, token: Token) -> io::Result<Option<(RawFd, Interest)>> {
        let lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        Ok(lock.get(token).map(|entry| (entry.fd(), entry.interest())))
    }

    pub(crate) fn process_events(&self, buffer: &EventBuffer) -> io::Result<usize> {
        let mut wakers = Vec::new();
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        let mut event_counter = 0;

        let mut iter = buffer.iter();

        while let Some(event) = iter.next() {
            let token = Token::from_raw(event.token());
            let readiness = Readiness::from_event(&event);
            if let Some((r, w)) = lock.process_event(token, readiness) {
                event_counter += 1;
                if let Some(waker) = r {
                    wakers.push(waker);
                }

                if let Some(waker) = w {
                    wakers.push(waker);
                }
            }
        }
        drop(lock);
        for v in wakers {
            v.wake();
        }
        Ok(event_counter)
    }

    pub(crate) fn poll(
        &self,
        buffer: &mut EventBuffer,
        timeout: Option<Duration>,
    ) -> io::Result<usize> {
        self.epoll.wait(buffer, timeout)?;
        self.process_events(buffer)
    }

    pub(crate) fn readiness(&self, token: Token) -> io::Result<Option<Readiness>> {
        let lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        Ok(lock.readiness(token))
    }

    pub(crate) fn clear_readiness(&self, token: Token, readiness: Readiness) -> io::Result<bool> {
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        Ok(lock.clear_readiness(token, readiness))
    }

    pub(crate) fn poll_readiness(
        &self,
        token: Token,
        direction: Direction,
        waker: &Waker,
    ) -> io::Result<Poll<ReadinessSnapshot>> {
        let clone_waker = waker.clone();
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;

        let (poll, previous) = lock.poll_readiness(token, direction, clone_waker);
        drop(lock);
        drop(previous);

        match poll {
            Some(p) => return Ok(p),
            None => return Err(io::ErrorKind::NotFound.into()),
        }
    }

    pub(crate) fn clear_readiness_if_current(
        &self,
        snapshot: ReadinessSnapshot,
    ) -> io::Result<bool> {
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        Ok(lock.clear_readiness_if_current(snapshot))
    }

    pub(crate) fn clear_waker(&self, token: Token, direction: Direction) -> io::Result<bool> {
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;

        let waker = lock.take_waker(token, direction);
        drop(lock);

        if let None = waker {
            return Ok(false);
        }
        let waker = waker.unwrap();
        drop(waker);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        fs::File,
        io::{self, Read, Write},
        os::{
            fd::{AsFd, AsRawFd},
            unix::net::UnixStream,
        },
        time::Duration,
    };

    use crate::reactor::{
        epoll::EventBuffer, event::Event, interest::Interest, reactor::Reactor,
        readiness::Readiness, token::Token, token_allocator::TokenAllocator,
    };
    use libc::{EEXIST, ENOENT, EPERM};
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

        let token = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        assert_eq!(token.as_raw(), 1);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token));

            let entry = registry.get(token).unwrap();

            assert_eq!(entry.token(), token);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), token.as_raw());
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

        let token = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();
        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        r1.reregister(sock1.as_fd(), Interest::WRITABLE, token)
            .unwrap();

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token));

            let entry = registry.get(token).unwrap();

            assert_eq!(entry.token(), token);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), token.as_raw());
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

        let token = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 1);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token));
        }

        r1.deregister(sock1.as_fd(), token).unwrap();

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 0);
            assert!(registry.is_empty());
            assert!(!registry.contains(token));
            assert!(registry.get(token).is_none());
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.iter().next(), None);
    }

    #[test]
    fn test_reactor_registration_errors() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let (sock3, _sock4) = UnixStream::pair().unwrap();

        let token = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();
        let err = r1.register(sock1.as_fd(), Interest::READABLE).unwrap_err();

        assert_eq!(err.raw_os_error(), Some(EEXIST));

        let err = r1
            .reregister(sock3.as_fd(), Interest::WRITABLE, token)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), None);

        let err = r1.deregister(sock3.as_fd(), token).unwrap_err();
        assert_eq!(err.raw_os_error(), None);
    }

    #[test]
    fn test_reactor_registration_lifecycle() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, mut sock2) = UnixStream::pair().unwrap();

        let token = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        assert_eq!(
            r1.lookup(token).unwrap(),
            Some((sock1.as_raw_fd(), Interest::WRITABLE))
        );

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), token.as_raw());
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.reregister(sock1.as_fd(), Interest::READABLE, token)
            .unwrap();

        assert_eq!(
            r1.lookup(token).unwrap(),
            Some((sock1.as_raw_fd(), Interest::READABLE))
        );

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        sock2.write_all(b"HELLO").unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), token.as_raw());
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.deregister(sock1.as_fd(), token).unwrap();
        assert!(r1.lookup(token).unwrap().is_none());

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        let token2 = r1
            .register(sock1.as_fd(), Interest::WRITABLE | Interest::READABLE)
            .unwrap();

        assert_ne!(token, token2);
        assert!(r1.lookup(token).unwrap().is_none());

        assert_eq!(
            r1.lookup(token2).unwrap(),
            Some((sock1.as_raw_fd(), Interest::WRITABLE | Interest::READABLE))
        );

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), token2.as_raw());
        assert!(event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.deregister(sock1.as_fd(), token2).unwrap();

        assert!(r1.lookup(token).unwrap().is_none());
        assert!(r1.lookup(token2).unwrap().is_none());
        assert!(r1.registry.lock().unwrap().is_empty());

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);
        assert!(ev.is_empty());
        assert!(ev.iter().next().is_none());
    }

    #[test]
    fn test_reactor_register_multiple() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let (sock11, mut sock22) = UnixStream::pair().unwrap();
        let (sock111, mut sock222) = UnixStream::pair().unwrap();

        let token = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        assert_eq!(token.as_raw(), 1);

        let token2 = r1.register(sock11.as_fd(), Interest::READABLE).unwrap();
        assert_eq!(token2.as_raw(), 2);

        let token3 = r1
            .register(sock111.as_fd(), Interest::WRITABLE | Interest::READABLE)
            .unwrap();
        assert_eq!(token3.as_raw(), 3);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 3);
            assert!(registry.contains(token));
            assert!(registry.contains(token2));
            assert!(registry.contains(token3));

            let entry = registry.get(token).unwrap();

            assert_eq!(entry.token(), token);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock11.as_raw_fd());
            assert_eq!(entry.interest(), Interest::READABLE);

            let entry = registry.get(token3).unwrap();

            assert_eq!(entry.token(), token3);
            assert_eq!(entry.fd(), sock111.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE | Interest::READABLE);
        }
        sock22.write_all(b"HELLO").unwrap();
        sock222.write_all(b"HELLO").unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 3);

        let mut tokens = vec![];
        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        tokens.push(event.token());

        let event = iter.next().unwrap();
        tokens.push(event.token());
        assert!(event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let event = iter.next().unwrap();
        tokens.push(event.token());
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        tokens.sort_unstable();

        assert_eq!(tokens, vec![1, 2, 3])
    }

    #[test]
    fn test_reactor_register_duplicate_fd() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, mut sock2) = UnixStream::pair().unwrap();

        let token = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();

        let err = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(EEXIST));

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token));

            let entry = registry.get(token).unwrap();

            assert_eq!(entry.token(), token);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::READABLE);
        }

        sock2.write_all(b"HELLO").unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_reactor_register_unsupported_fd() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let file = File::open(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml")).unwrap();

        let err = r1.register(file.as_fd(), Interest::READABLE).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(EPERM));

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 0);
            assert!(registry.is_empty());
            assert!(!registry.contains(Token::from_raw(1)));
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
    }

    #[test]
    fn test_reactor_token_consumption_after_failure() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();
        let (sock2, _peer2) = UnixStream::pair().unwrap();

        let file = File::open(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml")).unwrap();

        // First successful registration.
        let token1 = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        assert_eq!(token1.as_raw(), 1);

        // Failed registration consumes token 2.
        let err = reactor
            .register(file.as_fd(), Interest::READABLE)
            .unwrap_err();

        assert_eq!(err.raw_os_error(), Some(EPERM));

        // The next registration must not reuse token 2.
        let token2 = reactor.register(sock2.as_fd(), Interest::WRITABLE).unwrap();

        assert_eq!(token2.as_raw(), 3);

        // Verify registry consistency.
        {
            let registry = reactor.registry.lock().unwrap();

            assert_eq!(registry.len(), 2);
            assert!(registry.contains(token1));
            assert!(registry.contains(token2));
            assert!(!registry.contains(Token::from_raw(2)));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock2.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        // Verify kernel state.
        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 2);
        assert_eq!(ev.len(), 2);

        let mut tokens = Vec::new();

        for event in ev.iter() {
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());

            tokens.push(event.token());
        }

        tokens.sort_unstable();
        assert_eq!(tokens, vec![1, 3]);
    }

    #[test]
    fn test_reactor_token_exhaustion() {
        let mut reactor = Reactor::new().unwrap();
        reactor.token_allocator = TokenAllocator::exhausted_for_test();

        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();

        let err = reactor
            .register(sock1.as_fd(), Interest::WRITABLE)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        {
            let registry = reactor.registry.lock().unwrap();

            assert_eq!(registry.len(), 0);
            assert!(registry.is_empty());
            assert!(!registry.contains(Token::from_raw(1)));
        }

        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
    }

    #[test]
    fn test_reactor_register_poisoned_registry() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();
        let result = std::panic::catch_unwind(|| {
            let _guard = reactor.registry.lock().unwrap();
            panic!("Intentional mutex poisoning");
        });

        assert!(result.is_err());
        assert!(reactor.registry.is_poisoned());

        let err = reactor
            .register(sock1.as_fd(), Interest::WRITABLE)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);

        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        assert!(reactor.registry.is_poisoned());

        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);
        assert!(ev.is_empty());
        assert!(ev.iter().next().is_none());
    }

    #[test]
    fn test_reactor_deregister_unknown_token() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        let err = r1
            .deregister(sock1.as_fd(), Token::from_raw(99))
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        let lock = r1.registry.lock().unwrap();
        assert!(lock.contains(token));

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(lock.len(), 1);
    }

    #[test]
    fn test_reactor_deregister_descriptor_mismatch() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        let token2 = r1.register(sock2.as_fd(), Interest::WRITABLE).unwrap();

        let err = r1.deregister(sock2.as_fd(), token1).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 2);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock2.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 2);

        assert_eq!(ev.len(), 2);

        let mut tokens = Vec::new();

        for event in ev.iter() {
            assert!(event.is_writable());
            assert!(!event.is_readable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());

            tokens.push(event.token());
        }

        tokens.sort_unstable();
        assert_eq!(tokens, vec![token1.as_raw(), token2.as_raw()]);
    }

    #[test]
    fn test_reactor_deregister_twice() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        r1.deregister(sock1.as_fd(), token1).unwrap();

        let err = r1.deregister(sock1.as_fd(), token1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 0);
            assert!(registry.is_empty());
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
    }

    #[test]
    fn test_reactor_deregister_kernel_failure() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        r1.epoll.delete(sock1.as_fd()).unwrap();

        let err = r1.deregister(sock1.as_fd(), token1).unwrap_err();

        assert_eq!(err.raw_os_error(), Some(ENOENT));

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
    }

    #[test]
    fn test_reactor_deregister_poisoned_registry() {
        let reactor = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let token1 = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = std::panic::catch_unwind(|| {
            let _guard = reactor.registry.lock().unwrap();
            panic!("Intentional mutex poisoning");
        });

        assert!(result.is_err());
        assert!(reactor.registry.is_poisoned());

        let err = reactor.deregister(sock1.as_fd(), token1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);

        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        assert!(reactor.registry.is_poisoned());

        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert_eq!(event.token(), token1.as_raw());
        assert!(event.is_writable());
        assert!(!event.is_readable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        assert!(iter.next().is_none());
    }

    #[test]
    fn test_reactor_reregister_combined_interest() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, mut sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();

        sock2.write_all(b"HELLO").unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.reregister(
            sock1.as_fd(),
            Interest::READABLE | Interest::WRITABLE,
            token1,
        )
        .unwrap();

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::READABLE | Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_reactor_reregister_same_interest() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        r1.reregister(sock1.as_fd(), Interest::WRITABLE, token1)
            .unwrap();

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_reactor_reregister_unknown_token() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        let err = r1
            .reregister(sock1.as_fd(), Interest::READABLE, Token::from_raw(99))
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_reactor_reregister_descriptor_mismatch() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        let token2 = r1.register(sock2.as_fd(), Interest::WRITABLE).unwrap();

        let err = r1
            .reregister(sock2.as_fd(), Interest::READABLE, token1)
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 2);
            assert!(registry.contains(token1));
            assert!(registry.contains(token2));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock2.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        // Verify kernel state.
        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 2);
        assert_eq!(ev.len(), 2);

        let mut tokens = Vec::new();

        for event in ev.iter() {
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());

            tokens.push(event.token());
        }

        tokens.sort_unstable();
        assert_eq!(tokens, vec![1, 2]);
    }

    #[test]
    fn test_reactor_reregister_kernel_failure() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        r1.epoll.delete(sock1.as_fd()).unwrap();

        let err = r1
            .reregister(sock1.as_fd(), Interest::READABLE, token1)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT));

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
    }

    #[test]
    fn test_reactor_reregister_poisoned_registry() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = std::panic::catch_unwind(|| {
            let _guard = r1.registry.lock().unwrap();
            panic!("Intentional mutex poisoning");
        });

        assert!(result.is_err());
        assert!(r1.registry.is_poisoned());

        let err = r1
            .reregister(sock1.as_fd(), Interest::READABLE, token1)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);

        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        assert!(r1.registry.is_poisoned());

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_reactor_lookup_existing() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }
    }

    #[test]
    fn test_reactor_lookup_unknown_token() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.lookup(Token::from_raw(0)).unwrap();
        assert_eq!(result, None);
        let result = r1.lookup(Token::from_raw(99)).unwrap();
        assert_eq!(result, None);
        let result = r1.lookup(Token::from_raw(u64::MAX)).unwrap();
        assert_eq!(result, None);

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }
    }

    #[test]
    fn test_reactor_lookup_multiple() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let (sock11, _sock22) = UnixStream::pair().unwrap();
        let (sock111, _sock222) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();
        assert_eq!(token1.as_raw(), 1);

        let token2 = r1.register(sock11.as_fd(), Interest::WRITABLE).unwrap();
        assert_eq!(token2.as_raw(), 2);

        let token3 = r1
            .register(sock111.as_fd(), Interest::WRITABLE | Interest::READABLE)
            .unwrap();
        assert_eq!(token3.as_raw(), 3);

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::READABLE)));

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, Some((sock11.as_raw_fd(), Interest::WRITABLE)));

        let result = r1.lookup(token3).unwrap();
        assert_eq!(
            result,
            Some((sock111.as_raw_fd(), Interest::WRITABLE | Interest::READABLE))
        );

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 3);
            assert!(registry.contains(token1));
            assert!(registry.contains(token2));
            assert!(registry.contains(token3));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::READABLE);

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock11.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);

            let entry = registry.get(token3).unwrap();

            assert_eq!(entry.token(), token3);
            assert_eq!(entry.fd(), sock111.as_raw_fd());
            assert_eq!(entry.interest(), Interest::READABLE | Interest::WRITABLE);
        }
    }

    #[test]
    fn test_reactor_lookup_after_reregister() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::READABLE)));

        r1.reregister(sock1.as_fd(), Interest::WRITABLE, token1)
            .unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        r1.reregister(
            sock1.as_fd(),
            Interest::WRITABLE | Interest::READABLE,
            token1,
        )
        .unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(
            result,
            Some((sock1.as_raw_fd(), Interest::WRITABLE | Interest::READABLE))
        );

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token1));

            let entry = registry.get(token1).unwrap();

            assert_eq!(entry.token(), token1);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE | Interest::READABLE);
        }
    }

    #[test]
    fn test_reactor_lookup_after_deregister() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let (sock11, _sock22) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();

        let token2 = r1.register(sock11.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::READABLE)));

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, Some((sock11.as_raw_fd(), Interest::WRITABLE)));

        r1.deregister(sock1.as_fd(), token1).unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, None);

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, Some((sock11.as_raw_fd(), Interest::WRITABLE)));

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token2));

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock11.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }

        r1.deregister(sock11.as_fd(), token2).unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, None);

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_reactor_lookup_poisoned_registry() {
        let r1 = Reactor::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = std::panic::catch_unwind(|| {
            let _guard = r1.registry.lock().unwrap();
            panic!("Intentional mutex poisoning");
        });

        assert!(result.is_err());
        assert!(r1.registry.is_poisoned());

        let err = r1.lookup(token1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);

        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        assert!(r1.registry.is_poisoned());

        let err = r1.lookup(Token::from_raw(111)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);

        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        assert!(r1.registry.is_poisoned());
    }

    #[test]
    fn test_stale_event_after_deregistration() {
        let r1 = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();
        assert_eq!(event.token(), token1.as_raw());
        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        r1.deregister(sock1.as_fd(), token1).unwrap();

        let result = r1.lookup(Token::from_raw(event.token())).unwrap();
        assert_eq!(result, None);

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 0);
        }
    }

    #[test]
    fn test_stale_event_after_reregistration() {
        let r1 = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let _event = ev.iter().next().unwrap();
        r1.deregister(sock1.as_fd(), token1).unwrap();

        let token2 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        assert_ne!(token1, token2);

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();
        assert_eq!(event.token(), token2.as_raw());

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token2));

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }
    }

    #[test]
    fn test_reregister_with_stale_token() {
        let r1 = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();
        r1.deregister(sock1.as_fd(), token1).unwrap();

        let token2 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        assert_ne!(token1, token2);

        let err = r1
            .reregister(sock1.as_fd(), Interest::READABLE, token1)
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::NotFound.into());

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, None);

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();
        assert_eq!(event.token(), token2.as_raw());

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token2));

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }
    }

    #[test]
    fn test_deregister_with_stale_token() {
        let r1 = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        r1.deregister(sock1.as_fd(), token1).unwrap();

        let token2 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();
        assert_ne!(token1, token2);

        let err = r1.deregister(sock1.as_fd(), token1).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::NotFound.into());

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, None);

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();
        assert_eq!(event.token(), token2.as_raw());

        {
            let registry = r1.registry.lock().unwrap();

            assert_eq!(registry.len(), 1);
            assert!(registry.contains(token2));

            let entry = registry.get(token2).unwrap();

            assert_eq!(entry.token(), token2);
            assert_eq!(entry.fd(), sock1.as_raw_fd());
            assert_eq!(entry.interest(), Interest::WRITABLE);
        }
        assert!(event.is_writable());
        assert!(!event.is_readable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());
    }

    #[test]
    fn test_mixed_valid_and_stale_events() {
        let r1 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let (sock11, _sock22) = UnixStream::pair().unwrap();
        let (sock111, _sock222) = UnixStream::pair().unwrap();

        let token1 = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let token2 = r1.register(sock11.as_fd(), Interest::WRITABLE).unwrap();

        let token3 = r1.register(sock111.as_fd(), Interest::WRITABLE).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 3);
        assert_eq!(ev.len(), 3);

        r1.deregister(sock11.as_fd(), token2).unwrap();

        let result = r1.lookup(token1).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::WRITABLE)));

        let result = r1.lookup(token2).unwrap();
        assert_eq!(result, None);

        let result = r1.lookup(token3).unwrap();
        assert_eq!(result, Some((sock111.as_raw_fd(), Interest::WRITABLE)));

        let mut valid_tokens = Vec::new();
        let mut stale_tokens = Vec::new();

        assert_eq!(ev.len(), 3);
        for event in ev.iter() {
            let token = Token::from_raw(event.token());

            match r1.lookup(token).unwrap() {
                Some(_) => valid_tokens.push(token.as_raw()),
                None => stale_tokens.push(token.as_raw()),
            }
        }
        valid_tokens.sort_unstable();

        assert_eq!(valid_tokens, vec![token1.as_raw(), token3.as_raw()]);

        assert_eq!(stale_tokens, vec![token2.as_raw()]);

        let registry = r1.registry.lock().unwrap();
        assert_eq!(registry.len(), 2);
        assert!(!registry.contains(token2));
    }

    #[test]
    fn test_independent_reactor_registries() {
        let r1 = Reactor::new().unwrap();
        let r2 = Reactor::new().unwrap();

        let mut ev = EventBuffer::new(4).unwrap();
        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let (sock11, _sock22) = UnixStream::pair().unwrap();

        let token = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();
        assert_eq!(token.as_raw(), 1);

        let token2 = r2.register(sock11.as_fd(), Interest::WRITABLE).unwrap();
        assert_eq!(token2.as_raw(), 1);

        let result = r1.lookup(token).unwrap();
        assert_eq!(result, Some((sock1.as_raw_fd(), Interest::READABLE)));

        let result = r2.lookup(token2).unwrap();
        assert_eq!(result, Some((sock11.as_raw_fd(), Interest::WRITABLE)));

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        let result = r2.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        r1.reregister(sock1.as_fd(), Interest::WRITABLE, token)
            .unwrap();

        let result = r2.lookup(token2).unwrap();
        assert_eq!(result, Some((sock11.as_raw_fd(), Interest::WRITABLE)));

        r1.deregister(sock1.as_fd(), token).unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        let result = r2.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert!(r1.lookup(token).unwrap().is_none());
        assert!(r1.registry.lock().unwrap().is_empty());

        assert_eq!(
            r2.lookup(token2).unwrap(),
            Some((sock11.as_raw_fd(), Interest::WRITABLE))
        );

        assert_eq!(r2.registry.lock().unwrap().len(), 1);
    }

    #[test]
    fn test_repeated_registration_lifecycles() {
        let r1 = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let mut tokens: HashSet<Token> = HashSet::new();

        for _ in 0..100 {
            // Register the descriptor.
            let token = r1.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

            // Verify token uniqueness.
            assert!(tokens.insert(token));

            // Verify registry metadata.
            assert_eq!(
                r1.lookup(token).unwrap(),
                Some((sock1.as_raw_fd(), Interest::WRITABLE))
            );

            assert_eq!(r1.registry.lock().unwrap().len(), 1);

            // Verify kernel registration.
            let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

            assert_eq!(result, 1);
            assert_eq!(ev.len(), 1);

            let event = ev.iter().next().unwrap();

            assert_eq!(event.token(), token.as_raw());
            assert!(event.is_writable());
            assert!(!event.is_readable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());

            // Deregister the descriptor.
            r1.deregister(sock1.as_fd(), token).unwrap();

            // Verify registry cleanup.
            assert!(r1.lookup(token).unwrap().is_none());
            assert!(r1.registry.lock().unwrap().is_empty());

            // Verify kernel cleanup.
            let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

            assert_eq!(result, 0);
            assert!(ev.is_empty());
            assert!(ev.iter().next().is_none());
        }

        // Verify that all allocated tokens are unique.
        assert_eq!(tokens.len(), 100);

        // Verify that every previous token is stale.
        for token in tokens {
            assert!(r1.lookup(token).unwrap().is_none());
        }

        assert!(r1.registry.lock().unwrap().is_empty());
    }

    #[test]
    fn test_reactor_preserves_fd_ownership() {
        let r1 = Reactor::new().unwrap();

        let (mut sock1, mut sock2) = UnixStream::pair().unwrap();

        let token = r1.register(sock1.as_fd(), Interest::READABLE).unwrap();

        assert_eq!(
            r1.lookup(token).unwrap(),
            Some((sock1.as_raw_fd(), Interest::READABLE))
        );

        drop(r1);

        sock1
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();

        sock2.write_all(b"HELLO").unwrap();

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO")
    }

    #[test]
    fn test_reactor_readiness_access() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        let token = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let unknown = Token::from_raw(99);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::EMPTY));
        assert_eq!(reactor.readiness(unknown).unwrap(), None);

        assert!(
            !reactor
                .clear_readiness(unknown, Readiness::READABLE)
                .unwrap()
        );

        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::WRITABLE));

        assert!(reactor.clear_readiness(token, Readiness::WRITABLE).unwrap());

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::EMPTY));

        assert_eq!(
            reactor.lookup(token).unwrap(),
            Some((sock1.as_raw_fd(), Interest::WRITABLE))
        );

        reactor.deregister(sock1.as_fd(), token).unwrap();

        assert_eq!(reactor.readiness(token).unwrap(), None);

        assert!(!reactor.clear_readiness(token, Readiness::WRITABLE).unwrap());
    }

    #[test]
    fn test_reactor_process_multiple_events() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, mut peer1) = UnixStream::pair().unwrap();
        let (sock2, _peer2) = UnixStream::pair().unwrap();
        let (sock3, mut peer3) = UnixStream::pair().unwrap();

        let token1 = reactor.register(sock1.as_fd(), Interest::READABLE).unwrap();

        let token2 = reactor.register(sock2.as_fd(), Interest::WRITABLE).unwrap();

        let token3 = reactor
            .register(sock3.as_fd(), Interest::READABLE | Interest::WRITABLE)
            .unwrap();

        peer1.write_all(b"HELLO").unwrap();
        peer3.write_all(b"HELLO").unwrap();

        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 3);
        assert_eq!(ev.len(), 3);

        // Retrieving kernel events alone must not update cached readiness.
        for token in [token1, token2, token3] {
            assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::EMPTY));
        }

        let original_events: Vec<Event> = ev.iter().collect();

        let processed = reactor.process_events(&ev).unwrap();

        assert_eq!(processed, 3);

        assert_eq!(
            reactor.readiness(token1).unwrap(),
            Some(Readiness::READABLE)
        );

        assert_eq!(
            reactor.readiness(token2).unwrap(),
            Some(Readiness::WRITABLE)
        );

        assert_eq!(
            reactor.readiness(token3).unwrap(),
            Some(Readiness::READABLE.union(Readiness::WRITABLE))
        );

        // Verify that processing did not modify the event buffer.
        assert_eq!(ev.len(), 3);
        assert_eq!(ev.iter().collect::<Vec<Event>>(), original_events);

        assert_eq!(reactor.registry.lock().unwrap().len(), 3);
    }

    #[test]
    fn test_reactor_process_mixed_valid_and_stale_events() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();
        let (sock2, _peer2) = UnixStream::pair().unwrap();
        let (sock3, _peer3) = UnixStream::pair().unwrap();

        let token1 = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let token2 = reactor.register(sock2.as_fd(), Interest::WRITABLE).unwrap();

        let token3 = reactor.register(sock3.as_fd(), Interest::WRITABLE).unwrap();

        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 3);
        assert_eq!(ev.len(), 3);

        // Make the second buffered event stale.
        reactor.deregister(sock2.as_fd(), token2).unwrap();

        let processed = reactor.process_events(&ev).unwrap();

        assert_eq!(processed, 2);

        assert_eq!(
            reactor.readiness(token1).unwrap(),
            Some(Readiness::WRITABLE)
        );

        assert_eq!(reactor.readiness(token2).unwrap(), None);

        assert_eq!(
            reactor.readiness(token3).unwrap(),
            Some(Readiness::WRITABLE)
        );

        assert_eq!(ev.len(), 3);

        let registry = reactor.registry.lock().unwrap();

        assert_eq!(registry.len(), 2);
        assert!(!registry.contains(token2));
    }

    #[test]
    fn test_reactor_process_empty_and_stale_buffers() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();
        let (sock2, _peer2) = UnixStream::pair().unwrap();

        let token1 = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let token2 = reactor.register(sock2.as_fd(), Interest::WRITABLE).unwrap();

        // Empty buffer.
        assert!(ev.is_empty());
        assert_eq!(reactor.process_events(&ev).unwrap(), 0);

        assert_eq!(reactor.readiness(token1).unwrap(), Some(Readiness::EMPTY));

        assert_eq!(reactor.readiness(token2).unwrap(), Some(Readiness::EMPTY));

        // Populate the buffer.
        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 2);

        // Make every buffered event stale.
        reactor.deregister(sock1.as_fd(), token1).unwrap();
        reactor.deregister(sock2.as_fd(), token2).unwrap();

        assert_eq!(reactor.process_events(&ev).unwrap(), 0);

        assert_eq!(ev.len(), 2);

        assert_eq!(reactor.readiness(token1).unwrap(), None);
        assert_eq!(reactor.readiness(token2).unwrap(), None);

        assert!(reactor.registry.lock().unwrap().is_empty());
    }

    #[test]
    fn test_reactor_process_events_poisoned_registry() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();

        let token = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let result = reactor.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::EMPTY));

        let result = std::panic::catch_unwind(|| {
            let _guard = reactor.registry.lock().unwrap();
            panic!("Intentional mutex poisoning");
        });

        assert!(result.is_err());
        assert!(reactor.registry.is_poisoned());

        let err = reactor.process_events(&ev).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::Other);

        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        assert!(reactor.registry.is_poisoned());
        assert_eq!(ev.len(), 1);

        // Inspect the poisoned registry only for testing.
        let registry = reactor
            .registry
            .lock()
            .unwrap_or_else(|err| err.into_inner());

        assert_eq!(registry.len(), 1);
        assert_eq!(registry.readiness(token), Some(Readiness::EMPTY));
    }

    #[test]
    fn test_reactor_poll_readiness_accumulation() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, mut sock2) = UnixStream::pair().unwrap();

        let token = reactor.register(sock1.as_fd(), Interest::READABLE).unwrap();

        sock2.write_all(b"HELLO").unwrap();

        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::READABLE));

        reactor
            .reregister(sock1.as_fd(), Interest::WRITABLE, token)
            .unwrap();

        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), token.as_raw());
        assert!(event.is_writable());
        assert!(!event.is_readable());

        // Previously cached readable readiness must be preserved.
        let expected = Readiness::READABLE.union(Readiness::WRITABLE);

        assert_eq!(reactor.readiness(token).unwrap(), Some(expected));

        // Repeated processing remains idempotent.
        assert_eq!(reactor.process_events(&ev).unwrap(), 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(expected));

        assert_eq!(reactor.registry.lock().unwrap().len(), 1);
    }

    #[test]
    fn test_reactor_readiness_persistence_and_clearing() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1, mut sock2) = UnixStream::pair().unwrap();

        sock1.set_nonblocking(true).unwrap();

        let token = reactor.register(sock1.as_fd(), Interest::READABLE).unwrap();

        sock2.write_all(b"HELLO").unwrap();

        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::READABLE));

        // Consume the available data.
        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");

        // The kernel no longer reports readability.
        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 0);

        assert!(ev.is_empty());

        // Cached readiness persists until explicitly cleared.
        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::READABLE));

        let err = sock1.read(&mut buf).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        assert!(reactor.clear_readiness(token, Readiness::READABLE).unwrap());

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::EMPTY));

        // New data restores readiness.
        sock2.write_all(b"WORLD").unwrap();

        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::READABLE));
    }

    #[test]
    fn test_reactor_poll_error_and_hangup() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, sock2) = UnixStream::pair().unwrap();
        let (reader, writer) = std::io::pipe().unwrap();

        let hangup_token = reactor.register(sock1.as_fd(), Interest::READABLE).unwrap();

        let error_token = reactor
            .register(writer.as_fd(), Interest::WRITABLE)
            .unwrap();

        // Generate hangup on the socket.
        drop(sock2);

        // Generate error readiness on the pipe writer.
        drop(reader);

        let processed = reactor.poll(&mut ev, Some(Duration::from_secs(1))).unwrap();

        assert_eq!(processed, 2);

        let hangup_readiness = reactor.readiness(hangup_token).unwrap().unwrap();

        let error_readiness = reactor.readiness(error_token).unwrap().unwrap();

        assert!(hangup_readiness.is_hangup());
        assert!(error_readiness.is_error());

        // Every reported flag must be reflected in cached readiness.
        for event in ev.iter() {
            let token = Token::from_raw(event.token());

            assert_eq!(
                reactor.readiness(token).unwrap(),
                Some(Readiness::from_event(&event))
            );
        }

        assert_eq!(reactor.registry.lock().unwrap().len(), 2);
    }

    #[test]
    fn test_reactor_poll_invalid_timeout() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();
        let (sock2, mut peer2) = UnixStream::pair().unwrap();

        let token1 = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let token2 = reactor.register(sock2.as_fd(), Interest::READABLE).unwrap();

        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 1);

        assert_eq!(
            reactor.readiness(token1).unwrap(),
            Some(Readiness::WRITABLE)
        );

        assert_eq!(reactor.readiness(token2).unwrap(), Some(Readiness::EMPTY));

        // Make the second resource readable.
        peer2.write_all(b"HELLO").unwrap();

        let err = reactor.poll(&mut ev, Some(Duration::MAX)).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        // Existing cached readiness must not change.
        assert_eq!(
            reactor.readiness(token1).unwrap(),
            Some(Readiness::WRITABLE)
        );

        // The failed poll must not process new readiness.
        assert_eq!(reactor.readiness(token2).unwrap(), Some(Readiness::EMPTY));

        assert!(ev.is_empty());
        assert!(ev.iter().next().is_none());

        assert_eq!(reactor.registry.lock().unwrap().len(), 2);
    }

    #[test]
    fn test_reactor_readiness_poisoned_registry() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1, _peer1) = UnixStream::pair().unwrap();
        let (sock2, mut peer2) = UnixStream::pair().unwrap();

        let token1 = reactor.register(sock1.as_fd(), Interest::WRITABLE).unwrap();

        let token2 = reactor.register(sock2.as_fd(), Interest::READABLE).unwrap();

        assert_eq!(reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap(), 1);

        let result = std::panic::catch_unwind(|| {
            let _guard = reactor.registry.lock().unwrap();
            panic!("Intentional mutex poisoning");
        });

        assert!(result.is_err());
        assert!(reactor.registry.is_poisoned());

        // Readiness lookup must fail.
        let err = reactor.readiness(token1).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        // Readiness clearing must fail.
        let err = reactor
            .clear_readiness(token1, Readiness::WRITABLE)
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        // Make another resource ready.
        peer2.write_all(b"HELLO").unwrap();

        // Polling must fail during event processing.
        let err = reactor.poll(&mut ev, Some(Duration::ZERO)).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(err.to_string(), "Resource registry mutex poisoned");

        assert!(reactor.registry.is_poisoned());

        // Verify that cached readiness was not modified.
        let registry = reactor
            .registry
            .lock()
            .unwrap_or_else(|err| err.into_inner());

        assert_eq!(registry.readiness(token1), Some(Readiness::WRITABLE));

        assert_eq!(registry.readiness(token2), Some(Readiness::EMPTY));

        assert_eq!(registry.len(), 2);
    }
}
