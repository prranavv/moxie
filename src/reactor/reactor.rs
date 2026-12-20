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
    trigger_mode::TriggerMode,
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

    pub(crate) fn register(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        mode: TriggerMode,
    ) -> io::Result<Token> {
        let token = self.token_allocator.allocate()?;
        let mut lock = self
            .registry
            .lock()
            .map_err(|_| io::Error::other("Resource registry mutex poisoned"))?;
        let resource_entry = ResourceEntry::new(token, fd.as_raw_fd(), interest, mode);
        lock.insert(resource_entry)?;
        self.epoll
            .add(fd, interest, token.as_raw(), mode)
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

        self.epoll
            .modify(fd, interest, token.as_raw(), entry.mode())?;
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
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Poll, Wake, Waker},
        time::Duration,
    };

    use crate::reactor::{
        epoll::EventBuffer,
        event::Event,
        interest::Interest,
        reactor::Reactor,
        readiness::{Direction, Readiness, ReadinessSnapshot},
        token::Token,
        token_allocator::TokenAllocator,
        trigger_mode::TriggerMode,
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

        let token = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();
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

        let token = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();
        let err = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap_err();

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

        let token = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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
            .register(
                sock1.as_fd(),
                Interest::WRITABLE | Interest::READABLE,
                TriggerMode::Level,
            )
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

        let token = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
        assert_eq!(token.as_raw(), 1);

        let token2 = r1
            .register(sock11.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();
        assert_eq!(token2.as_raw(), 2);

        let token3 = r1
            .register(
                sock111.as_fd(),
                Interest::WRITABLE | Interest::READABLE,
                TriggerMode::Level,
            )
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

        let token = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        let err = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap_err();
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

        let err = r1
            .register(file.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap_err();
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
        let token1 = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        assert_eq!(token1.as_raw(), 1);

        // Failed registration consumes token 2.
        let err = reactor
            .register(file.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap_err();

        assert_eq!(err.raw_os_error(), Some(EPERM));

        // The next registration must not reuse token 2.
        let token2 = reactor
            .register(sock2.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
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
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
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

        let token = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
        let token2 = r1
            .register(sock2.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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
        let token1 = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
        let token2 = r1
            .register(sock2.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();
        assert_eq!(token1.as_raw(), 1);

        let token2 = r1
            .register(sock11.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
        assert_eq!(token2.as_raw(), 2);

        let token3 = r1
            .register(
                sock111.as_fd(),
                Interest::WRITABLE | Interest::READABLE,
                TriggerMode::Level,
            )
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        let token2 = r1
            .register(sock11.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let result = r1.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let _event = ev.iter().next().unwrap();
        r1.deregister(sock1.as_fd(), token1).unwrap();

        let token2 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();
        r1.deregister(sock1.as_fd(), token1).unwrap();

        let token2 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
        r1.deregister(sock1.as_fd(), token1).unwrap();

        let token2 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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

        let token1 = r1
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token2 = r1
            .register(sock11.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token3 = r1
            .register(sock111.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();
        assert_eq!(token.as_raw(), 1);

        let token2 = r2
            .register(sock11.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();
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
            let token = r1
                .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
                .unwrap();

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

        let token = r1
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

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

        let token = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = reactor
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        let token2 = reactor
            .register(sock2.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token3 = reactor
            .register(
                sock3.as_fd(),
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
            )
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

        let token1 = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token2 = reactor
            .register(sock2.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token3 = reactor
            .register(sock3.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token2 = reactor
            .register(sock2.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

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

        let token = reactor
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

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

        let token = reactor
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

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

        let hangup_token = reactor
            .register(sock1.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        let error_token = reactor
            .register(writer.as_fd(), Interest::WRITABLE, TriggerMode::Level)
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

        let token1 = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token2 = reactor
            .register(sock2.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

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

        let token1 = reactor
            .register(sock1.as_fd(), Interest::WRITABLE, TriggerMode::Level)
            .unwrap();

        let token2 = reactor
            .register(sock2.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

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
    fn test_reactor_readiness_before_waker_registration() {
        let reactor = Reactor::new().unwrap();
        let mut buffer = EventBuffer::new(4).unwrap();

        let (socket, mut peer) = UnixStream::pair().unwrap();

        let token = reactor
            .register(socket.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        peer.write_all(b"HELLO").unwrap();

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::READABLE),);

        let (counter, waker) = new_counting_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &waker)
            .unwrap();

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.token(), token);
        assert_eq!(snapshot.direction(), Direction::Read);
        assert_eq!(snapshot.readiness(), Readiness::READABLE);
        assert_eq!(snapshot.generation(), 1);

        assert_eq!(wake_count(&counter), 0);

        // A Ready result must not leave a registered waker.
        assert!(!reactor.clear_waker(token, Direction::Read).unwrap());
    }

    #[test]
    fn test_reactor_waker_registration_before_readiness() {
        let reactor = Reactor::new().unwrap();
        let mut buffer = EventBuffer::new(4).unwrap();

        let (socket, mut peer) = UnixStream::pair().unwrap();

        let token = reactor
            .register(socket.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        let (counter, waker) = new_counting_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));
        assert_eq!(wake_count(&counter), 0);

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 0);
        assert_eq!(wake_count(&counter), 0);

        peer.write_all(b"HELLO").unwrap();

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 1);
        assert_eq!(wake_count(&counter), 1);

        let poll = reactor
            .poll_readiness(token, Direction::Read, &waker)
            .unwrap();

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.token(), token);
        assert_eq!(snapshot.readiness(), Readiness::READABLE);
        assert_eq!(snapshot.generation(), 1);

        // The socket remains readable because data hasn't been consumed.
        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 1);

        // The previously registered waker was consumed.
        assert_eq!(wake_count(&counter), 1);
    }

    #[test]
    fn test_reactor_directional_wake_notifications() {
        let reactor = Reactor::new().unwrap();
        let mut buffer = EventBuffer::new(4).unwrap();

        let (socket, mut peer) = UnixStream::pair().unwrap();

        let token = reactor
            .register(
                socket.as_fd(),
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
            )
            .unwrap();

        let (read_counter, read_waker) = new_counting_waker();
        let (write_counter, write_waker) = new_counting_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &read_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        let poll = reactor
            .poll_readiness(token, Direction::Write, &write_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 1);

        // Initially, only writable readiness is available.
        assert_eq!(wake_count(&read_counter), 0);
        assert_eq!(wake_count(&write_counter), 1);

        assert_eq!(reactor.readiness(token).unwrap(), Some(Readiness::WRITABLE),);

        peer.write_all(b"HELLO").unwrap();

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 1);

        assert_eq!(wake_count(&read_counter), 1);
        assert_eq!(wake_count(&write_counter), 1);

        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::READABLE.union(Readiness::WRITABLE)),
        );

        let poll = reactor
            .poll_readiness(token, Direction::Read, &read_waker)
            .unwrap();

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.readiness(), Readiness::READABLE);

        let poll = reactor
            .poll_readiness(token, Direction::Write, &write_waker)
            .unwrap();

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.readiness(), Readiness::WRITABLE);
    }

    #[test]
    fn test_reactor_terminal_events_wake_both_directions() {
        let reactor = Reactor::new().unwrap();
        let mut buffer = EventBuffer::new(4).unwrap();

        let (socket, peer) = UnixStream::pair().unwrap();
        let (reader, writer) = std::io::pipe().unwrap();

        let cases = [
            (socket.as_fd(), Readiness::HANGUP),
            (writer.as_fd(), Readiness::ERROR),
        ];

        let mut registrations = Vec::new();

        for (fd, terminal) in cases {
            let token = reactor
                .register(
                    fd,
                    Interest::READABLE | Interest::WRITABLE,
                    TriggerMode::Level,
                )
                .unwrap();

            let (read_counter, read_waker) = new_counting_waker();
            let (write_counter, write_waker) = new_counting_waker();

            let poll = reactor
                .poll_readiness(token, Direction::Read, &read_waker)
                .unwrap();

            assert!(matches!(poll, Poll::Pending));

            let poll = reactor
                .poll_readiness(token, Direction::Write, &write_waker)
                .unwrap();

            assert!(matches!(poll, Poll::Pending));

            registrations.push((
                token,
                terminal,
                read_counter,
                read_waker,
                write_counter,
                write_waker,
            ));
        }

        drop(peer);
        drop(reader);

        let count = reactor
            .poll(&mut buffer, Some(Duration::from_secs(1)))
            .unwrap();

        assert_eq!(count, 2);

        for (token, terminal, read_counter, read_waker, write_counter, write_waker) in registrations
        {
            assert_eq!(wake_count(&read_counter), 1);
            assert_eq!(wake_count(&write_counter), 1);

            let readiness = reactor.readiness(token).unwrap().unwrap();

            assert!(readiness.contains(terminal));

            let poll = reactor
                .poll_readiness(token, Direction::Read, &read_waker)
                .unwrap();

            let snapshot = expect_snapshot(poll);

            assert!(snapshot.readiness().contains(terminal));

            let poll = reactor
                .poll_readiness(token, Direction::Write, &write_waker)
                .unwrap();

            let snapshot = expect_snapshot(poll);

            assert!(snapshot.readiness().contains(terminal));
        }
    }

    #[test]
    fn test_reactor_clear_waker() {
        let reactor = Reactor::new().unwrap();
        let mut buffer = EventBuffer::new(4).unwrap();

        let (socket, mut peer) = UnixStream::pair().unwrap();

        let token = reactor
            .register(
                socket.as_fd(),
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
            )
            .unwrap();

        let (read_counter, read_waker) = new_counting_waker();
        let (write_counter, write_waker) = new_counting_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &read_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        let poll = reactor
            .poll_readiness(token, Direction::Write, &write_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        assert!(reactor.clear_waker(token, Direction::Read).unwrap());

        assert!(!reactor.clear_waker(token, Direction::Read).unwrap());

        assert!(
            !reactor
                .clear_waker(Token::from_raw(99), Direction::Read)
                .unwrap()
        );

        assert_eq!(wake_count(&read_counter), 0);
        assert_eq!(wake_count(&write_counter), 0);

        peer.write_all(b"HELLO").unwrap();

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 1);

        // The removed read waker must not be woken.
        assert_eq!(wake_count(&read_counter), 0);

        // The write waker was unaffected by clearing the read waker.
        assert_eq!(wake_count(&write_counter), 1);

        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::READABLE.union(Readiness::WRITABLE)),
        );

        assert!(!reactor.clear_waker(token, Direction::Write).unwrap());
    }

    #[test]
    fn test_reactor_deregister_wakes_pending_tasks() {
        let reactor = Reactor::new().unwrap();
        let mut buffer = EventBuffer::new(4).unwrap();

        let (socket, _peer) = UnixStream::pair().unwrap();

        let token = reactor
            .register(
                socket.as_fd(),
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
            )
            .unwrap();

        let (read_counter, read_waker) = new_counting_waker();
        let (write_counter, write_waker) = new_counting_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &read_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        let poll = reactor
            .poll_readiness(token, Direction::Write, &write_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        reactor.deregister(socket.as_fd(), token).unwrap();

        assert_eq!(wake_count(&read_counter), 1);
        assert_eq!(wake_count(&write_counter), 1);

        assert!(reactor.lookup(token).unwrap().is_none());
        assert!(reactor.readiness(token).unwrap().is_none());

        let err = reactor
            .poll_readiness(token, Direction::Read, &read_waker)
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        let err = reactor
            .poll_readiness(token, Direction::Write, &write_waker)
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        assert!(!reactor.clear_waker(token, Direction::Read).unwrap());

        assert!(!reactor.clear_waker(token, Direction::Write).unwrap());

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 0);

        assert_eq!(wake_count(&read_counter), 1);
        assert_eq!(wake_count(&write_counter), 1);
    }

    #[test]
    fn test_reactor_failed_deregister_preserves_wakers() {
        let reactor = Reactor::new().unwrap();

        let (socket, peer) = UnixStream::pair().unwrap();

        let interest = Interest::READABLE | Interest::WRITABLE;

        let token = reactor
            .register(socket.as_fd(), interest, TriggerMode::Level)
            .unwrap();

        let (read_counter, read_waker) = new_counting_waker();
        let (write_counter, write_waker) = new_counting_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &read_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        let poll = reactor
            .poll_readiness(token, Direction::Write, &write_waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        // Unknown token.
        let err = reactor
            .deregister(socket.as_fd(), Token::from_raw(99))
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        // Descriptor mismatch.
        let err = reactor.deregister(peer.as_fd(), token).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        // Deliberately create a kernel/registry inconsistency.
        reactor.epoll.delete(socket.as_fd()).unwrap();

        let err = reactor.deregister(socket.as_fd(), token).unwrap_err();

        assert_eq!(err.raw_os_error(), Some(libc::ENOENT));

        assert_eq!(wake_count(&read_counter), 0);
        assert_eq!(wake_count(&write_counter), 0);

        assert_eq!(
            reactor.lookup(token).unwrap(),
            Some((socket.as_raw_fd(), interest)),
        );

        // Restore kernel state.
        reactor
            .epoll
            .add(socket.as_fd(), interest, token.as_raw(), TriggerMode::Level)
            .unwrap();

        // Successful deregistration should still find both wakers.
        reactor.deregister(socket.as_fd(), token).unwrap();

        assert_eq!(wake_count(&read_counter), 1);
        assert_eq!(wake_count(&write_counter), 1);

        assert!(reactor.lookup(token).unwrap().is_none());
    }

    struct LockCheckingWaker {
        reactor: std::sync::Weak<Reactor>,
        wakes: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
        violations: Arc<AtomicUsize>,
    }

    impl LockCheckingWaker {
        fn check_lock(&self) {
            if let Some(reactor) = self.reactor.upgrade() {
                let available = reactor.registry.try_lock().is_ok();

                if !available {
                    self.violations.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    impl Wake for LockCheckingWaker {
        fn wake(self: Arc<Self>) {
            self.check_lock();

            self.wakes.fetch_add(1, Ordering::Relaxed);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.check_lock();

            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Drop for LockCheckingWaker {
        fn drop(&mut self) {
            self.check_lock();

            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn test_reactor_waker_callbacks_outside_registry_lock() {
        let reactor = Arc::new(Reactor::new().unwrap());

        let mut buffer = EventBuffer::new(4).unwrap();

        let (socket, mut peer) = UnixStream::pair().unwrap();

        let token = reactor
            .register(socket.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        let wakes = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let violations = Arc::new(AtomicUsize::new(0));

        let make_waker = || {
            Waker::from(Arc::new(LockCheckingWaker {
                reactor: Arc::downgrade(&reactor),
                wakes: wakes.clone(),
                drops: drops.clone(),
                violations: violations.clone(),
            }))
        };

        // Register the first waker.
        let first = make_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &first)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        drop(first);

        assert_eq!(drops.load(Ordering::Relaxed), 0);

        // Replace the first waker.
        let second = make_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &second)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        drop(second);

        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert_eq!(violations.load(Ordering::Relaxed), 0);

        // Clear the second waker.
        assert!(reactor.clear_waker(token, Direction::Read).unwrap());

        assert_eq!(drops.load(Ordering::Relaxed), 2);
        assert_eq!(wakes.load(Ordering::Relaxed), 0);
        assert_eq!(violations.load(Ordering::Relaxed), 0);

        // Register a third waker.
        let third = make_waker();

        let poll = reactor
            .poll_readiness(token, Direction::Read, &third)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        drop(third);

        // Trigger a real readiness notification.
        peer.write_all(b"HELLO").unwrap();

        let count = reactor.poll(&mut buffer, Some(Duration::ZERO)).unwrap();

        assert_eq!(count, 1);

        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(drops.load(Ordering::Relaxed), 3);
        assert_eq!(violations.load(Ordering::Relaxed), 0);

        // Test the deregistration wake path independently.
        let (socket2, _peer2) = UnixStream::pair().unwrap();

        let token2 = reactor
            .register(socket2.as_fd(), Interest::READABLE, TriggerMode::Level)
            .unwrap();

        let fourth = make_waker();

        let poll = reactor
            .poll_readiness(token2, Direction::Read, &fourth)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        drop(fourth);

        reactor.deregister(socket2.as_fd(), token2).unwrap();

        assert_eq!(wakes.load(Ordering::Relaxed), 2);
        assert_eq!(drops.load(Ordering::Relaxed), 4);
        assert_eq!(violations.load(Ordering::Relaxed), 0);

        reactor.deregister(socket.as_fd(), token).unwrap();
    }

    #[test]
    fn test_reactor_reregister_preserves_trigger_mode() {
        for mode in [TriggerMode::Level, TriggerMode::Edge] {
            let reactor = Reactor::new().unwrap();
            let mut ev = EventBuffer::new(4).unwrap();

            let (sock1, _peer1) = UnixStream::pair().unwrap();
            sock1.set_nonblocking(true).unwrap();

            let token = reactor
                .register(sock1.as_fd(), Interest::READABLE, mode)
                .unwrap();

            {
                let registry = reactor.registry.lock().unwrap();
                let entry = registry.get(token).unwrap();

                assert_eq!(entry.mode(), mode);
                assert_eq!(entry.interest(), Interest::READABLE);
            }

            // Modify interest without changing the triggering mode.
            reactor
                .reregister(sock1.as_fd(), Interest::WRITABLE, token)
                .unwrap();

            {
                let registry = reactor.registry.lock().unwrap();
                let entry = registry.get(token).unwrap();

                assert_eq!(registry.len(), 1);
                assert_eq!(entry.mode(), mode);
                assert_eq!(entry.interest(), Interest::WRITABLE);
                assert_eq!(entry.token(), token);
                assert_eq!(entry.fd(), sock1.as_raw_fd());
            }

            let result = reactor
                .poll(&mut ev, Some(Duration::ZERO))
                .unwrap();

            assert_eq!(result, 1);
            assert_eq!(ev.len(), 1);

            let event = ev.iter().next().unwrap();

            assert_eq!(event.token(), token.as_raw());
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_error());
            assert!(!event.is_hangup());

            let expected = match mode {
                TriggerMode::Level => 1,
                TriggerMode::Edge => 0,
            };

            for _ in 0..3 {
                let result = reactor
                    .poll(&mut ev, Some(Duration::ZERO))
                    .unwrap();

                assert_eq!(result, expected);
                assert_eq!(ev.len(), expected);

                for event in ev.iter() {
                    assert_eq!(event.token(), token.as_raw());
                    assert!(!event.is_readable());
                    assert!(event.is_writable());
                    assert!(!event.is_error());
                    assert!(!event.is_hangup());
                }
            }

            reactor.deregister(sock1.as_fd(), token).unwrap();
        }
    }

    #[test]
    fn test_edge_triggered_cached_readiness_survives_partial_read() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1, mut peer1) = UnixStream::pair().unwrap();
        sock1.set_nonblocking(true).unwrap();

        let token = reactor
            .register(
                sock1.as_fd(),
                Interest::READABLE,
                TriggerMode::Edge,
            )
            .unwrap();

        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::EMPTY)
        );

        peer1.write_all(b"HELLO").unwrap();

        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let waker = Waker::noop();

        let poll = reactor
            .poll_readiness(token, Direction::Read, waker)
            .unwrap();

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.token(), token);
        assert_eq!(snapshot.direction(), Direction::Read);
        assert_eq!(snapshot.readiness(), Readiness::READABLE);
        assert_eq!(snapshot.generation(), 1);

        // Partially consume the available data.
        let mut buf = [0_u8; 2];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HE");

        // Edge-triggered epoll produces no additional notification.
        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 0);
        assert!(ev.is_empty());

        // Cached readiness must still be available.
        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::READABLE)
        );

        let poll = reactor
            .poll_readiness(token, Direction::Read, waker)
            .unwrap();

        let snapshot2 = expect_snapshot(poll);

        assert_eq!(snapshot2.token(), token);
        assert_eq!(snapshot2.direction(), Direction::Read);
        assert_eq!(snapshot2.readiness(), Readiness::READABLE);

        // No new event means the generation remains unchanged.
        assert_eq!(snapshot2.generation(), snapshot.generation());

        // Consume the remaining data.
        let mut buf = [0_u8; 3];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"LLO");

        // Cached readiness remains until explicitly cleared.
        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::READABLE)
        );

        reactor.deregister(sock1.as_fd(), token).unwrap();
    }

    #[test]
    fn test_edge_triggered_clear_readiness_and_rewake() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1, mut peer1) = UnixStream::pair().unwrap();
        sock1.set_nonblocking(true).unwrap();

        let token = reactor
            .register(
                sock1.as_fd(),
                Interest::READABLE,
                TriggerMode::Edge,
            )
            .unwrap();

        let (counter, waker) = new_counting_waker();

        peer1.write_all(b"HELLO").unwrap();

        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let poll = reactor
            .poll_readiness(token, Direction::Read, &waker)
            .unwrap();

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.token(), token);
        assert_eq!(snapshot.direction(), Direction::Read);
        assert_eq!(snapshot.readiness(), Readiness::READABLE);
        assert_eq!(snapshot.generation(), 1);

        assert_eq!(wake_count(&counter), 0);

        // Drain the receive buffer.
        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");

        // Confirm that the socket is no longer readable.
        let err = sock1.read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        // Clear the previously observed readiness.
        assert!(
            reactor.clear_readiness_if_current(snapshot).unwrap()
        );

        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::EMPTY)
        );

        // Register the waker while waiting for new data.
        let poll = reactor
            .poll_readiness(token, Direction::Read, &waker)
            .unwrap();

        assert!(matches!(poll, Poll::Pending));

        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 0);
        assert!(ev.is_empty());
        assert_eq!(wake_count(&counter), 0);

        // Generate a new readiness notification.
        peer1.write_all(b"WORLD").unwrap();

        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);
        assert_eq!(wake_count(&counter), 1);

        let poll = reactor
            .poll_readiness(token, Direction::Read, &waker)
            .unwrap();

        let new_snapshot = expect_snapshot(poll);

        assert_eq!(new_snapshot.token(), token);
        assert_eq!(new_snapshot.direction(), Direction::Read);
        assert_eq!(new_snapshot.readiness(), Readiness::READABLE);
        assert_eq!(new_snapshot.generation(), 2);

        sock1.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"WORLD");

        // Verify that no registered waker remained after notification.
        assert!(
            !reactor.clear_waker(token, Direction::Read).unwrap()
        );

        reactor.deregister(sock1.as_fd(), token).unwrap();

        assert_eq!(wake_count(&counter), 1);
    }

    #[test]
    fn test_edge_triggered_stale_snapshot_preserves_readiness() {
        let reactor = Reactor::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1, mut peer1) = UnixStream::pair().unwrap();
        sock1.set_nonblocking(true).unwrap();

        let token = reactor
            .register(
                sock1.as_fd(),
                Interest::READABLE,
                TriggerMode::Edge,
            )
            .unwrap();

        let waker = Waker::noop();

        peer1.write_all(b"HELLO").unwrap();

        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let poll = reactor
            .poll_readiness(token, Direction::Read, waker)
            .unwrap();

        let old_snapshot = expect_snapshot(poll);

        assert_eq!(old_snapshot.token(), token);
        assert_eq!(old_snapshot.direction(), Direction::Read);
        assert_eq!(old_snapshot.readiness(), Readiness::READABLE);
        assert_eq!(old_snapshot.generation(), 1);

        // Drain the first batch of data.
        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");

        let err = sock1.read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        // Deliberately delay clearing the cached readiness.
        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::READABLE)
        );

        // A newer notification arrives before the old snapshot
        // is used to clear readiness.
        peer1.write_all(b"WORLD").unwrap();

        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let poll = reactor
            .poll_readiness(token, Direction::Read, waker)
            .unwrap();

        let new_snapshot = expect_snapshot(poll);

        assert_eq!(new_snapshot.token(), token);
        assert_eq!(new_snapshot.direction(), Direction::Read);
        assert_eq!(new_snapshot.readiness(), Readiness::READABLE);
        assert_eq!(new_snapshot.generation(), 2);

        // The old snapshot must not clear the newer notification.
        assert!(
            !reactor.clear_readiness_if_current(old_snapshot).unwrap()
        );

        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::READABLE)
        );

        // Verify that the current generation remains unchanged.
        let poll = reactor
            .poll_readiness(token, Direction::Read, waker)
            .unwrap();

        let snapshot = expect_snapshot(poll);

        assert_eq!(snapshot.generation(), new_snapshot.generation());
        assert_eq!(snapshot.readiness(), Readiness::READABLE);

        // Drain the second batch of data.
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"WORLD");

        let err = sock1.read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        // The current snapshot can successfully clear readiness.
        assert!(
            reactor.clear_readiness_if_current(new_snapshot).unwrap()
        );

        assert_eq!(
            reactor.readiness(token).unwrap(),
            Some(Readiness::EMPTY)
        );

        let result = reactor
            .poll(&mut ev, Some(Duration::ZERO))
            .unwrap();

        assert_eq!(result, 0);
        assert!(ev.is_empty());

        reactor.deregister(sock1.as_fd(), token).unwrap();
    }
}
