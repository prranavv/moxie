use std::{
    io,
    mem::MaybeUninit,
    os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd},
    time::{Duration, Instant},
};

use libc::{
    EINTR, EPOLL_CLOEXEC, EPOLL_CTL_ADD, EPOLL_CTL_DEL, EPOLL_CTL_MOD, EPOLLERR, EPOLLET, EPOLLHUP,
    EPOLLIN, EPOLLOUT,
};

use crate::reactor::{event::Event, interest::Interest, trigger_mode::TriggerMode};

pub(crate) struct Epoll {
    fd: OwnedFd,
}

/// Reusable storage for events returned by epoll_wait.
///
/// Invariants:
/// - raw_events.len() is non-zero.
/// - raw_events.len() is within the supported epoll event limit.
/// - len <= raw_events.len().
/// - Every slot in raw_events[0..len] is initialized.
/// - Slots outside the initialized prefix must not be read.
pub(crate) struct EventBuffer {
    raw_events: Vec<MaybeUninit<libc::epoll_event>>,
    len: usize,
}

const fn to_epoll_events(interest: Interest, mode: TriggerMode) -> u32 {
    let mut bitmask: u32 = 0;
    if interest.is_readable() {
        bitmask = bitmask | EPOLLIN as u32;
    };
    if interest.is_writable() {
        bitmask = bitmask | EPOLLOUT as u32;
    }
    match mode {
        TriggerMode::Edge => bitmask = bitmask | EPOLLET as u32,
        TriggerMode::Level => {}
    }
    bitmask
}

const fn from_epoll_event(event: libc::epoll_event) -> Event {
    let flags = event.events;
    let readable = (flags & EPOLLIN as u32) != 0;
    let writable = (flags & EPOLLOUT as u32) != 0;
    let error = (flags & EPOLLERR as u32) != 0;
    let hangup = (flags & EPOLLHUP as u32) != 0;

    let token = event.u64;
    Event::new(token, readable, writable, error, hangup)
}

fn to_epoll_timeout(timeout: Option<Duration>) -> io::Result<i32> {
    if timeout.is_none() {
        return Ok(-1);
    }
    let t = timeout.unwrap();
    if t.is_zero() {
        return Ok(0);
    }
    let nano = t.as_nanos();
    let milli = nano.div_ceil(1_000_000);
    if milli > i32::MAX as u128 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(milli as i32)
}

impl EventBuffer {
    pub(crate) fn new(capacity: usize) -> io::Result<Self> {
        if capacity == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if capacity > i32::MAX as usize / size_of::<libc::epoll_event>() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut v = Vec::with_capacity(capacity);
        v.resize_with(capacity, MaybeUninit::uninit);

        Ok(Self {
            raw_events: v,
            len: 0,
        })
    }

    pub(crate) fn capacity(&self) -> usize {
        self.raw_events.len()
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn clear(&mut self) {
        self.len = 0;
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = Event> + '_ {
        self.raw_events[..self.len].iter().map(|slot| {
            // SAFETY: All slots within 0..self.len contain
            // initialized native events. epoll_event is Copy,
            // so reading it repeatedly is safe.
            let event = unsafe { slot.assume_init_read() };
            from_epoll_event(event)
        })
    }
}

impl Epoll {
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: EPOLL_CLOEXEC is a valid flag, and
        // epoll_create1 does not require any pointers.
        let fd = unsafe { libc::epoll_create1(EPOLL_CLOEXEC) };
        if fd == -1 {
            return Err(io::Error::last_os_error());
        }

        // SAFETY: epoll_create1 succeeded and returned
        // a valid, newly owned file descriptor.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        Ok(Self { fd: owned })
    }

    pub(crate) fn add(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        token: u64,
        mode: TriggerMode,
    ) -> io::Result<()> {
        let bitmask = to_epoll_events(interest, mode);
        let mut event = libc::epoll_event {
            events: bitmask,
            u64: token,
        };

        // SAFETY: self.fd is an OwnedFd and fd is a BorrowedFd,
        // ensuring both descriptors remain valid during the call.
        // event is initialized and its pointer is valid for the
        // duration of the syscall.
        let result = unsafe {
            libc::epoll_ctl(
                self.fd.as_raw_fd(),
                EPOLL_CTL_ADD,
                fd.as_raw_fd(),
                &mut event,
            )
        };
        if result == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub(crate) fn modify(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        token: u64,
        mode: TriggerMode,
    ) -> io::Result<()> {
        let bitmask = to_epoll_events(interest, mode);
        let mut event = libc::epoll_event {
            events: bitmask,
            u64: token,
        };

        // SAFETY: self.fd is an OwnedFd and fd is a BorrowedFd,
        // ensuring both descriptors remain valid during the call.
        // event is initialized and its pointer is valid for the
        // duration of the syscall.
        let result = unsafe {
            libc::epoll_ctl(
                self.fd.as_raw_fd(),
                EPOLL_CTL_MOD,
                fd.as_raw_fd(),
                &mut event,
            )
        };
        if result == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub(crate) fn delete(&self, fd: BorrowedFd<'_>) -> io::Result<()> {
        // SAFETY: self.fd is an OwnedFd and fd is a BorrowedFd,
        // ensuring both descriptors remain valid during the call.
        // EPOLL_CTL_DEL ignores the event argument, so passing
        // a null pointer is permitted on modern Linux.
        let result = unsafe {
            libc::epoll_ctl(
                self.fd.as_raw_fd(),
                EPOLL_CTL_DEL,
                fd.as_raw_fd(),
                std::ptr::null_mut(),
            )
        };
        if result == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub(crate) fn wait(
        &self,
        buffer: &mut EventBuffer,
        timeout: Option<Duration>,
    ) -> io::Result<usize> {
        buffer.clear();

        let mut t = to_epoll_timeout(timeout)?;

        let start = Instant::now();

        let ptr = buffer.raw_events.as_mut_ptr().cast::<libc::epoll_event>();
        let max_event_count = buffer.capacity() as i32;

        loop {
            // SAFETY:
            // - self.fd owns a valid epoll descriptor.
            // - ptr points to writable storage for max_event_count events.
            // - MaybeUninit<epoll_event> has the same size and alignment
            //   as epoll_event.
            // - The mutable buffer borrow prevents conflicting access
            //   during the syscall.
            let result = unsafe { libc::epoll_wait(self.fd.as_raw_fd(), ptr, max_event_count, t) };
            if result == -1 {
                let err = io::Error::last_os_error();
                let e = err.raw_os_error();
                if matches!(e, Some(EINTR)) {
                    if let Some(duration) = timeout {
                        let remaining = duration.saturating_sub(start.elapsed());

                        if remaining.is_zero() {
                            return Ok(0);
                        }

                        t = to_epoll_timeout(Some(remaining))?;
                    }

                    continue;
                }
                return Err(err);
            }
            buffer.len = result as usize;
            return Ok(result as usize);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        io::{self, Read, Write},
        ops::Div,
        os::{
            fd::{AsFd, AsRawFd},
            unix::net::UnixStream,
        },
        time::{Duration, Instant},
    };

    use libc::{
        EEXIST, EINVAL, ENOENT, EPERM, EPOLLERR, EPOLLET, EPOLLHUP, EPOLLIN, EPOLLOUT, EPOLLPRI,
        EPOLLRDHUP, F_GETFD, FD_CLOEXEC,
    };
    use static_assertions::{assert_impl_all, assert_not_impl_any};

    use crate::reactor::{
        epoll::{Epoll, EventBuffer, from_epoll_event, to_epoll_events, to_epoll_timeout},
        event::Event,
        interest::Interest,
        trigger_mode::TriggerMode,
    };

    #[test]
    fn test_epoll_creation() {
        let epoll = Epoll::new().unwrap();
        assert!(epoll.fd.as_raw_fd() >= 0);

        let flags = unsafe { libc::fcntl(epoll.fd.as_raw_fd(), F_GETFD) };
        assert_ne!(flags, -1);

        let enabled = (flags & FD_CLOEXEC) != 0;

        assert!(enabled)
    }

    #[test]
    fn test_independent_epoll_instances() {
        let e1 = Epoll::new().unwrap();
        let e2 = Epoll::new().unwrap();

        assert_ne!(e1.fd.as_raw_fd(), e2.fd.as_raw_fd());

        drop(e1);

        let flags = unsafe { libc::fcntl(e2.fd.as_raw_fd(), F_GETFD) };
        assert_ne!(flags, -1);
    }

    #[test]
    fn test_epoll_send_sync() {
        assert_impl_all!(Epoll: Send, Sync);
    }

    #[test]
    fn test_add_valid_fd() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
    }

    #[test]
    fn test_readable_to_epoll_events() {
        let interest = Interest::READABLE;
        let x = to_epoll_events(interest, TriggerMode::Level);

        assert_eq!(x, EPOLLIN as u32)
    }

    #[test]
    fn test_writable_to_epoll_events() {
        let interest = Interest::WRITABLE;
        let x = to_epoll_events(interest, TriggerMode::Level);

        assert_eq!(x, EPOLLOUT as u32)
    }

    #[test]
    fn test_combined_to_epoll_events() {
        let readable = Interest::READABLE;
        let writable = Interest::WRITABLE;
        let combined = readable | writable;
        let x = to_epoll_events(combined, TriggerMode::Level);
        let y = EPOLLIN | EPOLLOUT;
        assert_eq!(x, y as u32);
    }

    #[test]
    fn test_epoll_event_readable() {
        let event = libc::epoll_event {
            events: EPOLLIN as u32,
            u64: 42,
        };

        let e = from_epoll_event(event);
        assert!(e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());
    }

    #[test]
    fn test_epoll_event_writable() {
        let event = libc::epoll_event {
            events: EPOLLOUT as u32,
            u64: 42,
        };

        let e = from_epoll_event(event);
        assert!(!e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(!e.is_error());
        assert!(e.is_writable());
        assert!(!e.is_hangup());
    }

    #[test]
    fn test_epoll_event_error() {
        let event = libc::epoll_event {
            events: EPOLLERR as u32,
            u64: 42,
        };

        let e = from_epoll_event(event);
        assert!(!e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());
    }

    #[test]
    fn test_epoll_event_hangup() {
        let event = libc::epoll_event {
            events: EPOLLHUP as u32,
            u64: 42,
        };

        let e = from_epoll_event(event);
        assert!(!e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(e.is_hangup());
    }

    #[test]
    fn test_epoll_event_combined() {
        let event = libc::epoll_event {
            events: EPOLLIN as u32 | EPOLLOUT as u32 | EPOLLHUP as u32,
            u64: 42,
        };

        let e = from_epoll_event(event);
        assert!(e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(!e.is_error());
        assert!(e.is_writable());
        assert!(e.is_hangup());
    }

    #[test]
    fn test_epoll_event_empty() {
        let event = libc::epoll_event { events: 0, u64: 42 };

        let e = from_epoll_event(event);
        assert!(!e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());
    }

    #[test]
    fn test_epoll_event_unsupported_flags() {
        let event = libc::epoll_event {
            events: (EPOLLPRI | EPOLLRDHUP) as u32,
            u64: 42,
        };

        let e = from_epoll_event(event);
        assert!(!e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());

        let event = libc::epoll_event {
            events: (EPOLLPRI | EPOLLRDHUP | EPOLLIN) as u32,
            u64: 42,
        };

        let e = from_epoll_event(event);
        assert!(e.is_readable());
        assert_eq!(e.token(), 42);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());
    }

    #[test]
    fn test_epoll_event_token_preservation() {
        let event = libc::epoll_event {
            events: EPOLLIN as u32,
            u64: u64::MIN,
        };

        let e = from_epoll_event(event);
        assert!(e.is_readable());
        assert_eq!(e.token(), u64::MIN);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());

        let event = libc::epoll_event {
            events: EPOLLIN as u32,
            u64: u64::MAX,
        };

        let e = from_epoll_event(event);
        assert!(e.is_readable());
        assert_eq!(e.token(), u64::MAX);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());

        let event = libc::epoll_event {
            events: EPOLLIN as u32,
            u64: (u32::MAX) as u64 + 1,
        };

        let e = from_epoll_event(event);
        assert!(e.is_readable());
        assert_eq!(e.token(), (u32::MAX) as u64 + 1);

        assert!(!e.is_error());
        assert!(!e.is_writable());
        assert!(!e.is_hangup());
    }

    #[test]
    fn test_add_writable_interest() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();
    }

    #[test]
    fn test_add_combined_interests() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(
            sock1.as_fd(),
            Interest::WRITABLE | Interest::READABLE,
            42,
            TriggerMode::Level,
        )
        .unwrap();
    }

    #[test]
    fn test_add_duplicate_fd() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        let err = e
            .add(sock1.as_fd(), Interest::WRITABLE, 99, TriggerMode::Level)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(EEXIST))
    }

    #[test]
    fn test_add_unsupported_fd() {
        let e = Epoll::new().unwrap();
        let file = std::fs::File::open(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml")).unwrap();
        let err = e
            .add(file.as_fd(), Interest::READABLE, 99, TriggerMode::Level)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(EPERM))
    }

    #[test]
    fn test_add_multiple_fds() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();
        let (sock3, _sock33) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 1, TriggerMode::Level)
            .unwrap();
        e.add(sock2.as_fd(), Interest::WRITABLE, 2, TriggerMode::Level)
            .unwrap();
        e.add(
            sock3.as_fd(),
            Interest::WRITABLE | Interest::READABLE,
            3,
            TriggerMode::Level,
        )
        .unwrap();
    }

    #[test]
    fn test_add_preserves_fd_ownership() {
        let e = Epoll::new().unwrap();

        let (mut sock1, mut sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        drop(e);

        sock2.write_all(b"HELLO").unwrap();

        sock1
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");
    }

    #[test]
    fn test_add_self_registration() {
        let e = Epoll::new().unwrap();
        let d = e.fd.as_fd();

        let err = e
            .add(d, Interest::READABLE, 99, TriggerMode::Level)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(EINVAL))
    }

    #[test]
    fn test_modify_readable_to_writable() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        e.modify(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();
    }

    #[test]
    fn test_modify_combined_interests() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        e.modify(
            sock1.as_fd(),
            Interest::WRITABLE | Interest::READABLE,
            42,
            TriggerMode::Level,
        )
        .unwrap();
    }

    #[test]
    fn test_modify_token() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        e.modify(sock1.as_fd(), Interest::READABLE, 99, TriggerMode::Level)
            .unwrap();
    }

    #[test]
    fn test_modify_multiple_times() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        e.modify(sock1.as_fd(), Interest::WRITABLE, 43, TriggerMode::Level)
            .unwrap();
        e.modify(
            sock1.as_fd(),
            Interest::WRITABLE | Interest::READABLE,
            44,
            TriggerMode::Level,
        )
        .unwrap();
        e.modify(sock1.as_fd(), Interest::READABLE, 45, TriggerMode::Level)
            .unwrap();
    }

    #[test]
    fn test_modify_unregistered_fd() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let err = e
            .modify(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT))
    }

    #[test]
    fn test_modify_preserves_fd_ownership() {
        let e = Epoll::new().unwrap();

        let (mut sock1, mut sock2) = UnixStream::pair().unwrap();
        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        e.modify(
            sock1.as_fd(),
            Interest::WRITABLE | Interest::READABLE,
            44,
            TriggerMode::Level,
        )
        .unwrap();
        drop(e);

        sock1
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();

        sock2.write_all(b"HELLO").unwrap();

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");
    }

    #[test]
    fn test_delete_registered_fd() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        e.delete(sock1.as_fd()).unwrap();
    }

    #[test]
    fn test_delete_unregistered_fd() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        let err = e.delete(sock1.as_fd()).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT))
    }

    #[test]
    fn test_delete_same_fd_twice() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        e.delete(sock1.as_fd()).unwrap();

        let err = e.delete(sock1.as_fd()).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT))
    }

    #[test]
    fn test_add_after_delete() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        e.delete(sock1.as_fd()).unwrap();

        e.add(sock1.as_fd(), Interest::WRITABLE, 99, TriggerMode::Level)
            .unwrap();
    }

    #[test]
    fn test_delete_one_of_multiple_fds() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();
        let (sock3, _sock33) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 1, TriggerMode::Level)
            .unwrap();
        e.add(sock2.as_fd(), Interest::READABLE, 2, TriggerMode::Level)
            .unwrap();
        e.add(sock3.as_fd(), Interest::READABLE, 3, TriggerMode::Level)
            .unwrap();

        e.delete(sock2.as_fd()).unwrap();

        e.modify(sock1.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap();
        e.modify(sock3.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap();
        let err = e
            .modify(sock2.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT))
    }

    #[test]
    fn test_modify_after_delete() {
        let e = Epoll::new().unwrap();

        let (sock1, _sock2) = UnixStream::pair().unwrap();
        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        e.delete(sock1.as_fd()).unwrap();

        let err = e
            .modify(sock1.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(ENOENT))
    }

    #[test]
    fn test_delete_preserves_fd_ownership() {
        let e = Epoll::new().unwrap();

        let (mut sock1, mut sock2) = UnixStream::pair().unwrap();
        e.add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        e.delete(sock1.as_fd()).unwrap();

        sock1
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();

        sock2.write_all(b"HELLO").unwrap();

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");
    }

    #[test]
    fn test_event_buffer_new() {
        let ev = EventBuffer::new(8).unwrap();

        assert_eq!(ev.capacity(), 8);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.raw_events.len(), 8)
    }

    #[test]
    fn test_event_buffer_zero_capacity() {
        let err = EventBuffer::new(0).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_event_buffer_excessive_capacity() {
        let capacity = size_of::<libc::epoll_event>();
        let size = i32::MAX.div(capacity as i32);
        let input = size + 1;

        let ev = EventBuffer::new(input as usize).err().unwrap();
        assert_eq!(ev.kind(), io::ErrorKind::InvalidInput)
    }

    #[test]
    fn test_event_buffer_single_slot() {
        let ev = EventBuffer::new(1).unwrap();
        assert_eq!(ev.capacity(), 1);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.raw_events.len(), 1);
    }

    #[test]
    fn test_event_buffer_empty_iteration() {
        let ev = EventBuffer::new(8).unwrap();
        let mut iter = ev.iter();
        let next = iter.next();
        assert_eq!(next, None);
        assert_eq!(iter.count(), 0);
    }

    #[test]
    fn test_event_buffer_initialized_iteration() {
        let mut ev = EventBuffer::new(2).unwrap();

        ev.raw_events[0].write(libc::epoll_event {
            events: EPOLLIN as u32,
            u64: 42,
        });
        ev.raw_events[1].write(libc::epoll_event {
            events: EPOLLOUT as u32,
            u64: 99,
        });

        ev.len = 2;

        let mut iter = ev.iter();
        let first = iter.next().unwrap();
        assert_eq!(first.token(), 42);
        assert!(first.is_readable());
        assert!(!first.is_error());
        assert!(!first.is_writable());
        assert!(!first.is_hangup());

        let second = iter.next().unwrap();
        assert_eq!(second.token(), 99);
        assert!(second.is_writable());
        assert!(!second.is_error());
        assert!(!second.is_readable());
        assert!(!second.is_hangup());

        let third = iter.next();
        assert_eq!(third, None);
    }

    #[test]
    fn test_event_buffer_partial_iteration() {
        let mut ev = EventBuffer::new(8).unwrap();
        ev.raw_events[0].write(libc::epoll_event {
            events: EPOLLIN as u32,
            u64: 42,
        });
        ev.raw_events[1].write(libc::epoll_event {
            events: EPOLLOUT as u32,
            u64: 99,
        });

        ev.len = 2;

        let mut iter = ev.iter();
        let first = iter.next().unwrap();
        assert_eq!(first.token(), 42);
        assert!(first.is_readable());
        assert!(!first.is_error());
        assert!(!first.is_writable());
        assert!(!first.is_hangup());

        let second = iter.next().unwrap();
        assert_eq!(second.token(), 99);
        assert!(second.is_writable());
        assert!(!second.is_error());
        assert!(!second.is_readable());
        assert!(!second.is_hangup());

        let third = iter.next();
        assert_eq!(third, None);

        assert_eq!(ev.iter().count(), 2);
        assert_eq!(ev.capacity(), 8);
        assert_eq!(ev.len(), 2);
    }

    #[test]
    fn test_event_buffer_repeated_iteration() {
        let mut ev = EventBuffer::new(4).unwrap();
        ev.raw_events[0].write(libc::epoll_event {
            events: EPOLLIN as u32,
            u64: 42,
        });
        ev.raw_events[1].write(libc::epoll_event {
            events: EPOLLOUT as u32,
            u64: 99,
        });

        ev.len = 2;

        let v = ev.iter().collect::<Vec<Event>>();
        let v2 = ev.iter().collect::<Vec<Event>>();
        assert_eq!(v, v2);
        assert_eq!(v.len(), 2);
        assert_eq!(v2.len(), 2);
        assert_eq!(ev.capacity(), 4);
        assert_eq!(ev.len(), 2);
    }

    #[test]
    fn test_event_buffer_clear_preserves_storage() {
        let mut ev = EventBuffer::new(4).unwrap();
        ev.raw_events[0].write(libc::epoll_event {
            events: EPOLLIN as u32,
            u64: 42,
        });
        ev.raw_events[1].write(libc::epoll_event {
            events: EPOLLOUT as u32,
            u64: 99,
        });

        ev.len = 2;

        let cap = ev.capacity();
        let allocation_cap = ev.raw_events.capacity();
        let ptr = ev.raw_events.as_ptr();

        ev.clear();

        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.capacity(), 4);
        assert_eq!(ev.capacity(), cap);

        assert_eq!(ev.raw_events.capacity(), allocation_cap);
        assert_eq!(ev.raw_events.as_ptr(), ptr);
    }

    #[test]
    fn test_event_buffer_clear_invalidates_events() {
        let mut ev = EventBuffer::new(4).unwrap();
        ev.raw_events[0].write(libc::epoll_event {
            events: EPOLLIN as u32,
            u64: 42,
        });
        ev.raw_events[1].write(libc::epoll_event {
            events: EPOLLOUT as u32,
            u64: 99,
        });

        ev.len = 2;

        let v = ev.iter().collect::<Vec<Event>>();
        let v2 = ev.iter().collect::<Vec<Event>>();
        assert_eq!(v, v2);
        assert_eq!(v.len(), 2);
        assert_eq!(v2.len(), 2);
        assert_eq!(ev.capacity(), 4);
        assert_eq!(ev.len(), 2);

        ev.clear();

        let x = ev.iter().next();
        assert_eq!(x, None);

        assert_eq!(ev.iter().count(), 0);

        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.capacity(), 4);
    }

    #[test]
    fn test_event_buffer_reuse_across_waits() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();

        let cap = ev.capacity();
        let allocation_cap = ev.raw_events.capacity();
        let ptr = ev.raw_events.as_ptr();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_writable());

        epoll.delete(sock1.as_fd()).unwrap();

        epoll
            .add(sock2.as_fd(), Interest::WRITABLE, 99, TriggerMode::Level)
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();
        assert_eq!(event.token(), 99);
        assert!(event.is_writable());

        epoll.delete(sock2.as_fd()).unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);
        assert_eq!(ev.capacity(), cap);
        assert_eq!(ev.capacity(), 4);

        assert_eq!(ev.raw_events.as_ptr(), ptr);
        assert_eq!(ev.raw_events.capacity(), allocation_cap);
    }

    #[test]
    fn test_failed_wait_invalidates_events() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();

        let cap = ev.capacity();
        let allocation_cap = ev.raw_events.capacity();
        let ptr = ev.raw_events.as_ptr();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_writable());

        let err = epoll.wait(&mut ev, Some(Duration::MAX)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        assert_eq!(ev.capacity(), cap);
        assert_eq!(ev.capacity(), 4);
        assert_eq!(ev.raw_events.as_ptr(), ptr);
        assert_eq!(ev.raw_events.capacity(), allocation_cap);
    }

    #[test]
    fn test_wait_readable_event() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        sock11.write_all(b"HELLO").unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let next = iter.next();
        assert_eq!(next, None);
    }

    #[test]
    fn test_wait_writable_event() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let next = iter.next();
        assert_eq!(next, None);
    }

    #[test]
    fn test_wait_combined_readiness() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();

        epoll
            .add(
                sock1.as_fd(),
                Interest::WRITABLE | Interest::READABLE,
                42,
                TriggerMode::Level,
            )
            .unwrap();

        sock11.write_all(b"HELLO").unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let next = iter.next();
        assert_eq!(next, None);
    }

    #[test]
    fn test_wait_no_readable_event() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);

        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        let mut iter = ev.iter();
        let next = iter.next();
        assert_eq!(next, None);
    }

    #[test]
    fn test_wait_readable_persists() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        sock11.write_all(b"HELLO").unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let next = iter.next();
        assert_eq!(next, None);
        drop(iter);

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let next = iter.next();
        assert_eq!(next, None);
        drop(iter);

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let next = iter.next();
        assert_eq!(next, None);
        drop(iter);
    }

    #[test]
    fn test_wait_readable_disappears_after_read() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (mut sock1, mut sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        sock11.write_all(b"HELLO").unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        drop(iter);

        sock1
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);

        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);
    }

    #[test]
    fn test_wait_hangup_event() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        drop(sock11);

        let result = epoll.wait(&mut ev, Some(Duration::from_secs(1))).unwrap();

        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(event.is_hangup());
        assert!(!event.is_error());
        assert_eq!(iter.next(), None)
    }

    #[test]
    fn test_wait_error_event() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (reader, writer) = std::io::pipe().unwrap();
        epoll
            .add(writer.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();
        drop(reader);

        let result = epoll.wait(&mut ev, Some(Duration::from_secs(1))).unwrap();

        assert_eq!(result, 1);

        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(event.is_error());
        assert_eq!(iter.next(), None)
    }

    #[test]
    fn test_wait_token_preservation() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let tokens = [u64::MIN, 42, u32::MAX as u64, u32::MAX as u64 + 1, u64::MAX];

        for token in tokens {
            epoll
                .add(sock1.as_fd(), Interest::WRITABLE, token, TriggerMode::Level)
                .unwrap();
            let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
            assert_eq!(result, 1);
            assert_eq!(ev.len(), 1);

            let mut iter = ev.iter();
            let event = iter.next().unwrap();
            assert_eq!(event.token(), token);
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());
            assert_eq!(iter.next(), None);

            epoll.delete(sock1.as_fd()).unwrap();
        }
    }

    #[test]
    fn test_timeout_none() {
        assert_eq!(to_epoll_timeout(None).unwrap(), -1);
    }

    #[test]
    fn test_timeout_zero() {
        assert_eq!(to_epoll_timeout(Some(Duration::ZERO)).unwrap(), 0);
    }

    #[test]
    fn test_timeout_exact_milliseconds() {
        let t = to_epoll_timeout(Some(Duration::from_millis(1))).unwrap();
        assert_eq!(t, 1);

        let t = to_epoll_timeout(Some(Duration::from_millis(100))).unwrap();
        assert_eq!(t, 100);

        let t = to_epoll_timeout(Some(Duration::from_millis(1500))).unwrap();
        assert_eq!(t, 1500);

        let t = to_epoll_timeout(Some(Duration::from_secs(2))).unwrap();
        assert_eq!(t, 2000);
    }

    #[test]
    fn test_timeout_sub_millisecond() {
        let t = to_epoll_timeout(Some(Duration::from_nanos(1))).unwrap();
        assert_eq!(t, 1);

        let t = to_epoll_timeout(Some(Duration::from_micros(1))).unwrap();
        assert_eq!(t, 1);

        let t = to_epoll_timeout(Some(Duration::from_micros(500))).unwrap();
        assert_eq!(t, 1);

        let t = to_epoll_timeout(Some(Duration::from_nanos(999_999))).unwrap();
        assert_eq!(t, 1);
    }

    #[test]
    fn test_timeout_fractional_milliseconds() {
        let t = to_epoll_timeout(Some(Duration::from_nanos(1_000_001))).unwrap();
        assert_eq!(t, 2);

        let t = to_epoll_timeout(Some(Duration::from_micros(1500))).unwrap();
        assert_eq!(t, 2);

        let t = to_epoll_timeout(Some(Duration::from_micros(1999))).unwrap();
        assert_eq!(t, 2);

        let t = to_epoll_timeout(Some(Duration::from_micros(10_001))).unwrap();
        assert_eq!(t, 11);

        let t = to_epoll_timeout(Some(Duration::from_micros(999_999))).unwrap();
        assert_eq!(t, 1000);
    }

    #[test]
    fn test_timeout_maximum() {
        let t = to_epoll_timeout(Some(Duration::from_millis(i32::MAX as u64))).unwrap();
        assert_eq!(t, i32::MAX);

        let t = to_epoll_timeout(Some(Duration::from_millis(i32::MAX as u64 - 1))).unwrap();
        assert_eq!(t, i32::MAX - 1);

        let t = to_epoll_timeout(Some(
            Duration::from_millis(i32::MAX as u64) - Duration::from_nanos(1),
        ))
        .unwrap();
        assert_eq!(t, i32::MAX);
    }

    #[test]
    fn test_timeout_excessive() {
        let t = to_epoll_timeout(Some(Duration::from_millis(i32::MAX as u64 + 1))).unwrap_err();
        assert_eq!(t.kind(), io::ErrorKind::InvalidInput);

        let t = to_epoll_timeout(Some(
            Duration::from_millis(i32::MAX as u64) + Duration::from_nanos(1),
        ))
        .unwrap_err();
        assert_eq!(t.kind(), io::ErrorKind::InvalidInput);

        let t = to_epoll_timeout(Some(Duration::MAX)).unwrap_err();
        assert_eq!(t.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_wait_zero_timeout_empty_epoll() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);

        let mut iter = ev.iter();
        assert_eq!(iter.next(), None);
    }

    #[test]
    fn test_wait_finite_timeout_expiration() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();
        let (sock1, _sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        let start = Instant::now();
        let timeout = Duration::from_millis(50);
        let result = epoll
            .wait(&mut ev, Some(Duration::from_millis(50)))
            .unwrap();
        let elapsed = start.elapsed();

        assert!(elapsed >= timeout);
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);

        let mut iter = ev.iter();
        assert_eq!(iter.next(), None);
    }

    #[test]
    fn test_wait_finite_timeout_ready_descriptor() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();
        let (sock1, _sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let start = Instant::now();
        let timeout = Duration::from_secs(2);
        let result = epoll.wait(&mut ev, Some(timeout)).unwrap();
        let elapsed = start.elapsed();

        assert!(elapsed <= timeout);
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        assert_eq!(iter.next(), None);
    }

    #[test]
    fn test_wait_multiple_ready_descriptors() {
        let mut ev = EventBuffer::new(8).unwrap();
        let e = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();
        let (sock3, _sock33) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap();
        e.add(sock2.as_fd(), Interest::WRITABLE, 2, TriggerMode::Level)
            .unwrap();
        e.add(sock3.as_fd(), Interest::WRITABLE, 3, TriggerMode::Level)
            .unwrap();

        let result = e.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 3);
        assert_eq!(ev.len(), 3);

        let mut tokens = Vec::new();

        for event in ev.iter() {
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());

            tokens.push(event.token());
        }

        tokens.sort_unstable();

        assert_eq!(tokens, vec![1, 2, 3]);
    }

    #[test]
    fn test_wait_respects_buffer_capacity() {
        let mut ev = EventBuffer::new(2).unwrap();
        let e = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();
        let (sock3, _sock33) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap();
        e.add(sock2.as_fd(), Interest::WRITABLE, 2, TriggerMode::Level)
            .unwrap();
        e.add(sock3.as_fd(), Interest::WRITABLE, 3, TriggerMode::Level)
            .unwrap();

        let result = e.wait(&mut ev, Some(Duration::ZERO)).unwrap();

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

        assert_eq!(tokens.len(), 2);
        assert!(tokens.iter().all(|token| (1..=3).contains(token)));
        assert_ne!(tokens[0], tokens[1]);
    }

    #[test]
    fn test_wait_remaining_ready_descriptors() {
        let mut ev = EventBuffer::new(2).unwrap();
        let e = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();
        let (sock3, _sock33) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap();
        e.add(sock2.as_fd(), Interest::WRITABLE, 2, TriggerMode::Level)
            .unwrap();
        e.add(sock3.as_fd(), Interest::WRITABLE, 3, TriggerMode::Level)
            .unwrap();

        let mut hashset: HashSet<u64> = HashSet::new();

        let result = e.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 2);
        assert_eq!(ev.len(), 2);

        for event in ev.iter() {
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());

            hashset.insert(event.token());
        }

        let result = e.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 2);
        assert_eq!(ev.len(), 2);

        for event in ev.iter() {
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_hangup());
            assert!(!event.is_error());

            hashset.insert(event.token());
        }

        assert_eq!(HashSet::from([1_u64, 2, 3]), hashset)
    }

    #[test]
    fn test_wait_mixed_readiness() {
        let mut ev = EventBuffer::new(8).unwrap();
        let e = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();
        let (sock3, mut sock33) = UnixStream::pair().unwrap();
        let (sock4, _sock44) = UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), Interest::READABLE, 1, TriggerMode::Level)
            .unwrap();
        e.add(sock2.as_fd(), Interest::WRITABLE, 2, TriggerMode::Level)
            .unwrap();
        e.add(
            sock3.as_fd(),
            Interest::WRITABLE | Interest::READABLE,
            3,
            TriggerMode::Level,
        )
        .unwrap();
        e.add(sock4.as_fd(), Interest::READABLE, 4, TriggerMode::Level)
            .unwrap();

        sock11.write_all(b"HELLO").unwrap();
        sock33.write_all(b"HELLO").unwrap();
        let result = e.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 3);

        assert_eq!(ev.len(), 3);

        let mut tokens = Vec::new();

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        match event.token() {
            1 => {
                assert!(event.is_readable());
                assert!(!event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            2 => {
                assert!(!event.is_readable());
                assert!(event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            3 => {
                assert!(event.is_readable());
                assert!(event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            _ => panic!(),
        }
        tokens.push(event.token());

        let event = iter.next().unwrap();
        match event.token() {
            1 => {
                assert!(event.is_readable());
                assert!(!event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            2 => {
                assert!(!event.is_readable());
                assert!(event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            3 => {
                assert!(event.is_readable());
                assert!(event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            _ => panic!(),
        }
        tokens.push(event.token());

        let event = iter.next().unwrap();
        match event.token() {
            1 => {
                assert!(event.is_readable());
                assert!(!event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            2 => {
                assert!(!event.is_readable());
                assert!(event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            3 => {
                assert!(event.is_readable());
                assert!(event.is_writable());
                assert!(!event.is_hangup());
                assert!(!event.is_error());
            }
            _ => panic!(),
        }
        tokens.push(event.token());

        let next = iter.next();
        assert_eq!(next, None);

        tokens.sort_unstable();
        assert_eq!(tokens, vec![1, 2, 3]);
    }

    #[test]
    fn test_wait_after_interest_modification() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        epoll
            .modify(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let next = iter.next();
        assert_eq!(next, None);
    }

    #[test]
    fn test_wait_after_writable_to_readable_modification() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll
            .modify(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);

        sock11.write_all(b"HELLO").unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_wait_after_token_modification() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll
            .modify(sock1.as_fd(), Interest::WRITABLE, 99, TriggerMode::Level)
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll
            .modify(
                sock1.as_fd(),
                Interest::WRITABLE,
                u64::MAX,
                TriggerMode::Level,
            )
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), u64::MAX);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);
    }

    #[test]
    fn test_wait_after_combined_interest_modification() {
        let mut ev = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();

        sock11.write_all(b"HELLO").unwrap();
        sock1
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll
            .modify(
                sock1.as_fd(),
                Interest::WRITABLE | Interest::READABLE,
                42,
                TriggerMode::Level,
            )
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll
            .modify(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);
    }

    #[test]
    fn test_wait_after_delete() {
        let mut ev: EventBuffer = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll.delete(sock1.as_fd()).unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);
    }

    #[test]
    fn test_wait_after_deleting_one_of_multiple_descriptors() {
        let mut ev: EventBuffer = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();
        let (sock3, _sock33) = UnixStream::pair().unwrap();

        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 1, TriggerMode::Level)
            .unwrap();
        epoll
            .add(sock2.as_fd(), Interest::WRITABLE, 2, TriggerMode::Level)
            .unwrap();
        epoll
            .add(sock3.as_fd(), Interest::WRITABLE, 3, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 3);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let event = iter.next().unwrap();

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll.delete(sock2.as_fd()).unwrap();

        let mut tokens = Vec::new();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 2);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        tokens.push(event.token());
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        let event = iter.next().unwrap();

        tokens.push(event.token());
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        tokens.sort_unstable();
        assert_eq!(tokens, vec![1, 3])
    }

    #[test]
    fn test_wait_after_reregistration() {
        let mut ev: EventBuffer = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();
        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        epoll.delete(sock1.as_fd()).unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        epoll
            .add(sock1.as_fd(), Interest::READABLE, 99, TriggerMode::Level)
            .unwrap();
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        sock11.write_all(b"HELLO").unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);

        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
    }

    #[test]
    fn test_automatic_deregistration_on_close() {
        let mut ev: EventBuffer = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        drop(sock1);

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);
    }

    #[test]
    fn test_registration_persists_with_duplicated_fd() {
        let mut ev: EventBuffer = EventBuffer::new(4).unwrap();
        let epoll = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        epoll
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();

        let clone = sock1.try_clone().unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        drop(sock1);

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        drop(clone);

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);
    }

    #[test]
    fn test_epoll_event_isolation() {
        let mut ev: EventBuffer = EventBuffer::new(4).unwrap();
        let epoll1 = Epoll::new().unwrap();
        let epoll2 = Epoll::new().unwrap();

        let (sock1, _sock11) = UnixStream::pair().unwrap();
        let (sock2, _sock22) = UnixStream::pair().unwrap();

        epoll1
            .add(sock1.as_fd(), Interest::WRITABLE, 42, TriggerMode::Level)
            .unwrap();
        epoll2
            .add(sock2.as_fd(), Interest::WRITABLE, 99, TriggerMode::Level)
            .unwrap();

        let result = epoll1.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 42);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        let result = epoll2.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        drop(sock1);

        let result = epoll1.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        let result = epoll2.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);
    }

    #[test]
    fn test_same_fd_registered_with_multiple_epoll_instances() {
        let mut ev: EventBuffer = EventBuffer::new(4).unwrap();
        let epoll1 = Epoll::new().unwrap();
        let epoll2 = Epoll::new().unwrap();

        let (sock1, mut sock11) = UnixStream::pair().unwrap();

        epoll1
            .add(sock1.as_fd(), Interest::READABLE, 42, TriggerMode::Level)
            .unwrap();
        epoll2
            .add(sock1.as_fd(), Interest::WRITABLE, 99, TriggerMode::Level)
            .unwrap();

        let result = epoll1.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        let result = epoll2.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);

        sock11.write_all(b"HELLO").unwrap();
        let result = epoll1.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let mut iter = ev.iter();
        let event = iter.next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());

        assert_eq!(iter.next(), None);
        drop(iter);
        epoll1.delete(sock1.as_fd()).unwrap();

        let result = epoll1.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
        assert!(ev.is_empty());
        assert_eq!(ev.iter().next(), None);

        let result = epoll2.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        let mut iter = ev.iter();
        let event = iter.next().unwrap();
        assert_eq!(event.token(), 99);

        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_hangup());
        assert!(!event.is_error());
        drop(iter);
    }

    #[test]
    fn test_event_buffer_traits() {
        assert_impl_all!(EventBuffer: Send, Sync);
        assert_not_impl_any!(EventBuffer: Copy);
    }

    #[test]
    fn test_to_epoll_events_trigger_modes() {
        let cases = [
            (Interest::READABLE, TriggerMode::Level, EPOLLIN as u32),
            (Interest::WRITABLE, TriggerMode::Level, EPOLLOUT as u32),
            (
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Level,
                EPOLLIN as u32 | EPOLLOUT as u32,
            ),
            (
                Interest::READABLE,
                TriggerMode::Edge,
                EPOLLIN as u32 | EPOLLET as u32,
            ),
            (
                Interest::WRITABLE,
                TriggerMode::Edge,
                EPOLLOUT as u32 | EPOLLET as u32,
            ),
            (
                Interest::READABLE | Interest::WRITABLE,
                TriggerMode::Edge,
                EPOLLIN as u32 | EPOLLOUT as u32 | EPOLLET as u32,
            ),
        ];

        for (interest, mode, expected) in cases {
            assert_eq!(
                to_epoll_events(interest, mode),
                expected,
                "Incorrect flags for {:?} with {:?}",
                interest,
                mode
            );
        }
    }

    #[test]
    fn test_level_triggered_readiness_persists(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1,mut peer1) = UnixStream::pair().unwrap();
        sock1.set_nonblocking(true).unwrap();

        epoll.add(
            sock1.as_fd(),
            Interest::READABLE,
            42,
            TriggerMode::Level,
        ).unwrap();

        peer1.write_all(b"HELLO").unwrap();
        
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        let mut buf = [0_u8; 2];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HE");

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());
    }

    #[test]
    fn test_level_triggered_readiness_after_draining(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1,mut peer1) = UnixStream::pair().unwrap();

        sock1.set_nonblocking(true).unwrap();

        epoll.add(
            sock1.as_fd(),
            Interest::READABLE,
            42,
            TriggerMode::Level,
        ).unwrap();

        peer1.write_all(b"HELLO").unwrap();
        
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");

        let err = sock1.read_exact(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);


        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);

        peer1.write_all(b"WRITE").unwrap();
        
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"WRITE");
    }

    #[test]
    fn test_level_triggered_writable_persists(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1,_peer1) = UnixStream::pair().unwrap();

        sock1.set_nonblocking(true).unwrap();
        epoll.add(
            sock1.as_fd(),
            Interest::WRITABLE,
            42,
            TriggerMode::Level,
        ).unwrap();

        for _ in 0..5{
            let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
            assert_eq!(result, 1);
            assert_eq!(ev.len(), 1);

            let event = ev.iter().next().unwrap();

            assert_eq!(event.token(), 42);
            assert!(!event.is_readable());
            assert!(event.is_writable());
            assert!(!event.is_error());
            assert!(!event.is_hangup());
        }
    }

    #[test]
    fn test_edge_triggered_partial_read(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1,mut peer1) = UnixStream::pair().unwrap();
        sock1.set_nonblocking(true).unwrap();

        epoll.add(
            sock1.as_fd(),
            Interest::READABLE,
            42,
            TriggerMode::Edge,
        ).unwrap();

        peer1.write_all(b"HELLO").unwrap();
        
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        let mut buf = [0_u8; 2];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HE");

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);

        let mut buf = [0_u8; 3];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"LLO");

        let err = sock1.read_exact(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
    }

    #[test]
    fn test_edge_triggered_new_notification_after_draining(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (mut sock1,mut peer1) = UnixStream::pair().unwrap();
        sock1.set_nonblocking(true).unwrap();

        epoll.add(
            sock1.as_fd(),
            Interest::READABLE,
            42,
            TriggerMode::Edge,
        ).unwrap();

        peer1.write_all(b"HELLO").unwrap();
        
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"HELLO");
        let err = sock1.read_exact(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);

        peer1.write_all(b"WORLD").unwrap();
        
        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        let mut buf = [0_u8; 5];
        sock1.read_exact(&mut buf).unwrap();

        assert_eq!(&buf, b"WORLD");
        let err = sock1.read_exact(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 0);
        assert_eq!(ev.len(), 0);
    }

    #[test]
    fn test_edge_triggered_writable_notification(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1,_peer1) = UnixStream::pair().unwrap();

        sock1.set_nonblocking(true).unwrap();
        epoll.add(
            sock1.as_fd(),
            Interest::WRITABLE,
            42,
            TriggerMode::Edge,
        ).unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 42);
        assert!(!event.is_readable());
        assert!(event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        for _ in 0..5{
            let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
            assert_eq!(result, 0);
            assert_eq!(ev.len(), 0);
        }
    }

    #[test]
    fn test_mixed_trigger_modes(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1,mut peer1) = UnixStream::pair().unwrap();
        let (sock2,mut peer2) = UnixStream::pair().unwrap();

        sock1.set_nonblocking(true).unwrap();
        sock2.set_nonblocking(true).unwrap();

        epoll.add(
            sock1.as_fd(),
            Interest::READABLE,
            1,
            TriggerMode::Level,
        ).unwrap();

        epoll.add(
            sock2.as_fd(),
            Interest::READABLE,
            2,
            TriggerMode::Edge,
        ).unwrap();

        peer1.write_all(b"HELLO").unwrap();
        peer2.write_all(b"HELLO").unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

        assert_eq!(result, 2);
        assert_eq!(ev.len(), 2);

        let mut tokens = Vec::new();

        for event in ev.iter() {
            assert!(event.is_readable());
            assert!(!event.is_writable());
            assert!(!event.is_error());
            assert!(!event.is_hangup());

            tokens.push(event.token());
        }

        tokens.sort_unstable();

        assert_eq!(tokens, vec![1, 2]);

        for _ in 0..3{
            let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();

            assert_eq!(result, 1);
            assert_eq!(ev.len(), 1);


            for event in ev.iter() {
                assert!(event.is_readable());
                assert!(!event.is_writable());
                assert!(!event.is_error());
                assert!(!event.is_hangup());
                assert_eq!(event.token(), 1);
            }
        }
    }

    #[test]
    fn test_epoll_modify_trigger_mode(){
        let epoll = Epoll::new().unwrap();
        let mut ev = EventBuffer::new(4).unwrap();

        let (sock1,mut peer1) = UnixStream::pair().unwrap();

        epoll.add(
            sock1.as_fd(),
            Interest::READABLE,
            1,
            TriggerMode::Level,
        ).unwrap();

        peer1.write_all(b"HELLO").unwrap();

        for _ in 0..3{
            let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
            assert_eq!(result, 1);
            assert_eq!(ev.len(), 1);

            let event = ev.iter().next().unwrap();

            assert_eq!(event.token(), 1);
            assert!(event.is_readable());
            assert!(!event.is_writable());
            assert!(!event.is_error());
            assert!(!event.is_hangup());
        }

        epoll.modify(
            sock1.as_fd(),
            Interest::READABLE,
            1,
            TriggerMode::Edge,
        ).unwrap();

        let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result, 1);
        assert_eq!(ev.len(), 1);

        let event = ev.iter().next().unwrap();

        assert_eq!(event.token(), 1);
        assert!(event.is_readable());
        assert!(!event.is_writable());
        assert!(!event.is_error());
        assert!(!event.is_hangup());

        for _ in 0..3{
            let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
            assert_eq!(result, 0);
            assert_eq!(ev.len(), 0);
        }

        epoll.modify(
            sock1.as_fd(),
            Interest::READABLE,
            1,
            TriggerMode::Level,
        ).unwrap();

        for _ in 0..3{
            let result = epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
            assert_eq!(result, 1);
            assert_eq!(ev.len(), 1);

            let event = ev.iter().next().unwrap();

            assert_eq!(event.token(), 1);
            assert!(event.is_readable());
            assert!(!event.is_writable());
            assert!(!event.is_error());
            assert!(!event.is_hangup());
        }
    }
}
