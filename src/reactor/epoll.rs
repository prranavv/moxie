use std::{io, os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd}};

use libc::{EPOLL_CLOEXEC, EPOLL_CTL_ADD, EPOLLIN, EPOLLOUT};

use crate::reactor::interest::Interest;

pub(crate) struct Epoll{
    fd: OwnedFd
}

const fn to_epoll_events(interest: Interest) -> u32 {
    let mut bitmask:u32=0;
    if interest.is_readable(){
        bitmask = bitmask | EPOLLIN as u32;
    };
    if interest.is_writable(){
        bitmask = bitmask | EPOLLOUT as u32;
    }
    bitmask
}

impl Epoll{
    pub(crate) fn new()->io::Result<Self>{
        // SAFETY: EPOLL_CLOEXEC is a valid flag, and
        // epoll_create1 does not require any pointers.
        let fd = unsafe {
            libc::epoll_create1(EPOLL_CLOEXEC)
        };
        if fd==-1{
            return Err(io::Error::last_os_error())
        }

        // SAFETY: epoll_create1 succeeded and returned
        // a valid, newly owned file descriptor.
        let owned = unsafe {
            OwnedFd::from_raw_fd(fd)
        };
        Ok(
            Self { fd: owned }
        )
    }

    pub(crate) fn add(&self,fd:BorrowedFd<'_>,events:u32,token:u64)->io::Result<()>{
        let mut event = libc::epoll_event{
            events,
            u64:token
        };
        let result = unsafe {
            libc::epoll_ctl(self.fd.as_raw_fd(), EPOLL_CTL_ADD, fd.as_raw_fd(), &mut event)
        };
        if result==-1{
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests{
    use std::os::{fd::{AsFd, AsRawFd}, unix::net::UnixStream};

use libc::{EPOLLIN, EPOLLOUT, F_GETFD, FD_CLOEXEC};
use static_assertions::assert_impl_all;

use crate::reactor::{epoll::{Epoll, to_epoll_events}, interest::Interest};


    #[test]
    fn test_epoll_creation(){
        let epoll = Epoll::new().unwrap();
        assert!(epoll.fd.as_raw_fd()>=0);

        let flags = unsafe {
            libc::fcntl(epoll.fd.as_raw_fd(), F_GETFD)
        };
        assert_ne!(flags,-1);

        let enabled =(flags & FD_CLOEXEC)!=0;

        assert!(enabled)
    }

    #[test]
    fn test_independent_epoll_instances() {
        let e1 = Epoll::new().unwrap();
        let e2= Epoll::new().unwrap();

        assert_ne!(e1.fd.as_raw_fd(),e2.fd.as_raw_fd());

        drop(e1);

        let flags = unsafe {
            libc::fcntl(e2.fd.as_raw_fd(), F_GETFD)
        };
        assert_ne!(flags,-1);
    }

    #[test]
    fn test_epoll_send_sync() {
        assert_impl_all!(Epoll: Send, Sync);
    }

    #[test]
    fn test_add_valid_fd() {
        let e = Epoll::new().unwrap();

        let (sock1,_sock2)=UnixStream::pair().unwrap();

        e.add(sock1.as_fd(), EPOLLIN as u32, 42).unwrap();
    }

    #[test]
    fn test_readable_to_epoll_events() {
        let interest = Interest::READABLE;
        let x=to_epoll_events(interest);

        assert_eq!(x,EPOLLIN as u32)
    }

    #[test]
    fn test_writable_to_epoll_events() {
        let interest = Interest::WRITABLE;
        let x=to_epoll_events(interest);

        assert_eq!(x,EPOLLOUT as u32)
    }

    #[test]
    fn test_combined_to_epoll_events() {
        let readable =Interest::READABLE;
        let writable = Interest::WRITABLE;
        let combined = readable | writable;
        let x= to_epoll_events(combined);
        let y = EPOLLIN | EPOLLOUT;
        assert_eq!(x,y as u32);
    }
}