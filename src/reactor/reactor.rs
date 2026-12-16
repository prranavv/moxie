use std::{io, os::fd::BorrowedFd};

use crate::reactor::{epoll::Epoll, interest::Interest};

pub(crate) struct Reactor{
    epoll: Epoll
}

impl Reactor {
    pub(crate) fn new()->io::Result<Self>{
        let epoll = Epoll::new()?;
        Ok(Self { epoll })
    }

    pub(crate) fn register(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        token: u64,
    ) -> io::Result<()>{
        self.epoll.add(fd, interest, token)
    }

    pub(crate) fn reregister(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        token: u64,
    ) -> io::Result<()>{
        self.epoll.modify(fd, interest, token)
    }

    pub(crate) fn deregister(
        &self,
        fd: BorrowedFd<'_>,
    ) -> io::Result<()>{
        self.epoll.delete(fd)
    }
}

#[cfg(test)]
mod tests{
    use std::time::Duration;

use static_assertions::assert_impl_all;
    use crate::reactor::{epoll::EventBuffer, reactor::Reactor};

    #[test]
    fn test_reactor_traits(){
        assert_impl_all!(Reactor: Send, Sync);
    }

    #[test]
    fn test_reactor_creation(){
        let _reactor= Reactor::new().unwrap();
    }

    #[test]
    fn test_independent_reactor_instances(){
        let r1 = Reactor::new().unwrap();
        let r2= Reactor::new().unwrap();
        drop(r1);

        let mut ev = EventBuffer::new(4).unwrap();
        let result=r2.epoll.wait(&mut ev, Some(Duration::ZERO)).unwrap();
        assert_eq!(result,0)
    }

    #[test]
    fn test_reactor_register(){
        
    }
}