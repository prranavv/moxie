use std::{sync::{Arc, atomic::{AtomicBool, Ordering}}, task::RawWaker, thread::{self, Thread}};

use crate::waker::rawwaker::VTABLE;

pub(crate) struct ThreadWaker{
    thread: Thread,
    notified: AtomicBool
}

impl ThreadWaker{
    pub(crate) fn new()->Self{
        let t = thread::current();
        Self { thread: t, notified: AtomicBool::new(false) }
    }

    pub(crate) fn create_raw_waker(self: &Arc<Self>)->RawWaker{
        let thread_waker = self.clone();
        let raw_data_pointer = Arc::into_raw(thread_waker) as *const ();

        RawWaker::new(raw_data_pointer, &VTABLE)
    }

    pub(super) fn notify(&self){
        self.notified.swap(true, Ordering::Release);
        self.thread.unpark();
    }

    pub(crate) fn wait(&self){
        while !self.notified.swap(false, Ordering::Acquire){
            thread::park()
        }
    }
}