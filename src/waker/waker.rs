use std::{sync::Arc, task::{RawWaker}, thread::{self, Thread}};

use crate::rawwaker::VTABLE;

pub struct ThreadWaker(pub Thread);

impl ThreadWaker{
    pub fn new()->Self{
        let t = thread::current();
        Self(t)
    }

    pub fn create_raw_waker()->RawWaker{
        let thread_waker = ThreadWaker::new();
        let data_pointer = Arc::new(thread_waker);
        let raw_data_pointer = Arc::into_raw(data_pointer) as *const ();

        RawWaker::new(raw_data_pointer, &VTABLE)
    }
}