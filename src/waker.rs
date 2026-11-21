use std::{sync::Arc, task::{RawWaker, RawWakerVTable}, thread::{self, Thread}};

pub struct ThreadWaker(pub Thread);

static VTABLE: RawWakerVTable= RawWakerVTable::new(clone_waker, wake_waker, wake_by_ref_waker, drop_waker);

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

unsafe fn clone_waker(data: *const ())->RawWaker{
    let ptr = data.cast::<ThreadWaker>();

    unsafe {
        Arc::increment_strong_count(ptr);
    }
    RawWaker::new(data, &VTABLE)
}

unsafe fn wake_waker(data: *const ()){
    let ptr =data.cast::<ThreadWaker>();
    let tw = unsafe{&*ptr};
    tw.0.unpark();
    unsafe{ Arc::decrement_strong_count(ptr) };

    // OR
    // let tw =unsafe { Arc::from_raw(ptr)};
    // tw.0.unpark(); 

}

unsafe fn wake_by_ref_waker(data: *const ()){
    let ptr = data.cast::<ThreadWaker>();
    let tw=unsafe{&*ptr};
    tw.0.unpark();
}

unsafe fn drop_waker(data: *const ()){
    let ptr = data.cast::<ThreadWaker>();

    unsafe{
        Arc::decrement_strong_count(ptr);
    }
}