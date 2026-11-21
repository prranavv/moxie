use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll, Waker}, thread};
use crate::{ThreadWaker, waker};
pub struct Runtime;



impl Runtime{
    pub fn new()->Self{
        Self
    }

    pub fn block_on<F: Future>(&self,future:F)->F::Output{
        let mut pinned_future =pin!(future);

        let rawwaker =  ThreadWaker::create_raw_waker();
        let waker = unsafe{ Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        loop {
            println!("1");
            match pinned_future.as_mut().poll(&mut cx){
                Poll::Ready(val)=> {
                    println!("ready");
                    return val
                },
                Poll::Pending=> {
                    thread::park();
                    println!("Not parking anymore")
                },
            }
        }
    }
}