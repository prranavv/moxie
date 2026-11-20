use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll}, thread};
use crate::waker;
pub struct Runtime;



impl Runtime{
    pub fn new()->Self{
        Self
    }

    pub fn block_on<F: Future>(&self,future:F)->F::Output{
        let mut pinned_future =pin!(future);

        let t = thread::current();
        let waker = Arc::new(waker::ThreadWaker(t)).into();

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