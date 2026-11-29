use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll, Waker}, thread};
use crate::{scheduler::scheduler::Scheduler, waker::waker::ThreadWaker, worker::worker_pool::WorkerPool};
pub struct Runtime{
    scheduler: Arc<Scheduler>,
    worker_pool:WorkerPool
}

impl Runtime{
    pub fn new(worker_count:usize)->Self{
        let scheduler = Arc::new(Scheduler::new());
        let worker_pool = WorkerPool::new(scheduler.clone(), worker_count);
        Self { scheduler, worker_pool }
    }

    pub fn shutdown(self)->std::thread::Result<()>{
        self.worker_pool.shutdown()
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