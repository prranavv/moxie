use std::sync::Arc;

use crate::{scheduler::scheduler::Scheduler, worker::worker::Worker};

pub(crate) struct WorkerPool{
    scheduler: Arc<Scheduler>,
    workers: Vec<Worker>
}

impl WorkerPool {
    pub(crate) fn new(scheduler: Arc<Scheduler>,worker_count:usize)->Self{
        assert!(worker_count>0, "Worker module: worker count must be greater than 0");
        let mut workers = Vec::with_capacity(worker_count);

        for _  in 0..worker_count{
            let worker = Worker::spawn(scheduler.clone());
            workers.push(worker);
        };
        Self { scheduler, workers }
    }

    pub(crate) fn shutdown(self)->std::thread::Result<()>{
        let wp = self;
        wp.scheduler.initiate_shutdown();
        let mut first_error = None;
        for w in wp.workers{
            let x =w.join();
            if let Err(x)=x{
                if first_error.is_none(){
                    first_error=Some(x);
                }
            }
        };
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}