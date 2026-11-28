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

#[cfg(test)]
mod tests{
    use std::sync::Arc; 
    use crate::{scheduler::scheduler::Scheduler, worker::worker_pool::WorkerPool};

    #[test]
    fn test_worker_pool_scheduler_ownership(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let worker_pool = WorkerPool::new(scheduler.clone(), 4);
        assert_eq!(Arc::strong_count(&scheduler),6);

        assert_eq!(worker_pool.workers.len(),4);
        assert_eq!(worker_pool.shutdown().unwrap(),());
        assert_eq!(Arc::strong_count(&scheduler),1);
    }

    #[test]
    #[should_panic(expected = "Worker module: worker count must be greater than 0")]
    fn test_worker_pool_zero_workers(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let _worker_pool = WorkerPool::new(scheduler.clone(), 0);
    }

    #[test]
    fn test_worker_pool_shutdown_already_stopped(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let worker_pool = WorkerPool::new(scheduler.clone(), 4);
        assert_eq!(Arc::strong_count(&scheduler),6);

        assert!(scheduler.initiate_shutdown());
        assert!(!scheduler.initiate_shutdown());

        assert_eq!(worker_pool.shutdown().unwrap(),());
        assert_eq!(Arc::strong_count(&scheduler),1);

        assert!(scheduler.wait_for_task().is_none())
    }
}