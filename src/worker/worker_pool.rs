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
    use std::{collections::HashSet, future::poll_fn, sync::{Arc, mpsc}, task::Poll, thread::{self, ThreadId}, time::Duration}; 
    use crate::{scheduler::scheduler::Scheduler, task::{id::Id, task::Task}, task_waker::TaskWaker, worker::worker_pool::WorkerPool};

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

    #[test]
    fn test_worker_pool_parallel_execution(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let worker_pool = WorkerPool::new(scheduler.clone(), 4);
        assert_eq!(Arc::strong_count(&scheduler),6);

        let (fut1_tx,fut1_rx) = mpsc::channel::<ThreadId>();
        let (ret1_tx,ret1_rx) = mpsc::channel::<()>();

        let future1= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut1_tx.send(thread_id).unwrap();
            let r = ret1_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });

        let (fut2_tx,fut2_rx) = mpsc::channel::<ThreadId>();
        let (ret2_tx,ret2_rx) = mpsc::channel::<()>();

        let future2= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut2_tx.send(thread_id).unwrap();
            let r = ret2_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });

        let (fut3_tx,fut3_rx) = mpsc::channel::<ThreadId>();
        let (ret3_tx,ret3_rx) = mpsc::channel::<()>();

        let future3= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut3_tx.send(thread_id).unwrap();
            let r = ret3_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });

        let (fut4_tx,fut4_rx) = mpsc::channel::<ThreadId>();
        let (ret4_tx,ret4_rx) = mpsc::channel::<()>();

        let future4= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut4_tx.send(thread_id).unwrap();
            let r = ret4_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak1= Arc::downgrade(&arc_task1);

        let task2 =Task::new(future2, Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);
        let weak2= Arc::downgrade(&arc_task2);

        let task3 =Task::new(future3, Id(3), weak.clone());
        let arc_task3 = Arc::new(task3);
        let weak3= Arc::downgrade(&arc_task3);

        let task4 =Task::new(future4, Id(4), weak.clone());
        let arc_task4 = Arc::new(task4);
        let weak4= Arc::downgrade(&arc_task4);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task3.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task4.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let waker2 = TaskWaker::create_waker(&arc_task2);
        waker2.wake_by_ref();

        let waker3 = TaskWaker::create_waker(&arc_task3);
        waker3.wake_by_ref();

        let waker4 = TaskWaker::create_waker(&arc_task4);
        waker4.wake_by_ref();

        drop(arc_task1);
        drop(arc_task2);
        drop(arc_task3);
        drop(arc_task4);

        let mut hash_set = HashSet::new();

        let r1=fut1_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let r2=fut2_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let r3=fut3_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let r4=fut4_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        assert!(hash_set.insert(r1));
        assert!(hash_set.insert(r2));
        assert!(hash_set.insert(r3));
        assert!(hash_set.insert(r4));

        ret1_tx.send(()).unwrap();
        ret2_tx.send(()).unwrap();
        ret3_tx.send(()).unwrap();
        ret4_tx.send(()).unwrap();

        worker_pool.shutdown().unwrap();

        assert!(weak1.upgrade().is_none());
        assert!(weak2.upgrade().is_none());
        assert!(weak3.upgrade().is_none());
        assert!(weak4.upgrade().is_none());
        assert_eq!(Arc::strong_count(&scheduler),1);

    }
}