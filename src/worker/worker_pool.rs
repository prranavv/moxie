use std::sync::Arc;

use crate::{runtime::handle::RuntimeHandle, scheduler::scheduler::Scheduler, worker::worker::Worker};

/// Owns worker join handles and a shared scheduler reference.
///
/// The workers execute independently of this value; dropping their join
/// handles detaches the threads rather than terminating them. The runtime
/// must initiate scheduler shutdown before dropping the pool, or consume it
/// through `shutdown` to wait for termination.
pub(crate) struct WorkerPool{
    scheduler: Arc<Scheduler>,
    workers: Vec<Worker>
}

impl WorkerPool {

    /// Shared construction path with an injectable worker spawner.
    ///
    /// `FnMut` allows the factory to retain state across creation attempts,
    /// including a test counter used to inject a deterministic failure.
    /// Each successful call transfers one worker's join handle to the pool.
    ///
    /// On a returned creation error, initiate scheduler shutdown and join the
    /// workers already created before returning the original error. Production
    /// construction uses a fresh scheduler with no registered tasks; this is
    /// why failure cleanup can stop idle workers without draining user work.
    /// If used with an existing scheduler, registered tasks may delay cleanup.
    ///
    /// The supplied handle must refer to the same runtime as the scheduler.
    /// The factory must return each successfully created worker or clean up
    /// any resources it creates before returning an error. This path handles
    /// returned errors, not arbitrary panics from the injected factory.
    ///
    /// # Panics
    ///
    /// Panics if `worker_count` is zero. Allocation failures and other panics
    /// are not converted into thread creation errors.
    fn new_with_spawner<F>(
        scheduler: Arc<Scheduler>,
        worker_count: usize,
        runtime_handle: RuntimeHandle,
        mut spawner: F,
    ) -> std::io::Result<Self>
    where
        F: FnMut(
            Arc<Scheduler>,
            RuntimeHandle,
        ) -> std::io::Result<Worker>{
        assert!(worker_count>0, "Worker module: worker count must be greater than 0");
        // Reserve the vector before starting threads so ordinary pushes do
        // not require growing the vector during partial construction.
        let mut workers = Vec::with_capacity(worker_count);

        for _  in 0..worker_count{
            let worker = spawner(scheduler.clone(),runtime_handle.clone());
            match worker{
                Ok(worker)=> workers.push(worker),
                Err(e)=> {
                    // Dropping JoinHandles alone would leave existing workers
                    // detached and potentially waiting on the scheduler forever.
                    scheduler.initiate_shutdown();
                    for w in workers{
                        // Ignore a returned worker panic rather than short-circuit
                        // cleanup or replace the original thread creation error.
                        // A custom panic payload with a panicking destructor is
                        // not isolated by this implementation.
                        let _= w.join();
                    } 
                    return Err(e)
                }
            }
           
        };
        Ok(Self { scheduler, workers })
    }

    /// Starts the configured number of real worker threads.
    ///
    /// Returns the underlying I/O error if a thread cannot be created, after
    /// the partial-construction cleanup described by `new_with_spawner`.
    /// The caller must provide a nonzero worker count and a matching runtime
    /// handle. Runtime construction validates the count before reaching here.
    pub(crate) fn new(scheduler: Arc<Scheduler>,worker_count:usize,runtime_handle: RuntimeHandle)->std::io::Result<Self>{
        Self::new_with_spawner(scheduler, worker_count, runtime_handle, Worker::spawn)
    }

    /// Requests graceful scheduler shutdown, then consumes and joins the pool.
    ///
    /// Must be called from outside the pool's worker threads. Runtime-level
    /// execution guards enforce the public API restriction on shutdown.
    /// Pending tasks can delay shutdown indefinitely, and an unisolated task
    /// panic can prevent other workers from reaching the stopped state.
    /// Returns the first worker panic payload in join order if all joins finish.
    pub(crate) fn shutdown(self)->std::thread::Result<()>{
        self.initiate_shutdown();
        self.join_workers()
    }

    /// Stops accepting new tasks and lets registered tasks drain.
    /// Does not join workers; acquiring the scheduler mutex may briefly block.
    /// Repeated requests are harmless because the scheduler owns its lifecycle.
    pub(crate) fn initiate_shutdown(&self){
        self.scheduler.initiate_shutdown();
    }

    /// Joins each worker in vector order, retaining the first returned panic.
    ///
    /// The caller must have initiated shutdown first (or otherwise ensured
    /// worker termination), and must not attempt to join the calling thread.
    /// A returned join error does not normally short-circuit later joins.
    /// There is no timeout or panic-payload destructor isolation.
    fn join_workers(self)->std::thread::Result<()>{
        let mut first_error = None;

        for w in self.workers{
            let x =w.join();
            if let Err(x)=x{
                // Keep the first error in join order, not necessarily the
                // first panic in chronological order.
                if first_error.is_none(){
                    first_error=Some(x);
                }
            }
        }
        
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests{
    use std::{collections::HashSet, future::poll_fn, io, sync::{Arc, Barrier, atomic::{AtomicUsize, Ordering}, mpsc}, task::Poll, thread::{self, ThreadId}, time::{Duration, Instant}}; 
    use crate::{runtime::{handle::RuntimeHandle, task_id::TaskIdGenerator}, scheduler::{error::RegisterTaskError, scheduler::Scheduler}, task::{id::Id, scheduling_state::ScheduleState, task::Task}, waker::task_waker::TaskWaker, worker::{worker::Worker, worker_pool::WorkerPool}};

    #[test]
    fn test_worker_pool_scheduler_ownership(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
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

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let _worker_pool = WorkerPool::new(scheduler.clone(), 0,runtime_handle).unwrap();
    }

    #[test]
    fn test_worker_pool_shutdown_already_stopped(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);
        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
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
        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let (fut1_tx,fut1_rx) = mpsc::channel::<ThreadId>();
        let (ret1_tx,ret1_rx) = mpsc::channel::<()>();

        let future1= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut1_tx.send(thread_id).unwrap();
            let _r = ret1_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });

        let (fut2_tx,fut2_rx) = mpsc::channel::<ThreadId>();
        let (ret2_tx,ret2_rx) = mpsc::channel::<()>();

        let future2= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut2_tx.send(thread_id).unwrap();
            let _r = ret2_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });

        let (fut3_tx,fut3_rx) = mpsc::channel::<ThreadId>();
        let (ret3_tx,ret3_rx) = mpsc::channel::<()>();

        let future3= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut3_tx.send(thread_id).unwrap();
            let _r = ret3_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });

        let (fut4_tx,fut4_rx) = mpsc::channel::<ThreadId>();
        let (ret4_tx,ret4_rx) = mpsc::channel::<()>();

        let future4= poll_fn(move|_cx|{
            let thread_id=thread::current().id();
            fut4_tx.send(thread_id).unwrap();
            let _r = ret4_rx.recv_timeout(Duration::from_secs(5)).unwrap();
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

    #[test]
    fn test_worker_pool_concurrent_wakes_during_poll(){
        let active_polls = Arc::new(AtomicUsize::new(0));
        let total_polls = Arc::new(AtomicUsize::new(0));

        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );
        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let (poll_tx, poll_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        let ca = active_polls.clone();
        let ct = total_polls.clone();
        let future =  poll_fn(move |cx|{
            let previous=ca.fetch_add(1, Ordering::SeqCst);
            assert_eq!(previous,0);
            let waker = cx.waker().clone();
            let poll_number = ct.fetch_add(1, Ordering::SeqCst);
            
            if poll_number==1{
                ca.fetch_sub(1, Ordering::SeqCst);
                ca.load(Ordering::SeqCst);
                return Poll::Ready(())
            }
            poll_tx.send(waker).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            ca.fetch_sub(1, Ordering::SeqCst);
            ca.load(Ordering::SeqCst);
            return Poll::Pending
        });

        let weak = Arc::downgrade(&scheduler);

        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak1= Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        drop(arc_task1);

        let mut handles = vec![];
        let cwa = poll_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        for _ in 0..4{
            let cw=cwa.clone(); 
            let h = thread::spawn(move ||{
                for _ in 0..100{
                    cw.wake_by_ref();
                }
            });
            handles.push(h);
        }

        for h in handles{
            h.join().unwrap();
        }

        assert_eq!(active_polls.load(Ordering::SeqCst), 1);
        assert_eq!(total_polls.load(Ordering::SeqCst), 1);

        release_tx.send(()).unwrap();

        let start =  Instant::now();

        while weak1.upgrade().is_some(){
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        worker_pool.shutdown().unwrap();

        assert_eq!(total_polls.load(Ordering::SeqCst), 2);
        assert_eq!(active_polls.load(Ordering::SeqCst), 0);
        assert!(weak1.upgrade().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }

    #[test]
    fn test_worker_pool_concurrent_wakes_of_waiting_task(){
        let active_polls = Arc::new(AtomicUsize::new(0));
        let total_polls = Arc::new(AtomicUsize::new(0));

        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );
        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let (release_tx, release_rx) = mpsc::channel::<()>();

        let ca = active_polls.clone();
        let ct = total_polls.clone();
        let future =  poll_fn(move |_cx|{
            let previous=ca.fetch_add(1, Ordering::SeqCst);
            assert_eq!(previous,0);
            let poll_number = ct.fetch_add(1, Ordering::SeqCst);
            
            if poll_number==1{
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                ca.fetch_sub(1, Ordering::SeqCst);
                ca.load(Ordering::SeqCst);
                return Poll::Ready(())
            }
            ca.fetch_sub(1, Ordering::SeqCst);
            ca.load(Ordering::SeqCst);
            return Poll::Pending
        });
        let weak = Arc::downgrade(&scheduler);

        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak1= Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let start =  Instant::now();

        assert!(arc_task1.request_schedule());

        while arc_task1.state()!=ScheduleState::Waiting || total_polls.load(Ordering::SeqCst) != 1{
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert_eq!(total_polls.load(Ordering::SeqCst), 1);
        assert_eq!(active_polls.load(Ordering::SeqCst), 0);

        let barrier = Arc::new(Barrier::new(4));

        let mut handles = Vec::new();

        for _ in 0..4{
            let ct = arc_task1.clone();
            let cb = barrier.clone();
            let handle = thread::spawn(move||{
                cb.wait();
                ct.request_schedule()
            });

            handles.push(handle);
        }

        let mut results = vec![];
        for h in handles{
            results.push(h.join().unwrap());
        }

        let c= results.iter().filter(|&&x|x).count();
        assert_eq!(c,1);

        release_tx.send(()).unwrap();
        drop(arc_task1);

        let start =  Instant::now();

        while weak1.upgrade().is_some(){
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        worker_pool.shutdown().unwrap();

        assert_eq!(total_polls.load(Ordering::SeqCst), 2);
        assert_eq!(active_polls.load(Ordering::SeqCst), 0);
        assert!(weak1.upgrade().is_none());
        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }


    #[test]
    fn test_worker_pool_concurrent_scheduling_multiple_tasks(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);
        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let mut tasks = Vec::with_capacity(16);
        let mut weak_tasks = Vec::with_capacity(16);
        let mut poll_counters = Vec::with_capacity(16);

        for i in 0..16{
            let total_polls = Arc::new(AtomicUsize::new(0));
            let ct = total_polls.clone();
            let future = poll_fn(move |_cx| {
                let previous = ct.fetch_add(1, Ordering::SeqCst);
                assert_eq!(previous, 0);
                Poll::Ready(())
            });
            let weak = Arc::downgrade(&scheduler);

            let task =Task::new(future, Id(i+1), weak.clone());
            let arc_task1 = Arc::new(task);
            let weak1= Arc::downgrade(&arc_task1);

            let result =scheduler.register_task(arc_task1.clone());
            assert_eq!(result,Ok(()));

            tasks.push(arc_task1);
            weak_tasks.push(weak1);
            poll_counters.push(total_polls);
        };
        let barrier = Arc::new(Barrier::new(4));
        let chunks = tasks.chunks(4);
        let mut handles = Vec::new();
        for chunk in chunks{
            let group = chunk.to_vec();
            let cb =barrier.clone();
            let handle = thread::spawn(move ||{
                cb.wait();
                let mut result=0;
                for t in group{
                    let x=t.request_schedule();
                    if x{
                        result+=1;
                    }
                }
                result
            });
            handles.push(handle);
        }

        let mut result=0;
        for h in handles{
            let x = h.join().unwrap();
            result+=x;
        }
        assert_eq!(result,16);

        drop(tasks);

        let start =  Instant::now();

        while weak_tasks.iter().any(|task|task.upgrade().is_some()){
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        worker_pool.shutdown().unwrap();

        for p in poll_counters{
            assert_eq!(p.load(Ordering::SeqCst),1);
        }

        assert!(weak_tasks.iter().all(|task| task.upgrade().is_none()));
        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);

    }

    #[test]
    fn test_worker_pool_shutdown_with_waiting_tasks(){
        let total_polls1 = Arc::new(AtomicUsize::new(0));
        let total_polls2 = Arc::new(AtomicUsize::new(0));

        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );
        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let (poll_tx,poll_rx) = mpsc::channel();
        let (poll_tx2,poll_rx2) = mpsc::channel();

        let ct = total_polls1.clone();
        let future =  poll_fn(move |cx|{
            let waker = cx.waker().clone();
            let poll_number = ct.fetch_add(1, Ordering::SeqCst);
            
            if poll_number==1{
                return Poll::Ready(())
            }
            poll_tx.send(waker).unwrap();
            return Poll::Pending
        });

        let ct2 = total_polls2.clone();
        let future2 =  poll_fn(move |cx|{
            let waker = cx.waker().clone();
            let poll_number = ct2.fetch_add(1, Ordering::SeqCst);
            
            if poll_number==1{
                return Poll::Ready(())
            }
            poll_tx2.send(waker).unwrap();
            return Poll::Pending
        });

        let weak = Arc::downgrade(&scheduler);

        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak1= Arc::downgrade(&arc_task1);

        let task2 =Task::new(future2, Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);
        let weak2= Arc::downgrade(&arc_task2);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));

        assert!(arc_task1.request_schedule());
        assert!(arc_task2.request_schedule());

        let w = poll_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let w2 = poll_rx2.recv_timeout(Duration::from_secs(5)).unwrap();
    
        let start = Instant::now();

        while arc_task1.state()!=ScheduleState::Waiting || arc_task2.state()!=ScheduleState::Waiting{
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert_eq!(arc_task2.state(), ScheduleState::Waiting);

        assert_eq!(total_polls1.load(Ordering::SeqCst), 1);
        assert_eq!(total_polls2.load(Ordering::SeqCst), 1);
    
        assert!(scheduler.initiate_shutdown());

        let (completion_tx, completion_rx) = mpsc::channel::<()>();
        let handle = thread::spawn(move ||{
            worker_pool.shutdown().unwrap();
            completion_tx.send(()).unwrap();
        });

        assert_eq!(
            completion_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );

        w.wake();
        drop(arc_task1);

        let start = Instant::now();

        while weak1.upgrade().is_some(){
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        assert_eq!(total_polls1.load(Ordering::SeqCst),2);

        assert_eq!(total_polls2.load(Ordering::SeqCst), 1);

        assert_eq!(arc_task2.state(), ScheduleState::Waiting);

        assert_eq!(
            completion_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );

        w2.wake();
        drop(arc_task2);

        completion_rx.recv_timeout(Duration::from_secs(100)).unwrap();
        handle.join().unwrap();

        assert!(weak1.upgrade().is_none());
        assert!(weak2.upgrade().is_none());

        assert_eq!(total_polls1.load(Ordering::SeqCst), 2);
        assert_eq!(total_polls2.load(Ordering::SeqCst), 2);

        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }

    #[test]
    fn test_worker_pool_shutdown_during_active_polling(){
        let total_polls1= Arc::new(AtomicUsize::new(0));
        let (poll_tx_1,poll_rx_1) = mpsc::channel();
        let (release_tx,release_rx) = mpsc::channel::<()>();
        let c = total_polls1.clone();
        let future1= poll_fn(move |cx|{
            let waker = cx.waker().clone();
            c.fetch_add(1, Ordering::SeqCst);
            poll_tx_1.send(waker).unwrap();
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            Poll::Ready(())
        });


        let total_polls2 = Arc::new(AtomicUsize::new(0));

        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );
        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let (poll_tx_2, poll_rx_2) = mpsc::channel();
        let (release_tx_2, release_rx_2) = mpsc::channel::<()>();

        let ct = total_polls2.clone();
        let future2 =  poll_fn(move |cx|{
            let waker = cx.waker().clone();
            let poll_number = ct.fetch_add(1, Ordering::SeqCst);
            if poll_number==1{
                return Poll::Ready(())
            }
            poll_tx_2.send(waker).unwrap();
            release_rx_2.recv_timeout(Duration::from_secs(5)).unwrap();
            return Poll::Pending
        });

        let weak = Arc::downgrade(&scheduler);

        let task =Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak1= Arc::downgrade(&arc_task1);

        let task2 =Task::new(future2, Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);
        let weak2= Arc::downgrade(&arc_task2);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));

        assert!(arc_task1.request_schedule());
        assert!(arc_task2.request_schedule());


        let _w = poll_rx_1.recv_timeout(Duration::from_secs(5)).unwrap();
        let w2 = poll_rx_2.recv_timeout(Duration::from_secs(5)).unwrap();

        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);
        assert_eq!(arc_task2.state(), ScheduleState::BeingPolled);

        assert_eq!(total_polls1.load(Ordering::SeqCst), 1);
        assert_eq!(total_polls2.load(Ordering::SeqCst), 1);

        assert!(scheduler.initiate_shutdown());

        let (completion_tx, completion_rx) = mpsc::channel::<()>();
        let handle = thread::spawn(move ||{
            worker_pool.shutdown().unwrap();
            completion_tx.send(()).unwrap();
        });

        assert_eq!(
            completion_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );

        release_tx.send(()).unwrap();
        drop(arc_task1);

        let start = Instant::now();

        while weak1.upgrade().is_some(){
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        assert_eq!(total_polls1.load(Ordering::SeqCst),1);
        assert_eq!(
            completion_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        assert_eq!(total_polls2.load(Ordering::SeqCst), 1);
        assert_eq!(arc_task2.state(),ScheduleState::BeingPolled);
        w2.wake_by_ref();
        assert_eq!(arc_task2.state(),ScheduleState::Notified);
        release_tx_2.send(()).unwrap();


        drop(arc_task2);

        let _shutdown_signal = completion_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        handle.join().unwrap();

        assert_eq!(total_polls1.load(Ordering::SeqCst), 1);
        assert_eq!(total_polls2.load(Ordering::SeqCst), 2);

        assert!(weak1.upgrade().is_none());
        assert!(weak2.upgrade().is_none());

        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }
   
    #[test]
    fn test_worker_pool_concurrent_registration_and_shutdown(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);
        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let total_polls1= Arc::new(AtomicUsize::new(0));
        let c = total_polls1.clone();
        let future1= poll_fn(move |cx|{
            let _waker = cx.waker().clone();
            let x=c.fetch_add(1, Ordering::SeqCst);
            assert_eq!(x,0);
            Poll::Ready(())
        });

        let weak = Arc::downgrade(&scheduler);

        let task =Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak1= Arc::downgrade(&arc_task1);

        let barrier = Arc::new(Barrier::new(2));
        let cb = barrier.clone();
        let ct = arc_task1.clone();
        let cs = scheduler.clone();
        let handle1 = thread::spawn(move ||{
            cb.wait();  
            let result = cs.register_task(ct.clone());

            if result.is_ok() {
                assert!(ct.request_schedule());
            }

            result
        });

        let cb2 = barrier.clone();
        let (completion_tx, completion_rx) = mpsc::channel::<()>();
        let handle2=thread::spawn(move ||{
            cb2.wait();
            worker_pool.shutdown().unwrap();
            completion_tx.send(()).unwrap();
        });

        let r=handle1.join().unwrap();

        drop(arc_task1);
        let _shutdown_signal = completion_rx.recv_timeout(Duration::from_secs(6)).unwrap();
        handle2.join().unwrap();

        match r {
            Ok(()) => {
                assert_eq!(total_polls1.load(Ordering::SeqCst), 1);
            }
            Err(RegisterTaskError::SchedulerNotRunning) => {
                assert_eq!(total_polls1.load(Ordering::SeqCst), 0);
            }
            Err(e) => panic!("Unexpected registration error: {:?}", e),
        }

        assert!(weak1.upgrade().is_none());
        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);

    }

    #[test]
    fn test_worker_pool_mixed_workload() {
        let scheduler = Arc::new(Scheduler::new());
        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );
        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();

        assert_eq!(Arc::strong_count(&scheduler), 6);

        let mut tasks = Vec::with_capacity(12);
        let mut weak_tasks = Vec::with_capacity(12);
        let mut poll_counters = Vec::with_capacity(12);
        let mut external_receivers = Vec::with_capacity(4);

        let weak_scheduler = Arc::downgrade(&scheduler);

        for i in 0..12 {
            let counter = Arc::new(AtomicUsize::new(0));
            let cc = counter.clone();

            let expected_polls = match i {
                0..=3 => 1,
                4..=7 => 3,
                8..=11 => 2,
                _ => unreachable!(),
            };

            // Only externally woken futures require a channel.
            let external_tx = if i >= 8 {
                let (tx, rx) = mpsc::channel();
                external_receivers.push(rx);
                Some(tx)
            } else {
                None
            };

            let future = poll_fn(move |cx| {
                let poll_number = cc.fetch_add(1, Ordering::SeqCst);

                match (expected_polls, poll_number) {
                    (1, 0) => Poll::Ready(()),

                    (3, 0 | 1) => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    (3, 2) => Poll::Ready(()),

                    (2, 0) => {
                        external_tx
                            .as_ref()
                            .unwrap()
                            .send(cx.waker().clone())
                            .unwrap();

                        Poll::Pending
                    }
                    (2, 1) => Poll::Ready(()),

                    _ => panic!("Unexpected polling iteration"),
                }
            });

            let task = Arc::new(Task::new(
                future,
                Id((i + 1) as u64),
                weak_scheduler.clone(),
            ));

            assert_eq!(scheduler.register_task(task.clone()), Ok(()));

            weak_tasks.push(Arc::downgrade(&task));
            tasks.push(task);
            poll_counters.push((counter, expected_polls));
        }

        for task in &tasks {
            assert!(task.request_schedule());
        }

        let mut external_wakers = Vec::with_capacity(4);

        for rx in external_receivers {
            let waker = rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap();

            external_wakers.push(waker);
        }

        let start = Instant::now();

        while tasks[..8]
            .iter()
            .any(|task| task.state() != ScheduleState::Completed)
            || tasks[8..]
                .iter()
                .any(|task| task.state() != ScheduleState::Waiting)
        {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "Tasks did not reach their expected states"
            );

            thread::sleep(Duration::from_millis(1));
        }

        for (i, (counter, expected)) in poll_counters.iter().enumerate() {
            if i < 8 {
                assert_eq!(counter.load(Ordering::SeqCst), *expected);
            } else {
                assert_eq!(counter.load(Ordering::SeqCst), 1);
            }
        }

        drop(tasks);

        // Wake all externally waiting futures.
        for waker in external_wakers {
            waker.wake();
        }

        let start = Instant::now();

        while weak_tasks.iter().any(|task| task.upgrade().is_some()) {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "Tasks were not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        let (completion_tx, completion_rx) = mpsc::channel::<()>();

        let handle = thread::spawn(move || {
            worker_pool.shutdown().unwrap();
            completion_tx.send(()).unwrap();
        });

        completion_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();

        handle.join().unwrap();

        let mut total_polls = 0;

        for (counter, expected) in poll_counters {
            let actual = counter.load(Ordering::SeqCst);

            assert_eq!(actual, expected);
            total_polls += actual;
        }

        assert_eq!(total_polls, 24);

        assert!(weak_tasks.iter().all(|task| task.upgrade().is_none()));
        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }

    fn create_task(task_id:u64,scheduler: &Arc<Scheduler>,total_poll:Arc<AtomicUsize>)->Arc<Task>{
        let future = poll_fn(move |_cx|{
            total_poll.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(())
        });
        let id = Id(task_id);
        let weak_scheduler=Arc::downgrade(scheduler);
        let task =Task::new(future, id, weak_scheduler);
        Arc::new(task)
    }

    #[test]
    fn test_worker_pool_dynamic_task_registration(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);
        let weak_scheduler = Arc::downgrade(&scheduler);
        let clone_ws = weak_scheduler.clone();
        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );
        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let total_polls1= Arc::new(AtomicUsize::new(0));
        let c = total_polls1.clone();

        let (tx,rx) = mpsc::channel();

        let future = poll_fn(move |_cx|{
            c.fetch_add(1, Ordering::SeqCst);
            let scheduler=clone_ws.upgrade().unwrap();    

            let total_polls2= Arc::new(AtomicUsize::new(0));
            let arc_task2 = create_task(2, &scheduler,total_polls2.clone());
            let weak2 = Arc::downgrade(&arc_task2);
            
            let total_polls3= Arc::new(AtomicUsize::new(0));
            let arc_task3 = create_task(3, &scheduler,total_polls3.clone());
            let weak3 = Arc::downgrade(&arc_task3);
            
            let total_polls4= Arc::new(AtomicUsize::new(0));
            let arc_task4 = create_task(4, &scheduler,total_polls4.clone());
            let weak4 = Arc::downgrade(&arc_task4);
            
            let total_polls5= Arc::new(AtomicUsize::new(0));
            let arc_task5 = create_task(5, &scheduler,total_polls5.clone());
            let weak5 = Arc::downgrade(&arc_task5);
            
            let result =scheduler.register_task(arc_task2.clone());
            assert_eq!(result,Ok(()));

            let result =scheduler.register_task(arc_task3.clone());
            assert_eq!(result,Ok(()));

            let result =scheduler.register_task(arc_task4.clone());
            assert_eq!(result,Ok(()));

            let result =scheduler.register_task(arc_task5.clone());
            assert_eq!(result,Ok(()));

            assert!(arc_task2.request_schedule());
            assert!(arc_task3.request_schedule());
            assert!(arc_task4.request_schedule());
            assert!(arc_task5.request_schedule());

            tx.send((weak2,total_polls2)).unwrap();
            tx.send((weak3,total_polls3)).unwrap();
            tx.send((weak4,total_polls4)).unwrap();
            tx.send((weak5,total_polls5)).unwrap();

            Poll::Ready(())
        });
        let weak = Arc::downgrade(&scheduler);

        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let _weak1= Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        assert!(arc_task1.request_schedule());
        
        drop(arc_task1);

        let rc2 = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let rc3 = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let rc4 = rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let rc5 = rx.recv_timeout(Duration::from_secs(3)).unwrap();

        let start = Instant::now();
        while rc2.0.upgrade().is_some() || rc3.0.upgrade().is_some() || rc4.0.upgrade().is_some() || rc5.0.upgrade().is_some(){
             assert!(
                start.elapsed() < Duration::from_secs(5),
                "Tasks were not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        };        

        worker_pool.shutdown().unwrap();

        assert_eq!(total_polls1.load(Ordering::SeqCst), 1);
        assert_eq!(rc2.1.load(Ordering::SeqCst), 1);
        assert_eq!(rc3.1.load(Ordering::SeqCst), 1);
        assert_eq!(rc4.1.load(Ordering::SeqCst), 1);
        assert_eq!(rc5.1.load(Ordering::SeqCst), 1);

        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }

    #[test]
    fn test_worker_pool_high_volume_execution(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );
        let worker_pool = WorkerPool::new(scheduler.clone(), 4,runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler),6);

        let mut tasks = Vec::with_capacity(1000);
        let mut weak_tasks = Vec::with_capacity(1000);
        let mut total_polls= Vec::with_capacity(1000);
        for i in 0..1000{
            let total_poll = Arc::new(AtomicUsize::new(0));
            let counter = total_poll.clone();

            let future = poll_fn(move |cx| {
                let poll_number = counter.fetch_add(1, Ordering::SeqCst);

                match poll_number {
                    0..=3 => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    4 => Poll::Ready(()),
                    _ => panic!("Unexpected polling iteration"),
                }
            });

            let weak = Arc::downgrade(&scheduler);

            let task =Task::new(future, Id(i+1), weak.clone());
            let arc_task1 = Arc::new(task);
            let weak1= Arc::downgrade(&arc_task1);

            tasks.push(arc_task1);
            weak_tasks.push(weak1);
            total_polls.push(total_poll)
        }

        for task in &tasks{
            let result =scheduler.register_task(task.clone());
            assert_eq!(result,Ok(()));

            assert!(task.request_schedule());
        }

        drop(tasks);


        let start = Instant::now();
        while weak_tasks.iter().any(|x|x.upgrade().is_some()){
             assert!(
                start.elapsed() < Duration::from_secs(5),
                "Tasks were not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        };        

        let (completion_tx, completion_rx) = mpsc::channel::<()>();

        let handle = thread::spawn(move || {
            worker_pool.shutdown().unwrap();
            completion_tx.send(()).unwrap();
        });

        completion_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();

        handle.join().unwrap();
        let mut aggregate_polls = 0;

        for counter in &total_polls {
            let count = counter.load(Ordering::SeqCst);
            assert_eq!(count, 5);
            aggregate_polls += count;
        }

        assert_eq!(aggregate_polls, 5000);

        assert!(weak_tasks.iter().all(|task| task.upgrade().is_none()));
        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }

    #[test]
    fn test_worker_pool_first_worker_creation_failure(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let mut counter =0;
        let worker_pool=WorkerPool::new_with_spawner(scheduler.clone(), 4, runtime_handle, |_s,_r|{
            counter+=1;
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "Custom Error"
            ))
        });
        assert!(worker_pool.is_err());

        let error = worker_pool.err().unwrap();
        assert_eq!(error.kind(),std::io::ErrorKind::Other);
        assert_eq!(error.to_string(),"Custom Error");
        assert_eq!(counter,1);

        let x=scheduler.initiate_shutdown();
        assert!(!x);
    }

    #[test]
    fn test_worker_pool_partial_creation_failure(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(
            &scheduler,
            &task_id_generator,
        );

        let mut counter =0;
        let worker_pool=WorkerPool::new_with_spawner(scheduler.clone(), 4, runtime_handle, |s,r|{
            counter+=1;
            if counter==3{
               return Err(io::Error::new(
                    io::ErrorKind::Other,
                    "Custom Error"
                )) 
            };
            Worker::spawn(s, r)
        });

        assert!(worker_pool.is_err());

        let error = worker_pool.err().unwrap();
        assert_eq!(error.kind(),std::io::ErrorKind::Other);
        assert_eq!(error.to_string(),"Custom Error");
        assert_eq!(counter,3);
        assert_eq!(Arc::strong_count(&scheduler), 1);

        let x=scheduler.initiate_shutdown();
        assert!(!x);
    }
}