use crate::{
    runtime::{context::{enter, enter_execution}, error::SpawnError, handle::RuntimeHandle, spawn::spawn_task, task_id::TaskIdGenerator}, scheduler::scheduler::Scheduler, waker::waker::ThreadWaker, worker::worker_pool::WorkerPool,
};
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

pub struct Runtime {
    scheduler: Arc<Scheduler>,
    worker_pool: WorkerPool,
    task_id_generator: Arc<TaskIdGenerator>,
}

impl Runtime {
    pub fn new(worker_count: usize) -> Self {
        let scheduler = Arc::new(Scheduler::new());
        let task_id_generator = Arc::new(TaskIdGenerator::new());
        let runtime_handle = RuntimeHandle::new(&scheduler, &task_id_generator);
        let worker_pool = WorkerPool::new(scheduler.clone(), worker_count,runtime_handle);
        Self {
            scheduler,
            worker_pool,
            task_id_generator,
        }
    }

    pub fn shutdown(self) -> std::thread::Result<()> {
        self.worker_pool.shutdown()
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let _execution_guard = enter_execution();
        if let None = _execution_guard  {
            panic!("Cannot call block_on from within an active runtime execution")
        }
        let handle = self.handle();
        let _guard = enter(handle);

        let mut pinned_future = pin!(future);

        let thread_waker=Arc::new(ThreadWaker::new());
        let rawwaker = thread_waker.create_raw_waker();
        let waker = unsafe { Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        loop {
            match pinned_future.as_mut().poll(&mut cx) {
                Poll::Ready(val) => {
                    return val;
                }
                Poll::Pending => {
                    thread_waker.wait();
                }
            }
        }
    }

    pub fn spawn<F>(&self, future: F) -> Result<(), SpawnError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        spawn_task(&self.scheduler, &self.task_id_generator, future)
    }

    pub fn handle(&self) -> RuntimeHandle{
        RuntimeHandle::new(&self.scheduler, &self.task_id_generator)
    }
}

#[cfg(test)]
mod tests {
    use crate::{runtime::{builder::RuntimeBuilder, context::enter, error::SpawnError, runtime::Runtime}, spawn, task::id::Id};
    use std::{future::poll_fn, sync::{Arc, Barrier, atomic::{AtomicUsize, Ordering}, mpsc}, task::Poll, thread, time::Duration};

    #[test]
    fn test_runtime_ownership() {
        let rt = Runtime::new(4);
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);

        let weak = Arc::downgrade(&rt.scheduler);

        rt.shutdown().unwrap();

        assert!(weak.upgrade().is_none())
    }

    #[test]
    #[should_panic(expected = "Worker module: worker count must be greater than 0")]
    fn test_runtime_zero_workers() {
        let _rt = Runtime::new(0);
    }

    #[test]
    fn test_runtime_block_on_regression() {
        let rt = Runtime::new(4);
        let x = rt.block_on(async { 42 });
        assert_eq!(x, 42);
        rt.shutdown().unwrap()
    }

    #[test]
    fn test_independent_runtime_id_generators() {
        let rt = Runtime::new(2);
        let rt2 = Runtime::new(2);

        assert!(!Arc::ptr_eq(&rt.scheduler, &rt2.scheduler));

        assert_eq!(rt.task_id_generator.allocate(), Some(Id(1)));
        assert_eq!(rt.task_id_generator.allocate(), Some(Id(2)));
        assert_eq!(rt.task_id_generator.allocate(), Some(Id(3)));

        assert_eq!(rt2.task_id_generator.allocate(), Some(Id(1)));
        assert_eq!(rt2.task_id_generator.allocate(), Some(Id(2)));

        rt.shutdown().unwrap();
        rt2.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_spawn() {
        let rt = Runtime::new(4);

        let thread_id =thread::current().id();

        let (tx,rx)= mpsc::channel();
        let x=rt.spawn(async move{
            let thread_id =thread::current().id();
            tx.send(thread_id).unwrap()
        });
        assert!(x.is_ok());

        let rec = rx.recv_timeout(Duration::from_secs(5)) .unwrap();
        assert_ne!(rec,thread_id);

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_spawn_multiple_tasks(){
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        for _ in 0..100{
            let clone=atomic.clone();
            rt.spawn(async move{
                clone.fetch_add(1, Ordering::Relaxed);
            }).unwrap();
        }
        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed),100)
    }

    #[test]
    fn test_runtime_spawn_self_waking_future(){
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        let future = poll_fn(move|cx|{
            let previous = clone.fetch_add(1, Ordering::SeqCst);
            if previous==4{
                return Poll::Ready(())
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        });
        rt.spawn(future).unwrap();

        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::SeqCst),5);
    }

    #[test]
    fn test_runtime_spawn_after_shutdown(){
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        rt.scheduler.initiate_shutdown();

        let x=rt.spawn(async move{
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x,Err(SpawnError::RuntimeNotRunning));

        rt.shutdown().unwrap();
        assert_eq!(atomic.load(Ordering::Relaxed),0);
    }

    #[test]
    fn test_runtime_spawn_id_exhaustion(){
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        rt.task_id_generator.set_last_id(u64::MAX-1);

        let x=rt.spawn(async move{
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x,Ok(()));
        let clone = atomic.clone();

        let x=rt.spawn(async move{
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x,Err(SpawnError::IdExhausted));
        let clone = atomic.clone();
        
        let x=rt.spawn(async move{
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x,Err(SpawnError::IdExhausted));
    
        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed),1);
    }

    #[test]
    fn test_runtime_concurrent_spawn(){
        let rt = Arc::new(Runtime::new(4));
        let atomic = Arc::new(AtomicUsize::new(0));

        let barrier = Arc::new(Barrier::new(4));
        let mut handles = vec![];
        for _ in 0..4{
            let clone = atomic.clone();
            let clone_barrier = barrier.clone();
            let clone_rt = rt.clone();
            let handle = thread::spawn(move||{
                clone_barrier.wait();
                for _ in 0..100{
                    let cx =clone_rt.clone();
                    let c2 =clone.clone();
                    cx.spawn(async move{
                        c2.fetch_add(1, Ordering::Relaxed);
                    }).unwrap();
                }
                
            });
            handles.push(handle);
        }

        for h in handles{
            h.join().unwrap();
        }

        let x=Arc::try_unwrap(rt).ok().unwrap();
        x.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed),400)
    }

    #[test]
    fn test_runtime_handle_ownership(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),5);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);

        let handle = rt.handle();
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 5);

        drop(handle);
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),5);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);

        rt.shutdown().unwrap();
    }
    #[test]
    fn test_runtime_handle_cloning(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),5);
        
        let handle1 = rt.handle();
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 5);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),6);
    
        let handle2 = handle1.clone();        
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),7);
    
        let handle3 = handle1.clone();        
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 7);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),8);
    
        drop(handle1);
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),7);
        
        drop(handle2);
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 5);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),6);
        
        drop(handle3);
        assert_eq!(Arc::strong_count(&rt.scheduler),6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);
        assert_eq!(Arc::strong_count(&rt.task_id_generator),5);

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_handle_spawn(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();

        let atomic = Arc::new(AtomicUsize::new(0));
        let ca = atomic.clone();
        let external_thread =  thread::spawn(move ||{
            for _ in 0..100{
                let clone_handle = handle.clone();
                let clone_counter = atomic.clone();
                clone_handle.spawn(async move{
                    clone_counter.fetch_add(1, Ordering::Relaxed);
                }).unwrap();
            }
        });

        external_thread.join().unwrap();

        rt.shutdown().unwrap();

        assert_eq!(ca.load(Ordering::Relaxed),100)
    }

    #[test]
    fn test_runtime_handle_shared_id_namespace(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();
        let handle2= rt.handle();

        let atomic = Arc::new(AtomicUsize::new(0));
        let clone1=atomic.clone();
        let clone2=atomic.clone();
        let clone3=atomic.clone();
        let clone4=atomic.clone();
        let clone5=atomic.clone();
        rt.spawn(async move {atomic.fetch_add(1, Ordering::Relaxed);}).unwrap();

        handle.spawn(async move{clone1.fetch_add(1, Ordering::Relaxed);}).unwrap();

        handle2.spawn(async move{clone2.fetch_add(1, Ordering::Relaxed);}).unwrap();

        rt.spawn(async move {clone3.fetch_add(1, Ordering::Relaxed);}).unwrap();

        handle.spawn(async move{clone4.fetch_add(1, Ordering::Relaxed);}).unwrap();
    
        assert_eq!(
            rt.task_id_generator.allocate(),
            Some(Id(6))
        );

        rt.shutdown().unwrap();

        assert_eq!(clone5.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn test_runtime_handle_after_shutdown(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();
        let handle2= rt.handle();

        let weak_scheduler = Arc::downgrade(&rt.scheduler);

        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        let clone2 = atomic.clone();
        rt.shutdown().unwrap();

        assert!(weak_scheduler.upgrade().is_none());

        let x=handle.spawn(async move{
            clone.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(x,Err(SpawnError::RuntimeNotRunning));

        let x=handle2.spawn(async move{
            clone2.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(x,Err(SpawnError::RuntimeNotRunning));
        assert_eq!(atomic.load(Ordering::Relaxed),0);
    }

    #[test]
    fn test_runtime_handle_spawn_child_tasks(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();

        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        let clone2 = atomic.clone();
        let clone3 = atomic.clone();
        let clone4 = atomic.clone();
        let clone5 = atomic.clone();
        let clone6 = atomic.clone();

        let (tx,rx) = mpsc::channel();

        rt.spawn(async move{
            handle.spawn(async move{
                clone.fetch_add(1, Ordering::Relaxed);
            }).unwrap();
            handle.spawn(async move{
                clone2.fetch_add(1, Ordering::Relaxed);
            }).unwrap();
            handle.spawn(async move{
                clone3.fetch_add(1, Ordering::Relaxed);
            }).unwrap();
            handle.spawn(async move{
                clone4.fetch_add(1, Ordering::Relaxed);
            }).unwrap();
            handle.spawn(async move{
                clone5.fetch_add(1, Ordering::Relaxed);
            }).unwrap();
            clone6.fetch_add(1, Ordering::Relaxed);
            tx.send(()).unwrap();
        }).unwrap();

        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed),6)
    }

    #[test]
    fn test_runtime_handle_concurrent_spawn_and_shutdown(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();

        let weak_scheduler = Arc::downgrade(&rt.scheduler);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone1= atomic.clone();

        let success =  Arc::new(AtomicUsize::new(0));
        let rejected=  Arc::new(AtomicUsize::new(0));

        let clone_success = success.clone();
        let clone_rejected = rejected.clone();

        let barrier = Arc::new(Barrier::new(2));
        let (tx,rx)=mpsc::channel::<()>();
        let clone_barrier =  barrier.clone();
        let producer = thread::spawn(move||{
            clone_barrier.wait();
            for _ in 0..100{
                let clone2 =clone1.clone();
                let result=handle.spawn(async move{
                    clone2.fetch_add(1, Ordering::Relaxed);
                });
                match result{
                    Ok(())=>{
                        clone_success.fetch_add(1, Ordering::Relaxed);
                    },
                    Err(SpawnError::RuntimeNotRunning)=>{
                        clone_rejected.fetch_add(1,Ordering::Relaxed);
                    },
                    Err(e)=>{panic!("Unexpected spawn error: {:?}", e)}
                }
            }
        });
        
        
        let result=thread::spawn(move||{
            barrier.wait();
            rt.shutdown().unwrap();
            tx.send(()).unwrap();
        });
        producer.join().unwrap();

        rx.recv_timeout(Duration::from_secs(5)).unwrap();

        result.join().unwrap();

        assert_eq!(
            atomic.load(Ordering::Relaxed),
            success.load(Ordering::Relaxed)
        );

        assert_eq!(success.load(Ordering::Relaxed)+rejected.load(Ordering::Relaxed),100);
        assert!(weak_scheduler.upgrade().is_none()) 
    }

    #[test]
    fn test_global_spawn_id_exhaustion(){
        let rt = Runtime::new(4);
        rt.task_id_generator.set_last_id(u64::MAX-1);

        let _guard = enter(rt.handle());
        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();

        let r=spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });

        assert!(r.is_ok());

        let clone = counter.clone();
        let r=spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(r,Err(SpawnError::IdExhausted));
        let clone = counter.clone();
        let r=spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(r,Err(SpawnError::IdExhausted));
    
        drop(_guard);

        rt.shutdown().unwrap();
        assert_eq!(counter.load(Ordering::Relaxed),1);
    }

    #[test]
    fn test_block_on_notification_survives_token_consumption(){
        let (tx,rx)= mpsc::channel();
        let t=thread::spawn(move ||{
            let mut poll_counter =0;
            let future = poll_fn(|cx|{
                if poll_counter==1{
                    return Poll::Ready(42);
                }
                poll_counter+=1;
                cx.waker().wake_by_ref();
                thread::park();
                Poll::Pending
            });

            let rt = Runtime::new(4);
            let r=rt.block_on(future);

            rt.shutdown().unwrap();
            tx.send(r).unwrap();
        });
        let r = rx.recv_timeout(Duration::from_secs(4)).unwrap();
        assert_eq!(r,42);
        t.join().unwrap();
    }
}
