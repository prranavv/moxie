use crate::{
    runtime::{error::SpawnError, handle::RuntimeHandle, task_id::TaskIdGenerator}, scheduler::{error::RegisterTaskError, scheduler::Scheduler}, task::task::Task, waker::waker::ThreadWaker, worker::worker_pool::WorkerPool,
};
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
    thread,
};

pub struct Runtime {
    scheduler: Arc<Scheduler>,
    worker_pool: WorkerPool,
    task_id_generator: Arc<TaskIdGenerator>,
}

impl Runtime {
    pub fn new(worker_count: usize) -> Self {
        let scheduler = Arc::new(Scheduler::new());
        let worker_pool = WorkerPool::new(scheduler.clone(), worker_count);
        let task_id_generator = Arc::new(TaskIdGenerator::new());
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
        let mut pinned_future = pin!(future);

        let rawwaker = ThreadWaker::create_raw_waker();
        let waker = unsafe { Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        loop {
            println!("1");
            match pinned_future.as_mut().poll(&mut cx) {
                Poll::Ready(val) => {
                    println!("ready");
                    return val;
                }
                Poll::Pending => {
                    thread::park();
                    println!("Not parking anymore")
                }
            }
        }
    }

    pub fn spawn<F>(&self, future: F) -> Result<(), SpawnError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let id = self.task_id_generator.allocate();
        let id = match id {
            Some(x) => x,
            None => return Err(SpawnError::IdExhausted),
        };

        let weak_scheduler = Arc::downgrade(&self.scheduler);

        let task = Arc::new(Task::new(future, id, weak_scheduler));

        let register = self.scheduler.register_task(task.clone());
        match register {
            Ok(()) => {}
            Err(RegisterTaskError::DuplicateTaskId) => {
                panic!("Runtime invariant violated: duplicate task ID");
            }
            Err(RegisterTaskError::SchedulerNotRunning) => {
                return Err(SpawnError::RuntimeNotRunning)
            }
        }

        assert!(
            task.request_schedule(),
            "Runtime invariant violated: initial task scheduling failed"
        );
        Ok(())
    }

    pub fn handle(&self) -> RuntimeHandle{
        RuntimeHandle::new(&self.scheduler, &self.task_id_generator)
    }
}

#[cfg(test)]
mod tests {
    use crate::{runtime::{error::SpawnError, runtime::Runtime}, task::id::Id};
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
}
