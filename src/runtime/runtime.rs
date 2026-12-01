use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll, Waker}, thread};
use crate::{runtime::{error::SpawnError, task_id::TaskIdGenerator}, scheduler::{error::RegisterTaskError, scheduler::Scheduler}, task::task::Task, waker::waker::ThreadWaker, worker::worker_pool::WorkerPool};

pub struct Runtime{
    scheduler: Arc<Scheduler>,
    worker_pool:WorkerPool,
    task_id_generator: Arc<TaskIdGenerator>
}

impl Runtime{
    pub fn new(worker_count:usize)->Self{
        let scheduler = Arc::new(Scheduler::new());
        let worker_pool = WorkerPool::new(scheduler.clone(), worker_count);
        let task_id_generator= Arc::new(TaskIdGenerator::new());
        Self { scheduler, worker_pool, task_id_generator }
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

    pub fn spawn<F>(&self,future:F)->Result<(),SpawnError> where F: Future<Output = ()> + Send + 'static{
        let id = self.task_id_generator.allocate();
        let id = match id {
            Some(x)=>x,
            None=>return Err(SpawnError::IdExhausted)
        };

        let weak_scheduler = Arc::downgrade(&self.scheduler); 
        
        let task = Arc::new(Task::new(future, id, weak_scheduler));

        let register=self.scheduler.register_task(task.clone());
        match register{
            Ok(())=>{},
            Err(RegisterTaskError::DuplicateTaskId)=>{
                panic!("Runtime invariant violated: duplicate task ID");
            },
            Err(RegisterTaskError::SchedulerNotRunning)=>{
                return Err(SpawnError::RuntimeNotRunning)
            }
        }

        assert!(
            task.request_schedule(),
            "Runtime invariant violated: initial task scheduling failed"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests{
    use std::sync::Arc;
    use crate::{runtime::runtime::Runtime, task::id::Id};


    #[test]
    fn test_runtime_ownership(){
        let rt = Runtime::new(4);
        assert_eq!(Arc::strong_count(&rt.scheduler),6);

        let weak = Arc::downgrade(&rt.scheduler);

        rt.shutdown().unwrap();

        assert!(weak.upgrade().is_none())
    }

    #[test]
    #[should_panic(expected = "Worker module: worker count must be greater than 0")]
    fn test_runtime_zero_workers(){
        let _rt = Runtime::new(0);
    }

    #[test]
    fn test_runtime_block_on_regression(){
        let rt = Runtime::new(4);
        let x=rt.block_on(async{
            42
        });
        assert_eq!(x,42);
        rt.shutdown().unwrap()
    }

    #[test]
    fn test_independent_runtime_id_generators(){
        let rt = Runtime::new(2);
        let rt2 = Runtime::new(2);
    
        assert!(!Arc::ptr_eq(&rt.scheduler, &rt2.scheduler));

        assert_eq!(rt.task_id_generator.allocate(),Some(Id(1)));
        assert_eq!(rt.task_id_generator.allocate(),Some(Id(2)));
        assert_eq!(rt.task_id_generator.allocate(),Some(Id(3)));


        assert_eq!(rt2.task_id_generator.allocate(),Some(Id(1)));
        assert_eq!(rt2.task_id_generator.allocate(),Some(Id(2)));

        rt.shutdown().unwrap();
        rt2.shutdown().unwrap();
    }
}