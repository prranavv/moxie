use std::{sync::Arc, task::Context};

use crate::{scheduler::scheduler::Scheduler, task::{poll::TaskPollResult, task::Task}, task_waker::TaskWaker};

pub(crate) struct Executor{
    scheduler: Arc<Scheduler>
}

impl Executor {
    pub(crate) fn new(scheduler: Arc<Scheduler>)->Self{
        Self { scheduler }
    }

    pub(crate) fn poll_task(&self,task: &Arc<Task>)->TaskPollResult{
        let waker = TaskWaker::create_waker(task);
        let mut cx = Context::from_waker(&waker);
        task.poll_future(&mut cx)
    }
}

#[cfg(test)]
mod tests{
    use std::sync::Arc;

    use crate::{executor::executor::Executor, scheduler::scheduler::Scheduler};

    
    #[test]
    fn test_executor_creation(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        assert_eq!(Arc::strong_count(&scheduler),2);
        assert!(Arc::ptr_eq(&scheduler, &executor.scheduler));
        drop(executor);
        assert_eq!(Arc::strong_count(&scheduler),1);
    }

    #[test]
    fn test_executor_scheduler_ownership(){
        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        drop(scheduler);

        assert!(weak.upgrade().is_some());

        drop(executor);
        assert!(weak.upgrade().is_none());
    }
}