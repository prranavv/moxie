use std::sync::Arc;

use crate::scheduler::scheduler::Scheduler;

pub(crate) struct Executor{
    scheduler: Arc<Scheduler>
}

impl Executor {
    pub(crate) fn new(scheduler: Arc<Scheduler>)->Self{
        Self { scheduler }
    }
}

#[cfg(test)]
mod tests{
    
    #[test]
    fn test_executor_creation(){
        
    }
}