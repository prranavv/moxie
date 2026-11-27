use std::{sync::Arc, thread::{self, JoinHandle}};

use crate::{executor::executor::Executor, scheduler::scheduler::Scheduler};

pub(crate) struct Worker{
    handle: JoinHandle<()>
}

impl Worker {
    pub(crate) fn spawn(scheduler: Arc<Scheduler>)->Self{
        let handle=thread::spawn(move||{
            let executor = Executor::new(scheduler);
            executor.run()
        });
        Self{handle}
    }

    pub(crate) fn join(self)->thread::Result<()>{
        self.handle.join()
    }
}