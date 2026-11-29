use std::thread::available_parallelism;

use crate::runtime::{error::RuntimeBuildError, runtime::Runtime};

pub struct RuntimeBuilder{
    worker_count: usize
}

impl RuntimeBuilder {
    pub fn new()->Self{
        let worker_count = available_parallelism()
                                .map(|count|count.get())
                                .unwrap_or(1);
        Self { worker_count: worker_count.into() }
    }

    pub fn worker_threads(mut self,worker_count: usize)->Self{
        self.worker_count=worker_count;
        self
    }

    pub fn build(self)->Result<Runtime,RuntimeBuildError>{
        if self.worker_count==0{
            return Err(RuntimeBuildError::InvalidWorkerCount)
        };

        let rt =  Runtime::new(self.worker_count);
        Ok(rt)
    }
}