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

#[cfg(test)]
mod tests{
    use std::thread::available_parallelism;

    use crate::runtime::{builder::RuntimeBuilder, error::RuntimeBuildError};

    #[test]
    fn test_builder_default_worker_count(){
        let builder = RuntimeBuilder::new();
        let val = available_parallelism().map(|c|c.get()).unwrap_or(1);
        assert_eq!(val,builder.worker_count);
        assert!(builder.worker_count>0);
    }

    #[test]
    fn test_builder_custom_worker_count(){
        let builder= RuntimeBuilder::new();
        let builder = builder.worker_threads(4);
        assert!(builder.worker_count==4)
    }

    #[test]
    fn test_builder_configuration_override(){
        let builder= RuntimeBuilder::new();
        let builder = builder.worker_threads(4);
        assert!(builder.worker_count==4);
        let builder = builder.worker_threads(8);
        assert!(builder.worker_count==8);
        let builder = builder.worker_threads(2);
        assert!(builder.worker_count==2);
    }

    #[test]
    fn test_builder_invalid_worker_count(){
        let builder= RuntimeBuilder::new();
        let builder = builder.worker_threads(0);
        let rt = builder.build();
        assert!(matches!(rt,Err(RuntimeBuildError::InvalidWorkerCount)));
    }

    #[test]
    fn test_builder_runtime_construction(){
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let n=rt.block_on(async{
            42
        });
        assert_eq!(n,42)
    }
}