use std::thread::available_parallelism;

pub struct RuntimeBuilder{
    worker_count: usize
}

impl RuntimeBuilder {
    pub fn new()->Self{
        let worker_count = available_parallelism().unwrap();
        Self { worker_count: worker_count.into() }
    }
}