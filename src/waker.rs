use std::{task::Wake, thread::Thread};



pub struct ThreadWaker(pub Thread);

impl Wake for ThreadWaker{
    fn wake(self: std::sync::Arc<Self>) {
        self.0.unpark();
    }
}
