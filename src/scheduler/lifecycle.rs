#[derive(Clone,Copy,PartialEq, Eq)]
pub enum SchedulerLifecyle{
    Running,
    ShuttingDown,
    Stopped
}