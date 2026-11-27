#[derive(Clone,Copy,PartialEq, Eq,Debug)]
pub enum SchedulerLifecycle{
    Running,
    ShuttingDown,
    Stopped
}