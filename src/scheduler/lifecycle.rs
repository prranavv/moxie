#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SchedulerLifecycle {
    Running,
    ShuttingDown,
    Stopped,
}
