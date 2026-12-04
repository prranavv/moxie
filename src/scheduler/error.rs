#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum RegisterTaskError {
    DuplicateTaskId,
    SchedulerNotRunning,
}
