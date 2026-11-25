#[derive(Debug,PartialEq)]
pub(crate) enum TaskPollResult{
    Rejected,
    Completed,
    Waiting,
    Requeue
}