#[derive(Debug,PartialEq)]
pub enum TaskPollResult{
    Rejected,
    Completed,
    Waiting,
    Requeue
}