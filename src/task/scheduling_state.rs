#[derive(Debug,PartialEq,Clone, Copy)]
pub enum ScheduleState{
    Waiting,
    Queued,
    BeingPolled,
    Completed,
    Notified
}