#[derive(Debug,PartialEq,Clone, Copy)]
pub(crate) enum ScheduleState{
    Waiting,
    Queued,
    BeingPolled,
    Completed,
    Notified
}