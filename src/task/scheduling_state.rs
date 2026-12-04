/// Scheduling state of a task, protected by the task's state mutex.
///
/// Normal transitions:
/// - `Waiting -> Queued -> BeingPolled`
/// - `BeingPolled -> Notified` when woken during a poll.
/// - `BeingPolled -> Waiting` on Pending without a recorded wake.
/// - `Notified -> Queued` on Pending, requiring one executor requeue.
/// - Either polling state -> `Completed` on Ready.
///
/// Repeated wakes are coalesced; completion is terminal. `Queued` is a
/// logical scheduling state, not proof that an entry is physically present
/// in the ready queue at that instant.
#[derive(Debug, PartialEq, Clone, Copy)]
pub(crate) enum ScheduleState {
    /// The future is stored and awaits a scheduling notification.
    Waiting,
    /// A poll is scheduled: its entry is being published, in the queue,
    /// or already dequeued but not yet claimed by a worker.
    Queued,
    /// One worker has the polling claim; no wake has been recorded for it.
    BeingPolled,
    /// The future completed and was dropped; registry removal may be pending.
    Completed,
    /// A polling claim is active and at least one wake has been recorded.
    /// The worker must arrange another poll if this poll returns Pending.
    Notified,
}
