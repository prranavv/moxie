/// Outcome of a single task polling attempt and the executor's obligation.
///
/// Queue insertion and registry removal are scheduler operations, not
/// performed by the task's polling method itself.
#[derive(Debug, PartialEq)]
pub(crate) enum TaskPollResult {
    /// No polling claim was obtained; a dequeued task yielding this result
    /// in the normal executor path indicates a scheduling invariant violation.
    Rejected,
    /// The future returned Ready and was dropped. Remove the task from
    /// the active registry exactly once.
    Completed,
    /// The future returned Pending with no wake recorded at finalization.
    /// It was restored and will be scheduled by a subsequent notification
    /// (which may already have arrived before the caller sees this result).
    Waiting,
    /// The future returned Pending after a wake during polling. The caller
    /// owns the obligation to publish exactly one replacement ready entry.
    Requeue,
}
