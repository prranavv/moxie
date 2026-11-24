use std::sync::Weak;

use crate::task::task::Task;

pub struct ScheduleHandle{
    task: Weak<Task>
}