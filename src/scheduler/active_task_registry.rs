use std::{collections::HashMap, sync::Arc};

use crate::task::{id::Id, task::Task};

pub type ActiveTaskRegistry = HashMap<Id,Arc<Task>>;
