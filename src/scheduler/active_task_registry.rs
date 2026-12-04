use std::{collections::HashMap, sync::Arc};

use crate::task::{id::Id, task::Task};

pub(crate) type ActiveTaskRegistry = HashMap<Id, Arc<Task>>;
