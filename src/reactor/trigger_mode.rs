#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum TriggerMode {
    #[default]
    Level,
    Edge,
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use libc::{EPOLLET, EPOLLIN, EPOLLOUT};
    use static_assertions::assert_impl_all;

    use crate::reactor::{interest::Interest, trigger_mode::TriggerMode};

    #[test]
    fn test_trigger_mode_default() {
        let default = TriggerMode::default();
        match default {
            TriggerMode::Edge => panic!(),
            TriggerMode::Level => assert!(true),
        }
        assert_ne!(TriggerMode::Edge, TriggerMode::Level);
        assert_impl_all!(TriggerMode: Debug, Clone, Copy, PartialEq, Eq, Default, Send ,Sync);
    }
}
