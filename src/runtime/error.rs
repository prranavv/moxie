use std::{error::Error, fmt::Display};

#[non_exhaustive]
#[derive(Debug,PartialEq,Eq)]
pub enum RuntimeBuildError{
    InvalidWorkerCount
}

impl Display for RuntimeBuildError{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self{
            Self::InvalidWorkerCount=>write!(f, "Worker count can't be zero")
        }
    }
}

impl Error for RuntimeBuildError {}

#[non_exhaustive]
#[derive(Debug,PartialEq, Eq)]
pub enum SpawnError{
    IdExhausted,
    RuntimeNotRunning,
    NoRuntimeContext
}

impl Display for SpawnError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self{
            Self::IdExhausted=>write!(f,"Task ID space exhausted"),
            Self::RuntimeNotRunning=>write!(f,"Runtime is not running"),
            Self::NoRuntimeContext=>write!(f,"No runtime context for this thread")
        }
    }
}

impl Error for SpawnError {}

#[cfg(test)]
mod tests{
    use crate::{RuntimeBuildError, SpawnError};

    #[test]
    fn test_runtime_build_error_display(){
        let e = RuntimeBuildError::InvalidWorkerCount.to_string();
        assert_eq!(e,"Worker count can't be zero")
    }

    #[test]
    fn test_spawn_error_display(){
        let e = SpawnError::IdExhausted.to_string();
        assert_eq!(e,"Task ID space exhausted");
        
        let e = SpawnError::RuntimeNotRunning.to_string();
        assert_eq!(e,"Runtime is not running");
        
        let e = SpawnError::NoRuntimeContext.to_string();
        assert_eq!(e,"No runtime context for this thread");
    }

    #[test]
    fn test_error_trait_bounds(){
        fn assert_error<T: std::error::Error + Send + Sync + 'static>() {}

        assert_error::<RuntimeBuildError>();
        assert_error::<SpawnError>();
    }
}