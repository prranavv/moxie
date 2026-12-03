use std::{error::Error, fmt::Display, io};

#[non_exhaustive]
#[derive(Debug)]
pub enum RuntimeBuildError{
    InvalidWorkerCount,
    ThreadCreationFailed(io::Error)
}

impl Display for RuntimeBuildError{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self{
            Self::InvalidWorkerCount=>write!(f, "Worker count can't be zero"),
            Self::ThreadCreationFailed(e)=>write!(f,"Error while creating a thread: {}",e)
        }
    }
}

impl Error for RuntimeBuildError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self{
            Self::InvalidWorkerCount=>None,
            Self::ThreadCreationFailed(e)=>Some(e)
        }
    }
}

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
    use std::error::Error;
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

     #[test]
    fn test_thread_creation_error_display(){
        let io_error = std::io::Error::new(
            std::io::ErrorKind::Other,
            "Simulated thread creation failure",
        );
        let e = RuntimeBuildError::ThreadCreationFailed(io_error).to_string();
        assert_eq!(e,"Error while creating a thread: Simulated thread creation failure")
    }

    #[test]
    fn test_runtime_build_error_source(){
        let e = RuntimeBuildError::InvalidWorkerCount.source();
        assert!(e.is_none());

        let io_error = std::io::Error::new(
            std::io::ErrorKind::Other,
            "Simulated thread creation failure",
        );
        let e = RuntimeBuildError::ThreadCreationFailed(io_error);
        let source = e.source().unwrap();
        let error=source.downcast_ref::<std::io::Error>().unwrap();
        
        assert_eq!(error.kind(), std::io::ErrorKind::Other);
        let error=error.to_string();
        
        assert_eq!(error,"Simulated thread creation failure")
    }
}