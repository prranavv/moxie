use std::{error::Error, fmt::Display};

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