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