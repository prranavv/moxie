use std::{error::Error, fmt::Display};

#[derive(Debug,PartialEq,Eq)]
pub enum RuntimeError{
    InvalidWorkerCount
}

impl Display for RuntimeError{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self{
            Self::InvalidWorkerCount=>write!(f, "Worker count can't be zero")
        }
    }
}

impl Error for RuntimeError {}