use crate::history::HistoryOperation;
use crate::models::Model;
use crate::Verdict;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WglError {
    NotImplemented,
}

pub fn check<M>(
    _model: &M,
    _history: &[HistoryOperation<M::Input, M::Output>],
) -> Result<Verdict, WglError>
where
    M: Model,
{
    Err(WglError::NotImplemented)
}
