//! The block journal of backreel. Every write to a disk goes to a journal, in order,
//! and each FLUSH marks a point where the disk is consistent. A copy of the disk and
//! the journal after it rebuild the disk as it was at any of those points.

pub mod dirty;
pub mod journal;
pub mod replay;
pub mod snapshot;
