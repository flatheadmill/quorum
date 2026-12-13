//! Native timed Raft. Historical Tick Raft and its raw log are separate.
pub(crate) mod cases;
pub(crate) mod policy;
pub(crate) mod wire;
pub(crate) use cases::{capture, construct, header, names};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cuts;
#[cfg(test)]
mod equivariance;
