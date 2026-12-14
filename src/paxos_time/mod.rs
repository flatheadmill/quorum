//! Recorded-time Multi-Paxos. No Tick adapter or active proposer.
pub(crate) mod cases;
mod policy;
pub(crate) mod wire;

#[cfg(test)]
mod tests;
