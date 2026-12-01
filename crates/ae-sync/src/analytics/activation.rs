// The native worker reads aec_peer_analytics:enabled/0 at each init. Its
// accepted configuration source is distinct from the worker's frozen flag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unavailable;

pub trait Source: Send + Sync {
    fn enabled(&self) -> Result<bool, Unavailable>;
}
