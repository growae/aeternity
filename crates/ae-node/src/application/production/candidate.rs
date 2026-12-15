use super::{Resolved, Strategy, Value};
use crate::configuration::{application_input::Term, resolution};
use ae_chain::hyperchain::candidate::Timeout;
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;

const KEY: &str = "micro_block_candidate_timeout";

// Keep invalid application input distinct from the default until the
// startup diagnostic has been selected, as in aec_block_micro_candidate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Setting {
    Valid(Timeout),
    Invalid,
}

impl Setting {
    pub(super) fn resolve(resolved: &Resolved<'_>) -> Result<Self, resolution::Error> {
        // User configuration and the JSON embedding precede captured terms.
        // The operator atom infinity must remain distinct from a binary.
        if let Some(value) = resolved.find(
            &["mining", KEY],
            &[
                Strategy::User,
                Strategy::Application {
                    app: "aecore",
                    key: KEY,
                },
            ],
        )? {
            return Ok(match value {
                Value::String(s) if s == "infinity" => Self::Valid(Timeout::Disabled),
                Value::Number(n) => n
                    .as_str()
                    .parse()
                    .map(Self::integer)
                    .unwrap_or(Self::Invalid),
                _ => Self::Invalid,
            });
        }
        Ok(match resolved.captured_candidate_timeout()? {
            None => Self::Valid(Timeout::Default),
            Some(Term::Integer(n)) => Self::integer(n),
            Some(Term::Atom(atom)) if atom == "infinity" => Self::Valid(Timeout::Disabled),
            Some(_) => Self::Invalid,
        })
    }

    fn integer(n: BigInt) -> Self {
        match n.sign() {
            Sign::Minus => Self::Invalid,
            Sign::NoSign => Self::Valid(Timeout::Disabled),
            // Every production window is bounded by i64::MAX. A larger
            // positive timeout still expires at the end of that window.
            Sign::Plus => Self::Valid(Timeout::Milliseconds(n.to_u64().unwrap_or(u64::MAX))),
        }
    }

    pub(super) fn timeout(self) -> Timeout {
        match self {
            Self::Valid(value) => value,
            Self::Invalid => Timeout::Default,
        }
    }

    pub(super) fn warning(self, cycle: u64) -> Option<&'static str> {
        let millis = match self {
            Self::Invalid => {
                return Some(
                    "Invalid mining.micro_block_candidate_timeout. Using the default of 1000 ms.",
                );
            }
            Self::Valid(Timeout::Disabled | Timeout::Milliseconds(0)) => return None,
            Self::Valid(Timeout::Default) => 1000,
            Self::Valid(Timeout::Milliseconds(n)) => n,
        };
        (millis >= cycle).then_some("mining.micro_block_candidate_timeout is at least mining.micro_block_cycle. Every micro block candidate may be truncated.")
    }
}
