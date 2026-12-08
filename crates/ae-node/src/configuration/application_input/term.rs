use num_bigint::BigInt;
use num_traits::ToPrimitive;

/// Erlang static terms retain their types; application environment is not JSON.
#[derive(Clone, Debug)]
pub enum Term {
    Atom(String),
    Integer(BigInt),
    Float(u64),
    List(Vec<Term>),
    Improper(Vec<Term>, Box<Term>),
    Tuple(Vec<Term>),
    Map(Vec<(Term, Term)>),
    Bits {
        bytes: Vec<u8>,
        length: usize,
    },
    ExternalFun {
        module: String,
        function: String,
        arity: u8,
    },
}
impl PartialEq for Term {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Atom(a), Self::Atom(b)) => a == b,
            (Self::Integer(a), Self::Integer(b)) => a == b,
            // Parsed terms are finite. For manually constructed NaNs, bit
            // identity still makes equality reflexive; signed zero compares
            // equal, matching native exact map-key equality.
            (Self::Float(a), Self::Float(b)) => a == b || f64::from_bits(*a) == f64::from_bits(*b),
            (Self::List(a), Self::List(b)) | (Self::Tuple(a), Self::Tuple(b)) => a == b,
            (Self::Improper(a, x), Self::Improper(b, y)) => a == b && x == y,
            (Self::Map(a), Self::Map(b)) => {
                if a.len() != b.len() {
                    return false;
                }
                // One-to-one matching also defines lawful equality for a
                // caller-constructed map containing duplicate pairs.
                let mut matched = vec![false; b.len()];
                a.iter().all(|pair| {
                    match b
                        .iter()
                        .enumerate()
                        .position(|(i, other)| !matched[i] && pair == other)
                    {
                        Some(i) => {
                            matched[i] = true;
                            true
                        }
                        None => false,
                    }
                })
            }
            (
                Self::Bits {
                    bytes: a,
                    length: x,
                },
                Self::Bits {
                    bytes: b,
                    length: y,
                },
            ) => a == b && x == y,
            (
                Self::ExternalFun {
                    module: a,
                    function: b,
                    arity: c,
                },
                Self::ExternalFun {
                    module: x,
                    function: y,
                    arity: z,
                },
            ) => a == x && b == y && c == z,
            _ => false,
        }
    }
}
impl Eq for Term {}
impl Term {
    pub fn atom(&self) -> Option<&str> {
        if let Self::Atom(s) = self {
            Some(s)
        } else {
            None
        }
    }
    pub fn list(&self) -> Option<&[Self]> {
        if let Self::List(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub fn tuple(&self) -> Option<&[Self]> {
        if let Self::Tuple(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub fn integer(&self) -> Option<&BigInt> {
        if let Self::Integer(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub fn binary(&self) -> Option<&[u8]> {
        match self {
            Self::Bits { bytes, length } if length.is_multiple_of(8) => Some(bytes),
            _ => None,
        }
    }
    pub fn text(&self) -> Option<String> {
        self.list()?
            .iter()
            .map(|x| char::from_u32(x.integer()?.to_u32()?))
            .collect()
    }
}
