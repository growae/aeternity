use crate::configuration::application_input::Term;
use ae_sync::{
    observe::registry::{self, ad_hoc::Specification},
    routing::{Name, Part},
};
use std::sync::Arc;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Selection {
    /// Preserve this Rust release's pool and chain registrations. The distinct
    /// OS-process collector follows these defaults when its selection is Auto.
    #[default]
    RustDefault,
    Explicit(Term),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderError {
    Undefined,
    Failed(&'static str),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    FunctionClause,
    BadArg,
    UnsupportedName,
    Limit,
    Provider(ProviderError),
    Registry(registry::Error),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// Zero-based item index. For an improper tail, the number already visited.
    pub index: usize,
    pub reason: Reason,
}
/// Rust equivalents of module ad_hoc_spec/0 providers. Called once per item,
/// before name validation and the registry's requested ad_hoc type check.
/// Providers must return independently of registry lifecycle controls.
pub trait Provider: Send + Sync {
    fn specification(
        &self,
        module: &str,
        database: &Arc<ae_storage::Database>,
    ) -> Result<Specification, ProviderError>;
}
#[derive(Clone, Default)]
pub struct Builtin {
    pub runtime: Option<Arc<dyn ae_sync::observe::runtime_probe::worker::Source>>,
}
impl Provider for Builtin {
    fn specification(
        &self,
        module: &str,
        database: &Arc<ae_storage::Database>,
    ) -> Result<Specification, ProviderError> {
        match module {
            "aec_tx_pool_metrics_probe" => Ok(Specification::Pool(Default::default())),
            "aec_chain_metrics_probe" => Ok(Specification::Chain {
                database: database.clone(),
                options: Default::default(),
            }),
            "aec_monitor_metrics_probe" => Ok(Specification::Runtime {
                source: self.runtime.clone(),
                options: Default::default(),
            }),
            _ => Err(ProviderError::Undefined),
        }
    }
}
fn part(term: &Term, depth: usize, nodes: &mut usize, bytes: &mut usize) -> Result<Part, Reason> {
    *nodes += 1;
    if depth > 32 || *nodes > 100_000 {
        return Err(Reason::Limit);
    }
    *bytes = bytes.saturating_add(64).saturating_add(match term {
        Term::Atom(s) => s.len(),
        Term::Integer(n) => (n.bits() / 8 + 1) as usize,
        Term::Bits { bytes, .. } => bytes.len(),
        _ => 0,
    });
    if *bytes > crate::configuration::MAX_BYTES {
        return Err(Reason::Limit);
    }
    Ok(match term {
        Term::Atom(s) => Part::Atom(s.clone()),
        Term::Integer(n) => Part::Integer(n.clone()),
        Term::Bits { bytes, length } if length.is_multiple_of(8) && *length / 8 == bytes.len() => {
            Part::Binary(bytes.clone())
        }
        Term::List(v) => Part::List(
            v.iter()
                .map(|v| part(v, depth + 1, nodes, bytes))
                .collect::<Result<_, _>>()?,
        ),
        Term::Tuple(v) => Part::Tuple(
            v.iter()
                .map(|v| part(v, depth + 1, nodes, bytes))
                .collect::<Result<_, _>>()?,
        ),
        _ => return Err(Reason::UnsupportedName),
    })
}
fn name(term: &Term) -> Result<Name, Reason> {
    let Term::List(v) = term else {
        return Err(Reason::FunctionClause);
    };
    let mut nodes = 0;
    let mut bytes = 0;
    v.iter()
        .map(|v| part(v, 0, &mut nodes, &mut bytes))
        .collect()
}
impl Selection {
    pub(super) fn includes_monitor(&self) -> bool {
        let mut selected = false;
        // Leave validation failures and provider calls to ordered installation.
        let result = self.visit(|_, module| {
            selected |= module == "aec_monitor_metrics_probe";
            Ok(())
        });
        result.is_ok() && selected
    }
    pub fn install(
        &self,
        store: &Arc<registry::Store>,
        database: &Arc<ae_storage::Database>,
        provider: &dyn Provider,
    ) -> Result<(), Failure> {
        self.visit(|raw_name, module| {
            let specification = provider
                .specification(module, database)
                .map_err(Reason::Provider)?;
            let name = name(raw_name)?;
            store
                .ensure_ad_hoc(&name, specification)
                .map_err(Reason::Registry)
        })
    }
    fn visit(
        &self,
        mut install: impl FnMut(&Term, &str) -> Result<(), Reason>,
    ) -> Result<(), Failure> {
        let defaults;
        let mut current = match self {
            Self::Explicit(term) => term,
            Self::RustDefault => {
                defaults = Term::List(
                    [
                        ("chain", "aec_chain_metrics_probe"),
                        ("tx_pool", "aec_tx_pool_metrics_probe"),
                    ]
                    .into_iter()
                    .map(|(suffix, module)| {
                        Term::Tuple(vec![
                            Term::List(
                                ["ae", "epoch", "aecore", suffix]
                                    .into_iter()
                                    .map(|s| Term::Atom(s.into()))
                                    .collect(),
                            ),
                            Term::Atom(module.into()),
                        ])
                    })
                    .collect(),
                );
                &defaults
            }
        };
        let mut index = 0;
        let mut tails = 0;
        loop {
            tails += 1;
            if tails > 64 {
                return Err(Failure {
                    index,
                    reason: Reason::Limit,
                });
            }
            let (rows, tail) = match current {
                Term::List(v) => (v, None),
                Term::Improper(v, tail) => (v, Some(tail.as_ref())),
                _ => {
                    return Err(Failure {
                        index,
                        reason: Reason::FunctionClause,
                    });
                }
            };
            for row in rows {
                let result = (|| {
                    if index >= 100_000 {
                        return Err(Reason::Limit);
                    }
                    let Term::Tuple(pair) = row else {
                        return Err(Reason::FunctionClause);
                    };
                    let [name, module] = &pair[..] else {
                        return Err(Reason::FunctionClause);
                    };
                    let module = module.atom().ok_or(Reason::BadArg)?;
                    install(name, module)
                })();
                result.map_err(|reason| Failure { index, reason })?;
                index += 1;
            }
            match tail {
                Some(tail) => current = tail,
                None => return Ok(()),
            }
        }
    }
}
