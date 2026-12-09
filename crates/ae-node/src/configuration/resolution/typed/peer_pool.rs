use super::*;
use std::borrow::Cow;

// The captured constructor reads raw application:get_env data, while each
// eager default independently uses setup:get_env and aeu_env's property lookup.
pub(crate) struct PeerPool<'a> {
    context: &'a Context,
    raw: &'a Term,
}
impl<'a> PeerPool<'a> {
    pub(crate) fn new(context: &'a Context) -> Option<Self> {
        Some(Self {
            context,
            raw: context.operator_environment()?.get("aecore", "peer_pool")?,
        })
    }
    pub(crate) fn raw(&self, key: &str) -> Result<Option<Cow<'a, Term>>, Error> {
        // Native is_list accepts a nonempty cons. proplists may return an
        // earlier match; it fails only if searching reaches an improper tail.
        let (rows, improper) = match self.raw {
            Term::List(rows) => (rows, false),
            Term::Improper(rows, _) => (rows, true),
            _ => return Err(Error::Lookup),
        };
        for row in rows {
            if row.atom() == Some(key) {
                return Ok(Some(Cow::Owned(Term::Atom("true".into()))));
            }
            if let Some(pair) = row.tuple()
                && pair.first().and_then(Term::atom) == Some(key)
            {
                // proplists:get_value stops at this first tuple even when its
                // arity is not two; the caller's already evaluated default wins.
                return Ok((pair.len() == 2).then(|| Cow::Borrowed(&pair[1])));
            }
        }
        if improper {
            Err(Error::Lookup)
        } else {
            Ok(None)
        }
    }
    pub(crate) fn read(
        &self,
        key: &str,
        raw_key: &str,
        user: Option<&Value>,
        fallback: Term,
    ) -> Result<Cow<'a, Term>, Error> {
        let default = if let Some(user) = user {
            value::from_json(user, &mut value::Work::default(), 0)?
        } else {
            self.context.validate()?;
            let expanded = State::new(self.context)?.expand("aecore", self.raw, &[], 0)?;
            match lookup(&expanded, &[key])? {
                Some(selected) => value::Work::default().copy(selected, 0)?,
                None => fallback,
            }
        };
        // This lookup must follow evaluation of default: a raw override does
        // not hide an error from expansion of an otherwise unused sibling.
        Ok(self.raw(raw_key)?.unwrap_or(Cow::Owned(default)))
    }
}
