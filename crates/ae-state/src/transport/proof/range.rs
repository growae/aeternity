use super::*;
use ae_trie::IteratorOptions;
use std::num::NonZeroUsize;

// aeu_mp_trees accepts exactly one range restriction besides the cursor.
#[derive(Clone, Debug, Default)]
pub enum ProofRange {
    #[default]
    All,
    WithPrefix(Nibbles),
    MaxPathLength(NonZeroUsize),
}

// The native iterator and subtree APIs read the supplied proof database.
// They do not replace Proof::verify. One view shares a single work budget
// across all seeks and all reads through derived subtrees.
pub struct ProofView<'a> {
    tree: Trie<Reader<'a, Budget>>,
}

impl Proof {
    pub fn view(&self, limits: Limits) -> Result<ProofView<'_>, Error> {
        let reader = Reader {
            proof: self,
            budget: Budget::new(limits),
        };
        let tree = Trie::from_root(Some(self.root), reader).map_err(read_error)?;
        Ok(ProofView { tree })
    }
}

fn read_error(error: ae_trie::Error) -> Error {
    match Error::from(error) {
        Error::ResourceLimit => Error::ResourceLimit,
        _ => Error::BadProof,
    }
}

impl ProofView<'_> {
    fn path(&self, key: &[u8]) -> Result<Nibbles, Error> {
        let budget = &self.tree.store().budget;
        if key.len() > budget.limits.max_key_bytes {
            return Err(Error::ResourceLimit);
        }
        budget.charge(key.len().saturating_mul(2))?;
        Ok(Nibbles::from_bytes(key))
    }

    pub fn read_only_subtree(&self, prefix: &[u8]) -> Result<Trie<impl NodeReader + '_>, Error> {
        self.tree
            .read_only_subtree(&self.path(prefix)?)
            .map_err(read_error)
    }

    pub fn iterator_from(
        &self,
        key: &[u8],
        range: ProofRange,
    ) -> Result<impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), Error>> + '_, Error> {
        let after = self.path(key)?;
        let mut options = IteratorOptions::default();
        match range {
            ProofRange::All => {}
            ProofRange::WithPrefix(prefix) => {
                if !after.as_slice().starts_with(prefix.as_slice()) {
                    return Err(Error::BadProof);
                }
                options.prefix = Some(prefix);
            }
            ProofRange::MaxPathLength(length) => options.max_nibbles = Some(length.get()),
        }
        if !key.is_empty() {
            options.after = Some(after);
        }
        let budget = &self.tree.store().budget;
        let mut iter = self
            .tree
            .iter_with_options(options)
            .with_key_limit(budget.limits.max_key_bytes.saturating_mul(2));
        let mut done = false;
        Ok(std::iter::from_fn(move || {
            if done {
                return None;
            }
            let result = iter.next()?.map_err(read_error).and_then(|(path, value)| {
                let TreeValue::Bytes(value) = value else {
                    return Err(Error::BadProof);
                };
                let key = byte_key(&path).map_err(|_| Error::BadProof)?;
                budget.entry(&key)?;
                budget.charge(value.len())?;
                Ok((key, value))
            });
            done = result.is_err();
            Some(result)
        }))
    }
}
