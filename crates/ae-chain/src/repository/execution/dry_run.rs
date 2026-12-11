use super::*;
use crate::dry_run::{self, Selector, StateError};

enum StateSelection {
    Ordinary,
    Repair(bool),
    EndOfEpoch { missing_record: bool },
}
struct Captured<'a, S> {
    snapshot: &'a Snapshot<S>,
    selection: StateSelection,
}
impl<S: Read> dry_run::Source for Captured<'_, S> {
    type State = ae_state::Trees<Overlay<S>, Overlay<S>>;
    type Error = LookupError;
    fn top(&mut self) -> Result<Option<Hash256>, Self::Error> {
        Ok(self.snapshot.repository.status().tip)
    }
    fn key_header(
        &mut self,
        height: &BigInt,
    ) -> Result<Option<ae_codec::headers::KeyHeader>, Self::Error> {
        let Ok(height) = u64::try_from(height) else {
            return Ok(None);
        };
        let view = &self.snapshot.repository;
        let Some(hash) = view.canonical_key(height).map_err(backend)? else {
            return Ok(None);
        };
        let header = view.require_header(hash).map_err(backend)?;
        if !view.is_canonical(hash).map_err(backend)? {
            return Err(backend(Error::Corrupt("canonical key")));
        }
        match header {
            Header::Key(key) if key.common.height == height => Ok(Some(key)),
            _ => Err(backend(Error::Corrupt("canonical key"))),
        }
    }
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>, Self::Error> {
        self.snapshot.repository.header(hash).map_err(backend)
    }
    fn state(&mut self, hash: Hash256) -> Result<Self::State, StateError<Self::Error>> {
        let view = &self.snapshot.repository;
        let trees = match &mut self.selection {
            StateSelection::Repair(key_child) => {
                view.insertion_trees(hash, *key_child, self.snapshot.config.overlays)
            }
            StateSelection::Ordinary => view.trees(hash, self.snapshot.config.overlays),
            StateSelection::EndOfEpoch { missing_record } => {
                match view.trees_if_present(hash, self.snapshot.config.overlays) {
                    Ok(Some(trees)) => Ok(trees),
                    Ok(None) => {
                        *missing_record = true;
                        return Err(StateError::GarbageCollected);
                    }
                    Err(error) => Err(error),
                }
            }
        };
        match trees {
            Ok(trees) => Ok(trees),
            Err(Error::Pruned { .. }) => Err(StateError::GarbageCollected),
            Err(Error::Missing(h)) if h == hash => Err(StateError::GarbageCollected),
            Err(e) => Err(StateError::Source(backend(e))),
        }
    }
}
impl<S: Read> Snapshot<S> {
    // Returned trees contain only disposable overlays over this same captured
    // repository. Both VM environments and history remain bound to its reader.
    pub fn dry_run_view(
        &self,
        selector: &Selector,
    ) -> Result<Arc<ContractView<S>>, dry_run::Error<LookupError>> {
        let selected = dry_run::select(
            &mut Captured {
                snapshot: self,
                selection: StateSelection::Ordinary,
            },
            selector,
        )?;
        self.selected_view(selected).map_err(dry_run::Error::Source)
    }
    // Only an actual absent state record becomes None. Header selection,
    // retained-floor checks, tree decoding and history keep their errors.
    pub(crate) fn eoe_view(
        &self,
        hash: Hash256,
    ) -> Result<Option<Arc<ContractView<S>>>, LookupError> {
        let mut captured = Captured {
            snapshot: self,
            selection: StateSelection::EndOfEpoch {
                missing_record: false,
            },
        };
        let selected = dry_run::select(&mut captured, &Selector::Hash(hash));
        match selected {
            Err(dry_run::Error::StateGarbageCollected)
                if matches!(
                    captured.selection,
                    StateSelection::EndOfEpoch {
                        missing_record: true
                    }
                ) =>
            {
                Ok(None)
            }
            result => self
                .selected_view(result.map_err(selection_error)?)
                .map(Some),
        }
    }
    // Maintenance may consume the retained predecessor immediately below the
    // public read floor when reconstructing its key child, as insertion does.
    pub(crate) fn repair_view(
        &self,
        hash: Hash256,
        key_child: bool,
    ) -> Result<Arc<ContractView<S>>, dry_run::Error<LookupError>> {
        let selected = dry_run::select(
            &mut Captured {
                snapshot: self,
                selection: StateSelection::Repair(key_child),
            },
            &Selector::Hash(hash),
        )?;
        self.selected_view(selected).map_err(dry_run::Error::Source)
    }
}
