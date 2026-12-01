use super::*;
use crate::calls::Calls;

impl<S: NodeReader> Calls<S> {
    pub fn serialize_to_binary(&self, limits: Limits) -> Result<Vec<u8>, Error> {
        mtree::serialize(
            self.tree(),
            ObjectTag::CallsMtree,
            "calls",
            &Budget::new(limits),
        )
    }

    pub fn serialize_to_client(&self, limits: Limits) -> Result<String, Error> {
        Ok(ae_codec::api::encode(
            ae_codec::api::ApiType::CallStateTree,
            &self.serialize_to_binary(limits)?,
        ))
    }
}

impl<S: NodeWriter> Calls<S> {
    pub fn deserialize_from_binary(bytes: &[u8], store: S, limits: Limits) -> Result<Self, Error> {
        let tree = mtree::deserialize(bytes, ObjectTag::CallsMtree, store, &Budget::new(limits))?;
        Self::from_root(tree.root_hash(), tree.into_store()).map_err(Error::Contract)
    }
}
