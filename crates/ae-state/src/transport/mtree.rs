use super::*;
use ae_codec::object::FieldType as T;
use ae_codec::object::Value as V;

pub(super) fn serialize<S: NodeReader>(
    tree: &Trie<S>,
    tag: ObjectTag,
    name: &str,
    b: &Budget,
) -> Result<Vec<u8>, Error> {
    let reader = ReadBudget {
        store: tree.store(),
        budget: b,
    };
    let view = Trie::from_root(tree.root_hash(), reader)?;
    let row_tag = ae_types::Unsigned::from(ObjectTag::MtreeValue as u64);
    let row_version = ae_types::Unsigned::from(version(ObjectTag::MtreeValue));
    let mut values = vec![];
    for row in view.iter() {
        let (key, value) = row?;
        let key = byte_key(&key)?;
        b.entry(&key)?;
        let ae_trie::Value::Bytes(value) = value else {
            return Err(Error::InvalidValue);
        };
        b.charge(value.len())?;
        // aeu_mtrees:serialize/1 wraps each key and value as two binary
        // fields. Borrow them directly and keep the work charges unchanged.
        let row = rlp::encode_list(&[
            rlp::Rlp::Bytes(row_tag.as_bytes()),
            rlp::Rlp::Bytes(row_version.as_bytes()),
            rlp::Rlp::Bytes(&key),
            rlp::Rlp::Bytes(&value),
        ]);
        b.charge(row.len())?;
        values.push(V::Binary(row));
    }
    values.reverse();
    let mtree = encode(
        ObjectTag::Mtree,
        vec![("values", T::List(Box::new(T::Binary)), V::List(values))],
    )?;
    b.charge(mtree.len())?;
    let out = encode(tag, vec![(name, T::Binary, V::Binary(mtree))])?;
    b.charge(out.len())?;
    Ok(out)
}
pub(super) fn deserialize<S: NodeWriter>(
    bytes: &[u8],
    tag: ObjectTag,
    store: S,
    b: &Budget,
) -> Result<Trie<S>, Error> {
    let mut wrapper = b.decode(bytes, tag, &[T::Binary])?.into_iter();
    let Some(V::Binary(mtree)) = wrapper.next() else {
        return Err(Error::InvalidValue);
    };
    let mut content = b
        .decode(&mtree, ObjectTag::Mtree, &[T::List(Box::new(T::Binary))])?
        .into_iter();
    let Some(V::List(values)) = content.next() else {
        return Err(Error::InvalidValue);
    };
    let mut tree = Trie::new(WriteBudget { store, budget: b });
    // aeu_mtrees exports in descending order. Preserve ordered insert
    // semantics for noncanonical input, including empty values.
    let mut pending: Vec<(Nibbles, Vec<u8>)> = Vec::new();
    for v in values {
        let V::Binary(bytes) = v else {
            return Err(Error::InvalidValue);
        };
        let mut fields = b
            .decode(&bytes, ObjectTag::MtreeValue, &[T::Binary, T::Binary])?
            .into_iter();
        let (Some(V::Binary(key)), Some(V::Binary(value))) = (fields.next(), fields.next()) else {
            return Err(Error::InvalidValue);
        };
        b.entry(&key)?;
        let key = Nibbles::from_bytes(&key);
        if !b.preserve_cache_history
            && !value.is_empty()
            && !key.as_slice().is_empty()
            && tree.root_hash().is_none()
            && pending.last().is_none_or(|(prev, _)| *prev > key)
        {
            b.charge(key.as_slice().len())?;
            b.charge(value.capacity())?;
            reserve_row(&mut pending, b)?;
            pending.push((key, value));
            continue;
        }
        if !pending.is_empty() {
            pending.reverse();
            tree = Trie::from_sorted_bytes(tree.into_store(), &pending)?;
            pending.clear();
        }
        if !tree.insert_if_absent(&key, ae_trie::Value::Bytes(value))? {
            return Err(Error::AlreadyPresent);
        }
    }
    if !pending.is_empty() {
        pending.reverse();
        tree = Trie::from_sorted_bytes(tree.into_store(), &pending)?;
    }
    finish_import(tree)
}
