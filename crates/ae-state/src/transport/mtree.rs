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
    use rlp::Rlp;
    let [mtree] = b.binary_fields(bytes, tag)?;
    let fields = b.checked_fields(mtree, ObjectTag::Mtree, 1)?;
    let [Rlp::List(values)] = fields.as_slice() else {
        return Err(object::ObjectError::WrongType.into());
    };
    // A malformed outer list takes precedence over any inner row error.
    if values.iter().any(|item| !matches!(item, Rlp::Bytes(_))) {
        return Err(object::ObjectError::WrongType.into());
    }
    let mut tree = Trie::new(WriteBudget { store, budget: b });
    // aeu_mtrees exports in descending order. Preserve ordered insert
    // semantics for noncanonical input, including empty values.
    // The decoded envelope borrows the input until the bulk builder
    // emits owned trie nodes. Only the ordered fallback needs owned values.
    let mut pending: Vec<(Nibbles, &[u8])> = Vec::new();
    for row in values {
        let Rlp::Bytes(bytes) = row else {
            return Err(object::ObjectError::WrongType.into());
        };
        let [key, value] = b.binary_fields(bytes, ObjectTag::MtreeValue)?;
        b.entry(key)?;
        let key = Nibbles::from_bytes(key);
        if !b.preserve_cache_history
            && !value.is_empty()
            && !key.as_slice().is_empty()
            && tree.root_hash().is_none()
            && pending.last().is_none_or(|(prev, _)| *prev > key)
        {
            b.charge(key.as_slice().len())?;
            b.charge(value.len())?;
            reserve_row(&mut pending, b)?;
            pending.push((key, value));
            continue;
        }
        if !pending.is_empty() {
            pending.reverse();
            tree = Trie::from_sorted_bytes(tree.into_store(), &pending)?;
            pending.clear();
        }
        if !tree.insert_if_absent(&key, ae_trie::Value::Bytes(value.to_vec()))? {
            return Err(Error::AlreadyPresent);
        }
    }
    if !pending.is_empty() {
        pending.reverse();
        tree = Trie::from_sorted_bytes(tree.into_store(), &pending)?;
    }
    finish_import(tree)
}
