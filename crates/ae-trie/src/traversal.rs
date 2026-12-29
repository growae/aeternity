use super::*;

impl<S: NodeReader> Trie<S> {
    pub fn iter(&self) -> TrieIterator<'_, S> {
        self.iter_with_options(IteratorOptions::default())
    }
    pub fn iter_with_options(&self, options: IteratorOptions) -> TrieIterator<'_, S> {
        TrieIterator {
            store: &self.store,
            path: Vec::new(),
            stack: vec![(0, None, self.root_reference())],
            options,
            failed: false,
            key_limit: None,
        }
    }

    // The union of the point proofs for the returned keys. This does not
    // prove absence at the range boundaries.
    pub fn proof_for_range(&self, options: IteratorOptions) -> Result<MemoryStore, Error> {
        let mut proof = MemoryStore::default();
        self.visit_proof_for_range(options, |hash, bytes| proof.put_node(hash, bytes))?;
        Ok(proof)
    }

    /// Visit committed paths in traversal order. Shared subtrees can emit
    /// the same hash more than once. Discard partial results on failure.
    pub fn visit_proof_for_range<E: From<Error>>(
        &self,
        options: IteratorOptions,
        mut visit: impl FnMut(Hash256, Vec<u8>) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut iter = self.iter_with_options(options);
        let mut pending = Vec::new();
        while let Some(row) = iter.next_with(|depth, reference| {
            // A compressed path may turn out to miss the range. Keep only
            // uncommitted ancestors of the current node on the DFS stack.
            while pending.last().is_some_and(|(d, _, _)| *d >= depth) {
                pending.pop();
            }
            read_node_with(reference, &self.store, |hash, bytes| {
                pending.push((depth, hash, bytes));
            })
        }) {
            row?;
            for (_, hash, bytes) in pending.drain(..) {
                visit(hash, bytes)?;
            }
        }
        Ok(())
    }

    pub fn reachable_nodes(&self) -> Result<MemoryStore, Error> {
        let mut output = MemoryStore::default();
        let mut pending = vec![self.root_reference()];
        while let Some(reference) = pending.pop() {
            if let Reference::Hash(hash) = reference {
                if output.nodes.contains_key(&hash) {
                    continue;
                }
                let bytes = self.store.node(&hash)?.ok_or(Error::MissingNode(hash))?;
                output.put_node(hash, bytes)?;
            }
            match read_node(&reference, &self.store)? {
                Node::Extension { child, .. } => pending.push(Reference::Hash(child)),
                Node::Branch { children, .. } => {
                    pending.extend(children.iter().filter(|r| !r.is_empty()).cloned())
                }
                _ => {}
            }
        }
        Ok(output)
    }

    pub fn read_only_subtree(&self, prefix: &Nibbles) -> Result<Trie<ReadView<'_, S>>, Error> {
        let mut reference = self.root_reference();
        let mut remaining = prefix.as_slice();
        let mut overlay = MemoryStore::default();
        let root = loop {
            match read_node(&reference, &self.store)? {
                Node::Empty if remaining.is_empty() => break None,
                Node::Empty => return Err(Error::NoSuchSubtree),
                Node::Leaf { path, .. } => {
                    if path == remaining {
                        break None;
                    }
                    return Err(Error::NoSuchSubtree);
                }
                Node::Extension { path, child } => {
                    if !remaining.starts_with(&path) {
                        return Err(Error::NoSuchSubtree);
                    }
                    remaining = &remaining[path.len()..];
                    reference = Reference::Hash(child);
                }
                Node::Branch { children, .. } => {
                    if let Some((first, rest)) = remaining.split_first() {
                        reference = children[usize::from(*first)].clone();
                        remaining = rest;
                    } else {
                        let node = store_node(
                            Node::Branch {
                                children,
                                value: Value::empty(),
                            },
                            &mut overlay,
                        )?;
                        break Some(force_hash(node, &mut overlay)?);
                    }
                }
            }
        };
        Ok(Trie {
            root,
            store: ReadView {
                overlay,
                backing: &self.store,
            },
        })
    }
}

pub struct ReadView<'a, S> {
    overlay: MemoryStore,
    backing: &'a S,
}
// Retain the synthetic subtree root and a backing-store handle without
// enumerating/copying the reachable subtree. Cloning the handle must preserve
// access to immutable content-addressed nodes.
#[derive(Debug, Clone)]
pub struct OwnedReadView<S> {
    overlay: MemoryStore,
    backing: S,
}
impl<S> OwnedReadView<S> {
    pub fn new(backing: S) -> Self {
        Self {
            overlay: MemoryStore::default(),
            backing,
        }
    }
}
impl<S: NodeReader> NodeReader for OwnedReadView<S> {
    fn verify_node_hashes(&self) -> bool {
        self.backing.verify_node_hashes()
    }
    fn decode_limits(&self) -> rlp::DecodeLimits {
        self.backing.decode_limits()
    }

    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
        match self.overlay.node(hash)? {
            Some(bytes) => Ok(Some(bytes)),
            None => self.backing.node(hash),
        }
    }
}
impl<S: NodeReader + Clone> Trie<S> {
    pub fn owned_read_only_subtree(
        &self,
        prefix: &Nibbles,
    ) -> Result<Trie<OwnedReadView<S>>, Error> {
        let subtree = self.read_only_subtree(prefix)?;
        Ok(Trie {
            root: subtree.root,
            store: OwnedReadView {
                overlay: subtree.store.overlay,
                backing: self.store.clone(),
            },
        })
    }
}
impl<S: NodeReader> NodeReader for ReadView<'_, S> {
    fn verify_node_hashes(&self) -> bool {
        self.backing.verify_node_hashes()
    }
    fn decode_limits(&self) -> rlp::DecodeLimits {
        self.backing.decode_limits()
    }
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
        match self.overlay.node(hash)? {
            Some(bytes) => Ok(Some(bytes)),
            None => self.backing.node(hash),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct IteratorOptions {
    pub after: Option<Nibbles>,
    pub prefix: Option<Nibbles>,
    pub max_nibbles: Option<usize>,
}
pub struct TrieIterator<'a, S> {
    store: &'a S,
    // Depth-first traversal keeps every pending parent on this path.
    // Retain its length and the branch edge instead of copying whole
    // prefixes for siblings. The root and extensions have no extra edge.
    path: Vec<u8>,
    stack: Vec<(usize, Option<u8>, Reference)>,
    options: IteratorOptions,
    failed: bool,
    key_limit: Option<usize>,
}
impl<S: NodeReader> TrieIterator<'_, S> {
    // An operational bound, unlike max_nibbles (which filters results).
    // Failing a traversal must never look like the end of a complete scan.
    pub fn with_key_limit(mut self, nibbles: usize) -> Self {
        self.key_limit = Some(nibbles);
        self
    }
    fn fail_limit(&mut self) -> Option<Result<(Nibbles, Value), Error>> {
        self.failed = true;
        self.stack.clear();
        Some(Err(Error::ResourceLimit))
    }
    fn accepted(&self) -> bool {
        let key = self.path.as_slice();
        self.options
            .after
            .as_ref()
            .is_none_or(|k| key > k.as_slice())
            && self
                .options
                .prefix
                .as_ref()
                .is_none_or(|p| key.starts_with(p.as_slice()))
            && self.options.max_nibbles.is_none_or(|n| key.len() <= n)
    }
}
impl<S: NodeReader> Iterator for TrieIterator<'_, S> {
    type Item = Result<(Nibbles, Value), Error>;
    fn next(&mut self) -> Option<Self::Item> {
        let store = self.store;
        self.next_with(|_, reference| read_node(reference, store))
    }
}
impl<S: NodeReader> TrieIterator<'_, S> {
    fn next_with(
        &mut self,
        mut read: impl FnMut(usize, &Reference) -> Result<Node, Error>,
    ) -> Option<Result<(Nibbles, Value), Error>> {
        if self.failed {
            return None;
        }
        while let Some((depth, edge, reference)) = self.stack.pop() {
            let path = &mut self.path;
            debug_assert!(depth <= path.len());
            path.truncate(depth);
            if let Some(nibble) = edge {
                path.push(nibble);
            }
            if self.key_limit.is_some_and(|n| path.len() > n) {
                return self.fail_limit();
            }
            // Seek past whole subtrees below an exclusive cursor. A prefix of
            // the cursor still needs traversal to find its later descendants.
            if self.options.after.as_ref().is_some_and(|after| {
                path.as_slice() < after.as_slice() && !after.as_slice().starts_with(path)
            }) {
                continue;
            }
            if self.options.max_nibbles.is_some_and(|n| path.len() > n) {
                continue;
            }
            if self
                .options
                .prefix
                .as_ref()
                .is_some_and(|p| !p.0.starts_with(path) && !path.starts_with(&p.0))
            {
                continue;
            }
            let node = match read(path.len(), &reference) {
                Ok(node) => node,
                Err(e) => {
                    self.failed = true;
                    return Some(Err(e));
                }
            };
            match node {
                Node::Empty => {}
                Node::Leaf { path: tail, value } => {
                    if self.key_limit.is_some_and(|n| tail.len() > n - path.len()) {
                        return self.fail_limit();
                    }
                    path.extend(tail);
                    if self.accepted() {
                        return Some(Ok((Nibbles(self.path.clone()), value)));
                    }
                }
                Node::Extension { path: tail, child } => {
                    if self.key_limit.is_some_and(|n| tail.len() > n - path.len()) {
                        return self.fail_limit();
                    }
                    path.extend(tail);
                    self.stack.push((path.len(), None, Reference::Hash(child)));
                }
                Node::Branch { children, value } => {
                    if self.key_limit == Some(path.len())
                        && children.iter().any(|child| !child.is_empty())
                    {
                        return self.fail_limit();
                    }
                    for (n, child) in children.into_iter().enumerate().rev() {
                        if !child.is_empty() {
                            self.stack.push((path.len(), Some(n as u8), child));
                        }
                    }
                    if !value.is_empty() && self.accepted() {
                        return Some(Ok((Nibbles(self.path.clone()), value)));
                    }
                }
            }
        }
        None
    }
}

// Only the root is retained. Building each final subtree once avoids
// serializing and reading a new set of ancestors for every insertion.
pub fn transaction_root<'a>(
    signed_transactions: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Hash256, Error> {
    let mut entries = Vec::new();
    for (position, transaction) in signed_transactions.into_iter().enumerate() {
        // put(key, empty) deletes the key. Positions are unique, so gaps
        // can be skipped as long as later transactions keep their indices.
        if !transaction.is_empty() {
            let position = u64::try_from(position).map_err(|_| Error::InvalidNode)?;
            let key = ae_types::Unsigned::from(position);
            entries.push((Nibbles::from_bytes(key.as_bytes()), transaction));
        }
    }
    if entries.is_empty() {
        return Ok(Hash256::ZERO);
    }
    // aec_txs_trees uses minimal unsigned big-endian keys. Numeric order
    // stops being lexicographic at 256 (01 00), a descendant of 1 (01).
    entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    // Parents consume the completed child references directly. No node
    // will be looked up again while computing this commitment.
    build_sorted(&entries, |_, _| Ok(()))
}

impl<S: NodeWriter> Trie<S> {
    // Build only the final nodes. The input must contain one nonempty
    // value per nonempty key, in strictly ascending nibble order.
    pub fn from_sorted_bytes<B: AsRef<[u8]>>(
        mut store: S,
        entries: &[(Nibbles, B)],
    ) -> Result<Self, Error> {
        if entries.is_empty() {
            return Ok(Self::new(store));
        }
        if entries[0].0.as_slice().is_empty() {
            return Err(Error::EmptyKey);
        }
        if entries.windows(2).any(|pair| pair[0].0 >= pair[1].0)
            || entries.iter().any(|(_, v)| v.as_ref().is_empty())
        {
            return Err(Error::InvalidNode);
        }
        let root = build_sorted(entries, |hash, bytes| store.put_node(hash, bytes))?;
        Ok(Self::from_root_lazy(Some(root), store))
    }
}

// The first and last sorted keys determine each shared prefix. State keys
// can nest far more deeply than transaction indices. Keep the unfinished
// path on a work stack instead of recursing for each nibble.
fn build_sorted<B: AsRef<[u8]>>(
    entries: &[(Nibbles, B)],
    mut emit: impl FnMut(Hash256, Vec<u8>) -> Result<(), Error>,
) -> Result<Hash256, Error> {
    enum Step<'a, B> {
        Visit(&'a [(Nibbles, B)], usize),
        Extend(&'a [u8]),
        Branch(u16, &'a [u8]),
    }
    let mut steps = vec![Step::Visit(entries, 0)];
    let mut ready = Vec::new();
    while let Some(step) = steps.pop() {
        match step {
            Step::Visit(rows, depth) => {
                let (key, value) = &rows[0];
                let path = &key.as_slice()[depth..];
                if rows.len() == 1 {
                    let bytes = path_bytes(path, true, Rlp::Bytes(value.as_ref()));
                    ready.push(Reference::encoded(bytes, &mut emit)?);
                    continue;
                }
                let last = &rows[rows.len() - 1].0.as_slice()[depth..];
                let shared = common(path, last);
                if shared != 0 {
                    steps.push(Step::Extend(&path[..shared]));
                    steps.push(Step::Visit(rows, depth + shared));
                    continue;
                }
                let (value, rest) = if path.is_empty() {
                    (value.as_ref(), &rows[1..])
                } else {
                    (&[][..], rows)
                };
                // Schedule children in ascending order. They complete in
                // reverse order, leaving the lowest slot on top of ready.
                let at = steps.len();
                let mut slots = 0_u16;
                for group in rest.chunk_by(|a, b| a.0.as_slice()[depth] == b.0.as_slice()[depth]) {
                    slots |= 1 << group[0].0.as_slice()[depth];
                    steps.push(Step::Visit(group, depth + 1));
                }
                steps.insert(at, Step::Branch(slots, value));
            }
            Step::Extend(path) => {
                // An extension always points to a hash, even for short children.
                let child = ready
                    .pop()
                    .ok_or(Error::InvalidNode)?
                    .into_hash(&mut emit)?;
                let bytes = path_bytes(path, false, Rlp::Bytes(child.as_ref()));
                ready.push(Reference::encoded(bytes, &mut emit)?);
            }
            Step::Branch(mut slots, value) => {
                let mut children = std::array::from_fn(|_| Reference::Empty);
                while slots != 0 {
                    let slot = slots.trailing_zeros() as usize;
                    slots &= slots - 1;
                    children[slot] = ready.pop().ok_or(Error::InvalidNode)?;
                }
                let bytes = branch_bytes(&children, Rlp::Bytes(value));
                ready.push(Reference::encoded(bytes, &mut emit)?);
            }
        }
    }
    debug_assert_eq!(ready.len(), 1);
    ready.pop().ok_or(Error::InvalidNode)?.into_hash(&mut emit)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sorted_bytes_match_sequential_inserts_at_branch_and_inline_boundaries() {
        let mut rows = Vec::new();
        for n in 0..16u8 {
            for suffix in [vec![], vec![0], vec![1, 2, 3], vec![1, 2, 3, 0], vec![15]] {
                let mut key = vec![10, 11, 12, n];
                key.extend(suffix);
                rows.push((
                    Nibbles::new(key).unwrap(),
                    vec![n + 1; (rows.len() * 7) % 58 + 1],
                ));
            }
        }
        let mut sequential = Trie::default();
        for i in 0..=rows.len() {
            let bulk = Trie::from_sorted_bytes(MemoryStore::default(), &rows[..i]).unwrap();
            assert_eq!(bulk.root_hash(), sequential.root_hash());
            assert_eq!(
                bulk.iter().collect::<Vec<_>>(),
                sequential.iter().collect::<Vec<_>>()
            );
            if let Some((key, value)) = rows.get(i) {
                sequential.put(key, Value::Bytes(value.clone())).unwrap();
            }
        }
        let deep: Vec<_> = (1..=1024)
            .map(|n| (Nibbles::new(vec![1; n]).unwrap(), [1]))
            .collect();
        let tree = Trie::from_sorted_bytes(MemoryStore::default(), &deep).unwrap();
        assert_eq!(
            tree.get(&deep.last().unwrap().0).unwrap(),
            Some(Value::Bytes(vec![1]))
        );
    }
    #[test]
    fn sorted_build_emits_short_extension_children_and_propagates_write_failures() {
        // Tiny leaves form an inline branch, but its parent extension must
        // persist it by hash. The final root is also always hashed.
        let entries = [
            (Nibbles::from_bytes(&[0x10]), [1]),
            (Nibbles::from_bytes(&[0x11]), [2]),
        ];
        let mut writes = Vec::new();
        let root = build_sorted(&entries, |hash, bytes| {
            assert_eq!(blake2b_256(&bytes), hash);
            writes.push((hash, bytes));
            Ok(())
        })
        .unwrap();
        assert_eq!(writes.len(), 2);
        assert!(writes[0].1.len() < 32);
        assert_eq!(writes[1].0, root);
        let bulk = Trie::from_sorted_bytes(MemoryStore::default(), &entries).unwrap();
        assert_eq!(bulk.root_hash(), Some(root));
        for (hash, raw) in &writes {
            assert_eq!(bulk.store().nodes().get(hash), Some(raw));
        }
        for cut in 0..writes.len() {
            let mut count = 0;
            let err = build_sorted(&entries, |hash, bytes| {
                assert_eq!((hash, bytes), writes[count]);
                count += 1;
                if count == cut + 1 {
                    Err(Error::ResourceLimit)
                } else {
                    Ok(())
                }
            });
            assert_eq!(err, Err(Error::ResourceLimit));
            assert_eq!(count, cut + 1);
        }
    }
    #[test]
    fn sorted_import_rejects_empty_or_repeated_keys_and_nonascending_rows() {
        let one = Nibbles::from_bytes(&[1]);
        let two = Nibbles::from_bytes(&[2]);
        let build =
            |rows: &[(Nibbles, &[u8])]| Trie::from_sorted_bytes(MemoryStore::default(), rows);
        assert_eq!(
            build(&[(Nibbles::from_bytes(&[]), &[7])]).unwrap_err(),
            Error::EmptyKey
        );
        assert_eq!(
            build(&[(one.clone(), &[])]).unwrap_err(),
            Error::InvalidNode
        );
        assert_eq!(
            build(&[(one.clone(), &[1]), (one.clone(), &[2])]).unwrap_err(),
            Error::InvalidNode
        );
        assert_eq!(
            build(&[(two, &[1]), (one, &[2])]).unwrap_err(),
            Error::InvalidNode
        );
    }

    fn fixture() -> Trie {
        let mut tree = Trie::default();
        for key in [vec![1], vec![1, 2], vec![1, 2, 3], vec![1, 3], vec![2]] {
            tree.put(&Nibbles::new(key.clone()).unwrap(), Value::Bytes(key))
                .unwrap();
        }
        tree
    }
    #[test]
    fn range_proof_matches_only_paths_of_returned_keys() {
        let mut tree = fixture();
        for (index, key) in [
            vec![1, 2, 3, 4, 1],
            vec![1, 2, 3, 4, 2],
            vec![1, 3, 4, 5, 6],
            vec![1, 4, 1, 2, 3],
            vec![1, 5],
            vec![3, 1, 0],
        ]
        .into_iter()
        .enumerate()
        {
            tree.put(&Nibbles(key), Value::Bytes(vec![index as u8; 40]))
                .unwrap();
        }
        let all = tree.iter().collect::<Result<Vec<_>, _>>().unwrap();
        for after in [
            None,
            Some(vec![1]),
            Some(vec![1, 2, 3, 4, 1]),
            Some(vec![4]),
        ] {
            for prefix in [
                None,
                Some(vec![1]),
                Some(vec![1, 2, 3, 4]),
                Some(vec![1, 4, 2]),
            ] {
                for max in [None, Some(0), Some(2), Some(4), Some(5)] {
                    let mut expected = MemoryStore::default();
                    for (k, _) in &all {
                        if after.as_ref().is_some_and(|a| k.0 <= *a)
                            || prefix.as_ref().is_some_and(|p| !k.0.starts_with(p))
                            || max.is_some_and(|m| k.0.len() > m)
                        {
                            continue;
                        }
                        for (hash, bytes) in tree.lookup_with_proof(k).unwrap().1.nodes() {
                            expected.put_node(*hash, bytes.clone()).unwrap();
                        }
                    }
                    let options = IteratorOptions {
                        after: after.clone().map(Nibbles),
                        prefix: prefix.clone().map(Nibbles),
                        max_nibbles: max,
                    };
                    assert_eq!(tree.proof_for_range(options).unwrap(), expected);
                }
            }
        }
    }
    #[test]
    fn ordered_ranges_and_read_only_subtree_exclude_prefix_value() {
        let tree = fixture();
        let keys: Vec<_> = tree.iter().map(|x| x.unwrap().0.0).collect();
        assert_eq!(
            keys,
            vec![vec![1], vec![1, 2], vec![1, 2, 3], vec![1, 3], vec![2]]
        );
        let options = IteratorOptions {
            after: Some(Nibbles(vec![1])),
            prefix: Some(Nibbles(vec![1])),
            max_nibbles: Some(2),
        };
        let keys: Vec<_> = tree
            .iter_with_options(options)
            .map(|x| x.unwrap().0.0)
            .collect();
        assert_eq!(keys, vec![vec![1, 2], vec![1, 3]]);
        let subtree = tree.read_only_subtree(&Nibbles(vec![1])).unwrap();
        let keys: Vec<_> = subtree.iter().map(|x| x.unwrap().0.0).collect();
        assert_eq!(keys, vec![vec![2], vec![2, 3], vec![3]]);
        assert_eq!(
            tree.read_only_subtree(&Nibbles(vec![0]))
                .unwrap()
                .root_hash(),
            None
        );
        assert!(tree.read_only_subtree(&Nibbles(vec![0, 1])).is_err());
    }
    #[test]
    fn iteration_restores_ancestors_across_extensions_and_deferred_siblings() {
        let mut rows = Vec::new();
        let mut prefix = vec![4, 5, 6];
        for depth in 1..=64u8 {
            // This branch has a value, a deeper descendant and a later sibling.
            rows.push((Nibbles(prefix.clone()), vec![depth; 40]));
            let mut sibling = prefix.clone();
            sibling.extend([15, depth % 16]);
            rows.push((Nibbles(sibling), vec![depth]));
            prefix.extend([0, 1, 2]);
        }
        rows.push((Nibbles(prefix), vec![99]));
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let tree = Trie::from_sorted_bytes(MemoryStore::default(), &rows).unwrap();
        let actual = tree.iter().collect::<Result<Vec<_>, _>>().unwrap();
        let expected = rows
            .into_iter()
            .map(|(key, value)| (key, Value::Bytes(value)))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn exclusive_cursor_seeks_without_reading_earlier_subtrees() {
        use std::cell::Cell;
        struct Counted {
            store: MemoryStore,
            reads: Cell<usize>,
        }
        impl NodeReader for Counted {
            fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
                self.reads.set(self.reads.get() + 1);
                self.store.node(hash)
            }
        }
        let mut tree = Trie::default();
        for n in 0u16..4096 {
            tree.put(
                &Nibbles::from_bytes(&n.to_be_bytes()),
                Value::Bytes(vec![42; 64]),
            )
            .unwrap();
        }
        let counted = Counted {
            store: tree.store().clone(),
            reads: Cell::new(0),
        };
        let tree = Trie::from_root(tree.root_hash(), counted).unwrap();
        tree.store().reads.set(0);
        let rows = tree
            .iter_with_options(IteratorOptions {
                after: Some(Nibbles::from_bytes(&4090u16.to_be_bytes())),
                ..Default::default()
            })
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            rows.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
            (4091u16..4096)
                .map(|n| Nibbles::from_bytes(&n.to_be_bytes()))
                .collect::<Vec<_>>()
        );
        assert!(
            tree.store().reads.get() < 20,
            "{}",
            tree.store().reads.get()
        );
        let small = fixture();
        let all = small.iter().collect::<Result<Vec<_>, _>>().unwrap();
        for cursor in [
            vec![],
            vec![0],
            vec![1],
            vec![1, 1],
            vec![1, 2],
            vec![1, 2, 2],
            vec![1, 2, 3],
            vec![1, 2, 3, 0],
            vec![1, 4],
            vec![2],
            vec![3],
        ] {
            for prefix in [None, Some(Nibbles(vec![1])), Some(Nibbles(vec![1, 2]))] {
                for max in [None, Some(1), Some(2), Some(3)] {
                    let expected = all
                        .iter()
                        .filter(|(k, _)| {
                            k.0 > cursor
                                && prefix.as_ref().is_none_or(|p| k.0.starts_with(&p.0))
                                && max.is_none_or(|m| k.0.len() <= m)
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    let got = small
                        .iter_with_options(IteratorOptions {
                            after: Some(Nibbles(cursor.clone())),
                            prefix: prefix.clone(),
                            max_nibbles: max,
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                    assert_eq!(got, expected, "{cursor:?} {prefix:?} {max:?}");
                }
            }
        }
    }
    #[test]
    fn reachability_drops_obsolete_nodes_without_losing_current_values() {
        let mut tree = fixture();
        tree.put(&Nibbles(vec![1]), Value::Bytes(vec![42; 100]))
            .unwrap();
        let compact = tree.reachable_nodes().unwrap();
        assert!(compact.nodes().len() < tree.store().nodes().len());
        let reopened = Trie::from_root(tree.root_hash(), compact).unwrap();
        assert_eq!(
            tree.iter().collect::<Vec<_>>(),
            reopened.iter().collect::<Vec<_>>()
        );
    }
    #[test]
    fn empty_transaction_root_is_zero_and_order_is_committed() {
        assert_eq!(transaction_root([]).unwrap(), Hash256::ZERO);
        assert_ne!(
            transaction_root([&b"a"[..], &b"b"[..]]).unwrap(),
            transaction_root([&b"b"[..], &b"a"[..]]).unwrap()
        );
    }

    fn incremental(txs: &[Vec<u8>]) -> Hash256 {
        let mut tree = Trie::default();
        for (position, tx) in txs.iter().enumerate() {
            let key = ae_types::Unsigned::from(position as u64);
            tree.put(
                &Nibbles::from_bytes(key.as_bytes()),
                Value::Bytes(tx.clone()),
            )
            .unwrap();
        }
        tree.root_hash().unwrap_or(Hash256::ZERO)
    }

    #[test]
    fn transaction_prefixes_match_incremental_insertions() {
        let mut txs: Vec<Vec<u8>> = (0..=513usize)
            .map(|i| vec![(i % 251) as u8; [1, 27, 28, 29, 30, 31, 32, 33, 164][i % 9]])
            .collect();
        let check = |rows: &[Vec<u8>]| {
            assert_eq!(
                transaction_root(rows.iter().map(Vec::as_slice)).unwrap(),
                incremental(rows)
            );
        };
        for n in [
            0, 1, 2, 15, 16, 17, 255, 256, 257, 258, 271, 272, 273, 302, 512, 513, 514,
        ] {
            check(&txs[..n]);
        }
        for tx in &mut txs {
            tx.clear();
        }
        check(&txs);
        // Isolate two prefix keys and their children while retaining
        // the original transaction indices across empty values.
        for i in [256, 257, 1, 512, 2, 511] {
            txs[i] = vec![i as u8, 42];
            check(&txs);
        }
    }
}
