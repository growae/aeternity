// aevm_eeevm_utils:get_area/3 and write_area/3, fa2a6d7.
// Copyright (c) 2017, Aeternity Anstalt. ISC: repository LICENSE.
use crate::{execution::Stop, word::Word};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::{collections::BTreeMap, ops::Range};

// Raw integer maps have no high-water mark. Only touched words are normalized.
pub type Words = BTreeMap<BigInt, BigInt>;

fn chunks(from: &BigInt, mut left: usize) -> impl Iterator<Item = (BigInt, Range<usize>)> {
    // Arithmetic shift aligns negative addresses down, just like (A bor 31) - 31.
    let mut aligned = (from >> 5usize) << 5usize;
    let mut offset = (from - &aligned).to_usize().expect("offset below 32");
    std::iter::from_fn(move || {
        if left == 0 {
            return None;
        }
        let n = (32 - offset).min(left);
        let chunk = (aligned.clone(), offset..offset + n);
        aligned += 32u8;
        offset = 0;
        left -= n;
        Some(chunk)
    })
}

fn read(words: &Words, aligned: &BigInt) -> Word {
    words.get(aligned).map_or(Word::ZERO, Word::wrapping)
}

pub fn get_area(
    from: &BigInt,
    size: usize,
    words: &Words,
    maximum_bytes: usize,
) -> Result<Vec<u8>, Stop> {
    if size > maximum_bytes {
        return Err(Stop::ResourceLimit);
    }
    if size == 0 {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    out.try_reserve_exact(size)
        .map_err(|_| Stop::ResourceLimit)?;
    for (aligned, range) in chunks(from, size) {
        out.extend_from_slice(&read(words, &aligned).0[range]);
    }
    Ok(out)
}

pub fn write_area(
    from: &BigInt,
    mut bytes: &[u8],
    words: &mut Words,
    maximum_bytes: usize,
) -> Result<(), Stop> {
    // Check the whole request before changing any entry.
    if bytes.len() > maximum_bytes {
        return Err(Stop::ResourceLimit);
    }
    if bytes.is_empty() {
        return Ok(());
    }
    for (aligned, range) in chunks(from, bytes.len()) {
        let (part, rest) = bytes.split_at(range.len());
        let mut word = read(words, &aligned);
        word.0[range].copy_from_slice(part);
        if word.is_zero() {
            words.remove(&aligned);
        } else {
            words.insert(aligned, word.unsigned().into());
        }
        bytes = rest;
    }
    Ok(())
}
