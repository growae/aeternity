// aesc_window's two-list retention, including zero keep and lazy resizing.
use super::{Error, MAXIMUM_KEEP};
use std::{
    collections::{BTreeMap, VecDeque},
    ops::ControlFlow,
};
#[derive(Debug, Clone)]
pub struct Window<T> {
    keep: usize,
    a: VecDeque<T>,
    b: VecDeque<T>,
}
impl<T> Window<T> {
    pub fn new(keep: usize) -> Result<Self, Error> {
        if keep > MAXIMUM_KEEP {
            return Err(Error::Capacity);
        }
        Ok(Self {
            keep,
            a: VecDeque::new(),
            b: VecDeque::new(),
        })
    }
    pub fn change_keep(&mut self, keep: usize) -> Result<(), Error> {
        if keep > MAXIMUM_KEEP {
            return Err(Error::Capacity);
        }
        self.keep = keep;
        Ok(())
    }
    pub fn keep(&self) -> usize {
        self.keep
    }
    pub fn len(&self) -> usize {
        self.a.len() + self.b.len()
    }
    pub fn is_empty(&self) -> bool {
        self.a.is_empty() && self.b.is_empty()
    }
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.a.iter().chain(self.b.iter())
    }
    pub fn add(&mut self, item: T) {
        if self.a.len() >= self.keep {
            self.b = std::mem::take(&mut self.a);
        }
        self.a.push_front(item);
    }
    pub fn pop_oldest(&mut self) -> Option<T> {
        self.b.pop_back().or_else(|| self.a.pop_back())
    }
    pub fn pop(&mut self) -> Option<T> {
        self.a.pop_front().or_else(|| self.b.pop_front())
    }
}
impl<T: PartialEq> Window<T> {
    pub fn add_new(&mut self, item: T) {
        if self.a.front() != Some(&item) {
            self.add(item);
        }
    }
}

/// A history entry had no map at the requested field. Native info_find
/// stops at that entry, whereas info_select skips it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissingInfo;

impl<T> Default for Window<T> {
    fn default() -> Self {
        Self::new(10).expect("default window fits the history limit")
    }
}

impl<T> Window<T> {
    /// Visit newest entries first. A break in either generation stops the search.
    pub fn fold_until<'a, A>(
        &'a self,
        initial: A,
        visit: impl FnMut(A, &'a T) -> ControlFlow<A, A>,
    ) -> A {
        match self.iter().try_fold(initial, visit) {
            ControlFlow::Continue(value) | ControlFlow::Break(value) => value,
        }
    }

    /// Replace only the newest match, retaining both generations and their sizes.
    pub fn replace_first(&mut self, mut matches: impl FnMut(&T) -> bool, value: T) -> Option<T> {
        let item = self
            .a
            .iter_mut()
            .chain(&mut self.b)
            .find(|item| matches(item))?;
        Some(std::mem::replace(item, value))
    }

    /// Remove entries newer than the first match, returning them newest first.
    /// On a miss the window remains unchanged. A match in the older generation
    /// promotes its remaining entries so that future rotation follows aesc_window.
    pub fn take_before(&mut self, matches: impl FnMut(&T) -> bool) -> Option<Vec<T>> {
        let index = self.iter().position(matches)?;
        if index < self.a.len() {
            return Some(self.a.drain(..index).collect());
        }
        let older = index - self.a.len();
        let taken = self.a.drain(..).chain(self.b.drain(..older)).collect();
        std::mem::swap(&mut self.a, &mut self.b);
        Some(taken)
    }

    /// Project a typed entry to the map at the desired tuple position.
    /// Missing keys compare equal to the supplied undefined value.
    pub fn info_find<K: Ord, V: PartialEq>(
        &self,
        mut map: impl FnMut(&T) -> Option<&BTreeMap<K, V>>,
        conditions: &[(K, V)],
        undefined: &V,
    ) -> Result<Option<&T>, MissingInfo> {
        for item in self.iter() {
            let fields = map(item).ok_or(MissingInfo)?;
            if matches_info(fields, conditions, undefined) {
                return Ok(Some(item));
            }
        }
        Ok(None)
    }

    pub fn info_select<K: Ord, V: PartialEq>(
        &self,
        mut map: impl FnMut(&T) -> Option<&BTreeMap<K, V>>,
        conditions: &[(K, V)],
        undefined: &V,
    ) -> Vec<&T> {
        self.iter()
            .filter(|item| map(item).is_some_and(|m| matches_info(m, conditions, undefined)))
            .collect()
    }
}

fn matches_info<K: Ord, V: PartialEq>(
    map: &BTreeMap<K, V>,
    conditions: &[(K, V)],
    undefined: &V,
) -> bool {
    conditions
        .iter()
        .all(|(key, value)| map.get(key).unwrap_or(undefined) == value)
}

#[cfg(test)]
mod tests;
