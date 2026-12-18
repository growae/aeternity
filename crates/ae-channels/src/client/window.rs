// aesc_window's two-list retention, including zero keep and lazy resizing.
use super::{Error, MAXIMUM_KEEP};
use std::collections::VecDeque;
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
