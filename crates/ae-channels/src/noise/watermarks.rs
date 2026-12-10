#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Watermarks {
    pub high: usize,
    pub low: usize,
}
impl Default for Watermarks {
    fn default() -> Self {
        Self {
            high: 8192,
            low: 4096,
        }
    }
}
impl Watermarks {
    pub fn set_high(&mut self, high: u32) {
        self.high = high as usize;
        self.low = self.low.min(self.high);
    }
    pub fn set_low(&mut self, low: u32) {
        self.low = low as usize;
        self.high = self.high.max(self.low);
    }
}
