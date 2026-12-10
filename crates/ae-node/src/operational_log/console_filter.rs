use super::Level;

/// The successful level-selector domain of Lager's console backend.
/// This affects console output only, independently of configured file levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsoleFilter(u8);

impl ConsoleFilter {
    /// Parse a level, an exact/comparison selector, or its `!` complement.
    /// Both native comparison spellings (`<=`/`=<`, `>=`/`=>`) are accepted.
    pub fn parse(value: &str) -> Option<Self> {
        let expression = value.trim_start_matches('!');
        let complement = (value.len() - expression.len()) % 2 == 1;
        let (operator, name) = ["=<", "<=", ">=", "=>", "=", "<", ">"]
            .into_iter()
            .find_map(|operator| {
                expression
                    .strip_prefix(operator)
                    .map(|name| (operator, name))
            })
            .unwrap_or(("", expression));
        let level = Level::parse(name)?;
        let threshold = Self::from(level).0;
        let bit = bit(level);
        let mask = match operator {
            "=" => bit,
            "<" => !threshold,
            ">" => threshold & !bit,
            "<=" | "=<" => !(threshold & !bit),
            _ => threshold,
        };
        Some(Self(if complement { !mask } else { mask }))
    }

    pub fn accepts(self, level: Level) -> bool {
        self.0 & bit(level) != 0
    }

    pub fn lowest_level(self) -> Level {
        [
            Level::Debug,
            Level::Info,
            Level::Notice,
            Level::Warning,
            Level::Error,
            Level::Critical,
            Level::Alert,
            Level::Emergency,
        ]
        .into_iter()
        .find(|level| self.accepts(*level))
        .unwrap_or(Level::None)
    }
}

impl From<Level> for ConsoleFilter {
    fn from(level: Level) -> Self {
        let bit = bit(level);
        Self(if bit == 0 { 0 } else { bit | (bit - 1) })
    }
}

fn bit(level: Level) -> u8 {
    match level {
        Level::Debug => 128,
        Level::Info => 64,
        Level::Notice => 32,
        Level::Warning => 16,
        Level::Error => 8,
        Level::Critical => 4,
        Level::Alert => 2,
        Level::Emergency => 1,
        Level::None => 0,
    }
}
