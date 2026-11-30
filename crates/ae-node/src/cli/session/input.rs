use super::{invalid, io};

// Exactly one scalar in flight. An invalid or unfinished sequence fails the
// current command; replacing it could turn corrupted input into a mutation.
#[derive(Default)]
pub(super) struct Decoder {
    bytes: [u8; 4],
    len: usize,
    required: usize,
}
impl Decoder {
    pub fn byte(&mut self, byte: u8) -> io::Result<Option<char>> {
        if self.len == 0 {
            self.required = match byte {
                0..=0x7f => 1,
                0xc2..=0xdf => 2,
                0xe0..=0xef => 3,
                0xf0..=0xf4 => 4,
                _ => return Err(invalid("invalid UTF-8 CLI input")),
            };
        } else if !(0x80..=0xbf).contains(&byte) {
            return Err(invalid("invalid UTF-8 CLI input"));
        }
        self.bytes[self.len] = byte;
        self.len += 1;
        if self.len != self.required {
            return Ok(None);
        }
        let text = std::str::from_utf8(&self.bytes[..self.len])
            .map_err(|_| invalid("invalid UTF-8 CLI input"))?;
        self.len = 0;
        Ok(text.chars().next())
    }
    pub fn finish(&self) -> io::Result<()> {
        if self.len == 0 {
            Ok(())
        } else {
            Err(invalid("unfinished UTF-8 CLI input"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn split_utf8_and_corruption_never_produce_substitute_commands() {
        let source = "show é 👩‍👩‍👧‍👦 🇹🇳";
        let mut d = Decoder::default();
        let mut decoded = String::new();
        for b in source.bytes() {
            if let Some(c) = d.byte(b).unwrap() {
                decoded.push(c);
            }
        }
        d.finish().unwrap();
        assert_eq!(decoded, source);
        for bytes in [
            vec![0xc0, 0x80],
            vec![0xed, 0xa0, 0x80],
            vec![0xf4, 0x90, 0x80, 0x80],
            vec![0x80],
            vec![0xe2, b'\n'],
        ] {
            let mut d = Decoder::default();
            assert!(
                bytes
                    .into_iter()
                    .try_for_each(|b| d.byte(b).map(|_| ()))
                    .is_err()
            );
        }
        for bytes in [vec![0xc2], vec![0xe2, 0x82], vec![0xf0, 0x9f, 0x87]] {
            let mut d = Decoder::default();
            for b in bytes {
                assert_eq!(d.byte(b).unwrap(), None);
            }
            assert!(d.finish().is_err());
        }
    }
}
