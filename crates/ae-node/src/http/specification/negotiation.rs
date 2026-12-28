// Fixed application/json offer: Cowboy REST/cow_http_hd at the locked native
// revisions. Parsing is complete even when an earlier range/tag already matches.
const HEADER_BYTES: usize = 1 << 20;

pub(super) fn accepts_json(value: Option<&str>) -> Result<bool, ()> {
    let Some(value) = value else {
        return Ok(true);
    };
    if value.len() > HEADER_BYTES {
        return Err(());
    }
    let mut input = Input::new(value.as_bytes());
    let mut matched = false;
    loop {
        input.list_space();
        if input.done() {
            return Ok(matched);
        }
        let media = input.token()?;
        let subtype = if input.take(b'/') {
            input.token()?
        } else if media == b"*" && input.peek() == Some(b';') {
            // The original parser accepts this limited bare-wildcard form.
            b"*".as_slice()
        } else {
            return Err(());
        };
        let media_matches = (media.eq_ignore_ascii_case(b"application")
            && (subtype.eq_ignore_ascii_case(b"json") || subtype == b"*"))
            || (media == b"*" && subtype == b"*");
        let mut parameters = false;
        let mut weighted = false;
        loop {
            input.space();
            match input.peek() {
                None | Some(b',') => break,
                Some(b';') => input.pos += 1,
                _ => return Err(()),
            }
            input.space();
            if !weighted && input.rest().starts_with(b"q=") {
                input.pos += 2;
                input.quality()?;
                weighted = true;
            } else {
                let name = input.token()?;
                if input.take(b'=') {
                    // Before q= only, cow_http_hd has a dedicated lowercase
                    // charset= clause that allows an empty unquoted value.
                    input.value(!weighted && name == b"charset")?;
                } else if !weighted {
                    return Err(());
                }
                parameters |= !weighted;
            }
        }
        // With one fixed offered type and no offered parameters, all matching
        // ranges choose the same representation. Native REST does not reject
        // zero-quality media ranges here; ordering does not change this result.
        matched |= media_matches && !parameters;
    }
}

pub(super) struct Match {
    pub any: bool,
    pub strong: bool,
    pub weak: bool,
}
pub(super) fn tags(value: &str, tag: &str) -> Result<Match, ()> {
    if value.len() > HEADER_BYTES {
        return Err(());
    }
    let mut result = Match {
        any: value == "*",
        strong: false,
        weak: false,
    };
    if result.any {
        return Ok(result);
    }
    let mut input = Input::new(value.as_bytes());
    let mut count = 0;
    loop {
        input.list_space();
        if input.done() {
            return if count > 0 { Ok(result) } else { Err(()) };
        }
        let weak = input.rest().starts_with(b"W/");
        if weak {
            input.pos += 2;
        }
        if !input.take(b'"') {
            return Err(());
        }
        let start = input.pos;
        while let Some(byte) = input.peek() {
            if byte == b'"' {
                break;
            }
            if !(byte == 0x21 || (byte >= 0x23 && byte != 0x7f)) {
                return Err(());
            }
            input.pos += 1;
        }
        let equal = input.bytes[start..input.pos] == *tag.as_bytes();
        if !input.take(b'"') {
            return Err(());
        }
        result.weak |= equal;
        result.strong |= equal && !weak;
        count += 1;
        input.space();
        if !input.done() && input.peek() != Some(b',') {
            return Err(());
        }
    }
}

struct Input<'a> {
    bytes: &'a [u8],
    pos: usize,
}
impl<'a> Input<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }
    fn done(&self) -> bool {
        self.pos == self.bytes.len()
    }
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }
    fn rest(&self) -> &'a [u8] {
        &self.bytes[self.pos..]
    }
    fn take(&mut self, byte: u8) -> bool {
        if self.peek() == Some(byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t')) {
            self.pos += 1;
        }
    }
    fn list_space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b',')) {
            self.pos += 1;
        }
    }
    fn token(&mut self) -> Result<&'a [u8], ()> {
        let start = self.pos;
        while self
            .peek()
            .is_some_and(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        {
            self.pos += 1;
        }
        if self.pos == start {
            Err(())
        } else {
            Ok(&self.bytes[start..self.pos])
        }
    }
    fn value(&mut self, allow_empty: bool) -> Result<(), ()> {
        if allow_empty && matches!(self.peek(), None | Some(b' ' | b'\t' | b',' | b';')) {
            return Ok(());
        }
        if !self.take(b'"') {
            return self.token().map(|_| ());
        }
        loop {
            match self.peek() {
                Some(b'"') => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(b'\\') => {
                    self.pos += 1;
                    if !self.peek().is_some_and(quoted_byte) {
                        return Err(());
                    }
                    self.pos += 1;
                }
                Some(byte) if quoted_byte(byte) => self.pos += 1,
                _ => return Err(()),
            }
        }
    }
    fn quality(&mut self) -> Result<(), ()> {
        let start = self.pos;
        while self.peek().is_some_and(|b| b.is_ascii_digit() || b == b'.') {
            self.pos += 1;
        }
        let value = &self.bytes[start..self.pos];
        let valid = if let Some(tail) = value.strip_prefix(b"1") {
            tail.is_empty()
                || tail
                    .strip_prefix(b".")
                    .is_some_and(|digits| digits.len() <= 3 && digits.iter().all(|b| *b == b'0'))
        } else if let Some(tail) = value.strip_prefix(b"0") {
            tail.is_empty()
                || tail.strip_prefix(b".").is_some_and(|digits| {
                    digits.len() <= 3 && digits.iter().all(u8::is_ascii_digit)
                })
        } else if let Some(digits) = value.strip_prefix(b".") {
            !digits.is_empty() && digits.len() <= 3 && digits.iter().all(u8::is_ascii_digit)
        } else {
            false
        };
        if valid { Ok(()) } else { Err(()) }
    }
}
fn quoted_byte(byte: u8) -> bool {
    byte == b'\t' || (byte > 31 && byte != 127)
}
