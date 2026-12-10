use super::{Handle, Level, Sink};
use ae_channels::{codec, diagnostics};
use std::{
    fmt::{self, Write},
    sync::Arc,
};

struct Output(Handle);
impl fmt::Debug for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OperationalChannelLog")
    }
}
impl diagnostics::Output for Output {
    fn enabled(&self) -> bool {
        self.0.enabled(Sink::General, Level::Debug)
    }
    fn record(&self, direction: diagnostics::Direction, message: &codec::Message<'_>) {
        // Bound retained logical fields as well as encoded size: the native
        // encoder can truncate an oversized local identifier or integer.
        let value = codec::OwnedMessage::capture(
            message,
            codec::Limits {
                message_bytes: usize::MAX,
                updates: usize::MAX,
            },
            256 << 10,
        );
        let mut text = Text(String::new());
        match value {
            Ok(value) => {
                let value = diagnostics::peer_message(&value.message());
                let _ = write!(&mut text, "channel {}: {value:?}", direction.name());
            }
            Err(_) => {
                let _ = write!(
                    &mut text,
                    "channel {}: {} (diagnostic value exceeds budget)",
                    direction.name(),
                    message.name()
                );
            }
        }
        // Formatting and record refusal cannot change transport admission,
        // payloads, ownership or the channel's signed state.
        let _ = self.0.record(Sink::General, Level::Debug, &text.0);
    }
}

struct Text(String);
impl Write for Text {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        const LIMIT: usize = 4096;
        let remaining = LIMIT.saturating_sub(self.0.len());
        if value.len() <= remaining {
            self.0.push_str(value);
            return Ok(());
        }
        let mut end = remaining;
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        self.0.push_str(&value[..end]);
        self.0.push_str("...");
        Err(fmt::Error)
    }
}
impl Handle {
    pub(crate) fn channel_output(&self) -> Arc<dyn diagnostics::Output> {
        Arc::new(Output(self.clone()))
    }
}
