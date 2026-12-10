use super::{CHANNEL_EVENTS, Error, Read, View, key};
use crate::channel::events::Event;
use ae_codec::object::ObjectTag;
use ae_execution::transactions::{self, batch};
use ae_tx::TransactionKind;
use ae_types::Hash256;

const VERSION: u8 = 1;
const ENTRY_BYTES: usize = 66;

// Local metadata only: neither block serialization nor any authenticated tree
// contains this record. An empty record distinguishes evaluated no-effect
// transactions (including absorbed GA inner failures) from legacy absence.
pub(super) fn encode(events: &[batch::Event]) -> Vec<u8> {
    let mut bytes = vec![VERSION];
    for event in events {
        if let transactions::Event::Channel {
            channel,
            transaction_hash,
            transaction_type,
        } = &event.value
        {
            bytes.extend(channel);
            bytes.extend(transaction_hash.0);
            bytes.extend((transaction_type.tag() as u16).to_be_bytes());
        }
    }
    bytes
}

impl<S: Read> View<S> {
    // None means that this block predates the journal (or is not a stored
    // microblock). Callers bind the result to their already authenticated block.
    pub fn channel_events(&self, block: Hash256) -> Result<Option<Vec<Event>>, Error> {
        let maximum = self
            .config()
            .max_transactions
            .checked_mul(ENTRY_BYTES)
            .and_then(|n| n.checked_add(1))
            .ok_or(Error::ResourceLimit)?;
        let Some(bytes) = self
            .source()
            .get_bounded(&key(CHANNEL_EVENTS, block.0), maximum)?
        else {
            return Ok(None);
        };
        let Some((&VERSION, entries)) = bytes.split_first() else {
            return Err(Error::Corrupt("channel event record version"));
        };
        if !entries.len().is_multiple_of(ENTRY_BYTES) {
            return Err(Error::Corrupt("channel event record length"));
        }
        entries
            .chunks_exact(ENTRY_BYTES)
            .map(|entry| {
                let tag = ObjectTag::try_from(u64::from(u16::from_be_bytes(
                    entry[64..].try_into().unwrap(),
                )))
                .ok()
                .and_then(TransactionKind::from_tag)
                .ok_or(Error::Corrupt("channel event transaction type"))?;
                Ok(Event {
                    channel: entry[..32].try_into().unwrap(),
                    transaction: Hash256(entry[32..64].try_into().unwrap()),
                    kind: tag,
                })
            })
            .collect::<Result<Vec<_>, Error>>()
            .map(Some)
    }
}
