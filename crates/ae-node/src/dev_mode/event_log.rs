use crate::operational_log::{Admission, Error, Handle, Level, Sink};
use ae_codec::api::{ApiType, encode};
use ae_types::Hash256;

pub(crate) const BATCH: usize = 64;

pub(crate) fn pool(
    log: &Handle,
    hashes: impl ExactSizeIterator<Item = Hash256>,
) -> Result<Option<Admission>, Error> {
    if hashes.len() == 0 {
        return Ok(None);
    }
    if hashes.len() > BATCH {
        return Err(Error::RecordTooLarge);
    }
    // aedevmode_emitter logs both accepted event kinds before auto_emit. Keep
    // public hash identity/order/duplicates; JSONL and bounded batches are Rust
    // representations, not Lager's ~p formatting or mailbox-flush boundaries.
    let hashes: Vec<_> = hashes
        .map(|hash| encode(ApiType::TxHash, &hash.0))
        .collect();
    let hashes = serde_json::to_string(&hashes).map_err(|_| Error::Encoding)?;
    log.record(
        Sink::General,
        Level::Info,
        &format!("Tx pool events hashes: {hashes}"),
    )
    .map(Some)
}

// aedevmode_emitter:143-175 logs consumed top notifications, not command
// admission or completion. A bounded body lookup has no production effects.
pub(crate) fn top(
    log: &Handle,
    database: &ae_storage::Database,
    block: ae_chain::publication::BlockInfo,
) -> Result<Admission, Error> {
    use ae_chain::{block::Block, publication::Kind};
    let message = match block.kind {
        Kind::Key => format!("New key block - height: {}", block.height),
        Kind::Micro => {
            // Drop the view/body before admitting the log record. A stale
            // retained notification or unavailable diagnostic read is visible
            // as CANNOT READ and cannot replay a feed or fail production.
            let count =
                database
                    .view()
                    .ok()
                    .and_then(|view| match view.block(block.hash).ok().flatten() {
                        Some(Block::Micro(micro)) => Some(micro.transactions.len()),
                        _ => None,
                    });
            match count {
                Some(count) => format!("New micro block - height: {}, {count} txs", block.height),
                None => format!("New micro block - height: {}, CANNOT READ", block.height),
            }
        }
    };
    log.record(Sink::General, Level::Info, &message)
}

pub(crate) fn existing(log: &Handle, count: usize) -> Result<Option<Admission>, Error> {
    if count == 0 {
        return Ok(None);
    }
    log.record(
        Sink::General,
        Level::Info,
        &format!("{count} txs already in mempool"),
    )
    .map(Some)
}
