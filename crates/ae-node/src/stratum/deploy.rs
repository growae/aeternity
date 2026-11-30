// Operator API corresponding to aestratum_deploy:deploy_payout_contract/1.
use ae_chain::{account, repository};
use ae_codec::headers::Header;
use ae_crypto::Ed25519SecretKey;
use ae_mempool::pool::{Event, Signed};
use ae_storage::{Database, pool::worker};
use ae_stratum::deploy::{self, Deployment};
use ae_types::Hash256;
use std::{sync::Arc, time::Duration};

#[derive(Debug)]
pub enum Error {
    Binding,
    Repository(repository::Error),
    Account(account::Error),
    Protocol(ae_protocol::ProfileError),
    Preparation(deploy::Error),
    Transaction(ae_tx::Error),
    Pool(worker::Error),
}

// Retain the actual accepted request. A timeout is not a failed deployment:
// await/wait on this same ticket, or reconcile the public transaction hash.
// Never submit a fresh deployment automatically after a lost acknowledgement.
pub struct Pending {
    pub deployment: Deployment,
    pub admission: worker::Ticket<ae_storage::pool::Submission>,
}

// Blocking operator entry point; invoke outside an async executor thread.
// The timeout applies only to the read-only gas-price query. All subsequent
// admission results (including timeout/stop/rejection) belong to Pending.
pub fn deploy_payout_contract(
    database: &Arc<Database>,
    pool: &worker::Client,
    key: &Ed25519SecretKey,
    price_timeout: Duration,
) -> Result<Pending, Error> {
    if !pool.uses_database(database) {
        return Err(Error::Binding);
    }
    let price = pool
        .minimum_miner_gas_price()
        .and_then(|t| t.wait_timeout(price_timeout))
        .map_err(Error::Pool)?;
    let view = database.view().map_err(Error::Repository)?;
    let tip = view
        .status()
        .tip
        .ok_or(Error::Repository(repository::Error::Uninitialized))?;
    let top = view.require_header(tip).map_err(Error::Repository)?;
    let key_header = match top {
        Header::Key(header) => header,
        Header::Micro(header) => {
            let Header::Key(header) = view
                .require_header(Hash256(header.common.previous_key_hash))
                .map_err(Error::Repository)?
            else {
                return Err(Error::Repository(repository::Error::Corrupt(
                    "selected key is not a key block",
                )));
            };
            header
        }
    };
    let protocol = key_header
        .common
        .version
        .try_into()
        .map_err(Error::Protocol)?;
    let account =
        account::repository::Reader::new(&view, ae_sync::chain::query::accounts::limits(), false)
            .and_then(|r| r.account(key.public_key(), account::Selection::Current))
            .map_err(Error::Account)?;
    let deployment = deploy::prepare(
        key,
        account.nonce(),
        protocol,
        &price,
        &view.identity().network,
    )
    .map_err(Error::Preparation)?;
    // Release the selected read snapshot before asking the independent pool
    // owner to admit against its current chain and policy generation.
    drop(view);
    let tx = Signed::decode(&deployment.transaction.encode()).map_err(Error::Transaction)?;
    let admission = pool
        .push(Arc::new(tx), Event::Created, false)
        .map_err(Error::Pool)?;
    Ok(Pending {
        deployment,
        admission,
    })
}
