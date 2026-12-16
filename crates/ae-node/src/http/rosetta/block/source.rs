use super::*;
use crate::dry_run_worker::replay::{self as render, Usage};
use ae_chain::{forks, repository as repo, rewards};
use ae_sync::dry_run::Control;
use num_traits::ToPrimitive;
use std::sync::Arc;

pub(in crate::http) struct Rules {
    network: Arc<ae_protocol::NetworkProfile>,
    delay: u64,
    reward: rewards::Policy,
    forks: forks::CustomForks,
    presets: forks::PresetForks,
    history: usize,
}
impl Rules {
    pub fn validate(&self, input: &Value) -> std::result::Result<(), Response> {
        selector(input, self.network.network_id())
            .map(|_| ())
            .map_err(Error::response)
    }
    pub fn capture(prepared: &crate::runtime::Prepared) -> Self {
        let network = prepared.configured().chain().settings().profile().clone();
        let (delay, reward, forks, presets, history) = if let Some(pow) = prepared.pow() {
            let rules = pow.rules();
            (
                rules.reward_delay,
                rules.reward_policy.clone(),
                rules.custom_forks.clone(),
                rules.preset_forks.clone(),
                rules.max_reward_history,
            )
        } else {
            let rules = &prepared
                .hyperchain()
                .expect("configured consensus family")
                .execution()
                .rules;
            (
                rules.reward_delay,
                None,
                rules.custom_forks.clone(),
                rules.preset_forks.clone(),
                rules.max_reward_history,
            )
        };
        let reward = rewards::Policy::for_network(&network, reward);
        Self {
            network: Arc::new(network),
            delay,
            reward,
            forks,
            presets,
            history,
        }
    }
}
fn repository(error: repo::Error) -> Error {
    match error {
        repo::Error::ResourceLimit
        | repo::Error::Trie(ae_trie::Error::ResourceLimit)
        | repo::Error::TransactionStorage(ae_tx::storage::Error::ResourceLimit)
        | repo::Error::Trie(ae_trie::Error::Decode(ae_codec::rlp::DecodeError::ResourceLimit)) => {
            Error::Capacity
        }
        _ => Error::Native,
    }
}
struct Reader<'a, S> {
    view: &'a repo::View<S>,
    limit: repo::serving::Limits,
}
fn block(value: ae_chain::block::Block) -> Block {
    let header = value.header();
    let transactions = match value {
        ae_chain::block::Block::Key(_) => None,
        ae_chain::block::Block::Micro(m) => {
            Some(m.transactions.into_iter().map(Arc::new).collect())
        }
    };
    Block {
        header,
        transactions,
    }
}
impl<S: repo::Read> Source for Reader<'_, S> {
    fn top(&mut self) -> Result<Option<Block>> {
        let Some(top) = self.view.status().tip else {
            return Ok(None);
        };
        let Some(block) = self.block(top)? else {
            return Err(Error::Native);
        };
        if matches!(block.header, Header::Key(_)) {
            return Ok(Some(block));
        }
        self.block(Hash256(block.header.common().previous_key_hash))
    }
    fn height(&mut self, height: &BigInt) -> Result<Option<Block>> {
        let Some(height) = height.to_u64() else {
            return Ok(None);
        };
        let Some(hash) = self.view.canonical_key(height).map_err(repository)? else {
            return Ok(None);
        };
        self.block(hash)
    }
    fn block(&mut self, hash: Hash256) -> Result<Option<Block>> {
        self.view
            .block(hash)
            .map(|v| v.map(block))
            .map_err(repository)
    }
    fn generation(&mut self, hash: Hash256) -> Result<Vec<Block>> {
        repo::serving::generation(self.view, hash, true, self.limit)
            .map_err(repository)?
            .map(|g| g.micros.into_iter().map(block).collect())
            .ok_or(Error::Native)
    }
}
fn limits(budget: &pipeline::replay::Budget) -> repo::point::Limits {
    let base = repo::point::Limits::default();
    repo::point::Limits {
        reads: base.reads.min(budget.reads.requests),
        read_bytes: base
            .read_bytes
            .min(usize::try_from(budget.reads.bytes).unwrap_or(usize::MAX)),
        ..base
    }
}
fn charge(budget: &mut pipeline::replay::Budget, usage: (usize, usize)) -> Result<()> {
    budget.reads.requests = budget
        .reads
        .requests
        .checked_sub(usage.0)
        .ok_or(Error::Capacity)?;
    budget.reads.bytes = budget
        .reads
        .bytes
        .checked_sub(usage.1 as u64)
        .ok_or(Error::Capacity)?;
    Ok(())
}
pub(in crate::http) fn prepare(
    captured: &pipeline::Captured<crate::http::dry_run::service::Source>,
    input: Value,
    _control: &Control,
    budget: &mut pipeline::replay::Budget,
    rules: &Rules,
) -> std::result::Result<(Vec<pipeline::replay::Plan>, Context), Response> {
    let mut run = || {
        let selection = selector(&input, rules.network.network_id())?;
        budget.work = budget.work.checked_sub(4096).ok_or(Error::Capacity)?;
        let view = repo::point::view(captured.source.snapshot().repository(), limits(budget))
            .map_err(repository)?;
        let mut source = Reader {
            view: &view,
            limit: repo::serving::Limits {
                items: budget.render_limits().results.saturating_add(1),
                bytes: budget.work / 16,
            },
        };
        let selected = select_at(selection, &mut source);
        charge(budget, view.source().usage())?;
        selected
    };
    run().map_err(Error::response)
}
pub(in crate::http) fn finish(
    captured: &pipeline::Captured<crate::http::dry_run::service::Source>,
    _control: &Control,
    context: &Context,
    mut transactions: Vec<Value>,
    budget: &mut pipeline::replay::Budget,
    rules: &Rules,
    schema_limits: super::super::schema::Limits,
) -> std::result::Result<Response, pipeline::Error<repo::Error, ae_hyperchain::chain::LookupError>>
{
    // Reserve the final identifiers/envelope before reading or allocating any
    // synthetic transaction. This stays under the original admitted receipt.
    budget.charge_render(Usage {
        bytes: 4096,
        ..Default::default()
    })?;
    if let Header::Key(key) = &context.header {
        let view = match repo::point::view(captured.source.snapshot().repository(), limits(budget))
        {
            Ok(v) => v,
            Err(e) => return Ok(repository(e).response()),
        };
        let rendering = budget.render_limits();
        let events = repo::rosetta::collect(
            &view,
            key,
            repo::rosetta::Config {
                network: &rules.network,
                reward_delay: rules.delay,
                reward_policy: &rules.reward,
                custom_forks: &rules.forks,
                preset_forks: &rules.presets,
            },
            repo::rosetta::Limits {
                points: limits(budget),
                history: rules.history.min(100_000),
                events: ae_chain::rosetta::Limits {
                    events: rendering.events,
                    bytes: (budget.work / 2).min(rendering.json_bytes),
                },
                overlay: ae_trie::OverlayLimits {
                    nodes: 8192.min(budget.work / 128),
                    bytes: (8 << 20).min(budget.work / 2),
                },
            },
        );
        if let Err(e) = charge(budget, view.source().usage()) {
            return Ok(e.response());
        }
        let events = match events {
            Ok(events) => events,
            Err(ae_chain::rosetta::Error::Capacity) => return Err(pipeline::Error::Capacity),
            Err(ae_chain::rosetta::Error::Repository(e)) => return Ok(repository(e).response()),
            Err(_) => return Ok(Response::internal()),
        };
        if !events.is_empty() {
            let (synthetic, usage) = render::synthetic_with_usage(&events, rendering)
                .map_err(|_| pipeline::Error::Capacity)?;
            budget.charge_render(usage)?;
            budget.results = budget
                .results
                .checked_sub(1)
                .ok_or(pipeline::Error::Capacity)?;
            transactions
                .try_reserve(1)
                .map_err(|_| pipeline::Error::Capacity)?;
            transactions.insert(0, synthetic);
        }
    }
    let body = match assemble(context, transactions) {
        Ok(body) => body,
        Err(e) => return Ok(e.response()),
    };
    match super::super::schema::render_from(
        super::super::catalog(),
        Operation::Block.id(),
        200,
        body,
        false,
        schema_limits,
    ) {
        Ok(body) => pipeline::encoded(200, &body, budget.output_limit)
            .map(|r| Response::raw_json(r.status, r.body)),
        Err(error) => Ok(error.response()),
    }
}
