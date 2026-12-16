use super::*;
use ae_codec::api::{self, ApiType};
use control::Host;
use ct_commands::{Outcome, Report};

struct Development<'a> {
    node: &'a Node,
    controller: Controller,
}

impl<'a> Development<'a> {
    fn new(node: &'a Node) -> Self {
        Self {
            node,
            controller: node.controller(runtime::Config::new(leader())).unwrap(),
        }
    }

    fn emit(&mut self, command: Command) -> Result<Arc<Block>, control::Error<runtime::Error>> {
        let report = self.controller.execute(command);
        let Reply::Block(block) = report.command.result? else {
            panic!("expected a single block")
        };
        assert_eq!(report.admissions.len(), 1);
        assert!(report.admissions[0].result.is_ok());
        assert!(!report.recovery_required);
        Ok(block)
    }

    fn run(&mut self, command: Command) -> Report<Arc<Block>, control::Error<runtime::Error>> {
        ct_commands::run(command, self, Default::default())
    }

    fn assert_tip(&self, block: &Block) {
        let view = self.node.opened.database().view().unwrap();
        assert_eq!(view.status().tip, Some(block.hash().unwrap()));
    }

    fn assert_spends(&self, block: &Arc<Block>, hashes: &[Hash256], total: u64) {
        assert!(matches!(block.as_ref(), Block::Micro(_)));
        assert_eq!(self.transactions(block), hashes);
        let view = self.node.opened.database().view().unwrap();
        for hash in hashes {
            assert_eq!(view.location(*hash).unwrap(), Some(block.hash().unwrap()));
        }
        let state = view
            .trees(view.status().tip.unwrap(), Default::default())
            .unwrap();
        assert_eq!(
            state
                .accounts
                .lookup(AccountPublicKey([21; 32]))
                .unwrap()
                .unwrap()
                .balance(),
            &total.into()
        );
    }
}

// The test policy drives only single-block commands. Each one still goes
// through the existing development controller, candidate builder and importer.
impl Host for Development<'_> {
    type Block = Arc<Block>;
    type Error = control::Error<runtime::Error>;
    fn top(&mut self) -> Result<Self::Block, Self::Error> {
        let view = self.node.opened.database().view().unwrap();
        Ok(Arc::new(
            view.require_block(view.status().tip.unwrap()).unwrap(),
        ))
    }
    fn is_leader(&mut self) -> Result<bool, Self::Error> {
        let top = self.top()?;
        let miner = match top.as_ref() {
            Block::Key(key) => key.miner,
            Block::Micro(micro) => {
                let hash = Hash256(micro.header.common.previous_key_hash);
                let view = self.node.opened.database().view().unwrap();
                let Block::Key(key) = view.require_block(hash).unwrap() else {
                    panic!("missing generation key")
                };
                key.miner
            }
        };
        let info = self.node.keys.as_ref().unwrap().info();
        assert!(info.accepting);
        Ok(AccountPublicKey(miner) == info.keys.signing)
    }
    fn key(&mut self) -> Result<Self::Block, Self::Error> {
        self.emit(Command::Key)
    }
    fn micro(&mut self) -> Result<Self::Block, Self::Error> {
        self.emit(Command::Micro)
    }
    fn pool_empty(&mut self) -> Result<bool, Self::Error> {
        Ok(self
            .node
            .pool
            .as_ref()
            .unwrap()
            .client()
            .peek(1, None, None)
            .unwrap()
            .wait()
            .unwrap()
            .is_empty())
    }
    fn transactions(&self, block: &Arc<Block>) -> Vec<Hash256> {
        match block.as_ref() {
            Block::Key(_) => Vec::new(),
            Block::Micro(micro) => micro.transactions.iter().map(|tx| tx.hash()).collect(),
        }
    }
}

#[test]
fn until_counts_the_first_key_and_matches_only_encoded_spends() {
    let node = Node::new();
    let mut host = Development::new(&node);
    let first = node.push(1);
    let encoded = api::encode(ApiType::TxHash, first.as_bytes()).into_bytes();
    let until = Command::Until {
        hashes: vec![encoded.clone(), encoded],
        maximum: 1,
    };

    let start = host.run(until.clone());
    assert!(matches!(
        start.result,
        Ok(Outcome::Value(Reply::MaxReached))
    ));
    assert_eq!(kinds(&start.produced), "K");
    host.assert_tip(&start.produced[0]);
    assert!(!host.pool_empty().unwrap());
    assert_eq!(
        node.opened
            .database()
            .view()
            .unwrap()
            .location(first)
            .unwrap(),
        None
    );

    let matched = host.run(until);
    let Ok(Outcome::Value(Reply::Blocks(keys))) = &matched.result else {
        panic!("{matched:?}")
    };
    assert_eq!(kinds(keys), "K");
    assert_eq!(kinds(&matched.produced), "MK");
    assert!(Arc::ptr_eq(&keys[0], &matched.produced[1]));
    host.assert_tip(&keys[0]);
    host.assert_spends(&matched.produced[0], &[first], 17);

    let second = node.push(2);
    let mixed = host.run(Command::Until {
        hashes: vec![
            api::encode(ApiType::TxHash, second.as_bytes()).into_bytes(),
            second.0.to_vec(),
        ],
        maximum: 1,
    });
    assert!(matches!(
        mixed.result,
        Ok(Outcome::Value(Reply::MaxReached))
    ));
    assert_eq!(kinds(&mixed.produced), "MK");
    host.assert_tip(&mixed.produced[1]);
    host.assert_spends(&mixed.produced[0], &[second], 34);
    assert!(host.pool_empty().unwrap());
}

#[test]
fn empty_pool_stops_after_one_micro_and_retries_only_on_request() {
    let node = Node::new();
    let mut host = Development::new(&node);
    let initial = host.run(Command::EmptyPool);
    assert!(matches!(initial.result,Ok(Outcome::Value(Reply::Blocks(ref b))) if b.is_empty()));
    assert!(initial.produced.is_empty());
    let normal = host.controller.execute(Command::EmptyPool);
    assert_eq!(
        blocks(&normal)[0].hash().unwrap(),
        node.opened.identity().genesis
    );

    // A valid second nonce waits in the real pool for the missing first spend.
    let second = node.push(2);
    let blocked = host.run(Command::EmptyPool);
    assert!(matches!(blocked.result, Ok(Outcome::MempoolNotEmpty)));
    assert_eq!(kinds(&blocked.produced), "KM");
    assert!(host.transactions(&blocked.produced[1]).is_empty());
    host.assert_tip(&blocked.produced[1]);
    assert!(!host.pool_empty().unwrap());
    assert_eq!(
        node.opened
            .database()
            .view()
            .unwrap()
            .location(second)
            .unwrap(),
        None
    );

    let first = node.push(1);
    let drained = host.run(Command::EmptyPool);
    let Ok(Outcome::Value(Reply::Blocks(returned))) = &drained.result else {
        panic!("{drained:?}")
    };
    assert_eq!(kinds(returned), "M");
    assert_eq!(kinds(&drained.produced), "M");
    host.assert_tip(&returned[0]);
    host.assert_spends(&returned[0], &[first, second], 34);
    assert!(host.pool_empty().unwrap());
}

#[test]
fn empty_pool_acknowledges_the_leadership_key_before_a_packing_failure() {
    let node = Node::with_signature_budget(Some(1));
    let mut host = Development::new(&node);
    let first = node.push(1);
    let failed = host.run(Command::EmptyPool);
    assert!(matches!(
        failed.result,
        Err(control::Error::Host(control::Error::Host(
            runtime::Error::Packing(_)
        )))
    ));
    assert_eq!(kinds(&failed.produced), "K");
    host.assert_tip(&failed.produced[0]);
    assert!(!host.pool_empty().unwrap());
    assert_eq!(
        node.opened
            .database()
            .view()
            .unwrap()
            .location(first)
            .unwrap(),
        None
    );
}
