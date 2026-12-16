use super::*;

fn lookup(
    c: &Conductor<Otp26>,
    hash: &str,
    deadline: Instant,
) -> Option<ae_hyperchain::block::Pin> {
    let mut request = c
        .parent_utilities()
        .unwrap()
        .pin_by_hash(hash.as_bytes())
        .unwrap();
    loop {
        assert!(Instant::now() < deadline, "parent pin lookup stalled");
        if let Some(result) = request.try_result() {
            return result.unwrap();
        }
        thread::sleep(Duration::from_millis(2));
    }
}

pub(super) fn exercise(
    node: &Node,
    c: &Conductor<Otp26>,
    control: &mut Control,
    hash: &str,
) -> Value {
    detach(node, c, control, hash).reinclude(node, c, control, hash)
}

pub(super) struct Detached {
    before: Value,
    expected: ae_hyperchain::block::Pin,
    reorganization: Value,
}

pub(super) fn detach(
    node: &Node,
    c: &Conductor<Otp26>,
    control: &mut Control,
    hash: &str,
) -> Detached {
    let before = observation(node, "parent-reorganization");
    let mut expected = ae_hyperchain::block::Pin {
        epoch: 1.into(),
        child_height: 3.into(),
        child_hash: node
            .db
            .view()
            .unwrap()
            .canonical_key(3)
            .unwrap()
            .unwrap()
            .0
            .to_vec(),
        parent_height: 8.into(),
    };
    assert_eq!(lookup(c, hash, control.deadline), Some(expected.clone()));
    let reorganization = control.command("reorg", None);
    assert_eq!(reorganization["before"]["top"]["height"], 9);
    assert_eq!(reorganization["requeued"]["top"]["height"], 10);
    assert_eq!(
        reorganization["requeued"]["lookup"]["body"]["block_height"],
        -1
    );
    assert_eq!(reorganization["requeued"]["account"]["nonce"], 0);
    assert_eq!(reorganization["old_inclusion_canonical"], false);
    expected.parent_height = (-1).into();
    assert_eq!(lookup(c, hash, control.deadline), Some(expected.clone()));
    assert_eq!(observation(node, "parent-reorganization"), before);
    Detached {
        before,
        expected,
        reorganization,
    }
}

impl Detached {
    pub(super) fn verify_pending(
        &self,
        node: &Node,
        c: &Conductor<Otp26>,
        control: &Control,
        hash: &str,
        reopened: &Value,
    ) {
        assert_eq!(reopened["snapshot"], self.reorganization["requeued"]);
        assert_eq!(
            lookup(c, hash, control.deadline),
            Some(self.expected.clone())
        );
        assert_eq!(observation(node, "parent-reorganization"), self.before);
    }

    pub(super) fn reinclude(
        self,
        node: &Node,
        c: &Conductor<Otp26>,
        control: &mut Control,
        hash: &str,
    ) -> Value {
        let Self {
            before,
            mut expected,
            reorganization,
        } = self;
        let reincluded = control.command("reinclude", None);
        assert_eq!(reincluded["before"], reorganization["requeued"]);
        assert_eq!(reincluded["included"]["top"]["height"], 10);
        assert_eq!(reincluded["closed"]["top"]["height"], 11);
        assert_eq!(reincluded["included"]["lookup"]["body"]["block_height"], 10);
        assert_eq!(reincluded["included"]["lookup"]["body"]["hash"], hash);
        assert_eq!(
            reincluded["included"]["account"],
            reorganization["before"]["account"]
        );
        assert_eq!(
            reincluded["closed"]["account"],
            reorganization["before"]["account"]
        );
        assert_eq!(reincluded["closed"]["members"], json!([]));
        expected.parent_height = 10.into();
        assert_eq!(lookup(c, hash, control.deadline), Some(expected));
        assert_eq!(observation(node, "parent-reorganization"), before);
        json!({"reorganization":reorganization,"reincluded":reincluded,
        "observed_parent_heights":[8,-1,10],"unchanged_child":before})
    }
}
