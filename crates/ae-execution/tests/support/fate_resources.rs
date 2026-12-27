use super::*;
use ae_crypto::Ed25519SecretKey;
use ae_execution::{
    Context as TxContext,
    contracts::{
        self,
        fate::{
            Config,
            resources::{ResourceUsage, Stage, TerminalKind},
        },
    },
};
use ae_protocol::NetworkProfile;
use ae_state::{Trees, accounts::Account, calls::ReturnType};
use ae_tx::{CanonicalTransaction, ContractOperation, ContractTransaction, SignedTransaction};
use ae_types::{Id, IdTag};
use ae_vm_fate::maps::order::Otp26;

fn unpack(text: &str) -> J {
    let packed: J = serde_json::from_str(text).unwrap();
    let pool = rows(&packed["values"]);
    name_tests::expand(&packed["root"], pool, pool.len())
}
static CREATES: LazyLock<J> =
    LazyLock::new(|| unpack(include_str!("../fixtures/erlang_contract_create.json")));
static CALLS: LazyLock<J> =
    LazyLock::new(|| unpack(include_str!("../fixtures/erlang_contract_call.json")));

struct Case {
    row: &'static J,
    host: ae_execution::fate_chain::remote::State,
    context: TxContext,
    vm: Context,
    order: Otp26,
    overrides: Overrides,
    network: NetworkProfile,
    secret: Ed25519SecretKey,
    signed: SignedTransaction<ContractTransaction>,
}
impl Case {
    fn new(create: bool, mode: &str) -> Self {
        let fixture = if create { &*CREATES } else { &*CALLS };
        let row = rows(&fixture["cases"])
            .iter()
            .find(|r| {
                r["protocol"] == 8
                    && r["vm"] == 8
                    && r["mode"] == mode
                    && r["gas"] == 100000
                    && r["dry_run"] == false
                    && r["result"]["kind"] == "ok"
                    && (create || r["amount"] == 0)
            })
            .unwrap();
        let secret = Ed25519SecretKey::from_seed(&[73; 32]);
        let network = NetworkProfile::mainnet();
        let mut host = contract_call_tests::chain(row);
        let mut account = Account::new(secret.public_key(), 1_000_000_000_000_000u64.into());
        account.set_nonce(7.into());
        host.accounts.enter(&account).unwrap();
        let old = if create {
            ContractTransaction::decode(&bytes(&row["transaction"])).unwrap()
        } else {
            contract_call_tests::transaction(row)
        };
        let signed = sign(&secret, &network, &old, old.operation().clone());
        let context = if create {
            contract_create_tests::tx_context(row)
        } else {
            contract_call_tests::tx_context(row)
        };
        assert!(context.payer.is_none());
        assert!(context.ga_authenticated.is_empty());
        Self {
            row,
            host,
            context,
            vm: contract_call_tests::vm_context(row),
            order: otp_order::profile(&fixture["profile"]),
            overrides: Overrides::default(),
            network,
            secret,
            signed,
        }
    }
    fn config(&self) -> Config<'_, Otp26> {
        Config {
            control: None,
            context: &self.vm,
            order: &self.order,
            overrides: &self.overrides,
            environment: &self.host.environment,
            history: self.host.history.clone(),
            auth_tx: None,
            metering_floor: None,
            diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
        }
    }
    fn trees(&self) -> Trees<MemoryStore, MemoryStore> {
        contract_call_tests::trees(self.row, &self.host)
    }
}
fn sign(
    secret: &Ed25519SecretKey,
    network: &NetworkProfile,
    old: &ContractTransaction,
    operation: ContractOperation,
) -> SignedTransaction<ContractTransaction> {
    let mut tx =
        ContractTransaction::new(Id::new(IdTag::Account, secret.public_key().0), operation)
            .unwrap();
    tx.set_nonce(old.nonce().clone());
    tx.set_fee(old.fee().clone());
    tx.set_gas(old.gas().clone());
    tx.set_gas_price(old.gas_price().clone());
    tx.set_amount(old.amount().clone());
    tx.set_ttl(old.ttl().clone());
    let mut payload = network.signing_prefix(false);
    payload.extend(tx.encode());
    let signature = secret.sign(&payload);
    SignedTransaction::new(tx, vec![signature])
}
fn same_receipt(left: &contracts::Receipt, right: &contracts::Receipt) {
    assert_eq!(left.transaction_hash, right.transaction_hash);
    assert_eq!(left.call.id, right.call.id);
    assert_eq!(
        left.call.serialize().unwrap(),
        right.call.serialize().unwrap()
    );
    assert_eq!(left.gas, right.gas);
    assert_eq!(left.events, right.events);
}
fn complete(usage: &ResourceUsage) {
    assert!(usage.settled);
    assert_eq!(usage.vm_terminal, Some(TerminalKind::Returned));
    assert!(usage.attempted_advances > 0);
    assert!(usage.attempted_advances <= usage.maximum_advances);
    for stage in [
        Stage::Entry,
        Stage::PreparedVmEntry,
        Stage::RunStart,
        Stage::SetupComplete,
        Stage::BeforeFinalize,
        Stage::VmTerminal,
        Stage::ReturnEncoded,
        Stage::TreesProjected,
    ] {
        assert_eq!(
            usage.remaining_at(stage).unwrap().depth,
            usage.initial.depth
        );
        assert!(usage.charged_at(stage).is_some());
    }
    for pair in [
        Stage::Entry,
        Stage::PreparedVmEntry,
        Stage::RunStart,
        Stage::SetupComplete,
        Stage::BeforeFinalize,
        Stage::VmTerminal,
        Stage::ReturnEncoded,
        Stage::TreesProjected,
    ]
    .windows(2)
    {
        assert!(usage.charged_between(pair[0], pair[1]).is_some());
    }
    assert!(usage.charged_at(Stage::TreesProjected).unwrap().nodes > 0);
}

#[test]
fn observed_signed_create_and_call_preserve_receipts_roots_and_charge_milestones() {
    let case = Case::new(true, "store");
    let config = case.config();
    let initial = case.trees();
    let mut totals = Vec::new();
    for factor in [1, 2] {
        let limits = Limits {
            max_nodes: factor * Limits::default().max_nodes,
            max_bytes: factor * Limits::default().max_bytes,
            ..Default::default()
        };
        let mut old = initial.clone();
        let mut observed = initial.clone();
        let expected = contracts::execute_signed_create(
            &case.signed,
            &mut old,
            &case.network,
            &case.context,
            &config,
            limits,
            10000,
        )
        .unwrap();
        let report = contracts::execute_signed_create_observed(
            &case.signed,
            &mut observed,
            &case.network,
            &case.context,
            &config,
            limits,
            10000,
        );
        let receipt = report.result.unwrap();
        same_receipt(&receipt, &expected);
        assert_eq!(
            publication_tests::snapshot(&observed),
            publication_tests::snapshot(&old)
        );
        complete(&report.usage);
        assert!(
            report
                .usage
                .charged_at(Stage::PreparedVmEntry)
                .unwrap()
                .bytes
                > 0
        );
        assert!(receipt.call.return_value.is_empty());
        assert_eq!(
            BigInt::from_bytes_be(num_bigint::Sign::Plus, receipt.call.gas_used.as_bytes()),
            number(&case.row["result"]["calls"][0]["gas_used"])
        );
        let unit = ae_vm_fate::encoding::encode(&Value::Tuple(vec![]), limits).unwrap();
        let encoded = report
            .usage
            .charged_between(Stage::VmTerminal, Stage::ReturnEncoded)
            .unwrap();
        assert_eq!(encoded.nodes, 0);
        assert_eq!(encoded.bytes, unit.len());
        let created_store = observed
            .contracts
            .lookup_with_code(receipt.call.contract, Default::default())
            .unwrap()
            .unwrap()
            .0
            .store
            .unwrap()
            .contents()
            .unwrap();
        assert!(created_store.len() > 1);
        let followup = &rows(&case.row["result"]["followups"])[0];
        let original = ContractTransaction::decode(&bytes(&followup["transaction"])).unwrap();
        let mut operation = original.operation().clone();
        let ContractOperation::Call { contract, .. } = &mut operation else {
            panic!("call")
        };
        *contract = Id::new(IdTag::Contract, receipt.call.contract);
        let signed = sign(&case.secret, &case.network, &original, operation);
        let expected = contracts::execute_signed_call(
            &signed,
            &mut old,
            &case.network,
            &case.context,
            &config,
            limits,
            10000,
        )
        .unwrap();
        let called = contracts::execute_signed_call_observed(
            &signed,
            &mut observed,
            &case.network,
            &case.context,
            &config,
            limits,
            10000,
        );
        let receipt = called.result.unwrap();
        same_receipt(&receipt, &expected);
        assert_eq!(
            publication_tests::snapshot(&observed),
            publication_tests::snapshot(&old)
        );
        complete(&called.usage);
        assert_eq!(
            receipt.call.return_value,
            bytes(&followup["result"]["calls"][0]["return_value"])
        );
        assert_eq!(
            BigInt::from_bytes_be(num_bigint::Sign::Plus, receipt.call.gas_used.as_bytes()),
            number(&followup["result"]["calls"][0]["gas_used"])
        );
        let encoded = called
            .usage
            .charged_between(Stage::VmTerminal, Stage::ReturnEncoded)
            .unwrap();
        assert_eq!(encoded.nodes, 0);
        assert_eq!(encoded.bytes, receipt.call.return_value.len());
        assert_eq!(
            observed
                .contracts
                .lookup_with_code(receipt.call.contract, Default::default())
                .unwrap()
                .unwrap()
                .0
                .store
                .unwrap()
                .contents()
                .unwrap(),
            created_store
        );
        assert_eq!(
            observed
                .accounts
                .lookup(case.secret.public_key())
                .unwrap()
                .unwrap()
                .nonce(),
            &9.into()
        );
        totals.push((
            report.usage.charged_at(Stage::TreesProjected),
            called.usage.charged_at(Stage::TreesProjected),
        ));
    }
    assert_eq!(
        totals[0], totals[1],
        "charged units do not depend on unused headroom"
    );
}

#[test]
fn observed_normal_revert_and_preparation_stop_have_honest_partial_reports() {
    let case = Case::new(false, "revert");
    let config = case.config();
    let base = case.trees();
    let mut old = base.clone();
    let mut next = base.clone();
    let expected = contracts::execute_signed_call(
        &case.signed,
        &mut old,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    )
    .unwrap();
    let observed = contracts::execute_signed_call_observed(
        &case.signed,
        &mut next,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    );
    let receipt = observed.result.unwrap();
    same_receipt(&receipt, &expected);
    assert_eq!(receipt.call.return_type, ReturnType::Revert);
    assert_eq!(
        publication_tests::snapshot(&next),
        publication_tests::snapshot(&old)
    );
    assert_eq!(
        next.contracts.tree().root_hash(),
        base.contracts.tree().root_hash()
    );
    assert!(observed.usage.settled);
    assert_eq!(observed.usage.vm_terminal, Some(TerminalKind::Revert));
    assert!(observed.usage.remaining_at(Stage::ReturnEncoded).is_some());
    assert_eq!(observed.usage.remaining_at(Stage::BeforeFinalize), None);
    assert_eq!(observed.usage.remaining_at(Stage::TreesProjected), None);
    // An ordinarily funded call cannot be admitted after its caller has no fee balance.
    let mut poor = base.clone();
    let mut account = Account::new(case.secret.public_key(), 0.into());
    account.set_nonce(7.into());
    poor.accounts.enter(&account).unwrap();
    let before = publication_tests::snapshot(&poor);
    let mut old = poor.clone();
    let error = contracts::execute_signed_call(
        &case.signed,
        &mut old,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    )
    .unwrap_err();
    let observed = contracts::execute_signed_call_observed(
        &case.signed,
        &mut poor,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    );
    assert_eq!(
        format!("{:?}", observed.result.unwrap_err()),
        format!("{error:?}")
    );
    assert_eq!(publication_tests::snapshot(&poor), before);
    assert_eq!(publication_tests::snapshot(&old), before);
    assert!(!observed.usage.settled);
    assert_eq!(observed.usage.vm_terminal, None);
    assert_eq!(observed.usage.attempted_advances, 0);
    assert_eq!(observed.usage.remaining_at(Stage::PreparedVmEntry), None);
    assert_eq!(observed.usage.remaining_at(Stage::SetupComplete), None);
}

#[test]
fn observed_operational_stop_and_retry_preserve_original_error_and_caller_roots() {
    let case = Case::new(false, "return");
    let config = case.config();
    let base = case.trees();
    let before = publication_tests::snapshot(&base);
    let mut old = base.clone();
    let mut next = base.clone();
    let error = contracts::execute_signed_call(
        &case.signed,
        &mut old,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        0,
    )
    .unwrap_err();
    let stopped = contracts::execute_signed_call_observed(
        &case.signed,
        &mut next,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        0,
    );
    let contracts::Error::FateResourceLimit(expected) = error else {
        panic!("resource limit")
    };
    let contracts::Error::FateResourceLimit(actual) = stopped.result.unwrap_err() else {
        panic!("resource limit")
    };
    assert_eq!(*actual, *expected);
    assert_eq!(publication_tests::snapshot(&old), before);
    assert_eq!(publication_tests::snapshot(&next), before);
    assert_eq!(stopped.usage.attempted_advances, 0);
    assert!(!stopped.usage.settled);
    assert!(
        stopped
            .usage
            .charged_at(Stage::SetupComplete)
            .unwrap()
            .nodes
            > 0
    );
    assert_eq!(stopped.usage.remaining_at(Stage::VmTerminal), None);
    let larger = contracts::execute_signed_call_observed(
        &case.signed,
        &mut next,
        &case.network,
        &case.context,
        &config,
        contracts::fate::resources::transaction_limits(),
        0,
    );
    let contracts::Error::FateResourceLimit(report) = larger.result.unwrap_err() else {
        panic!("resource limit")
    };
    assert_ne!(report.allowance_at_run_start, actual.allowance_at_run_start);
    assert_eq!(
        report.charged_before_checkpoint,
        actual.charged_before_checkpoint
    );
    assert!(report.charged_before_checkpoint.unwrap().0 > 0);
    assert_eq!(
        larger.usage.charged_at(Stage::SetupComplete),
        stopped.usage.charged_at(Stage::SetupComplete)
    );
    assert_eq!(publication_tests::snapshot(&next), before);

    let expected = contracts::execute_signed_call(
        &case.signed,
        &mut old,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    )
    .unwrap();
    let recovered = contracts::execute_signed_call_observed(
        &case.signed,
        &mut next,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    );
    same_receipt(&recovered.result.unwrap(), &expected);
    complete(&recovered.usage);
    assert_eq!(
        publication_tests::snapshot(&old),
        publication_tests::snapshot(&next)
    );

    // Calibrate the actual successful write count once, then refuse its final
    // settlement write. No observer hook or fabricated completion is involved.
    let faults = oracle_write_tests::Faults::default();
    let host = oracle_write_tests::fault_host(case.host.clone(), &faults);
    let base = contract_call_tests::trees(case.row, &host);
    let before = publication_tests::snapshot(&base);
    let mut calibrated = base.clone();
    faults.writes_left.set(Some(usize::MAX));
    contracts::execute_signed_call(
        &case.signed,
        &mut calibrated,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    )
    .unwrap();
    let writes = usize::MAX - faults.writes_left.get().unwrap();
    assert!(writes > 0);
    faults.writes_left.set(Some(writes - 1));
    let mut old = base.clone();
    let expected = contracts::execute_signed_call(
        &case.signed,
        &mut old,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    )
    .unwrap_err();
    faults.writes_left.set(Some(writes - 1));
    let mut next = base.clone();
    let failed = contracts::execute_signed_call_observed(
        &case.signed,
        &mut next,
        &case.network,
        &case.context,
        &config,
        Limits::default(),
        10000,
    );
    faults.writes_left.set(None);
    let error = failed.result.unwrap_err();
    assert!(format!("{error:?}").contains("Backend"));
    assert_eq!(format!("{error:?}"), format!("{expected:?}"));
    assert_eq!(publication_tests::snapshot(&old), before);
    assert_eq!(publication_tests::snapshot(&next), before);
    assert!(failed.usage.remaining_at(Stage::TreesProjected).is_some());
    assert_eq!(failed.usage.vm_terminal, Some(TerminalKind::Returned));
    assert!(!failed.usage.settled, "projection is not settlement");
}
