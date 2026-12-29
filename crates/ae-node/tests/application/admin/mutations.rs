use super::*;
use ae_codec::api::{self, ApiType};
use ae_tx::CanonicalTransaction;

fn output(path: &std::path::Path, arguments: &[&str], code: i32, expected: &str) {
    let result = command(path, arguments);
    assert_eq!(result.status.code(), Some(code), "{result:?}");
    if code == 0 {
        assert_eq!(result.stdout, expected.as_bytes());
        assert!(result.stderr.is_empty());
    } else {
        assert_eq!(result.stderr, expected.as_bytes());
        assert!(result.stdout.is_empty());
    }
}
#[test]
fn foreground_admin_push_force_delete_and_reopen_preserve_native_cli_results() {
    let lab = Lab::new("on_demand", false);
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
    lab.write("alloc.json", &json!({api::encode(ApiType::AccountPubkey, &key.public_key().0):1_000_000_000_000_000_000u64}));
    let mut spend = ae_tx::Spend::new(
        key.public_key(),
        ae_types::Id::new(ae_types::IdTag::Account, [92; 32]),
    )
    .unwrap();
    spend.set_nonce(1.into());
    spend.set_amount(7.into());
    // The 6 KiB payload raises the gas cost above the small-transfer fixture.
    spend.set_fee(1_000_000_000_000_000u64.into());
    spend.set_payload(vec![1; 6000]);
    let mut signed = b"ae_application_tests".to_vec();
    signed.extend(spend.encode());
    let tx = ae_tx::SignedTransaction::new(
        ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
        vec![key.sign(&signed)],
    );
    let encoded = api::encode(ApiType::Transaction, &tx.encode());
    assert!(encoded.len() > 4096);
    let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
    let directory = socket::Directory::new();
    let path = directory.path();
    let pushed = "The transaction is being put in the pool.\n";
    let deleted = "Tx deleted from the pool.\n";
    let mut inspection = None;
    for round in 0..2 {
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "admin-mutations");
        process.event("ready");
        if round == 0 {
            output(&path, &["tx_pool", "push", &encoded], 0, pushed);
        } else {
            output(&path, &["tx_pool", "size"], 0, "1");
            let result = command(&path, &["tx_pool", "inspect", &hash]);
            assert!(result.status.success());
            assert_eq!(Some(result.stdout), inspection);
        }
        output(
            &path,
            &["tx_pool", "push", &encoded],
            1,
            "Transaction push failed: already_known\n",
        );
        output(&path, &["tx_pool", "delete", &hash], 0, deleted);
        output(
            &path,
            &["tx_pool", "delete", &hash],
            1,
            "Transaction not present in the tx-pool\n",
        );
        output(
            &path,
            &["tx_pool", "push", &encoded, "--force=false"],
            1,
            "Transaction push failed: already_known\n",
        );
        output(
            &path,
            &["tx_pool", "push", &encoded, "--force", "-t", "0"],
            1,
            "Admin request timed out before submission\n",
        );
        output(&path, &["tx_pool", "size"], 0, "0");
        output(
            &path,
            &["tx_pool", "push", "tx_invalid", "--force"],
            1,
            "Decode error, the transaction is invalid\n",
        );
        // The last duplicate wins before the owner sees the request. A
        // zero final timeout must leave the deletion marker untouched.
        output(
            &path,
            &["tx_pool", "push", "-ft", "+1", &encoded, "-t-0"],
            1,
            "Admin request timed out before submission\n",
        );
        output(
            &path,
            &[
                "tx_pool",
                "push",
                &encoded,
                "-ff",
                "--force=false",
                "-t60001",
            ],
            1,
            "Transaction push failed: already_known\n",
        );
        output(
            &path,
            &[
                "tx_pool",
                "size",
                "--show=visited",
                "--show",
                "all",
                "-t0",
                "-t+60001",
            ],
            0,
            "0",
        );
        output(
            &path,
            &["tx_pool", "push", "-fft", "60001", &encoded],
            0,
            pushed,
        );
        let result = command(&path, &["tx_pool", "inspect", &hash]);
        assert!(result.status.success());
        inspection = Some(result.stdout);
        output(
            &path,
            &["tx_pool", "push", &encoded, "--force", "true"],
            0,
            pushed,
        );
        let result = command(&path, &["tx_pool", "inspect", &hash]);
        assert_eq!(Some(result.stdout), inspection);
        process.signal(rustix::process::Signal::TERM);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
        assert!(!path.exists());
    }
}
