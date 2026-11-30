use super::*;

#[test]
fn gas_price_cli_round_trips_maximum_integer_and_resets_after_process_restart() {
    let lab = Lab::new("on_demand", false);
    let directory = socket::Directory::new();
    let path = directory.path();
    let maximum = num_bigint::BigUint::from_bytes_be(&[255; 1024]).to_str_radix(10);
    for _ in 0..2 {
        let mut cmd = lab.command();
        cmd.arg("--admin-socket").arg(&path);
        let mut process = Process::spawn(&lab, cmd, "admin-gas-price");
        process.event("ready");
        let original = command(&path, &["tx_pool", "miner_gas_price", "get"]);
        assert!(original.status.success());
        assert_eq!(original.stdout, b"1000000000");
        let rejected = command(&path, &["tx_pool", "miner_gas_price", "set", "999999"]);
        assert_eq!(rejected.status.code(), Some(2));
        for value in ["1000000", maximum.as_str()] {
            let set = command(&path, &["tx_pool", "miner_gas_price", "set", value]);
            assert!(set.status.success(), "{set:?}");
            assert_eq!(set.stdout, format!("Updated to {value}\n").as_bytes());
            assert!(set.stderr.is_empty());
            let read = command(&path, &["tx_pool", "miner_gas_price", "get"]);
            assert!(read.status.success(), "{read:?}");
            assert_eq!(read.stdout, value.as_bytes());
        }
        process.signal(rustix::process::Signal::TERM);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
    }
}
