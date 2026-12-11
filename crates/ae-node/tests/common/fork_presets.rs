use std::path::Path;

pub fn write(data: &Path, network: &[u8]) {
    let (suffix, files) = match network {
        b"ae_mainnet" => (
            "",
            [
                include_bytes!("../../../ae-chain/data/mainnet_minerva_accounts.json").as_slice(),
                include_bytes!("../../../ae-chain/data/mainnet_fortuna_accounts.json").as_slice(),
                include_bytes!("../../../ae-chain/data/mainnet_lima_accounts.json").as_slice(),
                include_bytes!("../../../ae-chain/data/mainnet_lima_extra_accounts.json")
                    .as_slice(),
                include_bytes!("../../../ae-chain/data/mainnet_lima_contracts.json").as_slice(),
            ],
        ),
        b"ae_uat" => (
            "_uat",
            [
                include_bytes!("../../../ae-chain/data/uat_minerva_accounts.json").as_slice(),
                include_bytes!("../../../ae-chain/data/uat_fortuna_accounts.json").as_slice(),
                include_bytes!("../../../ae-chain/data/uat_lima_accounts.json").as_slice(),
                include_bytes!("../../../ae-chain/data/uat_lima_extra_accounts.json").as_slice(),
                include_bytes!("../../../ae-chain/data/uat_lima_contracts.json").as_slice(),
            ],
        ),
        _ => ("_test", [b"{}".as_slice(); 5]),
    };
    for ((directory, asset), bytes) in [
        (".minerva", "accounts"),
        (".fortuna", "accounts"),
        (".lima", "accounts"),
        (".lima", "extra_accounts"),
        (".lima", "contracts"),
    ]
    .into_iter()
    .zip(files)
    {
        let directory = data.join("aecore").join(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(format!("{asset}{suffix}.json")), bytes).unwrap();
    }
}
