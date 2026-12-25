use super::Arguments;
use crate::{bootstrap::configured::Open, configuration::runtime::Core};
use ae_chain::repository::rollback::selection;

/// A read-only selection identified by the revision of the inspected view.
/// A future maintenance owner must recheck it before preparing an update.
#[derive(Debug, Clone, Copy)]
pub struct Resolved {
    pub revision: u64,
    pub selection: selection::Selection,
}

impl Arguments {
    /// The owner supplies the effective settings for this configured generation.
    /// Keep signed checkpoints, including those outside the wire height range.
    pub fn resolve(self, open: &Open, active: &Core) -> Result<Resolved, selection::Error> {
        let view = open.chain().database().view()?;
        let options = selection::Options {
            height: self.height,
            hash: self.hash.as_deref(),
            whitelist: self.whitelist,
        };
        let selection = selection::select(
            &view,
            options,
            open.auxiliary().whitelist().entries(),
            active.garbage_collection(),
        )?;
        Ok(Resolved {
            revision: view.status().revision,
            selection,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bootstrap::configured::{LogicalBackend, Prepared},
        configuration::{
            Configuration,
            execution::Specification,
            resolution::{Context, Directories},
        },
        test_execution_profile,
    };
    use ae_chain::repository::rollback::{Target, selection::Error};
    use ae_codec::api::{self, ApiType};
    use ae_state::Trees;
    use serde_json::json;
    use std::{fs, path::PathBuf};

    struct Assets(PathBuf);

    impl Drop for Assets {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn fixture() -> (Open, Core) {
        let root =
            std::env::temp_dir().join(format!("ae-rollback-selection-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let assets = Assets(root);
        let cwd = &assets.0;
        fs::write(cwd.join("alloc.json"), b"{}").unwrap();
        let hash = api::encode(ApiType::KeyBlockHash, &[9; 32]);
        fs::write(cwd.join("whitelist.json"), json!({"-1":hash}).to_string()).unwrap();
        let config = Configuration::from_value(json!({
            "fork_management":{"network_id":"ae_rollback_test"},
            "system":{"custom_prefunded_accs_file":"alloc.json"},
            "sync":{"whitelist_file":"whitelist.json"},
            "chain":{
                "persist":false, "hard_forks":{"1":0},
                "consensus":{"0":{"type":"pow_cuckoo"}},
                "garbage_collection":{"enabled":true,"history":50}
            }
        }))
        .unwrap();
        let context = Context::new(Directories {
            home: cwd.to_string_lossy().into(),
            data: cwd.join("data").to_string_lossy().into(),
            log: cwd.join("log").to_string_lossy().into(),
        })
        .unwrap();
        let resolved = config.resolve(&context).unwrap();
        let core = Core::resolve(&resolved, cwd).unwrap();
        let trees = Trees {
            accounts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            contracts: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        let prepared = Prepared::load(
            &resolved,
            None,
            cwd,
            &trees,
            &Specification::from_value(&test_execution_profile::default_value()).unwrap(),
            Default::default(),
            &6_000_000.into(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(prepared.logical_backend(), LogicalBackend::Memory);
        let open = prepared.open("unused", Default::default()).unwrap();
        // Drop the input files before selection. The snapshot must use the loaded map.
        (open, core)
    }

    #[test]
    fn configured_genesis_selection_keeps_the_revision_and_tip() {
        let (open, core) = fixture();
        assert!(core.garbage_collection().enabled);
        assert_eq!(core.garbage_collection().history, 50);
        let db = open.chain().database();
        let before = db.view().unwrap().status();
        assert!(before.revision > 0);
        let genesis = before.tip.unwrap();
        assert_eq!(genesis, open.chain().identity().genesis);
        let key = api::encode(ApiType::KeyBlockHash, &genesis.0);
        let micro = api::encode(ApiType::MicroBlockHash, &genesis.0);
        let resolve = |argv: &[&str]| {
            let result = Arguments::parse(argv).unwrap().resolve(&open, &core);
            assert_eq!(db.view().unwrap().status(), before, "{argv:?}");
            if let Ok(report) = &result {
                assert_eq!(report.revision, before.revision);
                assert_eq!(report.selection.top_hash, genesis);
                assert_eq!(report.selection.top_height, 0);
            }
            result.map(|report| report.selection.target)
        };
        assert!(matches!(resolve(&["-h+0"]), Ok(Target::Height(0))));
        assert!(matches!(resolve(&["-b", &key]), Ok(Target::Key(hash)) if hash == genesis));
        assert!(matches!(
            resolve(&["--height=0", "--blockhash", &key]),
            Ok(Target::Height(0))
        ));
        assert_eq!(
            resolve(&["-h1", "-b", &key]).unwrap_err(),
            Error::HeightMismatch {
                requested: 1.into(),
                stored: 0
            }
        );
        assert!(matches!(
            resolve(&["-b", &micro]),
            Err(Error::KindMismatch { .. })
        ));
        assert_eq!(
            resolve(&["--whitelist=false"]).unwrap_err(),
            Error::MissingTarget
        );
        assert_eq!(
            resolve(&["-h", "-2"]).unwrap_err(),
            Error::MissingHeight((-2).into())
        );
        // A negative checkpoint survives only in the full map. Its lookup takes
        // precedence over both an undecodable hash and an above-tip height.
        assert!(open.checkpoints().is_empty());
        assert_eq!(
            resolve(&["-b", "invalid", "-h5", "-w"]).unwrap_err(),
            Error::MissingHeight((-1).into())
        );
    }
}
