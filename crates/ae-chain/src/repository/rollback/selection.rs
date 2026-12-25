// The db_rollback selector in aeternity fa2a6d7, apps/aeutils/priv/db_rollback.
// ISC notice in repository LICENSE. Selection only reads a single snapshot.
use super::Target;
use crate::{
    publication::Kind,
    repository::{Error as RepositoryError, Read, View, retention},
};
use ae_codec::{
    api::{self, ApiError, ApiType},
    headers::Header,
};
use ae_types::Hash256;
use num_bigint::BigInt;
use std::{collections::BTreeMap, fmt};

#[derive(Debug, Clone, Default)]
pub struct Options<'a> {
    pub whitelist: bool,
    pub height: Option<BigInt>,
    pub hash: Option<&'a str>,
}

#[derive(Debug, Clone, Copy)]
pub struct Selection {
    pub top_height: u64,
    pub top_hash: Hash256,
    pub target: Target,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Repository(RepositoryError),
    MissingTarget,
    AboveTop { requested: BigInt, top: u64 },
    MissingHeight(BigInt),
    MarkedForGc { height: u64, lowest: u128 },
    Decode(ApiError),
    NonBlock(ApiType),
    UnknownHash(Hash256),
    KindMismatch { requested: Kind, stored: Kind },
    HeightMismatch { requested: BigInt, stored: u64 },
    EmptyWhitelist,
    NoEligibleCheckpoint,
}

impl From<RepositoryError> for Error {
    fn from(error: RepositoryError) -> Self {
        Self::Repository(error)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Repository(e) => fmt::Display::fmt(e, f),
            Self::MissingTarget => f.write_str("Missing rollback target"),
            Self::AboveTop { requested, top } => write!(
                f,
                "Rollback height ({requested}) exceeds current top height ({top})"
            ),
            Self::MissingHeight(h) => write!(f, "Could not fetch header at height {h}"),
            Self::MarkedForGc { height, lowest } => write!(
                f,
                "Rollback height ({height}) is marked for GC. Lowest allowed rollback height is {lowest}"
            ),
            Self::Decode(reason) => write!(f, "Decode failed with {reason}"),
            Self::NonBlock(kind) => write!(f, "Decode result: expected a block hash, got {kind:?}"),
            Self::UnknownHash(_) => f.write_str("Cannot find specified hash"),
            Self::KindMismatch { requested, stored } => {
                write!(f, "Expected {requested:?} header, found {stored:?}")
            }
            Self::HeightMismatch { .. } => {
                f.write_str("Blockhash height and given height do not match")
            }
            Self::EmptyWhitelist => f.write_str("No whitelist loaded"),
            Self::NoEligibleCheckpoint => f.write_str("Could not rollback from whitelist"),
        }
    }
}
impl std::error::Error for Error {}

// Keep the six logical reads separate. In particular the whitelist path
// never consults GC and an unknown hash never triggers a height lookup.
trait Source {
    fn top_height(&self) -> Result<u64, RepositoryError>;
    fn top_hash(&self) -> Result<Hash256, RepositoryError>;
    fn whitelist(&self) -> &BTreeMap<BigInt, Hash256>;
    fn gc_history(&self) -> Option<u64>;
    fn key(&self, height: &BigInt) -> Result<Option<Hash256>, RepositoryError>;
    fn header(&self, hash: Hash256) -> Result<Option<(Kind, u64)>, RepositoryError>;
}

struct Snapshot<'a, S> {
    view: &'a View<S>,
    whitelist: &'a BTreeMap<BigInt, Hash256>,
    gc: retention::Config,
}

impl<S: Read> Source for Snapshot<'_, S> {
    fn top_height(&self) -> Result<u64, RepositoryError> {
        let hash = self
            .view
            .status()
            .tip
            .ok_or(RepositoryError::Uninitialized)?;
        Ok(self.view.require_header(hash)?.common().height)
    }

    fn top_hash(&self) -> Result<Hash256, RepositoryError> {
        self.view.status().tip.ok_or(RepositoryError::Uninitialized)
    }

    fn whitelist(&self) -> &BTreeMap<BigInt, Hash256> {
        self.whitelist
    }

    fn gc_history(&self) -> Option<u64> {
        self.gc.enabled.then_some(self.gc.history)
    }

    fn key(&self, height: &BigInt) -> Result<Option<Hash256>, RepositoryError> {
        let Ok(height) = u64::try_from(height) else {
            return Ok(None);
        };
        let Some(hash) = self.view.canonical_key(height)? else {
            return Ok(None);
        };
        match self.view.header(hash)? {
            Some(Header::Key(k)) if k.common.height == height => Ok(Some(hash)),
            Some(_) => Err(RepositoryError::Corrupt("rollback key index")),
            None => Ok(None),
        }
    }

    fn header(&self, hash: Hash256) -> Result<Option<(Kind, u64)>, RepositoryError> {
        Ok(self.view.header(hash)?.map(|header| match header {
            Header::Key(k) => (Kind::Key, k.common.height),
            Header::Micro(m) => (Kind::Micro, m.common.height),
        }))
    }
}

/// Resolve the options after parsing. Pass the full signed whitelist entries
/// so negative checkpoints and an ineligible list stay distinguishable.
/// A selected hash can still be above the tip or on another branch. The
/// caller must independently validate ancestry and retained state.
pub fn select<S: Read>(
    view: &View<S>,
    options: Options<'_>,
    whitelist: &BTreeMap<BigInt, Hash256>,
    gc: retention::Config,
) -> Result<Selection, Error> {
    resolve(
        &Snapshot {
            view,
            whitelist,
            gc,
        },
        options,
    )
}

fn resolve(source: &impl Source, options: Options<'_>) -> Result<Selection, Error> {
    let top_height = source.top_height()?;
    let top_hash = source.top_hash()?;
    let target = if options.whitelist {
        from_whitelist(source, top_height)?
    } else if let Some(hash) = options.hash {
        from_hash(source, top_height, hash, options.height)?
    } else if let Some(height) = options.height {
        if height > BigInt::from(top_height) {
            return Err(Error::AboveTop {
                requested: height,
                top: top_height,
            });
        }
        let (height, _) = required_key(source, &height)?;
        check_gc(source, top_height, height)?;
        Target::Height(height)
    } else {
        return Err(Error::MissingTarget);
    };
    Ok(Selection {
        top_height,
        top_hash,
        target,
    })
}

fn check_gc(source: &impl Source, top: u64, height: u64) -> Result<(), Error> {
    if let Some(history) = source.gc_history() {
        // History includes the top. Zero can put the floor above u64::MAX.
        let lowest = (u128::from(top) + 1).saturating_sub(u128::from(history));
        if u128::from(height) < lowest {
            return Err(Error::MarkedForGc { height, lowest });
        }
    }
    Ok(())
}

fn required_key(source: &impl Source, height: &BigInt) -> Result<(u64, Hash256), Error> {
    let hash = source
        .key(height)?
        .ok_or_else(|| Error::MissingHeight(height.clone()))?;
    let height = u64::try_from(height).map_err(|_| Error::MissingHeight(height.clone()))?;
    Ok((height, hash))
}

fn from_whitelist(source: &impl Source, top: u64) -> Result<Target, Error> {
    let checkpoints = source.whitelist();
    if checkpoints.is_empty() {
        return Err(Error::EmptyWhitelist);
    }
    let mut matched = None;
    for (height, &expected) in checkpoints.range(..BigInt::from(top)) {
        let (h, stored) = required_key(source, height)?;
        if stored != expected {
            // A mismatch at genesis still attempts height -1.
            if matched.is_none() {
                matched = Some(required_key(source, &(height - 1u8))?.0);
            }
            break;
        }
        matched = Some(h);
    }
    matched
        .map(Target::Height)
        .ok_or(Error::NoEligibleCheckpoint)
}

fn from_hash(
    source: &impl Source,
    top: u64,
    text: &str,
    height: Option<BigInt>,
) -> Result<Target, Error> {
    // Two-letter prefix, separator and at most 50 Base58 characters for a
    // 32-byte block hash and its four checksum bytes.
    let (tag, bytes) = api::decode_with_limit(text, 53).map_err(Error::Decode)?;
    let requested = match tag {
        ApiType::KeyBlockHash => Kind::Key,
        ApiType::MicroBlockHash => Kind::Micro,
        other => return Err(Error::NonBlock(other)),
    };
    let hash = Hash256(
        bytes
            .try_into()
            .map_err(|_| Error::Decode(ApiError::IncorrectSize))?,
    );
    let (stored, actual) = source.header(hash)?.ok_or(Error::UnknownHash(hash))?;
    check_gc(source, top, actual)?;
    if requested != stored {
        return Err(Error::KindMismatch { requested, stored });
    }
    if let Some(requested) = height {
        if requested != BigInt::from(actual) {
            return Err(Error::HeightMismatch {
                requested,
                stored: actual,
            });
        }
        return Ok(Target::Height(actual));
    }
    Ok(match stored {
        Kind::Key => Target::Key(hash),
        Kind::Micro => Target::Micro(hash),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    // Same synthetic headers used by the two OTP 26 observations.
    fn id(label: &str) -> Hash256 {
        ae_crypto::sha256(format!("synthetic:{label}").as_bytes())
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Call {
        TopHeight,
        TopHash,
        Whitelist,
        Gc,
        At(i64),
        ByHash(Hash256),
    }

    use Call::*;

    #[derive(Default)]
    struct Case {
        options: Options<'static>,
        checkpoints: BTreeMap<BigInt, Hash256>,
        history: Option<u64>,
        missing: Option<i64>,
        calls: RefCell<Vec<Call>>,
    }
    impl Case {
        fn height(mut self, value: i64) -> Self {
            self.options.height = Some(value.into());
            self
        }
        fn hash(mut self, value: &'static str) -> Self {
            self.options.hash = Some(value);
            self
        }
        fn whitelist(mut self, entries: &[(i64, &str)]) -> Self {
            self.options.whitelist = true;
            self.checkpoints = entries
                .iter()
                .map(|&(h, label)| (h.into(), id(label)))
                .collect();
            self
        }
        fn history(mut self, depth: u64) -> Self {
            self.history = Some(depth);
            self
        }
        fn missing(mut self, height: i64) -> Self {
            self.missing = Some(height);
            self
        }
        fn record(&self, call: Call) {
            self.calls.borrow_mut().push(call);
        }
        fn check(&self, expected: Expected, reads: &[Call]) {
            let result = resolve(self, self.options.clone()).map(|selected| {
                assert_eq!(selected.top_height, 6);
                assert_eq!(selected.top_hash, id("m6"));
                selected.target
            });
            let calls = self.calls.borrow();
            assert_eq!(calls[..2], [TopHeight, TopHash]);
            assert_eq!(&calls[2..], reads);
            match (result, expected) {
                (Ok(Target::Height(h)), Height(want)) => assert_eq!(h, want),
                (Ok(Target::Key(h)), Key(want)) | (Ok(Target::Micro(h)), Micro(want)) => {
                    assert_eq!(h, id(want))
                }
                (Err(Error::MissingTarget), CaseClause) => (),
                (
                    Err(Error::KindMismatch {
                        requested: Kind::Key,
                        stored,
                    }),
                    BadMatch(want),
                ) => assert_eq!(stored, want),
                (Err(Error::Decode(ApiError::InvalidBase)), DecodeFailed) => (),
                (Err(Error::NonBlock(ApiType::AccountPubkey)), AccountPrefix) => (),
                (Err(error), Abort(message)) => assert_eq!(error.to_string(), message),
                other => panic!("unexpected selector outcome: {other:?}"),
            }
        }
    }

    impl Source for Case {
        fn top_height(&self) -> Result<u64, RepositoryError> {
            self.record(TopHeight);
            Ok(6)
        }
        fn top_hash(&self) -> Result<Hash256, RepositoryError> {
            self.record(TopHash);
            Ok(id("m6"))
        }
        fn whitelist(&self) -> &BTreeMap<BigInt, Hash256> {
            self.record(Whitelist);
            &self.checkpoints
        }
        fn gc_history(&self) -> Option<u64> {
            self.record(Gc);
            self.history
        }
        fn key(&self, height: &BigInt) -> Result<Option<Hash256>, RepositoryError> {
            let h = i64::try_from(height).unwrap();
            self.record(At(h));
            Ok(((0..=6).contains(&h) && Some(h) != self.missing).then(|| id(&format!("k{h}"))))
        }
        fn header(&self, hash: Hash256) -> Result<Option<(Kind, u64)>, RepositoryError> {
            self.record(ByHash(hash));
            for h in 0..=6 {
                if hash == id(&format!("k{h}")) {
                    return Ok(Some((Kind::Key, h)));
                }
            }
            Ok([
                ("m4", Kind::Micro, 4),
                ("m6", Kind::Micro, 6),
                ("s4", Kind::Key, 4),
                ("f7", Kind::Key, 7),
            ]
            .into_iter()
            .find(|(key, _, _)| id(key) == hash)
            .map(|(_, kind, h)| (kind, h)))
        }
    }

    #[derive(Debug)]
    enum Expected {
        Height(u64),
        Key(&'static str),
        Micro(&'static str),
        Abort(&'static str),
        DecodeFailed,
        AccountPrefix,
        CaseClause,
        BadMatch(Kind),
    }

    use Expected::*;

    macro_rules! otp {
        ($name:ident, $case:expr, $result:expr, $reads:expr $(,)?) => {
            #[test]
            fn $name() {
                $case.check($result, &$reads);
            }
        };
    }

    const K4: &str = "kh_2JPLnVpNdqomDP15KSMLfCBJ6phzQg6R9Y9y7CgNpgsfEw49Nk";
    const M4: &str = "mh_jNtv67FEgvTtd16NZteMPgCshooprQPwCpWtyVtMWFNF6ztjU";
    const M6: &str = "mh_YDbdDPP8MNzy9GDqEzpXGmPebxGeixnyD2c1svGEgaVgmKTaJ";
    const S4: &str = "kh_7WPpVixM7fVoGCTk3MvkMu2dHa4wPjytCgwZqB1cQJ5ZaZRXv";
    const F7: &str = "kh_2SAo5hoayrNDUURuX1Yw7kV94shY6vLtuLJJgTVFVJoHikYYZA";
    const K8: &str = "kh_H1qWkJhpEcNwpaLqmnXFtDasfSyCBgGdXdkuhyS5P8JvJ1GMz";
    const ACCOUNT_PREFIX_FOR_K4: &str = "ak_2JPLnVpNdqomDP15KSMLfCBJ6phzQg6R9Y9y7CgNpgsfEw49Nk";
    const KEY_PREFIX_FOR_M4: &str = "kh_jNtv67FEgvTtd16NZteMPgCshooprQPwCpWtyVtMWFNF6ztjU";
    const K3: &str = "kh_eHLfNfNMMq5Eevzp4Sf39fr4kn8ABBrSX8YbwPTnBPrhGQtY6";

    otp!(no_option, Case::default(), CaseClause, []);
    otp!(
        height_genesis,
        Case::default().height(0),
        Height(0),
        [At(0), Gc]
    );
    otp!(
        height_top,
        Case::default().height(6).history(1),
        Height(6),
        [At(6), Gc]
    );
    otp!(
        height_above_top,
        Case::default().height(7),
        Abort("Rollback height (7) exceeds current top height (6)"),
        []
    );
    otp!(
        height_negative,
        Case::default().height(-1),
        Abort("Could not fetch header at height -1"),
        [At(-1)]
    );
    otp!(
        height_hole,
        Case::default().height(3).missing(3),
        Abort("Could not fetch header at height 3"),
        [At(3)]
    );
    otp!(
        key_hash,
        Case::default().hash(K4),
        Key("k4"),
        [ByHash(id("k4")), Gc]
    );
    otp!(
        micro_hash,
        Case::default().hash(M4),
        Micro("m4"),
        [ByHash(id("m4")), Gc]
    );
    otp!(
        micro_tip,
        Case::default().hash(M6),
        Micro("m6"),
        [ByHash(id("m6")), Gc]
    );
    otp!(
        key_and_height,
        Case::default().height(4).hash(K4),
        Height(4),
        [ByHash(id("k4")), Gc]
    );
    otp!(
        micro_and_height,
        Case::default().height(4).hash(M4),
        Height(4),
        [ByHash(id("m4")), Gc]
    );
    otp!(
        side_key_hash_preflight,
        Case::default().hash(S4),
        Key("s4"),
        [ByHash(id("s4")), Gc]
    );
    otp!(
        stored_future_hash_preflight,
        Case::default().hash(F7),
        Key("f7"),
        [ByHash(id("f7")), Gc]
    );
    otp!(
        height_mismatch,
        Case::default().height(3).hash(M4),
        Abort("Blockhash height and given height do not match"),
        [ByHash(id("m4")), Gc]
    );
    otp!(
        hash_missing,
        Case::default().hash(K8),
        Abort("Cannot find specified hash"),
        [ByHash(id("k8"))]
    );
    otp!(
        hash_malformed,
        Case::default().hash("mh_invalid"),
        DecodeFailed,
        []
    );
    otp!(
        hash_nonblock,
        Case::default().hash(ACCOUNT_PREFIX_FOR_K4),
        AccountPrefix,
        []
    );
    otp!(
        hash_kind_mismatch,
        Case::default().hash(KEY_PREFIX_FOR_M4),
        BadMatch(Kind::Micro),
        [ByHash(id("m4")), Gc]
    );
    otp!(
        height_at_floor,
        Case::default().height(4).history(3),
        Height(4),
        [At(4), Gc]
    );
    otp!(
        height_below_floor,
        Case::default().height(3).history(3),
        Abort("Rollback height (3) is marked for GC. Lowest allowed rollback height is 4"),
        [At(3), Gc]
    );
    otp!(
        gc_long_history,
        Case::default().height(0).history(12),
        Height(0),
        [At(0), Gc]
    );
    otp!(
        micro_at_floor,
        Case::default().hash(M4).history(3),
        Micro("m4"),
        [ByHash(id("m4")), Gc]
    );
    otp!(
        hash_below_floor,
        Case::default().hash(K3).history(3),
        Abort("Rollback height (3) is marked for GC. Lowest allowed rollback height is 4"),
        [ByHash(id("k3")), Gc]
    );
    otp!(
        gc_before_mismatch,
        Case::default().height(5).hash(K3).history(3),
        Abort("Rollback height (3) is marked for GC. Lowest allowed rollback height is 4"),
        [ByHash(id("k3")), Gc]
    );
    otp!(
        empty,
        Case::default().whitelist(&[]),
        Abort("No whitelist loaded"),
        [Whitelist]
    );
    otp!(
        empty_overrides,
        Case::default().height(4).hash(M4).whitelist(&[]),
        Abort("No whitelist loaded"),
        [Whitelist]
    );
    otp!(
        top_only,
        Case::default().whitelist(&[(6, "k6")]),
        Abort("Could not rollback from whitelist"),
        [Whitelist]
    );
    otp!(
        higher_only,
        Case::default().whitelist(&[(7, "f7")]),
        Abort("Could not rollback from whitelist"),
        [Whitelist]
    );
    otp!(
        unsorted_matches,
        Case::default().whitelist(&[(5, "k5"), (1, "k1"), (3, "k3")]),
        Height(5),
        [Whitelist, At(1), At(3), At(5)]
    );
    otp!(
        exclude_top,
        Case::default().whitelist(&[(6, "k6"), (4, "k4"), (7, "f7")]),
        Height(4),
        [Whitelist, At(4)]
    );
    otp!(
        overrides_bad_inputs,
        Case::default()
            .height(-1)
            .hash("broken")
            .whitelist(&[(4, "k4")]),
        Height(4),
        [Whitelist, At(4)]
    );
    otp!(
        first_mismatch,
        Case::default().whitelist(&[(5, "k5"), (3, "s4")]),
        Height(2),
        [Whitelist, At(3), At(2)]
    );
    otp!(
        stop_at_mismatch,
        Case::default().whitelist(&[(1, "k1"), (4, "s4"), (5, "k5")]),
        Height(1),
        [Whitelist, At(1), At(4)]
    );
    otp!(
        genesis_match,
        Case::default().whitelist(&[(0, "k0")]),
        Height(0),
        [Whitelist, At(0)]
    );
    otp!(
        genesis_mismatch,
        Case::default().whitelist(&[(0, "k1")]),
        Abort("Could not fetch header at height -1"),
        [Whitelist, At(0), At(-1)]
    );
    otp!(
        negative_row,
        Case::default().whitelist(&[(-2, "k1"), (2, "k2")]),
        Abort("Could not fetch header at height -2"),
        [Whitelist, At(-2)]
    );
    otp!(
        missing_checkpoint,
        Case::default()
            .whitelist(&[(1, "k1"), (3, "k3")])
            .missing(3),
        Abort("Could not fetch header at height 3"),
        [Whitelist, At(1), At(3)]
    );
    otp!(
        missing_fallback,
        Case::default().whitelist(&[(3, "k4")]).missing(2),
        Abort("Could not fetch header at height 2"),
        [Whitelist, At(3), At(2)]
    );
    otp!(
        bypass_gc_match,
        Case::default().whitelist(&[(1, "k1")]).history(3),
        Height(1),
        [Whitelist, At(1)]
    );
    otp!(
        bypass_gc_fallback,
        Case::default().whitelist(&[(4, "s4")]).history(3),
        Height(3),
        [Whitelist, At(4), At(3)]
    );

    #[test]
    fn gc_floor_does_not_wrap_at_the_highest_wire_height() {
        let source = Case::default().history(1);
        assert_eq!(check_gc(&source, u64::MAX, u64::MAX), Ok(()));
        let source = Case::default().history(0);
        assert_eq!(
            check_gc(&source, u64::MAX, u64::MAX),
            Err(Error::MarkedForGc {
                height: u64::MAX,
                lowest: 1u128 << 64,
            })
        );
    }

    #[test]
    fn large_signed_options_preserve_their_order() {
        let huge = BigInt::from(u64::MAX) + 1u8;
        let case = Case::default();
        let options = Options {
            height: Some(huge.clone()),
            ..Default::default()
        };
        assert_eq!(
            resolve(&case, options).unwrap_err(),
            Error::AboveTop {
                requested: huge.clone(),
                top: 6
            }
        );
        assert_eq!(*case.calls.borrow(), [TopHeight, TopHash]);
        let mut case = Case::default().whitelist(&[(4, "k4")]);
        case.checkpoints.insert(huge, id("f7"));
        case.check(Height(4), &[Whitelist, At(4)]);
    }

    #[test]
    fn gc_precedes_the_header_kind_and_supplied_height() {
        Case::default()
            .height(5)
            .hash(KEY_PREFIX_FOR_M4)
            .history(2)
            .check(
                Abort("Rollback height (4) is marked for GC. Lowest allowed rollback height is 5"),
                &[ByHash(id("m4")), Gc],
            );
    }

    // Exercise the public adapter on actual repository envelopes. The
    // fixture contains no state, transaction or rollback records.
    #[test]
    fn immutable_view_uses_header_reads_and_checks_the_key_index() {
        use crate::{
            block::{Block, DecodeConfig},
            repository as repo,
        };
        #[derive(Clone)]
        struct Headers(BTreeMap<Vec<u8>, Vec<u8>>);
        impl ae_trie::NodeReader for Headers {
            fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
                panic!("unexpected state read")
            }
        }
        impl Read for Headers {
            fn source_id(&self) -> u64 {
                1
            }
            fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, RepositoryError> {
                Ok(self.0.get(key).cloned())
            }
            fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, RepositoryError> {
                panic!("unexpected prefix scan")
            }
            fn range(
                &self,
                _: &[u8],
                _: &[u8],
                _: usize,
            ) -> Result<repo::Entries, RepositoryError> {
                panic!("unexpected range scan")
            }
            fn visit_range(
                &self,
                _: &[u8],
                _: &[u8],
                _: usize,
                _: &mut repo::Visitor<'_>,
            ) -> Result<(), RepositoryError> {
                panic!("unexpected range visit")
            }
        }
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/erlang_rollback.json"))
                .unwrap();
        let blocks = fixture["rows"][0]["blocks"].as_array().unwrap();
        let mut records = BTreeMap::new();
        let [genesis, key, micro] = ["g", "k1", "m11"].map(|name| {
            let entry = blocks.iter().find(|r| r["name"] == name).unwrap();
            let bytes = hex::decode(entry["block"].as_str().unwrap()).unwrap();
            let block = Block::decode(&bytes, DecodeConfig::default()).unwrap();
            let id = block.hash().unwrap();
            records.insert(
                repo::key(repo::BLOCKS, id.0),
                repo::blocks::encode(&block, &repo::ReadConfig::default()).unwrap(),
            );
            id
        });
        let identity = repo::Identity::new(
            &ae_protocol::NetworkProfile::mainnet(),
            genesis,
            Hash256::ZERO,
        );
        let status = repo::Status {
            revision: 3,
            tip: Some(micro),
        };
        records.insert(repo::IDENTITY.to_vec(), identity.encode());
        records.insert(repo::STATUS.to_vec(), status.encode());
        let index = repo::key(repo::KEYS, 1u64.to_be_bytes());
        records.insert(index.clone(), key.0.to_vec());
        let view = View::load(Headers(records.clone())).unwrap();
        let checkpoints = BTreeMap::new();
        let text = api::encode(ApiType::MicroBlockHash, &micro.0);
        let options = Options {
            hash: Some(&text),
            ..Default::default()
        };
        let chosen = select(&view, options, &checkpoints, Default::default()).unwrap();
        assert_eq!((chosen.top_height, chosen.top_hash), (1, micro));
        assert!(matches!(chosen.target, Target::Micro(h) if h==micro));
        let options = Options {
            height: Some(1.into()),
            ..Default::default()
        };
        let chosen = select(&view, options.clone(), &checkpoints, Default::default()).unwrap();
        assert!(matches!(chosen.target, Target::Height(1)));
        assert_eq!(view.status(), status);

        records.insert(index, micro.0.to_vec());
        let invalid = View::load(Headers(records)).unwrap();
        assert_eq!(
            select(&invalid, options, &checkpoints, Default::default()).unwrap_err(),
            Error::Repository(RepositoryError::Corrupt("rollback key index"))
        );
    }
}
