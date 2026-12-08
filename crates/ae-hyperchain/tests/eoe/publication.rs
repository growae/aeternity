use super::*;
use ae_hyperchain::eoe::publication::{Frame, ReceiptError};

#[derive(Clone)]
struct CountingHost {
    inner: TestHost,
    signed: usize,
}
impl Host for CountingHost {
    type Error = String;
    type View = u64;
    type Finalized = J;
    fn is_operational(error: &String) -> bool {
        TestHost::is_operational(error)
    }
    fn create_vote(
        &mut self,
        voter: AccountPublicKey,
        epoch: &Unsigned,
        kind: &Unsigned,
        fields: &Payload,
        limits: Limits,
    ) -> Result<SignedTransaction<Transaction>, String> {
        self.signed += 1;
        self.inner.create_vote(voter, epoch, kind, fields, limits)
    }
    fn publish(&mut self, signed: SignedTransaction<Transaction>) -> Result<bool, String> {
        self.inner.publish(signed)
    }
    fn finalize(
        &mut self,
        epoch: &Unsigned,
        leader: AccountPublicKey,
        calldata: &[u8],
        nonce: &Unsigned,
        view: Option<&u64>,
    ) -> Result<J, String> {
        self.inner.finalize(epoch, leader, calldata, nonce, view)
    }
}

#[test]
fn immediate_and_resumed_publications_match_original_batches_and_single_receipts() {
    let order = otp_order::profile(&DATA["profile"]);
    let selected: Vec<_> = DATA["runs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            matches!(
                row["name"].as_str(),
                Some("basic" | "rejected" | "ignored_rejections")
            )
        })
        .collect();
    assert_eq!(selected.len(), 6);
    let mut native_errors = 0;
    for row in selected {
        let owned: BTreeSet<_> = row["owned"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| pubkey(n.as_u64().unwrap()))
            .collect();
        assert!(owned.len() <= 3);
        let get = |name| {
            row["config"][1]
                .as_array()
                .unwrap()
                .iter()
                .find(|p| p[0] == atom(name))
                .map(|p| &p[1])
        };
        let block_time = get("block_time").map_or(1000, small);
        let mode = if row["mode"] == "fork" {
            Mode::Fork
        } else {
            Mode::Length
        };
        let mut immediate = Machine::new(mode, owned.clone(), block_time.into());
        let mut resumed = immediate.clone();
        let keys = row["owned"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| {
                let k = signer(n.as_u64().unwrap());
                (k.public_key(), k)
            })
            .collect();
        let mut immediate_host = CountingHost {
            inner: TestHost {
                keys: Arc::new(keys),
                published: vec![],
                entropy_heights: vec![],
                parent_events: vec![],
                reject: get("reject") == Some(&atom("true")),
                chain_error: get("chain_error") == Some(&atom("true")),
                entropy_missing: get("entropy_missing") == Some(&atom("true")),
            },
            signed: 0,
        };
        let mut resumed_host = immediate_host.clone();
        let steps = row["steps"].as_array().unwrap();
        assert!(steps.len() <= 11);
        let mut total_publications = 0;
        for (index, step) in steps.iter().enumerate() {
            for h in [&mut immediate_host, &mut resumed_host] {
                h.inner.published.clear();
                h.inner.entropy_heights.clear();
                h.inner.parent_events.clear();
            }
            if !step["native"].is_null() {
                // Both ignored-rejection rows end with a GetFinalize whose
                // leader key is not owned. Keep the captured badarg and its
                // entropy/parent effects; this is not a successful transition.
                assert_eq!(row["name"], "ignored_rejections");
                assert_eq!(index + 1, steps.len());
                assert_eq!(field(&step["input"], "kind"), &atom("get"));
                assert_eq!(step["native"], native_json(Native::Badarg));
                let before_machine = immediate.clone();
                let before_signed = resumed_host.signed;
                assert!(matches!(
                    immediate.step(
                        event(&step["input"]),
                        &mut immediate_host,
                        &order,
                        Limits::default(),
                    ),
                    Err(StepError::Host(error)) if error == "missing leader key"
                ));
                // begin consumes its candidate on error. This final fixture
                // step retains the pre-call Machine; no callback is replayed.
                assert!(matches!(
                    Frame::begin(
                        resumed.clone(),
                        event(&step["input"]),
                        &mut resumed_host,
                        &order,
                        Limits::default(),
                    ),
                    Err(StepError::Host(error)) if error == "missing leader key"
                ));
                assert_eq!(immediate, before_machine);
                assert_eq!(resumed, immediate, "{} step{index}", row["name"]);
                assert_eq!(resumed_host.signed, before_signed);
                assert_eq!(resumed_host.signed, immediate_host.signed);
                assert_eq!(
                    normalize(&state_json(&resumed, &owned, block_time)),
                    normalize(&step["after_state"])
                );
                for host in [&immediate_host.inner, &resumed_host.inner] {
                    assert!(host.published.is_empty());
                    assert_eq!(
                        list(host.published.iter().map(bin).collect()),
                        step["published"]
                    );
                    assert_eq!(
                        list(host.entropy_heights.iter().map(num).collect()),
                        step["entropy_heights"]
                    );
                    assert_eq!(
                        list(
                            host.parent_events
                                .iter()
                                .map(|(epoch, block)| tuple(vec![num(epoch), block_json(block)]))
                                .collect()
                        ),
                        step["parent_events"]
                    );
                }
                native_errors += 1;
                continue;
            }
            let before_signed = resumed_host.signed;
            let transition = immediate
                .step(
                    event(&step["input"]),
                    &mut immediate_host,
                    &order,
                    Limits::default(),
                )
                .unwrap();
            let mut frame = Frame::begin(
                resumed,
                event(&step["input"]),
                &mut resumed_host,
                &order,
                Limits::default(),
            )
            .unwrap();
            assert_eq!(
                resumed_host.signed - before_signed,
                frame.pending_publications(),
                "whole first batch signed before publication"
            );
            let mut count = 0;
            loop {
                let retained = frame.retained_bytes(|_| Ok(0)).unwrap();
                let Some(publication) = frame.take_publication().unwrap() else {
                    break;
                };
                let view = publication.signed.transaction().view();
                let weight = publication.signed.signatures().len() * 64
                    + view.leaf().wire_size()
                    + view
                        .layers()
                        .iter()
                        .map(|layer| layer.wire_size())
                        .sum::<usize>();
                assert_eq!(
                    retained - frame.retained_bytes(|_| Ok(0)).unwrap(),
                    weight,
                    "one transferred signed payload, unchanged batch backing allocation"
                );
                count += 1;
                total_publications += 1;
                assert!(count <= 8 && total_publications <= 8);
                assert!(matches!(
                    frame.take_publication(),
                    Err(ReceiptError::AlreadyWaiting)
                ));
                let ordinal = publication.ordinal;
                let accepted = resumed_host.publish(publication.signed).unwrap();
                frame
                    .resume(ordinal, accepted, &mut resumed_host, &order)
                    .unwrap()
                    .unwrap();
                assert_eq!(frame.completed_publications(), count);
                assert_eq!(
                    frame
                        .resume(ordinal, accepted, &mut resumed_host, &order)
                        .unwrap(),
                    Err(ReceiptError::NotWaiting)
                );
            }
            let (machine, resumed_transition) = match frame.finish() {
                Ok(value) => value,
                Err(_) => panic!("ordinary completed callback"),
            };
            resumed = machine;
            assert_eq!(resumed, immediate, "{} step{index}", row["name"]);
            assert_eq!(
                normalize(&transition_json(resumed_transition)),
                normalize(&transition_json(transition))
            );
            assert_eq!(
                normalize(&state_json(&resumed, &owned, block_time)),
                normalize(&step["after_state"])
            );
            assert_eq!(resumed_host.signed, immediate_host.signed);
            assert_eq!(resumed_host.inner.published, immediate_host.inner.published);
            assert_eq!(
                resumed_host.inner.entropy_heights,
                immediate_host.inner.entropy_heights
            );
            assert_eq!(
                resumed_host.inner.parent_events,
                immediate_host.inner.parent_events
            );
        }
    }
    assert_eq!(native_errors, 2);
}
