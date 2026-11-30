use super::*;
use ae_stratum::candidate::Candidate;

fn candidate(node: &Mixed, index: usize) -> Candidate {
    let Block::Key(mut header) = node.fixture.blocks[index].clone() else {
        panic!()
    };
    header.nonce = 0;
    header.seal = [0; 42];
    Candidate::new(header).unwrap()
}
fn registered(
    client: &producer::Client,
    candidate: &Candidate,
    revision: u64,
) -> producer::Registration {
    let ticket = client
        .register_stratum(candidate, revision)
        .unwrap()
        .unwrap();
    until(|| ticket.poll().is_some());
    ticket
}

#[tokio::test]
async fn stratum_identity_and_registration_require_both_active_and_next_cuckoo() {
    for index in 0..2 {
        let mut node = Mixed::new(index, 0).await;
        let client = node.client();
        let first = candidate(&node, 1);
        let identity = client.candidate_identity(first.parent()).unwrap();
        assert!(identity.stratum_eligible && identity.key.is_some());
        let original = registered(&client, &first, identity.revision);
        assert_eq!(original.poll(), Some(Ok(true)));
        for block in 1..node.fixture.switch as usize {
            node.import(block).await.unwrap();
        }
        node.caught_up();
        let paused = client.candidate_identity(client.status().top).unwrap();
        assert!(!paused.stratum_eligible && paused.key.is_none());
        assert!(paused.revision > identity.revision);
        assert_eq!(original.poll(), Some(Ok(true)));
        assert_eq!(
            registered(&client, &first, identity.revision).poll(),
            Some(Ok(false))
        );

        // Native startup selects the module at the stored current height.
        // At S-1 it is Cuckoo, although the next header must be on-demand.
        node.stop();
        node.start();
        let client = node.client();
        assert_eq!(client.status().active_consensus, Cuckoo);
        let paused = client.candidate_identity(client.status().top).unwrap();
        assert!(!paused.stratum_eligible && paused.key.is_none());
        let mut forged = first.header().clone();
        forged.common.previous_hash = client.status().top.0;
        forged.common.previous_key_hash = client.status().key.0;
        forged.common.height = node.fixture.switch;
        let forged = Candidate::new(forged).unwrap();
        assert_eq!(
            registered(&client, &forged, paused.revision).poll(),
            Some(Ok(false))
        );
        node.fixture
            .db
            .rollback(repo::rollback::Target::Height(0), Default::default())
            .unwrap();
        node.caught_up();
        let resumed = client.candidate_identity(first.parent()).unwrap();
        assert!(resumed.stratum_eligible && resumed.key.is_some());
        assert!(resumed.revision > paused.revision);
        assert_eq!(
            registered(&client, &first, resumed.revision).poll(),
            Some(Ok(true))
        );
        assert_eq!(
            registered(&client, &first, paused.revision).poll(),
            Some(Ok(false))
        );
        assert_eq!(original.poll(), Some(Ok(true)));
    }
}
