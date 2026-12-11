use super::super::recovery::{leave, returning};
use super::*;

#[tokio::test]
async fn cached_ga_recovery_records_new_owners_and_all_phases_through_node_shutdown() {
    for abi in [1, 3] {
        let mut world = recorded(abi, Limits::default()).await;
        let application = world
            .world
            .fixture
            .node
            .handle
            .information
            .channel_services
            .clone();
        let initial: BTreeSet<_> = [Role::Initiator, Role::Responder]
            .into_iter()
            .map(|role| world.owner(role).id().trace_id())
            .collect();
        let mut owners = initial.clone();
        for round in [2u64, 3] {
            let signed = world.begin().await;
            signature(&mut world.world.a, "channels.update", &signed).await;
            let committed = world.complete().await;
            let TransactionLeaf::Channel(tx) = committed.transaction().leaf() else {
                panic!()
            };
            assert_eq!(*tx.nonce(), round.into());
            let stable = world.state().await;
            leave(&mut world).await;
            world.world.b = returning(&world, true).await;
            world.world.b_token = token(&next(&mut world.world.b).await);
            world.world.a = returning(&world, false).await;
            world.world.a_token = token(&next(&mut world.world.a).await);
            let a = event(&mut world.world.a, "channels.update").await;
            let b = event(&mut world.world.b, "channels.update").await;
            assert_eq!(a["params"]["data"], b["params"]["data"]);
            assert_eq!(world.state().await, stable);
            for role in [Role::Initiator, Role::Responder] {
                assert!(owners.insert(world.owner(role).id().trace_id()));
            }
        }
        let signed = world.begin().await;
        signature(&mut world.world.a, "channels.update", &signed).await;
        world.complete().await;
        ping(&mut world.world.a).await;
        // Keep the recorder active while the node closes its HTTP frontends,
        // service owners, listener manager, jobs and socket cleanup.
        world.stop().await;
        assert!(application.joined());
        assert_eq!(application.recording().status()["completion"], "joined");
        let rows = export(application.recording(), &format!("restored-{abi}"));
        assert_eq!(rows[0]["stop"], "requested");
        let mut phases: BTreeMap<u64, (u64, Vec<&J>)> = BTreeMap::new();
        let mut attachments = BTreeSet::new();
        for record in &rows[1..rows.len() - 1] {
            let event = &record["event"];
            if event["component"] == "service" {
                let owner = event["fields"]["owner"].as_u64().unwrap();
                let source = record["source"].as_u64().unwrap();
                let entry = phases.entry(owner).or_insert((source, vec![]));
                assert_eq!(entry.0, source);
                entry.1.push(event);
            } else if event["component"] == "websocket" && event["name"] == "attached" {
                attachments.insert(event["fields"]["owner"].as_u64().unwrap());
            }
        }
        assert_eq!(owners.len(), 6);
        assert_eq!(phases.keys().copied().collect::<BTreeSet<_>>(), owners);
        assert_eq!(attachments, owners);
        assert_eq!(
            phases
                .values()
                .map(|(source, _)| *source)
                .collect::<BTreeSet<_>>()
                .len(),
            6
        );
        for (owner, (_, events)) in phases {
            let expected = if initial.contains(&owner) {
                vec!["funding", "updates", "finished"]
            } else {
                vec!["recovery", "reconnect", "updates", "finished"]
            };
            assert_eq!(
                events
                    .iter()
                    .map(|e| e["fields"]["to"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(events[0]["fields"]["from"].is_null());
            for pair in events.windows(2) {
                assert_eq!(pair[0]["fields"]["to"], pair[1]["fields"]["from"]);
            }
        }
        let final_event = &rows[rows.len() - 2]["event"];
        assert_eq!(final_event["component"], "application");
        assert_eq!(final_event["name"], "completion");
        assert_eq!(final_event["fields"]["result"], "joined");
    }
}
