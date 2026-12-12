use super::*;

pub(super) fn restart(
    node: &Node,
    control: &mut Control,
    snapshot: &Value,
    posted: &Value,
    generation: u64,
) -> Value {
    let child = observation(node, "parent-restart");
    let reply = control.command("restart", None);
    assert_eq!(&reply["snapshot"], snapshot);
    assert_eq!(&reply["posted"], posted);
    assert_eq!(reply["posts"], posted.as_array().unwrap().len());
    assert_eq!(observation(node, "parent-restart"), child);
    let report = &reply["recovery"];
    assert_eq!(report["generation"], generation);
    assert_eq!(report["database_was_stopped"], true);
    assert_eq!(report["old_owners_joined"], true);
    assert_eq!(report["old_tables_absent"], true);
    assert_eq!(report["before_state"], report["reopened_state"]);
    assert_eq!(
        report["reopened_state"]["observation"]["snapshot"],
        *snapshot
    );
    assert_eq!(report["reopened_state"]["observation"]["posted"], *posted);
    assert_eq!(report["tables"].as_array().unwrap().len(), 17);
    let old = report["old_owners"].as_array().unwrap();
    let new = report["new_owners"].as_array().unwrap();
    assert_eq!(old.len(), 5);
    assert_eq!(new.len(), old.len());
    for (old, new) in old.iter().zip(new) {
        assert_eq!(old["name"], new["name"]);
        assert_ne!(old["pid"], new["pid"]);
    }
    let restored = &report["reopened_state"];
    let (members, nonce, pending) = match generation {
        1 => (1, 2, true),
        2 => (0, 2, false),
        3 => (1, 3, true),
        _ => panic!("unexpected restart generation"),
    };
    assert_eq!(restored["next_nonce"], nonce);
    assert_eq!(restored["pool_wires"].as_array().unwrap().len(), members);
    let height = snapshot["lookup"]["body"]["block_height"].as_i64().unwrap();
    assert_eq!(height == -1, pending);
    assert_eq!(
        restored["transactions"].as_array().unwrap().len(),
        posted.as_array().unwrap().len()
    );
    report.clone()
}
