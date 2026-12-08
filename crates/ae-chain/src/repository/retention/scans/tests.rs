use super::*;

// Independent old eleven-field encoding: adding v2 must not migrate v1 bytes.
fn legacy(state: &State) -> Vec<u8> {
    list(vec![
        number(1),
        number(state.epoch),
        number(state.height),
        list(state.floors.iter().map(|n| number(*n)).collect()),
        number(match state.phase {
            Phase::Idle => 0,
            Phase::Roots => 1,
            Phase::Sweep => 2,
            Phase::Complete => 3,
            Phase::Cancelled => 4,
        }),
        binary(&state.cursor),
        number(state.records),
        number(state.nodes),
        number(state.removed),
        number(state.bytes),
        number(state.pending),
    ])
    .encode()
}
#[test]
fn v1_records_remain_exact_and_v2_is_canonical_bounded_and_explicit() {
    for phase in [
        Phase::Idle,
        Phase::Roots,
        Phase::Sweep,
        Phase::Complete,
        Phase::Cancelled,
    ] {
        let state = if phase == Phase::Idle {
            State::default()
        } else {
            State {
                epoch: 7,
                height: 100,
                floors: [100; 8],
                phase,
                records: 3,
                nodes: 5,
                removed: 2,
                bytes: 19,
                ..Default::default()
            }
        };
        assert_eq!(state.encode(), legacy(&state));
        assert_eq!(State::decode(&legacy(&state)).unwrap(), state);
        assert!(State::decode(&legacy(&state)).unwrap().scans.is_none());
    }
    let mut state = State::default().start(100, Selection::default()).unwrap();
    state.scans = Some(Scans::new(Selection::default()));
    let scans = state.scans.as_mut().unwrap();
    scans.rows = 8;
    scans.pending = 8;
    scans.bytes = 8 * 76;
    scans.discovery = Some(key(
        HEIGHTS,
        [100u64.to_be_bytes().as_slice(), &[1; 32]].concat(),
    ));
    let encoded = state.encode();
    assert!(encoded.len() <= 512);
    assert_eq!(State::decode(&encoded).unwrap(), state);
    assert_ne!(encoded, legacy(&state));
    for alter in [0, 1, 2, 3, 4] {
        let mut bad = state.clone();
        let scans = bad.scans.as_mut().unwrap();
        match alter {
            0 => scans.pending = scans.rows + 1,
            1 => scans.completed_wave = scans.wave,
            2 => scans.bytes = scans.rows * 160 + 1,
            3 => scans.discovery = Some(vec![HEIGHTS; 40]),
            4 => {
                scans.retiring = Some(Retiring {
                    epoch: bad.epoch,
                    height: bad.height,
                    selection: Selection::default(),
                    rows: 1,
                    bytes: 76,
                })
            }
            _ => unreachable!(),
        }
        assert!(State::decode(&bad.encode()).is_err());
    }
    let mut version = items(&decode(&encoded).unwrap()).unwrap().to_vec();
    version[0] = number(3);
    assert!(State::decode(&list(version).encode()).is_err());
    assert!(State::decode(&vec![0; 513]).is_err());
}
#[test]
fn logical_and_retiring_work_gate_switch_without_changing_physical_active() {
    let mut state = State::default().start(50, Selection::default()).unwrap();
    state.phase = Phase::Complete;
    let mut scans = Scans::new(Selection::default());
    scans.rows = 1;
    scans.bytes = 76;
    scans.pending = 1;
    state.scans = Some(scans);
    assert!(!state.active());
    assert!(state.has_work());
    assert!(matches!(
        state.start(100, Selection::default()),
        Err(Error::GcActive)
    ));
    assert!(
        !Config {
            enabled: true,
            history: 50,
            ..Default::default()
        }
        .eligible(100, true, true, &state)
        .unwrap()
    );
    state.scans.as_mut().unwrap().pending = 0;
    state.scans.as_mut().unwrap().complete_wave();
    assert!(!state.has_work());
    let mut next = state.start(100, Selection::default()).unwrap();
    let mut scans = Scans::new(Selection::default());
    scans.retiring = Some(Retiring {
        epoch: state.epoch,
        height: state.height,
        selection: Selection::default(),
        rows: 1,
        bytes: 76,
    });
    scans.complete_wave();
    next.scans = Some(scans);
    next.phase = Phase::Complete;
    assert!(next.has_work());
    assert!(!next.active());
    assert_eq!(State::decode(&next.encode()).unwrap(), next);
    next.scans.as_mut().unwrap().retiring = None;
    next.scans.as_mut().unwrap().rows = 1;
    next.scans.as_mut().unwrap().bytes = 76;
    next.phase = Phase::Cancelled;
    assert!(next.has_work());
    next.scans.as_mut().unwrap().rows = 0;
    next.scans.as_mut().unwrap().bytes = 0;
    assert!(!next.has_work());
}
