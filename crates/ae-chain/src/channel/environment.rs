// Shared configured historical VM environment for channel operations.
use crate::repository::{Read, execution::ContractView, point};
use ae_execution::{contracts, transactions};
use ae_trie::OverlayLimits;
use ae_types::work::Control;
use ae_vm_fate::maps::MapOrder;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub reads: point::Limits,
    pub overlays: OverlayLimits,
    pub history_headers: usize,
    pub vm_bytes: usize,
    pub vm_nodes: usize,
    pub vm_depth: usize,
    pub vm_steps: usize,
    pub aevm_words: usize,
}
impl Default for Limits {
    fn default() -> Self {
        let mut reads = point::Limits {
            read_bytes: 8 << 20,
            reads: 4096,
            node_bytes: 1 << 20,
            value_bytes: 1 << 20,
            ..Default::default()
        };
        reads.rlp.max_input_bytes = 1 << 20;
        reads.rlp.max_items = 8192;
        Self {
            reads,
            overlays: OverlayLimits {
                nodes: 4096,
                bytes: 1 << 20,
            },
            history_headers: 1024,
            vm_bytes: 4 << 20,
            vm_nodes: 32768,
            vm_depth: 64,
            vm_steps: 1_000_000,
            aevm_words: 65536,
        }
    }
}
pub(super) fn configured<S: Read, O: MapOrder, T>(
    base: &transactions::Config<'_, O>,
    current: &ContractView<S>,
    limits: &Limits,
    control: Option<&Control>,
    run: impl FnOnce(&transactions::Config<'_, O>) -> T,
) -> T {
    let original = base.fate.expect("Owned retains both configured VMs");
    let fate = contracts::fate::Config {
        control: Control::combine(original.control.as_ref(), control),
        context: original.context,
        order: original.order,
        overrides: original.overrides,
        environment: &current.environment,
        history: current.history.clone(),
        auth_tx: None,
        metering_floor: original.metering_floor,
        diagnostic_profile: original.diagnostic_profile,
    };
    let mut aevm = current.aevm.clone().expect("Owned retains AEVM");
    aevm.control = Control::combine(aevm.control.as_ref(), control);
    let mut fate_limits = base.fate_limits;
    fate_limits.max_bytes = fate_limits.max_bytes.min(limits.vm_bytes);
    fate_limits.max_nodes = fate_limits.max_nodes.min(limits.vm_nodes);
    fate_limits.max_depth = fate_limits.max_depth.min(limits.vm_depth);
    let mut aevm_limits = base.aevm_limits;
    aevm_limits.max_bytes = aevm_limits.max_bytes.min(limits.vm_bytes);
    aevm_limits.max_work = aevm_limits.max_work.min(limits.vm_steps);
    aevm_limits.max_depth = aevm_limits.max_depth.min(limits.vm_depth);
    aevm_limits.max_memory_words = aevm_limits.max_memory_words.min(limits.aevm_words);
    let config = transactions::Config {
        control,
        network: base.network,
        consensus: base.consensus,
        fate: Some(&fate),
        aevm: Some(&aevm),
        signature_limits: base.signature_limits,
        channel_limits: base.channel_limits,
        name_claim_bid_timeout: base.name_claim_bid_timeout,
        channel_state_atoms: base.channel_state_atoms,
        oracle_limits: base.oracle_limits,
        fate_limits,
        maximum_fate_steps: base.maximum_fate_steps.min(limits.vm_steps),
        aevm_limits,
    };
    run(&config)
}
