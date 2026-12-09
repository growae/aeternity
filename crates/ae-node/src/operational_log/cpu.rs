use super::{Handle, Level, Sink, lock};
use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::CpuSourceFactory};
use std::sync::Arc;

impl Handle {
    pub(crate) fn cpu_factory(&self, factory: CpuSourceFactory) -> CpuSourceFactory {
        let log = self.clone();
        Arc::new(move || {
            // Preserve factory failure and invocation count. Allocation happens
            // only when the actual sampler owner constructs its source.
            let source = factory()?;
            let owner = {
                let mut state = lock(&log.0.state);
                let owner = state.next_cpu_owner;
                state.next_cpu_owner = owner.and_then(|value| value.checked_add(1));
                owner
            };
            Ok(Box::new(Source {
                source,
                log: log.clone(),
                owner,
                initial: true,
            }) as Box<dyn cpu::Source>)
        })
    }
}
struct Source {
    source: Box<dyn cpu::Source>,
    log: Handle,
    owner: Option<u64>,
    initial: bool,
}
impl cpu::Source for Source {
    fn unavailable_reason(&self) -> Option<cpu::unavailable::Reason> {
        self.source.unavailable_reason()
    }
    fn read(&mut self) -> Result<cpu::Reading, cpu::ReadError> {
        let initial = std::mem::replace(&mut self.initial, false);
        let result = self.source.read();
        if matches!(&result, Ok(cpu::Reading::NonList))
            && let Some(reason) = self.source.unavailable_reason()
        {
            let reason = match reason {
                cpu::unavailable::Reason::NotStarted => "not_started",
                cpu::unavailable::Reason::Disabled => "disabled",
            };
            let owner = self
                .owner
                .map_or_else(|| "unassigned".to_owned(), |v| v.to_string());
            let phase = if initial { "initialization" } else { "sample" };
            // Fixed bounded Rust fields, not native PID/Lager formatting. The
            // original logger owns accepted bytes. Refusal never changes the
            // reading, history, admission queue or callback result; no retry.
            let _ = self.log.record(Sink::General, Level::Warning, &format!(
                "CPU service unavailable: service=cpu_sup caller=tx_pool_cpu owner={owner} phase={phase} reason={reason}"
            ));
        }
        result
    }
}
