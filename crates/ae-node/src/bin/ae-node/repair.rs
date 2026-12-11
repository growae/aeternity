use ae_node::application::{command::RepairArguments, repair::Phase};
use std::process::ExitCode;

pub(super) fn run(arguments: RepairArguments) -> ExitCode {
    let target = arguments.target.encoded();
    let execute = || {
        let cwd = std::env::current_dir().map_err(|e| (Phase::Preflight, e.to_string()))?;
        let executable = std::env::current_exe().map_err(|e| (Phase::Preflight, e.to_string()))?;
        let environment = std::env::vars_os().collect();
        let failure = |e: ae_node::application::repair::Failure| (e.phase(), e.detail().to_owned());
        let prepared = arguments
            .prepare(&cwd, &environment, &executable, Default::default())
            .map_err(failure)?;
        prepared.run().map_err(failure)
    };
    let (value, code) = match execute() {
        Ok(receipt) => (
            serde_json::json!({
                "event":"repair_complete", "target":target,
                "revision":receipt.status.revision, "generation":receipt.generation,
                "nodes":receipt.nodes, "bytes":receipt.bytes,
                "state_root":hex::encode(receipt.roots.state.hash().0),
                "roots":receipt.roots.array().map(|h| h.map(|h| hex::encode(h.0))),
            }),
            ExitCode::SUCCESS,
        ),
        Err((phase, detail)) => (
            serde_json::json!({
                "event":"repair_failed", "target":target, "phase":phase.as_str(), "detail":detail,
            }),
            ExitCode::FAILURE,
        ),
    };
    if let Err(error) = super::emit(value) {
        eprintln!(
            "Cannot report repair outcome: {error}; do not automatically retry the operation"
        );
        return ExitCode::FAILURE;
    }
    code
}
