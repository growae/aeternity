#![forbid(unsafe_code)]
#[global_allocator]
static HEAP: ae_worker_heap::Guard = ae_worker_heap::Guard::new();
fn main() -> std::process::ExitCode {
    if let Some(code) = ae_node::release::identity_command(ae_node::release::Binary::SchemaFetch) {
        return code;
    }
    if HEAP
        .arm(ae_worker_heap::Limit {
            bytes: 128 << 20,
            source: ae_worker_heap::Source::Service,
        })
        .is_err()
    {
        return std::process::ExitCode::from(97);
    }
    ae_node::configuration::custom::schema_fetch_worker()
}
