use super::Admission;

// Explicitly opt-in fault injection for runtime integration tests.
pub fn panic_while_locked(admission: &Admission) -> ! {
    let _guard = admission.0.lock().expect("healthy admission registry");
    panic!("injected admission registry panic");
}
