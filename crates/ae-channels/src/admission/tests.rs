use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[tokio::test]
async fn closure_wakes_observers_and_retains_owned_registrations_until_release() {
    let admission = Admission::new(1, 2);
    let first = admission.admit_new().unwrap();
    let second = admission.admit_returning().unwrap();
    let mut observer = admission.subscribe();
    assert_eq!(admission.check(), Ok(()));
    assert!(!admission.joined());
    admission.close();
    observer.changed().await.unwrap();
    assert_eq!(admission.check(), Err(Error::Closed));
    assert!(matches!(admission.owner(), Err(Error::Closed)));
    assert_eq!(admission.admitted(), Ok(2));
    assert!(!admission.joined());
    admission.close();
    assert!(!observer.has_changed().unwrap());
    drop(first);
    observer.changed().await.unwrap();
    assert_eq!(admission.admitted(), Ok(1));
    assert!(!admission.joined());
    drop(second);
    observer.changed().await.unwrap();
    assert!(admission.joined());
    assert_eq!(admission.admitted(), Ok(0));
}

#[tokio::test]
async fn poisoned_admission_notifies_without_a_followup_read_and_stays_closed() {
    let admission = Admission::new(2, 2);
    let owner = admission.admit_returning().unwrap();
    let mut observer = admission.subscribe();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _guard = admission.0.lock().unwrap();
            panic!("admission operation interrupted");
        }))
        .is_err()
    );
    // The notification must already exist before any public method observes
    // the failed mutex, and its guard must already have been released.
    assert!(observer.has_changed().unwrap());
    observer.changed().await.unwrap();
    assert!(admission.0.state.is_poisoned());
    assert_eq!(admission.check(), Err(Error::Closed));
    assert_eq!(admission.admitted(), Err(Error::Closed));
    assert_eq!(admission.set_new_channel_limit(3), Err(Error::Closed));
    assert!(matches!(admission.admit_new(), Err(Error::Closed)));
    assert!(matches!(admission.admit_returning(), Err(Error::Closed)));
    assert!(!observer.has_changed().unwrap());
    admission.close();
    observer.changed().await.unwrap();
    assert!(!admission.joined());
    drop(owner);
    observer.changed().await.unwrap();
    assert!(admission.joined());
    assert_eq!(admission.check(), Err(Error::Closed));
    assert!(admission.0.state.is_poisoned());
}

#[test]
fn unwinding_a_temporary_owner_releases_it_without_poisoning_admission() {
    let admission = Admission::new(1, 1);
    let observer = admission.subscribe();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _owner = admission.admit_new().unwrap();
            panic!("temporary client failed outside the registry lock");
        }))
        .is_err()
    );
    assert_eq!(admission.check(), Ok(()));
    assert_eq!(admission.admitted(), Ok(0));
    assert!(!observer.has_changed().unwrap());
    assert!(!admission.0.state.is_poisoned());
    drop(admission.admit_new().unwrap());
}
