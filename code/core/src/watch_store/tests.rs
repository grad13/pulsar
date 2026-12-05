use super::*;
use crate::types::ServerSeq;
use tempfile::tempdir;

#[test]
fn owner_cas_and_notify_cursors() {
    let dir = tempdir().unwrap();
    let mut store = WatchStore::open(dir.path().join("watch.sqlite")).unwrap();
    let my_pid = std::process::id() as i64;
    let gen1 = store.acquire_owner("0.3.17", my_pid, "boot-1").unwrap().unwrap();
    assert_eq!(gen1, 1);

    // Different PID cannot steal while owner PID is alive
    assert_eq!(store.acquire_owner("0.3.17", my_pid + 999999, "boot-1").unwrap(), None);

    store.save_cursor("inst-1", "pulsar", ServerSeq(10)).unwrap();
    store.save_cursor("inst-1", "pulsar", ServerSeq(5)).unwrap();
    let map = store.load_cursors("inst-1", &["pulsar".into()]).unwrap();
    assert_eq!(map.get("pulsar"), Some(&ServerSeq(10)));

    store.release_owner(gen1, my_pid).unwrap();
    let owner = store.get_owner().unwrap().unwrap();
    assert_eq!(owner.state, "none");

    assert!(store.mark_wire_id_seen("w-1").unwrap());
    assert!(!store.mark_wire_id_seen("w-1").unwrap());
    assert!(store.mark_wire_id_seen("w-2").unwrap());

    store
        .set_endpoint_instance("https://fallback.example/t/tok", "inst-fb")
        .unwrap();
    assert_eq!(
        store
            .get_endpoint_instance("https://fallback.example/t/tok")
            .unwrap()
            .as_deref(),
        Some("inst-fb")
    );
    assert_eq!(owner.state, "none");
    assert!(!owner.alive);
}
