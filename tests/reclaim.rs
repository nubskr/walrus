mod common;

use common::TestEnv;
use std::time::Duration;
use walrus_rust::{FsyncSchedule, ReadConsistency, Walrus};

// Two of these don't fit in a 10MB block, so every entry gets its own block
// and 100 of them fill a segment.
#[cfg(target_os = "linux")]
const ENTRY_SIZE: usize = 5 * 1024 * 1024 + 1;

#[cfg(target_os = "linux")]
#[test]
fn reclaimed_segment_is_closed() {
    let _env = TestEnv::new();
    let wal = Walrus::with_consistency_and_schedule(
        ReadConsistency::StrictlyAtOnce,
        FsyncSchedule::Milliseconds(1),
    )
    .unwrap();

    let entry = vec![7u8; ENTRY_SIZE];
    for _ in 0..101 {
        wal.append_for_topic("t", &entry).unwrap();
    }
    while wal.read_next("t", true).unwrap().is_some() {}

    let dir = std::env::var("WALRUS_DATA_DIR").unwrap();
    let segments = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
            .map(|target| target.to_string_lossy().into_owned())
            .filter(|target| target.starts_with(&dir))
            .collect::<std::collections::HashSet<_>>()
    };
    assert_eq!(segments().len(), 2);

    // Reclaim runs once every 1000 ticks of the background worker
    for _ in 0..60 {
        std::thread::sleep(Duration::from_millis(500));
        if segments().len() == 1 {
            break;
        }
    }
    let open = segments();
    assert_eq!(open.len(), 1, "still open: {open:?}");
    assert!(!open.iter().any(|s| s.ends_with("(deleted)")), "{open:?}");

    // The active segment keeps working
    wal.append_for_topic("t", b"after").unwrap();
    assert_eq!(wal.read_next("t", true).unwrap().unwrap().data, b"after");
}
