mod common;

use common::TestEnv;
use std::path::{Path, PathBuf};
use std::time::Duration;
use walrus_rust::{FsyncSchedule, ReadConsistency, Walrus};

// Two of these don't fit in a 10MB block, so every entry gets its own block
// and 100 of them fill a segment.
const ENTRY_SIZE: usize = 5 * 1024 * 1024 + 1;

fn open(key: &str) -> Walrus {
    Walrus::with_consistency_and_schedule_for_key(
        key,
        ReadConsistency::StrictlyAtOnce,
        FsyncSchedule::Milliseconds(1),
    )
    .unwrap()
}

fn append(wal: &Walrus, entries: std::ops::Range<u32>) {
    let mut data = vec![7u8; ENTRY_SIZE];
    for i in entries {
        data[..4].copy_from_slice(&i.to_le_bytes());
        wal.append_for_topic("t", &data).unwrap();
    }
}

fn read(wal: &Walrus, max: usize) -> Vec<u32> {
    (0..max)
        .map_while(|_| wal.read_next("t", true).unwrap())
        .map(|e| u32::from_le_bytes(e.data[..4].try_into().unwrap()))
        .collect()
}

fn first_segment(key: &str) -> PathBuf {
    let dir = Path::new(&std::env::var("WALRUS_DATA_DIR").unwrap()).join(key);
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .parse::<u64>()
                .is_ok()
        })
        .min()
        .unwrap()
}

// Reclaim runs once every 1000 ticks of the background worker
fn wait_until_deleted(path: &Path) {
    for _ in 0..60 {
        if !path.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    panic!("{} was not reclaimed", path.display());
}

#[test]
fn read_position_survives_reclaim_and_restart() {
    let env = TestEnv::new();
    let key = env.unique_key("restart");

    let wal = open(&key);
    append(&wal, 0..110);
    let segment = first_segment(&key);
    assert_eq!(read(&wal, 105), (0..105).collect::<Vec<_>>());
    wait_until_deleted(&segment);
    drop(wal);

    let wal = open(&key);
    assert_eq!(wal.get_topic_entry_count("t"), 5);
    assert_eq!(read(&wal, 100), (105..110).collect::<Vec<_>>());
}

#[test]
fn reading_one_wal_does_not_reclaim_another() {
    let env = TestEnv::new();
    let (unread_key, read_key) = (env.unique_key("unread"), env.unique_key("read"));
    let (unread, consumed) = (open(&unread_key), open(&read_key));
    append(&unread, 0..101);
    append(&consumed, 0..101);
    let (unread_segment, read_segment) = (first_segment(&unread_key), first_segment(&read_key));

    assert_eq!(read(&consumed, 200).len(), 101);
    wait_until_deleted(&read_segment);
    assert!(unread_segment.exists(), "unread segment was deleted");
}
