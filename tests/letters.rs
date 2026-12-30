//! Read docs/did-the-second-letter-get-out.md before looking at the answers.
#[path = "letters/post.rs"]
mod post;
#[path = "letters/road.rs"]
mod road;

use quorum::Result;
use std::{fs, io::ErrorKind, path::PathBuf};

fn desk_files() -> PathBuf {
    // Parallel tests can read the same clock value. Only a successful
    // create gives this test a directory it owns, even after PID reuse.
    for n in 0u64.. {
        let path = std::env::temp_dir().join(format!("quorum-letters-{}-{n}", std::process::id()));
        match fs::create_dir(&path) {
            Ok(()) => return path,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => panic!("creating {}: {e}", path.display()),
        }
    }
    unreachable!()
}

#[test]
fn read_aloud() -> Result<()> {
    for (protocol, expected) in [("raft", (4, 576)), ("paxos", (720, 720))] {
        let dir = desk_files();
        let pair = post::write(&dir, &format!("two-notebooks-{protocol}-ada-first"))?;
        println!("{protocol}");
        let result = post::read(&pair)?;
        assert_eq!(result.visible, expected);
        assert_eq!(result.without, None);
        fs::remove_dir_all(dir).unwrap();
    }
    Ok(())
}

#[test]
fn did_the_second_letter_get_out() -> Result<()> {
    let dir = desk_files();
    println!("Journals: {}", dir.display());
    road::play(&dir)?;
    if std::env::var_os("KEEP_LETTERS").is_none() {
        fs::remove_dir_all(dir).unwrap();
    }
    Ok(())
}

#[test]
fn two_heartbeats_or_one_twice() -> Result<()> {
    let dir = desk_files();
    road::heartbeats(&dir)?;
    fs::remove_dir_all(dir).unwrap();
    Ok(())
}
