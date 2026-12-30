//! Read docs/did-the-second-letter-get-out.md before looking at the answers.
#[path = "letters/post.rs"]
mod post;
#[path = "letters/road.rs"]
mod road;

use quorum::Result;
use std::{fs, path::PathBuf, time::SystemTime};

fn desk_files() -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("quorum-letters-{}-{stamp}", std::process::id()));
    fs::create_dir(&path).unwrap();
    path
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
