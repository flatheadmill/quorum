// A private view for the experiment, never linked into the product. The
// controls run on the ordinary library, not on this second compilation.
use std::{env, fs, path::PathBuf};

fn main() {
    let path = "../../src/multi_paxos.rs";
    println!("cargo:rerun-if-changed={path}");
    println!("cargo:rerun-if-changed=src/portrait.rs");
    let source = fs::read_to_string(path).unwrap();
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("glass.rs");
    fs::write(
        out,
        format!(
            r#"
// Keep the entire source, including its test module, ahead of our accessor.
#[allow(dead_code,clippy::items_after_test_module)]
mod glass {{
{source}
include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/portrait.rs"));
}}
"#
        ),
    )
    .unwrap();
}
