use quorum::{
    release::{self, EffectId, Frame},
    tape::{self, Event},
};

// Read aloud. Stop each reader at a receipt until the corresponding
// Send attempt has been read. This includes letters to oneself.
// An open attempt counts. Seeing one is NOT proof of delivery.
pub fn read<const N: usize>(files: &[Vec<u8>; N]) -> [Vec<Event>; N] {
    let rows = files.each_ref().map(|bytes| {
        let report = release::check(bytes).unwrap();
        assert_eq!(report.uncertified_answers, 0);
        tape::decode(bytes).unwrap()
    });
    let mut next = [0; N];
    let mut sent = Vec::new();
    loop {
        let before = next;
        for (lane, page) in rows.iter().enumerate() {
            while let Some(row) = page.get(next[lane]) {
                if row.what == "dispatch" && row.why == "start" {
                    assert_eq!(row.fields["live"], true);
                }
                if row.what == "dispatch" && row.why == "client" {
                    assert_eq!(row.fields["to"], 3, "only Ada gets a prompt");
                }
                if row.what == "dispatch" && row.why == "message" {
                    let frame = Frame {
                        id: row.get("origin").unwrap(),
                        to: row.get("to").unwrap(),
                        message: row.value("message").unwrap(),
                    };
                    if !sent.contains(&frame) {
                        break;
                    }
                }
                if row.what == "attempt" && row.why == "send" {
                    sent.push(sent_frame(page, row));
                }
                next[lane] += 1;
            }
        }
        if before == next {
            break;
        }
    }
    assert_eq!(next, rows.each_ref().map(Vec::len), "no reader can advance");
    rows
}

pub fn sent_frame(page: &[Event], row: &Event) -> Frame {
    assert_eq!((row.what.as_str(), row.why.as_str()), ("attempt", "send"));
    Frame {
        id: EffectId {
            run: page[0].get("run").unwrap(),
            node: row.get("node").unwrap(),
            incarnation: row.get("incarnation").unwrap(),
            input_id: row.get("parent_input_id").unwrap(),
            index: row.get("index").unwrap(),
        },
        to: row.get("to").unwrap(),
        message: row.value("message").unwrap(),
    }
}
