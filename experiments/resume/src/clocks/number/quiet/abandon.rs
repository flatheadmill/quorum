//! Does a spent name say whether the customer got a number?
use super::*;

fn stop(who: &str) -> V {
    json!({"customer":who,"order":1,"request":"abandon"})
}

// The original requests go to Two. Neither customer resubmits the
// order. Only the instructions to abandon it are repeated.
fn film(first: &str, second: &str) -> Result<(Tape, usize)> {
    let mut h = scenarios::header("P.cold.0000")?;
    h.scenario = "abandon".into();
    let mut s = Simulator::timed(h, Box::new(io::sink()), scenarios::timed_factory)?;
    let [zero, one, two] = [0, 1, 2].map(NodeId);
    s.spawn_all()?;
    assert!(s.run(40)?);
    for peer in [zero, one] {
        s.partition(peer, two, 100)?;
        s.partition(two, peer, 100)?;
    }
    assert!(s.run(60)?);
    for who in ["Ada", "Cy"] {
        s.client_message(two, order(false, who))?;
    }
    assert!(s.run(90)?);
    s.client_message(zero, propose(stop(first)))?;
    assert!(s.run(130)?);
    for peer in [zero, one] {
        assert_eq!(s.chosen()[&peer][&Slot(0)], stop(first));
    }
    assert!(s.run(160)?);
    s.client_message(two, propose(stop(second)))?;
    assert!(s.run(180)?);
    let cut = s.rows().len();
    for node in [zero, one, two] {
        let book = &s.chosen()[&node];
        assert_eq!(book.len(), 4);
        assert_eq!(book[&Slot(0)], stop(first));
        assert_eq!(book[&Slot(1)], ask("Ada", 1));
        assert_eq!(book[&Slot(2)], ask("Cy", 1));
        assert_eq!(book[&Slot(3)], stop(second));
    }

    for who in ["Ada", "Cy"] {
        s.client_message(two, propose(stop(who)))?;
    }
    assert!(s.run(200)?);
    s.client_message(two, order(false, "Bob"))?;
    assert!(s.run(240)?);
    Ok((close_film(s)?, cut))
}

// First command for a name wins. Repeating abandon asks which won.
// This is a reader of the book, not a reply sent by the simulator.
#[derive(Debug, PartialEq, Clone, Copy)]
enum Fate {
    Prevented,
    Issued(usize),
}
use Fate::*;

#[test]
fn abandon_twice() -> Result<()> {
    let dir = env::var_os("ABANDON_OUT").map(std::path::PathBuf::from);
    if let Some(d) = &dir {
        fs::create_dir(d).unwrap();
    }
    let mut suffix = None;
    let mut summary = None;
    for (early, late) in [("Ada", "Cy"), ("Cy", "Ada")] {
        let (t, cut) = film(early, late)?;
        write(
            dir.as_deref(),
            &format!("{early}-first.jsonl"),
            &tape::encode(&t.rows),
        );
        let rest = tape::encode(&t.rows[cut..]);
        assert!(suffix.get_or_insert_with(|| rest.clone()) == &rest);
        for n in 0..3 {
            let log = after_bob::counter(&t, n);
            assert_eq!(log.len(), 7);
            assert_eq!(log[&Slot(4)], stop("Ada"));
            assert_eq!(log[&Slot(5)], stop("Cy"));
            assert_eq!(log[&Slot(6)], ask("Bob", 1));
            let mut issued = 0;
            let mut fates = BTreeMap::new();
            let mut answers = vec![];
            for (i, cmd) in log.values().enumerate() {
                if i == 4 {
                    let spent: Vec<_> = fates.keys().cloned().collect();
                    let compact = (i, issued, spent);
                    assert_eq!(summary.get_or_insert_with(|| compact.clone()), &compact);
                }
                let o: Order = serde_json::from_value(cmd.clone()).unwrap();
                let key = (o.customer, o.order);
                match o.request.as_str() {
                    "abandon" => answers.push(*fates.entry(key).or_insert(Prevented)),
                    "take a number" => {
                        fates.entry(key).or_insert_with(|| {
                            issued += 1;
                            Issued(issued)
                        });
                    }
                    _ => panic!("unexpected command"),
                }
            }
            assert_eq!(answers[..2], [Prevented, Issued(1)]);
            assert_eq!(fates[&("Bob".to_string(), 1)], Issued(2));
            assert_eq!(
                answers[2..],
                if early == "Ada" {
                    [Prevented, Issued(1)]
                } else {
                    [Issued(1), Prevented]
                }
            );
            if n == 0 {
                println!("stop {early} first: {answers:?}");
            }
        }
    }
    Ok(())
}
