//! Change only what the real timed Paxos inhabitant sees. Strict replay
//! still compares each full ordered answer to the original, unedited tape.
use quorum::{
    Context, InputId, Result,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
    time::{Input, LocalTime, Node, Schedule},
};
use std::{collections::BTreeMap, io};

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    OrderById,
    LeakSuccessorDeadline,
    ClearOnSilence,
}

struct Boundary {
    inner: Box<dyn Node>,
    offset: u64,
    rename: bool,
    fault: Fault,
    last_id: Option<InputId>,
}

const FIRST: u64 = 1 << 55;

impl Node for Boundary {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut local = input.clone();
        local.observed_at.0 = local.observed_at.0.checked_add(self.offset).unwrap();
        if self.rename {
            // Bijection, neither increasing nor decreasing. Paxos does not
            // echo tokens: never translate ballots, payloads or client JSON.
            local.input_id.0 = !input.input_id.0.reverse_bits();
        }
        if self.fault == Fault::OrderById
            && self
                .last_id
                .replace(local.input_id)
                .is_some_and(|old| old > local.input_id)
        {
            return None;
        }
        let mut answer = self.inner.receive(ctx, &local);
        if self.fault == Fault::ClearOnSilence && answer.is_none() {
            return Some(Schedule { deadline: None });
        }
        if self.fault == Fault::LeakSuccessorDeadline && self.offset < FIRST {
            return answer;
        }
        if let Some(Schedule {
            deadline: Some(LocalTime(d)),
        }) = &mut answer
        {
            *d = d.checked_sub(self.offset).unwrap();
        }
        answer
    }
}

fn compare(t: &Tape, shift: bool, rename: bool, fault: Fault) -> Result<replay::Report> {
    let mut lives = BTreeMap::new();
    replay::timed(t, Mode::Strict, |spec, records| {
        let inner = scenarios::timed_factory(spec, records)?;
        // Count successful constructions, not records. A recovered voter
        // or proposer can have an empty disk. Time can go backwards here.
        let life = lives.entry(spec.node).or_insert(0u64);
        let origin = if *life == 0 {
            FIRST
        } else {
            7 + 128 * (*life - 1)
        };
        let offset = if shift {
            origin + 19 * spec.node.0 as u64
        } else {
            0
        };
        *life += 1;
        Ok(Box::new(Boundary {
            inner,
            offset,
            rename,
            fault,
            last_id: None,
        }))
    })
}

fn capture(name: &str) -> Tape {
    let w = scenarios::capture(name, Box::new(io::sink())).unwrap();
    Tape::read(&tape::encode(w.rows())).unwrap()
}

#[test]
fn paxos_answers_do_not_depend_on_clock_origins_or_input_names() {
    for name in [
        "P.cold.0000",
        "P.failover.0000",
        "P.orphan.0000",
        "P.sparse.0000",
        "P.hidden-one.0000",
        "P.hidden-two.0000",
        "P.dead-campaigner.0002",
        "P.nack-first.0000",
        "P.churn.0008",
        "P.immediate.0008",
        "P.return.0000",
        "P.return.0001",
        "P.retry",
        "P.heal",
        "P.heal.learner",
        "P.exhaustion",
        // Sorting the queued x3, y, x3 by renamed id displaces y.
        "P.queue",
    ] {
        let t = capture(name);
        let expected = t.projection.timed_inputs.len();
        assert!(expected > 0);
        for (shift, rename) in [(false, false), (true, false), (false, true), (true, true)] {
            let report = compare(&t, shift, rename, Fault::None)
                .unwrap_or_else(|e| panic!("{name} shift={shift} rename={rename}: {e}"));
            assert_eq!(report.completed_answers, expected);
            assert_eq!(report.uncertified_answers, 0);
            assert_eq!(report.tail, "finalized");
        }
    }
}

#[test]
fn the_comparator_sees_id_order_clock_leaks_and_spurious_clears() {
    let retry = capture("P.retry");
    compare(&retry, true, false, Fault::OrderById).unwrap();
    let e = compare(&retry, true, true, Fault::OrderById).unwrap_err();
    assert!(e.contains("divergence at input 6, desire 0:"), "{e}");
    let e = compare(&retry, false, false, Fault::ClearOnSilence).unwrap_err();
    assert!(e.contains("divergence at input 1, schedule:"), "{e}");

    // 0's empty-disk replacement starts at 24. Its arm is 33, not 40.
    let t = capture("P.exhaustion");
    compare(&t, false, true, Fault::LeakSuccessorDeadline).unwrap();
    let e = compare(&t, true, true, Fault::LeakSuccessorDeadline).unwrap_err();
    assert!(e.contains("divergence at input 8, schedule:"), "{e}");
    assert!(
        e.contains("LocalTime(33)") && e.contains("LocalTime(40)"),
        "{e}"
    );
}
