//! The host's projection and ids are canonical. Only the inhabitant boundary
//! changes, on both sides of the strict replay comparator.
use super::{cases, wire::Message};
use crate::{
    Context, Desire, InputId, Result,
    projection::Tape,
    replay::{self, Mode},
    scenarios, tape,
    time::{Event, Input, LocalTime, Node, Schedule},
};
use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};
use std::{cell::Cell, collections::BTreeMap, rc::Rc};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Names {
    Identity,
    Swap,
    Reverse,
    Shuffle,
}

struct Bijection {
    forward: Vec<usize>,
    inverse: Vec<usize>,
}

impl Bijection {
    fn new(t: &Tape, names: Names) -> Self {
        let size = (1 + t
            .projection
            .input_lines
            .keys()
            .map(|id| id.0 as usize)
            .max()
            .unwrap())
        .next_multiple_of(2);
        let mut forward = (0..size).collect::<Vec<_>>();
        match names {
            Names::Identity => (),
            Names::Swap => forward.chunks_exact_mut(2).for_each(|p| p.swap(0, 1)),
            Names::Reverse => forward.reverse(),
            Names::Shuffle => forward.shuffle(&mut StdRng::seed_from_u64(0x51a7_2026_1213)),
        }
        let mut inverse = vec![size; size];
        for (from, &to) in forward.iter().enumerate() {
            assert_eq!(inverse[to], size);
            inverse[to] = from;
        }
        assert!(inverse.iter().all(|&i| i < size));
        if names != Names::Identity {
            assert!(!forward.is_sorted());
        }
        Self { forward, inverse }
    }
}

fn change(id: &mut InputId, map: &[usize]) {
    *id = InputId(map[id.0 as usize] as u64);
}

fn tokens(value: &mut serde_json::Value, map: &[usize]) {
    let mut m: Message = serde_json::from_value(value.clone()).unwrap();
    match &mut m {
        Message::PreVote { round } | Message::PreVoteResponse { round, .. } => {
            change(&mut round.token, map)
        }
        _ => return,
    }
    *value = serde_json::to_value(m).unwrap();
}

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    TokenOrder,
    BorrowClock,
}

struct Boundary {
    inner: Box<dyn Node>,
    names: Rc<Bijection>,
    offset: u64,
    // Only the negative comparator test passes this across lives.
    last: Option<Rc<Cell<u64>>>,
    fault: Fault,
    poll: Option<InputId>,
}
impl Node for Boundary {
    fn receive(&mut self, ctx: &mut Context, input: &Input) -> Option<Schedule> {
        let mut local = input.clone();
        change(&mut local.input_id, &self.names.forward);
        local.observed_at.0 = local.observed_at.0.checked_add(self.offset).unwrap();
        if let Some(last) = &self.last
            && local.observed_at.0 < last.replace(local.observed_at.0)
        {
            return None;
        }
        if let Event::Message { payload, .. } = &mut local.event {
            tokens(payload, &self.names.forward);
            if self.fault == Fault::TokenOrder
                && let Some(open) = self.poll
                && let Ok(Message::PreVoteResponse { round, .. }) =
                    serde_json::from_value(payload.clone())
                && round.token.0 > open.0
            {
                // Deliberate fault: treat a numerically larger old token as current.
                payload["round"]["token"] = serde_json::json!(open);
            }
        }
        let mut effects = vec![];
        let mut schedule = self
            .inner
            .receive(&mut Context::new(local.to, &mut effects), &local);
        for effect in effects {
            match effect {
                Desire::Send { to, mut message } => {
                    if self.fault == Fault::TokenOrder
                        && let Ok(Message::PreVote { round }) =
                            serde_json::from_value(message.clone())
                    {
                        self.poll = Some(round.token);
                    }
                    tokens(&mut message, &self.names.inverse);
                    ctx.send(to, message);
                }
                Desire::Save { record } => ctx.save(record),
                Desire::Commit { slot, entry } => ctx.commit(slot, entry),
            }
        }
        if let Some(Schedule {
            deadline: Some(LocalTime(d)),
        }) = &mut schedule
        {
            *d = d.checked_sub(self.offset).unwrap();
        }
        schedule
    }
}
fn compare(t: &Tape, names: Names, shift: bool, fault: Fault) -> Result<replay::Report> {
    let names = Rc::new(Bijection::new(t, names));
    let mut lives = BTreeMap::new();
    let mut previous = BTreeMap::new();
    replay::timed(t, Mode::Strict, |spec, records| {
        let life = lives.entry(spec.node).or_insert(0u64);
        let offset = if !shift {
            0
        } else {
            let rank = spec.node.0 as u64;
            (if *life == 0 {
                1 << 58
            } else {
                7 + 13 * (*life - 1)
            }) + 19 * rank
        };
        *life += 1;
        let last = (fault == Fault::BorrowClock).then(|| {
            Rc::clone(
                previous
                    .entry(spec.node)
                    .or_insert_with(|| Rc::new(Cell::new(0))),
            )
        });
        Ok(Box::new(Boundary {
            inner: scenarios::timed_factory(spec, records)?,
            names: Rc::clone(&names),
            offset,
            last,
            fault,
            poll: None,
        }))
    })
}
fn canonical(name: &str) -> Tape {
    let sim = cases::capture(name, Box::new(std::io::sink())).unwrap();
    Tape::read(&tape::encode(sim.rows())).unwrap()
}
#[test]
fn renamed_and_shifted_answers_normalize_exactly() {
    for name in [
        "R.grants",
        "R.entries",
        "R.high-term.0000",
        "R.pair.0000",
        "R.stale.0016",
        "R.stale.0384",
        "R.noop-omitted-stale.0000",
        "R.idle.0000",
        "R.omit-heartbeat.0000",
        "R.old-reset.0050",
    ] {
        let t = canonical(name);
        let expected = replay::timed(&t, Mode::Strict, scenarios::timed_factory).unwrap();
        assert_eq!(expected.uncertified_answers, 0);
        for n in [Names::Identity, Names::Swap, Names::Reverse, Names::Shuffle] {
            for shift in [false, true] {
                let report = compare(&t, n, shift, Fault::None)
                    .unwrap_or_else(|e| panic!("{name}/{n:?}/{shift}: {e}"));
                assert_eq!(report.completed_answers, expected.completed_answers);
                assert_eq!(report.uncertified_answers, 0);
            }
        }
    }
}
#[test]
fn order_and_cross_life_clock_defects_are_observable() {
    let t = canonical("R.grants");
    compare(&t, Names::Swap, false, Fault::TokenOrder).unwrap();
    let failure = compare(&t, Names::Reverse, false, Fault::TokenOrder).unwrap_err();
    assert!(failure.contains("divergence at input 7,"), "{failure}");
    compare(&t, Names::Identity, false, Fault::BorrowClock).unwrap();
    assert!(compare(&t, Names::Identity, true, Fault::BorrowClock).is_err());
}
#[test]
fn arbitrary_client_json_is_not_an_echo() {
    let value = serde_json::json!({"type":"pre_vote","round":{"token":1,"candidate":1,"last":{"index":-1,"term":0},"prospective":2}});
    let mut wire = serde_json::json!({"type":"append_entries","term":1,"leader":0,"prev":{"index":-1,"term":0},
        "entries":[[1,["cmd",value]]],"leader_commit":-1});
    let original = wire.clone();
    tokens(&mut wire, &[1, 0]);
    assert_eq!(wire, original);
}
