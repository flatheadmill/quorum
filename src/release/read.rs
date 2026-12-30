//! Two different checks. The first reads a drain without consulting the
//! inhabitant. The second compares answers without executing any effects.
use super::*;

#[derive(Debug, Default)]
pub struct Report {
    /// Closed answers, even those whose effects never started.
    pub completed_answers: usize,
    /// Dispatches without a close. Replay does not invoke them.
    pub uncertified_answers: usize,
    pub high_water: Option<InputId>,
    pub incarnation: Option<Incarnation>,
    /// In file order. A complete Save attempt survives without its result.
    pub saves: Vec<Value>,
    /// No recorded result. A later Start can't settle these.
    pub open_attempts: Vec<EffectId>,
}

pub fn check(bytes: &[u8]) -> Result<Report> {
    let rows = tape::decode(bytes)?;
    let report = drain(&rows)?;
    replay(&rows, &rows[0].get("spec")?)?;
    Ok(report)
}

fn expect(row: &Event, mut expected: Event) -> Result<()> {
    expected.seq = row.seq;
    if *row != expected {
        return Err(format!(
            "line {}: expected {} {} with matching fields",
            row.seq + 1,
            expected.what,
            expected.why
        ));
    }
    Ok(())
}

// Never infer a script from a missing label. Check this even for a
// dispatch with no close, which replay will not call.
fn message_origin(row: &Event, run: &str, input: &time::Input) -> Result<Option<EffectId>> {
    let time::Event::Message { from, .. } = &input.event else {
        return Ok(None);
    };
    match row.get::<String>("source")?.as_str() {
        "scripted" => Ok(None),
        "frame" => {
            let id: EffectId = row.get("origin")?;
            id.check_sender(run, *from)?;
            Ok(Some(id))
        }
        _ => Err(format!("line {}: unknown message source", row.seq + 1)),
    }
}

pub(super) fn drain(history: &[Event]) -> Result<Report> {
    let header = history.first().ok_or("missing endpoint header")?;
    let run: String = header.get("run")?;
    let spec: NodeSpec = header.get("spec")?;
    if run.is_empty() || header != &rows::header(&run, &spec) {
        return Err("unsupported endpoint header or implementation".into());
    }
    for (i, row) in history.iter().enumerate() {
        if row.seq != i as u64 {
            return Err(format!("line {}: out of sequence", i + 1));
        }
    }

    let mut report = Report::default();
    let mut at = None;
    let mut finished = false;
    for turn in history[1..].chunk_by(|_, next| next.what != "dispatch") {
        let input = turn[0].timed_input()?;
        let life = if input.event == time::Event::Start {
            at = None;
            rows::successor(report.incarnation)?
        } else {
            if !finished {
                return Err(format!("line {}: expected Start", turn[0].seq + 1));
            }
            report.incarnation.ok_or("missing Start")?
        };
        rows::validate_input(&input, spec.node, report.high_water, at)?;
        let origin = message_origin(&turn[0], &run, &input)?;
        expect(&turn[0], rows::dispatch(&input, life, origin.as_ref()))?;
        report.high_water = Some(input.input_id);
        report.incarnation = Some(life);
        at = Some(input.observed_at);
        finished = answer(&mut report, &run, &input, life, &turn[1..])?;
    }
    Ok(report)
}

// A complete prefix may end between any two rows, but only a new life
// may follow an interrupted answer. Never complete it from a later one.
fn answer(
    report: &mut Report,
    run: &str,
    input: &time::Input,
    life: Incarnation,
    tail: &[Event],
) -> Result<bool> {
    let mut count = 0;
    let mut timer = false;
    for row in tail.iter().take_while(|r| r.what == "desire") {
        if timer {
            return Err(format!("line {}: schedule must come last", row.seq + 1));
        }
        let effect = row.effect()?;
        expect(row, rows::want(input, life, count, row.seq, &effect))?;
        timer = matches!(effect, Effect::Schedule(_));
        count += 1;
    }
    let Some(close) = tail.get(count) else {
        report.uncertified_answers += 1;
        return Ok(false);
    };
    expect(close, rows::close(input, life, count))?;
    report.completed_answers += 1;

    let mut drain = tail[count + 1..].iter();
    for (index, want) in tail[..count - usize::from(timer)].iter().enumerate() {
        let Some(attempt) = drain.next() else {
            return Ok(false);
        };
        expect(attempt, rows::attempt(want))?;
        if attempt.why == "save" {
            report.saves.push(attempt.value("record")?);
        }
        let Some(result) = drain.next() else {
            report.open_attempts.push(EffectId {
                run: run.to_owned(),
                node: input.to,
                incarnation: life,
                input_id: input.input_id,
                index,
            });
            return Ok(false);
        };
        expect(result, rows::result(want))?;
    }
    if let Some(extra) = drain.next() {
        return Err(format!("line {}: extra effect", extra.seq + 1));
    }
    Ok(true)
}

pub(super) fn replay(history: &[Event], spec: &NodeSpec) -> Result<()> {
    let mut disk = Vec::new();
    let mut node = None;
    for turn in history[1..].chunk_by(|_, next| next.what != "dispatch") {
        let dispatch = &turn[0];
        // Don't invoke a possibly unfinished call. The drain reader
        // requires a fresh Start if there is another turn.
        let Some(close) = turn.iter().position(|r| r.what == "close") else {
            continue;
        };
        if dispatch.why == "start" {
            node = Some(Process::Timed(scenarios::timed_factory(spec, &disk)?));
        }
        let (effects, timer) = node.as_mut().ok_or("no live endpoint")?.answer(dispatch)?;
        let mut expected = effects
            .into_iter()
            .map(Effect::Protocol)
            .chain(timer.map(Effect::Schedule));
        for row in &turn[1..close] {
            let same = match (row.effect()?, expected.next()) {
                (Effect::Protocol(a), Some(Effect::Protocol(b))) => a == b,
                (Effect::Schedule(a), Some(Effect::Schedule(b))) => a == b,
                _ => false,
            };
            if !same {
                return Err(format!("line {}: answer differs on replay", row.seq + 1));
            }
        }
        if expected.next().is_some() {
            return Err(format!("line {}: short answer", turn[close].seq + 1));
        }
        for row in &turn[close + 1..] {
            if row.what == "attempt" && row.why == "save" {
                disk.push(row.value("record")?);
            }
        }
    }
    Ok(())
}
