//! Inhabitant-side publication. The host never sees private duty names.
use crate::time::{Event, Input, LocalTime, Schedule};

#[derive(Default)]
pub(crate) struct Publication(Option<LocalTime>);
impl Publication {
    pub fn finish(
        &mut self,
        input: &Input,
        duties: impl IntoIterator<Item = LocalTime>,
    ) -> Option<Schedule> {
        if matches!(input.event, Event::Wake) {
            self.0 = None;
        }
        let deadline = duties.into_iter().min();
        if deadline.is_some_and(|d| d <= input.observed_at) {
            // A delivery may change some other duty before the frozen
            // message queue finishes. Preserve the still-due Wake.
            assert!(self.0.is_some_and(|old| old <= input.observed_at));
            return None;
        }
        if self.0 == deadline {
            return None;
        }
        self.0 = deadline;
        Some(Schedule { deadline })
    }
}

#[test]
fn publication_keeps_the_minimum_or_preserves_an_already_due_registration() {
    use crate::{InputId, NodeId};
    let possible = [
        None,
        Some(LocalTime(4)),
        Some(LocalTime(5)),
        Some(LocalTime(6)),
        Some(LocalTime(8)),
    ];
    for old in possible {
        for x in possible {
            for y in possible {
                let duties = [x, y];
                let next = duties.into_iter().flatten().min();
                let due = |d: LocalTime| d.0 <= 5;
                if next.is_some_and(due) && !old.is_some_and(due) {
                    continue;
                }
                let i = Input {
                    input_id: InputId(1),
                    to: NodeId(1),
                    observed_at: LocalTime(5),
                    event: Event::Client(serde_json::Value::Null),
                };
                let mut p = Publication(old);
                let schedule = p.finish(&i, duties.into_iter().flatten());
                if next.is_some_and(due) || next == old {
                    assert_eq!(schedule, None);
                    assert_eq!(p.0, old);
                } else {
                    assert_eq!(schedule, Some(Schedule { deadline: next }));
                    assert_eq!(p.0, next);
                }
                if p.0.is_some_and(due) {
                    let wake = Input {
                        event: Event::Wake,
                        ..i
                    };
                    let remaining = duties.into_iter().flatten().filter(|&d| !due(d)).min();
                    assert_eq!(
                        p.finish(&wake, remaining),
                        remaining.map(|d| Schedule { deadline: Some(d) })
                    );
                    assert_eq!(p.0, remaining);
                }
            }
        }
    }
}
