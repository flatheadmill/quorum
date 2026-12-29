//! Only concrete construction, receive and answer arguments cross this boundary.
//! No scenario, line number, timestamp of a save, or length of an offstage pause.
use crate::glass::MultiPaxosNode;
use quorum::{Context, Desire, Input, Node, NodeId, projection::Tape, scenarios, tape::NodeSpec};
use serde::Serialize;
use serde_json::{Value as V, json};

#[derive(Serialize)]
pub struct Life {
    spec: NodeSpec,
    pub saves: Vec<V>,
    pub inputs: Vec<Input>,
    pub answers: Vec<Vec<Desire>>,
    // State 0 is at birth, then one portrait after each complete receive,
    // BEFORE the bench begins to drain any of that answer.
    pub states: Vec<V>,
}

fn letter(i: &Input) -> V {
    match i {
        Input::Tick { .. } => json!(["tick"]),
        Input::Client { payload, .. } => json!(["client", payload]),
        Input::Message { envelope: e, .. } => json!(["message", e.from, e.payload]),
    }
}

pub fn promises(inputs: &[Input], ballot: [i32; 2]) -> Vec<(usize, i32, &V)> {
    inputs
        .iter()
        .enumerate()
        .filter_map(|(j, input)| {
            if let Input::Message { envelope: e, .. } = input
                && e.payload["type"] == "promise"
                && e.payload["ballot"] == json!(ballot)
            {
                Some((j, e.from.0, &e.payload["accepted"]))
            } else {
                None
            }
        })
        .collect()
}

impl Life {
    pub fn read(t: &Tape, who: i32, inc: u64, honest: bool) -> Self {
        let me = NodeId(who);
        let spec = t
            .projection
            .header
            .as_ref()
            .unwrap()
            .nodes
            .iter()
            .find(|s| s.node == me)
            .unwrap()
            .clone();
        let birth = t
            .rows
            .iter()
            .find(|r| {
                matches!(r.what.as_str(), "spawn" | "recover")
                    && r.fields["node"] == who
                    && r.fields["incarnation"] == inc
            })
            .unwrap();
        let count = if inc == 0 {
            0
        } else {
            birth.get("save_count").unwrap()
        };
        let saves = t.projection.persistent[&me][..count].to_vec();
        if inc != 0 {
            assert_eq!(
                birth.fields["save_prefix_sha256"],
                quorum::tape::save_prefix_hash(&saves)
            );
        }
        let mut life = Self {
            spec,
            saves,
            inputs: vec![],
            answers: vec![],
            states: vec![],
        };
        let mut n = MultiPaxosNode::restore(
            me,
            serde_json::from_value(life.spec.config.clone()).unwrap(),
            &life.saves,
        )
        .unwrap();
        if honest {
            life.states.push(n.portrait());
        }
        for (id, a) in &t.projection.answers {
            if a.node != me || a.incarnation.0 != inc {
                continue;
            }
            let input = t.projection.inputs[id].clone();
            assert!(a.closed);
            let ds = a.desires.iter().map(|(_, d)| d.clone()).collect::<Vec<_>>();
            if honest {
                let mut real = vec![];
                n.receive(&mut Context::new(me, &mut real), &input);
                assert_eq!(real, ds, "portrait replay at {id:?}");
                life.states.push(n.portrait());
            }
            life.inputs.push(input);
            life.answers.push(ds);
        }
        life
    }

    pub fn letters(&self) -> V {
        json!([
            self.spec,
            self.saves,
            self.inputs.iter().map(letter).collect::<Vec<_>>()
        ])
    }

    // The wager is about a stop a participant can recognize. No answer to
    // the second Promise or later delivery enters the player's transcript.
    pub fn freeze(&self) -> (usize, V) {
        let replies = promises(&self.inputs, [3, 0]);
        let j = replies[1].0;
        assert_ne!(replies[0].1, replies[1].1);
        (
            j,
            json!({"stop":"second distinct Promise [3,0], before answering",
           "node":self.spec,"saves":self.saves,"inputs":self.inputs[..=j],"answers":self.answers[..j]}),
        )
    }

    // A fresh fork for each question; never splice a fabricated dispatch
    // into a captured tape. Use the production factory, not the portrait.
    pub fn answer_after(&self, turns: usize, question: &Input) -> Vec<Desire> {
        let mut node = scenarios::factory(&self.spec, &self.saves).unwrap();
        let mut output = vec![];
        for (j, i) in self.inputs[..turns].iter().enumerate() {
            output.clear();
            node.receive(&mut Context::new(self.spec.node, &mut output), i);
            assert_eq!(output, self.answers[j]);
        }
        output.clear();
        node.receive(&mut Context::new(self.spec.node, &mut output), question);
        output
    }
}
