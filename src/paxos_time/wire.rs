pub(crate) use crate::multi_paxos::Ballot;
use crate::{NodeId, Slot};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub case: String,
    // The diagnostic timer dialect is explicit in the header. Leave
    // every pre-existing configuration byte-identical.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub immediate: bool,
    pub proposers: Vec<NodeId>,
    pub acceptors: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub initial_round: u64,
    pub from_slot: Slot,
}

// Missing is not the JSON value null.
fn required<'de, D: Deserializer<'de>>(d: D) -> Result<Value, D::Error> {
    Value::deserialize(d)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Report {
    pub slot: Slot,
    pub ballot: Ballot,
    #[serde(deserialize_with = "required")]
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Message {
    Propose {
        #[serde(deserialize_with = "required")]
        value: Value,
    },
    Announce {
        ballot: Ballot,
    },
    Heartbeat {
        ballot: Ballot,
    },
    Prepare {
        ballot: Ballot,
        from_slot: Slot,
    },
    Promise {
        ballot: Ballot,
        from_slot: Slot,
        accepted: Vec<Report>,
    },
    Accept {
        ballot: Ballot,
        slot: Slot,
        #[serde(deserialize_with = "required")]
        value: Value,
    },
    Accepted {
        ballot: Ballot,
        slot: Slot,
        #[serde(deserialize_with = "required")]
        value: Value,
    },
    Nack {
        rejected_ballot: Ballot,
        promised_ballot: Ballot,
    },
    Chosen {
        ballot: Ballot,
        slot: Slot,
        #[serde(deserialize_with = "required")]
        value: Value,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Record {
    CampaignReserved {
        ballot: Ballot,
    },
    Promised {
        ballot: Ballot,
        from_slot: Slot,
    },
    Accepted {
        ballot: Ballot,
        slot: Slot,
        #[serde(deserialize_with = "required")]
        value: Value,
    },
}

// The desk dialect adds a length to the heartbeat. It says where
// to ask, never what to publish. Only Chosen carries the answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Pull {
    Heartbeat { ballot: Ballot, prefix_len: u64 },
    Ask { ballot: Ballot, slot: Slot },
}
