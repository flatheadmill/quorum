// The original seven-test fixtures as literal JSONL. Order is part of
// the comparison; constructing these with json! would sort the witness.
use super::Pair;

pub(super) const SEND: Pair = Pair {
    reference: r#"{"seq":0,"when":0,"who":"bench","what":"header","why":"configuration","acceptors":[],"clock":"logical_tick","implementation":{"crate_name":"quorum","dirty":false,"revision":"a181ae71b12ded560a47cb5f880b9888e04a2e6a","source_sha256":"931be38d0f071cfa2ac22fd1aef6556855d6ff54b309c3a5153f621dabf7ffdc","version":"0.1.0"},"nodes":[{"node":0,"algorithm":"ping-pong","config":{"count":1}}],"scenario":"comparison-fixture","schema":1,"seed":42,"world":{"base_latency":1,"jitter":0,"tick_interval":1,"deadlock_threshold":10}}
{"seq":1,"when":0,"who":"bench","what":"spawn","why":"node","node":0}
{"seq":2,"when":1,"who":"bench","what":"advance","why":"tick"}
{"seq":3,"when":1,"who":"node:0","what":"dispatch","why":"tick","input_id":0,"to":0}
{"seq":4,"when":1,"who":"node:0","what":"desire","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}}}
{"seq":5,"when":1,"who":"node:0","what":"close","why":"receive","node":0,"input_id":0,"count":1}
{"seq":6,"when":1,"who":"bench","what":"attempt","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"message_id":0}
{"seq":7,"when":1,"who":"bench","what":"result","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"message_id":0,"outcome":"fulfilled","reason":null,"delay":1,"send_tick":1,"deliver_tick":2}
{"seq":8,"when":2,"who":"bench","what":"advance","why":"tick"}
{"seq":9,"when":2,"who":"bench","what":"arrive","why":"message","message_id":0,"parent_desire_id":0,"from":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"send_tick":1,"deliver_tick":2}
{"seq":10,"when":2,"who":"node:0","what":"dispatch","why":"message","input_id":1,"message_id":0,"parent_desire_id":0,"from":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"send_tick":1,"deliver_tick":2}
{"seq":11,"when":2,"who":"node:0","what":"close","why":"receive","node":0,"input_id":1,"count":0}
"#,
    candidate: r#"{"seq":0,"when":0,"who":"bench","what":"header","why":"configuration","acceptors":[],"clock":"logical_tick","implementation":{"crate_name":"quorum","dirty":true,"revision":"a181ae71b12ded560a47cb5f880b9888e04a2e6a","source_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff","version":"0.1.0"},"nodes":[{"node":0,"algorithm":"ping-pong","config":{"count":1}}],"scenario":"comparison-fixture","schema":2,"seed":42,"world":{"base_latency":1,"jitter":0,"tick_interval":1,"deadlock_threshold":10}}
{"seq":1,"when":0,"who":"bench","what":"spawn","why":"node","node":0,"incarnation":0,"input_id":null,"abandoned_desires":[]}
{"seq":2,"when":1,"who":"bench","what":"advance","why":"tick"}
{"seq":3,"when":1,"who":"node:0","what":"dispatch","why":"tick","input_id":0,"to":0,"incarnation":0}
{"seq":4,"when":1,"who":"node:0","what":"desire","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"incarnation":0}
{"seq":5,"when":1,"who":"node:0","what":"close","why":"receive","node":0,"input_id":0,"count":1,"incarnation":0}
{"seq":6,"when":1,"who":"bench","what":"attempt","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"message_id":0,"incarnation":0,"from_incarnation":0}
{"seq":7,"when":1,"who":"bench","what":"result","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"message_id":0,"outcome":"fulfilled","reason":null,"delay":1,"send_tick":1,"deliver_tick":2,"incarnation":0,"from_incarnation":0}
{"seq":8,"when":2,"who":"bench","what":"advance","why":"tick"}
{"seq":9,"when":2,"who":"bench","what":"arrive","why":"message","message_id":0,"parent_desire_id":0,"from":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"send_tick":1,"deliver_tick":2,"from_incarnation":0,"to_incarnation":0}
{"seq":10,"when":2,"who":"node:0","what":"dispatch","why":"message","input_id":1,"message_id":0,"parent_desire_id":0,"from":0,"to":0,"message":{"value":{"incarnation":9,"desire_id":17,"what":"user data","text":"λ"}},"send_tick":1,"deliver_tick":2,"incarnation":0,"from_incarnation":0,"to_incarnation":0}
{"seq":11,"when":2,"who":"node:0","what":"close","why":"receive","node":0,"input_id":1,"count":0,"incarnation":0}
"#,
};

pub(super) const PAXOS: Pair = Pair {
    reference: r#"{"seq":0,"when":0,"who":"bench","what":"header","why":"configuration","acceptors":[0],"clock":"logical_tick","implementation":{"crate_name":"quorum","dirty":false,"revision":"a181ae71b12ded560a47cb5f880b9888e04a2e6a","source_sha256":"931be38d0f071cfa2ac22fd1aef6556855d6ff54b309c3a5153f621dabf7ffdc","version":"0.1.0"},"nodes":[{"node":0,"algorithm":"multi-paxos","config":{"acceptors":[0],"learners":[0],"proposers":[0],"active_proposer":0,"from_slot":0,"initial_round":1,"initial_state":"empty"}}],"scenario":"comparison-fixture","schema":1,"seed":42,"world":{"base_latency":1,"jitter":0,"tick_interval":1,"deadlock_threshold":10}}
{"seq":1,"when":0,"who":"bench","what":"spawn","why":"node","node":0}
{"seq":2,"when":1,"who":"bench","what":"advance","why":"tick"}
{"seq":3,"when":1,"who":"node:0","what":"dispatch","why":"tick","input_id":0,"to":0}
{"seq":4,"when":1,"who":"node:0","what":"desire","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0}}
{"seq":5,"when":1,"who":"node:0","what":"close","why":"receive","node":0,"input_id":0,"count":1}
{"seq":6,"when":1,"who":"bench","what":"attempt","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"message_id":0}
{"seq":7,"when":1,"who":"bench","what":"result","why":"send","node":0,"parent_input_id":0,"desire_id":0,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"message_id":0,"outcome":"fulfilled","reason":null,"delay":1,"send_tick":1,"deliver_tick":2}
{"seq":8,"when":2,"who":"bench","what":"advance","why":"tick"}
{"seq":9,"when":2,"who":"bench","what":"arrive","why":"message","message_id":0,"parent_desire_id":0,"from":0,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"send_tick":1,"deliver_tick":2}
{"seq":10,"when":2,"who":"node:0","what":"dispatch","why":"message","input_id":1,"message_id":0,"parent_desire_id":0,"from":0,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"send_tick":1,"deliver_tick":2}
{"seq":11,"when":2,"who":"node:0","what":"close","why":"receive","node":0,"input_id":1,"count":0}
"#,
    candidate: r#"{"seq":0,"when":0,"who":"bench","what":"header","why":"configuration","acceptors":[0],"clock":"logical_tick","implementation":{"crate_name":"quorum","dirty":true,"revision":"a181ae71b12ded560a47cb5f880b9888e04a2e6a","source_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff","version":"0.1.0"},"nodes":[{"node":0,"algorithm":"multi-paxos","config":{"acceptors":[0],"learners":[0],"proposers":[0],"active_proposer":0,"from_slot":0,"initial_round":1,"initial_state":"empty","contract":"replacement-without-borrowed-memory/1"}}],"scenario":"comparison-fixture","schema":2,"seed":42,"world":{"base_latency":1,"jitter":0,"tick_interval":1,"deadlock_threshold":10}}
{"seq":1,"when":0,"who":"bench","what":"spawn","why":"node","node":0,"incarnation":0,"input_id":null,"abandoned_desires":[]}
{"seq":2,"when":1,"who":"bench","what":"advance","why":"tick"}
{"seq":3,"when":1,"who":"node:0","what":"dispatch","why":"tick","input_id":0,"to":0,"incarnation":0}
{"seq":4,"when":1,"who":"node:0","what":"desire","why":"save","node":0,"parent_input_id":0,"desire_id":0,"record":{"record":"campaign_reserved","ballot":[1,0]},"incarnation":0}
{"seq":5,"when":1,"who":"node:0","what":"desire","why":"send","node":0,"parent_input_id":0,"desire_id":1,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"incarnation":0}
{"seq":6,"when":1,"who":"node:0","what":"close","why":"receive","node":0,"input_id":0,"count":2,"incarnation":0}
{"seq":7,"when":1,"who":"bench","what":"attempt","why":"save","node":0,"parent_input_id":0,"desire_id":0,"record":{"record":"campaign_reserved","ballot":[1,0]},"incarnation":0}
{"seq":8,"when":1,"who":"bench","what":"result","why":"save","node":0,"parent_input_id":0,"desire_id":0,"record":{"record":"campaign_reserved","ballot":[1,0]},"outcome":"fulfilled","reason":null,"incarnation":0}
{"seq":9,"when":1,"who":"bench","what":"attempt","why":"send","node":0,"parent_input_id":0,"desire_id":1,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"message_id":0,"incarnation":0,"from_incarnation":0}
{"seq":10,"when":1,"who":"bench","what":"result","why":"send","node":0,"parent_input_id":0,"desire_id":1,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"message_id":0,"outcome":"fulfilled","reason":null,"delay":1,"send_tick":1,"deliver_tick":2,"incarnation":0,"from_incarnation":0}
{"seq":11,"when":2,"who":"bench","what":"advance","why":"tick"}
{"seq":12,"when":2,"who":"bench","what":"arrive","why":"message","message_id":0,"parent_desire_id":1,"from":0,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"send_tick":1,"deliver_tick":2,"from_incarnation":0,"to_incarnation":0}
{"seq":13,"when":2,"who":"node:0","what":"dispatch","why":"message","input_id":1,"message_id":0,"parent_desire_id":1,"from":0,"to":0,"message":{"type":"prepare","ballot":[1,0],"from_slot":0},"send_tick":1,"deliver_tick":2,"incarnation":0,"from_incarnation":0,"to_incarnation":0}
{"seq":14,"when":2,"who":"node:0","what":"close","why":"receive","node":0,"input_id":1,"count":0,"incarnation":0}
"#,
};

pub(super) const COMMIT: Pair = Pair {
    reference: r#"{"seq":0,"when":0,"who":"bench","what":"header","why":"configuration","acceptors":[],"clock":"logical_tick","implementation":{"crate_name":"quorum","dirty":false,"revision":"a181ae71b12ded560a47cb5f880b9888e04a2e6a","source_sha256":"931be38d0f071cfa2ac22fd1aef6556855d6ff54b309c3a5153f621dabf7ffdc","version":"0.1.0"},"nodes":[{"node":0,"algorithm":"ping-pong","config":{"count":1}}],"scenario":"comparison-fixture","schema":1,"seed":42,"world":{"base_latency":1,"jitter":0,"tick_interval":1,"deadlock_threshold":10}}
{"seq":1,"when":0,"who":"bench","what":"spawn","why":"node","node":0}
{"seq":2,"when":1,"who":"bench","what":"advance","why":"tick"}
{"seq":3,"when":1,"who":"node:0","what":"dispatch","why":"tick","input_id":0,"to":0}
{"seq":4,"when":1,"who":"node:0","what":"desire","why":"commit","node":0,"parent_input_id":0,"desire_id":0,"slot":0,"entry":"chosen"}
{"seq":5,"when":1,"who":"node:0","what":"close","why":"receive","node":0,"input_id":0,"count":1}
{"seq":6,"when":1,"who":"bench","what":"attempt","why":"commit","node":0,"parent_input_id":0,"desire_id":0,"slot":0,"entry":"chosen"}
{"seq":7,"when":1,"who":"bench","what":"result","why":"commit","node":0,"parent_input_id":0,"desire_id":0,"slot":0,"entry":"chosen","outcome":"fulfilled","reason":null}
"#,
    candidate: r#"{"seq":0,"when":0,"who":"bench","what":"header","why":"configuration","acceptors":[],"clock":"logical_tick","implementation":{"crate_name":"quorum","dirty":true,"revision":"a181ae71b12ded560a47cb5f880b9888e04a2e6a","source_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff","version":"0.1.0"},"nodes":[{"node":0,"algorithm":"ping-pong","config":{"count":1}}],"scenario":"comparison-fixture","schema":2,"seed":42,"world":{"base_latency":1,"jitter":0,"tick_interval":1,"deadlock_threshold":10}}
{"seq":1,"when":0,"who":"bench","what":"spawn","why":"node","node":0,"incarnation":0,"input_id":null,"abandoned_desires":[]}
{"seq":2,"when":1,"who":"bench","what":"advance","why":"tick"}
{"seq":3,"when":1,"who":"node:0","what":"dispatch","why":"tick","input_id":0,"to":0,"incarnation":0}
{"seq":4,"when":1,"who":"node:0","what":"desire","why":"commit","node":0,"parent_input_id":0,"desire_id":0,"slot":0,"entry":"chosen","incarnation":0}
{"seq":5,"when":1,"who":"node:0","what":"close","why":"receive","node":0,"input_id":0,"count":1,"incarnation":0}
{"seq":6,"when":1,"who":"bench","what":"attempt","why":"commit","node":0,"parent_input_id":0,"desire_id":0,"slot":0,"entry":"chosen","incarnation":0}
{"seq":7,"when":1,"who":"bench","what":"result","why":"commit","node":0,"parent_input_id":0,"desire_id":0,"slot":0,"entry":"chosen","outcome":"fulfilled","reason":null,"incarnation":0,"classification":"first_claim"}
"#,
};
