// Destructure without '..' so new state can't disappear from a comparison.
impl MultiPaxosNode {
    pub(super) fn portrait(&self) -> Value {
        use serde_json::json;
        let Self {
            node_id,
            config,
            quorum,
            promised,
            accepted,
            campaign_round,
            activated,
            campaign,
            waiting,
            next_slot,
            proposals,
            learned,
        } = self;
        let campaign = campaign.as_ref().map(|Campaign {ballot, promises, reports, adopted, ready}| {
            // JSON object keys cannot encode (slot, ballot).
            let reports: Vec<_> = reports.iter().collect();
            json!({"ballot":ballot,"promises":promises,"reports":reports,"adopted":adopted,"ready":ready})
        });
        let proposals: Vec<_> = proposals
            .iter()
            .map(
                |(
                    slot,
                    Proposal {
                        value,
                        replies,
                        learned,
                    },
                )| json!({"slot":slot,"value":value,"replies":replies,"learned":learned}),
            )
            .collect();
        json!({"node":node_id,"config":config,"quorum":quorum,"promised":promised,
            "accepted":accepted,"campaign_round":campaign_round,"activated":activated,
            "campaign":campaign,"waiting":waiting,"next_slot":next_slot,
            "proposals":proposals,"learned":learned})
    }
}
