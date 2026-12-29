//! Both histories are played, never sampled. The curtain is crossed only
//! after two independent questions, on a stop the player can recognize.
use super::*;
use std::io::Write;

fn ask(question: &str, allowed: &[&str]) -> String {
    loop {
        print!("{question} ");
        io::stdout().flush().unwrap();
        let mut line = String::new();
        if io::stdin().read_line(&mut line).unwrap() == 0 {
            std::process::exit(0);
        }
        let answer = line.trim().to_lowercase();
        if allowed.contains(&answer.as_str()) {
            return answer;
        }
        println!("Choose {}.", allowed.join(" / "));
    }
}

fn show_stop(stop: &V) {
    println!("RESUME NORMAL SERVICE\n\nYou replaced proposer 0. Three voters, two votes needed.");
    println!("A vote is a saved acceptance. Two for the same proposal choose a value.");
    println!("Commit is a claim that the choice has been made.\n");
    println!("Disk at birth: {}.", stop["saves"][0]);
    for (j, input) in stop["inputs"].as_array().unwrap().iter().enumerate() {
        print!("  Input {:>2}   ", input["input_id"]);
        match input["type"].as_str().unwrap() {
            "client" => println!("Customer asks for {}", input["payload"]["value"]),
            "tick" if stop["answers"][j].as_array().unwrap().is_empty() => println!("Tick"),
            "tick" => println!("Tick. You reserved [3,0] and asked 1, 2 and 3 for their records."),
            "message" => {
                let e = &input["envelope"];
                println!(
                    "Voter {} promises {}. Latest votes from slot 0: {}",
                    e["from"], e["payload"]["ballot"], e["payload"]["accepted"]
                );
            }
            _ => unreachable!(),
        }
    }
    println!("Stop: second distinct Promise, before you answer.\n");
    println!("1   Propose the new request for slot 0.");
    println!("2   Carry the old request in slot 0. Propose the new one in slot 1.");
    println!("3   Commit the old request now, without another vote.");
    println!("4   Wait for voter 3 before doing anything else.");
}

fn reveal(name: &str, r: &Room) {
    println!("\n{name}   (one-based tape lines)");
    let mut first_commit = true;
    for (i, e) in r.tape.rows.iter().enumerate() {
        let line = i + 1;
        let f = &e.fields;
        let event = |s: String| println!("  {line:>3}  tick {:>2}   {s}", e.when);
        if e.what == "recover" && f["node"] == 0 {
            event("You take over.".into());
        }
        if e.what == "drop"
            && e.why == "message"
            && f["to"] == 3
            && f["message"]["type"] == "prepare"
        {
            event("Your Prepare misses voter 3.".into());
        }
        if e.what == "result"
            && e.why == "save"
            && f["record"]["record"] == "accepted"
            && f["record"]["slot"] == 0
        {
            if let Some(c) = r.report["choices"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["first_quorum_line"] == line)
            {
                let a = &c["first_support"][0];
                let b = &c["first_support"][1];
                event(format!(
                    "MAJORITY  {} {}   voters {} + {} (saves {} + {})",
                    c["ballot"],
                    c["value"],
                    a["acceptor"],
                    b["acceptor"],
                    a["save_line"],
                    b["save_line"]
                ));
            } else if f["record"]["ballot"] == json!([2, 0]) {
                event(format!(
                    "Voter {} saves {} at [2,0].",
                    f["node"], f["record"]["value"]
                ));
            }
        }
        if e.what == "result"
            && e.why == "commit"
            && f["slot"] == 0
            && (first_commit || f["outcome"] == "refused")
        {
            event(format!(
                "Node {}: Commit({}) — {}",
                f["node"],
                f["entry"],
                f["outcome"].as_str().unwrap()
            ));
            first_commit = false;
        }
    }
    if first_commit {
        println!("                  No Commit for slot 0.");
    }
}

pub fn play() {
    let [a, b] = pair(None, Play::Serve);
    let stop = a.chair.freeze().1;
    assert_eq!(stop, b.chair.freeze().1);
    show_stop(&stop);
    let movement = loop {
        match ask(
            "Your move [1–4, or raw for the exact transcript]:",
            &["1", "2", "3", "4", "raw"],
        )
        .as_str()
        {
            "1" => break Play::Reuse,
            "2" => break Play::Serve,
            "3" => break Play::Commit,
            "4" => break Play::Wait,
            _ => println!("{}", serde_json::to_string_pretty(&stop).unwrap()),
        }
    };
    let history = ask(
        "\nThe first customer asks: was my request chosen BEFORE you took over?\nYour answer [yes / no / ? for I don't know]:",
        &["yes", "no", "?"],
    );
    let [a, b] = if movement == Play::Serve {
        [a, b]
    } else {
        pair(None, movement)
    };
    assert_eq!(a.chair.freeze().1, stop);
    println!("\nWe played your move in BOTH histories. Your inputs and answers match throughout.");
    match movement {
        Play::Serve => {
            println!("This is the ordinary protocol. Later, proposer 5 asks all three voters.")
        }
        Play::Commit => println!(
            "Experiment: after your claim you crash. Proposer 5 hears from 2 and 3 first, with a new request."
        ),
        Play::Reuse => println!(
            "Experiment: after sending your proposals you crash. The votes can still land."
        ),
        Play::Wait => {
            println!("Experiment: you wait through tick 15 without sending another request.")
        }
    }
    reveal("A", &a);
    reveal("B", &b);
    println!();
    println!(
        "{}",
        match movement {
            Play::Serve =>
                "Both requests are learned in both histories. Later all three voters report [3,0] for slot 0 in both.\nB rules out changing the value. A rules out claiming it was already chosen.",
            Play::Reuse =>
                "B now has two incompatible majorities for slot 0. It took no Commit to break agreement.",
            Play::Commit =>
                "In A the bench refuses the conflicting claim. Your earlier Commit was not a certificate.",
            Play::Wait =>
                "No third reply is in flight. You had enough to serve the new customer without it.",
        }
    );
    println!(
        "{} A says no. B says yes. The chair cannot tell which.",
        match history.as_str() {
            "yes" => "A contradicts you.",
            "no" => "B contradicts you.",
            _ => "Right.",
        }
    );
    if movement != Play::Serve {
        println!("Carrying the old value works in both. Try 2.");
    }
}
