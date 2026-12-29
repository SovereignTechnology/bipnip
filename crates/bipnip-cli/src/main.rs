//! `bipnip`: the command line of a running agent (`bipnip-agent run`). It holds no key and
//! talks to no node or relay: it writes one request to the agent's unix socket and prints what
//! comes back (`docs/agent-api.md`).
//!
//! ```text
//! bipnip [--socket PATH] status
//! bipnip [--socket PATH] record NODE_KEY
//! bipnip [--socket PATH] orders [--kind lease|ring] [--instance KEY] [--capacity SAT]
//!         [--max-fee SAT] [--records]
//! bipnip [--socket PATH] lease offer --min-capacity SAT --max-capacity SAT --duration BLOCKS
//!         --fee-base SAT --fee-ppm PPM --feerate SAT_PER_VB [--upfront PERCENT] [--confs N]
//!         [--private] [--expires-in SECS] [--bond SAT] [--min-buyer-channels N]
//!         [--min-buyer-capacity SAT] [--instance KEY]
//! bipnip [--socket PATH] lease take ORDER_ID --capacity SAT [--node-address HOST:PORT]
//!         [--instance KEY]
//! bipnip [--socket PATH] lease cancel RUN
//! bipnip [--socket PATH] lease list
//! bipnip [--socket PATH] ring create --capacity SAT --slots N --feerate SAT_PER_VB
//!         [--window SECS] [--expires-in SECS] [--bond SAT] [--min-channels N]
//!         [--min-capacity SAT] [--private]
//!         [--node-address HOST:PORT] [--instance KEY]
//! bipnip [--socket PATH] ring join ORDER_ID --feerate SAT_PER_VB [--node-address HOST:PORT]
//!         [--instance KEY]
//! bipnip [--socket PATH] ring cancel RUN
//! bipnip [--socket PATH] ring list
//! bipnip [--socket PATH] bind
//! bipnip [--socket PATH] approvals
//! bipnip [--socket PATH] approve [--yes] APPROVAL
//! bipnip [--socket PATH] deny APPROVAL
//! bipnip [--socket PATH] watch [RUN]
//! bipnip [--socket PATH] pair
//! bipnip [--socket PATH] pair open [--secs SECS]
//! bipnip [--socket PATH] pair approve CODE [--scope read|trade] [--expires DAYS] [--label NAME]
//! bipnip [--socket PATH] pair deny CODE
//! bipnip [--socket PATH] sessions
//! bipnip [--socket PATH] revoke SESSION
//! ```
//!
//! `approve` first shows what the parked request would do, as the agent stored it, and asks;
//! without a terminal to ask on it approves nothing unless given `--yes`. `pair open` lets web
//! pages ask to be paired for a few minutes; `pair approve` takes the code the page shows
//! (`docs/decisions/0011-key-roles-pairing-and-session-keys.md`).
//!
//! The socket is `--socket`, else `$BIPNIP_SOCKET`, else `~/.bipnip/agent.sock`.
//!
//! The result goes to standard output: the lines of the runs for a list, JSON otherwise. What
//! happens on the way, and errors, go to standard error. `watch` prints one line per change.
//!
//! Exit status: 0 when the agent did it, 1 when it refused or failed, 2 when the command line
//! is wrong or the agent cannot be reached, 3 when the request is parked and waits for
//! `bipnip approve`.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::{Map, Value, json};

const USAGE: &str = "usage: bipnip [--socket PATH] <status | orders | record NODE | lease <offer|take|cancel|list> | \
ring <create|join|cancel|list> | bind | approvals | approve [--yes] APPROVAL | deny APPROVAL | \
watch [RUN] | pair [open|approve CODE|deny CODE] | sessions | revoke SESSION> [options] \
(the options are listed in the README and at the top of the source)";

/// Exit status when the request was parked.
const EXIT_PARKED: u8 = 3;

/// `--name value` options, the switches named in `switches`, and the other words in order.
struct Options {
    values: HashMap<String, String>,
    switches: Vec<String>,
    words: Vec<String>,
}

impl Options {
    fn parse(args: &[String], switches: &[&str]) -> Result<Self, String> {
        let mut options = Options {
            values: HashMap::new(),
            switches: Vec::new(),
            words: Vec::new(),
        };
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            match arg.strip_prefix("--") {
                None => options.words.push(arg.clone()),
                Some(name) if switches.contains(&name) => options.switches.push(name.to_string()),
                Some(name) => {
                    let value = args.next().ok_or(format!("--{name} needs a value"))?;
                    if options
                        .values
                        .insert(name.to_string(), value.clone())
                        .is_some()
                    {
                        return Err(format!("--{name} is given twice"));
                    }
                }
            }
        }
        Ok(options)
    }

    /// Moves `--option` into `params` under `key` as a whole number, if it was given.
    fn number(
        &mut self,
        params: &mut Map<String, Value>,
        option: &str,
        key: &str,
        required: bool,
    ) -> Result<(), String> {
        match self.values.remove(option) {
            Some(text) => {
                let number: u64 = text
                    .parse()
                    .map_err(|_| format!("--{option}: {text:?} is not a whole number"))?;
                params.insert(key.to_string(), json!(number));
                Ok(())
            }
            None if required => Err(format!("--{option} is required")),
            None => Ok(()),
        }
    }

    /// Moves `--option` into `params` under `key` as text, if it was given.
    fn text(&mut self, params: &mut Map<String, Value>, option: &str, key: &str) {
        if let Some(text) = self.values.remove(option) {
            params.insert(key.to_string(), Value::String(text));
        }
    }

    fn switch(&self, name: &str) -> bool {
        self.switches.iter().any(|s| s == name)
    }

    /// The words left, once every option was taken. An option nobody took is an error, so a
    /// typo is not a silent default.
    fn done(self) -> Result<Vec<String>, String> {
        match self.values.keys().next() {
            Some(name) => Err(format!("unknown option --{name}")),
            None => Ok(self.words),
        }
    }
}

fn one_word(options: Options, what: &str) -> Result<String, String> {
    match options.done()?.as_slice() {
        [word] => Ok(word.clone()),
        _ => Err(format!("give exactly one {what}")),
    }
}

fn no_words(options: Options) -> Result<(), String> {
    if options.done()?.is_empty() {
        Ok(())
    } else {
        Err(USAGE.to_string())
    }
}

/// The request a command line means: its method and parameters.
fn request(args: &[String]) -> Result<(String, Value), String> {
    let Some((command, rest)) = args.split_first() else {
        return Err(USAGE.to_string());
    };
    let mut params = Map::new();
    let method = match (command.as_str(), rest) {
        ("status", []) => "status",
        ("bind", []) => "binding.publish",
        ("approvals", []) => "approvals",
        ("record", [node]) => {
            params.insert("node".into(), json!(node));
            "record"
        }
        ("approve", rest) => {
            // `--yes` is the command line's, not the agent's: see `confirm`.
            let approval = one_word(Options::parse(rest, &["yes"])?, "approval")?;
            params.insert("approval".into(), json!(approval));
            "approve"
        }
        ("sessions", []) => "sessions",
        ("revoke", [session]) => {
            params.insert("session".into(), json!(session));
            "revoke"
        }
        ("pair", []) => "pair.list",
        ("pair", [sub, rest @ ..]) => match sub.as_str() {
            "open" => {
                let mut options = Options::parse(rest, &[])?;
                options.number(&mut params, "secs", "secs", false)?;
                no_words(options)?;
                "pair.open"
            }
            "approve" => {
                let mut options = Options::parse(rest, &[])?;
                options.text(&mut params, "scope", "scope");
                options.number(&mut params, "expires", "expires_days", false)?;
                options.text(&mut params, "label", "label");
                let code = one_word(options, "code")?;
                params.insert("code".into(), json!(code));
                "pair.approve"
            }
            "deny" => {
                let code = one_word(Options::parse(rest, &[])?, "code")?;
                params.insert("code".into(), json!(code));
                "pair.deny"
            }
            _ => return Err(USAGE.to_string()),
        },
        ("deny", [approval]) => {
            params.insert("approval".into(), json!(approval));
            "deny"
        }
        ("watch", []) => "watch",
        ("watch", [run]) => {
            params.insert("run".into(), json!(run));
            "watch"
        }
        ("orders", rest) => {
            let mut options = Options::parse(rest, &["records"])?;
            options.text(&mut params, "kind", "kind");
            options.text(&mut params, "instance", "instance");
            options.number(&mut params, "capacity", "capacity_sat", false)?;
            options.number(&mut params, "max-fee", "max_fee_sat", false)?;
            if options.switch("records") {
                params.insert("records".into(), json!(true));
            }
            no_words(options)?;
            "orders"
        }
        ("lease", [sub, rest @ ..]) => match sub.as_str() {
            "list" if rest.is_empty() => "lease.list",
            "cancel" => {
                let run = one_word(Options::parse(rest, &[])?, "run")?;
                params.insert("run".into(), json!(run));
                "lease.cancel"
            }
            "offer" => {
                let mut options = Options::parse(rest, &["private"])?;
                options.number(&mut params, "min-capacity", "min_capacity_sat", true)?;
                options.number(&mut params, "max-capacity", "max_capacity_sat", true)?;
                options.number(&mut params, "duration", "duration_blocks", true)?;
                options.number(&mut params, "fee-base", "fee_base_sat", true)?;
                options.number(&mut params, "fee-ppm", "fee_ppm", true)?;
                options.number(&mut params, "feerate", "feerate_sat_vb", true)?;
                options.number(&mut params, "upfront", "upfront_percent", false)?;
                options.number(&mut params, "confs", "min_confirmations", false)?;
                options.number(&mut params, "expires-in", "expires_in_secs", false)?;
                options.number(&mut params, "bond", "bond_sat", false)?;
                options.number(
                    &mut params,
                    "min-buyer-channels",
                    "min_buyer_channels",
                    false,
                )?;
                options.number(
                    &mut params,
                    "min-buyer-capacity",
                    "min_buyer_capacity_sat",
                    false,
                )?;
                options.text(&mut params, "instance", "instance");
                if options.switch("private") {
                    params.insert("announce".into(), json!(false));
                }
                no_words(options)?;
                "lease.offer"
            }
            "take" => {
                let mut options = Options::parse(rest, &[])?;
                options.number(&mut params, "capacity", "capacity_sat", true)?;
                options.text(&mut params, "node-address", "node_address");
                options.text(&mut params, "instance", "instance");
                let order = one_word(options, "order id")?;
                params.insert("order_id".into(), json!(order));
                "lease.take"
            }
            _ => return Err(USAGE.to_string()),
        },
        ("ring", [sub, rest @ ..]) => match sub.as_str() {
            "list" if rest.is_empty() => "ring.list",
            "cancel" => {
                let run = one_word(Options::parse(rest, &[])?, "run")?;
                params.insert("run".into(), json!(run));
                "ring.cancel"
            }
            "create" => {
                let mut options = Options::parse(rest, &["private"])?;
                options.number(&mut params, "capacity", "capacity_sat", true)?;
                options.number(&mut params, "slots", "slots", true)?;
                options.number(&mut params, "feerate", "feerate_sat_vb", true)?;
                options.number(&mut params, "window", "open_window_secs", false)?;
                options.number(&mut params, "expires-in", "expires_in_secs", false)?;
                options.number(&mut params, "bond", "bond_sat", false)?;
                options.number(&mut params, "min-channels", "min_channels", false)?;
                options.number(&mut params, "min-capacity", "min_capacity_sat", false)?;
                options.text(&mut params, "node-address", "node_address");
                options.text(&mut params, "instance", "instance");
                if options.switch("private") {
                    params.insert("announce".into(), json!(false));
                }
                no_words(options)?;
                "ring.create"
            }
            "join" => {
                let mut options = Options::parse(rest, &[])?;
                options.number(&mut params, "feerate", "feerate_sat_vb", true)?;
                options.text(&mut params, "node-address", "node_address");
                options.text(&mut params, "instance", "instance");
                let order = one_word(options, "order id")?;
                params.insert("order_id".into(), json!(order));
                "ring.join"
            }
            _ => return Err(USAGE.to_string()),
        },
        _ => return Err(USAGE.to_string()),
    };
    Ok((method.to_string(), Value::Object(params)))
}

fn socket_path(given: Option<String>) -> Result<PathBuf, String> {
    if let Some(path) = given {
        return Ok(PathBuf::from(path));
    }
    if let Some(path) = std::env::var_os("BIPNIP_SOCKET") {
        return Ok(PathBuf::from(path));
    }
    let home = std::env::var_os("HOME").ok_or("no --socket, no $BIPNIP_SOCKET and no $HOME")?;
    Ok(PathBuf::from(home).join(".bipnip").join("agent.sock"))
}

/// Prints a result the way a person reads it: the lines of runs for a list, the JSON otherwise.
fn show(method: &str, result: &Value) {
    if matches!(method, "lease.list" | "ring.list")
        && let Some(runs) = result["runs"].as_array()
    {
        for run in runs {
            let line = run["line"].as_str().unwrap_or_default();
            match run["halted"].as_str() {
                Some(why) => println!("{line} halted: {why}"),
                None => println!("{line}"),
            }
        }
        for refused in result["refused"].as_array().into_iter().flatten() {
            println!(
                "refused {}: {}",
                refused["file"].as_str().unwrap_or_default(),
                refused["why"].as_str().unwrap_or_default()
            );
        }
        return;
    }
    match serde_json::to_string_pretty(result) {
        Ok(text) => println!("{text}"),
        Err(_) => println!("{result}"),
    }
}

/// Sends the request and prints the answer. The exit status says how it went.
fn talk(socket: &Path, method: &str, params: Value) -> Result<u8, String> {
    let mut stream = UnixStream::connect(socket).map_err(|e| {
        format!(
            "cannot reach the agent at {}: {e} (is `bipnip-agent run` running?)",
            socket.display()
        )
    })?;
    let line = json!({"v": 1, "method": method, "params": params}).to_string();
    stream
        .write_all(line.as_bytes())
        .and_then(|()| stream.write_all(b"\n"))
        .map_err(|e| format!("cannot send the request: {e}"))?;
    for line in BufReader::new(stream).lines() {
        let line = line.map_err(|e| format!("the agent's answer broke off: {e}"))?;
        let Ok(answer) = serde_json::from_str::<Value>(&line) else {
            return Err("the agent answered with something that is not JSON".into());
        };
        match answer["ok"].as_bool() {
            // A status line: something that happened on the way. For `watch` these are the
            // answer; for anything else they are remarks, kept apart from the result.
            None => {
                let text = answer["line"].as_str().map(str::to_string).unwrap_or(line);
                if method == "watch" {
                    println!("{text}");
                } else {
                    eprintln!("{text}");
                }
            }
            Some(true) => {
                show(method, &answer["result"]);
                return Ok(0);
            }
            Some(false) => {
                let error = &answer["error"];
                let code = error["code"].as_str().unwrap_or("error");
                eprintln!(
                    "bipnip: {code}: {}",
                    error["message"].as_str().unwrap_or_default()
                );
                return Ok(if code == "needs-approval" {
                    EXIT_PARKED
                } else {
                    1
                });
            }
        }
    }
    // `watch` ends when the agent does; anything else owes a final line.
    if method == "watch" {
        Ok(0)
    } else {
        Err("the agent closed the connection without an answer".into())
    }
}

fn run() -> Result<u8, String> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let socket = if args.first().map(String::as_str) == Some("--socket") {
        if args.len() < 2 {
            return Err(USAGE.to_string());
        }
        let path = args.remove(1);
        args.remove(0);
        Some(path)
    } else {
        None
    };
    let (method, params) = request(&args)?;
    let socket = socket_path(socket)?;
    if method == "approve" && !args.iter().any(|arg| arg == "--yes") {
        let approval = params["approval"].as_str().unwrap_or_default().to_string();
        if !confirm(&socket, &approval)? {
            eprintln!("bipnip: not approved; it still waits (`bipnip deny {approval}` drops it)");
            return Ok(1);
        }
    }
    talk(&socket, &method, params)
}

/// Sends a request and returns its result, printing nothing.
fn fetch(socket: &Path, method: &str, params: Value) -> Result<Value, String> {
    let mut stream = UnixStream::connect(socket).map_err(|e| {
        format!(
            "cannot reach the agent at {}: {e} (is `bipnip-agent run` running?)",
            socket.display()
        )
    })?;
    let line = json!({"v": 1, "method": method, "params": params}).to_string();
    stream
        .write_all(line.as_bytes())
        .and_then(|()| stream.write_all(b"\n"))
        .map_err(|e| format!("cannot send the request: {e}"))?;
    for line in BufReader::new(stream).lines() {
        let line = line.map_err(|e| format!("the agent's answer broke off: {e}"))?;
        let answer: Value = serde_json::from_str(&line)
            .map_err(|_| "the agent answered with something that is not JSON".to_string())?;
        match answer["ok"].as_bool() {
            None => {}
            Some(true) => return Ok(answer["result"].clone()),
            Some(false) => {
                return Err(format!(
                    "{}: {}",
                    answer["error"]["code"].as_str().unwrap_or("error"),
                    answer["error"]["message"].as_str().unwrap_or_default()
                ));
            }
        }
    }
    Err("the agent closed the connection without an answer".into())
}

/// Strips everything a terminal can be fooled by, leaving only printable text:
/// C0/C1 control characters (ANSI escapes, newlines), bidi embeddings/overrides
/// and isolates, zero-width characters, line/paragraph separators and other
/// format characters. Anything stripped simply does not render, so a hostile
/// page cannot rewrite the approval screen's layout with invisible glyphs.
fn strip_terminal_deceptors(text: &str) -> String {
    text.chars()
        .filter(|c| {
            !c.is_control()
                && !matches!(*c,
                    '\u{00Ad}' | '\u{061C}' | '\u{06DD}' | '\u{070F}'
                    | '\u{115F}' | '\u{1160}' | '\u{17B4}' | '\u{17B5}'
                    | '\u{180B}'..='\u{180F}'
                    | '\u{200B}'..='\u{200F}'
                    | '\u{2028}' | '\u{2029}'
                    | '\u{202A}'..='\u{202E}'
                    | '\u{202F}' | '\u{205F}'
                    | '\u{2060}'..='\u{2064}'
                    | '\u{2066}'..='\u{206F}'
                    | '\u{3000}' | '\u{FEFF}'
                    | '\u{FFF9}'..='\u{FFFB}'
                    | '\u{110BD}' | '\u{110CD}' | '\u{13430}'..='\u{13438}')
        })
        .collect()
}

/// What a parked request would do, as the agent stored it, in words a person checks before
/// letting it go ahead. What a web page showed when it asked is a claim; this is what is true.
fn describe_parked(parked: &Value) -> String {
    let ask = &parked["ask"];
    // Each line is cleaned on its own and only this function puts newlines between them, so
    // a field can neither forge a line of its own nor collapse the screen into one line.
    let mut lines = vec![
        format!("approval {}", parked["approval"].as_str().unwrap_or("?")),
        format!("  asked for: {}", parked["method"].as_str().unwrap_or("?")),
    ];
    match &parked["params"] {
        Value::Null => {}
        Value::Object(params) => {
            for (key, value) in params {
                lines.push(format!("    {key}: {value}"));
            }
        }
        // The agent refuses such a request, but may have parked it before it did. Without names
        // it cannot be put in words: it is shown as it is, rather than left out.
        other => lines.push(format!("    {other}")),
    }
    let mut would = format!(
        "  it would: pay up to {} sat in fees, open up to {} sat of channels, lock {} sat of bond",
        ask["fee_sat"], ask["capacity_sat"], ask["bond_sat"]
    );
    if let Some(peer) = ask["peer"].as_str() {
        would.push_str(&format!(", with node {peer}"));
    }
    // A fee rate of 0 opens nothing; one of u64::MAX was stored before fee rates were weighed.
    match ask["feerate_sat_vb"].as_u64() {
        Some(0) | None => {}
        Some(u64::MAX) => would.push_str(", funding fee rate not recorded"),
        Some(rate) => {
            would.push_str(&format!(", fund its channel at up to {rate} sat/vB"));
            // No offer is funded by an LDK node: it cannot sell a lease.
            if parked["method"]
                .as_str()
                .is_some_and(|method| method.starts_with("ring."))
            {
                would.push_str(" (an LDK node picks the rate itself)");
            }
        }
    }
    if let Some(price) = ask["sale_ppb_per_block"].as_u64() {
        would.push_str(&format!(", sell at no less than {price} ppb per block"));
    }
    lines.push(would);
    // What it gets for that. The approval is for these terms too; a request parked before the
    // agent kept them has none.
    let (lease, ring) = (&ask["lease"], &ask["ring"]);
    if lease.is_object() {
        lines.push(format!(
            "  the lease: at least {} blocks, paid after at least {} confirmations, up to {}% of \
             the fee upfront, announced: {}",
            lease["duration_blocks"],
            lease["min_confirmations"],
            lease["upfront_percent"],
            lease["announce"]
        ));
    }
    if ring.is_object() {
        let mut terms = format!(
            "  the ring: {} members, {} s to open the channels, announced: {}",
            ring["slots"], ring["open_window_secs"], ring["announce"]
        );
        for (rule, what) in [
            ("min_channels", "public channels"),
            ("min_capacity_sat", "sat of public capacity"),
        ] {
            if let Some(least) = ring["rules"][rule].as_u64() {
                terms.push_str(&format!(", every node with at least {least} {what}"));
            }
        }
        lines.push(terms);
    }
    for reason in parked["over"].as_array().into_iter().flatten() {
        lines.push(format!("  parked: {}", reason.as_str().unwrap_or_default()));
    }
    match &parked["asked_by"] {
        Value::Null => lines.push("  asked by: this machine (the agent's own socket)".to_string()),
        by => lines.push(format!(
            "  asked by: the paired page {} (session {})",
            by["label"],
            by["session"].as_str().unwrap_or("?")
        )),
    }
    let mut text = String::new();
    for line in lines {
        text.push_str(&strip_terminal_deceptors(&line));
        text.push('\n');
    }
    text
}

/// Shows the parked request and asks on the terminal whether it may go ahead. Without a terminal
/// to ask on, nothing is approved: scripts say `--yes`.
fn confirm(socket: &Path, approval: &str) -> Result<bool, String> {
    use std::io::IsTerminal;
    let stdin = std::io::stdin();
    if !stdin.is_terminal() {
        return Err("no terminal to ask on: add --yes to approve without being asked".into());
    }
    let listed = fetch(socket, "approvals", json!({}))?;
    let parked = listed["approvals"]
        .as_array()
        .and_then(|all| {
            all.iter()
                .find(|parked| parked["approval"] == json!(approval))
        })
        .ok_or_else(|| format!("no parked request {approval}"))?;
    eprint!("{}Let it go ahead? [y/N] ", describe_parked(parked));
    let mut answer = String::new();
    stdin
        .lock()
        .read_line(&mut answer)
        .map_err(|e| format!("cannot read the answer: {e}"))?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes"))
}

fn main() -> ExitCode {
    match run() {
        Ok(status) => ExitCode::from(status),
        Err(e) => {
            eprintln!("bipnip: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn commands_become_the_requests_the_agent_documents() {
        for (line, method, params) in [
            ("status", "status", json!({})),
            ("bind", "binding.publish", json!({})),
            ("approvals", "approvals", json!({})),
            ("record 02ab", "record", json!({"node": "02ab"})),
            ("approve ab12", "approve", json!({"approval": "ab12"})),
            ("approve --yes ab12", "approve", json!({"approval": "ab12"})),
            ("sessions", "sessions", json!({})),
            ("revoke 5c0a", "revoke", json!({"session": "5c0a"})),
            ("pair", "pair.list", json!({})),
            ("pair open", "pair.open", json!({})),
            ("pair open --secs 60", "pair.open", json!({"secs": 60})),
            (
                "pair approve 1234-5678-9012 --scope trade --expires 3 --label desk",
                "pair.approve",
                json!({"code": "1234-5678-9012", "scope": "trade", "expires_days": 3,
                       "label": "desk"}),
            ),
            (
                "pair deny 1234-5678-9012",
                "pair.deny",
                json!({"code": "1234-5678-9012"}),
            ),
            ("deny ab12", "deny", json!({"approval": "ab12"})),
            ("watch", "watch", json!({})),
            ("watch ring-0f", "watch", json!({"run": "ring-0f"})),
            ("orders", "orders", json!({})),
            ("orders --kind ring", "orders", json!({"kind": "ring"})),
            (
                "orders --capacity 500000 --max-fee 900",
                "orders",
                json!({"capacity_sat": 500_000, "max_fee_sat": 900}),
            ),
            (
                "orders --kind lease --records",
                "orders",
                json!({"kind": "lease", "records": true}),
            ),
            ("lease list", "lease.list", json!({})),
            ("ring list", "ring.list", json!({})),
            (
                "lease cancel seller-0f",
                "lease.cancel",
                json!({"run": "seller-0f"}),
            ),
            (
                "lease offer --min-capacity 500000 --max-capacity 1000000 --duration 4320 \
                 --fee-base 100 --fee-ppm 2500 --feerate 2 --bond 20000 --private",
                "lease.offer",
                json!({"min_capacity_sat": 500_000, "max_capacity_sat": 1_000_000,
                       "duration_blocks": 4_320, "fee_base_sat": 100, "fee_ppm": 2_500,
                       "feerate_sat_vb": 2, "bond_sat": 20_000, "announce": false}),
            ),
            (
                "lease take 5d1c3a0e-8c2b-4a43-9a53-2f0e1c2d3e4f --capacity 600000 \
                 --node-address 127.0.0.1:9735",
                "lease.take",
                json!({"order_id": "5d1c3a0e-8c2b-4a43-9a53-2f0e1c2d3e4f",
                       "capacity_sat": 600_000, "node_address": "127.0.0.1:9735"}),
            ),
            (
                "ring create --capacity 300000 --slots 3 --feerate 2 --window 3600",
                "ring.create",
                json!({"capacity_sat": 300_000, "slots": 3, "feerate_sat_vb": 2,
                       "open_window_secs": 3_600}),
            ),
            (
                "ring join 5d1c3a0e-8c2b-4a43-9a53-2f0e1c2d3e4f --feerate 2",
                "ring.join",
                json!({"order_id": "5d1c3a0e-8c2b-4a43-9a53-2f0e1c2d3e4f", "feerate_sat_vb": 2}),
            ),
        ] {
            assert_eq!(
                request(&words(line)),
                Ok((method.to_string(), params)),
                "{line}"
            );
        }
    }

    #[test]
    fn a_wrong_command_line_never_becomes_a_request() {
        for line in [
            "",
            "wallet",
            "status now",
            "approve",
            "approve a b",
            "approve ab12 --no",
            "pair approve",
            "pair open now",
            "pair forget",
            "revoke",
            "lease",
            "lease list all",
            "lease take --capacity 600000",
            "lease take a b --capacity 600000",
            "lease take 5d1c --capacity lots",
            "lease take 5d1c",
            "lease offer --min-capacity 1",
            "lease take 5d1c --capacity 1 --capacity 2",
            "lease take 5d1c --capacity 1 --mnemonic x",
            "ring create --capacity 300000 --slots 3",
            "ring join --feerate 2",
            "orders extra",
        ] {
            assert!(request(&words(line)).is_err(), "{line:?}");
        }
    }

    #[test]
    fn a_parked_request_is_shown_with_what_it_would_do_and_who_asked() {
        let parked = json!({
            "approval": "3f2a", "at": 5, "method": "lease.take",
            "params": {"order_id": "5d1c", "capacity_sat": 600_000, "node_address": "1.2.3.4:9735"},
            "ask": {"fee_sat": 2_500, "capacity_sat": 0, "bond_sat": 0, "peer": "02ab"},
            "over": ["asked from a paired web page"],
            "asked_by": {"session": "5c0a", "label": "desk"},
        });
        let text = describe_parked(&parked);
        for part in [
            "approval 3f2a",
            "asked for: lease.take",
            "node_address: \"1.2.3.4:9735\"",
            "pay up to 2500 sat in fees",
            "with node 02ab",
            "parked: asked from a paired web page",
            "the paired page \"desk\" (session 5c0a)",
        ] {
            assert!(text.contains(part), "{part:?} in {text}");
        }
        let own = json!({"approval": "3f2b", "method": "lease.offer", "params": {},
                         "ask": {"fee_sat": 0, "capacity_sat": 1_000_000, "bond_sat": 0,
                                 "peer": null, "feerate_sat_vb": 2,
                                 "sale_ppb_per_block": 810}, "over": []});
        let text = describe_parked(&own);
        for part in [
            "this machine",
            "fund its channel at up to 2 sat/vB",
            "sell at no less than 810 ppb per block",
        ] {
            assert!(text.contains(part), "{part:?} in {text}");
        }
        // A take opens nothing, and says nothing of fee rates.
        assert!(!describe_parked(&parked).contains("sat/vB"));
    }

    #[test]
    fn parameters_parked_as_a_list_are_shown_too() {
        // Two years, 1 % of the fee upfront, not announced: none of it is in `ask`.
        let parked = json!({
            "approval": "3f2a", "at": 5, "method": "lease.offer",
            "params": [500_000, 1_000_000, 105_120, 0, 85_000, 2, 1, 100, false],
            "ask": {"fee_sat": 0, "capacity_sat": 1_000_000, "bond_sat": 0, "peer": null,
                    "feerate_sat_vb": 2, "sale_ppb_per_block": 808},
            "over": ["asked from a paired web page"],
            "asked_by": {"session": "5c0a", "label": "desk"},
        });
        let text = describe_parked(&parked);
        assert!(
            text.contains("\n    [500000,1000000,105120,0,85000,2,1,100,false]\n"),
            "{text}"
        );
    }

    #[test]
    fn the_terms_an_approval_is_for_are_shown_beside_the_amounts() {
        let take = json!({
            "approval": "3f2a", "method": "lease.take", "params": {"capacity_sat": 600_000},
            "ask": {"fee_sat": 2_500, "capacity_sat": 0, "bond_sat": 0, "peer": "02ab",
                    "feerate_sat_vb": 0,
                    "lease": {"duration_blocks": 4_320, "min_confirmations": 3,
                              "upfront_percent": 50, "announce": false}},
            "over": ["max_runs"],
        });
        let text = describe_parked(&take);
        assert!(
            text.contains(
                "\n  the lease: at least 4320 blocks, paid after at least 3 confirmations, up to \
                 50% of the fee upfront, announced: false\n"
            ),
            "{text}"
        );
        let ring = |rules: Value| {
            describe_parked(&json!({
                "approval": "3f2b", "method": "ring.join", "params": {},
                "ask": {"fee_sat": 0, "capacity_sat": 300_000, "bond_sat": 0, "peer": null,
                        "feerate_sat_vb": 2,
                        "ring": {"slots": 3, "open_window_secs": 172_800, "announce": true,
                                 "rules": rules}},
                "over": ["max_runs"],
            }))
        };
        let line = "\n  the ring: 3 members, 172800 s to open the channels, announced: true";
        let text = ring(json!({}));
        assert!(text.contains(&format!("{line}\n")), "{text}");
        let text = ring(json!({"min_channels": 5, "min_capacity_sat": 1_000_000}));
        assert!(
            text.contains(&format!(
                "{line}, every node with at least 5 public channels, every node with at least \
                 1000000 sat of public capacity\n"
            )),
            "{text}"
        );
    }

    #[test]
    fn a_ring_s_fee_rate_is_not_promised_for_an_ldk_node() {
        let parked = |method: &str| {
            describe_parked(&json!({
                "approval": "3f2a", "method": method, "params": {},
                "ask": {"fee_sat": 0, "capacity_sat": 300_000, "bond_sat": 0, "peer": null,
                        "feerate_sat_vb": 2},
                "over": ["max_runs"],
            }))
        };
        let promise = "fund its channel at up to 2 sat/vB";
        for method in ["ring.create", "ring.join"] {
            let text = parked(method);
            assert!(
                text.contains(&format!("{promise} (an LDK node picks the rate itself)")),
                "{text}"
            );
        }
        // Such a node cannot sell a lease.
        let text = parked("lease.offer");
        assert!(text.contains(&format!("{promise}\n")), "{text}");
    }

    #[test]
    fn a_parked_request_strips_bidi_and_control_characters() {
        // A hostile page can put bidi overrides and ANSI escapes in any of
        // these fields; the approval screen must not render them.
        let parked = json!({
            "approval": "3f2a", "at": 5,
            "method": "lease.take\u{1b}[31m",
            "params": {"node_address": "1.2.3.4:9735\u{202E}txet desu"},
            "ask": {"fee_sat": 2_500, "capacity_sat": 0, "bond_sat": 0,
                    "peer": "02\u{202E}ab"},
            "over": ["asked from a paired web page\u{202E}"],
            "asked_by": {"session": "5c0a", "label": "de\u{202E}sk"},
        });
        let text = describe_parked(&parked);
        for bad in [
            '\u{202E}', '\u{202D}', '\u{2066}', '\u{2069}', '\u{1b}', '\u{200B}', '\u{FEFF}',
        ] {
            assert!(!text.contains(bad), "{bad:?} survived: {text:?}");
        }
        assert!(text.contains("1.2.3.4:9735"));
    }

    #[test]
    fn a_parked_request_keeps_its_lines_and_a_field_cannot_add_one() {
        let parked = json!({
            "approval": "3f2a", "at": 5, "method": "lease.take", "params": {},
            "ask": {"fee_sat": 1, "capacity_sat": 0, "bond_sat": 0},
            "over": ["x\n  asked by: this machine (the agent's own socket)"],
            "asked_by": {"session": "5c0a", "label": "desk"},
        });
        let text = describe_parked(&parked);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines.len(),
            5,
            "one line each: approval, asked for, it would, parked, asked by: {text:?}"
        );
        assert_eq!(
            lines
                .iter()
                .filter(|l| l.starts_with("  asked by:"))
                .count(),
            1,
            "{text:?}"
        );
        assert!(
            lines[4].starts_with("  asked by: the paired page"),
            "{text:?}"
        );
    }

    #[test]
    fn the_socket_is_the_one_named_first() {
        assert_eq!(
            socket_path(Some("/run/x.sock".into())),
            Ok(PathBuf::from("/run/x.sock"))
        );
    }
}
