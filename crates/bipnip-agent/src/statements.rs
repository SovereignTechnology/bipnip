//! What the relays hold of one node's binding statements, for the last look before a payment
//! ([`crate::payee`]).
//!
//! Anyone may publish an event that names a node, and a relay gives only so many events for one
//! request. So strangers' events can stand in front of the statement that matters, a revocation,
//! and whoever takes one answer for all that the relay holds pays a node that was revoked. A look
//! does two things about that:
//!
//! - It reads **everything that names the node**, a page at a time back to the oldest, and says
//!   whether it got there (`Walk`). This finds a revocation whoever published it. A flood can
//!   keep a look from getting there, and then it says so.
//! - It asks for **what the node's Nostr key published** ([`Look::by`]). Nobody else's events are
//!   in that answer, so nothing can stand in front of it. A revocation is usually there: published
//!   under that key, it takes the binding's place.
//!
//! A look has connections of its own and goes by all that comes over them. The SDK's client drops
//! some events without a word: those that have expired, that do not parse, or that come too fast.
//! A page of nothing else would pass for an empty one, which is how a relay says that it holds
//! nothing more. Of what comes only the node's own word is kept, so a flood takes no memory.

use std::cmp::Reverse;
use std::time::{Duration, Instant};

use async_wsocket::Message;
use futures_util::SinkExt;
use futures_util::future::join_all;
use mostro_core::node_binding::{Action, KIND_NODE_BINDING, SignedStatement, Statement};
use nostr_sdk::prelude::{
    Client, ClientMessage, Event, Filter, Kind, PublicKey, RelayUrl, StreamExt, SubscriptionId,
    Timestamp,
};
use nostr_sdk::transport::websocket::{
    DefaultWebsocketTransport, WebSocketSink, WebSocketStream, WebSocketTransport,
};
use serde::Deserialize;
use serde_json::Value;

use crate::relay::RELAY_TIMEOUT;

/// How many events one request asks for, and the fewest a relay is taken to give for it when it
/// holds that many. Relays cap their answers at this or above.
const PAGE: usize = 100;

/// The most requests for everything that names a node, to one relay in one look.
const MAX_PAGES: usize = 40;

/// The most events that are taken for one request. More can come than it asked for: what others
/// publish while a relay answers is sent along.
const MAX_ARRIVALS: usize = 10 * PAGE;

/// The longest message that is looked into, in bytes. One with a statement takes about 1,000.
const MAX_MESSAGE: usize = 256 * 1024;

/// How long to wait for a connection to a relay.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the reading of everything that names a node may take, on one relay.
const WALK_TIMEOUT: Duration = Duration::from_secs(60);

/// What a look found.
#[derive(Debug, Clone, Default)]
pub struct Found {
    /// What the node said, binds and revocations alike, in no order. Some may be there twice.
    pub statements: Vec<SignedStatement>,
    /// Whether every relay that answered gave all it holds. If not, a newer statement may be
    /// among what it did not give. A relay that gives nothing at all (down, refusing, too slow)
    /// is left out: what it holds is not known either way.
    pub complete: bool,
}

/// A look at what the relays hold of one node.
pub struct Look<'a> {
    node: &'a str,
    /// The relays that answered.
    relays: Vec<Line>,
}

impl<'a> Look<'a> {
    /// Reads everything the relays of `client` hold that names `node` (66 hex), from all of them at
    /// once. An error when none of them answers.
    pub async fn at(client: &Client, node: &'a str) -> Result<(Self, Found), String> {
        let relays = client.relays().await;
        let reads = relays.into_keys().map(|url| async move {
            let read = read_all(&url, node).await;
            read.map_err(|e| format!("{url}: {e}"))
        });
        let (mut relays, mut found) = (Vec::new(), Vec::new());
        let mut why = "no relays".to_string();
        for read in join_all(reads).await {
            match read {
                Ok((relay, given)) => {
                    relays.push(relay);
                    found.push(given);
                }
                Err(e) => why = e,
            }
        }
        if relays.is_empty() {
            return Err(why);
        }
        Ok((Self { node, relays }, Found::all(found)))
    }

    /// What the relays that answered hold of the node that one of `keys` published. They keep one
    /// event of each key, so one request is enough, whatever others publish. Without a key there
    /// is nothing to ask for.
    pub async fn by(mut self, keys: &[PublicKey]) -> Found {
        if keys.is_empty() {
            return Found::all([]);
        }
        let asked = Asked {
            node: self.node,
            until: None,
            by: keys,
        };
        let relays = self.relays.iter_mut();
        let pages = join_all(relays.map(|relay| relay.ask(&asked, RELAY_TIMEOUT))).await;
        let found = pages.into_iter().map(|page| Found {
            complete: page.cut.is_none() && !page.is_full(),
            statements: page.said,
        });
        Found::all(found)
    }
}

impl Found {
    /// What several relays or requests gave, taken together.
    pub fn all(parts: impl IntoIterator<Item = Found>) -> Self {
        let mut all = Found {
            statements: Vec::new(),
            complete: true,
        };
        for part in parts {
            all.statements.extend(part.statements);
            all.complete &= part.complete;
        }
        all
    }
}

/// Everything that `url` holds and that names `node`, and the connection it came over. An error
/// when the relay gives nothing at all.
async fn read_all(url: &RelayUrl, node: &str) -> Result<(Line, Found), String> {
    let mut relay = Line::to(url).await?;
    let (mut found, mut walk) = (Found::default(), Walk::default());
    let began = Instant::now();
    for n in 0..MAX_PAGES {
        let asked = Asked {
            node,
            until: walk.until,
            by: &[],
        };
        let left = WALK_TIMEOUT.saturating_sub(began.elapsed());
        let page = relay.ask(&asked, left.min(RELAY_TIMEOUT)).await;
        if (n, page.came()) == (0, 0)
            && let Some(why) = page.cut
        {
            return Err(why);
        }
        let ended = walk.step(&page);
        found.statements.extend(page.said);
        if let Some(complete) = ended {
            found.complete = complete;
            break;
        }
    }
    Ok((relay, found))
}

/// The way back in time through what one relay holds, page by page.
///
/// A relay gives its newest events, and [`PAGE`] of them if it holds as many. So fewer than that
/// are all there is. Of a longer answer the hundredth, counted from the newest, tells how far it
/// goes without a gap: whatever else came can only make that one newer. That is so also of what
/// others publish while the relay answers, which it sends along under any date they gave it. An
/// event that may not stand at its own date in the relay's index took the place of one that does,
/// so each of those takes one off the hundred.
///
/// There may be more in the very second that a full page reached, so the next one begins with that
/// second and shows some of it again. If it does not, the relay leaves out the second it is asked
/// to begin with, and nothing tells what else is in there.
///
/// A relay that gives fewer than a hundred when it holds more is found out by something older that
/// comes after what looked like its end. If nothing does, it may have kept something back unnoticed.
#[derive(Debug, Default)]
struct Walk {
    /// The next page begins with this second and goes back from there. The first has no such limit.
    until: Option<u64>,
    /// The page before was full.
    was_full: bool,
    /// The page before looked like the last: the next asks whether anything is older.
    at_end: bool,
}

impl Walk {
    /// Takes in the page that was asked for from [`Walk::until`] back. Once it is settled, says
    /// whether the relay gave all it holds. Until then another page is needed.
    fn step(&mut self, page: &Page) -> Option<bool> {
        let begins = self.until.is_none_or(|until| page.dates.contains(&until));
        if page.cut.is_some()
            || (self.was_full && !begins)
            || (self.at_end && !page.dates.is_empty())
        {
            return Some(false);
        }
        let mut dates = page.dates.clone();
        dates.sort_unstable_by_key(|at| Reverse(*at));
        let full = page.is_full();
        // Everything newer than this has come.
        let reached = if full {
            let places = PAGE.checked_sub(page.astray + 1);
            places.and_then(|places| dates.get(places))
        } else {
            dates.last()
        };
        let Some(&reached) = reached else {
            // Fewer than a page, and none to go on from: that was all.
            return Some(!full);
        };
        self.was_full = full;
        if self.until.is_none_or(|until| reached < until) {
            self.until = Some(reached);
            return None;
        }
        if full {
            // One second has more than a page shows, and nothing tells how much.
            return Some(false);
        }
        self.at_end = true;
        self.until = reached.checked_sub(1);
        // Nothing is older than the start of 1970.
        self.until.is_none().then_some(true)
    }
}

/// What a request asks a relay for: events that name a node.
struct Asked<'a> {
    node: &'a str,
    /// The newest second that is asked for.
    until: Option<u64>,
    /// The keys whose events are asked for, or none for anyone's.
    by: &'a [PublicKey],
}

impl Asked<'_> {
    fn filter(&self) -> Filter {
        let mut filter = Filter::new()
            .kind(Kind::Custom(KIND_NODE_BINDING))
            .identifier(self.node)
            .limit(PAGE);
        if let Some(until) = self.until {
            filter = filter.until(Timestamp::from(until));
        }
        if !self.by.is_empty() {
            filter = filter.authors(self.by.iter().copied());
        }
        filter
    }

    /// The date of `event`, if that is where it stands in the relay's index.
    ///
    /// It may not be for an event that was not asked for. Nor for one with a value that goes on
    /// where the node's key ends: a store that looks for a value with the date right behind it
    /// takes the rest of a longer value for a date (khatru's, on badger).
    fn stands_at(&self, event: &Value) -> Option<u64> {
        let at = event["created_at"].as_u64()?;
        let tags = event["tags"].as_array()?;
        let goes_on = |value: &Value| {
            let value = value.as_str();
            value.is_some_and(|value| value.len() > self.node.len() && value.starts_with(self.node))
        };
        let asked_for = event["kind"] == KIND_NODE_BINDING
            && self.until.is_none_or(|until| at <= until)
            && tags.iter().any(|tag| tag[0] == "d" && tag[1] == self.node);
        let straight = !tags
            .iter()
            .filter_map(Value::as_array)
            .flatten()
            .any(goes_on);
        (asked_for && straight).then_some(at)
    }

    /// What the node itself says in `event`, if it says something.
    ///
    /// A binding needs the word of both keys, so its event must be valid. A revocation is the
    /// node's word alone, and counts whatever became of the event around it. A relay may hold
    /// nothing but a copy that is not valid: some take one with its signature written in another way,
    /// and then have the event already when the owner sends it.
    fn said_in(&self, event: &Value) -> Option<SignedStatement> {
        let tags = event["tags"].as_array()?;
        let value = |name: &str| tags.iter().find(|tag| tag[0] == name)?[1].as_str();
        let signed = SignedStatement {
            statement: Statement::parse(value("statement")?).ok()?,
            node_signature: value("node_sig")?.to_string(),
        };
        if signed.statement.node_pubkey.to_string() != self.node {
            return None;
        }
        match signed.statement.action {
            Action::Revoke => signed.verify().is_ok().then_some(signed),
            Action::Bind => {
                let event = Event::deserialize(event).ok()?;
                let valid = SignedStatement::from_event(&event).ok()?;
                (!event.is_expired()).then_some(valid)
            }
        }
    }
}

/// What came for one request.
#[derive(Debug, Default)]
struct Page {
    /// The dates of the events that stand at them.
    dates: Vec<u64>,
    /// How many more came. They may stand anywhere, or are not to be read.
    astray: usize,
    /// What the node said in any of them.
    said: Vec<SignedStatement>,
    /// Why this is not all the relay gives for the request, if it did not say that it is.
    cut: Option<String>,
}

impl Page {
    /// How many events came.
    fn came(&self) -> usize {
        self.dates.len() + self.astray
    }

    /// Whether the relay may hold more for the request than came.
    fn is_full(&self) -> bool {
        self.came() >= PAGE
    }

    /// Takes in one message that came while request `id` for `asked` was open. True when it says
    /// that the relay has given all it will, an error when it says that there will be nothing more.
    fn take(&mut self, message: &str, id: &str, asked: &Asked<'_>) -> Result<bool, String> {
        let read: Option<Vec<Value>> = (message.len() <= MAX_MESSAGE)
            .then(|| serde_json::from_str(message).ok())
            .flatten();
        let Some(read) = read else {
            // It may have been an event, and then it took a place.
            return self.count(None);
        };
        // Something about no request, or about one before this.
        if read.get(1).and_then(Value::as_str) != Some(id) {
            return Ok(false);
        }
        let about = read.get(2).unwrap_or(&Value::Null);
        match read[0].as_str() {
            Some("EVENT") => {
                self.said.extend(asked.said_in(about));
                self.count(asked.stands_at(about))
            }
            Some("EOSE") => Ok(true),
            Some("CLOSED") => Err(format!("closed: {}", about.as_str().unwrap_or_default())),
            _ => Ok(false),
        }
    }

    /// Counts one more event, which stands at `at` if that is known.
    fn count(&mut self, at: Option<u64>) -> Result<bool, String> {
        match at {
            Some(at) => self.dates.push(at),
            None => self.astray += 1,
        }
        if self.came() > MAX_ARRIVALS {
            return Err("more events than can be taken".into());
        }
        Ok(false)
    }
}

/// A connection to one relay.
struct Line {
    sink: WebSocketSink,
    stream: WebSocketStream,
}

impl Line {
    async fn to(url: &RelayUrl) -> Result<Self, String> {
        let connect = DefaultWebsocketTransport.connect(url.into(), None);
        let (sink, stream) = tokio::time::timeout(CONNECT_TIMEOUT, connect)
            .await
            .map_err(|_| "no connection in time")?
            .map_err(|e| e.to_string())?;
        Ok(Self { sink, stream })
    }

    /// Sends one request and takes what comes for it, for as long as `limit`.
    async fn ask(&mut self, asked: &Asked<'_>, limit: Duration) -> Page {
        let id = SubscriptionId::generate();
        let mut page = Page::default();
        let answer = async {
            let request = ClientMessage::req(id.clone(), [asked.filter()]).as_json();
            let sent = self.sink.send(Message::Text(request)).await;
            sent.map_err(|e| e.to_string())?;
            loop {
                match self.stream.next().await {
                    Some(Ok(Message::Text(text))) => {
                        if page.take(&text, id.as_str(), asked)? {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => return Err("it hung up".into()),
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e.to_string()),
                }
            }
            // A relay keeps a request open for what is published later, and only so many of them.
            // If this does not get through, the next request does not either.
            let close = ClientMessage::close(id.clone()).as_json();
            let _ = self.sink.send(Message::Text(close)).await;
            Ok(())
        };
        page.cut = match tokio::time::timeout(limit, answer).await {
            Ok(ended) => ended.err(),
            Err(_) => Some("timed out".into()),
        };
        page
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use mostro_core::node_binding::Network;
    use nostr_sdk::prelude::{EventBuilder, FinalizeEvent, Keys, Tag};
    use serde_json::json;
    use tokio_tungstenite::tungstenite::Message as Frame;

    use crate::lease::tests::{NOW, Node, secret};

    /// A relay that answers as some do and as the SDK's own test relay does not. It takes what it
    /// is given as it is, valid or not, and has one connection at a time.
    #[derive(Debug, Clone, Default)]
    pub(crate) struct Fake {
        /// What it holds: at what date an event stands in its index, and the event.
        pub(crate) rows: Vec<(u64, String)>,
        /// Leaves out what has expired only when it has cut its answer to the limit.
        pub(crate) cuts_first: bool,
        /// What others publish while it answers, one event for each request in turn.
        pub(crate) meanwhile: Vec<(u64, String)>,
        /// How many requests it answers, if not all. It closes the others.
        pub(crate) answers: Option<usize>,
        /// Everything it was sent.
        pub(crate) heard: Arc<Mutex<Vec<String>>>,
    }

    impl Fake {
        pub(crate) fn holding(rows: Vec<(u64, String)>) -> Self {
            Fake {
                rows,
                ..Fake::default()
            }
        }

        /// Has it answer until the test ends. Gives a client that knows it, and need not be
        /// connected.
        pub(crate) async fn client(self) -> Client {
            knows(&[self.run().await]).await
        }

        /// Has it answer until the test ends, and gives its address.
        async fn run(mut self) -> String {
            let (listener, url) = listener().await;
            tokio::spawn(async move {
                while let Ok((tcp, _)) = listener.accept().await {
                    let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("upgrade");
                    while let Some(Ok(frame)) = ws.next().await {
                        let text = frame.to_text().unwrap_or_default();
                        self.heard.lock().expect("heard").push(text.to_string());
                        for answer in self.answer(text) {
                            // A look may be over before it has read all of it.
                            let _ = ws.send(Frame::text(answer)).await;
                        }
                    }
                }
            });
            url
        }

        fn answer(&mut self, message: &str) -> Vec<String> {
            let read = |text: &str| serde_json::from_str::<Value>(text).unwrap_or_default();
            let message = read(message);
            if message[0] != "REQ" {
                return Vec::new();
            }
            let (id, filter) = (&message[1], &message[2]);
            if let Some(answers) = &mut self.answers {
                if *answers == 0 {
                    return vec![format!(r#"["CLOSED",{id},"error: enough"]"#)];
                }
                *answers -= 1;
            }
            let until = filter["until"].as_u64().unwrap_or(u64::MAX);
            let limit = filter["limit"].as_u64().expect("a limit") as usize;
            let by = filter["authors"].as_array();
            let fits = |(at, event): &&(u64, String)| {
                *at <= until && by.is_none_or(|by| by.contains(&read(event)["pubkey"]))
            };
            self.rows.sort_by_key(|(at, _)| Reverse(*at));
            let mut given: Vec<_> = self.rows.iter().filter(fits).take(limit).cloned().collect();
            if self.cuts_first {
                given.retain(|(_, event)| !event.contains(r#"["expiration","#));
            }
            if !self.meanwhile.is_empty() {
                let new = self.meanwhile.remove(0);
                given.extend(Some(&new).filter(fits).cloned());
                self.rows.push(new);
            }
            let events = given.iter();
            let events = events.map(|(_, event)| format!(r#"["EVENT",{id},{event}]"#));
            events.chain([format!(r#"["EOSE",{id}]"#)]).collect()
        }
    }

    async fn listener() -> (tokio::net::TcpListener, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        (listener, url)
    }

    async fn knows(relays: &[String]) -> Client {
        let client = Client::default();
        for url in relays {
            client.add_relay(url.as_str()).await.expect("relay");
        }
        client
    }

    /// The `n`th node, which runs on its own.
    fn node(n: u8) -> Node {
        Node {
            world: Arc::default(),
            secret: secret(n),
            network: "regtest",
        }
    }

    /// What node `n` says of `key` at `at`, as an event that is still to be signed.
    fn says(n: u8, action: Action, key: &Keys, at: u64) -> EventBuilder {
        node(n).says(action, Network::Regtest, key, at)
    }

    /// The same, signed by `publisher`, as it stands in a relay's index.
    fn row(n: u8, action: Action, key: &Keys, publisher: &Keys, at: u64) -> (u64, String) {
        let event = says(n, action, key, at).finalize(publisher);
        (at, event.expect("sign").as_json())
    }

    /// An event that names `node`, the `n`th of a stranger's. It is not signed: no look checks it.
    pub(crate) fn junk(node: &str, at: u64, n: usize, more: &[[&str; 2]]) -> (u64, String) {
        let tags = [&[["d", node]], more].concat();
        let event = json!({
            "id": format!("{n:064x}"), "pubkey": format!("{n:064x}"), "created_at": at,
            "kind": KIND_NODE_BINDING, "tags": tags, "content": "", "sig": "0".repeat(128),
        });
        (at, event.to_string())
    }

    /// `n` of a stranger's events that name `node`, a second apart from `from` on.
    pub(crate) fn flood(node: &str, from: u64, n: usize, more: &[[&str; 2]]) -> Vec<(u64, String)> {
        (0..n)
            .map(|i| junk(node, from + i as u64, i, more))
            .collect()
    }

    /// The dates and actions of `statements`, each once, oldest first.
    fn dates(statements: &[SignedStatement]) -> Vec<(u64, &'static str)> {
        let said = statements.iter().map(|signed| &signed.statement);
        let mut dates: Vec<_> = said.map(|s| (s.created_at, s.action.as_str())).collect();
        dates.sort_unstable();
        dates.dedup();
        dates
    }

    /// An event of a relay in [`a_walk_to_the_end_has_passed_everything`].
    #[derive(Debug, Clone, Copy)]
    struct Row {
        /// The date at which it stands in the relay's index. At one date they stand in any order,
        /// the same one each time.
        stands: (u64, u64),
        /// The date it bears.
        says: u64,
        /// Whether [`Asked::stands_at`] takes it to stand at the date it bears.
        straight: bool,
        wanted: bool,
    }

    /// Numbers that look random and are the same in every run (xorshift).
    struct Dice(u64);

    impl Dice {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }

        fn of<const N: usize>(&mut self, some: [u64; N]) -> u64 {
            some[self.below(N as u64) as usize]
        }

        /// A stranger's event, which stands before `end`. One in `odd` is known not to stand at its
        /// date, and one in `odd` bears a newer one than where it stands (0 for none at all).
        fn row(&mut self, end: u64, odd: u64) -> Row {
            let stands = self.below(end);
            let mut is_odd = || odd > 0 && self.below(odd) == 0;
            let (astray, newer) = (is_odd(), is_odd());
            Row {
                stands: (stands, self.below(1 << 20)),
                says: stands + u64::from(newer) * self.below(end),
                straight: !astray,
                wanted: false,
            }
        }
    }

    /// Relays of all sorts, with floods in one second or many, with events that stand where they do
    /// not belong, and with others that are published while the relay answers, under any date. Some
    /// leave out the second they are asked to begin with. A walk that says it got to the end has come
    /// past the one event that matters, whatever is around it. On a relay without a flood it does get
    /// to the end.
    #[test]
    fn a_walk_to_the_end_has_passed_everything() {
        let mut dice = Dice(20_261_223);
        let (mut ends, mut open, mut calm_ones) = (0, 0, 0);
        for round in 0..5_000 {
            let seconds = dice.of([1, 2, 5, 40, 1_000]);
            let odd = dice.of([0, 0, 0, 100, 12, 3]);
            let mut rows = Vec::new();
            for _ in 0..dice.of([0, 3, 60, 99, 100, 101, 250, 600]) {
                rows.push(dice.row(seconds, odd));
            }
            rows.push(Row {
                wanted: true,
                ..dice.row(seconds, 0)
            });
            rows.sort_unstable_by_key(|row| Reverse(row.stands));
            let busiest = rows
                .chunk_by(|a, b| a.stands.0 == b.stands.0)
                .map(<[_]>::len);
            let odd_ones = rows.iter().filter(|r| !r.straight || r.says != r.stands.0);
            let crowd = odd_ones.count() + busiest.max().unwrap_or(0);
            // How many it gives for a request of a hundred: some do not go by that.
            let gives = dice.of([100, 100, 150, 500, 2_000]) as usize;
            let meanwhile = dice.of([0, 0, 0, 1, 4]);
            let leaves_out = dice.below(5) == 0;

            let (mut walk, mut seen, mut complete) = (Walk::default(), false, false);
            for _ in 0..MAX_PAGES {
                let until = walk.until.unwrap_or(u64::MAX - 1);
                let fits = |row: &&Row| row.stands.0 < until + u64::from(!leaves_out);
                let mut given: Vec<Row> = rows.iter().filter(fits).take(gives).copied().collect();
                for _ in 0..dice.below(meanwhile + 1) {
                    let new = dice.row(seconds, 3);
                    given.extend(Some(new).filter(|new| fits(&new)));
                    rows.push(new);
                }
                rows.sort_unstable_by_key(|row| Reverse(row.stands));
                seen |= given.iter().any(|row| row.wanted);
                let straight = given.iter().filter(|r| r.straight && r.says <= until);
                let dates: Vec<u64> = straight.map(|row| row.says).collect();
                let page = Page {
                    astray: given.len() - dates.len(),
                    dates,
                    ..Page::default()
                };
                if let Some(ended) = walk.step(&page) {
                    complete = ended;
                    break;
                }
            }
            assert!(seen || !complete, "round {round}: {rows:?}");
            let calm = meanwhile == 0 && crowd <= 60 && (!leaves_out || rows.len() < PAGE);
            assert!(complete || !calm, "round {round}: {rows:?}");
            ends += u32::from(complete);
            open += u32::from(!complete);
            calm_ones += u32::from(calm);
        }
        // There were enough of each to tell.
        let enough = [ends, open, calm_ones].iter().all(|n| *n > 1_000);
        assert!(enough, "{ends} {open} {calm_ones}");
    }

    /// Takes a walk over pages of so many `(date, how many)` and so many events astray: where each
    /// page ended, and whether the walk got to the end, if it is over.
    fn walk(pages: &[(&[(u64, usize)], usize)]) -> (Vec<Option<u64>>, Option<bool>) {
        let (mut walk, mut asked) = (Walk::default(), Vec::new());
        for (dates, astray) in pages {
            asked.push(walk.until);
            let page = Page {
                dates: dates.iter().flat_map(|(at, n)| vec![*at; *n]).collect(),
                astray: *astray,
                ..Page::default()
            };
            if let Some(complete) = walk.step(&page) {
                assert_eq!(asked.len(), pages.len(), "over before the last page");
                return (asked, Some(complete));
            }
        }
        (asked, None)
    }

    #[test]
    fn a_walk_goes_no_further_than_a_page_vouches_for() {
        // Nothing at all, or too little to hide anything: that was all.
        assert_eq!(walk(&[(&[], 0)]), (vec![None], Some(true)));
        assert_eq!(walk(&[(&[], 99)]).1, Some(true));
        assert_eq!(walk(&[(&[], 100)]).1, Some(false));
        // The usual relay: a statement or two and nothing older, also with an event astray.
        for astray in [0, 1] {
            let pages: [(&[_], usize); 3] = [
                (&[(9, 1), (5, 1)], astray),
                (&[(5, 1)], astray),
                (&[], astray),
            ];
            let asked = vec![None, Some(5), Some(4)];
            assert_eq!(walk(&pages), (asked, Some(true)));
        }
        // Nothing is older than that.
        assert_eq!(walk(&[(&[(0, 1)], 0), (&[(0, 1)], 0)]).1, Some(true));

        // A full page goes as far as its hundredth, not to an old event that came with it.
        let far = walk(&[(&[(50, 60), (40, 60), (1, 1)], 0), (&[(40, 60), (1, 2)], 0)]);
        assert_eq!(far, (vec![None, Some(40)], None));
        // Each that may be out of its place takes one off.
        let near = walk(&[(&[(50, 60), (40, 39), (1, 1)], 40), (&[], 0)]);
        assert_eq!(near.0, [None, Some(50)]);
        assert_eq!(walk(&[(&[(50, 99)], 99), (&[], 0)]).0, [None, Some(50)]);
        assert_eq!(walk(&[(&[(50, 99)], 100)]).1, Some(false));

        // What a full page ended with is not there again, so there may be more of it. A page that
        // was not full had it all.
        assert_eq!(walk(&[(&[(50, 100)], 0), (&[(40, 1)], 0)]).1, Some(false));
        assert_eq!(walk(&[(&[(50, 100)], 0), (&[], 0)]).1, Some(false));
        assert_eq!(walk(&[(&[(50, 99)], 0), (&[], 0)]).1, Some(true));

        // More in one second than a page shows. One more that is published meanwhile does not make
        // that the relay's end.
        for first in [&[(50, 100)][..], &[(99, 1), (50, 100)]] {
            assert_eq!(walk(&[(first, 0), (&[(50, 100)], 0)]).1, Some(false));
        }
        // A hundred that could be all of it, and are.
        let all = walk(&[(&[(50, 60), (49, 40)], 0), (&[(49, 40)], 0), (&[], 0)]);
        assert_eq!(all.1, Some(true));

        // A relay that gives five at a time: its second page looks like the last, and is not.
        let five: (&[_], usize) = (&[(50, 5)], 0);
        assert_eq!(walk(&[five, five, (&[(40, 1)], 0)]).1, Some(false));
        let cut = Page {
            cut: Some("timed out".into()),
            ..Page::default()
        };
        assert_eq!(Walk::default().step(&cut), Some(false));
    }

    #[test]
    fn an_event_counts_at_its_date_only_where_that_is_its_place() {
        let node = &node(2).id();
        let stands = |event: &str, until| {
            let asked = Asked {
                node,
                until,
                by: &[],
            };
            asked.stands_at(&serde_json::from_str(event).expect("json"))
        };
        let key = Keys::generate();
        for action in [Action::Bind, Action::Revoke] {
            assert_eq!(stands(&row(2, action, &key, &key, 7).1, None), Some(7));
        }
        let more = [["d", "other"], ["x", node], ["expiration", "1"]];
        let plain = junk(node, 7, 0, &more).1;
        assert_eq!(stands(&plain, None), Some(7));
        assert_eq!(stands(&plain, Some(7)), Some(7));
        assert_eq!(stands(&plain, Some(6)), None, "newer than was asked for");
        // A longer value is found under the node's by a store that does not look where it ends.
        let longer = format!("{node}i");
        for tag in ["d", "x", "anything"] {
            assert_eq!(stands(&junk(node, 7, 0, &[[tag, &longer]]).1, None), None);
        }
        let with = |what: &str, value: Value| {
            let mut event: Value = serde_json::from_str(&plain).expect("json");
            event[what] = value;
            event.to_string()
        };
        for not_so in [
            with("tags", json!([["d", "other"], ["x", node]])),
            with("tags", json!("d")),
            with("kind", json!(1)),
            with("created_at", json!(-7)),
            with("created_at", json!("7")),
            "5".into(),
        ] {
            assert_eq!(stands(&not_so, None), None, "{not_so}");
        }
        // What no event may have, but some relays take, does not matter.
        let odd = with("tags", json!([[], 5, ["d"], ["d", 5], ["d", node]]));
        assert_eq!(stands(&odd, None), Some(7));
    }

    /// A binding counts in a valid event only, a revocation wherever the node's word is found.
    #[test]
    fn the_nodes_word_is_found_in_any_event_that_holds_it() {
        let node = &node(2).id();
        let (key, stranger) = (Keys::generate(), Keys::generate());
        let found = |event: &str| {
            let asked = Asked {
                node,
                until: None,
                by: &[],
            };
            let said = asked.said_in(&serde_json::from_str(event).expect("json"))?;
            Some((said.statement.created_at, said.statement.action))
        };
        // What the node says at 7, in each way an event can be made of it: as it should be, signed by
        // a stranger, expired, and with the id or the signature written in another way, which some
        // relays take and keep.
        let ways = |action| {
            let signed = |event: EventBuilder, by| event.finalize(by).expect("sign").as_json();
            let good = signed(says(2, action, &key, 7), &key);
            let expired = says(2, action, &key, 7).tag(Tag::expiration(Timestamp::from(1)));
            let rewritten = |what: &str| {
                let mut event: Value = serde_json::from_str(&good).expect("json");
                event[what] = json!(format!("0x{}", event[what].as_str().expect("text")));
                event.to_string()
            };
            let others = [
                signed(says(2, action, &key, 7), &stranger),
                signed(expired, &key),
                rewritten("id"),
                rewritten("sig"),
            ];
            (good, others)
        };
        let (good, others) = ways(Action::Bind);
        assert_eq!(found(&good), Some((7, Action::Bind)));
        for not_valid in others {
            assert_eq!(found(&not_valid), None, "{not_valid}");
        }
        let (good, others) = ways(Action::Revoke);
        assert_eq!(found(&good), Some((7, Action::Revoke)));
        for as_well in others {
            assert_eq!(found(&as_well), Some((7, Action::Revoke)), "{as_well}");
        }
        // Not the node's word: a changed one, another node's, or none.
        let changed = good.replace(":7\\n", ":8\\n").replace(":7\"", ":8\"");
        assert_ne!(changed, good);
        let another = row(3, Action::Revoke, &key, &key, 7).1;
        for not_its_word in [changed, another, junk(node, 7, 0, &[]).1, "5".into()] {
            assert_eq!(found(&not_its_word), None, "{not_its_word}");
        }
    }

    #[test]
    fn a_page_takes_what_comes_for_its_own_request() {
        let node = &node(2).id();
        let asked = Asked {
            node,
            until: Some(NOW),
            by: &[],
        };
        let mut page = Page::default();
        let mut take = |message: &str| page.take(message, "ours", &asked);
        let event = junk(node, 7, 0, &[]).1;
        for of_no_matter in [
            format!(r#"["EVENT","theirs",{event}]"#),
            r#"["EOSE","theirs"]"#.into(),
            r#"["CLOSED","theirs","error: no"]"#.into(),
            r#"["NOTICE","ours"]"#.into(),
            r#"["AUTH","a challenge"]"#.into(),
            r#"["COUNT","ours",{"count":5}]"#.into(),
            "[]".into(),
        ] {
            assert_eq!(take(&of_no_matter), Ok(false), "{of_no_matter}");
        }
        let spaced = format!(r#" [ "EVENT" , "ours" , {event} ] "#);
        assert_eq!(take(&spaced), Ok(false));
        // Not to be read, or not in full: each may have been an event for this request.
        let long = junk(node, 7, 0, &[["x", &"y".repeat(MAX_MESSAGE)]]).1;
        for astray in [
            r#"["EVENT","ours",{"content":"\ud800"}]"#.into(),
            r#"["EVENT","ours"]"#.into(),
            "EVENT".into(),
            format!(r#"["EVENT","ours",{long}]"#),
        ] {
            assert_eq!(take(&astray), Ok(false));
        }
        assert_eq!(take(r#"["EOSE","ours"]"#), Ok(true));
        let closed = take(r#"["CLOSED","ours","auth-required: log in"]"#);
        assert!(closed.expect_err("over").contains("log in"));
        assert_eq!((&page.dates[..], page.astray), (&[7][..], 4));

        // It does not take more than it can.
        let event = format!(r#"["EVENT","ours",{event}]"#);
        for _ in 5..MAX_ARRIVALS {
            assert_eq!(page.take(&event, "ours", &asked), Ok(false));
        }
        assert!(page.take(&event, "ours", &asked).is_err());
    }

    /// The usual relay takes three requests, and one more for what a key published. Each is closed
    /// when it is answered: relays keep only so many open.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_look_reads_a_relay_to_its_end_and_asks_by_key() {
        let (node, key, stranger) = (node(2).id(), Keys::generate(), Keys::generate());
        let fake = Fake::holding(vec![
            row(2, Action::Bind, &key, &key, NOW - 60),
            row(2, Action::Revoke, &key, &stranger, NOW - 30),
            // Of another node, as from a relay that does not go by all it is asked.
            row(3, Action::Revoke, &key, &stranger, NOW - 20),
        ]);
        let heard = fake.heard.clone();
        let (look, found) = Look::at(&fake.client().await, &node).await.expect("read");
        let both = [(NOW - 60, "bind"), (NOW - 30, "revoke")];
        assert_eq!(
            (&dates(&found.statements)[..], found.complete),
            (&both[..], true)
        );
        let by_key = look.by(&[key.public_key()]).await;
        assert_eq!(
            (&dates(&by_key.statements)[..], by_key.complete),
            (&both[..1], true)
        );
        // The relay reads the last of it after the look is over.
        let all_of_it = async {
            loop {
                let heard = heard.lock().expect("heard").clone();
                if heard.len() >= 8 {
                    break heard;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let heard = tokio::time::timeout(Duration::from_secs(20), all_of_it).await;
        let heard = heard.expect("a request was left open");
        let asked =
            |n: usize| heard[2 * n].contains(&format!(r#""authors":["{}"]"#, key.public_key()));
        assert_eq!(
            (heard.len(), [0, 1, 2, 3].map(asked)),
            (8, [false, false, false, true])
        );
        assert!(
            heard
                .iter()
                .skip(1)
                .step_by(2)
                .all(|m| m.starts_with(r#"["CLOSE""#))
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_relay_that_gives_nothing_is_left_out_and_one_that_stops_is_not() {
        let (node, key) = (node(2).id(), Keys::generate());
        let answers = async |answers| {
            let mut fake = Fake::holding(vec![row(2, Action::Bind, &key, &key, NOW - 60)]);
            fake.answers = answers;
            fake.run().await
        };
        // Nothing listens there any more.
        let down = listener().await.1;
        let nobody = knows(&[down.clone(), answers(Some(0)).await]).await;
        assert!(Look::at(&nobody, &node).await.is_err());
        assert!(Look::at(&Client::default(), &node).await.is_err());
        let one = knows(&[down, answers(Some(0)).await, answers(None).await]).await;
        let (look, found) = Look::at(&one, &node).await.expect("read");
        assert_eq!((look.relays.len(), found.complete), (1, true));
        assert_eq!(dates(&found.statements), [(NOW - 60, "bind")]);

        // One that has begun to answer may hold what it does not get to say.
        for n in [1, 2] {
            let both = knows(&[answers(Some(n)).await, answers(None).await]).await;
            let (look, found) = Look::at(&both, &node).await.expect("read");
            assert_eq!((look.relays.len(), found.complete), (2, false));
            assert_eq!(dates(&found.statements), [(NOW - 60, "bind")]);
        }
        let stops = knows(&[answers(Some(3)).await]).await;
        let (look, found) = Look::at(&stops, &node).await.expect("read");
        assert!(found.complete);
        assert!(!look.by(&[key.public_key()]).await.complete);
    }

    /// Whatever strangers put in front of a revocation, and however a relay hands it out: a look that
    /// does not find the revocation does not say that it read everything.
    #[tokio::test(flavor = "multi_thread")]
    async fn strangers_events_never_pass_for_the_end() {
        let (node, key, stranger) = (node(2).id(), Keys::generate(), Keys::generate());
        let (bound, revoked) = (NOW - 6_000, NOW - 5_000);
        // A look at a relay that holds a binding, a revocation and what strangers published: whether
        // it found the revocation, and whether it says that this was all.
        let look = async |strangers: Vec<(u64, String)>, meanwhile: Vec<(u64, String)>| {
            let mut fake = Fake::holding(strangers);
            fake.rows.extend([
                row(2, Action::Bind, &key, &key, bound),
                row(2, Action::Revoke, &key, &stranger, revoked),
            ]);
            fake.meanwhile = meanwhile;
            let (_, found) = Look::at(&fake.client().await, &node).await.expect("read");
            let there = dates(&found.statements).contains(&(revoked, "revoke"));
            (there, found.complete)
        };
        let longer = format!("{node}i");
        let since = |n, more: &[_]| flood(&node, revoked + 1, n, more);

        // Many events are read past, expired or not, and some that may stand anywhere.
        assert_eq!(look(since(1_500, &[]), vec![]).await, (true, true));
        let expired = since(1_500, &[["expiration", "1"]]);
        assert_eq!(look(expired, vec![]).await, (true, true));
        assert_eq!(
            look(since(50, &[["x", &longer]]), vec![]).await,
            (true, true)
        );
        // One dated before the revocation comes with the first page: it stands at the top of the
        // relay's index, or is published just then.
        let old = junk(&node, bound + 1, 5_000, &[["d", &longer]]).1;
        let on_top = [since(1_500, &[]), vec![(u64::MAX, old)]].concat();
        assert_eq!(look(on_top, vec![]).await, (true, true));
        let old = |n| junk(&node, bound + 1, n, &[]);
        let meanwhile = (5_000..5_003).map(old).collect();
        assert_eq!(look(since(1_500, &[]), meanwhile).await, (true, true));
        // One that cannot be read, or that was not asked for.
        let (plain, elsewhere) = (junk(&node, NOW, 0, &[]).1, junk("5", NOW, 0, &[]).1);
        for odd in [
            plain.replace(r#""id":""#, r#""id":"0x"#),
            plain.replace(r#""tags":["#, r#""tags":[[],"#),
            r#"{"content":"\ud800"}"#.into(),
            elsewhere,
        ] {
            assert_eq!(look(vec![(NOW, odd)], vec![]).await, (true, true));
        }

        // More in one second than the relay shows, also with one that is published just then. More
        // than a look goes through.
        let crowd: Vec<_> = (0..100).map(|n| junk(&node, revoked + 1, n, &[])).collect();
        assert_eq!(look(crowd.clone(), vec![]).await, (false, false));
        let new = vec![junk(&node, NOW, 5_000, &[])];
        assert_eq!(look(crowd, new).await, (false, false));
        let too_many = since(MAX_PAGES * PAGE, &[]);
        assert_eq!(look(too_many, vec![]).await, (false, false));
    }

    /// What a key published is one event. When a relay gives as many as it may, it does not go by
    /// what it is asked, and may hold more.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_answer_for_a_key_proves_nothing() {
        let (node, key) = (node(2).id(), Keys::generate());
        for (n, complete) in [(98, true), (99, false)] {
            let mut rows = flood(&node, NOW, n, &[]);
            for (_, event) in &mut rows {
                let mut by_key: Value = serde_json::from_str(event).expect("json");
                by_key["pubkey"] = json!(key.public_key().to_hex());
                *event = by_key.to_string();
            }
            rows.push(row(2, Action::Bind, &key, &key, NOW - 60));
            let client = Fake::holding(rows).client().await;
            let (look, _) = Look::at(&client, &node).await.expect("read");
            assert_eq!(look.by(&[key.public_key()]).await.complete, complete, "{n}");
        }
    }

    /// A relay that does not finish its answer is not waited for longer than was said.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_without_an_end_is_cut() {
        let (listener, url) = listener().await;
        let node = node(2).id();
        let (at, event) = junk(&node, NOW, 1, &[]);
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("upgrade");
            while let Some(Ok(frame)) = ws.next().await {
                let request = frame.to_text().expect("text");
                let request: Value = serde_json::from_str(request).expect("json");
                let answer = format!(r#"["EVENT",{},{event}]"#, request[1]);
                ws.send(Frame::text(answer)).await.expect("send");
            }
        });
        let url = RelayUrl::parse(&url).expect("url");
        let mut relay = Line::to(&url).await.expect("connect");
        let asked = Asked {
            node: &node,
            until: None,
            by: &[],
        };
        let page = relay.ask(&asked, Duration::from_millis(500)).await;
        let cut = page.cut.as_deref();
        assert_eq!((&page.dates[..], cut), (&[at][..], Some("timed out")));
    }
}
