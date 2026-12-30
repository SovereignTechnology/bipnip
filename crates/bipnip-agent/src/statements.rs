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
//!   keep a look from getting there. Then it says so, except on a relay whose short or empty
//!   answers look like its end (`docs/decisions/0004-node-binding-and-privacy.md`).
//! - It asks for **what each Nostr key it is given published** ([`Look::by`]). Nobody else's
//!   events are in that answer, so nobody else can put anything in front of it. A revocation is
//!   usually there: published under the key the node was bound to, it takes the binding's place.
//!
//! A look has connections of its own and goes by all that comes over them. The SDK's client drops
//! some events without a word: those that have expired, that do not parse, or that come too fast.
//! A page of nothing else would pass for an empty one, which is how a relay says that it holds
//! nothing more. Of what comes only a node's own word is kept: this node's, or of any that a key
//! published when it is asked for all of that. So a flood takes no memory.

use std::cmp::Reverse;
use std::time::{Duration, Instant};

use async_wsocket::Message;
use futures_util::SinkExt;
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
use tokio::task::JoinSet;

use crate::relay::RELAY_TIMEOUT;

/// How many events one request asks for, and the fewest a relay is taken to give for it when it
/// holds that many: relays are taken to cap their answers at this or above.
const PAGE: usize = 100;

/// The most pages of what names a node that are read from one relay in one look.
const MAX_PAGES: usize = 40;

/// The most messages that are taken for one request, whatever they are. More events can come than
/// it asked for: what others publish while a relay answers is sent along.
const MAX_ARRIVALS: usize = 10 * PAGE;

/// The longest message that is looked into, in bytes. One with a statement takes about 1,000.
const MAX_MESSAGE: usize = 256 * 1024;

/// How long to wait for a connection to a relay.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the reading of everything that names a node may take, on one relay.
const WALK_TIMEOUT: Duration = Duration::from_secs(60);

/// What a look found.
#[derive(Debug, Clone)]
pub struct Found {
    /// What the node said, binds and revocations alike, in no order. Some may be there twice, and
    /// what other nodes said of a key that was asked for is there as well ([`Look::by`]).
    said: Vec<Saying>,
    /// Why this may not be all, if it may not: a relay that answered did not give all it holds,
    /// and a newer statement may be in the rest. A relay that gives nothing at all (down,
    /// refusing, too slow) is left out: what it holds is not known either way.
    pub missing: Option<String>,
}

/// What a node said in one event, and the last second in which that counts, if there is one.
type Saying = (SignedStatement, Option<Timestamp>);

/// A look at what the relays hold of one node.
pub struct Look {
    node: String,
    /// The relays that answered.
    relays: Vec<Line>,
}

impl Look {
    /// Reads everything the relays of `client` hold that names `node` (66 hex), from all of them at
    /// once. An error when none of them answers, or when the reading of one breaks down.
    pub async fn at(client: &Client, node: &str) -> Result<(Self, Found), String> {
        let relays = client.relays().await;
        let reads = relays
            .into_keys()
            .map(|url| read_all(url, node.to_string()));
        let (mut relays, mut found) = (Vec::new(), Vec::new());
        let mut why = "no relays".to_string();
        for read in side_by_side(reads).await? {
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
        let node = node.to_string();
        Ok((Self { node, relays }, Found::all(found)))
    }

    /// What the relays that answered hold of the node that `keys` published, and what they gave of
    /// other nodes with it: a key may have been bound to another one since. A relay keeps one
    /// event of each key under the node's own name, so whatever others publish, that is not too
    /// much for one answer. Only the key's holder can publish more that names the node, and then
    /// the answer is full and does not pass for all. Each key is asked for by itself, or what the
    /// holder of an old one published could stand in front of what today's did. Without a key
    /// there is nothing to ask for.
    pub async fn by(self, keys: &[PublicKey]) -> Found {
        if keys.is_empty() {
            return Found::all([]);
        }
        let Self { node, relays } = self;
        let relays = relays.into_iter();
        let reads = relays.map(|relay| relay.published(node.clone(), keys.to_vec()));
        match side_by_side(reads).await {
            Ok(found) => Found::all(found),
            Err(why) => Found {
                said: Vec::new(),
                missing: Some(why),
            },
        }
    }
}

impl Found {
    /// What several relays or requests gave, taken together.
    pub fn all(parts: impl IntoIterator<Item = Found>) -> Self {
        let mut all = Found {
            said: Vec::new(),
            missing: None,
        };
        for part in parts {
            all.said.extend(part.said);
            all.missing = all.missing.or(part.missing);
        }
        all
    }

    /// What of it counts at `now` (unix seconds): all but the bindings whose events have expired.
    /// A look goes on after it has read one, so this is to be asked when it is over.
    pub fn statements(&self, now: u64) -> Vec<SignedStatement> {
        let counts = |last: &Option<Timestamp>| last.is_none_or(|last| now <= last.as_secs());
        let counting = self.said.iter().filter(|(_, last)| counts(last));
        counting.map(|(signed, _)| signed.clone()).collect()
    }
}

/// What each of `reads` gives, in no order. An error when one of them breaks down.
///
/// Each is a task of its own. The runtime lets a task take only so much from its connections
/// before it must make way, so in one task for all of them a relay that sends without end would
/// keep the others from being read until their time is up.
async fn side_by_side<T: Send + 'static>(
    reads: impl Iterator<Item = impl Future<Output = T> + Send + 'static>,
) -> Result<Vec<T>, String> {
    let mut tasks: JoinSet<T> = reads.collect();
    let mut given = Vec::new();
    while let Some(read) = tasks.join_next().await {
        given.push(read.map_err(|_| "the reading of a relay broke down")?);
    }
    Ok(given)
}

/// Everything that `url` holds and that names `node`, and the connection it came over. An error
/// when the relay gives nothing at all.
async fn read_all(url: RelayUrl, node: String) -> Result<(Line, Found), String> {
    let mut relay = Line::to(url).await?;
    let (mut said, mut walk) = (Vec::new(), Walk::default());
    // Until the walk has come to the end.
    let mut missing = Some(relay.blame("more than can be read names the node"));
    let began = Instant::now();
    for n in 0..MAX_PAGES {
        let asked = Asked {
            node: &node,
            until: walk.until,
            by: None,
            named: true,
        };
        let left = WALK_TIMEOUT.saturating_sub(began.elapsed());
        let page = relay.ask(&asked, left.min(RELAY_TIMEOUT)).await;
        if (n, page.came()) == (0, 0)
            && let Some(why) = page.cut
        {
            return Err(relay.blame(&why));
        }
        let ended = walk.step(&page);
        said.extend(page.said);
        if let Some(complete) = ended {
            let why = page
                .cut
                .as_deref()
                .unwrap_or("it did not give all it holds");
            missing = (!complete).then(|| relay.blame(why));
            break;
        }
    }
    Ok((relay, Found { said, missing }))
}

/// The way back in time through what one relay holds, page by page.
///
/// A relay gives its newest events, and [`PAGE`] of them if it holds as many. So fewer than that
/// are all there is. Of a longer answer the hundredth, counted from the newest, tells how far it
/// goes without a gap: whatever else came can only make that one newer. That is so also of what
/// others publish while the relay answers, which it sends along under any date they gave it. An
/// event that may stand above its own date in the relay's index took the place of one that does
/// not ([`Asked::stands_at`]), so each of those takes one off the hundred.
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

/// What a request asks a relay for: events that name a node, or all that a key said of its nodes.
struct Asked<'a> {
    node: &'a str,
    /// The newest second that is asked for.
    until: Option<u64>,
    /// The key whose events are asked for, or none for anyone's.
    by: Option<PublicKey>,
    /// Whether the relay is told which node.
    named: bool,
}

impl Asked<'_> {
    fn filter(&self) -> Filter {
        let mut filter = Filter::new()
            .kind(Kind::Custom(KIND_NODE_BINDING))
            .limit(PAGE);
        if self.named {
            filter = filter.identifier(self.node);
        }
        if let Some(until) = self.until {
            filter = filter.until(Timestamp::from(until));
        }
        if let Some(key) = self.by {
            filter = filter.author(key);
        }
        filter
    }

    /// The date of `event`, if it stands there in the relay's index, or below.
    ///
    /// It may stand above it when it was not asked for. Also when it has a value that goes on
    /// where the node's key ends, or that ends a little before the key does: in some indexes a
    /// value, the date and the event's number stand one behind the other, with nothing to tell
    /// where the value ends.
    fn stands_at(&self, event: &Value) -> Option<u64> {
        /// How long a date and a number are together there, in bytes.
        const BEHIND: usize = 4 + 4;
        let at = event["created_at"].as_u64()?;
        let tags = event["tags"].as_array()?;
        let mistaken = |value: &Value| {
            value.as_str().is_some_and(|value| {
                value != self.node
                    && value.len() + BEHIND >= self.node.len()
                    && (value.starts_with(self.node) || self.node.starts_with(value))
            })
        };
        let asked_for = event["kind"] == KIND_NODE_BINDING
            && self.until.is_none_or(|until| at <= until)
            && tags.iter().any(|tag| tag[0] == "d" && tag[1] == self.node);
        let straight = !tags
            .iter()
            .filter_map(Value::as_array)
            .flatten()
            .any(mistaken);
        (asked_for && straight).then_some(at)
    }

    /// What the node itself says in `event`, if it says something. Any node, when the relay is not
    /// told which.
    ///
    /// A binding needs the word of both keys, so its event must be valid, and it counts until that
    /// expires. A revocation is the node's word alone, and counts whatever became of the event
    /// around it. A relay may hold nothing but a copy that is not valid: some take one with its
    /// signature written in another way, and then have the event already when the owner sends it.
    fn said_in(&self, event: &Value) -> Option<Saying> {
        let tags = event["tags"].as_array()?;
        let value = |name: &str| tags.iter().find(|tag| tag[0] == name)?[1].as_str();
        let signed = SignedStatement {
            statement: Statement::parse(value("statement")?).ok()?,
            node_signature: value("node_sig")?.to_string(),
        };
        if self.named && signed.statement.node_pubkey.to_string() != self.node {
            return None;
        }
        match signed.statement.action {
            Action::Revoke => signed.verify().is_ok().then_some((signed, None)),
            Action::Bind => {
                let event = Event::deserialize(event).ok()?;
                let valid = SignedStatement::from_event(&event).ok()?;
                Some((valid, event.tags.expiration()))
            }
        }
    }
}

/// What came for one request.
#[derive(Debug, Default)]
struct Page {
    /// The dates of the events that stand at them, or below.
    dates: Vec<u64>,
    /// How many more came. They may stand anywhere, or are not to be read.
    astray: usize,
    /// What the node said in any of them.
    said: Vec<Saying>,
    /// What the relay let us know meanwhile, the last of it.
    notice: Option<String>,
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

    /// Whether the relay says that it holds nothing for the request.
    fn holds_nothing(&self) -> bool {
        self.came() == 0 && self.cut.is_none()
    }

    /// Takes in one message that came while request `id` for `asked` was open. True when it says
    /// that the relay has given all it will, an error when it says that there will be nothing more.
    fn take(&mut self, message: &str, id: &str, asked: &Asked<'_>) -> Result<bool, String> {
        let read: Option<Vec<Value>> = (message.len() <= MAX_MESSAGE)
            .then(|| serde_json::from_str(message).ok())
            .flatten();
        let Some(read) = read else {
            // It may have been an event, and then it took a place.
            self.astray += 1;
            return Ok(false);
        };
        let text = |n: usize| read.get(n).and_then(Value::as_str);
        if text(0) == Some("NOTICE") {
            self.notice = Some(format!("notice: {}", shown(text(1))));
            return Ok(false);
        }
        // Something about no request, or about one before this.
        if text(1) != Some(id) {
            return Ok(false);
        }
        match text(0) {
            Some("EVENT") => {
                let event = read.get(2).unwrap_or(&Value::Null);
                self.said.extend(asked.said_in(event));
                match asked.stands_at(event) {
                    Some(at) => self.dates.push(at),
                    None => self.astray += 1,
                }
                Ok(false)
            }
            Some("EOSE") => Ok(true),
            Some("CLOSED") => Err(format!("closed: {}", shown(text(2)))),
            _ => Ok(false),
        }
    }
}

/// What a relay says, so far as it can be shown where the agent runs: printable, and not too long.
fn shown(text: Option<&str>) -> String {
    let text = text.unwrap_or_default().chars();
    let printable = text.filter(|c| c.is_ascii_graphic() || *c == ' ');
    printable.take(100).collect()
}

/// A connection to one relay.
struct Line {
    url: RelayUrl,
    sink: WebSocketSink,
    stream: WebSocketStream,
}

impl Line {
    async fn to(url: RelayUrl) -> Result<Self, String> {
        let connect = DefaultWebsocketTransport.connect((&url).into(), None);
        match tokio::time::timeout(CONNECT_TIMEOUT, connect).await {
            Ok(Ok((sink, stream))) => Ok(Self { url, sink, stream }),
            Ok(Err(e)) => Err(format!("{url}: {e}")),
            Err(_) => Err(format!("{url}: no connection in time")),
        }
    }

    /// `why` something is missing, and that it is this relay's doing.
    fn blame(&self, why: &str) -> String {
        format!("{}: {why}", self.url)
    }

    /// What the relay holds of `node` that each of `keys` published. Together they may take as long
    /// as one request may elsewhere. It ends with the first that is not answered in full.
    ///
    /// Each key is asked for with the node's name and without it, since either answer can miss
    /// something. The search by name of some relays can end before it has come to all they hold.
    /// Without the name, what the key said of other nodes comes as well, and that may be more than a
    /// relay gives at once. That is no reason to wait: only the key's holder can bring it about, who
    /// can as well take back what the key published.
    async fn published(mut self, node: String, keys: Vec<PublicKey>) -> Found {
        let mut found = Found::all([]);
        let began = Instant::now();
        for (key, named) in keys.iter().flat_map(|key| [(key, true), (key, false)]) {
            let asked = Asked {
                node: &node,
                until: None,
                by: Some(*key),
                named,
            };
            let left = RELAY_TIMEOUT.saturating_sub(began.elapsed());
            let page = self.ask(&asked, left).await;
            let more = (named && page.is_full())
                .then_some("it may hold more of what one key published than it gave");
            let short = page.cut.as_deref().or(more);
            found.missing = short.map(|why| self.blame(why));
            found.said.extend(page.said);
            if found.missing.is_some() {
                break;
            }
        }
        found
    }

    /// Asks for something and takes what comes, for as long as `limit`.
    ///
    /// Some relays let us know with a notice that their store failed, and then say that this was
    /// all, as if they held nothing. So nothing with a notice is asked for once more, and the same
    /// again is no answer.
    async fn ask(&mut self, asked: &Asked<'_>, limit: Duration) -> Page {
        let began = Instant::now();
        let mut page = self.request(asked, limit).await;
        if page.holds_nothing() && page.notice.is_some() {
            let left = limit.saturating_sub(began.elapsed());
            page = self.request(asked, left).await;
            if page.holds_nothing() {
                page.cut = page.notice.take();
            }
        }
        page
    }

    /// Sends one request and takes what comes for it, for as long as `limit`.
    async fn request(&mut self, asked: &Asked<'_>, limit: Duration) -> Page {
        let id = SubscriptionId::generate();
        let mut page = Page::default();
        let answer = async {
            let request = ClientMessage::req(id.clone(), [asked.filter()]).as_json();
            let sent = self.sink.send(Message::Text(request)).await;
            sent.map_err(|e| e.to_string())?;
            for _ in 0..MAX_ARRIVALS {
                match self.stream.next().await {
                    Some(Ok(Message::Text(text))) => {
                        if page.take(&text, id.as_str(), asked)? {
                            // A relay keeps a request open for what is published later, and only
                            // so many of them. If this does not get through, the next request does
                            // not either.
                            let close = ClientMessage::close(id.clone()).as_json();
                            let _ = self.sink.send(Message::Text(close)).await;
                            return Ok(());
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => return Err("it hung up".into()),
                    // This counts as well: a ping is answered, and the answers to a relay that
                    // does not take them stay with us.
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e.to_string()),
                }
            }
            Err("more came than can be taken".to_string())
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
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use mostro_core::node_binding::Network;
    use nostr_sdk::prelude::{EventBuilder, FinalizeEvent, Keys, Tag};
    use serde_json::json;
    use tokio::task::coop::consume_budget;
    use tokio_tungstenite::tungstenite::Message as Frame;

    use crate::lease::tests::{NOW, Node, secret};

    /// How a [`Fake`] answers a request.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Way {
        /// With what fits, and says that this was all.
        Well,
        /// With what fits, and closes the request.
        BreaksOff,
        /// It closes the request.
        Refuses,
        /// It closes the connection.
        HangsUp,
        /// It gives notice that its store failed, and says that this was all.
        Fails,
        /// With what fits, a notice, and says that this was all: one of several stores failed, or
        /// it lets everyone know of something.
        Warns,
    }

    /// What a [`Fake`] finds for a request that names a node.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(crate) enum Finds {
        /// Also what names another, as a relay that does not go by all it is asked.
        #[default]
        Anything,
        /// What names it.
        Its,
        /// Nothing, as if its search had come to the end.
        Nothing,
    }

    /// A relay that answers as some do and as the SDK's own test relay does not. It takes what it
    /// is given as it is, valid or not, and has one connection at a time.
    #[derive(Debug, Clone, Default)]
    pub(crate) struct Fake {
        /// What it holds: at what date an event stands in its index, and the event.
        pub(crate) rows: Vec<(u64, String)>,
        pub(crate) finds: Finds,
        /// Leaves out what has expired only when it has cut its answer to the limit.
        pub(crate) cuts_first: bool,
        /// How long it takes to answer when it is asked for what a key published.
        pub(crate) slow: Duration,
        /// What others publish while it answers, one event for each request in turn.
        pub(crate) meanwhile: Vec<(u64, String)>,
        /// How it answers each request in turn. The last way is also how it answers all that
        /// follow; without any it answers all of them well.
        pub(crate) ways: Vec<Way>,
        /// Overrides how it answers requests that name authors.
        pub(crate) author_way: Option<Way>,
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
        pub(crate) async fn run(mut self) -> String {
            let (listener, url) = listener().await;
            tokio::spawn(async move {
                while let Ok((tcp, _)) = listener.accept().await {
                    let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("upgrade");
                    while let Some(Ok(frame)) = ws.next().await {
                        let text = frame.to_text().unwrap_or_default();
                        self.heard.lock().expect("heard").push(text.to_string());
                        if text.contains(r#""authors""#) {
                            tokio::time::sleep(self.slow).await;
                        }
                        let Some(answers) = self.answer(text) else {
                            let _ = ws.close(None).await;
                            break;
                        };
                        for answer in answers {
                            // A look may be over before it has read all of it.
                            let _ = ws.send(Frame::text(answer)).await;
                        }
                    }
                }
            });
            url
        }

        /// What it sends for `message`, or nothing when it hangs up.
        fn answer(&mut self, message: &str) -> Option<Vec<String>> {
            let read = |text: &str| serde_json::from_str::<Value>(text).unwrap_or_default();
            let message = read(message);
            if message[0] != "REQ" {
                return Some(Vec::new());
            }
            let (id, filter) = (&message[1], &message[2]);
            let by = filter["authors"].as_array();
            let way = if let Some(way) = self.author_way.filter(|_| by.is_some()) {
                way
            } else {
                match self.ways[..] {
                    [] => Way::Well,
                    [last] => last,
                    _ => self.ways.remove(0),
                }
            };
            let all = format!(r#"["EOSE",{id}]"#);
            let closed = format!(r#"["CLOSED",{id},"error: enough"]"#);
            let notice = r#"["NOTICE","no disk"]"#.to_string();
            let end = match way {
                Way::Well => vec![all],
                Way::BreaksOff => vec![closed],
                Way::Refuses => return Some(vec![closed]),
                Way::HangsUp => return None,
                Way::Fails => return Some(vec![notice, all]),
                Way::Warns => vec![notice, all],
            };
            let until = filter["until"].as_u64().unwrap_or(u64::MAX);
            let limit = filter["limit"].as_u64().map_or(usize::MAX, |n| n as usize);
            let named = filter["#d"].as_array();
            let finds = self.finds;
            let fits = |(at, event): &&(u64, String)| {
                let event = read(event);
                let its = named.is_none_or(|named| match finds {
                    Finds::Anything => true,
                    Finds::Its => named.contains(&event["tags"][0][1]),
                    Finds::Nothing => false,
                });
                *at <= until && its && by.is_none_or(|by| by.contains(&event["pubkey"]))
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
            Some(events.chain(end).collect())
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

    /// The same events as if `key` had published them.
    pub(crate) fn by(key: &Keys, mut rows: Vec<(u64, String)>) -> Vec<(u64, String)> {
        for (_, event) in &mut rows {
            let mut its: Value = serde_json::from_str(event).expect("json");
            its["pubkey"] = json!(key.public_key().to_hex());
            *event = its.to_string();
        }
        rows
    }

    /// The dates and actions of what a node `said`, each once, oldest first.
    fn dates(said: &[Saying]) -> Vec<(u64, &'static str)> {
        let said = said.iter().map(|(signed, _)| &signed.statement);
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
                // Where that second is left out, an event that bears its date and stands below it
                // would pass for a part of it. No relay is known to have both, so none has here:
                // such an event counts as one astray.
                let passes = |r: &Row| leaves_out && r.says == until && r.stands.0 < until;
                let straight = given.iter();
                let straight = straight.filter(|r| r.straight && r.says <= until && !passes(r));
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
                by: None,
                named: true,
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
        // A longer value is found under the node's by a store that does not look where it ends. So
        // is a shorter one, when the date and the number behind it go on as the node's key does.
        for value in [&format!("{node}i"), &node[..65], &node[..63], &node[..58]] {
            for tag in ["d", "x", "anything"] {
                let event = junk(node, 7, 0, &[[tag, value]]).1;
                assert_eq!(stands(&event, None), None, "{tag} {value}");
            }
        }
        for value in ["", &node[..57], &node[1..]] {
            assert_eq!(stands(&junk(node, 7, 0, &[["d", value]]).1, None), Some(7));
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

    /// A binding counts in a valid event only, and until that expires; a revocation wherever the
    /// node's word is found.
    #[test]
    fn the_nodes_word_is_found_in_any_event_that_holds_it() {
        let node = &node(2).id();
        let (key, stranger) = (Keys::generate(), Keys::generate());
        let found_at = |now, event: &str| {
            let asked = Asked {
                node,
                until: None,
                by: None,
                named: true,
            };
            let said = asked.said_in(&serde_json::from_str(event).expect("json"));
            let found = Found {
                said: said.into_iter().collect(),
                missing: None,
            };
            let counts = found.statements(now);
            let said = &counts.first()?.statement;
            Some((said.created_at, said.action))
        };
        let found = |event: &str| found_at(NOW, event);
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
        // The last second of an event is the one it bears.
        for (action, after) in [(Action::Bind, None), (Action::Revoke, Some(7))] {
            let lasts = says(2, action, &key, 7).tag(Tag::expiration(Timestamp::from(NOW)));
            let lasts = lasts.finalize(&key).expect("sign").as_json();
            assert_eq!(found(&lasts), Some((7, action)));
            assert_eq!(found_at(NOW + 1, &lasts), after.map(|at| (at, action)));
        }
        // Not the node's word: a changed one, another node's, or none.
        let changed = good.replace(":7\\n", ":8\\n").replace(":7\"", ":8\"");
        assert_ne!(changed, good);
        let another = row(3, Action::Revoke, &key, &key, 7).1;
        for not_its_word in [changed, another, junk(node, 7, 0, &[]).1, "5".into()] {
            assert_eq!(found(&not_its_word), None, "{not_its_word}");
        }
        // Another node's counts where the relay is not told which one is meant.
        let any = Asked {
            node,
            until: None,
            by: Some(key.public_key()),
            named: false,
        };
        let another = row(3, Action::Bind, &key, &key, 7).1;
        let said = any.said_in(&serde_json::from_str(&another).expect("json"));
        assert_eq!(dates(&said.into_iter().collect::<Vec<_>>()), [(7, "bind")]);
    }

    #[test]
    fn a_page_takes_what_comes_for_its_own_request() {
        let node = &node(2).id();
        let asked = Asked {
            node,
            until: Some(NOW),
            by: None,
            named: true,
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
        // What a relay says is shown to a person.
        let closed = take(r#"["CLOSED","ours","auth-required: \u001b[31mlog\u202e in\n"]"#);
        assert_eq!(closed, Err("closed: auth-required: [31mlog in".into()));
        let long = format!(r#"["NOTICE","{}"]"#, "so ".repeat(100));
        assert_eq!(take(&long), Ok(false));
        assert_eq!((&page.dates[..], page.astray), (&[7][..], 4));
        let notice = page.notice.expect("a notice");
        assert!(notice.starts_with("notice: so so ") && notice.len() < 120);
    }

    /// The usual relay takes three requests, and two more for what a key published. Each is closed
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
        let read = (&dates(&found.said)[..], found.missing);
        assert_eq!(read, (&both[..], None));
        let keys = [&key, &stranger].map(Keys::public_key);
        let by_key = look.by(&keys).await;
        // With what the stranger's key published of the other one.
        let all = [&both[..], &[(NOW - 20, "revoke")]].concat();
        assert_eq!((dates(&by_key.said), by_key.missing), (all, None));
        // The relay reads the last of it after the look is over.
        let all_of_it = async {
            loop {
                let heard = heard.lock().expect("heard").clone();
                if heard.len() >= 14 {
                    break heard;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let heard = tokio::time::timeout(Duration::from_secs(20), all_of_it).await;
        let heard = heard.expect("a request was left open");
        let heard: Vec<Value> = heard
            .iter()
            .map(|message| serde_json::from_str(message).expect("json"))
            .collect();
        // One key at a time, for this node and for all it published, and always this kind.
        let [first, second] = keys.map(|key| json!([key.to_hex()]));
        let (its, any) = (json!([node]), Value::Null);
        let asked = [
            (&any, &its),
            (&any, &its),
            (&any, &its),
            (&first, &its),
            (&first, &any),
            (&second, &its),
            (&second, &any),
        ];
        assert_eq!(heard.len(), 2 * asked.len());
        for (pair, asked) in heard.chunks(2).zip(asked) {
            let filter = &pair[0][2];
            assert_eq!((&pair[0][0], &pair[1][0]), (&json!("REQ"), &json!("CLOSE")));
            assert_eq!(pair[0][1], pair[1][1]);
            assert_eq!((&filter["authors"], &filter["#d"]), asked);
            assert_eq!(filter["kinds"], json!([KIND_NODE_BINDING]));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_relay_that_gives_nothing_is_left_out_and_one_that_stops_is_not() {
        use Way::{BreaksOff, Fails, HangsUp, Refuses, Warns, Well};
        let (node, key) = (node(2).id(), Keys::generate());
        let bound = [(NOW - 60, "bind")];
        let rows = vec![row(2, Action::Bind, &key, &key, NOW - 60)];
        // The address of a relay that answers well `n` times, and then in these ways.
        let holding = async |rows: &[_], n, then: &[Way]| {
            let mut fake = Fake::holding(rows.to_vec());
            fake.ways = [&vec![Well; n], then].concat();
            fake.run().await
        };
        let relay = async |n, then: &[Way]| holding(&rows, n, then).await;
        // Nothing listens there any more.
        let mut nothing = vec![listener().await.1];
        for way in [Refuses, HangsUp, Fails] {
            nothing.push(relay(0, &[way]).await);
        }
        let none = Look::at(&knows(&nothing).await, &node).await;
        assert!(none.is_err());
        assert!(Look::at(&Client::default(), &node).await.is_err());
        nothing.push(relay(0, &[Well]).await);
        let one = knows(&nothing).await;
        let (look, found) = Look::at(&one, &node).await.expect("read");
        assert_eq!((look.relays.len(), found.missing), (1, None));
        assert_eq!(dates(&found.said), bound);

        // One that has begun to answer may hold what it does not get to say. Whoever is told of it
        // can see which relay it is. What it did say counts, though no other relay has it.
        let more = row(2, Action::Revoke, &key, &Keys::generate(), NOW - 30);
        let more = [&rows[..], &[more]].concat();
        let both_said = [(NOW - 60, "bind"), (NOW - 30, "revoke")];
        for (n, way, why) in [
            (0, BreaksOff, "closed: error: enough"),
            (1, Refuses, "closed: error: enough"),
            (2, Refuses, "closed: error: enough"),
            (1, HangsUp, "it hung up"),
            (2, HangsUp, "it hung up"),
            (1, Fails, "notice: no disk"),
            (2, Fails, "notice: no disk"),
        ] {
            let stops = holding(&more, n, &[way]).await;
            let both = knows(&[stops.clone(), relay(0, &[Well]).await]).await;
            let (look, found) = Look::at(&both, &node).await.expect("read");
            let missing = found.missing.expect("not all of it");
            assert_eq!(missing, format!("{stops}: {why}"));
            assert_eq!(
                (look.relays.len(), dates(&found.said)),
                (2, both_said.into()),
                "{n} {way:?}"
            );
        }
        // The same when it is asked for what a key published, with the node's name or without.
        for (n, way) in [
            (3, BreaksOff),
            (3, Refuses),
            (3, HangsUp),
            (3, Fails),
            (4, BreaksOff),
            (4, Refuses),
            (4, HangsUp),
            (4, Fails),
        ] {
            let stops = knows(&[relay(n, &[way]).await]).await;
            let (look, found) = Look::at(&stops, &node).await.expect("read");
            assert_eq!(found.missing, None);
            let by_key = look.by(&[key.public_key()]).await;
            assert!(by_key.missing.is_some(), "{n} {way:?}");
            let said = (n, way) == (3, BreaksOff) || n == 4;
            let said = if said { &bound[..] } else { &[] };
            assert_eq!(dates(&by_key.said), said, "{n} {way:?}");
        }
        // Of two keys, the first or the second.
        for n in 3..7 {
            let once = knows(&[relay(n, &[Refuses, Well]).await]).await;
            let (look, found) = Look::at(&once, &node).await.expect("read");
            assert_eq!(found.missing, None);
            let keys = [key.public_key(), Keys::generate().public_key()];
            assert!(look.by(&keys).await.missing.is_some(), "{n}");
        }
        // A notice with an answer takes nothing from it. Only the end of the walk holds nothing.
        let warns = knows(&[relay(0, &[Warns, Warns, Well, Warns]).await]).await;
        let (look, found) = Look::at(&warns, &node).await.expect("read");
        assert_eq!((dates(&found.said), found.missing), (bound.into(), None));
        assert_eq!(look.by(&[key.public_key()]).await.missing, None);
        // A store that failed once is asked again.
        for n in 0..5 {
            let recovers = knows(&[relay(n, &[Fails, Well]).await]).await;
            let (look, found) = Look::at(&recovers, &node).await.expect("read");
            let by_key = look.by(&[key.public_key()]).await;
            assert_eq!((found.missing, by_key.missing), (None, None));
            assert_eq!(dates(&found.said), bound);
            assert_eq!(dates(&by_key.said), bound);
        }
    }

    /// A relay whose program hangs still takes the connection, and then never says a word. That
    /// must not keep a look waiting, and with it the daemon's round.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_relay_that_never_says_a_word_is_left_out() {
        let (node, key) = (node(2).id(), Keys::generate());
        let (_hangs, silent) = listener().await;
        let answers = Fake::holding(vec![row(2, Action::Bind, &key, &key, NOW - 60)]);
        let alone = knows(std::slice::from_ref(&silent)).await;
        let both = knows(&[silent, answers.run().await]).await;
        let looks = async { tokio::join!(Look::at(&alone, &node), Look::at(&both, &node)) };
        let in_time = CONNECT_TIMEOUT + Duration::from_secs(10);
        let (alone, both) = tokio::time::timeout(in_time, looks).await.expect("in time");
        let why = alone.err().expect("no answer");
        assert!(why.contains("no connection in time"), "{why}");
        let (look, found) = both.expect("read");
        assert_eq!((look.relays.len(), found.missing), (1, None));
    }

    /// The runtime lets a task take only so much from its connections in one go. A relay that
    /// always has more to give must not use that up for the others.
    #[tokio::test]
    async fn a_relay_that_never_rests_does_not_keep_the_others_waiting() {
        let read = Arc::new(AtomicBool::new(false));
        let reads = [true, false].map(|never_rests| {
            let read = read.clone();
            async move {
                while never_rests && !read.load(Ordering::SeqCst) {
                    consume_budget().await;
                }
                consume_budget().await;
                read.store(true, Ordering::SeqCst);
            }
        });
        let both = side_by_side(reads.into_iter());
        let both = tokio::time::timeout(Duration::from_secs(5), both).await;
        assert_eq!(both.expect("one waits for ever").expect("read").len(), 2);

        // One that breaks down is not passed over: what its relay holds is not known.
        let reads = [false, true].map(|breaks| async move { assert!(!breaks, "it breaks") });
        assert!(side_by_side(reads.into_iter()).await.is_err());
    }

    /// Whatever strangers put in front of a revocation, on a relay that gives a hundred when it
    /// holds them and leaves nothing out after it has cut its answer: a look that does not find the
    /// revocation does not say that it read everything.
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
            let there = dates(&found.said).contains(&(revoked, "revoke"));
            (there, found.missing.is_none())
        };
        let (longer, shorter) = (&format!("{node}i"), &node[..63]);
        let since = |n, more: &[_]| flood(&node, revoked + 1, n, more);

        // Many events are read past, expired or not, and some that may stand anywhere.
        assert_eq!(look(since(1_500, &[]), vec![]).await, (true, true));
        let expired = since(1_500, &[["expiration", "1"]]);
        assert_eq!(look(expired, vec![]).await, (true, true));
        for value in [longer, shorter] {
            let anywhere = since(50, &[["x", value]]);
            assert_eq!(look(anywhere, vec![]).await, (true, true));
        }
        // One dated before the revocation comes with the first page: it stands at the top of the
        // relay's index, or is published just then.
        for value in [longer, shorter] {
            let old = junk(&node, bound + 1, 5_000, &[["d", value]]).1;
            let on_top = [since(1_500, &[]), vec![(u64::MAX, old)]].concat();
            assert_eq!(look(on_top, vec![]).await, (true, true));
        }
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

    /// What a key published under a node's name is one event, but its holder can publish more that
    /// names the node. When a relay gives as many as it may, it may hold more.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_answer_for_a_key_proves_nothing() {
        let (node, key) = (node(2).id(), Keys::generate());
        for (n, complete) in [(98, true), (99, false)] {
            let mut rows = by(&key, flood(&node, NOW, n, &[]));
            rows.push(row(2, Action::Bind, &key, &key, NOW - 60));
            let client = Fake::holding(rows).client().await;
            let (look, _) = Look::at(&client, &node).await.expect("read");
            let by_key = look.by(&[key.public_key()]).await;
            assert_eq!(by_key.missing.is_none(), complete, "{n}");
        }
    }

    /// What a key said of a node is found on a relay whose search by the node's name ends before it
    /// has come to anything. It is found as well on one that gives no more than what the key said of
    /// other nodes since, unless it is told which node: that is no reason to wait for the rest.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_key_said_is_found_with_the_nodes_name_or_without() {
        let (its, key) = (node(2).id(), Keys::generate());
        let revoked = row(2, Action::Revoke, &key, &key, NOW - 60);
        let others = (0..PAGE).map(|n| junk(&format!("another {n}"), NOW, n, &[]));
        let others = by(&key, others.collect());
        for (finds, more) in [(Finds::Nothing, vec![]), (Finds::Its, others)] {
            let mut fake = Fake::holding([vec![revoked.clone()], more].concat());
            fake.finds = finds;
            let look = Look::at(&fake.client().await, &its).await.expect("read").0;
            let found = look.by(&[key.public_key()]).await;
            let found = (dates(&found.said), found.missing);
            assert_eq!(found, (vec![(NOW - 60, "revoke")], None), "{finds:?}");
        }
    }

    /// A relay that does not finish its answer is not waited for longer than was said. Nor is more
    /// taken from it than was said, whatever that is.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_without_an_end_is_cut() {
        let node = node(2).id();
        let (at, event) = junk(&node, NOW, 1, &[]);
        // What a request gets from a relay that sends `n` times `what` (an event for the request
        // when it is none), and then says that this was all, if it `ends`.
        let ask = async |n: usize, what: Option<Frame>, ends: bool| {
            let (listener, url) = listener().await;
            let event = event.clone();
            tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.expect("accept");
                let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("upgrade");
                let request = ws.next().await.expect("a request").expect("read");
                let request = serde_json::from_str::<Value>(request.to_text().expect("text"));
                let id = request.expect("json")[1].clone();
                let event = Frame::text(format!(r#"["EVENT",{id},{event}]"#));
                let mut frames = vec![what.unwrap_or(event); n];
                frames.extend(ends.then(|| Frame::text(format!(r#"["EOSE",{id}]"#))));
                for frame in frames {
                    let _ = ws.send(frame).await;
                }
                // It stays there until the other side is gone.
                while let Some(Ok(_)) = ws.next().await {}
            });
            let url = RelayUrl::parse(&url).expect("url");
            let mut relay = Line::to(url).await.expect("connect");
            let asked = Asked {
                node: &node,
                until: None,
                by: None,
                named: true,
            };
            let limit = if ends { 20 } else { 2 };
            relay.ask(&asked, Duration::from_secs(limit)).await
        };
        let page = ask(1, None, false).await;
        let cut = page.cut.as_deref();
        assert_eq!((&page.dates[..], cut), (&[at][..], Some("timed out")));

        let ping = Frame::Ping(Default::default());
        let of_another = Frame::text(r#"["EOSE","another"]"#);
        for what in [None, Some(ping), Some(of_another)] {
            let page = ask(MAX_ARRIVALS - 1, what.clone(), true).await;
            assert_eq!(page.cut, None, "{what:?}");
            let page = ask(MAX_ARRIVALS, what.clone(), true).await;
            let cut = page.cut.expect("too many");
            assert!(cut.contains("more came"), "{what:?}: {cut}");
        }
    }
}
