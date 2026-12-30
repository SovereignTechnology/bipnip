//! Publishing binding events to relays and reading them back.
//!
//! Relays are untrusted: every event read back is run through the full binding checks
//! (`SignedStatement::from_event`) and anything that fails is dropped, so a relay can withhold a
//! binding but cannot invent one.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::time::Duration;

use mostro_core::lease_order::{KIND_LEASE_ORDER, LeaseOrder};
use mostro_core::node_binding::{
    Action as BindingAction, KIND_NODE_BINDING, Network, SignedStatement, latest_for_node,
};
use mostro_core::prelude::NOSTR_INFO_EVENT_KIND;
use mostro_core::ring_order::RingOrder;
use nostr_sdk::prelude::{
    Client, Event, EventId, Filter, Kind, MachineReadablePrefix, MatchEventOptions, PublicKey,
    Relay, RelayMessage, RelayNotification, RelayStatus, ReqExitPolicy, StreamExt,
    SubscribeAutoCloseOptions, SubscriptionId, Timestamp,
};
use tokio::time::{Instant, timeout, timeout_at};
use uuid::Uuid;

use crate::config::{Config, InstanceConfig, InstanceEntry, MAX_POW_BITS};
use crate::statements::{CONNECT_TIMEOUT, Found, Look};

/// How long to wait for relays to connect, accept an event or answer a query.
pub const RELAY_TIMEOUT: Duration = Duration::from_secs(20);

/// Events asked for per page when reading the messages to our trade keys.
pub const PAGE_EVENTS: usize = 500;
/// Requests per relay in one read. A relay that caps a page below [`PAGE_EVENTS`] gives
/// fewer events per request, so this bounds requests per relay; [`fetch_paged`] also caps the
/// merged read at `max_pages * page` events, whatever the number of relays.
pub const MAX_PAGES: usize = 8;

/// The fewest events a relay is taken to give in one page when it holds more: relays cap pages in
/// the hundreds. A page of repeats smaller than this ends a relay's read if nothing older comes
/// after it. So the one thing a relay that caps pages lower can hide without the read saying so is
/// more of the oldest second it gave.
const MIN_PAGE_CAP: usize = 100;

/// How many nodes of one instance are looked at to find the one that still stands, the last bound
/// first. An instance runs one node; the others are those it has moved away from.
const MAX_INSTANCE_NODES: usize = 5;

/// How long the lookup of a node that a run starts with may take, a seller's or an instance's. The
/// daemon looks at no run meanwhile, and a payment of another run may be on its last try
/// ([`crate::payee`]), two minutes before its invoice expires.
const NODE_TIMEOUT: Duration = Duration::from_secs(40);

/// Why a request that got no answer in time ended.
const TIMED_OUT: &str = "timed out";

/// What one paged read brought back.
#[derive(Debug, Default)]
pub struct Paged {
    /// Every event read, each once, at most `max_pages * page` of them.
    pub events: Vec<Event>,
    /// True when every relay that answered was read to the end: each one's pages ended with
    /// the relay's end-of-stored-events, the last one empty, and no second was skipped. False
    /// when a relay stopped part-way (timeout, disconnect, refusal), a page cap made us step
    /// over events in one second, or the page or event budget ran out first: an answer may be
    /// among what was not read.
    ///
    /// A relay that gives nothing at all on its first request (down, refusing, too slow) is
    /// left out, as an unreachable relay always was: what it holds is not in the read either
    /// way, and the offer's grace after its expiry is what covers an answer only it holds.
    pub complete: bool,
    /// Of the relays left out, those that let the time run out.
    silent: Vec<String>,
}

/// How one request to one relay ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PageEnd {
    /// The relay said it sent everything it holds for the request (EOSE).
    Stored,
    /// It ended without that: timeout, disconnect, a refusal (CLOSED). What came is kept, but
    /// it is not proof of anything.
    Cut(String),
}

/// One request's events and how it ended.
#[derive(Debug)]
struct Page {
    events: Vec<Event>,
    end: PageEnd,
    /// The relay sent something the page did not ask for (dropped, not among `events`). It does
    /// not filter as asked, so what we want may lie behind that: the page proves nothing.
    strayed: bool,
}

/// One page's events as they arrive: each kept once, only what the page asked for, and no more
/// than it asked for.
struct PageBuf {
    asked: Filter,
    events: Vec<Event>,
    ids: HashSet<EventId>,
    max: usize,
    /// The relay sent something the page did not ask for.
    strayed: bool,
}

impl PageBuf {
    fn new(asked: Filter, max: usize) -> Self {
        Self {
            asked,
            events: Vec::new(),
            ids: HashSet::new(),
            max,
            strayed: false,
        }
    }

    /// Keeps `event` unless it is a repeat. A relay that sends more distinct events than the
    /// page asked for ends the page as cut: what was kept stays, bounded, but proves nothing.
    ///
    /// An event the page did not ask for (another author's, say) is dropped, so it takes no
    /// room from what we want, and it is remembered: see [`Page::strayed`]. The SDK has checked
    /// each event's signature by now, but not that it is what we asked for.
    fn add(&mut self, event: Event) -> Option<PageEnd> {
        if !self.asked.match_event(&event, MatchEventOptions::new()) {
            self.strayed = true;
            return None;
        }
        if self.ids.contains(&event.id) {
            return None;
        }
        if self.events.len() >= self.max {
            return Some(PageEnd::Cut("more events than the page asked for".into()));
        }
        self.ids.insert(event.id);
        self.events.push(event);
        None
    }
}

/// Takes one relay notification for subscription `id`: keeps its event, or says how the
/// request ended. The SDK's own `fetch_events` ends the same way on EOSE as on a disconnect
/// or a timeout, so it cannot tell a finished read from a cut one: this reads the relay's
/// messages itself. A CLOSED asking for authentication is waited past, as the SDK sends the
/// request again once it has authenticated.
fn page_step(
    page: &mut PageBuf,
    id: &SubscriptionId,
    notification: RelayNotification,
) -> Option<PageEnd> {
    match notification {
        RelayNotification::Message { message } => match *message {
            RelayMessage::Event {
                subscription_id,
                event,
            } if subscription_id.as_ref() == id => page.add(event.into_owned()),
            RelayMessage::EndOfStoredEvents(subscription_id) if subscription_id.as_ref() == id => {
                Some(PageEnd::Stored)
            }
            RelayMessage::Closed {
                subscription_id,
                message,
            } if subscription_id.as_ref() == id => match MachineReadablePrefix::parse(&message) {
                Some(MachineReadablePrefix::AuthRequired) => None,
                _ => Some(PageEnd::Cut(format!("closed: {message}"))),
            },
            _ => None,
        },
        RelayNotification::RelayStatus { status }
            if matches!(
                status,
                RelayStatus::Disconnected
                    | RelayStatus::Terminated
                    | RelayStatus::Banned
                    | RelayStatus::Sleeping
                    | RelayStatus::Shutdown
            ) =>
        {
            Some(PageEnd::Cut(format!("relay {status}")))
        }
        RelayNotification::AuthenticationFailed => {
            Some(PageEnd::Cut("authentication failed".into()))
        }
        _ => None,
    }
}

/// Collects the events of subscription `id` from `notifications` (see [`page_step`]) until
/// the request ends, the stream ends, or `limit` passes. `asked` is what the request asked for.
async fn collect_page<S>(
    mut notifications: S,
    id: &SubscriptionId,
    asked: Filter,
    max_events: usize,
    limit: Duration,
) -> Page
where
    S: StreamExt<Item = RelayNotification> + Unpin,
{
    let mut page = PageBuf::new(asked, max_events);
    let collect = async {
        while let Some(notification) = notifications.next().await {
            if let Some(end) = page_step(&mut page, id, notification) {
                return end;
            }
        }
        PageEnd::Cut("relay gone".into())
    };
    let end = tokio::time::timeout(limit, collect)
        .await
        .unwrap_or_else(|_| PageEnd::Cut(TIMED_OUT.into()));
    Page {
        events: page.events,
        end,
        strayed: page.strayed,
    }
}

/// Sends one request to `relay` and reads it to its end (see [`collect_page`]).
async fn read_page(relay: &Relay, filter: Filter, max_events: usize, limit: Duration) -> Page {
    let id = SubscriptionId::generate();
    // Listening starts before the request goes out, so nothing it brings is missed.
    let notifications = relay.notifications();
    let close = SubscribeAutoCloseOptions::default()
        .exit_policy(ReqExitPolicy::ExitOnEOSE)
        .timeout(Some(limit));
    let started = std::time::Instant::now();
    let sent = relay
        .subscribe(filter.clone())
        .with_id(id.clone())
        .close_on(close);
    match tokio::time::timeout(limit, sent).await {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => {
            return Page {
                events: Vec::new(),
                end: PageEnd::Cut(e.to_string()),
                strayed: false,
            };
        }
        Err(_) => {
            return Page {
                events: Vec::new(),
                end: PageEnd::Cut(TIMED_OUT.into()),
                strayed: false,
            };
        }
    }
    collect_page(
        notifications,
        &id,
        filter,
        max_events,
        limit.saturating_sub(started.elapsed()),
    )
    .await
}

/// What one relay gave in one paged read.
#[derive(Debug, Default)]
struct RelayRead {
    events: Vec<Event>,
    /// It answered something: an EOSE, or at least one event, asked for or not.
    answered: bool,
    /// Read to its end: an empty page that ended with EOSE, no page cut, no second skipped, and
    /// nothing sent that was not asked for.
    complete: bool,
    error: Option<String>,
}

/// Pages one relay (see [`fetch_paged`]); `request` runs one page.
async fn read_relay<F, Fut>(
    filter: &Filter,
    page: usize,
    max_pages: usize,
    mut request: F,
) -> RelayRead
where
    F: FnMut(Filter) -> Fut,
    Fut: Future<Output = Page>,
{
    let mut read = RelayRead::default();
    let mut mine = HashSet::new();
    let mut until: Option<Timestamp> = None;
    let mut skipped = false;
    // A second was stepped past whose page was as big as the relay gives, yet smaller than relays
    // cap one at.
    let mut doubted = false;
    let mut strayed = false;
    // The most events this relay gave in one page: a lower bound on its page cap.
    let mut biggest = 0usize;
    for _ in 0..max_pages {
        let mut one = filter.clone().limit(page);
        if let Some(until) = until {
            one = one.until(until);
        }
        let Page {
            events,
            end,
            strayed: astray,
        } = request(one).await;
        strayed |= astray;
        let empty = events.is_empty();
        let got = events.len();
        biggest = biggest.max(got);
        let mut oldest: Option<Timestamp> = None;
        let mut new = 0usize;
        for event in events {
            oldest = Some(oldest.map_or(event.created_at, |o| o.min(event.created_at)));
            if mine.insert(event.id) {
                new += 1;
                read.events.push(event);
            }
        }
        read.answered |= !empty || astray || end == PageEnd::Stored;
        if let PageEnd::Cut(reason) = end {
            // Kept what came, but the relay may hold more: not read to its end.
            read.error = Some(reason);
            return read;
        }
        let Some(oldest) = oldest else {
            // An empty page, ended by EOSE: nothing older.
            read.complete = !skipped && !strayed;
            return read;
        };
        // Older events that the page before did not bring: the relay caps pages at that size after
        // all, and may hold more of the second stepped past.
        skipped |= doubted;
        until = Some(if new == 0 {
            // Nothing new: the page held only events at `oldest`, the second the cursor stands
            // on, all read before. Fewer than the relay has given in one page means it stopped
            // because it holds nothing more at or before that second: the end.
            if got < biggest {
                read.complete = !skipped && !strayed;
                return read;
            }
            // As many as its biggest page: its cap may hide more in that second. Step past it
            // to read what is older, but the read can no longer prove it saw everything. Unless
            // the page is smaller than any relay caps one at, and nothing older comes.
            if got < page.min(MIN_PAGE_CAP) {
                doubted = true;
            } else {
                skipped = true;
            }
            match oldest.as_secs().checked_sub(1) {
                Some(earlier) => Timestamp::from(earlier),
                None => {
                    read.complete = !skipped && !strayed;
                    return read;
                }
            }
        } else {
            oldest
        });
    }
    read
}

/// Reads `filter` from each of the client's relays at once, newest first, one page of at
/// most `page` events at a time, each page ending where that relay's previous one did, for
/// at most `max_pages` pages per relay and `max_pages * page` events in all.
///
/// A relay answers a `limit` with its newest events, so whoever may write what the filter asks
/// for could otherwise push older events out of a single capped read. Each relay keeps its own
/// cursor (relays hold different events), and a relay is read to the end only when a page
/// that the relay ended with EOSE comes back empty: a short page is not proof, since a relay
/// may cap pages below `page`. The relays are read concurrently, so a slow one costs its own
/// time, not the sum.
pub async fn fetch_paged(
    client: &Client,
    filter: Filter,
    page: usize,
    max_pages: usize,
) -> Result<Paged, String> {
    fetch_paged_within(Duration::MAX, client, filter, page, max_pages).await
}

/// [`fetch_paged`], which may take as long as `limit`. What a relay has not given by then is left
/// out, and the read does not count as complete.
async fn fetch_paged_within(
    limit: Duration,
    client: &Client,
    filter: Filter,
    page: usize,
    max_pages: usize,
) -> Result<Paged, String> {
    let began = Instant::now();
    let relays = client.relays().await;
    if relays.is_empty() {
        return Err("no relays".into());
    }
    let mut reads = tokio::task::JoinSet::new();
    for (index, (url, relay)) in relays.into_iter().enumerate() {
        let filter = filter.clone();
        reads.spawn(async move {
            let read = read_relay(&filter, page, max_pages, |one| {
                let left = limit.saturating_sub(began.elapsed());
                read_page(&relay, one, page, left.min(RELAY_TIMEOUT))
            })
            .await;
            (index, url, read)
        });
    }
    let mut done = Vec::new();
    while let Some(joined) = reads.join_next().await {
        done.push(joined.map_err(|e| format!("fetch: {e}"))?);
    }
    done.sort_by_key(|(index, _, _)| *index);
    merge_reads(
        done.into_iter()
            .map(|(_, url, read)| (url.to_string(), read)),
        max_pages.saturating_mul(page),
    )
}

/// The messages `author` wrote to any of the trade keys `to`, from `since` on.
///
/// Anyone can address a trade key, and a flood of strangers' messages would fill the read
/// before what we wait for. A run acts only on what its instance or its lease peer signed
/// ([`crate::lease_wire::sender_ok`], [`crate::ring_wire::from_instance`]), so nothing else is
/// asked for.
fn mail(author: PublicKey, to: impl IntoIterator<Item = PublicKey>, since: Timestamp) -> Filter {
    Filter::new()
        .kind(Kind::PrivateDirectMessage)
        .author(author)
        .pubkeys(to)
        .since(since)
}

/// The messages `author` wrote to any of the trade keys `to`, from `since` on. The read has an
/// event budget of its own ([`fetch_paged`]), so an author that floods us uses up no other's.
pub async fn fetch_mail(
    client: &Client,
    author: PublicKey,
    to: impl IntoIterator<Item = PublicKey>,
    since: Timestamp,
) -> Result<Paged, String> {
    fetch_paged(client, mail(author, to, since), PAGE_EVENTS, MAX_PAGES).await
}

/// What each instance wrote to our trade keys, by instance: see [`fetch_instance_mail`].
pub type InstanceMail = BTreeMap<PublicKey, Result<Paged, String>>;

/// Reads the messages of every instance in `wanted` to the trade keys listed with it
/// ([`fetch_mail`]), all at once: there are as many as our runs have instances, a few.
pub async fn fetch_instance_mail(
    client: &Client,
    wanted: BTreeMap<PublicKey, Vec<PublicKey>>,
    since: Timestamp,
) -> InstanceMail {
    futures_util::future::join_all(wanted.into_iter().map(|(instance, to)| async move {
        (instance, fetch_mail(client, instance, to, since).await)
    }))
    .await
    .into_iter()
    .collect()
}

/// What `mail` holds for the run on `instance` under trade key `key`, and whether all of it was
/// read. An error when that instance's messages could not be.
pub fn mail_for(
    mail: &InstanceMail,
    key: &PublicKey,
    instance: &PublicKey,
) -> Result<(Vec<Event>, bool), String> {
    match mail.get(instance) {
        Some(Ok(paged)) => {
            let to_us = paged.events.iter().filter(|e| addressed_to(e, key));
            Ok((to_us.cloned().collect(), paged.complete))
        }
        Some(Err(e)) => Err(e.clone()),
        None => Err("the instance's messages were not asked for".into()),
    }
}

/// True when `event` is addressed to `key` by a `p` tag.
fn addressed_to(event: &Event, key: &PublicKey) -> bool {
    let hex = key.to_hex();
    event.tags.iter().any(|tag| {
        let tag = tag.as_slice();
        tag.first().map(String::as_str) == Some("p") && tag.get(1) == Some(&hex)
    })
}

/// Merges per-relay reads, in the order given, into one read of at most `budget` events.
fn merge_reads(
    reads: impl IntoIterator<Item = (String, RelayRead)>,
    budget: usize,
) -> Result<Paged, String> {
    let mut paged = Paged {
        events: Vec::new(),
        complete: true,
        silent: Vec::new(),
    };
    let mut seen = HashSet::new();
    let mut answered = 0usize;
    let mut last_error = None;
    for (url, read) in reads {
        if let Some(e) = &read.error {
            last_error = Some(format!("{url}: {e}"));
        }
        if !read.answered {
            // Unreachable this round: left out (see `Paged::complete`).
            if read.error.as_deref() == Some(TIMED_OUT) {
                paged.silent.push(url);
            }
            continue;
        }
        answered += 1;
        paged.complete &= read.complete;
        for event in read.events {
            if seen.contains(&event.id) {
                continue;
            }
            if paged.events.len() >= budget {
                // More than the budget holds: what is left is not read.
                paged.complete = false;
                break;
            }
            seen.insert(event.id);
            paged.events.push(event);
        }
    }
    if answered == 0 {
        return Err(format!(
            "fetch: {}",
            last_error.unwrap_or_else(|| "no relay answered".into())
        ));
    }
    Ok(paged)
}

/// Which relays took an event and which did not.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishReport {
    /// Relays that accepted the event.
    pub accepted: Vec<String>,
    /// Relays that refused or did not answer, with the reason.
    pub failed: Vec<(String, String)>,
}

/// A client that knows `relays` and is not connected to them, or an error when there are none.
async fn knowing(relays: &[String]) -> Result<Client, String> {
    if relays.is_empty() {
        return Err("no relays configured".into());
    }
    let client = Client::default();
    for url in relays {
        client
            .add_relay(url.as_str())
            .await
            .map_err(|e| format!("relay {url}: {e}"))?;
    }
    Ok(client)
}

/// A client connected to `relays`, or an error when there are none.
pub(crate) async fn connected(relays: &[String]) -> Result<Client, String> {
    let client = knowing(relays).await?;
    client.connect().and_wait(RELAY_TIMEOUT).await;
    Ok(client)
}

/// Sends `event` to every relay and reports each one's answer. `Ok` means at least one accepted.
pub async fn publish(event: &Event, relays: &[String]) -> Result<PublishReport, String> {
    let client = connected(relays).await?;
    let sent = tokio::time::timeout(RELAY_TIMEOUT, client.send_event(event)).await;
    client.shutdown().await;
    let output = match sent {
        Err(_) => return Err("no relay answered in time".into()),
        Ok(Err(e)) => return Err(format!("publish: {e}")),
        Ok(Ok(output)) => output,
    };
    let mut report = PublishReport {
        accepted: output.success.keys().map(ToString::to_string).collect(),
        failed: output
            .failed
            .iter()
            .map(|(url, why)| (url.to_string(), why.to_string()))
            .collect(),
    };
    report.accepted.sort();
    report.failed.sort();
    if report.accepted.is_empty() {
        return Err(format!("no relay accepted the event: {:?}", report.failed));
    }
    Ok(report)
}

/// The binding statement that counts for `node_pubkey` (66 hex) by all that the relays hold: the
/// newest one that verifies, a binding or a revocation ([`latest_for_node`]). `None` when there is
/// none.
///
/// Anyone may publish an event that names a node, and a relay gives only so many for one request:
/// asked once, it may give nothing but strangers' events of a node that is bound. So this looks as
/// it is done right before a payment ([`crate::payee`]): at everything that names the node, and at
/// what the key that it is bound to published. An error when a relay that answers does not give all
/// it holds, since the statement that counts may be in the rest. A relay that gives nothing at all
/// is left out.
pub async fn fetch_statement(
    node_pubkey: &str,
    relays: &[String],
) -> Result<Option<SignedStatement>, String> {
    let client = knowing(relays).await?;
    timeout(NODE_TIMEOUT, node_statement(&client, node_pubkey))
        .await
        .unwrap_or_else(|_| Err("it took too long".into()))
        .map_err(|why| format!("the node's binding statements could not all be read ({why})"))
}

/// [`fetch_statement`] from the relays of `client`, for as long as they take. An error says why.
async fn node_statement(client: &Client, node: &str) -> Result<Option<SignedStatement>, String> {
    let key = node.parse().map_err(|_| "it is not a node key")?;
    let counts = |found: &Found| {
        let now = Timestamp::now().as_secs();
        latest_for_node(&key, &found.statements(now), now).cloned()
    };
    let bound_to = |signed: Option<&SignedStatement>| {
        signed
            .map(|signed| &signed.statement)
            .filter(|statement| statement.action == BindingAction::Bind)
            .and_then(|statement| PublicKey::from_hex(&statement.nostr_pubkey).ok())
    };
    let (look, walk) = Look::at(client, node).await?;
    let asked = bound_to(counts(&walk).as_ref());
    let found = Found::all([walk, look.by(asked.as_slice()).await]);
    if let Some(why) = found.missing {
        return Err(why);
    }
    // While what the binding's key published is read, the binding can run out, and a newer one that
    // is dated ahead can begin to count. Then another one decides, and nobody asked for what that
    // one's key published: it may be revoked. So the one that is given is the one that was looked
    // at, and no caller has to choose again at a time of its own.
    let decides = counts(&found);
    let bound = bound_to(decides.as_ref());
    if bound.is_some() && bound != asked {
        return Err("another of its bindings counts by now".into());
    }
    Ok(decides)
}

/// The node `instance` runs on `network`, by its own published binding (66 hex), if the relays
/// hold one that still stands. Only statements that verify count: a binding is signed by the
/// instance's key and by the node, a revocation by the node alone, whoever published it. For each
/// node the newest decides, so a revocation ends an older binding of that node. A relay can
/// withhold a statement, but cannot point the binding at another node.
///
/// What the instance's key published says which nodes those may be. Each is then read as it is
/// right before a payment ([`crate::payee`]): everything that names it, and what the instance's key
/// published. A run keeps the node it starts with, so a payment to one that no longer stands would
/// wait until it is bound to the instance again. An error when a relay that answers does not give
/// all it holds: no payment would go out then either, and an older node may not stand in for the
/// one in the rest. A relay that gives nothing at all is left out, as it is before a payment. One
/// that only refused the first question tells of a newer node when it is asked about an older one.
/// One that let it time out is not asked again: to wait for it at each node would take all the time
/// there is.
///
/// It makes its own connections, also in the daemon: one that is open for long may be dead already,
/// and the relay behind it would be left out.
pub async fn fetch_instance_node(
    instance: &PublicKey,
    network: Network,
    relays: &[String],
) -> Result<Option<String>, String> {
    instance_node_within(NODE_TIMEOUT, instance, network, relays).await
}

/// [`fetch_instance_node`], which may take as long as `limit`.
async fn instance_node_within(
    limit: Duration,
    instance: &PublicKey,
    network: Network,
    relays: &[String],
) -> Result<Option<String>, String> {
    let deadline = Instant::now() + limit;
    let half =
        |why: &str| format!("the statements of the instance's node could not all be read ({why})");
    let late = |_| half("it took too long");
    let client = knowing(relays).await?;
    client.connect().and_wait(CONNECT_TIMEOUT).await;
    let mut asked = Vec::new();
    for (url, relay) in client.relays().await {
        if relay.status().is_connected() {
            asked.push(url.to_string());
        } else {
            // A question to it would wait for the connection.
            client
                .remove_relay(&url)
                .await
                .map_err(|e| format!("relay {url}: {e}"))?;
        }
    }
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_NODE_BINDING))
        .author(*instance);
    let published = fetch_paged(&client, filter, PAGE_EVENTS, MAX_PAGES);
    let read = timeout_at(deadline, published).await;
    client.shutdown().await;
    if asked.is_empty() {
        return Err(half("no relay could be reached"));
    }
    let read = read.map_err(late)?.map_err(|why| half(&why))?;
    if !read.complete {
        return Err(half("a relay did not give all that its key published"));
    }
    let said = read
        .events
        .iter()
        .filter(|event| event.pubkey == *instance)
        .filter_map(|event| SignedStatement::from_event(event).ok())
        .collect();
    // A look needs only to know the relays: it has connections of its own.
    asked.retain(|relay| !read.silent.contains(relay));
    let client = knowing(&asked).await?;
    timeout_at(deadline, standing_node(&client, said, instance, network))
        .await
        .map_err(late)?
        .map_err(|why| half(&why))
}

/// Of the nodes that `said`, which `instance`'s key published, binds to it on `network`, the one
/// bound last that still stands when the relays of `client` are asked for all there is about it.
/// An error, when that cannot be told, says why.
async fn standing_node(
    client: &Client,
    mut said: Vec<SignedStatement>,
    instance: &PublicKey,
    network: Network,
) -> Result<Option<String>, String> {
    let now = || Timestamp::now().as_secs();
    for _ in 0..MAX_INSTANCE_NODES {
        let Some(node) = newest_instance_node(&said, instance, network, now()) else {
            return Ok(None);
        };
        let stands = |said: &[SignedStatement]| {
            newest_instance_node(said, instance, network, now()).as_ref() == Some(&node)
        };
        let (look, walk) = Look::at(client, &node).await?;
        let found = Found::all([walk.clone(), look.by(&[*instance]).await]);
        if let Some(why) = found.missing {
            return Err(why);
        }
        // It may name a node that was bound later.
        said.extend(found.statements(now()));
        if stands(&said) {
            // Where a search by the node's name misses the binding, it may miss a revocation too.
            return if stands(&walk.statements(now())) {
                Ok(Some(node))
            } else {
                Err("the relays do not show its binding when asked for the node".into())
            };
        }
    }
    Err("it was bound to too many nodes that it is not bound to any more".into())
}

/// The node that `statements` bind to `instance` on `network` at `now` (unix seconds). For each node
/// its own newest statement decides ([`latest_for_node`]), so an instance that moved and revoked its
/// old node has the new one. Of several nodes it is the one bound last, and of one second the one
/// with the greater key, so the order in which relays answer does not matter.
fn newest_instance_node(
    statements: &[SignedStatement],
    instance: &PublicKey,
    network: Network,
    now: u64,
) -> Option<String> {
    let instance = instance.to_hex();
    let mut nodes: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for signed in statements {
        let of_node = nodes.entry(signed.statement.node_pubkey).or_default();
        of_node.push(signed);
    }
    nodes
        .iter()
        .filter_map(|(node, said)| latest_for_node(node, said.iter().copied(), now))
        .map(|signed| &signed.statement)
        .filter(|statement| {
            statement.action == BindingAction::Bind
                && statement.nostr_pubkey == instance
                && statement.network == network
        })
        .max_by_key(|statement| (statement.created_at, statement.node_pubkey))
        .map(|statement| statement.node_pubkey.to_string())
}

/// The proof of work an instance's info event asks for, in bits: the larger of its `pow` and
/// `pow_first_contact` tags, since every run talks to the instance under a key it has not seen.
/// `None` when the event names neither.
fn pow_of_info(event: &Event) -> Option<u8> {
    let tag = |name: &str| -> Option<u8> {
        event
            .tags
            .iter()
            .map(|tag| tag.as_slice())
            .find(|tag| tag.first().map(String::as_str) == Some(name))
            .and_then(|tag| tag.get(1))
            .and_then(|value| value.parse().ok())
    };
    match (tag("pow"), tag("pow_first_contact")) {
        (None, None) => None,
        (base, first) => Some(base.unwrap_or(0).max(first.unwrap_or(0))),
    }
}

/// The liquidity revision an instance's info event advertises in its `liquidity_revision` tag
/// (#115). `None` when the event names none, or a value that is not a whole number.
fn liquidity_revision_of_info(event: &Event) -> Option<u32> {
    event
        .tags
        .iter()
        .map(|tag| tag.as_slice())
        .find(|tag| tag.first().map(String::as_str) == Some("liquidity_revision"))
        .and_then(|tag| tag.get(1))
        .and_then(|value| value.parse().ok())
}

/// What an instance's newest info event says, as far as the agent needs it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InstanceInfo {
    /// The proof of work it asks for ([`pow_of_info`]); `None` when it states none.
    pub pow: Option<u8>,
    /// The liquidity revision it advertises; `None` when it advertises none.
    pub liquidity_revision: Option<u32>,
    /// When the event was made (unix seconds).
    pub created_at: u64,
}

/// What the newest of `events` that `instance` signed says. `None` when there is none. A relay
/// can serve an older event or none; it cannot forge one. Of events made in the same second,
/// the one with the lowest liquidity revision (none lowest), whatever order the relays gave.
fn newest_instance_info(events: &[Event], instance: &PublicKey) -> Option<InstanceInfo> {
    events
        .iter()
        .filter(|event| event.pubkey == *instance && event.verify().is_ok())
        .max_by_key(|event| {
            (
                event.created_at,
                std::cmp::Reverse(liquidity_revision_of_info(event)),
            )
        })
        .map(|event| InstanceInfo {
            pow: pow_of_info(event),
            liquidity_revision: liquidity_revision_of_info(event),
            created_at: event.created_at.as_secs(),
        })
}

/// Reads the newest info event `instance` signed through `client`, a connection already made.
/// `Ok(None)` when the relays hold none; an error when they could not be asked.
pub async fn read_instance_info(
    client: &Client,
    instance: &PublicKey,
) -> Result<Option<InstanceInfo>, String> {
    let filter = Filter::new()
        .kind(Kind::Custom(NOSTR_INFO_EVENT_KIND))
        .author(*instance);
    let events: Vec<Event> = client
        .fetch_events(filter)
        .timeout(RELAY_TIMEOUT)
        .await
        .map_err(|e| format!("fetch: {e}"))?
        .into_iter()
        .collect();
    Ok(newest_instance_info(&events, instance))
}

/// The liquidity revision `instance` has after its info event was read again, with when the
/// event it came from was made: what the event found says, tag or no tag, unless it is older
/// than the one the instance's revision came from ([`InstanceConfig::info_at`]). A relay that
/// missed the newest event can still serve an older one, and an instance that took its tag
/// away must not get it back that way. An event made in the same second replaces the revision
/// only with a lower one, so two such events never take turns. A read that failed, or found no
/// event, keeps what the
/// instance had: relays that do not answer in time end the read with no event and no error,
/// and that says nothing about the instance (#115).
pub fn revision_after_read(
    instance: &InstanceConfig,
    read: &Result<Option<InstanceInfo>, String>,
) -> (Option<u32>, Option<u64>) {
    match read {
        Ok(Some(info))
            if instance.info_at.is_none_or(|at| {
                info.created_at > at
                    || (info.created_at == at
                        && info.liquidity_revision < instance.liquidity_revision)
            }) =>
        {
            (info.liquidity_revision, Some(info.created_at))
        }
        _ => (instance.liquidity_revision, instance.info_at),
    }
}

/// [`read_instance_info`] over a connection to `relays` of its own.
pub async fn fetch_instance_info(
    instance: &PublicKey,
    relays: &[String],
) -> Result<Option<InstanceInfo>, String> {
    let client = connected(relays).await?;
    let read = read_instance_info(&client, instance).await;
    client.shutdown().await;
    read
}

/// The proof of work an info event asks for, checked: an instance whose newest info event names
/// none cannot be talked to, and one that asks for more than [`MAX_POW_BITS`] is refused, since
/// a message would take hours to make.
fn checked_pow(info: Option<InstanceInfo>) -> Result<u8, String> {
    let pow = info.and_then(|info| info.pow).ok_or(
        "the relays hold no info event from this instance that states its proof of work \
         (set pow in the config to fix it by hand)",
    )?;
    if pow > MAX_POW_BITS {
        return Err(format!(
            "the instance asks for {pow} bits of proof of work; this agent does at most \
             {MAX_POW_BITS}"
        ));
    }
    Ok(pow)
}

/// Settles an instance from what its newest info event says (`fetched`, as
/// [`fetch_instance_info`] returned it): its proof of work, unless the configuration fixes it,
/// and its liquidity revision. Without a readable event the revision is `None`, so the agent
/// sends no offer or take to it twice ([`crate::config::Repeats`]); only a proof of work that
/// is neither fixed nor read is an error.
pub fn instance_from_info(
    entry: &InstanceEntry,
    fetched: Result<Option<InstanceInfo>, String>,
) -> Result<InstanceConfig, String> {
    let (pow, info) = match (entry.pow, fetched) {
        (Some(pow), fetched) => (pow, fetched.ok().flatten()),
        (None, fetched) => {
            let info = fetched?;
            (checked_pow(info)?, info)
        }
    };
    Ok(InstanceConfig {
        pubkey: entry.pubkey,
        pow,
        liquidity_revision: info.and_then(|info| info.liquidity_revision),
        info_at: info.map(|info| info.created_at),
    })
}

/// Settles an instance: its proof of work (what the configuration fixes, or else what its info
/// event asks for) and the liquidity revision its info event advertises.
pub async fn resolve_instance(
    entry: &InstanceEntry,
    config: &Config,
) -> Result<InstanceConfig, String> {
    let fetched = fetch_instance_info(&entry.pubkey, &config.relays).await;
    instance_from_info(entry, fetched)
}

/// An open order as an instance published it.
#[derive(Debug, Clone)]
pub enum OpenOrder {
    /// Liquidity offered for lease.
    Lease(LeaseOrder),
    /// A ring with slots left.
    Ring(RingOrder),
}

/// The newest version of every order in `events` that one of `instances` signed, kept when it is
/// open at `now`, with the instance that published it. An event signed by anyone else, or that
/// does not verify as a lease or ring order, is passed over. Orders are told apart by instance
/// and order id together, so two instances cannot shadow each other's orders.
pub fn newest_open_orders(
    events: &[Event],
    instances: &[PublicKey],
    now: u64,
) -> Vec<(PublicKey, OpenOrder)> {
    let mut newest: Vec<&Event> = Vec::new();
    for event in events
        .iter()
        .filter(|event| instances.contains(&event.pubkey))
    {
        let id = event.tags.identifier();
        match newest
            .iter_mut()
            .find(|known| known.pubkey == event.pubkey && known.tags.identifier() == id)
        {
            Some(known) if known.created_at < event.created_at => *known = event,
            Some(_) => {}
            None => newest.push(event),
        }
    }
    let mut orders = Vec::new();
    for event in newest {
        if let Ok(order) = LeaseOrder::from_event(event) {
            if order.is_open(now) {
                orders.push((event.pubkey, OpenOrder::Lease(order)));
            }
        } else if let Ok(order) = RingOrder::from_event(event)
            && order.is_open(now)
        {
            orders.push((event.pubkey, OpenOrder::Ring(order)));
        }
    }
    orders
}

/// Every outcome event (kind 8735) that names any of `nodes` (66 hex each) in an `n` tag, as the
/// relays hold them. Nothing is checked here: [`crate::record::read`] does that.
///
/// Anyone may publish an event that names a node, and a relay gives only its newest ones for one
/// request. So whoever has a bad record could put junk in front of it. The events are read a page
/// at a time, back to the oldest, and [`Paged::complete`] says whether that was reached: if not, a
/// record may look better than it is. What `trusted` published is asked for by itself, too, where
/// nobody else's events can stand in front.
///
/// All of it takes no longer than one request may. It goes over the client's own connections, so
/// events that the SDK drops without a word (expired ones, above all) are not noticed: a relay that
/// still gives those can be made to look as if it held nothing more. A payment, which must not rely
/// on that, looks in another way ([`crate::statements`]).
pub async fn fetch_outcomes(
    client: &Client,
    nodes: &[String],
    trusted: &[PublicKey],
) -> Result<Paged, String> {
    use mostro_core::outcome::KIND_LIQUIDITY_OUTCOME;
    use nostr_sdk::prelude::SingleLetterTag;
    let about = Filter::new()
        .kind(Kind::Custom(KIND_LIQUIDITY_OUTCOME))
        .custom_tags(SingleLetterTag::LOWERCASE_N, nodes.iter().cloned());
    let read = |filter| fetch_paged_within(RELAY_TIMEOUT, client, filter, PAGE_EVENTS, MAX_PAGES);
    if trusted.is_empty() {
        return read(about).await;
    }
    let trusted_filter = about.clone().authors(trusted.iter().copied());
    let (anyones, by_trusted) = tokio::join!(read(about), read(trusted_filter));
    let mut all = anyones?;
    if let Ok(more) = by_trusted {
        // A relay can stop part-way through one request though it finished the other, or refused
        // it and so was left out there. Without this read nothing is missing that the first has
        // not said is missing.
        all.complete &= more.complete;
        let known: HashSet<EventId> = all.events.iter().map(|event| event.id).collect();
        let new = |event: &Event| !known.contains(&event.id);
        all.events.extend(more.events.into_iter().filter(new));
    }
    Ok(all)
}

/// What one request for every instance's orders found.
#[derive(Debug, Default)]
pub struct Books {
    /// Every open order, with the instance that published it.
    pub orders: Vec<(PublicKey, OpenOrder)>,
    /// Instances the relays held no order event from at all.
    pub silent: Vec<PublicKey>,
    /// Relays the client is not connected to.
    pub relays_down: Vec<String>,
}

/// Every open order of `instances` at `now`, in one request through `client` (already
/// connected). A relay that is down is named in the answer instead of failing it; the request
/// fails only when it fails as a whole.
pub async fn fetch_books(
    client: &Client,
    instances: &[PublicKey],
    now: u64,
) -> Result<Books, String> {
    if instances.is_empty() {
        return Ok(Books::default());
    }
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_LEASE_ORDER))
        .authors(instances.iter().copied());
    let events = client
        .fetch_events(filter)
        .timeout(RELAY_TIMEOUT)
        .await
        .map_err(|e| format!("fetch: {e}"))?;
    let events: Vec<Event> = events.into_iter().collect();
    let silent = instances
        .iter()
        .filter(|instance| !events.iter().any(|event| event.pubkey == **instance))
        .copied()
        .collect();
    let mut relays_down: Vec<String> = Vec::new();
    for (url, relay) in client.relays().await {
        if !relay.status().is_connected() {
            relays_down.push(url.to_string());
        }
    }
    relays_down.sort();
    Ok(Books {
        orders: newest_open_orders(&events, instances, now),
        silent,
        relays_down,
    })
}

/// The newest lease order `instance` published under `order_id`, if the relays hold one. Only
/// events that verify, are signed by `instance` and name that order count, so a relay can
/// withhold an order or serve an older one, but cannot invent one or change its terms.
pub async fn fetch_lease_order(
    order_id: Uuid,
    instance: &PublicKey,
    relays: &[String],
) -> Result<Option<LeaseOrder>, String> {
    let client = connected(relays).await?;
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_LEASE_ORDER))
        .author(*instance)
        .identifier(order_id.to_string());
    let fetched = client.fetch_events(filter).timeout(RELAY_TIMEOUT).await;
    client.shutdown().await;
    let events = fetched.map_err(|e| format!("fetch: {e}"))?;
    Ok(events
        .iter()
        .filter(|event| event.pubkey == *instance)
        .filter_map(|event| {
            let order = LeaseOrder::from_event(event).ok()?;
            (order.id == order_id).then_some((event.created_at, order))
        })
        .max_by_key(|(created_at, _)| *created_at)
        .map(|(_, order)| order))
}

/// The newest ring order `instance` published under `order_id`, if the relays hold one. As
/// [`fetch_lease_order`]: only events that verify, are signed by `instance` and name that order
/// count.
pub async fn fetch_ring_order(
    order_id: Uuid,
    instance: &PublicKey,
    relays: &[String],
) -> Result<Option<RingOrder>, String> {
    let client = connected(relays).await?;
    let filter = Filter::new()
        .kind(Kind::Custom(KIND_LEASE_ORDER))
        .author(*instance)
        .identifier(order_id.to_string());
    let fetched = client.fetch_events(filter).timeout(RELAY_TIMEOUT).await;
    client.shutdown().await;
    let events = fetched.map_err(|e| format!("fetch: {e}"))?;
    Ok(events
        .iter()
        .filter(|event| event.pubkey == *instance)
        .filter_map(|event| {
            let order = RingOrder::from_event(event).ok()?;
            (order.id == order_id).then_some((event.created_at, order))
        })
        .max_by_key(|(created_at, _)| *created_at)
        .map(|(_, order)| order))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mostro_core::node_binding::{
        Action, MAX_FUTURE_SKEW_SECS, Network, Statement, is_bound, sign_ln_message,
    };
    use nostr_sdk::local_relay::MockRelay;
    use nostr_sdk::prelude::{EventBuilder, FinalizeEvent, Keys, Tag};
    use secp256k1::{Secp256k1, SecretKey};

    use crate::statements::tests::{Fake, Finds, Way, flood};

    fn node_key(n: u8) -> (SecretKey, secp256k1::PublicKey) {
        let mut b = [0u8; 32];
        b[31] = n;
        let sk = SecretKey::from_slice(&b).expect("key");
        let pk = secp256k1::PublicKey::from_secret_key(&Secp256k1::signing_only(), &sk);
        (sk, pk)
    }

    fn binding(keys: &Keys, node: u8, action: Action, at: u64) -> Event {
        published(keys, keys, node, action, at)
    }

    /// What `node` says of `keys` at `at`, in an event of `publisher`.
    fn published(publisher: &Keys, keys: &Keys, node: u8, action: Action, at: u64) -> Event {
        statement_of(keys, node, action, at)
            .to_event_builder()
            .finalize(publisher)
            .expect("sign")
    }

    /// What `node` says of `keys` at `at`.
    fn statement_of(keys: &Keys, node: u8, action: Action, at: u64) -> SignedStatement {
        let (sk, pk) = node_key(node);
        let statement = Statement::new(
            action,
            Network::Regtest,
            &keys.public_key().to_hex(),
            pk,
            at,
        )
        .expect("statement");
        let node_signature = sign_ln_message(statement.text().as_bytes(), &sk);
        SignedStatement {
            statement,
            node_signature,
        }
    }

    async fn notes(relays: &[String], keys: &Keys, times: &[u64]) {
        for (i, at) in times.iter().enumerate() {
            let event = EventBuilder::new(Kind::TextNote, format!("note {i}"))
                .custom_created_at(Timestamp::from(*at))
                .finalize(keys)
                .expect("sign");
            publish(&event, relays).await.expect("publish");
        }
    }

    fn note_at(keys: &Keys, at: u64, n: usize) -> Event {
        EventBuilder::new(Kind::TextNote, format!("note {n}"))
            .custom_created_at(Timestamp::from(at))
            .finalize(keys)
            .expect("sign")
    }

    fn message(message: RelayMessage<'static>) -> RelayNotification {
        RelayNotification::Message {
            message: Box::new(message),
        }
    }

    #[test]
    fn a_page_ends_only_on_its_own_eose() {
        let keys = Keys::generate();
        let id = SubscriptionId::new("ours");
        let other = SubscriptionId::new("theirs");
        let mut page = PageBuf::new(Filter::new().kind(Kind::TextNote), 10);
        let mut step = |n| page_step(&mut page, &id, n);
        let first = note_at(&keys, 1, 0);
        assert_eq!(
            step(message(RelayMessage::event(id.clone(), first.clone()))),
            None
        );
        // A repeat is not kept twice.
        assert_eq!(step(message(RelayMessage::event(id.clone(), first))), None);
        // Another subscription's event and EOSE are not ours.
        assert_eq!(
            step(message(RelayMessage::event(
                other.clone(),
                note_at(&keys, 2, 1)
            ))),
            None
        );
        assert_eq!(step(message(RelayMessage::eose(other.clone()))), None);
        // A request to authenticate first is waited past: the SDK asks again.
        assert_eq!(
            step(message(RelayMessage::closed(
                id.clone(),
                "auth-required: log in"
            ))),
            None
        );
        assert_eq!(
            step(message(RelayMessage::eose(id.clone()))),
            Some(PageEnd::Stored)
        );
        assert_eq!(page.events.len(), 1);
    }

    #[test]
    fn a_page_keeps_no_more_than_it_asked_for() {
        let keys = Keys::generate();
        let id = SubscriptionId::new("ours");
        let mut page = PageBuf::new(Filter::new().kind(Kind::TextNote), 3);
        for n in 0..3 {
            let event = message(RelayMessage::event(id.clone(), note_at(&keys, 1, n)));
            assert_eq!(page_step(&mut page, &id, event), None);
        }
        let fourth = message(RelayMessage::event(id.clone(), note_at(&keys, 1, 3)));
        assert!(matches!(
            page_step(&mut page, &id, fourth),
            Some(PageEnd::Cut(_))
        ));
        assert_eq!(page.events.len(), 3);
    }

    #[test]
    fn what_was_not_asked_for_takes_no_room_and_leaves_the_page_unproven() {
        let (ours, stranger) = (Keys::generate(), Keys::generate());
        let id = SubscriptionId::new("ours");
        let asked = Filter::new()
            .author(ours.public_key())
            .since(Timestamp::from(100));
        let mut page = PageBuf::new(asked, 2);
        let mut step = |n| page_step(&mut page, &id, n);
        // More strangers' events than the page has room for, and one of ours from before the
        // window: none is kept, and none ends the page.
        for n in 0..5 {
            let event = message(RelayMessage::event(id.clone(), note_at(&stranger, 200, n)));
            assert_eq!(step(event), None);
        }
        let early = message(RelayMessage::event(id.clone(), note_at(&ours, 99, 0)));
        assert_eq!(step(early), None);
        let wanted = message(RelayMessage::event(id.clone(), note_at(&ours, 100, 0)));
        assert_eq!(step(wanted), None);
        assert_eq!(
            step(message(RelayMessage::eose(id.clone()))),
            Some(PageEnd::Stored)
        );
        // A relay that does not filter as asked may hold more behind what it sent.
        assert!(page.strayed);
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].pubkey, ours.public_key());
    }

    #[test]
    fn a_page_cut_short_is_not_taken_for_its_end() {
        let id = SubscriptionId::new("ours");
        let mut events = PageBuf::new(Filter::new().kind(Kind::TextNote), 10);
        let disconnected = RelayNotification::RelayStatus {
            status: RelayStatus::Disconnected,
        };
        assert!(matches!(
            page_step(&mut events, &id, disconnected),
            Some(PageEnd::Cut(_))
        ));
        let refused = message(RelayMessage::closed(id.clone(), "rate-limited: slow down"));
        assert!(matches!(
            page_step(&mut events, &id, refused),
            Some(PageEnd::Cut(_))
        ));
        assert!(matches!(
            page_step(&mut events, &id, RelayNotification::AuthenticationFailed),
            Some(PageEnd::Cut(_))
        ));
    }

    /// Runs `read_relay` against scripted pages, in order; past the script, pages are empty.
    async fn scripted(pages: Vec<Page>, max_pages: usize) -> RelayRead {
        let pages = std::sync::Mutex::new(pages.into_iter());
        let filter = Filter::new().kind(Kind::TextNote);
        read_relay(&filter, 10, max_pages, |_| {
            let next = pages.lock().expect("pages").next().unwrap_or(Page {
                events: Vec::new(),
                end: PageEnd::Stored,
                strayed: false,
            });
            async move { next }
        })
        .await
    }

    #[tokio::test]
    async fn a_cut_page_keeps_its_events_but_proves_nothing() {
        let keys = Keys::generate();
        // The first request runs out of time with the answer already in hand.
        let read = scripted(
            vec![Page {
                events: vec![note_at(&keys, 1_000, 0)],
                end: PageEnd::Cut("timed out".into()),
                strayed: false,
            }],
            8,
        )
        .await;
        assert_eq!(read.events.len(), 1, "the answer is kept");
        assert!(read.answered && !read.complete);

        // A relay that brings nothing and never finishes is unreachable, not read.
        let read = scripted(
            vec![Page {
                events: Vec::new(),
                end: PageEnd::Cut("relay Disconnected".into()),
                strayed: false,
            }],
            8,
        )
        .await;
        assert!(!read.answered && !read.complete);

        // Cut after a finished page: not read to the end.
        let read = scripted(
            vec![
                Page {
                    events: vec![note_at(&keys, 2_000, 1)],
                    end: PageEnd::Stored,
                    strayed: false,
                },
                Page {
                    events: Vec::new(),
                    end: PageEnd::Cut("relay Disconnected".into()),
                    strayed: false,
                },
            ],
            8,
        )
        .await;
        assert!(read.answered && !read.complete);

        // Finished pages, then an empty finished page: read to the end.
        let read = scripted(
            vec![Page {
                events: vec![note_at(&keys, 2_000, 1)],
                end: PageEnd::Stored,
                strayed: false,
            }],
            8,
        )
        .await;
        assert!(read.answered && read.complete);
    }

    #[tokio::test]
    async fn a_skipped_second_is_stepped_past_but_leaves_the_read_unproven() {
        let keys = Keys::generate();
        let full: Vec<Event> = (0..10).map(|n| note_at(&keys, 2_000, n)).collect();
        let read = scripted(
            vec![
                Page {
                    events: full.clone(),
                    end: PageEnd::Stored,
                    strayed: false,
                },
                // The relay's cap gives the same ten again: nothing new in that second.
                Page {
                    events: full,
                    end: PageEnd::Stored,
                    strayed: false,
                },
                Page {
                    events: vec![note_at(&keys, 1_000, 99)],
                    end: PageEnd::Stored,
                    strayed: false,
                },
            ],
            8,
        )
        .await;
        assert!(
            read.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000)),
            "the older answer is still read"
        );
        assert!(!read.complete);
    }

    /// A page of all there is and a page cut by a low cap look the same. What is older tells them
    /// apart: a relay that held it back caps pages at that size, so it may hold more of the second
    /// before it as well.
    #[tokio::test]
    async fn a_small_page_is_the_end_only_if_nothing_older_comes() {
        let keys = Keys::generate();
        let page = |events: &[Event]| Page {
            events: events.to_vec(),
            end: PageEnd::Stored,
            strayed: false,
        };
        let one_second: Vec<Event> = (0..3).map(|n| note_at(&keys, 2_000, n)).collect();
        let older = [note_at(&keys, 1_000, 99)];
        // Three events are all it holds, or one.
        for held in [&one_second[..], &one_second[..1]] {
            let read = scripted(vec![page(held), page(held)], 8).await;
            assert_eq!(read.events.len(), held.len());
            assert!(read.complete);
        }
        // It gives three at most, and held an older one back.
        let capped = vec![page(&one_second), page(&one_second), page(&older)];
        let read = scripted(capped, 8).await;
        assert!(read.events.contains(&older[0]), "the older one is read");
        assert!(!read.complete);
        // Nothing is older than the first second there is.
        let first = [note_at(&keys, 0, 7)];
        let read = scripted(vec![page(&first), page(&first)], 2).await;
        assert!(read.complete);
    }

    #[test]
    fn the_merged_read_keeps_to_its_event_budget() {
        let keys = Keys::generate();
        let relay = |range: std::ops::Range<usize>| RelayRead {
            events: range.map(|n| note_at(&keys, 1_000 + n as u64, n)).collect(),
            answered: true,
            complete: true,
            error: None,
        };
        // Two relays with different histories, both read to the end, more than the budget.
        let merged = merge_reads(
            [
                ("a".to_string(), relay(0..6)),
                ("b".to_string(), relay(6..12)),
            ],
            8,
        )
        .expect("read");
        assert_eq!(merged.events.len(), 8);
        assert!(!merged.complete, "what the budget left out was not read");

        // Within the budget, and an unreachable relay left out: complete.
        let merged = merge_reads(
            [
                ("a".to_string(), relay(0..6)),
                ("down".to_string(), RelayRead::default()),
            ],
            8,
        )
        .expect("read");
        assert_eq!(merged.events.len(), 6);
        assert!(merged.complete);

        // No relay answered at all: an error, not an empty read.
        assert!(merge_reads([("down".to_string(), RelayRead::default())], 8).is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_paged_read_reaches_the_oldest_event_or_says_it_did_not() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let keys = Keys::generate();
        let times: Vec<u64> = (0..25).map(|i| 1_000 + i).collect();
        notes(&relays, &keys, &times).await;
        let client = connected(&relays).await.expect("connect");
        let filter = Filter::new().kind(Kind::TextNote).author(keys.public_key());

        // Pages of 10: the read goes on until a page comes back empty.
        let all = fetch_paged(&client, filter.clone(), 10, 8)
            .await
            .expect("read");
        assert!(all.complete);
        assert_eq!(all.events.len(), 25);
        assert!(
            all.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000))
        );

        // A budget of two pages stops short of the oldest and says so.
        let short = fetch_paged(&client, filter.clone(), 10, 2)
            .await
            .expect("read");
        assert!(!short.complete);
        assert!(
            !short
                .events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000))
        );

        // Three pages bring all 25 events, but no empty page yet: not proof of the end.
        let unproven = fetch_paged(&client, filter, 10, 3).await.expect("read");
        assert_eq!(unproven.events.len(), 25);
        assert!(!unproven.complete, "a short page is not the end");
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outcome_completeness_accounts_for_the_trusted_read() {
        use mostro_core::outcome::KIND_LIQUIDITY_OUTCOME;

        let author = Keys::generate();
        let nodes = [node_key(1).1.to_string()];
        let event = EventBuilder::new(Kind::Custom(KIND_LIQUIDITY_OUTCOME), "")
            .tag(Tag::custom("n", vec![nodes[0].clone()]))
            .custom_created_at(Timestamp::from(1_000))
            .finalize(&author)
            .expect("sign");
        let relay = Fake {
            author_way: Some(Way::BreaksOff),
            ..Fake::holding(vec![(1_000, event.as_json())])
        };
        let client = connected(&[relay.run().await]).await.expect("connect");

        let broad = fetch_outcomes(&client, &nodes, &[]).await.expect("read");
        assert!(broad.complete);
        assert_eq!(broad.events, vec![event]);

        let merged = fetch_outcomes(&client, &nodes, &[author.public_key()])
            .await
            .expect("read");
        assert!(!merged.complete);
        assert_eq!(merged.events, broad.events);
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_flood_in_one_second_does_not_hide_an_older_answer() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let keys = Keys::generate();
        // An answer, then a flood all in one later second, more than a page.
        notes(&relays, &keys, &[1_000]).await;
        notes(&relays, &keys, &[2_000; 12]).await;
        let client = connected(&relays).await.expect("connect");
        let filter = Filter::new().kind(Kind::TextNote).author(keys.public_key());
        let read = fetch_paged(&client, filter, 10, 8).await.expect("read");
        assert!(
            read.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000)),
            "the answer behind the flood is read"
        );
        // The page cap hid part of that one second: the read cannot prove it saw everything.
        assert!(!read.complete, "a skipped second is not proof of the end");
        client.shutdown().await;
    }

    /// A message (kind 14) from `from` to `to`, its content of no matter here.
    fn letter(from: &Keys, to: &PublicKey, at: u64, n: usize) -> Event {
        EventBuilder::new(Kind::PrivateDirectMessage, format!("letter {n}"))
            .tag(Tag::public_key(*to))
            .custom_created_at(Timestamp::from(at))
            .finalize(from)
            .expect("sign")
    }

    /// A stranger's flood, newer than the instance's answer and as much as the read's whole
    /// budget: the answer is read, and the read knows it saw everything (AUD-11).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_strangers_flood_takes_nothing_from_the_instances_messages() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let (instance, stranger, trade) = (Keys::generate(), Keys::generate(), Keys::generate());
        let us = trade.public_key();
        let answer = letter(&instance, &us, 1_000, 0);
        publish(&answer, &relays).await.expect("publish");
        for n in 0..30 {
            let junk = letter(&stranger, &us, 2_000 + n as u64, n);
            publish(&junk, &relays).await.expect("publish");
        }
        let client = connected(&relays).await.expect("connect");
        let since = Timestamp::from(500);

        // Whoever wrote them, as it was asked before: three pages of ten end in the flood.
        let anyone = Filter::new()
            .kind(Kind::PrivateDirectMessage)
            .pubkey(us)
            .since(since);
        let flooded = fetch_paged(&client, anyone, 10, 3).await.expect("read");
        assert!(!flooded.complete);
        assert!(!flooded.events.contains(&answer));

        let ours = mail(instance.public_key(), [us], since);
        let read = fetch_paged(&client, ours, 10, 3).await.expect("read");
        assert!(read.complete);
        assert_eq!(read.events, vec![answer]);
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn mail_is_read_by_instance_and_handed_out_by_trade_key() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let [first, second, stranger] = [(); 3].map(|()| Keys::generate());
        let [a, b] = [(); 2].map(|()| Keys::generate().public_key());
        let to_a = letter(&first, &a, 1_000, 0);
        let to_b = letter(&second, &b, 1_000, 1);
        for event in [
            &to_a,
            &to_b,
            &letter(&stranger, &a, 1_002, 2),
            // An instance's word to a run that is not on it.
            &letter(&second, &a, 1_003, 3),
            // From before the window.
            &letter(&first, &a, 999, 4),
        ] {
            publish(event, &relays).await.expect("publish");
        }
        let client = connected(&relays).await.expect("connect");
        let (first, second) = (first.public_key(), second.public_key());
        let wanted = BTreeMap::from([(first, vec![a]), (second, vec![b])]);
        let mail = fetch_instance_mail(&client, wanted, Timestamp::from(1_000)).await;
        client.shutdown().await;
        assert_eq!(mail_for(&mail, &a, &first), Ok((vec![to_a], true)));
        assert_eq!(mail_for(&mail, &b, &second), Ok((vec![to_b], true)));
    }

    #[test]
    fn a_read_that_failed_costs_its_own_runs_only() {
        let [instance, other] = [(); 2].map(|()| Keys::generate());
        let a = Keys::generate().public_key();
        let answer = letter(&instance, &a, 1_000, 0);
        let (instance, other) = (instance.public_key(), other.public_key());
        let read = |complete| {
            Ok(Paged {
                events: vec![answer.clone()],
                complete,
                silent: Vec::new(),
            })
        };
        let mail = InstanceMail::from([
            (instance, read(true)),
            (other, Err("relay gone".to_string())),
        ]);
        // The run on the instance that was read goes on, whatever came of the other.
        let ok = mail_for(&mail, &a, &instance);
        assert_eq!(ok, Ok((vec![answer.clone()], true)));
        assert_eq!(mail_for(&mail, &a, &other), Err("relay gone".into()));
        // Cut short, a read proves nothing.
        let mail = InstanceMail::from([(instance, read(false))]);
        let cut = mail_for(&mail, &a, &instance);
        assert_eq!(cut, Ok((vec![answer.clone()], false)));
        assert!(mail_for(&InstanceMail::new(), &a, &instance).is_err());
    }

    /// A relay that sends what it was not asked for has answered: it is not taken for one that is
    /// down, and what it may hold back leaves the merged read incomplete, whatever another says.
    #[tokio::test]
    async fn a_relay_that_strays_leaves_the_merged_read_incomplete() {
        let keys = Keys::generate();
        let kept = note_at(&keys, 1_000, 0);
        let end_of = |events: Vec<Event>, end, strayed| Page {
            events,
            end,
            strayed,
        };
        let honest = || async {
            let empty = |_| async { end_of(Vec::new(), PageEnd::Stored, false) };
            read_relay(&Filter::new(), 10, 3, empty).await
        };
        for end in [PageEnd::Stored, PageEnd::Cut("timed out".into())] {
            let astray = |_| async { end_of(Vec::new(), end.clone(), true) };
            let read = read_relay(&Filter::new(), 10, 3, astray).await;
            assert!(read.answered && !read.complete, "{read:?}");
            let reads = [("a".to_string(), read), ("b".to_string(), honest().await)];
            assert!(!merge_reads(reads, 100).expect("two answered").complete);
        }
        // What it sent that was asked for is kept, and its older pages are read on.
        let mut pages = vec![
            end_of(Vec::new(), PageEnd::Stored, false),
            end_of(vec![kept.clone()], PageEnd::Stored, true),
        ];
        let read = read_relay(&Filter::new(), 10, 3, |_| {
            let page = pages.pop().expect("two pages");
            async move { page }
        })
        .await;
        assert_eq!((read.events, read.complete), (vec![kept], false));
        assert!(pages.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_relay_is_paged_on_its_own() {
        // A holds the answer behind a run of newer events; B holds one old event. A cursor
        // shared between them would jump from A's page straight to B's old event.
        let a = MockRelay::run().await.expect("relay a");
        let b = MockRelay::run().await.expect("relay b");
        let on_a = vec![a.url().await.to_string()];
        let on_b = vec![b.url().await.to_string()];
        let keys = Keys::generate();
        let mut times = vec![1_000];
        times.extend((1..=25).map(|i| 1_000 + i));
        notes(&on_a, &keys, &times).await;
        notes(&on_b, &keys, &[100]).await;
        let both = [on_a, on_b].concat();
        let client = connected(&both).await.expect("connect");
        let filter = Filter::new().kind(Kind::TextNote).author(keys.public_key());
        let read = fetch_paged(&client, filter, 10, 8).await.expect("read");
        assert!(read.complete);
        assert!(
            read.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(1_000))
        );
        assert!(
            read.events
                .iter()
                .any(|e| e.created_at == Timestamp::from(100))
        );
        assert_eq!(read.events.len(), 27);
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn publishes_and_reads_back_verified_statements() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let keys = Keys::generate();
        let (_, node) = node_key(1);
        let node_hex = node.to_string();

        let report = publish(&binding(&keys, 1, Action::Bind, 1_000), &relays)
            .await
            .expect("publish");
        assert_eq!(report.accepted.len(), 1);
        assert!(report.failed.is_empty());

        let seen = fetch_statement(&node_hex, &relays).await.expect("fetch");
        assert!(is_bound(
            &node,
            &keys.public_key().to_hex(),
            Network::Regtest,
            seen.iter(),
            1_000
        ));
        // Another node's binding does not count for this one, also not a newer one.
        publish(&binding(&keys, 2, Action::Bind, 2_000), &relays)
            .await
            .expect("publish");
        assert_eq!(fetch_statement(&node_hex, &relays).await, Ok(seen));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn forged_events_on_a_relay_are_dropped() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let (_, node) = node_key(1);
        let node_hex = node.to_string();
        // Same kind and `d` tag, signed by a stranger, with no valid node signature.
        let forged = EventBuilder::new(Kind::Custom(KIND_NODE_BINDING), "")
            .tags([
                Tag::identifier(node_hex.clone()),
                Tag::custom("node", vec![node_hex.clone()]),
                Tag::custom("network", vec!["regtest".to_string()]),
                Tag::custom("statement", vec!["nostr-node-binding:v1:bind".to_string()]),
                Tag::custom("node_sig", vec!["y".repeat(104)]),
            ])
            .finalize(&Keys::generate())
            .expect("sign");
        publish(&forged, &relays)
            .await
            .expect("the relay stores it");
        assert_eq!(fetch_statement(&node_hex, &relays).await, Ok(None));
    }

    /// Anyone may publish what names a node. A take must find the binding behind it, or say that it
    /// could not look: it must not take a bound node for one that is not.
    #[tokio::test(flavor = "multi_thread")]
    async fn strangers_events_do_not_make_a_bound_node_look_unbound() {
        let keys = Keys::generate();
        let (_, key) = node_key(1);
        let node = key.to_string();
        let bound = (100, binding(&keys, 1, Action::Bind, 100).as_json());
        let revoked = (200, binding(&keys, 1, Action::Revoke, 200).as_json());
        let latest = async |fakes: Vec<Fake>| {
            let mut relays = Vec::new();
            for fake in fakes {
                relays.push(fake.run().await);
            }
            let latest = fetch_statement(&node, &relays).await?;
            Ok::<_, String>(latest.map(|signed| signed.statement.action))
        };
        // More than a relay gives for one request, and newer than the binding.
        let mut rows = flood(&node, 1_000, 250, &[]);
        rows.push(bound.clone());
        let flooded = Fake::holding(rows);
        assert_eq!(latest(vec![flooded.clone()]).await, Ok(Some(Action::Bind)));
        // More than is read of one relay, and a relay that breaks off.
        let mut rows = flood(&node, 1_000, 4_100, &[]);
        rows.push(bound.clone());
        let too_many = Fake::holding(rows);
        let cut = Fake {
            ways: vec![Way::BreaksOff],
            ..flooded
        };
        for fake in [too_many, cut] {
            let why = latest(vec![fake]).await.expect_err("nothing is proven");
            assert!(why.contains("could not all be read"), "{why}");
        }
        // A revocation that one relay does not find by the node's name is found by the key.
        let shy = Fake {
            finds: Finds::Nothing,
            ..Fake::holding(vec![revoked])
        };
        let both = vec![Fake::holding(vec![bound.clone()]), shy];
        assert_eq!(latest(both).await, Ok(Some(Action::Revoke)));
        // One that gives nothing is left out, and a node nobody speaks of is bound to nothing.
        let mute = Fake {
            ways: vec![Way::Refuses],
            ..Fake::default()
        };
        let both = vec![mute, Fake::holding(vec![bound])];
        assert_eq!(latest(both).await, Ok(Some(Action::Bind)));
        assert_eq!(latest(vec![Fake::default()]).await, Ok(None));
    }

    /// A binding can run out while what its key published is read, and one that is dated ahead can
    /// begin to count. Then another one decides, and it must not count: only what its own key
    /// published shows whether it was revoked, and nobody asked for that.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_binding_does_not_count_when_it_becomes_the_newest_meanwhile() {
        let (old, new) = (Keys::generate(), Keys::generate());
        let node = node_key(1).1.to_string();
        let soon = Timestamp::now().as_secs() + 2;
        let runs_out = statement_of(&new, 1, Action::Bind, 300)
            .to_event_builder()
            .tag(Tag::expiration(Timestamp::from(soon)))
            .finalize(&new)
            .expect("sign");
        let ahead = soon + MAX_FUTURE_SKEW_SECS;
        let begins = binding(&new, 1, Action::Bind, ahead);
        // The one that decides then is revoked, and only a question for its key brings that. On a
        // slow computer it decides before a key is known, and then its key is asked.
        let look = async |event: Event, revoked: Event| {
            let shows = Fake {
                slow: Duration::from_secs(4),
                ..Fake::holding(vec![
                    (event.created_at.as_secs(), event.as_json()),
                    (100, binding(&old, 1, Action::Bind, 100).as_json()),
                ])
            };
            let shy = Fake {
                finds: Finds::Nothing,
                ..Fake::holding(vec![(revoked.created_at.as_secs(), revoked.as_json())])
            };
            let relays = [shows.run().await, shy.run().await];
            match fetch_statement(&node, &relays).await {
                Err(why) => assert!(why.contains("another of its bindings"), "{why}"),
                Ok(decides) => {
                    let revoked = SignedStatement::from_event(&revoked).expect("verifies");
                    assert_eq!(decides, Some(revoked));
                }
            }
        };
        tokio::join!(
            look(runs_out, binding(&old, 1, Action::Revoke, 200)),
            look(begins, binding(&new, 1, Action::Revoke, ahead)),
        );
    }

    /// A relay that takes its time holds up nobody who waits for the answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_ends_in_time_and_says_that_it_is_not_all() {
        let keys = Keys::generate();
        let row = |at: u64| (at, note_at(&keys, at, 0).as_json());
        let slow = Fake {
            slow: Duration::from_millis(400),
            ..Fake::holding((1..=6).map(row).collect())
        };
        let client = connected(&[slow.run().await]).await.expect("connect");
        let filter = Filter::new().author(keys.public_key());
        let began = Instant::now();
        let limit = Duration::from_millis(1_000);
        let read = fetch_paged_within(limit, &client, filter, 2, MAX_PAGES).await;
        let read = read.expect("it gave something");
        assert!(began.elapsed() < Duration::from_millis(1_900));
        assert!(!read.complete);
        assert!((1..6).contains(&read.events.len()), "{}", read.events.len());
        client.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_the_newest_order_the_instance_signed_and_nothing_forged() {
        use mostro_core::lease_message::LeaseOffer;
        use mostro_core::lease_order::LeaseOrderStatus;
        use nostr_sdk::prelude::Timestamp;

        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let (instance, seller, forger) = (Keys::generate(), Keys::generate(), Keys::generate());
        let (_, node) = node_key(1);
        let offer = LeaseOffer {
            network: Network::Regtest,
            seller_node: node.to_string(),
            binding: binding(&seller, 1, Action::Bind, 1_000).as_json(),
            min_capacity_sat: 1_000_000,
            max_capacity_sat: 5_000_000,
            duration_blocks: 4_320,
            fee_base_sat: 1_000,
            fee_ppm: 2_500,
            upfront_percent: 100,
            min_confirmations: 3,
            announce: true,
            expires_at: 2_000_000_000,
            bond_sat: 0,
            rules: Default::default(),
        };
        let id = Uuid::new_v4();
        let order = |status, at: u64, keys: &Keys| {
            LeaseOrder::from_offer(id, status, &offer)
                .expect("order")
                .to_event_builder()
                .custom_created_at(Timestamp::from(at))
                .finalize(keys)
                .expect("event")
        };

        let none = fetch_lease_order(id, &instance.public_key(), &relays).await;
        assert_eq!(none, Ok(None));

        publish(&order(LeaseOrderStatus::Pending, 1_000, &instance), &relays)
            .await
            .expect("publish");
        // A later "order" under the same id from someone else changes nothing.
        let mut cheaper = offer.clone();
        cheaper.fee_ppm = 1;
        let forged = LeaseOrder::from_offer(id, LeaseOrderStatus::Pending, &cheaper)
            .expect("order")
            .to_event_builder()
            .custom_created_at(Timestamp::from(5_000))
            .finalize(&forger)
            .expect("event");
        publish(&forged, &relays).await.expect("publish");
        let found = fetch_lease_order(id, &instance.public_key(), &relays)
            .await
            .expect("fetch")
            .expect("the order");
        assert_eq!(found.status, LeaseOrderStatus::Pending);
        assert_eq!(found.fee_ppm, 2_500);
        assert_eq!(found.seller_node, node);

        // The instance's own newer status replaces the old one.
        publish(
            &order(LeaseOrderStatus::InProgress, 2_000, &instance),
            &relays,
        )
        .await
        .expect("publish");
        let found = fetch_lease_order(id, &instance.public_key(), &relays)
            .await
            .expect("fetch")
            .expect("the order");
        assert_eq!(found.status, LeaseOrderStatus::InProgress);
        // Another order id is not found.
        let other = fetch_lease_order(Uuid::new_v4(), &instance.public_key(), &relays).await;
        assert_eq!(other, Ok(None));
    }

    #[tokio::test]
    async fn no_relays_is_an_error() {
        let event = binding(&Keys::generate(), 1, Action::Bind, 1_000);
        assert!(publish(&event, &[]).await.is_err());
        assert!(fetch_statement("02", &[]).await.is_err());
    }

    #[test]
    fn the_instances_node_is_the_one_its_newest_binding_names() {
        let instance = Keys::generate();
        let now = 1_000;
        let read = |events: &[Event]| -> Vec<_> {
            let read = events.iter().map(SignedStatement::from_event);
            read.map(|signed| signed.expect("verifies")).collect()
        };
        let node = |n: u8| node_key(n).1.to_string();
        // The same in whatever order the relays return them.
        let pick = |events: &[Event]| {
            let mut read = read(events);
            let on = Network::Regtest;
            let found = newest_instance_node(&read, &instance.public_key(), on, now);
            read.reverse();
            let other_way = newest_instance_node(&read, &instance.public_key(), on, now);
            assert_eq!(found, other_way);
            found
        };
        assert_eq!(pick(&[]), None);
        let first = binding(&instance, 1, Action::Bind, 100);
        assert_eq!(pick(std::slice::from_ref(&first)), Some(node(1)));
        // A newer binding wins.
        let moved = binding(&instance, 2, Action::Bind, 300);
        assert_eq!(pick(&[first.clone(), moved.clone()]), Some(node(2)));
        // A revocation leaves the instance without that node, also one of the same second. Another
        // node that is still bound to it is its node then: relays keep only the newest event of
        // each node, so what the revoked one was bound for, and when, does not show.
        for at in [300, 400] {
            let revoked = binding(&instance, 2, Action::Revoke, at);
            assert_eq!(pick(&[moved.clone(), revoked.clone()]), None);
            assert_eq!(pick(std::slice::from_ref(&revoked)), None);
            assert_eq!(pick(&[first.clone(), revoked]), Some(node(1)));
        }
        // So an instance that moved and revoked its old node, then or later, has the new one.
        for at in [300, 400] {
            let left = binding(&instance, 1, Action::Revoke, at);
            assert_eq!(pick(&[moved.clone(), left]), Some(node(2)));
        }
        // Of one second two nodes give one answer.
        let two = [1, 2].map(|n| binding(&instance, n, Action::Bind, 300));
        assert_eq!(pick(&two), Some(node(1).max(node(2))));
        // Someone else's binding does not count, nor one too far ahead of our clock.
        let other = binding(&Keys::generate(), 3, Action::Bind, 900);
        assert_eq!(pick(&[first.clone(), other]), Some(node(1)));
        let ahead = |secs| binding(&instance, 3, Action::Bind, now + secs);
        assert_eq!(pick(&[first.clone(), ahead(601)]), Some(node(1)));
        assert_eq!(pick(&[first.clone(), ahead(600)]), Some(node(3)));
        // Nor another network's.
        let on = Network::Signet;
        let found = newest_instance_node(&read(&[first]), &instance.public_key(), on, now);
        assert_eq!(found, None);
    }

    /// A node signs its revocation, and anyone may publish it. So may another key's holder publish a
    /// newer binding of the node to that key.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_that_left_under_another_key_is_not_the_instances() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let (instance, other) = (Keys::generate(), Keys::generate());
        let key = instance.public_key();
        let node = |n: u8| Some(node_key(n).1.to_string());
        let found = async || fetch_instance_node(&key, Network::Regtest, &relays).await;
        assert_eq!(found().await, Ok(None));
        let steps = [
            (binding(&instance, 1, Action::Bind, 100), node(1)),
            (binding(&instance, 2, Action::Bind, 200), node(2)),
            (binding(&instance, 3, Action::Bind, 300), node(3)),
            // Another key's word that is older than the binding ends nothing.
            (
                published(&other, &instance, 3, Action::Revoke, 299),
                node(3),
            ),
            // The instance's own binding is still there each time, and the newest of its key.
            (
                published(&other, &instance, 3, Action::Revoke, 300),
                node(2),
            ),
            (binding(&other, 2, Action::Bind, 400), node(1)),
            (published(&other, &instance, 1, Action::Revoke, 400), None),
        ];
        for (event, now) in steps {
            publish(&event, &relays).await.expect("publish");
            assert_eq!(found().await, Ok(now), "after {}", event.created_at);
        }
        let none = fetch_instance_node(&key, Network::Regtest, &[]).await;
        assert!(none.is_err());
    }

    /// The instance's node is one that a payment would go to now, or none is given. An older node
    /// does not stand in for one that could not be read.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_instances_node_that_cannot_be_read_again_is_an_error() {
        let instance = Keys::generate();
        let key = instance.public_key();
        let holds = |node: u8, at: u64| {
            let event = binding(&instance, node, Action::Bind, at);
            Fake::holding(vec![(at, event.as_json())])
        };
        let node = |n: u8| Ok(Some(node_key(n).1.to_string()));
        let within = async |limit, fakes: Vec<Fake>| {
            let mut relays = Vec::new();
            for fake in fakes {
                relays.push(fake.run().await);
            }
            instance_node_within(limit, &key, Network::Regtest, &relays).await
        };
        let found = async |fakes| within(NODE_TIMEOUT, fakes).await;
        let half = |found: Result<Option<String>, String>, n: usize| {
            let why = found.expect_err("no node");
            assert!(why.contains("could not all be read"), "{n}: {why}");
        };
        // A relay that answers so many requests, and the next one in this `way`: three for what the
        // instance published, three for all that names the node, two for what was published of it.
        const ALL: usize = 8;
        let then = |n, way| Fake {
            ways: [vec![Way::Well; n], vec![way, Way::Well]].concat(),
            ..holds(2, 200)
        };
        for n in 0..ALL {
            half(found(vec![then(n, Way::Refuses)]).await, n);
        }
        assert_eq!(found(vec![then(ALL, Way::Refuses)]).await, node(2));
        // Another relay still answers, and knows only the node before.
        for n in 1..ALL {
            half(found(vec![then(n, Way::Refuses), holds(1, 100)]).await, n);
        }
        half(found(vec![then(0, Way::BreaksOff), holds(1, 100)]).await, 0);
        let both = vec![then(ALL, Way::Refuses), holds(1, 100)];
        assert_eq!(found(both).await, node(2));
        // One that gave nothing at first tells of the newer node when it is asked about the older.
        let late = vec![then(0, Way::Refuses), holds(1, 100)];
        assert_eq!(found(late).await, node(2));
        // One that never gives anything is left out, as it is before a payment.
        let mute = Fake {
            ways: vec![Way::Refuses],
            ..holds(2, 200)
        };
        assert_eq!(found(vec![mute, holds(1, 100)]).await, node(1));
        // One that finds nothing by the node's name could miss a revocation as well, until another
        // shows the binding.
        let unnamed = || Fake {
            finds: Finds::Nothing,
            ..holds(2, 200)
        };
        half(found(vec![unnamed()]).await, 0);
        assert_eq!(found(vec![unnamed(), holds(2, 200)]).await, node(2));
        // It takes no longer than it may.
        let slow = |secs| Fake {
            slow: Duration::from_secs(secs),
            ..holds(2, 200)
        };
        half(within(Duration::from_secs(2), vec![slow(5)]).await, 0);
        assert_eq!(found(vec![slow(1)]).await, node(2));
    }

    /// A relay can take a connection and then say nothing, or not even finish the handshake. Neither
    /// is waited for again at each node, so the others still have their time: every start that needs
    /// the node would fail for as long as that relay is so.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_relay_that_never_answers_leaves_time_for_the_others() {
        let silent = async |shakes_hands: bool| {
            let bound = tokio::net::TcpListener::bind("127.0.0.1:0").await;
            let listener = bound.expect("bind");
            let url = format!("ws://{}", listener.local_addr().expect("address"));
            tokio::spawn(async move {
                let (mut open, mut raw) = (Vec::new(), Vec::new());
                while let Ok((stream, _)) = listener.accept().await {
                    if shakes_hands {
                        open.push(tokio_tungstenite::accept_async(stream).await);
                    } else {
                        raw.push(stream);
                    }
                }
            });
            url
        };
        let instance = Keys::generate();
        let key = instance.public_key();
        let bound = binding(&instance, 1, Action::Bind, 100);
        let holds = || Fake::holding(vec![(100, bound.as_json())]);
        let shut = [silent(false).await, holds().run().await];
        let both = [silent(true).await, silent(false).await, holds().run().await];
        let find = async |relays: &[String]| {
            let began = Instant::now();
            let found = fetch_instance_node(&key, Network::Regtest, relays).await;
            assert_eq!(found, Ok(Some(node_key(1).1.to_string())));
            began.elapsed()
        };
        let (shut, both) = tokio::join!(find(&shut), find(&both));
        assert!(shut < CONNECT_TIMEOUT + RELAY_TIMEOUT / 2, "{shut:?}");
        assert!(both < NODE_TIMEOUT, "{both:?}");
        let none = fetch_instance_node(&key, Network::Regtest, &[silent(false).await]).await;
        let why = none.expect_err("no relay");
        assert!(why.contains("no relay could be reached"), "{why}");
    }

    /// Nodes cost nothing to make, so an instance's key can name any number of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn only_so_many_nodes_of_an_instance_are_looked_at() {
        let relay = MockRelay::run().await.expect("relay");
        let relays = vec![relay.url().await.to_string()];
        let (instance, other) = (Keys::generate(), Keys::generate());
        let key = instance.public_key();
        let most = MAX_INSTANCE_NODES as u8;
        for n in 1..=most + 1 {
            let bound = binding(&instance, n, Action::Bind, 100 + u64::from(n));
            publish(&bound, &relays).await.expect("publish");
        }
        let revoked = |n: u8| published(&other, &instance, n, Action::Revoke, 300);
        for n in 3..=most + 1 {
            publish(&revoked(n), &relays).await.expect("publish");
        }
        let found = fetch_instance_node(&key, Network::Regtest, &relays).await;
        assert_eq!(found, Ok(Some(node_key(2).1.to_string())));
        publish(&revoked(2), &relays).await.expect("publish");
        let found = fetch_instance_node(&key, Network::Regtest, &relays).await;
        assert!(found.is_err(), "{found:?}");
    }

    /// An info event (kind 38385) signed by `keys` at `at`, with `tags` as `[name, value]`.
    fn info(keys: &Keys, at: u64, tags: &[(&str, &str)]) -> Event {
        EventBuilder::new(Kind::Custom(NOSTR_INFO_EVENT_KIND), "")
            .tags(
                tags.iter()
                    .map(|(name, value)| Tag::custom(*name, vec![value.to_string()])),
            )
            .custom_created_at(nostr_sdk::prelude::Timestamp::from(at))
            .finalize(keys)
            .expect("sign")
    }

    /// The liquidity revision comes from the newest info event the instance signed, as its
    /// proof of work does (#115). A tag that is missing or not a number is no revision, and
    /// someone else's event says nothing.
    #[test]
    fn the_liquidity_revision_is_read_from_the_newest_info_event() {
        let instance = Keys::generate();
        let key = instance.public_key();
        let old = info(&instance, 100, &[("pow", "2")]);
        let new = info(&instance, 200, &[("pow", "3"), ("liquidity_revision", "1")]);
        let read = |events: &[Event]| newest_instance_info(events, &key);
        assert_eq!(read(&[]), None);
        let both = InstanceInfo {
            pow: Some(3),
            liquidity_revision: Some(1),
            created_at: 200,
        };
        assert_eq!(read(&[old.clone(), new.clone()]), Some(both));
        assert_eq!(read(&[new.clone(), old.clone()]), Some(both));
        assert_eq!(
            read(std::slice::from_ref(&old)),
            Some(InstanceInfo {
                pow: Some(2),
                liquidity_revision: None,
                created_at: 100,
            })
        );
        let garbled = info(
            &instance,
            300,
            &[("pow", "3"), ("liquidity_revision", "one")],
        );
        assert_eq!(
            read(&[new.clone(), garbled]).and_then(|info| info.liquidity_revision),
            None
        );
        // Two events made in the same second: the lower revision, in either order.
        let twin = info(&instance, 200, &[("pow", "3")]);
        for events in [[new.clone(), twin.clone()], [twin.clone(), new.clone()]] {
            assert_eq!(read(&events).and_then(|info| info.liquidity_revision), None);
        }
        let forged = info(&Keys::generate(), 900, &[("liquidity_revision", "1")]);
        assert_eq!(
            read(&[old, forged]).and_then(|info| info.liquidity_revision),
            None
        );
    }

    /// Read again, an instance's revision follows its info event, tag or no tag, but never back
    /// to an event older than the one it came from: a relay that missed the newest event can
    /// still serve an older one. A read that failed, or found no event (as when no relay
    /// answered in time), keeps what the instance had (#115).
    #[test]
    fn a_read_again_keeps_the_revision_of_the_newest_event_seen() {
        let instance = |liquidity_revision, info_at| InstanceConfig {
            pubkey: Keys::generate().public_key(),
            pow: 2,
            liquidity_revision,
            info_at,
        };
        let found = |liquidity_revision, created_at| {
            Ok(Some(InstanceInfo {
                pow: Some(2),
                liquidity_revision,
                created_at,
            }))
        };
        let after = |had: InstanceConfig, read| revision_after_read(&had, &read);
        // Nothing read yet: whatever is found.
        assert_eq!(
            after(instance(None, None), found(Some(1), 100)),
            (Some(1), Some(100))
        );
        // A newer event, or the same one again.
        let tagged = || instance(Some(1), Some(100));
        assert_eq!(after(tagged(), found(Some(2), 200)), (Some(2), Some(200)));
        assert_eq!(after(tagged(), found(Some(1), 100)), (Some(1), Some(100)));
        // The tag taken away in a newer event, then an older event with it, from a relay that
        // missed the newer one.
        assert_eq!(after(tagged(), found(None, 200)), (None, Some(200)));
        assert_eq!(
            after(instance(None, Some(200)), found(Some(1), 100)),
            (None, Some(200))
        );
        // Another event made in the same second: only a lower revision replaces it.
        assert_eq!(after(tagged(), found(None, 100)), (None, Some(100)));
        assert_eq!(
            after(instance(None, Some(100)), found(Some(1), 100)),
            (None, Some(100))
        );
        assert_eq!(after(tagged(), found(Some(2), 100)), (Some(1), Some(100)));
        // No event, or a failed read.
        assert_eq!(after(tagged(), Ok(None)), (Some(1), Some(100)));
        assert_eq!(after(instance(None, None), Ok(None)), (None, None));
        let failed = Err("fetch: closed".to_string());
        assert_eq!(after(tagged(), failed), (Some(1), Some(100)));
    }

    /// An instance is usable with a proof of work fixed in the configuration, or read from its
    /// info event. Its liquidity revision is only ever read: without a readable info event it has
    /// none, and no offer or take goes to it twice (#115).
    #[test]
    fn an_instance_is_settled_from_its_info_event_and_the_config() {
        let key = Keys::generate().public_key();
        let entry = |pow| InstanceEntry { pubkey: key, pow };
        let event = |pow, liquidity_revision| {
            Ok(Some(InstanceInfo {
                pow,
                liquidity_revision,
                created_at: 100,
            }))
        };

        let settled = instance_from_info(&entry(None), event(Some(4), Some(1))).expect("settled");
        assert_eq!(
            (settled.pow, settled.liquidity_revision, settled.info_at),
            (4, Some(1), Some(100))
        );
        assert_eq!(settled.repeats(), crate::config::Repeats::Answered);

        let fixed = instance_from_info(&entry(Some(0)), event(Some(4), Some(1))).expect("fixed");
        assert_eq!((fixed.pow, fixed.liquidity_revision), (0, Some(1)));

        // No info event, or relays that could not be asked: a fixed proof of work still serves,
        // with no revision; one left to the instance does not.
        for fetched in [Ok(None), Err("down".to_string())] {
            let fixed = instance_from_info(&entry(Some(0)), fetched.clone()).expect("fixed");
            assert_eq!(
                (fixed.pow, fixed.liquidity_revision, fixed.info_at),
                (0, None, None)
            );
            assert_eq!(fixed.repeats(), crate::config::Repeats::Once);
            assert!(instance_from_info(&entry(None), fetched).is_err());
        }
        // An info event with no revision, and one that asks too much work.
        let older = instance_from_info(&entry(None), event(Some(1), None)).expect("older");
        assert_eq!(older.repeats(), crate::config::Repeats::Once);
        assert!(instance_from_info(&entry(None), event(Some(MAX_POW_BITS + 1), Some(1))).is_err());
        assert!(instance_from_info(&entry(None), event(None, Some(1))).is_err());
    }
}
