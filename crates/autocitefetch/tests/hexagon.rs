//! Integration tests for the `hexagon` source: key validation, the Atom query,
//! the JSON fallback for an explicitly-versioned key, the CSL mapping, pacing,
//! and DOI chaining (via a mock `Fetcher`; the fixtures are synthetic, shaped
//! like Hexagon's responses).

use std::cell::{Cell, RefCell};
use std::collections::HashMap as StdMap;
use std::future::Future;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use autocitefetch::cachette::{Expiry, Fields, MemoryStore, NewValue, Store as _};
use autocitefetch::source::{DoiSource, HexagonSource, Source};
use autocitefetch::store::encode_item;
use autocitefetch::{
    BoxFuture, CitationManager, Clock, CslValue, Fetcher, FetchError, Fill, Interpreted,
    RefreshBatching, Request, Response, StoreCache, Timer, Timestamp, TopUp,
};
use serde_json::json;

// --- a minimal, always-ready block_on (mocks never truly pend) -------------

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..1_000_000 {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
    }
    panic!("future did not complete (a mock unexpectedly pended)");
}

// --- mocks -----------------------------------------------------------------

/// A clock the [`RecordingTimer`] advances, so that pacing is observable as
/// the times at which requests went out.
#[derive(Clone)]
struct SimClock(Rc<Cell<i64>>);

impl SimClock {
    fn new(ms: i64) -> Self {
        SimClock(Rc::new(Cell::new(ms)))
    }
}

impl Clock for SimClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(self.0.get())
    }
}

/// Records every sleep and advances the [`SimClock`] by it.
struct RecordingTimer {
    clock: SimClock,
    sleeps: Rc<RefCell<Vec<Duration>>>,
}

impl Timer for RecordingTimer {
    fn sleep(&self, dur: Duration) -> BoxFuture<'_, ()> {
        self.sleeps.borrow_mut().push(dur);
        self.clock.0.set(self.clock.0.get() + dur.as_millis() as i64);
        Box::pin(async {})
    }
}

/// One request the mock fetcher saw.
#[derive(Clone, Debug)]
struct Call {
    url: String,
    accept: Option<String>,
    /// The [`SimClock`] time it was made at.
    at: i64,
}

#[derive(Clone)]
enum Reply {
    Status(u16, Vec<u8>),
    Transport,
}

/// A URL → reply route table; an unrouted URL answers 404. Records each call.
struct MockFetcher {
    clock: SimClock,
    routes: StdMap<String, Reply>,
    calls: Rc<RefCell<Vec<Call>>>,
    /// How long each request takes, in [`SimClock`] milliseconds: the clock
    /// advances by this much after the call is recorded. Zero by default.
    latency_ms: i64,
}

impl MockFetcher {
    fn new(clock: &SimClock) -> Self {
        MockFetcher {
            clock: clock.clone(),
            routes: StdMap::new(),
            calls: Rc::new(RefCell::new(Vec::new())),
            latency_ms: 0,
        }
    }
    /// Make every request take `ms` milliseconds of simulated time.
    fn latency(mut self, ms: i64) -> Self {
        self.latency_ms = ms;
        self
    }
    fn route(mut self, url: &str, status: u16, body: &str) -> Self {
        self.routes
            .insert(url.into(), Reply::Status(status, body.as_bytes().to_vec()));
        self
    }
    fn reply(mut self, url: &str, reply: Reply) -> Self {
        self.routes.insert(url.into(), reply);
        self
    }
    /// A shared handle on the fetch log, taken before the fetcher is moved into
    /// a manager.
    fn calls(&self) -> Rc<RefCell<Vec<Call>>> {
        self.calls.clone()
    }
}

impl Fetcher for MockFetcher {
    fn fetch(&self, req: Request) -> BoxFuture<'_, Result<Response, FetchError>> {
        self.calls.borrow_mut().push(Call {
            url: req.url.clone(),
            accept: req.headers.get("accept").cloned(),
            at: self.clock.0.get(),
        });
        self.clock.0.set(self.clock.0.get() + self.latency_ms);
        let result = match self.routes.get(&req.url) {
            Some(Reply::Status(status, body)) => Ok(Response {
                status: *status,
                headers: Default::default(),
                body: body.clone(),
            }),
            Some(Reply::Transport) => Err(FetchError::Transport("connection refused".into())),
            None => Ok(Response {
                status: 404,
                headers: Default::default(),
                body: Vec::new(),
            }),
        };
        Box::pin(async move { result })
    }
}

/// The in-memory cache: cachette's `MemoryStore` behind `StoreCache`, as a
/// host would wire it.
type MemStore = StoreCache<MemoryStore>;

fn mem_store() -> MemStore {
    StoreCache::new(MemoryStore::new())
}

/// The ids the cache holds, sorted (ephemeral items excluded).
fn stored_ids(cache: &MemStore) -> Vec<String> {
    cache.with_store(|s| {
        let mut ids = Vec::new();
        s.list(&mut |info| ids.push(info.key)).unwrap();
        ids.sort();
        ids
    })
}

const DAY: i64 = 24 * 60 * 60 * 1000;
/// The time every test starts at.
const NOW: i64 = 100 * DAY;

/// Store `item` under `id` as an earlier run would have left it, hard-expired
/// for 3 days: past the source's 2-day `max_defer` (so it is refetched, not
/// deferred), and well inside the 14-day grace window (so a failed refetch
/// keeps serving it).
fn seed_stale(store: &MemStore, id: &str, item: CslValue) {
    let fields = Fields {
        expiry: Some(Expiry {
            stale_after: Timestamp::from_millis(NOW - 11 * DAY),
            expires: Timestamp::from_millis(NOW - 3 * DAY),
        }),
        ..Fields::default()
    };
    let value = NewValue::new(encode_item(&item).unwrap(), fields);
    store.with_store(|s| s.put(id, value)).unwrap();
}

type Mgr = CitationManager<MockFetcher, MemStore, SimClock, RecordingTimer>;

/// A manager with `src` registered as `hexagon` (and a `DoiSource` as `doi`),
/// and the log of the timer's sleeps.
fn manager(fetcher: MockFetcher, clock: &SimClock, src: HexagonSource) -> (Mgr, Rc<RefCell<Vec<Duration>>>) {
    let sleeps = Rc::new(RefCell::new(Vec::new()));
    let timer = RecordingTimer {
        clock: clock.clone(),
        sleeps: sleeps.clone(),
    };
    let mgr = CitationManager::new(fetcher, mem_store(), clock.clone(), timer)
        .register("hexagon", src)
        .unwrap()
        .register("doi", DoiSource::new())
        .unwrap();
    (mgr, sleeps)
}

fn cites(keys: &[&str]) -> Vec<(String, String)> {
    keys.iter()
        .map(|k| ("hexagon".to_string(), k.to_string()))
        .collect()
}

fn urls(calls: &Rc<RefCell<Vec<Call>>>) -> Vec<String> {
    calls.borrow().iter().map(|c| c.url.clone()).collect()
}

// --- canned responses -------------------------------------------------------

/// The Atom query URL the source builds for `ids`.
fn atom_url(ids: &[&str]) -> String {
    format!(
        "https://hexagonmath.org/api/query?id_list={}&max_results={}",
        ids.join(","),
        ids.len()
    )
}

/// The JSON record URL of the version `key`.
fn works_url(key: &str) -> String {
    format!("https://hexagonmath.org/api/v1/works/{key}")
}

/// One Atom `<entry>`, shaped like Hexagon's. `authors` are
/// `(name, contributorType)` pairs; `title` is inserted as XML source.
fn entry(
    idv: &str,
    title: &str,
    authors: &[(&str, &str)],
    published: &str,
    updated: &str,
    doi: Option<&str>,
) -> String {
    let mut a = String::new();
    for (name, kind) in authors {
        a.push_str(&format!(
            "    <author><name>{name}</name><mathlake:orcid>0000-0000-0000-0000</mathlake:orcid>\
             <mathlake:contributorType>{kind}</mathlake:contributorType></author>\n"
        ));
    }
    let doi = doi
        .map(|d| format!("    <arxiv:doi>{d}</arxiv:doi>\n"))
        .unwrap_or_default();
    format!(
        r#"  <entry>
    <title>{title}</title>
    <id>https://hexagonmath.org/abs/{idv}</id>
    <published>{published}</published>
    <updated>{updated}</updated>
    <summary>A synthetic abstract, which must not reach the item.</summary>
{a}    <link href="https://hexagonmath.org/abs/{idv}" rel="alternate" type="text/html" />
    <link href="https://hexagonmath.org/pdf/{idv}" rel="related" type="application/pdf" title="pdf" />
    <arxiv:primary_category term="math.CO" />
    <category term="math.CO" scheme="http://arxiv.org/schemas/atom" />
{doi}    <mathlake:identifier>hexagon:{idv}</mathlake:identifier>
    <mathlake:authorshipMode>human</mathlake:authorshipMode>
    <mathlake:license>CC BY 4.0</mathlake:license>
    <mathlake:status>published</mathlake:status>
  </entry>
"#
    )
}

/// An entry with one person author and fixed dates.
fn simple_entry(idv: &str, title: &str) -> String {
    entry(
        idv,
        title,
        &[("Ada Lovelace", "person")],
        "2026-01-05T08:00:00.000Z",
        "2026-01-09T10:30:00.000Z",
        None,
    )
}

/// A whole Atom feed with `entries`. The feed-level `<updated>` (a sentinel
/// date) and `<author>` (Hexagon names itself) must not be read as an entry's.
fn feed(entries: &[String]) -> String {
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"
      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"
      xmlns:arxiv="http://arxiv.org/schemas/atom"
      xmlns:mathlake="https://mathlake.org/schemas/atom">
  <title>Hexagon Query: search_query=&amp;id_list=synthetic</title>
  <id>https://hexagonmath.org/api/query?search_query=&amp;id_list=synthetic</id>
  <updated>2099-12-31T00:00:00.000Z</updated>
  <author><name>Hexagon</name></author>
  <opensearch:totalResults>{n}</opensearch:totalResults>
  <opensearch:startIndex>0</opensearch:startIndex>
  <opensearch:itemsPerPage>{n}</opensearch:itemsPerPage>
{body}</feed>"#,
        n = entries.len(),
        body = entries.concat()
    )
}

/// A `GET /api/v1/works/<id>` body. `authors` are `(name, contributorKind)`.
fn work(
    version_id: &str,
    title: &str,
    authors: &[(&str, &str)],
    created_at: &str,
    version_created_at: &str,
    doi: Option<&str>,
) -> String {
    let (identifier, version) = version_id.split_once('v').unwrap();
    let authors: Vec<CslValue> = authors
        .iter()
        .map(|(name, kind)| {
            json!({
                "id": "00000000-0000-0000-0000-000000000000",
                "name": name,
                "orcid": null,
                "affiliation": null,
                "contributorKind": kind,
                "organizationId": null,
                "claimed": 0
            })
        })
        .collect();
    json!({
        "work": {
            "identifier": identifier,
            "title": title,
            "abstract": "A synthetic abstract.",
            "status": "published",
            "createdAt": created_at,
            "publishedAt": "2026-01-03T12:00:00.000Z",
            "versionNumber": version.parse::<u32>().unwrap(),
            "versionCreatedAt": version_created_at,
            "doi": doi,
            "arxivId": null,
            "authors": authors,
            "versionId": version_id,
            "id": format!("hexagon:{version_id}"),
            "links": {"record": format!("https://hexagonmath.org/abs/{version_id}")}
        }
    })
    .to_string()
}

// --- the CSL item -----------------------------------------------------------

#[test]
fn versionless_key_resolves_to_the_latest_version_with_the_exact_csl_shape() {
    let clock = SimClock::new(NOW);
    let body = feed(&[entry(
        "2601.00001v2",
        "A Synthetic Theorem\n      on   Hexagonal Tilings",
        &[("Ada King Lovelace", "person"), ("Hypatia", "person")],
        "2026-01-05T08:00:00.000Z",
        "2026-01-09T10:30:00.000Z",
        None,
    )]);
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&["2601.00001"]), 200, &body);
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["2601.00001"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(urls(&calls), [atom_url(&["2601.00001"])], "one Atom request");
    assert_eq!(calls.borrow()[0].accept, None);

    let item = mgr.get("hexagon", "2601.00001").unwrap();
    assert_eq!(
        item,
        json!({
            "id": "hexagon:2601.00001",
            "type": "article",
            "title": "A Synthetic Theorem on Hexagonal Tilings",
            "author": [
                {"family": "Lovelace", "given": "Ada King"},
                {"family": "Hypatia"}
            ],
            // `<updated>` (this version), not `<published>` nor the feed's.
            "issued": {"date-parts": [[2026, 1, 9]]},
            "publisher": "Hexagon",
            "number": "hexagon:2601.00001",
            "URL": "https://hexagonmath.org/2601.00001",
            "hexagonid": "2601.00001",
            "hexagon_version_number": 2
        })
    );
}

#[test]
fn organization_authors_become_literals() {
    let clock = SimClock::new(NOW);
    // The second author says `contributorType` *before* its name: the order of
    // the two elements inside `<author>` must not matter.
    let raw_entry = r#"  <entry>
    <title>Collaborative Results</title>
    <id>https://hexagonmath.org/abs/2601.00007v1</id>
    <published>2026-01-07T00:00:00.000Z</published>
    <updated>2026-01-07T00:00:00.000Z</updated>
    <author><name>Grace Brewster Hopper</name><mathlake:contributorType>person</mathlake:contributorType></author>
    <author><mathlake:contributorType>organization</mathlake:contributorType><name>Synthetic   Research Lab</name></author>
    <author><name>Example Collective</name><mathlake:contributorType>organization</mathlake:contributorType><mathlake:organizationId>org_0000</mathlake:organizationId></author>
    <author><name>Emmy Noether</name></author>
    <mathlake:identifier>hexagon:2601.00007v1</mathlake:identifier>
  </entry>
"#;
    let body = feed(&[raw_entry.to_string()]);
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&["2601.00007"]), 200, &body);
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["2601.00007"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let item = mgr.get("hexagon", "2601.00007").unwrap();
    assert_eq!(
        item["author"],
        json!([
            {"family": "Hopper", "given": "Grace Brewster"},
            {"literal": "Synthetic Research Lab"},
            {"literal": "Example Collective"},
            // No `contributorType`: a person.
            {"family": "Noether", "given": "Emmy"}
        ])
    );
}

#[test]
fn entity_references_are_decoded_in_titles() {
    let clock = SimClock::new(NOW);
    let body = feed(&[simple_entry(
        "2601.00008v1",
        "Sums &amp; products, $a &lt; b$ &#8212; and &gt; &#x26; &quot;more&quot;",
    )]);
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&["2601.00008"]), 200, &body);
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["2601.00008"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let item = mgr.get("hexagon", "2601.00008").unwrap();
    assert_eq!(
        item["title"],
        "Sums & products, $a < b$ \u{2014} and > & \"more\""
    );
}

// --- versions ----------------------------------------------------------------

#[test]
fn versioned_key_matching_the_latest_version_needs_no_second_request() {
    let clock = SimClock::new(NOW);
    let body = feed(&[simple_entry("2601.00001v2", "Latest Version")]);
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&["2601.00001v2"]), 200, &body);
    let calls = fetcher.calls();
    let (mgr, sleeps) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["2601.00001v2"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(urls(&calls), [atom_url(&["2601.00001v2"])], "no JSON request");
    assert!(sleeps.borrow().is_empty(), "nothing to pace: {:?}", sleeps.borrow());

    let item = mgr.get("hexagon", "2601.00001v2").unwrap();
    assert_eq!(item["id"], "hexagon:2601.00001v2");
    assert_eq!(item["title"], "Latest Version");
    assert_eq!(item["number"], "hexagon:2601.00001v2", "cites the version asked for");
    assert_eq!(item["URL"], "https://hexagonmath.org/2601.00001v2");
    assert_eq!(item["hexagonid"], "2601.00001");
    assert_eq!(item["hexagon_version_number"], 2);
}

#[test]
fn older_version_is_fetched_from_the_json_api() {
    let clock = SimClock::new(NOW);
    // The Atom API answers the latest version (v2) whatever was asked.
    let body = feed(&[simple_entry("2601.00002v2", "Revised Title")]);
    let json_body = work(
        "2601.00002v1",
        "Original\n  Title",
        &[("Ada Lovelace", "person"), ("Synthetic Research Lab", "organization")],
        "2026-01-03 09:15:00",
        "2026-01-04 18:34:27",
        Some("10.5555/Hex.Old"),
    );
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(&["2601.00002v1"]), 200, &body)
        .route(&works_url("2601.00002v1"), 200, &json_body);
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["2601.00002v1"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let log = calls.borrow().clone();
    assert_eq!(log.len(), 2, "the Atom query, then one JSON request: {log:?}");
    assert_eq!(log[0].url, atom_url(&["2601.00002v1"]));
    assert_eq!(log[1].url, "https://hexagonmath.org/api/v1/works/2601.00002v1");
    assert_eq!(log[1].accept.as_deref(), Some("application/json"));

    // The same shape as an item built from the feed. The DOI is kept, and a
    // versioned key does not chain (no doi.org request went out above).
    let item = mgr.get("hexagon", "2601.00002v1").unwrap();
    assert_eq!(
        item,
        json!({
            "id": "hexagon:2601.00002v1",
            "type": "article",
            "title": "Original Title",
            "author": [
                {"family": "Lovelace", "given": "Ada"},
                {"literal": "Synthetic Research Lab"}
            ],
            // `versionCreatedAt`, not `createdAt`.
            "issued": {"date-parts": [[2026, 1, 4]]},
            "publisher": "Hexagon",
            "number": "hexagon:2601.00002v1",
            "URL": "https://hexagonmath.org/2601.00002v1",
            "DOI": "10.5555/Hex.Old",
            "hexagonid": "2601.00002",
            "hexagon_version_number": 1
        })
    );
}

#[test]
fn versionless_and_versioned_keys_of_one_record_share_a_chunk() {
    let clock = SimClock::new(NOW);
    let keys = ["2601.00002", "2601.00002v1", "2601.00002v2"];
    let body = feed(&[simple_entry("2601.00002v2", "Revised Title")]);
    let json_body = work(
        "2601.00002v1",
        "Original Title",
        &[("Ada Lovelace", "person")],
        "2026-01-03 09:15:00",
        "2026-01-03 09:15:00",
        None,
    );
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(&keys), 200, &body)
        .route(&works_url("2601.00002v1"), 200, &json_body);
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(urls(&calls), [atom_url(&keys), works_url("2601.00002v1")]);

    let latest = mgr.get("hexagon", "2601.00002").unwrap();
    assert_eq!(latest["title"], "Revised Title");
    assert_eq!(latest["number"], "hexagon:2601.00002");
    assert_eq!(latest["hexagon_version_number"], 2);

    let v2 = mgr.get("hexagon", "2601.00002v2").unwrap();
    assert_eq!(v2["title"], "Revised Title");
    assert_eq!(v2["number"], "hexagon:2601.00002v2");

    let v1 = mgr.get("hexagon", "2601.00002v1").unwrap();
    assert_eq!(v1["title"], "Original Title");
    assert_eq!(v1["hexagon_version_number"], 1);
    assert_eq!(v1["issued"], json!({"date-parts": [[2026, 1, 3]]}));
}

#[test]
fn nonexistent_version_is_missing_and_drops_the_stale_copy() {
    let clock = SimClock::new(NOW);
    // v1 is the latest; v2 does not exist, and the JSON API says so (404).
    let body = feed(&[simple_entry("2601.00003v1", "Only Version")]);
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(&["2601.00003v2"]), 200, &body)
        .route(
            &works_url("2601.00003v2"),
            404,
            r#"{"error":"Record or version not found"}"#,
        );
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());
    seed_stale(
        mgr.store(),
        "hexagon:2601.00003v2",
        json!({"type": "article", "title": "Stale"}),
    );

    let report = block_on(mgr.retrieve(&cites(&["2601.00003v2"]))).unwrap();
    assert_eq!(urls(&calls), [atom_url(&["2601.00003v2"]), works_url("2601.00003v2")]);
    assert_eq!(report.failures.len(), 1, "failures: {:?}", report.failures);
    let f = &report.failures[0];
    assert_eq!((f.prefix.as_str(), f.key.as_str()), ("hexagon", "2601.00003v2"));
    assert!(f.message.contains("no version 2"), "{}", f.message);

    // Missing, not Failed: the stale copy is dropped rather than grace-served.
    assert!(stored_ids(mgr.store()).is_empty(), "{:?}", stored_ids(mgr.store()));
    assert!(mgr.get("hexagon", "2601.00003v2").is_err());
}

#[test]
fn absent_record_is_missing_without_a_json_request() {
    let clock = SimClock::new(NOW);
    let keys = ["9999.99999", "9999.99998v1"];
    // A 200 feed with no entry: neither record exists.
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&keys), 200, &feed(&[]));
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());
    seed_stale(
        mgr.store(),
        "hexagon:9999.99999",
        json!({"type": "article", "title": "Stale"}),
    );
    seed_stale(
        mgr.store(),
        "hexagon:9999.99998v1",
        json!({"type": "article", "title": "Stale v1"}),
    );

    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert_eq!(urls(&calls), [atom_url(&keys)], "no JSON fallback for an absent record");
    // Missing, not Failed, for both the versionless and the versioned key: the
    // stale copies are dropped rather than grace-served, and still reported.
    assert_eq!(report.failures.len(), 2, "failures: {:?}", report.failures);
    for f in &report.failures {
        assert!(f.message.contains("no Hexagon record"), "{}", f.message);
        assert!(f.message.contains(&format!("hexagon:{}", f.key)), "{}", f.message);
    }
    assert!(stored_ids(mgr.store()).is_empty(), "the stale copies are dropped");
}

// --- key validation and normalization ---------------------------------------

#[test]
fn malformed_keys_are_missing_and_never_sent() {
    let clock = SimClock::new(NOW);
    let fetcher = MockFetcher::new(&clock);
    let calls = fetcher.calls();
    let sleeps = Rc::new(RefCell::new(Vec::new()));
    let timer = RecordingTimer {
        clock: clock.clone(),
        sleeps: sleeps.clone(),
    };
    // Registered under a prefix of the host's choosing, which messages use.
    let mgr = CitationManager::new(fetcher, mem_store(), clock.clone(), timer)
        .register("hx", HexagonSource::new())
        .unwrap();

    let bad = [
        "2612.0497",               // four digits after the dot
        "abc",                     // not an id
        "2612.04971v0",            // versions start at 1
        "2612.04971v01",           // no leading zero
        "2612.04971v",             // `v` without a number
        "2612.04971v99999999999",  // a version no record can have
        "12612.04971",             // five digits before the dot
        "2612.049711",             // six digits after the dot
        "2612-04971",              // no dot
        "2612.04971 v2",           // inner whitespace
        "hexagon:2612.04971",      // the scheme is not part of the key
    ];
    let cites: Vec<(String, String)> = bad.iter().map(|k| ("hx".to_string(), k.to_string())).collect();
    // A stale copy under a malformed id (as an older version of the source
    // might have left): Missing, not Failed, so it is dropped rather than
    // grace-served, and the key is still reported.
    seed_stale(mgr.store(), "hx:abc", json!({"type": "article", "title": "Stale"}));
    let report = block_on(mgr.retrieve(&cites)).unwrap();

    assert!(calls.borrow().is_empty(), "nothing is sent: {:?}", urls(&calls));
    assert_eq!(report.failures.len(), bad.len(), "failures: {:?}", report.failures);
    for f in &report.failures {
        assert!(
            f.message.contains("expected `XXXX.YYYYY` or `XXXX.YYYYYvN`"),
            "{}",
            f.message
        );
        assert!(f.message.contains(&format!("`hx:{}`", f.key)), "{}", f.message);
    }
    assert!(stored_ids(mgr.store()).is_empty(), "the stale copy is dropped");
}

#[test]
fn malformed_keys_are_left_out_of_the_query() {
    let clock = SimClock::new(NOW);
    let body = feed(&[simple_entry("2601.00001v2", "Fine")]);
    // The exact URL is the assertion: `abc` is not in the `id_list`.
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&["2601.00001"]), 200, &body);
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["abc", "2601.00001"]))).unwrap();
    assert_eq!(urls(&calls), [atom_url(&["2601.00001"])]);
    assert_eq!(report.failures.len(), 1, "failures: {:?}", report.failures);
    assert_eq!(report.failures[0].key, "abc");
    assert_eq!(mgr.get("hexagon", "2601.00001").unwrap()["title"], "Fine");
}

#[test]
fn keys_are_trimmed_and_lowercased_to_one_cache_id() {
    let src = HexagonSource::new();
    assert_eq!(src.normalize_key(" 2601.00001V2 "), "2601.00001v2");
    assert_eq!(src.normalize_key("2601.00001v2"), "2601.00001v2", "idempotent");

    let clock = SimClock::new(NOW);
    let body = feed(&[simple_entry("2601.00001v2", "Latest Version")]);
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&["2601.00001v2"]), 200, &body);
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["2601.00001V2", " 2601.00001v2 "]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(urls(&calls), [atom_url(&["2601.00001v2"])], "one request, folded key");
    assert_eq!(stored_ids(mgr.store()), ["hexagon:2601.00001v2"]);

    let item = mgr.get("hexagon", "2601.00001V2").unwrap();
    assert_eq!(item["id"], "hexagon:2601.00001v2");
    assert_eq!(item["number"], "hexagon:2601.00001v2");
}

// --- failures ----------------------------------------------------------------

#[test]
fn a_failed_atom_query_fails_every_valid_key_of_the_chunk() {
    let keys = ["2601.00001", "2601.00002v1"];
    let cases = [
        ("Hexagon API returned status 500", Reply::Status(500, b"oops".to_vec())),
        ("Hexagon fetch failed", Reply::Transport),
        (
            "Hexagon Atom XML parse error",
            Reply::Status(200, b"<feed><entry><<</entry></feed>".to_vec()),
        ),
        ("Hexagon response is not UTF-8", Reply::Status(200, vec![0xff, 0xfe, 0x00])),
    ];
    for (expected, reply) in cases {
        let clock = SimClock::new(NOW);
        let fetcher = MockFetcher::new(&clock).reply(&atom_url(&keys), reply);
        let calls = fetcher.calls();
        let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

        let mut all = keys.to_vec();
        all.push("abc");
        let report = block_on(mgr.retrieve(&cites(&all))).unwrap();
        assert!(
            calls.borrow().iter().all(|c| c.url == atom_url(&keys)),
            "{expected}: only the Atom query (retried): {:?}",
            urls(&calls)
        );
        assert_eq!(report.failures.len(), 3, "{expected}: {:?}", report.failures);
        for f in &report.failures {
            if f.key == "abc" {
                assert!(f.message.contains("malformed"), "{}", f.message);
            } else {
                assert!(f.message.contains(expected), "{expected}: {}", f.message);
            }
        }
    }
}

#[test]
fn a_failed_atom_query_grace_serves_the_cached_copy() {
    let clock = SimClock::new(NOW);
    let fetcher = MockFetcher::new(&clock).route(&atom_url(&["2601.00001"]), 503, "down");
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());
    seed_stale(
        mgr.store(),
        "hexagon:2601.00001",
        json!({"type": "article", "title": "Cached"}),
    );

    let report = block_on(mgr.retrieve(&cites(&["2601.00001"]))).unwrap();
    assert!(!calls.borrow().is_empty(), "the refetch was attempted");
    assert!(report.is_complete(), "grace-served, not reported: {:?}", report.failures);
    assert_eq!(mgr.get("hexagon", "2601.00001").unwrap()["title"], "Cached");
}

#[test]
fn a_failed_json_fallback_is_failed_not_missing() {
    let key = "2601.00002v1";
    let body = feed(&[simple_entry("2601.00002v2", "Revised Title")]);
    let wrong_version = work(
        "2601.00002v2",
        "Revised Title",
        &[("Ada Lovelace", "person")],
        "2026-01-03 09:15:00",
        "2026-01-09 10:30:00",
        None,
    );
    let cases: Vec<(&str, Reply)> = vec![
        ("Hexagon API returned status 500", Reply::Status(500, b"oops".to_vec())),
        ("Hexagon fetch failed", Reply::Transport),
        ("is not valid JSON", Reply::Status(200, b"<html>".to_vec())),
        ("has no `work` object", Reply::Status(200, br#"{"error":"nope"}"#.to_vec())),
        (
            "answered `2601.00002v1` with version `2601.00002v2`",
            Reply::Status(200, wrong_version.into_bytes()),
        ),
    ];
    for (expected, reply) in cases {
        // Without a cached copy, the failure is reported…
        let clock = SimClock::new(NOW);
        let fetcher = MockFetcher::new(&clock)
            .route(&atom_url(&[key]), 200, &body)
            .reply(&works_url(key), reply.clone());
        let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());
        let report = block_on(mgr.retrieve(&cites(&[key]))).unwrap();
        assert_eq!(report.failures.len(), 1, "{expected}: {:?}", report.failures);
        assert!(
            report.failures[0].message.contains(expected),
            "{expected}: {}",
            report.failures[0].message
        );

        // …and with one, it is grace-served (`Failed`), not dropped (`Missing`).
        let clock = SimClock::new(NOW);
        let fetcher = MockFetcher::new(&clock)
            .route(&atom_url(&[key]), 200, &body)
            .reply(&works_url(key), reply);
        let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());
        seed_stale(
            mgr.store(),
            "hexagon:2601.00002v1",
            json!({"type": "article", "title": "Cached v1"}),
        );
        let report = block_on(mgr.retrieve(&cites(&[key]))).unwrap();
        assert!(report.is_complete(), "{expected}: {:?}", report.failures);
        assert_eq!(mgr.get("hexagon", key).unwrap()["title"], "Cached v1", "{expected}");
    }
}

// --- chunking and pacing ----------------------------------------------------

#[test]
fn a_chunk_holds_at_most_50_keys() {
    let clock = SimClock::new(NOW);
    let keys: Vec<String> = (0..51).map(|i| format!("2601.{:05}", 10_000 + i)).collect();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let first = &refs[..50];
    let second = &refs[50..];
    let feed_for = |ids: &[&str]| {
        feed(&ids
            .iter()
            .map(|id| simple_entry(&format!("{id}v1"), &format!("Paper {id}")))
            .collect::<Vec<_>>())
    };
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(first), 200, &feed_for(first))
        .route(&atom_url(second), 200, &feed_for(second));
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&refs))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(urls(&calls), [atom_url(first), atom_url(second)]);
    // The driver paces the two chunks start to start.
    let log = calls.borrow();
    assert!(log[1].at - log[0].at >= 1000, "{log:?}");
    for id in &refs {
        assert_eq!(mgr.get("hexagon", id).unwrap()["title"], format!("Paper {id}"));
    }
}

#[test]
fn json_fallbacks_are_paced_start_to_start() {
    let clock = SimClock::new(NOW);
    let keys = ["2601.00002v1", "2601.00001", "2601.00004v1"];
    let body = feed(&[
        simple_entry("2601.00002v2", "Two"),
        simple_entry("2601.00001v1", "One"),
        simple_entry("2601.00004v3", "Four"),
    ]);
    // Each request takes 300 ms, so start-to-start pacing (what the source
    // must do) and end-to-start pacing (a fixed wait after each answer) differ.
    let fetcher = MockFetcher::new(&clock)
        .latency(300)
        .route(&atom_url(&keys), 200, &body)
        .route(
            &works_url("2601.00002v1"),
            200,
            &work("2601.00002v1", "Two, v1", &[], "2026-01-01 00:00:00", "2026-01-01 00:00:00", None),
        )
        .route(
            &works_url("2601.00004v1"),
            200,
            &work("2601.00004v1", "Four, v1", &[], "2026-01-01 00:00:00", "2026-01-01 00:00:00", None),
        );
    let calls = fetcher.calls();
    let (mgr, sleeps) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let log = calls.borrow().clone();
    assert_eq!(
        log.iter().map(|c| c.url.clone()).collect::<Vec<_>>(),
        [atom_url(&keys), works_url("2601.00002v1"), works_url("2601.00004v1")]
    );
    // One second between request starts, not one second after each answer
    // (which would give [0, 1300, 2600])…
    let times: Vec<i64> = log.iter().map(|c| c.at - NOW).collect();
    assert_eq!(times, [0, 1000, 2000]);
    // …so each wait is the interval minus the 300 ms the previous request took,
    // and the chunk then waits out the interval after its last request.
    assert_eq!(*sleeps.borrow(), [Duration::from_millis(700); 3]);

    assert_eq!(mgr.get("hexagon", "2601.00002v1").unwrap()["title"], "Two, v1");
    assert_eq!(mgr.get("hexagon", "2601.00004v1").unwrap()["title"], "Four, v1");
    assert_eq!(mgr.get("hexagon", "2601.00001").unwrap()["title"], "One");
}

#[test]
fn the_next_chunk_waits_for_the_last_json_fallback() {
    let clock = SimClock::new(NOW);
    // 49 plain keys and one older version fill the first chunk; one more key
    // makes a second chunk.
    let mut keys: Vec<String> = (0..49).map(|i| format!("2601.{:05}", 20_000 + i)).collect();
    keys.push("2601.00002v1".to_string());
    keys.push("2601.30000".to_string());
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (first, second) = refs.split_at(50);

    let mut entries: Vec<String> = first[..49]
        .iter()
        .map(|id| simple_entry(&format!("{id}v1"), id))
        .collect();
    entries.push(simple_entry("2601.00002v2", "Two"));
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(first), 200, &feed(&entries))
        .route(
            &works_url("2601.00002v1"),
            200,
            &work("2601.00002v1", "Two, v1", &[], "2026-01-01 00:00:00", "2026-01-01 00:00:00", None),
        )
        .route(&atom_url(second), 200, &feed(&[simple_entry("2601.30000v1", "Last")]));
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&refs))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let log = calls.borrow().clone();
    assert_eq!(
        log.iter().map(|c| c.url.clone()).collect::<Vec<_>>(),
        [atom_url(first), works_url("2601.00002v1"), atom_url(second)]
    );
    for pair in log.windows(2) {
        assert!(
            pair[1].at - pair[0].at >= 1000,
            "requests closer than the interval: {log:?}"
        );
    }
}

// --- DOI chaining -------------------------------------------------------------

/// A feed whose entry carries an `<arxiv:doi>` (mixed case).
fn feed_with_doi(idv: &str) -> String {
    feed(&[entry(
        idv,
        "Hexagon Version",
        &[("Ada Lovelace", "person")],
        "2026-01-05T08:00:00.000Z",
        "2026-01-09T10:30:00.000Z",
        Some("10.5555/Hex.Chain"),
    )])
}

const DOI_URL: &str = "https://doi.org/10.5555/hex.chain";
const DOI_BODY: &str =
    r#"{"type":"article-journal","title":"Published Version","DOI":"10.5555/Hex.Chain"}"#;

#[test]
fn a_versionless_key_with_a_doi_chains_to_the_doi_source_by_default() {
    let clock = SimClock::new(NOW);
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(&["2601.00005"]), 200, &feed_with_doi("2601.00005v1"))
        .route(DOI_URL, 200, DOI_BODY);
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());

    let report = block_on(mgr.retrieve(&cites(&["2601.00005"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let item = mgr.get("hexagon", "2601.00005").unwrap();
    assert_eq!(item["id"], "hexagon:2601.00005");
    assert_eq!(item["title"], "Published Version", "the chain was followed");
    assert_eq!(item["hexagonid"], "2601.00005", "set_properties merged in");
    assert_eq!(
        stored_ids(mgr.store()),
        ["doi:10.5555/hex.chain", "hexagon:2601.00005"]
    );
}

#[test]
fn chaining_off_or_a_versioned_key_keeps_the_hexagon_item() {
    // Chaining switched off: the Hexagon item, with its DOI.
    let clock = SimClock::new(NOW);
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(&["2601.00005"]), 200, &feed_with_doi("2601.00005v1"))
        .route(DOI_URL, 200, DOI_BODY);
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new().chain_dois_to(None));
    let report = block_on(mgr.retrieve(&cites(&["2601.00005"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(urls(&calls), [atom_url(&["2601.00005"])], "no doi.org request");
    let item = mgr.get("hexagon", "2601.00005").unwrap();
    assert_eq!(item["title"], "Hexagon Version");
    assert_eq!(item["DOI"], "10.5555/Hex.Chain", "verbatim");

    // A versioned key never chains, even with chaining on.
    let clock = SimClock::new(NOW);
    let fetcher = MockFetcher::new(&clock)
        .route(&atom_url(&["2601.00005v1"]), 200, &feed_with_doi("2601.00005v1"))
        .route(DOI_URL, 200, DOI_BODY);
    let calls = fetcher.calls();
    let (mgr, _) = manager(fetcher, &clock, HexagonSource::new());
    let report = block_on(mgr.retrieve(&cites(&["2601.00005v1"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(urls(&calls), [atom_url(&["2601.00005v1"])], "no doi.org request");
    let item = mgr.get("hexagon", "2601.00005v1").unwrap();
    assert_eq!(item["title"], "Hexagon Version");
    assert_eq!(item["DOI"], "10.5555/Hex.Chain");
}

#[test]
fn interpret_applies_the_chain_target_on_read() {
    let item = json!({"type": "article", "title": "T", "DOI": " 10.5555/Hex.Chain ", "hexagonid": "2601.00005"});

    let chained = HexagonSource::new()
        .chain_dois_to(Some("dx"))
        .interpret("2601.00005", item.clone());
    assert_eq!(
        chained,
        Interpreted::Chained {
            prefix: "dx".to_string(),
            key: "10.5555/Hex.Chain".to_string(),
            set_properties: json!({"hexagonid": "2601.00005"}),
        }
    );

    // A versioned key stays concrete; the DOI is trimmed on read.
    let Interpreted::Concrete(v) = HexagonSource::new().interpret("2601.00005v1", item.clone()) else {
        panic!("a versioned key must not chain");
    };
    assert_eq!(v["DOI"], "10.5555/Hex.Chain");

    // A blank DOI is no DOI: concrete, and the field is removed.
    let blank = json!({"type": "article", "DOI": "  "});
    let Interpreted::Concrete(v) = HexagonSource::new().interpret("2601.00005", blank) else {
        panic!("a blank DOI must not chain");
    };
    assert!(v.get("DOI").is_none());
}

// --- declared source constants ----------------------------------------------

#[test]
fn hexagon_source_declares_its_limits_and_chaining() {
    let src = HexagonSource::default();
    assert_eq!(src.chunk_size(), 50, "the API's maximum per query");
    assert_eq!(src.min_interval(), Duration::from_millis(1000));
    assert_eq!(src.default_ttl(), Duration::from_secs(10 * 24 * 60 * 60));
    assert_eq!(
        src.refresh_batching(),
        RefreshBatching {
            min_batch: 10,
            max_defer: Duration::from_secs(2 * 24 * 60 * 60),
            top_up: Some(TopUp {
                min_age_percent: 50,
                fill: Fill::ChunkBoundary,
            }),
        }
    );
    assert_eq!(src.chains_to(), ["doi"]);
    assert_eq!(src.doi_chain_prefix(), Some("doi"));

    let renamed = HexagonSource::new().chain_dois_to(Some("dx"));
    assert_eq!(renamed.chains_to(), ["dx"]);
    assert_eq!(renamed.doi_chain_prefix(), Some("dx"));

    let off = HexagonSource::new().chain_dois_to(None);
    assert!(off.chains_to().is_empty());
    assert_eq!(off.doi_chain_prefix(), None);
}
