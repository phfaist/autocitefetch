//! Integration tests for the `github` source: key validation and
//! normalization, `CITATION.cff` → CSL mapping (preferred citation, names,
//! dates, …), the API fallback for repositories without a `CITATION.cff`
//! (branch, tag, and commit labels), the missing/failed split (rate limiting
//! included), the token, and the lifetime of an entry at a full commit SHA —
//! all through a mock `Fetcher`.
//!
//! The core has no YAML decoder, so the `CITATION.cff` fixtures are written in
//! JSON (a subset of YAML 1.2) and decoded with a JSON `FormatParser`.

use std::cell::RefCell;
use std::collections::HashMap as StdMap;
use std::future::Future;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use autocitefetch::cachette::{Expiry, Fields, MemoryStore, NewValue, Store as _};
use autocitefetch::source::{FormatParser, GithubSource, Source};
use autocitefetch::store::encode_item;
use autocitefetch::{
    BoxFuture, CitationManager, Clock, CslValue, FetchError, Fetcher, Fill, Interpreted, Method,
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

/// One request as the fetcher saw it.
#[derive(Clone, Debug)]
struct Call {
    method: Method,
    url: String,
    headers: StdMap<String, String>,
}

type Route = (u16, Vec<(String, String)>, Vec<u8>);

/// A URL → response route table that records every request (method, URL, and
/// headers). An unrouted URL is a non-retryable fetch error, so a request the
/// test did not expect fails loudly instead of looking like a 404.
struct MockFetcher {
    routes: StdMap<String, Route>,
    calls: Rc<RefCell<Vec<Call>>>,
}

impl MockFetcher {
    fn new() -> Self {
        MockFetcher {
            routes: StdMap::new(),
            calls: Rc::new(RefCell::new(Vec::new())),
        }
    }
    fn route(self, url: &str, status: u16, body: &str) -> Self {
        self.route_with_headers(url, status, &[], body)
    }
    fn route_with_headers(
        mut self,
        url: &str,
        status: u16,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Self {
        let headers = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        self.routes
            .insert(url.into(), (status, headers, body.as_bytes().to_vec()));
        self
    }
    /// A shared handle on the request log, taken before the fetcher is moved
    /// into a manager.
    fn calls(&self) -> Rc<RefCell<Vec<Call>>> {
        self.calls.clone()
    }
}

impl Fetcher for MockFetcher {
    fn fetch(&self, req: Request) -> BoxFuture<'_, Result<Response, FetchError>> {
        self.calls.borrow_mut().push(Call {
            method: req.method,
            url: req.url.clone(),
            headers: req
                .headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        });
        let result = match self.routes.get(&req.url) {
            Some((status, headers, body)) => Ok(Response {
                status: *status,
                headers: headers.iter().cloned().collect(),
                body: body.clone(),
            }),
            None => Err(FetchError::Other(format!("no route for {}", req.url))),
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

/// When the item stored under `id` hard-expires.
fn stored_expiry(cache: &MemStore, id: &str) -> Expiry {
    cache.with_store(|s| s.get(id).unwrap().expect("stored").fields.expiry.expect("expiry"))
}

/// Store `item` under `id` as an earlier run would have left it, hard-expired
/// a second before `NOW` (so it is refetched) but well inside the 14-day grace
/// window (so a failed refetch keeps it).
fn seed_expired(cache: &MemStore, id: &str, item: CslValue) {
    let fields = Fields {
        expiry: Some(Expiry {
            stale_after: Timestamp::from_millis(NOW - 2_000),
            expires: Timestamp::from_millis(NOW - 1_000),
        }),
        ..Fields::default()
    };
    let value = NewValue::new(encode_item(&item).unwrap(), fields);
    cache.with_store(|s| s.put(id, value)).unwrap();
}

struct FixedClock(i64);
impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(self.0)
    }
}

struct InstantTimer;
impl Timer for InstantTimer {
    fn sleep(&self, _dur: core::time::Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

// --- helpers -----------------------------------------------------------------

/// The time of every test: 100 days after the epoch, so a seeded entry can
/// have expired in the past.
const NOW: i64 = 100 * 24 * 60 * 60 * 1000;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

const RAW: &str = "https://raw.githubusercontent.com/";
const API: &str = "https://api.github.com/repos/";

/// The JSON `FormatParser` the tests decode their `CITATION.cff` fixtures with.
fn json_parser(bytes: &[u8]) -> Result<CslValue, String> {
    serde_json::from_slice(bytes).map_err(|e| format!("invalid JSON: {e}"))
}

const PARSER: FormatParser = json_parser;

type Mgr = CitationManager<MockFetcher, MemStore, FixedClock, InstantTimer>;

/// A manager with `source` registered as `github`. Refresh batching is eager,
/// so a seeded stale entry is refetched at once rather than deferred until
/// enough others are due.
fn manager_with(fetcher: MockFetcher, source: GithubSource) -> Mgr {
    CitationManager::new(fetcher, mem_store(), FixedClock(NOW), InstantTimer)
        .register("github", source)
        .unwrap()
        .with_refresh_batching("github", RefreshBatching::EAGER)
}

fn manager(fetcher: MockFetcher) -> Mgr {
    manager_with(fetcher, GithubSource::new(PARSER))
}

fn cites(keys: &[&str]) -> Vec<(String, String)> {
    keys.iter()
        .map(|k| ("github".to_string(), k.to_string()))
        .collect()
}

/// The URL of the `CITATION.cff` of `path` (`owner/repo/ref`).
fn raw(path: &str) -> String {
    format!("{RAW}{path}/CITATION.cff")
}

/// The URL of the API endpoint `/repos/{path}`.
fn api(path: &str) -> String {
    format!("{API}{path}")
}

/// Resolve `example-org/widget` from a `CITATION.cff` whose decoded value is
/// `cff`, and answer the item read back.
fn convert(cff: CslValue) -> CslValue {
    let fetcher = MockFetcher::new().route(&raw("example-org/widget/HEAD"), 200, &cff.to_string());
    let mgr = manager(fetcher);
    let report = block_on(mgr.retrieve(&cites(&["example-org/widget"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    mgr.get("github", "example-org/widget").unwrap()
}

/// The message of the single failure of a run that retrieves `key`.
fn only_failure(mgr: &Mgr, key: &str) -> String {
    let report = block_on(mgr.retrieve(&cites(&[key]))).unwrap();
    assert_eq!(report.failures.len(), 1, "failures: {:?}", report.failures);
    report.failures[0].message.clone()
}

// --- CITATION.cff ------------------------------------------------------------

/// A CFF on the default branch: one request, to `…/HEAD/CITATION.cff`, without
/// API calls, and the root mapped as software.
#[test]
fn cff_on_the_default_branch_is_one_request() {
    let cff = json!({
        "cff-version": "1.2.0",
        "message": "If you use this software, please cite it as below.",
        "title": "  Widget: a toolkit for tests ",
        "type": "software",
        "authors": [
            {"family-names": "Lovelace", "given-names": "Ada", "orcid": "https://orcid.org/0000-0000-0000-0001"},
            {"family-names": "Neumann", "given-names": "John", "name-particle": "von", "name-suffix": "Jr."},
            {"name": "The Widget Consortium"},
            {"alias": "widget-bot"},
            {"email": "nobody@example.org"}
        ],
        "version": 1.2,
        "doi": "10.5281/zenodo.0000002",
        "identifiers": [{"type": "doi", "value": "10.5281/zenodo.0000001"}],
        "date-released": "2024-03-07",
        "keywords": ["testing", " widgets ", ""],
        "repository-code": "https://git.example.org/widget",
        "license": "MIT"
    });
    let fetcher = MockFetcher::new().route(&raw("example-org/widget/HEAD"), 200, &cff.to_string());
    let calls = fetcher.calls();
    let mgr = manager(fetcher);

    // Requested in mixed case: the cache id, and the URL, use the lowercase form.
    let report = block_on(mgr.retrieve(&cites(&["Example-Org/Widget"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let calls = calls.borrow();
    assert_eq!(calls.len(), 1, "calls: {calls:?}");
    assert_eq!(calls[0].method, Method::Get);
    assert_eq!(calls[0].url, raw("example-org/widget/HEAD"));
    assert!(!calls[0].headers.contains_key("authorization"));

    let item = mgr.get("github", "example-org/widget").unwrap();
    assert_eq!(
        item,
        json!({
            "id": "github:example-org/widget",
            "type": "software",
            "title": "Widget: a toolkit for tests",
            "author": [
                {"family": "Lovelace", "given": "Ada"},
                {"family": "Neumann", "given": "John", "non-dropping-particle": "von", "suffix": "Jr."},
                {"literal": "The Widget Consortium"},
                {"literal": "widget-bot"}
            ],
            "version": "1.2",
            "DOI": "10.5281/zenodo.0000002",
            "issued": {"date-parts": [[2024, 3, 7]]},
            "keyword": "testing, widgets",
            "URL": "https://git.example.org/widget",
            "github_repository": "example-org/widget"
        })
    );
    assert_eq!(stored_ids(mgr.store()), vec!["github:example-org/widget"]);
}

/// A CFF at a ref: the ref is in the URL (percent-encoded per segment), in
/// `github_ref`, and in the fallback `URL` of the root.
#[test]
fn cff_at_a_ref_requests_that_ref() {
    let cff = json!({
        "cff-version": "1.2.0",
        "title": "Widget",
        "type": "dataset",
        "authors": [{"family-names": "Lovelace", "given-names": "Ada"}]
    });
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/v2.0"), 200, &cff.to_string())
        .route(&raw("example-org/widget/feature/a%2Bb%23c"), 200, &cff.to_string());
    let calls = fetcher.calls();
    let mgr = manager(fetcher);

    let keys = ["example-org/widget#v2.0", "example-org/widget#feature/a+b#c"];
    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(calls.borrow().len(), 2);

    let item = mgr.get("github", "example-org/widget#v2.0").unwrap();
    assert_eq!(
        item,
        json!({
            "id": "github:example-org/widget#v2.0",
            "type": "dataset",
            "title": "Widget",
            "author": [{"family": "Lovelace", "given": "Ada"}],
            "URL": "https://github.com/example-org/widget/tree/v2.0",
            "github_repository": "example-org/widget",
            "github_ref": "v2.0"
        })
    );

    let item = mgr.get("github", "example-org/widget#feature/a+b#c").unwrap();
    assert_eq!(item["URL"], "https://github.com/example-org/widget/tree/feature/a%2Bb%23c");
    assert_eq!(item["github_ref"], "feature/a+b#c");
}

/// `preferred-citation` is the citation, and inherits none of the root's
/// software metadata (version, authors, DOI, URL, date).
#[test]
fn preferred_citation_wins_without_inheriting_root_fields() {
    let item = convert(json!({
        "cff-version": "1.2.0",
        "title": "widget",
        "version": "3.1.4",
        "doi": "10.5281/zenodo.0000003",
        "repository-code": "https://github.com/example-org/widget",
        "date-released": "2024-01-01",
        "authors": [{"name": "The widget developers"}],
        "preferred-citation": {
            "type": "article",
            "title": "Widget: Testing in Python",
            "authors": [
                {"family-names": "Lovelace", "given-names": "Ada"},
                {"family-names": "Babbage", "given-names": "Charles"}
            ],
            "journal": "Journal of Widget Research",
            "volume": 12,
            "issue": "3",
            "start": 2825,
            "end": 2830,
            "year": 2011,
            "month": 9
        }
    }));
    assert_eq!(
        item,
        json!({
            "id": "github:example-org/widget",
            "type": "article-journal",
            "title": "Widget: Testing in Python",
            "author": [
                {"family": "Lovelace", "given": "Ada"},
                {"family": "Babbage", "given": "Charles"}
            ],
            "container-title": "Journal of Widget Research",
            "volume": "12",
            "issue": "3",
            "page": "2825-2830",
            "issued": {"date-parts": [[2011, 9]]},
            "github_repository": "example-org/widget"
        })
    );
}

/// The reference fields of a preferred citation: editors, publisher and its
/// place, edition, identifiers, notes, and a timestamp read for its date.
#[test]
fn preferred_citation_reference_fields() {
    let item = convert(json!({
        "cff-version": "1.2.0",
        "title": "widget",
        "preferred-citation": {
            "type": "book",
            "title": "The Widget Book",
            "authors": [{"family-names": "Lovelace", "given-names": "Ada"}],
            "editors": [{"family-names": "Somerville", "given-names": "Mary"}],
            "editors-series": [{"name": "Widget Series Board"}],
            "translators": [{"family-names": "Menabrea", "given-names": "Luigi"}],
            "publisher": {"name": "Widget Press", "city": "London", "country": "GB"},
            "edition": 2,
            "number": "7",
            "collection-title": "Widgets in Practice",
            "pages": 321,
            "isbn": "978-0-00-000000-2",
            "issn": "0000-0000",
            "notes": "Reprinted with corrections.",
            "abstract": "A book about widgets.",
            "keywords": ["widgets"],
            "date-published": "2019-05-01T12:00:00Z",
            "year": 2018,
            "identifiers": [
                {"type": "url", "value": "https://widgets.example.org/book"},
                {"type": "doi", "value": "10.0000/widget-book"}
            ]
        }
    }));
    assert_eq!(
        item,
        json!({
            "id": "github:example-org/widget",
            "type": "book",
            "title": "The Widget Book",
            "author": [{"family": "Lovelace", "given": "Ada"}],
            "editor": [{"family": "Somerville", "given": "Mary"}],
            "collection-editor": [{"literal": "Widget Series Board"}],
            "translator": [{"family": "Menabrea", "given": "Luigi"}],
            "publisher": "Widget Press",
            "publisher-place": "London, GB",
            "edition": "2",
            "number": "7",
            "collection-title": "Widgets in Practice",
            "number-of-pages": "321",
            "ISBN": "978-0-00-000000-2",
            "ISSN": "0000-0000",
            "note": "Reprinted with corrections.",
            "keyword": "widgets",
            "issued": {"date-parts": [[2019, 5, 1]]},
            "URL": "https://widgets.example.org/book",
            "DOI": "10.0000/widget-book",
            "github_repository": "example-org/widget"
        }),
        "`abstract` is dropped by the default storage policy"
    );
}

/// Reference types map to CSL types; the institution stands in for a missing
/// publisher; a conference becomes the event title.
#[test]
fn reference_types_institutions_and_conferences() {
    let reference = |kind: &str, extra: CslValue| {
        let mut pref = json!({"type": kind, "title": "T"});
        for (k, v) in extra.as_object().unwrap() {
            pref[k] = v.clone();
        }
        convert(json!({"cff-version": "1.2.0", "title": "widget", "preferred-citation": pref}))
    };

    let item = reference("thesis", json!({"institution": {"name": "Widget University", "city": "Cambridge"}}));
    assert_eq!(item["type"], "thesis");
    assert_eq!(item["publisher"], "Widget University");
    assert_eq!(item["publisher-place"], "Cambridge");

    let item = reference(
        "conference-paper",
        json!({"conference": {"name": "WidgetCon 2020"}, "date-released": "2020-06-30"}),
    );
    assert_eq!(item["type"], "paper-conference");
    assert_eq!(item["event-title"], "WidgetCon 2020");
    assert_eq!(item["issued"], json!({"date-parts": [[2020, 6, 30]]}));

    for (kind, csl) in [
        ("unpublished", "manuscript"),
        ("software-code", "software"),
        ("database", "dataset"),
        ("website", "webpage"),
        ("report", "report"),
        ("generic", "document"),
        ("no-such-type", "document"),
    ] {
        assert_eq!(reference(kind, json!({}))["type"], csl, "CFF type `{kind}`");
    }

    // A reference without a type is a `document`; a year alone is its date,
    // and an out-of-range month is ignored.
    let item = convert(json!({
        "cff-version": "1.2.0",
        "title": "widget",
        "preferred-citation": {"title": "T", "year": "2001", "month": 13}
    }));
    assert_eq!(item["type"], "document");
    assert_eq!(item["issued"], json!({"date-parts": [[2001]]}));
}

/// The root falls back to the repository page for its URL, takes the first DOI
/// and URL among `identifiers` when it has no `doi`/`url`, and ignores a date
/// that is not `YYYY-MM-DD`.
#[test]
fn root_identifiers_and_url_fallback() {
    let item = convert(json!({
        "cff-version": "1.2.0",
        "title": "Widget",
        "date-released": "March 2024",
        "identifiers": [
            {"type": "swh", "value": "swh:1:dir:0000000000000000000000000000000000000000"},
            {"type": "doi", "value": "10.5281/zenodo.0000004"},
            {"type": "doi", "value": "10.5281/zenodo.0000005"}
        ]
    }));
    assert_eq!(
        item,
        json!({
            "id": "github:example-org/widget",
            "type": "software",
            "title": "Widget",
            "DOI": "10.5281/zenodo.0000004",
            "URL": "https://github.com/example-org/widget",
            "github_repository": "example-org/widget"
        })
    );

    let item = convert(json!({
        "cff-version": "1.2.0",
        "title": "Widget",
        "identifiers": [{"type": "url", "value": "https://widgets.example.org"}]
    }));
    assert_eq!(item["URL"], "https://widgets.example.org");
}

/// A CITATION.cff that does not decode, is not a mapping, or has no title is a
/// failure (a parse error naming the file), not a missing citation: a cached
/// copy within its grace window keeps being served.
#[test]
fn malformed_cff_fails() {
    for (body, reason) in [
        ("title: [unclosed", "invalid JSON"),
        ("[1, 2]", "not a mapping"),
        (r#"{"cff-version": "1.2.0", "title": "  "}"#, "no title"),
        (
            r#"{"title": "widget", "preferred-citation": {"type": "article"}}"#,
            "preferred-citation has no title",
        ),
    ] {
        let fetcher = MockFetcher::new().route(&raw("example-org/widget/HEAD"), 200, body);
        let mgr = manager(fetcher);
        let msg = only_failure(&mgr, "example-org/widget");
        assert!(msg.starts_with("parse error: CITATION.cff of example-org/widget: "), "{msg}");
        assert!(msg.contains(reason), "`{msg}` should mention `{reason}`");
    }

    // With a ref, the message names it.
    let fetcher = MockFetcher::new().route(&raw("example-org/widget/v1"), 200, "[]");
    let mgr = manager(fetcher);
    let msg = only_failure(&mgr, "example-org/widget#v1");
    assert!(msg.contains("CITATION.cff of example-org/widget#v1: "), "{msg}");

    // Failed, not missing: the cached copy is grace-served and kept.
    let fetcher = MockFetcher::new().route(&raw("example-org/widget/HEAD"), 200, "[]");
    let mgr = manager(fetcher);
    seed_expired(mgr.store(), "github:example-org/widget", json!({"title": "Cached widget"}));
    let report = block_on(mgr.retrieve(&cites(&["example-org/widget"]))).unwrap();
    assert!(report.is_complete(), "grace-served: {:?}", report.failures);
    assert_eq!(mgr.get("github", "example-org/widget").unwrap()["title"], "Cached widget");
}

/// A status other than 2xx/404 from raw.githubusercontent.com, or a transport
/// error, is a failure, and asks nothing of the API.
#[test]
fn raw_errors_fail_without_asking_the_api() {
    let fetcher = MockFetcher::new().route(&raw("example-org/widget/HEAD"), 500, "oops");
    let calls = fetcher.calls();
    let mgr = manager(fetcher);
    let msg = only_failure(&mgr, "example-org/widget");
    assert!(msg.contains("status 500"), "{msg}");
    assert!(calls.borrow().iter().all(|c| c.url.starts_with(RAW)));

    // No route: the mock's transport error.
    let mgr = manager(MockFetcher::new());
    let msg = only_failure(&mgr, "example-org/widget");
    assert!(msg.starts_with("fetch error:"), "{msg}");
}

// --- no CITATION.cff: the API fallback ---------------------------------------

/// No CITATION.cff on the default branch: the API confirms the repository, and
/// the fallback item uses its canonical name.
#[test]
fn no_cff_falls_back_to_the_repository() {
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/HEAD"), 404, "404: Not Found")
        .route(
            &api("example-org/widget"),
            200,
            r#"{"full_name": "Example-Org/Widget", "html_url": "https://github.com/Example-Org/Widget", "default_branch": "main"}"#,
        );
    let calls = fetcher.calls();
    let mgr = manager(fetcher);
    let report = block_on(mgr.retrieve(&cites(&["example-org/widget"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    assert_eq!(
        mgr.get("github", "example-org/widget").unwrap(),
        json!({
            "id": "github:example-org/widget",
            "type": "software",
            "title": "GitHub repository Example-Org/Widget",
            "URL": "https://github.com/Example-Org/Widget",
            "github_repository": "Example-Org/Widget"
        })
    );

    let calls = calls.borrow();
    let urls: Vec<&str> = calls.iter().map(|c| c.url.as_str()).collect();
    assert_eq!(urls, vec![raw("example-org/widget/HEAD"), api("example-org/widget")]);
    let api_call = &calls[1];
    assert_eq!(api_call.method, Method::Get);
    assert_eq!(api_call.headers["accept"], "application/vnd.github+json");
    assert_eq!(api_call.headers["x-github-api-version"], "2022-11-28");
}

/// A repository whose API answer lacks `full_name` is shown with the key's
/// spelling.
#[test]
fn fallback_without_a_canonical_name_uses_the_key() {
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/HEAD"), 404, "")
        .route(&api("example-org/widget"), 200, r#"{"id": 1}"#);
    let mgr = manager(fetcher);
    block_on(mgr.retrieve(&cites(&["example-org/widget"]))).unwrap();
    let item = mgr.get("github", "example-org/widget").unwrap();
    assert_eq!(item["title"], "GitHub repository example-org/widget");
    assert_eq!(item["URL"], "https://github.com/example-org/widget");
}

/// Resolve `example-org/widget#<git_ref>`, whose CITATION.cff the raw host
/// does not serve at the ref (404 at `…/widget/<url_ref>/CITATION.cff`, where
/// `url_ref` is the ref as the URL spells it), with the further routes
/// `routes` (URL, status, body); answer the manager and the URLs requested.
fn resolve_without_cff(git_ref: &str, url_ref: &str, routes: &[(String, u16, &str)]) -> (Mgr, Vec<String>) {
    let key = format!("example-org/widget#{git_ref}");
    let mut fetcher = MockFetcher::new().route(&raw(&format!("example-org/widget/{url_ref}")), 404, "");
    for (url, status, body) in routes {
        fetcher = fetcher.route(url, *status, body);
    }
    let calls = fetcher.calls();
    let mgr = manager(fetcher);
    let report = block_on(mgr.retrieve(&cites(&[&key]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    let urls = calls.borrow().iter().map(|c| c.url.clone()).collect();
    (mgr, urls)
}

/// Resolve `example-org/widget#<git_ref>`, which has no CITATION.cff, with the
/// API routes `api_routes` (path under `/repos/`, status, body); answer the
/// item and the URLs requested.
fn fallback_at_ref(git_ref: &str, api_routes: &[(&str, u16, &str)]) -> (CslValue, Vec<String>) {
    let routes: Vec<(String, u16, &str)> =
        api_routes.iter().map(|(path, status, body)| (api(path), *status, *body)).collect();
    let (mgr, urls) = resolve_without_cff(git_ref, git_ref, &routes);
    (mgr.get("github", &format!("example-org/widget#{git_ref}")).unwrap(), urls)
}

const BRANCH_BODY: &str =
    r#"{"name": "dev", "commit": {"sha": "0000000000000000000000000000000000000000"}, "_links": {"html": "https://github.com/Example-Org/Widget/tree/dev"}}"#;
const SHA: &str = "abcdef1234567890abcdef1234567890abcdef12";

fn commit_body(sha: &str) -> String {
    format!(r#"{{"sha": "{sha}", "html_url": "https://github.com/Example-Org/Widget/commit/{sha}"}}"#)
}

/// A ref that is not hex-like is looked up as a branch first.
#[test]
fn fallback_labels_a_branch() {
    let (item, urls) =
        fallback_at_ref("dev", &[("example-org/widget/branches/dev", 200, BRANCH_BODY)]);
    assert_eq!(
        item,
        json!({
            "id": "github:example-org/widget#dev",
            "type": "software",
            "title": "GitHub repository Example-Org/Widget (branch dev)",
            "URL": "https://github.com/Example-Org/Widget/tree/dev",
            "github_repository": "Example-Org/Widget",
            "github_ref": "dev"
        })
    );
    assert_eq!(urls, vec![raw("example-org/widget/dev"), api("example-org/widget/branches/dev")]);
}

/// Not a branch, but a commit-ish the API resolves: a tag.
#[test]
fn fallback_labels_a_tag() {
    let (item, urls) = fallback_at_ref(
        "v1.0",
        &[
            ("example-org/widget/branches/v1.0", 404, r#"{"message": "Branch not found"}"#),
            ("example-org/widget/commits/v1.0", 200, &commit_body(SHA)),
        ],
    );
    assert_eq!(item["title"], "GitHub repository Example-Org/Widget (tag v1.0)");
    assert_eq!(item["URL"], "https://github.com/Example-Org/Widget/tree/v1.0");
    assert_eq!(item["github_ref"], "v1.0");
    assert_eq!(
        urls,
        vec![
            raw("example-org/widget/v1.0"),
            api("example-org/widget/branches/v1.0"),
            api("example-org/widget/commits/v1.0"),
        ]
    );
}

/// A hex-like ref is looked up as a commit first; the title shows the first
/// seven digits of the full SHA, and the URL the full SHA. An abbreviated ref
/// costs one more raw request, at the full SHA, before the fallback.
#[test]
fn fallback_labels_a_commit() {
    let (mgr, urls) = resolve_without_cff(
        "abcdef1",
        "abcdef1",
        &[
            (api("example-org/widget/commits/abcdef1"), 200, &commit_body(SHA)),
            (raw(&format!("example-org/widget/{SHA}")), 404, ""),
        ],
    );
    assert_eq!(
        mgr.get("github", "example-org/widget#abcdef1").unwrap(),
        json!({
            "id": "github:example-org/widget#abcdef1",
            "type": "software",
            "title": "GitHub repository Example-Org/Widget (commit abcdef1)",
            "URL": format!("https://github.com/Example-Org/Widget/commit/{SHA}"),
            "github_repository": "Example-Org/Widget",
            "github_ref": "abcdef1"
        })
    );
    assert_eq!(
        urls,
        vec![
            raw("example-org/widget/abcdef1"),
            api("example-org/widget/commits/abcdef1"),
            raw(&format!("example-org/widget/{SHA}")),
        ]
    );

    // The ref is matched case-insensitively against the SHA, and kept verbatim.
    let (mgr, _) = resolve_without_cff(
        "ABCDEF12",
        "ABCDEF12",
        &[
            (api("example-org/widget/commits/ABCDEF12"), 200, &commit_body(SHA)),
            (raw(&format!("example-org/widget/{SHA}")), 404, ""),
        ],
    );
    let item = mgr.get("github", "example-org/widget#ABCDEF12").unwrap();
    assert_eq!(item["title"], "GitHub repository Example-Org/Widget (commit abcdef1)");
    assert_eq!(item["github_ref"], "ABCDEF12");
}

/// raw.githubusercontent.com does not resolve every abbreviated SHA of an
/// existing commit: when the API resolves the ref to a commit, the file is
/// requested once more at the full SHA, and a CITATION.cff found there is the
/// citation, not the fallback.
#[test]
fn an_abbreviated_sha_is_retried_at_the_full_sha() {
    let cff = r#"{"cff-version": "1.2.0", "title": "Widget"}"#;
    let (mgr, urls) = resolve_without_cff(
        "abcdef1",
        "abcdef1",
        &[
            (api("example-org/widget/commits/abcdef1"), 200, &commit_body(SHA)),
            (raw(&format!("example-org/widget/{SHA}")), 200, cff),
        ],
    );
    assert_eq!(
        urls,
        vec![
            raw("example-org/widget/abcdef1"),
            api("example-org/widget/commits/abcdef1"),
            raw(&format!("example-org/widget/{SHA}")),
        ]
    );
    assert_eq!(
        mgr.get("github", "example-org/widget#abcdef1").unwrap(),
        json!({
            "id": "github:example-org/widget#abcdef1",
            "type": "software",
            "title": "Widget",
            "URL": "https://github.com/example-org/widget/tree/abcdef1",
            "github_repository": "example-org/widget",
            "github_ref": "abcdef1"
        })
    );

    // A server error on the second raw request is a failure, as on the first.
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/abcdef1"), 404, "")
        .route(&api("example-org/widget/commits/abcdef1"), 200, &commit_body(SHA))
        .route(&raw(&format!("example-org/widget/{SHA}")), 502, "");
    let mgr = manager(fetcher);
    let msg = only_failure(&mgr, "example-org/widget#abcdef1");
    assert!(msg.contains("status 502"), "{msg}");
}

/// A full 40-digit SHA without a CITATION.cff: no second raw request (the ref
/// is already the full SHA), the commit label and URL, and the 360-day
/// lifetime of an entry at a commit.
#[test]
fn fallback_at_a_full_sha() {
    let sha = "0123456789abcdef0123456789abcdef01234567";
    let commits = api(&format!("example-org/widget/commits/{sha}"));
    let (mgr, urls) = resolve_without_cff(sha, sha, &[(commits.clone(), 200, &commit_body(sha))]);
    assert_eq!(urls, vec![raw(&format!("example-org/widget/{sha}")), commits]);

    let key = format!("example-org/widget#{sha}");
    let item = mgr.get("github", &key).unwrap();
    assert_eq!(item["title"], "GitHub repository Example-Org/Widget (commit 0123456)");
    assert_eq!(item["URL"], format!("https://github.com/Example-Org/Widget/commit/{sha}"));
    assert_eq!(item["github_ref"], sha);
    // TTL jitter is ±15%.
    let expiry = stored_expiry(mgr.store(), &format!("github:{key}"));
    let days = (expiry.expires.as_millis() - NOW) / DAY_MS;
    assert!((306..=414).contains(&days), "{days}");
}

/// A ref with characters outside the unreserved set is percent-encoded per
/// path segment (`/` kept) in the API paths and in the fallback item's URL,
/// and kept verbatim in its title and `github_ref`.
#[test]
fn fallback_encodes_the_ref_in_api_paths_and_urls() {
    // A tag, found through `commits/` after `branches/` answers 404.
    let (mgr, urls) = resolve_without_cff(
        "feature/a+b#c",
        "feature/a%2Bb%23c",
        &[
            (api("example-org/widget/branches/feature/a%2Bb%23c"), 404, "{}"),
            (api("example-org/widget/commits/feature/a%2Bb%23c"), 200, &commit_body(SHA)),
        ],
    );
    assert_eq!(
        urls,
        vec![
            raw("example-org/widget/feature/a%2Bb%23c"),
            api("example-org/widget/branches/feature/a%2Bb%23c"),
            api("example-org/widget/commits/feature/a%2Bb%23c"),
        ]
    );
    let item = mgr.get("github", "example-org/widget#feature/a+b#c").unwrap();
    assert_eq!(item["title"], "GitHub repository Example-Org/Widget (tag feature/a+b#c)");
    assert_eq!(item["URL"], "https://github.com/Example-Org/Widget/tree/feature/a%2Bb%23c");
    assert_eq!(item["github_ref"], "feature/a+b#c");

    // A branch whose name is not ASCII: UTF-8 bytes, encoded.
    let (mgr, urls) = resolve_without_cff(
        "docs/été",
        "docs/%C3%A9t%C3%A9",
        &[(api("example-org/widget/branches/docs/%C3%A9t%C3%A9"), 200, BRANCH_BODY)],
    );
    assert_eq!(
        urls,
        vec![
            raw("example-org/widget/docs/%C3%A9t%C3%A9"),
            api("example-org/widget/branches/docs/%C3%A9t%C3%A9"),
        ]
    );
    let item = mgr.get("github", "example-org/widget#docs/été").unwrap();
    assert_eq!(item["title"], "GitHub repository Example-Org/Widget (branch docs/été)");
    assert_eq!(item["URL"], "https://github.com/Example-Org/Widget/tree/docs/%C3%A9t%C3%A9");
    assert_eq!(item["github_ref"], "docs/été");
}

/// A hex-like ref whose commit SHA does not start with it is a branch or a tag
/// that merely looks like a SHA.
#[test]
fn hex_like_branch_and_tag_names() {
    let other = "0123456789012345678901234567890123456789";
    let (item, urls) = fallback_at_ref(
        "deadbeef",
        &[
            ("example-org/widget/commits/deadbeef", 200, &commit_body(other)),
            ("example-org/widget/branches/deadbeef", 200, BRANCH_BODY),
        ],
    );
    assert_eq!(item["title"], "GitHub repository Example-Org/Widget (branch deadbeef)");
    assert_eq!(item["URL"], "https://github.com/Example-Org/Widget/tree/deadbeef");
    assert_eq!(urls.len(), 3);

    let (item, _) = fallback_at_ref(
        "cafe1234",
        &[
            ("example-org/widget/commits/cafe1234", 200, &commit_body(other)),
            ("example-org/widget/branches/cafe1234", 404, "{}"),
        ],
    );
    assert_eq!(item["title"], "GitHub repository Example-Org/Widget (tag cafe1234)");
}

// --- missing ------------------------------------------------------------------

/// A repository the API does not know is missing — reported, and a stale
/// cached copy removed — with and without a ref.
#[test]
fn missing_repository_is_missing_and_drops_the_cached_copy() {
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/gone/HEAD"), 404, "")
        .route(&api("example-org/gone"), 404, r#"{"message": "Not Found"}"#)
        .route(&raw("example-org/gone/dev"), 404, "")
        .route(&api("example-org/gone/branches/dev"), 404, "{}")
        .route(&api("example-org/gone/commits/dev"), 404, "{}")
        .route(&raw("example-org/gone/abcdef1"), 404, "")
        .route(&api("example-org/gone/commits/abcdef1"), 404, "{}");
    let mgr = manager(fetcher);
    seed_expired(mgr.store(), "github:example-org/gone", json!({"title": "Stale"}));
    seed_expired(mgr.store(), "github:example-org/gone#dev", json!({"title": "Stale"}));

    let keys = ["example-org/gone", "example-org/gone#dev", "example-org/gone#abcdef1"];
    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert_eq!(report.failures.len(), 3, "failures: {:?}", report.failures);
    for f in &report.failures {
        assert!(f.message.contains("repository `example-org/gone` not found"), "{}", f.message);
    }
    assert!(stored_ids(mgr.store()).is_empty(), "stale copies removed");
    assert!(mgr.get("github", "example-org/gone").is_err());
}

/// A ref the repository does not have (422 from `commits/{ref}`) is missing.
/// For an abbreviated SHA, the message says that it may be ambiguous.
#[test]
fn missing_ref_is_missing() {
    let full = "0123456789abcdef0123456789abcdef01234567";
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/nope"), 404, "")
        .route(&api("example-org/widget/branches/nope"), 404, "{}")
        .route(&api("example-org/widget/commits/nope"), 422, r#"{"message": "No commit found for SHA: nope"}"#)
        .route(&raw("example-org/widget/abcdef1"), 404, "")
        .route(&api("example-org/widget/commits/abcdef1"), 422, "{}")
        .route(&raw(&format!("example-org/widget/{full}")), 404, "")
        .route(&api(&format!("example-org/widget/commits/{full}")), 422, "{}");
    let mgr = manager(fetcher);
    seed_expired(mgr.store(), "github:example-org/widget#nope", json!({"title": "Stale"}));

    let full_key = format!("example-org/widget#{full}");
    let keys = ["example-org/widget#nope", "example-org/widget#abcdef1", &full_key];
    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert_eq!(report.failures.len(), 3, "failures: {:?}", report.failures);
    let mut messages: Vec<&str> = report.failures.iter().map(|f| f.message.as_str()).collect();
    messages.sort();
    let full_message = format!(
        "source error: GitHub repository `example-org/widget` has no branch, tag, or commit `{full}`"
    );
    assert_eq!(
        messages,
        vec![
            full_message.as_str(),
            "source error: GitHub repository `example-org/widget` has no branch, tag, or commit \
             `abcdef1` (an abbreviated commit SHA can be ambiguous in a large repository; a \
             longer prefix may resolve)",
            "source error: GitHub repository `example-org/widget` has no branch, tag, or commit `nope`",
        ]
    );
    assert!(stored_ids(mgr.store()).is_empty(), "stale copy removed");
}

// --- failed -------------------------------------------------------------------

/// The API's rate limit (403 or 429 with `x-ratelimit-remaining: 0`) is a
/// failure, never "missing": the message says a token raises the limit, and a
/// cached copy is grace-served.
#[test]
fn rate_limit_fails_and_suggests_a_token() {
    let limited = [("x-ratelimit-remaining", "0"), ("x-ratelimit-limit", "60")];
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/HEAD"), 404, "")
        .route_with_headers(&api("example-org/widget"), 403, &limited, r#"{"message": "API rate limit exceeded"}"#)
        .route(&raw("example-org/widget/dev"), 404, "")
        .route_with_headers(&api("example-org/widget/branches/dev"), 429, &limited, "{}");
    let mgr = manager(fetcher);
    let keys = ["example-org/widget", "example-org/widget#dev"];
    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert_eq!(report.failures.len(), 2, "failures: {:?}", report.failures);
    for f in &report.failures {
        assert!(f.message.contains("rate limit exceeded"), "{}", f.message);
        assert!(f.message.contains("token"), "{}", f.message);
        assert!(f.message.contains("with_token"), "{}", f.message);
    }

    // Failed, not missing: a cached copy within its grace window is kept.
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/HEAD"), 404, "")
        .route_with_headers(&api("example-org/widget"), 403, &limited, "{}");
    let mgr = manager(fetcher);
    seed_expired(mgr.store(), "github:example-org/widget", json!({"title": "Cached widget"}));
    let report = block_on(mgr.retrieve(&cites(&["example-org/widget"]))).unwrap();
    assert!(report.is_complete(), "grace-served: {:?}", report.failures);
    assert_eq!(mgr.get("github", "example-org/widget").unwrap()["title"], "Cached widget");
}

/// A 403 that is not the rate limit, or a 200 whose body is not JSON, is a
/// plain failure.
#[test]
fn other_api_errors_fail() {
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/HEAD"), 404, "")
        .route(&api("example-org/widget"), 403, r#"{"message": "Repository access blocked"}"#)
        .route(&raw("example-org/widget/dev"), 404, "")
        .route(&api("example-org/widget/branches/dev"), 200, "<html>not json</html>");
    let mgr = manager(fetcher);
    let report = block_on(mgr.retrieve(&cites(&["example-org/widget", "example-org/widget#dev"]))).unwrap();
    assert_eq!(report.failures.len(), 2, "failures: {:?}", report.failures);
    let msg = |key: &str| {
        report.failures.iter().find(|f| f.key == key).unwrap().message.clone()
    };
    assert_eq!(
        msg("example-org/widget"),
        "source error: GitHub API returned status 403 for GET /repos/example-org/widget"
    );
    assert!(msg("example-org/widget#dev").contains("not a JSON object"), "{}", msg("example-org/widget#dev"));
}

// --- the token ----------------------------------------------------------------

/// The token goes, as a bearer token, with every request — all of which are to
/// the two GitHub hosts — and nowhere without `with_token`. It never shows in
/// an error message or in `Debug`.
#[test]
fn token_is_sent_to_the_github_hosts_only() {
    let routes = || {
        MockFetcher::new()
            .route(&raw("example-org/widget/v1.0"), 404, "")
            .route(&api("example-org/widget/branches/v1.0"), 404, "{}")
            .route(&api("example-org/widget/commits/v1.0"), 200, &commit_body(SHA))
    };
    let fetcher = routes();
    let calls = fetcher.calls();
    let mgr = manager_with(fetcher, GithubSource::new(PARSER).with_token("s3cret-token"));
    let report = block_on(mgr.retrieve(&cites(&["example-org/widget#v1.0"]))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    let calls = calls.borrow();
    assert_eq!(calls.len(), 3);
    for call in calls.iter() {
        assert!(call.url.starts_with(RAW) || call.url.starts_with(API), "{}", call.url);
        assert_eq!(call.headers["authorization"], "Bearer s3cret-token", "{}", call.url);
        assert!(!call.url.contains("s3cret"));
    }

    // The token is trimmed (a value read from a file keeps its newline).
    let fetcher = routes();
    let calls = fetcher.calls();
    let mgr = manager_with(fetcher, GithubSource::new(PARSER).with_token(" s3cret-token\n"));
    block_on(mgr.retrieve(&cites(&["example-org/widget#v1.0"]))).unwrap();
    let calls = calls.borrow();
    assert_eq!(calls.len(), 3);
    for call in calls.iter() {
        assert_eq!(call.headers["authorization"], "Bearer s3cret-token", "{}", call.url);
    }

    // Without a token, with a blank one, or with one that has a character no
    // GitHub token has (which an HTTP client might quote in an error), no
    // request carries the header.
    let sources = [
        GithubSource::new(PARSER),
        GithubSource::new(PARSER).with_token("  "),
        GithubSource::new(PARSER).with_token("s3cret token"),
        GithubSource::new(PARSER).with_token("s3cret\ntoken"),
        GithubSource::new(PARSER).with_token("s3crét-token"),
        GithubSource::new(PARSER).with_token("s3cret-token\0"),
    ];
    for source in sources {
        let fetcher = routes();
        let calls = fetcher.calls();
        let mgr = manager_with(fetcher, source);
        block_on(mgr.retrieve(&cites(&["example-org/widget#v1.0"]))).unwrap();
        let calls = calls.borrow();
        assert_eq!(calls.len(), 3);
        assert!(calls.iter().all(|c| !c.headers.contains_key("authorization")), "{calls:?}");
    }

    // Rate limited with a token: the message neither shows the token nor
    // suggests one.
    let fetcher = MockFetcher::new()
        .route(&raw("example-org/widget/HEAD"), 404, "")
        .route_with_headers(&api("example-org/widget"), 403, &[("x-ratelimit-remaining", "0")], "{}");
    let mgr = manager_with(fetcher, GithubSource::new(PARSER).with_token("s3cret-token"));
    let msg = only_failure(&mgr, "example-org/widget");
    assert!(msg.contains("rate limit exceeded"), "{msg}");
    assert!(!msg.contains("s3cret") && !msg.contains("with_token"), "{msg}");

    let debug = format!("{:?}", GithubSource::new(PARSER).with_token("s3cret-token"));
    assert!(!debug.contains("s3cret"), "{debug}");
    assert!(debug.contains("redacted"), "{debug}");
}

// --- keys ---------------------------------------------------------------------

/// Keys outside the two accepted forms are missing, and nothing is sent.
#[test]
fn malformed_keys_are_missing_without_a_request() {
    let keys = [
        "owner",
        "owner/repo/x",
        "owner/repo#",
        "a b/c",
        "owner/repo#a..b",
        "https://github.com/o/r",
        "/repo",
        "owner/",
        "own_er/repo",
        "owner/..",
        "owner/re po",
        "owner/repo#a b",
        "owner/repo#/x",
        "owner/repo#x/",
        "owner/repo#a//b",
        "owner/repo#a:b",
        "owner/repo#a~1",
        "owner/repo#a^",
        "owner/repo#a?",
        "owner/repo#a*",
        "owner/repo#a[b",
        "owner/repo#a\\b",
        "owner/repo#main@{1}",
        "owner/repo#.hidden",
        "owner/repo#feature/.x",
        "owner/repo#tab\there",
        "o123456789012345678901234567890123456789/repo",
        // Other spellings of the default branch or of a named branch or tag.
        "owner/repo#HEAD",
        "owner/repo#@",
        "owner/repo#refs/heads/main",
        "owner/repo#heads/main",
        "owner/repo#tags/v1.0",
    ];
    let fetcher = MockFetcher::new();
    let calls = fetcher.calls();
    let mgr = manager(fetcher);
    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert_eq!(report.failures.len(), keys.len(), "failures: {:?}", report.failures);
    for f in &report.failures {
        assert!(
            f.message.contains("expected `owner/repo` or `owner/repo#ref`"),
            "{}: {}",
            f.key,
            f.message
        );
        assert!(f.message.contains(&format!("`github:{}`", f.key)), "{}", f.message);
        let alias = ["#HEAD", "#@", "#refs/", "#heads/", "#tags/"].iter().any(|a| f.key.contains(a));
        assert_eq!(f.message.contains("name the branch or tag itself"), alias, "{}", f.message);
    }
    assert!(calls.borrow().is_empty(), "no request: {:?}", calls.borrow());
}

/// `normalize_key` trims and lowercases `owner/repo`, keeps the ref verbatim,
/// and is idempotent; two spellings of a key are one request and one entry.
#[test]
fn normalize_key_folds_the_repository_but_not_the_ref() {
    let source = GithubSource::new(PARSER);
    for (key, expected) in [
        ("  Owner/Repo  ", "owner/repo"),
        ("Owner/Repo#Feature/X", "owner/repo#Feature/X"),
        (" PyCQA/Flake8#V1.0#Ab ", "pycqa/flake8#V1.0#Ab"),
        ("owner/repo#ABCDEF1", "owner/repo#ABCDEF1"),
    ] {
        let once = source.normalize_key(key);
        assert_eq!(once, expected, "{key:?}");
        assert_eq!(source.normalize_key(&once), once, "idempotent on {key:?}");
    }

    let cff = r#"{"cff-version": "1.2.0", "title": "Widget"}"#;
    let fetcher = MockFetcher::new().route(&raw("example-org/widget/Main"), 200, cff);
    let calls = fetcher.calls();
    let mgr = manager(fetcher);
    let keys = ["Example-Org/Widget#Main", " example-org/WIDGET#Main"];
    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);
    assert_eq!(calls.borrow().len(), 1);
    assert_eq!(stored_ids(mgr.store()), vec!["github:example-org/widget#Main"]);
    let item = mgr.get("github", "EXAMPLE-ORG/widget#Main").unwrap();
    assert_eq!(item["id"], "github:example-org/widget#Main");
}

// --- lifetimes and declarations -------------------------------------------------

/// An entry at a full 40-digit commit SHA lives 360 days (± jitter); any other
/// entry the 30-day default.
#[test]
fn full_sha_refs_get_the_long_ttl() {
    let cff = r#"{"cff-version": "1.2.0", "title": "Widget"}"#;
    let sha = "0123456789abcdef0123456789abcdef01234567";
    let fetcher = MockFetcher::new()
        .route(&raw(&format!("example-org/widget/{sha}")), 200, cff)
        .route(&raw("example-org/widget/main"), 200, cff)
        .route(&raw("example-org/widget/0123456"), 200, cff);
    let mgr = manager(fetcher);
    let keys = [
        format!("example-org/widget#{sha}"),
        "example-org/widget#main".to_string(),
        "example-org/widget#0123456".to_string(),
    ];
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let report = block_on(mgr.retrieve(&cites(&keys))).unwrap();
    assert!(report.is_complete(), "failures: {:?}", report.failures);

    let lifetime_days = |key: &str| {
        let expiry = stored_expiry(mgr.store(), &format!("github:{key}"));
        (expiry.expires.as_millis() - NOW) / DAY_MS
    };
    // TTL jitter is ±15%.
    assert!((306..=414).contains(&lifetime_days(keys[0])), "{}", lifetime_days(keys[0]));
    assert!((25..=35).contains(&lifetime_days(keys[1])), "{}", lifetime_days(keys[1]));
    assert!((25..=35).contains(&lifetime_days(keys[2])), "abbreviated SHA: {}", lifetime_days(keys[2]));
}

#[test]
fn github_source_declares_its_limits_and_no_chaining() {
    let source = GithubSource::new(PARSER);
    assert_eq!(source.chunk_size(), 1);
    assert_eq!(source.min_interval(), Duration::from_millis(1000));
    assert_eq!(source.default_ttl(), Duration::from_secs(30 * 24 * 60 * 60));
    assert_eq!(
        source.refresh_batching(),
        RefreshBatching {
            min_batch: 5,
            max_defer: Duration::from_secs(7 * 24 * 60 * 60),
            top_up: Some(TopUp {
                min_age_percent: 80,
                fill: Fill::Extra(0),
            }),
        }
    );
    assert!(source.chains_to().is_empty());
    let item = json!({"title": "Widget", "DOI": "10.5281/zenodo.0000001"});
    assert_eq!(
        source.interpret("example-org/widget", item.clone()),
        Interpreted::Concrete(item),
        "a DOI in a CITATION.cff is not chained"
    );
}
