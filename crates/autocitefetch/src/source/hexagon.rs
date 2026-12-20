//! The `hexagon` source: preprints on Hexagon (<https://hexagonmath.org/>).
//!
//! `hexagon` is the prefix this is *conventionally* registered under, not one
//! it declares: the host names it at
//! [`register`](crate::manager::CitationManager::register) time and may pick any
//! other. See the [`source`](crate::source) module docs.
//!
//! Hexagon identifies a record as `XXXX.YYYYY` (four digits, a dot, five
//! digits) and a version of it as `XXXX.YYYYYvN`, the syntax of new-style arXiv
//! ids, and it serves an arXiv-compatible Atom API. This source therefore
//! shares its request, feed reader, version handling, and read-side DOI logic
//! with the [`arxiv`](super::arxiv) source (the crate-private `source/atom.rs`,
//! whose module docs describe the feed reader). What is specific to Hexagon:
//!
//! # Keys
//!
//! * **The default [`Source::normalize_key`] is right** (trim, then
//!   ASCII-lowercase): an id is digits, a dot, and an optional `v`, so the only
//!   letter whose case can vary is the `v`, and `2612.04971V2` is the same
//!   version as `2612.04971v2`. Folding it gives the two spellings one cache id
//!   (arXiv cannot do this, because its old-style ids carry a case-significant
//!   subject class).
//! * **Keys are validated before any request.** A key must match
//!   `^\d{4}\.\d{5}(v[1-9]\d*)?$` (the identifier pattern of Hexagon's OpenAPI
//!   description), with a version that fits a `u32`. Anything else can never
//!   resolve, so it is answered [`Outcome::Missing`] with a message naming the
//!   expected form, and it is never sent: the API takes the ids of a chunk in
//!   one `id_list`, and one malformed id must not cost the others their answer.
//!   When no key of a chunk is valid, no request is made at all.
//!
//! # Requests
//!
//! * One `GET https://hexagonmath.org/api/query?id_list=<ids>&max_results=<n>`
//!   answers the valid keys of a chunk. The API takes **at most 50 ids and 2048
//!   characters** in `id_list`; a chunk is 50 keys, and a valid key is at most
//!   21 characters (`XXXX.YYYYYv` and the ten digits of a `u32`), so a full
//!   `id_list` is at most 1099 characters. An id that does not exist is simply
//!   absent from the feed.
//! * **The Atom endpoint ignores an explicit version.** It always answers the
//!   *latest published* version of the base id: `id_list=2612.03012v1` returns
//!   the `v2` entry. So a versioned key `…vN` is resolved like this:
//!   - the feed carries that exact version (the common case: citing the
//!     latest version): it is used, and no other request is made;
//!   - the feed carries no entry for the base: the record does not exist,
//!     [`Outcome::Missing`];
//!   - the feed carries another version of the base: one
//!     `GET https://hexagonmath.org/api/v1/works/<base>vN` (`accept:
//!     application/json`), the JSON API, which honors the version. A 200 is
//!     mapped to the same CSL item as an Atom entry; a 404 means that version
//!     does not exist ([`Outcome::Missing`]); any other status, a transport
//!     error, an unparseable body, or a `work` whose `versionId` is not the
//!     requested one is [`Outcome::Failed`].
//!
//!   A versionless key resolves to the best entry of its base (the highest
//!   version), or [`Outcome::Missing`] when the base is absent from the feed.
//! * A whole-request failure of the Atom query (transport, non-2xx, non-UTF-8,
//!   malformed XML) is [`Outcome::Failed`] for every valid key of the chunk.
//! * **Requests inside one chunk are paced too.** The
//!   [driver](crate::driver) spaces *chunks* by [`Source::min_interval`],
//!   measured from the start of a chunk. A chunk that needs JSON fallbacks
//!   makes several requests, so it spaces them itself, start to start, with
//!   [`RetrieveCtx::timer`] and [`RetrieveCtx::clock`]. Since the driver
//!   measures from the chunk's *first* request, such a chunk also waits out
//!   the interval after its *last* request before it returns, so that the next
//!   chunk (or the next pass) cannot follow that request immediately. This costs
//!   at most one interval per chunk, and only in a chunk that made a fallback
//!   request. The waits are announced as [`Wait::RateLimit`], like the driver's.
//!
//! # The CSL item
//!
//! Built by hand, of the same shape from an Atom entry and from a JSON `work`:
//!
//! ```json
//! {
//!   "type": "article",
//!   "title": "…",
//!   "author": [{"family": "…", "given": "…"}, {"literal": "<organization>"}],
//!   "issued": {"date-parts": [[2026, 12, 20]]},
//!   "publisher": "Hexagon",
//!   "number": "hexagon:2612.04971v2",
//!   "URL": "https://hexagonmath.org/2612.04971v2",
//!   "DOI": "…",
//!   "hexagonid": "2612.04971",
//!   "hexagon_version_number": 2
//! }
//! ```
//!
//! * `type: "article"` is CSL 1.0.2's type for a preprint.
//! * Authors: an author Hexagon marks as an `organization`
//!   (`<mathlake:contributorType>`, JSON `contributorKind`) is a CSL
//!   `literal`; a person is split naively, the last token being the family
//!   name, as for arXiv.
//! * `issued` is the date of the version used (Atom `<updated>`, JSON
//!   `versionCreatedAt`), falling back to the record's first submission (Atom
//!   `<published>`, JSON `createdAt`).
//! * `number` and `URL` follow the key **as requested**: a versionless key
//!   cites the record (`hexagon:2612.04971`, and the canonical record page
//!   `https://hexagonmath.org/2612.04971`, which shows the latest version), a
//!   versioned key cites that version. `hexagon:` there is Hexagon's own
//!   identifier scheme (as in its `<mathlake:identifier>` and its BibTeX
//!   `howpublished`), not the prefix the host registered this source under,
//!   which a cached item must not depend on.
//! * `DOI` only when the feed (`<arxiv:doi>`, read as for arXiv) or the JSON
//!   `doi` has a non-blank one, verbatim; `hexagonid` is the base id and
//!   `hexagon_version_number` the version of the entry used (for a
//!   versionless key, the latest).
//! * No `abstract`, as for arXiv.
//!
//! # Fetch step and read step
//!
//! What is cached is what Hexagon answered, whatever the configuration. On
//! read ([`Source::interpret`]), the shared DOI logic applies, with no
//! overrides: a *versionless* key whose item has a DOI chains to the prefix set
//! by [`HexagonSource::chain_dois_to`] (default `Some("doi")`), with
//! `set_properties = { hexagonid }`; a versioned key never chains, since a DOI
//! would drop the version distinction. No DOI has been observed on Hexagon so
//! far, so in practice items are read as they are.
//!
//! [`Outcome::Missing`]: crate::source::Outcome::Missing
//! [`Outcome::Failed`]: crate::source::Outcome::Failed
//! [`Wait::RateLimit`]: crate::report::Wait::RateLimit

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;

use crate::batching::{Fill, RefreshBatching, TopUp};
use crate::csl::{CslValue, cite_id};
use crate::env::{Timestamp, millis_i64};
use crate::error::Error;
use crate::fetch::Request;
use crate::report::{Event, Wait};
use crate::source::atom::{self, AtomApi, Author, Entry};
use crate::source::{Interpreted, Resolution, RetrieveCtx, Source};
use crate::BoxFuture;

/// The Hexagon Atom query endpoint, for the shared Atom code.
const API: AtomApi = AtomApi {
    base_url: "https://hexagonmath.org/api/query",
    abs_host: "hexagonmath.org",
    label: "Hexagon",
};
/// The JSON record endpoint; the versioned id is appended.
const WORKS_URL: &str = "https://hexagonmath.org/api/v1/works/";
/// Where a cited record or version is shown; the key is appended.
const RECORD_URL: &str = "https://hexagonmath.org/";
/// The default DOI chain target; see [`HexagonSource::chain_dois_to`].
const DEFAULT_DOI_PREFIX: &str = "doi";
/// The API's maximum number of ids per query.
const CHUNK_SIZE: usize = 50;
/// No read rate limit is documented; one request per second is polite.
const MIN_INTERVAL_MS: u64 = 1000;
const TTL_SECS: u64 = 10 * 24 * 60 * 60;

/// The Hexagon preprint source. See the [module docs](self).
///
/// Carries the DOI chain target, which applies when a cached item is read
/// ([`Source::interpret`]), never to what is cached.
pub struct HexagonSource {
    /// Prefix to delegate DOI lookups to, or `None` to never chain.
    doi_prefix: Option<String>,
}

impl Default for HexagonSource {
    fn default() -> Self {
        HexagonSource {
            doi_prefix: Some(DEFAULT_DOI_PREFIX.to_string()),
        }
    }
}

impl HexagonSource {
    pub fn new() -> Self {
        Self::default()
    }

    /// Choose which prefix a record's DOI is chained to — or switch DOI
    /// chaining off. Builder-style; defaults to `Some("doi")`. The same
    /// semantics as [`ArxivSource::chain_dois_to`](crate::source::ArxivSource::chain_dois_to):
    ///
    /// * `Some(prefix)` — a *versionless* key whose item has a DOI resolves to
    ///   [`Interpreted::Chained`] at `(prefix, doi)`, carrying `hexagonid` in
    ///   `set_properties`. Name the prefix the DOI source was
    ///   [registered](crate::manager::CitationManager::register) under; a
    ///   prefix with no source behind it is reported as a failure on the chain
    ///   target, attributed to the Hexagon citation.
    /// * `None` — never chain: every item is read as Hexagon metadata (with
    ///   its `DOI` field, when there is one).
    ///
    /// It applies on read: changing it reinterprets the items already cached,
    /// without a request.
    pub fn chain_dois_to(mut self, prefix: Option<&str>) -> Self {
        self.doi_prefix = prefix.map(String::from);
        self
    }

    /// The prefix DOIs are currently chained to, or `None` when chaining is
    /// off. The read side of [`Self::chain_dois_to`].
    pub fn doi_chain_prefix(&self) -> Option<&str> {
        self.doi_prefix.as_deref()
    }
}

impl Source for HexagonSource {
    fn chunk_size(&self) -> usize {
        CHUNK_SIZE
    }
    fn min_interval(&self) -> Duration {
        Duration::from_millis(MIN_INTERVAL_MS)
    }
    fn default_ttl(&self) -> Duration {
        Duration::from_secs(TTL_SECS)
    }
    /// One Atom request answers up to 50 ids at the same cost as one: wait for
    /// 10 stale entries (or one needed one) before querying, and then fill the
    /// request with entries at least half way through their lifetime. A
    /// hard-expired entry waits at most 2 days. (A versioned key whose version
    /// is not the latest costs a JSON request of its own when it is refreshed,
    /// pulled forward or not; such keys are rare.)
    fn refresh_batching(&self) -> RefreshBatching {
        RefreshBatching {
            min_batch: 10,
            max_defer: Duration::from_secs(2 * 24 * 60 * 60),
            top_up: Some(TopUp {
                min_age_percent: 50,
                fill: Fill::ChunkBoundary,
            }),
        }
    }
    fn chains_to(&self) -> Vec<&str> {
        self.doi_prefix.as_deref().into_iter().collect()
    }
    // `normalize_key`: the trait default (trim + ASCII-lowercase); see the
    // module docs.
    fn retrieve_chunk<'a>(
        &'a self,
        keys: Vec<String>,
        ctx: &'a RetrieveCtx<'a>,
    ) -> BoxFuture<'a, Vec<Resolution>> {
        Box::pin(retrieve_impl(keys, ctx))
    }

    /// The shared DOI logic, with no overrides; see the
    /// [module docs](self) ("Fetch step and read step").
    fn interpret(&self, key: &str, item: CslValue) -> Interpreted {
        atom::interpret_doi(key, item, None, self.doi_prefix.as_deref(), "hexagonid")
    }
}

/// Validate a (normalized) key against `^\d{4}\.\d{5}(v[1-9]\d*)?$`, with a
/// version that fits a `u32`. Returns the requested version (`None` for a
/// versionless key); the base id is always the first [`BASE_LEN`] bytes.
fn parse_key(key: &str) -> Option<Option<u32>> {
    let b = key.as_bytes();
    if b.len() < BASE_LEN
        || !b[..4].iter().all(u8::is_ascii_digit)
        || b[4] != b'.'
        || !b[5..BASE_LEN].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let rest = &key[BASE_LEN..];
    if rest.is_empty() {
        return Some(None);
    }
    let digits = rest.strip_prefix('v')?;
    // `[1-9]\d*`: no leading zero (so no `v0`), digits only. `parse` alone
    // would also accept a leading `+`.
    if !digits.starts_with(|c: char| matches!(c, '1'..='9'))
        || !digits.bytes().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    digits.parse::<u32>().ok().map(Some)
}

/// The length of a base id, `XXXX.YYYYY`.
const BASE_LEN: usize = 10;

/// The retrieval body; see the module docs ("Requests").
async fn retrieve_impl<'a>(keys: Vec<String>, ctx: &'a RetrieveCtx<'a>) -> Vec<Resolution> {
    let interval = Duration::from_millis(MIN_INTERVAL_MS);

    // One Atom request for the valid keys; none if there are none (and then
    // the loop below never reads `feed`).
    let mut last_start: Option<Timestamp> = None;
    let feed = {
        let ids: Vec<&str> = keys
            .iter()
            .map(String::as_str)
            .filter(|k| parse_key(k).is_some())
            .collect();
        if ids.is_empty() {
            Ok(Vec::new())
        } else {
            last_start = Some(ctx.clock.now());
            atom::query(ctx.fetcher, &API, &ids).await
        }
    };

    let mut fallback_made = false;
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(version) = parse_key(&key) else {
            let msg = alloc::format!(
                "malformed Hexagon identifier `{}`: expected `XXXX.YYYYY` or \
                 `XXXX.YYYYYvN` (four digits, a dot, five digits, and optionally \
                 `v` and a version number from 1)",
                cite_id(ctx.prefix, &key)
            );
            out.push(Resolution::missing(key, Error::Source(msg)));
            continue;
        };
        let entries = match &feed {
            Ok(entries) => entries,
            Err(msg) => {
                out.push(Resolution::failed(key, Error::Source(msg.clone())));
                continue;
            }
        };
        let base = &key[..BASE_LEN];
        let res = match version {
            None => match atom::select_best(entries, base) {
                Some(e) => Resolution::concrete(key.clone(), build_csl(e, &key)),
                None => missing_record(ctx, &key),
            },
            Some(v) => {
                if let Some(e) = entries.iter().find(|e| e.id == base && e.version == Some(v)) {
                    Resolution::concrete(key.clone(), build_csl(e, &key))
                } else if !entries.iter().any(|e| e.id == base) {
                    missing_record(ctx, &key)
                } else {
                    // The feed carries another version of the base (the Atom
                    // API answers the latest version whatever was asked): ask
                    // the JSON API, which honors the version.
                    pace(ctx, &mut last_start, interval).await;
                    fallback_made = true;
                    fetch_version(ctx, &key, v).await
                }
            }
        };
        out.push(res);
    }

    // The driver measures its gap before the next chunk from this chunk's
    // first request; wait out the interval after the last fallback so the next
    // request cannot follow it immediately.
    if fallback_made {
        pace(ctx, &mut last_start, interval).await;
    }
    out
}

/// The feed loaded, and the record of `key` is not in it: Hexagon has no such
/// record.
fn missing_record(ctx: &RetrieveCtx<'_>, key: &str) -> Resolution {
    let msg = alloc::format!("no Hexagon record `{}`", cite_id(ctx.prefix, key));
    Resolution::missing(key, Error::Source(msg))
}

/// Wait until `interval` has passed since `last_start` (start to start), then
/// set `last_start` to now. The wait is announced as the driver announces its
/// own.
async fn pace(ctx: &RetrieveCtx<'_>, last_start: &mut Option<Timestamp>, interval: Duration) {
    if let Some(prev) = *last_start {
        let elapsed = ctx.clock.now().as_millis().saturating_sub(prev.as_millis());
        let remaining = millis_i64(interval).saturating_sub(elapsed.max(0));
        if remaining > 0 {
            let what = Wait::RateLimit { prefix: ctx.prefix };
            let dur = Duration::from_millis(remaining as u64);
            ctx.reporter.report(&Event::WaitStarted {
                what,
                expected: Some(dur),
            });
            ctx.timer.sleep(dur).await;
            ctx.reporter.report(&Event::WaitFinished { what });
        }
    }
    *last_start = Some(ctx.clock.now());
}

/// Fetch version `version` of a record from the JSON API, for the versioned
/// key `key` (`<base>v<version>`).
async fn fetch_version(ctx: &RetrieveCtx<'_>, key: &str, version: u32) -> Resolution {
    let mut url = String::from(WORKS_URL);
    atom::encode_query_into(&mut url, key);
    let req = Request::get(url).header("accept", "application/json");
    let resp = match ctx.fetcher.fetch(req).await {
        Ok(r) if r.is_success() => r,
        // 404 `{"error":"Record or version not found"}`. The record itself is
        // known to exist (it is in the feed), so it is the version that does
        // not.
        Ok(r) if r.status == 404 => {
            let msg = alloc::format!(
                "Hexagon record {} has no version {version} (`{}`)",
                &key[..BASE_LEN],
                cite_id(ctx.prefix, key)
            );
            return Resolution::missing(key, Error::Source(msg));
        }
        Ok(r) => {
            let msg = alloc::format!("Hexagon API returned status {} for `{key}`", r.status);
            return Resolution::failed(key, Error::Source(msg));
        }
        Err(e) => {
            let msg = alloc::format!("Hexagon fetch failed: {e}");
            return Resolution::failed(key, Error::Source(msg));
        }
    };
    let body: CslValue = match serde_json::from_slice(&resp.body) {
        Ok(v) => v,
        Err(e) => {
            let msg = alloc::format!("Hexagon API response for `{key}` is not valid JSON: {e}");
            return Resolution::failed(key, Error::Parse(msg));
        }
    };
    let Some(work) = body.get("work").and_then(CslValue::as_object) else {
        let msg = alloc::format!("Hexagon API response for `{key}` has no `work` object");
        return Resolution::failed(key, Error::Parse(msg));
    };
    match work.get("versionId").and_then(CslValue::as_str) {
        Some(id) if id == key => {}
        other => {
            let msg = alloc::format!(
                "Hexagon API answered `{key}` with version `{}`",
                other.unwrap_or("(none)")
            );
            return Resolution::failed(key, Error::Source(msg));
        }
    }
    let entry = work_to_entry(work, &key[..BASE_LEN], version);
    Resolution::concrete(key, build_csl(&entry, key))
}

/// Read a JSON `work` as the Atom entry it corresponds to, so both paths build
/// their CSL item with the one [`build_csl`].
fn work_to_entry(work: &serde_json::Map<String, CslValue>, base: &str, version: u32) -> Entry {
    let text = |field: &str| work.get(field).and_then(CslValue::as_str);
    let authors = work
        .get("authors")
        .and_then(CslValue::as_array)
        .map(|list| {
            list.iter()
                .filter_map(|a| {
                    // As in the feed: an author without a name is skipped.
                    let name = a.get("name")?.as_str()?;
                    let organization = a
                        .get("contributorKind")
                        .and_then(CslValue::as_str)
                        .is_some_and(|k| k.trim().eq_ignore_ascii_case("organization"));
                    Some(Author {
                        name: atom::collapse_ws(name),
                        organization,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Entry {
        id: base.to_string(),
        version: Some(version),
        title: text("title").map(atom::collapse_ws),
        authors,
        published: text("createdAt").map(|d| d.trim().to_string()),
        updated: text("versionCreatedAt").map(|d| d.trim().to_string()),
        doi: text("doi")
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .map(str::to_string),
    }
}

/// Map an entry (from the feed, or from the JSON API through
/// [`work_to_entry`]) to the CSL item for the requested `key`; see the module
/// docs ("The CSL item").
fn build_csl(e: &Entry, key: &str) -> CslValue {
    let mut obj = serde_json::Map::new();
    obj.insert("type".into(), CslValue::String("article".to_string()));
    if let Some(title) = &e.title {
        obj.insert("title".into(), CslValue::String(title.clone()));
    }
    obj.insert("author".into(), atom::build_authors(&e.authors));
    // The date of this version, else the first submission.
    let issued_src = e.updated.as_deref().or(e.published.as_deref());
    if let Some(issued) = atom::build_issued(issued_src) {
        obj.insert("issued".into(), issued);
    }
    obj.insert("publisher".into(), CslValue::String("Hexagon".to_string()));
    // Hexagon's identifier scheme, not the host's prefix (see the module docs).
    obj.insert("number".into(), CslValue::String(alloc::format!("hexagon:{key}")));
    obj.insert("URL".into(), CslValue::String(alloc::format!("{RECORD_URL}{key}")));
    if let Some(doi) = e.doi.as_deref().map(str::trim).filter(|d| !d.is_empty()) {
        // Verbatim, under the CSL-standard uppercase key (as for arXiv).
        obj.insert("DOI".into(), CslValue::String(doi.to_string()));
    }
    obj.insert("hexagonid".into(), CslValue::String(e.id.clone()));
    obj.insert(
        "hexagon_version_number".into(),
        match e.version {
            Some(n) => CslValue::from(n),
            None => CslValue::Null,
        },
    );
    CslValue::Object(obj)
}
