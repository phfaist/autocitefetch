//! The `arxiv` source: the arXiv Atom API.
//!
//! `arxiv` is the prefix this is *conventionally* registered under, not one it
//! declares: the host names it at
//! [`register`](crate::manager::CitationManager::register) time and may pick any
//! other. See the [`source`](crate::source) module docs.
//!
//! Fetches `https://export.arxiv.org/api/query?id_list=…&max_results=…`
//! through [`RetrieveCtx::fetcher`] (uniform I/O — no bypass), parses the
//! returned Atom feed with a small `no_std` pull tokenizer (the [`xmlparser`]
//! crate), and maps each entry to CSL-JSON built by hand.
//!
//! The request, the feed reader (entity decoding, CDATA, namespace-agnostic
//! matching), version handling, and the read-side DOI logic are shared with the
//! [`hexagon`](super::hexagon) source, whose API mirrors arXiv's: they live in
//! the crate-private `source/atom.rs`, whose module docs describe them. This
//! module documents what is specific to arXiv.
//!
//! Behaviour (broadly that of the JS/Python references, with fixes — the
//! entity handling is *not* shared with them):
//! * `GET …/api/query?id_list=<comma-joined, percent-encoded ids>&max_results=<n>`
//!   for a chunk of ≤100 ids. Keys arrive **already trimmed** of surrounding
//!   whitespace: this source's [`Source::normalize_key`] is applied by the
//!   manager centrally, so a stray space — as in `\cite{arXiv: 1211.1037}`,
//!   which would otherwise make arXiv answer 400 for the *whole* chunk — is gone
//!   before the key is encoded into the URL or matched against feed entries. The
//!   returned [`Resolution::key`] equals the key the manager sent, as the
//!   one-resolution-per-key contract requires.
//! * **Keys are trimmed but never lowercased**, i.e. this source narrows the
//!   [`Source::normalize_key`] default (trim + lowercase) to trim only. An
//!   arXiv id is *not* case-insensitive: old-style ids carry a subject class
//!   whose case is part of the identifier (`math.AG/0601001`, `cs.LG/0601001`,
//!   `astro-ph.CO/…`). Lowercasing would (a) send `math.ag/0601001` to an API
//!   whose acceptance of that spelling is unverified, and (b) break entry
//!   matching regardless, because the shared feed reader (`atom::parse_abs_id`)
//!   lowercases only to *locate* the `…/abs/` prefix and returns the id sliced
//!   out of the original feed text — so the feed's `math.AG/0601001` would no
//!   longer equal the request. The `arxivid` written into the CSL (and into a
//!   chain's `set_properties`) is that same case-preserved id, so the citation
//!   keeps the id as arXiv spells it. The `vN` suffix *is* matched case-insensitively
//!   (see `split_version`), but is deliberately not folded in the key either:
//!   `1211.1037V2` therefore resolves correctly while occupying its own cache
//!   id, which is a far smaller cost than mangling a subject class.
//! * Parse each `<entry>` for `<id>`, `<title>`, `<author><name>`,
//!   `<published>`, `<updated>`, and `<arxiv:doi>`. An entry whose `<id>` is not
//!   an `http(s)://arxiv.org/abs/<arxivid>` URL is an arXiv *error entry* and is
//!   skipped, so the corresponding requested key resolves to
//!   [`Outcome::Missing`]. Only the *per-entry* `<updated>` is read; the
//!   feed-level `<updated>` is ignored. Entity references in titles and names
//!   are decoded, CDATA sections are kept raw (see `source/atom.rs`).
//! * The CSL `issued` date is the entry's **`<updated>`** (the last-revision
//!   date, matching feedparser's `.date` and the JS reference), falling back to
//!   `<published>` (the original submission) only when `<updated>` is absent —
//!   so for a versioned request `issued` is that version's date, not v1's.
//! * A **blank DOI is no DOI**: an empty or whitespace-only `<arxiv:doi>` (or
//!   an override value of `""`) is treated as absent, so it can never chain to
//!   the empty key `doi:` and throw away good arXiv metadata.
//! * Map to CSL-JSON (`type: "article-journal"`) with extension fields
//!   `arxivid` and `arxiv_version_number`, and the feed's DOI (if any) under
//!   `DOI`.
//! * **Version resolution.** Feed entries are grouped by *base* arxivid (the id
//!   without its `vN` suffix). A key requested *with* an explicit `vN` selects
//!   that exact version; a *versionless* key selects the *best* returned entry
//!   for its base id — an entry that is itself versionless wins, otherwise the
//!   one with the highest version number.
//!
//! # Fetch step and read step
//!
//! [`retrieve_chunk`](Source::retrieve_chunk) does the above and nothing more:
//! every key that is found resolves to [`Outcome::Concrete`] with the arXiv
//! metadata of its entry and **the feed's DOI**. It consults no override and
//! takes no chaining decision, so what is cached is the same whatever the
//! options of the run. The options are applied when the item is read, by
//! [`interpret`](Source::interpret):
//!
//! 1. the effective DOI is computed from the overrides and the item's `DOI`
//!    (see `effective_doi` in `source/atom.rs`), and written back: `DOI` is
//!    set to it, or removed when there is none;
//! 2. a *versionless* key whose item then has a DOI chains, when a chain
//!    prefix is configured, to that prefix with the DOI verbatim as the key and
//!    `set_properties = { arxivid }` ([`Interpreted::Chained`]);
//! 3. otherwise the item is the answer ([`Interpreted::Concrete`]). An
//!    explicitly-versioned key is never chained: a DOI would drop the version
//!    distinction.
//!
//! Changing an override, or switching chaining off, therefore needs no arXiv
//! request: the cached arXiv metadata is read under the new options. An item
//! cached by autocitefetch 0.1.1 carries the DOI as it was *after* the
//! overrides of that time; it is read the same way, and corrected at its next
//! refresh.
//!
//! * **DOI overrides.** A caller may inject, replace, or *suppress* the DOI for
//!   a given arXiv id — supplied as data ([`ArxivSource::with_override_dois`]:
//!   `Some(doi)` to inject/replace, `None` to suppress). A JSON override file is
//!   read once at setup with [`load_override_dois`], whose pairs are then passed
//!   to `with_override_dois`. An override DOI *wins* over the feed's
//!   `<arxiv:doi>` and drives chaining like a feed DOI; a suppressing `None`
//!   keeps the arXiv metadata and skips chaining.
//! * **DOI delegation is configured, not assumed.** arXiv metadata is thin, so
//!   the good path is to hand the DOI to a DOI source and keep only `arxivid`
//!   here — but *which* prefix that source is registered under is the host's
//!   choice ([`Source`] declares no prefix). So the target prefix is data:
//!   [`ArxivSource::chain_dois_to`] takes `Some("doi")` (the
//!   default), `Some("dx")` if the host registered [`DoiSource`] under that name,
//!   or `None` to switch delegation off entirely and always emit concrete arXiv
//!   metadata. Naming a prefix with no registered source is not an error here —
//!   it surfaces as a failure on the chain target, attributed back to the arXiv
//!   citation that produced it.
//!
//! [`DoiSource`]: crate::source::DoiSource
//! [`Outcome::Concrete`]: crate::source::Outcome::Concrete
//! [`Outcome::Missing`]: crate::source::Outcome::Missing

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;

use hashbrown::HashMap;

use crate::batching::{Fill, RefreshBatching, TopUp};
use crate::csl::CslValue;
use crate::error::Error;
use crate::fetch::{Fetcher, Request};
use crate::source::atom::{self, AtomApi};
use crate::source::{Interpreted, Resolution, RetrieveCtx, Source};
use crate::BoxFuture;

/// The arXiv query endpoint, for the shared Atom code.
const API: AtomApi = AtomApi {
    base_url: "https://export.arxiv.org/api/query",
    abs_host: "arxiv.org",
    label: "arXiv",
};

/// The prefix DOI lookups are delegated to unless the host says otherwise —
/// the name [`DoiSource`](crate::source::DoiSource) is conventionally registered
/// under, and nothing more than a default (see
/// [`ArxivSource::chain_dois_to`]).
const DEFAULT_DOI_PREFIX: &str = "doi";
// 100 ids per query: the arXiv API takes the id list in the *query string* of a
// GET, and ~100 ids keeps the URL under the ~2000-character limit that proxies
// and servers commonly enforce (the JS reference documents the same bound).
const CHUNK_SIZE: usize = 100;
// arXiv asks for no more than one request every ~3 seconds.
const MIN_INTERVAL_MS: u64 = 3100;
const TTL_SECS: u64 = 10 * 24 * 60 * 60;

/// The arXiv Atom API source.
///
/// Carries the DOI chain target plus an optional per-id DOI-override map. Both
/// apply when a cached item is read ([`Source::interpret`]), never to what is
/// cached. Configure with the fluent builders, e.g.
/// `ArxivSource::new().chain_dois_to(None).with_override_dois(map)`.
pub struct ArxivSource {
    /// Prefix to delegate DOI lookups to, or `None` to keep arXiv metadata and
    /// never chain. Defaults to [`DEFAULT_DOI_PREFIX`].
    doi_prefix: Option<String>,
    /// arxivid → DOI overrides. `Some(doi)` injects/replaces the DOI; `None`
    /// suppresses it (keep arXiv metadata, don't chain).
    override_dois: HashMap<String, Option<String>>,
}

impl Default for ArxivSource {
    fn default() -> Self {
        ArxivSource {
            doi_prefix: Some(DEFAULT_DOI_PREFIX.to_string()),
            override_dois: HashMap::new(),
        }
    }
}

impl ArxivSource {
    pub fn new() -> Self {
        Self::default()
    }

    /// Choose which prefix an entry's DOI is chained to — or switch DOI
    /// chaining off. Builder-style; defaults to `Some("doi")`.
    ///
    /// It applies on read ([`Source::interpret`]): changing it reinterprets
    /// the items already cached, without a request.
    ///
    /// * `Some(prefix)` — a versionless entry that has a DOI resolves to
    ///   [`Interpreted::Chained`] at `(prefix, doi)`, carrying `arxivid` in
    ///   `set_properties`, so the richer DOI metadata is what a reader gets.
    ///   Name the prefix the DOI source was actually
    ///   [registered](crate::manager::CitationManager::register) under:
    ///   `"doi"` by convention, but a host is free to register
    ///   [`DoiSource`](crate::source::DoiSource) as `"dx"`, or to point this at
    ///   its own DOI-resolving source under any name. A prefix with no source
    ///   behind it is not rejected here — the manager reports the dangling
    ///   target as a failure attributed to the arXiv citation that produced it.
    /// * `None` — never chain: every resolved entry is emitted as concrete
    ///   arXiv metadata (with the `DOI` field still filled in when known).
    ///
    /// This is per-instance configuration precisely because a source does not
    /// own a prefix: two `ArxivSource`s in one manager may chain to two
    /// different DOI sources.
    pub fn chain_dois_to(mut self, prefix: Option<&str>) -> Self {
        self.doi_prefix = prefix.map(String::from);
        self
    }

    /// The prefix DOIs are currently chained to, or `None` when chaining is
    /// off. The read side of [`Self::chain_dois_to`].
    pub fn doi_chain_prefix(&self) -> Option<&str> {
        self.doi_prefix.as_deref()
    }

    /// Attach/merge an inline arXiv-id → DOI override map, keyed by *base*
    /// arxivid (no `vN` suffix). `Some(doi)` overrides whatever `<arxiv:doi>`
    /// the feed reports (override wins) and drives chaining like a feed DOI;
    /// `None` *suppresses* the DOI — the entry keeps its arXiv metadata and is
    /// not chained, even if the feed reports a DOI. Ids absent from the map use
    /// the feed's DOI as normal.
    ///
    /// Overrides are supplied as data: the host parses whatever config format
    /// it likes and passes `(arxivid, Option<doi>)` pairs (from a `HashMap`,
    /// `Vec`, array, …) — for a JSON file, the pairs [`load_override_dois`]
    /// answers. Calls merge; on a conflict the later call wins.
    ///
    /// Overrides apply on read ([`Source::interpret`]), never to what is
    /// cached: changing one takes effect at once, without an arXiv request.
    pub fn with_override_dois(
        mut self,
        map: impl IntoIterator<Item = (String, Option<String>)>,
    ) -> Self {
        for (k, v) in map {
            self.override_dois.insert(k, v);
        }
        self
    }
}

/// Fetch and parse a **JSON** DOI-override file, for
/// [`ArxivSource::with_override_dois`].
///
/// The file is an object `{ "<arxivid>": "<doi>" | null }`: a string injects
/// or replaces the DOI, a JSON `null` *suppresses* it (→ `None`). JSON is the
/// one built-in format (it is already a core dependency); for any other format,
/// parse it host-side and pass the data to `with_override_dois` directly.
///
/// Call it once, at setup, and pass the pairs on:
///
/// ```ignore
/// let overrides = load_override_dois(&fetcher, "file:overrides.json").await?;
/// let arxiv = ArxivSource::new().with_override_dois(overrides);
/// ```
///
/// * Entries passed to a **later** `with_override_dois` call win over the
///   file's, since calls merge in order.
/// * The request goes through `fetcher` as it is, outside
///   [`retrieve`](crate::manager::CitationManager::retrieve) and so without its
///   automatic retries: a host that wants retries passes a
///   [`RetryingFetcher`](crate::retry::RetryingFetcher).
/// * A failure — fetch, status, JSON, shape — is an **error at setup**,
///   [`Error::Source`] with the message that names it. (The removed
///   `with_override_dois_file` loaded the file during retrieval, where a
///   failure failed every arXiv key instead.)
pub async fn load_override_dois(
    fetcher: &dyn Fetcher,
    url: &str,
) -> Result<Vec<(String, Option<String>)>, Error> {
    load_override_file(fetcher, url).await.map_err(Error::Source)
}

impl Source for ArxivSource {
    fn chunk_size(&self) -> usize {
        CHUNK_SIZE
    }
    fn min_interval(&self) -> Duration {
        Duration::from_millis(MIN_INTERVAL_MS)
    }
    fn default_ttl(&self) -> Duration {
        Duration::from_secs(TTL_SECS)
    }
    /// One request answers up to 100 ids at the same cost, and each
    /// costs a 3 s pacing gap: wait for 20 stale entries (or one needed one)
    /// before querying, and then fill the request with entries at least half
    /// way through their lifetime. A hard-expired entry waits at most 2 days.
    fn refresh_batching(&self) -> RefreshBatching {
        RefreshBatching {
            min_batch: 20,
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
    fn normalize_key(&self, key: &str) -> String {
        // Trim only — deliberately **not** the default's added lowercasing. See
        // the module docs: an old-style arXiv id's subject class is
        // case-significant (`math.AG/0601001`).
        String::from(key.trim())
    }
    fn retrieve_chunk<'a>(
        &'a self,
        keys: Vec<String>,
        ctx: &'a RetrieveCtx<'a>,
    ) -> BoxFuture<'a, Vec<Resolution>> {
        Box::pin(retrieve_impl(keys, ctx))
    }

    /// Apply the DOI overrides and the chain target to a cached item; see the
    /// [module docs](self) ("Fetch step and read step").
    fn interpret(&self, key: &str, item: CslValue) -> Interpreted {
        atom::interpret_doi(
            key,
            item,
            Some(&self.override_dois),
            self.doi_prefix.as_deref(),
            "arxivid",
        )
    }
}

/// The retrieval body: query the API for `keys`, and answer each with the arXiv
/// metadata of its entry and the feed's DOI. No override, no chaining: those
/// apply on read ([`ArxivSource::interpret`](Source::interpret)).
async fn retrieve_impl<'a>(keys: Vec<String>, ctx: &'a RetrieveCtx<'a>) -> Vec<Resolution> {
    // The manager has already trimmed surrounding whitespace from every key
    // (this source's `Source::normalize_key`), so none is done here — a key
    // like `"1211.1037 "`, which would encode to `1211.1037%20` and make arXiv
    // 400 the whole chunk, can no longer reach this point.
    let entries = match atom::query(ctx.fetcher, &API, &keys).await {
        Ok(e) => e,
        Err(msg) => return atom::fail_all(keys, msg),
    };

    keys.into_iter()
        .map(|key| resolve_key(key, &entries))
        .collect()
}

/// Fetch and parse the JSON DOI-override file: an object
/// `{ "<arxivid>": "<doi>" | null }` where a string injects a DOI and `null`
/// suppresses it. JSON only (for other formats, parse host-side). Any
/// fetch/parse/shape error is returned as a message (see
/// [`load_override_dois`]).
async fn load_override_file(
    fetcher: &dyn Fetcher,
    url: &str,
) -> Result<Vec<(String, Option<String>)>, String> {
    let resp = fetcher
        .fetch(Request::get(url.to_string()))
        .await
        .map_err(|e| alloc::format!("arXiv DOI-override file fetch failed: {e}"))?;
    if !resp.is_success() {
        return Err(alloc::format!(
            "arXiv DOI-override file returned status {}",
            resp.status
        ));
    }
    let value: CslValue = serde_json::from_slice(&resp.body)
        .map_err(|e| alloc::format!("arXiv DOI-override file is not valid JSON: {e}"))?;
    let obj = value
        .as_object()
        .ok_or_else(|| "arXiv DOI-override file is not a JSON object".to_string())?;
    let mut map = Vec::with_capacity(obj.len());
    for (k, v) in obj {
        match v {
            CslValue::String(s) => {
                map.push((k.clone(), Some(s.clone())));
            }
            CslValue::Null => {
                map.push((k.clone(), None));
            }
            _ => {
                return Err(alloc::format!(
                    "arXiv DOI-override entry `{k}` must be a string or null"
                ));
            }
        }
    }
    Ok(map)
}


/// Resolve one requested key against the parsed feed entries.
///
/// The manager has already trimmed surrounding whitespace (this source's
/// `Source::normalize_key`) and has *not* changed the key's case, so it is
/// matched byte-for-byte against the feed's case-preserved `arxivid`; every
/// `Resolution` returned here carries `key` exactly as the manager supplied it,
/// since the manager pairs resolutions back to requests by that string.
///
/// A found key is always concrete, with the feed's DOI: overrides and chaining
/// are applied on read (`ArxivSource::interpret`).
fn resolve_key(key: String, entries: &[atom::Entry]) -> Resolution {
    let (base, req_version) = atom::split_version(&key);

    let found = match req_version {
        // Explicit version requested: that exact version.
        Some(v) => entries
            .iter()
            .find(|e| e.id == base && e.version == Some(v)),
        // Versionless: the BEST entry among all returned for this base id.
        None => atom::select_best(entries, base),
    };
    match found {
        Some(e) => {
            // A blank feed DOI counts as none.
            let feed_doi = e.doi.as_deref().map(str::trim).filter(|d| !d.is_empty());
            Resolution::concrete(key, build_csl(e, feed_doi))
        }
        // The feed loaded and parsed; this id (or exact version) simply is not
        // in it. Authoritatively absent ⇒ `Missing` (report, drop any stale
        // copy), not `Failed` (a whole-request/transport failure — those stay
        // `fail_all` above).
        None => {
            let msg = alloc::format!("no arXiv entry returned for `{key}`");
            Resolution::missing(key, Error::Source(msg))
        }
    }
}

/// Map a parsed arXiv entry to a CSL-JSON object (built by hand). `doi` is the
/// feed's DOI (overrides apply on read); when `Some`, it is written **verbatim**
/// under the canonical CSL-JSON `DOI` key (DOIs display in their registered
/// case). Note this is distinct from the `doi:` chain *cache id*, which the
/// manager lowercases via the `doi` source's [`Source::normalize_key`] for
/// case-insensitive dedup.
fn build_csl(e: &atom::Entry, doi: Option<&str>) -> CslValue {
    let mut obj = serde_json::Map::new();
    obj.insert("type".into(), CslValue::String("article-journal".to_string()));

    if let Some(title) = &e.title {
        obj.insert("title".into(), CslValue::String(title.clone()));
    }

    // Persons, split naively (last token = family). arXiv's feed marks no
    // author as an organization, so none becomes a `literal`.
    obj.insert("author".into(), atom::build_authors(&e.authors));

    // CSL `issued` is the *last-revision* date: `<updated>` when present (this
    // matches feedparser's `.date` alias used by the JS reference), falling
    // back to `<published>` (the original v1 submission) only when the entry
    // carries no `<updated>`. For an explicitly-versioned request the selected
    // entry *is* that version, so its `<updated>` is that version's date.
    let issued_src = e.updated.as_deref().or(e.published.as_deref());
    if let Some(issued) = atom::build_issued(issued_src) {
        obj.insert("issued".into(), issued);
    }

    if let Some(doi) = doi {
        // Canonical CSL-JSON key is uppercase `DOI`; store the value verbatim.
        obj.insert("DOI".into(), CslValue::String(doi.to_string()));
    }

    obj.insert("arxivid".into(), CslValue::String(e.id.clone()));
    obj.insert(
        "arxiv_version_number".into(),
        match e.version {
            Some(n) => CslValue::from(n),
            None => CslValue::Null,
        },
    );

    CslValue::Object(obj)
}
