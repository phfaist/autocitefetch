//! Shared code of the arXiv-compatible Atom query APIs: arXiv's own
//! ([`arxiv`](super::arxiv)) and Hexagon's ([`hexagon`](super::hexagon)).
//!
//! Hexagon serves an Atom 1.0 feed of the same shape as arXiv's, from an
//! endpoint with the same query syntax (`…/api/query?id_list=…&max_results=…`),
//! so the two sources share everything up to the point where an entry becomes a
//! CSL item: the request, the feed reader, version handling, the person-name
//! split, the date parser, and the read-side DOI logic. What differs is
//! configuration ([`AtomApi`]: the endpoint, the host of the entry ids, the
//! service's name in messages) and each source's CSL mapping, which stays in its
//! own module.
//!
//! # The feed reader
//!
//! [`parse_feed`] is a minimal Atom reader built on the `no_std` [`xmlparser`]
//! pull tokenizer.
//!
//! * **Namespace-agnostic.** It matches on *local* element names, which is
//!   sufficient for both feeds: the namespaced elements it reads are
//!   `<arxiv:doi>` (local name `doi`) and Hexagon's
//!   `<mathlake:contributorType>` (local name `contributorType`), and neither
//!   local name is used by any other element of these feeds. Only text inside an
//!   `<entry>` is captured, so the feed-level `<id>`, `<title>`, `<updated>`,
//!   and `<author>` (Hexagon names itself as the feed's author) are ignored.
//! * **Entries are validated by their `<id>`.** An entry is kept only when its
//!   `<id>` is an `http(s)://<host>/abs/<id>[vN]` URL for the configured host
//!   ([`AtomApi::abs_host`]); anything else (an arXiv *error entry*, whose
//!   `<id>` is `http://arxiv.org/api/errors#…`) is dropped. The host and scheme
//!   are matched case-insensitively; the id is sliced out of the original text,
//!   so its case is preserved (arXiv's old-style ids carry a case-significant
//!   subject class, `math.AG/0601001`).
//! * **Entity references are decoded.** `xmlparser` is a pure tokenizer: it
//!   hands back the raw source span, so `&amp;`/`&lt;`/`&#38;` would otherwise
//!   survive verbatim into titles and author names (titles routinely contain
//!   `&` and LaTeX `<`, and in a name an undecoded `&amp;` even shifts the
//!   family/given split). Text nodes are therefore decoded — the five predefined
//!   named references plus numeric/hex character references — *before*
//!   whitespace collapsing, so `&#160;` behaves like the space it is. Anything
//!   unrecognized (`&foo;`, `&#;`, a bare `&`) is preserved verbatim rather than
//!   dropped. This is *not* shared with the JS/Python references, which leave
//!   the decoding to feedparser.
//! * **CDATA sections are left raw**, which is what "character data" means:
//!   they arrive as a distinct `Token::Cdata` and are appended unchanged. The
//!   distinction between `Token::Text` (escaped source: decode it) and
//!   `Token::Cdata` (literal: append it) is the one the whole escaping story
//!   hinges on; getting it backwards would either leave `&amp;` in every title
//!   or mangle a CDATA section, so the two arms in [`parse_feed`] must stay
//!   distinct.
//! * **Authors may be organizations.** Hexagon marks each `<author>` with
//!   `<mathlake:contributorType>person|organization</mathlake:contributorType>`.
//!   An author is an organization if and only if it says `organization`; arXiv
//!   emits no such element, so every arXiv author is a person, exactly as
//!   before the reader was shared. A person's name is split naively
//!   ([`build_authors`]); an organization's name is a CSL `literal`, since
//!   splitting `Nous Research` into a given and a family name is wrong.
//! * A blank `<arxiv:doi>` (empty, self-closing, or whitespace only) is *no*
//!   DOI, not the empty DOI.
//!
//! # Versions
//!
//! Both services version their records with a trailing `vN`. [`split_version`]
//! splits it off (case-insensitively), and [`select_best`] picks, among the
//! entries returned for one base id, the one a *versionless* request resolves
//! to: an entry that is itself versionless, else the highest version.
//!
//! # The read-side DOI logic
//!
//! [`interpret_doi`] is the body of both sources' [`Source::interpret`]: the
//! cached item carries the DOI the feed reported; on read, the effective DOI is
//! computed from the (optional) override map and that DOI, written back, and a
//! *versionless* key whose item then has a DOI is chained to the configured
//! prefix, carrying the source's id field (`arxivid`, `hexagonid`) in
//! `set_properties`. An explicitly-versioned key is never chained: a DOI would
//! drop the version distinction.
//!
//! [`Source::interpret`]: crate::source::Source::interpret

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use hashbrown::HashMap;
use xmlparser::{ElementEnd, Token, Tokenizer};

use crate::csl::CslValue;
use crate::error::Error;
use crate::fetch::{Fetcher, Request};
use crate::source::{Interpreted, Resolution};

/// One arXiv-compatible Atom query endpoint.
pub(crate) struct AtomApi {
    /// The query endpoint, without its query string
    /// (`https://export.arxiv.org/api/query`).
    pub base_url: &'static str,
    /// The host of the entries' `<id>` URLs, `http(s)://<host>/abs/<id>[vN]`.
    /// Lowercase.
    pub abs_host: &'static str,
    /// The service's name, as it appears at the start of error messages
    /// (`arXiv API returned status 400`).
    pub label: &'static str,
}

/// One `<author>` of an entry.
pub(crate) struct Author {
    /// The `<name>`, entity-decoded and whitespace-collapsed.
    pub name: String,
    /// Whether the author said `<contributorType>organization</contributorType>`.
    pub organization: bool,
}

/// A parsed, valid entry (invalid/error entries are dropped).
pub(crate) struct Entry {
    /// The *base* id: the id of the entry's `<id>` URL without its `vN` suffix,
    /// case preserved.
    pub id: String,
    pub version: Option<u32>,
    pub title: Option<String>,
    pub authors: Vec<Author>,
    /// The entry's `<published>` — the original (v1) submission date.
    pub published: Option<String>,
    /// The entry's `<updated>` — the date of *this* revision. Preferred for
    /// the CSL `issued` date (matching feedparser's `.date` / the JS
    /// reference); `published` is only a fallback when it is absent.
    pub updated: Option<String>,
    /// The `<arxiv:doi>`, trimmed; never blank.
    pub doi: Option<String>,
}

/// Query `api` for `ids` and parse the answer: the request step both sources
/// share.
///
/// Builds `<base_url>?id_list=<ids, each percent-encoded, comma-joined>&max_results=<n>`,
/// fetches it through `fetcher` (the retrying fetcher of the run), and parses
/// the feed. Every whole-request failure is an `Err` with the message every key
/// of the request then fails with: `<label> fetch failed: …`, `<label> API
/// returned status N`, `<label> response is not UTF-8`, or `<label> Atom XML
/// parse error: …`.
pub(crate) async fn query<S: AsRef<str>>(
    fetcher: &dyn Fetcher,
    api: &AtomApi,
    ids: &[S],
) -> Result<Vec<Entry>, String> {
    // Each id is percent-encoded (old-style arXiv ids contain `/`); ids are
    // joined with a literal comma. Keys arrive already trimmed by the source's
    // `Source::normalize_key`, so a stray space cannot reach the URL here.
    let mut url = String::from(api.base_url);
    url.push_str("?id_list=");
    for (i, id) in ids.iter().enumerate() {
        if i > 0 {
            url.push(',');
        }
        encode_query_into(&mut url, id.as_ref());
    }
    url.push_str("&max_results=");
    url.push_str(&ids.len().to_string());

    let resp = match fetcher.fetch(Request::get(url)).await {
        Ok(r) if r.is_success() => r,
        Ok(r) => {
            return Err(alloc::format!("{} API returned status {}", api.label, r.status));
        }
        Err(e) => return Err(alloc::format!("{} fetch failed: {e}", api.label)),
    };

    let text = resp
        .text()
        .map_err(|_| alloc::format!("{} response is not UTF-8", api.label))?;

    parse_feed(text, api)
}

/// Every key in the chunk failed identically (whole-request failure).
pub(crate) fn fail_all(keys: Vec<String>, msg: String) -> Vec<Resolution> {
    keys.into_iter()
        .map(|k| Resolution::failed(k, Error::Source(msg.clone())))
        .collect()
}

/// Split a trailing version suffix (`vN`) off an id, equivalent to the regex
/// tail `(v(?P<versionnum>\d+))?$`, case-insensitively (`1211.1037V2` is the
/// same request as `1211.1037v2`). Returns `(base, version)`. A version too
/// large for a `u32` is not split off.
pub(crate) fn split_version(s: &str) -> (&str, Option<u32>) {
    let bytes = s.as_bytes();
    let mut i = bytes.len();
    while i > 0 && bytes[i - 1].is_ascii_digit() {
        i -= 1;
    }
    // Need at least one digit, a preceding `v`/`V`, and a non-empty base before
    // it. `| 0x20` lowercases an ASCII letter; only `v` and `V` map to `v`.
    if i < bytes.len() && i >= 2 && bytes[i - 1] | 0x20 == b'v' {
        if let Ok(ver) = s[i..].parse::<u32>() {
            return (&s[..i - 1], Some(ver));
        }
    }
    (s, None)
}

/// Choose the best entry for `base` among all returned entries: an entry that is
/// itself versionless (`version == None`) wins outright; otherwise the entry
/// with the highest version number. Mirrors the JS/Python `source_finalize_run`
/// reduction (which is more careful than a first-match `.find(...)`).
pub(crate) fn select_best<'e>(entries: &'e [Entry], base: &str) -> Option<&'e Entry> {
    let mut best: Option<&Entry> = None;
    for e in entries.iter().filter(|e| e.id == base) {
        best = Some(match best {
            None => e,
            // A versionless best is the answer to a versionless query — keep it.
            Some(b) if b.version.is_none() => b,
            // This entry is versionless — prefer it.
            Some(_) if e.version.is_none() => e,
            // Both versioned: take the higher (ties take the later-seen).
            Some(b) if e.version >= b.version => e,
            Some(b) => b,
        });
    }
    best
}

/// The CSL `author` array of an entry: an organization is `{"literal": name}`;
/// a person is split naively (see [`build_person`]).
pub(crate) fn build_authors(authors: &[Author]) -> CslValue {
    let mut out = Vec::with_capacity(authors.len());
    for a in authors {
        if a.organization {
            let mut obj = serde_json::Map::new();
            obj.insert("literal".into(), CslValue::String(a.name.clone()));
            out.push(CslValue::Object(obj));
        } else {
            out.push(build_person(&a.name));
        }
    }
    CslValue::Array(out)
}

/// Naive person-name split: the last whitespace token is `family`, the rest (if
/// any) is `given`. A single token yields `family` only.
fn build_person(name: &str) -> CslValue {
    let toks: Vec<&str> = name.split_whitespace().collect();
    let mut obj = serde_json::Map::new();
    if let Some((family, rest)) = toks.split_last() {
        obj.insert("family".into(), CslValue::String((*family).to_string()));
        if !rest.is_empty() {
            obj.insert("given".into(), CslValue::String(rest.join(" ")));
        }
    }
    CslValue::Object(obj)
}

/// Build a CSL `issued` object from a date string (`YYYY-MM-DD…`, from
/// `<updated>` or `<published>`, or Hexagon's `YYYY-MM-DD hh:mm:ss`). Only the
/// part before a `T`, `t`, or space is read. Month and day are included only if
/// present; `None` (no date, or an unparseable year) yields no `issued` field.
pub(crate) fn build_issued(date_str: Option<&str>) -> Option<CslValue> {
    let p = date_str?;
    // Keep only the date portion (before any time separator).
    let date = p.find(['T', 't', ' ']).map_or(p, |i| &p[..i]);
    let mut it = date.split('-');

    let year: i64 = it.next()?.trim().parse().ok()?;
    let mut parts = Vec::with_capacity(3);
    parts.push(CslValue::from(year));
    if let Some(month) = it.next().and_then(|s| s.trim().parse::<i64>().ok()) {
        parts.push(CslValue::from(month));
        if let Some(day) = it.next().and_then(|s| s.trim().parse::<i64>().ok()) {
            parts.push(CslValue::from(day));
        }
    }

    let outer = CslValue::Array(alloc::vec![CslValue::Array(parts)]);

    let mut obj = serde_json::Map::new();
    obj.insert("date-parts".into(), outer);
    Some(CslValue::Object(obj))
}

/// Percent-encode a value for use as a URL query component (or as one path
/// segment). Keeps the unreserved set (`A-Za-z0-9-._~`) and encodes everything
/// else — including `/`, which arXiv old-style ids use (e.g.
/// `quant-ph/0406196`).
pub(crate) fn encode_query_into(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
}

/// Trim and collapse internal runs of whitespace/newlines to single spaces.
pub(crate) fn collapse_ws(s: &str) -> String {
    let mut out = String::new();
    let mut pending_space = false;
    for c in s.chars() {
        if c.is_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
        } else {
            if pending_space {
                out.push(' ');
                pending_space = false;
            }
            out.push(c);
        }
    }
    out
}

/// The read step shared by both sources' `Source::interpret`; see the
/// [module docs](self) ("The read-side DOI logic").
///
/// * `overrides`: base id → DOI override (`Some(doi)` injects/replaces, `None`
///   suppresses), or `None` for a source that has no overrides.
/// * `chain_prefix`: the prefix a versionless key with a DOI chains to, or
///   `None` to never chain.
/// * `id_field`: the CSL extension field that carries the base id into the
///   chain's `set_properties` (`arxivid`, `hexagonid`).
pub(crate) fn interpret_doi(
    key: &str,
    mut item: CslValue,
    overrides: Option<&HashMap<String, Option<String>>>,
    chain_prefix: Option<&str>,
    id_field: &str,
) -> Interpreted {
    let (base, version) = split_version(key);
    let doi = effective_doi(
        overrides,
        base,
        item.get("DOI").and_then(CslValue::as_str),
    )
    .map(str::to_string);
    if let Some(obj) = item.as_object_mut() {
        match &doi {
            Some(doi) => {
                obj.insert("DOI".into(), CslValue::String(doi.clone()));
            }
            None => {
                obj.remove("DOI");
            }
        }
    }
    // Chain only a versionless key: an explicit `vN` must stay concrete,
    // since a DOI would drop the version distinction.
    if let (None, Some(prefix), Some(doi)) = (version, chain_prefix, doi) {
        let mut sp = serde_json::Map::new();
        sp.insert(id_field.into(), CslValue::String(base.to_string()));
        return Interpreted::Chained {
            // The host's name for the DOI source, not an assumption — see
            // `ArxivSource::chain_dois_to`.
            prefix: prefix.to_string(),
            // Emitted verbatim: the manager runs the *target* source's
            // `Source::normalize_key` over this key, and whatever source
            // sits at `prefix` keeps the default (trim + lowercase) policy —
            // so two entries whose DOIs differ only in case still dedup to one
            // `doi:` cache id without this source doing anything. (The CSL
            // `DOI` *field* stays verbatim.)
            key: doi,
            set_properties: CslValue::Object(sp),
        };
    }
    Interpreted::Concrete(item)
}

/// The effective DOI for a base id: `Some(doi)` in the override map injects
/// it, `None` in the map suppresses it, and an absent key (or no map) falls back
/// to the feed's DOI.
///
/// This is the single choke point where a **blank DOI is normalized away**. All
/// three inputs can carry one — a blank `DOI` in a cached item, an override of
/// `Some(String::new())`, or `{"<id>": ""}` in an arXiv override file —
/// and a `Some("")` here would chain to the empty key, i.e. fetch
/// `https://doi.org/`, fail, and report a failure under an empty `doi` key while
/// discarding perfectly good metadata. Blank in ⇒ `None` out, so a blank
/// *override* reads like the suppressing `null` rather than like "no override".
fn effective_doi<'a>(
    overrides: Option<&'a HashMap<String, Option<String>>>,
    base: &str,
    feed_doi: Option<&'a str>,
) -> Option<&'a str> {
    let doi = match overrides.and_then(|m| m.get(base)) {
        Some(Some(doi)) => Some(doi.as_str()),
        Some(None) => None,
        None => feed_doi,
    };
    doi.map(str::trim).filter(|d| !d.is_empty())
}

// --- the feed reader ------------------------------------------------------

/// Fields accumulated while an `<entry>` is open (id not yet validated).
#[derive(Default)]
struct Raw {
    id: Option<String>,
    title: Option<String>,
    published: Option<String>,
    updated: Option<String>,
    doi: Option<String>,
    authors: Vec<Author>,
}

/// Which text-bearing leaf element we are currently capturing.
enum Cap {
    Id,
    Title,
    Published,
    Updated,
    Doi,
    AuthorName,
    ContributorType,
}

struct Parser<'h> {
    /// [`AtomApi::abs_host`]: entries whose `<id>` is not on it are dropped.
    host: &'h str,
    entries: Vec<Entry>,
    raw: Option<Raw>,
    in_author: bool,
    /// `raw.authors.len()` when the current `<author>` opened: the authors
    /// pushed since (normally exactly one) belong to it.
    author_start: usize,
    /// Whether the current `<author>` said it is an organization.
    author_org: bool,
    capture: Option<Cap>,
    buf: String,
}

impl Parser<'_> {
    fn begin(&mut self, c: Cap) {
        self.capture = Some(c);
        self.buf.clear();
    }

    fn on_open(&mut self, local: &str) {
        if local == "entry" {
            self.raw = Some(Raw::default());
            self.in_author = false;
            self.capture = None;
            return;
        }
        // Only capture fields while inside an <entry>. This gate is also
        // what keeps the *feed-level* `<updated>`/`<id>`/`<title>`/`<author>`
        // out: they sit outside any `<entry>`, so `raw` is `None` when they
        // open.
        let Some(raw) = &self.raw else {
            return;
        };
        match local {
            "author" => {
                self.in_author = true;
                self.author_start = raw.authors.len();
                self.author_org = false;
            }
            "id" => self.begin(Cap::Id),
            "title" => self.begin(Cap::Title),
            "published" => self.begin(Cap::Published),
            "updated" => self.begin(Cap::Updated),
            "doi" => self.begin(Cap::Doi),
            "name" if self.in_author => self.begin(Cap::AuthorName),
            "contributorType" if self.in_author => self.begin(Cap::ContributorType),
            _ => {}
        }
    }

    fn on_close(&mut self, local: &str) {
        let cap_matches = match &self.capture {
            Some(Cap::Id) => local == "id",
            Some(Cap::Title) => local == "title",
            Some(Cap::Published) => local == "published",
            Some(Cap::Updated) => local == "updated",
            Some(Cap::Doi) => local == "doi",
            Some(Cap::AuthorName) => local == "name",
            Some(Cap::ContributorType) => local == "contributorType",
            None => false,
        };
        if cap_matches {
            // Invariant, not input handling: `cap_matches` is true only in
            // the `Some(_)` arms above, so `capture` is guaranteed present
            // here regardless of what the feed contains.
            let cap = self.capture.take().unwrap();
            let text = core::mem::take(&mut self.buf);
            if let Some(raw) = &mut self.raw {
                match cap {
                    Cap::Id => raw.id = Some(text.trim().to_string()),
                    Cap::Title => raw.title = Some(collapse_ws(&text)),
                    Cap::Published => raw.published = Some(text.trim().to_string()),
                    Cap::Updated => raw.updated = Some(text.trim().to_string()),
                    // A blank `<arxiv:doi>` (empty, self-closing, or all
                    // whitespace) is *no* DOI, not the empty DOI.
                    Cap::Doi => {
                        let doi = text.trim();
                        if !doi.is_empty() {
                            raw.doi = Some(doi.to_string());
                        }
                    }
                    Cap::AuthorName => raw.authors.push(Author {
                        name: collapse_ws(&text),
                        organization: false,
                    }),
                    // Applied when the `<author>` closes, so it does not matter
                    // whether it comes before or after the `<name>`.
                    Cap::ContributorType => {
                        self.author_org = text.trim().eq_ignore_ascii_case("organization");
                    }
                }
            }
        }

        if local == "author" {
            if self.in_author && self.author_org {
                if let Some(raw) = &mut self.raw {
                    for a in raw.authors.iter_mut().skip(self.author_start) {
                        a.organization = true;
                    }
                }
            }
            self.in_author = false;
            self.author_org = false;
        }
        if local == "entry" {
            if let Some(raw) = self.raw.take() {
                if let Some(entry) = into_entry(raw, self.host) {
                    self.entries.push(entry);
                }
            }
        }
    }

    /// Append literal character data (a CDATA section) verbatim.
    fn on_text(&mut self, text: &str) {
        if self.capture.is_some() {
            self.buf.push_str(text);
        }
    }

    /// Append an escaped text run, decoding its entity/character references.
    ///
    /// Safe to call repeatedly for one element: `xmlparser` emits a `Text`
    /// token spanning everything up to the next `<`, and a reference cannot
    /// contain a `<`, so a reference is never split across two `Text`
    /// tokens and no cross-call buffering is needed.
    fn on_text_unescaped(&mut self, text: &str) {
        if self.capture.is_none() {
            return;
        }
        // The overwhelmingly common case: nothing to decode, no scanning.
        if !text.contains('&') {
            self.buf.push_str(text);
            return;
        }
        push_decoded(&mut self.buf, text);
    }
}

/// Decode XML entity and character references in `s`, appending to `out`.
///
/// Handles the five predefined named references (`amp lt gt quot apos`) and
/// numeric character references (`&#NNN;`, `&#xHH;`). Anything else — an
/// unknown name, a malformed or out-of-range number, an unterminated `&amp`,
/// a bare `&` — is copied through **verbatim**. This is a bibliography
/// reader, not a validator: a literal `&foo;` left in a title is a far
/// better outcome than silently dropping text (or panicking).
fn push_decoded(out: &mut String, s: &str) {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // Copy the run up to the next `&`. Both `&` and `;` are ASCII and
        // no UTF-8 continuation byte can equal them, so every index taken
        // here lands on a char boundary.
        let start = i;
        while i < bytes.len() && bytes[i] != b'&' {
            i += 1;
        }
        if i > start {
            out.push_str(&s[start..i]);
        }
        if i == bytes.len() {
            break;
        }
        // At a `&`: decode `&<body>;` if we recognize it, else emit the `&`
        // alone and resume scanning just after it (so `&amp&amp;` yields
        // `&amp&`, not a swallowed tail).
        let rest = &s[i + 1..];
        match rest
            .find(';')
            .and_then(|end| decode_reference(&rest[..end]).map(|c| (c, end)))
        {
            Some((c, end)) => {
                out.push(c);
                i += end + 2; // `&` + body + `;`
            }
            None => {
                out.push('&');
                i += 1;
            }
        }
    }
}

/// Decode the *body* of a reference (what sits between `&` and `;`), or
/// `None` if it is not one we recognize.
fn decode_reference(body: &str) -> Option<char> {
    match body {
        "amp" => return Some('&'),
        "lt" => return Some('<'),
        "gt" => return Some('>'),
        "quot" => return Some('"'),
        "apos" => return Some('\''),
        _ => {}
    }
    let num = body.strip_prefix('#')?;
    let code = match num.strip_prefix(['x', 'X']) {
        Some(hex) if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) => {
            // Overflow (a 20-digit number) simply fails to parse ⇒ verbatim.
            u32::from_str_radix(hex, 16).ok()?
        }
        Some(_) => return None,
        None if !num.is_empty() && num.bytes().all(|b| b.is_ascii_digit()) => {
            num.parse::<u32>().ok()?
        }
        None => return None,
    };
    char::from_u32(code)
}

/// Parse an Atom feed of `api` into its valid entries. Returns `Err` only on a
/// malformed XML document (`<label> Atom XML parse error: …`).
pub(crate) fn parse_feed(xml: &str, api: &AtomApi) -> Result<Vec<Entry>, String> {
    let mut p = Parser {
        host: api.abs_host,
        entries: Vec::new(),
        raw: None,
        in_author: false,
        author_start: 0,
        author_org: false,
        capture: None,
        buf: String::new(),
    };

    // The local name of the most recent ElementStart, awaiting its
    // ElementEnd (Open / Empty / Close).
    let mut pending: &str = "";

    for tok in Tokenizer::from(xml) {
        let tok = tok.map_err(|e| alloc::format!("{} Atom XML parse error: {e}", api.label))?;
        match tok {
            Token::ElementStart { local, .. } => {
                pending = local.as_str();
            }
            Token::ElementEnd { end, .. } => match end {
                ElementEnd::Open => p.on_open(pending),
                ElementEnd::Empty => {
                    // Opened and closed with no children: no text to capture.
                    p.on_open(pending);
                    p.on_close(pending);
                }
                ElementEnd::Close(_, local) => p.on_close(local.as_str()),
            },
            // Escaped source text vs. literal character data — see the
            // module docs; these two must not be merged.
            Token::Text { text } => p.on_text_unescaped(text.as_str()),
            Token::Cdata { text, .. } => p.on_text(text.as_str()),
            _ => {}
        }
    }

    Ok(p.entries)
}

/// Validate a raw entry's `<id>` and finalize it, or drop it (error entry).
fn into_entry(raw: Raw, host: &str) -> Option<Entry> {
    let id = raw.id?;
    let (base, version) = parse_abs_id(&id, host)?;
    Some(Entry {
        id: base,
        version,
        title: raw.title,
        authors: raw.authors,
        published: raw.published,
        updated: raw.updated,
        doi: raw.doi,
    })
}

/// Parse an entry `<id>` of the form `https?://<host>/abs/<id>[vN]`
/// (case-insensitive scheme and host), returning `(id, version)` with the id
/// sliced out of the original text. `None` if it is not such a URL.
fn parse_abs_id(id: &str, host: &str) -> Option<(String, Option<u32>)> {
    // The URLs are ASCII, so lowercasing preserves byte offsets; and should a
    // non-ASCII character occur, `to_ascii_lowercase` leaves it unchanged, so
    // the offsets still agree.
    let lower = id.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("http://")
        .or_else(|| lower.strip_prefix("https://"))?;
    let after = rest.strip_prefix(host)?.strip_prefix("/abs/")?;
    let start = id.len() - after.len();
    let idpart = &id[start..];
    if idpart.is_empty() {
        return None;
    }
    let (base, version) = split_version(idpart);
    if base.is_empty() {
        return None;
    }
    Some((base.to_string(), version))
}
