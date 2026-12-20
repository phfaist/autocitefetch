//! `autocitefetch` — resolve a list of `prefix:key` citations to CSL-JSON.
//!
//! ```text
//! printf 'arxiv:1211.1037\ndoi:10.1103/PhysRev.47.777\n' | autocitefetch
//! ```
//!
//! A thin front end over [`CitationManager`] wired to the blocking
//! [`autocitefetch_std`] backends. Everything interesting — routing, chunking,
//! rate limiting, retry, chaining, the cache — lives in the libraries; this
//! crate only turns command-line flags into registered sources (the six
//! built-ins, one per [`SourceKind`]: `arxiv`, `doi`, `hexagon`, `github`,
//! `bib`, and `manual`) and a citation list into a JSON array.
//!
//! A few things are worth knowing about when reading this file.
//!
//! **No async runtime.** The async `std` backends (the fetcher and the timer)
//! are *blocking-in-a-future*: each does its work on the first poll and returns
//! `Poll::Ready`. So `retrieve` is
//! driven by a `Waker::noop()` poll loop ([`block_on`]) and the binary pulls in
//! no executor — the same convention the library tests and the `resolve`
//! example follow. The cache and `get` are synchronous and need no driver.
//!
//! **Two-phase retrieval.** [`CitationManager::retrieve`] populates the cache
//! and returns only a failure report; [`CitationManager::get`] reads items back
//! (following arXiv → DOI and Hexagon → DOI chains). A citation can therefore
//! fail in two places, and both are reported.
//!
//! **What the cache keeps.** `.citations.jsonl` holds what each source
//! returned, minus `reference` and `abstract` unless `--keep-references` /
//! `--keep-abstract` ask for them. The other options — `--drop-field`,
//! `--arxiv-doi-overrides`, `--no-arxiv-chaining`, `--no-hexagon-chaining` —
//! apply when items are read back, so they never change the file and take
//! effect at once.
//!
//! **The cache is a directory of files, not one file.** While a run is in
//! progress the committable `.citations.jsonl` is joined by
//! `._.citations.<writer>.log` sidecars, their `.log.lock` companions,
//! `._.citations.lock` and `._.citations.jsonl.tmp` — every throwaway file
//! carrying the `._` prefix the store puts in front of the base name, so
//! `._.citations*` gitignores all of them and `.citations.jsonl` (the one file
//! worth committing) needs no un-ignoring. Each is unlinked by whoever created
//! it, so a finished run leaves only `.citations.jsonl` in the user's working
//! directory; the ignore rule covers the in-flight files and anything a crash
//! strands.
//!
//! **The GitHub token comes from the environment.** `GITHUB_TOKEN`, when set,
//! is handed to [`GithubSource::with_token`]. It is read from the environment
//! rather than from a flag because a command line is visible to the other
//! users of the machine. The source sends it to api.github.com and
//! raw.githubusercontent.com only. When a `github:` citation fails on the
//! GitHub API's rate limit and no token is set, the tool adds a line that
//! points to `GITHUB_TOKEN`: the core's message names
//! [`GithubSource::with_token`], which a user of the tool cannot call.

mod batching;
mod cli;
mod formats;
mod input;
mod progress;

use std::future::Future;
use std::io::Write;
use std::process::ExitCode;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use autocitefetch::report::{Reporter, ThrottledReporter};
use autocitefetch::source::{
    ArxivSource, BibliographyFileSource, DoiSource, GithubSource, HexagonSource, ManualSource,
};
use autocitefetch::{CitationManager, CiteFailure, CslValue, StoragePolicy};
use autocitefetch_std::{BlockingTimer, SingleFileCacheStore, SystemClock, UreqFetcher};
use clap::Parser;

use crate::cli::{Cli, Format, SourceKind};
use crate::progress::StderrReporter;

/// Program name used to prefix everything written to stderr.
pub const PROG: &str = "autocitefetch";

/// At `-v`, the shortest gap between two progress counters for one source.
///
/// `doi:` is paced at one request per 1100 ms, so an unthrottled counter would
/// put a line between every pair of requests. `-vv` drops the throttle: if you
/// asked for every request you want every counter too.
const PROGRESS_GAP: Duration = Duration::from_millis(1000);

/// The environment variable holding the GitHub token of the `github` source.
const GITHUB_TOKEN_VAR: &str = "GITHUB_TOKEN";

/// Every citation resolved.
const EXIT_OK: u8 = 0;
/// Some citation did not resolve; the ones that did are still written out.
const EXIT_INCOMPLETE: u8 = 1;
/// Nothing useful could be done: bad arguments, unreadable input, dead cache.
const EXIT_FATAL: u8 = 2;

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(&cli) {
        Ok(0) => ExitCode::from(EXIT_OK),
        Ok(unresolved) => {
            warn(&format!(
                "{unresolved} citation(s) could not be resolved (see above)"
            ));
            ExitCode::from(EXIT_INCOMPLETE)
        }
        Err(msg) => {
            eprintln!("{PROG}: error: {msg}");
            ExitCode::from(EXIT_FATAL)
        }
    }
}

/// Do the whole job; return how many requested citations failed to resolve.
///
/// `Err` is reserved for the things that make the run pointless rather than
/// incomplete — unreadable input, an unopenable cache, an unwritable output. A
/// citation that cannot be fetched is *not* one of those: the report is printed
/// and the remaining items are still emitted.
fn run(cli: &Cli) -> Result<usize, String> {
    let cites = input::collect(cli)?;
    let sources = cli.enabled_sources();
    warn_about_unusable_options(cli, &cites, &sources);

    if cites.is_empty() {
        // Still valid: emit an empty array so a downstream `jq` sees
        // well-formed CSL-JSON rather than nothing at all.
        write_output(cli, &[])?;
        return Ok(0);
    }

    // Read once, here: whether the `github` source has a token also decides
    // the rate-limit hint after the report.
    let github_token = if sources.contains(&SourceKind::Github) {
        github_token()
    } else {
        None
    };
    let github_has_token = github_token.is_some();
    let manager = build_manager(cli, &sources, github_token)?;

    if cli.verbose > 0 {
        note(&format!(
            "resolving {} citation(s) via {}",
            cites.len(),
            if sources.is_empty() {
                "no sources".to_string()
            } else {
                sources
                    .iter()
                    .map(|s| s.prefix())
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        ));
    }

    // Phase 1: fetch everything into the cache. Only a *store* failure is an
    // `Err`; per-citation failures come back in the report.
    let report = block_on(manager.retrieve(&cites)).map_err(|e| e.to_string())?;
    for failure in &report.failures {
        match &failure.origin {
            // A chained target that failed: name the citation the user actually
            // asked for, since `arxiv:…`'s DOI is not something they typed.
            Some((prefix, key)) if (prefix, key) != (&failure.prefix, &failure.key) => warn(
                &format!(
                    "{}:{}: {} (needed by {prefix}:{key})",
                    failure.prefix, failure.key, failure.message
                ),
            ),
            _ => warn(&format!(
                "{}:{}: {}",
                failure.prefix, failure.key, failure.message
            )),
        }
    }
    if github_rate_limited_without_token(&report.failures, github_has_token) {
        warn(&format!(
            "set the environment variable {GITHUB_TOKEN_VAR} to a GitHub token to raise \
             the GitHub API rate limit (see --help)"
        ));
    }

    // Phase 2: read the items back, following chains. `get` can fail
    // for a citation `retrieve` reported nothing about (a chain whose target
    // was dropped as authoritatively gone), so report those too.
    let mut items: Vec<CslValue> = Vec::with_capacity(cites.len());
    let mut emitted: Vec<String> = Vec::new();
    let mut unresolved = 0usize;
    for (prefix, key) in &cites {
        match manager.get(prefix, key) {
            Ok(item) => {
                // `get` rewrites `id` to the *normalized* `prefix:key`, so two
                // spellings of one citation (`doi:10.1103/PhysRevA…` and
                // `doi:10.1103/physreva…`) collapse here rather than emitting
                // the same item twice.
                let id = item.get("id").and_then(|v| v.as_str()).unwrap_or_default();
                if id.is_empty() || !emitted.iter().any(|e| e == id) {
                    emitted.push(id.to_string());
                    items.push(item);
                }
            }
            Err(e) => {
                unresolved += 1;
                // Anything fetchable already produced a report line above; this
                // catches only what phase 2 adds, so don't second-guess whether
                // it is a duplicate — an unexplained missing item is worse.
                if !report
                    .failures
                    .iter()
                    .any(|f| &f.prefix == prefix && &f.key == key)
                {
                    warn(&format!("{prefix}:{key}: {e}"));
                }
            }
        }
    }

    if cli.verbose > 0 {
        note(&format!(
            "wrote {} item(s), {unresolved} unresolved",
            items.len()
        ));
    }
    write_output(cli, &items)?;
    Ok(unresolved)
}

/// Assemble the manager: `std` backends plus one registered source per enabled
/// [`SourceKind`]. `github_token` authenticates the `github` source.
fn build_manager(
    cli: &Cli,
    sources: &[SourceKind],
    github_token: Option<String>,
) -> Result<CitationManager<UreqFetcher, SingleFileCacheStore, SystemClock, BlockingTimer>, String> {
    // `.citations` rather than the library default `citations`: the cache lands
    // in the user's working directory, so every file it creates should be
    // hidden and cover-able by one `.citations*` ignore rule.
    let store = SingleFileCacheStore::with_base(&cli.cache_dir, &cli.cache_name)
        .map_err(|e| format!("cache in {}: {e}", cli.cache_dir.display()))?
        // `--keep-references` / `--keep-abstract`: what the cache keeps.
        .with_policy(StoragePolicy {
            keep_reference: cli.keep_references,
            keep_abstract: cli.keep_abstract,
            ..StoragePolicy::default()
        });

    let fetcher = match &cli.user_agent {
        Some(ua) => UreqFetcher::with_user_agent(ua.clone()),
        None => UreqFetcher::new(),
    };

    // A prefix is a *binding* the manager holds, not something a source
    // declares, so this is where the CLI's fixed `arxiv:`/`doi:`/`hexagon:`/
    // `github:`/`bib:`/`manual:` vocabulary is decided — `SourceKind::prefix`
    // is the whole of it.
    let mut manager = CitationManager::new(fetcher, store, SystemClock, BlockingTimer)
        // `--drop-field`: removed from the output only; the cache is untouched.
        .with_dropped_csl_fields(cli.drop_field.iter().cloned())
        // Progress is a host capability like the other four, just optional: at
        // `-v` off it is a `NopReporter` and costs an empty vtable call.
        .with_reporter(reporter(cli.verbose));
    for kind in sources {
        let prefix = kind.prefix();
        manager = match kind {
            SourceKind::Arxiv => manager.register(prefix, build_arxiv(cli)?),
            SourceKind::Doi => manager.register(prefix, DoiSource::new()),
            SourceKind::Hexagon => manager.register(prefix, build_hexagon(cli)),
            SourceKind::Github => manager.register(prefix, build_github(github_token.clone())),
            SourceKind::Bib => manager.register(
                prefix,
                BibliographyFileSource::new(cli.bib.iter().cloned())
                    .with_parser(formats::parser_for(cli.bib_format)),
            ),
            SourceKind::Manual => {
                manager.register(prefix, ManualSource::new(cli.manual_format()))
            }
        }
        .map_err(|e| format!("registering the `{prefix}` source: {e}"))?;
    }
    // `--refresh-batching`, on top of each source's own default (which is why
    // it comes after registration). A disabled source's spec was warned about.
    for spec in &cli.refresh_batching {
        let prefix = spec.source.prefix();
        if let Some(base) = manager.refresh_batching(prefix) {
            let batching = spec.apply(base).map_err(|e| format!("--refresh-batching: {e}"))?;
            manager = manager.with_refresh_batching(prefix, batching);
        }
    }
    Ok(manager)
}

/// The progress sink for a given `--verbose` count.
///
/// At `-v` the stderr renderer is wrapped in a
/// [`ThrottledReporter`], which caps *sample* events
/// ([`SourceProgress`](autocitefetch::report::Event::SourceProgress)) at one per
/// [`PROGRESS_GAP`] per source and passes every milestone straight through.
/// Dropping samples is safe because each `*Finished` event carries final counts,
/// so a throttled run still ends on a complete reading. `-vv` asked for detail,
/// so it gets the renderer unthrottled.
fn reporter(verbose: u8) -> Rc<dyn Reporter> {
    match verbose {
        0 | 1 => Rc::new(ThrottledReporter::new(
            StderrReporter::new(verbose),
            SystemClock,
            PROGRESS_GAP,
        )),
        n => Rc::new(StderrReporter::new(n)),
    }
}

/// The `arxiv` source, with `--no-arxiv-chaining` and `--arxiv-doi-overrides`
/// applied. The override file is parsed *here* and passed as data, which is
/// what lets it be YAML — see [`formats`].
///
/// DOI chaining targets `SourceKind::Doi`'s prefix explicitly: the source has
/// no way to guess what the host called its DOI source, so the two ends of the
/// chain are named in one place.
fn build_arxiv(cli: &Cli) -> Result<ArxivSource, String> {
    let doi_prefix = (!cli.no_arxiv_chaining).then(|| SourceKind::Doi.prefix());
    let mut source = ArxivSource::new().chain_dois_to(doi_prefix);
    if let Some(path) = &cli.arxiv_doi_overrides {
        source = source.with_override_dois(formats::load_doi_overrides(path)?);
    }
    Ok(source)
}

/// The `hexagon` source, with `--no-hexagon-chaining` applied. As for
/// [`build_arxiv`], a record with a DOI chains to `SourceKind::Doi`'s prefix,
/// named here explicitly.
fn build_hexagon(cli: &Cli) -> HexagonSource {
    let doi_prefix = (!cli.no_hexagon_chaining).then(|| SourceKind::Doi.prefix());
    HexagonSource::new().chain_dois_to(doi_prefix)
}

/// The `github` source, authenticated with `token` when there is one.
///
/// A `CITATION.cff` is YAML, and the `no_std` core has no YAML decoder, so the
/// source takes the YAML parser of [`formats`] — the same one `--bib-format
/// yaml` uses.
fn build_github(token: Option<String>) -> GithubSource {
    let source = GithubSource::new(formats::parser_for(Format::Yaml));
    match token {
        Some(token) => source.with_token(token),
        None => source,
    }
}

/// The token in `GITHUB_TOKEN` (see [`github_token_from`]), with a warning
/// when the variable holds a value that cannot be a token.
fn github_token() -> Option<String> {
    github_token_from(std::env::var_os(GITHUB_TOKEN_VAR)).unwrap_or_else(|()| {
        warn(&format!(
            "{GITHUB_TOKEN_VAR} holds characters a GitHub token cannot have; \
             the `github` source runs without a token"
        ));
        None
    })
}

/// The token a `GITHUB_TOKEN` value holds, trimmed: `Ok(None)` when the
/// variable is unset or blank, and `Err(())` when the value has a character no
/// GitHub token has (anything but visible ASCII once trimmed, or a value that
/// is not Unicode).
///
/// [`GithubSource::with_token`] ignores such a value too, for the same reason:
/// an HTTP client may reject the header value with an error that quotes it,
/// and the token must not end up in a message. Checking here as well lets the
/// tool say why it runs without a token.
fn github_token_from(value: Option<std::ffi::OsString>) -> Result<Option<String>, ()> {
    let Some(value) = value else {
        return Ok(None);
    };
    match value.to_str().map(str::trim) {
        Some("") => Ok(None),
        Some(token) if token.bytes().all(|b| b.is_ascii_graphic()) => Ok(Some(token.to_string())),
        _ => Err(()),
    }
}

/// Whether some `github:` citation failed on the GitHub API's rate limit while
/// the source had no token. The core's message for it names
/// [`GithubSource::with_token`], which a user of this tool cannot call, so
/// [`run`] then points to `GITHUB_TOKEN` instead.
fn github_rate_limited_without_token(failures: &[CiteFailure], has_token: bool) -> bool {
    !has_token
        && failures.iter().any(|f| {
            f.prefix == SourceKind::Github.prefix() && f.message.contains("rate limit")
        })
}

/// Point out options that will quietly do nothing, and citations that cannot
/// possibly resolve, *before* spending a rate-limited fetch round on them.
fn warn_about_unusable_options(cli: &Cli, cites: &[(String, String)], sources: &[SourceKind]) {
    let enabled = |k: SourceKind| sources.contains(&k);
    let requested = input::prefixes(cites);

    if !cli.bib.is_empty() && !enabled(SourceKind::Bib) {
        warn("the `bib` source is disabled; --bib file(s) will be ignored");
    }
    if cli.bib.is_empty() && enabled(SourceKind::Bib) && requested.contains(&"bib") {
        warn("`bib:` citations were requested but no --bib file was given");
    }
    if !enabled(SourceKind::Arxiv)
        && (cli.arxiv_doi_overrides.is_some() || cli.no_arxiv_chaining)
    {
        warn("the `arxiv` source is disabled; its options will be ignored");
    }
    if !enabled(SourceKind::Hexagon) && cli.no_hexagon_chaining {
        warn("the `hexagon` source is disabled; --no-hexagon-chaining will be ignored");
    }
    for spec in &cli.refresh_batching {
        if !enabled(spec.source) {
            warn(&format!(
                "the `{}` source is disabled; its --refresh-batching will be ignored",
                spec.source.prefix()
            ));
        }
    }
    if !enabled(SourceKind::Manual) && cli.manual_format.is_some() {
        warn("the `manual` source is disabled; --manual-format will be ignored");
    }
    if cli.drop_field.iter().any(|f| f == "id") {
        // Harmless — the manager stamps the id on *after* dropping — but say so
        // rather than let it look like it worked: nothing can be emitted
        // without an `id`.
        warn("--drop-field id is ignored: every entry is keyed on its `id`");
    }
    for prefix in requested {
        if !sources.iter().any(|s| s.prefix() == prefix) {
            warn(&format!(
                "no enabled source for prefix `{prefix}`; those citations will fail"
            ));
        }
    }
}

/// Serialize `items` as a CSL-JSON array to `--output`, or to stdout.
fn write_output(cli: &Cli, items: &[CslValue]) -> Result<(), String> {
    let mut json = if cli.compact {
        serde_json::to_string(items)
    } else {
        serde_json::to_string_pretty(items)
    }
    .map_err(|e| format!("serializing output: {e}"))?;
    json.push('\n');

    match &cli.output {
        Some(path) => {
            std::fs::write(path, json).map_err(|e| format!("{}: {e}", path.display()))
        }
        None => std::io::stdout()
            .write_all(json.as_bytes())
            .map_err(|e| format!("<stdout>: {e}")),
    }
}

/// A diagnostic that does not stop the run.
///
/// stderr, always: stdout carries the CSL-JSON and nothing else, so the tool
/// stays pipeable even when half the citations failed.
fn warn(msg: &str) {
    eprintln!("{PROG}: {msg}");
}

/// Progress chatter, emitted only under `--verbose`. Same channel as [`warn`]
/// — the distinction is which call sites are conditional, not where it goes.
fn note(msg: &str) {
    warn(msg);
}

/// Drive a future to completion on this thread, with no async runtime.
///
/// Every backend used here resolves on the first poll (`UreqFetcher` blocks the
/// thread, `BlockingTimer` sleeps it, the cache is synchronous), so a no-op
/// waker suffices. The poll budget is the safety net: with `Waker::noop()`
/// nothing can wake this loop, so a future that genuinely pends would spin
/// forever — fail loudly instead of hanging.
fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..1_000_000 {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        std::thread::yield_now();
    }
    panic!("future did not complete (a backend unexpectedly pended — this driver only works with blocking backends)");
}

#[cfg(test)]
mod tests {
    //! The `github` source as this binary wires it: a real YAML `CITATION.cff`
    //! decoded by [`formats`], end to end through a manager, with a mock
    //! fetcher (the core's own tests can only write their fixtures in JSON: it
    //! has no YAML decoder); the reading of `GITHUB_TOKEN`; and the hint that
    //! points to it when the GitHub API's rate limit is hit.

    use std::cell::RefCell;
    use std::collections::HashMap;

    use autocitefetch::cachette::MemoryStore;
    use autocitefetch::{
        BoxFuture, Clock, FetchError, Fetcher, Request, Response, StoreCache, Timer, Timestamp,
    };
    use serde_json::json;

    use super::*;

    /// One request as the fetcher saw it: its URL and its headers.
    type Call = (String, HashMap<String, String>);

    /// A route: the status, the response headers, and the body.
    type Route = (u16, Vec<(String, String)>, Vec<u8>);

    /// A URL → [`Route`] table that records each request. An unrouted URL is a
    /// fetch error, so an unexpected request fails the test instead of looking
    /// like a 404.
    struct MockFetcher {
        routes: HashMap<String, Route>,
        calls: Rc<RefCell<Vec<Call>>>,
    }

    impl Fetcher for MockFetcher {
        fn fetch(&self, req: Request) -> BoxFuture<'_, Result<Response, FetchError>> {
            let headers = req.headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            self.calls.borrow_mut().push((req.url.clone(), headers));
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

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> Timestamp {
            Timestamp::from_millis(1_000_000_000_000)
        }
    }

    struct InstantTimer;
    impl Timer for InstantTimer {
        fn sleep(&self, _dur: Duration) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    /// A software `CITATION.cff` written the way people write them: block
    /// mappings, a list of authors (one with a name particle, one an entity),
    /// an unquoted date, and a folded (`>-`) abstract.
    const CITATION_CFF: &str = "\
cff-version: 1.2.0
message: If you use this software, please cite it as below.
type: software
title: Example Toolkit
authors:
  - family-names: Doe
    given-names: Jane
    orcid: https://orcid.org/0000-0000-0000-0000
  - family-names: Beethoven
    given-names: Ludwig
    name-particle: van
  - name: The Example Consortium
    website: https://example.org
version: 2.1.0
doi: 10.5281/zenodo.1234567
date-released: 2021-08-09
license: MIT
keywords:
  - citations
  - CSL-JSON
abstract: >-
  A toolkit that does
  several things,
  in one place.
";

    const RAW_URL: &str =
        "https://raw.githubusercontent.com/example-org/example-toolkit/HEAD/CITATION.cff";

    /// Resolve `github:<key>` with the source [`build_github`] makes for
    /// `token`, against a fetcher that serves [`CITATION_CFF`] at [`RAW_URL`].
    /// Answers the item `get` reads back and the requests made.
    fn resolve(key: &str, token: Option<&str>) -> (CslValue, Vec<Call>) {
        let calls = Rc::new(RefCell::new(Vec::new()));
        let route = (200, Vec::new(), CITATION_CFF.as_bytes().to_vec());
        let fetcher = MockFetcher {
            routes: HashMap::from([(RAW_URL.to_string(), route)]),
            calls: calls.clone(),
        };
        // Keep the abstract, to see the folded scalar arrive.
        let store = StoreCache::new(MemoryStore::new()).with_policy(StoragePolicy {
            keep_abstract: true,
            ..StoragePolicy::default()
        });
        let prefix = SourceKind::Github.prefix();
        let manager = CitationManager::new(fetcher, store, FixedClock, InstantTimer)
            .register(prefix, build_github(token.map(String::from)))
            .unwrap();
        let report = block_on(manager.retrieve(&[(prefix.into(), key.into())])).unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        let item = manager.get(prefix, key).unwrap();
        (item, calls.take())
    }

    #[test]
    fn a_yaml_citation_cff_resolves_to_csl() {
        // Mixed case: owner and repository are folded to one cache id.
        let (item, calls) = resolve("Example-Org/Example-Toolkit", None);
        assert_eq!(
            item,
            json!({
                "id": "github:example-org/example-toolkit",
                "type": "software",
                "title": "Example Toolkit",
                "author": [
                    {"family": "Doe", "given": "Jane"},
                    {"family": "Beethoven", "given": "Ludwig", "non-dropping-particle": "van"},
                    {"literal": "The Example Consortium"},
                ],
                "version": "2.1.0",
                "DOI": "10.5281/zenodo.1234567",
                "issued": {"date-parts": [[2021, 8, 9]]},
                "keyword": "citations, CSL-JSON",
                "abstract": "A toolkit that does several things, in one place.",
                // The file names no URL: the repository's page.
                "URL": "https://github.com/example-org/example-toolkit",
                "github_repository": "example-org/example-toolkit",
            })
        );
        // One request, to the raw file host, and no token without one.
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, RAW_URL);
        assert!(!calls[0].1.contains_key("authorization"));
    }

    #[test]
    fn the_token_is_sent_when_given() {
        let (item, calls) = resolve("example-org/example-toolkit", Some("ghp_t0ken"));
        assert_eq!(item["title"], "Example Toolkit");
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1.get("authorization").map(String::as_str),
            Some("Bearer ghp_t0ken")
        );
    }

    /// `GITHUB_TOKEN` is trimmed; unset or blank means no token; a value with
    /// any other character than visible ASCII, or that is not Unicode, is
    /// rejected (and [`github_token`] warns). The process environment is not
    /// touched: it is global to the test process.
    #[test]
    fn github_token_values() {
        use std::ffi::OsString;
        let token = |value: &str| github_token_from(Some(OsString::from(value)));
        assert_eq!(github_token_from(None), Ok(None));
        assert_eq!(token(""), Ok(None));
        assert_eq!(token("   "), Ok(None));
        assert_eq!(token(" ghp_x \n"), Ok(Some("ghp_x".to_string())));
        for bad in ["a b", "ghp\nx", "tök", "ghp\0x"] {
            assert_eq!(token(bad), Err(()), "{bad:?}");
        }
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            assert_eq!(github_token_from(Some(OsString::from_vec(vec![0xff]))), Err(()));
        }
    }

    /// Retrieve `github:example-org/no-cff`, which has no `CITATION.cff`, from
    /// a rate-limited API with the source [`build_github`] makes for `token`;
    /// answer the report's failures.
    fn rate_limited_failures(token: Option<&str>) -> Vec<CiteFailure> {
        let limited = vec![("x-ratelimit-remaining".to_string(), "0".to_string())];
        let fetcher = MockFetcher {
            routes: HashMap::from([
                (
                    "https://raw.githubusercontent.com/example-org/no-cff/HEAD/CITATION.cff".to_string(),
                    (404, Vec::new(), Vec::new()),
                ),
                (
                    "https://api.github.com/repos/example-org/no-cff".to_string(),
                    (403, limited, br#"{"message": "API rate limit exceeded"}"#.to_vec()),
                ),
            ]),
            calls: Rc::new(RefCell::new(Vec::new())),
        };
        let store = StoreCache::new(MemoryStore::new());
        let prefix = SourceKind::Github.prefix();
        let manager = CitationManager::new(fetcher, store, FixedClock, InstantTimer)
            .register(prefix, build_github(token.map(String::from)))
            .unwrap();
        let cites = [(prefix.to_string(), "example-org/no-cff".to_string())];
        block_on(manager.retrieve(&cites)).unwrap().failures
    }

    /// The `GITHUB_TOKEN` hint follows a rate-limited `github:` failure when
    /// there is no token, and nothing else.
    #[test]
    fn the_rate_limit_hint_points_to_github_token() {
        let failures = rate_limited_failures(None);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(github_rate_limited_without_token(&failures, false), "{failures:?}");

        // With a token, a token is no remedy.
        let failures = rate_limited_failures(Some("ghp_t0ken"));
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(!github_rate_limited_without_token(&failures, true));

        // Another failure of the `github` source, or another source's rate
        // limit, is not the GitHub API's rate limit.
        let failure = |prefix: &str, message: &str| CiteFailure {
            prefix: prefix.into(),
            key: "k".into(),
            message: message.into(),
            origin: None,
        };
        let not_found = failure("github", "source error: GitHub repository `o/r` not found");
        assert!(!github_rate_limited_without_token(&[not_found], false));
        let other = failure("doi", "fetch error: rate limited by doi.org");
        assert!(!github_rate_limited_without_token(&[other], false));
    }
}
