//! The `github` source: the citation of a GitHub repository, read from its
//! `CITATION.cff`.
//!
//! `github` is the prefix this is *conventionally* registered under, not one it
//! declares: the host names it at
//! [`register`](crate::manager::CitationManager::register) time and may pick any
//! other. See the [`source`](crate::source) module docs.
//!
//! # Keys
//!
//! Exactly two forms are accepted:
//!
//! * `owner/repo` — the repository at its default branch;
//! * `owner/repo#ref` — the repository at `ref`: a branch, a tag, or a full or
//!   abbreviated commit SHA. A ref may contain `/` (`feature/x`).
//!
//! There is no URL form (`https://github.com/o/r`) and no `@ref` alias: one
//! spelling per citation keeps one cache id per citation. Neither an owner nor
//! a repository name can contain `#`, so the key is split at its first `#`,
//! and a ref may itself contain `#`.
//!
//! A key is validated before any request. The owner is 1–39 characters of
//! `[A-Za-z0-9-]`; the repository is 1–100 characters of `[A-Za-z0-9._-]`,
//! other than `.` and `..`; they are separated by exactly one `/`. The ref
//! obeys the rules of `git check-ref-format` that matter for building a URL: it
//! is non-empty, has no whitespace or control character, none of
//! `~ ^ : ? * [ \`, no `..` and no `@{`, and no `/`-separated component that is
//! empty (so no leading, trailing, or doubled `/`) or that starts with `.`. A
//! key that breaks these rules can never resolve, so it is
//! [`Outcome::Missing`], and nothing is sent.
//!
//! **Normalization.** [`Source::normalize_key`] trims the key, then
//! ASCII-lowercases its `owner/repo` part and keeps the `#ref` part verbatim.
//! GitHub matches owner and repository names case-insensitively
//! (`PyCQA/flake8` and `pycqa/flake8` are one repository), so folding them
//! gives one cache id per repository. Branch and tag names are case-sensitive
//! (`Main` and `main` can be two branches), so the ref is left alone. Where
//! the item shows the repository name, it uses the canonical `Owner/Repo`
//! spelling the API reports, whenever the API was asked (see below).
//!
//! # Retrieval
//!
//! One key per chunk. For each key:
//!
//! 1. `GET https://raw.githubusercontent.com/<owner>/<repo>/<ref>/CITATION.cff`,
//!    with `HEAD` (the default branch) when the key has no ref, and the ref
//!    percent-encoded per path segment. raw.githubusercontent.com is not
//!    subject to the rate limit of the REST API, so the common case, a
//!    repository with a `CITATION.cff`, costs one unmetered request. A 2xx body
//!    is decoded with the host's parser and converted (see "Citation File
//!    Format" below).
//! 2. A 404 says only that *something* is absent: the file, the ref, or the
//!    repository; raw.githubusercontent.com does not tell them apart. The REST
//!    API (`https://api.github.com`) decides:
//!    * without a ref, `GET /repos/{owner}/{repo}`: 200 means the repository
//!      exists, 404 that it does not;
//!    * with a ref that looks like a commit SHA (7–40 hex digits),
//!      `GET /repos/{owner}/{repo}/commits/{ref}` first. A 200 whose `sha`
//!      starts with the ref is a **commit**. Any other 200 is a branch or a tag
//!      whose name merely looks hexadecimal, and `GET …/branches/{ref}` tells
//!      which: 200 is a **branch**, 404 a **tag**;
//!    * with any other ref, `GET …/branches/{ref}` first (200: a **branch**),
//!      and on a 404 `GET …/commits/{ref}`: a 200 there is a **tag**, since
//!      the ref is no branch and does not look like a SHA;
//!    * `commits/{ref}` answers 422 when the repository exists but the ref does
//!      not, and 404 when the repository does not exist. Both are
//!      [`Outcome::Missing`], with a message that says which.
//!
//!    The canonical `Owner/Repo` is read from the response (`full_name`,
//!    `_links.html`, or `html_url`); if the response lacks it, the key's
//!    spelling is used.
//! 3. A repository (or a ref of it) that exists but has no `CITATION.cff`
//!    resolves to a fallback item whose title reads exactly
//!    "GitHub repository Owner/Repo", followed by "(branch X)", "(tag X)", or
//!    "(commit abcdef1)" (the first seven digits of the full SHA) when the key
//!    has a ref. Its `URL` is the repository's page, the tree of the branch or
//!    tag, or the commit. It has no author, date, or publisher: nothing
//!    trustworthy is known about them.
//!
//! **Failed versus missing.** A 404 from the API (or a 422 for a ref) is
//! authoritative: the repository or the ref does not exist, or is private,
//! which for a reader without access is the same thing. That is
//! [`Outcome::Missing`], and it drops a stale cached copy. Everything else that
//! goes wrong is [`Outcome::Failed`], and grace-served: a transport error, an
//! unexpected status, an API body that is not a JSON object, a `CITATION.cff`
//! that does not decode, is not a mapping, or has no title (a broken commit to
//! the file must not throw away the citation cached before it), and above all
//! **the API rate limit**. Without a token the REST API allows 60 requests per
//! hour; a request over the limit answers 403 or 429 with
//! `x-ratelimit-remaining: 0`. That is never read as "absent", and its message
//! says that a token raises the limit ([`GithubSource::with_token`]: 5000
//! requests per hour).
//!
//! The requests of one key (at most three: the file, then one or two API
//! calls) are made one after the other, with no pacing between them: they go
//! to two different hosts, and the API calls are at most two. The driver paces
//! the keys ([`Source::min_interval`]: one second).
//!
//! # Citation File Format
//!
//! `CITATION.cff` is YAML, and the `no_std` core has no YAML decoder, so the
//! host passes one as a [`FormatParser`] (the hook
//! [`BibliographyFileSource`](crate::source::BibliographyFileSource) uses too).
//! That is why [`GithubSource::new`] requires it. The decoded value is
//! converted to CSL-JSON by hand, following the CFF converter of citation-js
//! (`@citation-js/plugin-cff`), and preferring the `preferred-citation`, as
//! GitHub's "Cite this repository" does: when the file has one, *that*
//! reference is the citation, and none of the root's software metadata is
//! mixed into it; otherwise the root is the citation, as `software` (or
//! `dataset`). The `cff` submodule documents the mapping. Every item also
//! carries the extension fields `github_repository` (`owner/repo`, as in the
//! key) and, when the key has a ref, `github_ref`; CSL processors ignore them.
//!
//! The item is cached as converted. It depends on the key and on the
//! repository only: the parser only decodes (two correct YAML decoders agree on
//! a valid file), and the token only grants access. There is no read-side
//! configuration, so [`Source::interpret`] is the default: a `CITATION.cff`
//! with a DOI is **not** chained to a DOI source. That DOI is usually the
//! software's own (a Zenodo DOI) or the preferred citation's, and the file is
//! what the authors ask to be cited with, so it stays the citation, `DOI`
//! included.
//!
//! # Lifetimes
//!
//! Entries live 30 days ([`Source::default_ttl`]): a branch moves, and a
//! repository can gain a `CITATION.cff` at any time. An entry whose ref is a
//! full 40-digit commit SHA lives 360 days, because nothing at a commit can
//! change. Each key costs at least one request of its own, so refreshes are
//! batched like `doi`'s ([`Source::refresh_batching`]): wait for 5 stale
//! entries, topping up to 5 from those in the last 20% of their lifetime,
//! never add extras to a request that goes out anyway, and let a hard-expired
//! entry wait at most 7 days.
//!
//! # Token
//!
//! [`GithubSource::with_token`] sets a token, sent as
//! `authorization: Bearer <token>` with every request this source builds. The
//! request builders append a path to one of two fixed base URLs, so these
//! requests go to `api.github.com` and `raw.githubusercontent.com` only. The
//! token is never put in a URL or an error message, and the `Debug` output of
//! the source redacts it. Whether a redirect carries the header to another
//! host is the [`Fetcher`](crate::fetch::Fetcher)'s policy (ureq, under the
//! bundled `UreqFetcher`, drops `authorization` on every redirect).

mod cff;

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::time::Duration;

use serde_json::Map;

use crate::batching::{Fill, RefreshBatching, TopUp};
use crate::csl::{CslValue, cite_id};
use crate::error::Error;
use crate::fetch::{Request, Response};
use crate::source::{FormatParser, Outcome, Resolution, RetrieveCtx, Source};
use crate::BoxFuture;

/// Base URL of the raw file host. Every raw request is this plus a path.
const RAW_BASE: &str = "https://raw.githubusercontent.com/";
/// Base URL of the REST API's repository endpoints. Every API request is this
/// plus a path.
const API_BASE: &str = "https://api.github.com/repos/";
/// Base URL of the web pages the items link to.
const WEB_BASE: &str = "https://github.com/";
const API_ACCEPT: &str = "application/vnd.github+json";
const API_VERSION: &str = "2022-11-28";

const DAY_SECS: u64 = 24 * 60 * 60;
const TTL_SECS: u64 = 30 * DAY_SECS;
/// The lifetime of an entry whose ref is a full commit SHA: immutable content.
const COMMIT_TTL_SECS: u64 = 360 * DAY_SECS;
const MIN_INTERVAL_MS: u64 = 1000;

/// The GitHub source: a repository's `CITATION.cff`, or a fallback citation of
/// the repository itself. See the [module docs](self).
///
/// ```ignore
/// let github = GithubSource::new(|b| serde_yaml_ng::from_slice(b).map_err(|e| e.to_string()))
///     .with_token(token);
/// let mgr = mgr.register("github", github)?;
/// ```
pub struct GithubSource {
    /// Decodes `CITATION.cff` (YAML) into a JSON value.
    parser: FormatParser,
    /// Sent as `authorization: Bearer …` to the two GitHub hosts. Never blank.
    token: Option<String>,
}

impl GithubSource {
    /// A GitHub source that decodes `CITATION.cff` files with `parser`.
    ///
    /// The parser is required: `CITATION.cff` is YAML, and the core has no YAML
    /// decoder (it depends on no format crate; see [`FormatParser`]). A host
    /// passes the decoder of its YAML crate, e.g.
    /// `|b| serde_yaml_ng::from_slice(b).map_err(|e| e.to_string())` (or the
    /// same with `serde_yaml`).
    pub fn new(parser: FormatParser) -> Self {
        GithubSource {
            parser,
            token: None,
        }
    }

    /// Authenticate with a GitHub token. Builder-style.
    ///
    /// The token is sent as `authorization: Bearer <token>` with the requests
    /// to `api.github.com` and `raw.githubusercontent.com`, the only two hosts
    /// this source addresses. It raises the REST API's rate limit from 60 to
    /// 5000 requests per hour, and gives access to the private repositories
    /// the token can read. It is never put in a URL or an error message.
    ///
    /// A blank token is ignored, so an unset environment variable passed on as
    /// `""` means "unauthenticated" rather than a token the API rejects.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        let token = token.into();
        self.token = (!token.trim().is_empty()).then_some(token);
        self
    }

    /// A request to raw.githubusercontent.com for `path`. The URL is built here
    /// from the fixed base, so the token cannot reach another host.
    fn raw_request(&self, path: &str) -> Request {
        self.authorize(Request::get(format!("{RAW_BASE}{path}")))
    }

    /// A request to the REST API for `/repos/{path}`. The URL is built here
    /// from the fixed base, so the token cannot reach another host.
    fn api_request(&self, path: &str) -> Request {
        let req = Request::get(format!("{API_BASE}{path}"))
            .header("accept", API_ACCEPT)
            .header("x-github-api-version", API_VERSION);
        self.authorize(req)
    }

    fn authorize(&self, req: Request) -> Request {
        match &self.token {
            Some(token) => req.header("authorization", format!("Bearer {token}")),
            None => req,
        }
    }

    /// Resolve one (already normalized) key.
    async fn resolve_one(&self, key: String, ctx: &RetrieveCtx<'_>) -> Resolution {
        let Some(target) = RepoRef::parse(&key) else {
            let msg = format!(
                "`{}` is not a GitHub repository reference: expected `owner/repo` or \
                 `owner/repo#ref`, where `ref` is a branch, a tag, or a commit SHA",
                cite_id(ctx.prefix, &key)
            );
            return Resolution::missing(key, Error::Source(msg));
        };
        let ttl = target
            .git_ref
            .filter(|r| is_full_sha(r))
            .map(|_| Duration::from_secs(COMMIT_TTL_SECS));
        let outcome = match self.lookup(target, ctx).await {
            Ok(csl) => Outcome::Concrete { csl, ttl },
            Err(Miss::Failed(e)) => Outcome::Failed(e),
            Err(Miss::Missing(e)) => Outcome::Missing(e),
        };
        Resolution { key, outcome }
    }

    /// The citation of `target`: its `CITATION.cff`, else the fallback item if
    /// the API confirms that the repository (and the ref) exists.
    async fn lookup(&self, target: RepoRef<'_>, ctx: &RetrieveCtx<'_>) -> Result<CslValue, Miss> {
        let mut path = format!("{}/{}/", target.owner, target.repo);
        encode_path_into(&mut path, target.git_ref.unwrap_or("HEAD"));
        path.push_str("/CITATION.cff");
        let resp = ctx
            .fetcher
            .fetch(self.raw_request(&path))
            .await
            .map_err(|e| Miss::Failed(Error::Fetch(e)))?;
        if resp.is_success() {
            return self.convert(target, &resp.body).map_err(Miss::Failed);
        }
        if resp.status != 404 {
            return Err(Miss::Failed(Error::Source(format!(
                "raw.githubusercontent.com returned status {} for the CITATION.cff of {target}",
                resp.status
            ))));
        }
        let (name, found) = self.probe(target, ctx).await?;
        Ok(fallback_item(target, &name, &found))
    }

    /// Decode and convert the `CITATION.cff` of `target`.
    fn convert(&self, target: RepoRef<'_>, body: &[u8]) -> Result<CslValue, Error> {
        let fail = |msg: String| Error::Parse(format!("CITATION.cff of {target}: {msg}"));
        let doc = (self.parser)(body).map_err(fail)?;
        let repo = format!("{}/{}", target.owner, target.repo);
        let mut item = cff::to_csl(&doc, &web_url(&repo, target.git_ref)).map_err(fail)?;
        item.insert("github_repository".into(), CslValue::String(repo));
        if let Some(git_ref) = target.git_ref {
            item.insert("github_ref".into(), CslValue::String(git_ref.into()));
        }
        Ok(CslValue::Object(item))
    }

    /// Ask the API whether `target` exists, and what its ref is. Answers the
    /// canonical `Owner/Repo` and what was found; see the [module docs](self).
    async fn probe(
        &self,
        target: RepoRef<'_>,
        ctx: &RetrieveCtx<'_>,
    ) -> Result<(String, Found), Miss> {
        let repo_path = format!("{}/{}", target.owner, target.repo);
        let Some(git_ref) = target.git_ref else {
            let resp = self.api_get(ctx, &repo_path).await?;
            return match resp.status {
                200..=299 => {
                    let body = json_object(&resp, &repo_path)?;
                    let name = name_from_full_name(body.get("full_name"));
                    Ok((name.unwrap_or(repo_path), Found::Repository))
                }
                404 => Err(Miss::Missing(repo_missing(target))),
                _ => Err(self.unexpected(&resp, &repo_path)),
            };
        };

        let mut encoded = String::new();
        encode_path_into(&mut encoded, git_ref);
        let commits = format!("{repo_path}/commits/{encoded}");
        let branches = format!("{repo_path}/branches/{encoded}");

        if is_hex_like(git_ref) {
            let resp = self.api_get(ctx, &commits).await?;
            match resp.status {
                200..=299 => {}
                422 => return Err(Miss::Missing(ref_missing(target, git_ref))),
                404 => return Err(Miss::Missing(repo_missing(target))),
                _ => return Err(self.unexpected(&resp, &commits)),
            }
            let body = json_object(&resp, &commits)?;
            let name = name_from_html_url(body.get("html_url"));
            let sha = body.get("sha").and_then(CslValue::as_str);
            if let Some(sha) = sha.filter(|sha| sha_matches(sha, git_ref)) {
                let found = Found::Commit {
                    sha: sha.to_ascii_lowercase(),
                };
                return Ok((name.unwrap_or(repo_path), found));
            }
            // A branch or a tag whose name looks like a SHA.
            let resp = self.api_get(ctx, &branches).await?;
            match resp.status {
                200..=299 => {
                    let body = json_object(&resp, &branches)?;
                    let name = name_from_html_url(body.get("_links").and_then(|l| l.get("html")));
                    Ok((name.unwrap_or(repo_path), Found::Named { kind: "branch" }))
                }
                404 => Ok((name.unwrap_or(repo_path), Found::Named { kind: "tag" })),
                _ => Err(self.unexpected(&resp, &branches)),
            }
        } else {
            let resp = self.api_get(ctx, &branches).await?;
            match resp.status {
                200..=299 => {
                    let body = json_object(&resp, &branches)?;
                    let name = name_from_html_url(body.get("_links").and_then(|l| l.get("html")));
                    return Ok((name.unwrap_or(repo_path), Found::Named { kind: "branch" }));
                }
                404 => {}
                _ => return Err(self.unexpected(&resp, &branches)),
            }
            let resp = self.api_get(ctx, &commits).await?;
            match resp.status {
                200..=299 => {
                    let body = json_object(&resp, &commits)?;
                    let name = name_from_html_url(body.get("html_url"));
                    Ok((name.unwrap_or(repo_path), Found::Named { kind: "tag" }))
                }
                422 => Err(Miss::Missing(ref_missing(target, git_ref))),
                404 => Err(Miss::Missing(repo_missing(target))),
                _ => Err(self.unexpected(&resp, &commits)),
            }
        }
    }

    /// `GET /repos/{path}`; a transport error is [`Miss::Failed`].
    async fn api_get(&self, ctx: &RetrieveCtx<'_>, path: &str) -> Result<Response, Miss> {
        ctx.fetcher
            .fetch(self.api_request(path))
            .await
            .map_err(|e| Miss::Failed(Error::Fetch(e)))
    }

    /// The failure for an API status no step expects — the rate limit among
    /// them, which is never "absent".
    fn unexpected(&self, resp: &Response, path: &str) -> Miss {
        let rate_limited = matches!(resp.status, 403 | 429)
            && resp
                .header("x-ratelimit-remaining")
                .is_some_and(|v| v.trim() == "0");
        let msg = if rate_limited && self.token.is_some() {
            format!("GitHub API rate limit exceeded (GET /repos/{path}); try again later")
        } else if rate_limited {
            format!(
                "GitHub API rate limit exceeded (GET /repos/{path}): without a token it allows \
                 60 requests per hour; a GitHub token raises the limit to 5000 \
                 (`GithubSource::with_token`)"
            )
        } else {
            format!("GitHub API returned status {} for GET /repos/{path}", resp.status)
        };
        Miss::Failed(Error::Source(msg))
    }
}

impl fmt::Debug for GithubSource {
    /// Redacts the token.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GithubSource")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish_non_exhaustive()
    }
}

impl Source for GithubSource {
    fn chunk_size(&self) -> usize {
        1
    }

    fn min_interval(&self) -> Duration {
        Duration::from_millis(MIN_INTERVAL_MS)
    }

    fn default_ttl(&self) -> Duration {
        Duration::from_secs(TTL_SECS)
    }

    /// Each key is its own request (or three, two of them against the API's
    /// hourly allowance), so topping up is never free: wait for 5 stale
    /// entries (topping up to 5 from those in the last 20% of their lifetime),
    /// but never add extras to a request that is going out anyway. A
    /// hard-expired entry waits at most 7 days, a quarter of the 30-day TTL.
    fn refresh_batching(&self) -> RefreshBatching {
        RefreshBatching {
            min_batch: 5,
            max_defer: Duration::from_secs(7 * DAY_SECS),
            top_up: Some(TopUp {
                min_age_percent: 80,
                fill: Fill::Extra(0),
            }),
        }
    }

    /// Trim, then ASCII-lowercase the `owner/repo` part and keep the `#ref`
    /// part verbatim; see the [module docs](self).
    fn normalize_key(&self, key: &str) -> String {
        let key = key.trim();
        let (repo, git_ref) = key.split_at(key.find('#').unwrap_or(key.len()));
        let mut out = repo.to_ascii_lowercase();
        out.push_str(git_ref);
        out
    }

    fn retrieve_chunk<'a>(
        &'a self,
        keys: Vec<String>,
        ctx: &'a RetrieveCtx<'a>,
    ) -> BoxFuture<'a, Vec<Resolution>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                out.push(self.resolve_one(key, ctx).await);
            }
            out
        })
    }
}

/// Why a key did not resolve, as the [`Outcome`] it becomes.
enum Miss {
    Failed(Error),
    Missing(Error),
}

/// What the API found for a key without a `CITATION.cff`.
enum Found {
    /// The repository (the key has no ref).
    Repository,
    /// The ref is a branch or a tag (`kind`), shown and linked by its name.
    Named { kind: &'static str },
    /// The ref is a commit, whose full SHA is `sha` (lowercase hex).
    Commit { sha: String },
}

/// A validated key: `owner/repo` or `owner/repo#ref`.
#[derive(Clone, Copy)]
struct RepoRef<'a> {
    owner: &'a str,
    repo: &'a str,
    git_ref: Option<&'a str>,
}

impl<'a> RepoRef<'a> {
    /// The key's parts, or `None` if it is not one of the two accepted forms.
    fn parse(key: &'a str) -> Option<Self> {
        let (path, git_ref) = match key.split_once('#') {
            Some((path, git_ref)) => (path, Some(git_ref)),
            None => (key, None),
        };
        let (owner, repo) = path.split_once('/')?;
        let valid = valid_owner(owner) && valid_repo(repo) && git_ref.is_none_or(valid_ref);
        valid.then_some(RepoRef {
            owner,
            repo,
            git_ref,
        })
    }
}

impl fmt::Display for RepoRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.owner, self.repo)?;
        if let Some(git_ref) = self.git_ref {
            write!(f, "#{git_ref}")?;
        }
        Ok(())
    }
}

/// A GitHub user or organization name: 1–39 characters of `[A-Za-z0-9-]`.
fn valid_owner(owner: &str) -> bool {
    (1..=39).contains(&owner.len()) && owner.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// A repository name: 1–100 characters of `[A-Za-z0-9._-]`, not `.` or `..`.
fn valid_repo(repo: &str) -> bool {
    (1..=100).contains(&repo.len())
        && repo != "."
        && repo != ".."
        && repo
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// A ref that git could have, as far as building a URL is concerned; see the
/// [module docs](self).
fn valid_ref(git_ref: &str) -> bool {
    let forbidden = |c: char| {
        c.is_whitespace()
            || c.is_control()
            || matches!(c, '~' | '^' | ':' | '?' | '*' | '[' | '\\')
    };
    !git_ref.is_empty()
        && !git_ref.chars().any(forbidden)
        && !git_ref.contains("..")
        && !git_ref.contains("@{")
        && git_ref
            .split('/')
            .all(|part| !part.is_empty() && !part.starts_with('.'))
}

/// Whether a ref looks like a (possibly abbreviated) commit SHA.
fn is_hex_like(git_ref: &str) -> bool {
    (7..=40).contains(&git_ref.len()) && git_ref.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Whether a ref is a full commit SHA, whose content can never change.
fn is_full_sha(git_ref: &str) -> bool {
    git_ref.len() == 40 && git_ref.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Whether `sha` (from the API) is the commit that `git_ref` abbreviates.
fn sha_matches(sha: &str, git_ref: &str) -> bool {
    sha.len() >= git_ref.len()
        && sha.bytes().all(|b| b.is_ascii_hexdigit())
        && sha[..git_ref.len()].eq_ignore_ascii_case(git_ref)
}

/// `Owner/Repo` from a `full_name`, if it is one.
fn name_from_full_name(value: Option<&CslValue>) -> Option<String> {
    let (owner, repo) = value?.as_str()?.split_once('/')?;
    (valid_owner(owner) && valid_repo(repo)).then(|| format!("{owner}/{repo}"))
}

/// `Owner/Repo` from a `https://github.com/Owner/Repo/…` URL, if it is one.
fn name_from_html_url(value: Option<&CslValue>) -> Option<String> {
    let rest = value?.as_str()?.strip_prefix(WEB_BASE)?;
    let mut parts = rest.split('/');
    let (owner, repo) = (parts.next()?, parts.next()?);
    (valid_owner(owner) && valid_repo(repo)).then(|| format!("{owner}/{repo}"))
}

/// The body of a 2xx API response, which must be a JSON object.
fn json_object(resp: &Response, path: &str) -> Result<Map<String, CslValue>, Miss> {
    match serde_json::from_slice::<CslValue>(&resp.body) {
        Ok(CslValue::Object(body)) => Ok(body),
        _ => Err(Miss::Failed(Error::Parse(format!(
            "GitHub API answered GET /repos/{path} with a body that is not a JSON object"
        )))),
    }
}

fn repo_missing(target: RepoRef<'_>) -> Error {
    Error::Source(format!(
        "GitHub repository `{}/{}` not found (it does not exist, or it is private)",
        target.owner, target.repo
    ))
}

fn ref_missing(target: RepoRef<'_>, git_ref: &str) -> Error {
    Error::Source(format!(
        "GitHub repository `{}/{}` has no branch, tag, or commit `{git_ref}`",
        target.owner, target.repo
    ))
}

/// The page of `repo` (`owner/repo`), or of its tree at `git_ref`.
fn web_url(repo: &str, git_ref: Option<&str>) -> String {
    let mut url = format!("{WEB_BASE}{repo}");
    if let Some(git_ref) = git_ref {
        url.push_str("/tree/");
        encode_path_into(&mut url, git_ref);
    }
    url
}

/// The item of a repository (or ref) without a `CITATION.cff`; see the
/// [module docs](self).
fn fallback_item(target: RepoRef<'_>, name: &str, found: &Found) -> CslValue {
    let mut title = format!("GitHub repository {name}");
    let url = match (found, target.git_ref) {
        (Found::Commit { sha }, _) => {
            let short = sha.get(..7).unwrap_or(sha);
            title.push_str(&format!(" (commit {short})"));
            format!("{WEB_BASE}{name}/commit/{sha}")
        }
        (Found::Named { kind }, Some(git_ref)) => {
            title.push_str(&format!(" ({kind} {git_ref})"));
            web_url(name, Some(git_ref))
        }
        _ => web_url(name, None),
    };
    let mut item = Map::new();
    item.insert("type".into(), CslValue::String("software".into()));
    item.insert("title".into(), CslValue::String(title));
    item.insert("URL".into(), CslValue::String(url));
    item.insert("github_repository".into(), CslValue::String(name.into()));
    if let Some(git_ref) = target.git_ref {
        item.insert("github_ref".into(), CslValue::String(git_ref.into()));
    }
    CslValue::Object(item)
}

/// Percent-encode `s` as URL path segments: `/` separates segments and is
/// kept; within a segment, only the unreserved characters are.
fn encode_path_into(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &b in s.as_bytes() {
        let keep = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/');
        if keep {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
}
