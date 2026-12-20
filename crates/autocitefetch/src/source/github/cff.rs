//! Citation File Format (CFF 1.2.0) to CSL-JSON, on the decoded JSON value.
//!
//! The mapping follows the CFF converter of citation-js
//! (`@citation-js/plugin-cff`), with the differences noted below.
//!
//! * **What is cited.** When `preferred-citation` is a mapping, it is the
//!   citation, as in GitHub's "Cite this repository". It is a CFF *reference*
//!   (an article, a book, …) describing a work other than the software, so
//!   none of the root's fields (the software's version, authors, DOI, or
//!   repository URL) is mixed into it. Otherwise the root is the citation, as
//!   `software`, or `dataset` when its `type` says so. (citation-js converts
//!   both, as separate items; a citation here is one item.)
//! * **Types.** A reference's `type` maps through [`csl_type`]: citation-js's
//!   table, except `unpublished` → `manuscript` rather than `article` (CSL
//!   1.0.2's `article` is a preprint or a working paper, CFF's `unpublished` an
//!   unpublished manuscript), and `dataset` → `dataset`. An unknown or absent
//!   type is `document`.
//! * **Names.** `authors` → `author`, `editors` → `editor`, `editors-series`
//!   → `collection-editor`, `translators` → `translator`. A person's
//!   `family-names`, `given-names`, `name-particle`, and `name-suffix` become
//!   `family`, `given`, `non-dropping-particle`, and `suffix`; an entity's
//!   `name`, or else an `alias`, becomes a `literal`. An entry with no name at
//!   all is skipped.
//! * **Identifiers.** `doi` → `DOI` (verbatim), else the first `identifiers`
//!   entry of type `doi`. `URL` is `url`, else `repository-code`, else
//!   `repository`, else `repository-artifact`, else the first `identifiers`
//!   entry of type `url` (citation-js reads `url` and `identifiers` only); for
//!   the root, and only for it, the repository's page on GitHub when none of
//!   these is given.
//! * **Dates.** The root's `date-released`; a reference's `date-published`,
//!   else its `date-released`, else its `year` (with `month`). A date is a
//!   `YYYY-MM-DD` string (YAML decoders hand dates over as strings); a longer
//!   timestamp is read for its leading date.
//! * **Other fields.** `version`, `abstract`, and `keywords` (joined with
//!   `", "` into `keyword`) for the root and for references; for references
//!   also `journal` → `container-title`, `volume`, `issue`, `start` and `end`
//!   → `page` (`start-end`), `pages` → `number-of-pages`, `publisher` →
//!   `publisher` and `publisher-place` (its `city`, `region`, and `country`,
//!   comma-joined), `institution` → the same two when there is no publisher
//!   (citation-js: for theses only), `conference` → `event-title`,
//!   `collection-title`, `edition`, `number`, `isbn` → `ISBN`, `issn` →
//!   `ISSN`, and `notes` → `note`.
//!
//! A value may be a string or a number (YAML reads `volume: 12` and
//! `version: 1.2` as numbers); it is written as a string, trimmed, and an empty
//! string counts as absent. A field of an unexpected shape is ignored rather
//! than failing the whole file. Only a missing title is an error: an item
//! without one cites nothing recognizable.

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use serde_json::Map;

use crate::csl::CslValue;

type Object = Map<String, CslValue>;

/// Convert a decoded `CITATION.cff` to a CSL-JSON item. `root_url` is the
/// `URL` of a root citation that names none. On failure, answers what is wrong
/// with the file.
pub(super) fn to_csl(doc: &CslValue, root_url: &str) -> Result<Object, String> {
    let Some(root) = doc.as_object() else {
        return Err("the document is not a mapping".into());
    };
    match root.get("preferred-citation") {
        Some(CslValue::Object(reference)) => {
            convert(reference, false).ok_or_else(|| "its preferred-citation has no title".into())
        }
        _ => {
            let mut item = convert(root, true).ok_or_else(|| String::from("it has no title"))?;
            if !item.contains_key("URL") {
                item.insert("URL".into(), CslValue::String(root_url.into()));
            }
            Ok(item)
        }
    }
}

/// Convert the root (`root`) or a reference; `None` without a title.
fn convert(src: &Object, root: bool) -> Option<Object> {
    let title = text(src.get("title"))?;
    let kind = text(src.get("type"));
    let csl_kind = match (root, kind.as_deref()) {
        (true, Some("dataset")) => "dataset",
        (true, _) => "software",
        (false, Some(kind)) => csl_type(kind),
        (false, None) => "document",
    };

    let mut out = Object::new();
    out.insert("type".into(), CslValue::String(csl_kind.into()));
    out.insert("title".into(), CslValue::String(title));
    put_names(&mut out, "author", src.get("authors"));
    put_text(&mut out, "version", src.get("version"));
    put_text(&mut out, "abstract", src.get("abstract"));
    if let Some(keywords) = keywords(src.get("keywords")) {
        out.insert("keyword".into(), CslValue::String(keywords));
    }
    if let Some(doi) = text(src.get("doi")).or_else(|| identifier(src, "doi")) {
        out.insert("DOI".into(), CslValue::String(doi));
    }
    let url = ["url", "repository-code", "repository", "repository-artifact"]
        .iter()
        .find_map(|field| text(src.get(*field)))
        .or_else(|| identifier(src, "url"));
    if let Some(url) = url {
        out.insert("URL".into(), CslValue::String(url));
    }
    let issued = if root {
        date(src.get("date-released"))
    } else {
        date(src.get("date-published"))
            .or_else(|| date(src.get("date-released")))
            .or_else(|| year_month(src))
    };
    if let Some(issued) = issued {
        out.insert("issued".into(), issued);
    }
    if !root {
        put_reference_fields(&mut out, src);
    }
    Some(out)
}

/// The fields only a reference has.
fn put_reference_fields(out: &mut Object, src: &Object) {
    put_names(out, "editor", src.get("editors"));
    put_names(out, "collection-editor", src.get("editors-series"));
    put_names(out, "translator", src.get("translators"));
    for (from, to) in [
        ("journal", "container-title"),
        ("volume", "volume"),
        ("issue", "issue"),
        ("pages", "number-of-pages"),
        ("collection-title", "collection-title"),
        ("edition", "edition"),
        ("number", "number"),
        ("isbn", "ISBN"),
        ("issn", "ISSN"),
        ("notes", "note"),
    ] {
        put_text(out, to, src.get(from));
    }
    if let Some(start) = text(src.get("start")) {
        let page = match text(src.get("end")) {
            Some(end) => alloc::format!("{start}-{end}"),
            None => start,
        };
        out.insert("page".into(), CslValue::String(page));
    }
    let publisher = entity(src.get("publisher")).or_else(|| entity(src.get("institution")));
    if let Some((name, place)) = publisher {
        out.insert("publisher".into(), CslValue::String(name));
        if let Some(place) = place {
            out.insert("publisher-place".into(), CslValue::String(place));
        }
    }
    if let Some((name, _)) = entity(src.get("conference")) {
        out.insert("event-title".into(), CslValue::String(name));
    }
}

/// CFF 1.2.0's reference `type` → a CSL 1.0.2 type; see the module docs.
fn csl_type(kind: &str) -> &'static str {
    match kind {
        "art" => "graphic",
        "article" => "article-journal",
        "audiovisual" | "multimedia" | "video" => "motion_picture",
        "bill" => "bill",
        "blog" => "post-weblog",
        "book" | "proceedings" => "book",
        "catalogue" => "collection",
        "conference" => "event",
        "conference-paper" => "paper-conference",
        "data" | "database" | "dataset" => "dataset",
        "dictionary" => "entry-dictionary",
        "encyclopedia" => "entry-encyclopedia",
        "film-broadcast" => "broadcast",
        "government-document" => "regulation",
        "hearing" => "hearing",
        "historical-work" => "classic",
        "legal-case" => "legal_case",
        "legal-rule" | "statute" => "legislation",
        "magazine-article" => "article-magazine",
        "manual" | "report" => "report",
        "map" => "map",
        "music" => "musical_score",
        "newspaper-article" => "article-newspaper",
        "pamphlet" => "pamphlet",
        "patent" => "patent",
        "personal-communication" => "personal_communication",
        "serial" => "periodical",
        "slides" => "speech",
        "software"
        | "software-code"
        | "software-container"
        | "software-executable"
        | "software-virtual-machine" => "software",
        "sound-recording" => "song",
        "standard" => "standard",
        "thesis" => "thesis",
        "unpublished" => "manuscript",
        "website" => "webpage",
        // Including `edited-work`, `generic`, and `grant`, which have no CSL
        // counterpart.
        _ => "document",
    }
}

/// A string or a number, as a trimmed, non-empty string.
fn text(value: Option<&CslValue>) -> Option<String> {
    match value? {
        CslValue::String(s) => {
            let s = s.trim();
            (!s.is_empty()).then(|| s.to_string())
        }
        CslValue::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn put_text(out: &mut Object, field: &str, value: Option<&CslValue>) {
    if let Some(s) = text(value) {
        out.insert(field.into(), CslValue::String(s));
    }
}

/// An integer, given as a number or as a string of digits.
fn integer(value: Option<&CslValue>) -> Option<i64> {
    match value? {
        CslValue::Number(n) => n.as_i64(),
        CslValue::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// A list of CFF persons and entities as CSL names, under `field`.
fn put_names(out: &mut Object, field: &str, value: Option<&CslValue>) {
    let Some(list) = value.and_then(CslValue::as_array) else {
        return;
    };
    let names: Vec<CslValue> = list.iter().filter_map(name).collect();
    if !names.is_empty() {
        out.insert(field.into(), CslValue::Array(names));
    }
}

/// A CFF person or entity as a CSL name; `None` when it has no name at all.
fn name(value: &CslValue) -> Option<CslValue> {
    let src = value.as_object()?;
    let mut out = Object::new();
    let family = text(src.get("family-names"));
    let given = text(src.get("given-names"));
    if family.is_some() || given.is_some() {
        if let Some(family) = family {
            out.insert("family".into(), CslValue::String(family));
        }
        if let Some(given) = given {
            out.insert("given".into(), CslValue::String(given));
        }
        put_text(&mut out, "non-dropping-particle", src.get("name-particle"));
        put_text(&mut out, "suffix", src.get("name-suffix"));
    } else {
        let literal = text(src.get("name")).or_else(|| text(src.get("alias")))?;
        out.insert("literal".into(), CslValue::String(literal));
    }
    Some(CslValue::Object(out))
}

/// A CFF entity's name, and its place (`city`, `region`, `country`,
/// comma-joined) if it has one. A bare string is taken as the name.
fn entity(value: Option<&CslValue>) -> Option<(String, Option<String>)> {
    if let Some(name) = text(value) {
        return Some((name, None));
    }
    let src = value?.as_object()?;
    let name = text(src.get("name"))?;
    let place: Vec<String> = ["city", "region", "country"]
        .iter()
        .filter_map(|field| text(src.get(*field)))
        .collect();
    Some((name, (!place.is_empty()).then(|| place.join(", "))))
}

/// The value of the first `identifiers` entry of type `kind`.
fn identifier(src: &Object, kind: &str) -> Option<String> {
    src.get("identifiers")?
        .as_array()?
        .iter()
        .filter_map(CslValue::as_object)
        .filter(|id| id.get("type").and_then(CslValue::as_str) == Some(kind))
        .find_map(|id| text(id.get("value")))
}

/// `keywords` as one comma-separated string.
fn keywords(value: Option<&CslValue>) -> Option<String> {
    let words: Vec<String> = value?
        .as_array()?
        .iter()
        .filter_map(|word| text(Some(word)))
        .collect();
    (!words.is_empty()).then(|| words.join(", "))
}

/// A CSL date from a `YYYY-MM-DD` string, or from a longer timestamp that
/// starts with one. Month and day may have one digit, as YAML allows.
fn date(value: Option<&CslValue>) -> Option<CslValue> {
    let s = value?.as_str()?.trim();
    let (year, rest) = digits(s, 4, 4)?;
    let (month, rest) = digits(rest.strip_prefix('-')?, 1, 2)?;
    let (day, rest) = digits(rest.strip_prefix('-')?, 1, 2)?;
    if rest.starts_with(|c: char| c.is_ascii_digit())
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
    {
        return None;
    }
    Some(date_parts(&[year, month, day]))
}

/// A reference's `year`, with its `month` when that is one.
fn year_month(src: &Object) -> Option<CslValue> {
    let year = integer(src.get("year"))?;
    match integer(src.get("month")).filter(|m| (1..=12).contains(m)) {
        Some(month) => Some(date_parts(&[year, month])),
        None => Some(date_parts(&[year])),
    }
}

/// `{"date-parts": [parts]}`.
fn date_parts(parts: &[i64]) -> CslValue {
    let parts = parts.iter().map(|&p| CslValue::from(p)).collect();
    let mut out = Object::new();
    out.insert(
        "date-parts".into(),
        CslValue::Array(alloc::vec![CslValue::Array(parts)]),
    );
    CslValue::Object(out)
}

/// Between `min` and `max` leading ASCII digits of `s`, as a number, and the
/// rest of `s`.
fn digits(s: &str, min: usize, max: usize) -> Option<(i64, &str)> {
    let n = s.bytes().take(max).take_while(u8::is_ascii_digit).count();
    if n < min {
        return None;
    }
    let (number, rest) = s.split_at(n);
    Some((number.parse().ok()?, rest))
}
