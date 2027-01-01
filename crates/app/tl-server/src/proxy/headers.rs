//! What the headers of a request ask for.
use std::ops::Range;

use hyper::{HeaderMap, Response};
use tl_core::{Result, invalid, runtime};

use crate::http::{Body, decode, encode};

/// `bytes=start-end`, the only form that workers use.
pub(super) fn range(headers: &HeaderMap) -> Result<Option<Range<u64>>> {
    let Some(range) = headers.get("range") else { return Ok(None) };
    let parse = || {
        let (start, end) = range.to_str().ok()?.strip_prefix("bytes=")?.split_once('-')?;
        let (start, end): (u64, u64) = (start.parse().ok()?, end.parse().ok()?);
        (start <= end).then(|| end.checked_add(1).map(|end| start..end)).flatten()
    };
    parse().map(Some).ok_or_else(|| invalid("expected a range such as bytes=0-99"))
}

/// A version as an `ETag`.
pub(super) fn tag(response: &mut Response<Body>, version: Option<&str>) -> Result<()> {
    if let Some(version) = version {
        let tag = format!("\"{}\"", encode(version)).parse().map_err(runtime)?;
        response.headers_mut().insert("etag", tag);
    }
    Ok(())
}

/// The version in `If-Match`, if there is one.
pub(super) fn if_match(headers: &HeaderMap) -> Result<Option<String>> {
    let Some(tag) = headers.get("if-match") else { return Ok(None) };
    let version = || decode(tag.to_str().ok()?.strip_prefix('"')?.strip_suffix('"')?);
    version().map(Some).ok_or_else(|| invalid("expected If-Match with the ETag of an earlier answer"))
}

/// The condition of a write: none, or the version that the object has, which is nothing for a new one.
pub(super) fn condition(headers: &HeaderMap) -> Result<Option<Option<String>>> {
    match (headers.get("if-none-match"), if_match(headers)?) {
        (None, None) => Ok(None),
        (None, version) => Ok(Some(version)),
        (Some(any), None) if any == "*" => Ok(Some(None)),
        _ => Err(invalid("expected either If-Match or If-None-Match: *")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::plain;

    #[test]
    fn a_version_survives_its_header() {
        let version = r#"{"etag":"\"a b\"","provider_gen":"7"}"#;
        let mut response = plain(204, "text/plain", "");
        tag(&mut response, Some(version)).unwrap();
        let etag = response.headers()["etag"].clone();
        let headers = |name: &'static str, value| HeaderMap::from_iter([(name.parse().unwrap(), value)]);
        assert_eq!(condition(&headers("if-match", etag)).unwrap(), Some(Some(version.to_owned())));
        assert_eq!(condition(&headers("if-none-match", "*".parse().unwrap())).unwrap(), Some(None));
        assert_eq!(condition(&HeaderMap::new()).unwrap(), None);
        // A condition that nobody understands must not turn into none.
        for (name, value) in [("if-match", "*"), ("if-match", "\"\""), ("if-none-match", "\"a\"")] {
            assert!(condition(&headers(name, value.parse().unwrap())).is_err(), "{name} {value}");
        }
    }
}
