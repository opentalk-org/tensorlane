//! Who asks, and whether that is allowed. Nothing here reaches an engine, and nothing reaches an engine
//! without passing here.
use std::collections::VecDeque;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};

use hyper::HeaderMap;
use tl_api::{About, Access, Operation, Permission};
use tl_core::{Error, Map, Result, invalid};
use tl_run::{Caller, Scope};
use tokio::time::Instant;

use crate::listen::Way;
use crate::neighbours::Slot;
use crate::registry::{Credential, now_s};
use crate::server::Server;
use crate::source::Project;

/// Tokens whose requests are counted at once.
const METERS: usize = 4096;

/// Why nothing ran.
#[derive(Debug)]
pub(crate) enum Refusal {
    /// No such token, or no such project for it. Both look the same from outside.
    Unknown,
    Failed(Error, Box<About>),
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Refusal::Failed(error, Box::default())
    }
}

/// What a request wants to do.
pub(crate) enum Ask<'a> {
    Operation(&'a Operation),
    /// Everything of these kinds, without limits to names or branches.
    Whole(&'a [Permission]),
}

impl Ask<'_> {
    pub fn check(&self, access: &Access) -> Result<()> {
        match self {
            Ask::Operation(operation) => access.allows(operation),
            Ask::Whole(permissions) => {
                permissions.iter().try_for_each(|permission| access.require(*permission, None))?;
                if access.branches.is_some() {
                    return Err(Error::PermissionDenied("this token allows some branches only".into()));
                }
                Ok(())
            }
        }
    }
}

/// A request whose sender is known and may enter the project. What it asks for is not checked yet.
#[derive(Clone)]
pub(crate) struct Entry {
    pub project: Arc<Project>,
    pub principal: String,
    pub access: Arc<Access>,
}

impl Entry {
    /// Check the request, and make the caller that the engine will check again.
    pub fn allow(&self, ask: &Ask<'_>) -> Result<Caller> {
        ask.check(&self.access)?;
        Ok(self.caller(self.access.scope()))
    }

    pub fn caller(&self, scope: Scope) -> Caller {
        Caller {
            principal: self.principal.clone(),
            store: self.project.store.clone(),
            scope: scope.into(),
            once: None,
        }
    }
}

pub(crate) fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers.get("authorization")?.to_str().ok()?.strip_prefix("Bearer ")
}

/// Scheme, host and port of an address.
fn origin_of(url: &str) -> Option<&str> {
    let (scheme, rest) = url.split_once("://")?;
    Some(&url[..scheme.len() + 3 + rest.find('/').unwrap_or(rest.len())])
}

/// The site of the page that sent a request, when it is another one. `url` is the address that the operator gave
/// this server.
pub(crate) fn foreign<'a>(headers: &'a HeaderMap, encrypted: bool, url: Option<&str>) -> Option<&'a str> {
    // A proxy that ends HTTPS may rewrite the host, but no page can choose what its browser says of the site.
    let site = headers.get("sec-fetch-site").map(|site| site.as_bytes());
    if site == Some(b"same-origin") {
        return None;
    }
    let Some(origin) = headers.get("origin") else {
        // Links and images have no origin. A browser still says that another page has them.
        return (!matches!(site, None | Some(b"none"))).then_some("another site");
    };
    let origin = origin.to_str().unwrap_or("null");
    let host = headers.get("host").and_then(|host| host.to_str().ok());
    let scheme = if encrypted { "https" } else { "http" };
    let own = origin.split_once("://").is_some_and(|(how, at)| how == scheme && Some(at) == host);
    (!own && url.and_then(origin_of) != Some(origin)).then_some(origin)
}

/// Whether the browser reached this machine under an address of its own. A website can point its own name
/// here, and its pages would then pass for ours.
fn own_name(headers: &HeaderMap, named: &tl_core::Set<String>) -> bool {
    let Some(host) = headers.get("host").and_then(|host| host.to_str().ok()) else { return false };
    let digits = |port: &str| port.bytes().all(|byte| byte.is_ascii_digit());
    let name = host.rsplit_once(':').filter(|(_, port)| digits(port)).map_or(host, |(name, _)| name);
    let address = name.trim_start_matches('[').trim_end_matches(']');
    address.parse::<IpAddr>().is_ok()
        || name.eq_ignore_ascii_case("localhost")
        || named.iter().any(|known| name.eq_ignore_ascii_case(known))
}

impl Server {
    /// Who sent a request, or nothing for a stranger.
    pub(crate) async fn identify(&self, headers: &HeaderMap, way: Way) -> Result<Option<Credential>> {
        let foreign = foreign(headers, way.encrypted, self.url.as_deref());
        let credential = match (headers.contains_key("authorization"), bearer(headers)) {
            (true, Some(secret)) => self.registry.admit(secret).await?,
            (true, None) => None,
            // Without a token only pages of this machine itself may enter, where the operator allows that.
            (false, _) => self.visitors.as_ref().and_then(|(access, hosts)| {
                let admitted = own_name(headers, hosts) && foreign.is_none();
                admitted.then(|| Credential {
                    principal: "visitor".into(),
                    project: None,
                    access: access.clone(),
                    objects: None,
                    visitor: true,
                })
            }),
        };
        let Some(credential) = credential else { return Ok(None) };
        if let Some(origin) = foreign
            && !credential.access.origins.contains(origin)
        {
            return Err(Error::PermissionDenied(format!("this token does not allow pages of {origin}")));
        }
        Ok(Some(credential))
    }

    /// Count a request of somebody who is known.
    pub(crate) fn admit(&self, credential: &Credential) -> Result<()> {
        self.meters.request(&credential.principal, credential.access.limits.requests_per_s)
    }

    /// The project of this name for a sender who has it, open or not.
    pub(crate) async fn find(
        self: &Arc<Self>,
        project: &str,
        headers: &HeaderMap,
        way: Way,
    ) -> std::result::Result<(Slot, Credential), Refusal> {
        let credential = self.identify(headers, way).await?.ok_or(Refusal::Unknown)?;
        // A token for objects only is no caller of the API.
        if credential.objects.is_some() {
            return Err(Refusal::Unknown);
        }
        // It counts before it can open anything.
        self.admit(&credential)?;
        let slot = self.reach(project, &credential).await?.ok_or(Refusal::Unknown)?.slot.clone();
        if matches!(slot, Slot::Open(_)) && self.removed(project) {
            return Err(crate::lifecycle::gone(project).into());
        }
        Ok((slot, credential))
    }
}

/// How much each token used lately. Each replica counts by itself.
#[derive(Default)]
pub(crate) struct Meters(Mutex<Used>);

#[derive(Default)]
struct Used {
    /// Requests of the current second.
    requests: Map<String, (Instant, u64)>,
    /// Bytes sent in the current minute.
    uploads: Map<String, (u64, u64)>,
    order: VecDeque<String>,
}

impl Meters {
    pub fn request(&self, principal: &str, limit: Option<u64>) -> Result<()> {
        let Some(limit) = limit else { return Ok(()) };
        let mut used = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        used.admit(principal);
        let (since, count) = used.requests.entry(principal.to_owned()).or_insert((now, 0));
        let passed = now.duration_since(*since).as_millis();
        if passed >= 1000 {
            (*since, *count) = (now, 0);
        } else if *count >= limit {
            return Err(Error::RateLimited(1000 - u64::try_from(passed).unwrap_or(999)));
        }
        *count += 1;
        Ok(())
    }

    /// Count bytes of an upload before anybody keeps them, or say when there is room.
    pub fn upload(&self, principal: &str, limit: Option<u64>, bytes: u64) -> Result<()> {
        let Some(limit) = limit else { return Ok(()) };
        if bytes > limit {
            return Err(invalid(format!("this token may upload up to {limit} bytes in a minute")));
        }
        let mut used = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let now = now_s();
        used.admit(principal);
        let (minute, sent) = used.uploads.entry(principal.to_owned()).or_insert((now / 60, 0));
        if *minute != now / 60 {
            (*minute, *sent) = (now / 60, 0);
        }
        if sent.saturating_add(bytes) > limit {
            return Err(Error::RateLimited((60 - now % 60) * 1000));
        }
        *sent += bytes;
        Ok(())
    }
}

impl Used {
    /// Make room for one more token by forgetting the one that came first.
    fn admit(&mut self, principal: &str) {
        if self.requests.contains_key(principal) || self.uploads.contains_key(principal) {
            return;
        }
        if self.order.len() >= METERS
            && let Some(oldest) = self.order.pop_front()
        {
            self.requests.remove(&oldest);
            self.uploads.remove(&oldest);
        }
        self.order.push_back(principal.to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        pairs.iter().map(|(name, value)| (name.parse().unwrap(), value.parse().unwrap())).collect()
    }

    #[test]
    fn a_name_that_points_here_is_not_ours() {
        let named = tl_core::Set::from(["tl.lan".to_owned()]);
        for host in ["127.0.0.1:80", "[::1]:80", "localhost", "tl.lan:8080"] {
            assert!(own_name(&headers(&[("host", host)]), &named), "{host}");
        }
        for host in ["evil.example", "localhost.evil.example:80", "tl.lan.evil"] {
            assert!(!own_name(&headers(&[("host", host)]), &named), "{host}");
        }
        assert!(!own_name(&headers(&[]), &named));
    }

    #[test]
    fn pages_of_other_sites_are_told_apart() {
        let at = |origin: &str, encrypted, url: Option<&str>| {
            foreign(&headers(&[("host", "a.com"), ("origin", origin)]), encrypted, url).map(str::to_owned)
        };
        assert_eq!((at("https://a.com", true, None), at("http://a.com", false, None)), (None, None));
        for (origin, encrypted) in [
            ("https://b.com", true),
            ("http://a.com", true),
            ("https://a.com", false),
            ("http://a.com:81", false),
        ] {
            assert_eq!(at(origin, encrypted, None).as_deref(), Some(origin));
        }
        // Behind a proxy that ends TLS only the operator knows the address.
        let url = Some("https://tl.example:8443/base");
        assert_eq!(at("https://tl.example:8443", false, url), None);
        assert!(at("https://tl.example", false, url).is_some());

        let site = |site: &str| foreign(&headers(&[("sec-fetch-site", site)]), true, None).is_some();
        assert!(site("cross-site") && site("same-site") && !site("same-origin") && !site("none"));
        assert_eq!(foreign(&headers(&[]), true, None), None, "no browser");
    }

    #[test]
    fn tokens_are_counted_apart_and_only_so_many_of_them() {
        let meters = Meters::default();
        meters.request("a", Some(1)).unwrap();
        assert!(matches!(meters.request("a", Some(1)), Err(Error::RateLimited(1..=1000))));
        meters.request("b", Some(1)).unwrap();
        assert!(matches!(meters.upload("a", Some(10), 11), Err(Error::Definition(_))), "not even the first");
        meters.upload("a", Some(10), 10).unwrap();
        assert!(matches!(meters.upload("a", Some(10), 1), Err(Error::RateLimited(_))));
        for i in 0..METERS * 2 {
            meters.request(&i.to_string(), Some(1)).unwrap();
        }
        let used = meters.0.lock().unwrap();
        assert_eq!((used.order.len(), used.requests.len(), used.uploads.len()), (METERS, METERS, 0));
    }
}
