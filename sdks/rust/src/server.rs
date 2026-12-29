//! What spans projects: the list of a hosted server, and for a window over a
//! folder of them (`tl ui --scan`) also search, dependencies and its open tabs.
use crate::{
    Project,
    connect::{client, env, trimmed},
    error::{Error, Kind, Result},
    wire::{Place, READ, Wire, missing},
};
use futures::future::BoxFuture;
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::sync::Arc;

pub struct Server {
    http: Client,
    address: String,
    tokens: Vec<Option<String>>,
    wires: Vec<Wire>,
}

/// `address` is that of the server or window, without a project. A token opens
/// one project of a hosted server. `ca` is a certificate as PEM or DER.
pub fn server(address: &str, tokens: &[&str], ca: Option<&[u8]>) -> Result<Server> {
    let mut known: Vec<_> = tokens.iter().map(|token| Some((*token).to_owned())).collect();
    if known.is_empty() {
        known.push(env("TL_TOKEN"));
    }
    with(address, known, ca)
}

/// The same for whoever enters without a token. `TL_TOKEN` is not read, and no request carries a token.
pub fn anonymous(address: &str, ca: Option<&[u8]>) -> Result<Server> {
    with(address, vec![None], ca)
}

fn with(address: &str, tokens: Vec<Option<String>>, ca: Option<&[u8]>) -> Result<Server> {
    let scheme = address.split_once("://").map_or("", |(scheme, _)| scheme);
    if !["http", "https"].iter().any(|known| scheme.eq_ignore_ascii_case(known)) {
        return Err(Error::new(Kind::Definition, "which server? expected https://host"));
    }
    let (http, address) = (client(ca)?, trimmed(address));
    let mut server = Server { http, address, tokens, wires: Vec::new() };
    server.wires = server.tokens.iter().map(|token| server.wire("projects", token.clone())).collect();
    Ok(server)
}

impl Server {
    fn wire(&self, project: &str, token: Option<String>) -> Wire {
        let (http, url, project) = (self.http.clone(), self.address.clone(), project.to_owned());
        Wire::new(move || {
            let (http, url) = (http.clone(), Some(url.clone()));
            let place = Place::new(http, url, project.clone(), token.clone(), None);
            Box::pin(async { place })
        })
    }
    async fn ask<T: DeserializeOwned>(&self, wire: &Wire, route: &str, body: Value) -> Result<T> {
        wire.send(route, body.to_string(), READ).await?.whole().await
    }
    /// Await it, after `.fingerprints()` to compare checkouts too.
    pub fn projects(&self) -> Projects<'_> {
        Projects { server: self, fingerprints: Vec::new() }
    }
    /// With several tokens, the first that this project takes opens it.
    pub async fn project(&self, name: &str) -> Result<Project> {
        let with = |token: &Option<String>| Project {
            wire: Arc::new(self.wire(name, token.clone())),
            branch: None,
            commit: None,
        };
        let (last, others) = self.tokens.split_last().ok_or_else(|| missing("a token"))?;
        for token in others {
            let project = with(token);
            match project.permissions().await {
                Ok(_) => return Ok(project),
                Err(error) if matches!(error.kind, Kind::PermissionDenied | Kind::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(with(last))
    }
    /// Tables, columns and operations by name. `pending` projects are not indexed yet: ask again.
    pub async fn search(&self, query: &str) -> Result<Value> {
        self.ask(&self.wires[0], "search", json!({ "query": query })).await
    }
    pub async fn dependencies(&self) -> Result<Value> {
        self.ask(&self.wires[0], "dependencies", json!({})).await
    }
    /// What the checkout of `project` would recompute in the projects that use it.
    pub async fn impact(&self, project: &str) -> Result<Value> {
        self.ask(&self.wires[0], "impact", json!({ "project": project })).await
    }

    pub fn screen(&self) -> Screen<'_> {
        Screen(self)
    }
}

/// `Server::projects` before it is asked.
#[must_use = "nothing is asked before it is awaited"]
pub struct Projects<'a> {
    server: &'a Server,
    fingerprints: Vec<String>,
}

impl<'a> Projects<'a> {
    /// The projects whose checkout to compare with an earlier plan.
    pub fn fingerprints(mut self, projects: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.fingerprints = projects.into_iter().map(Into::into).collect();
        self
    }
    async fn ask(self) -> Result<Vec<Value>> {
        let mut all = Vec::new();
        for wire in &self.server.wires {
            let ask = json!({ "fingerprints": self.fingerprints });
            let mut answer: Value = self.server.ask(wire, "", ask).await?;
            all.extend(serde_json::from_value::<Vec<Value>>(answer["projects"].take())?);
        }
        Ok(all)
    }
}

impl<'a> IntoFuture for Projects<'a> {
    type Output = Result<Vec<Value>>;
    type IntoFuture = BoxFuture<'a, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.ask())
    }
}

/// The open Workbench tabs of a window.
pub struct Screen<'a>(&'a Server);

impl Screen<'_> {
    /// One request to the window itself. The routes are `tabs`, `ask` and `page`.
    pub async fn window(&self, route: &str, body: impl ToString) -> Result<Value> {
        let place = self.0.wires[0].place().await?;
        let content = if route == "page" { "text/html; charset=utf-8" } else { "application/json" };
        let request = place.http.post(format!("{}/screen/{route}", self.0.address));
        let request = place.authorize(request).header("Content-Type", content).body(body.to_string());
        // Nothing happened where nobody took the connection.
        let lost = |error: reqwest::Error| Error::lost(format!("no answer: {error}"), !error.is_connect());
        let answer = request.send().await.map_err(lost)?;
        let status = answer.status();
        let pause = answer.headers().get("Retry-After").and_then(|after| after.to_str().ok()?.parse().ok());
        let text = answer.text().await.map_err(lost)?;
        if status.is_success() {
            return Ok(serde_json::from_str(&text)?);
        }
        let said = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|value| Some(value["error"].as_str()?.to_owned()));
        let kind = match status.as_u16() {
            400 => Kind::Definition,
            401 | 403 => Kind::PermissionDenied,
            404 => Kind::NotFound,
            429 => Kind::RateLimited,
            _ => Kind::Execution,
        };
        let unknown = match (kind, text.is_empty()) {
            (Kind::NotFound, true) => "only `tl ui` has open tabs".into(),
            (_, true) => format!("the window answered {status}"),
            _ => text,
        };
        let retry_after_ms = pause.map(|seconds: u64| seconds.saturating_mul(1000));
        Err(Error { retry_after_ms, ..Error::new(kind, said.unwrap_or(unknown)) })
    }
    /// The one used last first.
    pub async fn tabs(&self) -> Result<Vec<Value>> {
        let mut tabs: Vec<Value> =
            serde_json::from_value(self.window("tabs", json!({})).await?["tabs"].take())?;
        tabs.sort_by(|a, b| {
            a["focused_s"]
                .as_f64()
                .unwrap_or(f64::MAX)
                .total_cmp(&b["focused_s"].as_f64().unwrap_or(f64::MAX))
        });
        Ok(tabs)
    }
    async fn tell(&self, tab: Option<&str>, ask: Value, wait_ms: u32) -> Result<Value> {
        let tab = match tab {
            Some(tab) => tab.to_owned(),
            None => {
                let used = self.tabs().await?.first().and_then(|tab| Some(tab["tab"].as_str()?.to_owned()));
                used.ok_or_else(|| Error::new(Kind::NotFound, "no Workbench tab is open"))?
            }
        };
        let mut answers =
            self.window("ask", json!({ "tabs": [tab], "ask": ask, "wait_ms": wait_ms })).await?;
        let answer = answers["answers"][&tab].take();
        match answer["error"].as_str() {
            Some(error) => Err(Error::new(Kind::Execution, error)),
            None => Ok(answer),
        }
    }
    /// What a tab shows. `full` adds the visible rows and text.
    pub async fn state(&self, tab: Option<&str>, full: bool) -> Result<Value> {
        self.tell(tab, json!({ "kind": "state", "full": full }), 5000).await
    }
    /// Open a table, file or operation, as `tl ui show` does. `options` holds its other options.
    pub async fn show(&self, target: Option<&str>, tab: Option<&str>, options: Value) -> Result<Value> {
        let mut ask = json!({ "kind": "show" });
        if let Some(target) = target {
            ask["target"] = target.into();
        }
        for (name, value) in options.as_object().into_iter().flatten() {
            ask[name] = value.clone();
        }
        self.tell(tab, ask, 25000).await
    }
}
