//! `tl ui tabs|state|show|link`: see and control the Workbench tabs people
//! have open. The tabs answer through the window's own `/screen/` routes, so
//! no command here opens a store or starts an owner.
mod hub;
mod people;
mod print;
mod show;
#[cfg(test)]
mod tests;

use clap::{Args, Subcommand};
use futures_util::future::try_join_all;
use hub::Hub;
pub use hub::{Announced, announce};
use people::{Link, Pick, Tab};
use serde_json::{Value, json};
use show::Show;
use tl_core::{Result, invalid, runtime};

use crate::output::emit;

/// How long a tab may take to describe itself, and to load a page first.
const STATE_MS: u64 = 5_000;
const SHOW_MS: u64 = 25_000;

#[derive(Subcommand)]
pub enum ScreenCommand {
    /// List the open Workbench tabs and who has them open.
    Tabs(Who),
    /// Describe what is on the screen: page, run, tables, rows, selection and errors.
    State {
        #[command(flatten)]
        who: Who,
        /// This tab instead of the one used last. IDs come from `tl ui tabs`.
        #[arg(long, value_name = "ID", conflicts_with_all = ["person", "all"])]
        tab: Option<String>,
        /// Add the visible rows and text.
        #[arg(long)]
        full: bool,
    },
    /// Open something in the Workbench tab a person used last.
    Show(Box<Show>),
    /// Remember whose tabs these commands use; without a name, print it.
    Link {
        #[arg(value_name = "NAME", conflicts_with = "all")]
        person: Option<String>,
        /// Use everyone's tabs.
        #[arg(long)]
        all: bool,
        /// The address of a `tl ui` on another machine.
        #[arg(long)]
        url: Option<String>,
    },
}

#[derive(Args, Default)]
pub struct Who {
    /// The person whose tabs to use, instead of the linked one (or TL_UI_AS).
    #[arg(long = "as", value_name = "NAME")]
    person: Option<String>,
    /// Everyone's tabs.
    #[arg(long, conflicts_with = "person")]
    all: bool,
    /// The address of a `tl ui` on another machine.
    #[arg(long)]
    url: Option<String>,
}

/// Run one command. `branch` is the global `--branch`.
pub(crate) async fn run(command: ScreenCommand, branch: Option<&str>, as_json: bool) -> Result<u8> {
    match command {
        ScreenCommand::Tabs(who) => {
            let (pick, url) = choice(who, None)?;
            let hubs = hub::open(url.as_deref()).await?;
            let open = hub::tabs(&hubs);
            let others = !open.is_empty();
            let tabs = people::listed(open, &pick);
            match &pick {
                Pick::As(name) if tabs.is_empty() && others => absent(name, as_json),
                _ if tabs.is_empty() => nothing_open(&hubs, None, as_json),
                _ if as_json => {
                    print::json(&json!({ "tabs": tabs.iter().map(|t| &t.about).collect::<Vec<_>>() }))
                }
                _ => print::tabs(&tabs),
            }
        }
        ScreenCommand::State { who, tab, full } => {
            let (pick, url) = choice(who, tab)?;
            let hubs = hub::open(url.as_deref()).await?;
            let tabs = hub::tabs(&hubs);
            if tabs.is_empty() {
                return nothing_open(&hubs, None, as_json);
            }
            let tabs = people::choose(tabs, &pick)?;
            let ask = json!({ "kind": "state", "full": full });
            let asks = vec![ask; tabs.len()];
            report(&hubs, &tabs, asks, STATE_MS, as_json).await
        }
        ScreenCommand::Show(mut show) => {
            let mut ask = show.request(branch)?;
            let page = show.html()?;
            let (pick, url) = choice(std::mem::take(&mut show.who), show.tab.take())?;
            let hubs = hub::open(url.as_deref()).await?;
            if let Some((title, _)) = &page {
                ask.remove("target");
                ask.insert("title".into(), json!(title));
            }
            let (root, target) = show.place(&std::env::current_dir().map_err(runtime)?);
            if page.is_none()
                && let Some(target) = target
            {
                ask.insert("target".into(), json!(target));
            }
            let request = async |hub: &Hub| {
                let mut ask = ask.clone();
                if let Some(project) = show.project.clone().or_else(|| hub.project(root.as_ref()?)) {
                    ask.insert("project".into(), json!(project));
                }
                if let Some((_, html)) = &page {
                    ask.insert("html".into(), hub.post("page", html).await?["page"].clone());
                }
                Ok::<_, tl_core::Error>(Value::Object(ask))
            };
            let tabs = hub::tabs(&hubs);
            if tabs.is_empty() {
                let ask = match hubs.first() {
                    Some(hub) => Some(request(hub).await?),
                    None => None,
                };
                return nothing_open(&hubs, ask, as_json);
            }
            let tabs = people::choose(tabs, &pick)?;
            let asks = try_join_all(tabs.iter().map(|tab| request(&hubs[tab.hub]))).await?;
            report(&hubs, &tabs, asks, SHOW_MS, as_json).await
        }
        ScreenCommand::Link { person: None, all: false, url: None } => {
            let link = Link::read()?;
            let text = link.as_ref().map_or_else(|| "Not linked".into(), Link::describe);
            if as_json { print::json(&json!(link)) } else { print::line(&text) }
        }
        ScreenCommand::Link { person, all, url } => {
            let link = Link { person, all, url };
            link.write()?;
            // Saved either way: the person may open a tab later.
            let hubs = hub::open(link.url.as_deref()).await.unwrap_or_default();
            let tabs = people::listed(hub::tabs(&hubs), &link.pick());
            if as_json {
                return print::json(&json!(link));
            }
            print::line(&match tabs.len() {
                0 => format!("{}, who has no open tab now", link.describe()),
                1 => format!("{}, 1 open tab", link.describe()),
                n => format!("{}, {n} open tabs", link.describe()),
            })
        }
    }
}

/// Whose tabs, and where: flags, then `TL_UI_AS`, then `tl ui link`.
fn choice(who: Who, tab: Option<String>) -> Result<(Pick, Option<String>)> {
    let link = Link::read()?;
    let url = who.url.or_else(|| link.as_ref()?.url.clone());
    let named = || std::env::var("TL_UI_AS").ok().filter(|name| !name.trim().is_empty()).map(Pick::As);
    let pick = match (tab, who.person, who.all) {
        (Some(tab), ..) => Pick::Tab(tab),
        (None, Some(person), _) => Pick::As(person),
        (None, None, true) => Pick::All,
        _ => named().or_else(|| Some(link?.pick())).unwrap_or(Pick::Only),
    };
    Ok((pick, url))
}

/// The person is not here, though others are.
fn absent(name: &str, as_json: bool) -> Result<u8> {
    if as_json {
        print::json(&json!({ "error": format!("{name} has no open Workbench tab"), "tabs": [] }))?;
    } else {
        print::line(&format!("{name} has no open Workbench tab. `tl ui tabs --all` lists those of others"))?;
    }
    Ok(1)
}

/// No tab can be reached: say where to open one, at the thing to show. This
/// is an answer rather than an error, whose URLs would be redacted.
fn nothing_open(hubs: &[Hub], ask: Option<Value>, as_json: bool) -> Result<u8> {
    let Some(hub) = hubs.first() else {
        return Err(invalid(
            "no `tl ui` is running on this machine; start one, or pass --url for another machine",
        ));
    };
    let link = ask.map_or_else(|| hub.address(), |ask| hub.link(&ask));
    if as_json {
        print::json(&json!({ "error": "no Workbench tab is open", "link": link, "tabs": [] }))?;
    } else {
        print::line(&format!("No Workbench tab is open. Open {link}"))?;
    }
    Ok(1)
}

/// Ask each tab its question, print every answer, and fail when a tab could not comply.
async fn report(hubs: &[Hub], tabs: &[Tab], asks: Vec<Value>, wait_ms: u64, as_json: bool) -> Result<u8> {
    let asked = tabs.iter().zip(asks).map(async |(tab, ask)| {
        let body = json!({ "tabs": [tab.id], "ask": ask, "wait_ms": wait_ms });
        let mut found = hubs[tab.hub].post("ask", &body.to_string()).await?;
        let mut answer = match found["answers"][&tab.id].take() {
            Value::Object(answer) => answer,
            _ => return Err(runtime("unexpected Workbench answer")),
        };
        // A tab that cannot answer now is still known by its last report.
        for (key, value) in &tab.about {
            answer.entry(key.clone()).or_insert_with(|| value.clone());
        }
        Ok(Value::Object(answer))
    });
    let mut answers = try_join_all(asked).await?;
    let failed = answers.iter().any(|a| a.get("error").is_some());
    if as_json {
        print::json(&if answers.len() == 1 { answers.remove(0) } else { json!({ "tabs": answers }) })?;
    } else {
        let texts: Vec<_> = answers.iter().map(print::describe).collect();
        emit(|out| out.write_all(texts.join("\n").as_bytes()))?;
    }
    Ok(u8::from(failed))
}
