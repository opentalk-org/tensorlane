//! Apps that `tl.toml` declares.
use std::{net::IpAddr, sync::Arc};

use tl_api::{GatewayConfig, SchemaApp};
use tl_app::{LocalAppLaunch, run_local_app};
use tl_core::{Error, Result, repo_path};
use tl_lang::Manifest;

use crate::{
    LocalHost,
    args::GatewayArgs,
    output::either_with,
    settings::{Selected, environment},
};

pub(crate) fn declared(manifest: &Manifest) -> Vec<SchemaApp> {
    let app = |(name, app): (&String, &tl_lang::AppConfig)| SchemaApp {
        name: name.clone(),
        entry: app.entry.clone(),
        read: app.read.clone(),
        write: app.write.clone(),
        actors: app.actors.clone(),
        secrets: app.secrets.clone(),
        allowed_origins: app.allowed_origins.clone(),
    };
    manifest.app.iter().map(app).collect()
}

pub(crate) fn list(selected: &Selected, json: bool) -> Result<u8> {
    let apps = declared(&crate::settings::manifest(&selected.root)?);
    either_with(json, &apps, |out| {
        if apps.is_empty() {
            return writeln!(out, "No apps declared in tl.toml.");
        }
        for app in &apps {
            let entry = app.entry.as_deref().unwrap_or("-");
            write!(out, "{}  entry={entry}  read={}  write={}", app.name, app.read.len(), app.write.len())?;
            writeln!(out, "  actors={}  secrets={}", app.actors.len(), app.secrets.len())?;
        }
        Ok(())
    })
}

/// Where an app listens, and when it stops.
pub(crate) struct Listen {
    pub host: IpAddr,
    pub port: Option<u16>,
    pub until_stdin_closes: bool,
    pub gateways: GatewayConfig,
}

/// The gateways that an app is started with: those of the flags, and otherwise of the environment. An empty value is
/// none in both.
pub(crate) fn gateways(flags: GatewayArgs) -> Result<GatewayConfig> {
    let set = |key| Ok::<_, Error>(environment(key)?.filter(|value| !value.is_empty()));
    let or = |flag: Option<String>, key| flag.map_or_else(|| set(key), |flag| Ok(Some(flag)));
    let GatewayArgs { sql, metrics, otlp } = flags;
    let config = GatewayConfig {
        sql: or(sql.map(|listen| listen.to_string()), "TL_SQL_WIRE_LISTEN")?,
        metrics: or(metrics.map(|listen| listen.to_string()), "TL_METRICS_LISTEN")?,
        otlp: or(otlp.filter(|url| !url.is_empty()), "TL_OTLP_ENDPOINT")?,
        token: None,
    };
    // A token without a gateway asks for nothing. It has no flag, since others see those of a process.
    let token = if config == GatewayConfig::default() { None } else { set("TL_GATEWAY_TOKEN")? };
    Ok(GatewayConfig { token, ..config })
}

pub(crate) async fn run(
    selected: &Selected,
    host: &Arc<dyn LocalHost>,
    name: String,
    listen: Listen,
    json: bool,
) -> Result<u8> {
    let project = selected.local("tl app run")?;
    let apps = declared(&crate::settings::manifest(&selected.root)?);
    let app = apps.into_iter().find(|app| app.name == name);
    let app = app.ok_or_else(|| Error::NotFound(format!("app `{name}` is not declared in tl.toml")))?;
    let entry = app.entry.as_deref().map(repo_path).transpose()?.map(|path| project.root.join(path));
    let launch = LocalAppLaunch {
        access: app.access(),
        name,
        root: project.root.clone(),
        branch: project.branch.clone(),
        entry,
        host: listen.host,
        port: listen.port,
        until_stdin_closes: listen.until_stdin_closes,
        gateways: listen.gateways,
        json,
    };
    run_local_app(launch, |request| host.attach_app(&project, request)).await
}
