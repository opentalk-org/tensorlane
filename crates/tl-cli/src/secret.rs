use std::io::{IsTerminal, Read};
use tl_api::Secrets;
use tl_core::{Result, invalid};

#[derive(clap::Subcommand)]
pub enum Secret {
    Set { name: String },
    Ls,
    Rm { name: String },
}

impl Secret {
    pub fn run(
        self,
        store: Option<String>,
        json: bool,
        local: impl FnOnce(&str, &str, Option<&str>) -> Result<Vec<String>>,
    ) -> Result<u8> {
        let (action, name, value) = match self {
            Self::Set { name } => {
                let mut text = String::new();
                let input = std::io::stdin();
                if input.is_terminal() {
                    return Err(invalid("pipe a secret on stdin to avoid terminal echo"));
                }
                input.take(16385).read_to_string(&mut text).map_err(|_| invalid("expected UTF-8 secret"))?;
                if text.len() > 16384 {
                    return Err(invalid("secret exceeds 16 KiB"));
                }
                ("set", name, Some(text))
            }
            Self::Rm { name } => ("rm", name, None),
            Self::Ls => ("ls", String::new(), None),
        };
        let (store, _, _) = crate::client::selected(store, None)?;
        let names =
            if store.to_str().is_some_and(|store| store.contains(':')) {
                let request = match value {
                    Some(value) => Secrets::Set { name, value },
                    None if action == "rm" => Secrets::Remove { name },
                    None => Secrets::List,
                };
                let store = store.into_os_string().into_string().map_err(|_| invalid("invalid store"))?;
                crate::client::local(Some(store), None, |session, _| async move {
                    session.secrets(request).await
                })?
            } else {
                local(action, &name, value.as_deref())?
            };
        crate::tools::emit(|out| {
            if json {
                writeln!(out, "{}", serde_json::json!(names))
            } else {
                for name in names {
                    writeln!(out, "{name}")?;
                }
                Ok(())
            }
        })?;
        Ok(0)
    }
}
