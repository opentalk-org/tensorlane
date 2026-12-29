//! Values that are easy to lose between pages, and what a token may not do.
use super::*;

#[derive(serde::Serialize, serde::Deserialize)]
struct Hard {
    id: i64,
    f: Option<f64>,
    raw: File,
    big: i64,
}
#[derive(serde::Deserialize)]
struct Id {
    id: i64,
}

pub async fn pages_that_end_on_hard_values(Context { db, .. }: &Context) -> Checked {
    let hard = db.table("sdk.tlane:hard");
    let numbers = [f64::NAN, f64::NEG_INFINITY, f64::INFINITY, 1.5, 0.0, -0.0, 0.1, 0.0, -0.0, 0.1].map(Some);
    let numbers = numbers.into_iter().chain([None]);
    let rows: Vec<_> = (0i64..)
        .zip(numbers)
        .map(|(id, f)| Hard { id, f, raw: File::Inline(vec![id as u8, 255]), big: 9007199254740993 + id })
        .collect();
    hard.append(&rows).await?;
    for sort in ["f", "-f", "raw", "-raw", "big", "-big"] {
        let ask = |limit, after| Select {
            sort: Some(sort.into()),
            columns: Some(vec!["id".into()]),
            limit: Some(limit),
            after,
            ..Select::default()
        };
        let ids = |rows: Vec<Id>| rows.into_iter().map(|row| row.id).collect::<Vec<_>>();
        let whole = ids(hard.rows(ask(100, None)).await?.rows);
        let (mut pages, mut after) = (Vec::new(), None);
        loop {
            let page = hard.rows(ask(1, after)).await?;
            pages.extend(ids(page.rows));
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        same!((whole.len(), &pages), (11, &whole), "pages");
    }
    Ok(())
}

pub async fn what_is_refused(Context { db, connect, .. }: &Context) -> Checked {
    fails(db.untag("absent").await, Kind::NotFound, "a tag that does not exist")?;
    fails(db.table("sdk.tlane:result").trace(99, None).await, Kind::NotFound, "a row that does not exist")?;
    let echo = db.actor("sdk.tlane:echo");
    let mut values = echo.stream::<i64>("count", (1_000_000,)).await?;
    same!(values.next().await.ok_or("no value")??, 0, "the first value");
    drop(values);
    same!(echo.call::<i64>("add", (1,)).await?, 1, "values left early leave the actor usable");
    echo.close().await?;
    let slots = db.resources().await?.execution_slots;
    let idle: Vec<_> = (0..=slots).map(|_| db.actor("sdk.tlane:echo")).collect();
    for one in &idle {
        same!(one.call::<i64>("add", (1,)).await?, 1, "an idle handle makes room");
    }
    for one in &idle {
        one.close().await?;
    }
    let access = |allow: Value| serde_json::from_value(json!({ "allow": allow, "limits": {} }));
    let (_, secret) =
        db.tokens().create("sdk editor", None, access(json!({ "edit": ["sdk.tlane:clips"] }))?).await?;
    let editor = connect.clone().token(secret).open().await?;
    same!(editor.table("sdk.tlane:clips").append(&[clip(90, "edited")]).await?.rows, 1, "a token that edits");
    let (_, secret) = db.tokens().create("sdk viewer", None, access(json!({ "read": null }))?).await?;
    let reader = connect.clone().token(secret).open().await?;
    let upload = reader.files().put(vec![0; 30_000_000]).await;
    fails(upload, Kind::PermissionDenied, "a large upload that is not allowed")?;
    Ok(())
}
