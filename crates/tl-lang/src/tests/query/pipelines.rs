//! SQL shapes copied from testing_pipelines: repeated slots, CTE joins,
//! derived window filters, window frames, constants and unqualified joins.
use super::{Map, Result, bindings_only, lower, port, spec};

// Slot order follows first reference. Compare membership only here.
fn sorted(columns: &[String]) -> Vec<&str> {
    let mut names: Vec<_> = columns.iter().map(String::as_str).collect();
    names.sort_unstable();
    names
}

fn tables() -> Map<String, tl_graph::PortRef> {
    Map::from([
        ("trades".to_owned(), port("trades", "id buyer_id seller_id notional_cents currency")),
        ("fx_rates".to_owned(), port("fx", "id usd_rate_bps")),
        (
            "all_postings".to_owned(),
            port("postings", "id account_id currency signed_usd_cents abs_usd_cents"),
        ),
        ("pages".to_owned(), port("pages", "id norm_url domain content_hash score")),
        ("risk".to_owned(), port("risk", "id score")),
        ("initial_orders".to_owned(), port("orders", "id merchant")),
        ("rl_prompts".to_owned(), port("prompts", "id prompt difficulty")),
        ("rollouts".to_owned(), port("rollouts", "id prompt_id reward")),
    ])
}

fn view(query: &str, constants: &[(usize, &str)]) -> Result<tl_graph::OpNode> {
    let constants = constants.iter().map(|(i, v)| (*i, (*v).to_owned())).collect();
    lower(query, &tables(), &constants, &bindings_only)
}

#[test]
fn clearing_self_join_binds_each_occurrence_to_its_own_slot() -> Result<()> {
    let node = view(
        "SELECT t1.id || '__' || t2.id AS id, t1.id AS trade_a, t2.id AS trade_b,
         (t1.notional_cents * fx1.usd_rate_bps) / 10000 + (t2.notional_cents * fx2.usd_rate_bps) / 10000 AS c
         FROM ${trades} t1 INNER JOIN ${trades} t2 ON t1.buyer_id = t2.seller_id
         AND t1.seller_id = t2.buyer_id AND t1.id < t2.id
         INNER JOIN ${fx_rates} fx1 ON t1.currency = fx1.id INNER JOIN ${fx_rates} fx2 ON t2.currency = fx2.id",
        &[],
    )?;
    let columns = &spec(&node).columns;
    assert_eq!(columns.len(), 4);
    assert_eq!(sorted(&columns[0]), ["buyer_id", "currency", "id", "notional_cents", "seller_id"]);
    assert_eq!(sorted(&columns[1]), sorted(&columns[0]));
    assert_eq!(sorted(&columns[2]), ["id", "usd_rate_bps"]);
    assert_eq!(sorted(&columns[3]), ["id", "usd_rate_bps"]);
    Ok(())
}

#[test]
fn ctes_windows_frames_and_constants_lower() -> Result<()> {
    let ranked = view(
        "WITH base AS (SELECT id, account_id, signed_usd_cents, abs_usd_cents FROM ${all_postings})
         SELECT id, account_id, ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY abs_usd_cents DESC, id ASC) AS r,
         SUM(signed_usd_cents) OVER (PARTITION BY account_id ORDER BY id ASC
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running FROM base",
        &[],
    )?;
    assert!(spec(&ranked).incremental, "partitioned windows stay incremental");
    let filtered = view(
        "SELECT id, account_id FROM ${all_postings} WHERE abs_usd_cents >= ${min} AND currency = ${ccy}",
        &[(1, "1000"), (2, "\"USD\"")],
    )?;
    assert!(spec(&filtered).query.contains("1000") && spec(&filtered).query.contains("'USD'"));
    let deduped = view(
        "SELECT id, norm_url FROM (SELECT id, norm_url, ROW_NUMBER() OVER
         (PARTITION BY content_hash ORDER BY id) AS rn FROM ${pages}) ranked WHERE rn=1",
        &[],
    )?;
    assert_eq!(sorted(&spec(&deduped).columns[0]), ["content_hash", "id", "norm_url"]);
    Ok(())
}

#[test]
fn unqualified_join_columns_and_left_join_groups_lower() -> Result<()> {
    let merchants = view(
        "SELECT merchant, COUNT(*) AS n_orders, ROUND(AVG(score), 2) AS avg_score FROM ${risk} scores
         JOIN ${initial_orders} source ON scores.id = source.id GROUP BY merchant ORDER BY avg_score DESC, merchant",
        &[],
    )?;
    assert_eq!(sorted(&spec(&merchants).columns[0]), ["id", "score"]);
    assert_eq!(sorted(&spec(&merchants).columns[1]), ["id", "merchant"]);
    let prompts = view(
        "SELECT prompts.id, prompts.prompt, coalesce(avg(rollout.reward), 0.0) AS avg_reward
         FROM ${rl_prompts} prompts LEFT JOIN ${rollouts} rollout ON prompts.id = rollout.prompt_id
         GROUP BY prompts.id, prompts.prompt HAVING coalesce(avg(rollout.reward), 0.0) < 0.85 ORDER BY prompts.id",
        &[],
    )?;
    assert_eq!(spec(&prompts).columns.len(), 2);
    Ok(())
}

#[test]
fn all_volatile_and_runtime_functions_mark_sql_volatile() -> Result<()> {
    for expr in [
        "random()",
        "rand()",
        "uuid()",
        "gen_random_uuid()",
        "uuid_generate_v4()",
        "now()",
        "current_timestamp()",
        "CURRENT_TIMESTAMP",
        "current_date()",
        "CURRENT_DATE",
        "current_time()",
        "CURRENT_TIME",
        "clock_timestamp()",
        "statement_timestamp()",
        "transaction_timestamp()",
        "localtime()",
        "localtimestamp()",
        "timeofday()",
        "version()",
    ] {
        let q = format!("SELECT id, {expr} AS v FROM ${{risk}}");
        let node = view(&q, &[])?;
        let s = spec(&node);
        assert!(s.volatile, "expected volatile=true for {expr}");
        assert!(!s.incremental, "expected incremental=false for {expr}");
    }
    Ok(())
}
