use super::*;
use crate::ast::Span;
use crate::sql_arrow::{arrow_to_tlane, strip_optional, tlane_to_arrow};
use arrow_schema::DataType;

fn int_arg(name: &str, v: i64) -> Arg {
    Arg { name: Some(name.into()), value: Expr::Lit(Lit::Int(v), Span::default()), span: Span::default() }
}

#[test]
fn substitute_sql_params_respects_tokens_literals_comments_and_boundaries() {
    let params = vec![int_arg("seed", 42)];
    let sql = "SELECT '', :seed, 'literal :seed', 'it''s :seed', \":seed\", :seed_offset, x::seed -- :seed\n/* :seed */ FROM t WHERE k = :seed";
    let vars = BTreeMap::new();
    let got = substitute_sql_params(sql, &params, &vars);
    let want = "SELECT '', 42, 'literal :seed', 'it''s :seed', \":seed\", :seed_offset, x::seed -- :seed\n/* :seed */ FROM t WHERE k = 42";
    assert_eq!(got, want);

    let both = vec![int_arg("seed", 42), int_arg("seed_offset", 7)];
    assert_eq!(substitute_sql_params("SELECT :seed + :seed_offset", &both, &vars), "SELECT 42 + 7");
}

#[test]
fn sql_types_fidelity_and_tvar_params() {
    let recs = BTreeMap::new();
    assert_eq!(
        tlane_to_arrow("timestamp", &recs, 0),
        (DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), false)
    );
    assert_eq!(tlane_to_arrow("date", &recs, 0), (DataType::Date32, false));
    assert_eq!(strip_optional("NotRequired[str]"), ("str", true));
    assert_eq!(strip_optional("NotRequired[int | None]"), ("int", true));
    assert!(matches!(tlane_to_arrow("List[str]", &recs, 0).0, DataType::List(_)));
    assert!(matches!(tlane_to_arrow("Dict[str, int]", &recs, 0).0, DataType::Map(_, false)));

    let sn = HashMap::new();
    assert_eq!(
        arrow_to_tlane(&DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), false, &sn),
        "timestamp"
    );
    assert_eq!(arrow_to_tlane(&DataType::Date32, false, &sn), "date");
    assert_eq!(arrow_to_tlane(&DataType::Date64, true, &sn), "date?");
    assert_eq!(arrow_to_tlane(&DataType::Decimal128(10, 2), false, &sn), "float");

    let vars = BTreeMap::from([("min_score".to_string(), Expr::Lit(Lit::Float(0.75), Span::default()))]);
    let params = vec![Arg {
        name: Some("thresh".into()),
        value: Expr::Ident("min_score".into(), Span::default()),
        span: Span::default(),
    }];
    assert_eq!(
        substitute_sql_params("SELECT * FROM t WHERE s >= :thresh", &params, &vars),
        "SELECT * FROM t WHERE s >= 0.75"
    );
}
