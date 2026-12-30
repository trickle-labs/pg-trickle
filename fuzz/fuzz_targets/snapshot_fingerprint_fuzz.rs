// FUZZ-9 (v0.80.0): P-5 — DVM snapshot fingerprint classifier stability fuzz.
//
// Exercise the backend-independent classifiers under arbitrary SQL strings:
// no panic, deterministic results, and no match for known-safe queries.
// The CASE/IN classifier (DVM-1) now uses PostgreSQL's raw parser and must
// run inside a backend. Its canonical and negative regressions live in
// src/refresh/mod.rs as pg_test cases, not in this standalone fuzz binary.
//
// Run locally:
//   cargo +nightly fuzz run snapshot_fingerprint_fuzz -- -max_total_time=60

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(s) = std::str::from_utf8(data) else {
        return;
    };

    let correlated = pg_trickle::fuzz_pub::refresh_classify_correlated_subquery_pub(s);
    let uncertain = pg_trickle::fuzz_pub::refresh_classify_case_aggregate_subquery_uncertain_pub(s);
    let correlated2 = pg_trickle::fuzz_pub::refresh_classify_correlated_subquery_pub(s);
    let uncertain2 = pg_trickle::fuzz_pub::refresh_classify_case_aggregate_subquery_uncertain_pub(s);

    assert_eq!(correlated, correlated2, "classify_correlated must be deterministic");
    assert_eq!(uncertain, uncertain2, "classify_uncertain must be deterministic");

    let safe_queries: &[&str] = &[
        "SELECT id, amount FROM orders",
        "SELECT id, name FROM customers WHERE status = 'ACTIVE'",
        "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id",
        "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id",
    ];
    for safe in safe_queries {
        let correlated = pg_trickle::fuzz_pub::refresh_classify_correlated_subquery_pub(safe);
        let uncertain =
            pg_trickle::fuzz_pub::refresh_classify_case_aggregate_subquery_uncertain_pub(safe);
        assert!(!correlated, "safe query triggered classify_correlated: {safe}");
        assert!(!uncertain, "safe query triggered classify_uncertain: {safe}");
    }

    // A canonical DVM-1 query must still not match DVM-2.
    let q12_canonical = "SELECT SUM(CASE WHEN col IN ('A','B') THEN 1 ELSE 0 END) FROM t";
    assert!(
        !pg_trickle::fuzz_pub::refresh_classify_correlated_subquery_pub(q12_canonical),
        "q12 canonical must NOT trigger classify_correlated"
    );
});
