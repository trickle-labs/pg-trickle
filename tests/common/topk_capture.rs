//! Compare the raw event bag before a child refresh can mask it with a FULL fallback.

use crate::e2e::E2eDb;
use std::time::Duration;

async fn refresh_winners(db: &E2eDb, id: i64, scheduled: bool, reject: bool) {
    let previous: i64 = db
        .query_scalar(&format!(
            "SELECT COALESCE(max(refresh_id), 0) FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = {id}"
        ))
        .await;
    if scheduled {
        // Make just the producer due. Keep the consumer behind until we inspect the events.
        db.execute(&format!(
            "UPDATE pgtrickle.pgt_stream_tables SET last_refresh_at = now() - interval '2 days' \
             WHERE pgt_id = {id}"
        ))
        .await;
        db.execute("SELECT pgtrickle.resume_scheduler(ARRAY['winners'])")
            .await;
        let settled = format!(
            "SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_refresh_history \
             WHERE pgt_id = {id} AND refresh_id > {previous} AND initiated_by = 'SCHEDULER' \
             AND status IN ('COMPLETED', 'FAILED'))"
        );
        assert!(
            db.wait_for_condition(
                "scheduled TopK refresh",
                &settled,
                Duration::from_secs(60),
                Duration::from_millis(50),
            )
            .await
        );
        db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['winners'])")
            .await;
    } else if reject {
        let error = db
            .try_execute("SELECT pgtrickle.refresh_stream_table('winners')")
            .await
            .expect_err("publishing the new winner must fail");
        assert!(error.to_string().contains("reject_winner"), "{error}");
        return;
    } else {
        db.refresh_st("winners").await;
    }

    let outcome: String = db
        .query_scalar(&format!(
            "SELECT CASE WHEN status = 'FAILED' THEN error_message ELSE merge_strategy_used END \
             FROM pgtrickle.pgt_refresh_history WHERE pgt_id = {id} AND refresh_id > {previous} \
             AND status IN ('COMPLETED', 'FAILED') ORDER BY refresh_id LIMIT 1"
        ))
        .await;
    if reject {
        assert!(outcome.contains("reject_winner"), "{outcome}");
    } else {
        assert_eq!(outcome, "TOP_K");
    }
}

pub async fn assert_downstream_capture(db: &E2eDb, scheduled: bool) {
    db.execute("CREATE TABLE scores (id int PRIMARY KEY, points numeric NOT NULL)")
        .await;
    db.execute("INSERT INTO scores VALUES (1,30),(2,20),(3,10)")
        .await;
    let ranking = if scheduled {
        db.execute("INSERT INTO scores VALUES (4,100)").await;
        "SELECT id, points FROM scores ORDER BY points DESC, id LIMIT 2 OFFSET 1"
    } else {
        "SELECT id, points FROM scores ORDER BY points DESC, id LIMIT 2"
    };
    db.create_st("winners", ranking, "24h", "DIFFERENTIAL")
        .await;
    db.create_st(
        "winner_copy",
        "SELECT id, points FROM winners",
        "24h",
        "DIFFERENTIAL",
    )
    .await;
    if scheduled {
        db.execute("SELECT pgtrickle.pause_scheduler(ARRAY['winners', 'winner_copy'])")
            .await;
    }
    let id: i64 = db
        .query_scalar("SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'winners'")
        .await;
    let buffer = format!("pgtrickle_changes.changes_pgt_{id}");
    for (points, expected) in [
        ("11", ""),
        ("40", "D:2:20,I:3:40"),
        ("41", "D:3:40,I:3:41"),
        ("41.00", "D:3:41,I:3:41.00"),
        ("50", ""),
    ] {
        let reject = points == "50";
        if reject {
            // Fail the insert after the delete has been published in the same transaction.
            db.execute(&format!(
                "ALTER TABLE {buffer} ADD CONSTRAINT reject_winner \
                 CHECK (action <> 'I' OR points <> 50) NOT VALID"
            ))
            .await;
        }
        let cursor: i64 = db
            .query_scalar(&format!("SELECT COALESCE(max(change_id), 0) FROM {buffer}"))
            .await;
        db.execute(&format!("UPDATE scores SET points = {points} WHERE id = 3"))
            .await;
        refresh_winners(db, id, scheduled, reject).await;
        let events: String = db
            .query_scalar(&format!(
                "SELECT COALESCE(string_agg(format('%s:%s:%s', action, id, points), ',' \
                 ORDER BY action, id, points), '') FROM {buffer} \
                 WHERE change_id > {cursor} AND action IN ('D', 'I')"
            ))
            .await;
        assert_eq!(events, expected, "points = {points}");

        if reject {
            let prior = "SELECT * FROM (VALUES (1,30::numeric),(3,41.00)) AS v(id,points)";
            db.assert_st_matches_query("winners", prior).await;
            db.assert_st_matches_query("winner_copy", prior).await;
        } else {
            db.assert_st_matches_query("winners", ranking).await;
            db.refresh_st("winner_copy").await;
            db.assert_st_matches_query("winner_copy", ranking).await;
        }
    }
}
