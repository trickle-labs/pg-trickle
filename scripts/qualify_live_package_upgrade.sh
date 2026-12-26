#!/usr/bin/env bash
# Install the source-version catalog, preserve pending committed changes, then
# restart with and update to the candidate package inside the same database.
set -euo pipefail

FROM_VERSION="${1:?previous release version required}"
TO_VERSION="${2:?candidate release version required}"
IDENTITY_MIGRATION=false
VECTOR_UPGRADE=false
LEGACY_SNAPSHOT_UPGRADE=false
RETENTION_UPGRADE=false
SYNTHETIC_BASELINE=false
POSTGRES_IMAGE=postgres:18.6
if [[ "$FROM_VERSION" == "0.108.3" ]]; then
    LEGACY_SNAPSHOT_UPGRADE=true
fi
if [[ "$FROM_VERSION" == "0.108.3" && ( "$TO_VERSION" == "0.109.0" || "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ) ]]; then
    VECTOR_UPGRADE=true
    POSTGRES_IMAGE='pgvector/pgvector:0.8.7-pg18@sha256:c29f30688a9ad961691bdf0ec1650717cc132a5814619d80f80463d6e4c42e47'
fi
if [[ ( "$FROM_VERSION" == "0.108.3" || "$FROM_VERSION" == "0.108.4" ) && ( "$TO_VERSION" == "0.109.0" || "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ) ]]; then
    RETENTION_UPGRADE=true
fi
if [[ ( "$FROM_VERSION" == "0.108.3" || "$FROM_VERSION" == "0.109.0" ) && ( "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ) ]]; then
    COVERING_INDEX_UPGRADE=true
else
    COVERING_INDEX_UPGRADE=false
fi
if [[ "$FROM_VERSION" == "0.106.1" && ( "$TO_VERSION" == "0.108.3" || "$TO_VERSION" == "0.109.0" || "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ) ]]; then
    IDENTITY_MIGRATION=true
fi
CANDIDATE_DIR="${PGT_EXTENSION_DIR:?candidate package directory is required}"
ARCHIVE_NAME="pg_trickle-${FROM_VERSION}-pg18-linux-amd64.tar.gz"
WORK_DIR="$(mktemp -d)"
CONTAINER_ID=""

cleanup() {
    if [[ -n "$CONTAINER_ID" ]]; then
        docker stop "$CONTAINER_ID" >/dev/null 2>&1 || true
        docker rm -f "$CONTAINER_ID" >/dev/null 2>&1 || true
    fi
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT INT TERM

if [[ -n "${PGS_PREVIOUS_RELEASE_ARCHIVE:-}" ]]; then
    cp "$PGS_PREVIOUS_RELEASE_ARCHIVE" "$WORK_DIR/$ARCHIVE_NAME"
elif [[ "$FROM_VERSION" == "0.108.4" && ( "$TO_VERSION" == "0.109.0" || "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ) ]]; then
    # v0.108.4 was never published. Use the last published binary to seed
    # its archived catalog before switching to the candidate at restart.
    mkdir -p "$WORK_DIR/previous/lib" "$WORK_DIR/previous/extension"
    curl --fail --location --retry 3 \
        "https://github.com/trickle-labs/pg-trickle/releases/download/v0.108.3/pg_trickle-0.108.3-pg18-linux-amd64.tar.gz" \
        --output "$WORK_DIR/0.108.3.tar.gz"
    echo "e36202e84687953a0ad58e78a27f8a52c13983cc5512abcd1abc6020425e256f  $WORK_DIR/0.108.3.tar.gz" | shasum -a 256 -c -
    mkdir "$WORK_DIR/published"
    tar xzf "$WORK_DIR/0.108.3.tar.gz" -C "$WORK_DIR/published" --strip-components=1
    cp -a "$WORK_DIR/published/lib/." "$WORK_DIR/previous/lib/"
    cp -a "$CANDIDATE_DIR/usr/share/postgresql/18/extension/." "$WORK_DIR/previous/extension/"
    cp sql/archive/pg_trickle--0.108.4.sql "$WORK_DIR/previous/extension/"
    sed -i.bak "s/^default_version = .*/default_version = '${FROM_VERSION}'/" \
        "$WORK_DIR/previous/extension/pg_trickle.control"
    grep -Fxq "default_version = '${FROM_VERSION}'" \
        "$WORK_DIR/previous/extension/pg_trickle.control"
    SYNTHETIC_BASELINE=true
else
    curl --fail --location --retry 3 \
        "https://github.com/trickle-labs/pg-trickle/releases/download/v${FROM_VERSION}/${ARCHIVE_NAME}" \
        --output "$WORK_DIR/$ARCHIVE_NAME"
    # Pin published Linux amd64 inputs used by the development CI matrix.
    case "$FROM_VERSION" in
        0.106.1) expected=e6976e4e6477b5241008f5ec3b48edb395b600aea4fe78c1944e69e12046d2bf ;;
        0.108.3) expected=e36202e84687953a0ad58e78a27f8a52c13983cc5512abcd1abc6020425e256f ;;
        0.109.0) expected=5b73988f52223d1d17b6e6f0fe54522bf95c5ae4d7e8d49c5c497071d5d1c090 ;;
        0.110.0) expected=0fcd8bf532fa30d05d67a77f184b5da6be7a633b53f141f2599326ba09062a2f ;;
        *) expected="" ;;
    esac
    if [[ -n "$expected" ]]; then
        echo "$expected  $WORK_DIR/$ARCHIVE_NAME" | shasum -a 256 -c -
    fi
fi
if [[ "$SYNTHETIC_BASELINE" != true ]]; then
    mkdir "$WORK_DIR/previous"
    tar xzf "$WORK_DIR/$ARCHIVE_NAME" -C "$WORK_DIR/previous" --strip-components=1
    echo "Published package SHA-256: $(shasum -a 256 "$WORK_DIR/$ARCHIVE_NAME" | cut -d' ' -f1)"
else
    echo "Synthetic v0.108.4 baseline: archived install SQL SHA-256 $(shasum -a 256 sql/archive/pg_trickle--0.108.4.sql | cut -d' ' -f1)"
fi

EXTRA_PG_ARGS=()
if [[ "$SYNTHETIC_BASELINE" == true ]]; then
    # Keep workers idle while the synthetic catalog carries CDC backlog
    # across the upgrade, so no refresh needs to be drained.
    EXTRA_PG_ARGS=(-c pg_trickle.enabled=off)
fi

CONTAINER_ID="$(docker create \
    -e POSTGRES_PASSWORD=postgres "$POSTGRES_IMAGE" \
    -c shared_preload_libraries=pg_trickle \
    -c track_commit_timestamp=on \
    -c wal_level=logical \
    -c max_replication_slots=10 \
    -c max_worker_processes=32 \
    "${EXTRA_PG_ARGS[@]}")"
docker cp "$WORK_DIR/previous/lib/." "$CONTAINER_ID:/usr/lib/postgresql/18/lib/"
docker cp "$WORK_DIR/previous/extension/." "$CONTAINER_ID:/usr/share/postgresql/18/extension/"
docker start "$CONTAINER_ID" >/dev/null
for attempt in $(seq 1 60); do
    # The image initialization server is socket-only and will shut down.
    # Wait for the final TCP listener before running upgrade assertions.
    if docker exec "$CONTAINER_ID" pg_isready -h 127.0.0.1 -U postgres -d postgres >/dev/null 2>&1; then
        break
    fi
    if [[ "$attempt" == 60 ]]; then
        echo "PostgreSQL did not become ready" >&2
        docker logs "$CONTAINER_ID"
        exit 1
    fi
    sleep 1
done

PG_VERSION="$(docker exec "$CONTAINER_ID" psql -U postgres -d postgres -Atc 'SHOW server_version')"
echo "PGT_ACTUAL_POSTGRESQL_VERSION=${PG_VERSION}"
psql() {
    docker exec "$CONTAINER_ID" psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -Atc "$1"
}

psql 'CREATE EXTENSION pg_trickle CASCADE' >/dev/null
if [[ "$SYNTHETIC_BASELINE" == true ]]; then
    OLD_VERSION="$(psql "SELECT extversion FROM pg_extension WHERE extname='pg_trickle'")"
else
    OLD_VERSION="$(psql 'SELECT pgtrickle.version()')"
fi
[[ "$OLD_VERSION" == "$FROM_VERSION" ]] || {
    echo "previous extension reports $OLD_VERSION, expected $FROM_VERSION" >&2
    exit 1
}

AGGREGATE_UPGRADE=false
if [[ "$VECTOR_UPGRADE" == true ]]; then
    psql "CREATE EXTENSION vector; CREATE TABLE public.upgrade_vector_source(id int PRIMARY KEY, embedding vector(3));
        INSERT INTO public.upgrade_vector_source VALUES (1, '[1,0,0]'), (2, '[0,1,0]');
        SELECT * FROM pgtrickle.embedding_stream_table('upgrade_vector_st', 'public.upgrade_vector_source', 'embedding', NULL, '24h', 'hnsw', false);
        INSERT INTO pgtrickle.pgt_distance_subscriptions(stream_table,channel,vector_column,query_vector,op,threshold)
        VALUES ('public.upgrade_vector_st','upgrade_vector_channel','embedding','[1,0,0]','<->',0.5)" >/dev/null
    [[ "$(psql "SELECT extversion FROM pg_extension WHERE extname='vector'")" == '0.8.7' ]]
    VECTOR_BEFORE="$(psql "SELECT s.pgt_id::text || '|' || s.pgt_relid::text || '|' || s.defining_query || '|' ||
        i.indexrelid::text || '|' || pg_relation_filenode(i.indexrelid)::text || '|' || pg_get_indexdef(i.indexrelid)
        FROM pgtrickle.pgt_stream_tables s JOIN pg_index i ON i.indrelid=s.pgt_relid
        JOIN pg_opclass op ON op.oid=i.indclass[0]
        WHERE s.pgt_name='upgrade_vector_st' AND op.opcname='vector_l2_ops' AND i.indisvalid AND i.indisready")"
    [[ -n "$VECTOR_BEFORE" ]] || { echo "published helper did not create a valid L2 index" >&2; exit 1; }
    echo "Published vector baseline: pgvector=0.8.7 image=$POSTGRES_IMAGE index=$VECTOR_BEFORE"

fi

if [[ "$RETENTION_UPGRADE" == true ]]; then
    # Create the stream under the source-version install SQL so migration
    # qualification proves existing metadata remains unconfigured by default.
    psql "CREATE TABLE public.retention_upgrade_source(
              id int NOT NULL, d date NOT NULL, amount int NOT NULL,
              PRIMARY KEY(id,d)) PARTITION BY RANGE(d);
        CREATE TABLE public.retention_upgrade_old PARTITION OF public.retention_upgrade_source
            FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
        CREATE TABLE public.retention_upgrade_live PARTITION OF public.retention_upgrade_source
            FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
        INSERT INTO public.retention_upgrade_source VALUES
            (1,'2025-06-01',10),(2,'2026-06-01',20);
        SELECT pgtrickle.create_stream_table(
            name=>'retention_upgrade_st',
            query=>'SELECT d, SUM(amount) AS total, COUNT(*) AS n
                    FROM public.retention_upgrade_source GROUP BY d',
            schedule=>'1h', refresh_mode=>'DIFFERENTIAL')" >/dev/null
    psql "SELECT pgtrickle.refresh_stream_table('retention_upgrade_st')" >/dev/null
    psql "SELECT count(*)=2 FROM public.retention_upgrade_st" | grep -qx t
fi

if [[ "$LEGACY_SNAPSHOT_UPGRADE" == true ]]; then
    psql "CREATE TABLE public.upgrade_legacy_source(id int PRIMARY KEY, payload text NOT NULL);
        INSERT INTO public.upgrade_legacy_source VALUES (1, 'before upgrade'), (2, 'kept');
        SELECT pgtrickle.create_stream_table(
            name=>'upgrade_legacy_st',
            query=>'SELECT id, payload FROM public.upgrade_legacy_source',
            schedule=>'1h', refresh_mode=>'DIFFERENTIAL')" >/dev/null
fi

# Exercise upgrade of actual stream-table storage created by the published
# v0.108.3 binary (not a freshly created stream under the candidate binary).
if [[ "$FROM_VERSION" == "0.108.3" && ( "$TO_VERSION" == "0.109.0" || "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.110.1" || "$TO_VERSION" == "0.110.2" || "$TO_VERSION" == "0.111.0" ) ]]; then
    AGGREGATE_UPGRADE=true
    psql "CREATE TABLE public.upgrade_agg_orders(
              id int PRIMARY KEY, customer text, amt numeric)" >/dev/null
    psql "INSERT INTO public.upgrade_agg_orders VALUES
              (1,'a',1),(2,'a',2),(3,'b',4)" >/dev/null
    psql "SELECT pgtrickle.create_stream_table(
              name=>'upgrade_agg_sum_st',
              query=>'SELECT customer, SUM(amt) AS total, COUNT(*) AS n
                      FROM public.upgrade_agg_orders GROUP BY customer',
              schedule=>'1h', refresh_mode=>'DIFFERENTIAL',
              orchestration_mode=>'EXTERNAL')" >/dev/null
    psql "SELECT pgtrickle.create_stream_table(
              name=>'upgrade_agg_mixed_st',
              query=>'SELECT customer, SUM(amt) AS total, AVG(amt) AS mean,
                             COUNT(*) AS n
                      FROM public.upgrade_agg_orders GROUP BY customer',
              schedule=>'24h', refresh_mode=>'DIFFERENTIAL',
              orchestration_mode=>'MANAGED')" >/dev/null
    psql "SELECT pgtrickle.create_stream_table(
              name=>'upgrade_agg_control_st',
              query=>'SELECT customer, COUNT(*) AS n, MAX(amt) AS largest
                      FROM public.upgrade_agg_orders GROUP BY customer',
              schedule=>'24h', refresh_mode=>'DIFFERENTIAL',
              orchestration_mode=>'MANAGED')" >/dev/null

    # EXTERNAL creation deliberately leaves the storage unpopulated even
    # when initialize=true. Seed it through its coordinator under v0.108.3
    # so this test actually upgrades existing materialized SUM rows.
    psql "SELECT * FROM pgtrickle.refresh_graph_strict(
              ARRAY['public.upgrade_agg_sum_st'::regclass],
              (SELECT graph_digest FROM pgtrickle.graph_contract(
                  ARRAY['public.upgrade_agg_sum_st'::regclass])),
              'ALLOW')" >/dev/null
    psql "SELECT count(*)=3 FROM pgtrickle.pgt_stream_tables
           WHERE pgt_name IN ('upgrade_agg_sum_st','upgrade_agg_mixed_st',
                              'upgrade_agg_control_st')
             AND is_populated" | grep -qx t
    psql "SELECT NOT EXISTS (
             SELECT 1 FROM pg_catalog.pg_attribute
             WHERE attrelid='public.upgrade_agg_sum_st'::regclass
               AND attname='__pgt_aux_special_total'
           ) AND NOT EXISTS (
             SELECT 1 FROM pg_catalog.pg_attribute
             WHERE attrelid='public.upgrade_agg_mixed_st'::regclass
               AND attname='__pgt_aux_special_mean'
           )" | grep -qx t
    UPGRADE_SUM_RELID_BEFORE="$(psql "SELECT 'public.upgrade_agg_sum_st'::regclass::oid")"
    UPGRADE_MIXED_RELID_BEFORE="$(psql "SELECT 'public.upgrade_agg_mixed_st'::regclass::oid")"
fi

if [[ "$COVERING_INDEX_UPGRADE" == true ]]; then
    psql "CREATE TABLE public.cov1763_src (id int PRIMARY KEY, payload text NOT NULL);
        INSERT INTO public.cov1763_src VALUES (1, 'seed');
        CREATE TABLE public.cov1763_safe_src (id int PRIMARY KEY, val int NOT NULL);
        INSERT INTO public.cov1763_safe_src VALUES (1, 10);
        SELECT pgtrickle.create_stream_table('cov1763_diff', 'SELECT id, payload FROM public.cov1763_src', '1h', 'DIFFERENTIAL');
        SELECT pgtrickle.create_stream_table('cov1763_full', 'SELECT id, payload FROM public.cov1763_src', '1h', 'FULL');
        SELECT pgtrickle.create_stream_table('cov1763_imm', 'SELECT id, payload FROM public.cov1763_src', NULL, 'IMMEDIATE');
        SELECT pgtrickle.create_stream_table('cov1763_safe', 'SELECT id, val FROM public.cov1763_safe_src', '1h', 'DIFFERENTIAL');" >/dev/null
    if [[ "$FROM_VERSION" == "0.109.0" ]]; then
        # Simulate legacy unsafe covering indexes carried over from 0.108.3 -> 0.109.0.
        psql "ALTER TABLE public.cov1763_diff REPLICA IDENTITY DEFAULT;
            DROP INDEX public.cov1763_diff_row_id_idx;
            CREATE UNIQUE INDEX cov1763_diff_row_id_idx ON public.cov1763_diff (__pgt_row_id) INCLUDE (id, payload);
            ALTER TABLE public.cov1763_diff REPLICA IDENTITY USING INDEX cov1763_diff_row_id_idx;
            DROP INDEX public.cov1763_full_row_id_idx;
            CREATE INDEX cov1763_full_row_id_idx ON public.cov1763_full (pgtrickle.row_probe_v1(__pgt_row_id)) INCLUDE (id, payload);
            ALTER TABLE public.cov1763_imm REPLICA IDENTITY DEFAULT;
            DROP INDEX public.cov1763_imm_row_id_idx;
            CREATE UNIQUE INDEX cov1763_imm_row_id_idx ON public.cov1763_imm (__pgt_row_id) INCLUDE (id, payload);
            ALTER TABLE public.cov1763_imm REPLICA IDENTITY USING INDEX cov1763_imm_row_id_idx;" >/dev/null
    fi
    COV1763_SAFE_FILENODE_BEFORE="$(psql "SELECT pg_relation_filenode('public.cov1763_safe_row_id_idx'::regclass)")"
fi

WAL_SLOT=""
if [[ "$FROM_VERSION" == "0.108.3" && ( "$TO_VERSION" == "0.109.0" || "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ) ]]; then
    psql "ALTER SYSTEM SET pg_trickle.scheduler_interval_ms='1000'" >/dev/null
    psql 'SELECT pg_reload_conf()' >/dev/null
    psql "CREATE TABLE public.retirement_upgrade_source(id int PRIMARY KEY,value text);
        ALTER TABLE public.retirement_upgrade_source REPLICA IDENTITY FULL;
        INSERT INTO public.retirement_upgrade_source VALUES(1,'published baseline');
        SELECT pgtrickle.create_stream_table(name=>'retirement_upgrade_st',
            query=>'SELECT id,value FROM public.retirement_upgrade_source',schedule=>'24h',
            refresh_mode=>'DIFFERENTIAL',cdc_mode=>'wal')" >/dev/null
    for attempt in $(seq 1 90); do
        WAL_SLOT="$(psql "SELECT d.slot_name FROM pgtrickle.pgt_dependencies d
            JOIN pg_replication_slots s ON s.slot_name=d.slot_name
            WHERE d.source_relid='public.retirement_upgrade_source'::regclass
              AND d.cdc_mode IN ('TRANSITIONING','WAL')
              AND s.plugin='test_decoding' AND s.database=current_database()")"
        [[ -n "$WAL_SLOT" ]] && break
        sleep 0.05
    done
    [[ -n "$WAL_SLOT" ]] || { echo "published package did not establish actual WAL capture" >&2; exit 1; }
    psql "ALTER SYSTEM SET pg_trickle.enabled='false'" >/dev/null
    psql 'SELECT pg_reload_conf()' >/dev/null
    WAL_CDC_MODE="$(psql "SELECT cdc_mode FROM pgtrickle.pgt_dependencies WHERE slot_name='$WAL_SLOT'")"
    psql "SELECT to_regclass('pgtrickle.pgt_wal_slot_retirements') IS NULL" | grep -qx t
    WAL_BASELINE="$(psql "SELECT row_to_json(s)::text FROM (SELECT frontier,is_populated,needs_reinit
        FROM pgtrickle.pgt_stream_tables WHERE pgt_name='retirement_upgrade_st') s")"
    echo "Published WAL slot established before upgrade: slot=$WAL_SLOT cdc_mode=$WAL_CDC_MODE state=$WAL_BASELINE"
fi

psql "CREATE TABLE public.v106_upgrade_source (id integer PRIMARY KEY, value text NOT NULL); \
      INSERT INTO public.v106_upgrade_source VALUES (1, 'one'), (2, 'two'); \
      SELECT pgtrickle.create_stream_table( \
          name => 'v106_upgrade_st', \
          query => 'SELECT id, value FROM public.v106_upgrade_source', \
          schedule => '1h', refresh_mode => 'DIFFERENTIAL', \
          initialize => false, orchestration_mode => 'EXTERNAL');" >/dev/null

CONSUMER_REGISTRATION="$(psql "SELECT consumer_id::text || '|' || delta_relation FROM \
    pgtrickle.register_output_delta_consumer( \
    'public.v106_upgrade_st'::regclass, 'v106-upgrade-cursor', \
    (SELECT contract_digest FROM pgtrickle.stream_table_contract('public.v106_upgrade_st')), \
    'RESNAPSHOT_REQUIRED')")"
IFS='|' read -r CONSUMER_ID DELTA_RELATION <<< "$CONSUMER_REGISTRATION"

refresh_graph() {
    psql "SELECT * FROM pgtrickle.refresh_graph_strict( \
        ARRAY['public.v106_upgrade_st'::regclass], \
        (SELECT graph_digest FROM pgtrickle.graph_contract( \
            ARRAY['public.v106_upgrade_st'::regclass])), 'ALLOW')" >/dev/null
}

# Create and acknowledge one output batch so the upgrade checks a live cursor.
psql "SELECT pgtrickle.refresh_graph_strict( \
    ARRAY['public.v106_upgrade_st'::regclass], \
    (SELECT graph_digest FROM pgtrickle.graph_contract( \
        ARRAY['public.v106_upgrade_st'::regclass])), 'ALLOW')" >/dev/null
RESNAPSHOT_TOKEN="$(psql "SELECT resnapshot_token FROM \
    pgtrickle.begin_output_delta_resnapshot('${CONSUMER_ID}'::uuid)")"
psql "SELECT pgtrickle.ack_output_delta_resnapshot( \
    '${CONSUMER_ID}'::uuid, '${RESNAPSHOT_TOKEN}'::uuid);" >/dev/null
psql "UPDATE public.v106_upgrade_source SET value = 'updated' WHERE id = 1;" >/dev/null
refresh_graph
BATCH_TOKEN="$(psql "SELECT batch_token FROM pgtrickle.output_delta_batches( \
    '${CONSUMER_ID}'::uuid, NULL::bigint) ORDER BY batch_token DESC LIMIT 1")"
[[ -n "$BATCH_TOKEN" ]] || { echo "output consumer did not receive a batch" >&2; exit 1; }

# Leave the batch and typed payload pending so the migration proves that both
# survive alongside the consumer cursor. Also leave a second consumer's
# resnapshot token outstanding to exercise the new fence-column backfill.
[[ "$DELTA_RELATION" =~ ^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$ ]] || {
    echo "invalid typed delta relation: $DELTA_RELATION" >&2
    exit 1
}
FENCED_CONSUMER_ID="$(psql "SELECT consumer_id FROM pgtrickle.register_output_delta_consumer( \
    'public.v106_upgrade_st'::regclass, 'v106-upgrade-fenced', \
    (SELECT contract_digest FROM pgtrickle.stream_table_contract('public.v106_upgrade_st')), \
    'RESNAPSHOT_REQUIRED')")"
FENCED_TOKEN="$(psql "SELECT resnapshot_token FROM \
    pgtrickle.begin_output_delta_resnapshot('${FENCED_CONSUMER_ID}'::uuid)")"

# Leave a committed CDC backlog across the binary replacement and restart.
psql "INSERT INTO public.v106_upgrade_source VALUES (3, 'pending'); \
      UPDATE public.v106_upgrade_source SET value = 'pending-update' WHERE id = 2; \
      DELETE FROM public.v106_upgrade_source WHERE id = 1;" >/dev/null
SOURCE_OID="$(psql "SELECT 'public.v106_upgrade_source'::regclass::oid")"
STABLE_NAME="$(psql "SELECT pgtrickle.source_stable_name(${SOURCE_OID}::oid)")"
[[ "$STABLE_NAME" =~ ^[A-Za-z0-9_]+$ ]] || { echo "invalid stable source name" >&2; exit 1; }
BUFFER="pgtrickle_changes.changes_${STABLE_NAME}"
PENDING_BEFORE="$(psql "SELECT count(*) FROM ${BUFFER}")"
[[ "$PENDING_BEFORE" -gt 0 ]] || { echo "upgrade setup did not retain pending changes" >&2; exit 1; }

PREFLIGHT="$(psql 'SELECT pgtrickle.preflight_upgrade()::text')"
echo "Upgrade preflight: ${PREFLIGHT}"
GRAPH_BEFORE="$(psql "SELECT encode(graph_digest, 'hex') FROM \
    pgtrickle.graph_contract(ARRAY['public.v106_upgrade_st'::regclass])")"
STREAM_STATE_BEFORE="$(psql "SELECT pgt_id || ':' || status || ':' || orchestration_mode \
    FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'v106_upgrade_st'")"
DEPENDENCIES_BEFORE="$(psql "SELECT count(*) FROM pgtrickle.pgt_dependencies \
    WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                    WHERE pgt_name = 'v106_upgrade_st')")"
CURSOR_BEFORE="$(psql "SELECT state || ':' || acknowledged_batch_token FROM \
    pgtrickle.pgt_output_delta_consumers WHERE consumer_id = '${CONSUMER_ID}'::uuid")"
BATCHES_BEFORE="$(psql "SELECT md5(COALESCE(string_agg(row_to_json(b)::text, '|' \
    ORDER BY batch_token), '')) FROM pgtrickle.pgt_output_delta_batches b \
    WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_output_delta_consumers \
                    WHERE consumer_id = '${CONSUMER_ID}'::uuid)")"
PAYLOAD_BEFORE="$(psql "SELECT md5(COALESCE(string_agg(row_to_json(p)::text, '|' \
    ORDER BY batch_token, ordinal), '')) FROM ${DELTA_RELATION} p")"
if [[ "$SYNTHETIC_BASELINE" != true ]]; then
    # Older scheduler ticks can wait on the capture-row lock held by quiesce.
    if [[ "$FROM_VERSION" == "0.106.1" || "$FROM_VERSION" == "0.108.3" ]]; then
        DRAINED="$(psql 'SELECT pgtrickle.drain(30)')"
        [[ "$DRAINED" == "t" ]] || { echo "historical scheduler did not drain" >&2; exit 1; }
    fi
    QUIESCED="$(psql 'SELECT pgtrickle.quiesce(30)')"
    [[ "$QUIESCED" == "t" ]] || { echo "upgrade quiesce failed" >&2; exit 1; }
fi

UPGRADE_DIR="$CANDIDATE_DIR/usr/share/postgresql/18/extension"
# The historical 0.106.1 identity-migration test deliberately pins its
# intermediate hop so it can exercise the active-consumer rejection boundary.
# Other published-source upgrades need not have a direct SQL edge: PostgreSQL
# supports safe, ordered multi-hop extension updates.
if [[ ! -f "$UPGRADE_DIR/pg_trickle--${FROM_VERSION}--${TO_VERSION}.sql" \
      && "$FROM_VERSION" == "0.106.1" ]]; then
    [[ "$TO_VERSION" == "0.108.1" || "$IDENTITY_MIGRATION" == true ]]
    test -f "$UPGRADE_DIR/pg_trickle--0.106.1--0.107.0.sql"
    test -f "$UPGRADE_DIR/pg_trickle--0.107.0--0.108.0.sql"
    test -f "$UPGRADE_DIR/pg_trickle--0.108.0--0.108.1.sql"
    if [[ "$IDENTITY_MIGRATION" == true ]]; then
        test -f "$UPGRADE_DIR/pg_trickle--0.108.1--0.108.3.sql"
    fi
    if [[ "$TO_VERSION" == "0.109.0" || "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ]]; then
        test -f "$UPGRADE_DIR/pg_trickle--0.108.3--0.109.0.sql"
    fi
    if [[ "$TO_VERSION" == "0.110.0" || "$TO_VERSION" == "0.111.0" ]]; then
        test -f "$UPGRADE_DIR/pg_trickle--0.109.0--0.110.0.sql"
    fi
    if [[ "$TO_VERSION" == "0.111.0" ]]; then
        test -f "$UPGRADE_DIR/pg_trickle--0.110.0--0.111.0.sql"
    fi
fi
docker cp "$CANDIDATE_DIR/usr/lib/postgresql/18/lib/." "$CONTAINER_ID:/usr/lib/postgresql/18/lib/"
docker cp "$CANDIDATE_DIR/usr/share/postgresql/18/extension/." "$CONTAINER_ID:/usr/share/postgresql/18/extension/"
docker restart "$CONTAINER_ID" >/dev/null
for attempt in $(seq 1 60); do
    # The image initialization server is socket-only and will shut down.
    # Wait for the final TCP listener before running upgrade assertions.
    if docker exec "$CONTAINER_ID" pg_isready -h 127.0.0.1 -U postgres -d postgres >/dev/null 2>&1; then
        break
    fi
    if [[ "$attempt" == 60 ]]; then
        echo "PostgreSQL did not restart with the candidate package" >&2
        docker logs "$CONTAINER_ID"
        exit 1
    fi
    sleep 1
done

# Verify the *installed* upgrade graph, not only a direct SQL filename.
# For example, 0.108.3 -> 0.111.0 traverses 0.109.0 and 0.110.0. A missing edge must
# remain a hard failure before ALTER EXTENSION can touch durable state.
UPDATE_PATH="$(psql "SELECT path FROM pg_extension_update_paths('pg_trickle')
    WHERE source = '${FROM_VERSION}' AND target = '${TO_VERSION}'")"
[[ -n "$UPDATE_PATH" ]] || {
    echo "no installed pg_trickle upgrade path from ${FROM_VERSION} to ${TO_VERSION}" >&2
    exit 1
}
echo "PostgreSQL extension upgrade path: ${UPDATE_PATH}"

LOADED_VERSION="$(psql 'SELECT pgtrickle.version()')"
[[ "$LOADED_VERSION" == "$TO_VERSION" ]] || {
    echo "candidate binary reports $LOADED_VERSION, expected $TO_VERSION" >&2
    exit 1
}
if [[ -n "${PGT_RELEASE_ATTESTATION_PATH:-}" ]]; then
    python3 scripts/release_install_attestation.py \
        --container "$CONTAINER_ID" \
        --candidate-root "$CANDIDATE_DIR" \
        --output "$PGT_RELEASE_ATTESTATION_PATH"
fi
if [[ "$IDENTITY_MIGRATION" == true ]]; then
    psql "ALTER EXTENSION pg_trickle UPDATE TO '0.108.1'" >/dev/null
    if psql "ALTER EXTENSION pg_trickle UPDATE TO '${TO_VERSION}'" >"$WORK_DIR/blocked-upgrade.log" 2>&1; then
        echo "identity migration accepted an active consumer" >&2
        exit 1
    fi
    if ! grep -q 'PGT_EXT_CONSUMER_BLOCKED' "$WORK_DIR/blocked-upgrade.log"; then
        cat "$WORK_DIR/blocked-upgrade.log" >&2
        echo "identity migration failed without the expected active-consumer block" >&2
        exit 1
    fi
    [[ "$(psql "SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")" == "0.108.1" ]]
    psql "SELECT state FROM pgtrickle.request_output_delta_resnapshot('${CONSUMER_ID}'::uuid)" | grep -qx RESNAPSHOT_REQUIRED
    psql "SELECT state FROM pgtrickle.request_output_delta_resnapshot('${FENCED_CONSUMER_ID}'::uuid)" | grep -qx INVALIDATED
    CURSOR_BEFORE="$(psql "SELECT state || ':' || acknowledged_batch_token FROM \
        pgtrickle.pgt_output_delta_consumers WHERE consumer_id = '${CONSUMER_ID}'::uuid")"
fi
psql "ALTER EXTENSION pg_trickle UPDATE TO '${TO_VERSION}'" >/dev/null
UPDATED_VERSION="$(psql "SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'")"
[[ "$UPDATED_VERSION" == "$TO_VERSION" ]] || {
    echo "extension update reported $UPDATED_VERSION, expected $TO_VERSION" >&2
    exit 1
}

if printf '%s\n%s\n' "0.109.0" "$TO_VERSION" | sort -V -C; then
    cat > "$WORK_DIR/docker-psql" <<EOF
#!/usr/bin/env bash
exec docker exec "$CONTAINER_ID" psql -U postgres "\$@"
EOF
    chmod +x "$WORK_DIR/docker-psql"

    PARITY_ALLOW_ARGS=()
    if ! printf '%s\n%s\n' "0.109.0" "$FROM_VERSION" | sort -V -C; then
        # Older upgrades append columns. The v0.109.0 baseline requires exact parity.
        PARITY_ALLOW_ARGS+=(--allow-table-ordinal-drift)
        # Migrations crossing < 0.109.0 -> >= 0.109.0 add these CHECK constraints
        # NOT VALID to preserve existing rows; only is_validated may differ.
        PARITY_ALLOW_ARGS+=(
            --allow-path '$.constraints.pgtrickle.pgt_distance_subscriptions.pgt_distance_subscriptions_op_check.is_validated'
            --allow-path '$.constraints.pgtrickle.pgt_distance_subscriptions.pgt_distance_subscriptions_threshold_check.is_validated'
        )
    fi
    psql "CREATE DATABASE parity_fresh" >/dev/null
    docker exec "$CONTAINER_ID" psql -X -v ON_ERROR_STOP=1 -U postgres -d parity_fresh \
        -Atc "CREATE EXTENSION pg_trickle VERSION '${TO_VERSION}' CASCADE" >/dev/null

    python3 scripts/catalog_manifest.py dump \
        --psql "$WORK_DIR/docker-psql" \
        --database parity_fresh \
        --output "$WORK_DIR/parity_fresh.json"
    python3 scripts/catalog_manifest.py dump \
        --psql "$WORK_DIR/docker-psql" \
        --database postgres \
        --output "$WORK_DIR/parity_upgraded.json"
    python3 scripts/catalog_manifest.py parity \
        "${PARITY_ALLOW_ARGS[@]}" \
        "$WORK_DIR/parity_fresh.json" \
        "$WORK_DIR/parity_upgraded.json"
    psql "ALTER DATABASE parity_fresh WITH ALLOW_CONNECTIONS false" >/dev/null
    psql "DROP DATABASE parity_fresh WITH (FORCE)" >/dev/null
fi
if [[ "$VECTOR_UPGRADE" == true ]]; then
    VECTOR_AFTER="$(psql "SELECT s.pgt_id::text || '|' || s.pgt_relid::text || '|' || s.defining_query || '|' ||
        i.indexrelid::text || '|' || pg_relation_filenode(i.indexrelid)::text || '|' || pg_get_indexdef(i.indexrelid)
        FROM pgtrickle.pgt_stream_tables s JOIN pg_index i ON i.indrelid=s.pgt_relid
        JOIN pg_opclass op ON op.oid=i.indclass[0]
        WHERE s.pgt_name='upgrade_vector_st' AND op.opcname='vector_l2_ops' AND i.indisvalid AND i.indisready")"
    [[ "$VECTOR_AFTER" == "$VECTOR_BEFORE" ]] || { echo "vector stream or L2 index changed across upgrade" >&2; exit 1; }
    psql "SELECT count(*)=1 AND bool_and(pgt_id IS NULL) FROM pgtrickle.pgt_distance_subscriptions
        WHERE stream_table='public.upgrade_vector_st' AND channel='upgrade_vector_channel' AND threshold=0.5" | grep -qx t
    [[ "$(psql 'SHOW pg_trickle.enable_centroid_state')" == off ]]
    psql "SELECT NOT EXISTS (SELECT 1 FROM pg_class c, LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
        WHERE c.oid IN ('pgtrickle.pgt_ann_maintenance_requests'::regclass, 'pgtrickle.pgt_centroid_states'::regclass) AND a.grantee=0)
        AND NOT EXISTS (SELECT 1 FROM pg_proc p, LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
        WHERE p.oid='pgtrickle.claim_ann_maintenance(bigint)'::regprocedure AND a.grantee=0 AND a.privilege_type='EXECUTE')" | grep -qx t
    psql "SELECT NOT EXISTS ((SELECT id,embedding FROM public.upgrade_vector_st EXCEPT ALL SELECT id,embedding FROM public.upgrade_vector_source)
        UNION ALL (SELECT id,embedding FROM public.upgrade_vector_source EXCEPT ALL SELECT id,embedding FROM public.upgrade_vector_st))" | grep -qx t
    psql "SET enable_seqscan=off; EXPLAIN SELECT id FROM public.upgrade_vector_st ORDER BY (embedding::vector(3)) <-> '[1,0,0]'::vector LIMIT 1" | grep -q 'upgrade_vector_st_embedding_idx'
    echo "Published vector stream, L2 index, inactive legacy subscription and default-off centroid state preserved."
fi

if [[ "$AGGREGATE_UPGRADE" == true ]]; then
    psql "SELECT
        (SELECT count(*)=2 FROM pgtrickle.pgt_stream_tables
          WHERE pgt_name IN ('upgrade_agg_sum_st','upgrade_agg_mixed_st')
            AND needs_reinit)
        AND (SELECT NOT needs_reinit FROM pgtrickle.pgt_stream_tables
               WHERE pgt_name='upgrade_agg_control_st')" | grep -qx t
    # Prevent scheduled maintenance from racing the explicit MANAGED
    # reinitialization; this pause is distinct from the global upgrade drain.
    psql "SELECT pgtrickle.pause_scheduler(
              ARRAY['public.upgrade_agg_mixed_st',
                    'public.upgrade_agg_control_st'])" >/dev/null
fi
psql 'SELECT pgtrickle.resume_all()' >/dev/null
if [[ "$LEGACY_SNAPSHOT_UPGRADE" == true ]]; then
    # v0.108.3 snapshots predate source-kind metadata. Promote only after the
    # upgraded extension completes protected recovery, then prove CDC resumes.
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_legacy_st')" >/dev/null
    psql "SELECT h.action='REINITIALIZE' AND h.status='COMPLETED'
        AND NOT s.needs_reinit
        AND d.column_snapshot->>'source_kind'='heap'
        AND d.column_snapshot ? 'partition_descendant_oids'
        FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
        JOIN pgtrickle.pgt_dependencies d ON d.pgt_id=s.pgt_id
        WHERE s.pgt_name='upgrade_legacy_st'
          AND d.source_relid='public.upgrade_legacy_source'::regclass
        ORDER BY h.refresh_id DESC LIMIT 1" | grep -qx t
    psql "SELECT NOT EXISTS ((SELECT id,payload FROM public.upgrade_legacy_st EXCEPT ALL SELECT id,payload FROM public.upgrade_legacy_source)
        UNION ALL (SELECT id,payload FROM public.upgrade_legacy_source EXCEPT ALL SELECT id,payload FROM public.upgrade_legacy_st))" | grep -qx t
    psql "UPDATE public.upgrade_legacy_source SET payload='updated' WHERE id=1;
        INSERT INTO public.upgrade_legacy_source VALUES (3, 'new');
        DELETE FROM public.upgrade_legacy_source WHERE id=2" >/dev/null
    psql "SET pg_trickle.refresh_strategy='differential';
        SET pg_trickle.differential_max_change_ratio=0;
        SELECT pgtrickle.refresh_stream_table('public.upgrade_legacy_st')" >/dev/null
    psql "SELECT NOT EXISTS ((SELECT id,payload FROM public.upgrade_legacy_st EXCEPT ALL SELECT id,payload FROM public.upgrade_legacy_source)
        UNION ALL (SELECT id,payload FROM public.upgrade_legacy_source EXCEPT ALL SELECT id,payload FROM public.upgrade_legacy_st))" | grep -qx t
    psql "SELECT h.action='DIFFERENTIAL' AND h.status='COMPLETED' AND NOT h.was_full_fallback
        FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
        WHERE s.pgt_name='upgrade_legacy_st' ORDER BY h.refresh_id DESC LIMIT 1" | grep -qx t
fi
if [[ "$VECTOR_UPGRADE" == true ]]; then
    # v0.108.3 snapshots predate source-kind metadata. Establish a protected
    # current-source baseline before testing that later heap changes stay differential.
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_vector_st')" >/dev/null
    psql "SELECT h.action='REINITIALIZE' AND h.status='COMPLETED'
        AND NOT s.needs_reinit
        AND d.column_snapshot->>'source_kind'='heap'
        AND d.column_snapshot ? 'partition_descendant_oids'
        FROM pgtrickle.pgt_refresh_history h
        JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
        JOIN pgtrickle.pgt_dependencies d ON d.pgt_id=s.pgt_id
        WHERE s.pgt_name='upgrade_vector_st'
          AND d.source_relid='public.upgrade_vector_source'::regclass
        ORDER BY h.refresh_id DESC LIMIT 1" | grep -qx t
    psql "SELECT NOT EXISTS ((SELECT id,embedding FROM public.upgrade_vector_st EXCEPT ALL SELECT id,embedding FROM public.upgrade_vector_source)
        UNION ALL (SELECT id,embedding FROM public.upgrade_vector_source EXCEPT ALL SELECT id,embedding FROM public.upgrade_vector_st))" | grep -qx t
    psql "UPDATE public.upgrade_vector_source SET embedding='[0,0,1]' WHERE id=1;
        INSERT INTO public.upgrade_vector_source VALUES (3, '[1,1,0]');
        DELETE FROM public.upgrade_vector_source WHERE id=2" >/dev/null
    psql "SET pg_trickle.refresh_strategy='differential';
        SET pg_trickle.differential_max_change_ratio=0;
        SELECT pgtrickle.refresh_stream_table('public.upgrade_vector_st')" >/dev/null
    psql "SELECT NOT EXISTS ((SELECT id,embedding FROM public.upgrade_vector_st EXCEPT ALL SELECT id,embedding FROM public.upgrade_vector_source)
        UNION ALL (SELECT id,embedding FROM public.upgrade_vector_source EXCEPT ALL SELECT id,embedding FROM public.upgrade_vector_st))" | grep -qx t
    psql "SELECT h.action='DIFFERENTIAL' AND h.status='COMPLETED' AND NOT h.was_full_fallback
        FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
        WHERE s.pgt_name='upgrade_vector_st' ORDER BY h.refresh_id DESC LIMIT 1" | grep -qx t
fi
CAPTURE_STATE="$(psql 'SELECT state FROM pgtrickle.pgt_capture_instance WHERE singleton')"
[[ "$CAPTURE_STATE" == "ACTIVE" ]] || { echo "capture did not resume after update" >&2; exit 1; }

if [[ "$RETENTION_UPGRADE" == true ]]; then
    psql "SELECT to_regprocedure('pgtrickle.set_stream_table_partition_retention(text,text,text,text)') IS NOT NULL
        AND to_regprocedure('pgtrickle.get_stream_table_partition_retention(text)') IS NOT NULL
        AND to_regprocedure('pgtrickle.create_stream_table_with_retention(text,text,text,text,text,text)') IS NOT NULL
        AND EXISTS (SELECT 1 FROM pg_catalog.pg_event_trigger
                    WHERE evtname='pg_trickle_ddl_start_tracker' AND evtevent='ddl_command_start')" | grep -qx t

    # Existing streams stay unconfigured after upgrade. Then exercise RETAIN
    # through the migrated API and DDL hook on the same upgraded catalog.
    # The SUM query is marked needs_reinit because older materializations lack
    # the differential aggregate state added in v0.109.0.
    psql "SELECT pgtrickle.refresh_stream_table('retention_upgrade_st')" >/dev/null
    psql "SELECT pgtrickle.get_stream_table_partition_retention('retention_upgrade_st')->>'enabled'" | grep -qx false
    psql "SELECT pgtrickle.set_stream_table_partition_retention(
        'retention_upgrade_st', 'RETAIN', 'd', '2026-01-01')" >/dev/null
    psql "ALTER TABLE public.retention_upgrade_source
        DETACH PARTITION public.retention_upgrade_old CONCURRENTLY" >/dev/null
    psql "SELECT NOT EXISTS (
        (SELECT d,total,n FROM public.retention_upgrade_st
         EXCEPT ALL VALUES ('2025-06-01'::date,10::bigint,1::bigint),
                            ('2026-06-01'::date,20::bigint,1::bigint))
        UNION ALL
        (VALUES ('2025-06-01'::date,10::bigint,1::bigint),
                ('2026-06-01'::date,20::bigint,1::bigint)
         EXCEPT ALL SELECT d,total,n FROM public.retention_upgrade_st))" | grep -qx t
    psql "SELECT pgtrickle.get_stream_table_partition_retention('retention_upgrade_st')->'sealed_ranges'
        = '[{\"lower\":\"2025-01-01\",\"upper\":\"2026-01-01\"}]'::jsonb" | grep -qx t
fi

if [[ "$AGGREGATE_UPGRADE" == true ]]; then
    # Graph-coordinated refresh exercises the manual FULL target for an
    # EXTERNAL relation; explicit reinitialize and ordinary manual refresh
    # exercise the MANAGED relation's repair path.
    refresh_agg_sum() {
        psql "SELECT * FROM pgtrickle.refresh_graph_strict(
                  ARRAY['public.upgrade_agg_sum_st'::regclass],
                  (SELECT graph_digest FROM pgtrickle.graph_contract(
                      ARRAY['public.upgrade_agg_sum_st'::regclass])),
                  'ALLOW')" >/dev/null
    }
    psql "INSERT INTO public.upgrade_agg_orders VALUES(4,'a',10)" >/dev/null
    refresh_agg_sum
    psql "SELECT pgtrickle.reinitialize_stream_table('public.upgrade_agg_mixed_st')" >/dev/null
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_agg_mixed_st')" >/dev/null
    psql "SELECT NOT EXISTS (
        SELECT 1 FROM public.upgrade_agg_sum_st
         WHERE pg_catalog.jsonb_typeof(__pgt_aux_special_total) <> 'object'
    ) AND NOT EXISTS (
        SELECT 1 FROM public.upgrade_agg_mixed_st
         WHERE pg_catalog.jsonb_typeof(__pgt_aux_special_total) <> 'object'
            OR pg_catalog.jsonb_typeof(__pgt_aux_special_mean) <> 'object'
    )" | grep -qx t

    # Prove that private finite state survives a change while Infinity is
    # present and recovers after Infinity is deleted, without another FULL.
    psql "INSERT INTO public.upgrade_agg_orders VALUES(5,'a','Infinity'::numeric)" >/dev/null
    refresh_agg_sum
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_agg_mixed_st')" >/dev/null
    psql "UPDATE public.upgrade_agg_orders SET amt=12 WHERE id=4" >/dev/null
    refresh_agg_sum
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_agg_mixed_st')" >/dev/null
    psql "DELETE FROM public.upgrade_agg_orders WHERE id=5" >/dev/null
    refresh_agg_sum
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_agg_mixed_st')" >/dev/null
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_agg_control_st')" >/dev/null

    # Verify both directions under bag semantics, including the independent
    # COUNT/MAX control that should never have been marked for reinitialization.
    psql "SELECT NOT EXISTS (
        (SELECT customer,total,n FROM public.upgrade_agg_sum_st
         EXCEPT ALL SELECT customer,SUM(amt),COUNT(*)
           FROM public.upgrade_agg_orders GROUP BY customer)
        UNION ALL
        (SELECT customer,SUM(amt),COUNT(*)
           FROM public.upgrade_agg_orders GROUP BY customer
         EXCEPT ALL SELECT customer,total,n FROM public.upgrade_agg_sum_st)
    )" | grep -qx t
    psql "SELECT NOT EXISTS (
        (SELECT customer,total,mean,n FROM public.upgrade_agg_mixed_st
         EXCEPT ALL SELECT customer,SUM(amt),AVG(amt),COUNT(*)
           FROM public.upgrade_agg_orders GROUP BY customer)
        UNION ALL
        (SELECT customer,SUM(amt),AVG(amt),COUNT(*)
           FROM public.upgrade_agg_orders GROUP BY customer
         EXCEPT ALL SELECT customer,total,mean,n FROM public.upgrade_agg_mixed_st)
    )" | grep -qx t
    psql "SELECT NOT EXISTS (
        (SELECT customer,n,largest FROM public.upgrade_agg_control_st
         EXCEPT ALL SELECT customer,COUNT(*),MAX(amt)
           FROM public.upgrade_agg_orders GROUP BY customer)
        UNION ALL
        (SELECT customer,COUNT(*),MAX(amt)
           FROM public.upgrade_agg_orders GROUP BY customer
         EXCEPT ALL SELECT customer,n,largest FROM public.upgrade_agg_control_st)
    )" | grep -qx t
    psql "SELECT total=15::numeric FROM public.upgrade_agg_sum_st WHERE customer='a'" | grep -qx t
    psql "SELECT total=15::numeric AND mean=5::numeric
            FROM public.upgrade_agg_mixed_st WHERE customer='a'" | grep -qx t

    # Repeating the explicit repair must remain idempotent and state-complete.
    psql "SELECT pgtrickle.reinitialize_stream_table('public.upgrade_agg_mixed_st')" >/dev/null
    psql "SELECT pgtrickle.refresh_stream_table('public.upgrade_agg_mixed_st')" >/dev/null
    psql "SELECT total=15::numeric AND mean=5::numeric
            FROM public.upgrade_agg_mixed_st WHERE customer='a'" | grep -qx t
    [[ "$(psql "SELECT 'public.upgrade_agg_sum_st'::regclass::oid")" == "$UPGRADE_SUM_RELID_BEFORE" ]] || {
        echo "upgrade changed SUM storage relation identity" >&2
        exit 1
    }
    [[ "$(psql "SELECT 'public.upgrade_agg_mixed_st'::regclass::oid")" == "$UPGRADE_MIXED_RELID_BEFORE" ]] || {
        echo "reinitialize changed mixed aggregate storage relation identity" >&2
        exit 1
    }
    psql "SELECT count(*)=3 FROM pgtrickle.pgt_stream_tables
           WHERE pgt_name IN ('upgrade_agg_sum_st','upgrade_agg_mixed_st','upgrade_agg_control_st')
             AND NOT needs_reinit" | grep -qx t
    psql "SELECT pgtrickle.resume_scheduler(
              ARRAY['public.upgrade_agg_mixed_st',
                    'public.upgrade_agg_control_st'])" >/dev/null
    echo "Published v0.108.3 SUM/AVG storage repaired; incremental non-finite state and COUNT/MAX control verified."
fi

if [[ "$COVERING_INDEX_UPGRADE" == true ]]; then
    psql "SELECT indnatts = 1 AND indnkeyatts = 1 AND indisunique AND indisreplident
        FROM pg_index WHERE indexrelid = 'public.cov1763_diff_row_id_idx'::regclass" | grep -qx t
    psql "SELECT indnatts = 1 AND indnkeyatts = 1 AND NOT indisunique AND NOT indisreplident
        FROM pg_index WHERE indexrelid = 'public.cov1763_full_row_id_idx'::regclass" | grep -qx t
    psql "SELECT indnatts = 1 AND indnkeyatts = 1 AND indisunique AND indisreplident
        FROM pg_index WHERE indexrelid = 'public.cov1763_imm_row_id_idx'::regclass" | grep -qx t
    psql "SELECT indnatts = 3 AND pg_relation_filenode(indexrelid) = ${COV1763_SAFE_FILENODE_BEFORE}
        FROM pg_index WHERE indexrelid = 'public.cov1763_safe_row_id_idx'::regclass" | grep -qx t
    psql "SELECT (pgtrickle.rebuild_row_id_indexes()::jsonb)->>'indexes_replaced' = '0'" | grep -qx t
    psql "INSERT INTO public.cov1763_src SELECT 2, string_agg(md5(g::text), '') FROM generate_series(1, 1024) g;
        SELECT pgtrickle.refresh_stream_table('public.cov1763_diff');
        SELECT pgtrickle.refresh_stream_table('public.cov1763_full');
        UPDATE public.cov1763_src SET payload = (SELECT string_agg(md5((g + 5000)::text), '') FROM generate_series(1, 1024) g) WHERE id = 2;
        SELECT pgtrickle.refresh_stream_table('public.cov1763_diff');
        SELECT pgtrickle.refresh_stream_table('public.cov1763_full');" >/dev/null
    for st in cov1763_diff cov1763_full cov1763_imm; do
        psql "SELECT NOT EXISTS ((SELECT id, payload FROM public.${st} EXCEPT ALL SELECT id, payload FROM public.cov1763_src)
            UNION ALL (SELECT id, payload FROM public.cov1763_src EXCEPT ALL SELECT id, payload FROM public.${st}))" | grep -qx t
    done
    echo "Legacy covering indexes replaced across ${FROM_VERSION} -> ${TO_VERSION}; 32 KiB payloads verified across DIFFERENTIAL, FULL, and IMMEDIATE."
fi

PENDING_AFTER="$(psql "SELECT count(*) FROM ${BUFFER}")"
GRAPH_AFTER="$(psql "SELECT encode(graph_digest, 'hex') FROM \
    pgtrickle.graph_contract(ARRAY['public.v106_upgrade_st'::regclass])")"
STREAM_STATE_AFTER="$(psql "SELECT pgt_id || ':' || status || ':' || orchestration_mode \
    FROM pgtrickle.pgt_stream_tables WHERE pgt_name = 'v106_upgrade_st'")"
DEPENDENCIES_AFTER="$(psql "SELECT count(*) FROM pgtrickle.pgt_dependencies \
    WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_stream_tables \
                    WHERE pgt_name = 'v106_upgrade_st')")"
CURSOR_AFTER="$(psql "SELECT state || ':' || acknowledged_batch_token FROM \
    pgtrickle.pgt_output_delta_consumers WHERE consumer_id = '${CONSUMER_ID}'::uuid")"
BATCHES_AFTER="$(psql "SELECT md5(COALESCE(string_agg(row_to_json(b)::text, '|' \
    ORDER BY batch_token), '')) FROM pgtrickle.pgt_output_delta_batches b \
    WHERE pgt_id = (SELECT pgt_id FROM pgtrickle.pgt_output_delta_consumers \
                    WHERE consumer_id = '${CONSUMER_ID}'::uuid)")"
PAYLOAD_AFTER="$(psql "SELECT md5(COALESCE(string_agg(row_to_json(p)::text, '|' \
    ORDER BY batch_token, ordinal), '')) FROM ${DELTA_RELATION} p")"
[[ "$PENDING_AFTER" == "$PENDING_BEFORE" ]] || { echo "pending CDC rows changed across upgrade" >&2; exit 1; }
if [[ "$IDENTITY_MIGRATION" == true ]]; then
    [[ "$GRAPH_AFTER" != "$GRAPH_BEFORE" ]] || { echo "identity migration did not invalidate graph binding" >&2; exit 1; }
    psql "SELECT row_identity_version IS NULL AND needs_reinit FROM pgtrickle.pgt_stream_tables \
        WHERE pgt_name = 'v106_upgrade_st'" | grep -qx t
else
    [[ "$GRAPH_AFTER" == "$GRAPH_BEFORE" ]] || { echo "graph binding changed across upgrade" >&2; exit 1; }
fi
[[ "$STREAM_STATE_AFTER" == "$STREAM_STATE_BEFORE" ]] || { echo "stream publication state changed across upgrade" >&2; exit 1; }
[[ "$DEPENDENCIES_AFTER" == "$DEPENDENCIES_BEFORE" ]] || { echo "graph dependencies changed across upgrade" >&2; exit 1; }
[[ "$CURSOR_AFTER" == "$CURSOR_BEFORE" ]] || { echo "consumer cursor changed across upgrade" >&2; exit 1; }
[[ "$BATCHES_AFTER" == "$BATCHES_BEFORE" ]] || { echo "output batches changed across upgrade" >&2; exit 1; }
[[ "$PAYLOAD_AFTER" == "$PAYLOAD_BEFORE" ]] || { echo "typed output payload changed across upgrade" >&2; exit 1; }
if [[ "$IDENTITY_MIGRATION" != true ]]; then
    psql "SELECT pgtrickle.ack_output_delta_resnapshot( \
        '${FENCED_CONSUMER_ID}'::uuid, '${FENCED_TOKEN}'::uuid);" | grep -qx ACTIVE
fi

refresh_graph
if [[ "$IDENTITY_MIGRATION" == true ]]; then
    psql "SELECT row_identity_version = 3 AND NOT needs_reinit FROM pgtrickle.pgt_stream_tables \
        WHERE pgt_name = 'v106_upgrade_st'" | grep -qx t
    if psql "SELECT pgtrickle.ack_output_delta_resnapshot('${FENCED_CONSUMER_ID}'::uuid, '${FENCED_TOKEN}'::uuid)" >"$WORK_DIR/stale-token.log" 2>&1; then
        echo "identity migration accepted a pre-upgrade resnapshot token" >&2
        exit 1
    fi
    grep -q 'PGT_EXT_TOKEN_INVALID' "$WORK_DIR/stale-token.log"
    for consumer in "$CONSUMER_ID" "$FENCED_CONSUMER_ID"; do
        token="$(psql "SELECT resnapshot_token FROM pgtrickle.begin_output_delta_resnapshot('${consumer}'::uuid)")"
        psql "SELECT pgtrickle.ack_output_delta_resnapshot('${consumer}'::uuid, '${token}'::uuid)" | grep -qx ACTIVE
    done
fi
psql "SELECT NOT EXISTS ( \
    (SELECT id, value FROM public.v106_upgrade_st EXCEPT ALL \
     SELECT id, value FROM public.v106_upgrade_source) UNION ALL \
    (SELECT id, value FROM public.v106_upgrade_source EXCEPT ALL \
     SELECT id, value FROM public.v106_upgrade_st))" | grep -qx t
if [[ -n "$WAL_SLOT" ]]; then
    [[ "$(psql "SELECT row_to_json(s)::text FROM (SELECT frontier,is_populated,needs_reinit
        FROM pgtrickle.pgt_stream_tables WHERE pgt_name='retirement_upgrade_st') s")" == "$WAL_BASELINE" ]]
    psql "SELECT NOT EXISTS((SELECT id,value FROM retirement_upgrade_st EXCEPT ALL SELECT id,value FROM retirement_upgrade_source)
        UNION ALL (SELECT id,value FROM retirement_upgrade_source EXCEPT ALL SELECT id,value FROM retirement_upgrade_st))" | grep -qx t
    psql "SELECT c.relpersistence='p' AND NOT EXISTS(SELECT 1 FROM aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a WHERE grantee=0)
        FROM pg_class c WHERE c.oid='pgtrickle.pgt_wal_slot_retirements'::regclass" | grep -qx t
    psql "SELECT 'WHERE false'=e.extcondition[array_position(e.extconfig,'pgtrickle.pgt_wal_slot_retirements'::regclass::oid)]
        FROM pg_extension e WHERE e.extname='pg_trickle'" | grep -qx t
    psql "BEGIN; SELECT pgtrickle.drop_stream_table('retirement_upgrade_st'); ROLLBACK" >/dev/null
    psql "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='$WAL_SLOT')
        AND NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements)" | grep -qx t
    psql "SELECT pgtrickle.drop_stream_table('retirement_upgrade_st')" >/dev/null
    psql "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='$WAL_SLOT')
        AND EXISTS(SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements WHERE slot_name='$WAL_SLOT')" | grep -qx t
    psql "ALTER SYSTEM SET pg_trickle.enabled='true'" >/dev/null
    psql 'SELECT pg_reload_conf()' >/dev/null
    for attempt in $(seq 1 90); do
        retired="$(psql "SELECT NOT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='$WAL_SLOT')
            AND NOT EXISTS(SELECT 1 FROM pgtrickle.pgt_wal_slot_retirements WHERE slot_name='$WAL_SLOT')")"
        [[ "$retired" == t ]] && break
        sleep 1
    done
    [[ "$retired" == t ]] || { echo "upgraded scheduler did not retire committed slot" >&2; exit 1; }
    echo "Published WAL state survived upgrade; durable private retirement catalog, rollback and committed drain passed."
fi
if [[ "$SYNTHETIC_BASELINE" == true ]]; then
    echo "Synthetic v${FROM_VERSION} catalog with published v0.108.3 binary upgraded to v${TO_VERSION} with pending changes and durable consumer data preserved."
else
    echo "Published v${FROM_VERSION} binary upgraded to v${TO_VERSION} with pending changes and durable consumer data preserved."
fi
