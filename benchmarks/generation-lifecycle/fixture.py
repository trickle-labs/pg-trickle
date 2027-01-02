"""Keyed UNION ALL projected from 59ef6e26 e2e_stable_oid_publication.rs."""

import sys

WIDE = sys.argv[1] == "wide"
N = 20000 if WIDE else 100
WIDTH = 52 if WIDE else 1
payload = [f"payload_{i:03}" for i in range(1, WIDTH + 1)]
defs = ", ".join(f"{name} text NOT NULL" for name in payload)
values = ", ".join(
    " || ".join(f"pg_catalog.md5(g::text || ':{i}:{part}')" for part in range(1, 5))
    for i in range(1, WIDTH + 1)
)
branches = [("a", 1, N // 2), ("b", N // 2 + 1, N)]
SETUP = "".join(
    rf"""
    CREATE TABLE public.stable_source_{branch} (
        fa_nr_src integer NOT NULL, satz_id bigint PRIMARY KEY,
        erst_ae_dat integer NOT NULL, satz_art smallint NOT NULL,
        kto_nr integer NOT NULL, stat_menge numeric(12,2) NOT NULL,
        ges_wert numeric(14,2) NOT NULL, konto_roh text NOT NULL,
        ingested_at timestamptz NOT NULL, {defs}
    );
    INSERT INTO public.stable_source_{branch}
    SELECT 1 + g % 500, g::bigint, 20200101 + g % 365, (g % 8)::smallint,
           g % 200000, (g % 100000)::numeric / 100, (g % 1000000)::numeric / 100,
           lpad((g % 1000)::text, 3, '0') || E'\t ',
           TIMESTAMPTZ '2026-01-01 00:00:00+00', {values}
    FROM generate_series({lo}, {hi}) AS rows(g);
    ANALYZE public.stable_source_{branch};
    """
    for branch, lo, hi in branches
)


def clean(name):
    return (
        rf"pg_catalog.rtrim(pg_catalog.translate(s.{name}, E'\t\n\r', '   ')) AS {name}"
    )


QUERY = " UNION ALL ".join(
    f"""SELECT s.fa_nr_src::bigint AS fa_nr_src,s.satz_id,s.erst_ae_dat::bigint AS erst_ae_dat,
    s.satz_art,s.kto_nr,s.stat_menge,s.ges_wert,{clean("konto_roh")},s.ingested_at,
    {", ".join(map(clean, payload))} FROM public.stable_source_{branch} s"""
    for branch, _, _ in branches
)
INDEXES = [
    "(pgtrickle.row_probe_v1(__pgt_row_id))",
    "(satz_id)",
    "(fa_nr_src, erst_ae_dat)",
    "(kto_nr, satz_art)",
    "(ingested_at)",
]
