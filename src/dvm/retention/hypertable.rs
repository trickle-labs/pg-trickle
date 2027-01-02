//! Analytical evidence only. No locks, CDC witness, policy or prepared cut.
//! The caller supplies logical membership independently of the range reader.

use super::{
    DATE_OID, RetentionBound, RetentionBucket, RetentionPartition, RetentionRangeError,
    TIMESTAMP_OID, TIMESTAMPTZ_OID, bound_value, typed_range_is_expired,
};
use serde::Deserialize;
use std::collections::HashSet;

#[cfg(not(test))]
pub(crate) mod backend;

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;

#[derive(Debug, PartialEq, Eq)]
pub enum Rejection {
    UnsupportedDimension,
    MissingRange,
    AmbiguousMetadata,
    ContradictoryMetadata,
    UnsupportedEndpoint,
    InvalidRange(RetentionRangeError),
    Overlap,
    PartialChunk,
    NoCutBoundary,
    UnsupportedBucket,
    PartialGroup,
}

/// The two-argument overload has a UTC Monday origin (2000-01-03).
/// For hours and single days it is congruent to PostgreSQL's epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Group {
    dimension: Dimension,
    width: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Dimension {
    source: u32,
    attnum: i16,
    type_oid: u32,
}

/// One observation of the extension-owned metadata. SQL errors must propagate.
#[derive(Deserialize)]
pub struct Observation {
    dimensions: Vec<Axis>,
    chunks: Vec<Chunk>,
}

#[derive(Deserialize)]
struct Axis {
    source: u32,
    column_name: String,
    attnum: Option<i16>,
    type_oid: u32,
    supported: Option<bool>,
}

#[derive(Deserialize)]
struct Chunk {
    oid: Option<u32>,
    consistent: Option<bool>,
    lower: Option<i64>,
    upper: Option<i64>,
}

/// Half-open logical intervals. The view encodes even naive values as UTC
/// instants. Decode only exact midnights as dates. PostgreSQL 18 limits
/// follow IS_VALID_DATE and IS_VALID_TIMESTAMP in datatype/timestamp.h.
fn endpoint(oid: u32, micros: Option<i64>) -> Result<RetentionBound, Rejection> {
    let value = micros.ok_or(Rejection::MissingRange)?;
    if !(-211_813_488_000_000_000..9_223_371_331_200_000_000).contains(&value) {
        return Err(Rejection::UnsupportedEndpoint);
    }
    match oid {
        DATE_OID if value % DAY == 0 => Ok(RetentionBound::Date((value / DAY) as i32)),
        TIMESTAMP_OID => Ok(RetentionBound::Timestamp(value)),
        TIMESTAMPTZ_OID => Ok(RetentionBound::Timestamptz(value)),
        _ => Err(Rejection::UnsupportedEndpoint),
    }
}

#[derive(Debug)]
pub struct Layout {
    dimension: Dimension,
    ranges: Vec<(u32, RetentionBound, RetentionBound)>,
}

impl Observation {
    pub fn normalize(self, source: u32, members: &[u32]) -> Result<Layout, Rejection> {
        let [axis] = self.dimensions.as_slice() else {
            return Err(Rejection::UnsupportedDimension);
        };
        if source == 0 || axis.source != source {
            return Err(Rejection::ContradictoryMetadata);
        }
        let attnum = axis
            .attnum
            .filter(|n| *n > 0)
            .ok_or(Rejection::UnsupportedDimension)?;
        if axis.supported != Some(true)
            || axis.column_name.is_empty()
            || !matches!(axis.type_oid, DATE_OID | TIMESTAMP_OID | TIMESTAMPTZ_OID)
        {
            return Err(Rejection::UnsupportedDimension);
        }
        let mut remaining: HashSet<_> = members.iter().copied().collect();
        if members.len() != remaining.len() {
            return Err(Rejection::AmbiguousMetadata);
        }
        let mut ranges = Vec::with_capacity(members.len());
        for chunk in self.chunks {
            let oid = chunk.oid.ok_or(Rejection::MissingRange)?;
            if oid == 0 || oid == source || chunk.consistent != Some(true) {
                return Err(Rejection::ContradictoryMetadata);
            }
            if !remaining.remove(&oid) {
                return Err(Rejection::AmbiguousMetadata);
            }
            ranges.push((
                oid,
                endpoint(axis.type_oid, chunk.lower)?,
                endpoint(axis.type_oid, chunk.upper)?,
            ));
        }
        if !remaining.is_empty() || ranges.is_empty() {
            return Err(Rejection::MissingRange);
        }
        ranges.sort_unstable_by_key(|(_, lower, _)| bound_value(*lower));
        let mut previous = None;
        for &(_, lower, upper) in &ranges {
            if bound_value(lower) >= bound_value(upper) {
                return Err(Rejection::InvalidRange(RetentionRangeError::InvalidRange));
            }
            if previous.is_some_and(|end| end > bound_value(lower)) {
                return Err(Rejection::Overlap);
            }
            previous = Some(bound_value(upper));
        }
        Ok(Layout {
            dimension: Dimension {
                source,
                attnum,
                type_oid: axis.type_oid,
            },
            ranges,
        })
    }
}

/// Only the entire expired prefix aligns. A member need not align alone.
/// No conversion to PreparedRetentionCut or persisted retention state.
#[derive(Debug, PartialEq, Eq)]
pub struct AlignedPrefix(Vec<RetentionPartition>);

impl AlignedPrefix {
    pub fn layout(&self) -> &[RetentionPartition] {
        &self.0
    }
}

impl Layout {
    pub fn exact(&self) -> Group {
        Group {
            dimension: self.dimension,
            width: 1,
        }
    }

    /// Input must be the direct column and a non-null interval Const from
    /// the analyzed call. Check FUNCTION_SQL against that call's OID first.
    pub fn bucket(
        &self,
        trusted: bool,
        months: i32,
        days: i32,
        micros: i64,
    ) -> Result<Group, Rejection> {
        let width = match (trusted, months, days, micros, self.dimension.type_oid) {
            (true, 0, 1, 0, DATE_OID) => 1,
            (true, 0, 1, 0, TIMESTAMP_OID | TIMESTAMPTZ_OID) => DAY,
            (true, 0, 0, HOUR, TIMESTAMP_OID | TIMESTAMPTZ_OID) => HOUR,
            _ => return Err(Rejection::UnsupportedBucket),
        };
        Ok(Group {
            dimension: self.dimension,
            width,
        })
    }

    /// Prove a prefix of whole chunks. Adjacent chunks can jointly cover
    /// a bucket. Each gap ends a run, even if it contains no rows today.
    pub fn analyze(&self, group: Group, cut: RetentionBound) -> Result<AlignedPrefix, Rejection> {
        if group.dimension != self.dimension {
            return Err(Rejection::ContradictoryMetadata);
        }
        match cut {
            RetentionBound::Date(d) if !(-2_451_545..2_145_031_949).contains(&d) => {
                return Err(Rejection::UnsupportedEndpoint);
            }
            RetentionBound::Timestamp(t) | RetentionBound::Timestamptz(t) => {
                endpoint(self.dimension.type_oid, Some(t))?;
            }
            _ => {}
        }
        // Only use native exact-key expiration here. time_bucket alignment
        // is a separate condition on the union, not native date_trunc.
        let mut partitions = Vec::with_capacity(self.ranges.len());
        let mut end = None;
        let aligned = |value: i64| value.rem_euclid(group.width) == 0;
        for &(oid, lower, upper) in &self.ranges {
            let expired = typed_range_is_expired(
                self.dimension.type_oid,
                RetentionBucket::Exact,
                lower,
                upper,
                cut,
            )
            .map_err(Rejection::InvalidRange)?;
            if expired {
                let start = bound_value(lower);
                if end != Some(start) && (!aligned(start) || end.is_some_and(|v| !aligned(v))) {
                    return Err(Rejection::PartialGroup);
                }
                end = Some(bound_value(upper));
            } else if bound_value(lower) < bound_value(cut) {
                return Err(Rejection::PartialChunk);
            }
            partitions.push(RetentionPartition {
                oid,
                lower,
                upper,
                expired,
            });
        }
        if end != Some(bound_value(cut)) {
            return Err(Rejection::NoCutBoundary);
        }
        if !aligned(bound_value(cut)) {
            return Err(Rejection::PartialGroup);
        }
        Ok(AlignedPrefix(partitions))
    }
}

// Execute before referencing any extension relation, with pg_catalog first.
// The public dimensions view omits partitioning functions, so the pinned
// dimension and hypertable catalogs are needed to rule out transformations.
pub const TRUST_SQL: &str = "
SELECT count(DISTINCT c.oid) = 3
FROM pg_catalog.pg_extension e
JOIN pg_catalog.pg_depend d ON d.refclassid = 'pg_catalog.pg_extension'::regclass
    AND d.refobjid = e.oid AND d.deptype = 'e' AND d.classid = 'pg_catalog.pg_class'::regclass
JOIN pg_catalog.pg_class c ON c.oid = d.objid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE e.extname = 'timescaledb' AND e.extversion IN ('2.31.2','2.32.1','2.32.3')
    AND n.nspowner = e.extowner AND c.relowner = e.extowner AND NOT c.relrowsecurity
    AND pg_catalog.has_schema_privilege(n.oid,'USAGE')
    AND pg_catalog.has_table_privilege(c.oid,'SELECT')
    AND ((n.nspname = 'timescaledb_information' AND c.relname = 'chunks' AND c.relkind = 'v')
      OR (n.nspname = '_timescaledb_catalog' AND c.relname IN ('hypertable','dimension') AND c.relkind = 'r'))";

pub const FUNCTION_SQL: &str = "
SELECT EXISTS (
    SELECT FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_proc'::regclass
        AND d.objid = p.oid AND d.deptype = 'e'
        AND d.refclassid = 'pg_catalog.pg_extension'::regclass
    JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid
    WHERE p.oid = $1 AND e.extname = 'timescaledb' AND p.proowner = e.extowner
      AND p.proname = 'time_bucket' AND p.prokind = 'f' AND p.provolatile = 'i'
      AND p.proisstrict AND NOT p.proretset AND p.pronargs = 2
      AND p.proargtypes[0] = 'pg_catalog.interval'::regtype
      AND p.proargtypes[1] = $2::oid AND p.prorettype = $2::oid)";

// EXTRACT returns numeric in PG18. Subtract the epoch displacement before
// casting, so dates near the upper timestamp limit cannot overflow bigint.
pub const OBSERVE_SQL: &str = "
WITH root AS (
    SELECT c.oid, c.relkind, c.relpersistence, n.nspname, c.relname
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = $1
), axis AS (
    SELECT r.oid::bigint AS source, d.column_name, a.attnum, d.column_type::oid::bigint AS type_oid,
           h.num_dimensions = 1 AND d.interval_length > 0 AND d.num_slices IS NULL
           AND d.partitioning_func IS NULL AND d.partitioning_func_schema IS NULL
           AND r.relkind = 'r' AND r.relpersistence = 'p'
           AND a.atttypid = d.column_type AND a.attnotnull AND a.attgenerated = '' AS supported
    FROM root r JOIN _timescaledb_catalog.hypertable h
        ON h.schema_name = r.nspname AND h.table_name = r.relname
    JOIN _timescaledb_catalog.dimension d ON d.hypertable_id = h.id
    LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid AND a.attname = d.column_name
        AND a.attnum > 0 AND NOT a.attisdropped
), bounds AS (
    SELECT c.oid::bigint AS oid,
           i.inhparent = r.oid AND NOT i.inhdetachpending
           AND c.relkind = 'r' AND c.relpersistence = 'p'
           AND ch.range_start_integer IS NULL AND ch.range_end_integer IS NULL
           AND ch.primary_dimension = a.column_name AND ch.primary_dimension_type::oid = a.type_oid
           AND pg_catalog.pg_typeof(ch.range_start) = 'pg_catalog.timestamptz'::regtype
           AND pg_catalog.pg_typeof(ch.range_end) = 'pg_catalog.timestamptz'::regtype AS consistent,
           CASE WHEN pg_catalog.isfinite(ch.range_start) THEN
             (extract(epoch FROM ch.range_start)*1000000 - 946684800000000)::bigint END AS lower,
           CASE WHEN pg_catalog.isfinite(ch.range_end) THEN
             (extract(epoch FROM ch.range_end)*1000000 - 946684800000000)::bigint END AS upper
    FROM root r JOIN timescaledb_information.chunks ch
        ON ch.hypertable_schema = r.nspname AND ch.hypertable_name = r.relname
    LEFT JOIN axis a ON a.column_name = ch.primary_dimension
    LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = ch.chunk_schema
    LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = ch.chunk_name
    LEFT JOIN pg_catalog.pg_inherits i ON i.inhrelid = c.oid
)
SELECT pg_catalog.jsonb_build_object(
    'dimensions', COALESCE((SELECT pg_catalog.jsonb_agg(a) FROM axis a),'[]'),
    'chunks', COALESCE((SELECT pg_catalog.jsonb_agg(b) FROM bounds b),'[]'))";

#[cfg(test)]
mod tests {
    use super::*;
    use Rejection::*;
    use RetentionBound::*;

    fn observe(oid: u32, pairs: &[(i64, i64)]) -> Observation {
        Observation {
            dimensions: vec![Axis {
                source: 1,
                column_name: "ts".into(),
                attnum: Some(2),
                type_oid: oid,
                supported: Some(true),
            }],
            chunks: pairs
                .iter()
                .enumerate()
                .map(|(i, &(lo, hi))| Chunk {
                    oid: Some(i as u32 + 2),
                    consistent: Some(true),
                    lower: Some(lo),
                    upper: Some(hi),
                })
                .collect(),
        }
    }

    #[test]
    fn typed_precision_and_limits() {
        for (oid, start, cut) in [
            (DATE_OID, Date(-1), Date(0)),
            (TIMESTAMP_OID, Timestamp(-DAY), Timestamp(0)),
            (TIMESTAMPTZ_OID, Timestamptz(-DAY), Timestamptz(0)),
        ] {
            let l = observe(oid, &[(0, DAY), (-DAY, 0)])
                .normalize(1, &[2, 3])
                .unwrap();
            let prefix = l.analyze(l.bucket(true, 0, 1, 0).unwrap(), cut).unwrap();
            let parts = prefix.layout();
            assert_eq!(
                parts[0],
                RetentionPartition {
                    oid: 3,
                    lower: start,
                    upper: cut,
                    expired: true
                }
            );
            assert!(!parts[1].expired);
            assert!(
                matches!(
                    l.analyze(l.exact(), Timestamp(0)),
                    Err(InvalidRange(RetentionRangeError::TypeMismatch))
                ) == (oid != TIMESTAMP_OID)
            );
        }
        assert_eq!(endpoint(DATE_OID, Some(-1)), Err(UnsupportedEndpoint));
        for t in [
            i64::MIN,
            -211_813_488_000_000_001,
            9_223_371_331_200_000_000,
            i64::MAX,
        ] {
            assert_eq!(endpoint(TIMESTAMP_OID, Some(t)), Err(UnsupportedEndpoint));
        }
        for t in [
            -211_813_488_000_000_000,
            -1,
            0,
            1,
            9_223_371_331_199_999_999,
        ] {
            assert_eq!(endpoint(TIMESTAMPTZ_OID, Some(t)), Ok(Timestamptz(t)));
        }
    }

    #[test]
    fn reject_uncertain_metadata() {
        let rows = || observe(TIMESTAMP_OID, &[(0, 1), (1, 2)]);
        for (members, err) in [
            (&[2, 2][..], AmbiguousMetadata),
            (&[2][..], AmbiguousMetadata),
            (&[2, 3, 4][..], MissingRange),
        ] {
            assert_eq!(rows().normalize(1, members).unwrap_err(), err);
        }
        let mut r = rows();
        r.chunks[1].upper = None;
        assert_eq!(r.normalize(1, &[2, 3]).unwrap_err(), MissingRange);
        let mut r = rows();
        r.chunks[1].consistent = Some(false);
        assert_eq!(r.normalize(1, &[2, 3]).unwrap_err(), ContradictoryMetadata);
        assert_eq!(
            rows().normalize(4, &[2, 3]).unwrap_err(),
            ContradictoryMetadata
        );
        assert_eq!(
            observe(20, &[(1, 2)]).normalize(1, &[2]).unwrap_err(),
            UnsupportedDimension
        );
        for hi in [0, 1] {
            assert_eq!(
                observe(DATE_OID, &[(DAY, hi * DAY)])
                    .normalize(1, &[2])
                    .unwrap_err(),
                InvalidRange(RetentionRangeError::InvalidRange)
            );
        }
        assert_eq!(
            observe(TIMESTAMP_OID, &[(1, 3), (0, 2)])
                .normalize(1, &[2, 3])
                .unwrap_err(),
            Overlap
        );
        assert_eq!(
            observe(TIMESTAMP_OID, &[]).normalize(1, &[]).unwrap_err(),
            MissingRange
        );
    }

    #[test]
    fn group_union_requires_both_outer_edges_and_whole_chunks() {
        let prove = |ranges: &[(i64, i64)], cut| {
            let members = (2..2 + ranges.len() as u32).collect::<Vec<_>>();
            let l = observe(TIMESTAMP_OID, ranges).normalize(1, &members)?;
            l.analyze(l.bucket(true, 0, 0, HOUR)?, Timestamp(cut))
        };
        let split = [(-HOUR, -1), (-1, 0), (0, 2 * HOUR)];
        assert!(prove(&split, 0).is_ok());
        assert_eq!(prove(&split, -1), Err(PartialGroup));
        assert_eq!(prove(&split, 1), Err(PartialChunk));
        assert_eq!(prove(&split, HOUR), Err(PartialChunk));
        assert!(prove(&split, 2 * HOUR).is_ok());
        assert_eq!(prove(&[(1, HOUR)], HOUR), Err(PartialGroup));
        assert_eq!(prove(&[(0, 1), (2, HOUR)], HOUR), Err(PartialGroup));
        let gap = [(0, HOUR), (2 * HOUR, 3 * HOUR)];
        assert!(prove(&gap, 3 * HOUR).is_ok());
        assert_eq!(prove(&gap, 2 * HOUR), Err(NoCutBoundary));
        let l = observe(TIMESTAMP_OID, &gap).normalize(1, &[2, 3]).unwrap();
        for args in [
            (false, 0, 1, 0),
            (true, 1, 0, 0),
            (true, 0, 7, 0),
            (true, 0, 0, 0),
            (true, 0, 0, -HOUR),
        ] {
            assert_eq!(
                l.bucket(args.0, args.1, args.2, args.3),
                Err(UnsupportedBucket)
            );
        }
    }
}
