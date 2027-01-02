//! Analytical evidence only. No locks, CDC witness, policy or prepared cut.
//! The caller supplies logical membership independently of the range reader.

use super::{
    DATE_OID, RetentionBound, RetentionBucket, RetentionPartition, RetentionRangeError,
    TIMESTAMP_OID, TIMESTAMPTZ_OID, bound_value, typed_range_is_expired,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

#[cfg(not(test))]
pub(crate) mod backend;

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;

fn bound_type(bound: RetentionBound) -> u32 {
    match bound {
        RetentionBound::Date(_) => DATE_OID,
        RetentionBound::Timestamp(_) => TIMESTAMP_OID,
        RetentionBound::Timestamptz(_) => TIMESTAMPTZ_OID,
    }
}

fn aligned(value: i64, width: i64) -> bool {
    value.rem_euclid(width) == 0
}

fn validate_bound(type_oid: u32, bound: RetentionBound) -> Result<(), Rejection> {
    match bound {
        RetentionBound::Date(_) if type_oid != DATE_OID => {
            Err(Rejection::InvalidRange(RetentionRangeError::TypeMismatch))
        }
        RetentionBound::Date(value) if value == i32::MIN || value == i32::MAX => {
            Err(Rejection::InvalidRange(RetentionRangeError::InfiniteBound))
        }
        RetentionBound::Date(value) if (-2_451_545..2_145_031_949).contains(&value) => Ok(()),
        RetentionBound::Date(_) => Err(Rejection::UnsupportedEndpoint),
        RetentionBound::Timestamp(_) if type_oid != TIMESTAMP_OID => {
            Err(Rejection::InvalidRange(RetentionRangeError::TypeMismatch))
        }
        RetentionBound::Timestamptz(_) if type_oid != TIMESTAMPTZ_OID => {
            Err(Rejection::InvalidRange(RetentionRangeError::TypeMismatch))
        }
        RetentionBound::Timestamp(value) | RetentionBound::Timestamptz(value)
            if value == i64::MIN || value == i64::MAX =>
        {
            Err(Rejection::InvalidRange(RetentionRangeError::InfiniteBound))
        }
        RetentionBound::Timestamp(value) | RetentionBound::Timestamptz(value) => {
            endpoint(type_oid, Some(value)).map(|_| ())
        }
    }
}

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
    ExpiredRangeRemains,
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
    hypertable_id: i64,
    dimension_id: i64,
    attnum: i16,
    type_oid: u32,
}

/// Per-consumer logical membership captured with its committed result state.
/// Physical filenodes are intentionally absent because compression may change them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopologyBaseline {
    pub version: u8,
    pub source_oid: u32,
    pub hypertable_id: i64,
    pub dimension_id: i64,
    pub dimension_attnum: i16,
    pub type_oid: u32,
    pub query_hash: i64,
    pub cutoff: RetentionBound,
    pub members: Vec<LogicalRange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogicalRange {
    pub oid: u32,
    pub creation_time: String,
    pub lower: RetentionBound,
    pub upper: RetentionBound,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyDelta {
    pub added: Vec<u32>,
    pub removed: Vec<LogicalRange>,
    pub changed: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedGroupProof {
    pub removed: Vec<LogicalRange>,
    pub covered_ranges: Vec<(RetentionBound, RetentionBound)>,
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
    hypertable_id: Option<i64>,
    dimension_id: Option<i64>,
    column_name: String,
    attnum: Option<i16>,
    type_oid: u32,
    supported: Option<bool>,
}

#[derive(Deserialize)]
struct Chunk {
    oid: Option<u32>,
    creation_time: Option<String>,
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
    ranges: Vec<(u32, String, RetentionBound, RetentionBound)>,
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
            || axis.hypertable_id.is_none_or(|id| id <= 0)
            || axis.dimension_id.is_none_or(|id| id <= 0)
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
                chunk.creation_time.ok_or(Rejection::MissingRange)?,
                endpoint(axis.type_oid, chunk.lower)?,
                endpoint(axis.type_oid, chunk.upper)?,
            ));
        }
        if !remaining.is_empty() {
            return Err(Rejection::MissingRange);
        }
        ranges.sort_unstable_by_key(|(_, _, lower, _)| bound_value(*lower));
        let mut previous = None;
        for &(_, _, lower, upper) in &ranges {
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
                hypertable_id: axis.hypertable_id.ok_or(Rejection::ContradictoryMetadata)?,
                dimension_id: axis.dimension_id.ok_or(Rejection::ContradictoryMetadata)?,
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

    pub fn topology_baseline(&self, query_hash: i64, cutoff: RetentionBound) -> TopologyBaseline {
        TopologyBaseline {
            version: 1,
            source_oid: self.dimension.source,
            hypertable_id: self.dimension.hypertable_id,
            dimension_id: self.dimension.dimension_id,
            dimension_attnum: self.dimension.attnum,
            type_oid: self.dimension.type_oid,
            query_hash,
            cutoff,
            members: self
                .ranges
                .iter()
                .map(|(oid, creation_time, lower, upper)| LogicalRange {
                    oid: *oid,
                    creation_time: creation_time.clone(),
                    lower: *lower,
                    upper: *upper,
                })
                .collect(),
        }
    }

    /// Compare an authoritative current layout with one consumer's committed baseline.
    pub fn compare(
        &self,
        baseline: &TopologyBaseline,
        query_hash: i64,
    ) -> Result<TopologyDelta, Rejection> {
        if baseline.version != 1
            || baseline.source_oid != self.dimension.source
            || baseline.hypertable_id != self.dimension.hypertable_id
            || baseline.dimension_id != self.dimension.dimension_id
            || baseline.dimension_attnum != self.dimension.attnum
            || baseline.type_oid != self.dimension.type_oid
            || baseline.query_hash != query_hash
        {
            return Err(Rejection::ContradictoryMetadata);
        }
        validate_bound(self.dimension.type_oid, baseline.cutoff)?;
        let mut previous = BTreeMap::new();
        let mut previous_ranges = baseline.members.clone();
        previous_ranges.sort_unstable_by_key(|member| bound_value(member.lower));
        let mut previous_end = None;
        for member in &baseline.members {
            validate_bound(self.dimension.type_oid, member.lower)?;
            validate_bound(self.dimension.type_oid, member.upper)?;
            if member.oid == 0
                || !member
                    .creation_time
                    .parse::<f64>()
                    .is_ok_and(f64::is_finite)
                || bound_value(member.lower) >= bound_value(member.upper)
                || previous.insert(member.oid, member).is_some()
            {
                return Err(Rejection::ContradictoryMetadata);
            }
        }
        for member in &previous_ranges {
            if previous_end.is_some_and(|end| end > bound_value(member.lower)) {
                return Err(Rejection::Overlap);
            }
            previous_end = Some(bound_value(member.upper));
        }
        let current: BTreeMap<_, _> = self
            .ranges
            .iter()
            .map(|(oid, created, lower, upper)| (*oid, (created, lower, upper)))
            .collect();
        let mut delta = TopologyDelta {
            added: Vec::new(),
            removed: Vec::new(),
            changed: Vec::new(),
        };
        for (oid, old) in &previous {
            match current.get(oid) {
                None => delta.removed.push((*old).clone()),
                Some((created, lower, upper))
                    if created.as_str() == old.creation_time.as_str()
                        && **lower == old.lower
                        && **upper == old.upper => {}
                Some(_) => delta.changed.push(*oid),
            }
        }
        for oid in current.keys() {
            if !previous.contains_key(oid) {
                delta.added.push(*oid);
            }
        }
        Ok(delta)
    }

    /// Prove that removed logical ranges cover complete groups below the configured cut.
    pub fn prove_removed_groups(
        &self,
        group: Group,
        cutoff: RetentionBound,
        delta: &TopologyDelta,
    ) -> Result<RemovedGroupProof, Rejection> {
        if group.dimension != self.dimension || bound_type(cutoff) != self.dimension.type_oid {
            return Err(Rejection::ContradictoryMetadata);
        }
        validate_bound(self.dimension.type_oid, cutoff)?;
        if !delta.added.is_empty() || !delta.changed.is_empty() {
            return Err(Rejection::ContradictoryMetadata);
        }
        if !aligned(bound_value(cutoff), group.width) {
            return Err(Rejection::PartialGroup);
        }
        if self
            .ranges
            .iter()
            .any(|(_, _, lower, _)| bound_value(*lower) < bound_value(cutoff))
        {
            return Err(Rejection::ExpiredRangeRemains);
        }
        let mut removed = delta.removed.clone();
        removed.sort_unstable_by_key(|member| bound_value(member.lower));
        let mut runs: Vec<(RetentionBound, RetentionBound)> = Vec::new();
        for member in &removed {
            validate_bound(self.dimension.type_oid, member.lower)?;
            validate_bound(self.dimension.type_oid, member.upper)?;
            if bound_value(member.lower) >= bound_value(member.upper)
                || bound_value(member.upper) > bound_value(cutoff)
            {
                return Err(Rejection::PartialChunk);
            }
            if let Some((_, upper)) = runs.last_mut()
                && bound_value(*upper) == bound_value(member.lower)
            {
                *upper = member.upper;
            } else {
                runs.push((member.lower, member.upper));
            }
        }
        for (lower, upper) in &runs {
            if !aligned(bound_value(*lower), group.width)
                || !aligned(bound_value(*upper), group.width)
            {
                return Err(Rejection::PartialGroup);
            }
            if self.ranges.iter().any(|(_, _, live_lower, live_upper)| {
                bound_value(*live_lower) < bound_value(*upper)
                    && bound_value(*lower) < bound_value(*live_upper)
            }) {
                return Err(Rejection::PartialGroup);
            }
        }
        Ok(RemovedGroupProof {
            removed,
            covered_ranges: runs,
        })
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
        for &(oid, _, lower, upper) in &self.ranges {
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
                if end != Some(start)
                    && (!aligned(start, group.width)
                        || end.is_some_and(|v| !aligned(v, group.width)))
                {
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
        if !aligned(bound_value(cut), group.width) {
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
    SELECT r.oid::bigint AS source, h.id::bigint AS hypertable_id, d.id::bigint AS dimension_id,
           d.column_name, a.attnum, d.column_type::oid::bigint AS type_oid,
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
           extract(epoch FROM ch.chunk_creation_time)::text AS creation_time,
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
        let rows = pairs
            .iter()
            .enumerate()
            .map(|(i, &(lo, hi))| (i as u32 + 2, lo, hi))
            .collect::<Vec<_>>();
        observe_rows(oid, &rows)
    }

    fn observe_rows(oid: u32, rows: &[(u32, i64, i64)]) -> Observation {
        Observation {
            dimensions: vec![Axis {
                source: 1,
                hypertable_id: Some(7),
                dimension_id: Some(8),
                column_name: "ts".into(),
                attnum: Some(2),
                type_oid: oid,
                supported: Some(true),
            }],
            chunks: rows
                .iter()
                .map(|&(id, lo, hi)| Chunk {
                    oid: Some(id),
                    creation_time: Some(format!("{id}.0")),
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
        assert!(observe(TIMESTAMP_OID, &[]).normalize(1, &[]).is_ok());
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

    #[test]
    fn removed_ranges_need_complete_groups_and_matching_identity() {
        let previous = observe_rows(
            TIMESTAMPTZ_OID,
            &[(2, 0, HOUR / 2), (3, HOUR / 2, HOUR), (4, HOUR, 2 * HOUR)],
        )
        .normalize(1, &[2, 3, 4])
        .unwrap();
        let baseline = previous.topology_baseline(91, Timestamptz(HOUR));
        let current = observe_rows(TIMESTAMPTZ_OID, &[(4, HOUR, 2 * HOUR)])
            .normalize(1, &[4])
            .unwrap();
        let group = current.bucket(true, 0, 0, HOUR).unwrap();
        let delta = current.compare(&baseline, 91).unwrap();
        assert_eq!(delta.removed.len(), 2);
        assert_eq!(
            current
                .prove_removed_groups(group, Timestamptz(HOUR), &delta)
                .unwrap()
                .covered_ranges,
            [(Timestamptz(0), Timestamptz(HOUR))]
        );

        let partial = observe_rows(
            TIMESTAMPTZ_OID,
            &[(2, 0, HOUR / 2), (3, HOUR / 2, HOUR), (4, HOUR, 2 * HOUR)],
        )
        .normalize(1, &[2, 3, 4])
        .unwrap();
        let partial_baseline = partial.topology_baseline(91, Timestamptz(HOUR));
        let one_removed =
            observe_rows(TIMESTAMPTZ_OID, &[(3, HOUR / 2, HOUR), (4, HOUR, 2 * HOUR)])
                .normalize(1, &[3, 4])
                .unwrap();
        let partial_delta = one_removed.compare(&partial_baseline, 91).unwrap();
        assert_eq!(
            one_removed.prove_removed_groups(group, Timestamptz(HOUR), &partial_delta),
            Err(ExpiredRangeRemains)
        );
        assert_eq!(
            one_removed.prove_removed_groups(group, Timestamptz(HOUR / 2), &partial_delta),
            Err(PartialGroup)
        );

        let replacement = observe_rows(TIMESTAMPTZ_OID, &[(5, 0, HOUR), (4, HOUR, 2 * HOUR)])
            .normalize(1, &[4, 5])
            .unwrap();
        let replacement_delta = replacement.compare(&baseline, 91).unwrap();
        assert_eq!(replacement_delta.added, [5]);
        assert_eq!(replacement_delta.removed.len(), 2);
        assert_eq!(
            replacement.prove_removed_groups(group, Timestamptz(HOUR), &replacement_delta),
            Err(ContradictoryMetadata)
        );

        let mut reused = observe_rows(
            TIMESTAMPTZ_OID,
            &[(2, 0, HOUR / 2), (3, HOUR / 2, HOUR), (4, HOUR, 2 * HOUR)],
        );
        reused.chunks[0].creation_time = Some("different-generation".into());
        let reused = reused.normalize(1, &[2, 3, 4]).unwrap();
        let reused_delta = reused.compare(&baseline, 91).unwrap();
        assert_eq!(reused_delta.changed, [2]);
        assert_eq!(
            reused.prove_removed_groups(group, Timestamptz(HOUR), &reused_delta),
            Err(ContradictoryMetadata)
        );

        let unchanged = observe_rows(
            TIMESTAMPTZ_OID,
            &[(2, 0, HOUR / 2), (3, HOUR / 2, HOUR), (4, HOUR, 2 * HOUR)],
        )
        .normalize(1, &[2, 3, 4])
        .unwrap();
        assert_eq!(unchanged.compare(&baseline, 91).unwrap().removed.len(), 0);
        assert_eq!(unchanged.compare(&baseline, 92), Err(ContradictoryMetadata));

        let empty = observe_rows(TIMESTAMPTZ_OID, &[])
            .normalize(1, &[])
            .unwrap();
        let mut malformed = baseline.clone();
        malformed.members.clear();
        malformed.cutoff = Timestamptz(i64::MAX);
        assert_eq!(
            empty.compare(&malformed, 91),
            Err(InvalidRange(RetentionRangeError::InfiniteBound))
        );

        let mut malformed = baseline.clone();
        malformed.members[0].creation_time = "not-a-finite-epoch".into();
        assert_eq!(
            unchanged.compare(&malformed, 91),
            Err(ContradictoryMetadata)
        );

        let one_chunk = observe_rows(TIMESTAMPTZ_OID, &[(9, 0, HOUR)])
            .normalize(1, &[9])
            .unwrap();
        let one_baseline = one_chunk.topology_baseline(91, Timestamptz(HOUR));
        let no_chunks = observe_rows(TIMESTAMPTZ_OID, &[])
            .normalize(1, &[])
            .unwrap();
        let no_chunks_delta = no_chunks.compare(&one_baseline, 91).unwrap();
        assert_eq!(no_chunks_delta.removed.len(), 1);
        assert_eq!(
            no_chunks
                .prove_removed_groups(group, Timestamptz(HOUR), &no_chunks_delta)
                .unwrap()
                .covered_ranges,
            [(Timestamptz(0), Timestamptz(HOUR))]
        );

        let gaps = observe_rows(TIMESTAMPTZ_OID, &[(10, 0, HOUR), (11, 2 * HOUR, 3 * HOUR)])
            .normalize(1, &[10, 11])
            .unwrap();
        let gaps_baseline = gaps.topology_baseline(91, Timestamptz(3 * HOUR));
        let no_gaps = observe_rows(TIMESTAMPTZ_OID, &[])
            .normalize(1, &[])
            .unwrap();
        let gaps_delta = no_gaps.compare(&gaps_baseline, 91).unwrap();
        assert_eq!(
            no_gaps
                .prove_removed_groups(group, Timestamptz(3 * HOUR), &gaps_delta)
                .unwrap()
                .covered_ranges,
            [
                (Timestamptz(0), Timestamptz(HOUR)),
                (Timestamptz(2 * HOUR), Timestamptz(3 * HOUR))
            ]
        );
    }

    #[test]
    fn surviving_expired_ranges_cannot_be_certified_after_partial_removal() {
        let previous = observe_rows(
            TIMESTAMPTZ_OID,
            &[(2, 0, HOUR), (3, HOUR, 2 * HOUR), (4, 2 * HOUR, 3 * HOUR)],
        )
        .normalize(1, &[2, 3, 4])
        .unwrap();
        let baseline = previous.topology_baseline(91, Timestamptz(2 * HOUR));
        let current = observe_rows(
            TIMESTAMPTZ_OID,
            &[(3, HOUR, 2 * HOUR), (4, 2 * HOUR, 3 * HOUR)],
        )
        .normalize(1, &[3, 4])
        .unwrap();
        let group = current.bucket(true, 0, 0, HOUR).unwrap();
        let delta = current.compare(&baseline, 91).unwrap();

        assert_eq!(delta.removed.len(), 1);
        assert_eq!(
            current.prove_removed_groups(group, Timestamptz(2 * HOUR), &delta),
            Err(ExpiredRangeRemains)
        );
        assert_eq!(
            current.prove_removed_groups(
                group,
                Timestamptz(2 * HOUR),
                &TopologyDelta {
                    added: Vec::new(),
                    removed: Vec::new(),
                    changed: Vec::new(),
                },
            ),
            Err(ExpiredRangeRemains)
        );
    }

    #[test]
    fn b10a_complete_group_and_baseline_identity_matrix() {
        let hour_group = |layout: &Layout| layout.bucket(true, 0, 0, HOUR).unwrap();

        // A02: multiple adjacent complete expired groups merge into one contiguous run.
        let prev_a02 = observe_rows(
            TIMESTAMPTZ_OID,
            &[(2, 0, HOUR), (3, HOUR, 2 * HOUR), (4, 2 * HOUR, 3 * HOUR)],
        )
        .normalize(1, &[2, 3, 4])
        .unwrap();
        let base_a02 = prev_a02.topology_baseline(101, Timestamptz(2 * HOUR));
        let curr_a02 = observe_rows(TIMESTAMPTZ_OID, &[(4, 2 * HOUR, 3 * HOUR)])
            .normalize(1, &[4])
            .unwrap();
        let delta_a02 = curr_a02.compare(&base_a02, 101).unwrap();
        assert_eq!(delta_a02.removed.len(), 2);
        assert_eq!(
            curr_a02
                .prove_removed_groups(hour_group(&curr_a02), Timestamptz(2 * HOUR), &delta_a02)
                .unwrap()
                .covered_ranges,
            [(Timestamptz(0), Timestamptz(2 * HOUR))]
        );

        // A07: surviving range crossing cutoff fails both analyze and prove_removed_groups.
        let crossing = observe_rows(
            TIMESTAMPTZ_OID,
            &[(2, 0, HOUR / 2), (3, HOUR / 2, 2 * HOUR)],
        )
        .normalize(1, &[2, 3])
        .unwrap();
        assert_eq!(
            crossing.analyze(hour_group(&crossing), Timestamptz(HOUR)),
            Err(PartialChunk)
        );
        let base_a07 = crossing.topology_baseline(101, Timestamptz(HOUR));
        let curr_a07 = observe_rows(TIMESTAMPTZ_OID, &[(3, HOUR / 2, 2 * HOUR)])
            .normalize(1, &[3])
            .unwrap();
        let delta_a07 = curr_a07.compare(&base_a07, 101).unwrap();
        assert_eq!(
            curr_a07.prove_removed_groups(hour_group(&curr_a07), Timestamptz(HOUR), &delta_a07),
            Err(ExpiredRangeRemains)
        );

        // A09: non-aligned cutoff is rejected with PartialGroup.
        assert_eq!(
            curr_a02.prove_removed_groups(
                hour_group(&curr_a02),
                Timestamptz(2 * HOUR + 1),
                &delta_a02,
            ),
            Err(PartialGroup)
        );

        // A10: removed range extending beyond cutoff is rejected with PartialChunk.
        let base_a10 = prev_a02.topology_baseline(101, Timestamptz(HOUR));
        let curr_a10 = observe_rows(TIMESTAMPTZ_OID, &[(4, 2 * HOUR, 3 * HOUR)])
            .normalize(1, &[4])
            .unwrap();
        let delta_a10 = curr_a10.compare(&base_a10, 101).unwrap();
        assert_eq!(
            curr_a10.prove_removed_groups(hour_group(&curr_a10), Timestamptz(HOUR), &delta_a10),
            Err(PartialChunk)
        );

        // A12: no-op when no expired chunks exist or were removed.
        let noop_delta = curr_a02
            .compare(&curr_a02.topology_baseline(101, Timestamptz(2 * HOUR)), 101)
            .unwrap();
        assert!(noop_delta.removed.is_empty());
        assert!(
            curr_a02
                .prove_removed_groups(hour_group(&curr_a02), Timestamptz(2 * HOUR), &noop_delta)
                .unwrap()
                .covered_ranges
                .is_empty()
        );

        // A14: new historical chunk added before cutoff is rejected.
        let hist_curr = observe_rows(TIMESTAMPTZ_OID, &[(99, -HOUR, 0), (4, 2 * HOUR, 3 * HOUR)])
            .normalize(1, &[4, 99])
            .unwrap();
        let hist_delta = hist_curr
            .compare(&curr_a02.topology_baseline(101, Timestamptz(2 * HOUR)), 101)
            .unwrap();
        assert_eq!(hist_delta.added, [99]);
        assert_eq!(
            hist_curr.prove_removed_groups(
                hour_group(&hist_curr),
                Timestamptz(2 * HOUR),
                &hist_delta,
            ),
            Err(ContradictoryMetadata)
        );

        // S7 B03-B06: baseline identity and malformed metadata matrix.
        let valid_base = curr_a02.topology_baseline(101, Timestamptz(2 * HOUR));
        let mut legacy = valid_base.clone();
        legacy.version = 0;
        assert_eq!(curr_a02.compare(&legacy, 101), Err(ContradictoryMetadata));

        let mut bad_source = valid_base.clone();
        bad_source.source_oid = 999;
        assert_eq!(
            curr_a02.compare(&bad_source, 101),
            Err(ContradictoryMetadata)
        );

        let mut bad_ht = valid_base.clone();
        bad_ht.hypertable_id = 999;
        assert_eq!(curr_a02.compare(&bad_ht, 101), Err(ContradictoryMetadata));

        let mut bad_dim = valid_base.clone();
        bad_dim.dimension_id = 999;
        assert_eq!(curr_a02.compare(&bad_dim, 101), Err(ContradictoryMetadata));

        let mut bad_att = valid_base.clone();
        bad_att.dimension_attnum = 9;
        assert_eq!(curr_a02.compare(&bad_att, 101), Err(ContradictoryMetadata));

        let mut bad_type = valid_base.clone();
        bad_type.type_oid = DATE_OID;
        assert_eq!(curr_a02.compare(&bad_type, 101), Err(ContradictoryMetadata));

        let mut dup = valid_base.clone();
        dup.members.push(dup.members[0].clone());
        assert_eq!(curr_a02.compare(&dup, 101), Err(ContradictoryMetadata));

        let mut overlap = valid_base.clone();
        overlap.members.push(LogicalRange {
            oid: 42,
            creation_time: "42.0".into(),
            lower: Timestamptz(2 * HOUR + HOUR / 2),
            upper: Timestamptz(4 * HOUR),
        });
        assert_eq!(curr_a02.compare(&overlap, 101), Err(Overlap));

        // T06: zero, negative, and mixed calendar+time bucket widths are rejected.
        for (m, d, us) in [(0, 0, 0), (0, -1, 0), (0, 1, HOUR), (1, 1, 0), (0, 0, -1)] {
            assert_eq!(curr_a02.bucket(true, m, d, us), Err(UnsupportedBucket));
        }
    }
}
