//! Shared query-side label join: attach a synthesised `labels`
//! `Map<Utf8,Utf8>` column to a signal's scan rows by joining each row's
//! fingerprint against a precomputed `fingerprint → labels` map inverted
//! from the per-block postings sidecars.
//!
//! Both the logs (`stream_fingerprint`) and metrics (`series_fingerprint`)
//! query paths use this — the only signal-specific input is the name of the
//! fingerprint column, passed to [`LabelEnrichExec::try_new`]. Labels live
//! only in the postings sidecar (keyed by fingerprint) and never appear in
//! the main parquet, so this node is the query-side join that makes them a
//! first-class result column without re-ingesting any data.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, MapBuilder, MapFieldNames, StringBuilder, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;

use crate::postings_cache::PostingsIndex;

/// A stream/series' resolved labels: `(name, value)` pairs, deduplicated and
/// sorted by name. `Arc<str>`
/// so the same label strings are shared across fingerprints without
/// re-allocating per row at scan time.
pub type LabelPairs = Arc<Vec<LabelPair>>;

/// One interned `(name, value)` label.
pub type LabelPair = (Arc<str>, Arc<str>);

/// `fingerprint → labels` map for a query's candidate blocks, built by
/// inverting their postings sidecars. Shared (`Arc`) into the scan plan so
/// [`LabelEnrichExec`] can attach labels to each row.
pub type FpLabels = HashMap<u64, LabelPairs>;

/// Builds an [`FpLabels`] from the postings indexes of a query's blocks.
///
/// A fingerprint is a hash of its labels, so it has the same labels in every
/// block: they are taken from the first block that has it. Each distinct label
/// string of a block is allocated once and shared by all its fingerprints.
#[derive(Debug, Default)]
pub struct LabelCollector {
    /// `fingerprint → (block it came from, labels)`.
    by_fp: HashMap<u64, (usize, Vec<LabelPair>)>,
    blocks: usize,
}

impl LabelCollector {
    /// Add the labels of `wanted` (sorted), or of every fingerprint in `index`
    /// when `None`.
    pub fn add_block(&mut self, index: &PostingsIndex, wanted: Option<&[u64]>) {
        let missing: Option<Vec<u64>> = wanted.map(|fps| {
            fps.iter()
                .copied()
                .filter(|fp| !self.by_fp.contains_key(fp))
                .collect()
        });
        if missing.as_ref().is_some_and(|fps| fps.is_empty()) {
            return;
        }
        let block = self.blocks;
        self.blocks += 1;

        for (name, values) in index.iter() {
            let mut shared_name: Option<Arc<str>> = None;
            for (value, fps) in values {
                let mut shared_value: Option<Arc<str>> = None;
                for fp in fps.iter() {
                    if let Some(missing) = &missing {
                        if missing.binary_search(fp).is_err() {
                            continue;
                        }
                    }
                    let (from, labels) =
                        self.by_fp.entry(*fp).or_insert_with(|| (block, Vec::new()));
                    if *from == block {
                        labels.push((
                            shared_name
                                .get_or_insert_with(|| Arc::from(name.as_str()))
                                .clone(),
                            shared_value
                                .get_or_insert_with(|| Arc::from(value.as_str()))
                                .clone(),
                        ));
                    }
                }
            }
        }
    }

    /// The collected labels, each list sorted by name.
    pub fn finish(self) -> FpLabels {
        self.by_fp
            .into_iter()
            .map(|(fp, (_, mut labels))| {
                labels.sort_unstable();
                labels.shrink_to_fit();
                (fp, Arc::new(labels))
            })
            .collect()
    }
}

/// The `labels` column appended to a table by the query-side label join. A
/// `Map<Utf8,Utf8>` carrying a stream/series' resolved labels, which live
/// only in the per-block postings sidecar (keyed by fingerprint) and so are
/// otherwise invisible in query results.
///
/// The field shape mirrors the parquet `attributes` map exactly so it
/// matches the `MapArray` produced by Arrow's [`MapBuilder`] (entry struct
/// non-null, `keys` non-null, `values` nullable) — a mismatch would fail
/// `RecordBatch::try_new` at scan time. The column itself is nullable.
pub fn labels_field() -> Field {
    let entries_field = Arc::new(Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Utf8, true),
        ])),
        false,
    ));
    Field::new(
        "labels",
        DataType::Map(entries_field, /*keys_sorted=*/ false),
        true,
    )
}

/// The Arrow field names [`MapBuilder`] must use so the `labels`
/// `MapArray`'s type matches [`labels_field`] (and the parquet `attributes`
/// column) exactly.
pub fn labels_map_field_names() -> MapFieldNames {
    MapFieldNames {
        entry: "entries".to_string(),
        key: "keys".to_string(),
        value: "values".to_string(),
    }
}

/// Does `expr` reference the synthesised `labels` column? Such filters can't
/// be pushed into the parquet scan (no physical `labels` column), so a
/// `TableProvider` should report them `Unsupported`.
pub fn expr_references_labels(expr: &Expr) -> bool {
    expr.column_refs().iter().any(|c| c.name == "labels")
}

/// The physical columns a scan must produce to answer `projection`, sorted.
///
/// `projection` indexes a table schema that is the physical columns followed by
/// `labels` at `labels_idx`; `None` asks for all of them. When `labels` is
/// wanted, the fingerprint at `fp_idx` is needed to join it. Returned with
/// whether `labels` is wanted.
pub(crate) fn scan_columns(
    projection: Option<&Vec<usize>>,
    labels_idx: usize,
    fp_idx: usize,
) -> (Vec<usize>, bool) {
    let Some(projection) = projection else {
        return ((0..labels_idx).collect(), true);
    };
    if !projection.contains(&labels_idx) {
        return (projection.clone(), false);
    }
    let mut columns: Vec<usize> = projection
        .iter()
        .copied()
        .filter(|i| *i != labels_idx)
        .chain([fp_idx])
        .collect();
    columns.sort_unstable();
    columns.dedup();
    (columns, true)
}

/// Join `labels` onto `scan`, which produces the columns [`scan_columns`]
/// chose, and shape the result to `projection` of `table_schema`.
pub(crate) fn join_labels(
    scan: Arc<dyn ExecutionPlan>,
    table_schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
    fp_labels: Arc<FpLabels>,
    fp_col: &'static str,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    let enriched = LabelEnrichExec::try_new(scan, fp_labels, fp_col)?;
    let Some(projection) = projection else {
        return Ok(Arc::new(enriched));
    };
    let exprs = projection
        .iter()
        .map(|&i| {
            let name = table_schema.field(i).name();
            let column = Column::new_with_schema(name, &enriched.schema)?;
            Ok((Arc::new(column) as Arc<dyn PhysicalExpr>, name.clone()))
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new(
        exprs,
        Arc::new(enriched),
    )?))
}

// ── Label-enrich execution plan ───────────────────────────────────

/// Appends a synthesised `labels` `Map<Utf8,Utf8>` column to its child's
/// batches, joining each row's fingerprint against a precomputed
/// `fingerprint → labels` map. The child must expose the fingerprint column
/// named `fp_col`; its index is resolved once at construction.
pub struct LabelEnrichExec {
    input: Arc<dyn ExecutionPlan>,
    /// Output schema: the child's columns plus `labels` last.
    schema: SchemaRef,
    fp_labels: Arc<FpLabels>,
    /// Name of the fingerprint column in the child's output
    /// (`stream_fingerprint` for logs, `series_fingerprint` for metrics).
    fp_col: &'static str,
    /// Index of `fp_col` within the child's output.
    fp_idx: usize,
    props: Arc<PlanProperties>,
}

impl LabelEnrichExec {
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        fp_labels: Arc<FpLabels>,
        fp_col: &'static str,
    ) -> DfResult<Self> {
        let fp_idx = input.schema().index_of(fp_col).map_err(|_| {
            DataFusionError::Internal(format!(
                "LabelEnrichExec child is missing the {fp_col} column"
            ))
        })?;
        let mut fields: Vec<_> = input.schema().fields().iter().cloned().collect();
        fields.push(Arc::new(labels_field()));
        let schema = Arc::new(Schema::new(fields));
        let child = input.properties();
        let props = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            child.partitioning.clone(),
            child.emission_type,
            child.boundedness,
        );
        Ok(Self {
            input,
            schema,
            fp_labels,
            fp_col,
            fp_idx,
            props: Arc::new(props),
        })
    }
}

impl std::fmt::Debug for LabelEnrichExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LabelEnrichExec")
            .field("fp_col", &self.fp_col)
            .field("fp_idx", &self.fp_idx)
            .field("known_fingerprints", &self.fp_labels.len())
            .finish()
    }
}

impl DisplayAs for LabelEnrichExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "LabelEnrichExec: labels<-{}, known_fps={}",
            self.fp_col,
            self.fp_labels.len()
        )
    }
}

impl ExecutionPlan for LabelEnrichExec {
    fn name(&self) -> &str {
        "LabelEnrichExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let child = children.into_iter().next().ok_or_else(|| {
            DataFusionError::Internal("LabelEnrichExec expects exactly one child".to_string())
        })?;
        Ok(Arc::new(LabelEnrichExec::try_new(
            child,
            self.fp_labels.clone(),
            self.fp_col,
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let out_schema = self.schema.clone();
        let fp_labels = self.fp_labels.clone();
        let fp_idx = self.fp_idx;
        let fp_col = self.fp_col;
        let stream = input.map(move |batch| {
            let batch = batch?;
            enrich_batch(&batch, fp_idx, fp_col, &fp_labels, &out_schema)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }
}

/// Append the joined `labels` column to one batch.
fn enrich_batch(
    batch: &RecordBatch,
    fp_idx: usize,
    fp_col: &str,
    fp_labels: &FpLabels,
    out_schema: &SchemaRef,
) -> DfResult<RecordBatch> {
    let fps = batch
        .column(fp_idx)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| DataFusionError::Internal(format!("{fp_col} column is not UInt64")))?;

    let mut mb = MapBuilder::new(
        Some(labels_map_field_names()),
        StringBuilder::new(),
        StringBuilder::new(),
    );
    for i in 0..batch.num_rows() {
        if !fps.is_null(i) {
            if let Some(pairs) = fp_labels.get(&fps.value(i)) {
                for (k, v) in pairs.iter() {
                    mb.keys().append_value(k.as_ref());
                    mb.values().append_value(v.as_ref());
                }
            }
        }
        // One map per row (empty when the fingerprint has no resolved
        // labels). Non-null map; the column field is nullable but we never
        // emit a null entry.
        mb.append(true)?;
    }
    let labels = mb.finish();

    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    columns.push(Arc::new(labels));
    RecordBatch::try_new(out_schema.clone(), columns).map_err(DataFusionError::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index(entries: &[(&str, &str, &[u64])]) -> PostingsIndex {
        let mut by_name: HashMap<String, HashMap<String, Arc<Vec<u64>>>> = HashMap::new();
        for (name, value, fps) in entries {
            by_name
                .entry(name.to_string())
                .or_default()
                .insert(value.to_string(), Arc::new(fps.to_vec()));
        }
        PostingsIndex::new(by_name)
    }

    fn pairs(labels: &FpLabels, fp: u64) -> Vec<(&str, &str)> {
        labels[&fp].iter().map(|(k, v)| (&**k, &**v)).collect()
    }

    #[test]
    fn collects_only_the_wanted_fingerprints_sorted_by_name() {
        let mut collector = LabelCollector::default();
        collector.add_block(
            &index(&[
                ("service", "api", &[1, 2, 3]),
                ("env", "prod", &[1, 3]),
                ("env", "stage", &[2]),
            ]),
            Some(&[1, 2]),
        );
        let labels = collector.finish();
        assert_eq!(labels.len(), 2);
        assert_eq!(pairs(&labels, 1), [("env", "prod"), ("service", "api")]);
        assert_eq!(pairs(&labels, 2), [("env", "stage"), ("service", "api")]);
    }

    #[test]
    fn a_fingerprint_seen_in_several_blocks_gets_its_labels_once() {
        for wanted in [None, Some([1u64, 2].as_slice())] {
            let mut collector = LabelCollector::default();
            collector.add_block(&index(&[("env", "prod", &[1]), ("job", "a", &[1])]), wanted);
            collector.add_block(
                &index(&[("env", "prod", &[1, 2]), ("job", "a", &[1, 2])]),
                wanted,
            );
            let labels = collector.finish();
            assert_eq!(pairs(&labels, 1), [("env", "prod"), ("job", "a")]);
            assert_eq!(pairs(&labels, 2), [("env", "prod"), ("job", "a")]);
        }
    }

    #[test]
    fn label_strings_are_shared_between_fingerprints() {
        let mut collector = LabelCollector::default();
        collector.add_block(&index(&[("env", "prod", &[1, 2])]), None);
        let labels = collector.finish();
        assert!(Arc::ptr_eq(&labels[&1][0].0, &labels[&2][0].0));
        assert!(Arc::ptr_eq(&labels[&1][0].1, &labels[&2][0].1));
    }
}
