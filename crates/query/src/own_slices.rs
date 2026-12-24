//! Sorting the groups of an aggregation, without counting them many times.
//!
//! An aggregation returns all its groups as slices of one large batch. A sort
//! charges its memory for the whole buffers behind each slice it holds, and
//! `ORDER BY … LIMIT` may hold some twenty. A query with 100 MB of groups then
//! asks for 2 GB and is refused. [`OwnSlicesExec`] copies each slice, which
//! after that is as large as it says.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{make_array, Array, ArrayRef, AsArray, MutableArrayData};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::Result as DfResult;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;

/// Buffers may be this many times as large as the rows need before a copy.
const MAX_WASTE: usize = 2;

/// A session whose memory limit holds queries to what they really use.
pub fn session(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        // Runs after the default rules, which would not see through the node.
        .with_physical_optimizer_rule(Arc::new(OwnSortedGroups))
        .build();
    SessionContext::new_with_state(state)
}

/// Puts an [`OwnSlicesExec`] above each aggregation that feeds a sort.
#[derive(Debug)]
struct OwnSortedGroups;

impl PhysicalOptimizerRule for OwnSortedGroups {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| {
            let Some(sort) = node.as_any().downcast_ref::<SortExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match own_groups(sort.input())? {
                Some(input) => Transformed::yes(node.with_new_children(vec![input])?),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "own_sorted_groups"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan` with the node above its aggregation, if it passes on the slices of one.
fn own_groups(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let node = plan.as_any();
    if node.is::<AggregateExec>() {
        return Ok(Some(Arc::new(OwnSlicesExec {
            input: plan.clone(),
        })));
    }
    if node.is::<ProjectionExec>() || node.is::<FilterExec>() || node.is::<CoalescePartitionsExec>()
    {
        if let Some(input) = own_groups(plan.children()[0])? {
            return plan.clone().with_new_children(vec![input]).map(Some);
        }
    }
    Ok(None)
}

#[derive(Debug)]
struct OwnSlicesExec {
    input: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for OwnSlicesExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OwnSlicesExec")
    }
}

impl ExecutionPlan for OwnSlicesExec {
    fn name(&self) -> &str {
        "OwnSlicesExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.remove(0),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let batches = self.input.execute(partition, context)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches.and_then(|batch| async move { own_batch(&batch) }),
        )))
    }
}

fn own_batch(batch: &RecordBatch) -> DfResult<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(own)
        .collect::<DfResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

fn own(array: &ArrayRef) -> DfResult<ArrayRef> {
    // Strings of views are not part of a slice's size.
    let array = match array.data_type() {
        DataType::Utf8View => Arc::new(array.as_string_view().gc()) as ArrayRef,
        DataType::BinaryView => Arc::new(array.as_binary_view().gc()) as ArrayRef,
        _ => array.clone(),
    };
    let data = array.to_data();
    if data.get_buffer_memory_size() <= MAX_WASTE * data.get_slice_memory_size()? {
        return Ok(array);
    }
    let mut copy = MutableArrayData::new(vec![&data], false, data.len());
    copy.extend(0, 0, data.len());
    Ok(make_array(copy.freeze()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray, StringViewArray};
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::displayable;

    #[test]
    fn a_small_slice_becomes_as_large_as_its_rows() {
        let text = |i: i64| (i % 3 > 0).then(|| format!("a string that is not inlined {i}"));
        let all: [ArrayRef; 3] = [
            Arc::new(Int64Array::from_iter((0..10_000).map(Some))),
            Arc::new(StringArray::from_iter((0..10_000).map(text))),
            Arc::new(StringViewArray::from_iter((0..10_000).map(text))),
        ];
        for whole in all {
            let slice = whole.slice(4_321, 100);
            let copy = own(&slice).unwrap();
            assert_eq!(&copy, &slice);
            assert!(copy.get_buffer_memory_size() < whole.get_buffer_memory_size() / 50);
            assert!(own(&whole.slice(0, 0)).unwrap().is_empty());
        }
    }

    /// 300,000 groups of 24 bytes, of which a sort sees 37 slices.
    #[tokio::test]
    async fn many_groups_are_sorted_in_little_memory() {
        // Each slice has some of the first rows in this order, so a sort with a
        // limit holds many of them too.
        let order = "ORDER BY (v * 7919) % 300007";
        for (limit, rows) in [("LIMIT 5000", 5_000), ("", 300_000)] {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::new(GreedyMemoryPool::new(80 << 20)))
                .with_disk_manager_builder(
                    DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
                )
                .build_arc()
                .unwrap();
            let ctx = session(SessionConfig::new().with_target_partitions(1), runtime);
            let query = ctx
                .sql(&format!(
                    "SELECT v, count(*) AS n, max(v) + 1 AS m FROM range(300000) AS t(v) \
                     GROUP BY v {order} {limit}"
                ))
                .await
                .unwrap();
            let plan = query.clone().create_physical_plan().await.unwrap();
            let plan = displayable(plan.as_ref()).indent(false).to_string();
            assert_eq!(plan.matches("OwnSlicesExec").count(), 1, "{plan}");
            let batches = query.collect().await.unwrap();
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                rows
            );
            assert_eq!(
                batches[0]
                    .column(0)
                    .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                    .value(0),
                0
            );
        }
    }
}
