//! Reading blocks: which parts of each block a query needs, and fetching them
//! in as few round trips as possible.
//!
//! Object storage answers in some 100 ms whatever the size of the request, so
//! a scan is as slow as the number of requests it makes one after another.
//! DataFusion on its own makes many: three for the footer and page index of
//! each file, then up to four per row group, because it reads the columns of
//! each filter before it knows what else to read. [`scan_blocks`] avoids that:
//!
//! - Footers and page indexes come from the [`FooterCache`].
//! - Row groups and pages are chosen while planning, using the exact set of
//!   wanted fingerprints. (DataFusion prunes only by lists of up to 20 values.)
//!   Blocks with nothing to read are left out of the plan.
//! - [`BlockReader`] then knows everything that may be read, and gets the
//!   columns of a row group, and those of small row groups after it, at once.
//!   Columns that no filter uses are a guess: they are not needed if no row
//!   passes the filters. A scan that finds most of them unused, such as one for
//!   a single trace, goes on to read them only when they are needed ([`Guesses`]).
//!
//! What it holds is bounded: [`MAX_OPEN`] blocks at a time, each with at most
//! [`WINDOW_BYTES`] more than the row group being decoded needs.

use std::collections::HashSet;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, Result as DfResult, ScalarValue};
use datafusion::datasource::listing::{FileRange, PartitionedFile};
use datafusion::datasource::memory::DataSourceExec;
use datafusion::datasource::physical_plan::parquet::{
    PagePruningAccessPlanFilter, ParquetAccessPlan, RowGroupAccess, RowGroupAccessPlanFilter,
};
use datafusion::datasource::physical_plan::{
    FileScanConfigBuilder, FileSource, ParquetFileMetrics, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{col, Expr};
use datafusion::physical_expr::expressions::{Column, IsNotNullExpr, IsNullExpr};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_expr::{split_conjunction, PhysicalExpr};
use datafusion::physical_optimizer::pruning::PruningPredicate;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::ExecutionPlan;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::statistics::Statistics;
use scry_block::{block_path, BlockMeta};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::footer_cache::{BlockFile, Footer, FooterCache, RowGroupPages};

/// Blocks planned at a time.
const MAX_PLANNING: usize = 32;

/// Blocks (or parts of them, when DataFusion splits a large one) that one scan
/// reads at a time. The rest wait, holding nothing.
///
/// Waiting cannot deadlock as long as nothing above the scan needs a row of
/// every block before it goes on reading any. Only a merge of sorted inputs
/// does that, and scans never claim to be sorted.
const MAX_OPEN: usize = 16;

/// Read columns before knowing whether any row passes the filters, and row
/// groups before their turn, only up to this much.
const WINDOW_BYTES: u64 = 4 * 1024 * 1024;

/// How much a scan must have guessed before it judges its guesses.
const GUESSES_TO_JUDGE: u64 = 1024 * 1024;

/// What to read from one block.
pub(crate) struct BlockScan<'a> {
    pub meta: &'a BlockMeta,
    /// The schema the block was written with.
    pub schema: SchemaRef,
    /// The fingerprint column and, in ascending order, the only values wanted.
    pub fingerprints: Option<(&'static str, Arc<Vec<u64>>)>,
    pub filters: Vec<Expr>,
    /// Columns of `schema` to return, or all of them.
    pub projection: Option<Vec<usize>>,
}

/// Plan the scan of each block, in the same order. `None` for a block that
/// turns out to have nothing the query wants.
pub(crate) async fn scan_blocks(
    state: &dyn Session,
    url: &ObjectStoreUrl,
    limit: Option<usize>,
    blocks: Vec<BlockScan<'_>>,
) -> DfResult<Vec<Option<Arc<dyn ExecutionPlan>>>> {
    if blocks.is_empty() {
        return Ok(Vec::new());
    }
    let shared = Arc::new(Shared {
        cache: state
            .config()
            .get_extension::<FooterCache>()
            .unwrap_or_default(),
        open: Arc::new(Semaphore::new(MAX_OPEN)),
        memory: state.runtime_env().memory_pool.clone(),
        batch_size: state.config().batch_size(),
        limited: limit.is_some(),
        guesses: Guesses::default(),
    });
    let store = state.runtime_env().object_store(url)?;
    let blocks = blocks
        .into_iter()
        .map(|block| Request::new(state, &store, block))
        .collect::<DfResult<Vec<_>>>()?;
    futures::stream::iter(blocks)
        .map(|block| plan_block(shared.clone(), url.clone(), limit, block))
        .buffered(MAX_PLANNING)
        .try_collect()
        .await
}

/// The rows of all `branches`, which have the columns `projection` of `schema`.
pub(crate) fn union(
    mut branches: Vec<Arc<dyn ExecutionPlan>>,
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    match branches.len() {
        0 => {
            let schema = match projection {
                Some(projection) => Arc::new(schema.project(projection)?),
                None => schema.clone(),
            };
            Ok(Arc::new(EmptyExec::new(schema)))
        }
        1 => Ok(branches.remove(0)),
        _ => UnionExec::try_new(branches),
    }
}

/// `column >= min AND column <= max`, for the bounds that are given.
pub(crate) fn time_filters(
    column: &str,
    min: Option<u64>,
    max: Option<u64>,
) -> impl Iterator<Item = Expr> {
    let bound = |at: u64| Expr::Literal(ScalarValue::UInt64(Some(at)), None);
    let min = min.map(|min| col(column).gt_eq(bound(min)));
    let max = max.map(|max| col(column).lt_eq(bound(max)));
    min.into_iter().chain(max)
}

/// What the scan of all blocks shares.
struct Shared {
    cache: Arc<FooterCache>,
    open: Arc<Semaphore>,
    memory: Arc<dyn MemoryPool>,
    batch_size: usize,
    /// Whether the query may stop early.
    limited: bool,
    guesses: Guesses,
}

/// How much of the data that a scan read before knowing whether any row passes
/// the filters turned out to be needed, in bytes. Counts what is done with.
#[derive(Default)]
struct Guesses {
    read: AtomicU64,
    used: AtomicU64,
}

impl Guesses {
    fn settle(&self, read: u64, used: u64) {
        self.used.fetch_add(used, Ordering::Relaxed);
        self.read.fetch_add(read, Ordering::Relaxed);
    }

    /// Whether to go on guessing. It saves a round of requests for each row
    /// group with wanted rows, so it is worth reading up to twice as much.
    fn pay_off(&self) -> bool {
        let read = self.read.load(Ordering::Relaxed);
        read < GUESSES_TO_JUDGE || self.used.load(Ordering::Relaxed) >= read / 2
    }
}

/// A [`BlockScan`] with its filters compiled.
struct Request {
    file: BlockFile,
    schema: SchemaRef,
    fingerprints: Option<(&'static str, Arc<Vec<u64>>)>,
    /// All filters but the one on fingerprints.
    filter: Option<Arc<dyn PhysicalExpr>>,
    /// All filters.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    projection: Option<Vec<usize>>,
}

impl Request {
    fn new(
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        block: BlockScan<'_>,
    ) -> DfResult<Self> {
        let meta = block.meta;
        let df_schema = DFSchema::try_from(block.schema.clone())?;
        let compile = |filters: Vec<Expr>| {
            conjunction(filters)
                .map(|filter| state.create_physical_expr(filter, &df_schema))
                .transpose()
        };
        let filter = compile(block.filters.clone())?;
        let predicate = match &block.fingerprints {
            Some((column, wanted)) => {
                let wanted = wanted
                    .iter()
                    .map(|fp| Expr::Literal(ScalarValue::UInt64(Some(*fp)), None))
                    .collect();
                let mut filters = block.filters;
                filters.push(col(*column).in_list(wanted, false));
                compile(filters)?
            }
            None => filter.clone(),
        };
        let path = block_path(
            &meta.signal,
            meta.ts_min_unix_nano,
            meta.writer_id,
            meta.uuid,
            "parquet",
        );
        Ok(Self {
            file: BlockFile {
                uuid: meta.uuid,
                path: path.into(),
                size: meta.byte_size,
                store: store.clone(),
            },
            schema: block.schema,
            fingerprints: block.fingerprints,
            filter,
            predicate,
            projection: block.projection,
        })
    }
}

/// The parts of a block to read.
struct Selection {
    /// Of the row groups to read only, with the offsets of the pages in the
    /// columns to read if some pages can be skipped.
    metadata: Arc<ParquetMetaData>,
    access: ParquetAccessPlan,
    /// Whether every row in `access` is wanted, so that no filter need run.
    all_rows: bool,
    /// Parquet columns that the filters read.
    filter_columns: Vec<usize>,
    /// Other Parquet columns to return.
    other_columns: Vec<usize>,
    skipped_row_groups: usize,
}

async fn plan_block(
    shared: Arc<Shared>,
    url: ObjectStoreUrl,
    limit: Option<usize>,
    request: Request,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(selection) = select(&shared.cache, &request).await? else {
        return Ok(None);
    };
    let path = request.file.path.to_string();
    let file = PartitionedFile::new(path.clone(), request.file.size)
        .with_extensions(Arc::new(selection.access.clone()));
    let skipped = selection.skipped_row_groups;
    let all_rows = selection.all_rows;
    let readers = ReaderFactory {
        shared,
        file: request.file,
        selection: Arc::new(selection),
    };
    let mut source = ParquetSource::new(request.schema)
        // Evaluate the predicate on every row, not only on statistics.
        .with_pushdown_filters(true)
        // Pages have been chosen already.
        .with_enable_page_index(false)
        .with_parquet_file_reader_factory(Arc::new(readers));
    if let Some(predicate) = request.predicate.filter(|_| !all_rows) {
        source = source.with_predicate(predicate);
    }
    // DataFusion counts the row groups that it is given.
    ParquetFileMetrics::new(0, &path, source.metrics())
        .row_groups_pruned_statistics
        .add_pruned(skipped);
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_projection_indices(request.projection)?
        .with_limit(limit)
        .with_file(file)
        .build();
    Ok(Some(DataSourceExec::from_data_source(config)))
}

/// Find out what to read of a block, or `None` if nothing.
async fn select(cache: &FooterCache, request: &Request) -> DfResult<Option<Selection>> {
    let filtered: HashSet<String> = request
        .predicate
        .iter()
        .flat_map(collect_columns)
        .map(|column| column.name().to_owned())
        .collect();
    let returned: HashSet<&str> = request
        .schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(index, _)| {
            let projection = request.projection.as_ref();
            projection.is_none_or(|projection| projection.contains(index))
        })
        .map(|(_, field)| field.name().as_str())
        .collect();
    let structs = request.schema.fields().iter().any(|field| {
        matches!(field.data_type(), DataType::Struct(_))
            && (returned.contains(field.name().as_str()) || filtered.contains(field.name()))
    });

    let footer = cache.footer(&request.file, structs).await?;
    let filter = request
        .filter
        .as_ref()
        .and_then(|filter| reassign_expr_columns(filter.clone(), &footer.schema).ok());
    let (row_groups, all_rows) = select_row_groups(&footer, request, filter.as_ref());
    if row_groups.is_empty() {
        return Ok(None);
    }

    let descriptor = footer.metadata.file_metadata().schema_descr();
    let columns = |wanted: &dyn Fn(&str) -> bool| -> Vec<usize> {
        (0..descriptor.num_columns())
            .filter(|&leaf| {
                let root = descriptor.get_column_root_idx(leaf);
                wanted(footer.schema.field(root).name())
            })
            .collect()
    };
    let is_filtered = |name: &str| !all_rows && filtered.contains(name);
    let filter_columns = columns(&is_filtered);
    let other_columns = columns(&|name| returned.contains(name) && !is_filtered(name));

    let mut metadata = ParquetMetaData::new(
        footer.metadata.file_metadata().clone(),
        row_groups
            .iter()
            .map(|&row_group| footer.metadata.row_group(row_group).clone())
            .collect(),
    );
    let mut access = ParquetAccessPlan::new_all(row_groups.len());
    let pages = if all_rows {
        None
    } else {
        cache
            .pages(&request.file, &footer, structs, &row_groups)
            .await?
    };
    if let Some(pages) = pages {
        // Copy only what will be used: a block may have hundreds of columns
        // times row groups.
        let values = |pages: &Arc<RowGroupPages>| {
            let used = |leaf| filter_columns.contains(&leaf);
            let columns = pages.columns.iter().enumerate();
            columns
                .map(|(leaf, values)| match used(leaf) {
                    true => values.clone(),
                    false => ColumnIndexMetaData::NONE,
                })
                .collect()
        };
        let offsets = |pages: &Arc<RowGroupPages>| {
            let used = |leaf| filter_columns.contains(&leaf) || other_columns.contains(&leaf);
            let columns = pages.offsets.iter().enumerate();
            columns
                .map(|(leaf, offsets)| OffsetIndexMetaData {
                    page_locations: match used(leaf) {
                        true => offsets.page_locations.clone(),
                        false => Vec::new(),
                    },
                    unencoded_byte_array_data_bytes: None,
                })
                .collect()
        };
        metadata = metadata
            .into_builder()
            .set_column_index(Some(pages.iter().map(values).collect()))
            .set_offset_index(Some(pages.iter().map(offsets).collect()))
            .build();
        access = select_pages(&footer, request, filter.as_ref(), &metadata, access);
        if access.row_group_indexes().is_empty() {
            return Ok(None);
        }
        metadata = metadata.into_builder().set_column_index(None).build();
    }
    Ok(Some(Selection {
        metadata: Arc::new(metadata),
        access,
        all_rows,
        filter_columns,
        other_columns,
        skipped_row_groups: footer.metadata.num_row_groups() - row_groups.len(),
    }))
}

/// The row groups that may have wanted rows, and whether it is certain that
/// all of their rows are.
fn select_row_groups(
    footer: &Footer,
    request: &Request,
    filter: Option<&Arc<dyn PhysicalExpr>>,
) -> (Vec<usize>, bool) {
    let descriptor = footer.metadata.file_metadata().schema_descr();
    let groups = footer.metadata.row_groups();
    let mut access = ParquetAccessPlan::new_all(groups.len());
    if let Some((leaf, wanted)) = fingerprint_column(footer, request) {
        for (index, group) in groups.iter().enumerate() {
            let Some(Statistics::Int64(values)) = group.column(leaf).statistics() else {
                continue;
            };
            if let (Some(&min), Some(&max)) = (values.min_opt(), values.max_opt()) {
                if !any_between(wanted, min as u64, max as u64) {
                    access.skip(index);
                }
            }
        }
    }
    let mut remaining = RowGroupAccessPlanFilter::new(access);
    let pruning = filter
        .and_then(|filter| PruningPredicate::try_new(filter.clone(), footer.schema.clone()).ok());
    if let Some(pruning) = pruning {
        let unused = ParquetFileMetrics::new(0, "", &ExecutionPlanMetricsSet::new());
        remaining.prune_by_statistics(&footer.schema, descriptor, groups, &pruning, &unused);
        let matched = remaining.is_fully_matched().clone();
        let row_groups = remaining.build().row_group_indexes();
        let all_rows = request.fingerprints.is_none()
            && row_groups.iter().all(|&index| {
                matched[index] && never_unknown(&footer.schema, &groups[index], pruning.orig_expr())
            });
        return (row_groups, all_rows);
    }
    let all_rows = request.predicate.is_none();
    (remaining.build().row_group_indexes(), all_rows)
}

/// Whether `filter` is true or false, and not NULL, for every row of a group.
///
/// DataFusion calls a row group fully matched if the filter is false nowhere,
/// but a row for which it is NULL is not wanted either.
fn never_unknown(
    schema: &Schema,
    group: &RowGroupMetaData,
    filter: &Arc<dyn PhysicalExpr>,
) -> bool {
    let no_nulls = |column: &Column| {
        schema.index_of(column.name()).is_ok_and(|root| {
            let descriptor = group.schema_descr();
            (0..group.num_columns())
                .filter(|&leaf| descriptor.get_column_root_idx(leaf) == root)
                .all(|leaf| {
                    let statistics = group.column(leaf).statistics();
                    statistics.and_then(Statistics::null_count_opt) == Some(0)
                })
        })
    };
    split_conjunction(filter).into_iter().all(|filter| {
        filter.as_any().is::<IsNullExpr>()
            || filter.as_any().is::<IsNotNullExpr>()
            || collect_columns(filter).iter().all(no_nulls)
    })
}

/// Skip the pages of `metadata` that have no wanted rows.
fn select_pages(
    footer: &Footer,
    request: &Request,
    filter: Option<&Arc<dyn PhysicalExpr>>,
    metadata: &ParquetMetaData,
    mut access: ParquetAccessPlan,
) -> ParquetAccessPlan {
    if let (Some((leaf, wanted)), Some(values), Some(offsets)) = (
        fingerprint_column(footer, request),
        metadata.column_index(),
        metadata.offset_index(),
    ) {
        for (index, group) in metadata.row_groups().iter().enumerate() {
            let ColumnIndexMetaData::INT64(values) = &values[index][leaf] else {
                continue;
            };
            let pages = &offsets[index][leaf].page_locations;
            let rows = group.num_rows() as usize;
            let first_row = |page: usize| {
                pages
                    .get(page)
                    .map_or(rows, |page| page.first_row_index as usize)
            };
            let kept = (0..pages.len())
                .filter(
                    |&page| match (values.min_value(page), values.max_value(page)) {
                        (Some(&min), Some(&max)) => any_between(wanted, min as u64, max as u64),
                        _ => true,
                    },
                )
                .map(|page| first_row(page)..first_row(page + 1));
            let selection = RowSelection::from_consecutive_ranges(kept, rows);
            if selection.selects_any() {
                access.scan_selection(index, selection);
            } else {
                access.skip(index);
            }
        }
    }
    let Some(filter) = filter else {
        return access;
    };
    let unused = ParquetFileMetrics::new(0, "", &ExecutionPlanMetricsSet::new());
    PagePruningAccessPlanFilter::new(filter, footer.schema.clone()).prune_plan_with_page_index(
        access,
        &footer.schema,
        metadata.file_metadata().schema_descr(),
        metadata,
        &unused,
    )
}

fn fingerprint_column<'a>(footer: &Footer, request: &'a Request) -> Option<(usize, &'a [u64])> {
    let (name, wanted) = request.fingerprints.as_ref()?;
    let descriptor = footer.metadata.file_metadata().schema_descr();
    let root = footer.schema.index_of(name).ok()?;
    let leaf =
        (0..descriptor.num_columns()).find(|&leaf| descriptor.get_column_root_idx(leaf) == root)?;
    Some((leaf, wanted))
}

/// Whether the ascending `values` have one from `min` to `max`.
fn any_between(values: &[u64], min: u64, max: u64) -> bool {
    let first = values.partition_point(|&value| value < min);
    values.get(first).is_some_and(|&value| value <= max)
}

struct ReaderFactory {
    shared: Arc<Shared>,
    file: BlockFile,
    selection: Arc<Selection>,
}

impl fmt::Debug for ReaderFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ReaderFactory({})", self.file.path)
    }
}

impl ParquetFileReaderFactory for ReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> DfResult<Box<dyn AsyncFileReader + Send>> {
        let selection = self.selection.clone();
        let mut row_groups = selection.access.row_group_indexes();
        if let Some(range) = &file.range {
            row_groups.retain(|&index| is_in(&selection.metadata, index, range));
        }
        Ok(Box::new(BlockReader {
            file: self.file.clone(),
            selection,
            row_groups,
            window: Window::default(),
            max_window: if self.shared.limited { 1 } else { usize::MAX },
            permit: None,
            ahead: MemoryConsumer::new("BlockReader").register(&self.shared.memory),
            metrics: ParquetFileMetrics::new(
                partition_index,
                file.object_meta.location.as_ref(),
                metrics,
            ),
            shared: self.shared.clone(),
        }))
    }
}

/// Whether DataFusion will read a row group as part of `range` of the file: see
/// [`RowGroupAccessPlanFilter::prune_by_range`].
fn is_in(metadata: &ParquetMetaData, row_group: usize, range: &FileRange) -> bool {
    let column = metadata.row_group(row_group).column(0);
    let start = column
        .dictionary_page_offset()
        .unwrap_or_else(|| column.data_page_offset());
    (range.start..range.end).contains(&start)
}

/// Fetches the data of one block, ahead of what the decoder asks for.
struct BlockReader {
    shared: Arc<Shared>,
    file: BlockFile,
    selection: Arc<Selection>,
    /// The row groups this reader will be asked for, in order.
    row_groups: Vec<usize>,
    window: Window,
    /// The most row groups to fetch at once.
    max_window: usize,
    /// Held from the first request until the reader is dropped.
    permit: Option<OwnedSemaphorePermit>,
    /// Memory for row groups fetched before their turn. What the decoder needs
    /// right away is not counted, as DataFusion does not count it either.
    ahead: MemoryReservation,
    metrics: ParquetFileMetrics,
}

/// Data that has been fetched.
#[derive(Default)]
struct Window {
    /// Positions in [`BlockReader::row_groups`].
    row_groups: Range<usize>,
    /// By start.
    data: Vec<Fetched>,
}

struct Fetched {
    range: Range<u64>,
    bytes: Bytes,
    /// Whether it was a guess that this is needed, and how much of it was.
    guess: bool,
    used: u64,
}

impl Window {
    /// The position in `data` of the part that has all of `range`.
    fn find(&self, range: &Range<u64>) -> Option<usize> {
        let after = self.data.partition_point(|f| f.range.start <= range.start);
        let position = after.checked_sub(1)?;
        (range.end <= self.data[position].range.end).then_some(position)
    }

    fn take(&mut self, range: &Range<u64>) -> Option<Bytes> {
        let position = self.find(range)?;
        let held = &mut self.data[position];
        let length = range.end - range.start;
        held.used += length;
        let start = (range.start - held.range.start) as usize;
        Some(held.bytes.slice(start..start + length as usize))
    }
}

impl BlockReader {
    async fn read(&mut self, ranges: Vec<Range<u64>>) -> ParquetResult<Vec<Bytes>> {
        let Some(first) = ranges.first() else {
            return Ok(Vec::new());
        };
        let metadata = &self.selection.metadata;
        let position = self
            .row_groups
            .partition_point(|&g| metadata.row_group(g).column(0).byte_range().0 <= first.start)
            .saturating_sub(1);
        if !self.window.row_groups.contains(&position) {
            self.fill_window(position).await?;
        }
        let missing: Vec<_> = ranges
            .iter()
            .filter(|range| self.window.find(range).is_none())
            .cloned()
            .collect();
        let mut fetched = self.fetch(&missing).await?.into_iter();
        ranges
            .iter()
            .map(|range| self.window.take(range).or_else(|| fetched.next()))
            .collect::<Option<_>>()
            .ok_or_else(|| ParquetError::General("the store returned too little data".into()))
    }

    /// Replace the window by one that starts at `position`.
    async fn fill_window(&mut self, position: usize) -> ParquetResult<()> {
        self.close_window();
        // Without filters, everything is needed.
        let certain = self.selection.filter_columns.is_empty();
        let all_columns = certain || self.shared.guesses.pay_off();
        let mut parts = Vec::new();
        let mut total = 0;
        let mut end = position;
        for &row_group in self.row_groups.iter().skip(position).take(self.max_window) {
            let filtered = self.ranges(row_group, &self.selection.filter_columns, true);
            let other = match all_columns {
                true => self.ranges(row_group, &self.selection.other_columns, false),
                false => Vec::new(),
            };
            let size = length(&filtered) + length(&other);
            let fits = total + size <= WINDOW_BYTES;
            if end > position && (!fits || self.ahead.try_grow(size as usize).is_err()) {
                break;
            }
            // What the filters use is needed now. Whether the other columns
            // are depends on what the filters find, so get those only if that
            // costs little.
            parts.extend(filtered.into_iter().map(|range| (range, false)));
            if fits {
                parts.extend(other.into_iter().map(|range| (range, !certain)));
            }
            total += size;
            end += 1;
        }
        self.max_window = self.max_window.saturating_mul(2);
        parts.sort_unstable_by_key(|(range, _)| range.start);
        let ranges: Vec<_> = parts.iter().map(|(range, _)| range.clone()).collect();
        let data = self.fetch(&ranges).await?;
        let fetched = |((range, guess), bytes)| Fetched {
            range,
            bytes,
            guess,
            used: 0,
        };
        self.window = Window {
            row_groups: position..end,
            data: parts.into_iter().zip(data).map(fetched).collect(),
        };
        Ok(())
    }

    /// Drop the window, and let the scan learn from it.
    fn close_window(&mut self) {
        let window = std::mem::take(&mut self.window);
        let guesses = window.data.iter().filter(|fetched| fetched.guess);
        let (read, used) = guesses.fold((0, 0), |(read, used), fetched| {
            let length = fetched.range.end - fetched.range.start;
            (read + length, used + fetched.used)
        });
        self.shared.guesses.settle(read, used);
        self.ahead.free();
    }

    async fn fetch(&self, ranges: &[Range<u64>]) -> ParquetResult<Vec<Bytes>> {
        self.metrics.bytes_scanned.add(length(ranges) as usize);
        self.shared.cache.read(&self.file, ranges).await
    }

    /// What the decoder will read of `columns` in a row group. It decodes
    /// columns that it also filters on in whole batches, to keep the values.
    fn ranges(&self, row_group: usize, columns: &[usize], batches: bool) -> Vec<Range<u64>> {
        let metadata = &self.selection.metadata;
        let group = metadata.row_group(row_group);
        let selected = match &self.selection.access.inner()[row_group] {
            RowGroupAccess::Selection(selection) if batches => Some(whole_batches(
                selection,
                self.shared.batch_size,
                group.num_rows() as usize,
            )),
            RowGroupAccess::Selection(selection) => Some(selection.clone()),
            _ => None,
        };
        let pages = metadata.offset_index().map(|index| &index[row_group]);
        let mut ranges = Vec::new();
        for &column in columns {
            let (start, length) = group.column(column).byte_range();
            let (Some(selected), Some(pages)) = (&selected, pages) else {
                ranges.push(start..start + length);
                continue;
            };
            let pages = &pages[column].page_locations;
            if let Some(first) = pages.first().filter(|page| page.offset as u64 != start) {
                // A dictionary.
                ranges.push(start..first.offset as u64);
            }
            ranges.extend(selected.scan_ranges(pages));
        }
        ranges
    }
}

impl Drop for BlockReader {
    fn drop(&mut self) {
        self.close_window();
    }
}

fn length(ranges: &[Range<u64>]) -> u64 {
    ranges.iter().map(|range| range.end - range.start).sum()
}

/// Extend a selection to whole batches, counted from the first row.
fn whole_batches(selection: &RowSelection, batch: usize, rows: usize) -> RowSelection {
    let mut ranges: Vec<Range<usize>> = Vec::new();
    let mut row = 0;
    for selector in selection.iter() {
        let end = row + selector.row_count;
        if !selector.skip && end > row {
            let start = row / batch * batch;
            let end = end.next_multiple_of(batch).min(rows);
            match ranges.last_mut() {
                Some(last) if start <= last.end => last.end = end,
                _ => ranges.push(start..end),
            }
        }
        row = end;
    }
    RowSelection::from_consecutive_ranges(ranges.into_iter(), rows)
}

impl AsyncFileReader for BlockReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            let bytes = self.read(vec![range]).await?;
            Ok(bytes.into_iter().next().unwrap_or_default())
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.read(ranges).boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            if self.permit.is_none() {
                let open = self.shared.open.clone();
                self.permit = Some(open.acquire_owned().await.expect("never closed"));
            }
            Ok(self.selection.metadata.clone())
        }
        .boxed()
    }
}
