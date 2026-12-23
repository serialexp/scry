//! Reading a parquet file a bounded run of pages at a time.
//!
//! The stock async reader fetches every column chunk of a row group before it
//! decodes the first row, so a K-way merge holds K compressed row groups. A
//! block's offset index says where each page is and which row it starts at,
//! which lets [`RunPlan`] cut a row group into consecutive row ranges that each
//! need only a few new pages. [`stream_runs`] reads those ranges in order.
//!
//! Columns page at different rates: one page of a narrow column spans many
//! pages of a wide one. A page needed by the next run too is carried over in
//! memory, so no page is fetched twice.
//!
//! Runs are small, so waiting for each one's requests would dominate a merge
//! from a remote store. The next run is fetched while the current one decodes.

use std::ops::Range;
use std::sync::{Arc, Mutex};

use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, Stream};
use object_store::{coalesce_ranges, path::Path as ObjPath, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, RowSelection,
};
use parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use tokio::task::JoinSet;

/// New page bytes one run may add to the pages carried into it. Larger means
/// fewer object-store requests per merge; smaller means less memory per input.
const RUN_NEW_BYTES: u64 = 2 * 1024 * 1024;

/// Unneeded bytes worth fetching to save a request. They stay resident with
/// the run, so this is far below the object store's 1 MiB default.
const MAX_COALESCE_GAP: u64 = 64 * 1024;

/// Rows of one row group whose pages are resident together.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Run {
    row_group: usize,
    /// `None` reads the whole group: its offset index is missing or unusable.
    rows: Option<Range<usize>>,
    /// Fetched bytes this run holds: its new pages, gaps between them, and the
    /// pages carried into it.
    bytes: u64,
}

impl Run {
    /// Whether `next` is fetched while this run decodes. Two whole row groups
    /// are too much to hold together.
    fn reads_ahead(&self, next: &Run) -> bool {
        self.rows.is_some() && next.rows.is_some()
    }
}

/// How to read one file, and the most page bytes that keeps resident.
#[derive(Debug, Clone)]
pub(crate) struct RunPlan {
    runs: Arc<[Run]>,
    /// Peak fetched (compressed) bytes held for one file: a run and, where it
    /// is fetched ahead, the next one.
    pub(crate) resident: u64,
}

impl RunPlan {
    pub(crate) fn new(metadata: &ParquetMetaData) -> Self {
        Self::with_new_bytes(metadata, RUN_NEW_BYTES)
    }

    fn with_new_bytes(metadata: &ParquetMetaData, new_bytes: u64) -> Self {
        let mut runs = Vec::new();
        for row_group in 0..metadata.num_row_groups() {
            match GroupPages::new(metadata, row_group) {
                Some(pages) => pages.plan(row_group, new_bytes, &mut runs),
                None => {
                    let mut chunks: Vec<Range<u64>> = metadata
                        .row_group(row_group)
                        .columns()
                        .iter()
                        .map(|column| {
                            let (start, length) = column.byte_range();
                            start..start.saturating_add(length)
                        })
                        .collect();
                    runs.push(Run {
                        row_group,
                        rows: None,
                        bytes: coalesced_bytes(&mut chunks),
                    });
                }
            }
        }
        let alone = runs.iter().map(|run| run.bytes).max().unwrap_or(0);
        let paired = runs
            .windows(2)
            .filter(|pair| pair[0].reads_ahead(&pair[1]))
            .map(|pair| pair[0].bytes.saturating_add(pair[1].bytes))
            .max()
            .unwrap_or(0);
        Self {
            runs: runs.into(),
            resident: alone.max(paired),
        }
    }
}

struct Page {
    column: usize,
    first_row: usize,
    bytes: Range<u64>,
}

/// One row group's pages, from a validated offset index.
struct GroupPages {
    rows: usize,
    /// Dictionary page of each column that has one, needed by every run.
    dictionaries: Vec<Range<u64>>,
    columns: usize,
    /// Data pages ordered by first row.
    pages: Vec<Page>,
}

impl GroupPages {
    /// `None` if the index is absent or inconsistent with the footer.
    fn new(metadata: &ParquetMetaData, row_group: usize) -> Option<Self> {
        let group = metadata.row_group(row_group);
        let index = metadata.offset_index()?.get(row_group)?;
        let rows = usize::try_from(group.num_rows()).ok()?;
        if rows == 0 || index.len() != group.num_columns() {
            return None;
        }
        let mut dictionaries = Vec::new();
        let mut pages = Vec::new();
        for (column, (chunk, index)) in group.columns().iter().zip(index).enumerate() {
            let (chunk_start, chunk_length) = chunk.byte_range();
            let chunk_end = chunk_start.checked_add(chunk_length)?;
            let mut previous: Option<(usize, u64)> = None;
            for location in index.page_locations() {
                let start = u64::try_from(location.offset).ok()?;
                let end = start.checked_add(u64::try_from(location.compressed_page_size).ok()?)?;
                let first_row = usize::try_from(location.first_row_index).ok()?;
                let in_order = match previous {
                    None => first_row == 0 && start >= chunk_start,
                    Some((row, page_end)) => first_row > row && start >= page_end,
                };
                if !in_order || end > chunk_end || first_row >= rows {
                    return None;
                }
                if previous.is_none() && start > chunk_start {
                    dictionaries.push(chunk_start..start);
                }
                previous = Some((first_row, end));
                pages.push(Page {
                    column,
                    first_row,
                    bytes: start..end,
                });
            }
            previous?;
        }
        pages.sort_by_key(|page| (page.first_row, page.column));
        Some(Self {
            rows,
            dictionaries,
            columns: group.num_columns(),
            pages,
        })
    }

    /// Append this group's runs.
    fn plan(&self, row_group: usize, new_bytes: u64, runs: &mut Vec<Run>) {
        // Each column's page covering the current row.
        let mut open: Vec<Option<Range<u64>>> = vec![None; self.columns];
        let mut run_start = 0;
        let mut added = 0u64;
        let mut fetched: Vec<Range<u64>> = self.dictionaries.clone();
        let mut carried = 0u64;
        let mut next = 0;
        while next < self.pages.len() {
            let row = self.pages[next].first_row;
            let count = self.pages[next..]
                .iter()
                .take_while(|page| page.first_row == row)
                .count();
            let starting = &self.pages[next..next + count];
            next += count;
            let bytes: u64 = starting
                .iter()
                .map(|page| page.bytes.end - page.bytes.start)
                .sum();
            if row > run_start && added.saturating_add(bytes) > new_bytes {
                runs.push(Run {
                    row_group,
                    rows: Some(run_start..row),
                    bytes: coalesced_bytes(&mut fetched).saturating_add(carried),
                });
                fetched.clear();
                run_start = row;
                added = 0;
                // Pages open across the boundary are copied into the next run.
                let starts_here = |column| starting.iter().any(|page| page.column == column);
                carried = open
                    .iter()
                    .enumerate()
                    .filter(|(column, _)| !starts_here(*column))
                    .filter_map(|(_, page)| page.as_ref())
                    .chain(&self.dictionaries)
                    .map(|page| page.end - page.start)
                    .sum();
            }
            added = added.saturating_add(bytes);
            for page in starting {
                fetched.push(page.bytes.clone());
                open[page.column] = Some(page.bytes.clone());
            }
        }
        runs.push(Run {
            row_group,
            rows: Some(run_start..self.rows),
            bytes: coalesced_bytes(&mut fetched).saturating_add(carried),
        });
    }
}

/// Bytes fetched for `ranges` once those at most [`MAX_COALESCE_GAP`] apart
/// are joined into one request.
fn coalesced_bytes(ranges: &mut [Range<u64>]) -> u64 {
    ranges.sort_unstable_by_key(|range| range.start);
    let mut total = 0;
    let mut end: Option<u64> = None;
    for range in ranges {
        let from = match end {
            Some(end) if range.start.saturating_sub(end) <= MAX_COALESCE_GAP => end,
            _ => range.start,
        };
        total += range.end.saturating_sub(from);
        end = Some(end.unwrap_or(0).max(range.end));
    }
    total
}

/// Stream every row of the file at `path` in order, `batch_rows` at a time,
/// holding at most [`RunPlan::resident`] fetched bytes. Must be polled inside a
/// tokio runtime, which does the reading ahead.
pub(crate) fn stream_runs(
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
    metadata: ArrowReaderMetadata,
    plan: &RunPlan,
    batch_rows: usize,
) -> impl Stream<Item = Result<RecordBatch, ParquetError>> + Send {
    let state = RunStream {
        reader: RunReader {
            store,
            path,
            metadata: metadata.metadata().clone(),
            held: Arc::default(),
        },
        metadata,
        runs: plan.runs.clone(),
        batch_rows,
        next: 0,
        current: None,
        ahead: JoinSet::new(),
    };
    futures::stream::try_unfold(state, |mut state| async move {
        Ok(state.next_batch().await?.map(|batch| (batch, state)))
    })
}

struct RunStream {
    reader: RunReader,
    metadata: ArrowReaderMetadata,
    runs: Arc<[Run]>,
    batch_rows: usize,
    /// First run not yet made current.
    next: usize,
    current: Option<ParquetRecordBatchReader>,
    /// At most one task, fetching run `next`. Dropping the stream aborts it.
    ahead: JoinSet<Result<ParquetRecordBatchReader, ParquetError>>,
}

impl RunStream {
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, ParquetError> {
        loop {
            if let Some(batch) = self.current.as_mut().and_then(Iterator::next) {
                return Ok(Some(batch?));
            }
            // Free this run before another fetch can start.
            self.current = None;
            let Some(run) = self.runs.get(self.next) else {
                return Ok(None);
            };
            let reader = match self.ahead.join_next().await {
                Some(fetched) => {
                    fetched.map_err(|error| ParquetError::External(Box::new(error)))??
                }
                None => self.fetch(run)?.await?,
            };
            self.current = Some(reader);
            self.next += 1;
            if let Some(following) = self.runs.get(self.next) {
                if run.reads_ahead(following) {
                    let fetch = self.fetch(following)?;
                    self.ahead.spawn(fetch);
                }
            }
        }
    }

    /// Fetch `run`'s pages, without decoding any of them.
    fn fetch(
        &self,
        run: &Run,
    ) -> Result<BoxFuture<'static, Result<ParquetRecordBatchReader, ParquetError>>, ParquetError>
    {
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
            self.reader.clone(),
            self.metadata.clone(),
        )
        .with_row_groups(vec![run.row_group])
        .with_batch_size(self.batch_rows);
        if let Some(rows) = run.rows.clone() {
            let total = self.metadata.metadata().row_group(run.row_group).num_rows() as usize;
            builder = builder.with_row_selection(RowSelection::from_consecutive_ranges(
                std::iter::once(rows),
                total,
            ));
        }
        let mut stream = builder.build()?;
        Ok(async move {
            stream
                .next_row_group()
                .await?
                .ok_or_else(|| ParquetError::General("a page run selected no rows".into()))
        }
        .boxed())
    }
}

/// A page's position in the file and its bytes.
type HeldPage = (Range<u64>, Bytes);

/// Reads page ranges, keeping those of the latest request so that the next
/// one can reuse the pages both need.
#[derive(Clone)]
struct RunReader {
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
    metadata: Arc<ParquetMetaData>,
    held: Arc<Mutex<Vec<HeldPage>>>,
}

impl AsyncFileReader for RunReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        async move { Ok(self.store.get_range(&self.path, range).await?) }.boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, Result<Vec<Bytes>, ParquetError>> {
        async move {
            let held = std::mem::take(&mut *self.held.lock().expect("page cache lock"));
            // A page is a slice of its whole request. Copy the ones still
            // needed so that dropping `held` frees everything else first.
            let mut found: Vec<Option<Bytes>> = ranges
                .iter()
                .map(|range| {
                    held.iter()
                        .find(|(page, _)| page == range)
                        .map(|(_, bytes)| Bytes::copy_from_slice(bytes))
                })
                .collect();
            drop(held);
            let missing: Vec<Range<u64>> = ranges
                .iter()
                .zip(&found)
                .filter(|(_, bytes)| bytes.is_none())
                .map(|(range, _)| range.clone())
                .collect();
            let mut fetched = coalesce_ranges(
                &missing,
                |range| self.store.get_range(&self.path, range),
                MAX_COALESCE_GAP,
            )
            .await?
            .into_iter();
            for slot in found.iter_mut().filter(|slot| slot.is_none()) {
                *slot = fetched.next();
            }
            let pages: Vec<Bytes> = found.into_iter().flatten().collect();
            if pages.len() != ranges.len() {
                return Err(ParquetError::General(format!(
                    "fetched {} of {} page ranges",
                    pages.len(),
                    ranges.len()
                )));
            }
            *self.held.lock().expect("page cache lock") =
                ranges.into_iter().zip(pages.iter().cloned()).collect();
            Ok(pages)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>, ParquetError>> {
        async move { Ok(self.metadata.clone()) }.boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, ListBuilder, StringArray, UInt64Array, UInt64Builder};
    use arrow::compute::concat_batches;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::PageIndexPolicy;
    use parquet::file::properties::WriterProperties;

    const NEW_BYTES: u64 = 16 * 1024;

    /// A narrow column, a wide one, a dictionary column and a list column, so
    /// pages of different columns start at unrelated rows.
    fn batch(rows: usize) -> RecordBatch {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut lists = ListBuilder::new(UInt64Builder::new());
        let mut wide = Vec::with_capacity(rows);
        for row in 0..rows {
            let mut text = String::new();
            for _ in 0..row % 9 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                text.push_str(&format!("{state:x}"));
                if row % 11 != 0 {
                    lists.values().append_value(state);
                }
            }
            lists.append(row % 11 != 0);
            wide.push(text);
        }
        RecordBatch::try_from_iter([
            (
                "narrow",
                Arc::new(UInt64Array::from_iter_values(0..rows as u64)) as ArrayRef,
            ),
            ("wide", Arc::new(StringArray::from(wide))),
            (
                "dictionary",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|row| format!("value-{}", row % 50)),
                )),
            ),
            ("list", Arc::new(lists.finish())),
        ])
        .unwrap()
    }

    fn encode(batch: &RecordBatch, offset_index: bool) -> Bytes {
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(7_000))
            .set_data_page_size_limit(4 * 1024)
            .set_write_batch_size(64)
            .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
            .set_offset_index_disabled(!offset_index)
            // Unique values would make a dictionary as large as the group.
            .set_dictionary_enabled(false)
            .set_column_dictionary_enabled("dictionary".into(), true)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        out.into()
    }

    fn load(file: &Bytes) -> ArrowReaderMetadata {
        ArrowReaderMetadata::load(
            file,
            ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Optional),
        )
        .unwrap()
    }

    async fn read(file: Bytes, metadata: ArrowReaderMetadata, plan: &RunPlan) -> RecordBatch {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjPath::from("file");
        store.put(&path, file.into()).await.unwrap();
        let schema = metadata.schema().clone();
        let batches: Vec<RecordBatch> = stream_runs(store, path, metadata, plan, 100)
            .try_collect()
            .await
            .unwrap();
        concat_batches(&schema, &batches).unwrap()
    }

    #[tokio::test]
    async fn page_runs_return_every_row_in_order_within_a_fraction_of_the_group() {
        let expected = batch(20_000);
        let file = encode(&expected, true);
        let metadata = load(&file);
        let plan = RunPlan::with_new_bytes(metadata.metadata(), NEW_BYTES);

        // Runs tile each row group.
        let mut position = (0, 0);
        for run in plan.runs.iter() {
            let rows = run.rows.clone().expect("indexed file reads by page");
            if run.row_group != position.0 {
                assert_eq!(
                    position.1 as i64,
                    metadata.metadata().row_group(position.0).num_rows()
                );
                position = (position.0 + 1, 0);
            }
            assert_eq!((run.row_group, rows.start), position);
            assert!(!rows.is_empty());
            position.1 = rows.end;
        }
        let group = metadata.metadata().row_group(0).compressed_size() as u64;
        assert!(
            plan.resident < group / 3,
            "{} resident of a {group}-byte group",
            plan.resident
        );
        assert_eq!(read(file, metadata, &plan).await, expected);
    }

    #[tokio::test]
    async fn a_file_without_an_offset_index_reads_whole_groups() {
        let expected = batch(10_000);
        let file = encode(&expected, false);
        let metadata = load(&file);
        let plan = RunPlan::with_new_bytes(metadata.metadata(), NEW_BYTES);
        assert_eq!(plan.runs.len(), 2);
        assert!(plan.runs.iter().all(|run| run.rows.is_none()));
        assert!(plan.resident >= metadata.metadata().row_group(0).compressed_size() as u64);
        assert_eq!(read(file, metadata, &plan).await, expected);
    }

    /// A page both runs need comes from memory: here the object changes in
    /// between, and only the new page shows it.
    #[tokio::test]
    async fn pages_shared_by_consecutive_requests_are_fetched_once() {
        let file = encode(&batch(100), true);
        let metadata = load(&file);
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjPath::from("file");
        let put = |byte: u8| store.put(&path, Bytes::from(vec![byte; 300]).into());
        put(1).await.unwrap();
        let mut reader = RunReader {
            store: store.clone(),
            path: path.clone(),
            metadata: metadata.metadata().clone(),
            held: Arc::default(),
        };
        let first = reader
            .get_byte_ranges(vec![0..100, 100..200])
            .await
            .unwrap();
        assert_eq!(first, [vec![1u8; 100], vec![1u8; 100]]);
        put(2).await.unwrap();
        // A clone shares the held pages, as each run's reader does.
        let second = reader
            .clone()
            .get_byte_ranges(vec![100..200, 200..300])
            .await
            .unwrap();
        assert_eq!(second, [vec![1u8; 100], vec![2u8; 100]]);
        // Only the latest request is held.
        let third = reader
            .get_byte_ranges(vec![0..100, 200..300])
            .await
            .unwrap();
        assert_eq!(third, [vec![2u8; 100], vec![2u8; 100]]);
    }

    #[test]
    fn coalesced_bytes_charges_small_gaps_and_skips_large_ones() {
        let far = 500 + MAX_COALESCE_GAP + 1;
        let mut ranges = vec![far..far + 10, 0..100, 400..500];
        assert_eq!(coalesced_bytes(&mut ranges), 510);
    }
}
