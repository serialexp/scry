//! The parts of block files that say where the data is.
//!
//! A Parquet file ends with a footer that lists every column chunk of every
//! row group, and just before it an index of every page. Without a cache each
//! query fetches both, in three requests one after another, before it can ask
//! for any data. Blocks never change, so [`FooterCache`] keeps them.
//!
//! Neither is kept whole. A metrics block has some 90 columns, nearly all of
//! them inside `descriptor` and `point`, while charts read four plain ones.
//! For those a [`Footer`] leaves the struct columns out, and the page index is
//! read and kept per row group, only for the row groups a query looks into.

use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use futures::{stream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::ObjectStore;
use parquet::arrow::{encode_arrow_schema, parquet_to_arrow_schema, ARROW_SCHEMA_META_KEY};
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    FileMetaData, FooterTail, KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
    RowGroupMetaData,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::reader::{ChunkReader, Length};
use parquet::schema::types::{SchemaDescriptor, Type};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::byte_lru::ByteLru;
use crate::result_cache::ReleaseReport;

/// Default byte budget. A block takes about 100 KiB without its struct
/// columns, plus some 15 KiB per row group that queries look into.
pub const DEFAULT_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Requests for block data in flight at a time, over all queries.
const MAX_CONCURRENT_GETS: usize = 96;
/// And for one read, such as the pages of one row group.
const MAX_CONCURRENT_GETS_PER_READ: usize = 32;
/// Footers decoded at a time, over all queries.
const MAX_CONCURRENT_FILLS: usize = 32;

/// Unwanted bytes worth reading to join two requests into one.
const MAX_GAP: u64 = 128 * 1024;

/// How much of a file's end to ask for first, hoping to get the whole footer.
const FOOTER_GUESS: Range<u64> = 64 * 1024..1024 * 1024;

/// Length and magic number at the very end of a Parquet file.
const FOOTER_TAIL: usize = 8;

type Result<T> = std::result::Result<T, ParquetError>;

/// One block file in object storage.
#[derive(Clone)]
pub(crate) struct BlockFile {
    pub uuid: Uuid,
    pub path: Path,
    pub size: u64,
    pub store: Arc<dyn ObjectStore>,
}

/// Where a block's data is and what range of values it has.
pub(crate) struct Footer {
    /// Without a page index.
    pub metadata: ParquetMetaData,
    /// The Arrow schema of the columns in `metadata`.
    pub schema: SchemaRef,
}

/// The page index of one row group, by column.
pub(crate) struct RowGroupPages {
    pub columns: Vec<ColumnIndexMetaData>,
    pub offsets: Vec<OffsetIndexMetaData>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct FooterKey {
    block: Uuid,
    structs: bool,
}

/// Footers and page indexes of recently queried blocks.
///
/// Queries find it as an extension of their `SessionConfig`; without one, each
/// scan makes its own and drops it afterwards.
pub struct FooterCache {
    footers: ByteLru<FooterKey, Footer>,
    pages: ByteLru<(FooterKey, usize), RowGroupPages>,
    budget_bytes: usize,
    hits: AtomicU64,
    misses: AtomicU64,
    fills: Semaphore,
    gets: Semaphore,
}

/// Point-in-time counters, for telemetry.
#[derive(Debug, Clone, Copy, Default)]
pub struct FooterCacheStats {
    /// Footers and per-row-group page indexes found in the cache.
    pub hits: u64,
    pub misses: u64,
    pub entries: usize,
    pub bytes_in: usize,
    pub budget_bytes: usize,
}

impl FooterCacheStats {
    /// The counters since `earlier`, next to the present gauges.
    pub fn delta(self, earlier: Self) -> Self {
        Self {
            hits: self.hits.saturating_sub(earlier.hits),
            misses: self.misses.saturating_sub(earlier.misses),
            ..self
        }
    }
}

impl Default for FooterCache {
    fn default() -> Self {
        Self::with_budget_bytes(DEFAULT_BUDGET_BYTES)
    }
}

impl FooterCache {
    pub fn with_budget_bytes(budget_bytes: usize) -> Self {
        // Every query over a block needs its footer and few of its row groups,
        // so the two do not compete: one long query must not push out the
        // footers that all the others start with.
        let half = budget_bytes / 2;
        Self {
            footers: ByteLru::new(half),
            pages: ByteLru::new(budget_bytes - half),
            budget_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            fills: Semaphore::new(MAX_CONCURRENT_FILLS),
            gets: Semaphore::new(MAX_CONCURRENT_GETS),
        }
    }

    pub fn stats(&self) -> FooterCacheStats {
        let (footers, footer_bytes) = self.footers.usage();
        let (pages, page_bytes) = self.pages.usage();
        FooterCacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            entries: footers + pages,
            bytes_in: footer_bytes + page_bytes,
            budget_bytes: self.budget_bytes,
        }
    }

    /// Drop everything held, to relieve memory pressure.
    pub fn clear_loaded(&self) -> ReleaseReport {
        let (footers, footer_bytes) = self.footers.clear();
        let (pages, page_bytes) = self.pages.clear();
        ReleaseReport {
            entries: footers + pages,
            bytes: footer_bytes + page_bytes,
        }
    }

    fn count(&self, hit: bool) {
        let counter = if hit { &self.hits } else { &self.misses };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Read `ranges` of a block, joining the ones that lie close together.
    pub(crate) async fn read(&self, file: &BlockFile, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let joined = join_close(ranges);
        let data: Vec<Bytes> = stream::iter(joined.clone())
            .map(|range| self.get(file, range))
            .buffered(MAX_CONCURRENT_GETS_PER_READ)
            .try_collect()
            .await?;
        ranges
            .iter()
            .map(|range| {
                if range.is_empty() {
                    return Ok(Bytes::new());
                }
                let after = joined.partition_point(|whole| whole.start <= range.start);
                let start = (range.start - joined[after - 1].start) as usize;
                let end = start + (range.end - range.start) as usize;
                let data = &data[after - 1];
                (end <= data.len())
                    .then(|| data.slice(start..end))
                    .ok_or_else(|| ParquetError::EOF(format!("{} is cut short", file.path)))
            })
            .collect()
    }

    async fn get(&self, file: &BlockFile, range: Range<u64>) -> Result<Bytes> {
        let _permit = self.gets.acquire().await.expect("never closed");
        // Not `get_range`: this one reuses buffers.
        let mut bytes = file.store.get_ranges(&file.path, &[range]).await?;
        bytes
            .pop()
            .ok_or_else(|| ParquetError::General("the store returned no data".into()))
    }

    /// The block's footer, with or without its struct columns.
    pub(crate) async fn footer(&self, file: &BlockFile, structs: bool) -> Result<Arc<Footer>> {
        let key = FooterKey {
            block: file.uuid,
            structs,
        };
        let mut hit = true;
        let footer = self
            .footers
            .get_or_load(key, async {
                hit = false;
                let _permit = self.fills.acquire().await.expect("never closed");
                let footer = self.load_footer(file, structs).await?;
                let bytes = footer.metadata.memory_size();
                Ok::<_, ParquetError>((footer, bytes))
            })
            .await;
        self.count(hit);
        footer
    }

    async fn load_footer(&self, file: &BlockFile, structs: bool) -> Result<Footer> {
        let guess = (file.size / 64).clamp(FOOTER_GUESS.start, FOOTER_GUESS.end);
        let start = file.size.saturating_sub(guess);
        let end = self.read_one(file, start..file.size).await?;
        let tail = end
            .last_chunk::<FOOTER_TAIL>()
            .ok_or_else(|| ParquetError::EOF(format!("{} is no Parquet file", file.path)))?;
        let length = FooterTail::try_new(tail)?.metadata_length();
        let wanted = length + FOOTER_TAIL;
        let footer = if wanted <= end.len() {
            end.slice(end.len() - wanted..end.len() - FOOTER_TAIL)
        } else {
            let first = file.size.checked_sub(wanted as u64).ok_or_else(|| {
                ParquetError::EOF(format!("the footer of {} is cut short", file.path))
            })?;
            let missing = self.read_one(file, first..start).await?;
            let mut whole = Vec::with_capacity(length);
            whole.extend_from_slice(&missing);
            whole.extend_from_slice(&end[..end.len() - FOOTER_TAIL]);
            whole.into()
        };
        // Up to a megabyte of Thrift, which takes several milliseconds.
        tokio::task::spawn_blocking(move || decode_footer(&footer, structs))
            .await
            .map_err(|e| ParquetError::General(format!("decoding a footer: {e}")))?
    }

    async fn read_one(&self, file: &BlockFile, range: Range<u64>) -> Result<Bytes> {
        let mut bytes = self.read(file, &[range]).await?;
        Ok(bytes.pop().unwrap_or_default())
    }

    /// The page indexes of `row_groups`, in that order, or `None` if the file
    /// was written without.
    pub(crate) async fn pages(
        &self,
        file: &BlockFile,
        footer: &Footer,
        structs: bool,
        row_groups: &[usize],
    ) -> Result<Option<Vec<Arc<RowGroupPages>>>> {
        let key = |row_group| {
            let block = FooterKey {
                block: file.uuid,
                structs,
            };
            (block, row_group)
        };
        let mut found: Vec<Option<Arc<RowGroupPages>>> = row_groups
            .iter()
            .map(|&row_group| self.pages.get(&key(row_group)))
            .collect();
        found.iter().for_each(|pages| self.count(pages.is_some()));

        // Two ranges per missing row group: the values of its pages, and
        // their places in the file.
        let mut ranges = Vec::new();
        for (&row_group, _) in row_groups.iter().zip(&found).filter(|(_, p)| p.is_none()) {
            let columns = footer.metadata.row_group(row_group).columns();
            let offsets = columns.iter().map(|c| {
                Some((
                    c.offset_index_offset()? as u64,
                    c.offset_index_length()? as u64,
                ))
            });
            let Some(offsets) = span(offsets) else {
                return Ok(None);
            };
            let values = columns.iter().filter_map(|c| {
                Some(Some((
                    c.column_index_offset()? as u64,
                    c.column_index_length()? as u64,
                )))
            });
            ranges.push(span(values).unwrap_or(0..0));
            ranges.push(offsets);
        }
        let mut data = self.read(file, &ranges).await?.into_iter();
        let mut ranges = ranges.into_iter();
        for (pages, &row_group) in found.iter_mut().zip(row_groups) {
            if pages.is_some() {
                continue;
            }
            let mut piece = || Piece {
                file_size: file.size,
                start: ranges.next().map_or(0, |range| range.start),
                bytes: data.next().unwrap_or_default(),
            };
            let (values, offsets) = (piece(), piece());
            let (decoded, bytes) = decode_pages(footer, row_group, &values, &offsets)?;
            let decoded = Arc::new(decoded);
            self.pages.insert(key(row_group), decoded.clone(), bytes);
            *pages = Some(decoded);
        }
        Ok(found.into_iter().collect())
    }
}

/// The fewest ranges that cover all of `ranges`, in order, without reading more
/// than [`MAX_GAP`] in vain between any two.
fn join_close(ranges: &[Range<u64>]) -> Vec<Range<u64>> {
    let mut ranges: Vec<_> = ranges.iter().filter(|r| !r.is_empty()).cloned().collect();
    ranges.sort_unstable_by_key(|range| range.start);
    ranges.dedup_by(|next, whole| {
        let close = next.start <= whole.end.saturating_add(MAX_GAP);
        if close {
            whole.end = whole.end.max(next.end);
        }
        close
    });
    ranges
}

/// The range from the first to the last of `(offset, length)`, or `None` if
/// there are none or one of them is missing.
fn span(parts: impl Iterator<Item = Option<(u64, u64)>>) -> Option<Range<u64>> {
    let mut whole: Option<Range<u64>> = None;
    for part in parts {
        let (offset, length) = part?;
        let end = offset + length;
        whole = Some(match whole {
            Some(range) => range.start.min(offset)..range.end.max(end),
            None => offset..end,
        });
    }
    whole
}

fn decode_footer(bytes: &[u8], structs: bool) -> Result<Footer> {
    let metadata = ParquetMetaDataReader::decode_metadata(bytes)?;
    let file = metadata.file_metadata();
    let schema = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())?;
    if structs {
        return Ok(Footer {
            metadata,
            schema: Arc::new(schema),
        });
    }
    let roots: Vec<usize> = (0..schema.fields().len())
        .filter(|&root| !matches!(schema.field(root).data_type(), DataType::Struct(_)))
        .collect();
    let schema = schema.project(&roots)?;
    Ok(Footer {
        metadata: keep_columns(&metadata, &roots, encode_arrow_schema(&schema))?,
        schema: Arc::new(schema),
    })
}

/// The metadata of the same file as if it only had the columns `roots`.
fn keep_columns(
    metadata: &ParquetMetaData,
    roots: &[usize],
    arrow_schema: String,
) -> Result<ParquetMetaData> {
    let file = metadata.file_metadata();
    let all = file.schema_descr();
    let fields = all.root_schema().get_fields();
    let root = Type::group_type_builder(all.root_schema().name())
        .with_fields(roots.iter().map(|&root| fields[root].clone()).collect())
        .build()?;
    let kept = Arc::new(SchemaDescriptor::new(Arc::new(root)));
    let leaves: Vec<usize> = (0..all.num_columns())
        .filter(|&leaf| roots.contains(&all.get_column_root_idx(leaf)))
        .collect();

    let row_groups = metadata
        .row_groups()
        .iter()
        .map(|row_group| {
            RowGroupMetaData::builder(kept.clone())
                .set_num_rows(row_group.num_rows())
                .set_total_byte_size(row_group.total_byte_size())
                .set_column_metadata(
                    leaves
                        .iter()
                        .map(|&leaf| row_group.column(leaf).clone())
                        .collect(),
                )
                .build()
        })
        .collect::<Result<Vec<_>>>()?;
    let file = FileMetaData::new(
        file.version(),
        file.num_rows(),
        file.created_by().map(str::to_owned),
        Some(vec![KeyValue::new(
            ARROW_SCHEMA_META_KEY.to_owned(),
            arrow_schema,
        )]),
        kept,
        file.column_orders()
            .map(|orders| leaves.iter().map(|&leaf| orders[leaf]).collect()),
    );
    Ok(ParquetMetaData::new(file, row_groups))
}

fn decode_pages(
    footer: &Footer,
    row_group: usize,
    values: &Piece,
    offsets: &Piece,
) -> Result<(RowGroupPages, usize)> {
    let one = ParquetMetaData::new(
        footer.metadata.file_metadata().clone(),
        vec![footer.metadata.row_group(row_group).clone()],
    );
    let without = one.memory_size();
    let read = |metadata, piece: &Piece, columns, offsets| {
        let mut reader = ParquetMetaDataReader::new_with_metadata(metadata)
            .with_column_index_policy(columns)
            .with_offset_index_policy(offsets);
        reader.read_page_indexes_sized(piece, piece.file_size)?;
        reader.finish()
    };
    use PageIndexPolicy::{Optional, Required, Skip};
    let with_offsets = read(one, offsets, Skip, Required)?;
    let offsets = with_offsets
        .offset_index()
        .and_then(|index| index.first())
        .cloned()
        .ok_or_else(|| ParquetError::General("a row group has no page offsets".into()))?;
    let mut bytes = with_offsets.memory_size() - without;
    let columns = if values.bytes.is_empty() {
        vec![ColumnIndexMetaData::NONE; offsets.len()]
    } else {
        let with_values = read(
            with_offsets.into_builder().set_offset_index(None).build(),
            values,
            Optional,
            Skip,
        )?;
        bytes += with_values.memory_size() - without;
        with_values
            .column_index()
            .and_then(|index| index.first())
            .cloned()
            .unwrap_or_else(|| vec![ColumnIndexMetaData::NONE; offsets.len()])
    };
    Ok((RowGroupPages { columns, offsets }, bytes))
}

/// One range of a file, for a decoder that expects the whole file.
struct Piece {
    file_size: u64,
    start: u64,
    bytes: Bytes,
}

impl Length for Piece {
    fn len(&self) -> u64 {
        self.file_size
    }
}

impl ChunkReader for Piece {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> Result<Self::T> {
        use bytes::Buf;
        let end = self.start + self.bytes.len() as u64;
        Ok(self
            .get_bytes(start, end.saturating_sub(start) as usize)?
            .reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        let from = start.checked_sub(self.start).map(|from| from as usize);
        match from.and_then(|from| Some(from..from.checked_add(length)?)) {
            Some(range) if range.end <= self.bytes.len() => Ok(self.bytes.slice(range)),
            _ => Err(ParquetError::EOF(format!(
                "{length} bytes at {start} are outside the page index that was read"
            ))),
        }
    }
}
