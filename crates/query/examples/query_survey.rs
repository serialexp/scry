//! Measures how long a running query daemon takes to answer random, realistic
//! queries.
//!
//! It pulls real dimensions (metric names, label sets, words in log bodies,
//! service names, trace ids) from the daemon, builds the same requests the web
//! UI sends for them, and runs those over random time ranges, one at a time.
//! Every query runs three times:
//!
//! - `first`: as drawn,
//! - `moved`: with the range moved by a millisecond, so the result cache can't
//!   answer but the sidecar caches can,
//! - `same`: unchanged from `moved`, so the result cache can answer.
//!
//! Each run is one line of the TSV file, with the daemon's own phase timings.
//! A summary per query shape and range follows on stdout.
//!
//! ```bash
//! cargo run --release -p scry-query --example query_survey -- \
//!     --remote 127.0.0.1:4100 --out target/query-survey.tsv
//! ```

use std::collections::BTreeMap;
use std::io::Write;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use arrow::array::{Array, FixedSizeBinaryArray, MapArray};
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use clap::Parser;
use scry_proto::constants::{Signal, QUERY_CAP_ATTEMPT_SUPERSESSION};
use scry_proto::framing::{read_frame, write_frame};
use scry_proto::{LabelValuesRequestInput, QueryFrame, QueryFrameMsg, QueryStatsOutput};
use scry_query::client::{QueryDeadlines, QueryLimits, QueryWireClient};
use scry_query::{Query, QueryRequest};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

const SECOND: u64 = 1_000_000_000;
const HOUR: u64 = 3_600 * SECOND;

#[derive(Parser)]
struct Args {
    /// `host:port` of the query daemon.
    #[arg(long)]
    remote: String,
    /// File that receives one line per run.
    #[arg(long)]
    out: std::path::PathBuf,
    /// Different draws per query shape and range length.
    #[arg(long, default_value_t = 4)]
    draws: usize,
    /// Range lengths in hours.
    #[arg(long, value_delimiter = ',', default_value = "0.25,1,6,24,168")]
    windows: Vec<f64>,
    /// How far back ranges may lie, in hours. Every other draw ends now.
    #[arg(long, default_value_t = 168.0)]
    history: f64,
    /// Only run shapes whose name contains this.
    #[arg(long, default_value = "")]
    only: String,
    /// The same seed draws the same random numbers.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Seconds before a query counts as failed.
    #[arg(long, default_value_t = 60)]
    timeout: u64,
}

/// SplitMix64. Enough for picking dimensions, and repeatable by seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    fn pick<'a, T>(&mut self, from: &'a [T]) -> Option<&'a T> {
        let at = self.below(from.len() as u64) as usize;
        from.get(at)
    }
}

type Labels = Vec<(String, String)>;

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    MetricChart,
    MetricChartOneLabel,
    MetricChartOneSeries,
    MetricChartPerSeries,
    MetricSeriesNames,
    MetricRaw,
    MetricLabelOnly,
    LogRaw,
    LogVolume,
    LogVolumeAll,
    LogGrep,
    LogLabelCounts,
    TraceFrames,
    TraceFramesAll,
    TraceSpanStats,
    TraceById,
}

const SHAPES: [(Shape, &str); 16] = [
    (Shape::MetricChart, "metric: chart, one metric"),
    (
        Shape::MetricChartOneLabel,
        "metric: chart, metric + 1 label",
    ),
    (Shape::MetricChartOneSeries, "metric: chart, one series"),
    (
        Shape::MetricChartPerSeries,
        "metric: chart, line per series",
    ),
    (Shape::MetricSeriesNames, "metric: series names (legend)"),
    (Shape::MetricRaw, "metric: 1000 raw rows"),
    (Shape::MetricLabelOnly, "metric: chart, 1 label, no metric"),
    (Shape::LogRaw, "log: 1000 raw rows, 1 label"),
    (Shape::LogVolume, "log: volume, 1 label"),
    (Shape::LogVolumeAll, "log: volume, everything"),
    (Shape::LogGrep, "log: 1000 rows with a word"),
    (Shape::LogLabelCounts, "log: count per label value"),
    (Shape::TraceFrames, "trace: slowest, one service"),
    (Shape::TraceFramesAll, "trace: slowest, everything"),
    (Shape::TraceSpanStats, "trace: latency per span name"),
    (Shape::TraceById, "trace: one by id"),
];

/// The web UI's bucket width: at most 120 buckets over the range.
fn step(window: u64) -> String {
    const LADDER: [u64; 17] = [
        1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1_800, 3_600, 7_200, 21_600, 43_200, 86_400,
    ];
    let secs = window / SECOND;
    let step = LADDER.iter().find(|s| secs / **s <= 120);
    format!("INTERVAL '{} seconds'", step.unwrap_or(&86_400))
}

fn bucket(window: u64) -> String {
    format!(
        "CAST(date_bin({}, to_timestamp_nanos(ts_unix_nano)) AS BIGINT) AS bucket_ns",
        step(window)
    )
}

struct Survey {
    client: QueryWireClient,
    remote: String,
    rng: Rng,
    metric_names: Vec<String>,
    services: Vec<String>,
}

impl Survey {
    async fn label_values(remote: &str, signal: Signal, name: &str) -> Result<Vec<String>> {
        let mut socket = TcpStream::connect(remote).await?;
        let request = QueryFrame {
            msg: QueryFrameMsg::LabelValuesRequest(
                LabelValuesRequestInput {
                    signal: signal as u8,
                    label_name: name.to_string(),
                    ts_min_present: 0,
                    ts_min: 0,
                    ts_max_present: 0,
                    ts_max: 0,
                    capabilities: QUERY_CAP_ATTEMPT_SUPERSESSION,
                }
                .into(),
            ),
        };
        write_frame(&mut socket, &request).await?;
        socket.flush().await?;
        match read_frame::<QueryFrame, _>(&mut socket).await?.msg {
            QueryFrameMsg::LabelValuesResponse(m) => Ok(m.values),
            QueryFrameMsg::StreamError(e) => bail!("{:#06x}: {}", e.code, e.message),
            _ => bail!("unexpected answer to a label values request"),
        }
    }

    /// Rows to draw dimensions from: those of a short range that ends where
    /// the surveyed one does.
    async fn sample(
        &self,
        signal: Signal,
        matchers: Labels,
        columns: &str,
        end: u64,
    ) -> Result<Vec<RecordBatch>> {
        let response = self
            .client
            .query(QueryRequest {
                signal: signal as u8,
                query: Query {
                    matchers,
                    ts_min: Some(end - 300 * SECOND),
                    ts_max: Some(end),
                    with_labels: signal == Signal::Metrics,
                    ..Query::default()
                },
                sql: Some(format!(
                    "SELECT {columns} FROM {} LIMIT 2000",
                    table(signal)
                )),
                ..QueryRequest::default()
            })
            .await?;
        Ok(response.batches)
    }

    /// A random metric that has data at `end`, with the labels of one of its
    /// series.
    async fn series(&mut self, end: u64) -> Result<(String, Labels)> {
        for _ in 0..20 {
            let name = self
                .rng
                .pick(&self.metric_names)
                .context("no metrics")?
                .clone();
            let matchers = vec![("__name__".to_string(), name.clone())];
            let batches = self
                .sample(Signal::Metrics, matchers, "labels", end)
                .await?;
            if let Some((batch, row)) = self.row(&batches) {
                let mut labels = labels_at(batch, row)?;
                labels.retain(|(k, _)| k != "__name__");
                return Ok((name, labels));
            }
        }
        bail!("20 random metrics had no samples at that time")
    }

    /// The labels and body of a random log line near `end`.
    async fn log_line(&mut self, end: u64) -> Result<(Labels, String)> {
        let batches = self
            .sample(Signal::Logs, Vec::new(), "labels, body", end)
            .await?;
        let (batch, row) = self.row(&batches).context("no log lines at that time")?;
        Ok((labels_at(batch, row)?, text_at(batch, "body", row)?))
    }

    async fn trace_id(&mut self, end: u64) -> Result<[u8; 16]> {
        let batches = self
            .sample(Signal::Traces, Vec::new(), "trace_id", end)
            .await?;
        let (batch, row) = self.row(&batches).context("no spans at that time")?;
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .context("trace_id has an unexpected type")?;
        Ok(ids.value(row).try_into()?)
    }

    fn row<'a>(&mut self, batches: &'a [RecordBatch]) -> Option<(&'a RecordBatch, usize)> {
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            return None;
        }
        let mut at = self.rng.below(rows as u64) as usize;
        for batch in batches {
            if at < batch.num_rows() {
                return Some((batch, at));
            }
            at -= batch.num_rows();
        }
        None
    }

    /// One random query of this shape, and what it asks for.
    async fn draw(
        &mut self,
        shape: Shape,
        end: u64,
        window: u64,
    ) -> Result<(QueryRequest, String)> {
        let mut query = Query {
            ts_min: Some(end - window),
            ts_max: Some(end),
            ..Query::default()
        };
        let mut limit = None;
        let bucket = bucket(window);
        let (signal, sql) = match shape {
            Shape::MetricChart
            | Shape::MetricChartOneLabel
            | Shape::MetricChartOneSeries
            | Shape::MetricChartPerSeries
            | Shape::MetricSeriesNames
            | Shape::MetricRaw
            | Shape::MetricLabelOnly => {
                let (name, labels) = self.series(end).await?;
                if shape != Shape::MetricLabelOnly {
                    query.matchers.push(("__name__".to_string(), name));
                }
                match shape {
                    Shape::MetricChartOneSeries => query.matchers.extend(labels),
                    Shape::MetricChartOneLabel | Shape::MetricLabelOnly => {
                        query.matchers.extend(self.rng.pick(&labels).cloned());
                    }
                    _ => {}
                }
                let sql = match shape {
                    Shape::MetricRaw => {
                        limit = Some(1_000);
                        None
                    }
                    Shape::MetricSeriesNames => {
                        query.with_labels = true;
                        Some(
                            "SELECT series_fingerprint AS fp, labels FROM metrics LIMIT 20000"
                                .to_string(),
                        )
                    }
                    Shape::MetricChartPerSeries => Some(format!(
                        "SELECT {bucket}, series_fingerprint AS fp, avg(value) AS v FROM metrics \
                         WHERE point IS NULL GROUP BY fp, bucket_ns ORDER BY bucket_ns"
                    )),
                    _ => Some(format!(
                        "SELECT {bucket}, avg(value) AS v FROM metrics \
                         WHERE point IS NULL GROUP BY bucket_ns ORDER BY bucket_ns"
                    )),
                };
                (Signal::Metrics, sql)
            }
            Shape::LogRaw
            | Shape::LogVolume
            | Shape::LogVolumeAll
            | Shape::LogGrep
            | Shape::LogLabelCounts => {
                let (labels, body) = self.log_line(end).await?;
                let label = self.rng.pick(&labels).cloned();
                let sql = match shape {
                    Shape::LogRaw => {
                        query.matchers.extend(label);
                        limit = Some(1_000);
                        None
                    }
                    Shape::LogGrep => {
                        let words: Vec<&str> = body
                            .split(|c: char| !c.is_ascii_alphanumeric())
                            .filter(|w| w.len() >= 5)
                            .collect();
                        let word = self.rng.pick(&words).context("a body without words")?;
                        query.body_contains = Some((*word).to_string());
                        limit = Some(1_000);
                        None
                    }
                    Shape::LogLabelCounts => {
                        let (name, _) = label.context("a log line without labels")?;
                        Some(format!(
                            "SELECT labels['{}'] AS v, count(*) AS c \
                             FROM logs GROUP BY v ORDER BY c DESC",
                            name.replace('\'', "''")
                        ))
                    }
                    _ => {
                        if shape == Shape::LogVolume {
                            query.matchers.extend(label);
                        }
                        Some(format!(
                            "SELECT {bucket}, severity, count(*) AS n FROM logs \
                             GROUP BY bucket_ns, severity ORDER BY bucket_ns"
                        ))
                    }
                };
                (Signal::Logs, sql)
            }
            Shape::TraceFrames | Shape::TraceFramesAll | Shape::TraceSpanStats => {
                if shape != Shape::TraceFramesAll {
                    let service = self.rng.pick(&self.services).context("no services")?;
                    query
                        .matchers
                        .push(("service.name".to_string(), service.clone()));
                }
                let sql = if shape == Shape::TraceSpanStats {
                    "SELECT name, count(*) AS n, avg(end_unix_nano - start_unix_nano) AS dur, \
                     max(end_unix_nano - start_unix_nano) AS worst \
                     FROM traces GROUP BY name ORDER BY n DESC LIMIT 100"
                } else {
                    "SELECT trace_id, MIN(start_unix_nano) AS t0, MAX(end_unix_nano) AS t1, \
                     MAX(end_unix_nano) - MIN(start_unix_nano) AS dur_ns, COUNT(*) AS spans \
                     FROM traces GROUP BY trace_id ORDER BY dur_ns DESC LIMIT 5000"
                };
                (Signal::Traces, Some(sql.to_string()))
            }
            Shape::TraceById => {
                query.trace_id = Some(self.trace_id(end).await?);
                (Signal::Traces, None)
            }
        };
        let mut what: Vec<String> = query
            .matchers
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        what.extend(query.body_contains.iter().map(|w| format!("contains {w}")));
        if shape == Shape::LogLabelCounts {
            what.extend(sql.iter().map(|s| s.chars().take(60).collect()));
        }
        let request = QueryRequest {
            signal: signal as u8,
            query,
            sql,
            limit,
            request_id: Some("query-survey".to_string()),
            live: false,
        };
        Ok((request, what.join(", ")))
    }
}

fn table(signal: Signal) -> &'static str {
    match signal {
        Signal::Metrics => "metrics",
        Signal::Logs => "logs",
        Signal::Traces => "traces",
        Signal::Profiles => "profiles",
        Signal::Dummy => "dummy",
    }
}

fn labels_at(batch: &RecordBatch, row: usize) -> Result<Labels> {
    let map = batch
        .column_by_name("labels")
        .and_then(|c| c.as_any().downcast_ref::<MapArray>())
        .context("labels is not a map column")?;
    let entries = map.value(row);
    let options = FormatOptions::default();
    let keys = ArrayFormatter::try_new(entries.column(0), &options)?;
    let values = ArrayFormatter::try_new(entries.column(1), &options)?;
    Ok((0..entries.len())
        .map(|i| (keys.value(i).to_string(), values.value(i).to_string()))
        .collect())
}

fn text_at(batch: &RecordBatch, column: &str, row: usize) -> Result<String> {
    let column = batch.column_by_name(column).context("missing column")?;
    let options = FormatOptions::default();
    let format = ArrayFormatter::try_new(column, &options)?;
    Ok(format.value(row).to_string())
}

/// The daemon's timings as TSV columns, `server_ms` through `cache_hit`.
fn stat_columns(t: &QueryStatsOutput, rows: u64) -> String {
    format!(
        "{:.1}\t{:.1}\t{:.1}\t{:.1}\t{:.1}\t{:.1}\t{:.1}\t{:.1}\t{:.1}\t{}\t{}\t{}\t{rows}\t{}",
        ms(t.server_total_us),
        ms(t.catalog_us),
        ms(t.register_us),
        ms(t.plan_us),
        ms(t.execute_us),
        ms(t.postings_fetch_us),
        ms(t.bloom_fetch_us),
        ms(t.df_opening_us),
        ms(t.df_scanning_us),
        t.blocks_considered,
        t.blocks_scanned,
        t.bytes_scanned,
        t.cache_hit,
    )
}

fn ms(us: u64) -> f64 {
    us as f64 / 1e3
}

/// Value at `percent` of a non-empty sorted list, rounded up to a real one.
fn percentile(sorted: &[f64], percent: usize) -> f64 {
    let rank = (sorted.len() * percent).div_ceil(100).max(1);
    sorted[rank - 1]
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let total = Duration::from_secs(args.timeout);
    let client = QueryWireClient::new(args.remote.clone())
        .with_deadlines(QueryDeadlines {
            total,
            ..QueryDeadlines::default()
        })
        .with_limits(QueryLimits {
            max_frames: 1 << 20,
            max_bytes: 512 << 20,
            max_rows: 20_000_000,
        });
    let mut survey = Survey {
        metric_names: Survey::label_values(&args.remote, Signal::Metrics, "__name__").await?,
        services: Survey::label_values(&args.remote, Signal::Traces, "service.name").await?,
        client,
        remote: args.remote.clone(),
        rng: Rng(args.seed),
    };
    println!(
        "{}: {} metric names, {} services",
        survey.remote,
        survey.metric_names.len(),
        survey.services.len()
    );

    let mut out = std::io::BufWriter::new(std::fs::File::create(&args.out)?);
    writeln!(
        out,
        "shape\twindow_h\tage_h\trun\twall_ms\tserver_ms\tcatalog_ms\tregister_ms\tplan_ms\t\
         execute_ms\tpostings_ms\tbloom_ms\topening_ms\tscanning_ms\tblocks\tblocks_scanned\t\
         bytes\trows\tcache_hit\terror\tquery"
    )?;
    // (shape, window, run) → (wall, server) of the runs that answered, and failures.
    type Cell = (Vec<f64>, Vec<f64>, usize);
    let mut cells: BTreeMap<(usize, usize, usize), Cell> = BTreeMap::new();

    for (s, (shape, name)) in SHAPES.iter().enumerate() {
        if !name.contains(&args.only) {
            continue;
        }
        let mut too_slow = false;
        for (w, hours) in args.windows.iter().enumerate() {
            if too_slow {
                println!(
                    "{name}: longer ranges skipped, every {hours} h query would be slower still"
                );
                break;
            }
            let window = (hours * HOUR as f64) as u64;
            let mut failed = 0;
            for draw in 0..args.draws {
                let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
                let span = (args.history * HOUR as f64) as u64;
                let age = if draw % 2 == 0 {
                    0
                } else {
                    survey.rng.below(span.saturating_sub(window))
                };
                let (mut request, what) = match survey.draw(*shape, now - age, window).await {
                    Ok(drawn) => drawn,
                    Err(e) => {
                        println!("{name}, {hours} h: nothing to query: {e:#}");
                        continue;
                    }
                };
                for (r, run) in ["first", "moved", "same"].into_iter().enumerate() {
                    if run == "moved" {
                        for bound in [&mut request.query.ts_min, &mut request.query.ts_max] {
                            *bound = bound.map(|t| t - SECOND / 1_000);
                        }
                    }
                    let started = Instant::now();
                    let result = survey
                        .client
                        .query_streaming(request.clone(), |_| Ok(()))
                        .await;
                    let wall = started.elapsed().as_secs_f64() * 1e3;
                    let cell = cells.entry((s, w, r)).or_default();
                    let (columns, error) = match result {
                        Ok(summary) => {
                            let stats = summary.stats.context("no timings from the daemon")?;
                            cell.0.push(wall);
                            cell.1.push(ms(stats.server_total_us));
                            (stat_columns(&stats, summary.total_rows), String::new())
                        }
                        Err(e) => {
                            cell.2 += 1;
                            ("\t".repeat(13), e.to_string().replace(['\t', '\n'], " "))
                        }
                    };
                    writeln!(
                        out,
                        "{name}\t{hours}\t{:.1}\t{run}\t{wall:.0}\t{columns}\t{error}\t{what}",
                        age as f64 / HOUR as f64,
                    )?;
                    out.flush()?;
                    if !error.is_empty() {
                        println!("{name}, {hours} h: {error} ({what})");
                        failed += 1;
                        break;
                    }
                }
                // A daemon that can't answer two of these needs no more of them.
                if failed == 2 {
                    too_slow = true;
                    break;
                }
            }
        }
    }

    println!("\nserver milliseconds, median / slowest; `whole` includes the network");
    println!(
        "{:<36} {:>7} {:>16} {:>16} {:>16} {:>16} {:>6}",
        "query", "range", "first", "moved", "same", "first, whole", "failed"
    );
    for (s, (_, name)) in SHAPES.iter().enumerate() {
        for (w, hours) in args.windows.iter().enumerate() {
            let mut column = |run: usize, whole: bool| {
                let Some(cell) = cells.get_mut(&(s, w, run)) else {
                    return "-".to_string();
                };
                let list = if whole { &mut cell.0 } else { &mut cell.1 };
                if list.is_empty() {
                    return "-".to_string();
                }
                list.sort_by(f64::total_cmp);
                format!("{:.0} / {:.0}", percentile(list, 50), percentile(list, 100))
            };
            let columns = [
                column(0, false),
                column(1, false),
                column(2, false),
                column(0, true),
            ];
            let failed: usize = (0..3)
                .filter_map(|r| cells.get(&(s, w, r)))
                .map(|c| c.2)
                .sum();
            if columns.iter().all(|c| c == "-") && failed == 0 {
                continue;
            }
            let [first, moved, same, whole] = columns;
            println!(
                "{name:<36} {:>7} {first:>16} {moved:>16} {same:>16} {whole:>16} {failed:>6}",
                format!("{hours} h")
            );
        }
    }
    Ok(())
}
