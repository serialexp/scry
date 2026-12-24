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
//!
//! Random draws depend on the data, so two surveys ask different questions. To
//! compare two versions, repeat the first survey's queries with
//! `--replay before.tsv --replay-shift <hours since then>`.

use std::collections::{BTreeMap, BTreeSet};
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
    /// Instead of drawing queries, repeat those of this survey's output file.
    #[arg(long)]
    replay: Option<std::path::PathBuf>,
    /// How many hours ago the replayed survey ran, so that its ranges in the
    /// past cover the same data.
    #[arg(long, default_value_t = 0.0, requires = "replay")]
    replay_shift: f64,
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

    /// Random dimensions for a query of this shape.
    async fn draw(&mut self, shape: Shape, end: u64) -> Result<Dimensions> {
        let mut drawn = Dimensions::default();
        match shape {
            Shape::MetricChart
            | Shape::MetricChartOneLabel
            | Shape::MetricChartOneSeries
            | Shape::MetricChartPerSeries
            | Shape::MetricSeriesNames
            | Shape::MetricRaw
            | Shape::MetricLabelOnly => {
                let (name, labels) = self.series(end).await?;
                if shape != Shape::MetricLabelOnly {
                    drawn.matchers.push(("__name__".to_string(), name));
                }
                match shape {
                    Shape::MetricChartOneSeries => drawn.matchers.extend(labels),
                    Shape::MetricChartOneLabel | Shape::MetricLabelOnly => {
                        drawn.matchers.extend(self.rng.pick(&labels).cloned());
                    }
                    _ => {}
                }
            }
            Shape::LogRaw
            | Shape::LogVolume
            | Shape::LogVolumeAll
            | Shape::LogGrep
            | Shape::LogLabelCounts => {
                let (labels, body) = self.log_line(end).await?;
                let label = self.rng.pick(&labels).cloned();
                match shape {
                    Shape::LogRaw | Shape::LogVolume => drawn.matchers.extend(label),
                    Shape::LogGrep => {
                        let words: Vec<&str> = body
                            .split(|c: char| !c.is_ascii_alphanumeric())
                            .filter(|w| w.len() >= 5)
                            .collect();
                        let word = self.rng.pick(&words).context("a body without words")?;
                        drawn.word = Some((*word).to_string());
                    }
                    Shape::LogLabelCounts => {
                        drawn.label = Some(label.context("a log line without labels")?.0);
                    }
                    _ => {}
                }
            }
            Shape::TraceFrames | Shape::TraceSpanStats => {
                let service = self.rng.pick(&self.services).context("no services")?;
                drawn
                    .matchers
                    .push(("service.name".to_string(), service.clone()));
            }
            Shape::TraceFramesAll => {}
            Shape::TraceById => drawn.trace_id = Some(self.trace_id(end).await?),
        }
        Ok(drawn)
    }

    /// Runs a query three times and writes a line for each run. False if it
    /// failed, which also skips the runs after that.
    async fn measure(
        &self,
        case: &Case,
        mut request: QueryRequest,
        out: &mut impl Write,
        cells: &mut BTreeMap<(usize, u64, usize), Cell>,
    ) -> Result<bool> {
        let name = SHAPES[case.shape].1;
        let hours = case.hours;
        let what = &case.what;
        for (r, run) in ["first", "moved", "same"].into_iter().enumerate() {
            if run == "moved" {
                for bound in [&mut request.query.ts_min, &mut request.query.ts_max] {
                    *bound = bound.map(|t| t - SECOND / 1_000);
                }
            }
            let started = Instant::now();
            let result = self
                .client
                .query_streaming(request.clone(), |_| Ok(()))
                .await;
            let wall = started.elapsed().as_secs_f64() * 1e3;
            let cell = cells.entry((case.shape, nanos(hours), r)).or_default();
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
                case.age as f64 / HOUR as f64,
            )?;
            out.flush()?;
            if !error.is_empty() {
                println!("{name}, {hours} h: {error} ({what})");
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Server and wall times of the runs that answered, and the number that didn't.
type Cell = (Vec<f64>, Vec<f64>, usize);

/// A query to measure: its shape, range and dimensions.
struct Case {
    /// Index into [`SHAPES`].
    shape: usize,
    hours: f64,
    /// Nanoseconds between the end of the range and now.
    age: u64,
    /// The dimensions, as [`Dimensions::to_string`] writes them.
    what: String,
}

/// What a query asks for, next to its shape and range.
#[derive(Clone, Debug, Default, PartialEq)]
struct Dimensions {
    matchers: Labels,
    /// A word that log bodies must contain.
    word: Option<String>,
    /// The label that log lines are counted by.
    label: Option<String>,
    trace_id: Option<[u8; 16]>,
}

impl std::fmt::Display for Dimensions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut parts: Vec<String> = Vec::new();
        parts.extend(self.matchers.iter().map(|(k, v)| format!("{k}={v}")));
        parts.extend(self.word.iter().map(|w| format!("contains {w}")));
        parts.extend(self.label.iter().map(|l| format!("by {l}")));
        parts.extend(self.trace_id.iter().map(|id| {
            let hex: String = id.iter().map(|b| format!("{b:02x}")).collect();
            format!("trace {hex}")
        }));
        f.write_str(&parts.join(", "))
    }
}

impl Dimensions {
    /// Reads what `Display` wrote. A label value may itself contain `, `.
    fn parse(text: &str) -> Result<Self> {
        let mut read = Self::default();
        for part in text.split(", ").filter(|p| !p.is_empty()) {
            // Files from before 0.28 have the SQL here.
            let old_label = part
                .strip_prefix("SELECT labels['")
                .and_then(|p| p.split_once("']"));
            if let Some((label, _)) = old_label {
                read.label = Some(label.to_string());
                break;
            } else if let Some(word) = part.strip_prefix("contains ") {
                read.word = Some(word.to_string());
            } else if let Some(label) = part.strip_prefix("by ") {
                read.label = Some(label.to_string());
            } else if let Some(hex) = part.strip_prefix("trace ") {
                read.trace_id = Some(u128::from_str_radix(hex, 16)?.to_be_bytes());
            } else if let Some((name, value)) = part.split_once('=') {
                read.matchers.push((name.to_string(), value.to_string()));
            } else {
                let (_, value) = read.matchers.last_mut().context("not a dimension")?;
                value.push_str(", ");
                value.push_str(part);
            }
        }
        Ok(read)
    }

    /// The request the web UI sends for this shape and range.
    fn request(self, shape: Shape, end: u64, window: u64) -> QueryRequest {
        let bucket = bucket(window);
        let mut limit = None;
        let (signal, sql) = match shape {
            Shape::MetricRaw => {
                limit = Some(1_000);
                (Signal::Metrics, None)
            }
            Shape::MetricSeriesNames => (
                Signal::Metrics,
                Some("SELECT series_fingerprint AS fp, labels FROM metrics LIMIT 20000".into()),
            ),
            Shape::MetricChartPerSeries => (
                Signal::Metrics,
                Some(format!(
                    "SELECT {bucket}, series_fingerprint AS fp, avg(value) AS v FROM metrics \
                     WHERE point IS NULL GROUP BY fp, bucket_ns ORDER BY bucket_ns"
                )),
            ),
            Shape::MetricChart
            | Shape::MetricChartOneLabel
            | Shape::MetricChartOneSeries
            | Shape::MetricLabelOnly => (
                Signal::Metrics,
                Some(format!(
                    "SELECT {bucket}, avg(value) AS v FROM metrics \
                     WHERE point IS NULL GROUP BY bucket_ns ORDER BY bucket_ns"
                )),
            ),
            Shape::LogRaw | Shape::LogGrep => {
                limit = Some(1_000);
                (Signal::Logs, None)
            }
            Shape::LogLabelCounts => (
                Signal::Logs,
                Some(format!(
                    "SELECT labels['{}'] AS v, count(*) AS c \
                     FROM logs GROUP BY v ORDER BY c DESC",
                    self.label.unwrap_or_default().replace('\'', "''")
                )),
            ),
            Shape::LogVolume | Shape::LogVolumeAll => (
                Signal::Logs,
                Some(format!(
                    "SELECT {bucket}, severity, count(*) AS n FROM logs \
                     GROUP BY bucket_ns, severity ORDER BY bucket_ns"
                )),
            ),
            Shape::TraceSpanStats => (
                Signal::Traces,
                Some(
                    "SELECT name, count(*) AS n, avg(end_unix_nano - start_unix_nano) AS dur, \
                     max(end_unix_nano - start_unix_nano) AS worst \
                     FROM traces GROUP BY name ORDER BY n DESC LIMIT 100"
                        .into(),
                ),
            ),
            Shape::TraceFrames | Shape::TraceFramesAll => (
                Signal::Traces,
                Some(
                    "SELECT trace_id, MIN(start_unix_nano) AS t0, MAX(end_unix_nano) AS t1, \
                     MAX(end_unix_nano) - MIN(start_unix_nano) AS dur_ns, COUNT(*) AS spans \
                     FROM traces GROUP BY trace_id ORDER BY dur_ns DESC LIMIT 5000"
                        .into(),
                ),
            ),
            Shape::TraceById => (Signal::Traces, None),
        };
        QueryRequest {
            signal: signal as u8,
            query: Query {
                ts_min: Some(end - window),
                ts_max: Some(end),
                matchers: self.matchers,
                body_contains: self.word,
                trace_id: self.trace_id,
                with_labels: shape == Shape::MetricSeriesNames,
                ..Query::default()
            },
            sql,
            limit,
            request_id: Some("query-survey".to_string()),
            live: false,
        }
    }
}

/// The queries of an earlier survey, `shift` nanoseconds later. Ranges that
/// ended at the time of asking still do, the others stay where they were.
fn replayed(tsv: &str, shift: u64) -> Result<Vec<Case>> {
    let mut cases = Vec::new();
    for line in tsv.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [name, hours, age, "first", .., what] = fields[..] else {
            continue;
        };
        let shape = SHAPES
            .iter()
            .position(|(_, n)| *n == name)
            .with_context(|| format!("unknown query shape {name:?}"))?;
        let age = nanos(age.parse()?);
        cases.push(Case {
            shape,
            hours: hours.parse()?,
            age: if age == 0 { 0 } else { age + shift },
            what: what.to_string(),
        });
    }
    Ok(cases)
}

fn nanos(hours: f64) -> u64 {
    (hours * HOUR as f64) as u64
}

fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64)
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
    // (shape, range, run) → times.
    let mut cells: BTreeMap<(usize, u64, usize), Cell> = BTreeMap::new();

    if let Some(file) = &args.replay {
        let cases = replayed(&std::fs::read_to_string(file)?, nanos(args.replay_shift))?;
        for mut case in cases {
            let (shape, name) = SHAPES[case.shape];
            if !name.contains(&args.only) {
                continue;
            }
            let end = now()? - case.age;
            let mut dimensions = Dimensions::parse(&case.what)?;
            if shape == Shape::TraceById && dimensions.trace_id.is_none() {
                // Files from before 0.28 don't say which trace it was.
                dimensions = survey.draw(shape, end).await?;
                case.what = dimensions.to_string();
            }
            let request = dimensions.request(shape, end, nanos(case.hours));
            survey.measure(&case, request, &mut out, &mut cells).await?;
        }
        summarize(&mut cells);
        return Ok(());
    }

    for (s, (shape, name)) in SHAPES.iter().enumerate() {
        if !name.contains(&args.only) {
            continue;
        }
        let mut too_slow = false;
        for hours in &args.windows {
            if too_slow {
                println!(
                    "{name}: longer ranges skipped, every {hours} h query would be slower still"
                );
                break;
            }
            let window = nanos(*hours);
            let mut failed = 0;
            for draw in 0..args.draws {
                let age = if draw % 2 == 0 {
                    0
                } else {
                    survey.rng.below(nanos(args.history).saturating_sub(window))
                };
                let end = now()? - age;
                let dimensions = match survey.draw(*shape, end).await {
                    Ok(drawn) => drawn,
                    Err(e) => {
                        println!("{name}, {hours} h: nothing to query: {e:#}");
                        continue;
                    }
                };
                let case = Case {
                    shape: s,
                    hours: *hours,
                    age,
                    what: dimensions.to_string(),
                };
                let request = dimensions.request(*shape, end, window);
                if !survey.measure(&case, request, &mut out, &mut cells).await? {
                    failed += 1;
                }
                // A daemon that can't answer two of these needs no more of them.
                if failed == 2 {
                    too_slow = true;
                    break;
                }
            }
        }
    }
    summarize(&mut cells);
    Ok(())
}

fn summarize(cells: &mut BTreeMap<(usize, u64, usize), Cell>) {
    println!("\nserver milliseconds, median / slowest; `whole` includes the network");
    println!(
        "{:<36} {:>7} {:>16} {:>16} {:>16} {:>16} {:>6}",
        "query", "range", "first", "moved", "same", "first, whole", "failed"
    );
    let ranges: BTreeSet<(usize, u64)> = cells.keys().map(|(s, w, _)| (*s, *w)).collect();
    for (s, w) in ranges {
        let name = SHAPES[s].1;
        let hours = w as f64 / HOUR as f64;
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
