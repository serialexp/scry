//! CRI container-log format: parsing, partial-line reassembly, and a
//! polling tailer.
//!
//! kubelet writes one file per container under
//! `/var/log/pods/<ns>_<pod>_<uid>/<container>/<restart>.log`, with each
//! line shaped as:
//!
//! ```text
//! 2024-10-01T12:00:00.123456789Z stdout F a complete log line
//! 2024-10-01T12:00:00.123456789Z stderr P a line split by kubelet at 16KiB…
//! ```
//!
//! The 4th field tag is `F` (full) or `P` (partial). A run of `P` lines for
//! the same stream is concatenated with the terminating `F` line into one
//! logical entry.

use std::io::SeekFrom;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::{mpsc, watch};
use tracing::debug;

/// Largest slice of a log file we read in a single poll wake. Bounds the
/// per-iteration allocation; if more is pending we loop again immediately.
const READ_CHUNK: usize = 16 * 1024;
pub(crate) const MAX_LOG_BYTES: usize = 64 * 1024;

/// Which CRI output stream a line came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stream {
    Stdout,
    Stderr,
}

impl Stream {
    pub fn name(self) -> &'static str {
        match self {
            Stream::Stdout => "stdout",
            Stream::Stderr => "stderr",
        }
    }

    /// Map to the syslog-ish severity scale the rest of scry uses
    /// (5 debug, 9 info, 13 warn, 17 error). We have no real level from CRI,
    /// so stdout→info and stderr→error is the conventional approximation.
    pub fn severity(self) -> u8 {
        match self {
            Stream::Stdout => 9,
            Stream::Stderr => 17,
        }
    }

    fn parse(s: &str) -> Option<Stream> {
        match s {
            "stdout" => Some(Stream::Stdout),
            "stderr" => Some(Stream::Stderr),
            _ => None,
        }
    }
}

/// A container's identity derived from its log directory path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodPath {
    pub namespace: String,
    pub pod: String,
    pub uid: String,
    pub container: String,
}

impl PodPath {
    /// Parse `<logs_root>/<ns>_<pod>_<uid>/<container>/<restart>.log`.
    /// Kubernetes object names are DNS-1123 (no `_`), so the pod directory
    /// splits cleanly into exactly three `_`-separated fields.
    pub fn from_log_file(path: &Path) -> Option<PodPath> {
        let container = path.parent()?.file_name()?.to_str()?.to_string();
        let pod_dir = path.parent()?.parent()?.file_name()?.to_str()?;
        let mut parts = pod_dir.splitn(3, '_');
        let namespace = parts.next()?.to_string();
        let pod = parts.next()?.to_string();
        let uid = parts.next()?.to_string();
        if namespace.is_empty() || pod.is_empty() || uid.is_empty() || container.is_empty() {
            return None;
        }
        Some(PodPath {
            namespace,
            pod,
            uid,
            container,
        })
    }
}

/// One reassembled log line ready to ship.
#[derive(Debug, Clone)]
pub struct RawLog {
    pub pod: Arc<PodPath>,
    pub stream: Stream,
    pub ts_unix_nano: u64,
    pub body: String,
}

/// Parse a single CRI line's ASCII header on raw bytes into
/// `(ts_unix_nano, stream, is_full, raw_message_bytes)`.
///
/// Parsing the header on raw bytes allows multi-byte UTF-8 codepoints that
/// kubelet split across 16 KiB `P`/`F` fragments to be reassembled before
/// UTF-8 decoding.
fn parse_line_bytes(line: &[u8]) -> Option<(u64, Stream, bool, &[u8])> {
    let mut parts = line.splitn(4, |&b| b == b' ');
    let ts_str = std::str::from_utf8(parts.next()?).ok()?;
    let stream_str = std::str::from_utf8(parts.next()?).ok()?;
    let stream = Stream::parse(stream_str)?;
    let tag = parts.next()?;
    let msg = parts.next().unwrap_or(&[]);
    let is_full = match tag {
        b"F" => true,
        b"P" => false,
        _ => return None,
    };
    let ts = chrono::DateTime::parse_from_rfc3339(ts_str).ok()?;
    let nanos = ts.timestamp_nanos_opt()? as u64;
    Some((nanos, stream, is_full, msg))
}

#[cfg(test)]
fn parse_line(line: &str) -> Option<(u64, Stream, bool, &str)> {
    let (ts, stream, is_full, msg) = parse_line_bytes(line.as_bytes())?;
    let msg = std::str::from_utf8(msg).ok()?;
    Some((ts, stream, is_full, msg))
}

/// Per-stream accumulator for partial (`P`) lines. Stored as raw bytes so
/// multi-byte UTF-8 sequences split across CRI `P`/`F` fragments reassemble
/// intact before UTF-8 conversion.
#[derive(Default)]
struct PartialLog {
    body: Vec<u8>,
    discarded: bool,
}

#[derive(Default)]
struct PartialBufs {
    stdout: PartialLog,
    stderr: PartialLog,
}

impl PartialBufs {
    fn clear(&mut self) {
        for partial in [&mut self.stdout, &mut self.stderr] {
            partial.body.clear();
            partial.discarded = false;
        }
    }

    fn buf(&mut self, s: Stream) -> &mut PartialLog {
        match s {
            Stream::Stdout => &mut self.stdout,
            Stream::Stderr => &mut self.stderr,
        }
    }
}

#[derive(Default)]
struct LineBuffer {
    bytes: Vec<u8>,
    discarded: bool,
}

/// Spawn a polling tailer for one container log file. Emits [`RawLog`] into
/// `tx` until `shutdown` flips true or the channel closes. `from_start`
/// controls whether we replay the existing file (tests) or begin at EOF
/// (production — we don't want history on every (re)start).
pub fn spawn_tailer(
    pod: Arc<PodPath>,
    path: PathBuf,
    from_start: bool,
    poll: Duration,
    tx: mpsc::Sender<RawLog>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut offset: u64 = 0;
        let mut file_id: Option<FileId> = None;
        if !from_start {
            if let Ok((len, id)) = current_state(&path).await {
                offset = len;
                file_id = id;
            }
        }
        let mut chunk = vec![0; READ_CHUNK];
        let mut leftover = LineBuffer::default();
        let mut partial = PartialBufs::default();

        loop {
            // Drain everything currently available, in bounded chunks.
            loop {
                match read_new(&path, &mut offset, &mut file_id, &mut chunk).await {
                    Ok(Some((n, reset))) => {
                        if reset {
                            leftover.bytes.clear();
                            leftover.discarded = false;
                            partial.clear();
                        }
                        if !process_chunk(&pod, &chunk[..n], &mut leftover, &mut partial, &tx).await
                        {
                            return;
                        }
                        if n < READ_CHUNK {
                            break;
                        }
                    }
                    Ok(None) => break, // truncated/rotated handled inside; nothing to emit
                    Err(e) => {
                        debug!(path = %path.display(), error = %e, "tailer read error");
                        break;
                    }
                }
            }

            tokio::select! {
                _ = tokio::time::sleep(poll) => {}
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
            if tx.is_closed() {
                break;
            }
        }
        debug!(path = %path.display(), "tailer stopped");
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

fn file_id_from_meta(_meta: &std::fs::Metadata) -> Option<FileId> {
    #[cfg(unix)]
    {
        Some(FileId {
            dev: _meta.dev(),
            ino: _meta.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        None
    }
}

async fn current_state(path: &Path) -> Result<(u64, Option<FileId>)> {
    let meta = tokio::fs::metadata(path).await?;
    Ok((meta.len(), file_id_from_meta(&meta)))
}

/// Read newly appended bytes into reusable scratch and report truncation or
/// rename-and-replace rotation (`(dev, ino)` change) so the caller resets
/// partial lines from the previous file contents.
async fn read_new(
    path: &Path,
    offset: &mut u64,
    file_id: &mut Option<FileId>,
    chunk: &mut [u8],
) -> Result<Option<(usize, bool)>> {
    let mut f = match File::open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).context("open log file"),
    };
    let meta = f.metadata().await?;
    let len = meta.len();
    let current_id = file_id_from_meta(&meta);
    let rotated = match (*file_id, current_id) {
        (Some(prev), Some(curr)) => prev != curr,
        _ => false,
    };
    *file_id = current_id;
    let reset = rotated || len < *offset;
    if reset {
        *offset = 0;
    }
    if len == *offset {
        return Ok(reset.then_some((0, true)));
    }
    let to_read = (len - *offset).min(chunk.len() as u64) as usize;
    f.seek(SeekFrom::Start(*offset)).await?;
    let n = f.read(&mut chunk[..to_read]).await?;
    *offset += n as u64;
    Ok(Some((n, reset)))
}

/// Keep at most one physical partial line and one logical partial per stream.
/// After an overflow, discard through the corresponding line terminator.
async fn process_chunk(
    pod: &Arc<PodPath>,
    bytes: &[u8],
    leftover: &mut LineBuffer,
    partial: &mut PartialBufs,
    tx: &mpsc::Sender<RawLog>,
) -> bool {
    for fragment in bytes.split_inclusive(|&b| b == b'\n') {
        let complete = fragment.strip_suffix(b"\n");
        let raw = complete.unwrap_or(fragment);
        if leftover.discarded || leftover.bytes.len() + raw.len() > MAX_LOG_BYTES {
            if !leftover.discarded {
                debug!("discarding oversized physical CRI line");
                leftover.bytes.clear();
                partial.clear();
            }
            leftover.discarded = complete.is_none();
            continue;
        }
        if complete.is_none() || !leftover.bytes.is_empty() {
            let needed = leftover.bytes.len() + raw.len();
            if needed > leftover.bytes.capacity() {
                let capacity = next_line_capacity(leftover.bytes.capacity(), needed);
                leftover
                    .bytes
                    .reserve_exact(capacity - leftover.bytes.len());
            }
            leftover.bytes.extend_from_slice(raw);
            if complete.is_none() {
                continue;
            }
        }
        let line = if leftover.bytes.is_empty() {
            raw
        } else {
            &leftover.bytes
        };
        let record = parse_record(pod, line, partial);
        leftover.bytes.clear();
        if let Some(record) = record {
            if tx.send(record).await.is_err() {
                return false;
            }
        }
    }
    true
}

fn parse_record(pod: &Arc<PodPath>, raw: &[u8], partial: &mut PartialBufs) -> Option<RawLog> {
    let (ts, stream, is_full, msg) = parse_line_bytes(raw)?;
    let buf = partial.buf(stream);
    if buf.discarded || buf.body.len() + msg.len() > MAX_LOG_BYTES {
        buf.body.clear();
        buf.discarded = !is_full;
        return None;
    }
    let body = if !buf.body.is_empty() || !is_full {
        let needed = buf.body.len() + msg.len();
        if needed > buf.body.capacity() {
            let capacity = next_line_capacity(buf.body.capacity(), needed);
            buf.body.reserve_exact(capacity - buf.body.len());
        }
        buf.body.extend_from_slice(msg);
        if !is_full {
            return None;
        }
        let bytes = std::mem::take(&mut buf.body);
        String::from_utf8(bytes)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
    } else {
        String::from_utf8_lossy(msg).into_owned()
    };
    Some(RawLog {
        pod: Arc::clone(pod),
        stream,
        ts_unix_nano: ts,
        body,
    })
}

fn next_line_capacity(current: usize, needed: usize) -> usize {
    (current * 2).max(needed).min(MAX_LOG_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_full_line() {
        let (ts, stream, full, msg) =
            parse_line("2024-10-01T12:00:00.000000001Z stdout F hello world").unwrap();
        assert_eq!(stream, Stream::Stdout);
        assert!(full);
        assert_eq!(msg, "hello world");
        assert_eq!(ts % 1_000_000_000, 1); // 1 ns past the second
    }

    #[test]
    fn rejects_garbage() {
        assert!(parse_line("not a cri line").is_none());
        assert!(parse_line("2024-10-01T12:00:00Z stdout X msg").is_none());
    }

    #[test]
    fn pod_path_from_file() {
        let p = Path::new("/var/log/pods/team-a_api-7d9_abc-123/server/0.log");
        let pp = PodPath::from_log_file(p).unwrap();
        assert_eq!(pp.namespace, "team-a");
        assert_eq!(pp.pod, "api-7d9");
        assert_eq!(pp.uid, "abc-123");
        assert_eq!(pp.container, "server");
    }

    #[tokio::test]
    async fn reassembles_partial_lines() {
        let pod = Arc::new(PodPath {
            namespace: "ns".into(),
            pod: "pod".into(),
            uid: "uid".into(),
            container: "c".into(),
        });
        let (tx, mut rx) = mpsc::channel(8);
        let mut partial = PartialBufs::default();
        let chunk = b"2024-10-01T12:00:00.000000000Z stdout P part1 \n2024-10-01T12:00:00.000000000Z stdout F part2\n";
        process_chunk(&pod, chunk, &mut LineBuffer::default(), &mut partial, &tx).await;
        let rec = rx.try_recv().unwrap();
        assert_eq!(rec.body, "part1 part2");
        assert_eq!(rec.stream, Stream::Stdout);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn stalled_shipper_bounds_queue_and_both_kinds_of_partial_lines() {
        let pod = Arc::new(PodPath {
            namespace: "ns".into(),
            pod: "pod".into(),
            uid: "uid".into(),
            container: "c".into(),
        });
        let (tx, mut rx) = mpsc::channel(crate::LOG_QUEUE_CAPACITY);
        let mut partial = PartialBufs::default();
        let mut line = LineBuffer::default();
        let chunk = vec![b'x'; READ_CHUNK];
        for _ in 0..100 {
            assert!(process_chunk(&pod, &chunk, &mut line, &mut partial, &tx).await);
            assert!(line.bytes.capacity() <= MAX_LOG_BYTES);
        }
        assert!(line.discarded);
        assert!(process_chunk(&pod, b"\n", &mut line, &mut partial, &tx).await);
        let payload = "x".repeat(16 * 1024);
        let fragment = format!("2024-10-01T12:00:00Z stdout P {payload}\n");
        for _ in 0..100 {
            assert!(process_chunk(&pod, fragment.as_bytes(), &mut line, &mut partial, &tx).await);
            assert!(partial.stdout.body.capacity() <= MAX_LOG_BYTES);
        }
        assert!(partial.stdout.discarded);
        let full = format!("2024-10-01T12:00:00Z stdout F {payload}\n");
        assert!(process_chunk(&pod, full.as_bytes(), &mut line, &mut partial, &tx).await);
        assert!(
            rx.is_empty(),
            "discard the rest of the oversized logical entry"
        );

        // No receiver progress, as when the batcher is retrying a dead peer.
        let sender = tokio::spawn(async move {
            for _ in 0..=crate::LOG_QUEUE_CAPACITY {
                if !process_chunk(&pod, full.as_bytes(), &mut line, &mut partial, &tx).await {
                    return;
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while rx.len() < crate::LOG_QUEUE_CAPACITY {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(rx.len(), crate::LOG_QUEUE_CAPACITY);
        assert!(!sender.is_finished(), "tailer must pause with a full queue");
        assert_eq!(rx.recv().await.unwrap().body.len(), payload.len());
        sender.await.unwrap();
        assert_eq!(rx.len(), crate::LOG_QUEUE_CAPACITY);
    }

    #[tokio::test]
    async fn reassembles_multibyte_utf8_split_across_partial_fragments() {
        let pod = Arc::new(PodPath {
            namespace: "ns".into(),
            pod: "pod".into(),
            uid: "uid".into(),
            container: "c".into(),
        });
        let (tx, mut rx) = mpsc::channel(8);
        let mut partial = PartialBufs::default();
        // Split 4-byte UTF-8 emoji '🦀' ([0xF0, 0x9F, 0xA6, 0x80]) across P and F.
        let mut chunk = Vec::new();
        chunk.extend_from_slice(b"2024-10-01T12:00:00.000000000Z stdout P hi ");
        chunk.extend_from_slice(&[0xF0, 0x9F]);
        chunk.push(b'\n');
        chunk.extend_from_slice(b"2024-10-01T12:00:00.000000000Z stdout F ");
        chunk.extend_from_slice(&[0xA6, 0x80]);
        chunk.extend_from_slice(b"!\n");

        process_chunk(&pod, &chunk, &mut LineBuffer::default(), &mut partial, &tx).await;
        let rec = rx.try_recv().unwrap();
        assert_eq!(rec.body, "hi 🦀!");
        assert!(rx.try_recv().is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn read_new_detects_inode_rotation_even_when_new_file_is_larger() {
        let dir =
            std::env::temp_dir().join(format!("scry-agent-cri-rotation-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("0.log");
        let rotated = dir.join("0.log.1");
        std::fs::write(&path, b"old-1\n").unwrap();

        let mut offset = 0u64;
        let mut file_id = None;
        let mut buf = vec![0u8; 64];

        let (n, reset) = read_new(&path, &mut offset, &mut file_id, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert!(!reset);
        assert_eq!(&buf[..n], b"old-1\n");
        assert_eq!(offset, 6);

        // Rename old file aside and write a brand-new larger file at the same path.
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, b"new-longer-line\n").unwrap();

        let (n, reset) = read_new(&path, &mut offset, &mut file_id, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert!(
            reset,
            "inode change must trigger reset even when len >= offset"
        );
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(&buf[..n], b"new-longer-line\n");
        assert_eq!(offset, 16);
    }
}
