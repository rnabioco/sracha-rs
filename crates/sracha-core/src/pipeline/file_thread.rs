//! Uncompressed output on a thread per file, so the files of a split run are
//! written concurrently instead of taking turns on one writer thread (#265).

use std::io::{self, Write};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::JoinHandle;

/// Chunks each file may have waiting. A chunk is one blob's (or cSRA decode
/// chunk's) output for one file, so this bounds the memory added per file.
const QUEUED_CHUNKS: usize = 1;

/// Writes owned chunks to `W` on a dedicated thread, in the order sent.
///
/// Dropping it waits for the thread, so nothing is still writing when the
/// caller goes on to delete a partial file.
pub(crate) struct FileThread {
    tx: Option<SyncSender<Vec<u8>>>,
    handle: Option<JoinHandle<io::Result<()>>>,
}

impl FileThread {
    pub(crate) fn spawn<W: Write + Send + 'static>(mut out: W) -> io::Result<Self> {
        let (tx, rx) = sync_channel::<Vec<u8>>(QUEUED_CHUNKS);
        let handle = std::thread::Builder::new()
            .name("fastq-write".into())
            .spawn(move || {
                for chunk in rx {
                    out.write_all(&chunk)?;
                }
                out.flush()
            })?;
        Ok(Self {
            tx: Some(tx),
            handle: Some(handle),
        })
    }

    /// Queue a chunk, blocking while the file is behind. Returns the thread's
    /// I/O error once it has stopped on one.
    pub(crate) fn write_owned(&mut self, chunk: Vec<u8>) -> io::Result<()> {
        if let Some(tx) = &self.tx
            && tx.send(chunk).is_ok()
        {
            return Ok(());
        }
        self.join()?;
        Err(io::Error::other("output writer thread already stopped"))
    }

    /// Write out everything queued, flush, and report any I/O error.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        self.join()
    }

    fn join(&mut self) -> io::Result<()> {
        // Closing the channel ends the thread's loop.
        self.tx = None;
        match self.handle.take() {
            Some(handle) => handle
                .join()
                .map_err(|_| io::Error::other("output writer thread panicked"))?,
            None => Ok(()),
        }
    }
}

impl Drop for FileThread {
    fn drop(&mut self) {
        // `finish` reports errors; a writer dropped unfinished is being
        // discarded along with its file.
        let _ = self.join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_thread_writes_chunks_in_order() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let mut writer = FileThread::spawn(tmp.reopen().unwrap()).unwrap();
        let mut expected = Vec::new();
        for i in 0..200usize {
            let chunk = vec![i as u8; i * 37 % 4096];
            expected.extend_from_slice(&chunk);
            writer.write_owned(chunk).unwrap();
        }
        writer.finish().unwrap();
        assert_eq!(std::fs::read(tmp.path()).unwrap(), expected);
    }

    /// A writer that always fails, like a full disk.
    struct Full;

    impl Write for Full {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::StorageFull.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn file_thread_reports_write_error() {
        let mut writer = FileThread::spawn(Full).unwrap();
        // The send that notices the dead thread carries its error; how many
        // sends get queued first depends on scheduling.
        let err = loop {
            if let Err(e) = writer.write_owned(vec![0; 16]) {
                break e;
            }
        };
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);

        let mut writer = FileThread::spawn(Full).unwrap();
        writer.write_owned(vec![0; 16]).unwrap();
        assert_eq!(
            writer.finish().unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
    }
}
