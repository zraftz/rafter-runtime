//! One bounded obsolete generation per live WAL coordinator.

use super::{format::checkpoint_path, Authority};
use crate::{durable_fs::sync_parent_directory, file_store_ownership::SharedFileStoreOwnership};
use std::{
    fs::{self, File},
    io,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// Live physical cleanup status for a WAL configured with background retirement.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WalRetirementStatus {
    /// Logical bytes reserved for the one pending or active cleanup.
    pub pending_bytes: u64,
    /// Time since the current retirement was handed to the worker.
    pub oldest_pending: Duration,
    /// Generations whose deletion and directory sync both succeeded.
    pub completed: u64,
    /// Failed attempts, including attempts later retried successfully.
    pub failures: u64,
}

#[derive(Debug)]
struct Job {
    segment: Option<File>,
    segment_path: PathBuf,
    checkpoint: Option<PathBuf>,
}

impl Job {
    fn cleanup(&mut self) -> io::Result<()> {
        drop(self.segment.take());
        if let Some(path) = &self.checkpoint {
            remove(path)?;
        }
        remove(&self.segment_path)?;
        // Retry this fence even if a previous attempt completed the unlink.
        sync_parent_directory(&self.segment_path)
    }
}

fn remove(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

#[derive(Debug, Default)]
struct Queue {
    stop: bool,
    job: Option<Job>,
    pending: Option<(u64, Instant)>,
    completed: u64,
    failures: u64,
}

#[derive(Debug)]
pub(in crate::durable_batch) struct FileRetirement {
    budget: NonZeroU64,
    queue: Arc<(Mutex<Queue>, Condvar)>,
    worker: Option<JoinHandle<()>>,
}

impl FileRetirement {
    pub fn start(budget: NonZeroU64, ownership: SharedFileStoreOwnership) -> io::Result<Self> {
        let queue = Arc::new((Mutex::new(Queue::default()), Condvar::new()));
        let worker_queue = queue.clone();
        let worker = thread::Builder::new()
            .name("rafter-wal-file-retirement".to_owned())
            .spawn(move || {
                // Reopen cannot acquire the directory until this worker is gone.
                let _ownership = ownership;
                work(&worker_queue);
            })?;
        Ok(Self {
            budget,
            queue,
            worker: Some(worker),
        })
    }

    pub fn limit(&self) -> u64 {
        self.budget.get()
    }

    pub fn busy(&self) -> bool {
        self.queue.0.lock().unwrap().pending.is_some()
    }

    pub fn retire(&self, segment: File, segment_path: PathBuf, authority: Authority, bytes: u64) {
        let checkpoint = match authority {
            Authority::Legacy => None,
            Authority::Generation(generation) => segment_path
                .parent()
                .map(|directory| checkpoint_path(directory, generation)),
        };
        let (lock, wake) = &*self.queue;
        let mut queue = lock.lock().unwrap();
        assert!(queue.pending.is_none() && bytes <= self.limit());
        queue.pending = Some((bytes, Instant::now()));
        queue.job = Some(Job {
            segment: Some(segment),
            segment_path,
            checkpoint,
        });
        wake.notify_one();
    }

    pub fn status(&self) -> WalRetirementStatus {
        let queue = self.queue.0.lock().unwrap();
        let (pending_bytes, oldest_pending) =
            queue.pending.map_or((0, Duration::ZERO), |(bytes, since)| {
                (bytes, since.elapsed())
            });
        WalRetirementStatus {
            pending_bytes,
            oldest_pending,
            completed: queue.completed,
            failures: queue.failures,
        }
    }
}

fn work(shared: &(Mutex<Queue>, Condvar)) {
    let (lock, wake) = shared;
    let mut queue = lock.lock().unwrap();
    while !queue.stop {
        let Some(mut job) = queue.job.take() else {
            queue = wake.wait(queue).unwrap();
            continue;
        };
        drop(queue);
        let result = job.cleanup();
        queue = lock.lock().unwrap();
        if result.is_ok() {
            queue.pending = None;
            queue.completed = queue.completed.saturating_add(1);
        } else {
            queue.failures = queue.failures.saturating_add(1);
            queue.job = Some(job);
            queue = wake
                .wait_timeout_while(queue, RETRY_INTERVAL, |queue| !queue.stop)
                .unwrap()
                .0;
        }
    }
}

impl Drop for FileRetirement {
    fn drop(&mut self) {
        {
            let (lock, wake) = &*self.queue;
            lock.lock().unwrap().stop = true;
            wake.notify_one();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
