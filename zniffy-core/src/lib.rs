use async_trait::async_trait;
use bytes::Bytes;

pub struct ZnippyRoot {
    pub fs: Box<dyn FileOperations>,
    pub trackers: Vec<Box<dyn Tracker>>,
}

pub trait Tracker {
    fn url(&self) -> &str;
    fn logical_chunker(&self) -> Option<&dyn LogicChunking>;
    fn state_handler(&self) -> Option<&dyn TrackerState>;
    fn source_handler(&self) -> &dyn SourcePoll;

    fn destination_handler(&self) -> &[Box<dyn Destination>];
}

pub trait SourcePoll: Send + Sync {
    /// Called by scheduler / runtime
    fn next_poll_delay(&mut self) -> std::time::Duration;

    /// Optional: signal-based wakeups (Kafka, S3 events, etc)
    fn supports_push(&self) -> bool {
        false
    }
}
pub trait Destination: Send + Sync {
    fn name(&self) -> &str;

    fn notify(&self, event: DestinationEvent) -> anyhow::Result<()>;
}

pub enum DestinationEvent {
    NewObject {
        object_id: String,
        location: String,
    },
}
pub struct AirflowDestination {
    pub endpoint: String,
    pub dag_id: String,
}

impl Destination for AirflowDestination {
    fn name(&self) -> &str {
        "airflow"
    }

    fn notify(&self, event: DestinationEvent) -> anyhow::Result<()> {
        // POST to airflow REST
        Ok(())
    }
}

pub struct FixedPoll {
    pub interval: std::time::Duration,
}

impl SourcePoll for FixedPoll {
    fn next_poll_delay(&mut self) -> std::time::Duration {
        self.interval
    }
}
pub struct AdaptiveExponentialPoll {
    min: std::time::Duration,
    max: std::time::Duration,
    current: std::time::Duration,
}

impl SourcePoll for AdaptiveExponentialPoll {
    fn next_poll_delay(&mut self) -> std::time::Duration {
        let next = self.current * 2;
        self.current = std::cmp::min(next, self.max);
        self.current
    }
}


pub struct PartionedTracking {
    pub url: String,
    pub prefix: String,
    pub partition: String,
    pub poll: Box<dyn SourcePoll>,
    pub destinations: Vec<Box<dyn Destination>>,
}

impl Tracker for PartionedTracking {
    fn url(&self) -> &str {
        &self.url
    }
    fn logical_chunker(&self) -> Option<&dyn LogicChunking> {
        None
    }

    fn state_handler(&self) -> Option<&dyn TrackerState> {
        todo!()
    }

    fn source_handler(&self) -> &dyn SourcePoll {
        &*self.poll
    }

    fn destination_handler(&self) -> &[Box<dyn Destination>] {
        &self.destinations
    }
}


#[async_trait]
pub trait FileOperations: Send + Sync {
    /// Read the whole file
    async fn read_file(&self, path: &str) -> anyhow::Result<Bytes>;

    /// Write the whole file
    async fn write_file(&self, path: &str, data: &[u8]) -> anyhow::Result<()>;

    /// Read a byte range `[start, end)`
    async fn read_range(&self, path: &str, start: u64, end: u64) -> anyhow::Result<Bytes>;

    /// Check if file exists
    async fn file_exists(&self, path: &str) -> anyhow::Result<bool>;

    /// List files under a prefix
    async fn list_files(&self, prefix: &str) -> anyhow::Result<Vec<String>>;

    /// Delete a file
    async fn delete_file(&self, path: &str) -> anyhow::Result<()>;
}

pub trait LogicChunking {
    /// Decide the logical chunk end within already-read data.
    ///
    /// `absolute_start`     – start offset of this read
    /// `read_end_offset`    – absolute end offset of the data already in `buffer`
    fn adjust_end(
        &self,
        buffer: &[u8],
        absolute_start: u64,
        read_end_offset: u64,
    ) -> Option<u64>;
}

pub trait TrackerState {
    fn contains(&self, key: &[u8]) -> bool;
    fn insert(&self, key: &[u8]);
    fn remove(&self, key: &[u8]);

    fn restore(&mut self, state: &dyn TrackerState) -> anyhow::Result<()>;
    fn checkpoint(&self, state: &dyn TrackerState) -> anyhow::Result<()>;

}

pub struct ZnippyRootBuilder {
    fs: Option<Box<dyn FileOperations>>,
    trackers: Vec<Box<dyn Tracker>>,
}

impl ZnippyRootBuilder {
    pub fn new() -> Self {
        Self {
            fs: None,
            trackers: Vec::new(),
        }
    }

    /// Set the filesystem implementation
    pub fn filesystem<F>(mut self, fs: F) -> Self
    where
        F: FileOperations + 'static,
    {
        self.fs = Some(Box::new(fs));
        self
    }

    /// Add a tracker
    pub fn add_tracker<T>(mut self, tracker: T) -> Self
    where
        T: Tracker + 'static,
    {
        self.trackers.push(Box::new(tracker));
        self
    }

    /// Build the ZnippyRoot
    pub fn build(self) -> anyhow::Result<ZnippyRoot> {
        Ok(ZnippyRoot {
            fs: self.fs.ok_or_else(|| anyhow::anyhow!("Filesystem not set"))?,
            trackers: self.trackers,
        })
    }
}

impl ZnippyRoot {
    /// Convenience constructor
    pub fn builder() -> ZnippyRootBuilder {
        ZnippyRootBuilder::new()
    }
}
