use async_trait::async_trait;
use bytes::Bytes;

pub struct ZnippyRoot {
    pub fs: Box<dyn FileOperations>,
    pub trackers: Vec<Box<dyn TrackingStrategy>>,
}

pub trait TrackingStrategy {
    fn url(&self) -> &str;
    fn logical_chunker(&self) -> Option<&dyn LogicChunking>;

    fn restore(&mut self, state: &dyn TrackerState) -> anyhow::Result<()>;
    fn checkpoint(&self, state: &dyn TrackerState) -> anyhow::Result<()>;
}

pub enum SourcePollMode {
    Fixed(u64),
    AdaptiveExponential { min: u64, max: u64 },
    KafkaEvent { kafka_url: String, topic: String },
}

pub enum DestinationPollMode {
    Airflow { dag_id: String },
    Kafka { kafka_url: String, topic: String },
    OpenMetadata { endpoint: String, api_key: String },
}

pub struct PolledTracking {
    pub url: String,
    pub prefix: String,
    pub partition: String,
    pub source_mode: SourcePollMode,
    pub destinations: Vec<DestinationPollMode>,
}

impl TrackingStrategy for PolledTracking {
    fn url(&self) -> &str {
        &self.url
    }
    fn logical_chunker(&self) -> Option<&dyn LogicChunking> {
        None
    }

    fn restore(&mut self, state: &dyn TrackerState) -> anyhow::Result<()> {
        todo!()
    }

    fn checkpoint(&self, state: &dyn TrackerState) -> anyhow::Result<()> {
        todo!()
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
}