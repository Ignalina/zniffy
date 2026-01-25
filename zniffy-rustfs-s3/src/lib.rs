
use zniffy_core::ZnippyRoot;
use zniffy_core::AirflowDestination;
use zniffy_core::{Destination, FixedPoll, PartionedTracking, SourcePoll, Tracker};
use async_trait::async_trait;
use bytes::Bytes;
use zniffy_core::FileOperations;

pub struct RustFsS3;

impl RustFsS3 {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl FileOperations for RustFsS3 {
    async fn read_file(&self, _path: &str) -> anyhow::Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn write_file(&self, _path: &str, _data: &[u8]) -> anyhow::Result<()> {
        Ok(())
    }

    async fn read_range(&self, _path: &str, _start: u64, _end: u64) -> anyhow::Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn file_exists(&self, _path: &str) -> anyhow::Result<bool> {
        Ok(true)
    }

    async fn list_files(&self, _prefix: &str) -> anyhow::Result<Vec<String>> {
        Ok(vec![])
    }

    async fn delete_file(&self, _path: &str) -> anyhow::Result<()> {
        Ok(())
    }
}