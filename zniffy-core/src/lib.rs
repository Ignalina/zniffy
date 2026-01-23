


pub trait TrackingStrategy {
    fn url(&self) -> &str;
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
}

