
use zniffy_core::{DestinationPollMode, PolledTracking, SourcePollMode, TrackingStrategy};

fn main() {
    let p = PolledTracking {
        url: "http://example.com".into(),
        prefix: "incoming_companys".into(),
        partition: "int/int/int/inc_int_cont".into(),
        source_mode: SourcePollMode::AdaptiveExponential { min: 1, max: 30 },
        destinations: vec![
            DestinationPollMode::Airflow { dag_id: "my_dag".into() },
            DestinationPollMode::Kafka { kafka_url: "kafka://localhost:9092".into(), topic: "topic1".into() },
        ],
    };

    println!("{}", p.url());
}