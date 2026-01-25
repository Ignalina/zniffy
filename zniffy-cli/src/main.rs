
use zniffy_core::ZnippyRoot;
use zniffy_core::AirflowDestination;
use zniffy_core::{Destination, FixedPoll, PartionedTracking, SourcePoll, Tracker};
use zniffy_rustfs_s3::RustFsS3;

fn main() {
    let tracker = PartionedTracking {
        url: "s3://bucket".into(),
        prefix: "incoming".into(),
        partition: "int/int/int/inc_int_cont".into(),
        poll: Box::new(FixedPoll {
            interval: std::time::Duration::from_secs(30),
        }),
        destinations: vec![Box::new(AirflowDestination {
            endpoint: "http://localhost:8080".into(),
            dag_id: "my_dag".into(),
        })],
    };

    let root = ZnippyRoot::builder()
        .filesystem(RustFsS3::new())
        .add_tracker(tracker)
        .build()
        .unwrap();

}