use futures_util::StreamExt;
use std::time::Duration;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let url = std::env::args().nth(1).expect("server URL");
    let client = async_nats::connect(url).await?;
    let mut sub = client.subscribe("audit.roundtrip").await?;
    client.flush().await?;
    for _ in 0..10 { client.publish("audit.roundtrip", "data".into()).await?; }
    client.flush().await?;
    for _ in 0..10 {
        let msg = tokio::time::timeout(Duration::from_secs(2), sub.next()).await?.unwrap();
        assert_eq!(&msg.payload[..], b"data");
    }
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-Audit", "value");
    client.publish_with_headers("audit.roundtrip", headers, "header-data".into()).await?;
    let msg = tokio::time::timeout(Duration::from_secs(2), sub.next()).await?.unwrap();
    assert_eq!(msg.headers.unwrap().get("X-Audit").unwrap().as_str(), "value");
    let err = client.request("audit.absent", "".into()).await.unwrap_err();
    assert_eq!(err.kind(), async_nats::RequestErrorKind::NoResponders);
    let err = client.publish("audit.roundtrip", vec![b'x'; 1025].into()).await.unwrap_err();
    assert_eq!(err.kind(), async_nats::PublishErrorKind::MaxPayloadExceeded);
    println!("PASS: pub/sub(10), headers, no-responders, max-payload");
    Ok(())
}
