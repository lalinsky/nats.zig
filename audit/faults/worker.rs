use futures_util::StreamExt;
use std::{time::Duration, sync::{Arc, atomic::{AtomicUsize, Ordering}}};
use async_nats::jetstream;
type E = Box<dyn std::error::Error + Send + Sync>;
#[derive(serde::Deserialize)]
struct Config { url: String, scenario: String, ca: Option<String>, token: Option<String> }
#[tokio::main]
async fn main() -> Result<(), E> {
 let cfg: Config = serde_json::from_slice(&std::fs::read("audit-runtime.json")?)?;
 let s = cfg.scenario.as_str();
 let restart = s.starts_with("restart") || s == "mem_restart";
 let connected_count=Arc::new(AtomicUsize::new(0));let cc=connected_count.clone();
 let dropped = Arc::new(AtomicUsize::new(0)); let d = dropped.clone();
 let mut opts = async_nats::ConnectOptions::new().connection_timeout(Duration::from_millis(400))
  .ping_interval(Duration::from_millis(if s=="backpressure"{60000}else{100})).max_reconnects(if restart {30} else {0})
  .reconnect_delay_callback(|_| Duration::from_millis(50)).subscription_capacity(if s == "slow" {8} else {65536})
  .client_capacity(8).request_timeout(Some(Duration::from_millis(400)))
  .event_callback(move |e| { let d=d.clone();let cc=cc.clone(); async move { match e {async_nats::Event::Connected => {cc.fetch_add(1,Ordering::Release);println!("AUDIT RESTORED");}, async_nats::Event::SlowConsumer(_) => { d.fetch_add(1,Ordering::Relaxed); }, _=>{} } } });
 if let Some(ca)=cfg.ca { opts = opts.add_root_certificates(ca.into()); }
 if let Some(token)=cfg.token { opts = opts.token(token); }
 let client = match opts.connect(cfg.url).await {Ok(c)=>c, Err(e)=>{println!("AUDIT CONNECT_ERROR {e:?}");return Ok(());}};
 println!("AUDIT CONNECTED");
 if s.starts_with("tls_") || s=="auth_wrong" || s.starts_with("stalled_") {return Ok(());}
 if s=="concurrent" {
  let mut tasks=Vec::new(); for _ in 0..4 {let c=client.clone(); tasks.push(tokio::spawn(async move {for _ in 0..20 {let mut sub=c.subscribe("audit.churn").await?; let r=c.request("audit.echo","echo".into()).await?;assert_eq!(&r.payload[..],b"echo");sub.unsubscribe().await?;} Ok::<_,E>(())}));}
  for t in tasks {t.await??;} println!("AUDIT COMPLETED 80");return Ok(());
 }
 if s=="cancel" {
  for _ in 0..20 {let c=client.clone();let t=tokio::spawn(async move {c.request("audit.silent","x".into()).await});tokio::time::sleep(Duration::from_millis(10)).await;t.abort();let _=t.await;}
  client.request("audit.echo","echo".into()).await?;println!("AUDIT CANCELED 20 FOLLOWUP_OK");return Ok(());
 }
 if s=="backpressure" {let c=client.clone();let accepted=Arc::new(AtomicUsize::new(0));let a=accepted.clone();let t=tokio::spawn(async move {let b=bytes::Bytes::from(vec![b'x';1024*1024]);for _ in 0..1000 {if c.publish("audit.out",b.clone()).await.is_err(){break;}a.fetch_add(1,Ordering::Relaxed);}});tokio::time::sleep(Duration::from_millis(500)).await;t.abort();let _=t.await;drop(client);println!("AUDIT PRESSURE_ACCEPTED {}",accepted.load(Ordering::Relaxed));println!("AUDIT CLOSED_UNDER_PRESSURE");return Ok(());}
 if s=="publish_ack_loss" {
  let mut js=jetstream::new(client.clone());js.set_timeout(Duration::from_millis(400));
  let mut h=async_nats::HeaderMap::new();h.insert("Nats-Msg-Id","audit-stable-id");
  let first=js.publish_with_headers("audit.data",h.clone(),"stored".into()).await?.await;
  println!("AUDIT FIRST_ACK_{}",if first.is_ok(){"OK"}else{"ERROR"});
  let ack=js.publish_with_headers("audit.data",h,"stored".into()).await?.await?;
  println!("AUDIT RETRY_SEQ {} DUPLICATE {}",ack.sequence,ack.duplicate);return Ok(());
 }
 if ["ack_loss","ack_control","restart_pull","mem_restart","ack_confirmation_loss"].contains(&s) {
  let mut js=jetstream::new(client.clone());js.set_timeout(Duration::from_millis(400));
  let stream=js.get_stream("AUDIT").await?;
  let consumer: jetstream::consumer::PullConsumer = stream.get_consumer("D").await?;
  println!("AUDIT READY");
  let mut batch=consumer.fetch().max_messages(1).expires(Duration::from_secs(4)).messages().await?;
  let first=match tokio::time::timeout(Duration::from_secs(5),batch.next()).await {Ok(Some(Ok(m)))=>m, other=>{
   println!("AUDIT FETCH_ERROR {other:?}");if !restart{return Ok(());}
   for _ in 0..100 {if connected_count.load(Ordering::Acquire)>=2{break;}tokio::time::sleep(Duration::from_millis(30)).await;}
   println!("AUDIT REISSUING");
   let mut retry=consumer.fetch().max_messages(1).expires(Duration::from_secs(3)).messages().await?;
   match tokio::time::timeout(Duration::from_secs(4),retry.next()).await {Ok(Some(Ok(m)))=>m, other=>{println!("AUDIT RETRY_FETCH_ERROR {other:?}");return Ok(());}}
  }};
  let seq=first.info()?.stream_sequence;println!("AUDIT FETCHED 1");
  if s=="ack_confirmation_loss" {println!("AUDIT CONFIRM_RESULT {:?}",first.double_ack().await);return Ok(());}
  first.ack().await?;client.flush().await?;println!("AUDIT ACK_RETURNED SEQ {seq}");
  if restart {return Ok(());}
  let mut batch=consumer.fetch().max_messages(1).expires(Duration::from_millis(800)).messages().await?;
  match tokio::time::timeout(Duration::from_secs(2),batch.next()).await {Ok(Some(Ok(m)))=>{let i=m.info()?;println!("AUDIT REDELIVERED 1\nAUDIT REDELIVERY_SEQ {} DELIVERIES {}",i.stream_sequence,i.delivered);m.ack().await?;client.flush().await?;}, other=>println!("AUDIT SECOND_ERROR {other:?}")};return Ok(());
 }
 let mut sub=client.subscribe("audit.data").await?;client.flush().await?;println!("AUDIT READY");
 if s=="drain" {sub.drain().await?;let _=client.flush().await;}
 if s=="slow" {tokio::time::sleep(Duration::from_millis(600)).await;}
 if s=="blackhole" {tokio::time::sleep(Duration::from_millis(800)).await;println!("AUDIT STATUS {:?}",client.connection_state());return Ok(());}
 if s=="restart_core" {
  let m=tokio::time::timeout(Duration::from_secs(3),sub.next()).await?.ok_or("closed")?;println!("AUDIT FIRST {}",String::from_utf8_lossy(&m.payload));
  match tokio::time::timeout(Duration::from_secs(6),sub.next()).await {Ok(Some(m))=>println!("AUDIT SECOND {}",String::from_utf8_lossy(&m.payload)),other=>println!("AUDIT SECOND_ERROR {other:?}")};return Ok(());
 }
 let mut n=0;
 loop {match tokio::time::timeout(Duration::from_millis(if n==0{1200}else{200}),sub.next()).await {Ok(Some(m))=>{n+=1;println!("AUDIT MESSAGE {n} BYTES {} HEADER {} DATA {}",m.payload.len(),m.headers.as_ref().and_then(|h|h.get("X-Audit")).map(|v|v.as_str()).unwrap_or("-"),String::from_utf8_lossy(&m.payload));if n>=64{break;}}, other=>{println!("AUDIT RECEIVE_ERROR {other:?}");break;}}}
 println!("AUDIT RECEIVED {n} DROPPED {}",dropped.load(Ordering::Relaxed));Ok(())
}
