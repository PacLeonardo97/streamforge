//! Local signaling over stdin/stdout, independent of any application transport.
#[path = "support/broadcast.rs"]
mod broadcast;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 2 {
        return Err("usage: local-to-webrtc FILE".into());
    }
    broadcast::broadcast(
        streamforge_rs::webrtc::pipeline::Input::Local(std::path::Path::new(&args[1])),
        1,
    )
    .await
}
