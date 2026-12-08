//! Share one encoding process across multiple locally signaled viewers.
#[path = "support/broadcast.rs"]
mod broadcast;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 {
        return Err("usage: webrtc-broadcast FILE VIEWER_COUNT".into());
    }
    broadcast::broadcast(
        streamforge_rs::webrtc::pipeline::Input::Local(std::path::Path::new(&args[1])),
        args[2].parse()?,
    )
    .await
}
