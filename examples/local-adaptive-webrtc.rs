//! Local SDP signaling and explicitly enabled feedback-driven encoder replacement.
use std::{path::PathBuf, sync::Arc};
use streamforge_rs::{
    CancellationToken, Error,
    ffmpeg::Ffmpeg,
    webrtc::{
        Publisher, adaptation,
        playback::{Controller, ResumePoint, Source, State},
    },
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 {
        return Err("usage: local-adaptive-webrtc FILE VIEWER_COUNT".into());
    }
    let viewers: u64 = args[2].parse()?;
    if !(1..=8).contains(&viewers) {
        return Err("viewer count must be in 1..=8".into());
    }
    streamforge_rs::webrtc::install_ring_crypto_provider()?;
    let publisher = Arc::new(Publisher::new(Default::default())?);
    let mut feedback = publisher.subscribe_feedback();
    let signaling = async {
        let mut input = BufReader::new(tokio::io::stdin());
        for id in 0..viewers {
            println!(
                "{}",
                serde_json::to_string(&publisher.offer(id).await?)
                    .map_err(|_| Error::Provider("SDP JSON serialization failed".into()))?
            );
            eprintln!("Enter this viewer's SDP answer as one JSON string line.");
            let mut line = String::new();
            let count = (&mut input).take(65537).read_line(&mut line).await?;
            if count == 0 || count > 65536 {
                return Err(Error::Invalid("missing or oversized SDP answer".into()));
            }
            let answer = serde_json::from_str(&line)
                .map_err(|_| Error::Invalid("invalid SDP answer JSON".into()))?;
            publisher.answer(id, answer).await?;
        }
        Ok::<_, Error>(())
    }
    .await;
    if let Err(error) = signaling {
        publisher.shutdown().await?;
        return Err(error.into());
    }
    let cancel = CancellationToken::new();
    let player = match Controller::open(
        Ffmpeg::new(Default::default())?,
        publisher.clone(),
        Source::Local(PathBuf::from(&args[1])),
        Default::default(),
        &cancel,
    )
    .await
    {
        Ok(player) => player,
        Err(error) => {
            publisher.shutdown().await?;
            return Err(error.into());
        }
    };
    let mut states = player.subscribe();
    let mut policy = adaptation::Policy::new(Default::default())?;
    eprintln!(
        "Adaptive replacements use the last locally accepted timestamp and may replay its access unit."
    );
    let result=async {
        player.play().await?;
        loop {
            tokio::select! {
                state=states.changed()=>{
                    state.map_err(|_|Error::Task)?;
                    match player.snapshot().state {
                        State::Ended=>return Ok::<_,Error>(()),
                        State::Failed=>return Err(Error::Provider("media playback failed".into())),
                        _=>{}
                    }
                }
                event=feedback.recv()=>match event {
                    Ok(event)=>{
                        if let Some(action)=player.apply_feedback(&mut policy,&event,ResumePoint::LastAccepted).await? {
                            eprintln!("Admitted encoder action: {action:?}");
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(events))=>eprintln!("Feedback observer lagged by {events} events; policy cooldowns retained."),
                    Err(tokio::sync::broadcast::error::RecvError::Closed)=>return Err(Error::Provider("publisher feedback closed".into())),
                }
            }
        }
    }.await;
    let joined = player.shutdown().await;
    let closed = publisher.shutdown().await;
    result?;
    joined?;
    closed?;
    Ok(())
}
