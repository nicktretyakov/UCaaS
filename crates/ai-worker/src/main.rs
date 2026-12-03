use futures_util::StreamExt;
use shared::SignalMessage;
use std::sync::Arc;
use tracing::{error, info};
use whisper_rs::{FullParams, SamplingStrategy, WhisperContext, WhisperContextParameters};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let nats = async_nats::connect("nats://127.0.0.1:4222").await?;

    let ctx = WhisperContext::new_with_params(
        "models/ggml-base.bin",
        WhisperContextParameters::default(),
    )
    .expect("Failed to load Whisper model at models/ggml-base.bin");
    let ctx = Arc::new(ctx);

    let mut sub = nats.subscribe("ai.transcribe").await?;
    info!("AI Transcription Worker ready on 'ai.transcribe'");

    while let Some(msg) = sub.next().await {
        let Ok(SignalMessage::TranscribeRequest { session_id, audio_pcm_f32 }) =
            serde_json::from_slice::<SignalMessage>(&msg.payload)
        else {
            continue;
        };

        let ctx_clone = ctx.clone();
        let nats_clone = nats.clone();

        tokio::task::spawn_blocking(move || {
            let mut state = match ctx_clone.create_state() {
                Ok(s) => s,
                Err(e) => {
                    error!("Whisper state error: {}", e);
                    return;
                }
            };

            let mut params = FullParams::new(SamplingStrategy::Greedy { best_of: 1 });
            params.set_language(Some("ru"));
            params.set_print_special(false);
            params.set_print_progress(false);

            if let Err(e) = state.full(params, &audio_pcm_f32) {
                error!("Whisper inference failed: {}", e);
                return;
            }

            let num_segments = state.full_n_segments();
            let mut full_text = String::new();
            for i in 0..num_segments {
                if let Some(segment) = state.get_segment(i) {
                    if let Ok(text) = segment.to_str_lossy() {
                        full_text.push_str(&text);
                    }
                }
            }

            let cleaned = full_text.trim().to_string();
            if cleaned.is_empty() {
                return;
            }

            let result = SignalMessage::TranscribeResult {
                session_id,
                text: cleaned,
            };

            let rt = tokio::runtime::Handle::current();
            rt.block_on(async {
                if let Ok(payload) = serde_json::to_vec(&result) {
                    let _ = nats_clone.publish("ai.results", payload.into()).await;
                }
            });
        });
    }

    Ok(())
}
