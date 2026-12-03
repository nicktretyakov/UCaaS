use audiopus::{coder::Decoder as OpusDecoder, Channels, SampleRate};
use dashmap::DashMap;
use futures_util::StreamExt;
use rubato::{FftFixedInOut, Resampler};
use shared::SignalMessage;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};
use uuid::Uuid;
use voice_activity_detector::VoiceActivityDetector;
use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::api::media_engine::MediaEngine;
use webrtc::api::APIBuilder;
use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;
use webrtc::interceptor::registry::Registry;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::rtp_transceiver::rtp_codec::RTPCodecType;
use webrtc::track::track_local::track_local_static_rtp::TrackLocalStaticRTP;
use webrtc::track::track_local::{TrackLocal, TrackLocalWriter};
use webrtc::track::track_remote::TrackRemote;

struct PeerSession {
    peer_id: Uuid,
    pc: Arc<webrtc::peer_connection::RTCPeerConnection>,
    published_tracks: Mutex<Vec<Arc<TrackLocalStaticRTP>>>,
}

struct RoomManager {
    rooms: DashMap<String, DashMap<Uuid, Arc<PeerSession>>>,
    nats: async_nats::Client,
}

impl RoomManager {
    fn new(nats: async_nats::Client) -> Arc<Self> {
        Arc::new(Self {
            rooms: DashMap::new(),
            nats,
        })
    }

    async fn renegotiate(&self, room_id: &str, target_peer: &PeerSession) -> anyhow::Result<()> {
        let offer = target_peer.pc.create_offer(None).await?;
        target_peer.pc.set_local_description(offer.clone()).await?;

        let msg = SignalMessage::Offer {
            room_id: room_id.to_string(),
            peer_id: target_peer.peer_id,
            sdp: offer.sdp,
        };
        let subject = format!("client.{}", target_peer.peer_id);
        self.nats.publish(subject, serde_json::to_vec(&msg)?.into()).await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let nats = async_nats::connect("nats://127.0.0.1:4222").await?;
    let room_manager = RoomManager::new(nats.clone());

    let mut media_engine = MediaEngine::default();
    media_engine.register_default_codecs()?;
    let mut registry = Registry::new();
    registry = register_default_interceptors(registry, &mut media_engine)?;
    let api = Arc::new(
        APIBuilder::new()
            .with_media_engine(media_engine)
            .with_interceptor_registry(registry)
            .build(),
    );

    let mut sub = nats.subscribe("sfu.signaling").await?;
    info!("WebRTC SFU with RTP Forwarding & Silero VAD started");

    while let Some(msg) = sub.next().await {
        let Ok(signal) = serde_json::from_slice::<SignalMessage>(&msg.payload) else {
            continue;
        };

        let api_clone = api.clone();
        let rm_clone = room_manager.clone();

        tokio::spawn(async move {
            if let Err(e) = process_signal(api_clone, rm_clone, signal).await {
                error!("Signaling processing error: {}", e);
            }
        });
    }

    Ok(())
}

async fn process_signal(
    api: Arc<webrtc::api::API>,
    rm: Arc<RoomManager>,
    signal: SignalMessage,
) -> anyhow::Result<()> {
    match signal {
        SignalMessage::Offer { room_id, peer_id, sdp } => {
            let room = rm.rooms.entry(room_id.clone()).or_default();

            let session = if let Some(existing) = room.get(&peer_id) {
                existing.clone()
            } else {
                let pc = Arc::new(api.new_peer_connection(RTCConfiguration::default()).await?);
                let new_session = Arc::new(PeerSession {
                    peer_id,
                    pc: pc.clone(),
                    published_tracks: Mutex::new(Vec::new()),
                });

                setup_peer_callbacks(rm.clone(), room_id.clone(), new_session.clone()).await;
                room.insert(peer_id, new_session.clone());

                for other_entry in room.iter() {
                    if *other_entry.key() != peer_id {
                        let tracks = other_entry.value().published_tracks.lock().await;
                        for track in tracks.iter() {
                            let _ = pc
                                .add_track(Arc::clone(track) as Arc<dyn TrackLocal + Send + Sync>)
                                .await;
                        }
                    }
                }

                new_session
            };

            let offer = RTCSessionDescription::offer(sdp)?;
            session.pc.set_remote_description(offer).await?;

            let answer = session.pc.create_answer(None).await?;
            session.pc.set_local_description(answer.clone()).await?;

            let reply = SignalMessage::Answer {
                room_id,
                peer_id,
                sdp: answer.sdp,
            };
            rm.nats
                .publish(format!("client.{}", peer_id), serde_json::to_vec(&reply)?.into())
                .await?;
        }

        SignalMessage::Answer { room_id, peer_id, sdp } => {
            if let Some(room) = rm.rooms.get(&room_id) {
                if let Some(session) = room.get(&peer_id) {
                    let answer = RTCSessionDescription::answer(sdp)?;
                    session.pc.set_remote_description(answer).await?;
                }
            }
        }

        SignalMessage::IceCandidate { room_id, peer_id, candidate } => {
            if let Some(room) = rm.rooms.get(&room_id) {
                if let Some(session) = room.get(&peer_id) {
                    let init = RTCIceCandidateInit {
                        candidate,
                        ..Default::default()
                    };
                    session.pc.add_ice_candidate(init).await?;
                }
            }
        }
        _ => {}
    }

    Ok(())
}

async fn setup_peer_callbacks(rm: Arc<RoomManager>, room_id: String, session: Arc<PeerSession>) {
    let peer_id = session.peer_id;
    let rm_ice = rm.clone();
    let room_ice = room_id.clone();

    session.pc.on_ice_candidate(Box::new(move |candidate| {
        let rm_inner = rm_ice.clone();
        let room_inner = room_ice.clone();
        Box::pin(async move {
            if let Some(c) = candidate {
                if let Ok(json) = c.to_json() {
                    let msg = SignalMessage::IceCandidate {
                        room_id: room_inner,
                        peer_id,
                        candidate: json.candidate,
                    };
                    if let Ok(payload) = serde_json::to_vec(&msg) {
                        let _ = rm_inner
                            .nats
                            .publish(format!("client.{}", peer_id), payload.into())
                            .await;
                    }
                }
            }
        })
    }));

    let rm_state = rm.clone();
    let room_state = room_id.clone();
    session.pc.on_peer_connection_state_change(Box::new(move |state| {
        let rm_inner = rm_state.clone();
        let room_inner = room_state.clone();
        Box::pin(async move {
            if matches!(
                state,
                RTCPeerConnectionState::Disconnected
                    | RTCPeerConnectionState::Failed
                    | RTCPeerConnectionState::Closed
            ) {
                info!("Peer {} left room {}", peer_id, room_inner);
                if let Some(room) = rm_inner.rooms.get(&room_inner) {
                    room.remove(&peer_id);
                }
            }
        })
    }));

    let rm_track = rm.clone();
    let room_track = room_id.clone();
    let session_track = session.clone();

    session.pc.on_track(Box::new(move |track: Arc<TrackRemote>, _, _| {
        let rm_inner = rm_track.clone();
        let room_inner = room_track.clone();
        let session_inner = session_track.clone();

        Box::pin(async move {
            info!(
                "New incoming {} track from peer {} in room {}",
                track.kind(),
                peer_id,
                room_inner
            );

            let local_track = Arc::new(TrackLocalStaticRTP::new(
                track.codec().capability,
                format!("{}-{}", peer_id, track.id()),
                format!("stream-{}", peer_id),
            ));

            session_inner.published_tracks.lock().await.push(local_track.clone());

            if let Some(room) = rm_inner.rooms.get(&room_inner) {
                for other_entry in room.iter() {
                    if *other_entry.key() != peer_id {
                        let other_peer = other_entry.value();
                        if other_peer
                            .pc
                            .add_track(Arc::clone(&local_track) as Arc<dyn TrackLocal + Send + Sync>)
                            .await
                            .is_ok()
                        {
                            let _ = rm_inner.renegotiate(&room_inner, other_peer).await;
                        }
                    }
                }
            }

            let (audio_tx, audio_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(256);
            let is_audio = track.kind() == RTPCodecType::Audio;

            if is_audio {
                let nats_ai = rm_inner.nats.clone();
                tokio::spawn(async move {
                    if let Err(e) = decode_opus_and_stream_to_whisper(peer_id, audio_rx, nats_ai).await {
                        warn!("Audio transcription pipeline ended for {}: {}", peer_id, e);
                    }
                });
            }

            while let Ok((rtp_packet, _)) = track.read_rtp().await {
                if let Err(err) = local_track.write_rtp(&rtp_packet).await {
                    if err.to_string().contains("closed") {
                        break;
                    }
                }

                if is_audio && !rtp_packet.payload.is_empty() {
                    let _ = audio_tx.try_send(rtp_packet.payload.to_vec());
                }
            }
        })
    }));
}

async fn decode_opus_and_stream_to_whisper(
    session_id: Uuid,
    mut rx: tokio::sync::mpsc::Receiver<Vec<u8>>,
    nats: async_nats::Client,
) -> anyhow::Result<()> {
    let mut decoder = OpusDecoder::new(SampleRate::Hz48000, Channels::Mono)?;
    let mut resampler = FftFixedInOut::<f32>::new(48000, 16000, 960, 1)?;

    const VAD_CHUNK_SIZE: usize = 512;
    let mut vad = VoiceActivityDetector::builder()
        .sample_rate(16000)
        .chunk_size(VAD_CHUNK_SIZE)
        .build()
        .map_err(|e| anyhow::anyhow!("Failed to init Silero VAD: {:?}", e))?;

    const SPEECH_THRESHOLD: f32 = 0.5;
    const PRE_ROLL_CHUNKS: usize = 10;
    const SILENCE_HANGOVER_CHUNKS: usize = 25;
    const MAX_PHRASE_SAMPLES: usize = 16000 * 15;
    const MIN_PHRASE_SAMPLES: usize = 16000 / 2;

    let mut pcm_48k_buf = vec![0.0f32; 960];
    let mut vad_ring_buf: Vec<f32> = Vec::with_capacity(VAD_CHUNK_SIZE * 2);
    let mut pre_roll_buf: VecDeque<Vec<f32>> = VecDeque::with_capacity(PRE_ROLL_CHUNKS);
    let mut phrase_accumulator: Vec<f32> = Vec::with_capacity(16000 * 5);

    let mut is_speaking = false;
    let mut silence_chunks_count = 0usize;

    while let Some(opus_payload) = rx.recv().await {
        let decoded_samples = match decoder.decode_float(Some(&opus_payload), &mut pcm_48k_buf, false) {
            Ok(len) => len,
            Err(_) => continue,
        };

        if decoded_samples != 960 {
            continue;
        }

        if let Ok(resampled) = resampler.process(&[&pcm_48k_buf[..960]], None) {
            vad_ring_buf.extend_from_slice(&resampled[0]);
        }

        while vad_ring_buf.len() >= VAD_CHUNK_SIZE {
            let vad_chunk: Vec<f32> = vad_ring_buf.drain(..VAD_CHUNK_SIZE).collect();
            let speech_prob = vad.predict(vad_chunk.iter().copied());

            if speech_prob >= SPEECH_THRESHOLD {
                if !is_speaking {
                    is_speaking = true;
                    debug!("Peer {} started speaking (prob: {:.2})", session_id, speech_prob);

                    for past_chunk in pre_roll_buf.drain(..) {
                        phrase_accumulator.extend_from_slice(&past_chunk);
                    }
                }
                silence_chunks_count = 0;
                phrase_accumulator.extend_from_slice(&vad_chunk);
            } else if is_speaking {
                silence_chunks_count += 1;
                phrase_accumulator.extend_from_slice(&vad_chunk);

                if silence_chunks_count >= SILENCE_HANGOVER_CHUNKS {
                    flush_phrase_to_whisper(session_id, &mut phrase_accumulator, &nats, MIN_PHRASE_SAMPLES).await;
                    is_speaking = false;
                    silence_chunks_count = 0;
                    vad.reset();
                }
            } else {
                if pre_roll_buf.len() == PRE_ROLL_CHUNKS {
                    pre_roll_buf.pop_front();
                }
                pre_roll_buf.push_back(vad_chunk);
            }

            if is_speaking && phrase_accumulator.len() >= MAX_PHRASE_SAMPLES {
                flush_phrase_to_whisper(session_id, &mut phrase_accumulator, &nats, MIN_PHRASE_SAMPLES).await;
            }
        }
    }

    if !phrase_accumulator.is_empty() {
        flush_phrase_to_whisper(session_id, &mut phrase_accumulator, &nats, MIN_PHRASE_SAMPLES).await;
    }

    Ok(())
}

async fn flush_phrase_to_whisper(
    session_id: Uuid,
    accumulator: &mut Vec<f32>,
    nats: &async_nats::Client,
    min_samples: usize,
) {
    let audio_data = std::mem::take(accumulator);

    if audio_data.len() < min_samples {
        return;
    }

    let duration_sec = audio_data.len() as f32 / 16000.0;
    info!(
        "Sending {:.2}s speech segment from peer {} to Whisper",
        duration_sec, session_id
    );

    let req = SignalMessage::TranscribeRequest {
        session_id,
        audio_pcm_f32: audio_data,
    };

    if let Ok(payload) = serde_json::to_vec(&req) {
        let _ = nats.publish("ai.transcribe", payload.into()).await;
    }
}
