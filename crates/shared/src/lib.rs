use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum SignalMessage {
    JoinRoom { room_id: String, peer_id: Uuid },
    Offer { room_id: String, peer_id: Uuid, sdp: String },
    Answer { room_id: String, peer_id: Uuid, sdp: String },
    IceCandidate { room_id: String, peer_id: Uuid, candidate: String },
    SipInvite { call_id: String, from: String, to: String, sdp: String },
    TranscribeRequest { session_id: Uuid, audio_pcm_f32: Vec<f32> },
    TranscribeResult { session_id: Uuid, text: String },
}
