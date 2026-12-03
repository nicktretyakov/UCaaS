use rsip::prelude::*;
use shared::SignalMessage;
use tokio::net::UdpSocket;
use tracing::{info, warn};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let nats = async_nats::connect("nats://127.0.0.1:4222").await?;
    let socket = UdpSocket::bind("0.0.0.0:5060").await?;
    info!("SIP Gateway listening on UDP 0.0.0.0:5060");

    let mut buf = vec![0u8; 4096];

    loop {
        let (len, addr) = socket.recv_from(&mut buf).await?;
        let raw_msg = &buf[..len];

        match rsip::SipMessage::try_from(raw_msg) {
            Ok(rsip::SipMessage::Request(req)) => {
                info!("SIP {} from {}", req.method, addr);

                if req.method == rsip::Method::Invite {
                    let call_id = req.call_id_header()?.value().to_string();
                    let from = req.from_header()?.value().to_string();
                    let to = req.to_header()?.value().to_string();
                    let sdp = String::from_utf8_lossy(req.body()).to_string();

                    let event = SignalMessage::SipInvite { call_id, from, to, sdp };
                    nats.publish("sip.incoming", serde_json::to_vec(&event)?.into()).await?;

                    let trying = rsip::Response {
                        status_code: rsip::StatusCode::Trying,
                        headers: req.headers.clone(),
                        version: rsip::Version::V2,
                        body: vec![],
                    };
                    socket.send_to(&Vec::<u8>::from(trying), addr).await?;
                }
            }
            Ok(rsip::SipMessage::Response(res)) => {
                info!("SIP Response {} from {}", res.status_code, addr);
            }
            Err(e) => {
                warn!("Invalid SIP packet from {}: {:?}", addr, e);
            }
        }
    }
}
