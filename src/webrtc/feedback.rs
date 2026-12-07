//! Bounded admission and classification of authenticated receiver RTCP feedback.
//!
//! These are receiver reports and requests, not proof of encoder adaptation,
//! retransmission, available bandwidth, or remote rendering.
use crate::{CancellationToken, Error, Result};
use rtc::{
    interceptor::{Attribute, Interceptor, Packet, Registry, Slot, StreamInfo, TaggedPacket},
    rtcp::{
        payload_feedbacks::{
            full_intra_request::FullIntraRequest, picture_loss_indication::PictureLossIndication,
            receiver_estimated_maximum_bitrate::ReceiverEstimatedMaximumBitrate,
        },
        receiver_report::ReceiverReport,
        transport_feedbacks::transport_layer_nack::TransportLayerNack,
    },
    sansio::Protocol,
};
use std::{collections::VecDeque, time::Instant};
use webrtc_backend::peer_connection::MediaEngine;

const MAX_BLOCKS: usize = 64;
const MAX_PACKET_BYTES: usize = 65_536;

/// A bounded, scalar-only observation about one viewer and logical track.
#[derive(Clone)]
pub struct FeedbackEvent {
    /// Consumer-assigned viewer identity.
    pub viewer_id: u64,
    /// Logical publisher track, not the original encoder SSRC.
    pub track: super::Track,
    /// Receiver-reported feedback.
    pub kind: FeedbackKind,
}

/// Receiver feedback with no retained packet vectors or payload data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedbackKind {
    /// Picture loss indication requesting a keyframe.
    Pli,
    /// Full intra request requesting a keyframe.
    Fir,
    /// Requested packet count, including repeated/overlapping request entries.
    Nack {
        /// Number of sequence numbers requested; not confirmed packet loss.
        lost_packets: u32,
    },
    /// One receiver-report block. classify selects worst loss; classify_for selects
    /// the exact requested stream. Other fields belong to that selected block.
    /// Jitter uses the reported stream's RTP clock. RTT needs separately correlated SR data.
    ReceiverReport {
        /// SSRC to which this report block refers.
        media_ssrc: u32,
        /// Fraction lost in units of 1/256.
        fraction_lost: u8,
        /// Signed 24-bit cumulative packet loss, including negative values.
        cumulative_lost: i32,
        /// Receiver interarrival jitter in RTP ticks.
        jitter_ticks: u32,
        /// Extended highest received RTP sequence number.
        extended_highest_sequence: u32,
        /// Middle 32 bits of the last sender-report NTP timestamp.
        last_sender_report: u32,
        /// Delay since that sender report in units of 1/65536 seconds.
        delay_since_sender_report: u32,
    },
    /// Remote receiver's estimate, not a locally validated bandwidth measurement.
    Remb {
        /// Finite positive reported bitrate, rounded down.
        bits_per_second: u64,
    },
}

/// Convert known RTCP into bounded scalar data. Unsupported, oversized or invalid
/// reports return `None`; this does not imply that the receiver sent no feedback.
pub fn classify(packet: &dyn rtc::rtcp::Packet) -> Option<FeedbackKind> {
    let any = packet.as_any();
    if any.is::<PictureLossIndication>() {
        return Some(FeedbackKind::Pli);
    }
    if let Some(fir) = any.downcast_ref::<FullIntraRequest>() {
        return (!fir.fir.is_empty() && fir.fir.len() <= MAX_BLOCKS).then_some(FeedbackKind::Fir);
    }
    if let Some(nack) = any.downcast_ref::<TransportLayerNack>() {
        if nack.nacks.is_empty() || nack.nacks.len() > MAX_BLOCKS {
            return None;
        }
        let lost_packets = nack
            .nacks
            .iter()
            .map(|pair| 1 + pair.lost_packets.count_ones())
            .sum();
        return Some(FeedbackKind::Nack { lost_packets });
    }
    if let Some(report) = any.downcast_ref::<ReceiverReport>() {
        if report.reports.len() > MAX_BLOCKS {
            return None;
        }
        let block = report
            .reports
            .iter()
            .max_by_key(|block| block.fraction_lost)?;
        return Some(report_kind(block));
    }
    if let Some(remb) = any.downcast_ref::<ReceiverEstimatedMaximumBitrate>() {
        return (remb.ssrcs.len() <= MAX_BLOCKS
            && remb.bitrate.is_finite()
            && remb.bitrate >= 1.0
            && f64::from(remb.bitrate) < u64::MAX as f64)
            .then_some(FeedbackKind::Remb {
                bits_per_second: remb.bitrate as u64,
            });
    }
    None
}

fn report_kind(block: &rtc::rtcp::reception_report::ReceptionReport) -> FeedbackKind {
    FeedbackKind::ReceiverReport {
        media_ssrc: block.ssrc,
        fraction_lost: block.fraction_lost,
        cumulative_lost: ((block.total_lost << 8) as i32) >> 8,
        jitter_ticks: block.jitter,
        extended_highest_sequence: block.last_sequence_number,
        last_sender_report: block.last_sender_report,
        delay_since_sender_report: block.delay,
    }
}

/// Classify feedback only when it addresses the specified viewer track SSRC.
/// Receiver-report blocks and FIR/REMB target lists are searched without copying.
pub fn classify_for(packet: &dyn rtc::rtcp::Packet, media_ssrc: u32) -> Option<FeedbackKind> {
    let any = packet.as_any();
    if let Some(report) = any.downcast_ref::<ReceiverReport>() {
        if report.reports.len() > MAX_BLOCKS {
            return None;
        }
        return report
            .reports
            .iter()
            .find(|block| block.ssrc == media_ssrc)
            .map(report_kind);
    }
    let addressed = if let Some(pli) = any.downcast_ref::<PictureLossIndication>() {
        pli.media_ssrc == media_ssrc
    } else if let Some(nack) = any.downcast_ref::<TransportLayerNack>() {
        nack.media_ssrc == media_ssrc
    } else if let Some(fir) = any.downcast_ref::<FullIntraRequest>() {
        fir.fir.len() <= MAX_BLOCKS && fir.fir.iter().any(|entry| entry.ssrc == media_ssrc)
    } else if let Some(remb) = any.downcast_ref::<ReceiverEstimatedMaximumBitrate>() {
        remb.ssrcs.len() <= MAX_BLOCKS && remb.ssrcs.contains(&media_ssrc)
    } else {
        false
    };
    addressed.then(|| classify(packet)).flatten()
}

/// Build native NACK/report/TWCC-receiver processing plus selected application
/// RTCP delivery. Capacity bounds each pass-through queue (1..=4096 packets).
///
/// Overflow or oversized packets cancel the supplied peer token and return an
/// interceptor error. The peer owner must close/join its transport on cancellation. This does not request encoder keyframes or
/// forward receiver SSRCs to an encoder. Native retransmission needs negotiated
/// NACK and packets retained by the backend's responder. Its per-track cache
/// contains at most `capacity` packets (rounded down to a power of two).
/// Publisher outbound RTP remains separately limited to its configured packet
/// byte budget; this is not a total process-memory limit.
///
/// # Errors
/// Rejects invalid capacity or failure to configure backend interceptors.
pub fn registry(
    media: &mut MediaEngine,
    capacity: usize,
    cancel: CancellationToken,
) -> Result<Registry> {
    if !(1..=4096).contains(&capacity) {
        return Err(Error::Invalid("invalid RTCP interceptor capacity".into()));
    }
    use rtc::peer_connection::configuration::interceptor_registry::{
        configure_rtcp_reports, configure_simulcast_extension_headers, configure_twcc_receiver_only,
    };
    use rtc::rtp_transceiver::rtp_sender::{RTCPFeedback, RtpCodecKind};
    for parameter in ["", "pli"] {
        media.register_feedback(
            RTCPFeedback {
                typ: "nack".into(),
                parameter: parameter.into(),
            },
            RtpCodecKind::Video,
        );
    }
    configure_simulcast_extension_headers(media)
        .map_err(|_| Error::Provider("failed to configure RTCP header extensions".into()))?;
    let registry = configure_twcc_receiver_only(Registry::new(), media)
        .map_err(|_| Error::Provider("failed to configure RTCP transport feedback".into()))?;
    let registry = configure_rtcp_reports(registry).with(
        Slot::NackGenerator,
        rtc::interceptor::NackGeneratorBuilder::new().build(),
    );
    // The backend requires a power-of-two retention window. Round down so
    // retransmission retention never exceeds the configured packet capacity.
    let cache_packets = 1_u16 << (usize::BITS - 1 - capacity.leading_zeros());
    Ok(registry
        .with(
            Slot::NackResponder,
            rtc::interceptor::NackResponderBuilder::new()
                .with_size(cache_packets)
                .build(),
        )
        .with(Slot::Custom(1_000), Marker::new(capacity, cancel)))
}

struct Marker {
    capacity: usize,
    cancel: CancellationToken,
    read: VecDeque<TaggedPacket>,
    write: VecDeque<TaggedPacket>,
}
impl Marker {
    fn new(capacity: usize, cancel: CancellationToken) -> Self {
        Self {
            capacity,
            cancel,
            read: VecDeque::new(),
            write: VecDeque::new(),
        }
    }
    fn reject(&self) -> rtc::shared::error::Error {
        self.cancel.cancel();
        rtc::shared::error::Error::ErrBufferFull
    }
    fn check(&self, packet: &TaggedPacket) -> std::result::Result<(), rtc::shared::error::Error> {
        match &packet.message.packet {
            Packet::Rtcp(packets)
                if packets.len() > MAX_BLOCKS
                    || packets
                        .iter()
                        .try_fold(0_usize, |sum, packet| sum.checked_add(packet.raw_size()))
                        .is_none_or(|bytes| bytes > MAX_PACKET_BYTES) =>
            {
                Err(self.reject())
            }
            Packet::Rtp(packet) if packet.payload.len() > MAX_PACKET_BYTES => Err(self.reject()),
            _ => Ok(()),
        }
    }
}
impl Protocol<TaggedPacket, TaggedPacket, ()> for Marker {
    type Rout = TaggedPacket;
    type Wout = TaggedPacket;
    type Eout = ();
    type Error = rtc::shared::error::Error;
    type Time = Instant;
    fn handle_read(&mut self, mut packet: TaggedPacket) -> std::result::Result<(), Self::Error> {
        self.check(&packet)?;
        if self.read.len() >= self.capacity {
            return Err(self.reject());
        }
        if let Packet::Rtcp(packets) = &packet.message.packet
            && packets
                .iter()
                .any(|packet| classify(packet.as_ref()).is_some())
        {
            packet.message.add(Attribute::DeliverToApplication);
        }
        self.read.push_back(packet);
        Ok(())
    }
    fn poll_read(&mut self) -> Option<Self::Rout> {
        self.read.pop_front()
    }
    fn handle_write(&mut self, packet: TaggedPacket) -> std::result::Result<(), Self::Error> {
        self.check(&packet)?;
        if self.write.len() >= self.capacity {
            return Err(self.reject());
        }
        self.write.push_back(packet);
        Ok(())
    }
    fn poll_write(&mut self) -> Option<Self::Wout> {
        self.write.pop_front()
    }
    fn handle_timeout(&mut self, _: Instant) -> std::result::Result<(), Self::Error> {
        Ok(())
    }
    fn poll_timeout(&mut self) -> Option<Self::Time> {
        None
    }
}
impl Interceptor for Marker {
    fn bind_local_stream(&mut self, _: &StreamInfo) {}
    fn unbind_local_stream(&mut self, _: &StreamInfo) {}
    fn bind_remote_stream(&mut self, _: &StreamInfo) {}
    fn unbind_remote_stream(&mut self, _: &StreamInfo) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtc::{interceptor::AttributedPacket, rtcp::reception_report::ReceptionReport};
    fn packet(message: Packet) -> TaggedPacket {
        TaggedPacket {
            now: Instant::now(),
            transport: rtc::shared::TransportContext::default(),
            message: AttributedPacket::new(message),
        }
    }
    fn pli() -> TaggedPacket {
        packet(Packet::Rtcp(vec![Box::new(
            PictureLossIndication::default(),
        )]))
    }
    #[test]
    fn marks_only_supported_feedback_and_preserves_packets() {
        let mut marker = Marker::new(2, CancellationToken::new());
        marker.handle_read(pli()).unwrap();
        let delivered = marker.poll_read().unwrap();
        assert!(delivered.message.has(&Attribute::DeliverToApplication));
        let Packet::Rtcp(packets) = delivered.message.packet else {
            panic!("expected RTCP")
        };
        assert_eq!(classify(packets[0].as_ref()), Some(FeedbackKind::Pli));
        marker
            .handle_read(packet(Packet::Rtcp(Vec::new())))
            .unwrap();
        assert!(
            !marker
                .poll_read()
                .unwrap()
                .message
                .has(&Attribute::DeliverToApplication)
        );
        marker.handle_write(pli()).unwrap();
        assert!(
            !marker
                .poll_write()
                .unwrap()
                .message
                .has(&Attribute::DeliverToApplication)
        );
    }
    #[test]
    fn overflow_fails_without_dropping_admitted_packets() {
        let mut marker = Marker::new(1, CancellationToken::new());
        marker.handle_read(pli()).unwrap();
        assert!(matches!(
            marker.handle_read(pli()),
            Err(rtc::shared::error::Error::ErrBufferFull)
        ));
        assert!(marker.cancel.is_cancelled());
        assert!(marker.poll_read().is_some());
        assert!(marker.poll_read().is_none());
        marker.handle_write(pli()).unwrap();
        assert!(marker.handle_write(pli()).is_err());
        assert!(marker.poll_write().is_some());
        let oversized = packet(Packet::Rtcp(
            (0..=MAX_BLOCKS)
                .map(|_| Box::new(PictureLossIndication::default()) as Box<dyn rtc::rtcp::Packet>)
                .collect(),
        ));
        assert!(marker.handle_read(oversized).is_err());
    }
    #[test]
    fn parses_nack_signed_loss_and_receiver_estimates() {
        use rtc::rtcp::transport_feedbacks::transport_layer_nack::NackPair;
        let nack = TransportLayerNack {
            nacks: vec![NackPair {
                packet_id: 10,
                lost_packets: 3,
            }],
            ..Default::default()
        };
        assert_eq!(
            classify(&nack),
            Some(FeedbackKind::Nack { lost_packets: 3 })
        );
        let report = ReceiverReport {
            reports: vec![ReceptionReport {
                ssrc: 42,
                fraction_lost: 64,
                total_lost: 0x00ff_ffff,
                jitter: 900,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(matches!(
            classify(&report),
            Some(FeedbackKind::ReceiverReport {
                media_ssrc: 42,
                fraction_lost: 64,
                cumulative_lost: -1,
                jitter_ticks: 900,
                ..
            })
        ));
        let mut remb = ReceiverEstimatedMaximumBitrate {
            bitrate: 128_000.0,
            ..Default::default()
        };
        assert_eq!(
            classify(&remb),
            Some(FeedbackKind::Remb {
                bits_per_second: 128_000
            })
        );
        remb.bitrate = f32::NAN;
        assert_eq!(classify(&remb), None);
        assert_eq!(classify(&ReceiverReport::default()), None);
        assert_eq!(classify(&FullIntraRequest::default()), None);
    }
    #[test]
    fn filters_feedback_by_viewer_track_ssrc() {
        let report = ReceiverReport {
            reports: vec![
                ReceptionReport {
                    ssrc: 1,
                    fraction_lost: 200,
                    ..Default::default()
                },
                ReceptionReport {
                    ssrc: 2,
                    fraction_lost: 10,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert!(matches!(
            classify_for(&report, 2),
            Some(FeedbackKind::ReceiverReport {
                media_ssrc: 2,
                fraction_lost: 10,
                ..
            })
        ));
        assert_eq!(classify_for(&report, 3), None);
        let pli = PictureLossIndication {
            media_ssrc: 2,
            ..Default::default()
        };
        assert_eq!(classify_for(&pli, 1), None);
        assert_eq!(classify_for(&pli, 2), Some(FeedbackKind::Pli));
        let remb = ReceiverEstimatedMaximumBitrate {
            bitrate: 1000.0,
            ssrcs: vec![2],
            ..Default::default()
        };
        assert_eq!(classify_for(&remb, 1), None);
        assert_eq!(
            classify_for(&remb, 2),
            Some(FeedbackKind::Remb {
                bits_per_second: 1000
            })
        );
    }
    #[test]
    fn validates_registry_admission_and_native_nack_processing() {
        assert!(registry(&mut MediaEngine::default(), 0, CancellationToken::new()).is_err());
        assert!(registry(&mut MediaEngine::default(), 4097, CancellationToken::new()).is_err());
        let registry = registry(&mut MediaEngine::default(), 4, CancellationToken::new()).unwrap();
        assert!(
            registry
                .slots()
                .iter()
                .any(|(slot, _)| *slot == Slot::NackResponder)
        );
        assert!(
            registry
                .slots()
                .iter()
                .any(|(slot, _)| *slot == Slot::Custom(1_000))
        );
    }
}
