//! Turns captured packets into exporter state.
//!
//! A [`CaptureSession`] is the single place where packets are decoded and routed to the
//! per-account exporters. It reports what happened as [`SessionEvent`]s and leaves the policy
//! (when to stop, what to show the user) to whoever drives it: the CLI or the GUI worker.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use reliquary::network::command::command_id::{PlayerLoginFinishScRsp, PlayerLoginScRsp};
use reliquary::network::command::{GameCommand, GameCommandError};
use reliquary::network::{ConnectionPacket, ConnectionPacketError, GamePacket, GameSniffer, NetworkError};
use reliquary_archiver::export::fribbels::Export;
#[cfg(feature = "metrics")]
use reliquary_archiver::metrics;
use tracing::{debug, info, trace, warn};

use crate::accounts::{Captured, MultiAccountManager, SharedManager};
use crate::capture::Packet;
use crate::merge::{MessageKey, SourceMerger};
use crate::stall::{STALL_THRESHOLD, StallChange, StallDetector};

/// Something that happened while processing a packet
#[derive(Debug, Clone)]
pub enum SessionEvent {
    ConnectionEstablished,
    Disconnected,
    /// A packet was decoded into this many game packets. Only the window shows the count
    PacketsDecoded(#[cfg_attr(not(feature = "gui"), allow(dead_code))] usize),
    /// The game finished sending its login data
    LoginFinished,
    /// The traffic can't be decrypted, which means the game version is not supported
    DecryptionKeyMissing,
    /// A packet or command could not be decoded, capturing can continue
    DecodeError,
    /// Game traffic keeps arriving but nothing decodes from it, so the capture missed data and
    /// the rest of this connection can't be read. Logging in again starts a fresh connection.
    Stalled,
    /// Commands are being decoded again after [`SessionEvent::Stalled`]
    Recovered,
    /// What the capture learned about an account
    Capture(Captured),
}

/// Decodes packets into commands for the exporters.
///
/// Every capture source gets its own sniffer. Sources often see the same traffic (several network
/// interfaces, pktmon reporting a packet once per component it passes, or pcap and pktmon capturing
/// at once), and a source that misses or mangles a packet would otherwise break decoding for all of
/// them. What the sniffers decode goes through a [`SourceMerger`], so each message reaches the
/// exporters once, from whichever source produced it first.
pub struct CaptureSession {
    sniffers: HashMap<u64, GameSniffer>,
    merger: SourceMerger,
    manager: SharedManager,
    /// Sources that sent something that isn't game traffic and are ignored from then on. Only set
    /// for captures with several sources, where dropping one leaves the others reading
    poisoned_sources: Option<HashSet<u64>>,
    /// The kinds of packet that aren't game traffic already reported, so a source mirroring a port
    /// doesn't say the same thing for every frame it sees
    ignored_kinds: HashSet<&'static str>,
    stall: StallDetector,
}

impl CaptureSession {
    /// `poison_sources` makes the session ignore a source for good once it delivers a packet
    /// that can't be parsed, which is what short-lived captures over all network interfaces want.
    /// A source that carries everything, like a TZSP listener, must not be poisoned: it would take
    /// the whole capture with it. See [`crate::capture::SourceSpec::poisons_sources`].
    pub fn new(manager: SharedManager, poison_sources: bool) -> Self {
        Self {
            sniffers: HashMap::new(),
            merger: SourceMerger::new(),
            manager,
            poisoned_sources: poison_sources.then(HashSet::new),
            ignored_kinds: HashSet::new(),
            stall: StallDetector::default(),
        }
    }

    pub async fn handle_packet(&mut self, packet: Packet) -> Vec<SessionEvent> {
        // What `/metrics` learns from this packet, when counting is built in. Its length is read
        // here, before the packet itself is moved into decoding.
        counted!(metrics::packet_read(packet.data.len()));

        let mut events = self.decode_packet(packet).await;

        // Anything that got this far was game traffic, whether or not it decoded
        if !events.is_empty() {
            let change = self.stall.traffic(Instant::now());
            push_stall_change(&mut events, change);
        }

        counted!(for event in &events {
            count_event(event);
        });

        events
    }

    /// Decodes the packet and routes its commands. Returns no events for packets that aren't game traffic.
    async fn decode_packet(&mut self, packet: Packet) -> Vec<SessionEvent> {
        let mut events = Vec::new();
        let source = packet.source_id;

        if self.poisoned_sources.as_ref().is_some_and(|sources| sources.contains(&source)) {
            // We already know that this source is poisoned, so we can skip it
            return events;
        }

        let sniffer = self.sniffers.entry(source).or_default();
        let packets = match sniffer.receive_packet(packet.data) {
            Ok(packets) => packets,
            Err(e) if !is_game_traffic(&e) => {
                // Whatever the port mirrors carries plenty of traffic that isn't the game's, and
                // that says nothing about the source, so it's skipped rather than counted or fatal
                self.ignore_packet(source, &e);
                return events;
            }
            Err(e) => {
                warn!(source, %e);
                events.push(self.network_error_event(e, source));
                return events;
            }
        };

        let now = Instant::now();
        let mut delivered = 0;
        let mut delivered_events = Vec::new();

        for packet in packets {
            let key = match &packet {
                GamePacket::Connection(ConnectionPacket::HandshakeEstablished { conv_id }) => {
                    Some(MessageKey::HandshakeEstablished { conv_id: *conv_id })
                }
                GamePacket::Connection(ConnectionPacket::Disconnected) => Some(MessageKey::Disconnected),
                GamePacket::Commands {
                    conv_id,
                    result: Ok(command),
                } => Some(MessageKey::command(*conv_id, command)),
                // Errors are this source's own, report them as they come
                GamePacket::Commands { result: Err(_), .. } | GamePacket::Connection(_) => None,
            };

            if let Some(key) = key {
                if !self.merger.accept(source, key, now) {
                    // Another source got here first
                    debug!(source, ?key, "another source delivered this message first, dropping the copy");
                    continue;
                }
                delivered += 1;
            }

            self.handle_game_packet(packet, &mut delivered_events).await;
        }

        events.push(SessionEvent::PacketsDecoded(delivered));
        events.append(&mut delivered_events);
        events
    }

    /// Says a packet isn't the game's traffic. Only the first of a kind gets a warning: a source
    /// that sees a whole port delivers these continuously, and a packet that isn't UDP says
    /// nothing about whether the source works.
    fn ignore_packet(&mut self, source: u64, error: &NetworkError) {
        let kind = match error {
            NetworkError::ConnectionPacket(ConnectionPacketError::IncorrectPorts) => "unrelated ports",
            NetworkError::ConnectionPacket(ConnectionPacketError::TransportLayerNotUdp) => "not udp",
            NetworkError::ConnectionPacket(ConnectionPacketError::TransportLayerNotPresent) => "no transport layer",
            NetworkError::ConnectionPacket(ConnectionPacketError::EtherparsePacketError(_)) => "packet too short to read",
            _ => "not game traffic",
        };

        if self.ignored_kinds.insert(kind) {
            if kind == "no transport layer" {
                warn!("this error tends to happen when using VPNs or similar programs, disable them and try again");
            }
            warn!(source, %error, kind, "ignoring packets that aren't game traffic");
        } else {
            trace!(source, %error, kind, "ignoring more packets that aren't game traffic");
        }
    }

    async fn handle_game_packet(&mut self, packet: GamePacket, events: &mut Vec<SessionEvent>) {
        match packet {
            GamePacket::Connection(ConnectionPacket::HandshakeEstablished { conv_id }) => {
                info!(conv_id, "detected connection established");

                // pcap alone misses packets on some machines that pktmon sees
                #[cfg(all(feature = "pcap", feature = "pktmon"))]
                if !crate::elevation::is_admin() {
                    info!("if it gets stuck here for longer than 10 seconds, run the archiver as administrator");
                }
                #[cfg(all(feature = "pcap", windows, not(feature = "pktmon")))]
                info!(
                    "if it gets stuck here for longer than 10 seconds, run the release from https://github.com/IceDynamix/reliquary-archiver/releases/latest as administrator"
                );

                events.push(SessionEvent::ConnectionEstablished);

                let change = self.stall.connection_established(Instant::now());
                push_stall_change(events, change);
            }
            GamePacket::Connection(ConnectionPacket::Disconnected) => {
                info!("detected connection disconnected");
                events.push(SessionEvent::Disconnected);

                let change = self.stall.disconnected();
                push_stall_change(events, change);
            }
            GamePacket::Connection(_) => {}
            GamePacket::Commands {
                conv_id,
                result: Ok(command),
            } => {
                // Any source decoding counts as progress, and only the first copy gets this far
                let change = self.stall.command_decoded(Instant::now());
                push_stall_change(events, change);

                self.handle_command(conv_id, command, events).await;
            }
            GamePacket::Commands { conv_id, result: Err(e) } => {
                warn!(conv_id, %e);
                events.push(command_error_event(&e));
            }
        }
    }

    async fn handle_command(&mut self, conv_id: u32, command: GameCommand, events: &mut Vec<SessionEvent>) {
        debug!(
            conv_id,
            command_id = command.command_id,
            name = command.get_command_name(),
            "routing a command to the exporter of this conversation"
        );

        if command.command_id == PlayerLoginScRsp {
            info!(conv_id, "detected login start");
        }

        if command.command_id == PlayerLoginFinishScRsp {
            events.push(SessionEvent::LoginFinished);
        }

        // Route command to the correct exporter
        let captured = read_command(self.manager.clone(), conv_id, command).await;
        debug!(
            conv_id,
            captured = captured.len(),
            "the exporter reported what it learned from the command"
        );
        events.extend(captured.into_iter().map(SessionEvent::Capture));
    }

    fn network_error_event(&mut self, error: NetworkError, source_id: u64) -> SessionEvent {
        match error {
            // A source that can't read the packets it delivers is of no use to this capture, but
            // dropping it is only sensible while other sources are reading as well
            NetworkError::ConnectionPacket(_) => {
                if let Some(sources) = self.poisoned_sources.as_mut() {
                    sources.insert(source_id);
                    self.sniffers.remove(&source_id);
                }

                SessionEvent::DecodeError
            }
            // Each source decodes on its own, so a KCP error only affects the source it came from
            // and the others carry on
            NetworkError::Kcp(_) => SessionEvent::DecodeError,
            NetworkError::GameCommand(e) => command_error_event(&e),
        }
    }

    /// Whether everything needed for an export of the latest account has been captured
    pub async fn is_initialized(&self) -> bool {
        with_exporters(self.manager.clone(), |manager| {
            manager.latest_exporter().is_some_and(|exporter| exporter.is_initialized())
        })
        .await
        .unwrap_or(false)
    }

    /// Export whatever has been captured for the latest account
    pub async fn export(&self) -> Option<Export> {
        with_exporters(self.manager.clone(), |manager| manager.latest_exporter()?.export()).await?
    }
}

/// Reads a command on a blocking thread, where its protobuf and the account's holdings are turned
/// into exporter state without holding up the runtime thread that reads packets. Commands still
/// reach the exporters in the order the capture read them, because the session waits for each one.
async fn read_command(manager: SharedManager, conv_id: u32, command: GameCommand) -> Vec<Captured> {
    with_exporters(manager, move |manager| manager.read_command(conv_id, command))
        .await
        .unwrap_or_default()
}

/// Runs `what` against the account's exporters on a blocking thread, where the lock can be taken
/// without an await: reading an account's holdings is heavy CPU work, and the runtime threads
/// reading packets shouldn't wait for it.
async fn with_exporters<T: Send + 'static>(
    manager: SharedManager,
    what: impl FnOnce(&mut MultiAccountManager) -> T + Send + 'static,
) -> Option<T> {
    match tokio::task::spawn_blocking(move || {
        // A panic in an exporter poisons the lock but leaves what it knew, which is what an export needs
        let mut manager = manager.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        what(&mut manager)
    })
    .await
    {
        Ok(learned) => Some(learned),
        Err(e) => {
            warn!(%e, "the thread that read the account's exporters stopped");
            None
        }
    }
}

/// Counts what the session reports for `/metrics`. Captures carry their own accounting through
/// `reliquary_archiver::export::tracking`, which counts them as it logs them, so they are not here.
#[cfg(feature = "metrics")]
fn count_event(event: &SessionEvent) {
    match event {
        SessionEvent::ConnectionEstablished => metrics::connection_established(),
        SessionEvent::Disconnected => metrics::disconnected(),
        SessionEvent::PacketsDecoded(num) => metrics::messages(*num),
        SessionEvent::LoginFinished => metrics::login_finished(),
        SessionEvent::DecryptionKeyMissing => metrics::decryption_key_missing(),
        SessionEvent::DecodeError => metrics::decode_error(),
        SessionEvent::Stalled => metrics::stalled(),
        SessionEvent::Recovered => metrics::recovered(),
        SessionEvent::Capture(_) => {}
    }
}

fn push_stall_change(events: &mut Vec<SessionEvent>, change: Option<StallChange>) {
    match change {
        Some(StallChange::Stalled) => {
            warn!(
                "game traffic is still arriving, but nothing could be decoded from it for {} seconds. The capture missed some data, \
                 so the rest of this login can't be read. Log out to the title screen and log back in to capture again.",
                STALL_THRESHOLD.as_secs()
            );
            events.push(SessionEvent::Stalled);
        }
        Some(StallChange::Recovered) => {
            info!("capture is decoding game data again");
            events.push(SessionEvent::Recovered);
        }
        None => {}
    }
}

/// Whether a packet that failed to decode can still be the game's traffic. Packets that aren't UDP,
/// aren't on the game's ports or can't be read at all are whatever else the port carried, which
/// sources that see everything deliver all the time and says nothing about the source itself.
fn is_game_traffic(error: &NetworkError) -> bool {
    !matches!(
        error,
        NetworkError::ConnectionPacket(
            ConnectionPacketError::IncorrectPorts
                | ConnectionPacketError::TransportLayerNotUdp
                | ConnectionPacketError::TransportLayerNotPresent
                | ConnectionPacketError::EtherparsePacketError(_)
        )
    )
}

fn command_error_event(error: &GameCommandError) -> SessionEvent {
    match error {
        // version is not supported, there's no point in capturing
        GameCommandError::DecryptionKeyMissing => SessionEvent::DecryptionKeyMissing,
        // HeaderTooShort/CommandTooShort are structural parse errors.
        // VersionMismatch means the client packet was likely misordered from the server packet,
        // it will be reprocessed after we receive the new session key
        _ => SessionEvent::DecodeError,
    }
}

/// Reads a recorded capture from start to end and exports the account found in it
#[cfg(feature = "gui")]
pub async fn export_from_file(replay: crate::capture::Replay) -> Option<Export> {
    use futures::StreamExt;

    let mut packets = match replay.open() {
        Ok(packets) => packets,
        Err(e) => {
            tracing::error!(%e, "could not read capture file");
            return None;
        }
    };

    let mut session = CaptureSession::new(std::sync::Arc::new(std::sync::Mutex::new(MultiAccountManager::new())), false);

    while let Some(packet) = packets.next().await {
        match packet {
            Ok(packet) => {
                session.handle_packet(packet).await;
            }
            Err(e) => warn!(%e),
        }

        if session.is_initialized().await {
            info!("finished capturing");
            break;
        }
    }

    session.export().await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An Ethernet/IPv4/UDP frame from the game server carrying `payload`
    fn server_frame(payload: &[u8]) -> Vec<u8> {
        let udp_len = 8 + payload.len() as u16;
        let ip_len = 20 + udp_len;

        let mut frame = Vec::new();
        frame.extend_from_slice(&[0; 12]); // MAC addresses
        frame.extend_from_slice(&0x0800u16.to_be_bytes()); // IPv4
        frame.extend_from_slice(&[0x45, 0]);
        frame.extend_from_slice(&ip_len.to_be_bytes());
        frame.extend_from_slice(&[0, 0, 0, 0, 64, 17, 0, 0]); // id, flags, ttl, UDP, checksum
        frame.extend_from_slice(&[10, 0, 0, 1, 10, 0, 0, 2]); // addresses
        frame.extend_from_slice(&23301u16.to_be_bytes());
        frame.extend_from_slice(&50000u16.to_be_bytes());
        frame.extend_from_slice(&udp_len.to_be_bytes());
        frame.extend_from_slice(&[0, 0]); // checksum
        frame.extend_from_slice(payload);
        frame
    }

    fn handshake_established(conv_id: u32) -> Vec<u8> {
        let mut payload = [0u8; 20];
        payload[..4].copy_from_slice(&0x145u32.to_be_bytes());
        payload[4..8].copy_from_slice(&conv_id.to_be_bytes());
        server_frame(&payload)
    }

    fn disconnected() -> Vec<u8> {
        let mut payload = [0u8; 20];
        payload[..4].copy_from_slice(&404u32.to_be_bytes());
        server_frame(&payload)
    }

    fn session() -> CaptureSession {
        CaptureSession::new(std::sync::Arc::new(std::sync::Mutex::new(MultiAccountManager::new())), false)
    }

    /// Feeds `data` to the session once per source and collects every event
    async fn from_each_source(session: &mut CaptureSession, sources: &[u64], data: &[u8]) -> Vec<SessionEvent> {
        let mut events = Vec::new();
        for &source_id in sources {
            let packet = Packet {
                source_id,
                data: data.to_vec(),
            };
            events.extend(session.handle_packet(packet).await);
        }
        events
    }

    /// How many of `events` are `event`. Captures aren't compared, these tests don't make any
    fn count(events: &[SessionEvent], event: SessionEvent) -> usize {
        let same = |e: &SessionEvent| match (e, &event) {
            (SessionEvent::PacketsDecoded(a), SessionEvent::PacketsDecoded(b)) => a == b,
            (SessionEvent::Capture(_), _) | (_, SessionEvent::Capture(_)) => false,
            (e, event) => std::mem::discriminant(e) == std::mem::discriminant(event),
        };
        events.iter().filter(|e| same(e)).count()
    }

    #[tokio::test]
    async fn the_same_handshake_from_several_sources_is_reported_once() {
        let mut session = session();

        let events = from_each_source(&mut session, &[1, 2, 3], &handshake_established(7)).await;
        assert_eq!(count(&events, SessionEvent::ConnectionEstablished), 1);
        assert_eq!(count(&events, SessionEvent::PacketsDecoded(1)), 1);
        assert_eq!(count(&events, SessionEvent::PacketsDecoded(0)), 2);

        // Each source still decodes on its own
        assert_eq!(session.sniffers.len(), 3);
    }

    #[tokio::test]
    async fn a_new_connection_is_reported_again() {
        let mut session = session();

        from_each_source(&mut session, &[1, 2], &handshake_established(7)).await;
        let events = from_each_source(&mut session, &[1, 2], &handshake_established(8)).await;
        assert_eq!(count(&events, SessionEvent::ConnectionEstablished), 1);
    }

    #[tokio::test]
    async fn the_same_disconnect_from_several_sources_is_reported_once() {
        let mut session = session();

        let events = from_each_source(&mut session, &[1, 2, 3], &disconnected()).await;
        assert_eq!(count(&events, SessionEvent::Disconnected), 1);
    }
}
