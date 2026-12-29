// From <https://web.archive.org/web/20050404125022/http://www.networkchemistry.com/support/appnotes/an001_tzsp.html>

use futures::StreamExt;
use socket2::{Domain, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::codec::BytesCodec;
use tracing::{debug, info, trace, warn};

use crate::capture::{BoxError, CaptureError, Packet, PacketSource, PacketStream};

/// The only version of TZSP that exists
const VERSION: u8 = 0x01;

/// How much mirrored traffic the listener holds while the capture is busy decoding a packet.
///
/// UDP has no flow control, so whatever does not fit in the socket's buffer is dropped without the
/// capture ever hearing of it, and one dropped datagram is a KCP segment the rest of the connection
/// waits on forever. A login floods the connection with megabytes of commands, and the biggest of
/// them takes a while to read, so the buffer is sized to let that burst wait rather than be lost.
const RECEIVE_BUFFER: usize = 8 * 1024 * 1024;

/// How many packets the reader holds while the capture is decoding one, on top of what the socket
/// holds. The reader only sorts frames into packets, so it keeps draining the socket as fast as it
/// can; this is where the burst waits while a large command is being turned into exporter state.
const QUEUE: usize = 2048;

/// The command byte's high nibble is the flags, two of which say what follows the header
const NO_TAGGED_FIELDS: u8 = 0x80;
const NO_PACKET_DATA: u8 = 0x40;

/// Tags that carry neither a length nor a value
const TAG_PAD: u8 = 0;
const TAG_END: u8 = 1;

pub struct TzspSocket {
    listen_address: String,
    port: u16,
}

impl TzspSocket {
    pub(crate) fn new(listen_address: String, port: u16) -> Self {
        TzspSocket { listen_address, port }
    }
}

impl PacketSource for TzspSocket {
    fn open(self: Box<Self>) -> crate::capture::Result<PacketStream> {
        let socket = listen(&self.listen_address, self.port)?;
        info!(addr = %socket.local_addr().map_err(CaptureError::device)?, "bound the TZSP listener");

        // Frames are read on a task of their own: decoding the packet one carries takes a while, and
        // while that happens somebody has to keep taking traffic out of the kernel's queue. The
        // queue is bounded, so a capture that falls behind far enough slows the reader down rather
        // than filling memory, and what the kernel drops is what its buffer can't hold.
        let (frames, packets) = mpsc::channel(QUEUE);

        tokio::spawn(async move {
            let mut received = tokio_util::udp::UdpFramed::new(socket, BytesCodec::new());
            let mut unreadable: Option<String> = None;

            while let Some(frame) = received.next().await {
                let packet = match frame {
                    Err(e) => Err(CaptureError::Capture(Box::new(e))),
                    Ok((bytes, from)) => {
                        trace!(from = %from, bytes = bytes.len(), "received a TZSP frame");
                        match packet_in(&bytes) {
                            Ok(packet) => Ok(packet),
                            Err(e) => {
                                // Mirrored traffic carries frames that aren't TZSP at all. They are
                                // not the listener failing, so they are ignored and the capture
                                // carries on. Only the first frame of a kind is worth a warning
                                let reason = e.to_string();
                                if unreadable.as_ref() == Some(&reason) {
                                    debug!(%reason, "still reading frames that aren't TZSP");
                                } else {
                                    warn!(from = %from, %reason, "a frame the mirroring sent could not be read");
                                    unreadable = Some(reason);
                                }
                                continue;
                            }
                        }
                    }
                };

                let sent = match packet {
                    Ok(Some(packet)) => {
                        trace!(bytes = packet.data.len(), "the TZSP frame carried packet data");
                        frames.send(Ok(packet)).await
                    }
                    Ok(None) => {
                        trace!("the TZSP frame carried no packet data");
                        continue;
                    }
                    Err(e) => frames.send(Err(e)).await,
                };

                if sent.is_err() {
                    // Nobody is reading anymore
                    break;
                }
            }
        });

        Ok(ReceiverStream::new(packets).boxed())
    }
}

/// The packet data a received frame carries, or why the frame couldn't be read. A frame carrying no
/// packet data is not an error: the mirroring sends those alongside the traffic.
fn packet_in(bytes: &[u8]) -> crate::capture::Result<Option<Packet>> {
    let frame = Frame::from_bytes(bytes).map_err(CaptureError::Capture)?;
    Ok(frame.packet_data.map(|data| Packet {
        source_id: 0,
        data: data.into(),
    }))
}

/// Opens the listening socket, holding [`RECEIVE_BUFFER`] of traffic in it from the start.
///
/// tokio's `UdpSocket` has no way to set that, so the socket is made with `socket2`, sized before it
/// is bound (that is when the system decides how much room the queue gets), and handed over. What the
/// system agreed to is reported: it caps a socket's receive buffer at its own `rmem_max`.
fn listen(listen_address: &str, port: u16) -> crate::capture::Result<UdpSocket> {
    use std::net::ToSocketAddrs;

    let address = (listen_address, port)
        .to_socket_addrs()
        .map_err(CaptureError::device)?
        .next()
        .ok_or_else(|| CaptureError::device(std::io::Error::from(std::io::ErrorKind::InvalidInput)))?;

    let socket = Socket::new(Domain::for_address(address), Type::DGRAM, None).map_err(CaptureError::device)?;
    // Asking for more than the system allows isn't fatal: it keeps whatever it did give
    socket.set_recv_buffer_size(RECEIVE_BUFFER).ok();
    socket.set_nonblocking(true).map_err(CaptureError::device)?;
    socket.bind(&address.into()).map_err(CaptureError::device)?;

    let held = socket.recv_buffer_size().unwrap_or(RECEIVE_BUFFER);
    if held < RECEIVE_BUFFER {
        warn!(
            bytes = held,
            asked = RECEIVE_BUFFER,
            "the system caps what the TZSP listener holds while packets are decoded"
        );
    } else {
        debug!(bytes = held, "the TZSP listener holds traffic while packets are decoded");
    }

    UdpSocket::from_std(std::net::UdpSocket::from(socket)).map_err(CaptureError::device)
}

/// A received TZSP frame, decoded only as far as it takes to reach the packet data inside it
#[derive(Debug, Clone)]
pub struct Frame<'a> {
    pub packet_data: Option<&'a [u8]>,
}

impl<'a> Frame<'a> {
    /// Reads the version and the command byte, whose flags say which sections follow, and skips
    /// over everything that isn't the packet data itself:
    ///
    /// - encapsulation for packet frames and mode for the others, 16 bits either way and never
    ///   the data, so which one it is doesn't matter here
    /// - the tagged fields, walked as tag-length-value tuples only to find where they end
    ///
    /// Whatever is left is then the packet data, unless the flags say the frame carries none.
    fn parse(input: &'a [u8]) -> Result<Self, &'static str> {
        // The version byte says this is TZSP at all
        let Some((version, input)) = input.split_first() else {
            return Err("the frame is empty");
        };
        if *version != VERSION {
            return Err("the frame has a version that isn't TZSP");
        }

        // The command byte's flags say what follows the header
        let Some((&command, input)) = input.split_first() else {
            return Err("the frame has no command byte");
        };

        // encapsulation for packet frames and mode for the others, 16 bits either way and never
        // the data, so which one it is doesn't matter here
        let input = input.get(2..).ok_or("the frame has no room for the encapsulation")?;

        let mut input = input;
        if command & NO_TAGGED_FIELDS == 0 {
            input = skip_tagged_fields(input)?;
        }

        // A frame ends where its packet data ends, so nothing is left over either way
        Ok(Self {
            packet_data: (command & NO_PACKET_DATA == 0).then_some(input),
        })
    }

    pub fn from_bytes(pkt: &'a [u8]) -> Result<Self, BoxError> {
        Self::parse(pkt).map_err(|why| BoxError::from(format!("Couldn't parse tzsp packet: {why}")))
    }
}

/// Walks the tagged fields up to their end tag and keeps none of them
fn skip_tagged_fields(mut input: &[u8]) -> Result<&[u8], &'static str> {
    loop {
        let Some((&tag, rest)) = input.split_first() else {
            return Err("the frame ends in the middle of a tagged field");
        };
        input = rest;

        match tag {
            TAG_END => return Ok(input),
            // padding carries neither a length nor a value
            TAG_PAD => {}
            // every other tag is followed by its length, then that many bytes of value
            _ => {
                let Some((&length, rest)) = input.split_first() else {
                    return Err("a tagged field has no length");
                };
                // The value has to fit in what's left of the frame, or the field is cut off
                input = rest.get(length as usize..).ok_or("a tagged field is cut off before its value")?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A frame on the wire: the version, a command byte, ethernet encapsulation, then `rest`
    fn wire(command: u8, rest: &[u8]) -> Vec<u8> {
        let mut bytes = vec![VERSION, command, 0x00, 0x01];
        bytes.extend_from_slice(rest);
        bytes
    }

    #[test]
    fn the_data_is_what_follows_the_end_tag() {
        let payload = wire(0x00, &[TAG_END, 0xff, 0xff, 0xff]);
        let frame = Frame::from_bytes(&payload).unwrap();
        assert_eq!(frame.packet_data, Some([0xff, 0xff, 0xff].as_slice()));
    }

    #[test]
    fn an_end_tag_with_nothing_after_it_carries_empty_data() {
        let payload = wire(0x00, &[TAG_END]);
        let frame = Frame::from_bytes(&payload).unwrap();
        assert_eq!(frame.packet_data, Some([].as_slice()));
    }

    #[test]
    fn the_no_packet_data_flag_keeps_what_follows_the_header_out() {
        let payload = wire(NO_PACKET_DATA, &[TAG_END, 0xff, 0xff]);
        let frame = Frame::from_bytes(&payload).unwrap();
        assert_eq!(frame.packet_data, None);
    }

    #[test]
    fn the_no_tagged_fields_flag_starts_the_data_at_the_header() {
        let payload = wire(NO_TAGGED_FIELDS, &[0xff, 0xff, 0xff]);
        let frame = Frame::from_bytes(&payload).unwrap();
        assert_eq!(frame.packet_data, Some([0xff, 0xff, 0xff].as_slice()));
    }

    #[test]
    fn tags_that_carry_values_and_padding_are_walked_over() {
        // a signal strength tag of one byte, a pad, then the end tag
        let payload = wire(0x00, &[0x0a, 0x01, 0x2a, TAG_PAD, TAG_END, 0xde, 0xad]);
        let frame = Frame::from_bytes(&payload).unwrap();
        assert_eq!(frame.packet_data, Some([0xde, 0xad].as_slice()));
    }

    #[test]
    fn a_frame_of_another_version_is_rejected() {
        assert!(Frame::from_bytes(&[0x02, 0x00, 0x00, 0x01, TAG_END]).is_err());
    }

    #[test]
    fn a_frame_shorter_than_its_header_is_rejected() {
        assert!(Frame::from_bytes(&[VERSION, 0x00]).is_err());
    }

    #[test]
    fn a_tagged_field_cut_off_before_its_value_is_rejected() {
        assert!(Frame::from_bytes(&wire(0x00, &[0x0a, 0x02, 0x2a])).is_err());
    }
}
