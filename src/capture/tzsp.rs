// From <https://web.archive.org/web/20050404125022/http://www.networkchemistry.com/support/appnotes/an001_tzsp.html>

use futures::{StreamExt, TryStreamExt};
use nom::{Finish, IResult, Parser, bytes::complete::{tag, take}, number};
use socket2::{Domain, Socket, Type};
use tokio::net::UdpSocket;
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

/// The command byte's high nibble is the flags, two of which say what follows the header
const NO_TAGGED_FIELDS: u8 = 0x80;
const NO_PACKET_DATA: u8 = 0x40;

/// Tags that carry neither a length nor a value
const TAG_PAD: u8 = 0;
const TAG_END: u8 = 1;

pub struct TZSPSocket {
    listen_address: String,
    port: u16,
}

impl TZSPSocket {
    pub(crate) fn new(listen_address: String, port: u16) -> Self {
        TZSPSocket { listen_address, port }
    }
}

impl PacketSource for TZSPSocket {
    fn open(self: Box<Self>) -> crate::capture::Result<PacketStream> {
        Ok(futures::stream::once(async move {
            let socket = match listen(&self.listen_address, self.port) {
                Ok(s) => s,
                Err(err) => return futures::stream::once(async { Err(err) }).boxed(),
            };
            info!(addr = %socket.local_addr().unwrap(), "bound the TZSP listener");
            tokio_util::udp::UdpFramed::new(socket, BytesCodec::new())
                .boxed()
                .map_err(CaptureError::device)
                .try_filter_map(async |(bytes, addr)| {
                    trace!(from = %addr, bytes = bytes.len(), "received a TZSP frame");
                    let frame = match Frame::from_bytes(&bytes) {
                        Ok(frame) => frame,
                        Err(e) => return Err(CaptureError::Capture(e)),
                    };
                    match frame.packet_data {
                        Some(data) => {
                            trace!(from = %addr, bytes = data.len(), "the TZSP frame carried packet data");
                            Ok(Some(Packet {
                                source_id: 0,
                                data: data.into(),
                            }))
                        }
                        None => {
                            trace!(from = %addr, "the TZSP frame carried no packet data");
                            Ok(None)
                        }
                    }
                })
                .boxed()
        })
        .flatten()
        .boxed())
    }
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
        warn!(bytes = held, asked = RECEIVE_BUFFER, "the system caps what the TZSP listener holds while packets are decoded");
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
    fn parse(input: &'a [u8]) -> IResult<&'a [u8], Self> {
        let (input, _) = tag([VERSION].as_slice()).parse(input)?;
        let (input, command) = number::u8().parse(input)?;

        // encapsulation or mode
        let (input, _) = take(2usize).parse(input)?;

        let mut input = input;
        if command & NO_TAGGED_FIELDS == 0 {
            input = skip_tagged_fields(input)?.0;
        }

        // A frame ends where its packet data ends, so nothing is left over either way
        Ok((&[], Self { packet_data: (command & NO_PACKET_DATA == 0).then_some(input) }))
    }

    pub fn from_bytes(pkt: &'a [u8]) -> Result<Self, BoxError> {
        let (_, frame) = Self::parse(pkt)
            .finish()
            .map_err(|e| BoxError::from(format!("Couldn't parse tzsp packet: {:?}", e.code)))?;
        Ok(frame)
    }
}

/// Walks the tagged fields up to their end tag and keeps none of them
fn skip_tagged_fields(mut input: &[u8]) -> IResult<&[u8], ()> {
    loop {
        let (next, tag) = number::u8().parse(input)?;
        input = next;
        match tag {
            TAG_END => return Ok((input, ())),
            // padding carries neither a length nor a value
            TAG_PAD => {}
            // every other tag is followed by its length, then that many bytes of value
            _ => {
                let (next, length) = number::u8().parse(input)?;
                let (next, _) = take(length).parse(next)?;
                input = next;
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
