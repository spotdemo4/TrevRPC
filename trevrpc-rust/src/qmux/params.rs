//! `QMux` transport parameters: the `QX_TRANSPORT_PARAMETERS` frame (draft-ietf-quic-qmux-02 section
//! 5.2).

use std::collections::HashSet;
use std::time::Duration;

use bytes::{BufMut, BytesMut};

use super::error::{TransportError, TransportErrorCode};
use super::frame::{self, MAX_STREAMS_LIMIT, put_varint};
use crate::varint;

/// The `max_record_size` a peer may assume until the transport parameters say otherwise, and the
/// smallest one an endpoint may advertise.
pub const DEFAULT_MAX_RECORD_SIZE: u64 = 16_382;

/// The `max_record_size` transport parameter of draft-02.
const MAX_RECORD_SIZE: u64 = 0x0571_c594_29cd_0845;

const ORIGINAL_DESTINATION_CONNECTION_ID: u64 = 0x00;
const MAX_IDLE_TIMEOUT: u64 = 0x01;
const STATELESS_RESET_TOKEN: u64 = 0x02;
const MAX_UDP_PAYLOAD_SIZE: u64 = 0x03;
const INITIAL_MAX_DATA: u64 = 0x04;
const INITIAL_MAX_STREAM_DATA_BIDI_LOCAL: u64 = 0x05;
const INITIAL_MAX_STREAM_DATA_BIDI_REMOTE: u64 = 0x06;
const INITIAL_MAX_STREAM_DATA_UNI: u64 = 0x07;
const INITIAL_MAX_STREAMS_BIDI: u64 = 0x08;
const INITIAL_MAX_STREAMS_UNI: u64 = 0x09;
const ACK_DELAY_EXPONENT: u64 = 0x0a;
const MAX_ACK_DELAY: u64 = 0x0b;
const DISABLE_ACTIVE_MIGRATION: u64 = 0x0c;
const PREFERRED_ADDRESS: u64 = 0x0d;
const ACTIVE_CONNECTION_ID_LIMIT: u64 = 0x0e;
const INITIAL_SOURCE_CONNECTION_ID: u64 = 0x0f;
const RETRY_SOURCE_CONNECTION_ID: u64 = 0x10;
const MAX_DATAGRAM_FRAME_SIZE: u64 = 0x20;

/// The transport parameters an endpoint advertises. A zero field is left out of the frame, so it
/// takes the protocol default: no credit, no streams and no datagrams.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Parameters {
    /// Closes a session after this long without a record in either direction. Zero disables it.
    pub max_idle_timeout: Duration,
    /// The connection-level receive window.
    pub initial_max_data: u64,
    /// The receive window of the streams the advertising endpoint opens.
    pub initial_max_stream_data_bidi_local: u64,
    /// The receive window of the streams its peer opens.
    pub initial_max_stream_data_bidi_remote: u64,
    /// The receive window of the unidirectional streams its peer opens.
    pub initial_max_stream_data_uni: u64,
    /// How many bidirectional streams its peer may open at once.
    pub initial_max_streams_bidi: u64,
    /// How many unidirectional streams its peer may open at once.
    pub initial_max_streams_uni: u64,
    /// The largest DATAGRAM frame it accepts (RFC 9221); zero refuses datagrams.
    pub max_datagram_frame_size: u64,
    /// The largest record it accepts. Zero means [`DEFAULT_MAX_RECORD_SIZE`].
    pub max_record_size: u64,
}

impl Parameters {
    /// The largest record the advertising endpoint accepts.
    #[must_use]
    pub const fn record_size(&self) -> u64 {
        if self.max_record_size == 0 {
            DEFAULT_MAX_RECORD_SIZE
        } else {
            self.max_record_size
        }
    }

    /// Appends the `QX_TRANSPORT_PARAMETERS` frame that advertises these parameters.
    pub fn encode(&self, buf: &mut BytesMut) {
        let mut body = BytesMut::new();
        let mut integer = |id: u64, value: u64| {
            if value == 0 {
                return;
            }
            put_varint(&mut body, id);
            put_varint(
                &mut body,
                u64::try_from(varint::encoded_len(value)).unwrap_or(8),
            );
            put_varint(&mut body, value);
        };
        integer(
            MAX_IDLE_TIMEOUT,
            u64::try_from(self.max_idle_timeout.as_millis()).unwrap_or(varint::MAX),
        );
        integer(INITIAL_MAX_DATA, self.initial_max_data);
        integer(
            INITIAL_MAX_STREAM_DATA_BIDI_LOCAL,
            self.initial_max_stream_data_bidi_local,
        );
        integer(
            INITIAL_MAX_STREAM_DATA_BIDI_REMOTE,
            self.initial_max_stream_data_bidi_remote,
        );
        integer(
            INITIAL_MAX_STREAM_DATA_UNI,
            self.initial_max_stream_data_uni,
        );
        integer(INITIAL_MAX_STREAMS_BIDI, self.initial_max_streams_bidi);
        integer(INITIAL_MAX_STREAMS_UNI, self.initial_max_streams_uni);
        integer(MAX_DATAGRAM_FRAME_SIZE, self.max_datagram_frame_size);
        integer(MAX_RECORD_SIZE, self.record_size());

        put_varint(buf, frame::TRANSPORT_PARAMETERS);
        put_varint(buf, u64::try_from(body.len()).unwrap_or(u64::MAX));
        buf.put_slice(&body);
    }

    /// Decodes the body of a peer's `QX_TRANSPORT_PARAMETERS` frame. Parameters that only make
    /// sense over QUIC packets are refused, and unknown ones are ignored.
    pub fn decode(mut body: &[u8]) -> Result<Self, TransportError> {
        let error = |reason: String| {
            TransportError::new(
                TransportErrorCode::TRANSPORT_PARAMETER_ERROR,
                frame::TRANSPORT_PARAMETERS,
                reason,
            )
        };
        let mut params = Self {
            max_record_size: DEFAULT_MAX_RECORD_SIZE,
            ..Self::default()
        };
        let mut seen = HashSet::new();
        while !body.is_empty() {
            let (id, len) = varint::decode(body)
                .ok_or_else(|| error("truncated transport parameter ID".into()))?;
            let rest = body.get(len..).unwrap_or_default();
            let (value_len, len) = varint::decode(rest)
                .ok_or_else(|| error(format!("truncated transport parameter 0x{id:x}")))?;
            let value_end = usize::try_from(value_len)
                .ok()
                .and_then(|value_len| len.checked_add(value_len))
                .filter(|end| *end <= rest.len())
                .ok_or_else(|| error(format!("truncated transport parameter 0x{id:x}")))?;
            let value = rest.get(len..value_end).unwrap_or_default();
            body = rest.get(value_end..).unwrap_or_default();
            if !seen.insert(id) {
                return Err(error(format!("duplicate transport parameter 0x{id:x}")));
            }

            let field = match id {
                ORIGINAL_DESTINATION_CONNECTION_ID
                | STATELESS_RESET_TOKEN
                | MAX_UDP_PAYLOAD_SIZE
                | ACK_DELAY_EXPONENT
                | MAX_ACK_DELAY
                | DISABLE_ACTIVE_MIGRATION
                | PREFERRED_ADDRESS
                | ACTIVE_CONNECTION_ID_LIMIT
                | INITIAL_SOURCE_CONNECTION_ID
                | RETRY_SOURCE_CONNECTION_ID => {
                    return Err(error(format!(
                        "transport parameter 0x{id:x} is not allowed in QMux"
                    )));
                }
                MAX_IDLE_TIMEOUT => None,
                INITIAL_MAX_DATA => Some(&mut params.initial_max_data),
                INITIAL_MAX_STREAM_DATA_BIDI_LOCAL => {
                    Some(&mut params.initial_max_stream_data_bidi_local)
                }
                INITIAL_MAX_STREAM_DATA_BIDI_REMOTE => {
                    Some(&mut params.initial_max_stream_data_bidi_remote)
                }
                INITIAL_MAX_STREAM_DATA_UNI => Some(&mut params.initial_max_stream_data_uni),
                INITIAL_MAX_STREAMS_BIDI => Some(&mut params.initial_max_streams_bidi),
                INITIAL_MAX_STREAMS_UNI => Some(&mut params.initial_max_streams_uni),
                MAX_DATAGRAM_FRAME_SIZE => Some(&mut params.max_datagram_frame_size),
                MAX_RECORD_SIZE => Some(&mut params.max_record_size),
                _ => continue,
            };
            let parsed = varint::decode(value)
                .filter(|(_, len)| *len == value.len())
                .map(|(parsed, _)| parsed)
                .ok_or_else(|| error(format!("malformed transport parameter 0x{id:x}")))?;
            match field {
                Some(field) => *field = parsed,
                None => params.max_idle_timeout = Duration::from_millis(parsed),
            }
        }
        if params.max_record_size < DEFAULT_MAX_RECORD_SIZE {
            return Err(error(format!(
                "max_record_size {} is below {DEFAULT_MAX_RECORD_SIZE}",
                params.max_record_size
            )));
        }
        if params.initial_max_streams_bidi > MAX_STREAMS_LIMIT {
            return Err(error(format!(
                "initial_max_streams_bidi {} exceeds 2^60",
                params.initial_max_streams_bidi
            )));
        }
        if params.initial_max_streams_uni > MAX_STREAMS_LIMIT {
            return Err(error(format!(
                "initial_max_streams_uni {} exceeds 2^60",
                params.initial_max_streams_uni
            )));
        }
        Ok(params)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::qmux::frame::tests::{golden, vector};
    use crate::qmux::frame::{Frame, Parser};

    fn body(bytes: &[u8]) -> Bytes {
        let mut parser = Parser::new(Bytes::copy_from_slice(bytes));
        let Ok((_, Frame::TransportParameters(body))) = parser.next_frame() else {
            panic!("a QX_TRANSPORT_PARAMETERS frame");
        };
        assert!(!parser.has_more());
        body
    }

    #[test]
    fn parameters_match_the_golden_vectors() {
        let server = Parameters {
            max_idle_timeout: Duration::from_secs(30),
            initial_max_data: 16_777_216,
            initial_max_stream_data_bidi_remote: 4_194_308,
            initial_max_streams_bidi: 65,
            max_record_size: 65_536,
            ..Parameters::default()
        };
        let client = Parameters {
            initial_max_data: 4_194_308,
            initial_max_stream_data_bidi_local: 4_194_308,
            max_record_size: 65_536,
            ..Parameters::default()
        };
        for (name, params) in [("params.server", server), ("params.client", client)] {
            let mut buf = BytesMut::new();
            params.encode(&mut buf);
            assert_eq!(buf.to_vec(), vector(name), "{name} encoding");
            assert_eq!(
                Parameters::decode(&body(&vector(name))),
                Ok(params),
                "{name} decoding"
            );
        }
    }

    #[test]
    fn invalid_parameters_are_rejected() {
        let mut checked = 0;
        for (name, bytes) in golden() {
            if name.starts_with("invalid.transport_parameter.") {
                let error = Parameters::decode(&body(&bytes)).expect_err(name);
                assert_eq!(
                    error.code,
                    TransportErrorCode::TRANSPORT_PARAMETER_ERROR,
                    "{name}"
                );
                checked += 1;
            }
        }
        assert!(checked > 0);
    }

    #[test]
    fn unknown_parameters_are_ignored_and_defaults_apply() {
        // An unknown ID (0x40 0x00 = 0x4000 two-byte) of one byte.
        let params = Parameters::decode(&[0x40, 0x40, 0x01, 0x07]).expect("decodes");
        assert_eq!(
            params,
            Parameters {
                max_record_size: DEFAULT_MAX_RECORD_SIZE,
                ..Parameters::default()
            }
        );
    }

    #[test]
    fn a_malformed_value_is_rejected() {
        // initial_max_data with a two-byte value holding a one-byte varint and a stray byte.
        let error = Parameters::decode(&[0x04, 0x02, 0x01, 0x00]).expect_err("malformed");
        assert_eq!(error.code, TransportErrorCode::TRANSPORT_PARAMETER_ERROR);
    }
}
