#[cfg(test)]
mod audit_reference_contracts {
    use super::{Connection, ServerOp};
    use crate::Statistics;
    use std::{io, sync::Arc};

    fn parse(bytes: &[u8]) -> Result<Option<ServerOp>, io::Error> {
        let (stream, _peer) = tokio::io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));
        connection.read_buf.extend_from_slice(bytes);
        connection.try_read_op()
    }

    #[test]
    fn lowercase_ping_is_a_valid_operation() {
        assert!(matches!(parse(b"ping\r\n"), Ok(Some(ServerOp::Ping))));
    }

    #[test]
    fn tabs_are_valid_msg_field_delimiters() {
        assert!(matches!(parse(b"MSG foo\t1\t1\r\nx\r\n"),
            Ok(Some(ServerOp::Message { sid: 1, payload, .. })) if payload.as_ref() == b"x"));
    }

    #[test]
    fn malformed_payload_trailer_is_rejected() {
        assert!(parse(b"MSG foo 1 1\r\nxZZ\r\n").is_err());
    }

    #[test]
    fn incomplete_payload_trailer_waits_for_more_bytes() {
        assert!(matches!(parse(b"MSG foo 1 1\r\nx"), Ok(None)));
    }

    #[test]
    fn surplus_msg_fields_are_rejected() {
        assert!(parse(b"MSG foo 1 reply 1 surplus\r\nx\r\n").is_err());
    }
}
