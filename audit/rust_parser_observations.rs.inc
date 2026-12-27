#[cfg(test)]
mod audit_parser_observations {
    use super::Connection;
    use crate::Statistics;
    use std::sync::Arc;
    #[test]
    fn audit_parser_observations() {
        let cases: &[(&str, &[u8])] = &[
            ("incomplete_trailer", b"MSG foo 1 1\r\nx"),
            ("malformed_trailer", b"MSG foo 1 1\r\nxZZ\r\n"),
            ("tabs", b"MSG foo\t1\t1\r\nx\r\n"),
            ("surplus_args", b"MSG foo 1 reply 1 surplus\r\nx\r\n"),
            ("lowercase_ping", b"ping\r\n"),
        ];
        for (name, bytes) in cases {
            let (stream, _peer) = tokio::io::duplex(128);
            let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));
            connection.read_buf.extend_from_slice(bytes);
            println!("audit {name}: {:?}", connection.try_read_op());
        }
    }
}
