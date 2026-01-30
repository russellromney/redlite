use std::io;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

pub struct RespReader<R> {
    reader: BufReader<R>,
}

impl<R: AsyncReadExt + Unpin> RespReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader: BufReader::new(reader),
        }
    }

    /// Read a Redis command (array of bulk strings or inline command).
    /// Supports both RESP protocol (starting with `*`) and inline commands
    /// (plain text separated by spaces, used by telnet/nc/redis-cli).
    pub async fn read_command(&mut self) -> io::Result<Option<Vec<Vec<u8>>>> {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).await?;
        if n == 0 {
            return Ok(None); // EOF
        }

        if line.starts_with('*') {
            // RESP protocol: parse as array of bulk strings
            let count: usize = line[1..]
                .trim()
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid array length"))?;

            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                let arg = self.read_bulk_string().await?;
                args.push(arg);
            }

            Ok(Some(args))
        } else {
            // Inline command: split by whitespace, supporting quoted strings
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return Ok(Some(vec![]));
            }
            let args = parse_inline_command(trimmed);
            if args.is_empty() {
                return Ok(Some(vec![]));
            }
            Ok(Some(args))
        }
    }

    async fn read_bulk_string(&mut self) -> io::Result<Vec<u8>> {
        let mut line = String::new();
        self.reader.read_line(&mut line).await?;

        if !line.starts_with('$') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected bulk string",
            ));
        }

        let len: i64 = line[1..].trim().parse().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid bulk string length")
        })?;

        if len == -1 {
            return Ok(vec![]); // Null bulk string
        }

        let len = len as usize;
        let mut data = vec![0u8; len + 2]; // +2 for \r\n
        self.reader.read_exact(&mut data).await?;

        data.truncate(len); // Remove \r\n
        Ok(data)
    }
}

/// Parse an inline Redis command string into arguments.
/// Supports double-quoted and single-quoted strings.
fn parse_inline_command(input: &str) -> Vec<Vec<u8>> {
    let mut args = Vec::new();
    let bytes = input.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        // Skip whitespace
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }

        if bytes[i] == b'"' {
            // Double-quoted string
            i += 1;
            let mut arg = Vec::new();
            while i < bytes.len() && bytes[i] != b'"' {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    i += 1;
                    match bytes[i] {
                        b'n' => arg.push(b'\n'),
                        b'r' => arg.push(b'\r'),
                        b't' => arg.push(b'\t'),
                        b'"' => arg.push(b'"'),
                        b'\\' => arg.push(b'\\'),
                        other => {
                            arg.push(b'\\');
                            arg.push(other);
                        }
                    }
                } else {
                    arg.push(bytes[i]);
                }
                i += 1;
            }
            if i < bytes.len() {
                i += 1; // Skip closing quote
            }
            args.push(arg);
        } else if bytes[i] == b'\'' {
            // Single-quoted string (literal, no escapes)
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != b'\'' {
                i += 1;
            }
            args.push(bytes[start..i].to_vec());
            if i < bytes.len() {
                i += 1; // Skip closing quote
            }
        } else {
            // Unquoted token
            let start = i;
            while i < bytes.len() && bytes[i] != b' ' {
                i += 1;
            }
            args.push(bytes[start..i].to_vec());
        }
    }

    args
}
