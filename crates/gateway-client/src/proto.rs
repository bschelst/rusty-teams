//! The handshake with kopermail-gateway, the client half. After TLS the client sends
//! one json line (Hello), the gateway answers one json line (Reply). With Reply::Ok the
//! connection is the raw devtools pipe of the browser on the gateway: json messages
//! that end in a NUL byte, the same as --remote-debugging-pipe.

use std::fmt;
use std::io;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

/// the gateway refuses a version it does not know
pub const VERSION: u32 = 1;
pub const MAX_LINE: usize = 4096;
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// the gateway can first wait for a old browser to close and start a new one
pub const REPLY_TIMEOUT: Duration = Duration::from_secs(45);
pub const MAX_LABEL: usize = 64;
pub const MAX_USER: usize = 32;
pub const MAX_PASSWORD: usize = 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    pub v: u32,
    pub user: String,
    pub pass: String,
    /// which profile on the gateway, it keeps one per user and label
    pub label: String,
    pub headless: bool,
    pub start: String,
    /// only check the sign-in, start no browser
    #[serde(default)]
    pub probe: bool,
}

// the password never in a log line
impl fmt::Debug for Hello {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hello")
            .field("v", &self.v)
            .field("user", &self.user)
            .field("label", &self.label)
            .field("headless", &self.headless)
            .field("probe", &self.probe)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Reply {
    /// the browser runs, from here on the devtools pipe
    Ok,
    /// wrong user or password, one answer for both
    Denied,
    Locked {
        retry_secs: u64,
    },
    BadRequest {
        reason: String,
    },
    Failed {
        reason: String,
    },
}

fn reserved_on_windows(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name).to_ascii_lowercase();
    matches!(stem.as_str(), "con" | "prn" | "aux" | "nul")
        || (stem.len() == 4
            && (stem.starts_with("com") || stem.starts_with("lpt"))
            && stem.as_bytes()[3].is_ascii_digit())
}

/// The same rule as the gateway: lower case letters, digits, dot, dash, underscore.
pub fn valid_user(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_USER
        && !name.starts_with('.')
        && !name.ends_with('.')
        && !reserved_on_windows(name)
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b))
}

pub fn valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= MAX_LABEL
        && !reserved_on_windows(label)
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// One line of at most `max` bytes. Byte by byte on purpose, so the devtools data
/// after the newline stays in the stream.
pub async fn read_line<R: AsyncRead + Unpin>(r: &mut R, max: usize) -> io::Result<Vec<u8>> {
    let mut line = Vec::with_capacity(256);
    loop {
        let b = r.read_u8().await?;
        if b == b'\n' {
            return Ok(line);
        }
        if line.len() == max {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "handshake line too long",
            ));
        }
        line.push(b);
    }
}

pub async fn read_json<T, R>(r: &mut R) -> io::Result<T>
where
    T: for<'de> Deserialize<'de>,
    R: AsyncRead + Unpin,
{
    let line = read_line(r, MAX_LINE).await?;
    serde_json::from_slice(&line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

pub async fn write_json<T: Serialize, W: AsyncWrite + Unpin>(
    w: &mut W,
    value: &T,
) -> io::Result<()> {
    let mut line =
        serde_json::to_vec(value).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if line.len() > MAX_LINE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "handshake line too long",
        ));
    }
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> Hello {
        Hello {
            v: VERSION,
            user: "demo".into(),
            pass: "correct horse battery".into(),
            label: "teams".into(),
            headless: false,
            start: crate::START_URL.into(),
            probe: false,
        }
    }

    #[test]
    fn debug_never_shows_the_password() {
        let text = format!("{:?}", hello());
        assert!(!text.contains("horse"));
        assert!(text.contains("demo"));
    }

    #[test]
    fn hello_has_the_fields_the_gateway_wants() {
        let value = serde_json::to_value(hello()).unwrap();
        for key in ["v", "user", "pass", "label", "headless", "start", "probe"] {
            assert!(value.get(key).is_some(), "{key}");
        }
    }

    #[test]
    fn users_and_labels() {
        assert!(valid_user("demo.user"));
        for bad in ["", "Demo", "../x", "nul", "demo.", ".demo"] {
            assert!(!valid_user(bad), "{bad}");
        }
        assert!(!valid_label("a/b"));
        assert!(!valid_label("com1"));
    }

    #[test]
    fn reply_round_trip() {
        for r in [
            Reply::Ok,
            Reply::Denied,
            Reply::Locked { retry_secs: 60 },
            Reply::BadRequest { reason: "x".into() },
            Reply::Failed { reason: "y".into() },
        ] {
            let text = serde_json::to_string(&r).unwrap();
            assert_eq!(serde_json::from_str::<Reply>(&text).unwrap(), r);
        }
    }

    #[tokio::test]
    async fn read_line_stops_at_the_newline() {
        let mut r: &[u8] = b"{\"status\":\"ok\"}\nREST";
        assert_eq!(
            read_line(&mut r, MAX_LINE).await.unwrap(),
            b"{\"status\":\"ok\"}"
        );
        assert_eq!(r, b"REST");
        let long = vec![b'a'; MAX_LINE + 10];
        assert!(read_line(&mut long.as_slice(), MAX_LINE).await.is_err());
    }
}
