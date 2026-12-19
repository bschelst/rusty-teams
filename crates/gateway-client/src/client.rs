//! Connect to the gateway, sign in, and get the devtools pipe of the browser there.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::pin::{PinnedCert, parse_fingerprint};
use crate::proto::{self, HANDSHAKE_TIMEOUT, Hello, REPLY_TIMEOUT, Reply};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// tries when the gateway is not there yet (the vm still boots), 2 s then 4 s between
const TRIES: u32 = 3;

/// The next hello asks the sign-in window. The gateway app shows its "Microsoft wants a
/// sign-in" notification on every hello with a window, also when teams was signed in,
/// so only when the phone page really is on the microsoft sign-in.
static SIGN_IN_WINDOW: AtomicBool = AtomicBool::new(false);

pub fn want_sign_in_window(on: bool) {
    let was = SIGN_IN_WINDOW.swap(on, Ordering::Relaxed);
    if was != on {
        log::info!(
            "gateway: next connect {}",
            if on { "with sign-in window" } else { "hidden" }
        );
    }
}

/// A password that never ends up in a log line.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// Where the sign-in browser runs when it is not on this machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayTarget {
    /// host:port of kopermail-gateway
    pub address: String,
    /// sha-256 of its certificate, as the gateway shows it
    pub fingerprint: String,
    pub user: String,
    pub password: Secret,
}

/// What a failed connect means for the user. Only `Unreachable` is worth a retry.
#[derive(Debug, thiserror::Error)]
pub enum GatewayError {
    #[error(
        "Cannot reach the gateway at {0}. Is the machine on and kopermail-gateway started? ({1})"
    )]
    Unreachable(String, String),
    #[error("The gateway at {0} has another certificate than the fingerprint in the settings")]
    WrongCertificate(String),
    #[error("The gateway refused the sign-in: wrong user name or password")]
    Denied,
    #[error("The gateway is locked after too many wrong passwords. Try again in {}", minutes(*.0))]
    Locked(u64),
    #[error("Gateway: {0}")]
    Refused(String),
}

fn minutes(n: u64) -> String {
    if n == 1 {
        "1 minute".into()
    } else {
        format!("{n} minutes")
    }
}

/// The devtools pipe: the TLS stream after the handshake, or a plain stream in tests.
pub trait Pipe: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Pipe for T {}

fn tls_config(fingerprint: &str) -> Result<rustls::ClientConfig, GatewayError> {
    let want = parse_fingerprint(fingerprint).ok_or_else(|| {
        GatewayError::Refused("the gateway fingerprint in the settings is not valid".into())
    })?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = Arc::new(PinnedCert::new(want, provider.clone()));
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| GatewayError::Refused(e.to_string()))?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    Ok(config)
}

/// The host part of host:port, also for [v6]:port.
fn host_of(address: &str) -> &str {
    if let Some(rest) = address.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    address.rsplit_once(':').map_or(address, |(h, _)| h)
}

async fn open(target: &GatewayTarget) -> Result<TlsStream<TcpStream>, GatewayError> {
    if target.password.expose().is_empty() {
        return Err(GatewayError::Refused(
            "no password saved for the gateway".into(),
        ));
    }
    if !proto::valid_user(&target.user) {
        return Err(GatewayError::Refused(
            "the gateway user name is not valid".into(),
        ));
    }
    let config = tls_config(&target.fingerprint)?;
    let name = ServerName::try_from(host_of(&target.address).to_owned())
        .map_err(|_| GatewayError::Refused("the gateway address is not valid".into()))?;
    let unreachable = |e: String| GatewayError::Unreachable(target.address.clone(), e);

    let tcp = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&target.address))
        .await
        .map_err(|_| unreachable("no answer".into()))?
        .map_err(|e| unreachable(e.to_string()))?;
    let _ = tcp.set_nodelay(true);
    let tls = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        TlsConnector::from(Arc::new(config)).connect(name, tcp),
    )
    .await
    .map_err(|_| unreachable("TLS handshake timed out".into()))?;
    tls.map_err(|e| {
        let bad_cert = e
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<rustls::Error>())
            .is_some_and(|r| matches!(r, rustls::Error::InvalidCertificate(_)));
        if bad_cert {
            GatewayError::WrongCertificate(target.address.clone())
        } else {
            unreachable(e.to_string())
        }
    })
}

/// Send the hello, read the reply; Ok only for Reply::Ok.
pub async fn sign_in<S: Pipe>(
    stream: &mut S,
    address: &str,
    hello: &Hello,
) -> Result<(), GatewayError> {
    let unreachable = |e: String| GatewayError::Unreachable(address.to_owned(), e);
    tokio::time::timeout(HANDSHAKE_TIMEOUT, proto::write_json(stream, hello))
        .await
        .map_err(|_| unreachable("the gateway does not read".into()))?
        .map_err(|e| unreachable(e.to_string()))?;
    let reply: Reply = tokio::time::timeout(REPLY_TIMEOUT, proto::read_json(stream))
        .await
        .map_err(|_| unreachable("no answer from the gateway".into()))?
        .map_err(|e| unreachable(e.to_string()))?;
    match reply {
        Reply::Ok => Ok(()),
        Reply::Denied => Err(GatewayError::Denied),
        Reply::Locked { retry_secs } => Err(GatewayError::Locked(retry_secs.div_ceil(60))),
        Reply::BadRequest { reason } | Reply::Failed { reason } => {
            Err(GatewayError::Refused(reason))
        }
    }
}

fn hello(target: &GatewayTarget, label: &str, probe: bool) -> Hello {
    Hello {
        v: proto::VERSION,
        user: target.user.clone(),
        pass: target.password.expose().to_owned(),
        label: label.to_owned(),
        // hidden unless a sign-in is needed, see SIGN_IN_WINDOW
        headless: !SIGN_IN_WINDOW.load(Ordering::Relaxed),
        start: crate::START_URL.to_owned(),
        probe,
    }
}

/// Connect, sign in and start the browser on the gateway.
pub async fn connect(target: &GatewayTarget, label: &str) -> Result<Box<dyn Pipe>, GatewayError> {
    if !proto::valid_label(label) {
        return Err(GatewayError::Refused(format!("bad gateway label {label}")));
    }
    let mut tls = open(target).await?;
    sign_in(&mut tls, &target.address, &hello(target, label, false)).await?;
    Ok(Box::new(tls))
}

/// Only check address, certificate and password ("Test connection"), no browser starts.
pub async fn probe(target: &GatewayTarget) -> Result<(), GatewayError> {
    let mut tls = open(target).await?;
    sign_in(&mut tls, &target.address, &hello(target, "probe", true)).await
}

/// A few tries while the gateway is just not there. A wrong password or certificate
/// is never tried again, that would only run into the lockout.
pub async fn connect_with_retry(
    target: &GatewayTarget,
    label: &str,
) -> Result<Box<dyn Pipe>, GatewayError> {
    let mut wait = Duration::from_secs(2);
    let mut attempt = 1;
    loop {
        match connect(target, label).await {
            Ok(pipe) => return Ok(pipe),
            Err(e @ GatewayError::Unreachable(..)) if attempt < TRIES => {
                log::warn!("gateway try {attempt} of {TRIES}: {e}");
            }
            Err(e) => return Err(e),
        }
        tokio::time::sleep(wait).await;
        wait *= 2;
        attempt += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_of_addresses() {
        assert_eq!(host_of("192.168.122.10:9443"), "192.168.122.10");
        assert_eq!(host_of("vm.local:9443"), "vm.local");
        assert_eq!(host_of("[fe80::1]:9443"), "fe80::1");
        assert_eq!(host_of("noport"), "noport");
    }

    #[test]
    fn bad_fingerprint_is_a_clear_error() {
        assert!(tls_config("nope").is_err());
        assert!(tls_config(&"AB".repeat(32)).is_ok());
    }

    #[test]
    fn secret_stays_out_of_debug() {
        let target = GatewayTarget {
            address: "vm:9443".into(),
            fingerprint: String::new(),
            user: "demo".into(),
            password: Secret::new("correct horse"),
        };
        assert!(!format!("{target:?}").contains("horse"));
    }

    #[tokio::test]
    async fn sign_in_maps_the_replies() {
        let (mut ours, mut theirs) = tokio::io::duplex(4096);
        let target = GatewayTarget {
            address: "vm:9443".into(),
            fingerprint: String::new(),
            user: "demo".into(),
            password: Secret::new("correct horse battery"),
        };
        let server = tokio::spawn(async move {
            let got: Hello = proto::read_json(&mut theirs).await.unwrap();
            proto::write_json(&mut theirs, &Reply::Locked { retry_secs: 61 })
                .await
                .unwrap();
            got
        });
        let error = sign_in(&mut ours, "vm:9443", &hello(&target, "teams", false)).await;
        assert!(matches!(error, Err(GatewayError::Locked(2))));
        let got = server.await.unwrap();
        assert_eq!(got.label, "teams");
        assert_eq!(got.start, crate::START_URL);
    }
}
