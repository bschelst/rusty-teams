//! Rusty Teams through kopermail-gateway: the sign-in browser runs on a other machine
//! that the company trusts. The gateway gives one browser-wide devtools pipe over TLS,
//! `shim` turns that back into the normal local endpoint (/json/list and a websocket
//! per page), so the rest of the app does not know the difference.

pub mod client;
pub mod pin;
pub mod proto;
pub mod shim;
mod stuck;
pub mod ua;

pub use client::{GatewayError, GatewayTarget, Secret, probe};
pub use shim::Shim;

/// The page the gateway browser opens with.
// /v2/ and not the bare host: there the phone WebView got ERR_FAILED, likely the
// service worker that answers with a redirect
pub const START_URL: &str = "https://teams.cloud.microsoft/v2/";

/// The label of this app's browser profile on the gateway, one per account.
pub fn label(account: Option<&str>) -> String {
    match account {
        Some(name) => format!("teams-{name}"),
        None => "teams".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn labels_pass_the_gateway_check() {
        for account in [None, Some("work"), Some("a-b_c9")] {
            assert!(super::proto::valid_label(&super::label(account)));
        }
    }
}
