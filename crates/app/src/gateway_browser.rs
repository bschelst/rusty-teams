//! The sign-in browser on kopermail-gateway in stead of on this machine. A local shim
//! gives the normal devtools endpoint, so the session code stays the same.

use std::sync::{Arc, OnceLock};

use gateway_client::GatewayTarget;
use gateway_client::shim::Connector;

// lives as long as the app, dropping it would stop the endpoint
static SHIM: OnceLock<gateway_client::Shim> = OnceLock::new();

pub fn start(target: GatewayTarget) -> Option<Arc<dyn session::Transport>> {
    let label = gateway_client::label(store::account::current());
    let address = target.address.clone();
    let connect: Connector = Arc::new(move || {
        let target = target.clone();
        let label = label.clone();
        Box::pin(async move { gateway_client::client::connect_with_retry(&target, &label).await })
    });
    let _runtime = app_base::runtime::handle().enter();
    let shim = match gateway_client::Shim::start(connect) {
        Ok(shim) => shim,
        Err(error) => {
            log::error!("gateway endpoint did not start, using the local browser: {error}");
            return None;
        }
    };
    let endpoint = shim.endpoint();
    log::info!("sign-in browser runs on kopermail-gateway {address}, local endpoint {endpoint}");
    let _ = SHIM.set(shim);
    Some(Arc::new(session::CdpTransport::new(&endpoint)))
}
