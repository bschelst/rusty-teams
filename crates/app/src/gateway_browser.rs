//! The sign-in browser on kopermail-gateway in stead of on this machine. A local shim
//! gives the normal devtools endpoint, so the session code stays the same.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use gateway_client::GatewayTarget;
use gateway_client::shim::Connector;
use state::connection_banner::{PhoneSignIn, set_phone_sign_in};

// lives as long as the app, dropping it would stop the endpoint
static SHIM: OnceLock<gateway_client::Shim> = OnceLock::new();
static LAST_HEAL: Mutex<Option<Instant>> = Mutex::new(None);
/// the sign in button, against double clicks
const BUTTON_HEAL_GAP: Duration = Duration::from_secs(5);
/// teams takes some seconds to redirect to the sign-in after the heal
const SIGN_IN_POLLS: u32 = 15;
const SIGN_IN_POLL_GAP: Duration = Duration::from_secs(1);

/// True when the sign-in browser is on the gateway.
pub fn active() -> bool {
    SHIM.get().is_some()
}

/// Sign-in needed while the browser is on the phone: there is no window here to open.
/// Clears teams' service worker in the phone page and opens teams again, so the page
/// goes to the sign-in when the tokens are gone. `force` is the sign in button.
/// False when there is no gateway, the local browser does it then.
pub fn request_sign_in(force: bool) -> bool {
    let Some(shim) = SHIM.get() else {
        return false;
    };
    // never on its own: tokens that ran out in a sleeping phone page are no sign out,
    // reloading made teams ask the full sign-in with mfa again
    if !force {
        return true;
    }
    {
        let Ok(mut last) = LAST_HEAL.lock() else {
            return true;
        };
        if last.is_some_and(|at| at.elapsed() < BUTTON_HEAL_GAP) {
            return true;
        }
        *last = Some(Instant::now());
    }
    // one at the time: a second run closed the link the first one still used
    if ASKING.swap(true, Ordering::AcqRel) {
        log::info!("gateway: sign in pressed again while the phone is still asked, ignored");
        return true;
    }
    set_phone_sign_in(PhoneSignIn::Working);
    app_base::runtime::handle().spawn(async move {
        let step = ask_on_phone(shim).await;
        set_phone_sign_in(step);
        ASKING.store(false, Ordering::Release);
    });
    true
}

static ASKING: AtomicBool = AtomicBool::new(false);
/// last time the window was asked on the phone, by the button or by the watch. Each
/// ask opens the sign-in window again, also over the one the user is typing in
static LAST_ASK: Mutex<Option<Instant>> = Mutex::new(None);

fn note_ask() {
    if let Ok(mut last) = LAST_ASK.lock() {
        *last = Some(Instant::now());
    }
}

fn asked_since(last: Option<Instant>, now: Instant, gap: Duration) -> bool {
    last.is_some_and(|at| now.saturating_duration_since(at) < gap)
}

/// The sign in button on the phone. Says where it ended, for the banner text.
async fn ask_on_phone(shim: &'static gateway_client::Shim) -> PhoneSignIn {
    // after the daily timeout the phone page sits on the microsoft sign-in, heal
    // leaves that alone. A new link makes the gateway ask the sign-in on the phone
    let mut on_login = shim.on_sign_in().await == Some(true);
    if !on_login {
        match shim.heal().await {
            Ok(pages) => log::info!("gateway: sign-in needed, {pages} teams page(s) opened again"),
            Err(error) => {
                log::warn!("gateway: sign-in needed, phone page not reached: {error}");
                return PhoneSignIn::Failed;
            }
        }
        // the link is hidden, so teams going to the sign-in shows nothing on the phone.
        // Wait till the page got there. Not there in time: the window is asked anyway,
        // so the user sees on the phone what the page does
        on_login = landed_on_sign_in(shim).await;
        if !on_login {
            // daily sign-in frequency check (AADSTS70045): teams keeps the dead token
            // and stays on /v2/
            log::info!("gateway: phone page not on the sign-in, removing teams' dead sign-in");
            if let Err(error) = shim.heal_signed_out().await {
                log::warn!("gateway: dead sign-in not removed: {error}");
            }
            on_login = landed_on_sign_in(shim).await;
            if !on_login {
                log::info!("gateway: phone page not on the sign-in yet, asking the window anyway");
            }
        }
    }
    note_ask();
    match shim.sign_in_again().await {
        // no "asked" when the page is not on the sign-in: the banner tells to open the app
        Ok(()) if !on_login => {
            log::info!("gateway: window asked on the phone, page is not on the sign-in");
            PhoneSignIn::OpenApp
        }
        Ok(()) => {
            log::info!("gateway: sign-in asked on the phone");
            PhoneSignIn::Asked
        }
        Err(error) => {
            log::warn!("gateway: sign-in not asked on the phone: {error}");
            PhoneSignIn::Failed
        }
    }
}

/// After a heal: polls till the phone page is on the microsoft sign-in, or gives up.
async fn landed_on_sign_in(shim: &gateway_client::Shim) -> bool {
    for _ in 0..SIGN_IN_POLLS {
        tokio::time::sleep(SIGN_IN_POLL_GAP).await;
        if shim.on_sign_in().await == Some(true) {
            return true;
        }
    }
    false
}

pub fn start(target: GatewayTarget) -> Option<Arc<dyn session::Transport>> {
    let label = gateway_client::label(store::account::process().name());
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
    state::connection_banner::set_sign_in_on_phone(true);
    if let Some(shim) = SHIM.get() {
        app_base::runtime::handle().spawn(watch_sign_in(shim));
    }
    Some(Arc::new(session::CdpTransport::new(&endpoint)))
}

/// how often the phone page is checked for the microsoft sign-in
const WATCH_GAP: Duration = Duration::from_secs(10);
/// a page that reloads goes past the sign-in again: no notification every 10 s
const AUTO_ASK_GAP: Duration = Duration::from_secs(5 * 60);

/// The phone page landed on the microsoft sign-in by itself (expired login, a reload).
/// A link without window gives no notification on the phone, the user only found the
/// sign-in trough "open page". So the window is asked, the gateway then notifies.
async fn watch_sign_in(shim: &'static gateway_client::Shim) {
    loop {
        tokio::time::sleep(WATCH_GAP).await;
        if shim.on_sign_in().await != Some(true) {
            continue;
        }
        // the button asked short ago too: that window is open, the user types in it
        let last = LAST_ASK.lock().ok().and_then(|last| *last);
        if asked_since(last, Instant::now(), AUTO_ASK_GAP) {
            continue;
        }
        // the sign in button is busy with the phone, that one asks the window itself
        if ASKING.swap(true, Ordering::AcqRel) {
            continue;
        }
        note_ask();
        let step = match shim.sign_in_again().await {
            Ok(()) => {
                log::info!("gateway: phone page is on the sign-in, sign-in asked on the phone");
                PhoneSignIn::Asked
            }
            Err(error) => {
                log::warn!("gateway: phone page is on the sign-in, not asked: {error}");
                PhoneSignIn::Failed
            }
        };
        set_phone_sign_in(step);
        ASKING.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ask_short_ago_holds_the_next_one_back() {
        let now = Instant::now();
        assert!(!asked_since(None, now, AUTO_ASK_GAP));
        assert!(asked_since(
            Some(now),
            now + Duration::from_secs(11),
            AUTO_ASK_GAP
        ));
        assert!(!asked_since(Some(now), now + AUTO_ASK_GAP, AUTO_ASK_GAP));
    }
}
