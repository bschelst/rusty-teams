//! The kopermail-gateway option: run the sign-in browser on a machine the company
//! trusts. Address, fingerprint and user in the account's own store, the password in
//! the OS keyring. Read once at start, a change needs a restart.

use gateway_client::{GatewayTarget, Secret};

const META_ENABLED: &str = "gateway.enabled";
const META_ADDRESS: &str = "gateway.address";
const META_FINGERPRINT: &str = "gateway.fingerprint";
const META_USER: &str = "gateway.user";
const SERVICE: &str = "rusty-teams.gateway";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewaySettings {
    pub enabled: bool,
    pub address: String,
    pub fingerprint: String,
    pub user: String,
}

impl GatewaySettings {
    pub fn load(store: &store::Store) -> Self {
        let meta = |key| store.meta(key).ok().flatten().unwrap_or_default();
        GatewaySettings {
            enabled: meta(META_ENABLED) == "1",
            address: meta(META_ADDRESS),
            fingerprint: meta(META_FINGERPRINT),
            user: meta(META_USER),
        }
    }

    pub fn save(&self, store: &store::Store) -> Result<(), String> {
        let set = |key, value: &str| store.set_meta(key, value).map_err(|e| e.to_string());
        set(META_ADDRESS, self.address.trim())?;
        set(META_FINGERPRINT, self.fingerprint.trim())?;
        set(META_USER, self.user.trim())?;
        set(META_ENABLED, if self.enabled { "1" } else { "0" })
    }

    /// What is wrong with the fields, None when the gateway can be used.
    pub fn problem(&self) -> Option<&'static str> {
        if !valid_address(self.address.trim()) {
            return Some("settings.gateway.bad_address");
        }
        if gateway_client::pin::parse_fingerprint(self.fingerprint.trim()).is_none() {
            return Some("settings.gateway.bad_fingerprint");
        }
        if !gateway_client::proto::valid_user(self.user.trim()) {
            return Some("settings.gateway.bad_user");
        }
        None
    }

    pub fn target(&self, password: &str) -> GatewayTarget {
        GatewayTarget {
            address: self.address.trim().to_owned(),
            fingerprint: self.fingerprint.trim().to_owned(),
            user: self.user.trim().to_owned(),
            password: Secret::new(password),
        }
    }

    /// The keyring entry of this user on this gateway, per named account.
    fn keyring_account(&self) -> String {
        store::account::scoped(&format!("{}@{}", self.user.trim(), self.address.trim()))
            .into_owned()
    }
}

/// host:port with a real port, also [v6]:port.
fn valid_address(address: &str) -> bool {
    let Some((host, port)) = address.rsplit_once(':') else {
        return false;
    };
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    !host.is_empty()
        && !host.contains(char::is_whitespace)
        && !host.contains(['/', '@', '?', '#'])
        && port.parse::<u16>().is_ok_and(|p| p != 0)
}

pub fn store_password(settings: &GatewaySettings, password: &str) -> Result<(), String> {
    let entry =
        keyring::Entry::new(SERVICE, &settings.keyring_account()).map_err(|e| e.to_string())?;
    entry.set_password(password).map_err(|e| e.to_string())
}

pub fn load_password(settings: &GatewaySettings) -> Result<String, String> {
    let entry =
        keyring::Entry::new(SERVICE, &settings.keyring_account()).map_err(|e| e.to_string())?;
    entry.get_password().map_err(|e| e.to_string())
}

/// The gateway to use at start: switched on, complete and with a saved password.
pub fn active_target(store: &store::Store) -> Option<GatewayTarget> {
    let settings = GatewaySettings::load(store);
    if !settings.enabled {
        return None;
    }
    if let Some(problem) = settings.problem() {
        log::warn!("gateway switched on but not usable: {problem}");
        return None;
    }
    match load_password(&settings) {
        Ok(password) if !password.is_empty() => Some(settings.target(&password)),
        Ok(_) | Err(_) => {
            log::warn!("gateway switched on but no password in the keyring");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn good() -> GatewaySettings {
        GatewaySettings {
            enabled: true,
            address: "192.168.122.10:9443".into(),
            fingerprint: "AB:".repeat(31) + "AB",
            user: "demo".into(),
        }
    }

    #[test]
    fn complete_settings_have_no_problem() {
        assert_eq!(good().problem(), None);
        let mut v6 = good();
        v6.address = "[fe80::1]:9443".into();
        assert_eq!(v6.problem(), None);
    }

    #[test]
    fn bad_fields_name_their_problem() {
        let cases: [(fn(&mut GatewaySettings), &str); 6] = [
            (|s| s.address = "vm".into(), "settings.gateway.bad_address"),
            (
                |s| s.address = "vm:0".into(),
                "settings.gateway.bad_address",
            ),
            (
                |s| s.address = "user@vm:9443".into(),
                "settings.gateway.bad_address",
            ),
            (
                |s| s.fingerprint = "nope".into(),
                "settings.gateway.bad_fingerprint",
            ),
            (|s| s.user = "Demo".into(), "settings.gateway.bad_user"),
            (|s| s.user = String::new(), "settings.gateway.bad_user"),
        ];
        for (change, want) in cases {
            let mut settings = good();
            change(&mut settings);
            assert_eq!(settings.problem(), Some(want), "{settings:?}");
        }
    }

    #[test]
    fn target_trims_the_fields() {
        let mut settings = good();
        settings.address = " vm:9443 ".into();
        let target = settings.target("secret");
        assert_eq!(target.address, "vm:9443");
        assert_eq!(target.password.expose(), "secret");
    }
}
