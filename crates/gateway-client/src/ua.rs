//! Teams web turns away a mobile browser ("your browser version isn't supported",
//! unsupported-browser#isMobile=true), Outlook web does not. Teams checks it twice: on
//! the server by the User-Agent header and in the page by navigator. Measured with curl:
//! the server only turns away a agent with "Mobile" in it, android without "Mobile" (as a
//! android tablet sends it) gets 200. The sign-in must see android, with linux or windows
//! Entra wants a Intune managed device. So the whole session is Chrome on a android
//! tablet: the header, the client hints, and a page script for touch and screen. Only
//! the teams pages see a linux desktop in navigator, the check in the page is not
//! measured and that one is known to pass.

use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Agent {
    /// a teams page
    Desktop,
    /// a microsoft sign-in page
    Real,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    major: u32,
    /// "16.0.0" for Android 16, as Chrome puts it in the client hints
    android: String,
}

impl Plan {
    /// None for a desktop browser on the gateway, then nothing changes.
    pub fn for_browser(user_agent: &str) -> Option<Plan> {
        if !is_mobile(user_agent) {
            return None;
        }
        Some(Plan {
            major: chrome_major(user_agent)?,
            android: android_version(user_agent),
        })
    }

    /// The params of Network.setUserAgentOverride: Chrome on a android tablet, with the
    /// android and chrome version of the phone.
    pub fn network(&self) -> Value {
        let major = self.major;
        let version = major.to_string();
        let full = format!("{major}.0.0.0");
        json!({
            "userAgent": format!(
                "Mozilla/5.0 (Linux; Android {}; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{full} Safari/537.36",
                self.android_major()
            ),
            "platform": "Linux aarch64",
            "userAgentMetadata": {
                "brands": [
                    { "brand": "Chromium", "version": version },
                    { "brand": "Google Chrome", "version": version },
                    { "brand": "Not)A;Brand", "version": "99" },
                ],
                "fullVersionList": [
                    { "brand": "Chromium", "version": full },
                    { "brand": "Google Chrome", "version": full },
                    { "brand": "Not)A;Brand", "version": "99.0.0.0" },
                ],
                "fullVersion": full,
                "platform": "Android",
                "platformVersion": self.android,
                "architecture": "x86",
                "bitness": "64",
                "model": "",
                "mobile": false,
                "wow64": false,
            },
        })
    }

    /// "16" of "16.0.0", 10 when the phone did not say it
    fn android_major(&self) -> &str {
        self.android
            .split('.')
            .next()
            .filter(|major| !major.is_empty())
            .unwrap_or("10")
    }

    /// The page script, with the chrome version of the phone.
    pub fn script(&self) -> String {
        DESKTOP_SCRIPT
            .replace("{MAJOR}", &self.major.to_string())
            .replace("{ANDROID}", &self.android)
            .replace("{ANDROID_MAJOR}", self.android_major())
    }
}

fn is_mobile(user_agent: &str) -> bool {
    user_agent.contains("Android") || user_agent.contains(" Mobile")
}

/// The android version as three numbers, "" when the agent does not say it.
fn android_version(user_agent: &str) -> String {
    let Some(rest) = user_agent.split("Android ").nth(1) else {
        return String::new();
    };
    let digits: String = rest
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    let mut parts: Vec<&str> = digits
        .split('.')
        .filter(|p| !p.is_empty())
        .take(3)
        .collect();
    if parts.is_empty() {
        return String::new();
    }
    while parts.len() < 3 {
        parts.push("0");
    }
    parts.join(".")
}

fn chrome_major(user_agent: &str) -> Option<u32> {
    let rest = user_agent.split("Chrome/").nth(1)?;
    rest.split('.').next()?.parse().ok()
}

/// What else tells a page it runs on a phone: navigator (the WebView ignores the
/// platform of the override), touch, a small screen and a coarse pointer.
const DESKTOP_SCRIPT: &str = r#"(() => {
  const fake = (target, name, value) => {
    try { Object.defineProperty(target, name, { get: () => value, configurable: true }); } catch (e) {}
  };
  const major = "{MAJOR}";
  // the sign-in sees the android tablet of the header, teams a linux desktop
  const teams = /(^|\.)teams\.(cloud\.microsoft|microsoft\.com)(\.mcas\.ms)?$/.test(location.hostname);
  const platform = teams ? "Linux" : "Android";
  const platformVersion = teams ? "" : "{ANDROID}";
  const agent = teams
    ? "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + major + ".0.0.0 Safari/537.36"
    : "Mozilla/5.0 (Linux; Android {ANDROID_MAJOR}; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + major + ".0.0.0 Safari/537.36";
  const brands = [
    { brand: "Chromium", version: major },
    { brand: "Google Chrome", version: major },
    { brand: "Not)A;Brand", version: "99" },
  ];
  const high = {
    architecture: "x86", bitness: "64", model: "", platform, platformVersion,
    uaFullVersion: major + ".0.0.0", wow64: false, mobile: false, brands,
    fullVersionList: brands.map((b) => ({ brand: b.brand, version: b.version + ".0.0.0" })),
  };
  const data = {
    brands, mobile: false, platform,
    getHighEntropyValues: async (hints) => {
      const out = { brands, mobile: false, platform };
      for (const hint of hints || []) if (hint in high) out[hint] = high[hint];
      return out;
    },
    toJSON: () => ({ brands, mobile: false, platform }),
  };
  // the webview has no popups: window.open loads in teams' own page, so a token popup
  // (redirect brk-multihub://) took teams over and stuck on a sign-in. Now it is blocked,
  // like a popup blocker does
  if (teams) {
    try { window.open = () => null; } catch (e) {}
    // teams' service worker runs without this script and without the desktop agent of the
    // page, its fetches go out as the phone and teams refuses them: the webview showed
    // net::ERR_FAILED in stead of teams. Teams works without a worker, so none is made
    try {
      ServiceWorkerContainer.prototype.register = () =>
        Promise.reject(new DOMException("no service worker in the gateway", "SecurityError"));
      navigator.serviceWorker.getRegistrations()
        .then((all) => all.forEach((one) => one.unregister()))
        .catch(() => {});
    } catch (e) {}
  }
  fake(Navigator.prototype, "userAgent", agent);
  fake(Navigator.prototype, "appVersion", agent.slice("Mozilla/".length));
  fake(Navigator.prototype, "userAgentData", data);
  fake(Navigator.prototype, "platform", teams ? "Linux x86_64" : "Linux aarch64");
  fake(Navigator.prototype, "maxTouchPoints", 0);
  fake(Screen.prototype, "width", 1920);
  fake(Screen.prototype, "height", 1080);
  fake(Screen.prototype, "availWidth", 1920);
  fake(Screen.prototype, "availHeight", 1040);
  for (const owner of [window, Window.prototype, Document.prototype, HTMLElement.prototype]) {
    try { delete owner.ontouchstart; } catch (e) {}
  }
  const media = window.matchMedia.bind(window);
  window.matchMedia = (query) => {
    const q = String(query);
    if (/pointer\s*:\s*coarse|hover\s*:\s*none/.test(q)) return media("not all");
    if (/pointer\s*:\s*fine|hover\s*:\s*hover/.test(q)) return media("all");
    return media(q);
  };
})();"#;

const TEAMS_HOSTS: &[&str] = &["teams.cloud.microsoft", "teams.microsoft.com"];
const LOGIN_HOSTS: &[&str] = &[
    "login.microsoftonline.com",
    "login.microsoft.com",
    "login.live.com",
];

/// Which agent a page at `url` gets. None: some other page, leave it as it is.
pub fn agent_for(url: &str) -> Option<Agent> {
    let parsed = url::Url::parse(url).ok()?;
    if parsed.scheme() != "https" {
        return None;
    }
    let host = parsed.host_str()?.to_ascii_lowercase();
    // defender for cloud apps puts .mcas.ms behind every host
    let host = host.strip_suffix(".mcas.ms").unwrap_or(&host);
    if TEAMS_HOSTS.contains(&host) {
        Some(Agent::Desktop)
    } else if LOGIN_HOSTS.contains(&host) {
        Some(Agent::Real)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PHONE: &str = "Mozilla/5.0 (Linux; Android 16; SM-G991B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/160.0.0.0 Mobile Safari/537.36";
    const EDGE: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0";

    #[test]
    fn a_phone_becomes_a_android_tablet() {
        assert!(Plan::for_browser(EDGE).is_none());
        let plan = Plan::for_browser(PHONE).unwrap();
        let network = plan.network();
        let agent = network["userAgent"].as_str().unwrap();
        // the teams server only turns away "Mobile", the sign-in must see android
        assert_eq!(
            agent,
            "Mozilla/5.0 (Linux; Android 16; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/160.0.0.0 Safari/537.36"
        );
        assert_eq!(network["userAgentMetadata"]["platform"], "Android");
        assert_eq!(network["userAgentMetadata"]["platformVersion"], "16.0.0");
        assert_eq!(network["userAgentMetadata"]["mobile"], false);
        assert_eq!(
            network["userAgentMetadata"]["brands"][1]["brand"],
            "Google Chrome"
        );
        let script = plan.script();
        assert!(script.contains("X11; Linux x86_64") && script.contains("Android 16; K"));
        assert!(
            !script.contains("Mobile") && !script.contains("Edg/") && !script.contains("Win32")
        );
        assert!(script.contains("const major = \"160\"") && !script.contains("{MAJOR}"));
        assert!(script.contains("\"16.0.0\"") && !script.contains("{ANDROID"));
        // the worker would fetch as the phone, teams refused it with net::ERR_FAILED
        assert!(script.contains("ServiceWorkerContainer.prototype.register"));
    }

    #[test]
    fn android_versions() {
        assert_eq!(android_version(PHONE), "16.0.0");
        assert_eq!(android_version("x (Linux; Android 14.1; y)"), "14.1.0");
        assert_eq!(android_version("x (Linux; Android; y)"), "");
        assert_eq!(android_version(EDGE), "");
    }

    #[test]
    fn teams_and_sign_in_pages() {
        assert_eq!(
            agent_for("https://teams.cloud.microsoft/v2/"),
            Some(Agent::Desktop)
        );
        assert_eq!(
            agent_for("https://teams.cloud.microsoft.mcas.ms/"),
            Some(Agent::Desktop)
        );
        assert_eq!(
            agent_for("https://TEAMS.microsoft.com/"),
            Some(Agent::Desktop)
        );
        assert_eq!(
            agent_for("https://login.microsoftonline.com/common/oauth2/v2.0/authorize"),
            Some(Agent::Real)
        );
        assert_eq!(agent_for("https://outlook.cloud.microsoft/mail/"), None);
        assert_eq!(
            agent_for("https://teams.cloud.microsoft.evil.example/"),
            None
        );
        assert_eq!(agent_for("http://teams.cloud.microsoft/"), None);
        assert_eq!(agent_for("about:blank"), None);
    }
}
