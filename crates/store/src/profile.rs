//! Named profiles, so two accounts can run side by side.
//!
//! Without a profile everything stays where it always was. With `--profile work` the app gets its
//! own data folder, browser profile, CDP port and single-instance name. The name travels in
//! [`PROFILE_ENV`], so a relaunch (update, restart, install) keeps the same profile without
//! passing arguments around.

use std::sync::OnceLock;

use directories::ProjectDirs;

use crate::DATA_DIR_NAME;

/// Environment variable holding the profile name; children inherit it.
pub const PROFILE_ENV: &str = "RUSTY_TEAMS_PROFILE";
/// Command line flag that picks a profile.
pub const PROFILE_FLAG: &str = "--profile";
const MAX_NAME_LEN: usize = 32;
/// Profile ports sit above the default 9222. Elasticsearch transport can use 9300 too, a clash only
/// matter when that runs on the same machine.
const PORT_BASE: u16 = 9300;
const PORT_SPAN: u32 = 600;
/// Agent server ports of named profiles, right above its default 40615 and far from the CDP range.
const AGENT_PORT_BASE: u16 = 40616;

static PROFILE: OnceLock<Option<String>> = OnceLock::new();

/// A profile name that did not pass the check, as the user typed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidProfileName(pub String);

/// A checked profile name: lowercase, 1 to [`MAX_NAME_LEN`] letters, digits or '-', no '-'
/// in front. Only [`ProfileName::parse`] makes one, so the check lives in one place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileName(String);

impl ProfileName {
    /// Lowercases `raw` and checks it. BT and bt are the same profile, Windows paths dont
    /// care about case anyway.
    pub fn parse(raw: &str) -> Result<ProfileName, InvalidProfileName> {
        let name = raw.to_ascii_lowercase();
        if is_valid_name(&name) {
            Ok(ProfileName(name))
        } else {
            Err(InvalidProfileName(raw.to_owned()))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for InvalidProfileName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "invalid profile name {:?}: use 1 to {MAX_NAME_LEN} lowercase letters, digits or '-'",
            self.0
        )
    }
}

impl std::error::Error for InvalidProfileName {}

/// The name ends up in folder names and a lock name, so only a safe set is allowed.
fn is_valid_name(name: &str) -> bool {
    let allowed = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-';
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && !name.starts_with('-')
        && name.chars().all(allowed)
}

/// Finds `--profile <name>` or `--profile=<name>` in the arguments (program name excluded).
/// A flag without a usable name is an error, so a typo never opens the default account.
pub fn profile_from_args<I, S>(args: I) -> Result<Option<ProfileName>, InvalidProfileName>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let arg = arg.as_ref();
        let value = if arg == PROFILE_FLAG {
            args.next().map(|value| value.as_ref().to_owned())
        } else if let Some(value) = arg.strip_prefix("--profile=") {
            Some(value.to_owned())
        } else {
            continue;
        };
        return ProfileName::parse(&value.unwrap_or_default()).map(Some);
    }
    Ok(None)
}

/// Fixes the profile for this process, `None` is the default profile.
/// The first call wins, later calls return what is already set.
pub fn init_profile(name: Option<ProfileName>) -> Option<&'static str> {
    PROFILE.get_or_init(|| name.map(|name| name.0)).as_deref()
}

/// The active profile, `None` for the default one and when [`init_profile`] never ran.
/// The env var is not read here, so tests dont depend on the shell of the developer.
pub fn profile() -> Option<&'static str> {
    PROFILE.get().and_then(Option::as_deref)
}

/// The profile from [`PROFILE_ENV`]. A bad value there is ignored, only the flag is strict,
/// because the env var is mostly something we did set ourself for a relaunch.
pub fn profile_from_env() -> Option<ProfileName> {
    env_name(std::env::var(PROFILE_ENV).ok())
}

fn env_name(value: Option<String>) -> Option<ProfileName> {
    value.and_then(|name| ProfileName::parse(&name).ok())
}

/// `base` for the default profile, `base-<profile>` for a named one.
pub fn profile_suffixed(base: &str) -> String {
    suffixed(base, profile())
}

fn suffixed(base: &str, profile: Option<&str>) -> String {
    match profile {
        Some(name) => format!("{base}-{name}"),
        None => base.to_owned(),
    }
}

/// Project folders of the active profile.
pub fn profile_dirs() -> Option<ProjectDirs> {
    ProjectDirs::from("", "", &profile_suffixed(DATA_DIR_NAME))
}

/// The CDP port of the active profile: `default` for the default profile, else a fixed port
/// derived from the name, so a restart finds its own browser again.
pub fn profile_port(default: u16) -> u16 {
    port_for(profile(), default)
}

/// The agent server port of the active profile: `default` for the default profile, else a
/// fixed port from the name, so two profiles with agents on dont fight over one port.
pub fn profile_agent_port(default: u16) -> u16 {
    port_in(profile(), default, AGENT_PORT_BASE)
}

fn port_for(profile: Option<&str>, default: u16) -> u16 {
    port_in(profile, default, PORT_BASE)
}

fn port_in(profile: Option<&str>, default: u16, base: u16) -> u16 {
    let Some(name) = profile else {
        return default;
    };
    // FNV-1a: stable across builds and platforms, unlike the std hasher.
    let hash = name.bytes().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    // The span is below u16::MAX, so the cast cannot truncate.
    base + (hash % PORT_SPAN) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    // builds the expected value direct, parse is what we test
    fn name(text: &str) -> ProfileName {
        ProfileName(text.to_owned())
    }

    #[test]
    fn parse_lowercases_and_keeps_the_typed_name_in_the_error() {
        assert_eq!(
            ProfileName::parse("Work").map(|n| n.as_str().to_owned()),
            Ok("work".into())
        );
        assert_eq!(
            ProfileName::parse("B T"),
            Err(InvalidProfileName("B T".into()))
        );
    }

    #[test]
    fn names_are_limited_to_a_safe_set() {
        for good in ["work", "a", "client-2", &"x".repeat(MAX_NAME_LEN)] {
            assert!(is_valid_name(good), "{good}");
        }
        for bad in [
            "",
            "-x",
            "Work",
            "a b",
            "../x",
            "a/b",
            "a\\b",
            "é",
            &"x".repeat(MAX_NAME_LEN + 1),
        ] {
            assert!(!is_valid_name(bad), "{bad}");
        }
    }

    #[test]
    fn the_flag_is_found_in_both_spellings() {
        assert_eq!(
            profile_from_args(["--demo", "--profile", "work"]),
            Ok(Some(name("work")))
        );
        assert_eq!(profile_from_args(["--profile=b"]), Ok(Some(name("b"))));
        assert_eq!(profile_from_args(["--open", "3"]), Ok(None));
    }

    #[test]
    fn a_bad_env_value_is_ignored() {
        assert_eq!(env_name(Some("BT".into())), Some(name("bt")));
        assert_eq!(env_name(Some("b t".into())), None);
        assert_eq!(env_name(Some(String::new())), None);
        assert_eq!(env_name(None), None);
    }

    #[test]
    fn a_name_in_capitals_is_the_same_profile() {
        assert_eq!(profile_from_args(["--profile", "BT"]), Ok(Some(name("bt"))));
        assert_eq!(
            profile_from_args(["--profile=Work"]),
            Ok(Some(name("work")))
        );
    }

    #[test]
    fn a_flag_without_a_good_name_is_refused() {
        for args in [
            &["--profile"][..],
            &["--profile="],
            &["--profile", "--demo"],
        ] {
            assert!(profile_from_args(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn the_default_profile_keeps_the_old_names_and_port() {
        assert_eq!(suffixed("rusty-teams", None), "rusty-teams");
        assert_eq!(suffixed("rusty-teams", Some("work")), "rusty-teams-work");
        assert_eq!(port_for(None, 9222), 9222);
    }

    #[test]
    fn a_profile_port_is_stable_and_away_from_the_default() {
        let port = port_for(Some("work"), 9222);
        assert_eq!(port, port_for(Some("work"), 9222));
        assert!((PORT_BASE..PORT_BASE + PORT_SPAN as u16).contains(&port));
        assert_ne!(port_for(Some("work"), 9222), port_for(Some("home"), 9222));
    }

    #[test]
    fn an_agent_port_has_its_own_range() {
        assert_eq!(port_in(None, 40615, AGENT_PORT_BASE), 40615);
        let agent_range = AGENT_PORT_BASE..AGENT_PORT_BASE + PORT_SPAN as u16;
        let cdp_range = PORT_BASE..PORT_BASE + PORT_SPAN as u16;
        for name in ["work", "home", "bt", "client-2"] {
            let port = port_in(Some(name), 40615, AGENT_PORT_BASE);
            assert!(agent_range.contains(&port));
            assert!(!cdp_range.contains(&port));
            assert_ne!(port, 40615);
        }
    }
}
