//! Channel, group and process key names.
//!
//! Ports the Channels rules from `channels.layers.BaseChannelLayer`, restricted to
//! ASCII:
//!
//! - channel: `^[a-zA-Z\d\-_.]+(\![\d\w\-_.]*)?$`, length < 100
//! - group: `^[a-zA-Z\d\-_.]+$`, length < 100
//! - process key: `^[a-zA-Z0-9_-]{1,90}!$` (no dots)
//!
//! A specific channel is `[prefix.]token!local_id`, like channels_redis'
//! `f"{prefix}.{client_prefix}!{uuid}"`. Its process key is `token!`: the part after the
//! last `.` before the `!`, so one process owns specific channels under any prefix.

/// Names must be shorter than this (Channels' `MAX_NAME_LENGTH`).
pub const MAX_NAME_LENGTH: usize = 100;
/// Longest name on the wire, the layer's prefix included.
pub const MAX_WIRE_NAME_LENGTH: usize = 255;
/// Longest process key token, excluding the `!`.
pub const MAX_PROC_KEY_PREFIX: usize = 90;

fn is_name_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')
}

fn is_name(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(is_name_byte)
}

fn channel_chars(name: &str) -> bool {
    match name.split_once('!') {
        None => is_name(name),
        Some((head, local)) => is_name(head) && local.bytes().all(is_name_byte),
    }
}

/// Channels' group name rule, as `BaseChannelLayer.require_valid_group_name` checks it.
pub fn is_valid_group(name: &str) -> bool {
    name.len() < MAX_NAME_LENGTH && is_name(name)
}

/// Channels' channel name rule, as `BaseChannelLayer.require_valid_channel_name` checks it.
pub fn is_valid_channel(name: &str) -> bool {
    name.len() < MAX_NAME_LENGTH && channel_chars(name)
}

/// A group name on the wire: Channels' characters, but up to [`MAX_WIRE_NAME_LENGTH`],
/// since the layer adds its `prefix` to a name Channels already validated.
pub fn is_valid_wire_group(name: &str) -> bool {
    name.len() <= MAX_WIRE_NAME_LENGTH && is_name(name)
}

/// A channel name on the wire; see [`is_valid_wire_group`].
pub fn is_valid_wire_channel(name: &str) -> bool {
    name.len() <= MAX_WIRE_NAME_LENGTH && channel_chars(name)
}

/// A process key: `token!`, the token up to [`MAX_PROC_KEY_PREFIX`] name characters
/// without dots.
pub fn is_valid_proc_key(key: &str) -> bool {
    key.strip_suffix('!').is_some_and(|token| {
        token.len() <= MAX_PROC_KEY_PREFIX && is_name(token) && !token.contains('.')
    })
}

/// Splits a specific channel into its process key (`token!`, the part after the last `.`
/// before the `!`) and its local id. Returns `None` for normal channels.
pub fn split_specific(channel: &str) -> Option<(&str, &str)> {
    let bang = channel.find('!')?;
    let start = channel[..bang].rfind('.').map_or(0, |dot| dot + 1);
    Some((&channel[start..=bang], &channel[bang + 1..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = include_str!("../tests/fixtures/names.tsv");

    #[test]
    fn matches_channels_validators() {
        let mut checked = 0;
        for line in FIXTURE.lines().filter(|l| !l.starts_with('#')) {
            let mut parts = line.splitn(3, '\t');
            let (kind, valid, name) = (
                parts.next().unwrap(),
                parts.next().unwrap() == "1",
                parts.next().unwrap(),
            );
            let ours = match kind {
                "channel" => is_valid_channel(name),
                "group" => is_valid_group(name),
                other => panic!("unknown kind {other}"),
            };
            assert_eq!(ours, valid, "{kind} {name:?}");
            checked += 1;
        }
        assert!(checked > 50, "fixture too small: {checked}");
    }

    #[test]
    fn stricter_than_channels() {
        // Channels accepts these through Python's Unicode `\w` and `$`; we don't.
        assert!(!is_valid_channel("specific.abc!é"));
        assert!(!is_valid_channel("worker\n"));
        assert!(!is_valid_group("chat\n"));
    }

    #[test]
    fn wire_names_allow_a_prefix() {
        let long = format!("asgi.{}", "x".repeat(99));
        assert!(!is_valid_channel(&long) && is_valid_wire_channel(&long));
        assert!(!is_valid_group(&long) && is_valid_wire_group(&long));
        assert!(!is_valid_wire_channel(&"x".repeat(256)));
        assert!(!is_valid_wire_group("a!b"));
    }

    #[test]
    fn proc_keys() {
        assert!(is_valid_proc_key("a1b2c3!"));
        assert!(!is_valid_proc_key("specific.a1b2c3!"));
        assert!(is_valid_proc_key(&format!("{}!", "a".repeat(90))));
        assert!(!is_valid_proc_key(&format!("{}!", "a".repeat(91))));
        assert!(!is_valid_proc_key("!"));
        assert!(!is_valid_proc_key("abc"));
        assert!(!is_valid_proc_key("a!b!"));
        assert!(!is_valid_proc_key("spe cific!"));
    }

    #[test]
    fn split() {
        assert_eq!(split_specific("specific.P2!abc"), Some(("P2!", "abc")));
        assert_eq!(split_specific("worker.P2!abc"), Some(("P2!", "abc")));
        assert_eq!(split_specific("a.b.P2!"), Some(("P2!", "")));
        assert_eq!(split_specific("P2!x"), Some(("P2!", "x")));
        assert_eq!(split_specific("dot.!x"), Some(("!", "x")));
        assert_eq!(split_specific("worker"), None);
    }
}
