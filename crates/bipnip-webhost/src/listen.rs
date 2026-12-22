//! Which addresses the host may listen on (`docs/decisions/0011-key-roles-pairing-and-session-keys.md`).
//!
//! The host speaks plain HTTP. On loopback nothing leaves the machine, and on the tailnet
//! WireGuard encrypts it and says who is asking. Anywhere else, whoever shares the network can
//! read the page and change it on its way: take over a paired session, read what it shows and
//! park requests in its name. So any other address is refused unless the operator asks for it
//! by name (`--insecure-listen`).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Who can reach an address, as far as the address itself says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// This machine only.
    Loopback,
    /// A Tailscale or Headscale network's own range: `100.64.0.0/10` or `fd7a:115c:a1e0::/48`.
    Tailnet,
    /// Anything else: a LAN, the internet, or every address at once (a wildcard).
    Open,
}

/// Where `ip` can be reached from. An IPv4 address written as IPv6 counts as the IPv4 one.
///
/// The address is all this looks at. `100.64.0.0/10` is shared address space (RFC 6598), which
/// an internet provider may also use between itself and its customers: a machine with such an
/// address on another interface is taken for one on a tailnet.
pub fn reach(ip: IpAddr) -> Reach {
    match ip.to_canonical() {
        ip if ip.is_loopback() => Reach::Loopback,
        IpAddr::V4(v4) if in_v4(v4, Ipv4Addr::new(100, 64, 0, 0), 10) => Reach::Tailnet,
        IpAddr::V6(v6) if is_tailnet_v6(v6) => Reach::Tailnet,
        _ => Reach::Open,
    }
}

fn in_v4(ip: Ipv4Addr, net: Ipv4Addr, bits: u32) -> bool {
    let mask = u32::MAX.checked_shl(32 - bits).unwrap_or(0);
    ip.to_bits() & mask == net.to_bits() & mask
}

fn is_tailnet_v6(ip: Ipv6Addr) -> bool {
    matches!(ip.segments(), [0xfd7a, 0x115c, 0xa1e0, ..])
}

/// Says whether the host may listen on `listen`. `Ok` holds the warning to print when it may
/// only because of `insecure` (`--insecure-listen`); `Err` says why it may not.
pub fn check(listen: SocketAddr, insecure: bool) -> Result<Option<String>, String> {
    if reach(listen.ip()) != Reach::Open {
        return Ok(None);
    }
    let danger = "plain HTTP there lets anyone on the network read the page, change it and use a \
                  paired session";
    if insecure {
        return Ok(Some(format!(
            "WARNING: listening on {listen} (--insecure-listen): {danger}"
        )));
    }
    let what = if listen.ip().to_canonical().is_unspecified() {
        "every address of this machine"
    } else {
        "neither loopback nor a tailnet address"
    };
    Err(format!(
        "listen {listen}: that is {what}, and {danger}. Listen on 127.0.0.1 or on this \
         machine's tailnet address, or pass --insecure-listen to do it anyway"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(addr: &str) -> SocketAddr {
        addr.parse().expect("address")
    }

    #[test]
    fn loopback_and_the_tailnet_need_no_flag() {
        for (addr, expected) in [
            ("127.0.0.1:12596", Reach::Loopback),
            ("127.8.9.10:1", Reach::Loopback),
            ("[::1]:12596", Reach::Loopback),
            ("[::ffff:127.0.0.1]:12596", Reach::Loopback),
            // The first and the last address of each tailnet range.
            ("100.64.0.0:12596", Reach::Tailnet),
            ("100.127.255.255:12596", Reach::Tailnet),
            ("[::ffff:100.64.0.3]:12596", Reach::Tailnet),
            ("[fd7a:115c:a1e0::]:12596", Reach::Tailnet),
            (
                "[fd7a:115c:a1e0:ffff:ffff:ffff:ffff:ffff]:12596",
                Reach::Tailnet,
            ),
        ] {
            assert_eq!(reach(at(addr).ip()), expected, "{addr}");
            assert_eq!(check(at(addr), false), Ok(None), "{addr}");
            // The flag changes nothing there, and warns of nothing.
            assert_eq!(check(at(addr), true), Ok(None), "{addr}");
        }
    }

    #[test]
    fn any_other_address_is_refused_unless_asked_for_by_name() {
        for addr in [
            "0.0.0.0:12596",
            "[::]:12596",
            "[::ffff:0.0.0.0]:12596",
            "192.168.8.20:12596",
            "10.0.0.5:12596",
            "172.16.0.9:12596",
            "169.254.1.1:12596",
            "203.0.113.7:12596",
            // Just outside each tailnet range.
            "100.63.255.255:12596",
            "100.128.0.0:12596",
            "[fd7a:115c:a1df:ffff::1]:12596",
            "[fd7a:115c:a1e1::1]:12596",
            "[fe80::1]:12596",
            "[2001:db8::1]:12596",
        ] {
            assert_eq!(reach(at(addr).ip()), Reach::Open, "{addr}");
            let refused = check(at(addr), false).expect_err(addr);
            assert!(refused.contains("--insecure-listen"), "{refused}");
            let warning = check(at(addr), true).expect(addr).expect("a warning");
            assert!(warning.starts_with("WARNING"), "{warning}");
        }
    }
}
