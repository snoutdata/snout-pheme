//! Where a customer's destination may be: a public address
//! only. A destination's host is resolved when its connector connects, every address it resolves to is
//! checked, and the connection goes to the checked address (the name kept for TLS), so DNS cannot
//! change between the check and the connection.
//!
//! Refused: private (10/8, 172.16/12, 192.168/16, fc00::/7), loopback, link-local (169.254/16, the
//! cloud's metadata address included, fe80::/10), unspecified, "this network" (0/8), CGNAT
//! (100.64/10), multicast, broadcast and reserved (240/4); an IPv4 address inside IPv6 (`::ffff:a.b.c.d`)
//! as the IPv4 address it carries.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

/// Whether a destination may be at this address.
pub fn allowed(ip: IpAddr) -> bool {
	// The local integration test's receivers are on this machine. Debug builds only: the image is a
	// release build, where this line does not exist.
	#[cfg(debug_assertions)]
	if std::env::var_os("PHEME_TEST_PRIVATE_DESTINATIONS").is_some() {
		return true;
	}
	match ip {
		IpAddr::V4(v4) => allowed_v4(v4),
		IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
			Some(v4) => allowed_v4(v4),
			None => allowed_v6(v6),
		},
	}
}

fn allowed_v4(ip: Ipv4Addr) -> bool {
	let [a, b, ..] = ip.octets();
	!(ip.is_private()
		|| ip.is_loopback()
		|| ip.is_link_local()
		|| ip.is_unspecified()
		|| ip.is_multicast()
		|| ip.is_broadcast()
		|| a == 0
		|| (a == 100 && (b & 0xc0) == 64)
		|| a >= 240)
}

fn allowed_v6(ip: Ipv6Addr) -> bool {
	!(ip.is_loopback()
		|| ip.is_unspecified()
		|| ip.is_multicast()
		|| ip.is_unique_local()
		|| ip.is_unicast_link_local())
}

/// `host:port` resolved, every address checked: the first, or why not.
pub async fn resolve(host: &str, port: u16) -> Result<SocketAddr, String> {
	let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
		.await
		.map_err(|e| format!("resolving {host}: {e}"))?
		.collect();
	let first = *addrs
		.first()
		.ok_or_else(|| format!("{host} resolves to no address"))?;
	if let Some(bad) = addrs.iter().find(|a| !allowed(a.ip())) {
		return Err(refused(host, bad.ip()));
	}
	Ok(first)
}

fn refused(host: &str, ip: IpAddr) -> String {
	if host.trim_start_matches('[').trim_end_matches(']') == ip.to_string() {
		format!("{ip} is a private or reserved address; a destination must be at a public one")
	} else {
		format!(
			"{host} is at {ip}, a private or reserved address; a destination must be at a public one"
		)
	}
}

/// For the webhook's client: names resolved and checked on every new connection, which goes to the
/// addresses checked. A URL with an address in it is checked once (`check_url`): no lookup is made for it.
pub struct Checked;

impl reqwest::dns::Resolve for Checked {
	fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
		let host = name.as_str().to_string();
		Box::pin(async move {
			let addrs: Vec<SocketAddr> =
				tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
			if addrs.is_empty() {
				return Err(format!("{host} resolves to no address").into());
			}
			if let Some(bad) = addrs.iter().find(|a| !allowed(a.ip())) {
				return Err(refused(&host, bad.ip()).into());
			}
			let addrs: reqwest::dns::Addrs = Box::new(addrs.into_iter());
			Ok(addrs)
		})
	}
}

impl Checked {
	pub fn resolver() -> Arc<Checked> {
		Arc::new(Checked)
	}
}

/// An `http(s)` URL whose host is a name, or a public address.
pub fn check_url(url: &reqwest::Url) -> Result<(), String> {
	if url.scheme() != "https" && url.scheme() != "http" {
		return Err(format!("{} is not an http(s) URL", shown(url.as_str())));
	}
	let host = url
		.host_str()
		.ok_or_else(|| format!("{} has no host", shown(url.as_str())))?;
	match host
		.trim_start_matches('[')
		.trim_end_matches(']')
		.parse::<IpAddr>()
	{
		Ok(ip) if !allowed(ip) => Err(refused(host, ip)),
		_ => Ok(()),
	}
}

/// A URL as it may be shown in a log line or a status detail: no login, no query, no fragment.
pub fn shown(url: &str) -> String {
	match reqwest::Url::parse(url) {
		Ok(mut u) => {
			let _ = u.set_username("");
			let _ = u.set_password(None);
			u.set_query(None);
			u.set_fragment(None);
			u.to_string()
		}
		Err(_) => "the destination's URL".to_string(),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn ok(s: &str) -> bool {
		allowed(s.parse().unwrap())
	}

	#[test]
	fn refuses_what_is_not_public() {
		for s in [
			"10.0.0.1",
			"172.16.0.1",
			"172.31.255.255",
			"192.168.1.1",
			"127.0.0.1",
			"127.8.8.8",
			"169.254.169.254",
			"169.254.0.1",
			"0.0.0.0",
			"0.1.2.3",
			"100.64.0.1",
			"100.127.255.255",
			"224.0.0.1",
			"239.255.255.250",
			"255.255.255.255",
			"240.0.0.1",
			"::",
			"::1",
			"fc00::1",
			"fd12:3456::1",
			"fe80::1",
			"ff02::1",
			"::ffff:10.0.0.1",
			"::ffff:169.254.169.254",
			"::ffff:127.0.0.1",
		] {
			assert!(!ok(s), "{s} should be refused");
		}
	}

	#[test]
	fn allows_public_addresses() {
		for s in [
			"8.8.8.8",
			"44.232.12.117",
			"172.15.255.255",
			"172.32.0.1",
			"100.63.255.255",
			"100.128.0.1",
			"192.169.0.1",
			"2606:4700:4700::1111",
			"::ffff:8.8.8.8",
		] {
			assert!(ok(s), "{s} should be allowed");
		}
	}

	#[test]
	fn a_url_with_an_address_is_checked() {
		let url = |s: &str| reqwest::Url::parse(s).unwrap();
		assert!(check_url(&url("https://hooks.example.com/in")).is_ok());
		assert!(check_url(&url("https://8.8.8.8/in")).is_ok());
		assert!(check_url(&url("http://169.254.169.254/latest/meta-data")).is_err());
		assert!(check_url(&url("http://[::1]:8080/")).is_err());
		assert!(check_url(&url("http://[::ffff:a00:1]/")).is_err());
		assert!(check_url(&url("file:///etc/passwd")).is_err());
	}

	#[test]
	fn a_shown_url_has_no_login_or_query() {
		assert_eq!(
			shown("https://user:pw@hooks.example.com/in?token=s3cret#x"),
			"https://hooks.example.com/in"
		);
		assert_eq!(
			shown("amqps://u:p@mq.example.com:5671/vh?heartbeat=10"),
			"amqps://mq.example.com:5671/vh"
		);
		assert_eq!(shown("not a url"), "the destination's URL");
	}

	#[tokio::test]
	async fn resolving_refuses_a_private_name() {
		assert!(resolve("localhost", 80).await.is_err());
		assert!(resolve("127.0.0.1", 80).await.is_err());
		assert_eq!(
			resolve("8.8.8.8", 443).await.unwrap(),
			"8.8.8.8:443".parse().unwrap()
		);
	}
}
