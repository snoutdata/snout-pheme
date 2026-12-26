//! A MySQL that gets as far as TLS, with a certificate from a small authority made here: which sources take it, and which
//! refuse it.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread::JoinHandle;

use mysql_async::{Conn, OptsBuilder};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};

use super::*;
use crate::connect::{api::CoreClient, home::Home, mysql::MySqlSource};

const AURORA: &str = "shop.cluster-abc123.us-east-1.rds.amazonaws.com";
const OWN: &str = "mysql.example.com";

struct Authority {
	pem: String,
	issuer: Issuer<'static, KeyPair>,
}

fn authority() -> Authority {
	let key = KeyPair::generate().expect("a key");
	let mut params = CertificateParams::new(Vec::<String>::new()).expect("its parameters");
	params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
	let cert = params.self_signed(&key).expect("a certificate");
	Authority {
		pem: cert.pem(),
		issuer: Issuer::new(params, key),
	}
}

impl Authority {
	/// `'static`, as the file that is built in.
	fn as_amazons(&self) -> &'static [u8] {
		Box::leak(self.pem.clone().into_bytes().into_boxed_slice())
	}
}

fn read_packet(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
	let mut head = [0u8; 4];
	stream.read_exact(&mut head)?;
	let mut body = vec![0u8; u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize];
	stream.read_exact(&mut body)?;
	Ok(body)
}

/// MySQL's first packet, `HandshakeV10`, saying that it speaks TLS.
fn greeting() -> Vec<u8> {
	// LONG_PASSWORD, CONNECT_WITH_DB, PROTOCOL_41, SSL, SECURE_CONNECTION, PLUGIN_AUTH.
	const CAPABILITIES: u32 = 0x1 | 0x8 | 0x200 | 0x800 | 0x8000 | 0x8_0000;
	let mut body = vec![10u8];
	body.extend_from_slice(b"8.0.36\0");
	body.extend_from_slice(&7u32.to_le_bytes());
	body.extend_from_slice(b"12345678\0");
	body.extend_from_slice(&CAPABILITIES.to_le_bytes()[..2]);
	body.push(45);
	body.extend_from_slice(&2u16.to_le_bytes());
	body.extend_from_slice(&CAPABILITIES.to_le_bytes()[2..]);
	body.push(21);
	body.extend_from_slice(&[0; 10]);
	body.extend_from_slice(b"123456789012\0");
	body.extend_from_slice(b"mysql_native_password\0");
	let mut packet = (body.len() as u32).to_le_bytes()[..3].to_vec();
	packet.push(0);
	packet.extend(body);
	packet
}

/// A MySQL for one connection, its certificate for `name` signed by `authority`. Its thread's answer: whether the reader
/// went through with TLS, so whether it took the certificate.
fn mysql(authority: &Authority, name: &str) -> (SocketAddr, JoinHandle<bool>) {
	let key = KeyPair::generate().expect("a key");
	let cert = CertificateParams::new(vec![name.to_string()])
		.expect("its parameters")
		.signed_by(&key, &authority.issuer)
		.expect("a certificate");
	let config = rustls::ServerConfig::builder_with_provider(Arc::new(
		rustls::crypto::ring::default_provider(),
	))
	.with_safe_default_protocol_versions()
	.expect("the versions")
	.with_no_client_auth()
	.with_single_cert(
		vec![cert.der().clone()],
		PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
	)
	.expect("a server's settings");
	let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
	let addr = listener.local_addr().expect("its address");
	let served = std::thread::spawn(move || {
		let (mut stream, _) = listener.accept().expect("a reader");
		stream.write_all(&greeting()).expect("the greeting");
		// The request for TLS: the capabilities alone, no user yet.
		assert_eq!(read_packet(&mut stream).expect("an answer").len(), 32);
		let mut tls = rustls::ServerConnection::new(Arc::new(config)).expect("a session");
		while tls.is_handshaking() {
			if tls.complete_io(&mut stream).is_err() {
				return false;
			}
		}
		true
	});
	(addr, served)
}

/// Whether a source with this host, authority and Amazon's list goes on with that MySQL, and what it said.
async fn takes(
	(addr, served): (SocketAddr, JoinHandle<bool>),
	host: &str,
	given: Option<&str>,
	amazons: &'static [u8],
) -> (bool, String) {
	let tls = tls(host, given.map(str::as_bytes), amazons);
	let opts = OptsBuilder::default()
		.ip_or_hostname(addr.ip().to_string())
		.tcp_port(addr.port())
		.user(Some("pheme"))
		.pass(Some("secret"))
		.prefer_socket(false)
		.ssl_opts(tls);
	let said = Conn::new(opts).await.map(|_| ()).err();
	let went_on = served.join().expect("the server's thread");
	(went_on, said.map(|e| e.to_string()).unwrap_or_default())
}

#[tokio::test]
async fn an_authority_of_ones_own_is_trusted_for_the_name_it_signed() {
	let (own, other) = (authority(), authority());
	let (yes, said) = takes(mysql(&own, OWN), OWN, Some(&own.pem), AMAZON_RDS).await;
	assert!(yes, "{said}");
	for (host, given, why) in [
		(OWN, None, "UnknownIssuer"),
		(OWN, Some(&other.pem), "invalid peer certificate"),
		("db.example.com", Some(&own.pem), "not valid for name"),
	] {
		let given = given.map(String::as_str);
		let (yes, said) = takes(mysql(&own, OWN), host, given, AMAZON_RDS).await;
		assert!(!yes && said.contains(why), "{host}: {said}");
	}
}

#[tokio::test]
async fn amazons_authorities_are_trusted_for_amazons_hosts_alone() {
	let amazon = authority();
	let list = amazon.as_amazons();
	let (yes, said) = takes(mysql(&amazon, AURORA), AURORA, None, list).await;
	assert!(yes, "{said}");
	let (yes, said) = takes(mysql(&amazon, OWN), OWN, None, list).await;
	assert!(!yes && said.contains("UnknownIssuer"), "{said}");
	// Amazon's host with a certificate that its own list did not sign, and one whose owner named another authority.
	let (yes, said) = takes(mysql(&amazon, AURORA), AURORA, None, AMAZON_RDS).await;
	assert!(!yes && said.contains("UnknownIssuer"), "{said}");
	let (yes, said) = takes(mysql(&amazon, AURORA), AURORA, Some(&authority().pem), list).await;
	assert!(!yes, "{said}");
}

/// The same through a source, its settings as the control plane hands them over.
#[tokio::test]
async fn a_source_takes_the_authority_in_its_settings() {
	let own = authority();
	for (ca, taken) in [(Some(own.pem.clone()), true), (None, false)] {
		let spec = serde_json::from_value(serde_json::json!({
			"id": "c_src1", "kind": "mysql", "role": "source", "pipeline": "p_1",
			"settings": { "host": OWN, "port": 3306, "database": "shop", "tables": ["orders"], "server_id": 7, "tls": "require",
				"zero_dates": "stop", "ca_certificate": ca },
			"secret": { "username": "pheme", "password": "secret" },
		}))
		.expect("a spec");
		let core = CoreClient::at(0, String::new()).expect("a client");
		let source = MySqlSource::new(&spec, Home::Core(core)).expect("a source");
		let (addr, served) = mysql(&own, OWN);
		let said = Conn::new(source.opts_to(addr)).await.err();
		assert_eq!(
			served.join().expect("the server's thread"),
			taken,
			"{said:?}"
		);
	}
}

#[test]
fn a_host_is_amazons_by_the_end_of_its_name() {
	for host in [
		AURORA,
		"SHOP.abc.eu-west-1.RDS.amazonaws.com",
		"a.b.us-east-1.rds.amazonaws.com.",
	] {
		assert!(is_amazons(host), "{host}");
	}
	for host in [
		"rds.amazonaws.com",
		"rds.amazonaws.com.example.com",
		"evil-rds.amazonaws.com",
		"shop.rds.amazonaws.com.cn",
		OWN,
		"10.0.0.5",
	] {
		assert!(!is_amazons(host), "{host}");
	}
}

/// The file as Amazon published it, whole, and every certificate in it one the program can use.
#[test]
fn amazons_file_is_the_one_its_readme_says() {
	let sha = hex::encode(Sha256::digest(AMAZON_RDS));
	let readme = include_str!("../../../certs/README.md");
	assert!(readme.contains(&sha), "{sha}");
	let mut store = RootCertStore::empty();
	for cert in CertificateDer::pem_slice_iter(AMAZON_RDS) {
		store
			.add(cert.expect("a certificate"))
			.expect("an authority");
	}
	assert_eq!(store.len(), 114);
	assert!(readme.contains(&format!("{} root certificates", store.len())));
}

#[test]
fn what_is_no_certificate_is_said_before_any_connection() {
	let (one, two) = (authority().pem, authority().pem);
	assert_eq!(given(&one), Ok(one.clone().into_bytes()));
	let both = format!("My authority\n{one}\n{two}");
	assert_eq!(given(&both), Ok(both.clone().into_bytes()));
	let key = KeyPair::generate().expect("a key").serialize_pem();
	for bad in [
		String::new(),
		"hello".to_string(),
		key,
		one.replace("-----END CERTIFICATE-----", ""),
		"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".to_string(),
		format!("{one}-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"),
	] {
		let why = given(&bad).unwrap_err();
		assert!(
			why.starts_with("ca_certificate is not a certificate"),
			"{bad}: {why}"
		);
	}
}
