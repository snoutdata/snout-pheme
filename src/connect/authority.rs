//! Which authorities a MySQL source trusts to have signed the server's certificate. The certificate is always checked,
//! and always for the host's name.
//!
//! - **One it was given** (`ca_certificate` in a source's settings, `ca_file` in a settings file): that one alone.
//! - **A host under `rds.amazonaws.com`:** the public ones, and Amazon's own for RDS and Aurora, which are in no public list.
//!   Their file is built in (`certs/README.md` says from when and where): nothing is fetched while the program runs.
//! - **Any other host:** the public ones.

use mysql_async::SslOpts;
use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, pem::PemObject};

/// Amazon's root certificates for RDS and Aurora, every region's.
pub const AMAZON_RDS: &[u8] = include_bytes!("../../certs/amazon-rds-global-bundle.pem");

const NOT_ONE: &str = "ca_certificate is not a certificate. It is the certificate of the authority that signed your database's, as text, \
	from -----BEGIN CERTIFICATE----- to -----END CERTIFICATE-----";

/// Whether Amazon names this host, and so signs its certificate: only the name's end says so.
fn is_amazons(host: &str) -> bool {
	host.trim_end_matches('.')
		.to_ascii_lowercase()
		.ends_with(".rds.amazonaws.com")
}

/// How the certificate of `host` is checked. `given`: the source's own authority, as PEM. `amazons`: `AMAZON_RDS`.
pub fn tls(host: &str, given: Option<&[u8]>, amazons: &'static [u8]) -> SslOpts {
	// The connection goes to the address checked; the certificate is verified for the name.
	let tls = SslOpts::default().with_danger_tls_hostname_override(Some(host.to_string()));
	match given {
		Some(pem) => tls
			.with_disable_built_in_roots(true)
			.with_root_certs(vec![pem.to_vec().into()]),
		None if is_amazons(host) => tls.with_root_certs(vec![amazons.into()]),
		None => tls,
	}
}

/// A source's `ca_certificate`, each certificate in it one that others can be checked against, or the sentence that says
/// what it should be. Read before the first connection, which would only say that the server's own is not trusted.
pub fn given(pem: &str) -> Result<Vec<u8>, String> {
	let mut store = RootCertStore::empty();
	for cert in CertificateDer::pem_slice_iter(pem.as_bytes()) {
		let cert = cert.map_err(|_| NOT_ONE.to_string())?;
		store.add(cert).map_err(|_| NOT_ONE.to_string())?;
	}
	if store.is_empty() {
		return Err(NOT_ONE.to_string());
	}
	Ok(pem.as_bytes().to_vec())
}

#[cfg(test)]
mod tests;
