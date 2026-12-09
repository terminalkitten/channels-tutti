use std::io;
use std::path::Path;
use std::sync::Arc;

use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{crypto, RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;

fn bad(path: &Path, e: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("{}: {e}", path.display()),
    )
}

fn certs(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|e| bad(path, e))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| bad(path, e))?;
    if certs.is_empty() {
        return Err(bad(path, "no certificates found"));
    }
    Ok(certs)
}

/// An acceptor for `--tls-cert` / `--tls-key`, requiring client certificates that chain
/// to `client_ca` when it's given (mTLS).
pub fn acceptor(cert: &Path, key: &Path, client_ca: Option<&Path>) -> io::Result<TlsAcceptor> {
    let provider = Arc::new(crypto::aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?;
    let builder = match client_ca {
        Some(ca) => {
            let mut roots = RootCertStore::empty();
            for cert in certs(ca)? {
                roots.add(cert).map_err(|e| bad(ca, e))?;
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(roots.into(), provider)
                .build()
                .map_err(|e| bad(ca, e))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| bad(key, e))?;
    let config = builder
        .with_single_cert(certs(cert)?, key)
        .map_err(|e| bad(cert, e))?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Who a client certificate identifies: its issuer and subject names. A certificate
/// re-issued to the same name, with a new key, keeps the identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerId(Arc<[u8]>);

impl PeerId {
    /// From the raw DER issuer and subject names.
    pub(crate) fn from_names(issuer: &[u8], subject: &[u8]) -> Self {
        let len = u32::try_from(issuer.len()).unwrap_or(u32::MAX);
        let mut id = Vec::with_capacity(4 + issuer.len() + subject.len());
        id.extend_from_slice(&len.to_be_bytes());
        id.extend_from_slice(issuer);
        id.extend_from_slice(subject);
        Self(id.into())
    }

    /// The identity of a verified peer's certificate chain, if its leaf parses.
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn from_bytes(id: &[u8]) -> Self {
        Self(id.into())
    }

    pub(crate) fn of(chain: &[CertificateDer<'_>]) -> Option<Self> {
        let cert = webpki::EndEntityCert::try_from(chain.first()?).ok()?;
        Some(Self::from_names(cert.issuer(), cert.subject()))
    }
}
