#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use rustls_pki_types::{PrivatePkcs8KeyDer, ServerName};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::{crypto, ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;
use tokio_util::codec::Framed;
use tokio_util::codec::LengthDelimitedCodec;
use tutti_broker::config::Config;
use tutti_broker::Server;
use tutti_protocol::{codec, decode, encode, Frame, PROTOCOL_VERSION};

const WAIT: Duration = Duration::from_secs(2);

struct Ca {
    cert: Certificate,
    issuer: Issuer<'static, KeyPair>,
}

fn params(cn: &str, sans: &[&str]) -> CertificateParams {
    let sans = sans.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let mut p = CertificateParams::new(sans).unwrap();
    p.distinguished_name = rcgen::DistinguishedName::new();
    p.distinguished_name.push(DnType::CommonName, cn);
    p
}

fn ca(cn: &str) -> Ca {
    let mut p = params(cn, &[]);
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let key = KeyPair::generate().unwrap();
    let cert = p.self_signed(&key).unwrap();
    Ca {
        cert,
        issuer: Issuer::new(p, key),
    }
}

/// A fresh key and certificate for `cn`, signed by `ca`.
fn leaf(ca: &Ca, cn: &str, eku: ExtendedKeyUsagePurpose) -> (Certificate, KeyPair) {
    let mut p = params(cn, &["localhost"]);
    p.extended_key_usages = vec![eku];
    let key = KeyPair::generate().unwrap();
    let cert = p.signed_by(&key, &ca.issuer).unwrap();
    (cert, key)
}

struct Broker {
    _dir: TempDir,
    addr: SocketAddr,
    ca: Ca,
    stop: oneshot::Sender<()>,
}

async fn broker() -> Broker {
    let dir = tempfile::tempdir().unwrap();
    let ca = ca("tutti test ca");
    let (cert, key) = leaf(&ca, "broker", ExtendedKeyUsagePurpose::ServerAuth);
    let write = |name: &str, body: String| {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        path.display().to_string()
    };
    let (cert, key, client_ca) = (
        write("broker.pem", cert.pem()),
        write("broker.key", key.serialize_pem()),
        write("ca.pem", ca.cert.pem()),
    );
    let args = [
        "tutti-broker",
        "--listen",
        "tcp://127.0.0.1:0",
        "--tls-cert",
        &cert,
        "--tls-key",
        &key,
        "--tls-client-ca",
        &client_ca,
    ];
    let server = Server::bind(&Config::try_parse_from(args).unwrap())
        .await
        .unwrap();
    let addr = server.tcp_addrs()[0];
    let (stop, stopped) = oneshot::channel();
    tokio::spawn(server.run(async {
        let _ = stopped.await;
    }));
    Broker {
        _dir: dir,
        addr,
        ca,
        stop,
    }
}

type Client = Framed<TlsStream<TcpStream>, LengthDelimitedCodec>;

impl Broker {
    /// Connects as a client certificate for `cn` from `ca` and says HELLO with
    /// `proc_key`, returning the reply.
    async fn hello(&self, ca: &Ca, cn: &str, proc_key: &str) -> (Client, Frame) {
        let (cert, key) = leaf(ca, cn, ExtendedKeyUsagePurpose::ClientAuth);
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.cert.der().clone()).unwrap();
        let provider = Arc::new(crypto::aws_lc_rs::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .unwrap();
        let tcp = TcpStream::connect(self.addr).await.unwrap();
        let tls = TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let mut c = Framed::new(tls, codec(1 << 20));
        assert!(matches!(next(&mut c).await, Frame::Challenge { .. }));
        let hello = Frame::Hello {
            version: PROTOCOL_VERSION,
            proc_key: proc_key.into(),
            auth: Bytes::new(),
        };
        c.send(encode(&hello)).await.unwrap();
        let reply = next(&mut c).await;
        (c, reply)
    }
}

async fn next(c: &mut Client) -> Frame {
    let body = timeout(WAIT, c.next())
        .await
        .expect("timed out")
        .expect("closed")
        .unwrap();
    decode(&body.freeze()).unwrap()
}

fn in_use() -> Frame {
    Frame::Goodbye {
        reason: "proc_key_in_use".into(),
    }
}

/// Connects as `cn`, then disconnects, leaving `proc_key` in its grace window.
async fn leave(b: &Broker, cn: &str, proc_key: &str) {
    let (c, welcome) = b.hello(&b.ca, cn, proc_key).await;
    assert!(matches!(welcome, Frame::Welcome { .. }));
    drop(c);
    tokio::time::sleep(Duration::from_millis(200)).await;
}

#[tokio::test]
async fn grace_window_refuses_another_certificate() {
    let b = broker().await;
    leave(&b, "app", "p!").await;
    let (_c, reply) = b.hello(&b.ca, "intruder", "p!").await;
    assert_eq!(reply, in_use());
    let _ = b.stop.send(());
}

#[tokio::test]
async fn grace_window_admits_a_reissued_certificate() {
    let b = broker().await;
    leave(&b, "app", "p!").await;
    let (_other, reply) = b.hello(&b.ca, "intruder", "p!").await;
    assert_eq!(reply, in_use());
    // A new key and certificate under the same name.
    let (_c, reply) = b.hello(&b.ca, "app", "p!").await;
    assert!(matches!(reply, Frame::Welcome { .. }), "{reply:?}");
    let _ = b.stop.send(());
}

#[tokio::test]
async fn connected_key_refuses_another_certificate() {
    let b = broker().await;
    let (_app, welcome) = b.hello(&b.ca, "app", "p!").await;
    assert!(matches!(welcome, Frame::Welcome { .. }));
    let (_c, reply) = b.hello(&b.ca, "intruder", "p!").await;
    assert_eq!(reply, in_use());
    let _ = b.stop.send(());
}
