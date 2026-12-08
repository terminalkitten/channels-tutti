import datetime
import ipaddress
import socket
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from channels_tutti import TuttiLayer

# Built in Python, not with the openssl CLI: OpenSSL 1.1 on macOS runners
# duplicates basicConstraints (config + -addext), which rustls rejects.
Issuer = tuple[x509.Name, ec.EllipticCurvePrivateKey]


def key_usage(*, sign: bool = False, ca: bool = False) -> x509.KeyUsage:
    return x509.KeyUsage(
        digital_signature=sign,
        content_commitment=False,
        key_encipherment=False,
        data_encipherment=False,
        key_agreement=False,
        key_cert_sign=ca,
        crl_sign=ca,
        encipher_only=False,
        decipher_only=False,
    )


def write_cert(
    d: Path, name: str, issuer: Issuer | None, extensions: list[tuple[x509.ExtensionType, bool]]
) -> Issuer:
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    issuer_name, issuer_key = issuer or (subject, key)
    now = datetime.datetime.now(datetime.UTC)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer_name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=2))
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
    )
    if issuer is not None:
        aki = x509.AuthorityKeyIdentifier.from_issuer_public_key(issuer_key.public_key())
        builder = builder.add_extension(aki, critical=False)
    for ext, critical in extensions:
        builder = builder.add_extension(ext, critical=critical)
    cert = builder.sign(issuer_key, hashes.SHA256())
    (d / f"{name}.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    (d / f"{name}.key").write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return subject, key


def make_ca(d: Path, name: str) -> Issuer:
    return write_cert(
        d,
        name,
        None,
        [(x509.BasicConstraints(ca=True, path_length=None), True), (key_usage(ca=True), True)],
    )


def make_leaf(d: Path, name: str, ca: Issuer, *extra: x509.ExtensionType) -> None:
    write_cert(
        d,
        name,
        ca,
        [
            (x509.BasicConstraints(ca=False, path_length=None), True),
            (key_usage(sign=True), True),
            *((ext, False) for ext in extra),
        ],
    )


@pytest.fixture(scope="module")
def certs(tmp_path_factory) -> Path:
    d = tmp_path_factory.mktemp("certs")
    ca, rogue = make_ca(d, "ca"), make_ca(d, "rogue")
    client_auth = x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH])
    make_leaf(
        d,
        "server",
        ca,
        x509.SubjectAlternativeName(
            [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
        ),
        x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]),
    )
    make_leaf(d, "client", ca, client_auth)
    make_leaf(d, "intruder", rogue, client_auth)
    return d


@pytest.fixture
def broker_url(start_broker, certs) -> str:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    start_broker(
        *("--listen", f"tcp://127.0.0.1:{port}"),
        *("--tls-cert", str(certs / "server.pem"), "--tls-key", str(certs / "server.key")),
        *("--tls-client-ca", str(certs / "ca.pem")),
    )
    return f"tcp://127.0.0.1:{port}"


def layer(url: str, tls: dict | None) -> TuttiLayer:
    return TuttiLayer(hosts=[url], tls=tls, connect_timeout=1)


async def test_mtls_round_trip(broker_url, certs):
    tls = {
        "ca": str(certs / "ca.pem"),
        "cert": str(certs / "client.pem"),
        "key": str(certs / "client.key"),
        "server_name": "localhost",
    }
    a, b = layer(broker_url, tls), layer(broker_url, tls)
    channel = await b.new_channel()
    await a.send(channel, {"type": "m"})
    assert await b.receive(channel) == {"type": "m"}


@pytest.mark.parametrize(
    "tls",
    [
        None,
        {"ca": "ca.pem"},
        {"ca": "ca.pem", "cert": "intruder.pem", "key": "intruder.key"},
        {"ca": "rogue.pem", "cert": "client.pem", "key": "client.key"},
    ],
    ids=["plaintext", "no-client-cert", "untrusted-client-cert", "untrusted-broker"],
)
async def test_rejected_clients(broker_url, certs, tls):
    if tls is not None:
        tls = {k: str(certs / v) for k, v in tls.items()}
    with pytest.raises(ConnectionError):
        await layer(broker_url, tls).send("worker", {"type": "m"})


@pytest.mark.parametrize(
    ("tls", "match"),
    [
        ({}, 'needs a "ca"'),
        ({"ca": "ca.pem", "cert": "client.pem"}, "go together"),
        ({"ca": "ca.pem", "verify": "no"}, "unknown tls setting"),
        ({"ca": "missing.pem"}, "missing.pem"),
    ],
)
def test_bad_tls_settings(certs, tls, match):
    tls = {k: str(certs / v) if v.endswith(".pem") else v for k, v in tls.items()}
    with pytest.raises(ValueError, match=match):
        TuttiLayer(hosts=["tcp://127.0.0.1:1"], tls=tls)
