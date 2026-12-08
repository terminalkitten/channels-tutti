"""TLS and mTLS over TCP, with certificates from a throwaway CA (openssl CLI)."""

import socket
import subprocess
from pathlib import Path

import pytest

from channels_tutti import TuttiLayer


def openssl(*args: str, cwd: Path) -> None:
    subprocess.run(["openssl", *args], cwd=cwd, check=True, capture_output=True)  # noqa: S603, S607


def make_ca(d: Path, name: str) -> None:
    openssl(
        *("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"),
        *("-nodes", "-keyout", f"{name}.key", "-out", f"{name}.pem", "-days", "2"),
        *("-subj", f"/CN={name}"),
        *("-addext", "basicConstraints=critical,CA:TRUE"),
        *("-addext", "keyUsage=critical,keyCertSign"),
        cwd=d,
    )


def make_leaf(d: Path, name: str, ca: str, ext: str) -> None:
    (d / f"{name}.ext").write_text(ext)
    openssl(
        *("req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"),
        *("-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", f"/CN={name}"),
        cwd=d,
    )
    openssl(
        *("x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key"),
        *("-CAcreateserial", "-out", f"{name}.pem", "-days", "2"),
        *("-extfile", f"{name}.ext"),
        cwd=d,
    )


@pytest.fixture(scope="module")
def certs(tmp_path_factory) -> Path:
    d = tmp_path_factory.mktemp("certs")
    make_ca(d, "ca")
    make_ca(d, "rogue")
    server_ext = "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n"
    make_leaf(d, "server", "ca", server_ext)
    make_leaf(d, "client", "ca", "extendedKeyUsage=clientAuth\n")
    make_leaf(d, "intruder", "rogue", "extendedKeyUsage=clientAuth\n")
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
        None,  # plaintext to a TLS port
        {"ca": "ca.pem"},  # no client certificate
        {"ca": "ca.pem", "cert": "intruder.pem", "key": "intruder.key"},  # untrusted CA
        {"ca": "rogue.pem", "cert": "client.pem", "key": "client.key"},  # doesn't trust broker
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
