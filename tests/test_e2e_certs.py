"""Check the local E2E certificate generator without touching the Compose files."""

import shutil
import ssl
import subprocess

import pytest

from e2e_tests import certs


@pytest.mark.unit
def test_generate_e2e_certificates(tmp_path):
    """Verify key pairs and the CA chain for every address used by the E2E stack."""
    if not shutil.which("openssl"):
        pytest.skip("OpenSSL 3 or later is required")
    version = subprocess.check_output(["openssl", "version"], text=True)
    if not version.startswith("OpenSSL ") or int(version.split()[1].split(".")[0]) < 3:
        pytest.skip("OpenSSL 3 or later is required")

    output = tmp_path / "certs"
    certs.generate_certificates(output)
    assert {str(p.relative_to(output)) for p in output.rglob("*") if p.is_file()} == {
        "ca/ca.crt", "ca/ca.key", "es01/es01.crt", "es01/es01.key",
    }
    for name in ("ca", "es01"):
        key = output / name / f"{name}.key"
        assert key.read_bytes().startswith(b"-----BEGIN RSA PRIVATE KEY-----") # pragma: allowlist-secret
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(key.with_suffix(".crt"), key)
    for option, address in (
        ("-verify_hostname", "es01"),
        ("-verify_hostname", "localhost"),
        ("-verify_ip", "127.0.0.1"),
    ):
        subprocess.run(
            ["openssl", "verify", "-CAfile", "ca/ca.crt", option, address, "es01/es01.crt"],
            cwd=output, check=True,
        )

    old_ca = (output / "ca/ca.crt").read_bytes()
    certs.generate_certificates(output, force=True)
    assert (output / "ca/ca.crt").read_bytes() != old_ca


@pytest.mark.unit
def test_existing_key_prevents_partial_replacement(tmp_path):
    """Refuse to replace any part of an existing set without explicit consent."""
    key = tmp_path / "es01/es01.key"
    key.parent.mkdir()
    key.write_bytes(b"existing")
    with pytest.raises(FileExistsError, match="--force"):
        certs.generate_certificates(tmp_path)
    assert key.read_bytes() == b"existing"
    assert not (tmp_path / "ca").exists()
