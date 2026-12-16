"""Private TLS endpoint for the original unshare + netem speed test."""

import base64
import ipaddress
import json
import sys
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path

from binary import Binary, PIPE, TABLE
from fixture import project


def certificate(directory):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization as pem
    from cryptography.hazmat.primitives.asymmetric import ec

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME,"localhost")])
    now = datetime.now(timezone.utc)
    ip = x509.IPAddress(ipaddress.ip_address("127.0.0.1"))
    cert = (x509.CertificateBuilder().issuer_name(name).subject_name(name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now-timedelta(minutes=1)).not_valid_after(now+timedelta(hours=1))
            .add_extension(x509.SubjectAlternativeName([ip]), False).sign(key,hashes.SHA256()))
    (directory/"tls.pem").write_bytes(cert.public_bytes(pem.Encoding.PEM))
    (directory/"key.pem").write_bytes(key.private_bytes(pem.Encoding.PEM,pem.PrivateFormat.PKCS8,pem.NoEncryption()))


class Endpoint(Binary):
    name = "example"

    def __init__(self, resources, directory):
        cli = resources.enter_context(project(None,None,PIPE,"",persistent=directory,nodes=0,tls=certificate))
        self.clients = cli.address
        self.close = resources.close
        super().__init__(cli)

    def project(self):
        return self

    def get(self, ref):
        assert ref == "t.b"
        rows = self.cli("sql",f'SELECT b FROM "{TABLE}"',branch="t",many=True)
        assert len(rows)==256
        return [base64.b64decode(r["b"]) for r in rows]


def exercise(home):
    import conftest
    import test_link

    with ExitStack() as stack:
        def start(directory, nodes):
            nonlocal endpoint
            endpoint = Endpoint(stack,directory)
            return endpoint
        endpoint = None
        conftest.Cluster = start
        test_link.fg.project = lambda name, cluster: endpoint
        return test_link.netem(home)


if __name__ == "__main__":
    print(json.dumps(exercise(sys.argv[1])))
