# SPDX-License-Identifier: GPL-3.0-only
"""Exercise the native portal preflight over HTTPS with a temporary, private CA."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import runpy
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import urllib.request

serve = runpy.run_path(str(Path(__file__).with_name("portal-browser.py")))['serve']

ROOT = Path(__file__).resolve().parents[2]
MOUNT = "/team/mantis"


def generate_certificates(directory):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=directory, stdout=subprocess.PIPE,
                       stderr=subprocess.PIPE, check=True)

    openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=Mantis acceptance CA", "-addext", "basicConstraints=critical,CA:TRUE",
            "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=127.0.0.1",
            "-keyout", "server.key", "-out", "server.csr")
    (directory / "server.ext").write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "subjectAltName=IP:127.0.0.1\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
    )
    openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-CAcreateserial", "-days", "1", "-extfile", "server.ext", "-out", "server.pem")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / "server.pem", directory / "server.key")
    return context


@contextmanager
def https_portal(upstream, context):
    metadata_path = MOUNT + "/api/mantis-portal"

    class Terminator(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            if self.path not in (metadata_path, "/future/api/mantis-portal"):
                self.send_error(404)
                return
            if self.headers.get("Cookie") or self.headers.get("Authorization"):
                self.send_error(400)
                return
            with urllib.request.urlopen(upstream + metadata_path, timeout=4) as response:
                data = json.load(response)
            if self.path.startswith("/future/"):
                data.update(mount="/future", protocol_version=2)
            body = json.dumps(data).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Terminator) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"https://127.0.0.1:{server.server_port}{MOUNT}/"
        finally:
            server.shutdown()
            thread.join()


def main():
    gateway = Path(sys.argv[1]).resolve(strict=True)
    web = Path(sys.argv[2]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="mantis-team-tls-") as temporary:
        root = Path(temporary)
        tls = generate_certificates(root)
        members = root / "members.json"
        members.write_text('{"members":[]}')
        with serve([gateway, "-listen", "127.0.0.1:0", "-mount", MOUNT,
                    "-hub", "http://127.0.0.1:1", "-execution", "http://127.0.0.1:1",
                    "-web-dir", web, "-team-members", members],
                   root / "portal.log", r"Mantis portal listening at (127\.0\.0\.1:\d+)") as upstream:
            with https_portal(upstream, tls) as base:
                env = dict(os.environ, MANTIS_TEAM_TEST_HTTPS=base,
                           MANTIS_TEAM_TEST_CA=str(root / "ca.pem"))
                subprocess.run(["cargo", "test", "--offline", "--manifest-path", ROOT / "mantis/web/src-tauri/Cargo.toml",
                                "verifies_team_portal_certificate_and_protocol_over_tls", "--", "--ignored", "--nocapture"],
                               cwd=ROOT, env=env, check=True)


if __name__ == "__main__":
    main()
