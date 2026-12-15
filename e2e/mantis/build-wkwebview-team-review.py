# SPDX-License-Identifier: GPL-3.0-only
"""Build a throwaway copy of the self-signed app with the team WKWebView DOM driver."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
WEB = ROOT / "mantis/web"
NATIVE = WEB / "src-tauri"
DRIVER = Path(__file__).with_name("wkwebview-team-review.rs").resolve()
SETUP = b"            desktop_monitor::start(app.handle());"


def main():
    base = Path(sys.argv[1]).resolve(strict=True)
    destination = Path(sys.argv[2]).resolve()
    if destination.exists():
        raise FileExistsError(destination)

    target = Path(os.environ.get("CARGO_TARGET_DIR", NATIVE / "target")).resolve()
    with ExitStack() as cleanup:
        if len(sys.argv) == 4 and sys.argv[3] == "--reuse-signed-frontend":
            # Only the local launcher comes from this bundle. The fixture's
            # Go Portal serves the separate source-built team frontend.
            target.mkdir(parents=True, exist_ok=True)
            for directory in {WEB, target, destination.parent, Path(tempfile.gettempdir())}:
                if shutil.disk_usage(directory).free < 5 * 1024**3:
                    raise RuntimeError(f"At least 5 GiB of free build space is required at {directory}")
            frontend = WEB / "dist"
            frontend.mkdir()
            cleanup.callback(shutil.rmtree, frontend)
            signed_frontend = base / "Contents/Resources/web"
            if not (signed_frontend / "index.html").is_file():
                raise FileNotFoundError("The signed application lacks its bundled local frontend")
            subprocess.run(["codesign", "--verify", "--deep", "--strict", base], check=True)
            shutil.copytree(signed_frontend, frontend, dirs_exist_ok=True)
        elif len(sys.argv) == 3:
            subprocess.run(["npm", "--prefix", WEB, "run", "build"], check=True)
        else:
            raise ValueError("expected signed bundle, output bundle and optional --reuse-signed-frontend")

        main_rs = NATIVE / "src/main.rs"
        original = main_rs.read_bytes()
        if original.count(SETUP) != 1:
            raise RuntimeError("Unable to locate the Tauri acceptance driver setup")
        patched = original.replace(SETUP, SETUP + b"\n            team_acceptance::start(app.handle());")
        module = f"\n#[path = {json.dumps(str(DRIVER))}]\nmod team_acceptance;\n".encode()
        temporary = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="mantis-wk-team-executable-"))
        executable = Path(temporary) / "mantis-desktop"
        main_rs.write_bytes(patched + module)
        try:
            subprocess.run(["cargo", "build", "--offline", "--locked", "--features", "tauri/custom-protocol",
                            "--manifest-path", NATIVE / "Cargo.toml", "--target-dir", target], check=True)
            shutil.copy2(target / "debug/mantis-desktop", executable)
        finally:
            if main_rs.read_bytes() == patched + module:
                main_rs.write_bytes(original)
        subprocess.run(["cp", "-cR", base, destination], check=True)
        shutil.copy2(executable, destination / "Contents/MacOS")
        subprocess.run(["codesign", "--force", "--deep", "--sign", "-", destination], check=True)
        subprocess.run(["codesign", "--verify", "--deep", "--strict", destination], check=True)


if __name__ == "__main__":
    main()
