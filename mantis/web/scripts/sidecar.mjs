import { execFileSync } from "node:child_process";
import { mkdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";

const root = fileURLToPath(new URL("../", import.meta.url));
const host = /^host: (.+)$/m.exec(
  execFileSync("rustc", ["-vV"], { encoding: "utf8" }),
)?.[1];
const target =
  process.env.TAURI_ENV_TARGET_TRIPLE || process.env.CARGO_BUILD_TARGET || host;
const os = target?.includes("-apple-darwin")
  ? "darwin"
  : target?.includes("-windows-")
    ? "windows"
    : target?.includes("-linux-")
      ? "linux"
      : undefined;
const arch = target?.startsWith("aarch64-")
  ? "arm64"
  : target?.startsWith("x86_64-")
    ? "amd64"
    : undefined;
if (!os || !arch) throw new Error(`Unsupported sidecar target: ${target}`);
const directory = resolve(root, "src-tauri", "binaries");
mkdirSync(directory, { recursive: true });
execFileSync(
  "go",
  [
    "build",
    "-trimpath",
    "-o",
    resolve(directory, `mantis-hub-${target}${os === "windows" ? ".exe" : ""}`),
    "./cmd/mantis-hub",
  ],
  {
    cwd: resolve(root, ".."),
    env: { ...process.env, CGO_ENABLED: "0", GOOS: os, GOARCH: arch },
    stdio: "inherit",
  },
);
