// SPDX-License-Identifier: GPL-3.0-only
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

const sdk = fileURLToPath(new URL("../../../sdk/rust/", import.meta.url));
const output = fileURLToPath(new URL("../src/execution/generated/", import.meta.url));
const studio = fileURLToPath(new URL("../../../web/execution-sdk/", import.meta.url));
const target = resolve(process.env.CARGO_TARGET_DIR || resolve(sdk, "target"));
const lock = readFileSync(resolve(sdk, "Cargo.lock"), "utf8");
const version = /^name = "wasm-bindgen"\nversion = "([^"\n]+)"/m.exec(lock)?.[1];
let installed;
try {
  installed = execFileSync("wasm-bindgen", ["--version"], { encoding: "utf8" }).trim();
} catch {
  // The error below provides the Cargo command used by CI and local builds.
}
if (!version || installed !== `wasm-bindgen ${version}`) {
  throw new Error(`Install the pinned wasm-bindgen CLI with cargo install wasm-bindgen-cli --version ${version} --locked`);
}
execFileSync("cargo", ["build", "--manifest-path", resolve(sdk, "Cargo.toml"), "--target-dir", target,
  "--lib", "--target", "wasm32-unknown-unknown", "--release", "--locked", "--no-default-features"], { stdio: "inherit" });
const staging = mkdtempSync(resolve(target, "execution-bindings-"));
try {
  execFileSync("wasm-bindgen", ["--target", "web", "--out-dir", staging, "--out-name", "mantis_execution",
    resolve(target, "wasm32-unknown-unknown", "release", "mantis_sdk.wasm")], { stdio: "inherit" });
  mkdirSync(output, { recursive: true });
  mkdirSync(studio, { recursive: true });
  for (const name of readdirSync(staging)) {
    copyFileSync(resolve(staging, name), resolve(output, name));
  }
  for (const name of ["mantis_execution.js", "mantis_execution_bg.wasm"]) {
    copyFileSync(resolve(staging, name), resolve(studio, name));
  }
} finally {
  rmSync(staging, { recursive: true, force: true });
}
