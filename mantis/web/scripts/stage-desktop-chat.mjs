// SPDX-License-Identifier: GPL-3.0-only
import { execFileSync } from "node:child_process";
import { cpSync, existsSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

const repository = fileURLToPath(new URL("../../../", import.meta.url));
const chatbot = resolve(repository, "chatbot");
const output = resolve(repository, "mantis/web/public/chatbot");
const npm = process.env.npm_execpath;
if (!npm) throw new Error("Run the desktop build through npm.");

function run(args) {
  execFileSync(process.execPath, [npm, "--prefix", chatbot, ...args], { stdio: "inherit" });
}

if (!existsSync(resolve(chatbot, "node_modules/vite/package.json"))) {
  run(["ci", "--include=dev", "--no-audit", "--no-fund"]);
}
run(["--ignore-scripts", "run", "build"]);
rmSync(output, { force: true, recursive: true });
cpSync(resolve(repository, "web/native-chat"), output, { recursive: true });
