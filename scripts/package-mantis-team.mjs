// SPDX-License-Identifier: GPL-3.0-only
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { cp, lstat, mkdir, mkdtemp, readFile, readdir, realpath, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join, posix, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

if (!process.argv[2]) throw new Error("Provide the Mantis build directory");
const repository = await realpath(fileURLToPath(new URL("../", import.meta.url)));
const build = resolve(process.argv[2]);
const archive = join(build, "mantis-team.tar.gz");
const binaries = ["mantis-hub", "mantis-execution", "mantis-portal", "mantis-runner", "mantis-gate-mcp"];
const receiptDirectory = "openspec/changes/port-execution-storage-and-sdk";
const reverseGuides = [
  "mongodb-mysql-reverse-source-fence.md",
  "mongodb-mysql-reverse-stage-input.md",
  "mongodb-mysql-reverse-candidate.md",
  "mongodb-mysql-reverse-runtime-handoff.md",
  "scylladb-mysql-reverse-candidate.md",
];
const receiptNames = new Set([
  "mantis-scylla-v26-tls-r5-verification-receipt.json",
  "mongodb-business-evidence-verification-receipt.json",
  "mongodb-execution-rf3-controlled-abba-receipt.json",
  "mongodb-fixed-gate-rejection-http-receipt.json",
  "mongodb-mysql-reverse-candidate-verification-receipt.json",
  "mongodb-mysql-reverse-runtime-handoff-verification-receipt.json",
  "mongodb-v18-issue-closure-receipt.json",
  "mongodb-v18-issue-dispatch-storage-receipt.json",
  "mongodb-v18-issue-task-history-reconciliation-receipt.json",
  "mongodb-v18-issue-task-progress-receipt.json",
  "mongodb-v18-manual-issue-dispatch-receipt.json",
  "mongodb-v19-issue-deletion-receipt.json",
  "mongodb-v20-project-issue-calendar-receipt.json",
  "mongodb-v21-tauri-wkwebview-schedule-verification-receipt.json",
  "mysql-mongodb-guarded-worker-handoff-receipt.json",
  "mysql-postgres-durable-migration-batch-receipt.json",
  "mysql-postgres-frozen-keyed-project-stage-receipt.json",
  "mysql-postgres-log-cursor-stage-receipt.json",
  "mysql-postgres-nested-run-families-stage-receipt.json",
  "mysql-postgres-offline-stage-receipt.json",
  "mysql-postgres-ownerless-project-stage-receipt.json",
  "mysql-postgres-readonly-migration-plan-receipt.json",
  "mysql-postgres-unkeyed-project-stage-receipt.json",
  "mysql-postgres-v5-execution-cutover-receipt.json",
  "mysql-scylladb-issue-dispatch-handoff-live-verification-receipt.json",
  "mysql-scylladb-v23-offline-operator-cli-receipt.json",
  "mysql-scylladb-v23-offline-stage-receipt.json",
  "mysql-scylladb-v24-guarded-worker-handoff-receipt.json",
  "postgres-mysql-readonly-reverse-plan-receipt.json",
  "postgres-mysql-reverse-runtime-handoff-receipt.json",
  "scylladb-execution-middle-authority-capacity-receipt.json",
  "scylladb-execution-middle-authority-capacity-repeat-receipt.json",
  "scylladb-execution-native-cleanup-recovery-receipt.json",
  "scylladb-issue-dispatch-baseline-reverse-verification-receipt.json",
  "scylladb-mysql-native-issue-return-live-verification-receipt.json",
  "scylladb-mysql-native-issue-reverse-live-verification-receipt.json",
  "scylladb-mysql-reconciliation-preflight-verification-receipt.json",
  "scylladb-mysql-reverse-candidate-verification-receipt.json",
  "scylladb-mysql-reverse-source-fence-receipt.json",
  "scylladb-mysql-reverse-typed-rows-verification-receipt.json",
  "scylladb-mysql-runner-history-055-verification-receipt.json",
  "scylladb-mysql-runner-history-catalog-054-verification-receipt.json",
  "scylladb-native-issue-project-restore-v27-component-receipt.json",
  "scylladb-native-issue-project-restore-v27-live-receipt.json",
  "scylladb-return-056-worker-process-verification-receipt.json",
  "scylladb-v17-issue-execution-closure-receipt.json",
  "scylladb-v18-issue-dispatch-receipt.json",
  "scylladb-v19-issue-deletion-receipt.json",
  "scylladb-v20-native-issue-calendar-receipt.json",
  "scylladb-v21-project-auto-runner-receipt.json",
  "scylladb-v25-protected-git-https-receipt.json",
  "scylladb-worker-process-v28-live-receipt.json",
  "scylladb-worker-workload-v28-live-receipt.json",
  "scylladb-zero-attempt-reverse-verification-receipt.json",
]);
const checkoutReferences = new Set([
  ".github/workflows/mantis-team-release-capacity.yml",
  "docs/mantis/verification.md",
  "e2e/mantis/portal-browser.py",
  "mantis/deploy/scylladb/README.md",
  "openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md",
  "openspec/changes/complete-mantis-hub-capabilities-and-storage/design.md",
  `${receiptDirectory}/delivery-plan.md`,
]);
const archiveLinks = new Map([
  ["mantis/database-operations.md", "database-operations.md"],
  ["mantis/README.md#分离数据库角色", "README.md#hub-初始化与启动"],
  ["mantis/README.md#sqlite-切换前冻结", "hub-database-cutover.md#sqlite-切换前冻结"],
  ...reverseGuides.map(name => [`${receiptDirectory}/${name}`, name]),
]);

function git(...args) {
  return execFileSync("git", args, { cwd: repository, encoding: "utf8" }).trim();
}

async function checksums(directory, root = directory) {
  const filenames = [];
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) {
      filenames.push(...await checksums(path, root));
      continue;
    }
    const hash = createHash("sha256");
    for await (const chunk of createReadStream(path)) hash.update(chunk);
    filenames.push(`${hash.digest("hex")}  ${relative(root, path)}`);
  }
  return filenames;
}

async function readGuideFile(filename) {
  const path = join(repository, filename);
  if (await realpath(path) !== path || !(await lstat(path)).isFile()) {
    throw new Error(`Package documentation must be a regular source file: ${filename}`);
  }
  return readFile(path);
}

function renderGuide(markdown, source, receipts) {
  // The published guides use inline Markdown links with unspaced destinations.
  return markdown.replace(/\[([^\]\n]+)\]\(([^()\s]+)\)/g, (link, label, href) => {
    if (href.startsWith("#") || /^https?:\/\//.test(href)) return link;
    const fragmentStart = href.indexOf("#");
    const pathname = fragmentStart < 0 ? href : href.slice(0, fragmentStart);
    const fragment = fragmentStart < 0 ? "" : href.slice(fragmentStart);
    const directory = posix.dirname(source);
    const filename = posix.join(directory, pathname);
    if (filename === ".." || filename.startsWith("../") || pathname !== posix.relative(directory, filename)) {
      throw new Error(`Invalid package guide link in ${source}: ${href}`);
    }
    const key = filename + fragment;
    const archiveLink = archiveLinks.get(key);
    if (archiveLink) return `[${label}](${archiveLink})`;
    if (checkoutReferences.has(filename)) return `${label}（源码 \`${key}\`）`;
    const name = posix.basename(filename);
    if (posix.dirname(filename) === receiptDirectory && receiptNames.has(name) && !fragment) {
      receipts.add(name);
      return `[${label}](evidence/${name})`;
    }
    throw new Error(`Unmapped package guide link in ${source}: ${href}`);
  });
}

async function stageGuides(contents) {
  const receipts = new Set();
  for (const [source, target] of [
    ["docs/mantis/team-deployment.md", "README.md"],
    ["mantis/database-operations.md", "database-operations.md"],
  ]) {
    const markdown = (await readGuideFile(source)).toString("utf8");
    await writeFile(join(contents, target), renderGuide(markdown, source, receipts));
  }
  for (const name of reverseGuides) {
    const source = `${receiptDirectory}/${name}`;
    const markdown = (await readGuideFile(source)).toString("utf8");
    const guide = renderGuide(markdown, source, receipts).replace(/^mantis-execution /gm, "./mantis-execution ");
    await writeFile(join(contents, name), guide);
  }
  const hubSource = "mantis/README.md";
  const hubReadme = (await readGuideFile(hubSource)).toString("utf8");
  const headings = [...hubReadme.matchAll(/^#{1,3} (.+)$/gm)];
  const first = headings.findIndex(([, title]) => title === "SQLite 切换前冻结");
  const last = headings.findIndex(([, title]) => title === "封存 PostgreSQL 并激活 SQLite");
  if (first < 0 || last <= first || !headings[last + 1]) {
    throw new Error("Missing Hub SQLite/PostgreSQL cutover instructions");
  }
  const cutover = hubReadme.slice(headings[first].index, headings[last + 1].index)
    .replace(/^### /gm, "## ").replaceAll("mantis-hub ", "./mantis-hub ");
  await writeFile(join(contents, "hub-database-cutover.md"),
    "# Mantis Hub SQLite 与 PostgreSQL 切换\n\n从团队包的解压目录运行以下命令。\n\n" + renderGuide(cutover, hubSource, receipts));

  if (receipts.size === 0) return;
  const evidence = join(contents, "evidence");
  await mkdir(evidence);
  for (const name of [...receipts].sort()) {
    const bytes = await readGuideFile(`${receiptDirectory}/${name}`);
    await writeFile(join(evidence, name), bytes);
  }
}

await mkdir(build, { recursive: true });
const staging = await mkdtemp(join(build, "team-package."));
const contents = join(staging, "mantis-team");

try {
  const copy = [
    ...binaries.map(name => [join(build, name), name]),
    ...["LICENSE", "LICENSE.loopforge", "LICENSES.md", "THIRD_PARTY_NOTICES.md", "third_party/go/THIRD_PARTY_NOTICES.txt"]
      .map(name => [join(repository, name), name]),
    [join(repository, "mantis/web/dist-portal"), "web"],
    [join(build, "hub-web", "index.html"), "hub-web/index.html"],
    [join(build, "hub-web", "assets"), "hub-web/assets"],
    [join(repository, "packages/mantis-sdk/LOOPFORGE-LICENSE.txt"), "packages/mantis-sdk/LOOPFORGE-LICENSE.txt"],
    [join(repository, "mantis/deploy/postgres/roles.sql"), "deploy/postgres/roles.sql"],
    [join(repository, "migrations"), "deploy/mysql/migrations", source =>
      source !== join(repository, "migrations", "postgres") && source !== join(repository, "migrations", "postgres_release.go")],
    [join(repository, "migrations/postgres"), "deploy/execution/postgres/migrations"],
    [join(repository, "deploy/execution/postgres/roles.sql"), "deploy/execution/postgres/roles.sql"],
  ];
  for (const [source, entry, filter] of copy) {
    const target = join(contents, entry);
    await mkdir(dirname(target), { recursive: true });
    await cp(source, target, { recursive: true, dereference: true, filter });
  }
  await stageGuides(contents);
  const toolchain = execFileSync("go", ["env", "GOOS", "GOARCH"], { encoding: "utf8" }).trim().split("\n");
  const manifest = {
    sourceRevision: git("rev-parse", "HEAD"),
    sourceModified: git("status", "--porcelain") !== "",
    os: toolchain[0],
    architecture: toolchain[1],
  };
  await writeFile(join(contents, "version.json"), JSON.stringify(manifest, null, 2) + "\n");
  await writeFile(join(contents, "SHA256SUMS"), (await checksums(contents)).sort().join("\n") + "\n");
  const candidate = join(staging, "mantis-team.tar.gz");
  execFileSync("tar", ["-czf", candidate, "-C", staging, "mantis-team"], {
    env: { ...process.env, COPYFILE_DISABLE: "1" },
  });
  await rename(candidate, archive);
  console.log(archive);
} finally {
  await rm(staging, { recursive: true, force: true });
}
