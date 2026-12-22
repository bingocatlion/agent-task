// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmod, copyFile, mkdir, mkdtemp, readFile, readdir, realpath, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const checkout = fileURLToPath(new URL("../", import.meta.url));
const teamGuide = "docs/mantis/team-deployment.md";
const receiptDirectory = "openspec/changes/port-execution-storage-and-sdk";
const mongoReverseGuides = [
  "mongodb-mysql-reverse-source-fence.md",
  "mongodb-mysql-reverse-stage-input.md",
  "mongodb-mysql-reverse-candidate.md",
  "mongodb-mysql-reverse-runtime-handoff.md",
];
const scyllaReverseGuide = "scylladb-mysql-reverse-candidate.md";
const verifiedScyllaReturnReceipt = "scylladb-return-056-worker-process-verification-receipt.json";
const scyllaReverseReceipts = [
  "mantis-scylla-v26-tls-r5-verification-receipt.json",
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
  "scylladb-worker-process-v28-live-receipt.json",
  "scylladb-worker-workload-v28-live-receipt.json",
  "scylladb-zero-attempt-reverse-verification-receipt.json",
  verifiedScyllaReturnReceipt,
];
const unverifiedScyllaReceipt = "scylladb-return-056-worker-process-unverified-receipt.json";
const rawScyllaFixture = "raw-scylladb-fixture.cql";
const packager = "scripts/package-mantis-team.mjs";
const binaries = ["mantis-hub", "mantis-execution", "mantis-portal", "mantis-runner", "mantis-gate-mcp"];
const licenses = [
  "LICENSE", "LICENSE.loopforge", "LICENSES.md", "THIRD_PARTY_NOTICES.md",
  "third_party/go/THIRD_PARTY_NOTICES.txt", "packages/mantis-sdk/LOOPFORGE-LICENSE.txt",
];

function run(command, args, cwd) {
  return execFileSync(command, args, { cwd, encoding: "utf8" }).trim();
}

async function write(path, contents) {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, contents);
}

async function setup(t) {
  const work = await mkdtemp(join(tmpdir(), "mantis-team-package-test-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  const repository = join(work, "source checkout");
  const build = join(work, "build outputs");
  const readme = await readFile(join(checkout, teamGuide), "utf8");
  const receiptLinks = readme.matchAll(/\.\.\/\.\.\/(openspec\/changes\/port-execution-storage-and-sdk\/[^)/]+-receipt\.json)\)/g);
  const readmeReceipts = [...new Set(Array.from(receiptLinks, match => match[1]))];
  assert.ok(readmeReceipts.length > 0, "expected the source guide to link release receipts");
  const receipts = [...new Set([...readmeReceipts, ...scyllaReverseReceipts.map(name => `${receiptDirectory}/${name}`)])].sort();
  for (const filename of [
    packager, teamGuide, "mantis/README.md", "mantis/database-operations.md",
    ...[...mongoReverseGuides, scyllaReverseGuide].map(name => `${receiptDirectory}/${name}`),
    ...receipts,
  ]) {
    const target = join(repository, filename);
    await mkdir(dirname(target), { recursive: true });
    await copyFile(join(checkout, filename), target);
  }
  for (const [filename, contents] of [
    ...licenses.map(name => [name, name]),
    ["mantis/web/dist-portal/index.html", "portal index"],
    ["mantis/deploy/postgres/roles.sql", "hub roles"],
    ["deploy/execution/postgres/roles.sql", "execution roles"],
    ["migrations/001_mysql.sql", "mysql migration"],
    ["migrations/postgres/001_execution.sql", "postgres migration"],
    ["migrations/postgres_release.go", "postgres build-time source"],
    [".github/workflows/mantis-team-release-capacity.yml", "checkout-only workflow"],
    ["e2e/mantis/portal-browser.py", "checkout-only browser test"],
    [`${receiptDirectory}/delivery-plan.md`, "checkout-only delivery plan"],
    [`${receiptDirectory}/mongodb-mysql-reverse-unreferenced.md`, "unreferenced reverse guide"],
    [`${receiptDirectory}/unreferenced-receipt.json`, "unreferenced evidence"],
    [`${receiptDirectory}/${unverifiedScyllaReceipt}`, "unverified return evidence"],
    [`${receiptDirectory}/${rawScyllaFixture}`, "raw database fixture"],
  ]) {
    await write(join(repository, filename), contents);
  }

  for (const filename of binaries) {
    const path = join(build, filename);
    await write(path, "#!/bin/sh\nexit 0\n");
    await chmod(path, 0o755);
  }
  await write(join(build, "hub-web/index.html"), "hub index");
  await write(join(build, "hub-web/assets/hub.js"), "hub assets");
  run("git", ["init", "-q"], repository);
  run("git", ["add", "."], repository);
  run("git", ["-c", "user.name=Package Test", "-c", "user.email=package-test@example.invalid",
    "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", "commit", "-qm", "Package inputs"], repository);
  return { work, repository, build, readmeReceipts, receipts, archive: join(build, "mantis-team.tar.gz") };
}

async function filesIn(path) {
  const files = [];
  for (const entry of await readdir(path, { withFileTypes: true })) {
    if (entry.isDirectory()) {
      files.push(...(await filesIn(join(path, entry.name))).map(child => `${entry.name}/${child}`));
    } else {
      assert.ok(entry.isFile(), `unexpected archive entry type for ${entry.name}`);
      files.push(entry.name);
    }
  }
  return files;
}

async function assertGuideLinks(root, name) {
  const markdown = await readFile(join(root, name), "utf8");
  for (const [, target] of markdown.matchAll(/\]\(([^)]+)\)/g)) {
    if (/^https?:\/\//.test(target)) continue;
    const [filename, fragment] = target.split("#");
    const path = await realpath(resolve(root, filename || name));
    const entry = relative(root, path);
    assert.ok(entry && entry !== ".." && !entry.startsWith(`..${sep}`) && !isAbsolute(entry), `${name}: ${target} must resolve inside the archive`);
    assert.ok((await stat(path)).isFile(), `${name}: ${target} must resolve to a file`);
    if (fragment) {
      const document = await readFile(path, "utf8");
      const headings = [...document.matchAll(/^#+\s+(.+)$/gm)].map(([, heading]) => heading.toLowerCase().replaceAll(" ", "-"));
      assert.ok(headings.includes(fragment), `${name}: ${target} must resolve to a heading`);
    }
  }
  return markdown;
}

test("the team packager preserves the release interface and ships usable guides and evidence", async t => {
  const { work, repository, build, readmeReceipts, receipts, archive } = await setup(t);
  assert.equal(run(process.execPath, [join(repository, packager), build], work), archive);
  const extracted = join(work, "extracted");
  await mkdir(extracted);
  run("tar", ["-xzf", archive, "-C", extracted], work);
  assert.deepEqual(await readdir(extracted), ["mantis-team"]);
  const root = await realpath(join(extracted, "mantis-team"));
  const files = await filesIn(root);
  const evidence = receipts.map(source => `evidence/${source.split("/").at(-1)}`);
  assert.deepEqual(files.sort(), [
    ...binaries, ...licenses, ...evidence, ...mongoReverseGuides, scyllaReverseGuide,
    "README.md", "SHA256SUMS", "database-operations.md", "hub-database-cutover.md", "version.json",
    "web/index.html", "hub-web/index.html", "hub-web/assets/hub.js", "deploy/postgres/roles.sql",
    "deploy/mysql/migrations/001_mysql.sql", "deploy/execution/postgres/migrations/001_execution.sql",
    "deploy/execution/postgres/roles.sql",
  ].sort());
  for (const binary of binaries) assert.equal((await stat(join(root, binary))).mode & 0o111, 0o111);
  for (const notice of licenses) {
    assert.deepEqual(await readFile(join(root, notice)), await readFile(join(repository, notice)));
  }
  const [os, architecture] = run("go", ["env", "GOOS", "GOARCH"], work).split("\n");
  assert.deepEqual(JSON.parse(await readFile(join(root, "version.json"), "utf8")), {
    sourceRevision: run("git", ["rev-parse", "HEAD"], repository), sourceModified: false, os, architecture,
  });

  const readme = await assertGuideLinks(root, "README.md");
  assert.match(readme, /\]\(database-operations\.md\)/);
  assert.match(readme, /`e2e\/mantis\/portal-browser\.py`/);
  assert.match(readme, /`\.github\/workflows\/mantis-team-release-capacity\.yml`/);
  const operations = await assertGuideLinks(root, "database-operations.md");
  assert.match(operations, /\]\(hub-database-cutover\.md#sqlite-切换前冻结\)/);
  const cutover = await assertGuideLinks(root, "hub-database-cutover.md");
  assert.match(cutover, /\.\/mantis-hub db-cutover activate-return/);
  for (const name of mongoReverseGuides.slice(1)) {
    assert.ok(readme.includes(`](${name})`), `expected an operator step linking to ${name}`);
  }
  for (const name of mongoReverseGuides) {
    const guide = await assertGuideLinks(root, name);
    assert.match(guide, /^\.\/mantis-execution -db-action=migration-mongodb-reverse-/m);
    const source = await readFile(join(repository, receiptDirectory, name), "utf8");
    assert.equal(guide.replace(/^\.\/mantis-execution /gm, "mantis-execution "), source);
  }
  assert.ok(readme.includes("](evidence/mongodb-mysql-reverse-candidate-verification-receipt.json)"));
  assert.ok(readme.includes("](evidence/mongodb-mysql-reverse-runtime-handoff-verification-receipt.json)"));
  assert.match(readme, /^#### ScyllaDB 到 MySQL 离线反向暂存与对账\n\n[^\n]+\]\(scylladb-mysql-reverse-candidate\.md\)/m);
  assert.ok(readme.includes("](evidence/mysql-scylladb-issue-dispatch-handoff-live-verification-receipt.json)"));
  assert.ok(readme.includes(`](evidence/${verifiedScyllaReturnReceipt})`));
  const scyllaGuide = await assertGuideLinks(root, scyllaReverseGuide);
  assert.match(scyllaGuide, /^\.\/mantis-execution -db-driver scylladb -db-action migration-scylladb-reverse-seal /m);
  assert.match(scyllaGuide, /^\.\/mantis-execution -db-driver mysql -db-action migration-scylladb-reconcile-verify /m);
  const scyllaLinks = Array.from(scyllaGuide.matchAll(/\]\(evidence\/([^\s)]+)\)/g), match => match[1]);
  assert.deepEqual(scyllaLinks.sort(), [...scyllaReverseReceipts].sort());
  for (const source of readmeReceipts) {
    const filename = `evidence/${source.split("/").at(-1)}`;
    assert.ok(readme.includes(`](${filename})`), `expected a link to ${filename}`);
  }
  for (const [index, filename] of evidence.entries()) {
    assert.deepEqual(await readFile(join(root, filename)), await readFile(join(repository, receipts[index])));
  }

  const hashes = [];
  for (const filename of files.filter(name => name !== "SHA256SUMS")) {
    const hash = createHash("sha256").update(await readFile(join(root, filename))).digest("hex");
    hashes.push(`${hash}  ${filename}`);
  }
  assert.equal(await readFile(join(root, "SHA256SUMS"), "utf8"), hashes.sort().join("\n") + "\n");
});

test("the team packager rejects traversal and uncurated guide links", async t => {
  const { work, repository, build, archive } = await setup(t);
  await write(join(work, "outside.json"), "outside the checkout");
  const path = join(repository, teamGuide);
  const original = await readFile(path, "utf8");
  for (const [target, message] of [
    ["../../../outside.json", /Invalid package guide link/],
    [`../../${receiptDirectory}/mongodb-mysql-reverse-unreferenced.md`, /Unmapped package guide link/],
    [`../../${receiptDirectory}/unreferenced-receipt.json`, /Unmapped package guide link/],
  ]) {
    await write(path, `${original}\n[unexpected](${target})\n`);
    const result = spawnSync(process.execPath, [join(repository, packager), build], { cwd: work, encoding: "utf8" });
    assert.equal(result.status, 1);
    assert.match(result.stderr, message);
    await assert.rejects(stat(archive), { code: "ENOENT" });
  }
});

test("the team packager rejects unverified receipts and raw fixtures linked from the ScyllaDB guide", async t => {
  const { work, repository, build, archive } = await setup(t);
  const path = join(repository, receiptDirectory, scyllaReverseGuide);
  const original = await readFile(path, "utf8");
  for (const target of [unverifiedScyllaReceipt, rawScyllaFixture]) {
    await write(path, `${original}\n[uncurated source](${target})\n`);
    const result = spawnSync(process.execPath, [join(repository, packager), build], { cwd: work, encoding: "utf8" });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Unmapped package guide link in .*scylladb-mysql-reverse-candidate\.md/);
    await assert.rejects(stat(archive), { code: "ENOENT" });
  }
});

test("the team packager rejects an evidence symlink and preserves a previous archive", async t => {
  const { work, repository, build, receipts, archive } = await setup(t);
  const path = join(repository, receipts[0]);
  const outside = join(work, "outside.json");
  await write(outside, "outside the checkout");
  await rm(path);
  await symlink(outside, path);
  await write(archive, "previous release");
  const result = spawnSync(process.execPath, [join(repository, packager), build], { cwd: work, encoding: "utf8" });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /Package documentation must be a regular source file/);
  assert.equal(await readFile(archive, "utf8"), "previous release");
  assert.ok((await readdir(build)).every(name => !name.startsWith("team-package.")));
});
