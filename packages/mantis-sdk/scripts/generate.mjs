import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import openapiTS, { astToString } from "openapi-typescript";

const revision = "40a2b33152f689469191c2e103c34ac411ac4d41";
const expectedSha = "41cb228566530bc47be790de60da132471c7877963c4abf2364b4f9748e73b00";
const upstream = new URL(
  `https://raw.githubusercontent.com/Tencent/LoopForge/${revision}/docs/api/openapi.yaml`,
);
const input = process.argv[2];
const source = input ? await readFile(input, "utf8") : await download(upstream);
if (createHash("sha256").update(source).digest("hex") !== expectedSha) {
  throw new Error(`The OpenAPI file does not match LoopForge ${revision}.`);
}
const ast = await openapiTS(source);
// The generator flattens content schemas. Its inline model reference ends
// with ["schema"], which no longer exists on the generated content type.
const models = 'paths["/api/assistant/models"]["get"]["responses"]["200"]["content"]["application/json"]';
const types = astToString(ast).replace(`${models}["schema"]`, models);
const header =
  `// Generated from LoopForge ${revision}. Do not edit by hand.\n` +
  "// Upstream API schema copyright is subject to the LoopForge MIT license.\n";
await writeFile(
  new URL("../src/generated/loopforge.ts", import.meta.url),
  header + types,
);

async function download(url) {
  const response = await fetch(url, { signal: AbortSignal.timeout(20_000) });
  if (!response.ok) throw new Error(`OpenAPI download failed (HTTP ${response.status}).`);
  return response.text();
}
