// SPDX-License-Identifier: GPL-3.0-only
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, Button, Stack } from "@mui/material";
import { useShell } from "../Shell";
import { embeddedExecution } from "./desktop";
import { executionBlob, executionDownloadHref } from "./sdk";
import type { RunDownload } from "./sdk";
import { errorText, useQuery } from "./query";

export function ExecutionDownload({ runId, artifactId, filename, label: downloadLabel }: {
  runId: string; artifactId?: string; filename: string; label?: string;
}) {
  const { t } = useShell();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const controller = useRef<AbortController | undefined>(undefined);
  const call = useMemo<RunDownload>(() => artifactId === undefined
    ? { operation: "downloadRunLogs", runId }
    : { operation: "getRunArtifact", runId, artifactId }, [runId, artifactId]);
  const href = useQuery(useCallback(() => embeddedExecution ? Promise.resolve(undefined) : executionDownloadHref(call), [call]));
  useEffect(() => () => controller.current?.abort(), [call]);
  const label = downloadLabel ?? t("下载", "Download");
  if (!embeddedExecution) return <Stack sx={{ alignItems: "start" }}>
    {href.value ? <Button href={href.value} download={filename}>{label}</Button> : <Button disabled>{label}</Button>}
    {errorText(href.error) && <Alert severity="error" action={<Button onClick={href.refresh}>{t("重试", "Retry")}</Button>}>
      {errorText(href.error)}
    </Alert>}
  </Stack>;

  async function download() {
    if (controller.current) return;
    const request = new AbortController();
    controller.current = request;
    setBusy(true);
    setError("");
    try {
      const file = await executionBlob(call, { signal: request.signal });
      const url = URL.createObjectURL(file);
      const anchor = document.createElement("a");
      anchor.href = url;
      anchor.download = filename;
      anchor.click();
      window.setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (err) {
      if (!request.signal.aborted) setError(errorText(err) ?? "");
    } finally {
      controller.current = undefined;
      setBusy(false);
    }
  }
  return <Stack sx={{ alignItems: "start" }}>
    <Button disabled={busy} onClick={() => void download()}>{label}</Button>
    {busy && <Button onClick={() => controller.current?.abort()}>{t("取消下载", "Cancel download")}</Button>}
    {error && <Alert severity="error">{error}</Alert>}
  </Stack>;
}
