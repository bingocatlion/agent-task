import { Box, Button, Card, CardContent, Chip, Link, Stack, Typography } from "@mui/material";
import type { HubProjectDispatch } from "@mantis/sdk";
import { dispatchStatusLabels, dispatchTargetLabel } from "./TaskDispatchPanel";
import { legacyRunHref, muiRunHref } from "./execution/navigation";

export function ExecutionOverview({ runs, openTask }: {
  runs: HubProjectDispatch[];
  openTask(id: string): void;
}) {
  return (
    <Stack component="section" aria-label="执行平台" spacing={1.5}>
      <Typography variant="h6" component="h2">项目运行</Typography>
      {runs.length === 0 && <Typography variant="body2" color="text.secondary">本项目尚无派发记录。</Typography>}
      {runs.map((run) => (
        <Card key={run.request_id} variant="outlined">
          <CardContent>
            <Stack direction={{ xs: "column", sm: "row" }} spacing={1} sx={{ justifyContent: "space-between", alignItems: { sm: "center" } }}>
              <Box sx={{ minWidth: 0, overflowWrap: "anywhere" }}>
                <Typography variant="subtitle2">{run.title}</Typography>
                {(run.workflow_id || run.runner_id) && (
                  <Typography variant="body2" color="text.secondary">{[run.workflow_id, dispatchTargetLabel(run.runner_id)].filter(Boolean).join(" · ")}</Typography>
                )}
              </Box>
              <Stack direction="row" spacing={1} useFlexGap sx={{ alignItems: "center", flexWrap: "wrap" }}>
                <Chip size="small" label={run.release_pending ? "待释放占用" : dispatchStatusLabels[run.status]} />
                <Button size="small" onClick={() => openTask(run.task_id)}>查看任务</Button>
                {run.run_url && run.run_id && <>
                  <Link href={muiRunHref(run.run_url, run.run_id, run.platform_project) ?? run.run_url} target="_blank" rel="noopener noreferrer" variant="body2">查看运行 {run.run_id}</Link>
                  <Link href={legacyRunHref(run.run_url, run.run_id, run.platform_project) ?? run.run_url} target="_blank" rel="noopener noreferrer" variant="body2" color="text.secondary">旧版运行</Link>
                </>}
              </Stack>
            </Stack>
          </CardContent>
        </Card>
      ))}
    </Stack>
  );
}
