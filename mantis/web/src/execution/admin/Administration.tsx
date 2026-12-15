// SPDX-License-Identifier: GPL-3.0-only
import { Box, ListItemButton, MenuItem, Paper, Stack, TextField } from "@mui/material";
import { useShell } from "../../Shell";
import { BusinessDomainCatalog, supportsBusinessDomains } from "../BusinessDomains";
import { routeHref } from "../navigation";
import { ModelCredentials, PlatformAccess, ProjectAccess, ProjectCredentials, Tokens } from "./AccessAdmin";
import { CatalogAdmin, catalog } from "./CatalogAdmin";
import type { Catalog } from "./CatalogAdmin";
import { RunnerAdmin } from "./RunnerAdmin";
import { Operations } from "./Operations";
import type { OperationPage } from "./Operations";
import type { Label } from "./Controls";
import type { Scope } from "./types";

const pages = {
  runners: ["Runner", "Runners"],
  ...catalog,
  settings: ["个人设置", "Personal settings"],
  models: ["模型配置", "Model configuration"],
  credentials: ["项目凭证", "Project credentials"],
  tokens: ["API 令牌", "API tokens"],
  access: ["项目权限", "Project access"],
  "business-domains": ["业务域", "Business domains"],
  bots: ["机器人", "Bots"],
  knowledge: ["知识源", "Knowledge sources"],
  collaboration: ["协作", "Collaboration"],
  integrations: ["外部集成", "Integrations"],
  schedules: ["调度", "Scheduling"],
  evolution: ["进化", "Evolution"],
  observability: ["观测", "Observability"],
  usage: ["用量", "Usage"],
  "platform-access": ["平台权限", "Platform access"],
  platform: ["平台管理", "Platform settings"],
} satisfies Record<string, Label>;
type Page = keyof typeof pages;
const administratorPages = new Set<Page>(["platform-access", "platform"]);

export function Administration({ id, scope }: { id: string; scope: Scope }) {
  const { t } = useShell();
  const all = Object.keys(pages) as Page[];
  const available = all.filter(page => page === "business-domains" ? supportsBusinessDomains(scope.session) :
    !administratorPages.has(page) || scope.session.user?.isPlatformAdmin);
  const page = all.includes(id as Page) ? id as Page : "runners";
  const permitted = available.includes(page);
  return <Stack direction={{ xs: "column", md: "row" }} spacing={2} sx={{ alignItems: { md: "flex-start" } }}>
    <Paper variant="outlined" component="nav" aria-label={t("管理导航", "Administration navigation")} sx={{ p: 1.5, width: { md: 218 }, flexShrink: 0 }}>
      <TextField select fullWidth size="small" value={permitted ? page : ""} label={t("管理页面", "Administration page")}
        onChange={event => { location.hash = routeHref("admin", event.target.value, scope.project); }} sx={{ display: { md: "none" } }}>
        {!permitted && <MenuItem value="" disabled>{t("无访问权限", "Access denied")}</MenuItem>}
        {available.map(item => <MenuItem key={item} value={item}>{t(...pages[item])}</MenuItem>)}
      </TextField>
      <Box sx={{ display: { xs: "none", md: "block" } }}>
        {available.map(item => <ListItemButton component="a" key={item} href={routeHref("admin", item, scope.project)} selected={item === page}
          aria-current={item === page ? "page" : undefined} sx={{ borderRadius: 1, color: "text.primary", textDecoration: "none" }}>{t(...pages[item])}</ListItemButton>)}
      </Box>
    </Paper>
    <Box component="section" aria-label={t(...pages[page])} sx={{ flex: 1, minWidth: 0, width: "100%" }}>
      {permitted ? <AdminContent key={page + "/" + scope.project + "/" + scope.session.user?.id} page={page} scope={scope} />
        : <Denied unavailable={page === "business-domains"} />}
    </Box>
  </Stack>;
}

function Denied({ unavailable }: { unavailable: boolean }) {
  const { t } = useShell();
  return <Paper variant="outlined" role="alert" sx={{ p: 2 }}>{unavailable
    ? t("当前执行服务未提供业务域管理。", "This execution service does not provide business domain management.")
    : t("只有平台管理员可以访问此页面。", "Only platform administrators can access this page.")}</Paper>;
}

function AdminContent({ page, scope }: { page: Page; scope: Scope }) {
  if (Object.hasOwn(catalog, page)) return <CatalogAdmin kind={page as Catalog} scope={scope} />;
  switch (page) {
    case "runners": return <RunnerAdmin scope={scope} />;
    case "credentials": return <ProjectCredentials scope={scope} />;
    case "models": return <ModelCredentials scope={scope} />;
    case "tokens": return <Tokens scope={scope} />;
    case "access": return <ProjectAccess scope={scope} />;
    case "business-domains": return <BusinessDomainCatalog />;
    case "platform-access": return <PlatformAccess />;
    default: return <Operations page={page as OperationPage} scope={scope} />;
  }
}
