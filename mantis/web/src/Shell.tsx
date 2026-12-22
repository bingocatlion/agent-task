// SPDX-License-Identifier: GPL-3.0-only
import mantisMark from "../../../web/favicon.svg";
import { createContext, useContext, useEffect, useLayoutEffect, useMemo, useState } from "react";
import type { ReactNode } from "react";
import {
  Alert, AppBar, Box, Button, CircularProgress, CssBaseline, MenuItem, Paper,
  Stack, Table, TableBody, TableCell, TableContainer, TableHead, TableRow,
  TextField, ThemeProvider, Toolbar, Typography, alpha, createTheme,
} from "@mui/material";
import { enUS, zhCN } from "@mui/material/locale";
import { AppearanceSettings } from "./AppearanceSettings";
import { defaultSkins, parseSkins, skinKey, skins } from "./skins";
import type { Appearance, ColorMode, SkinId } from "./skins";

type Language = "zh-CN" | "en";
export type Translate = (zh: string, en: string) => string;
const appearanceKey = "agentflow.theme.v3";
const languageKey = "loopforge.lang";

function stored(key: string) {
  try { return window.localStorage.getItem(key); }
  catch { return null; }
}
function save(key: string, value: string) {
  try { window.localStorage.setItem(key, value); }
  catch { /* The preference remains available for the current session. */ }
}
function readAppearance(): Appearance {
  const value = stored(appearanceKey);
  if (value === "light" || value === "dark" || value === "system") return value;
  const previousChat = stored("agentflow.native-chat.theme");
  return previousChat === "light" || previousChat === "dark" ? previousChat : "system";
}
function readLanguage(): Language {
  return stored(languageKey) === "en" ? "en" : "zh-CN";
}
export interface ShellPreferences {
  t: Translate; language: Language; appearance: Appearance; mode: ColorMode; skin: SkinId;
  setLanguage(value: Language): void; setAppearance(value: Appearance): void;
  setSkin(value: SkinId): void; resetAppearance(): void;
}
const Preferences = createContext<ShellPreferences | undefined>(undefined);

export const useOptionalShell = () => useContext(Preferences);

export function useShell() {
  const preferences = useOptionalShell();
  if (!preferences) throw new Error("MantisTheme is required");
  return preferences;
}

export function MantisTheme({ children }: { children: ReactNode }) {
  const [appearance, setAppearance] = useState(readAppearance);
  const [language, setLanguage] = useState(readLanguage);
  const [skinPreference, setSkinPreference] = useState(() => parseSkins(stored(skinKey)));
  const [darkSystem, setDarkSystem] = useState(() => matchMedia("(prefers-color-scheme: dark)").matches);
  const mode = appearance === "system" ? (darkSystem ? "dark" : "light") : appearance;
  const skin = skinPreference[mode];
  const palette = skins[skin][mode];
  useEffect(() => {
    const query = matchMedia("(prefers-color-scheme: dark)");
    const system = () => setDarkSystem(query.matches);
    const storage = (event: StorageEvent) => {
      if (event.key === appearanceKey || event.key === null) setAppearance(readAppearance());
      if (event.key === languageKey || event.key === null) setLanguage(readLanguage());
      if (event.key === skinKey || event.key === null) setSkinPreference(parseSkins(stored(skinKey)));
    };
    query.addEventListener("change", system);
    window.addEventListener("storage", storage);
    return () => {
      query.removeEventListener("change", system);
      window.removeEventListener("storage", storage);
    };
  }, []);
  useLayoutEffect(() => {
    const root = document.documentElement;
    root.lang = language;
    root.style.colorScheme = mode;
    root.dataset.mantisSkin = skin;
    document.querySelector('meta[name="theme-color"]')?.setAttribute("content", palette.canvas);
  }, [language, mode, skin, palette]);
  const theme = useMemo(() => createTheme({
    palette: {
      mode,
      primary: { main: palette.accent, contrastText: palette.onAccent },
      background: { default: palette.canvas, paper: palette.surface },
      text: { primary: palette.ink, secondary: palette.muted },
      divider: palette.line,
    },
    shape: { borderRadius: 10 },
    typography: {
      fontFamily: "Inter, system-ui, -apple-system, sans-serif",
      button: { textTransform: "none", fontWeight: 650 },
      h4: { fontWeight: 750, letterSpacing: "-0.035em" },
      h5: { fontWeight: 720 },
      h6: { fontWeight: 700 },
    },
    components: {
      MuiCssBaseline: {
        styleOverrides: {
          "@media (prefers-reduced-motion: reduce)": {
            "*, *::before, *::after": { animationDuration: "0.01ms !important", transitionDuration: "0.01ms !important" },
          },
        },
      },
      MuiDialog: { styleOverrides: { paper: { backgroundImage: "none" } } },
      MuiTableCell: { styleOverrides: { head: { fontWeight: 680 } } },
    },
  }, language === "en" ? enUS : zhCN), [language, mode, palette]);
  const preferences = useMemo(() => ({
    language, appearance, mode, skin,
    t: (zh: string, en: string) => language === "en" ? en : zh,
    setAppearance: (value: Appearance) => { save(appearanceKey, value); setAppearance(value); },
    setLanguage: (value: Language) => { save(languageKey, value); setLanguage(value); },
    setSkin: (value: SkinId) => {
      const persisted = stored(skinKey);
      const next = { ...(persisted === null ? skinPreference : parseSkins(persisted)), [mode]: value };
      save(skinKey, JSON.stringify(next));
      setSkinPreference(next);
    },
    resetAppearance: () => {
      save(appearanceKey, "system");
      save(skinKey, JSON.stringify(defaultSkins));
      setAppearance("system");
      setSkinPreference(defaultSkins);
    },
  }), [appearance, language, mode, skin, skinPreference]);
  return (
    <Preferences.Provider value={preferences}>
      <ThemeProvider theme={theme}>
        <CssBaseline />
        {children}
      </ThemeProvider>
    </Preferences.Provider>
  );
}

export function MantisHeader({ active, hubHref, executionHref, inbox, children }: {
  active: "hub" | "execution" | "inbox";
  hubHref?: string;
  executionHref?: string;
  inbox?: { href: string; loaded?: number };
  children?: ReactNode;
}) {
  const preferences = useShell();
  const { t, language, mode, setLanguage } = preferences;
  return (
    <AppBar position="static" color="inherit" elevation={0} sx={{ borderBottom: 1, borderColor: "divider" }}>
      <Toolbar sx={{ maxWidth: 1720, width: "100%", mx: "auto", gap: 1.5, py: 1, flexWrap: "wrap" }}>
        <Stack direction="row" spacing={0.75} sx={{ alignItems: "center" }}>
          <Box component="img" src={mantisMark} alt="" width={26} height={26} />
          <Typography sx={{ color: skins.green[mode].accent, fontWeight: 850, letterSpacing: "-0.04em", fontSize: 23 }}>Mantis</Typography>
        </Stack>
        <Stack component="nav" direction="row" spacing={0.5} aria-label={t("产品导航", "Product navigation")}>
          {([
            [t("任务中心", "Hub"), hubHref, "hub"],
            [t("执行平台", "Execution"), executionHref, "execution"],
          ] as const).map(([name, href, section]) => href ? (
            <Button key={section} href={href} aria-current={active === section ? "page" : undefined}
              color={active === section ? "primary" : "inherit"}
              sx={theme => ({ bgcolor: active === section ? alpha(theme.palette.primary.main, 0.1) : undefined })}>{name}</Button>
          ) : active === section ? <Typography key={section} sx={{ px: 1, alignSelf: "center" }}>{name}</Typography> : null)}
          {inbox && <Button href={inbox.href} aria-current={active === "inbox" ? "page" : undefined}
            aria-label={inbox.loaded ? t(`待处理，已加载 ${inbox.loaded} 项`, `Action inbox, ${inbox.loaded} loaded`) : undefined}
            color={active === "inbox" ? "primary" : "inherit"}
            sx={theme => ({ bgcolor: active === "inbox" ? alpha(theme.palette.primary.main, 0.1) : undefined })}>
            {t("待处理", "Action inbox")}
            {Boolean(inbox.loaded) && <Box component="span" aria-hidden="true" sx={{ ml: 0.75, fontVariantNumeric: "tabular-nums", color: "text.secondary" }}>
              {inbox.loaded}+
            </Box>}
          </Button>}
        </Stack>
        <Box sx={{ flex: 1 }} />
        {children}
        <AppearanceSettings {...preferences} />
        <TextField select size="small" value={language} sx={{ width: 115 }}
          slotProps={{ select: { inputProps: { "aria-label": t("语言", "Language") } } }}
          onChange={(event) => setLanguage(event.target.value as Language)}>
          <MenuItem value="zh-CN">中文</MenuItem>
          <MenuItem value="en">English</MenuItem>
        </TextField>
      </Toolbar>
    </AppBar>
  );
}

export function LoadFeedback({ loading, error, retry }: { loading?: boolean; error?: string; retry?: () => void }) {
  const { t } = useShell();
  if (error) return (
    <Alert severity="error" action={retry && <Button color="inherit" size="small" onClick={retry}>{t("重试", "Retry")}</Button>}>
      {error}
    </Alert>
  );
  return loading ? <CircularProgress size={24} aria-label={t("正在加载", "Loading")} /> : null;
}

export function DataTable<T>({ label, columns, items, rowKey, empty }: {
  label: string;
  columns: { label: string; render(item: T): ReactNode }[];
  items: readonly T[];
  rowKey(item: T): string | number;
  empty: string;
}) {
  return (
    <TableContainer component={Paper} variant="outlined">
      <Table size="small" aria-label={label}>
        <TableHead><TableRow>{columns.map((col) => <TableCell key={col.label}>{col.label}</TableCell>)}</TableRow></TableHead>
        <TableBody>
          {items.map((item) => (
            <TableRow hover key={rowKey(item)}>{columns.map((col) => <TableCell key={col.label}>{col.render(item)}</TableCell>)}</TableRow>
          ))}
          {items.length === 0 && <TableRow><TableCell colSpan={columns.length} sx={{ color: "text.secondary", py: 4 }}>{empty}</TableCell></TableRow>}
        </TableBody>
      </Table>
    </TableContainer>
  );
}
