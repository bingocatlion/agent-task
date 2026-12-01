// SPDX-License-Identifier: GPL-3.0-only
import { useId, useState } from "react";
import {
  Box, Button, Card, CardActionArea, Dialog, DialogActions, DialogContent,
  DialogTitle, Stack, ToggleButton, ToggleButtonGroup, Typography,
} from "@mui/material";
import type { ShellPreferences } from "./Shell";
import type { Appearance, SkinId, SkinPalette } from "./skins";
import { skinIds, skins } from "./skins";

function Preview({ palette }: { palette: SkinPalette }) {
  return (
    <Box aria-hidden="true" sx={{ bgcolor: palette.canvas, p: 1, display: "grid", gap: 0.75, borderRadius: 1 }}>
      <Box sx={{ bgcolor: palette.surface, border: "1px solid", borderColor: palette.line, borderRadius: 1, px: 1, py: 0.75 }}>
        <Box sx={{ width: "48%", height: 4, borderRadius: 1, bgcolor: palette.ink, mb: 0.5 }} />
        <Box sx={{ width: "76%", height: 3, borderRadius: 1, bgcolor: palette.muted, opacity: 0.5 }} />
      </Box>
      <Box sx={{ width: "46%", height: 9, borderRadius: 1, bgcolor: palette.accent }} />
    </Box>
  );
}

export function AppearanceSettings({ t, appearance, mode, skin, setAppearance, setSkin, resetAppearance }: Pick<ShellPreferences,
  "t" | "appearance" | "mode" | "skin" | "setAppearance" | "setSkin" | "resetAppearance"
>) {
  const [open, setOpen] = useState(false);
  const title = useId();
  const skinLabel = (id: SkinId) => t(skins[id].label.zh, skins[id].label.en);
  return (
    <>
      <Button color="inherit" onClick={() => setOpen(true)} aria-haspopup="dialog">
        {t("外观", "Appearance")}
      </Button>
      <Dialog open={open} onClose={() => setOpen(false)} aria-labelledby={title} fullWidth maxWidth="sm">
        <DialogTitle id={title}>{t("外观设置", "Appearance settings")}</DialogTitle>
        <DialogContent>
          <Stack spacing={2.25}>
            <Stack spacing={0.75} sx={{ alignItems: "start" }}>
              <Typography variant="subtitle2" component="h3">{t("显示模式", "Display mode")}</Typography>
              <ToggleButtonGroup value={appearance} exclusive size="small" aria-label={t("显示模式", "Display mode")}
                onChange={(_event, value: Appearance | null) => { if (value) setAppearance(value); }}>
                <ToggleButton value="system">{t("跟随系统", "System")}</ToggleButton>
                <ToggleButton value="light">{t("浅色", "Light")}</ToggleButton>
                <ToggleButton value="dark">{t("深色", "Dark")}</ToggleButton>
              </ToggleButtonGroup>
            </Stack>
            <Stack spacing={0.75}>
              <Typography variant="subtitle2" component="h3">
                {mode === "dark" ? t("深色皮肤", "Dark skins") : t("浅色皮肤", "Light skins")}
              </Typography>
              <Box role="group" aria-label={t("预设皮肤", "Preset skins")} sx={{ display: "grid", gridTemplateColumns: { xs: "repeat(2, 1fr)", sm: "repeat(4, 1fr)" }, gap: 1 }}>
                {skinIds.map(id => (
                  <Card key={id} variant="outlined" sx={{ borderColor: id === skin ? "primary.main" : "divider", minWidth: 0 }}>
                    <CardActionArea aria-pressed={id === skin} onClick={() => setSkin(id)} sx={{ p: 0.75, height: "100%" }}>
                      <Preview palette={skins[id][mode]} />
                      <Stack direction="row" sx={{ alignItems: "center", justifyContent: "space-between", px: 0.25, pt: 0.75 }}>
                        <Typography variant="body2" sx={{ fontWeight: id === skin ? 700 : 500 }}>{skinLabel(id)}</Typography>
                        {id === skin && <Typography aria-hidden="true" color="primary" variant="body2">✓</Typography>}
                      </Stack>
                    </CardActionArea>
                  </Card>
                ))}
              </Box>
            </Stack>
          </Stack>
        </DialogContent>
        <DialogActions sx={{ px: 3, pb: 2, justifyContent: "space-between" }}>
          <Button color="inherit" onClick={resetAppearance}>{t("恢复默认", "Reset to default")}</Button>
          <Button variant="contained" onClick={() => setOpen(false)}>{t("完成", "Done")}</Button>
        </DialogActions>
      </Dialog>
    </>
  );
}
