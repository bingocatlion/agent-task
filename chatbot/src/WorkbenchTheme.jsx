// SPDX-License-Identifier: GPL-3.0-only
import React, { useLayoutEffect } from "react";
import { Box, GlobalStyles, StyledEngineProvider } from "@mui/material";
import { alpha, useTheme } from "@mui/material/styles";
import { MantisHeader, MantisTheme, useShell } from "../../mantis/web/src/Shell";
import { AppearanceSettings } from "../../mantis/web/src/AppearanceSettings";

function WorkbenchSurface({ designer, children }) {
  const { mode, skin } = useShell();
  const theme = useTheme();
  const embedded = window.parent !== window;
  const { background, divider, primary, text } = theme.palette;
  useLayoutEffect(() => {
    document.documentElement.dataset.theme = mode;
  }, [mode]);
  return (
    <Box className="mantis-workbench" data-workbench-skin={skin}
      sx={{ height: "100%", display: "flex", flexDirection: "column", bgcolor: "background.default", color: "text.primary" }}>
      <GlobalStyles styles={{
        "html[data-mantis-skin] .mantis-workbench .chat-shell, html[data-mantis-skin] .mantis-workbench .sop-designer": {
          "--surface": background.paper, "--subtle": background.default,
          "--text": text.primary, "--muted": text.secondary, "--line": divider,
          "--hover": alpha(primary.main, 0.07), "--selected": alpha(primary.main, 0.12),
          "--navigation-rail": background.paper, "--navigation-border": divider,
          "--navigation-secondary": text.secondary,
          "--home-canvas": background.default, "--home-sidebar": background.paper,
          "--home-ink": text.primary, "--home-secondary": text.secondary, "--home-border": divider,
          "--home-blue": primary.main, "--mantis-accent": primary.main, "--mantis-on-accent": primary.contrastText,
        },
        "html[data-mantis-skin] .mantis-workbench .conversation-sidebar": {
          "--muted": text.secondary, "--navigation-secondary": text.secondary,
        },
        "html[data-mantis-skin] .mantis-workbench .composer .send-button:not(:disabled), html[data-mantis-skin] .mantis-workbench .sop-designer .send-button:not(:disabled)": {
          background: primary.main, color: primary.contrastText,
        },
      }} />
      {!embedded && !designer && <MantisHeader active="execution" executionHref="/execution/#/workflows" />}
      <Box sx={{ flex: 1, minHeight: 0 }}>{children}</Box>
    </Box>
  );
}

export function WorkbenchTheme({ children, designer }) {
  return (
    <StyledEngineProvider injectFirst>
      <MantisTheme>
        <WorkbenchSurface designer={designer}>{children}</WorkbenchSurface>
      </MantisTheme>
    </StyledEngineProvider>
  );
}

export function WorkbenchAppearance() {
  const preferences = useShell();
  return <AppearanceSettings {...preferences} />;
}
