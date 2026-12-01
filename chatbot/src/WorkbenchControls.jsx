// SPDX-License-Identifier: GPL-3.0-only
import React from "react";
import { ButtonBase } from "@mui/material";

// Keep the existing DOM and keyboard contracts used by transcript controls,
// selection popovers, and the workbench's embedded surfaces.
export function WorkbenchButton(props) {
  return <ButtonBase disableRipple sx={{ "&.Mui-focusVisible": { outline: "2px solid", outlineColor: "primary.main", outlineOffset: 1 } }} {...props} />;
}
