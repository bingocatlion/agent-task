// SPDX-License-Identifier: GPL-3.0-only
export const teamPortal = import.meta.env.MODE === "portal";
export const webBase = teamPortal
  ? new URL(location.pathname, location.origin).href.replace(/\/+$/, "")
  : location.origin;
