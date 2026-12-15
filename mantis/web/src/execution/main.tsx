// SPDX-License-Identifier: GPL-3.0-only
import { createRoot } from "react-dom/client";
import { MantisTheme } from "../Shell";
import { ExecutionWorkspace } from "./ExecutionWorkspace";

createRoot(document.getElementById("root")!).render(<MantisTheme><ExecutionWorkspace /></MantisTheme>);
