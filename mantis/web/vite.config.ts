import { defineConfig } from "vite";
import { fileURLToPath } from "node:url";

export default defineConfig(({ mode }) => ({
  base: mode === "execution" ? "/execution/" : "/",
  build: {
    ...(mode === "execution" && {
      outDir: "../../web/mantis-execution",
      emptyOutDir: false,
    }),
    rolldownOptions: {
      ...(mode === "execution" && { input: fileURLToPath(new URL("./execution.html", import.meta.url)) }),
      // MUI's React Server Components directives do not affect this client-only app.
      onwarn(warning, handler) {
        if (
          warning.code === "MODULE_LEVEL_DIRECTIVE" &&
          warning.id?.includes("/node_modules/@mui/")
        )
          return;
        handler(warning);
      },
    },
  },
  server: {
    host: "127.0.0.1",
    proxy: {
      ...(mode === "execution"
        ? { "/api": process.env.MANTIS_DEV_PLATFORM_URL ?? "http://127.0.0.1:8080" }
        : {
          "/api/hub/v1": process.env.MANTIS_DEV_HUB_URL ?? "http://127.0.0.1:7420",
          "/mcp": process.env.MANTIS_DEV_HUB_URL ?? "http://127.0.0.1:7420",
        }),
    },
  },
}));
