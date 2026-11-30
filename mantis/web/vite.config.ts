import { defineConfig } from "vite";

export default defineConfig({
  build: {
    rolldownOptions: {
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
      "/api/hub/v1": process.env.MANTIS_DEV_HUB_URL ?? "http://127.0.0.1:7420",
    },
  },
});
