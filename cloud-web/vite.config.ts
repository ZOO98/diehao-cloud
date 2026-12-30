import { defineConfig } from "vite";

export default defineConfig({
  base: "/",
  server: {
    port: 5178,
    proxy: {
      "/api": {
        target: "http://127.0.0.1:8790",
        changeOrigin: true,
        ws: true,
      },
      "/health": "http://127.0.0.1:8790",
    },
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    target: "es2022",
  },
});
