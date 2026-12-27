import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

export default defineConfig({
  base: "./",
  plugins: [react()],
  build: {
    outDir: "bundle",
    emptyOutDir: true,
    sourcemap: false,
    rollupOptions: {
      output: {
        // Keep the vendor split stable for WebView caching; the app chunk
        // holds only UI code.
        manualChunks: {
          "react-vendor": ["react", "react-dom", "react-dom/client"],
          "data-vendor": ["@tanstack/react-query", "zustand", "zod"],
          "markdown-vendor": ["react-markdown", "remark-gfm", "remark-math", "rehype-katex", "katex"],
        },
      },
    },
  },
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: ["./src/test/setup.ts"],
    css: false,
    restoreMocks: true,
  },
});
