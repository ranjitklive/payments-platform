import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In dev, proxy /api to Envoy so the UI uses the same path as production.
export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/api": "http://localhost:8000" } },
});
