import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const monitorProxy = process.env.VITE_MONITOR_PROXY || "http://127.0.0.1:8090";

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": monitorProxy,
      "/health": monitorProxy,
      "/ws": {
        target: monitorProxy.replace(/^http/, "ws"),
        ws: true
      }
    }
  }
});
