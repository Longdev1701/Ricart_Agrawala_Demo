import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const nodeProxy = process.env.VITE_NODE_PROXY || "http://127.0.0.1:8080";

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": nodeProxy,
      "/health": nodeProxy
    }
  }
});
