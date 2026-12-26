import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [react()],
  // For "npm run dev": send API calls to the running api service.
  server: { proxy: {
    "/api": "http://127.0.0.1:8001",
    "/ws": { target: "ws://127.0.0.1:8001", ws: true },
  } },
  test: { environment: "jsdom" },
});
