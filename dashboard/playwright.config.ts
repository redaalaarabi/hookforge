import { defineConfig } from "@playwright/test";

// Starts the API fixture (embedded PostgreSQL, fixed data) and the dashboard.
// Set MVN=scripts/mvn-local.sh when the shell runs as root.
export default defineConfig({
  testDir: "e2e",
  workers: 1,
  fullyParallel: false,
  reporter: [["list"], ["json", { outputFile: "test-results/results.json" }]],
  use: { baseURL: "http://127.0.0.1:3000", browserName: "chromium" },
  webServer: [
    {
      command: "../scripts/dashboard-fixture.sh",
      url: "http://127.0.0.1:18080/api/admin/endpoints",
      timeout: 300_000,
      reuseExistingServer: false,
      stdout: "pipe",
      gracefulShutdown: { signal: "SIGTERM", timeout: 5000 },
    },
    {
      command: "npm run build && HOOKFORGE_API_URL=http://127.0.0.1:18080 HOOKFORGE_ADMIN_TOKEN=test-token npm start -- -H 127.0.0.1",
      url: "http://127.0.0.1:3000",
      timeout: 300_000,
      reuseExistingServer: false,
    },
  ],
});
