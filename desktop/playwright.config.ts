import { defineConfig, devices } from "@playwright/test";

const port = Number(process.env.SCRY_E2E_PORT) || 1429;
const baseURL = `http://127.0.0.1:${port}`;

export default defineConfig({
  testDir: "./e2e",
  fullyParallel: false,
  workers: 1,
  forbidOnly: !!process.env.CI,
  retries: process.env.CI ? 1 : 0,
  reporter: [["list"]],
  timeout: 15_000,
  expect: { timeout: 6_000 },
  use: {
    baseURL,
    actionTimeout: 6_000,
    trace: "on-first-retry",
    screenshot: "only-on-failure",
  },
  projects: [
    {
      name: "chromium",
      use: { ...devices["Desktop Chrome"], viewport: { width: 1280, height: 800 } },
    },
  ],
  webServer: {
    command: `SCRY_MOCK=1 SCRY_PORT=${port} ./node_modules/.bin/vite --host 127.0.0.1`,
    url: baseURL,
    reuseExistingServer: !process.env.CI,
    timeout: 30_000,
  },
});
