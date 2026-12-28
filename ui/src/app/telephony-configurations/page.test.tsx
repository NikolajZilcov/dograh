import { render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { expect, it, vi } from "vitest";

import TelephonyConfigurationsPage from "./page";

const mocks = vi.hoisted(() => ({
  auth: { user: { id: 1 }, loading: false, getAccessToken: vi.fn() },
  can: vi.fn(),
  list: vi.fn(),
}));

vi.mock("next/navigation", () => ({ useSearchParams: () => new URLSearchParams() }));
vi.mock("@/lib/auth", () => ({ useAuth: () => mocks.auth }));
vi.mock("@/context/AccessContext", () => ({ useAccess: () => ({ can: mocks.can }) }));
vi.mock("@/context/TelephonyConfigWarningsContext", () => ({ useTelephonyConfigWarnings: () => ({}) }));
vi.mock("@/components/layout/PageLayout", () => ({
  PageLayout: ({ children }: { children: ReactNode }) => <>{children}</>,
  PageSection: ({ children, actions }: { children: ReactNode; actions: ReactNode }) => <>{actions}{children}</>,
}));
vi.mock("@/components/telephony/ConfigFormDialog", () => ({ ConfigFormDialog: () => null }));
vi.mock("@/client/sdk.gen", () => ({
  listTelephonyConfigurationsApiV1OrganizationsTelephonyConfigsGet: mocks.list,
}));

it.each([true, false])("limits setup edits to managers (manage=%s)", async (manage) => {
  mocks.can.mockReturnValue(manage);
  mocks.list.mockResolvedValue({ data: { configurations: [{
    id: 5, name: "Carrier", provider: "didww", setup_actions: "didww", is_ready_for_outbound: false,
  }] } });
  render(<TelephonyConfigurationsPage />);
  await screen.findByText("Carrier");
  expect(screen.getByText("Setup incomplete")).toBeTruthy();
  expect(screen.queryByTitle("Set as default outbound")).toBeNull();
  expect(Boolean(screen.queryByText("Add configuration"))).toBe(manage);
  expect(Boolean(screen.queryByTitle("Edit"))).toBe(manage);
  expect(Boolean(screen.queryByTitle("Delete"))).toBe(manage);
});
