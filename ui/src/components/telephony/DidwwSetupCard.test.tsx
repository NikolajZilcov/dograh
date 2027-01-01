import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, expect, it, vi } from "vitest";

import type { PhoneNumberResponse } from "@/client/types.gen";

import { ConfigFormDialog } from "./ConfigFormDialog";
import { DidwwSetupCard } from "./DidwwSetupCard";

const mocks = vi.hoisted(() => ({
  auth: { user: { id: 1 }, getAccessToken: vi.fn() },
  action: vi.fn(),
  status: vi.fn(),
  metadata: vi.fn(),
}));

vi.mock("@/lib/auth", () => ({ useAuth: () => mocks.auth }));
vi.mock("@/client/sdk.gen", () => ({
  didwwSetupAction: mocks.action,
  didwwSetupStatus: mocks.status,
  getTelephonyProvidersMetadataApiV1OrganizationsTelephonyProvidersMetadataGet: mocks.metadata,
}));

const status = {
  has_key: true,
  access: { dids: true, voice_in_trunks: true, voice_out_trunks: false },
  receiver: "8.8.8.8",
  inbound_id: "new-trunk",
  verified_routes: [],
  routing_enabled: true,
};
const number: PhoneNumberResponse = {
  telephony_configuration_id: 5, address_normalized: "+14155550100", address_type: "pstn",
  is_default_caller_id: false, created_at: "2026-01-01", updated_at: "2026-01-01",
  id: 9, is_active: true, address: "+14155550100", inbound_workflow_id: 7,
  extra_metadata: { provider: { did_id: "did" } },
};
const props = { configId: 5, numbers: [number], onChanged: vi.fn(), canManage: true };

beforeEach(() => {
  vi.clearAllMocks();
  mocks.status.mockResolvedValue({ data: status });
  mocks.action.mockResolvedValue({ data: { status, preview: {
    address: number.address, workflow: 7, previous: "old-trunk", target: "new-trunk",
    ip: status.receiver, confirmation: "preview-ticket",
  } } });
});

it("shows partial permissions and manual guidance without actions to readers", async () => {
  render(<DidwwSetupCard {...props} canManage={false} />);
  await screen.findByText(/outbound denied/);
  expect(screen.getByText(/Approval unconfirmed/)).toBeTruthy();
  expect(screen.getByText(/original SIP username/)).toBeTruthy();
  expect(screen.queryByRole("button")).toBeNull();
});

it("previews only a selected, assigned DID and submits only after confirmation", async () => {
  render(<DidwwSetupCard {...props} />);
  const button = await screen.findByRole("button", { name: "Preview route" });
  expect(button.hasAttribute("disabled")).toBe(true);
  expect(screen.queryByText("Prepare outbound trunk")).toBeNull();
  fireEvent.change(screen.getByLabelText("Setup number"), { target: { value: "9" } });
  fireEvent.click(button);
  await screen.findByText(/old-trunk/);
  fireEvent.click(screen.getByText("Cancel"));
  expect(mocks.action).toHaveBeenCalledTimes(1);
  fireEvent.click(button);
  fireEvent.click(await screen.findByText("Confirm route"));
  await waitFor(() => expect(mocks.action).toHaveBeenLastCalledWith(expect.objectContaining({
    path: { config_id: 5 }, body: { action: "confirm", number_id: 9, confirmation: "preview-ticket" },
  })));
  expect(JSON.stringify(localStorage) + JSON.stringify(sessionStorage)).not.toContain("preview-ticket");
});

it("confirms only the selected manual number on a local test peer", async () => {
  const local = { ...status, has_key: false, access: {}, local_testing: true, outbound_credentials: true };
  mocks.status.mockResolvedValue({ data: local });
  mocks.action.mockResolvedValue({ data: { status: local } });
  render(<DidwwSetupCard {...props} numbers={[{ ...number, extra_metadata: {} }]} />);
  fireEvent.change(await screen.findByLabelText("Setup number"), { target: { value: "9" } });
  expect(mocks.action).not.toHaveBeenCalled();
  fireEvent.click(screen.getByText(/I confirm DIDWW approval for \+14155550100/));
  await waitFor(() => expect(mocks.action).toHaveBeenCalledWith(expect.objectContaining({
    path: { config_id: 5 }, body: { action: "approve", number_id: 9, confirmation: number.address_normalized },
  })));
});

it("requires explicit transfer limits and can turn them back off", async () => {
  const local = { ...status, local_testing: true, attested_number: number.address };
  const policy = { destinations: ["+14155550123", "+4420*"], max_seconds: 600, daily_seconds: 1200 };
  mocks.status.mockResolvedValue({ data: local });
  mocks.action.mockResolvedValueOnce({ data: { status: { ...local, transfer_policy: policy } } });
  render(<DidwwSetupCard {...props} />);
  fireEvent.change(await screen.findByLabelText(/Allowed numbers/), { target: { value: policy.destinations.join(", ") } });
  fireEvent.change(screen.getByLabelText(/rolling 24 hours/), { target: { value: "1200" } });
  fireEvent.click(screen.getByText("Save transfer limits"));
  fireEvent.click(await screen.findByText("Disable transfers"));
  await waitFor(() => expect(mocks.action).toHaveBeenCalledTimes(2));
  expect(mocks.action.mock.calls.map(([request]) => request.body)).toEqual([
    { action: "transfer_policy", transfer_policy: policy },
    { action: "transfer_policy", transfer_policy: null },
  ]);
});

it("previews the selected receiver and requires an explicit egress update", async () => {
  const endpoints = { east: "8.8.8.8:5060", west: "8.8.4.4:5080" };
  const egress = ["8.8.4.4", "8.8.8.8"];
  mocks.status.mockResolvedValue({ data: {
    ...status, endpoints, egress, trunks: { west: "other" },
    previous_egress: ["8.8.8.8"], outbound_id: "outbound",
  } });
  render(<DidwwSetupCard {...props} />);
  fireEvent.change(await screen.findByLabelText("Receiver endpoint"), { target: { value: "west" } });
  fireEvent.change(screen.getByLabelText("Setup number"), { target: { value: "9" } });
  expect(screen.getByText("Trunk: other")).toBeTruthy();
  expect(mocks.action).not.toHaveBeenCalled();
  fireEvent.click(screen.getByText("Confirm IP changes"));
  await waitFor(() => expect(mocks.action).toHaveBeenCalledWith(expect.objectContaining({
    body: { action: "sync_egress", egress, confirmation: "outbound:8.8.8.8" },
  })));
});

it("offers recovery after reverting to the last verified egress", async () => {
  const egress = ["8.8.8.8"];
  mocks.status.mockResolvedValue({ data: {
    ...status, endpoints: { east: "8.8.8.8:5060" }, egress, trunks: {},
    previous_egress: egress, pending_egress: ["8.8.4.4"], outbound_id: "outbound",
  } });
  render(<DidwwSetupCard {...props} />);
  expect(await screen.findByText(/Pending IP change: 8.8.4.4/)).toBeTruthy();
  fireEvent.click(screen.getByText("Confirm IP changes"));
  await waitFor(() => expect(mocks.action).toHaveBeenCalledWith(expect.objectContaining({
    body: { action: "sync_egress", egress, confirmation: "outbound:8.8.8.8" },
  })));
});

it("disables confirmation before deployment", async () => {
  const blocked = { ...status, routing_enabled: false };
  mocks.status.mockResolvedValue({ data: blocked });
  mocks.action.mockResolvedValueOnce({ data: { status: blocked, preview: { address: number.address } } });
  render(<DidwwSetupCard {...props} />);
  fireEvent.change(await screen.findByLabelText("Setup number"), { target: { value: "9" } });
  fireEvent.click(screen.getByText("Preview route"));
  expect((await screen.findByText("Confirm route")).hasAttribute("disabled")).toBe(true);
});

it("uses the registry password input and forgets unsaved values when closed", async () => {
  mocks.metadata.mockResolvedValue({ data: { providers: [{
    provider: "didww", display_name: "DIDWW", connectivity: "api", setup_actions: "didww",
    fields: [{ name: "api_key", label: "Production key", sensitive: true, type: "password" }],
  }] } });
  const form = (open: boolean) => <ConfigFormDialog open={open} onOpenChange={vi.fn()} onSaved={vi.fn()} />;
  const { rerender } = render(form(true));
  const field = await screen.findByLabelText(/Production key/);
  expect(field.getAttribute("type")).toBe("password");
  fireEvent.change(field, { target: { value: "private-value" } });
  rerender(form(false));
  rerender(form(true));
  expect((await screen.findByLabelText(/Production key/) as HTMLInputElement).value).toBe("");
  expect(JSON.stringify(localStorage) + JSON.stringify(sessionStorage)).not.toContain("private-value");
});
