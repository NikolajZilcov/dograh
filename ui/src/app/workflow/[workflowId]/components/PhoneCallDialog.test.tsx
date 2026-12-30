import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { beforeEach, expect, it, vi } from 'vitest';

import { PhoneCallDialog } from './PhoneCallDialog';

const mocks = vi.hoisted(() => ({ call: vi.fn(), configs: vi.fn(), numbers: vi.fn(), dismissed: false, markAction: vi.fn() }));
vi.mock('react-international-phone/style.css', () => ({}));
vi.mock('next/navigation', () => ({ useRouter: () => ({ push: vi.fn() }) }));
vi.mock('posthog-js', () => ({ default: { capture: vi.fn() } }));
vi.mock('@/lib/auth', () => ({ useAuth: () => ({ user: { id: '1', organizationId: '1' }, loading: false }) }));
vi.mock('@/context/AppConfigContext', () => ({ useAppConfig: () => ({ config: { deploymentMode: 'oss' } }) }));
vi.mock('@/context/DograhAccountContext', () => ({ useDograhAccount: () => ({ status: 'missing', refresh: vi.fn() }) }));
vi.mock('@/context/UserConfigContext', () => ({ useUserConfig: () => ({ refreshConfig: vi.fn() }) }));
vi.mock('@/context/OnboardingContext', () => ({ useOnboarding: () => ({ loading: false, hasCompletedAction: () => mocks.dismissed, markActionCompleted: mocks.markAction }) }));
vi.mock('@/components/model-connections/DograhAccountConnect', () => ({
    DograhAccountConnectFlow: ({ onConnected }: { onConnected: () => Promise<void> }) => <button onClick={() => void onConnected()}>Approve on Dograh</button>,
}));
vi.mock('@/client/sdk.gen', () => ({
    getPreferencesApiV1OrganizationsPreferencesGet: async () => ({ data: { test_phone_number: 'SIP/test' } }),
    listTelephonyConfigurationsApiV1OrganizationsTelephonyConfigsGet: mocks.configs,
    listPhoneNumbersApiV1OrganizationsTelephonyConfigsConfigIdPhoneNumbersGet: mocks.numbers,
    getTelephonyProvidersMetadataApiV1OrganizationsTelephonyProvidersMetadataGet: async () => ({
        data: { providers: [
            { display_name: 'DIDWW', setup_actions: 'didww' },
            { display_name: 'Twilio' },
            { display_name: 'Inbound only', supports_outbound: false },
            { display_name: 'SIP connector', connectivity: 'sip' },
        ] },
    }),
    initiateCallApiV1TelephonyInitiateCallPost: mocks.call,
}));

const ready = { id: 3, name: 'SIP trunk', provider: 'sip', is_ready_for_outbound: true };
const setupOnly = { id: 4, name: 'DIDWW', provider: 'didww', setup_actions: 'didww', is_default_outbound: true, is_ready_for_outbound: false };

beforeEach(() => {
    vi.clearAllMocks();
    mocks.dismissed = false;
    mocks.configs.mockResolvedValue({ data: { configurations: [ready] } });
    mocks.numbers.mockResolvedValue({ data: { phone_numbers: [] } });
    mocks.call.mockResolvedValue({ data: { message: 'Call initiated' } });
});

it('recommends only live outbound API providers when the only account is setup-only', async () => {
    mocks.configs.mockResolvedValue({ data: { configurations: [setupOnly] } });
    render(<PhoneCallDialog open onOpenChange={vi.fn()} workflowId={41} user={{ id: '1' }} />);
    const prompt = await screen.findByText(/Open an account with Twilio,/);
    expect(prompt.textContent).not.toMatch(/DIDWW|Inbound only|SIP connector/);
    expect(screen.queryByRole('button', { name: 'Start Call' })).toBeNull();
    expect(mocks.numbers).not.toHaveBeenCalled();
});

it('requires explicit selection even for a default local test peer', async () => {
    mocks.configs.mockResolvedValue({ data: { configurations: [{ ...setupOnly, ready_for_outbound_test: true }] } });
    render(<PhoneCallDialog open onOpenChange={vi.fn()} workflowId={41} user={{ id: '1' }} />);
    const start = await screen.findByRole<HTMLButtonElement>('button', { name: 'Start Call' });
    expect(start.disabled).toBe(true);
    expect(screen.getByText('Select a configuration')).toBeTruthy();
    expect(mocks.numbers).not.toHaveBeenCalled();
});

it('allows a ready configuration with setup actions', async () => {
    mocks.configs.mockResolvedValue({ data: { configurations: [{ ...setupOnly, is_ready_for_outbound: true }] } });
    render(<PhoneCallDialog open onOpenChange={vi.fn()} workflowId={41} user={{ id: '1' }} />);
    await screen.findByRole('button', { name: 'Start Call' });
    expect(mocks.numbers).toHaveBeenCalledWith({ path: { config_id: setupOnly.id } });
});

it('loads caller IDs only for a callable account, even with a setup-only default', async () => {
    mocks.configs.mockResolvedValue({ data: { configurations: [setupOnly, ready] } });
    render(<PhoneCallDialog open onOpenChange={vi.fn()} workflowId={41} user={{ id: '1' }} />);
    await screen.findByRole('button', { name: 'Start Call' });
    expect(mocks.numbers).toHaveBeenCalledOnce();
    expect(mocks.numbers).toHaveBeenCalledWith({ path: { config_id: ready.id } });
});

it('waits for Start Call before showing model setup and preserves the destination', async () => {
    render(<PhoneCallDialog open onOpenChange={vi.fn()} workflowId={41} user={{ id: '1' }} />);
    const start = await screen.findByRole('button', { name: 'Start Call' });
    expect(screen.queryByRole('dialog', { name: 'Set up AI models' })).toBeNull();
    fireEvent.click(start);
    expect(await screen.findByRole('dialog', { name: 'Set up AI models' })).toBeTruthy();
    expect(mocks.call).not.toHaveBeenCalled();
    expect(start.textContent).toBe('Start Call');
    fireEvent.click(screen.getByText('Approve on Dograh'));
    fireEvent.click(screen.getByText('Continue'));
    await waitFor(() => expect(mocks.call).toHaveBeenCalledOnce());
    expect(mocks.call).toHaveBeenCalledWith({ body: { workflow_id: 41, phone_number: 'SIP/test', telephony_configuration_id: 3, from_phone_number_id: null } });
});

it('allows a phone call using existing providers when setup is skipped', async () => {
    render(<PhoneCallDialog open onOpenChange={vi.fn()} workflowId={41} user={{ id: '1' }} />);
    fireEvent.click(await screen.findByRole('button', { name: 'Start Call' }));
    fireEvent.click(await screen.findByText('Skip for now'));
    await waitFor(() => expect(mocks.call).toHaveBeenCalledOnce());
    expect(mocks.markAction).toHaveBeenCalledWith('model_setup_dismissed:1');
});
