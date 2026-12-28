import type { TelephonyConfigurationListItem } from '@/client/types.gen';

type OutboundCapability = Pick<TelephonyConfigurationListItem, 'supports_outbound' | 'setup_actions'>;

export const supportsOutbound = (provider: OutboundCapability) =>
    provider.supports_outbound !== false && !provider.setup_actions;

export const isCallable = (config: TelephonyConfigurationListItem) =>
    supportsOutbound(config) && config.is_ready_for_outbound !== false && !config.inactive;
