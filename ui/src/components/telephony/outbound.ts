import type { TelephonyConfigurationListItem } from '@/client/types.gen';

type OutboundCapability = Pick<TelephonyConfigurationListItem, 'supports_outbound'>;

export const supportsOutbound = (provider: OutboundCapability) =>
    provider.supports_outbound !== false;

export const isCallable = (config: TelephonyConfigurationListItem) =>
    supportsOutbound(config) && !config.inactive &&
    (config.is_ready_for_outbound !== false || config.ready_for_outbound_test === true);

export const defaultOutbound = (configs: TelephonyConfigurationListItem[]) => {
    const live = configs.filter((config) => isCallable(config) && !config.ready_for_outbound_test);
    return live.find((config) => config.is_default_outbound) ?? live[0];
};
