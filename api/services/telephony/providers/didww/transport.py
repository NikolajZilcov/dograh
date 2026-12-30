"""Only an owning worker can supply the native call (never a public socket)."""


async def create_transport(
    websocket,
    workflow_run_id,
    audio_config,
    organization_id,
    *,
    native_call,
    ambient_noise_config=None,
    telephony_configuration_id=None,
    is_realtime=False,
):
    from api.services.pipecat.audio_mixer import build_audio_out_mixer
    from api.services.pipecat.transport_params import realtime_param_overrides
    from api.services.sip_runtime.bridge import CallTransport
    from api.services.telephony.factory import load_credentials_for_transport

    if websocket is not None or not telephony_configuration_id:
        raise ValueError("Native SIP call required")
    await load_credentials_for_transport(
        organization_id, telephony_configuration_id, expected_provider="didww"
    )
    rate = audio_config.transport_out_sample_rate
    mixer = await build_audio_out_mixer(rate, ambient_noise_config)
    return CallTransport(
        native_call,
        sample_rate=rate,
        audio_out_mixer=mixer,
        **realtime_param_overrides(is_realtime),
    )
