"""The setup integration must never accept a media stream."""


async def create_transport(*args, **kwargs):
    raise RuntimeError("DIDWW media transport is not connected yet.")
