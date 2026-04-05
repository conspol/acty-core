import pytest

from tests.support.asyncio_tools import wait_until


@pytest.mark.asyncio
async def test_wait_until_timeout_message() -> None:
    with pytest.raises(TimeoutError, match="custom timeout"):
        await wait_until(lambda: False, timeout=0.01, message="custom timeout")


@pytest.mark.asyncio
async def test_wait_until_timeout_on_timeout_message() -> None:
    with pytest.raises(TimeoutError, match="dynamic detail"):
        await wait_until(lambda: False, timeout=0.01, on_timeout=lambda: "dynamic detail")


@pytest.mark.asyncio
async def test_wait_until_rejects_message_and_on_timeout() -> None:
    with pytest.raises(ValueError, match="either message or on_timeout"):
        await wait_until(
            lambda: False,
            timeout=0.01,
            message="custom timeout",
            on_timeout=lambda: "dynamic detail",
        )
