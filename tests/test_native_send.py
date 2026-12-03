"""验证 Native 文本发送校验；HTTP 提交使用模拟回执。"""

import asyncio
import os
import sys
from unittest.mock import AsyncMock, Mock

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from wechat_native.native_client import NativeClient  # noqa: E402


@pytest.mark.parametrize("mentions", [{"userIds": ["wxid_member"]}, {"all": True}])
def test_whitespace_with_mentions_is_submitted(mentions) -> None:
    client = NativeClient("http://127.0.0.1:6174/v1", "acct", "token")
    client._session = Mock(closed=False)
    receipt = {"id": "send-1", "accountId": "acct", "destination": "12345@chatroom", "state": "accepted"}
    client._submit_send = AsyncMock(return_value=receipt)
    result = asyncio.run(client.send_text("12345@chatroom", " ", "send-key", mentions))
    assert result == receipt
    client._submit_send.assert_awaited_once_with(
        {"threadId": "12345@chatroom", "text": " ", "mentions": mentions}, "send-key",
    )


@pytest.mark.parametrize("mentions", [None, {}, {"userIds": []}, {"all": False}])
def test_whitespace_without_mentions_is_not_submitted(mentions) -> None:
    client = NativeClient("http://127.0.0.1:6174/v1", "acct", "token")
    client._submit_send = AsyncMock()
    with pytest.raises(ValueError, match="文本不能为空"):
        asyncio.run(client.send_text("12345@chatroom", " \n\t", "send-key", mentions))
    client._submit_send.assert_not_awaited()


def test_empty_text_is_rejected_even_with_mentions() -> None:
    client = NativeClient("http://127.0.0.1:6174/v1", "acct", "token")
    client._submit_send = AsyncMock()
    with pytest.raises(ValueError, match="文本不能为空"):
        asyncio.run(client.send_text("12345@chatroom", "", "send-key", {"userIds": ["wxid_member"]}))
    client._submit_send.assert_not_awaited()
