import sys
import types
import unittest
from unittest.mock import Mock

try:
    import aiohttp  # noqa: F401
except ModuleNotFoundError:
    aiohttp_module = types.ModuleType("aiohttp")

    class ClientTimeout:
        def __init__(self, **kwargs):
            pass

    aiohttp_module.ClientSession = object
    aiohttp_module.ClientTimeout = ClientTimeout
    sys.modules["aiohttp"] = aiohttp_module

try:
    from astrbot.api import logger  # noqa: F401
except ModuleNotFoundError:
    astrbot_module = types.ModuleType("astrbot")
    api_module = types.ModuleType("astrbot.api")
    api_module.logger = Mock()
    astrbot_module.api = api_module
    sys.modules["astrbot"] = astrbot_module
    sys.modules["astrbot.api"] = api_module

from youtube_monitor import (
    _is_requested_channel_page,
    _parse_live_page,
    fetch_live_status,
    is_offline_transition_confirmed,
)


CHANNEL_ID = "UC" + "a" * 22


class FakeResponse:
    def __init__(self, url, text, status=200):
        self.url = url
        self.status = status
        self._text = text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    async def text(self, errors=None):
        return self._text


class FakeSession:
    def __init__(self, response):
        self.response = response
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self.response


class YouTubeLivePageTests(unittest.IsolatedAsyncioTestCase):
    def test_offline_transition_requires_confirmation_after_live(self):
        self.assertFalse(is_offline_transition_confirmed(True, 1))
        self.assertTrue(is_offline_transition_confirmed(True, 2))
        self.assertTrue(is_offline_transition_confirmed(False, 1))

    def test_missing_player_data_is_unknown(self):
        self.assertIsNone(_parse_live_page("<html>challenge page</html>"))

    def test_live_player_data_is_detected(self):
        html = (
            'var ytInitialPlayerResponse = {"videoDetails":'
            '{"videoId":"abcdefghijk","title":"Live","author":"Creator",'
            '"isLive":true},"microformat":{"playerMicroformatRenderer":'
            '{"liveBroadcastDetails":{"isLiveNow":true}}}};'
        )
        self.assertTrue(_parse_live_page(html)["is_live"])

    def test_channel_homepage_is_verified_before_marking_offline(self):
        html = (
            '<meta property="og:title" content="Creator">'
            f'<script>"externalId":"{CHANNEL_ID}"</script>'
        )
        self.assertTrue(
            _is_requested_channel_page(
                html,
                f"https://www.youtube.com/channel/{CHANNEL_ID}",
                {"path": f"/channel/{CHANNEL_ID}", "channel_id": CHANNEL_ID},
            )
        )
        self.assertFalse(
            _is_requested_channel_page(
                html,
                "https://www.youtube.com/consent",
                {"path": f"/channel/{CHANNEL_ID}", "channel_id": CHANNEL_ID},
            )
        )

    async def test_unparseable_redirect_returns_unknown_without_api_request(self):
        session = FakeSession(
            FakeResponse("https://www.youtube.com/consent", "<html>challenge</html>")
        )
        result = await fetch_live_status(
            session,
            {"path": f"/channel/{CHANNEL_ID}", "channel_id": CHANNEL_ID},
        )
        self.assertIsNone(result)
        self.assertEqual(len(session.calls), 1)
        self.assertTrue(session.calls[0][0].endswith("/live"))

    async def test_verified_channel_homepage_means_not_live(self):
        html = (
            '<meta property="og:title" content="Creator">'
            f'<script>"externalId":"{CHANNEL_ID}"</script>'
        )
        session = FakeSession(
            FakeResponse(f"https://www.youtube.com/channel/{CHANNEL_ID}", html)
        )
        result = await fetch_live_status(
            session,
            {"path": f"/channel/{CHANNEL_ID}", "channel_id": CHANNEL_ID},
        )
        self.assertIsNotNone(result)
        self.assertFalse(result["is_live"])


if __name__ == "__main__":
    unittest.main()
