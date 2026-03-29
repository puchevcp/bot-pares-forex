"""
Telegram Notifier
Sends HTML-formatted messages to your Telegram chat.

Environment Variables:
  TELEGRAM_TOKEN  - Bot token from @BotFather
  CHAT_ID         - Your Telegram chat ID
"""
import asyncio
import logging
import os
import aiohttp

logger = logging.getLogger("Telegram")

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID        = os.environ.get("CHAT_ID", "")


async def send_telegram(message: str):
    """Send an HTML-formatted message to Telegram."""
    if not TELEGRAM_TOKEN or not CHAT_ID:
        logger.warning("Telegram not configured (missing TELEGRAM_TOKEN or CHAT_ID).")
        return False

    url     = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {
        "chat_id":                  CHAT_ID,
        "text":                     message,
        "parse_mode":               "HTML",
        "disable_web_page_preview": True,
    }
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, timeout=10) as resp:
                if resp.status != 200:
                    logger.error(f"Telegram error {resp.status}: {await resp.text()}")
                    return False
                return True
    except Exception as e:
        logger.error(f"Telegram exception: {e}")
        return False
