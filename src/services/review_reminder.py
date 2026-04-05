# src/services/review_reminder.py
import json
import requests
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from ..clients.notion import NotionClient
from ..utils.logger import log

# Discord embed description has a 4096-character limit
DISCORD_DESCRIPTION_LIMIT = 4096


class ReviewReminderService:
    """
    Service that checks the Trade Journal DB for trades missing review notes
    and sends a Discord reminder for trades older than 24 hours.
    """

    def __init__(self, notion_client: NotionClient, journal_db_id: str, webhook_url: Optional[str]):
        """
        Args:
            notion_client: An initialized NotionClient instance.
            journal_db_id: The Notion database ID for the Trade Journal.
            webhook_url: The Discord webhook URL for sending reminders.
        """
        self.notion = notion_client
        self.journal_db_id = journal_db_id
        self.webhook_url = webhook_url

    def run(self):
        """Main entry point: find unreviewed trades and send reminder if needed."""
        log.info("Querying Trade Journal for entries with empty Notes...")

        # Step 1: Query journal entries where Notes is empty
        filter_conditions = {
            "property": "Notes",
            "rich_text": {"is_empty": True}
        }
        journal_entries = self.notion.query_database(self.journal_db_id, filter_conditions=filter_conditions)
        log.info(f"Found {len(journal_entries)} journal entries with empty Notes.")

        if not journal_entries:
            log.info("No unreviewed journal entries found. Nothing to do.")
            return

        # Step 2: Resolve Trade Link relations and extract trade details
        now = datetime.now(timezone.utc)
        pending_trades = []

        for entry in journal_entries:
            try:
                properties = entry.get("properties", {})

                # Get Trade Link relation page IDs
                trade_link = properties.get("Trade Link", {}).get("relation", [])
                if not trade_link:
                    log.warning(f"Journal entry {entry['id']} has no Trade Link relation. Skipping.")
                    continue

                # Retrieve the first related Main_Account page
                related_page_id = trade_link[0]["id"]
                trade_page = self.notion.get_page(related_page_id)
                trade_props = trade_page.get("properties", {})

                # Extract Symbol
                symbol = trade_props.get("Symbol", {}).get("select", {})
                symbol = symbol.get("name", "Unknown") if symbol else "Unknown"

                # Extract Side
                side = trade_props.get("Side", {}).get("select", {})
                side = side.get("name", "Unknown") if side else "Unknown"

                # Extract PnL
                pnl = trade_props.get("PnL", {}).get("number")
                if pnl is None:
                    pnl = 0.0

                # Extract Timestamp
                date_prop = trade_props.get("Timestamp", {}).get("date")
                if not date_prop or not date_prop.get("start"):
                    log.warning(f"Trade page {related_page_id} has no Timestamp. Skipping.")
                    continue

                trade_time = datetime.fromisoformat(date_prop["start"])
                # If no timezone info, assume UTC
                if trade_time.tzinfo is None:
                    trade_time = trade_time.replace(tzinfo=timezone.utc)

                # Step 3: Filter — only trades older than 24 hours
                hours_since = (now - trade_time).total_seconds() / 3600
                if hours_since < 24:
                    continue

                pending_trades.append({
                    "symbol": symbol,
                    "side": side,
                    "pnl": pnl,
                    "hours_since": hours_since,
                })

            except Exception as e:
                log.warning(f"Error processing journal entry {entry.get('id', 'unknown')}: {e}. Skipping.")
                continue

        # Step 4 & 5: Send reminder or stay silent
        if pending_trades:
            log.info(f"Found {len(pending_trades)} trades pending review (>24h). Sending reminder...")
            self._send_discord_reminder(pending_trades)
        else:
            log.info("No trades pending review older than 24 hours. No reminder sent.")

    def _send_discord_reminder(self, pending_trades: List[Dict[str, Any]]):
        """Sends a Discord embed notification listing trades pending review."""
        if not self.webhook_url:
            log.warning("Discord webhook URL not configured. Skipping reminder notification.")
            return

        count = len(pending_trades)

        # Build description lines, one per trade
        lines = []
        for t in pending_trades:
            pnl_str = f"+{t['pnl']:.2f}" if t['pnl'] >= 0 else f"{t['pnl']:.2f}"
            lines.append(f"• {t['symbol']} {t['side']} | PnL: {pnl_str} U | {t['hours_since']:.0f}h ago")

        description = "\n".join(lines)

        # Truncate if exceeding Discord's 4096-char description limit
        if len(description) > DISCORD_DESCRIPTION_LIMIT:
            # Find how many lines fit
            truncated_lines = []
            current_len = 0
            suffix = f"\n... 還有更多筆交易未顯示"
            max_len = DISCORD_DESCRIPTION_LIMIT - len(suffix)
            for line in lines:
                if current_len + len(line) + 1 > max_len:
                    break
                truncated_lines.append(line)
                current_len += len(line) + 1
            description = "\n".join(truncated_lines) + suffix

        embed = {
            "title": f"⏰ 覆盤提醒：你有 {count} 筆交易還沒寫筆記",
            "color": 0xFFA500,
            "description": description,
            "footer": {"text": f"Review Reminder • {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"}
        }

        payload = {"embeds": [embed]}

        try:
            response = requests.post(
                self.webhook_url,
                data=json.dumps(payload),
                headers={"Content-Type": "application/json"}
            )
            if response.status_code != 204:
                log.error(f"Failed to send review reminder: {response.status_code} - {response.text}")
            else:
                log.info(f"Review reminder sent successfully for {count} trades.")
        except Exception as e:
            log.error(f"Error sending review reminder: {e}")
