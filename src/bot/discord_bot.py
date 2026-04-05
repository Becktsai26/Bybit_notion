# src/bot/discord_bot.py
import asyncio
from datetime import datetime, timezone, timedelta
from typing import Optional

import discord
from discord import app_commands

from ..config import settings
from ..clients.notion import NotionClient
from ..utils.logger import log

# Timezone: UTC+8 (台灣時間)
TW_TZ = timezone(timedelta(hours=8))

# Embed colors (matching notifier.py)
COLOR_GREEN = 3066993
COLOR_RED = 15158332
COLOR_GREY = 9807270


class TradingBot(discord.Client):
    def __init__(self):
        intents = discord.Intents.default()
        super().__init__(intents=intents)
        self.tree = app_commands.CommandTree(self)

        self.notion = NotionClient(
            token=settings["notion_token"],
            database_id=settings.get("notion_db_id", ""),
        )
        self.exchanges = settings.get("exchanges", {})
        self.monthly_db_id = settings.get("notion_monthly_db_id")
        self.journal_db_id = settings.get("notion_journal_db_id")

        self._register_commands()

    async def setup_hook(self):
        guild_id = settings.get("discord_guild_id")
        if guild_id:
            guild = discord.Object(id=int(guild_id))
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
            log.info(f"Slash commands synced to guild {guild_id}")
        else:
            await self.tree.sync()
            log.info("Slash commands synced globally (may take up to 1 hour)")

    # ------------------------------------------------------------------
    # Helper: query all exchange DBs and collect trades
    # ------------------------------------------------------------------

    def _fetch_trades_date_range(self, start_iso: str, end_iso: str):
        """Blocking: query all exchange DBs for trades in date range."""
        all_trades = []
        for name, ex in self.exchanges.items():
            db_id = ex.get("notion_db_id")
            if not db_id:
                continue
            pages = self.notion.query_trades_by_date_range(db_id, start_iso, end_iso)
            for p in pages:
                trade = NotionClient.extract_trade_fields(p)
                if not trade.get("exchange"):
                    trade["exchange"] = name.capitalize()
                all_trades.append(trade)
        return all_trades

    def _fetch_recent_trades(self, count: int):
        """Blocking: fetch recent trades from all exchange DBs."""
        all_trades = []
        for name, ex in self.exchanges.items():
            db_id = ex.get("notion_db_id")
            if not db_id:
                continue
            pages = self.notion._query_database_by_id(
                db_id,
                sorts=[{"property": "Timestamp", "direction": "descending"}],
                page_size=count,
            )
            for p in pages:
                trade = NotionClient.extract_trade_fields(p)
                if not trade.get("exchange"):
                    trade["exchange"] = name.capitalize()
                all_trades.append(trade)
        # Sort by timestamp descending
        all_trades.sort(
            key=lambda t: t.get("timestamp") or "", reverse=True
        )
        return all_trades

    # ------------------------------------------------------------------
    # Date range helpers (UTC+8)
    # ------------------------------------------------------------------

    @staticmethod
    def _get_date_range(period: str):
        """Return (start_iso, end_iso) for the given period in UTC+8."""
        now = datetime.now(TW_TZ)
        if period == "today":
            start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            end = start + timedelta(days=1)
        elif period == "week":
            # Monday as week start
            start = (now - timedelta(days=now.weekday())).replace(
                hour=0, minute=0, second=0, microsecond=0
            )
            end = now + timedelta(seconds=1)  # include now
        else:  # month
            start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            end = now + timedelta(seconds=1)
        return start.isoformat(), end.isoformat()

    @staticmethod
    def _current_month_key():
        """Return month key like '2026-04 April' for current month in UTC+8."""
        now = datetime.now(TW_TZ)
        return now.strftime("%Y-%m %B")

    # ------------------------------------------------------------------
    # Register all slash commands
    # ------------------------------------------------------------------

    def _register_commands(self):
        bot = self

        # ── /pnl ──────────────────────────────────────────────────────
        @bot.tree.command(name="pnl", description="查詢損益 (today/week/month)")
        @app_commands.describe(period="查詢區間")
        @app_commands.choices(
            period=[
                app_commands.Choice(name="today", value="today"),
                app_commands.Choice(name="week", value="week"),
                app_commands.Choice(name="month", value="month"),
            ]
        )
        async def pnl_command(
            interaction: discord.Interaction,
            period: app_commands.Choice[str] = None,
        ):
            await interaction.response.defer()
            try:
                period_val = period.value if period else "today"
                embed = await asyncio.to_thread(bot._build_pnl_embed, period_val)
                await interaction.followup.send(embed=embed)
            except Exception as e:
                log.error(f"/pnl error: {e}", exc_info=True)
                await interaction.followup.send(
                    embed=discord.Embed(
                        title="❌ 查詢失敗",
                        description=str(e),
                        color=COLOR_RED,
                    )
                )

        # ── /balance ──────────────────────────────────────────────────
        @bot.tree.command(name="balance", description="查詢帳戶餘額")
        async def balance_command(interaction: discord.Interaction):
            await interaction.response.defer()
            try:
                embed = await asyncio.to_thread(bot._build_balance_embed)
                await interaction.followup.send(embed=embed)
            except Exception as e:
                log.error(f"/balance error: {e}", exc_info=True)
                await interaction.followup.send(
                    embed=discord.Embed(
                        title="❌ 查詢失敗",
                        description=str(e),
                        color=COLOR_RED,
                    )
                )

        # ── /streak ───────────────────────────────────────────────────
        @bot.tree.command(name="streak", description="查詢連勝/連虧")
        async def streak_command(interaction: discord.Interaction):
            await interaction.response.defer()
            try:
                embed = await asyncio.to_thread(bot._build_streak_embed)
                await interaction.followup.send(embed=embed)
            except Exception as e:
                log.error(f"/streak error: {e}", exc_info=True)
                await interaction.followup.send(
                    embed=discord.Embed(
                        title="❌ 查詢失敗",
                        description=str(e),
                        color=COLOR_RED,
                    )
                )

        # ── /last ─────────────────────────────────────────────────────
        @bot.tree.command(name="last", description="查詢最近 N 筆交易")
        @app_commands.describe(count="筆數 (預設 5，最大 15)")
        async def last_command(
            interaction: discord.Interaction, count: int = 5
        ):
            await interaction.response.defer()
            try:
                count = max(1, min(count, 15))
                embed = await asyncio.to_thread(bot._build_last_embed, count)
                await interaction.followup.send(embed=embed)
            except Exception as e:
                log.error(f"/last error: {e}", exc_info=True)
                await interaction.followup.send(
                    embed=discord.Embed(
                        title="❌ 查詢失敗",
                        description=str(e),
                        color=COLOR_RED,
                    )
                )

        # ── /journal ──────────────────────────────────────────────────
        @bot.tree.command(name="journal", description="查詢最近的覆盤筆記")
        @app_commands.describe(symbol="幣種篩選 (選填)")
        async def journal_command(
            interaction: discord.Interaction, symbol: str = None
        ):
            await interaction.response.defer()
            try:
                embed = await asyncio.to_thread(
                    bot._build_journal_embed, symbol
                )
                await interaction.followup.send(embed=embed)
            except Exception as e:
                log.error(f"/journal error: {e}", exc_info=True)
                await interaction.followup.send(
                    embed=discord.Embed(
                        title="❌ 查詢失敗",
                        description=str(e),
                        color=COLOR_RED,
                    )
                )

    # ------------------------------------------------------------------
    # Embed builders (blocking — called via asyncio.to_thread)
    # ------------------------------------------------------------------

    def _build_pnl_embed(self, period: str) -> discord.Embed:
        period_labels = {"today": "今日", "week": "本週", "month": "本月"}
        label = period_labels.get(period, period)

        if period == "month" and self.monthly_db_id:
            # Use Monthly Summary DB for the month view
            month_key = self._current_month_key()
            props = self.notion.get_monthly_record(self.monthly_db_id, month_key)
            if not props:
                return discord.Embed(
                    title=f"📊 {label}損益",
                    description="找不到本月的月度統計資料。",
                    color=COLOR_GREY,
                )

            def _num(name):
                return (props.get(name, {}).get("number")) or 0

            total_pnl = _num("Total PnL")
            wins = int(_num("Wins"))
            losses = int(_num("Losses"))
            total_fees = _num("Total Fees")
            total_trades = wins + losses
            win_rate = (wins / total_trades * 100) if total_trades > 0 else 0

            color = COLOR_GREEN if total_pnl >= 0 else COLOR_RED
            embed = discord.Embed(title=f"📊 {label}損益", color=color)
            embed.add_field(
                name="總盈虧",
                value=f"{'🟢' if total_pnl >= 0 else '🔴'} {total_pnl:+.2f} U",
                inline=True,
            )
            embed.add_field(name="手續費", value=f"{total_fees:.2f} U", inline=True)
            embed.add_field(
                name="勝 / 負",
                value=f"{wins}W / {losses}L",
                inline=True,
            )
            embed.add_field(
                name="勝率", value=f"{win_rate:.1f}%", inline=True
            )
            embed.set_footer(
                text=f"Trading Bot • {datetime.now(TW_TZ).strftime('%H:%M:%S')}"
            )
            return embed

        # today / week: query all exchange DBs
        start_iso, end_iso = self._get_date_range(period)
        trades = self._fetch_trades_date_range(start_iso, end_iso)

        total_pnl = sum(t.get("pnl") or 0 for t in trades)
        total_fees = sum(t.get("fee") or 0 for t in trades)
        wins = sum(1 for t in trades if t.get("result") == "Win")
        losses = sum(1 for t in trades if t.get("result") == "Loss")
        total_trades = len(trades)
        win_rate = (wins / (wins + losses) * 100) if (wins + losses) > 0 else 0

        color = COLOR_GREEN if total_pnl >= 0 else COLOR_RED
        embed = discord.Embed(title=f"📊 {label}損益", color=color)
        embed.add_field(
            name="總盈虧",
            value=f"{'🟢' if total_pnl >= 0 else '🔴'} {total_pnl:+.2f} U",
            inline=True,
        )
        embed.add_field(name="手續費", value=f"{total_fees:.2f} U", inline=True)
        embed.add_field(name="交易次數", value=str(total_trades), inline=True)
        embed.add_field(
            name="勝 / 負",
            value=f"{wins}W / {losses}L",
            inline=True,
        )
        embed.add_field(name="勝率", value=f"{win_rate:.1f}%", inline=True)

        # Per-exchange breakdown
        exchange_pnl = {}
        for t in trades:
            ex = t.get("exchange") or "Unknown"
            exchange_pnl[ex] = exchange_pnl.get(ex, 0) + (t.get("pnl") or 0)
        if len(exchange_pnl) > 1:
            breakdown = "\n".join(
                f"{ex}: {pnl:+.2f} U" for ex, pnl in exchange_pnl.items()
            )
            embed.add_field(name="各交易所明細", value=breakdown, inline=False)

        embed.set_footer(
            text=f"Trading Bot • {datetime.now(TW_TZ).strftime('%H:%M:%S')}"
        )
        return embed

    def _build_balance_embed(self) -> discord.Embed:
        if not self.monthly_db_id:
            return discord.Embed(
                title="💰 帳戶餘額",
                description="未設定 NOTION_MONTHLY_DB_ID。",
                color=COLOR_GREY,
            )

        # Query Monthly Summary DB, sort by Month desc, take first
        results = self.notion._query_database_by_id(
            self.monthly_db_id,
            sorts=[{"property": "Month", "direction": "descending"}],
            page_size=1,
        )
        if not results:
            return discord.Embed(
                title="💰 帳戶餘額",
                description="找不到月度統計資料。",
                color=COLOR_GREY,
            )

        props = results[0]["properties"]

        def _num(name):
            return (props.get(name, {}).get("number")) or 0

        actual_end = _num("Actual End Balance")
        start_balance = _num("Start Balance")
        total_pnl = _num("Total PnL")
        change_pct = (
            (total_pnl / start_balance * 100) if start_balance != 0 else 0
        )

        # Month title
        month_title_parts = props.get("Month", {}).get("title", [])
        month_str = month_title_parts[0]["plain_text"] if month_title_parts else "N/A"

        color = COLOR_GREEN if total_pnl >= 0 else COLOR_RED
        embed = discord.Embed(title="💰 帳戶餘額", color=color)
        embed.add_field(
            name="帳戶餘額",
            value=f"{actual_end:,.2f} U",
            inline=True,
        )
        embed.add_field(
            name="期初餘額",
            value=f"{start_balance:,.2f} U",
            inline=True,
        )
        embed.add_field(
            name="本月盈虧",
            value=f"{'🟢' if total_pnl >= 0 else '🔴'} {total_pnl:+.2f} U",
            inline=True,
        )
        embed.add_field(
            name="本月增減",
            value=f"{change_pct:+.2f}%",
            inline=True,
        )
        embed.add_field(name="月份", value=month_str, inline=True)
        embed.set_footer(
            text=f"Trading Bot • {datetime.now(TW_TZ).strftime('%H:%M:%S')}"
        )
        return embed

    def _build_streak_embed(self) -> discord.Embed:
        trades = self._fetch_recent_trades(30)

        if not trades:
            return discord.Embed(
                title="📈 連勝 / 連虧",
                description="沒有找到任何交易記錄。",
                color=COLOR_GREY,
            )

        # Find current streak from most recent trade
        first_result = None
        streak_count = 0
        for t in trades:
            result = t.get("result")
            if result not in ("Win", "Loss"):
                if streak_count == 0:
                    # Most recent is BE
                    first_result = "BE"
                    streak_count = 1
                break
            if first_result is None:
                first_result = result
                streak_count = 1
            elif result == first_result:
                streak_count += 1
            else:
                break

        if first_result == "Win":
            emoji = "🔥"
            text = f"目前連勝 {streak_count} 筆"
            color = COLOR_GREEN
        elif first_result == "Loss":
            emoji = "❄️"
            text = f"目前連虧 {streak_count} 筆"
            color = COLOR_RED
        else:
            emoji = "➡️"
            text = "最近一筆是 BE"
            color = COLOR_GREY

        embed = discord.Embed(
            title="📈 連勝 / 連虧",
            description=f"{emoji} {text}",
            color=color,
        )
        embed.set_footer(
            text=f"Trading Bot • {datetime.now(TW_TZ).strftime('%H:%M:%S')}"
        )
        return embed

    def _build_last_embed(self, count: int) -> discord.Embed:
        trades = self._fetch_recent_trades(count)
        trades = trades[:count]

        if not trades:
            return discord.Embed(
                title=f"📋 最近 {count} 筆交易",
                description="沒有找到任何交易記錄。",
                color=COLOR_GREY,
            )

        lines = []
        for t in trades:
            result = t.get("result")
            if result == "Win":
                emoji = "✅"
            elif result == "Loss":
                emoji = "❌"
            else:
                emoji = "➡️"

            pnl = t.get("pnl") or 0
            symbol = t.get("symbol") or "N/A"
            side = t.get("side") or "N/A"
            exchange = t.get("exchange") or "N/A"

            # Format timestamp to readable time
            ts = t.get("timestamp") or ""
            if ts:
                try:
                    dt = datetime.fromisoformat(ts)
                    ts_display = dt.astimezone(TW_TZ).strftime("%m/%d %H:%M")
                except (ValueError, TypeError):
                    ts_display = ts[:16]
            else:
                ts_display = "N/A"

            lines.append(
                f"{emoji} **{symbol}** {side} | {pnl:+.2f} U | {exchange} | {ts_display}"
            )

        embed = discord.Embed(
            title=f"📋 最近 {count} 筆交易",
            description="\n".join(lines),
            color=COLOR_GREEN,
        )
        embed.set_footer(
            text=f"Trading Bot • {datetime.now(TW_TZ).strftime('%H:%M:%S')}"
        )
        return embed

    def _build_journal_embed(self, symbol: Optional[str]) -> discord.Embed:
        if not self.journal_db_id:
            return discord.Embed(
                title="📓 覆盤筆記",
                description="未設定 NOTION_JOURNAL_DB_ID。",
                color=COLOR_GREY,
            )

        # Build filter
        filter_obj = None
        if symbol:
            filter_obj = {
                "property": "Journal Entry",
                "title": {"contains": symbol},
            }

        results = self.notion._query_database_by_id(
            self.journal_db_id,
            filter=filter_obj,
            sorts=[{"property": "Journal Entry", "direction": "descending"}],
            page_size=10,
        )

        # Find first entry with Notes content
        found = None
        for page in results:
            props = page.get("properties", {})
            notes_rt = props.get("Notes", {}).get("rich_text", [])
            if notes_rt and notes_rt[0].get("plain_text", "").strip():
                found = page
                break

        if not found:
            desc = f"找不到相關的覆盤筆記。" if symbol else "找不到有筆記內容的記錄。"
            return discord.Embed(
                title="📓 覆盤筆記",
                description=desc,
                color=COLOR_GREY,
            )

        props = found.get("properties", {})

        # Journal Entry (title)
        title_parts = props.get("Journal Entry", {}).get("title", [])
        journal_title = title_parts[0]["plain_text"] if title_parts else "N/A"

        # Notes content
        notes_rt = props.get("Notes", {}).get("rich_text", [])
        notes_text = notes_rt[0]["plain_text"] if notes_rt else ""
        # Truncate to 1024 chars for embed field limit
        if len(notes_text) > 1024:
            notes_text = notes_text[:1021] + "..."

        embed = discord.Embed(
            title="📓 覆盤筆記",
            color=COLOR_GREEN,
        )
        embed.add_field(name="交易", value=journal_title, inline=False)
        embed.add_field(name="筆記內容", value=notes_text or "（無內容）", inline=False)
        embed.set_footer(
            text=f"Trading Bot • {datetime.now(TW_TZ).strftime('%H:%M:%S')}"
        )
        return embed


def run_bot():
    """Entry point to start the Discord bot."""
    token = settings.get("discord_bot_token")
    if not token:
        log.critical("DISCORD_BOT_TOKEN is not set. Cannot start bot.")
        return

    if not settings.get("exchanges"):
        log.warning("No exchange Notion DB IDs configured. Bot queries may return empty results.")

    bot = TradingBot()
    log.info("--- Starting Discord Trading Bot ---")
    bot.run(token)
