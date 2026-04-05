# src/config.py
import os
from dotenv import load_dotenv
# We can't use the logger here easily because it might not be configured yet
# and can cause circular dependencies. For config errors, printing to stderr is standard.

# Exchange names to scan for {NAME}_NOTION_DB_ID env vars
SUPPORTED_EXCHANGES = ["BYBIT", "BINANCE", "OKX", "MEXC", "BITGET"]


def _build_exchanges_dict():
    """
    Build exchanges dict by scanning {NAME}_NOTION_DB_ID env vars.
    Falls back: if NOTION_DB_ID is set but BYBIT_NOTION_DB_ID is not,
    uses NOTION_DB_ID as the Bybit entry (backward compatible).
    """
    exchanges = {}
    for name in SUPPORTED_EXCHANGES:
        db_id = os.getenv(f"{name}_NOTION_DB_ID")
        if db_id:
            exchanges[name.lower()] = {"notion_db_id": db_id}

    # Backward compatibility: NOTION_DB_ID → bybit entry
    if "bybit" not in exchanges:
        fallback = os.getenv("NOTION_DB_ID")
        if fallback:
            exchanges["bybit"] = {"notion_db_id": fallback}

    return exchanges


def load_config():
    """
    Loads configuration from environment variables or a .env file.
    It validates that all necessary variables are present.
    """
    # Load environment variables from .env file if it exists
    # Useful for local development
    dotenv_path = os.path.join(os.path.dirname(__file__), '..', '.env')
    if os.path.exists(dotenv_path):
        load_dotenv(dotenv_path=dotenv_path)

    config = {
        "bybit_api_key": os.getenv("BYBIT_API_KEY"),
        "bybit_api_secret": os.getenv("BYBIT_API_SECRET"),
        "notion_token": os.getenv("NOTION_TOKEN"),
        "notion_db_id": os.getenv("NOTION_DB_ID"),
        "notion_monthly_db_id": os.getenv("NOTION_MONTHLY_DB_ID"),
        "notion_journal_db_id": os.getenv("NOTION_JOURNAL_DB_ID"),
        "discord_webhook_url": os.getenv("DISCORD_WEBHOOK_URL"),
        "discord_bot_token": os.getenv("DISCORD_BOT_TOKEN"),
        "discord_guild_id": os.getenv("DISCORD_GUILD_ID"),
        "exchanges": _build_exchanges_dict(),
    }

    # Only notion_token is universally required.
    # Exchange API keys are validated at usage sites (main.py, start_monitor.py).
    required_vars = ["notion_token"]
    missing_vars = [key for key, value in config.items() if key in required_vars and not value]

    if missing_vars:
        raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")

    return config

# Load configuration once when the module is imported
try:
    settings = load_config()
except ValueError as e:
    # Using print here is intentional as logger might not be set up
    # and this is a critical startup failure.
    print(f"Configuration Error: {e}", file=os.sys.stderr)
    settings = {}
