import sys
import os

sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

from src.bot.discord_bot import run_bot

if __name__ == "__main__":
    run_bot()
