# src/clients/notion.py
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from notion_client import Client
from notion_client.errors import APIResponseError

from ..utils.exceptions import NotionApiException
from ..utils.logger import log

# Notion API has a rate limit of an average of 3 requests per second.
NOTION_REQUEST_DELAY = 0.4  # seconds, slightly more than 1/3

class NotionClient:
    """
    A client for interacting with the Notion API.
    Handles querying the database for the last sync time and creating new records.
    """

    def __init__(self, token: str, database_id: str):
        """
        Initializes the Notion client.

        Args:
            token: The Notion integration token.
            database_id: The ID of the Notion database to sync with.
        """
        self.client = Client(auth=token)
        self.database_id = database_id

    def get_last_sync_timestamp(self, timestamp_col_name: str = "Timestamp") -> Optional[int]:
        """
        Retrieves the timestamp of the most recent entry in the Notion database.

        Args:
            timestamp_col_name: The name of the 'Date' column in Notion.

        Returns:
            The timestamp of the last record in milliseconds, or None if the DB is empty.
        """
        try:
            response = self.client.databases.query(
                database_id=self.database_id,
                sorts=[{"property": timestamp_col_name, "direction": "descending"}],
                page_size=1,
            )
            if not response["results"]:
                return None
            
            date_prop = response["results"][0]["properties"][timestamp_col_name].get("date")
            if not date_prop or not date_prop.get("start"):
                return None
            
            last_entry_date_str = date_prop["start"]
            # Convert ISO 8601 string to datetime object, then to UTC timestamp
            dt = datetime.fromisoformat(last_entry_date_str)
            return int(dt.timestamp() * 1000)

        except APIResponseError as e:
            raise NotionApiException(f"Failed to query Notion database: {e}")

    def query_all_records(self) -> List[Dict[str, Any]]:
        """
        Queries and returns all records from the Notion database, handling pagination.

        Returns:
            A list of all records (pages) from the database.
        """
        all_results = []
        has_more = True
        start_cursor = None
        
        while has_more:
            try:
                response = self.client.databases.query(
                    database_id=self.database_id,
                    start_cursor=start_cursor,
                    page_size=100  # Max page size
                )
                
                all_results.extend(response["results"])
                has_more = response["has_more"]
                start_cursor = response.get("next_cursor")
                
                time.sleep(NOTION_REQUEST_DELAY)

            except APIResponseError as e:
                raise NotionApiException(f"Failed to query Notion database: {e}")
        
        log.info(f"Queried and retrieved {len(all_results)} total records from Notion.")
        return all_results

    def create_records(self, records: List[Dict[str, Any]]):
        """
        Creates new pages in the Notion database for each record.
        Includes deduplication based on 'Transaction ID'.

        Args:
            records: A list of dictionaries, where each dict represents a trade/transaction.
        """
        if not records:
            return

        # Deduplication Step 1: Fetch recent IDs from Notion to avoid duplicates
        # We fetch the last 100 records (enough for most overlapping sync windows)
        existing_ids = set()
        try:
            response = self.client.databases.query(
                database_id=self.database_id,
                sorts=[{"property": "Timestamp", "direction": "descending"}],
                page_size=100
            )
            for page in response.get("results", []):
                try:
                    # Extract Rich Text content safely
                    id_prop = page["properties"].get("Transaction ID", {}).get("rich_text", [])
                    if id_prop:
                        existing_ids.add(id_prop[0]["plain_text"])
                except (KeyError, IndexError):
                    continue
        except APIResponseError as e:
            log.warning(f"Failed to fetch existing IDs for deduplication: {e}. Proceeding without deduplication.")
        
        # Deduplication Step 2: Filter input records
        unique_records = [r for r in records if r.get("id") and r.get("id") not in existing_ids]
        
        duplicates_count = len(records) - len(unique_records)
        if duplicates_count > 0:
            log.info(f"Skipped {duplicates_count} duplicate records found in Notion.")
        
        if not unique_records:
            log.info("No new unique records to create.")
            return

        for record in unique_records:
            properties = self._map_to_notion_properties(record)
            try:
                self.client.pages.create(
                    parent={"database_id": self.database_id},
                    properties=properties,
                )
                log.info(f"Successfully created record in Notion for symbol: {record.get('symbol')}")
                # Adhere to rate limits
                time.sleep(NOTION_REQUEST_DELAY)

            except APIResponseError as e:
                # Handle rate limit error
                if e.code == "rate_limited":
                    log.warning("Notion rate limit hit. Sleeping for 60 seconds...")
                    time.sleep(60)
                    # Retry the same record
                    self.client.pages.create(
                        parent={"database_id": self.database_id},
                        properties=properties,
                    )
                else:
                    raise NotionApiException(f"Failed to create Notion page for record {record}: {e}")

    def _query_database_by_id(
        self,
        database_id: str,
        filter: Optional[Dict] = None,
        sorts: Optional[List[Dict]] = None,
        page_size: int = 100,
    ) -> List[Dict[str, Any]]:
        """
        Generic paginated query on any Notion database.

        Args:
            database_id: The Notion database ID to query.
            filter: Optional Notion filter object.
            sorts: Optional list of sort objects.
            page_size: Number of results per page (max 100).

        Returns:
            A list of page objects from the database.
        """
        all_results = []
        has_more = True
        start_cursor = None

        while has_more:
            try:
                kwargs: Dict[str, Any] = {
                    "database_id": database_id,
                    "page_size": page_size,
                }
                if filter:
                    kwargs["filter"] = filter
                if sorts:
                    kwargs["sorts"] = sorts
                if start_cursor:
                    kwargs["start_cursor"] = start_cursor

                response = self.client.databases.query(**kwargs)
                all_results.extend(response["results"])
                has_more = response["has_more"]
                start_cursor = response.get("next_cursor")

                time.sleep(NOTION_REQUEST_DELAY)

            except APIResponseError as e:
                raise NotionApiException(
                    f"Failed to query Notion database {database_id}: {e}"
                )

        return all_results

    def query_trades_by_date_range(
        self,
        database_id: str,
        start_iso: str,
        end_iso: str,
    ) -> List[Dict[str, Any]]:
        """
        Query trades from a database within a date range (Timestamp field).

        Args:
            database_id: The Notion database ID.
            start_iso: ISO 8601 start date (inclusive).
            end_iso: ISO 8601 end date (exclusive).

        Returns:
            A list of page objects matching the date range.
        """
        date_filter = {
            "and": [
                {"property": "Timestamp", "date": {"on_or_after": start_iso}},
                {"property": "Timestamp", "date": {"before": end_iso}},
            ]
        }
        return self._query_database_by_id(
            database_id,
            filter=date_filter,
            sorts=[{"property": "Timestamp", "direction": "descending"}],
        )

    def get_monthly_record(
        self, monthly_db_id: str, month_key: str
    ) -> Optional[Dict[str, Any]]:
        """
        Get a single monthly summary record by its Month title.

        Args:
            monthly_db_id: The Monthly Summary database ID.
            month_key: The month key, e.g. "2026-04 April".

        Returns:
            The page's properties dict, or None if not found.
        """
        title_filter = {
            "property": "Month",
            "title": {"equals": month_key},
        }
        results = self._query_database_by_id(
            monthly_db_id, filter=title_filter, page_size=1
        )
        if results:
            return results[0]["properties"]
        return None

    @staticmethod
    def extract_trade_fields(page: Dict[str, Any]) -> Dict[str, Any]:
        """
        Extract common trade fields from a raw Notion page object.

        Returns a dict with keys: symbol, side, pnl, fee, timestamp,
        result, exchange, size, entry_exit_price, transaction_id.
        Missing fields default to None.
        """
        props = page.get("properties", {})

        def _get_select(name: str) -> Optional[str]:
            sel = props.get(name, {}).get("select")
            return sel.get("name") if sel else None

        def _get_number(name: str) -> Optional[float]:
            return props.get(name, {}).get("number")

        def _get_rich_text(name: str) -> Optional[str]:
            rt = props.get(name, {}).get("rich_text", [])
            return rt[0]["plain_text"] if rt else None

        def _get_date(name: str) -> Optional[str]:
            d = props.get(name, {}).get("date")
            return d.get("start") if d else None

        def _get_title(name: str) -> Optional[str]:
            t = props.get(name, {}).get("title", [])
            return t[0]["plain_text"] if t else None

        return {
            "symbol": _get_select("Symbol"),
            "side": _get_select("Side"),
            "pnl": _get_number("PnL"),
            "fee": _get_number("Fee"),
            "timestamp": _get_date("Timestamp"),
            "result": _get_select("Result"),
            "exchange": _get_select("Exchange"),
            "size": _get_number("Size"),
            "entry_exit_price": _get_number("Entry/Exit Price"),
            "transaction_id": _get_rich_text("Transaction ID"),
            "trade_title": _get_title("Trade"),
            "account_balance": _get_number("Account Balance"),
        }

    @staticmethod
    def _map_to_notion_properties(record: Dict[str, Any]) -> Dict[str, Any]:
        """
        Maps a standard record dictionary to the Notion API's property format.
        This must be customized to match your database schema precisely.

        Schema: Symbol(Select), Side(Select), Size(Num), Entry/Exit Price(Num), 
                Fee(Num), PnL(Num), Timestamp(Date), Subaccount(Text).
        """
        # Convert timestamp (ms) to ISO 8601 string
        timestamp_iso = datetime.fromtimestamp(record.get("timestamp", 0) / 1000, tz=timezone.utc).isoformat()

        properties = {
            "Symbol": {"select": {"name": record.get("symbol")}},
            "Side": {"select": {"name": record.get("side")}},
            "Size": {"number": record.get("size")},
            "Entry/Exit Price": {"number": record.get("price")},
            "Fee": {"number": record.get("fee")},
            "PnL": {"number": record.get("pnl")},
            "Timestamp": {"date": {"start": timestamp_iso}},
            "Subaccount": {
                "rich_text": [{"type": "text", "text": {"content": record.get("subaccount", "Main Account")}}]
            },
            "Transaction ID": {
                "rich_text": [{"type": "text", "text": {"content": record.get("id", "")}}]
            },
        }
        # Notion API does not accept None for number fields.
        # We filter out any properties where the number value is None.
        return {k: v for k, v in properties.items() if not (isinstance(v.get('number'), float) and v.get('number') is None)}
