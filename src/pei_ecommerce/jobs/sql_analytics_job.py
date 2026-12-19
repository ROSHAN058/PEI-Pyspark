"""Gold SQL Profit Analytics job entry point (`pei-sql-analytics`)."""

from __future__ import annotations

from pei_ecommerce.transforms.sql_reports import run_sql_analytics
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.utils import get_spark_session
from pei_ecommerce.jobs.base_job import CommonParmsParser

logger = get_logger(__name__)


class SqlAnalyticsJob(CommonParmsParser):
    def __init__(self):
        super().__init__()
        self.__spark = get_spark_session()

    def run_analytics(self):
        self.__spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schemas}")
        min_rows = self.config.get("data_quality", {}).get("min_row_count", 1)
        queries = self.config.get("sql_queries", {})
        decimals = self.config.get("transformations", {}).get("profit_decimal_places", 2)

        return run_sql_analytics(
            spark=self.__spark,
            catalog=self.catalog,
            gold_schema=self.schemas,
            agg_table=self.gold_agg_profit_source_table,
            queries=queries,
            profit_decimals=decimals,
            write_mode=self.write_mode,
            persist_tables=True,
            min_rows=min_rows,
        )


def main() -> None:
    SqlAnalyticsJob().run_analytics()


if __name__ == "__main__":
    main()
