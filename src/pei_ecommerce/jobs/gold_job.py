"""Gold layer job entry point (`pei-gold`) for profit aggregation."""

from __future__ import annotations

from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.utils import get_spark_session
from pei_ecommerce.jobs.base_job import CommonParmsParser
from pei_ecommerce.transforms.gold import run_gold_aggregation

logger = get_logger(__name__)


class GoldJob(CommonParmsParser):
    def __init__(self):
        super().__init__()
        self.__spark = get_spark_session()

    def run_gold(self):
        self.__spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schemas}")
        tx_cfg = self.config.get("transformations", {})
        decimals = tx_cfg.get("profit_decimal_places", 2)
        gold_agg_profit = tx_cfg.get("gold_agg_profit", None)
        min_rows = self.config.get("data_quality", {}).get("min_row_count", 1)

        return run_gold_aggregation(
            spark=self.__spark,
            source_table=self.silver_source_table,
            target_table=self.target__table,
            write_mode=self.write_mode,
            profit_decimals=decimals,
            gold_agg_profit=gold_agg_profit,
            min_rows=min_rows,
        )


def main() -> None:
    GoldJob().run_gold()


if __name__ == "__main__":
    main()
