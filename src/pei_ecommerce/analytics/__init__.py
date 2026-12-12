"""SQL analytics layer producing the four required business aggregates via Spark SQL."""

from pei_ecommerce.analytics.sql_reports import (
    get_sql_queries,
    run_sql_analytics,
)

__all__ = ["get_sql_queries", "run_sql_analytics"]
