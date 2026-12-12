"""Custom exception hierarchy for the PEI E-commerce data pipeline."""


class PipelineError(Exception):
    """Base exception for all pipeline errors."""


class ConfigError(PipelineError):
    """Raised when JSON configuration is missing, malformed, or invalid."""


class IngestionError(PipelineError):
    """Raised when source dataset ingestion fails."""


class DataQualityError(PipelineError):
    """Raised when a blocking data quality check fails."""


class TransformationError(PipelineError):
    """Raised when a PySpark transformation or write operation fails."""
