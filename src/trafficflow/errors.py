"""Exceptions raised by the library (instead of sys.exit, which would kill a host process such as an API server)."""


class TrafficFlowError(Exception):
    """Base class: the message is meant to be shown to the user as-is."""


class DataNotFoundError(TrafficFlowError):
    """The raw dataset is missing."""


class MissingArtifactError(TrafficFlowError):
    """An output of a previous pipeline step (Parquet, model, JSON) is missing."""


class EnvironmentSetupError(TrafficFlowError):
    """The runtime environment cannot run Spark (e.g. winutils missing on Windows)."""
