import logging
import sys


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(level)
    if not logger.handlers: #prevent adding multiple handlers if the logger already has handlers
        handler = logging.StreamHandler(sys.stdout)  # Set the handler to output to stdout
        handler.setFormatter(
            logging.Formatter("%(asctime)s | %(levelname)s | %(message)s", "%Y-%m-%d %H:%M:%S")
        ) #set the formatter to include timestamp, log level, and message
        logger.addHandler(handler)
        logger.propagate = False
    return logger



