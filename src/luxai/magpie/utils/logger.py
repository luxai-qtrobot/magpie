from datetime import datetime
import json
import sys

class Logger:
    # Possible levels: "DEBUG", "INFO", "WARN", "ERROR"
    level_order = {"DEBUG": 10, "INFO": 20, "WARN": 30, "ERROR": 40}

    log_level = "INFO"   # Default
    output_stream = None

    @classmethod
    def set_level(cls, level: str):
        if level.upper() in cls.level_order:
            cls.log_level = level.upper()

    @classmethod
    def set_output_stream(cls, stream=None):
        """Send log records to *stream*; ``None`` restores stdout."""
        cls.output_stream = stream

    @classmethod
    def _print(cls, message: str):
        print(message, file=cls.output_stream or sys.stdout)

    @classmethod
    def _get_formated_time(cls):
        try:
            return datetime.now().strftime('%Y.%m.%d %H:%M:%S.%f')
        except Exception:
            return ""

    @classmethod
    def _should_log(cls, level: str):
        return cls.level_order[level] >= cls.level_order[cls.log_level]

    @classmethod
    def debug(cls, message: str):
        if not cls._should_log("DEBUG"): return
        cls._print(f"\033[90m[DEBUG] [{cls._get_formated_time()}]:\033[0m {message}")

    @classmethod
    def info(cls, message: str):
        if not cls._should_log("INFO"): return
        cls._print(f"\033[32m[INFO] [{cls._get_formated_time()}]:\033[0m {message}")

    @classmethod
    def warning(cls, message: str):
        if not cls._should_log("WARN"): return
        cls._print(f"\033[33m[WARN] [{cls._get_formated_time()}]:\033[0m {message}")

    @classmethod
    def error(cls, message: str):
        if not cls._should_log("ERROR"): return
        cls._print(f"\033[31m[ERROR] [{cls._get_formated_time()}]:\033[0m {message}")

    @classmethod
    def pretty_print(cls, message: object):
        if not cls._should_log("INFO"): return
        cls._print(
            f"\033[32m[INFO] [{cls._get_formated_time()}]:\033[0m\n"
            f"{json.dumps(message, indent=2)}"
        )
