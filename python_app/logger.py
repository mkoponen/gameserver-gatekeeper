import logging
import logging.handlers
import json
import sys
from queue import Empty

_CYAN = "\033[96m"
_YELLOW = "\033[93m"
_RED = "\033[91m"
_RESET = "\033[0m"
_FORMATS = {
            logging.DEBUG: "%s",
            logging.INFO: f"{_CYAN}%s{_RESET}",
            logging.WARNING: f"{_YELLOW}%s{_RESET}",
            logging.ERROR: f"{_RED}%s{_RESET}",
            logging.CRITICAL: f"{_RED}%s{_RESET}",
        }

def listener_process(queue):
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stdout)

    # Or RotatingFileHandler for disk
    # handler = logging.handlers.RotatingFileHandler('game.log', maxBytes=10*1024*1024, backupCount=5)

    class JsonFormatter(logging.Formatter):

        def format(self, record: logging.LogRecord):  # type: ignore[shadowing-names]
            correct_f = _FORMATS[record.levelno]
            final_str = correct_f % json.dumps({
                "ts": self.formatTime(record),
                "level": record.levelname,
                "logger": record.name,
                "process": record.processName,
                "msg": record.getMessage(),
            })
            return  final_str

    formatter = JsonFormatter()

    stdout_handler = logging.StreamHandler(sys.stdout)
    stdout_handler.setLevel(logging.DEBUG)
    stdout_handler.addFilter(lambda record_par: record_par.levelno < logging.WARNING)
    stdout_handler.setFormatter(formatter)

    # 2. Käsittelijä varoituksille ja virheille (WARNING, ERROR, CRITICAL) -> stderr
    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.setLevel(logging.WARNING)
    stderr_handler.setFormatter(formatter)

    root.addHandler(stdout_handler)
    root.addHandler(stderr_handler)

    try:
        while True:
            try:
                record = queue.get(timeout=0.5)
            except Empty:
                continue
            if record is None:
                break
            root.handle(record)
    except KeyboardInterrupt:
        pass
    finally:
        handler.flush()
        handler.close()


if __name__ == "__main__":
    print("This is a helper module")