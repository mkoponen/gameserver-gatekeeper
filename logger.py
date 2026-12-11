import logging
import logging.handlers
import json
from queue import Empty

def listener_process(queue):
    root = logging.getLogger()
    handler = logging.StreamHandler()

    # Or RotatingFileHandler for disk
    # handler = logging.handlers.RotatingFileHandler('game.log', maxBytes=10*1024*1024, backupCount=5)

    class JsonFormatter(logging.Formatter):
        def format(self, record: logging.LogRecord):  # type: ignore[shadowing-names]
            return json.dumps({
                "ts": self.formatTime(record),
                "level": record.levelname,
                "logger": record.name,
                "process": record.processName,
                "msg": record.getMessage(),
            })

    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)
    root.setLevel(logging.INFO)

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