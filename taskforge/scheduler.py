import logging
import signal
import threading
import time

from .core import Store

log = logging.getLogger('taskforge.scheduler')


def main():
    logging.basicConfig(level=logging.INFO)
    store = Store()
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    while not stop.is_set():
        try:
            scheduled = store.schedule_due()
            recovered = store.recover_expired()
            dispatched = store.dispatch_outbox()
            if scheduled or recovered or dispatched:
                log.info('scheduled=%s recovered=%s dispatched=%s', scheduled, recovered, dispatched)
        except Exception:
            log.exception('Scheduler tick failed')
        stop.wait(1)


if __name__ == '__main__':
    main()
