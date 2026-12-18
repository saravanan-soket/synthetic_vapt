"""Worker loop: claim -> process -> finish, with a heartbeat that keeps the lease alive."""
from __future__ import annotations

import logging
import os
import signal
import socket
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

from .config import Settings
from .pipeline import Retryable, process
from .queue import Job, Queue
from .sandbox import WorkerSandbox, gc_grade_containers
from .tracing import Tracer

log = logging.getLogger("vapt.worker")
STOP = threading.Event()


def _install_signals() -> None:
    def handler(signum, _frame):
        log.warning("signal %s: finishing current jobs, then stopping", signum)
        STOP.set()

    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, handler)


def run_one(queue: Queue, settings: Settings, tracer: Tracer, worker_id: str, max_jobs: int | None) -> int:
    sandbox = WorkerSandbox(worker_id, settings)
    sandbox.prepare()
    done = 0
    idle_since: float | None = None
    while not STOP.is_set() and (max_jobs is None or done < max_jobs):
        job = queue.claim(worker_id, settings.lease_seconds)
        if job is None:
            idle_since = idle_since or time.time()
            if os.environ.get("VAPT_EXIT_WHEN_EMPTY", "1") == "1" and time.time() - idle_since > 30:
                break
            STOP.wait(10)
            continue
        idle_since = None
        _handle(job, queue, settings, tracer, sandbox, worker_id)
        done += 1
    return done


def _handle(job: Job, queue: Queue, settings: Settings, tracer: Tracer, sandbox: WorkerSandbox, worker_id: str) -> None:
    hb_stop = threading.Event()

    def heartbeat() -> None:
        while not hb_stop.wait(max(5, settings.lease_seconds // 3)):
            try:
                queue.heartbeat(job.id, worker_id, settings.lease_seconds)
            except Exception as e:  # noqa: BLE001
                log.warning("heartbeat failed for job %s: %s", job.id, e)

    hb = threading.Thread(target=heartbeat, daemon=True)
    hb.start()
    t0 = time.time()
    try:
        out = process(job, sandbox, tracer, settings, note=lambda **kw: queue.note(job.id, **kw))
        queue.finish(job.id, worker_id, out.status, result=out.result)
        stages = " ".join(
            f"{k}={v.get('final_status') or v.get('status') or ('ok' if v.get('ok') else 'fail')}"
            for k, v in out.result.get("stages", {}).items()
        )
        log.info("[%s] %-40s %s %s (%.0fs)", out.status, job.repo_key, stages, out.result.get("skip_reason", ""), time.time() - t0)
    except Retryable as e:
        st = queue.retry_or_fail(job, worker_id, str(e), settings.max_attempts)
        log.warning("[retry->%s] %s attempt %d: %s", st, job.repo_key, job.attempts, str(e)[:300])
    except Exception as e:  # noqa: BLE001
        st = queue.retry_or_fail(job, worker_id, f"{type(e).__name__}: {e}\n{traceback.format_exc()[-2000:]}", settings.max_attempts)
        log.error("[error->%s] %s: %s", st, job.repo_key, e)
    finally:
        hb_stop.set()


def run(settings: Settings, concurrency: int, max_jobs: int | None = None) -> None:
    _install_signals()
    queue = Queue(settings.queue_url)
    tracer = Tracer(settings)
    log.info(
        "workers=%d stages=%s langfuse=%s queue=%s data=%s",
        concurrency, ",".join(settings.stages), "on" if tracer.enabled else "OFF", _redact(settings.queue_url), settings.data_dir,
    )
    host = os.environ.get("VAPT_WORKER_PREFIX") or socket.gethostname()

    # Reaper + podman GC on a timer, so dead workers' jobs and containers come back.
    def janitor() -> None:
        while not STOP.wait(60):
            try:
                n = queue.reap(settings.max_attempts)
                if n:
                    log.info("reaped %d expired leases", n)
                gc_grade_containers(max(settings.patch_timeout, settings.audit_timeout) + 1800)
            except Exception as e:  # noqa: BLE001
                log.warning("janitor: %s", e)

    queue.reap(settings.max_attempts)
    threading.Thread(target=janitor, daemon=True).start()
    try:
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futs = [
                pool.submit(run_one, queue, settings, tracer, f"{host}-w{i:02d}", max_jobs)
                for i in range(concurrency)
            ]
            total = sum(f.result() for f in futs)
        log.info("workers exiting; %d job(s) processed; queue: %s", total, queue.counts())
    finally:
        STOP.set()
        tracer.shutdown()
        queue.close()


def _redact(url: str) -> str:
    if "@" in url and "://" in url:
        scheme, rest = url.split("://", 1)
        return f"{scheme}://***@{rest.split('@', 1)[1]}"
    return url
