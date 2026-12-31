"""HTTP 알림 리스너 (DESIGN §14.2/§14.4).

수신은 제한된 스레드 풀에서 돌며 수락 호출(on_notify)은 앱의 admission 락
안에서 직렬화된다. 큐 순서는 수락 순서이며 동시 HTTP 요청의 도착 순서와
같다고 보장하지 않는다. tinyIoT NOTIFY는 fire-and-forget
이라 파싱 불가/비-sgn 입력은 200/2000으로 닫고, 큐 넘침과 수락 장애만
500 + X-M2M-RSC 5207로 답해 CSE 쪽 로그에 남게 한다.
"""

from __future__ import annotations

import json
import logging
import socket
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

from ipe.onem2m.notification import Notification, parse_notification

log = logging.getLogger(__name__)

# on_notify 반환 계약 (수락 상태 기계)
ACK_RESULTS = frozenset({"ok", "duplicate", "invalid", "denied"})


class _PooledHTTPServer(HTTPServer):
    """Bound both running handlers and accepted sockets awaiting a handler.

    Reusing handler threads also reuses the store's thread-local SQLite
    connections. A new thread per request would retain a DB connection for
    every notification until application shutdown.
    """

    request_queue_size = 128

    def __init__(
        self,
        address: tuple[str, int],
        handler: type[BaseHTTPRequestHandler],
        *,
        workers: int,
        pending: int,
        request_timeout: float,
    ) -> None:
        self._slots = threading.BoundedSemaphore(workers + pending)
        self._requests: set[socket.socket] = set()
        self._requests_lock = threading.Lock()
        self._closed = False
        self._request_timeout = request_timeout
        super().__init__(address, handler)
        self._workers = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ipe-notify")

    def process_request(self, request, client_address):
        request.settimeout(self._request_timeout)
        if not self._slots.acquire(blocking=False):
            try:
                request.settimeout(0.1)
                request.sendall(
                    b"HTTP/1.0 503 Service Unavailable\r\nX-M2M-RSC: 5207\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        with self._requests_lock:
            self._requests.add(request)
        try:
            self._workers.submit(self._process_request, request, client_address)
        except BaseException:
            self._release_request(request)
            raise

    def _process_request(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            # A peer may disconnect or shutdown may interrupt an incomplete body.
            pass
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self._release_request(request)

    def _release_request(self, request):
        self.shutdown_request(request)
        with self._requests_lock:
            self._requests.discard(request)
        self._slots.release()

    def server_close(self):
        super().server_close()
        if self._closed:
            return
        self._closed = True
        # Unblock incomplete HTTP reads before joining handlers. The app closes
        # its state store only after all admission callbacks have returned.
        with self._requests_lock:
            for request in self._requests:
                with suppress(OSError):
                    request.shutdown(socket.SHUT_RDWR)
        workers = getattr(self, "_workers", None)
        if workers is not None:
            workers.shutdown(wait=True)


class NotificationServer:
    """oneM2M NOTIFY 엔드포인트 + /healthz 도달성 프로브.

    ``on_notify(path_key, notification)``은 ``'ok' | 'duplicate' |
    'invalid' | 'denied'``(→ 200/RSC 2000) 또는 ``'overflow'``
    (→ 500/RSC 5207)를 반환해야 한다. 전역 락 안에서 불리므로 수락과
    큐 적재만 해야 한다 — ROS2 연산이나 블로킹 I/O를 하면 CSE의 CREATE
    응답 경로가 멎는다.

    ``path_key``는 요청 경로에서 ``prefix``를 뗀 것. 예:
    POST /notify/tr79/command/tb/tb/cmd_vel →
    ``tr79/command/tb/tb/cmd_vel``.
    """

    def __init__(
        self,
        host: str,
        port: int,
        on_notify: Callable[[str, Notification], str],
        prefix: str = "/notify/",
        diag_fn: Callable[[], dict[str, Any]] | None = None,
        *,
        workers: int = 8,
        pending_requests: int = 32,
        max_body_bytes: int = 8 * 1024 * 1024,
        request_timeout_sec: float = 10.0,
    ) -> None:
        if workers < 1 or pending_requests < 0 or max_body_bytes < 1 or request_timeout_sec <= 0:
            raise ValueError("invalid notification server resource limits")
        self._on_notify = on_notify
        self._prefix = prefix
        self._diag_fn = diag_fn
        self._max_body_bytes = max_body_bytes
        self._httpd = _PooledHTTPServer(
            (host, port),
            self._make_handler(),
            workers=workers,
            pending=pending_requests,
            request_timeout=request_timeout_sec,
        )
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    @property
    def port(self) -> int:
        """실제 바인딩된 포트(port=0 바인딩 해석)."""
        return self._httpd.server_address[1]

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        on_notify = self._on_notify
        prefix = self._prefix
        diag_fn = self._diag_fn
        max_body_bytes = self._max_body_bytes

        class Handler(BaseHTTPRequestHandler):
            def _respond(self, status: int, rsc: str | None = None) -> None:
                self.send_response(status)
                if rsc is not None:
                    self.send_header("X-M2M-RSC", rsc)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self) -> None:
                path = self.path.split("?", 1)[0]
                if path == "/healthz":
                    self._respond(200)
                elif path == "/diag" and diag_fn is not None:
                    try:
                        payload = json.dumps(diag_fn(), default=str).encode()
                    except Exception:
                        log.exception("diag_fn failed")
                        self._respond(500)
                        return
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                else:
                    self._respond(404)

            def do_POST(self) -> None:
                if self.headers.get("Transfer-Encoding"):
                    self._respond(501, "4000")
                    return
                lengths = self.headers.get_all("Content-Length", [])
                if len(lengths) != 1:
                    self._respond(400 if lengths else 411, "4000")
                    return
                try:
                    length = int(lengths[0])
                    if length < 0:
                        raise ValueError("negative body length")
                except ValueError:
                    self._respond(400, "4000")
                    return
                if length > max_body_bytes:
                    self._respond(413, "4000")
                    return
                try:
                    raw = self.rfile.read(length) if length else b""
                except TimeoutError:
                    self._respond(408, "4000")
                    return
                if len(raw) != length:
                    self._respond(400, "4000")
                    return
                try:
                    body = json.loads(raw) if raw else {}
                except (ValueError, TypeError):
                    log.warning("unparseable NOTIFY body on %s dropped", self.path)
                    self._respond(200, "2000")
                    return
                notif = parse_notification(body)
                if notif is None:
                    log.warning("non-sgn POST on %s dropped", self.path)
                    self._respond(200, "2000")
                    return
                if notif.vrq:
                    # vrq는 ack 후 종료 — 라우팅·큐 적재 없음
                    self._respond(200, "2000")
                    return
                path = self.path.split("?", 1)[0]
                path_key = path[len(prefix) :] if path.startswith(prefix) else path.lstrip("/")
                try:
                    # 직렬화는 앱의 admission 락이 담당한다(catch-up 경로 포함 단일 권위)
                    result = on_notify(path_key, notif)
                except Exception:
                    log.exception("admission failed for %s", path_key)
                    self._respond(500, "5207")
                    return
                if result in ACK_RESULTS:
                    self._respond(200, "2000")
                elif result == "overflow":
                    self._respond(500, "5207")
                else:
                    log.error("unknown admission result %r for %s", result, path_key)
                    self._respond(500, "5207")

            def log_message(self, *args: Any) -> None:
                pass

        return Handler

    def start(self) -> None:
        self._thread.start()
        log.info("Notification server started on port %d", self.port)

    def stop(self) -> None:
        if self._thread.is_alive():
            self._httpd.shutdown()
            self._thread.join()
        self._httpd.server_close()
