import threading
import time
from datetime import datetime, timezone


class StateHeartbeat:
    def __init__(
        self, store, host_id, interval=1.0, ttl=6.0, monotonic=None,
        wall_clock=None, event_factory=None, thread_factory=None,
    ):
        self.store = store
        self.host_id = host_id
        self.interval = interval
        self.ttl = ttl
        self._monotonic = monotonic or time.monotonic
        self._wall_clock = wall_clock or time.time
        self._event_factory = event_factory or threading.Event
        self._thread_factory = thread_factory or threading.Thread
        self._parar = self._event_factory()
        self._lock = threading.Lock()
        self._estado = None
        self._atualizado_em = None
        self._consultado_em = None
        self._erro = None
        self._thread = None

    def iniciar(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._parar.clear()
        self._thread = self._thread_factory(
            target=self._loop, name='state-store-heartbeat', daemon=True,
        )
        self._thread.start()

    def _loop(self):
        while not self._parar.is_set():
            self._consultar_uma_vez()
            self._parar.wait(self.interval)

    def _consultar_uma_vez(self):
        erro = None
        try:
            estado, atualizado_em = self.store.estado_atual_com_atualizacao(
                self.host_id, timeout=0.15,
            )
            if not atualizado_em:
                epoch = None
            else:
                instante = datetime.fromisoformat(
                    atualizado_em.replace('Z', '+00:00')
                )
                if instante.tzinfo is None:
                    instante = instante.replace(tzinfo=timezone.utc)
                epoch = instante.timestamp()
        except Exception as exc:
            estado = None
            epoch = None
            erro = exc
        with self._lock:
            self._estado = estado if epoch is not None else None
            self._atualizado_em = epoch
            self._consultado_em = self._monotonic()
            self._erro = erro

    def estado_atual(self):
        with self._lock:
            estado = self._estado
            atualizado_em = self._atualizado_em
            consultado_em = self._consultado_em
        if estado is None or atualizado_em is None or consultado_em is None:
            return None, False
        idade_consulta = self._monotonic() - consultado_em
        idade_estado = self._wall_clock() - atualizado_em
        if (
            0 <= idade_consulta <= self.ttl
            and 0 <= idade_estado <= self.ttl
        ):
            return estado, True
        return None, False

    def parar(self, timeout=0.25):
        self._parar.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        if thread is None or not thread.is_alive():
            self._thread = None
