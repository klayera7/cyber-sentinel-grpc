import unittest
from datetime import datetime, timezone

from app.state_heartbeat import StateHeartbeat


class RelogiosFakes:
    def __init__(self):
        self.monotonic = 100.0
        self.wall = 1_800_000_000.0

    def timestamp(self):
        return datetime.fromtimestamp(self.wall, timezone.utc).isoformat()


class StateHeartbeatTests(unittest.TestCase):
    def test_frescor_exige_poll_recente_e_updated_at_recente(self):
        relogios = RelogiosFakes()

        class StoreFake:
            def __init__(self):
                self.chamadas = []

            def estado_atual_com_atualizacao(self, host_id, timeout):
                self.chamadas.append((host_id, timeout))
                return 'NORMAL', relogios.timestamp()

        store = StoreFake()
        cache = StateHeartbeat(
            store, 'host-test', monotonic=lambda: relogios.monotonic,
            wall_clock=lambda: relogios.wall,
        )
        cache._consultar_uma_vez()

        self.assertEqual(cache.estado_atual(), ('NORMAL', True))
        self.assertEqual(store.chamadas, [('host-test', 0.15)])

        relogios.monotonic += 6.01
        self.assertEqual(cache.estado_atual(), (None, False))

        relogios.monotonic = 101.0
        cache._consultar_uma_vez()
        relogios.wall += 6.01
        self.assertEqual(cache.estado_atual(), (None, False))

    def test_critico_stale_e_erro_nao_sao_expostos_como_estado_atual(self):
        relogios = RelogiosFakes()

        class StoreFake:
            falhar = False

            def estado_atual_com_atualizacao(self, _host, timeout):
                if self.falhar:
                    raise TimeoutError('database is locked')
                antigo = datetime.fromtimestamp(
                    relogios.wall - 7, timezone.utc,
                ).isoformat()
                return 'CRÍTICO', antigo

        store = StoreFake()
        cache = StateHeartbeat(
            store, 'host-test', monotonic=lambda: relogios.monotonic,
            wall_clock=lambda: relogios.wall,
        )
        cache._consultar_uma_vez()
        self.assertEqual(cache.estado_atual(), (None, False))

        store.falhar = True
        cache._consultar_uma_vez()
        self.assertEqual(cache.estado_atual(), (None, False))
        self.assertIsInstance(cache._erro, TimeoutError)

    def test_start_stop_usa_thread_e_evento_injetados(self):
        class EventFake:
            def __init__(self):
                self.parado = False

            def clear(self):
                self.parado = False

            def set(self):
                self.parado = True

            def is_set(self):
                return self.parado

            def wait(self, _intervalo):
                return self.parado

        class ThreadFake:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.ativo = False
                self.join_timeout = None

            def start(self):
                self.ativo = True

            def is_alive(self):
                return self.ativo

            def join(self, timeout=None):
                self.join_timeout = timeout
                self.ativo = False

        eventos = []
        threads = []

        def event_factory():
            evento = EventFake()
            eventos.append(evento)
            return evento

        def thread_factory(**kwargs):
            thread = ThreadFake(**kwargs)
            threads.append(thread)
            return thread

        cache = StateHeartbeat(
            object(), 'host-test', event_factory=event_factory,
            thread_factory=thread_factory,
        )
        cache.iniciar()
        cache.parar()

        self.assertTrue(eventos[0].parado)
        self.assertEqual(threads[0].kwargs['name'], 'state-store-heartbeat')
        self.assertTrue(threads[0].kwargs['daemon'])
        self.assertEqual(threads[0].join_timeout, 0.25)
        self.assertIsNone(cache._thread)


if __name__ == '__main__':
    unittest.main()
