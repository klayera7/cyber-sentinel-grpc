import unittest
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import patch

from app import processos


class ProcessoFake:
    def __init__(self, pid, nome, criado, exe, ppid=1):
        self.pid = pid
        self._nome = nome
        self._criado = criado
        self._exe = exe
        self._ppid = ppid

    def oneshot(self):
        return nullcontext()

    def name(self):
        return self._nome

    def create_time(self):
        return self._criado

    def exe(self):
        return self._exe

    def ppid(self):
        return self._ppid


class MedirUsoProcessoTests(unittest.TestCase):
    def test_normaliza_cpu_por_core_e_ram_pelo_total(self):
        processo = SimpleNamespace(
            cpu_percent=lambda interval: 200.0,
            memory_info=lambda: SimpleNamespace(rss=512),
        )
        with patch(
            'app.processos.psutil.Process', return_value=processo,
        ), patch(
            'app.processos.psutil.cpu_count', return_value=8,
        ), patch(
            'app.processos.psutil.virtual_memory',
            return_value=SimpleNamespace(total=1024),
        ):
            uso = processos.medir_uso_processo(123)

        self.assertEqual(uso, {
            'cpu_percent': 25.0, 'ram_percent': 50.0, 'rss_bytes': 512,
        })

    def test_processo_inacessivel_devolve_zeros(self):
        with patch(
            'app.processos.psutil.Process', side_effect=processos.psutil.NoSuchProcess(1),
        ):
            uso = processos.medir_uso_processo(1)

        self.assertEqual(uso, {
            'cpu_percent': 0.0, 'ram_percent': 0.0, 'rss_bytes': 0,
        })


class VigiaNovosProcessosTests(unittest.TestCase):
    def test_novo_processo_em_critico_emite_um_aviso_por_executavel(self):
        existente = ProcessoFake(10, 'app.exe', 1.0, r'C:\apps\app.exe')
        primeiro = ProcessoFake(20, 'worker.exe', 2.0, r'C:\apps\worker.exe')
        segundo = ProcessoFake(21, 'worker.exe', 3.0, r'C:\apps\worker.exe')
        alertas = []
        snapshots = [
            [existente],
            [existente, primeiro],
            [existente, primeiro, segundo],
        ]
        vigia = processos.VigiaNovosProcessos(
            alertas.append, lambda: True, relogio=lambda: 10.0,
        )
        uso = {'cpu_percent': 12.5, 'ram_percent': 3.0, 'rss_bytes': 1024}

        with patch(
            'app.processos._pids_do_aplicativo', return_value={99},
        ), patch(
            'app.processos.psutil.process_iter', side_effect=snapshots,
        ), patch(
            'app.processos.medir_uso_processo', return_value=uso,
        ):
            vigia._observar_uma_vez()
            vigia._observar_uma_vez()
            vigia._observar_uma_vez()

        self.assertEqual([item['pid'] for item in alertas], [20])
        self.assertEqual(alertas[0]['create_time'], 2.0)
        self.assertEqual(alertas[0]['cpu_percent'], 12.5)
        self.assertEqual(alertas[0]['ram_percent'], 3.0)

    def test_novo_processo_so_gera_aviso_se_estado_critico(self):
        existente = ProcessoFake(10, 'app.exe', 1.0, r'C:\apps\app.exe')
        novo = ProcessoFake(20, 'worker.exe', 2.0, r'C:\apps\worker.exe')
        alertas = []
        vigia = processos.VigiaNovosProcessos(alertas.append, lambda: False)

        with patch(
            'app.processos._pids_do_aplicativo', return_value={99},
        ), patch(
            'app.processos.psutil.process_iter',
            side_effect=[[existente], [existente, novo]],
        ):
            vigia._observar_uma_vez()
            vigia._observar_uma_vez()

        self.assertEqual(alertas, [])

    def test_filtra_arvore_do_app_e_processos_protegidos(self):
        existente = ProcessoFake(10, 'app.exe', 1.0, r'C:\apps\app.exe')
        arvore_app = ProcessoFake(100, 'worker.exe', 2.0, r'C:\apps\worker.exe')
        protegido = ProcessoFake(200, 'svchost.exe', 3.0, r'C:\Windows\svchost.exe')
        alertas = []
        vigia = processos.VigiaNovosProcessos(alertas.append, lambda: True)

        with patch(
            'app.processos._pids_do_aplicativo', return_value={99, 100},
        ), patch(
            'app.processos.psutil.process_iter',
            side_effect=[
                [existente],
                [existente, arvore_app, protegido],
            ],
        ):
            vigia._observar_uma_vez()
            vigia._observar_uma_vez()

        self.assertEqual(alertas, [])

    def test_start_stop_usa_thread_daemon_sem_executar_poll_na_ui(self):
        class EventFake:
            def __init__(self):
                self.sinalizado = False

            def clear(self):
                self.sinalizado = False

            def set(self):
                self.sinalizado = True

            def is_set(self):
                return self.sinalizado

            def wait(self, _intervalo):
                return self.sinalizado

        class ThreadFake:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.vivo = False

            def start(self):
                self.vivo = True

            def is_alive(self):
                return self.vivo

            def join(self, timeout=None):
                self.vivo = False

        threads = []

        def criar_thread(**kwargs):
            thread = ThreadFake(**kwargs)
            threads.append(thread)
            return thread

        vigia = processos.VigiaNovosProcessos(
            lambda _processo: None,
            lambda: False,
            event_factory=EventFake,
            thread_factory=criar_thread,
        )
        vigia.iniciar()
        vigia.parar()

        self.assertEqual(threads[0].kwargs['name'], 'vigia-novos-processos')
        self.assertTrue(threads[0].kwargs['daemon'])
        self.assertIsNone(vigia._thread)


if __name__ == '__main__':
    unittest.main()
