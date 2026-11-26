import math
import os
import unittest
import weakref
from types import SimpleNamespace
from unittest.mock import patch

import psutil

from app import sensor_cpu, stress_worker
from build_exe import argumentos_pyinstaller, validar_plataforma


class ClockFake:
    def __init__(self):
        self.agora = 0.0
        self.pausas = []

    def monotonic(self):
        return self.agora

    def perf_counter(self):
        return self.agora

    def sleep(self, duracao):
        self.pausas.append(duracao)
        self.agora += duracao


class SensorCPUFixtureTests(unittest.TestCase):
    class ThreadFake:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.ativo = False
            self.join_calls = 0

        def start(self):
            self.ativo = True

        def is_alive(self):
            return self.ativo

        def join(self, timeout=None):
            self.join_calls += 1
            self.ativo = False

    def test_extrai_apenas_temperatura_cpu_e_distance_tjmax_sem_max_historico(self):
        class SensorFake:
            SensorType = 'Temperature'

            def __init__(self, nome, valor):
                self.Name = nome
                self.Value = valor

            @property
            def Max(self):
                raise AssertionError('Max é histórico e não deve ser lido')

        sensores = [
            SensorFake('CPU Package', 72.0),
            SensorFake('CPU Core #1', 69.0),
            SensorFake('Distance to TjMax', 14.0),
            SensorFake('GPU Hot Spot', 100.0),
        ]

        self.assertEqual(sensor_cpu.extrair_temperaturas(sensores), (72.0, 14.0))

    def test_falta_ou_nan_de_qualquer_leitura_invalida_extracao(self):
        class SensorFake:
            SensorType = 'Temperature'

            def __init__(self, nome, valor):
                self.Name = nome
                self.Value = valor

        self.assertIsNone(sensor_cpu.extrair_temperaturas([
            SensorFake('CPU Package', float('nan')),
            SensorFake('Distance to TjMax', 20),
        ]))
        self.assertIsNone(sensor_cpu.extrair_temperaturas([
            SensorFake('CPU Package', 70),
        ]))
        self.assertIsNone(sensor_cpu.extrair_temperaturas([
            SensorFake('Distance to TjMax', 20),
        ]))

    def test_leitor_diagnostica_cpu_enumerada_sem_leituras_validas(self):
        class SensorFake:
            SensorType = 'Temperature'
            Value = None

            def __init__(self, nome):
                self.Name = nome

        class HardwareFake:
            HardwareType = 'CPU'
            Sensors = [
                SensorFake('CPU Package'),
                SensorFake('Distance to TjMax'),
            ]
            SubHardware = []

            def Update(self):
                return None

        leitor = sensor_cpu._LeitorLibreHardwareMonitor.__new__(
            sensor_cpu._LeitorLibreHardwareMonitor,
        )
        leitor.computer = SimpleNamespace(Hardware=[HardwareFake()])

        self.assertIsNone(leitor.ler())
        self.assertIn('enumerou a CPU', leitor.diagnostico)
        self.assertIn('Distance to TjMax', leitor.diagnostico)
        self.assertIn('causa não foi confirmada', leitor.diagnostico)

    def test_sensor_cpu_propaga_diagnostico_do_leitor(self):
        class LeitorFake:
            diagnostico = 'CPU detectada; leituras nulas.'

            def ler(self):
                sensor._parar.set()
                return None

            def fechar(self):
                return None

        sensor = sensor_cpu.SensorCPU(
            leitor_factory=LeitorFake,
        )
        sensor._ler()

        self.assertEqual(sensor.erro, LeitorFake.diagnostico)

    def test_sensor_descarta_leitura_stale_ou_nao_finita(self):
        relogio = ClockFake()
        sensor = sensor_cpu.SensorCPU(relogio=relogio.monotonic)
        sensor._publicar(70, 15)
        self.assertEqual(sensor.ultima().temperatura_c, 70)

        relogio.agora = sensor_cpu.IDADE_MAXIMA_LEITURA + 0.01
        self.assertIsNone(sensor.ultima())

        sensor._publicar(float('nan'), 15)
        self.assertIsNone(sensor.ultima())

    def test_watchdog_encerra_worker_em_cutoff_ou_leitura_stale(self):
        class ProcessoFake:
            def __init__(self, falhar_terminate=False, falhas_kill=0):
                self.vivo = True
                self.falhar_terminate = falhar_terminate
                self.falhas_kill = falhas_kill
                self.terminates = 0
                self.kills = 0

            def poll(self):
                return None if self.vivo else -9

            def terminate(self):
                self.terminates += 1
                if self.falhar_terminate:
                    raise OSError('terminate negado')
                self.vivo = False

            def kill(self):
                self.kills += 1
                if self.kills > self.falhas_kill:
                    self.vivo = False
                else:
                    raise OSError('kill ainda não disponível')

        for motivo, distancia, adiantamento, esperado in (
            ('cutoff', 10, 0, 'limite_termico_cpu'),
            ('stale', 15, sensor_cpu.IDADE_MAXIMA_LEITURA + 1, 'sensor_cpu_indisponivel'),
        ):
            with self.subTest(motivo=motivo):
                relogio = ClockFake()
                sensor = sensor_cpu.SensorCPU(
                    relogio=relogio.monotonic,
                    thread_factory=self.ThreadFake,
                )
                sensor._publicar(70, distancia)
                relogio.agora += adiantamento
                processo = ProcessoFake(
                    falhar_terminate=motivo == 'stale',
                    falhas_kill=1 if motivo == 'stale' else 0,
                )

                sensor.vigiar_worker(processo)
                sensor._watchdog_uma_vez()
                if motivo == 'stale':
                    self.assertTrue(processo.vivo)
                    sensor._watchdog_uma_vez()

                self.assertFalse(processo.vivo)
                self.assertEqual(sensor.motivo_parada_worker, esperado)
                self.assertGreaterEqual(processo.terminates, 1)
                if motivo == 'stale':
                    self.assertEqual(processo.kills, 2)

    def test_iniciar_cancela_parada_pendente_de_worker_ainda_vivo(self):
        class ProcessoFake:
            def poll(self):
                return None

            def terminate(self):
                return None

            def kill(self):
                return None

        threads = []

        def thread_factory(**kwargs):
            thread = self.ThreadFake(**kwargs)
            threads.append(thread)
            return thread

        sensor = sensor_cpu.SensorCPU(thread_factory=thread_factory)
        sensor.iniciar()
        sensor.vigiar_worker(ProcessoFake())
        sensor.parar()

        self.assertTrue(sensor._parada_solicitada)
        sensor.iniciar()

        self.assertFalse(sensor._parada_solicitada)
        self.assertFalse(sensor._parar.is_set())
        self.assertFalse(sensor._parar_watchdog.is_set())

    def test_build_recusa_plataforma_nao_x64(self):
        with self.assertRaises(RuntimeError):
            validar_plataforma('win32', 2 ** 31)
        with self.assertRaises(RuntimeError):
            validar_plataforma('linux', 2 ** 63)

        validar_plataforma('win32', 2 ** 63)

    def test_parar_sensor_mantem_watchdog_ate_worker_morrer(self):
        class ProcessoFake:
            def __init__(self):
                self.vivo = True

            def poll(self):
                return None if self.vivo else 0

            def terminate(self):
                return None

            def kill(self):
                return None

        threads = []

        def thread_factory(**kwargs):
            thread = self.ThreadFake(**kwargs)
            threads.append(thread)
            return thread

        sensor = sensor_cpu.SensorCPU(thread_factory=thread_factory)
        sensor.iniciar()
        processo = ProcessoFake()
        sensor.vigiar_worker(processo)

        sensor.parar()

        self.assertFalse(sensor._parar.is_set())
        self.assertFalse(sensor._parar_watchdog.is_set())
        self.assertTrue(all(thread.join_calls == 0 for thread in threads))

        processo.vivo = False
        sensor._watchdog_uma_vez()

        self.assertTrue(sensor._parar.is_set())
        self.assertTrue(sensor._parar_watchdog.is_set())
        sensor.parar()
        self.assertTrue(all(thread.join_calls == 1 for thread in threads))


class StressWorkerTests(unittest.TestCase):
    def test_alvo_ram_dinamico_preserva_reserva_e_respeita_tetos(self):
        total = 16 * 1024**3
        alvo, reserva, alcancavel = stress_worker.calcular_limite_ram(
            total, 8 * 1024**3,
        )
        self.assertEqual(alvo, stress_worker.RAM_MAXIMA)
        self.assertFalse(alcancavel)
        self.assertEqual(reserva, max(
            stress_worker.RAM_RESERVA_MINIMA,
            int(total * stress_worker.RAM_FRACAO_RESERVA),
        ))
        self.assertEqual(
            stress_worker.calcular_limite_ram(4 * 1024**3, 700 * 1024**2)[0],
            0,
        )

    def test_ram_cap_baseline_70_alvo_85_chega_ao_target_com_margem(self):
        total = 16 * 1024**3
        disponivel = 5 * 1024**3
        cap, reserva, alcancavel = stress_worker.calcular_limite_ram(
            total, disponivel, atual_percent=70, limite_percent=85,
        )
        necessario = math.ceil(total * 0.15)
        margem = max(
            stress_worker.RAM_BLOCO,
            math.ceil(total * stress_worker.RAM_FRACAO_MARGEM),
        )

        self.assertTrue(alcancavel)
        self.assertGreaterEqual(cap, necessario + margem)
        self.assertLessEqual(
            cap, disponivel - reserva - stress_worker.RAM_CUSHION,
        )
        self.assertLessEqual(
            cap,
            min(
                stress_worker.RAM_MAXIMA,
                math.ceil(total * stress_worker.RAM_FRACAO_MAXIMA),
            ),
        )

    def test_ram_target_inalcancavel_respeita_reserva_e_retorna_indicador(self):
        total = 16 * 1024**3
        disponivel = 2 * 1024**3
        cap, reserva, alcancavel = stress_worker.calcular_limite_ram(
            total, disponivel, atual_percent=70, limite_percent=85,
        )

        self.assertFalse(alcancavel)
        self.assertLessEqual(
            cap, disponivel - reserva - stress_worker.RAM_CUSHION,
        )

    def test_carga_cpu_sobe_gradualmente_e_segura_no_target(self):
        carga = 0.0
        valores = []
        for _ in range(5):
            carga = stress_worker.proxima_carga_cpu(carga, 40, 85)
            valores.append(carga)
        for atual, esperado in zip(valores, [0.02, 0.04, 0.06, 0.08, 0.1]):
            self.assertAlmostEqual(atual, esperado)
        self.assertTrue(all(
            atual - anterior <= stress_worker.CPU_RAMPA + 1e-9
            for anterior, atual in zip([0.0, *valores], valores)
        ))
        self.assertEqual(stress_worker.proxima_carga_cpu(carga, 85, 85), carga)
        self.assertEqual(stress_worker.proxima_carga_cpu(carga, 87, 85), carga)

    def test_worker_nao_tem_deadline_de_duracao(self):
        self.assertFalse(hasattr(stress_worker, 'DURACAO_MAXIMA'))

    def test_worker_para_se_pai_encerrou_sem_criar_carga(self):
        class ProcessoFake:
            def nice(self, _prioridade):
                return None

        with patch.object(
            psutil, 'BELOW_NORMAL_PRIORITY_CLASS', 10, create=True,
        ), patch('app.stress_worker.psutil.Process', return_value=ProcessoFake()), \
                patch('app.stress_worker._validar_pai', return_value=False), \
                patch('app.stress_worker.psutil.virtual_memory') as memoria:
            codigo = stress_worker.executar([
                '10', '100.0', str(64 * 1024**2),
                str(1024**3), '85', '85',
            ])

        self.assertEqual(codigo, stress_worker.SAIDA_PAI_ENCERRADO)
        memoria.assert_not_called()

    def test_worker_requer_prioridade_baixa_sem_elevar_privilegios(self):
        class ProcessoFake:
            pid = 123

            def nice(self, _prioridade):
                raise psutil.AccessDenied(pid=self.pid)

        with patch.object(
            psutil, 'BELOW_NORMAL_PRIORITY_CLASS', 10, create=True,
        ), patch('app.stress_worker.psutil.Process', return_value=ProcessoFake()), \
                patch('app.stress_worker._validar_pai') as pai:
            codigo = stress_worker.executar([
                '10', '100.0', str(64 * 1024**2),
                str(1024**3), '85', '85',
            ])

        self.assertEqual(codigo, stress_worker.SAIDA_FALHA_PRIORIDADE)
        pai.assert_not_called()

    def test_supervisor_usa_threads_cpu_e_allocator_falsos_sem_loop_real(self):
        clock = ClockFake()
        threads = []
        alocacoes = []
        tamanhos_alocados = []
        memoria_mantida_durante_worker = []
        leituras_cpu = iter((0, 98))
        leituras_ram = iter((50, 85, 85, 85, 85, 85, 85, 85, 85, 85, 85))

        class ThreadFake:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.iniciou = False
                self.juntou = False
                threads.append(self)

            def start(self):
                self.iniciou = True

            def join(self, timeout=None):
                self.juntou = True

        class BlocoFake:
            def __init__(self, tamanho):
                self.dados = bytearray(tamanho)

            def __setitem__(self, indice, valor):
                self.dados[indice] = valor

        def alocar(tamanho):
            bloco = BlocoFake(tamanho)
            alocacoes.append(weakref.ref(bloco))
            tamanhos_alocados.append(tamanho)
            return bloco

        def cpu_percent(interval=None):
            self.assertIsNone(interval)
            return next(leituras_cpu, 98)

        def virtual_memory():
            percent = next(leituras_ram, 60)
            memoria_mantida_durante_worker.append(
                any(bloco() is not None for bloco in alocacoes)
            )
            return SimpleNamespace(percent=percent, available=8 * 1024**3)

        class ProcessoFake:
            def nice(self, _prioridade):
                return None

        with patch.object(
            psutil, 'BELOW_NORMAL_PRIORITY_CLASS', 10, create=True,
        ), patch('app.stress_worker.psutil.Process', return_value=ProcessoFake()), \
                patch('app.stress_worker.psutil.cpu_count', return_value=2), \
                patch('app.stress_worker.psutil.cpu_percent', side_effect=cpu_percent), \
                patch('app.stress_worker.psutil.virtual_memory', side_effect=virtual_memory), \
                patch('app.stress_worker._validar_pai', return_value=True), \
                patch('app.stress_worker.threading.Thread', ThreadFake), \
                patch('app.stress_worker.time.monotonic', side_effect=clock.monotonic), \
                patch('app.stress_worker.time.sleep', side_effect=clock.sleep):
            codigo = stress_worker.executar([
                '10', '100.0', str(64 * 1024**2),
                str(1024**3), '85', '85',
            ], allocator=alocar)

        self.assertEqual(codigo, stress_worker.SAIDA_LIMITE_CPU)
        self.assertEqual(len(threads), 2)
        self.assertTrue(all(thread.iniciou and thread.juntou for thread in threads))
        self.assertGreater(len(alocacoes), 0)
        self.assertTrue(all(
            tamanho % stress_worker.RAM_PAGINA == 0
            for tamanho in tamanhos_alocados
        ))
        self.assertTrue(any(memoria_mantida_durante_worker))
        self.assertTrue(all(bloco() is None for bloco in alocacoes))
        self.assertTrue(clock.pausas)

    def test_worker_solte_bloco_se_pos_alocacao_consumir_cushion(self):
        clock = ClockFake()
        referencias = []
        tamanhos = []
        threads = []
        reserva = 1024**3

        class ThreadFake:
            def __init__(self, **kwargs):
                self.iniciou = False
                threads.append(self)

            def start(self):
                self.iniciou = True

            def join(self, timeout=None):
                return None

        class BlocoFake:
            def __init__(self, tamanho):
                self.bloco = bytearray(tamanho)

            def __setitem__(self, indice, valor):
                self.bloco[indice] = valor

        def alocar(tamanho):
            bloco = BlocoFake(tamanho)
            referencias.append(weakref.ref(bloco))
            tamanhos.append(tamanho)
            return bloco

        leituras_ram = iter((
            SimpleNamespace(percent=50, available=8 * 1024**3),
            SimpleNamespace(
                percent=50,
                available=reserva + stress_worker.RAM_CUSHION,
            ),
        ))

        class ProcessoFake:
            def nice(self, _prioridade):
                return None

        with patch.object(
            psutil, 'BELOW_NORMAL_PRIORITY_CLASS', 10, create=True,
        ), patch('app.stress_worker.psutil.Process', return_value=ProcessoFake()), \
                patch('app.stress_worker.psutil.cpu_count', return_value=1), \
                patch('app.stress_worker.psutil.cpu_percent', return_value=0), \
                patch(
                    'app.stress_worker.psutil.virtual_memory',
                    side_effect=lambda: next(leituras_ram),
                ), patch('app.stress_worker._validar_pai', return_value=True), \
                patch('app.stress_worker.threading.Thread', ThreadFake), \
                patch('app.stress_worker.time.monotonic', side_effect=clock.monotonic), \
                patch('app.stress_worker.time.sleep', side_effect=clock.sleep):
            codigo = stress_worker.executar([
                '10', '100.0', str(64 * 1024**2), str(reserva), '85', '85',
            ], allocator=alocar)

        self.assertEqual(codigo, stress_worker.SAIDA_RESERVA_RAM)
        self.assertEqual(len(tamanhos), 1)
        self.assertEqual(tamanhos[0] % stress_worker.RAM_PAGINA, 0)
        self.assertTrue(all(referencia() is None for referencia in referencias))
        self.assertTrue(threads[0].iniciou)

    def test_worker_nao_aloca_ram_quando_alvo_e_inalcancavel(self):
        clock = ClockFake()
        alocacoes = []
        leituras_cpu = iter((0, 98))

        class ThreadFake:
            def __init__(self, **_kwargs):
                pass

            def start(self):
                return None

            def join(self, timeout=None):
                return None

        class ProcessoFake:
            def nice(self, _prioridade):
                return None

        with patch.object(
            psutil, 'BELOW_NORMAL_PRIORITY_CLASS', 10, create=True,
        ), patch('app.stress_worker.psutil.Process', return_value=ProcessoFake()), \
                patch('app.stress_worker.psutil.cpu_count', return_value=2), \
                patch(
                    'app.stress_worker.psutil.cpu_percent',
                    side_effect=lambda interval=None: next(leituras_cpu, 98),
                ), patch(
                    'app.stress_worker.psutil.virtual_memory',
                    return_value=SimpleNamespace(percent=50, available=8 * 1024**3),
                ), patch('app.stress_worker._validar_pai', return_value=True), \
                patch('app.stress_worker.threading.Thread', ThreadFake), \
                patch('app.stress_worker.time.monotonic', side_effect=clock.monotonic), \
                patch('app.stress_worker.time.sleep', side_effect=clock.sleep):
            codigo = stress_worker.executar(
                [
                    '10', '100.0', str(64 * 1024**2),
                    str(1024**3), '85', '85', '0',
                ],
                allocator=lambda tamanho: alocacoes.append(tamanho),
            )

        self.assertEqual(codigo, stress_worker.SAIDA_LIMITE_CPU)
        self.assertEqual(alocacoes, [])

    def test_worker_rejeita_limites_invalidos_sem_acessar_hardware(self):
        with patch('app.stress_worker.psutil.Process') as processo:
            codigo = stress_worker.executar([
                '10', '100.0', str(stress_worker.RAM_MAXIMA + 1),
                str(stress_worker.RAM_RESERVA_MINIMA), '85', '85',
            ])

        self.assertEqual(codigo, stress_worker.SAIDA_ARGUMENTOS_INVALIDOS)
        processo.assert_not_called()

    def test_bundle_exe_inclui_lhm_dlls_pythonnet_e_imports_dinamicos(self):
        raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        argumentos = argumentos_pyinstaller(raiz)
        pares = [argumentos[indice:indice + 2] for indice in range(len(argumentos) - 1)]
        add_data = next(valor for opcao, valor in pares if opcao == '--add-data')
        fonte, destino = add_data.split(os.pathsep, 1)

        self.assertTrue(os.path.isfile(os.path.join(fonte, 'LibreHardwareMonitorLib.dll')))
        self.assertEqual(destino, 'vendor/lhm')
        self.assertIn('pythonnet', argumentos)
        self.assertIn('clr', argumentos)
        self.assertIn('clr_loader.netfx', argumentos)
        self.assertIn('clr_loader', argumentos)
        self.assertIn('--collect-all', argumentos)
        self.assertTrue(all(
            os.path.isfile(os.path.join(fonte, nome))
            for nome in ('HidSharp.dll', 'System.Management.dll')
        ))

    def test_bundle_usa_icone_no_exe_e_inclui_arquivo_em_runtime(self):
        raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        argumentos = argumentos_pyinstaller(raiz)
        icone = os.path.join(raiz, 'favicon', 'cyber_sentinel_rustico.ico')
        add_data = [
            argumentos[indice + 1]
            for indice, opcao in enumerate(argumentos[:-1])
            if opcao == '--add-data'
        ]

        self.assertEqual(argumentos[argumentos.index('--icon') + 1], icone)
        self.assertIn(icone + os.pathsep + 'favicon', add_data)


if __name__ == '__main__':
    unittest.main()
