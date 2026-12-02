import json
import os
import queue
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, patch

import psutil
import collector.client as collector_client
import consumer.main as consumer_main
from consumer.main import _processar_mensagem
from consumer.state_machine import MaquinaEstados
from consumer.state_store import StateStore
from app import stress_worker
from app import config_limites, rabbitmq_service
from app.historico import HistoricoSessao
from app.main import App
from app.processos import (
    nome_protegido,
    preparar_grupo_processo,
    terminar_grupo_processo,
    terminar_processo,
)
from messaging.eventos import criar_evento
from messaging import debug_log, session_report
from messaging.config import caminho_dados_sessao
from server.outbox import OutboxSQLite
from server.rabbit_publisher import PublicadorRabbitMQ
from server.main import ServidorMonitorizacao
from server.diagnostico import (
    AgendadorDiagnosticos,
    CacheDiagnostico,
    diagnostico_rapido,
    estado_interessante,
)
import system_monitor_pb2 as pb


def _evento(event_id, cpu=20, ram=30, gpu=20, vram=10, temperatura=50):
    return {
        'schema_version': 1,
        'event_type': 'system.analysis.completed',
        'event_id': event_id,
        'host_id': 'host-test',
        'occurred_at': '2026-11-02T12:00:00Z',
        'sample_timestamp': '12:00:00',
        'metrics': {
            'cpu_percent': cpu,
            'ram_percent': ram,
            'gpu_percent': gpu,
            'gpu_mem_percent': vram,
            'gpu_temp_celsius': temperatura,
        },
        'diagnosis': 'diagnóstico de teste',
        'diagnosis_source': 'regra',
    }


def _amostra(
    cpu, ram, inicio_monotonic=None, gpu=None, gpu_mem=None, temp=None,
):
    return SimpleNamespace(
        cpu=cpu,
        ram=ram,
        gpu=gpu,
        gpu_mem=gpu_mem,
        temp=temp,
        inicio_monotonic=(
            time.monotonic() if inicio_monotonic is None else inicio_monotonic
        ),
    )


def _heartbeat_teste(estado='NORMAL', fresco=True, erro=None):
    def ler_estado():
        if erro is not None:
            raise erro
        return (estado if fresco else None), fresco

    return SimpleNamespace(
        estado_atual=ler_estado,
    )


def _sensor_cpu_teste(temperatura=70, distancia=30):
    leitura = SimpleNamespace(
        temperatura_c=temperatura,
        distancia_tjmax_c=distancia,
    )
    return SimpleNamespace(
        ultima=lambda: leitura,
        vigiar_worker=Mock(),
        motivo_parada_worker=None,
    )


class FakeTelemetry:
    cpu_percent = 40.0
    ram_percent = 60.0
    timestamp = '12:00:00'
    gpu_percent = 25.0
    gpu_mem_percent = 30.0
    temp_celsius = 62.0

    def HasField(self, field):
        return field != 'gpu_mem_percent'


class StateStoreTests(unittest.TestCase):
    def test_consulta_heartbeat_usa_timeout_curto_e_falha_no_lock(self):
        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(os.path.join(pasta, 'states.sqlite3'))
            comandos = []

            class ConexaoFake:
                row_factory = None

                def execute(self, comando, *_args):
                    comandos.append(comando)
                    return SimpleNamespace(fetchone=lambda: None)

                def close(self):
                    return None

            with patch(
                'consumer.state_store.sqlite3.connect',
                return_value=ConexaoFake(),
            ) as conectar:
                store._conectar().close()

            conectar.assert_called_once_with(store.caminho, timeout=10)
            self.assertIn('PRAGMA busy_timeout=10000', comandos)
            comandos.clear()

            with patch(
                'consumer.state_store.sqlite3.connect',
                return_value=ConexaoFake(),
            ) as conectar:
                self.assertEqual(
                    store.estado_atual_com_atualizacao('host-test'),
                    (None, None),
                )

            conectar.assert_called_once_with(store.caminho, timeout=0.15)
            self.assertIn('PRAGMA busy_timeout=150', comandos)

            with patch(
                'consumer.state_store.sqlite3.connect',
                side_effect=sqlite3.OperationalError('database is locked'),
            ) as conectar:
                with self.assertRaises(sqlite3.OperationalError):
                    store.estado_atual_com_atualizacao('host-test')

            conectar.assert_called_once_with(store.caminho, timeout=0.15)

    def test_estado_expoe_heartbeat_atualizado_por_evento(self):
        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(os.path.join(pasta, 'states.sqlite3'))
            with patch(
                'consumer.state_store._agora_utc',
                side_effect=('2026-11-22T12:00:00.000Z', '2026-11-22T12:00:02.000Z'),
            ):
                store.processar(_evento('heartbeat-1'))
                store.processar(_evento('heartbeat-2'))

            self.assertEqual(
                store.estado_atual_com_atualizacao('host-test'),
                ('NORMAL', '2026-11-22T12:00:02.000Z'),
            )
            self.assertEqual(
                store.estado_atual_com_atualizacao('ausente'), (None, None),
            )

    def test_escalada_recuperacao_e_idempotencia(self):
        with tempfile.TemporaryDirectory() as pasta:
            caminho = os.path.join(pasta, 'states.sqlite3')
            store = StateStore(caminho)

            self.assertEqual(
                store.processar(_evento('normal'))['estado'], MaquinaEstados.NORMAL
            )

            resultados = [
                store.processar(_evento(f'critico-{i}', cpu=90))
                for i in range(2)
            ]
            self.assertEqual(resultados[-1]['transicao'], ('NORMAL', 'CRÍTICO'))

            recuperacao = [
                store.processar(_evento(f'recuperacao-{i}')) for i in range(5)
            ]
            self.assertEqual(
                recuperacao[-1]['transicao'], ('CRÍTICO', 'NORMAL')
            )
            resultados = [
                store.processar(_evento(f'temperatura-{i}', temperatura=92))
                for i in range(2)
            ]
            self.assertEqual(resultados[-1]['transicao'], ('NORMAL', 'CRÍTICO'))

            self.assertTrue(store.processar(_evento('temperatura-1'))['duplicado'])
            pendentes = store.alertas_pendentes()
            self.assertEqual(len(pendentes), 3)
            store.marcar_alerta_enviado(pendentes[0]['event_id'])
            self.assertEqual(len(store.alertas_pendentes()), 2)

            store_reaberto = StateStore(caminho)
            self.assertEqual(store_reaberto.estado_atual('host-test'), 'CRÍTICO')
            self.assertEqual(len(store_reaberto.listar_transicoes()), 3)

    def test_limites_globais_configuraveis(self):
        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(
                os.path.join(pasta, 'states.sqlite3'),
                cpu_limit=55, ram_limit=95,
            )
            self.assertIsNone(
                store.processar(_evento('limite-1', cpu=60, ram=20))['transicao']
            )
            resultado = store.processar(_evento('limite-2', cpu=60, ram=20))
            self.assertEqual(resultado['transicao'], ('NORMAL', 'CRÍTICO'))

            store_ram = StateStore(
                os.path.join(pasta, 'states-ram.sqlite3'),
                cpu_limit=95, ram_limit=40,
            )
            store_ram.processar(_evento('ram-1', cpu=10, ram=45))
            resultado = store_ram.processar(_evento('ram-2', cpu=10, ram=45))
            self.assertEqual(resultado['transicao'], ('NORMAL', 'CRÍTICO'))

    def test_alerta_global_anexa_processo_sem_limite_individual(self):
        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(
                os.path.join(pasta, 'states.sqlite3'),
                cpu_limit=60, ram_limit=70,
            )
            for indice in range(2):
                evento = _evento(f'process-hint-{indice}', cpu=65, ram=40)
                evento['processes'] = [{
                    'pid': 4321,
                    'name': 'game.exe',
                    'create_time': 1234.5,
                    'cpu_percent': 8,
                    'ram_percent': 10,
                    'rss_bytes': 400000000,
                }]
                store.processar(evento)

            alerta = store.alertas_pendentes()[0]

        self.assertEqual(alerta['process']['pid'], 4321)
        self.assertEqual(alerta['process']['cpu_percent'], 8)

    def test_sugestao_de_ram_ignora_processo_com_cpu_maior(self):
        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(
                os.path.join(pasta, 'states.sqlite3'),
                cpu_limit=95, ram_limit=40,
            )
            for indice in range(2):
                evento = _evento(f'ram-hint-{indice}', cpu=10, ram=45)
                evento['processes'] = [
                    {
                        'pid': 100,
                        'name': 'cpu-alta.exe',
                        'create_time': 1.0,
                        'cpu_percent': 80,
                        'ram_percent': 5,
                        'rss_bytes': 400000000,
                    },
                    {
                        'pid': 200,
                        'name': 'ram-alta.exe',
                        'create_time': 2.0,
                        'cpu_percent': 5,
                        'ram_percent': 30,
                        'rss_bytes': 900000000,
                    },
                ]
                store.processar(evento)

            alerta = store.alertas_pendentes()[0]

        self.assertEqual(alerta['process']['pid'], 200)

    def test_alerta_gpu_nao_anexa_sugestao_de_processo(self):
        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(os.path.join(pasta, 'states.sqlite3'))
            for indice in range(2):
                evento = _evento(f'gpu-only-{indice}', temperatura=95)
                evento['processes'] = [{
                    'pid': 4321,
                    'name': 'game.exe',
                    'create_time': 1234.5,
                    'cpu_percent': 8,
                    'ram_percent': 10,
                    'rss_bytes': 400000000,
                }]
                store.processar(evento)

            alerta = store.alertas_pendentes()[0]

        self.assertIsNone(alerta['process'])

    def test_classifica_limites_e_sensor_ausente(self):
        self.assertEqual(
            MaquinaEstados.classificar({
                'cpu_percent': 70,
                'ram_percent': 20,
                'gpu_percent': None,
                'gpu_mem_percent': None,
                'gpu_temp_celsius': None,
            }),
            MaquinaEstados.NORMAL,
        )
        self.assertEqual(
            MaquinaEstados.classificar({
                'cpu_percent': 20,
                'ram_percent': 20,
                'gpu_percent': None,
                'gpu_mem_percent': None,
                'gpu_temp_celsius': 80,
            }),
            MaquinaEstados.ATENCAO,
        )
        self.assertEqual(
            MaquinaEstados.classificar({
                'cpu_percent': 20,
                'ram_percent': 20,
                'gpu_percent': None,
                'gpu_mem_percent': None,
                'gpu_temp_celsius': 90,
            }),
            MaquinaEstados.CRITICO,
        )
        self.assertEqual(
            MaquinaEstados.classificar({
                'cpu_percent': 85,
                'ram_percent': 20,
                'gpu_percent': None,
                'gpu_mem_percent': None,
                'gpu_temp_celsius': None,
            }),
            MaquinaEstados.CRITICO,
        )
        self.assertEqual(
            MaquinaEstados.classificar({
                'cpu_percent': 84.9,
                'ram_percent': 84.9,
                'gpu_percent': None,
                'gpu_mem_percent': None,
                'gpu_temp_celsius': None,
            }),
            MaquinaEstados.NORMAL,
        )

    def test_classifica_com_limites_customizados(self):
        self.assertEqual(
            MaquinaEstados.classificar(
                {'cpu_percent': 55, 'ram_percent': 30},
                cpu_limit=55, ram_limit=90,
            ),
            MaquinaEstados.CRITICO,
        )
        self.assertEqual(
            MaquinaEstados.classificar(
                {'cpu_percent': 40, 'ram_percent': 30},
                cpu_limit=55, ram_limit=90,
            ),
            MaquinaEstados.NORMAL,
        )

    def test_diagnostico_rapido_usa_85_porcento_para_cpu_ram_criticas(self):
        dados = pb.TelemetryData(cpu_percent=85, ram_percent=85, timestamp='x')
        texto = diagnostico_rapido(dados)
        self.assertIn('CPU em nível crítico', texto)
        self.assertIn('RAM quase esgotada', texto)

    def test_temperatura_gpu_critica_nao_classifica_throttling(self):
        texto = diagnostico_rapido(
            pb.TelemetryData(
                cpu_percent=20, ram_percent=30, temp_celsius=95, timestamp='x',
            )
        )

        self.assertIn('Temperatura da GPU crítica', texto)
        self.assertNotIn('throttling', texto.casefold())


class StateStoreTimeoutTests(unittest.TestCase):
    def test_drenagem_usa_timeout_curto_sem_alterar_gravacao(self):
        class Cursor:
            def execute(self, *_args, **_kwargs):
                return self

            def fetchone(self):
                return None

            def fetchall(self):
                return []

        class Conexao:
            def execute(self, *_args, **_kwargs):
                return Cursor()

            def close(self):
                return None

        store = StateStore.__new__(StateStore)
        with patch.object(
            store, '_conectar', return_value=Conexao(),
        ) as conectar:
            self.assertFalse(store.evento_processado('evento', timeout=0.2))
            self.assertEqual(store.alertas_pendentes(timeout=0.2), [])

        self.assertEqual(
            [chamada.kwargs['timeout'] for chamada in conectar.call_args_list],
            [0.2, 0.2],
        )


class DiagnosisSchedulerTests(unittest.TestCase):
    def test_baseline_periodic_and_metric_state_changes_agendam_ia(self):
        agora = [0.0]
        agendador = AgendadorDiagnosticos(relogio=lambda: agora[0])
        dados = pb.TelemetryData(
            cpu_percent=40, ram_percent=40, temp_celsius=73,
            timestamp='12:00:00',
        )

        self.assertTrue(agendador.avaliar(dados)[0])
        agora[0] = 2.0
        self.assertFalse(agendador.avaliar(dados)[0])
        agora[0] = 20.0
        self.assertTrue(agendador.avaliar(dados)[0])

        agora[0] = 21.0
        elevado = pb.TelemetryData(
            cpu_percent=40, ram_percent=40, temp_celsius=75,
            timestamp='12:00:21',
        )
        self.assertTrue(agendador.avaliar(elevado)[0])

        agora[0] = 22.0
        alto = pb.TelemetryData(
            cpu_percent=80, ram_percent=40, temp_celsius=75,
            timestamp='12:00:22',
        )
        self.assertTrue(agendador.avaliar(alto)[0])

        agora[0] = 23.0
        critico = pb.TelemetryData(
            cpu_percent=85, ram_percent=40, temp_celsius=75,
            timestamp='12:00:23',
        )
        self.assertTrue(agendador.avaliar(critico)[0])
        agora[0] = 31.9
        self.assertFalse(agendador.avaliar(critico)[0])
        agora[0] = 33.0
        self.assertTrue(agendador.avaliar(critico)[0])


class EventTests(unittest.TestCase):
    def test_evento_inclui_origem_e_metricas_opcionais(self):
        evento = criar_evento(FakeTelemetry(), 'Sistema estável', 'regra')
        self.assertEqual(evento['event_type'], 'system.analysis.completed')
        self.assertEqual(evento['diagnosis_source'], 'regra')
        self.assertEqual(evento['metrics']['gpu_temp_celsius'], 62.0)
        self.assertIsNone(evento['metrics']['gpu_mem_percent'])
        self.assertTrue(evento['event_id'])

    def test_evento_carrega_id_da_sessao_ativa(self):
        with patch.dict(os.environ, {'SENTINEL_SESSION_ID': 'sessao-atual'}):
            evento = criar_evento(FakeTelemetry(), 'Sistema estável', 'regra')

        self.assertEqual(evento['session_id'], 'sessao-atual')

    def test_configuracao_invalida_nao_impede_iniciar_com_padroes(self):
        for conteudo in ('[]', 'null', '"texto"'):
            with tempfile.TemporaryDirectory() as pasta, patch.dict(
                os.environ,
                {'SENTINEL_SETTINGS': os.path.join(pasta, 'settings.json')},
            ):
                with open(
                    os.environ['SENTINEL_SETTINGS'], 'w', encoding='utf-8',
                ) as arquivo:
                    arquivo.write(conteudo)
                self.assertEqual(
                    config_limites.carregar(), config_limites.PADRAO,
                )

    def test_processos_do_sistema_e_ollama_sao_protegidos(self):
        for nome in (
            'MemCompression', 'MsMpEng.exe', 'llama-server.exe', 'ollama.exe',
            'ollama app.exe', 'epmd.exe', 'cyber-sentinel.exe',
        ):
            self.assertTrue(nome_protegido(nome), nome)

    def test_diagnostico_rapido_respeita_limite_configurado(self):
        with patch.dict(
            os.environ,
            {'SENTINEL_CPU_LIMIT': '60', 'SENTINEL_RAM_LIMIT': '60'},
        ):
            texto = diagnostico_rapido(
                pb.TelemetryData(
                    cpu_percent=62, ram_percent=10, timestamp='x',
                )
            )
            interessante = estado_interessante(
                pb.TelemetryData(
                    cpu_percent=62, ram_percent=10, timestamp='x',
                )
            )

        self.assertIn('CPU em nível crítico', texto)
        self.assertTrue(interessante)

    def test_limites_do_painel_sao_persistidos(self):
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {'SENTINEL_SETTINGS': os.path.join(pasta, 'settings.json')},
        ):
            config_limites.salvar({
                'cpu_global': 64,
                'ram_global': 72,
            })
            limites = config_limites.carregar()

        self.assertEqual(
            limites,
            {
                'cpu_global': 64.0,
                'ram_global': 72.0,
            },
        )

    def test_caminhos_de_dados_sao_unicos_por_sessao(self):
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {'SENTINEL_STATE_DB': os.path.join(pasta, 'state_machine.sqlite3')},
        ):
            primeiro = caminho_dados_sessao(
                'SENTINEL_STATE_DB', 'state_machine.sqlite3', 'sessao-1',
            )
            segundo = caminho_dados_sessao(
                'SENTINEL_STATE_DB', 'state_machine.sqlite3', 'sessao-2',
            )

        self.assertNotEqual(primeiro, segundo)
        self.assertIn(os.path.join('sessions', 'sessao-1'), primeiro)
        self.assertIn(os.path.join('sessions', 'sessao-2'), segundo)

    def test_debug_log_inclui_horarios_e_redige_credenciais(self):
        with tempfile.TemporaryDirectory() as pasta:
            caminho = os.path.join(pasta, 'debug.txt')
            with patch.dict(os.environ, {'SENTINEL_DEBUG_LOG': caminho}):
                debug_log.registrar(
                    'teste', 'credenciais',
                    endpoint='amqp://usuario:segredo@broker.local:5672/%2F',
                    password='segredo',
                )

            with open(caminho, encoding='utf-8') as arquivo:
                linha = arquivo.read()

        self.assertRegex(
            linha,
            r'^\d{4}-\d{2}-\d{2}T.*[+-]\d{2}:\d{2} \| UTC '
            r'\d{4}-\d{2}-\d{2}T.*Z \| INFO \| teste \| credenciais \| ',
        )
        self.assertNotIn('usuario:segredo@', linha)
        self.assertNotIn('"password":"segredo"', linha)
        self.assertIn('[REDACTED]', linha)

    def test_coletor_standalone_nao_registra_caminho_do_executavel(self):
        processos = [{
            'pid': 42,
            'name': 'game.exe',
            'create_time': 1.0,
            'exe_path': r'C:\Games\game.exe',
            'cpu_percent': 10.0,
            'ram_percent': 5.0,
            'rss_bytes': 100,
        }]
        with patch('collector.client.psutil.cpu_percent', return_value=20), \
                patch(
                    'collector.client.psutil.virtual_memory',
                    return_value=SimpleNamespace(percent=30),
                ), patch('collector.client.coletar_processos', return_value=processos), \
                patch('collector.client.debug_log.registrar') as registrar:
            dados = next(collector_client.generate_telemetry())

        self.assertNotIn('exe_path', registrar.call_args.kwargs['top_processes'][0])
        self.assertEqual(dados.top_processes[0].pid, 42)

    def test_relatorio_markdown_registra_sessao_e_sumario(self):
        session_id = 'sessao-teste-1'
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {
                'SENTINEL_DEBUG_LOG': os.path.join(pasta, 'debug.txt'),
                'SENTINEL_SESSION_ID': session_id,
            },
        ):
            session_report.iniciar_sessao(session_id)
            debug_log.registrar(
                'coletor', 'amostra', cpu_percent=60, ram_percent=70,
                gpu_percent=20, gpu_mem_percent=15, gpu_temp_celsius=55,
            )
            debug_log.registrar(
                'app', 'popup_exibido', alert_id='alerta-teste',
            )
            session_report.finalizar_sessao(session_id, 'parada_pelo_usuario')

            caminho = os.path.join(pasta, 'sessoes', f'{session_id}.md')
            with open(caminho, encoding='utf-8') as arquivo:
                relatorio = arquivo.read()

        self.assertIn(f'# Relatório da sessão `{session_id}`', relatorio)
        self.assertIn('Amostra: CPU 60.0%', relatorio)
        self.assertIn('app.popup_exibido', relatorio)
        self.assertIn('Amostras coletadas:** 1', relatorio)
        self.assertIn('| CPU | 60.0% | 60.0% | 60.0% |', relatorio)
        self.assertIn('parada_pelo_usuario', relatorio)

    def test_proxima_sessao_marca_a_anterior_sem_fechamento(self):
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {'SENTINEL_DEBUG_LOG': os.path.join(pasta, 'debug.txt')},
        ):
            session_report.iniciar_sessao('sessao-interrompida')
            session_report.iniciar_sessao('sessao-seguinte')
            session_report.finalizar_sessao('sessao-seguinte', 'teste')

            caminho = os.path.join(
                pasta, 'sessoes', 'sessao-interrompida.md',
            )
            with open(caminho, encoding='utf-8') as arquivo:
                relatorio = arquivo.read()

        self.assertIn('interrompida sem registro de encerramento normal', relatorio)

    def test_amostra_publicada_para_estado_sem_analise_lenta(self):
        eventos = []
        servidor = ServidorMonitorizacao(
            publicador=SimpleNamespace(publicar=eventos.append),
        )
        dados = pb.TelemetryData(
            cpu_percent=20, ram_percent=30, timestamp='12:00:00',
        )
        dados.top_processes.add(
            pid=4321, name='game.exe', create_time=1000.0,
            cpu_percent=10, ram_percent=5, rss_bytes=400000000,
        )
        servidor.publicar_amostra_estado(dados)

        self.assertEqual(len(eventos), 1)
        self.assertTrue(eventos[0]['state_relevant'])
        self.assertEqual(eventos[0]['diagnosis_source'], 'regra')
        self.assertEqual(eventos[0]['processes'][0]['pid'], 4321)
        self.assertEqual(servidor.ultimo_evento_estado, eventos[0]['event_id'])

        with patch.dict(
            os.environ,
            {'SENTINEL_CPU_LIMIT': '15', 'SENTINEL_RAM_LIMIT': '85'},
        ):
            servidor.publicar_amostra_estado(
                pb.TelemetryData(
                    cpu_percent=20, ram_percent=30, timestamp='12:00:01',
                )
            )
        self.assertIn('limite 15%', eventos[1]['diagnosis'])

    def test_evento_direto_chega_ao_state_store_com_processo(self):
        eventos = []
        servidor = ServidorMonitorizacao(
            publicador=SimpleNamespace(publicar=eventos.append),
        )
        for _ in range(2):
            dados = pb.TelemetryData(
                cpu_percent=90, ram_percent=20, timestamp='12:00:00',
            )
            dados.top_processes.add(
                pid=4321, name='game.exe', create_time=1000.0,
                cpu_percent=40, ram_percent=10, rss_bytes=400000000,
            )
            servidor.publicar_amostra_estado(dados)

        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(
                os.path.join(pasta, 'states.sqlite3'),
                cpu_limit=85, ram_limit=85,
            )
            for evento in eventos:
                store.processar(evento)
            alerta = store.alertas_pendentes()[0]

        self.assertEqual(alerta['process']['pid'], 4321)

    def test_analise_nao_dirige_estado_quando_ha_amostras_diretas(self):
        eventos = []
        inicio_ia = threading.Event()

        class PublicadorFake:
            def publicar(self, evento):
                eventos.append(evento)

            def fechar(self, timeout=3.0):
                return None

        class ClienteFake:
            def generate(self, **_kwargs):
                inicio_ia.set()
                return {'response': 'Diagnóstico de teste.'}

        servidor = ServidorMonitorizacao(
            publicador=PublicadorFake(),
        )
        with patch.dict(os.environ, {'OLLAMA_MODEL': 'teste'}):
            with patch('server.main.ollama.Client', return_value=ClienteFake()):
                dados = pb.TelemetryData(
                    cpu_percent=40, ram_percent=60, timestamp='12:00:00',
                )
                list(servidor.StreamTelemetry([dados], None))
                self.assertTrue(inicio_ia.wait(timeout=1.0))
            self.assertTrue(eventos[0]['state_relevant'])

            eventos.clear()
            servidor.ativar_amostras_diretas()
            with patch('server.main.ollama.Client', return_value=ClienteFake()):
                list(servidor.StreamTelemetry([dados], None))

        self.assertFalse(eventos[0]['state_relevant'])
        servidor.fechar()

    def test_prompt_llm_nao_infere_throttling_pela_temperatura_gpu(self):
        prompts = []
        inicio_ia = threading.Event()
        liberar_ia = threading.Event()

        class ClienteFake:
            def generate(self, model, prompt):
                prompts.append(prompt)
                inicio_ia.set()
                liberar_ia.wait(timeout=2.0)
                return {'response': 'Temperatura da GPU elevada.'}

        eventos = []

        class PublicadorFake:
            def publicar(self, evento):
                eventos.append(evento)

            def fechar(self, timeout=3.0):
                return None

        dados = pb.TelemetryData(
            cpu_percent=30, ram_percent=40, temp_celsius=80, timestamp='12:00:00',
        )
        servidor = ServidorMonitorizacao(
            publicador=PublicadorFake(),
        )
        filas = []
        drenar = servidor._drenar_resultados_ia

        def capturar_fila(fila):
            filas.append(fila)
            yield from drenar(fila)

        servidor._drenar_resultados_ia = capturar_fila

        def amostras():
            yield dados
            self.assertTrue(inicio_ia.wait(timeout=1.0))
            liberar_ia.set()
            limite = time.monotonic() + 1.0
            while not filas or not filas[0].qsize():
                if time.monotonic() >= limite:
                    self.fail('A inferência em background não terminou.')
                time.sleep(0.01)
            yield dados

        with patch.dict(os.environ, {'OLLAMA_MODEL': 'teste'}), \
                patch('server.main.ollama.Client', return_value=ClienteFake()), \
                patch('server.main.debug_log.registrar'):
            respostas = list(servidor.StreamTelemetry(amostras(), None))

        self.assertEqual(len(prompts), 1)
        self.assertIn('temperatura disponível é da gpu', prompts[0].casefold())
        self.assertIn('não confirma throttling da cpu', prompts[0].casefold())
        self.assertEqual(
            [resposta.source for resposta in respostas],
            ['regra', 'IA', 'cache'],
        )
        self.assertFalse(eventos[1]['state_relevant'])
        servidor.fechar()

    def test_worker_ia_serializa_e_coalesce_amostras_pendentes(self):
        primeiro_inicio = threading.Event()
        liberar_primeiro = threading.Event()
        segundo_inicio = threading.Event()
        lock = threading.Lock()
        chamadas = []
        ativos = [0]
        max_ativos = [0]

        class ClienteFake:
            def generate(self, model, prompt):
                with lock:
                    chamadas.append(prompt)
                    numero = len(chamadas)
                    ativos[0] += 1
                    max_ativos[0] = max(max_ativos[0], ativos[0])
                try:
                    if numero == 1:
                        primeiro_inicio.set()
                        liberar_primeiro.wait(timeout=2.0)
                    else:
                        segundo_inicio.set()
                    return {'response': f'Análise {numero}.'}
                finally:
                    with lock:
                        ativos[0] -= 1

        class PublicadorFake:
            def publicar(self, _evento):
                return None

            def fechar(self, timeout=3.0):
                return None

        servidor = ServidorMonitorizacao(publicador=PublicadorFake())
        servidor.cache_diagnosticos.cooldown = 0
        resultados = queue.Queue()
        amostras = [
            pb.TelemetryData(cpu_percent=10, ram_percent=20),
            pb.TelemetryData(cpu_percent=20, ram_percent=30),
            pb.TelemetryData(cpu_percent=30, ram_percent=40),
        ]

        with patch('server.main.ollama.Client', return_value=ClienteFake()):
            servidor._enfileirar_ia(amostras[0], 'faixa-1', 'teste', resultados)
            self.assertTrue(primeiro_inicio.wait(timeout=1.0))
            servidor._enfileirar_ia(amostras[1], 'faixa-2', 'teste', resultados)
            servidor._enfileirar_ia(amostras[2], 'faixa-3', 'teste', resultados)
            liberar_primeiro.set()
            recebidos = [resultados.get(timeout=2.0) for _ in range(2)]

        self.assertTrue(segundo_inicio.is_set())
        self.assertEqual(len(chamadas), 2)
        self.assertIn('10.0% de CPU', chamadas[0])
        self.assertIn('30.0% de CPU', chamadas[1])
        self.assertEqual(max_ativos[0], 1)
        self.assertEqual([texto for _, texto in recebidos], ['Análise 1.', 'Análise 2.'])
        servidor.fechar()

    def test_feed_identifica_origem_e_mantem_refreshes_ia_iguais(self):
        class FeedFake:
            def __init__(self):
                self.insercoes = []

            def config(self, **_kwargs):
                return None

            def insert(self, _indice, texto, _tags=None):
                self.insercoes.append(texto)

            def see(self, _indice):
                return None

        respostas = [
            ('12:00:00', 'Sistema estável.', 'IA'),
            ('12:00:20', 'Sistema estável.', 'IA'),
            ('12:00:22', 'CPU com carga elevada.', 'regra'),
            ('12:00:24', 'CPU com carga elevada.', 'regra'),
            ('12:00:30', 'Sistema estável.', 'cache'),
        ]
        app = App.__new__(App)
        app.coletor = SimpleNamespace(consumir_diagnosticos=lambda: respostas)
        app._ultimo_diag = None
        app.feed = FeedFake()
        app.root = SimpleNamespace(after=lambda *_args: None)
        app._registrar_historico = lambda *_args, **_kwargs: None

        with patch('app.main.markdown.inserir'):
            app._atualizar_diagnosticos()

        timestamps = [
            texto for texto in app.feed.insercoes if ' · ' in texto
        ]
        self.assertEqual(
            timestamps,
            [
                '12:00:00 · IA\n',
                '12:00:20 · IA\n',
                '12:00:22 · REGRA\n',
                '12:00:30 · CACHE\n',
            ],
        )

    def test_send_alert_entrega_notificacao_e_deduplica_id(self):
        class PublicadorFake:
            pass

        recebidos = []
        servidor = ServidorMonitorizacao(
            publicador=PublicadorFake(),
            ao_alerta=recebidos.append,
        )
        pedido = pb.AlertRequest(
            log_message='Temperatura crítica da GPU',
            level='CRÍTICO',
            alert_id='alerta-1',
            host_id='host-test',
            source='maquina_estados',
        )

        resposta = servidor.SendAlert(pedido, None)
        duplicada = servidor.SendAlert(pedido, None)

        self.assertTrue(resposta.accepted)
        self.assertEqual(resposta.alert_id, 'alerta-1')
        self.assertTrue(duplicada.accepted)
        self.assertEqual(len(recebidos), 1)
        self.assertEqual(recebidos[0]['level'], 'CRITICAL')
        self.assertEqual(recebidos[0]['host_id'], 'host-test')


class SessionHistoryTests(unittest.TestCase):
    def test_filtros_paginacao_e_historico_apenas_em_memoria(self):
        historico = HistoricoSessao()
        historico.registrar('Diagnósticos', 'CPU em nível crítico', nivel='WARNING')
        historico.registrar('Decisões', 'NORMAL para ATENÇÃO', nivel='WARNING')
        historico.registrar('Notificações', 'Temperatura GPU crítica', nivel='CRITICAL')

        pagina, total = historico.buscar(categoria='Decisões', limite=10)
        self.assertEqual(total, 1)
        self.assertEqual(pagina[0]['mensagem'], 'NORMAL para ATENÇÃO')

        pagina, total = historico.buscar(busca='GPU', limite=1)
        self.assertEqual(total, 1)
        self.assertEqual(pagina[0]['categoria'], 'Notificações')

        outra_sessao = HistoricoSessao()
        self.assertEqual(outra_sessao.buscar()[1], 0)
        historico.fechar()
        outra_sessao.fechar()


class HistoryScrollTests(unittest.TestCase):
    class TextoFake:
        def __init__(self, top=0.4):
            self.top = top
            self.after_idle_callback = None
            self.insercoes = []

        def yview(self):
            return self.top, min(1.0, self.top + 0.25)

        def winfo_exists(self):
            return True

        def configure(self, **_kwargs):
            return None

        def delete(self, *_args):
            return None

        def insert(self, _indice, texto, _tags=None):
            self.insercoes.append(texto)

        def after_idle(self, callback):
            self.after_idle_callback = callback

        def yview_moveto(self, top):
            self.top = top

    class ControleFake:
        def __init__(self):
            self.texto = None
            self.habilitado = None

        def config(self, **kwargs):
            self.texto = kwargs.get('text')

        def set_enabled(self, _enabled):
            self.habilitado = _enabled

    def _app(self, top=0.4):
        app = App.__new__(App)
        app.historico_sessao = SimpleNamespace(registrar=Mock())
        app._janela_notificacoes = object()
        app._historico_filtro = SimpleNamespace(get=lambda: 'Todos')
        app._historico_busca = SimpleNamespace(get=lambda: '')
        app._historico_offset = 0
        app._historico_novos = 0
        app._historico_texto_pagina = '1–2 de 2'
        app._historico_status = self.ControleFake()
        app._historico_btn_novos = self.ControleFake()
        app._historico_btn_antigos = self.ControleFake()
        app._texto_notificacoes = self.TextoFake(top)
        app._renderizar_notificacoes = Mock()
        return app

    def test_registro_novo_nao_redesenha_se_usuario_esta_rolado(self):
        app = self._app(top=0.4)

        with patch('app.main.debug_log.registrar'):
            app._registrar_historico(
                'Notificações', 'Novo alerta', nivel='WARNING',
            )

        self.assertEqual(app._historico_novos, 1)
        app._renderizar_notificacoes.assert_not_called()
        self.assertIn('1 novo registro', app._historico_status.texto)
        self.assertTrue(app._historico_btn_novos.habilitado)

    def test_registro_novo_no_topo_recarrega_desde_o_inicio(self):
        app = self._app(top=0.0)
        app._historico_novos = 3

        with patch('app.main.debug_log.registrar'):
            app._registrar_historico(
                'Notificações', 'Novo alerta', nivel='WARNING',
            )

        self.assertEqual(app._historico_novos, 0)
        app._renderizar_notificacoes.assert_called_once_with(ir_para_topo=True)

    def test_render_restabelece_scroll_depois_de_reconstruir_texto(self):
        app = self._app(top=0.55)
        app._janela_notificacoes = object()
        app.historico_sessao.buscar = lambda **_kwargs: (
            [{
                'categoria': 'Notificações',
                'nivel': 'INFO',
                'ocorrido_em': '12:00:00',
                'host_id': 'host',
                'origem': 'teste',
                'mensagem': 'registro antigo',
            }],
            101,
        )
        app._renderizar_notificacoes = App._renderizar_notificacoes.__get__(
            app, App,
        )

        app._renderizar_notificacoes()
        self.assertEqual(app._texto_notificacoes.top, 0.55)
        app._texto_notificacoes.after_idle_callback()

        self.assertEqual(app._texto_notificacoes.top, 0.55)

    def test_historico_aplica_markdown_somente_a_origem_ia_e_cache(self):
        app = self._app(top=0.0)
        registros = [
            {
                'categoria': 'Diagnósticos', 'nivel': 'INFO',
                'ocorrido_em': '12:00:00', 'host_id': '', 'origem': 'IA',
                'mensagem': '**CPU:** 80%',
            },
            {
                'categoria': 'Diagnósticos', 'nivel': 'INFO',
                'ocorrido_em': '12:00:01', 'host_id': '', 'origem': 'regra',
                'mensagem': '**texto literal da regra**',
            },
            {
                'categoria': 'Notificações', 'nivel': 'WARNING',
                'ocorrido_em': '12:00:02', 'host_id': '',
                'origem': 'maquina_estados',
                'mensagem': 'Transição: **CPU crítica**.',
            },
        ]
        app.historico_sessao.buscar = lambda **_kwargs: (registros, len(registros))
        app._renderizar_notificacoes = App._renderizar_notificacoes.__get__(
            app, App,
        )

        app._renderizar_notificacoes(ir_para_topo=True)

        texto = ''.join(app._texto_notificacoes.insercoes)
        self.assertIn('CPU:', texto)
        self.assertNotIn('**CPU**', texto)
        self.assertNotIn('**CPU crítica**', texto)
        self.assertIn('**texto literal da regra**', texto)
        app._texto_notificacoes.after_idle_callback()

        self.assertEqual(app._texto_notificacoes.top, 0.0)


class RabbitMQServiceTests(unittest.TestCase):
    def test_inicia_servico_parado_e_aguarda_porta(self):
        with patch.object(rabbitmq_service.sys, 'platform', 'win32'), \
                patch.object(
                    rabbitmq_service, '_consultar_servico',
                    side_effect=[(1, None), (4, None)],
                ), patch.object(
                    rabbitmq_service, '_iniciar_servico', return_value=(True, None)
                ) as iniciar, patch.object(
                    rabbitmq_service, '_porta_aberta', return_value=True
                ):
            ativo, detalhe = rabbitmq_service.garantir_rabbitmq(timeout=1)

        self.assertTrue(ativo)
        self.assertIn('Serviço RabbitMQ ativo', detalhe)
        iniciar.assert_called_once_with('RabbitMQ')

    def test_broker_remoto_nao_tenta_iniciar_servico_windows(self):
        with patch.object(rabbitmq_service.sys, 'platform', 'win32'), \
                patch.object(rabbitmq_service, '_aguardar_endpoint', return_value=True), \
                patch.object(rabbitmq_service, '_consultar_servico') as consultar:
            ativo, detalhe = rabbitmq_service.garantir_rabbitmq(
                'amqp://user:pass@broker.example:5672/%2F', timeout=1
            )

        self.assertTrue(ativo)
        self.assertIn('broker.example:5672', detalhe)
        consultar.assert_not_called()

    def test_para_servico_local_ativo(self):
        with patch.object(rabbitmq_service.sys, 'platform', 'win32'), \
                patch.object(
                    rabbitmq_service, '_consultar_servico',
                    side_effect=[(4, None), (1, None)],
                ), patch.object(
                    rabbitmq_service.subprocess, 'run',
                    return_value=SimpleNamespace(returncode=0, stdout='', stderr=''),
                ) as executar:
            parado, detalhe = rabbitmq_service.parar_rabbitmq(timeout=1)

        self.assertTrue(parado)
        self.assertIn('RabbitMQ parado', detalhe)
        self.assertEqual(executar.call_args.args[0], ['sc.exe', 'stop', 'RabbitMQ'])


class AppLifecycleTests(unittest.TestCase):
    def test_aviso_de_processo_novo_exige_estado_critico_atual(self):
        estado = {'valor': 'NORMAL', 'fresco': True}
        app = App.__new__(App)
        app._app_fechando = False
        app.host_id = 'host-test'
        app.vigia_processos = object()
        app.state_heartbeat = SimpleNamespace(
            estado_atual=lambda: (estado['valor'], estado['fresco']),
        )
        app.coletor = SimpleNamespace(ultima=lambda: _amostra(20, 30))
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app._receber_alerta = Mock()
        processo = {
            'pid': 123,
            'name': 'editor.exe',
            'create_time': 10.0,
            'exe_path': r'C:\apps\editor.exe',
            'cpu_percent': 42.0,
            'ram_percent': 7.5,
            'rss_bytes': 4096,
        }

        app._receber_processo_novo_critico(processo)
        app._receber_alerta.assert_not_called()

        estado.update(valor='CRÍTICO')
        app._receber_processo_novo_critico(processo)

        alerta = app._receber_alerta.call_args.args[0]
        self.assertEqual(alerta['alert_type'], 'process_started_critical')
        self.assertIn('já foi iniciado', alerta['message'])
        self.assertIn('manualmente', alerta['message'])
        self.assertEqual(alerta['process']['pid'], 123)
        self.assertEqual(alerta['process']['cpu_percent'], 42.0)
        self.assertEqual(alerta['process']['ram_percent'], 7.5)

    def test_validacao_de_sugestao_usa_heartbeat_ou_amostra_sem_sqlite(self):
        app = App.__new__(App)
        app.state_store = SimpleNamespace(
            estado_atual=Mock(side_effect=AssertionError('SQLite síncrono')),
        )
        app.host_id = 'host-test'
        app.state_heartbeat = _heartbeat_teste('CRÍTICO', True)
        app.coletor = SimpleNamespace(ultima=lambda: _amostra(20, 30))
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        alerta = {'host_id': 'host-test'}

        self.assertTrue(app._sugestao_ainda_valida(alerta))
        app.state_store.estado_atual.assert_not_called()
        self.assertFalse(app._sugestao_ainda_valida({'host_id': 'outro-host'}))

        app.state_heartbeat = _heartbeat_teste('NORMAL', False)
        app.coletor = SimpleNamespace(ultima=lambda: _amostra(90, 30))
        self.assertTrue(app._sugestao_ainda_valida(alerta))

        app.coletor = SimpleNamespace(ultima=lambda: _amostra(20, 30))
        self.assertFalse(app._sugestao_ainda_valida(alerta))

    def test_painel_registra_detalhe_do_sensor_cpu_indisponivel(self):
        class PillFake:
            def __init__(self):
                self.texto = None

            def set(self, texto, _cor):
                self.texto = texto

        mensagens = []
        app = App.__new__(App)
        app.coletor = SimpleNamespace(ultima=lambda: None)
        app.sensor_cpu = SimpleNamespace(
            ultima=lambda: None,
            erro='CPU enumerada; Distance to TjMax sem valor válido.',
        )
        app._avisou_temp_cpu = False
        app.pill_temp_cpu = PillFake()
        app._set_pill = lambda *args: None
        app._log = mensagens.append
        app.root = SimpleNamespace(after=lambda *_args: None)

        app._atualizar_metricas()

        self.assertEqual(app.pill_temp_cpu.texto, 'Temperatura atual: indisponível')
        self.assertEqual(len(mensagens), 1)
        self.assertIn('Distance to TjMax', mensagens[0])
        self.assertIn('permanecerá desativado', mensagens[0])

    def test_pill_cpu_exibe_somente_temperatura_atual(self):
        class PillFake:
            def __init__(self):
                self.texto = None

            def set(self, texto, _cor):
                self.texto = texto

        app = App.__new__(App)
        app.coletor = SimpleNamespace(ultima=lambda: None)
        app.sensor_cpu = SimpleNamespace(
            ultima=lambda: SimpleNamespace(
                temperatura_c=70.0, distancia_tjmax_c=30.0,
            ),
            erro=None,
        )
        app.pill_temp_cpu = PillFake()
        app.root = SimpleNamespace(after=lambda *_args: None)

        app._atualizar_metricas()

        self.assertEqual(app.pill_temp_cpu.texto, 'Temperatura atual: 70 °C')

    def test_popup_de_sugestao_fica_visivel_por_dez_segundos(self):
        class WidgetFake:
            def __init__(self):
                self.timeout = None

            def __getattr__(self, _nome):
                return lambda *args, **kwargs: None

            def after(self, timeout, callback):
                self.timeout = timeout

        class RootFake:
            def update_idletasks(self):
                return None

            def winfo_rootx(self):
                return 0

            def winfo_rooty(self):
                return 0

            def winfo_width(self):
                return 1160

        popup = WidgetFake()
        app = App.__new__(App)
        app.root = RootFake()
        app._popup_alerta = None
        app._popup_alerta_id = None
        alerta = {
            'alert_id': 'popup-1',
            'host_id': 'host-test',
            'level': 'CRITICAL',
            'message': 'CPU global acima do limite.',
            'process': {
                'pid': 1234,
                'name': 'game.exe',
                'exe_path': r'C:\Users\person\Apps\game.exe',
                'create_time': 1000.0,
                'cpu_percent': 40,
                'ram_percent': 20,
            },
        }
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {'SENTINEL_DEBUG_LOG': os.path.join(pasta, 'debug.txt')},
        ), patch('app.main.tk.Toplevel', return_value=popup), \
                patch('app.main.tk.Frame', side_effect=lambda *a, **k: WidgetFake()), \
                patch('app.main.tk.Label', side_effect=lambda *a, **k: WidgetFake()), \
                patch('app.main.tk.Button', side_effect=lambda *a, **k: WidgetFake()):
            app._mostrar_toast(alerta)
            with open(os.environ['SENTINEL_DEBUG_LOG'], encoding='utf-8') as arquivo:
                log = arquivo.read()

        self.assertEqual(popup.timeout, 10000)
        self.assertNotIn('C:\\Users\\person\\Apps\\game.exe', log)

    def test_encerramento_de_processo_cancela_se_estado_global_recuperou(self):
        app = App.__new__(App)
        app.notificacoes = [{
            'alert_id': 'alerta-processo',
            'host_id': 'host-test',
            'action_status': 'PENDENTE',
            'process': {
                'pid': 4321,
                'name': 'game.exe',
                'create_time': 1234.5,
                'cpu_percent': 40,
                'ram_percent': 8,
            },
        }]
        app.state_store = SimpleNamespace(estado_atual=lambda _: 'NORMAL')
        app.coletor = SimpleNamespace(
            ultima=lambda: SimpleNamespace(cpu=40, ram=50),
        )
        app.limites = {'cpu_global': 65, 'ram_global': 65}
        finalizacoes = []
        app._finalizar_sugestao = lambda *args: finalizacoes.append(args)

        with patch('app.main.preparar_grupo_processo') as preparar:
            app._resolver_sugestao('alerta-processo', 'ENCERRAR')

        self.assertEqual(len(finalizacoes), 1)
        self.assertEqual(finalizacoes[0][1], 'NAO_MAIS_ALTO')
        preparar.assert_not_called()

    def test_reavaliacao_sugere_outro_processo_e_para_apos_normalizar(self):
        class RootFake:
            def __init__(self):
                self.callbacks = []

            def after(self, intervalo, callback, *args):
                if callback.__name__ == '_confirmar_grupo_preparado':
                    return callback(*args)
                self.callbacks.append((callback, args))

        app = App.__new__(App)
        app.root = RootFake()
        app._app_fechando = False
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.state_store = SimpleNamespace(estado_atual=lambda _: 'CRÍTICO')
        app.state_heartbeat = _heartbeat_teste('CRÍTICO', True)
        amostra_atual = SimpleNamespace(cpu=95, ram=20)
        app.coletor = SimpleNamespace(ultima=lambda: amostra_atual)
        app._renderizar_notificacoes = lambda: None
        app._renderizar_acoes_pendentes = lambda: None
        app._popup_alerta_id = None
        app._popup_alerta = None
        alerts = []
        app._receber_alerta = alerts.append
        amostras = [
            SimpleNamespace(
                cpu=95,
                ram=20,
                processos=[
                    {
                        'pid': 201, 'name': 'restarted.exe',
                        'create_time': 2.1, 'exe_path': r'c:\games\root-heavy.exe',
                        'cpu_percent': 100, 'ram_percent': 5, 'rss_bytes': 100,
                    },
                    {
                        'pid': 200, 'name': 'cpu-heavy.exe',
                        'create_time': 2.0, 'exe_path': r'c:\games\cpu-heavy.exe',
                        'cpu_percent': 70,
                        'ram_percent': 5, 'rss_bytes': 100,
                    },
                    {
                        'pid': 300, 'name': 'ram-heavy.exe',
                        'create_time': 3.0, 'exe_path': r'c:\games\ram-heavy.exe',
                        'cpu_percent': 10,
                        'ram_percent': 80, 'rss_bytes': 200,
                    },
                ],
            ),
            SimpleNamespace(cpu=50, ram=40, processos=[]),
        ]
        app._aguardar_nova_amostra = lambda _: amostras.pop(0)
        primeiro = {
            'alert_id': 'primeiro',
            'host_id': 'host-test',
            'action_status': 'PENDENTE',
            'process': {
                'pid': 100, 'name': 'root-heavy.exe',
                'create_time': 1.0, 'cpu_percent': 90,
                'ram_percent': 10, 'rss_bytes': 300,
            },
        }

        class ThreadInline:
            def __init__(self, target, args, daemon):
                self.target = target
                self.args = args

            def start(self):
                self.target(*self.args)

        app.notificacoes = [primeiro]
        grupos = [
            {
                'exe_path': r'c:\games\root-heavy.exe',
                'anchor': {'pid': 100, 'name': 'root-heavy.exe', 'create_time': 1.0},
                'processes': [
                    {
                        'pid': 100, 'ppid': 1, 'name': 'root-heavy.exe',
                        'create_time': 1.0, 'exe_path': r'c:\games\root-heavy.exe',
                    },
                    {
                        'pid': 101, 'ppid': 100, 'name': 'worker.exe',
                        'create_time': 1.1, 'exe_path': r'c:\games\worker.exe',
                    },
                    {
                        'pid': 102, 'ppid': 101, 'name': 'renderer.exe',
                        'create_time': 1.2, 'exe_path': r'c:\games\renderer.exe',
                    },
                    *[
                        {
                            'pid': pid, 'ppid': 100, 'name': f'worker-{pid}.exe',
                            'create_time': 1.0 + pid / 1000,
                            'exe_path': r'c:\games\worker.exe',
                        }
                        for pid in range(103, 110)
                    ],
                ],
                'roots': [100],
            },
            {
                'exe_path': r'C:\Games\cpu-heavy.exe',
                'anchor': {'pid': 200, 'name': 'cpu-heavy.exe', 'create_time': 2.0},
                'processes': [{
                    'pid': 200, 'ppid': 1, 'name': 'cpu-heavy.exe',
                    'create_time': 2.0, 'exe_path': r'c:\games\cpu-heavy.exe',
                }],
                'roots': [200],
            },
        ]
        with patch('app.main.messagebox.askyesno', return_value=True) as confirmar, \
                patch('app.main.threading.Thread', ThreadInline), \
                patch(
                    'app.main.preparar_grupo_processo',
                    side_effect=lambda *_: ('OK', '', grupos.pop(0)),
                ), patch(
                    'app.main.terminar_grupo_processo',
                    return_value=('ENCERRADO', 'Encerrado.'),
                ):
            app._resolver_sugestao('primeiro', 'ENCERRAR')
            self.assertEqual(len(alerts), 1)
            segundo = alerts[0]
            self.assertEqual(segundo['process']['pid'], 200)
            self.assertNotEqual(segundo['alert_id'], primeiro['alert_id'])
            self.assertIn(r'c:\games\root-heavy.exe', confirmar.call_args.args[1])
            self.assertIn('10 processo(s)', confirmar.call_args.args[1])
            self.assertIn('PID 101', confirmar.call_args.args[1])
            self.assertIn('PID 109', confirmar.call_args.args[1])

            segundo['action_status'] = 'PENDENTE'
            app.notificacoes.append(segundo)
            app._resolver_sugestao(segundo['alert_id'], 'ENCERRAR')

        self.assertEqual(confirmar.call_count, 2)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(len(app.root.callbacks), 2)

    def test_reavaliacao_ignora_amostra_iniciada_antes_do_encerramento(self):
        app = App.__new__(App)
        app._app_fechando = False
        amostra_antiga = SimpleNamespace(inicio_monotonic=9.0)
        amostra_nova = SimpleNamespace(inicio_monotonic=11.0)
        leituras = iter((amostra_antiga, amostra_nova))
        app.coletor = SimpleNamespace(ultima=lambda: next(leituras))

        with patch('app.main.time.sleep'):
            resultado = app._aguardar_nova_amostra(10.0)

        self.assertIs(resultado, amostra_nova)

    def test_grupo_alterado_reabre_confirmacao_com_pids_atualizados(self):
        class RootFake:
            def after(self, intervalo, callback, *args):
                return callback(*args)

        app = App.__new__(App)
        app.root = RootFake()
        app._app_fechando = False
        app._renderizar_notificacoes = lambda: None
        app._renderizar_acoes_pendentes = lambda: None
        confirmacoes = []
        app._confirmar_grupo_preparado = lambda *args, **kwargs: confirmacoes.append(
            (args, kwargs),
        )
        alerta = {
            'alert_id': 'grupo-mutado',
            'action_status': 'ENCERRANDO',
            'process': {'pid': 10, 'name': 'game.exe', 'create_time': 1.0},
        }
        grupo = {
            'exe_path': r'c:\games\game.exe',
            'processes': [
                {'pid': 10, 'name': 'game.exe', 'create_time': 1.0},
                {'pid': 11, 'name': 'worker.exe', 'create_time': 2.0},
            ],
        }

        app._reconfirmar_grupo_alterado(
            alerta, grupo, 'O grupo ganhou processos desde a confirmação.',
        )

        self.assertEqual(alerta['action_status'], 'PREPARANDO')
        self.assertEqual([item['pid'] for item in alerta['_grupo_processos']], [10, 11])
        self.assertEqual(confirmacoes[0][0][1:3], ('OK', ''))
        self.assertIn('grupo ganhou processos', confirmacoes[0][1]['aviso'])

    def test_cancelar_confirmacao_registra_sugestao_como_ignorada(self):
        class RootFake:
            def after(self, intervalo, callback, *args):
                return callback(*args)

        class ThreadInline:
            def __init__(self, target, args, daemon):
                self.target = target
                self.args = args

            def start(self):
                self.target(*self.args)

        app = App.__new__(App)
        alerta = {
            'alert_id': 'alerta-cancelado',
            'host_id': 'host-test',
            'action_status': 'PENDENTE',
            'process': {
                'pid': 1234, 'name': 'game.exe',
                'create_time': 1.0, 'cpu_percent': 50, 'ram_percent': 5,
            },
        }
        app.notificacoes = [alerta]
        app.root = RootFake()
        app.state_store = SimpleNamespace(estado_atual=lambda _: 'CRÍTICO')
        app.state_heartbeat = _heartbeat_teste('CRÍTICO', True)
        app.coletor = SimpleNamespace(ultima=lambda: _amostra(90, 20))
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app._renderizar_notificacoes = lambda: None
        app._renderizar_acoes_pendentes = lambda: None
        finalizacoes = []
        app._finalizar_sugestao = lambda *args: finalizacoes.append(args)

        grupo = {
            'exe_path': r'C:\Games\game.exe',
            'processes': [{
                'pid': 1234, 'name': 'game.exe', 'create_time': 1.0,
            }],
        }
        with patch('app.main.messagebox.askyesno', return_value=False), \
                patch('app.main.debug_log.registrar'), \
                patch('app.main.threading.Thread', ThreadInline), \
                patch(
                    'app.main.preparar_grupo_processo',
                    return_value=('OK', '', grupo),
                ), patch('app.main.terminar_grupo_processo') as encerrar:
            app._resolver_sugestao('alerta-cancelado', 'ENCERRAR')

        self.assertEqual(finalizacoes[0][1], 'IGNORADO')
        encerrar.assert_not_called()

    def test_teste_de_carga_inicia_processo_auxiliar_limitado(self):
        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, texto):
                self.texto = texto

        class ProcessoFake:
            def poll(self):
                return None

        class PaiFake:
            def create_time(self):
                return 123.0

        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.host_id = 'host-test'
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste()
        app.coletor = SimpleNamespace(
            ultima=lambda: _amostra(80, 70),
        )
        app.sensor_cpu = _sensor_cpu_teste()
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.btn_teste_carga = BotaoFake()
        app._log = lambda _mensagem: None
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None
        processo = ProcessoFake()

        with patch('app.main.messagebox.askyesno', return_value=True), \
                patch(
                    'app.main.psutil.virtual_memory',
                    return_value=SimpleNamespace(
                        total=16 * 1024**3, available=5 * 1024**3,
                        percent=70,
                    ),
                ), patch('app.main.psutil.Process', return_value=PaiFake()), \
                patch('app.main.subprocess.Popen', return_value=processo) as iniciar:
            app._iniciar_teste_carga()

        comando = iniciar.call_args.args[0]
        self.assertIn('stress_worker.py', comando[1])
        ram_cap, reserva, alcancavel = stress_worker.calcular_limite_ram(
            16 * 1024**3, 5 * 1024**3, 70, 85,
        )
        self.assertEqual(int(comando[4]), ram_cap)
        self.assertEqual(int(comando[5]), reserva)
        self.assertTrue(alcancavel)
        self.assertEqual(float(comando[6]), 85)
        self.assertEqual(float(comando[7]), 85)
        self.assertEqual(comando[8], '1')
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app.btn_teste_carga.texto, 'Parar Estresse')
        self.assertEqual(app._monitor_teste_carga_id, 'timer')
        app.sensor_cpu.vigiar_worker.assert_called_once_with(processo)

    def test_worker_recebe_limites_globais_sem_margem_artificial(self):
        class BotaoFake:
            def set_text(self, texto):
                self.texto = texto

        class ProcessoFake:
            def poll(self):
                return None

        class PaiFake:
            def create_time(self):
                return 123.0

        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.host_id = 'host-test'
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste()
        app.coletor = SimpleNamespace(
            ultima=lambda: _amostra(80, 80),
        )
        app.sensor_cpu = _sensor_cpu_teste()
        app.limites = {'cpu_global': 99, 'ram_global': 99}
        app.btn_teste_carga = BotaoFake()
        mensagens = []
        app._log = mensagens.append
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None

        with patch('app.main.messagebox.askyesno', return_value=True), \
                patch(
                    'app.main.psutil.virtual_memory',
                    return_value=SimpleNamespace(
                        total=16 * 1024**3, available=4 * 1024**3,
                    ),
                ), patch('app.main.psutil.Process', return_value=PaiFake()), \
                patch(
                    'app.main.subprocess.Popen', return_value=ProcessoFake(),
                ) as iniciar:
            app._iniciar_teste_carga()

        argumentos = iniciar.call_args.args[0]
        self.assertEqual(float(argumentos[6]), 99)
        self.assertEqual(float(argumentos[7]), 99)
        self.assertEqual(argumentos[8], '0')
        self.assertEqual(app.btn_teste_carga.texto, 'Parar Estresse')
        self.assertTrue(any(
            'alvo global de ram inalcançável' in msg.casefold()
            for msg in mensagens
        ))

    def test_estado_indisponivel_usa_amostra_local_para_aplicar_limite(self):
        class BotaoFake:
            def set_text(self, texto):
                self.texto = texto

        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.host_id = 'host-test'
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste(
            erro=RuntimeError('store indisponível'),
        )
        app.coletor = SimpleNamespace(
            ultima=lambda: _amostra(85, 30),
        )
        app.sensor_cpu = _sensor_cpu_teste()
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.btn_teste_carga = BotaoFake()
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None
        mensagens = []
        app._log = mensagens.append

        with patch('app.main.messagebox.askyesno', return_value=True), \
                patch('app.main.subprocess.Popen') as iniciar:
            app._iniciar_teste_carga()

        iniciar.assert_not_called()
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')
        self.assertEqual(app._monitor_teste_carga_id, 'timer')

    def test_tk_usa_apenas_cache_de_estado_sem_consultar_store(self):
        app = App.__new__(App)
        app.state_store = SimpleNamespace(
            estado_atual_com_atualizacao=Mock(
                side_effect=AssertionError('não deve consultar SQLite na UI')
            ),
        )
        app.state_heartbeat = _heartbeat_teste('ATENÇÃO', True)

        self.assertEqual(app._estado_teste_carga(), ('ATENÇÃO', True))
        app.state_store.estado_atual_com_atualizacao.assert_not_called()

    def test_critico_stale_no_start_consulta_amostra_local_atual(self):
        class BotaoFake:
            def set_text(self, texto):
                self.texto = texto

        class PaiFake:
            def create_time(self):
                return 123.0

        for amostra, deve_iniciar in (
            (_amostra(20, 30), True),
            (_amostra(20, 30, gpu=90), False),
        ):
            with self.subTest(amostra=amostra):
                app = App.__new__(App)
                app._app_fechando = False
                app._iniciando = False
                app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
                app.host_id = 'host-test'
                app.servidor = object()
                app.state_heartbeat = _heartbeat_teste('CRÍTICO', False)
                app.coletor = SimpleNamespace(ultima=lambda: amostra)
                app.sensor_cpu = _sensor_cpu_teste()
                app.limites = {'cpu_global': 85, 'ram_global': 85}
                app.btn_teste_carga = BotaoFake()
                app._monitoramento_teste_carga_ativo = False
                app._monitor_teste_carga_id = None
                app.processo_teste_carga = None
                app._log = lambda _mensagem: None

                with patch('app.main.messagebox.askyesno', return_value=True), \
                        patch(
                            'app.main.psutil.virtual_memory',
                            return_value=SimpleNamespace(
                                total=16 * 1024**3, available=8 * 1024**3,
                                percent=30,
                            ),
                        ), patch(
                            'app.main.psutil.Process', return_value=PaiFake(),
                        ), patch('app.main.subprocess.Popen') as iniciar:
                    app._iniciar_teste_carga()

                self.assertEqual(iniciar.called, deve_iniciar)

    def test_carga_pode_iniciar_ate_atingir_o_limite_global(self):
        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, texto):
                self.texto = texto

        agendamentos = []
        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(
            after=lambda _ms, callback: agendamentos.append(callback) or 'timer',
        )
        app.host_id = 'host-test'
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste()
        app.coletor = SimpleNamespace(
            ultima=lambda: _amostra(84, 40),
        )
        app.sensor_cpu = _sensor_cpu_teste()
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.btn_teste_carga = BotaoFake()
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None
        mensagens = []
        app._log = mensagens.append

        with patch('app.main.messagebox.askyesno', return_value=True), \
                patch('app.main.psutil.virtual_memory', return_value=SimpleNamespace(
                    total=16 * 1024**3, available=8 * 1024**3,
                )), patch('app.main.psutil.Process', return_value=SimpleNamespace(
                    create_time=lambda: 123.0,
                )), patch(
                    'app.main.subprocess.Popen',
                    return_value=SimpleNamespace(poll=lambda: None),
                ) as iniciar:
            app._iniciar_teste_carga()

        self.assertTrue(iniciar.called)
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app.btn_teste_carga.texto, 'Parar Estresse')
        self.assertEqual(len(agendamentos), 1)
        self.assertEqual(float(iniciar.call_args.args[0][6]), 85)

    def test_sessao_permanece_em_monitoramento_sem_amostra(self):
        class BotaoFake:
            def set_text(self, texto):
                self.texto = texto

        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.host_id = 'host-test'
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste()
        app.coletor = SimpleNamespace(ultima=lambda: None)
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.btn_teste_carga = BotaoFake()
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None
        app._log = lambda _mensagem: None

        with patch('app.main.messagebox.askyesno', return_value=True), \
                patch('app.main.subprocess.Popen') as iniciar:
            app._iniciar_teste_carga()

        iniciar.assert_not_called()
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app._monitor_teste_carga_id, 'timer')

    def test_sessao_permanece_em_monitoramento_sem_reserva_ram(self):
        class BotaoFake:
            def set_text(self, _texto):
                return None

        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.host_id = 'host-test'
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste()
        app.coletor = SimpleNamespace(
            ultima=lambda: _amostra(30, 40),
        )
        app.sensor_cpu = _sensor_cpu_teste()
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.btn_teste_carga = BotaoFake()
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None
        mensagens = []
        app._log = mensagens.append

        with patch('app.main.messagebox.askyesno', return_value=True), \
                patch(
                    'app.main.psutil.virtual_memory',
                    return_value=SimpleNamespace(
                        total=4 * 1024**3, available=700 * 1024**2,
                    ),
                ), patch('app.main.subprocess.Popen') as iniciar:
            app._iniciar_teste_carga()

        iniciar.assert_not_called()
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app._monitor_teste_carga_id, 'timer')
        self.assertTrue(any(
            'alvo global de ram não é alcançável' in mensagem.casefold()
            for mensagem in mensagens
        ))

    def test_falha_de_popen_deixa_sessao_monitorando(self):
        class BotaoFake:
            def set_text(self, _texto):
                return None

        class PaiFake:
            def create_time(self):
                return 123.0

        mensagens = []
        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.host_id = 'host-test'
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste()
        app.coletor = SimpleNamespace(
            ultima=lambda: _amostra(30, 40),
        )
        app.sensor_cpu = _sensor_cpu_teste()
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.btn_teste_carga = BotaoFake()
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None
        app._log = mensagens.append

        with patch('app.main.messagebox.askyesno', return_value=True), \
                patch(
                    'app.main.psutil.virtual_memory',
                    return_value=SimpleNamespace(
                        total=16 * 1024**3, available=8 * 1024**3,
                    ),
                ), patch('app.main.psutil.Process', return_value=PaiFake()), \
                patch(
                    'app.main.subprocess.Popen', side_effect=OSError('worker indisponível'),
                ):
            app._iniciar_teste_carga()

        self.assertIsNone(app.processo_teste_carga)
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app._monitor_teste_carga_id, 'timer')
        self.assertIn('worker indisponível', mensagens[-1])

    def test_sistema_critico_recusa_sessao_antes_da_confirmacao(self):
        class BotaoFake:
            def set_text(self, texto):
                self.texto = texto

        app = App.__new__(App)
        app._app_fechando = False
        app._iniciando = False
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.host_id = 'host-test'
        app.servidor = object()
        estado_atual = Mock(return_value=('CRÍTICO', True))
        app.state_heartbeat = SimpleNamespace(estado_atual=estado_atual)
        app.coletor = SimpleNamespace(ultima=lambda: None)
        app.limites = {'cpu_global': 85, 'ram_global': 85}
        app.btn_teste_carga = BotaoFake()
        app._monitoramento_teste_carga_ativo = False
        app._monitor_teste_carga_id = None
        app.processo_teste_carga = None
        app._log = lambda _mensagem: None

        with patch('app.main.messagebox.askyesno') as confirmar, \
                patch('app.main.subprocess.Popen') as iniciar:
            app._iniciar_teste_carga()

        iniciar.assert_not_called()
        confirmar.assert_not_called()
        estado_atual.assert_called_once_with()
        self.assertFalse(app._monitoramento_teste_carga_ativo)
        self.assertIsNone(app._monitor_teste_carga_id)

    def test_revalida_estado_e_amostra_apos_confirmacao(self):
        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, texto):
                self.texto = texto

        class PaiFake:
            def create_time(self):
                return 123.0

        for estado_final, amostra_final in (
            ('CRÍTICO', _amostra(20, 30)),
            ('NORMAL', _amostra(85, 30)),
        ):
            with self.subTest(estado=estado_final, amostra=amostra_final.cpu):
                app = App.__new__(App)
                app._app_fechando = False
                app._iniciando = False
                app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
                app.host_id = 'host-test'
                app.servidor = object()
                app.state_heartbeat = SimpleNamespace(
                    estado_atual=Mock(side_effect=[
                        ('NORMAL', True), (estado_final, True),
                    ]),
                )
                app.coletor = SimpleNamespace(ultima=Mock(side_effect=[
                    _amostra(20, 30), amostra_final,
                ]))
                app.sensor_cpu = _sensor_cpu_teste()
                app.limites = {'cpu_global': 85, 'ram_global': 85}
                app.btn_teste_carga = BotaoFake()
                app._monitoramento_teste_carga_ativo = False
                app._monitor_teste_carga_id = None
                app.processo_teste_carga = None
                app._log = lambda _mensagem: None

                with patch('app.main.messagebox.askyesno', return_value=True), \
                        patch(
                            'app.main.psutil.virtual_memory',
                            return_value=SimpleNamespace(
                                total=16 * 1024**3, available=8 * 1024**3,
                            ),
                        ), patch(
                            'app.main.psutil.Process', return_value=PaiFake(),
                        ), patch('app.main.subprocess.Popen') as iniciar:
                    app._iniciar_teste_carga()

                iniciar.assert_not_called()
                if estado_final == 'CRÍTICO':
                    self.assertFalse(app._monitoramento_teste_carga_ativo)
                    self.assertIsNone(app._monitor_teste_carga_id)
                    self.assertEqual(app.coletor.ultima.call_count, 1)
                else:
                    self.assertTrue(app._monitoramento_teste_carga_ativo)
                    self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')
                    self.assertEqual(app._monitor_teste_carga_id, 'timer')
                    self.assertEqual(app.coletor.ultima.call_count, 2)

    def test_parar_teste_de_carga_encerra_worker(self):
        class ProcessoFake:
            def __init__(self):
                self.encerrado = False

            def poll(self):
                return 0 if self.encerrado else None

            def terminate(self):
                self.encerrado = True

            def wait(self, timeout=None):
                return 0

        class BotaoFake:
            def __init__(self):
                self.texto = None
                self.enabled = None

            def set_text(self, texto):
                self.texto = texto

            def set_enabled(self, enabled):
                self.enabled = enabled

        processo = ProcessoFake()
        app = App.__new__(App)
        app.processo_teste_carga = processo
        app._monitor_teste_carga_id = None
        app._limites_teste_carga = {'cpu': 90, 'ram': 88}
        app.btn_teste_carga = BotaoFake()
        app.servidor = object()
        app._app_fechando = False
        app._log = lambda _mensagem: None

        app._parar_teste_carga('parado_pelo_usuario')

        self.assertTrue(processo.encerrado)
        self.assertIsNone(app.processo_teste_carga)
        self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')

    def test_botao_parar_estresse_pausa_worker_e_mantem_monitoramento(self):
        class ProcessoFake:
            def __init__(self):
                self.encerrado = False

            def poll(self):
                return 0 if self.encerrado else None

            def terminate(self):
                self.encerrado = True

            def wait(self, timeout=None):
                return 0

        mensagens = []
        processo = ProcessoFake()
        app = App.__new__(App)
        app.processo_teste_carga = processo
        app._monitoramento_teste_carga_ativo = True
        app._monitor_teste_carga_id = None
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.btn_teste_carga = SimpleNamespace(
            texto=None,
            set_text=lambda texto: setattr(app.btn_teste_carga, 'texto', texto),
            set_enabled=lambda _enabled: None,
        )
        app.servidor = object()
        app._app_fechando = False
        app._log = mensagens.append

        app._alternar_teste_carga()

        self.assertTrue(processo.encerrado)
        self.assertIsNone(app.processo_teste_carga)
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')
        self.assertTrue(any('continua monitorando' in msg for msg in mensagens))

    def test_ui_reconcilia_motivo_de_corte_do_watchdog_sensor(self):
        class ProcessoFake:
            def poll(self):
                return -9

        mensagens = []
        app = App.__new__(App)
        app._app_fechando = False
        app._monitoramento_teste_carga_ativo = True
        app.processo_teste_carga = ProcessoFake()
        app._monitor_teste_carga_id = None
        app._limites_teste_carga = {'cpu': 85, 'ram': 85}
        app.btn_teste_carga = SimpleNamespace(
            set_text=lambda _texto: None, set_enabled=lambda _enabled: None,
        )
        app.servidor = object()
        app.sensor_cpu = SimpleNamespace(motivo_parada_worker='limite_termico_cpu')
        app._log = mensagens.append
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')

        app._monitorar_teste_carga()

        self.assertIsNone(app.processo_teste_carga)
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertTrue(any('chegou a 10 °C do TjMax' in msg for msg in mensagens))
        self.assertTrue(any('continua monitorando' in msg for msg in mensagens))

    def test_falha_ao_parar_preserva_worker_e_reagenda_monitor(self):
        class ProcessoFake:
            codigo_saida = None

            def poll(self):
                return self.codigo_saida

            def terminate(self):
                raise OSError('acesso negado')

            def kill(self):
                raise OSError('acesso negado')

        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, _texto):
                self.texto = _texto

            def set_enabled(self, _enabled):
                return None

        agendamentos = []
        processo = ProcessoFake()
        app = App.__new__(App)
        app.processo_teste_carga = processo
        app._monitor_teste_carga_id = None
        app._limites_teste_carga = {'cpu': 90, 'ram': 88}
        app._motivo_parada_teste_carga = None
        app.host_id = 'host-test'
        app.root = SimpleNamespace(
            after=lambda _ms, callback: agendamentos.append(callback) or 'timer',
        )
        app.state_heartbeat = _heartbeat_teste()
        app.coletor = SimpleNamespace(
            ultima=lambda: SimpleNamespace(cpu=30, ram=40),
        )
        app.btn_teste_carga = BotaoFake()
        app.servidor = object()
        app._app_fechando = False
        mensagens = []
        app._log = mensagens.append

        app._parar_teste_carga('parado_pelo_usuario')

        self.assertIs(app.processo_teste_carga, processo)
        self.assertEqual(app._monitor_teste_carga_id, 'timer')
        self.assertEqual(agendamentos, [app._monitorar_teste_carga])
        self.assertIn('worker continua ativo', mensagens[0])
        self.assertNotIn('encerrado', mensagens[0])

        agendamentos[0]()

        self.assertIs(app.processo_teste_carga, processo)
        self.assertEqual(len(agendamentos), 2)
        self.assertEqual(app._monitor_teste_carga_id, 'timer')

        processo.codigo_saida = 4
        agendamentos[-1]()

        self.assertIn('teto de segurança de CPU (código 4)', mensagens[-1])
        self.assertNotIn('interrompido manualmente', mensagens[-1])

    def test_alternar_reconcilia_worker_que_ja_terminou_sem_iniciar_outro(self):
        class ProcessoFake:
            def poll(self):
                return 4

        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, _texto):
                self.texto = _texto

            def set_enabled(self, _enabled):
                return None

        cancelados = []
        mensagens = []
        app = App.__new__(App)
        app.processo_teste_carga = ProcessoFake()
        app._monitor_teste_carga_id = 'timer-antigo'
        app._limites_teste_carga = {'cpu': 90, 'ram': 88}
        app._motivo_parada_teste_carga = None
        app.root = SimpleNamespace(after_cancel=cancelados.append)
        app.btn_teste_carga = BotaoFake()
        app.servidor = object()
        app._app_fechando = False
        app._log = mensagens.append
        app._iniciar_teste_carga = Mock()

        app._alternar_teste_carga()

        app._iniciar_teste_carga.assert_not_called()
        self.assertIsNone(app.processo_teste_carga)
        self.assertEqual(cancelados, ['timer-antigo'])
        self.assertIn('teto de segurança de CPU (código 4)', mensagens[0])

    def test_monitor_registra_conclusao_normal_com_duracao_e_codigo(self):
        class ProcessoFake:
            def poll(self):
                return 0

        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, _texto):
                self.texto = _texto

            def set_enabled(self, _enabled):
                return None

        mensagens = []
        agendamentos = []
        app = App.__new__(App)
        app.root = SimpleNamespace(
            after=lambda _ms, callback: agendamentos.append(callback) or 'timer',
        )
        app._monitoramento_teste_carga_ativo = True
        app.processo_teste_carga = ProcessoFake()
        app._monitor_teste_carga_id = None
        app._limites_teste_carga = {'cpu': 90, 'ram': 88}
        app.btn_teste_carga = BotaoFake()
        app.servidor = object()
        app._app_fechando = False
        app._log = mensagens.append

        app._monitorar_teste_carga()

        self.assertIsNone(app.processo_teste_carga)
        self.assertIn('encerrado normalmente (código 0)', mensagens[0])
        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')
        self.assertEqual(app._monitor_teste_carga_id, 'timer')

        agendamentos[0]()

        self.assertTrue(app._monitoramento_teste_carga_ativo)
        self.assertEqual(len(agendamentos), 2)

    def _criar_app_com_parada_aceita(self):
        class ProcessoFake:
            codigo_saida = None

            def poll(self):
                return self.codigo_saida

            def terminate(self):
                return None

            def wait(self, timeout=None):
                raise subprocess.TimeoutExpired('worker-fake', timeout)

            def kill(self):
                raise OSError('acesso negado')

        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, _texto):
                self.texto = _texto

            def set_enabled(self, _enabled):
                return None

        mensagens = []
        agendamentos = []
        cancelados = []
        processo = ProcessoFake()
        app = App.__new__(App)
        app.processo_teste_carga = processo
        app._monitor_teste_carga_id = None
        app._limites_teste_carga = {'cpu': 90, 'ram': 88}
        app._motivo_parada_teste_carga = None
        app._motivo_parada_aceito_teste_carga = None
        app.root = SimpleNamespace(
            after=lambda _ms, callback: agendamentos.append(callback) or 'timer',
            after_cancel=cancelados.append,
        )
        app.btn_teste_carga = BotaoFake()
        app.servidor = object()
        app._app_fechando = False
        app._log = mensagens.append
        app._parar_teste_carga('parado_pelo_usuario')
        self.assertEqual(
            app._motivo_parada_aceito_teste_carga, 'parado_pelo_usuario',
        )
        processo.codigo_saida = 1
        return app, agendamentos, cancelados, mensagens

    def test_monitor_prioriza_motivo_manual_aceito_sobre_codigo_de_saida(self):
        app, agendamentos, _cancelados, mensagens = (
            self._criar_app_com_parada_aceita()
        )

        agendamentos[0]()

        self.assertIn('interrompido manualmente', mensagens[-1])
        self.assertNotIn('falha inesperada', mensagens[-1])

    def test_click_prioriza_motivo_manual_aceito_sobre_codigo_de_saida(self):
        app, _agendamentos, cancelados, mensagens = (
            self._criar_app_com_parada_aceita()
        )

        app._alternar_teste_carga()

        self.assertEqual(cancelados, ['timer'])
        self.assertIn('interrompido manualmente', mensagens[-1])
        self.assertNotIn('falha inesperada', mensagens[-1])

    def test_monitor_prioriza_corte_termico_sobre_manual_aceito(self):
        app, agendamentos, _cancelados, mensagens = (
            self._criar_app_com_parada_aceita()
        )
        app.sensor_cpu = SimpleNamespace(
            motivo_parada_worker='limite_termico_cpu',
        )

        agendamentos[0]()

        self.assertIn('10 °C do TjMax', mensagens[-1])
        self.assertNotIn('interrompido manualmente', mensagens[-1])

    def test_monitor_pausa_worker_nos_limites_preservando_sessao(self):
        class ProcessoFake:
            def __init__(self):
                self.encerrado = False

            def poll(self):
                return 0 if self.encerrado else None

            def terminate(self):
                self.encerrado = True

            def wait(self, timeout=None):
                return 0

        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, _texto):
                self.texto = _texto

            def set_enabled(self, _enabled):
                return None

        for estado, fresco, cpu, ram, motivo in (
            ('CRÍTICO', True, 30, 40, 'estado CRÍTICO'),
            ('NORMAL', False, 85, 40, 'limite de CPU de segurança'),
            ('NORMAL', False, 30, 85, 'limite de RAM de segurança'),
            ('AUSENTE', False, 85, 40, 'limite de CPU de segurança'),
        ):
            with self.subTest(motivo=motivo):
                processo = ProcessoFake()
                mensagens = []
                app = App.__new__(App)
                app._app_fechando = False
                app._monitoramento_teste_carga_ativo = True
                app.host_id = 'host-test'
                app.root = SimpleNamespace(
                    after=lambda _ms, _callback: 'timer',
                    after_cancel=lambda _id: None,
                )
                app.processo_teste_carga = processo
                app._monitor_teste_carga_id = None
                app._limites_teste_carga = {'cpu': 85, 'ram': 85}
                app.limites = {'cpu_global': 85, 'ram_global': 85}
                app.btn_teste_carga = BotaoFake()
                app.servidor = object()
                app.state_heartbeat = (
                    None if estado == 'AUSENTE'
                    else _heartbeat_teste(estado, fresco)
                )
                app.coletor = SimpleNamespace(
                    ultima=lambda: _amostra(cpu, ram),
                )
                app.sensor_cpu = _sensor_cpu_teste()
                app._log = mensagens.append

                app._monitorar_teste_carga()

                self.assertTrue(processo.encerrado)
                self.assertIsNone(app.processo_teste_carga)
                self.assertTrue(app._monitoramento_teste_carga_ativo)
                self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')
                self.assertEqual(app._monitor_teste_carga_id, 'timer')
                self.assertTrue(any(motivo in mensagem for mensagem in mensagens))

    def test_estado_fresco_aguarda_critico_apesar_de_amostra_no_limite(self):
        class ProcessoFake:
            def __init__(self):
                self.encerrado = False

            def poll(self):
                return 0 if self.encerrado else None

            def terminate(self):
                self.encerrado = True

            def wait(self, timeout=None):
                return 0

        processo = ProcessoFake()
        app = App.__new__(App)
        app._app_fechando = False
        app._monitoramento_teste_carga_ativo = True
        app.host_id = 'host-test'
        app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
        app.processo_teste_carga = processo
        app._monitor_teste_carga_id = None
        app._limites_teste_carga = {'cpu': 85, 'ram': 85}
        app.btn_teste_carga = SimpleNamespace(
            set_text=lambda _texto: None, set_enabled=lambda _enabled: None,
        )
        app.servidor = object()
        app.state_heartbeat = _heartbeat_teste('ATENÇÃO', True)
        app.coletor = SimpleNamespace(ultima=lambda: _amostra(86, 30))
        app.sensor_cpu = _sensor_cpu_teste()
        app._log = lambda _mensagem: None

        app._monitorar_teste_carga()

        self.assertFalse(processo.encerrado)
        self.assertIs(app.processo_teste_carga, processo)
        self.assertTrue(app._monitoramento_teste_carga_ativo)

    def test_critico_stale_usa_amostra_local_incluindo_gpu(self):
        class ProcessoFake:
            def __init__(self):
                self.encerrado = False

            def poll(self):
                return 0 if self.encerrado else None

            def terminate(self):
                self.encerrado = True

            def wait(self, timeout=None):
                return 0

        for amostra, esperado in (
            (_amostra(30, 40), False),
            (_amostra(85, 40), True),
            (_amostra(30, 40, gpu=90), True),
            (_amostra(30, 40, gpu_mem=90), True),
            (_amostra(30, 40, temp=90), True),
        ):
            with self.subTest(amostra=amostra):
                processo = ProcessoFake()
                app = App.__new__(App)
                app._app_fechando = False
                app._monitoramento_teste_carga_ativo = True
                app.host_id = 'host-test'
                app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
                app.processo_teste_carga = processo
                app._monitor_teste_carga_id = None
                app._limites_teste_carga = {'cpu': 85, 'ram': 85}
                app.limites = {'cpu_global': 85, 'ram_global': 85}
                app.btn_teste_carga = SimpleNamespace(
                    set_text=lambda _texto: None, set_enabled=lambda _enabled: None,
                )
                app.servidor = object()
                app.state_heartbeat = _heartbeat_teste('CRÍTICO', False)
                app.coletor = SimpleNamespace(ultima=lambda: amostra)
                app.sensor_cpu = _sensor_cpu_teste()
                app._log = lambda _mensagem: None

                app._monitorar_teste_carga()

                self.assertEqual(processo.encerrado, esperado)
                if esperado:
                    self.assertIsNone(app.processo_teste_carga)
                else:
                    self.assertIs(app.processo_teste_carga, processo)

    def test_sensor_ausente_ou_cutoff_tjmax_impede_iniciar_worker(self):
        class BotaoFake:
            def set_text(self, texto):
                self.texto = texto

        for sensor in (None, _sensor_cpu_teste(distancia=10)):
            with self.subTest(sensor=sensor):
                app = App.__new__(App)
                app._app_fechando = False
                app._iniciando = False
                app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
                app.host_id = 'host-test'
                app.servidor = object()
                app.state_heartbeat = _heartbeat_teste()
                app.coletor = SimpleNamespace(ultima=lambda: _amostra(20, 30))
                app.sensor_cpu = sensor
                app.limites = {'cpu_global': 85, 'ram_global': 85}
                app.btn_teste_carga = BotaoFake()
                app._monitoramento_teste_carga_ativo = False
                app._monitor_teste_carga_id = None
                app.processo_teste_carga = None
                app._log = lambda _mensagem: None

                with patch('app.main.messagebox.askyesno', return_value=True), \
                        patch('app.main.subprocess.Popen') as iniciar:
                    app._iniciar_teste_carga()

                iniciar.assert_not_called()
                self.assertTrue(app._monitoramento_teste_carga_ativo)
                self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')

    def test_sensor_termico_ou_amostra_stale_interrompe_worker_sem_parar_sessao(self):
        class ProcessoFake:
            def __init__(self):
                self.encerrado = False

            def poll(self):
                return 0 if self.encerrado else None

            def terminate(self):
                self.encerrado = True

            def wait(self, timeout=None):
                return 0

        for sensor, amostra, motivo in (
            (_sensor_cpu_teste(distancia=10), _amostra(30, 40), '10 °C do TjMax'),
            (_sensor_cpu_teste(), _amostra(30, 40, time.monotonic() - 7), 'desatualizada'),
            (None, _amostra(30, 40), 'indisponível'),
        ):
            with self.subTest(motivo=motivo):
                processo = ProcessoFake()
                mensagens = []
                app = App.__new__(App)
                app._app_fechando = False
                app._monitoramento_teste_carga_ativo = True
                app.host_id = 'host-test'
                app.root = SimpleNamespace(after=lambda _ms, _callback: 'timer')
                app.processo_teste_carga = processo
                app._monitor_teste_carga_id = None
                app._limites_teste_carga = {'cpu': 85, 'ram': 85}
                app.btn_teste_carga = SimpleNamespace(
                    set_text=lambda _texto: None, set_enabled=lambda _enabled: None,
                )
                app.servidor = object()
                app.state_heartbeat = _heartbeat_teste()
                app.coletor = SimpleNamespace(ultima=lambda: amostra)
                app.sensor_cpu = sensor
                app._log = mensagens.append

                app._monitorar_teste_carga()

                self.assertTrue(processo.encerrado)
                self.assertTrue(app._monitoramento_teste_carga_ativo)
                self.assertIsNone(app.processo_teste_carga)
                self.assertTrue(any(motivo in mensagem for mensagem in mensagens))

    def test_botao_em_monitor_only_permite_nova_carga_sem_cancelar_timer(self):
        class BotaoFake:
            def __init__(self):
                self.texto = None

            def set_text(self, texto):
                self.texto = texto

            def set_enabled(self, _enabled):
                return None

        app = App.__new__(App)
        app._monitoramento_teste_carga_ativo = True
        app.processo_teste_carga = None
        app._monitor_teste_carga_id = 'timer'
        app.root = SimpleNamespace(after_cancel=Mock())
        app.btn_teste_carga = BotaoFake()
        app.servidor = object()
        app._app_fechando = False
        app._log = lambda _mensagem: None
        app._iniciar_teste_carga = Mock()

        app._alternar_teste_carga()

        self.assertTrue(app._monitoramento_teste_carga_ativo)
        app.root.after_cancel.assert_not_called()
        app._iniciar_teste_carga.assert_called_once_with()

    def test_parada_da_coleta_e_fechamento_terminam_sessao_e_worker(self):
        class ProcessoFake:
            def __init__(self):
                self.encerrado = False

            def poll(self):
                return 0 if self.encerrado else None

            def terminate(self):
                self.encerrado = True

            def wait(self, timeout=None):
                return 0

        class BotaoFake:
            def set_text(self, texto):
                self.texto = texto

            def set_enabled(self, _enabled):
                return None

        for motivo in ('parada_da_coleta', 'fechamento_do_painel'):
            with self.subTest(motivo=motivo):
                cancelados = []
                processo = ProcessoFake()
                app = App.__new__(App)
                app._monitoramento_teste_carga_ativo = True
                app.processo_teste_carga = processo
                app._monitor_teste_carga_id = 'timer'
                app._limites_teste_carga = {'cpu': 82, 'ram': 82}
                app.root = SimpleNamespace(after_cancel=cancelados.append)
                app.btn_teste_carga = BotaoFake()
                app.servidor = object()
                app._app_fechando = motivo == 'fechamento_do_painel'
                app._log = lambda _mensagem: None

                app._parar_teste_carga(motivo)

                self.assertFalse(app._monitoramento_teste_carga_ativo)
                self.assertTrue(processo.encerrado)
                self.assertIsNone(app.processo_teste_carga)
                self.assertEqual(cancelados, ['timer'])
        self.assertEqual(app.btn_teste_carga.texto, 'ESTRESSAR')

    def test_sessao_do_painel_usa_paths_proprios_e_restaura_ambiente(self):
        app = App.__new__(App)
        app.session_id = None
        app._env_sessao_original = None
        app.state_store = None

        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {
                'SENTINEL_DEBUG_LOG': os.path.join(pasta, 'logs', 'debug.txt'),
                'SENTINEL_OUTBOX_DB': os.path.join(pasta, 'base', 'outbox.sqlite3'),
                'SENTINEL_STATE_DB': os.path.join(pasta, 'base', 'state.sqlite3'),
            },
        ):
            original_outbox = os.environ['SENTINEL_OUTBOX_DB']
            original_state = os.environ['SENTINEL_STATE_DB']
            original_session = os.environ.get('SENTINEL_SESSION_ID')
            app._iniciar_nova_sessao()
            session_id = app.session_id
            self.assertEqual(os.environ['SENTINEL_SESSION_ID'], session_id)
            self.assertIn(session_id, os.environ['SENTINEL_OUTBOX_DB'])
            self.assertIn(session_id, os.environ['SENTINEL_STATE_DB'])

            app._finalizar_sessao('teste')

            self.assertEqual(os.environ['SENTINEL_OUTBOX_DB'], original_outbox)
            self.assertEqual(os.environ['SENTINEL_STATE_DB'], original_state)
            self.assertEqual(os.environ.get('SENTINEL_SESSION_ID'), original_session)
            self.assertTrue(
                os.path.isfile(
                    os.path.join(pasta, 'logs', 'sessoes', f'{session_id}.md')
                )
            )

    def test_lifecycle_inicia_e_para_heartbeat_tambem_em_falha_de_start(self):
        class BotaoFake:
            def set_enabled(self, _enabled):
                return None

        class ServicerFake:
            def ativar_amostras_diretas(self):
                return None

            def publicar_amostra_estado(self, _dados):
                return None

        for falhar_sensor in (False, True):
            with self.subTest(falhar_sensor=falhar_sensor):
                heartbeat = SimpleNamespace(
                    iniciar=Mock(), parar=Mock(),
                )
                app = App.__new__(App)
                app._app_fechando = False
                app._iniciando = True
                app._log = lambda _mensagem: None
                app._receber_alerta = lambda _alerta: None
                app.coletor = SimpleNamespace(
                    ao_amostra=None, iniciar=Mock(),
                )
                app.sensor_cpu = SimpleNamespace(
                    iniciar=Mock(
                        side_effect=RuntimeError('sensor startup falhou')
                        if falhar_sensor else None,
                    ),
                    parar=Mock(),
                )
                app.state_store = None
                app.state_heartbeat = None
                app.host_id = 'host-test'
                app._iniciar_consumidor = Mock()
                app._verificar_ollama_async = Mock()
                app._parar_consumidor = Mock()
                app._encerrar_rabbitmq = Mock()
                app._finalizar_sessao = Mock()
                app.btn_iniciar = BotaoFake()
                app.btn_parar = BotaoFake()
                app.btn_teste_carga = BotaoFake()
                app.pill_servidor = object()
                app._set_pill = Mock()

                with patch('app.main.ServidorMonitorizacao', return_value=ServicerFake()), \
                        patch('app.main.criar_servidor', return_value=object()), \
                        patch('app.main.StateHeartbeat', return_value=heartbeat) as criar_cache, \
                        patch('app.main.VigiaNovosProcessos') as criar_vigia, \
                        patch('app.main.parar_servidor') as parar_servidor:
                    app._continuar_inicio(
                        50051, True, 'RabbitMQ ativo', object(),
                    )

                criar_cache.assert_called_once()
                heartbeat.iniciar.assert_called_once_with()
                if falhar_sensor:
                    heartbeat.parar.assert_called_once_with()
                    parar_servidor.assert_called_once()
                    app.coletor.iniciar.assert_not_called()
                    criar_vigia.assert_not_called()
                else:
                    heartbeat.parar.assert_not_called()
                    app.coletor.iniciar.assert_called_once_with(porta=50051)
                    criar_vigia.assert_called_once()
                    criar_vigia.return_value.iniciar.assert_called_once_with()
                    app._parar_vigia_processos()
                    criar_vigia.return_value.parar.assert_called_once_with()
                    app._parar_state_heartbeat()
                    heartbeat.parar.assert_called_once_with()

    def test_state_store_e_criado_na_thread_de_preparacao(self):
        agendados = []
        store = object()
        app = App.__new__(App)
        app._app_fechando = False
        app._encerrar_rabbitmq = Mock()
        app.root = SimpleNamespace(
            after=lambda *args: agendados.append(args),
        )

        with patch('app.main.garantir_rabbitmq', return_value=(True, 'ativo')), \
                patch('app.main.StateStore', return_value=store) as criar_store:
            app._preparar_rabbitmq(50051)

        criar_store.assert_called_once_with()
        self.assertEqual(len(agendados), 1)
        self.assertEqual(agendados[0][1], app._continuar_inicio)
        self.assertEqual(agendados[0][5], store)

    def test_parar_espera_ultimo_evento_e_notificacao(self):
        class BotaoFake:
            def set_enabled(self, enabled):
                return None

        class ConsumidorFake:
            def poll(self):
                return None

        class OutboxFake:
            def quantidade_pendente(self):
                return 0

        servicer = SimpleNamespace(
            ultimo_evento_estado='evento-final',
            publicador=SimpleNamespace(outbox=OutboxFake()),
        )
        app = App.__new__(App)
        app.coletor = SimpleNamespace(parar=lambda: None, ao_amostra=None)
        app.servidor = SimpleNamespace(_sentinel_servicer=servicer)
        app._log = lambda _mensagem: None
        app.processo_consumer = ConsumidorFake()
        app.btn_iniciar = BotaoFake()
        app.btn_parar = BotaoFake()
        app.pill_servidor = object()
        app._set_pill = lambda *args: None
        app._parar_consumidor = lambda: None
        app._encerrar_rabbitmq = lambda: None
        app._finalizar_sessao = lambda _motivo: None
        app._iniciando = False
        app._monitoramento_teste_carga_ativo = True
        app.processo_teste_carga = None
        app._monitor_teste_carga_id = None
        heartbeat = SimpleNamespace(parar=Mock())
        app.state_heartbeat = heartbeat

        class StoreFake:
            def __init__(self):
                self.consultas = 0

            def evento_processado(self, event_id, timeout=10):
                self.consultas += 1
                return self.consultas >= 2

            def alertas_pendentes(self, timeout=10):
                return [] if self.consultas >= 2 else [{'alert_id': 'x'}]

        app.state_store = StoreFake()
        inicio = time.monotonic()
        with patch('app.main.parar_servidor'), \
                patch('app.main.TEMPO_DRENAGEM_SESSAO', 1.0):
            app._parar()

        self.assertGreaterEqual(app.state_store.consultas, 2)
        self.assertLess(time.monotonic() - inicio, 0.8)
        self.assertFalse(app._monitoramento_teste_carga_ativo)
        heartbeat.parar.assert_called_once_with()

    def test_parar_nao_espera_consumidor_se_outbox_esta_pendente(self):
        class BotaoFake:
            def set_enabled(self, enabled):
                return None

        class ConsumidorFake:
            def poll(self):
                return None

        class OutboxFake:
            def quantidade_pendente(self):
                return 1

        class StoreFake:
            def evento_processado(self, event_id, timeout=10):
                raise AssertionError('Não deve consultar drenagem com outbox pendente')

            def alertas_pendentes(self, timeout=10):
                raise AssertionError('Não deve consultar alertas com outbox pendente')

        servicer = SimpleNamespace(
            ultimo_evento_estado='evento-final',
            publicador=SimpleNamespace(outbox=OutboxFake()),
        )
        app = App.__new__(App)
        app.coletor = SimpleNamespace(parar=lambda: None, ao_amostra=None)
        app.servidor = SimpleNamespace(_sentinel_servicer=servicer)
        app._log = lambda _mensagem: None
        app.processo_consumer = ConsumidorFake()
        app.btn_iniciar = BotaoFake()
        app.btn_parar = BotaoFake()
        app.pill_servidor = object()
        app._set_pill = lambda *args: None
        app._parar_consumidor = lambda: None
        app._encerrar_rabbitmq = lambda: None
        app._finalizar_sessao = lambda _motivo: None
        app._iniciando = False
        app.state_store = StoreFake()

        with patch('app.main.parar_servidor'):
            app._parar()

    def test_parar_drena_servidor_antes_de_parar_rabbitmq(self):
        ordem = []

        class ColetorFake:
            def parar(self):
                ordem.append('coletor')

        class BotaoFake:
            def set_enabled(self, enabled):
                return None

        app = App.__new__(App)
        app.coletor = ColetorFake()
        app.servidor = object()
        app._rabbitmq_lock = threading.Lock()
        app._parar_rabbitmq_ao_encerrar = True
        app.processo_consumer = None
        app.pill_servidor = object()
        app._set_pill = lambda *args: None
        app._log = lambda mensagem: None
        app.btn_iniciar = BotaoFake()
        app.btn_parar = BotaoFake()

        def parar_grpc(servidor, grace):
            ordem.append('grpc-e-outbox')

        def parar_broker():
            ordem.append('rabbitmq')
            return True, 'parado'

        with patch('app.main.parar_servidor', side_effect=parar_grpc), \
                patch('app.main.parar_rabbitmq', side_effect=parar_broker):
            app._parar()

        self.assertEqual(ordem, ['coletor', 'grpc-e-outbox', 'rabbitmq'])
        self.assertFalse(app._parar_rabbitmq_ao_encerrar)

    def test_app_inicia_e_para_processo_consumidor(self):
        criados = []

        class ProcessoFake:
            pid = 1234
            stdout = None

            def __init__(self, **opcoes):
                self.opcoes = opcoes
                self.returncode = None
                criados.append(self)

            def poll(self):
                return self.returncode

            def terminate(self):
                self.returncode = 0

            def wait(self, timeout=None):
                return self.returncode

        app = App.__new__(App)
        app.processo_consumer = None
        app._log = lambda mensagem: None
        with patch('app.main.subprocess.Popen', ProcessoFake):
            app._iniciar_consumidor(50123)
            self.assertEqual(app.processo_consumer.pid, 1234)
            self.assertEqual(
                criados[0].opcoes['env']['GRPC_TARGET'], '127.0.0.1:50123'
            )
            app._parar_consumidor()

        self.assertEqual(criados[0].returncode, 0)
        self.assertIsNone(app.processo_consumer)


class ProcessoFake:
    def __init__(self, pid, nome, exe, criado, ppid=1):
        self.pid = pid
        self.nome = nome
        self.caminho = exe
        self.criado = criado
        self._ppid = ppid
        self.filhos = []

    def oneshot(self):
        return nullcontext()

    def name(self):
        return self.nome

    def exe(self):
        return self.caminho

    def create_time(self):
        return self.criado

    def ppid(self):
        return self._ppid

    def children(self, recursive=False):
        return self.filhos


class ProcessActionSafetyTests(unittest.TestCase):
    def test_bloqueia_encerrar_o_proprio_processo(self):
        status, _ = terminar_processo(os.getpid(), 1.0, 'python.exe')
        self.assertEqual(status, 'BLOQUEADO')

    def test_nao_encerra_pid_reutilizado(self):
        processo = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 2000.0)
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=processo):
            status, _ = terminar_processo(4321, 1000.0, 'game.exe')

        self.assertEqual(status, 'BLOQUEADO')

    def test_agrupa_mesmo_caminho_mais_filhos_e_killa_todas_as_raizes(self):
        raiz_a = ProcessoFake(4321, 'slowroads.exe', r'C:\Games\SlowRoads.exe', 1000.0)
        filho_a = ProcessoFake(4322, 'worker.exe', r'C:\Games\worker.exe', 1001.0, 4321)
        neto_a = ProcessoFake(4323, 'renderer.exe', r'C:\Games\renderer.exe', 1002.0, 4322)
        raiz_b = ProcessoFake(4331, 'slowroads.exe', r'c:\games\slowroads.exe', 1003.0)
        filho_b = ProcessoFake(4332, 'worker.exe', r'C:\Games\worker.exe', 1004.0, 4331)
        outro_diretorio = ProcessoFake(
            4400, 'slowroads.exe', r'C:\Other\slowroads.exe', 1005.0,
        )
        raiz_a.filhos = [filho_a, neto_a]
        raiz_b.filhos = [filho_b]
        processos = [raiz_a, filho_a, neto_a, raiz_b, filho_b, outro_diretorio]
        por_pid = {processo.pid: processo for processo in processos}
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', side_effect=por_pid.__getitem__), \
                patch('app.processos.psutil.process_iter', return_value=processos), \
                patch(
                    'app.processos.subprocess.run',
                    return_value=SimpleNamespace(returncode=0, stdout='', stderr=''),
                ) as taskkill, patch(
                    'app.processos.psutil.wait_procs',
                    side_effect=lambda processos, timeout: (processos, []),
                ):
            status, mensagem, grupo = preparar_grupo_processo(
                4321, 1000.0, 'slowroads.exe',
            )
            self.assertEqual(status, 'OK')
            self.assertEqual(
                {membro['pid'] for membro in grupo['processes']},
                {4321, 4322, 4323, 4331, 4332},
            )
            status, mensagem = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'ENCERRADO')
        self.assertEqual(
            [chamada.args[0][-1] for chamada in taskkill.call_args_list],
            ['4321', '4331'],
        )

    def test_ppid_reutilizado_nao_classifica_processo_antigo_como_filho(self):
        raiz = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        filho_antigo = ProcessoFake(
            4322, 'other.exe', r'C:\Other\other.exe', 999.995, 4321,
        )
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=raiz), \
                patch(
                    'app.processos.psutil.process_iter',
                    return_value=[raiz, filho_antigo],
                ), patch('app.processos.subprocess.run') as taskkill:
            status, _, _ = preparar_grupo_processo(4321, 1000.0, 'game.exe')

        self.assertEqual(status, 'FALHA')
        taskkill.assert_not_called()

    def test_nova_instancia_apos_confirmacao_exige_reconfirmar_grupo(self):
        raiz = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        nova_raiz = ProcessoFake(4322, 'game.exe', r'C:\Games\game.exe', 1001.0)
        processos = [raiz]
        por_pid = {raiz.pid: raiz, nova_raiz.pid: nova_raiz}
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', side_effect=por_pid.__getitem__), \
                patch('app.processos.psutil.process_iter', side_effect=lambda: processos), \
                patch('app.processos.subprocess.run') as taskkill:
            status, _, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            processos.append(nova_raiz)
            status, mensagem = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'GRUPO_ALTERADO')
        self.assertIn('revise a lista atualizada', mensagem)
        self.assertEqual({membro['pid'] for membro in grupo['processes']}, {4321, 4322})
        taskkill.assert_not_called()

    def test_novo_descendente_antes_do_kill_exige_reconfirmacao(self):
        raiz = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        filho = ProcessoFake(4322, 'worker.exe', r'C:\Games\worker.exe', 1001.0, 4321)
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=raiz), \
                patch('app.processos.psutil.process_iter', return_value=[raiz]), \
                patch('app.processos.subprocess.run') as taskkill:
            status, _, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            raiz.filhos = [filho]
            status, mensagem = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'GRUPO_ALTERADO')
        self.assertIn("'pid': 4322", str(grupo['processes']))
        self.assertIn('revis', mensagem)
        taskkill.assert_not_called()

    def test_descendente_que_some_nao_esconde_protegido_seguinte(self):
        class ProcessoSumido:
            pid = 4322

            def oneshot(self):
                raise psutil.NoSuchProcess(self.pid)

        raiz = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        protegido = ProcessoFake(
            4323, 'ollama.exe', r'C:\Ollama\ollama.exe', 1002.0, 4321,
        )
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=raiz), \
                patch('app.processos.psutil.process_iter', return_value=[raiz]), \
                patch('app.processos.subprocess.run') as taskkill:
            status, _, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            raiz.filhos = [ProcessoSumido(), protegido]
            status, mensagem = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'BLOQUEADO')
        self.assertIn('ollama.exe', mensagem)
        taskkill.assert_not_called()

    def test_revalida_identidade_imediatamente_antes_de_taskkill(self):
        processo = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        processos = [processo]
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=processo), \
                patch('app.processos.psutil.process_iter', return_value=processos), \
                patch('app.processos.subprocess.run') as taskkill:
            status, _, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            processo.criado = 2000.0
            status, _ = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'BLOQUEADO')
        taskkill.assert_not_called()

    def test_taskkill_com_sobreviventes_nao_reporta_sucesso(self):
        processo = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=processo), \
                patch('app.processos.psutil.process_iter', return_value=[processo]), \
                patch(
                    'app.processos.subprocess.run',
                    return_value=SimpleNamespace(
                        returncode=1, stdout='', stderr='access denied',
                    ),
                ), patch(
                    'app.processos.psutil.wait_procs',
                    return_value=([], [processo]),
                ):
            status, _, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            status, mensagem = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'FALHA')
        self.assertIn('access denied', mensagem)

    def test_pids_reutilizados_em_raizes_diferentes_nao_ocultam_abate_parcial(self):
        raiz_a = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        raiz_b = ProcessoFake(4322, 'game.exe', r'C:\Games\game.exe', 1001.0)
        processos = [raiz_a, raiz_b]
        por_pid = {4321: raiz_a, 4322: raiz_b}

        def taskkill(args, **_opcoes):
            raiz_b.criado = 2000.0
            return SimpleNamespace(returncode=0, stdout='', stderr='')

        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', side_effect=por_pid.__getitem__), \
                patch('app.processos.psutil.process_iter', return_value=processos), \
                patch('app.processos.subprocess.run', side_effect=taskkill) as executar, \
                patch(
                    'app.processos.psutil.wait_procs',
                    return_value=([], [raiz_b]),
                ):
            status, mensagem, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            status, mensagem = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'FALHA')
        self.assertEqual(executar.call_count, 1)
        self.assertIn('4322', mensagem)

    def test_identidade_alterada_na_segunda_raiz_nao_vira_sucesso(self):
        raiz_a = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        raiz_b = ProcessoFake(4322, 'game.exe', r'C:\Games\game.exe', 1001.0)
        processos = [raiz_a, raiz_b]
        por_pid = {4321: raiz_a, 4322: raiz_b}

        def taskkill(args, **_opcoes):
            raiz_b.criado = 2000.0
            return SimpleNamespace(returncode=0, stdout='', stderr='')

        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', side_effect=por_pid.__getitem__), \
                patch('app.processos.psutil.process_iter', return_value=processos), \
                patch('app.processos.subprocess.run', side_effect=taskkill) as executar, \
                patch(
                    'app.processos.psutil.wait_procs',
                    side_effect=lambda vivos, timeout: (vivos, []),
                ):
            _, _, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            status, mensagem = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'FALHA')
        self.assertEqual(executar.call_count, 1)
        self.assertIn('identidade', mensagem)

    def test_timeout_de_taskkill_nao_reporta_sucesso(self):
        processo = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=processo), \
                patch('app.processos.psutil.process_iter', return_value=[processo]), \
                patch(
                    'app.processos.subprocess.run',
                    side_effect=subprocess.TimeoutExpired('taskkill', 10),
                ), patch(
                    'app.processos.psutil.wait_procs',
                    return_value=([], [processo]),
                ):
            status, _, grupo = preparar_grupo_processo(4321, 1000.0, 'game.exe')
            status, _ = terminar_grupo_processo(grupo)

        self.assertEqual(status, 'FALHA')

    def test_bloqueia_arvore_que_inclui_processo_protegido(self):
        raiz = ProcessoFake(4321, 'launcher.exe', r'C:\Games\launcher.exe', 1000.0)
        filho = ProcessoFake(4322, 'ollama.exe', r'C:\Ollama\ollama.exe', 1001.0, 4321)
        raiz.filhos = [filho]
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=raiz), \
                patch('app.processos.psutil.process_iter', return_value=[raiz, filho]), \
                patch('app.processos.subprocess.run') as taskkill:
            status, _, _ = preparar_grupo_processo(4321, 1000.0, 'launcher.exe')

        self.assertEqual(status, 'BLOQUEADO')
        taskkill.assert_not_called()

    def test_bloqueia_grupo_que_inclui_processo_do_proprio_app(self):
        raiz = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        app_filho = ProcessoFake(4322, 'cyber-sentinel.exe', r'C:\App\cyber-sentinel.exe', 1001.0, 4321)
        raiz.filhos = [app_filho]
        with patch('app.processos._pids_do_aplicativo', return_value={4322}), \
                patch('app.processos.psutil.Process', return_value=raiz), \
                patch('app.processos.psutil.process_iter', return_value=[raiz, app_filho]), \
                patch('app.processos.subprocess.run') as taskkill:
            status, _, _ = preparar_grupo_processo(4321, 1000.0, 'game.exe')

        self.assertEqual(status, 'BLOQUEADO')
        taskkill.assert_not_called()

    def test_caminho_desconhecido_com_mesmo_nome_falha_fechado(self):
        raiz = ProcessoFake(4321, 'game.exe', r'C:\Games\game.exe', 1000.0)
        outro = ProcessoFake(4322, 'game.exe', None, 1001.0)
        with patch('app.processos._pids_do_aplicativo', return_value=set()), \
                patch('app.processos.psutil.Process', return_value=raiz), \
                patch('app.processos.psutil.process_iter', return_value=[raiz, outro]), \
                patch('app.processos.subprocess.run') as taskkill:
            status, _, _ = preparar_grupo_processo(4321, 1000.0, 'game.exe')

        self.assertEqual(status, 'FALHA')
        taskkill.assert_not_called()

    def test_falha_ao_validar_arvore_do_app_bloqueia_encerramento(self):
        with patch(
            'app.processos._pids_do_aplicativo',
            side_effect=psutil.AccessDenied(pid=4321),
        ), patch('app.processos.psutil.Process') as criar_processo:
            status, _, _ = preparar_grupo_processo(4321, 1000.0, 'game.exe')

        self.assertEqual(status, 'FALHA')
        criar_processo.assert_not_called()

    def test_sino_recebe_alerta_e_nao_duplica_id(self):
        class SinoFake:
            def __init__(self):
                self.quantidade = 0

            def set_quantidade(self, quantidade):
                self.quantidade = quantidade

        class RootFake:
            def after(self, intervalo, callback):
                return None

        app = App.__new__(App)
        app.fila_alertas = queue.Queue()
        app.notificacoes = []
        app._alertas_ids = set()
        app.sino_notificacoes = SinoFake()
        app.historico_sessao = HistoricoSessao()
        app._janela_notificacoes = None
        app._historico_acoes = None
        app.root = RootFake()
        toasts = []
        app._mostrar_toast = toasts.append
        app._renderizar_notificacoes = lambda: None
        alerta = {
            'alert_id': 'alerta-ui-1',
            'level': 'CRITICAL',
            'host_id': 'host-test',
            'source': 'maquina_estados',
            'message': 'Temperatura crítica da GPU',
            'received_at': '2026-11-02T12:00:00Z',
        }
        app._receber_alerta(alerta)
        app._receber_alerta(alerta)
        app._atualizar_alertas()

        self.assertEqual(len(app.notificacoes), 1)
        self.assertEqual(app.sino_notificacoes.quantidade, 1)
        self.assertEqual(len(toasts), 1)
        app.historico_sessao.fechar()


class ConsumerTests(unittest.TestCase):
    def test_json_valido_sem_objeto_vai_para_dlq(self):
        class Canal:
            def __init__(self):
                self.nacks = []

            def basic_nack(self, delivery_tag, requeue):
                self.nacks.append((delivery_tag, requeue))

        canal = Canal()
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {'SENTINEL_DEBUG_LOG': os.path.join(pasta, 'debug.txt')},
            clear=True,
        ):
            for tag, corpo in ((10, b'null'), (11, b'[]')):
                _processar_mensagem(
                    SimpleNamespace(),
                    canal,
                    SimpleNamespace(delivery_tag=tag),
                    None,
                    corpo,
                )

        self.assertEqual(canal.nacks, [(10, False), (11, False)])

    def test_consumidor_reconhece_pai_encerrado(self):
        with patch('consumer.main.psutil.pid_exists', return_value=False):
            self.assertFalse(consumer_main._pai_ativo(1234))
        with patch('consumer.main.psutil.pid_exists', return_value=True):
            self.assertTrue(consumer_main._pai_ativo(1234))

    def test_ignora_evento_de_analise_marcado_como_nao_relevante(self):
        class Canal:
            def __init__(self):
                self.acks = []

            def basic_ack(self, delivery_tag):
                self.acks.append(delivery_tag)

        evento = _evento('analise')
        evento['state_relevant'] = False
        canal = Canal()
        store = SimpleNamespace(
            processar=lambda _: self.fail('Análise não deve alterar o estado')
        )
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {'SENTINEL_DEBUG_LOG': os.path.join(pasta, 'debug.txt')},
        ):
            _processar_mensagem(
                store, canal, SimpleNamespace(delivery_tag=8), None,
                json.dumps(evento).encode('utf-8'),
            )

        self.assertEqual(canal.acks, [8])

    def test_descarta_evento_de_sessao_anterior(self):
        class Canal:
            def __init__(self):
                self.acks = []
                self.nacks = []

            def basic_ack(self, delivery_tag):
                self.acks.append(delivery_tag)

            def basic_nack(self, delivery_tag, requeue):
                self.nacks.append((delivery_tag, requeue))

        evento = _evento('sessao-antiga')
        evento['session_id'] = 'sessao-anterior'
        canal = Canal()
        store = SimpleNamespace(
            processar=lambda _: self.fail('Evento antigo não deve ser processado')
        )
        with tempfile.TemporaryDirectory() as pasta, patch.dict(
            os.environ,
            {
                'SENTINEL_SESSION_ID': 'sessao-atual',
                'SENTINEL_DEBUG_LOG': os.path.join(pasta, 'debug.txt'),
            },
        ):
            _processar_mensagem(
                store, canal, SimpleNamespace(delivery_tag=7), None,
                json.dumps(evento).encode('utf-8'),
            )

        self.assertEqual(canal.acks, [7])
        self.assertEqual(canal.nacks, [])

    def test_ack_apos_persistir_e_nack_de_evento_invalido(self):
        class Canal:
            def __init__(self):
                self.acks = []
                self.nacks = []

            def basic_ack(self, delivery_tag):
                self.acks.append(delivery_tag)

            def basic_nack(self, delivery_tag, requeue):
                self.nacks.append((delivery_tag, requeue))

        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(os.path.join(pasta, 'states.sqlite3'))
            canal = Canal()
            for indice in range(2):
                evento = _evento(f'consumer-{indice}', cpu=90)
                _processar_mensagem(
                    store,
                    canal,
                    SimpleNamespace(delivery_tag=indice),
                    None,
                    json.dumps(evento).encode('utf-8'),
                )

            _processar_mensagem(
                store,
                canal,
                SimpleNamespace(delivery_tag=3),
                None,
                b'{invalido',
            )

            self.assertEqual(canal.acks, [0, 1])
            self.assertEqual(canal.nacks, [(3, False)])
            self.assertEqual(len(store.listar_transicoes()), 1)

    def test_transicao_pendente_vira_send_alert_e_so_entao_e_marcada(self):
        class CanalFake:
            def close(self):
                return None

        enviados = []
        encerrar = threading.Event()

        class StubFake:
            def __init__(self, canal):
                return None

            def SendAlert(self, pedido, timeout):
                enviados.append(pedido)
                encerrar.set()
                return pb.AlertAck(accepted=True, alert_id=pedido.alert_id)

        with tempfile.TemporaryDirectory() as pasta:
            store = StateStore(os.path.join(pasta, 'states.sqlite3'))
            for indice in range(2):
                evento = _evento(f'critical-{indice}', cpu=95)
                evento['processes'] = [{
                    'pid': 4321,
                    'name': 'game.exe',
                    'create_time': 1234.5,
                    'cpu_percent': 8,
                    'ram_percent': 10,
                    'rss_bytes': 400000000,
                }]
                store.processar(evento)

            with patch('consumer.main.grpc.insecure_channel', return_value=CanalFake()), \
                    patch('consumer.main.pb2_grpc.SystemMonitorStub', StubFake):
                consumer_main._loop_notificacoes(store, encerrar)

            self.assertEqual(len(enviados), 1)
            self.assertEqual(enviados[0].level, 'CRITICAL')
            self.assertEqual(enviados[0].alert_id, 'critical-1')
            self.assertTrue(enviados[0].HasField('process'))
            self.assertEqual(enviados[0].process.pid, 4321)
            self.assertEqual(enviados[0].host_id, 'host-test')
            self.assertEqual(store.alertas_pendentes(), [])


class PublisherTests(unittest.TestCase):
    def test_publica_com_confirmacao_e_remove_do_outbox(self):
        publicado = threading.Event()
        mensagens = []

        class Canal:
            def exchange_declare(self, **kwargs):
                return None

            def queue_declare(self, **kwargs):
                return None

            def queue_bind(self, **kwargs):
                return None

            def confirm_delivery(self):
                return None

            def basic_publish(self, **kwargs):
                mensagens.append(kwargs)
                publicado.set()
                return True

        class Conexao:
            def __init__(self, parametros):
                self.is_open = True
                self._canal = Canal()

            def channel(self):
                return self._canal

            def close(self):
                self.is_open = False

        with tempfile.TemporaryDirectory() as pasta:
            outbox = OutboxSQLite(os.path.join(pasta, 'outbox.sqlite3'))
            publisher = PublicadorRabbitMQ(outbox, 'amqp://guest:guest@localhost:5672/%2F')
            try:
                with patch('server.rabbit_publisher.pika.BlockingConnection', Conexao):
                    publisher.publicar(_evento('publish-test'))
                    self.assertTrue(publicado.wait(3))
                    limite = time.monotonic() + 2
                    while outbox.quantidade_pendente() and time.monotonic() < limite:
                        time.sleep(0.02)
            finally:
                publisher.fechar(timeout=1)

            self.assertEqual(outbox.quantidade_pendente(), 0)
            self.assertEqual(len(mensagens), 1)
            self.assertTrue(mensagens[0]['mandatory'])
            self.assertEqual(mensagens[0]['properties'].message_id, 'publish-test')
            self.assertEqual(
                json.loads(mensagens[0]['body'])['event_id'], 'publish-test'
            )


if __name__ == '__main__':
    unittest.main()
