import math
import os
import sys
import threading
import time
from dataclasses import dataclass


INTERVALO_LEITURA = 0.5
IDADE_MAXIMA_LEITURA = 1.5
INTERVALO_WATCHDOG = 0.2


@dataclass(frozen=True)
class LeituraTemperaturaCPU:
    temperatura_c: float
    distancia_tjmax_c: float
    atualizado_em: float


def _nome_enum(valor):
    return str(valor).rsplit('.', 1)[-1].casefold()


def extrair_temperaturas(sensores):
    temperaturas = []
    distancias_tjmax = []
    for sensor in sensores:
        if _nome_enum(sensor.SensorType) != 'temperature':
            continue
        try:
            valor = float(sensor.Value)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(valor):
            continue
        nome = str(sensor.Name).casefold()
        if 'distance to tjmax' in nome:
            if -20 <= valor <= 150:
                distancias_tjmax.append(valor)
        elif any(chave in nome for chave in ('cpu', 'package', 'core', 'tdie', 'tctl')):
            if 0 <= valor <= 150:
                temperaturas.append(valor)
    if not temperaturas or not distancias_tjmax:
        return None
    return max(temperaturas), min(distancias_tjmax)


def caminho_lhm():
    raiz = getattr(sys, '_MEIPASS', None) or os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))
    )
    return os.path.join(raiz, 'vendor', 'lhm')


class _LeitorLibreHardwareMonitor:
    def __init__(self, diretorio=None):
        if os.name != 'nt':
            raise OSError('O sensor de CPU está disponível somente no Windows.')
        diretorio = diretorio or caminho_lhm()
        assembly = os.path.join(diretorio, 'LibreHardwareMonitorLib.dll')
        if not os.path.isfile(assembly):
            raise FileNotFoundError(assembly)

        from pythonnet import load

        load('netfx')
        if diretorio not in sys.path:
            sys.path.insert(0, diretorio)
        import clr

        clr.AddReference(assembly)
        from LibreHardwareMonitor.Hardware import Computer

        self.computer = Computer()
        self.computer.IsCpuEnabled = True
        self.computer.Open()
        self.diagnostico = None

    def ler(self):
        sensores = []
        cpu_enumerada = False
        for hardware in self.computer.Hardware:
            if _nome_enum(hardware.HardwareType) != 'cpu':
                continue
            cpu_enumerada = True
            pendentes = [hardware]
            while pendentes:
                atual = pendentes.pop()
                atual.Update()
                sensores.extend(atual.Sensors)
                pendentes.extend(atual.SubHardware)
        leitura = extrair_temperaturas(sensores)
        self.diagnostico = (
            'O LibreHardwareMonitor enumerou a CPU, mas não obteve uma leitura '
            'válida de temperatura e/ou Distance to TjMax (valor ausente, nulo '
            'ou fora da faixa). Possíveis causas incluem limitações de driver, '
            'firmware ou permissões; a causa não foi confirmada. A proteção '
            'térmica permanece fail-closed.'
            if cpu_enumerada and leitura is None else None
        )
        return leitura

    def fechar(self):
        self.computer.Close()


class SensorCPU:
    def __init__(
        self, leitor_factory=None, relogio=None, intervalo=INTERVALO_LEITURA,
        thread_factory=None, intervalo_watchdog=INTERVALO_WATCHDOG,
    ):
        self._leitor_factory = leitor_factory or _LeitorLibreHardwareMonitor
        self._relogio = relogio or time.monotonic
        self.intervalo = intervalo
        self.intervalo_watchdog = intervalo_watchdog
        self._thread_factory = thread_factory or threading.Thread
        self._parar = threading.Event()
        self._parar_watchdog = threading.Event()
        self._lock = threading.Lock()
        self._worker_lock = threading.Lock()
        self._leitura = None
        self._erro = None
        self._thread = None
        self._watchdog_thread = None
        self._worker = None
        self._parada_solicitada = False
        self._motivo_parada_worker = None

    def iniciar(self):
        if self._thread is None or not self._thread.is_alive():
            self._parar.clear()
            with self._lock:
                self._leitura = None
                self._erro = None
            self._thread = self._thread_factory(
                target=self._ler, name='sensor-temperatura-cpu', daemon=True,
            )
            self._thread.start()
        with self._worker_lock:
            worker_vivo = self._worker is not None
            if worker_vivo:
                self._parada_solicitada = False
            else:
                self._parar_watchdog.clear()
        self._iniciar_watchdog()

    def _iniciar_watchdog(self):
        if self._watchdog_thread is not None and self._watchdog_thread.is_alive():
            return
        with self._worker_lock:
            if self._worker is None:
                self._parar_watchdog.clear()
        self._watchdog_thread = self._thread_factory(
            target=self._vigiar, name='sensor-cpu-watchdog', daemon=True,
        )
        self._watchdog_thread.start()

    def vigiar_worker(self, processo):
        with self._worker_lock:
            self._worker = processo
            self._parada_solicitada = False
            self._motivo_parada_worker = None
        self._iniciar_watchdog()

    @property
    def motivo_parada_worker(self):
        with self._worker_lock:
            return self._motivo_parada_worker

    def _vigiar(self):
        while not self._parar_watchdog.is_set():
            self._watchdog_uma_vez()
            self._parar_watchdog.wait(self.intervalo_watchdog)

    def _watchdog_uma_vez(self):
        with self._worker_lock:
            processo = self._worker
            parada_solicitada = self._parada_solicitada
        if processo is None:
            return

        try:
            vivo = processo.poll() is None
        except Exception:
            vivo = True
            motivo = 'falha_verificar_worker'
        else:
            motivo = None
        if not vivo:
            self._worker_terminado(processo)
            return

        if motivo is None and parada_solicitada:
            motivo = 'encerramento_solicitado'
        if motivo is None:
            leitura = self.ultima()
            if leitura is None:
                motivo = 'sensor_cpu_indisponivel'
            elif leitura.distancia_tjmax_c <= 10:
                motivo = 'limite_termico_cpu'
        if motivo is None:
            return

        with self._worker_lock:
            if self._worker is processo and self._motivo_parada_worker is None:
                self._motivo_parada_worker = motivo
        self._encerrar_worker(processo)

    @staticmethod
    def _encerrar_worker(processo):
        try:
            processo.terminate()
        except Exception:
            pass
        try:
            vivo = processo.poll() is None
        except Exception:
            vivo = True
        if vivo:
            try:
                processo.kill()
            except Exception:
                pass

    def _worker_terminado(self, processo):
        with self._worker_lock:
            if self._worker is not processo:
                return
            self._worker = None
            parar_sensor = self._parada_solicitada
            self._parada_solicitada = False
        if parar_sensor:
            self._parar.set()
            self._parar_watchdog.set()

    def _ler(self):
        leitor = None
        try:
            leitor = self._leitor_factory()
            while not self._parar.is_set():
                valores = leitor.ler()
                if valores is None:
                    self._publicar(None, None)
                    with self._lock:
                        self._erro = getattr(leitor, 'diagnostico', None)
                else:
                    self._publicar(*valores)
                    with self._lock:
                        self._erro = None
                self._parar.wait(self.intervalo)
        except Exception as erro:
            with self._lock:
                self._erro = str(erro)
                self._leitura = None
        finally:
            if leitor is not None:
                try:
                    leitor.fechar()
                except Exception:
                    pass

    def _publicar(self, temperatura_c, distancia_tjmax_c):
        leitura = None
        try:
            temperatura_c = float(temperatura_c)
            distancia_tjmax_c = float(distancia_tjmax_c)
            if (
                math.isfinite(temperatura_c)
                and math.isfinite(distancia_tjmax_c)
                and 0 <= temperatura_c <= 150
                and -20 <= distancia_tjmax_c <= 150
            ):
                leitura = LeituraTemperaturaCPU(
                    temperatura_c, distancia_tjmax_c, self._relogio(),
                )
        except (TypeError, ValueError):
            pass
        with self._lock:
            self._leitura = leitura

    def ultima(self, idade_maxima=IDADE_MAXIMA_LEITURA):
        with self._lock:
            leitura = self._leitura
        if leitura is None:
            return None
        idade = self._relogio() - leitura.atualizado_em
        return leitura if 0 <= idade <= idade_maxima else None

    @property
    def erro(self):
        with self._lock:
            return self._erro

    def parar(self, timeout=1.0):
        with self._worker_lock:
            processo = self._worker
            try:
                worker_vivo = processo is not None and processo.poll() is None
            except Exception:
                worker_vivo = True
            if not worker_vivo:
                self._worker = None
            self._parada_solicitada = worker_vivo
        if worker_vivo:
            self._watchdog_uma_vez()
            return
        self._parar.set()
        self._parar_watchdog.set()
        for thread in (self._thread, self._watchdog_thread):
            if (
                thread is not None
                and thread.is_alive()
                and thread is not threading.current_thread()
            ):
                thread.join(timeout=timeout)
