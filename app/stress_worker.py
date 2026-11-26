import hashlib
import math
import sys
import threading
import time

import psutil


RAM_MAXIMA = 4 * 1024 * 1024 * 1024
RAM_FRACAO_MAXIMA = 0.25
RAM_RESERVA_MINIMA = 768 * 1024 * 1024
RAM_FRACAO_RESERVA = 0.10
RAM_CUSHION = 128 * 1024 * 1024
RAM_MINIMA = 32 * 1024 * 1024
RAM_BLOCO = 8 * 1024 * 1024
RAM_PAGINA = 4096
RAM_FRACAO_MARGEM = 0.005
RAM_INTERVALO = 0.25
CPU_INTERVALO = 1.0
CPU_RAMPA = 0.02
CPU_SEGURANCA = 98.0
RAM_SEGURANCA = 97.0
CPU_CICLO = 0.1
CPU_DADOS = b'\0' * (2 * 1024 * 1024)

SAIDA_CONCLUIDA = 0
SAIDA_FALHA = 1
SAIDA_ARGUMENTOS_INVALIDOS = 2
SAIDA_PAI_ENCERRADO = 3
SAIDA_LIMITE_CPU = 4
SAIDA_LIMITE_RAM = 5
SAIDA_RESERVA_RAM = 6
SAIDA_FALHA_ALOCACAO = 7
SAIDA_IDENTIDADE_PAI = 8
SAIDA_FALHA_PRIORIDADE = 9
SAIDA_FALHA_LEITURA = 10

MENSAGENS_SAIDA = {
    SAIDA_CONCLUIDA: 'encerrado normalmente (código 0)',
    SAIDA_FALHA: 'interrompido por falha inesperada no worker (código 1)',
    SAIDA_ARGUMENTOS_INVALIDOS: 'parâmetros inválidos ou política de baixa prioridade indisponível (código 2)',
    SAIDA_PAI_ENCERRADO: 'interrompido porque o processo do painel encerrou (código 3)',
    SAIDA_LIMITE_CPU: 'interrompido ao atingir o teto de segurança de CPU (código 4)',
    SAIDA_LIMITE_RAM: 'interrompido ao atingir o teto de segurança de RAM (código 5)',
    SAIDA_RESERVA_RAM: 'interrompido para preservar a reserva e o cushion de RAM (código 6)',
    SAIDA_FALHA_ALOCACAO: 'interrompido por falha ao reservar memória (código 7)',
    SAIDA_IDENTIDADE_PAI: 'interrompido: não foi possível validar a identidade do processo do painel (código 8)',
    SAIDA_FALHA_PRIORIDADE: 'falha ao definir baixa prioridade do worker (código 9)',
    SAIDA_FALHA_LEITURA: 'interrompido por falha ao ler CPU ou RAM (código 10)',
}


def calcular_limite_ram(total, disponivel, atual_percent=0, limite_percent=100):
    reserva = max(RAM_RESERVA_MINIMA, int(total * RAM_FRACAO_RESERVA))
    seguro = max(0, disponivel - reserva - RAM_CUSHION)
    gap = max(0.0, min(100.0, limite_percent) - max(0.0, atual_percent))
    necessario = math.ceil(total * gap / 100)
    margem = max(RAM_BLOCO, math.ceil(total * RAM_FRACAO_MARGEM))
    limite = min(
        RAM_MAXIMA, int(total * RAM_FRACAO_MAXIMA), seguro,
        necessario + margem if necessario else 0,
    )
    alcancavel = limite >= necessario
    return (limite if limite >= RAM_MINIMA else 0), reserva, alcancavel


def proxima_carga_cpu(carga, cpu_atual, limite):
    if cpu_atual >= limite:
        return carga
    return min(1.0, carga + CPU_RAMPA)


def _validar_pai(pid, create_time):
    try:
        processo = psutil.Process(pid)
        return True if abs(processo.create_time() - create_time) <= 0.01 else None
    except psutil.NoSuchProcess:
        return False
    except (psutil.Error, OSError):
        return None


def _executar_carga_cpu(parar, lock, carga, ciclo, dados):
    digest = None
    while not parar.is_set():
        inicio = time.perf_counter()
        with lock:
            duty = carga[0]
        fim_ativo = inicio + ciclo * duty
        while not parar.is_set() and time.perf_counter() < fim_ativo:
            digest = hashlib.sha256(dados).digest()
        pausa = max(0.0, inicio + ciclo - time.perf_counter())
        if pausa:
            parar.wait(pausa)


def executar(argumentos, *, thread_factory=None, allocator=None):
    try:
        pid_pai = int(argumentos[0])
        create_time_pai = float(argumentos[1])
        limite_ram = int(argumentos[2])
        reserva_ram = int(argumentos[3])
        limite_cpu = float(argumentos[4])
        limite_ram_percent = float(argumentos[5])
        ram_alcancavel = bool(int(argumentos[6])) if len(argumentos) > 6 else True
    except (IndexError, TypeError, ValueError):
        return SAIDA_ARGUMENTOS_INVALIDOS

    prioridade = getattr(psutil, 'BELOW_NORMAL_PRIORITY_CLASS', None)
    if (
        prioridade is None
        or pid_pai <= 0
        or not math.isfinite(create_time_pai)
        or create_time_pai < 0
        or not RAM_MINIMA <= limite_ram <= RAM_MAXIMA
        or reserva_ram < RAM_RESERVA_MINIMA
        or not 0 < limite_cpu <= 100
        or not 0 < limite_ram_percent <= 100
    ):
        return SAIDA_ARGUMENTOS_INVALIDOS
    try:
        psutil.Process().nice(prioridade)
    except (psutil.Error, OSError):
        return SAIDA_FALHA_PRIORIDADE

    estado_pai = _validar_pai(pid_pai, create_time_pai)
    if estado_pai is False:
        return SAIDA_PAI_ENCERRADO
    if estado_pai is None:
        return SAIDA_IDENTIDADE_PAI

    parar = threading.Event()
    lock = threading.Lock()
    carga = [0.0]
    threads = []
    memoria = []
    memoria_alocada = 0
    alocar = allocator or bytearray
    criar_thread = thread_factory or threading.Thread
    cpu_count = max(1, psutil.cpu_count(logical=True) or 1)
    limite_cpu_seguranca = min(100.0, max(CPU_SEGURANCA, limite_cpu + 5.0))
    limite_ram_seguranca = min(100.0, max(RAM_SEGURANCA, limite_ram_percent + 3.0))
    inicio = time.monotonic()
    proxima_cpu = inicio + CPU_INTERVALO
    proxima_ram = inicio

    try:
        psutil.cpu_percent(interval=None)
        threads = [
            criar_thread(
                target=_executar_carga_cpu,
                args=(parar, lock, carga, CPU_CICLO, CPU_DADOS),
                name=f'stress-cpu-{indice}',
                daemon=True,
            )
            for indice in range(cpu_count)
        ]
        for thread in threads:
            thread.start()

        while True:
            estado_pai = _validar_pai(pid_pai, create_time_pai)
            if estado_pai is False:
                return SAIDA_PAI_ENCERRADO
            if estado_pai is None:
                return SAIDA_IDENTIDADE_PAI

            estado_ram = psutil.virtual_memory()
            if (
                estado_ram.percent >= limite_ram_seguranca
                and estado_ram.percent > limite_ram_percent
            ):
                return SAIDA_LIMITE_RAM
            reserva_segura = reserva_ram + RAM_CUSHION
            if estado_ram.available <= reserva_segura:
                return SAIDA_RESERVA_RAM
            if estado_ram.percent >= limite_ram_percent:
                proxima_ram = float('inf')

            agora = time.monotonic()
            if agora >= proxima_cpu:
                cpu = psutil.cpu_percent(interval=None)
                if cpu >= limite_cpu_seguranca and cpu > limite_cpu:
                    return SAIDA_LIMITE_CPU
                with lock:
                    carga[0] = proxima_carga_cpu(carga[0], cpu, limite_cpu)
                proxima_cpu = agora + CPU_INTERVALO

            if (
                ram_alcancavel
                and agora >= proxima_ram
                and memoria_alocada < limite_ram
                and estado_ram.percent < limite_ram_percent
            ):
                tamanho = min(
                    RAM_BLOCO,
                    limite_ram - memoria_alocada,
                    estado_ram.available - reserva_segura,
                )
                tamanho -= tamanho % RAM_PAGINA
                if tamanho <= 0:
                    if limite_ram - memoria_alocada < RAM_PAGINA:
                        proxima_ram = float('inf')
                    else:
                        return SAIDA_RESERVA_RAM
                else:
                    bloco = alocar(tamanho)
                    for posicao in range(0, tamanho, RAM_PAGINA):
                        bloco[posicao] = 1
                    if psutil.virtual_memory().available <= reserva_segura:
                        del bloco
                        return SAIDA_RESERVA_RAM
                    memoria.append(bloco)
                    memoria_alocada += tamanho
                    proxima_ram = agora + RAM_INTERVALO

            time.sleep(0.1)
    except MemoryError:
        return SAIDA_FALHA_ALOCACAO
    except (psutil.Error, OSError):
        return SAIDA_FALHA_LEITURA
    finally:
        parar.set()
        for thread in threads:
            thread.join(timeout=1.0)
        memoria.clear()
    return SAIDA_CONCLUIDA


def main(argumentos=None):
    return executar(sys.argv[1:] if argumentos is None else argumentos)


if __name__ == '__main__':
    raise SystemExit(main())
