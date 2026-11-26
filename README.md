# cyber-sentinel-grpc

Servidor gRPC que recebe telemetria (CPU/RAM/GPU), devolve diagnósticos imediatos
por regra/cache e consulta Ollama (`llama3.1`) em background para atualizações
periódicas e mudanças relevantes, com cache para estados repetidos.

## Arquitetura

```
┌─ Windows (nativo) ──────────────────────────────────────┐
│  Ollama (servindo o modelo llama3.1)                    │
│   └─ API em 127.0.0.1:11434                             │
│                                                         │
│  Servidor gRPC  :50051  → regras + cache + Ollama       │
│  Coletor        → envia CPU/RAM/GPU/temperatura         │
│  Servidor       → outbox SQLite → RabbitMQ              │
│  consumer/      → máquina de estados independente       │
│  Transições     → SendAlert → toast + sino na interface │
│  Sino           → histórico filtrável da sessão          │
└─────────────────────────────────────────────────────────┘
```

Tudo roda **nativo no Windows**: o Ollama serve o modelo localmente, o servidor
gRPC devolve respostas instantâneas por regra/cache e agenda inferências sem
bloquear o stream. Há uma análise inicial, atualizações periódicas e consultas
em mudanças relevantes; estados repetidos podem usar o cache. Ao clicar em
**Iniciar**, também inicia o consumidor de estados como processo filho. O coletor usa `psutil` para ler CPU/RAM reais da
máquina e envia via streaming. Uso da GPU, VRAM e temperatura da GPU vêm de
`nvidia-smi`; a temperatura da CPU e a distância até TjMax são lidas em modo
somente leitura pelo LibreHardwareMonitor. Nenhum componente tenta elevar
privilégios automaticamente.

## Pré-requisitos

1. **Windows x64** com **Python 3.10+ de 64 bits** (testado com 3.12 e 3.14) e
   **.NET Framework 4.7.2+** para o sensor térmico. O build recusa Python 32 bits.
   Execute o painel como administrador para o LibreHardwareMonitor acessar os
   sensores; sem leitura de CPU/TjMax, o teste de estresse fica desabilitado.
2. **Ollama** instalado nativamente no Windows: https://ollama.com/download
3. RabbitMQ instalado como serviço Windows (com Erlang). O botão **Iniciar** do
   painel tenta ativar o serviço e aguarda o endpoint `127.0.0.1:5672`; execute
   o painel como administrador para permitir iniciar/parar o serviço.
4. Modelo `llama3.1` baixado (feito uma única vez):

```bash
ollama pull llama3.1
```

> Sem GPU, o Ollama roda em CPU e a inferência fica mais lenta (ainda funciona).

## Rodar o servidor (Ollama + gRPC)

```bash
# 1. Garanta que o Ollama está rodando e com o modelo disponível.
#    O app do Ollama já deixa o servidor ativo; se necessário, rode:
ollama serve

# 2. Instale as dependências e suba o servidor gRPC:
pip install -r requirements.txt
python server/main.py
```

O servidor sobe na porta `50051`.

## Rodar o coletor

```bash
pip install -r requirements-collector.txt
python collector/client.py
```

## Rodar o consumidor de decisões separadamente

O painel inicia e encerra o consumidor junto com a coleta. No Windows, o
consumidor standalone encerra quando o processo pai do terminal termina. Para
executá-lo em modo independente, com RabbitMQ instalado e ativo:

```bash
pip install -r requirements-consumer.txt
python consumer/main.py
```

Cada amostra coletada publica um evento rápido para a máquina de estados, sem
esperar a análise do Ollama; os eventos de análise não alteram o estado. O
consumidor persiste transições em SQLite e as registra; não executa ações
automáticas no sistema. Ao detectar uma transição, chama `SendAlert`; o painel mostra um popup
e mantém a notificação no sino até ser aberta. Não execute o comando separado ao
mesmo tempo que o painel, pois a fila aceita um consumidor de estados ativo.
O menu do sino também mostra diagnósticos, decisões e logs recebidos enquanto
estava fechado; o histórico só existe durante a sessão atual do app.

Os limites globais de CPU e RAM (padrão 85% para ambos) geram alerta após 2
coletas consecutivas. Ao entrar em estado crítico por CPU/RAM, o painel também
mostra o processo de maior contribuição como possível pista, sem limite
individual por processo. O popup dura 10 segundos e as ações pendentes ficam no
histórico da sessão. Encerrar exige confirmação e revalidação do processo e do
estado global; se o sistema normalizar, a ação é cancelada. Não há encerramento
automático.

## Configuração (env)

| Variável       | Default            | Descrição                       |
| -------------- | ------------------ | ------------------------------- |
| `OLLAMA_MODEL` | `llama3.1`         | Modelo usado pelo agente de IA  |
| `OLLAMA_HOST`  | `127.0.0.1:11434`  | Endereço do Ollama (nativo)     |
| `RABBITMQ_URL` | `amqp://guest:guest@127.0.0.1:5672/%2F` | URL do broker |
| `RABBITMQ_SERVICE_NAME` | `RabbitMQ` | Nome do serviço RabbitMQ no Windows |
| `GRPC_TARGET` | `127.0.0.1:50051` | Destino gRPC do consumidor para enviar alertas |
| `SENTINEL_STATE_DB` | `%LOCALAPPDATA%/CyberSentinel/state_machine.sqlite3` | Banco da máquina de estados |
| `SENTINEL_HOST_ID` | hostname local | Identificador estável opcional da máquina |
| `SENTINEL_OUTBOX_DB` | `%LOCALAPPDATA%/CyberSentinel/rabbit_outbox.sqlite3` | Banco de eventos pendentes |
| `SENTINEL_CPU_LIMIT` | `85` | Limite global de CPU (%) |
| `SENTINEL_RAM_LIMIT` | `85` | Limite global de RAM (%) |
| `SENTINEL_SETTINGS` | `%LOCALAPPDATA%/CyberSentinel/settings.json` | Preferências salvas dos limites |

## Interface gráfica (desktop)

Um painel único que reúne servidor + coletor + visualização numa só janela
(gráficos de CPU/RAM/GPU/temperatura da GPU em tempo real e feed de diagnósticos da IA).
O botão **ESTRESSAR** solicita uma carga auxiliar de baixa prioridade; enquanto
o worker estiver ativo, mostra **Parar Estresse**. A carga pode elevar CPU e RAM
até os limites globais; não há timeout nem reinício automático. Ao receber estado
CRÍTICO, chegar a um limite de segurança, perder amostras atuais ou chegar a
10 °C do TjMax, somente a carga para, o botão volta a **ESTRESSAR** e o painel
continua monitorando. Uma nova carga pode ser solicitada manualmente depois de
passar novamente pelas verificações de segurança. O botão principal **Parar**
encerra a coleta e o monitoramento. Se o heartbeat salvo estiver ausente, falhar ou tiver mais de 6
segundos, a segurança usa a amostra local atual para CPU/RAM e limites críticos
de GPU/VRAM/temperatura; a carga para na primeira amostra local que cruzar esses
limites. A RAM cresce em blocos pelo necessário para buscar o limite configurado,
mais uma margem de arredondamento, limitada a `min(4 GiB, 25% da RAM total,
memória disponível menos max(768 MiB, 10% da RAM total) menos 128 MiB de cushion)`.
Cada bloco respeita páginas de 4096 bytes e a disponibilidade é verificada de novo
depois de tocar a alocação. Se a memória segura não bastar, a UI informa que o
alvo não é alcançável e mantém reserva+cushion. A RAM permanece alocada enquanto
o worker estiver ativo. Sem leitura atual de
temperatura da CPU e Distance to TjMax, a carga não inicia ou é interrompida. A
interface exibe apenas **Temperatura atual: X °C**; a distância até TjMax é usada
internamente para segurança, não como detecção de throttling. O LHM
também requer o driver PawnIO 2.x instalado no Windows; o painel não instala
drivers nem solicita elevação de privilégios.
**Parar Estresse** interrompe só o worker e mantém o monitoramento.

```bash
pip install -r requirements-app.txt
python app/main.py
```

Para gerar o executável único:

```bash
pip install pyinstaller
python build_exe.py      # gera dist/cyber-sentinel.exe
```

## Estrutura

- `proto/` — contrato gRPC (`system_monitor.proto`) + stubs gerados
- `server/` — servidor gRPC, regras e cache de diagnóstico, integração Ollama
- `collector/` — cliente que envia CPU/RAM via streaming
- `app/` — interface gráfica (Tkinter) com servidor + coletor embutidos
  - `sensores.py` — leitura de GPU/VRAM/temperatura da GPU via `nvidia-smi`
  - `sensor_cpu.py` — temperatura da CPU e distância até TjMax via LHM
  - `stress_worker.py` — worker único de carga progressiva CPU/RAM
  - `processos.py` — top processos e encerramento com validação
  - `rabbitmq_service.py` — inicialização/verificação do serviço RabbitMQ
  - `historico.py` — histórico filtrável em memória da sessão
- `messaging/` — contrato/configuração RabbitMQ e schema dos eventos
- `consumer/` — consumidor RabbitMQ, máquina de estados e armazenamento SQLite
- `SendAlert` — entrega gRPC de notificações à interface desktop
- `requirements-consumer.txt` — dependências do consumidor
- `build_exe.py` — gera o executável (PyInstaller)
- `requirements.txt` — dependências do servidor
- `requirements-collector.txt` — dependências do coletor
- `requirements-app.txt` — dependências da interface gráfica
