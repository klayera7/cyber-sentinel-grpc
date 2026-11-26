import math

import matplotlib
matplotlib.use('TkAgg')

from matplotlib.backends.backend_tkagg import FigureCanvasTkAgg
from matplotlib.colors import to_hex, to_rgb
from matplotlib.figure import Figure
from matplotlib.ticker import MaxNLocator

from app import theme

_VAZIO = math.nan
_TEMP_MIN = 35.0
_TEMP_MAX = 100.0
_JANELA_VISIVEL = 150
_ESPACO = 4.0


def formatar_pct(valor):
    return f'{valor:.1f}%' if valor is not None else '—'


def formatar_temp(valor):
    return f'{valor:.1f} °C' if valor is not None else '—'


def carga_termica(valor):
    if valor is None:
        return None
    return max(0.0, min(100.0, (valor - _TEMP_MIN) / (_TEMP_MAX - _TEMP_MIN) * 100.0))


def cor_temp(valor):
    if valor is None:
        return theme.FG_MUTED
    return _cor_critica(valor, 90)


def _cor_critica(valor, limite):
    if valor is None or limite is None or limite <= 0:
        return theme.ACCENT_PRIMARY
    inicio = limite * 0.9
    intensidade = max(0.0, min(1.0, (valor - inicio) / (limite - inicio)))
    if intensidade == 0:
        return theme.ACCENT_PRIMARY
    if intensidade == 1:
        return theme.DANGER
    roxo = to_rgb(theme.ACCENT_PRIMARY)
    vermelho = to_rgb(theme.DANGER)
    return to_hex(tuple(
        cor_roxa + (cor_vermelha - cor_roxa) * intensidade
        for cor_roxa, cor_vermelha in zip(roxo, vermelho)
    ))


def _ultimo(valores):
    for valor in reversed(valores):
        if valor == valor:
            return valor
    return None


def _escala_auto(valores, minimo, maximo, faixa_minima):
    validos = [valor for valor in valores if math.isfinite(valor)]
    if not validos:
        return minimo, maximo

    menor = min(validos)
    maior = max(validos)
    amplitude = maior - menor
    margem = max(amplitude * 0.15, faixa_minima * 0.05)
    inferior = max(minimo, menor - margem)
    superior = min(maximo, maior + margem)

    if superior - inferior < faixa_minima:
        centro = (menor + maior) / 2
        inferior = max(minimo, centro - faixa_minima / 2)
        superior = min(maximo, inferior + faixa_minima)
        inferior = max(minimo, superior - faixa_minima)

    return inferior, superior


class Graficos:
    def __init__(self, parent):
        self.figura = Figure(
            figsize=(5, 4.2), dpi=100, tight_layout=False, facecolor=theme.BG
        )
        self._montar()
        self._ultima_amostra = object()
        self._fundo = None
        self._redesenho_completo = True
        self.canvas = FigureCanvasTkAgg(self.figura, master=parent)
        self.canvas.mpl_connect('draw_event', self._apos_desenho)
        self.canvas.draw()
        self.widget = self.canvas.get_tk_widget()
        self.widget.configure(background=theme.BG, width=320, height=200)

    def _montar(self):
        self.figura.subplots_adjust(
            left=0.09, right=0.97, top=0.88, bottom=0.07,
            wspace=0.28, hspace=0.52,
        )
        self.ax_cpu = self.figura.add_subplot(221)
        self.ax_ram = self.figura.add_subplot(222)
        self.ax_gpu = self.figura.add_subplot(223)
        self.ax_temp = self.figura.add_subplot(224)

        for ax in (self.ax_cpu, self.ax_ram, self.ax_gpu, self.ax_temp):
            ax.set_facecolor(theme.BG)
            ax.set_xlim(0, _JANELA_VISIVEL - 1)
            ax.set_xticks([])
            ax.tick_params(colors=theme.FG_MUTED, labelsize=8, length=0)
            for spine in ax.spines.values():
                spine.set_visible(False)
            ax.grid(True, axis='y', linestyle='--', alpha=0.18, color=theme.GRID)
            ax.yaxis.set_major_locator(MaxNLocator(3))
            ax.set_ylim(0, 100)

        self._titulos = {}
        self._escalas = {}
        self._areas = {}

        self._linhas = {
            'cpu': self.ax_cpu.plot(
                [], [], color=theme.ACCENT_PRIMARY, linewidth=1.8,
                solid_capstyle='round', zorder=2,
            )[0],
            'ram': self.ax_ram.plot(
                [], [], color=theme.ACCENT_PRIMARY, linewidth=1.8,
                solid_capstyle='round', zorder=2,
            )[0],
            'gpu': self.ax_gpu.plot(
                [], [], color=theme.ACCENT_PRIMARY, linewidth=1.8,
                solid_capstyle='round', zorder=2,
            )[0],
            'vram': self.ax_gpu.plot(
                [], [], color=theme.ACCENT_HOVER, linewidth=1.8,
                linestyle='--', zorder=2,
            )[0],
            'temp': self.ax_temp.plot(
                [], [], color=theme.ACCENT_PRIMARY, linewidth=1.8,
                solid_capstyle='round', zorder=2,
            )[0],
        }
        for linha in self._linhas.values():
            linha.set_animated(True)
        self._legenda_gpu = self.ax_gpu.legend(
            [self._linhas['gpu'], self._linhas['vram']], ['GPU', 'VRAM'],
            loc='upper right', fontsize=7, frameon=False,
            labelcolor=theme.FG_MUTED, ncol=2,
        )
        self._legenda_gpu.set_animated(True)
        self._legenda_gpu.set_visible(False)

        self._definir_titulo(
            'cpu', self.ax_cpu, f'CPU  {formatar_pct(None)}', theme.FG,
        )
        self._definir_titulo(
            'ram', self.ax_ram, f'RAM  {formatar_pct(None)}', theme.FG,
        )
        self._definir_titulo(
            'gpu', self.ax_gpu, f'GPU  {formatar_pct(None)}', theme.FG,
        )
        self._definir_titulo(
            'temp', self.ax_temp,
            f'GPU TEMP  {formatar_temp(None)}', theme.FG_MUTED,
        )
        for ax in (self.ax_cpu, self.ax_ram, self.ax_gpu, self.ax_temp):
            ax.title.set_animated(True)

    def atualizar(self, historico, limites=None):
        atual = historico[-1] if historico else None
        if atual is self._ultima_amostra:
            return
        self._ultima_amostra = atual
        amostras = list(historico)[-_JANELA_VISIVEL:]
        x = list(range(len(amostras)))
        cpu = [a.cpu for a in amostras]
        ram = [a.ram for a in amostras]
        gpu = [a.gpu if a.gpu is not None else _VAZIO for a in amostras]
        vram = [a.gpu_mem if a.gpu_mem is not None else _VAZIO for a in amostras]
        temp = [a.temp if a.temp is not None else _VAZIO for a in amostras]

        ultimo_cpu = _ultimo(cpu)
        ultimo_ram = _ultimo(ram)
        ultimo_gpu = _ultimo(gpu)
        ultima_vram = _ultimo(vram)
        ultima_temp = _ultimo(temp)
        limites = limites or {}
        limite_cpu = limites.get('cpu_global', 90)
        limite_ram = limites.get('ram_global', 90)
        cor_cpu = _cor_critica(ultimo_cpu, limite_cpu)
        cor_ram = _cor_critica(ultimo_ram, limite_ram)
        cor_gpu = _cor_critica(ultimo_gpu, 90)
        cor_vram = _cor_critica(ultima_vram, 90)
        cor_temperatura = cor_temp(ultima_temp)

        self._linhas['cpu'].set_data(x, cpu)
        self._linhas['cpu'].set_color(cor_cpu)
        self._linhas['ram'].set_data(x, ram)
        self._linhas['ram'].set_color(cor_ram)
        self._linhas['gpu'].set_data(x, gpu)
        self._linhas['gpu'].set_color(cor_gpu)
        self._linhas['vram'].set_data(x, vram)
        self._linhas['vram'].set_color(cor_vram)
        self._linhas['temp'].set_data(x, temp)
        self._linhas['temp'].set_color(cor_temperatura)

        self._atualizar_area('cpu', self.ax_cpu, x, cpu, 0, cor_cpu)
        self._atualizar_area('ram', self.ax_ram, x, ram, 0, cor_ram)
        self._atualizar_area('gpu', self.ax_gpu, x, gpu, 0, cor_gpu)
        self._atualizar_area('temp', self.ax_temp, x, temp, 0, cor_temperatura)

        tem_dados_gpu = any(valor == valor for valor in gpu + vram)
        self._legenda_gpu.set_visible(tem_dados_gpu)

        titulo_gpu = f'GPU  {formatar_pct(ultimo_gpu)}'
        if ultima_vram is not None:
            titulo_gpu += f' · VRAM {formatar_pct(ultima_vram)}'

        titulo_temp = f'GPU TEMP  {formatar_temp(ultima_temp)}'
        carga = carga_termica(ultima_temp)
        if carga is not None:
            titulo_temp += f' · {carga:.0f}% térmica'

        self._definir_titulo(
            'cpu', self.ax_cpu, f'CPU  {formatar_pct(ultimo_cpu)}',
            theme.DANGER if cor_cpu == theme.DANGER else theme.FG,
        )
        self._definir_titulo(
            'ram', self.ax_ram, f'RAM  {formatar_pct(ultimo_ram)}',
            theme.DANGER if cor_ram == theme.DANGER else theme.FG,
        )
        self._definir_titulo(
            'gpu', self.ax_gpu, titulo_gpu,
            theme.DANGER
            if theme.DANGER in (cor_gpu, cor_vram) else theme.FG,
        )
        self._definir_titulo(
            'temp', self.ax_temp, titulo_temp, cor_temperatura,
        )

        self._aplicar_escala(
            'ram', self.ax_ram, _escala_auto(ram, 0.0, 100.0, 16.0),
        )
        self._aplicar_escala(
            'temp', self.ax_temp, _escala_auto(temp, 0.0, 110.0, 16.0),
        )

        self._apresentar()

    def _apos_desenho(self, _evento):
        try:
            self._fundo = self.canvas.copy_from_bbox(self.figura.bbox)
            self._redesenho_completo = False
            self._desenhar_artistas()
            self.canvas.blit(self.figura.bbox)
        except Exception:
            self._fundo = None
            self._redesenho_completo = True

    def _artistas_moveis(self):
        artistas = [
            area for area in self._areas.values() if area is not None
        ]
        artistas.extend(self._linhas.values())
        artistas.extend(
            ax.title for ax in (
                self.ax_cpu, self.ax_ram, self.ax_gpu, self.ax_temp,
            )
        )
        if self._legenda_gpu.get_visible():
            artistas.append(self._legenda_gpu)
        return artistas

    def _desenhar_artistas(self):
        for artista in self._artistas_moveis():
            artista.axes.draw_artist(artista)

    def _apresentar(self):
        if self._fundo is None or self._redesenho_completo:
            self.canvas.draw_idle()
            return
        try:
            self.canvas.restore_region(self._fundo)
            self._desenhar_artistas()
            self.canvas.blit(self.figura.bbox)
        except Exception:
            self._fundo = None
            self._redesenho_completo = True
            self.canvas.draw_idle()

    def _definir_titulo(self, chave, ax, texto, cor):
        if self._titulos.get(chave) == (texto, cor):
            return
        self._titulos[chave] = (texto, cor)
        ax.set_title(
            texto, fontsize=12, color=cor, loc='left', pad=8,
            fontweight='bold', y=1.0,
        )

    def _aplicar_escala(self, chave, ax, escala):
        anterior = self._escalas.get(chave)
        if anterior is not None and all(
            abs(novo - velho) < _ESPACO for novo, velho in zip(escala, anterior)
        ):
            return
        self._escalas[chave] = escala
        ax.set_ylim(*escala)
        self._redesenho_completo = True

    def _atualizar_area(self, chave, ax, x, valores, base, cor):
        anterior = self._areas.get(chave)
        if anterior is not None:
            anterior.remove()
        area = ax.fill_between(
            x, valores, base, color=cor, alpha=0.15, linewidth=0, zorder=1,
        )
        area.set_animated(True)
        self._areas[chave] = area
