import unittest
from collections import deque
from types import SimpleNamespace

from matplotlib.colors import to_rgba
from matplotlib.figure import Figure

from app import charts, theme


def _amostra(cpu=10.0, gpu=30.0, temp=50.0):
    return SimpleNamespace(
        cpu=cpu, ram=20.0, gpu=gpu, gpu_mem=40.0, temp=temp,
    )


class GraficosTests(unittest.TestCase):
    def _graficos(self):
        graficos = charts.Graficos.__new__(charts.Graficos)
        graficos.figura = Figure()
        graficos._montar()
        graficos._ultima_amostra = object()
        graficos._fundo = None
        graficos._redesenho_completo = True
        desenhos = []
        graficos.canvas = SimpleNamespace(
            draw_idle=lambda: desenhos.append(True),
        )
        return graficos, desenhos

    def test_primeiro_desenho_estiliza_eixos_vazios(self):
        graficos, desenhos = self._graficos()

        graficos.atualizar(deque())

        self.assertEqual(len(desenhos), 1)
        for ax in (graficos.ax_cpu, graficos.ax_ram, graficos.ax_gpu, graficos.ax_temp):
            self.assertEqual(ax.get_facecolor(), to_rgba(theme.BG))
            self.assertFalse(ax.get_xticks().size)
        self.assertEqual(len(graficos.figura.axes), 4)

    def test_nao_redesenha_sem_amostra_nova(self):
        graficos, desenhos = self._graficos()
        historico = deque([_amostra()])

        graficos.atualizar(historico)
        graficos.atualizar(historico)
        graficos.atualizar(deque(historico))

        self.assertEqual(len(desenhos), 1)

        historico.append(_amostra(cpu=20.0))
        graficos.atualizar(historico)

        self.assertEqual(len(desenhos), 2)
        self.assertEqual(len(graficos.figura.axes), 4)

    def test_usa_blit_quando_ha_fundo_em_cache(self):
        graficos, desenhos = self._graficos()
        historico = deque([_amostra()])
        graficos.atualizar(historico)
        desenhos.clear()
        chamadas = []
        graficos.canvas = SimpleNamespace(
            draw_idle=lambda: desenhos.append(True),
            restore_region=lambda _fundo: chamadas.append('restore'),
            blit=lambda _bbox: chamadas.append('blit'),
        )
        graficos._fundo = object()
        graficos._redesenho_completo = False
        graficos._artistas_moveis = lambda: []

        historico.append(_amostra(cpu=20.0))
        graficos.atualizar(historico)

        self.assertEqual(chamadas, ['restore', 'blit'])
        self.assertEqual(desenhos, [])

    def test_mudanca_de_escala_forca_redraw_completo(self):
        graficos, desenhos = self._graficos()
        graficos.atualizar(deque([_amostra()]))
        desenhos.clear()
        graficos._fundo = object()
        desenhos.clear()

        graficos.atualizar(deque([_amostra(), _amostra(cpu=95.0)]))

        self.assertEqual(len(desenhos), 1)

    def test_janela_visivel_sem_recriar_eixos(self):
        graficos, _desenhos = self._graficos()
        eixos = tuple(graficos.figura.axes)
        historico = deque([_amostra(cpu=float(i)) for i in range(600)], maxlen=600)

        graficos.atualizar(historico)

        self.assertTupleEqual(tuple(graficos.figura.axes), eixos)
        self.assertEqual(len(graficos._linhas['cpu'].get_xdata()), 150)
        self.assertEqual(len(historico), 600)
        self.assertEqual(
            graficos._linhas['cpu'].get_xdata()[-1],
            charts._JANELA_VISIVEL - 1,
        )

    def test_artistas_variaveis_sao_excluidos_do_fundo_blittavel(self):
        graficos, _desenhos = self._graficos()

        self.assertTrue(all(linha.get_animated() for linha in graficos._linhas.values()))
        self.assertTrue(all(
            ax.title.get_animated()
            for ax in (graficos.ax_cpu, graficos.ax_ram, graficos.ax_gpu, graficos.ax_temp)
        ))
        self.assertTrue(graficos._legenda_gpu.get_animated())

        graficos.atualizar(deque([_amostra()]))

        self.assertTrue(all(area.get_animated() for area in graficos._areas.values()))

    def test_cor_da_curva_transiciona_do_roxo_ao_vermelho_no_limite(self):
        self.assertEqual(charts._cor_critica(90, 100), theme.ACCENT_PRIMARY)
        self.assertNotEqual(charts._cor_critica(95, 100), theme.ACCENT_PRIMARY)
        self.assertEqual(charts._cor_critica(100, 100), theme.DANGER)
        self.assertEqual(charts._cor_critica(110, 100), theme.DANGER)

    def test_curvas_usam_limites_cpu_e_ram_configurados(self):
        graficos, _desenhos = self._graficos()
        amostra = SimpleNamespace(
            cpu=80.0, ram=95.0, gpu=30.0, gpu_mem=40.0, temp=50.0,
        )

        graficos.atualizar(
            deque([amostra]), {'cpu_global': 80, 'ram_global': 100},
        )

        self.assertEqual(graficos._linhas['cpu'].get_color(), theme.DANGER)
        self.assertNotEqual(graficos._linhas['ram'].get_color(), theme.DANGER)


if __name__ == '__main__':
    unittest.main()
