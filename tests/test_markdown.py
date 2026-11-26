import unittest

from app import markdown


class TextFake:
    def __init__(self):
        self.insertions = []

    def insert(self, _indice, texto, tags=()):
        self.insertions.append((texto, tags))


class MarkdownTests(unittest.TestCase):
    def test_interpreta_marcacao_inline_em_titulos_e_listas(self):
        widget = TextFake()

        markdown.inserir(
            widget,
            '## **Resumo**\n* **CPU:** elevada',
            ('card',),
        )

        texto = ''.join(trecho for trecho, _tags in widget.insertions)
        self.assertNotIn('*', texto)
        self.assertIn('Resumo', texto)
        self.assertIn('CPU:', texto)
        self.assertTrue(any('bold' in tags for _texto, tags in widget.insertions))


if __name__ == '__main__':
    unittest.main()
