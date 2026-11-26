import os
import sys


RAIZ = os.path.dirname(os.path.abspath(__file__))


def validar_plataforma(sistema=None, maior_inteiro=None):
    sistema = sys.platform if sistema is None else sistema
    maior_inteiro = sys.maxsize if maior_inteiro is None else maior_inteiro
    if sistema != 'win32' or maior_inteiro <= 2 ** 32:
        raise RuntimeError(
            'O bundle térmico requer Windows x64; use um Python de 64 bits.'
        )


def argumentos_pyinstaller(raiz=RAIZ):
    return [
        os.path.join(raiz, 'app', 'main.py'),
        '--name', 'cyber-sentinel',
        '--icon', os.path.join(raiz, 'favicon', 'cyber_sentinel_rustico.ico'),
        '--onefile',
        '--windowed',
        '--noconfirm',
        '--clean',
        '--paths', os.path.join(raiz, 'proto'),
        '--paths', raiz,
        '--hidden-import', 'system_monitor_pb2',
        '--hidden-import', 'system_monitor_pb2_grpc',
        '--hidden-import', 'consumer.main',
        '--hidden-import', 'consumer.state_machine',
        '--hidden-import', 'consumer.state_store',
        '--hidden-import', 'app.stress_worker',
        '--hidden-import', 'pythonnet',
        '--hidden-import', 'clr',
        '--hidden-import', 'clr_loader',
        '--hidden-import', 'clr_loader.netfx',
        '--collect-all', 'pythonnet',
        '--collect-all', 'clr_loader',
        '--collect-all', 'grpc',
        '--collect-all', 'matplotlib',
        '--collect-all', 'pika',
        '--add-data', os.path.join(raiz, 'vendor', 'lhm') + os.pathsep + 'vendor/lhm',
        '--add-data', os.path.join(raiz, 'favicon', 'cyber_sentinel_rustico.ico') + os.pathsep + 'favicon',
    ]


def main():
    validar_plataforma()
    import PyInstaller.__main__

    PyInstaller.__main__.run(argumentos_pyinstaller())


if __name__ == '__main__':
    main()
