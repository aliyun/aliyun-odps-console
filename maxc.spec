# -*- mode: python ; coding: utf-8 -*-
import os

from PyInstaller.utils.hooks import collect_data_files

datas = collect_data_files('maxc_cli')
binaries = []
hiddenimports = ['tzdata']

# PyODPS exposes integrations for many optional ecosystems. PyInstaller sees
# those guarded imports when the build machine happens to have the packages
# installed and would otherwise ship a machine-dependent 100+ MB bundle. MaxC
# uses core ODPS client/Tunnel paths and the Tea OpenAPI client. Keep Tea's
# aiohttp and APScheduler dependencies while excluding optional integrations.
optional_runtime_excludes = [
    'IPython',
    'PIL',
    '_pytest',
    'grpc',
    'matplotlib',
    'notebook',
    'numpy',
    'opentelemetry',
    'pandas',
    'pyarrow',
    'pytest',
    'redis',
    'sqlalchemy',
    'tkinter',
    'uvloop',
]


a = Analysis(
    ['scripts/pyinstaller_entry.py'],
    pathex=['src'],
    binaries=binaries,
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=['libcst', *optional_runtime_excludes],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name='maxc',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=os.environ.get('MAXC_MACOS_CODESIGN_IDENTITY') or None,
    entitlements_file=None,
)
coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=True,
    upx_exclude=[],
    name='maxc',
)
