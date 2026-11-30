"""Prepara las carpetas del ejercicio y simula la llegada de archivos de las sucursales.

    python src/simular_sucursales.py preparar    # crea invoices/ desde datos/invoices.zip
    python src/simular_sucursales.py siguiente   # mueve el siguiente archivo de DATOS_TMP a ENTRADA
    python src/simular_sucursales.py estado      # muestra qué hay en cada carpeta

`preparar` borra invoices/ (incluidos SALIDA y el checkpoint) y deja Invoice-set1.json en ENTRADA.
"""

import shutil
import sys
import zipfile
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
ZIP = RAIZ / "datos" / "invoices.zip"
INV = RAIZ / "invoices"
DATOS_TMP, ENTRADA = INV / "DATOS_TMP", INV / "ENTRADA"


def preparar():
    shutil.rmtree(INV, ignore_errors=True)
    DATOS_TMP.mkdir(parents=True)
    ENTRADA.mkdir()
    with zipfile.ZipFile(ZIP) as z:
        for nombre in z.namelist():
            if nombre.endswith(".json") and not nombre.startswith("__MACOSX"):
                (DATOS_TMP / Path(nombre).name).write_bytes(z.read(nombre))
    siguiente()


def siguiente():
    pendientes = sorted(DATOS_TMP.glob("*.json"))
    if not pendientes:
        print("No quedan archivos en DATOS_TMP")
        return
    destino = ENTRADA / pendientes[0].name
    shutil.move(pendientes[0], destino)
    print("llega", destino.relative_to(RAIZ))


def estado():
    for carpeta in ["DATOS_TMP", "ENTRADA", "ARCHIVO", "SALIDA"]:
        ruta = INV / carpeta
        archivos = sorted(p.name for p in ruta.rglob("*.json")) if ruta.exists() else []
        print(f"{carpeta:<10} {len(archivos)} archivo(s) {archivos[:4]}")


if __name__ == "__main__":
    {"preparar": preparar, "siguiente": siguiente, "estado": estado}[sys.argv[1] if len(sys.argv) > 1 else "estado"]()
