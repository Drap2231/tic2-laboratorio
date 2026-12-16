"""Lectura del CSV original y conservación de evidencias por ejecución."""
import csv
import os
from pathlib import Path
import shutil


def leer_archivo(ruta):
    with open(ruta, newline="", encoding="utf-8-sig") as archivo:
        lector = csv.DictReader(archivo)
        return lector.fieldnames or [], list(lector)


def preparar_entrada(ruta, lote_id, ejecucion):
    if not lote_id.strip() or lote_id in {".", ".."} or any(c in lote_id for c in "/\\"):
        raise ValueError("El lote_id debe ser un nombre válido de carpeta")
    salida = Path(os.getenv("SALIDAS_DIR", "salidas")) / lote_id / ejecucion
    raw = salida / "raw" / ruta.name
    raw.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(ruta, raw)
    columnas, registros = leer_archivo(raw)
    return {"columnas": columnas, "registros": registros, "lote_id": lote_id,
            "salida": str(salida)}
