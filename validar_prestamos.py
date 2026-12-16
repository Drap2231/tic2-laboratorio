"""Entrada de TIC1 por consola. Dagster utiliza las mismas funciones."""
import argparse
from pathlib import Path
from uuid import uuid4

from cargar import cargar_datos
from leer import preparar_entrada
from validar import validar_datos, escribir_cuarentena


def validar_lote(datos):
    columnas = datos["columnas"]
    validos, rechazados = validar_datos(columnas, datos["registros"])
    cuarentena = Path(datos["salida"]) / f"rechazados_{datos['lote_id']}.csv"
    escribir_cuarentena(cuarentena, columnas, rechazados)
    return {
        "validos": validos, "lote_id": datos["lote_id"], "cuarentena": str(cuarentena),
        "leidos": len(datos["registros"]), "rechazados": len(rechazados),
    }


def cargar_lote(datos):
    resultado = cargar_datos(datos["validos"], datos["lote_id"])
    return {
        "lote_id": datos["lote_id"], "leidos": datos["leidos"],
        "validos": len(datos["validos"]), "rechazados": datos["rechazados"],
        **resultado, "cuarentena": datos["cuarentena"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Validación y carga de préstamos de TIC1")
    parser.add_argument("--archivo", type=Path, required=True)
    parser.add_argument("--lote", required=True)
    args = parser.parse_args()
    entrada = preparar_entrada(args.archivo, args.lote, uuid4().hex)
    print(cargar_lote(validar_lote(entrada)))
