import csv
from pathlib import Path

import pytest

from leer import leer_archivo, preparar_entrada
from validar import COLUMNAS, validar_datos
from validar_prestamos import validar_lote

RAIZ = Path(__file__).resolve().parents[1]
ENTRADA = RAIZ / "datos/LOTE_001_prestamos.csv"
REFERENCIA = RAIZ / "tests/referencias/rechazados_LOTE_001.csv"


def test_lote_entregado_por_tic1(tmp_path, monkeypatch):
    monkeypatch.setenv("SALIDAS_DIR", str(tmp_path))
    datos = preparar_entrada(ENTRADA, "LOTE_001", "prueba")
    salida = validar_lote(datos)
    assert salida["leidos"] == 30
    assert len(salida["validos"]) == 23
    assert salida["rechazados"] == 7
    assert (Path(datos["salida"]) / "raw" / ENTRADA.name).read_bytes() == ENTRADA.read_bytes()
    with open(salida["cuarentena"], encoding="utf-8", newline="") as nuevo:
        with REFERENCIA.open(encoding="utf-8", newline="") as esperado:
            assert list(csv.reader(nuevo)) == list(csv.reader(esperado))


def test_archivo_correcto():
    columnas, filas = leer_archivo(RAIZ / "datos/prestamos.csv")
    validos, rechazados = validar_datos(columnas, filas)
    assert len(validos) == 5
    assert not rechazados


def test_columna_estado_faltante():
    columnas, filas = leer_archivo(RAIZ / "datos/prestamos_sin_estado.csv")
    with pytest.raises(ValueError, match="Faltan columnas.*estado"):
        validar_datos(columnas, filas)


def test_archivo_vacio():
    with pytest.raises(ValueError, match="no tiene registros"):
        validar_datos(COLUMNAS, [])


def test_conserva_el_orden_de_las_causas():
    fila = dict(zip(COLUMNAS, ["P-1", "LAP-99", "sin fecha", "Perdido"]))
    validos, rechazados = validar_datos(COLUMNAS, [fila, fila])
    assert not validos
    assert rechazados[1]["causa_rechazo"] == (
        "Registro duplicado en CSV | Formato de fecha inválido | "
        "Equipo inexistente | Estado no permitido"
    )
