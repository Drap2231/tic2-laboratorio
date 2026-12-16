"""Reglas del validador de TIC1 para préstamos de equipos."""
import csv
from datetime import datetime

COLUMNAS = ("id_prestamo", "id_equipo", "fecha_prestamo", "estado")
EQUIPOS = {"LAP-01", "PROY-01", "CAB-01", "LAP-02", "PROY-02"}
ESTADOS = {"Entregado", "Devuelto"}


def validar_datos(columnas, registros):
    faltantes = set(COLUMNAS) - set(columnas)
    if faltantes:
        raise ValueError(f"Faltan columnas: {sorted(faltantes)}")
    if len(set(columnas)) != len(columnas) or "causa_rechazo" in columnas:
        raise ValueError("Se requiere un CSV de entrada con encabezados únicos")
    if not registros:
        raise ValueError("El archivo no tiene registros")

    validos, rechazados = [], []
    vistos = set()
    for numero, fila in enumerate(registros, start=2):
        if None in fila:
            raise ValueError(f"Fila {numero} con más valores que columnas")
        registro = {campo: (fila[campo] or "").strip() for campo in COLUMNAS}
        prestamo = registro["id_prestamo"]
        equipo = registro["id_equipo"]
        causas = []
        if not equipo or not prestamo:
            causas.append("Campo obligatorio vacío")
        if prestamo in vistos:
            causas.append("Registro duplicado en CSV")
        vistos.add(prestamo)
        try:
            datetime.strptime(registro["fecha_prestamo"], "%Y-%m-%d")
        except ValueError:
            causas.append("Formato de fecha inválido")
        if equipo and equipo not in EQUIPOS:
            causas.append("Equipo inexistente")
        if registro["estado"] not in ESTADOS:
            causas.append("Estado no permitido")

        if causas:
            rechazados.append({**fila, "causa_rechazo": " | ".join(causas)})
        else:
            validos.append(registro)
    return validos, rechazados


def escribir_cuarentena(ruta, columnas, rechazados):
    with ruta.open("w", newline="", encoding="utf-8") as archivo:
        escritor = csv.DictWriter(archivo, fieldnames=[*columnas, "causa_rechazo"])
        escritor.writeheader()
        escritor.writerows(rechazados)
