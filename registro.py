"""Mensajes de las tareas de Dagster y copia de texto por ejecución."""
import csv
import os
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from dagster import Failure, RetryPolicy


REINTENTO = RetryPolicy(max_retries=1, delay=5)


def ruta_log(run_id):
    return Path(os.getenv("SALIDAS_DIR", "salidas")) / "logs" / f"{run_id}.txt"


def registrar(context, estado, mensaje):
    hora = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    texto = " ".join(mensaje.splitlines())
    linea = f"{hora} [{context.op.name}] [{estado}] {texto}"
    if estado == "ERROR":
        context.log.error(linea)
    elif estado in {"AVISO", "REINTENTO"}:
        context.log.warning(linea)
    else:
        context.log.info(linea)

    ruta = ruta_log(context.run_id)
    try:
        ruta.parent.mkdir(parents=True, exist_ok=True)
        with ruta.open("a", encoding="utf-8") as archivo:
            archivo.write(linea + "\n")
    except OSError:
        # Un fallo al guardar el TXT no debe repetir una carga ya confirmada.
        context.log.warning(f"No se pudo escribir {ruta}. Revisa permisos y espacio en disco.")


def diagnostico(error, tarea):
    if isinstance(error, UnicodeDecodeError):
        return "El archivo contiene texto ilegible. Guarda el CSV en UTF-8."
    if isinstance(error, csv.Error):
        return "El CSV está mal formado. Revisa las comillas y los separadores."
    if isinstance(error, FileNotFoundError):
        return "Falta un archivo. Comprueba el nombre indicado en Launchpad y la carpeta datos/."
    if isinstance(error, PermissionError):
        return "Acceso denegado. Revisa los permisos de lectura en datos/ y escritura en salidas/."
    if isinstance(error, IsADirectoryError):
        return "La ruta es una carpeta. Selecciona un archivo CSV en Launchpad."
    if isinstance(error, OSError):
        return "Fallo de acceso a archivos. Revisa los volúmenes de Docker y el espacio disponible."
    if isinstance(error, psycopg2.OperationalError):
        return ("Falló la comunicación con PostgreSQL. Ejecuta docker compose ps, "
                "revisa docker compose logs postgres y verifica los datos de conexión en .env.")
    if isinstance(error, psycopg2.Error):
        return "PostgreSQL rechazó la operación. Revisa la tabla prestamos y los permisos del usuario."
    if tarea == "cargar" and isinstance(error, KeyError):
        return "Falta una variable de conexión. Revisa .env y el servicio dagster en compose.yaml."
    if tarea == "validar" and isinstance(error, ValueError):
        return f"{error}. Corrige el CSV de entrada y vuelve a ejecutar. La carga se detuvo."
    if tarea == "leer" and isinstance(error, ValueError):
        return "Revisa lote_id en Launchpad. Usa un nombre de carpeta como LOTE_001."
    if isinstance(error, Failure):
        return error.description
    return f"Error {type(error).__name__}. Consulta los detalles de la tarea {tarea} en Dagster."


def es_transitorio(error):
    if isinstance(error, Failure):
        return error.allow_retries
    if isinstance(error, psycopg2.OperationalError):
        return error.pgcode is None or error.pgcode.startswith(("08", "40", "53", "57P0"))
    return isinstance(error, (TimeoutError, BlockingIOError, ConnectionError))


@contextmanager
def supervisar(context, lote, detalle, politica=None):
    intento = context.retry_number + 1
    registrar(context, "INICIO", f"Lote {lote}. Ejecución {context.run_id}. Intento {intento}. {detalle}")
    try:
        yield
    except Exception as error:
        motivo = diagnostico(error, context.op.name)
        if politica and not es_transitorio(error):
            registrar(context, "ERROR", motivo)
            raise Failure(motivo, allow_retries=False) from error
        if politica and context.retry_number < politica.max_retries:
            registrar(context, "REINTENTO", f"{motivo} Dagster reintentará en {politica.delay} s.")
        else:
            registrar(context, "ERROR", f"{motivo} Falló el intento {intento}.")
        raise
