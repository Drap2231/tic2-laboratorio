"""TIC2 supervisa la lectura, validación y carga del lote de TIC1."""
import os
from pathlib import Path

from dagster import Config, Definitions, Failure, RetryPolicy, job, op

from leer import preparar_entrada
from validar_prestamos import cargar_lote, validar_lote

DATOS = Path(os.getenv("DATOS_DIR", Path(__file__).parent / "datos")).resolve()


class LecturaConfig(Config):
    archivo: str = str(DATOS / "LOTE_001_prestamos.csv")
    lote_id: str = "LOTE_001"
    simular_fallo_temporal: bool = False


@op(retry_policy=RetryPolicy(max_retries=1, delay=5))
def leer(context, config: LecturaConfig):
    if config.simular_fallo_temporal and context.retry_number == 0:
        raise OSError("Fallo temporal simulado de lectura")
    ruta = (DATOS / config.archivo).resolve()
    if not ruta.is_relative_to(DATOS):
        raise Failure(f"El archivo debe estar dentro de {DATOS}")
    datos = preparar_entrada(ruta, config.lote_id, context.run_id)
    context.log.info(f"Lote {config.lote_id}: {len(datos['registros'])} filas leídas")
    return datos


@op
def validar(context, datos):
    resultado = validar_lote(datos)
    context.log.info(f"Válidos: {len(resultado['validos'])}. Rechazados: "
                     f"{resultado['rechazados']}. Cuarentena: {resultado['cuarentena']}")
    return resultado


@op(retry_policy=RetryPolicy(max_retries=1, delay=5))
def cargar(context, datos):
    resumen = cargar_lote(datos)
    context.add_output_metadata(resumen)
    context.log.info(f"Resumen del lote: {resumen}")
    return resumen


@job
def pipeline_prestamos():
    cargar(validar(leer()))


defs = Definitions(jobs=[pipeline_prestamos])
