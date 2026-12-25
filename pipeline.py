"""TIC2 supervisa la lectura, validación y carga del lote de TIC1."""
import os
from pathlib import Path

from dagster import Config, Definitions, Failure, graph, op

from leer import preparar_entrada
from registro import REINTENTO, registrar, ruta_log, supervisar
from validar_prestamos import cargar_lote, validar_lote

DATOS = Path(os.getenv("DATOS_DIR", Path(__file__).parent / "datos")).resolve()


class LecturaConfig(Config):
    archivo: str = str(DATOS / "LOTE_001_prestamos.csv")
    lote_id: str = "LOTE_001"
    simular_fallo_temporal: bool = False


@op(retry_policy=REINTENTO)
def leer(context, config: LecturaConfig):
    detalle = f"Archivo {config.archivo}. Registro en {ruta_log(context.run_id)}."
    with supervisar(context, config.lote_id, detalle, REINTENTO):
        if config.simular_fallo_temporal and context.retry_number == 0:
            raise Failure("Fallo temporal simulado de lectura. El archivo está intacto.", allow_retries=True)
        ruta = (DATOS / config.archivo).resolve()
        if not ruta.is_relative_to(DATOS):
            raise Failure(f"Elige un CSV dentro de {DATOS} en Launchpad.", allow_retries=False)
        datos = preparar_entrada(ruta, config.lote_id, context.run_id)
    registrar(context, "OK", f"Se leyeron {len(datos['registros'])} filas y se guardó el original en raw/.")
    return datos


@op
def validar(context, datos):
    with supervisar(context, datos["lote_id"], "Revisión de columnas y reglas de calidad."):
        resultado = validar_lote(datos)
    registrar(context, "OK", f"Válidos: {len(resultado['validos'])}. Rechazados: {resultado['rechazados']}.")
    if resultado["rechazados"]:
        registrar(context, "AVISO", f"Revisa la columna causa_rechazo en {resultado['cuarentena']}.")
    return resultado


@op(retry_policy=REINTENTO)
def cargar(context, datos):
    with supervisar(context, datos["lote_id"], "Carga en PostgreSQL.", REINTENTO):
        resumen = cargar_lote(datos)
    context.add_output_metadata({**resumen, "archivo_log": str(ruta_log(context.run_id))})
    registrar(context, "OK", (
        f"Carga completada. Leídos: {resumen['leidos']}. Válidos: {resumen['validos']}. "
        f"Rechazados: {resumen['rechazados']}. Insertados: {resumen['insertados']}. "
        f"Ya existían en PostgreSQL: {resumen['duplicados_db']}."
    ))
    return resumen


@graph
def flujo_prestamos():
    cargar(validar(leer()))


pipeline_prestamos = flujo_prestamos.to_job(name="pipeline_prestamos")
referencia_etapa2 = flujo_prestamos.to_job(
    name="referencia_etapa2",
    config={
        "ops": {
            "leer": {
                "config": {
                    "archivo": "referencia.csv",
                    "lote_id": "REF_001",
                    "simular_fallo_temporal": False,
                }
            }
        }
    },
)

defs = Definitions(jobs=[pipeline_prestamos, referencia_etapa2])
