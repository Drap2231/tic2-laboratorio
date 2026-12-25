"""Ejecuta las pruebas de referencia y deja las ejecuciones en el historial de Dagster."""
import csv
from pathlib import Path

from dagster import DagsterInstance

from cargar import conectar
from pipeline import referencia_etapa2
from registro import ruta_log


def consultar_prestamos():
    conexion = conectar()
    try:
        with conexion.cursor() as cursor:
            cursor.execute("""
                SELECT id_prestamo, id_equipo, fecha_prestamo::text, estado, lote_id
                FROM public.prestamos
                WHERE id_prestamo IN ('REF-01', 'REF-02', 'REF-03')
                ORDER BY id_prestamo
            """)
            return cursor.fetchall()
    finally:
        conexion.close()


def comprobar(condicion, mensaje):
    if not condicion:
        raise RuntimeError(mensaje)


def ejecutar(instancia, archivo="referencia.csv", simular=False):
    config = {"archivo": archivo, "lote_id": "REF_001", "simular_fallo_temporal": simular}
    run = referencia_etapa2.execute_in_process(
        instance=instancia,
        run_config={"ops": {"leer": {"config": config}}},
        raise_on_error=False,
    )
    log = ruta_log(run.run_id)
    texto = log.read_text(encoding="utf-8")
    print(f"{archivo} | {run.run_id} | {log}", flush=True)
    return run, texto


def verificar(instancia):
    run, texto = ejecutar(instancia)
    comprobar(run.success and "[cargar] [OK]" in texto, "Revisa la carga inicial.")
    resumen = run.output_for_node("cargar")
    comprobar((resumen["leidos"], resumen["validos"], resumen["rechazados"]) == (3, 3, 0),
              "Se esperaban tres filas válidas.")
    with Path("datos/referencia.csv").open(encoding="utf-8", newline="") as archivo:
        esperados = [tuple(fila) + ("REF_001",) for fila in list(csv.reader(archivo))[1:]]
    antes = consultar_prestamos()
    comprobar(antes == esperados, "Compara los tres préstamos REF con el CSV y el lote REF_001.")
    print(f"Primera carga de esta prueba: {resumen['insertados']} nuevos. Total de referencia: 3.")

    run, texto = ejecutar(instancia, archivo="referencia_sin_estado.csv")
    comprobar(not run.success and "[validar] [ERROR]" in texto and "estado" in texto
              and "[REINTENTO]" not in texto and "[cargar]" not in texto,
              "La validación debía detener la carga sin reintentar.")
    comprobar(consultar_prestamos() == antes, "La prueba de estructura alteró los datos.")
    print("Fallo esperado: falta estado. La carga quedó bloqueada.")

    run, texto = ejecutar(instancia, simular=True)
    comprobar(run.success and texto.count("[leer] [REINTENTO]") == 1 and "Intento 2" in texto,
              "Revisa la recuperación tras el fallo simulado.")
    resumen = run.output_for_node("cargar")
    comprobar(resumen["insertados"] == 0 and resumen["duplicados_db"] == 3
              and consultar_prestamos() == antes, "La repetición cambió los préstamos.")
    print("Verificación completa. Un reintento, cero inserciones nuevas y tres filas idénticas.")


if __name__ == "__main__":
    with DagsterInstance.get() as instancia:
        verificar(instancia)
