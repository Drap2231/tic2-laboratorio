"""Carga transaccional de préstamos, conservando la primera inserción por ID."""
import os

import psycopg2


def preparar_tabla(cursor):
    # Serializa la inicialización y la migración al arrancar dos lotes a la vez.
    cursor.execute("SELECT pg_advisory_xact_lock(72210402)")
    cursor.execute("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = 'prestamos'
              AND column_name = 'id_prestamo' AND data_type = 'integer'
        ) AND EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = 'prestamos'
              AND column_name = 'equipo'
        )
    """)
    if cursor.fetchone()[0]:
        cursor.execute("CREATE SCHEMA IF NOT EXISTS tic2_demo")
        cursor.execute("ALTER TABLE public.prestamos SET SCHEMA tic2_demo")
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS public.prestamos (
            id_prestamo TEXT PRIMARY KEY,
            id_equipo TEXT NOT NULL,
            fecha_prestamo DATE NOT NULL,
            estado TEXT NOT NULL,
            lote_id TEXT NOT NULL
        )
    """)


def conectar():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        port=os.getenv("POSTGRES_PORT", "5432"),
        connect_timeout=5,
    )


def cargar_datos(registros, lote_id):
    conexion = conectar()
    try:
        with conexion, conexion.cursor() as cursor:
            preparar_tabla(cursor)
            insertados = 0
            for r in registros:
                cursor.execute("""
                    INSERT INTO public.prestamos
                        (id_prestamo, id_equipo, fecha_prestamo, estado, lote_id)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (id_prestamo) DO NOTHING
                """, (r["id_prestamo"], r["id_equipo"], r["fecha_prestamo"],
                      r["estado"], lote_id))
                insertados += cursor.rowcount
    finally:
        conexion.close()
    return {"insertados": insertados, "duplicados_db": len(registros) - insertados}
