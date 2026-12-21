# TIC2 · Orquestación del laboratorio de préstamos

Dagster ejecuta el trabajo `pipeline_prestamos` en tres pasos. **Leer** toma una copia del CSV, **validar** aplica las reglas de TIC1 y escribe los rechazos con su causa, y **cargar** inserta los préstamos válidos en PostgreSQL. El resumen indica cuántas filas se leyeron, cuántas pasaron la validación y cuántas se insertaron realmente.

## Ejecutar el lote de TIC1

1. Abre una terminal en la carpeta del repositorio. Necesitas Docker con Compose y los puertos locales 3000 y 5432 libres.
2. Si ya usabas el proyecto, conserva tu archivo `.env` con los valores que usaste para crear la base. Para una instalación nueva, crea un archivo llamado `.env` junto a `compose.yaml`. Escribe `POSTGRES_PASSWORD=` seguido de una contraseña local de tu elección. Por defecto el usuario es `tic2` y la base es `prestamos`. Ambos se pueden configurar con `POSTGRES_USER` y `POSTGRES_DB`.
3. Ejecuta `docker compose up --build -d`. Comprueba los servicios con `docker compose ps`.
4. Abre [Dagster](http://localhost:3000), selecciona **pipeline_prestamos**, entra a **Launchpad** y pulsa **Launch Run**. La configuración predeterminada procesa `datos/LOTE_001_prestamos.csv`.
5. Abre el paso **cargar** para ver el resumen. En la carpeta del proyecto encontrarás `salidas/LOTE_001/<id_de_ejecución>/raw/LOTE_001_prestamos.csv` y `salidas/LOTE_001/<id_de_ejecución>/rechazados_LOTE_001.csv`. Cada ejecución conserva sus propias evidencias.

| Resultado con el lote entregado | Primera ejecución en una base vacía | Segunda ejecución del mismo lote |
|---|---:|---:|
| Filas leídas | 30 | 30 |
| Filas válidas | 23 | 23 |
| Filas rechazadas | 7 | 7 |
| Préstamos nuevos insertados | 23 | 0 |
| IDs válidos que ya estaban en la base | 0 | 23 |

Los 7 rechazos son dos IDs repetidos dentro del CSV, dos fechas inválidas, un equipo inexistente, un estado no permitido y un equipo vacío. El archivo entregado por TIC1 se conserva en `tests/referencias/rechazados_LOTE_001.csv` para comparar los resultados.

Para consultar los datos desde PostgreSQL con la configuración predeterminada, ejecuta

```bash
docker compose exec postgres psql -U tic2 -d prestamos -c "SELECT * FROM public.prestamos ORDER BY id_prestamo;"
```

## Leer los logs de Dagster

Abre la ejecución en Dagster y selecciona **leer**, **validar** o **cargar**. Los mensajes en español también se guardan en `salidas/logs/<run_id>.txt` desde el primer intento de lectura. La hora está en UTC. El nombre del TXT coincide con el identificador de ejecución de Dagster. Cada ejecución tiene su propio archivo, incluso al repetir el mismo lote.

Para abrir el último registro en Windows, ejecuta en PowerShell desde la carpeta del proyecto

```powershell
$registro = Get-ChildItem .\salidas\logs\*.txt | Sort-Object LastWriteTime -Descending | Select-Object -First 1
if ($registro) { notepad.exe $registro.FullName }
```

Para seguir ese registro en la terminal mientras avanza la ejecución, usa `Get-Content $registro.FullName -Encoding UTF8 -Wait`. Sal con Ctrl+C.

| Mensaje | Qué hacer |
|---|---|
| INICIO | Confirma el lote, el archivo y el número de intento. |
| OK | Revisa las cantidades. Los préstamos que ya existían en la base se cuentan aparte. |
| AVISO | El flujo continúa. Abre el CSV indicado y consulta la columna causa_rechazo. |
| REINTENTO | Espera cinco segundos y revisa el segundo intento en el mismo TXT. |
| ERROR | Corrige el problema indicado en la tarea y lanza el flujo otra vez. |

El TXT resume las tareas del pipeline. Los detalles técnicos completos siguen disponibles en Dagster. Si la aplicación falla antes de iniciar las tareas, revisa `docker compose logs --tail=50 dagster postgres`. Si la carpeta de logs tiene problemas de escritura, Dagster muestra un aviso en la interfaz.

## Procesar otro lote

Copia el CSV en `datos/`. En el **Launchpad** puedes pegar esta configuración y cambiar el nombre del archivo y del lote.

```yaml
ops:
  leer:
    config:
      archivo: LOTE_001_prestamos.csv
      lote_id: LOTE_001
      simular_fallo_temporal: false
```

El encabezado requerido es `id_prestamo,id_equipo,fecha_prestamo,estado`. TIC1 comprueba que los IDs del préstamo y del equipo tengan valor, identifica repeticiones de préstamo en el archivo, valida la fecha con el formato `%Y-%m-%d`, y comprueba los catálogos de equipos y estados. Las causas se conservan en el orden del validador original. Un registro puede tener varias. Si falta una columna o el CSV solo contiene el encabezado, el paso **validar** falla y la carga se omite.

El catálogo de equipos admite `LAP-01`, `LAP-02`, `PROY-01`, `PROY-02` y `CAB-01`. Los estados son `Entregado` y `Devuelto`. Un ID que ya existe en PostgreSQL conserva los datos de su primera carga. El contador `duplicados_db` recoge esos casos.

También se conserva la interfaz de consola del validador de TIC1. Este comando ejecuta la misma validación y carga directamente, con las variables de conexión de Compose.

```bash
docker compose exec dagster python validar_prestamos.py --archivo datos/LOTE_001_prestamos.csv --lote LOTE_001
```

## Pruebas y recuperación

| Prueba | Procedimiento | Resultado esperado |
|---|---|---|
| Comparar con TIC1 | Ejecutar `docker compose exec dagster python -m pytest -q` | Verifica conteos, copia original y cada fila de cuarentena |
| Columna ausente | Usar `prestamos_sin_estado.csv` en el Launchpad | Falla el paso validar e identifica la columna |
| Fallo temporal de lectura | Activar `simular_fallo_temporal: true` | Dagster reintenta una vez y continúa |
| Repetir el lote | Lanzar el trabajo dos veces | La segunda ejecución informa 0 inserciones nuevas |
| Base fuera de servicio | Ejecutar `docker compose stop postgres` y lanzar el trabajo | Se conserva la cuarentena y el paso cargar reintenta y falla |
| Recuperar la carga | Ejecutar `docker compose start postgres`, esperar a que esté disponible y relanzar | Los IDs ya existentes se conservan |

Si el volumen contiene la tabla de la demostración anterior (ID entero y columna `equipo`), la primera carga conserva esa tabla en `tic2_demo.prestamos` con sus filas y crea `public.prestamos` para el formato TIC1. La migración y las inserciones se confirman en una sola transacción.

Para detener el laboratorio conservando la base y el historial de Dagster, ejecuta `docker compose down`.
