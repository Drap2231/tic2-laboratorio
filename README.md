# TIC2 · Orquestación del laboratorio de préstamos

Dagster ejecuta el trabajo `pipeline_prestamos` en tres pasos. **Leer** toma una copia del CSV, **validar** aplica las reglas de TIC1 y escribe los rechazos con su causa, y **cargar** inserta los préstamos válidos en PostgreSQL. El resumen indica cuántas filas se leyeron, cuántas pasaron la validación y cuántas se insertaron realmente.

## Etapa 2. Prueba independiente en Windows

El trabajo **referencia_etapa2** reutiliza el grafo `leer → validar → cargar` con tres préstamos sintéticos (REF-01 a REF-03). Estos IDs están reservados para las pruebas. El trabajo **pipeline_prestamos** sigue disponible para el lote de 30 filas. Ambos escriben en `public.prestamos`. Filtra por `lote_id` al comparar las pruebas.

### Preparar un entorno limpio

1. Instala Docker Desktop con contenedores Linux y abre PowerShell. Comprueba las versiones con `docker version` y `docker compose version`. Libera el puerto local 3000 si ya está en uso.
2. Descarga [la rama etapa-2](https://github.com/Drap2231/tic2-laboratorio/archive/refs/heads/etapa-2.zip), extrae el ZIP y abre la carpeta que contiene `compose.yaml`. Para aislar los volúmenes usa una carpeta de proyecto nueva, por ejemplo `laboratorio-etapa2`.
3. En esa carpeta, si es la primera instalación, ejecuta lo siguiente y completa el valor vacío de POSTGRES_PASSWORD con una contraseña local. Guarda el archivo. Si ya tienes .env, conserva los valores usados al crear la base.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad.exe .env
```

4. Comprueba la configuración, inicia los servicios y revisa su estado.

```powershell
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

Espera a que postgres muestre healthy y dagster esté en ejecución. Ante un problema, consulta `docker compose logs --tail=50 dagster postgres`. El servicio PostgreSQL se comunica por la red interna en postgres:5432. El navegador utiliza [Dagster en el puerto 3000](http://127.0.0.1:3000).

### Ejecución manual

Abre Jobs, selecciona **referencia_etapa2**, entra en **Launchpad** y ejecuta el siguiente bloque con **Launch Run**.

```yaml
ops:
  leer:
    config:
      archivo: referencia.csv
      lote_id: REF_001
      simular_fallo_temporal: false
```

| Prueba | Cambio en Launchpad | Qué observar |
|---|---|---|
| Inicial | Usa el bloque anterior | En una base nueva, 3 leídos, 3 insertados, 0 rechazados. |
| Estructura | Cambia archivo a referencia_sin_estado.csv | validar falla una vez. La carga queda bloqueada y se conservan los tres préstamos. |
| Recuperación | Restaura referencia.csv y activa simular_fallo_temporal: true | leer reintenta al cabo de 5 s. La carga reconoce los tres IDs existentes. |

Consulta el resultado después de cada ejecución con el usuario y la base predeterminados.

```powershell
docker compose exec postgres psql -U tic2 -d prestamos -c "SELECT * FROM prestamos WHERE lote_id='REF_001' ORDER BY id_prestamo;"
```

### Verificación automática y persistencia

Ejecuta `docker compose exec dagster python verificar_etapa2.py`. Este comando procesa los tres escenarios desde Python con la instancia de Dagster del laboratorio. Genera tres ejecuciones en Runs y compara los valores de PostgreSQL. La segunda ejecución debe aparecer como FAILURE por la columna ausente. Si las comprobaciones son correctas, la terminal termina con «Verificación completa». Para las pruebas unitarias usa `docker compose exec dagster python -m pytest -q`.

Anota un ID de Runs, ejecuta `docker compose down` y luego `docker compose up -d` en la misma carpeta. Cuando ambos servicios estén listos, comprueba que el ID siga visible y repite la consulta. Los volúmenes postgres_data y dagster_data conservan la base y el historial. Los CSV y TXT quedan en salidas/. Conserva los volúmenes al cerrar el laboratorio.

### Organización y versiones

- `compose.yaml`, `Dockerfile` y `.env.example` definen los servicios, la imagen Python 3.12 y la configuración de PostgreSQL 16.
- `requirements.txt` fija las versiones directas de Dagster y su servidor web (1.13.35), psycopg2-binary (2.9.13) y pytest (9.2.0).
- `pipeline.py` define el grafo y los dos trabajos. `registro.py` genera mensajes en español. Los datos de prueba están en `datos/`.
- [Registros de las pruebas](evidencias/ejecuciones.txt) obtenidos con Dagster y PostgreSQL en Linux. Se verificaron la ejecución local, la consulta de historial, el lanzamiento por API y las reglas de carga. Quedan por documentar el arranque con Docker Desktop y la reproducción independiente por otra persona.


## Ejecutar el lote de 30 filas

1. Abre una terminal en la carpeta del repositorio. Necesitas Docker con Compose y el puerto local 3000 libre.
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
