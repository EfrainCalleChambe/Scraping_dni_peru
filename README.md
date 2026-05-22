# DNI Scraper

Aplicacion Flask para buscar DNI a partir de nombres, apellido paterno y apellido materno usando `buscardniperu.com`.

La interfaz permite subir un archivo, mapear las columnas, procesar registros con Selenium y descargar resultados completos o por particiones.

## Caracteristicas

- Carga de archivos `.xlsx`, `.xls` y `.parquet`.
- Vista previa de las primeras filas antes de procesar.
- Mapeo manual de columnas de nombres y apellidos.
- Procesamiento con drivers Selenium en paralelo.
- Opcion de dividir archivos grandes en particiones.
- Panel de progreso con estadisticas, ETA, velocidad y log en tiempo real.
- Descarga del resultado completo o de cada particion terminada.

## Estructura

```text
.
|-- app.py                 # Servidor Flask principal
|-- requirements.txt       # Dependencias Python
|-- templates/
|   |-- index.html         # Interfaz web
|-- uploads/               # Archivos subidos en ejecucion
|-- outputs/               # Resultados completos generados
|-- partitions/            # Resultados por particion
|-- chunks/                # Fragmentos temporales
```

## Requisitos

- Python 3.10 o superior.
- Google Chrome instalado.
- Acceso a internet y al sitio consultado.

## Instalacion

```bash
python -m venv venv
```

En Windows:

```bash
venv\Scripts\activate
```

En macOS o Linux:

```bash
source venv/bin/activate
```

Instala las dependencias:

```bash
pip install -r requirements.txt
```

## Uso

Inicia la aplicacion:

```bash
python app.py
```

Abre el navegador en:

```text
http://localhost:5000
```

Flujo recomendado:

1. Sube un archivo Excel o Parquet.
2. Selecciona las columnas de nombres, apellido paterno y apellido materno.
3. Ajusta la cantidad de drivers y, si el archivo es grande, activa particiones.
4. Inicia el proceso.
5. Descarga los resultados desde la interfaz.

## Configuracion principal

En `app.py` puedes ajustar estos valores:

```python
HEADLESS = True
TIMEOUT = 20
PAUSA_MIN = 2.0
PAUSA_MAX = 3.5
MAX_WORKERS = 2
MAX_CONCURRENT_JOBS = 1
MAX_RETRIES = 3
PARTITION_SIZE_DEFAULT = 1000
```

## Archivos generados

Durante la ejecucion se crean archivos en:

- `uploads/`: archivos cargados por el usuario.
- `outputs/`: resultados completos.
- `partitions/`: resultados parciales descargables.
- `chunks/`: fragmentos temporales.
- `scraper_debug.log`: log de ejecucion.

Estos archivos estan ignorados por Git para evitar subir datos sensibles o pesados.

## Nota

El scraper depende de la disponibilidad y comportamiento de `buscardniperu.com`. Si el sitio cambia su estructura, tiempos de respuesta o politicas de acceso, puede ser necesario ajustar los selectores o la configuracion de espera.
