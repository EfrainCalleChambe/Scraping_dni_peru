import os
import re
import time
import random
import threading
import uuid
import logging
from datetime import datetime, timedelta
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import OrderedDict
from threading import Semaphore, Lock
import hashlib
import shutil
import traceback

import pandas as pd
from flask import Flask, render_template, request, jsonify, send_file
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.common.exceptions import TimeoutException

# ── CONFIGURACIÓN DE LOGGING ───────────────────────────────────────────────────
import sys
if sys.platform == 'win32':
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    sys.stderr.reconfigure(encoding='utf-8', errors='replace')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('scraper_debug.log', encoding='utf-8'),
        logging.StreamHandler(),
    ]
)
logger = logging.getLogger(__name__)

# ── CONFIGURACIÓN ──────────────────────────────────────────────────────────────
HEADLESS            = True
TIMEOUT             = 20
PAUSA_MIN           = 1.5
PAUSA_MAX           = 3.0
MAX_WORKERS         = 2
MAX_CONCURRENT_JOBS = 1
MAX_RETRIES         = 3
PARTITION_SIZE_DEFAULT = 1000

URL = 'https://dniperu.com/buscar-dni-por-nombre/'

# ── CONFIGURACIÓN DE PROXY (mismo que usaste antes) ────────────────────────────
PROXY = "http://mikasa.inei.gob.pe:3128"
os.environ['HTTP_PROXY'] = PROXY
os.environ['HTTPS_PROXY'] = PROXY
os.environ['http_proxy'] = PROXY
os.environ['https_proxy'] = PROXY
os.environ['no_proxy'] = 'localhost,127.0.0.1'
os.environ['NO_PROXY'] = 'localhost,127.0.0.1'

logger.info(f"Proxy configurado: {PROXY}")

UPLOAD_FOLDER    = Path('uploads')
OUTPUT_FOLDER    = Path('outputs')
PARTITION_FOLDER = Path('partitions')
for _d in (UPLOAD_FOLDER, OUTPUT_FOLDER, PARTITION_FOLDER):
    _d.mkdir(exist_ok=True)

app = Flask(__name__)
app.config['MAX_CONTENT_LENGTH'] = 500 * 1024 * 1024
app.config['SEND_FILE_MAX_AGE_DEFAULT'] = 0

# ── ESTADO GLOBAL ──────────────────────────────────────────────────────────────
jobs: dict[str, dict] = {}
job_semaphore    = Semaphore(MAX_CONCURRENT_JOBS)
file_lock        = Lock()
processing_files: set = set()

# ── CACHÉ THREAD-SAFE ──────────────────────────────────────────────────────────
class ResultCache:
    def __init__(self, max_size=3000):
        self._cache: OrderedDict = OrderedDict()
        self._lock  = Lock()
        self._max   = max_size

    def get(self, key):
        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
                return self._cache[key]
        return None

    def set(self, key, value):
        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
            self._cache[key] = value
            if len(self._cache) > self._max:
                self._cache.popitem(last=False)

    def clear(self):
        with self._lock:
            self._cache.clear()

result_cache = ResultCache()

# ── RUTA DEL CHROMEDRIVER LOCAL (misma que usaste antes) ───────────────────────
def _get_chromedriver_path():
    """Busca ChromeDriver en las mismas ubicaciones que tu scraper anterior"""
    possible_paths = [
        r"C:\chromedriver-win64\chromedriver.exe",
        r"C:\chromedriver\chromedriver.exe",
        r"C:\Users\dnce72\Downloads\chromedriver-win64\chromedriver.exe",
        r"C:\Users\dnce72\chromedriver.exe",
    ]
    
    for path in possible_paths:
        if Path(path).exists():
            logger.info(f"ChromeDriver encontrado: {path}")
            return path
    
    # Buscar en PATH
    chromedriver_path = shutil.which('chromedriver') or shutil.which('chromedriver.exe')
    if chromedriver_path:
        logger.info(f"ChromeDriver encontrado en PATH: {chromedriver_path}")
        return chromedriver_path
    
    raise Exception(
        "ChromeDriver no encontrado. Por favor, descárgalo de "
        "https://googlechromelabs.github.io/chrome-for-testing/ "
        "y coloca chromedriver.exe en C:\\chromedriver-win64\\"
    )

# ── DRIVER (usa ChromeDriver local, NO webdriver-manager) ──────────────────────
_driver_lock = Lock()
CHROMEDRIVER_PATH = _get_chromedriver_path()

def _make_driver():
    opt = Options()
    if HEADLESS:
        opt.add_argument('--headless=new')
    
    # Configuración del proxy (misma que en tu scraper anterior)
    opt.add_argument(f'--proxy-server={PROXY}')
    opt.add_argument('--ignore-certificate-errors')
    opt.add_argument('--ignore-ssl-errors')
    opt.add_argument('--allow-insecure-localhost')
    
    # Configuraciones estándar
    opt.add_argument('--no-sandbox')
    opt.add_argument('--disable-dev-shm-usage')
    opt.add_argument('--disable-gpu')
    opt.add_argument('--window-size=1280,900')
    opt.add_argument('--disable-blink-features=AutomationControlled')
    opt.add_argument('--disable-notifications')
    opt.add_argument('--disable-infobars')
    opt.add_argument('--disable-extensions')
    opt.add_argument('--log-level=3')
    opt.add_argument(
        '--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
        'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
    )
    
    opt.add_experimental_option('excludeSwitches', ['enable-automation'])
    opt.add_experimental_option('useAutomationExtension', False)

    with _driver_lock:
        service = Service(CHROMEDRIVER_PATH)
        driver = webdriver.Chrome(service=service, options=opt)
        driver.set_page_load_timeout(TIMEOUT)
        time.sleep(1)
    return driver

# ── I/O ────────────────────────────────────────────────────────────────────────
def leer_archivo(path: Path) -> pd.DataFrame:
    ext = path.suffix.lower()
    if ext == '.parquet':
        df = pd.read_parquet(path, engine='pyarrow')
    elif ext in ('.xlsx', '.xls'):
        df = pd.read_excel(path, dtype=str)
    else:
        raise ValueError(f'Formato no soportado: {ext}')
    df = df.reset_index(drop=True)
    if 'index' in df.columns:
        df = df.drop(columns=['index'])
    df = df.astype(str).replace('nan', '')
    df.columns = [str(c).strip().upper() for c in df.columns]
    logger.info(f"Leído {len(df)} filas: {list(df.columns)}")
    return df

def guardar_df(df: pd.DataFrame, path: Path):
    df = df.reset_index(drop=True)
    if path.suffix.lower() == '.parquet':
        df.to_parquet(path, index=False, engine='pyarrow')
    else:
        df.to_excel(path, index=False, engine='openpyxl')
    logger.info(f"Guardado: {path}  ({len(df)} filas)")

# ── SCRAPER ────────────────────────────────────────────────────────────────────
def _norm(x): 
    return re.sub(r'\s+', ' ', str(x).strip().upper())

def _clave(n, p, m): 
    return f'{_norm(n)}|{_norm(p)}|{_norm(m)}'

def buscar_dnis(driver, nombres, ap_pat, ap_mat):
    """Busca DNIs en dniperu.com"""
    try:
        driver.get(URL)
        time.sleep(2)
        
        # Esperar formulario
        wait = WebDriverWait(driver, TIMEOUT)
        wait.until(EC.presence_of_element_located((By.ID, 'search-form')))
        
        # Limpiar y llenar campos
        campos = [
            ('nombres', nombres),
            ('apellido_paterno', ap_pat),
            ('apellido_materno', ap_mat)
        ]
        
        for name, valor in campos:
            campo = driver.find_element(By.NAME, name)
            campo.clear()
            campo.send_keys(str(valor))
            time.sleep(0.3)
        
        # Click en buscar
        boton = driver.find_element(By.ID, 'search-button')
        boton.click()
        
        # Esperar a que desaparezca el loading
        time.sleep(2)
        try:
            wait.until(EC.invisibility_of_element_located((By.CSS_SELECTOR, '.loading-container')))
        except:
            pass
        time.sleep(1)
        
        # Extraer resultados
        resultados = []
        items = driver.find_elements(By.CSS_SELECTOR, '.result-item')
        
        for item in items:
            try:
                texto = item.text
                # Extraer DNI usando regex
                dni_match = re.search(r'Número de DNI:\s*(\d{8})', texto)
                nombre_match = re.search(r'Nombres y Apellidos:\s*(.+?)(?:\n|$)', texto)
                
                if dni_match:
                    dni = dni_match.group(1)
                    nombre = nombre_match.group(1).strip() if nombre_match else ''
                    resultados.append({'dni': dni, 'nombre_completo': nombre})
            except Exception as e:
                logger.warning(f"Error extrayendo resultado: {e}")
        
        if not resultados:
            return 'SIN_RESULTADOS', [], ''
        return 'OK', resultados, ''
        
    except TimeoutException:
        return 'ERROR', [], 'Timeout esperando la página'
    except Exception as e:
        return 'ERROR', [], str(e)[:100]

def buscar_con_reintento(driver, n, p, m):
    for attempt in range(MAX_RETRIES):
        s, r, msg = buscar_dnis(driver, n, p, m)
        if s in ('OK', 'SIN_RESULTADOS'):
            return s, r, msg
        if attempt < MAX_RETRIES - 1:
            logger.warning(f"Reintento {attempt+1}: {n} {p}")
            time.sleep(2)
    return 'ERROR', [], f'Falló {MAX_RETRIES} intentos'

def construir_wide(df_madre, df_long):
    if df_long.empty:
        return df_madre.copy()
    dl = df_long.copy()
    dl['rank'] = dl['rank'].astype(int)
    dl = dl.sort_values(['_clave', 'rank'])
    dw = dl.pivot(index='_clave', columns='rank', values='dni')
    dw.columns = [f'DNI_{c}' for c in dw.columns]
    nw = dl.pivot(index='_clave', columns='rank', values='nombre_completo_resultado')
    nw.columns = [f'NOMBRE_COMPLETO_{c}' for c in nw.columns]
    wide = dw.reset_index().merge(nw.reset_index(), on='_clave', how='left')
    return df_madre.merge(wide, on='_clave', how='left')

# ── WORKER ─────────────────────────────────────────────────────────────────────
def _worker(worker_id, claves, job, progress_lock, inicio_global, total_global):
    driver = None
    rows_m, rows_l = [], []
    try:
        driver = _make_driver()
    except Exception as e:
        logger.error(f"[W{worker_id}] No pudo crear driver: {e}")
        for c in claves:
            rows_m.append({
                '_clave': c['_clave'], 'nombres': c['_NOM'],
                'apellido_paterno': c['_PAT'], 'apellido_materno': c['_MAT'],
                'status': 'ERROR', 'n_resultados': '0',
                'fecha_consulta': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'error_msg': str(e)[:120],
            })
        cols_m = ['_clave','nombres','apellido_paterno','apellido_materno',
                  'status','n_resultados','fecha_consulta','error_msg']
        return pd.DataFrame(rows_m, columns=cols_m), pd.DataFrame(
            columns=['_clave','rank','dni','nombre_completo_resultado'])

    for item in claves:
        if job.get('cancel'):
            break
        key = item['_clave']
        cached = result_cache.get(key)
        if cached:
            status, resultados = cached['status'], cached['resultados']
            msg = ''
        else:
            status, resultados, msg = buscar_con_reintento(
                driver, item['_NOM'], item['_PAT'], item['_MAT'])
            result_cache.set(key, {'status': status, 'resultados': resultados})

        n_res = len(resultados)
        rows_m.append({
            '_clave': key, 'nombres': item['_NOM'],
            'apellido_paterno': item['_PAT'], 'apellido_materno': item['_MAT'],
            'status': status, 'n_resultados': str(n_res),
            'fecha_consulta': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'error_msg': msg,
        })
        for i, r in enumerate(resultados, 1):
            rows_l.append({'_clave': key, 'rank': i,
                           'dni': r['dni'],
                           'nombre_completo_resultado': r['nombre_completo']})

        with progress_lock:
            job['procesados_global'] += 1
            done = job['procesados_global']
            if status == 'OK':       job['ok_count']  += 1
            elif status == 'SIN_RESULTADOS': job['sin_count'] += 1
            else:                    job['err_count'] += 1
            elapsed = time.time() - inicio_global
            if done > 0:
                por_item = elapsed / done
                job['eta'] = str(timedelta(seconds=int(por_item * (total_global - done))))
                job['velocidad'] = f'{por_item:.1f}s/consulta'
            icono = '[OK]' if status == 'OK' else ('[--]' if status == 'SIN_RESULTADOS' else '[ERR]')
            job['log'].append(f'{icono} {item["_NOM"]} {item["_PAT"]}: {n_res} resultado(s)')
            if len(job['log']) > 300:
                job['log'] = job['log'][-300:]

        time.sleep(random.uniform(PAUSA_MIN, PAUSA_MAX))

    try: driver.quit()
    except Exception: pass

    cols_m = ['_clave','nombres','apellido_paterno','apellido_materno',
              'status','n_resultados','fecha_consulta','error_msg']
    cols_l = ['_clave','rank','dni','nombre_completo_resultado']
    return (
        pd.DataFrame(rows_m, columns=cols_m) if rows_m else pd.DataFrame(columns=cols_m),
        pd.DataFrame(rows_l, columns=cols_l) if rows_l else pd.DataFrame(columns=cols_l),
    )

# ── PROCESAR UNA PARTICIÓN ─────────────────────────────────────────────────────
def procesar_particion(
    job_id, part_idx, df_part,
    col_n, col_p, col_m,
    n_workers, progress_lock,
    inicio_global, total_global_claves,
):
    job = jobs[job_id]
    part_info = job['partitions'][part_idx]
    part_info['status'] = 'running'
    part_info['started_at'] = datetime.now().strftime('%H:%M:%S')
    job['log'].append(f'--- Partición {part_idx+1}/{len(job["partitions"])} iniciada '
                      f'({len(df_part):,} filas) ---')

    # Preparar columnas temporales
    df = df_part.copy()
    df['_NOM'] = df[col_n].fillna('').str.strip()
    df['_PAT'] = df[col_p].fillna('').str.strip()
    df['_MAT'] = df[col_m].fillna('').str.strip()
    df['_clave'] = df.apply(lambda r: _clave(r['_NOM'], r['_PAT'], r['_MAT']), axis=1)

    claves_unicas = (
        df[['_clave','_NOM','_PAT','_MAT']]
        .drop_duplicates('_clave')
        .to_dict('records')
    )
    total_claves = len(claves_unicas)
    part_info['total_claves'] = total_claves

    # Repartir claves entre workers
    actual_workers = min(n_workers, total_claves, 4)
    chunk_w = (total_claves + actual_workers - 1) // actual_workers
    worker_chunks = [
        claves_unicas[i*chunk_w:(i+1)*chunk_w]
        for i in range(actual_workers)
        if claves_unicas[i*chunk_w:(i+1)*chunk_w]
    ]

    dfs_m, dfs_l = [], []
    with ThreadPoolExecutor(max_workers=len(worker_chunks)) as pool:
        futures = {
            pool.submit(_worker, wid+1, wchunk, job, progress_lock,
                        inicio_global, total_global_claves): wid
            for wid, wchunk in enumerate(worker_chunks)
        }
        for future in as_completed(futures):
            if job.get('cancel'):
                break
            try:
                dm, dl = future.result()
                dfs_m.append(dm); dfs_l.append(dl)
            except Exception as e:
                logger.error(f"Worker error en partición {part_idx+1}: {e}")

    df_madre = pd.concat(dfs_m, ignore_index=True) if dfs_m else pd.DataFrame()
    df_long  = pd.concat(dfs_l, ignore_index=True) if dfs_l else pd.DataFrame()

    # Unir resultados al df original
    if not df_madre.empty:
        df_wide = construir_wide(df_madre, df_long)
        cols_extra = [c for c in df_wide.columns if c not in ('_clave',)]
        df = df.merge(df_wide[['_clave'] + [c for c in cols_extra if c not in df.columns]],
                      on='_clave', how='left')

    # Limpiar cols temporales
    df = df.drop(columns=[c for c in ('_NOM','_PAT','_MAT','_clave') if c in df.columns])

    # Guardar partición
    out_name = f'{job_id}_particion_{part_idx+1:03d}.parquet'
    out_path = PARTITION_FOLDER / out_name
    guardar_df(df, out_path)

    ok_c  = int((df_madre['status'] == 'OK').sum()) if not df_madre.empty else 0
    sin_c = int((df_madre['status'] == 'SIN_RESULTADOS').sum()) if not df_madre.empty else 0
    err_c = int((df_madre['status'] == 'ERROR').sum()) if not df_madre.empty else 0

    part_info.update({
        'status':      'done',
        'output_path': str(out_path),
        'filename':    out_name,
        'rows':        len(df),
        'ok_count':    ok_c,
        'sin_count':   sin_c,
        'err_count':   err_c,
        'finished_at': datetime.now().strftime('%H:%M:%S'),
    })
    job['log'].append(
        f'--- Partición {part_idx+1} LISTA para descargar '
        f'(OK:{ok_c}, Sin:{sin_c}, Err:{err_c}) ---'
    )
    logger.info(f"[{job_id}] Partición {part_idx+1} completada → {out_path}")
    return df

# ── ORQUESTADOR PRINCIPAL ──────────────────────────────────────────────────────
def run_scraper(job_id, file_path, col_n, col_p, col_m, file_hash, config):
    logger.info(f"[{job_id}] === INICIO ===")
    job = jobs[job_id]
    job['status']           = 'running'
    job['log']              = []
    job['procesados_global'] = 0
    job['ok_count']         = 0
    job['sin_count']        = 0
    job['err_count']        = 0

    inicio = time.time()
    progress_lock = Lock()

    try:
        df_original = leer_archivo(file_path)
        total_filas = len(df_original)
        job['log'].append(f'Archivo: {total_filas:,} filas · {len(df_original.columns)} columnas')

        # Validar columnas
        col_n_u, col_p_u, col_m_u = col_n.upper(), col_p.upper(), col_m.upper()
        for c in (col_n_u, col_p_u, col_m_u):
            if c not in df_original.columns:
                raise ValueError(f"Columna no encontrada: '{c}'. Disponibles: {list(df_original.columns)}")

        # Calcular total de claves únicas (para ETA global)
        df_tmp = df_original.copy()
        df_tmp['_clave'] = df_tmp.apply(
            lambda r: _clave(r[col_n_u], r[col_p_u], r[col_m_u]), axis=1)
        total_claves_global = df_tmp['_clave'].nunique()
        job['total'] = total_claves_global
        del df_tmp

        # Definir particiones
        part_size   = max(1, config.get('partition_size', PARTITION_SIZE_DEFAULT))
        use_parts   = config.get('use_partitions', False) and total_filas > part_size
        n_workers   = max(1, min(4, config.get('max_workers', MAX_WORKERS)))

        if use_parts:
            indices = list(range(0, total_filas, part_size))
            n_parts = len(indices)
            job['log'].append(f'Modo particionado: {n_parts} particiones de ~{part_size:,} filas')
        else:
            indices = [0]
            n_parts = 1
            job['log'].append(f'Procesando archivo completo ({total_filas:,} filas)')

        # Inicializar metadata de particiones
        job['partitions'] = []
        for i, start in enumerate(indices):
            end = min(start + part_size, total_filas) if use_parts else total_filas
            job['partitions'].append({
                'index':       i,
                'num':         i + 1,
                'total':       n_parts,
                'start_row':   start,
                'end_row':     end,
                'rows':        end - start,
                'status':      'pending',
                'output_path': None,
                'filename':    None,
                'ok_count':    0,
                'sin_count':   0,
                'err_count':   0,
                'total_claves': 0,
                'started_at':  None,
                'finished_at': None,
            })

        # Procesar particiones UNA POR UNA
        dfs_resultados = []
        for i, start in enumerate(indices):
            if job.get('cancel'):
                job['status'] = 'cancelled'
                job['log'].append('Proceso cancelado.')
                break

            end      = job['partitions'][i]['end_row']
            df_part  = df_original.iloc[start:end].reset_index(drop=True)

            df_res = procesar_particion(
                job_id, i, df_part,
                col_n_u, col_p_u, col_m_u,
                n_workers, progress_lock,
                inicio, total_claves_global,
            )
            dfs_resultados.append(df_res)

        # Resultado combinado final
        if not job.get('cancel') and len(dfs_resultados) > 1:
            job['log'].append('Combinando todas las particiones en archivo final...')
            df_final   = pd.concat(dfs_resultados, ignore_index=True)
            final_path = OUTPUT_FOLDER / f'{job_id}_resultado_completo.parquet'
            guardar_df(df_final, final_path)
            job['output_path'] = str(final_path)
            job['log'].append(f'Archivo completo disponible para descarga.')
        elif dfs_resultados:
            job['output_path'] = job['partitions'][0]['output_path']

        if job['status'] != 'cancelled':
            elapsed = str(timedelta(seconds=int(time.time() - inicio)))
            job['status']        = 'done'
            job['elapsed_total'] = elapsed
            job['log'].append(
                f'COMPLETADO en {elapsed} — '
                f'OK:{job["ok_count"]:,} Sin:{job["sin_count"]:,} Err:{job["err_count"]:,}'
            )
            logger.info(f"[{job_id}] Completado en {elapsed}")

    except Exception as e:
        logger.error(f"[{job_id}] FATAL: {e}\n{traceback.format_exc()}")
        job['status'] = 'error'
        job['error']  = str(e)
        job['log'].append(f'ERROR FATAL: {e}')
    finally:
        with file_lock:
            processing_files.discard(file_hash)
        try:
            job_semaphore.release()
        except ValueError:
            pass

# ── FLASK ROUTES ───────────────────────────────────────────────────────────────
@app.route('/')
def index():
    return render_template('index.html')

@app.route('/upload', methods=['POST'])
def upload():
    f = request.files.get('file')
    if not f:
        return jsonify({'error': 'No se recibió archivo'}), 400
    ext = Path(f.filename).suffix.lower()
    if ext not in ('.xlsx', '.xls', '.parquet'):
        return jsonify({'error': f'Formato no soportado: {ext}'}), 400
    job_id    = str(uuid.uuid4())[:8]
    file_path = UPLOAD_FOLDER / f'{job_id}_{f.filename}'
    f.save(file_path)
    try:
        df      = leer_archivo(file_path)
        columns = list(df.columns)
        preview = []
        for i in range(min(3, len(df))):
            preview.append({col: str(df.iloc[i][col]).strip() for col in columns})
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    return jsonify({
        'job_id':    job_id,
        'filename':  f.filename,
        'rows':      len(df),
        'columns':   columns,
        'preview':   preview,
        'file_info': {
            'format':        ext,
            'size_mb':       round(file_path.stat().st_size / (1024**2), 2),
            'rows':          len(df),
            'columns_count': len(columns),
        }
    })

@app.route('/process', methods=['POST'])
def process():
    data    = request.get_json()
    job_id  = data.get('job_id')
    col_n   = data.get('col_nombres', '')
    col_p   = data.get('col_ap_pat', '')
    col_m   = data.get('col_ap_mat', '')
    config  = {
        'max_workers':     max(1, min(4, int(data.get('max_workers', MAX_WORKERS)))),
        'use_partitions':  bool(data.get('use_partitions', False)),
        'partition_size':  max(100, int(data.get('partition_size', PARTITION_SIZE_DEFAULT))),
    }
    matches = list(UPLOAD_FOLDER.glob(f'{job_id}_*'))
    if not matches:
        return jsonify({'error': 'Archivo no encontrado'}), 404
    file_path = matches[0]
    file_hash = hashlib.md5(file_path.read_bytes()).hexdigest()
    with file_lock:
        if file_hash in processing_files:
            return jsonify({'error': 'Este archivo ya está siendo procesado'}), 409
        processing_files.add(file_hash)
    if not job_semaphore.acquire(blocking=False):
        with file_lock:
            processing_files.discard(file_hash)
        return jsonify({'error': f'Máximo {MAX_CONCURRENT_JOBS} proceso(s) activo(s). Espera.'}), 429
    jobs[job_id] = {
        'status':           'starting',
        'procesados_global': 0,
        'total':            0,
        'eta':              '—',
        'velocidad':        '—',
        'ok_count':         0,
        'sin_count':        0,
        'err_count':        0,
        'log':              [],
        'partitions':       [],
        'output_path':      None,
        'cancel':           False,
        'elapsed_total':    '—',
        'file_hash':        file_hash,
        'error':            '',
    }
    threading.Thread(
        target=run_scraper,
        args=(job_id, file_path, col_n, col_p, col_m, file_hash, config),
        daemon=True,
    ).start()
    return jsonify({'ok': True, 'job_id': job_id})

@app.route('/status/<job_id>')
def status(job_id):
    job = jobs.get(job_id)
    if not job:
        return jsonify({'error': 'Job no encontrado'}), 404
    total = max(job.get('total', 1), 1)
    done  = job.get('procesados_global', 0)
    return jsonify({
        'status':        job.get('status'),
        'procesados':    done,
        'total':         total,
        'porcentaje':    min(100, round(done / total * 100)),
        'eta':           job.get('eta', '—'),
        'velocidad':     job.get('velocidad', '—'),
        'ok_count':      job.get('ok_count', 0),
        'sin_count':     job.get('sin_count', 0),
        'err_count':     job.get('err_count', 0),
        'log':           job.get('log', []),
        'output_path':   job.get('output_path'),
        'elapsed_total': job.get('elapsed_total', '—'),
        'error':         job.get('error', ''),
        'partitions':    [
            {k: v for k, v in p.items() if k != 'output_path'}
            for p in job.get('partitions', [])
        ],
    })

@app.route('/cancel/<job_id>', methods=['POST'])
def cancel(job_id):
    job = jobs.get(job_id)
    if job:
        job['cancel'] = True
    return jsonify({'ok': True})

@app.route('/download/<job_id>')
def download(job_id):
    job = jobs.get(job_id)
    if not job or not job.get('output_path'):
        return 'No disponible', 404
    path = Path(job['output_path'])
    if not path.exists():
        return 'Archivo no encontrado', 404
    return send_file(path, as_attachment=True, download_name=path.name)

@app.route('/download_partition/<job_id>/<int:part_num>')
def download_partition(job_id, part_num):
    job = jobs.get(job_id)
    if not job:
        return 'Job no encontrado', 404
    parts = job.get('partitions', [])
    match = next((p for p in parts if p['num'] == part_num), None)
    if not match or match['status'] != 'done' or not match.get('output_path'):
        return 'Partición no disponible aún', 404
    path = Path(match['output_path'])
    if not path.exists():
        return 'Archivo no encontrado', 404
    return send_file(path, as_attachment=True, download_name=match['filename'])

@app.route('/cleanup', methods=['POST'])
def cleanup():
    result_cache.clear()
    for f in PARTITION_FOLDER.glob('*'):
        try: f.unlink()
        except Exception: pass
    return jsonify({'ok': True})

if __name__ == '__main__':
    print("=" * 65)
    print("  DNI Scraper  —  dniperu.com")
    print("  http://localhost:5002")
    print(f"  ChromeDriver: {CHROMEDRIVER_PATH}")
    print(f"  Proxy: {PROXY}")
    print(f"  Workers: {MAX_WORKERS} drivers por partición")
    print(f"  Headless: {'Sí' if HEADLESS else 'No'}")
    print("=" * 65)
    app.run(debug=True, port=5002, threaded=True)