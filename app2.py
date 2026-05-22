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
from threading import Semaphore
import hashlib

import pandas as pd
from flask import Flask, render_template, request, jsonify, send_file

# ── CONFIGURACIÓN DE LOGGING ──────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('scraper_debug.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ── CONFIGURACIÓN OPTIMIZADA ──────────────────────────────────────────────────
HEADLESS         = True          # Sin ventana visible
TIMEOUT          = 12            # Reducido de 25 a 12 segundos
PAUSA_MIN        = 1.0           # Reducido de 3 a 1 segundo
PAUSA_MAX        = 2.0           # Reducido de 6 a 2 segundos
GUARDAR_CADA     = 20            # Guardar cada 20 consultas (menos I/O)
MAX_WORKERS      = 3             # Procesamiento paralelo (3 hilos simultáneos)
MAX_CONCURRENT_JOBS = 3          # Máximo de procesos concurrentes
URL              = 'https://buscardniperu.com/buscar-dni-por-nombres/'

UPLOAD_FOLDER = Path('uploads')
OUTPUT_FOLDER = Path('outputs')
UPLOAD_FOLDER.mkdir(exist_ok=True)
OUTPUT_FOLDER.mkdir(exist_ok=True)

app = Flask(__name__)
app.config['MAX_CONTENT_LENGTH'] = 50 * 1024 * 1024

# ── CONFIGURACIÓN DE PROXY PARA RED INEI ───────────────────────────────────────
PROXY = "http://mikasa.inei.gob.pe:3128"
os.environ['HTTP_PROXY'] = PROXY
os.environ['HTTPS_PROXY'] = PROXY
os.environ['http_proxy'] = PROXY
os.environ['https_proxy'] = PROXY
os.environ['no_proxy'] = 'localhost,127.0.0.1'
os.environ['NO_PROXY'] = 'localhost,127.0.0.1'

logger.info(f"✅ Proxy configurado: {PROXY}")

# Estado global de trabajos
jobs: dict[str, dict] = {}

# ── CONTROL DE PROCESOS CONCURRENTES ──────────────────────────────────────────
job_semaphore = Semaphore(MAX_CONCURRENT_JOBS)
processing_files = set()
file_lock = threading.Lock()

# ── CACHÉ DE RESULTADOS (evita consultas repetidas) ───────────────────────────
class ResultCache:
    """Caché LRU para resultados de búsqueda"""
    def __init__(self, max_size=100):
        self.cache = OrderedDict()
        self.max_size = max_size
    
    def get(self, key):
        if key in self.cache:
            self.cache.move_to_end(key)
            return self.cache[key]
        return None
    
    def set(self, key, value):
        if key in self.cache:
            self.cache.move_to_end(key)
        self.cache[key] = value
        if len(self.cache) > self.max_size:
            self.cache.popitem(last=False)
    
    def clear(self):
        self.cache.clear()

result_cache = ResultCache(max_size=200)

# ── DRIVER CON CHROMEDRIVER LOCAL Y PROXY ─────────────────────────────────────
def _make_driver():
    """Crea driver usando ChromeDriver con proxy del INEI"""
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.chrome.service import Service
    from pathlib import Path
    
    # Buscar ChromeDriver en múltiples ubicaciones
    possible_paths = [
        r"C:\chromedriver-win64\chromedriver.exe",
        r"C:\chromedriver\chromedriver.exe",
        r"C:\Users\dnce72\Downloads\chromedriver-win64\chromedriver.exe",
    ]
    
    chromedriver_path = None
    for path in possible_paths:
        if Path(path).exists():
            chromedriver_path = path
            break
    
    if not chromedriver_path:
        raise Exception(f"❌ ChromeDriver no encontrado. Busqué en: {possible_paths}")
    
    opt = Options()
    
    if HEADLESS:
        opt.add_argument('--headless=new')
    
    # Configuración del proxy
    opt.add_argument(f'--proxy-server={PROXY}')
    opt.add_argument('--ignore-certificate-errors')
    opt.add_argument('--ignore-ssl-errors')
    opt.add_argument('--allow-insecure-localhost')
    
    # Optimizaciones de velocidad
    opt.add_argument('--disable-dev-shm-usage')
    opt.add_argument('--disable-gpu')
    opt.add_argument('--window-size=1280,900')
    opt.add_argument('--disable-blink-features=AutomationControlled')
    opt.add_argument('--disable-notifications')
    opt.add_argument('--disable-infobars')
    opt.add_argument('--disable-extensions')
    opt.add_argument('--no-sandbox')
    opt.add_argument('--disable-features=VizDisplayCompositor')
    opt.add_argument('--disable-logging')
    opt.add_argument('--log-level=3')
    opt.add_argument('--silent')
    
    # User-Agent optimizado
    opt.add_argument(
        '--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
        'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36'
    )
    
    service = Service(chromedriver_path)
    driver = webdriver.Chrome(service=service, options=opt)
    driver.set_page_load_timeout(TIMEOUT)
    
    return driver

# ── UTILIDADES JS OPTIMIZADAS ─────────────────────────────────────────────────
def _js_limpiar_overlays(driver):
    driver.execute_script("""
        const selectors = ['iframe','[id*="ads"]','[class*="ads"]','.fc-consent-root',
                          '.fc-overlay','.modal','.popup','[role="dialog"]'];
        selectors.forEach(sel => document.querySelectorAll(sel).forEach(e => e.remove()));
    """)

def _js_aceptar_cookies(driver):
    driver.execute_script("""
        const btn = Array.from(document.querySelectorAll('button')).find(
            x => ['acept','ok','entendido'].some(t => (x.innerText||'').toLowerCase().includes(t))
        );
        if (btn) btn.click();
    """)

def _js_click_buscar(driver):
    return driver.execute_script("""
        const btn = document.querySelector('button.btn-danger');
        if (!btn) return false;
        btn.scrollIntoView({block:'center'});
        btn.click();
        return true;
    """)

def _construir_clave(nombres, ap_pat, ap_mat):
    def norm(x):
        x = str(x).strip().upper()
        return re.sub(r'\s+', ' ', x)
    return f'{norm(nombres)}|{norm(ap_pat)}|{norm(ap_mat)}'

# ── SCRAPER INDIVIDUAL OPTIMIZADO ─────────────────────────────────────────────
def buscar_dnis(driver, nombres, ap_pat, ap_mat):
    """Búsqueda optimizada sin esperas innecesarias"""
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC
    from selenium.common.exceptions import TimeoutException
    
    try:
        driver.get(URL)
        time.sleep(0.8)  # Reducido de 2 a 0.8 segundos
        
        # Limpiar overlays (solo una vez)
        _js_limpiar_overlays(driver)
        _js_aceptar_cookies(driver)

        wait = WebDriverWait(driver, TIMEOUT)
        wait.until(EC.presence_of_element_located((By.NAME, 'ap_pat')))

        # Llenar campos rápidamente
        for campo_name, valor in [('ap_pat', ap_pat), ('ap_mat', ap_mat), ('nombres', nombres)]:
            campo = driver.find_element(By.NAME, campo_name)
            campo.clear()
            campo.send_keys(str(valor))

        time.sleep(0.2)  # Reducido de 0.8 a 0.2 segundos

        if not _js_click_buscar(driver):
            return 'ERROR', [], 'No se encontró botón Buscar'

        # Esperar resultados (timeout reducido)
        wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, '.resultados table tbody')))
        time.sleep(0.3)  # Reducido de 1 a 0.3 segundos

        # Extraer resultados
        filas = driver.find_elements(By.CSS_SELECTOR, '.resultados table tbody tr')
        resultados = []
        for f in filas:
            celdas = f.find_elements(By.TAG_NAME, 'td')
            if len(celdas) >= 4:
                dni = celdas[0].text.strip()
                nombre = f"{celdas[1].text} {celdas[2].text} {celdas[3].text}".strip()
                if dni.isdigit():
                    resultados.append({'dni': dni, 'nombre_completo': nombre})

        return ('OK', resultados, '') if resultados else ('SIN_RESULTADOS', [], '')

    except TimeoutException:
        return 'ERROR', [], 'Timeout'
    except Exception as e:
        return 'ERROR', [], str(e)[:100]

# ── CONSTRUIR WIDE ────────────────────────────────────────────────────────────
def construir_wide(df_madre, df_long):
    if df_long.empty:
        return df_madre.copy()
    df_long = df_long.copy()
    df_long['rank'] = df_long['rank'].astype(int)
    df_long = df_long.sort_values(['clave_busqueda', 'rank'])

    dni_wide = df_long.pivot(index='clave_busqueda', columns='rank', values='dni')
    dni_wide.columns = [f'DNI_{int(c)}' for c in dni_wide.columns]
    dni_wide = dni_wide.reset_index()

    nom_wide = df_long.pivot(index='clave_busqueda', columns='rank', values='nombre_completo_resultado')
    nom_wide.columns = [f'NOMBRE_COMPLETO_{int(c)}' for c in nom_wide.columns]
    nom_wide = nom_wide.reset_index()

    wide = dni_wide.merge(nom_wide, on='clave_busqueda', how='left')
    return df_madre.merge(wide, on='clave_busqueda', how='left')

# ── FUNCIÓN PRINCIPAL DEL SCRAPER (VERSIÓN PARALELA OPTIMIZADA) ────────────────
def procesar_clave(driver, fila, clave, idx, total):
    """Procesa una clave individual (para usar en paralelo)"""
    nombres = fila['NOMBRES']
    ap_pat = fila['APELLIDO_PATERNO']
    ap_mat = fila['APELLIDO_MATERNO']
    
    # Verificar caché
    cache_key = _construir_clave(nombres, ap_pat, ap_mat)
    cached = result_cache.get(cache_key)
    if cached:
        return {
            'clave': clave, 'idx': idx, 'total': total,
            'nombres': nombres, 'ap_pat': ap_pat, 'ap_mat': ap_mat,
            'status': cached['status'], 'n_resultados': cached['n_resultados'],
            'fecha_consulta': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'error_msg': cached.get('error_msg', ''),
            'resultados': cached['resultados'], 'from_cache': True
        }
    
    # Búsqueda normal
    status, resultados, error_msg = buscar_dnis(driver, nombres, ap_pat, ap_mat)
    n_res = len(resultados)
    
    # Guardar en caché
    result_cache.set(cache_key, {
        'status': status, 'n_resultados': n_res,
        'resultados': resultados, 'error_msg': error_msg
    })
    
    return {
        'clave': clave, 'idx': idx, 'total': total,
        'nombres': nombres, 'ap_pat': ap_pat, 'ap_mat': ap_mat,
        'status': status, 'n_resultados': n_res,
        'fecha_consulta': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'error_msg': error_msg, 'resultados': resultados, 'from_cache': False
    }

def run_scraper(job_id: str, file_path: Path, col_nombres: str, col_ap_pat: str, col_ap_mat: str, file_hash: str = None):
    """Versión paralela y optimizada del scraper"""
    logger.info(f"=== INICIANDO SCRAPER OPTIMIZADO para job {job_id} ===")
    
    job = jobs[job_id]
    job['status'] = 'running'
    job['log'] = []
    job['log'].append(f'🟢 Iniciando scraper optimizado (paralelo x{MAX_WORKERS})')
    
    inicio_total = time.time()

    try:
        # Leer y preparar datos
        df = pd.read_excel(file_path, dtype=str)
        df.columns = [c.strip().upper() for c in df.columns]

        df = df.rename(columns={
            col_nombres.upper(): 'NOMBRES',
            col_ap_pat.upper(): 'APELLIDO_PATERNO',
            col_ap_mat.upper(): 'APELLIDO_MATERNO',
        })

        for c in ['NOMBRES', 'APELLIDO_PATERNO', 'APELLIDO_MATERNO']:
            df[c] = df[c].fillna('').astype(str).str.strip()

        df['clave_busqueda'] = df.apply(
            lambda r: _construir_clave(r['NOMBRES'], r['APELLIDO_PATERNO'], r['APELLIDO_MATERNO']), axis=1
        )

        # Obtener claves únicas
        claves_df = df[['clave_busqueda', 'NOMBRES', 'APELLIDO_PATERNO', 'APELLIDO_MATERNO']].drop_duplicates('clave_busqueda')
        claves = claves_df.to_dict('records')
        total = len(claves)
        
        job['total'] = total
        job['procesados'] = 0
        job['log'].append(f'📊 Total: {total} registros únicos')
        logger.info(f"Total de registros únicos: {total}")

        output_path = OUTPUT_FOLDER / (file_path.stem + '_resultado.xlsx')
        job['output_path'] = str(output_path)

        # DataFrames para resultados
        df_madre = pd.DataFrame(columns=[
            'clave_busqueda', 'nombres', 'apellido_paterno', 'apellido_materno',
            'status', 'n_resultados', 'fecha_consulta', 'error_msg'
        ])
        df_long = pd.DataFrame(columns=[
            'clave_busqueda', 'rank', 'dni', 'nombre_completo_resultado'
        ])

        # Crear pool de drivers (uno por hilo)
        num_drivers = min(MAX_WORKERS, total)
        drivers = []
        for i in range(num_drivers):
            try:
                drivers.append(_make_driver())
                logger.info(f"✅ Driver {i+1}/{num_drivers} creado")
            except Exception as e:
                logger.error(f"Error creando driver {i+1}: {e}")
        
        if not drivers:
            raise Exception("No se pudo crear ningún driver")
        
        job['log'].append(f'🌐 Iniciados {len(drivers)} navegadores en paralelo')
        
        def procesar_con_driver(driver, item, idx):
            fila_dict = item
            clave = fila_dict['clave_busqueda']
            return procesar_clave(driver, fila_dict, clave, idx, total)
        
        # Procesar en paralelo usando ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=len(drivers)) as executor:
            futures = {}
            
            # Asignar tareas a los drivers
            for idx, item in enumerate(claves, 1):
                driver_idx = (idx - 1) % len(drivers)
                future = executor.submit(procesar_con_driver, drivers[driver_idx], item, idx)
                futures[future] = idx
            
            # Recolectar resultados a medida que se completan
            for future in as_completed(futures):
                try:
                    resultado = future.result()
                    procesados = job['procesados'] + 1
                    
                    # Actualizar DataFrames
                    df_madre = pd.concat([df_madre, pd.DataFrame([{
                        'clave_busqueda': resultado['clave'],
                        'nombres': resultado['nombres'],
                        'apellido_paterno': resultado['ap_pat'],
                        'apellido_materno': resultado['ap_mat'],
                        'status': resultado['status'],
                        'n_resultados': str(resultado['n_resultados']),
                        'fecha_consulta': resultado['fecha_consulta'],
                        'error_msg': resultado['error_msg']
                    }])], ignore_index=True)
                    
                    if resultado['status'] == 'OK' and resultado['n_resultados'] > 0:
                        filas_long = [{
                            'clave_busqueda': resultado['clave'],
                            'rank': str(i),
                            'dni': r['dni'],
                            'nombre_completo_resultado': r['nombre_completo']
                        } for i, r in enumerate(resultado['resultados'], 1)]
                        df_long = pd.concat([df_long, pd.DataFrame(filas_long)], ignore_index=True)
                    
                    # Actualizar estadísticas del job
                    job['procesados'] = procesados
                    job['ok_count'] = int((df_madre['status'] == 'OK').sum())
                    job['sin_count'] = int((df_madre['status'] == 'SIN_RESULTADOS').sum())
                    job['err_count'] = int((df_madre['status'] == 'ERROR').sum())
                    
                    # Calcular ETA
                    elapsed = time.time() - inicio_total
                    por_item = elapsed / procesados
                    restante = por_item * (total - procesados)
                    job['eta'] = str(timedelta(seconds=int(restante))) if restante > 0 else '0:00:00'
                    job['velocidad'] = f'{por_item:.1f}s/consulta'
                    
                    # Log del resultado
                    cache_msg = " (caché)" if resultado.get('from_cache') else ""
                    if resultado['status'] == 'OK':
                        job['log'].append(f'✅ ({procesados}/{total}): {resultado["nombres"]} → {resultado["n_resultados"]} DNI(s){cache_msg}')
                    elif resultado['status'] == 'SIN_RESULTADOS':
                        job['log'].append(f'⚠️ ({procesados}/{total}): {resultado["nombres"]} → sin resultados{cache_msg}')
                    else:
                        job['log'].append(f'❌ ({procesados}/{total}): {resultado["nombres"]} → error')
                    
                    # Limitar tamaño del log
                    if len(job['log']) > 100:
                        job['log'] = job['log'][-100:]
                    
                    # Guardado parcial
                    if procesados % GUARDAR_CADA == 0:
                        df_wide = construir_wide(df_madre, df_long)
                        with pd.ExcelWriter(output_path, engine='openpyxl') as writer:
                            df_wide.to_excel(writer, sheet_name='Resultados', index=False)
                            df_long.to_excel(writer, sheet_name='Detalle_long', index=False)
                            df_madre.to_excel(writer, sheet_name='Log', index=False)
                        job['log'].append(f'💾 Guardado parcial ({procesados}/{total})')
                        
                except Exception as e:
                    logger.error(f"Error procesando futuro: {e}")
                    job['log'].append(f'❌ Error en proceso: {str(e)[:100]}')
        
        # Cerrar todos los drivers
        for i, driver in enumerate(drivers):
            try:
                driver.quit()
                logger.info(f"✅ Driver {i+1} cerrado")
            except Exception as e:
                logger.error(f"Error cerrando driver {i+1}: {e}")
        
        # Guardado final
        df_wide = construir_wide(df_madre, df_long)
        with pd.ExcelWriter(output_path, engine='openpyxl') as writer:
            df_wide.to_excel(writer, sheet_name='Resultados', index=False)
            df_long.to_excel(writer, sheet_name='Detalle_long', index=False)
            df_madre.to_excel(writer, sheet_name='Log', index=False)
        
        elapsed_total = str(timedelta(seconds=int(time.time() - inicio_total)))
        job['status'] = 'done'
        job['elapsed_total'] = elapsed_total
        job['log'].append(f'✅ COMPLETADO en {elapsed_total}')
        job['log'].append(f'📈 Resultados: {job["ok_count"]} con DNI, {job["sin_count"]} sin resultado')
        job['log'].append(f'⚡ Velocidad promedio: {job["velocidad"]}')
        
        logger.info(f"✅ Proceso completado en {elapsed_total}")
        logger.info(f"📈 {job['ok_count']} DNIs encontrados, {job['sin_count']} sin resultado")

    except Exception as e:
        logger.error(f"ERROR FATAL: {str(e)}", exc_info=True)
        job['status'] = 'error'
        job['error'] = str(e)
        job['log'].append(f'💥 ERROR FATAL: {str(e)}')
    
    finally:
        # Liberar el hash del archivo
        if file_hash:
            with file_lock:
                processing_files.discard(file_hash)

def run_scraper_con_limite(job_id, file_path, col_nombres, col_ap_pat, col_ap_mat, file_hash):
    """Wrapper que libera recursos después de ejecutar"""
    try:
        run_scraper(job_id, file_path, col_nombres, col_ap_pat, col_ap_mat, file_hash)
    finally:
        # Liberar semáforo
        job_semaphore.release()

# ── RUTAS FLASK ────────────────────────────────────────────────────────────────
@app.route('/')
def index():
    return render_template('index.html')

@app.route('/upload', methods=['POST'])
def upload():
    f = request.files.get('file')
    if not f:
        return jsonify({'error': 'No se recibió archivo'}), 400

    ext = Path(f.filename).suffix.lower()
    if ext not in ('.xlsx', '.xls', '.parquet', '.dta'):
        return jsonify({'error': f'Formato no soportado: {ext}'}), 400

    job_id = str(uuid.uuid4())[:8]
    filename = f'{job_id}_{f.filename}'
    file_path = UPLOAD_FOLDER / filename
    f.save(file_path)

    try:
        df = pd.read_excel(file_path, dtype=str)
        columns = list(df.columns)
        preview = df.head(3).fillna('').to_dict(orient='records')
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    return jsonify({
        'job_id': job_id,
        'filename': f.filename,
        'rows': len(df),
        'columns': columns,
        'preview': preview,
    })

@app.route('/process', methods=['POST'])
def process():
    data = request.get_json()
    job_id = data.get('job_id')
    col_nombres = data.get('col_nombres')
    col_ap_pat = data.get('col_ap_pat')
    col_ap_mat = data.get('col_ap_mat')

    matches = list(UPLOAD_FOLDER.glob(f'{job_id}_*'))
    if not matches:
        return jsonify({'error': 'Archivo no encontrado'}), 404
    file_path = matches[0]
    
    # Verificar si el archivo ya está siendo procesado
    file_hash = hashlib.md5(file_path.read_bytes()).hexdigest()
    
    with file_lock:
        if file_hash in processing_files:
            return jsonify({'error': 'Este archivo ya está siendo procesado en otra pestaña'}), 409
        processing_files.add(file_hash)
    
    # Verificar límite de procesos concurrentes
    if not job_semaphore.acquire(blocking=False):
        with file_lock:
            processing_files.discard(file_hash)
        return jsonify({'error': f'Demasiados procesos concurrentes. Máximo: {MAX_CONCURRENT_JOBS}. Espera a que terminen otros procesos.'}), 429

    jobs[job_id] = {
        'status': 'starting',
        'procesados': 0,
        'total': 0,
        'eta': '—',
        'velocidad': '—',
        'ok_count': 0,
        'sin_count': 0,
        'err_count': 0,
        'log': [],
        'output_path': None,
        'cancel': False,
        'file_hash': file_hash,
    }

    t = threading.Thread(
        target=run_scraper_con_limite,
        args=(job_id, file_path, col_nombres, col_ap_pat, col_ap_mat, file_hash),
        daemon=True
    )
    t.start()

    return jsonify({'ok': True, 'job_id': job_id})

@app.route('/status/<job_id>')
def status(job_id):
    job = jobs.get(job_id)
    if not job:
        return jsonify({'error': 'Job no encontrado'}), 404
    return jsonify(job)

@app.route('/cancel/<job_id>', methods=['POST'])
def cancel(job_id):
    job = jobs.get(job_id)
    if job:
        job['cancel'] = True
        # Limpiar recursos si es necesario
        if 'file_hash' in job:
            with file_lock:
                processing_files.discard(job['file_hash'])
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

@app.route('/cleanup', methods=['POST'])
def cleanup():
    """Limpia caché y recursos (útil después de muchos procesos)"""
    result_cache.clear()
    return jsonify({'ok': True, 'message': 'Caché limpiada'})

if __name__ == '__main__':
    print("=" * 70)
    print("🚀 SERVIDOR OPTIMIZADO - DNI SCRAPER")
    print("=" * 70)
    print(f"📍 Servidor: http://localhost:5000")
    print(f"🎯 Modo HEADLESS: {'Activado' if HEADLESS else 'Desactivado'}")
    print(f"⚡ Procesamiento paralelo: {MAX_WORKERS} hilos")
    print(f"🔄 Procesos concurrentes máximos: {MAX_CONCURRENT_JOBS}")
    print(f"💾 Caché activado: 200 resultados")
    print(f"🔧 Proxy: {PROXY}")
    print("=" * 70)
    print("📌 NOTAS:")
    print("   - Puedes abrir múltiples pestañas para procesar archivos diferentes")
    print("   - El mismo archivo no se puede procesar dos veces simultáneamente")
    print("   - Máximo 3 procesos en paralelo (protege el servidor)")
    print("=" * 70)
    app.run(debug=True, port=5000, threaded=True)