from fastapi import FastAPI, UploadFile, File, Request
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
import os
import asyncpg
import pandas as pd
import io
from contextlib import asynccontextmanager
from datetime import datetime, date
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

# --- SQL СХЕМА ---
INIT_SQL = """
CREATE TABLE IF NOT EXISTS platforms (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(200) NOT NULL UNIQUE,
    url VARCHAR(500),
    roles TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS organizations (
    id BIGSERIAL PRIMARY KEY, name VARCHAR(500) NOT NULL, inn VARCHAR(12) NOT NULL, kpp VARCHAR(9),
    created_at TIMESTAMPTZ DEFAULT now(), UNIQUE (inn, kpp)
);

CREATE TABLE IF NOT EXISTS positions (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(100) UNIQUE NOT NULL
);

INSERT INTO positions (name) VALUES ('Менеджер'), ('Директор'), ('Секретарь') ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS employees (
    id BIGSERIAL PRIMARY KEY, org_id BIGINT REFERENCES organizations(id) ON DELETE SET NULL,
    full_name VARCHAR(300) NOT NULL, inn VARCHAR(12) NOT NULL, position VARCHAR(300), department VARCHAR(300),
    email VARCHAR(200), phone VARCHAR(30), status VARCHAR(20) NOT NULL DEFAULT 'active',
    created_at TIMESTAMPTZ DEFAULT now(), updated_at TIMESTAMPTZ DEFAULT now(), UNIQUE (inn)
);

CREATE TABLE IF NOT EXISTS certificates (
    id BIGSERIAL PRIMARY KEY, employee_id BIGINT NOT NULL REFERENCES employees(id) ON DELETE CASCADE,
    thumbprint VARCHAR(100) NOT NULL, serial_number VARCHAR(100), issuer VARCHAR(500), subject VARCHAR(1000),
    cert_type VARCHAR(20), valid_from DATE, valid_to DATE, file_path VARCHAR(1000),
    status VARCHAR(20) DEFAULT 'active', created_at TIMESTAMPTZ DEFAULT now(), updated_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (thumbprint)
);

CREATE TABLE IF NOT EXISTS mchd (
    id BIGSERIAL PRIMARY KEY, number VARCHAR(100) NOT NULL, issue_date DATE NOT NULL,
    principal_inn VARCHAR(12) NOT NULL, principal_name VARCHAR(500), 
    representative_id BIGINT REFERENCES employees(id) ON DELETE SET NULL,
    representative_inn VARCHAR(12) NOT NULL, representative_name VARCHAR(500), 
    authority_codes TEXT[], authority_text TEXT, 
    valid_from DATE, valid_to DATE, xml_file_path VARCHAR(1000), file_hash VARCHAR(128),
    status VARCHAR(20) DEFAULT 'active', format_version VARCHAR(10), 
    created_at TIMESTAMPTZ DEFAULT now(), updated_at TIMESTAMPTZ DEFAULT now(), 
    UNIQUE (number, issue_date, principal_inn)
);

CREATE TABLE IF NOT EXISTS employee_platforms (
    id BIGSERIAL PRIMARY KEY,
    employee_id BIGINT NOT NULL REFERENCES employees(id) ON DELETE CASCADE,
    platform_id BIGINT NOT NULL REFERENCES platforms(id) ON DELETE CASCADE,
    role VARCHAR(300),
    created_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (employee_id, platform_id)
);

CREATE TABLE IF NOT EXISTS tokens (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    number VARCHAR(100) NOT NULL UNIQUE,
    status VARCHAR(20) NOT NULL DEFAULT 'свободен',
    employee_id BIGINT REFERENCES employees(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS cryptopro (
    id BIGSERIAL PRIMARY KEY,
    license_key VARCHAR(200) NOT NULL UNIQUE,
    valid_to DATE,
    status VARCHAR(20) NOT NULL DEFAULT 'свободна',
    employee_id BIGINT REFERENCES employees(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ DEFAULT now()
);

ALTER TABLE cryptopro ADD COLUMN IF NOT EXISTS status VARCHAR(20) NOT NULL DEFAULT 'свободна';
"""

@asynccontextmanager
async def lifespan(app: FastAPI):
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        print("❌ КРИТИЧЕСКАЯ ОШИБКА: Переменная DATABASE_URL не задана!", flush=True)
        yield
        return

    # Заменяем устаревший префикс
    if db_url.startswith("postgres://"):
        db_url = db_url.replace("postgres://", "postgresql://", 1)

    # Разбираем URL, чтобы удалить параметры, которые не понимает asyncpg (sslmode, connection_limit)
    parsed = urlparse(db_url)
    query_params = parse_qs(parsed.query)
    query_params.pop('connection_limit', None)
    query_params.pop('sslmode', None) 

    # Собираем очищенный URL обратно
    new_query = urlencode(query_params, doseq=True)
    db_url_clean = urlunparse(parsed._replace(query=new_query))

    try:
        # Явно указываем asyncpg использовать SSL
        conn = await asyncpg.connect(db_url_clean, ssl=True) 
        await conn.execute(INIT_SQL)
        await conn.close()
        print("✅ УСПЕХ: База данных подключена и таблицы созданы!", flush=True)
    except Exception as e:
        print(f"❌ ОШИБКА ПОДКЛЮЧЕНИЯ К БД: {e}", flush=True)
    yield

app = FastAPI(title="EP & MCHD Registry", lifespan=lifespan)

# ==========================================
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ИМПОРТА
# ==========================================
def _read_excel(contents: bytes) -> pd.DataFrame:
    df = pd.read_excel(io.BytesIO(contents), dtype=str)
    df.columns = df.columns.astype(str).str.strip()
    return df.fillna('')

def _clean(value) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)): return ''
    return str(value).strip()

def _parse_date(value) -> date | None:
    s = _clean(value)
    if not s: return None
    for fmt in ('%Y-%m-%d', '%d.%m.%Y', '%d/%m/%Y', '%Y/%m/%d'):
        try: return datetime.strptime(s, fmt).date()
        except ValueError: continue
    try:
        ts = pd.to_datetime(s, dayfirst=True)
        return ts.date()
    except Exception:
        return None

def _excel_response(df: pd.DataFrame, filename: str) -> StreamingResponse:
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine='openpyxl') as writer:
        df.to_excel(writer, index=False)
    buf.seek(0)
    return StreamingResponse(
        buf,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )

# --- HTML СТРАНИЦА ---
HTML_PAGE = r"""
<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="utf-8">
    <title>Учет ЭП и МЧД</title>
    <style>
        body { font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; margin: 0; padding: 20px; background: #f0f2f5; color: #333; }
        .container { max-width: 1200px; margin: 0 auto; }
        .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; }
        h1 { margin: 0; color: #1a1a1a; }
        .card { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 4px 6px rgba(0,0,0,0.05); margin-bottom: 20px; }
        .tabs { display: flex; border-bottom: 2px solid #ddd; margin-bottom: 20px; overflow-x: auto; }
        .tab { padding: 10px 20px; cursor: pointer; font-weight: bold; color: #666; border-bottom: 3px solid transparent; transition: 0.2s; white-space: nowrap; }
        .tab:hover { color: #ff6b00; }
        .tab.active { color: #ff6b00; border-bottom-color: #ff6b00; }
        .tab-content { display: none; }
        .tab-content.active { display: block; }
        .upload-area { border: 2px dashed #ccc; padding: 20px; text-align: center; border-radius: 8px; transition: 0.3s; }
        .upload-area:hover { border-color: #ff6b00; background: #fff9f5; }
        button { background: #ff6b00; color: white; border: none; padding: 10px 20px; border-radius: 6px; cursor: pointer; font-size: 15px; transition: 0.2s; font-weight: bold; }
        button:hover { background: #e65c00; }
        .btn-danger { background: #e53935; padding: 6px 12px; font-size: 13px; }
        .btn-danger:hover { background: #c62828; }
        .btn-success { background: #4caf50; }
        .btn-success:hover { background: #388e3c; }
        .btn-secondary { background: #9e9e9e; }
        .btn-secondary:hover { background: #757575; }
        .btn-warning { background: #ff9800; padding: 6px 12px; font-size: 13px; color: white; border-radius: 4px; border: none; cursor: pointer; font-weight: bold;}
        .btn-warning:hover { background: #f57c00; }
        
        table { width: 100%; border-collapse: collapse; margin-top: 10px; }
        th, td { padding: 12px; text-align: left; border-bottom: 1px solid #eee; font-size: 14px;}
        th { background: #f8f9fa; font-weight: 600; color: #555; }
        
        .employee-row { cursor: pointer; transition: 0.2s; }
        .employee-row:hover { background-color: #e3f2fd; }
        
        .fired-row { background-color: #fafafa; color: #999; }
        .fired-row td { text-decoration: line-through; }
        .fired-row td:last-child { text-decoration: none; }
        
        .has-token-warning { background-color: #fff3cd; }
        .has-token-warning:hover { background-color: #ffe69c; }
        .token-badge { background: #ff9800; color: white; padding: 2px 6px; border-radius: 4px; font-size: 11px; margin-left: 10px; font-weight: bold;}

        .badge-fired { color: #e53935; font-weight: bold; font-size: 12px; border: 1px solid #e53935; padding: 4px 8px; border-radius: 4px; }
        .badge-revoked { color: #e53935; font-size: 12px; font-weight: bold; }
        .badge-free { background: #e8f5e9; color: #2e7d32; padding: 4px 8px; border-radius: 4px; font-size: 12px; font-weight: bold;}
        .badge-occupied { background: #ffebee; color: #c62828; padding: 4px 8px; border-radius: 4px; font-size: 12px; font-weight: bold;}

        .expiring { background-color: #ffebee; color: #c62828; font-weight: bold; }
        .table-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; }
        .search-box { width: 100%; padding: 10px; border: 1px solid #ddd; border-radius: 6px; box-sizing: border-box; font-size: 15px; max-width: 400px;}
        .modal { display: none; position: fixed; top: 0; left: 0; width: 100%; height: 100%; background: rgba(0,0,0,0.5); justify-content: center; align-items: center; z-index: 1000; }
        .modal-content { background: white; padding: 25px; border-radius: 10px; width: 600px; max-width: 95%; max-height: 85vh; overflow-y: auto; box-shadow: 0 5px 15px rgba(0,0,0,0.3); }
        
        .form-group { margin-bottom: 15px; position: relative; }
        .form-group label { display: block; margin-bottom: 5px; font-weight: 500; font-size: 14px;}
        .form-group input, .form-group select, .form-group textarea { width: 100%; padding: 8px; border: 1px solid #ccc; border-radius: 4px; box-sizing: border-box; font-family: inherit;}
        
        .fio-row { display: flex; gap: 10px; }
        .fio-row > div { flex: 1; }

        .autocomplete-items { position: absolute; border: 1px solid #d4d4d4; border-bottom: none; border-top: none; z-index: 99; top: 100%; left: 0; right: 0; max-height: 150px; overflow-y: auto; background: #fff; }
        .autocomplete-items div { padding: 10px; cursor: pointer; background-color: #fff; border-bottom: 1px solid #d4d4d4; }
        .autocomplete-items div:hover { background-color: #e9e9e9; }
        .hint { font-size: 12px; margin-top: 4px; display: block; }
        .hint.error { color: #e53935; font-weight: bold; }
        .hint.success { color: #4caf50; font-weight: bold; }
        .hint.default { color: #888; }
        .modal-actions { display: flex; justify-content: flex-end; gap: 10px; margin-top: 20px;}
        
        .checkbox-label { display: flex; align-items: center; gap: 8px; font-weight: 500; cursor: pointer; }
        .checkbox-label input { width: auto; margin: 0; cursor: pointer; }
        
        .import-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(320px, 1fr)); gap: 20px; }
        .import-card { background: #fafafa; border: 1px solid #eee; border-radius: 10px; padding: 20px; }
        .import-card h3 { margin: 0 0 10px 0; font-size: 18px; }
        .import-card p { color: #666; font-size: 13px; margin: 0 0 15px 0; line-height: 1.5; }
        .import-card .btn-row { display: flex; gap: 10px; flex-wrap: wrap; }
        .import-card button { padding: 8px 14px; font-size: 14px; }
        .import-card .result { margin-top: 12px; font-size: 13px; white-space: pre-wrap; background: white; padding: 10px; border-radius: 6px; border: 1px solid #eee; max-height: 200px; overflow-y: auto; }
        .result.ok { border-color: #4caf50; color: #2e7d32; }
        .result.err { border-color: #e53935; color: #c62828; }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>Управление ЭП и МЧД</h1>
            <a href="/docs" target="_blank" style="color: #ff6b00; text-decoration: none; font-weight: bold;">API Документация</a>
        </div>
        <div class="tabs">
            <div class="tab active" id="btn-tab-employees" onclick="switchTab('tab-employees', this)">Сотрудники</div>
            <div class="tab" id="btn-tab-certs" onclick="switchTab('tab-certs', this)">Сертификаты ЭП</div>
            <div class="tab" id="btn-tab-mchd" onclick="switchTab('tab-mchd', this)">МЧД</div>
            <div class="tab" id="btn-tab-platforms" onclick="switchTab('tab-platforms', this)">Площадки</div>
            <div class="tab" id="btn-tab-tokens" onclick="switchTab('tab-tokens', this)">Токены</div>
            <div class="tab" id="btn-tab-cryptopro" onclick="switchTab('tab-cryptopro', this)">КриптоПро</div>
            <div class="tab" id="btn-tab-import" onclick="switchTab('tab-import', this)">Импорт из Excel</div>
        </div>
        
        <div id="tab-employees" class="tab-content active">
            <div class="card">
                <div class="table-header">
                    <input type="text" id="searchInput" class="search-box" placeholder="Поиск по ФИО или ИНН..." onkeyup="filterTable()">
                    <button class="btn-success" onclick="openEmployeeModal()">+ Добавить сотрудника</button>
                </div>
                <table id="employeesTable">
                    <thead><tr><th>ID</th><th>ФИО</th><th>ИНН</th><th>Должность</th><th>Действия</th></tr></thead>
                    <tbody id="tableBody"></tbody>
                </table>
            </div>
        </div>

        <div id="tab-certs" class="tab-content">
            <div class="card">
                <div class="table-header">
                    <h3 style="margin:0;">Реестр всех сертификатов</h3>
                    <button class="btn-success" onclick="openCertModal(null)">+ Добавить сертификат</button>
                </div>
                <table>
                    <thead><tr><th>Сотрудник</th><th>Отпечаток</th><th>Издатель (УЦ)</th><th>Начало</th><th>Окончание</th><th>Статус</th><th>Действия</th></tr></thead>
                    <tbody id="certsTableBody"></tbody>
                </table>
            </div>
        </div>

        <div id="tab-mchd" class="tab-content">
            <div class="card">
                <div class="table-header">
                    <h3 style="margin:0;">Реестр доверенностей (МЧД)</h3>
                    <div>
                        <input type="file" id="xmlFileInput" accept=".xml" style="display:none;" onchange="uploadXmlFile(this)">
                        <button class="btn-secondary" onclick="document.getElementById('xmlFileInput').click()" style="margin-right: 10px;">Загрузить XML МЧД</button>
                        <button class="btn-success" onclick="openMchdModal()">+ Добавить вручную</button>
                    </div>
                </div>
                <table>
                    <thead><tr><th>Представитель (ФИО)</th><th>Доверитель (Компания)</th><th>Номер</th><th>Дата выдачи</th><th>Действует до</th><th>Статус</th><th>Действия</th></tr></thead>
                    <tbody id="mchdTableBody"></tbody>
                </table>
            </div>
        </div>

        <div id="tab-platforms" class="tab-content">
            <div class="card">
                <div class="table-header">
                    <h3 style="margin:0;">Список площадок</h3>
                    <button class="btn-success" onclick="openPlatformModal()">+ Добавить площадку</button>
                </div>
                <table>
                    <thead><tr><th>ID</th><th>Название площадки</th><th>Ссылка</th><th>Действия</th></tr></thead>
                    <tbody id="platformsTableBody"></tbody>
                </table>
            </div>
        </div>

        <div id="tab-tokens" class="tab-content">
            <div class="card">
                <div class="table-header">
                    <h3 style="margin:0;">Реестр токенов</h3>
                    <button class="btn-success" onclick="openTokenModal()">+ Добавить токен</button>
                </div>
                <table>
                    <thead><tr><th>Название</th><th>Номер</th><th>Статус</th><th>Сотрудник</th><th>Действия</th></tr></thead>
                    <tbody id="tokensTableBody"></tbody>
                </table>
            </div>
        </div>

        <div id="tab-cryptopro" class="tab-content">
            <div class="card">
                <div class="table-header">
                    <h3 style="margin:0;">Лицензии КриптоПро</h3>
                    <button class="btn-success" onclick="openCryptoModal()">+ Добавить лицензию</button>
                </div>
                <table>
                    <thead><tr><th>Лицензия (Ключ)</th><th>Действует до</th><th>Статус</th><th>Сотрудник</th><th>Действия</th></tr></thead>
                    <tbody id="cryptoproTableBody"></tbody>
                </table>
            </div>
        </div>

        <!-- ИМПОРТ ИЗ EXCEL -->
        <div id="tab-import" class="tab-content">
            <div class="card">
                <h3 style="margin-top:0;">Массовая загрузка из Excel</h3>
                <p style="color: #666; margin-bottom: 20px;">
                    Для каждой сущности — свой шаблон. Скачайте шаблон, заполните и загрузите обратно.
                    Строки с ошибками не прерывают процесс — они попадут в отчёт. Существующие записи обновляются по ключу (см. описание в каждой карточке).
                </p>
                <div class="import-grid">

                    <div class="import-card">
                        <h3>Сотрудники</h3>
                        <p><b>Колонки:</b> ИНН*, ФИО*, Должность, Email.<br>
                        <b>Ключ:</b> ИНН (обновляется).</p>
                        <div class="btn-row">
                            <button class="btn-secondary" onclick="downloadTemplate('employees')">Скачать шаблон</button>
                            <button class="btn-success" onclick="document.getElementById('file_employees').click()">Загрузить</button>
                        </div>
                        <input type="file" id="file_employees" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this, 'employees')">
                        <div class="result" id="res_employees" style="display:none"></div>
                    </div>

                    <div class="import-card">
                        <h3>Сертификаты ЭП</h3>
                        <p><b>Колонки:</b> ИНН сотрудника*, Отпечаток*, Серийный номер, Издатель, Действует с*, Действует до*.<br>
                        <b>Ключ:</b> Отпечаток (обновляется).</p>
                        <div class="btn-row">
                            <button class="btn-secondary" onclick="downloadTemplate('certificates')">Скачать шаблон</button>
                            <button class="btn-success" onclick="document.getElementById('file_certificates').click()">Загрузить</button>
                        </div>
                        <input type="file" id="file_certificates" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this, 'certificates')">
                        <div class="result" id="res_certificates" style="display:none"></div>
                    </div>

                    <div class="import-card">
                        <h3>МЧД</h3>
                        <p><b>Колонки:</b> Номер*, Дата выдачи*, ИНН доверителя*, Доверитель, ИНН представителя*, Действует с*, Действует до*, Полномочия.<br>
                        <b>Ключ:</b> (Номер + Дата выдачи + ИНН доверителя).</p>
                        <div class="btn-row">
                            <button class="btn-secondary" onclick="downloadTemplate('mchd')">Скачать шаблон</button>
                            <button class="btn-success" onclick="document.getElementById('file_mchd').click()">Загрузить</button>
                        </div>
                        <input type="file" id="file_mchd" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this, 'mchd')">
                        <div class="result" id="res_mchd" style="display:none"></div>
                    </div>

                    <div class="import-card">
                        <h3>Площадки</h3>
                        <p><b>Колонки:</b> Название*, Ссылка, Роли (через запятую).<br>
                        <b>Ключ:</b> Название (обновляется).</p>
                        <div class="btn-row">
                            <button class="btn-secondary" onclick="downloadTemplate('platforms')">Скачать шаблон</button>
                            <button class="btn-success" onclick="document.getElementById('file_platforms').click()">Загрузить</button>
                        </div>
                        <input type="file" id="file_platforms" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this, 'platforms')">
                        <div class="result" id="res_platforms" style="display:none"></div>
                    </div>

                    <div class="import-card">
                        <h3>Токены</h3>
                        <p><b>Колонки:</b> Название*, Номер*, ИНН сотрудника (если занят).<br>
                        <b>Ключ:</b> Номер (обновляется).</p>
                        <div class="btn-row">
                            <button class="btn-secondary" onclick="downloadTemplate('tokens')">Скачать шаблон</button>
                            <button class="btn-success" onclick="document.getElementById('file_tokens').click()">Загрузить</button>
                        </div>
                        <input type="file" id="file_tokens" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this, 'tokens')">
                        <div class="result" id="res_tokens" style="display:none"></div>
                    </div>

                    <div class="import-card">
                        <h3>КриптоПро (лицензии)</h3>
                        <p><b>Колонки:</b> Ключ лицензии*, Действует до (пусто = бессрочно), ИНН сотрудника (если занята).<br>
                        <b>Ключ:</b> Ключ лицензии (обновляется).</p>
                        <div class="btn-row">
                            <button class="btn-secondary" onclick="downloadTemplate('cryptopro')">Скачать шаблон</button>
                            <button class="btn-success" onclick="document.getElementById('file_cryptopro').click()">Загрузить</button>
                        </div>
                        <input type="file" id="file_cryptopro" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this, 'cryptopro')">
                        <div class="result" id="res_cryptopro" style="display:none"></div>
                    </div>

                </div>
            </div>
        </div>
    </div>

    <!-- МОДАЛЬНЫЕ ОКНА -->
    <div id="employeeModal" class="modal">
        <div class="modal-content" style="width: 600px;">
            <h2 style="margin-top:0; font-size: 20px;">Новый сотрудник</h2>
            <form id="addEmployeeForm">
                <div class="fio-row">
                    <div class="form-group" style="margin-bottom: 0;">
                        <label>Фамилия *</label>
                        <input type="text" id="empLastName" required placeholder="Иванов">
                    </div>
                    <div class="form-group" style="margin-bottom: 0;">
                        <label>Имя *</label>
                        <input type="text" id="empFirstName" required placeholder="Иван">
                    </div>
                    <div class="form-group" style="margin-bottom: 0;">
                        <label>Отчество</label>
                        <input type="text" id="empMiddleName" placeholder="Иванович">
                    </div>
                </div>
                <div style="height: 15px;"></div>

                <div class="form-group">
                    <label>ИНН *</label>
                    <input type="text" id="innInput" name="inn" required maxlength="12"
                           pattern="[0-9]{12}" title="Введите ровно 12 цифр"
                           oninput="validateInn(this)"
                           style="max-width: 260px; font-family: 'Courier New', monospace; letter-spacing: 1px; font-size: 16px;"
                           placeholder="12 цифр">
                    <span id="innHint" class="hint default">Введите ровно 12 цифр</span>
                </div>
                
                <div class="form-group">
                    <label>Должность</label>
                    <select name="position" id="positionSelect" onchange="toggleNewPosition(this)">
                        <option value="">Выберите должность...</option>
                        <option value="NEW">+ Добавить новую...</option>
                    </select>
                    <input type="text" name="new_position" id="newPositionInput" placeholder="Введите новую должность" style="display:none; margin-top:5px;">
                </div>
                
                <div class="form-group">
                    <label>Email</label>
                    <input type="email" name="email" placeholder="example@company.ru">
                </div>
                
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('employeeModal')">Отмена</button>
                    <button type="submit" class="btn-success">Сохранить</button>
                </div>
            </form>
        </div>
    </div>
    
    <div id="viewEmployeeModal" class="modal">
        <div class="modal-content">
            <h2 id="viewEmployeeTitle" style="margin-top:0; margin-bottom:20px; font-size: 20px;">Карточка сотрудника</h2>
            
            <div class="table-header" style="margin-bottom: 10px;">
                <h3 style="font-size: 18px; margin:0;">Сертификаты</h3>
                <button id="btn-add-cert-from-card" class="btn-success" onclick="openCertModalFromCard()" style="padding: 6px 12px; font-size: 13px;">+ Добавить</button>
            </div>
            <table style="margin-top: 0; margin-bottom: 20px;">
                <thead><tr><th>Отпечаток</th><th>Издатель</th><th>Статус</th><th>Действия</th></tr></thead>
                <tbody id="employeeCertsBody"></tbody>
            </table>

            <div class="table-header" style="margin-bottom: 10px;">
                <h3 style="font-size: 18px; margin:0;">Доверенности (МЧД)</h3>
                <button id="btn-add-mchd-from-card" class="btn-success" onclick="openMchdFromCard()" style="padding: 6px 12px; font-size: 13px;">+ Добавить</button>
            </div>
            <table style="margin-top: 0; margin-bottom: 20px;">
                <thead><tr><th>Номер</th><th>Доверитель</th><th>Статус</th><th>Действия</th></tr></thead>
                <tbody id="employeeMchdBody"></tbody>
            </table>

            <div class="table-header" style="margin-bottom: 10px;">
                <h3 style="font-size: 18px; margin:0;">Доступ к площадкам</h3>
                <button id="btn-add-platform-from-card" class="btn-success" onclick="openAddEmpPlatformModal()" style="padding: 6px 12px; font-size: 13px;">+ Добавить</button>
            </div>
            <table style="margin-top: 0; margin-bottom: 20px;">
                <thead><tr><th>Площадка</th><th>Полномочия (Роль)</th><th>Действия</th></tr></thead>
                <tbody id="employeePlatformsBody"></tbody>
            </table>

            <div class="table-header" style="margin-bottom: 10px;">
                <h3 style="font-size: 18px; margin:0;">Токены</h3>
                <button class="btn-success" onclick="openAssignTokenModal()" style="padding: 6px 12px; font-size: 13px;">+ Закрепить</button>
            </div>
            <table style="margin-top: 0; margin-bottom: 20px;">
                <thead><tr><th>Название</th><th>Номер</th><th>Статус</th><th>Действия</th></tr></thead>
                <tbody id="employeeTokensBody"></tbody>
            </table>

            <div class="table-header" style="margin-bottom: 10px;">
                <h3 style="font-size: 18px; margin:0;">Лицензии КриптоПро</h3>
                <button class="btn-success" onclick="openAssignCryptoModal()" style="padding: 6px 12px; font-size: 13px;">+ Закрепить</button>
            </div>
            <table style="margin-top: 0; margin-bottom: 20px;">
                <thead><tr><th>Лицензия (Ключ)</th><th>Действует до</th><th>Статус</th><th>Действия</th></tr></thead>
                <tbody id="employeeCryptoBody"></tbody>
            </table>

            <div class="modal-actions">
                <button id="btn-dismiss-from-card" class="btn-danger" onclick="dismissEmployee(currentEmployeeId)">Уволить сотрудника</button>
                <button type="button" class="btn-secondary" onclick="closeModal('viewEmployeeModal')">Закрыть</button>
            </div>
        </div>
    </div>

    <div id="assignTokenModal" class="modal">
        <div class="modal-content" style="width: 500px;">
            <h2 style="margin-top:0; font-size: 20px;">Закрепить токен</h2>
            <form id="assignTokenForm">
                <input type="hidden" id="assignTokenEmpId" name="employee_id">
                <div class="form-group">
                    <label>Поиск токена по номеру *</label>
                    <input type="text" id="tokenSearch" class="search-autocomplete" required placeholder="Выберите из списка или начните вводить" onfocus="autocompleteToken(this)" onkeyup="autocompleteToken(this)" autocomplete="off">
                    <input type="hidden" id="assignTokenId" name="token_id">
                    <div id="autocomplete-list-token-search" class="autocomplete-items" style="display:none;"></div>
                </div>
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('assignTokenModal')">Отмена</button>
                    <button type="submit" class="btn-success">Закрепить</button>
                </div>
            </form>
        </div>
    </div>

    <div id="assignCryptoModal" class="modal">
        <div class="modal-content" style="width: 500px;">
            <h2 style="margin-top:0; font-size: 20px;">Закрепить лицензию КриптоПро</h2>
            <form id="assignCryptoForm">
                <input type="hidden" id="assignCryptoEmpId" name="employee_id">
                <div class="form-group">
                    <label>Поиск лицензии по ключу *</label>
                    <input type="text" id="cryptoSearch" class="search-autocomplete" required placeholder="Выберите из списка или начните вводить" onfocus="autocompleteCrypto(this)" onkeyup="autocompleteCrypto(this)" autocomplete="off">
                    <input type="hidden" id="assignCryptoId" name="crypto_id">
                    <div id="autocomplete-list-crypto-search" class="autocomplete-items" style="display:none;"></div>
                </div>
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('assignCryptoModal')">Отмена</button>
                    <button type="submit" class="btn-success">Закрепить</button>
                </div>
            </form>
        </div>
    </div>

    <div id="viewPlatformModal" class="modal">
        <div class="modal-content">
            <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:20px;">
                <h2 id="viewPlatformTitle" style="margin:0; font-size: 20px;">Сотрудники с доступом</h2>
            </div>
            <table style="margin-top: 0;">
                <thead><tr><th>Сотрудник</th><th>Полномочия (Роль)</th><th>Действия</th></tr></thead>
                <tbody id="platformEmployeesBody"></tbody>
            </table>
            <div class="modal-actions">
                <button type="button" class="btn-secondary" onclick="closeModal('viewPlatformModal')">Закрыть</button>
            </div>
        </div>
    </div>

    <div id="certModal" class="modal">
        <div class="modal-content" style="width: 500px;">
            <h2 style="margin-top:0; font-size: 20px;">Новый сертификат</h2>
            <form id="addCertForm">
                <div class="form-group">
                    <label>Поиск сотрудника *</label>
                    <input type="text" id="certEmployeeSearch" class="search-autocomplete" required placeholder="Начните вводить ФИО или ИНН" onkeyup="autocompleteEmployee(this, 'certEmployeeId')" autocomplete="off">
                    <input type="hidden" id="certEmployeeId" name="employee_id">
                    <div id="autocomplete-list-cert" class="autocomplete-items" style="display:none;"></div>
                </div>
                <div class="form-group"><label>Отпечаток (Thumbprint) *</label><input type="text" name="thumbprint" required placeholder="Хэш сертификата"></div>
                <div class="form-group"><label>Серийный номер</label><input type="text" name="serial_number" placeholder="123456789"></div>
                <div class="form-group"><label>Издатель (УЦ)</label><input type="text" name="issuer" placeholder="Название УЦ"></div>
                <div style="display: flex; gap: 10px;">
                    <div class="form-group" style="flex: 1;"><label>Действует с *</label><input type="date" name="valid_from" required></div>
                    <div class="form-group" style="flex: 1;"><label>Действует до *</label><input type="date" name="valid_to" required></div>
                </div>
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('certModal')">Отмена</button>
                    <button type="submit" class="btn-success">Сохранить</button>
                </div>
            </form>
        </div>
    </div>

    <div id="mchdModal" class="modal">
        <div class="modal-content">
            <h2 style="margin-top:0; font-size: 20px;">Новая МЧД</h2>
            <form id="addMchdForm">
                <div style="display: flex; gap: 10px;">
                    <div class="form-group" style="flex: 2;"><label>Номер МЧД *</label><input type="text" name="number" required placeholder="UUID или номер"></div>
                    <div class="form-group" style="flex: 1;"><label>Дата выдачи *</label><input type="date" name="issue_date" required></div>
                </div>
                <h4 style="margin: 15px 0 5px 0; color: #555;">Доверитель (Кто выдал)</h4>
                <div style="display: flex; gap: 10px;">
                    <div class="form-group" style="flex: 2;">
                        <label>Наименование / ФИО *</label>
                        <select id="mchdPrincipalName" name="principal_name" required onchange="updatePrincipalInn(this)">
                            <option value="">Выберите организацию...</option>
                            <option value="ООО &quot;ПК Инвест-Ба&quot;" data-inn="5027287864">ООО "ПК Инвест-Ба"</option>
                            <option value="ООО &quot;Лаборатория Гемотест&quot;" data-inn="7709383571">ООО "Лаборатория Гемотест"</option>
                        </select>
                    </div>
                    <div class="form-group" style="flex: 1;">
                        <label>ИНН *</label>
                        <input type="text" id="mchdPrincipalInn" name="principal_inn" required maxlength="12" placeholder="ИНН" readonly style="background-color: #f9f9f9;">
                    </div>
                </div>
                <h4 style="margin: 15px 0 5px 0; color: #555;">Представитель (Кому выдали)</h4>
                <div class="form-group">
                    <label>Поиск сотрудника *</label>
                    <input type="text" id="mchdRepSearch" class="search-autocomplete" required placeholder="Начните вводить ФИО или ИНН" onkeyup="autocompleteEmployee(this, 'mchdRepId')" autocomplete="off">
                    <input type="hidden" id="mchdRepId" name="representative_id">
                    <input type="hidden" id="mchdRepInn" name="representative_inn">
                    <div id="autocomplete-list-mchd" class="autocomplete-items" style="display:none;"></div>
                </div>
                <h4 style="margin: 15px 0 5px 0; color: #555;">Срок действия и Полномочия</h4>
                <div style="display: flex; gap: 10px;">
                    <div class="form-group" style="flex: 1;"><label>Действует с *</label><input type="date" name="valid_from" required></div>
                    <div class="form-group" style="flex: 1;"><label>Действует до *</label><input type="date" name="valid_to" required></div>
                </div>
                <div class="form-group"><label>Текст полномочий</label><textarea name="authority_text" rows="2" placeholder="Подписание договоров..."></textarea></div>
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('mchdModal')">Отмена</button>
                    <button type="submit" class="btn-success">Сохранить</button>
                </div>
            </form>
        </div>
    </div>

    <div id="empPlatformModal" class="modal">
        <div class="modal-content" style="width: 500px;">
            <h2 style="margin-top:0; font-size: 20px;">Добавить доступ к площадке</h2>
            <form id="addEmpPlatformForm">
                <input type="hidden" id="empPlatformEmpId" name="employee_id">
                <div class="form-group">
                    <label>Площадка *</label>
                    <select name="platform_id" id="platformSelect" required onchange="updateRoles()">
                        <option value="">Выберите площадку...</option>
                    </select>
                </div>
                <div class="form-group">
                    <label>Полномочия / Роль</label>
                    <select name="role" id="roleSelect" required>
                        <option value="">Сначала выберите площадку...</option>
                    </select>
                </div>
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('empPlatformModal')">Отмена</button>
                    <button type="submit" class="btn-success">Сохранить</button>
                </div>
            </form>
        </div>
    </div>

    <div id="platformModal" class="modal">
        <div class="modal-content" style="width: 500px;">
            <h2 style="margin-top:0; font-size: 20px;">Новая площадка</h2>
            <form id="addPlatformForm">
                <div class="form-group"><label>Название *</label><input type="text" name="name" required placeholder="Сбербанк-АСТ"></div>
                <div class="form-group"><label>Ссылка (URL)</label><input type="text" name="url" placeholder="https://..."></div>
                <div class="form-group">
                    <label>Доступные роли (через запятую)</label>
                    <input type="text" name="roles" placeholder="Например: Администратор, Подача заявок, Подписание">
                </div>
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('platformModal')">Отмена</button>
                    <button type="submit" class="btn-success">Сохранить</button>
                </div>
            </form>
       </div>
    </div>

    <div id="tokenModal" class="modal">
        <div class="modal-content" style="width: 500px;">
            <h2 style="margin-top:0; font-size: 20px;">Новый токен</h2>
            <form id="addTokenForm">
                <div class="form-group"><label>Название (например, Рутокен) *</label><input type="text" name="name" required placeholder="Рутокен ЭЦП 2.0"></div>
                <div class="form-group"><label>Номер токена *</label><input type="text" name="number" required placeholder="123456789"></div>
                <div class="form-group">
                    <label>Статус</label>
                    <select name="status" id="tokenStatus" onchange="toggleTokenEmployee()">
                        <option value="свободен">Свободен</option>
                        <option value="занят">Занят</option>
                    </select>
                </div>
                <div class="form-group" id="tokenEmployeeGroup" style="display:none;">
                    <label>Сотрудник</label>
                    <input type="text" id="tokenEmployeeSearch" class="search-autocomplete" placeholder="Начните вводить ФИО" onkeyup="autocompleteEmployee(this, 'tokenEmployeeId')" autocomplete="off">
                    <input type="hidden" id="tokenEmployeeId" name="employee_id">
                    <div id="autocomplete-list-token" class="autocomplete-items" style="display:none;"></div>
                </div>
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('tokenModal')">Отмена</button>
                    <button type="submit" class="btn-success">Сохранить</button>
                </div>
            </form>
        </div>
    </div>

    <div id="cryptoModal" class="modal">
        <div class="modal-content" style="width: 500px;">
            <h2 style="margin-top:0; font-size: 20px;">Новая лицензия КриптоПро</h2>
            <form id="addCryptoForm">
                <div class="form-group"><label>Серийный номер лицензии *</label><input type="text" name="license_key" required placeholder="XXXXX-XXXXX-XXXXX-XXXXX"></div>
                
                <div class="form-group">
                    <label class="checkbox-label">
                        <input type="checkbox" id="cryptoIsPerpetual" name="is_perpetual" onchange="toggleCryptoDate()">
                        Бессрочная лицензия
                    </label>
                </div>
                
                <div class="form-group" id="cryptoDateGroup">
                    <label>Действует до</label>
                    <input type="date" name="valid_to" id="cryptoValidTo">
                </div>

                <div class="form-group">
                    <label>Статус</label>
                    <select name="status" id="cryptoStatus" onchange="toggleCryptoEmployee()">
                        <option value="свободна">Свободна</option>
                        <option value="занята">Занята</option>
                    </select>
                </div>
                
                <div class="form-group" id="cryptoEmployeeGroup" style="display:none;">
                    <label>Закреплена за сотрудником</label>
                    <input type="text" id="cryptoEmployeeSearch" class="search-autocomplete" placeholder="Начните вводить ФИО" onkeyup="autocompleteEmployee(this, 'cryptoEmployeeId')" autocomplete="off">
                    <input type="hidden" id="cryptoEmployeeId" name="employee_id">
                    <div id="autocomplete-list-crypto" class="autocomplete-items" style="display:none;"></div>
                </div>
                
                <div class="modal-actions">
                    <button type="button" class="btn-secondary" onclick="closeModal('cryptoModal')">Отмена</button>
                    <button type="submit" class="btn-success">Сохранить</button>
                </div>
            </form>
        </div>
    </div>

    <script>
        let allEmployees = []; let allCerts = []; let allPlatforms = []; let allMchd = []; let allTokens = []; let allCrypto = []; let freeTokens = []; let freeCrypto = []; let currentEmployeeId = null; 

        function switchTab(tabId, tabElement) {
            document.querySelectorAll('.tab-content').forEach(c => c.classList.remove('active'));
            document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
            document.getElementById(tabId).classList.add('active'); 
            if(tabElement) tabElement.classList.add('active');
            
            localStorage.setItem('activeTab', tabId);

            if(tabId === 'tab-employees') loadEmployees();
            if(tabId === 'tab-certs') loadCertificates();
            if(tabId === 'tab-mchd') loadMchd();
            if(tabId === 'tab-platforms') loadPlatforms();
            if(tabId === 'tab-tokens') loadTokens();
            if(tabId === 'tab-cryptopro') loadCryptoPro();
        }
        
        async function openEmployeeModal() { 
            document.getElementById('addEmployeeForm').reset();
            document.getElementById('newPositionInput').style.display = 'none';
            document.getElementById('innHint').className = 'hint default';
            document.getElementById('innHint').innerText = 'Введите ровно 12 цифр';
            
            // Открываем окно СРАЗУ, не дожидаясь базы данных
            document.getElementById('employeeModal').style.display = 'flex'; 
            
            try {
                await loadPositions();
            } catch (e) {
                console.error("Ошибка загрузки должностей:", e);
                // Если база упала, добавляем базовые должности
                const select = document.getElementById('positionSelect');
                select.innerHTML = '<option value="">Выберите должность...</option>';
                select.innerHTML += '<option value="Менеджер">Менеджер</option>';
                select.innerHTML += '<option value="Директор">Директор</option>';
                select.innerHTML += '<option value="NEW">+ Добавить новую...</option>';
            }
        }

        function openMchdModal() { 
            document.getElementById('mchdModal').style.display = 'flex'; 
            document.getElementById('addMchdForm').reset(); 
            document.getElementById('mchdPrincipalInn').value = ''; 
        }
        
        function openMchdFromCard() {
            openMchdModal();
            const emp = allEmployees.find(e => e.id === currentEmployeeId);
            if (emp) {
                document.getElementById('mchdRepSearch').value = emp.full_name;
                document.getElementById('mchdRepId').value = emp.id;
                document.getElementById('mchdRepInn').value = emp.inn;
            }
        }

        function openCertModal(empId) {
            document.getElementById('certModal').style.display = 'flex';
            document.getElementById('addCertForm').reset();
            document.getElementById('certEmployeeId').value = ''; document.getElementById('certEmployeeSearch').value = '';
            if (empId) { const emp = allEmployees.find(e => e.id === empId); if (emp) { document.getElementById('certEmployeeId').value = emp.id; document.getElementById('certEmployeeSearch').value = emp.full_name; } }
        }
        function openCertModalFromCard() { closeModal('viewEmployeeModal'); openCertModal(currentEmployeeId); }
        function closeModal(modalId) { document.getElementById(modalId).style.display = 'none'; }
        
        function validateInn(input) {
            input.value = input.value.replace(/[^0-9]/g, '').slice(0, 12);
            const hint = document.getElementById('innHint');
            const len = input.value.length;
            if (len === 0) {
                hint.className = 'hint default';
                hint.innerText = 'Введите ровно 12 цифр';
            } else if (len === 12) {
                hint.className = 'hint success';
                hint.innerText = 'Корректно (12 цифр)';
            } else {
                hint.className = 'hint error';
                hint.innerText = 'Ошибка: введено ' + len + ' из 12 цифр';
            }
        }

        function toggleNewPosition(select) {
            const input = document.getElementById('newPositionInput');
            if (select.value === 'NEW') {
                input.style.display = 'block';
                input.focus();
            } else {
                input.style.display = 'none';
                input.value = '';
            }
        }

        async function loadPositions() {
            const response = await fetch('/positions');
            if (!response.ok) throw new Error('Network response was not ok');
            const positions = await response.json();
            const select = document.getElementById('positionSelect');
            select.innerHTML = '<option value="">Выберите должность...</option>';
            positions.forEach(p => {
                select.innerHTML += `<option value="${p.name}">${p.name}</option>`;
            });
            select.innerHTML += '<option value="NEW">+ Добавить новую...</option>';
        }

        function autocompleteEmployee(inp, hiddenIdFieldName) {
            let listId = 'autocomplete-list-cert';
            if (inp.id === 'mchdRepSearch') listId = 'autocomplete-list-mchd';
            if (inp.id === 'tokenEmployeeSearch') listId = 'autocomplete-list-token';
            if (inp.id === 'cryptoEmployeeSearch') listId = 'autocomplete-list-crypto';

            const list = document.getElementById(listId); list.innerHTML = '';
            const val = inp.value.toLowerCase(); if (!val) { list.style.display = 'none'; return; }
            
            const matches = allEmployees.filter(emp => emp.status === 'active' && (emp.full_name.toLowerCase().includes(val) || emp.inn.includes(val)));
            
            if (matches.length === 0) { list.style.display = 'none'; return; }
            list.style.display = 'block';
            matches.forEach(emp => {
                const item = document.createElement('div'); item.innerHTML = `<strong>${emp.full_name}</strong> (ИНН: ${emp.inn})`;
                item.onclick = function() {
                    inp.value = emp.full_name; document.getElementById(hiddenIdFieldName).value = emp.id;
                    if (hiddenIdFieldName === 'mchdRepId') { document.getElementById('mchdRepInn').value = emp.inn; }
                    list.style.display = 'none';
                };
                list.appendChild(item);
            });
        }
        
        function updatePrincipalInn(selectElement) {
            const selectedOption = selectElement.options[selectElement.selectedIndex];
            const inn = selectedOption.getAttribute('data-inn');
            document.getElementById('mchdPrincipalInn').value = inn || '';
        }

        document.addEventListener('click', function(e) { if (!e.target.classList.contains('search-autocomplete')) { document.querySelectorAll('.autocomplete-items').forEach(el => el.style.display = 'none'); } });
        
        async function loadEmployees() {
            const response = await fetch('/employees'); allEmployees = await response.json();
            const tbody = document.getElementById('tableBody'); tbody.innerHTML = allEmployees.length === 0 ? '<tr><td colspan="5" style="text-align:center; color:#888;">Нет данных</td></tr>' : '';
            
            allEmployees.forEach(emp => {
                const isFired = emp.status === 'fired';
                
                let rowClass = 'employee-row';
                if (isFired) {
                    rowClass += ' fired-row';
                } else if (emp.has_tokens) {
                    rowClass += ' has-token-warning';
                }

                const nameDisplay = emp.has_tokens ? `${emp.full_name} <span class="token-badge" title="У сотрудника на руках токен! Увольнение заблокировано.">Токен</span>` : emp.full_name;

                const actionBtn = isFired 
                    ? '<span class="badge-fired">УВОЛЕН</span>' 
                    : `<button class="btn-danger" onclick="event.stopPropagation(); dismissEmployee(${emp.id})">Уволить</button>`;
                
                tbody.innerHTML += `<tr class="${rowClass}" onclick="viewEmployeeCard(${emp.id})">
                    <td>${emp.id}</td><td>${nameDisplay}</td><td>${emp.inn}</td><td>${emp.position || '-'}</td>
                    <td>${actionBtn}</td>
                </tr>`;
            });
        }

        async function loadCertificates() {
            const response = await fetch('/certificates'); allCerts = await response.json();
            const tbody = document.getElementById('certsTableBody'); tbody.innerHTML = allCerts.length === 0 ? '<tr><td colspan="7" style="text-align:center; color:#888;">Нет сертификатов</td></tr>' : '';
            const today = new Date();
            
            allCerts.forEach(cert => {
                const isRevoked = cert.status === 'revoked';
                let rowClass = '';
                let statusText = 'Активен';
                let actionBtn = '';

                if (isRevoked) {
                    rowClass = 'fired-row'; 
                    statusText = '<span class="badge-revoked">ОТОЗВАН</span>';
                    actionBtn = ''; 
                } else {
                    const validTo = new Date(cert.valid_to); 
                    const diffDays = Math.ceil((validTo - today) / (1000 * 60 * 60 * 24)); 
                    if (diffDays < 30) { rowClass = 'expiring'; statusText = 'Истекает!'; }
                    
                    actionBtn = `<button class="btn-warning" onclick="revokeCertFromTable(${cert.id})">Отозвать</button>`;
                }

                tbody.innerHTML += `<tr class="${rowClass}">
                    <td>${cert.full_name}</td><td>${cert.thumbprint}</td><td>${cert.issuer || '-'}</td>
                    <td>${cert.valid_from || '-'}</td><td>${cert.valid_to}</td>
                    <td>${statusText}</td><td>${actionBtn}</td>
                </tr>`;
            });
        }

        async function loadMchd() {
            const response = await fetch('/mchd'); allMchd = await response.json();
            const tbody = document.getElementById('mchdTableBody'); tbody.innerHTML = allMchd.length === 0 ? '<tr><td colspan="7" style="text-align:center; color:#888;">Нет доверенностей</td></tr>' : '';
            const today = new Date();
            
            allMchd.forEach(m => {
                const isRevoked = m.status === 'revoked';
                let rowClass = '';
                let statusText = 'Активна';
                let actionBtn = '';

                if (isRevoked) {
                    rowClass = 'fired-row';
                    statusText = '<span class="badge-revoked">ОТОЗВАНА</span>';
                    actionBtn = ''; 
                } else {
                    const validTo = new Date(m.valid_to); 
                    const diffDays = Math.ceil((validTo - today) / (1000 * 60 * 60 * 24)); 
                    if (diffDays < 30) { rowClass = 'expiring'; statusText = 'Истекает!'; }
                    
                    actionBtn = `<button class="btn-warning" onclick="revokeMchdFromTable(${m.id})">Отозвать</button>`;
                }

                tbody.innerHTML += `<tr class="${rowClass}">
                    <td>${m.representative_full_name || m.representative_inn}</td>
                    <td>${m.principal_name || m.principal_inn}</td>
                    <td>${m.number}</td>
                    <td>${m.issue_date}</td>
                    <td>${m.valid_to}</td>
                    <td>${statusText}</td>
                    <td>${actionBtn}</td>
                </tr>`;
            });
        }

        async function loadPlatforms() {
            const response = await fetch('/platforms'); allPlatforms = await response.json();
            const tbody = document.getElementById('platformsTableBody'); tbody.innerHTML = allPlatforms.length === 0 ? '<tr><td colspan="4" style="text-align:center; color:#888;">Нет площадок</td></tr>' : '';
            allPlatforms.forEach(p => {
                const urlCell = p.url ? `<a href="${p.url.startsWith('http') ? p.url : 'http://' + p.url}" target="_blank" onclick="event.stopPropagation()" style="color: #1976d2; text-decoration: underline;">${p.url}</a>` : '-';
                tbody.innerHTML += `<tr class="employee-row" onclick="viewPlatformCard(${p.id}, '${p.name}')"><td>${p.id}</td><td>${p.name}</td><td>${urlCell}</td><td><button class="btn-danger" onclick="event.stopPropagation(); deletePlatform(${p.id})">Удалить</button></td></tr>`;
            });
        }

        async function loadTokens() {
            const response = await fetch('/tokens'); allTokens = await response.json();
            const tbody = document.getElementById('tokensTableBody'); tbody.innerHTML = allTokens.length === 0 ? '<tr><td colspan="5" style="text-align:center; color:#888;">Нет токенов</td></tr>' : '';
            
            allTokens.forEach(t => {
                const isFree = t.status === 'свободен';
                const statusBadge = isFree ? '<span class="badge-free">Свободен</span>' : '<span class="badge-occupied">Занят</span>';
                tbody.innerHTML += `<tr>
                    <td>${t.name}</td>
                    <td>${t.number}</td>
                    <td>${statusBadge}</td>
                    <td>${t.full_name || '-'}</td>
                    <td><button class="btn-danger" onclick="deleteToken(${t.id})">Удалить</button></td>
                </tr>`;
            });
        }

        async function loadCryptoPro() {
            const response = await fetch('/cryptopro'); allCrypto = await response.json();
            const tbody = document.getElementById('cryptoproTableBody'); tbody.innerHTML = allCrypto.length === 0 ? '<tr><td colspan="5" style="text-align:center; color:#888;">Нет лицензий</td></tr>' : '';
            
            allCrypto.forEach(c => {
                const isFree = c.status === 'свободна';
                const statusBadge = isFree ? '<span class="badge-free">Свободна</span>' : '<span class="badge-occupied">Занята</span>';
                const dateText = c.valid_to ? c.valid_to : 'Бессрочно';
                
                tbody.innerHTML += `<tr>
                    <td>${c.license_key}</td>
                    <td>${dateText}</td>
                    <td>${statusBadge}</td>
                    <td>${c.full_name || '-'}</td>
                    <td><button class="btn-danger" onclick="deleteCrypto(${c.id})">Удалить</button></td>
                </tr>`;
            });
        }

        function openTokenModal() { 
            document.getElementById('addTokenForm').reset(); 
            document.getElementById('tokenStatus').value = 'свободен';
            toggleTokenEmployee();
            document.getElementById('tokenModal').style.display = 'flex'; 
        }
        
        function toggleTokenEmployee() {
            const status = document.getElementById('tokenStatus').value;
            document.getElementById('tokenEmployeeGroup').style.display = status === 'занят' ? 'block' : 'none';
        }

        function openCryptoModal() { 
            document.getElementById('addCryptoForm').reset(); 
            document.getElementById('cryptoEmployeeId').value = '';
            document.getElementById('cryptoIsPerpetual').checked = false;
            document.getElementById('cryptoDateGroup').style.display = 'block';
            document.getElementById('cryptoStatus').value = 'свободна';
            toggleCryptoEmployee();
            document.getElementById('cryptoModal').style.display = 'flex'; 
        }

        function toggleCryptoDate() {
            const isPerpetual = document.getElementById('cryptoIsPerpetual').checked;
            const dateGroup = document.getElementById('cryptoDateGroup');
            const dateInput = document.getElementById('cryptoValidTo');
            if (isPerpetual) {
                dateGroup.style.display = 'none';
                dateInput.value = '';
            } else {
                dateGroup.style.display = 'block';
            }
        }

        function toggleCryptoEmployee() {
            const status = document.getElementById('cryptoStatus').value;
            document.getElementById('cryptoEmployeeGroup').style.display = status === 'занята' ? 'block' : 'none';
        }

        async function openAssignTokenModal() {
            try {
                const empRes = await fetch('/employees');
                if (empRes.ok) allEmployees = await empRes.json();
            } catch (e) { /* оставляем прежний массив */ }

            const res = await fetch('/tokens/free');
            freeTokens = await res.json();
            
            document.getElementById('assignTokenForm').reset();
            document.getElementById('assignTokenEmpId').value = parseInt(currentEmployeeId);
            document.getElementById('assignTokenId').value = '';
            
            document.getElementById('assignTokenModal').style.display = 'flex';
            
            autocompleteToken(document.getElementById('tokenSearch'));
        }

        function autocompleteToken(inp) {
            const list = document.getElementById('autocomplete-list-token-search');
            list.innerHTML = '';
            const val = inp.value.toLowerCase(); 
            
            const matches = freeTokens.filter(t => t.number.toLowerCase().includes(val) || t.name.toLowerCase().includes(val));
            
            if (matches.length === 0) { 
                list.innerHTML = '<div style="padding: 10px; color: #888;">Нет доступных токенов</div>';
                list.style.display = 'block'; 
                return; 
            }
            
            list.style.display = 'block';
            matches.forEach(t => {
                const item = document.createElement('div'); 
                item.innerHTML = `<strong>${t.number}</strong> (${t.name})`;
                item.onclick = function() {
                    inp.value = t.number;
                    document.getElementById('assignTokenId').value = t.id;
                    list.style.display = 'none';
                };
                list.appendChild(item);
            });
        }

        async function openAssignCryptoModal() {
            try {
                const empRes = await fetch('/employees');
                if (empRes.ok) allEmployees = await empRes.json();
            } catch (e) { /* оставляем прежний массив */ }

            const res = await fetch('/cryptopro/free');
            freeCrypto = await res.json();
            
            document.getElementById('assignCryptoForm').reset();
            document.getElementById('assignCryptoEmpId').value = parseInt(currentEmployeeId);
            document.getElementById('assignCryptoId').value = '';
            
            document.getElementById('assignCryptoModal').style.display = 'flex';

            autocompleteCrypto(document.getElementById('cryptoSearch'));
        }

        function autocompleteCrypto(inp) {
            const list = document.getElementById('autocomplete-list-crypto-search');
            list.innerHTML = '';
            const val = inp.value.toLowerCase(); 
            
            const matches = freeCrypto.filter(c => c.license_key.toLowerCase().includes(val));
            
            if (matches.length === 0) { 
                list.innerHTML = '<div style="padding: 10px; color: #888;">Нет доступных лицензий</div>';
                list.style.display = 'block'; 
                return; 
            }
            
            list.style.display = 'block';
            matches.forEach(c => {
                const item = document.createElement('div'); 
                item.innerHTML = `<strong>${c.license_key}</strong>`;
                item.onclick = function() {
                    inp.value = c.license_key;
                    document.getElementById('assignCryptoId').value = c.id;
                    list.style.display = 'none';
                };
                list.appendChild(item);
            });
        }

        async function viewEmployeeCard(empId) {
            empId = parseInt(empId);
            currentEmployeeId = empId;

            let emp = allEmployees.find(e => e.id === empId);
            if (!emp) {
                try {
                    const res = await fetch('/employees');
                    if (res.ok) {
                        allEmployees = await res.json();
                        emp = allEmployees.find(e => e.id === empId);
                    }
                } catch (e) { /* игнорируем */ }
            }

            if (!emp) { alert("Ошибка: сотрудник не найден"); return; }
            document.getElementById('viewEmployeeTitle').innerText = `Карточка: ${emp.full_name}`;
            
            const isFired = emp.status === 'fired';
            document.getElementById('btn-add-cert-from-card').style.display = isFired ? 'none' : 'inline-block';
            document.getElementById('btn-add-mchd-from-card').style.display = isFired ? 'none' : 'inline-block';
            document.getElementById('btn-add-platform-from-card').style.display = isFired ? 'none' : 'inline-block';
            document.getElementById('btn-dismiss-from-card').style.display = isFired ? 'none' : 'inline-block';

            const empCertsRes = await fetch(`/employees/${empId}/certificates`);
            const empCerts = await empCertsRes.json();
            const tbodyCerts = document.getElementById('employeeCertsBody');
            if (empCerts.length === 0) { tbodyCerts.innerHTML = '<tr><td colspan="4" style="text-align:center; color:#888;">Нет сертификатов</td></tr>'; }
            else {
                tbodyCerts.innerHTML = '';
                empCerts.forEach(cert => {
                    const isRevoked = cert.status === 'revoked';
                    const statusBadge = isRevoked ? '<span class="badge-revoked">ОТОЗВАН</span>' : 'Активен';
                    const btn = isRevoked ? '' : `<button class="btn-warning" onclick="revokeCert(${cert.id})">Отозвать</button>`;
                    tbodyCerts.innerHTML += `<tr><td>${cert.thumbprint}</td><td>${cert.issuer || '-'}</td><td>${statusBadge}</td><td>${btn}</td></tr>`;
                });
            }

            const empMchdRes = await fetch(`/employees/${empId}/mchd`);
            const empMchd = await empMchdRes.json();
            const tbodyMchd = document.getElementById('employeeMchdBody');
            if (empMchd.length === 0) { tbodyMchd.innerHTML = '<tr><td colspan="4" style="text-align:center; color:#888;">Нет доверенностей</td></tr>'; }
            else {
                tbodyMchd.innerHTML = '';
                empMchd.forEach(m => {
                    const isRevoked = m.status === 'revoked';
                    const statusBadge = isRevoked ? '<span class="badge-revoked">ОТОЗВАНА</span>' : 'Активна';
                    const btn = isRevoked ? '' : `<button class="btn-warning" onclick="revokeMchd(${m.id})">Отозвать</button>`;
                    tbodyMchd.innerHTML += `<tr><td>${m.number}</td><td>${m.principal_name || m.principal_inn}</td><td>${statusBadge}</td><td>${btn}</td></tr>`;
                });
            }

            const empPlatformsRes = await fetch(`/employees/${empId}/platforms`);
            const empPlatforms = await empPlatformsRes.json();
            const tbodyPlatforms = document.getElementById('employeePlatformsBody');
            if (empPlatforms.length === 0) { tbodyPlatforms.innerHTML = '<tr><td colspan="3" style="text-align:center; color:#888;">Нет доступов к площадкам</td></tr>'; }
            else {
                tbodyPlatforms.innerHTML = '';
                empPlatforms.forEach(ep => {
                    tbodyPlatforms.innerHTML += `<tr><td>${ep.platform_name}</td><td>${ep.role || '-'}</td><td><button class="btn-danger" onclick="deleteEmpPlatform(${ep.id}, ${empId})">Исключить</button></td></tr>`;
                });
            }

            const empTokensRes = await fetch(`/employees/${empId}/tokens`);
            const empTokens = await empTokensRes.json();
            const tbodyTokens = document.getElementById('employeeTokensBody');
            if (empTokens.length === 0) { tbodyTokens.innerHTML = '<tr><td colspan="4" style="text-align:center; color:#888;">Нет закрепленных токенов</td></tr>'; }
            else {
                tbodyTokens.innerHTML = '';
                empTokens.forEach(t => {
                    tbodyTokens.innerHTML += `<tr><td>${t.name}</td><td>${t.number}</td><td>${t.status}</td><td><button class="btn-warning" onclick="returnToken(${t.id}, ${empId})">Вернуть</button></td></tr>`;
                });
            }

            const empCryptoRes = await fetch(`/employees/${empId}/cryptopro`);
            const empCrypto = await empCryptoRes.json();
            const tbodyCrypto = document.getElementById('employeeCryptoBody');
            if (empCrypto.length === 0) { tbodyCrypto.innerHTML = '<tr><td colspan="4" style="text-align:center; color:#888;">Нет закрепленных лицензий</td></tr>'; }
            else {
                tbodyCrypto.innerHTML = '';
                empCrypto.forEach(c => {
                    const dateText = c.valid_to ? c.valid_to : 'Бессрочно';
                    tbodyCrypto.innerHTML += `<tr><td>${c.license_key}</td><td>${dateText}</td><td>${c.status}</td><td><button class="btn-warning" onclick="returnCrypto(${c.id}, ${empId})">Вернуть</button></td></tr>`;
                });
            }

            document.getElementById('viewEmployeeModal').style.display = 'flex';
        }

        async function returnToken(tokenId, empId) {
            if (!confirm('Вернуть токен на склад? (Статус станет "Свободен")')) return;
            await fetch(`/tokens/${tokenId}/return`, { method: 'POST' });
            await viewEmployeeCard(empId);
            loadTokens();
            loadEmployees();
        }

        async function returnCrypto(cryptoId, empId) {
            if (!confirm('Вернуть лицензию? (Статус станет "Свободна")')) return;
            await fetch(`/cryptopro/${cryptoId}/return`, { method: 'POST' });
            await viewEmployeeCard(empId);
            loadCryptoPro();
        }

        async function viewPlatformCard(platformId, platformName) {
            document.getElementById('viewPlatformTitle').innerText = `Доступы к площадке: ${platformName}`;
            const tbody = document.getElementById('platformEmployeesBody');
            tbody.innerHTML = '<tr><td colspan="3" style="text-align:center; color:#888;">Загрузка...</td></tr>';
            document.getElementById('viewPlatformModal').style.display = 'flex';

            try {
                const response = await fetch(`/platforms/${platformId}/employees`);
                const data = await response.json();

                if (data.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="3" style="text-align:center; color:#888;">Нет сотрудников с доступом к этой площадке</td></tr>';
                } else {
                    tbody.innerHTML = '';
                    data.forEach(emp => {
                        tbody.innerHTML += `<tr>
                            <td>
                                <a href="javascript:void(0)" onclick="closeModal('viewPlatformModal'); viewEmployeeCard(${emp.employee_id})" style="color: #1976d2; text-decoration: underline; font-weight: bold;">${emp.full_name}</a>
                            </td>
                            <td>${emp.role || '-'}</td>
                            <td><button class="btn-danger" onclick="deleteEmpPlatform(${emp.id}, null, true)">Исключить</button></td>
                        </tr>`;
                    });
                }
            } catch (e) {
                tbody.innerHTML = '<tr><td colspan="3" style="text-align:center; color:red;">Ошибка загрузки данных</td></tr>';
            }
        }

        async function dismissEmployee(id) { 
            if (!confirm('Уволить сотрудника?')) return; 
            const res = await fetch(`/employees/${id}/dismiss`, { method: 'POST' }); 
            const result = await res.json();
            if (result.status === 'error') {
                alert(result.message);
                if (document.getElementById('viewEmployeeModal').style.display !== 'flex') {
                    setTimeout(() => {
                        switchTab('tab-employees', document.getElementById('btn-tab-employees'));
                        viewEmployeeCard(parseInt(id));
                    }, 100);
                }
            } else {
                closeModal('viewEmployeeModal');
                loadEmployees(); 
                loadCryptoPro();
            }
        }

        async function revokeCert(id) { 
            if (!confirm('Отозвать сертификат?')) return; 
            await fetch(`/certificates/${id}/revoke`, { method: 'POST' }); 
            await viewEmployeeCard(currentEmployeeId);
            loadCertificates(); 
        }

        async function revokeMchd(id) { 
            if (!confirm('Отозвать доверенность?')) return; 
            await fetch(`/mchd/${id}/revoke`, { method: 'POST' }); 
            await viewEmployeeCard(currentEmployeeId);
            loadMchd(); 
        }

        async function revokeCertFromTable(id) {
            if (!confirm('Отозвать сертификат?')) return; 
            await fetch(`/certificates/${id}/revoke`, { method: 'POST' }); 
            loadCertificates(); 
        }

        async function revokeMchdFromTable(id) {
            if (!confirm('Отозвать доверенность?')) return; 
            await fetch(`/mchd/${id}/revoke`, { method: 'POST' }); 
            loadMchd(); 
        }

        async function deleteToken(id) { if (!confirm('Удалить токен?')) return; await fetch(`/tokens/${id}`, { method: 'DELETE' }); loadTokens(); loadEmployees(); }
        async function deleteCrypto(id) { if (!confirm('Удалить лицензию?')) return; await fetch(`/cryptopro/${id}`, { method: 'DELETE' }); loadCryptoPro(); }

        async function deleteCert(id) { if (!confirm('Удалить сертификат?')) return; await fetch(`/certificates/${id}`, { method: 'DELETE' }); loadCertificates(); if (document.getElementById('viewEmployeeModal').style.display === 'flex') viewEmployeeCard(currentEmployeeId); }
        async function deleteMchd(id) { if (!confirm('Удалить доверенность?')) return; await fetch(`/mchd/${id}`, { method: 'DELETE' }); loadMchd(); if (document.getElementById('viewEmployeeModal').style.display === 'flex') viewEmployeeCard(currentEmployeeId); }
        async function deletePlatform(id) { if (!confirm('Удалить площадку?')) return; await fetch(`/platforms/${id}`, { method: 'DELETE' }); loadPlatforms(); }
        
        async function deleteEmpPlatform(id, empId, fromPlatformView = false) { 
            if (!confirm('Исключить сотрудника из площадки?')) return; 
            await fetch(`/employee_platforms/${id}`, { method: 'DELETE' }); 
            if (fromPlatformView) {
                loadPlatforms(); 
            } else if (empId) {
                viewEmployeeCard(empId); 
            }
        }

        function openPlatformModal() { document.getElementById('platformModal').style.display = 'flex'; }
        
        async function openAddEmpPlatformModal() {
            document.getElementById('empPlatformEmpId').value = currentEmployeeId;
            document.getElementById('addEmpPlatformForm').reset();
            const select = document.getElementById('platformSelect');
            select.innerHTML = '<option value="">Выберите площадку...</option>';
            if(allPlatforms.length === 0) await loadPlatforms();
            allPlatforms.forEach(p => { select.innerHTML += `<option value="${p.id}">${p.name}</option>`; });
            document.getElementById('roleSelect').innerHTML = '<option value="">Сначала выберите площадку...</option>';
            document.getElementById('empPlatformModal').style.display = 'flex';
        }

        function updateRoles() {
            const platformId = document.getElementById('platformSelect').value;
            const roleSelect = document.getElementById('roleSelect');
            if (!platformId) { roleSelect.innerHTML = '<option value="">Сначала выберите площадку...</option>'; return; }
            const platform = allPlatforms.find(p => p.id == platformId);
            roleSelect.innerHTML = '<option value="">Выберите роль...</option>';
            if (platform && platform.roles) {
                const roles = platform.roles.split(',').map(r => r.trim());
                roles.forEach(role => { if(role) roleSelect.innerHTML += `<option value="${role}">${role}</option>`; });
            } else {
                roleSelect.innerHTML += `<option value="Стандартный доступ">Стандартный доступ</option>`;
            }
        }

        document.getElementById('addEmployeeForm').addEventListener('submit', async (e) => {
            e.preventDefault(); 
            
            const innInput = document.getElementById('innInput');
            if (innInput.value.length !== 12) return alert('ИНН должен содержать ровно 12 цифр!');
            
            const lastName = document.getElementById('empLastName').value.trim();
            const firstName = document.getElementById('empFirstName').value.trim();
            const middleName = document.getElementById('empMiddleName').value.trim();

            if (!lastName || !firstName) return alert('Заполните Фамилию и Имя!');

            const fullName = `${lastName} ${firstName} ${middleName}`.trim();
            const formData = new FormData(e.target); 
            const data = Object.fromEntries(formData.entries());
            data.full_name = fullName;

            try {
                if (data.position === 'NEW') {
                    if (!data.new_position.trim()) return alert('Введите название новой должности');
                    await fetch('/positions', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ name: data.new_position.trim() }) });
                    data.position = data.new_position.trim();
                }
                delete data.new_position;

                const res = await fetch('/employees', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data) });
                
                // Если сервер вернул ошибку 500, показываем её!
                if (!res.ok) {
                    const text = await res.text();
                    throw new Error(`Ошибка сервера: ${res.status}. ${text.substring(0, 100)}`);
                }

                const result = await res.json(); 
                if (result.status === 'error') alert(result.message); 
                else { closeModal('employeeModal'); loadEmployees(); }
                
            } catch (error) {
                alert("Не удалось сохранить сотрудника.\n" + error.message);
                console.error(error);
            }
        });

        document.getElementById('addCertForm').addEventListener('submit', async (e) => {
            e.preventDefault(); if (!document.getElementById('certEmployeeId').value) return alert('Выберите сотрудника из выпадающего списка!');
            const formData = new FormData(e.target); const data = Object.fromEntries(formData.entries());
            const res = await fetch('/certificates', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data) });
            const result = await res.json(); if (result.status === 'error') alert(result.message); else { closeModal('certModal'); loadCertificates(); if (document.getElementById('viewEmployeeModal').style.display === 'flex') viewEmployeeCard(currentEmployeeId); }
        });
        document.getElementById('addMchdForm').addEventListener('submit', async (e) => {
            e.preventDefault(); if (!document.getElementById('mchdRepId').value) return alert('Выберите представителя из выпадающего списка!');
            const formData = new FormData(e.target); const data = Object.fromEntries(formData.entries());
            const res = await fetch('/mchd', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data) });
            const result = await res.json(); if (result.status === 'error') alert(result.message); else { closeModal('mchdModal'); loadMchd(); if (document.getElementById('viewEmployeeModal').style.display === 'flex') viewEmployeeCard(currentEmployeeId); }
        });
        document.getElementById('addPlatformForm').addEventListener('submit', async (e) => {
            e.preventDefault(); const data = Object.fromEntries(new FormData(e.target).entries());
            const res = await fetch('/platforms', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data) });
            if (res.ok) { closeModal('platformModal'); loadPlatforms(); }
        });
        document.getElementById('addEmpPlatformForm').addEventListener('submit', async (e) => {
            e.preventDefault(); const data = Object.fromEntries(new FormData(e.target).entries());
            const empId = data.employee_id;
            const res = await fetch('/employee_platforms', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data) });
            if (res.ok) { closeModal('empPlatformModal'); viewEmployeeCard(empId); }
        });

        document.getElementById('addTokenForm').addEventListener('submit', async (e) => {
            e.preventDefault(); 
            const formData = new FormData(e.target); const data = Object.fromEntries(formData.entries());
            if (data.status === 'свободен') data.employee_id = null;
            const res = await fetch('/tokens', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data) });
            const result = await res.json(); if (result.status === 'error') alert(result.message); else { closeModal('tokenModal'); loadTokens(); loadEmployees(); }
        });

        document.getElementById('addCryptoForm').addEventListener('submit', async (e) => {
            e.preventDefault(); 
            const formData = new FormData(e.target); const data = Object.fromEntries(formData.entries());
            
            if (document.getElementById('cryptoIsPerpetual').checked) {
                data.valid_to = null;
            }
            if (data.status === 'свободна') {
                data.employee_id = null;
            }

            const res = await fetch('/cryptopro', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data) });
            const result = await res.json(); if (result.status === 'error') alert(result.message); else { closeModal('cryptoModal'); loadCryptoPro(); }
        });

        document.getElementById('assignTokenForm').addEventListener('submit', async (e) => {
            e.preventDefault();
            const tokenId = document.getElementById('assignTokenId').value;
            const empId = parseInt(document.getElementById('assignTokenEmpId').value);
            if (!tokenId) return alert('Выберите токен из списка!');

            const res = await fetch(`/tokens/${tokenId}/assign`, { 
                method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ employee_id: empId }) 
            });
            if (res.ok) {
                closeModal('assignTokenModal');
                await viewEmployeeCard(empId);
                loadTokens(); 
                loadEmployees();
            } else {
                alert('Ошибка при закреплении токена');
            }
        });

        document.getElementById('assignCryptoForm').addEventListener('submit', async (e) => {
            e.preventDefault();
            const cryptoId = document.getElementById('assignCryptoId').value;
            const empId = parseInt(document.getElementById('assignCryptoEmpId').value);
            if (!cryptoId) return alert('Выберите лицензию из списка!');

            const res = await fetch(`/cryptopro/${cryptoId}/assign`, { 
                method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ employee_id: empId }) 
            });
            if (res.ok) {
                closeModal('assignCryptoModal');
                await viewEmployeeCard(empId);
                loadCryptoPro(); 
            } else {
                alert('Ошибка при закреплении лицензии');
            }
        });

        async function uploadXmlFile(input) {
            if (!input.files || input.files.length === 0) return;
            const formData = new FormData(); formData.append("file", input.files[0]);
            try {
                const res = await fetch('/upload/mchd_xml', { method: 'POST', body: formData }); const result = await res.json();
                if (result.status === 'error') alert(result.message); else { alert('Успех! МЧД добавлена.'); loadMchd(); }
            } catch (e) { alert('Ошибка при загрузке файла'); } input.value = '';
        }
        function filterTable() {
            const filter = document.getElementById('searchInput').value.toLowerCase();
            document.querySelectorAll('#tableBody tr').forEach(row => { row.style.display = row.innerText.toLowerCase().includes(filter) ? '' : 'none'; });
        }
        
        document.addEventListener('DOMContentLoaded', () => {
            const savedTab = localStorage.getItem('activeTab') || 'tab-employees';
            const btnId = 'btn-' + savedTab;
            const tabBtn = document.getElementById(btnId);
            switchTab(savedTab, tabBtn);
        });

        // ==========================================
        // ИМПОРТ ИЗ EXCEL
        // ==========================================
        const IMPORT_TEMPLATES = {
            employees: [
                ['ИНН', 'ФИО', 'Должность', 'Email'],
                ['770123456789', 'Иванов Иван Иванович', 'Менеджер', 'ivanov@example.com'],
            ],
            certificates: [
                ['ИНН сотрудника', 'Отпечаток', 'Серийный номер', 'Издатель', 'Действует с', 'Действует до'],
                ['770123456789', 'ABC123DEF456...', '01A2B3C4', 'АО "НПФ"', '01.01.2024', '31.12.2025'],
            ],
            mchd: [
                ['Номер', 'Дата выдачи', 'ИНН доверителя', 'Доверитель', 'ИНН представителя', 'Действует с', 'Действует до', 'Полномочия'],
                ['UUID-...', '01.01.2024', '5027287864', 'ООО "ПК Инвест-Ба"', '770123456789', '01.01.2024', '31.12.2025', 'Подписание договоров'],
            ],
            platforms: [
                ['Название', 'Ссылка', 'Роли'],
                ['Сбербанк-АСТ', 'https://utp.sberbank-ast.ru', 'Администратор, Подача заявок'],
            ],
            tokens: [
                ['Название', 'Номер', 'ИНН сотрудника'],
                ['Рутокен ЭЦП 2.0', '123456789', ''],
            ],
            cryptopro: [
                ['Ключ лицензии', 'Действует до', 'ИНН сотрудника'],
                ['XXXXX-XXXXX-XXXXX-XXXXX-XXXXX', '31.12.2025', ''],
            ],
        };

        function downloadTemplate(type) {
            const rows = IMPORT_TEMPLATES[type];
            if (!rows) return;
            const csv = rows.map(r => r.map(c => `"${String(c).replace(/"/g,'""')}"`).join(';')).join('\n');
            const blob = new Blob(['\uFEFF' + csv], { type: 'text/csv;charset=utf-8;' });
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = `template_${type}.csv`;
            document.body.appendChild(a);
            a.click();
            document.body.removeChild(a);
            URL.revokeObjectURL(url);
        }

        async function uploadFile(input, type) {
            if (!input.files || input.files.length === 0) return;
            const resultDiv = document.getElementById('res_' + type);
            resultDiv.style.display = 'block';
            resultDiv.className = 'result';
            resultDiv.textContent = 'Загрузка...';

            const formData = new FormData();
            formData.append('file', input.files[0]);

            try {
                const res = await fetch('/upload/' + type, { method: 'POST', body: formData });
                const data = await res.json();

                if (data.status === 'ok') {
                    resultDiv.className = 'result ok';
                    let msg = `Успешно: ${data.success || 0}, ошибок: ${data.errors ? data.errors.length : 0}`;
                    if (data.errors && data.errors.length) {
                        msg += '\n\nОшибки:\n' + data.errors.slice(0, 20).join('\n');
                        if (data.errors.length > 20) msg += `\n...и ещё ${data.errors.length - 20}`;
                    }
                    resultDiv.textContent = msg;
                } else {
                    resultDiv.className = 'result err';
                    resultDiv.textContent = 'Ошибка: ' + (data.message || 'неизвестная');
                }
            } catch (e) {
                resultDiv.className = 'result err';
                resultDiv.textContent = 'Ошибка сети: ' + e.message;
            } finally {
                input.value = '';
            }
        }
    </script>
</body>
</html>
"""

@app.get("/", response_class=HTMLResponse)
def read_root():
    return HTML_PAGE

# ==========================================
# ШАБЛОНЫ ДЛЯ СКАЧИВАНИЯ
# ==========================================
TEMPLATES = {
    "employees":     ["ИНН", "ФИО", "Должность", "Email"],
    "certificates":  ["ИНН сотрудника", "Отпечаток", "Серийный номер", "Издатель", "Действует с", "Действует до"],
    "mchd":          ["Номер", "Дата выдачи", "ИНН доверителя", "Доверитель", "ИНН представителя", "Действует с", "Действует до", "Полномочия"],
    "platforms":     ["Название", "Ссылка", "Роли"],
    "tokens":        ["Название", "Номер", "ИНН сотрудника"],
    "cryptopro":     ["Ключ лицензии", "Действует до", "ИНН сотрудника"],
}

@app.get("/templates/{template_type}")
async def download_template(template_type: str):
    cols = TEMPLATES.get(template_type)
    if not cols:
        return {"status": "error", "message": "Неизвестный шаблон"}
    df = pd.DataFrame([cols], columns=cols)
    return _excel_response(df, f"template_{template_type}.xlsx")

# ==========================================
# API ДЛЯ СОТРУДНИКОВ
# ==========================================
@app.get("/employees")
async def get_employees():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT e.id, e.inn, e.full_name, e.position, e.status,
                   CASE WHEN EXISTS (
                       SELECT 1 FROM tokens t WHERE t.employee_id = e.id
                   ) THEN TRUE ELSE FALSE END AS has_tokens
            FROM employees e
            ORDER BY 
                CASE WHEN e.status = 'active' THEN 1 ELSE 2 END ASC, 
                e.full_name ASC
        """
        rows = await conn.fetch(query)
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.post("/employees")
async def create_employee(request: Request):
    data = await request.json()
    inn_str = data.get('inn', '').strip()
    if len(inn_str) != 12: return {"status": "error", "message": "ИНН должен содержать ровно 12 цифр!"}
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        existing = await conn.fetchval("SELECT id FROM employees WHERE inn = $1", inn_str)
        if existing: return {"status": "error", "message": "Сотрудник с таким ИНН уже есть!"}
        await conn.execute("""
            INSERT INTO employees (inn, full_name, position, email) 
            VALUES ($1, $2, $3, $4)
        """, inn_str, data['full_name'].strip(), data.get('position'), data.get('email'))
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": f"Ошибка: {str(e)}"}
    finally:
        await conn.close()

@app.post("/employees/{emp_id}/dismiss")
async def dismiss_employee(emp_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        active_certs = await conn.fetchval("SELECT COUNT(*) FROM certificates WHERE employee_id = $1 AND status = 'active'", emp_id)
        if active_certs > 0:
            return {"status": "error", "message": f"Нельзя уволить: у сотрудника есть действующие сертификаты ({active_certs} шт.). Сначала отзовите их в карточке."}

        active_mchd = await conn.fetchval("SELECT COUNT(*) FROM mchd WHERE representative_id = $1 AND status = 'active'", emp_id)
        if active_mchd > 0:
            return {"status": "error", "message": f"Нельзя уволить: у сотрудника есть действующие МЧД ({active_mchd} шт.). Сначала отзовите их в карточке."}

        active_platforms = await conn.fetchval("SELECT COUNT(*) FROM employee_platforms WHERE employee_id = $1", emp_id)
        if active_platforms > 0:
            return {"status": "error", "message": f"Нельзя уволить: у сотрудника есть доступы к площадкам ({active_platforms} шт.). Сначала исключите его из них в карточке."}

        active_tokens = await conn.fetchval("SELECT COUNT(*) FROM tokens WHERE employee_id = $1", emp_id)
        if active_tokens > 0:
            return {"status": "error", "message": f"Нельзя уволить: у сотрудника на руках числятся токены ({active_tokens} шт.). Сначала нажмите 'Вернуть' в карточке."}

        await conn.execute("UPDATE cryptopro SET status = 'свободна', employee_id = NULL WHERE employee_id = $1", emp_id)

        await conn.execute("UPDATE employees SET status = 'fired', updated_at = now() WHERE id = $1", emp_id)
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": f"Ошибка: {str(e)}"}
    finally:
        await conn.close()

# ==========================================
# ИМПОРТ: СОТРУДНИКИ
# ==========================================
@app.post("/upload/employees")
async def upload_employees(file: UploadFile = File(...)):
    try:
        df = _read_excel(await file.read())
    except Exception as e:
        return {"status": "error", "message": f"Ошибка файла: {str(e)}"}
    required = ["ИНН", "ФИО"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        return {"status": "error", "message": f"Нет обязательных колонок: {', '.join(missing)}"}

    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    success, errors = 0, []
    try:
        for idx, row in df.iterrows():
            line = idx + 2
            try:
                inn = _clean(row['ИНН'])
                full_name = _clean(row['ФИО'])
                if not inn: errors.append(f"Строка {line}: пустой ИНН"); continue
                if len(inn) != 12: errors.append(f"Строка {line}: ИНН '{inn}' должен содержать ровно 12 цифр"); continue
                if not full_name: errors.append(f"Строка {line}: пустое ФИО"); continue
                position = _clean(row.get('Должность')) or None
                email = _clean(row.get('Email')) or None
                await conn.execute("""
                    INSERT INTO employees (inn, full_name, position, email)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (inn) DO UPDATE SET
                        full_name = EXCLUDED.full_name,
                        position  = EXCLUDED.position,
                        email     = COALESCE(EXCLUDED.email, employees.email),
                        updated_at = now()
                """, inn, full_name, position, email)
                success += 1
            except Exception as e:
                errors.append(f"Строка {line}: {e}")
    finally:
        await conn.close()
    return {"status": "ok", "success": success, "errors": errors}

# ==========================================
# API ДЛЯ ДОЛЖНОСТЕЙ
# ==========================================
@app.get("/positions")
async def get_positions():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        rows = await conn.fetch("SELECT id, name FROM positions ORDER BY name")
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.post("/positions")
async def create_position(request: Request):
    data = await request.json()
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("INSERT INTO positions (name) VALUES ($1) ON CONFLICT DO NOTHING", data['name'].strip())
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

# ==========================================
# API ДЛЯ СЕРТИФИКАТОВ
# ==========================================
@app.get("/certificates")
async def get_certificates():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT c.id, c.thumbprint, c.issuer, c.valid_from, c.valid_to, c.status, e.id AS employee_id, e.full_name 
            FROM certificates c
            JOIN employees e ON c.employee_id = e.id
            ORDER BY 
                CASE WHEN c.status = 'active' THEN 1 ELSE 2 END ASC,
                c.valid_to ASC
        """
        rows = await conn.fetch(query)
        result = []
        for r in rows:
            d = dict(r)
            if d['valid_to']: d['valid_to'] = d['valid_to'].strftime('%Y-%m-%d')
            if d['valid_from']: d['valid_from'] = d['valid_from'].strftime('%Y-%m-%d')
            result.append(d)
        return result
    finally:
        await conn.close()

@app.get("/employees/{emp_id}/certificates")
async def get_employee_certificates(emp_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT c.id, c.thumbprint, c.issuer, c.valid_from, c.valid_to, c.status
            FROM certificates c
            WHERE c.employee_id = $1
            ORDER BY 
                CASE WHEN c.status = 'active' THEN 1 ELSE 2 END ASC,
                c.valid_to ASC
        """
        rows = await conn.fetch(query, emp_id)
        result = []
        for r in rows:
            d = dict(r)
            if d['valid_to']: d['valid_to'] = d['valid_to'].strftime('%Y-%m-%d')
            if d['valid_from']: d['valid_from'] = d['valid_from'].strftime('%Y-%m-%d')
            result.append(d)
        return result
    finally:
        await conn.close()

@app.post("/certificates")
async def create_certificate(request: Request):
    data = await request.json()
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        emp_status = await conn.fetchval("SELECT status FROM employees WHERE id = $1", int(data['employee_id']))
        if emp_status == 'fired':
            return {"status": "error", "message": "Нельзя добавить сертификат уволенному сотруднику!"}

        valid_from = datetime.strptime(data['valid_from'], '%Y-%m-%d').date()
        valid_to = datetime.strptime(data['valid_to'], '%Y-%m-%d').date()
        await conn.execute("""
            INSERT INTO certificates (employee_id, thumbprint, serial_number, issuer, valid_from, valid_to)
            VALUES ($1, $2, $3, $4, $5, $6)
        """, int(data['employee_id']), data['thumbprint'].strip(), data.get('serial_number'), data.get('issuer'), valid_from, valid_to)
        return {"status": "ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status": "error", "message": "Сертификат с таким отпечатком уже существует!"}
    except Exception as e:
        return {"status": "error", "message": f"Ошибка: {str(e)}"}
    finally:
        await conn.close()

@app.post("/certificates/{cert_id}/revoke")
async def revoke_certificate(cert_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("UPDATE certificates SET status = 'revoked' WHERE id = $1", cert_id)
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.delete("/certificates/{cert_id}")
async def delete_certificate(cert_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("DELETE FROM certificates WHERE id = $1", cert_id)
        return {"status": "ok"}
    finally:
        await conn.close()

# ==========================================
# ИМПОРТ: СЕРТИФИКАТЫ
# ==========================================
@app.post("/upload/certificates")
async def upload_certificates(file: UploadFile = File(...)):
    try:
        df = _read_excel(await file.read())
    except Exception as e:
        return {"status": "error", "message": f"Ошибка файла: {str(e)}"}
    required = ["ИНН сотрудника", "Отпечаток", "Действует с", "Действует до"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        return {"status": "error", "message": f"Нет обязательных колонок: {', '.join(missing)}"}

    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    success, errors = 0, []
    try:
        for idx, row in df.iterrows():
            line = idx + 2
            try:
                emp_inn = _clean(row['ИНН сотрудника'])
                thumb = _clean(row['Отпечаток'])
                vf = _parse_date(row['Действует с'])
                vt = _parse_date(row['Действует до'])
                if not emp_inn or not thumb:
                    errors.append(f"Строка {line}: пустой ИНН/Отпечаток"); continue
                if not vf or not vt:
                    errors.append(f"Строка {line}: неверная дата"); continue
                emp_id = await conn.fetchval("SELECT id FROM employees WHERE inn = $1", emp_inn)
                if not emp_id:
                    errors.append(f"Строка {line}: сотрудник с ИНН {emp_inn} не найден"); continue
                serial = _clean(row.get('Серийный номер')) or None
                issuer = _clean(row.get('Издатель')) or None
                await conn.execute("""
                    INSERT INTO certificates (employee_id, thumbprint, serial_number, issuer, valid_from, valid_to)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (thumbprint) DO UPDATE SET
                        employee_id  = EXCLUDED.employee_id,
                        serial_number = EXCLUDED.serial_number,
                        issuer       = EXCLUDED.issuer,
                        valid_from   = EXCLUDED.valid_from,
                        valid_to     = EXCLUDED.valid_to,
                        status       = 'active',
                        updated_at   = now()
                """, emp_id, thumb, serial, issuer, vf, vt)
                success += 1
            except Exception as e:
                errors.append(f"Строка {line}: {e}")
    finally:
        await conn.close()
    return {"status": "ok", "success": success, "errors": errors}

# ==========================================
# API ДЛЯ МЧД
# ==========================================
@app.get("/mchd")
async def get_mchd():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT m.id, m.number, m.issue_date, m.principal_inn, m.principal_name, 
                   m.representative_id, m.representative_inn, m.valid_to, m.status,
                   e.full_name AS representative_full_name
            FROM mchd m
            LEFT JOIN employees e ON m.representative_id = e.id
            ORDER BY 
                CASE WHEN m.status = 'active' THEN 1 ELSE 2 END ASC,
                m.valid_to ASC
        """
        rows = await conn.fetch(query)
        result = []
        for r in rows:
            d = dict(r)
            if d['valid_to']: d['valid_to'] = d['valid_to'].strftime('%Y-%m-%d')
            if d['issue_date']: d['issue_date'] = d['issue_date'].strftime('%Y-%m-%d')
            result.append(d)
        return result
    finally:
        await conn.close()

@app.get("/employees/{emp_id}/mchd")
async def get_employee_mchd(emp_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT id, number, principal_name, principal_inn, valid_to, status
            FROM mchd
            WHERE representative_id = $1
            ORDER BY 
                CASE WHEN status = 'active' THEN 1 ELSE 2 END ASC,
                valid_to ASC
        """
        rows = await conn.fetch(query, emp_id)
        result = []
        for r in rows:
            d = dict(r)
            if d['valid_to']: d['valid_to'] = d['valid_to'].strftime('%Y-%m-%d')
            result.append(d)
        return result
    finally:
        await conn.close()

@app.post("/mchd")
async def create_mchd(request: Request):
    data = await request.json()
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        rep_status = await conn.fetchval("SELECT status FROM employees WHERE id = $1", int(data['representative_id']))
        if rep_status == 'fired':
            return {"status": "error", "message": "Нельзя выдать МЧД уволенному сотруднику!"}

        valid_from = datetime.strptime(data['valid_from'], '%Y-%m-%d').date()
        valid_to = datetime.strptime(data['valid_to'], '%Y-%m-%d').date()
        issue_date = datetime.strptime(data['issue_date'], '%Y-%m-%d').date()
        
        await conn.execute("""
            INSERT INTO mchd (number, issue_date, principal_inn, principal_name, representative_id, representative_inn, representative_name, valid_from, valid_to, authority_text)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """, data['number'].strip(), issue_date, data['principal_inn'], data.get('principal_name'), 
             int(data['representative_id']), data['representative_inn'], data.get('representative_name'),
             valid_from, valid_to, data.get('authority_text'))
        return {"status": "ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status": "error", "message": "МЧД с таким номером уже существует!"}
    except Exception as e:
        return {"status": "error", "message": f"Ошибка: {str(e)}"}
    finally:
        await conn.close()

@app.post("/mchd/{mchd_id}/revoke")
async def revoke_mchd(mchd_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("UPDATE mchd SET status = 'revoked' WHERE id = $1", mchd_id)
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.delete("/mchd/{mchd_id}")
async def delete_mchd(mchd_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("DELETE FROM mchd WHERE id = $1", mchd_id)
        return {"status": "ok"}
    finally:
        await conn.close()

@app.post("/upload/mchd_xml")
async def upload_mchd_xml(file: UploadFile = File(...)):
    return {"status": "error", "message": "Автоматический разбор XML пока в разработке. Пожалуйста, добавьте МЧД вручную или через Excel."}

# ==========================================
# ИМПОРТ: МЧД
# ==========================================
@app.post("/upload/mchd")
async def upload_mchd(file: UploadFile = File(...)):
    try:
        df = _read_excel(await file.read())
    except Exception as e:
        return {"status": "error", "message": f"Ошибка файла: {str(e)}"}
    required = ["Номер", "Дата выдачи", "ИНН доверителя", "ИНН представителя", "Действует с", "Действует до"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        return {"status": "error", "message": f"Нет обязательных колонок: {', '.join(missing)}"}

    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    success, errors = 0, []
    try:
        for idx, row in df.iterrows():
            line = idx + 2
            try:
                number = _clean(row['Номер'])
                issue = _parse_date(row['Дата выдачи'])
                principal_inn = _clean(row['ИНН доверителя'])
                rep_inn = _clean(row['ИНН представителя'])
                vf = _parse_date(row['Действует с'])
                vt = _parse_date(row['Действует до'])
                if not number or not issue or not principal_inn or not rep_inn or not vf or not vt:
                    errors.append(f"Строка {line}: не все обязательные поля заполнены"); continue
                rep = await conn.fetchrow("SELECT id, full_name FROM employees WHERE inn = $1", rep_inn)
                if not rep:
                    errors.append(f"Строка {line}: представитель с ИНН {rep_inn} не найден"); continue
                principal_name = _clean(row.get('Доверитель')) or None
                authority_text = _clean(row.get('Полномочия')) or None
                await conn.execute("""
                    INSERT INTO mchd (number, issue_date, principal_inn, principal_name,
                                      representative_id, representative_inn, representative_name,
                                      valid_from, valid_to, authority_text)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    ON CONFLICT (number, issue_date, principal_inn) DO UPDATE SET
                        principal_name      = COALESCE(EXCLUDED.principal_name, mchd.principal_name),
                        representative_id   = EXCLUDED.representative_id,
                        representative_inn  = EXCLUDED.representative_inn,
                        representative_name = EXCLUDED.representative_name,
                        valid_from          = EXCLUDED.valid_from,
                        valid_to            = EXCLUDED.valid_to,
                        authority_text      = COALESCE(EXCLUDED.authority_text, mchd.authority_text),
                        status              = 'active',
                        updated_at          = now()
                """, number, issue, principal_inn, principal_name,
                     rep['id'], rep_inn, rep['full_name'],
                     vf, vt, authority_text)
                success += 1
            except Exception as e:
                errors.append(f"Строка {line}: {e}")
    finally:
        await conn.close()
    return {"status": "ok", "success": success, "errors": errors}

# ==========================================
# API ДЛЯ ПЛОЩАДОК
# ==========================================
@app.get("/platforms")
async def get_platforms():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        rows = await conn.fetch("SELECT id, name, url, roles FROM platforms ORDER BY name")
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.post("/platforms")
async def create_platform(request: Request):
    data = await request.json()
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("INSERT INTO platforms (name, url, roles) VALUES ($1, $2, $3)", data['name'].strip(), data.get('url'), data.get('roles'))
        return {"status": "ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status": "error", "message": "Площадка с таким названием уже есть!"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.delete("/platforms/{platform_id}")
async def delete_platform(platform_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("DELETE FROM platforms WHERE id = $1", platform_id)
        return {"status": "ok"}
    finally:
        await conn.close()

@app.get("/employees/{emp_id}/platforms")
async def get_employee_platforms(emp_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT ep.id, ep.role, p.name AS platform_name
            FROM employee_platforms ep
            JOIN platforms p ON ep.platform_id = p.id
            WHERE ep.employee_id = $1
        """
        rows = await conn.fetch(query, emp_id)
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.get("/platforms/{platform_id}/employees")
async def get_platform_employees(platform_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT ep.id, ep.role, e.id AS employee_id, e.full_name
            FROM employee_platforms ep
            JOIN employees e ON ep.employee_id = e.id
            WHERE ep.platform_id = $1
        """
        rows = await conn.fetch(query, platform_id)
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.post("/employee_platforms")
async def create_employee_platform(request: Request):
    data = await request.json()
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        emp_status = await conn.fetchval("SELECT status FROM employees WHERE id = $1", int(data['employee_id']))
        if emp_status == 'fired':
            return {"status": "error", "message": "Нельзя выдать доступ уволенному сотруднику!"}

        await conn.execute("""
            INSERT INTO employee_platforms (employee_id, platform_id, role)
            VALUES ($1, $2, $3)
        """, int(data['employee_id']), int(data['platform_id']), data.get('role') or None)
        return {"status": "ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status": "error", "message": "У сотрудника уже есть доступ к этой площадке!"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.delete("/employee_platforms/{ep_id}")
async def delete_employee_platform(ep_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("DELETE FROM employee_platforms WHERE id = $1", ep_id)
        return {"status": "ok"}
    finally:
        await conn.close()

# ==========================================
# ИМПОРТ: ПЛОЩАДКИ
# ==========================================
@app.post("/upload/platforms")
async def upload_platforms(file: UploadFile = File(...)):
    try:
        df = _read_excel(await file.read())
    except Exception as e:
        return {"status": "error", "message": f"Ошибка файла: {str(e)}"}
    if "Название" not in df.columns:
        return {"status": "error", "message": "Нет обязательной колонки 'Название'"}

    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    success, errors = 0, []
    try:
        for idx, row in df.iterrows():
            line = idx + 2
            try:
                name = _clean(row['Название'])
                if not name:
                    errors.append(f"Строка {line}: пустое название"); continue
                url = _clean(row.get('Ссылка')) or None
                roles = _clean(row.get('Роли')) or None
                await conn.execute("""
                    INSERT INTO platforms (name, url, roles) VALUES ($1, $2, $3)
                    ON CONFLICT (name) DO UPDATE SET
                        url  = COALESCE(EXCLUDED.url, platforms.url),
                        roles = COALESCE(EXCLUDED.roles, platforms.roles)
                """, name, url, roles)
                success += 1
            except Exception as e:
                errors.append(f"Строка {line}: {e}")
    finally:
        await conn.close()
    return {"status": "ok", "success": success, "errors": errors}

# ==========================================
# API ДЛЯ ТОКЕНОВ
# ==========================================
@app.get("/tokens")
async def get_tokens():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT t.id, t.name, t.number, t.status, e.full_name
            FROM tokens t
            LEFT JOIN employees e ON t.employee_id = e.id
            ORDER BY t.name
        """
        rows = await conn.fetch(query)
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.get("/tokens/free")
async def get_free_tokens():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        rows = await conn.fetch("SELECT id, name, number FROM tokens WHERE status = 'свободен' ORDER BY number")
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.get("/employees/{emp_id}/tokens")
async def get_employee_tokens(emp_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = "SELECT id, name, number, status FROM tokens WHERE employee_id = $1"
        rows = await conn.fetch(query, emp_id)
        return [dict(r) for r in rows]
    finally:
        await conn.close()

@app.post("/tokens")
async def create_token(request: Request):
    data = await request.json()
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        emp_id = int(data['employee_id']) if data.get('employee_id') else None
        await conn.execute("""
            INSERT INTO tokens (name, number, status, employee_id)
            VALUES ($1, $2, $3, $4)
        """, data['name'].strip(), data['number'].strip(), data['status'], emp_id)
        return {"status": "ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status": "error", "message": "Токен с таким номером уже существует!"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.post("/tokens/{token_id}/assign")
async def assign_token(token_id: int, request: Request):
    data = await request.json()
    emp_id = int(data['employee_id'])
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("UPDATE tokens SET status = 'занят', employee_id = $1 WHERE id = $2", emp_id, token_id)
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.post("/tokens/{token_id}/return")
async def return_token(token_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("UPDATE tokens SET status = 'свободен', employee_id = NULL WHERE id = $1", token_id)
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.delete("/tokens/{token_id}")
async def delete_token(token_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("DELETE FROM tokens WHERE id = $1", token_id)
        return {"status": "ok"}
    finally:
        await conn.close()

# ==========================================
# ИМПОРТ: ТОКЕНЫ
# ==========================================
@app.post("/upload/tokens")
async def upload_tokens(file: UploadFile = File(...)):
    try:
        df = _read_excel(await file.read())
    except Exception as e:
        return {"status": "error", "message": f"Ошибка файла: {str(e)}"}
    required = ["Название", "Номер"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        return {"status": "error", "message": f"Нет обязательных колонок: {', '.join(missing)}"}

    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    success, errors = 0, []
    try:
        for idx, row in df.iterrows():
            line = idx + 2
            try:
                name = _clean(row['Название'])
                number = _clean(row['Номер'])
                if not name or not number:
                    errors.append(f"Строка {line}: пустое название или номер"); continue
                emp_inn = _clean(row.get('ИНН сотрудника'))
                emp_id = None
                status = 'свободен'
                if emp_inn:
                    emp = await conn.fetchrow("SELECT id FROM employees WHERE inn = $1", emp_inn)
                    if not emp:
                        errors.append(f"Строка {line}: сотрудник с ИНН {emp_inn} не найден, токен загружен как свободный")
                    else:
                        emp_id = emp['id']
                        status = 'занят'
                await conn.execute("""
                    INSERT INTO tokens (name, number, status, employee_id)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (number) DO UPDATE SET
                        name        = EXCLUDED.name,
                        status      = EXCLUDED.status,
                        employee_id = EXCLUDED.employee_id
                """, name, number, status, emp_id)
                success += 1
            except Exception as e:
                errors.append(f"Строка {line}: {e}")
    finally:
        await conn.close()
    return {"status": "ok", "success": success, "errors": errors}

# ==========================================
# API ДЛЯ КРИПТОПРО
# ==========================================
@app.get("/cryptopro")
async def get_cryptopro():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = """
            SELECT c.id, c.license_key, c.valid_to, c.status, e.full_name
            FROM cryptopro c
            LEFT JOIN employees e ON c.employee_id = e.id
            ORDER BY c.valid_to ASC NULLS LAST
        """
        rows = await conn.fetch(query)
        result = []
        for r in rows:
            d = dict(r)
            if d['valid_to']: d['valid_to'] = d['valid_to'].strftime('%Y-%m-%d')
            result.append(d)
        return result
    finally:
        await conn.close()

@app.get("/cryptopro/free")
async def get_free_cryptopro():
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        rows = await conn.fetch("SELECT id, license_key, valid_to FROM cryptopro WHERE status = 'свободна' ORDER BY license_key")
        result = []
        for r in rows:
            d = dict(r)
            if d['valid_to']: d['valid_to'] = d['valid_to'].strftime('%Y-%m-%d')
            result.append(d)
        return result
    finally:
        await conn.close()

@app.get("/employees/{emp_id}/cryptopro")
async def get_employee_cryptopro(emp_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        query = "SELECT id, license_key, valid_to, status FROM cryptopro WHERE employee_id = $1"
        rows = await conn.fetch(query, emp_id)
        result = []
        for r in rows:
            d = dict(r)
            if d['valid_to']: d['valid_to'] = d['valid_to'].strftime('%Y-%m-%d')
            result.append(d)
        return result
    finally:
        await conn.close()

@app.post("/cryptopro")
async def create_cryptopro(request: Request):
    data = await request.json()
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        valid_to = datetime.strptime(data['valid_to'], '%Y-%m-%d').date() if data.get('valid_to') else None
        emp_id = int(data['employee_id']) if data.get('employee_id') and data['status'] == 'занята' else None
        
        await conn.execute("""
            INSERT INTO cryptopro (license_key, valid_to, status, employee_id)
            VALUES ($1, $2, $3, $4)
        """, data['license_key'].strip(), valid_to, data['status'], emp_id)
        return {"status": "ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status": "error", "message": "Лицензия с таким ключом уже существует!"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.post("/cryptopro/{crypto_id}/assign")
async def assign_cryptopro(crypto_id: int, request: Request):
    data = await request.json()
    emp_id = int(data['employee_id'])
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("UPDATE cryptopro SET status = 'занята', employee_id = $1 WHERE id = $2", emp_id, crypto_id)
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.post("/cryptopro/{crypto_id}/return")
async def return_cryptopro(crypto_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("UPDATE cryptopro SET status = 'свободна', employee_id = NULL WHERE id = $1", crypto_id)
        return {"status": "ok"}
    except Exception as e:
        return {"status": "error", "message": str(e)}
    finally:
        await conn.close()

@app.delete("/cryptopro/{crypto_id}")
async def delete_cryptopro(crypto_id: int):
    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    try:
        await conn.execute("DELETE FROM cryptopro WHERE id = $1", crypto_id)
        return {"status": "ok"}
    finally:
        await conn.close()

# ==========================================
# ИМПОРТ: КРИПТОПРО
# ==========================================
@app.post("/upload/cryptopro")
async def upload_cryptopro(file: UploadFile = File(...)):
    try:
        df = _read_excel(await file.read())
    except Exception as e:
        return {"status": "error", "message": f"Ошибка файла: {str(e)}"}
    if "Ключ лицензии" not in df.columns:
        return {"status": "error", "message": "Нет обязательной колонки 'Ключ лицензии'"}

    db_url = os.getenv("DATABASE_URL")
    conn = await asyncpg.connect(db_url)
    success, errors = 0, []
    try:
        for idx, row in df.iterrows():
            line = idx + 2
            try:
                key = _clean(row['Ключ лицензии'])
                if not key:
                    errors.append(f"Строка {line}: пустой ключ"); continue
                valid_to = _parse_date(row.get('Действует до'))
                emp_inn = _clean(row.get('ИНН сотрудника'))
                emp_id = None
                status = 'свободна'
                if emp_inn:
                    emp = await conn.fetchrow("SELECT id FROM employees WHERE inn = $1", emp_inn)
                    if not emp:
                        errors.append(f"Строка {line}: сотрудник с ИНН {emp_inn} не найден, лицензия загружена как свободная")
                    else:
                        emp_id = emp['id']
                        status = 'занята'
                await conn.execute("""
                    INSERT INTO cryptopro (license_key, valid_to, status, employee_id)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (license_key) DO UPDATE SET
                        valid_to    = EXCLUDED.valid_to,
                        status      = EXCLUDED.status,
                        employee_id = EXCLUDED.employee_id
                """, key, valid_to, status, emp_id)
                success += 1
            except Exception as e:
                errors.append(f"Строка {line}: {e}")
    finally:
        await conn.close()
    return {"status": "ok", "success": success, "errors": errors}
