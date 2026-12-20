from fastapi import FastAPI, UploadFile, File, Request
from fastapi.responses import HTMLResponse, StreamingResponse
import os, io, ssl, asyncpg, pandas as pd
from contextlib import asynccontextmanager
from datetime import datetime, date
from urllib.parse import urlparse, unquote

INIT_SQL = """
CREATE TABLE IF NOT EXISTS platforms (id BIGSERIAL PRIMARY KEY,name VARCHAR(200) NOT NULL UNIQUE,url VARCHAR(500),roles TEXT,created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS organizations (id BIGSERIAL PRIMARY KEY,name VARCHAR(500) NOT NULL,inn VARCHAR(12) NOT NULL,kpp VARCHAR(9),created_at TIMESTAMPTZ DEFAULT now(),UNIQUE (inn,kpp));
CREATE TABLE IF NOT EXISTS positions (id BIGSERIAL PRIMARY KEY,name VARCHAR(100) UNIQUE NOT NULL);
INSERT INTO positions (name) VALUES ('Менеджер'),('Директор'),('Секретарь') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS employees (id BIGSERIAL PRIMARY KEY,org_id BIGINT REFERENCES organizations(id) ON DELETE SET NULL,full_name VARCHAR(300) NOT NULL,inn VARCHAR(12) NOT NULL,position VARCHAR(300),department VARCHAR(300),email VARCHAR(200),phone VARCHAR(30),status VARCHAR(20) NOT NULL DEFAULT 'active',created_at TIMESTAMPTZ DEFAULT now(),updated_at TIMESTAMPTZ DEFAULT now(),UNIQUE (inn));
CREATE TABLE IF NOT EXISTS certificates (id BIGSERIAL PRIMARY KEY,employee_id BIGINT NOT NULL REFERENCES employees(id) ON DELETE CASCADE,thumbprint VARCHAR(100) NOT NULL,serial_number VARCHAR(100),issuer VARCHAR(500),subject VARCHAR(1000),cert_type VARCHAR(20),valid_from DATE,valid_to DATE,file_path VARCHAR(1000),status VARCHAR(20) DEFAULT 'active',created_at TIMESTAMPTZ DEFAULT now(),updated_at TIMESTAMPTZ DEFAULT now(),UNIQUE (thumbprint));
CREATE TABLE IF NOT EXISTS mchd (id BIGSERIAL PRIMARY KEY,number VARCHAR(100) NOT NULL,issue_date DATE NOT NULL,principal_inn VARCHAR(12) NOT NULL,principal_name VARCHAR(500),representative_id BIGINT REFERENCES employees(id) ON DELETE SET NULL,representative_inn VARCHAR(12) NOT NULL,representative_name VARCHAR(500),authority_codes TEXT[],authority_text TEXT,valid_from DATE,valid_to DATE,xml_file_path VARCHAR(1000),file_hash VARCHAR(128),status VARCHAR(20) DEFAULT 'active',format_version VARCHAR(10),created_at TIMESTAMPTZ DEFAULT now(),updated_at TIMESTAMPTZ DEFAULT now(),UNIQUE (number,issue_date,principal_inn));
CREATE TABLE IF NOT EXISTS employee_platforms (id BIGSERIAL PRIMARY KEY,employee_id BIGINT NOT NULL REFERENCES employees(id) ON DELETE CASCADE,platform_id BIGINT NOT NULL REFERENCES platforms(id) ON DELETE CASCADE,role VARCHAR(300),created_at TIMESTAMPTZ DEFAULT now(),UNIQUE (employee_id,platform_id));
CREATE TABLE IF NOT EXISTS tokens (id BIGSERIAL PRIMARY KEY,name VARCHAR(100) NOT NULL,number VARCHAR(100) NOT NULL UNIQUE,status VARCHAR(20) NOT NULL DEFAULT 'свободен',employee_id BIGINT REFERENCES employees(id) ON DELETE SET NULL,created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS cryptopro (id BIGSERIAL PRIMARY KEY,license_key VARCHAR(200) NOT NULL UNIQUE,valid_to DATE,status VARCHAR(20) NOT NULL DEFAULT 'свободна',employee_id BIGINT REFERENCES employees(id) ON DELETE SET NULL,created_at TIMESTAMPTZ DEFAULT now());
ALTER TABLE cryptopro ADD COLUMN IF NOT EXISTS status VARCHAR(20) NOT NULL DEFAULT 'свободна';
"""

def _parse_db() -> dict:
    raw = os.getenv("DATABASE_URL", "").strip().strip('"').strip("'").replace("\n", "").replace("\r", "")
    if not raw:
        raise RuntimeError("DATABASE_URL не задан в настройках приложения ONREZA!")
    if raw.startswith("postgres://"):
        raw = raw.replace("postgres://", "postgresql://", 1)
    p = urlparse(raw)
    return {
        "host": p.hostname,
        "port": p.port or 5432,
        "user": unquote(p.username or ""),
        "password": unquote(p.password or ""),
        "database": p.path.lstrip("/") or None,
    }

def _ssl_ctx():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx

async def _try_connect():
    p = _parse_db()
    methods = [
        ("ssl_ctx",    {"ssl": _ssl_ctx()}),
        ("ssl_true",   {"ssl": True}),
        ("direct_tls", {"ssl": _ssl_ctx(), "direct_tls": True}),
    ]
    last = None
    for name, extra in methods:
        try:
            kw = dict(host=p["host"], port=p["port"], user=p["user"],
                      password=p["password"], database=p["database"], timeout=15)
            kw.update(extra)
            conn = await asyncpg.connect(**kw)
            print(f"✅ Подключение к БД методом {name} (host={p['host']})", flush=True)
            return conn, p, name
        except Exception as e:
            last = e
            print(f"⚠️ Метод {name} не сработал: {type(e).__name__}: {e}", flush=True)
    raise last

@asynccontextmanager
async def db_conn():
    conn, _, _ = await _try_connect()
    try:
        yield conn
    finally:
        await conn.close()

@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        conn, p, method = await _try_connect()
        print(f"🔍 DB host={p['host']} port={p['port']} db={p['database']} user={p['user']} method={method}", flush=True)
        await conn.execute(INIT_SQL)
        await conn.close()
        print("✅ БД подключена и таблицы созданы!", flush=True)
    except Exception as e:
        print(f"❌ ОШИБКА БД: {type(e).__name__}: {e}", flush=True)
    yield

app = FastAPI(title="EP & MCHD Registry", lifespan=lifespan)

@app.get("/debug/db")
async def debug_db():
    try:
        p = _parse_db()
    except Exception as e:
        return {"error": str(e)}
    out = {"host": p["host"], "port": p["port"], "user": p["user"],
           "database": p["database"], "results": []}
    ctx = _ssl_ctx()
    for name, extra in [
        ("ssl_ctx",    {"ssl": ctx}),
        ("ssl_true",   {"ssl": True}),
        ("direct_tls", {"ssl": ctx, "direct_tls": True}),
        ("no_ssl",     {}),
    ]:
        try:
            kw = dict(host=p["host"], port=p["port"], user=p["user"],
                      password=p["password"], database=p["database"], timeout=10)
            kw.update(extra)
            conn = await asyncpg.connect(**kw)
            dbname = await conn.fetchval("SELECT current_database()")
            await conn.close()
            out["results"].append({"method": name, "ok": True, "db": dbname})
        except Exception as e:
            out["results"].append({"method": name, "ok": False,
                                   "error": f"{type(e).__name__}: {e}"})
    return out

def _read_excel(b: bytes) -> pd.DataFrame:
    df = pd.read_excel(io.BytesIO(b), dtype=str)
    df.columns = df.columns.astype(str).str.strip()
    return df.fillna('')

def _clean(v) -> str:
    return '' if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()

def _parse_date(v) -> date | None:
    s = _clean(v)
    if not s: return None
    for f in ('%Y-%m-%d', '%d.%m.%Y', '%d/%m/%Y', '%Y/%m/%d'):
        try: return datetime.strptime(s, f).date()
        except ValueError: pass
    try: return pd.to_datetime(s, dayfirst=True).date()
    except Exception: return None

def _excel_response(df: pd.DataFrame, fn: str) -> StreamingResponse:
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine='openpyxl') as w: df.to_excel(w, index=False)
    buf.seek(0)
    return StreamingResponse(
        buf,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename={fn}"}
    )

HTML_PAGE = r"""<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8"><title>Учет ЭП и МЧД</title><style>
body{font-family:'Segoe UI',Tahoma,sans-serif;margin:0;padding:20px;background:#f0f2f5;color:#333}.container{max-width:1200px;margin:0 auto}
.header{display:flex;justify-content:space-between;align-items:center;margin-bottom:20px}h1{margin:0;color:#1a1a1a}
.card{background:#fff;padding:20px;border-radius:10px;box-shadow:0 4px 6px rgba(0,0,0,.05);margin-bottom:20px}
.tabs{display:flex;border-bottom:2px solid #ddd;margin-bottom:20px;overflow-x:auto}.tab{padding:10px 20px;cursor:pointer;font-weight:bold;color:#666;border-bottom:3px solid transparent;white-space:nowrap}
.tab:hover,.tab.active{color:#ff6b00}.tab.active{border-bottom-color:#ff6b00}.tab-content{display:none}.tab-content.active{display:block}
button{background:#ff6b00;color:#fff;border:none;padding:10px 20px;border-radius:6px;cursor:pointer;font-size:15px;font-weight:bold}
button:hover{background:#e65c00}.btn-danger{background:#e53935;padding:6px 12px;font-size:13px}.btn-danger:hover{background:#c62828}
.btn-success{background:#4caf50}.btn-success:hover{background:#388e3c}.btn-secondary{background:#9e9e9e}.btn-secondary:hover{background:#757575}
.btn-warning{background:#ff9800;padding:6px 12px;font-size:13px;color:#fff;border-radius:4px;border:none;cursor:pointer;font-weight:bold}
table{width:100%;border-collapse:collapse;margin-top:10px}th,td{padding:12px;text-align:left;border-bottom:1px solid #eee;font-size:14px}
th{background:#f8f9fa;font-weight:600;color:#555}.employee-row{cursor:pointer}.employee-row:hover{background:#e3f2fd}
.fired-row{background:#fafafa;color:#999}.fired-row td{text-decoration:line-through}.fired-row td:last-child{text-decoration:none}
.has-token-warning{background:#fff3cd}.token-badge{background:#ff9800;color:#fff;padding:2px 6px;border-radius:4px;font-size:11px;margin-left:10px;font-weight:bold}
.badge-fired{color:#e53935;font-weight:bold;font-size:12px;border:1px solid #e53935;padding:4px 8px;border-radius:4px}
.badge-revoked{color:#e53935;font-size:12px;font-weight:bold}.badge-free{background:#e8f5e9;color:#2e7d32;padding:4px 8px;border-radius:4px;font-size:12px;font-weight:bold}
.badge-occupied{background:#ffebee;color:#c62828;padding:4px 8px;border-radius:4px;font-size:12px;font-weight:bold}.expiring{background:#ffebee;color:#c62828;font-weight:bold}
.table-header{display:flex;justify-content:space-between;align-items:center;margin-bottom:10px}
.search-box{width:100%;padding:10px;border:1px solid #ddd;border-radius:6px;box-sizing:border-box;font-size:15px;max-width:400px}
.modal{display:none;position:fixed;inset:0;background:rgba(0,0,0,.5);justify-content:center;align-items:center;z-index:1000}
.modal-content{background:#fff;padding:25px;border-radius:10px;width:600px;max-width:95%;max-height:85vh;overflow-y:auto;box-shadow:0 5px 15px rgba(0,0,0,.3)}
.form-group{margin-bottom:15px;position:relative}.form-group label{display:block;margin-bottom:5px;font-weight:500;font-size:14px}
.form-group input,.form-group select,.form-group textarea{width:100%;padding:8px;border:1px solid #ccc;border-radius:4px;box-sizing:border-box;font-family:inherit}
.fio-row{display:flex;gap:10px}.fio-row>div{flex:1}
.autocomplete-items{position:absolute;border:1px solid #d4d4d4;z-index:99;top:100%;left:0;right:0;max-height:150px;overflow-y:auto;background:#fff}
.autocomplete-items div{padding:10px;cursor:pointer;background:#fff;border-bottom:1px solid #d4d4d4}.autocomplete-items div:hover{background:#e9e9e9}
.hint{font-size:12px;margin-top:4px;display:block}.hint.error{color:#e53935;font-weight:bold}.hint.success{color:#4caf50;font-weight:bold}.hint.default{color:#888}
.modal-actions{display:flex;justify-content:flex-end;gap:10px;margin-top:20px}.checkbox-label{display:flex;align-items:center;gap:8px;font-weight:500;cursor:pointer}
.checkbox-label input{width:auto;margin:0;cursor:pointer}.import-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(320px,1fr));gap:20px}
.import-card{background:#fafafa;border:1px solid #eee;border-radius:10px;padding:20px}.import-card h3{margin:0 0 10px 0;font-size:18px}
.import-card p{color:#666;font-size:13px;margin:0 0 15px 0;line-height:1.5}.import-card .btn-row{display:flex;gap:10px;flex-wrap:wrap}
.import-card button{padding:8px 14px;font-size:14px}.import-card .result{margin-top:12px;font-size:13px;white-space:pre-wrap;background:#fff;padding:10px;border-radius:6px;border:1px solid #eee;max-height:200px;overflow-y:auto}
.result.ok{border-color:#4caf50;color:#2e7d32}.result.err{border-color:#e53935;color:#c62828}
</style></head><body><div class="container">
<div class="header"><h1>Управление ЭП и МЧД</h1><a href="/docs" target="_blank" style="color:#ff6b00;text-decoration:none;font-weight:bold">API Документация</a></div>
<div class="tabs">
<div class="tab active" id="btn-tab-employees" onclick="switchTab('tab-employees',this)">Сотрудники</div>
<div class="tab" id="btn-tab-certs" onclick="switchTab('tab-certs',this)">Сертификаты ЭП</div>
<div class="tab" id="btn-tab-mchd" onclick="switchTab('tab-mchd',this)">МЧД</div>
<div class="tab" id="btn-tab-platforms" onclick="switchTab('tab-platforms',this)">Площадки</div>
<div class="tab" id="btn-tab-tokens" onclick="switchTab('tab-tokens',this)">Токены</div>
<div class="tab" id="btn-tab-cryptopro" onclick="switchTab('tab-cryptopro',this)">КриптоПро</div>
<div class="tab" id="btn-tab-import" onclick="switchTab('tab-import',this)">Импорт из Excel</div>
</div>
<div id="tab-employees" class="tab-content active"><div class="card">
<div class="table-header"><input type="text" id="searchInput" class="search-box" placeholder="Поиск по ФИО или ИНН..." onkeyup="filterTable()"><button class="btn-success" onclick="openEmployeeModal()">+ Добавить сотрудника</button></div>
<table id="employeesTable"><thead><tr><th>ID</th><th>ФИО</th><th>ИНН</th><th>Должность</th><th>Действия</th></tr></thead><tbody id="tableBody"></tbody></table>
</div></div>
<div id="tab-certs" class="tab-content"><div class="card">
<div class="table-header"><h3 style="margin:0">Реестр всех сертификатов</h3><button class="btn-success" onclick="openCertModal(null)">+ Добавить сертификат</button></div>
<table><thead><tr><th>Сотрудник</th><th>Отпечаток</th><th>Издатель (УЦ)</th><th>Начало</th><th>Окончание</th><th>Статус</th><th>Действия</th></tr></thead><tbody id="certsTableBody"></tbody></table>
</div></div>
<div id="tab-mchd" class="tab-content"><div class="card">
<div class="table-header"><h3 style="margin:0">Реестр доверенностей (МЧД)</h3><div>
<input type="file" id="xmlFileInput" accept=".xml" style="display:none" onchange="uploadXmlFile(this)">
<button class="btn-secondary" onclick="document.getElementById('xmlFileInput').click()" style="margin-right:10px">Загрузить XML МЧД</button>
<button class="btn-success" onclick="openMchdModal()">+ Добавить вручную</button></div></div>
<table><thead><tr><th>Представитель (ФИО)</th><th>Доверитель (Компания)</th><th>Номер</th><th>Дата выдачи</th><th>Действует до</th><th>Статус</th><th>Действия</th></tr></thead><tbody id="mchdTableBody"></tbody></table>
</div></div>
<div id="tab-platforms" class="tab-content"><div class="card">
<div class="table-header"><h3 style="margin:0">Список площадок</h3><button class="btn-success" onclick="openPlatformModal()">+ Добавить площадку</button></div>
<table><thead><tr><th>ID</th><th>Название площадки</th><th>Ссылка</th><th>Действия</th></tr></thead><tbody id="platformsTableBody"></tbody></table>
</div></div>
<div id="tab-tokens" class="tab-content"><div class="card">
<div class="table-header"><h3 style="margin:0">Реестр токенов</h3><button class="btn-success" onclick="openTokenModal()">+ Добавить токен</button></div>
<table><thead><tr><th>Название</th><th>Номер</th><th>Статус</th><th>Сотрудник</th><th>Действия</th></tr></thead><tbody id="tokensTableBody"></tbody></table>
</div></div>
<div id="tab-cryptopro" class="tab-content"><div class="card">
<div class="table-header"><h3 style="margin:0">Лицензии КриптоПро</h3><button class="btn-success" onclick="openCryptoModal()">+ Добавить лицензию</button></div>
<table><thead><tr><th>Лицензия (Ключ)</th><th>Действует до</th><th>Статус</th><th>Сотрудник</th><th>Действия</th></tr></thead><tbody id="cryptoproTableBody"></tbody></table>
</div></div>
<div id="tab-import" class="tab-content"><div class="card">
<h3 style="margin-top:0">Массовая загрузка из Excel</h3>
<p style="color:#666;margin-bottom:20px">Для каждой сущности — свой шаблон. Скачайте шаблон, заполните и загрузите обратно. Строки с ошибками не прерывают процесс — они попадут в отчёт. Существующие записи обновляются по ключу.</p>
<div class="import-grid">
<div class="import-card"><h3>Сотрудники</h3><p><b>Колонки:</b> ИНН*, ФИО*, Должность, Email.<br><b>Ключ:</b> ИНН (обновляется).</p>
<div class="btn-row"><button class="btn-secondary" onclick="downloadTemplate('employees')">Скачать шаблон</button><button class="btn-success" onclick="document.getElementById('file_employees').click()">Загрузить</button></div>
<input type="file" id="file_employees" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this,'employees')"><div class="result" id="res_employees" style="display:none"></div></div>
<div class="import-card"><h3>Сертификаты ЭП</h3><p><b>Колонки:</b> ИНН сотрудника*, Отпечаток*, Серийный номер, Издатель, Действует с*, Действует до*.<br><b>Ключ:</b> Отпечаток (обновляется).</p>
<div class="btn-row"><button class="btn-secondary" onclick="downloadTemplate('certificates')">Скачать шаблон</button><button class="btn-success" onclick="document.getElementById('file_certificates').click()">Загрузить</button></div>
<input type="file" id="file_certificates" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this,'certificates')"><div class="result" id="res_certificates" style="display:none"></div></div>
<div class="import-card"><h3>МЧД</h3><p><b>Колонки:</b> Номер*, Дата выдачи*, ИНН доверителя*, Доверитель, ИНН представителя*, Действует с*, Действует до*, Полномочия.<br><b>Ключ:</b> (Номер + Дата выдачи + ИНН доверителя).</p>
<div class="btn-row"><button class="btn-secondary" onclick="downloadTemplate('mchd')">Скачать шаблон</button><button class="btn-success" onclick="document.getElementById('file_mchd').click()">Загрузить</button></div>
<input type="file" id="file_mchd" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this,'mchd')"><div class="result" id="res_mchd" style="display:none"></div></div>
<div class="import-card"><h3>Площадки</h3><p><b>Колонки:</b> Название*, Ссылка, Роли (через запятую).<br><b>Ключ:</b> Название (обновляется).</p>
<div class="btn-row"><button class="btn-secondary" onclick="downloadTemplate('platforms')">Скачать шаблон</button><button class="btn-success" onclick="document.getElementById('file_platforms').click()">Загрузить</button></div>
<input type="file" id="file_platforms" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this,'platforms')"><div class="result" id="res_platforms" style="display:none"></div></div>
<div class="import-card"><h3>Токены</h3><p><b>Колонки:</b> Название*, Номер*, ИНН сотрудника (если занят).<br><b>Ключ:</b> Номер (обновляется).</p>
<div class="btn-row"><button class="btn-secondary" onclick="downloadTemplate('tokens')">Скачать шаблон</button><button class="btn-success" onclick="document.getElementById('file_tokens').click()">Загрузить</button></div>
<input type="file" id="file_tokens" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this,'tokens')"><div class="result" id="res_tokens" style="display:none"></div></div>
<div class="import-card"><h3>КриптоПро (лицензии)</h3><p><b>Колонки:</b> Ключ лицензии*, Действует до (пусто = бессрочно), ИНН сотрудника (если занята).<br><b>Ключ:</b> Ключ лицензии (обновляется).</p>
<div class="btn-row"><button class="btn-secondary" onclick="downloadTemplate('cryptopro')">Скачать шаблон</button><button class="btn-success" onclick="document.getElementById('file_cryptopro').click()">Загрузить</button></div>
<input type="file" id="file_cryptopro" accept=".xlsx,.xls" style="display:none" onchange="uploadFile(this,'cryptopro')"><div class="result" id="res_cryptopro" style="display:none"></div></div>
</div></div></div></div>

<div id="employeeModal" class="modal"><div class="modal-content" style="width:600px"><h2 style="margin-top:0;font-size:20px">Новый сотрудник</h2><form id="addEmployeeForm">
<div class="fio-row">
<div class="form-group" style="margin-bottom:0"><label>Фамилия *</label><input type="text" id="empLastName" required placeholder="Иванов"></div>
<div class="form-group" style="margin-bottom:0"><label>Имя *</label><input type="text" id="empFirstName" required placeholder="Иван"></div>
<div class="form-group" style="margin-bottom:0"><label>Отчество</label><input type="text" id="empMiddleName" placeholder="Иванович"></div>
</div><div style="height:15px"></div>
<div class="form-group"><label>ИНН *</label><input type="text" id="innInput" name="inn" required maxlength="12" pattern="[0-9]{12}" title="Введите ровно 12 цифр" oninput="validateInn(this)" style="max-width:260px;font-family:'Courier New',monospace;letter-spacing:1px;font-size:16px" placeholder="12 цифр"><span id="innHint" class="hint default">Введите ровно 12 цифр</span></div>
<div class="form-group"><label>Должность</label><select name="position" id="positionSelect" onchange="toggleNewPosition(this)"><option value="">Выберите должность...</option><option value="NEW">+ Добавить новую...</option></select><input type="text" name="new_position" id="newPositionInput" placeholder="Введите новую должность" style="display:none;margin-top:5px"></div>
<div class="form-group"><label>Email</label><input type="email" name="email" placeholder="example@company.ru"></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('employeeModal')">Отмена</button><button type="submit" class="btn-success">Сохранить</button></div>
</form></div></div>

<div id="viewEmployeeModal" class="modal"><div class="modal-content">
<h2 id="viewEmployeeTitle" style="margin-top:0;margin-bottom:20px;font-size:20px">Карточка сотрудника</h2>
<div class="table-header" style="margin-bottom:10px"><h3 style="font-size:18px;margin:0">Сертификаты</h3><button id="btn-add-cert-from-card" class="btn-success" onclick="openCertModalFromCard()" style="padding:6px 12px;font-size:13px">+ Добавить</button></div>
<table style="margin-top:0;margin-bottom:20px"><thead><tr><th>Отпечаток</th><th>Издатель</th><th>Статус</th><th>Действия</th></tr></thead><tbody id="employeeCertsBody"></tbody></table>
<div class="table-header" style="margin-bottom:10px"><h3 style="font-size:18px;margin:0">Доверенности (МЧД)</h3><button id="btn-add-mchd-from-card" class="btn-success" onclick="openMchdFromCard()" style="padding:6px 12px;font-size:13px">+ Добавить</button></div>
<table style="margin-top:0;margin-bottom:20px"><thead><tr><th>Номер</th><th>Доверитель</th><th>Статус</th><th>Действия</th></tr></thead><tbody id="employeeMchdBody"></tbody></table>
<div class="table-header" style="margin-bottom:10px"><h3 style="font-size:18px;margin:0">Доступ к площадкам</h3><button id="btn-add-platform-from-card" class="btn-success" onclick="openAddEmpPlatformModal()" style="padding:6px 12px;font-size:13px">+ Добавить</button></div>
<table style="margin-top:0;margin-bottom:20px"><thead><tr><th>Площадка</th><th>Полномочия (Роль)</th><th>Действия</th></tr></thead><tbody id="employeePlatformsBody"></tbody></table>
<div class="table-header" style="margin-bottom:10px"><h3 style="font-size:18px;margin:0">Токены</h3><button class="btn-success" onclick="openAssignTokenModal()" style="padding:6px 12px;font-size:13px">+ Закрепить</button></div>
<table style="margin-top:0;margin-bottom:20px"><thead><tr><th>Название</th><th>Номер</th><th>Статус</th><th>Действия</th></tr></thead><tbody id="employeeTokensBody"></tbody></table>
<div class="table-header" style="margin-bottom:10px"><h3 style="font-size:18px;margin:0">Лицензии КриптоПро</h3><button class="btn-success" onclick="openAssignCryptoModal()" style="padding:6px 12px;font-size:13px">+ Закрепить</button></div>
<table style="margin-top:0;margin-bottom:20px"><thead><tr><th>Лицензия (Ключ)</th><th>Действует до</th><th>Статус</th><th>Действия</th></tr></thead><tbody id="employeeCryptoBody"></tbody></table>
<div class="modal-actions"><button id="btn-dismiss-from-card" class="btn-danger" onclick="dismissEmployee(currentEmployeeId)">Уволить сотрудника</button><button type="button" class="btn-secondary" onclick="closeModal('viewEmployeeModal')">Закрыть</button></div>
</div></div>

<div id="assignTokenModal" class="modal"><div class="modal-content" style="width:500px"><h2 style="margin-top:0;font-size:20px">Закрепить токен</h2><form id="assignTokenForm">
<input type="hidden" id="assignTokenEmpId" name="employee_id">
<div class="form-group"><label>Поиск токена по номеру *</label><input type="text" id="tokenSearch" class="search-autocomplete" required placeholder="Выберите из списка или начните вводить" onfocus="autocompleteToken(this)" onkeyup="autocompleteToken(this)" autocomplete="off"><input type="hidden" id="assignTokenId" name="token_id"><div id="autocomplete-list-token-search" class="autocomplete-items" style="display:none"></div></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('assignTokenModal')">Отмена</button><button type="submit" class="btn-success">Закрепить</button></div>
</form></div></div>

<div id="assignCryptoModal" class="modal"><div class="modal-content" style="width:500px"><h2 style="margin-top:0;font-size:20px">Закрепить лицензию КриптоПро</h2><form id="assignCryptoForm">
<input type="hidden" id="assignCryptoEmpId" name="employee_id">
<div class="form-group"><label>Поиск лицензии по ключу *</label><input type="text" id="cryptoSearch" class="search-autocomplete" required placeholder="Выберите из списка или начните вводить" onfocus="autocompleteCrypto(this)" onkeyup="autocompleteCrypto(this)" autocomplete="off"><input type="hidden" id="assignCryptoId" name="crypto_id"><div id="autocomplete-list-crypto-search" class="autocomplete-items" style="display:none"></div></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('assignCryptoModal')">Отмена</button><button type="submit" class="btn-success">Закрепить</button></div>
</form></div></div>

<div id="viewPlatformModal" class="modal"><div class="modal-content"><div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:20px"><h2 id="viewPlatformTitle" style="margin:0;font-size:20px">Сотрудники с доступом</h2></div>
<table style="margin-top:0"><thead><tr><th>Сотрудник</th><th>Полномочия (Роль)</th><th>Действия</th></tr></thead><tbody id="platformEmployeesBody"></tbody></table>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('viewPlatformModal')">Закрыть</button></div></div></div>

<div id="certModal" class="modal"><div class="modal-content" style="width:500px"><h2 style="margin-top:0;font-size:20px">Новый сертификат</h2><form id="addCertForm">
<div class="form-group"><label>Поиск сотрудника *</label><input type="text" id="certEmployeeSearch" class="search-autocomplete" required placeholder="Начните вводить ФИО или ИНН" onkeyup="autocompleteEmployee(this,'certEmployeeId')" autocomplete="off"><input type="hidden" id="certEmployeeId" name="employee_id"><div id="autocomplete-list-cert" class="autocomplete-items" style="display:none"></div></div>
<div class="form-group"><label>Отпечаток (Thumbprint) *</label><input type="text" name="thumbprint" required placeholder="Хэш сертификата"></div>
<div class="form-group"><label>Серийный номер</label><input type="text" name="serial_number" placeholder="123456789"></div>
<div class="form-group"><label>Издатель (УЦ)</label><input type="text" name="issuer" placeholder="Название УЦ"></div>
<div style="display:flex;gap:10px"><div class="form-group" style="flex:1"><label>Действует с *</label><input type="date" name="valid_from" required></div><div class="form-group" style="flex:1"><label>Действует до *</label><input type="date" name="valid_to" required></div></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('certModal')">Отмена</button><button type="submit" class="btn-success">Сохранить</button></div>
</form></div></div>

<div id="mchdModal" class="modal"><div class="modal-content"><h2 style="margin-top:0;font-size:20px">Новая МЧД</h2><form id="addMchdForm">
<div style="display:flex;gap:10px"><div class="form-group" style="flex:2"><label>Номер МЧД *</label><input type="text" name="number" required placeholder="UUID или номер"></div><div class="form-group" style="flex:1"><label>Дата выдачи *</label><input type="date" name="issue_date" required></div></div>
<h4 style="margin:15px 0 5px 0;color:#555">Доверитель (Кто выдал)</h4>
<div style="display:flex;gap:10px"><div class="form-group" style="flex:2"><label>Наименование / ФИО *</label><select id="mchdPrincipalName" name="principal_name" required onchange="updatePrincipalInn(this)"><option value="">Выберите организацию...</option><option value="ООО &quot;ПК Инвест-Ба&quot;" data-inn="5027287864">ООО "ПК Инвест-Ба"</option><option value="ООО &quot;Лаборатория Гемотест&quot;" data-inn="7709383571">ООО "Лаборатория Гемотест"</option></select></div><div class="form-group" style="flex:1"><label>ИНН *</label><input type="text" id="mchdPrincipalInn" name="principal_inn" required maxlength="12" placeholder="ИНН" readonly style="background:#f9f9f9"></div></div>
<h4 style="margin:15px 0 5px 0;color:#555">Представитель (Кому выдали)</h4>
<div class="form-group"><label>Поиск сотрудника *</label><input type="text" id="mchdRepSearch" class="search-autocomplete" required placeholder="Начните вводить ФИО или ИНН" onkeyup="autocompleteEmployee(this,'mchdRepId')" autocomplete="off"><input type="hidden" id="mchdRepId" name="representative_id"><input type="hidden" id="mchdRepInn" name="representative_inn"><div id="autocomplete-list-mchd" class="autocomplete-items" style="display:none"></div></div>
<h4 style="margin:15px 0 5px 0;color:#555">Срок действия и Полномочия</h4>
<div style="display:flex;gap:10px"><div class="form-group" style="flex:1"><label>Действует с *</label><input type="date" name="valid_from" required></div><div class="form-group" style="flex:1"><label>Действует до *</label><input type="date" name="valid_to" required></div></div>
<div class="form-group"><label>Текст полномочий</label><textarea name="authority_text" rows="2" placeholder="Подписание договоров..."></textarea></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('mchdModal')">Отмена</button><button type="submit" class="btn-success">Сохранить</button></div>
</form></div></div>

<div id="empPlatformModal" class="modal"><div class="modal-content" style="width:500px"><h2 style="margin-top:0;font-size:20px">Добавить доступ к площадке</h2><form id="addEmpPlatformForm">
<input type="hidden" id="empPlatformEmpId" name="employee_id">
<div class="form-group"><label>Площадка *</label><select name="platform_id" id="platformSelect" required onchange="updateRoles()"><option value="">Выберите площадку...</option></select></div>
<div class="form-group"><label>Полномочия / Роль</label><select name="role" id="roleSelect" required><option value="">Сначала выберите площадку...</option></select></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('empPlatformModal')">Отмена</button><button type="submit" class="btn-success">Сохранить</button></div>
</form></div></div>

<div id="platformModal" class="modal"><div class="modal-content" style="width:500px"><h2 style="margin-top:0;font-size:20px">Новая площадка</h2><form id="addPlatformForm">
<div class="form-group"><label>Название *</label><input type="text" name="name" required placeholder="Сбербанк-АСТ"></div>
<div class="form-group"><label>Ссылка (URL)</label><input type="text" name="url" placeholder="https://..."></div>
<div class="form-group"><label>Доступные роли (через запятую)</label><input type="text" name="roles" placeholder="Например: Администратор, Подача заявок, Подписание"></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('platformModal')">Отмена</button><button type="submit" class="btn-success">Сохранить</button></div>
</form></div></div>

<div id="tokenModal" class="modal"><div class="modal-content" style="width:500px"><h2 style="margin-top:0;font-size:20px">Новый токен</h2><form id="addTokenForm">
<div class="form-group"><label>Название (например, Рутокен) *</label><input type="text" name="name" required placeholder="Рутокен ЭЦП 2.0"></div>
<div class="form-group"><label>Номер токена *</label><input type="text" name="number" required placeholder="123456789"></div>
<div class="form-group"><label>Статус</label><select name="status" id="tokenStatus" onchange="toggleTokenEmployee()"><option value="свободен">Свободен</option><option value="занят">Занят</option></select></div>
<div class="form-group" id="tokenEmployeeGroup" style="display:none"><label>Сотрудник</label><input type="text" id="tokenEmployeeSearch" class="search-autocomplete" placeholder="Начните вводить ФИО" onkeyup="autocompleteEmployee(this,'tokenEmployeeId')" autocomplete="off"><input type="hidden" id="tokenEmployeeId" name="employee_id"><div id="autocomplete-list-token" class="autocomplete-items" style="display:none"></div></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('tokenModal')">Отмена</button><button type="submit" class="btn-success">Сохранить</button></div>
</form></div></div>

<div id="cryptoModal" class="modal"><div class="modal-content" style="width:500px"><h2 style="margin-top:0;font-size:20px">Новая лицензия КриптоПро</h2><form id="addCryptoForm">
<div class="form-group"><label>Серийный номер лицензии *</label><input type="text" name="license_key" required placeholder="XXXXX-XXXXX-XXXXX-XXXXX"></div>
<div class="form-group"><label class="checkbox-label"><input type="checkbox" id="cryptoIsPerpetual" name="is_perpetual" onchange="toggleCryptoDate()">Бессрочная лицензия</label></div>
<div class="form-group" id="cryptoDateGroup"><label>Действует до</label><input type="date" name="valid_to" id="cryptoValidTo"></div>
<div class="form-group"><label>Статус</label><select name="status" id="cryptoStatus" onchange="toggleCryptoEmployee()"><option value="свободна">Свободна</option><option value="занята">Занята</option></select></div>
<div class="form-group" id="cryptoEmployeeGroup" style="display:none"><label>Закреплена за сотрудником</label><input type="text" id="cryptoEmployeeSearch" class="search-autocomplete" placeholder="Начните вводить ФИО" onkeyup="autocompleteEmployee(this,'cryptoEmployeeId')" autocomplete="off"><input type="hidden" id="cryptoEmployeeId" name="employee_id"><div id="autocomplete-list-crypto" class="autocomplete-items" style="display:none"></div></div>
<div class="modal-actions"><button type="button" class="btn-secondary" onclick="closeModal('cryptoModal')">Отмена</button><button type="submit" class="btn-success">Сохранить</button></div>
</form></div></div>

<script>
let allEmployees=[],allCerts=[],allPlatforms=[],allMchd=[],allTokens=[],allCrypto=[],freeTokens=[],freeCrypto=[],currentEmployeeId=null;
function switchTab(id,el){document.querySelectorAll('.tab-content').forEach(c=>c.classList.remove('active'));document.querySelectorAll('.tab').forEach(t=>t.classList.remove('active'));document.getElementById(id).classList.add('active');if(el)el.classList.add('active');localStorage.setItem('activeTab',id);if(id==='tab-employees')loadEmployees();if(id==='tab-certs')loadCertificates();if(id==='tab-mchd')loadMchd();if(id==='tab-platforms')loadPlatforms();if(id==='tab-tokens')loadTokens();if(id==='tab-cryptopro')loadCryptoPro();}
async function openEmployeeModal(){document.getElementById('addEmployeeForm').reset();document.getElementById('newPositionInput').style.display='none';document.getElementById('innHint').className='hint default';document.getElementById('innHint').innerText='Введите ровно 12 цифр';document.getElementById('employeeModal').style.display='flex';try{await loadPositions();}catch(e){const s=document.getElementById('positionSelect');s.innerHTML='<option value="">Выберите должность...</option><option value="Менеджер">Менеджер</option><option value="Директор">Директор</option><option value="NEW">+ Добавить новую...</option>';}}
function openMchdModal(){document.getElementById('mchdModal').style.display='flex';document.getElementById('addMchdForm').reset();document.getElementById('mchdPrincipalInn').value='';}
function openMchdFromCard(){openMchdModal();const e=allEmployees.find(x=>x.id===currentEmployeeId);if(e){document.getElementById('mchdRepSearch').value=e.full_name;document.getElementById('mchdRepId').value=e.id;document.getElementById('mchdRepInn').value=e.inn;}}
function openCertModal(empId){document.getElementById('certModal').style.display='flex';document.getElementById('addCertForm').reset();document.getElementById('certEmployeeId').value='';document.getElementById('certEmployeeSearch').value='';if(empId){const e=allEmployees.find(x=>x.id===empId);if(e){document.getElementById('certEmployeeId').value=e.id;document.getElementById('certEmployeeSearch').value=e.full_name;}}}
function openCertModalFromCard(){closeModal('viewEmployeeModal');openCertModal(currentEmployeeId);}
function closeModal(id){document.getElementById(id).style.display='none';}
function validateInn(inp){inp.value=inp.value.replace(/[^0-9]/g,'').slice(0,12);const h=document.getElementById('innHint'),l=inp.value.length;if(l===0){h.className='hint default';h.innerText='Введите ровно 12 цифр';}else if(l===12){h.className='hint success';h.innerText='Корректно (12 цифр)';}else{h.className='hint error';h.innerText='Ошибка: введено '+l+' из 12 цифр';}}
function toggleNewPosition(s){const i=document.getElementById('newPositionInput');if(s.value==='NEW'){i.style.display='block';i.focus();}else{i.style.display='none';i.value='';}}
async function loadPositions(){const r=await fetch('/positions');if(!r.ok)throw new Error('err');const ps=await r.json();const s=document.getElementById('positionSelect');s.innerHTML='<option value="">Выберите должность...</option>';ps.forEach(p=>s.innerHTML+=`<option value="${p.name}">${p.name}</option>`);s.innerHTML+='<option value="NEW">+ Добавить новую...</option>';}
function autocompleteEmployee(inp,hid){let lid='autocomplete-list-cert';if(inp.id==='mchdRepSearch')lid='autocomplete-list-mchd';if(inp.id==='tokenEmployeeSearch')lid='autocomplete-list-token';if(inp.id==='cryptoEmployeeSearch')lid='autocomplete-list-crypto';const list=document.getElementById(lid);list.innerHTML='';const v=inp.value.toLowerCase();if(!v){list.style.display='none';return;}const ms=allEmployees.filter(e=>e.status==='active'&&(e.full_name.toLowerCase().includes(v)||e.inn.includes(v)));if(!ms.length){list.style.display='none';return;}list.style.display='block';ms.forEach(e=>{const d=document.createElement('div');d.innerHTML=`<strong>${e.full_name}</strong> (ИНН: ${e.inn})`;d.onclick=()=>{inp.value=e.full_name;document.getElementById(hid).value=e.id;if(hid==='mchdRepId')document.getElementById('mchdRepInn').value=e.inn;list.style.display='none';};list.appendChild(d);});}
function updatePrincipalInn(sel){document.getElementById('mchdPrincipalInn').value=sel.options[sel.selectedIndex].getAttribute('data-inn')||'';}
document.addEventListener('click',e=>{if(!e.target.classList.contains('search-autocomplete'))document.querySelectorAll('.autocomplete-items').forEach(el=>el.style.display='none');});
async function loadEmployees(){allEmployees=await(await fetch('/employees')).json();const tb=document.getElementById('tableBody');tb.innerHTML=allEmployees.length?'':'<tr><td colspan="5" style="text-align:center;color:#888">Нет данных</td></tr>';allEmployees.forEach(e=>{const f=e.status==='fired';let rc='employee-row';if(f)rc+=' fired-row';else if(e.has_tokens)rc+=' has-token-warning';const nd=e.has_tokens?`${e.full_name} <span class="token-badge" title="У сотрудника на руках токен! Увольнение заблокировано.">Токен</span>`:e.full_name;const ab=f?'<span class="badge-fired">УВОЛЕН</span>':`<button class="btn-danger" onclick="event.stopPropagation();dismissEmployee(${e.id})">Уволить</button>`;tb.innerHTML+=`<tr class="${rc}" onclick="viewEmployeeCard(${e.id})"><td>${e.id}</td><td>${nd}</td><td>${e.inn}</td><td>${e.position||'-'}</td><td>${ab}</td></tr>`;});}
async function loadCertificates(){allCerts=await(await fetch('/certificates')).json();const tb=document.getElementById('certsTableBody');tb.innerHTML=allCerts.length?'':'<tr><td colspan="7" style="text-align:center;color:#888">Нет сертификатов</td></tr>';const today=new Date();allCerts.forEach(c=>{const rv=c.status==='revoked';let rc='',st='Активен',ab='';if(rv){rc='fired-row';st='<span class="badge-revoked">ОТОЗВАН</span>';}else{const d=Math.ceil((new Date(c.valid_to)-today)/864e5);if(d<30){rc='expiring';st='Истекает!';}ab=`<button class="btn-warning" onclick="revokeCertFromTable(${c.id})">Отозвать</button>`;}tb.innerHTML+=`<tr class="${rc}"><td>${c.full_name}</td><td>${c.thumbprint}</td><td>${c.issuer||'-'}</td><td>${c.valid_from||'-'}</td><td>${c.valid_to}</td><td>${st}</td><td>${ab}</td></tr>`;});}
async function loadMchd(){allMchd=await(await fetch('/mchd')).json();const tb=document.getElementById('mchdTableBody');tb.innerHTML=allMchd.length?'':'<tr><td colspan="7" style="text-align:center;color:#888">Нет доверенностей</td></tr>';const today=new Date();allMchd.forEach(m=>{const rv=m.status==='revoked';let rc='',st='Активна',ab='';if(rv){rc='fired-row';st='<span class="badge-revoked">ОТОЗВАНА</span>';}else{const d=Math.ceil((new Date(m.valid_to)-today)/864e5);if(d<30){rc='expiring';st='Истекает!';}ab=`<button class="btn-warning" onclick="revokeMchdFromTable(${m.id})">Отозвать</button>`;}tb.innerHTML+=`<tr class="${rc}"><td>${m.representative_full_name||m.representative_inn}</td><td>${m.principal_name||m.principal_inn}</td><td>${m.number}</td><td>${m.issue_date}</td><td>${m.valid_to}</td><td>${st}</td><td>${ab}</td></tr>`;});}
async function loadPlatforms(){allPlatforms=await(await fetch('/platforms')).json();const tb=document.getElementById('platformsTableBody');tb.innerHTML=allPlatforms.length?'':'<tr><td colspan="4" style="text-align:center;color:#888">Нет площадок</td></tr>';allPlatforms.forEach(p=>{const uc=p.url?`<a href="${p.url.startsWith('http')?p.url:'http://'+p.url}" target="_blank" onclick="event.stopPropagation()" style="color:#1976d2;text-decoration:underline">${p.url}</a>`:'-';tb.innerHTML+=`<tr class="employee-row" onclick="viewPlatformCard(${p.id},'${p.name}')"><td>${p.id}</td><td>${p.name}</td><td>${uc}</td><td><button class="btn-danger" onclick="event.stopPropagation();deletePlatform(${p.id})">Удалить</button></td></tr>`;});}
async function loadTokens(){allTokens=await(await fetch('/tokens')).json();const tb=document.getElementById('tokensTableBody');tb.innerHTML=allTokens.length?'':'<tr><td colspan="5" style="text-align:center;color:#888">Нет токенов</td></tr>';allTokens.forEach(t=>{const sb=t.status==='свободен'?'<span class="badge-free">Свободен</span>':'<span class="badge-occupied">Занят</span>';tb.innerHTML+=`<tr><td>${t.name}</td><td>${t.number}</td><td>${sb}</td><td>${t.full_name||'-'}</td><td><button class="btn-danger" onclick="deleteToken(${t.id})">Удалить</button></td></tr>`;});}
async function loadCryptoPro(){allCrypto=await(await fetch('/cryptopro')).json();const tb=document.getElementById('cryptoproTableBody');tb.innerHTML=allCrypto.length?'':'<tr><td colspan="5" style="text-align:center;color:#888">Нет лицензий</td></tr>';allCrypto.forEach(c=>{const sb=c.status==='свободна'?'<span class="badge-free">Свободна</span>':'<span class="badge-occupied">Занята</span>';tb.innerHTML+=`<tr><td>${c.license_key}</td><td>${c.valid_to||'Бессрочно'}</td><td>${sb}</td><td>${c.full_name||'-'}</td><td><button class="btn-danger" onclick="deleteCrypto(${c.id})">Удалить</button></td></tr>`;});}
function openTokenModal(){document.getElementById('addTokenForm').reset();document.getElementById('tokenStatus').value='свободен';toggleTokenEmployee();document.getElementById('tokenModal').style.display='flex';}
function toggleTokenEmployee(){document.getElementById('tokenEmployeeGroup').style.display=document.getElementById('tokenStatus').value==='занят'?'block':'none';}
function openCryptoModal(){document.getElementById('addCryptoForm').reset();document.getElementById('cryptoEmployeeId').value='';document.getElementById('cryptoIsPerpetual').checked=false;document.getElementById('cryptoDateGroup').style.display='block';document.getElementById('cryptoStatus').value='свободна';toggleCryptoEmployee();document.getElementById('cryptoModal').style.display='flex';}
function toggleCryptoDate(){const p=document.getElementById('cryptoIsPerpetual').checked;document.getElementById('cryptoDateGroup').style.display=p?'none':'block';if(p)document.getElementById('cryptoValidTo').value='';}
function toggleCryptoEmployee(){document.getElementById('cryptoEmployeeGroup').style.display=document.getElementById('cryptoStatus').value==='занята'?'block':'none';}
async function openAssignTokenModal(){try{const r=await fetch('/employees');if(r.ok)allEmployees=await r.json();}catch(e){}freeTokens=await(await fetch('/tokens/free')).json();document.getElementById('assignTokenForm').reset();document.getElementById('assignTokenEmpId').value=parseInt(currentEmployeeId);document.getElementById('assignTokenId').value='';document.getElementById('assignTokenModal').style.display='flex';autocompleteToken(document.getElementById('tokenSearch'));}
function autocompleteToken(inp){const list=document.getElementById('autocomplete-list-token-search');list.innerHTML='';const v=inp.value.toLowerCase();const ms=freeTokens.filter(t=>t.number.toLowerCase().includes(v)||t.name.toLowerCase().includes(v));if(!ms.length){list.innerHTML='<div style="padding:10px;color:#888">Нет доступных токенов</div>';list.style.display='block';return;}list.style.display='block';ms.forEach(t=>{const d=document.createElement('div');d.innerHTML=`<strong>${t.number}</strong> (${t.name})`;d.onclick=()=>{inp.value=t.number;document.getElementById('assignTokenId').value=t.id;list.style.display='none';};list.appendChild(d);});}
async function openAssignCryptoModal(){try{const r=await fetch('/employees');if(r.ok)allEmployees=await r.json();}catch(e){}freeCrypto=await(await fetch('/cryptopro/free')).json();document.getElementById('assignCryptoForm').reset();document.getElementById('assignCryptoEmpId').value=parseInt(currentEmployeeId);document.getElementById('assignCryptoId').value='';document.getElementById('assignCryptoModal').style.display='flex';autocompleteCrypto(document.getElementById('cryptoSearch'));}
function autocompleteCrypto(inp){const list=document.getElementById('autocomplete-list-crypto-search');list.innerHTML='';const v=inp.value.toLowerCase();const ms=freeCrypto.filter(c=>c.license_key.toLowerCase().includes(v));if(!ms.length){list.innerHTML='<div style="padding:10px;color:#888">Нет доступных лицензий</div>';list.style.display='block';return;}list.style.display='block';ms.forEach(c=>{const d=document.createElement('div');d.innerHTML=`<strong>${c.license_key}</strong>`;d.onclick=()=>{inp.value=c.license_key;document.getElementById('assignCryptoId').value=c.id;list.style.display='none';};list.appendChild(d);});}
async function viewEmployeeCard(empId){empId=parseInt(empId);currentEmployeeId=empId;let emp=allEmployees.find(e=>e.id===empId);if(!emp){try{const r=await fetch('/employees');if(r.ok){allEmployees=await r.json();emp=allEmployees.find(e=>e.id===empId);}}catch(e){}}if(!emp){alert('Ошибка: сотрудник не найден');return;}document.getElementById('viewEmployeeTitle').innerText=`Карточка: ${emp.full_name}`;const f=emp.status==='fired';['btn-add-cert-from-card','btn-add-mchd-from-card','btn-add-platform-from-card','btn-dismiss-from-card'].forEach(id=>document.getElementById(id).style.display=f?'none':'inline-block');
const ec=await(await fetch(`/employees/${empId}/certificates`)).json();const tbc=document.getElementById('employeeCertsBody');tbc.innerHTML=ec.length?'':'<tr><td colspan="4" style="text-align:center;color:#888">Нет сертификатов</td></tr>';ec.forEach(c=>{const rv=c.status==='revoked';tbc.innerHTML+=`<tr><td>${c.thumbprint}</td><td>${c.issuer||'-'}</td><td>${rv?'<span class="badge-revoked">ОТОЗВАН</span>':'Активен'}</td><td>${rv?'':`<button class="btn-warning" onclick="revokeCert(${c.id})">Отозвать</button>`}</td></tr>`;});
const em=await(await fetch(`/employees/${empId}/mchd`)).json();const tbm=document.getElementById('employeeMchdBody');tbm.innerHTML=em.length?'':'<tr><td colspan="4" style="text-align:center;color:#888">Нет доверенностей</td></tr>';em.forEach(m=>{const rv=m.status==='revoked';tbm.innerHTML+=`<tr><td>${m.number}</td><td>${m.principal_name||m.principal_inn}</td><td>${rv?'<span class="badge-revoked">ОТОЗВАНА</span>':'Активна'}</td><td>${rv?'':`<button class="btn-warning" onclick="revokeMchd(${m.id})">Отозвать</button>`}</td></tr>`;});
const ep=await(await fetch(`/employees/${empId}/platforms`)).json();const tbp=document.getElementById('employeePlatformsBody');tbp.innerHTML=ep.length?'':'<tr><td colspan="3" style="text-align:center;color:#888">Нет доступов к площадкам</td></tr>';ep.forEach(x=>tbp.innerHTML+=`<tr><td>${x.platform_name}</td><td>${x.role||'-'}</td><td><button class="btn-danger" onclick="deleteEmpPlatform(${x.id},${empId})">Исключить</button></td></tr>`);
const et=await(await fetch(`/employees/${empId}/tokens`)).json();const tbt=document.getElementById('employeeTokensBody');tbt.innerHTML=et.length?'':'<tr><td colspan="4" style="text-align:center;color:#888">Нет закрепленных токенов</td></tr>';et.forEach(t=>tbt.innerHTML+=`<tr><td>${t.name}</td><td>${t.number}</td><td>${t.status}</td><td><button class="btn-warning" onclick="returnToken(${t.id},${empId})">Вернуть</button></td></tr>`);
const ecr=await(await fetch(`/employees/${empId}/cryptopro`)).json();const tbc2=document.getElementById('employeeCryptoBody');tbc2.innerHTML=ecr.length?'':'<tr><td colspan="4" style="text-align:center;color:#888">Нет закрепленных лицензий</td></tr>';ecr.forEach(c=>tbc2.innerHTML+=`<tr><td>${c.license_key}</td><td>${c.valid_to||'Бессрочно'}</td><td>${c.status}</td><td><button class="btn-warning" onclick="returnCrypto(${c.id},${empId})">Вернуть</button></td></tr>`);
document.getElementById('viewEmployeeModal').style.display='flex';}
async function returnToken(id,eid){if(!confirm('Вернуть токен на склад?'))return;await fetch(`/tokens/${id}/return`,{method:'POST'});await viewEmployeeCard(eid);loadTokens();loadEmployees();}
async function returnCrypto(id,eid){if(!confirm('Вернуть лицензию?'))return;await fetch(`/cryptopro/${id}/return`,{method:'POST'});await viewEmployeeCard(eid);loadCryptoPro();}
async function viewPlatformCard(pid,pname){document.getElementById('viewPlatformTitle').innerText=`Доступы к площадке: ${pname}`;const tb=document.getElementById('platformEmployeesBody');tb.innerHTML='<tr><td colspan="3" style="text-align:center;color:#888">Загрузка...</td></tr>';document.getElementById('viewPlatformModal').style.display='flex';try{const d=await(await fetch(`/platforms/${pid}/employees`)).json();if(!d.length){tb.innerHTML='<tr><td colspan="3" style="text-align:center;color:#888">Нет сотрудников с доступом</td></tr>';}else{tb.innerHTML='';d.forEach(e=>tb.innerHTML+=`<tr><td><a href="javascript:void(0)" onclick="closeModal('viewPlatformModal');viewEmployeeCard(${e.employee_id})" style="color:#1976d2;font-weight:bold">${e.full_name}</a></td><td>${e.role||'-'}</td><td><button class="btn-danger" onclick="deleteEmpPlatform(${e.id},null,true)">Исключить</button></td></tr>`);}}catch(e){tb.innerHTML='<tr><td colspan="3" style="color:red;text-align:center">Ошибка</td></tr>';}}
async function dismissEmployee(id){if(!confirm('Уволить сотрудника?'))return;const r=await(await fetch(`/employees/${id}/dismiss`,{method:'POST'})).json();if(r.status==='error'){alert(r.message);}else{closeModal('viewEmployeeModal');loadEmployees();loadCryptoPro();}}
async function revokeCert(id){if(!confirm('Отозвать сертификат?'))return;await fetch(`/certificates/${id}/revoke`,{method:'POST'});await viewEmployeeCard(currentEmployeeId);loadCertificates();}
async function revokeMchd(id){if(!confirm('Отозвать доверенность?'))return;await fetch(`/mchd/${id}/revoke`,{method:'POST'});await viewEmployeeCard(currentEmployeeId);loadMchd();}
async function revokeCertFromTable(id){if(!confirm('Отозвать сертификат?'))return;await fetch(`/certificates/${id}/revoke`,{method:'POST'});loadCertificates();}
async function revokeMchdFromTable(id){if(!confirm('Отозвать доверенность?'))return;await fetch(`/mchd/${id}/revoke`,{method:'POST'});loadMchd();}
async function deleteToken(id){if(!confirm('Удалить токен?'))return;await fetch(`/tokens/${id}`,{method:'DELETE'});loadTokens();loadEmployees();}
async function deleteCrypto(id){if(!confirm('Удалить лицензию?'))return;await fetch(`/cryptopro/${id}`,{method:'DELETE'});loadCryptoPro();}
async function deletePlatform(id){if(!confirm('Удалить площадку?'))return;await fetch(`/platforms/${id}`,{method:'DELETE'});loadPlatforms();}
async function deleteEmpPlatform(id,eid,fromP=false){if(!confirm('Исключить сотрудника?'))return;await fetch(`/employee_platforms/${id}`,{method:'DELETE'});if(fromP)loadPlatforms();else if(eid)viewEmployeeCard(eid);}
function openPlatformModal(){document.getElementById('platformModal').style.display='flex';}
async function openAddEmpPlatformModal(){document.getElementById('empPlatformEmpId').value=currentEmployeeId;document.getElementById('addEmpPlatformForm').reset();const s=document.getElementById('platformSelect');s.innerHTML='<option value="">Выберите площадку...</option>';if(!allPlatforms.length)await loadPlatforms();allPlatforms.forEach(p=>s.innerHTML+=`<option value="${p.id}">${p.name}</option>`);document.getElementById('roleSelect').innerHTML='<option value="">Сначала выберите площадку...</option>';document.getElementById('empPlatformModal').style.display='flex';}
function updateRoles(){const pid=document.getElementById('platformSelect').value,rs=document.getElementById('roleSelect');if(!pid){rs.innerHTML='<option value="">Сначала выберите площадку...</option>';return;}const p=allPlatforms.find(x=>x.id==pid);rs.innerHTML='<option value="">Выберите роль...</option>';if(p&&p.roles){p.roles.split(',').map(r=>r.trim()).forEach(r=>{if(r)rs.innerHTML+=`<option value="${r}">${r}</option>`;});}else{rs.innerHTML+='<option value="Стандартный доступ">Стандартный доступ</option>';}}
document.getElementById('addEmployeeForm').addEventListener('submit',async e=>{e.preventDefault();if(document.getElementById('innInput').value.length!==12)return alert('ИНН должен быть 12 цифр!');const fn=document.getElementById('empLastName').value.trim(),fi=document.getElementById('empFirstName').value.trim(),fm=document.getElementById('empMiddleName').value.trim();if(!fn||!fi)return alert('Заполните Фамилию и Имя!');const data=Object.fromEntries(new FormData(e.target).entries());data.full_name=`${fn} ${fi} ${fm}`.trim();try{if(data.position==='NEW'){if(!data.new_position.trim())return alert('Введите должность');await fetch('/positions',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:data.new_position.trim()})});data.position=data.new_position.trim();}delete data.new_position;const res=await fetch('/employees',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});const r=await res.json();if(r.status==='error')alert(r.message);else{closeModal('employeeModal');loadEmployees();}}catch(err){alert('Ошибка: '+err.message);}});
document.getElementById('addCertForm').addEventListener('submit',async e=>{e.preventDefault();if(!document.getElementById('certEmployeeId').value)return alert('Выберите сотрудника!');const r=await(await fetch('/certificates',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(Object.fromEntries(new FormData(e.target).entries()))})).json();if(r.status==='error')alert(r.message);else{closeModal('certModal');loadCertificates();if(document.getElementById('viewEmployeeModal').style.display==='flex')viewEmployeeCard(currentEmployeeId);}});
document.getElementById('addMchdForm').addEventListener('submit',async e=>{e.preventDefault();if(!document.getElementById('mchdRepId').value)return alert('Выберите представителя!');const r=await(await fetch('/mchd',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(Object.fromEntries(new FormData(e.target).entries()))})).json();if(r.status==='error')alert(r.message);else{closeModal('mchdModal');loadMchd();if(document.getElementById('viewEmployeeModal').style.display==='flex')viewEmployeeCard(currentEmployeeId);}});
document.getElementById('addPlatformForm').addEventListener('submit',async e=>{e.preventDefault();const res=await fetch('/platforms',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(Object.fromEntries(new FormData(e.target).entries()))});if(res.ok){closeModal('platformModal');loadPlatforms();}});
document.getElementById('addEmpPlatformForm').addEventListener('submit',async e=>{e.preventDefault();const data=Object.fromEntries(new FormData(e.target).entries());const res=await fetch('/employee_platforms',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});if(res.ok){closeModal('empPlatformModal');viewEmployeeCard(data.employee_id);}});
document.getElementById('addTokenForm').addEventListener('submit',async e=>{e.preventDefault();const data=Object.fromEntries(new FormData(e.target).entries());if(data.status==='свободен')data.employee_id=null;const r=await(await fetch('/tokens',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)})).json();if(r.status==='error')alert(r.message);else{closeModal('tokenModal');loadTokens();loadEmployees();}});
document.getElementById('addCryptoForm').addEventListener('submit',async e=>{e.preventDefault();const data=Object.fromEntries(new FormData(e.target).entries());if(document.getElementById('cryptoIsPerpetual').checked)data.valid_to=null;if(data.status==='свободна')data.employee_id=null;const r=await(await fetch('/cryptopro',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)})).json();if(r.status==='error')alert(r.message);else{closeModal('cryptoModal');loadCryptoPro();}});
document.getElementById('assignTokenForm').addEventListener('submit',async e=>{e.preventDefault();const tid=document.getElementById('assignTokenId').value,eid=parseInt(document.getElementById('assignTokenEmpId').value);if(!tid)return alert('Выберите токен!');const res=await fetch(`/tokens/${tid}/assign`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({employee_id:eid})});if(res.ok){closeModal('assignTokenModal');await viewEmployeeCard(eid);loadTokens();loadEmployees();}else alert('Ошибка');});
document.getElementById('assignCryptoForm').addEventListener('submit',async e=>{e.preventDefault();const cid=document.getElementById('assignCryptoId').value,eid=parseInt(document.getElementById('assignCryptoEmpId').value);if(!cid)return alert('Выберите лицензию!');const res=await fetch(`/cryptopro/${cid}/assign`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({employee_id:eid})});if(res.ok){closeModal('assignCryptoModal');await viewEmployeeCard(eid);loadCryptoPro();}else alert('Ошибка');});
async function uploadXmlFile(inp){if(!inp.files.length)return;const fd=new FormData();fd.append('file',inp.files[0]);const r=await(await fetch('/upload/mchd_xml',{method:'POST',body:fd})).json();alert(r.message||'Готово');inp.value='';}
function filterTable(){const f=document.getElementById('searchInput').value.toLowerCase();document.querySelectorAll('#tableBody tr').forEach(r=>r.style.display=r.innerText.toLowerCase().includes(f)?'':'none');}
document.addEventListener('DOMContentLoaded',()=>{const t=localStorage.getItem('activeTab')||'tab-employees';switchTab(t,document.getElementById('btn-'+t));});
const IMPORT_TEMPLATES={employees:[['ИНН','ФИО','Должность','Email'],['770123456789','Иванов Иван Иванович','Менеджер','ivanov@example.com']],certificates:[['ИНН сотрудника','Отпечаток','Серийный номер','Издатель','Действует с','Действует до'],['770123456789','ABC123','01A2B3C4','АО "НПФ"','01.01.2024','31.12.2025']],mchd:[['Номер','Дата выдачи','ИНН доверителя','Доверитель','ИНН представителя','Действует с','Действует до','Полномочия'],['UUID-1','01.01.2024','5027287864','ООО "ПК Инвест-Ба"','770123456789','01.01.2024','31.12.2025','Подписание']],platforms:[['Название','Ссылка','Роли'],['Сбербанк-АСТ','https://utp.sberbank-ast.ru','Администратор, Подача заявок']],tokens:[['Название','Номер','ИНН сотрудника'],['Рутокен ЭЦП 2.0','123456789','']],cryptopro:[['Ключ лицензии','Действует до','ИНН сотрудника'],['XXXXX-XXXXX','31.12.2025','']]};
function downloadTemplate(type){const rows=IMPORT_TEMPLATES[type];if(!rows)return;const csv=rows.map(r=>r.map(c=>`"${String(c).replace(/"/g,'""')}"`).join(';')).join('\n');const blob=new Blob(['\uFEFF'+csv],{type:'text/csv;charset=utf-8;'});const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download=`template_${type}.csv`;a.click();}
async function uploadFile(inp,type){if(!inp.files.length)return;const d=document.getElementById('res_'+type);d.style.display='block';d.className='result';d.textContent='Загрузка...';const fd=new FormData();fd.append('file',inp.files[0]);try{const res=await fetch('/upload/'+type,{method:'POST',body:fd});const data=await res.json();if(data.status==='ok'){d.className='result ok';let msg=`Успешно: ${data.success||0}, ошибок: ${(data.errors||[]).length}`;if(data.errors&&data.errors.length)msg+='\n\nОшибки:\n'+data.errors.slice(0,20).join('\n');d.textContent=msg;}else{d.className='result err';d.textContent='Ошибка: '+(data.message||'неизвестная');}}catch(e){d.className='result err';d.textContent='Ошибка сети: '+e.message;}finally{inp.value='';}}
</script></body></html>"""

@app.get("/", response_class=HTMLResponse)
def read_root(): return HTML_PAGE

TEMPLATES = {
    "employees": ["ИНН", "ФИО", "Должность", "Email"],
    "certificates": ["ИНН сотрудника", "Отпечаток", "Серийный номер", "Издатель", "Действует с", "Действует до"],
    "mchd": ["Номер", "Дата выдачи", "ИНН доверителя", "Доверитель", "ИНН представителя", "Действует с", "Действует до", "Полномочия"],
    "platforms": ["Название", "Ссылка", "Роли"],
    "tokens": ["Название", "Номер", "ИНН сотрудника"],
    "cryptopro": ["Ключ лицензии", "Действует до", "ИНН сотрудника"],
}

@app.get("/templates/{template_type}")
async def download_template(template_type: str):
    cols = TEMPLATES.get(template_type)
    if not cols: return {"status": "error", "message": "Неизвестный шаблон"}
    return _excel_response(pd.DataFrame([cols], columns=cols), f"template_{template_type}.xlsx")

@app.get("/employees")
async def get_employees():
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT e.id,e.inn,e.full_name,e.position,e.status,CASE WHEN EXISTS(SELECT 1 FROM tokens t WHERE t.employee_id=e.id) THEN TRUE ELSE FALSE END AS has_tokens FROM employees e ORDER BY CASE WHEN e.status='active' THEN 1 ELSE 2 END ASC,e.full_name ASC")
            return [dict(r) for r in rows]
    except Exception as e:
        print(f"Ошибка /employees: {type(e).__name__}: {e}", flush=True)
        return []

@app.post("/employees")
async def create_employee(request: Request):
    try:
        data = await request.json(); inn = str(data.get('inn','')).strip()
        if len(inn) != 12: return {"status":"error","message":"ИНН должен содержать ровно 12 цифр!"}
        async with db_conn() as conn:
            if await conn.fetchval("SELECT id FROM employees WHERE inn=$1", inn):
                return {"status":"error","message":"Сотрудник с таким ИНН уже есть!"}
            await conn.execute("INSERT INTO employees(inn,full_name,position,email) VALUES($1,$2,$3,$4)",
                inn, str(data['full_name']).strip(), data.get('position') or None, data.get('email') or None)
            return {"status":"ok"}
    except Exception as e:
        return {"status":"error","message":f"Ошибка БД: {type(e).__name__}: {e}"}

@app.post("/employees/{emp_id}/dismiss")
async def dismiss_employee(emp_id: int):
    try:
        async with db_conn() as conn:
            for sql, msg in [
                ("SELECT COUNT(*) FROM certificates WHERE employee_id=$1 AND status='active'","действующие сертификаты"),
                ("SELECT COUNT(*) FROM mchd WHERE representative_id=$1 AND status='active'","действующие МЧД"),
                ("SELECT COUNT(*) FROM employee_platforms WHERE employee_id=$1","доступы к площадкам"),
                ("SELECT COUNT(*) FROM tokens WHERE employee_id=$1","токены"),
            ]:
                c = await conn.fetchval(sql, emp_id)
                if c > 0: return {"status":"error","message":f"Нельзя уволить: есть {msg} ({c} шт.)."}
            await conn.execute("UPDATE cryptopro SET status='свободна',employee_id=NULL WHERE employee_id=$1", emp_id)
            await conn.execute("UPDATE employees SET status='fired',updated_at=now() WHERE id=$1", emp_id)
            return {"status":"ok"}
    except Exception as e:
        return {"status":"error","message":f"Ошибка: {e}"}

@app.post("/upload/employees")
async def upload_employees(file: UploadFile = File(...)):
    try: df = _read_excel(await file.read())
    except Exception as e: return {"status":"error","message":f"Ошибка файла: {e}"}
    if "ИНН" not in df.columns or "ФИО" not in df.columns:
        return {"status":"error","message":"Нужны колонки ИНН и ФИО"}
    success, errors = 0, []
    try:
        async with db_conn() as conn:
            for idx, row in df.iterrows():
                line = idx + 2
                try:
                    inn, name = _clean(row['ИНН']), _clean(row['ФИО'])
                    if len(inn) != 12 or not name: errors.append(f"Строка {line}: неверный ИНН/ФИО"); continue
                    await conn.execute("INSERT INTO employees(inn,full_name,position,email) VALUES($1,$2,$3,$4) ON CONFLICT(inn) DO UPDATE SET full_name=EXCLUDED.full_name,position=EXCLUDED.position,email=COALESCE(EXCLUDED.email,employees.email),updated_at=now()",
                        inn, name, _clean(row.get('Должность')) or None, _clean(row.get('Email')) or None)
                    success += 1
                except Exception as e: errors.append(f"Строка {line}: {e}")
    except Exception as e:
        return {"status":"error","message":f"Ошибка БД: {e}"}
    return {"status":"ok","success":success,"errors":errors}

@app.get("/positions")
async def get_positions():
    try:
        async with db_conn() as conn:
            return [dict(r) for r in await conn.fetch("SELECT id,name FROM positions ORDER BY name")]
    except Exception as e:
        print(f"Ошибка /positions: {type(e).__name__}: {e}", flush=True)
        return []

@app.post("/positions")
async def create_position(request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            await conn.execute("INSERT INTO positions(name) VALUES($1) ON CONFLICT DO NOTHING", data['name'].strip())
        return {"status":"ok"}
    except Exception as e:
        return {"status":"error","message":str(e)}

@app.get("/certificates")
async def get_certificates():
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT c.id,c.thumbprint,c.issuer,c.valid_from,c.valid_to,c.status,e.id AS employee_id,e.full_name FROM certificates c JOIN employees e ON c.employee_id=e.id ORDER BY CASE WHEN c.status='active' THEN 1 ELSE 2 END ASC,c.valid_to ASC")
            return [{**dict(r),**({'valid_to':r['valid_to'].strftime('%Y-%m-%d')} if r['valid_to'] else {}),**({'valid_from':r['valid_from'].strftime('%Y-%m-%d')} if r['valid_from'] else {})} for r in rows]
    except Exception as e:
        print(f"Ошибка /certificates: {e}", flush=True); return []

@app.get("/employees/{emp_id}/certificates")
async def get_employee_certificates(emp_id: int):
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT id,thumbprint,issuer,valid_from,valid_to,status FROM certificates WHERE employee_id=$1 ORDER BY CASE WHEN status='active' THEN 1 ELSE 2 END ASC,valid_to ASC", emp_id)
            return [{**dict(r),**({'valid_to':r['valid_to'].strftime('%Y-%m-%d')} if r['valid_to'] else {}),**({'valid_from':r['valid_from'].strftime('%Y-%m-%d')} if r['valid_from'] else {})} for r in rows]
    except Exception: return []

@app.post("/certificates")
async def create_certificate(request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            if await conn.fetchval("SELECT status FROM employees WHERE id=$1", int(data['employee_id'])) == 'fired':
                return {"status":"error","message":"Нельзя добавить сертификат уволенному!"}
            await conn.execute("INSERT INTO certificates(employee_id,thumbprint,serial_number,issuer,valid_from,valid_to) VALUES($1,$2,$3,$4,$5,$6)",
                int(data['employee_id']), data['thumbprint'].strip(), data.get('serial_number'), data.get('issuer'),
                datetime.strptime(data['valid_from'],'%Y-%m-%d').date(), datetime.strptime(data['valid_to'],'%Y-%m-%d').date())
            return {"status":"ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status":"error","message":"Такой отпечаток уже есть!"}
    except Exception as e:
        return {"status":"error","message":str(e)}

@app.post("/certificates/{cert_id}/revoke")
async def revoke_certificate(cert_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("UPDATE certificates SET status='revoked' WHERE id=$1", cert_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.delete("/certificates/{cert_id}")
async def delete_certificate(cert_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("DELETE FROM certificates WHERE id=$1", cert_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/upload/certificates")
async def upload_certificates(file: UploadFile = File(...)):
    try: df = _read_excel(await file.read())
    except Exception as e: return {"status":"error","message":f"Ошибка файла: {e}"}
    success, errors = 0, []
    try:
        async with db_conn() as conn:
            for idx, row in df.iterrows():
                line = idx + 2
                try:
                    inn, thumb = _clean(row['ИНН сотрудника']), _clean(row['Отпечаток'])
                    vf, vt = _parse_date(row['Действует с']), _parse_date(row['Действует до'])
                    if not inn or not thumb or not vf or not vt:
                        errors.append(f"Строка {line}: неполные данные"); continue
                    eid = await conn.fetchval("SELECT id FROM employees WHERE inn=$1", inn)
                    if not eid: errors.append(f"Строка {line}: сотрудник {inn} не найден"); continue
                    await conn.execute("INSERT INTO certificates(employee_id,thumbprint,serial_number,issuer,valid_from,valid_to) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(thumbprint) DO UPDATE SET employee_id=EXCLUDED.employee_id,serial_number=EXCLUDED.serial_number,issuer=EXCLUDED.issuer,valid_from=EXCLUDED.valid_from,valid_to=EXCLUDED.valid_to,status='active',updated_at=now()",
                        eid, thumb, _clean(row.get('Серийный номер')) or None, _clean(row.get('Издатель')) or None, vf, vt)
                    success += 1
                except Exception as e: errors.append(f"Строка {line}: {e}")
    except Exception as e:
        return {"status":"error","message":f"Ошибка БД: {e}"}
    return {"status":"ok","success":success,"errors":errors}

@app.get("/mchd")
async def get_mchd():
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT m.id,m.number,m.issue_date,m.principal_inn,m.principal_name,m.representative_id,m.representative_inn,m.valid_to,m.status,e.full_name AS representative_full_name FROM mchd m LEFT JOIN employees e ON m.representative_id=e.id ORDER BY CASE WHEN m.status='active' THEN 1 ELSE 2 END ASC,m.valid_to ASC")
            return [{**dict(r),**({'valid_to':r['valid_to'].strftime('%Y-%m-%d')} if r['valid_to'] else {}),**({'issue_date':r['issue_date'].strftime('%Y-%m-%d')} if r['issue_date'] else {})} for r in rows]
    except Exception as e:
        print(f"Ошибка /mchd: {e}", flush=True); return []

@app.get("/employees/{emp_id}/mchd")
async def get_employee_mchd(emp_id: int):
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT id,number,principal_name,principal_inn,valid_to,status FROM mchd WHERE representative_id=$1 ORDER BY CASE WHEN status='active' THEN 1 ELSE 2 END ASC,valid_to ASC", emp_id)
            return [{**dict(r),**({'valid_to':r['valid_to'].strftime('%Y-%m-%d')} if r['valid_to'] else {})} for r in rows]
    except Exception: return []

@app.post("/mchd")
async def create_mchd(request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            if await conn.fetchval("SELECT status FROM employees WHERE id=$1", int(data['representative_id'])) == 'fired':
                return {"status":"error","message":"Нельзя выдать МЧД уволенному!"}
            await conn.execute("INSERT INTO mchd(number,issue_date,principal_inn,principal_name,representative_id,representative_inn,representative_name,valid_from,valid_to,authority_text) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
                data['number'].strip(), datetime.strptime(data['issue_date'],'%Y-%m-%d').date(),
                data['principal_inn'], data.get('principal_name'), int(data['representative_id']),
                data['representative_inn'], data.get('representative_name'),
                datetime.strptime(data['valid_from'],'%Y-%m-%d').date(), datetime.strptime(data['valid_to'],'%Y-%m-%d').date(),
                data.get('authority_text'))
            return {"status":"ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status":"error","message":"Такая МЧД уже есть!"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/mchd/{mchd_id}/revoke")
async def revoke_mchd(mchd_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("UPDATE mchd SET status='revoked' WHERE id=$1", mchd_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.delete("/mchd/{mchd_id}")
async def delete_mchd(mchd_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("DELETE FROM mchd WHERE id=$1", mchd_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/upload/mchd_xml")
async def upload_mchd_xml(file: UploadFile = File(...)):
    return {"status":"error","message":"Автоматический разбор XML пока в разработке. Добавьте МЧД вручную или через Excel."}

@app.post("/upload/mchd")
async def upload_mchd(file: UploadFile = File(...)):
    try: df = _read_excel(await file.read())
    except Exception as e: return {"status":"error","message":f"Ошибка файла: {e}"}
    success, errors = 0, []
    try:
        async with db_conn() as conn:
            for idx, row in df.iterrows():
                line = idx + 2
                try:
                    num, iss = _clean(row['Номер']), _parse_date(row['Дата выдачи'])
                    pinn, rinn = _clean(row['ИНН доверителя']), _clean(row['ИНН представителя'])
                    vf, vt = _parse_date(row['Действует с']), _parse_date(row['Действует до'])
                    if not num or not iss or not pinn or not rinn or not vf or not vt:
                        errors.append(f"Строка {line}: неполные данные"); continue
                    rep = await conn.fetchrow("SELECT id,full_name FROM employees WHERE inn=$1", rinn)
                    if not rep: errors.append(f"Строка {line}: представитель {rinn} не найден"); continue
                    await conn.execute("INSERT INTO mchd(number,issue_date,principal_inn,principal_name,representative_id,representative_inn,representative_name,valid_from,valid_to,authority_text) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(number,issue_date,principal_inn) DO UPDATE SET principal_name=COALESCE(EXCLUDED.principal_name,mchd.principal_name),representative_id=EXCLUDED.representative_id,representative_inn=EXCLUDED.representative_inn,representative_name=EXCLUDED.representative_name,valid_from=EXCLUDED.valid_from,valid_to=EXCLUDED.valid_to,authority_text=COALESCE(EXCLUDED.authority_text,mchd.authority_text),status='active',updated_at=now()",
                        num, iss, pinn, _clean(row.get('Доверитель')) or None, rep['id'], rinn, rep['full_name'], vf, vt, _clean(row.get('Полномочия')) or None)
                    success += 1
                except Exception as e: errors.append(f"Строка {line}: {e}")
    except Exception as e:
        return {"status":"error","message":f"Ошибка БД: {e}"}
    return {"status":"ok","success":success,"errors":errors}

@app.get("/platforms")
async def get_platforms():
    try:
        async with db_conn() as conn:
            return [dict(r) for r in await conn.fetch("SELECT id,name,url,roles FROM platforms ORDER BY name")]
    except Exception: return []

@app.post("/platforms")
async def create_platform(request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            await conn.execute("INSERT INTO platforms(name,url,roles) VALUES($1,$2,$3)", data['name'].strip(), data.get('url'), data.get('roles'))
        return {"status":"ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status":"error","message":"Площадка уже есть!"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.delete("/platforms/{platform_id}")
async def delete_platform(platform_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("DELETE FROM platforms WHERE id=$1", platform_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.get("/employees/{emp_id}/platforms")
async def get_employee_platforms(emp_id: int):
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT ep.id,ep.role,p.name AS platform_name FROM employee_platforms ep JOIN platforms p ON ep.platform_id=p.id WHERE ep.employee_id=$1", emp_id)
            return [dict(r) for r in rows]
    except Exception: return []

@app.get("/platforms/{platform_id}/employees")
async def get_platform_employees(platform_id: int):
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT ep.id,ep.role,e.id AS employee_id,e.full_name FROM employee_platforms ep JOIN employees e ON ep.employee_id=e.id WHERE ep.platform_id=$1", platform_id)
            return [dict(r) for r in rows]
    except Exception: return []

@app.post("/employee_platforms")
async def create_employee_platform(request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            if await conn.fetchval("SELECT status FROM employees WHERE id=$1", int(data['employee_id'])) == 'fired':
                return {"status":"error","message":"Нельзя выдать доступ уволенному!"}
            await conn.execute("INSERT INTO employee_platforms(employee_id,platform_id,role) VALUES($1,$2,$3)",
                int(data['employee_id']), int(data['platform_id']), data.get('role') or None)
            return {"status":"ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status":"error","message":"Доступ уже есть!"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.delete("/employee_platforms/{ep_id}")
async def delete_employee_platform(ep_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("DELETE FROM employee_platforms WHERE id=$1", ep_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/upload/platforms")
async def upload_platforms(file: UploadFile = File(...)):
    try: df = _read_excel(await file.read())
    except Exception as e: return {"status":"error","message":f"Ошибка файла: {e}"}
    success, errors = 0, []
    try:
        async with db_conn() as conn:
            for idx, row in df.iterrows():
                line = idx + 2
                try:
                    name = _clean(row['Название'])
                    if not name: errors.append(f"Строка {line}: пустое название"); continue
                    await conn.execute("INSERT INTO platforms(name,url,roles) VALUES($1,$2,$3) ON CONFLICT(name) DO UPDATE SET url=COALESCE(EXCLUDED.url,platforms.url),roles=COALESCE(EXCLUDED.roles,platforms.roles)",
                        name, _clean(row.get('Ссылка')) or None, _clean(row.get('Роли')) or None)
                    success += 1
                except Exception as e: errors.append(f"Строка {line}: {e}")
    except Exception as e:
        return {"status":"error","message":f"Ошибка БД: {e}"}
    return {"status":"ok","success":success,"errors":errors}

@app.get("/tokens")
async def get_tokens():
    try:
        async with db_conn() as conn:
            return [dict(r) for r in await conn.fetch("SELECT t.id,t.name,t.number,t.status,e.full_name FROM tokens t LEFT JOIN employees e ON t.employee_id=e.id ORDER BY t.name")]
    except Exception: return []

@app.get("/tokens/free")
async def get_free_tokens():
    try:
        async with db_conn() as conn:
            return [dict(r) for r in await conn.fetch("SELECT id,name,number FROM tokens WHERE status='свободен' ORDER BY number")]
    except Exception: return []

@app.get("/employees/{emp_id}/tokens")
async def get_employee_tokens(emp_id: int):
    try:
        async with db_conn() as conn:
            return [dict(r) for r in await conn.fetch("SELECT id,name,number,status FROM tokens WHERE employee_id=$1", emp_id)]
    except Exception: return []

@app.post("/tokens")
async def create_token(request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            await conn.execute("INSERT INTO tokens(name,number,status,employee_id) VALUES($1,$2,$3,$4)",
                data['name'].strip(), data['number'].strip(), data['status'],
                int(data['employee_id']) if data.get('employee_id') else None)
        return {"status":"ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status":"error","message":"Токен с таким номером уже есть!"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/tokens/{token_id}/assign")
async def assign_token(token_id: int, request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            await conn.execute("UPDATE tokens SET status='занят',employee_id=$1 WHERE id=$2", int(data['employee_id']), token_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/tokens/{token_id}/return")
async def return_token(token_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("UPDATE tokens SET status='свободен',employee_id=NULL WHERE id=$1", token_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.delete("/tokens/{token_id}")
async def delete_token(token_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("DELETE FROM tokens WHERE id=$1", token_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/upload/tokens")
async def upload_tokens(file: UploadFile = File(...)):
    try: df = _read_excel(await file.read())
    except Exception as e: return {"status":"error","message":f"Ошибка файла: {e}"}
    success, errors = 0, []
    try:
        async with db_conn() as conn:
            for idx, row in df.iterrows():
                line = idx + 2
                try:
                    name, num = _clean(row['Название']), _clean(row['Номер'])
                    if not name or not num: errors.append(f"Строка {line}: пустые данные"); continue
                    inn = _clean(row.get('ИНН сотрудника'))
                    eid, st = None, 'свободен'
                    if inn:
                        emp = await conn.fetchrow("SELECT id FROM employees WHERE inn=$1", inn)
                        if emp: eid, st = emp['id'], 'занят'
                        else: errors.append(f"Строка {line}: сотрудник {inn} не найден")
                    await conn.execute("INSERT INTO tokens(name,number,status,employee_id) VALUES($1,$2,$3,$4) ON CONFLICT(number) DO UPDATE SET name=EXCLUDED.name,status=EXCLUDED.status,employee_id=EXCLUDED.employee_id",
                        name, num, st, eid)
                    success += 1
                except Exception as e: errors.append(f"Строка {line}: {e}")
    except Exception as e:
        return {"status":"error","message":f"Ошибка БД: {e}"}
    return {"status":"ok","success":success,"errors":errors}

@app.get("/cryptopro")
async def get_cryptopro():
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT c.id,c.license_key,c.valid_to,c.status,e.full_name FROM cryptopro c LEFT JOIN employees e ON c.employee_id=e.id ORDER BY c.valid_to ASC NULLS LAST")
            return [{**dict(r),**({'valid_to':r['valid_to'].strftime('%Y-%m-%d')} if r['valid_to'] else {})} for r in rows]
    except Exception: return []

@app.get("/cryptopro/free")
async def get_free_cryptopro():
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT id,license_key,valid_to FROM cryptopro WHERE status='свободна' ORDER BY license_key")
            return [{**dict(r),**({'valid_to':r['valid_to'].strftime('%Y-%m-%d')} if r['valid_to'] else {})} for r in rows]
    except Exception: return []

@app.get("/employees/{emp_id}/cryptopro")
async def get_employee_cryptopro(emp_id: int):
    try:
        async with db_conn() as conn:
            rows = await conn.fetch("SELECT id,license_key,valid_to,status FROM cryptopro WHERE employee_id=$1", emp_id)
            return [{**dict(r),**({'valid_to':r['valid_to'].strftime('%Y-%m-%d')} if r['valid_to'] else {})} for r in rows]
    except Exception: return []

@app.post("/cryptopro")
async def create_cryptopro(request: Request):
    try:
        data = await request.json()
        vto = datetime.strptime(data['valid_to'],'%Y-%m-%d').date() if data.get('valid_to') else None
        eid = int(data['employee_id']) if data.get('employee_id') and data['status']=='занята' else None
        async with db_conn() as conn:
            await conn.execute("INSERT INTO cryptopro(license_key,valid_to,status,employee_id) VALUES($1,$2,$3,$4)",
                data['license_key'].strip(), vto, data['status'], eid)
        return {"status":"ok"}
    except asyncpg.exceptions.UniqueViolationError:
        return {"status":"error","message":"Лицензия уже есть!"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/cryptopro/{crypto_id}/assign")
async def assign_cryptopro(crypto_id: int, request: Request):
    try:
        data = await request.json()
        async with db_conn() as conn:
            await conn.execute("UPDATE cryptopro SET status='занята',employee_id=$1 WHERE id=$2", int(data['employee_id']), crypto_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/cryptopro/{crypto_id}/return")
async def return_cryptopro(crypto_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("UPDATE cryptopro SET status='свободна',employee_id=NULL WHERE id=$1", crypto_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.delete("/cryptopro/{crypto_id}")
async def delete_cryptopro(crypto_id: int):
    try:
        async with db_conn() as conn:
            await conn.execute("DELETE FROM cryptopro WHERE id=$1", crypto_id)
        return {"status":"ok"}
    except Exception as e: return {"status":"error","message":str(e)}

@app.post("/upload/cryptopro")
async def upload_cryptopro(file: UploadFile = File(...)):
    try: df = _read_excel(await file.read())
    except Exception as e: return {"status":"error","message":f"Ошибка файла: {e}"}
    success, errors = 0, []
    try:
        async with db_conn() as conn:
            for idx, row in df.iterrows():
                line = idx + 2
                try:
                    key = _clean(row['Ключ лицензии'])
                    if not key: errors.append(f"Строка {line}: пустой ключ"); continue
                    vto = _parse_date(row.get('Действует до'))
                    inn = _clean(row.get('ИНН сотрудника'))
                    eid, st = None, 'свободна'
                    if inn:
                        emp = await conn.fetchrow("SELECT id FROM employees WHERE inn=$1", inn)
                        if emp: eid, st = emp['id'], 'занята'
                        else: errors.append(f"Строка {line}: сотрудник {inn} не найден")
                    await conn.execute("INSERT INTO cryptopro(license_key,valid_to,status,employee_id) VALUES($1,$2,$3,$4) ON CONFLICT(license_key) DO UPDATE SET valid_to=EXCLUDED.valid_to,status=EXCLUDED.status,employee_id=EXCLUDED.employee_id",
                        key, vto, st, eid)
                    success += 1
                except Exception as e: errors.append(f"Строка {line}: {e}")
    except Exception as e:
        return {"status":"error","message":f"Ошибка БД: {e}"}
    return {"status":"ok","success":success,"errors":errors}
