"""
Servidor FastAPI — iDFace Dashboard (múltiplos leitores)
---------------------------------------------------------
- Gerencia N leitores iDFace com IPs independentes
- Polling paralelo: cada leitor roda em sua própria thread
- Logs unificados com identificação do leitor de origem

Endpoints:
  GET  /leitores              → lista leitores cadastrados
  POST /leitores              → cadastra novo leitor
  PUT  /leitores/{id}         → edita leitor
  DELETE /leitores/{id}       → remove leitor
  POST /cadastrar             → cadastra aluno em todos os leitores ativos
  POST /importar-lote         → importa XLS + fotos em lote para todos os leitores
  GET  /importar-lote/{id}    → consulta progresso do job de importação
  GET  /logs                  → logs unificados de todos os leitores
  GET  /logs/{leitor_id}      → logs de um leitor específico
  GET  /                      → interface web

Requisitos:
    pip install fastapi uvicorn python-multipart requests pillow pandas openpyxl xlrd

Uso:
    python server.py
"""

import sys
import csv
import io
import json
import time

# Força UTF-8 no stdout/stderr para evitar erros com caracteres especiais no Windows
if sys.stdout.encoding != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if sys.stderr.encoding != "utf-8":
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
import threading
import requests
import uuid
from pathlib import Path
from datetime import datetime

import pandas as pd
from PIL import Image
from fastapi import FastAPI, UploadFile, Form, File, HTTPException, Query
from fastapi.responses import HTMLResponse, FileResponse, StreamingResponse
import uvicorn

# ─────────────────────────────────────────────
#  CONFIGURAÇÕES
# ─────────────────────────────────────────────
IDFACE_USUARIO  = "admin"
IDFACE_SENHA    = "admin"
HOST            = "0.0.0.0"
PORT            = 8000
POLL_INTERVAL   = 5      # segundos entre consultas
MAX_LOGS        = 1000   # total de logs em memória
LEITORES_FILE   = "leitores.json"   # persistência dos leitores
# ─────────────────────────────────────────────

app = FastAPI(title="iDFace Dashboard")

# ── Estado global ──
access_logs: list[dict] = []          # todos os logs
leitores: list[dict]    = []          # leitores cadastrados
_sessions: dict[str, str] = {}        # leitor_id -> token de sessão
_leitor_status: dict[str, dict] = {}  # leitor_id -> {online, ultimo_contato}
_poll_threads: dict[str, threading.Thread] = {}
_lock = threading.Lock()
importacao_jobs: dict[str, dict] = {} # job_id -> estado do job de importação em lote
_ultimo_tipo: dict[str, str] = {}     # "{leitor_id}_{user_id}" -> último tipo registrado ("entry"/"exit")


# ──────────────────────────────────────────────────────
#  PERSISTÊNCIA DE LEITORES
# ──────────────────────────────────────────────────────

def salvar_leitores():
    Path(LEITORES_FILE).write_text(
        json.dumps(leitores, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

def carregar_leitores():
    global leitores
    p = Path(LEITORES_FILE)
    if p.exists():
        try:
            leitores = json.loads(p.read_text(encoding="utf-8"))
            print(f"[INIT] {len(leitores)} leitor(es) carregado(s)")
        except Exception:
            leitores = []


# ──────────────────────────────────────────────────────
#  SESSÃO POR LEITOR
# ──────────────────────────────────────────────────────

def login_leitor(ip: str) -> str:
    resp = requests.post(
        f"http://{ip}/login.fcgi",
        json={"login": IDFACE_USUARIO, "password": IDFACE_SENHA},
        timeout=10
    )
    resp.raise_for_status()
    token = resp.json().get("session")
    if not token:
        raise RuntimeError(f"Login falhou no leitor {ip}")
    return token


def get_session(leitor_id: str, ip: str) -> str:
    token = _sessions.get(leitor_id)
    try:
        if token:
            r = requests.post(
                f"http://{ip}/load_objects.fcgi?session={token}",
                json={"object": "users", "limit": 1},
                timeout=5
            )
            if r.status_code == 200:
                return token
    except Exception:
        pass
    token = login_leitor(ip)
    _sessions[leitor_id] = token
    return token


# ──────────────────────────────────────────────────────
#  POLLING
# ──────────────────────────────────────────────────────

def buscar_eventos(ip: str, session: str) -> list[dict]:
    tentativas = [
        {
            "url": f"http://{ip}/load_objects.fcgi?session={session}",
            "payload": {
                "object": "access_logs",
                "order_by": [{"access_logs": {"time": "desc"}}],
                "limit": 50
            },
            "chaves": ["access_logs", "logs"]
        },
        {
            "url": f"http://{ip}/get_events.fcgi?session={session}",
            "payload": {"limit": 50},
            "chaves": ["events", "records", "data"]
        },
    ]
    for t in tentativas:
        try:
            resp = requests.post(t["url"], json=t["payload"], timeout=10)
            if resp.status_code != 200:
                continue
            data = resp.json()
            for chave in t["chaves"]:
                if chave in data and isinstance(data[chave], list):
                    return data[chave]
        except Exception:
            continue
    return []


def buscar_nome_usuario(ip: str, session: str, user_id) -> dict:
    try:
        resp = requests.post(
            f"http://{ip}/load_objects.fcgi?session={session}",
            json={"object": "users", "where": {"users": {"id": user_id}}},
            timeout=5
        )
        users = resp.json().get("users", [])
        if users:
            u = users[0]
            return {"nome": u.get("name", f"ID {user_id}"), "matricula": u.get("registration", str(user_id))}
    except Exception:
        pass
    return {"nome": f"ID {user_id}", "matricula": str(user_id)}


def normalizar_evento(raw: dict, ip: str, session: str, leitor: dict) -> dict | None:
    ts_raw = (raw.get("time") or raw.get("timestamp") or
              raw.get("date_time") or raw.get("event_time") or "")
    if not ts_raw:
        return None

    try:
        if str(ts_raw).isdigit():
            dt = datetime.utcfromtimestamp(int(ts_raw))
        else:
            dt = datetime.fromisoformat(str(ts_raw).replace("Z", "+00:00"))
            if dt.tzinfo is not None:
                dt = dt.utctimetuple()
                dt = datetime(*dt[:6])
        ts_iso = dt.isoformat()
    except Exception:
        dt = datetime.utcnow()
        ts_iso = dt.isoformat()

    user_id   = raw.get("user_id") or raw.get("id") or raw.get("userId")
    nome      = raw.get("user_name") or raw.get("name") or raw.get("userName") or ""
    matricula = raw.get("user_registration") or raw.get("registration") or ""

    if not nome and user_id:
        info = buscar_nome_usuario(ip, session, user_id)
        nome      = info["nome"]
        matricula = info["matricula"]

    if not nome:
        nome = "Desconhecido"

    if leitor.get("direcao") == "both":
        # Modo alternado: ignora o tipo do dispositivo e alterna entrada/saída por pessoa
        chave = f"{leitor['id']}_{user_id or matricula}"
        ultimo = _ultimo_tipo.get(chave, "exit")   # padrão "exit" → primeira passagem vira "entry"
        tipo = "entry" if ultimo == "exit" else "exit"
        _ultimo_tipo[chave] = tipo
    else:
        event_type = str(
            raw.get("event_type") or raw.get("type") or
            raw.get("direction") or raw.get("access_type") or "entry"
        ).lower()
        if leitor.get("direcao") == "entry":
            tipo = "entry"
        elif leitor.get("direcao") == "exit":
            tipo = "exit"
        else:
            tipo = "exit" if any(x in event_type for x in ("exit", "saida", "saída", "out", "1")) else "entry"

    event_id = f"{leitor['id']}_{raw.get('id') or raw.get('log_id') or ts_iso}"

    return {
        "id":           event_id,
        "nome":         nome,
        "matricula":    matricula or str(user_id or "—"),
        "tipo":         tipo,
        "leitor_id":    leitor["id"],
        "leitor_nome":  leitor["nome"],
        "leitor_local": leitor.get("local", ""),
        "timestamp":    ts_iso,
        "_dt":          dt,
    }


def poll_leitor(leitor: dict):
    leitor_id   = leitor["id"]
    leitor_nome = leitor["nome"]
    ip          = leitor["ip"]

    print(f"[POLL] Iniciando polling → {leitor_nome} ({ip})")

    while True:
        # Verifica se o leitor ainda está ativo
        leitor_atual = next((l for l in leitores if l["id"] == leitor_id), None)
        if not leitor_atual or not leitor_atual.get("ativo", True):
            print(f"[POLL] Leitor {leitor_nome} desativado. Encerrando thread.")
            break

        try:
            session  = get_session(leitor_id, ip)
            raw_evts = buscar_eventos(ip, session)

            _leitor_status[leitor_id] = {
                "online": True,
                "ultimo_contato": datetime.utcnow().isoformat(),
            }

            with _lock:
                ids_existentes = {l["id"] for l in access_logs}

            novos = []
            for raw in raw_evts:
                evt = normalizar_evento(raw, ip, session, leitor_atual)
                if evt and evt["id"] not in ids_existentes:
                    novos.append(evt)

            if novos:
                novos.sort(key=lambda x: x["_dt"], reverse=True)
                for e in novos:
                    e.pop("_dt", None)
                with _lock:
                    access_logs[:0] = novos
                    del access_logs[MAX_LOGS:]
                print(f"[POLL] {leitor_nome}: +{len(novos)} evento(s)")

        except Exception as e:
            _leitor_status[leitor_id] = {
                "online": False,
                "ultimo_contato": _leitor_status.get(leitor_id, {}).get("ultimo_contato"),
            }
            print(f"[POLL] {leitor_nome}: erro → {e}")

        time.sleep(POLL_INTERVAL)


def iniciar_poll(leitor: dict):
    lid = leitor["id"]
    if lid in _poll_threads and _poll_threads[lid].is_alive():
        return
    t = threading.Thread(target=poll_leitor, args=(leitor,), daemon=True)
    _poll_threads[lid] = t
    t.start()


# ──────────────────────────────────────────────────────
#  ROTAS — LEITORES
# ──────────────────────────────────────────────────────

@app.get("/leitores")
def listar_leitores():
    resultado = []
    for l in leitores:
        item = dict(l)
        st = _leitor_status.get(l["id"], {})
        item["online"] = st.get("online")          # None = ainda não tentou
        item["ultimo_contato"] = st.get("ultimo_contato")
        resultado.append(item)
    return resultado


@app.post("/leitores")
def criar_leitor(
    nome:    str = Form(...),
    ip:      str = Form(...),
    local:   str = Form(""),
    direcao: str = Form("both"),
):
    ip = ip.strip().rstrip("/")
    if direcao not in ("entry", "exit", "both"):
        direcao = "both"
    # Testa conexão antes de salvar
    try:
        token = login_leitor(ip)
        _sessions[ip] = token
    except Exception as e:
        raise HTTPException(400, f"Não foi possível conectar ao leitor {ip}: {e}")

    novo = {
        "id":      str(uuid.uuid4())[:8],
        "nome":    nome.strip(),
        "ip":      ip,
        "local":   local.strip(),
        "direcao": direcao,
        "ativo":   True,
    }
    leitores.append(novo)
    salvar_leitores()
    iniciar_poll(novo)
    return novo


@app.put("/leitores/{lid}")
def editar_leitor(
    lid:     str,
    nome:    str = Form(...),
    ip:      str = Form(...),
    local:   str = Form(""),
    direcao: str = Form("both"),
):
    leitor = next((l for l in leitores if l["id"] == lid), None)
    if not leitor:
        raise HTTPException(404, "Leitor não encontrado")
    leitor["nome"]    = nome.strip()
    leitor["ip"]      = ip.strip().rstrip("/")
    leitor["local"]   = local.strip()
    leitor["direcao"] = direcao if direcao in ("entry", "exit", "both") else "both"
    salvar_leitores()
    return leitor


@app.delete("/leitores/{lid}")
def remover_leitor(lid: str):
    global leitores
    leitor = next((l for l in leitores if l["id"] == lid), None)
    if not leitor:
        raise HTTPException(404, "Leitor não encontrado")
    leitor["ativo"] = False   # sinaliza a thread para parar
    leitores = [l for l in leitores if l["id"] != lid]
    salvar_leitores()
    return {"ok": True}


# ──────────────────────────────────────────────────────
#  ROTAS — CADASTRO DE ALUNO
# ──────────────────────────────────────────────────────

def processar_imagem(raw_bytes: bytes) -> bytes:
    with Image.open(io.BytesIO(raw_bytes)) as img:
        if img.mode != "RGB":
            img = img.convert("RGB")
        if img.width > 800 or img.height > 800:
            img.thumbnail((800, 800), Image.LANCZOS)
        for q in range(85, 35, -10):
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=q)
            data = buf.getvalue()
            if len(data) <= 200 * 1024:
                return data
    raise ValueError("Imagem muito grande mesmo após compressão")


def cadastrar_em_leitor(ip: str, leitor_id: str, user_id: int, nome: str, matricula: str, img_bytes: bytes | None) -> dict:
    resultado = {"ip": ip, "usuario": None, "foto": None, "erro": None}
    try:
        session = get_session(leitor_id, ip)

        # Cria ou atualiza usuário
        try:
            requests.post(
                f"http://{ip}/create_objects.fcgi?session={session}",
                json={"object": "users", "values": [{"id": user_id, "name": nome, "registration": matricula}]},
                timeout=10
            ).raise_for_status()
            resultado["usuario"] = "criado"
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 400:
                requests.post(
                    f"http://{ip}/modify_objects.fcgi?session={session}",
                    json={"object": "users", "values": {"name": nome, "registration": matricula},
                          "where": {"users": {"id": user_id}}},
                    timeout=10
                ).raise_for_status()
                resultado["usuario"] = "atualizado"
            else:
                raise

        # Envia foto
        if img_bytes:
            ts  = int(time.time())
            url = f"http://{ip}/user_set_image.fcgi?session={session}&user_id={user_id}&timestamp={ts}&match=0"
            r   = requests.post(url, data=img_bytes,
                                headers={"Content-Type": "application/octet-stream"}, timeout=30)
            if r.status_code == 400:
                try:    detail = r.json()
                except: detail = r.text
                resultado["foto"] = {"ok": False, "erro": str(detail)}
            else:
                r.raise_for_status()
                d = r.json()
                resultado["foto"] = {"ok": True} if "error" not in d else {"ok": False, "erro": d["error"].get("message")}

    except Exception as e:
        resultado["erro"] = str(e)

    return resultado


@app.post("/cadastrar")
async def cadastrar(
    matricula:  str = Form(...),
    nome:       str = Form(...),
    nascimento: str = Form(""),
    ano:        str = Form(""),
    turma:      str = Form(...),
    turno:      str = Form(...),
    foto: UploadFile | None = None,
):
    if not leitores:
        raise HTTPException(400, "Nenhum leitor cadastrado. Cadastre ao menos um leitor antes.")

    digitos = "".join(filter(str.isdigit, matricula))
    if not digitos:
        raise HTTPException(400, "Matrícula inválida")
    user_id = int(digitos)

    img_bytes = None
    if foto and foto.filename:
        try:
            raw       = await foto.read()
            img_bytes = processar_imagem(raw)
        except Exception as e:
            raise HTTPException(400, f"Erro ao processar foto: {e}")

    ativos = [l for l in leitores if l.get("ativo", True)]
    resultados = []
    threads = []

    def cadastrar_thread(leitor):
        r = cadastrar_em_leitor(leitor["ip"], leitor["id"], user_id, nome, matricula, img_bytes)
        r["leitor_nome"] = leitor["nome"]
        resultados.append(r)

    for leitor in ativos:
        t = threading.Thread(target=cadastrar_thread, args=(leitor,))
        threads.append(t)
        t.start()

    for t in threads:
        t.join(timeout=40)

    return {
        "nome":       nome,
        "matricula":  matricula,
        "user_id":    user_id,
        "leitores":   resultados,
    }


# ──────────────────────────────────────────────────────
#  ROTAS — IMPORTAÇÃO EM LOTE
# ──────────────────────────────────────────────────────

@app.post("/importar-lote")
async def importar_lote(
    xls:  UploadFile = File(...),
    fotos: list[UploadFile] = File(default=[]),
):
    """Recebe um arquivo XLS e múltiplas fotos, cadastra todos os alunos em todos os leitores."""
    if not leitores:
        raise HTTPException(400, "Nenhum leitor cadastrado. Adicione ao menos um leitor antes.")

    # Lê tudo em memória enquanto os arquivos ainda estão abertos
    xls_bytes = await xls.read()

    foto_map: dict[str, bytes] = {}
    for f in fotos:
        stem = Path(f.filename).stem  # ex: "000967" de "000967.jpg"
        foto_map[stem] = await f.read()

    job_id = str(uuid.uuid4())[:8]
    importacao_jobs[job_id] = {
        "status":   "running",
        "total":    0,
        "done":     0,
        "ok":       0,
        "com_erro": 0,
        "sem_foto": 0,
        "resultados": [],
    }

    def _run():
        job = importacao_jobs[job_id]
        try:
            df = pd.read_excel(io.BytesIO(xls_bytes), header=None, dtype=str)

            colunas_base = ["matricula", "nome", "nascimento", "ano", "turma", "turno"]
            n_extra = max(0, len(df.columns) - len(colunas_base))
            extras  = [f"extra_{i}" for i in range(n_extra)]
            nomes   = colunas_base[:len(df.columns)] if len(df.columns) <= len(colunas_base) else colunas_base + extras
            df.columns = nomes

            df = df.dropna(subset=["matricula", "nome"])
            df["matricula"] = df["matricula"].str.strip()
            df["nome"]      = df["nome"].str.strip()

            job["total"] = len(df)
            ativos = [l for l in leitores if l.get("ativo", True)]

            for _, row in df.iterrows():
                matricula = row["matricula"]
                nome      = row["nome"]

                digitos = "".join(filter(str.isdigit, matricula))
                if not digitos:
                    job["done"] += 1
                    job["com_erro"] += 1
                    continue
                user_id = int(digitos)

                # Procura foto por diferentes variações do nome
                img_bytes = None
                for candidato in [matricula, digitos, matricula.lstrip("0"), str(int(digitos))]:
                    if candidato in foto_map:
                        try:
                            img_bytes = processar_imagem(foto_map[candidato])
                        except Exception:
                            pass
                        break

                tem_foto = img_bytes is not None

                # Cadastra em todos os leitores ativos em paralelo
                resultados_leitor: list[dict] = []
                lock2 = threading.Lock()

                def _cad(leitor, _nome=nome, _uid=user_id, _mat=matricula, _img=img_bytes):
                    r = cadastrar_em_leitor(leitor["ip"], leitor["id"], _uid, _nome, _mat, _img)
                    r["leitor_nome"] = leitor["nome"]
                    with lock2:
                        resultados_leitor.append(r)

                threads = [threading.Thread(target=_cad, args=(l,)) for l in ativos]
                for t in threads: t.start()
                for t in threads: t.join(timeout=40)

                tem_erro = any(r.get("erro") for r in resultados_leitor)

                job["resultados"].append({
                    "matricula": matricula,
                    "nome":      nome,
                    "tem_foto":  tem_foto,
                    "leitores":  resultados_leitor,
                    "erro":      tem_erro,
                })
                job["done"]     += 1
                job["ok"]       += 0 if tem_erro else 1
                job["com_erro"] += 1 if tem_erro else 0
                job["sem_foto"] += 0 if tem_foto else 1

            job["status"] = "done"

        except Exception as e:
            job["status"]      = "error"
            job["erro_geral"]  = str(e)

    threading.Thread(target=_run, daemon=True).start()
    return {"job_id": job_id}


@app.get("/importar-lote/{job_id}")
def status_importacao(job_id: str):
    """Retorna o progresso de um job de importação em lote."""
    job = importacao_jobs.get(job_id)
    if not job:
        raise HTTPException(404, "Job não encontrado")
    return job


# ──────────────────────────────────────────────────────
#  ROTAS — LOGS
# ──────────────────────────────────────────────────────

@app.get("/logs")
def get_logs(limit: int = 200, leitor_id: str = ""):
    with _lock:
        logs = list(access_logs)
    if leitor_id:
        logs = [l for l in logs if l["leitor_id"] == leitor_id]
    return logs[:limit]


def _buscar_logs_leitor_direto(leitor: dict, ts_inicio: int, ts_fim: int) -> list[dict]:
    """Consulta os access_logs diretamente no leitor, paginando até buscar tudo no intervalo."""
    ip       = leitor["ip"]
    lid      = leitor["id"]
    session  = get_session(lid, ip)
    eventos  = []
    offset   = 0
    PAGE     = 500

    while True:
        try:
            resp = requests.post(
                f"http://{ip}/load_objects.fcgi?session={session}",
                json={
                    "object": "access_logs",
                    "where": {"access_logs": {"time": {">=": ts_inicio, "<=": ts_fim}}},
                    "order_by": [{"access_logs": {"time": "asc"}}],
                    "limit": PAGE,
                    "offset": offset,
                },
                timeout=30,
            )
            if resp.status_code != 200:
                break
            data = resp.json()
            pagina = data.get("access_logs") or data.get("logs") or []
            if not pagina:
                break

            for raw in pagina:
                evt = normalizar_evento(raw, ip, session, leitor)
                if evt:
                    evt.pop("_dt", None)
                    eventos.append(evt)

            if len(pagina) < PAGE:
                break
            offset += PAGE
        except Exception as e:
            print(f"[DOWNLOAD] {leitor['nome']}: erro na página {offset} → {e}")
            break

    return eventos


@app.get("/logs/download")
def download_logs(
    leitor_id:    str = Query("", description="ID do leitor (vazio = todos)"),
    tipo:         str = Query("", description="'entry' ou 'exit' (vazio = todos)"),
    data_inicio:  str = Query(..., description="Data inicial YYYY-MM-DD"),
    data_fim:     str = Query(..., description="Data final YYYY-MM-DD"),
):
    try:
        dt_ini = datetime.strptime(data_inicio, "%Y-%m-%d").replace(hour=0,  minute=0,  second=0)
        dt_fim = datetime.strptime(data_fim,    "%Y-%m-%d").replace(hour=23, minute=59, second=59)
    except ValueError:
        raise HTTPException(400, "Datas inválidas. Use o formato YYYY-MM-DD.")

    ts_ini = int(dt_ini.timestamp())
    ts_fim = int(dt_fim.timestamp())

    alvo = [l for l in leitores if l.get("ativo", True)]
    if leitor_id:
        alvo = [l for l in alvo if l["id"] == leitor_id]
    if not alvo:
        raise HTTPException(404, "Nenhum leitor ativo encontrado.")

    # Consulta todos os leitores em paralelo
    todos: list[dict] = []
    erros: list[str]  = []
    lock_local = threading.Lock()

    def coletar(leitor):
        try:
            evts = _buscar_logs_leitor_direto(leitor, ts_ini, ts_fim)
            with lock_local:
                todos.extend(evts)
        except Exception as e:
            with lock_local:
                erros.append(f"{leitor['nome']}: {e}")

    threads = [threading.Thread(target=coletar, args=(l,)) for l in alvo]
    for t in threads: t.start()
    for t in threads: t.join(timeout=60)

    todos.sort(key=lambda x: x.get("timestamp", ""))

    if tipo in ("entry", "exit"):
        todos = [l for l in todos if l.get("tipo") == tipo]

    def formatar_data(ts: str) -> str:
        try:
            return datetime.fromisoformat(ts).strftime("%d/%m/%Y %H:%M:%S")
        except Exception:
            return ts

    buf = io.StringIO()
    buf.write("\ufeff")  # BOM UTF-8 para Excel reconhecer acentos
    writer = csv.writer(buf, delimiter=";")
    writer.writerow(["Data/Hora", "Nome", "Matrícula", "Tipo", "Leitor", "Local"])
    for l in todos:
        writer.writerow([
            formatar_data(l.get("timestamp", "")),
            l.get("nome", ""),
            l.get("matricula", ""),
            "Entrada" if l.get("tipo") == "entry" else "Saída",
            l.get("leitor_nome", ""),
            l.get("leitor_local", ""),
        ])
    buf.seek(0)

    filename = f"acessos_{data_inicio}_a_{data_fim}.csv"
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv; charset=utf-8-sig",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


# ──────────────────────────────────────────────────────
#  FRONTEND
# ──────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
def index():
    p = Path(__file__).parent / "index.html"
    if p.exists():
        return HTMLResponse(p.read_text(encoding="utf-8"))
    return HTMLResponse("<h2>Coloque o index.html na mesma pasta que server.py</h2>")


@app.get("/image.png")
def serve_image():
    """Serve a imagem PNG do logo"""
    p = Path(__file__).parent / "image.png"
    if p.exists():
        return FileResponse(p, media_type="image/png")
    # Retorna um PNG vazio de 1x1 pixel como fallback
    from PIL import Image
    img = Image.new('RGB', (1, 1), color='white')
    buf = io.BytesIO()
    img.save(buf, format='PNG')
    buf.seek(0)
    return FileResponse(buf, media_type="image/png")


# ──────────────────────────────────────────────────────
#  STARTUP
# ──────────────────────────────────────────────────────

@app.on_event("startup")
def startup():
    carregar_leitores()
    ativos = [l for l in leitores if l.get("ativo", True)]
    for leitor in ativos:
        iniciar_poll(leitor)
    print(f"[INIT] {len(ativos)} leitor(es) com polling ativo")


if __name__ == "__main__":
    print(f"\nServidor: http://localhost:{PORT}\n")
    uvicorn.run("server:app", host=HOST, port=PORT, reload=False)