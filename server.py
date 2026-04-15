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
import multiprocessing
from pathlib import Path

multiprocessing.freeze_support()  # necessário para PyInstaller no Windows

# Força UTF-8 no stdout/stderr para evitar erros com caracteres especiais no Windows
if sys.stdout and sys.stdout.encoding != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if sys.stderr and sys.stderr.encoding != "utf-8":
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")


def _base_path() -> Path:
    """Pasta do .exe (ou do script) — usada para dados mutáveis: json, fotos."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).parent
    return Path(__file__).parent

def _resource_path(filename: str) -> Path:
    """Pasta dos recursos estáticos embutidos pelo PyInstaller (_MEIPASS) ou do script."""
    if getattr(sys, "frozen", False):
        return Path(sys._MEIPASS) / filename
    return Path(__file__).parent / filename

import threading
import requests
import uuid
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
LEITORES_FILE   = str(_base_path() / "leitores.json")   # persistência dos leitores
PESSOAS_FILE    = str(_base_path() / "pessoas.json")     # persistência das pessoas
FOTOS_DIR       = _base_path() / "fotos"                 # fotos das pessoas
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
reenvio_jobs:   dict[str, dict] = {} # job_id -> estado do job de reenvio total
_ultimo_tipo: dict[str, str] = {}     # "{leitor_id}_{user_id}" -> último tipo registrado ("entry"/"exit")
_grupo_sempre_liberado: dict[str, int] = {}  # leitor_id -> ID do grupo "Sempre Liberado"
pessoas: list[dict]  = []             # pessoas cadastradas localmente
_pessoas_lock = threading.Lock()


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
#  PERSISTÊNCIA DE PESSOAS
# ──────────────────────────────────────────────────────

def salvar_pessoas():
    Path(PESSOAS_FILE).write_text(
        json.dumps(pessoas, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

def carregar_pessoas():
    global pessoas
    p = Path(PESSOAS_FILE)
    if p.exists():
        try:
            pessoas = json.loads(p.read_text(encoding="utf-8"))
            print(f"[INIT] {len(pessoas)} pessoa(s) carregada(s)")
        except Exception:
            pessoas = []

def upsert_pessoa(dados: dict, img_bytes: bytes | None = None):
    """Insere ou atualiza pessoa na lista local e salva a foto se fornecida."""
    global pessoas
    foto_key = dados.get("foto_key", "")
    with _pessoas_lock:
        idx = next((i for i, p in enumerate(pessoas) if p.get("foto_key") == foto_key), None)
        if idx is not None:
            pessoas[idx].update(dados)
            if img_bytes:
                pessoas[idx]["tem_foto"] = True
        else:
            dados.setdefault("tem_foto", img_bytes is not None)
            pessoas.append(dados)
        salvar_pessoas()
    if img_bytes and foto_key:
        FOTOS_DIR.mkdir(exist_ok=True)
        (FOTOS_DIR / f"{foto_key}.jpg").write_bytes(img_bytes)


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


def get_access_rule_id(ip: str, leitor_id: str, session: str) -> int:
    """Busca o ID da regra de acesso padrão do leitor. Cacheia o resultado."""
    if leitor_id in _grupo_sempre_liberado:
        return _grupo_sempre_liberado[leitor_id]
    try:
        # Verifica qual regra já está sendo usada pelos usuários cadastrados
        resp = requests.post(
            f"http://{ip}/load_objects.fcgi?session={session}",
            json={"object": "user_access_rules", "limit": 1},
            timeout=5
        )
        regras_usuario = resp.json().get("user_access_rules", [])
        if regras_usuario:
            _grupo_sempre_liberado[leitor_id] = regras_usuario[0]["access_rule_id"]
            return regras_usuario[0]["access_rule_id"]
        # fallback: primeira regra disponível
        resp2 = requests.post(
            f"http://{ip}/load_objects.fcgi?session={session}",
            json={"object": "access_rules", "limit": 1},
            timeout=5
        )
        regras = resp2.json().get("access_rules", [])
        if regras:
            _grupo_sempre_liberado[leitor_id] = regras[0]["id"]
            return regras[0]["id"]
    except Exception:
        pass
    return 1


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


@app.get("/debug/leitor/{lid}")
def debug_leitor(lid: str):
    """Endpoint temporário para inspecionar objetos do leitor (grupos, horários, portais)."""
    leitor = next((l for l in leitores if l["id"] == lid), None)
    if not leitor:
        raise HTTPException(404, "Leitor não encontrado")
    ip = leitor["ip"]
    session = get_session(lid, ip)
    resultado = {}
    for obj in ["time_zones", "portals", "access_groups", "group_accesses",
                "user_access_groups", "user_time_zones", "portal_users",
                "user_portals", "access_rules", "portal_access_rules",
                "user_access_rules", "access_levels", "user_access_levels"]:
        try:
            resp = requests.post(
                f"http://{ip}/load_objects.fcgi?session={session}",
                json={"object": obj},
                timeout=5
            )
            resultado[obj] = resp.json()
        except Exception as e:
            resultado[obj] = {"erro": str(e)}
    return resultado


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

        # Associa à regra de acesso padrão para evitar bloqueio por tabela de horário
        try:
            rule_id = get_access_rule_id(ip, leitor_id, session)
            requests.post(
                f"http://{ip}/create_objects.fcgi?session={session}",
                json={"object": "user_access_rules", "values": [{"user_id": user_id, "access_rule_id": rule_id}]},
                timeout=10
            )
        except Exception:
            pass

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

    # Salva pessoa localmente
    upsert_pessoa({
        "foto_key":   str(user_id),
        "user_id":    user_id,
        "matricula":  matricula,
        "nome":       nome,
        "tipo":       "aluno",
        "nascimento": nascimento,
        "ano":        ano,
        "turma":      turma,
        "turno":      turno,
    }, img_bytes)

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
#  ROTAS — CADASTRO DE FUNCIONÁRIO
# ──────────────────────────────────────────────────────

@app.post("/cadastrar-funcionario")
async def cadastrar_funcionario(
    cpf:   str = Form(...),
    nome:  str = Form(...),
    cargo: str = Form(""),
    foto: UploadFile = File(...),
):
    if not leitores:
        raise HTTPException(400, "Nenhum leitor cadastrado. Cadastre ao menos um leitor antes.")

    digitos = "".join(filter(str.isdigit, cpf))
    if len(digitos) != 11:
        raise HTTPException(400, "CPF inválido. Informe os 11 dígitos.")

    # Usa os 9 primeiros dígitos do CPF como ID do usuário no leitor
    # (os 2 últimos são só dígitos verificadores, não identificam a pessoa)
    # Isso garante que o ID caiba em 32 bits (máx ~999.999.999) e não colida
    # com matrículas de alunos, que são números pequenos (3-5 dígitos).
    user_id = int(digitos[:9])

    try:
        raw       = await foto.read()
        img_bytes = processar_imagem(raw)
    except Exception as e:
        raise HTTPException(400, f"Erro ao processar foto: {e}")

    # Salva pessoa localmente
    upsert_pessoa({
        "foto_key": "f" + str(user_id),
        "user_id":  user_id,
        "cpf":      cpf,
        "nome":     nome,
        "tipo":     "funcionario",
        "cargo":    cargo,
    }, img_bytes)

    ativos = [l for l in leitores if l.get("ativo", True)]
    resultados = []
    lock_res = threading.Lock()

    def cadastrar_thread(leitor):
        r = cadastrar_em_leitor(leitor["ip"], leitor["id"], user_id, nome, cpf, img_bytes)
        r["leitor_nome"] = leitor["nome"]
        with lock_res:
            resultados.append(r)

    threads = [threading.Thread(target=cadastrar_thread, args=(l,)) for l in ativos]
    for t in threads: t.start()
    for t in threads: t.join(timeout=40)

    return {
        "nome":    nome,
        "cpf":     cpf,
        "cargo":   cargo,
        "user_id": user_id,
        "leitores": resultados,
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

    def _normalizar_data(val) -> str:
        """Converte datas de qualquer formato para YYYY-MM-DD, ou retorna ''."""
        import re
        if not val or str(val).strip() in ("nan", "None", "NaT", ""):
            return ""
        val = str(val).strip()
        if re.match(r"^\d{4}-\d{2}-\d{2}$", val):
            return val
        m = re.match(r"^(\d{2})/(\d{2})/(\d{4})$", val)
        if m:
            return f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
        try:  # número serial do Excel (ex: "44927.0")
            serial = float(val)
            if serial > 1000:
                from datetime import timedelta, date as _date
                d = _date(1899, 12, 30) + timedelta(days=int(serial))
                return d.isoformat()
        except (ValueError, OverflowError):
            pass
        return ""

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

                # Salva pessoa localmente
                upsert_pessoa({
                    "foto_key":   str(user_id),
                    "user_id":    user_id,
                    "matricula":  matricula,
                    "nome":       nome,
                    "tipo":       "aluno",
                    "nascimento": _normalizar_data(row.get("nascimento", "")),
                    "ano":        str(row.get("ano") or ""),
                    "turma":      str(row.get("turma") or ""),
                    "turno":      str(row.get("turno") or ""),
                }, img_bytes)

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
#  ROTAS — PESSOAS
#  ATENÇÃO: rotas específicas devem vir ANTES de /{foto_key}
# ──────────────────────────────────────────────────────

@app.get("/pessoas")
def listar_pessoas():
    with _pessoas_lock:
        return list(pessoas)


@app.get("/pessoas/foto/{foto_key}")
def foto_pessoa(foto_key: str):
    p = FOTOS_DIR / f"{foto_key}.jpg"
    if p.exists():
        return FileResponse(p, media_type="image/jpeg")
    raise HTTPException(404, "Foto não encontrada")


@app.post("/pessoas/reenviar-todos")
def reenviar_todos():
    ativos = [l for l in leitores if l.get("ativo", True)]
    if not ativos:
        raise HTTPException(400, "Nenhum leitor ativo cadastrado.")
    with _pessoas_lock:
        total = len(pessoas)
    if total == 0:
        raise HTTPException(400, "Nenhuma pessoa cadastrada no sistema local.")

    job_id = str(uuid.uuid4())[:8]
    reenvio_jobs[job_id] = {
        "status":   "running",
        "total":    total,
        "done":     0,
        "ok":       0,
        "com_erro": 0,
    }

    def _run():
        job = reenvio_jobs[job_id]
        try:
            with _pessoas_lock:
                lista = list(pessoas)
            _ativos = [l for l in leitores if l.get("ativo", True)]
            for p in lista:
                user_id  = p.get("user_id")
                nome     = p.get("nome", "")
                ident    = p.get("matricula") or p.get("cpf", "")
                foto_key = p.get("foto_key", "")
                img_bytes = None
                if p.get("tem_foto") and foto_key:
                    fp = FOTOS_DIR / f"{foto_key}.jpg"
                    if fp.exists():
                        img_bytes = fp.read_bytes()

                resultados: list[dict] = []
                lock_r = threading.Lock()

                def _cad(leitor, _uid=user_id, _nome=nome, _ident=ident, _img=img_bytes):
                    r = cadastrar_em_leitor(leitor["ip"], leitor["id"], _uid, _nome, _ident, _img)
                    with lock_r:
                        resultados.append(r)

                threads = [threading.Thread(target=_cad, args=(l,)) for l in _ativos]
                for t in threads: t.start()
                for t in threads: t.join(timeout=40)

                tem_erro = any(r.get("erro") for r in resultados)
                job["done"]     += 1
                job["ok"]       += 0 if tem_erro else 1
                job["com_erro"] += 1 if tem_erro else 0

            job["status"] = "done"
        except Exception as e:
            job["status"]     = "error"
            job["erro_geral"] = str(e)

    threading.Thread(target=_run, daemon=True).start()
    return {"job_id": job_id, "total": total}


@app.get("/pessoas/reenviar-todos/{job_id}")
def status_reenvio(job_id: str):
    job = reenvio_jobs.get(job_id)
    if not job:
        raise HTTPException(404, "Job não encontrado")
    return job


@app.put("/pessoas/{foto_key}")
async def editar_pessoa(
    foto_key:   str,
    nome:       str = Form(...),
    nascimento: str = Form(""),
    ano:        str = Form(""),
    turma:      str = Form(""),
    turno:      str = Form(""),
    cargo:      str = Form(""),
    foto: UploadFile | None = File(None),
):
    with _pessoas_lock:
        pessoa = next((p for p in pessoas if p.get("foto_key") == foto_key), None)
    if not pessoa:
        raise HTTPException(404, "Pessoa não encontrada")

    # Processa nova foto ou reutiliza a existente
    img_bytes = None
    if foto and foto.filename:
        try:
            raw       = await foto.read()
            img_bytes = processar_imagem(raw)
        except Exception as e:
            raise HTTPException(400, f"Erro ao processar foto: {e}")
    elif pessoa.get("tem_foto"):
        foto_path = FOTOS_DIR / f"{foto_key}.jpg"
        if foto_path.exists():
            img_bytes = foto_path.read_bytes()

    user_id = pessoa["user_id"]
    ident   = pessoa.get("matricula") or pessoa.get("cpf", "")

    dados = dict(pessoa)
    dados["nome"] = nome
    if pessoa.get("tipo") == "aluno":
        dados.update({"nascimento": nascimento, "ano": ano, "turma": turma, "turno": turno})
    else:
        dados["cargo"] = cargo

    upsert_pessoa(dados, img_bytes if (foto and foto.filename) else None)

    ativos = [l for l in leitores if l.get("ativo", True)]
    resultados: list[dict] = []
    lock_res = threading.Lock()

    def _cad(leitor):
        r = cadastrar_em_leitor(leitor["ip"], leitor["id"], user_id, nome, ident, img_bytes)
        r["leitor_nome"] = leitor["nome"]
        with lock_res:
            resultados.append(r)

    threads = [threading.Thread(target=_cad, args=(l,)) for l in ativos]
    for t in threads: t.start()
    for t in threads: t.join(timeout=40)

    return {"nome": nome, "foto_key": foto_key, "leitores": resultados}




# ──────────────────────────────────────────────────────
#  FRONTEND
# ──────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
def index():
    p = _resource_path("index.html")
    if p.exists():
        return HTMLResponse(p.read_text(encoding="utf-8"))
    return HTMLResponse("<h2>Coloque o index.html na mesma pasta que o executável</h2>")


@app.get("/image.png")
def serve_image():
    """Serve a imagem PNG do logo"""
    p = _resource_path("image.png")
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
    carregar_pessoas()
    ativos = [l for l in leitores if l.get("ativo", True)]
    for leitor in ativos:
        iniciar_poll(leitor)
    print(f"[INIT] {len(ativos)} leitor(es) com polling ativo")


if __name__ == "__main__":
    print(f"\nServidor: http://localhost:{PORT}\n")
    uvicorn.run(app, host=HOST, port=PORT, reload=False)