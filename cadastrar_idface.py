"""
Script para cadastrar usuários com fotos no iDFace (Control iD)

Formato do Excel (sem cabeçalho):
  Coluna A → Matrícula  (ex: 000967)
  Coluna B → Nome       (ex: Anna Filipa Libório da Silva)
  Coluna C → Nascimento (ex: 12/06/2019)
  Coluna D → Ano        (ex: 1º Ano)
  Coluna E → Turma      (ex: 101)
  Coluna F → Turno      (ex: Matutino)

As fotos devem estar em uma pasta com o nome igual à matrícula:
  Exemplos aceitos: 000967.jpg  /  000967.jpeg  /  000967.png

Requisitos:
    pip install requests openpyxl pandas xlrd pillow

Uso:
    1. Preencha as variáveis de configuração abaixo
    2. Execute: python cadastrar_idface.py
"""

import os
import io
import time
import requests
import pandas as pd
from pathlib import Path
from PIL import Image

# ─────────────────────────────────────────────
#  CONFIGURAÇÕES — edite aqui antes de rodar
# ─────────────────────────────────────────────
IDFACE_IP      = "192.168.1.160"   # ← IP do seu iDFace
IDFACE_USUARIO = "admin"           # usuário da interface web
IDFACE_SENHA   = "admin"           # senha da interface web

EXCEL_PATH     = "alunos.xls"      # caminho do arquivo Excel (xls ou xlsx)
FOTOS_PASTA    = "fotos"           # pasta onde estão as fotos dos alunos

# Extensões de foto aceitas (em ordem de prioridade)
EXTENSOES_FOTO = [".jpg", ".jpeg", ".png"]

# Pausa entre cada cadastro (segundos)
PAUSA_SEGUNDOS = 0.3
# ─────────────────────────────────────────────


BASE_URL = f"http://{IDFACE_IP}"


def login():
    """Realiza login no iDFace e retorna o token de sessão."""
    url = f"{BASE_URL}/login.fcgi"
    resp = requests.post(url, json={"login": IDFACE_USUARIO, "password": IDFACE_SENHA}, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    token = data.get("session")
    if not token:
        raise RuntimeError(f"Login falhou. Resposta: {data}")
    print(f"✅ Login realizado com sucesso.")
    return token


def usuario_existe(session, user_id):
    """Verifica se o usuário já existe no equipamento."""
    url = f"{BASE_URL}/load_objects.fcgi?session={session}"
    payload = {
        "object": "users",
        "where": {"users": {"id": user_id}}
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        usuarios = data.get("users", [])
        return len(usuarios) > 0
    except Exception:
        return False


def criar_usuario(session, user_id, nome, matricula):
    """
    Cria um novo usuário no iDFace.
    Endpoint correto: POST /create_objects.fcgi
    """
    url = f"{BASE_URL}/create_objects.fcgi?session={session}"
    payload = {
        "object": "users",
        "values": [
            {
                "id": user_id,
                "name": nome,
                "registration": matricula
            }
        ]
    }
    resp = requests.post(url, json=payload, timeout=10)
    resp.raise_for_status()
    return resp.json()


def atualizar_usuario(session, user_id, nome, matricula):
    """
    Atualiza um usuário existente no iDFace.
    Endpoint: POST /modify_objects.fcgi
    """
    url = f"{BASE_URL}/modify_objects.fcgi?session={session}"
    payload = {
        "object": "users",
        "values": {"name": nome, "registration": matricula},
        "where": {"users": {"id": user_id}}
    }
    resp = requests.post(url, json=payload, timeout=10)
    resp.raise_for_status()
    return resp.json()


def criar_ou_atualizar_usuario(session, user_id, nome, matricula):
    """Tenta criar; se já existir (erro), atualiza."""
    try:
        resultado = criar_usuario(session, user_id, nome, matricula)
        return "criado", resultado
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 400:
            # Provavelmente já existe — tenta atualizar
            resultado = atualizar_usuario(session, user_id, nome, matricula)
            return "atualizado", resultado
        raise


def enviar_foto(session, user_id, foto_path):
    """Envia a foto do usuário para o iDFace via octet-stream, com pré-processamento."""

    # ── Pré-processamento da imagem ──────────────────────────────────
    try:
        with Image.open(foto_path) as img:
            # Converte para RGB (remove canal alpha se for PNG)
            if img.mode != "RGB":
                img = img.convert("RGB")

            # Redimensiona se muito grande (mantém proporção)
            MAX_LADO = 800
            if img.width > MAX_LADO or img.height > MAX_LADO:
                img.thumbnail((MAX_LADO, MAX_LADO), Image.LANCZOS)

            # Salva como JPEG em memória, ajustando qualidade até caber em 200KB
            qualidade = 85
            while qualidade >= 40:
                buffer = io.BytesIO()
                img.save(buffer, format="JPEG", quality=qualidade)
                imagem_bytes = buffer.getvalue()
                if len(imagem_bytes) <= 200 * 1024:  # 200 KB
                    break
                qualidade -= 10
            else:
                print(f"        ⚠️  Não foi possível comprimir a foto abaixo de 200KB. Pulando.")
                return False

    except Exception as e:
        print(f"        ⚠️  Erro ao processar imagem: {e}")
        return False

    tamanho_kb = len(imagem_bytes) / 1024
    print(f"        🖼️  Foto processada: {tamanho_kb:.0f} KB, qualidade JPEG {qualidade}")

    # ── Envio ────────────────────────────────────────────────────────
    timestamp = int(time.time())
    url = f"{BASE_URL}/user_set_image.fcgi?session={session}&user_id={user_id}&timestamp={timestamp}&match=0"

    resp = requests.post(
        url,
        data=imagem_bytes,
        headers={"Content-Type": "application/octet-stream"},
        timeout=30
    )

    # Tenta capturar resposta mesmo em erro 400
    if resp.status_code == 400:
        try:
            detalhe = resp.json()
        except Exception:
            detalhe = resp.text
        print(f"        ❌ iDFace rejeitou a foto (400): {detalhe}")
        return False

    resp.raise_for_status()
    data = resp.json()

    if "error" in data:
        codigo = data["error"].get("code", "?")
        msg    = data["error"].get("message", "erro desconhecido")
        print(f"        ⚠️  Erro facial (código {codigo}): {msg}")
        return False

    return True


def encontrar_foto(matricula):
    """Procura a foto pelo número da matrícula na pasta de fotos."""
    for ext in EXTENSOES_FOTO:
        p = Path(FOTOS_PASTA) / f"{matricula}{ext}"
        if p.exists():
            return p
        # Tenta sem zeros à esquerda (ex: 967)
        p2 = Path(FOTOS_PASTA) / f"{matricula.lstrip('0')}{ext}"
        if p2.exists():
            return p2
    return None


def main():
    # ── Verifica arquivos ──────────────────────────────────────────────
    if not os.path.exists(EXCEL_PATH):
        print(f"❌ Arquivo Excel não encontrado: {EXCEL_PATH}")
        print(f"   Verifique se o arquivo está na mesma pasta do script.")
        return
    if not os.path.isdir(FOTOS_PASTA):
        print(f"❌ Pasta de fotos não encontrada: {FOTOS_PASTA}")
        print(f"   Crie a pasta '{FOTOS_PASTA}' e coloque as fotos dentro.")
        return

    # ── Lê o Excel ────────────────────────────────────────────────────
    print(f"\n📄 Lendo arquivo: {EXCEL_PATH}")

    df = pd.read_excel(EXCEL_PATH, header=None, dtype=str)

    # Colunas conforme o Excel mostrado: A=matrícula, B=nome, C=nasc, D=ano, E=turma, F=turno
    colunas_base = ["matricula", "nome", "nascimento", "ano", "turma", "turno"]
    n_extra = len(df.columns) - len(colunas_base)
    extras = [f"extra_{i}" for i in range(n_extra)] if n_extra > 0 else []
    df.columns = colunas_base[:len(df.columns)] if len(df.columns) <= len(colunas_base) else colunas_base + extras

    df = df.dropna(subset=["matricula", "nome"])
    df["matricula"] = df["matricula"].str.strip()
    df["nome"]      = df["nome"].str.strip()

    print(f"   {len(df)} alunos encontrados.\n")

    # ── Login ─────────────────────────────────────────────────────────
    print(f"🔌 Conectando ao iDFace ({IDFACE_IP})...")
    try:
        session = login()
    except Exception as e:
        print(f"❌ Não foi possível conectar: {e}")
        return

    # ── Cadastro ──────────────────────────────────────────────────────
    ok_criados     = 0
    ok_atualizados = 0
    ok_fotos       = 0
    sem_foto       = []
    erros          = []

    print(f"\n👥 Cadastrando {len(df)} alunos...\n")

    for idx, row in df.iterrows():
        matricula = row["matricula"]
        nome      = row["nome"]
        turma     = row.get("turma", "")
        ano       = row.get("ano", "")

        # ID numérico: extrai só os dígitos da matrícula (ex: "000967" → 967)
        digitos = ''.join(filter(str.isdigit, matricula))
        if not digitos:
            print(f"  [{idx+1:>3}] ⚠️  Matrícula sem dígitos: '{matricula}', pulando.")
            continue
        user_id = int(digitos)

        print(f"  [{idx+1:>3}] {nome} | {matricula} | {ano} Turma {turma}")

        # 1) Cadastra ou atualiza usuário
        try:
            acao, _ = criar_ou_atualizar_usuario(session, user_id, nome, matricula)
            if acao == "criado":
                print(f"         ✅ Usuário criado (ID: {user_id})")
                ok_criados += 1
            else:
                print(f"         🔄 Usuário atualizado (ID: {user_id})")
                ok_atualizados += 1
        except Exception as e:
            msg = f"{nome} ({matricula}): {e}"
            print(f"         ❌ Erro: {e}")
            erros.append(f"USUÁRIO — {msg}")
            continue

        # 2) Envia foto
        foto = encontrar_foto(matricula)
        if foto is None:
            print(f"         ⚠️  Foto não encontrada ({matricula}.jpg)")
            sem_foto.append(f"{nome} ({matricula})")
        else:
            try:
                if enviar_foto(session, user_id, foto):
                    print(f"         📸 Foto enviada: {foto.name}")
                    ok_fotos += 1
            except Exception as e:
                msg = f"{nome} ({matricula}): {e}"
                print(f"         ❌ Erro na foto: {e}")
                erros.append(f"FOTO — {msg}")

        time.sleep(PAUSA_SEGUNDOS)

    # ── Resumo ────────────────────────────────────────────────────────
    print("\n" + "=" * 55)
    print("📊  RESUMO FINAL")
    print("=" * 55)
    print(f"  Total de alunos no Excel : {len(df)}")
    print(f"  Usuários criados         : {ok_criados}")
    print(f"  Usuários atualizados     : {ok_atualizados}")
    print(f"  Fotos enviadas           : {ok_fotos}")
    print(f"  Alunos sem foto          : {len(sem_foto)}")
    print(f"  Erros                    : {len(erros)}")

    if sem_foto:
        print(f"\n📷  Alunos sem foto (verifique a pasta '{FOTOS_PASTA}'):")
        for s in sem_foto:
            print(f"   • {s}")

    if erros:
        print(f"\n❌  Erros encontrados:")
        for e in erros:
            print(f"   • {e}")

    if not erros and not sem_foto:
        print("\n✅  Tudo cadastrado com sucesso!")

    print("=" * 55)


if __name__ == "__main__":
    main()
    