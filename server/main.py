"""
FileSend Relay Server v2.5
--------------------------
Servidor relay otimizado para plataformas de nuvem com suspensão automática (Render, Koyeb).
Utiliza FileResponse para entregas HTTP com Content-Length garantido, suporte a CORS,
e limpeza automática de arquivos de uso único.

A fila de mensagens de chat pendentes e os metadados dos arquivos (código, nome,
tamanho, expiração) são persistidos no Supabase (Postgres), porque o disco local
desses provedores é efêmero — some a cada redeploy, reinício ou "spin down" por
inatividade do plano free.

Os bytes dos arquivos em si ficam no Backblaze B2 (compatível com S3), em vez do
Supabase Storage, porque o plano free do Supabase Storage trava em 50MB por arquivo
e o B2 não tem esse teto (10GB grátis, sem exigir cartão de crédito).

Upload e download são feitos em streaming (sem carregar o arquivo inteiro na RAM),
para caber no limite de memória do plano free.
"""

import os
import json
import time
import base64
import shutil
import string
import secrets
import asyncio
import tempfile
import threading
import traceback
from pathlib import Path
from datetime import datetime, timedelta, timezone

import httpx
import boto3
from botocore.config import Config
from fastapi import FastAPI, UploadFile, File, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from starlette.background import BackgroundTask
from pydantic import BaseModel

STORAGE_DIR = Path(os.environ.get("STORAGE_DIR", "./storage"))
METADATA_FILE = STORAGE_DIR / "_metadata.json"
MAX_FILE_SIZE_MB = int(os.environ.get("MAX_FILE_SIZE_MB", "200"))
MAX_FILE_SIZE_BYTES = MAX_FILE_SIZE_MB * 1024 * 1024
EXPIRATION_HOURS = float(os.environ.get("EXPIRATION_HOURS", "168"))
DELETE_AFTER_DOWNLOAD = os.environ.get("DELETE_AFTER_DOWNLOAD", "true").lower() == "true"
CHUNK_SIZE = 1024 * 1024
CODE_LENGTH = 6
CODE_ALPHABET = "".join(c for c in (string.ascii_uppercase + string.digits) if c not in "0O1IL")

# ------------------------------------------------------------------
# Fila de mensagens de chat pendentes + metadados de arquivos —
# persistidos no Supabase (Postgres)
# ------------------------------------------------------------------
MESSAGE_QUEUE_HOURS = float(os.environ.get("MESSAGE_QUEUE_HOURS", "48"))
MESSAGE_QUEUE_MAX_PER_CHANNEL = int(os.environ.get("MESSAGE_QUEUE_MAX_PER_CHANNEL", "50"))

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").rstrip("/")
SUPABASE_SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "")
SUPABASE_TABLE = "pending_messages"
SUPABASE_ENABLED = bool(SUPABASE_URL and SUPABASE_SERVICE_KEY)
FILE_METADATA_TABLE = "file_metadata"

if not SUPABASE_ENABLED:
    print(
        "[AVISO] SUPABASE_URL / SUPABASE_SERVICE_KEY não configurados: a fila de mensagens "
        "pendentes vai funcionar só em memória e será perdida a cada reinício/sono do servidor, "
        "e o upload/download de arquivos não vai funcionar (metadados ficam no Supabase)."
    )

_http_client: httpx.AsyncClient | None = None


async def _get_http_client() -> httpx.AsyncClient:
    global _http_client
    if _http_client is None:
        _http_client = httpx.AsyncClient(timeout=15.0)
    return _http_client


def _supabase_headers(extra: dict | None = None) -> dict:
    headers = {
        "apikey": SUPABASE_SERVICE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
        "Content-Type": "application/json",
    }
    if extra:
        headers.update(extra)
    return headers


# ------------------------------------------------------------------
# Backblaze B2 (compatível com S3) — armazenamento dos bytes dos arquivos
# ------------------------------------------------------------------
B2_KEY_ID = os.environ.get("B2_KEY_ID", "")
B2_APPLICATION_KEY = os.environ.get("B2_APPLICATION_KEY", "")
B2_BUCKET_NAME = os.environ.get("B2_BUCKET_NAME", "")
B2_ENDPOINT = os.environ.get("B2_ENDPOINT", "").rstrip("/")  # ex: https://s3.us-west-004.backblazeb2.com
B2_ENABLED = bool(B2_KEY_ID and B2_APPLICATION_KEY and B2_BUCKET_NAME and B2_ENDPOINT)

if not B2_ENABLED:
    print(
        "[AVISO] Variáveis do Backblaze B2 (B2_KEY_ID / B2_APPLICATION_KEY / B2_BUCKET_NAME / "
        "B2_ENDPOINT) não configuradas: upload e download de arquivos não vão funcionar."
    )


def _b2_region_from_endpoint(endpoint: str) -> str:
    """Extrai a região do endpoint do B2, ex: 'https://s3.us-west-004.backblazeb2.com' -> 'us-west-004'."""
    host = endpoint.split("://", 1)[-1]
    parts = host.split(".")
    return parts[1] if len(parts) > 1 else "us-west-004"


_r2_client = None


def _get_r2_client():
    global _r2_client
    if _r2_client is None:
        _r2_client = boto3.client(
            "s3",
            endpoint_url=B2_ENDPOINT,
            aws_access_key_id=B2_KEY_ID,
            aws_secret_access_key=B2_APPLICATION_KEY,
            config=Config(signature_version="s3v4"),
            region_name=_b2_region_from_endpoint(B2_ENDPOINT) if B2_ENDPOINT else "us-west-004",
        )
    return _r2_client


async def _r2_upload_stream(path: str, fileobj, content_type: str = "application/octet-stream") -> None:
    """Envia o arquivo em blocos (multipart automático do boto3), sem carregar tudo na RAM."""
    client = _get_r2_client()

    def _put():
        client.upload_fileobj(
            fileobj,
            B2_BUCKET_NAME,
            path,
            ExtraArgs={"ContentType": content_type},
        )

    await asyncio.to_thread(_put)


async def _r2_download_to_file(path: str, dest: str) -> None:
    """Baixa o arquivo do B2 direto para um arquivo temporário no disco."""
    client = _get_r2_client()

    def _get():
        client.download_file(B2_BUCKET_NAME, path, dest)

    await asyncio.to_thread(_get)


async def _r2_delete(path: str) -> None:
    client = _get_r2_client()

    def _delete():
        client.delete_object(Bucket=B2_BUCKET_NAME, Key=path)

    try:
        await asyncio.to_thread(_delete)
    except Exception as exc:
        print(f"[b2] erro ao apagar {path}: {exc}")


# ------------------------------------------------------------------
# Helpers: tabela file_metadata no Supabase (Postgres)
# ------------------------------------------------------------------
async def _file_metadata_get(code: str) -> dict | None:
    client = await _get_http_client()
    resp = await client.get(
        f"{SUPABASE_URL}/rest/v1/{FILE_METADATA_TABLE}",
        headers=_supabase_headers(),
        params={"code": f"eq.{code}", "select": "*"},
    )
    resp.raise_for_status()
    rows = resp.json()
    return rows[0] if rows else None


async def _file_metadata_code_exists(code: str) -> bool:
    return await _file_metadata_get(code) is not None


async def _file_metadata_insert(row: dict) -> None:
    client = await _get_http_client()
    resp = await client.post(
        f"{SUPABASE_URL}/rest/v1/{FILE_METADATA_TABLE}",
        headers=_supabase_headers({"Prefer": "return=minimal"}),
        json=row,
    )
    resp.raise_for_status()


async def _file_metadata_delete(code: str) -> None:
    client = await _get_http_client()
    try:
        resp = await client.delete(
            f"{SUPABASE_URL}/rest/v1/{FILE_METADATA_TABLE}",
            headers=_supabase_headers(),
            params={"code": f"eq.{code}"},
        )
        if resp.status_code >= 400:
            print(f"[file_metadata] erro ao apagar {code}: {resp.status_code} {resp.text}")
    except Exception as exc:
        print(f"[file_metadata] erro ao apagar {code}: {exc}")


async def _file_metadata_purge_expired() -> None:
    """Remove do B2 e da tabela os arquivos cujo expires_at já passou."""
    client = await _get_http_client()
    now = datetime.now(timezone.utc).isoformat()
    try:
        resp = await client.get(
            f"{SUPABASE_URL}/rest/v1/{FILE_METADATA_TABLE}",
            headers=_supabase_headers(),
            params={"expires_at": f"lt.{now}", "select": "code,storage_path"},
        )
        resp.raise_for_status()
        rows = resp.json()
    except Exception as exc:
        print(f"[file_metadata] erro ao buscar expirados: {exc}")
        return

    for row in rows:
        await _r2_delete(row["storage_path"])
        await _file_metadata_delete(row["code"])


STORAGE_DIR.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="FileSend Relay", version="2.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

_lock = threading.Lock()


def _load_metadata() -> dict:
    if METADATA_FILE.exists():
        try:
            return json.loads(METADATA_FILE.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return {}
    return {}


def _save_metadata(data: dict) -> None:
    METADATA_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")


# ==================================================================
# GERENCIAMENTO DE GRUPOS (INSERIR AQUI)
# ==================================================================
GROUPS_FILE = STORAGE_DIR / "_groups.json"


def _load_groups() -> dict:
    if GROUPS_FILE.exists():
        try:
            return json.loads(GROUPS_FILE.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return {}
    return {}


def _save_groups(data: dict) -> None:
    GROUPS_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")


# Schema para criação de grupo
class CreateGroupRequest(BaseModel):
    group_name: str
    members: list[str]  # Ex: ["USER-AAAA", "USER-BBBB"]


# Endpoints HTTP para Grupos
@app.post("/groups")
def create_group(req: CreateGroupRequest):
    if not req.group_name.strip() or len(req.members) < 2:
        raise HTTPException(status_code=400, detail="Nome do grupo inválido ou menos de 2 membros.")

    with _lock:
        groups = _load_groups()
        group_id = "GROUP-" + secrets.token_hex(6).upper()
        # Gera uma chave simétrica aleatória de 32 bytes para o grupo (em Base64)
        group_key = base64.b64encode(os.urandom(32)).decode("ascii")

        normalized_members = list(set([m.strip().upper() for m in req.members]))

        groups[group_id] = {
            "group_id": group_id,
            "name": req.group_name.strip(),
            "key": group_key,
            "members": normalized_members,
            "created_at": datetime.now(timezone.utc).isoformat()
        }
        _save_groups(groups)
    return groups[group_id]


@app.get("/groups/{user_id}")
def get_user_groups(user_id: str):
    user_id = user_id.strip().upper()
    groups = _load_groups()
    user_groups = [
        {
            "group_id": g_id,
            "name": g_info["name"],
            "key": g_info["key"],
            "members": g_info["members"]
        }
        for g_id, g_info in groups.items()
        if user_id in g_info["members"]
    ]
    return user_groups
# ==================================================================


def _generate_code(existing: dict) -> str:
    while True:
        code = "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LENGTH))
        if code not in existing:
            return code


def _cleanup_loop():
    while True:
        try:
            with _lock:
                metadata = _load_metadata()
                now = datetime.now(timezone.utc)
                expired_codes = []
                for code, info in metadata.items():
                    expires_at = datetime.fromisoformat(info["expires_at"])
                    if expires_at.tzinfo is None:
                        expires_at = expires_at.replace(tzinfo=timezone.utc)
                    if expires_at < now:
                        expired_codes.append(code)
                for code in expired_codes:
                    _delete_file(code, metadata, save=False)
                if expired_codes:
                    _save_metadata(metadata)
        except Exception as exc:
            print(f"[cleanup] erro: {exc}")
        time.sleep(300)


def _delete_file(code: str, metadata: dict, save: bool = True) -> None:
    folder = STORAGE_DIR / code
    if folder.exists():
        shutil.rmtree(folder, ignore_errors=True)
    metadata.pop(code, None)
    if save:
        _save_metadata(metadata)


# NOTA: _cleanup_loop/_load_metadata/_save_metadata/_generate_code/_delete_file acima
# operavam sobre o disco local (STORAGE_DIR/_metadata.json) e não são mais usados pelos
# endpoints de arquivo (migrados para B2 + file_metadata no Supabase). Ficaram aqui sem
# uso ativo; podem ser removidos com calma no futuro.
threading.Thread(target=_cleanup_loop, daemon=True).start()


# ------------------------------------------------------------------
# Relay de Chat em Tempo Real (WebSocket) com fila de entrega pendente
# ------------------------------------------------------------------
class ChatConnectionManager:
    """
    Mantém as conexões WebSocket agrupadas por canal (channel_id).
    Cada canal representa uma conversa 1-a-1 ou um grupo (o channel_id é
    derivado no cliente a partir dos IDs envolvidos, ou é o próprio GROUP-ID).

    Se um destinatário não estiver conectado no momento do envio, a
    mensagem (já cifrada ponta-a-ponta pelo cliente — o servidor nunca
    vê o conteúdo em claro) fica guardada até que ele conecte. Cada
    cliente se identifica com uma mensagem {"type": "hello", "user_id": ...}
    logo após abrir a conexão.

    Cada mensagem pendente guarda "delivered_to": a lista de user_ids que já
    a receberam. Isso garante que, em grupos com 3+ membros, a mensagem só é
    removida da fila por expiração (MESSAGE_QUEUE_HOURS) ou limite de
    tamanho — nunca porque só um dos membros offline já reconectou — assim
    todo mundo que estava offline recebe a mensagem quando voltar.

    A fila é persistida na tabela `pending_messages` do Supabase (Postgres
    real, não efêmero), pois o disco local do Render/Koyeb é apagado a cada
    reinício, redeploy ou "spin down" por inatividade do plano free — testar
    isso foi o que mostrou que guardar a fila só em arquivo local não é
    confiável nessas plataformas.

    Se SUPABASE_URL/SUPABASE_SERVICE_KEY não estiverem configurados, cai de
    volta para uma fila em memória (não sobrevive a reinícios, mas o
    servidor continua funcionando normalmente enquanto o processo estiver de pé).
    """

    def __init__(self):
        self.channels: dict[str, list[WebSocket]] = {}
        self.connection_user: dict[WebSocket, str] = {}
        # Usado só quando o Supabase não está configurado (modo de fallback).
        self._memory_pending: dict[str, list[dict]] = {}
        self._ws_lock = asyncio.Lock()

    async def connect(self, channel_id: str, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self._ws_lock:
            self.channels.setdefault(channel_id, []).append(websocket)

    async def disconnect(self, channel_id: str, websocket: WebSocket) -> None:
        async with self._ws_lock:
            conns = self.channels.get(channel_id)
            if conns and websocket in conns:
                conns.remove(websocket)
            if conns is not None and not conns:
                self.channels.pop(channel_id, None)
            self.connection_user.pop(websocket, None)

    async def register_user(self, channel_id: str, websocket: WebSocket, user_id: str) -> None:
        """Associa a conexão a um user_id e entrega as mensagens pendentes
        que ainda não foram enviadas a esse usuário especificamente
        (nunca reenvia a própria mensagem de volta ao remetente, e nunca
        reenvia duas vezes para quem já recebeu — importante em grupos)."""
        async with self._ws_lock:
            self.connection_user[websocket] = user_id

        if SUPABASE_ENABLED:
            to_deliver = await self._supabase_fetch_and_mark_delivered(channel_id, user_id)
        else:
            to_deliver = self._memory_fetch_and_mark_delivered(channel_id, user_id)

        for payload in to_deliver:
            try:
                await websocket.send_text(payload)
            except Exception:
                pass

    async def broadcast_or_queue(self, channel_id: str, message: str, sender: WebSocket) -> None:
        """Entrega a mensagem a quem estiver conectado no canal (exceto o
        remetente), marcando cada um como já recebido. Se sobrar alguém do
        canal que não estava conectado (ou a entrega falhar), a mensagem
        também é guardada na fila para ser entregue quando essa pessoa
        conectar — sem duplicar para quem já recebeu ao vivo."""
        async with self._ws_lock:
            conns = list(self.channels.get(channel_id, []))
            sender_id = self.connection_user.get(sender, "desconhecido")
            others = [(c, self.connection_user.get(c)) for c in conns if c is not sender]

        delivered_to_live = []
        for conn, uid in others:
            try:
                await conn.send_text(message)
                if uid:
                    delivered_to_live.append(uid)
            except Exception:
                pass

        # Só considera "totalmente entregue" (sem precisar de fila) quando
        # havia pelo menos um outro participante conectado no canal e a
        # entrega chegou em todos eles.
        if others and len(delivered_to_live) == len(others):
            return

        if SUPABASE_ENABLED:
            await self._supabase_enqueue(channel_id, sender_id, message, delivered_to_live)
        else:
            self._memory_enqueue(channel_id, sender_id, message, delivered_to_live)

    async def purge_expired(self) -> None:
        """Remove mensagens pendentes mais antigas que MESSAGE_QUEUE_HOURS."""
        if SUPABASE_ENABLED:
            await self._supabase_purge_expired()
        else:
            self._memory_purge_expired()

    # ----------------------------------------------------------------
    # Backend: Supabase (persistente)
    # ----------------------------------------------------------------
    async def _supabase_fetch_and_mark_delivered(self, channel_id: str, user_id: str) -> list[str]:
        client = await _get_http_client()
        to_deliver: list[str] = []
        try:
            resp = await client.get(
                f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}",
                headers=_supabase_headers(),
                params={
                    "channel_id": f"eq.{channel_id}",
                    "sender_id": f"neq.{user_id}",
                    "order": "queued_at.asc",
                    "select": "id,payload,delivered_to",
                },
            )
            resp.raise_for_status()
            rows = resp.json()
        except Exception as exc:
            print(f"[supabase] erro ao buscar mensagens pendentes: {exc}")
            return to_deliver

        for row in rows:
            delivered_to = row.get("delivered_to") or []
            if user_id in delivered_to:
                continue
            to_deliver.append(row["payload"])
            try:
                await client.patch(
                    f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}",
                    headers=_supabase_headers({"Prefer": "return=minimal"}),
                    params={"id": f"eq.{row['id']}"},
                    json={"delivered_to": delivered_to + [user_id]},
                )
            except Exception as exc:
                print(f"[supabase] erro ao marcar mensagem {row.get('id')} como entregue: {exc}")

        return to_deliver

    async def _supabase_enqueue(self, channel_id: str, sender_id: str, message: str, delivered_to_live: list[str]) -> None:
        client = await _get_http_client()
        try:
            await client.post(
                f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}",
                headers=_supabase_headers({"Prefer": "return=minimal"}),
                json={
                    "channel_id": channel_id,
                    "sender_id": sender_id,
                    "payload": message,
                    "delivered_to": delivered_to_live,
                },
            )
        except Exception as exc:
            print(f"[supabase] erro ao enfileirar mensagem: {exc}")
            return

        await self._supabase_enforce_channel_limit(client, channel_id)

    async def _supabase_enforce_channel_limit(self, client: httpx.AsyncClient, channel_id: str) -> None:
        try:
            resp = await client.get(
                f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}",
                headers=_supabase_headers(),
                params={
                    "channel_id": f"eq.{channel_id}",
                    "order": "queued_at.asc",
                    "select": "id",
                },
            )
            resp.raise_for_status()
            rows = resp.json()
            excedente = len(rows) - MESSAGE_QUEUE_MAX_PER_CHANNEL
            if excedente > 0:
                ids_antigos = ",".join(str(r["id"]) for r in rows[:excedente])
                await client.delete(
                    f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}",
                    headers=_supabase_headers(),
                    params={"id": f"in.({ids_antigos})"},
                )
        except Exception as exc:
            print(f"[supabase] erro ao aplicar limite de fila do canal {channel_id}: {exc}")

    async def _supabase_purge_expired(self) -> None:
        cutoff = datetime.now(timezone.utc) - timedelta(hours=MESSAGE_QUEUE_HOURS)
        client = await _get_http_client()
        try:
            await client.delete(
                f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}",
                headers=_supabase_headers(),
                params={"queued_at": f"lt.{cutoff.isoformat()}"},
            )
        except Exception as exc:
            print(f"[supabase] erro ao expurgar mensagens antigas: {exc}")

    # ----------------------------------------------------------------
    # Backend: memória (fallback quando o Supabase não está configurado)
    # ----------------------------------------------------------------
    def _memory_fetch_and_mark_delivered(self, channel_id: str, user_id: str) -> list[str]:
        queued = self._memory_pending.get(channel_id, [])
        to_deliver = []
        for msg in queued:
            if msg.get("sender_id") == user_id:
                continue
            delivered_to = msg.setdefault("delivered_to", [])
            if user_id in delivered_to:
                continue
            delivered_to.append(user_id)
            to_deliver.append(msg["payload"])
        return to_deliver

    def _memory_enqueue(self, channel_id: str, sender_id: str, message: str, delivered_to_live: list[str]) -> None:
        queue = self._memory_pending.setdefault(channel_id, [])
        queue.append({
            "sender_id": sender_id,
            "payload": message,
            "queued_at": datetime.now(timezone.utc).isoformat(),
            "delivered_to": delivered_to_live,
        })
        if len(queue) > MESSAGE_QUEUE_MAX_PER_CHANNEL:
            del queue[: len(queue) - MESSAGE_QUEUE_MAX_PER_CHANNEL]

    def _memory_purge_expired(self) -> None:
        now = datetime.now(timezone.utc)
        for channel_id in list(self._memory_pending.keys()):
            fresh = []
            for msg in self._memory_pending[channel_id]:
                queued_at = datetime.fromisoformat(msg["queued_at"])
                if queued_at.tzinfo is None:
                    queued_at = queued_at.replace(tzinfo=timezone.utc)
                if now - queued_at < timedelta(hours=MESSAGE_QUEUE_HOURS):
                    fresh.append(msg)
            if fresh:
                self._memory_pending[channel_id] = fresh
            else:
                self._memory_pending.pop(channel_id, None)


chat_manager = ChatConnectionManager()


@app.on_event("startup")
async def _start_chat_queue_cleanup():
    async def loop():
        while True:
            await asyncio.sleep(300)
            try:
                await chat_manager.purge_expired()
            except Exception as exc:
                print(f"[chat cleanup] erro: {exc}")
            try:
                if SUPABASE_ENABLED and B2_ENABLED:
                    await _file_metadata_purge_expired()
            except Exception as exc:
                print(f"[file cleanup] erro: {exc}")

    asyncio.create_task(loop())


@app.on_event("shutdown")
async def _close_http_client():
    global _http_client
    if _http_client is not None:
        await _http_client.aclose()
        _http_client = None


@app.websocket("/ws/{channel_id}")
async def chat_websocket(websocket: WebSocket, channel_id: str):
    await chat_manager.connect(channel_id, websocket)
    try:
        while True:
            data = await websocket.receive_text()

            try:
                parsed = json.loads(data)
            except json.JSONDecodeError:
                parsed = None

            if isinstance(parsed, dict) and parsed.get("type") == "hello":
                user_id = str(parsed.get("user_id", "")).strip().upper()
                if user_id:
                    await chat_manager.register_user(channel_id, websocket, user_id)
                continue

            await chat_manager.broadcast_or_queue(channel_id, data, sender=websocket)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        print(f"[ws:{channel_id}] erro: {exc}")
    finally:
        await chat_manager.disconnect(channel_id, websocket)


class UploadResponse(BaseModel):
    code: str
    filename: str
    size: int
    expires_at: str


class FileInfoResponse(BaseModel):
    filename: str
    size: int
    uploaded_at: str
    expires_at: str


@app.get("/health")
def health():
    return {"status": "ok", "time": datetime.now(timezone.utc).isoformat()}


@app.post("/upload", response_model=UploadResponse)
async def upload_file(file: UploadFile = File(...)):
    if not SUPABASE_ENABLED:
        raise HTTPException(status_code=500, detail="Supabase não configurado no servidor")
    if not B2_ENABLED:
        raise HTTPException(status_code=500, detail="Backblaze B2 não configurado no servidor")

    # Mede o tamanho sem carregar o arquivo na memória
    file.file.seek(0, os.SEEK_END)
    size = file.file.tell()
    file.file.seek(0)

    if size > MAX_FILE_SIZE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"Arquivo excede o limite de {MAX_FILE_SIZE_MB}MB",
        )

    # Gera um código de 6 caracteres verificando colisão contra a tabela file_metadata
    code = None
    for _ in range(10):
        candidate = "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LENGTH))
        if not await _file_metadata_code_exists(candidate):
            code = candidate
            break
    if code is None:
        raise HTTPException(status_code=500, detail="Falha ao gerar código único, tente novamente")

    storage_path = f"{code}/{file.filename}"

    try:
        await _r2_upload_stream(storage_path, file.file)
    except Exception as exc:
        print(f"[upload] falha ao enviar para o B2 (code={code}): {exc}")
        traceback.print_exc()
        raise HTTPException(status_code=500, detail=f"Falha no upload: {exc}")

    now = datetime.now(timezone.utc)
    expires_at = now + timedelta(hours=EXPIRATION_HOURS)

    try:
        await _file_metadata_insert({
            "code": code,
            "filename": file.filename,
            "size": size,
            "storage_path": storage_path,
            "uploaded_at": now.isoformat(),
            "expires_at": expires_at.isoformat(),
        })
    except Exception as exc:
        print(f"[upload] falha ao gravar file_metadata (code={code}): {exc}")
        traceback.print_exc()
        # Reverte o upload no B2 já que o registro não foi criado
        await _r2_delete(storage_path)
        raise HTTPException(status_code=500, detail=f"Falha ao registrar upload: {exc}")

    return UploadResponse(
        code=code, filename=file.filename, size=size, expires_at=expires_at.isoformat()
    )


@app.get("/files/{code}", response_model=FileInfoResponse)
async def file_info(code: str):
    code = code.upper().strip()
    info = await _file_metadata_get(code)
    if not info:
        raise HTTPException(status_code=404, detail="Código não encontrado ou expirado")
    return FileInfoResponse(
        filename=info["filename"],
        size=info["size"],
        uploaded_at=info["uploaded_at"],
        expires_at=info["expires_at"],
    )


@app.get("/download/{code}")
async def download_file(code: str):
    code = code.upper().strip()
    info = await _file_metadata_get(code)
    if not info:
        raise HTTPException(status_code=404, detail="Código não encontrado ou expirado")

    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".dl")
    tmp.close()

    try:
        await _r2_download_to_file(info["storage_path"], tmp.name)
    except Exception as exc:
        print(f"[download] erro ao buscar arquivo no B2 (code={code}): {exc}")
        try:
            os.remove(tmp.name)
        except OSError:
            pass
        raise HTTPException(status_code=404, detail="Arquivo não encontrado no servidor")

    async def cleanup_after_download():
        # Remove sempre o arquivo temporário local
        try:
            os.remove(tmp.name)
        except OSError:
            pass
        # Remove do B2 e da tabela só se a flag estiver ligada
        if DELETE_AFTER_DOWNLOAD:
            await _r2_delete(info["storage_path"])
            await _file_metadata_delete(code)

    return FileResponse(
        path=tmp.name,
        filename=info["filename"],
        media_type="application/octet-stream",
        background=BackgroundTask(cleanup_after_download),
    )


@app.delete("/files/{code}")
async def delete_file(code: str):
    code = code.upper().strip()
    info = await _file_metadata_get(code)
    if not info:
        raise HTTPException(status_code=404, detail="Código não encontrado")
    await _r2_delete(info["storage_path"])
    await _file_metadata_delete(code)
    return {"status": "deleted", "code": code}


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
