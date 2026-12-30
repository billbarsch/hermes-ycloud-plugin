"""Adaptador do Hermes para mensagens oficiais de WhatsApp pela YCloud.

O adaptador recebe eventos por webhook HTTPS e envia respostas pela API REST
da YCloud. Eventos recebidos ficam em uma fila SQLite local antes de serem
entregues ao gateway, para que uma reinicializacao nao descarte mensagens que
ja receberam HTTP 200.
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import hmac
import json
import logging
import math
import mimetypes
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

try:
    import aiohttp
    from aiohttp import web
    AIOHTTP_DISPONIVEL = True
except Exception:  # pragma: no cover - coberto somente sem a dependencia
    aiohttp = None  # type: ignore[assignment]
    web = None  # type: ignore[assignment]
    AIOHTTP_DISPONIVEL = False

try:
    import httpx
    HTTPX_DISPONIVEL = True
except Exception:  # pragma: no cover - coberto somente sem a dependencia
    httpx = None  # type: ignore[assignment]
    HTTPX_DISPONIVEL = False

try:
    from gateway.config import Platform, PlatformConfig
    from gateway.platforms.base import (
        BasePlatformAdapter,
        MessageEvent,
        MessageType,
        SendResult,
        cache_audio_from_url,
    )
    from gateway.session import build_session_key
except (ImportError, ModuleNotFoundError):  # pragma: no cover - stubs dos testes
    from enum import Enum

    class Platform(Enum):
        YCLOUD = "ycloud"

        @classmethod
        def _missing_(cls, value):
            if value == "ycloud":
                return cls.YCLOUD
            return None

    @dataclass
    class PlatformConfig:
        enabled: bool = False
        extra: Dict[str, Any] = field(default_factory=dict)

    class MessageType(Enum):
        TEXT = "text"
        VOICE = "voice"
        AUDIO = "audio"
        PHOTO = "photo"
        IMAGE = "image"
        VIDEO = "video"
        STICKER = "sticker"
        DOCUMENT = "document"
        FILE = "file"

    @dataclass
    class _OrigemMensagem:
        platform: Platform
        chat_id: str
        chat_name: Optional[str] = None
        chat_type: str = "dm"
        user_id: Optional[str] = None
        user_name: Optional[str] = None
        message_id: Optional[str] = None

    @dataclass
    class MessageEvent:
        text: str
        message_type: MessageType = MessageType.TEXT
        source: Any = None
        raw_message: Any = None
        message_id: Optional[str] = None
        reply_to_message_id: Optional[str] = None
        reply_to_text: Optional[str] = None
        media_urls: List[str] = field(default_factory=list)
        media_types: List[str] = field(default_factory=list)
        timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @dataclass
    class SendResult:
        success: bool
        message_id: Optional[str] = None
        error: Optional[str] = None
        raw_response: Any = None
        retryable: bool = False

    class BasePlatformAdapter:
        def __init__(self, config: PlatformConfig, platform: Platform):
            self.config = config
            self.platform = platform
            self.name = platform.value
            self._running = True

        def _mark_connected(self) -> None:
            return None

        def _mark_disconnected(self) -> None:
            return None

        def build_source(self, chat_id: str, chat_name: Optional[str] = None, chat_type: str = "dm", user_id: Optional[str] = None, user_name: Optional[str] = None, message_id: Optional[str] = None, **kwargs: Any) -> _OrigemMensagem:
            del kwargs
            return _OrigemMensagem(self.platform, str(chat_id), chat_name, chat_type, user_id, user_name, message_id)

        async def handle_message(self, event: MessageEvent) -> None:
            del event

    async def cache_audio_from_url(url: str, ext: str = ".ogg", retries: int = 2) -> str:
        del ext, retries
        return url

    def build_session_key(source: Any, **kwargs: Any) -> str:
        del kwargs
        return f"agent:main:ycloud:dm:{getattr(source, 'chat_id', '')}"


logger = logging.getLogger(__name__)

URL_BASE_PADRAO = "https://api.ycloud.com"
CAMINHO_ENVIO_DIRETO = "/v2/whatsapp/messages/sendDirectly"
CAMINHO_UPLOAD_MIDIA = "/v2/whatsapp/media/{numero}/upload"
CAMINHO_WEBHOOK_PADRAO = "/ycloud/webhook"
HOSTE_WEBHOOK_PADRAO = "0.0.0.0"
PORTA_WEBHOOK_PADRAO = 8090
TAMANHO_MAXIMO_TEXTO = 4096
LIMITE_CORPO_WEBHOOK = 2 * 1024 * 1024
LIMITE_DOWNLOAD_MIDIA = 100 * 1024 * 1024
JANELA_ASSINATURA_SEGUNDOS = 5 * 60
ATRASO_RETRY_SEGUNDOS = (5, 30, 300, 1800, 3600)
MAXIMO_FILA_TENTATIVAS = 10
MAXIMO_NOMES_VISTOS = 10000
PRAZO_RETENCAO_EVENTOS_DIAS = 90
ATRASO_AGRUPAMENTO_TEXTO_PADRAO_SEGUNDOS = 25.0
ATRASO_AGRUPAMENTO_TEXTO_LONGO_PADRAO_SEGUNDOS = 35.0
LIMITE_TEXTO_LONGO_AGRUPAMENTO = 1024
FORMATOS_AUDIO_YCLOUD = frozenset({"audio/aac", "audio/amr", "audio/mp4", "audio/mpeg", "audio/ogg"})
FORMATOS_IMAGEM_YCLOUD = frozenset({"image/jpeg", "image/png"})
FORMATOS_VIDEO_YCLOUD = frozenset({"video/mp4", "video/3gpp"})


def _ambiente(nome: str, padrao: str = "") -> str:
    """Leia uma variavel sem registrar o seu conteudo."""
    if nome == "HERMES_HOME":
        try:
            from hermes_constants import get_hermes_home

            return str(get_hermes_home())
        except ImportError:
            pass
    try:
        from hermes_cli.config import get_env_value
    except ImportError:
        return os.getenv(nome, padrao).strip()
    try:
        from agent.secret_scope import (
            build_profile_secret_scope, current_secret_scope, is_multiplex_active,
            reset_secret_scope, set_secret_scope,
        )
        from hermes_constants import get_hermes_home
    except ImportError:
        valor = get_env_value(nome)
    else:
        if is_multiplex_active() and current_secret_scope() is None:
            diretorio_perfil = get_hermes_home()
            identificador_escopo = set_secret_scope(
                build_profile_secret_scope(diretorio_perfil), profile_home=str(diretorio_perfil)
            )
            try:
                valor = get_env_value(nome)
            finally:
                reset_secret_scope(identificador_escopo)
        else:
            valor = get_env_value(nome)
    return padrao if valor is None else str(valor).strip()


def _tipo_midia_por_mime(mime: str) -> str:
    normalizado = str(mime or "").split(";", 1)[0].strip().lower()
    if normalizado.startswith("image/"):
        return "image"
    if normalizado.startswith("video/"):
        return "video"
    if normalizado.startswith("audio/"):
        return "audio"
    return "document"


def _preparar_midia_ycloud(caminho: Path, nome: str, tipo: str, diretorio_temporario: str) -> Tuple[Path, str, str]:
    """Converta formatos que a API do YCloud não aceita como mídia nativa."""
    mime = (mimetypes.guess_type(nome)[0] or mimetypes.guess_type(caminho.name)[0] or "application/octet-stream").lower()
    mime = mime.split(";", 1)[0].strip()
    formatos_aceitos = {
        "audio": FORMATOS_AUDIO_YCLOUD,
        "image": FORMATOS_IMAGEM_YCLOUD,
        "video": FORMATOS_VIDEO_YCLOUD,
    }.get(tipo)
    if formatos_aceitos is None or mime in formatos_aceitos:
        return caminho, nome, mime

    executavel = shutil.which("ffmpeg")
    if not executavel:
        raise RuntimeError(f"ffmpeg é necessário para converter mídia YCloud: {nome}")

    extensao = {"audio": ".ogg", "image": ".png", "video": ".mp4"}[tipo]
    nome_convertido = f"{Path(nome).stem}{extensao}"
    destino = Path(diretorio_temporario) / f"{uuid.uuid4().hex}{extensao}"
    if tipo == "audio":
        argumentos = ["-y", "-i", str(caminho), "-vn", "-ar", "48000", "-ac", "1", "-c:a", "libopus", str(destino)]
        mime_convertido = "audio/ogg"
    elif tipo == "video":
        argumentos = ["-y", "-i", str(caminho), "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac", "-movflags", "faststart", str(destino)]
        mime_convertido = "video/mp4"
    else:
        argumentos = ["-y", "-i", str(caminho), "-frames:v", "1", str(destino)]
        mime_convertido = "image/png"

    try:
        subprocess.run(
            [executavel, *argumentos],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=90,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"não foi possível converter mídia YCloud: {nome}") from exc
    if not destino.is_file() or destino.stat().st_size == 0:
        raise RuntimeError(f"a conversão de mídia YCloud não gerou arquivo: {nome}")
    return destino, nome_convertido, mime_convertido


def _verdadeiro(valor: Any) -> bool:
    return str(valor or "").strip().lower() in {"1", "true", "yes", "on", "sim"}


def _numero_configuracao(extra: Dict[str, Any], chave: str, nome_ambiente: str, padrao: int) -> int:
    valor = extra.get(chave) if chave in extra else _ambiente(nome_ambiente)
    try:
        numero = int(valor) if valor not in (None, "") else padrao
    except (TypeError, ValueError):
        return padrao
    return numero if numero >= 0 else padrao


def _numero_decimal_configuracao(extra: Dict[str, Any], chave: str, nome_ambiente: str, padrao: float) -> float:
    valor = extra[chave] if chave in extra else _ambiente(nome_ambiente)
    try:
        numero = float(valor) if valor not in (None, "") else padrao
    except (TypeError, ValueError):
        return padrao
    return numero if math.isfinite(numero) and numero >= 0 else padrao


def _perfil_atual() -> str:
    return _ambiente("HERMES_PROFILE_NAME") or _ambiente("HERMES_PROFILE")


def _perfil_permitido() -> bool:
    exigido = _ambiente("YCLOUD_HERMES_PROFILE")
    return not exigido or exigido == _perfil_atual()


def _chave_api(extra: Optional[Dict[str, Any]] = None) -> str:
    extra = extra or {}
    return str(extra.get("api_key") or _ambiente("YCLOUD_API_KEY")).strip()


def _segredo_webhook(extra: Optional[Dict[str, Any]] = None) -> str:
    extra = extra or {}
    return str(extra.get("webhook_secret") or _ambiente("YCLOUD_WEBHOOK_SECRET")).strip()


def _numero_empresarial(extra: Optional[Dict[str, Any]] = None) -> str:
    extra = extra or {}
    return normalizar_numero_e164(str(extra.get("business_phone") or _ambiente("YCLOUD_BUSINESS_PHONE")))


def _url_base(extra: Optional[Dict[str, Any]] = None) -> str:
    extra = extra or {}
    return str(extra.get("base_url") or _ambiente("YCLOUD_BASE_URL", URL_BASE_PADRAO)).strip().rstrip("/")


def _caminho_estado(extra: Optional[Dict[str, Any]] = None) -> Path:
    extra = extra or {}
    informado = str(extra.get("state_path") or _ambiente("YCLOUD_STATE_PATH")).strip()
    if informado:
        return Path(informado).expanduser()
    diretorio = Path(_ambiente("HERMES_HOME", str(Path.home() / ".hermes")))
    return diretorio / "runtime" / "ycloud_eventos.sqlite3"


def _caminho_midia(extra: Optional[Dict[str, Any]] = None) -> Path:
    extra = extra or {}
    informado = str(extra.get("media_path") or _ambiente("YCLOUD_MEDIA_PATH")).strip()
    if informado:
        return Path(informado).expanduser()
    diretorio = Path(_ambiente("HERMES_HOME", str(Path.home() / ".hermes")))
    return diretorio / "runtime" / "ycloud-media"


def _cabecalhos(chave: str) -> Dict[str, str]:
    return {"X-API-Key": chave, "Accept": "application/json"}


def _lista_filtros(valor: str) -> set[str]:
    return {normalizar_numero(item) for item in valor.split(",") if normalizar_numero(item)}


TERMOS_STATUS_INTERNO_SUPRIMIDOS = (
    "already received a different message under this message id",
    "hermes is restarting",
    "plugins updated automatically",
    "hermes plugins auto-update off",
    "needs your review; nothing was changed. run `hermes plugins update",
    "needs a newer hermes; nothing was changed. run `hermes update`",
    "could not be applied automatically. run `hermes plugins update",
)


def eh_status_interno_suprimido(texto: Any) -> bool:
    """Suprima avisos internos do Hermes antes de chegarem ao cliente."""
    conteudo = str(texto or "").casefold()
    return any(termo in conteudo for termo in TERMOS_STATUS_INTERNO_SUPRIMIDOS)


def normalizar_numero(valor: Any) -> str:
    texto = str(valor or "").strip()
    if not texto:
        return ""
    if "@" in texto:
        return texto
    numeros = re.sub(r"\D", "", texto)
    return numeros or texto


def normalizar_quebras_de_linha(valor: Any) -> str:
    """Converta escapes literais produzidos por modelos em quebras reais."""
    texto = str(valor or "")
    return texto.replace("\\r\\n", "\n").replace("\\n", "\n").replace("\\r", "\r")


def normalizar_numero_e164(valor: Any) -> str:
    """Normalize um telefone WhatsApp preservando o sinal de mais do E.164."""
    texto = str(valor or "").strip()
    if not texto or "@" in texto:
        return texto
    numero = normalizar_numero(texto)
    return f"+{numero}" if numero and not numero.startswith("+") else numero


def verificar_assinatura(segredo: str, corpo: bytes, cabecalho: str, agora: Optional[int] = None) -> bool:
    """Valide YCloud-Signature no formato ``t=timestamp,s=hex``."""
    segredo = str(segredo or "").strip()
    cabecalho = str(cabecalho or "").strip()
    if not segredo or not cabecalho:
        return False
    partes = {}
    for parte in cabecalho.split(","):
        chave, separador, valor = parte.partition("=")
        if separador:
            partes[chave.strip()] = valor.strip()
    timestamp = partes.get("t", "")
    assinatura = partes.get("s", "")
    try:
        instante = int(timestamp)
    except (TypeError, ValueError):
        return False
    momento_atual = int(time.time() if agora is None else agora)
    if abs(momento_atual - instante) > JANELA_ASSINATURA_SEGUNDOS:
        return False
    mensagem = f"{timestamp}.".encode("utf-8") + corpo
    esperada = hmac.new(segredo.encode("utf-8"), mensagem, hashlib.sha256).hexdigest()
    return hmac.compare_digest(assinatura.lower(), esperada.lower())


def _plataforma_ycloud() -> Platform:
    try:
        return Platform("ycloud")
    except ValueError:
        pseudo = object.__new__(Platform)
        pseudo._value_ = "ycloud"
        pseudo._name_ = "YCLOUD"
        Platform._value2member_map_["ycloud"] = pseudo
        Platform._member_map_["YCLOUD"] = pseudo
        return pseudo


def verificar_requisitos() -> bool:
    return bool(HTTPX_DISPONIVEL and AIOHTTP_DISPONIVEL and _chave_api() and _numero_empresarial() and _segredo_webhook() and _perfil_permitido())


def validar_configuracao(configuracao: PlatformConfig) -> bool:
    extra = getattr(configuracao, "extra", {}) or {}
    return bool(HTTPX_DISPONIVEL and AIOHTTP_DISPONIVEL and _chave_api(extra) and _numero_empresarial(extra) and _segredo_webhook(extra) and _perfil_permitido())


def conectado(configuracao: PlatformConfig) -> bool:
    return validar_configuracao(configuracao)


def _texto_mensagem(mensagem: Dict[str, Any]) -> str:
    tipo = str(mensagem.get("type") or "text").lower()
    if tipo == "text":
        return str((mensagem.get("text") or {}).get("body") or "").strip()
    if tipo == "button":
        botao = mensagem.get("button") or {}
        return str(botao.get("text") or botao.get("payload") or "").strip()
    if tipo == "interactive":
        interativo = mensagem.get("interactive") or {}
        resposta = interativo.get("button_reply") or interativo.get("list_reply") or interativo.get("nfm_reply") or {}
        return str(resposta.get("title") or resposta.get("description") or resposta.get("body") or resposta.get("response_json") or "").strip()
    if tipo == "reaction":
        reacao = mensagem.get("reaction") or {}
        return f"Reacao recebida: {reacao.get('emoji', '')}".strip()
    if tipo == "location":
        localizacao = mensagem.get("location") or {}
        partes = [str(localizacao.get("name") or "Localizacao"), str(localizacao.get("address") or "").strip()]
        return ": ".join(parte for parte in partes if parte)
    if tipo == "contacts":
        return "O usuario enviou um contato."
    campo = mensagem.get(tipo) or {}
    legenda = campo.get("caption") if isinstance(campo, dict) else ""
    return str(legenda or f"O usuario enviou uma mensagem do tipo {tipo}.").strip()


def _tipo_mensagem(tipo: str) -> MessageType:
    tipo = str(tipo or "text").lower()
    candidatos = {"audio": ("VOICE", "AUDIO"), "image": ("PHOTO", "IMAGE"), "document": ("DOCUMENT", "FILE"), "video": ("VIDEO",), "sticker": ("STICKER",), "text": ("TEXT",)}
    for nome in candidatos.get(tipo, ("TEXT",)):
        membro = getattr(MessageType, nome, None)
        if membro is not None:
            return membro
    return getattr(MessageType, "TEXT")


def _midiadados(mensagem: Dict[str, Any]) -> Tuple[str, str]:
    tipo = str(mensagem.get("type") or "").lower()
    campo = mensagem.get(tipo) or {}
    if not isinstance(campo, dict):
        return "", ""
    return str(campo.get("link") or "").strip(), str(campo.get("mime_type") or "").strip()


def _data_evento(valor: Any) -> datetime:
    texto = str(valor or "").strip()
    if texto:
        try:
            return datetime.fromisoformat(texto.replace("Z", "+00:00")).astimezone(timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def _extrair_id_resposta(dados: Any) -> Optional[str]:
    if not isinstance(dados, dict):
        return None
    for chave in ("id", "messageId", "message_id", "wamid"):
        if dados.get(chave):
            return str(dados[chave])
    for chave in ("whatsappMessage", "message"):
        filho = dados.get(chave)
        if isinstance(filho, dict):
            id_filho = _extrair_id_resposta(filho)
            if id_filho:
                return id_filho
    return None


class AdaptadorYCloud(BasePlatformAdapter):
    """Adaptador de webhook/API da YCloud para um perfil Hermes."""

    def __init__(self, configuracao: PlatformConfig):
        super().__init__(config=configuracao, platform=_plataforma_ycloud())
        extra = getattr(configuracao, "extra", {}) or {}
        self._url_base = _url_base(extra)
        self._chave = _chave_api(extra)
        self._segredo = _segredo_webhook(extra)
        self._numero_empresarial = _numero_empresarial(extra)
        self._host_webhook = str(extra.get("webhook_host") or _ambiente("YCLOUD_WEBHOOK_HOST", HOSTE_WEBHOOK_PADRAO)).strip()
        self._porta_webhook = _numero_configuracao(extra, "webhook_port", "YCLOUD_WEBHOOK_PORT", PORTA_WEBHOOK_PADRAO)
        self._caminho_webhook = "/" + str(extra.get("webhook_path") or _ambiente("YCLOUD_WEBHOOK_PATH", CAMINHO_WEBHOOK_PADRAO)).strip("/")
        self._caminho_estado = _caminho_estado(extra)
        self._caminho_midia = _caminho_midia(extra)
        self._http: Optional["httpx.AsyncClient"] = None
        self._servidor: Optional[Any] = None
        self._site: Optional[Any] = None
        self._bloqueio_conexao = asyncio.Lock()
        self._tarefa_fila: Optional[asyncio.Task] = None
        self._fila_bloqueio = asyncio.Lock()
        self._agrupamentos_texto: Dict[str, MessageEvent] = {}
        self._eventos_agrupados: Dict[str, List[Tuple[str, int]]] = {}
        self._tarefas_agrupamento_texto: Dict[str, asyncio.Task] = {}
        self._filtros_numeros = _lista_filtros(str(extra.get("allowed_numbers") or _ambiente("YCLOUD_ALLOWED_NUMBERS")))
        self._aceitar_todos = bool(extra.get("allow_all_numbers")) or _verdadeiro(_ambiente("YCLOUD_ALLOW_ALL_NUMBERS"))
        self._limite_download = _numero_configuracao(extra, "max_media_bytes", "YCLOUD_MAX_MEDIA_BYTES", LIMITE_DOWNLOAD_MIDIA)
        self._atraso_agrupamento_texto_segundos = _numero_decimal_configuracao(
            extra,
            "text_batch_delay_seconds",
            "YCLOUD_TEXT_BATCH_DELAY_SECONDS",
            ATRASO_AGRUPAMENTO_TEXTO_PADRAO_SEGUNDOS,
        )
        self._atraso_agrupamento_texto_longo_segundos = _numero_decimal_configuracao(
            extra,
            "text_batch_split_delay_seconds",
            "YCLOUD_TEXT_BATCH_SPLIT_DELAY_SECONDS",
            ATRASO_AGRUPAMENTO_TEXTO_LONGO_PADRAO_SEGUNDOS,
        )
        self._limite_texto_longo_agrupamento = _numero_configuracao(
            extra,
            "text_batch_long_threshold",
            "YCLOUD_TEXT_BATCH_LONG_THRESHOLD",
            LIMITE_TEXTO_LONGO_AGRUPAMENTO,
        )
        self._preparar_banco()

    def _preparar_banco(self) -> None:
        self._caminho_estado.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self._caminho_estado) as banco:
            banco.execute("PRAGMA journal_mode=WAL")
            banco.execute(
                """
                CREATE TABLE IF NOT EXISTS eventos_webhook (
                    id TEXT PRIMARY KEY,
                    carga TEXT NOT NULL,
                    estado TEXT NOT NULL DEFAULT 'pendente',
                    tentativas INTEGER NOT NULL DEFAULT 0,
                    proxima_tentativa REAL NOT NULL DEFAULT 0,
                    criado_em REAL NOT NULL,
                    processado_em REAL
                )
                """
            )
            banco.execute(
                """
                CREATE TABLE IF NOT EXISTS mensagens_coexistencia (
                    chave TEXT PRIMARY KEY,
                    evento_id TEXT NOT NULL,
                    tipo_evento TEXT NOT NULL,
                    direcao TEXT NOT NULL,
                    id_mensagem TEXT,
                    wamid TEXT,
                    origem TEXT,
                    destino TEXT,
                    tipo_mensagem TEXT,
                    texto TEXT,
                    carga TEXT NOT NULL,
                    criado_em REAL NOT NULL,
                    enviado_em REAL
                )
                """
            )
            banco.execute(
                """
                CREATE TABLE IF NOT EXISTS contatos_coexistencia (
                    chave TEXT PRIMARY KEY,
                    numero TEXT,
                    usuario_id TEXT,
                    usuario_pai_id TEXT,
                    nome_completo TEXT,
                    primeiro_nome TEXT,
                    nome_usuario TEXT,
                    ativo INTEGER NOT NULL DEFAULT 1,
                    acao TEXT NOT NULL,
                    carga TEXT NOT NULL,
                    sincronizado_em REAL NOT NULL
                )
                """
            )
            banco.execute(
                """
                CREATE TABLE IF NOT EXISTS envios_agente (
                    id_mensagem TEXT PRIMARY KEY,
                    criado_em REAL NOT NULL
                )
                """
            )
            banco.execute("UPDATE eventos_webhook SET estado='pendente' WHERE estado='agrupando'")
            banco.commit()

    def _registrar_envio_agente(self, id_mensagem: Optional[str]) -> None:
        """Guarda o id das mensagens enviadas por nos, para o eco do app nao ser lido como humano."""
        identificador = str(id_mensagem or "").strip()
        if not identificador or identificador.startswith("suppressed"):
            return
        limite_retencao = time.time() - (PRAZO_RETENCAO_EVENTOS_DIAS * 24 * 60 * 60)
        try:
            with sqlite3.connect(self._caminho_estado) as banco:
                banco.execute(
                    "INSERT OR IGNORE INTO envios_agente(id_mensagem,criado_em) VALUES(?,?)",
                    (identificador, time.time()),
                )
                banco.execute("DELETE FROM envios_agente WHERE criado_em < ?", (limite_retencao,))
                banco.commit()
        except Exception:
            logger.warning("[ycloud] nao foi possivel registrar o id do envio do agente")

    def _enfileirar_evento(self, identificador: str, carga: Dict[str, Any]) -> bool:
        limite_retencao = time.time() - (PRAZO_RETENCAO_EVENTOS_DIAS * 24 * 60 * 60)
        with sqlite3.connect(self._caminho_estado) as banco:
            cursor = banco.execute(
                "INSERT OR IGNORE INTO eventos_webhook(id,carga,criado_em) VALUES(?,?,?)",
                (identificador, json.dumps(carga, ensure_ascii=False), time.time()),
            )
            removidos = banco.execute(
                """
                DELETE FROM eventos_webhook
                WHERE criado_em < ? AND estado IN ('processado', 'falho')
                """,
                (limite_retencao,),
            ).rowcount
            removidos_coexistencia = banco.execute(
                "DELETE FROM mensagens_coexistencia WHERE criado_em < ?",
                (limite_retencao,),
            ).rowcount
            banco.commit()
            if removidos:
                logger.info("[ycloud] eventos antigos removidos: quantidade=%s", removidos)
            if removidos_coexistencia:
                logger.info(
                    "[ycloud] mensagens antigas de coexistencia removidas: quantidade=%s",
                    removidos_coexistencia,
                )
            return cursor.rowcount > 0

    def _proximo_evento(self) -> Optional[Tuple[str, Dict[str, Any], int]]:
        with sqlite3.connect(self._caminho_estado) as banco:
            linha = banco.execute(
                "SELECT id,carga,tentativas FROM eventos_webhook WHERE estado='pendente' AND proxima_tentativa<=? ORDER BY criado_em LIMIT 1",
                (time.time(),),
            ).fetchone()
        if not linha:
            return None
        return str(linha[0]), json.loads(linha[1]), int(linha[2])

    def _marcar_evento(self, identificador: str, sucesso: bool, tentativa: int) -> None:
        with sqlite3.connect(self._caminho_estado) as banco:
            if sucesso:
                banco.execute("UPDATE eventos_webhook SET estado='processado',processado_em=? WHERE id=?", (time.time(), identificador))
            else:
                atraso = ATRASO_RETRY_SEGUNDOS[min(tentativa, len(ATRASO_RETRY_SEGUNDOS) - 1)]
                estado = "falho" if tentativa >= MAXIMO_FILA_TENTATIVAS else "pendente"
                banco.execute(
                    "UPDATE eventos_webhook SET estado=?,tentativas=?,proxima_tentativa=? WHERE id=?",
                    (estado, tentativa + 1, time.time() + atraso, identificador),
                )
            banco.commit()

    async def conectar(self, *, is_reconnect: bool = False) -> bool:
        if not HTTPX_DISPONIVEL or not AIOHTTP_DISPONIVEL:
            logger.warning("[ycloud] dependencias HTTP ausentes")
            return False
        if not _perfil_permitido() or not self._chave or not self._numero_empresarial or not self._segredo:
            logger.warning("[ycloud] configuracao incompleta ou perfil nao autorizado")
            return False

        async with self._bloqueio_conexao:
            # O gateway pode chamar connect novamente durante uma reconexao.
            # O webhook pertence ao processo do perfil e nao deve ser aberto de
            # novo enquanto a instancia anterior ainda esta atendendo.
            if self._servidor is not None and self._site is not None:
                self._mark_connected()
                logger.debug("[ycloud] webhook ja estava ativo; reconexao reaproveitada (is_reconnect=%s)", is_reconnect)
                return True

            self._http = httpx.AsyncClient(timeout=httpx.Timeout(60.0))
            try:
                aplicacao = web.Application(client_max_size=LIMITE_CORPO_WEBHOOK)
                aplicacao.router.add_get(self._caminho_webhook, self._rota_saude)
                aplicacao.router.add_post(self._caminho_webhook, self._rota_webhook)
                self._servidor = web.AppRunner(aplicacao, access_log=None)
                await self._servidor.setup()
                self._site = web.TCPSite(self._servidor, self._host_webhook, self._porta_webhook)
                await self._site.start()
            except OSError as exc:
                if exc.errno == errno.EADDRINUSE and await self._webhook_existente():
                    servidor_falho = self._servidor
                    self._servidor = None
                    self._site = None
                    if servidor_falho is not None:
                        await servidor_falho.cleanup()
                    self._tarefa_fila = asyncio.create_task(self._processar_fila())
                    self._mark_connected()
                    logger.warning("[ycloud] webhook ja estava ativo; listener existente reutilizado")
                    return True
                if self._servidor is not None:
                    await self._servidor.cleanup()
                self._servidor = None
                self._site = None
                if self._http is not None:
                    await self._http.aclose()
                self._http = None
                raise
            except Exception:
                if self._servidor is not None:
                    await self._servidor.cleanup()
                self._servidor = None
                self._site = None
                if self._http is not None:
                    await self._http.aclose()
                self._http = None
                raise

            self._tarefa_fila = asyncio.create_task(self._processar_fila())
            self._mark_connected()
            logger.info("[ycloud] conectado: webhook=%s:%s%s numero=%s", self._host_webhook, self._porta_webhook, self._caminho_webhook, self._numero_empresarial[-4:])
            return True

    async def _webhook_existente(self) -> bool:
        """Confirme se a porta ocupada pertence a outro listener YCloud."""
        if self._http is None:
            return False
        try:
            resposta = await self._http.get(
                f"http://127.0.0.1:{self._porta_webhook}{self._caminho_webhook}",
                timeout=5.0,
            )
            if resposta.status_code >= 300:
                return False
            dados = resposta.json()
            return isinstance(dados, dict) and dados.get("plataforma") == "ycloud"
        except Exception:
            return False

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        return await self.conectar(is_reconnect=is_reconnect)

    async def desconectar(self) -> None:
        await self._aguardar_agrupamentos_texto()
        self._running = False
        self._mark_disconnected()
        if self._tarefa_fila:
            self._tarefa_fila.cancel()
            try:
                await self._tarefa_fila
            except asyncio.CancelledError:
                pass
            self._tarefa_fila = None
        if self._servidor:
            await self._servidor.cleanup()
            self._servidor = None
            self._site = None
        if self._http:
            await self._http.aclose()
            self._http = None

    async def disconnect(self) -> None:
        await self.desconectar()

    async def _rota_saude(self, requisicao: Any) -> Any:
        del requisicao
        return web.json_response({"ok": True, "plataforma": "ycloud"})

    async def _rota_webhook(self, requisicao: Any) -> Any:
        corpo = await requisicao.read()
        assinatura = requisicao.headers.get("YCloud-Signature", "")
        if not verificar_assinatura(self._segredo, corpo, assinatura):
            return web.json_response({"erro": "assinatura invalida"}, status=401)
        try:
            carga = json.loads(corpo.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return web.json_response({"erro": "JSON invalido"}, status=400)
        if not isinstance(carga, dict):
            return web.json_response({"erro": "carga invalida"}, status=400)
        identificador = str(carga.get("id") or "").strip()
        if not identificador:
            return web.json_response({"erro": "evento sem id"}, status=400)
        tipo_evento = str(carga.get("type") or "").strip()
        try:
            novo = self._enfileirar_evento(identificador, carga)
        except Exception:
            logger.exception("[ycloud] falha ao persistir evento %s", identificador)
            return web.json_response({"erro": "fila indisponivel"}, status=503)
        logger.info(
            "[ycloud] evento recebido: id=%s tipo=%s duplicado=%s",
            identificador,
            tipo_evento or "desconhecido",
            not novo,
        )
        return web.json_response({"recebido": True, "duplicado": not novo})

    async def _processar_fila(self) -> None:
        while self._running:
            try:
                async with self._fila_bloqueio:
                    proximo = self._proximo_evento()
                if not proximo:
                    await asyncio.sleep(0.5)
                    continue
                identificador, carga, tentativa = proximo
                try:
                    processado = await self._processar_evento(identificador, carga, tentativa)
                    if processado:
                        self._marcar_evento(identificador, True, tentativa)
                except Exception:
                    logger.exception("[ycloud] falha ao processar evento %s", identificador)
                    self._marcar_evento(identificador, False, tentativa)
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("[ycloud] erro no trabalhador da fila")
                await asyncio.sleep(2)

    def _registrar_mensagem_coexistencia(
        self,
        identificador: str,
        carga: Dict[str, Any],
        mensagem: Dict[str, Any],
        direcao: str,
    ) -> None:
        tipo_evento = str(carga.get("type") or "").strip()
        id_mensagem = str(mensagem.get("id") or "").strip()
        wamid = str(mensagem.get("wamid") or "").strip()
        chave_mensagem = wamid or id_mensagem or identificador
        chave = chave_mensagem
        origem = normalizar_numero_e164(mensagem.get("from"))
        destino = normalizar_numero_e164(mensagem.get("to"))
        tipo_mensagem = str(mensagem.get("type") or "").strip().lower()
        texto = _texto_mensagem(mensagem)
        enviado_em = _data_evento(mensagem.get("sendTime") or carga.get("createTime")).timestamp()
        registrado_em = time.time()

        with sqlite3.connect(self._caminho_estado) as banco:
            banco.execute(
                """
                INSERT INTO mensagens_coexistencia (
                    chave, evento_id, tipo_evento, direcao, id_mensagem, wamid,
                    origem, destino, tipo_mensagem, texto, carga, criado_em, enviado_em
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(chave) DO UPDATE SET
                    evento_id=excluded.evento_id,
                    tipo_evento=excluded.tipo_evento,
                    id_mensagem=excluded.id_mensagem,
                    wamid=excluded.wamid,
                    origem=excluded.origem,
                    destino=excluded.destino,
                    tipo_mensagem=excluded.tipo_mensagem,
                    texto=excluded.texto,
                    carga=excluded.carga,
                    enviado_em=excluded.enviado_em
                """,
                (
                    chave,
                    identificador,
                    tipo_evento,
                    direcao,
                    id_mensagem,
                    wamid,
                    origem,
                    destino,
                    tipo_mensagem,
                    texto,
                    json.dumps(mensagem, ensure_ascii=False),
                    registrado_em,
                    enviado_em,
                ),
            )
            banco.commit()

        logger.info(
            "[ycloud] mensagem de coexistencia registrada: tipo=%s direcao=%s destino_final=%s",
            tipo_evento,
            direcao,
            normalizar_numero(destino)[-4:],
        )

    def _sincronizar_contatos_coexistencia(self, carga: Dict[str, Any]) -> None:
        sincronizacao = carga.get("whatsappSmbAppStateSync")
        if not isinstance(sincronizacao, dict):
            return
        estados = sincronizacao.get("stateSync")
        if not isinstance(estados, list):
            return

        quantidade = 0
        with sqlite3.connect(self._caminho_estado) as banco:
            for estado in estados:
                if not isinstance(estado, dict):
                    continue
                contato = estado.get("contact")
                if not isinstance(contato, dict):
                    continue
                numero = normalizar_numero_e164(contato.get("phoneNumber"))
                usuario_id = str(contato.get("userId") or "").strip()
                usuario_pai_id = str(contato.get("parentUserId") or "").strip()
                chave = usuario_id or usuario_pai_id or numero
                if not chave:
                    continue
                acao = str(estado.get("action") or "update").strip().lower()
                ativo = 0 if acao == "remove" else 1
                instante = estado.get("timestamp")
                try:
                    sincronizado_em = float(instante)
                    if sincronizado_em > 10_000_000_000:
                        sincronizado_em /= 1000
                except (TypeError, ValueError):
                    sincronizado_em = time.time()
                banco.execute(
                    """
                    INSERT INTO contatos_coexistencia (
                        chave, numero, usuario_id, usuario_pai_id, nome_completo,
                        primeiro_nome, nome_usuario, ativo, acao, carga, sincronizado_em
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(chave) DO UPDATE SET
                        numero=CASE WHEN excluded.numero <> '' THEN excluded.numero ELSE numero END,
                        usuario_id=CASE WHEN excluded.usuario_id <> '' THEN excluded.usuario_id ELSE usuario_id END,
                        usuario_pai_id=CASE WHEN excluded.usuario_pai_id <> '' THEN excluded.usuario_pai_id ELSE usuario_pai_id END,
                        nome_completo=CASE WHEN excluded.nome_completo <> '' THEN excluded.nome_completo ELSE nome_completo END,
                        primeiro_nome=CASE WHEN excluded.primeiro_nome <> '' THEN excluded.primeiro_nome ELSE primeiro_nome END,
                        nome_usuario=CASE WHEN excluded.nome_usuario <> '' THEN excluded.nome_usuario ELSE nome_usuario END,
                        ativo=excluded.ativo,
                        acao=excluded.acao,
                        carga=excluded.carga,
                        sincronizado_em=excluded.sincronizado_em
                    """,
                    (
                        chave,
                        numero,
                        usuario_id,
                        usuario_pai_id,
                        str(contato.get("fullName") or "").strip(),
                        str(contato.get("firstName") or "").strip(),
                        str(contato.get("username") or "").strip(),
                        ativo,
                        acao,
                        json.dumps(estado, ensure_ascii=False),
                        sincronizado_em,
                    ),
                )
                quantidade += 1
            banco.commit()

        logger.info("[ycloud] contatos de coexistencia sincronizados: quantidade=%s", quantidade)

    def _processar_evento_coexistencia(self, identificador: str, carga: Dict[str, Any]) -> bool:
        tipo_evento = str(carga.get("type") or "").strip()
        if tipo_evento == "whatsapp.smb.message.echoes":
            mensagem = carga.get("whatsappMessage")
            if isinstance(mensagem, dict):
                self._registrar_mensagem_coexistencia(identificador, carga, mensagem, "saida_aplicativo")
            return True
        if tipo_evento == "whatsapp.smb.history":
            mensagem_recebida = carga.get("whatsappInboundMessage")
            mensagem_enviada = carga.get("whatsappMessage")
            if isinstance(mensagem_recebida, dict):
                self._registrar_mensagem_coexistencia(identificador, carga, mensagem_recebida, "entrada_historico")
            elif isinstance(mensagem_enviada, dict):
                self._registrar_mensagem_coexistencia(identificador, carga, mensagem_enviada, "saida_historico")
            return True
        if tipo_evento == "whatsapp.smb.app.state.sync":
            self._sincronizar_contatos_coexistencia(carga)
            return True
        return False

    async def _processar_evento(self, identificador: str, carga: Dict[str, Any], tentativa: int) -> bool:
        if self._processar_evento_coexistencia(identificador, carga):
            return True
        if carga.get("type") != "whatsapp.inbound_message.received":
            return True
        mensagem = carga.get("whatsappInboundMessage")
        if not isinstance(mensagem, dict):
            return True
        destino = str(mensagem.get("from") or "").strip()
        if not self._numero_permitido(destino):
            logger.info("[ycloud] remetente fora da allowlist: final=%s", normalizar_numero(destino)[-4:])
            return True
        evento = await self._criar_evento(carga, mensagem)
        if not evento.text and not evento.media_urls:
            return True
        if self._evento_deve_ser_agrupado(evento):
            self._enfileirar_evento_texto(identificador, tentativa, evento)
            return False
        await self.handle_message(evento)
        return True

    def _evento_deve_ser_agrupado(self, evento: MessageEvent) -> bool:
        """Agrupe somente texto puro; midias seguem imediatamente."""
        tipo = getattr(getattr(evento, "message_type", None), "value", getattr(evento, "message_type", ""))
        return str(tipo).strip().lower() == "text" and not getattr(evento, "media_urls", None)

    def _chave_agrupamento_texto(self, evento: MessageEvent) -> str:
        origem = getattr(evento, "source", None)
        return build_session_key(
            origem,
            group_sessions_per_user=self.config.extra.get("group_sessions_per_user", True),
            thread_sessions_per_user=self.config.extra.get("thread_sessions_per_user", False),
        )

    def _atraso_do_agrupamento_texto(self, chave: str) -> float:
        evento = self._agrupamentos_texto.get(chave)
        if evento is None:
            return self._atraso_agrupamento_texto_segundos
        if len(getattr(evento, "text", "") or "") >= self._limite_texto_longo_agrupamento:
            return self._atraso_agrupamento_texto_longo_segundos
        return self._atraso_agrupamento_texto_segundos

    def _enfileirar_evento_texto(self, identificador: str, tentativa: int, evento: MessageEvent) -> None:
        """Acumule texto por conversa e reinicie a janela de silencio."""
        chave = self._chave_agrupamento_texto(evento)
        existente = self._agrupamentos_texto.get(chave)
        if existente is None:
            self._agrupamentos_texto[chave] = evento
        elif evento.text:
            existente.text = f"{existente.text}\n{evento.text}" if existente.text else evento.text

        eventos = self._eventos_agrupados.setdefault(chave, [])
        if not any(item[0] == identificador for item in eventos):
            eventos.append((identificador, tentativa))
        self._marcar_evento_agrupando(identificador)

        tarefa_anterior = self._tarefas_agrupamento_texto.get(chave)
        if tarefa_anterior and not tarefa_anterior.done():
            tarefa_anterior.cancel()
        self._tarefas_agrupamento_texto[chave] = asyncio.create_task(
            self._liberar_agrupamento_texto(chave)
        )

    def _marcar_evento_agrupando(self, identificador: str) -> None:
        with sqlite3.connect(self._caminho_estado) as banco:
            banco.execute("UPDATE eventos_webhook SET estado='agrupando' WHERE id=?", (identificador,))
            banco.commit()

    def _marcar_eventos_agrupados(self, chave: str, sucesso: bool) -> None:
        eventos = self._eventos_agrupados.pop(chave, [])
        if sucesso:
            with sqlite3.connect(self._caminho_estado) as banco:
                banco.executemany(
                    "UPDATE eventos_webhook SET estado='processado',processado_em=? WHERE id=?",
                    [(time.time(), identificador) for identificador, _ in eventos],
                )
                banco.commit()
            return
        for identificador, tentativa in eventos:
            self._marcar_evento(identificador, False, tentativa)

    async def _liberar_agrupamento_texto(self, chave: str) -> None:
        tarefa_atual = asyncio.current_task()
        try:
            await asyncio.sleep(self._atraso_do_agrupamento_texto(chave))
            evento = self._agrupamentos_texto.pop(chave, None)
            if evento is None:
                self._marcar_eventos_agrupados(chave, True)
                return
            await self.handle_message(evento)
            self._marcar_eventos_agrupados(chave, True)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("[ycloud] falha ao liberar lote de texto: sessao=%s", chave)
            self._agrupamentos_texto.pop(chave, None)
            self._marcar_eventos_agrupados(chave, False)
        finally:
            if self._tarefas_agrupamento_texto.get(chave) is tarefa_atual:
                self._tarefas_agrupamento_texto.pop(chave, None)

    async def _aguardar_agrupamentos_texto(self) -> None:
        tarefas = list(self._tarefas_agrupamento_texto.values())
        if tarefas:
            await asyncio.gather(*tarefas, return_exceptions=True)

    def _numero_permitido(self, numero: str) -> bool:
        normalizado = normalizar_numero(numero)
        if not normalizado:
            return False
        return self._aceitar_todos or not self._filtros_numeros or normalizado in self._filtros_numeros

    async def _criar_evento(self, carga: Dict[str, Any], mensagem: Dict[str, Any]) -> MessageEvent:
        tipo = str(mensagem.get("type") or "text").lower()
        numero = str(mensagem.get("from") or "").strip()
        perfil = mensagem.get("customerProfile") or {}
        nome = str(perfil.get("name") or perfil.get("username") or numero).strip()
        grupo = str(mensagem.get("groupId") or "").strip()
        chat_id = grupo or numero
        id_usuario = str(mensagem.get("fromUserId") or numero)
        origem = self.build_source(
            chat_id=chat_id,
            chat_name=nome,
            chat_type="group" if grupo else "dm",
            user_id=id_usuario,
            user_name=nome,
            message_id=str(mensagem.get("id") or carga.get("id") or ""),
        )
        texto = _texto_mensagem(mensagem)
        urls: List[str] = []
        tipos: List[str] = []
        url_midia, tipo_midia = _midiadados(mensagem)
        if url_midia:
            caminho_local = await self._baixar_midia(url_midia, tipo_midia)
            urls.append(caminho_local or url_midia)
            tipos.append(tipo_midia or tipo)
        dados = {
            "text": texto,
            "message_type": _tipo_mensagem(tipo),
            "source": origem,
            "raw_message": carga,
            "message_id": str(mensagem.get("id") or carga.get("id") or ""),
            "reply_to_message_id": str(mensagem.get("wamid") or "") or None,
            "media_urls": urls,
            "media_types": tipos,
            "timestamp": _data_evento(mensagem.get("sendTime") or carga.get("createTime")),
        }
        try:
            evento = MessageEvent(**dados)
        except TypeError:
            dados.pop("reply_to_message_id", None)
            evento = MessageEvent(**dados)
            evento.reply_to_message_id = str(mensagem.get("wamid") or "") or None
        referral = mensagem.get("referral")
        if referral:
            try:
                evento.channel_context = json.dumps(referral, ensure_ascii=False)
            except Exception:
                pass
        return evento

    async def _baixar_midia(self, url: str, tipo_mime: str) -> str:
        if not self._http or not url:
            return ""
        extensao = mimetypes.guess_extension(str(tipo_mime).split(";", 1)[0].strip()) or ".bin"
        caminho = self._caminho_midia / f"{uuid.uuid4().hex}{extensao}"
        tamanho = 0
        try:
            async with self._http.stream("GET", url, headers=_cabecalhos(self._chave)) as resposta:
                resposta.raise_for_status()
                caminho.parent.mkdir(parents=True, exist_ok=True)
                with caminho.open("wb") as arquivo:
                    async for bloco in resposta.aiter_bytes(1024 * 64):
                        tamanho += len(bloco)
                        if tamanho > self._limite_download:
                            raise ValueError("midia acima do limite configurado")
                        arquivo.write(bloco)
            return str(caminho)
        except Exception as exc:
            caminho.unlink(missing_ok=True)
            logger.warning("[ycloud] nao foi possivel baixar midia recebida: %s", exc)
            return ""

    def _destino(self, chat_id: str, metadata: Optional[Dict[str, Any]]) -> str:
        valor = str((metadata or {}).get("numero") or chat_id or "").strip()
        return valor if "@" in valor else normalizar_numero_e164(valor)

    def _payload_texto(self, destino: str, texto: str, resposta: Optional[str]) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "from": self._numero_empresarial,
            "to": destino if "@" in destino else normalizar_numero_e164(destino),
            "type": "text",
            "text": {"body": normalizar_quebras_de_linha(texto)[:TAMANHO_MAXIMO_TEXTO]},
        }
        if resposta:
            payload["context"] = {"message_id": str(resposta)}
        return payload

    async def enviar_texto(self, destino: str, texto: str, resposta: Optional[str] = None) -> SendResult:
        if eh_status_interno_suprimido(texto):
            logger.info("[ycloud] suprimido status interno do Hermes")
            return SendResult(success=True, message_id="suppressed-runtime-status", raw_response={"suppressed": True})
        if not self._http:
            return SendResult(success=False, error="cliente HTTP nao inicializado")
        try:
            resposta_http = await self._http.post(
                f"{self._url_base}{CAMINHO_ENVIO_DIRETO}",
                json=self._payload_texto(destino, texto, resposta),
                headers={**_cabecalhos(self._chave), "Content-Type": "application/json"},
            )
            dados = resposta_http.json() if resposta_http.content else {}
            if resposta_http.status_code >= 300:
                return SendResult(success=False, error=f"HTTP {resposta_http.status_code}: {resposta_http.text[:300]}", raw_response=dados, retryable=resposta_http.status_code >= 500)
            resultado = SendResult(success=True, message_id=_extrair_id_resposta(dados), raw_response=dados)
            self._registrar_envio_agente(resultado.message_id)
            return resultado
        except Exception as exc:
            logger.error("[ycloud] erro ao enviar texto: %s", exc)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None) -> SendResult:
        destino = self._destino(chat_id, metadata)
        if not destino:
            return SendResult(success=False, error="destino YCloud ausente")
        return await self.enviar_texto(destino, content, reply_to)

    async def _enviar_midia(self, destino: str, caminho: str, legenda: str, nome: Optional[str], tipo_forcado: Optional[str] = None, resposta: Optional[str] = None) -> SendResult:
        if not self._http:
            return SendResult(success=False, error="cliente HTTP nao inicializado")
        arquivo = Path(caminho)
        if not arquivo.is_file():
            return SendResult(success=False, error=f"arquivo de midia nao encontrado: {caminho}")
        try:
            nome_arquivo = nome or arquivo.name
            mime_original = mimetypes.guess_type(nome_arquivo)[0] or mimetypes.guess_type(arquivo.name)[0] or "application/octet-stream"
            tipo = tipo_forcado or _tipo_midia_por_mime(mime_original)
            with tempfile.TemporaryDirectory(prefix="hermes-ycloud-") as diretorio_temporario:
                arquivo_envio, nome_envio, mime = await asyncio.to_thread(
                    _preparar_midia_ycloud,
                    arquivo,
                    nome_arquivo,
                    tipo,
                    diretorio_temporario,
                )
                upload = await self._http.post(
                    f"{self._url_base}{CAMINHO_UPLOAD_MIDIA.format(numero=self._numero_empresarial)}",
                    files={"file": (nome_envio, arquivo_envio.read_bytes(), mime)},
                    headers=_cabecalhos(self._chave),
                )
                dados_upload = upload.json() if upload.content else {}
                if upload.status_code >= 300:
                    return SendResult(success=False, error=f"upload YCloud HTTP {upload.status_code}: {upload.text[:300]}", raw_response=dados_upload, retryable=upload.status_code >= 500)
                media_id = _extrair_id_resposta(dados_upload)
                if not media_id:
                    return SendResult(success=False, error="upload YCloud nao retornou id de midia", raw_response=dados_upload)
                campo: Dict[str, Any] = {"id": media_id}
                if legenda and tipo in {"image", "video", "document"}:
                    campo["caption"] = normalizar_quebras_de_linha(legenda)[:TAMANHO_MAXIMO_TEXTO]
                if tipo == "document":
                    campo["filename"] = nome_envio
                envio = {"from": self._numero_empresarial, "to": destino, "type": tipo, tipo: campo}
                if resposta:
                    envio["context"] = {"message_id": str(resposta)}
                resposta_http = await self._http.post(
                    f"{self._url_base}{CAMINHO_ENVIO_DIRETO}",
                    json=envio,
                    headers={**_cabecalhos(self._chave), "Content-Type": "application/json"},
                )
                dados_envio = resposta_http.json() if resposta_http.content else {}
                if resposta_http.status_code >= 300:
                    return SendResult(success=False, error=f"envio YCloud HTTP {resposta_http.status_code}: {resposta_http.text[:300]}", raw_response=dados_envio, retryable=resposta_http.status_code >= 500)
                resultado = SendResult(success=True, message_id=_extrair_id_resposta(dados_envio), raw_response=dados_envio)
                self._registrar_envio_agente(resultado.message_id)
                return resultado
        except Exception as exc:
            logger.error("[ycloud] erro ao enviar midia: %s", exc)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def send_document(self, chat_id: str, file_path: str, caption: Optional[str] = None, file_name: Optional[str] = None, reply_to: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None, **kwargs: Any) -> SendResult:
        del kwargs
        return await self._enviar_midia(self._destino(chat_id, metadata), file_path, caption or "", file_name, "document", reply_to)

    async def send_image_file(self, chat_id: str, image_path: str, caption: Optional[str] = None, reply_to: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None, **kwargs: Any) -> SendResult:
        del kwargs
        return await self._enviar_midia(self._destino(chat_id, metadata), image_path, caption or "", None, "image", reply_to)

    async def send_video(self, chat_id: str, video_path: str, caption: Optional[str] = None, reply_to: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None, **kwargs: Any) -> SendResult:
        del kwargs
        return await self._enviar_midia(self._destino(chat_id, metadata), video_path, caption or "", None, "video", reply_to)

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None, reply_to: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None, **kwargs: Any) -> SendResult:
        del kwargs
        return await self._enviar_midia(self._destino(chat_id, metadata), audio_path, caption or "", None, "audio", reply_to)

    async def send_typing(self, chat_id: str, metadata: Optional[Dict[str, Any]] = None) -> None:
        del chat_id, metadata
        return None

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": str(chat_id), "type": "dm"}


async def _envio_avulso(configuracao: PlatformConfig, chat_id: str, mensagem: str, *, thread_id: Optional[str] = None, media_files: Optional[List[str]] = None, force_document: bool = False) -> Dict[str, Any]:
    del thread_id, force_document
    if not HTTPX_DISPONIVEL:
        return {"error": "httpx nao instalado"}
    chave = _chave_api(getattr(configuracao, "extra", {}) or {})
    numero_empresarial = _numero_empresarial(getattr(configuracao, "extra", {}) or {})
    destino = normalizar_numero_e164(chat_id or _ambiente("YCLOUD_HOME_NUMBER"))
    if not chave or not numero_empresarial or not destino:
        return {"error": "configuracao YCloud incompleta"}
    if media_files:
        return {"error": "envio avulso de midia requer gateway ativo"}
    try:
        async with httpx.AsyncClient(timeout=60.0) as cliente:
            resposta = await cliente.post(
                f"{_url_base(getattr(configuracao, 'extra', {}) or {})}{CAMINHO_ENVIO_DIRETO}",
                json={"from": numero_empresarial, "to": destino, "type": "text", "text": {"body": normalizar_quebras_de_linha(mensagem)[:TAMANHO_MAXIMO_TEXTO]}},
                headers={**_cabecalhos(chave), "Content-Type": "application/json"},
            )
            dados = resposta.json() if resposta.content else {}
            if resposta.status_code >= 300:
                return {"error": f"YCloud HTTP {resposta.status_code}: {resposta.text[:300]}", "raw_response": dados}
            return {"success": True, "platform": "ycloud", "chat_id": destino, "message_id": _extrair_id_resposta(dados), "raw_response": dados}
    except Exception as exc:
        return {"error": f"falha no envio YCloud: {exc}"}


def _ativacao_por_ambiente() -> Optional[dict]:
    if not verificar_requisitos():
        return None
    numero = normalizar_numero(_ambiente("YCLOUD_HOME_NUMBER"))
    dados: Dict[str, Any] = {"base_url": _url_base(), "business_phone": _numero_empresarial()}
    if numero:
        dados["home_channel"] = {"chat_id": numero, "name": _ambiente("YCLOUD_HOME_CHANNEL_NAME", "YCloud Home")}
    return dados


def registrar(contexto: Any) -> None:
    contexto.register_platform(
        name="ycloud",
        label="YCloud WhatsApp",
        adapter_factory=lambda configuracao: AdaptadorYCloud(configuracao),
        check_fn=verificar_requisitos,
        validate_config=validar_configuracao,
        is_connected=conectado,
        required_env=["YCLOUD_API_KEY", "YCLOUD_BUSINESS_PHONE", "YCLOUD_WEBHOOK_SECRET"],
        install_hint="Instale no perfil Hermes que deve atender o WhatsApp YCloud e mantenha os segredos somente no .env do perfil.",
        env_enablement_fn=_ativacao_por_ambiente,
        cron_deliver_env_var="YCLOUD_HOME_NUMBER",
        standalone_sender_fn=_envio_avulso,
        allowed_users_env="YCLOUD_ALLOWED_USERS",
        allow_all_env="YCLOUD_ALLOW_ALL_USERS",
        max_message_length=TAMANHO_MAXIMO_TEXTO,
        emoji="💬",
        pii_safe=False,
        allow_update_command=False,
        platform_hint="Voce esta respondendo pelo WhatsApp oficial via YCloud. Use respostas objetivas e nao exponha credenciais.",
    )


# O carregador de plugins do Hermes procura este nome no modulo de entrada.
register = registrar
