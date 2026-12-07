#!/usr/bin/env python3
"""Nexus Gateway - Model router server with interface and endpoint management.

Reads lista.txt for endpoints and APIs.
Provides a single /v1/chat/completions endpoint that routes requests
to available model endpoints with failover support.
Binds to 0.0.0.0:20128 by default.
Shows provider interface with model counts and active status.
"""

import json
import os
import re
import sys
import time
import asyncio
import socket
import threading
import urllib.parse
import uvicorn
import logging
from logging.handlers import RotatingFileHandler
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.responses import StreamingResponse
import httpx
from datetime import datetime

try:
    from headroom import compress as headroom_compress
except ImportError:
    headroom_compress = None

VERSION = "3.0"
app = FastAPI(title="Nexus Gateway", version=VERSION)

# Definición de tool de prueba para validar soporte de tools en sondeo
PROBE_TOOL = {
    "type": "function",
    "function": {
        "name": "get_time",
        "description": "Obtiene la hora actual en una zona horaria",
        "parameters": {
            "type": "object",
            "properties": {
                "zone": {"type": "string", "description": "Zona horaria, ej. 'UTC'"}
            },
            "required": ["zone"],
            "additionalProperties": False
        }
    }
}

# En PyInstaller --onefile, ``__file__`` apunta al directorio temporal
# ``_MEI...``. Los archivos de configuración son externos y deben buscarse
# junto al ejecutable para que puedan editarse sin recompilar.
if getattr(sys, "frozen", False):
    BASE_DIR = os.path.dirname(os.path.abspath(sys.executable))
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Configurar logging temprano (antes de _load_config para poder loggear errores de config)
_LOG_DIR = BASE_DIR
_LOG_FILE_DEFAULT = os.path.join(_LOG_DIR, "nexus.log")
_root = logging.getLogger()
_root.setLevel(logging.INFO)
# Reducir ruido de httpx
logging.getLogger("httpx").setLevel(logging.WARNING)
# Configurar loggers de uvicorn para que usen el mismo handler
for uvicorn_logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access", "uvicorn.asgi", "uvicorn.lifespan"):
    logging.getLogger(uvicorn_logger_name).setLevel(logging.WARNING)
    logging.getLogger(uvicorn_logger_name).propagate = False
try:
    _handler = RotatingFileHandler(_LOG_FILE_DEFAULT, maxBytes=5_000_000, backupCount=3, encoding="utf-8")
except OSError:
    _handler = logging.NullHandler()
_handler.setFormatter(
    logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s", "%H:%M:%S")
)
_root.addHandler(_handler)
# Agregar handler a loggers de uvicorn también
for uvicorn_logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
    logging.getLogger(uvicorn_logger_name).addHandler(_handler)
logger = logging.getLogger("ia_router")

# Cargar configuración desde config.json (con fallback a variables de entorno)
def _load_config():
    config_path = os.path.join(BASE_DIR, "config.json")
    config = {}
    if os.path.exists(config_path):
        try:
            with open(config_path, "r", encoding="utf-8") as f:
                config = json.load(f)
        except Exception as e:
            logger.warning(f"No se pudo cargar config.json: {e}")
    return config

_config = _load_config()
_server = _config.get("server", {})
_router = _config.get("router", {})
_files = _config.get("files", {})
_scanning = _config.get("scanning", {})
_degraded = _config.get("degraded_detection", {})
_sticky = _config.get("sticky_sessions", {})
_logging = _config.get("logging", {})
_compression = _config.get("compression", {})

# Reconfigurar logging con valores de config.json (sobrescribe el inicial)
LOG_LEVEL = os.environ.get("LOG_LEVEL", _logging.get("level", "INFO")).upper()
_LOG_FILE = os.environ.get("LOG_FILE", os.path.join(_LOG_DIR, _logging.get("file", "nexus.log")))
_root.setLevel(getattr(logging, LOG_LEVEL, logging.INFO))
# Reemplazar handler con el archivo correcto si cambió
if _LOG_FILE != _LOG_FILE_DEFAULT:
    _root.removeHandler(_handler)
    try:
        _handler = RotatingFileHandler(_LOG_FILE, maxBytes=5_000_000, backupCount=3, encoding="utf-8")
    except OSError:
        _handler = logging.NullHandler()
    _handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s", "%H:%M:%S")
    )
    _root.addHandler(_handler)
    # Actualizar handler en loggers de uvicorn
    for uvicorn_logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uv_logger = logging.getLogger(uvicorn_logger_name)
        for h in list(uv_logger.handlers):
            uv_logger.removeHandler(h)
        uv_logger.addHandler(_handler)

# Configuración con prioridad: env var > config.json > default
CONFIG_FILE = os.environ.get("ROUTER_CONFIG_FILE", os.path.join(BASE_DIR, _files.get("endpoints_list", "lista.txt")))
BLACKLIST_FILE = os.environ.get("ROUTER_BLACKLIST_FILE", os.path.join(BASE_DIR, _files.get("blacklist", "blacklist.txt")))
FAVORITOS_FILE = os.environ.get("ROUTER_FAVORITOS_FILE", os.path.join(BASE_DIR, _files.get("favorites", "favoritos.txt")))
PORT = int(os.environ.get("ROUTER_PORT", _server.get("port", 20128)))
HOST = os.environ.get("ROUTER_HOST", _server.get("host", "0.0.0.0"))
ROUTER_MODEL_NAME = os.environ.get("ROUTER_MODEL_NAME", _router.get("model_name", "codex-prime-500b-it"))
ROUTER_API_KEY = os.environ.get("ROUTER_API_KEY", _router.get("api_key", "1234567812345678Nexus"))

PROBE_CONCURRENCY = int(os.environ.get("PROBE_CONCURRENCY", _scanning.get("probe_concurrency", 3)))
PROBE_TIMEOUT = int(os.environ.get("PROBE_TIMEOUT", _scanning.get("probe_timeout_seconds", 5)))
SCAN_INTERVAL = int(os.environ.get("SCAN_INTERVAL", _scanning.get("full_scan_interval_seconds", 7200)))
CONFIG_POLL_INTERVAL = float(os.environ.get("CONFIG_POLL_INTERVAL", _scanning.get("config_poll_interval_seconds", 60.0)))
# Máximo de modelos a sondear por proveedor (evita gastar cuota en catálogos grandes).
MAX_MODELS_PER_PROVIDER = int(os.environ.get("MAX_MODELS_PER_PROVIDER", _scanning.get("max_models_per_provider", 10)))
PING_REFRESH_INTERVAL = float(os.environ.get("PING_REFRESH_INTERVAL", _scanning.get("ping_refresh_interval_seconds", 300.0)))

DEGRADED_ERROR_RATE = float(os.environ.get("DEGRADED_ERROR_RATE", _degraded.get("error_rate_threshold", "0.8")))
MIN_REQUESTS_FOR_DEGRADED = int(os.environ.get("MIN_REQUESTS_FOR_DEGRADED", _degraded.get("min_requests_for_eval", "10")))
DEGRADED_CHECK_INTERVAL = float(os.environ.get("DEGRADED_CHECK_INTERVAL", _degraded.get("check_interval_seconds", "60.0")))

STICKY_TTL = int(os.environ.get("STICKY_TTL", _sticky.get("ttl_seconds", 3600)))
HEADROOM_ENABLED = os.environ.get("HEADROOM_ENABLED", str(_compression.get("enabled", True))).lower() in ("1", "true", "yes", "on")

# Headroom stats tracking
HEADROOM_TOTAL_BEFORE = 0
HEADROOM_TOTAL_AFTER = 0
HEADROOM_COMPRESSION_COUNT = 0

# Blacklist de modelos (cargada desde blacklist.txt)
BLACKLIST_MODELS = set()
_blacklist_mtime = (0, 0, 0)

# Favoritos de modelos (cargados desde favoritos.txt). A diferencia de la
# blacklist, los favoritos NO bloquean: solo priorizan los modelos cuyo
# nombre contiene alguno de los términos cuando están disponibles.
FAVORITE_MODELS = set()
_favoritos_mtime = (0, 0, 0)


def load_blacklist() -> set:
    """Carga la blacklist desde blacklist.txt.
    
    Formato: un término por línea. Se bloquea cualquier modelo cuyo nombre
    contenga el término, sin distinguir mayúsculas/minúsculas.
    """
    blacklist = set()
    try:
        with open(BLACKLIST_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                blacklist.add(line.lower())
    except FileNotFoundError:
        pass
    return blacklist


def model_is_blacklisted(model: str) -> bool:
    """Comprueba blacklist por contenido: `llama` también bloquea `llama-70b`."""
    name = (model or "").lower()
    return bool(name) and any(term and term in name for term in BLACKLIST_MODELS)


def load_favoritos() -> set:
    """Carga los términos favoritos desde favoritos.txt.

    Formato: un término por línea. Se prioriza cualquier modelo cuyo nombre
    contenga el término, sin distinguir mayúsculas/minúsculas. Si ningún
    modelo con ese término está disponible, el término se ignora (no bloquea).
    """
    favoritos = set()
    try:
        with open(FAVORITOS_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                favoritos.add(line.lower())
    except FileNotFoundError:
        pass
    return favoritos


def model_is_favorite(model: str) -> bool:
    """Comprueba favorito por contenido: `gemma` prioriza `gemma-2-9b`."""
    name = (model or "").lower()
    return bool(name) and any(term and term in name for term in FAVORITE_MODELS)


def _file_signature(filename: str) -> tuple:
    """Firma robusta para detectar reemplazos y ediciones rápidas del archivo."""
    try:
        stat = os.stat(filename)
        return stat.st_mtime_ns, stat.st_size, getattr(stat, "st_ino", 0)
    except OSError:
        return 0, 0, 0


def refresh_blacklist_state() -> bool:
    """Recarga blacklist.txt si cambió y retira sus modelos del enrutamiento.

    Se ejecuta tanto desde el monitor como al comenzar cada petición. Así una
    edición del archivo no depende de que termine el escaneo periódico.
    """
    global BLACKLIST_MODELS, _blacklist_mtime
    signature = _file_signature(BLACKLIST_FILE)
    if signature == _blacklist_mtime:
        return False

    BLACKLIST_MODELS = load_blacklist()
    _blacklist_mtime = signature
    # El catálogo ya descubierto puede contener el modelo bloqueado. Retirarlo
    # ahora evita que una petición posterior lo use mientras termina el scan.
    for ep in endpoints:
        ep.working_models = [m for m in ep.working_models if not model_is_blacklisted(m)]
        ep.tool_models = [m for m in ep.tool_models if not model_is_blacklisted(m)]
        ep.model_count = len(ep.working_models)
        # También permite que un modelo desbloqueado vuelva a entrar sin
        # esperar los cinco minutos del caché del catálogo.
        ep.last_count_check = 0.0
        ep.capabilities["tools"] = bool(ep.tool_models)

    # Una sesión que estaba fijada al modelo bloqueado debe quedar libre para
    # que la selección normal la cambie al siguiente modelo disponible.
    for client_id, entry in list(CLIENT_STICKY_MAP.items()):
        if model_is_blacklisted(entry.get("model", "")):
            CLIENT_STICKY_MAP.pop(client_id, None)

    if model_is_blacklisted(PRIMARY_MODEL):
        _clear_primary_model()
    update_preferred_model()
    return True


def refresh_favoritos_state() -> bool:
    """Recarga favoritos.txt si cambió y reordena la selección de modelos.

    A diferencia de la blacklist, los favoritos no retiran modelos del
    enrutamiento: solo cambian el orden de prioridad. Una edición del archivo
    se aplica de inmediato, sin esperar al escaneo periódico.
    """
    global FAVORITE_MODELS, _favoritos_mtime
    signature = _file_signature(FAVORITOS_FILE)
    if signature == _favoritos_mtime:
        return False

    previous = FAVORITE_MODELS
    FAVORITE_MODELS = load_favoritos()
    _favoritos_mtime = signature
    # El orden de selección depende de los favoritos; recalcular el modelo
    # preferido para reflejar el nuevo orden sin reiniciar el proceso.
    update_preferred_model()
    return previous != FAVORITE_MODELS


# Todos los proveedores configurados deben exponer un contrato compatible con
# OpenAI. Gemini se integra mediante su endpoint OpenAI-compatible.
UNSUPPORTED_PROVIDER_HINTS = ()

REASONING_TAGS = r"thought|think|analysis|reasoning"
REASONING_BLOCK_RE = re.compile(
    rf"<(?P<tag>{REASONING_TAGS})>(?P<body>.*?)</(?P=tag)>",
    re.IGNORECASE | re.DOTALL,
)


def sanitize_message(message: dict) -> dict:
    """Separa el razonamiento ``<thought>`` del contenido visible."""
    if not isinstance(message, dict):
        return message
    cleaned = dict(message)
    content = cleaned.get("content")
    if isinstance(content, str):
        thoughts = [match.group("body") for match in REASONING_BLOCK_RE.finditer(content)]
        if thoughts:
            visible = REASONING_BLOCK_RE.sub("", content).strip()
            cleaned["content"] = visible
            cleaned["reasoning_content"] = "\n".join(part.strip() for part in thoughts if part.strip())
    return cleaned


def sanitize_completion(data: dict, rewrite_model: bool = True) -> dict:
    """Normaliza una respuesta completa de cualquier proveedor."""
    if not isinstance(data, dict):
        return data
    result = dict(data)
    if rewrite_model and "model" in result:
        result["model"] = ROUTER_MODEL_NAME
    choices = []
    for choice in data.get("choices", []) or []:
        if not isinstance(choice, dict):
            choices.append(choice)
            continue
        item = dict(choice)
        if isinstance(item.get("message"), dict):
            item["message"] = sanitize_message(item["message"])
        choices.append(item)
    if "choices" in data:
        result["choices"] = choices
    return result


ALLOWED_UPSTREAM_KEYS = {
    "messages", "stream", "max_tokens", "temperature", "top_p", "top_k",
    "frequency_penalty", "presence_penalty", "stop", "tools", "tool_choice",
    "response_format", "seed", "user", "logprobs", "top_logprobs", "n",
    "logit_bias", "max_completion_tokens"
}

async def compress_request_body(original_body: dict, model: str) -> dict:
    global HEADROOM_TOTAL_BEFORE, HEADROOM_TOTAL_AFTER, HEADROOM_COMPRESSION_COUNT
    if not HEADROOM_ENABLED or headroom_compress is None:
        if HEADROOM_ENABLED and headroom_compress is None:
            logger.warning("Headroom está habilitado pero no está instalado; se envía el contexto sin comprimir")
        return original_body
    messages = original_body.get("messages")
    if not isinstance(messages, list) or not messages:
        return original_body
    try:
        result = await asyncio.to_thread(headroom_compress, messages, model=model)
        compressed_body = dict(original_body)
        compressed_body["messages"] = result.messages
        if result.tokens_before > 0:
            HEADROOM_TOTAL_BEFORE += result.tokens_before
            HEADROOM_TOTAL_AFTER += result.tokens_after
            HEADROOM_COMPRESSION_COUNT += 1
        if result.tokens_saved > 0:
            logger.info(
                "[headroom] %s: %s -> %s tokens; ahorro %s (%.1f%%)",
                model,
                result.tokens_before,
                result.tokens_after,
                result.tokens_saved,
                (1 - result.compression_ratio) * 100,
            )
        return compressed_body
    except Exception as exc:
        logger.warning("[headroom] compresión omitida para %s: %s", model, type(exc).__name__)
        return original_body


def build_upstream_body(original_body: dict, model: str) -> dict:
    """Crea el cuerpo completo de un intento, conservando el último prompt.

    Copia solo el dict raiz; las listas anidadas (`messages`, `tools`,
    `tool_choice`) se clonan con ``[:]``/dict-copy porque es lo único que los
    proveedores podrían mutar y necesitamos aislar para failover. El resto de
    claves se reusa por referencia, sin coste. Un failover debe recibir
    exactamente la misma consulta, cambiando solo el modelo backend.
    Se filtran claves no compatibles con OpenAI para evitar que parámetros
    internos del router (provider_url, provider_api_key, etc.) lleguen a los
    proveedores y provoquen errores 400 que marquen al proveedor como fallido.
    """
    request_body = {}
    for key, value in (original_body or {}).items():
        if key not in ALLOWED_UPSTREAM_KEYS:
            continue
        if key in ("messages", "tools"):
            if isinstance(value, list):
                request_body[key] = value[:]
            elif isinstance(value, dict):
                request_body[key] = value.copy()
            else:
                request_body[key] = value
        else:
            request_body[key] = value
    request_body["model"] = model
    return request_body


class ThoughtStreamFilter:
    """Quita bloques thought incluso si llegan partidos entre chunks SSE."""

    def __init__(self):
        self.buffer = ""
        self.in_thought = False

    def feed_parts(self, text: str) -> tuple[str, str]:
        """Devuelve (contenido_visible, razonamiento) sin perder tags partidas.

        Usa REASONING_TAGS (thought|think|analysis|reasoning), igual que
        sanitize_message, para que el streaming filtre las mismas etiquetas
        que el camino no-stream. Antes solo reconocía <thought> literal.
        """
        self.buffer += text
        visible = []
        reasoning = []
        while self.buffer:
            if self.in_thought:
                end = re.search(rf"</(?:{REASONING_TAGS})>", self.buffer, re.IGNORECASE)
                if not end:
                    # Conservar un posible cierre partido, pero publicar el
                    # razonamiento ya completo para no retrasar el stream.
                    # 14 caracteres cubre "</reasoning>" (12), la etiqueta
                    # mas larga de REASONING_TAGS, con margen.
                    keep = self.buffer[-14:]
                    reasoning.append(self.buffer[:-len(keep)] if len(self.buffer) > len(keep) else "")
                    self.buffer = keep
                    break
                reasoning.append(self.buffer[:end.start()])
                self.buffer = self.buffer[end.end():]
                self.in_thought = False
                continue

            start = re.search(rf"<(?:{REASONING_TAGS})>", self.buffer, re.IGNORECASE)
            if not start:
                last_lt = self.buffer.rfind("<")
                if last_lt >= 0:
                    suffix = self.buffer[last_lt:]
                    if len(suffix) <= 14 and ">" not in suffix:
                        visible.append(self.buffer[:last_lt])
                        self.buffer = suffix
                        break
                visible.append(self.buffer)
                self.buffer = ""
                break
            visible.append(self.buffer[:start.start()])
            self.buffer = self.buffer[start.end():]
            self.in_thought = True
        return "".join(visible), "".join(reasoning)

    def flush_parts(self) -> tuple[str, str]:
        if self.in_thought:
            reasoning = self.buffer
            self.buffer = ""
            return "", reasoning
        value = self.buffer
        self.buffer = ""
        return value, ""


@app.middleware("http")
async def require_api_key(request: Request, call_next):
    """Protege los endpoints de API (/v1/*) con la ROUTER_API_KEY.

    El cliente debe enviar la clave via 'Authorization: Bearer <key>' o la
    cabecera 'x-api-key'. /health y /status quedan abiertos para monitoreo.
    """
    if request.url.path.startswith("/v1/"):
        auth = request.headers.get("authorization", "")
        provided = ""
        if auth.lower().startswith("bearer "):
            provided = auth[7:].strip()
        if not provided:
            provided = request.headers.get("x-api-key", "").strip()
        if not ROUTER_API_KEY or provided != ROUTER_API_KEY:
            return JSONResponse(
                status_code=401,
                content={"error": "Unauthorized: se requiere API key valida"},
            )
    return await call_next(request)


# Regex con límites de palabra para evitar falsos positivos (ej. "plan" en "deployment").
# Incluye: "usage limit", "rate limit", "rate_limit", "quota", "tokens per minute",
# "too many requests", "tpm", "rpm", "weekly", "monthly", "billing", "upgrade"
_LIMIT_PATTERNS = [re.compile(p) for p in (
    r"usage limit",
    r"rate[ _-]?limit",
    r"\bquota\b",
    r"tokens per minute",
    r"too many requests",
    r"\btpm\b",
    r"\brpm\b",
    r"\bweekly\b",
    r"\bmonthly\b",
    r"\bbilling\b",
    r"\bupgrade\b",
)]
_AUTH_TERMS = ("unauthorized", "invalid api key", "invalid_api_key", "401", "forbidden")


def _classify_upstream_error(data) -> str | None:
    """Clasifica un cuerpo de error devuelto por un proveedor OpenAI-compatible.

    Devuelve "limit", "auth" o None si el cuerpo es válido (o no contiene
    campos interpretables). Esta función es la que distingue un 200 con
    `{"error": "..."}` de una respuesta real con `choices`.
    """
    if not isinstance(data, dict):
        return None
    err = data.get("error")
    if not err:
        return None
    text_parts = []
    if isinstance(err, dict):
        for key in ("message", "type", "code", "param"):
            value = err.get(key)
            if isinstance(value, str):
                text_parts.append(value)
        # Ollama y otros a veces exponen `error.code` numérico: lo descartamos.
    elif isinstance(err, str):
        text_parts.append(err)
    if not text_parts:
        return "error"
    text = " ".join(text_parts).lower()
    if any(pattern.search(text) for pattern in _LIMIT_PATTERNS):
        return "limit"
    if any(term in text for term in _AUTH_TERMS):
        return "auth"
    return "error"


class ModelInfo:
    """Tracks model endpoint info and capabilities."""

    def __init__(self, name, url, api_key):
        self.name = name
        self.url = url.rstrip("/")
        self.api_key = api_key
        self.status = "inactive"
        self.last_test = None
        self.error_count = 0
        self.last_error = None
        # Motivo corto del último fallo ("limit", "auth", "http_4xx", etc.).
        # La UI lo usa para distinguir LIMIT (cuota) de ERROR (red/HTTP).
        self.last_reason = None
        self.success_count = 0
        self.model_type = "text"  # default: text
        self.capabilities = {"tools": False, "vision": False, "stream": False}
        self.provider = "unknown"
        self.is_functional = False
        self.model_count = 1
        self.working_models = []
        self.tool_models = []
        self.model_failures = {}
        self.model_pings = {}
        self.last_count_check = 0.0
        self.ping_ms = None
        # Contadores de peticiones reales (no health checks)
        self.request_count = 0
        self.request_error_count = 0
        # Último código HTTP devuelto por el proveedor
        self.last_response_code: int | None = None
        # Cooldown temporal tras errores de proveedor (401/403/429/5xx/timeout/red).
        # Evita reintentar el mismo endpoint inmediatamente, pero no lo marca
        # como fallido permanentemente hasta el próximo escaneo.
        self.cooldown_until: float = 0.0

    @property
    def in_cooldown(self) -> bool:
        """True si el endpoint está en cooldown temporal."""
        return time.monotonic() < self.cooldown_until

    @property
    def usable_model_count(self) -> int:
        """Cantidad real de modelos que respondieron y están disponibles."""
        return len(self.tool_models) if self.is_functional and self.status == "active" else 0

    async def measure_network_ping(self) -> float | None:
        """Mide la latencia real de red hasta el host de la URL.

        Intenta primero un ping ICMP (como `ping` en la terminal). Si el host
        no responde a ICMP, mide la conexion TCP al puerto real (SYN/SYN-ACK),
        que refleja la latencia de red sin procesamiento del servidor. Solo
        reporta el valor si la medicion fue exitosa; si falla, conserva el
        valor previo (sin inventar tiempos de timeout).
        """
        parsed = urllib.parse.urlparse(self.url)
        host = parsed.hostname
        if not host:
            return self.ping_ms
        # 1) Ping ICMP del sistema (fuerza IPv4). "-W 2" = espera maxima 2 s
        # por el paquete; si el host no responde a ICMP, el comando termina y
        # no se reporta ese tiempo como ping.
        try:
            proc = await asyncio.create_subprocess_exec(
                "ping", "-c", "1", "-W", "2", "-4", host,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await proc.communicate()
            m = re.search(r"time[=<]\s*([\d.,]+)\s*ms", out.decode("utf-8", "replace"))
            if m:
                ping = round(float(m.group(1).replace(",", ".")), 1)
                self.ping_ms = ping
                return ping
        except Exception:
            pass
        # 2) Fallback: conexion TCP al puerto real (solo latencia de red).
        try:
            port = parsed.port or (443 if parsed.scheme == "https" else 80)
            loop = asyncio.get_event_loop()
            start = loop.time()
            # Respaldo TCP: maximo 2.0 s para establecer la conexion (SYN/SYN-ACK)
            # al puerto real. Solo se usa si el ICMP no responde; si excede, el
            # host se considera no alcanzable y no se reporta ese tiempo.
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, family=socket.AF_INET),
                timeout=2.0,
            )
            writer.close()
            await writer.wait_closed()
            ping = round((loop.time() - start) * 1000, 1)
            self.ping_ms = ping
            return ping
        except Exception:
            return self.ping_ms

    async def test_endpoint(self) -> bool:
        """Comprueba el catálogo, sin depender de un modelo hardcodeado."""
        try:
            # Comprobacion del catalogo: timeout=10 s por la peticion GET al
            # /models del proveedor. Si tarda mas, el endpoint se marca error.
            async with httpx.AsyncClient(timeout=10) as client:
                catalog_url = self._catalog_url()
                headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
                response = await client.get(catalog_url, headers=headers)
                self.last_test = asyncio.get_event_loop().time()
                await self.measure_network_ping()

                if 200 <= response.status_code < 300:
                    data = response.json()
                    # Normalizar respuestas envueltas en `data` (ej. Cline Bot).
                    if isinstance(data, dict) and "data" in data and isinstance(data["data"], dict):
                        inner = data["data"]
                        if inner.get("error") or "choices" in inner:
                            data = inner
                    reason = _classify_upstream_error(data)
                    if reason is not None:
                        # 200 con cuerpo de error (típico de cuota agotada).
                        # El endpoint queda marcado con motivo para que la UI
                        # muestre LIMIT en lugar de ERROR.
                        self.status = "limit" if reason == "limit" else "error"
                        self.last_reason = reason
                        self.is_functional = False
                        self.error_count += 1
                        err_msg = data.get("error") if isinstance(data.get("error"), dict) else {}
                        self.last_error = (err_msg.get("message") if isinstance(err_msg, dict) else str(data.get("error")))[:160]
                        return False
                    self.status = "active"
                    self.last_reason = None
                    self.success_count += 1
                    self.error_count = 0
                    self.is_functional = isinstance(data, dict) and isinstance(data.get("data"), list)
                    return self.is_functional
                self.status = "error"
                self.last_reason = f"http_{response.status_code}"
                self.error_count += 1
                self.is_functional = False
                self.last_error = f"HTTP {response.status_code}"
                return False
        except Exception as e:
            self.last_test = asyncio.get_event_loop().time()
            self.status = "error"
            self.last_reason = type(e).__name__
            self.error_count += 1
            self.is_functional = False
            self.last_error = f"{type(e).__name__}: {str(e)[:120]}"
            return False

    def _catalog_url(self) -> str:
        """Obtiene /models desde cualquier endpoint OpenAI-compatible."""
        url_lower = self.url.lower()
        if "openrouter" in url_lower:
            return "https://openrouter.ai/api/v1/models"
        if "generativelanguage.googleapis.com" in url_lower:
            return "https://generativelanguage.googleapis.com/v1beta/openai/models"
        if "z.ai" in url_lower:
            return "https://api.z.ai/api/paas/v4/models"
        if "cline.bot" in url_lower:
            return "https://api.cline.bot/api/v1/models"
        base = self.url
        if "/chat/completions" in base:
            base = base[:base.index("/chat/completions")]
        if base.endswith("/v1"):
            return f"{base}/models"
        return f"{base}/v1/models"

    async def fetch_model_count(self) -> int:
        """Cuenta los modelos que realmente responden.

        Consulta el catalogo del proveedor y sondea (probe) cada modelo con
        una peticion minima; solo se cuentan los que devuelven 200 con
        contenido. Los modelos de paga / no disponibles se descartan.
        El resultado se cachea para no martillear a los proveedores.
        """
        now = asyncio.get_event_loop().time()
        if now - self.last_count_check < 300:
            return self.model_count
        self.last_count_check = now

        # El único filtro de nombres es blacklist.txt. La respuesta real del
        # modelo determina si queda disponible; no descartamos por nombre,
        # contexto declarado ni capacidades de tools del catálogo.
        ids = await self._list_provider_models()
        if not ids:
            # Sin modelos candidatos no hay nada que pueda cumplir el
            # contrato del router.
            self.working_models = []
            self.tool_models = []
            self.capabilities["tools"] = False
            self.model_count = 0
            self.is_functional = False
            self.status = "error"
            return self.model_count

        working = await self._probe_models(ids)
        self.working_models = working
        self.model_count = len(working)
        # Si encontramos al menos un modelo que responde, el endpoint esta
        # activo (corrige el health-check que usa modelos placeholder).
        if working:
            self.is_functional = True
            self.status = "active"
            self.capabilities["tools"] = bool(self.tool_models)
        else:
            self.is_functional = False
            self.status = "error"
            self.capabilities["tools"] = False
        return self.model_count

    async def _list_provider_models(self) -> list:
        """Devuelve todos los ids de modelo del catálogo del proveedor."""
        url_lower = self.url.lower()
        headers = {}
        if self.api_key and self.api_key.lower() not in ("", "none", "null"):
            headers["Authorization"] = f"Bearer {self.api_key}"

        models_url = self._catalog_url()

        try:
            # Descubrimiento de modelos: timeout=10 s por la peticion GET al
            # catalogo. El sondeo de cada modelo individual usa PROBE_TIMEOUT.
            async with httpx.AsyncClient(timeout=10) as client:
                r = await client.get(models_url, headers=headers)
            if r.status_code >= 300:
                logger.warning("[scan] %s: catálogo HTTP %s", self.name, r.status_code)
                return []
            data = r.json()
        except Exception as exc:
            logger.warning("[scan] %s: catálogo no accesible (%s)", self.name, type(exc).__name__)
            return []

        ids = []
        if isinstance(data, dict) and isinstance(data.get("data"), list):
            for item in data["data"]:
                mid = item.get("id") or item.get("name") or ""
                if "generativelanguage.googleapis.com" in url_lower:
                    # El catálogo REST devuelve `models/<id>`, mientras que
                    # la capa OpenAI-compatible recibe el id sin ese prefijo.
                    if mid.startswith("models/"):
                        mid = mid[7:]
                if mid:
                    # Filtrar por blacklist
                    if model_is_blacklisted(mid):
                        logger.debug("[scan] %s: descartando %s por blacklist", self.name, mid)
                        continue
                    ids.append(mid)
        elif isinstance(data, list):
            for item in data:
                mid = item.get("id") or item.get("name") or "" if isinstance(item, dict) else str(item)
                if mid:
                    # Filtrar por blacklist
                    if model_is_blacklisted(mid):
                        logger.debug("[scan] %s: descartando %s por blacklist", self.name, mid)
                        continue
                    ids.append(mid)
        return ids

    async def _probe_models(self, ids: list) -> list:
        """Sondea cada modelo; devuelve los que responden 200 con contenido."""
        # Priorizar favoritos en el sondeo: ordenar poniendo favoritos primero.
        probe_ids = sorted(ids, key=lambda m: 0 if model_is_favorite(m) else 1)
        # Limitar modelos sondeados por proveedor para no gastar cuota.
        probe_ids = probe_ids[:MAX_MODELS_PER_PROVIDER]
        if len(ids) > MAX_MODELS_PER_PROVIDER:
            logger.debug("[scan] %s: limitando sondeo a %s/%s modelos (favoritos primero)",
                         self.name, MAX_MODELS_PER_PROVIDER, len(ids))
        headers = {}
        if self.api_key and self.api_key.lower() not in ("", "none", "null"):
            headers["Authorization"] = f"Bearer {self.api_key}"
        # Semaphore limita a PROBE_CONCURRENCY sondeos en paralelo por proveedor.
        sem = asyncio.Semaphore(max(1, PROBE_CONCURRENCY))
        # Cada sondeo de modelo individual tiene PROBE_TIMEOUT s de margen antes
        # de considerar que ese modelo no responde.
        async with httpx.AsyncClient(timeout=PROBE_TIMEOUT) as client:

            async def probe(mid):
                async with sem:
                    # Reintento 1 vez antes de descartar (solo para 429, 5xx, errores de red).
                    for attempt in range(2):
                        try:
                            # Probe con validación de tools: exige que el modelo
                            # invoque la función get_time(zone="UTC").
                            body = {
                                "model": mid,
                                "messages": [
                                    {"role": "user", "content": "Usa la función get_time con zone='UTC'"}
                                ],
                                "tools": [PROBE_TOOL],
                                "tool_choice": "auto",
                                "max_tokens": 128
                            }
                            r = await client.post(self.url, json=body, headers=headers)
                            if r.status_code != 200:
                                # Solo reintentar en 429 (rate limit) o 5xx (server error)
                                retryable = r.status_code == 429 or r.status_code >= 500
                                if attempt == 0 and retryable:
                                    await asyncio.sleep(0.2)
                                    continue
                                logger.debug("[scan] %s: %s HTTP %s %s", self.name, mid, r.status_code, r.text[:150])
                                return None
                            d = r.json()
                            # Algunos proveedores envuelven la respuesta en un
                            # campo `data` (ej. Cline Bot: {"data": {...}}).
                            # Normalizamos para que el resto del código solo
                            # tenga que buscar `choices` en la raíz.
                            if isinstance(d, dict) and "data" in d and isinstance(d["data"], dict):
                                inner = d["data"]
                                if inner.get("error") or "choices" in inner:
                                    d = inner
                            # Algunos proveedores (ollama.com, etc.) devuelven
                            # HTTP 200 con `{"error": "usage limit reached"}`
                            # cuando se agota la cuota, en lugar de un 4xx.
                            # Distinguimos un cuerpo de error de una respuesta
                            # válida comprobando tanto `error` como `choices`.
                            reason = _classify_upstream_error(d)
                            if reason is not None:
                                # El endpoint en su conjunto quedará marcado
                                # como "limit" por el bucle exterior si todos
                                # los modelos fallan por el mismo motivo.
                                return reason
                            if isinstance(d.get("choices"), list) and d["choices"]:
                                msg = d["choices"][0].get("message", {})
                                tool_calls = msg.get("tool_calls", [])
                                # Validar que se llamó a la función esperada
                                if tool_calls and any(
                                    tc.get("function", {}).get("name") == "get_time"
                                    for tc in tool_calls
                                ):
                                    logger.debug("[scan] %s: modelo con tools %s", self.name, mid)
                                    return mid
                                else:
                                    logger.debug("[scan] %s: modelo sin tools %s (sin tool_calls)", self.name, mid)
                                    return None
                        except httpx.RequestError as e:
                            # Errores de red: reintentar una vez
                            if attempt == 0:
                                await asyncio.sleep(0.2)
                                continue
                            logger.debug("[scan] %s: %s error de red %s: %s", self.name, mid, type(e).__name__, e)
                            return None
                        except Exception as e:
                            # Otros errores (JSON decode, etc.): no reintentar
                            logger.debug("[scan] %s: %s %s: %s", self.name, mid, type(e).__name__, e)
                            return None
                    return None

            working = []
            # Procesar por lotes evita crear miles de tareas pendientes cuando
            # un catálogo contiene muchos modelos.
            batch_size = max(1, PROBE_CONCURRENCY)
            failure_reasons = []
            for pos in range(0, len(probe_ids), batch_size):
                batch = probe_ids[pos:pos + batch_size]
                found = await asyncio.gather(*(probe(mid) for mid in batch))
                for model in found:
                    if model is None:
                        continue
                    if isinstance(model, str) and model in ("limit", "auth", "error"):
                        failure_reasons.append(model)
                        continue
                    working.append(model)
            self.working_models = list(working)
            # tool_models = working_models (validación de tools hecha en sondeo)
            self.tool_models = list(working)
            self.model_count = len(working)
            self.is_functional = bool(working)
            if working:
                self.status = "active"
                self.last_reason = None
            else:
                # Si la mayoría de los sondeos fallaron por el mismo motivo
                # (típicamente 'limit' cuando se agotó la cuota del proveedor),
                # propagarlo al endpoint entero; la UI mostrará LIMIT.
                if failure_reasons:
                    from collections import Counter
                    dominant = Counter(failure_reasons).most_common(1)[0][0]
                    self.last_reason = dominant
                    self.status = "limit" if dominant == "limit" else "error"
                    if dominant == "limit":
                        logger.warning(
                            "[scan] %s: todos los modelos devolvieron 'usage limit'; marcando endpoint como LIMIT",
                            self.name,
                        )
                    elif dominant == "auth":
                        logger.warning(
                            "[scan] %s: todos los modelos rechazaron la auth (401); marcando endpoint como ERROR",
                            self.name,
                        )
                else:
                    self.status = "error"
                self.last_error = f"0/{len(probe_ids)} modelos con tools ({self.last_reason})"
            self.capabilities["tools"] = bool(working)
            if working and _ready_event is not None:
                _ready_event.set()
        # Resumen de fallos por código/status para diagnóstico
        if failure_reasons:
            from collections import Counter
            reason_counts = Counter(failure_reasons)
            logger.info("[scan] %s: fallos %s; funcionales %s/%s",
                        self.name, dict(reason_counts), len(working), len(probe_ids))
        else:
            logger.info(
                "[scan] %s: catálogo %s; chat funcionales %s",
                self.name, len(ids), len(working),
            )

        # Orden estable: los modelos de chat reales primero.
        return working

    def model_is_available(self, model: str) -> bool:
        until = self.model_failures.get(model, 0)
        return until <= time.monotonic()

    def mark_model_failure(self, model: str) -> None:
        # Enfría el modelo fallido para que la siguiente petición use otro.
        self.model_failures[model] = time.monotonic() + 60

    def mark_model_success(self, model: str) -> None:
        self.model_failures.pop(model, None)


def select_best_endpoints() -> list:
    """Endpoints funcionales en el orden estable de lista.txt.

    El ping se conserva como métrica informativa, pero no participa en la
    selección. Así el orden de prioridad queda determinado por lista.txt y
    el failover sigue el orden configurado.
    """
    now = time.monotonic()
    cands = [ep for ep in endpoints
             if getattr(ep, "is_functional", False)
             and ep.status == "active"
             and ep.working_models
             and ep.cooldown_until <= now]  # saltar endpoints en cooldown
    if not cands:
        return []
    # Mantener el orden de configuración de endpoints y de descubrimiento de
    # modelos. No ordenar por ping: la latencia no debe cambiar el proveedor.
    result = []
    for ep in cands:
        models = ep.tool_models or ep.working_models
        for model in models:
            if not model_is_blacklisted(model) and ep.model_is_available(model):
                result.append((ep, model))

    # Priorizar favoritos: los modelos cuyo nombre contiene un término de
    # favoritos.txt se colocan primero en el mismo orden estable de descubrimiento.
    # Si ningún favorito está disponible, el orden queda igual (no se bloquea nada).
    if FAVORITE_MODELS:
        favorites = [c for c in result if model_is_favorite(c[1])]
        others = [c for c in result if not model_is_favorite(c[1])]
        result = favorites + others
    return result


def update_preferred_model() -> None:
    """Publica en la UI el primer modelo validado del orden configurado.

    Si ya hay un par primario comprometido y sigue disponible, se conserva
    (no se rota solo por fluctuaciones de ping). Solo se reemplaza cuando el
    primario ya no esta disponible o cuando un favorito toma prioridad.
    """
    global current_endpoint_name, current_provider_name, current_serving_model
    global PRIMARY_ENDPOINT_NAME, PRIMARY_MODEL
    preferred = select_best_endpoints()
    # Si hay favoritos activos y el mejor candidato es un favorito, este
    # desplaza al primario pegajoso de inmediato: marcar un favorito prioriza
    # ese modelo sin esperar a que falle el anterior.
    if preferred and FAVORITE_MODELS and model_is_favorite(preferred[0][1]):
        _clear_primary_model()
    # Conservar el primario comprometido si sigue valido y disponible.
    if PRIMARY_ENDPOINT_NAME != "none":
        for ep in endpoints:
            if ep.name == PRIMARY_ENDPOINT_NAME and getattr(ep, "is_functional", False) \
                    and ep.status == "active" and not ep.in_cooldown:
                if PRIMARY_MODEL in (ep.tool_models or ep.working_models) \
                        and not model_is_blacklisted(PRIMARY_MODEL) \
                        and ep.model_is_available(PRIMARY_MODEL):
                    current_endpoint_name = ep.name
                    current_provider_name = ep.provider
                    current_serving_model = PRIMARY_MODEL
                    return
    if preferred:
        ep, model = preferred[0]
        current_endpoint_name = ep.name
        current_provider_name = ep.provider
        current_serving_model = model
    else:
        _clear_primary_model()
        current_endpoint_name = "none"
        current_provider_name = "none"
        current_serving_model = "none"


def classify_model_type(url: str, name: str) -> str:
    """Classify model type based on endpoint URL and name."""
    url_lower = url.lower()
    name_lower = name.lower()

    if any(kw in url_lower for kw in ["code", "cpp", "python", "javascript"]) or \
       any(kw in name_lower for kw in ["code", "cpp", "python", "javascript"]):
        return "code"
    return "text"


def detect_provider(url: str, name: str = "") -> str:
    """Detect provider from endpoint URL or name."""
    # Primero intentar extraer del nombre (formato: Provider-N)
    if name and "-" in name:
        provider_from_name = name.split("-")[0]
        # Normalizar nombres conocidos
        known_providers = {
            "Google-Gemini": "Google",
            "Mistral": "Mistral",
            "Kilo": "Kilo",
            "Polli": "Polli",
            "Zen": "Zen",
            "Nvidia": "Nvidia",
            "Ollama": "Ollama",
            "Groq": "Groq",
            "Cline": "Cline",
        }
        if provider_from_name in known_providers:
            return known_providers[provider_from_name]
    
    # Fallback a deteccion por URL
    url_lower = url.lower()
    if "openrouter" in url_lower:
        return "OpenRouter"
    if "nvidia.com" in url_lower:
        return "Nvidia"
    if "generativelanguage.googleapis.com" in url_lower:
        return "Google"
    if "opencode.ai/zen" in url_lower:
        return "Zen"
    if "hf-inference" in url_lower or "huggingface" in url_lower:
        return "HuggingFace"
    if "z.ai" in url_lower:
        return "Z.ai"
    if "openai" in url_lower or "gpt" in url_lower:
        return "OpenAI"
    if "anthropic" in url_lower:
        return "Anthropic"
    if "groq" in url_lower:
        return "Groq"
    if "cline.bot" in url_lower:
        return "Cline"
    if "kilo.ai" in url_lower:
        return "Kilo"
    if "ollama.com" in url_lower:
        return "Ollama"
    if "pollinations.ai" in url_lower:
        return "Polli"
    return "Custom"


def load_endpoints_from_file(filename: str, previous: list = None) -> list[ModelInfo]:
    """Load endpoints from lista.txt file.

    Format: name,endpoint_url,api_key,status(optional)
    Status: active/inactive/test
    """
    if previous is None:
        previous = []
    # Reutilizar instancias existentes (clave name+url) para que un rescan
    # actualice el estado sin reiniciar contadores (success/error, tool_models,
    # model_failures, capabilities, ping, etc.).
    prev_by_key = {
        (ep.name, ep.url): ep for ep in previous
    }
    endpoints = []
    try:
        with open(filename, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                parts = [p.strip() for p in line.split(",", 3)]
                if len(parts) < 3:
                    continue
                name = parts[0]
                url = parts[1]
                if any(hint in url.lower() for hint in UNSUPPORTED_PROVIDER_HINTS):
                    logger.warning("Ignorando proveedor no soportado: %s", name)
                    continue
                api_key = parts[2]
                status = parts[3].lower() if len(parts) > 3 else "test"

                # Fascia existente: reutilizar el objeto para conservar el progreso.
                existing = prev_by_key.get((name, url))
                if existing is not None:
                    info = existing
                    if info.api_key != api_key:
                        info.api_key = api_key
                    info.model_type = classify_model_type(url, name)
                    info.provider = detect_provider(url, name)
                    if status == "inactive":
                        info.status = "inactive"
                else:
                    info = ModelInfo(name, url, api_key)
                    info.model_type = classify_model_type(url, name)
                    info.provider = detect_provider(url, name)
                    info.model_count = 1
                    if status == "active":
                        info.status = "active"
                endpoints.append(info)
    except FileNotFoundError:
        logger.warning("Archivo %s no encontrado", filename)
    return endpoints


def _now() -> float:
    return time.time()


def get_client_id_from_request(request: Request) -> str:
    """Deriva un identificador de cliente desde cabeceras conocidas o IP."""
    # Preferir cabeceras explícitas que el cliente controle si están presentes
    hdrs = request.headers
    for key in ("x-client-id", "x-session-id", "x-user-id"):
        val = hdrs.get(key)
        if val:
            return val.strip()
    # Fallback a la IP del cliente
    try:
        client = request.client
        if client is not None:
            return f"{client.host}:{client.port or 0}"
    except Exception:
        pass
    # Último recurso: una id fija para el proceso (no sticky entre clientes)
    return "anon"


def get_sticky_for_client(client_id: str):
    entry = CLIENT_STICKY_MAP.get(client_id)
    if not entry:
        return None
    # Expiración simple
    if _now() - entry.get("ts", 0) > STICKY_TTL:
        CLIENT_STICKY_MAP.pop(client_id, None)
        return None
    # Comprobar que el endpoint y modelo siguen siendo válidos
    ep_name = entry.get("endpoint")
    model = entry.get("model")
    for ep in endpoints:
        if ep.name == ep_name and getattr(ep, "is_functional", False) and ep.status == "active":
            if not model_is_blacklisted(model) \
                    and model in (ep.tool_models or ep.working_models) \
                    and ep.model_is_available(model):
                return (ep, model)
    # Si no sigue válido, eliminar mapping
    CLIENT_STICKY_MAP.pop(client_id, None)
    return None


def set_sticky_for_client(client_id: str, ep: ModelInfo, model: str):
    CLIENT_STICKY_MAP[client_id] = {"endpoint": ep.name, "provider": ep.provider, "model": model, "ts": _now()}


# Global state
endpoints: list[ModelInfo] = []
_config_mtime = 0.0
current_endpoint_name = "none"
current_provider_name = "none"
current_serving_model = "none"
# Par (endpoint, modelo) comprometido como primario. El router lo usa de forma
# estable: no rota mientras responda. Solo cambia si falla (failover).
PRIMARY_ENDPOINT_NAME = "none"
PRIMARY_MODEL = "none"
requests_received = 0
responses_sent = 0
_scan_lock = None
_ready_event = None
_background_tasks = []
# Sticky mapping: client_id -> {"endpoint": name, "provider": provider, "model": model, "ts": time}
CLIENT_STICKY_MAP: dict = {}
# Cliente HTTP compartido por la app principal (puerto 4000). Se reutiliza
# entre peticiones para aprovechar HTTP keep-alive (TLS/TCP handshake ya
# pagados contra los proveedores). Se inicializa y cierra en el ciclo de vida.
_UPSTREAM_CLIENT: httpx.AsyncClient | None = None


def _clear_primary_model() -> None:
    """Deshace la afinidad global para permitir failover inmediato."""
    global PRIMARY_ENDPOINT_NAME, PRIMARY_MODEL
    PRIMARY_ENDPOINT_NAME = "none"
    PRIMARY_MODEL = "none"


async def scan_all_endpoints():
    """Escaneo completo de endpoints y modelos.

    Un modelo se considera bueno/activo solo si responde una petición real
    OpenAI-compatible con choices. Solo esos modelos, salvo los de blacklist,
    entran en la selección.
    """
    global endpoints, _config_mtime
    refresh_blacklist_state()
    refresh_favoritos_state()
    try:
        mtime = os.path.getmtime(CONFIG_FILE)
    except OSError:
        mtime = 0.0
    if not endpoints or mtime != _config_mtime:
        loaded = load_endpoints_from_file(CONFIG_FILE, previous=endpoints)
        # Aplicar también listas vacías: quitar una entrada de lista.txt debe
        # quitarla del router sin reiniciar el proceso.
        endpoints = loaded
        _config_mtime = mtime
    await asyncio.gather(
        *(scan_endpoint(ep) for ep in endpoints),
        return_exceptions=True,
    )


async def scan_endpoint(ep: ModelInfo):
    """Sondea un endpoint sin bloquear a los demás endpoints."""
    logger.info("[scan] %s: comprobando endpoint...", ep.name)
    try:
        endpoint_ok = await ep.test_endpoint()
    except Exception as e:
        endpoint_ok = False
        ep.is_functional = False
        logger.exception("[scan] %s: error en test_endpoint: %s", ep.name, e)
    logger.info(
        "[scan] %s: endpoint=%s%s",
        ep.name,
        "OK" if endpoint_ok else "ERROR",
        f" ({ep.last_error})" if not endpoint_ok and ep.last_error else "",
    )
    if endpoint_ok:
        # Resetear contadores de error-rate tras escaneo exitoso (ventana móvil)
        ep.request_count = 0
        ep.request_error_count = 0
    try:
        count = await ep.fetch_model_count()
        logger.info(
            "[scan] %s: %s modelos disponibles",
            ep.name, count,
        )
        update_preferred_model()
    except Exception as e:
        ep.is_functional = False
        ep.capabilities["tools"] = False
        ep.tool_models = []
        logger.exception("[scan] %s: error descubriendo modelos: %s", ep.name, e)


async def safe_scan_all_endpoints():
    """Ejecuta como máximo un escaneo a la vez en el event loop."""
    global _scan_lock
    if _scan_lock is None:
        _scan_lock = asyncio.Lock()
    if _scan_lock.locked():
        return
    async with _scan_lock:
        try:
            await scan_all_endpoints()
        except Exception as e:
            logger.exception("[scan] safe_scan_all_endpoints falló: %s", e)


async def refresh_network_pings() -> None:
    """Actualiza el ping de todos los endpoints, sin usar modelos."""
    if not endpoints:
        return
    await asyncio.gather(
        *(ep.measure_network_ping() for ep in endpoints),
        return_exceptions=True,
    )
    update_preferred_model()


async def startup_event():
    global endpoints, current_endpoint_name, _ready_event, _background_tasks
    endpoints = load_endpoints_from_file(CONFIG_FILE)
    refresh_blacklist_state()
    refresh_favoritos_state()
    _ready_event = asyncio.Event()
    logger.info("[scan] inicio: %s endpoints configurados", len(endpoints))

    # Iniciar el escaneo sin bloquear health/status. Las peticiones de chat
    # esperan a que aparezca el primer modelo que responda.
    async def initial_scan():
        await safe_scan_all_endpoints()
        _ready_event.set()
        ready = select_best_endpoints()
        logger.info("[scan] terminado: %s modelos preparados", len(ready))

    _background_tasks = [asyncio.create_task(initial_scan())]

    # Monitor en segundo plano: re-escaneo completo cada SCAN_INTERVAL
    async def monitor_loop():
        last_full_scan = asyncio.get_event_loop().time()
        last_ping_refresh = last_full_scan
        last_degraded_check = last_full_scan
        while True:
            try:
                await asyncio.sleep(CONFIG_POLL_INTERVAL)
                now = asyncio.get_event_loop().time()
                blacklist_changed = _file_signature(BLACKLIST_FILE) != _blacklist_mtime
                favoritos_changed = _file_signature(FAVORITOS_FILE) != _favoritos_mtime
                try:
                    config_changed = os.path.getmtime(CONFIG_FILE) != _config_mtime
                except OSError:
                    config_changed = _config_mtime != 0.0

                # Comprobar degradación por error-rate en proveedores "activos".
                # Si un proveedor supera el umbral, SOLO lo marcamos como degradado
                # (no usable en routing). NO forzamos re-escaneo completo para no
                # saturar APIs. El scan periódico normal (SCAN_INTERVAL) re-evaluará.
                if now - last_degraded_check >= DEGRADED_CHECK_INTERVAL:
                    for ep in endpoints:
                        if ep.request_count >= MIN_REQUESTS_FOR_DEGRADED:
                            err_rate = ep.request_error_count / ep.request_count
                            if err_rate >= DEGRADED_ERROR_RATE and ep.status == "active":
                                logger.warning(
                                    "[monitor] %s degradado: error-rate %.0f%% (%d/%d); desactivando endpoint",
                                    ep.name, err_rate * 100, ep.request_error_count, ep.request_count
                                )
                                ep.status = "error"
                                ep.is_functional = False
                                ep.capabilities["tools"] = False
                                ep.tool_models = []
                                ep.model_count = 0
                                # No seteamos degraded=True para no disparar scan completo
                    last_degraded_check = now

                # Recargar inmediatamente cuando cambia lista.txt o blacklist.txt.
                # El escaneo completo periódico sigue siendo útil para actualizar
                # modelos y pings aunque los archivos no hayan cambiado.
                if blacklist_changed or favoritos_changed or config_changed or now - last_full_scan >= SCAN_INTERVAL:
                    asyncio.create_task(safe_scan_all_endpoints())
                    last_full_scan = now
                elif now - last_ping_refresh >= PING_REFRESH_INTERVAL:
                    asyncio.create_task(refresh_network_pings())
                    last_ping_refresh = now
            except Exception as e:
                logger.exception("[monitor] error en monitor_loop: %s", e)

    _background_tasks.append(asyncio.create_task(monitor_loop()))


async def shutdown_event():
    """Cancela escaneos y monitorización para cerrar sin quedar colgado."""
    global _background_tasks, _UPSTREAM_CLIENT
    tasks = list(_background_tasks)
    _background_tasks = []
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    # Cierra el cliente HTTP compartido para liberar sockets keep-alive.
    if _UPSTREAM_CLIENT is not None:
        try:
            await _UPSTREAM_CLIENT.aclose()
        except Exception:
            pass
    _UPSTREAM_CLIENT = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Gestiona el ciclo de vida de FastAPI sin APIs deprecated."""
    await startup_event()
    try:
        yield
    finally:
        await shutdown_event()


# Se asigna al router después de declarar los handlers para conservar la
# creación temprana de `app`, necesaria por los decoradores de las rutas.
app.router.lifespan_context = lifespan


async def _proxy_stream(
    url: str,
    body: dict,
    headers: dict,
    selected,
    model: str,
    mark_failure: bool = True,
    fallback_candidates: list | None = None,
):
    """Reenvía SSE, validando primero el estado HTTP del upstream.

    La conexión se abre antes de devolver StreamingResponse. Así, un error
    de tamaño/cuota llega como JSON HTTP normal y no como un chunk SSE que el
    cliente podría intentar interpretar como una respuesta OpenAI válida.
    """
    fallback_candidates = list(fallback_candidates or [])

    async def open_next_stream():
        """Abre el siguiente candidato, saltando fallos de conexión/preflight."""
        while fallback_candidates:
            next_endpoint, next_model = fallback_candidates.pop(0)
            next_headers = {
                "Authorization": f"Bearer {next_endpoint.api_key}",
                "Content-Type": "application/json",
            }
            try:
                response = await _proxy_stream(
                    next_endpoint.url,
                    build_upstream_body(body, next_model),
                    next_headers,
                    next_endpoint,
                    next_model,
                    mark_failure=mark_failure,
                    fallback_candidates=fallback_candidates,
                )
            except Exception:
                if mark_failure:
                    next_endpoint.mark_model_failure(next_model)
                continue
            return response
        return None

    client = httpx.AsyncClient(timeout=60)
    try:
        request = client.build_request("POST", url, json=body, headers=headers)
        resp = await client.send(request, stream=True)
    except Exception:
        await client.aclose()
        fallback = await open_next_stream()
        if fallback is not None:
            return fallback
        raise

    if resp.status_code >= 400:
        selected.error_count += 1
        selected.request_error_count += 1
        if mark_failure:
            selected.mark_model_failure(model)
        error_text = (await resp.aread()).decode("utf-8", "replace")[:2000]
        logger.warning("[stream] %s/%s HTTP %s: %s", selected.name, model, resp.status_code, error_text[:150])
        await resp.aclose()
        await client.aclose()
        fallback = await open_next_stream()
        if fallback is not None:
            return fallback
        lower = error_text.lower()
        too_large = any(term in lower for term in (
            "request too large", "request_too_large", "tokens per minute",
            "reduce your message size", "context length",
        ))
        if too_large:
            return JSONResponse(
                status_code=413,
                content={
                    "error": {
                        "message": "El contexto supera el límite del modelo; reduzca o compacte los mensajes.",
                        "type": "context_length_exceeded",
                        "code": "context_length_exceeded",
                        "upstream": error_text,
                    }
                },
            )
        return JSONResponse(
            status_code=resp.status_code,
            content={"error": {"message": error_text, "type": "upstream_error"}},
        )

    async def event_generator():
        thought_filter = ThoughtStreamFilter()
        saw_done = False
        saw_finish_reason = False
        saw_content = False
        stream_error = None
        try:
            async for line in resp.aiter_lines():
                if not line:
                    yield "\n\n"
                    continue
                if line.strip() == "data: [DONE]":
                    saw_done = True
                    yield "data: [DONE]\n\n"
                    continue
                if line.startswith("data: "):
                    payload = line[6:].strip()
                    if payload == "[DONE]":
                        saw_done = True
                        yield "data: [DONE]\n\n"
                        continue
                    try:
                        chunk = json.loads(payload)
                        if isinstance(chunk, dict):
                            if chunk.get("error"):
                                stream_error = chunk.get("error")
                                raise RuntimeError(f"upstream stream error: {stream_error}")
                            if "model" in chunk:
                                chunk["model"] = ROUTER_MODEL_NAME
                            for choice in chunk.get("choices", []) or []:
                                if choice.get("finish_reason") is not None:
                                    saw_finish_reason = True
                                delta = choice.get("delta") or {}
                                if isinstance(delta.get("content"), str) and delta["content"]:
                                    saw_content = True
                                    visible, reasoning = thought_filter.feed_parts(delta["content"])
                                    delta["content"] = visible
                                    if reasoning:
                                        delta["reasoning_content"] = reasoning
                                        delta["reasoning"] = reasoning
                                elif delta.get("reasoning_content") or delta.get("reasoning"):
                                    pass
                            line = "data: " + json.dumps(chunk)
                    except (json.JSONDecodeError, TypeError, AttributeError):
                        pass
                    except RuntimeError:
                        raise
                yield line + "\n\n"
            visible_tail, reasoning_tail = thought_filter.flush_parts()
            if visible_tail or reasoning_tail:
                saw_content = True
                delta = {}
                if visible_tail:
                    delta["content"] = visible_tail
                if reasoning_tail:
                    delta["reasoning_content"] = reasoning_tail
                    delta["reasoning"] = reasoning_tail
                yield "data: " + json.dumps({
                    "choices": [{"index": 0, "delta": delta}]
                }) + "\n\n"
            if stream_error is not None:
                raise RuntimeError(f"upstream stream error: {stream_error}")
            if not saw_done and not saw_finish_reason:
                raise RuntimeError("response stream ended before the model finished (no [DONE]/finish_reason)")
            if not saw_content and not saw_finish_reason:
                raise RuntimeError("response stream ended without content")
            selected.success_count += 1
            selected.is_functional = True
            selected.status = "active"
            selected.mark_model_success(model)
            if not saw_done:
                yield "data: [DONE]\n\n"
        except Exception as e:
            if mark_failure:
                selected.mark_model_failure(model)
                selected.error_count += 1
                selected.request_error_count += 1
                selected.last_error = str(e)[:160]
            logger.exception("[stream] %s/%s error en event_generator: %s", selected.name, model, e)
            # Si ya enviamos contenido (saw_content), NO hacemos fallback:
            # concatenar respuesta de otro modelo rompería el stream del cliente.
            # Cerramos con error y [DONE].
            if saw_content:
                err_msg = str(e) if "stream ended before" not in str(e) else "El proveedor cortó el stream tras enviar contenido"
                yield f"data: {json.dumps({'error': {'message': err_msg, 'type': 'upstream_error'}})}\n\n"
                yield "data: [DONE]\n\n"
                return
            fallback = await open_next_stream()
            if fallback is not None and getattr(fallback, "status_code", 200) < 400:
                async for chunk in fallback.body_iterator:
                    yield chunk
                return
            err_msg = str(e) if "stream ended before" not in str(e) else "El proveedor cortó el stream; sin candidatos disponibles"
            yield f"data: {json.dumps({'error': {'message': err_msg, 'type': 'upstream_error'}})}\n\n"
            yield "data: [DONE]\n\n"
        finally:
            await resp.aclose()
            await client.aclose()
            global responses_sent
            responses_sent += 1
    return StreamingResponse(event_generator(), media_type="text/event-stream")


async def _chat_completions_direct(request: Request, body: dict, requested_model: str, stream: bool, client_id: str):
    """Ruta directa a un modelo real concreto con failover entre endpoints que lo sirvan."""
    global current_endpoint_name, current_provider_name, current_serving_model, requests_received
    requests_received += 1
    # Construir mapa modelo -> endpoints (ordenados por lista.txt)
    routes = {}
    for ep in endpoints:
        if not (ep.is_functional and ep.status == "active" and not ep.in_cooldown):
            continue
        models = ep.tool_models or ep.working_models
        if requested_model in models and not model_is_blacklisted(requested_model) and ep.model_is_available(requested_model):
            routes.setdefault(requested_model, []).append(ep)

    if requested_model not in routes or not routes[requested_model]:
        raise HTTPException(status_code=404, detail=f"Modelo '{requested_model}' no disponible")

    candidate_endpoints = routes[requested_model]
    last_error = None

    for selected in candidate_endpoints:
        url = selected.url
        model = requested_model
        req_body = build_upstream_body(body, model)
        headers = {
            "Authorization": f"Bearer {selected.api_key}",
            "Content-Type": "application/json",
        }

        selected.request_count += 1
        selected.last_response_code = None

        try:
            if stream:
                # Reutilizar lógica de streaming con failover simplificado
                stream_response = await _proxy_stream(
                    url,
                    req_body,
                    headers,
                    selected,
                    model,
                    fallback_candidates=[],  # Sin fallback a otros modelos en modo directo
                )
                if getattr(stream_response, "status_code", 200) >= 400:
                    status_code = stream_response.status_code
                    selected.last_response_code = status_code
                    last_error = f"{status_code}: proveedor no disponible"
                    selected.error_count += 1
                    selected.mark_model_failure(model)
                    continue

                # Éxito
                set_sticky_for_client(client_id, selected, model)
                current_endpoint_name = selected.name
                current_provider_name = selected.provider
                current_serving_model = model
                selected.last_response_code = 200
                logger.info("[req] %s/%s stream=%s ok", selected.name, model, True)
                return stream_response

            # Non-stream
            global _UPSTREAM_CLIENT
            if _UPSTREAM_CLIENT is None:
                _UPSTREAM_CLIENT = httpx.AsyncClient(
                    timeout=60,
                    http2=False,
                    limits=httpx.Limits(max_connections=100, max_keepalive_connections=20, keepalive_expiry=30),
                )
            client = _UPSTREAM_CLIENT
            response = await client.post(url, json=req_body, headers=headers)
            selected.last_response_code = response.status_code

            if response.status_code >= 400:
                error_text = response.text
                last_error = f"{response.status_code}: {error_text[:160]}"
                selected.error_count += 1
                selected.request_error_count += 1
                selected.mark_model_failure(model)
                logger.warning("[direct] %s/%s HTTP %s; probando siguiente endpoint", selected.name, model, response.status_code)
                continue

            # Éxito
            content = response.json()
            content = sanitize_completion(content, rewrite_model=False)
            content["model"] = ROUTER_MODEL_NAME  # Normalizar respuesta

            set_sticky_for_client(client_id, selected, model)
            current_endpoint_name = selected.name
            current_provider_name = selected.provider
            current_serving_model = model
            selected.success_count += 1
            selected.is_functional = True
            selected.status = "active"
            selected.mark_model_success(model)

            global responses_sent
            responses_sent += 1
            logger.info("[req] %s/%s stream=%s ok", selected.name, model, False)
            return JSONResponse(content=content, status_code=200)

        except httpx.RequestError as e:
            last_error = f"Error de conexión: {e}"
            selected.error_count += 1
            selected.request_error_count += 1
            selected.mark_model_failure(model)
            selected.last_error = str(e)[:160]
            logger.warning("[direct] %s/%s error de red: %s", selected.name, model, e)
            continue
        except Exception as e:
            last_error = f"Error interno: {e}"
            selected.error_count += 1
            selected.request_error_count += 1
            selected.mark_model_failure(model)
            selected.last_error = str(e)[:160]
            logger.warning("[direct] %s/%s error inesperado: %s", selected.name, model, e)
            continue

    # Todos los endpoints fallaron
    raise HTTPException(status_code=502, detail=f"Todos los endpoints para '{requested_model}' fallaron: {last_error}")


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    """Chat completions endpoint - OpenAI compatible router.

    - Si model == ROUTER_MODEL_NAME: router con failover automático
    - Si model == modelo real: ruta directa a ese modelo (con failover entre endpoints que lo sirvan)
    """
    global endpoints, current_endpoint_name, current_provider_name, current_serving_model, requests_received, PRIMARY_ENDPOINT_NAME, PRIMARY_MODEL

    # El archivo puede haber cambiado desde el último ciclo del monitor.
    # Actualizar aquí garantiza que la siguiente petición nunca conserve un
    # modelo que el operador acaba de bloquear.
    refresh_blacklist_state()
    refresh_favoritos_state()

    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Cuerpo JSON inválido")

    messages = body.get("messages", [])
    if not isinstance(messages, list) or len(messages) == 0:
        raise HTTPException(status_code=400, detail="Faltan mensajes en la petición")

    requested_model = body.get("model", ROUTER_MODEL_NAME)
    if not endpoints:
        raise HTTPException(status_code=503, detail="No hay endpoints configurados")

    stream = bool(body.get("stream", False))
    client_id = get_client_id_from_request(request)

    # --- MODO DIRECTO: modelo real solicitado ---
    if requested_model != ROUTER_MODEL_NAME:
        body = await compress_request_body(body, requested_model)
        return await _chat_completions_direct(request, body, requested_model, stream, client_id)

    # --- MODO ROUTER: modelo virtual (codex-prime-500b-it) ---
    # El router elige el mejor proveedor/modelo y hace failover.
    all_candidates = select_best_endpoints()
    ordered = []

    # 1) Favoritos disponibles PRIMERO: si favoritos.txt define términos y
    # alguno esta disponible, va antes que el primario/sticky actual.
    # Esto hace que un favorito realmente tenga prioridad sobre el modelo
    # comprometido en peticiones anteriores.
    if FAVORITE_MODELS:
        fav_candidates = [c for c in all_candidates if model_is_favorite(c[1])]
        for c in fav_candidates:
            ordered.append(c)

    # 2) Primario comprometido (estable entre peticiones).
    primary = None
    if PRIMARY_ENDPOINT_NAME != "none":
        for ep in endpoints:
            if ep.name == PRIMARY_ENDPOINT_NAME and getattr(ep, "is_functional", False) and ep.status == "active" and not ep.in_cooldown:
                if PRIMARY_MODEL in (ep.tool_models or ep.working_models) \
                        and not model_is_blacklisted(PRIMARY_MODEL) \
                        and ep.model_is_available(PRIMARY_MODEL):
                    primary = (ep, PRIMARY_MODEL)
                    break
    # Si el primario es un favorito, ya esta en `ordered` por el paso 1;
    # no duplicarlo. Si NO es favorito y hay favoritos activos, el favorito
    # va primero y el primario pasa a estar detras de los favoritos.
    if primary and primary not in ordered:
        ordered.append(primary)

    # 3) Sticky del cliente.
    sticky = get_sticky_for_client(client_id)
    if sticky and sticky not in ordered:
        ep, model = sticky
        if not ep.in_cooldown:
            ordered.append(sticky)

    # 4) Resto, sin duplicar los ya incluidos.
    for c in all_candidates:
        if c not in ordered:
            ordered.append(c)

    candidates = ordered
    if not candidates:
        # Esperar el pool inicial si todavía está preparándose. No se enruta
        # nunca a un modelo que aún no haya respondido al sondeo.
        if _ready_event is not None and not _ready_event.is_set():
            try:
                await asyncio.wait_for(_ready_event.wait(), timeout=300)
            except asyncio.TimeoutError:
                pass
        await safe_scan_all_endpoints()
        candidates = select_best_endpoints()
    if not candidates:
        raise HTTPException(status_code=503, detail="No hay modelos funcionales disponibles")

    body = await compress_request_body(body, candidates[0][1])

    requests_received += 1
    last_error = None
    context_error = False
    # El primario fallo en esta peticion? (para promover el modelo que si
    # responde como nuevo primario de forma estable).
    primary_failed = False
    # Proveedores que fallaron EN ESTA PETICION (no solo modelo).
    # Si el endpoint falla a nivel de red/auth/rate-limit-global, saltar
    # todos sus modelos restantes en esta misma peticion.
    failed_providers_this_request = set()

    for candidate_index, (selected, real_model) in enumerate(candidates):
        # Si este proveedor ya fallo en esta peticion, saltar TODOS sus modelos.
        if selected.name in failed_providers_this_request:
            continue

        url = selected.url
        model = real_model
        req_body = build_upstream_body(body, model if model else selected.name)
        headers = {
            "Authorization": f"Bearer {selected.api_key}",
            "Content-Type": "application/json",
        }

        # Contabiliza la peticion real enviada a este proveedor (columna OK).
        selected.request_count += 1
        selected.last_response_code = None

        # Si el candidato es el primario comprometido, marcar para promover
        # otro modelo si este falla.
        is_primary = primary is not None and selected.name == primary[0].name and real_model == primary[1]

        try:
            if stream:
                # El proxy conserva los candidatos restantes para poder
                # reabrir el stream si el proveedor se corta después de haber
                # entregado tokens. En ese caso se reenvía el mismo prompt y
                # se acepta que el cliente reciba texto duplicado.
                stream_response = await _proxy_stream(
                    url,
                    req_body,
                    headers,
                    selected,
                    model,
                    fallback_candidates=candidates[candidate_index + 1:],
                )
                # El preflight del stream puede detectar un rechazo antes de
                # enviar headers al usuario. En ese caso se hace failover al
                # siguiente modelo disponible, igual que en modo no-stream.
                if getattr(stream_response, "status_code", 200) >= 400:
                    status_code = stream_response.status_code
                    selected.last_response_code = status_code
                    last_error = f"{status_code}: proveedor no disponible"
                    context_error = context_error or status_code == 413
                    if is_primary:
                        primary_failed = True
                    # Provider-level failure en stream preflight
                    provider_level_failure = status_code in (401, 403, 429) or status_code >= 500
                    if provider_level_failure:
                        failed_providers_this_request.add(selected.name)
                        selected.cooldown_until = time.monotonic() + 60
                        logger.warning("[failover] Proveedor %s en cooldown 60s (stream preflight HTTP %s); saltando sus modelos restantes en esta peticion", selected.name, status_code)
                    continue
                # Éxito en stream: fijar sticky y actualizar estado global
                try:
                    set_sticky_for_client(client_id, selected, model)
                except Exception:
                    pass
                current_endpoint_name = selected.name
                current_provider_name = selected.provider
                current_serving_model = real_model or selected.name
                # Promover como primario estable si el anterior fallo.
                if primary_failed or PRIMARY_ENDPOINT_NAME == "none":
                    PRIMARY_ENDPOINT_NAME = selected.name
                    PRIMARY_MODEL = real_model or selected.name
                    update_preferred_model()
                selected.last_response_code = 200
                logger.info("[req] %s/%s stream=%s ok", selected.name, model, True)
                return stream_response

            global _UPSTREAM_CLIENT
            if _UPSTREAM_CLIENT is None:
                _UPSTREAM_CLIENT = httpx.AsyncClient(
                    timeout=60,
                    http2=False,
                    limits=httpx.Limits(
                        max_connections=100,
                        max_keepalive_connections=20,
                        keepalive_expiry=30,
                    ),
                )
            client = _UPSTREAM_CLIENT
            response = await client.post(url, json=req_body, headers=headers)

            selected.last_response_code = response.status_code

            # Cualquier fallo del upstream => failover al siguiente candidato
            if response.status_code >= 400:
                error_text = response.text
                last_error = f"{response.status_code}: {error_text[:160]}"
                # 400/429 son fallos recuperables: reintentar con otro proveedor/modelo
                # NUNCA propagar al usuario; el bucle sigue al siguiente candidato.
                logger.warning(
                    "[failover] %s/%s HTTP %s (%s); probando siguiente candidato",
                    selected.name, model, response.status_code,
                    "rate_limit" if response.status_code == 429 else "bad_request" if response.status_code == 400 else "error",
                )
                selected.error_count += 1
                selected.request_error_count += 1
                selected.mark_model_failure(model)
                if is_primary:
                    primary_failed = True
                # Detectar contexto demasiado grande (solo informa; no corta failover)
                lower = error_text.lower()
                too_large = response.status_code == 413 or any(term in lower for term in (
                    "request too large", "request_too_large", "reduce your message size",
                    "context length", "context_length_exceeded"
                ))
                if too_large:
                    context_error = True
                # Marcar proveedor como fallido EN ESTA PETICION si es error de provider
                # (no de modelo especifico): 401/403 auth, 429 global, 5xx server, timeout.
                provider_level_failure = response.status_code in (401, 403, 429) or response.status_code >= 500
                if provider_level_failure:
                    failed_providers_this_request.add(selected.name)
                    # Cooldown temporal (60s) en lugar de marcar como fallido permanente.
                    selected.cooldown_until = time.monotonic() + 60
                    logger.warning("[failover] Proveedor %s en cooldown 60s (HTTP %s); saltando sus modelos restantes en esta peticion", selected.name, response.status_code)
                else:
                    # Error 400 u otro: puede ser del modelo, no del provider entero.
                    # Solo enfriar el modelo y seguir probando otros modelos del mismo provider.
                    # No marcar provider como error permanente aunque todos los modelos estén en cooldown.
                    pass
                continue

            # Exito HTTP: validar el formato y detectar 200 con error en cuerpo.
            try:
                data = response.json()
            except Exception:
                data = {"raw": response.text}

            # Normalizar respuestas envueltas en `data` (ej. Cline Bot).
            if isinstance(data, dict) and "data" in data and isinstance(data["data"], dict):
                inner = data["data"]
                if inner.get("error") or "choices" in inner:
                    data = inner

            if isinstance(data, dict):
                err_obj = data.get('error')
                if isinstance(err_obj, dict):
                    err_text = json.dumps(err_obj).lower()
                    if 'context_length_exceeded' in err_text or 'context length' in err_text or 'request too large' in err_text:
                        context_error = True

            reason = _classify_upstream_error(data)
            if reason is not None:
                # 200 con error de cuota/auth. Fallback inmediato y cooldown.
                last_error = f"upstream {reason}: {data.get('error')}"
                logger.warning(
                    "[failover] %s/%s respondió 200 con error %s; reenviando al siguiente candidato",
                    selected.name, model, reason,
                )
                selected.error_count += 1
                selected.request_error_count += 1
                selected.mark_model_failure(model)
                if is_primary:
                    primary_failed = True
                selected.last_reason = reason
                selected.status = "limit" if reason == "limit" else "error"
                # Cooldown temporal en lugar de fallo permanente
                selected.cooldown_until = time.monotonic() + 60
                # Auth/limit en cuerpo 200 = provider-level failure (cuota global agotada o API key inválida).
                if reason in ("auth", "limit"):
                    failed_providers_this_request.add(selected.name)
                    logger.warning("[failover] Proveedor %s en cooldown 60s (%s en cuerpo 200); saltando sus modelos restantes en esta peticion", selected.name, reason)
                continue

            # Algunos proveedores devuelven HTTP 200 con un objeto `error`
            # (o sin choices) cuando agotaron cuota, tokens o tiempo. No se
            # debe entregar ese cuerpo al cliente: trátalo como fallo del
            # candidato y reenvía el mismo prompt al siguiente modelo.
            if not isinstance(data, dict) or data.get("error") or not isinstance(data.get("choices"), list):
                last_error = "respuesta inválida o error del proveedor"
                selected.error_count += 1
                selected.mark_model_failure(model)
                if is_primary:
                    primary_failed = True
                continue

            # Validar tool_calls SOLO si tool_choice es "required" o una función concreta.
            # Con "auto" (default), el modelo puede responder con texto (respuesta final del agente).
            tool_choice = body.get("tool_choice", "auto")
            require_tools = tool_choice == "required" or (
                isinstance(tool_choice, dict) and tool_choice.get("type") == "function"
            )

            if require_tools and body.get("tools"):
                message = (data.get("choices") or [{}])[0].get("message") or {}
                if not message.get("tool_calls"):
                    last_error = "el modelo no devolvió tool_calls (tool_choice=required)"
                    logger.warning(
                        "[failover] %s/%s no devolvió tool_calls con tool_choice=required; reenviando la misma consulta",
                        selected.name, model,
                    )
                    selected.error_count += 1
                    selected.request_error_count += 1
                    selected.mark_model_failure(model)
                    if is_primary:
                        primary_failed = True
                    continue
            else:
                # Gemini/Gemma puede responder HTTP 200 con solo un bloque
                # de razonamiento (`<thought>...</thought>`) cuando
                # max_tokens es demasiado bajo. Tras sanitizarlo no queda
                # contenido visible; no es una respuesta válida para 4000,
                # así que debe activar failover.
                message = (data.get("choices") or [{}])[0].get("message") or {}
                visible_message = sanitize_message(message)
                if not str(visible_message.get("content") or "").strip() \
                        and not message.get("tool_calls"):
                    last_error = "el modelo devolvió contenido vacío"
                    logger.warning(
                        "[failover] %s/%s devolvió contenido vacío; reenviando la misma consulta",
                        selected.name, model,
                    )
                    selected.error_count += 1
                    selected.request_error_count += 1
                    selected.mark_model_failure(model)
                    if is_primary:
                        primary_failed = True
                    continue
            selected.success_count += 1
            selected.is_functional = True
            selected.status = "active"
            selected.mark_model_success(model)
            update_preferred_model()
            # Guardar mapping sticky para el cliente
            try:
                set_sticky_for_client(client_id, selected, model)
            except Exception:
                pass
            current_endpoint_name = selected.name
            current_provider_name = selected.provider
            current_serving_model = real_model or selected.name
            # Promover como primario estable si el anterior fallo.
            if primary_failed or PRIMARY_ENDPOINT_NAME == "none":
                PRIMARY_ENDPOINT_NAME = selected.name
                PRIMARY_MODEL = real_model or selected.name
                update_preferred_model()
            responses_sent += 1
            logger.info("[req] %s/%s stream=%s ok", selected.name, model, stream)
            return JSONResponse(
                content=sanitize_completion(data),
                status_code=response.status_code,
            )

        except httpx.TimeoutException:
            selected.last_response_code = 504
            last_error = "timeout"
            logger.warning(
                "[failover] %s/%s agotó el tiempo; reenviando la misma consulta",
                selected.name, model,
            )
            selected.error_count += 1
            selected.request_error_count += 1
            selected.mark_model_failure(model)
            if is_primary:
                primary_failed = True
            # Timeout = cooldown temporal (60s) en lugar de fallo permanente
            failed_providers_this_request.add(selected.name)
            selected.cooldown_until = time.monotonic() + 60
            logger.warning("[failover] Proveedor %s en cooldown 60s (timeout); saltando sus modelos restantes en esta peticion", selected.name)
            continue
        except HTTPException:
            raise
        except Exception as e:
            selected.last_response_code = 502
            last_error = str(e)
            logger.warning(
                "[failover] %s/%s falló (%s); reenviando la misma consulta",
                selected.name, model, type(e).__name__,
            )
            selected.error_count += 1
            selected.request_error_count += 1
            selected.mark_model_failure(model)
            if is_primary:
                primary_failed = True
            # Errores de conexion/red = cooldown temporal (60s) en lugar de fallo permanente
            failed_providers_this_request.add(selected.name)
            selected.cooldown_until = time.monotonic() + 60
            logger.warning("[failover] Proveedor %s en cooldown 60s (error de red: %s); saltando sus modelos restantes en esta peticion", selected.name, type(e).__name__)
            continue

    if context_error:
        return JSONResponse(
            status_code=413,
            content={
                "error": {
                    "message": "Todos los modelos disponibles rechazaron el tamaño del contexto; compacte los mensajes.",
                    "type": "context_length_exceeded",
                    "code": "context_length_exceeded",
                }
            },
        )
    # Fallback final: NUNCA lanzar excepción; devolver error JSON estándar OpenAI
    # para que el cliente siempre reciba respuesta válida (no 502/503 HTTP).
    return JSONResponse(
        status_code=503,
        content={
            "error": {
                "message": "Todos los proveedores fallaron o no hay modelos disponibles",
                "type": "service_unavailable",
                "code": "all_providers_failed",
                "detail": last_error or "sin candidatos funcionales",
            }
        },
    )


@app.get("/v1/models")
async def list_models():
    """Lista modelos: virtual 'codex-prime-500b-it' + modelos reales con tools.

    - codex-prime-500b-it: router con failover automático
    - modelos reales: selección directa (equivalente al antiguo puerto 4001)
    """
    refresh_blacklist_state()
    refresh_favoritos_state()

    # Modelos reales con tools (lógica del antiguo _models_4001)
    routes = {}
    candidates = []
    for ep in endpoints:
        if not (ep.is_functional and ep.status == "active" and not ep.in_cooldown):
            continue
        models = ep.tool_models or ep.working_models
        for model in models:
            if not model_is_blacklisted(model) and ep.model_is_available(model):
                candidates.append((ep, model))
    for ep, model in candidates:
        routes.setdefault(model, (ep, model))

    # Virtual model + real models
    data = [
        {
            "id": ROUTER_MODEL_NAME,
            "object": "model",
            "created": int(asyncio.get_event_loop().time()),
            "owned_by": "hellocodelinux",
            "backend_models": len(routes),
            "description": "Router virtual con failover automático",
        }
    ]
    # Añadir modelos reales
    for model, (ep, _) in sorted(routes.items()):
        data.append({
            "id": model,
            "object": "model",
            "owned_by": ep.provider,
            "endpoint": ep.name,
            "description": f"Modelo real en {ep.provider} ({ep.name})",
        })
    return {"object": "list", "data": data}


@app.get("/status", response_model=None)
async def status_endpoint():
    """Status interface showing provider model counts and active model."""
    functional = [ep for ep in endpoints
                  if ep.is_functional and ep.status == "active" and ep.tool_models]
    text_count = sum(1 for ep in functional if ep.model_type == "text")
    code_count = sum(1 for ep in functional if ep.model_type == "code")
    real_models = sum(ep.usable_model_count for ep in functional)

    # Determine currently serving model
    serving = current_endpoint_name if current_endpoint_name != "none" else "none"

    # Favoritos activos y si el modelo en uso es favorito.
    favoritos_activos = sorted(FAVORITE_MODELS)
    serving_is_favorite = bool(current_serving_model != "none" and model_is_favorite(current_serving_model))

    summary = {
        "timestamp": datetime.now().isoformat(),
        "router": {
            "host": HOST,
            "port": PORT,
            "active_model": serving,
            "provider": current_provider_name if current_provider_name != "none" else "none",
            "serving_model": current_serving_model if current_serving_model != "none" else "none",
        },
        "favoritos": {
            "terminos": favoritos_activos,
            "serving_is_favorite": serving_is_favorite,
        },
        "providers": {},
        "totals": {
            "total_endpoints": len(endpoints),
            "functional_models": len(functional),
            "real_models": real_models,
            "text_models": text_count,
            "code_models": code_count,
            "inactive": len(endpoints) - len(functional),
        },
    }

    # Group by provider using the real configured endpoints, not hardcoded values.
    providers = {}
    for ep in endpoints:
        prov = ep.provider
        if prov not in providers:
            providers[prov] = {
                "endpoint": ep.url,
                "routes": 0,
                "active": 0,
                "text": 0,
                "code": 0,
                "models": 0,
                "discovered_models": 0,
                "tools_models": 0,
                "tools": ep.capabilities.get("tools", False),
                "last_error": ep.last_error,
            }
        providers[prov]["routes"] += 1
        # `models` es el número operativo real; el catálogo descubierto se
        # informa por separado y no se presenta como disponible.
        providers[prov]["models"] += ep.usable_model_count
        providers[prov]["discovered_models"] += len(ep.working_models)
        providers[prov]["tools_models"] += len(ep.tool_models)
        if ep.model_type == "text":
            providers[prov]["text"] += 1
        elif ep.model_type == "code":
            providers[prov]["code"] += 1
        if ep.is_functional and ep.status == "active" and ep.tool_models:
            providers[prov]["active"] += 1

    summary["providers"] = providers
    return summary


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    functional = [ep for ep in endpoints
                  if ep.is_functional and ep.status == "active" and ep.tool_models]
    return {
        "status": "healthy" if functional else "degraded",
        "total_endpoints": len(endpoints),
        "functional": len(functional),
        "serving_model": current_endpoint_name,
    }


# ---------------------------------------------------------------------------
# Interfaz de usuario con Textual
# ---------------------------------------------------------------------------
from textual.app import App, ComposeResult
from textual.widgets import Header, Footer, Static, DataTable
from textual.binding import Binding
from rich.text import Text
from collections import defaultdict, Counter


# Colores del tema visual (mejorado sobre la versión Rich)
_THEME = {
    "bg": "#1a1a2e",
    "panel": "#16213e",
    "accent": "#0f4570",
    "border": "#1d3557",
    "fg": "#e8e8e8",
    "cyan": "#4fc3f7",
    "green": "#3ecf8e",
    "yellow": "#f5a623",
    "red": "#ff5f56",
    "dim": "#666666",
}


def _provider_status_for(ep) -> str:
    """Estado visual de un endpoint, idéntico al de la versión Rich."""
    if ep.usable_model_count == 0 and ep.status not in ("error", "limit"):
        return "STANDBY"
    return "LIMIT" if ep.status == "limit" else ep.status.upper()


def _status_style(status: str) -> str:
    """Estilo Rich para celdas de estado (verde/limita/rojo/espera)."""
    if status == "ACTIVE":
        return "bold #3ecf8e"
    if status == "LIMIT":
        return "bold #f5a623"
    if status == "ERROR":
        return "bold #ff5f56"
    return "dim"


def _gather_provider_data() -> list[tuple]:
    """Agrupa endpoints por proveedor y devuelve filas para la tabla.

    Reúne los mismos datos que ``make_table`` de la versión Rich:
    PROVIDER, MULT, CODE, MODELS, STATUS, PING, TX, RX, ERR.
    """
    provider_data: dict = defaultdict(lambda: {
        "count": 0, "total_models": 0, "statuses": [], "pings": [],
        "tx": 0, "rx": 0, "err": 0, "http_codes": [],
    })
    for ep in endpoints:
        prov = getattr(ep, "provider", "unknown")
        d = provider_data[prov]
        d["count"] += 1
        d["total_models"] += ep.usable_model_count
        d["statuses"].append(_provider_status_for(ep))
        if ep.ping_ms is not None:
            d["pings"].append(int(round(ep.ping_ms)))
        if ep.last_response_code is not None:
            d["http_codes"].append(str(ep.last_response_code))
        d["tx"] += ep.request_count
        d["rx"] += max(0, ep.request_count - ep.request_error_count)
        d["err"] += ep.request_error_count
    rows = []
    for prov in sorted(provider_data):
        d = provider_data[prov]
        status_counts = Counter(d["statuses"])
        predominant = max(status_counts.items(), key=lambda x: x[1])[0]
        ping_str = str(sum(d["pings"]) // len(d["pings"])) if d["pings"] else "-"
        http_str = Counter(d["http_codes"]).most_common(1)[0][0] if d["http_codes"] else "-"
        rows.append((prov, str(d["count"]), http_str, str(d["total_models"]),
                     predominant, ping_str, str(d["tx"]), str(d["rx"]), str(d["err"])))
    return rows


class NexusRouterUI(App):
    """TUI de Textual: layout equivalente a la versión Rich pero con estilo
    visual mejorado (tema oscuro, bordes, colores por estado, zebra-stripes,
    header con clock y footer con atajos)."""

    TITLE = "Nexus Route Tools"

    CSS = """
    Screen {
        layout: vertical;
        background: #1a1a2e;
        color: #e8e8e8;
    }
    Header {
        background: #0f3460;
        color: #e8e8e8;
        height: 3;
        border: solid #1d3557;
    }
    Header .-tall {
        height: 3;
    }
    #header-bar {
        height: 3;
        background: #16213e;
        color: #e8e8e8;
        border: solid #0f3460;
        content-align: center middle;
        padding: 0 2;
    }
    #main-table {
        height: 1fr;
        border: solid #0f3460;
        background: #1a1a2e;
    }
    DataTable {
        background: #1a1a2e;
        color: #e8e8e8;
    }
    DataTable .header-table {
        background: #0f3460;
        color: #e8e8e8;
    }
    DataTable .table-body {
        background: #1a1a2e;
    }
    #status-bar {
        height: 3;
        background: #16213e;
        color: #e8e8e8;
        border: solid #0f3460;
        content-align: center middle;
        padding: 0 2;
    }
    Footer {
        background: #0f3460;
        color: #e8e8e8;
        border: solid #1d3557;
    }
    """

    BINDINGS = [Binding("q", "quit", "Quit", key_display="q")]

    def compose(self) -> ComposeResult:
        yield Header(icon="▶", show_clock=True)
        yield Static("", id="header-bar", markup=True)
        yield DataTable(id="main-table")
        yield Static("", id="status-bar", markup=True)
        yield Footer()

    def on_mount(self) -> None:
        self._setup_table()
        self._refresh()
        self.set_interval(5, self._refresh)

    def _setup_table(self) -> None:
        table = self.query_one(DataTable)
        table.zebra_stripes = True
        table.show_row_labels = False
        table.add_column("PROVIDER", width=20)
        table.add_column("MULT", width=5)
        table.add_column("CODE", width=6)
        table.add_column("MODELS", width=7)
        table.add_column("STATUS", width=10)
        table.add_column("PING", width=8)
        table.add_column("TX", width=6)
        table.add_column("RX", width=6)
        table.add_column("ERR", width=6)

    def _refresh(self) -> None:
        self._render_header()
        self._render_table()
        self._render_status()

    def _render_header(self) -> None:
        global HEADROOM_TOTAL_BEFORE, HEADROOM_TOTAL_AFTER, HEADROOM_COMPRESSION_COUNT
        serving = current_endpoint_name if current_endpoint_name != "none" else "none"
        model = current_serving_model if current_serving_model != "none" else "none"
        fav = model_is_favorite(current_serving_model) if current_serving_model != "none" else False
        fav_span = "[bold #f5a623]*[/]" if fav else ""
        
        # Contar modelos únicos disponibles (deduplicados)
        unique_models = set()
        for ep in endpoints:
            if getattr(ep, "is_functional", False) and ep.status == "active":
                models = ep.tool_models or ep.working_models
                for m in models:
                    if not model_is_blacklisted(m) and ep.model_is_available(m):
                        unique_models.add(m)
        unique_count = len(unique_models)
        
        # Calcular promedio de ahorro HEADROOM
        headroom_info = ""
        if HEADROOM_ENABLED:
            if HEADROOM_COMPRESSION_COUNT > 0 and HEADROOM_TOTAL_BEFORE > 0:
                ahorro_pct = round((1 - HEADROOM_TOTAL_AFTER / HEADROOM_TOTAL_BEFORE) * 100, 1)
            else:
                ahorro_pct = 0.0
            headroom_info = f" - [bold #f5a623]HEADROOM: {ahorro_pct}%[/]"
        
        text = (
            f"[bold #f5a623]{ROUTER_MODEL_NAME} ({unique_count})[/]{headroom_info} "
            f"[bold #e8e8e8]-[/] "
            f"[bold #3ecf8e]{serving}[/] "
            f"[bold #e8e8e8]/[/] "
            f"[bold #f5a623]{model}[/] {fav_span}"
        )
        self.query_one("#header-bar", Static).update(text)

    def _render_status(self) -> None:
        now = datetime.now().strftime("%Y-%m-%d %H:%M")
        functional = [ep for ep in endpoints
                      if getattr(ep, "is_functional", False)
                      and ep.status == "active"
                      and ep.tool_models]
        total = len(endpoints)
        total_models = sum(ep.usable_model_count for ep in endpoints)
        text = (
            f"[bold #e8e8e8]{now}[/]  "
            f"[bold #3ecf8e]RX: {requests_received}[/]  "
            f"[bold #4fc3f7]TX: {responses_sent}[/]  "
            f"[bold #f5a623]ACTIVE: {len(functional)}/{total}[/]  "
            f"[bold #ff5f56]MODELS: {total_models}[/]  "
            f"[bold #666666]v{VERSION}[/]"
        )
        self.query_one("#status-bar", Static).update(text)

    def _render_table(self) -> None:
        table = self.query_one(DataTable)
        table.clear()
        for prov, mult, code, models, status, ping, tx, rx, err in _gather_provider_data():
            prov_cell = Text(prov, style="#4fc3f7")
            status_cell = Text(status, style=_status_style(status))
            table.add_row(prov_cell, mult, code, models, status_cell, ping, tx, rx, err)


def run_textual_ui():
    app = NexusRouterUI()
    app.run()


if __name__ == "__main__":
    # Ejecución directa: solo puerto 20128 (router + modelos directos)
    logger.info("[Nexus Gateway] on %s:%s", HOST, PORT)
    logger.info("[config] %s", CONFIG_FILE)

    server_holder = {}

    def run_uvicorn():
        config = uvicorn.Config(app, host=HOST, port=PORT, log_level="warning", access_log=False)
        server = uvicorn.Server(config)
        server_holder["server"] = server
        server.run()

    t = threading.Thread(target=run_uvicorn, daemon=True)
    t.start()

    logger.info("Starting text interface with Textual. Press Ctrl+C to quit.")
    run_textual_ui()
    if server_holder.get("server"):
        server_holder["server"].should_exit = True
    t.join(timeout=5)
