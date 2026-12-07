# Nexus — AI Router & Load Balancer

Router inteligente para endpoints de IA (LLM) con balanceo de carga, health checks automáticos y failover transparente.

> ⚠️ **Estado actual**: El modelo generado solo soporta **tools/function calling**.
>
> 🚧 **Próximamente**: Soporte para embeddings, generación de imágenes, y clasificación de modelos por capacidad.
>
> 💡 **Filosofía**: Proyecto personal, no es perfecto — **solo funcional**. Diseñado para consumir **menos memoria y CPU** que alternativas como OmniRouter, ideal para **Raspberry Pi o PCs de bajos recursos**.

## Características

- **Multi-proveedor**: Mistral, NVIDIA, Ollama, Groq, Google Gemini, OpenAI-compatible
- **Health checks automáticos**: Ping periódico, detección de degradación, quarantine de endpoints fallidos
- **Sticky sessions**: Mantiene afinidad por modelo/cliente (TTL configurable)
- **Ahorro de tokens (Headroom)**: Compresión inteligente de contexto con `headroom-ai` — reduce tokens de entrada hasta ~30-50% manteniendo calidad, logs de estadísticas de ahorro en tiempo real
- **Compresión HTTP**: gzip habilitada por defecto para reducir latencia de red
- **Logging estructurado**: Rotación y niveles configurables
- **Configuración en caliente**: Recarga sin reiniciar (poll interval 60s)

## Arquitectura

```
┌─────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Cliente    │────▶│   Nexus Router   │────▶│  Proveedores    │
│  (OpenAI    │     │  (Puerto 20128)  │     │  LLM APIs       │
│   compat)   │     │                  │     │                 │
└─────────────┘     └──────────────────┘     └─────────────────┘
                           │
                    ┌──────┴──────┐
                    ▼             ▼
             ┌───────────┐  ┌────────────┐
             │ lista.txt │  │ config.json│
             │(endpoints)│  │(settings)  │
             └───────────┘  └────────────┘
```

## Inicio rápido

```bash
# Clonar y entrar
git clone https://github.com/edualbercas/nexus.git
cd nexus

# Crear entorno virtual
python3 -m venv venv
source venv/bin/activate

# Instalar dependencias
pip install -r requirements.txt

# Copiar archivos de ejemplo y editar con tus keys
cp lista-ejemplo.txt lista.txt
cp config-ejemplo.json config.json
# Editar lista.txt y config.json con tus API keys reales

# Ejecutar
./run.sh
# O directamente:
python ia_router.py
```

## Dependencias (`requirements.txt`)

| Paquete | Propósito |
|---------|-----------|
| `fastapi` | Framework web ASGI para el router HTTP |
| `uvicorn[standard]` | Servidor ASGI de alto rendimiento |
| `httpx` | Cliente HTTP asíncrono para llamadas a proveedores |
| `rich` | Terminal rendering, logs bonitos y progresos |
| `textual` | Interfaz TUI interactiva (dashboard en tiempo real) |
| `headroom-ai` | **Compresión de tokens** — reduce contexto de entrada preservando semántica (ahorro 30-50%) |

> **Nota**: `headroom-ai` es opcional pero recomendado. Si no está instalado, el router funciona normal pero sin compresión de tokens (verás warning en logs).

El servidor escucha en `http://0.0.0.0:20128/v1/chat/completions` (formato OpenAI).

## Configuración

### `config.json` — Parámetros principales

| Sección | Clave | Descripción |
|---------|-------|-------------|
| `server` | `host`, `port` | Bind del servidor (default 0.0.0.0:20128) |
| `router` | `model_name`, `api_key` | Modelo por defecto y key del router (**default: `1234567812345678Nexus` — cámbialo en producción**) |
| `files` | `endpoints_list`, `blacklist`, `favorites` | Rutas a archivos de datos |
| `scanning` | `full_scan_interval_seconds` | Health check completo (default 7200s = 2h) |
| `scanning` | `probe_concurrency` | Checks paralelos (default 3) |
| `degraded_detection` | `error_rate_threshold` | Umbral para marcar degradado (default 0.8) |
| `sticky_sessions` | `ttl_seconds` | Afinidad cliente-modelo (default 3600s) |
| `logging` | `level`, `file` | Nivel y archivo de log |
| `compression` | `enabled` | Compresión gzip HTTP + Headroom tokens (default true) |

> ⚠️ **Seguridad**: El router valida la `api_key` en todos los endpoints `/v1/*`. Si no configuras una key propia en `config.json` o variable de entorno `ROUTER_API_KEY`, se usa el default `1234567812345678Nexus`. **Cámbialo obligatoriamente en producción**.

### Ahorro de Tokens con Headroom

El router integra **headroom-ai** para comprimir el contexto de conversación antes de enviarlo a los proveedores LLM:

- **Cómo funciona**: Reduce tokens de entrada eliminando redundancia semántica sin perder información clave
- **Ahorro típico**: 30-50% menos tokens en requests (menos coste, menor latencia)
- **Estadísticas en vivo**: El dashboard TUI y `/stats` muestran `% de ahorro HEADROOM` en tiempo real
- **Control**: Se activa/desactiva via `config.json → compression.enabled` o variable de entorno `HEADROOM_ENABLED`
- **Compatible**: Funciona con todos los proveedores (OpenAI, Mistral, Groq, Gemini, Ollama, etc.)
- **Fallback**: Si headroom-ai no está instalado o falla, el request se envía sin comprimir (warning en logs)

#### Tabla de ahorro estimado por tipo de contenido

| Tipo de contenido | Tokens entrada | Tokens salida | Ahorro % | Caso de uso típico |
|-------------------|----------------|---------------|----------|-------------------|
| Conversación larga (chat history) | 8,000 | 3,500–4,800 | **40–55%** | Chatbots con historial extenso |
| Código + explicación | 5,000 | 2,800–3,500 | **30–45%** | Asistentes de programación |
| Documentos técnicos / RAG | 12,000 | 6,000–8,400 | **30–50%** | QA sobre docs, manuales |
| Prompts con few-shots | 4,000 | 2,200–2,800 | **30–45%** | Clasificación, extracción |
| Texto repetitivo / logs | 10,000 | 3,000–5,000 | **50–70%** | Análisis de logs, telemetría |
| Conversación corta (<1k tokens) | 800 | 600–720 | **10–25%** | Chat simple, poca redundancia |

> **Nota**: El ahorro real depende de la redundancia semántica del input. Textos con mucha repetición, historial de chat largo o few-shots se comprimen más. El dashboard TUI muestra el `% de ahorro HEADROOM` acumulado en tiempo real.

### `lista.txt` — Endpoints (formato CSV)

```
Nombre,URL,API_KEY,estado
Mistral-1,https://api.mistral.ai/v1/chat/completions,sk-xxx,active
Groq-1,https://api.groq.com/openai/v1/chat/completions,gsk_xxx,active
```

Estados: `active`, `inactive`, `quarantine` (auto-gestionado).

### `blacklist.txt` — Modelos a ignorar

Uno por línea (nombre exacto o patrón).

### `favoritos.txt` — Modelos preferidos

Prioridad en selección cuando hay múltiples opciones.

## Uso como cliente OpenAI

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://localhost:20128/v1",
    api_key="1234567812345678Nexus"  # router api_key (default, cámbialo en config.json)
)

response = client.chat.completions.create(
    model="codex-prime-500b-it",  # o cualquier modelo disponible
    messages=[{"role": "user", "content": "Hola"}]
)
```

## Endpoints expuestos

| Método | Ruta | Descripción |
|--------|------|-------------|
| POST | `/v1/chat/completions` | Chat completions (OpenAI format) |
| GET | `/v1/models` | Lista modelos disponibles |
| GET | `/health` | Health check del router |
| GET | `/stats` | Estadísticas de endpoints |

## Variables de entorno (opcional)

```bash
export NEXUS_CONFIG=/ruta/a/config.json
export NEXUS_ENDPOINTS=/ruta/a/lista.txt
export NEXUS_LOG_LEVEL=DEBUG
export HEADROOM_ENABLED=true        # Activa/desactiva compresión de tokens (default: true)
export ROUTER_API_KEY="tu_key_segura"  # API key del router (default: 1234567812345678Nexus)
```

## Logs

- Archivo: `nexus.log` (rotación automática)
- Nivel: configurable en `config.json` (`DEBUG`, `INFO`, `WARNING`, `ERROR`)

## Filosofía del proyecto

> **Proyecto personal** — No es perfecto, **solo funcional**.

- **Objetivo**: Router ligero que **consume menos memoria y CPU** que OmniRouter, LiteLLM, y alternativas enterprise
- **Target**: Raspberry Pi 4/5, VPS pequeños (1-2 GB RAM), PCs antiguas, edge devices
- **Arquitectura**: Single-process, async I/O, sin workers extra, sin base de datos
- **Overhead**: ~30-50 MB RAM base, <1% CPU idle, escala con requests concurrentes
- **Sin dependencias pesadas**: No Redis, no Postgres, no Java/Go runtime — solo Python + libs estándar

### Inspiración / Proyectos relacionados

- **[nanobot](https://github.com/HKUDS/nanobot)** — Agente minimalista para LLM (HKUDS), referencia de arquitectura ligera

## Licencia

MIT — ver [LICENSE](LICENSE)