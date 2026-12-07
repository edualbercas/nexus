# Nexus — AI Router & Load Balancer

Smart router for AI (LLM) endpoints with load balancing, automatic health checks, and transparent failover.

> ⚠️ **Current status**: The generated model only supports **tools/function calling**.
>
> 🚧 **Coming soon**: Embeddings support, image generation, and model classification by capability.
>
> 💡 **Philosophy**: Personal project, not perfect — **just functional**. Designed to consume **less memory and CPU** than alternatives like OmniRouter, ideal for **Raspberry Pi or low-resource PCs**.

## Features

- **Multi-provider**: Mistral, NVIDIA, Ollama, Groq, Google Gemini, OpenAI-compatible
- **Automatic health checks**: Periodic ping, degradation detection, quarantine of failed endpoints
- **Sticky sessions**: Maintains client-model affinity (configurable TTL)
- **Token savings (Headroom)**: Smart context compression with `headroom-ai` — reduces input tokens by ~30-50% preserving quality, real-time savings stats in logs
- **HTTP compression**: gzip enabled by default to reduce network latency
- **Structured logging**: Rotation and configurable levels
- **Hot config reload**: Reload without restart (poll interval 60s)

## Architecture

```
┌─────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Client     │────▶│   Nexus Router   │────▶│  Providers      │
│  (OpenAI    │     │  (Port 20128)    │     │  LLM APIs       │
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

## Quick Start

```bash
# Clone and enter
git clone https://github.com/edualbercas/nexus.git
cd nexus

# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Copy example files and edit with your keys
cp lista-ejemplo.txt lista.txt
cp config-ejemplo.json config.json
# Edit lista.txt and config.json with your real API keys

# Run
./run.sh
# Or directly:
python ia_router.py
```

## Dependencies (`requirements.txt`)

| Package | Purpose |
|---------|---------|
| `fastapi` | ASGI web framework for HTTP router |
| `uvicorn[standard]` | High-performance ASGI server |
| `httpx` | Async HTTP client for provider calls |
| `rich` | Terminal rendering, pretty logs, progress bars |
| `textual` | Interactive TUI dashboard (real-time) |
| `headroom-ai` | **Token compression** — reduces input context preserving semantics (30-50% savings) |

> **Note**: `headroom-ai` is optional but recommended. If not installed, router works normally but without token compression (warning in logs).

The server listens on `http://0.0.0.0:20128/v1/chat/completions` (OpenAI format).

## Configuration

### `config.json` — Main Parameters

| Section | Key | Description |
|---------|-----|-------------|
| `server` | `host`, `port` | Server bind (default 0.0.0.0:20128) |
| `router` | `model_name`, `api_key` | Default model and router key (**default: `1234567812345678Nexus` — change in production**) |
| `files` | `endpoints_list`, `blacklist`, `favorites` | Paths to data files |
| `scanning` | `full_scan_interval_seconds` | Full health check (default 7200s = 2h) |
| `scanning` | `probe_concurrency` | Parallel checks (default 3) |
| `degraded_detection` | `error_rate_threshold` | Threshold to mark degraded (default 0.8) |
| `sticky_sessions` | `ttl_seconds` | Client-model affinity (default 3600s) |
| `logging` | `level`, `file` | Log level and file |
| `compression` | `enabled` | gzip HTTP + Headroom tokens compression (default true) |

> ⚠️ **Security**: The router validates the `api_key` on all `/v1/*` endpoints. If you don't configure your own key in `config.json` or environment variable `ROUTER_API_KEY`, the default `1234567812345678Nexus` is used. **Change it mandatory in production**.

### Token Savings with Headroom

The router integrates **headroom-ai** to compress conversation context before sending to LLM providers:

- **How it works**: Reduces input tokens by removing semantic redundancy without losing key information
- **Typical savings**: 30-50% fewer tokens in requests (lower cost, lower latency)
- **Live stats**: TUI dashboard and `/stats` show `HEADROOM savings %` in real time
- **Control**: Enable/disable via `config.json → compression.enabled` or env var `HEADROOM_ENABLED`
- **Compatible**: Works with all providers (OpenAI, Mistral, Groq, Gemini, Ollama, etc.)
- **Fallback**: If headroom-ai not installed or fails, request sent uncompressed (warning in logs)

#### Estimated Savings by Content Type

| Content Type | Input Tokens | Output Tokens | Savings % | Typical Use Case |
|--------------|--------------|---------------|-----------|------------------|
| Long conversation (chat history) | 8,000 | 3,500–4,800 | **40–55%** | Chatbots with extensive history |
| Code + explanation | 5,000 | 2,800–3,500 | **30–45%** | Programming assistants |
| Technical docs / RAG | 12,000 | 6,000–8,400 | **30–50%** | QA on docs, manuals |
| Few-shot prompts | 4,000 | 2,200–2,800 | **30–45%** | Classification, extraction |
| Repetitive text / logs | 10,000 | 3,000–5,000 | **50–70%** | Log analysis, telemetry |
| Short conversation (<1k tokens) | 800 | 600–720 | **10–25%** | Simple chat, low redundancy |

> **Note**: Actual savings depend on semantic redundancy of input. Texts with lots of repetition, long chat history, or few-shots compress more. TUI dashboard shows accumulated `HEADROOM savings %` in real time.

### `lista.txt` — Endpoints (CSV format)

```
Name,URL,API_KEY,status
Mistral-1,https://api.mistral.ai/v1/chat/completions,sk-xxx,active
Groq-1,https://api.groq.com/openai/v1/chat/completions,gsk_xxx,active
```

Statuses: `active`, `inactive`, `quarantine` (auto-managed).

### `blacklist.txt` — Models to ignore

One per line (exact name or pattern).

### `favoritos.txt` — Preferred models

Priority in selection when multiple options available.

## Usage as OpenAI Client

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://localhost:20128/v1",
    api_key="1234567812345678Nexus"  # router api_key (default, change in config.json)
)

response = client.chat.completions.create(
    model="codex-prime-500b-it",  # or any available model
    messages=[{"role": "user", "content": "Hello"}]
)
```

## Exposed Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | `/v1/chat/completions` | Chat completions (OpenAI format) |
| GET | `/v1/models` | List available models |
| GET | `/health` | Router health check |
| GET | `/stats` | Endpoint statistics |

## Environment Variables (optional)

```bash
export NEXUS_CONFIG=/path/to/config.json
export NEXUS_ENDPOINTS=/path/to/lista.txt
export NEXUS_LOG_LEVEL=DEBUG
export HEADROOM_ENABLED=true        # Enable/disable token compression (default: true)
export ROUTER_API_KEY="your_secure_key"  # Router API key (default: 1234567812345678Nexus)
```

## Logs

- File: `nexus.log` (auto-rotation)
- Level: configurable in `config.json` (`DEBUG`, `INFO`, `WARNING`, `ERROR`)

## Project Philosophy

> **Personal project** — Not perfect, **just functional**.

- **Goal**: Lightweight router that **consumes less memory and CPU** than OmniRouter, LiteLLM, and enterprise alternatives
- **Target**: Raspberry Pi 4/5, small VPS (1-2 GB RAM), old PCs, edge devices
- **Architecture**: Single-process, async I/O, no extra workers, no database
- **Overhead**: ~30-50 MB base RAM, <1% idle CPU, scales with concurrent requests
- **No heavy dependencies**: No Redis, no Postgres, no Java/Go runtime — just Python + standard libs

### Inspiration / Related Projects

- **[nanobot](https://github.com/HKUDS/nanobot)** — Minimalist LLM agent (HKUDS), reference for lightweight architecture

## License

MIT — see [LICENSE](LICENSE)