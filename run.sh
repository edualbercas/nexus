#!/usr/bin/env bash
# Nexus Gateway - Ejecutar servidor de enrutamiento de modelos de IA
set -euo pipefail

# Directorio base del script (funciona sin importar el directorio de trabajo)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

VENV_DIR="$SCRIPT_DIR/venv"

# Verificar que el entorno virtual existe en el proyecto
if [ -d "$VENV_DIR" ]; then
    echo "🔵 Activando entorno virtual ($VENV_DIR)..."
    # shellcheck disable=SC1091
    source "$VENV_DIR/bin/activate"
else
    echo "⚠️  Entorno virtual no encontrado en $VENV_DIR"
    echo "🔧 Creando entorno virtual en $VENV_DIR..."
    python3 -m venv "$VENV_DIR"
    # shellcheck disable=SC1091
    source "$VENV_DIR/bin/activate"
    echo "⬆️  Actualizando pip..."
    pip install --upgrade pip
    if [ -f "$SCRIPT_DIR/requirements.txt" ]; then
        echo "📦 Instalando dependencias desde requirements.txt..."
        pip install -r "$SCRIPT_DIR/requirements.txt"
    else
        echo "📦 Instalando dependencias por defecto..."
        pip install fastapi uvicorn httpx rich textual headroom-ai
    fi
    echo "✅ Entorno virtual listo en $VENV_DIR"
fi

# Verificar que lista.txt existe
if [ ! -f "$SCRIPT_DIR/lista.txt" ]; then
    echo "⚠️  Archivo $SCRIPT_DIR/lista.txt no encontrado"
    echo "📝 Creando ejemplo..."
    cat > "$SCRIPT_DIR/lista.txt" << 'EOF'
# IA Model Endpoints List
# Format: name,endpoint_url,api_key,status
# The program reads this file and uses available model endpoints

# Example entries (reemplazar con tus keys reales):
# HuggingFace FLUX,https://router.huggingface.co/hf-inference/models/black-forest-labs/FLUX.1-schnell,TU_HF_TOKEN_AQUI,active
# OpenRouter,https://openrouter.ai/api/v1/chat/completions,TU_OPENROUTER_KEY_AQUI,active
# Z.ai,https://api.z.ai/api/paas/v4/chat/completions,TU_ZAI_KEY_AQUI,active
EOF
fi

echo "Iniciando Nexus Gateway (servidor HTTP en puerto 20128 + interfaz TUI Textual)..."
echo "Si deseas solo el servidor HTTP, usa: $VENV_DIR/bin/uvicorn ia_router:app --host 0.0.0.0 --port 20128"

# Configuración de logging
export LOG_LEVEL=INFO
export LOG_FILE=nexus.log

# Ejecutar la aplicación integrada (arranca el servidor en background y la UI en primer plano)
# El router es un servicio: no escribe logs ni errores en la terminal desde
# la que se inicia. Las respuestas HTTP siguen devolviendo sus códigos y
# cuerpos normalmente.
export LD_LIBRARY_PATH=/usr/lib
exec "$VENV_DIR/bin/python3" "$SCRIPT_DIR/ia_router.py"
