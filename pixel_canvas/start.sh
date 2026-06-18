#!/bin/bash
set -e

echo "=== Pixel Canvas Collaborative Editor ==="
echo ""

cd "$(dirname "$0")"

if ! command -v mix &> /dev/null; then
    echo "ERROR: Elixir/mix not found. Please install Elixir 1.15+."
    exit 1
fi

echo "[1/4] Installing Elixir dependencies..."
mix deps.get

echo ""
echo "[2/4] Compiling Elixir backend..."
mix compile

if [ -d "wasm" ]; then
    if command -v wasm-pack &> /dev/null; then
        echo ""
        echo "[3/4] Building Rust/WASM frontend..."
        cd wasm
        wasm-pack build --target web --out-dir ../priv/wasm --release
        cd ..
    else
        echo ""
        echo "[3/4] SKIP: wasm-pack not found. Install: cargo install wasm-pack"
        echo "       Using pre-built WASM placeholder..."
        mkdir -p priv/wasm
        cat > priv/wasm/pixel_renderer.js << 'EOF'
// WASM placeholder - build with: wasm-pack build --target web
export default async function() { return {}; }
EOF
    fi
fi

echo ""
echo "[4/4] Starting Phoenix server on http://localhost:4000..."
mix phx.server
