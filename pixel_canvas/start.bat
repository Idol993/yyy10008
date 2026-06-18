@echo off
setlocal enabledelayedexpansion

echo === Pixel Canvas Collaborative Editor ===
echo.

where mix >nul 2>&1
if %errorlevel% neq 0 (
    echo ERROR: Elixir/mix not found. Please install Elixir 1.15+.
    exit /b 1
)

echo [1/3] Installing Elixir dependencies...
call mix deps.get

echo.
echo [2/3] Compiling Elixir backend...
call mix compile

echo.
echo [3/3] Starting Phoenix server on http://localhost:4000...
call mix phx.server
