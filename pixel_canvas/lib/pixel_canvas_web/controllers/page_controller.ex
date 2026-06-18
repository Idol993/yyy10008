defmodule PixelCanvasWeb.PageController do
  use PixelCanvasWeb, :controller

  def index(conn, _params) do
    html(conn, """
    <!DOCTYPE html>
    <html lang="en">
    <head>
      <meta charset="UTF-8">
      <meta name="viewport" content="width=device-width, initial-scale=1.0">
      <title>Collaborative Pixel Canvas</title>
      <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
          font-family: -apple-system, BlinkMacSystemFont, sans-serif;
          background: #1a1a2e;
          color: #eee;
          min-height: 100vh;
          display: flex;
          flex-direction: column;
          align-items: center;
          padding: 20px;
        }
        h1 { margin-bottom: 16px; color: #4ade80; }
        #canvas-wrapper {
          border: 2px solid #4ade80;
          border-radius: 8px;
          overflow: hidden;
          background: #fff;
        }
        #pixel-canvas { display: block; cursor: crosshair; }
        #toolbar {
          display: flex;
          gap: 12px;
          align-items: center;
          margin: 16px 0;
          padding: 12px;
          background: #16213e;
          border-radius: 8px;
        }
        #color-picker {
          width: 40px; height: 40px; border: none; border-radius: 4px; cursor: pointer;
        }
        #brush-size {
          width: 100px;
        }
        .info {
          font-size: 14px;
          background: #16213e;
          padding: 8px 16px;
          border-radius: 4px;
          margin: 4px;
        }
        #status.online { color: #4ade80; }
        #status.offline { color: #ef4444; }
        #loading {
          color: #fbbf24;
          font-size: 18px;
          padding: 20px;
        }
      </style>
    </head>
    <body>
      <h1>Collaborative Pixel Canvas (1000x1000)</h1>
      <div id="toolbar">
        <input type="color" id="color-picker" value="#4ade80">
        <label>Brush: 
          <input type="range" id="brush-size" min="1" max="20" value="1">
          <span id="brush-value">1</span>
        </label>
        <div class="info">Users: <span id="user-count">0</span></div>
        <div class="info">Status: <span id="status" class="offline">OFFLINE</span></div>
        <div class="info">Pixels/s: <span id="pps">0</span></div>
        <button id="clear-btn" style="padding: 8px 16px; background: #ef4444; color: white; border: none; border-radius: 4px; cursor: pointer;">Clear Local</button>
      </div>
      <div id="canvas-wrapper">
        <canvas id="pixel-canvas" width="1000" height="1000"></canvas>
      </div>
      <div id="loading">Loading WebAssembly renderer...</div>
      <script src="/priv/wasm/pixel_renderer.js"></script>
      <script src="/priv/static/app.js"></script>
    </body>
    </html>
    """)
  end
end
