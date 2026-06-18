// Pixel Renderer - WASM/JS fallback placeholder
// This file is loaded before main app.
// When WASM is available, it will expose window.PixelCanvasJS
// For now, the inline renderer in index.html handles everything.

// No-op placeholder to avoid 404
window.PixelCanvasJS = null;
console.log('[Render] pixel_renderer.js loaded - using fallback canvas renderer');
