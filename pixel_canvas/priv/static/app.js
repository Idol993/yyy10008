// Pixel Canvas - Client-side WebSocket + CRDT Sync Layer
// Implements Phoenix Channels protocol + OT + local CRDT merge

class VectorClock {
  constructor() {
    this.clock = {};
  }

  increment(userId) {
    this.clock[userId] = (this.clock[userId] || 0) + 1;
    return { ...this.clock };
  }

  merge(remote) {
    for (const [k, v] of Object.entries(remote || {})) {
      if (!this.clock[k] || v > this.clock[k]) {
        this.clock[k] = v;
      }
    }
  }

  compare(remote) {
    const allKeys = new Set([...Object.keys(this.clock), ...Object.keys(remote || {})]);
    let hasGt = false, hasLt = false;
    for (const k of allKeys) {
      const a = this.clock[k] || 0;
      const b = remote[k] || 0;
      if (a > b) hasGt = true;
      if (a < b) hasLt = true;
    }
    if (hasGt && hasLt) return 'concurrent';
    if (hasGt) return 'gt';
    if (hasLt) return 'lt';
    return 'eq';
  }

  toJSON() {
    return { ...this.clock };
  }
}

class PixelSyncClient {
  constructor(wasmModule, canvasId, options = {}) {
    this.wasm = wasmModule;
    this.canvasId = canvasId || 'main';
    this.host = options.host || window.location.host;
    this.useSSL = options.useSSL != null ? options.useSSL : (window.location.protocol === 'https:');
    this.userId = options.userId || this._generateUserId();
    this.vectorClock = new VectorClock();
    this.vectorClock.increment(this.userId);

    this.socket = null;
    this.channel = null;
    this.connected = false;
    this.reconnectAttempts = 0;
    this.maxReconnectDelay = 10000;

    this.pendingOps = [];
    this.localHistory = [];
    this.maxHistory = 500;

    this.onReadyCb = null;
    this.onPixelUpdateCb = null;
    this.onStatusChangeCb = null;

    this._throttledRender = this._throttle(() => this._renderFrame(), 16);
    this._batchTimer = null;
    this._batchBuffer = [];
    this._lastSentOps = 0;
    this._ppsCounter = 0;
    this._ppsTimer = null;

    this.wasm.set_user_id(this.userId);
  }

  _generateUserId() {
    const bytes = new Uint8Array(16);
    crypto.getRandomValues(bytes);
    return Array.from(bytes).map(b => b.toString(16).padStart(2, '0')).join('');
  }

  onReady(cb) { this.onReadyCb = cb; }
  onPixelUpdate(cb) { this.onPixelUpdateCb = cb; }
  onStatusChange(cb) { this.onStatusChangeCb = cb; }

  connect() {
    const wsProto = this.useSSL ? 'wss' : 'ws';
    const url = `${wsProto}://${this.host}/socket/websocket?vsn=2.0.0`;

    try {
      this.socket = new WebSocket(url);
    } catch (e) {
      this._scheduleReconnect();
      return;
    }

    this.socket.onopen = () => {
      this._setStatus('connecting');
      this.reconnectAttempts = 0;
      this._joinChannel();
    };

    this.socket.onmessage = (ev) => this._handleMessage(ev);

    this.socket.onclose = () => {
      this.connected = false;
      this._setStatus('offline');
      this._scheduleReconnect();
    };

    this.socket.onerror = () => {
      this.socket?.close();
    };
  }

  disconnect() {
    this.socket?.close();
    this.socket = null;
    this.channel = null;
    this.connected = false;
  }

  _scheduleReconnect() {
    if (this.reconnectAttempts > 10) return;
    this.reconnectAttempts++;
    const delay = Math.min(1000 * Math.pow(2, this.reconnectAttempts - 1), this.maxReconnectDelay);
    setTimeout(() => this.connect(), delay);
  }

  _setStatus(status) {
    if (this.onStatusChangeCb) this.onStatusChangeCb(status);
  }

  _joinChannel() {
    const msg = [null, null, `canvas:${this.canvasId}`, 'phx_join', {}];
    this.socket.send(JSON.stringify(msg));
  }

  _handleMessage(ev) {
    let data;
    try {
      data = JSON.parse(ev.data);
    } catch { return; }

    if (!Array.isArray(data) || data.length < 5) return;
    const [joinRef, msgRef, topic, event, payload] = data;

    if (event === 'phx_reply' && payload?.status === 'ok' && topic === `canvas:${this.canvasId}`) {
      this.connected = true;
      this.channel = topic;
      this._setStatus('online');
      this._handleInitialState(payload.response);
      if (this.onReadyCb) this.onReadyCb(payload.response);
      return;
    }

    if (event === 'phx_error' || event === 'phx_close') {
      this.connected = false;
      this._setStatus('offline');
      return;
    }

    if (event === 'pixel_op') {
      this._handleRemoteOps(payload.ops || []);
      return;
    }

    if (event === 'rollback') {
      this._handleRollback(payload);
      return;
    }

    if (event === 'rate_warning') {
      console.warn('[PixelCanvas] Rate limited:', payload.reason);
      return;
    }

    if (event === 'welcome') {
      return;
    }
  }

  _handleInitialState(state) {
    if (state.snapshot) {
      try {
        const binary = this._base64ToUint8(state.snapshot);
        this.wasm.load_compressed_snapshot(binary);
      } catch (e) {
        console.error('Failed to load snapshot:', e);
      }
    }
    if (state.vector_clock) {
      this.vectorClock.merge(state.vector_clock);
    }
    if (state.user_id) {
      this.userId = state.user_id;
      this.wasm.set_user_id(this.userId);
    }
    this._triggerRender();
  }

  _handleRemoteOps(ops) {
    let applied = 0;
    for (const op of ops) {
      if (op.user_id === this.userId) continue;

      const didApply = this.wasm.apply_remote_op(
        op.x, op.y, op.color,
        op.ts || Date.now(),
        op.user_id
      );
      if (didApply) applied++;
    }
    if (applied > 0) {
      if (this.onPixelUpdateCb) this.onPixelUpdateCb(applied);
      this._triggerRender();
    }
  }

  _handleRollback(payload) {
    console.warn(`[PixelCanvas] Rollback: ${payload.count} ops reverted. Reloading snapshot.`);
    this._reloadFullSnapshot();
  }

  async _reloadFullSnapshot() {
    const resp = await fetch(`/api/canvas/${this.canvasId}/snapshot`);
    if (resp.ok) {
      const blob = await resp.blob();
      const buf = await blob.arrayBuffer();
      this.wasm.load_compressed_snapshot(new Uint8Array(buf));
      this._triggerRender();
    }
  }

  drawPixel(x, y, color) {
    const ts = Date.now();
    const didSet = this.wasm.set_pixel(x, y, color, ts);

    if (didSet) {
      const op = { x, y, color, ts, op_id: this._opId() };
      this.localHistory.push(op);
      if (this.localHistory.length > this.maxHistory) {
        this.localHistory.shift();
      }
      this._batchBuffer.push(op);
      this._scheduleBatchSend();
      this._ppsCounter++;
      this._triggerRender();
    }
    return didSet;
  }

  drawBatch(ops) {
    const ts = Date.now();
    const validOps = [];
    for (const { x, y, color } of ops) {
      if (this.wasm.set_pixel(x, y, color, ts)) {
        validOps.push({ x, y, color, ts, op_id: this._opId() });
      }
    }
    if (validOps.length > 0) {
      this.localHistory.push(...validOps);
      this._batchBuffer.push(...validOps);
      this._scheduleBatchSend();
      this._ppsCounter += validOps.length;
      this._triggerRender();
    }
    return validOps.length;
  }

  fillRect(x1, y1, x2, y2, color) {
    const ts = Date.now();
    const painted = this.wasm.fill_rect(x1, y1, x2, y2, color, ts);
    if (painted > 0) {
      const ops = [];
      const sx = Math.min(x1, x2), sy = Math.min(y1, y2);
      const ex = Math.max(x1, x2), ey = Math.max(y1, y2);
      for (let y = sy; y < ey; y++) {
        for (let x = sx; x < ex; x++) {
          ops.push({ x, y, color, ts, op_id: this._opId() });
        }
      }
      this._batchBuffer.push(...ops.slice(0, 200));
      this._scheduleBatchSend();
      this._triggerRender();
    }
    return painted;
  }

  _opId() {
    return `${this.userId}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  }

  _scheduleBatchSend() {
    if (this._batchTimer) return;
    this._batchTimer = setTimeout(() => {
      this._batchTimer = null;
      this._flushBatch();
    }, 25);
  }

  _flushBatch() {
    if (!this.connected || this._batchBuffer.length === 0) return;
    const ops = this._batchBuffer.splice(0, 200);

    if (ops.length === 1) {
      const op = ops[0];
      this._send('draw_pixel', { x: op.x, y: op.y, color: op.color });
    } else {
      this._send('draw_batch', { ops: ops.map(o => ({ x: o.x, y: o.y, color: o.color })) });
    }
    this._lastSentOps += ops.length;

    if (this._batchBuffer.length > 0) {
      this._scheduleBatchSend();
    }
  }

  _send(event, payload) {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) return;
    const msg = [null, Date.now().toString(), this.channel, event, payload];
    this.socket.send(JSON.stringify(msg));
  }

  _triggerRender() {
    this._throttledRender();
  }

  _renderFrame() {
    if (!this._canvasCtx || !this._canvasEl) return;
    const renderMs = this.wasm.render(this._canvasCtx, this._canvasEl);
    if (renderMs > 30) {
      console.warn(`[PixelCanvas] Slow render: ${renderMs.toFixed(1)}ms`);
    }
  }

  _throttle(fn, wait) {
    let last = 0, timer = null;
    return function(...args) {
      const now = Date.now();
      if (now - last >= wait) {
        last = now;
        fn.apply(this, args);
      } else if (!timer) {
        timer = setTimeout(() => {
          last = Date.now();
          timer = null;
          fn.apply(this, args);
        }, wait - (now - last));
      }
    };
  }

  attachCanvas(ctx, el) {
    this._canvasCtx = ctx;
    this._canvasEl = el;
  }

  startPpsCounter(cb) {
    this._ppsTimer = setInterval(() => {
      cb(this._ppsCounter);
      this._ppsCounter = 0;
    }, 1000);
  }

  stopPpsCounter() {
    if (this._ppsTimer) clearInterval(this._ppsTimer);
  }

  _base64ToUint8(b64) {
    const bin = atob(b64);
    const arr = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) {
      arr[i] = bin.charCodeAt(i);
    }
    return arr;
  }

  getStats() {
    return {
      connected: this.connected,
      userId: this.userId,
      pendingOps: this._batchBuffer.length,
      localHistorySize: this.localHistory.length,
      vectorClock: this.vectorClock.toJSON(),
      dirtyPixels: this.wasm.dirty_count(),
      lastRenderMs: this.wasm.last_render_time()
    };
  }
}

if (typeof window !== 'undefined') {
  window.PixelSyncClient = PixelSyncClient;
  window.VectorClock = VectorClock;
}
