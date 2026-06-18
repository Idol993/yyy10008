// ============================================================
//  Pixel Sync Client - Full implementation
//  Phoenix Channels + CRDT + OT + Offline Queue + Rollback
// ============================================================

class VectorClock {
  constructor(initial = {}) {
    this.clock = { ...initial };
  }

  clone() {
    return new VectorClock(this.clock);
  }

  increment(userId) {
    this.clock[userId] = (this.clock[userId] || 0) + 1;
    return this.clock[userId];
  }

  get(userId) {
    return this.clock[userId] || 0;
  }

  merge(remote) {
    let changed = false;
    for (const [k, v] of Object.entries(remote || {})) {
      if (!this.clock[k] || v > this.clock[k]) {
        this.clock[k] = v;
        changed = true;
      }
    }
    return changed;
  }

  compare(remote) {
    const allKeys = new Set([...Object.keys(this.clock), ...Object.keys(remote || {})]);
    let hasGt = false, hasLt = false;
    for (const k of allKeys) {
      const a = this.clock[k] || 0;
      const b = (remote && remote[k]) || 0;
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

// ============================================================
//  OpQueue - 持久化操作队列 (离线缓冲 + 发送确认)
// ============================================================
class OpQueue {
  constructor() {
    this.pending = [];      // 待发送
    this.inflight = [];     // 已发送待确认
    this.history = [];      // 已确认的历史 (用于回滚)
    this.maxHistory = 5000;
    this.nextSeq = 1;
  }

  enqueue(op) {
    op._seq = this.nextSeq++;
    op._state = 'pending';
    this.pending.push(op);
    return op._seq;
  }

  enqueueBatch(ops) {
    const seqs = [];
    for (const op of ops) {
      op._seq = this.nextSeq++;
      op._state = 'pending';
      this.pending.push(op);
      seqs.push(op._seq);
    }
    return seqs;
  }

  peekBatch(count) {
    return this.pending.slice(0, count);
  }

  markSending(seqs) {
    const seqSet = new Set(seqs);
    const sent = [];
    this.pending = this.pending.filter(op => {
      if (seqSet.has(op._seq)) {
        op._state = 'inflight';
        op._sentAt = Date.now();
        this.inflight.push(op);
        sent.push(op);
        return false;
      }
      return true;
    });
    return sent;
  }

  ack(seq) {
    const idx = this.inflight.findIndex(o => o._seq === seq);
    if (idx >= 0) {
      const op = this.inflight.splice(idx, 1)[0];
      op._state = 'confirmed';
      this.history.push(op);
      if (this.history.length > this.maxHistory) {
        this.history.shift();
      }
      return op;
    }
    return null;
  }

  nack(seqs, reason) {
    // 服务器拒绝 -> 退回pending或丢弃 (根据reason)
    if (reason === 'stale' || reason === 'rate_limited') {
      // 限流或过时: 丢弃本地操作, 需要回滚画面
      const seqSet = new Set(seqs);
      const rejected = [];
      this.inflight = this.inflight.filter(op => {
        if (seqSet.has(op._seq)) {
          rejected.push(op);
          return false;
        }
        return true;
      });
      this.pending = this.pending.filter(op => !seqSet.has(op._seq));
      return rejected;
    }
    // 其他: 退回pending重试
    const seqSet = new Set(seqs);
    this.inflight = this.inflight.filter(op => {
      if (seqSet.has(op._seq)) {
        op._state = 'pending';
        this.pending.unshift(op);
        return false;
      }
      return true;
    });
    return [];
  }

  // 获取所有未确认操作 (用于重连后重发)
  rescheduleAll() {
    for (const op of this.inflight) {
      op._state = 'pending';
      this.pending.unshift(op);
    }
    this.inflight = [];
  }

  // 根据服务器向量时钟确认操作：所有 VC 在 serverVC 之前的操作都标记为已确认
  // 对于自己的操作，比较自己的 counter
  confirmByServerVC(serverVC, userId) {
    const confirmed = [];
    const serverSeq = serverVC[userId] || 0;

    // 检查 inflight
    const stillInflight = [];
    for (const op of this.inflight) {
      const opSeq = op.vector_clock && op.vector_clock[userId] ? op.vector_clock[userId] : 0;
      if (opSeq > 0 && opSeq <= serverSeq) {
        op._state = 'confirmed';
        this.history.push(op);
        confirmed.push(op);
      } else {
        stillInflight.push(op);
      }
    }
    this.inflight = stillInflight;

    // 检查 pending (可能有些还没发但已经被服务器确认了)
    const stillPending = [];
    for (const op of this.pending) {
      const opSeq = op.vector_clock && op.vector_clock[userId] ? op.vector_clock[userId] : 0;
      if (opSeq > 0 && opSeq <= serverSeq) {
        op._state = 'confirmed';
        this.history.push(op);
        confirmed.push(op);
      } else {
        stillPending.push(op);
      }
    }
    this.pending = stillPending;

    // 限制 history 大小
    if (this.history.length > this.maxHistory) {
      this.history = this.history.slice(-this.maxHistory);
    }

    return confirmed;
  }

  // 按用户删除操作 (用于回滚时清除对应用户的待发/在途)
  removeByUser(userId) {
    const removed = [];
    const filterFn = op => {
      if (op.user_id === userId) {
        removed.push(op);
        return false;
      }
      return true;
    };
    this.pending = this.pending.filter(filterFn);
    this.inflight = this.inflight.filter(filterFn);
    return removed;
  }

  // 清空所有待发送操作 (用于回滚后不再发送违规内容)
  clearPending() {
    const count = this.pending.length + this.inflight.length;
    this.pending = [];
    this.inflight = [];
    return count;
  }

  pendingCount() {
    return this.pending.length + this.inflight.length;
  }

  hasPending() {
    return this.pending.length > 0;
  }

  // 获取从指定向量时钟之后的所有操作
  getOpsAfter(vc) {
    const result = [];
    const allOps = [...this.history, ...this.inflight, ...this.pending];
    for (const op of allOps) {
      const opVC = op.vector_clock || {};
      if (this._isAfter(opVC, vc)) {
        result.push(op);
      }
    }
    return result;
  }

  _isAfter(a, b) {
    for (const k of Object.keys(a)) {
      if (a[k] > (b[k] || 0)) return true;
    }
    return false;
  }
}

// ============================================================
//  PixelSyncClient - 主客户端
// ============================================================
class PixelSyncClient {
  constructor(renderer, canvasId, options = {}) {
    this.renderer = renderer;
    this.canvasId = canvasId || 'main';
    this.host = options.host || window.location.host;
    this.useSSL = options.useSSL != null ? options.useSSL : (window.location.protocol === 'https:');
    this.userId = options.userId || this._generateUserId();

    this.vectorClock = new VectorClock();
    this.serverVC = new VectorClock();

    this.socket = null;
    this.channel = null;
    this.connected = false;
    this.channelJoined = false;
    this.reconnectAttempts = 0;
    this.maxReconnectDelay = 30000;
    this._reconnectTimer = null;
    this._destroyed = false;

    this.opQueue = new OpQueue();
    this._sendTimer = null;
    this._sendInterval = 33; // ~30 FPS send rate

    this.userCount = 0;

    this._onReady = null;
    this._onPixelUpdate = null;
    this._onStatusChange = null;
    this._onRateWarning = null;
    this._onRollback = null;

    this._renderTimer = null;
    this._renderPending = false;
    this._lastRenderMs = 0;

    this._msgRef = 1;
    this._pendingRefs = new Map(); // ref -> { opIds, resolve }
    this._joinRef = null;

    // 启动发送循环
    this._startSendLoop();

    // 启动渲染循环
    this._startRenderLoop();
  }

  _generateUserId() {
    const bytes = new Uint8Array(8);
    crypto.getRandomValues(bytes);
    return Array.from(bytes).map(b => b.toString(16).padStart(2, '0')).join('');
  }

  // --- 事件 ---
  onReady(cb) { this._onReady = cb; }
  onPixelUpdate(cb) { this._onPixelUpdate = cb; }
  onStatusChange(cb) { this._onStatusChange = cb; }
  onRateWarning(cb) { this._onRateWarning = cb; }
  onRollback(cb) { this._onRollback = cb; }

  // --- 连接管理 ---
  connect() {
    if (this._destroyed) return;
    if (this.socket) {
      try { this.socket.close(); } catch {}
    }

    this._setStatus('connecting');

    const wsProto = this.useSSL ? 'wss' : 'ws';
    const url = `${wsProto}://${this.host}/socket/websocket?vsn=2.0.0&user_id=${encodeURIComponent(this.userId)}`;

    try {
      this.socket = new WebSocket(url);
    } catch (e) {
      this._scheduleReconnect();
      return;
    }

    this.socket.onopen = () => {
      this.reconnectAttempts = 0;
      this._joinChannel();
    };

    this.socket.onmessage = ev => this._handleMessage(ev);

    this.socket.onclose = () => {
      this.connected = false;
      this.channelJoined = false;
      this._setStatus('offline');
      // 将所有inflight退回pending
      this.opQueue.rescheduleAll();
      this._scheduleReconnect();
    };

    this.socket.onerror = () => {
      // 错误会触发close, 不需要额外处理
    };
  }

  disconnect() {
    if (this._reconnectTimer) {
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = null;
    }
    this._destroyed = false;
    this.channelJoined = false;
    this.connected = false;
    this._setStatus('offline');
    if (this.socket) {
      try { this.socket.close(); } catch {}
      this.socket = null;
    }
  }

  destroy() {
    this._destroyed = true;
    this.disconnect();
  }

  _scheduleReconnect() {
    if (this._destroyed) return;
    if (this._reconnectTimer) return;
    this.reconnectAttempts++;
    const delay = Math.min(500 * Math.pow(2, Math.min(this.reconnectAttempts - 1, 6)), this.maxReconnectDelay);
    this._reconnectTimer = setTimeout(() => {
      this._reconnectTimer = null;
      this.connect();
    }, delay);
  }

  _setStatus(status) {
    if (this._onStatusChange) this._onStatusChange(status);
  }

  // --- Phoenix Channel 协议 ---
  _joinChannel() {
    const topic = `canvas:${this.canvasId}`;
    const ref = this._nextRef();
    this._joinRef = ref.toString();
    const msg = [this._joinRef, this._joinRef, topic, 'phx_join', {}];
    this.socket.send(JSON.stringify(msg));
  }

  _nextRef() {
    return this._msgRef++;
  }

  _send(topic, event, payload) {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN || !this.channelJoined) {
      return null;
    }
    const ref = this._nextRef().toString();
    const msg = [this._joinRef, ref, topic, event, payload];
    try {
      this.socket.send(JSON.stringify(msg));
      return ref;
    } catch {
      return null;
    }
  }

  _handleMessage(ev) {
    let data;
    try { data = JSON.parse(ev.data); }
    catch { return; }
    if (!Array.isArray(data) || data.length < 5) return;

    const [joinRef, msgRef, topic, event, payload] = data;

    // --- Channel 加入成功 ---
    const msgRefStr = String(msgRef);
    if (event === 'phx_reply' && msgRefStr === this._joinRef && payload?.status === 'ok') {
      this.connected = true;
      this.channelJoined = true;
      this._setStatus('online');
      this._handleInitialState(payload.response || {});
      if (this._onReady) this._onReady(payload.response || {});

      // 补发离线期间的操作
      this._flushPendingOps();
      return;
    }

    if (event === 'phx_error' || event === 'phx_close') {
      this.channelJoined = false;
      return;
    }

    // --- 心跳回包 ---
    if (event === 'phx_reply' && payload?.status === 'ok' && this._pendingRefs.has(msgRefStr)) {
      const pending = this._pendingRefs.get(msgRefStr);
      if (pending.resolve) pending.resolve(payload.response);
      this._pendingRefs.delete(msgRefStr);
      return;
    }

    // --- 操作事件 ---
    if (event === 'pixel_op' && topic === `canvas:${this.canvasId}`) {
      this._handleRemoteOps(payload.ops || []);
      return;
    }

    // --- 回滚 ---
    if (event === 'rollback' && topic === `canvas:${this.canvasId}`) {
      this._handleRollback(payload);
      return;
    }

    // --- 限流警告 ---
    if (event === 'rate_warning' && topic === `canvas:${this.canvasId}`) {
      if (this._onRateWarning) this._onRateWarning(payload.reason || 'unknown');
      return;
    }

    // --- 用户数变化 ---
    if (event === 'user_count' && topic === `canvas:${this.canvasId}`) {
      this.userCount = payload.count || 0;
      return;
    }

    // --- draw_pixel / draw_batch 回包 ---
    if (event === 'phx_reply' && payload && this._pendingRefs.has(msgRefStr)) {
      const pending = this._pendingRefs.get(msgRefStr);
      this._pendingRefs.delete(msgRefStr);

      if (payload.status === 'ok') {
        // 更新服务器VC，自动确认
        if (payload.response && payload.response.vector_clock) {
          this.serverVC.merge(payload.response.vector_clock);
          this._confirmByServerVC();
        }
        // 也按opSeqs确认 (双重保险)
        if (pending.opSeqs && pending.opSeqs.length > 0) {
          for (const seq of pending.opSeqs) {
            this.opQueue.ack(seq);
          }
        }
      } else if (payload.status === 'error') {
        const reason = payload.response?.code || 'error';
        console.warn(`[Sync] Server rejected ops: ${reason}`);
        if (pending.opSeqs && pending.opSeqs.length > 0) {
          const rejected = this.opQueue.nack(pending.opSeqs, reason);
          // 如果是被拒绝的操作, 本地画面需要回滚到一致状态
          if (rejected && rejected.length > 0 && (reason === 'stale' || reason === 'rate_limited')) {
            this._rollbackLocalOps(rejected);
          }
        }
      }
      return;
    }

    if (event === 'presence_diff' || event === 'presence_state') {
      // 可选: 在线人数
      return;
    }
  }

  _handleInitialState(state) {
    if (state.user_id) {
      this.userId = state.user_id;
    }
    if (state.vector_clock) {
      this.serverVC.merge(state.vector_clock);
      this.vectorClock.merge(state.vector_clock);
      this._confirmByServerVC();
    }
    if (state.stats) {
      this.userCount = state.stats.user_count || 0;
    }
    if (state.snapshot) {
      try {
        const binary = this._base64ToUint8(state.snapshot);
        this._loadSnapshot(binary);
      } catch (e) {
        console.warn('Failed to parse snapshot, will fetch fresh:', e);
        this._fetchFullSnapshot();
      }
    } else {
      // 没有snapshot就请求一次
      this._fetchFullSnapshot();
    }

    this._triggerRender();
  }

  // 根据服务器VC自动确认操作
  _confirmByServerVC() {
    const confirmed = this.opQueue.confirmByServerVC(this.serverVC.clock, this.userId);
    if (confirmed.length > 0) {
      console.debug(`[Sync] Confirmed ${confirmed.length} ops by server VC`);
    }
    return confirmed.length;
  }

  _fetchFullSnapshot() {
    fetch(`/api/canvas/${this.canvasId}/snapshot`)
      .then(r => r.ok ? r.blob() : null)
      .then(blob => {
        if (!blob) return;
        return blob.arrayBuffer();
      })
      .then(buf => {
        if (buf) this._loadSnapshot(new Uint8Array(buf));
      })
      .catch(e => console.warn('Failed to fetch snapshot:', e));
  }

  _loadSnapshot(compressed) {
    // 尝试加载压缩快照
    const fn = this.renderer.load_compressed_snapshot;
    if (fn) {
      const result = fn.call(this.renderer, compressed);
      if (result && typeof result.then === 'function') {
        // async
        result.then(loaded => {
          if (loaded) this._triggerRender();
        }).catch(() => {});
        return true;
      } else if (result) {
        this._triggerRender();
        return true;
      }
    }

    // 失败则先把画布变白（简单起见）
    console.log('[Sync] Snapshot load via renderer failed, will build from ops');
    return false;
  }

  // --- 绘制 API ---
  drawPixel(x, y, color) {
    if (x < 0 || x >= 1000 || y < 0 || y >= 1000) return false;

    this.vectorClock.increment(this.userId);
    const op = {
      type: 'set_pixel',
      x: x | 0,
      y: y | 0,
      color,
      user_id: this.userId,
      timestamp: Date.now(),
      vector_clock: { ...this.vectorClock.clock }
    };

    // 本地立即绘制
    const didRender = this._localApply(op);
    if (!didRender) return false;

    // 加入队列
    this.opQueue.enqueue(op);
    this._scheduleSend();
    this._triggerRender();

    return true;
  }

  drawBatch(ops) {
    if (!ops || ops.length === 0) return 0;
    let applied = 0;

    const batch = [];
    for (const { x, y, color } of ops) {
      if (x < 0 || x >= 1000 || y < 0 || y >= 1000) continue;
      this.vectorClock.increment(this.userId);
      const op = {
        type: 'set_pixel',
        x: x | 0,
        y: y | 0,
        color,
        user_id: this.userId,
        timestamp: Date.now(),
        vector_clock: { ...this.vectorClock.clock }
      };
      if (this._localApply(op)) {
        batch.push(op);
        applied++;
      }
    }

    if (batch.length > 0) {
      this.opQueue.enqueueBatch(batch);
      this._scheduleSend();
      this._triggerRender();
    }
    return applied;
  }

  fillRect(x1, y1, x2, y2, color) {
    const sx = Math.max(0, Math.min(x1, x2));
    const sy = Math.max(0, Math.min(y1, y2));
    const ex = Math.min(1000, Math.max(x1, x2));
    const ey = Math.min(1000, Math.max(y1, y2));

    const ops = [];
    for (let y = sy; y < ey; y++) {
      for (let x = sx; x < ex; x++) {
        this.vectorClock.increment(this.userId);
        const op = {
          type: 'set_pixel',
          x, y, color,
          user_id: this.userId,
          timestamp: Date.now(),
          vector_clock: { ...this.vectorClock.clock }
        };
        this._localApply(op);
        ops.push(op);
      }
    }

    if (ops.length > 0) {
      this.opQueue.enqueueBatch(ops);
      this._scheduleSend();
      this._triggerRender();
    }
    return ops.length;
  }

  _localApply(op) {
    const fn = this.renderer.set_pixel || this.renderer.setPixel;
    if (!fn) return false;
    const result = fn.call(this.renderer, op.x, op.y, op.color, op.timestamp, op.user_id);
    if (result && this._ppsCb) this._ppsCount = (this._ppsCount || 0) + 1;
    return result;
  }

  // --- 远程操作处理 ---
  _handleRemoteOps(ops) {
    let applied = 0;
    let skipped = 0;

    for (const op of ops) {
      // 跳过自己的操作 (服务器也会广播回来用于确认)
      if (op.user_id === this.userId) {
        // 这是我们自己的操作被服务器确认了
        // 用op_id来匹配确认
        if (op.op_id) {
          // 简单起见，忽略自己的回包（因为我们是批量确认的）
        }
        skipped++;
        continue;
      }

      // 用 VC 判断是否需要应用
      const opVC = op.vector_clock || {};
      const cmp = this.vectorClock.compare(opVC);

      // 应用到本地
      const didApply = this.renderer.apply_remote_op
        ? this.renderer.apply_remote_op(op.x, op.y, op.color, op.ts || op.timestamp || Date.now(), op.user_id)
        : this._localApply({ ...op, timestamp: op.ts || op.timestamp });

      if (didApply) applied++;

      // 合并向量时钟
      this.vectorClock.merge(opVC);
      this.serverVC.merge(opVC);
    }

    if (applied > 0) {
      if (this._onPixelUpdate) this._onPixelUpdate(applied);
      this._triggerRender();
    }

    // 每次收到远程操作后都检查确认
    this._confirmByServerVC();

    return { applied, skipped };
  }

  // --- 回滚处理 ---
  _handleRollback(payload) {
    const count = payload.count || 0;
    const rollbackUserId = payload.user_id;
    const reason = payload.reason || 'server_rollback';
    console.warn(`[Sync] Server rollback: ${count} ops reverted, user=${rollbackUserId}, reason=${reason}`);

    // 清除待发队列中被回滚用户的操作 (避免继续发违规内容)
    if (rollbackUserId) {
      const removed = this.opQueue.removeByUser(rollbackUserId);
      console.log(`[Sync] Removed ${removed.length} pending ops from rolled-back user`);
    } else {
      // 全量回滚，清空所有待发
      this.opQueue.clearPending();
    }

    // 通知上层
    if (this._onRollback) this._onRollback(count, rollbackUserId, reason);

    // 重新拉取完整快照，恢复到服务器一致状态
    this._fetchFullSnapshot();
  }

  _rollbackLocalOps(rejectedOps) {
    // 被服务器拒绝的操作 -> 本地撤销，重拉快照保证一致
    console.log(`[Sync] Rolling back ${rejectedOps.length} rejected local ops, fetching fresh snapshot`);
    if (this._onRollback) this._onRollback(rejectedOps.length, this.userId, 'rejected');
    // 重新拉取快照，确保本地与服务器一致
    this._fetchFullSnapshot();
    // 同时刷新向量时钟为服务器版本
    // (实际应该用CRDT回滚，这里简化为重拉以保证最终一致)
  }

  // --- 发送循环 ---
  _startSendLoop() {
    // 固定33ms发一批，避免发送太频繁
  }

  _scheduleSend() {
    if (this._sendTimer) return;
    this._sendTimer = setTimeout(() => {
      this._sendTimer = null;
      this._flushPendingOps();
    }, this._sendInterval);
  }

  _flushPendingOps() {
    if (!this.channelJoined || !this.opQueue.hasPending()) return;

    // 每批最多发 50 个像素操作 (避免单帧过大)
    const batch = this.opQueue.peekBatch(50);
    if (batch.length === 0) return;

    const seqs = batch.map(o => o._seq);
    const opData = batch.map(o => ({
      x: o.x, y: o.y, color: o.color,
      timestamp: o.timestamp,
      vector_clock: o.vector_clock
    }));

    let ref;
    if (batch.length === 1) {
      ref = this._send(
        `canvas:${this.canvasId}`,
        'draw_pixel',
        { x: opData[0].x, y: opData[0].y, color: opData[0].color, vc: opData[0].vector_clock }
      );
    } else {
      ref = this._send(
        `canvas:${this.canvasId}`,
        'draw_batch',
        { ops: opData }
      );
    }

    if (ref) {
      this.opQueue.markSending(seqs);
      this._pendingRefs.set(ref.toString(), { opSeqs: seqs });
    } else {
      // 发送失败, 退回
      // 已经在队列里了，等重连后会重发
    }

    // 如果还有更多，继续调度
    if (this.opQueue.hasPending()) {
      this._scheduleSend();
    }
  }

  // --- 渲染循环 ---
  _startRenderLoop() {
    // requestAnimationFrame 驱动
    const loop = () => {
      if (this._renderPending) {
        this._doRender();
        this._renderPending = false;
      }
      requestAnimationFrame(loop);
    };
    requestAnimationFrame(loop);
  }

  _triggerRender() {
    this._renderPending = true;
  }

  _doRender() {
    const start = performance.now();
    if (this._canvasCtx && this._canvasEl) {
      this.renderer.render?.(this._canvasCtx, this._canvasEl);
    } else if (this._canvasCtx) {
      // fallback: 直接操作ctx
    }
    this._lastRenderMs = performance.now() - start;
  }

  attachCanvas(ctx, el) {
    this._canvasCtx = ctx;
    this._canvasEl = el;
  }

  startPpsCounter(cb) {
    this._ppsCb = cb;
    this._ppsCount = 0;
    this._ppsTimer = setInterval(() => {
      cb(this._ppsCount || 0);
      this._ppsCount = 0;
    }, 1000);
  }

  stopPpsCounter() {
    if (this._ppsTimer) clearInterval(this._ppsTimer);
  }

  // --- 工具 ---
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
      pendingOps: this.opQueue.pendingCount(),
      vectorClock: this.vectorClock.toJSON(),
      serverVectorClock: this.serverVC.toJSON(),
      userCount: this.userCount,
      lastRenderMs: this._lastRenderMs
    };
  }
}

// 导出
if (typeof window !== 'undefined') {
  window.PixelSyncClient = PixelSyncClient;
  window.VectorClock = VectorClock;
  window.OpQueue = OpQueue;
}
if (typeof module !== 'undefined' && module.exports) {
  module.exports = { PixelSyncClient, VectorClock, OpQueue };
}
