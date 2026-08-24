(() => {
  'use strict';

  const $ = (selector, root = document) => root.querySelector(selector);
  const state = {
    socket: null,
    reconnectTimer: null,
    reconnectAttempts: 0,
    itemNumber: 0,
    previousInventory: {},
    eventCount: 0,
    refreshing: false
  };

  const productPrices = {
    'product-1': 29.99,
    'product-2': 19.50,
    'product-3': 42.00
  };

  const currencySymbols = { USD: '$', EUR: '€', GBP: '£' };

  function escapeHtml(value) {
    return String(value)
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;')
      .replaceAll("'", '&#039;');
  }

  function formatNumber(value, maximumFractionDigits = 0) {
    return new Intl.NumberFormat(undefined, { maximumFractionDigits }).format(Number(value) || 0);
  }

  function formatDuration(milliseconds) {
    const value = Number(milliseconds) || 0;
    if (value < 1000) return `${Math.round(value)}ms`;
    const seconds = Math.floor(value / 1000);
    const hours = Math.floor(seconds / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    if (hours) return `${hours}h ${minutes}m`;
    if (minutes) return `${minutes}m ${seconds % 60}s`;
    return `${seconds}s`;
  }

  function shortId(id) {
    if (!id) return '—';
    const value = String(id);
    return value.length > 14 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value;
  }

  function createItemRow(productId = 'product-1', quantity = 1, price = productPrices[productId]) {
    const rowId = ++state.itemNumber;
    const row = document.createElement('div');
    row.className = 'item-row';
    row.dataset.rowId = rowId;
    row.innerHTML = `
      <label>
        <span>Product</span>
        <select class="item-product" aria-label="Product">
          ${Object.keys(productPrices).map(id => `<option value="${id}" ${id === productId ? 'selected' : ''}>${id}</option>`).join('')}
        </select>
      </label>
      <label>
        <span>Quantity</span>
        <input class="item-quantity" type="number" min="1" step="1" value="${quantity}" required aria-label="Quantity">
      </label>
      <label>
        <span>Unit price</span>
        <input class="item-price" type="number" min="0" step="0.01" value="${Number(price).toFixed(2)}" required aria-label="Unit price">
      </label>
      <button class="remove-item" type="button" aria-label="Remove item">×</button>
    `;

    $('.item-product', row).addEventListener('change', (event) => {
      $('.item-price', row).value = productPrices[event.target.value].toFixed(2);
      updateTotal();
    });
    row.addEventListener('input', updateTotal);
    $('.remove-item', row).addEventListener('click', () => {
      if ($('#items').children.length === 1) return;
      row.remove();
      updateTotal();
    });

    $('#items').appendChild(row);
    updateTotal();
  }

  function updateTotal() {
    const total = [...document.querySelectorAll('.item-row')].reduce((sum, row) => {
      const quantity = Number($('.item-quantity', row).value) || 0;
      const price = Number($('.item-price', row).value) || 0;
      return sum + quantity * price;
    }, 0);
    $('#order-total').textContent = total.toFixed(2);
    $('#total-currency').textContent = currencySymbols[$('#currency').value] || '';
  }

  function getOrderPayload() {
    const items = [...document.querySelectorAll('.item-row')].map(row => ({
      productId: $('.item-product', row).value,
      quantity: Number($('.item-quantity', row).value),
      price: Number($('.item-price', row).value)
    }));
    const total = items.reduce((sum, item) => sum + item.quantity * item.price, 0);
    return {
      customerId: $('#customer-id').value.trim(),
      items,
      total: Number(total.toFixed(2)),
      currency: $('#currency').value
    };
  }

  async function submitOrder(event) {
    event.preventDefault();
    const button = $('#submit-order');
    const message = $('#form-message');
    const payload = getOrderPayload();

    message.className = 'form-message';
    if (!payload.customerId || !payload.items.length || payload.items.some(item => item.quantity < 1 || item.price < 0)) {
      showFormMessage('Check the customer and line item values before publishing.', 'error');
      return;
    }

    button.disabled = true;
    button.querySelector('span').textContent = 'Publishing…';
    pulseFlow('flow-api');
    addEventEntry({ type: 'api-request', label: 'POST /api/orders', detail: `Producing order for ${payload.customerId}` });

    const correlationId = typeof crypto.randomUUID === 'function'
      ? crypto.randomUUID()
      : `dashboard-${Date.now()}`;

    try {
      const response = await fetch('/api/orders', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Correlation-ID': correlationId },
        body: JSON.stringify(payload)
      });
      const body = await response.json();
      if (!response.ok) throw new Error(body.message || `Request failed (${response.status})`);

      showFormMessage(`Accepted ${shortId(body.orderId)} · correlation ${shortId(body.correlationId)}`, 'success');
      addEventEntry({ type: 'api-accepted', label: 'Order accepted · HTTP 202', detail: `order ${body.orderId}`, timestamp: Date.now() });
      await refreshSnapshots();
    } catch (error) {
      showFormMessage(error.message, 'error');
      addEventEntry({ type: 'job-failed', label: 'Order rejected', detail: error.message, timestamp: Date.now() });
    } finally {
      button.disabled = false;
      button.querySelector('span').textContent = 'Publish order';
    }
  }

  function showFormMessage(text, type) {
    const message = $('#form-message');
    message.textContent = text;
    message.className = `form-message ${type}`;
  }

  function connectSocket() {
    if (state.socket && state.socket.readyState < 2) return;
    const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const userId = encodeURIComponent($('#customer-id').value.trim() || 'dashboard-viewer');
    const socket = new WebSocket(`${protocol}//${location.host}/?userId=${userId}`);
    state.socket = socket;
    setConnection('connecting', 'Connecting');

    socket.addEventListener('open', () => {
      state.reconnectAttempts = 0;
      setConnection('online', 'Live');
    });

    socket.addEventListener('message', (event) => {
      try {
        handleRealtimeMessage(JSON.parse(event.data));
      } catch (error) {
        console.warn('Ignored malformed real-time message', error);
      }
    });

    socket.addEventListener('close', () => {
      if (state.socket !== socket) return;
      setConnection('offline', 'Reconnecting');
      const delay = Math.min(1000 * (2 ** state.reconnectAttempts++), 15000);
      clearTimeout(state.reconnectTimer);
      state.reconnectTimer = setTimeout(connectSocket, delay);
    });

    socket.addEventListener('error', () => socket.close());
  }

  function setConnection(status, label) {
    const pill = $('#connection-pill');
    pill.className = `connection-pill ${status}`;
    $('#connection-label').textContent = label;
  }

  function handleRealtimeMessage(message) {
    if (message.type === 'connected' || message.type === 'subscribed') return;

    const description = describeMessage(message);
    addEventEntry({ ...message, ...description });
    highlightMessage(message);

    if (message.type === 'event-published' || message.type.startsWith('job-')) {
      window.setTimeout(refreshSnapshots, 250);
    }
  }

  function describeMessage(message) {
    if (message.type === 'event-published') {
      return {
        label: message.event?.type || 'event.published',
        detail: `${message.topic} topic · ${message.event?.metadata?.source || 'unknown producer'}`
      };
    }
    if (message.type === 'job-added') {
      return { label: message.jobName || 'Job queued', detail: `${message.queue} · job ${shortId(message.jobId)}` };
    }
    if (message.type === 'job-completed') {
      return { label: 'Job completed', detail: `${message.queue} · ${formatDuration(message.duration)}` };
    }
    if (message.type === 'job-failed') {
      return { label: 'Job failed', detail: `${message.queue} · ${message.error || 'unknown error'}` };
    }
    if (message.type === 'message-processed') {
      return { label: message.success ? 'Message consumed' : 'Consumer failed', detail: `${message.topic} · ${formatDuration(message.duration)}` };
    }
    if (message.type === 'payment-confirmation') {
      return { label: 'Payment confirmation pushed', detail: `order ${shortId(message.orderId)}` };
    }
    if (message.type === 'order-status-update') {
      return { label: 'Order status pushed', detail: `${shortId(message.orderId)} · ${message.status}` };
    }
    return { label: message.type || 'System message', detail: 'WebSocket message' };
  }

  function eventClass(type) {
    if (type === 'job-failed') return 'error';
    if (type === 'job-completed' || type === 'api-accepted') return 'success';
    if (type?.startsWith('job-')) return 'job';
    return 'event';
  }

  function addEventEntry(message) {
    const empty = $('#event-empty');
    if (empty) empty.remove();

    const entry = document.createElement('div');
    entry.className = `event-entry ${eventClass(message.type)}`;
    const time = new Date(message.timestamp || Date.now()).toLocaleTimeString([], {
      hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false
    });
    entry.innerHTML = `
      <time class="event-time">${escapeHtml(time)}</time>
      <span class="event-marker"></span>
      <div class="event-copy"><strong>${escapeHtml(message.label || message.type)}</strong><span>${escapeHtml(message.detail || '')}</span></div>
    `;
    const log = $('#event-log');
    log.prepend(entry);
    state.eventCount++;
    while (log.children.length > 80) log.lastElementChild.remove();
  }

  function highlightMessage(message) {
    if (message.type === 'event-published') {
      const topicMap = {
        orders: ['flow-orders', 'flow-analytics'],
        payments: ['flow-payment', 'flow-notifications'],
        inventory: ['flow-inventory', 'flow-analytics'],
        analytics: ['flow-analytics'],
        notifications: ['flow-notifications']
      };
      (topicMap[message.topic] || []).forEach(pulseFlow);
      return;
    }
    if (message.type.startsWith('job-')) {
      const queueMap = {
        'order-processing': 'flow-order-queue',
        'payment-processing': 'flow-payment',
        'inventory-update': 'flow-inventory',
        notifications: 'flow-notifications'
      };
      pulseFlow(queueMap[message.queue]);
    }
  }

  function pulseFlow(id) {
    if (!id) return;
    const node = document.getElementById(id);
    if (!node) return;
    node.classList.remove('active');
    void node.offsetWidth;
    node.classList.add('active');
    window.setTimeout(() => node.classList.remove('active'), 1150);
  }

  async function getJson(path) {
    const response = await fetch(path, { headers: { Accept: 'application/json' } });
    if (!response.ok) throw new Error(`${path} returned ${response.status}`);
    return response.json();
  }

  async function refreshSnapshots() {
    if (state.refreshing) return;
    state.refreshing = true;
    const [metricsResult, inventoryResult, ordersResult] = await Promise.allSettled([
      getJson('/metrics'),
      getJson('/api/inventory'),
      getJson('/api/orders?limit=8')
    ]);

    if (metricsResult.status === 'fulfilled') renderMetrics(metricsResult.value);
    if (inventoryResult.status === 'fulfilled') renderInventory(inventoryResult.value.data || inventoryResult.value);
    if (ordersResult.status === 'fulfilled') renderOrders(ordersResult.value.data || ordersResult.value);
    state.refreshing = false;
  }

  function metricSum(metrics, prefix) {
    return Object.entries(metrics || {}).reduce((sum, [key, value]) => key.startsWith(prefix) ? sum + Number(value || 0) : sum, 0);
  }

  function renderMetrics(data) {
    const eventCounts = data.eventCounts || {};
    const totalEvents = Object.values(eventCounts).reduce((sum, value) => sum + Number(value || 0), 0);
    const jobLatency = data.latencies?.['job.processing'];

    $('#app-id').textContent = data.app?.id || '—';
    $('#app-id').title = data.app?.id || '';
    $('#environment').textContent = data.app?.environment || '—';
    $('#uptime').textContent = formatDuration(data.app?.uptime * 1000 || data.uptime);
    $('#metric-events').textContent = formatNumber(totalEvents);
    $('#metric-event-types').textContent = `${Object.keys(eventCounts).length} event types`;
    $('#metric-jobs').textContent = formatNumber(metricSum(data.metrics, 'jobs.completed'));
    $('#metric-failed').textContent = `${formatNumber(metricSum(data.metrics, 'jobs.failed'))} failed`;
    $('#metric-latency').textContent = jobLatency ? formatDuration(jobLatency.avg) : '—';
    $('#metric-p95').textContent = jobLatency ? `p95 ${formatDuration(jobLatency.p95)}` : 'p95 —';
    $('#metric-clients').textContent = formatNumber(data.websocketClients?.length || 0);
    renderQueues(data.queues || {});
  }

  function renderQueues(queues) {
    const body = $('#queue-body');
    const entries = Object.entries(queues);
    if (!entries.length) {
      body.innerHTML = '<tr><td colspan="5" class="table-empty">No queues discovered yet.</td></tr>';
      return;
    }
    body.innerHTML = entries.map(([name, counts]) => `
      <tr>
        <td>${escapeHtml(name)}</td>
        <td><span class="count-chip">${formatNumber((counts.waiting || 0) + (counts.paused || 0))}</span></td>
        <td><span class="count-chip active">${formatNumber(counts.active)}</span></td>
        <td><span class="count-chip">${formatNumber(counts.completed)}</span></td>
        <td><span class="count-chip failed">${formatNumber(counts.failed)}</span></td>
      </tr>
    `).join('');
  }

  function renderInventory(inventory) {
    const grid = $('#inventory-grid');
    grid.innerHTML = Object.entries(inventory).map(([productId, quantity]) => {
      const previous = state.previousInventory[productId];
      const changed = previous !== undefined && previous !== quantity;
      const percentage = Math.max(3, Math.min(100, Number(quantity)));
      return `
        <article class="inventory-card ${quantity < 10 ? 'low' : ''} ${changed ? 'changed' : ''}">
          <small>${escapeHtml(productId)}</small>
          <strong>${formatNumber(quantity)}</strong>
          <span>units available${changed ? ` · ${quantity - previous > 0 ? '+' : ''}${quantity - previous}` : ''}</span>
          <div class="stock-bar"><i style="width:${percentage}%"></i></div>
        </article>
      `;
    }).join('') || '<div class="table-empty">No inventory data.</div>';
    state.previousInventory = { ...inventory };
  }

  function renderOrders(orders) {
    const body = $('#orders-body');
    if (!Array.isArray(orders) || !orders.length) {
      body.innerHTML = '<tr><td colspan="6" class="table-empty">No orders yet. Publish one above.</td></tr>';
      return;
    }
    const rows = [...orders].sort((a, b) => b.createdAt - a.createdAt);
    body.innerHTML = rows.map(order => {
      const currency = order.currency || 'USD';
      let formattedTotal;
      try {
        formattedTotal = new Intl.NumberFormat(undefined, { style: 'currency', currency }).format(order.total || 0);
      } catch (_) {
        formattedTotal = `${currency} ${Number(order.total || 0).toFixed(2)}`;
      }
      return `
        <tr>
          <td><span class="order-id" title="${escapeHtml(order.orderId)}">${escapeHtml(shortId(order.orderId))}</span></td>
          <td>${escapeHtml(order.customerId || '—')}</td>
          <td>${formatNumber(order.items?.length || 0)}</td>
          <td>${escapeHtml(formattedTotal)}</td>
          <td><span class="status-badge ${order.status === 'paid' ? 'paid' : ''}">${escapeHtml(order.status || 'created')}</span></td>
          <td>${order.createdAt ? escapeHtml(new Date(order.createdAt).toLocaleTimeString()) : '—'}</td>
        </tr>
      `;
    }).join('');
  }

  function updateClock() {
    $('#clock').textContent = new Date().toLocaleTimeString([], { hour12: false });
  }

  function clearEvents() {
    $('#event-log').innerHTML = `
      <div class="empty-state" id="event-empty">
        <span class="empty-pulse"></span>
        <strong>Waiting for system activity</strong>
        <p>Create an order to see events and jobs arrive here.</p>
      </div>`;
    state.eventCount = 0;
  }

  function init() {
    createItemRow('product-1', 1);
    createItemRow('product-2', 2);
    $('#order-form').addEventListener('submit', submitOrder);
    $('#add-item').addEventListener('click', () => createItemRow('product-3', 1));
    $('#currency').addEventListener('change', updateTotal);
    $('#clear-events').addEventListener('click', clearEvents);
    updateClock();
    window.setInterval(updateClock, 1000);
    connectSocket();
    refreshSnapshots();
    window.setInterval(refreshSnapshots, 2000);
  }

  document.addEventListener('DOMContentLoaded', init);
})();
