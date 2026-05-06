/* main.js — Tokopedia Big Data Analytics */

document.addEventListener('DOMContentLoaded', () => {
  // --- Active nav ---
  const path = window.location.pathname;
  document.querySelectorAll('.nav-item').forEach(link => {
    if (link.getAttribute('href') === path) {
      link.classList.add('active');
    }
  });

  // --- Animate stats on scroll ---
  animateNumbers();

  // --- Progress bars ---
  setTimeout(() => {
    document.querySelectorAll('.progress-bar-fill[data-width]').forEach(bar => {
      bar.style.width = bar.dataset.width + '%';
    });
  }, 300);
});

function animateNumbers() {
  document.querySelectorAll('.stat-value[data-target]').forEach(el => {
    const target = parseFloat(el.dataset.target);
    const isFloat = el.dataset.float === '1';
    const isCurrency = el.dataset.currency === '1';
    const duration = 1200;
    const start = performance.now();

    function update(now) {
      const elapsed = now - start;
      const progress = Math.min(elapsed / duration, 1);
      const eased = 1 - Math.pow(1 - progress, 3);
      const current = target * eased;

      if (isCurrency) {
        el.textContent = 'Rp ' + formatNumber(Math.round(current));
      } else if (isFloat) {
        el.textContent = current.toFixed(2);
      } else {
        el.textContent = formatNumber(Math.round(current));
      }

      if (progress < 1) requestAnimationFrame(update);
    }
    requestAnimationFrame(update);
  });
}

function formatNumber(n) {
  return n.toLocaleString('id-ID');
}

/* ============================================================
   MapReduce Execution
   ============================================================ */

function runAllJobs() {
  const btn = document.getElementById('btn-run-all');
  const log = document.getElementById('exec-log');
  if (!btn || !log) return;

  btn.disabled = true;
  btn.innerHTML = '<span class="loading-spinner"></span> Memproses...';
  log.innerHTML = '';

  const workers = document.getElementById('num-workers')?.value || 4;

  addLog(log, 'info', '🚀 Memulai semua MapReduce Jobs...');
  addLog(log, 'dim', `⚙️  Workers: ${workers}`);

  const form = new FormData();
  form.append('num_workers', workers);

  fetch('/mapreduce/run/', {
    method: 'POST',
    body: form,
    headers: { 'X-CSRFToken': getCookie('csrftoken') },
  })
    .then(r => r.json())
    .then(data => {
      if (data.success) {
        addLog(log, 'green', `✅ Selesai dalam ${data.total_time_sec?.toFixed(4)}s`);
        addLog(log, 'green', `📊 Records diproses: ${data.total_records?.toLocaleString()}`);
        addLog(log, 'green', `📌 Job1 — ${data.job1_products?.toLocaleString()} produk`);
        addLog(log, 'green', `🏆 Job2 — Top-${data.job2_top_n}`);
        addLog(log, 'green', `💰 Job3 — Total Revenue: Rp ${data.job3_total_revenue?.toLocaleString('id-ID', {maximumFractionDigits: 0})}`);
        addLog(log, 'yellow', '→ Refresh halaman untuk melihat hasil lengkap');

        btn.innerHTML = '✅ Selesai';
        btn.style.background = '#00d084';
        btn.style.color = '#000';

        setTimeout(() => location.reload(), 2000);
      } else {
        addLog(log, 'red', `❌ Error: ${data.error}`);
        btn.disabled = false;
        btn.innerHTML = '⚡ Run All Jobs';
      }
    })
    .catch(e => {
      addLog(log, 'red', `❌ Network error: ${e.message}`);
      btn.disabled = false;
      btn.innerHTML = '⚡ Run All Jobs';
    });
}

function runSingleJob(jobNum) {
  const btn = document.getElementById(`btn-job${jobNum}`);
  const log = document.getElementById(`log-job${jobNum}`);
  if (!btn) return;

  btn.disabled = true;
  btn.innerHTML = '<span class="loading-spinner"></span> Processing...';
  if (log) log.innerHTML = '';

  if (log) addLog(log, 'info', `🚀 Menjalankan Job ${jobNum}...`);

  fetch(`/mapreduce/run/job${jobNum}/`, {
    method: 'POST',
    headers: { 'X-CSRFToken': getCookie('csrftoken') },
  })
    .then(r => r.json())
    .then(data => {
      if (data.success) {
        if (log) {
          addLog(log, 'green', `✅ Job ${jobNum} selesai`);
          addLog(log, 'green', `⏱  MAP: ${data.stats?.map_time_sec?.toFixed(4)}s | SHUFFLE: ${data.stats?.shuffle_time_sec?.toFixed(4)}s | REDUCE: ${data.stats?.reduce_time_sec?.toFixed(4)}s`);
          addLog(log, 'green', `📊 Total records: ${data.stats?.total_records?.toLocaleString()}`);
          addLog(log, 'green', `🔑 Unique keys: ${data.stats?.unique_keys?.toLocaleString()}`);
          if (data.total_revenue) addLog(log, 'yellow', `💰 Total revenue: Rp ${data.total_revenue?.toLocaleString('id-ID', {maximumFractionDigits: 0})}`);
        }
        btn.innerHTML = '✅ Selesai';
        setTimeout(() => location.reload(), 1500);
      } else {
        if (log) addLog(log, 'red', `❌ ${data.error}`);
        btn.disabled = false;
        btn.innerHTML = `▶ Run Job ${jobNum}`;
      }
    })
    .catch(e => {
      if (log) addLog(log, 'red', `❌ ${e.message}`);
      btn.disabled = false;
      btn.innerHTML = `▶ Run Job ${jobNum}`;
    });
}

function loadKaggle() {
  const btn = document.getElementById('btn-kaggle');
  const log = document.getElementById('kaggle-log');
  if (!btn) return;

  btn.disabled = true;
  btn.innerHTML = '<span class="loading-spinner"></span> Mengunduh dari Kaggle...';
  if (log) log.style.display = 'block';
  if (log) log.innerHTML = '';

  addLog(log, 'info', '📥 Memulai download dataset Tokopedia dari Kaggle...');
  addLog(log, 'dim', 'Proses ini mungkin memakan beberapa menit...');

  fetch('/load-kaggle/', {
    method: 'POST',
    headers: { 'X-CSRFToken': getCookie('csrftoken') },
  })
    .then(r => r.json())
    .then(data => {
      if (data.success) {
        addLog(log, 'green', `✅ Download selesai!`);
        addLog(log, 'green', `📁 Path: ${data.dataset_path}`);
        data.files_processed?.forEach(f => {
          addLog(log, 'green', `  📄 ${f.file}: ${f.records?.toLocaleString()} records`);
        });
        addLog(log, 'yellow', `📊 Total: ${data.total_imported?.toLocaleString()} records tersimpan di MongoDB`);
        addLog(log, 'info', '→ Sekarang jalankan MapReduce Jobs');
        btn.innerHTML = '✅ Dataset Loaded';
        setTimeout(() => location.reload(), 2000);
      } else {
        addLog(log, 'red', `❌ Error: ${data.error}`);
        btn.disabled = false;
        btn.innerHTML = '📥 Load dari Kaggle';
      }
    })
    .catch(e => {
      addLog(log, 'red', `❌ Network error: ${e.message}`);
      btn.disabled = false;
      btn.innerHTML = '📥 Load dari Kaggle';
    });
}

function addLog(container, type, text) {
  if (!container) return;
  const line = document.createElement('div');
  line.className = `line-${type}`;
  line.textContent = text;
  container.appendChild(line);
  container.scrollTop = container.scrollHeight;
}

function getCookie(name) {
  let val = null;
  if (document.cookie) {
    document.cookie.split(';').forEach(c => {
      const [k, v] = c.trim().split('=');
      if (k === name) val = decodeURIComponent(v);
    });
  }
  return val;
}
