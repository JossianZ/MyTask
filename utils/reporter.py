"""
Maliyet takibi, teknik analiz ve rapor üretim modülü.
Tüm pipeline boyunca metrikleri toplar ve detaylı raporlar üretir.
"""

import json
import time
import threading
import platform
import psutil  # optional, graceful fallback
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional


# ─── Maliyet Sabitleri ──────────────────────────────────────────────────────

SERPAPI_COST_PER_SEARCH = 0.01  # $0.01 per search (100 searches = $1)
PROXY_COST_PER_REQUEST = 0.0005  # Ortalama residential proxy maliyeti
ESTIMATED_BANDWIDTH_PER_PAGE_KB = 150  # Ortalama sayfa boyutu (KB)


@dataclass
class RequestMetric:
    """Tek bir HTTP isteğinin metrikleri."""
    url: str = ""
    status_code: int = 0
    response_bytes: int = 0
    elapsed_ms: float = 0.0
    success: bool = False
    error_type: str = ""  # timeout, connection, http_error, parse_error, none
    timestamp: float = 0.0
    retry_count: int = 0


class CostTracker:
    """
    Maliyet takip sistemi.
    SerpAPI, proxy, bandwidth ve zaman maliyetlerini hesaplar.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.serpapi_calls: int = 0
        self.proxy_requests: int = 0
        self.total_bandwidth_bytes: int = 0
        self.total_requests: int = 0
        self.start_time: float = time.time()

        # Hata kategorileri
        self.error_counts: Dict[str, int] = defaultdict(int)
        # HTTP durum kodu dağılımı
        self.status_code_counts: Dict[int, int] = defaultdict(int)
        # Aşama bazlı metrikler
        self.phase_metrics: Dict[str, Dict[str, Any]] = {}

    def record_serpapi_call(self) -> None:
        """SerpAPI çağrısı kaydeder."""
        with self._lock:
            self.serpapi_calls += 1

    def record_request(
        self,
        response_bytes: int = 0,
        status_code: int = 0,
        used_proxy: bool = False,
        error_type: str = "",
        success: bool = True,
    ) -> None:
        """
        HTTP isteği kaydeder.

        Args:
            response_bytes: Yanıt boyutu (byte).
            status_code: HTTP durum kodu.
            used_proxy: Proxy kullanıldı mı.
            error_type: Hata türü (boşsa hata yok).
            success: İstek başarılı mı.
        """
        with self._lock:
            self.total_requests += 1
            self.total_bandwidth_bytes += response_bytes
            if used_proxy:
                self.proxy_requests += 1
            if status_code > 0:
                self.status_code_counts[status_code] += 1
            if error_type:
                self.error_counts[error_type] += 1

    def start_phase(self, phase_name: str) -> None:
        """Pipeline aşaması başlangıcını kaydeder."""
        self.phase_metrics[phase_name] = {
            "start_time": time.time(),
            "end_time": None,
            "elapsed_seconds": 0,
            "items_processed": 0,
            "items_success": 0,
            "items_failed": 0,
            "requests_made": 0,
            "bandwidth_bytes": 0,
        }

    def end_phase(
        self,
        phase_name: str,
        items_processed: int = 0,
        items_success: int = 0,
        items_failed: int = 0,
        requests_made: int = 0,
        bandwidth_bytes: int = 0,
    ) -> None:
        """Pipeline aşaması bitişini kaydeder."""
        if phase_name in self.phase_metrics:
            m = self.phase_metrics[phase_name]
            m["end_time"] = time.time()
            m["elapsed_seconds"] = m["end_time"] - m["start_time"]
            m["items_processed"] = items_processed
            m["items_success"] = items_success
            m["items_failed"] = items_failed
            m["requests_made"] = requests_made
            m["bandwidth_bytes"] = bandwidth_bytes

    @property
    def elapsed_seconds(self) -> float:
        return time.time() - self.start_time

    @property
    def serpapi_cost_usd(self) -> float:
        return self.serpapi_calls * SERPAPI_COST_PER_SEARCH

    @property
    def proxy_cost_usd(self) -> float:
        return self.proxy_requests * PROXY_COST_PER_REQUEST

    @property
    def total_cost_usd(self) -> float:
        return self.serpapi_cost_usd + self.proxy_cost_usd

    @property
    def bandwidth_mb(self) -> float:
        return self.total_bandwidth_bytes / (1024 * 1024)

    def get_summary(self) -> Dict[str, Any]:
        """Tüm metriklerin özetini döndürür."""
        return {
            "total_requests": self.total_requests,
            "serpapi_calls": self.serpapi_calls,
            "proxy_requests": self.proxy_requests,
            "total_bandwidth_mb": round(self.bandwidth_mb, 2),
            "elapsed_seconds": round(self.elapsed_seconds, 1),
            "serpapi_cost_usd": round(self.serpapi_cost_usd, 4),
            "proxy_cost_usd": round(self.proxy_cost_usd, 4),
            "total_cost_usd": round(self.total_cost_usd, 4),
            "error_counts": dict(self.error_counts),
            "status_code_distribution": dict(self.status_code_counts),
            "phase_metrics": self.phase_metrics,
        }


class TechnicalReporter:
    """
    Teknik analiz ve rapor üreticisi.
    TXT, JSON ve HTML formatlarında detaylı raporlar üretir.
    """

    def __init__(self, cost_tracker: CostTracker):
        self.cost_tracker = cost_tracker
        self._system_info = self._collect_system_info()

    def _collect_system_info(self) -> Dict[str, Any]:
        """Sistem bilgilerini toplar."""
        info = {
            "os": platform.platform(),
            "python_version": platform.python_version(),
            "processor": platform.processor(),
            "cpu_count": 0,
            "ram_total_gb": 0,
            "ram_available_gb": 0,
        }
        try:
            info["cpu_count"] = psutil.cpu_count(logical=True)
            mem = psutil.virtual_memory()
            info["ram_total_gb"] = round(mem.total / (1024**3), 2)
            info["ram_available_gb"] = round(mem.available / (1024**3), 2)
        except Exception:
            import os
            info["cpu_count"] = os.cpu_count() or 0
        return info

    def generate_all_reports(
        self,
        output_dir: str,
        timestamp: str,
        df_stats: Dict[str, Any],
    ) -> Dict[str, str]:
        """
        Tüm rapor formatlarını üretir.

        Args:
            output_dir: Çıktı dizini.
            timestamp: Zaman damgası.
            df_stats: DataFrame istatistikleri.

        Returns:
            Oluşturulan dosya yollarının dict'i.
        """
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        paths = {}

        # 1. Teknik Analiz TXT
        txt_path = out / f"{timestamp}_teknik_analiz.txt"
        self._write_txt_report(txt_path, df_stats)
        paths["txt"] = str(txt_path)

        # 2. Maliyet Raporu JSON
        json_path = out / f"{timestamp}_maliyet_raporu.json"
        self._write_json_report(json_path, df_stats)
        paths["json"] = str(json_path)

        # 3. HTML Rapor
        html_path = out / f"{timestamp}_rapor.html"
        self._write_html_report(html_path, df_stats)
        paths["html"] = str(html_path)

        return paths

    def _write_txt_report(self, path: Path, df_stats: Dict) -> None:
        """Detaylı TXT teknik analiz raporu yazar."""
        ct = self.cost_tracker
        summary = ct.get_summary()

        elapsed = summary["elapsed_seconds"]
        mins, secs = divmod(int(elapsed), 60)
        hours, mins = divmod(mins, 60)
        time_str = f"{hours}s {mins}dk {secs}sn" if hours else f"{mins}dk {secs}sn"

        total = df_stats.get("total", 0)
        rate = total / elapsed if elapsed > 0 else 0

        lines = [
            "=" * 70,
            "  TÜRKIYE FIRMA VERI TOPLAMA SISTEMI - TEKNIK ANALIZ RAPORU",
            f"  Tarih: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "=" * 70,
            "",
            "─── 1. SISTEM BILGILERI ───────────────────────────────────────",
            f"  İşletim Sistemi:     {self._system_info['os']}",
            f"  Python Sürümü:       {self._system_info['python_version']}",
            f"  İşlemci:             {self._system_info['processor']}",
            f"  CPU Çekirdek:        {self._system_info['cpu_count']}",
            f"  Toplam RAM:          {self._system_info['ram_total_gb']} GB",
            f"  Kullanılabilir RAM:  {self._system_info['ram_available_gb']} GB",
            "",
            "─── 2. PERFORMANS METRIKLERI ─────────────────────────────────",
            f"  Toplam Süre:         {time_str}",
            f"  İşleme Hızı:         {rate:.1f} firma/sn",
            f"  Toplam İstek:        {summary['total_requests']:,}",
            f"  Toplam Bant Genişliği: {summary['total_bandwidth_mb']:.2f} MB",
            "",
            "─── 3. VERI SONUÇLARI ────────────────────────────────────────",
            f"  Toplam Firma:        {total:,}",
            f"  Website Bulunan:     {df_stats.get('with_website', 0):,} "
            f"({df_stats.get('website_pct', 0):.1f}%)",
            f"  Email Bulunan:       {df_stats.get('with_email', 0):,} "
            f"({df_stats.get('email_pct', 0):.1f}%)",
            f"    - Scrape Edilen:   {df_stats.get('scraped', 0):,}",
            f"    - Tahmin Edilen:   {df_stats.get('guessed', 0):,}",
            f"    - Bulunamayan:     {df_stats.get('not_found', 0):,}",
            "",
            "─── 4. MALIYET ANALIZI ───────────────────────────────────────",
            f"  SerpAPI Çağrısı:     {summary['serpapi_calls']:,}",
            f"  SerpAPI Maliyeti:    ${summary['serpapi_cost_usd']:.4f}",
            f"  Proxy İstek Sayısı:  {summary['proxy_requests']:,}",
            f"  Proxy Maliyeti:      ${summary['proxy_cost_usd']:.4f}",
            f"  ──────────────────────────────────",
            f"  TOPLAM MALIYET:      ${summary['total_cost_usd']:.4f}",
            f"  Firma Başı Maliyet:  ${summary['total_cost_usd']/max(total,1):.6f}",
            "",
            "─── 5. HATA ANALIZI ──────────────────────────────────────────",
        ]

        if summary["error_counts"]:
            for err_type, count in sorted(
                summary["error_counts"].items(), key=lambda x: -x[1]
            ):
                lines.append(f"  {err_type:<25} {count:>8,}")
        else:
            lines.append("  Hata kaydedilmedi.")

        lines.append("")
        lines.append("─── 6. HTTP DURUM KODU DAĞILIMI ──────────────────────────────")
        if summary["status_code_distribution"]:
            for code, count in sorted(summary["status_code_distribution"].items()):
                label = self._http_status_label(code)
                lines.append(f"  {code} {label:<30} {count:>8,}")
        else:
            lines.append("  Veri yok.")

        lines.append("")
        lines.append("─── 7. AŞAMA BAZLI PERFORMANS ────────────────────────────────")
        for phase_name, metrics in summary["phase_metrics"].items():
            elapsed_ph = metrics.get("elapsed_seconds", 0)
            ph_mins, ph_secs = divmod(int(elapsed_ph), 60)
            items = metrics.get("items_processed", 0)
            success = metrics.get("items_success", 0)
            failed = metrics.get("items_failed", 0)
            bw = metrics.get("bandwidth_bytes", 0) / (1024 * 1024)
            ph_rate = items / elapsed_ph if elapsed_ph > 0 else 0

            lines.extend([
                f"  [{phase_name}]",
                f"    Süre:              {ph_mins}dk {ph_secs}sn",
                f"    İşlenen:           {items:,}",
                f"    Başarılı:          {success:,}",
                f"    Başarısız:         {failed:,}",
                f"    Hız:               {ph_rate:.1f} öğe/sn",
                f"    Bant Genişliği:    {bw:.2f} MB",
                "",
            ])

        lines.append("─── 8. 100K ÖLÇEK TAHMİNİ ────────────────────────────────────")
        if total > 0 and elapsed > 0:
            est_100k_seconds = (100_000 / total) * elapsed
            est_mins, est_secs = divmod(int(est_100k_seconds), 60)
            est_hours, est_mins = divmod(est_mins, 60)
            est_cost = (100_000 / total) * summary["total_cost_usd"]
            est_bw = (100_000 / total) * summary["total_bandwidth_mb"]

            lines.extend([
                f"  Tahmini 100K Süre:     {est_hours}s {est_mins}dk {est_secs}sn",
                f"  Tahmini 100K Maliyet:  ${est_cost:.2f}",
                f"  Tahmini 100K Bant:     {est_bw:.1f} MB",
            ])
        else:
            lines.append("  Yeterli veri yok.")

        lines.extend(["", "=" * 70])

        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))

    def _write_json_report(self, path: Path, df_stats: Dict) -> None:
        """JSON maliyet raporu yazar."""
        report = {
            "generated_at": datetime.now().isoformat(),
            "system_info": self._system_info,
            "data_stats": df_stats,
            "cost_summary": self.cost_tracker.get_summary(),
        }

        with open(path, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2, default=str)

    def _write_html_report(self, path: Path, df_stats: Dict) -> None:
        """Görsel HTML rapor üretir."""
        ct = self.cost_tracker
        summary = ct.get_summary()
        total = df_stats.get("total", 0)
        elapsed = summary["elapsed_seconds"]
        rate = total / elapsed if elapsed > 0 else 0

        # 100K tahminleri
        if total > 0 and elapsed > 0:
            est_100k_sec = (100_000 / total) * elapsed
            est_h, rem = divmod(int(est_100k_sec), 3600)
            est_m, est_s = divmod(rem, 60)
            est_time = f"{est_h}s {est_m}dk"
            est_cost = f"${(100_000 / total) * summary['total_cost_usd']:.2f}"
            est_bw = f"{(100_000 / total) * summary['total_bandwidth_mb']:.1f} MB"
        else:
            est_time = est_cost = est_bw = "N/A"

        # Hata pasta grafik verisi (CSS-only)
        error_rows = ""
        for err_type, count in sorted(
            summary.get("error_counts", {}).items(), key=lambda x: -x[1]
        ):
            error_rows += f"<tr><td>{err_type}</td><td>{count:,}</td></tr>\n"
        if not error_rows:
            error_rows = "<tr><td colspan='2'>Hata kaydedilmedi</td></tr>"

        # HTTP status rows
        status_rows = ""
        for code, count in sorted(summary.get("status_code_distribution", {}).items()):
            label = self._http_status_label(code)
            color = "#22c55e" if 200 <= code < 300 else "#ef4444" if code >= 400 else "#f59e0b"
            status_rows += (
                f"<tr><td><span style='color:{color};font-weight:bold'>{code}</span> "
                f"{label}</td><td>{count:,}</td></tr>\n"
            )
        if not status_rows:
            status_rows = "<tr><td colspan='2'>Veri yok</td></tr>"

        # Phase rows
        phase_rows = ""
        for pname, pm in summary.get("phase_metrics", {}).items():
            pe = pm.get("elapsed_seconds", 0)
            pm_min, pm_sec = divmod(int(pe), 60)
            pitems = pm.get("items_processed", 0)
            psuc = pm.get("items_success", 0)
            pfail = pm.get("items_failed", 0)
            prate = pitems / pe if pe > 0 else 0
            phase_rows += (
                f"<tr><td><strong>{pname}</strong></td>"
                f"<td>{pm_min}dk {pm_sec}sn</td>"
                f"<td>{pitems:,}</td>"
                f"<td style='color:#22c55e'>{psuc:,}</td>"
                f"<td style='color:#ef4444'>{pfail:,}</td>"
                f"<td>{prate:.1f}/sn</td></tr>\n"
            )

        mins, secs = divmod(int(elapsed), 60)
        hours, mins = divmod(mins, 60)
        time_str = f"{hours}s {mins}dk {secs}sn" if hours else f"{mins}dk {secs}sn"

        w_pct = df_stats.get("website_pct", 0)
        e_pct = df_stats.get("email_pct", 0)

        html = f"""<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>TR Firma Scraper - Teknik Analiz Raporu</title>
<style>
:root {{ --bg: #0f172a; --card: #1e293b; --border: #334155;
  --text: #e2e8f0; --muted: #94a3b8; --accent: #3b82f6;
  --green: #22c55e; --red: #ef4444; --yellow: #f59e0b; --purple: #a855f7; }}
* {{ margin:0; padding:0; box-sizing:border-box; }}
body {{ font-family: 'Segoe UI',system-ui,sans-serif; background:var(--bg);
  color:var(--text); padding:2rem; line-height:1.6; }}
.container {{ max-width:1200px; margin:0 auto; }}
h1 {{ text-align:center; font-size:1.8rem; margin-bottom:.5rem; color:var(--accent); }}
.subtitle {{ text-align:center; color:var(--muted); margin-bottom:2rem; }}
.grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(240px,1fr)); gap:1rem; margin-bottom:2rem; }}
.card {{ background:var(--card); border:1px solid var(--border); border-radius:12px; padding:1.5rem; }}
.card h3 {{ font-size:.85rem; color:var(--muted); text-transform:uppercase; letter-spacing:.5px; margin-bottom:.5rem; }}
.card .value {{ font-size:2rem; font-weight:700; }}
.card .sub {{ font-size:.8rem; color:var(--muted); margin-top:.25rem; }}
.green {{ color:var(--green); }} .red {{ color:var(--red); }}
.yellow {{ color:var(--yellow); }} .blue {{ color:var(--accent); }}
.purple {{ color:var(--purple); }}
.section {{ background:var(--card); border:1px solid var(--border);
  border-radius:12px; padding:1.5rem; margin-bottom:1.5rem; }}
.section h2 {{ font-size:1.1rem; margin-bottom:1rem; color:var(--accent); border-bottom:1px solid var(--border); padding-bottom:.5rem; }}
table {{ width:100%; border-collapse:collapse; }}
th, td {{ padding:.6rem .8rem; text-align:left; border-bottom:1px solid var(--border); font-size:.9rem; }}
th {{ color:var(--muted); font-weight:600; font-size:.8rem; text-transform:uppercase; }}
.bar-container {{ background:var(--border); border-radius:6px; height:24px; overflow:hidden; margin-top:.5rem; }}
.bar-fill {{ height:100%; border-radius:6px; display:flex; align-items:center; padding-left:8px; font-size:.75rem; font-weight:600; color:#fff; }}
.cost-highlight {{ background:linear-gradient(135deg,#1e293b,#0f172a); border:2px solid var(--accent);
  text-align:center; padding:2rem; }}
.cost-highlight .value {{ font-size:3rem; color:var(--green); }}
</style>
</head>
<body>
<div class="container">
  <h1>🇹🇷 TR Firma Scraper - Teknik Analiz Raporu</h1>
  <p class="subtitle">{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} · {self._system_info['os']}</p>

  <div class="grid">
    <div class="card">
      <h3>Toplam Firma</h3>
      <div class="value blue">{total:,}</div>
      <div class="sub">İşlenen firma sayısı</div>
    </div>
    <div class="card">
      <h3>Website Bulunan</h3>
      <div class="value green">{df_stats.get('with_website',0):,}</div>
      <div class="sub">{w_pct:.1f}% başarı oranı</div>
      <div class="bar-container"><div class="bar-fill" style="width:{w_pct}%;background:var(--green)">{w_pct:.0f}%</div></div>
    </div>
    <div class="card">
      <h3>Email Bulunan</h3>
      <div class="value purple">{df_stats.get('with_email',0):,}</div>
      <div class="sub">{e_pct:.1f}% başarı oranı</div>
      <div class="bar-container"><div class="bar-fill" style="width:{e_pct}%;background:var(--purple)">{e_pct:.0f}%</div></div>
    </div>
    <div class="card">
      <h3>İşleme Hızı</h3>
      <div class="value yellow">{rate:.1f}</div>
      <div class="sub">firma/saniye · {time_str}</div>
    </div>
  </div>

  <div class="grid">
    <div class="card cost-highlight">
      <h3>Toplam Maliyet</h3>
      <div class="value">${summary['total_cost_usd']:.4f}</div>
      <div class="sub">SerpAPI: ${summary['serpapi_cost_usd']:.4f} · Proxy: ${summary['proxy_cost_usd']:.4f}</div>
    </div>
    <div class="card">
      <h3>Bant Genişliği</h3>
      <div class="value blue">{summary['total_bandwidth_mb']:.1f} MB</div>
      <div class="sub">{summary['total_requests']:,} HTTP isteği</div>
    </div>
    <div class="card">
      <h3>100K Tahmini</h3>
      <div class="value yellow">{est_time}</div>
      <div class="sub">Maliyet: {est_cost} · Bant: {est_bw}</div>
    </div>
  </div>

  <div class="section">
    <h2>📊 Aşama Bazlı Performans</h2>
    <table>
      <thead><tr><th>Aşama</th><th>Süre</th><th>İşlenen</th><th>Başarılı</th><th>Başarısız</th><th>Hız</th></tr></thead>
      <tbody>{phase_rows}</tbody>
    </table>
  </div>

  <div class="grid" style="grid-template-columns:1fr 1fr">
    <div class="section">
      <h2>⚠️ Hata Dağılımı</h2>
      <table>
        <thead><tr><th>Hata Türü</th><th>Sayı</th></tr></thead>
        <tbody>{error_rows}</tbody>
      </table>
    </div>
    <div class="section">
      <h2>🌐 HTTP Durum Kodları</h2>
      <table>
        <thead><tr><th>Durum</th><th>Sayı</th></tr></thead>
        <tbody>{status_rows}</tbody>
      </table>
    </div>
  </div>

  <div class="section">
    <h2>🖥️ Sistem Bilgileri</h2>
    <table>
      <tr><td>İşletim Sistemi</td><td>{self._system_info['os']}</td></tr>
      <tr><td>Python</td><td>{self._system_info['python_version']}</td></tr>
      <tr><td>CPU</td><td>{self._system_info['processor']} ({self._system_info['cpu_count']} çekirdek)</td></tr>
      <tr><td>RAM</td><td>{self._system_info['ram_total_gb']} GB (kullanılabilir: {self._system_info['ram_available_gb']} GB)</td></tr>
    </table>
  </div>

  <div class="section">
    <h2>💡 Email Dağılımı</h2>
    <table>
      <tr><td>Scrape Edilen (gerçek)</td><td><strong class="green">{df_stats.get('scraped',0):,}</strong></td></tr>
      <tr><td>Tahmin Edilen</td><td><strong class="yellow">{df_stats.get('guessed',0):,}</strong></td></tr>
      <tr><td>Bulunamayan</td><td><strong class="red">{df_stats.get('not_found',0):,}</strong></td></tr>
      <tr><td>Domain Bulunamayan</td><td><strong class="red">{df_stats.get('no_domain',0):,}</strong></td></tr>
    </table>
  </div>

</div>
</body>
</html>"""

        with open(path, "w", encoding="utf-8") as f:
            f.write(html)

    @staticmethod
    def _http_status_label(code: int) -> str:
        """HTTP durum kodu açıklaması."""
        labels = {
            200: "OK", 301: "Moved", 302: "Found", 403: "Forbidden",
            404: "Not Found", 429: "Too Many Requests", 500: "Server Error",
            502: "Bad Gateway", 503: "Service Unavailable", 504: "Gateway Timeout",
        }
        return labels.get(code, "")
