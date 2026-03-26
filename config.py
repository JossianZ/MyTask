"""
Merkezi konfigürasyon dosyası.
Tüm sistem ayarları buradan yönetilir.
"""

import os
from dataclasses import dataclass, field
from typing import List, Optional


@dataclass
class ProxyConfig:
    """Proxy ayarları."""
    enabled: bool = False
    # Proxy listesi: ["http://user:pass@host:port", ...]
    proxies: List[str] = field(default_factory=list)
    # Proxy dosya yolu (her satırda bir proxy)
    proxy_file: Optional[str] = None
    rotation_strategy: str = "round_robin"  # round_robin | random


@dataclass
class ScraperConfig:
    """Scraper genel ayarları."""
    # Eşzamanlı istek sayısı
    max_concurrent_requests: int = 100
    # Tek bir domain'e eşzamanlı istek limiti
    per_domain_limit: int = 5
    # İstek zaman aşımı (saniye)
    request_timeout: int = 15
    # Bağlantı zaman aşımı (saniye)
    connect_timeout: int = 10
    # Retry sayısı
    max_retries: int = 3
    # Retry bekleme süresi (saniye)
    retry_delay: float = 1.0
    # User-Agent rotasyonu
    rotate_user_agent: bool = True
    # İstekler arası minimum bekleme (saniye) - rate limiting
    request_delay: float = 0.1


@dataclass
class CompanyCollectorConfig:
    """Firma toplama ayarlari."""
    # Hedef firma sayisi
    target_count: int = 100_000
    # Batch boyutu (paralel arama)
    batch_size: int = 20
    # Arama motorlari: google, bing, duckduckgo
    search_engines: List[str] = field(default_factory=lambda: [
        "google", "bing", "duckduckgo",
    ])
    # Turkiye is rehberi / dizin kaynaklari
    directory_sources: List[str] = field(default_factory=lambda: [
        "https://www.dnb.com/tr-tr/isletme-rehberi.html",
        "https://www.kompass.com/tr/searchCompanies?text=",
        "https://www.turkishexporter.net/tr/firma-ara?q=",
        "https://www.findtofind.com/tr/firma-ara/",
    ])
    # Aranacak sektorler
    sectors: List[str] = field(default_factory=lambda: [
        "tekstil", "gida", "otomotiv", "insaat", "makine",
        "kimya", "plastik", "metal", "elektrik", "elektronik",
        "mobilya", "ambalaj", "enerji", "lojistik", "demir celik",
        "seramik", "medikal", "ilac", "kozmetik", "yazilim",
        "tarim", "madencilik", "cam", "kagit", "deri",
        "konfeksiyon", "boya", "sogutma", "klima", "aluminyum",
    ])
    # Aranacak sehirler
    cities: List[str] = field(default_factory=lambda: [
        "istanbul", "ankara", "izmir", "bursa", "kocaeli",
        "gaziantep", "konya", "adana", "mersin", "kayseri",
        "denizli", "eskisehir", "sakarya", "manisa", "tekirdag",
        "antalya", "trabzon", "samsun", "diyarbakir", "hatay",
    ])
    # Arama sorgu sablonlari
    query_templates: List[str] = field(default_factory=lambda: [
        "{sector} firmalari {city}",
        "{city} {sector} sirketleri",
        "{sector} uretici firma listesi {city}",
        "{city} {sector} sanayi firmalari",
        "{sector} ihracatci firmalar turkiye",
    ])


@dataclass
class DomainFinderConfig:
    """Domain bulma ayarları."""
    # SerpAPI anahtarı (None ise scraping fallback kullanılır)
    serpapi_key: Optional[str] = None
    # Google arama sonuç sayısı
    search_results_count: int = 5
    # Arama motoru
    search_engine: str = "google"
    # Arama dili
    search_lang: str = "tr"
    # Arama ülkesi
    search_country: str = "tr"
    # Batch boyutu (kaç firma aynı anda aranacak)
    batch_size: int = 50


@dataclass
class EmailScraperConfig:
    """Email scraper ayarları."""
    # Taranacak alt sayfalar
    target_paths: List[str] = field(default_factory=lambda: [
        "/",
        "/contact",
        "/contact-us",
        "/iletisim",
        "/hakkimizda",
        "/about",
        "/about-us",
        "/bize-ulasin",
    ])
    # Email bulunamazsa tahmini email üret
    generate_guessed_emails: bool = True
    # Tahmini email prefix'leri
    guess_prefixes: List[str] = field(default_factory=lambda: [
        "info", "sales", "iletisim", "satis",
    ])
    # Sayfa içerik boyutu limiti (byte)
    max_page_size: int = 2 * 1024 * 1024  # 2 MB
    # Batch boyutu
    batch_size: int = 100


@dataclass
class OutputConfig:
    """Çıktı ayarları."""
    output_dir: str = "output"
    csv_filename: str = "firmalar.csv"
    excel_filename: str = "firmalar.xlsx"
    error_log_filename: str = "errors.csv"
    # Ara kayıt sıklığı (kaç firmada bir kaydet)
    checkpoint_interval: int = 1000


@dataclass
class LogConfig:
    """Loglama ayarları."""
    log_dir: str = "logs"
    log_file: str = "scraper.log"
    log_level: str = "INFO"
    # Konsola da yazdır
    console_output: bool = True


@dataclass
class ReportConfig:
    """Rapor ayarları."""
    # Raporları üret
    generate_reports: bool = True
    # HTML rapor üret
    html_report: bool = True
    # JSON maliyet raporu üret
    json_report: bool = True
    # TXT teknik analiz raporu üret
    txt_report: bool = True


@dataclass
class AppConfig:
    """Ana uygulama konfigürasyonu."""
    proxy: ProxyConfig = field(default_factory=ProxyConfig)
    scraper: ScraperConfig = field(default_factory=ScraperConfig)
    collector: CompanyCollectorConfig = field(default_factory=CompanyCollectorConfig)
    domain_finder: DomainFinderConfig = field(default_factory=DomainFinderConfig)
    email_scraper: EmailScraperConfig = field(default_factory=EmailScraperConfig)
    output: OutputConfig = field(default_factory=OutputConfig)
    log: LogConfig = field(default_factory=LogConfig)
    report: ReportConfig = field(default_factory=ReportConfig)

    def __post_init__(self):
        """Ortam değişkenlerinden konfigürasyon oku."""
        serpapi_key = os.environ.get("SERPAPI_KEY")
        if serpapi_key:
            self.domain_finder.serpapi_key = serpapi_key

        proxy_file = os.environ.get("PROXY_FILE")
        if proxy_file:
            self.proxy.proxy_file = proxy_file
            self.proxy.enabled = True
