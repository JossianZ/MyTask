# 🇹🇷 Türkiye Firma Veri Toplama Sistemi

Türkiye'deki sanayi ve ticaret firmalarına ait **firma adı**, **web sitesi** ve **email** bilgilerini otomatik olarak toplayan ölçeklenebilir Python sistemi.

## 🚀 Özellikler

- **100K+ firma** işleme kapasitesi
- **Async/concurrent** mimari (aiohttp + asyncio)
- **50-100+ paralel** istek desteği
- **SerpAPI** + Google/DuckDuckGo scraping fallback
- **Rotating proxy** desteği (opsiyonel)
- **Akıllı email çıkarma** (regex + BeautifulSoup + mailto parse)
- **Tahmini email üretimi** (info@, sales@ vb.)
- **CSV ve Excel** export
- **Progress bar** ve CLI arayüzü
- **Checkpoint** sistemi (ara kayıt)
- **Kapsamlı loglama**

## 📁 Proje Yapısı

```
ScrapeProject/
├── main.py                     # Ana giriş noktası + CLI
├── config.py                   # Merkezi konfigürasyon
├── requirements.txt            # Bağımlılıklar
├── README.md
├── scraper/
│   ├── __init__.py
│   ├── company_collector.py    # Firma listesi toplama
│   ├── domain_finder.py        # Domain bulma (Google/SerpAPI)
│   └── email_scraper.py        # Email çıkarma
├── utils/
│   ├── __init__.py
│   ├── validators.py           # Email/domain doğrulama
│   └── helpers.py              # Proxy, HTTP session, yardımcılar
├── output/                     # Çıktı dosyaları (otomatik oluşur)
└── logs/                       # Log dosyaları (otomatik oluşur)
```

## ⚡ Kurulum

```bash
pip install -r requirements.txt
```

## 🎮 Kullanım

### Temel kullanım (100K mock firma)
```bash
python main.py
```

### CSV'den firma listesi
```bash
python main.py --csv firmalar.csv
```

### Mock firma sayısı belirle
```bash
python main.py --mock 50000
```

### Gelişmiş seçenekler
```bash
python main.py --csv firmalar.csv --workers 200 --delay 0.05 --batch-size 100
```

### SerpAPI ile (daha güvenilir domain bulma)
```bash
python main.py --mock 100000 --serpapi-key YOUR_API_KEY
```

### Proxy kullanımı
```bash
python main.py --mock 100000 --proxy-file proxies.txt
```

### Tüm seçenekler
```bash
python main.py --help
```

## ⚙️ CLI Parametreleri

| Parametre | Varsayılan | Açıklama |
|-----------|-----------|----------|
| `--csv` | - | Firma listesi CSV dosya yolu |
| `--mock` | 0 | Üretilecek mock firma sayısı |
| `--workers` | 100 | Paralel istek sayısı |
| `--timeout` | 15 | İstek zaman aşımı (saniye) |
| `--retries` | 3 | Tekrar deneme sayısı |
| `--delay` | 0.1 | İstekler arası bekleme (saniye) |
| `--batch-size` | 50 | Batch boyutu |
| `--proxy-file` | - | Proxy listesi dosya yolu |
| `--serpapi-key` | - | SerpAPI API anahtarı |
| `--output-dir` | output/ | Çıktı dizini |

## 📄 CSV Giriş Formatı

CSV dosyasının ilk sütunu firma adı olmalıdır:

```csv
firma_adi
Anadolu Tekstil A.Ş.
Ege Gıda San. Tic. Ltd. Şti.
Marmara Makine Sanayi A.Ş.
```

## 📊 Çıktı Formatı

### Excel/CSV Sütunları

| Sütun | Açıklama |
|-------|----------|
| `firma_adi` | Firma adı |
| `website` | Firma web sitesi |
| `email` | Birincil email adresi |
| `email_source` | Email kaynağı (scraped/guessed/not_found) |
| `all_emails` | Bulunan tüm email'ler (`;` ile ayrılmış) |

## 🔧 Konfigürasyon

`config.py` dosyasından tüm ayarlar özelleştirilebilir:

- **ScraperConfig**: Paralel istek, timeout, retry ayarları
- **DomainFinderConfig**: Arama motoru, SerpAPI ayarları
- **EmailScraperConfig**: Taranacak sayfalar, email tahmin ayarları
- **ProxyConfig**: Proxy listesi, rotasyon stratejisi
- **OutputConfig**: Çıktı dosya adları, checkpoint sıklığı
- **LogConfig**: Log seviyesi, dosya yolu

## ⚠️ Notlar

- Google scraping yoğun kullanımda CAPTCHA ile engellenebilir. **SerpAPI** veya **proxy** kullanmanız önerilir.
- Proxy dosyası her satırda bir proxy olacak şekilde hazırlanmalıdır: `http://user:pass@host:port`
- `SERPAPI_KEY` ortam değişkeni ile de SerpAPI anahtarı belirtilebilir.
