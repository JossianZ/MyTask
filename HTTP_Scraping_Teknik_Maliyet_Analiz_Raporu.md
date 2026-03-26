# TÜRKİYE FİRMA VERİ TOPLAMA SİSTEMİ — TEKNİK ANALİZ RAPORU

---

## 1. Proje Tanımı

Türkiye'deki firmaların **adı, web sitesi ve e-posta** bilgilerini otomatik olarak toplayacak bir HTTP scraping sistemi geliştirilecektir.

Sistem tamamen **açık kaynak ve ücretsiz** araçlarla çalışacaktır. Herhangi bir ücretli API, proxy servisi veya bulut altyapısı kullanılmayacaktır. Toplam maliyet **$0**'dır.

---

## 2. Kullanılacak Teknolojiler

### 2.1 Programlama Dili ve Ortam

| Bileşen | Değer |
|---|---|
| **Dil** | Python 3.x |
| **İşletim Sistemi** | Windows 11 |
| **Veritabanı** | PostgreSQL |
| **Çalışma Ortamı** | Yerel bilgisayar |

### 2.2 Kütüphaneler

| Kütüphane | Kullanım Amacı |
|---|---|
| `aiohttp` | Asenkron HTTP istekleri (ana scraping motoru) |
| `asyncio` | Asenkron programlama altyapısı |
| `asyncpg` / `psycopg2` | PostgreSQL veritabanı bağlantısı |
| `beautifulsoup4` | HTML parsing ve veri çıkarma |
| `lxml` | Hızlı HTML/XML parser |
| `pandas` | Veri işleme ve temizleme |
| `openpyxl` | Excel (.xlsx) dosya üretimi |
| `fake-useragent` | User-Agent rotasyonu (anti-bot) |
| `tenacity` | Retry mekanizması |
| `click` | Komut satırı (CLI) arayüzü |
| `tqdm` | İlerleme çubuğu |

### 2.3 Veri Depolama

| Katman | Teknoloji | Açıklama |
|---|---|---|
| **Veritabanı** | PostgreSQL | Tüm toplanan verinin kalıcı depolaması |
| **Dosya çıktısı** | Excel (.xlsx) | Kullanıcıya teslim edilecek sonuç dosyası |
| **Log** | TXT dosya | Tüm işlem kaydı |

Toplanan veriler **PostgreSQL** veritabanına kaydedilecek, ardından **Excel (.xlsx)** formatında dışa aktarılabilecektir.

---

## 3. Uygulama Akış Şeması

```
┌─────────────────────────────┐
│         BAŞLANGIÇ            │
│    Kullanıcı sistemi başlatır│
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│  ADIM 1: FİRMA TOPLAMA     │
│                              │
│  Google, Bing, DuckDuckGo    │
│  arama motorlarından ve iş   │
│  rehberi sitelerinden firma   │
│  adları toplanacak.          │
│                              │
│  30 sektör × 20 şehir       │
│  = 3.000+ sorgu kombinasyonu │
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│  ADIM 2: WEB SİTESİ BULMA  │
│                              │
│  Her firma için arama        │
│  motorlarında domain aranacak│
│                              │
│  Sosyal medya, e-ticaret     │
│  siteleri filtrelenecek      │
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│  ADIM 3: E-POSTA ÇIKARMA   │
│                              │
│  Firma sitesindeki 8 farklı  │
│  sayfa taranacak:            │
│  /, /contact, /iletisim,     │
│  /hakkimizda, /about,        │
│  /contact-us, /about-us,     │
│  /bize-ulasin                │
│                              │
│  Regex, mailto:, JS parse    │
│  yöntemleri kullanılacak     │
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│  ADIM 4: VERİ TEMİZLEME    │
│  & KAYIT                     │
│                              │
│  • Duplicate temizliği       │
│  • Geçersiz e-posta filtresi │
│  • PostgreSQL'e kayıt        │
│  • Excel'e export            │
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│  ADIM 5: RAPORLAMA          │
│                              │
│  • TXT teknik rapor          │
│  • JSON veri raporu          │
│  • HTML görsel rapor         │
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│           BİTİŞ              │
└──────────────────────────────┘
```

---

## 4. Sistem Mimarisi

### 4.1 Modül Yapısı

```
ScrapeProject/
├── main.py                    # Ana pipeline ve CLI arayüzü
├── config.py                  # Merkezi konfigürasyon (dataclass)
├── scraper/
│   ├── company_collector.py   # Firma adı toplama
│   ├── domain_finder.py       # Web sitesi bulma
│   └── email_scraper.py       # E-posta çıkarma
├── utils/
│   ├── helpers.py             # Proxy, User-Agent, HTTP session yönetimi
│   ├── reporter.py            # Rapor üretimi
│   └── validators.py          # E-posta, domain, firma adı doğrulama
├── output/                    # Çıktı dosyaları
├── logs/                      # Uygulama logları
└── requirements.txt           # Bağımlılıklar
```

### 4.2 Pipeline Yapısı

Tüm adımlar `TRScraperPipeline` sınıfı tarafından sıralı olarak yönetilecektir. Her adım kendi batch mekanizmasına sahip olacaktır.

| Parametre | Değer |
|---|---|
| **Eşzamanlı istek** | 100 (yapılandırılabilir) |
| **Domain başına limit** | 5 eşzamanlı istek |
| **İstek timeout** | 15 saniye |
| **Bağlantı timeout** | 10 saniye |
| **Retry sayısı** | 3 deneme |
| **Rate limiting** | İstekler arası 0.1s + rastgele gecikme |

### 4.3 Asenkron Mimari

Sistem tamamen **asyncio** tabanlı çalışacaktır:

- `aiohttp.ClientSession` ile bağlantı havuzu yönetimi
- `asyncio.Semaphore` ile eşzamanlılık kontrolü
- `asyncio.gather` ile toplu paralel istek
- DNS cache ile tekrarlı DNS çözümleme önleme

---

## 5. Veri Toplama Detayları

### 5.1 Firma Toplama

| Parametre | Değer |
|---|---|
| **Sektör sayısı** | 30 (tekstil, gıda, otomotiv, inşaat, makine...) |
| **Şehir sayısı** | 20 (İstanbul, Ankara, İzmir, Bursa...) |
| **Sorgu şablon sayısı** | 5 |
| **Toplam sorgu kombinasyonu** | 30 × 20 × 5 = 3.000 |
| **Arama motorları** | Google, Bing, DuckDuckGo |

**Firma adı doğrulama kriterleri:**
- Tüzel kişilik son eki zorunlu (A.Ş., Ltd. Şti., San. Tic. vb.)
- Minimum 2 kelime, maksimum 15 kelime
- Noise kelime filtreleme (57 adet engelli kelime)

### 5.2 Web Sitesi Bulma

Arama motorlarından firma adına göre domain aranacaktır. Sıralı fallback mekanizması kullanılacaktır:

```
1. Google scraping  → birincil kaynak
2. Bing scraping    → yedek
3. DuckDuckGo       → son çare
```

**Filtreleme:** Sosyal medya (facebook, twitter, instagram), e-ticaret (trendyol, hepsiburada, sahibinden) gibi 38 adet alakasız domain hariç tutulacaktır.

### 5.3 E-posta Çıkarma

Her firma sitesinde **8 farklı sayfa** taranacaktır.

**Kullanılacak e-posta tespit yöntemleri:**
1. Ham HTML'den regex ile çıkarma
2. `mailto:` link parse etme
3. JavaScript obfuscated e-posta tespiti
4. BeautifulSoup ile yapısal arama

E-posta bulunamazsa ilgili alan **boş bırakılacaktır**. Tahmini e-posta üretilmeyecektir.

**E-posta doğrulama:**
- RFC 5322 regex uyumu
- Dosya uzantısı kontrolü (13 engelli uzantı)
- Placeholder/örnek e-posta filtreleme
- Engelli domain kontrolü (17 adet: wixpress, cloudflare, googleapis vb.)

---

## 6. Anti-Bot Stratejisi

| Önlem | Açıklama |
|---|---|
| **User-Agent rotasyonu** | `fake-useragent` ile her istekte farklı tarayıcı kimliği |
| **Rate limiting** | İstekler arası gecikme + rastgele jitter |
| **Exponential backoff** | Hata durumunda bekleme süresi katlanarak artacak |
| **Header çeşitlendirme** | Accept-Language: tr-TR, DNT: 1, Cache-Control: no-cache |
| **Cookie yönetimi** | Tracking cookie'leri engellenecek |
| **Retry mekanizması** | Başarısız istekler 3 kez tekrar denenecek |

---

## 7. Hata Yönetimi

### 7.1 Retry Mekanizması

```
Deneme 1 → Başarısız → 1s bekleme
Deneme 2 → Başarısız → 2s bekleme (exponential)
Deneme 3 → Başarısız → İstek başarısız olarak kaydet
```

**HTTP hata kodlarına göre davranış:**
- **429 (Rate Limited):** Bekleme süresi artırılarak tekrar denenecek
- **403 (Forbidden):** Farklı User-Agent ile tekrar denenecek
- **5xx (Server Error):** Standart exponential backoff uygulanacak

### 7.2 Checkpoint Sistemi

- Her **10 batch** işlemde bir ara kayıt yapılacak
- Sistem çökerse checkpoint'ten devam edilebilecek

---

## 8. Veritabanı Yapısı (PostgreSQL)

### 8.1 Tablo Yapısı

| Sütun | Tip | Açıklama |
|---|---|---|
| `id` | SERIAL PRIMARY KEY | Otomatik artan benzersiz ID |
| `firma_adi` | VARCHAR(255) | Firma adı |
| `website` | VARCHAR(500) | Firma web sitesi URL |
| `email` | VARCHAR(255) | Birincil e-posta adresi |
| `email_source` | VARCHAR(50) | Kaynak: scraped / not_found |
| `all_emails` | TEXT | Bulunan tüm e-posta adresleri |
| `created_at` | TIMESTAMP | Kayıt tarihi |

### 8.2 Excel Çıktısı

PostgreSQL'deki veriler talep üzerine **Excel (.xlsx)** formatında dışa aktarılacaktır.

| Dosya | Format | İçerik |
|---|---|---|
| `firmalar.xlsx` | Excel (.xlsx) | firma_adi, website, email, email_source, all_emails |

---

## 9. Risk Analizi

| Risk | Etki | Olasılık | Alınacak Önlem |
|---|---|---|---|
| IP ban | Veri toplama durur | Orta | User-Agent rotasyonu, rate limiting |
| CAPTCHA | İstek engellenir | Orta | Farklı arama motoruna geçiş |
| Rate limiting (429) | Hız düşer | Yüksek | Exponential backoff |
| Site yapısı değişimi | Parser bozulur | Orta | Çoklu CSS selector desteği |
| Timeout hatası | Veri kaybı | Yüksek | 3 kez retry + checkpoint |

---

## 10. Maliyet

Bu sistem **sıfır maliyetle** çalışacaktır.

| Bileşen | Maliyet | Açıklama |
|---|---|---|
| **Python + kütüphaneler** | Ücretsiz | Tüm bağımlılıklar açık kaynak |
| **Arama motorları** | Ücretsiz | Google, Bing, DuckDuckGo doğrudan scraping |
| **PostgreSQL** | Ücretsiz | Açık kaynak veritabanı, yerel kurulum |
| **Sunucu** | Ücretsiz | Yerel bilgisayar kullanılacak |
| **TOPLAM** | **$0** | — |

---

*Rapor Tarihi: Mart 2026*
*Proje: Türkiye Firma Veri Toplama Sistemi*
