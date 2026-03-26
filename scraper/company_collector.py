"""
Firma listesi toplama modulu.
CSV dosyasindan firma okuma, web'den gercek firma kazima ve
mock veri uretme islemleri.
Turk is rehberleri, arama motorlari ve dizin sitelerinden
gercek firma adlarini toplar.
"""

import asyncio
import logging
import random
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote_plus

import aiohttp
import pandas as pd
from bs4 import BeautifulSoup

from config import AppConfig
from utils.helpers import ProxyManager, UserAgentManager, safe_fetch
from utils.validators import clean_company_name

logger = logging.getLogger("TRScraper.collector")

# Gercek tuzel kisilik son ekleri (zorunlu)
# Sadece bunlarla biten metinler firma adi olarak kabul edilir
LEGAL_SUFFIX_PATTERN = re.compile(
    r'(?:'
    r'A\.?\s?Ş\.?'
    r'|Ltd\.?\s?(?:Şti|Sti)\.?'
    r'|San\.?\s?(?:ve\s)?Tic\.?\s?(?:A\.?\s?Ş\.?|Ltd\.?\s?(?:Şti|Sti)\.?)?'
    r'|Holding\s?(?:A\.?\s?Ş\.?)?'
    r'|(?:DIŞ|IÇ|D[Ii][Ss])\s?T[Ii][Cc]\.?\s?(?:A\.?\s?Ş\.?|Ltd\.?\s?(?:Şti|Sti)\.?)?'
    r')\s*$',
    re.UNICODE
)

# Firma adini tanimlayan regex pattern'leri
COMPANY_NAME_PATTERNS = [
    # Buyuk harfle baslayan, tuzel kisilik son eki ile biten
    re.compile(
        r'(?:^|[\s,;\(\)\[\]\|\n])'
        r'([A-ZÇĞİÖŞÜ][A-ZÇĞİÖŞÜa-zçğıöşü0-9\s\.\-&\']{2,55}'
        r'(?:A\.?\s?Ş\.?|Ltd\.?\s?(?:Şti|Sti)\.?|San\.?\s?(?:ve\s)?Tic\.?(?:\s?A\.?Ş\.?)?'
        r'|Holding(?:\s?A\.?Ş\.?)?))',
        re.UNICODE
    ),
]

# Birlesik firma adlarini ayirmak icin suffix boundary pattern
SUFFIX_SPLIT_PATTERN = re.compile(
    r'(A\.Ş\.?|Ltd\.\s?Şti\.?|Ltd\.\s?Sti\.?|San\.\s?(?:ve\s)?Tic\.?(?:\s?A\.Ş\.?)?)',
    re.UNICODE
)

# Firma adi icermesi muhtemel HTML tag/attribute listesi
COMPANY_SELECTORS = [
    "h1", "h2", "h3",
    ".company-name", ".firma-adi", ".sirket-adi",
    ".company-title", ".firm-name",
    "[itemprop='name']",
    ".result-title", ".listing-title",
    "td.company", "td.firma",
    ".card-title", ".list-group-item",
    "a.company-link", "a.firma-link",
]

# Filtrelenecek kelimeler (firma adi olmayan sonuclar)
NOISE_WORDS = {
    "anasayfa", "giris", "kayit", "iletisim", "hakkimizda",
    "arama sonuclari", "firma ara", "sirket ara", "search results",
    "cookie", "gizlilik", "kvkk", "copyright", "tum haklari",
    "devamini oku", "detay", "daha fazla", "sayfa", "page",
    "loading", "yukleniyor", "reklam", "advertisement",
    "sirada yer", "sirasinda", "faaliyet gost", "bilgileri icin",
    "tiklayin", "kurumsal firma", "rehberindeki",
    "sirketleri listesi", "firmalari listesi",
    "firmalari", "firmaları", "nasil", "nasıl", "nedir",
    "yilinda", "yılında", "tarafindan", "tarafından",
    "organizasyon", "resmi kurum", "lekesi", "temizleyici",
    "en iyi", "listesi", "nelerdir", "rehberi",
    "sektorleri", "sekt\u00f6rleri", "kategorileri",
    "yan sanayi", "otomotiv sanayi", "kire\u00e7 sanayi",
}


class CompanyCollector:
    """
    Internetten gercek Turk firma adlarini toplayan sinif.
    Arama motorlari ve is rehberi sitelerinden firma kazir.
    """

    def __init__(
        self,
        config: AppConfig,
        proxy_manager: ProxyManager,
        ua_manager: UserAgentManager,
        cost_tracker: Any = None,
    ):
        self.config = config
        self.cc_config = config.collector
        self.proxy_manager = proxy_manager
        self.ua_manager = ua_manager
        self.cost_tracker = cost_tracker
        self.semaphore = asyncio.Semaphore(config.scraper.max_concurrent_requests)

        self._companies: Set[str] = set()
        self._queries_searched = 0
        self._pages_scraped = 0
        self._total_bytes = 0
        self._errors: Dict[str, int] = {}

    @property
    def stats(self) -> Dict[str, Any]:
        return {
            "companies_found": len(self._companies),
            "queries_searched": self._queries_searched,
            "pages_scraped": self._pages_scraped,
            "total_bytes": self._total_bytes,
            "errors": dict(self._errors),
        }

    def _record_error(self, err_type: str) -> None:
        self._errors[err_type] = self._errors.get(err_type, 0) + 1

    def _generate_search_queries(self) -> List[str]:
        """Sektor + sehir kombinasyonlarindan arama sorgulari uretir."""
        queries = []
        sectors = self.cc_config.sectors
        cities = self.cc_config.cities
        templates = self.cc_config.query_templates

        for template in templates:
            for sector in sectors:
                for city in cities:
                    q = template.format(sector=sector, city=city)
                    queries.append(q)

        # Karistir - farkli sektor/sehir kombinasyonlarini dengeli tara
        random.shuffle(queries)
        return queries

    async def collect_companies(
        self,
        session: aiohttp.ClientSession,
        target_count: int = 0,
        progress_callback=None,
    ) -> List[str]:
        """
        Internetten gercek Turk firma adlarini toplar.

        Args:
            session: aiohttp oturumu.
            target_count: Hedef firma sayisi (0 = config'den al).
            progress_callback: Her batch sonunda cagrilan callback.

        Returns:
            Benzersiz firma adlari listesi.
        """
        if target_count <= 0:
            target_count = self.cc_config.target_count

        queries = self._generate_search_queries()
        logger.info(
            f"Toplam {len(queries)} arama sorgusu uretildi, "
            f"hedef: {target_count} firma"
        )

        batch_size = self.cc_config.batch_size

        for i in range(0, len(queries), batch_size):
            if len(self._companies) >= target_count:
                logger.info(f"Hedef firma sayisina ulasildi: {len(self._companies)}")
                break

            batch = queries[i:i + batch_size]
            tasks = []
            for query in batch:
                tasks.append(self._search_and_extract(session, query))

            await asyncio.gather(*tasks, return_exceptions=True)

            if progress_callback:
                progress_callback(len(self._companies))

            logger.debug(
                f"Batch {i//batch_size + 1}: "
                f"{len(self._companies)} firma toplandi"
            )

        # Sonuclari temizle ve dondur
        result = list(self._companies)[:target_count]
        logger.info(f"Toplam {len(result)} benzersiz firma toplandi")
        return result

    async def _search_and_extract(
        self, session: aiohttp.ClientSession, query: str
    ) -> None:
        """Tek bir arama sorgusu icin arama yap ve firma adlarini cikar."""
        async with self.semaphore:
            # Rate limiting
            delay = self.config.scraper.request_delay
            if delay > 0:
                await asyncio.sleep(delay * random.uniform(0.8, 2.0))

            self._queries_searched += 1

            # Birden fazla arama motoru dene
            for engine in self.cc_config.search_engines:
                companies = await self._search_engine(session, query, engine)
                if companies:
                    self._companies.update(companies)
                    return

    async def _search_engine(
        self,
        session: aiohttp.ClientSession,
        query: str,
        engine: str,
    ) -> Set[str]:
        """Belirtilen arama motoruyla arama yapar ve firma adlarini cikarir."""
        encoded_q = quote_plus(query)

        if engine == "google":
            url = f"https://www.google.com/search?q={encoded_q}&hl=tr&gl=tr&num=20"
        elif engine == "bing":
            url = f"https://www.bing.com/search?q={encoded_q}&setlang=tr&cc=TR&count=20"
        elif engine == "duckduckgo":
            url = f"https://html.duckduckgo.com/html/?q={encoded_q}"
        else:
            return set()

        proxy = self.proxy_manager.get_proxy()

        html, resp_bytes, error = await safe_fetch(
            session=session,
            url=url,
            proxy=proxy,
            logger=logger,
            max_retries=2,
            retry_delay=self.config.scraper.retry_delay,
            ua_manager=self.ua_manager,
            cost_tracker=self.cost_tracker,
        )

        self._total_bytes += resp_bytes

        if not html:
            if error:
                self._record_error(f"{engine}_{error}")
            return set()

        self._pages_scraped += 1

        # Arama sonuc linklerini topla
        result_urls = self._extract_result_urls(html, engine)

        # Sonuc sayfalarindan firma adlarini cikar
        companies = set()

        # Oncelikle arama sonuclari basliklarindan firma adi cikar
        companies.update(self._extract_companies_from_search_results(html, engine))

        # Sonuc linklerindeki sayfalari da tara (ilk 5)
        link_tasks = []
        for link_url in result_urls[:5]:
            link_tasks.append(self._scrape_page_for_companies(session, link_url))

        if link_tasks:
            page_results = await asyncio.gather(*link_tasks, return_exceptions=True)
            for page_companies in page_results:
                if isinstance(page_companies, set):
                    companies.update(page_companies)

        return companies

    def _extract_result_urls(self, html: str, engine: str) -> List[str]:
        """Arama sonuclarindan URL'leri cikarir."""
        urls = []
        try:
            soup = BeautifulSoup(html, "lxml")

            if engine == "google":
                for a in soup.select("div.g a[href]"):
                    href = a.get("href", "")
                    if href.startswith("/url?q="):
                        href = href.split("/url?q=")[1].split("&")[0]
                    if href.startswith("http") and "google" not in href:
                        urls.append(href)

            elif engine == "bing":
                for a in soup.select("li.b_algo h2 a[href]"):
                    href = a.get("href", "")
                    if href.startswith("http"):
                        urls.append(href)

            elif engine == "duckduckgo":
                for a in soup.select("a.result__a[href]"):
                    href = a.get("href", "")
                    if "duckduckgo.com" in href and "uddg=" in href:
                        try:
                            from urllib.parse import unquote
                            href = unquote(href.split("uddg=")[1].split("&")[0])
                        except (IndexError, ValueError):
                            continue
                    if href.startswith("http"):
                        urls.append(href)

        except Exception as e:
            logger.debug(f"URL cikarma hatasi ({engine}): {e}")

        return urls

    def _extract_companies_from_search_results(
        self, html: str, engine: str
    ) -> Set[str]:
        """Arama sonuc basliklarindan firma adlarini cikarir."""
        companies = set()
        try:
            soup = BeautifulSoup(html, "lxml")

            # Arama sonuc basliklarini al
            titles = []
            if engine == "google":
                for h3 in soup.select("div.g h3"):
                    titles.append(h3.get_text(strip=True))
                # Snippet'lardan da al
                for span in soup.select("div.g span"):
                    titles.append(span.get_text(strip=True))
            elif engine == "bing":
                for h2 in soup.select("li.b_algo h2"):
                    titles.append(h2.get_text(strip=True))
                for p in soup.select("li.b_algo p"):
                    titles.append(p.get_text(strip=True))
            elif engine == "duckduckgo":
                for a in soup.select("a.result__a"):
                    titles.append(a.get_text(strip=True))
                for div in soup.select("a.result__snippet"):
                    titles.append(div.get_text(strip=True))

            # Her basliktan firma adlarini cikar
            for title in titles:
                extracted = self._extract_company_names_from_text(title)
                companies.update(extracted)

        except Exception as e:
            logger.debug(f"Baslik cikarma hatasi: {e}")

        return companies

    async def _scrape_page_for_companies(
        self,
        session: aiohttp.ClientSession,
        url: str,
    ) -> Set[str]:
        """Bir web sayfasindan firma adlarini cikarir."""
        proxy = self.proxy_manager.get_proxy()

        html, resp_bytes, error = await safe_fetch(
            session=session,
            url=url,
            proxy=proxy,
            logger=logger,
            max_retries=1,
            retry_delay=0.5,
            ua_manager=self.ua_manager,
            cost_tracker=self.cost_tracker,
            max_size=3 * 1024 * 1024,  # 3MB limit
        )

        self._total_bytes += resp_bytes

        if not html:
            return set()

        self._pages_scraped += 1
        companies = set()

        try:
            soup = BeautifulSoup(html, "lxml")

            # 1. Bilinen CSS selector'lar ile firma adlarini cikar
            for selector in COMPANY_SELECTORS:
                try:
                    for tag in soup.select(selector):
                        text = tag.get_text(strip=True)
                        extracted = self._extract_company_names_from_text(text)
                        companies.update(extracted)
                except Exception:
                    continue

            # 2. Tablo satirlarindan firma adlarini cikar
            for table in soup.find_all("table"):
                for row in table.find_all("tr"):
                    cells = row.find_all(["td", "th"])
                    for cell in cells:
                        text = cell.get_text(strip=True)
                        extracted = self._extract_company_names_from_text(text)
                        companies.update(extracted)

            # 3. Liste ogeleri (<li>) icinden firma adlarini cikar
            for li in soup.find_all("li"):
                text = li.get_text(strip=True)
                if len(text) > 5 and len(text) < 120:
                    extracted = self._extract_company_names_from_text(text)
                    companies.update(extracted)

            # 4. Genel metin iceriginden regex ile firma adlarini cikar
            body_text = soup.get_text(separator="\n", strip=True)
            for pattern in COMPANY_NAME_PATTERNS:
                matches = pattern.findall(body_text)
                for match in matches:
                    cleaned = self._clean_company_candidate(match)
                    if cleaned:
                        companies.add(cleaned)

        except Exception as e:
            logger.debug(f"Sayfa parse hatasi ({url}): {e}")
            self._record_error("page_parse_error")

        return companies

    def _extract_company_names_from_text(self, text: str) -> Set[str]:
        """Metin icerisinden firma adi adaylarini cikarir."""
        companies = set()

        if not text or len(text) < 5:
            return companies

        # Regex pattern'leri ile firma adlarini bul
        for pattern in COMPANY_NAME_PATTERNS:
            matches = pattern.findall(text)
            for match in matches:
                # Birlesik firma adlarini ayir
                split_names = self._split_merged_companies(match)
                for name in split_names:
                    cleaned = self._clean_company_candidate(name)
                    if cleaned:
                        companies.add(cleaned)

        return companies

    def _split_merged_companies(self, text: str) -> List[str]:
        """
        Birlesik firma adlarini suffix sinirlarindan ayirir.
        Orn: 'ABC A.Ş. XYZ Ltd. Şti.' -> ['ABC A.Ş.', 'XYZ Ltd. Şti.']
        """
        parts = []
        # Suffix'leri bul ve her birinin sonrasinda kes
        last_end = 0
        for m in SUFFIX_SPLIT_PATTERN.finditer(text):
            end = m.end()
            part = text[last_end:end].strip()
            if part:
                parts.append(part)
            last_end = end

        # Suffix bulunamadiysa orijinal metni dondur
        if not parts:
            return [text]

        return parts

    def _clean_company_candidate(self, name: str) -> Optional[str]:
        """Firma adi adayini temizler ve dogrular."""
        if not name:
            return None

        # Bosluk temizligi
        name = " ".join(name.split())
        name = name.strip(" .-,;:\"'()[]{}|/\\")

        # Noise prefix temizleme: cumle parcasi ile baslarsa kirp
        # Son buyuk harfle baslayan kelimeyi bul (firma adi baslangici)
        # Ornek: "sirada yer alan Colakoglu Metalurji A.S." -> "Colakoglu Metalurji A.S."
        name = self._trim_noise_prefix(name)

        if not name:
            return None

        # Minimum/maksimum uzunluk
        if len(name) < 5 or len(name) > 100:
            return None

        # En az 2 kelime olmali
        words = name.split()
        if len(words) < 2 or len(words) > 15:
            return None

        # Ilk karakter buyuk harf olmali
        if not name[0].isupper():
            return None

        # Noise filtreleme
        name_lower = name.lower()
        for noise in NOISE_WORDS:
            if noise in name_lower:
                return None

        # Tuzel kisilik son eki icermeli (A.S., Ltd. Sti., San. Tic., Holding)
        # Sadece "Sanayi" veya "Ticaret" tek basina yeterli degil
        if not LEGAL_SUFFIX_PATTERN.search(name):
            return None

        # Son ek oncesinde en az 1 anlamli kelime olmali
        suffix_match = LEGAL_SUFFIX_PATTERN.search(name)
        if suffix_match:
            prefix = name[:suffix_match.start()].strip()
            prefix_words = [w for w in prefix.split() if len(w) > 1]
            if len(prefix_words) < 1:
                return None

        # Clean
        cleaned = clean_company_name(name)
        if cleaned and len(cleaned) >= 5:
            return cleaned

        return None

    def _trim_noise_prefix(self, name: str) -> str:
        """
        Firma adinin onundeki cumle parcalarini temizler.
        Buyuk harfle baslayan ilk 'anlamli' kelimeyi bulup
        onundan keser.

        Ornek:
          'sirada yer alan Colakoglu Metalurji A.S.' -> 'Colakoglu Metalurji A.S.'
          'Colakoglu Metalurji A.S.' -> 'Colakoglu Metalurji A.S.' (degismez)
        """
        if not name:
            return name

        # Zaten buyuk harfle basliyorsa, ilk kelimenin kendisi
        # kucuk Turkce kelime olup olmadigini kontrol et
        words = name.split()
        if not words:
            return name

        # Kucuk harfle baslayan on eki atla
        trim_idx = 0
        noise_starters = {
            "bir", "bu", "de", "da", "ve", "ile", "icin", "olan",
            "yer", "alan", "ise", "sonra", "daha", "en", "gibi",
            "kadar", "den", "dan", "nin", "nun", "deki", "daki",
            "dir", "tir", "ki", "mi", "mu", "lar", "ler",
        }

        for i, word in enumerate(words):
            w_clean = word.strip(".,;:()[]")
            # Kucuk harfle baslayan veya bilinen noise kelime ise atla
            if (w_clean and w_clean[0].islower()) or w_clean.lower() in noise_starters:
                trim_idx = i + 1
            else:
                # Buyuk harfle baslayan kelimeye ulastik, dur
                break

        if trim_idx > 0 and trim_idx < len(words):
            name = " ".join(words[trim_idx:])

        return name.strip()


def load_from_csv(file_path: str) -> List[str]:
    """
    CSV dosyasindan firma adlarini yukler.
    CSV'nin ilk sutunu firma adi olmalidir.

    Args:
        file_path: CSV dosya yolu.

    Returns:
        Firma adlari listesi.
    """
    path = Path(file_path)
    if not path.exists():
        logger.error(f"CSV dosyasi bulunamadi: {file_path}")
        return []

    companies = []
    encodings = ["utf-8", "utf-8-sig", "latin-1", "iso-8859-9", "cp1254"]

    for enc in encodings:
        try:
            df = pd.read_csv(path, encoding=enc, dtype=str)
            col = df.columns[0]
            companies = df[col].dropna().str.strip().tolist()
            companies = [clean_company_name(c) for c in companies if c.strip()]
            logger.info(f"CSV'den {len(companies)} firma yuklendi ({enc})")
            return companies
        except UnicodeDecodeError:
            continue
        except Exception as e:
            logger.error(f"CSV okuma hatasi ({enc}): {e}")
            continue

    logger.error(f"CSV dosyasi okunamadi: {file_path}")
    return []


def generate_mock_companies(count: int = 100_000) -> List[str]:
    """
    Test amacli gercekci Turk firma adlari uretir.

    Args:
        count: Uretilecek firma sayisi.

    Returns:
        Firma adlari listesi.
    """
    SECTORS = [
        "Tekstil", "Gida", "Otomotiv", "Insaat", "Makine", "Kimya",
        "Plastik", "Metal", "Elektrik", "Elektronik", "Mobilya", "Ambalaj",
        "Tarim", "Enerji", "Madencilik", "Lojistik", "Nakliye", "Demir Celik",
    ]
    CITIES = [
        "Istanbul", "Ankara", "Izmir", "Bursa", "Kocaeli", "Gaziantep",
        "Konya", "Adana", "Mersin", "Kayseri", "Denizli", "Eskisehir",
    ]
    SUFFIXES = [
        "A.S.", "Ltd. Sti.", "San. Tic. A.S.", "San. ve Tic. Ltd. Sti.",
        "Tic. Ltd. Sti.", "Holding A.S.", "Sanayi A.S.",
    ]
    NAMES = [
        "Anadolu", "Ege", "Marmara", "Atlas", "Doruk", "Zirve",
        "Kale", "Celik", "Demir", "Altin", "Deniz", "Yildiz",
        "Basak", "Bolat", "Doga", "Isik", "Kaya", "Lider", "Vatan",
    ]

    logger.info(f"{count} adet mock firma adi uretiliyor...")
    companies = set()
    attempts = 0
    max_attempts = count * 3

    while len(companies) < count and attempts < max_attempts:
        attempts += 1
        strategy = random.randint(1, 4)
        if strategy == 1:
            name = f"{random.choice(NAMES)} {random.choice(SECTORS)} {random.choice(SUFFIXES)}"
        elif strategy == 2:
            n1, n2 = random.sample(NAMES, 2)
            name = f"{n1} {n2} {random.choice(SUFFIXES)}"
        elif strategy == 3:
            name = f"{random.choice(CITIES)} {random.choice(SECTORS)} {random.choice(SUFFIXES)}"
        else:
            name = f"{random.choice(NAMES)} {random.choice(CITIES)} {random.choice(SECTORS)} {random.choice(SUFFIXES)}"
        companies.add(name)

    result = list(companies)[:count]
    logger.info(f"{len(result)} adet mock firma adi uretildi")
    return result


def load_companies(
    csv_path: Optional[str] = None,
    mock_count: int = 0,
) -> List[str]:
    """
    Firma listesi yukler. CSV verilmisse CSV'den, aksi halde mock uretir.
    Not: Web'den kazima icin CompanyCollector sinifini kullanin.

    Args:
        csv_path: Opsiyonel CSV dosya yolu.
        mock_count: Mock firma sayisi (0 ise CSV zorunlu).

    Returns:
        Firma adlari listesi.
    """
    companies = []

    if csv_path:
        csv_companies = load_from_csv(csv_path)
        companies.extend(csv_companies)
        logger.info(f"CSV'den {len(csv_companies)} firma eklendi")

    if mock_count > 0:
        mock_companies = generate_mock_companies(mock_count)
        companies.extend(mock_companies)
        logger.info(f"Mock olarak {len(mock_companies)} firma eklendi")

    if not companies:
        logger.warning("Firma kaynagi bulunamadi, 100.000 mock firma uretiliyor")
        companies = generate_mock_companies(100_000)

    # Duplicate temizligi
    original_count = len(companies)
    companies = list(dict.fromkeys(companies))
    removed = original_count - len(companies)
    if removed > 0:
        logger.info(f"{removed} duplicate firma kaldirildi")

    logger.info(f"Toplam {len(companies)} firma hazir")
    return companies
