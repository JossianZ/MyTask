"""
Domain bulma modülü.
Google araması (SerpAPI veya scraping fallback), Bing ve DuckDuckGo ile
firma domain'lerini bulur. Retry, exponential backoff ve maliyet takibi içerir.
100K+ firma için optimize edilmiş async yapı.
"""

import asyncio
import logging
import random
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus, unquote, urlparse

import aiohttp
from bs4 import BeautifulSoup

from config import AppConfig
from utils.helpers import ProxyManager, UserAgentManager, safe_fetch
from utils.validators import extract_domain_from_url, is_valid_domain, normalize_url

logger = logging.getLogger("TRScraper.domain_finder")

# Google aramasında filtrelenecek domainler (sosyal medya, dizin vb.)
EXCLUDED_DOMAINS = {
    "facebook.com", "twitter.com", "instagram.com", "linkedin.com",
    "youtube.com", "wikipedia.org", "pinterest.com", "tiktok.com",
    "medium.com", "reddit.com", "tumblr.com", "flickr.com",
    "google.com", "google.com.tr", "bing.com", "yahoo.com",
    "yandex.com", "yandex.com.tr",
    "sikayetvar.com", "eksisozluk.com", "donanimhaber.com",
    "sahibinden.com", "hepsiburada.com", "trendyol.com", "n11.com",
    "amazon.com.tr", "gittigidiyor.com",
    "dnb.com", "bloomberg.com", "crunchbase.com",
    "trustpilot.com", "glassdoor.com",
    "yellowpages.com", "yelp.com",
    "maps.google.com", "play.google.com",
    "apps.apple.com", "x.com", "threads.net",
    "tripadvisor.com", "tripadvisor.com.tr",
    "foursquare.com", "yelp.com.tr",
}


class DomainFinder:
    """
    Firma adından domain bulan sınıf.
    SerpAPI destekli + Google/Bing/DuckDuckGo scraping fallback.
    Retry ve exponential backoff mekanizması içerir.
    """

    def __init__(
        self,
        config: AppConfig,
        proxy_manager: ProxyManager,
        ua_manager: UserAgentManager,
        cost_tracker: Any = None,
    ):
        """
        Args:
            config: Uygulama konfigürasyonu.
            proxy_manager: Proxy yöneticisi.
            ua_manager: User-Agent yöneticisi.
            cost_tracker: Maliyet takip nesnesi.
        """
        self.config = config
        self.df_config = config.domain_finder
        self.proxy_manager = proxy_manager
        self.ua_manager = ua_manager
        self.cost_tracker = cost_tracker
        self.semaphore = asyncio.Semaphore(config.scraper.max_concurrent_requests)
        self._request_count = 0
        self._success_count = 0
        self._fail_count = 0
        self._total_bytes = 0
        self._error_details: Dict[str, int] = {}

    @property
    def stats(self) -> Dict[str, Any]:
        """İstatistikleri döndürür."""
        return {
            "total_requests": self._request_count,
            "successful": self._success_count,
            "failed": self._fail_count,
            "total_bytes": self._total_bytes,
            "error_details": dict(self._error_details),
        }

    async def find_domains_batch(
        self,
        session: aiohttp.ClientSession,
        companies: List[str],
        progress_callback=None,
    ) -> List[Tuple[str, Optional[str]]]:
        """
        Firma listesi için toplu domain araması yapar.

        Args:
            session: aiohttp oturumu.
            companies: Firma adları listesi.
            progress_callback: Her firma işlendiğinde çağrılacak callback.

        Returns:
            (firma_adı, domain_url) tuple listesi.
        """
        tasks = []
        for company in companies:
            task = self._find_domain_with_semaphore(session, company, progress_callback)
            tasks.append(task)

        results = await asyncio.gather(*tasks, return_exceptions=True)

        # Exception'ları None'a çevir
        processed = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(f"Domain bulma hatası ({companies[i]}): {result}")
                processed.append((companies[i], None))
                self._fail_count += 1
                self._record_error("unhandled_exception")
            else:
                processed.append(result)

        return processed

    async def _find_domain_with_semaphore(
        self,
        session: aiohttp.ClientSession,
        company: str,
        progress_callback=None,
    ) -> Tuple[str, Optional[str]]:
        """Semaphore ile rate-limited domain araması."""
        async with self.semaphore:
            self._request_count += 1

            # Rate limiting - jitter ile
            delay = self.config.scraper.request_delay
            if delay > 0:
                await asyncio.sleep(delay * random.uniform(0.5, 1.5))

            result = await self._find_domain(session, company)

            if result[1]:
                self._success_count += 1
            else:
                self._fail_count += 1

            if progress_callback:
                progress_callback()

            return result

    async def _find_domain(
        self,
        session: aiohttp.ClientSession,
        company: str,
    ) -> Tuple[str, Optional[str]]:
        """
        Tek bir firma için domain bulur.
        Sırayla: SerpAPI -> Google -> Bing -> DuckDuckGo dener.

        Args:
            session: aiohttp oturumu.
            company: Firma adı.

        Returns:
            (firma_adı, domain_url) tuple.
        """
        url = None

        # 1. SerpAPI ile dene (en güvenilir)
        if self.df_config.serpapi_key:
            url = await self._search_serpapi(session, company)
            if url:
                return (company, url)

        # 2. Google scraping fallback
        url = await self._search_google_scraping(session, company)
        if url:
            return (company, url)

        # 3. Bing scraping fallback
        url = await self._search_bing(session, company)
        if url:
            return (company, url)

        # 4. DuckDuckGo fallback
        url = await self._search_duckduckgo(session, company)
        return (company, url)

    def _record_error(self, error_type: str) -> None:
        """Hata türünü kaydeder."""
        self._error_details[error_type] = self._error_details.get(error_type, 0) + 1

    async def _search_serpapi(
        self,
        session: aiohttp.ClientSession,
        company: str,
    ) -> Optional[str]:
        """
        SerpAPI ile Google araması yapar.
        Retry mekanizması ve maliyet takibi içerir.

        Args:
            session: aiohttp oturumu.
            company: Firma adı.

        Returns:
            Bulunan domain URL veya None.
        """
        query = f"{company} Türkiye"
        params = {
            "q": query,
            "api_key": self.df_config.serpapi_key,
            "engine": "google",
            "gl": self.df_config.search_country,
            "hl": self.df_config.search_lang,
            "num": self.df_config.search_results_count,
        }

        api_url = "https://serpapi.com/search.json"

        for attempt in range(self.config.scraper.max_retries):
            try:
                async with session.get(api_url, params=params) as resp:
                    # Maliyet takibi
                    if self.cost_tracker:
                        self.cost_tracker.record_serpapi_call()
                        self.cost_tracker.record_request(
                            status_code=resp.status,
                            success=resp.status == 200,
                        )

                    if resp.status == 429:
                        wait = 2 ** attempt * random.uniform(3, 6)
                        logger.warning(f"SerpAPI rate limit, {wait:.0f}s bekleniyor")
                        await asyncio.sleep(wait)
                        continue

                    if resp.status != 200:
                        logger.debug(f"SerpAPI {resp.status}: {company}")
                        self._record_error(f"serpapi_{resp.status}")
                        return None

                    data = await resp.json()
                    organic = data.get("organic_results", [])

                    for result in organic:
                        link = result.get("link", "")
                        domain = extract_domain_from_url(link)
                        if domain and self._is_valid_company_domain(domain):
                            return normalize_url(link)

                    return None

            except asyncio.TimeoutError:
                self._record_error("serpapi_timeout")
                if attempt < self.config.scraper.max_retries - 1:
                    await asyncio.sleep(2 ** attempt)
            except Exception as e:
                logger.debug(f"SerpAPI hatası ({company}): {e}")
                self._record_error("serpapi_error")
                return None

        return None

    async def _search_google_scraping(
        self,
        session: aiohttp.ClientSession,
        company: str,
    ) -> Optional[str]:
        """
        Google'ı doğrudan scraping yaparak arama yapar.
        Retry mekanizması ve farklı User-Agent ile tekrar dener.

        Args:
            session: aiohttp oturumu.
            company: Firma adı.

        Returns:
            Bulunan domain URL veya None.
        """
        query = quote_plus(f"{company} Türkiye")
        search_url = f"https://www.google.com/search?q={query}&hl=tr&gl=tr&num=5"

        proxy = self.proxy_manager.get_proxy()

        html, resp_bytes, error = await safe_fetch(
            session=session,
            url=search_url,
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
                self._record_error(f"google_{error}")
            return None

        result = self._parse_google_results(html)
        if not result:
            self._record_error("google_no_result")
        return result

    async def _search_bing(
        self,
        session: aiohttp.ClientSession,
        company: str,
    ) -> Optional[str]:
        """
        Bing arama motoru ile arama yapar.

        Args:
            session: aiohttp oturumu.
            company: Firma adı.

        Returns:
            Bulunan domain URL veya None.
        """
        query = quote_plus(f"{company} Türkiye")
        search_url = f"https://www.bing.com/search?q={query}&setlang=tr&cc=TR"

        proxy = self.proxy_manager.get_proxy()

        html, resp_bytes, error = await safe_fetch(
            session=session,
            url=search_url,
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
                self._record_error(f"bing_{error}")
            return None

        result = self._parse_bing_results(html)
        if not result:
            self._record_error("bing_no_result")
        return result

    async def _search_duckduckgo(
        self,
        session: aiohttp.ClientSession,
        company: str,
    ) -> Optional[str]:
        """
        DuckDuckGo HTML ile arama yapar (son fallback).

        Args:
            session: aiohttp oturumu.
            company: Firma adı.

        Returns:
            Bulunan domain URL veya None.
        """
        query = quote_plus(f"{company} Türkiye")
        search_url = f"https://html.duckduckgo.com/html/?q={query}"

        proxy = self.proxy_manager.get_proxy()

        html, resp_bytes, error = await safe_fetch(
            session=session,
            url=search_url,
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
                self._record_error(f"ddg_{error}")
            return None

        result = self._parse_duckduckgo_results(html)
        if not result:
            self._record_error("ddg_no_result")
        return result

    def _parse_google_results(self, html: str) -> Optional[str]:
        """
        Google arama sonuç HTML'ini parse eder.

        Args:
            html: Google arama sonuç sayfası HTML.

        Returns:
            İlk geçerli domain URL veya None.
        """
        try:
            soup = BeautifulSoup(html, "lxml")

            # Google sonuç linkleri - birden fazla CSS selector dene
            selectors = [
                "div.g a[href]",
                "div.yuRUbf a[href]",
                "div[data-header-feature] a[href]",
            ]

            for selector in selectors:
                for a_tag in soup.select(selector):
                    href = a_tag.get("href", "")
                    if href.startswith("/url?q="):
                        href = unquote(href.split("/url?q=")[1].split("&")[0])

                    if not href.startswith("http"):
                        continue

                    domain = extract_domain_from_url(href)
                    if domain and self._is_valid_company_domain(domain):
                        return normalize_url(href)

            # Genel fallback - tüm linkleri tara
            for a_tag in soup.find_all("a", href=True):
                href = a_tag["href"]
                if href.startswith("http") and "google" not in href:
                    domain = extract_domain_from_url(href)
                    if domain and self._is_valid_company_domain(domain):
                        return normalize_url(href)

        except Exception as e:
            logger.debug(f"Google parse hatası: {e}")
            self._record_error("google_parse_error")

        return None

    def _parse_bing_results(self, html: str) -> Optional[str]:
        """
        Bing arama sonuç HTML'ini parse eder.

        Args:
            html: Bing arama sonuç sayfası HTML.

        Returns:
            İlk geçerli domain URL veya None.
        """
        try:
            soup = BeautifulSoup(html, "lxml")

            # Bing organik sonuç linkleri
            selectors = [
                "li.b_algo h2 a[href]",
                "li.b_algo a[href]",
                "ol#b_results li h2 a[href]",
            ]

            for selector in selectors:
                for a_tag in soup.select(selector):
                    href = a_tag.get("href", "")
                    if not href.startswith("http"):
                        continue

                    domain = extract_domain_from_url(href)
                    if domain and self._is_valid_company_domain(domain):
                        return normalize_url(href)

        except Exception as e:
            logger.debug(f"Bing parse hatası: {e}")
            self._record_error("bing_parse_error")

        return None

    def _parse_duckduckgo_results(self, html: str) -> Optional[str]:
        """
        DuckDuckGo arama sonuç HTML'ini parse eder.

        Args:
            html: DuckDuckGo arama sonuç sayfası HTML.

        Returns:
            İlk geçerli domain URL veya None.
        """
        try:
            soup = BeautifulSoup(html, "lxml")

            # DuckDuckGo sonuç linkleri - birden fazla selector
            selectors = [
                "a.result__a[href]",
                "div.result__body a[href]",
                "h2.result__title a[href]",
            ]

            for selector in selectors:
                for a_tag in soup.select(selector):
                    href = a_tag.get("href", "")

                    # DuckDuckGo redirect URL'lerini çöz
                    if "duckduckgo.com" in href and "uddg=" in href:
                        try:
                            href = unquote(href.split("uddg=")[1].split("&")[0])
                        except (IndexError, ValueError):
                            continue

                    if not href.startswith("http"):
                        continue

                    domain = extract_domain_from_url(href)
                    if domain and self._is_valid_company_domain(domain):
                        return normalize_url(href)

        except Exception as e:
            logger.debug(f"DuckDuckGo parse hatası: {e}")
            self._record_error("ddg_parse_error")

        return None

    def _is_valid_company_domain(self, domain: str) -> bool:
        """
        Domain'in geçerli bir firma domaini olup olmadığını kontrol eder.

        Args:
            domain: Kontrol edilecek domain.

        Returns:
            True ise geçerli firma domaini.
        """
        if not domain:
            return False

        domain = domain.lower().strip()

        # Temel doğrulama
        if not is_valid_domain(domain):
            return False

        # Excluded domain kontrolü
        for excluded in EXCLUDED_DOMAINS:
            if domain == excluded or domain.endswith("." + excluded):
                return False

        return True
