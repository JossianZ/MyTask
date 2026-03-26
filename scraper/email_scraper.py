"""
Email çıkarma modülü.
Firma web sitelerinden async olarak email adreslerini toplar.
Retry, maliyet takibi ve hata kategorisi içerir.
100K+ firma için optimize edilmiş yüksek performanslı yapı.
"""

import asyncio
import logging
import random
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin

import aiohttp
from bs4 import BeautifulSoup

from config import AppConfig
from utils.helpers import ProxyManager, UserAgentManager, safe_fetch
from utils.validators import (
    extract_domain_from_url,
    extract_emails_from_text,
    is_valid_email,
)

logger = logging.getLogger("TRScraper.email_scraper")

# JavaScript ile gizlenmiş email pattern'leri
JS_EMAIL_PATTERNS = [
    # document.write ile yazılan email'ler
    re.compile(r"document\.write\(['\"]([^'\"]*@[^'\"]*)['\"]", re.IGNORECASE),
    # Obfuscated email: "user" + "@" + "domain.com"
    re.compile(r"['\"](\w+)['\"].*?['\"]@['\"].*?['\"]([^'\"]+)['\"]", re.IGNORECASE),
    # data-email attribute'ları
    re.compile(r'data-email=["\']([^"\']+@[^"\']+)["\']', re.IGNORECASE),
    # href="mailto:" (encoded)
    re.compile(r'href=["\']mailto:([^"\'?]+)', re.IGNORECASE),
]


class EmailScraper:
    """
    Web sitelerinden email adresi çıkaran sınıf.
    Birden fazla sayfa tarar, regex ile email bulur,
    bulunamazsa tahmini email üretir.
    Retry ve maliyet takibi içerir.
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
        self.es_config = config.email_scraper
        self.proxy_manager = proxy_manager
        self.ua_manager = ua_manager
        self.cost_tracker = cost_tracker
        self.semaphore = asyncio.Semaphore(config.scraper.max_concurrent_requests)
        self._request_count = 0
        self._emails_found = 0
        self._emails_guessed = 0
        self._fail_count = 0
        self._total_bytes = 0
        self._pages_scraped = 0
        self._error_details: Dict[str, int] = {}

    @property
    def stats(self) -> Dict[str, Any]:
        """İstatistikleri döndürür."""
        return {
            "total_requests": self._request_count,
            "emails_found": self._emails_found,
            "emails_guessed": self._emails_guessed,
            "failed": self._fail_count,
            "total_bytes": self._total_bytes,
            "pages_scraped": self._pages_scraped,
            "error_details": dict(self._error_details),
        }

    def _record_error(self, error_type: str) -> None:
        """Hata türünü kaydeder."""
        self._error_details[error_type] = self._error_details.get(error_type, 0) + 1

    async def scrape_emails_batch(
        self,
        session: aiohttp.ClientSession,
        companies_with_domains: List[Tuple[str, Optional[str]]],
        progress_callback=None,
    ) -> List[Dict]:
        """
        Firma listesi için toplu email araması yapar.

        Args:
            session: aiohttp oturumu.
            companies_with_domains: (firma_adı, domain_url) tuple listesi.
            progress_callback: Her firma işlendiğinde çağrılacak callback.

        Returns:
            Firma bilgilerini içeren dict listesi.
        """
        tasks = []
        for company, domain_url in companies_with_domains:
            task = self._scrape_with_semaphore(
                session, company, domain_url, progress_callback
            )
            tasks.append(task)

        results = await asyncio.gather(*tasks, return_exceptions=True)

        # Exception'ları temizle
        processed = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                company = companies_with_domains[i][0]
                domain = companies_with_domains[i][1]
                logger.error(f"Email scrape hatası ({company}): {result}")
                processed.append({
                    "firma_adi": company,
                    "website": domain or "",
                    "email": "",
                    "email_source": "error",
                    "all_emails": "",
                })
                self._fail_count += 1
                self._record_error("unhandled_exception")
            else:
                processed.append(result)

        return processed

    async def _scrape_with_semaphore(
        self,
        session: aiohttp.ClientSession,
        company: str,
        domain_url: Optional[str],
        progress_callback=None,
    ) -> Dict:
        """Semaphore ile rate-limited email scraping."""
        async with self.semaphore:
            self._request_count += 1

            # Rate limiting - jitter ile
            delay = self.config.scraper.request_delay
            if delay > 0:
                await asyncio.sleep(delay * random.uniform(0.5, 1.5))

            result = await self._scrape_emails(session, company, domain_url)

            if progress_callback:
                progress_callback()

            return result

    async def _scrape_emails(
        self,
        session: aiohttp.ClientSession,
        company: str,
        domain_url: Optional[str],
    ) -> Dict:
        """
        Tek bir firma için email scraping yapar.

        Args:
            session: aiohttp oturumu.
            company: Firma adı.
            domain_url: Firma web sitesi URL.

        Returns:
            Firma bilgilerini içeren dict.
        """
        result = {
            "firma_adi": company,
            "website": domain_url or "",
            "email": "",
            "email_source": "",
            "all_emails": "",
        }

        if not domain_url:
            result["email_source"] = "no_domain"
            return result

        # Tüm hedef sayfaları tara
        all_emails = set()
        proxy = self.proxy_manager.get_proxy()

        tasks = []
        for path in self.es_config.target_paths:
            url = urljoin(domain_url, path)
            tasks.append(self._extract_emails_from_page(session, url, proxy))

        page_results = await asyncio.gather(*tasks, return_exceptions=True)

        for page_emails in page_results:
            if isinstance(page_emails, Exception):
                continue
            if page_emails:
                all_emails.update(page_emails)

        # Domain ile eşleşen emailleri filtrele (daha güvenilir)
        domain = extract_domain_from_url(domain_url)
        # www. kaldır
        clean_domain = domain
        if clean_domain and clean_domain.startswith("www."):
            clean_domain = clean_domain[4:]

        domain_emails = []
        other_emails = []

        for email in all_emails:
            email_domain = email.split("@")[1] if "@" in email else ""
            if clean_domain and clean_domain in email_domain:
                domain_emails.append(email)
            else:
                other_emails.append(email)

        # Öncelik: domain eşleşen > diğer
        sorted_emails = domain_emails + other_emails

        if sorted_emails:
            result["email"] = sorted_emails[0]
            result["all_emails"] = "; ".join(sorted_emails)
            result["email_source"] = "scraped"
            self._emails_found += 1
            logger.debug(f"Email bulundu: {company} -> {sorted_emails[0]}")
        elif self.es_config.generate_guessed_emails and clean_domain:
            # Tahmini email üret
            guessed = self._generate_guessed_emails(clean_domain)
            if guessed:
                result["email"] = guessed[0]
                result["all_emails"] = "; ".join(guessed)
                result["email_source"] = "guessed"
                self._emails_guessed += 1
                logger.debug(f"Email tahmin edildi: {company} -> {guessed[0]}")
        else:
            result["email_source"] = "not_found"
            self._fail_count += 1

        return result

    async def _extract_emails_from_page(
        self,
        session: aiohttp.ClientSession,
        url: str,
        proxy: Optional[str] = None,
    ) -> List[str]:
        """
        Tek bir sayfadan email adreslerini çıkarır.
        Retry mekanizması ile çalışır.

        Args:
            session: aiohttp oturumu.
            url: Taranacak sayfa URL.
            proxy: Opsiyonel proxy.

        Returns:
            Email adresleri listesi.
        """
        html, resp_bytes, error = await safe_fetch(
            session=session,
            url=url,
            proxy=proxy,
            max_size=self.es_config.max_page_size,
            logger=logger,
            max_retries=self.config.scraper.max_retries,
            retry_delay=self.config.scraper.retry_delay,
            ua_manager=self.ua_manager,
            cost_tracker=self.cost_tracker,
        )

        self._total_bytes += resp_bytes

        if not html:
            if error:
                self._record_error(f"page_{error}")
            return []

        self._pages_scraped += 1
        emails = set()

        # 1. Ham HTML'den regex ile email çıkar
        raw_emails = extract_emails_from_text(html)
        emails.update(raw_emails)

        # 2. JavaScript obfuscated email'leri tespit et
        for pattern in JS_EMAIL_PATTERNS:
            matches = pattern.findall(html)
            for match in matches:
                if isinstance(match, tuple):
                    candidate = "@".join(match)
                else:
                    candidate = match
                candidate = candidate.strip().lower()
                if is_valid_email(candidate):
                    emails.add(candidate)

        # 3. BeautifulSoup ile yapısal arama
        try:
            soup = BeautifulSoup(html, "lxml")

            # mailto: linkleri
            for a_tag in soup.find_all("a", href=True):
                href = a_tag.get("href", "")
                if href.lower().startswith("mailto:"):
                    email = href[7:].split("?")[0].strip()
                    if is_valid_email(email):
                        emails.add(email.lower())

            # data-email, data-mail gibi attribute'lar
            for tag in soup.find_all(attrs={"data-email": True}):
                email = tag.get("data-email", "").strip()
                if is_valid_email(email):
                    emails.add(email.lower())

            for tag in soup.find_all(attrs={"data-mail": True}):
                email = tag.get("data-mail", "").strip()
                if is_valid_email(email):
                    emails.add(email.lower())

            # Metin içeriğinden email çıkar
            text = soup.get_text(separator=" ", strip=True)
            text_emails = extract_emails_from_text(text)
            emails.update(text_emails)

            # title ve alt attribute'larını da tara
            for tag in soup.find_all(True, attrs={"title": True}):
                title_emails = extract_emails_from_text(tag.get("title", ""))
                emails.update(title_emails)

        except Exception as e:
            logger.debug(f"BeautifulSoup parse hatası ({url}): {e}")
            self._record_error("parse_error")

        return list(emails)

    def _generate_guessed_emails(self, domain: str) -> List[str]:
        """
        Domain'e dayalı tahmini email adresleri üretir.

        Args:
            domain: Firma domaini (www. prefix'i olmadan).

        Returns:
            Tahmini email adresleri listesi.
        """
        if domain.startswith("www."):
            domain = domain[4:]

        guessed = []
        for prefix in self.es_config.guess_prefixes:
            email = f"{prefix}@{domain}"
            if is_valid_email(email):
                guessed.append(email)

        return guessed
