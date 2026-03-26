"""
Yardımcı fonksiyonlar.
Proxy yönetimi, HTTP session, loglama kurulumu, retry mekanizması,
bant genişliği takibi ve diğer yardımcı araçlar.
"""

import asyncio
import logging
import os
import random
import sys
import time
from itertools import cycle
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from fake_useragent import UserAgent

from config import AppConfig


# ─── Logging Kurulumu ───────────────────────────────────────────────────────

def setup_logging(config: AppConfig) -> logging.Logger:
    """
    Loglama sistemini kurar.

    Args:
        config: Uygulama konfigürasyonu.

    Returns:
        Yapılandırılmış logger nesnesi.
    """
    log_dir = Path(config.log.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("TRScraper")
    # Duplicate handler koruması
    if logger.handlers:
        return logger

    logger.setLevel(getattr(logging, config.log.log_level.upper(), logging.INFO))

    # Dosya handler
    file_handler = logging.FileHandler(
        log_dir / config.log.log_file,
        encoding="utf-8",
    )
    file_handler.setLevel(logging.DEBUG)
    file_fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    file_handler.setFormatter(file_fmt)
    logger.addHandler(file_handler)

    # Konsol handler
    if config.log.console_output:
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.INFO)
        console_fmt = logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(message)s",
            datefmt="%H:%M:%S",
        )
        console_handler.setFormatter(console_fmt)
        logger.addHandler(console_handler)

    return logger


# ─── Proxy Yönetimi ─────────────────────────────────────────────────────────

class ProxyManager:
    """
    Rotating proxy yöneticisi.
    Round-robin veya random stratejisi ile proxy döndürür.
    """

    def __init__(self, config: AppConfig):
        """
        Args:
            config: Uygulama konfigürasyonu.
        """
        self.enabled = config.proxy.enabled
        self.strategy = config.proxy.rotation_strategy
        self.proxies: List[str] = []
        self._cycle = None

        if not self.enabled:
            return

        # Proxy listesini yükle
        if config.proxy.proxy_file and os.path.exists(config.proxy.proxy_file):
            with open(config.proxy.proxy_file, "r") as f:
                self.proxies = [
                    line.strip() for line in f if line.strip()
                ]

        if config.proxy.proxies:
            self.proxies.extend(config.proxy.proxies)

        if not self.proxies:
            self.enabled = False
            return

        self._cycle = cycle(self.proxies)

    def get_proxy(self) -> Optional[str]:
        """
        Sıradaki proxy'yi döndürür.

        Returns:
            Proxy URL string veya None (proxy devre dışıysa).
        """
        if not self.enabled or not self.proxies:
            return None

        if self.strategy == "random":
            return random.choice(self.proxies)

        # round_robin
        return next(self._cycle)


# ─── User-Agent Yönetimi ────────────────────────────────────────────────────

class UserAgentManager:
    """User-Agent string'lerini yönetir."""

    def __init__(self, rotate: bool = True):
        self.rotate = rotate
        self._ua = None
        self._fallback_agents = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:126.0) Gecko/20100101 Firefox/126.0",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36 Edg/125.0.0.0",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 OPR/110.0.0.0",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
        ]
        try:
            self._ua = UserAgent(fallback=self._fallback_agents[0])
        except Exception:
            self._ua = None

    def get(self) -> str:
        """
        Rastgele veya sabit bir User-Agent string döndürür.

        Returns:
            User-Agent string.
        """
        if not self.rotate:
            return self._fallback_agents[0]
        try:
            if self._ua:
                return self._ua.random
        except Exception:
            pass
        return random.choice(self._fallback_agents)


# ─── HTTP Session Oluşturucu ────────────────────────────────────────────────

def create_aiohttp_session(
    config: AppConfig,
    ua_manager: UserAgentManager,
) -> aiohttp.ClientSession:
    """
    Optimize edilmiş aiohttp ClientSession oluşturur.

    Args:
        config: Uygulama konfigürasyonu.
        ua_manager: User-Agent yöneticisi.

    Returns:
        Yapılandırılmış aiohttp.ClientSession.
    """
    timeout = aiohttp.ClientTimeout(
        total=config.scraper.request_timeout,
        connect=config.scraper.connect_timeout,
        sock_read=config.scraper.request_timeout,
    )

    # TCP connector - bağlantı havuzu
    connector = aiohttp.TCPConnector(
        limit=config.scraper.max_concurrent_requests,
        limit_per_host=config.scraper.per_domain_limit,
        ttl_dns_cache=600,
        use_dns_cache=True,
        ssl=False,  # SSL doğrulamasını kapat (hız için)
        enable_cleanup_closed=True,
    )

    headers = {
        "User-Agent": ua_manager.get(),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7",
        "Accept-Encoding": "gzip, deflate",
        "Connection": "keep-alive",
        "Cache-Control": "no-cache",
        "DNT": "1",
    }

    session = aiohttp.ClientSession(
        timeout=timeout,
        connector=connector,
        headers=headers,
        cookie_jar=aiohttp.DummyCookieJar(),  # Cookie'leri yoksay (hız)
    )

    return session


# ─── Genel Yardımcılar ──────────────────────────────────────────────────────

def ensure_output_dirs(config: AppConfig) -> None:
    """
    Çıktı ve log dizinlerini oluşturur.

    Args:
        config: Uygulama konfigürasyonu.
    """
    Path(config.output.output_dir).mkdir(parents=True, exist_ok=True)
    Path(config.log.log_dir).mkdir(parents=True, exist_ok=True)


def chunk_list(lst: list, chunk_size: int) -> list:
    """
    Listeyi belirli boyutlarda parçalara ayırır.

    Args:
        lst: Parçalanacak liste.
        chunk_size: Her parçanın boyutu.

    Returns:
        Parça listelerinin listesi.
    """
    return [lst[i:i + chunk_size] for i in range(0, len(lst), chunk_size)]


# ─── Retry Mekanizmalı Güvenli HTTP İsteği ──────────────────────────────────

async def safe_fetch(
    session: aiohttp.ClientSession,
    url: str,
    proxy: Optional[str] = None,
    max_size: int = 2 * 1024 * 1024,
    logger: Optional[logging.Logger] = None,
    max_retries: int = 3,
    retry_delay: float = 1.0,
    ua_manager: Optional[UserAgentManager] = None,
    cost_tracker: Any = None,
) -> Tuple[Optional[str], int, str]:
    """
    Güvenli HTTP GET isteği yapar.
    Exponential backoff ile retry, boyut limiti ve hata yönetimi içerir.

    Args:
        session: aiohttp oturumu.
        url: İstek yapılacak URL.
        proxy: Opsiyonel proxy URL.
        max_size: Maksimum yanıt boyutu (byte).
        logger: Logger nesnesi.
        max_retries: Maksimum tekrar deneme sayısı.
        retry_delay: Temel bekleme süresi (saniye).
        ua_manager: User-Agent yöneticisi (her istekte farklı UA).
        cost_tracker: Maliyet/metrik takip nesnesi.

    Returns:
        (html_content, response_bytes, error_type) tuple.
        error_type boşsa başarılı demektir.
    """
    last_error = ""
    response_bytes = 0

    for attempt in range(max_retries):
        try:
            # Her denemede farklı User-Agent
            headers = {}
            if ua_manager:
                headers["User-Agent"] = ua_manager.get()

            async with session.get(
                url,
                proxy=proxy,
                allow_redirects=True,
                headers=headers if headers else None,
            ) as resp:
                status = resp.status

                # Maliyet takibi
                if cost_tracker:
                    cost_tracker.record_request(
                        status_code=status,
                        used_proxy=proxy is not None,
                        success=status == 200,
                        error_type="" if status == 200 else f"http_{status}",
                    )

                # 429 Too Many Requests - daha uzun bekle
                if status == 429:
                    wait = retry_delay * (2 ** attempt) * random.uniform(2, 5)
                    if logger:
                        logger.warning(f"Rate limited (429), {wait:.1f}s bekleniyor: {url}")
                    await asyncio.sleep(wait)
                    last_error = "rate_limited"
                    continue

                # 5xx hatalar - retry
                if status >= 500:
                    wait = retry_delay * (2 ** attempt)
                    if logger:
                        logger.debug(f"Server error ({status}), retry {attempt+1}: {url}")
                    await asyncio.sleep(wait)
                    last_error = f"http_{status}"
                    continue

                # 403 Forbidden - muhtemelen bot tespiti, farklı UA ile dene
                if status == 403:
                    wait = retry_delay * (2 ** attempt) * random.uniform(1, 3)
                    if logger:
                        logger.debug(f"Forbidden (403), retry {attempt+1}: {url}")
                    await asyncio.sleep(wait)
                    last_error = "forbidden"
                    continue

                if status != 200:
                    last_error = f"http_{status}"
                    return (None, 0, last_error)

                # Content-Type kontrolü
                content_type = resp.headers.get("Content-Type", "")
                if "text/html" not in content_type and "text/plain" not in content_type:
                    return (None, 0, "wrong_content_type")

                # Boyut kontrolü
                content_length = resp.headers.get("Content-Length")
                if content_length and int(content_length) > max_size:
                    return (None, 0, "too_large")

                # Parça parça oku (bellek koruması)
                body = b""
                async for chunk in resp.content.iter_chunked(8192):
                    body += chunk
                    if len(body) > max_size:
                        break

                response_bytes = len(body)

                # Bant genişliği takibi
                if cost_tracker:
                    cost_tracker.record_request(
                        response_bytes=response_bytes,
                        success=True,
                    )

                # Encoding tespiti
                encoding = resp.charset or "utf-8"
                try:
                    html = body.decode(encoding, errors="replace")
                except (UnicodeDecodeError, LookupError):
                    html = body.decode("utf-8", errors="replace")

                return (html, response_bytes, "")

        except asyncio.TimeoutError:
            last_error = "timeout"
            if cost_tracker:
                cost_tracker.record_request(error_type="timeout", success=False)
            if logger:
                logger.debug(f"Timeout (deneme {attempt+1}/{max_retries}): {url}")
            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay * (2 ** attempt))

        except aiohttp.ClientConnectorError:
            last_error = "connection_error"
            if cost_tracker:
                cost_tracker.record_request(error_type="connection_error", success=False)
            if logger:
                logger.debug(f"Bağlantı hatası (deneme {attempt+1}): {url}")
            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay * (2 ** attempt))

        except aiohttp.ClientError as e:
            last_error = "client_error"
            if cost_tracker:
                cost_tracker.record_request(error_type="client_error", success=False)
            if logger:
                logger.debug(f"HTTP Hatası (deneme {attempt+1}, {url}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay * (2 ** attempt))

        except Exception as e:
            last_error = "unknown_error"
            if cost_tracker:
                cost_tracker.record_request(error_type="unknown_error", success=False)
            if logger:
                logger.debug(f"Beklenmeyen hata (deneme {attempt+1}, {url}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay * (2 ** attempt))

    return (None, response_bytes, last_error)
