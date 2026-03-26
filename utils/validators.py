"""
Doğrulama fonksiyonları.
Email, domain ve firma adı doğrulamaları burada yapılır.
"""

import re
from typing import Optional
from urllib.parse import urlparse


# Email regex pattern - RFC 5322 basitleştirilmiş
EMAIL_PATTERN = re.compile(
    r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}",
    re.IGNORECASE,
)

# Geçersiz email pattern'leri (resim, dosya uzantıları vb.)
INVALID_EMAIL_EXTENSIONS = {
    ".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".bmp",
    ".css", ".js", ".woff", ".woff2", ".ttf", ".eot",
    ".mp4", ".mp3", ".avi", ".mov", ".pdf", ".doc", ".docx",
}

# Yaygın geçersiz email'ler (placeholder, örnek vb.)
INVALID_EMAIL_PATTERNS = {
    "example.com", "domain.com", "email.com", "mail.com",
    "yourname@", "name@", "username@", "user@",
    "test@", "admin@example", "noreply@",
}

# Türk olmayan, büyük olasılıkla spam/geçersiz domainler
BLOCKED_DOMAINS = {
    "wixpress.com", "sentry.io", "cloudflare.com",
    "googleapis.com", "gstatic.com", "w3.org",
    "schema.org", "facebook.com", "twitter.com",
    "instagram.com", "youtube.com", "linkedin.com",
    "github.com", "wordpress.org", "jquery.com",
    "google.com", "googletagmanager.com",
}


def is_valid_email(email: str) -> bool:
    """
    Email adresinin geçerli olup olmadığını kontrol eder.

    Args:
        email: Kontrol edilecek email adresi.

    Returns:
        True ise email geçerli, False ise geçersiz.
    """
    if not email or len(email) > 254 or len(email) < 6:
        return False

    email = email.strip().lower()

    # Regex kontrolü
    if not EMAIL_PATTERN.fullmatch(email):
        return False

    # Dosya uzantısı kontrolü
    local_part, domain_part = email.rsplit("@", 1)
    for ext in INVALID_EMAIL_EXTENSIONS:
        if domain_part.endswith(ext) or local_part.endswith(ext):
            return False

    # Yaygın geçersiz pattern kontrolü
    for pattern in INVALID_EMAIL_PATTERNS:
        if pattern in email:
            return False

    # Blocked domain kontrolü
    for blocked in BLOCKED_DOMAINS:
        if domain_part == blocked or domain_part.endswith("." + blocked):
            return False

    # Domain en az bir nokta içermeli
    if "." not in domain_part:
        return False

    # TLD en az 2 karakter olmalı
    tld = domain_part.rsplit(".", 1)[-1]
    if len(tld) < 2:
        return False

    return True


def extract_emails_from_text(text: str) -> list:
    """
    Metin içinden email adreslerini çıkarır ve doğrular.

    Args:
        text: Email aranacak metin.

    Returns:
        Geçerli email adreslerinin listesi (küçük harfe dönüştürülmüş).
    """
    if not text:
        return []

    raw_emails = EMAIL_PATTERN.findall(text)
    valid_emails = []
    seen = set()

    for email in raw_emails:
        email = email.lower().strip().rstrip(".")
        if email not in seen and is_valid_email(email):
            valid_emails.append(email)
            seen.add(email)

    return valid_emails


def is_valid_domain(domain: str) -> bool:
    """
    Domain adresinin geçerli olup olmadığını kontrol eder.

    Args:
        domain: Kontrol edilecek domain adresi.

    Returns:
        True ise domain geçerli.
    """
    if not domain:
        return False

    domain = domain.strip().lower()

    # Basit domain regex
    domain_pattern = re.compile(
        r"^(?:[a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?\.)+[a-z]{2,}$"
    )
    return bool(domain_pattern.match(domain))


def normalize_url(url: str) -> Optional[str]:
    """
    URL'yi normalize eder.

    Args:
        url: Normalize edilecek URL.

    Returns:
        Normalize edilmiş URL veya None.
    """
    if not url:
        return None

    url = url.strip()

    # Protokol yoksa ekle
    if not url.startswith(("http://", "https://")):
        url = "https://" + url

    try:
        parsed = urlparse(url)
        if parsed.netloc:
            # www. ekle/kaldır tutarlılığı
            return f"{parsed.scheme}://{parsed.netloc}"
        return None
    except Exception:
        return None


def extract_domain_from_url(url: str) -> Optional[str]:
    """
    URL'den domain kısmını çıkarır.

    Args:
        url: Domain çıkarılacak URL.

    Returns:
        Domain string veya None.
    """
    if not url:
        return None

    url = url.strip()
    if not url.startswith(("http://", "https://")):
        url = "https://" + url

    try:
        parsed = urlparse(url)
        domain = parsed.netloc or parsed.path.split("/")[0]
        # Port numarasını kaldır
        domain = domain.split(":")[0]
        return domain.lower() if domain else None
    except Exception:
        return None


def clean_company_name(name: str) -> str:
    """
    Firma adını temizler.

    Args:
        name: Temizlenecek firma adı.

    Returns:
        Temizlenmiş firma adı.
    """
    if not name:
        return ""

    # Baştaki ve sondaki boşlukları temizle
    name = name.strip()
    # Birden fazla boşluğu teke indir
    name = re.sub(r"\s+", " ", name)
    # Özel karakterleri temizle (Türkçe harflere izin ver)
    name = re.sub(r"[^\w\s\-&.,()İıĞğÜüŞşÖöÇç]", "", name)

    return name
