"""
Türkiye Firma Veri Toplama Sistemi - Ana Modül
===============================================
Firma adı, website ve email bilgilerini otomatik toplayan
ölçeklenebilir Python sistemi. Maliyet takibi ve teknik analiz raporu içerir.

Kullanım:
    python main.py                          # 100K mock firma ile çalıştır
    python main.py --csv firmalar.csv       # CSV'den firma listesi yükle
    python main.py --mock 50000             # 50K mock firma üret
    python main.py --csv f.csv --mock 10000 # CSV + mock birlikte
    python main.py --workers 200            # 200 paralel istek
    python main.py --no-report              # Rapor üretme
    python main.py --help                   # Yardım
"""

import asyncio
import logging
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import click
import pandas as pd
from tqdm import tqdm

from config import AppConfig
from scraper.company_collector import CompanyCollector, load_companies
from scraper.domain_finder import DomainFinder
from scraper.email_scraper import EmailScraper
from utils.helpers import (
    ProxyManager,
    UserAgentManager,
    chunk_list,
    create_aiohttp_session,
    ensure_output_dirs,
    setup_logging,
)
from utils.reporter import CostTracker, TechnicalReporter
from utils.validators import is_valid_email


class TRScraperPipeline:
    """
    Ana scraping pipeline'ı.
    Firma toplama -> Domain bulma -> Email çıkarma -> Export -> Rapor
    Maliyet takibi ve teknik analiz raporu üretir.
    """

    def __init__(self, config: AppConfig):
        """
        Args:
            config: Uygulama konfigürasyonu.
        """
        self.config = config
        self.logger = setup_logging(config)
        ensure_output_dirs(config)

        # Maliyet ve metrik takibi
        self.cost_tracker = CostTracker()

        self.proxy_manager = ProxyManager(config)
        self.ua_manager = UserAgentManager(config.scraper.rotate_user_agent)
        self.domain_finder = DomainFinder(
            config, self.proxy_manager, self.ua_manager, self.cost_tracker
        )
        self.email_scraper = EmailScraper(
            config, self.proxy_manager, self.ua_manager, self.cost_tracker
        )

        # Sonuç verileri
        self.results: List[Dict] = []
        self.errors: List[Dict] = []

        # Rapor üretici
        self.reporter = TechnicalReporter(self.cost_tracker)

        self.logger.info("=" * 60)
        self.logger.info("TR Firma Scraper Pipeline baslatildi")
        self.logger.info(f"Paralel istek: {config.scraper.max_concurrent_requests}")
        self.logger.info(f"Retry: {config.scraper.max_retries} deneme")
        self.logger.info(f"Timeout: {config.scraper.request_timeout}s")
        self.logger.info(f"Proxy: {'Aktif' if config.proxy.enabled else 'Devre disi'}")
        self.logger.info(f"SerpAPI: {'Aktif' if config.domain_finder.serpapi_key else 'Devre disi'}")
        self.logger.info("=" * 60)

    async def run(
        self,
        csv_path: Optional[str] = None,
        mock_count: int = 0,
        scrape_mode: bool = False,
        target_count: int = 0,
    ) -> pd.DataFrame:
        """
        Ana pipeline'i calistirir.

        Args:
            csv_path: Opsiyonel CSV dosya yolu.
            mock_count: Mock firma sayisi.
            scrape_mode: True ise internetten gercek firma kazir.
            target_count: Scrape modunda hedef firma sayisi.

        Returns:
            Sonuc DataFrame.
        """
        start_time = time.time()

        # --- ADIM 1: Firma listesi toplama ---
        print("\n" + "=" * 60)
        if scrape_mode:
            print(f"  ADIM 1/5: Internetten Firma Kazima (hedef: {target_count})")
        else:
            print("  ADIM 1/5: Firma Listesi Yukleniyor...")
        print("=" * 60)

        self.cost_tracker.start_phase("firma_toplama")

        if scrape_mode:
            companies = await self._scrape_companies(target_count)
        else:
            companies = load_companies(csv_path=csv_path, mock_count=mock_count)

        total = len(companies)
        self.cost_tracker.end_phase("firma_toplama", items_processed=total, items_success=total)
        self.logger.info(f"Toplam {total} firma yuklendi")

        # --- ADIM 2: Domain bulma ---
        print(f"\n{'=' * 60}")
        print(f"  ADIM 2/5: Domain Aramasi ({total} firma)")
        print(f"{'=' * 60}")

        self.cost_tracker.start_phase("domain_bulma")
        domain_results = await self._find_domains(companies)
        domains_found = sum(1 for _, d in domain_results if d)
        domains_failed = total - domains_found
        self.cost_tracker.end_phase(
            "domain_bulma",
            items_processed=total,
            items_success=domains_found,
            items_failed=domains_failed,
            requests_made=self.domain_finder.stats["total_requests"],
            bandwidth_bytes=self.domain_finder.stats["total_bytes"],
        )
        self.logger.info(
            f"Domain sonuclari: {domains_found}/{total} basarili "
            f"(%{domains_found/max(total,1)*100:.1f})"
        )

        # --- ADIM 3: Email cikarma ---
        companies_with_domains = [(c, d) for c, d in domain_results if d]
        companies_without_domains = [(c, d) for c, d in domain_results if not d]

        print(f"\n{'=' * 60}")
        print(f"  ADIM 3/5: Email Cikarma ({len(companies_with_domains)} site)")
        print(f"{'=' * 60}")

        self.cost_tracker.start_phase("email_cikarma")
        email_results = await self._scrape_emails(companies_with_domains)

        # Domain bulunamayanlari da ekle
        for company, _ in companies_without_domains:
            email_results.append({
                "firma_adi": company,
                "website": "",
                "email": "",
                "email_source": "no_domain",
                "all_emails": "",
            })

        es_stats = self.email_scraper.stats
        self.cost_tracker.end_phase(
            "email_cikarma",
            items_processed=len(companies_with_domains),
            items_success=es_stats["emails_found"],
            items_failed=es_stats["failed"],
            requests_made=es_stats["total_requests"],
            bandwidth_bytes=es_stats["total_bytes"],
        )

        # --- ADIM 4: Veri temizleme ve export ---
        print(f"\n{'=' * 60}")
        print("  ADIM 4/5: Veri Temizleme ve Export")
        print(f"{'=' * 60}")

        self.cost_tracker.start_phase("export")
        df = self._process_results(email_results)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self._export_results(df, timestamp)
        self.cost_tracker.end_phase("export", items_processed=len(df), items_success=len(df))

        # --- ADIM 5: Rapor uretimi ---
        print(f"\n{'=' * 60}")
        print("  ADIM 5/5: Teknik Analiz ve Maliyet Raporu")
        print(f"{'=' * 60}")

        elapsed = time.time() - start_time
        df_stats = self._compute_df_stats(df)
        self._generate_reports(timestamp, df_stats)
        self._print_summary(df, elapsed, df_stats)

        return df

    def _compute_df_stats(self, df: pd.DataFrame) -> Dict[str, Any]:
        """DataFrame'den istatistik dict'i hesaplar."""
        total = len(df)
        with_website = int((df["website"] != "").sum())
        with_email = int((df["email"] != "").sum())
        scraped = int((df["email_source"] == "scraped").sum())
        guessed = int((df["email_source"] == "guessed").sum())
        not_found = int((df["email_source"] == "not_found").sum())
        no_domain = int((df["email_source"] == "no_domain").sum())

        return {
            "total": total,
            "with_website": with_website,
            "with_email": with_email,
            "scraped": scraped,
            "guessed": guessed,
            "not_found": not_found,
            "no_domain": no_domain,
            "website_pct": with_website / max(total, 1) * 100,
            "email_pct": with_email / max(total, 1) * 100,
        }

    async def _scrape_companies(self, target_count: int) -> List[str]:
        """
        Internetten gercek Turk firma adlarini kazir.

        Args:
            target_count: Hedef firma sayisi.

        Returns:
            Firma adlari listesi.
        """
        collector = CompanyCollector(
            config=self.config,
            proxy_manager=self.proxy_manager,
            ua_manager=self.ua_manager,
            cost_tracker=self.cost_tracker,
        )

        session = create_aiohttp_session(self.config, self.ua_manager)

        pbar = tqdm(
            total=target_count,
            desc="  Firma kaziniyor",
            unit="firma",
            ncols=100,
            colour="cyan",
        )

        last_count = [0]

        def progress(current_count: int):
            increment = current_count - last_count[0]
            if increment > 0:
                pbar.update(increment)
                last_count[0] = current_count

        try:
            companies = await collector.collect_companies(
                session=session,
                target_count=target_count,
                progress_callback=progress,
            )
        finally:
            await session.close()
            pbar.n = len(companies)
            pbar.refresh()
            pbar.close()

        stats = collector.stats
        self.logger.info(
            f"Firma kazima tamamlandi: {stats['companies_found']} firma, "
            f"{stats['queries_searched']} sorgu, "
            f"{stats['pages_scraped']} sayfa tarandi"
        )

        return companies

    async def _find_domains(
        self, companies: List[str]
    ) -> List[Tuple[str, Optional[str]]]:
        """
        Tum firmalar icin domain aramasi yapar (batch halinde).

        Args:
            companies: Firma adlari listesi.

        Returns:
            (firma_adi, domain_url) tuple listesi.
        """
        batch_size = self.config.domain_finder.batch_size
        batches = chunk_list(companies, batch_size)
        all_results = []

        pbar = tqdm(
            total=len(companies),
            desc="  Domain araniyor",
            unit="firma",
            ncols=100,
            colour="blue",
        )

        def progress():
            pbar.update(1)

        session = create_aiohttp_session(self.config, self.ua_manager)

        try:
            for batch_idx, batch in enumerate(batches):
                self.logger.debug(
                    f"Domain batch {batch_idx + 1}/{len(batches)} "
                    f"({len(batch)} firma)"
                )

                results = await self.domain_finder.find_domains_batch(
                    session, batch, progress_callback=progress
                )
                all_results.extend(results)

                # Checkpoint kayit
                if (batch_idx + 1) % 10 == 0:
                    self._save_checkpoint(all_results, "domain_checkpoint.csv")
        finally:
            await session.close()
            pbar.close()

        return all_results

    async def _scrape_emails(
        self, companies_with_domains: List[Tuple[str, Optional[str]]]
    ) -> List[Dict]:
        """
        Domain bulunan firmalar icin email scraping yapar (batch halinde).

        Args:
            companies_with_domains: (firma_adi, domain_url) tuple listesi.

        Returns:
            Firma bilgilerini iceren dict listesi.
        """
        if not companies_with_domains:
            return []

        batch_size = self.config.email_scraper.batch_size
        batches = chunk_list(companies_with_domains, batch_size)
        all_results = []

        pbar = tqdm(
            total=len(companies_with_domains),
            desc="  Email araniyor",
            unit="site",
            ncols=100,
            colour="green",
        )

        def progress():
            pbar.update(1)

        session = create_aiohttp_session(self.config, self.ua_manager)

        try:
            for batch_idx, batch in enumerate(batches):
                self.logger.debug(
                    f"Email batch {batch_idx + 1}/{len(batches)} "
                    f"({len(batch)} site)"
                )

                results = await self.email_scraper.scrape_emails_batch(
                    session, batch, progress_callback=progress
                )
                all_results.extend(results)

                # Checkpoint kayit
                if (batch_idx + 1) % 10 == 0:
                    self._save_checkpoint_results(all_results, "email_checkpoint.csv")
        finally:
            await session.close()
            pbar.close()

        return all_results

    def _process_results(self, results: List[Dict]) -> pd.DataFrame:
        """
        Sonuclari temizler ve DataFrame'e donusturur.

        Args:
            results: Ham sonuc listesi.

        Returns:
            Temizlenmis pandas DataFrame.
        """
        df = pd.DataFrame(results)

        # Sutun siralama
        columns = ["firma_adi", "website", "email", "email_source", "all_emails"]
        for col in columns:
            if col not in df.columns:
                df[col] = ""
        df = df[columns]

        # Duplicate temizligi (firma adina gore)
        before = len(df)
        df = df.drop_duplicates(subset=["firma_adi"], keep="first")
        after = len(df)
        if before != after:
            self.logger.info(f"{before - after} duplicate kayit kaldirildi")

        # Gecersiz email temizligi
        invalid_mask = df["email"].apply(
            lambda x: bool(x) and not is_valid_email(str(x))
        )
        invalid_count = invalid_mask.sum()
        if invalid_count > 0:
            df.loc[invalid_mask, "email"] = ""
            df.loc[invalid_mask, "email_source"] = "invalid_cleaned"
            self.logger.info(f"{invalid_count} gecersiz email temizlendi")

        # Bos string'leri NaN yapmadan birak (Excel uyumlulugu)
        df = df.fillna("")

        self.logger.info(f"Temizlenmis sonuc: {len(df)} kayit")
        return df

    def _export_results(self, df: pd.DataFrame, timestamp: str) -> None:
        """
        Sonuclari CSV ve Excel olarak export eder.

        Args:
            df: Export edilecek DataFrame.
            timestamp: Zaman damgasi.
        """
        output_dir = Path(self.config.output.output_dir)

        # CSV export
        csv_path = output_dir / f"{timestamp}_{self.config.output.csv_filename}"
        df.to_csv(csv_path, index=False, encoding="utf-8-sig")
        self.logger.info(f"CSV kaydedildi: {csv_path}")
        print(f"  CSV: {csv_path}")

        # Excel export
        excel_path = output_dir / f"{timestamp}_{self.config.output.excel_filename}"
        try:
            with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
                df.to_excel(writer, index=False, sheet_name="Firmalar")

                # Sutun genisliklerini ayarla
                worksheet = writer.sheets["Firmalar"]
                for col_idx, col_name in enumerate(df.columns, 1):
                    max_len = max(
                        df[col_name].astype(str).str.len().max(),
                        len(col_name),
                    )
                    worksheet.column_dimensions[
                        chr(64 + col_idx)
                    ].width = min(max_len + 2, 60)

            self.logger.info(f"Excel kaydedildi: {excel_path}")
            print(f"  Excel: {excel_path}")
        except Exception as e:
            self.logger.error(f"Excel export hatasi: {e}")
            print(f"  Excel export hatasi: {e}")

        # Hata logu
        if self.errors:
            error_path = output_dir / f"{timestamp}_{self.config.output.error_log_filename}"
            pd.DataFrame(self.errors).to_csv(
                error_path, index=False, encoding="utf-8-sig"
            )
            self.logger.info(f"Hata logu: {error_path}")

    def _generate_reports(self, timestamp: str, df_stats: Dict) -> None:
        """Teknik analiz ve maliyet raporlarini uretir."""
        if not self.config.report.generate_reports:
            print("  Rapor uretimi devre disi.")
            return

        try:
            paths = self.reporter.generate_all_reports(
                output_dir=self.config.output.output_dir,
                timestamp=timestamp,
                df_stats=df_stats,
            )

            for report_type, path in paths.items():
                self.logger.info(f"{report_type.upper()} rapor: {path}")
                print(f"  {report_type.upper()} Rapor: {path}")

        except Exception as e:
            self.logger.error(f"Rapor uretim hatasi: {e}")
            print(f"  Rapor uretim hatasi: {e}")

    def _save_checkpoint(
        self,
        results: List[Tuple[str, Optional[str]]],
        filename: str,
    ) -> None:
        """Ara kayit (checkpoint) yapar."""
        try:
            path = Path(self.config.output.output_dir) / filename
            df = pd.DataFrame(results, columns=["firma_adi", "website"])
            df.to_csv(path, index=False, encoding="utf-8-sig")
            self.logger.debug(f"Checkpoint kaydedildi: {path} ({len(df)} kayit)")
        except Exception as e:
            self.logger.error(f"Checkpoint kayit hatasi: {e}")

    def _save_checkpoint_results(
        self, results: List[Dict], filename: str
    ) -> None:
        """Sonuc checkpoint'i yapar."""
        try:
            path = Path(self.config.output.output_dir) / filename
            df = pd.DataFrame(results)
            df.to_csv(path, index=False, encoding="utf-8-sig")
            self.logger.debug(f"Checkpoint kaydedildi: {path} ({len(df)} kayit)")
        except Exception as e:
            self.logger.error(f"Checkpoint kayit hatasi: {e}")

    def _print_summary(
        self, df: pd.DataFrame, elapsed: float, df_stats: Dict
    ) -> None:
        """Son ozet bilgilerini yazdirir."""
        total = df_stats["total"]
        with_website = df_stats["with_website"]
        with_email = df_stats["with_email"]

        mins, secs = divmod(int(elapsed), 60)
        hours, mins = divmod(mins, 60)
        time_str = f"{hours}s {mins}dk {secs}sn" if hours else f"{mins}dk {secs}sn"

        rate = total / elapsed if elapsed > 0 else 0
        cost_summary = self.cost_tracker.get_summary()

        print(f"\n{'=' * 60}")
        print("  TAMAMLANDI!")
        print(f"{'=' * 60}")
        print(f"  Toplam firma:       {total:>10,}")
        print(f"  Website bulunan:    {with_website:>10,} ({df_stats['website_pct']:.1f}%)")
        print(f"  Email bulunan:      {with_email:>10,} ({df_stats['email_pct']:.1f}%)")
        print(f"    - Scrape:         {df_stats['scraped']:>10,}")
        print(f"    - Tahmin:         {df_stats['guessed']:>10,}")
        print(f"  Sure:               {time_str:>10}")
        print(f"  Hiz:                {rate:>10.1f} firma/sn")
        print(f"{'─' * 60}")
        print(f"  MALIYET RAPORU")
        print(f"{'─' * 60}")
        print(f"  SerpAPI:            ${cost_summary['serpapi_cost_usd']:>10.4f} ({cost_summary['serpapi_calls']} cagri)")
        print(f"  Proxy:              ${cost_summary['proxy_cost_usd']:>10.4f} ({cost_summary['proxy_requests']} istek)")
        print(f"  TOPLAM MALIYET:     ${cost_summary['total_cost_usd']:>10.4f}")
        print(f"  Firma basi:         ${cost_summary['total_cost_usd']/max(total,1):>10.6f}")
        print(f"  Bant genisligi:     {cost_summary['total_bandwidth_mb']:>10.2f} MB")
        print(f"  Toplam HTTP istek:  {cost_summary['total_requests']:>10,}")

        # 100K tahmini
        if total > 0 and elapsed > 0:
            est_sec = (100_000 / total) * elapsed
            est_h, rem = divmod(int(est_sec), 3600)
            est_m, _ = divmod(rem, 60)
            est_cost = (100_000 / total) * cost_summary["total_cost_usd"]
            print(f"{'─' * 60}")
            print(f"  100K TAHMIN")
            print(f"{'─' * 60}")
            print(f"  Tahmini sure:       {est_h}s {est_m}dk")
            print(f"  Tahmini maliyet:    ${est_cost:>10.2f}")

        print(f"{'=' * 60}")

        self.logger.info(
            f"Pipeline tamamlandi: {total} firma, "
            f"{with_website} website, {with_email} email, "
            f"{time_str}, {rate:.1f} firma/sn, "
            f"maliyet=${cost_summary['total_cost_usd']:.4f}"
        )


# --- CLI Arayuzu ---

@click.command()
@click.option(
    "--csv",
    "csv_path",
    type=click.Path(exists=False),
    default=None,
    help="Firma listesi CSV dosya yolu (ilk sutun firma adi olmali)",
)
@click.option(
    "--mock",
    "mock_count",
    type=int,
    default=0,
    help="Uretilecek mock firma sayisi (orn: 100000)",
)
@click.option(
    "--workers",
    type=int,
    default=100,
    help="Paralel istek sayisi (varsayilan: 100)",
)
@click.option(
    "--timeout",
    type=int,
    default=15,
    help="Istek zaman asimi - saniye (varsayilan: 15)",
)
@click.option(
    "--retries",
    type=int,
    default=3,
    help="Maksimum tekrar deneme sayisi (varsayilan: 3)",
)
@click.option(
    "--proxy-file",
    type=click.Path(exists=False),
    default=None,
    help="Proxy listesi dosya yolu (her satirda bir proxy)",
)
@click.option(
    "--serpapi-key",
    type=str,
    default=None,
    help="SerpAPI API anahtari",
)
@click.option(
    "--output-dir",
    type=str,
    default="output",
    help="Cikti dizini (varsayilan: output/)",
)
@click.option(
    "--delay",
    type=float,
    default=0.1,
    help="Istekler arasi bekleme suresi - saniye (varsayilan: 0.1)",
)
@click.option(
    "--batch-size",
    type=int,
    default=50,
    help="Batch boyutu (varsayilan: 50)",
)
@click.option(
    "--no-report",
    is_flag=True,
    default=False,
    help="Teknik analiz raporu uretme",
)
@click.option(
    "--scrape",
    "scrape_mode",
    is_flag=True,
    default=False,
    help="Internetten gercek firma kazima modu",
)
@click.option(
    "--target",
    "target_count",
    type=int,
    default=1000,
    help="Scrape modunda hedef firma sayisi (varsayilan: 1000)",
)
def main(
    csv_path: Optional[str],
    mock_count: int,
    workers: int,
    timeout: int,
    retries: int,
    proxy_file: Optional[str],
    serpapi_key: Optional[str],
    output_dir: str,
    delay: float,
    batch_size: int,
    no_report: bool,
    scrape_mode: bool,
    target_count: int,
):
    """
    Turkiye Firma Veri Toplama Sistemi

    Firma adi, website ve email bilgilerini otomatik toplar.
    Internetten gercek firma kazima, domain bulma ve email cikarma.
    Maliyet takibi ve teknik analiz raporu uretir.

    \b
    Ornekler:
      python main.py --scrape --target 5000
      python main.py --scrape --target 100000 --workers 200
      python main.py --csv firmalar.csv
      python main.py --mock 50000 --serpapi-key YOUR_KEY
    """
    # Banner
    print("""
===========================================================
    Turkiye Firma Veri Toplama Sistemi

    Firma Adi  -  Website  -  Email
    Async  -  High Performance  -  100K+ Ready
    Maliyet Takibi  -  Teknik Analiz Raporu
===========================================================
    """)

    # Kaynak belirlenmemisse varsayilan olarak scrape modunu kullan
    if not csv_path and mock_count <= 0 and not scrape_mode:
        print("  Kaynak belirtilmedi. Scrape modu etkinlestiriliyor.")
        print(f"  Hedef: {target_count} firma internetten kazinacak.\n")
        scrape_mode = True

    # CSV varsa kontrol et
    if csv_path and not Path(csv_path).exists():
        print(f"  CSV dosyasi bulunamadi: {csv_path}")
        sys.exit(1)

    # Konfigurasyon
    config = AppConfig()
    config.scraper.max_concurrent_requests = workers
    config.scraper.request_timeout = timeout
    config.scraper.max_retries = retries
    config.scraper.request_delay = delay
    config.domain_finder.batch_size = batch_size
    config.email_scraper.batch_size = batch_size
    config.output.output_dir = output_dir
    config.report.generate_reports = not no_report
    config.collector.target_count = target_count

    if proxy_file:
        config.proxy.enabled = True
        config.proxy.proxy_file = proxy_file

    if serpapi_key:
        config.domain_finder.serpapi_key = serpapi_key

    # Ayarlari goster
    print(f"  Mod:            {'Scrape (Web Kazima)' if scrape_mode else 'CSV/Mock'}")
    if scrape_mode:
        print(f"  Hedef firma:    {target_count:,}")
    print(f"  Paralel istek:  {workers}")
    print(f"  Timeout:        {timeout}s")
    print(f"  Retry:          {retries} deneme")
    print(f"  Delay:          {delay}s")
    print(f"  Batch boyutu:   {batch_size}")
    print(f"  Cikti dizini:   {output_dir}")
    print(f"  Rapor:          {'Aktif' if not no_report else 'Devre disi'}")
    if csv_path:
        print(f"  CSV:            {csv_path}")
    if mock_count > 0:
        print(f"  Mock firma:     {mock_count:,}")
    if proxy_file:
        print(f"  Proxy:          {proxy_file}")
    if serpapi_key:
        print(f"  SerpAPI:        Aktif")
    print()

    # Pipeline calistir
    pipeline = TRScraperPipeline(config)

    asyncio.run(pipeline.run(
        csv_path=csv_path,
        mock_count=mock_count,
        scrape_mode=scrape_mode,
        target_count=target_count,
    ))


if __name__ == "__main__":
    main()
