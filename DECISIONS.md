# Qərar Jurnalı (DECISIONS.md) — Tələbə ID: M2026201231

## Qərar 1: Retry sayı və gecikmə strategiyası
- **Seçim:** `max_retries=6`, `base_delay=0.5s`, eksponensial backoff + random jitter və `429` cavablarında `Retry-After` başlığına hörmət.
- **Rədd edilən alternativ:** Sabit 1 saniyəlik gözləmə (fixed sleep) və limitsiz retry.
- **Səbəb:** `M2026201231` ID-si üçün API-nin xəta tezliyi **16%**-dir (`0.15 + 1/100`). Sabit gecikmə çoxlu paralel klient olduqda "thundering herd" effekti yaradır; jitter + eksponensial backoff yükü bərabər paylayır və `2026-11-03` testindəki `503` xətasını **0.52 saniyə** gözləmə ilə uğurla bərpa etdi.

## Qərar 2: İdempotentlik üsulu
- **Seçim:** DuckDB `gold_daily_sensors` cədvəlində `(sensor, day)` kompozit `PRIMARY KEY` və `INSERT ... ON CONFLICT (sensor, day) DO UPDATE` (upsert).
- **Rədd edilən alternativ:** `INSERT INTO` (yoxlamasız əlavə etmə) və ya bütün cədvəli silib yenidən yazmaq (`DROP/CREATE`).
- **Səbəb:** Yoxlamasız `INSERT` eyni günü təkrar işlətdikdə dublikat yaradır, bütün cədvəli silmək isə tarixi günləri itirə bilər. Upsert ilə `2026-11-03` iki dəfə run edildikdə `COUNT(*)` sabit **6** qaldı, 7 günlük backfill-də isə dəqiq **42 sətir** alındı.

## Qərar 3: Partisiyalama (Bronze və Silver qatları)
- **Seçim:** Tarix üzrə partisiyalama — `bronze/<tarix>/page_<n>.json` və `silver/day=<tarix>/readings.parquet` (zstd).
- **Rədd edilən alternativ:** Bütün günlərin datalarını tək bir `all_readings.json` faylında toplamaq.
- **Səbəb:** Gündəlik partisiyalama Airflow-da `{{ ds }}` ilə hər günün yenidən işlənməsini (backfill) digər günlərə toxunmadan təcrid edir və təkrar run zamanı köhnə səhifə fayllarını təhlükəsiz şəkildə yeniləməyə imkan verir.
