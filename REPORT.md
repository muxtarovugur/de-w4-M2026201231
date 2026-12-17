# Həftə 4 Hesabatı — Etibarsız API-dən İdempotent Pipeline

- **Tələbə:** Ugur Muxtarov (ID: `M2026201231`)
- **Qrup:** M656a
- **Repozitoriya:** `de-w4-M2026201231`
- **Airflow DAG:** `week4_M2026201231` (`2026-11-01` – `2026-11-07`, 7 uğurlu run)
- **Sensor sayı:** 6 sensor (`S47-1` – `S47-6`), hər gün üçün `6 × 24 = 144` sətir (`per_page=20` ilə 8 səhifə + 1 boş son səhifə)
- **Gold cədvəli (`gold_daily_sensors`):** cəmi **42 sətir** (`7 gün × 6 sensor`)

## 1. Log Faylı (`logs/pipeline.log`) Statistikası
Lokal test icrası (`2026-11-03`) zamanı `logs/pipeline.log` faylında qeydə alınan göstəricilər:
- **Cəmi sorğu (`REQUEST`):** 10
- **HTTP `429` (`Retry-After`):** 0
- **HTTP `503` (müvəqqəti xəta):** 1 (səhifə 8, `attempt=1`)
- **Təkrar cəhd sayı (`retry`):** 1
- **Ən uzun gözləmə (`MAX_WAIT_S`):** **0.52 saniyə** (eksponensial backoff + jitter)

*(Qeyd: Airflow backfill zamanı 7 günün hamısı `success` oldu; Airflow öz task loglarını `airflow_home/logs/` qovluğunda saxladığı üçün `logs/pipeline.log` faylı birbaşa CLI icrasının nəticələrini əks etdirir.)*

## 2. İdempotentlik Sübutu
`2026-11-03` günü üçün `python src/load.py 2026-11-03` əmri ardıcıl iki dəfə icra edildi. `PRIMARY KEY (sensor, day)` və DuckDB `ON CONFLICT (sensor, day) DO UPDATE` məntiqi sayəsində hər iki icradan sonra cədvəldəki sətir sayı dəyişmədi:
- 1-ci icra: `gold_daily_sensors COUNT(*) = 6`
- 2-ci icra: `gold_daily_sensors COUNT(*) = 6`

## 3. Gold Cədvəlində PM2.5 Həddini (`> 35`) Ən Çox Aşan Sensor və Günlər

| Sıra | Sensor | Gün | Orta Temp (°C) | Maks PM2.5 | PM2.5 > 35 saat sayı |
| :---: | :--- | :---: | :---: | :---: | :---: |
| 1 | **`S47-4`** | **`2026-11-05`** | 10.45 | **54.2** | **10** |
| 2 | `S47-4` | `2026-11-01` | 12.35 | 49.8 | 10 |
| 3 | `S47-6` | `2026-11-06` | 13.32 | 47.5 | 8 |
| 4 | `S47-2` | `2026-11-06` | 11.69 | 47.2 | 8 |
| 5 | `S47-4` | `2026-11-07` | 10.10 | 57.7 | 7 |

**Nəticə:** 7 günlük dövrdə PM2.5 > 35 həddini ən çox aşan sensor **`S47-4`** oldu — həm **`2026-11-05`** (10 saat, maks 54.2), həm də `2026-11-01` (10 saat, maks 49.8) tarixlərində.

## 4. Alətlərdən Öyrəndiklərim
- **`curl -i` və `jq`:** Python yazmadan əvvəl API-nin status kodlarını, `Retry-After` başlığını və JSON strukturunu dərhal yoxlamağı təmin etdi.
- **Airflow 3 CLI (`backfill create`, `reserialize`):** Airflow 3-də `dags backfill` əmrinin `airflow backfill create` ilə əvəz olunduğunu və yeni DAG-ların əvvəlcə `reserialize` edilməli olduğunu praktiki olaraq öyrəndim.
