# Süni İntellekt İstifadəsi (AI_USAGE.md)

Bu tapşırığın icrasında süni intellekt alətindən (Gemini) aşağıdakı məqsədlərlə istifadə edilmişdir:
1. `extract.py` (eksponensial backoff + jitter, `Retry-After`, generator), `transform.py`, `load.py` və `dags/week4_M2026201231.py` skriptlərinin strukturlaşdırılması.
2. Airflow 3-də `airflow backfill create` və `reserialize` əmrlərindəki versiya dəyişikliklərinin izahı.
3. `REPORT.md` və `DECISIONS.md` sənədlərinin tərtibi.

Bütün skriptlər lokal Ubuntu mühitində `M2026201231` ID-si ilə işə salınmış, idempotentlik və 7 günlük Airflow backfill (`2026-11-01` – `2026-11-07`) real icra edilərək yoxlanılmışdır.
