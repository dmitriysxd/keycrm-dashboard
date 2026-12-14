# Bijboom-opt — дашборд аналітики KeyCRM

Пам'ять проєкту. Завантажується в КОЖНУ сесію автоматично. Тримати актуальним.

## Про бізнес
- Оптова торгівля ювеліркою/біжутерією, ринок України. Клієнти: **опт** (головний прибуток) + роздріб.
- Сайт: **bijboom-opt.com.ua** (на Horoshop). Прод дашборда: **keycrm-dashboard.vercel.app**.
- Користувач — власник, нетехнічний. Пояснювати просто, рутину брати на себе.

## Репозиторій і стек
- Репо: `dmitriysxd/keycrm-dashboard`. Гілка розробки: **`claude/jewelry-sku-analytics-60GnU`**.
- Код застосунку — у піддиректорії **`keycrm-dashboard/`**: `index.html` (single-file фронт, vanilla JS + Chart.js), `api/*.js` (Vercel serverless, Node), `supabase/migrations/NNN_*.sql`.
- БД: **Supabase** (Postgres 17), project_id `ohcolisbovrxqvyijcfi`. Увімкнені `pg_cron` + `pg_net`.
- Дані: **KeyCRM API**. Реклама: Meta Ads + Google Ads + GA4. Email: **SendPulse** (окремий чат/етап).

## Обмеження інфри (важливо!)
- Vercel Hobby: **макс. 12 serverless-функцій**, ліміт функції **60с**, cron **раз на добу**.
- GitHub Actions жорстко троттлить розклади (реально раз на 8–13 год) — ненадійний тригер.
- Тому надійний драйвер ingest — **pg_cron + pg_net усередині Supabase** (див. нижче).

## Як оновлюються дані (ingest)
- Self-chaining цикл у `api/cron/ingest.js` (`step=auto`): products→sales→orders→metrics→reconcile→refresh_open→meta_spend→done. Стан у таблиці `ingest_state`, лок `claim_ingest_lock` (один цикл за раз). **Раз на добу** (користувач просив без внутрішньодобових оновлень).
- Матв'ю `sku_metrics` (вкладки SKU/Дозамовлення) і `buyer_rfm` (Клієнти) рефрешить **pg_cron** (міграція 063, job `refresh-matviews-smart`, кожні 30 хв, лише після `status=done`). **НЕ рефрешити їх у Vercel-кроці metrics** — не влазить у 60с.
- **5 шарів надійності (всі чинні):** (1) matview → pg_cron; (2) важкі кроки reconcile/refresh_open/meta_spend — кожен окремим Vercel-викликом (інакше >60с → зависання); (3) self-chain шле наступну ланку ДВІЧІ (дубль-резерв, лок відсіває); (4) `handleFreshness` самолікує завислий цикл при перегляді дашборда; (5) pg_cron job `ingest-keepalive` (міграція 077, кожні 10 хв 03:00–23:50 UTC) пінгує ingest через pg_net — головний драйвер. Секрет у Supabase Vault (`cron_secret`).

## Бізнес-правила (дотримуватись завжди)
- **gamijok.com.ua** — виключати з УСІХ бізнес-цифр, КРІМ SKU-звіту (фільтр по `source_name`, NULL лишаємо).
- **Опт/роздріб = `buyers.client_type`** ('опт'/'роздріб'/'системні') — ЄДИНИЙ критерій у всіх дашбордах. Прапорець ставиться в KeyCRM (поле CT_1005 «Опт/Роздріб»), тригер `trg_buyers_client_type` → `client_type`; щоденний воркфлоу `sync-buyer-flags` підтягує. Тумблера «опт» у дашборді НЕМА (єдине джерело правди — KeyCRM). Розподіл опт/роздріб рахується на льоту → змінюється заднім числом при зміні прапорця.
- Merge-статус «Обʼєднання замовлень» та інші в `EXCLUDED_STATUSES` виключені з продажів (міграція 068).
- Беззбитковий ROAS ≈ 1/маржа (маржа ~40% → ~2.5×).
- Атрибуція реклами: **last-touch** (хто закрив) у Маркетинг/Кампанії; **first-touch** (хто привів) у Залучення; **Привів vs Закрив** = assist на базі таблиці `first_touch`.
- Google Ads — головний опт-мотор. Ретаргет — «дожиматель», нових оптовиків НЕ приводить. Reach/frequency у базі НЕМА (лише покази/кліки).

## Вкладки та ендпоінти
- Вкладки: Маркетинг, Реклама/Кампанії, GA4, Сегменти, Залучення, Якість опту, Привів vs Закрив, SKU, Дозамовлення, Клієнти. Excel-експорт реклами (кнопка на Маркетинг/Кампанії).
- `/api/analytics?type=`: marketing, cohorts, campaigns, freshness, ga4, segments, acquisition, assist, opt_quality, reorder_recs, reorder_log, **report_excel** (exceljs, вбудований у analytics.js, щоб не плодити 13-ту функцію).
- Захист: `DASHBOARD_TOKEN` (query `token=`) для analytics; `CRON_SECRET` для `/api/cron/*`. **Значення — у Vercel env / Supabase Vault, у код і в цей файл НЕ писати.**

## Заплановані задачі
- «Відток оптовиків» — пн 09:10 Київ. «Щотижневий розбір реклами» — пн 09:25 Київ (обидві прив'язані до основної сесії, звіти в чат).

## Робочий процес / конвенції
- Розробка на гілці `claude/jewelry-sku-analytics-60GnU` → PR → **squash merge** у `main` (Vercel деплоїть main). GitHub через **`gh api`** (REST); вбудований github-MCP вимкнено.
- Міграції Supabase застосовувати напряму через **Supabase MCP** (доступ є; дозволено без підтверджень). Файли — `keycrm-dashboard/supabase/migrations/`.
- Vercel-деплої/логи/env — через **Vercel MCP** (доступ є).
- Коміти/PR: додавати трейлери `Co-Authored-By` і `Claude-Session`, які дає сесія. **Ніде в репозиторії не писати ідентифікатор моделі** (коміти, PR, код, цей файл).
- `node_modules` у `.gitignore`; package-lock не комітимо (Vercel ставить з package.json).
- Щодня користувач пише «проверяй все обновления» → перевіряти свіжість напряму SQL до Supabase (ingest_state + дати spend + останній auto-run).

## Стиль роботи (прохання користувача)
- Працювати на рівні топ-спеціалістів ніші. **Пропонувати важелі/інструменти/автоматизацію**, а не мовчки обходитися наявним.
- Перед необоротним (видалення/перезапис/міграція) — підтверджувати словами в чаті.
- Google-акаунт реклами періодично лишається без грошей → розхід Google може бути 0 (це не баг).
