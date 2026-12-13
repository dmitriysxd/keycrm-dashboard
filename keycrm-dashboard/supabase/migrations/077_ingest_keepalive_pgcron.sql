-- Migration 077: надійний драйвер ingest через pg_cron + pg_net.
--
-- ПРОБЛЕМА: денний цикл ingest самодоводиться self-chain'ом, але якщо ланка
-- губиться або воркер гине посеред кроку, цикл зависає. Єдиний НАДІЙНИЙ зовнішній
-- тригер — Vercel-крон (раз на добу, 03:00). GitHub-розклади (keepalive кожні
-- 2 год, backup-cron, ad-spend) ЖОРСТКО троттляться — реально спрацьовують раз
-- на 8-13 год у випадковий час. Тож завислий цикл стояв годинами (а ночами —
-- до ранку, поки хтось не відкриє дашборд).
--
-- РІШЕННЯ: pg_cron у самій БД (він тут надійний — рефреш matview з 063 завжди
-- вчасно) кожні 10 хв пінгує ingest через pg_net (асинхронний HTTP із Postgres).
-- Лок (claim_ingest_lock) гарантує, що паралельних циклів не буде, а ingest сам
-- вирішує: почати денний цикл / продовжити / no-op (вже done сьогодні). Так
-- денний цикл ЗАВЖДИ доводиться до кінця ≤10 хв, без залежності від GitHub.
--
-- Секрет НЕ в коді: читаємо CRON_SECRET із Supabase Vault (vault.decrypted_secrets,
-- ім'я 'cron_secret'). Його треба покласти ОДИН РАЗ вручну (див. кінець файлу).

CREATE EXTENSION IF NOT EXISTS pg_net;

-- Тік keepalive: читає секрет із Vault і шле асинхронний GET на ingest.
-- SECURITY DEFINER — щоб бачити vault; fire-and-forget (відповідь не чекаємо).
CREATE OR REPLACE FUNCTION ingest_keepalive_tick()
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, net, vault, pg_catalog
AS $$
DECLARE
  _sec  text;
  _base text := 'https://keycrm-dashboard.vercel.app';
BEGIN
  SELECT decrypted_secret INTO _sec
  FROM vault.decrypted_secrets WHERE name = 'cron_secret' LIMIT 1;
  IF _sec IS NULL OR btrim(_sec) = '' THEN
    RETURN; -- секрет ще не покладено у Vault — тихо виходимо
  END IF;
  PERFORM net.http_get(
    url := _base || '/api/cron/ingest?step=auto&secret=' || _sec,
    timeout_milliseconds := 5000
  );
END;
$$;

-- Прибираємо старий розклад, якщо лишився, і ставимо новий.
DO $$
DECLARE jid BIGINT;
BEGIN
  SELECT jobid INTO jid FROM cron.job WHERE jobname = 'ingest-keepalive';
  IF jid IS NOT NULL THEN PERFORM cron.unschedule(jid); END IF;
END $$;

-- Кожні 10 хв з 03:00 до 23:50 UTC (денний цикл стартує ~03:00 UTC = 05:00 Київ,
-- як і раніше Vercel-крон; вночі тихо). Доводить цикл до 'done' і зупиняється
-- (no-op, коли вже done сьогодні). Матвью потім рефрешить 063 (refresh-matviews-smart).
SELECT cron.schedule('ingest-keepalive', '*/10 3-23 * * *', 'SELECT ingest_keepalive_tick()');

-- ────────────────────────────────────────────────────────────────────
-- РУЧНИЙ КРОК (один раз, у Supabase SQL Editor, НЕ в git):
--   покласти CRON_SECRET у Vault, щоб ingest_keepalive_tick() міг його прочитати:
--
--   DO $do$
--   BEGIN
--     IF NOT EXISTS (SELECT 1 FROM vault.secrets WHERE name = 'cron_secret') THEN
--       PERFORM vault.create_secret('<ВСТАВ_CRON_SECRET_СЮДИ>', 'cron_secret');
--     END IF;
--   END $do$;
--
-- Без цього кроку keepalive просто нічого не робить (безпечно).
-- ────────────────────────────────────────────────────────────────────

NOTIFY pgrst, 'reload schema';
