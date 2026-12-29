-- External Supabase only. Installed transactionally, with short lock waits.
CREATE TABLE IF NOT EXISTS public.pirtdica_nba_snapshot (
    singleton boolean PRIMARY KEY CHECK (singleton),
    captured_at timestamptz NOT NULL,
    payload bytea NOT NULL
);
ALTER TABLE public.pirtdica_nba_snapshot ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.pirtdica_nba_snapshot FROM PUBLIC, anon, authenticated;

-- Old deployed mirror jobs DELETE then INSERT. Abort their transaction before
-- any validated row can be removed. Ordinary SELECTs never wait for a refresh.
CREATE OR REPLACE FUNCTION public.pirtdica_preserve_nba_source()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.scraped_at::timestamptz >= '2026-12-29 00:00:00+00' THEN
            RAISE EXCEPTION 'Protected NBA snapshot: bulk replacement is disabled for %', TG_TABLE_NAME;
        END IF;
        RETURN OLD;
    END IF;
    IF NEW.scraped_at IS NULL OR NEW.scraped_at::timestamptz < '2026-12-29 00:00:00+00'
       OR NEW.scraped_at::timestamptz > now() + interval '10 minutes'
       OR (TG_OP = 'UPDATE' AND NEW.scraped_at::timestamptz <= OLD.scraped_at::timestamptz) THEN
        RAISE EXCEPTION 'NBA observation must be newer than its saved source';
    END IF;
    RETURN NEW;
END $$;
DO $$
DECLARE target text;
BEGIN
    FOREACH target IN ARRAY ARRAY['player_shot_zones_live','player_shot_creation_live',
       'player_hustle_stats_live','team_defense_shot_zones_live','team_play_types_live'] LOOP
        EXECUTE format('CREATE OR REPLACE TRIGGER preserve_nba_source BEFORE INSERT OR UPDATE OR DELETE ON public.%I FOR EACH ROW EXECUTE FUNCTION public.pirtdica_preserve_nba_source()',target);
    END LOOP;
END $$;
