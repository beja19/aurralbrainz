CLEAN_TYPES = "('Album', 'EP', 'Single')"
MIX = "list_has_any(s.secondaryTypes, ['Compilation', 'DJ-mix', 'Mixtape/Street'])"
PLAIN = f"(s.type IN {CLEAN_TYPES} AND len(s.secondaryTypes) = 0)"
PICK = " || ".join(f"({flag})::INT::VARCHAR" for flag in (
    "r.official",
    PLAIN,
    f"s.type IN {CLEAN_TYPES} AND NOT {MIX}",
    "s.type = 'Album'",
    "len(s.secondaryTypes) = 0",
)) + " || r.rg::VARCHAR"

# Scripts such as Thai and Hindi spell vowels with combining marks, so marks stay.
# Emoji variation selectors are marks too, and they name nothing.
NOT_SPELLING = r"[^\p{L}\p{Mn}\p{Mc}\p{N}]+|[\x{FE00}-\x{FE0F}]+"


def song_key(title: str) -> str:
    return rf"""CASE WHEN regexp_matches({title}, '[\p{{L}}\p{{N}}]')
        THEN regexp_replace(lower(replace(nfc_normalize({title}), '&', 'and')), '{NOT_SPELLING}', '', 'g')
        ELSE lower(trim({title})) END"""


def songs(unplayed: bool = False) -> str:
    # unplayed: recordings no ListenBrainz user has played join at 0 listeners, for a track search
    # that takes every recording (TRACK_MIN_LISTENERS=0).
    stats_join = "LEFT JOIN" if unplayed else "JOIN"
    return f"""
        SELECT artist, recording, song_listeners AS listeners, title, durationMs, rg, release_rank FROM (
            SELECT *, row_number() OVER (
                PARTITION BY artist, song ORDER BY (mix_leads AND plain) DESC, listeners DESC, recording) AS variant
            FROM (
                SELECT *, first_value(listeners) OVER leaders AS song_listeners, first_value(mix) OVER leaders AS mix_leads
                FROM (
                    SELECT *, {song_key("title")} AS song FROM (
                        SELECT r.artist, r.recording, coalesce(st.listeners, 0) AS listeners, max({PICK}) AS release_rank,
                               arg_max(r.title, {PICK}) AS title, arg_max(r.durationMs, {PICK}) AS durationMs,
                               arg_max(r.rg, {PICK}) AS rg, arg_max({PLAIN}, {PICK}) AS plain, arg_max({MIX}, {PICK}) AS mix
                        FROM recordings r
                        JOIN summaries s ON s.rg = r.rg
                        {stats_join} recording_stats st ON st.recording = r.recording
                        WHERE NOT s.bootlegOnly AND r.artist IS NOT NULL AND length(trim(coalesce(r.title, ''))) > 0
                        GROUP BY r.artist, r.recording, st.listeners
                    )
                )
                WINDOW leaders AS (PARTITION BY artist, song ORDER BY listeners DESC, recording)
            )
        ) WHERE variant = 1
    """
