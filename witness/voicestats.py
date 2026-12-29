"""
Время в голосовых каналах: учёт и команда /voice.

Кто сейчас в голосе — в памяти (_sessions). Раз в FLUSH_INTERVAL, при остановке бота
и перед показом статистики накопленное время пишется в таблицу voice_time
(сервер, участник, день по МСК → засчитанные секунды, сколько из них сидел один, незасчитанные).

Боты и AFK-канал сервера не учитываются совсем. Остальное решают правила сервера
(страница «Голосовые» на сайте, web_server.api_voice): по умолчанию не засчитывается время,
когда участник сам отключил себе звук. Если звук отключил модератор — засчитывается.
Когда участник сидит один, время засчитывается, но помечается отдельно.
"""

import asyncio
import datetime
import time
import discord
from discord import app_commands
import aiosqlite
from .config import DB_PATH
from .core import bot
from .moderation import MSK
from .ui import C

FLUSH_INTERVAL = 120          # секунд; столько максимум потеряется, если процесс упадёт
MONTH_DAYS = 30
PERIODS = {MONTH_DAYS: "За месяц", 0: "За всё время"}      # дней (0 — без ограничения) → подпись

DEFAULTS = {"enabled": 1, "skip_deaf": 1, "skip_muted": 0}

# Как идёт время участника → что прибавлять: (засчитано, из них один, не засчитано)
COUNTED, ALONE, SKIPPED = (1, 0, 0), (1, 1, 0), (0, 0, 1)

_settings: dict = {}          # gid → настройки (только серверы, где их меняли)
_sessions: dict = {}          # gid → {uid: [с какого момента время не учтено, COUNTED | ALONE | SKIPPED]}
_pending: dict = {}           # (gid, uid, день) → [засчитано, из них один, не засчитано], ещё не в базе
_flush_lock = asyncio.Lock()


# ── Настройки ─────────────────────────────────────────────────

def get_settings(gid: int) -> dict:
    return _settings.get(gid, DEFAULTS)


async def load_settings():
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(f"SELECT guild_id, {', '.join(DEFAULTS)} FROM voice_settings") as c:
            for gid, *vals in await c.fetchall():
                _settings[gid] = dict(zip(DEFAULTS, vals))


async def save_settings(guild, changes: dict):
    cfg = {**get_settings(guild.id), **{k: int(bool(v)) for k, v in changes.items() if k in DEFAULTS}}
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(f"INSERT OR REPLACE INTO voice_settings (guild_id, {', '.join(DEFAULTS)}) VALUES (?,?,?,?)",
                         (guild.id, *cfg.values()))
        await db.commit()
    refresh(guild)                          # время до этого момента — по старым правилам
    _settings[guild.id] = cfg
    refresh(guild)


# ── Учёт ──────────────────────────────────────────────────────

def _day(ts: float) -> datetime.date:
    return datetime.datetime.fromtimestamp(ts, MSK).date()


def _in_voice(guild) -> dict:
    """{uid: COUNTED | ALONE | SKIPPED} для всех, кто сейчас в голосовых."""
    cfg = get_settings(guild.id)
    found = {}
    if not cfg["enabled"]:
        return found
    for ch in (*guild.voice_channels, *guild.stage_channels):
        if ch == guild.afk_channel:
            continue
        active = {}
        for uid, state in ch.voice_states.items():
            m = guild.get_member(uid)
            if not (m and m.bot):
                active[uid] = not (cfg["skip_deaf"] and state.self_deaf or cfg["skip_muted"] and state.self_mute)
        # Компания — только те, у кого самого время идёт: второй аккаунт без звука не считается
        kind = ALONE if sum(active.values()) < 2 else COUNTED
        for uid, ok in active.items():
            found[uid] = kind if ok else SKIPPED
    return found


def _add(store: dict, slot: tuple, secs):
    store[slot] = [a + b for a, b in zip(store.get(slot, (0, 0, 0)), secs)]


def _credit(gid: int, uid: int, now: float):
    """Переносит время сессии до now в _pending; через полночь — разбивает по дням."""
    session = _sessions[gid][uid]
    start, kind = session
    while start < now:
        day = _day(start)
        midnight = datetime.datetime.combine(day + datetime.timedelta(days=1), datetime.time(), MSK).timestamp()
        end = min(now, midnight)
        _add(_pending, (gid, uid, day.isoformat()), [k * (end - start) for k in kind])
        start = end
    session[0] = start


def refresh(guild, left_now: bool = True):
    """Приводит сессии сервера к тому, кто и как сидит в голосовых прямо сейчас.
    left_now=False — выход могли пропустить: когда человек вышел, неизвестно, лишнего не приписываем."""
    now = time.time()
    present = _in_voice(guild)
    sessions = _sessions.setdefault(guild.id, {})
    for uid in list(sessions):
        if uid in present or left_now:
            _credit(guild.id, uid, now)
        if uid not in present:
            del sessions[uid]
    for uid, kind in present.items():
        sessions.setdefault(uid, [now, kind])[1] = kind


def sync():
    """Сверка всех серверов: после запуска и переподключения события входа/выхода могли не прийти."""
    for gid in set(_sessions) - {g.id for g in bot.guilds}:
        del _sessions[gid]
    for guild in bot.guilds:
        refresh(guild, left_now=False)


async def flush():
    """Пишет накопленное время в базу."""
    global _pending
    async with _flush_lock:
        now = time.time()
        for gid, sessions in _sessions.items():
            for uid in sessions:
                _credit(gid, uid, now)
        batch, _pending = _pending, {}
        if not batch:
            return
        try:
            async with aiosqlite.connect(DB_PATH) as db:
                await db.executemany(
                    "INSERT INTO voice_time (guild_id, user_id, day, seconds, alone, skipped) VALUES (?,?,?,?,?,?) "
                    "ON CONFLICT(guild_id, user_id, day) DO UPDATE SET "
                    "seconds = seconds + excluded.seconds, alone = alone + excluded.alone, skipped = skipped + excluded.skipped",
                    [(*slot, *secs) for slot, secs in batch.items()])
                await db.commit()
        except Exception:
            for slot, secs in batch.items():        # не потеряли — запишем в следующий раз
                _add(_pending, slot, secs)
            raise


async def voice_flush_loop():
    while not bot.is_closed():
        await asyncio.sleep(FLUSH_INTERVAL)
        try:
            sync()
            await flush()
        except Exception as ex:
            print(f"[VOICE] {ex}")


# ── Статистика ────────────────────────────────────────────────

async def get_totals(gid: int, days: int = 0) -> list:
    """[(user_id, засчитано, из них один, не засчитано)] по убыванию засчитанного.
    days=0 — за всё время, иначе за последние days дней вместе с сегодняшним."""
    since = (_day(time.time()) - datetime.timedelta(days=days - 1)).isoformat() if days else ""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
                "SELECT user_id, SUM(seconds) AS total, SUM(alone), SUM(skipped) AS lost FROM voice_time "
                "WHERE guild_id=? AND day>=? GROUP BY user_id ORDER BY total DESC, lost DESC", (gid, since)) as c:
            return await c.fetchall()


async def tracked_since(gid: int) -> str:
    """Первый день учёта (ДД.ММ.ГГГГ) или пустая строка."""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT MIN(day) FROM voice_time WHERE guild_id=?", (gid,)) as c:
            day = (await c.fetchone())[0]
    return f"{datetime.date.fromisoformat(day):%d.%m.%Y}" if day else ""


def fmt_time(seconds: float) -> str:
    h, m = divmod(int(seconds // 60), 60)
    return " ".join(p for p in (f"{h:,} ч".replace(",", " ") if h else "", f"{m} мин" if m or not h else "") if p)


def alone_note(alone: float) -> str:
    return f" · в одиночку: {fmt_time(alone)}" if alone >= 60 else ""


# ── Команда /voice ────────────────────────────────────────────

class VoiceTopView(discord.ui.LayoutView):
    """Карточка с топом и выбором периода. Внизу — место того, кто вызвал команду."""

    def __init__(self, interaction: discord.Interaction):
        super().__init__(timeout=600)       # правка сообщения доступна 15 минут после последнего нажатия
        self.interaction = interaction
        self.viewer = interaction.user
        self.menu = None

    async def fill(self, guild, days: int):
        await flush()
        rows = [(uid, secs, alone) for uid, secs, alone, _ in await get_totals(guild.id, days) if secs > 0]
        since = await tracked_since(guild.id)
        text, line = discord.ui.TextDisplay, discord.ui.Separator

        def name(uid):
            m = guild.get_member(uid)
            return discord.utils.escape_markdown(m.display_name) if m else f"<@{uid}>"

        def with_picture(content, url):
            return discord.ui.Section(content, accessory=discord.ui.Thumbnail(url)) if url else text(content)

        box = discord.ui.Container(accent_colour=C.GOLD)
        box.add_item(with_picture(
            f"## 🎙️ Топ голосовых каналов\n{discord.utils.escape_markdown(guild.name)} · **{PERIODS[days].lower()}**",
            guild.icon.url if guild.icon else None))
        box.add_item(line())
        if not rows:
            box.add_item(text("Пока пусто. Зайдите в голосовой канал — время начнёт считаться."))
        for (uid, secs, alone), medal in zip(rows, "🥇🥈🥉"):
            m = guild.get_member(uid)
            box.add_item(with_picture(f"### {medal} {name(uid)}\n**{fmt_time(secs)}**{alone_note(alone)}",
                                      m.display_avatar.url if m else None))
        if rows[3:]:
            box.add_item(line())
            box.add_item(text("\n".join(f"`{i:>2}` **{name(uid)}** · {fmt_time(secs)}{alone_note(alone)}"
                                        for i, (uid, secs, alone) in enumerate(rows[3:10], 4))))
        place = next((i for i, (uid, *_) in enumerate(rows, 1) if uid == self.viewer.id), 0)
        if place > 10:
            box.add_item(line())
            box.add_item(text(f"`{place}` **{name(self.viewer.id)}** · {fmt_time(rows[place - 1][1])}{alone_note(rows[place - 1][2])}"
                              f" · до топ-10: {fmt_time(rows[9][1] - rows[place - 1][1])}"))
        if rows:
            box.add_item(line())
            box.add_item(text(f"-# Всего {fmt_time(sum(r[1] for r in rows))} · участников: {len(rows)}"
                              + (f" · учёт с {since}" if since else "")))

        select = discord.ui.Select(options=[discord.SelectOption(label=label, value=str(d), default=d == days)
                                            for d, label in PERIODS.items()])
        select.callback = self.on_select
        self.menu = discord.ui.ActionRow(select)
        self.clear_items()
        self.add_item(box)
        self.add_item(self.menu)

    async def on_select(self, interaction: discord.Interaction):
        await interaction.response.defer()
        self.interaction = interaction
        await self.fill(interaction.guild, int(interaction.data["values"][0]))
        await interaction.edit_original_response(view=self, allowed_mentions=discord.AllowedMentions.none())

    async def on_timeout(self):
        self.remove_item(self.menu)
        try:
            await self.interaction.edit_original_response(view=self, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException:
            pass                            # сообщение уже удалили


@bot.tree.command(name="voice", description="Топ по времени в голосовых каналах: за месяц или за всё время")
@app_commands.guild_only()
async def voice_cmd(interaction: discord.Interaction):
    if not get_settings(interaction.guild_id)["enabled"]:
        return await interaction.response.send_message("🔇 Учёт времени в голосовых на этом сервере выключен.",
                                                       ephemeral=True)
    await interaction.response.defer()
    view = VoiceTopView(interaction)
    await view.fill(interaction.guild, MONTH_DAYS)
    await interaction.followup.send(view=view, allowed_mentions=discord.AllowedMentions.none())
