"""
Время в голосовых каналах: учёт и команда /voice (топ за месяц или за всё время).

Кто сейчас в голосе — в памяти (_sessions). Раз в FLUSH_INTERVAL, при остановке бота
и перед показом статистики накопленное время пишется в таблицу voice_time
(сервер, участник, день по МСК → секунды). Не считаются боты, AFK-канал сервера и время,
когда участник сам отключил себе звук (если звук отключил модератор — считается).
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
from .ui import build_embed, C

FLUSH_INTERVAL = 120          # секунд; столько максимум потеряется, если процесс упадёт
MONTH_DAYS = 30
PERIODS = {MONTH_DAYS: "За месяц", 0: "За всё время"}      # дней (0 — без ограничения) → подпись

_sessions: dict = {}          # (gid, uid) → с какого момента время ещё не учтено
_pending: dict = {}           # (gid, uid, день) → секунды, ещё не записанные в базу
_flush_lock = asyncio.Lock()


# ── Учёт ──────────────────────────────────────────────────────

def _day(ts: float) -> datetime.date:
    return datetime.datetime.fromtimestamp(ts, MSK).date()


def _counts(guild, state) -> bool:
    """Идёт ли время при таком голосовом состоянии."""
    return state.channel is not None and state.channel != guild.afk_channel and not state.self_deaf


def _credit(key: tuple, now: float):
    """Переносит время сессии до now в _pending; через полночь — разбивает по дням."""
    start = _sessions[key]
    while start < now:
        day = _day(start)
        midnight = datetime.datetime.combine(day + datetime.timedelta(days=1), datetime.time(), MSK).timestamp()
        end = min(now, midnight)
        slot = (*key, day.isoformat())
        _pending[slot] = _pending.get(slot, 0) + end - start
        start = end
    _sessions[key] = max(now, _sessions[key])


def on_voice(member, after):
    """Вызывается из events.on_voice_state_update. Переходы между каналами сессию не прерывают."""
    if member.bot:
        return
    key = (member.guild.id, member.id)
    if _counts(member.guild, after):
        _sessions.setdefault(key, time.time())
    elif key in _sessions:
        _credit(key, time.time())
        del _sessions[key]


def _in_voice(guild) -> set:
    found = set()
    for ch in (*guild.voice_channels, *guild.stage_channels):
        for uid, state in ch.voice_states.items():
            m = guild.get_member(uid)
            if _counts(guild, state) and not (m and m.bot):
                found.add((guild.id, uid))
    return found


def sync():
    """Сверяет сессии с тем, кто на самом деле в голосе: после запуска и переподключения
    события входа/выхода могли не прийти."""
    now = time.time()
    present = set()
    for guild in bot.guilds:
        present |= _in_voice(guild)
    for key in list(_sessions):
        if key in present:
            _credit(key, now)
        else:                       # когда вышел — неизвестно, лишнего не приписываем
            del _sessions[key]
    for key in present:
        _sessions.setdefault(key, now)


async def flush():
    """Пишет накопленное время в базу."""
    global _pending
    async with _flush_lock:
        now = time.time()
        for key in _sessions:
            _credit(key, now)
        batch, _pending = _pending, {}
        if not batch:
            return
        try:
            async with aiosqlite.connect(DB_PATH) as db:
                await db.executemany(
                    "INSERT INTO voice_time (guild_id, user_id, day, seconds) VALUES (?,?,?,?) "
                    "ON CONFLICT(guild_id, user_id, day) DO UPDATE SET seconds = seconds + excluded.seconds",
                    [(*slot, secs) for slot, secs in batch.items()])
                await db.commit()
        except Exception:
            for slot, secs in batch.items():        # не потеряли — запишем в следующий раз
                _pending[slot] = _pending.get(slot, 0) + secs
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
    """[(user_id, секунды)] по убыванию. days=0 — за всё время, иначе за последние days дней с сегодняшним."""
    since = (_day(time.time()) - datetime.timedelta(days=days - 1)).isoformat() if days else ""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
                "SELECT user_id, SUM(seconds) AS total FROM voice_time "
                "WHERE guild_id=? AND day>=? GROUP BY user_id ORDER BY total DESC", (gid, since)) as c:
            return await c.fetchall()


async def _tracked_since(gid: int) -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT MIN(day) FROM voice_time WHERE guild_id=?", (gid,)) as c:
            day = (await c.fetchone())[0]
    return f"учёт с {datetime.date.fromisoformat(day):%d.%m.%Y}" if day else ""


def fmt_time(seconds: float) -> str:
    minutes = int(seconds // 60)
    if not minutes:
        return "меньше минуты"
    h, m = divmod(minutes, 60)
    return " ".join(p for p in (f"{h:,} ч".replace(",", " ") if h else "", f"{m} мин" if m else "") if p)


def _place(rows: list, uid: int):
    """(место, секунды) участника или None, если времени в голосе нет."""
    return next(((i, secs) for i, (u, secs) in enumerate(rows, 1) if u == uid), None)


async def _top_embed(guild, viewer, days: int) -> discord.Embed:
    await flush()
    rows = await get_totals(guild.id, days)
    e = build_embed(C.GOLD, footer=await _tracked_since(guild.id))
    e.set_author(name=f"🎙️ Топ по времени в голосе — {PERIODS[days].lower()}")
    if not rows:
        e.description = "Пока нет данных."
        return e
    medals = ["🥇", "🥈", "🥉"]
    lines = []
    for i, (uid, secs) in enumerate(rows[:10]):
        m = guild.get_member(uid)
        name = discord.utils.escape_markdown(m.display_name) if m else f"<@{uid}>"
        lines.append(f"{medals[i] if i < 3 else f'{i + 1}.'} **{name}** — {fmt_time(secs)}")
    mine = _place(rows, viewer.id)
    if mine and mine[0] > 10:
        lines.append(f"\n{mine[0]}. **{discord.utils.escape_markdown(viewer.display_name)}** — {fmt_time(mine[1])}")
    e.description = "\n".join(lines)
    return e


class VoiceTopView(discord.ui.View):
    """Топ с выбором периода. Внизу — место того, кто вызвал команду."""

    def __init__(self, interaction: discord.Interaction, days: int = MONTH_DAYS):
        super().__init__(timeout=600)       # правка сообщения доступна 15 минут после последнего нажатия
        self.interaction = interaction
        self.viewer = interaction.user
        self._fill(days)

    def _fill(self, days: int):
        self.period.options = [discord.SelectOption(label=label, value=str(d), default=d == days)
                               for d, label in PERIODS.items()]

    @discord.ui.select(placeholder="Период")
    async def period(self, interaction: discord.Interaction, select: discord.ui.Select):
        await interaction.response.defer()
        self.interaction = interaction
        days = int(select.values[0])
        self._fill(days)
        await interaction.edit_original_response(embed=await _top_embed(interaction.guild, self.viewer, days),
                                                 view=self)

    async def on_timeout(self):
        try:
            await self.interaction.edit_original_response(view=None)
        except discord.HTTPException:
            pass                            # сообщение уже удалили


@bot.tree.command(name="voice", description="Топ по времени в голосовых каналах: за месяц или за всё время")
@app_commands.guild_only()
async def voice_cmd(interaction: discord.Interaction):
    await interaction.response.defer()
    embed = await _top_embed(interaction.guild, interaction.user, MONTH_DAYS)
    await interaction.followup.send(embed=embed, view=VoiceTopView(interaction))
