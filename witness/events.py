"""
Обработчики событий Discord (вход участников, сообщения, логи и т.д.).
"""

import discord
from discord import app_commands
import aiosqlite
import os, io, asyncio, random, time, json, datetime, re, difflib
from collections import OrderedDict
from datetime import timedelta
from types import SimpleNamespace
from .config import (
    DB_PATH,
    EVENT_LOGS,
    SUPPORT_URL,
    TIER_FREE,
    TIER_PREMIUM,
)
from .database import (
    add_coins,
    add_modlog,
    add_xp,
    db_init,
    get_guild_settings,
    get_guild_settings_cached,
    get_log_ch,
    get_security,
    get_xp,
    is_enabled,
    is_guild_blacklisted,
    log_invite_use,
    log_whitelisted,
)
from .i18n import _guild_lang, t
from .ui import build_embed, C
from . import autothreads, voicestats
from .core import (
    antinuke_check,
    _audit_actor,
    bot,
    get_tier,
    intents,
    _invite_cache,
    _invite_meta,
    _invite_owner,
    invite_creator_from_audit,
    invite_maybe_used_up,
    remember_invite,
    notify_mute_over,
    queue_log,
    refresh_invite_cache,
    resolve_member,
    sec_check,
    _spam_tracker,
    _suppress_next_timeout_dm,
)
from .tasks import (
    backup_loop,
    expire_appeals,
    graceful_shutdown,
    health_check_server,
    log_flush_loop,
    memory_cleanup_loop,
    mute_expiry_loop,
    quarantine_loop,
    tempban_loop,
    tier_expiry_loop,
    topgg_stats_loop,
)
from .moderation import (
    AppealButton,
    BanApproveButton,
    BanRejectButton,
    send_appeal_dm,
)
from .invites import invite_autoclean_loop
from .ai_commands import count_message_activity

@bot.event
async def on_ready():
    await db_init()
    await voicestats.load_settings()
    voicestats.sync()          # кто уже сидит в голосовых
    print(f"🗄️  DB path: {DB_PATH}")
    print(f"🔖 Witness build: 729b8616 | make_embed={True} | i18n={True}")

    # Пока бот был офлайн, его могли добавить на сервер из чёрного списка —
    # on_guild_join тогда не приходит
    for guild in list(bot.guilds):
        await leave_if_blacklisted(guild)

    # ── Загрузка Advanced Security Module ────────────────────
    try:
        from security_module import setup as security_setup
        await security_setup(bot)
    except ImportError:
        print("⚠️ security_module.py не найден — Advanced Security отключён")
    except Exception as ex:
        print(f"⚠️ Ошибка загрузки security модуля: {ex}")

    # Заполняем кэш инвайтов
    _invite_cache.clear()
    for guild in bot.guilds:
        await refresh_invite_cache(guild)
        asyncio.create_task(_backfill_oneuse_inviters(guild))

    # Без Server Members Intent входы распознаются по системному сообщению
    # «X присоединился» (см. on_message) — предупреждаем, где оно выключено
    if not intents.members:
        for guild in bot.guilds:
            if not (guild.system_channel and guild.system_channel_flags.join_notifications):
                print(f"⚠️ {guild.name}: системные сообщения о входе выключены — "
                      f"бот не увидит новых участников (антирейд, карантин, инвайты)")

    # ── Синхронизация команд ──────────────────────────────────
    # НЕ очищаем tree — это удаляет все зарегистрированные команды!
    # Просто синхронизируем текущее состояние с Discord
    try:
        synced = await bot.tree.sync()
        print(f"✅ Синхронизировано {len(synced)} команд глобально")
        for cmd in sorted(synced, key=lambda c: c.name):
            print(f"   /{cmd.name}")
    except discord.HTTPException as ex:
        # 50240: у приложения включены Activities, и Discord создал команду
        # «точку входа» (Entry Point). Обычный sync её не содержит и Discord
        # отказывается затирать — из-за этого падала вся синхронизация.
        # Решение: подтягиваем существующую точку входа в дерево и повторяем.
        if getattr(ex, "code", None) == 50240:
            print("[SYNC] Обнаружена команда-точка входа Activity, сохраняю её...")
            try:
                existing = await bot.http.get_global_commands(bot.application_id)
                entry = [c for c in existing
                         if int(c.get("type", 1)) == 4]      # 4 = PRIMARY_ENTRY_POINT
                if entry:
                    # to_dict() в discord.py 2.x требует ссылку на дерево
                    payload = [c.to_dict(bot.tree) for c in bot.tree.get_commands()]
                    payload.extend(entry)
                    synced = await bot.http.bulk_upsert_global_commands(
                        bot.application_id, payload)
                    print(f"✅ Синхронизировано {len(synced)} команд "
                          f"(включая точку входа Activity)")
                else:
                    print("[SYNC] Точка входа не найдена, повтор обычной синхронизации")
                    synced = await bot.tree.sync()
                    print(f"✅ Синхронизировано {len(synced)} команд")
            except Exception as ex2:
                print(f"❌ Синхронизация не удалась: {ex2}")
                print("   Обходной путь: Dev Portal → Activities → Настройки → "
                      "отключить Activities, дождаться синхронизации, включить снова.")
        else:
            print(f"❌ Ошибка синхронизации: {ex}")
    except Exception as ex:
        print(f"❌ Ошибка синхронизации: {ex}")

    # ── Persistent views: восстанавливаем кнопки после рестарта ──
    if not hasattr(bot, "_dynamic_items_added"):
        bot._dynamic_items_added = True
        from .guard import UndoButton
        from .moderation import AppealReplyButton
        from .selfroles import RoleButton, RoleSelect, RoleClearButton
        from .tickets import DYNAMIC_ITEMS as TICKET_ITEMS
        bot.add_dynamic_items(AppealButton, BanApproveButton, BanRejectButton, UndoButton, AppealReplyButton,
                              RoleButton, RoleSelect, RoleClearButton, *TICKET_ITEMS)

    # ── Запуск фоновых задач ─────────────────────────────────
    if not hasattr(bot, "_tasks_started"):
        bot._tasks_started = True
        bot.loop.create_task(tempban_loop(bot))
        bot.loop.create_task(quarantine_loop(bot))
        bot.loop.create_task(health_check_server())
        bot.loop.create_task(topgg_stats_loop(bot))
        bot.loop.create_task(memory_cleanup_loop(bot))
        bot.loop.create_task(invite_autoclean_loop())
        bot.loop.create_task(mute_expiry_loop(bot))
        bot.loop.create_task(backup_loop(bot))
        bot.loop.create_task(tier_expiry_loop(bot))
        bot.loop.create_task(log_flush_loop(bot))
        from .guard import phish_list_loop
        bot.loop.create_task(phish_list_loop())
        bot.loop.create_task(voicestats.voice_flush_loop())
        print("✅ Фоновые задачи запущены")

    # ── Загружаем языки серверов из БД ───────────────────────
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("SELECT guild_id, lang FROM guild_settings WHERE lang IS NOT NULL") as c:
                lang_rows = await c.fetchall()
        for gid, lang in lang_rows:
            if lang in ("ru", "en"):
                _guild_lang[gid] = lang
        print(f"✅ Языки загружены: {len(_guild_lang)} серверов")
    except Exception as ex:
        print(f"⚠️ Ошибка загрузки языков: {ex}")

    print(f"✅ Witness v5 | {bot.user} | {len(bot.guilds)} серверов | {len(_invite_cache)} инвайтов в кэше")
    await bot.change_presence(activity=discord.Activity(
        type=discord.ActivityType.watching, name="/help | witnessbot.gg"))




@bot.event
async def on_message(message):
    # Без Server Members Intent событие входа участника не приходит. Зато Discord
    # публикует в системный канал сообщение «X присоединился», и его автор —
    # сам новый участник. Передаём его в обычные обработчики входа.
    if message.type == discord.MessageType.new_member:
        if not intents.members and message.guild and isinstance(message.author, discord.Member):
            bot.dispatch("member_join", message.author)
        return
    if message.author.bot or not message.guild: return
    asyncio.create_task(autothreads.on_message(message))
    if message.attachments:
        asyncio.create_task(_cache_attachments(message))
    gid, uid = message.guild.id, message.author.id
    # Счётчик активности по часам для /serverstats. Раньше жил в отдельном
    # "on_message_for_stats", но такого события в Discord нет — он не вызывался.
    count_message_activity(message)
    await add_xp(gid, uid, 5); await add_coins(gid, uid, 1)

    xp = await get_xp(gid, uid)
    if xp > 0 and xp % 100 < 5:
        await message.channel.send(f"⚡ {message.author.mention} → **Уровень {xp//100}**! 🎉", delete_after=10)
    _tier_cached = (await get_guild_settings_cached(gid)).get("tier", TIER_FREE)
    if _tier_cached >= TIER_PREMIUM and await is_enabled(gid, "anti_spam"):
        key = (gid, uid); now = time.time()
        _spam_tracker.setdefault(key, [])
        _spam_tracker[key] = [t for t in _spam_tracker[key] if now-t<5]
        _spam_tracker[key].append(now)
        if len(_spam_tracker[key]) >= 6:
            try:
                await message.delete()
                await message.author.timeout(timedelta(seconds=30), reason="Anti-spam")
                # DM отправит on_member_update автоматически
                ch = await get_log_ch(message.guild)
                if ch:
                    e = build_embed(C.DANGER)
                    e.set_author(name=t(gid, "antispam_title"))
                    e.add_field(name=t(gid, "member"), value=message.author.mention)
                    e.add_field(name=t(gid, "action"), value=t(gid, "timeout_auto"))
                    await ch.send(embed=e)
            except Exception: pass
    # process_commands больше не нужен — префикс-команд нет

async def _track_invite(member, old_snapshot) -> dict:
    """По какой ссылке зашёл участник. Discord ботам этого не сообщает — сравниваем счётчики
    со снимком кэша (old_snapshot, снят до обработки входа). Синхронизирует кэш и пишет вход
    в invite_log — и для выкинутых локдауном/анти-рейдом: по журналу анти-рейд ищет ссылку волны.
    certain — инвайт определён однозначно: вырос ровно один счётчик и ни одна разовая ссылка
    не могла израсходоваться этим входом. Только тогда правила инвайтов наказывают."""
    guild = member.guild
    gid = guild.id
    vanity = guild.vanity_url_code
    vanity_key = f"{gid}:{vanity}" if vanity else None
    fresh_invites, vi = None, None
    grown, gone, used_up, vanity_grown = [], [], [], False

    # Ждём, пока Discord обновит счётчик; не успел за 3 с — проверяем ещё раз
    for _ in range(2):
        await asyncio.sleep(3)
        try:
            fresh_invites = await guild.invites()
        except discord.Forbidden:
            print(f"[INVITE] {guild.name}: нет права Manage Server — инвайт не определён")
            break
        except Exception as ex:
            print(f"[INVITE] {guild.name}: {ex}")
            break
        grown = [inv for inv in fresh_invites
                 if (inv.uses or 0) > old_snapshot.get(f"{gid}:{inv.code}", 0)]
        fresh_keys = {f"{gid}:{inv.code}" for inv in fresh_invites}
        gone = [k for k in old_snapshot if k not in fresh_keys and k != vanity_key]
        # Истёкшие по времени и удалённые пропадают молча — спорным вход делает
        # только ссылка, которую этот вход мог израсходовать
        used_up = [k for k in gone if invite_maybe_used_up(k, old_snapshot[k])]
        # Vanity-ссылка (discord.gg/имя) в guild.invites() не входит — проверяем отдельно
        # и при каждом входе, иначе её счётчик в кэше отстаёт и все входы выглядят спорными
        if vanity:
            try:
                vi = await guild.vanity_invite()
            except discord.HTTPException:
                vi = None
        vanity_grown = bool(vi and vanity_key in old_snapshot and (vi.uses or 0) > old_snapshot[vanity_key])
        if grown or vanity_grown or used_up:
            break

    if fresh_invites is not None:
        # Пропавшие убираем из кэша, иначе каждый следующий вход считался бы спорным
        for k in gone:
            _invite_cache.pop(k, None)
            _invite_meta.pop(k, None)
        for inv in fresh_invites:
            remember_invite(gid, inv)
    if vi:
        _invite_cache[vanity_key] = vi.uses or 0

    info = {"code": None, "inviter_name": "неизвестно", "inviter_id": 0,
            "certain": len(grown) + vanity_grown == 1 and not used_up}
    if grown:
        info["code"] = grown[0].code
        if grown[0].inviter:
            info["inviter_name"] = grown[0].inviter.name
            info["inviter_id"] = grown[0].inviter.id
    elif vanity_grown:
        info["code"], info["inviter_name"] = vanity, "vanity-ссылка сервера"
    elif used_up:
        # Ссылка израсходована и уже удалена Discord — создателя берём из кэша,
        # а если его там нет (ссылку создали, пока бот был отключён) — из журнала аудита
        code = used_up[0].split(":", 1)[1]
        owner = _invite_owner.get(used_up[0])
        if not owner:
            owner = (await invite_creator_from_audit(guild, [code])).get(code)
        info["code"] = code
        if owner:
            info["inviter_id"], info["inviter_name"] = owner
        else:
            info["inviter_name"] = "неизвестно (разовый инвайт)"

    # Пишем в БД всегда — и когда инвайт не определён (пустой код): на сайте это
    # «источник не определён»
    await log_invite_use(gid, info["code"] or "", info["inviter_id"],
                         info["inviter_name"] if info["code"] else "", member.id, member.name)
    return info


async def _backfill_oneuse_inviters(guild):
    """Дозаполняет создателя у старых входов по разовым ссылкам (до исправления писалось
    «неизвестно (разовый инвайт)»). Берём из журнала аудита — что старше 45 дней, не вернуть."""
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("SELECT DISTINCT invite_code FROM invite_log WHERE guild_id=? "
                                  "AND invite_code != '' AND COALESCE(inviter_id, 0) = 0 "
                                  "AND inviter_name = 'неизвестно (разовый инвайт)'", (guild.id,)) as c:
                codes = [r[0] for r in await c.fetchall()]
            if not codes:
                return
            found = await invite_creator_from_audit(guild, codes)
            for code, (iid, iname) in found.items():
                await db.execute("UPDATE invite_log SET inviter_id=?, inviter_name=? WHERE guild_id=? "
                                 "AND invite_code=? AND COALESCE(inviter_id, 0) = 0", (iid, iname, guild.id, code))
            await db.commit()
        print(f"[INVITE] {guild.name}: создатели разовых ссылок восстановлены {len(found)}/{len(codes)}")
    except Exception as ex:
        print(f"[INVITE] {guild.name}: backfill — {ex}")


@bot.event
async def on_member_join(member):
    gid = member.guild.id
    # Снимок кэша инвайтов ДО того как Discord обновит счётчики
    old_snapshot = {k: v for k, v in _invite_cache.items() if k.startswith(f"{gid}:")}
    # Локдаун и анти-рейд (пороги и действия — в дашборде, witness/protection.py)
    from .protection import handle_join
    if await handle_join(member):
        # Инвайт всё равно определяем: кэш остаётся точным, а анти-рейд видит ссылку волны
        asyncio.create_task(_track_invite(member, old_snapshot))
        return

    # ── Invite tracking ────────────────────────────────────────
    info = await _track_invite(member, old_snapshot)
    used_code, inviter_name, inviter_id = info["code"], info["inviter_name"], info["inviter_id"]

    age = (datetime.datetime.utcnow() - member.created_at.replace(tzinfo=None)).days
    ch = await sec_check(member.guild, "joins", member)
    if ch:
        sus = "🔴 Подозрительный (<7д)" if age<7 else "🟡 Новый (<30д)" if age<30 else "🟢 Обычный"
        e = discord.Embed(title="📥 Вход", color=discord.Color.green(), timestamp=datetime.datetime.utcnow())
        e.set_thumbnail(url=member.display_avatar.url)
        e.add_field(name="Участник", value=f"{member.mention} (`{member.name}`)", inline=False)
        e.add_field(name="Аккаунт", value=f"{age} дней — {sus}", inline=True)
        e.add_field(name="Инвайт", value=f"`{used_code}`" if used_code else "неизвестно", inline=True)
        e.add_field(name="Пригласил", value=f"{inviter_name} (`{inviter_id}`)" if inviter_id else "неизвестно", inline=True)
        queue_log(ch, e)

    ch2 = await sec_check(member.guild, "suspicious", member)
    if ch2 and age < 7:
        e = discord.Embed(title="🚨 Подозрительный аккаунт", color=discord.Color.red(), timestamp=datetime.datetime.utcnow())
        e.set_thumbnail(url=member.display_avatar.url)
        e.add_field(name="Участник", value=f"{member.mention}", inline=False)
        e.add_field(name="Возраст", value=f"{age} дней", inline=True)
        e.add_field(name="Инвайт", value=f"`{used_code}`" if used_code else "неизвестно", inline=True)
        await ch2.send(embed=e)

    # Подозрительный инвайт, помеченный на сайте (witness/invites.py)
    if used_code:
        try:
            from .invites import apply_invite_rule, get_invite_rule
            if await get_invite_rule(gid, used_code):
                if await apply_invite_rule(member, used_code, info["certain"]):
                    return
        except Exception as ex:
            print(f"[INVITE_RULE] {member.guild.name}: {ex}")

    # Карантинная роль для новых аккаунтов (auto-quarantine)
    async with aiosqlite.connect(DB_PATH) as _qdb:
        async with _qdb.execute(
            "SELECT role_id,duration_hours,min_age_days,enabled FROM quarantine_settings WHERE guild_id=?",
            (gid,)
        ) as _qc:
            qsettings = await _qc.fetchone()
    if qsettings and qsettings[3] and age < qsettings[2]:
        qrole = member.guild.get_role(qsettings[0])
        if qrole:
            try:
                await member.add_roles(qrole, reason=f"Auto-quarantine: account {age}d old")
                release_at = (datetime.datetime.utcnow() + timedelta(hours=qsettings[1])).isoformat()
                async with aiosqlite.connect(DB_PATH) as _qdb2:
                    await _qdb2.execute(
                        "INSERT INTO quarantine (guild_id,user_id,quarantined_at,release_at) VALUES (?,?,?,?) ON CONFLICT(guild_id,user_id) DO UPDATE SET released=0,release_at=excluded.release_at",
                        (gid, member.id, datetime.datetime.utcnow().isoformat(), release_at)
                    )
                    await _qdb2.commit()
            except discord.Forbidden:
                pass

@bot.event
async def on_member_remove(member):
    # Участник мог не уйти сам, а быть кикнут через интерфейс Discord.
    # Кик отдельного события не имеет — распознаём по audit log.
    try:
        mod_id, reason = await _audit_actor(
            member.guild, discord.AuditLogAction.kick, member.id, window=8)
        if mod_id:
            await add_modlog(member.guild.id, member.id, mod_id, "KICK",
                             reason or "Кик через Discord", "")
            await antinuke_check(member.guild, mod_id, "kick")
    except Exception as ex:
        print(f"[KICK_LOG] {ex}")

    ch = await sec_check(member.guild, "leaves", member)
    if not ch: return
    roles = [r.mention for r in member.roles if r.name != "@everyone"]
    gid2 = member.guild.id
    e = build_embed(C.DANGER, thumbnail=member.display_avatar.url)
    e.set_author(name=t(gid2, "left"))
    e.add_field(name=t(gid2, "member"), value=f"{member.mention} · `{member.name}`", inline=False)
    e.add_field(name=t(gid2, "roles"),  value=", ".join(roles) if roles else "—",    inline=False)
    queue_log(ch, e)

@bot.event
async def on_member_ban(guild, user):
    # Бан перекрывает мут: иначе запись висит активной, а участнику
    # потом приходит «мут закончился»
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "UPDATE active_mutes SET notified=1 WHERE guild_id=? AND user_id=? AND notified=0",
                (guild.id, user.id))
            await db.commit()
    except Exception as ex:
        print(f"[BAN_MUTE] {ex}")
    # Бан мог быть выдан вручную через интерфейс Discord — тогда в modlog
    # записи нет, и на сайте действие не видно. Достаём автора из audit log.
    try:
        mod_id, reason = await _audit_actor(guild, discord.AuditLogAction.ban, user.id)
        if mod_id is not None:
            already = False
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute("""
                    SELECT 1 FROM modlog
                    WHERE guild_id=? AND user_id=? AND action LIKE '%BAN%'
                      AND created_at > datetime('now','-15 seconds') LIMIT 1
                """, (guild.id, user.id)) as c:
                    already = bool(await c.fetchone())
            if not already:
                await add_modlog(guild.id, user.id, mod_id, "BAN",
                                 reason or "Выдан через Discord", "")
            if mod_id:
                await antinuke_check(guild, mod_id, "ban")
    except Exception as ex:
        print(f"[BAN_LOG] {ex}")

    ch = await sec_check(guild, "bans")
    if not ch: return
    gid3 = guild.id
    e = build_embed(C.DANGER)
    e.set_author(name=t(gid3, "banned"))
    e.add_field(name=t(gid3, "member"), value=f"{user.mention} · `{user.name}`", inline=False)
    await ch.send(embed=e)

@bot.event
async def on_member_unban(guild, user):
    # Ручной разбан тоже пишем в modlog и закрываем tempban-запись,
    # иначе цикл будет пытаться разбанить уже разбаненного
    mod_id, reason = 0, ""
    try:
        mod_id, reason = await _audit_actor(guild, discord.AuditLogAction.unban, user.id)
        if mod_id is not None:
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute(
                    "UPDATE temp_bans SET unbanned=1 WHERE guild_id=? AND user_id=?",
                    (guild.id, user.id))
                await db.commit()
            await add_modlog(guild.id, user.id, mod_id, "UNBAN",
                             reason or "Разбан через Discord", "")
            await expire_appeals(guild.id, user.id, ("BAN", "TEMPBAN"), "участник разбанен")
    except Exception as ex:
        print(f"[UNBAN_LOG] {ex}")

    ch = await sec_check(guild, "bans")
    if not ch: return
    gid4 = guild.id
    e = build_embed(C.SUCCESS)
    e.set_author(name=t(gid4, "unbanned"))
    e.add_field(name=t(gid4, "member"), value=user.mention, inline=False)
    await _add_actor_fields(e, guild, user.id, mod_id, reason,
                            ("UNBAN", "AUTO_UNBAN", "UNDO"))
    await ch.send(embed=e)


async def _add_actor_fields(e, guild, user_id: int, mod_id, reason, actions: tuple):
    """
    Добавляет в embed лог-канала поля «Модератор» и «Причина».
    mod_id из журнала аудита: id модератора, 0 — неизвестно, None — действие
    сделал сам бот (команда, сайт, авто). Тогда модератора и причину берём из
    свежей записи modlog: её пишут сразу после действия, поэтому чуть ждём.
    """
    gid = guild.id
    if mod_id is None:
        mod_id, reason = 0, ""
        marks = ",".join("?" * len(actions))
        for _ in range(3):
            await asyncio.sleep(1)
            try:
                async with aiosqlite.connect(DB_PATH) as db:
                    async with db.execute(f"""
                        SELECT mod_id, reason FROM modlog
                        WHERE guild_id=? AND user_id=? AND action IN ({marks})
                          AND created_at > datetime('now','-20 seconds')
                        ORDER BY id DESC LIMIT 1
                    """, (gid, user_id, *actions)) as c:
                        row = await c.fetchone()
            except Exception as ex:
                print(f"[ACTOR_LOG] {ex}")
                break
            if row:
                mod_id, reason = row[0] or 0, row[1] or ""
                break
        if not mod_id and bot.user:
            mod_id = bot.user.id               # авто-действие самого бота
    if mod_id:
        e.add_field(name=t(gid, "moderator"), value=f"<@{mod_id}>", inline=True)
    if reason:
        e.add_field(name=t(gid, "reason"), value=str(reason)[:1000], inline=False)


async def _send_with_actor(ch, e, guild, user_id, mod_id, reason, actions):
    try:
        await _add_actor_fields(e, guild, user_id, mod_id, reason, actions)
        await ch.send(embed=e)
    except Exception as ex:
        print(f"[ACTOR_LOG] send: {ex}")

async def _automod_timeout_reason(guild, target_id, window: int = 15):
    """Причина таймаута от AutoMod Discord из журнала аудита или None."""
    try:
        now = datetime.datetime.now(datetime.timezone.utc)
        async for entry in guild.audit_logs(
                limit=5, action=discord.AuditLogAction.automod_timeout_member):
            if getattr(entry.target, "id", None) != target_id:
                continue
            if (now - entry.created_at).total_seconds() > window:
                continue
            rule = getattr(entry.extra, "automod_rule_name", None)
            return f"AutoMod Discord: {rule}" if rule else "AutoMod Discord"
    except Exception as ex:
        print(f"[AUDIT] automod: {ex}")
    return None


@bot.event
async def on_member_update(before, after):
    if before.nick != after.nick:
        ch = await sec_check(after.guild, "nick_change", after)
        if ch:
            gid5 = after.guild.id
            e = build_embed(C.INFO)
            e.set_author(name=t(gid5, "nick_changed"))
            e.add_field(name=t(gid5, "member"), value=after.mention,              inline=False)
            e.add_field(name=t(gid5, "was"),    value=before.nick or before.name, inline=True)
            e.add_field(name=t(gid5, "now"),    value=after.nick or after.name,   inline=True)
            await ch.send(embed=e)
    added = set(after.roles)-set(before.roles); removed = set(before.roles)-set(after.roles)
    if added or removed:
        ch = await sec_check(after.guild, "role_change", after)
        if ch:
            gid6 = after.guild.id
            e = build_embed(C.PRIMARY)
            e.set_author(name=t(gid6, "roles_changed"))
            e.add_field(name=t(gid6, "member"),  value=after.mention, inline=False)
            if added:   e.add_field(name=t(gid6, "added"),   value=", ".join(r.mention for r in added),   inline=False)
            if removed: e.add_field(name=t(gid6, "removed"), value=", ".join(r.mention for r in removed), inline=False)
            await ch.send(embed=e)
    if before.timed_out_until != after.timed_out_until:
        # Discord не обнуляет timed_out_until, когда таймаут истекает: у того,
        # кого уже мутили, в «до» лежит прошедшая дата, а не None. Без этой
        # проверки повторный мут считался «продлением» — не писался в modlog
        # (не видно, кто замутил), в /muteboard и без DM с апелляцией.
        was_muted = bool(before.timed_out_until and before.timed_out_until >
                         datetime.datetime.now(datetime.timezone.utc))
        # Мут сняли досрочно. Если через интерфейс Discord — в modlog записи
        # нет (её пишут только /unmute и сайт), достаём модератора из аудита
        unmute_mod, unmute_reason = 0, ""
        if was_muted and after.timed_out_until is None:
            try:
                unmute_mod, unmute_reason = await _audit_actor(
                    after.guild, discord.AuditLogAction.member_update, after.id)
                if unmute_mod == 0:
                    await asyncio.sleep(2)     # запись в аудите могла запоздать
                    unmute_mod, unmute_reason = await _audit_actor(
                        after.guild, discord.AuditLogAction.member_update, after.id)
                if unmute_mod:
                    await add_modlog(after.guild.id, after.id, unmute_mod, "UNMUTE",
                                     unmute_reason or "Мут снят через Discord", "")
            except Exception as ex:
                print(f"[UNMUTE_LOG] audit: {ex}")
        ch = await sec_check(after.guild, "timeouts")
        if ch:
            gid7 = after.guild.id
            if after.timed_out_until:
                e = build_embed(C.WARNING)
                e.set_author(name=t(gid7, "muted"))
                e.add_field(name=t(gid7, "member"), value=after.mention, inline=False)
                e.add_field(name=t(gid7, "until"),  value=after.timed_out_until.strftime("%d.%m.%Y %H:%M"), inline=True)
                await ch.send(embed=e)
            else:
                e = build_embed(C.SUCCESS)
                e.set_author(name=t(gid7, "unmuted"))
                e.add_field(name=t(gid7, "member"), value=after.mention, inline=False)
                # В фоне: для /unmute и сайта модератора ждём из modlog
                asyncio.create_task(_send_with_actor(
                    ch, e, after.guild, after.id, unmute_mod, unmute_reason,
                    ("UNMUTE", "AUTO_UNMUTE")))
        # ── active_mutes: отслеживаем срок, чтобы уведомить об окончании ──
        try:
            if after.timed_out_until:
                until_iso = after.timed_out_until.replace(tzinfo=None).isoformat()
                now_iso   = datetime.datetime.utcnow().isoformat()
                # причину подтянем из свежего modlog
                mute_reason = ""
                try:
                    async with aiosqlite.connect(DB_PATH) as db:
                        async with db.execute("""
                            SELECT reason FROM modlog
                            WHERE guild_id=? AND user_id=?
                              AND action IN ('MUTE','AUTO_MUTE','WARN')
                            ORDER BY id DESC LIMIT 1
                        """, (after.guild.id, after.id)) as c:
                            rr = await c.fetchone()
                    if rr and rr[0]:
                        mute_reason = rr[0]
                except Exception:
                    pass
                async with aiosqlite.connect(DB_PATH) as db:
                    await db.execute("""
                        INSERT INTO active_mutes (guild_id,user_id,until,reason,notified,created_at)
                        VALUES (?,?,?,?,0,?)
                        ON CONFLICT(guild_id,user_id) DO UPDATE SET
                            until=excluded.until, reason=excluded.reason,
                            notified=0, created_at=excluded.created_at
                    """, (after.guild.id, after.id, until_iso, mute_reason, now_iso))
                    await db.commit()

                # Мут мог быть выдан вручную через Discord — тогда записи в
                # modlog нет и на сайте действие не отображается
                if not was_muted:
                    try:
                        mod_id, ar = await _audit_actor(
                            after.guild, discord.AuditLogAction.member_update, after.id)
                        if mod_id == 0:
                            # Запись в журнале аудита могла ещё не появиться
                            await asyncio.sleep(2)
                            mod_id, ar = await _audit_actor(
                                after.guild, discord.AuditLogAction.member_update, after.id)
                        if mod_id == 0:
                            # Таймаут от AutoMod Discord пишется в аудит другим действием
                            auto_reason = await _automod_timeout_reason(after.guild, after.id)
                            if auto_reason:
                                await add_modlog(after.guild.id, after.id, 0, "AUTO_MUTE",
                                                 auto_reason, "")
                        if mod_id:
                            already = False
                            async with aiosqlite.connect(DB_PATH) as db:
                                async with db.execute("""
                                    SELECT 1 FROM modlog
                                    WHERE guild_id=? AND user_id=? AND action LIKE '%MUTE%'
                                      AND created_at > datetime('now','-15 seconds') LIMIT 1
                                """, (after.guild.id, after.id)) as c:
                                    already = bool(await c.fetchone())
                            if not already:
                                left = after.timed_out_until - datetime.datetime.now(
                                    datetime.timezone.utc)
                                mins = max(1, int(left.total_seconds() // 60))
                                dur = (f"{mins}m" if mins < 60 else
                                       f"{mins // 60}h" if mins < 1440 else
                                       f"{mins // 1440}d")
                                await add_modlog(after.guild.id, after.id, mod_id, "MUTE",
                                                 ar or mute_reason or "Мут через Discord", dur)
                            await antinuke_check(after.guild, mod_id, "mute")
                    except Exception as ex:
                        print(f"[MUTE_LOG] audit: {ex}")
            elif was_muted:
                # Мут сняли досрочно — уведомляем и закрываем апелляции.
                # Если запись уже закрыта (сняли с сайта) — участник уже уведомлён
                async with aiosqlite.connect(DB_PATH) as db:
                    cur = await db.execute(
                        "UPDATE active_mutes SET notified=1 WHERE guild_id=? AND user_id=? AND notified=0",
                        (after.guild.id, after.id))
                    await db.commit()
                if cur.rowcount:
                    await notify_mute_over(after.guild.id, after.id, early=True)
                await expire_appeals(after.guild.id, after.id, ("MUTE",),
                                     "мут снят досрочно")
        except Exception as ex:
            print(f"[MUTE_TRACK] {ex}")

        # mute_log — записываем для /muteboard
        if not was_muted and after.timed_out_until is not None:
            try:
                duration = (after.timed_out_until.replace(tzinfo=None) -
                            datetime.datetime.utcnow()).total_seconds()
                if duration > 0:
                    now = datetime.datetime.utcnow().isoformat()
                    async with aiosqlite.connect(DB_PATH) as db:
                        await db.execute("""
                            INSERT INTO mute_log (guild_id, user_id, total_seconds, mute_count, last_muted)
                            VALUES (?, ?, ?, 1, ?)
                            ON CONFLICT(guild_id, user_id) DO UPDATE SET
                                total_seconds = total_seconds + excluded.total_seconds,
                                mute_count    = mute_count + 1,
                                last_muted    = excluded.last_muted
                        """, (after.guild.id, after.id, int(duration), now))
                        await db.commit()
                    # DM с кнопкой апелляции на любой таймаут (даже от ручного действия модератора)
                    skey = (after.guild.id, after.id)
                    if not after.bot and skey not in _suppress_next_timeout_dm:
                        # форматируем длительность для DM
                        if duration < 60:
                            dur_str = f"{int(duration)} сек"
                        elif duration < 3600:
                            dur_str = f"{int(duration/60)} мин"
                        elif duration < 86400:
                            dur_str = f"{int(duration/3600)} ч"
                        else:
                            dur_str = f"{int(duration/86400)} д"

                        # Достаём настоящую причину из audit log (для ручных мутов через Discord UI)
                        mute_reason = f"Тайм-аут на {dur_str}"
                        try:
                            async for entry in after.guild.audit_logs(
                                limit=5, action=discord.AuditLogAction.member_update
                            ):
                                if (entry.target and entry.target.id == after.id and
                                        (datetime.datetime.now(datetime.timezone.utc) -
                                         entry.created_at).total_seconds() < 10):
                                    if entry.reason:
                                        mute_reason = f"Тайм-аут на {dur_str} · {entry.reason}"
                                    break
                        except Exception:
                            pass

                        try:
                            await send_appeal_dm(after, after.guild, "MUTE", mute_reason)
                        except Exception:
                            pass
                    # Снимаем флаг подавления после обработки
                    _suppress_next_timeout_dm.discard(skey)
            except Exception as ex:
                print(f"[MUTE_LOG] on_member_update error: {ex}")


@bot.event
async def on_audit_log_entry_create(entry):
    """
    Без Server Members Intent не приходят события изменения и ухода участника.
    Ник, роли, таймауты и кики видны в журнале аудита: по записи собираем
    состояние «до» и передаём в on_member_update, а кик пишем в журнал модерации.
    """
    if intents.members:
        return              # с интентом всё придёт обычными событиями
    A = discord.AuditLogAction
    if entry.action not in (A.kick, A.member_update, A.member_role_update):
        return              # entry.target у записей о каналах может упасть на пустом ID
    guild = entry.guild
    target_id = getattr(entry.target, "id", None)
    if not target_id:
        return

    if entry.action == A.kick:
        try:
            await add_modlog(guild.id, target_id, entry.user_id or 0, "KICK",
                             entry.reason or "Кик через Discord", "")
            if entry.user_id:
                await antinuke_check(guild, entry.user_id, "kick")
        except Exception as ex:
            print(f"[KICK_LOG] audit: {ex}")
        return

    try:
        # Нужно свежее состояние, а не из кэша resolve_member
        after = await guild.fetch_member(target_id)
    except discord.HTTPException:
        return

    before_roles = list(after.roles)
    if entry.action == A.member_role_update:
        added   = {r.id for r in getattr(entry.after, "roles", [])}
        removed = [guild.get_role(r.id) for r in getattr(entry.before, "roles", [])]
        before_roles = [r for r in after.roles if r.id not in added]
        before_roles += [r for r in removed if r is not None]

    before_timeout = after.timed_out_until          # таймаут в этой записи не менялся
    if hasattr(entry.before, "timed_out_until"):
        before_timeout = entry.before.timed_out_until
        # Истёкший таймаут для on_member_update — то же самое, что его отсутствие
        if before_timeout and before_timeout <= datetime.datetime.now(datetime.timezone.utc):
            before_timeout = None

    before = SimpleNamespace(
        nick=getattr(entry.before, "nick", after.nick),
        name=after.name,
        roles=before_roles,
        timed_out_until=before_timeout,
    )
    await on_member_update(before, after)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  КЭШ ВЛОЖЕНИЙ ДЛЯ ЛОГА УДАЛЕНИЙ
#  После удаления сообщения Discord почти сразу закрывает доступ
#  к его файлам на CDN, поэтому скачивать их в on_message_delete
#  уже поздно. Файлы скачиваются заранее, когда сообщение пришло
#  (только на серверах с включённым логом удалений), и лежат в
#  памяти. Общий объём ограничен, старые файлы вытесняются первыми,
#  а файлы старше MEDIA_CACHE_TTL выбрасываются (memory_cleanup_loop):
#  RAM на Railway платная, а удаляют сообщения обычно вскоре после отправки.
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# message_id → (время скачивания, {attachment_id: bytes}); порядок — по времени
_media_cache: "OrderedDict[int, tuple]" = OrderedDict()
_media_cache_bytes = 0
MEDIA_CACHE_MAX   = int(os.getenv("DELETED_MEDIA_CACHE_MB", "64")) * 1024 * 1024
MEDIA_CACHE_TTL   = float(os.getenv("DELETED_MEDIA_TTL_HOURS", "6")) * 3600
MEDIA_FILE_MAX    = 25 * 1024 * 1024    # больше бот всё равно не загрузит
# Крупнее не кэшируем (обычно это видео — они и съедали RAM). При удалении
# такой файл попадёт в лог названием и размером
MEDIA_CACHE_FILE_MAX = int(os.getenv("DELETED_MEDIA_FILE_MB", "8")) * 1024 * 1024


async def _cache_attachments(message):
    global _media_cache_bytes
    try:
        if not await sec_check(message.guild, "msg_delete", message.author):
            return
        limit = min(MEDIA_CACHE_FILE_MAX, MEDIA_FILE_MAX, message.guild.filesize_limit)
        files = {}
        for att in message.attachments:
            if att.size > limit:
                continue
            try:
                files[att.id] = await att.read()
            except discord.HTTPException:
                pass
        if not files:
            return
        _media_cache[message.id] = (time.time(), files)
        _media_cache_bytes += sum(map(len, files.values()))
        prune_media_cache()
    except Exception as ex:
        print(f"[MEDIA_CACHE] {ex}")


def prune_media_cache():
    """Выкидывает самые старые файлы: сверх лимита объёма и старше MEDIA_CACHE_TTL."""
    global _media_cache_bytes
    expire = time.time() - MEDIA_CACHE_TTL
    while _media_cache:
        ts, old = next(iter(_media_cache.values()))
        if _media_cache_bytes <= MEDIA_CACHE_MAX and ts >= expire:
            break
        _media_cache.popitem(last=False)
        _media_cache_bytes -= sum(map(len, old.values()))


def _pop_cached_media(message_id):
    global _media_cache_bytes
    _, files = _media_cache.pop(message_id, None) or (0, {})
    _media_cache_bytes -= sum(map(len, files.values()))
    return files


async def _send_deleted_media(ch, message, embed):
    """
    Отправляет эмбед удаления вместе с файлами. Чего нет в кэше, пробуем
    скачать через media-прокси Discord — для картинок он иногда ещё отдаёт.
    Файлы делятся на сообщения по 10 штук и по лимиту размера сервера.
    """
    cached = _pop_cached_media(message.id)
    limit = min(MEDIA_FILE_MAX, ch.guild.filesize_limit)
    files, lost, shown = [], [], False
    for att in message.attachments:
        data = cached.get(att.id)
        if data is None:
            try:
                data = await att.read(use_cached=True)
            except discord.HTTPException:
                pass
        if data is None or len(data) > limit:
            lost.append(f"`{att.filename}` ({att.size / 1024 / 1024:.1f} МБ)")
            continue
        files.append((att.filename, data, att.is_spoiler()))
        # Первую картинку показываем прямо в эмбеде. Имя заменяем на
        # уникальное ASCII: attachment:// не находит файлы с пробелами,
        # кириллицей и повторяющимися именами. Спойлеры не раскрываем.
        if (not shown and not att.is_spoiler()
                and (att.content_type or "").startswith("image/")):
            name = f"deleted_{att.id}{os.path.splitext(att.filename)[1].lower()}"
            files[-1] = (name, data, False)
            files.insert(0, files.pop())        # в первую пачку, к эмбеду
            embed.set_image(url=f"attachment://{name}")
            shown = True

    if lost:
        embed.add_field(name="📎 Не удалось сохранить",
                        value="\n".join(lost)[:1020], inline=False)

    batches, cur, cur_size = [], [], 0
    for f in files:
        if cur and (len(cur) == 10 or cur_size + len(f[1]) > limit):
            batches.append(cur); cur, cur_size = [], 0
        cur.append(f); cur_size += len(f[1])
    if cur:
        batches.append(cur)

    try:
        first = batches[0] if batches else []
        await ch.send(embed=embed, files=[discord.File(io.BytesIO(d), filename=n, spoiler=s) for n, d, s in first])
        for batch in batches[1:]:
            await ch.send(files=[discord.File(io.BytesIO(d), filename=n, spoiler=s) for n, d, s in batch])
    except discord.HTTPException as ex:
        print(f"[MSG_DELETE] media send failed: {ex}")
        embed.set_image(url=None)             # без файла картинка не откроется
        queue_log(ch, embed)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  КТО УДАЛИЛ СООБЩЕНИЕ
#  Discord пишет в журнал аудита только удаление чужого сообщения;
#  своё автор удаляет без записи. Удаления одним модератором
#  сообщений одного автора в одном канале Discord склеивает в одну
#  запись: растёт extra.count, а created_at остаётся от первой.
#  Поэтому помним, сколько удалений каждой записи уже разобрали:
#  счётчик вырос — удалил модератор, нет — автор сам.
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
_del_seen: "OrderedDict[int, int]" = OrderedDict()   # audit entry id → разобранный count
_del_locks: dict = {}                                 # guild_id → Lock
DEL_AUDIT_DELAY  = 1.5     # запись в журнале появляется чуть позже события
DEL_AUDIT_WINDOW = 20      # новая запись старше этого — не про это удаление


async def _message_deleter(message):
    """
    Возвращает удалившего (User/Member), None — если удалил сам автор,
    False — если журнал аудита недоступен.
    """
    guild = message.guild
    lock = _del_locks.setdefault(guild.id, asyncio.Lock())
    await asyncio.sleep(DEL_AUDIT_DELAY)
    async with lock:            # параллельные удаления делят один счётчик записи
        try:
            now = datetime.datetime.now(datetime.timezone.utc)
            found = None
            async for entry in guild.audit_logs(limit=15, action=discord.AuditLogAction.message_delete):
                count = getattr(entry.extra, "count", 1) or 1
                seen = _del_seen.get(entry.id)
                if seen is None:
                    # Незнакомая старая запись: всё, что в ней есть, было до нас
                    fresh = (now - entry.created_at).total_seconds() <= DEL_AUDIT_WINDOW
                    seen = 0 if fresh else count
                    _del_seen[entry.id] = seen
                if (found is None and count > seen
                        and getattr(entry.target, "id", None) == message.author.id
                        and getattr(entry.extra.channel, "id", None) == message.channel.id):
                    _del_seen[entry.id] = seen + 1
                    found = entry.user or await bot.fetch_user(entry.user_id)
            while len(_del_seen) > 2000:
                _del_seen.popitem(last=False)
            return found
        except discord.Forbidden:
            return False
        except Exception as ex:
            print(f"[MSG_DELETE] audit: {ex}")
            return False


@bot.event
async def on_message_delete(message):
    from .foreign_invites import deleted_by_witness
    if message.author.bot or not message.guild or deleted_by_witness(message.id):
        # Инвайт на чужой сервер, удалённый ботом, уже залогирован карточкой инвайта
        _pop_cached_media(message.id)
        return
    ch = await sec_check(message.guild, "msg_delete", message.author)
    if ch and message.content:
        # Белый список логов: ссылки на разрешённые серверы при удалении не логируем
        _, sec = await get_security(message.guild.id)
        from .foreign_invites import only_allowed_invites
        if await only_allowed_invites(message.content, sec.get("log_whitelist_guilds")):
            ch = None
    if not ch:
        _pop_cached_media(message.id)
        return
    gid8 = message.guild.id
    e = build_embed(C.DANGER)
    e.set_author(name=t(gid8, "msg_deleted"))
    e.add_field(name=t(gid8, "member"),  value=message.author.mention,                                    inline=True)
    e.add_field(name=t(gid8, "channel"), value=getattr(message.channel, "mention", str(message.channel)), inline=True)
    deleter = await _message_deleter(message)
    if deleter is False:
        by = t(gid8, "deleted_unknown")
    elif deleter is None:
        by = t(gid8, "deleted_self")
    else:
        by = f"{deleter.mention} (`{deleter}`)"
    e.add_field(name=t(gid8, "deleted_by"), value=by, inline=True)
    # Без текста, но с вложениями поле не нужно: файлы идут следом
    if message.content or not message.attachments or not intents.message_content:
        no_text = "*(attachment)*" if intents.message_content else "*(текст недоступен без Message Content Intent)*"
        e.add_field(name=t(gid8, "text"), value=message.content[:1020] or no_text, inline=False)

    # Если к сообщению была прикреплена ветка — добавляем ссылку
    if message.guild:
        try:
            thread = message.guild.get_thread(message.id)
            if thread:
                e.add_field(
                    name="🧵 Thread",
                    value=f"{thread.mention} — [перейти]({thread.jump_url})\n"
                          f"Сообщений в ветке: **{thread.message_count}**",
                    inline=False
                )
        except Exception:
            pass
        # Discord также хранит thread в flags/channel если message.thread
        if hasattr(message, 'thread') and message.thread:
            thread = message.thread
            try:
                e.add_field(
                    name="🧵 Thread",
                    value=f"{thread.mention} — [перейти]({thread.jump_url})\n"
                          f"Сообщений в ветке: **{thread.message_count}**",
                    inline=False
                )
            except Exception:
                pass

    if message.attachments:
        await _send_deleted_media(ch, message, e)
    else:
        queue_log(ch, e)

def _edit_diff(old: str, new: str, ctx: int = 250, max_len: int = 3500) -> str:
    """
    Лог редактирования: каждая изменённая строка выводится дважды —
    как была (целиком красная, «-») и как стала (целиком зелёная, «+»).
    Неизменённые строки пропускаются. В очень длинных строках общее
    начало/конец сокращается до ctx символов, чтобы влезть в эмбед.
    """
    if old.split() == new.split():
        return "*изменены только пробелы/переносы*"
    safe = lambda s: s.replace("```", "ʼʼʼ")

    def cap(s):
        if len(s) > 3 * ctx:
            s = s[:ctx].rsplit(" ", 1)[0] + " … " + s[-ctx:].split(" ", 1)[-1]
        return s

    def shorten(x, y):
        # одинаковые начало и конец строк режем по одному месту в обеих
        pre = 0
        while pre < min(len(x), len(y)) and x[pre] == y[pre]:
            pre += 1
        suf = 0
        while suf < min(len(x), len(y)) - pre and x[-1 - suf] == y[-1 - suf]:
            suf += 1
        if suf > ctx:
            q = x.rfind(" ", len(x) - suf, len(x) - suf + ctx)
            if q != -1:
                drop = len(x) - q
                x, y = x[:q] + " …", y[:len(y) - drop] + " …"
        if pre > ctx:
            q = x.find(" ", pre - ctx, pre)
            if q != -1:
                x, y = "… " + x[q + 1:], "… " + y[q + 1:]
        return cap(x), cap(y)

    a_lines, b_lines = old.split("\n"), new.split("\n")
    blocks = []
    for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, a_lines, b_lines, autojunk=False).get_opcodes():
        if op == "equal":
            continue
        olds = [l.strip() for l in a_lines[i1:i2]]
        news = [l.strip() for l in b_lines[j1:j2]]
        for k in range(min(len(olds), len(news))):
            olds[k], news[k] = shorten(olds[k], news[k])
        rows = ["- " + safe(cap(l)) for l in olds if l] + ["+ " + safe(cap(l)) for l in news if l]
        if rows:
            blocks.append(rows)

    out = []
    for bi, rows in enumerate(blocks):
        chunk = (["⋯"] if bi else []) + rows
        if len("\n".join(out + chunk)) > max_len:
            out.append(f"# … и ещё изменённых строк: {sum(len(r) for r in blocks[bi:])}")
            break
        out += chunk
    return "```diff\n" + "\n".join(out) + "\n```"


@bot.event
async def on_message_edit(before, after):
    if before.author.bot or not before.guild or before.content == after.content: return
    ch = await sec_check(before.guild, "msg_edit", before.author)
    if not ch: return
    gid9 = before.guild.id
    delta = len(after.content) - len(before.content)
    e = build_embed(C.WARNING)
    e.set_author(name=t(gid9, "msg_edited"), icon_url=before.author.display_avatar.url)
    e.description = (
        f"{before.author.mention} в {getattr(after.channel, 'mention', '#?')} · "
        f"[перейти]({after.jump_url}) · `{delta:+d} симв.`\n"
        + _edit_diff(before.content, after.content)
    )
    queue_log(ch, e)

@bot.event
async def on_invite_create(invite):
    remember_invite(invite.guild.id, invite)
    print(f"[INVITE] Created: {invite.code} by {invite.inviter}")
    ch = await sec_check(invite.guild, "invites", invite.inviter)
    if not ch: return
    gid10 = invite.guild.id
    e = build_embed(C.INFO)
    e.set_author(name=t(gid10, "invite_created"))
    e.add_field(name=t(gid10, "member"),  value=f"{invite.inviter.mention} · `{invite.inviter.name}`" if invite.inviter else "?", inline=True)
    e.add_field(name=t(gid10, "code"),    value=f"`{invite.code}`",                                                                inline=True)
    e.add_field(name=t(gid10, "uses"),    value=str(invite.max_uses) if invite.max_uses else "∞",                                  inline=True)
    e.add_field(name=t(gid10, "expires"), value=invite.expires_at.strftime("%d.%m.%Y %H:%M") if invite.expires_at else t(gid10, "never"), inline=True)
    queue_log(ch, e)

@bot.event
async def on_invite_delete(invite):
    _invite_cache.pop(f"{invite.guild.id}:{invite.code}", None)
    _invite_meta.pop(f"{invite.guild.id}:{invite.code}", None)
    print(f"[INVITE] Deleted: {invite.code}")
    ch = await sec_check(invite.guild, "invites")
    if not ch: return
    gid11 = invite.guild.id
    e = build_embed(C.MUTED)
    e.set_author(name=t(gid11, "invite_deleted"))
    e.add_field(name=t(gid11, "code"), value=f"`{invite.code}`", inline=True)
    queue_log(ch, e)

@bot.event
async def on_close():
    """Вызывается при остановке бота"""
    await graceful_shutdown(bot)


async def leave_if_blacklisted(guild) -> bool:
    """Выходит с сервера из чёрного списка. True — вышли (или пытались)."""
    try:
        if not await is_guild_blacklisted(guild.id):
            return False
    except Exception as ex:
        print(f"[BLACKLIST] check {guild.id}: {ex}")
        return False
    print(f"⛔ Сервер в чёрном списке, выхожу: {guild.name} ({guild.id})")
    try:
        await guild.leave()
    except Exception as ex:
        print(f"[BLACKLIST] leave {guild.id}: {ex}")
    return True


@bot.event
async def on_guild_join(guild):
    """Когда бот добавляется на новый сервер"""
    if await leave_if_blacklisted(guild):
        return
    await refresh_invite_cache(guild)
    # Онбординг — отправляем инструкцию владельцу
    try:
        owner = guild.owner
        if owner:
            e = discord.Embed(color=0x5865F2, timestamp=datetime.datetime.utcnow())
            e.set_author(name=f"Thanks for adding Witness to {guild.name}!",
                         icon_url=bot.user.display_avatar.url)
            e.description = (
                "Here's how to get started:\n\n"
                "**1.** Run `/setup` for guided configuration\n"
                "**2.** Run `/help` to see all commands\n"
                "**3.** Run `/security setlog #channel` to enable logging\n"
                "**4.** Run `/lang language:ru` if you prefer Russian\n\n"
                "**Free:** Moderation · Tickets · Basic security\n"
                "**Premium €2.99:** Giveaways · Server stats\n"
                "**Security €4.99:** Advanced `/q` security tools\n\n"
                "Use `/setpremium` if you have a license key."
            )
            e.add_field(name="Support", value=SUPPORT_URL, inline=True)
            e.add_field(name="Docs", value="witnessbot.gg", inline=True)
            await owner.send(embed=e)
    except Exception:
        pass  # DM закрыты — не страшно


@bot.event
async def on_voice_state_update(member, before, after):
    voicestats.refresh(member.guild)
    ch = await sec_check(member.guild, "voice", member)
    if not ch or before.channel == after.channel: return
    if before.channel is None: desc, color = f"вошёл в **{after.channel.name}**", discord.Color.green()
    elif after.channel is None: desc, color = f"вышел из **{before.channel.name}**", discord.Color.red()
    else: desc, color = f"**{before.channel.name}** → **{after.channel.name}**", discord.Color.blue()
    gid12 = member.guild.id
    e = build_embed(color)
    e.set_author(name=t(gid12, "voice_update"))
    e.add_field(name=t(gid12, "member"), value=member.mention, inline=True)
    e.add_field(name=t(gid12, "action"), value=desc,           inline=True)
    queue_log(ch, e)

@bot.event
async def on_guild_channel_create(channel_created):
    ch = await sec_check(channel_created.guild, "channels")
    if not ch: return
    e = build_embed(C.SUCCESS)
    e.set_author(name="Channel created")
    e.add_field(name="Канал", value=channel_created.mention, inline=True)
    queue_log(ch, e)

@bot.event
async def on_guild_channel_delete(channel_deleted):
    ch = await sec_check(channel_deleted.guild, "channels")
    if not ch: return
    e = build_embed(C.DANGER)
    e.set_author(name="Channel deleted")
    e.add_field(name="Канал", value=channel_deleted.name, inline=True)
    await ch.send(embed=e)
    # Анти-нюк по удалению каналов — в witness/protection.py, по журналу аудита:
    # он работает и тогда, когда лог каналов выключен

@bot.event
async def on_guild_role_create(role):
    ch = await sec_check(role.guild, "roles")
    if not ch: return
    e = build_embed(C.SUCCESS)
    e.set_author(name="Role created")
    e.add_field(name="Роль", value=role.mention, inline=True)
    queue_log(ch, e)

@bot.event
async def on_guild_role_delete(role):
    ch = await sec_check(role.guild, "roles")
    if not ch: return
    e = build_embed(C.DANGER)
    e.set_author(name="Role deleted")
    e.add_field(name="Роль", value=role.name, inline=True)
    await ch.send(embed=e)
    # Анти-нюк по удалению ролей — в witness/protection.py, по журналу аудита

@bot.event
async def on_guild_update(before, after):
    ch = await sec_check(after, "server_edit")
    if not ch or before.name == after.name: return
    e = build_embed(C.INFO)
    e.set_author(name="Server updated")
    e.add_field(name="Было", value=before.name, inline=True)
    e.add_field(name="Стало", value=after.name, inline=True)
    await ch.send(embed=e)

@bot.event
async def on_user_update(before, after):
    if before.avatar == after.avatar: return
    for guild in bot.guilds:
        member = guild.get_member(after.id)
        if not member: continue
        ch = await sec_check(guild, "avatar_change", member)
        if not ch: continue
        e = build_embed(C.INFO)
        e.set_author(name="Avatar changed")
        e.add_field(name="Member", value=member.mention, inline=False)
        e.set_thumbnail(url=after.display_avatar.url)
        queue_log(ch, e)


@bot.event
async def on_thread_create(thread):
    ch = await sec_check(thread.guild, "threads", thread.owner_id)
    if not ch: return
    e = build_embed(C.SUCCESS)
    e.set_author(name="Thread created")
    e.add_field(name="Тред", value=thread.mention, inline=True)
    if thread.parent: e.add_field(name="Канал", value=thread.parent.mention, inline=True)
    queue_log(ch, e)

@bot.event
async def on_app_command_completion(interaction, command):
    """Счётчик вызовов команд: какие функции бота реально используют (/cmdstats)."""
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "INSERT INTO command_usage (command, guild_id, uses, last_used) VALUES (?,?,1,?) "
                "ON CONFLICT(command, guild_id) DO UPDATE SET uses=uses+1, last_used=excluded.last_used",
                (command.qualified_name, interaction.guild_id or 0,
                 datetime.datetime.utcnow().isoformat(timespec="seconds")))
            await db.commit()
    except Exception as ex:
        print(f"[USAGE] {ex}")

@bot.event
async def on_interaction(interaction):
    if not EVENT_LOGS: return
    if not interaction.guild: return
    if interaction.type != discord.InteractionType.application_command: return
    _, sec = await get_security(interaction.guild_id)
    if not sec.get("slash_commands", False): return
    if log_whitelisted(sec, interaction.user): return
    ch = await get_log_ch(interaction.guild)
    if not ch: return
    e = build_embed(C.PRIMARY)
    e.set_author(name="Slash command")
    e.add_field(name="Пользователь", value=interaction.user.mention, inline=True)
    e.add_field(name="Команда", value=f"`/{interaction.data.get('name','?')}`", inline=True)
    await ch.send(embed=e)

@bot.event
async def on_reaction_add(reaction, user):
    if user.bot or not reaction.message.guild: return

    # Security reaction log (из существующего кода)
    if not reaction.message.guild: return
    ch = await sec_check(reaction.message.guild, "reactions", user)
    if not ch: return
    e = build_embed(C.SUCCESS)
    e.set_author(name="Reaction added")
    e.add_field(name="Пользователь", value=user.mention, inline=True)
    e.add_field(name="Реакция", value=str(reaction.emoji), inline=True)
    e.add_field(name="Сообщение", value=f"[Перейти]({reaction.message.jump_url})", inline=True)
    await ch.send(embed=e)



@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction,
                                error: app_commands.AppCommandError):
    """Глобальный обработчик ошибок slash команд"""
    msg = None
    if isinstance(error, app_commands.CommandOnCooldown):
        msg = f"⏳ Cooldown: {error.retry_after:.1f}s"
    elif isinstance(error, app_commands.MissingPermissions):
        msg = "❌ Недостаточно прав для этой команды."
    elif isinstance(error, app_commands.BotMissingPermissions):
        msg = f"❌ У бота нет прав: {', '.join(error.missing_permissions)}"
    elif isinstance(error, app_commands.CommandInvokeError):
        inner = error.original
        if isinstance(inner, discord.Forbidden):
            msg = "❌ Нет прав выполнить это действие."
        elif isinstance(inner, discord.NotFound):
            msg = "❌ Объект не найден (удалён или недоступен)."
        else:
            msg = f"❌ Ошибка: {str(inner)[:200]}"
            print(f"[ERROR] Command error: {type(inner).__name__}: {inner}")
    else:
        msg = f"❌ {str(error)[:200]}"

    if msg:
        try:
            if interaction.response.is_done():
                await interaction.followup.send(msg, ephemeral=True)
            else:
                await interaction.response.send_message(msg, ephemeral=True)
        except Exception as ex:
            print(f"[CMD_ERROR] Не удалось отправить сообщение об ошибке: {ex} · исходная ошибка: {error}")
