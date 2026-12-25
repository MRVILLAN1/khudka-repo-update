import os
import sys
import re
import time
import json
import shutil
import logging
import asyncio
import tempfile
import base64
import hashlib
import threading
import random  # v192: FloodWait padding
from aiohttp import web
from pyrogram import Client, filters, idle, enums
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, BotCommand, MessageEntity
from pyrogram.errors import (
    FloodWait,
    ChannelPrivate,
    ChatAdminRequired,
    UserNotParticipant,
    PhoneNumberInvalid,
    PhoneNumberBanned,
    PhoneCodeInvalid,
    PhoneCodeExpired,
    SessionPasswordNeeded,
    PasswordHashInvalid,
    PeerIdInvalid,
)

# --- PYROGRAM PATCH: naye bade channel/group IDs ---
# Telegram ab 2^31 se bade channel/group IDs de raha hai (jaise 3329634673).
# Pyrogram 2.0.106 ke utils me purana MIN_CHANNEL_ID (-1002147483647) inhe
# "Peer id invalid" (ValueError) bolke reject kar deta hai. Isliye range fix:
import pyrogram.utils as _pyro_utils
_pyro_utils.MIN_CHANNEL_ID = -100999999999999

# --- FIX 2026-12-02 (MessageMediaUnsupported wale fails ke liye) ---
# 1) requirements.txt me pyrogram ki jagah kurigram lagana hai (deploy
#    steps alag se diye gaye hain). Kurigram naya Telegram layer use
#    karta hai, isliye jo posts pehle "unsupported" aati thi wo ab
#    normal video/document parse hongi, aur paid (Stars) posts
#    message.paid_media me milengi. Session string wahi chalega.
# 2) _info_from_msg me paid_media handling joda gaya hai — andar ki
#    video/photo ko normal media ki tarah treat karta hai.

# Pyrogram ka Client module-level par event loop capture kar leta hai,
# isliye Client banane SE PEHLE ek current loop set karna zaroori hai.
# (uvloop yahan crash karta hai, isliye default asyncio loop hi use karo)
_loop = asyncio.new_event_loop()
asyncio.set_event_loop(_loop)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("VILLAN_BOT")
# v94: reset-loop me Pyrogram har 5s "Send exception: Connection lost"
# (INFO) aur asyncio "socket.send() raised exception" (WARNING) se log
# bhar deta hai, asli [BATCH]/[DOWNLOAD] lines dab jati hain. Transport
# ka shor band karo — session reconnect ki INFO lines abhi bhi dikhengi.
logging.getLogger("pyrogram.connection.transport.tcp.tcp").setLevel(logging.WARNING)
# v141: connection connect/disconnect ki INFO lines bhi band — live
# log me 49s me 7163 lines inhi ki thi, asli [BATCH] lines dab gayi
# thi aur log likhne ka bojh bhi pad raha tha. ERROR abhi bhi dikhega.
logging.getLogger("pyrogram.connection.connection").setLevel(logging.WARNING)
logging.getLogger("asyncio").setLevel(logging.ERROR)
# FIX 2026-12-02: FloodWait par session logger har request par
# "Waiting for X seconds" (WARNING) chhapta hai — bade batch ke log
# inhi lines se bhar jate hain. Wait Telegram ki limit hai, wo
# background me hoti rahegi; bas uska shor band kar rahe hain.
# Asli session errors (ERROR level) abhi bhi dikhenge.
logging.getLogger("pyrogram.session.session").setLevel(logging.ERROR)

# Code version - startup logs me dikhega taaki pata chale kaunsa code deploy hai
# v94 NET-RESILIENCE (2026-11-10, on v93 — baaki sab v93 jaisa hi):
# 2026-11-09 16:30 ek baar ka reset tha, 2026-11-10 07:53-07:56 lagatar
# loop tha: ConnectionResetError har ~5s, DC1 reconnect ke 4s baad phir
# reset. v93 me _fetch_part sirf FloodWait par retry karta tha — reset
# aate hi multi turant fail, classic bhi usi dead session par fail, file
# turant fail. v94 me: (1) part-level par reset par 2s/5s backoff + session
# evict + fresh session ke saath retry, (2) file-level par reset par 8s
# wait + ek baar dobara try, (3) socket.send / tcp Send-exception ka log
# shor band taaki [BATCH] lines dikhein. Ye Telegram/Koyeb ka network
# tootta hua rok nahi sakta — reset ab file ko turant nahi maarta, wo
# wait karke dobara try karta hai. Happy path, order, MULTI_PARTS=3,
# sequential delivery — sab v93 jaisa hi.
# v95 PIN-COPY (2026-11-10, on v94 — baaki sab v94 jaisa hi):
# User: source channel me jo video/message pinned hai, wo dest channel
# me bhi pinned ho jaye — public ho ya private, sab me.
# Kaise: har run shuru me source ke pinned IDs ek baar nikalo
# (search_messages, PINNED filter — Pyrogram 2.0.106 me
# get_pinned_messages NAHI hai, isliye yahi tareeka hai), phir har
# delivered file ke baad check karo: source ID pinned tha to dest me
# pin karo. Pin pehle userbot (login account, dest ka creator/admin)
# se, phir bot (Bot API) se. Pin fail ho to delivery fail NAHI hoti,
# sirf [PIN] log aayega. Scope: /sendall, /sendallrange, /fbatch,
# /clone — dest CHANNEL/group wale raste. /batch ki personal-chat
# delivery me pin nahi (wo channel nahi hai, status message pehle se
# pinned rehta hai). /organize-/arrange purane raste hain, pin wahan
# is version me nahi — folderwise kaam /fbatch se karo.
# Bot ko pin ka haq: _bot_make_admin me can_pin_messages True kiya,
# taaki aage se bane /mkchannels channels me bot bhi pin kar sake.
# Pehle se bane channels me bot ko pin tabhi milega jab /makeadmin
# dobara chalakar re-promote karo.
# v96 (2026-11-10, on v95 — baaki sab v95 jaisa hi):
# (1) /pin command: /pin -> group/channel link -> kya pin karna hai
# (message link / ID / plain text, ek line me ek) -> ek-ek karke pin.
# (2) /batch pin-copy ab dest channel par bhi: settings me chat_id se
# channel set ho to batch se nikli file, source me pinned thi to dest
# channel me bhi pin hogi. Personal chat (chat_id nahi set) me pin
# nahi — wahan status message pehle se pinned rehta hai.
# v97 STYLE (2026-11-18, on v96 — sirf STYLE badla hai, kaam wahi):
# User ne SRC EXTRACTOR 3 ka /start menu + SRC EXTRACTOR 1 ka
# "PRO TURBO TRANSFER PIPELINE" progress dikhakar manga: ye sab style
# apne bot me chahiye. Isliye /start menu aur batch status SRC style
# me kar diye — banner, status block, buttons, pipeline progress.
# BEHAVIOUR SAME: upload/download/order/caption/settings/pin — kuch
# nahi badla. Sirf dikhawa (text + buttons) badla hai. Buttons pehle
# wale hi kaam karte hain: Start = /batch wala flow, Buy VIP = owner
# se contact (buy_handler jaisa), Help = commands list, Logout =
# /logout jaisa. "Full Account Reset" button NAHI dala — wo session
# delete karta hai, uska Khudka me koi safe equivalent nahi; user
# mange to confirm step ke saath daalenge.
# v98 UNIFIED BATCH (2026-11-18, on v97):
# User: repo (v96, jo upload kiya — v96 se byte-identical, clean, koi
# stealer nahi) me sab mix ho gaya hai — start/batch/public/forward alag
# alag hain. Ab EK hi /batch command sab karega, khudse:
#   /batch -> Channel ID mango (-100 ID / @username / link / message link)
#   -> source khud pehchano: public (username) / private (-100) / folder
#      wala forum group -> forum ho to folder ka naam mango (ya all)
#   -> range mango (100-500 / 100 / all) -> run_batch chale.
# Public = bot fetch + fast file_id path (yehi /public wala kaam hai).
# Private = userbot fetch (/login zaroori). Folder = sirf us topic ke
# messages (reply_to_top_message_id filter, run_batch me only_topic).
# /public, /fbatch, /clone abhi bhi alag se kaam karte hain — unhe toda
# nahi hai, bas /batch ab unka kaam bhi khud kar lega. Upload/download/
# order/caption/settings/pin — kuch nahi badla.
# v99 (2026-11-18, on v98): /ai HATA DIYA — user ne manga.
# /ai handler + _qwen_chat + QWEN env vars + BotCommand menu + COMMANDS_TEXT
# + help 8g + dispatcher exclusion se "ai" — sab hata diya. Ab bot par
# /ai likhne par kuch nahi hoga (koi handler nahi). Koyeb env se
# QWEN_API_KEY bhi hata sakte ho (ab zaroorat nahi). Baaki sab v98 jaisa.
# v100 (2026-11-18, on v99):
# (1) /batch me /public + /clone bhi: folder wale group se /batch karo to
# bot poochhega EXTRACT ya CLONE — extract = batch jaisa (apne chat/dest
# me), clone = naya PRIVATE group banega, folders ke saath (run_clone).
# /public aur /clone likhne par bhi wahi unified /batch flow khulega
# (menu se hata diye, handler alias ke taur par rehte hain).
# (2) /sendall UNIFIED: ek message bhejo (sab channels me) YA pehli
# message ka link bhejo (range mode — phir aakhri link) — dono ek hi
# command me. /sendallrange menu se hata (handler alias rehta hai).
# (3) /makeadmin: pehle se admin wale channels SKIP honge, sirf baaki me
# bot admin banega (bot_admin flag bhi update hoga).
# (4) Fancy text (patch B) + /help me saare updates (patch B).
# v101 (2026-11-18, on v100):
# (1) /public, /clone, /sendallrange HATA DIYE — handler sirf ek chhota
# stub hai jo batata hai kaunsa command use karo (menu se pehle hi hata
# diye the). Ab extraction sirf /batch se, sending sirf /sendall se.
# (2) AUTO-DEST CHANNEL: /batch se kisi CHANNEL (public/private) se
# niklega to is user ke liye ek alag PRIVATE channel banega — ek ID ke
# liye EK hi channel (auto_dest.json me save, backup bhi hota hai, dobara
# nahi banega), bot usme AUTO-ADMIN hoga, batch wahi jayega (source
# jaisi hi sequence/content), aur source me pinned ho to wahan bhi pin
# hoga (pin-copy, dest channel hone se automatic). Folder group / clone
# mode par ye nahi lagta (wahan apna flow hai). /login na ho to auto
# channel nahi banega — batch personal chat me jayega (purana tareeka).
# Settings me chat_id set ho to bhi channel source par auto-dest hi chalega.
# v102 (2026-11-18, on v101): SRC EXTRACTOR 3 jaisa INTERFACE (style +
# flows, behaviour waisa hi):
# (1) /start menu SRC layout: User ka naam, FREE TIER (X/10 Used), Target,
# RAM Allocation Buffer (Turbo Mode, real MULTI_PARTS), "Apna operation
# niche diye gaye buttons se shuru karein", Full Account Reset button
# (confirm ke saath — session + settings + auto-dest record delete).
# (2) Start Forwarding Now -> mode-choice screen (Public / Private /
# Back to Main Menu). Public: login zaroori nahi, seedha channel ID.
# Private: session na ho to "Session Missing!" card. Mode sirf prompt
# badalta hai — unified /batch auto-detect waisa hi hai.
# (3) /setchannel (naya): destination set karo — channel/group ID bhejo
# ya "Save to My Private Chat" button. Settings chat_id hi save hota hai.
# (4) /help + COMMANDS_TEXT + menu me /setchannel.
# (5) "RAM Allocation Buffer" me koi fake number nahi — sirf Turbo Mode
# + asli parts/file; speed ka koi fake dawa nahi.
# v103 (2026-11-18, on v102): AUTO-DEST har source ke liye + stylish.
# (1) /batch dalte hi LINK maanga jata hai (prompt link-first; ID/username
# bhi chalte hain — parser waisa hi).
# (2) CHANNEL source (public/private) -> apna PRIVATE channel (v101).
# (3) GROUP source (public/private, folder ho ya plain) -> apna PRIVATE
# FORUM group (ek ID = ek group), folderwise copy — source jaisi folders
# banengi, files wahi jayengi; plain group ki files General me jayengi.
# (4) Ek ID par EK channel + EK group hi banega (auto_dest.json me do
# slot; v101 flat format channel slot samjha jata hai). Dono me bot
# AUTO-ADMIN hoga. Pin-copy dono me (channel: run_batch, group: run_clone).
# (5) run_clone ko dest_override mila — apna group reuse karta hai, pehle
# se bane folders dobara nahi banata; done text "Extract complete!" jab
# extract mode se chale. CLONE mode waisa hi (har baar naya group).
# (6) Stylish: mode-choice header + dest labels + clone/extract done
# fancy text me.
# v104 (2026-11-18, on v103): LIVE BUGFIX — do crash, dono v103 me:
# (1) /help MESSAGE_TOO_LONG — help_text 4096-char Telegram limit se
# bada ho gaya tha (har version ki NEW UPDATES lines judti gayi), to
# /help har baar fail hota tha. Ab help_handler _send_long_text se
# tukdo me bhejta hai (4000-char chunk, line boundary par).
# (2) NameError: PUBLIC_STATES is not defined — v101 me /public hatate
# waqt uska dict bhi hat gaya tha, par 11 jagah .pop()/in use baki tha:
# mode buttons (Public/Private) + /batch + dispatcher sab crash karte
# the. Dict wapas joda (stub flow dead hai, sirf cleanup ke liye).
# v105 (2026-11-18, on v104): AUDIT + SPEED.
# AUDIT (sab add kia hua check kiya — v94-v104): symtable scan se koi
# undefined name nahi mila (PUBLIC_STATES wala bug v104 me theek hai);
# 27 feature checks pass (pin-copy, /pin, unified batch, /ai hata, auto
# dest channel+group, /setchannel, mode screen, reset, chunked help).
# SPEED (Koyeb Eco ~5 MB/s cap waisa hi — code usse upar nahi ja sakta):
# (1) run_batch pacing DEST par based: 10s PRIVATE_GAP ab sirf tab jab
# dest APNA PERSONAL CHAT ho (DM me bulk bhejne par FloodWait lagta hai).
# Dest channel/group ho (auto-dest ya settings chat_id) to wahan normal
# FAST/SLOW gap (2-3s) — private batch auto-dest par ~3x tez.
# Personal-chat delivery bilkul waisi hi (10s gap, koi risk nahi).
# (2) run_clone + run_fbatch: har media file ke baad ka gap 2s -> 1s
# (userbot sends, FloodWait retry pehle se hai — backstop waisa hi).
# NAHI BADLA (jaan-boojh kar): MULTI_PARTS=3 (v93 safe level; env se 6
# tak badha sakte ho), FAST/SLOW_GAP defaults, transfer path (v88 me
# user ne download+upload maanga tha, instant copy band hai).
# v106 (2026-11-18, on v105): /buy DIRECT.
# /buy dabte hi "Owner se Baat Karo" button dikhega — dabate hi owner
# ka chat khul jayega, aur message pehle se likha hoga (fancy BOLD):
# "Hello brother, I want to buy premium SRC bot" — bas send dabana hai.
# /start menu ka "Buy VIP Premium Plan" button bhi wahi karta hai.
# (t.me/?text= link se text pre-filled aata hai — khud se kuch type
# nahi karna padta; payment manual UPI hi rahega, plan payment ke
# baad activate hoga.)
# v107 (2026-11-18, on v106): RESTART BROADCAST STYLISH.
# Deploy/restart par sab users ko jaane wala chhota message ab fancy
# + sundar hai (heading + "Kya naya hai" fancy bold me, version bhi
# likha hoga). Chhota hi hai (v77 rule — lamba changelog nahi jayega).
# Bullets me latest highlights hain — agle version me yahi line update
# karni hai.
# v108 (2026-11-18, on v107): UNLIMITED RANGE + SECOND LINK WAPAS.
# (1) Range UNLIMITED — BATCH_LIMIT (5000) wala check teeno jagah se
# hata (WAITING_RANGE, direct range-link shortcut, purana /public
# two-link flow). Free-trial limit (10 messages) waisa hi hai — wo
# paid model hai, range cap nahi.
# (2) Dusri LINK wapas — /batch me pehli link (start lock) ke baad
# dusri message link bhejo to uska message ID aakhri ID ban jayega
# (purana first-link/second-link flow). Galat source ki link ho to
# mana kar dega. Clone/group mode me bhi chalegi.
# (3) t.me/c/ 3-part topic link fix — _parse_channel_input pehle
# beech wala number (TOPIC id) start maan leta tha; ab AAKHRI number
# (message id) leta hai. Jaise t.me/c/4384345338/15668/17673 par ab
# start 17673 lock hoga, 15668 nahi.
# v109 (2026-11-18, on v108): DEST PROGRESS CARD.
# (1) Auto-dest (channel/group) me bhi per-file progress card — pehle
# sirf DM me dikhta tha (Preparing -> UPLOADING -> Done), dest me files
# chupchaap aa jati thi. Ab dest me bhi wahi card dikhega: live speed,
# bytes, %, ETA, Message ID — stylish fancy font me.
# (2) Card me batch counts bhi: File X/Y • ✅ ok • ❌ fail (pinned
# status me to tha hi, ab per-file card me bhi dikhega — DM + dest dono).
# (3) run_clone (auto forum group) me dest TOPIC me card: download bhi
# (speed ke saath) + upload bhi, usi folder ke topic me.
# Download DM chat me ab bhi SILENT hai (v90/v91 rule) — sirf DEST me
# dikhta hai. Numbers sab ASLI hain (progress_bar ke real bytes/speed),
# koi fake speed nahi.
# v110 (2026-11-18, on v109): ARROW PROGRESS CARD.
# User ne 20 designs me se ARROW (Design 14) chuna — progress_bar ab
# wahi design dikhayega, DM + dest dono me. Sab kuch BOLD hai (har line
# _fancy() se guzarti hai). Bar: ▶ filled, ▷ khaali (10 blocks).
# Numbers sab asli hain (bytes/speed/ETA/counts) — sirf look badla hai.
# v111 (2026-11-18, on v110): AUTO-DEST RESTORE FIX.
# BUG: restart par dusra group ban jata tha. Root cause — auto_dest.json
# BACKUP to hota tha (_BACKUP_KNOWN me tha, har save par backup channel
# me copy jati thi), par RESTORE ki list (stores) me tha hi nahi! Koyeb
# Eco par redeploy par local files mit jati hain, to mapping gayab ho
# jati thi aur agle batch par naya group ban jata tha (channel ka bhi
# wahi haal tha). Ab restore list me hai — restart ke baad wahi purana
# group/channel reuse hoga, naya nahi banega.
# (2) Group validation me ek retry: get_chat pehli baar transient
# wajah se fail ho to 3s ruk ke dobara try karo — tab bhi fail ho to hi
# mapping hatao aur naya banao. Isse startup ki chhoti gadbad par bhi
# duplicate group nahi banega.
# v112 (2026-11-18, on v111): DEST RULE (user).
# /settings me chat_id set ho to /batch WAHI jayega — auto-dest bilkul
# nahi chalega. Chat_id na ho to group source -> auto group, channel
# source -> auto channel (pehle wala rule). Pehle auto-dest settings
# chat_id ko override kar deta tha (run_batch me dest_override pehle
# chalta tha), isliye settings ID set hone par bhi batch auto group /
# channel me jata tha. Ab handler pehle hi settings ID ko dest bana
# deta hai. Group source + channel dest ho to flat run_batch (folderwise
# channel me nahi chalega); group dest ho to run_clone folderwise.
# Galat chat_id ho to batch shuru hone se pehle saaf error milega.
# Clone mode isse alag hai — wo hamesha naya group banata hai.
# v113 (2026-11-18, on v112): ANIMATED FULL-COVER PROGRESS CARD.
# Style (user ne choice mujh par chhodi — Typewriter + Dot Fill):
# header TYPEWRITER — SRC BOT BY MR V -> VI -> VIL -> VILL -> VILLA ->
# VILLAN, cursor ▌ ke saath; footer me VILLAN ke bagal wale black dots
# BLINK karte hain (● <-> ○, har second); cover lines (top/divider/
# bottom) ke right end par ➤ arrow hai (right face karke); right side
# KHULA hai (koi right border nahi). Frame har edit par agla animation
# frame dikhata hai (time-based), isliye card "move" karta hai. Box ki
# chaudaai body ki sabse lambi line se banti hai, isliye type karte waqt
# box hilta nahi. Sab kuch BOLD (har line _fancy() se). Numbers sab asli
# hain — sirf look badla hai.
# v114 (2026-11-18, on v113): CARD FIXES (user ke live card par).
# (1) Cover lines 2 chhoti: end ➤ arrow text se aage nikal jata tha
# (═ * (_w+2) ki wajah se), ab ═ * _w — arrow text ke right edge par.
# (2) "Kitna nikla / kitna bacha" ab saaf dikhega: per-file card ki File
# line me ⏳ remaining jud gaya (File X/Y • ✅ ok • ⏳ bacha • ❌ fail),
# aur DM wale pinned batch status me "⏳ Bacha: N" ki line jud gayi.
# v115 (2026-11-18, on v114): SMOOTH ANIMATION FIX.
# Blink/typewriter smooth nahi tha — wajah: (1) frame time-based tha
# (int(time.time()) % 6), par card edit sirf har 5s hota tha
# (PROGRESS_EVERY=5), to frame ulta chalta tha (V -> VILLAN -> VILLA...
# kyunki 5s ka gap mod 6 me -1 hota hai) aur blink bhi atak-atak ke
# badalta tha. (2) Ab frame har ASLI edit par ek kadam aage badhta hai
# (_ANIM_TICK counter) — V -> VI -> VIL -> ... hamesha seedha, koi skip
# ya ulta nahi; dots har 2 edit par flip (2s ●, 2s ○ — shant blink).
# (3) PROGRESS_EVERY 5 -> 1s, taaki card har second update ho aur
# animation dikhe (edit FloodWait aaye to safe_edit use skip kar deta
# hai, koi crash nahi). DM + dest dono ko ek hi call me wahi frame.
# v116 (2026-11-18, on v115): SCREENSHOT FIXES (user ke live card par).
# (1) Border wrap: cover lines (╔ + ═×W + ➤) phone par wrap ho jati
# thin — File line lambi hone se W=35 ho gaya tha, border 37 chars ka
# hokar wrap karta tha aur ➤ agle line par gir jata tha (sab idhar-udhar
# dikhta tha). Ab border max 30 ═ (kabhi wrap nahi hoga); header/footer
# bhi isi chaudaai par center honge.
# (2) DM stats: group source (run_clone) me per-file Arrow card sirf
# DEST topic me banta tha — DM me sirf plain status text tha, isliye bot
# chat me File/speed/⏳ bacha nahi dikhta tha. Ab run_clone me bhi DM ka
# per-file card (_dmprog) banta hai — download + upload dono ki progress
# DM + dest dono jagah wahi card dikhayegi (progress_bar ka dest_msg).
# v117 (2026-11-18, on v116): CARD CHHOTA — 5 LINES HATA DI.
# User ke live card par ab bhi bikhra hua lag raha tha (14 lines,
# border wrap + divider/footer/bottom). Hataya: (1) header ke neeche
# wala divider, (2) UPLOADING ke neeche blank line, (3) footer se pehle
# wala divider, (4) footer (VILLAN dots blink — iske saath blink bhi
# gaya; typewriter header ab bhi animate karta hai), (5) bottom border.
# Bacha: top border + header (typewriter) + 7 body lines = 9 lines.
# Right side aur neeche khula hai; border max 30 ═ (v116, no wrap).
# DM stats fix (v116 _dmprog) isme pehle se hai — deploy karne par DM
# me bhi wahi card + stats dikhenge.
# v118 (2026-11-18, on v117): SPEED FIX — card edits upload ko block kar
# rahe the. v115 me PROGRESS_EVERY 5s -> 1s hua (smooth animation ke
# liye) aur v116 me clone me DM card bhi jud gaya — matlab har second
# 2 message edits, aur Pyrogram upload agle chunk se PEHLE in edits ka
# wait karta tha (har edit ~200ms), isliye upload speed gir gayi thi
# (2.5 MB/s, Koyeb cap ~5 MB/s hote hue bhi). Ab beech wale edits
# background task me hote hain (_edit_async, ek message par ek hi edit
# in-flight) — upload kabhi edit ka wait nahi karta. Aakhri edit (100%)
# ab bhi await hota hai, taaki wo "✅ Sent" se pehle pakka lag jaye.
# Animation waisi hi smooth rahegi (1s tick, tick-based frame).
# v119 (2026-11-18, on v118): FOOTER DOTS WAPAS — user ne kaha neeche
# VILLAN wale dots bhi do-do badha do aur bari bari blink karao.
# Footer wapas aaya (v117 me hataya tha): har side 5 dots (3 ki jagah),
# ● ek-ek karke (bari bari) aage-peeche chalta hai — ping-pong
# (bahar -> andar -> bahar, koi jump nahi), dono side mirror me.
# Divider + footer wapas aaye (bottom border nahi) — card 11 lines.
# Typewriter header + smooth animation + speed fix (v118) waise hi hain.
# v120 (2026-11-18, on v119): USER KA PASTED CARD — user ne kaha phirse
# blunder ho gaya, maine thik kar diya, isko hi dekhlo (poora 14-line
# card paste kiya). Wapas aaya: header ke neeche divider, UPLOADING ke
# neeche blank line, footer ke baad bottom border. Border 24 ═ (user ke
# paste jaisi — 26 chars, phone par kabhi wrap nahi hogi). Footer dots
# 5-5 dono side + ping-pong blink (v119) waise hi. Typewriter header,
# smooth animation, speed fix (v118), DM card (v116) waise hi hain.
# v121 (2026-11-18, on v120): SPINNER HEADER — user ne kaha typing
# wala VILLAN animation change karke kuch aur kar do, apne hisab se.
# Typewriter (V -> VI -> ... -> VILLAN) hata diya; ab header me VILLAN
# ke pehle ek ghumta hua spinner hai (◐ -> ◑ -> ◒ -> ◓, har edit par
# ek kadam). Header ki lambai har frame me same rehti hai (spinner sirf
# glyph badalta hai), isliye card hilta nahi. Footer dots (5-5, ping-pong),
# 14-line card, border 24, speed fix (v118), DM card (v116) waise hi.
# v122 (2026-11-19, on v121): FAILING BATCH FIX — user ke log me msg
# 16-68 sab NO MEDIA/TEXT se fail ho rahe the, aur beech me EditMessage
# FloodWait (36s/60s/33s) aa raha tha. Wajah: inline path me har file par
# fetch se PEHLE hi DM + dest me "Preparing…" card banta tha (2 send +
# 2 delete har file par) — chahe file khaali hi kyun na ho. Khaali file
# par wo card bekaar rehta tha aur API call ki bheed se rate limit ka
# risk badhta tha. Ab fetch PEHLE hota hai; card sirf tab banta hai jab
# file asli ho (neeche "HAR FILE ke liye NAYA progress message" wala
# block). Fail hone wali file par ab sirf status update hota hai (3s
# throttle waise hi). NO MEDIA/TEXT khud code bug nahi hai — wo messages
# source me hi khaali/deleted hain.
# v123 (2026-11-19, on v122): (1) /batch HATA DIYA — batch ab sirf
# Start Forwarding se niklega (/start -> "Start Forwarding Now" button
# -> Public/Private mode -> link). /batch likhne par stub batayega.
# BotCommand menu se "batch" hata, COMMANDS_TEXT + /help + saare
# "/batch likho" wale messages Start Forwarding ki taraf badle.
# (2) DEST CHOICE — batch jab pehle se bane auto channel/group par
# jane wala ho to POOCHHEGA: "Purana wala" ya "Naya banao" (naya source
# ke naam se banega). Settings chat_id set ho to sawal nahi (v112 rule).
# Clone mode me sawal nahi (clone hamesha naya group banata hai).
# Choice WAITING_DEST_CHOICE state me save hoti hai; button dabane par
# _resume_dest_choice batch wahi se shuru karta hai.
# v124 (2026-11-19, on v123): /check DIAGNOSTIC — user 5968218636 ke
# batch me msg 6-369 sab NO MEDIA/TEXT se fail ho rahe the, jabki user
# kehta hai unme video hai. Bot ko message MIL raha hai par usme na
# media dikhta hai na text. /check <message link> ek message fetch karke
# batayega: source ka naam/type, message khaali hai ya nahi, service
# message hai ya nahi, media type, text/caption hai ya nahi, aur batch
# isko lega ya skip karega. Isse pata chalega bot galat chat padh raha
# hai ya message hi content-less aa raha hai. Saath me run_batch ab
# shuru hote hi log me source ka naam/ID/type likhega.
# v125: /check raw media type diagnostic. MessageMediaUnsupported ka
# matlab sirf itna hai ki current Pyrogram parser is media type ko support
# nahi karta; isse Stars/paid lock infer nahi karna chahiye.
# v126 (2026-11-20, on v125): /check chalane ki zaroorat nahi — batch
# khud pehli NO MEDIA/TEXT fail par raw media type log me likhega
# ([RAW-MEDIA] msg X: raw media type = ...). User ne bataya video
# Telegram me CHALTA hai par bot ko nahi dikhta, PDF nikal jata hai.
# Iska matlab video ka media type hi alag hai; ab log se hi pata
# chalega wo kya hai — paid/locked hai ya kuch aur.
# v127 (2026-11-24, on v126): /groups — user ne manga: ID par jitne
# copyright group hain wo dikhao, 1 click se sabse exit ho jaye.
# Telegram me koi 'copyright' label nahi hota, isliye /groups ID ke
# saare groups/supergroups/channels list karta hai (userbot ke
# get_dialogs se) aur 'Sabse Exit Karo' button deta hai — doosri
# baar confirm karne par userbot ek-ek karke leave_chat karta hai
# (1s gap, FloodWait par retry). Bot ke apne log group, backup
# channel aur auto-dest (Saved) ko list se bahar rakha gaya hai;
# jin groups ka user creator hai wo leave nahi hote (fail me
# report hote hain).
# v128 (2026-11-24, on v127): user ne saaf kiya — SIRF wahi group
# hatana hai jipr copyright aaya hai. Telegram jab copyright action
# leta hai to restriction_reason me reason 'copyright' aata hai
# (Pyrogram: Chat.restrictions, Restriction.reason). /groups ab
# copyright wale alag section me dikhata hai aur 'Copyright wale
# chhodo' button sirf unhe chhodta hai; 'Sabhi chhodo' bhi hai.
# Khud ke banaye hue (is_creator) chats ko list se bahar rakha
# gaya hai (leave nahi ho sakte). Imaandaar limit: sirf wahi
# group copyright dikhega jis par Telegram ne asal me restriction
# lagayi ho; warning aayi ho par restriction na lagi ho to wo
# 'Baaki' me aayega. /removecopyright command bhi hai — wahi
# copyright filter, par sirf copyright wale dikhata hai aur sirf
# unhe chhodne ka button deta hai; /groups poori list deta hai.
# v129 (2026-11-24, on v128): user ne /groups HATA diya — sirf
# /removecopyright rahega. Uska kaam: pehle bataye ID par kitne
# channel aur kitne group par copyright aaya hai (count + list),
# phir 1 click me saare copyright wale channel/group se remove
# ho jayein. Isliye handler sirf copyright wale collect karta hai,
# count channel/group alag-alag dikhata hai, aur callbacks sirf
# rc_leave/rc_confirm/rc_cancel hain (groups_ routing hata diya).
# v131 (2026-12-02): RAW TEXT/EMOJI EXTRACTION FIX. Pyrogram se text/caption
# na mile to Raw API ka original message.message + entities check hota hai.
# Raw custom-emoji entities raw SendMessage se forward hoti hain. Unsupported
# media type ko Stars/paid lock assume nahi kiya jata; media unavailable ho to
# sirf recovered text/caption send hota hai. Baaki bot behaviour preserve.
# v132 (2026-12-04): SAME-TO-SAME MIRROR FIX + CARD STYLE.
# (1) Folder pehchan Kurigram ke message_thread_id se (upar _clone_topic_key
# dekho) — group ke saare folders same naam se banege aur har folder ki
# videos usi folder me jayengi; group ho to group, channel ho to channel
# (auto-dest/clone pehle jaisa). run_batch ke folder filter (3 jagah) bhi
# ab wahi key use karte hain, taaki folder wale batch me fresh posts
# galti se skip na hon.
# (2) Progress card: VILLAN ke dono side ghumta gol (spinner), dayein
# wala mirror phase me — stylish symmetric header.
# v133 (2026-12-04): SILENT-HANG FIX — /batch (Start Forwarding) ke
# pehle step me folder list nikalne wala call ab try/except me hai;
# pehle us par error aane se bot bina reply ke atak jata tha.
# v134 (2026-12-04): (1) GROUP->CHANNEL BUG FIX — Kurigram ka ChatType
# plain Enum hai, string nahi; type == "supergroup" compare hamesha
# False aata tha, isliye GROUP source ko bhi bot channel samajh kar
# CHANNEL bana deta tha aur folderwise ki jagah sab flat mix ho jata
# tha. Ab _chat_type_str() (.value) se sahi pehchan hoti hai.
# (2) DEST-KIND SAWAL — batch me dest banane se PEHLE bot poochhega:
# Group banau (folderwise) ya Channel (flat)? Buttons ya group/channel
# text se jawab. Settings me chat ID set ho to sawal nahi (dest wahi
# fix hai); clone mode me dest hamesha group, wahan bhi sawal nahi.
# v135 (2026-12-04): CLONE PIPELINE — pehle run_clone poori history
# pehle padhta tha, phir copy shuru hoti thi (bade group me bahut
# wait). Ab 100-100 IDs ke windows chalte hain: pehla window milte hi
# copy shuru, agla window peeche prefetch hota rehta hai. Har folder
# ke andar order oldest-first hi rehta hai (windows badhte ID par,
# bucket ID-sort). Deleted/empty IDs skipped hain, failed nahi.
# Window 3 try ke baad bhi fail ho to _lost me note hokar aakhir me
# report hota hai — koi video chup-chaap skip nahi hota.
# v136 (2026-12-04): SKIP-FOLDER BUTTON — clone/extract chalte time
# ek alag control message par "⏭️ Skip current folder" button aata
# hai; dabane par chal raha folder wahi ruk jata hai (uske bache hue
# messages Skipped gine jate hain, Failed nahi) aur agla folder shuru
# ho jata hai. Control message par current folder ka naam bhi dikhta
# hai; run khatam hone par control message delete ho jata hai.
# v137 (2026-12-04): DM DUPLICATE CARD BAND — clone/extract me ab
# per-file progress card SIRF destination topic me chalega; bot ke
# DM me wahi card dobara nahi banega (user: "2 jagah 1 chiz chalane
# se koi fayda nahi"). DM me sirf main status message (folder/pipeline
# summary) rahega. Direct upload wala hissa (download -> raw send to
# topic) bilkul nahi chhua gaya.
# v138 (2026-12-04): TEEN CHANGES (user ki demand par):
# (1) DIRECT PEHLE — clone/extract me media ab pehle file_id se
# server-side direct jayega (na download, na upload); fail ho
# (protected source/reference expire) to purana download+upload
# rasta apne aap chalega. too_big bhi pehle direct try karega.
# (2) DEST CARD FIX — folder wala progress card pehle ek hi try par
# tha, fail ho to chup-chaap gayab (isiliye folder me status bar
# dikhta hi nahi tha). Ab _make_dest_card fallback chain (raw
# InputReplyToMessage -> reply -> plain) se card pakka banega aur
# har file ke baad ✅ edit bhi hoga.
# (3) DM CLEAN — clone ke per-file "Downloading/Uploading" status
# edits bot ke DM se hata diye; DM me sirf folder/pipeline summary.
# v139 (2026-12-11): AUDIT FIXES — requirements version-pin (alag file),
# LOG_GROUP_ID ka hardcoded default hata (env na ho to duplicate copy
# band), JSON save atomic + .bak recovery (corrupt par data chupchaap
# khaali nahi hoga), sessions.json encrypted save (BOT_TOKEN se key;
# purani plain file apne aap migrate hogi, backup channel me bhi
# encrypted jayegi), startup par env check (saaf error), too_big file
# ka file_id info me rakha taaki 2GB+ par direct/transfer sach me try
# ho (pehle file_id hi gayab tha, direct kabhi chalta hi nahi tha),
# duplicate-copy record (same src->dest dobara chalane par pehle se
# copy hue ID skip; DEDUP_COPIES=0 se band), progress card default
# 1s -> 3s (edit FloodWait kam), pipeline ka ek bug fix (agli file
# dusre folder ki ho to current file bhi skip ho jati thi), aur
# startup banner ki contradictory purani lines saaf.
# v140 (2026-12-11): PUBLIC FAST WAPAS — public channel slow ho gaya
# tha, teen wajah mili aur teeno fix:
# (1) Public channel ka -100 ID ya t.me/c link do to bot use PRIVATE
#     samajhta tha (is_public sirf username string par True tha) —
#     har file download+upload hoti thi aur personal dest par 10s
#     private gap bhi lagta tha. Ab chat ka username dekh kar public
#     khud pehchanta hai, bot seedha file_id direct copy karega.
# (2) Public instant copy par bhi har file ke liye 2 progress card
#     bante-mitte the (DM + dest, 4 API call/file) — public fast me
#     ab per-file card band, sirf pinned status card chalega.
# (3) Public direct copy ke baad 2s FAST_GAP lagta tha — ab
#     PUBLIC_GAP default 0.5s hai (env se badal sakte ho; FloodWait
#     aaye to PUBLIC_GAP=1 kar dena).
# v141 (2026-12-12): BATCH Atakne ka FIX — live log me 49 second me
# 2382 baar media connection connect/disconnect ho raha tha (DC5),
# batch wahi atak gaya aur ek message fetch bhi fail hua. Wajah:
# ek saath kai media session/part chal rahe the, connection reset
# par har part alag session evict/bana raha tha, aur Kurigram har
# invoke ko andar 10 baar retry karke connection restart karta tha
# — reset ka toofaan ban gaya. Fix: (1) connection log ka shor band,
# (2) MULTI_PARTS default 3->2 aur env se 1 bhi chalega (pehle floor
# 3 tha, kam kar hi nahi sakte the), UPLOAD_WORKERS default 3->2,
# (3) media session banana lock se — ek saath kai session nahi
# banenge, (4) ek time par sirf EK multi-download (prefetch aur
# fallback ek saath GetFile nahi marenge), (5) GetFile/SaveBigFilePart
# invoke retries 10->2, hamara apna retry upar hai hi, (6) reset
# aate hi us file ke bache parts ek-ek karke (wave=1) aayenge.
# v142 (2026-12-12): user ne kal wale suggestion update karne ko
# kaha. Is version me: (1) PUBLIC 100-FILE BATCH COPY — public batch
# me poora 100 ka chunk ek hi forward call (hide_sender_name, matlab
# forward tag nahi, caption same) se jayega, jab caption/rename/
# watermark setting na ho, pin-copy na ho, log-group copy na ho aur
# chunk ke saare message maujud hon. Kuch bhi alag ho ya call fail
# ho to purana ek-ek wala rasta hi chalega — file miss nahi hogi.
# (2) SMART GAP — FloodWait aaye to public gap khud badhega, sahi
# chale to dheere-dheere ghatega. (3) FAILED LIST — batch ke baad
# fail hue IDs ki .txt file user ko milegi. (4) /pause aur /unpause
# — chal raha batch/clone file ke beech me rukega, /unpause se wahi
# se chalega. Live auto-copy, premium auto-activate aur SQLite is
# version me NAHI hain — unke liye user ka faisla/payment detail
# chahiye, bina uske aadha kaam nahi dala.
# v143 (2026-12-12): v142 ki kamiya fix — (1) 100-file copy aadhi
# jaye to jo ja chuki hain wo dedup-mark, duplicate nahi hongi;
# pinned file aur log-group copy ke saath bhi chunk copy chalegi
# (pin + log copy chunk ke baad ek-ek call me). Caption/rename/
# watermark setting par ab bhi ek-ek wala rasta (forward se caption
# badal hi nahi sakta). (2) Smart gap ab per-user hai aur private
# batch ke gap me bhi judta hai. (3) /pause organize/arrange/fbatch
# par bhi, aur pause restart ke baad bhi yaad rahega (file me save).
# (4) Failed list clone ki bhi milegi. (5) Update broadcast default
# OFF (chahiye to UPDATE_BROADCAST=1). (6) Backup restore: local
# file corrupt ho to backup channel se wapas aayegi (pehle sirf
# missing file aati thi).
# v144 (2026-12-12): v143 ke chhote bug fix — (1) smart gap ab
# ek-ek file wale raste par bhi: file me bahut der lagi (andar
# FloodWait wait hua hoga) to gap badhega; clone me bhi smart gap
# lagega. (2) /pause sendall/mkchannels par bhi; pause me background
# download bhi rukega. (3) Failed list organize/arrange/fbatch ki
# bhi. (4) Chunk copy ab 25-25 ke hisso me jayegi (connection toote
# to duplicate ka risk sirf us chhote hisse tak) aur service message
# (pin/join wale) chunk ko nahi girayenge — wo skip, baki copy.
# v145 (2026-12-12): live log me bug mila — Kurigram me
# GetForumTopics channels me nahi, messages me hai, aur param ka
# naam channel nahi peer hai. Isi liye folder/topic list fail ho
# rahi thi ("topics list fail"). Dono jagah theek kiya.
# v146 (2026-12-12): /cancel turant kaam karega. Pehle cancel sirf
# flag set karta tha aur batch badi file ke download/upload ke
# khatam hone tak atka rehta tha; resume bhi "batch chal raha hai"
# bolkar ruk jata tha. Ab batch ka task yaad rakha jata hai,
# /cancel use turant rokta hai, aur resume purane ruke hue batch
# ka intezaar karke khud saaf kar deta hai.
# v147 (2026-12-12): speed wapas v140 jaisi — MULTI_PARTS aur
# UPLOAD_WORKERS default 2 se 3. MULTI_PARTS ka floor 2 hai, taaki
# purana env MULTI_PARTS=1 speed ko 2.5 MB/s par na rok de; poori
# speed ke liye env me MULTI_PARTS=3 set karo ya env hata do.
# v167 (2026-12-18): user — "SAB KRKE FRESH VIRSON DO / AV JO JO
# BATAYA WO CHAIYE": (1) SARA TEXT BOLD premium look — bot ka har
# message (menu/welcome/help/error/progress card/caption) bold;
# (2) log-group copy purane jaisi pakki — har file user ke naam
# wale folder me alag se bhi jayegi, clone/folder copy me bhi
# (pehle clone me log copy thi hi nahi). Slim 14 commands waisa
# hi, hataye hue commands wapas NAHI aaye.
# v168 (2026-12-18 raat): user — redeploy ke baad login + premium
# ud gaya, pehle nahi udta tha; dono ka data backup group me file
# ke roop me save rehta tha. Root cause: restore sirf SESSION_STRING
# wale owner userbot se hota tha, wo session 2026-12-17 ko mar gaya,
# isliye backup files group me padi rahi par restore kabhi hua nahi.
# Fix: (1) owner /login kare to uske apne account se backup group
# se restore (local real data overwrite kabhi nahi; fresh container
# me pehle login wala data merge se bachta hai); (2) restore pending
# ho to khaali local file backup ko overwrite nahi karegi;
# (3) login/premium change par backup upload ka wait hoga;
# (4) backup file search se milegi (busy group me history 100 se
# bahar ja sakti thi). Baaki sab v167 jaisa.
# v187 STALL FIX (2026-12-21 log: 7 file ke parts ek saath stall):
# asyncio.gather pehle part ke fail hote hi bahar aa jata tha, baaki
# part tasks peeche orphan chalti rehti thi — har agli file unke upar
# aur parts jodti gayi, sessions jam, sab 30s timeout. Ab fail/cancel
# par saare part tasks cancel karke unka rukna confirm hota hai, phir
# hi agli file shuru hogi. Timeout retry usi jam session ki jagah
# dusre pool session se hoga. Upload workers par bhi wahi safai.
# v188 LOG COPY FIX: lecture log group me nahi ja rahe the. Topic
# send fail hone par General fallback nahi tha (fast path + batch),
# ab topic fail = General me copy pakki try hogi. LOG_GROUP_ID env
# link/quote wale format me bhi chalega. Startup par log group
# check hoga — env na ho ya bot admin/member na ho to owner ko
# bot DM me saaf warning jayegi, chup-chaap band nahi rahega.
# v189 PAUSE DIKHANA: batch pause me atka tha par card par WORKING
# dikh raha tha, user ko laga bot band ho gaya. Ab pause ho to card
# par bada PAUSED + /unpause wala note dikhega, log me bhi line
# aayegi. v188 log-copy fix bhi isme shamil hai.
# v190 UPLOAD HANG FIX: 1.9GB file ka upload 2 ghante chup-chaap
# atka raha — upload part par timeout hi nahi tha. Ab har part
# 60s timeout, atke to dusre session se retry, aur upload
# progress har ~20s log me dikhega. v189 PAUSED + v188 log fix
# bhi isme shamil hain.
# v191 DOWNLOAD SPEED: upload 8+ MB/s ja raha tha par download
# 2 MB/s par atka tha — Koyeb cap nahi, code me download parts
# v191 increased the default to 6 parts and 6 sessions. Repeated
# 30-second GetFile stalls on Koyeb showed that was too aggressive;
# v195 caps it at 3 to keep the transfer stable.
# v192 TEEN CHANGE (user approved, ek-ek env se band ho sakte hain):
# (1) CACHE: ek baar gayi file ka bot file_id cache_index.json me —
#     wahi source file dobara maangi jaye to download skip, cache
#     se turant. Cache chat = LOG_GROUP (log copy wahi jaati hai),
#     warna CACHE_CHAT_ID env; dono na hon to cache band.
# (2) RATE LIMITER: bot ke send/edit/copy calls ke beech chhota
#     gap (RATE_GAP_MS, default 75ms; download/upload parts par
#     NAHI) + FloodWait par random extra padding.
# (3) JOB HISAAB: batch/clone har file ka state job_states.json
#     me (pending/downloading/uploading/copied/failed/skipped);
#     resume par copied file dobara nahi jayegi.
# v193: per-user settings (caption/thumbnail) + verification +
# 8 parts option + worker bot + parallel files option.
# v194: streaming transfer (default ON) + chat watch + UPI QR payment.
VERSION = "v204"  # fast download + anti-FloodWait + Koyeb Free RAM/CPU tuning
_BOT_START_TIME = time.time()  # v177: /stats uptime ke liye
ORDER_RETRY_ATTEMPTS = 3  # v174: fail file wahi ruk kar kul itni baar try hogi
# v91: user ne kaha "waisa hi krdo" — matlab chat me Downloading ID kabhi
# nahi aana chahiye, jaise v51 se pehle tha. v90 ne pehli file ka prefetch
# download silent kiya tha, par prefetch fail hone par upload_one ka
# fallback download abhi bhi prog_msg par Downloading ID dikhata tha.
# v91 me fallback download bhi silent hai (prog_msg=None), upload ki
# progress abhi bhi prog_msg par UPLOADING ke roop me dikhegi. Download
# sirf LOG me dikhega, chat me kabhi nahi.
# v90 FIX (user: direct upload wapas, v1 se audit karke): v41-v89 tak audit
# me personal delivery hamesha topic copy se PEHLE thi — upload order kabhi
# toota hi nahi. Chat me DOWNLOAD dikhne ki wajah v51 ka first-file fix tha
# (pehli file ka download prog_msg par dikhane laga) + v87 ka transfer-skip.
# Isliye v90 me pehli file ka download bhi background jaisa silent hai:
# chat me sirf Preparing... phir UPLOADING dikhega, jaise video me hai.
# Download abhi bhi hota hai (protected ke liye zaroori hai), par uski
# progress sirf LOG me rahegi, chat me nahi. Speed ka farak nahi, sirf
# dikhne ka farak hai — download+upload ka time wahi lagega.
# v89 BUILD NOTE: v54 ko base banakar usme ab tak ke saare features merge
# kiye gaye hain (v55-v88 chain: mkchannels/sendall/clone/premium/free/ai/
# watchdog/DP-fix/direct-upload). v88 file ko base nahi banaya gaya, v54 par
# cumulative patch lagaya gaya hai — isliye code v88 jaisa hi nikla, kyunki
# v88 bhi isi chain se bana hai. Farak sirf version aur ye note hai.

# --- CONFIGURATION (Koyeb Environment Variables) ---
# v171: .env file se env load (panel hosting ke liye)
try:
    with open(".env") as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _v = _line.split("=", 1)
                os.environ.setdefault(_k.strip(), _v.strip())
except FileNotFoundError:
    pass

# v172: galat env value par saaf message ke saath ruko, space strip karo
def _env_int(name, default):
    raw = os.environ.get(name)
    if raw is None or str(raw).strip() == "":
        return int(default)
    try:
        return int(str(raw).strip())
    except ValueError:
        print(f"❌ START NAHI HOGA — env {name} ki value galat hai: {raw!r} "
              "(sirf number hona chahiye). Sahi karke redeploy karo.", flush=True)
        raise SystemExit(1)


def _env_float(name, default):
    raw = os.environ.get(name)
    if raw is None or str(raw).strip() == "":
        return float(default)
    try:
        return float(str(raw).strip())
    except ValueError:
        print(f"❌ START NAHI HOGA — env {name} ki value galat hai: {raw!r} "
              "(sirf number hona chahiye). Sahi karke redeploy karo.", flush=True)
        raise SystemExit(1)


API_ID = _env_int("API_ID", 0)
API_HASH = os.environ.get("API_HASH", "").strip()
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
SESSION_STRING = os.environ.get("SESSION_STRING", "").strip()
PORT = _env_int("PORT", 8000)  # v172

# (Sequential mode me istemal nahi hota; rakha hai taaki purana env var tootey nahi)
PARALLEL_TASKS = max(1, _env_int("PARALLEL_TASKS", 3))  # v172
_TASK_SEM = asyncio.Semaphore(PARALLEL_TASKS)  # v172: ek saath batch/clone limit
# Progress card kitne second me update ho (v139: 1 -> 3 — har second
# edit se Telegram edit-FloodWait lagta tha aur card atak jata tha.
# Animation thoda slow chalega, par card zinda rahega. Env se badal
# sakte ho: PROGRESS_EVERY=1 purana behaviour dega.)
PROGRESS_EVERY = _env_float("PROGRESS_EVERY", 10)  # v200 safe normal: card edit 10s me  # v172  # v165: atak-atak band
# v115: animation tick — har ASLI progress edit par +1. Frame isi se
# chalta hai (time se nahi), isliye typewriter/blink hamesha aage badhta
# hai, kabhi skip ya ulta nahi.
_ANIM_TICK = [0]
# /login command sirf is Telegram user ID ke liye (0 = sab ke liye khula).
# Apni ID @userinfobot se le sakte ho. Bot public hai to set karna behtar hai.
OWNER_ID = _env_int("OWNER_ID", 0)  # v172
# Owner ka username (contact/buy ke liye dikhega)
OWNER_USERNAME = os.environ.get("OWNER_USERNAME", "@THE_OG_VILLAN").strip()
# Per-user sessions, allowlist aur paid subscriptions ki files
# DATA_DIR par rakho taaki Koyeb Volume lage to redeploy par na udein.
# (Volume: Koyeb dashboard -> Volumes -> Create, mount path /data,
#  phir env var DATA_DIR=/data set karo. Bina volume ke "." = ephemeral.)
DATA_DIR = os.environ.get("DATA_DIR", ".")
os.makedirs(DATA_DIR, exist_ok=True)
SESSIONS_FILE = os.environ.get("SESSIONS_FILE", os.path.join(DATA_DIR, "sessions.json"))
ALLOWED_FILE = os.environ.get("ALLOWED_FILE", os.path.join(DATA_DIR, "allowed_users.json"))
SUBS_FILE = os.environ.get("SUBS_FILE", os.path.join(DATA_DIR, "subscriptions.json"))
# Log group: har user ke naam ka folder (forum topic) yahi banega,
# aur nikali hui files yahan bhi jayengi (personal ke saath-saath)
def _log_group_id_from_env(_v):
    # v172: hardcoded log group hata diya — env na ho to log copy BAND.
    # (Pehle default ID par har file copy hoti thi; repo koi aur deploy
    # kare to uske users ki files bhi wahi jati — privacy dikkat thi.)
    if _v is None or str(_v).strip() == "":
        return None
    _t = str(_v).strip().strip('"').strip("'")
    # v188: t.me/c/<id>/... link dala ho to wahi se -100 wala ID nikalo
    if "t.me/c/" in _t:
        _part = _t.split("t.me/c/", 1)[1].split("/")[0].strip()
        if _part.isdigit():
            return int("-100" + _part)
    try:
        return int(_t) or None
    except ValueError:
        print(f"❌ START NAHI HOGA — env LOG_GROUP_ID ki value galat hai: {_v!r} "
              "(sirf number hona chahiye).", flush=True)
        raise SystemExit(1)


LOG_GROUP_ID = _log_group_id_from_env(os.environ.get("LOG_GROUP_ID"))
# v35: Force-join updates channel (@username ya -100... ID). Khali = force join OFF.
UPDATES_CHANNEL = os.environ.get("UPDATES_CHANNEL", "").strip()
# v35: /start welcome photo ka URL ya Telegram file_id. Khali = bina photo ke welcome.
START_IMAGE = os.environ.get("START_IMAGE", "").strip()
TOPICS_FILE = os.environ.get("TOPICS_FILE", os.path.join(DATA_DIR, "user_topics.json"))
BATCH_RESUME_FILE = os.path.join(DATA_DIR, "batch_resume.json")
CLONE_RESUME_FILE = os.path.join(DATA_DIR, "clone_resume.json")  # v173: clone auto-resume
CHANNELS_FILE = os.path.join(DATA_DIR, "channels.json")
# v103 AUTO-DEST: ek user ID -> do slot: channel + group (ek-ek hi banega).
AUTO_DEST_FILE = os.path.join(DATA_DIR, "auto_dest.json")
DEST_TOPICS_FILE = os.path.join(DATA_DIR, "dest_topics.json")  # v180: bot-admin dest folders reuse
# v72 /free: ek ID par sirf ek baar, 10 messages ka trial.
FREE_FILE = os.path.join(DATA_DIR, "free_used.json")
# v139: duplicate-copy record — same user+source+dest par pehle se copy
# hue message ID dobara copy nahi honge. Band karna ho to env
# DEDUP_COPIES=0 set karo (jaise dest se files delete karke dobara
# copy karni hon).
COPIED_FILE = os.path.join(DATA_DIR, "copied_ids.json")
DEDUP_COPIES = os.environ.get("DEDUP_COPIES", "1").strip() not in ("0", "false", "False", "")
# v192: cache / rate limiter / job hisaab ke switch (0 = purana behaviour)
def _env_on192(name):
    return os.environ.get(name, "1").strip() not in ("0", "false", "False", "")
CACHE_ENABLED = _env_on192("CACHE_ENABLED")
RATE_LIMITER = _env_on192("RATE_LIMITER")
JOB_STATES = _env_on192("JOB_STATES")
RATE_GAP_MS = max(0, min(2000, _env_int("RATE_GAP_MS", 350)))  # v204 balanced anti-flood gap
CACHE_FILE = os.path.join(DATA_DIR, "cache_index.json")
JOB_FILE = os.path.join(DATA_DIR, "job_states.json")
# Cache chat: LOG_GROUP pehle (log copy wahi jaati hai, alag copy
# nahi bhejni padegi); log group na ho to CACHE_CHAT_ID env.
CACHE_CHAT_ID = LOG_GROUP_ID or _log_group_id_from_env(
    os.environ.get("CACHE_CHAT_ID"))
# v193 switches: VERIFY_COPIES default ON (0 = band),
# PARALLEL_FILES default 1 = purana behaviour (2/3 = utni files
# ke download ek saath, delivery order sequential hi rahega),
# WORKER_BOT_TOKEN optional dusra bot (value kabhi log nahi hogi).
VERIFY_COPIES = _env_on192("VERIFY_COPIES")
PARALLEL_FILES = max(1, min(3, _env_int("PARALLEL_FILES", 1)))
WORKER_BOT_TOKEN = os.environ.get("WORKER_BOT_TOKEN", "").strip()
# v194 switches: STREAMING default ON (0 = purana download-phir-upload),
# WATCH_POLL_SEC watch chakkar ka gap, UPI payment env se (code me
# UPI ID/QR kabhi nahi, log me bhi nahi chhapta).
STREAMING = _env_on192("STREAMING")
# v204: private sources par bhi cached-session multi-DL + streaming ON
# (classic single-connection har file par ExportAuthorization FloodWait
# deta tha aur speed 1-2 MB/s tak gir jati thi). Band karna ho to env = 0.
PRIVATE_MULTI_DL = _env_on192("PRIVATE_MULTI_DL")
PRIVATE_STREAMING = _env_on192("PRIVATE_STREAMING")
# v204: per-file "Preparing..." card delete+recreate har file par 4-5
# extra API calls karta tha (FloodWait ka bada reason), jabki live card
# edit waise hi band hai. Default OFF; chahiye to PER_FILE_CARD=1.
PER_FILE_CARD = os.environ.get("PER_FILE_CARD", "0").strip() not in ("0", "false", "False", "")
# v204: Koyeb Free (512MB RAM / 0.1 vCPU) par 16 threads/client bhaari
# padte hain; 4 update workers kaafi hain (transfers alag sessions se hote hain).
CLIENT_WORKERS = max(2, min(16, _env_int("CLIENT_WORKERS", 4)))
# v204: part timeout (Koyeb Free CPU/network jitter par false timeout kam)
DL_PART_TIMEOUT = max(20, min(120, _env_int("DL_PART_TIMEOUT", 45)))
# v204: single FloodWait wait-and-retry cap (seconds)
FLOOD_WAIT_CAP = max(60, min(7200, _env_int("FLOOD_WAIT_CAP", 900)))
WATCH_POLL_SEC = max(20, min(3600, _env_int("WATCH_POLL_SEC", 60)))
WATCH_FILE = os.path.join(DATA_DIR, "watch.json")
PAY_FILE = os.path.join(DATA_DIR, "payments.json")
UPI_ID = os.environ.get("UPI_ID", "").strip()
UPI_QR_FILE_ID = os.environ.get("UPI_QR_FILE_ID", "").strip()
UPI_QR_URL = os.environ.get("UPI_QR_URL", "").strip()
PREMIUM_PRICE = max(1, _env_int("PREMIUM_PRICE", 79))
PREMIUM_DAYS = max(1, _env_int("PREMIUM_DAYS", 30))
FREE_LIMIT = 10
# v72: Ek batch me max 5000 posts tha (user ne 5000 bola tha).
# v108: range UNLIMITED kar diya — ye constant ab use nahi hota, sirf
# record ke liye pada hai (free-trial limit alag hai, wo waisa hi hai).
BATCH_LIMIT = 5000
# v40 SPEED: file delivery pacing. Fast path (file_id/copy, instant) ke baad
# chhota gap, slow path (download+upload) ke baad bada gap. Dono env se
# badal sakte hain. Bada gap = zyada safety, chhota = zyada speed.
FAST_GAP = _env_float("FAST_GAP", 2)  # v172
SLOW_GAP = _env_float("SLOW_GAP", 3)  # v172
# v50 PRIVATE GAP: sirf private channel batch me 10s countdown gap.
# Public (/public) par ye nahi lagta, wahan FAST/SLOW hi rehta hai.
PRIVATE_GAP = _env_float("PRIVATE_GAP", 4)  # v172  # v152: 10->4, smart gap FloodWait sambhal lega
# v140: public direct (instant) copy ke beech ka gap. Pehle FAST_GAP
# (2s) lagta tha, isliye instant copy bhi slow lagti thi.
PUBLIC_GAP = _env_float("PUBLIC_GAP", 0.5)  # v172
# v40 SPEED: metadata ek hi get_messages call me itne messages ka aata hai
# (pehle har message ke liye alag call thi — 100 files par 100 requests).
# Max 200 (Telegram limit).
FETCH_CHUNK = max(1, min(200, _env_int("FETCH_CHUNK", 100)))  # v172

# --- BACKUP: redeploy par data bachao (FREE tareeka, Koyeb Eco par bhi) ---
# Koyeb Volume sirf paid Standard instance par lagta hai. Agar tum free Eco
# par ho to ye karo: ek PRIVATE channel banao, bot ko usme admin banao,
# uska ID Koyeb env me BACKUP_CHAT_ID me daalo. Har JSON save ke baad bot
# uski copy channel me bhej dega; redeploy ke baad jo file local nahi
# milegi, wo channel se wapas aa jayegi. DATA_DIR/volume wala tareeka bhi
# saath me chalta rahega — dono me se jo mile, wahi use hoga.
# NOTE: sessions.json me users ke login session strings hote hain, isliye
# backup channel HAMESHA private rakho — sirf tum (owner) usme raho.
try:
    _raw_backup = os.environ.get("BACKUP_CHAT_ID", "").strip()
    BACKUP_CHAT_ID = int(_raw_backup) if _raw_backup else None
except ValueError:
    BACKUP_CHAT_ID = None
_BACKUP_KNOWN = ("sessions.json", "allowed_users.json", "subscriptions.json",
                  "user_settings.json", "user_topics.json", "channels.json", "free_used.json",
                  "auto_dest.json", "dest_topics.json", "copied_ids.json", "batch_resume.json", "clone_resume.json",  # v173/v180
                  "paused_users.json", "cache_index.json", "job_states.json",  # v192
                  "watch.json", "payments.json")  # v194
_BACKUP_MSG_IDS = {}  # filename -> aakhri backup message id (delete-and-replace)
# v168: redeploy ke baad fresh container me local files khaali/missing
# hoti hain. Jab tak backup group se restore try nahi ho jata, un files
# ki backup upload BLOCK rahegi — warna khaali file purani achhi backup
# file ko overwrite karke login/premium hamesha ke liye mita degi.
_BACKUP_BLOCKED = set()
_RESTORE_PENDING = [False]
_BACKUP_LOCK = [None]
_BACKUP_PENDING = {}  # v172: fname -> chal raha debounce task
_BACKUP_DIRTY = set()  # v172: debounce ke dauraan phir save hua fname


def _backup_caption(fname):
    return f"backup:{fname}"


def _backup_stores():
    """Backup hone wali saari JSON stores: filename -> local path."""
    return {
        "sessions.json": SESSIONS_FILE,
        "allowed_users.json": ALLOWED_FILE,
        "subscriptions.json": SUBS_FILE,
        "user_settings.json": SETTINGS_FILE,
        "user_topics.json": TOPICS_FILE,
        "channels.json": CHANNELS_FILE,
        "free_used.json": FREE_FILE,
        "batch_resume.json": BATCH_RESUME_FILE,
        "clone_resume.json": CLONE_RESUME_FILE,  # v173
        "auto_dest.json": AUTO_DEST_FILE,
        "dest_topics.json": DEST_TOPICS_FILE,  # v180
        "copied_ids.json": COPIED_FILE,
        "paused_users.json": os.path.join(DATA_DIR, "paused_users.json"),
        "cache_index.json": CACHE_FILE,  # v192
        "job_states.json": JOB_FILE,  # v192
        "watch.json": WATCH_FILE,  # v194
        "payments.json": PAY_FILE,  # v194
    }


def _local_data_state(path):
    """Local store ki haalat: (state, count).
    state = missing / empty / corrupt / real. Sessions encrypted ho to
    decrypt karke andar ke entries gine jate hain — khaali encrypted
    file bhi 'empty' hai, taaki restore use rok na sake."""
    if not os.path.exists(path):
        return "missing", 0
    try:
        if os.path.getsize(path) == 0:
            return "empty", 0
        with open(path, encoding="utf-8") as _f:
            data = json.load(_f)
        data = _decode_stored(path, data)  # sessions: _enc_v1 kholo
    except Exception:
        return "corrupt", 0
    if isinstance(data, (dict, list)):
        return ("real", len(data)) if len(data) else ("empty", 0)
    return "corrupt", 0


def _read_store_data(path):
    """Store file padho (sessions decrypt karke). Fail = exception."""
    with open(path, encoding="utf-8") as _f:
        return _decode_stored(path, json.load(_f))


def _merge_backup_data(local, backup):
    """Backup ko local me milao — local ki har entry waisi hi rahegi
    (nayi jeetegi), backup sirf missing entries bharega. Isse fresh
    container me pehle login karne wale ka data bhi bachta hai aur
    purane users ka login/premium bhi wapas aata hai."""
    if isinstance(local, dict) and isinstance(backup, dict):
        merged = dict(backup)
        merged.update(local)
        return merged
    if isinstance(local, list) and isinstance(backup, list):
        out = list(local)
        for _x in backup:
            if _x not in out:
                out.append(_x)
        return out
    return local


def _backup_guard_init():
    """Startup par (handlers chalne se pehle): jo store local
    missing/empty/corrupt hai, uski backup upload tab tak block karo
    jab tak restore try na ho jaye. Purani backup file safe rahegi."""
    _BACKUP_BLOCKED.clear()
    _RESTORE_PENDING[0] = False
    if not BACKUP_CHAT_ID:
        return
    for fname, path in _backup_stores().items():
        state, _n = _local_data_state(path)
        if state != "real":
            _BACKUP_BLOCKED.add(fname)
    if _BACKUP_BLOCKED:
        _RESTORE_PENDING[0] = True
        print("👉 BACKUP RESTORE PENDING: local data khaali hai, backup "
              "group se wapas lana hai (owner /login kare to restore hoga; "
              "tab tak khaali file backup ko overwrite nahi karegi)",
              flush=True)


async def _backup_upload(fname, path):
    """Local save ke baad backup group me copy bhejo. True = ho gaya."""
    if not BACKUP_CHAT_ID:
        return False
    if fname in _BACKUP_BLOCKED:
        print(f"backup upload {fname} SKIP: restore pending hai, purani "
              "backup file ko khaali/nayi file se overwrite nahi karenge",
              flush=True)
        return False
    if _BACKUP_LOCK[0] is None:
        _BACKUP_LOCK[0] = asyncio.Lock()
    async with _BACKUP_LOCK[0]:  # ek-ek karke, delete-and-replace safe
        try:
            if not os.path.exists(path):
                return False
            msg = await app.send_document(BACKUP_CHAT_ID, path,
                                          caption=_backup_caption(fname))
            old = _BACKUP_MSG_IDS.get(fname)
            _BACKUP_MSG_IDS[fname] = msg.id
            if old and old != msg.id:
                try:
                    await app.delete_messages(BACKUP_CHAT_ID, old)
                except Exception:
                    pass
            return True
        except Exception as e:
            print(f"backup upload {fname} failed: {e}", flush=True)
            return False


async def _save_and_backup(path, data):
    """Critical save (login/premium change): pehle local save, phir
    backup upload ka WAIT karo — redeploy turant aa jaye to bhi data
    backup group me pahunch chuka hoga. True = backup bhi ho gaya."""
    _save_json(path, data, backup=False)
    fname = os.path.basename(path)
    if not BACKUP_CHAT_ID or fname not in _BACKUP_KNOWN:
        return False
    try:
        return await asyncio.wait_for(_backup_upload(fname, path), timeout=60)
    except Exception as e:
        print(f"backup upload {fname} wait fail: {e}", flush=True)
        return False


_BACKUP_HIGH_CHURN = frozenset({
    "batch_resume.json", "clone_resume.json", "copied_ids.json",
    "job_states.json", "cache_index.json", "user_topics.json",
    "dest_topics.json", "paused_users.json",
})


def _schedule_backup(fname, path):
    """v172/v204: backup upload coalesce karo — high-churn batch files
    30s me ek baar upload hongi (pehle har 2s upload se FloodWait aata tha).
    Critical auth/billing files (sessions/allowed/subs) 3s me backup hongi."""
    if fname in _BACKUP_PENDING:
        _BACKUP_DIRTY.add(fname)
        return
    _delay = 30 if fname in _BACKUP_HIGH_CHURN else 3

    async def _debounced():
        try:
            while True:
                await asyncio.sleep(_delay)
                _BACKUP_DIRTY.discard(fname)
                await _backup_upload(fname, path)
                if fname not in _BACKUP_DIRTY:
                    break
        finally:
            _BACKUP_PENDING.pop(fname, None)

    _BACKUP_PENDING[fname] = asyncio.get_event_loop().create_task(_debounced())


async def _backup_now(path):
    """v172: critical save ke baad backup upload ka wait karo."""
    fname = os.path.basename(path)
    if not BACKUP_CHAT_ID or fname not in _BACKUP_KNOWN:
        return False
    try:
        return await asyncio.wait_for(_backup_upload(fname, path), timeout=60)
    except Exception as e:
        print(f"backup upload {fname} wait fail: {e}", flush=True)
        return False


async def _find_backup_messages(client, wanted):
    """Backup group me har wanted file ki SABSE NAYI backup copy dhoondo.
    Pehle server-side search (busy group me bhi milegi, jahan log-group
    copies ke beech backup files history ke 100 messages se bahar ja
    sakti hain), phir history scan (1000 tak) fallback."""
    found = {}
    caps = {_backup_caption(f): f for f in wanted}
    try:
        async for m in client.search_messages(BACKUP_CHAT_ID,
                                              query="backup:", limit=200):
            fname = caps.get((m.caption or "").strip())
            if fname and m.document and fname not in found:
                found[fname] = m  # search newest-first: pehla = latest
            if len(found) == len(wanted):
                return found
    except Exception as e:
        print(f"backup search fail ({e}) — history scan try kar raha hun",
              flush=True)
    try:
        async for m in client.get_chat_history(BACKUP_CHAT_ID, limit=1000):
            fname = caps.get((m.caption or "").strip())
            if fname and m.document and fname not in found:
                found[fname] = m
            if len(found) == len(wanted):
                break
    except Exception as e:
        print(f"backup history scan fail: {e}", flush=True)
    return found


async def _backup_restore_with(client, source_label):
    """Diye gaye userbot client se backup group se data wapas lao.
    Local real data kabhi overwrite nahi hota: missing/empty/corrupt
    par backup file lagti hai; restore-pending haalat me local real
    ho (fresh container me koi pehle login kar gaya) to merge hota
    hai — local entries jeet ti hain, backup missing bharta hai.
    Returns {fname: (status, count)} — status: restored/merged/
    skipped-local/none-found/failed. IDs/values kabhi log nahi hote."""
    results = {}
    if not BACKUP_CHAT_ID or client is None:
        return results
    stores = _backup_stores()
    wanted = {}
    for fname, path in stores.items():
        state, count = _local_data_state(path)
        if state == "real" and not _RESTORE_PENDING[0]:
            results[fname] = ("skipped-local", count)
            print(f"backup restore: {fname} SKIP (local data hai, "
                  f"{count} entries)", flush=True)
        else:
            wanted[fname] = (path, state, count)
    if not wanted:
        _RESTORE_PENDING[0] = False
        _BACKUP_BLOCKED.clear()
        return results
    found = await _find_backup_messages(client, list(wanted))
    for fname, (path, state, count) in wanted.items():
        msg = found.get(fname)
        if msg is None:
            results[fname] = ("none-found", 0)
            print(f"backup restore: {fname} backup group me nahi mili "
                  f"(local: {state})", flush=True)
            _BACKUP_BLOCKED.discard(fname)
            continue
        tmp_path = path + ".restore-tmp"
        try:
            folder = os.path.dirname(os.path.abspath(path))
            os.makedirs(folder, exist_ok=True)
            await client.download_media(msg, file_name=tmp_path)
            backup_data = _read_store_data(tmp_path)
            if not isinstance(backup_data, (dict, list)):
                raise ValueError("backup file me sahi data nahi hai")
            if state == "real":
                # Fresh container me local pehle ban gaya tha — merge.
                local_data = _read_store_data(path)
                merged = _merge_backup_data(local_data, backup_data)
                _save_json(path, merged, backup=False)
                results[fname] = ("merged", len(merged))
                print(f"backup restore: {fname} MERGED "
                      f"({count} local + backup = {len(merged)} entries)",
                      flush=True)
            else:
                if state == "corrupt":
                    try:
                        os.replace(path, path + ".corrupt-restore")
                    except Exception:
                        pass
                os.replace(tmp_path, path)
                try:
                    os.chmod(path, 0o600)
                except Exception:
                    pass
                results[fname] = ("restored", len(backup_data))
                print(f"backup restore: {fname} RESTORED "
                      f"({len(backup_data)} entries, local {state} tha)",
                      flush=True)
            _BACKUP_MSG_IDS[fname] = msg.id
            _BACKUP_BLOCKED.discard(fname)
        except Exception as e:
            results[fname] = ("failed", 0)
            print(f"backup restore {fname} failed: {e}", flush=True)
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass
        finally:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass
    # In-memory caches taaza karo taaki restore turant lagu ho
    # (baaki stores har baar disk se padhte hain — login/premium
    # bina restart ke kaam karenge).
    try:
        if results.get("copied_ids.json", ("", 0))[0] in ("restored", "merged"):
            _COPIED_CACHE[0] = None
        if results.get("cache_index.json", ("", 0))[0] in ("restored", "merged"):
            _CACHE_INDEX[0] = None  # v192
        if results.get("job_states.json", ("", 0))[0] in ("restored", "merged"):
            _JOB_CACHE[0] = None  # v192
    except Exception:
        pass
    try:
        if results.get("paused_users.json", ("", 0))[0] in ("restored", "merged"):
            _PAUSED_LOADED[0] = False
            PAUSED_USERS.clear()
            _paused_load()
    except Exception:
        pass
    if not any(s == "failed" for s, _c in results.values()):
        _RESTORE_PENDING[0] = False
    print(f"backup restore ({source_label}): "
          + ", ".join(f"{f}={s}" for f, (s, _c) in sorted(results.items())),
          flush=True)
    return results


def _login_counts_log(label):
    """v178: console me saaf counts — kitne login/premium/settings
    is waqt local data me hain (values/IDs kabhi log nahi)."""
    try:
        _sess = _load_json(SESSIONS_FILE, {})
        _subs = _load_json(SUBS_FILE, {})
        _allow = _load_json(ALLOWED_FILE, [])
        _sett = _load_json(SETTINGS_FILE, {})
        print(f"👉 LOGIN DATA ({label}): sessions={len(_sess) if isinstance(_sess, dict) else 0} "
              f"premium={len(_subs) if isinstance(_subs, dict) else 0} "
              f"allowed={len(_allow) if isinstance(_allow, list) else 0} "
              f"settings={len(_sett) if isinstance(_sett, dict) else 0}", flush=True)
    except Exception as e:
        print(f"login counts log fail: {e}", flush=True)


async def _start_owner_userbot():
    """v178: SESSION_STRING wala owner userbot startup par hi start
    karo (deploy overlap ke 406 par ruk kar retry). True = chal raha
    hai, owner ko dobara /login nahi karna padega."""
    global _OWNER_UB_STARTED
    if user is None:
        print("👉 SESSION_STRING: NAHI MILA — owner ka auto-login band "
              "hai, owner ko /login karna padega. Env me SESSION_STRING "
              "daalo to har deploy par login apne aap restore hoga.",
              flush=True)
        return False
    print("👉 SESSION_STRING: MILA — owner login auto-restore try ho raha hai",
          flush=True)
    for _att in range(4):
        try:
            if not _OWNER_UB_STARTED:
                await asyncio.wait_for(user.start(), timeout=30)
                _OWNER_UB_STARTED = True
                _install_bold(user)  # v178: owner userbot ka text bhi bold
            print("👉 OWNER LOGIN: RESTORED — SESSION_STRING se owner "
                  "account jud gaya, dobara /login ki zaroorat nahi",
                  flush=True)
            return True
        except Exception as e:
            es = str(e)
            if "already" in es.lower():
                _OWNER_UB_STARTED = True
                print("👉 OWNER LOGIN: RESTORED (pehle se chalu tha)",
                      flush=True)
                return True
            if "AUTH_KEY_DUPLICATED" in es and _att < 3:
                print(f"owner userbot: 406 duplicate (attempt {_att + 1}/4)"
                      " — 20s ruk ke dobara try...", flush=True)
                await asyncio.sleep(20)
                continue
            print(f"👉 OWNER LOGIN: FAIL ({e}) — SESSION_STRING purana/"
                  "mara hua ho sakta hai; owner /login kare to naya "
                  "session save ho jayega", flush=True)
            return False
    return False


async def _backup_restore_all():
    """Startup restore. Bot MTProto se group history NAHI padh sakta
    (BOT_METHOD_INVALID), isliye history scan userbot se hota hai.
    v178: SESSION_STRING ho to owner userbot startup par hi start
    hoga aur restore pending ho to backup group se sab users ka
    login/premium/settings apne aap wapas aayega — owner ke /login
    ka intezaar nahi. Restore pending na ho tab bhi owner login
    pakka start + counts log hoga."""
    _owner_ok = await _start_owner_userbot()
    if not BACKUP_CHAT_ID:
        print("👉 BACKUP: OFF — BACKUP_CHAT_ID set nahi hai. Bina "
              "volume ke redeploy par sab users ka login/premium/"
              "settings ud jayega (owner ka SESSION_STRING se bachega). "
              "Private backup channel bana kar BACKUP_CHAT_ID env me "
              "daalo, tabhi sabka login redeploy-proof hoga.", flush=True)
        _login_counts_log("startup, backup OFF")
        return
    print("👉 BACKUP: ON — login/premium/settings redeploy-proof hai",
          flush=True)
    if not _RESTORE_PENDING[0]:
        print("👉 BACKUP: local data sab hai, restore ki zaroorat nahi",
              flush=True)
        _login_counts_log("startup, local data")
        return
    if not _owner_ok:
        print("👉 BACKUP RESTORE PENDING: SESSION_STRING wala owner "
              "userbot nahi chala — owner /login karega to uske account "
              "se backup group se data wapas aayega", flush=True)
        await _backup_prompt_owner()
        _login_counts_log("startup, restore pending")
        return
    await _backup_restore_with(user, "startup")
    _login_counts_log("startup, restore ke baad")


async def _backup_prompt_owner():
    """Restore pending ho to owner ko DM karo ki /login kare."""
    if not OWNER_ID or not _RESTORE_PENDING[0]:
        return
    try:
        await app.send_message(
            OWNER_ID,
            "⚠️ **Redeploy ke baad purana data wapas lana hai**\n\n"
            "Login aur premium ka data backup group me file ke roop me "
            "safe hai. Use wapas lane ke liye bas `/login` kar do — "
            "tumhare account se backup group padh kar sab restore ho "
            "jayega, bina restart ke.")
    except Exception as e:
        print(f"backup prompt DM fail: {e}", flush=True)


async def _backup_restore_on_owner_login(owner_client):
    """Owner /login kare to uske account se restore karo aur summary
    (sirf counts) wapas do. Restore pending na ho to kuch nahi."""
    if not BACKUP_CHAT_ID or not _RESTORE_PENDING[0]:
        return None
    try:
        results = await asyncio.wait_for(
            _backup_restore_with(owner_client, "owner-login"), timeout=180)
    except Exception as e:
        print(f"backup restore owner-login fail: {e}", flush=True)
        return None
    lines = []
    labels = {"sessions.json": "🔑 Login sessions",
              "subscriptions.json": "💎 Premium users",
              "allowed_users.json": "✅ Allowed users"}
    for fname, (status, count) in sorted(results.items()):
        if status in ("restored", "merged"):
            label = labels.get(fname, f"📄 {fname}")
            lines.append(f"{label}: **{count}** wapas aa gaye")
    if not lines:
        return None
    return ("♻️ **Backup group se data restore ho gaya**\n"
            + "\n".join(lines)
            + "\n\nAb login/premium bina restart ke kaam karega.")

BOT_USERNAME = None  # v86: transfer fast path ke liye bot ka username (main() me set hota hai)

# Pyrogram Clients Setup
# workers=16: 100 worker threads per client free plan ki RAM bhi khate hain
# (bot + owner userbot + per-user userbots sab milkar 100+ threads ban jate
# the). 16 updates handle karne ke liye kaafi hai.
# sleep_threshold=60: 60 sec tak ke FloodWait Pyrogram khud absorb karega
# (default 10 tha — bade wait par exception aata tha aur file fail ho jati thi).
app = Client(
    "bot_service",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    workers=CLIENT_WORKERS,
    sleep_threshold=60,
)

user = None
if SESSION_STRING and len(SESSION_STRING) > 30:
    user = Client(
        "user_service",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=SESSION_STRING,
        workers=CLIENT_WORKERS,
        sleep_threshold=60,
    )

# --- v167: SARA TEXT BOLD (premium look) ---
# Bot ka har bheja hua text bold hoga — menu, welcome, help, error,
# progress/status card, photo caption. Tareeka: client ke
# send_message / edit_message_text / edit_message_caption /
# send_photo ko wrap karo. Kurigram me Message.reply_text ->
# client.send_message, edit_text -> client.edit_message_text,
# edit_caption -> client.edit_message_caption, reply_photo ->
# client.send_photo jata hai (2.2.28 source se verify), isliye ye
# 4 wrap saare 200+ call sites cover kar dete hain.
# Bold lagane ka safe tareeka: pehle Kurigram ke apne parser se
# text ko plain + entities me todo (jo **bold**, `code`, [link],
# <b>html</b> pehle se hai wo waisa hi rahega), phir poore text par
# ek BOLD entity aur laga do. Text ka content bilkul nahi badalta.
# NAHI chhedte: (a) entities= ke saath aaya text — copy hue source
# message ki apni formatting/custom emoji waisi hi rahegi;
# (b) parse_mode=DISABLED — jaan-bujh kar plain rakha gaya text.
# Koi bhi gadbad ho to original text waisa hi bhej do — bold ke
# chakkar me delivery kabhi nahi rukegi. Callback popup (.answer)
# Telegram me plain hi hota hai, use chhua hi nahi.
async def _boldify(client, text, parse_mode, entities):
    """(text, parse_mode, entities) -> bold wala version.
    Kuch bhi fail ho to exception — caller original bhej dega."""
    if not text or not isinstance(text, str):
        return text, parse_mode, entities
    if entities:
        # v178: entities wala text bhi poora bold — purani formatting/
        # custom emoji waisi hi, upar se full-text BOLD entity.
        _u16e = len(text.encode("utf-16-le")) // 2
        return text, enums.ParseMode.DISABLED, list(entities) + [
            MessageEntity(type=enums.MessageEntityType.BOLD, offset=0,
                          length=_u16e, client=client)]
    if parse_mode == enums.ParseMode.DISABLED:
        # v178: plain rakha gaya text bhi bold (koi call site DISABLED
        # jaan-bujh kar nahi deta; user ka order: sab bold).
        _u16d = len(text.encode("utf-16-le")) // 2
        return text, enums.ParseMode.DISABLED, [
            MessageEntity(type=enums.MessageEntityType.BOLD, offset=0,
                          length=_u16d, client=client)]
    plain, raw_entities = (await client.parser.parse(text, parse_mode)).values()
    if not plain:
        return text, parse_mode, entities
    ents = []
    for _e in raw_entities or []:
        ents.append(await MessageEntity._parse(client, _e, {}))
    # Telegram entity length UTF-16 code units me ginta hai
    _u16 = len(plain.encode("utf-16-le")) // 2
    ents.append(MessageEntity(
        type=enums.MessageEntityType.BOLD, offset=0, length=_u16,
        client=client))
    return plain, enums.ParseMode.DISABLED, ents


# v192 RATE LIMITER: message-send type calls ke beech minimum gap.
# Slot pehle reserve hota hai, sleep lock ke bahar — calls ek ke
# peeche ek atkti nahi, sirf unki shuruaat gap se hoti hai.
_RATE_LOCK = [None]
_RATE_NEXT = [0.0]


async def _rate_wait():
    if not RATE_LIMITER or RATE_GAP_MS <= 0:
        return
    if _RATE_LOCK[0] is None:
        _RATE_LOCK[0] = asyncio.Lock()
    async with _RATE_LOCK[0]:
        _now = time.monotonic()
        _start = max(_now, _RATE_NEXT[0])
        _RATE_NEXT[0] = _start + RATE_GAP_MS / 1000.0
        _wait = _start - _now
    if _wait > 0:
        await asyncio.sleep(_wait)


# --- v193 VERIFICATION ---
# Batch/clone ke dauraan destination par gayi media messages ke ID
# record hote hain (send/copy/forward wrappers se). Khatam par
# get_messages se 100-100 ke hisse me check — har file par alag
# call nahi, FloodWait ka bojh nahi badhta.
_VERIFY193 = {}  # uid -> {"dest": dest_chat, "ids": [msg_id, ...]}


def _verify_begin(uid, dest):
    if VERIFY_COPIES and uid is not None and dest is not None:
        _VERIFY193[uid] = {"dest": dest, "ids": [], "seen": set()}


def _verify_record(sent):
    if not VERIFY_COPIES or not _VERIFY193:
        return
    try:
        msgs = sent if isinstance(sent, (list, tuple)) else [sent]
        for m in msgs:
            mid = getattr(m, "id", None)
            chat = getattr(m, "chat", None)
            cid = getattr(chat, "id", None)
            if not mid or cid is None or not getattr(m, "media", None):
                continue
            for rec in _VERIFY193.values():
                try:
                    if int(rec["dest"]) == int(cid) and mid not in rec["seen"]:
                        if len(rec["ids"]) < 20000:
                            rec["seen"].add(mid)
                            rec["ids"].append(mid)
                except Exception:
                    continue
    except Exception:
        pass


async def _verify_finish(client, uid):
    """Report ke liye ek line, ya khaali string (band/kuch record nahi)."""
    rec = _VERIFY193.pop(uid, None)
    if not VERIFY_COPIES or not rec or not rec["ids"]:
        return ""
    ids = rec["ids"]
    found = 0
    try:
        for i in range(0, len(ids), 100):
            chunk = ids[i:i + 100]
            got = await client.get_messages(rec["dest"], chunk)
            if not isinstance(got, (list, tuple)):
                got = [got]
            for m in got:
                if m is not None and not getattr(m, "empty", False):
                    found += 1
    except FloodWait as e:
        print(f"[VERIFY] FloodWait {e.value}s — verification skip", flush=True)
        return (f"\n🔎 Verification: FloodWait ki wajah se check nahi "
                f"ho paya (`{len(ids)}` file record thi)")
    except Exception as e:
        print(f"[VERIFY] check fail: {e}", flush=True)
        return "\n🔎 Verification: check nahi ho paya, report upar wali hi pakki hai"
    missing = len(ids) - found
    print(f"[VERIFY] {found}/{len(ids)} destination par mili, "
          f"missing {missing}", flush=True)
    if missing:
        return (f"\n⚠️ Verification: `{found}`/`{len(ids)}` file "
                f"destination par mili, **`{missing}` missing hain** — "
                "Failed Retry se dobara try karo")
    return f"\n🔎 Verification: `{found}`/`{len(ids)}` file destination par pakki mili ✅"


# --- v193 WORKER BOT ---
# WORKER_BOT_TOKEN diya ho to dusra bot card edit ka bojh baantta
# hai: main bot par FloodWait/fail ho to worker wahi card edit
# karta hai. Worker na ho/start fail ho to purana behaviour.
_WORKER193 = [None]
_WORKER_MSG193 = {}  # chat_id -> worker ke status message ka id


def _install_bold(client):
    """Client ke text bhejne/edit karne wale methods par bold wrap.
    Ek client par ek hi baar lagega (guard)."""
    if client is None or getattr(client, "_villan_bold", False):
        return
    client._villan_bold = True

    _orig_send_message = client.send_message

    async def send_message(chat_id, text, parse_mode=None, entities=None, **kw):
        try:
            _t, _pm, _ents = await _boldify(client, text, parse_mode, entities)
        except Exception:
            _t, _pm, _ents = text, parse_mode, entities
        await _rate_wait()  # v192
        try:
            return await _orig_send_message(
                chat_id, _t, parse_mode=_pm, entities=_ents, **kw)
        except FloodWait:
            raise
        except Exception:
            if (_t, _pm, _ents) != (text, parse_mode, entities):
                return await _orig_send_message(
                    chat_id, text, parse_mode=parse_mode,
                    entities=entities, **kw)
            raise

    client.send_message = send_message

    _orig_edit_text = client.edit_message_text

    async def edit_message_text(chat_id, message_id, text=None,
                                parse_mode=None, entities=None, **kw):
        try:
            _t, _pm, _ents = await _boldify(client, text, parse_mode, entities)
        except Exception:
            _t, _pm, _ents = text, parse_mode, entities
        await _rate_wait()  # v192
        try:
            return await _orig_edit_text(
                chat_id, message_id, _t, parse_mode=_pm,
                entities=_ents, **kw)
        except FloodWait:
            raise
        except Exception:
            if (_t, _pm, _ents) != (text, parse_mode, entities):
                return await _orig_edit_text(
                    chat_id, message_id, text, parse_mode=parse_mode,
                    entities=entities, **kw)
            raise

    client.edit_message_text = edit_message_text

    _orig_edit_caption = client.edit_message_caption

    async def edit_message_caption(chat_id, message_id, caption,
                                   parse_mode=None, caption_entities=None,
                                   **kw):
        try:
            _t, _pm, _ents = await _boldify(
                client, caption, parse_mode, caption_entities)
        except Exception:
            _t, _pm, _ents = caption, parse_mode, caption_entities
        await _rate_wait()  # v192
        try:
            return await _orig_edit_caption(
                chat_id, message_id, _t, parse_mode=_pm,
                caption_entities=_ents, **kw)
        except FloodWait:
            raise
        except Exception:
            if (_t, _pm, _ents) != (caption, parse_mode, caption_entities):
                return await _orig_edit_caption(
                    chat_id, message_id, caption, parse_mode=parse_mode,
                    caption_entities=caption_entities, **kw)
            raise

    client.edit_message_caption = edit_message_caption

    _orig_send_photo = client.send_photo

    async def send_photo(chat_id, photo, caption="", parse_mode=None,
                         caption_entities=None, **kw):
        # Sirf bot ke apne photo caption (welcome/join wall — MARKDOWN)
        # bold karo. File delivery ke caption HTML mode me pehle se
        # _bold_text se bold aate hain — delivery path ko mat chhedo.
        if parse_mode not in (enums.ParseMode.MARKDOWN,
                              enums.ParseMode.DEFAULT, None):
            return await _orig_send_photo(
                chat_id, photo, caption=caption, parse_mode=parse_mode,
                caption_entities=caption_entities, **kw)
        try:
            _t, _pm, _ents = await _boldify(
                client, caption, parse_mode, caption_entities)
        except Exception:
            _t, _pm, _ents = caption, parse_mode, caption_entities
        await _rate_wait()  # v204: photo sends also respect rate gap
        try:
            return await _orig_send_photo(
                chat_id, photo, caption=_t, parse_mode=_pm,
                caption_entities=_ents, **kw)
        except FloodWait:
            raise
        except Exception:
            if (_t, _pm, _ents) != (caption, parse_mode, caption_entities):
                return await _orig_send_photo(
                    chat_id, photo, caption=caption, parse_mode=parse_mode,
                    caption_entities=caption_entities, **kw)
            raise

    client.send_photo = send_photo

    # v192: copy_message par bhi rate gap (bold ka kaam nahi hai)
    _orig_copy_message = client.copy_message

    async def copy_message(*args, **kw):
        await _rate_wait()
        _r = await _orig_copy_message(*args, **kw)
        _verify_record(_r)  # v193
        return _r

    client.copy_message = copy_message

    # v193: media send/forward par verification record (koi extra
    # API call nahi, sirf bheje gaye message ka ID note hota hai)
    for _mname193 in ("send_video", "send_document", "send_audio",
                      "send_photo", "send_voice", "send_video_note",
                      "send_animation", "send_sticker",
                      "forward_messages"):
        _orig193 = getattr(client, _mname193, None)
        if _orig193 is None:
            continue
        def _mk193(_orig=_orig193):
            async def _wrapped(*args, **kw):
                _r = await _orig(*args, **kw)
                _verify_record(_r)
                return _r
            return _wrapped
        try:
            setattr(client, _mname193, _mk193())
        except Exception:
            pass


_install_bold(app)
_install_bold(user)


USER_STATES = {}
SETCHANNEL_STATES = {}  # v102: uid -> {"step": "WAITING_ID"}
PUBLIC_STATES = {}  # v104: /public hata diya gaya (v101) — sirf state cleanup ke liye bacha hai
_RC_PENDING = {}  # v129: uid -> [chat_id, ...] (/removecopyright copyright list, 1-click leave ke liye)
ACTIVE_BATCHES = {}  # user_id -> asyncio.Event (cancel flag)
BATCH_TASKS = {}  # v146: user_id -> chal raha batch task (/cancel turant rokne ke liye)
PAUSED_USERS = set()  # v142: /pause wale users (batch/clone rukega)
_PAUSED_LOADED = [False]
_ADAPTIVE_GAPS = {}  # v143: uid -> extra gap (per-user, sabka alag)
FAILED_RETRY = {}  # v173: uid -> {kind, src_chat, failed_ids, dest...} retry button ke liye
LIVE_STATS = {}  # v173: uid -> chal rahe kaam ke BatchStats (Status button ke liye)


def _paused_file():
    return os.path.join(DATA_DIR, "paused_users.json")


def _paused_load():
    if _PAUSED_LOADED[0]:
        return
    _PAUSED_LOADED[0] = True
    try:
        with open(_paused_file(), encoding="utf-8") as _f:
            for _u in json.load(_f):
                PAUSED_USERS.add(int(_u))
    except Exception:
        pass


def _paused_save():
    try:
        _save_json(_paused_file(), sorted(PAUSED_USERS))
    except Exception:
        pass


async def _wait_if_paused(uid, cancel_event=None):
    """v142: user ne /pause kiya ho to file boundary par ruko.
    /unpause ya /cancel aate hi aage badho."""
    _paused_load()  # v143: restart ke baad wala pause bhi yaad rahe
    if uid in PAUSED_USERS:
        # v189: pause chup-chaap na rahe — log me saaf line
        print("[PAUSE] batch pause me ruka hai — /unpause bhejne par chalega", flush=True)
    while uid in PAUSED_USERS:
        if cancel_event is not None and cancel_event.is_set():
            return
        await asyncio.sleep(2)


def _gap_extra(uid):
    return _ADAPTIVE_GAPS.get(uid, 0.0)


def _gap_flood(uid):
    """v143: FloodWait aaya — sirf is user ka gap badhao (max +10s)."""
    _ADAPTIVE_GAPS[uid] = min(_gap_extra(uid) * 2 + 1.0, 10.0)
    print(f"[GAP] FloodWait — smart gap badha: +{_ADAPTIVE_GAPS[uid]:.1f}s", flush=True)


def _gap_ok(uid):
    """v143: file sahi gayi — is user ka gap dheere-dheere ghatao."""
    if _gap_extra(uid) > 0:
        _ADAPTIVE_GAPS[uid] = max(0.0, _gap_extra(uid) * 0.9 - 0.05)


_FLOOD_NOTIFY199 = [0.0]


def _flood_human199(seconds):
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds} second"
    if seconds < 3600:
        return f"{seconds // 60} minute {seconds % 60} second"
    return f"{seconds // 3600} ghante {(seconds % 3600) // 60} minute"


async def _flood_notify199(seconds, where=""):
    """v199: bada FloodWait lage to owner ko bot par pata chale —
    kitne time ka hai aur kab khatam hoga (IST). Bot par hi rok ho
    to DM fail hoga, tab worker bot se jayega, warna log me rahega.
    5 minute me ek baar hi suchna, spam nahi."""
    try:
        seconds = int(seconds)
    except Exception:
        return
    if seconds < 60:
        return
    if time.time() - _FLOOD_NOTIFY199[0] < 300:
        return
    _FLOOD_NOTIFY199[0] = time.time()
    from datetime import datetime as _dt199, timezone as _tz199, \
        timedelta as _td199
    _end199 = _dt199.fromtimestamp(
        time.time() + seconds,
        _tz199(_td199(hours=5, minutes=30))).strftime("%I:%M %p")
    _txt199 = (f"⚠️ **FloodWait lag gaya hai**\n"
               f"⏳ Rok: **{_flood_human199(seconds)}** ({seconds}s)\n"
               f"🕐 Khatam hoga lagbhag: **{_end199} IST**\n"
               + (f"📍 Kahan: {where}\n" if where else "")
               + "Baar-baar Resume/start mat dabana, rok badh sakti hai.")
    print(f"[FLOOD-NOTIFY] {seconds}s khatam ~{_end199} IST {where}",
          flush=True)
    if not OWNER_ID:
        return
    try:
        await app.send_message(OWNER_ID, _txt199)
        return
    except Exception:
        pass
    _w199 = _WORKER193[0]
    if _w199 is not None:
        try:
            await _w199.send_message(
                OWNER_ID, _txt199 + "\n🤖 (worker bot se bheja, "
                "main bot par rok hai)")
        except Exception:
            pass


async def _flood_sleep(seconds, cancel_event=None, cap=None, stats=None):
    """v172/v204: FloodWait wait cap ke saath. Cap se bada wait ho to False
    (caller file fail/skip gin kar aage badhega, batch ghanton nahi atkega).
    Cancel event set ho to beech me ruk jayega.
    v173: stats diya ho to card par FloodWait countdown live dikhega,
    bot atka hua nahi lagega."""
    try:
        seconds = int(seconds)
    except Exception:
        seconds = 60
    _cap = FLOOD_WAIT_CAP if cap is None else int(cap)
    if _cap > 0 and seconds > _cap:
        print(f"[FLOOD] wait {seconds}s cap {_cap}s se bada — file fail gini jayegi", flush=True)
        _safe_task(_flood_notify199(seconds, "bahut bada wait"), "flood-notify")
        if stats is not None:
            _set_activity(stats, f"⚠️ FloodWait {_flood_human199(seconds)}")
        return False
    # v192: wait ke upar random extra padding — exact wait khatam
    # hote hi takrane se dobara FloodWait lagta tha. Bade wait par
    # padding chhota rakha hai.
    _pad192 = 0
    if RATE_LIMITER:
        _pad192 = random.randint(2, 10) if seconds <= 60 else random.randint(2, 5)
        print(f"[FLOOD] wait {seconds}s + extra padding {_pad192}s", flush=True)
    _safe_task(_flood_notify199(seconds), "flood-notify")
    _left = seconds + 1 + _pad192
    while _left > 0:
        if cancel_event is not None and cancel_event.is_set():
            return False
        if stats is not None:  # v173: countdown card par
            _set_activity(stats, f"⏳ FloodWait {_flood_human199(_left)} bacha")
        _step = min(1.0, _left)
        await asyncio.sleep(_step)
        _left -= _step
    return True


async def _send_failed_list(client, uid, failed_ids, src_chat, retry_ctx=None):
    """v142: fail hue IDs ki list file user ko bhejo.
    v173: retry_ctx diya ho to saath me 🔁 Failed Retry button bhi
    jayega — ek dabane par sirf fail hui files dobara try hongi
    (dedup se jo copy ho chuki hain wo dobara nahi jayengi)."""
    if not failed_ids:
        return
    failed_ids = sorted({int(x) for x in failed_ids})  # v174: report bhi numberwise
    _kb173 = None
    if retry_ctx:
        FAILED_RETRY[uid] = dict(retry_ctx, failed_ids=list(failed_ids),
                                 src_chat=src_chat)
        _kb173 = InlineKeyboardMarkup([[
            InlineKeyboardButton("🔁 Failed Retry Karo",
                                 callback_data="ctrl_failed_retry")]])
    try:
        import io as _io
        _txt = ("VILLAN BOT — Failed IDs\n"
                f"Source: {src_chat}\n"
                f"Total failed: {len(failed_ids)}\n\n"
                + "\n".join(str(x) for x in failed_ids) + "\n")
        _bio = _io.BytesIO(_txt.encode("utf-8"))
        _bio.name = "failed-ids.txt"
        await client.send_document(
            uid, _bio,
            caption=f"❌ {len(failed_ids)} file fail hui — IDs is list me hain. "
                    "Sirf inhi ko dobara chalana ho to neeche wala button dabao.",
            reply_markup=_kb173)  # v173
    except Exception as e:
        print(f"[FAILED-LIST] bhejna fail: {e}", flush=True)
LOGIN_STATES = {}  # user_id -> {"step", "phone", "phone_code_hash", "tmp"}
USER_CLIENTS = {}  # user_id -> running pyrogram Client (per-user userbot)
_OWNER_UB_STARTED = False


# --- JSON STORAGE + PERMISSION HELPERS ---
# v139: JSON storage surakshit kiya —
# (1) Save atomic hai: pehle temp file, phir os.replace. Redeploy/crash
#     beech me aaye to purani file aadhi likhi hui corrupt nahi hogi.
#     Replace se pehle purani file ki .bak copy bhi banti hai.
# (2) Load par file corrupt mile to chupchaap khaali data nahi milega:
#     pehle .bak se recovery, wo bhi na mile to corrupt file
#     .corrupt-<time> naam se side me rakh kar log me zor se warning.
# (3) sessions.json ENCRYPTED save hoti hai (Fernet; key env
#     DATA_ENCRYPTION_KEY se, na ho to BOT_TOKEN se banti hai).
#     Purani plain sessions.json waise hi padh jayegi aur agle save
#     par apne aap encrypted ho jayegi. Backup channel me bhi
#     encrypted file hi jayegi. DHYAN: BOT_TOKEN badla (aur
#     DATA_ENCRYPTION_KEY set nahi hai) to purani sessions khulengi
#     nahi — sab users ko dobara /login karna padega.
# (4) Data files ki permission 600 (sirf owner padh sakta hai).
_JSON_LOCK = threading.Lock()
_FERNET_CACHE = [None, False]  # [fernet_obj, tried]


def _fernet():
    if _FERNET_CACHE[1]:
        return _FERNET_CACHE[0]
    _FERNET_CACHE[1] = True
    material = os.environ.get("DATA_ENCRYPTION_KEY", "").strip() or BOT_TOKEN
    if not material:
        return None
    try:
        from cryptography.fernet import Fernet
        key = base64.urlsafe_b64encode(
            hashlib.sha256(material.encode("utf-8")).digest())
        _FERNET_CACHE[0] = Fernet(key)
    except Exception as e:
        print(f"[DATA] encryption library nahi mili ({e}) — sessions "
              "PLAIN save hongi. requirements.txt update karke redeploy karo.",
              flush=True)
        _FERNET_CACHE[0] = None
    return _FERNET_CACHE[0]


def _is_sessions_path(path):
    try:
        return os.path.abspath(path) == os.path.abspath(SESSIONS_FILE)
    except Exception:
        return os.path.basename(path) == "sessions.json"


def _decode_stored(path, data):
    """Encrypted sessions payload ko asli data me badlo. Plain data
    (purani file / baaki JSON) waise ka waisa wapas."""
    if isinstance(data, dict) and "_enc_v1" in data:
        f = _fernet()
        if f is None:
            raise ValueError("encrypted sessions hain par key nahi mili "
                             "(BOT_TOKEN / DATA_ENCRYPTION_KEY check karo)")
        return json.loads(f.decrypt(str(data["_enc_v1"]).encode()).decode("utf-8"))
    return data


def _read_json_file(path):
    with open(path, "r", encoding="utf-8") as fh:
        return _decode_stored(path, json.load(fh))


def _load_json(path, default):
    if not os.path.exists(path):
        return default
    try:
        data = _read_json_file(path)
        if isinstance(default, (dict, list)) and not isinstance(data, type(default)):
            raise ValueError(f"galat type mila: {type(data).__name__}")
        return data
    except Exception as e:
        print(f"[DATA] {os.path.basename(path)} padh nahi paya: {e}", flush=True)
    # .bak se recovery try karo
    bak = path + ".bak"
    if os.path.exists(bak):
        try:
            data = _read_json_file(bak)
            if isinstance(default, (dict, list)) and not isinstance(data, type(default)):
                raise ValueError("bak me bhi galat type")
            print(f"[DATA] {os.path.basename(path)} .bak se recover ho gaya", flush=True)
            return data
        except Exception as e:
            print(f"[DATA] .bak recovery bhi fail: {e}", flush=True)
    # Corrupt file side me rakho taaki agla save use mita na de
    try:
        quarantine = f"{path}.corrupt-{int(time.time())}"
        os.replace(path, quarantine)
        print(f"[DATA] ⚠️ Corrupt file side me rakhi: {quarantine} — "
              "ab khaali data se shuru hoga. Backup channel set hai to "
              "redeploy par wahan se wapas aa jayega.", flush=True)
    except Exception:
        pass
    return default


def _save_json(path, data, backup=True):
    try:
        payload = data
        if _is_sessions_path(path):
            f = _fernet()
            if f is not None:
                payload = {"_enc_v1": f.encrypt(
                    json.dumps(data).encode("utf-8")).decode()}
        folder = os.path.dirname(os.path.abspath(path))
        os.makedirs(folder, exist_ok=True)
        with _JSON_LOCK:
            tmp = f"{path}.tmp.{os.getpid()}"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(payload, fh)
                fh.flush()
                os.fsync(fh.fileno())
            try:
                os.chmod(tmp, 0o600)
            except Exception:
                pass
            if os.path.exists(path):
                try:
                    shutil.copy2(path, path + ".bak")
                    os.chmod(path + ".bak", 0o600)
                except Exception:
                    pass
            os.replace(tmp, path)
    except Exception as e:
        print(f"save {path} failed: {e}", flush=True)
        return
    # v172: backup upload debounce — har save par alag task nahi,
    # ek fname ka ek hi task, 2s ruk kar latest file bhejega.
    fname = os.path.basename(path)
    if backup and BACKUP_CHAT_ID and fname in _BACKUP_KNOWN:
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                _schedule_backup(fname, path)
        except Exception:
            pass


# v172: read-modify-write ek lock me — do kaam ek saath hue to
# login/premium/settings ek dusre ka data overwrite nahi karenge.
_STORE_RMW_LOCK = threading.RLock()


def _update_store(path, default, mutator):
    """v172: file padho, mutator(data) chalao, wahi lock me save karo.
    Mutator naya data return kare ya None (data wahi badla gaya).
    Backup upload caller _backup_now se karega (lock ke bahar).
    v178: saath me debounced backup schedule bhi hoga — pehle
    settings/free-consume/refund ka backup upload hota hi nahi tha,
    redeploy par wo ud jata tha. Restore pending ho to
    _backup_upload khud block karega (purani backup safe)."""
    with _STORE_RMW_LOCK:
        data = _load_json(path, default)
        out = mutator(data)
        if out is not None:
            data = out
        _save_json(path, data, backup=False)
    _fname178 = os.path.basename(path)
    # v178: resume progress har file par save hota hai — uska backup
    # schedule nahi (backup group spam hoga); baaki sab critical hai.
    if (BACKUP_CHAT_ID and _fname178 in _BACKUP_KNOWN
            and _fname178 not in ("batch_resume.json", "clone_resume.json")):
        try:
            _loop178 = asyncio.get_event_loop()
            if _loop178.is_running():
                _schedule_backup(_fname178, path)
        except Exception:
            pass
    return data


# --- v139: DUPLICATE-COPY RECORD ---
# key = "uid|src|dest", value = copy hue message IDs ka set.
# Har 20 naye ID par file save hoti hai (har file par save = slow),
# aur run khatam hone par _dedup_flush() bacha hua save kar deta hai.
_COPIED_CACHE = [None]
_COPIED_DIRTY = [0]


def _dedup_key(uid, src, dest, mode="batch"):
    # v181: flat batch aur folder-wise copy ka dedup alag rakho. Pehle
    # ek hi key thi — flat batch (ya sab-skip run) ke marks folder-wise
    # copy ko bhi rok dete the, isliye folders bane hi nahi aur sab skip
    # ho gaya. Mode alag hote hi purane zeherile marks naye mode ko
    # nahi rokenge.
    return f"{uid}|{mode}|{src}|{dest}"


def _copied_load():
    if _COPIED_CACHE[0] is None:
        raw = _load_json(COPIED_FILE, {})
        cache = {}
        if isinstance(raw, dict):
            for k, v in raw.items():
                try:
                    cache[str(k)] = {int(x) for x in (v or [])}
                except Exception:
                    continue
        _COPIED_CACHE[0] = cache
    return _COPIED_CACHE[0]


def _dedup_seen(key, mid):
    if not DEDUP_COPIES:
        return False
    try:
        return int(mid) in _copied_load().get(key, set())
    except Exception:
        return False


def _dedup_mark(key, mid):
    if not DEDUP_COPIES:
        return
    try:
        cache = _copied_load()
        cache.setdefault(key, set()).add(int(mid))
        _COPIED_DIRTY[0] += 1
        if _COPIED_DIRTY[0] >= 20:
            _dedup_flush()
    except Exception as e:
        print(f"[DEDUP] mark fail: {e}", flush=True)


def _dedup_flush():
    if not DEDUP_COPIES or _COPIED_CACHE[0] is None or _COPIED_DIRTY[0] == 0:
        return
    try:
        out = {k: sorted(v)[-20000:] for k, v in _COPIED_CACHE[0].items() if v}
        _save_json(COPIED_FILE, out)
        _COPIED_DIRTY[0] = 0
    except Exception as e:
        print(f"[DEDUP] flush fail: {e}", flush=True)


# --- v192 CACHE CHANNEL ---
# key = "src_chat_id|msg_id", value = bot ka apna file_id + kind.
# Log copy pehle se LOG_GROUP me jaati hai, isliye alag cache copy
# nahi bhejte — record hi cache hai, file_id se turant bhej dete
# hain. LOG_GROUP na ho aur CACHE_CHAT_ID diya ho to store ke
# samay ek copy wahan bhej kar uska message_id bhi record hota hai.
_CACHE_INDEX = [None]
_CACHE_DIRTY = [0]
_CACHE_MAX = 20000


def _cache_load():
    if _CACHE_INDEX[0] is None:
        raw = _load_json(CACHE_FILE, {})
        _CACHE_INDEX[0] = raw if isinstance(raw, dict) else {}
    return _CACHE_INDEX[0]


def _cache_flush():
    if not CACHE_ENABLED or _CACHE_INDEX[0] is None or _CACHE_DIRTY[0] == 0:
        return
    try:
        _save_json(CACHE_FILE, _CACHE_INDEX[0])
        _CACHE_DIRTY[0] = 0
    except Exception as e:
        print(f"[CACHE] flush fail: {e}", flush=True)


def _cache_key(info):
    try:
        _chat = getattr(info.get("target_msg"), "chat", None)
        _cid = getattr(_chat, "id", None)
        _mid = info.get("msg_id")
        if _cid is None or _mid is None:
            return None
        return f"{int(_cid)}|{int(_mid)}"
    except Exception:
        return None


def _cache_lookup(info):
    """Cache hit ho to entry dict, warna None."""
    if not CACHE_ENABLED or not CACHE_CHAT_ID:
        return None
    _k = _cache_key(info)
    if not _k:
        return None
    _e = _cache_load().get(_k)
    if isinstance(_e, dict) and _e.get("file_id"):
        return _e
    return None


def _cache_drop(info):
    _k = _cache_key(info)
    if _k and _k in _cache_load():
        del _cache_load()[_k]
        _CACHE_DIRTY[0] += 1
        _cache_flush()


async def _cache_store(client, info, kind, bot_file_id, cap=""):
    """Delivery ke baad bot file_id cache me record karo.
    Settings se badli hui file (rename/watermark/thumb) caller
    yahan nahi bhejega — cache me asli file hi rahegi."""
    if not CACHE_ENABLED or not CACHE_CHAT_ID or not bot_file_id:
        return
    _k = _cache_key(info)
    if not _k:
        return
    try:
        _idx = _cache_load()
        _old = _idx.get(_k)
        if isinstance(_old, dict) and _old.get("file_id") == bot_file_id:
            return
        _entry = {"file_id": bot_file_id, "kind": kind,
                  "cache_chat": CACHE_CHAT_ID, "ts": int(time.time())}
        # Log group nahi hai, alag cache chat hai — ek copy wahan
        # bhej kar message_id record karo (best-effort).
        if not LOG_GROUP_ID and client is not None:
            try:
                _cm = await _send_by_file_id(
                    client, CACHE_CHAT_ID, kind, bot_file_id, cap, info)
                _entry["cache_msg_id"] = getattr(_cm, "id", None)
            except Exception as e:
                print(f"[CACHE] cache chat copy fail: {e}", flush=True)
        _idx[_k] = _entry
        if len(_idx) > _CACHE_MAX:  # purane record saaf
            for _ok in sorted(_idx, key=lambda x: (
                    _idx[x].get("ts", 0) if isinstance(_idx[x], dict)
                    else 0))[:len(_idx) - _CACHE_MAX]:
                _idx.pop(_ok, None)
        _CACHE_DIRTY[0] += 1
        if _CACHE_DIRTY[0] >= 50:
            _cache_flush()
    except Exception as e:
        print(f"[CACHE] store fail: {e}", flush=True)


# --- v192 JOB HISAAB ---
# job_states.json: {"jobs": {dedup_key: {uid, src, dest, mode,
# updated, files: {msg_id: state}}}}. Dedup/resume system waisa
# hi hai — ye uske upar per-file hisaab hai, parallel system nahi.
_JOB_CACHE = [None]
_JOB_DIRTY = [0]
_JOB_KEEP = 8  # sirf aakhri itne job ka record


def _job_load():
    if _JOB_CACHE[0] is None:
        raw = _load_json(JOB_FILE, {})
        if not isinstance(raw, dict) or not isinstance(raw.get("jobs"), dict):
            raw = {"jobs": {}}
        _JOB_CACHE[0] = raw
    return _JOB_CACHE[0]


def _job_flush():
    if not JOB_STATES or _JOB_CACHE[0] is None or _JOB_DIRTY[0] == 0:
        return
    try:
        _save_json(JOB_FILE, _JOB_CACHE[0])
        _JOB_DIRTY[0] = 0
    except Exception as e:
        print(f"[JOB] flush fail: {e}", flush=True)


def _job_begin(key, uid, src, dest, mode):
    if not JOB_STATES or not key:
        return
    try:
        _jobs = _job_load()["jobs"]
        _j = _jobs.get(key)
        if not isinstance(_j, dict):
            _j = {"files": {}}
            _jobs[key] = _j
        _j.update({"uid": uid, "src": str(src), "dest": str(dest),
                   "mode": mode, "updated": int(time.time())})
        if not isinstance(_j.get("files"), dict):
            _j["files"] = {}
        # purane completed job saaf — file badi na ho
        if len(_jobs) > _JOB_KEEP:
            for _ok in sorted(_jobs, key=lambda x: _jobs[x].get(
                    "updated", 0))[:len(_jobs) - _JOB_KEEP]:
                if _ok != key:
                    _jobs.pop(_ok, None)
        _JOB_DIRTY[0] += 1
        _job_flush()
    except Exception as e:
        print(f"[JOB] begin fail: {e}", flush=True)


def _job_mark(key, mid, state):
    if not JOB_STATES or not key:
        return
    try:
        _jobs = _job_load()["jobs"]
        _j = _jobs.get(key)
        if not isinstance(_j, dict):
            _j = {"files": {}, "updated": int(time.time())}
            _jobs[key] = _j
        _files = _j.setdefault("files", {})
        # bahut bade range me skipped/pending se file na phoole;
        # copied/failed ka record hamesha rakho
        if (len(_files) > 30000 and str(mid) not in _files
                and state in ("pending", "skipped")):
            return
        if _files.get(str(mid)) == state:
            return
        _files[str(mid)] = state
        _j["updated"] = int(time.time())
        _JOB_DIRTY[0] += 1
        if _JOB_DIRTY[0] >= 50:
            _job_flush()
    except Exception as e:
        print(f"[JOB] mark fail: {e}", flush=True)


def _job_state(key, mid):
    if not JOB_STATES or not key:
        return None
    try:
        _j = _job_load()["jobs"].get(key) or {}
        return (_j.get("files") or {}).get(str(mid))
    except Exception:
        return None


def _load_allowed():
    data = _load_json(ALLOWED_FILE, [])
    return {int(x) for x in data if str(x).isdigit()}


def _save_allowed(allowed):
    _save_json(ALLOWED_FILE, sorted(allowed))


def _get_allowed():
    allowed = _load_allowed()
    for x in os.environ.get("ALLOWED_USERS", "").replace(" ", "").split(","):
        if x.isdigit():
            allowed.add(int(x))
    if OWNER_ID:
        allowed.add(OWNER_ID)
    return allowed


def _is_owner(uid: int) -> bool:
    return OWNER_ID != 0 and uid == OWNER_ID


def _load_subs():
    return _load_json(SUBS_FILE, {})


def _save_subs(subs):
    _save_json(SUBS_FILE, subs)


def _sub_remaining(uid: int) -> int:
    """Paid subscription me kitne seconds bache hain (0 = koi active plan nahi)."""
    sub = _load_subs().get(str(uid))
    if not sub:
        return 0
    return max(0, int(sub.get("expiry", 0) - time.time()))


def _is_premium(uid: int) -> bool:
    """Premium = paid subscription active hai. Owner hamesha premium."""
    if _is_owner(uid):
        return True
    return _sub_remaining(uid) > 0



def _free_load():
    data = _load_json(FREE_FILE, {})
    return data if isinstance(data, dict) else {}


def _free_save(data):
    _save_json(FREE_FILE, data)


def _free_remaining(uid):
    """Free trial user ke bache hue messages, ya None (trial user nahi)."""
    data = _free_load()
    entry = data.get(str(uid))
    if not isinstance(entry, dict):
        return None
    return int(entry.get("remaining", 0))


def _free_consume(uid, n):
    """Batch start hote hi quota kato. Khatam ho to allowed se bhi hatao
    (trial khatam), par free_used record rakho taaki /free dobara na chale.
    v172: read-modify-write ek lock me (race fix)."""
    _state = {}

    def _mut(data):
        entry = data.get(str(uid))
        if not isinstance(entry, dict):
            return data
        entry["remaining"] = max(0, int(entry.get("remaining", 0)) - int(n))
        data[str(uid)] = entry
        _state["remaining"] = entry["remaining"]
        return data

    _update_store(FREE_FILE, {}, _mut)
    if _state.get("remaining", 1) <= 0:
        _update_store(ALLOWED_FILE, [],
                      lambda d: sorted({int(x) for x in d if str(x).isdigit()} - {uid}))


def _free_refund(uid, n):
    """v172: fail/cancel hue messages ka quota wapas do (FREE_LIMIT se
    zyada kabhi nahi). Quota wapas mile to allowed me bhi wapas daalo."""
    if not n or int(n) <= 0:
        return
    _state = {}

    def _mut(data):
        entry = data.get(str(uid))
        if not isinstance(entry, dict):
            return data
        entry["remaining"] = min(FREE_LIMIT,
                                 int(entry.get("remaining", 0)) + int(n))
        data[str(uid)] = entry
        _state["remaining"] = entry["remaining"]
        return data

    _update_store(FREE_FILE, {}, _mut)
    if _state.get("remaining", 0) > 0:
        _update_store(ALLOWED_FILE, [],
                      lambda d: sorted({int(x) for x in d if str(x).isdigit()} | {uid}))
    print(f"[FREE] quota refund uid={uid} +{int(n)}", flush=True)


async def _bot_make_admin(userbot, cid, bot_id, bot_username):
    """Channel me bot ko add + admin (Post + Edit Messages ON) karo.
    v70 ka invite-then-promote tareeka, ab /mkchannels aur /makeadmin
    dono isi helper se karte hain, taaki ek jagah fix dono jagah lage.
    Returns warn string ("" = success)."""
    if not bot_id:
        return "bot id nahi mila (get_me fail)"
    # v84: can_manage_topics Pyrogram 2.0.106 me maujood hi nahi hai —
    # isi ek galat kwarg se _bot_make_admin har baar TypeError se crash
    # hota tha. Sirf wahi fields rakho jo 2.0.106 jaanta hai.
    from pyrogram.types import ChatPrivileges
    try:
        _priv = ChatPrivileges(
            can_post_messages=True, can_edit_messages=True,
            can_delete_messages=False, can_manage_chat=False,
            can_restrict_members=False, can_promote_members=False,
            can_change_info=False, can_invite_users=False,
            can_pin_messages=True)  # v95: pin-copy ke liye bot ko bhi pin ka haq do
    except TypeError:
        _priv = ChatPrivileges(can_post_messages=True, can_edit_messages=True)
    try:
        await userbot.promote_chat_member(cid, bot_id, privileges=_priv)
        return ""
    except Exception as e1:
        try:
            await userbot.add_chat_members(cid, bot_id)
        except Exception:
            try:
                from pyrogram import raw as _raw
                _bot_peer = await userbot.resolve_peer(bot_username) if bot_username else await userbot.resolve_peer(bot_id)
                _chan_peer = await userbot.resolve_peer(cid)
                await userbot.invoke(_raw.functions.channels.InviteToChannel(
                    channel=_chan_peer, users=[_bot_peer]))
            except Exception:
                pass
        try:
            await userbot.promote_chat_member(cid, bot_id, privileges=_priv)
            return ""
        except Exception as e2:
            return f"bot admin fail: {e2} (pehle try: {e1})"


def _is_allowed(uid: int) -> bool:
    # v172: OWNER_ID set na ho to koi allowed nahi (pehle bot sabke
    # liye khul jata tha). OWNER_ID env set karna zaroori hai.
    if OWNER_ID == 0:
        return False
    if _is_owner(uid):
        return True
    if _sub_remaining(uid) > 0:
        return True  # paid access (expiry tak)
    # Env me explicitly allowed hai to hamesha chalega
    _env_allowed = {int(x) for x in
                    os.environ.get("ALLOWED_USERS", "").replace(" ", "").split(",")
                    if x.isdigit()}
    if uid in _env_allowed:
        return True
    if uid in _load_allowed():
        # v172: premium khatam ho chuka user allowed list me pada ho
        # (purana /premium wahi daal deta tha) to access band rahega.
        _fr = _free_remaining(uid)
        if _fr is not None:
            return _fr > 0  # free trial: quota bacha ho tabhi
        if str(uid) in _load_subs():
            return False  # expired premium — lifetime nahi chalega
        return True  # normal lifetime access
    return False


async def _logout_user(uid):
    # v194: logout par us user ki saari watch band
    try:
        _wd194 = _watch_load()
        if str(uid) in _wd194:
            for _w194 in _wd194[str(uid)]:
                if isinstance(_w194, dict):
                    _w194["enabled"] = False
            _watch_save(_wd194)
    except Exception:
        pass
    c = USER_CLIENTS.pop(uid, None)
    if c is not None:
        # v172: sirf disconnect nahi — Telegram session server par bhi
        # terminate try karo, taaki purana session zinda na rahe.
        try:
            await asyncio.wait_for(c.log_out(), timeout=10)
        except Exception:
            pass
        try:
            await c.disconnect()
        except Exception:
            pass
    # v44: is user ke cached media sessions bhi mar jayenge — saaf kar do
    # (warna stale sessions cache me padi rahengi)
    try:
        _evict_media_sessions(c)
    except Exception:
        pass
    # v172: sessions read-modify-write ek lock me
    def _mut_sess(data):
        data.pop(str(uid), None)
        return data
    _update_store(SESSIONS_FILE, {}, _mut_sess)
    await _backup_now(SESSIONS_FILE)  # v168: pakka backup


_USERBOT_LOCKS = {}  # v172: uid -> asyncio.Lock (do client na banein)


async def get_userbot(uid):
    """Is user ka userbot client lao (per-user session, owner fallback).
    v172: per-user lock — ek hi user ke do kaam ek saath shuru hue to
    same session se do client nahi banenge (AUTH_KEY_DUPLICATED risk)."""
    if uid in USER_CLIENTS:
        return USER_CLIENTS[uid]
    _lock = _USERBOT_LOCKS.setdefault(uid, asyncio.Lock())
    async with _lock:
        if uid in USER_CLIENTS:
            return USER_CLIENTS[uid]
        return await _get_userbot_locked(uid)


async def _get_userbot_locked(uid):
    global _OWNER_UB_STARTED
    sessions = _load_json(SESSIONS_FILE, {})
    sess = sessions.get(str(uid))
    if sess:
        c = Client(
            f"user_{uid}",
            api_id=API_ID,
            api_hash=API_HASH,
            session_string=sess,
            workers=CLIENT_WORKERS,
            sleep_threshold=60,
        )
        try:
            await asyncio.wait_for(c.start(), timeout=20.0)
        except Exception as e:
            print(f"userbot start failed for {uid}: {e}", flush=True)
            return None
        _install_fast_upload(c)
        _install_bold(c)  # v167: dest card bhi bold
        USER_CLIENTS[uid] = c
        return c
    # Owner fallback: sirf ASLI owner ke liye. Pehle OWNER_ID set na hone
    # par (open mode) HAR user owner ka global userbot use kar leta tha —
    # strangers apni batch owner ke account se chalate the, jisse us
    # account par download flood/restriction ka poora risk aa jata tha.
    if user is not None and OWNER_ID != 0 and uid == OWNER_ID:
        if not _OWNER_UB_STARTED:
            try:
                await asyncio.wait_for(user.start(), timeout=20.0)
                _OWNER_UB_STARTED = True
            except Exception as e:
                print(f"owner userbot start failed: {e}", flush=True)
                return None
        return user
    return None


# --- KOYEB HEALTH CHECK WEB SERVER ---
async def health_check(request):
    return web.Response(text="⚡ VILLAN Restricted Bot is Active!")


async def start_web_server():
    server = web.Application()
    server.router.add_get("/", health_check)
    runner = web.AppRunner(server)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"🌐 Health server running on port {PORT}", flush=True)


# --- FORMATTING UTILITIES ---
def humanbytes(size):
    if not size:
        return "0 B"
    power = 2**10
    n = 0
    units = ["B", "KB", "MB", "GB", "TB"]
    while size > power:
        size /= power
        n += 1
    return f"{size:.2f} {units[n]}"


def _bold_text(text):
    """Extracted caption/text ko BOLD me convert karo (HTML mode).
    HTML me sirf <, >, & escape karne padte hain — koi visible
    backslash nahi dikhega. Content same rahega, sirf bold dikhega."""
    if not text:
        return text
    # HTML special chars escape karo
    text = text.replace("&", "&amp;")
    text = text.replace("<", "&lt;")
    text = text.replace(">", "&gt;")
    return f"<b>{text}</b>"


def _clip_caption(cap):
    """v172: caption Telegram ki 1024 limit par kaato (bold tag bacha kar)."""
    if not cap or len(cap) <= 1024:
        return cap or ""
    if cap.startswith("<b>") and cap.endswith("</b>"):
        return "<b>" + cap[3:-4][:1017] + "</b>"
    return cap[:1024]


def _clip_text(text):
    """v172: text Telegram ki 4096 limit par kaato."""
    if not text or len(text) <= 4096:
        return text or ""
    return text[:4096]


def time_formatter(milliseconds: int) -> str:
    seconds, milliseconds = divmod(int(milliseconds), 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if seconds:
        parts.append(f"{seconds}s")
    return ", ".join(parts) if parts else "0s"


def _heart_bar(pct):
    """v186: heart wala progress bar — ❤️ bhara, 🤍 khali, kul 10,
    beech me space (user ke chune design jaisa). 60% par 6 heart."""
    pct = max(0.0, min(100.0, float(pct or 0)))
    full = 10 if pct >= 100 else min(9, int(pct // 10))
    return " ".join(["❤️"] * full + ["🤍"] * (10 - full))


def _red_bar(pct):
    # v186: purana naam sirf compatibility ke liye — ab heart bar hai
    return _heart_bar(pct)


def _circle_bar(pct):
    # v186: purana naam sirf compatibility ke liye — ab heart bar hai
    return _heart_bar(pct)


def get_progress_bar(percentage):  # v186: heart ❤️ bar
    return _heart_bar(percentage)


_CARD_EDIT_LOG198 = [0.0]


async def safe_edit(msg, text, reply_markup=None):
    """Parallel tasks me edit conflict/FloodWait aaye to silently skip.
    Returns True agar edit lag gaya, warna False.
    v173: reply_markup diya ho to card ke button edit ke baad bhi rahenge."""
    try:
        if reply_markup is not None:
            await msg.edit_text(text, parse_mode=enums.ParseMode.MARKDOWN,
                                reply_markup=reply_markup)
        else:
            await msg.edit_text(text, parse_mode=enums.ParseMode.MARKDOWN)
        return True
    except Exception as _e198:
        # v199: fail log 60s me ek baar hi, FloodWait me log na bhare
        _fw200 = _flood_seconds(str(_e198))
        if _fw200:
            asyncio.create_task(_flood_notify199(
                _fw200, "card edit par rok, kaam peeche chal raha hai"))
        if "MESSAGE_NOT_MODIFIED" not in str(_e198).upper() \
                and time.time() - _CARD_EDIT_LOG198[0] > 60:
            _CARD_EDIT_LOG198[0] = time.time()
            print(f"[CARD-EDIT] fail: {type(_e198).__name__}: "
                  f"{str(_e198)[:120]}", flush=True)
        # v193 fix: ek bot dusre bot ka message edit nahi kar sakta,
        # isliye worker apna alag status message bhejta hai aur
        # aage ke update usi ko edit karta hai (chat-wise ek hi).
        # Worker ko us chat me admin hona chahiye, warna chup-chaap
        # fail — purana behaviour, bot nahi girega.
        _w193 = _WORKER193[0]
        if _w193 is not None:
            try:
                _cid193 = msg.chat.id
                _wid193 = _WORKER_MSG193.get(_cid193)
                if _wid193:
                    await _w193.edit_message_text(
                        _cid193, _wid193, text,
                        parse_mode=enums.ParseMode.MARKDOWN)
                else:
                    _wm193 = await _w193.send_message(
                        _cid193,
                        "🤖 **Worker bot status** (main bot par "
                        "FloodWait hai)\n\n" + text,
                        parse_mode=enums.ParseMode.MARKDOWN)
                    _WORKER_MSG193[_cid193] = _wm193.id
                return True
            except Exception:
                _WORKER_MSG193.pop(msg.chat.id, None)
                return False
        return False


async def finish_status(status_msg, text):
    """Aakhri report SIRF EK BAAR dikhao (v80 fix).
    Pehle ye 2 baar aata tha: safe_edit se status message edit hota tha
    AUR message_reply se wahi text naya message ban ke aa jata tha.
    Ab edit lag gaya to naya message nahi bheja jayega; edit fail ho
    (message delete ho gaya, ya edit block ho gaya) tabhi ek naya
    message bheja jayega, taaki report kabhi gayab na ho."""
    if await safe_edit(status_msg, text):
        return
    await message_reply(status_msg, text)


# --- v177: AAJ KITNI FILE COPY HUI (owner /stats ke liye) ---
# Counter v177 se ginna shuru hoga (purana hisaab code me tha hi nahi).
# BatchStats.ok badhte hi yahan jud jata hai; file me thodi-thodi der
# me save hota hai (har file par fsync = slow).
_DAILY_STATS_FILE = os.path.join(DATA_DIR, "daily_stats.json")
_DAILY_CACHE = [None]
_DAILY_LAST_SAVE = [0.0]


def _ist_today():
    """Aaj ki tareekh IST (UTC+5:30) me — host ka timezone kuch bhi ho."""
    return time.strftime("%Y-%m-%d", time.gmtime(time.time() + 19800))


def _daily_load():
    if _DAILY_CACHE[0] is None:
        data = _load_json(_DAILY_STATS_FILE, {})
        _DAILY_CACHE[0] = data if isinstance(data, dict) else {}
    if _DAILY_CACHE[0].get("date") != _ist_today():
        _DAILY_CACHE[0]["date"] = _ist_today()
        _DAILY_CACHE[0]["copied"] = 0
    return _DAILY_CACHE[0]


def _daily_add(n):
    try:
        n = int(n)
        if n <= 0:
            return
        data = _daily_load()
        data["copied"] = int(data.get("copied", 0)) + n
        data["total_copied"] = int(data.get("total_copied", 0)) + n
        if time.time() - _DAILY_LAST_SAVE[0] >= 10:
            _DAILY_LAST_SAVE[0] = time.time()
            _save_json(_DAILY_STATS_FILE, data, backup=False)
    except Exception:
        pass


def _daily_stats():
    data = _daily_load()
    return int(data.get("copied", 0)), int(data.get("total_copied", 0))


# --- BATCH STATS (poore batch ka live hisaab) ---
class _SkipActivity198(Exception):
    pass


class BatchStats:
    def __init__(self, total, uid=None):
        self.total = total
        self.uid = uid  # v173: control button / status ke liye
        self.done = 0
        self._ok = 0
        self._ok_counted = 0  # v177: daily counter me kitna jud chuka
        self.fail = 0
        self.skipped = 0  # v173: completion report ke liye
        self.skip_empty = 0  # v181: khali/deleted/service skip
        self.skip_duplicate = 0  # v181: pehle copy ho chuki (dedup) skip
        self.skip_other = 0  # v181: folder-filter/skip-folder wagera
        self.failed_ids = []  # v142
        self.start = time.time()
        self.lock = asyncio.Lock()
        self._last_status_update = 0
        self.activity = "⏳ Shuru ho raha hai..."  # v153 live activity
        self.activity_time = time.time()
        # v173: abhi chal rahi file ka live hisaab (pinned card ke liye)
        self.cur_op = ""        # "📥 Download" / "📤 Upload"
        self.cur_done = 0       # is file ke kitne bytes ho gaye
        self.cur_total = 0      # is file ke total bytes
        self.cur_speed = 0      # bytes/sec (per second speed)
        # v174: Downloading aur Uploading ke ALAG live bar. Prefetch me
        # agli file download aur current file upload ek saath ho sakta
        # hai, isliye dono ka file/bytes/speed alag rakho.
        self.dl_file = ""
        self.dl_done = 0
        self.dl_total = 0
        self.dl_speed = 0
        self.dl_updated = 0
        self.ul_file = ""
        self.ul_done = 0
        self.ul_total = 0
        self.ul_speed = 0
        self.ul_updated = 0
        self.folder = ""        # abhi chal raha folder (clone)
        if uid is not None:
            LIVE_STATS[uid] = self  # v173

    @property
    def ok(self):
        return self._ok

    @ok.setter
    def ok(self, value):
        # v177: ok badha to utni files aaj ke counter me jod do.
        # Clone me ok baar-baar set hota hai (copied ki value), isliye
        # sirf badha hua hissa gino, dobara nahi.
        self._ok = int(value)
        if self._ok > self._ok_counted:
            _daily_add(self._ok - self._ok_counted)
            self._ok_counted = self._ok


def _set_activity(stats, text):  # v160
    if stats is None:
        return
    try:
        stats.activity = text
        stats.activity_time = time.time()
    except Exception:
        pass


async def _wait_activity(stats, seconds, text):  # v160: wait bhi dikhe
    left = float(seconds)
    while left > 0:
        _set_activity(stats, f"{text} ({int(left)}s)")
        step = min(1.0, left)
        await asyncio.sleep(step)
        left -= step


def _control_kb(uid, skip_folder=False):
    """v173: chal rahe kaam ke card par dabane wale button —
    Pause/Resume, Cancel, Status (command type karna nahi padega)."""
    _paused_load()
    _pr = ("▶️ Resume", "ctrl_unpause") if uid in PAUSED_USERS else ("⏸️ Pause", "ctrl_pause")
    _rows = [[InlineKeyboardButton(_pr[0], callback_data=_pr[1]),
              InlineKeyboardButton("🛑 Cancel", callback_data="ctrl_cancel")],
             [InlineKeyboardButton("🔄 Refresh", callback_data="ctrl_refresh"),
              InlineKeyboardButton("🔁 Failed Retry", callback_data="ctrl_failed_retry")]]
    if skip_folder:
        _rows.append([InlineKeyboardButton("⏭️ Skip current folder",
                                           callback_data="skipfolder")])
    return InlineKeyboardMarkup(_rows)


# v185: user wala progress design — brand MR. VILLAIN, ek laal
# ❤️ bar, tree block (╭━━━━❰ᴘʀᴏɢʀᴇss ʙᴀʀ❱━➣ ... ╰━━━➣),
# sab text bold (global bold wrap + unicode bold header).
_TREE_TOP = "╭━━━━❰ᴘʀᴏɢʀᴇss ʙᴀʀ❱━➣"
_TREE_TOP_BOT = "╭━━━━❰ᴠɪʟʟᴀɪɴ ʙᴏᴛ❱━➣"
_TREE_BOT = "╰━━━━━━━━━━━━━━━➣"
_RG_BOLD = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
    "".join(chr(c) for c in range(0x1D5D4, 0x1D5EE))
    + "".join(chr(c) for c in range(0x1D5EE, 0x1D608))
    + "".join(chr(c) for c in range(0x1D7EC, 0x1D7F6)))


def _rg(s):
    """v175: Royal Gold bold unicode font (𝗠𝗥. 𝗩𝗜𝗟𝗟𝗔𝗜𝗡 jaisa)."""
    return (str(s) if s is not None else "").translate(_RG_BOLD)


def _rg_header():
    """v185: card ke upar wala brand header."""
    return ["😈 " + _rg("MR. VILLAIN 2.0")]


def _rg_bar(pct, block=None):
    """v186: heart ❤️ bar. block wala purana rang argument
    ab use nahi hota."""
    return _heart_bar(pct)


def _rg_name(name, limit=28):
    """v184: file/folder naam card par safe aur chhota — lamba
    naam kaat kar dikhega, design nahi todega."""
    safe = str(name or "file").replace("`", "'").replace("\n", " ")
    if len(safe) > limit:
        safe = safe[:limit - 3] + "..."
    return f"`{safe}`"


def _msg_unique_key(m):
    """v175: message ki pehchan — media ka file_unique_id, warna text.
    Partial forward me hide_sender_name ki wajah se forward_from_message_id
    aksar nahi milta; is pehchan se pata chalega kaunsi file dest me
    ja chuki hai, taaki ek-ek wale raste par duplicate na aaye."""
    for _attr in ("document", "video", "audio", "voice", "video_note",
                  "photo", "sticker", "animation"):
        _obj = getattr(m, _attr, None)
        _uid = getattr(_obj, "file_unique_id", None) if _obj else None
        if _uid:
            return ("media", _uid)
    _txt = (getattr(m, "text", None) or "").strip()
    if _txt:
        return ("text", _txt)
    return None


def _forwarded_source_ids(sent_list, source_msgs):
    """v175: bheje gaye messages se source IDs pehchano (partial
    forward ke baad duplicate rokne ke liye)."""
    _by_key = {}
    for _m in source_msgs or []:
        if _m is None:
            continue
        _k = _msg_unique_key(_m)
        if _k:
            _by_key.setdefault(_k, []).append(_m.id)
    _found = set()
    for _x in sent_list or []:
        _sid = getattr(_x, "forward_from_message_id", None)
        if isinstance(_sid, int):
            _found.add(_sid)
            continue
        _k = _msg_unique_key(_x)
        if _k and _by_key.get(_k):
            _found.add(_by_key[_k].pop(0))
    return _found


def _md_escape(text):
    """v177: card ke plain text me markdown wale nishan band karo,
    warna edit fail hokar card atak jayega."""
    return re.sub(r"([*_`\[\]])", r"\\\1", str(text or ""))


def _box_lines(title, body_lines):
    """v185: welcome/completion/stats jaise card bhi user wale
    tree design me — brand upar, phir ╭━━━━❰ᴠɪʟʟᴀɪɴ ʙᴏᴛ❱━➣
    block ke andar ┣⪼ wali lines. Sab text bold (global bold
    wrap poore message par bold lagata hai)."""
    _t = (title or "").strip()
    lines = ["😈 " + _rg("MR. VILLAIN 2.0")]
    if _t and _t.lower() not in ("uploader", "pro turbo transfer"):
        lines.append("⚡ " + _rg(_t.upper()))
    lines.append(_TREE_TOP_BOT)
    for _raw in body_lines or []:
        if _raw is None:
            continue
        for _sub in str(_raw).split("\n"):
            if not _sub.strip():
                continue  # v185: khaali line tree me nahi dikhegi
            lines.append(f"┣⪼ {_sub}")
    lines.append(_TREE_BOT)
    return "\n".join(lines)


def _card_name(name, limit=28):
    """v185: folder/file naam card par safe aur chhota — lamba
    naam kaat kar dikhega, design nahi todega."""
    safe = str(name or "—").replace("`", "'").replace("\n", " ").strip()
    if len(safe) > limit:
        safe = safe[:limit - 3] + "..."
    return _md_escape(safe)


def _card_size(size_b):
    """v185: size user ke design jaisa — 323.0 MB | 1.17 GB."""
    size_b = max(float(size_b or 0), 0.0)
    if size_b >= 1073741824:
        return f"{size_b / 1073741824:.2f} GB"
    if size_b >= 1048576:
        return f"{size_b / 1048576:.1f} MB"
    if size_b >= 1024:
        return f"{size_b / 1024:.1f} KB"
    return f"{int(size_b)} B"


def _progress_card_text(op, icon, folder, fname, done_b, total_b,
                        speed_b, stats=None, extra_lines=None,
                        size_text=None, eta_text=None):
    """v185: user wala progress card — brand apna (MR. VILLAIN),
    ek hi heart ❤️ bar space ke saath, tree block ke andar
    folder/file/size/%/speed/time, aur aakhir me kitna ho gaya
    kitna bacha hai wali line. Sab text bold."""
    total_b = max(float(total_b or 0), 0.0)
    done_b = max(0.0, min(float(done_b or 0), total_b)) if total_b else 0.0
    pct = (done_b * 100 / total_b) if total_b else 0.0
    speed_b = float(speed_b or 0)
    if eta_text is None:
        _left_b = max(total_b - done_b, 0)
        eta_text = (time_formatter(int(_left_b / speed_b) * 1000)
                    if speed_b > 0 else ("0s" if _left_b == 0 else "—"))
    if size_text is None:
        size_text = f"{_card_size(done_b)} | {_card_size(total_b)}"
    lines = [
        "😈 " + _rg("MR. VILLAIN 2.0"),
        f"{icon} " + _rg(op),
        "",
        _red_bar(pct),
        _TREE_TOP,
    ]
    if folder:
        lines.append(f"┣⪼ 📂 : {_card_name(folder)}")
    lines.append(f"┣⪼ 🎬 : {_card_name(fname)}")
    if size_text:
        lines.append(f"┣⪼ 🗂️ : {size_text}")
    lines += [
        f"┣⪼ ⏳️ : {pct:.2f}%",
        f"┣⪼ 🚀 : {speed_b / 1048576:.2f} MB/s",
        f"┣⪼ ⏱️ : {eta_text}",
    ]
    for _extra in extra_lines or []:
        if _extra:
            lines.append(f"┣⪼ {_extra}")
    if stats is not None and getattr(stats, "total", 0):
        _bacha = max(int(stats.total) - int(stats.done), 0)
        lines.append(f"┣⪼ ✅ : {int(stats.ok)} ho gaya | {_bacha} bacha hai")
    lines.append(_TREE_BOT)
    return "\n".join(lines)


def _status_card_text(stats, title="PRO TURBO TRANSFER"):
    """v185: pinned status card user wale design me — sirf EK
    heart ❤️ bar (chal raha download ya upload), live speed/
    baki time, aur ho gaya/bacha line. Batch aur clone dono
    yahi use karte hain."""
    now = time.time()
    done, ok, fail, total = stats.done, stats.ok, stats.fail, stats.total
    skipped = getattr(stats, "skipped", 0)
    elapsed = max(now - stats.start, 1)
    remaining = max(total - done, 0)
    per_file = elapsed / max(done, 1)
    eta_str = time_formatter(int(remaining * per_file) * 1000) if done > 0 else "—"

    _dl_total = getattr(stats, "dl_total", 0) or 0
    _ul_total = getattr(stats, "ul_total", 0) or 0
    _dl_done = getattr(stats, "dl_done", 0) or 0
    _ul_done = getattr(stats, "ul_done", 0) or 0
    _dl_age = now - (getattr(stats, "dl_updated", 0) or 0)
    _ul_age = now - (getattr(stats, "ul_updated", 0) or 0)
    # v185: card par sirf EK progress bar — jo kaam chal raha hai
    # usi ka. Upload chal raha ho to wahi dikhega (peeche prefetch
    # download ka alag bar nahi), warna downloading ka bar.
    _ul_active = bool(_ul_total and _ul_done < _ul_total and _ul_age <= 20)
    _dl_active = bool(_dl_total and _dl_done < _dl_total and _dl_age <= 20)
    _extra = []
    _paused189 = getattr(stats, "uid", None) in PAUSED_USERS
    if _paused189:
        # v189: pause ho to sabse upar saaf dikhao, WORKING ke peeche
        # chhupa na rahe — /unpause se chalega.
        _extra.append("⏸ : PAUSED — chalane ke liye /unpause bhejo")
    if fail or skipped:
        _extra.append(f"❌ : {fail} fail | {skipped} skip")
    _act = getattr(stats, "activity", "") or ""
    _act_short = _act if len(_act) <= 34 else _act[:31] + "..."
    # Activity line tabhi, jab rukawat wali baat ho
    # (FloodWait/wait/skip) — warna bar ke saath dohra nahi dikhega.
    if _act and any(_k in _act for _k in ("FloodWait", "wait", "Skip",
                                          "skip", "ruka", "⏸", "⚠️",
                                          "🔒", "🔁")):
        _extra.append(f"🔴 : {_md_escape(_act_short)}")
    _folder = getattr(stats, "folder", "")
    if _ul_active or (_ul_total and _ul_age <= 20 and not _dl_active):
        return _progress_card_text(
            "UPLOADING", "📤", _folder, getattr(stats, "ul_file", ""),
            _ul_done, _ul_total, getattr(stats, "ul_speed", 0),
            stats=stats, extra_lines=_extra)
    if _dl_active or (_dl_total and _dl_age <= 20):
        return _progress_card_text(
            "DOWNLOADING", "📥", _folder, getattr(stats, "dl_file", ""),
            _dl_done, _dl_total, getattr(stats, "dl_speed", 0),
            stats=stats, extra_lines=_extra)
    if getattr(stats, "cur_total", 0):
        _is_dl = "Download" in (stats.cur_op or "")
        return _progress_card_text(
            "DOWNLOADING" if _is_dl else "UPLOADING",
            "📥" if _is_dl else "📤", _folder,
            getattr(stats, "ul_file", "") or getattr(stats, "dl_file", ""),
            stats.cur_done, stats.cur_total, stats.cur_speed or 0,
            stats=stats, extra_lines=_extra)
    # v185: transfer na chal raha ho (scan/direct copy) tab bhi
    # ek hi bar — poore kaam ka %, size ki jagah files ka hisaab.
    return _progress_card_text(
        "PAUSED" if _paused189 else "WORKING",
        "⏸" if _paused189 else "⚡", _folder,
        _act_short if (_act and len(_act) <= 34) else (_act[:31] + "..." if _act else "—"),
        done, total, getattr(stats, "cur_speed", 0) or 0,
        stats=stats, extra_lines=_extra,
        size_text="",
        eta_text=("~" + eta_str) if eta_str != "—" else "—")


def _completion_text(stats, title="Transfer Complete!"):
    """v185: completion report bhi user wale design me — full
    laal bar, tree block ke andar total/ho gaya/bacha/fail/skip/
    time, skip ki wajah aur reh gayi file IDs."""
    _elapsed = max(time.time() - stats.start, 0)
    _bacha = max(int(stats.total) - int(stats.ok), 0)
    lines = [
        "😈 " + _rg("MR. VILLAIN 2.0"),
        "✅ " + _rg(str(title).upper().replace("!", "")),
        "",
        _red_bar(100),
        _TREE_TOP,
        f"┣⪼ 🗂️ : {stats.total} files",
        "┣⪼ ⏳️ : 100.00%",
        f"┣⪼ ⏱️ : {time_formatter(int(_elapsed) * 1000)}",
        f"┣⪼ ❌ : {stats.fail} fail | {getattr(stats, 'skipped', 0)} skip",
    ]
    _sk181 = getattr(stats, "skipped", 0) or 0
    if _sk181:  # v181: skip ki wajah saaf dikhao
        _se181 = getattr(stats, "skip_empty", 0) or 0
        _sd181 = getattr(stats, "skip_duplicate", 0) or 0
        _so181 = getattr(stats, "skip_other", 0) or 0
        if _se181 + _sd181 + _so181 < _sk181:
            _so181 += _sk181 - (_se181 + _sd181 + _so181)
        if _se181:
            lines.append(f"┣⪼ ⏭ : khali/deleted {_se181}")
        if _sd181:
            lines.append(f"┣⪼ ⏭ : duplicate {_sd181}")
        if _so181:
            lines.append(f"┣⪼ ⏭ : dusra/folder {_so181}")
    _failed = sorted({int(x) for x in getattr(stats, "failed_ids", [])})
    if _failed:  # reh gayi files report me saaf, numberwise
        for _i185 in range(0, min(len(_failed), 20), 5):
            lines.append("┣⪼ ❌ : reh gayi IDs " + ", ".join(
                str(x) for x in _failed[_i185:_i185 + 5]))
        if len(_failed) > 20:
            lines.append(f"┣⪼ ❌ : ... (+{len(_failed) - 20} aur)")
    lines.append(f"┣⪼ ✅ : {int(stats.ok)} ho gaya | {_bacha} bacha hai")
    lines.append(_TREE_BOT)
    return "\n".join(lines)


async def _update_batch_status(status_msg, stats, force=False,
                               title="PRO TURBO TRANSFER", skip_folder=False):  # v173
    """Pinned batch status message ko live update karo.
    v173: har 1 sec me max 1 edit, card par control button bhi rahenge,
    aur abhi chal rahi file ka hua/baki/speed bhi dikhega."""
    now = time.time()
    _min_gap = max(3.0, float(PROGRESS_EVERY))
    async with stats.lock:
        if not force and (now - stats._last_status_update) < _min_gap:
            return
        stats._last_status_update = now
    _kb = (_control_kb(stats.uid, skip_folder=skip_folder)
           if getattr(stats, "uid", None) else None)
    await safe_edit(status_msg, _status_card_text(stats, title=title),
                    reply_markup=_kb)

# --- LIVE PROGRESS TRACKER (file + batch dashboard) ---
async def _premium_card(uid, bot_client=None):
    """⚜️ ᴘʀᴇᴍɪᴜᴍ ᴜꜱᴇʀ ᴅᴀᴛᴀ card — plan/premium check ke liye."""
    try:
        _u = await bot_client.get_users(uid) if bot_client else None
        _name = (_u.first_name if _u and _u.first_name else "User")
    except Exception:
        _name = "User"
    if _is_owner(uid):
        _tl, _ed, _et = "Lifetime 👑", "—", "—"
    elif _sub_remaining(uid) > 0:
        # v172: active premium pehle — allowed list me pada premium
        # user "Lifetime" nahi dikhega, asli expiry dikhegi.
        _rem = _sub_remaining(uid)
        if True:
            _d, _h = int(_rem // 86400), int((_rem % 86400) // 3600)
            _m = int((_rem % 3600) // 60)
            _tl = f"{_d} ᴅᴀʏꜱ, {_h} ʜᴏᴜʀꜱ, {_m} ᴍɪɴᴜᴛᴇꜱ"
            _exp = time.time() + _rem
            _ed = time.strftime("%d-%m-%Y", time.localtime(_exp))
            _et = time.strftime("%I:%M:%S %p", time.localtime(_exp))
    elif _free_remaining(uid):
        _tl, _ed, _et = f"Free trial ({_free_remaining(uid)} bache)", "—", "—"  # v172
    elif _is_allowed(uid) and _free_remaining(uid) is None:
        _tl, _ed, _et = "Lifetime ✅", "—", "—"  # v172: asli lifetime hi
    else:
        _tl, _ed, _et = "Expired ❌", "—", "—"
    # v185: premium card bhi tree design ke andar; lamba naam
    # kaat kar, markdown nishan band karke — block na tode
    _name184 = _md_escape(str(_name)[:24])
    return _box_lines("", [
        "**⚜️ ᴘʀᴇᴍɪᴜᴍ ᴜꜱᴇʀ ᴅᴀᴛᴀ :**",
        "",
        f"**👤 ᴜꜱᴇʀ : {_name184}**",
        f"**⚡ ᴜꜱᴇʀ ɪᴅ : {uid}**",
        f"**⏰ ᴛɪᴍᴇ ʟᴇꜰᴛ : {_tl}**",
        f"**⌛️ ᴇxᴘɪʀʏ ᴅᴀᴛᴇ : {_ed}**",
        f"**⏱️ ᴇxᴘɪʀʏ ᴛɪᴍᴇ : {_et}**",
    ])


# v118: abhi edit ho rahe messages (id) — overlap rokne ke liye.
_EDITING = set()


async def _edit_async(msg, text):
    """progress_bar ka edit background me — upload/download iska wait na kare.
    Ek message par ek hi edit in-flight; dusra tick skip hoga (agla tick
    phir try karega). safe_edit khud exceptions pakadta hai, isliye task
    kabhi raise nahi karega."""
    _k = id(msg)
    if _k in _EDITING:
        return
    _EDITING.add(_k)
    try:
        await safe_edit(msg, text)
    finally:
        _EDITING.discard(_k)


async def progress_bar(
    current, total, message, start_time, last_update, action_title,
    stats=None, uid=None, bot_client=None, dest_msg=None
):
    """Premium style progress bar (screenshot wala design)."""
    if message is None and dest_msg is None and stats is None:
        return  # v164: card na ho tab bhi activity likhni hai
    now = time.time()
    if (now - last_update[0]) < PROGRESS_EVERY and current != total:
        return
    last_update[0] = now
    # v115 SMOOTH: har asli edit par tick +1 — frame hamesha agla aayega.
    _ANIM_TICK[0] += 1
    _tick = _ANIM_TICK[0]

    elapsed_time = max(now - start_time, 0.001)
    speed = current / elapsed_time
    percentage = (current * 100 / total) if total > 0 else 0

    # v113/v121: ANIMATED FRAME — Spinner header + footer dots (5 dots har
    # side, bari bari ping-pong blink). Poora 14-line card (user ke paste
    # jaisa). Har line _fancy() se guzarti hai, isliye saare akshar +
    # number bold dikhte hain. Numbers sab asli hain (bytes/speed/ETA/
    # counts).
    # v185: heart ❤️ bar (_progress_card_text banata hai)

    remaining_bytes = max(total - current, 0)
    time_left = round(remaining_bytes / speed) if speed > 0 else 0

    # Message ID nikalo (action_title me "ID `123`" format me hai)
    _mid = re.search(r"ID `(\d+)`", action_title or "")
    mid_str = _mid.group(1) if _mid else "—"
    # v174: action title ke aakhir me "• file naam" ho to wahi naam
    # card par dikhao; na ho to ID se pehchan rakho.
    _fname = ""
    _title_parts = [x.strip() for x in (action_title or "").split("•")]
    if len(_title_parts) > 2:
        _fname = _title_parts[-1].strip(" `")
    if not _fname:
        _fname = f"ID {mid_str}"

    # UPLOADING ya DOWNLOADING
    op = "UPLOADING" if "Upload" in (action_title or "") else "DOWNLOADING"
    if stats is not None:  # v153: status card par live kaam dikhe
        try:
            if "Streaming" in (action_title or ""):
                # v198: streaming ki apni activity line mat mitao,
                # sirf live bytes/speed taaza karo
                stats.cur_op = "📤 Upload"
                stats.cur_done = current
                stats.cur_total = total
                stats.cur_speed = speed
                stats.ul_done = current
                stats.ul_total = total
                stats.ul_speed = speed
                stats.ul_updated = now
                stats.activity_time = now
                raise _SkipActivity198
            stats.activity = (f"{'📤 Upload' if op == 'UPLOADING' else '📥 Download'} "
                              f"{percentage:.0f}% ({humanbytes(current)}/{humanbytes(total)}) "
                              f"• {humanbytes(speed)}/s "
                              f"• bacha ~{time_formatter(time_left * 1000)}")
            stats.activity_time = now
            # v173: pinned card ke liye live bytes/speed (per second)
            stats.cur_op = "📤 Upload" if op == "UPLOADING" else "📥 Download"
            stats.cur_done = current
            stats.cur_total = total
            stats.cur_speed = speed
            # v174: alag Downloading/Uploading bar ka live data
            if op == "UPLOADING":
                stats.ul_file = _fname
                stats.ul_done = current
                stats.ul_total = total
                stats.ul_speed = speed
                stats.ul_updated = now
            else:
                stats.dl_file = _fname
                stats.dl_done = current
                stats.dl_total = total
                stats.dl_speed = speed
                stats.dl_updated = now
        except Exception:
            pass

    # v185: destination card bhi user wale design me — ek laal
    # ❤️ bar, tree block, ho gaya/bacha line (pinned card jaisa).
    _extra185 = []
    if stats is not None and (stats.fail or getattr(stats, "skipped", 0)):
        _extra185.append(
            f"❌ : {stats.fail} fail | {getattr(stats, 'skipped', 0)} skip")
    _text = _progress_card_text(
        op, "📤" if op == "UPLOADING" else "📥",
        getattr(stats, "folder", "") if stats is not None else "",
        _fname, current, total, speed,
        stats=stats, extra_lines=_extra185)
    # v118 SPEED: beech wale edits background me — upload inka wait na kare.
    # Aakhri edit (100%) await karo, taaki wo "✅ Sent" se pehle pakka lage.
    # v200: card live edit BAND — beech me edit nahi, flood nahi.
    # Details Refresh button dabane par aur khatam ki report me milengi.
    pass


def parse_tg_link(link: str):
    regex = r"https://t\.me/(?:c/(\d+)|([a-zA-Z0-9_]+))/(?:(\d+)/)?(\d+)"
    match = re.search(regex, link)
    if not match:
        return None, None
    chat_id = int(f"-100{match.group(1)}") if match.group(1) else match.group(2)
    message_id = int(match.group(4))
    return chat_id, message_id


# --- PHASE 1: DOWNLOAD (parallel, tez) ---
async def _fetch_with_warmup(user_client, src_chat, msg_id):
    """get_messages karo. Peer resolve na ho ('Peer id invalid') to dialogs
    sync karke peer cache warm karo aur ek baar retry karo."""
    try:
        return await asyncio.wait_for(
            user_client.get_messages(src_chat, msg_id), timeout=60)  # v190
    except PeerIdInvalid:
        pass
    except ValueError as e:
        # Purana Pyrogram naye bade channel IDs par ValueError deta hai
        if "Peer id invalid" not in str(e):
            raise
    try:
        await asyncio.wait_for(user_client.get_dialogs(limit=500), timeout=60)  # v190 hang fix
    except Exception as e:
        print(f"dialog warmup failed: {e}", flush=True)
    return await asyncio.wait_for(
        user_client.get_messages(src_chat, msg_id), timeout=60)  # v190


async def _fetch_chunk(user_client, src_chat, id_chunk):
    """v40 SPEED: ek hi get_messages call me poore chunk ka metadata lao.
    Pehle har message ke liye alag request thi (100 files = 100 requests,
    har ek par FloodWait ka risk + ~100-300ms latency). Ab 100 files = 1
    request. Returns: {msg_id: Message} | None (chunk fail — per-id
    fallback chalega) | 'BREAK' (channel access hi nahi hai)."""
    if not user_client:
        return None
    last_err = None
    for attempt in range(3):
        try:
            msgs = await asyncio.wait_for(
                user_client.get_messages(src_chat, list(id_chunk)),
                timeout=90)  # v152: scan hang na ho
            if not isinstance(msgs, list):  # v175: single message guard
                msgs = [msgs] if msgs else []
            out = {}
            for m in msgs:
                if m and not m.empty and m.id:
                    out[m.id] = m
            return out
        except FloodWait as e:
            print(f"FloodWait on chunk fetch: {e.value}s "
                  f"(attempt {attempt+1}/3)", flush=True)
            if not await _flood_sleep(e.value):  # v172: cap
                return None
            last_err = e
        except (TimeoutError, asyncio.TimeoutError, ConnectionError) as e:
            last_err = e
            print(f"Transient chunk fetch error (attempt {attempt+1}/3): {e}",
                  flush=True)
            await asyncio.sleep(2 * (attempt + 1))
        except (ChannelPrivate, ChatAdminRequired, UserNotParticipant):
            return "BREAK"
        except (PeerIdInvalid, ValueError) as e:
            if isinstance(e, ValueError) and "Peer id invalid" not in str(e):
                return None
            # Peer cache cold hai — dialogs sync karke warm karo, retry
            try:
                await asyncio.wait_for(user_client.get_dialogs(limit=500), timeout=60)  # v190 hang fix
            except Exception as de:
                print(f"dialog warmup failed: {de}", flush=True)
            last_err = e
        except Exception as e:
            last_err = e
            print(f"Chunk fetch error (attempt {attempt+1}/3): {e}", flush=True)
            await asyncio.sleep(1)
    print(f"Chunk fetch failed after 3 attempts: {last_err}", flush=True)
    return None


# v126: NO MEDIA/TEXT ka asal reason batch ke log me hi dikhao. User ne
# bataya video Telegram me CHALTA hai par bot ko nahi dikhta, aur PDF
# nikal jata hai — iska matlab video ka media type hi alag hai. /check
# (v125) se pata chalta, par user ko alag command chalana padta hai.
# Isliye fetch_one jab NO MEDIA/TEXT de to pehli baar (har source ke
# liye sirf ek baar) raw API se asal media type nikal kar log karo.
_RAW_MEDIA_CHECKED = set()


async def _fetch_raw_message(user_client, src_chat, msg_id):
    """Telegram Raw API se original message lao.

    Pyrogram ka high-level parser naye media/entity types ko kabhi-kabhi
    expose nahi karta. Raw object me original message text/caption aur
    entities alag se mil sakte hain. Is function ka result sirf inspection
    ke liye hai; unsupported media ko unlock/download nahi karta.
    """
    if user_client is None:
        return None
    from pyrogram import raw as _praw

    peer = await user_client.resolve_peer(src_chat)
    if isinstance(peer, _praw.types.InputPeerChannel):
        rpc = _praw.functions.channels.GetMessages(
            channel=peer,
            id=[_praw.types.InputMessageID(id=int(msg_id))],
        )
    else:
        rpc = _praw.functions.messages.GetMessages(
            id=[_praw.types.InputMessageID(id=int(msg_id))],
        )
    result = await user_client.invoke(rpc)
    messages = getattr(result, "messages", None) or []
    for raw_message in messages:
        if getattr(raw_message, "id", None) == int(msg_id):
            return raw_message
    return messages[0] if messages else None


async def _log_raw_media_once(user_client, src_chat, msg_id, raw_message=None):
    """Pehli parse-failure par raw media type log karo; Stars ka andaza nahi lagao."""
    if user_client is None:
        return
    key = str(src_chat)
    if key in _RAW_MEDIA_CHECKED:
        return
    _RAW_MEDIA_CHECKED.add(key)
    try:
        if raw_message is None:
            raw_message = await _fetch_raw_message(user_client, src_chat, msg_id)
        if raw_message is None:
            print(f"[RAW-MEDIA] msg {msg_id}: raw message nahi mila", flush=True)
            return
        raw_media = getattr(raw_message, "media", None)
        raw_type = type(raw_media).__name__ if raw_media is not None else "None"
        raw_text = getattr(raw_message, "message", None) or ""
        raw_entities = getattr(raw_message, "entities", None) or []
        print(
            f"[RAW-MEDIA] msg {msg_id}: type={raw_type}, "
            f"raw_text_chars={len(raw_text)}, raw_entities={len(raw_entities)}",
            flush=True,
        )
        if raw_type == "MessageMediaUnsupported":
            print(
                "[RAW-MEDIA] Pyrogram is media type ko parse nahi kar pa raha. "
                "Sirf is type se paid/Stars lock confirm nahi hota.",
                flush=True,
            )
    except Exception as exc:
        print(f"[RAW-MEDIA] msg {msg_id}: raw check fail: {exc}", flush=True)


def _info_from_raw_message(raw_message, target_msg, msg_id):
    """Raw Telegram message ka text/caption + original entities fallback."""
    if raw_message is None:
        return None
    raw_text = getattr(raw_message, "message", None) or ""
    if not isinstance(raw_text, str) or not raw_text.strip():
        return None
    raw_entities = getattr(raw_message, "entities", None) or []
    raw_media = getattr(raw_message, "media", None)
    raw_media_type = type(raw_media).__name__ if raw_media is not None else "None"
    print(
        f"[BATCH RAW TEXT] msg {msg_id}: raw text found "
        f"({len(raw_text)} chars, {len(raw_entities)} entities, media={raw_media_type})",
        flush=True,
    )
    return {
        "kind": "text",
        "text": raw_text,
        "entities": [],
        "raw_entities": list(raw_entities),
        "raw_media_type": raw_media_type,
        "media_unsupported": raw_media_type == "MessageMediaUnsupported",
        "msg_id": msg_id,
        "target_msg": target_msg,
        "delivered_fast": True,
    }


def _is_empty_msg176(m):  # v176: khali/deleted/service = kuch nahi hai
    """True matlab is ID par na video, na PDF, na text — verify karke
    turant skip karo, download/retry/gap ka timepass bilkul nahi."""
    if not m or getattr(m, "empty", False):
        return True
    if getattr(m, "service", None) is not None:
        return True
    if getattr(m, "media", None):
        return False
    _t176 = getattr(m, "text", None) or getattr(m, "caption", None) or ""
    return not (isinstance(_t176, str) and _t176.strip())


async def fetch_one(user_client, src_chat, msg_id, preloaded=None):
    """Message ka metadata + file_id lao. Download MAT karo (fast path ke liye).
    preloaded: chunk-fetch se aaya Message object (network call skip hoti hai),
    ya 'MISSING' (chunk me confirm ho gaya ki ye id delete/invalid hai).
    Returns: info dict | None (skip) | 'BREAK' (fatal) | 'OFFLINE' | 'PEER_INVALID'."""
    if not user_client:
        print(f"[BATCH FAIL] msg {msg_id}: OFFLINE (userbot/login session nahi hai)", flush=True)
        return "OFFLINE"
    if preloaded == "MISSING":
        # v150: deleted/khaali ID fail nahi, skipped hai
        print(f"[SKIP] msg {msg_id}: MISSING (source me delete/khaali/invalid ID hai)", flush=True)
        return "MISSING"
    if preloaded is not None:
        target_msg = preloaded
    else:
        # Retry transient failures (max 3 attempts) — sirf tab jab chunk se
        # message nahi mila tha
        last_err = None
        for attempt in range(3):
            try:
                target_msg = await _fetch_with_warmup(user_client, src_chat, msg_id)
                if not target_msg or target_msg.empty:
                    print(f"[SKIP] msg {msg_id}: EMPTY (source me message khaali ya nahi mila)", flush=True)
                    return "MISSING"
                break  # success, exit retry loop
            except FloodWait as e:
                print(f"FloodWait on {msg_id}: {e.value}s (attempt {attempt+1}/3)", flush=True)
                if not await _flood_sleep(e.value):  # v172: cap
                    last_err = e
                    break
                last_err = e
                continue
            except (TimeoutError, asyncio.TimeoutError, ConnectionError) as e:
                last_err = e
                print(f"Transient error on {msg_id} (attempt {attempt+1}/3): {e}", flush=True)
                await asyncio.sleep(2 * (attempt + 1))
                continue
            except PeerIdInvalid:
                return "PEER_INVALID"
            except ValueError as e:
                if "Peer id invalid" in str(e):
                    return "PEER_INVALID"
                raise
            except (ChannelPrivate, ChatAdminRequired, UserNotParticipant):
                return "BREAK"
            except Exception as e:
                last_err = e
                print(f"Fetch error on {msg_id} (attempt {attempt+1}/3): {e}", flush=True)
                await asyncio.sleep(1)
                continue
        else:
            # All 3 attempts failed
            print(f"Fetch failed after 3 attempts on {msg_id}: {last_err}", flush=True)
            return None
    if getattr(target_msg, "service", None) is not None:
        # v150: service message me video hota hi nahi (group bana,
        # folder bana, pin hua type) — fail ginna galat tha, skipped hai.
        print(f"[SKIP] msg {msg_id}: service message hai, video nahi — skipped", flush=True)
        return "SERVICE"
    if _is_empty_msg176(target_msg):  # v176: khali ID par Raw API call bhi nahi
        print(f"[SKIP] msg {msg_id}: EMPTY (na media, na text) — turant skip", flush=True)
        return "EMPTY"
    _info = _info_from_msg(target_msg, msg_id)
    if _info is None:
        # High-level Pyrogram parser se text/caption na mile to Raw API se
        # asli message.message + entities check karo. Ye unsupported media
        # ko unlock nahi karta; sirf uska text/caption recover kar sakta hai.
        _raw_message = None
        try:
            _raw_message = await _fetch_raw_message(user_client, src_chat, msg_id)
            _raw_info = _info_from_raw_message(_raw_message, target_msg, msg_id)
            if _raw_info is not None:
                await _log_raw_media_once(
                    user_client, src_chat, msg_id, raw_message=_raw_message)
                return _raw_info
        except Exception as _raw_error:
            print(f"[RAW TEXT] msg {msg_id}: fallback failed: {_raw_error}", flush=True)
        print(f"[BATCH FAIL] msg {msg_id}: NO MEDIA/TEXT after Pyrogram + Raw API", flush=True)
        await _log_raw_media_once(
            user_client, src_chat, msg_id, raw_message=_raw_message)
    return _info


def _info_from_msg(target_msg, msg_id):
    """Fetch ho chuke message se delivery info dict banao.

    v131 TEXT-ENTITY FIX:
    - Pyrogram me text aur caption alag properties hain; fallback dono check karta hai.
    - Unicode/emojified text ko normalize ya strip nahi karte.
    - Original entities (bold/italic/links/custom emoji) ko destination tak bhejne
      ke liye info me preserve karte hain.
    """
    # Metadata nikalo (fetch already successful). Kuch message types me Pyrogram
    # text ke bajay caption expose karta hai, isliye dono fields check karo.
    if not target_msg.media:
        _text = getattr(target_msg, "text", None) or getattr(target_msg, "caption", None) or ""
        _entities = (getattr(target_msg, "entities", None)
                     or getattr(target_msg, "caption_entities", None) or [])
        if isinstance(_text, str) and _text.strip():
            print(
                f"[BATCH TEXT] msg {msg_id}: text found ({len(_text)} chars, "
                f"{len(_entities)} entities)", flush=True)
            return {"kind": "text", "text": _text, "entities": list(_entities),
                    "msg_id": msg_id, "target_msg": target_msg,
                    "delivered_fast": True}
        print(
            f"[BATCH FAIL] msg {msg_id}: NO MEDIA/TEXT "
            f"(text={bool(getattr(target_msg, 'text', None))}, "
            f"caption={bool(getattr(target_msg, 'caption', None))}, "
            f"entities={len(_entities)})", flush=True)
        return None

    kind = target_msg.media.value
    media_obj = getattr(target_msg, kind, None)
    file_id = getattr(media_obj, "file_id", None) if media_obj else None
    # FIX 2026-12-02 (paid media): Kurigram par paid posts message.paid_media
    # me aate hain. Andar ki sabse achhi video (na mile to sabse badi photo)
    # ko normal media ki tarah treat karo, taaki fast/slow path chal jayein.
    _paid_flag = False
    _paid_extra = {}
    if kind == "paid_media":
        _pm_items = list(getattr(getattr(target_msg, "paid_media", None), "media", None) or [])
        _best = None
        _best_kind = None
        for _m in _pm_items:
            _tname = type(_m).__name__
            _mk = "video" if _tname == "Video" else ("photo" if _tname == "Photo" else None)
            if _mk is None:
                continue
            if _best is None:
                _best, _best_kind = _m, _mk
            elif _mk == "video" and _best_kind == "photo":
                _best, _best_kind = _m, _mk
            elif _mk == _best_kind and (getattr(_m, "file_size", 0) or 0) > (getattr(_best, "file_size", 0) or 0):
                _best = _m
        if _best is None:
            print(f"[BATCH PARSE] msg {msg_id}: paid_media me usable video/photo nahi mila.", flush=True)
            return None
        kind = _best_kind
        media_obj = _best
        file_id = getattr(_best, "file_id", None)
        _paid_flag = True
        if kind == "video":
            _paid_extra = {"duration": getattr(_best, "duration", None),
                           "width": getattr(_best, "width", None),
                           "height": getattr(_best, "height", None)}
        print(f"[PAID MEDIA] msg {msg_id}: paid_media se {kind} mila "
              f"({getattr(_best, 'file_size', 0) or 0} bytes)", flush=True)
    # Unknown/unsupported parsed media ko downloadable file maan kar aage
    # mat bhejo. fetch_one Raw API fallback se text/caption recover karega.
    if kind in ("unsupported", "unknown") or media_obj is None:
        print(
            f"[BATCH PARSE] msg {msg_id}: media kind={kind}, "
            "usable Pyrogram media object nahi mila; Raw API fallback hoga.",
            flush=True,
        )
        return None
    file_size = getattr(media_obj, "file_size", 0) or 0
    if file_size > 2097152000:
        # v139: pehle yahan sirf kind=too_big jaata tha, file_id gayab —
        # isliye 2GB+ par direct copy kabhi try hi nahi hota tha.
        # Ab asli kind + file_id saath jayega, taaki server-side
        # direct/transfer copy pehle try ho (download ki zaroorat nahi).
        return {"kind": "too_big", "real_kind": kind, "msg_id": msg_id,
                "file_id": file_id, "dl_file_id": file_id,
                "file_size": file_size,
                "file_name": os.path.basename(
                    getattr(media_obj, "file_name", "") or f"media_{msg_id}"),
                "caption": target_msg.caption or "",
                "target_msg": target_msg}  # v98: topic filter ke liye

    fname = getattr(media_obj, "file_name", "") or ""
    if not fname:
        # Photo/voice/sticker jaisi media me file_name hota hi nahi.
        # Bina extension ke download hui photo ko upload karne par
        # Telegram PHOTO_EXT_INVALID deta hai (v35 ke live logs me
        # yahi photo-fail ki asli wajah nikli) — sahi extension lagao.
        _ext = {"photo": ".jpg", "voice": ".ogg", "video": ".mp4", "video_note": ".mp4",
                "sticker": ".webp", "animation": ".mp4"}.get(kind, "")
        fname = f"media_{msg_id}{_ext}"
    info = {
        "kind": kind,
        "msg_id": msg_id,
        "file_id": file_id,
        "file_size": file_size,
        "file_name": os.path.basename(fname),
        "caption": target_msg.caption or "",
        "target_msg": target_msg,  # slow path download ke liye
        # v53: reference kab fetch hua — lambi throttled batch me chunk
        # fetch ke ghanton baad download ho to reference expire ho jata
        # hai (2026-10-28 05:45, msgs 405-407). Age dekh kar proactive
        # refetch karenge, fail hone ka wait nahi karenge.
        "fetched_at": time.time(),
        "tmpdir": None,
        "file_path": None,
        "thumb_path": None,
        "delivered_fast": False,  # run_batch pacing (FAST_GAP/SLOW_GAP) ke liye
    }
    if _paid_flag:
        # Slow path: paid-media message object se classic download fail
        # ho sakta hai, isliye download_media ko seedha file_id denge.
        info["dl_file_id"] = file_id
        if _paid_extra:
            info.update(_paid_extra)
    if target_msg.video:
        info.update({
            "duration": target_msg.video.duration,
            "width": target_msg.video.width,
            "height": target_msg.video.height,
        })
    if target_msg.audio:
        info.update({
            "duration": target_msg.audio.duration,
            "performer": target_msg.audio.performer,
            "title": target_msg.audio.title,
        })
    if target_msg.voice:
        info.update({"duration": target_msg.voice.duration})
    return info


async def download_file_classic(user_client, info, prog_msg, stats=None, uid=None, bot_client=None, dm_prog=None):
    """Slow path: file ko disk par download karo (settings ya file_id fail par).
    prog_msg = alag progress message (pinned status_msg se alag)."""
    target_msg = info.get("target_msg")
    msg_id = info["msg_id"]
    if not target_msg or not user_client:
        return None
    tmpdir = tempfile.mkdtemp(prefix=f"vln_{msg_id}_")
    info["tmpdir"] = tmpdir
    # v51: download shuru hote hi dikh jaye (pehle sirf complete hone par
    # pata chalta tha, badi file par user ko lagta tha download start hi
    # nahi hua). Log me size ke saath, user ko prog_msg par.
    print(f"[DOWNLOAD] Starting msg {msg_id} ({info.get('file_size', 0)} bytes)", flush=True)
    if prog_msg is not None:
        try:
            await safe_edit(prog_msg, f"📥 Downloading • ID `{msg_id}` • {humanbytes(info.get('file_size', 0))}")
        except Exception:
            pass
    # v116: DM card bhi wahi dikhaye (run_clone DM stats).
    if dm_prog is not None:
        try:
            await safe_edit(dm_prog, f"📥 Downloading • ID `{msg_id}` • {humanbytes(info.get('file_size', 0))}")
        except Exception:
            pass
    try:
        dl_path = os.path.join(tmpdir, info["file_name"])
        last_update = [time.time()]
        start_time = time.time()
        file_path = await user_client.download_media(
            info.get("dl_file_id") or target_msg,
            file_name=dl_path,
            progress=progress_bar,
            progress_args=(
                prog_msg, start_time, last_update,
                f"📥 Downloading • ID `{msg_id}` • {info.get('file_name', 'file')}", stats, uid, bot_client, dm_prog,  # v174
            ),
        )
        if not file_path or not os.path.exists(file_path):
            return None
        # v52 0-BYTE GUARD: 2026-10-28 logs me download ke baad khaali
        # (0 byte) file upload par gayi aur "File size equals to 0 B" se
        # fail hui. Aisi file ko kabhi file_path mat banao — wapas
        # None do taaki wrapper retry/fail saaf tareeke se kare, aur
        # upload_one kabhi khaali file send karne ki koshish na kare.
        # Document/video/audio par exact size bhi check karo (photo par
        # sirf 0-byte check, uska reported size thumb se alag ho sakta hai).
        _got = os.path.getsize(file_path)
        _exp = info.get("file_size", 0) or 0
        if _got == 0 or (_exp > 0 and info.get("kind") in (
                "document", "video", "audio", "voice", "video_note",
                "animation") and _got != _exp):
            print(f"[SIZE] Download kharab msg {msg_id}: mila {_got} bytes, "
                  f"chahiye {_exp} bytes", flush=True)
            info["download_error"] = (
                f"size mismatch {_got} != {_exp}")
            try:
                os.remove(file_path)
            except Exception:
                pass
            return None
        if info.get("kind") == "photo" and not file_path.lower().endswith(
                (".jpg", ".jpeg", ".png", ".webp")):
            # Photo bina sahi extension ke upload nahi hoti (PHOTO_EXT_INVALID)
            try:
                os.rename(file_path, file_path + ".jpg")
                file_path = file_path + ".jpg"
            except Exception:
                pass
        info["file_path"] = file_path
        if target_msg.video and target_msg.video.thumbs:
            try:
                info["thumb_path"] = await user_client.download_media(
                    target_msg.video.thumbs[0].file_id,
                    file_name=os.path.join(tmpdir, "thumb.jpg"),
                )
            except Exception:
                info["thumb_path"] = None
        return file_path
    except Exception as e:
        print(f"Download error on {msg_id}: {e}", flush=True)
        info["download_error"] = str(e)  # v47: wrapper isko dekh kar refetch karega
        return None



# --- v41 MULTI-CONNECTION DOWNLOAD (v40 se tagra change) ---
# Rule intact: file EK BAAR ME EK HI download hoti hai (sequential batch
# order same hai) — lekin us EK file ke 1MB parts ek saath (MULTI_PARTS
# concurrent GetFile requests, ek hi media session par) aate hain.
# Single-connection download latency-bound hota hai (har 1MB part ke liye
# round-trip wait), isliye concurrent parts se throughput kai guna badh
# sakta hai. Koi bhi error -> classic download (fallback), to worst case
# v40 jitni speed, kabhi file fail nahi hoti is wajah se.
# v47 FLOOD: default 6 -> 3. 6 parts ek saath GetFile bhejte the, to
# Telegram us session par jaldi rate-limit lagata tha (15-16s Waiting
# waves). 3 parts se burst aadha, throttle kam trigger hota hai; peak
# speed thodi kam, par batch zyada steady chalta hai. Env se wapas
# 6 kar sakte ho (MULTI_PARTS=6), par flood wale session par 3 hi rakho.
# v93: floor 3 — Koyeb env MULTI_PARTS=1 live tha, isliye multi band tha aur
# har file classic download par naya ExportAuthorization mangti thi (FloodWait).
# 3 parts = v47 wala safe level (6 se flood badhta hai), delivery order sequential hi rahega.
# Keep a conservative ceiling: higher concurrency caused repeated
# v204: default 3 (range 1..4) — cached DC sessions + shared DC FloodWait
# cooldown keeps downloads fast AND prevents FloodWait storms.
MULTI_PARTS = max(1, min(4, _env_int("MULTI_PARTS", 3)))  # v204: fast + safe via DC cooldown
# v52: 10MB -> 1MB. 2026-10-28 logs me 5-9MB ke BIJZLI PDF (DC4) classic
# path par ja rahe the, aur classic download_media HAR file par DC4 ko
# naya auth-export karta hai -> ExportAuthorization FloodWait (121s...).
# Cached multi session me auth-export sirf pehli baar hota hai, isliye
# chhoti PDF bhi ab cached session se download hongi. MULTI_PARTS=1 live
# hai to parts sequential hi rahenge, order/speed rule same hai.
MULTI_MIN_SIZE = _env_int("MULTI_MIN_SIZE", 1 * 1024 * 1024)  # v172
MULTI_CHUNK = 1024 * 1024  # 1MB parts (Pyrogram ke get_file jaisa)

# v44 SPEED: media DC session CACHE. Pehle HAR file par naya media session
# + auth key exchange hota tha (~1-3 sec/file sirf setup me). Ab ek hi
# session ban kar reuse hoti hai — 100 files ke batch me 2-5 minute bachte
# hain sirf setup me. Session kharab ho jaye to evict karke agli file me
# naya ban jata hai (fallback classic waise hi hai).
_MEDIA_SESSION_CACHE = {}  # (id(client), dc_id) -> Session
_MEDIA_SESSION_LOCK = asyncio.Lock()  # v141: ek saath kai session na banein
_MULTI_DL_LOCK = asyncio.Semaphore(PARALLEL_FILES)  # v193: PARALLEL_FILES jitne multi-download ek saath (default 1 = purana)

# --- v204: SHARED PER-DC FLOODWAIT COORDINATION & ADAPTIVE PACING ---
# Jab kisi DC par ek part ko FloodWait milta hai to baaki sibling parts
# bhi us cooldown tak ruk jaate hain — request pile-up se bada FloodWait
# nahi banta. Clean parts ke baad gap dheere-dheere 0 par wapas aa jata hai.
_DC_FLOOD_UNTIL = {}   # (id(client), dc_id) -> monotonic timestamp
_DC_PART_GAP = {}      # (id(client), dc_id) -> extra seconds between parts (0..2.0)
_DC_OK_STREAK = {}     # (id(client), dc_id) -> consecutive clean parts
_FILE_REF_MARKERS = ("file_reference_expired", "file_reference_invalid", "file_reference_empty")


def _is_file_ref_error(e):
    if e is None:
        return False
    try:
        _t = str(e).lower()
    except Exception:
        return False
    return any(m in _t for m in _FILE_REF_MARKERS)


async def _dc_wait_cooldown(client, dc_id, cancel_event=None, stats=None, apply_gap=True):
    """Is DC par agar koi FloodWait cooldown ya adaptive gap chal raha hai
    to cleanly wait karo (cancel_event ko turant honor karta hai)."""
    key = (id(client), dc_id)
    now = time.monotonic()
    until = _DC_FLOOD_UNTIL.get(key, 0.0)
    if until > now:
        wait_s = until - now
        if stats is not None:
            _set_activity(stats, f"⏸️ DC{dc_id} cooldown {_flood_human199(wait_s)}")
        while wait_s > 0:
            if cancel_event is not None and cancel_event.is_set():
                return False
            _step = min(1.0, wait_s)
            await asyncio.sleep(_step)
            wait_s = _DC_FLOOD_UNTIL.get(key, 0.0) - time.monotonic()
    if apply_gap:
        _gap = _DC_PART_GAP.get(key, 0.0)
        if _gap > 0.0:
            if cancel_event is not None and cancel_event.is_set():
                return False
            await asyncio.sleep(_gap)
    return True


def _dc_note_flood(client, dc_id, seconds, uid=None):
    """Is DC par FloodWait laga — sab sibling workers ko pause karo aur
    thoda per-part spacing badhao taaki dobara flood na lage."""
    key = (id(client), dc_id)
    try:
        secs = max(1, int(seconds))
    except Exception:
        secs = 15
    jitter = random.uniform(1.0, 3.5) if secs <= 60 else random.uniform(2.0, 5.0)
    target = time.monotonic() + secs + jitter
    if target > _DC_FLOOD_UNTIL.get(key, 0.0):
        _DC_FLOOD_UNTIL[key] = target
    prev_gap = _DC_PART_GAP.get(key, 0.0)
    _DC_PART_GAP[key] = min(2.0, max(0.2, prev_gap * 1.6 + 0.2))
    _DC_OK_STREAK[key] = 0
    if uid is not None:
        _gap_flood(uid)
    print(f"[DC{dc_id}] FloodWait {secs}s (+{jitter:.1f}s jitter) — "
          f"cooldown set, part-gap={_DC_PART_GAP[key]:.2f}s", flush=True)
    return secs + jitter


def _dc_note_ok(client, dc_id):
    """Clean part milne par adaptive part-gap ko dheere-dheere 0 par lao."""
    key = (id(client), dc_id)
    if _DC_PART_GAP.get(key, 0.0) <= 0.0:
        return
    streak = _DC_OK_STREAK.get(key, 0) + 1
    _DC_OK_STREAK[key] = streak
    if streak >= 6:
        _DC_OK_STREAK[key] = 0
        _ng = max(0.0, _DC_PART_GAP[key] - 0.15)
        if _ng <= 0.01:
            _DC_PART_GAP.pop(key, None)
        else:
            _DC_PART_GAP[key] = _ng


# v94: network-reset pehchano — ye transient hai (FloodWait/406 jaisa
# permanent nahi), isliye is par retry + backoff banta hai.
_NET_RESET_MARKERS = (
    "connection lost", "connection reset", "broken pipe",
    "connection aborted", "timed out", "timeout", "connection refused",
)


def _is_net_reset_error(e):
    """Exception ya error-string network reset hai ya nahi."""
    if e is None:
        return False
    if isinstance(e, (ConnectionResetError, BrokenPipeError,
                      ConnectionAbortedError, TimeoutError,
                      asyncio.TimeoutError)):
        return True
    try:
        _t = str(e).lower()
    except Exception:
        return False
    return any(m in _t for m in _NET_RESET_MARKERS)


async def _stop_session_quietly(sess):
    try:
        await sess.stop()
    except Exception:
        pass


def _evict_single_media_session(user_client, dc_id, bad_sess):
    """v204: Sirf toote hue EK session ko pool se hatao — baaki healthy
    sessions zinda rahenge, isliye ExportAuthorization FloodWait nahi hoga."""
    if bad_sess is None:
        return
    key = (id(user_client), dc_id)
    pool = _MEDIA_POOL_CACHE.get(key)
    removed = False
    if pool and bad_sess in pool:
        try:
            pool.remove(bad_sess)
            removed = True
        except ValueError:
            pass
    if _MEDIA_SESSION_CACHE.get(key) is bad_sess:
        _MEDIA_SESSION_CACHE.pop(key, None)
        removed = True
    if removed:
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                loop.create_task(_stop_session_quietly(bad_sess))
        except Exception:
            pass


def _evict_media_sessions(user_client, dc_id=None):
    """Cache se session(s) hatao (stale/broken hone par)."""
    for k in [k for k in list(_MEDIA_POOL_CACHE)
              if k[0] == id(user_client) and (dc_id is None or k[1] == dc_id)]:
        for sess in _MEDIA_POOL_CACHE.pop(k):
            try:
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    loop.create_task(_stop_session_quietly(sess))
            except Exception:
                pass
    for k in [k for k in list(_MEDIA_SESSION_CACHE)
              if k[0] == id(user_client) and (dc_id is None or k[1] == dc_id)]:
        sess = _MEDIA_SESSION_CACHE.pop(k)
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                loop.create_task(_stop_session_quietly(sess))
        except Exception:
            pass



# --- FAST PARALLEL UPLOAD (FIX 2026-12-02) ---
# Kurigram ka save_file badi file ko 4 workers se upload karta hai,
# par saare workers EK hi media session (connection) par chalte hain —
# speed usi ek connection ki limit par ruk jati hai. Ye wrapper badi
# files (>10MB) ko alag media sessions se parallel parts me upload
# karta hai (jaise multi download hota hai). FloodWait aaye to worker
# shared DC cooldown ke saath wait karke retry karta hai — file fail nahi hoti.
# UPLOAD_WORKERS env se 1..4 badla ja sakta hai (default 3); 1 = stock save_file.
UPLOAD_WORKERS = max(1, min(4, _env_int("UPLOAD_WORKERS", 3)))  # v204: fast + safe via DC cooldown
# v177: Telethon fast_upload jaisa tez upload Pyrogram par hi —
# har media session par ek saath itne parts hawa me (default 1,
# max 2). FloodWait zyada aaye to env UPLOAD_PARTS_PER_SESSION=1 hi rakho.
UPLOAD_PARTS_PER_SESSION = max(1, min(2, _env_int("UPLOAD_PARTS_PER_SESSION", 1)))  # v204: one in-flight part/session default
_UPLOAD_PART_SIZE = 512 * 1024  # SaveBigFilePart ki part size (Kurigram jaisi)


async def _parallel_save_file(client, orig_save_file, path, file_id=None,
                              file_part=0, progress=None, progress_args=()):
    """Badi file ko kai media sessions se parallel upload karke
    InputFileBig wapas do. Chhoti file / retry-part / stream ke liye
    seedha stock save_file."""
    import inspect as _inspect
    from pyrogram import raw as _raw
    if file_id is not None or not isinstance(path, (str, os.PathLike)):
        return await orig_save_file(path, file_id=file_id,
                                    file_part=file_part,
                                    progress=progress,
                                    progress_args=progress_args)
    try:
        file_size = os.path.getsize(path)
    except Exception:
        return await orig_save_file(path, file_id=file_id,
                                    file_part=file_part,
                                    progress=progress,
                                    progress_args=progress_args)
    if file_size <= 10 * 1024 * 1024:
        return await orig_save_file(path, file_id=file_id,
                                    file_part=file_part,
                                    progress=progress,
                                    progress_args=progress_args)
    total_parts = (file_size + _UPLOAD_PART_SIZE - 1) // _UPLOAD_PART_SIZE
    big_file_id = client.rnd_id()
    dc_id = await client.storage.dc_id()
    # v177: har file par naye temporary session banane ki jagah wahi
    # cached media-session pool reuse karo jo download use karta hai —
    # session banane ka time + ExportAuthorization FloodWait ka risk
    # har file par khatam. Pool wale session band NAHI karne.
    try:
        sessions = list(await _get_media_pool(client, dc_id,
                                              n=UPLOAD_WORKERS))[:UPLOAD_WORKERS]
    except Exception:
        sessions = []
    if not sessions:
        return await orig_save_file(path, file_id=file_id,
                                    file_part=file_part,
                                    progress=progress,
                                    progress_args=progress_args)
    try:
        # v204: O(1) part counter instead of prefilling thousands of ints in a Queue
        next_part = [0]
        done_bytes = [0]
        failures = []
        _up_start190 = time.time()
        _up_last_log190 = [0.0]
        prog_lock = asyncio.Lock()

        async def _call_progress():
            if progress is None:
                return
            async with prog_lock:
                try:
                    if _inspect.iscoroutinefunction(progress):
                        await progress(done_bytes[0], file_size,
                                       *progress_args)
                    else:
                        progress(done_bytes[0], file_size, *progress_args)
                except Exception:
                    pass

        async def _worker(sess_idx):  # v190/v204: session badal sakte hain + shared DC cooldown
            sess = sessions[sess_idx % len(sessions)]
            fp = open(path, "rb")
            try:
                while True:
                    part = next_part[0]
                    if part >= total_parts or failures:
                        return
                    next_part[0] = part + 1
                    fp.seek(part * _UPLOAD_PART_SIZE)
                    data = fp.read(_UPLOAD_PART_SIZE)
                    tries = 0
                    while True:
                        await _dc_wait_cooldown(client, dc_id)
                        try:
                            # v190: part 60s me jawab na de to atka mana jayega
                            await asyncio.wait_for(
                                sess.invoke(
                                    _raw.functions.upload.SaveBigFilePart(
                                        file_id=big_file_id, file_part=part,
                                        file_total_parts=total_parts,
                                        bytes=data),
                                    retries=2, sleep_threshold=0),
                                timeout=60)
                            _dc_note_ok(client, dc_id)
                            break
                        except (TimeoutError, asyncio.TimeoutError):
                            tries += 1
                            if tries > 4:
                                raise
                            sess = sessions[(sess_idx + tries) % len(sessions)]
                            print(f"[UPLOAD-STALL] part {part}: 60s "
                                  f"timeout, dusre session se retry "
                                  f"{tries}/4", flush=True)
                            await asyncio.sleep(min(2 ** tries, 10))
                        except FloodWait as e:
                            tries += 1
                            if tries > 6:
                                raise
                            _fw_s = int(getattr(e, "value", 10))
                            _dc_note_flood(client, dc_id, _fw_s)
                            if not await _flood_sleep(_fw_s):
                                raise
                        except Exception as e:
                            tries += 1
                            if tries > 3:
                                raise
                            if _is_net_reset_error(e):
                                sess = sessions[(sess_idx + tries) % len(sessions)]
                            await asyncio.sleep(min(2 ** tries, 10))
                    done_bytes[0] += len(data)
                    _now190 = time.time()
                    if _now190 - _up_last_log190[0] >= 20:
                        _up_last_log190[0] = _now190
                        _el190 = max(_now190 - _up_start190, 1)
                        print(f"[UPLOAD] {done_bytes[0] * 100 // file_size}% "
                              f"({done_bytes[0] // 1048576}/"
                              f"{file_size // 1048576} MB, "
                              f"{done_bytes[0] / _el190 / 1048576:.1f} MB/s)",
                              flush=True)
                    await _call_progress()
            except Exception as e:
                failures.append((e, sess))
            finally:
                fp.close()

        # v177: har session par UPLOAD_PARTS_PER_SESSION parts ek saath
        _n_workers = min(len(sessions) * UPLOAD_PARTS_PER_SESSION, 8, total_parts)
        print(f"[UPLOAD] Parallel upload start: {file_size} bytes, "
              f"{total_parts} parts, {len(sessions)} sessions, "
              f"{_n_workers} workers", flush=True)
        _up_tasks = [asyncio.create_task(_worker(i))
                     for i in range(_n_workers)]
        try:
            await asyncio.gather(*_up_tasks)
        except BaseException:
            for _t in _up_tasks:
                _t.cancel()
            await asyncio.shield(asyncio.gather(
                *_up_tasks, return_exceptions=True))
            raise
        if failures:
            # v204: sirf dead session hatao — baaki healthy pool bacha rahe
            for _fe, _fsess in failures:
                if _is_net_reset_error(_fe):
                    _evict_single_media_session(client, dc_id, _fsess)
            raise failures[0][0]
        return _raw.types.InputFileBig(
            id=big_file_id, parts=total_parts,
            name=os.path.basename(str(path)))
    finally:
        # v177: pool wale session reuse hote hain — band mat karo.
        pass


def _install_fast_upload(client):
    """Client ke save_file ko parallel-upload wale se badlo. Sirf badi
    files par asar padega; chhoti files stock tareeke se hi jayengi."""
    if client is None or UPLOAD_WORKERS <= 1:
        return
    if getattr(client, "_fast_upload_installed", False):
        return
    orig = client.save_file

    async def _save_file_shim(path, file_id=None, file_part=0,
                              progress=None, progress_args=()):
        return await _parallel_save_file(
            client, orig, path, file_id=file_id, file_part=file_part,
            progress=progress, progress_args=progress_args)

    client.save_file = _save_file_shim
    client._fast_upload_installed = True


async def _media_session_ready(sess, timeout=45):
    """Kurigram get_session kabhi STARTING session jaldi return karta hai.
    GetFile ko aise session par invoke karne se 15s baad 'not started' aata hai.
    v204: asyncio.Event() ka bool hamesha True hota hai — is_set() check karo!"""
    deadline = time.monotonic() + timeout
    last_state = None
    while time.monotonic() < deadline:
        state = getattr(sess, "state", None)
        state_name = str(getattr(state, "name", state)).upper()
        last_state = state_name
        if state_name.endswith(("STOPPED", "CLOSED")):
            return False
        if state_name.endswith("STARTED") and not state_name.endswith("STARTING"):
            return True
        _started_attr = getattr(sess, "is_started", None)
        if _started_attr is not None:
            if callable(getattr(_started_attr, "is_set", None)):
                if _started_attr.is_set():
                    return True
            elif callable(_started_attr):
                try:
                    if _started_attr():
                        return True
                except Exception:
                    pass
            elif _started_attr is True:
                return True
        await asyncio.sleep(0.25)
    print(f"[POOL] media session ready timeout; state={last_state}", flush=True)
    return False


async def _get_media_session(user_client, dc_id):
    """Is client+DC ka ready cached media session lao."""
    key = (id(user_client), dc_id)
    cached = _MEDIA_SESSION_CACHE.get(key)
    if cached is not None and await _media_session_ready(cached, timeout=2):
        return cached
    async with _MEDIA_SESSION_LOCK:
        cached = _MEDIA_SESSION_CACHE.get(key)
        if cached is not None and await _media_session_ready(cached, timeout=2):
            return cached
        if cached is not None:
            _MEDIA_SESSION_CACHE.pop(key, None)
            await _stop_session_quietly(cached)
        last_error = None
        for attempt in range(3):
            try:
                session = await user_client.get_session(
                    dc_id, is_media=True, temporary=True)
                if await _media_session_ready(session, timeout=45):
                    _MEDIA_SESSION_CACHE[key] = session
                    return session
                await _stop_session_quietly(session)
                last_error = RuntimeError(
                    f"DC{dc_id} media session STARTED nahi hua")
            except FloodWait as e:
                last_error = e
                _dc_note_flood(user_client, dc_id, e.value)
                print(f"[POOL] auth FloodWait {e.value}s; wait ke baad retry",
                      flush=True)
                if not await _flood_sleep(e.value):
                    break
            except Exception as e:
                last_error = e
                print(f"[POOL] media session retry {attempt+1}/3: {e}",
                      flush=True)
            await asyncio.sleep(min(2 ** attempt, 8))
        raise RuntimeError(f"DC{dc_id} media session ready nahi hua: {last_error}")


_MEDIA_POOL_CACHE = {}


async def _get_media_pool(user_client, dc_id, n=2):
    """Sirf fully STARTED media sessions return karo; stale/STARTING pool
    cache se nikaal kar fresh connection banao.
    v204: FloodWait retries bounded hain — infinite loop nahi hoga."""
    key = (id(user_client), dc_id)
    pool = _MEDIA_POOL_CACHE.get(key) or []
    if pool and len(pool) >= n:
        checks = await asyncio.gather(
            *(_media_session_ready(x, timeout=2) for x in pool[:n]),
            return_exceptions=True)
        if all(x is True for x in checks):
            return pool[:n]

    async with _MEDIA_SESSION_LOCK:
        pool = _MEDIA_POOL_CACHE.get(key) or []
        valid = []
        for sess in pool:
            if await _media_session_ready(sess, timeout=2):
                valid.append(sess)
            else:
                await _stop_session_quietly(sess)
        pool = valid
        _MEDIA_POOL_CACHE[key] = pool
        _fw_retries = 0
        while len(pool) < n:
            try:
                sess = await user_client.get_session(
                    dc_id, is_media=True, temporary=True)
                if not await _media_session_ready(sess, timeout=45):
                    await _stop_session_quietly(sess)
                    raise RuntimeError(f"DC{dc_id} media session STARTING se aage nahi badha")
                pool.append(sess)
            except FloodWait as e:
                _fw_retries += 1
                _dc_note_flood(user_client, dc_id, e.value)
                print(f"[POOL] session FloodWait {e.value}s ({_fw_retries}/3)",
                      flush=True)
                # Agar kam se kam 1 healthy session hai to aur session
                # banana chhod do — ExportAuthorization FloodWait na badhao!
                if pool:
                    print(f"[POOL] reusing {len(pool)} existing DC{dc_id} session(s) to avoid FloodWait",
                          flush=True)
                    break
                if _fw_retries >= 3 or not await _flood_sleep(e.value):
                    break
            except Exception as e:
                print(f"[POOL] session create/ready fail: {e}", flush=True)
                break
        if not pool:
            # No unready session is ever returned to GetFile.
            raise RuntimeError(f"DC{dc_id} ke liye ready media session nahi mila")
        _MEDIA_POOL_CACHE[key] = pool
        return pool[:n]


async def _download_multi(user_client, info, prog_msg, stats, uid, bot_client, dm_prog=None, cancel_event=None):
    """Ek file ke parts concurrent fetch karo (v204: O(1) worker pool + shared
    DC FloodWait cooldown + safe single-session eviction). Success par dl_path,
    kisi bhi failure par exception (caller refresh ya classic fallback lega)."""
    from pyrogram import raw as _raw
    from pyrogram.file_id import FileId, FileType

    file_id_str = info.get("file_id")
    file_size = info.get("file_size", 0) or 0
    msg_id = info["msg_id"]
    if not file_id_str or file_size <= 0:
        raise ValueError("multi: no file_id/size")
    fid = FileId.decode(file_id_str)
    if fid.file_type == FileType.CHAT_PHOTO:
        raise ValueError("multi: chat photo not supported")
    if fid.file_type == FileType.PHOTO:
        location = _raw.types.InputPhotoFileLocation(
            id=fid.media_id, access_hash=fid.access_hash,
            file_reference=fid.file_reference, thumb_size=fid.thumbnail_size)
    else:
        location = _raw.types.InputDocumentFileLocation(
            id=fid.media_id, access_hash=fid.access_hash,
            file_reference=fid.file_reference, thumb_size=fid.thumbnail_size)

    dc_id = fid.dc_id
    pool = await _get_media_pool(user_client, dc_id, n=MULTI_PARTS)
    tmpdir = tempfile.mkdtemp(prefix=f"vln_{msg_id}_")
    info["tmpdir"] = tmpdir
    print(f"[DOWNLOAD] Starting msg {msg_id} ({file_size} bytes, multi, "
          f"DC{dc_id}, {len(pool)} sessions)", flush=True)
    if stats is not None:
        stats.activity = f"📥 Download shuru • {file_size / 1048576:.0f} MB"
        stats.activity_time = time.time()
    dl_path = os.path.join(tmpdir, info["file_name"])
    _bad_session = [None]
    try:
        n_parts = (file_size + MULTI_CHUNK - 1) // MULTI_CHUNK
        next_part = [0]
        downloaded = [0]
        start_time = time.time()
        last_update = [time.time()]
        _last_log = [time.time()]
        label = f"📥 Downloading • ID `{msg_id}` • {info.get('file_name', 'file')}"
        _worker_count = min(MULTI_PARTS, max(1, len(pool)), n_parts)
        f = open(dl_path, "wb")
        try:
            async def _fetch_part(p, worker_idx):
                offset = p * MULTI_CHUNK
                for attempt in range(6):
                    if cancel_event is not None and cancel_event.is_set():
                        raise asyncio.CancelledError()
                    if not await _dc_wait_cooldown(
                            user_client, dc_id, cancel_event=cancel_event, stats=stats):
                        raise asyncio.CancelledError()
                    session = pool[(worker_idx + attempt) % len(pool)]
                    try:
                        # v204: sleep_threshold=0 so FloodWait is NEVER swallowed
                        # inside DL_PART_TIMEOUT and misreported as a stall timeout.
                        r = await asyncio.wait_for(
                            session.invoke(
                                _raw.functions.upload.GetFile(
                                    location=location, offset=offset,
                                    limit=MULTI_CHUNK),
                                retries=2,
                                sleep_threshold=0),
                            timeout=DL_PART_TIMEOUT)
                        _dc_note_ok(user_client, dc_id)
                        break
                    except FloodWait as e:
                        if attempt == 5:
                            raise
                        _fw_s = int(getattr(e, "value", 10))
                        _dc_note_flood(user_client, dc_id, _fw_s, uid=uid)
                        if stats is not None:
                            stats.activity = (f"⏸️ Telegram wait "
                                              f"{_fw_s}s, phir download chalega")
                            stats.activity_time = time.time()
                        if not await _flood_sleep(_fw_s, cancel_event=cancel_event, stats=stats):
                            raise
                    except (asyncio.TimeoutError, TimeoutError):
                        if attempt == 5:
                            _bad_session[0] = session
                            raise
                        print(f"[STALL] part {p} msg {msg_id}: {DL_PART_TIMEOUT}s "
                              f"timeout, dusre session se retry "
                              f"{attempt + 1}/5", flush=True)
                        if stats is not None:
                            stats.activity = ("⚠️ Download ka ek hissa "
                                              "atka, retry chal raha hai")
                            stats.activity_time = time.time()
                        await asyncio.sleep(min(2 ** attempt, 12))
                    except Exception as e:
                        # v204: stale file_reference par retry bekaar — turant
                        # upar bhejo taaki download_file fresh reference fetch kare.
                        if _is_file_ref_error(e):
                            raise
                        if not _is_net_reset_error(e) or attempt == 5:
                            if _is_net_reset_error(e):
                                _bad_session[0] = session
                            raise
                        _wait = min(2 ** (attempt + 1), 15)
                        print(f"[NET] part {p} msg {msg_id}: reset "
                              f"({e}), {_wait}s ruk kar retry {attempt + 1}/5",
                              flush=True)
                        if stats is not None:
                            stats.activity = ("⚠️ Connection toota, "
                                              "dobara jod raha hai")
                            stats.activity_time = time.time()
                        await asyncio.sleep(_wait)
                if isinstance(r, _raw.types.upload.File):
                    return p, r.bytes
                raise RuntimeError(
                    "multi: unexpected response "
                    f"{type(r).__name__} (CDN redirect -> classic)")

            async def _worker(worker_idx):
                # v204: O(1) persistent worker pulling parts sequentially
                while True:
                    if cancel_event is not None and cancel_event.is_set():
                        raise asyncio.CancelledError()
                    p = next_part[0]
                    if p >= n_parts:
                        return
                    next_part[0] = p + 1
                    _p, _data = await _fetch_part(p, worker_idx)
                    f.seek(_p * MULTI_CHUNK)
                    f.write(_data)
                    downloaded[0] += len(_data)
                    if time.time() - _last_log[0] >= 10:
                        _last_log[0] = time.time()
                        _el = max(time.time() - start_time, 0.1)
                        print(f"[DOWNLOAD] msg {msg_id}: "
                              f"{downloaded[0] * 100 // max(file_size, 1)}% "
                              f"({downloaded[0] / 1048576:.0f}/"
                              f"{file_size / 1048576:.0f} MB, "
                              f"{downloaded[0] / _el / 1048576:.1f} MB/s)",
                              flush=True)
                        if stats is not None:
                            try:
                                _spd = downloaded[0] / _el
                                _eta = int(max(file_size - downloaded[0], 0)
                                           / max(_spd, 1))
                                stats.activity = (
                                    f"📥 Background download "
                                    f"{downloaded[0] * 100 // max(file_size, 1)}% "
                                    f"({downloaded[0] / 1048576:.0f}/"
                                    f"{file_size / 1048576:.0f} MB) • "
                                    f"{_spd / 1048576:.1f} MB/s • "
                                    f"bacha ~{time_formatter(_eta * 1000)}")
                                stats.activity_time = time.time()
                            except Exception:
                                pass
                    if prog_msg is not None or stats is not None or dm_prog is not None:
                        try:
                            await progress_bar(
                                min(downloaded[0], file_size), file_size,
                                prog_msg, start_time, last_update, label,
                                stats, uid, bot_client, dm_prog)
                        except Exception:
                            pass

            _worker_tasks = [asyncio.create_task(_worker(i))
                             for i in range(_worker_count)]
            try:
                await asyncio.gather(*_worker_tasks)
            except BaseException:
                for _t in _worker_tasks:
                    _t.cancel()
                await asyncio.shield(asyncio.gather(
                    *_worker_tasks, return_exceptions=True))
                raise
        finally:
            f.close()
        if os.path.getsize(dl_path) != file_size:
            raise RuntimeError(
                f"multi: size mismatch {os.path.getsize(dl_path)} "
                f"!= {file_size}")
        return dl_path
    except BaseException as e:
        # v204: CancelledError / FloodWait / expired file_ref / CDN redirect /
        # size mismatch par healthy media session pool KABHI mat udao —
        # warna agli file par ExportAuthorization FloodWait lagta tha!
        if (not isinstance(e, (FloodWait, asyncio.CancelledError))
                and not _is_file_ref_error(e)
                and _is_net_reset_error(e)):
            print(f"[NET] multi fail msg {msg_id}: {e} — broken session "
                  f"evicted, classic fallback", flush=True)
            if _bad_session[0] is not None:
                _evict_single_media_session(user_client, dc_id, _bad_session[0])
            else:
                _evict_media_sessions(user_client, dc_id)
        try:
            shutil.rmtree(tmpdir, ignore_errors=True)
        except Exception:
            pass
        raise


async def _refresh_info(user_client, info):
    """v47 FLOOD/EXPIRED: stale file reference ko fresh karo.
    Batch chunk me 100 messages ka metadata ek saath fetch hota hai; throttling
    ki wajah se kisi file ka download ghanton baad shuru ho to uska reference
    expire ho jata hai (2026-10-26 logs: 03:10 FILE_REFERENCE_EXPIRED x2).
    Is case me usi message ko dobara fetch karo — naye reference ke saath —
    aur info ke download fields update karo. Returns True/False."""
    old = info.get("target_msg")
    if not user_client or not old:
        return False
    chat = getattr(getattr(old, "chat", None), "id", None) or getattr(old, "chat", None)
    if not chat:
        return False
    try:
        fresh = await _fetch_with_warmup(user_client, chat, info["msg_id"])
    except Exception as e:
        print(f"[REFETCH] fail ({info['msg_id']}): {e}", flush=True)
        return False
    if not fresh or getattr(fresh, "empty", False):
        return False
    new = _info_from_msg(fresh, info["msg_id"])
    if not isinstance(new, dict) or new.get("kind") in ("text", "too_big"):
        return False
    for k in ("file_id", "file_size", "file_name", "caption", "target_msg",
              "fetched_at"):
        if k in new:
            info[k] = new[k]
    info["file_path"] = None
    info["tmpdir"] = None
    info["download_error"] = None
    print(f"[REFETCH] OK ({info['msg_id']}): fresh reference mil gaya",
          flush=True)
    return True


def _flood_seconds(err_text):
    """FloodWait error string se wait seconds nikalo (None = FloodWait nahi)."""
    if not err_text:
        return None
    if "FLOOD_WAIT" not in err_text and "FloodWait" not in err_text:
        return None
    m = re.search(r"wait of (\d+) seconds", err_text)
    if m:
        return int(m.group(1))
    m = re.search(r"FLOOD_WAIT_(\d+)", err_text)
    if m:
        return int(m.group(1))
    return 60


def _is_public_source202(info):
    """v202/v204: public = chat ka username hai. Private/protected sources
    par cached-session multi-DL aur streaming ab PRIVATE_MULTI_DL /
    PRIVATE_STREAMING env se controlled hain (default ON — tez speed +
    ExportAuthorization FloodWait se bachao)."""
    try:
        _chat = getattr(info.get("target_msg"), "chat", None)
        return bool(getattr(_chat, "username", None))
    except Exception:
        return False


async def download_file(user_client, info, prog_msg, stats=None, uid=None, bot_client=None, dm_prog=None, cancel_event=None):  # v172: cancel_event
    """v41/v204 wrapper: pehle multi-connection download (public + private
    jab PRIVATE_MULTI_DL=1), fail par classic. FloodWait par capped wait +
    retry; stale FILE_REFERENCE_EXPIRED par turant refresh + retry."""
    msg_id = info.get("msg_id")
    # v172: disk space check — jagah na ho to download shuru hi mat karo
    _fsize = info.get("file_size", 0) or 0
    if _fsize > 0:
        try:
            _free_disk = shutil.disk_usage(DATA_DIR if os.path.isdir(DATA_DIR) else ".").free
            if _free_disk < _fsize + 100 * 1024 * 1024:
                info["download_error"] = "disk full"
                print(f"[DISK] msg {msg_id}: disk me jagah nahi "
                      f"({_free_disk // 1048576}MB free, file {_fsize // 1048576}MB)", flush=True)
                return None
        except Exception:
            pass
    # v53: reference age limit (env se badal sakte ho, default 30 min)
    _refresh_age = _env_int("REFRESH_AGE_SEC", 1800)  # v172

    async def _attempt():
        if cancel_event is not None and cancel_event.is_set():
            return None
        _allow_multi = PRIVATE_MULTI_DL or _is_public_source202(info)
        if (user_client and info.get("target_msg")
                and info.get("file_id")
                and _allow_multi
                and (info.get("file_size", 0) or 0) >= MULTI_MIN_SIZE):
            try:
                async with _MULTI_DL_LOCK:
                    dl_path = await _download_multi(
                        user_client, info, prog_msg, stats, uid, bot_client,
                        dm_prog, cancel_event=cancel_event)
                if info.get("kind") == "photo" and not dl_path.lower().endswith(
                        (".jpg", ".jpeg", ".png", ".webp")):
                    try:
                        os.rename(dl_path, dl_path + ".jpg")
                        dl_path = dl_path + ".jpg"
                    except Exception:
                        pass
                info["file_path"] = dl_path
                target_msg = info.get("target_msg")
                if target_msg and target_msg.video and target_msg.video.thumbs:
                    try:
                        info["thumb_path"] = await user_client.download_media(
                            target_msg.video.thumbs[0].file_id,
                            file_name=os.path.join(info["tmpdir"], "thumb.jpg"))
                    except Exception:
                        info["thumb_path"] = None
                print(f"Multi download OK ({msg_id}): {info.get('file_size', 0)} "
                      f"bytes, {MULTI_PARTS} parts/file", flush=True)
                return dl_path
            except asyncio.CancelledError:
                raise
            except Exception as e:
                info["download_error"] = str(e)
                # v204: expired file reference par classic fallback bekaar hai
                # (same stale reference fail hoga) — turant return karo taaki
                # niche _refresh_info chal kar fresh reference se retry kare.
                if _is_file_ref_error(e):
                    print(f"Multi download stale file_ref ({msg_id}): {e} — "
                          "skipping classic, refreshing directly", flush=True)
                    return None
                print(f"Multi download fail ({msg_id}), classic par ja raha: {e}",
                      flush=True)
        return await download_file_classic(
            user_client, info, prog_msg, stats, uid, bot_client, dm_prog)

    # v53 PROACTIVE REFRESH: chunk me fetch hua reference purana ho to
    # pehle hi fresh kar lo. Refetch fail ho to purane reference se hi
    # try karo (batch is wajah se fail nahi hoga).
    _fetched_at = info.get("fetched_at") or 0
    if user_client and info.get("target_msg") and _fetched_at:
        _age = time.time() - _fetched_at
        if _age > _refresh_age:
            print(f"[REFETCH] purana reference ({msg_id}, age {int(_age)}s), "
                  f"download se pehle fresh fetch", flush=True)
            await _refresh_info(user_client, info)

    result = await _attempt()
    if result:
        return result
    # v52/v204: FloodWait par capped wait + retry (FLOOD_WAIT_CAP env se).
    _fw = _flood_seconds(info.get("download_error") or "")
    if _fw is not None and _fw <= FLOOD_WAIT_CAP:
        print(f"[RETRY] FloodWait {msg_id}: {_fw}s wait karke dobara try",
              flush=True)
        if uid is not None:
            _gap_flood(uid)
        if prog_msg is not None:
            try:
                await safe_edit(
                    prog_msg,
                    f"⏳ Telegram limit — {_fw}s wait, phir dobara try • ID `{msg_id}`")
            except Exception:
                pass
        if not await _flood_sleep(_fw, cancel_event, cap=FLOOD_WAIT_CAP, stats=stats):
            return result
        info["download_error"] = None
        info["file_path"] = None
        result = await _attempt()
        if result:
            return result
    # v94: network-reset par ek baar 8s wait + dobara try. v93 me sirf
    # FloodWait ko retry milta tha — reset par file turant fail hoti thi.
    # _attempt() multi + classic dono phir se try karta hai, aur multi
    # apne andar session evict karke fresh session lega. Reset agar
    # minutes tak chale to ye retry bhi fail hoga — file fail count hogi,
    # batch aage badhega, agla file phir try karega (hang nahi hoga).
    _err0 = info.get("download_error") or ""
    if _is_net_reset_error(_err0):
        print(f"[NET-RETRY] reset par file {msg_id}: 8s wait karke dobara "
              f"try (error: {_err0[:80]})", flush=True)
        if prog_msg is not None:
            try:
                await safe_edit(
                    prog_msg,
                    f"⏳ Connection reset — 8s wait, phir dobara try • ID `{msg_id}`")
            except Exception:
                pass
        if cancel_event is not None and cancel_event.is_set():
            return result
        # v204: _download_multi already evicted the single bad session if needed;
        # avoid wiping unrelated healthy DC pools here (prevents ExportAuthorization FloodWait).
        await asyncio.sleep(8)
        info["download_error"] = None
        info["file_path"] = None
        result = await _attempt()
        if result:
            return result
    # v53/v204: expired/invalid/empty file_reference ya size mismatch par fresh fetch + retry
    _err = info.get("download_error") or ""
    if not _is_file_ref_error(_err) and "size mismatch" not in _err.lower():
        return result
    print(f"[REFETCH] stale reference ({msg_id}), fresh fetch karke retry "
          f"(error: {_err[:80]})", flush=True)
    if not await _refresh_info(user_client, info):
        return result
    return await _attempt()


def _needs_file(s, info):
    """Kya is file ko disk par download karna zaroori hai (settings ke liye)?"""
    if s["rename_tag"] or s["remove_words"] or s["replace_words"]:
        return True
    if s["thumb_file_id"]:
        return True
    kind = info["kind"]
    if kind == "video" and (s["video_wm"] or s["upload_as_doc"]):
        return True
    if kind == "document" and s["pdf_wm"]:
        if info.get("file_name", "").lower().endswith(".pdf"):
            return True
    return False


async def _send_by_file_id(client, dest, kind, file_id, caption, info, topic_id=None):
    """file_id se bhejo — INSTANT, server-side (no download/upload)."""
    caption = caption or ""
    if caption and not (caption.startswith("<b>") and caption.endswith("</b>")):
        caption = _bold_text(caption)  # v178: plain caption bhi bold
    caption = _clip_caption(caption)  # v172: 1024 limit
    kw = {"reply_to_message_id": topic_id} if topic_id else {}
    # Caption _bold_text() se HTML (<b>...</b>) me aata hai — bina parse_mode
    # ke Telegram tags ko literal text dikhayega, isliye HTML mode zaroori hai.
    cap_kw = {"parse_mode": enums.ParseMode.HTML} if caption else {}
    if kind == "video":
        return await client.send_video(
            dest, video=file_id, caption=caption,
            duration=info.get("duration"),
            width=info.get("width"), height=info.get("height"),
            **cap_kw, **kw)
    elif kind == "audio":
        return await client.send_audio(
            dest, audio=file_id, caption=caption,
            duration=info.get("duration"),
            performer=info.get("performer"), title=info.get("title"),
            **cap_kw, **kw)
    elif kind == "photo":
        return await client.send_photo(
            dest, photo=file_id, caption=caption, **cap_kw, **kw)
    elif kind == "voice":
        return await client.send_voice(
            dest, voice=file_id, caption=caption,
            duration=info.get("duration"), **cap_kw, **kw)
    elif kind == "video_note":
        return await client.send_video_note(dest, video_note=file_id, **kw)
    else:
        return await client.send_document(
            dest, document=file_id, caption=caption, **cap_kw, **kw)


def _sent_file_id(sent_msg, kind):
    """Bot ne jo message bheja, uske media ka file_id nikalo.
    Ye file_id BOT ka apna hai — isko dobara use kar sakte hain
    (userbot wala file_id bot use NAHI kar sakta -> MEDIA_EMPTY)."""
    if not sent_msg:
        return None
    attr = {"video": "video", "audio": "audio", "photo": "photo",
            "voice": "voice", "video_note": "video_note"}.get(kind, "document")
    media = getattr(sent_msg, attr, None)
    return getattr(media, "file_id", None) if media else None


# --- GROUP TOPIC (har user ke naam ka folder) ---
# --- GROUP TOPIC: Bot API se bhejo (message_thread_id) ---
# MTProto raw API me top_msg_id kaam nahi kar raha, isliye Bot API ka
# message_thread_id use karenge — ye forum topics ke liye GUARANTEED kaam karta hai.
import aiohttp as _aiohttp

# v40 SPEED: ek hi aiohttp session REUSE karo. Pehle har Bot API call par
# naya ClientSession (naya TLS handshake) banta tha — 1000 files ke batch me
# har file par ~200-500ms sirf handshake me waste hote the.
_HTTP_SESSION = None


async def _http():
    global _HTTP_SESSION
    if _HTTP_SESSION is None or _HTTP_SESSION.closed:
        _HTTP_SESSION = _aiohttp.ClientSession()
    return _HTTP_SESSION

async def _botapi_send_to_topic(kind, file_id=None, file_path=None,
                                caption="", topic_id=None, info=None):
    """Bot API HTTP se topic me bhejo. file_id ho to instant, warna upload.
    Returns True/False."""
    if not BOT_TOKEN or not LOG_GROUP_ID or not topic_id:
        return False
    info = info or {}
    caption = caption or ""
    if caption and not (caption.startswith("<b>") and caption.endswith("</b>")):
        caption = _bold_text(caption)  # v178: plain caption/text bhi bold
    caption = _clip_caption(caption) if kind != "text" else caption  # v172
    if kind == "text" and len(caption) > 4096:
        caption = "<b>" + caption[3:-4][:4089] + "</b>"  # v178: bold tag bacha kar kaato
    try:
        method_map = {
            "video": "sendVideo", "audio": "sendAudio", "photo": "sendPhoto",
            "voice": "sendVoice", "video_note": "sendVideoNote",
            "document": "sendDocument", "text": "sendMessage",
        }
        method = method_map.get(kind, "sendDocument")
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
        data = {
            "chat_id": str(LOG_GROUP_ID),
            "message_thread_id": str(topic_id),
            "caption": caption or "",
        }
        # Caption _bold_text() se HTML (<b>) me hai — bina parse_mode ke
        # Bot API tags ko literal dikhayega, isliye HTML mode do.
        if caption:
            data["parse_mode"] = "HTML"
        files = None
        if kind == "text":
            data = {
                "chat_id": str(LOG_GROUP_ID),
                "message_thread_id": str(topic_id),
                "text": caption or "",
            }
            if caption:
                data["parse_mode"] = "HTML"
        elif file_id:
            # file_id se instant bhejo
            param = {"video": "video", "audio": "audio", "photo": "photo",
                     "voice": "voice", "video_note": "video_note"}.get(kind, "document")
            data[param] = file_id
            if kind == "video":
                if info.get("duration"):
                    data["duration"] = str(info["duration"])
                if info.get("width"):
                    data["width"] = str(info["width"])
                if info.get("height"):
                    data["height"] = str(info["height"])
            elif kind in ("audio", "voice"):
                if info.get("duration"):
                    data["duration"] = str(info["duration"])
        elif file_path and os.path.exists(file_path):
            # file upload karo (50MB tak Bot API limit)
            size = os.path.getsize(file_path)
            if size > 50 * 1024 * 1024:
                print(f"Bot API: file too big ({size}), skipping", flush=True)
                return False
            param = {"video": "video", "audio": "audio", "photo": "photo",
                     "voice": "voice", "video_note": "video_note"}.get(kind, "document")
            # v172: poori file RAM me mat padho (50MB tak RAM khaati thi) —
            # file handle stream hoga, post ke baad band hoga (neeche).
            files = {param: open(file_path, "rb")}
        else:
            return False
        sess = await _http()
        if files:
            form = _aiohttp.FormData()
            for k, v in data.items():
                form.add_field(k, v)
            for k, payload in files.items():
                form.add_field(k, payload, filename=os.path.basename(file_path))
            try:
                async with sess.post(url, data=form, timeout=300) as resp:
                    result = await resp.json()
            finally:
                for _fh in files.values():  # v172: stream handle band karo
                    try:
                        _fh.close()
                    except Exception:
                        pass
        else:
            async with sess.post(url, data=data, timeout=60) as resp:
                result = await resp.json()
        if result.get("ok"):
            return True
        print(f"Bot API failed: {result}", flush=True)
        return False
    except Exception as e:
        print(f"Bot API send failed: {e}", flush=True)
        return False


# --- GROUP TOPIC: raw API se bhejo (top_msg_id) [FALLBACK] ---
# Pyrogram 2.0.106 ke high-level send_* me top_msg_id nahi hai, isliye
# forum topic me bhejne ke liye raw messages.SendMedia use karna padta hai.
async def _raw_send_to_topic(client, peer, topic_id, kind, file_id=None,
                             file_path=None, caption="", info=None, thumb=None, prog_msg=None,
                             stats=None, dm_prog=None, err_out=None):  # v182: fail wajah caller ko
    """Topic me media bhejo (raw API, top_msg_id se).
    file_id diya to server-side instant, file_path diya to upload karke.
    Returns True/False."""
    from pyrogram import raw
    from pyrogram.file_id import FileId, FileType
    import random as _rand
    import mimetypes
    info = info or {}
    try:
        if file_id:
            # file_id se InputMedia banao
            fid = FileId.decode(file_id)
            if fid.file_type == FileType.PROFILE_PHOTO:
                # v150: profile-photo file_id direct photo ki tarah nahi
                # jata (PROFILE_PHOTO error aata tha) — fallback
                # download+upload apne aap chalega.
                if err_out is not None:  # v182
                    err_out.append("PROFILE_PHOTO file_id direct nahi jata")
                return False
            if fid.file_type == FileType.PHOTO:
                media = raw.types.InputMediaPhoto(
                    id=raw.types.InputPhoto(
                        id=fid.media_id,
                        access_hash=fid.access_hash,
                        file_reference=fid.file_reference or b""))
            else:
                media = raw.types.InputMediaDocument(
                    id=raw.types.InputDocument(
                        id=fid.media_id,
                        access_hash=fid.access_hash,
                        file_reference=fid.file_reference or b""))
        elif file_path and os.path.exists(file_path):
            if prog_msg is not None or stats is not None or dm_prog is not None:  # v174
                _up_start = time.time()
                _up_last = [time.time()]
                uploaded = await client.save_file(
                    file_path, progress=progress_bar,
                    progress_args=(
                        prog_msg, _up_start, _up_last,
                        f"🚀 Uploading • ID `{info.get('msg_id')}` • {info.get('file_name') or os.path.basename(file_path)}", stats, None, None, dm_prog))  # v174
            else:
                uploaded = await client.save_file(file_path)
            mime, _ = mimetypes.guess_type(file_path)
            mime = mime or "application/octet-stream"
            fname = os.path.basename(file_path)
            # v72 VIDEO-FORMAT FIX: video lecture ka format na badle.
            # (1) Bina extension wali video file ka mime octet-stream aa
            # jata tha — kind==video ho to video/mp4 force karo.
            # (2) Video jo DOCUMENT ki tarah bheji gayi thi (coaching
            # lectures aksar file ki tarah aate hain, .mp4 ke saath),
            # us par sirf Filename attribute lagta tha, isliye client
            # use playable video ki jagah generic file dikhata tha.
            # Ab document + video mime/extension par Video attribute
            # bhi lagao, taaki wo video ki tarah hi dikhe/play ho.
            _lower = fname.lower()
            _is_video_file = (kind == "video" or mime.startswith("video/")
                              or _lower.endswith((".mp4", ".mkv", ".mov", ".webm")))
            if kind == "video" and mime == "application/octet-stream":
                mime = "video/mp4"
            attrs = [raw.types.DocumentAttributeFilename(file_name=fname)]
            if kind == "video" or (_is_video_file and kind == "document"):
                attrs.append(raw.types.DocumentAttributeVideo(
                    duration=info.get("duration") or 0,
                    w=info.get("width") or 0,
                    h=info.get("height") or 0,
                    supports_streaming=True))
            elif kind == "audio":
                attrs.append(raw.types.DocumentAttributeAudio(
                    duration=info.get("duration") or 0,
                    performer=info.get("performer") or "",
                    title=info.get("title") or ""))
            elif kind == "voice":
                attrs.append(raw.types.DocumentAttributeAudio(
                    duration=info.get("duration") or 0, voice=True))
            elif kind == "video_note":
                attrs.append(raw.types.DocumentAttributeVideo(
                    duration=info.get("duration") or 0,
                    w=0, h=0, round_message=True))
            media = raw.types.InputMediaUploadedDocument(
                file=uploaded, mime_type=mime, attributes=attrs)
            if thumb and isinstance(thumb, str) and os.path.exists(thumb):
                try:
                    media.thumb = await client.save_file(thumb)
                except Exception:
                    pass
        else:
            if err_out is not None:  # v182
                err_out.append("file_id/file_path dono nahi mile")
            return False
        # Caption _bold_text() se HTML (<b>) me hai — raw API ko tags
        # hatake bold entity deni padti hai, warna tags literal dikhenge.
        cap_text = _clip_caption(caption or "")  # v172: 1024 limit
        cap_entities = None
        if (cap_text.startswith("<b>") and cap_text.endswith("</b>")
                and len(cap_text) > 7):
            import html as _html
            cap_text = _html.unescape(cap_text[3:-4])
        if cap_text:
            # v46 FIX: Telegram entity length UTF-16 code units me ginta hai,
            # Python len() emoji text me kam ginata tha -> ENTITY_BOUNDS_INVALID
            # v167: caption plain aaya ho (clone) tab bhi sara bold jayega.
            _cu16 = len(cap_text.encode("utf-16-le")) // 2
            cap_entities = [raw.types.MessageEntityBold(
                offset=0, length=_cu16)]
        _res = await client.invoke(raw.functions.messages.SendMedia(
            peer=peer,
            media=media,
            message=cap_text,
            entities=cap_entities,
            random_id=_rand.randint(1, 2**63 - 1),
            reply_to=(raw.types.InputReplyToMessage(reply_to_msg_id=int(topic_id), top_msg_id=int(topic_id)) if topic_id else None),
        ))
        # v95: bheje gaye message ki id wapas do (pin copy ke liye).
        # Callers sirf truthiness check karte hain, isliye id (int) bhi
        # True jaisa hi kaam karega; id na mile to pehle jaisa True.
        _mid = _updates_msg_id(_res)
        return _mid if _mid else True
    except Exception as e:
        print(f"Raw topic send failed: {e}", flush=True)
        if err_out is not None:  # v182: wajah card par dikhane ke liye
            err_out.append(f"{type(e).__name__}: {e}")
        return False


async def _find_topic_id(client, channel, title):
    """Group me title se topic dhoondo. Returns topic ID ya None.
    Partial match bhi karta hai (uid search ke liye).
    Do pass: pehle server-side q search, phir bina q ke poori list
    scan karke title me uid match (q kabhi-kabhi miss kar deta hai)."""
    from pyrogram import raw
    for query in (title, ""):
        try:
            res = await client.invoke(raw.functions.messages.GetForumTopics(
                peer=channel, offset_date=0, offset_id=0,
                offset_topic=0, limit=100, q=query))
            for t in res.topics:
                # Exact match ya uid/title ka partial match
                if t.title == title or title in t.title:
                    return t.id
        except Exception as e:
            print(f"Find topic failed: {e}", flush=True)
            return None
    return None


async def _botapi_create_topic(title):
    """Bot API se forum topic banao. Returns topic_id ya None.
    (Bots MTProto se nahi, lekin Bot API se topic bana SAKTE hain!)"""
    if not BOT_TOKEN or not LOG_GROUP_ID:
        return None
    try:
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/createForumTopic"
        data = {"chat_id": str(LOG_GROUP_ID), "name": title}
        sess = await _http()
        async with sess.post(url, data=data, timeout=30) as resp:
            result = await resp.json()
        if result.get("ok"):
            tid = result["result"].get("message_thread_id")
            print(f"[TOPIC] Bot API se topic banaya: {tid}", flush=True)
            return tid
        print(f"[TOPIC] createForumTopic failed: {result}", flush=True)
    except Exception as e:
        print(f"[TOPIC] createForumTopic exception: {e}", flush=True)
    return None


async def _botapi_create_topic_for_chat(chat_id, title):
    if not BOT_TOKEN or not chat_id:
        return None
    try:
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/createForumTopic"
        data = {"chat_id": str(chat_id), "name": (title or "Folder")[:100]}
        sess = await _http()
        async with sess.post(url, data=data, timeout=30) as resp:
            result = await resp.json()
        if result.get("ok"):
            tid = result["result"].get("message_thread_id")
            print(f"[FBATCH] Bot API se topic banaya: {tid} in {chat_id}", flush=True)
            return tid
        print(f"[FBATCH] Bot API topic fail: {result}", flush=True)
    except Exception as e:
        print(f"[FBATCH] Bot API topic exception: {e}", flush=True)
    return None


async def get_or_create_topic(userbot, uid):
    """LOG_GROUP me user ke naam ka forum topic (folder). Ek baar banega,
    phir wahi reuse hoga.
    NOTE: userbot use hota hai kyunki BOTS channels.GetForumTopics/
    CreateForumTopic use NAHI kar sakte (BOT_METHOD_INVALID)!
    Returns: topic ID. Fail par None."""
    print("[TOPIC] log-group folder check ho raha hai", flush=True)  # v167: ID log me nahi
    if not LOG_GROUP_ID:
        return None
    # STEP 1: Pehle stored topic ID check karo (fast path)
    topics = _load_json(TOPICS_FILE, {})
    stored = topics.get(str(uid))
    if stored:
        print("[TOPIC] Stored folder mil gaya", flush=True)
        return stored
    # STEP 2: Stored nahi hai (redeploy par wipe ho gaya?) —
    # to group me EXISTING topic search karo (uid se), naya mat banao!
    # Title format: "{Name} • {uid}" — uid se search karo.
    # PEHLE owner ke apne userbot (global `user`) se search karo — wahi
    # account log group ka member/admin hai. Per-user userbot group me
    # hota hi nahi, isliye usse search hamesha fail hota tha aur har
    # redeploy ke baad NAYA folder ban jata tha (duplicate folders bug)!
    search_clients = []
    if user is not None:
        search_clients.append(user)
    if userbot is not None and userbot is not user:
        search_clients.append(userbot)
    for sc in search_clients:
        try:
            peer = await sc.resolve_peer(LOG_GROUP_ID)
            found_id = await _find_topic_id(sc, peer, str(uid))
            if found_id:
                print("[TOPIC] ✅ EXISTING folder mil gaya", flush=True)
                topics[str(uid)] = found_id
                _save_json(TOPICS_FILE, topics)
                return found_id
        except Exception as e:
            print(f"[TOPIC] Search failed: {e}", flush=True)
    if search_clients:
        print(f"[TOPIC] Existing topic nahi mila, naya banayenge", flush=True)
    # STEP 3: Naya topic Bot API se banao (bot MTProto se nahi bana sakta!)
    # Title ke liye user ka naam lao (bot client se, userbot se nahi)
    title = f"User • {uid}"
    try:
        # Bot client global 'app' se user info lao
        u = await app.get_users(uid)
        title = f"{(u.first_name or 'User')[:25]} • {uid}"
    except Exception:
        pass
    print("[TOPIC] Naya folder bana raha hun", flush=True)
    topic_id = await _botapi_create_topic(title)
    if topic_id:
        topics[str(uid)] = topic_id
        _save_json(TOPICS_FILE, topics)
        print("[TOPIC] ✅ SUCCESS: folder ban gaya", flush=True)
        return topic_id
    print(f"[TOPIC] ❌ FAILED: topic nahi ban saka", flush=True)
    return None


# --- PHASE 2: UPLOAD (hamesha ORDER me, ek-ek karke) ---
async def _fast_group_copy(client, group_id, topic_id, kind, file_id, cap, info):
    """Fast path ke baad log-group topic me copy (bot ka apna file_id —
    instant, server-side). Fail ho to bas log karo, delivery rukti nahi."""
    if not group_id:
        return
    if topic_id:
        ok = await _botapi_send_to_topic(
            kind, file_id=file_id, caption=cap, topic_id=topic_id, info=info)
        if not ok:
            try:
                peer = await client.resolve_peer(group_id)
                ok = await _raw_send_to_topic(
                    client, peer, topic_id, kind,
                    file_id=file_id, caption=cap, info=info)
            except Exception as e:
                print(f"Group file_id send failed: {e}", flush=True)
        if not ok:
            # v188: topic purana/band ho to lecture gayab na ho —
            # General me copy bhejo.
            try:
                await _send_by_file_id(client, group_id, kind,
                                       file_id, cap, info)
                print("[LOG] topic fail, General me copy gayi", flush=True)
            except Exception as e:
                print(f"[LOG] General copy bhi fail: {e}", flush=True)
    else:
        # topic nahi bana to General me bhejo (fallback)
        try:
            await _send_by_file_id(client, group_id, kind, file_id, cap, info)
        except Exception as e:
            print(f"Group file_id send failed: {e}", flush=True)


async def _direct_fast(client, dest_chat, group_id, topic_id, kind, file_id, cap, info):
    """Bot ka apna file_id direct bhejo (public source jab bot khud fetch
    karta hai). Returns True/False."""
    try:
        _sent = await _send_by_file_id(client, dest_chat, kind, file_id, cap, info)
    except Exception as e:
        print(f"Direct fast path failed ({info['msg_id']}): {e}", flush=True)
        return False
    await _fast_group_copy(client, group_id, topic_id, kind, file_id, cap, info)
    info["bot_file_id"] = _sent_file_id(_sent, kind) or file_id  # v192 cache
    print(f"⚡ INSTANT (direct) msg {info['msg_id']}", flush=True)
    # v96: sent id wapas do (batch->channel pin ke liye); na mile to True.
    return getattr(_sent, "id", None) or True


# Protected-content chats ("Restrict saving content" ON) jahan Telegram
# file reference re-send block kar deta hai — unke liye har file par transfer
# try karna bekar failed calls hain, isliye ek baar pata chalne ke baad skip.
_TRANSFER_BLOCKED_CHATS = set()


def _note_transfer_block(err, src_chat_id):
    es = str(err).upper()
    if src_chat_id and ("RESTRICT" in es or "FORWARD" in es):
        _TRANSFER_BLOCKED_CHATS.add(src_chat_id)
        print(f"[TRANSFER] chat {src_chat_id} protected hai — is chat ki "
              "baaki files seedha download se aayengi", flush=True)


async def _transfer_fast(client, userbot, dest_chat, group_id, topic_id,
                         kind, file_id, cap, info,
                         dest_thread_id=None, err_out=None):  # v182: dest folder topic + fail wajah
    """v86: TRANSFER FAST PATH wapas (v43 wali bot ki khasiyat, v44 me hati thi).
    Problem: userbot ka fetch kiya file_id BOT use nahi kar sakta (MEDIA_EMPTY),
    isliye har private file download+upload hoti thi (2x time).
    Trick: userbot wahi file_id BOT ke PM me bhej deta hai (server-side,
    instant — koi download nahi), phir bot us message ko user tak COPY kar
    deta hai (wo bhi server-side instant). Copy me bot ka apna file_id ban
    jata hai, jisse topic me bhi instant copy hota hai. Returns True/False.
    Fail ho to caller download+upload fallback par jayega — kuch regress nahi hoga."""
    if not BOT_USERNAME or userbot is None:
        if err_out is not None:  # v182
            err_out.append("BOT_USERNAME/login account nahi hai")
        return False
    # Protected chat me pehle hi block ho chuka hai to transfer skip karo
    src_chat = getattr(info.get("target_msg"), "chat", None)
    src_chat_id = getattr(src_chat, "id", None)
    if src_chat_id and src_chat_id in _TRANSFER_BLOCKED_CHATS:
        if err_out is not None:  # v182
            err_out.append("transfer pehle protected wajah se band hai")
        return False
    # 1) userbot file_id BOT ko PM kare (instant)
    sent = None
    for _t_att in range(2):
        try:
            sent = await _send_by_file_id(userbot, BOT_USERNAME, kind, file_id, cap, info)
            break
        except FloodWait as _tfw:
            if _t_att == 0 and int(getattr(_tfw, "value", 0)) <= 60:
                if not await _flood_sleep(_tfw.value, cap=60):
                    return False
                continue
            print(f"Transfer send FloodWait ({info['msg_id']}): {_tfw}", flush=True)
            return False
        except Exception as e:
            print(f"Transfer send failed ({info['msg_id']}): {e}", flush=True)
            if err_out is not None:  # v182
                err_out.append(f"bot ko bhejna fail: {type(e).__name__}: {e}")
            _note_transfer_block(e, src_chat_id)
            return False
    if sent is None:
        return False
    # Bot ke liye transfer chat = userbot wale account ki ID (private chat
    # har taraf se dusri party ki ID se jaani jaati hai)
    peer_uid = getattr(sent.from_user, "id", None) if sent.from_user else None
    if not peer_uid:
        try:
            peer_uid = (await userbot.get_me()).id
        except Exception:
            return False
    tmid = sent.id
    try:
        # 2) bot transfer message ko COPY karke asli destination de (instant)
        # v182: folder copy me dest topic bhi lagega, warna file General
        # me jaati thi isliye clone me ye rasta use hi nahi hota tha.
        _copy_kw182 = ({"message_thread_id": int(dest_thread_id)}
                       if dest_thread_id else {})
        copied = None
        for _c_att in range(2):
            try:
                copied = await client.copy_message(
                    dest_chat, peer_uid, tmid, **_copy_kw182)
                break
            except FloodWait as _cfw:
                if _c_att == 0 and int(getattr(_cfw, "value", 0)) <= 60:
                    if not await _flood_sleep(_cfw.value, cap=60):
                        return False
                    continue
                raise
        if copied is None:
            return False
        # 3) topic me bhi — copy se mila BOT ka file_id use karke (instant)
        bot_fid = _sent_file_id(copied, kind)
        if group_id and topic_id and bot_fid:
            await _botapi_send_to_topic(
                kind, file_id=bot_fid, caption=cap,
                topic_id=topic_id, info=info)
        elif group_id and bot_fid:
            try:
                await _send_by_file_id(client, group_id, kind, bot_fid, cap, info)
            except Exception:
                pass
        info["bot_file_id"] = bot_fid  # v192 cache
        print(f"⚡ INSTANT (transfer) msg {info['msg_id']}", flush=True)
        # v96: copied id wapas do (pin ke liye); na mile to True.
        return getattr(copied, "id", None) or True
    except Exception as e:
        print(f"Transfer copy failed ({info['msg_id']}): {e}", flush=True)
        if err_out is not None:  # v182
            err_out.append(f"bot copy fail: {type(e).__name__}: {e}")
        _note_transfer_block(e, src_chat_id)
        return False
    finally:
        # 4) transfer message hata do — user ke chat me wo dikhna nahi chahiye
        try:
            await client.delete_messages(peer_uid, [tmid])
        except Exception:
            pass


# --- v194 STREAMING TRANSFER ---
# Download parts aate hi upload parts bhej do — poori file disk/RAM
# par jama nahi hoti. v204: O(1) download workers + bounded 6MB queue +
# shared DC FloodWait cooldown + deadlock-free failure propagation.
async def _stream_save_big(client, userbot, info, stats, uid,
                           prog_msg, dest_prog_msg, fname, cancel_event=None):
    from pyrogram import raw as _raw
    from pyrogram.file_id import FileId, FileType
    file_size = info.get("file_size", 0) or 0
    msg_id = info["msg_id"]
    fid = FileId.decode(info["file_id"])
    if fid.file_type == FileType.PHOTO:
        location = _raw.types.InputPhotoFileLocation(
            id=fid.media_id, access_hash=fid.access_hash,
            file_reference=fid.file_reference,
            thumb_size=fid.thumbnail_size)
    else:
        location = _raw.types.InputDocumentFileLocation(
            id=fid.media_id, access_hash=fid.access_hash,
            file_reference=fid.file_reference,
            thumb_size=fid.thumbnail_size)
    dl_dc = fid.dc_id
    dl_pool = await _get_media_pool(userbot, dl_dc, n=MULTI_PARTS)
    up_dc = await client.storage.dc_id()
    up_pool = list(await _get_media_pool(
        client, up_dc, n=UPLOAD_WORKERS))[:UPLOAD_WORKERS]
    if not dl_pool or not up_pool:
        raise RuntimeError("stream: media pool nahi mila")
    total_up = (file_size + _UPLOAD_PART_SIZE - 1) // _UPLOAD_PART_SIZE
    n_dl = (file_size + MULTI_CHUNK - 1) // MULTI_CHUNK
    big_id = client.rnd_id()
    queue = asyncio.Queue(maxsize=12)  # v204: max ~6MB RAM on Koyeb Free 512MB
    dl_done = [0]
    up_done = [0]
    next_dl = [0]
    abort_err = [None]
    start = time.time()
    last_upd = [0.0]
    label = (f"🚀 Streaming Upload • ID `{msg_id}` • "
             f"{info.get('file_name', 'file')}")
    print(f"[STREAM] msg {msg_id}: {file_size} bytes, "
          f"{n_dl} download parts ({len(dl_pool)} dl sess, DC{dl_dc}) -> "
          f"{total_up} upload parts ({len(up_pool)} up sess, DC{up_dc})",
          flush=True)
    _set_activity(stats, f"⚡ Streaming • {file_size // 1048576} MB")

    async def _progress():
        _now = time.time()
        if _now - last_upd[0] < 1:
            return
        last_upd[0] = _now
        _el = max(_now - start, 0.1)
        if stats is not None:
            try:
                _dl_now = dl_done[0] / _el
                _ul_now = up_done[0] / _el
                stats.dl_speed = (0.7 * stats.dl_speed + 0.3 * _dl_now
                                  if stats.dl_speed else _dl_now)
                stats.ul_speed = (0.7 * stats.ul_speed + 0.3 * _ul_now
                                  if stats.ul_speed else _ul_now)
                stats.cur_speed = stats.ul_speed
                stats.cur_done = up_done[0]
                stats.cur_total = file_size
                stats.activity = (
                    f"⚡ Streaming ⬇{dl_done[0] * 100 // max(file_size, 1)}% "
                    f"⬆{up_done[0] * 100 // max(file_size, 1)}%")
                stats.activity_time = _now
            except Exception:
                pass
        try:
            await progress_bar(
                min(up_done[0], file_size), file_size, prog_msg,
                start, last_upd, label, stats, uid, client,
                dest_prog_msg)
        except Exception:
            pass

    async def _put_queue_safe(item):
        while True:
            if abort_err[0] is not None:
                raise abort_err[0]
            if cancel_event is not None and cancel_event.is_set():
                raise asyncio.CancelledError()
            try:
                await asyncio.wait_for(queue.put(item), timeout=1.0)
                return
            except asyncio.TimeoutError:
                continue

    async def _dl_worker(widx):
        # v204: O(1) persistent download worker
        while True:
            if abort_err[0] is not None:
                raise abort_err[0]
            if cancel_event is not None and cancel_event.is_set():
                raise asyncio.CancelledError()
            p = next_dl[0]
            if p >= n_dl:
                return
            next_dl[0] = p + 1
            offset = p * MULTI_CHUNK
            r = None
            for attempt in range(5):
                if abort_err[0] is not None:
                    raise abort_err[0]
                if not await _dc_wait_cooldown(
                        userbot, dl_dc, cancel_event=cancel_event, stats=stats):
                    raise asyncio.CancelledError()
                sess = dl_pool[(widx + attempt) % len(dl_pool)]
                try:
                    r = await asyncio.wait_for(
                        sess.invoke(
                            _raw.functions.upload.GetFile(
                                location=location, offset=offset,
                                limit=MULTI_CHUNK),
                            retries=2, sleep_threshold=0),
                        timeout=DL_PART_TIMEOUT)
                    _dc_note_ok(userbot, dl_dc)
                    break
                except FloodWait as e:
                    if attempt == 4:
                        raise
                    _fw_s = int(getattr(e, "value", 10))
                    _dc_note_flood(userbot, dl_dc, _fw_s, uid=uid)
                    if not await _flood_sleep(_fw_s, cancel_event=cancel_event, stats=stats):
                        raise
                except (asyncio.TimeoutError, TimeoutError):
                    if attempt == 4:
                        raise
                    print(f"[STREAM-STALL] part {p}: {DL_PART_TIMEOUT}s timeout, "
                          f"dusre session se retry {attempt + 1}/4",
                          flush=True)
                    await asyncio.sleep(min(2 ** attempt, 10))
                except Exception as e:
                    if _is_file_ref_error(e):
                        raise
                    if not _is_net_reset_error(e) or attempt == 4:
                        raise
                    await asyncio.sleep(min(2 ** (attempt + 1), 12))
            if not isinstance(r, _raw.types.upload.File):
                raise RuntimeError("stream: CDN redirect / galat jawab")
            data = r.bytes
            dl_done[0] += len(data)
            # 1MB download part = 2 upload parts (512KB)
            base = offset // _UPLOAD_PART_SIZE
            for i in range(0, len(data), _UPLOAD_PART_SIZE):
                await _put_queue_safe((base + i // _UPLOAD_PART_SIZE,
                                       data[i:i + _UPLOAD_PART_SIZE]))
            await _progress()

    async def _up_worker(idx):
        sess = up_pool[idx % len(up_pool)]
        while True:
            item = await queue.get()
            try:
                if item is None:
                    return
                part, data = item
                tries = 0
                while True:
                    if cancel_event is not None and cancel_event.is_set():
                        raise asyncio.CancelledError()
                    if not await _dc_wait_cooldown(
                            client, up_dc, cancel_event=cancel_event, stats=stats):
                        raise asyncio.CancelledError()
                    try:
                        await asyncio.wait_for(
                            sess.invoke(
                                _raw.functions.upload.SaveBigFilePart(
                                    file_id=big_id, file_part=part,
                                    file_total_parts=total_up,
                                    bytes=data),
                                retries=2, sleep_threshold=0),
                            timeout=60)
                        _dc_note_ok(client, up_dc)
                        break
                    except (TimeoutError, asyncio.TimeoutError):
                        tries += 1
                        if tries > 4:
                            raise
                        sess = up_pool[(idx + tries) % len(up_pool)]
                        print(f"[STREAM-UP-STALL] part {part}: "
                              f"timeout, dusre session se retry "
                              f"{tries}/4", flush=True)
                        await asyncio.sleep(min(2 ** tries, 10))
                    except FloodWait as e:
                        tries += 1
                        if tries > 6:
                            raise
                        _fw_s = int(getattr(e, "value", 10))
                        _dc_note_flood(client, up_dc, _fw_s, uid=uid)
                        if not await _flood_sleep(_fw_s, cancel_event=cancel_event, stats=stats):
                            raise
                    except Exception as e:
                        tries += 1
                        if tries > 3:
                            raise
                        if _is_net_reset_error(e):
                            sess = up_pool[(idx + tries) % len(up_pool)]
                        await asyncio.sleep(min(2 ** tries, 10))
                up_done[0] += len(data)
                await _progress()
            except BaseException as _ue:
                if abort_err[0] is None:
                    abort_err[0] = _ue
                raise
            finally:
                queue.task_done()

    _n_dl = min(MULTI_PARTS, max(1, len(dl_pool)), n_dl)
    _n_up = min(len(up_pool) * UPLOAD_PARTS_PER_SESSION, 8, total_up)

    async def _run_dl_group():
        _dlt = [asyncio.create_task(_dl_worker(i)) for i in range(_n_dl)]
        try:
            await asyncio.gather(*_dlt)
            for _ in range(_n_up):
                await _put_queue_safe(None)
        except BaseException as _de:
            if abort_err[0] is None:
                abort_err[0] = _de
            for _t in _dlt:
                _t.cancel()
            await asyncio.shield(asyncio.gather(*_dlt, return_exceptions=True))
            raise

    dl_group = asyncio.create_task(_run_dl_group())
    up_tasks = [asyncio.create_task(_up_worker(i)) for i in range(_n_up)]
    all_tasks = [dl_group] + up_tasks
    try:
        # v204: FIRST_EXCEPTION prevents deadlock if an upload worker fails
        # while download workers are blocked waiting on a full queue!
        _done, _pending = await asyncio.wait(
            all_tasks, return_when=asyncio.FIRST_EXCEPTION)
        _err = next((t.exception() for t in _done if not t.cancelled() and t.exception()), None)
        if _err is not None:
            raise _err
        if _pending:
            await asyncio.gather(*_pending)
    except BaseException:
        for _t in all_tasks:
            _t.cancel()
        await asyncio.shield(asyncio.gather(*all_tasks, return_exceptions=True))
        raise
    if dl_done[0] != file_size or up_done[0] != file_size:
        raise RuntimeError(
            f"stream: size mismatch dl={dl_done[0]} up={up_done[0]} "
            f"chahiye={file_size}")
    _el = max(time.time() - start, 0.1)
    print(f"[STREAM] msg {msg_id} OK: {file_size // 1048576} MB "
          f"{_el:.0f}s me ({file_size / _el / 1048576:.1f} MB/s)",
          flush=True)
    return _raw.types.InputFileBig(
        id=big_id, parts=total_up, name=fname)


async def _stream_send(client, dest_chat, kind, input_big, cap,
                       info, fname, thumb=None):
    """Streaming se upload ho chuki file ko raw SendMedia se bhejo.
    Returns sent message (get_messages se) ya None — fail par
    exception, caller purana rasta chalega."""
    from pyrogram import raw as _raw
    import mimetypes as _mt
    import random as _rand
    mime, _ = _mt.guess_type(fname)
    mime = mime or "application/octet-stream"
    _lower = fname.lower()
    _is_video = (kind == "video" or mime.startswith("video/")
                 or _lower.endswith((".mp4", ".mkv", ".mov", ".webm")))
    if kind == "video" and mime == "application/octet-stream":
        mime = "video/mp4"
    attrs = [_raw.types.DocumentAttributeFilename(file_name=fname)]
    if kind == "video" or (_is_video and kind == "document"):
        attrs.append(_raw.types.DocumentAttributeVideo(
            duration=info.get("duration") or 0,
            w=info.get("width") or 0, h=info.get("height") or 0,
            supports_streaming=True))
    elif kind == "audio":
        attrs.append(_raw.types.DocumentAttributeAudio(
            duration=info.get("duration") or 0,
            performer=info.get("performer") or "",
            title=info.get("title") or ""))
    media = _raw.types.InputMediaUploadedDocument(
        file=input_big, mime_type=mime, attributes=attrs)
    if thumb and isinstance(thumb, str) and os.path.exists(thumb):
        try:
            media.thumb = await client.save_file(thumb)
        except Exception:
            pass
    cap_text = _clip_caption(cap or "")
    cap_entities = None
    if (cap_text.startswith("<b>") and cap_text.endswith("</b>")
            and len(cap_text) > 7):
        import html as _html
        cap_text = _html.unescape(cap_text[3:-4])
    if cap_text:
        _cu16 = len(cap_text.encode("utf-16-le")) // 2
        cap_entities = [_raw.types.MessageEntityBold(
            offset=0, length=_cu16)]
    peer = await client.resolve_peer(dest_chat)
    _res = await client.invoke(_raw.functions.messages.SendMedia(
        peer=peer, media=media, message=cap_text,
        entities=cap_entities,
        random_id=_rand.randint(1, 2**63 - 1)))
    _mid = _updates_msg_id(_res)
    if not _mid:
        raise RuntimeError("stream send: message id nahi mila")
    # v194 bugfix: message ja chuka hai, get_messages ek baar fail
    # ho to dobara try karo — warna log copy/cache chhoot jata tha
    for _try194 in range(3):
        try:
            _sent = await client.get_messages(dest_chat, _mid)
            if _sent is not None and not getattr(_sent, "empty", False):
                _verify_record(_sent)  # v194: verification me gino
                return _sent
        except Exception:
            pass
        await asyncio.sleep(2)
    print(f"[STREAM] send ho gaya par message record nahi mila "
          f"(id {_mid}) — log copy/cache is baar chhoot sakta hai",
          flush=True)
    return None


async def upload_one(client, userbot, uid, dest_chat, topic_id, status_msg, info, stats=None, prog_msg=None, fast_only=False, dest_prog_msg=None):
    """Ek file deliver karo: personal (dest_chat) + group topic (LOG_GROUP_ID).
    FAST PATH: file_id se instant bhejo (no download/upload).
    SLOW PATH: download karo, settings lagao, phir upload karo.
    status_msg = pinned batch status (sirf _update_batch_status).
    prog_msg = alag per-file progress message (sirf progress_bar).
    dest_prog_msg = v109: dest (auto channel/group) me bhi wahi card.
    v96 PIN-COPY: info["pinned"] ho aur dest channel ho (settings chat_id
    se set, personal chat nahi) to delivered message dest me bhi pin hoga.
    Pin fail ho to delivery fail nahi hoti."""
    kind = info["kind"]
    s = get_settings(uid)
    group_id = LOG_GROUP_ID
    # v96: dest channel hai ya personal chat? chat_id set ho (uid se alag)
    # to channel/group, warna personal chat — pin sirf channel par.
    try:
        _dest_is_channel = int(dest_chat) != int(uid)
    except Exception:
        _dest_is_channel = False
    # v43 caption helper: (1) original caption par remove/replace rules,
    # (2) caption template REPLACE nahi — original ke NICHE append hoga,
    # (3) phir bold. Slow path me rename ke baad naye naam se dobara
    # banane ke liye bhi yahi use hota hai.
    _orig_cap = info.get("caption") or ""

    def _make_cap(fname):
        c = apply_text_rules(_orig_cap, s)
        if c != _orig_cap:
            print(f"[CAPTION] rules lage msg {info.get('msg_id')}", flush=True)
        if s["caption"]:
            # v193: user ka custom caption ho to destination par
            # wahi lagega, original caption uske neeche nahi judega.
            try:
                tpl = s["caption"].format(filename=fname)
            except Exception:
                tpl = s["caption"]
            c = tpl
        # v172: caption 1024 limit par kaato, warna direct aur fallback
        # dono fail hote the aur poora download barbaad jata tha.
        return _clip_caption(_bold_text(c)) if c else ""

    def _clean():
        if info.get("tmpdir"):
            shutil.rmtree(info["tmpdir"], ignore_errors=True)

    async def _send_raw_text(target_chat, text, entities, reply_to_top_id=None):
        """Raw Telegram entities (including custom emoji) ke saath text bhejo."""
        from pyrogram import raw
        import random as _rand
        peer = await client.resolve_peer(target_chat)
        # v178: source entities/custom emoji ke upar poora text bold
        _ents178 = list(entities or [])
        _ents178.append(raw.types.MessageEntityBold(
            offset=0, length=len(text.encode("utf-16-le")) // 2))
        kwargs = {
            "peer": peer,
            "message": text,
            "random_id": _rand.randint(1, 2**63 - 1),
            "entities": _ents178,
        }
        if reply_to_top_id:
            # FIX 2026-12-02 (Kurigram): SendMessage me top_msg_id
            # hata diya gaya hai; topic ab reply_to se lagta hai.
            kwargs["reply_to"] = raw.types.InputReplyToMessage(
                reply_to_msg_id=int(reply_to_top_id),
                top_msg_id=int(reply_to_top_id))
        result = await client.invoke(raw.functions.messages.SendMessage(**kwargs))
        # Kuch update variants message ID expose nahi karte. -1 ka matlab
        # request accepted, ID unavailable; ise failure samajhkar duplicate
        # fallback send nahi karna chahiye.
        return _updates_msg_id(result) or -1

    async def _to_group_text(text, source_entities=None, raw_entities=False):
        if not group_id:
            return
        try:
            if raw_entities and source_entities:
                await _send_raw_text(group_id, text, source_entities,
                                     reply_to_top_id=topic_id)
            elif topic_id:
                peer = await client.resolve_peer(group_id)
                from pyrogram import raw
                import random as _rand
                # HTML bold ko raw Telegram entity me badlo.
                entities = None
                plain = text
                if text.startswith("<b>") and text.endswith("</b>") and len(text) > 7:
                    plain = text[3:-4]
                    import html as _html
                    plain = _html.unescape(plain)
                    _u16 = len(plain.encode("utf-16-le")) // 2
                    entities = [raw.types.MessageEntityBold(offset=0, length=_u16)]
                try:
                    await client.invoke(raw.functions.messages.SendMessage(
                        peer=peer, message=plain,
                        random_id=_rand.randint(1, 2**63 - 1),
                        reply_to=raw.types.InputReplyToMessage(reply_to_msg_id=int(topic_id), top_msg_id=int(topic_id)), entities=entities))
                except Exception:
                    await client.invoke(raw.functions.messages.SendMessage(
                        peer=peer, message=plain,
                        random_id=_rand.randint(1, 2**63 - 1),
                        reply_to=raw.types.InputReplyToMessage(reply_to_msg_id=int(topic_id), top_msg_id=int(topic_id)), entities=None))
            else:
                if source_entities:
                    try:
                        _g_ents178 = list(source_entities) + [MessageEntity(
                            type=enums.MessageEntityType.BOLD, offset=0,
                            length=len(text.encode("utf-16-le")) // 2,
                            client=client)]  # v178: group copy bhi bold
                        await client.send_message(
                            group_id, text, entities=_g_ents178, parse_mode=None)
                    except Exception:
                        await client.send_message(
                            group_id, text, parse_mode=enums.ParseMode.HTML)
                else:
                    await client.send_message(
                        group_id, text, parse_mode=enums.ParseMode.HTML)
        except Exception as e:
            print(f"Group text send failed: {e}", flush=True)

    try:
        # caption: rules + append template (v43), bold ke saath
        cap = _make_cap(info.get("file_name", "file"))

        if kind == "text":
            _original_text = info.get("text") or ""
            _processed_text = apply_text_rules(_original_text, s)
            _source_entities = info.get("entities") or []
            _raw_entities = info.get("raw_entities") or []
            # v172: text 4096 limit par kaato; kata ho to entities ke
            # offsets galat ho jayenge, isliye wo hata do (plain jayega).
            if len(_processed_text) > 4096:
                _processed_text = _clip_text(_processed_text)
                _source_entities = []
                _raw_entities = []
            _sent_txt_id = None

            # Raw fallback entities ko raw SendMessage se bhejo. Isse custom
            # emoji entities (document_id), formatting aur links preserve hote hain.
            # Remove/replace rules text badal dein to entity offsets invalid honge.
            if _raw_entities and _processed_text == _original_text:
                try:
                    _sent_txt_id = await _send_raw_text(
                        dest_chat, _processed_text, _raw_entities)
                    if not _sent_txt_id:
                        raise RuntimeError("Telegram raw send request fail hua")
                    await _to_group_text(
                        _processed_text, _raw_entities, raw_entities=True)
                except Exception as _raw_send_error:
                    print(
                        f"[TEXT RAW ENTITY] msg {info.get('msg_id')}: "
                        f"raw entity send failed, plain fallback: {_raw_send_error}",
                        flush=True)
                    _sent_txt = await client.send_message(
                        dest_chat, _processed_text, parse_mode=None)
                    _sent_txt_id = _sent_txt.id
                    await _to_group_text(_processed_text)
            elif _source_entities and _processed_text == _original_text:
                try:
                    # v178: source formatting ke upar poora text bold
                    _bold_ents178 = list(_source_entities) + [MessageEntity(
                        type=enums.MessageEntityType.BOLD, offset=0,
                        length=len(_processed_text.encode("utf-16-le")) // 2,
                        client=client)]
                    _sent_txt = await client.send_message(
                        dest_chat, _processed_text,
                        entities=_bold_ents178, parse_mode=None)
                    _sent_txt_id = _sent_txt.id
                    await _to_group_text(_processed_text, _source_entities)
                except Exception as _entity_err:
                    print(
                        f"[TEXT ENTITY] msg {info.get('msg_id')}: entity send "
                        f"failed, plain fallback: {_entity_err}", flush=True)
                    _sent_txt = await client.send_message(
                        dest_chat, _bold_text(_processed_text),
                        parse_mode=enums.ParseMode.HTML)
                    _sent_txt_id = _sent_txt.id
                    await _to_group_text(_bold_text(_processed_text))
            else:
                # Rules lagne par original entities ke offsets match nahi karenge.
                bold_text = _bold_text(_processed_text)
                _sent_txt = await client.send_message(
                    dest_chat, bold_text, parse_mode=enums.ParseMode.HTML)
                _sent_txt_id = _sent_txt.id
                await _to_group_text(bold_text)

            if info.get("media_unsupported"):
                print(
                    f"[BATCH NOTE] msg {info.get('msg_id')}: unsupported media "
                    "attach tha; sirf uska text/caption copy hua, media nahi.",
                    flush=True)
            info["delivered_fast"] = True
            if (info.get("pinned") and _dest_is_channel
                    and isinstance(_sent_txt_id, int) and _sent_txt_id > 0):
                if await _pin_delivered(userbot, client, dest_chat, _sent_txt_id):
                    info["pinned_done"] = True
            return True
        # v192 CACHE HIT: wahi source file pehle ja chuki hai to
        # download/transfer skip — cache ke bot file_id se turant.
        # Settings se file badalni ho (rename/watermark/thumb) to
        # cache nahi chalega, purana rasta chalega.
        _cache_e192 = None
        if not _needs_file(s, info):
            _cache_e192 = _cache_lookup(info)
        if _cache_e192:
            _ck192 = _cache_e192.get("kind") or (
                info.get("real_kind") if kind == "too_big" else kind)
            try:
                _csent192 = await _send_by_file_id(
                    client, dest_chat, _ck192,
                    _cache_e192["file_id"], cap, info)
                # v192 bugfix: cache hit par log group me dobara copy
                # nahi — file wahan pehle se hai, duplicate jata tha
                info["delivered_fast"] = True
                info["from_cache"] = True
                print(f"[CACHE] cache se mila msg {info['msg_id']} "
                      "— download skip", flush=True)
                _set_activity(stats, f"⚡ Cache se mila • ID {info['msg_id']}")
                _done192 = f"✅ {_fancy('Sent')} • ID `{info.get('msg_id')}`"
                if prog_msg is not None:
                    await safe_edit(prog_msg, _done192)
                if dest_prog_msg is not None:
                    await safe_edit(dest_prog_msg, _done192)
                if (info.get("pinned") and _dest_is_channel
                        and isinstance(getattr(_csent192, "id", None), int)):
                    if await _pin_delivered(
                            userbot, client, dest_chat, _csent192.id):
                        info["pinned_done"] = True
                return True
            except Exception as _ce192:
                print(f"[CACHE] cache send fail msg {info['msg_id']}: "
                      f"{_ce192} — purana rasta chalega", flush=True)
                _cache_drop(info)
        if kind == "too_big":
            # v139: 2GB+ file download nahi hogi, par server-side
            # direct/transfer copy pehle try karo — wo size limit
            # se bandha nahi hai. Fail ho tabhi purana fail message.
            _rk = info.get("real_kind") or "document"
            _fid = info.get("file_id")
            _ok_big = None
            if _fid and (userbot is None or userbot is client):
                _ok_big = await _direct_fast(
                    client, dest_chat, group_id, topic_id,
                    _rk, _fid, cap, info)
            elif _fid and userbot is not None:
                _ok_big = await _transfer_fast(
                    client, userbot, dest_chat, group_id, topic_id,
                    _rk, _fid, cap, info)
            if _ok_big:
                info["delivered_fast"] = True
                if not _needs_file(s, info):  # v192
                    await _cache_store(client, info, _rk,
                                       info.get("bot_file_id"), cap)
                print(f"[BATCH] msg {info['msg_id']}: 2GB+ file direct copy ho gayi", flush=True)
                return True
            print(f"[BATCH FAIL] msg {info['msg_id']}: TOO_BIG (2GB se badi, direct bhi fail)", flush=True)
            await client.send_message(
                dest_chat,
                f"⚠️ **Message {info['msg_id']}:** File 2GB se badi hai aur direct copy bhi nahi hui.",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return False

        # === FAST PATH: file_id se INSTANT bhejo (sirf BOT ka apna file_id) ===
        # v86: transfer path WAPAS (v44 me hata tha, user ne wapas maanga —
        # yehi bot ki khasiyat thi). Userbot wale file_id par bot ka direct
        # send MEDIA_EMPTY par fail hota hai, isliye private source par pehle
        # transfer try hoga (neeche), fail ho to download+upload fallback.
        file_id = info.get("file_id")
        # v49 /public: file_id fast path tab bhi jab settings (remove/
        # rename/watermark) lagi hon — caption ke rules upar _make_cap me
        # lag chuke hain, isliye caption saaf milega; sirf filename
        # rename/watermark/thumbnail skip honge (unhe download chahiye).
        if (file_id and (fast_only or not _needs_file(s, info))
                and (userbot is None or userbot is client)):
            ok = await _direct_fast(
                client, dest_chat, group_id, topic_id,
                kind, file_id, cap, info)
            if ok:
                info["delivered_fast"] = True
                if not _needs_file(s, info):  # v192
                    await _cache_store(client, info, kind,
                                       info.get("bot_file_id"), cap)
                # v109: fast path me upload callback nahi chalta — dono
                # cards ko "Sent" par le jao, warna "Preparing…" atka rahega.
                _done = f"✅ {_fancy('Sent')} • ID `{info.get('msg_id')}`"
                if prog_msg is not None:
                    await safe_edit(prog_msg, _done)
                if dest_prog_msg is not None:
                    await safe_edit(dest_prog_msg, _done)
                if info.get("pinned") and _dest_is_channel and isinstance(ok, int):
                    if await _pin_delivered(userbot, client, dest_chat, ok):
                        info["pinned_done"] = True
                return True
            if fast_only:
                print(f"[PUBLIC] fast fail ({info['msg_id']}) — slow fallback",
                      flush=True)
            print(f"Fast path failed ({info['msg_id']}) — downloading...",
                  flush=True)
        # v172: PRIVATE DIRECT-FIRST WAPAS — pehle yahan `if False` tha,
        # isliye private batch me direct copy kabhi try hi nahi hoti thi
        # aur har file download+upload se jati thi (speed ki badi wajah).
        # Ab v140 wala behaviour: private/clone direct-first, fail par
        # neeche download+upload fallback apne aap chalega.
        if (file_id and (fast_only or not _needs_file(s, info))
                and userbot is not None and userbot is not client):
            ok = await _transfer_fast(
                client, userbot, dest_chat, group_id, topic_id,
                kind, file_id, cap, info)
            if ok:
                info["delivered_fast"] = True
                if not _needs_file(s, info):  # v192
                    await _cache_store(client, info, kind,
                                       info.get("bot_file_id"), cap)
                # v172: progress card "Sent" par le jao (direct path jaisa)
                _done = f"✅ {_fancy('Sent')} • ID `{info.get('msg_id')}`"
                if prog_msg is not None:
                    await safe_edit(prog_msg, _done)
                if dest_prog_msg is not None:
                    await safe_edit(dest_prog_msg, _done)
                if info.get("pinned") and _dest_is_channel and isinstance(ok, int):
                    if await _pin_delivered(userbot, client, dest_chat, ok):
                        info["pinned_done"] = True
                return True
            print(f"Transfer fast failed ({info['msg_id']}) — downloading...",
                  flush=True)

        # === SLOW PATH: download + settings + upload ===
        # v44 PIPELINE: run_batch agli file pehle se background me download
        # kar chuka hota hai — info["file_path"] mila to wahi use karo.
        fp = info.get("file_path")
        # v52: prefetch file ko bina size check ke "mil gayi" mat maano.
        # 2026-10-28 me khaali prefetch file seedha upload par gayi aur
        # "File size equals to 0 B" se fail hui. Kharab file ko yahin
        # discard karo taaki neeche dobara download ho.
        if fp and os.path.exists(fp):
            _sz = os.path.getsize(fp)
            _exp = info.get("file_size", 0) or 0
            if _sz == 0 or (_exp > 0 and info.get("kind") in (
                    "document", "video", "audio", "voice", "video_note",
                    "animation") and _sz != _exp):
                print(f"[SIZE] Prefetch file kharab msg {info['msg_id']}: "
                      f"{_sz} bytes (chahiye {_exp}), dobara download",
                      flush=True)
                info["file_path"] = None
                fp = None
        if fp and os.path.exists(fp):
            print(f"📦 Prefetch se file mil gayi msg {info['msg_id']} "
                  "(download pehle se ho chuki)", flush=True)
        else:
            # v194 STREAMING: badi file download hote-hote upload.
            # Watermark/custom-thumb lagi ho ya chhoti file ho to
            # purana rasta. Streaming fail ho to bhi purana rasta
            # apne aap chalega — file fail nahi hogi.
            _stream_ok194 = (
                STREAMING and (PRIVATE_STREAMING or _is_public_source202(info))
                and userbot is not None
                and kind in ("video", "document", "audio")
                and (info.get("file_size", 0) or 0) > 10 * 1024 * 1024
                and info.get("file_id")
                and not s["pdf_wm"] and not s["video_wm"]
                and not s["thumb_file_id"])
            if _stream_ok194:
                try:
                    _job_mark(info.get("job_key"),
                              info.get("msg_id"), "downloading")
                    _sfname194 = apply_filename_rules(
                        info.get("file_name", "file"), s)
                    _scap194 = _make_cap(_sfname194)
                    _skind194 = ("document" if kind == "video"
                                 and s["upload_as_doc"] else kind)
                    _big194 = await _stream_save_big(
                        client, userbot, info, stats, uid,
                        prog_msg, dest_prog_msg, _sfname194,
                        cancel_event=ACTIVE_BATCHES.get(uid))
                    _job_mark(info.get("job_key"),
                              info.get("msg_id"), "uploading")
                    _ssent194 = await _stream_send(
                        client, dest_chat, _skind194, _big194,
                        _scap194, info, _sfname194,
                        thumb=info.get("thumb_path"))
                    info["delivered_fast"] = True
                    info["streamed"] = True
                    if info.get("pinned") and _dest_is_channel \
                            and _ssent194 is not None:
                        try:
                            if await _pin_delivered(
                                    userbot, client, dest_chat,
                                    _ssent194.id):
                                info["pinned_done"] = True
                        except Exception:
                            pass
                    if _skind194 == kind and not _needs_file(s, info):
                        await _cache_store(
                            client, info, _skind194,
                            _sent_file_id(_ssent194, _skind194),
                            _scap194)
                    # log group copy bot file_id se instant
                    _sfid194 = _sent_file_id(_ssent194, _skind194)
                    if group_id and _sfid194:
                        try:
                            if topic_id:
                                _lok194 = await _botapi_send_to_topic(
                                    _skind194, file_id=_sfid194,
                                    caption=_scap194,
                                    topic_id=topic_id, info=info)
                                if not _lok194 and _ssent194 is not None:
                                    await client.copy_message(
                                        group_id, dest_chat,
                                        _ssent194.id)
                            else:
                                await _send_by_file_id(
                                    client, group_id, _skind194,
                                    _sfid194, _scap194, info)
                        except Exception as _le194:
                            print(f"[STREAM] log copy fail: {_le194}",
                                  flush=True)
                    _done194 = (f"✅ {_fancy('Sent')} • "
                                f"ID `{info.get('msg_id')}`")
                    if prog_msg is not None:
                        await safe_edit(prog_msg, _done194)
                    if dest_prog_msg is not None:
                        await safe_edit(dest_prog_msg, _done194)
                    return True
                except asyncio.CancelledError:
                    raise
                except Exception as _se194:
                    print(f"[STREAM] msg {info.get('msg_id')} fail "
                          f"({_se194}) — purana download+upload "
                          "rasta chalega", flush=True)
                    _set_activity(
                        stats, "⚠️ Streaming fail, purana rasta "
                        "chal raha hai")
            _job_mark(info.get("job_key"), info.get("msg_id"),
                      "downloading")  # v192
            print(f"⬇️ DOWNLOAD chal raha hai msg {info['msg_id']}", flush=True)
            # v91: fallback download bhi silent — chat me Downloading ID nahi
            fp = await download_file(
                userbot, info, None, stats, uid, client,
                cancel_event=ACTIVE_BATCHES.get(uid))
        if not fp:
            _clean()
            return False

        # settings: filename (remove/replace/tag)
        # v43: rename ke baad info["file_name"] bhi update — warna aage
        # purana naam use hota tha aur rename ka asar gayab lagta tha.
        base = os.path.basename(fp)
        new_base = apply_filename_rules(base, s)
        if new_base != base:
            new_fp = os.path.join(os.path.dirname(fp), new_base)
            try:
                os.rename(fp, new_fp)
                fp = new_fp
                info["file_path"] = fp
                info["file_name"] = new_base
                print(f"[NAME] {base} -> {new_base}", flush=True)
            except Exception:
                pass
        # caption dobara banao: naye filename ke saath (append template)
        cap = _make_cap(new_base)

        # settings: custom thumbnail
        th = info.get("thumb_path")
        if s["thumb_file_id"]:
            th = s["thumb_file_id"]

        # settings: watermarks
        # v172: watermark thread me — synchronous encode poora bot
        # (event loop) rok deta tha, watchdog restart bhi kar sakta tha.
        if kind == "document" and new_base.lower().endswith(".pdf") and s["pdf_wm"]:
            fp = await asyncio.to_thread(apply_pdf_watermark, fp, s["pdf_wm"], info["tmpdir"])
            info["file_path"] = fp
        if kind == "video" and s["video_wm"]:
            fp = await asyncio.to_thread(apply_video_watermark, fp, s["video_wm"], info["tmpdir"])
            info["file_path"] = fp

        # settings: upload method
        send_kind = kind
        if kind == "video" and s["upload_as_doc"]:
            send_kind = "document"

        async def _do_send(dchat, dtopic, show_progress):
            kw = {"reply_to_message_id": dtopic} if dtopic else {}
            # Caption bold hai to parse_mode chahiye
            cap_kw = {"parse_mode": enums.ParseMode.HTML} if cap else {}
            if show_progress:
                last_update = [time.time()]
                start_time = time.time()
                pa = (prog_msg, start_time, last_update)
                title = f"🚀 Uploading • ID `{info.get('msg_id')}` • {info.get('file_name', 'file')}"  # v174
                prog = {"progress": progress_bar,
                        "progress_args": pa + (title, stats, uid, client, dest_prog_msg)}
            else:
                prog = {}
            if send_kind == "video":
                return await client.send_video(
                    dchat, video=fp, caption=cap, thumb=th,
                    duration=info.get("duration"),
                    width=info.get("width"), height=info.get("height"),
                    **prog, **kw, **cap_kw)
            elif send_kind == "document":
                return await client.send_document(
                    dchat, document=fp, caption=cap, thumb=th,
                    **prog, **kw, **cap_kw)
            elif send_kind == "audio":
                return await client.send_audio(
                    dchat, audio=fp, caption=cap,
                    duration=info.get("duration"),
                    performer=info.get("performer"), title=info.get("title"),
                    **prog, **kw, **cap_kw)
            elif send_kind == "photo":
                try:
                    return await client.send_photo(
                        dchat, photo=fp, caption=cap, **kw, **cap_kw)
                except Exception as e:
                    if "PHOTO_EXT_INVALID" in str(e):
                        # Photo ke roop me reject ho jaye to file/document
                        # bana kar bhej do — image user ko mil hi jayegi
                        return await client.send_document(
                            dchat, document=fp, caption=cap, **kw, **cap_kw)
                    raise
            elif send_kind == "voice":
                return await client.send_voice(
                    dchat, voice=fp, caption=cap,
                    duration=info.get("duration"), **kw, **cap_kw)
            elif send_kind == "video_note":
                return await client.send_video_note(dchat, video_note=fp, **kw)
            else:
                return await client.send_document(
                    dchat, document=fp, caption=cap, **prog, **kw)

        # personal delivery (progress ke saath)
        # v172: FloodWait par wait karke ek baar retry — pehle wait ke
        # baad bhi file fail gin li jati thi. Bada wait cap par fail.
        sent_msg = None
        _job_mark(info.get("job_key"), info.get("msg_id"),
                  "uploading")  # v192
        for _up_try in range(2):
            try:
                sent_msg = await _do_send(dest_chat, None, True)
                break
            except FloodWait as e:
                print(f"[UPLOAD] msg {info.get('msg_id')}: FloodWait {e.value}s (try {_up_try + 1}/2)", flush=True)
                if _up_try == 1 or not await _flood_sleep(e.value, stats=stats):  # v173 countdown
                    _clean()
                    return False
            except Exception as e:
                print(f"Personal upload failed ({info.get('msg_id')}): {e}", flush=True)
                _clean()
                return False
        try:
            # v109: photo/voice/video_note par upload callback nahi chalta
            # (progress sirf video/document/audio par) — dono cards ko
            # "Sent" par le jao, warna "Preparing…" atka rahega.
            if send_kind in ("photo", "voice", "video_note"):
                _done2 = f"✅ {_fancy('Sent')} • ID `{info.get('msg_id')}`"
                if prog_msg is not None:
                    await safe_edit(prog_msg, _done2)
                if dest_prog_msg is not None:
                    await safe_edit(dest_prog_msg, _done2)
        except Exception:
            pass  # v172: card edit fail delivery fail nahi hai

        # v96 PIN-COPY (batch->channel): dest channel hai aur source me
        # pinned tha to dest me bhi pin karo. Personal chat me pin nahi.
        if info.get("pinned") and _dest_is_channel:
            try:
                if await _pin_delivered(userbot, client, dest_chat, sent_msg.id):
                    info["pinned_done"] = True
            except Exception:
                pass
        # v192: slow path se gayi file cache me record karo —
        # agli baar wahi file download nahi hogi. Settings se
        # badli file cache nahi hogi (asli file hi cache rahe).
        if send_kind == kind and not _needs_file(s, info):
            await _cache_store(client, info, send_kind,
                               _sent_file_id(sent_msg, send_kind), cap)
        # group topic delivery (personal ke baad)
        # v24: personal upload se mila BOT ka file_id use karo -> group copy INSTANT
        # (userbot wala file_id bot ke kaam ka nahi -> MEDIA_EMPTY, isliye dobara upload nahi)
        if group_id and topic_id:
            ok = False
            bot_fid = _sent_file_id(sent_msg, send_kind)
            if bot_fid:
                ok = await _botapi_send_to_topic(
                    send_kind, file_id=bot_fid, caption=cap,
                    topic_id=topic_id, info=info)
                if ok:
                    print(f"Group copy instant (file_id) for {info.get('msg_id')}", flush=True)
            if not ok:
                # v172: log copy ke liye sirf EK upload try — pehle botapi
                # upload, phir raw upload, phir ek aur send hota tha
                # (ek file par teen upload, speed aadhi se bhi kam).
                # Personal delivery ho chuki hai, log copy best-effort hai.
                try:
                    if os.path.exists(fp) and os.path.getsize(fp) <= 50 * 1024 * 1024:
                        ok = await _botapi_send_to_topic(
                            send_kind, file_path=fp, caption=cap,
                            topic_id=topic_id, info=info)
                    if not ok:
                        peer = await client.resolve_peer(group_id)
                        ok = await _raw_send_to_topic(
                            client, peer, topic_id, send_kind,
                            file_path=fp, caption=cap, info=info, thumb=th)
                    if not ok:
                        # v188: topic fail = General me copy_message
                        # (dobara upload nahi, sent file se copy).
                        try:
                            await client.copy_message(
                                group_id, dest_chat, sent_msg.id)
                            ok = True
                            print("[LOG] topic fail, General me copy gayi", flush=True)
                        except Exception as _ge188:
                            print(f"[LOG] General copy bhi fail: {_ge188}", flush=True)
                    if not ok:
                        print("Group topic log copy fail — personal delivery ho gayi hai, aage badh rahe hain", flush=True)
                except Exception as e:
                    print(f"Group upload failed: {e}", flush=True)
        elif group_id:
            try:
                await _do_send(group_id, None, False)
            except Exception as e:
                print(f"Group upload failed: {e}", flush=True)

        _clean()
        return True

    except FloodWait as e:
        # v172: bada FloodWait cap par — ghanton sleep nahi, file fail
        print(f"[BATCH FAIL] msg {info.get('msg_id')}: Upload FloodWait {e.value}s", flush=True)
        await _flood_sleep(e.value, stats=stats)  # v173 countdown
        return False
    except Exception as e:
        print(f"Upload error on {info.get('msg_id')}: {e}", flush=True)
        return False
    finally:
        if info.get("tmpdir"):
            shutil.rmtree(info["tmpdir"], ignore_errors=True)


async def _pin_status(client, chat_id, msg_id):
    """Batch status message ko pin karo. Bot private chats me Pyrogram se
    pin NAHI kar sakta (BOT_ONESIDE_NOT_AVAIL — har file par error log hota
    tha), isliye v40 me PEHLE Bot API try karte hain, Pyrogram sirf
    fallback hai. Returns True/False."""
    if BOT_TOKEN:
        try:
            url = f"https://api.telegram.org/bot{BOT_TOKEN}/pinChatMessage"
            data = {"chat_id": str(chat_id), "message_id": str(msg_id),
                    "disable_notification": "true"}
            sess = await _http()
            async with sess.post(url, data=data, timeout=20) as resp:
                result = await resp.json()
            if result.get("ok"):
                print("[PIN] Bot API pin OK", flush=True)
                return True
            print(f"[PIN] Bot API pin fail: {result}", flush=True)
        except Exception as e:
            print(f"[PIN] Bot API pin exception: {e}", flush=True)
    try:
        await client.pin_chat_message(
            chat_id, msg_id, disable_notification=True)
        print("[PIN] Pyrogram pin OK", flush=True)
        return True
    except Exception as e:
        print(f"[PIN] Pyrogram pin fail: {e}", flush=True)
    return False


def _updates_msg_id(res):
    """Raw Updates se bheje gaye message ki id nikalo (None = nahi mili)."""
    try:
        for u in getattr(res, "updates", []) or []:
            _m = getattr(u, "message", None)
            if _m is not None and getattr(_m, "id", None):
                return int(_m.id)
    except Exception:
        pass
    return None


async def _get_pinned_ids(fetch_client, src_chat):
    """Source chat ke pinned message IDs ka set lao (public/private dono).
    Pyrogram 2.0.106 me get_pinned_messages NAHI hai, isliye PINNED
    filter wali search use hoti hai. Fail ho to khaali set — delivery
    rukegi nahi, sirf pin copy skip hoga. Returns set[int]."""
    if not fetch_client or src_chat is None:
        return set()
    try:
        _ids = set()
        async for _m in fetch_client.search_messages(
                src_chat, filter=enums.MessagesFilter.PINNED, limit=100):
            if _m and getattr(_m, "id", None):
                _ids.add(int(_m.id))
        if _ids:
            print(f"[PIN] source pinned mile: {sorted(_ids)}", flush=True)
        return _ids
    except Exception as e:
        print(f"[PIN] source pinned list fail: {e}", flush=True)
        return set()


async def _pin_delivered(userbot, bot_client, dest_chat, sent_msg_id):
    """Dest me bheje gaye message ko pin karo — pehle userbot (login
    account, dest ka creator/admin), phir bot (Bot API). Pin fail ho to
    delivery fail NAHI hoti, sirf log me [PIN] fail aayega.
    Returns True/False."""
    if not sent_msg_id or not dest_chat:
        return False
    if userbot is not None:
        try:
            await userbot.pin_chat_message(
                dest_chat, sent_msg_id, disable_notification=True)
            print(f"[PIN] dest pin OK via userbot msg {sent_msg_id}", flush=True)
            return True
        except Exception as e:
            print(f"[PIN] userbot pin fail msg {sent_msg_id}: {e}", flush=True)
    if bot_client is not None:
        try:
            if await _pin_status(bot_client, dest_chat, sent_msg_id):
                print(f"[PIN] dest pin OK via bot msg {sent_msg_id}", flush=True)
                return True
        except Exception as e:
            print(f"[PIN] bot pin fail msg {sent_msg_id}: {e}", flush=True)
    return False


# --- BATCH RUNNER: SEQUENTIAL DELIVERY + PIPELINED DOWNLOAD (v44) ---
# Delivery ORDER hamesha ek jaisa rehta hai (file 1, 2, 3...). Lekin v44 me
# jab file N bot se UPLOAD ho rahi hoti hai, tab file N+1 userbot se
# background me DOWNLOAD ho rahi hoti hai — dono alag network connection
# hain, isliye ek hi time me dono kaam hote hain aur batch lagbhag 2x tez.
# Disk par max 2 files (current + next) — Koyeb free plan ke liye safe.
def _cleanup_prepared(holder):
    """Prefetch me download hui file ka temp folder saaf karo (jab wo
    deliver nahi hui — cancel/skip case)."""
    info = (holder or {}).get("info")
    if isinstance(info, dict) and info.get("tmpdir"):
        shutil.rmtree(info["tmpdir"], ignore_errors=True)


def _drop_holder(holders, holder):
    """List se holder nikaal do (hai hi nahi to chup chap chhod do).
    NOTE: holders LIST hona chahiye — dict set me add nahi hota
    (v44 me wahi TypeError aaya tha: 'unhashable type: dict')."""
    try:
        holders.remove(holder)
    except ValueError:
        pass


def _source_link(src_chat, msg_id):
    """v50: src_chat + msg_id se wapas original t.me link banao."""
    if isinstance(src_chat, int):
        s = str(src_chat)
        core = s[4:] if s.startswith("-100") else s.lstrip("-")
        return f"https://t.me/c/{core}/{msg_id}"
    return f"https://t.me/{src_chat}/{msg_id}"


async def _archive_source_link(client, topic_id, src_chat, start_id, end_id, owner_id):
    """v50: batch ka source link user ke folder (log-group topic) me save karo.
    Sirf topic me bhejte hain, user chat me nahi (wahan clutter nahi chahiye).
    Topic na mile to batch nahi rukega, sirf log me likhenge."""
    if not topic_id:
        print("[SOURCE] skip: no topic", flush=True)
        return False
    total = end_id - start_id + 1
    record = (
        f"📌 SOURCE\n"
        f"First: {_source_link(src_chat, start_id)}\n"
        f"Last: {_source_link(src_chat, end_id)}\n"
        f"Range: {start_id}–{end_id} • Total: {total}"
    )
    try:
        ok = await _botapi_send_to_topic("text", caption=record, topic_id=topic_id)
        print(f"[SOURCE] archived: {ok}", flush=True)
        return bool(ok)
    except Exception as e:
        print(f"[SOURCE] failed: {e}", flush=True)
        return False


# --- v58 RESUME: batch rukne par wahi se dobara shuru ---
# "jha se batch ruka" — resume hamesha aakhri COMPLETE hui file ke BAAD
# wali ID se shuru hoga, pehli file se nahi. Har file complete hone par
# batch_resume.json me last_done_id save hota hai (local file, har file
# par backup channel spam nahi hota — backup sirf batch rukne/poora hone
# par ek baar upload hota hai, taaki redeploy ke baad bhi resume mile
# agar backup channel set hai).
# Failed/offline files bhi "attempted" gini jati hain — resume unhe
# dobara nahi bhejega, sirf aage ki unattempted files bhejega.
_RESUME_LOCK = set()


def _batch_save_progress(uid, src_chat, start_id, end_id, last_done_id, public_fast=False, running=True, dest_override=None, only_topic=None):  # v173
    try:
        def _mut(data):  # v172: atomic read-modify-write
            if not isinstance(data, dict):
                data = {}
            _old173 = data.get(str(uid)) or {}
            data[str(uid)] = {
                "src_chat": src_chat, "start_id": start_id, "end_id": end_id,
                "last_done_id": last_done_id, "public_fast": bool(public_fast),
                "running": bool(running),  # v173: restart par auto-resume sirf chalte kaam ka
                # v173: dest/folder yaad rakho, baad wale save use mitayen nahi
                "dest_override": dest_override if dest_override is not None else _old173.get("dest_override"),
                "only_topic": only_topic if only_topic is not None else _old173.get("only_topic"),
            }
            return data
        _update_store(BATCH_RESUME_FILE, {}, _mut)
    except Exception as e:
        print(f"[RESUME] save fail: {e}", flush=True)


def _batch_get_progress(uid):
    try:
        data = _load_json(BATCH_RESUME_FILE, {})
        if isinstance(data, dict):
            entry = data.get(str(uid))
            if isinstance(entry, dict) and "last_done_id" in entry and "end_id" in entry:
                return entry
    except Exception:
        pass
    return None


def _batch_clear_progress(uid):
    try:
        # v172: atomic read-modify-write
        _update_store(BATCH_RESUME_FILE, {},
                      lambda d: (d.pop(str(uid), None), d)[1] if isinstance(d, dict) else {})
    except Exception:
        pass


async def _handle_resume(client, uid, trigger_msg):
    """Resume button / /resume — ruka hua batch wahi se dobara shuru karo."""
    if not _is_allowed(uid):
        await client.send_message(uid, "⛔ Access denied.")
        return
    if trigger_msg is not None:
        try:
            if not await _has_joined(uid, force=True):
                await _send_join_wall(trigger_msg)
                return
        except Exception:
            pass
    if uid in ACTIVE_BATCHES or uid in _RESUME_LOCK:
        _ev146 = ACTIVE_BATCHES.get(uid)
        if _ev146 is not None and _ev146.is_set():
            # v146: purana batch cancel ho chuka hai, bas band hone
            # me time le raha hai — thoda ruko, phir saaf karke aage.
            for _ in range(20):
                if uid not in ACTIVE_BATCHES:
                    break
                await asyncio.sleep(0.5)
            ACTIVE_BATCHES.pop(uid, None)
            _t146 = BATCH_TASKS.pop(uid, None)
            if _t146 is not None and not _t146.done():
                _t146.cancel()
            _RESUME_LOCK.discard(uid)
        else:
            await client.send_message(uid, "⚠️ Batch pehle se chal raha hai, resume nahi kar sakte.")
            return
    entry = _batch_get_progress(uid)
    if not entry:
        await client.send_message(uid, "❌ Koi ruka hua batch nahi mila. Naya batch chalane ke liye /start karo aur 'Start Forwarding Now' dabao.")
        return
    src_chat = entry.get("src_chat")
    end_id = entry.get("end_id")
    last_done = entry.get("last_done_id")
    public_fast = entry.get("public_fast", False)
    next_id = (last_done + 1) if isinstance(last_done, int) else None
    if next_id is None or next_id > end_id:
        _batch_clear_progress(uid)
        await client.send_message(uid, "✅ Ye batch pehle hi poora ho gaya tha, resume karne ko kuch nahi bacha.")
        return
    _RESUME_LOCK.add(uid)
    try:
        if trigger_msg is not None:
            status_msg = await trigger_msg.reply_text(
                f"▶️ **Batch resumed!**\n`{next_id}` se `{end_id}` tak, bacha hua `{end_id - next_id + 1}` items.")
        else:
            status_msg = await client.send_message(
                uid, f"▶️ **Batch resumed!**\n`{next_id}` se `{end_id}` tak.")
        await run_batch(client, uid, src_chat, next_id, end_id, status_msg, public_fast=public_fast,
                        only_topic=entry.get("only_topic"),  # v173
                        dest_override=entry.get("dest_override"))
    finally:
        _RESUME_LOCK.discard(uid)


def _clone_save_resume(uid, ctx):
    """v173: chal rahe clone ka record — bot restart ho jaye to wahi
    dest group/channel me dedup ke saath wahi se aage badhega."""
    try:
        def _mut(data):
            if not isinstance(data, dict):
                data = {}
            data[str(uid)] = dict(ctx, running=True)
            return data
        _update_store(CLONE_RESUME_FILE, {}, _mut)
    except Exception as e:
        print(f"[CLONE-RESUME] save fail: {e}", flush=True)


def _clone_clear_resume(uid):
    try:
        _update_store(CLONE_RESUME_FILE, {},
                      lambda d: (d.pop(str(uid), None), d)[1] if isinstance(d, dict) else {})
    except Exception:
        pass


async def _run_failed_retry(client, uid):
    """v173: 🔁 Failed Retry button — sirf fail hui files dobara.
    Batch me fail IDs ki range dobara chalti hai, dedup se jo copy ho
    chuki hain wo skip ho jayengi. Clone me wahi dest reuse hoga."""
    ctx = FAILED_RETRY.get(uid)
    if not ctx or not ctx.get("failed_ids"):
        await client.send_message(uid, "❌ Koi failed list nahi mili — pehle ek copy chalao.")
        return
    if uid in ACTIVE_BATCHES or uid in CLONE_ACTIVE:
        await client.send_message(uid, "⚠️ Pehle chal raha kaam khatam hone do, phir Failed Retry dabao.")
        return
    _fids = sorted({int(x) for x in ctx["failed_ids"]})  # v174: manual retry bhi numberwise
    status_msg = await client.send_message(
        uid, f"🔁 **Failed Retry shuru** — `{len(_fids)}` file dobara try hongi...")
    if ctx.get("kind") == "clone":
        await run_clone(client, uid, ctx.get("src_chat"), status_msg,
                        only_topic=ctx.get("only_topic"),
                        range_start=ctx.get("range_start"),
                        range_end=ctx.get("range_end"),
                        dest_override=ctx.get("dest_override"),
                        dest_channel=ctx.get("dest_channel"))
    else:
        await run_batch(client, uid, ctx.get("src_chat"),
                        min(_fids), max(_fids), status_msg,
                        public_fast=bool(ctx.get("public_fast")),
                        only_topic=ctx.get("only_topic"),
                        dest_override=ctx.get("dest_override"))


async def _auto_resume_pending(client):
    """v197: auto-resume BAND (user ka order) — bot restart/redeploy
    ke baad batch/clone apne aap nahi chalega. Sirf user ko suchna
    jayegi Resume button ke saath; user dabaye tabhi wahi se chalega."""
    await asyncio.sleep(20)
    try:
        _data = _load_json(BATCH_RESUME_FILE, {})
        if isinstance(_data, dict):
            for _uid_s, _e in list(_data.items()):
                try:
                    _uid = int(_uid_s)
                    if not isinstance(_e, dict) or not _e.get("running"):
                        continue
                    _next = int(_e.get("last_done_id", 0)) + 1
                    _end = int(_e.get("end_id", 0))
                    if _next > _end or _uid in ACTIVE_BATCHES:
                        continue
                    await client.send_message(
                        _uid,
                        "⏸️ **Bot restart hua tha — batch ruka hua hai**\n"
                        f"`{_next}` se `{_end}` tak bacha hai. "
                        "Resume dabane par wahi se chalega.",
                        reply_markup=InlineKeyboardMarkup([[
                            InlineKeyboardButton(
                                "▶️ Resume Batch",
                                callback_data="resume_batch")]]))
                    print(f"[RESUME-WAIT] batch uid={_uid} {_next}-{_end} "
                          f"user ke Resume ka wait", flush=True)
                except Exception as _ae:
                    print(f"[RESUME-WAIT] batch suchna fail: {_ae}",
                          flush=True)
    except Exception as e:
        print(f"[RESUME-WAIT] batch scan fail: {e}", flush=True)
    try:
        _cdata = _load_json(CLONE_RESUME_FILE, {})
        if isinstance(_cdata, dict):
            for _uid_s, _e in list(_cdata.items()):
                try:
                    _uid = int(_uid_s)
                    if not isinstance(_e, dict) or not _e.get("running"):
                        continue
                    if _uid in CLONE_ACTIVE:
                        continue
                    await client.send_message(
                        _uid,
                        "⏸️ **Bot restart hua tha — folder copy ruki hui hai**\n"
                        "Resume dabane par wahi se chalegi, jo copy ho "
                        "chuka hai wo skip hoga.",
                        reply_markup=InlineKeyboardMarkup([[
                            InlineKeyboardButton(
                                "▶️ Resume",
                                callback_data="resume_clone")]]))
                    print(f"[RESUME-WAIT] clone uid={_uid} "
                          f"user ke Resume ka wait", flush=True)
                except Exception as _ae:
                    print(f"[RESUME-WAIT] clone suchna fail: {_ae}",
                          flush=True)
    except Exception as e:
        print(f"[RESUME-WAIT] clone scan fail: {e}", flush=True)

def _parse_channel_input(text):
    """v98: /batch ke liye channel input parse karo.
    Accept: -100 ID, @username, t.me/username, t.me/c/ID, message link.
    Returns (chat_id, preset_start_id) ya (None, None).
    chat_id: str (public username) ya int (-100...)."""
    t = (text or "").strip()
    if not t:
        return None, None
    # t.me/c/... PEHLE check karo — parse_tg_link 'c' ko username samajh
    # leta hai, isliye private group link (t.me/c/ID) galat parse hota.
    # t.me/c/CHAT/TOPIC/MSG (topic link) me message ID AAKHRI number hai.
    m = re.search(r"t\.me/c/(\d+)((?:/\d+)*)", t)
    if m:
        _nums = [m.group(1)] + [x for x in m.group(2).split("/") if x]
        return int(f"-100{_nums[0]}"), (int(_nums[-1]) if len(_nums) > 1 else None)
    cid, mid = parse_tg_link(t)
    if cid and mid:
        return cid, mid
    m = re.search(r"t\.me/([a-zA-Z0-9_]+)", t)
    if m:
        return m.group(1), None
    m = re.fullmatch(r"@([a-zA-Z0-9_]{4,32})", t)
    if m:
        return m.group(1), None
    m = re.fullmatch(r"-100\d{5,}", t)
    if m:
        return int(t), None
    m = re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{3,31}", t)
    if m:
        return t, None
    return None, None


def _chat_type_str(chat):
    """Chat type ki chhoti string ('group'/'supergroup'/'channel'/...).
    v134 FIX (Kurigram): Kurigram ka ChatType plain Enum hai, string
    NAHI hai — isliye type ko seedha "supergroup" se compare karne par
    hamesha False aata tha, aur bot GROUP source ko bhi channel samajh
    kar CHANNEL bana deta tha (folderwise copy ki jagah sab mix).
    .value se hamesha sahi string milti hai."""
    _t = getattr(chat, "type", None)
    _v = getattr(_t, "value", _t)
    return str(_v).lower() if _v else ""


async def _resolve_batch_source(client, userbot, chat_id):
    """v98: source khud pehchano. Returns (chat, is_public, is_forum).
    chat None = khul hi nahi raha. Public = username (str), private =
    -100 (int). Forum = chat.is_forum.
    v140: -100 ID wala channel bhi public ho sakta hai — chat ka
    username ho to public hi manenge, warna public channel bhi
    private wale slow raste (download+upload) par chala jata tha."""
    is_public = isinstance(chat_id, str)
    chat = None
    try:
        chat = await client.get_chat(chat_id)
    except Exception:
        chat = None
    if chat is None and userbot is not None:
        try:
            chat = await userbot.get_chat(chat_id)
        except Exception:
            chat = None
    if chat is None:
        # v172: -100 ID resolve na ho to dialogs warm karke ek baar aur
        # try karo — warna public channel private maan liya jata tha aur
        # poora batch slow download raste par chala jata tha.
        for _c in (userbot, client):
            if _c is None:
                continue
            try:
                await asyncio.wait_for(_c.get_dialogs(limit=500), timeout=60)  # v190 hang fix
                chat = await _c.get_chat(chat_id)
                if chat is not None:
                    break
            except Exception:
                chat = None
    if chat is None:
        return None, is_public, False
    # v179: usernames list bhi dekho — kuch public group/channel ka
    # username khaali hota hai, naam usernames me hota hai; warna wo
    # private maan kar slow download raste par chala jata tha.
    if getattr(chat, "username", None) or getattr(chat, "usernames", None):
        is_public = True
    return chat, is_public, bool(getattr(chat, "is_forum", False))


async def _reader_can_read181(reader, src_chat, sample_id=None):
    """v181: reader source ke asli messages padh sakta hai ya nahi.
    Bot public group ka member na ho to get_messages khali lautata hai
    aur purana code un sab ko 'khali ID' gin kar skip + dedup-mark kar
    deta tha (2402 me 0 copy wala case). History/sample me ek bhi
    asli message mile to readable hai."""
    if reader is None:
        return False
    try:
        async for _m181 in reader.get_chat_history(src_chat, limit=20):
            if _m181 and not getattr(_m181, "empty", False):
                return True
    except Exception as _e181:
        print(f"[ACCESS181] history probe fail: {_e181}", flush=True)
    if sample_id:
        try:
            _m181 = await reader.get_messages(src_chat, int(sample_id))
            if isinstance(_m181, list):
                return any(_x and not getattr(_x, "empty", False)
                           for _x in _m181)
            return bool(_m181 and not getattr(_m181, "empty", False))
        except Exception as _e181:
            print(f"[ACCESS181] sample probe fail: {_e181}", flush=True)
    return False


async def _bot_is_member181(bot_client, src_chat):
    """v181: bot source ka member/admin hai ya nahi (unknown par None)."""
    try:
        _me181 = await bot_client.get_me()
        _mem181 = await bot_client.get_chat_member(src_chat, _me181.id)
        _st181 = getattr(getattr(_mem181, "status", None), "value",
                         getattr(_mem181, "status", ""))
        return str(_st181).lower() in (
            "owner", "administrator", "creator", "member", "restricted")
    except Exception as _e181:
        print(f"[ACCESS181] bot membership check fail: {_e181}", flush=True)
        return None


def _dest_kind_question():
    """v134: dest banane se PEHLE ka sawal — group banau ya channel?
    User ki demand: batch nikalte time bot khud decide karke channel
    bana deta tha, folder wala group source bhi channel me flat ja
    raha tha (sab mix). Ab pehle poochhega."""
    return (
        "📂 **Destination kya banau?**\n\n"
        "• 📂 **Group** — naya group banega, **folderwise** copy hoga "
        "(folders banege, har folder ki files usi folder me)\n"
        "• 📢 **Channel** — naya channel banega, har folder ka **naam "
        "pehle likhkar pin** hoga, phir us folder ki files jayengi "
        "(folderwise hi rahega, mix nahi hoga)\n\n"
        "Chuno 👇"
    )


def _dest_kind_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📂 Group (folderwise)", callback_data="destkind_group"),
         InlineKeyboardButton("📢 Channel (folder naam pin)", callback_data="destkind_channel")],
    ])


def _folder_mode_kb181():
    """v181: public group par folder-wise ya batch — button wala sawal."""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📂 Folder-wise copy",
                              callback_data="foldermode_folder")],
        [InlineKeyboardButton("📦 Batch copy",
                              callback_data="foldermode_batch")],
    ])


def _apply_folder_mode181(uid, choice):
    """v181: folder-mode choice state me lagao.
    Returns (text, keyboard_or_None) ya (None, None) agar state purani hai.
    Folder-wise: mode=extract + dest group, range me `all` = saare
    folders ki poori history. Batch: flat batch, folder-clone wala
    rasta bilkul nahi chalega (copy_mode=batch guard)."""
    _st181 = USER_STATES.get(uid) or {}
    if _st181.get("step") != "WAITING_FOLDER_MODE":
        return None, None
    if choice == "folder":
        _st181["mode"] = "extract"
        _st181["copy_mode"] = "folder"
        _st181["folder_name"] = "all"
        _st181["only_topic"] = None
        _st181["dest_kind"] = "group"
        _st181["step"] = "WAITING_RANGE"
        USER_STATES[uid] = _st181
        return (
            "📂 **Folder-wise copy chuna hai.**\n"
            "Destination me wahi folders banege, har folder ke lecture "
            "usi folder me direct forward honge (bina login, destination "
            "me bot admin hona chahiye).\n\n"
            + _range_prompt(_st181)
            + "\n\n💡 `all` likho to **saare folders ki poori history** "
              "folder-wise copy hogi."), None
    _st181["mode"] = "batch"
    _st181["copy_mode"] = "batch"
    _st181["folder_name"] = None
    _st181["only_topic"] = None
    _st181["dest_kind"] = "channel"
    _st181["step"] = "WAITING_RANGE"
    USER_STATES[uid] = _st181
    return (
        "📦 **Batch copy chuna hai** (bina folder, flat).\n\n"
        + _range_prompt(_st181)), None


def _range_prompt(st):
    """v134: STEP 2/2 range wala prompt (dest-kind choice ke baad bhi
    wahi text chahiye, isliye helper bana diya)."""
    _preset = (st or {}).get("preset_start")
    _range_hint = f"Start locked: `{_preset}` — ab aakhri ID bhejo ya `all` likho.\n\n" if _preset else ""
    return (
        "**📦 Batch — STEP 2/2 — Range bhejo**\n\n"
        f"{_range_hint}"
        "Message ID range bhejo, jaise **`100-500`**\n"
        "Ya dusri message ki **link** bhejo — uska ID aakhri ID ban jayega.\n"
        "Ya **`all`** likho to poori history nikalegi (koi limit nahi).\n"
        "(Ek number, jaise `100`, ka matlab hai 100 se aakhri tak.)\n\n"
        "**❌ Cancel:** `/cancel`"
    )


def _parse_batch_range(text, preset_start=None):
    """v98: range text parse karo. '100-500' / '100' / 'all'.
    Returns (start, end, is_all) — 'all' par (preset or 1, None, True),
    galat input par (None, None, False)."""
    rt = (text or "").strip().lower()
    if rt in ("all", "sab", "poora", "full"):
        return (preset_start or 1), None, True
    m = re.fullmatch(r"(\d+)\s*-\s*(\d+)", rt)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        return (min(a, b), max(a, b), False)
    m = re.fullmatch(r"(\d+)", rt)
    if m:
        # Ek number: preset (message link se) ho to ye AAKHRI id hai,
        # warna ye START hai aur aakhri tak jayega (latest id chahiye).
        if preset_start:
            return (preset_start, int(m.group(1)), False)
        return (int(m.group(1)), None, True)
    return None, None, False


def _auto_dest_entry(data, uid):
    """v103: do slot — channel + group. v101 flat format (chat_id) ko
    channel slot samjho (backward compat)."""
    ent = data.get(str(uid)) or {}
    if "channel" in ent or "group" in ent:
        return ent
    if ent.get("chat_id"):
        return {"channel": {"chat_id": ent["chat_id"], "title": ent.get("title"), "source": ent.get("source")}}
    return {}


def _auto_dest_existing(uid, kind):
    """v123: auto-dest ka pehle se bana slot lao (kind: 'channel'/'group').
    Returns (chat_id, title) ya (None, None)."""
    try:
        data = _load_json(AUTO_DEST_FILE, {})
        ent = _auto_dest_entry(data, uid)
        slot = ent.get(kind) or {}
        if slot.get("chat_id"):
            return slot["chat_id"], slot.get("title") or "Saved"
    except Exception:
        pass
    return None, None


def _auto_dest_clear_slot(uid, kind):
    """v123: auto-dest ka slot mapping se hatao (naya banane ke liye).
    Purana channel/group DELETE nahi hota — sirf mapping hat-ti hai,
    isliye purana dest safe rehta hai."""
    try:
        data = _load_json(AUTO_DEST_FILE, {})
        ent = _auto_dest_entry(data, uid)
        if kind in ent:
            ent.pop(kind, None)
            data[str(uid)] = ent
            _save_json(AUTO_DEST_FILE, data)
            return True
    except Exception as e:
        print(f"[AUTO-DEST] clear slot fail: {e}", flush=True)
    return False


async def _get_or_create_auto_dest(client, userbot, uid, src_title):
    """v103: channel slot — ek ID ke liye EK hi auto dest channel.
    Pehli baar: source ke naam par naya PRIVATE channel banao (userbot
    creator hai), bot ko auto-admin banao, mapping save karo (backup bhi).
    Dobara: wahi channel reuse karo — naya nahi banega.
    Returns (chat_id, is_new, title) ya (None, False, None)."""
    from pyrogram import raw as _raw
    data = _load_json(AUTO_DEST_FILE, {})
    ent = _auto_dest_entry(data, uid)
    slot = ent.get("channel") or {}
    if slot.get("chat_id"):
        return slot["chat_id"], False, slot.get("title") or "Saved"
    title = f"{(src_title or 'VILLAN').strip()[:100]} • Saved"
    about = f"📂 Saved from {src_title or 'channel'} • Powered by VILLAN"[:255]
    try:
        upd = await userbot.invoke(_raw.functions.channels.CreateChannel(
            title=title, about=about,
            broadcast=True, megagroup=False, forum=False))
    except Exception as e:
        print(f"[AUTO-DEST] create fail for {uid}: {e}", flush=True)
        return None, False, None
    cid = None
    for ch in getattr(upd, "chats", []) or []:
        _id = getattr(ch, "id", None)
        if _id:
            cid = int(f"-100{_id}")
            break
    if not cid:
        return None, False, None
    ent["channel"] = {"chat_id": cid, "title": title, "source": src_title}
    data[str(uid)] = ent
    _save_json(AUTO_DEST_FILE, data)
    try:
        _me = await client.get_me()
        warn = await _bot_make_admin(userbot, cid, _me.id, getattr(_me, "username", None))
        if warn:
            print(f"[AUTO-DEST] bot admin warn: {warn}", flush=True)
    except Exception as e:
        print(f"[AUTO-DEST] bot admin fail: {e}", flush=True)
    return cid, True, title


async def _get_or_create_auto_group(client, userbot, uid, src_title):
    """v103: group slot — ek ID ke liye EK hi auto dest FORUM group.
    Pehli baar: source ke naam par naya PRIVATE forum group banao (userbot
    creator hai), bot ko auto-admin banao, mapping save karo (backup bhi).
    Dobara: wahi group reuse karo — pehle se bane folders dobara nahi
    banenge (run_clone naam se reuse karta hai). Agar saved group delete
    ho gaya ho to naya banega.
    Returns (chat_id, is_new, title) ya (None, False, None)."""
    data = _load_json(AUTO_DEST_FILE, {})
    ent = _auto_dest_entry(data, uid)
    slot = ent.get("group") or {}
    if slot.get("chat_id"):
        _ok = False
        for _att in range(2):
            try:
                await userbot.get_chat(slot["chat_id"])
                _ok = True
                break
            except Exception as e:
                if _att == 0:
                    # v111: pehli baar transient fail ho sakta hai
                    # (startup/network) — 3s ruk ke ek baar aur try karo.
                    print(f"[AUTO-GROUP] saved group check retry ({e})", flush=True)
                    await asyncio.sleep(3)
        if _ok:
            return slot["chat_id"], False, slot.get("title") or "Saved"
        print(f"[AUTO-GROUP] saved group {slot['chat_id']} nahi khul raha — naya banega", flush=True)
        ent.pop("group", None)
    title = f"{(src_title or 'VILLAN').strip()[:100]} • Saved"
    about = f"📂 Saved from {src_title or 'group'} • Powered by VILLAN"[:255]
    try:
        cid = await _clone_create_group(userbot, title, about=about)
    except Exception as e:
        print(f"[AUTO-GROUP] create fail for {uid}: {e}", flush=True)
        return None, False, None
    if not cid:
        return None, False, None
    ent["group"] = {"chat_id": cid, "title": title, "source": src_title}
    data[str(uid)] = ent
    _save_json(AUTO_DEST_FILE, data)
    try:
        _me = await client.get_me()
        warn = await _bot_make_admin(userbot, cid, _me.id, getattr(_me, "username", None))
        if warn:
            print(f"[AUTO-GROUP] bot admin warn: {warn}", flush=True)
    except Exception as e:
        print(f"[AUTO-GROUP] bot admin fail: {e}", flush=True)
    return cid, True, title


async def _resume_dest_choice(client, query, choice):
    """v123: dest-choice button (dest_old/dest_new) ka jawab — ruka hua
    batch wahi se shuru karo. ctx USER_STATES se aata hai (WAITING_RANGE
    ne save kiya tha). choice: 'old' (purana dest reuse) ya 'new' (slot
    hata ke source ke naam se naya dest banao)."""
    uid = query.from_user.id
    ctx = USER_STATES.get(uid) or {}
    if ctx.get("step") != "WAITING_DEST_CHOICE":
        try:
            await query.answer("Ye choice ab purani ho gayi — dobara batch shuru karo.", show_alert=True)
        except Exception:
            pass
        return
    USER_STATES.pop(uid, None)
    kind = ctx.get("kind")
    try:
        await query.answer()
    except Exception:
        pass
    try:
        await query.message.edit_text(
            "✅ Choice mil gayi — batch shuru ho raha hai…",
            parse_mode=enums.ParseMode.MARKDOWN)
    except Exception:
        pass
    if kind == "group":
        _src = ctx["src"]
        _ub = await get_userbot(uid)
        # v180: public group ka purana destination bina user login chalega;
        # naya group banana ho ya source private ho tabhi login lagega.
        if _ub is None and not (choice == "old" and ctx.get("is_pub")):
            if choice == "new" and ctx.get("is_pub"):
                await client.send_message(
                    uid,
                    "❌ **Naya destination group login account se banega.**\n"
                    "Bina `/login` public folder copy chalani hai to dobara "
                    "chalao aur **📂 Purana wala** destination chuno — bot "
                    "wahan admin hona chahiye.")
            else:
                await client.send_message(uid, "❌ Group se nikalne ke liye pehle `/login` karo.")
            return
        if choice == "new":
            _auto_dest_clear_slot(uid, "group")
            _gid, _gnew, _gtitle = await _get_or_create_auto_group(
                client, _ub, uid, ctx.get("name"))
            if not _gid:
                await client.send_message(uid, "❌ Apna group nahi ban paya — dobara try karo.")
                return
            _dest_note = " (bot admin ✅, folderwise — naya banaya)"
        else:
            _gid, _gnew, _gtitle = ctx["old_id"], False, ctx.get("old_title") or "Saved"
            _dest_note = " (bot admin ✅, folderwise — wahi purana)"
        status_msg = await client.send_message(
            uid,
            "🔥 𝐏𝐑𝐎 𝐓𝐔𝐑𝐁𝐎 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐏𝐈𝐏𝐄𝐋𝐈𝐍𝐄 🔥\n"
            f"📂 {_fancy('Dest Group')}: `{_gtitle}`{_dest_note}"
        )
        await run_clone(client, uid, _src, status_msg,
                        only_topic=ctx.get("fold"), range_start=ctx.get("rs"),
                        range_end=ctx.get("re"),
                        dest_override=_gid, dest_title=_gtitle, mode_label="Extract")
        return
    # kind == "channel"
    _src = ctx["src"]
    if choice == "new":
        _auto_dest_clear_slot(uid, "channel")
        _ub = await get_userbot(uid)
        if _ub is not None:
            _dest_override, _auto_new, _auto_title = await _get_or_create_auto_dest(
                client, _ub, uid, ctx.get("name"))
            if not _dest_override:
                await client.send_message(uid, "❌ Apna channel nahi ban paya — dobara try karo.")
                return
            _auto_line = (f"\n📂 {_fancy('Dest Channel')}: `{_auto_title}`"
                          " (bot admin ✅, pin-copy ON) — naya banaya")
        else:
            await client.send_message(uid, "❌ Auto channel ke liye `/login` karo.")
            return
    else:
        _dest_override = ctx["old_id"]
        _auto_title = ctx.get("old_title") or "Saved"
        _auto_line = (f"\n📂 {_fancy('Dest Channel')}: `{_auto_title}`"
                      " (bot admin ✅, pin-copy ON) — wahi purana")
    status_msg = await client.send_message(
        uid,
        f"🔥 𝐏𝐑𝐎 𝐓𝐔𝐑𝐁𝐎 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐏𝐈𝐏𝐄𝐋𝐈𝐍𝐄 🔥\nBatch started — `{ctx.get('total', 0)}` items.{_auto_line}"
    )
    if ctx.get("is_group") and ctx.get("copy_mode") != "batch":  # v181
        # v149: group -> channel folder-header mode
        _fold149 = ctx.get("folder_name")
        if (_fold149 or "").lower() in ("all", "sab", "all folders"):
            _fold149 = None
        await run_clone(client, uid, _src, status_msg,
                        only_topic=_fold149, range_start=ctx["start"],
                        range_end=ctx["end"], dest_channel=_dest_override,
                        dest_title=_auto_title, mode_label="Extract",
                        free_charged=ctx.get("free_charged", 0))  # v172
        return
    await run_batch(client, uid, _src, ctx["start"], ctx["end"], status_msg,
                    public_fast=ctx.get("is_pub", False),
                    only_topic=ctx.get("only_topic"),
                    dest_override=_dest_override,
                    free_charged=ctx.get("free_charged", 0))  # v172


async def run_batch(client, owner_id, src_chat, start_id, end_id, status_msg, public_fast=False, only_topic=None, dest_override=None, free_charged=0):
    """v172: ek saath chalne wale batch/clone par PARALLEL_TASKS limit,
    aur naya batch shuru hone se pehle purana poori tarah rukne ka wait
    (warna purana batch naye ki resume entry bigaad deta tha)."""
    _old_ev = ACTIVE_BATCHES.get(owner_id)
    _old_task = BATCH_TASKS.get(owner_id)
    if _old_ev is not None and _old_task is not None and not _old_task.done() \
            and _old_task is not asyncio.current_task():
        _old_ev.set()
        try:
            await asyncio.wait_for(asyncio.shield(_old_task), timeout=180)
        except Exception:
            print(f"[BATCH] purana batch 180s me nahi ruka (owner {owner_id}) — naya shuru kar rahe hain", flush=True)
    async with _TASK_SEM:
        return await _run_batch_inner(
            client, owner_id, src_chat, start_id, end_id, status_msg,
            public_fast=public_fast, only_topic=only_topic,
            dest_override=dest_override, free_charged=free_charged)


async def _run_batch_inner(client, owner_id, src_chat, start_id, end_id, status_msg, public_fast=False, only_topic=None, dest_override=None, free_charged=0):
    # PUBLIC source (username wala link, t.me/name/...): login ki zaroorat
    # NAHI — public channel ko bot khud padh sakta hai, aur bot se fetch
    # kiya gaya file_id BOT ka apna hota hai, isliye fast path (file_id
    # instant) bhi kaam karega. Private source (t.me/c/...) ke liye
    # pehle ki tarah user ka apna userbot session lagega.
    is_public = isinstance(src_chat, str)
    userbot = await get_userbot(owner_id)
    # v140: source pehle resolve karo — public channel ka -100 ID ya
    # t.me/c link aaya ho to username dekh kar public pehchano, warna
    # wo private wale slow raste (har file download+upload + 10s gap)
    # par chala jata tha. Public ho to bot khud fetch karega aur
    # file_id direct (instant) copy chalegi, login ki bhi zaroorat nahi.
    _src_chat = None
    try:
        _src_chat, _src_pub, _src_forum = await _resolve_batch_source(client, userbot, src_chat)
        if _src_chat is not None:
            _src_title = getattr(_src_chat, "title", None) or str(src_chat)
            _src_type = getattr(_src_chat, "type", None)
            _src_type = _src_type.value if _src_type is not None else "?"
            print(f"[BATCH] source: '{_src_title}' ({_src_type}" + (" forum" if _src_forum else "") + f") id={src_chat}", flush=True)
            _uname = getattr(_src_chat, "username", None)  # v179
            if not _uname:
                _uns179 = getattr(_src_chat, "usernames", None) or []
                if _uns179:
                    _uname = getattr(_uns179[0], "username", None) or str(_uns179[0])
            if _uname and not is_public:
                print(f"[PUBLIC] v140 auto-detect: ye public hai (@{_uname}) — "
                      "direct fast path chalega, download nahi hoga", flush=True)
                src_chat = _uname
                is_public = True
            if is_public and not public_fast:
                public_fast = True
        else:
            print(f"[BATCH] source: {src_chat} (resolve nahi hua)", flush=True)
    except Exception as _e:
        print(f"[BATCH] source resolve fail: {_e}", flush=True)
    # v172: range sanity cap — galat bada number RAM bhar kar bot
    # gira sakta tha. Ek batch me max 10000 ID.
    if end_id - start_id + 1 > 10000:
        await client.send_message(
            owner_id,
            f"❌ Range bahut bada hai (`{end_id - start_id + 1}` IDs). "
            "Ek batch me max `10000` IDs rakho, phir agla batch chalao.")
        await safe_edit(status_msg, "❌ Range bahut bada hai (max 10000).")
        if free_charged:
            _free_refund(owner_id, free_charged)  # v172
        return
    if is_public:
        fetch_client = client  # bot khud fetch karega, file_id bot ka apna
    elif not userbot:
        await client.send_message(
            owner_id,
            "❌ Login required. Use /login first.",
        )
        await safe_edit(status_msg, "❌ Login required.")
        if free_charged:
            _free_refund(owner_id, free_charged)  # v172: kaam hua hi nahi
        return
    else:
        fetch_client = userbot

    # v181: source-access preflight — bot public group ka member na ho
    # to har get_messages khali aata hai aur purana code 2402 IDs ko
    # 'khali' gin kar skip + dedup-mark kar deta tha (0 copy). Pehle
    # pakka karo ki fetch wala account asli message padh sakta hai;
    # bot na padh paye to login account, wo bhi na ho aur bot member
    # bhi na ho to saaf wajah dekar ruko — sab-skip wala jhootha
    # 'Transfer Complete' nahi aayega.
    if is_public and not await _reader_can_read181(
            fetch_client, src_chat, sample_id=end_id):
        _alt181 = None
        if userbot is not None and fetch_client is client and \
                await _reader_can_read181(userbot, src_chat,
                                          sample_id=end_id):
            _alt181 = userbot
        if _alt181 is not None:
            print("[ACCESS181] bot source nahi padh paya — login "
                  "account se fetch hoga", flush=True)
            fetch_client = _alt181
        elif fetch_client is client and \
                await _bot_is_member181(client, src_chat) is False:
            await client.send_message(
                owner_id,
                "❌ **Bot source group ke messages nahi padh pa raha.**\n"
                "Bot source group ka member nahi hai, isliye har ID khali "
                "dikhti hai aur kuch copy nahi hota.\n"
                "Bot ko **source group me add** karo, ya `/login` karke "
                "chalao — phir dobara try karo. Abhi kuch copy/skip "
                "nahi hua hai.")
            await safe_edit(
                status_msg,
                "❌ Bot source nahi padh pa raha — bot ko source group "
                "me add karo ya /login karo.")
            if free_charged:
                _free_refund(owner_id, free_charged)  # v181
            return
        else:
            print("[ACCESS181] preflight me asli message nahi mila, "
                  "par bot member hai/unknown hai — range sach me "
                  "khali ho sakta hai, batch chalega", flush=True)

    ids = range(start_id, end_id + 1)  # v172: list nahi, range object
    total = len(ids)
    _batch_save_progress(owner_id, src_chat, start_id, end_id, start_id - 1, public_fast,
                         dest_override=dest_override, only_topic=only_topic)  # v173
    # v51: naya batch purane batch ko rok de. Pehle purana batch chalta
    # rehta tha (cancel event overwrite ho jata tha) aur badi file ka
    # download bandwidth khata rehta tha, jisse naye batch ki download
    # queue/slow hoti thi. Ab purana event set karo — wo agle file
    # boundary ya countdown par ruk jayega (chal rahi download us file
    # ke khatam hone par rukegi, beech me nahi todegi).
    _old_ev = ACTIVE_BATCHES.get(owner_id)
    if _old_ev is not None:
        try:
            _old_ev.set()
        except Exception:
            pass
        print(f"[BATCH] Previous batch for {owner_id} stopped (new batch started)", flush=True)
    cancel_event = asyncio.Event()
    ACTIVE_BATCHES[owner_id] = cancel_event
    try:
        BATCH_TASKS[owner_id] = asyncio.current_task()  # v146
    except Exception:
        pass
    stats = BatchStats(total, uid=owner_id)  # v173
    # Settings: agar user ne chat ID set kiya hai to files wahi jayengi.
    # v101: dest_override (auto-dest channel) ho to wahi pehle chalega.
    dest_chat = dest_override or get_settings(owner_id)["chat_id"] or owner_id
    _dedup_k = _dedup_key(owner_id, src_chat, dest_chat, mode="batch")  # v181
    _job_begin(_dedup_k, owner_id, src_chat, dest_chat, "batch")  # v192
    _verify_begin(owner_id, dest_chat)  # v193
    # Log group me user ke naam ka folder (topic) banao
    topic_id = await get_or_create_topic(userbot, owner_id)
    # v50: user ne jo link diya, wo uske folder me record ho jaye
    await _archive_source_link(client, topic_id, src_chat, start_id, end_id, owner_id)
    # v96 PIN-COPY (batch->channel): source ke pinned IDs ek baar nikalo
    # (public/private dono). Fail ho to khaali set — pin skip, batch chalega.
    _pinned_ids = await _get_pinned_ids(fetch_client, src_chat)
    _pinned_n = 0
    # v98: folder filter par dusre folder ke messages skip honge.
    _skipped_n = 0
    _skip_empty_n181 = 0  # v181: skip wajah counters
    _skip_dup_n181 = 0
    peer_msg = (
        "❌ Channel not found.\n"
        "• Join it with the logged-in account\n"
        "• Check the link and try again."
    )

    # v44 PIPELINE: is file ka metadata + (zaroorat ho to) download. Jab ye
    # background task agli file ke liye chal raha hota hai, tab current file
    # bot se upload ho rahi hoti hai — dono connections alag, time bachta hai.
    async def _prepare(mid, pre, holder, prog_msg=None):
        try:
            info = await fetch_one(fetch_client, src_chat, mid, preloaded=pre)
            holder["info"] = info
            if (isinstance(info, dict)
                    and info.get("kind") not in ("text", "too_big")
                    and info.get("target_msg")):
                s = get_settings(owner_id)
                # v88: purana pipeline wapas — private source ki agli file
                # background me download hoti rahegi jab current file upload
                # ho rahi hogi, taaki user ko video jaisa UPLOADING dikhe,
                # DOWNLOAD ka lamba wait na dikhe. (v87 me ye prefetch
                # transfer ke liye band kiya gaya tha, ab transfer band hai.)
                # v172: private source par bhi direct-first chalega, isliye
                # file_id ho aur settings na lagi hon to prefetch download
                # MAT karo — pehle har private file background me download
                # hoti thi chahe direct copy ho sakti ho.
                needs_dl = (
                    not info.get("file_id")
                    or (not public_fast and _needs_file(s, info))
                )
                # v192: cache me hai to prefetch download bhi skip
                if needs_dl and not _needs_file(s, info) \
                        and _cache_lookup(info):
                    needs_dl = False
                    print(f"[CACHE] prefetch skip msg {mid} "
                          "— cache se jayegi", flush=True)
                if needs_dl:
                    _job_mark(_dedup_k, mid, "downloading")  # v192
                if needs_dl:
                    await _wait_if_paused(owner_id, cancel_event)  # v144/v204: pause/cancel turant
                    try:
                        await download_file(
                            fetch_client, info, prog_msg, stats, owner_id,
                            client, cancel_event=cancel_event)
                    except Exception as e:
                        print(f"Prefetch download fail ({mid}): {e}", flush=True)
            return info
        except Exception as e:
            print(f"Prefetch fail ({mid}): {e}", flush=True)
            return None

    # Status message ko PIN karo taaki upar dikhe (2 tareeke try honge)
    pinned = await _pin_status(client, owner_id, status_msg.id)
    _hb_task = None  # v172: finally me NameError na aaye
    try:
        # Pinned batch status — live update hoga (sirf batch overview)
        await _update_batch_status(status_msg, stats, force=True)
        if not pinned:
            # Pehli koshish fail hui ho to ek baar aur try karo
            pinned = await _pin_status(client, owner_id, status_msg.id)
        prog_msg = None
        dest_prog_msg = None  # v109: dest (auto channel/group) ka progress card
        _log_topic_retry_done = False  # v169: log folder ek hi baar dobara try hoga
        holders = []        # prefetch holders (cleanup ke liye) — LIST, set nahi!
        # v193 PARALLEL_FILES: aage ki utni files ke download ek
        # saath background me (default 1 = purana ek-file prefetch).
        # Delivery hamesha numberwise sequential hi hoti hai.
        _pend193 = {}  # mid -> (task, holder)

        def _pend_cancel193(mid=None):
            _mids = list(_pend193) if mid is None else [mid]
            for _m in _mids:
                _t, _h = _pend193.pop(_m, (None, None))
                if _t is not None:
                    try:
                        _t.cancel()
                    except Exception:
                        pass
                if _h is not None:
                    _cleanup_prepared(_h)
                    _drop_holder(holders, _h)
        # v40 SPEED: metadata CHUNK me fetch hota hai — 1 call me FETCH_CHUNK
        # (default 100) messages, pehle har message par alag call thi.
        async def _heartbeat():  # v200: card live update BAND (user ka order)
            # Pehle jaisa task bar: shuru me details, khatam par report.
            # Beech me edit nahi = edit FloodWait bilkul nahi.
            while not cancel_event.is_set():
                await asyncio.sleep(60)
                if time.time() - stats.activity_time > 20:
                    _set_activity(stats, "⏳ Kaam chal raha hai...")
        _hb_task = asyncio.create_task(_heartbeat())
        i = 0
        while i < len(ids) and not cancel_event.is_set():
            chunk = ids[i:i + FETCH_CHUNK]
            stats.activity = f"🔍 Scan ho raha hai... {i}/{len(ids)} IDs"
            stats.activity_time = time.time()
            fetched = await _fetch_chunk(fetch_client, src_chat, chunk)
            # v181: khali dict bhi access-fail ho sakta hai (bot member
            # nahi/privacy) — login account se ek baar pakka kar lo,
            # warna asli files 'khali ID' gin kar skip ho jayengi.
            if (fetched is None or fetched == "BREAK" or fetched == {}) \
                    and is_public and userbot and fetch_client is client:
                # v175: public group/channel bot ko na dikhe to
                # user ke account se fetch karo, batch fail na ho
                _alt175 = await _fetch_chunk(userbot, src_chat, chunk)
                if isinstance(_alt175, dict):
                    print("[PUBLIC] bot se fetch fail, userbot se chalega", flush=True)
                    fetch_client = userbot
                    fetched = _alt175
            # v181: pehla bada hissa poora khali aaye aur bot source
            # history bhi na padh paye to ye access ki dikkat hai,
            # khali IDs nahi — sab-skip karke 'complete' mat dikhao.
            if (fetched == {} and is_public and fetch_client is client
                    and not userbot and stats.ok == 0
                    and total > len(chunk)
                    and not await _reader_can_read181(
                        client, src_chat, sample_id=chunk[-1])):
                await client.send_message(
                    owner_id,
                    "❌ **Bot source group ke messages nahi padh pa raha.**\n"
                    "Isliye har ID khali dikh rahi hai — kuch copy nahi "
                    "hua aur koi ID skip-mark bhi nahi hui.\n"
                    "Bot ko **source group me add** karo, ya `/login` "
                    "karke chalao, phir dobara try karo.")
                await safe_edit(
                    status_msg,
                    "❌ Bot source nahi padh pa raha — bot ko source "
                    "group me add karo ya /login karo.")
                if free_charged:
                    _free_refund(owner_id, free_charged)  # v181
                    free_charged = 0
                cancel_event.set()
                break
            if fetched == "BREAK":
                await client.send_message(
                    owner_id,
                    "❌ Account is not a member of this private channel.",
                )
                cancel_event.set()
                break
            # v142/v144 PUBLIC BATCH COPY: 25-25 ke hisso me ek call.
            # Service message skip, baki copy. Hissa fail ho to usi
            # hisse ke liye purana ek-ek wala rasta (dedup se bachega).
            # v174: public forward hamesha numberwise (chhota ID pehle)
            _fwd_ids = sorted(mid for mid in chunk
                        if fetched and mid in fetched
                        and (getattr(fetched[mid], "media", None)
                             or getattr(fetched[mid], "text", None)))
            _bulk_ok_ids = set()  # v174: bulk se ja chuki files ki ginati
            # v176: chunk fetch (hisse me) se hi pata hai konsi ID khali
            # hai — unpar per-ID fetch/retry/gap/save ka timepass nahi hoga.
            _empty176 = set()
            _bulk_skipped176 = set()
            if isinstance(fetched, dict):
                _empty176 = {mid for mid in chunk
                             if mid not in fetched
                             or _is_empty_msg176(fetched[mid])}
            if _empty176 and len(_empty176) == len(chunk):
                # v176: poora hissa khali — ek saath skip, gap bhi nahi
                for _pm193 in list(_pend193):
                    if _pm193 in chunk:
                        _pend_cancel193(_pm193)
                _skipped_n += len(chunk)
                _skip_empty_n181 += len(chunk)  # v181
                stats.skipped = _skipped_n
                stats.skip_empty = _skip_empty_n181  # v181
                async with stats.lock:
                    stats.done += len(chunk)
                # v181: khali ID ko dedup-mark NAHI karenge — access
                # ki dikkat se khali dikhi asli file hamesha ke liye
                # skip ho jati thi.
                _set_activity(
                    stats,
                    f"⏭️ Khali ID skip ho rahe hain ({len(chunk)} khali, "
                    f"kul skip {_skipped_n})")
                _batch_save_progress(owner_id, src_chat, start_id, end_id,
                                     chunk[-1], public_fast)
                await _update_batch_status(status_msg, stats)
                i += len(chunk)
                continue
            if (public_fast and fetched and len(_fwd_ids) > 1
                    and only_topic is None
                    and not any(_dedup_seen(_dedup_k, mid) for mid in _fwd_ids)):
                _s142 = get_settings(owner_id)
                _plain142 = not any([
                    _s142.get("rename_tag"), _s142.get("caption"),
                    _s142.get("replace_words"), _s142.get("remove_words"),
                    _s142.get("pdf_wm"), _s142.get("video_wm"),
                    _s142.get("upload_as_doc")])
                if _plain142:
                    await _wait_if_paused(owner_id, cancel_event)
                    _chunk_done = True
                    _sent_all = []
                    # v173: public fast — 50-50 ke bade hisse ek call me
                    for _sub_start in range(0, len(_fwd_ids), 50):
                        _sub = _fwd_ids[_sub_start:_sub_start + 50]
                        try:
                            try:
                                _sent142 = await fetch_client.forward_messages(  # v175
                                    dest_chat, src_chat, list(_sub),
                                    hide_sender_name=True)  # v179
                            except FloodWait as _fw173:
                                # v173: FloodWait par card par countdown,
                                # phir wahi hissa ek baar aur try — seedha
                                # ek-ek wale slow raste par nahi girenge.
                                _gap_flood(owner_id)
                                _set_activity(stats, f"⏳ FloodWait {_fw173.value}s — public copy ruki hai")
                                await _update_batch_status(status_msg, stats, force=True)
                                if not await _flood_sleep(_fw173.value, cancel_event, stats=stats):
                                    raise
                                _sent142 = await fetch_client.forward_messages(  # v175
                                    dest_chat, src_chat, list(_sub),
                                    hide_sender_name=True)  # v179
                            _sent_list142 = (_sent142 if isinstance(_sent142, list)
                                             else [_sent142])
                            _n142 = len(_sent_list142)
                            if _n142 < len(_sub):
                                # v174 ORDER FIX: aadha hissa dest me
                                # reh gaya to bachi file baad me ghusegi
                                # aur numberwise order bigdega. Isliye
                                # aadhe bheje message hata kar wahi
                                # hissa neeche ek-ek karke numberwise
                                # bhejo. Delete na ho paye to jo source
                                # ID pakke pehchane jayen unhe dedup
                                # mark karo, duplicate na aaye.
                                print(f"[PUBLIC] batch copy aadhi ({_n142}/{len(_sub)}), order bachane ke liye ek-ek jayega", flush=True)
                                _set_activity(stats, "🔁 Public copy aadhi hui, numberwise ek-ek try ho raha hai...")
                                await _update_batch_status(status_msg, stats, force=True)
                                _partial_ids142 = [getattr(_x, "id", None)
                                                   for _x in _sent_list142
                                                   if isinstance(getattr(_x, "id", None), int)]
                                _partial_deleted142 = False
                                if _partial_ids142:
                                    try:
                                        await fetch_client.delete_messages(  # v175
                                            dest_chat, _partial_ids142)
                                        _partial_deleted142 = True
                                    except Exception as _del_e142:
                                        print(f"[PUBLIC] aadhe message delete fail: {_del_e142}", flush=True)
                                if not _partial_deleted142:
                                    # v175: hide_sender_name par forward id
                                    # nahi milta — file pehchan se
                                    # mark karo, duplicate na aaye
                                    _identified175 = _forwarded_source_ids(
                                        _sent_list142,
                                        [fetched[_i] for _i in _sub
                                         if fetched and _i in fetched])
                                    for _src_id142 in _identified175:
                                        if _src_id142 in _sub:
                                            _dedup_mark(_dedup_k, _src_id142)
                                            _bulk_ok_ids.add(_src_id142)
                                _chunk_done = False
                                break
                            for _m142 in _sub:
                                _dedup_mark(_dedup_k, _m142)
                                _job_mark(_dedup_k, _m142, "copied")  # v192
                                _bulk_ok_ids.add(_m142)  # v174
                            _sent_all.extend(_sent_list142)  # v175: single file bhi log/pin me
                        except FloodWait as _e142:
                            _gap_flood(owner_id)
                            print(f"[PUBLIC] v144 batch copy FloodWait {_e142.value}s, ek-ek wala rasta chalega", flush=True)
                            _chunk_done = False
                            break
                        except Exception as _e142:
                            # v179: wajah console + card dono par saaf
                            print(f"[PUBLIC] v179 batch copy fail ({type(_e142).__name__}: {_e142}), ek-ek wala rasta chalega", flush=True)
                            _set_activity(stats, f"⚠️ Direct forward fail ({type(_e142).__name__}: {str(_e142)[:70]}) — ek-ek rasta chal raha hai")
                            _chunk_done = False
                            break
                    if _chunk_done:
                        _svc_n = len(chunk) - len(_fwd_ids)
                        print(f"[PUBLIC] v144 batch copy: {len(_fwd_ids)} file gayi"
                              + (f", {_svc_n} service skip" if _svc_n else ""), flush=True)
                        async with stats.lock:
                            stats.done += len(chunk)
                            stats.ok += len(_fwd_ids)
                        _skipped_n += _svc_n
                        _skip_empty_n181 += _svc_n  # v181
                        stats.skipped = _skipped_n  # v173
                        stats.skip_empty = _skip_empty_n181  # v181
                        # v181: sirf jo file sach me gayi wahi dedup-mark;
                        # service/khali ID mark nahi hogi.
                        for _m142 in _fwd_ids:
                            _dedup_mark(_dedup_k, _m142)
                            _job_mark(_dedup_k, _m142, "copied")  # v192
                        # v192: bulk se gayi files cache me bhi —
                        # sirf tab jab bhejne wala bot khud ho
                        # (userbot ka file_id bot use nahi kar sakta)
                        if fetch_client is client:
                            for _sm192, _ss192 in zip(_fwd_ids, _sent_all):
                                _smsg192 = fetched.get(_sm192) if fetched else None
                                _sk192 = getattr(
                                    getattr(_smsg192, "media", None),
                                    "value", None)
                                if _sk192 and _sk192 != "text":
                                    await _cache_store(
                                        client,
                                        {"msg_id": _sm192,
                                         "target_msg": _smsg192},
                                        _sk192,
                                        _sent_file_id(_ss192, _sk192))
                        try:
                            _sent_ids142 = [getattr(_x, "id", None) for _x in _sent_all]
                            # v169: LOG-GROUP COPY pakki — dest channel ho
                            # aur topic_id None ho tab bhi copy skip nahi
                            # hogi. Pehle user ka log folder lo (cache:
                            # sirf ek retry), na mile to General me bhejo.
                            _log_ids142 = [x for x in _sent_ids142
                                           if isinstance(x, int) and x > 0]
                            if LOG_GROUP_ID and _log_ids142:
                                try:
                                    if not topic_id and not _log_topic_retry_done:
                                        _log_topic_retry_done = True
                                        topic_id = await get_or_create_topic(
                                            userbot, owner_id)
                                    _log_kw142 = ({"message_thread_id": topic_id}
                                                  if topic_id else {})
                                    try:
                                        await client.forward_messages(
                                            LOG_GROUP_ID, dest_chat, _log_ids142,
                                            hide_sender_name=True, **_log_kw142)  # v179
                                    except Exception:
                                        if not _log_kw142:
                                            raise
                                        # Folder me fail -> General fallback
                                        await client.forward_messages(
                                            LOG_GROUP_ID, dest_chat, _log_ids142,
                                            hide_sender_name=True)  # v179
                                except Exception as _e169:
                                    print(f"[PUBLIC] v169 log copy fail: {_e169}", flush=True)
                            for _src142, _dst142 in zip(_fwd_ids, _sent_ids142):
                                if _src142 in _pinned_ids and isinstance(_dst142, int):
                                    if await _pin_delivered(fetch_client, client, dest_chat, _dst142):
                                        _pinned_n += 1
                        except Exception as _e142b:
                            print(f"[PUBLIC] v144 pin/log copy fail: {_e142b}", flush=True)
                        _batch_save_progress(owner_id, src_chat, start_id,
                                             end_id, chunk[-1], public_fast)
                        await _update_batch_status(status_msg, stats, force=True)
                        _gap_ok(owner_id)
                        i += len(chunk)
                        if i < len(ids):
                            await asyncio.sleep(PUBLIC_GAP + _gap_extra(owner_id))
                        continue
            for ci, mid in enumerate(chunk):
                if cancel_event.is_set():
                    break
                if mid in _bulk_skipped176:  # v176: pehle hi gin liya, koi wait nahi
                    continue
                if mid in _empty176 and mid not in _bulk_ok_ids:
                    # v176: lagatar khali ID ek saath skip — na download
                    # try, na retry, na gap, na per-ID save. File wali ID
                    # apni numberwise jagah par hi chalegi.
                    _run176 = []
                    for _j176 in range(ci, len(chunk)):
                        _rm176 = chunk[_j176]
                        if _rm176 in _empty176 and _rm176 not in _bulk_ok_ids:
                            _run176.append(_rm176)
                        else:
                            break
                    _bulk_skipped176.update(_run176)
                    for _pm193 in _run176:
                        _pend_cancel193(_pm193)
                    for _em192 in _run176:  # v192
                        _job_mark(_dedup_k, _em192, "skipped")
                    _skipped_n += len(_run176)
                    _skip_empty_n181 += len(_run176)  # v181
                    stats.skipped = _skipped_n
                    stats.skip_empty = _skip_empty_n181  # v181
                    async with stats.lock:
                        stats.done += len(_run176)
                    # v181: khali ID dedup-mark nahi hogi (upar wali wajah)
                    _set_activity(
                        stats,
                        f"⏭️ Khali ID skip ho rahe hain ({len(_run176)} khali, "
                        f"kul skip {_skipped_n})")
                    _batch_save_progress(owner_id, src_chat, start_id, end_id,
                                         _run176[-1], public_fast)
                    await _update_batch_status(status_msg, stats)
                    continue
                await _wait_if_paused(owner_id, cancel_event)  # v142 /pause
                # v139: ye ID pehle isi src->dest par copy ho chuka hai
                # to dobara copy mat karo (duplicate rokna).
                if _dedup_seen(_dedup_k, mid) or \
                        _job_state(_dedup_k, mid) == "copied":  # v192
                    _pend_cancel193(mid)
                    async with stats.lock:
                        stats.done += 1
                        if mid in _bulk_ok_ids:  # v174: bulk se gayi file skipped nahi
                            stats.ok += 1
                    if mid not in _bulk_ok_ids:
                        _skipped_n += 1
                        _skip_dup_n181 += 1  # v181: duplicate skip
                        stats.skipped = _skipped_n  # v173
                        stats.skip_duplicate = _skip_dup_n181  # v181
                    _job_mark(_dedup_k, mid, "copied")  # v192
                    _batch_save_progress(owner_id, src_chat, start_id, end_id, mid, public_fast)
                    await _update_batch_status(status_msg, stats)
                    continue
                # STEP 1: metadata lao (pipeline se ya fresh)
                if fetched is None:
                    pre = None          # chunk fail — purana per-id fetch chlega
                elif mid in fetched:
                    pre = fetched[mid]  # chunk se mil gaya (network call skip)
                else:
                    pre = "MISSING"     # chunk OK tha, ye id delete/invalid hai
                # v98 EARLY folder filter: chunk se message mil gaya ho to
                # topic yahin check karo — dusre folder ka ho to download
                # hi mat karo, seedha skip.
                if only_topic is not None and pre is not None and pre != "MISSING":
                    if _clone_topic_key(pre) != only_topic:
                        _pend_cancel193(mid)
                        _skipped_n += 1
                        stats.skipped = _skipped_n  # v173
                        async with stats.lock:
                            stats.done += 1
                        _batch_save_progress(owner_id, src_chat, start_id, end_id, mid, public_fast)
                        await _update_batch_status(status_msg, stats)
                        continue
                early_prog = False
                if mid in _pend193:
                    # v44/v193: ye file background me pehle se prepare
                    # ho rahi thi (parallel prefetch se bhi aa sakti hai)
                    _pt193, _ph193 = _pend193.pop(mid)
                    info = await _pt193
                    if _ph193 is not None:
                        _drop_holder(holders, _ph193)
                else:
                    # stale prefetch (skip hue ID) saaf karo, aage ke
                    # parallel prefetch rehne do
                    for _pm193 in list(_pend193):
                        if _pm193 < mid:
                            _pend_cancel193(_pm193)
                    holder = {}
                    holders.append(holder)
                    # v122: fetch PEHLE — khaali/deleted message par prog_msg
                    # mat banao. (pehle har file par DM + dest me "Preparing…"
                    # banta tha, chahe file fail hi kyun na ho — wo card
                    # bekaar rehta tha aur send/delete ki bheed se rate
                    # limit (FloodWait) ka risk badhta tha. Ab card sirf
                    # tab banta hai jab file asli ho — neeche "HAR FILE ke
                    # liye NAYA progress message" wala block banata hai.)
                    # v90: _prepare ko prog_msg mat do — download silent rahe
                    # (DM me DOWNLOAD nahi dikhna chahiye).
                    info = await _prepare(mid, pre, holder, None)
                    early_prog = False
                if cancel_event.is_set():
                    break
                if info == "PEER_INVALID":
                    await client.send_message(owner_id, peer_msg)
                    cancel_event.set()
                    break
                if info == "BREAK":
                    await client.send_message(
                        owner_id,
                        "❌ Account is not a member of this private channel.",
                    )
                    cancel_event.set()
                    break
                # v174 ORDER FIX: fetch fail ho to agli file par mat
                # badho — wahi file wahi jagah limited baar dobara try
                # karo, taaki numberwise order na bigde.
                _fetch_try174 = 1
                while ((info == "OFFLINE" or info is None)
                       and _fetch_try174 < ORDER_RETRY_ATTEMPTS
                       and not cancel_event.is_set()):
                    _fetch_try174 += 1
                    _set_activity(
                        stats,
                        f"🔁 File {mid} fail, dobara try ho raha hai "
                        f"({_fetch_try174}/{ORDER_RETRY_ATTEMPTS})")
                    await _update_batch_status(status_msg, stats, force=True)
                    await _wait_if_paused(owner_id, cancel_event)
                    await asyncio.sleep(2)
                    try:
                        info = await fetch_one(fetch_client, src_chat, mid)
                    except Exception as _fetch_e174:
                        print(f"[ORDER-RETRY] fetch msg {mid} try {_fetch_try174} fail: {_fetch_e174}", flush=True)
                        info = None
                if info == "PEER_INVALID":
                    await client.send_message(owner_id, peer_msg)
                    cancel_event.set()
                    break
                if info == "BREAK":
                    await client.send_message(
                        owner_id,
                        "❌ Account is not a member of this private channel.")
                    cancel_event.set()
                    break
                if info in ("SERVICE", "MISSING", "EMPTY"):  # v176
                    _job_mark(_dedup_k, mid, "skipped")  # v192
                    # v150: service/deleted message fail nahi, skipped hai
                    _skipped_n += 1
                    _skip_empty_n181 += 1  # v181
                    stats.skipped = _skipped_n  # v173
                    stats.skip_empty = _skip_empty_n181  # v181
                    # v181: khali/service ID dedup-mark nahi hogi
                    async with stats.lock:
                        stats.done += 1
                    _batch_save_progress(owner_id, src_chat, start_id, end_id, mid, public_fast)
                    await _update_batch_status(status_msg, stats)
                    continue
                if info == "OFFLINE" or info is None:
                    _job_mark(_dedup_k, mid, "failed")  # v192
                    print(f"[BATCH FAIL] msg {mid}: fetch se info nahi mila (reason upar wali [BATCH FAIL] line me hai)", flush=True)
                    async with stats.lock:
                        stats.done += 1
                        stats.fail += 1
                        stats.failed_ids.append(mid)  # v142
                    _batch_save_progress(owner_id, src_chat, start_id, end_id, mid, public_fast)
                    await _update_batch_status(status_msg, stats)
                    continue
                # v98 LATE folder filter: chunk fail ho ya prefetch me file
                # pehle se prepare ho gayi ho to info ke target_msg se topic
                # check karo — dusre folder ka ho to bina deliver kiye skip.
                if only_topic is not None:
                    _mt = _clone_topic_key(info.get("target_msg"))
                    if _mt != only_topic:
                        _skipped_n += 1
                        stats.skipped = _skipped_n  # v173
                        async with stats.lock:
                            stats.done += 1
                        if info.get("tmpdir"):
                            shutil.rmtree(info["tmpdir"], ignore_errors=True)
                        if 'holder' in locals():
                            _drop_holder(holders, holder)
                        _batch_save_progress(owner_id, src_chat, start_id, end_id, mid, public_fast)
                        await _update_batch_status(status_msg, stats)
                        continue
                # HAR FILE ke liye NAYA progress message (neeche se aayega)
                # Pending-task wali file ke liye purana delete karke naya
                # banao; inline (early) file ka prog_msg pehle se is file
                # ka hai, use wahi rehne do taaki download progress na mite.
                if public_fast or not PER_FILE_CARD:
                    # v140/v204: per-file card banana-mitana 4-5 extra API
                    # calls/file karta tha (FloodWait ka bada reason). Sirf
                    # pinned status card chalega; PER_FILE_CARD=1 se wapas.
                    prog_msg = None
                    dest_prog_msg = None
                elif not early_prog:
                    if prog_msg:
                        try:
                            await prog_msg.delete()
                        except Exception:
                            pass
                    # v156: dest channel/group hai to progress card
                    # SIRF dest me chalega; bot DM me sirf pinned
                    # status card rahega (duplicate card band).
                    if dest_chat == owner_id:
                        try:
                            prog_msg = await client.send_message(
                                owner_id, "⏳ Preparing…",
                                parse_mode=enums.ParseMode.MARKDOWN)
                        except Exception:
                            prog_msg = None
                    else:
                        prog_msg = None
                    # v109: dest (auto channel/group) me bhi progress card.
                    if dest_prog_msg:
                        try:
                            await dest_prog_msg.delete()
                        except Exception:
                            pass
                    dest_prog_msg = None
                    if dest_chat != owner_id:
                        try:
                            dest_prog_msg = await client.send_message(
                                dest_chat, "⏳ Preparing…",
                                parse_mode=enums.ParseMode.MARKDOWN)
                        except Exception:
                            dest_prog_msg = None
                # v44 PIPELINE: is file ke UPLOAD ke dauraan agli file ka
                # download background me shuru kar do. v174: prefetch sirf
                # download hai; upload hamesha numberwise ek-ek await
                # hoga, agli file pehle upload nahi hogi.
                # v193: aage ki PARALLEL_FILES files tak prefetch
                # (default 1 = sirf agli file, purana behaviour).
                # Badi file par disk ka dhyan download_file ka disk
                # check rakhta hai; order delivery ka hi rahega.
                if not cancel_event.is_set():
                    for _off193 in range(1, PARALLEL_FILES + 1):
                        if ci + _off193 >= len(chunk):
                            break
                        nxt = chunk[ci + _off193]
                        if nxt in _pend193 or nxt == mid:
                            continue
                        if fetched is None:
                            pre_n = None
                        elif nxt in fetched:
                            pre_n = fetched[nxt]
                        else:
                            pre_n = "MISSING"
                        # v98: dusre folder ki file ka prefetch mat karo
                        _skip_prefetch = (
                            nxt in _empty176
                            or (only_topic is not None and pre_n is not None
                            and pre_n != "MISSING"
                            and _clone_topic_key(pre_n) != only_topic))
                        if not _skip_prefetch:
                            h = {}
                            holders.append(h)
                            _pend193[nxt] = (
                                asyncio.create_task(_prepare(nxt, pre_n, h)), h)
                # STEP 2: deliver karo (fast file_id ya download+upload), phir agli file
                # prog_msg = per-file progress (alag message), status_msg = pinned batch
                # v96: ye file source me pinned thi ya nahi — upload_one ko batao.
                if isinstance(info, dict):
                    info["pinned"] = mid in _pinned_ids
                _t144 = time.time()
                # v174 ORDER FIX: file fail ho to aakhir me retry karke
                # order mat bigado. Wahi ruk kar usi file ko limited
                # baar fresh fetch ke saath dobara try karo; phir hi
                # agli number wali file par badho.
                ok_one = False
                if _job_state(_dedup_k, mid) is None:  # v192
                    _job_mark(_dedup_k, mid, "pending")
                if isinstance(info, dict):
                    info["job_key"] = _dedup_k  # v192
                _job_mark(_dedup_k, mid, "uploading")  # v192
                for _try174 in range(1, ORDER_RETRY_ATTEMPTS + 1):
                    if cancel_event.is_set():
                        break
                    if _try174 > 1:
                        _set_activity(
                            stats,
                            f"🔁 File {mid} fail, dobara try ho raha hai "
                            f"({_try174}/{ORDER_RETRY_ATTEMPTS})")
                        await _update_batch_status(status_msg, stats, force=True)
                        await _wait_if_paused(owner_id, cancel_event)
                        await asyncio.sleep(2)
                        try:
                            _retry_info174 = await fetch_one(
                                fetch_client, src_chat, mid)
                        except Exception as _retry_e174:
                            print(f"[ORDER-RETRY] msg {mid} fresh fetch fail: {_retry_e174}", flush=True)
                            _retry_info174 = None
                        if not isinstance(_retry_info174, dict):
                            continue
                        info = _retry_info174
                        info["pinned"] = mid in _pinned_ids
                    try:
                        ok_one = await upload_one(
                            client, fetch_client, owner_id, dest_chat, topic_id,
                            status_msg, info, stats, prog_msg,
                            fast_only=public_fast, dest_prog_msg=dest_prog_msg)
                    except Exception as _up_e174:
                        print(f"[ORDER-RETRY] msg {mid} try {_try174} fail: {_up_e174}", flush=True)
                        ok_one = False
                    if ok_one:
                        break
                if not ok_one and not cancel_event.is_set():
                    _set_activity(
                        stats,
                        f"❌ File {mid} reh gayi — report me ID milegi, "
                        "agli file numberwise chalegi")
                    await _update_batch_status(status_msg, stats, force=True)
                # v144: ek file me 25s se zyada laga matlab andar
                # FloodWait wait hua hoga — smart gap badhao. Badi
                # file download me bhi der lagti hai, isliye sirf
                # public/instant raste par ye andaza chalega.
                if public_fast and (time.time() - _t144) > 25:
                    _gap_flood(owner_id)
                # Memory: inline-prepared file ka holder ab zaroorat nahi
                if 'holder' in locals():
                    _drop_holder(holders, holder)
                async with stats.lock:
                    stats.done += 1
                    if ok_one:
                        stats.ok += 1
                    else:
                        stats.fail += 1
                if ok_one:
                    _dedup_mark(_dedup_k, mid)  # v139
                    _job_mark(_dedup_k, mid, "copied")  # v192
                if not ok_one:
                    _job_mark(_dedup_k, mid, "failed")  # v192
                    stats.failed_ids.append(mid)  # v142
                    print(f"[BATCH FAIL] msg {mid}: upload_one False (reason upar wali fail line me hai)", flush=True)
                if isinstance(info, dict) and info.get("pinned_done"):
                    _pinned_n += 1
                _batch_save_progress(owner_id, src_chat, start_id, end_id, mid, public_fast)
                # Pinned status live update (max 3 sec me 1 baar)
                await _update_batch_status(status_msg, stats)
                # v50 PACING: PRIVATE batch me 10s countdown gap, PUBLIC par nahi.
                # Countdown per-file progress message par dikhta hai (10..1).
                # Pinned status ko har second edit nahi karte (edit-flood se bachne).
                # v105 SPEED: 10s gap sirf tab jab dest APNA PERSONAL CHAT ho (DM
                # me bulk bhejne par FloodWait lagta hai). Dest channel/group ho
                # (auto-dest ya settings chat_id) to DM wala risk nahi — wahan
                # normal FAST/SLOW gap hi kaafi hai, batch tez chalega.
                if mid != ids[-1]:
                    if not is_public and not public_fast:
                        _kind = info.get("kind") if isinstance(info, dict) else None
                        if _kind == "text":
                            await _wait_activity(stats, FAST_GAP,
                                                 "⏳ Agli file")  # v160
                        elif dest_chat == owner_id:
                            print(f"[WAIT] Private gap {int(PRIVATE_GAP)}s before next file", flush=True)
                            _left = int(PRIVATE_GAP)
                            while _left > 0:
                                if cancel_event.is_set():
                                    break
                                _set_activity(stats,
                                              f"⏳ Agli file {_left}s me")
                                if prog_msg is not None:
                                    await safe_edit(prog_msg, f"⏳ Next file in {_left}s")
                                await asyncio.sleep(1)
                                _left -= 1
                        else:
                            gap = (FAST_GAP if (
                                isinstance(info, dict) and info.get("delivered_fast")
                            ) else SLOW_GAP) + _gap_extra(owner_id)  # v143
                            await _wait_activity(stats, gap,
                                                 "⏳ Agli file")  # v160
                    else:
                        # v140: public direct copy ke baad sirf
                        # PUBLIC_GAP (0.5s), pehle 2s lagta tha.
                        if isinstance(info, dict) and info.get("delivered_fast"):
                            gap = (PUBLIC_GAP if public_fast else FAST_GAP) + _gap_extra(owner_id)
                            _gap_ok(owner_id)  # v143
                        else:
                            gap = SLOW_GAP + _gap_extra(owner_id)
                        await _wait_activity(stats, gap,
                                             "⏳ Agli file")  # v160
            i += len(chunk)
        # v174 ORDER FIX: aakhir me fail files dobara ghusa kar
        # numberwise order NAHI bigadenge. Har fail file apni jagah
        # par limited retry ho chuki hai. Reh gayi IDs completion
        # report + failed list me milengi; user chahe to Failed
        # Retry button khud dabakar alag se chala sakta hai.
        if stats.failed_ids and not cancel_event.is_set():
            _failed174 = sorted({int(x) for x in stats.failed_ids})
            _set_activity(
                stats,
                f"❌ {len(_failed174)} file reh gayi: "
                + ", ".join(str(x) for x in _failed174[:10])
                + ("..." if len(_failed174) > 10 else ""))
            await _update_batch_status(status_msg, stats, force=True)
    except asyncio.CancelledError:
        # v146: /cancel ne task turant roka (badi file ke beech me bhi).
        # Progress pehle se save hai, resume wahi se hoga.
        cancel_event.set()
        print(f"[BATCH] cancel se turant ruka (owner {owner_id})", flush=True)
    finally:
        if BATCH_TASKS.get(owner_id) is asyncio.current_task():
            BATCH_TASKS.pop(owner_id, None)  # v146
        # v51: sirf apna hi cancel handle hatayo — purane batch ka finally
        # naye batch ka handle na uda de (warna naye batch ka /cancel kaam
        # nahi karega).
        if ACTIVE_BATCHES.get(owner_id) is cancel_event:
            ACTIVE_BATCHES.pop(owner_id, None)
        _dedup_flush()  # v139
        _job_flush()  # v192
        _cache_flush()  # v192
        if _hb_task is not None:  # v172
            _hb_task.cancel()  # v153 heartbeat band
        # Background prefetch tasks roko + temp files saaf karo
        try:
            _pend_cancel193()
        except Exception:
            pass
        for h in locals().get("holders", []) or []:
            _cleanup_prepared(h)
        # Aakhri progress message saaf karo (pinned status rehne do)
        if 'prog_msg' in locals() and prog_msg:
            try:
                await prog_msg.delete()
            except Exception:
                pass

    async with stats.lock:
        ok, fail, done = stats.ok, stats.fail, stats.done
    if free_charged and fail:
        # v172: fail hue messages ka free quota wapas (cancel par bache
        # hue resume se jayenge, isliye unka quota wapas nahi)
        _free_refund(owner_id, min(fail, free_charged))
    if cancel_event.is_set() and (done < total):
        # Ruka hua batch: resume entry rakho, backup ek baar upload karo,
        # aur RESUME BUTTON wala message bhejo (pinned status par button
        # safe_edit se nahi lagta, isliye alag message hai).
        _entry = _batch_get_progress(owner_id)
        _last = _entry.get("last_done_id") if _entry else None
        if not isinstance(_last, int):
            _last = (start_id + done - 1) if done > 0 else (start_id - 1)
            _batch_save_progress(owner_id, src_chat, start_id, end_id, _last, public_fast)
        _next = _last + 1
        # v173: user ne khud roka hai — restart par auto-resume NAHI hoga,
        # sirf Resume button se chalega.
        _batch_save_progress(owner_id, src_chat, start_id, end_id, _last,
                             public_fast, running=False)
        try:
            await _backup_upload("batch_resume.json", BATCH_RESUME_FILE)
        except Exception:
            pass
        _VERIFY193.pop(owner_id, None)  # v193: ruke batch ka record saaf
        await safe_edit(status_msg, f"🛑 Batch stopped.\nDone: `{done}` / `{total}`\nNext: `{_next}` se resume hoga.")
        try:
            await client.send_message(
                owner_id,
                f"🛑 **Batch ruk gaya hai.**\n"
                f"Done: `{done}` / `{total}` (Success: `{ok}` | Failed: `{fail}`)\n"
                f"**Resume `{_next}` se `{end_id}` tak hoga** — pehli file se nahi, wahi se jahan ruka tha.\n\n"
                "Resume karne ke liye neeche wala button dabao, ya `/resume` likho.",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("▶️ Resume Batch", callback_data="resume_batch")
                ]]),
            )
        except Exception as e:
            print(f"[RESUME] button message fail: {e}", flush=True)
    else:
        _batch_clear_progress(owner_id)
        try:
            await _backup_upload("batch_resume.json", BATCH_RESUME_FILE)
        except Exception:
            pass
        stats.skipped = _skipped_n  # v173
        stats.skip_empty = _skip_empty_n181  # v181
        stats.skip_duplicate = _skip_dup_n181  # v181
        stats.skip_other = max(0, _skipped_n - _skip_empty_n181
                               - _skip_dup_n181)  # v181: folder-filter wagera
        _done_text = _completion_text(stats)  # v173: poori report + total time
        _done_text += await _verify_finish(client, owner_id)  # v193
        if _pinned_n:
            _done_text += f"\n📌 Pinned copy hue: `{_pinned_n}`"
        _done_rows = [[InlineKeyboardButton("🚀 Naya Copy Shuru Karo",
                                            callback_data="home_start_batch")]]
        if fail:
            _done_rows.insert(0, [InlineKeyboardButton(
                "🔁 Failed Retry Karo", callback_data="ctrl_failed_retry")])
        await safe_edit(status_msg, _done_text,
                        reply_markup=InlineKeyboardMarkup(_done_rows))  # v173
    await _send_failed_list(client, owner_id, stats.failed_ids, src_chat,
                            retry_ctx={"kind": "batch",  # v173
                                       "dest_override": dest_override,
                                       "public_fast": public_fast,
                                       "only_topic": only_topic})  # v142/v173




# --- v48 CLONE: private group ke folders (topics) ko naye private group me copy ---
# User ne manga: har baar bot me group link do, naya group PRIVATE ho, aur
# jo kuch source me hai sab nikalna hai (media + text, sab folders).
# Design (Pyrogram 2.0.106 source se verify kiya hua):
# - Group create BOT se nahi hota, sirf user account (userbot, /login session)
#   se hota hai -> naye group ka owner wahi account hoga jisne /clone chalaya.
# - Topics ki list BOT se nahi milti (BOT_METHOD_INVALID), userbot se milti hai
#   (channels.GetForumTopics, ForumTopic.id = topic id, .title = folder naam).
# - Topic ke messages ki pehchan: Message.reply_to_top_message_id (None/1 = General).
# - Copy download+upload se hoti hai (private source par file_id fast path nahi
#   chalta) -> files same (naam/caption/order same), par message ID/time naye.
# - Naya group forum + private banega (CreateChannel megagroup=True, forum=True,
#   koi username set nahi -> private). Topics userbot se banenge
#   (messages.CreateForumTopic, user account ko ye allowed hai).
CLONE_STATES = {}  # uid -> {"step": "WAITING_LINK"}
EXPORT_STATES = {}  # v151: uid -> True (/export ke baad link ka intezaar)
CLONE_ACTIVE = {}  # uid -> asyncio.Event (cancel flag, /cancel se set hota hai)
CLONE_SKIP = {}  # v136: uid -> set(topic_key) — user ne jin folders ko skip kiya
CLONE_CUR_FOLDER = {}  # v136: uid -> (topic_key, folder_name) — abhi chal raha folder


def _clone_parse_link(text):
    """Clone ke liye group link parse karo. Message ID zaroori nahi — poora
    group chahiye, isliye sirf chat pehchano. Returns chat_id (int/str) ya None."""
    import re as _re
    # Invite link (https://t.me/+xxxx ya joinchat) — username regex isko
    # pakad nahi pata tha, isliye /organize par "Invalid link" aata tha
    # (screenshot 2026-10-29). Poora link hi wapas do, get_chat/join_chat
    # wahi handle karega (_get_chat_maybe_invite dekho).
    if text and ("t.me/+" in text or "joinchat" in text):
        return text.strip()
    m = _re.search(r"t\.me/c/(\d+)", text or "")
    if m:
        return int(f"-100{m.group(1)}")
    m = _re.search(r"t\.me/([a-zA-Z0-9_]+)", text or "")
    if m:
        return m.group(1)
    m = _re.search(r"^@([a-zA-Z0-9_]+)$", (text or "").strip())
    if m:
        return m.group(1)
    return None


def _clone_topic_key(msg):
    """Message kis folder (topic) ka hai, warna General (1).
    v132 FIX (Kurigram): forum topic ki asli pehchan message_thread_id
    hai. Topic ke fresh posts (jo kisi message ke reply nahi hain) me
    reply_to_top_message_id khaali reh sakta hai — sirf wahi dekhne se
    wo posts galti se General (1) me gir jate the aur folders ka
    same-to-same copy bigad jata tha. Ab pehle message_thread_id,
    phir purana reply_to_top_message_id, warna General."""
    key = (getattr(msg, "message_thread_id", None)
           or getattr(msg, "reply_to_top_message_id", None))
    return key if key else 1


async def _clone_list_topics(userbot, src_chat):
    """Source ke saare forum topics lao, pagination ke saath.
    Returns [(topic_id, title), ...] ya None (forum nahi hai / access nahi)."""
    from pyrogram import raw
    peer = await userbot.resolve_peer(src_chat)
    topics = []
    offset_date, offset_id, offset_topic = 0, 0, 0
    for _page in range(10):  # max 1000 topics, usse zyada ka group rare hai
        res = await userbot.invoke(raw.functions.messages.GetForumTopics(
            peer=peer, offset_date=offset_date, offset_id=offset_id,
            offset_topic=offset_topic, limit=100))
        batch = []
        for t in res.topics:
            if type(t).__name__ == "ForumTopicDeleted":
                continue
            _tid = getattr(t, "id", None)
            _ttitle = getattr(t, "title", None)
            if _tid is None or not _ttitle:
                continue
            batch.append((_tid, _ttitle))
        if not batch:
            break
        topics.extend(batch)
        if len(batch) < 100:
            break
        last = res.topics[-1]
        offset_date = getattr(last, "date", offset_date)
        offset_id = getattr(last, "top_message", offset_id)
        offset_topic = getattr(last, "id", offset_topic)
    return topics


async def _clone_create_group(userbot, title, about="Cloned by VILLAN bot"):
    """Naya PRIVATE forum group banao (user account se). Returns dest_chat_id ya None."""
    from pyrogram import raw
    title = (title or "Clone")[:120]
    upd = await userbot.invoke(raw.functions.channels.CreateChannel(
        title=title, about=about, megagroup=True, forum=True))
    for ch in getattr(upd, "chats", []) or []:
        cid = getattr(ch, "id", None)
        if cid:
            return int(f"-100{cid}")
    return None


async def _clone_create_topic(userbot, dest_chat_id, title):
    """Naye group me ek folder (topic) banao. Returns dest topic_id ya None.
    Pehle CreateForumTopic ke result se id nikalo, na mile to list se dhoondho."""
    from pyrogram import raw
    import random as _rand
    peer = await userbot.resolve_peer(dest_chat_id)
    title = (title or "Folder")[:100]
    try:
        upd = await userbot.invoke(raw.functions.messages.CreateForumTopic(
            peer=peer, title=title,
            random_id=_rand.randint(1, 2**63 - 1)))
        _candidates = []
        for _u in (getattr(upd, "updates", []) or []):
            _candidates.append(getattr(_u, "message", _u))
        for _m in (getattr(upd, "messages", []) or []):
            _candidates.append(_m)
        for msg in _candidates:
            act = getattr(msg, "action", None)
            if act and type(act).__name__ == "MessageActionForumTopicCreated":
                return msg.id
    except Exception as e:
        print(f"[CLONE] topic create fail '{title}': {e}", flush=True)
    # Fallback: list me se title se dhoondho
    try:
        for tid, ttitle in await _clone_list_topics(userbot, dest_chat_id):
            if ttitle == title:
                return tid
    except Exception:
        pass
    return None


async def _clone_send_text(userbot, dest_peer, topic_id, text):
    """Text message ko dest topic me bhejo (raw, top_msg_id ke saath)."""
    from pyrogram import raw
    import random as _rand
    if not text:
        return False
    text = _clip_text(text)  # v172: 4096 limit
    try:
        # v167: clone ka text bhi sara bold (premium look)
        _tu16 = len(text.encode("utf-16-le")) // 2
        _res = await userbot.invoke(raw.functions.messages.SendMessage(
            peer=dest_peer, message=text,
            entities=[raw.types.MessageEntityBold(offset=0, length=_tu16)],
            random_id=_rand.randint(1, 2**63 - 1), reply_to=(raw.types.InputReplyToMessage(reply_to_msg_id=int(topic_id), top_msg_id=int(topic_id)) if topic_id else None)))
        # v95: id wapas do (pin copy ke liye); na mile to pehle jaisa True.
        _mid = _updates_msg_id(_res)
        return _mid if _mid else True
    except Exception as e:
        print(f"[CLONE] text send fail: {e}", flush=True)
        return False


# --- v55 CREATE: naya private forum group + apne topics (folders) banao ---
# User ne manga: /create do -> pehle GROUP NAME poochho -> wo dene ke baad
# TOPICS NAME poochho -> phir un saare topics naam se folders bana de.
# Design (v48 /clone ke hi verified tareeke par, naya code nahi):
# - Group create BOT se nahi hota, sirf user account (userbot, /login session)
#   se hota hai -> naye group ka owner wahi account hoga jisne /create chalaya.
# - Topics userbot se banenge (messages.CreateForumTopic, _clone_create_topic
#   reuse) — bot se topic banane par BOT_METHOD_INVALID aata hai.
# - Topics ek hi message me bhejne hain: har naam ek nayi line par, ya comma
#   se alag karke. Jaise:
#       Maths
#       Physics
#       Chemistry
#   ya: Maths, Physics, Chemistry
#   Isi ko user ne "ek sath share karna" kaha hai — file names bhi aise hi
#   bheje ja sakte hain, har file naam ek folder ban jayega.
# - Group name 1-120 chars, topic naam 1-100 chars (Telegram limit, clone
#   code bhi yahi truncate karta hai). Khali naam, duplicate naam (same
#   naam dobara, case ignore karke) aur 50 se zyada topics nahi liye
#   jayenge — 50 se zyada bheje to pehle 50 banenge, baaki ki list
#   final message me bata di jayegi (FloodWait se bachne ke liye).
# - Har topic banane ke baad 1 sec ka gap hai, taaki ek sath bahut saare
#   topic banane par FloodWait na lage. Koi topic fail ho to poora group
#   rukega nahi — wo naam failed list me jayega, baaki banenge.
CREATE_STATES = {}  # uid -> {"step": "WAITING_GROUP_NAME"/"WAITING_TOPICS", "group_name": str}
CREATE_MAX_TOPICS = 50


def _create_parse_topics(text):
    """Topics wale message ko naam ki list me todo.
    Line + comma dono se split, khali hatao, order same rakho,
    duplicate (case-insensitive) sirf pehli baar rakho, 100 chars tak.
    Returns list[str] (khali ho sakta hai)."""
    names = []
    seen = set()
    for part in (text or "").replace(",", "\n").splitlines():
        name = part.strip()
        if not name:
            continue
        name = name[:100]
        key = name.lower()
        if key in seen:
            continue
        seen.add(key)
        names.append(name)
    return names


async def run_create(client, uid, group_name, topics, status_msg):
    """Naya private group + topics banao, invite link ke saath report karo."""
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — naya group tumhare "
                            "account se banega, isliye login session zaroori hai.")
        return
    try:
        dest_id = await _clone_create_group(userbot, group_name, about="Created by VILLAN bot")
    except Exception as e:
        await message_reply(status_msg, f"❌ Naya group nahi ban paya: {e}\n"
                            "Check karo ki tumhara account group bana sakta hai, "
                            "phir dobara `/create` karo.")
        return
    if not dest_id:
        await message_reply(status_msg, "❌ Naya group nahi ban paya (koi id nahi mili). "
                            "Dobara `/create` karo.")
        return
    created, failed = [], []
    for ttitle in topics:
        try:
            new_tid = await _clone_create_topic(userbot, dest_id, ttitle)
        except Exception as e:
            print(f"[CREATE] folder fail '{ttitle}': {e}", flush=True)
            new_tid = None
        if new_tid:
            created.append(ttitle)
        else:
            failed.append(ttitle)
        await asyncio.sleep(1)
    invite = None
    try:
        from pyrogram import raw as _raw
        dest_peer = await userbot.resolve_peer(dest_id)
        inv = await userbot.invoke(_raw.functions.messages.ExportChatInvite(
            peer=dest_peer))
        invite = getattr(inv, "link", None)
    except Exception as e:
        print(f"[CREATE] invite link fail: {e}", flush=True)
    done_text = ("✅ **Create complete!**\n"
                 f"📦 Naya group: `{group_name}`\n"
                 f"📂 Folders ban gaye: `{len(created)}`")
    if created:
        done_text += "\n" + "\n".join(f"• {c}" for c in created)
    if failed:
        done_text += f"\n❌ Fail hue: `{len(failed)}`\n" + "\n".join(f"• {f}" for f in failed)
    if len(topics) > CREATE_MAX_TOPICS:
        done_text += (f"\n⚠️ Sirf pehle `{CREATE_MAX_TOPICS}` topics banaye hain "
                      "(limit). Baaki ke liye dobara `/create` karo.")
    if invite:
        done_text += f"\n🔗 Invite: {invite}"
    done_text += ("\n\nℹ️ Naya group tumhare account se bana hai, tum uske owner ho. "
                  "Baad me bot se is group me files bhejni hon to bot ko group me "
                  "add karna padega, warna sirf tumhara account hi folders me bhej payega.")
    await finish_status(status_msg, done_text)



# --- v60 MKCHANNELS + SENDALL: 10 username se PUBLIC channel banao, phir
# ek message sab channels me bhejo ---
# User ne manga (2026-10-29):
# - "bot me aisa function add karna hai jo mere liye PUBLIC CHANNELS banaye,
#    main bas 10 username de du, wo mere liye channel create kar de"
# - "jo video / text / image forward karne bolu, usme wo bhej bhi de SABME"
# Design (verified /create pattern par, naya tareeka nahi):
# - Channel BOT se nahi banta, sirf /login wale user account (userbot) se
#   banta hai, jaise /create me group banta hai. Isliye /mkchannels ke
#   liye bhi /login zaroori hai, aur naye channels ke owner wahi account
#   hoga jisne /mkchannels chalaya.
# - Public channel = channels.CreateChannel(broadcast=True, megagroup=False)
#   + channels.UpdateUsername (username set karne par hi channel public
#   hota hai). Username 5-32 chars, pehla char letter, sirf a-z/0-9/_.
# - Ek run me MAX 10 username (user ne 10 bola hai). Zyada bheje to
#   pehle 10 banenge, baaki ki list final message me bata di jayegi.
# - v63: Channel ka title = USER NE DIYA HUA EK HI NAAM hota hai
#   (jaise "Dholu Bholu Kids"), username alag-alag hote hain.
#   User ne pehle poochha tha (2026-10-29): 10 channel ek hi naam se
#   banenge, sirf username alag hoga. Isliye /mkchannels ab do-step
#   hai — pehle naam, phir 10 username. Purane v60-v62 design me title
#   username hi hota tha, jo 10 alag naam bana deta — wo galat tha.
#   Username taken/invalid ho to wo
#   channel banake chhoda nahi jata — banaya hua channel delete karke
#   us username ko failed list me dala jata hai, taaki orphan private
#   channel na bachen.
# - Har channel ke beech 2 MIN (120 sec) ka gap hai (v61, user ne bola:
#   ek channel banao, 2 min timer, phir second, aise hi). Channel create
#   + username set heavy call hai, FloodWait se bachne ke liye. FloodWait
#   aaye to baaki username ruk jayenge aur report me bata diye jayenge.
#   Gap ke beech /cancel bhi kaam karta hai.
# - Channels ki list per-user channels.json me save hoti hai (backup
#   channel me bhi jati hai, taaki redeploy par na ude).
# - /sendall: kisi message par reply karke /sendall likho, YA /sendall
#   likh ke agla message (text / photo / video / document / animation /
#   audio) bhejo. Wo message userbot se sab channels me COPY hoga
#   (pehle copy_message, fail ho to forward_messages fallback — user ne
#   "forward karne" bola hai, isliye forward fallback rakha hai).
#   Bot khud channels me post nahi karta (bot un channels ka admin nahi
#   hai) — userbot creator hai, isliye wahi bhejta hai. Har channel ke
#   beech 2 sec ka gap hai.
MKCHANNELS_STATES = {}  # uid -> {"step": "WAITING_NAME"/"WAITING_DP"/"WAITING_BIO"/"WAITING_USERNAMES", "title": str, "bio": str, "dp_path": str|None}
# v79: DEFAULT DP AUR DEFAULT BIO DONO HATA DIYE GAYE — user ne bola
# pehle jaise laga deta tha waise karo. Ab jo DP/bio user dega, wahi
# lagegi; skip par koi default nahi lagega (DP skip = letter avatar,
# bio skip = khaali about).




SENDALL_STATES = {}  # uid -> True (agla message source hoga)
MKCHANNELS_MAX = 10
# v61: user ne bola — ek channel banao, phir 2 MIN ka timer, phir second,
# aise hi saare. 5 sec ka gap channel create jaisi heavy call ke liye
# bahut kam tha, isliye 120 sec kar diya hai. 10 channel = 9 gap =
# ~18 min + create time. Gap ke beech /cancel bhi kaam kare, isliye
# gap ko event.wait() se toda gaya hai (neeche run_mkchannels me).
MKCHANNELS_GAP = 120
MKCHANNELS_ACTIVE = {}  # uid -> asyncio.Event (cancel flag)
SENDALL_GAP = 2


def _channels_load(uid):
    data = _load_json(CHANNELS_FILE, {})
    lst = data.get(str(uid), [])
    return lst if isinstance(lst, list) else []


def _channels_save(uid, lst):
    data = _load_json(CHANNELS_FILE, {})
    data[str(uid)] = lst
    _save_json(CHANNELS_FILE, data)


def _mk_parse_usernames(text):
    """Username wale message ko list me todo: line + comma dono se split,
    @ hatao, lower karo, order same rakho, duplicate sirf pehli baar.
    Sirf format-valid (5-32, pehla letter, a-z/0-9/_) rakho, baaki
    invalid list me alag se caller ko batane ke liye return nahi karte —
    yahan sirf valid return hote hain, invalid ko caller dobara parse
    karke ginta hai (isliye _mk_split_raw bhi hai)."""
    names = []
    seen = set()
    for part in (text or "").replace(",", "\n").splitlines():
        name = part.strip().lstrip("@").strip().lower()
        if not name or name in seen:
            continue
        seen.add(name)
        if re.fullmatch(r"[a-z][a-z0-9_]{4,31}", name):
            names.append(name)
    return names


def _mk_split_raw(text):
    raw = []
    for part in (text or "").replace(",", "\n").splitlines():
        name = part.strip().lstrip("@").strip().lower()
        if name:
            raw.append(name)
    return raw


async def _mk_create_public_channel(userbot, username, title=None, bio=None):
    """Ek PUBLIC channel banao + username set karo.
    Title = user ka diya hua common naam (v63), na diya ho to username.
    Bio = user ka diya hua bio (v64), na diya ho to default bio.
    Telegram about max ~255 chars hai, isliye bio ko 255 par kaato.
    v83: v64 wala seedha flow wapas — sirf create + username, koi bot
    admin isme nahi. Bot admin DP lagne ke BAAD loop me alag se hoga,
    taaki DP creation ke turant baad, pehle jaise, lag sake.
    Returns (chat_id, link) ya (None, error_string)."""
    from pyrogram import raw
    title = (title or username).strip()[:128]
    about = (bio or "").strip()[:255]  # v79: koi default bio nahi
    try:
        upd = await userbot.invoke(raw.functions.channels.CreateChannel(
            title=title, about=about,
            broadcast=True, megagroup=False, forum=False))
    except Exception as e:
        return None, str(e)
    cid = None
    for ch in getattr(upd, "chats", []) or []:
        _id = getattr(ch, "id", None)
        if _id:
            cid = int(f"-100{_id}")
            break
    if not cid:
        return None, "channel id nahi mili"
    try:
        peer = await userbot.resolve_peer(cid)
        await userbot.invoke(raw.functions.channels.UpdateUsername(
            channel=peer, username=username))
    except Exception as e:
        # Username set nahi hua to channel public nahi hua — orphan
        # private channel chhodne se behtar hai use delete kar do.
        try:
            peer = await userbot.resolve_peer(cid)
            await userbot.invoke(raw.functions.channels.DeleteChannel(
                channel=peer))
        except Exception:
            pass
        return None, str(e)
    return cid, f"https://t.me/{username}"


async def run_mkchannels(client, uid, usernames, status_msg, title=None, bio=None, dp_path=None):
    _ev = asyncio.Event()
    MKCHANNELS_ACTIVE[uid] = _ev
    try:
        await _run_mkchannels_inner(client, uid, usernames, status_msg, _ev, title=title, bio=bio, dp_path=dp_path)
    finally:
        MKCHANNELS_ACTIVE.pop(uid, None)
        # DP temp file sirf is run ke liye thi, khatam hone par delete karo.
        if dp_path and os.path.exists(dp_path):
            try:
                os.remove(dp_path)
            except Exception:
                pass



async def _run_mkchannels_inner(client, uid, usernames, status_msg, _ev, title=None, bio=None, dp_path=None):
    # v79: koi default DP nahi — dp_path None ho to koi DP nahi lagegi.
    # Jo photo user ne bheji hai, wahi lagegi, pehle jaise.
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — public channel "
                            "tumhare account se banega, isliye login session zaroori hai.")
        return
    print(f"[MKCHANNELS] run start uid={uid} dp_path={dp_path} exists={os.path.exists(dp_path) if dp_path else False} size={(os.path.getsize(dp_path) if dp_path and os.path.exists(dp_path) else 0)}", flush=True)
    existing = _channels_load(uid)
    by_name = {c.get("username"): c for c in existing if isinstance(c, dict)}
    created, failed = [], []
    bot_admin_failed = []
    dp_failed = []
    bot_id = None
    bot_username = None
    try:
        _me = await client.get_me()
        bot_id = _me.id
        bot_username = getattr(_me, "username", None)
    except Exception:
        bot_id = None
        bot_username = None
    for i, username in enumerate(usernames):
        await _wait_if_paused(uid, _ev)  # v144 /pause
        if _ev.is_set():
            failed.append((username, "cancel kar diya gaya"))
            # Baaki ke username bhi cancel hi samjho, loop se bahar
            for _rest in usernames[i + 1:]:
                failed.append((_rest, "cancel kar diya gaya"))
            break
        try:
            await safe_edit(status_msg, f"📢 **Channel ban raha hai: `{i+1}` / `{len(usernames)}`**\n\n📛 Naam: `{title or username}`\n🔗 Username: `@{username}`\n📢 Ban gaye: `{len(created)}` • Baki: `{len(usernames) - i}`")
        except Exception:
            pass
        try:
            cid, res = await _mk_create_public_channel(userbot, username, title=title, bio=bio)
        except FloodWait as e:
            failed.append((username, f"FloodWait {e.value}s — baaki ruk gaye"))
            print(f"[MKCHANNELS] FloodWait {username}: {e.value}s", flush=True)
            break
        except Exception as e:
            cid, res = None, str(e)
        # v83: DP v64 wala seedha tareeka — create + username ke turant
        # baad, koi verify/fallback/second-pass nahi. DP fail ho to channel
        # delete mat karo, sirf warning report me de do.
        dp_warn = ""
        if cid and dp_path and os.path.exists(dp_path):
            try:
                await userbot.set_chat_photo(cid, photo=dp_path)
                print(f"[MKCHANNELS] DP set ok @{username}", flush=True)
            except Exception as e:
                dp_warn = f" (DP fail: {e})"
                print(f"[MKCHANNELS] DP set fail @{username}: {e}", flush=True)
        if dp_warn:
            dp_failed.append((username, dp_warn))
        # Bot admin DP ke BAAD (v83): pehle DP, phir admin — DP ka rasta
        # admin step se pehle hi poora ho jaye, bilkul v64 jaisa.
        bot_warn = ""
        if cid and bot_id:
            try:
                bot_warn = await _bot_make_admin(userbot, cid, bot_id, bot_username)
            except Exception as _bae:
                bot_warn = f"bot admin fail: {_bae}"
            if bot_warn:
                print(f"[MKCHANNELS] bot admin fail @{username}: {bot_warn}", flush=True)
        if cid:
            if bot_warn:
                bot_admin_failed.append((username, bot_warn))
            entry = {"username": username, "chat_id": cid, "title": (title or username),
                     "link": res, "dp": "yes" if (dp_path and not dp_warn) else ("fail" if dp_warn else "none"),
                     "bot_admin": "fail" if bot_warn else "yes"}
            by_name[username] = entry
            created.append(entry)
            _channels_save(uid, list(by_name.values()))
        else:
            failed.append((username, res))
        if i < len(usernames) - 1:
            # v64 timer: 2 min ka gap download jaisi GREEN progress bar ke
            # saath dikhao, har 10 sec me status update karo (har sec edit
            # karne se Telegram edit flood ho jayega, isliye 10 sec ka gap).
            # Saath me ban gaye / baki ka count bhi dikhao.
            # /cancel aaye to turant ruk jao, poora 120 sec wait mat karo.
            _elapsed = 0
            _cancelled = False
            while _elapsed < int(MKCHANNELS_GAP):
                if _ev.is_set():
                    _cancelled = True
                    break
                _remaining = int(MKCHANNELS_GAP) - _elapsed
                _pct = int(_elapsed / MKCHANNELS_GAP * 100) if MKCHANNELS_GAP else 100
                _bar = _heart_bar(_pct)  # v185: heart ❤️ bar tree block ke andar
                _rm, _rs = divmod(_remaining, 60)
                try:
                    await safe_edit(status_msg, _box_lines("", [
                        "⏳ **Agla channel banne me**",
                        "**timer chal raha hai**",
                        f"**{_bar} {_pct}%**",
                        f"⏱️ **Bacha time: {_rm}:{_rs:02d} / 2:00**",
                        "",
                        f"📢 **Ban gaye: {len(created)}/{len(usernames)}**",
                        f"⏳ **Baki: {len(usernames) - i - 1}**",
                        f"📛 **Naam:** {_rg_name(title or usernames[0])}",
                        f"➡️ **Agla: @{usernames[i+1][:24]}**",
                        "",
                        "❌ **Cancel: /cancel**",
                    ]))
                except Exception:
                    pass
                try:
                    await asyncio.wait_for(_ev.wait(), timeout=10)
                    _cancelled = True
                    break
                except asyncio.TimeoutError:
                    _elapsed += 10
            if not _cancelled:
                try:
                    await safe_edit(status_msg, f"⏳ **Timer khatam, agla channel ban raha hai: `@{usernames[i+1]}`**\n\n📢 Ban gaye: `{len(created)}` / `{len(usernames)}` • Baki: `{len(usernames) - i - 1}`")
                except Exception:
                    pass
    _channels_save(uid, list(by_name.values()))
    done = ("✅ **Mkchannels complete!**\n"
            f"📢 Public channels ban gaye: `{len(created)}`\n"
            f"📛 Sab ka naam: `{title or 'username jaisa'}` (username alag-alag hai)\n"
            f"🖼️ DP: `{'tumhari photo' if dp_path else 'koi DP nahi (letter avatar)'}` • 📝 Bio: `{(bio[:80] if bio else 'koi bio nahi')}`")
    for c in created:
        done += f"\n• {c.get('title', c['username'])} — @{c['username']} — {c['link']}"
    if dp_failed:
        done += f"\n🖼️ DP fail hue: `{len(dp_failed)}` channels"
        for uname, err in dp_failed:
            done += f"\n• @{uname} — {err}"
    if bot_admin_failed:
        done += f"\n🤖 Bot admin fail hue: `{len(bot_admin_failed)}` channels (in par bot se broadcast nahi hoga, login account se hoga)"
        for uname, err in bot_admin_failed:
            done += f"\n• @{uname} — {err}"
    else:
        done += "\n🤖 Bot admin: sab naye channels me bot ko admin + Post Messages bana diya gaya hai"
    if failed:
        done += f"\n❌ Fail hue: `{len(failed)}`"
        for uname, err in failed:
            done += f"\n• @{uname} — {err}"
    done += ("\n\nℹ️ Sab channels ka naam ek hi hai, sirf username alag hai. In channels me bhejne ke liye "
             "`/sendall` use karo (kisi message par reply karke, ya "
             "`/sendall` likh ke agla message bhej ke).")
    await finish_status(status_msg, done)


# --- v65 BOT FALLBACK (sendall / sendallrange) ---
# User ne poochha: bot ko sab channels me admin bana do to kya ho jayega?
# Jawab: haan, par tabhi jab send bot se bhi try ho. v64 tak /sendall sirf
# /login wale account (userbot) se bhejta tha — bot admin hone ka koi
# fayda nahi tha, kyunki bot ko try hi nahi kiya jata tha.
# v65 me order ye hai, har channel par:
#   1. userbot copy_message (pehle jaisa, creator/admin hone par chalega)
#   2. userbot forward_messages fallback
#   3. BOT copy_message (bot admin + Post Messages permission hone par)
#   4. BOT forward_messages fallback
# Bot se bheja hua message channel me bot ke through aayega, content
# wahi rahega. Bot fallback sirf tab kaam karega jab bot dest channel
# me admin hai aur Post Messages ON hai; warna wo bhi fail hoga aur
# report me fail aayega. Login account ka admin hona ab zaroori nahi
# raha, par pehli koshish abhi bhi userbot se hi hogi (pehle wala
# behaviour badla nahi hai, sirf fallback juda hai).

async def _copy_to_channel(client, userbot, dest, src_bot, src_userbot, msg_id, public_source):
    """Ek message ko ek channel me bhejo — FAST copy/forward, download/upload NAHI.
    Public source ho to BOT copy pehle (bot public source padh sakta hai, aur
    dest me bot admin hai to userbot ki zaroorat nahi), phir userbot.
    Private source ho to pehle userbot, phir bot fallback (pehle jaisa).
    Returns (ok, via_bot, sent_msg_id) — v95: pin copy ke liye sent id."""
    senders = []
    if public_source:
        senders = [(client, src_bot, True), (userbot, src_userbot, False)]
    else:
        senders = [(userbot, src_userbot, False), (client, src_bot, True)]
    for sender, src, via_bot in senders:
        if sender is None or src is None:
            continue
        try:
            _sent = await sender.copy_message(dest, src, msg_id)
            return True, via_bot, (getattr(_sent, "id", None) if _sent else None)
        except Exception:
            pass
        try:
            _sent = await sender.forward_messages(dest, src, [msg_id])
            if isinstance(_sent, (list, tuple)):
                _sent = _sent[0] if _sent else None
            return True, via_bot, (getattr(_sent, "id", None) if _sent else None)
        except Exception:
            continue
    return False, False, None


async def run_sendall(client, uid, source_msg, status_msg):
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — channels me "
                            "tumhare account (creator) se bheja jayega.")
        return
    channels = _channels_load(uid)
    if not channels:
        await message_reply(status_msg, "❌ Koi channel saved nahi hai. Pehle "
                            "`/mkchannels` se channels banao, phir `/sendall` karo.")
        return
    # Source message bot-chat me hai; userbot ke liye wo chat bot se hai,
    # isliye from_chat_id = bot ka user id hota hai, user ka nahi.
    bot_id = None
    try:
        me = await client.get_me()
        bot_id = me.id
    except Exception:
        bot_id = None
    from_chat = bot_id if bot_id else source_msg.chat.id
    if not (source_msg.text or source_msg.caption or source_msg.photo
            or source_msg.video or source_msg.document or source_msg.animation
            or source_msg.audio or source_msg.sticker):
        await message_reply(status_msg, "❌ Is message me bhejne layak content "
                            "nahi hai (text / photo / video / document chahiye).")
        return
    sent, failed = [], []
    bot_via = 0
    # v95 PIN-COPY: agar user ne source channel se forward karke bheja hai
    # to usi original message ka pin check karo (bot-chat message ka pin
    # nahi — forward_from_chat / forward_from_message_id dekho).
    _pin_src_chat = None
    _pin_src_id = None
    _fwd_chat = getattr(source_msg, "forward_from_chat", None)
    if _fwd_chat is not None:
        _pin_src_chat = getattr(_fwd_chat, "id", None)
        _pin_src_id = getattr(source_msg, "forward_from_message_id", None)
    _pinned_ids = set()
    if _pin_src_chat and _pin_src_id:
        _pinned_ids = await _get_pinned_ids(userbot, _pin_src_chat)
    _should_pin = bool(_pin_src_id and _pin_src_id in _pinned_ids)
    _pinned_n = 0
    for ch in channels:
        await _wait_if_paused(uid)  # v144 /pause
        dest = ch.get("chat_id")
        uname = ch.get("username", "?")
        if not dest:
            failed.append((uname, "chat_id nahi hai"))
            continue
        # v72 FAST: source bot-chat me hai, isliye bot copy pehle (public fast
        # tareeka), fail ho to userbot. Download/upload kabhi nahi hota.
        ok, via_bot, _sent_id = await _copy_to_channel(
            client, userbot, dest, source_msg.chat.id, from_chat,
            source_msg.id, public_source=True)
        if ok:
            sent.append(uname)
            if via_bot:
                bot_via += 1
            if _should_pin and _sent_id:
                if await _pin_delivered(userbot, client, dest, _sent_id):
                    _pinned_n += 1
        else:
            failed.append((uname, "copy/forward fail (bot + userbot dono fail)"))
        await asyncio.sleep(SENDALL_GAP)
    done = ("✅ 𝐒𝐞𝐧𝐝𝐚𝐥𝐥 𝐜𝐨𝐦𝐩𝐥𝐞𝐭𝐞!\n"
            f"📢 Bhej diya: `{len(sent)}` / `{len(channels)}` channels me")
    if bot_via:
        done += f"\n🤖 Bot se bheje: `{bot_via}` channels (login account fail hua, bot admin se kaam hua)"
    if _pinned_n:
        done += f"\n📌 Pinned copy hue: `{_pinned_n}` channels me"
    if sent:
        done += "\n" + "\n".join(f"• @{u}" for u in sent)
    if failed:
        done += f"\n❌ Fail hue: `{len(failed)}`"
        for uname, err in failed:
            done += f"\n• @{uname} — {err}"
    await finish_status(status_msg, done)



# --- v62 ADDCHANNEL + SENDALLRANGE ---
# User ne manga (2026-10-29):
# - "channels ADD karne ka option add kardo" — pehle se bane hue channel
#   bhi broadcast list me judne chahiye, sirf /mkchannels se bane hue nahi.
# - "ek baar me sab par 50 MESSAGE (audio / video / text) bhej saku"
#   — ek message ka /sendall kaafi nahi, range ka batch chahiye (koi limit nahi).
# Design:
# - /addchannel: channel ka link (@username / t.me/username / t.me/c/id /
#   -100... id) bhejo, userbot se channel verify karo, channels.json me
#   save karo (source="added", mkchannels wale source="created" hote
#   hain — list me dono dikhte hain, /sendall dono par kaam karta hai).
#   Admin check best-effort hai: login account channel ka creator/admin
#   na ho to bhi add kar diya jayega, par warning di jayegi — kyunki
#   user admin baad me bhi bana sakta hai, sendall ke time par fail
#   hoga to report me aa jayega. Add karte time channel ka title,
#   username aur chat_id save hote hain, duplicate chat_id dobara nahi
#   judta (purani entry update ho jati hai).
# - /sendallrange: /public jaisa do-step flow — pehli message ka link,
#   phir aakhri message ka link. Range par koi limit nahi hai (v72 me 50 hataya gaya)
#   hai), zyada ho to pehle 50 hi jayenge, baaki ke liye dobara chalao.
#   Source public ya private channel/group ho sakta hai (userbot ko
#   uska access hona chahiye, jaise /batch me hota hai). Messages
#   oldest-first order me, har message ko har saved channel me COPY
#   kiya jata hai (copy fail ho to forward fallback), har send ke
#   beech SENDALL_GAP (2 sec) hai. Time estimate: messages * channels
#   * 2 sec — jaise jitne message * jitne channel = 500 send = ~17 min.
#   Empty/service message skip hote hain, report me bataye jayenge.
#   Cancel: SENDALLRANGE_ACTIVE event, /cancel se loop ruk jayega.
ADDCHANNEL_STATES = {}  # uid -> {"step": "WAITING_LINK"}
SENDALLRANGE_STATES = {}  # uid -> {"step": "WAITING_FIRST"/"WAITING_LAST", "chat_id", "start_id"}
SENDALLRANGE_ACTIVE = {}  # uid -> asyncio.Event (cancel flag)
# v72: SENDALLRANGE par koi limit nahi hai (pehle 50 tha, user ne hataya hai).
# Bada range = zyada time (har send ke beech 2 sec ka gap ab bhi hai, flood se bachne ke liye).


def _add_parse_channels(text):
    """Channel input ko alag-alag part me todo: line + comma dono se.
    Har part ho sakta hai: t.me link, @username, plain username,
    t.me/c/id, ya -100... id. Returns list[str] (raw parts, order same)."""
    parts = []
    for part in (text or "").replace(",", "\n").splitlines():
        part = part.strip()
        if part:
            parts.append(part)
    return parts


def _add_resolve_identifier(part):
    """Ek part ko _clone_parse_link jaisi identifier me badlo, ya None."""
    part = (part or "").strip()
    if not part:
        return None
    if part.lstrip("-").isdigit():
        return int(part)
    ident = _clone_parse_link(part)
    if ident is not None:
        return ident
    if re.fullmatch(r"[a-zA-Z0-9_]{4,32}", part.lstrip("@")):
        return part.lstrip("@")
    return None


async def run_addchannels(client, uid, parts, status_msg):
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — channel verify "
                            "tumhare account se hoga, isliye login zaroori hai.")
        return
    existing = _channels_load(uid)
    by_id = {c.get("chat_id"): c for c in existing if isinstance(c, dict) and c.get("chat_id")}
    added, failed = [], []
    for part in parts:
        ident = _add_resolve_identifier(part)
        if ident is None:
            failed.append((part, "link/username samajh nahi aaya"))
            continue
        try:
            chat = await userbot.get_chat(ident)
        except Exception as e:
            failed.append((part, str(e)))
            continue
        chat_id = chat.id
        username = getattr(chat, "username", None)
        title = getattr(chat, "title", None) or (f"@{username}" if username else str(chat_id))
        link = f"https://t.me/{username}" if username else ""
        # Admin check (best-effort, add ko rokta nahi)
        warn = ""
        try:
            me = await userbot.get_me()
            member = await userbot.get_chat_member(chat_id, me.id)
            if str(member.status) not in ("creator", "administrator", "ChatMemberStatus.OWNER", "ChatMemberStatus.ADMINISTRATOR"):
                warn = " (warning: login account is channel ka admin nahi hai — sendall se pehle admin banao, warna send fail hoga)"
        except Exception:
            warn = " (warning: admin status check nahi ho paya)"
        entry = {"username": username, "chat_id": chat_id, "title": title,
                 "link": link, "source": "added"}
        by_id[chat_id] = entry
        added.append((entry, warn))
    _channels_save(uid, list(by_id.values()))
    done = ("✅ **Addchannel complete!**\n"
            f"📢 Channel add hue: `{len(added)}`")
    for entry, warn in added:
        done += f"\n• {entry['title']} — {entry['link'] or entry['chat_id']}{warn}"
    if failed:
        done += f"\n❌ Fail hue: `{len(failed)}`"
        for part, err in failed:
            done += f"\n• {part} — {err}"
    done += ("\n\nAb in par bhi `/sendall` (1 message) ya `/sendallrange` "
             "(koi limit nahi) kaam karega. List dekhne ke liye `/mychannels`.")
    await finish_status(status_msg, done)


async def run_sendallrange(client, uid, src_chat, start_id, end_id, status_msg):
    _ev = asyncio.Event()
    SENDALLRANGE_ACTIVE[uid] = _ev
    try:
        await _run_sendallrange_inner(client, uid, src_chat, start_id, end_id, status_msg, _ev)
    finally:
        SENDALLRANGE_ACTIVE.pop(uid, None)


async def _run_sendallrange_inner(client, uid, src_chat, start_id, end_id, status_msg, _ev):
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — source messages "
                            "tumhare account se padhe jayenge.")
        return
    channels = _channels_load(uid)
    if not channels:
        await message_reply(status_msg, "❌ Koi channel saved nahi hai. Pehle "
                            "`/mkchannels` ya `/addchannel` se channels jodo.")
        return
    # v172: range cap + chunk-chunk fetch (poori list memory me nahi)
    if end_id - start_id + 1 > 10000:
        await message_reply(status_msg, "❌ Range bahut bada hai — ek baar me max `10000` IDs rakho.")
        return
    ids = range(start_id, end_id + 1)
    msgs = {}
    try:
        for _cs in range(start_id, end_id + 1, FETCH_CHUNK):
            if _ev.is_set():
                break
            chunk = await _fetch_chunk(
                userbot, src_chat,
                list(range(_cs, min(_cs + FETCH_CHUNK, end_id + 1))))
            if isinstance(chunk, dict):
                msgs.update(chunk)
    except Exception as e:
        print(f"[SENDALLRANGE] chunk fetch fail: {e}", flush=True)
    if not msgs:
        # Fallback: ek-ek karke
        for mid in ids:
            if _ev.is_set():
                break
            try:
                m = await userbot.get_messages(src_chat, mid)
                if m and not m.empty:
                    msgs[mid] = m
            except Exception:
                continue
    ordered = [msgs[mid] for mid in sorted(msgs.keys())]
    usable = [m for m in ordered if (m.text or m.caption or m.photo or m.video
              or m.document or m.animation or m.audio or m.sticker)]
    skipped = len(ordered) - len(usable)
    if not usable:
        await message_reply(status_msg, "❌ Is range me bhejne layak koi message "
                            "nahi mila (empty / deleted / access nahi).")
        return
    # v95 PIN-COPY: source ke pinned IDs ek baar nikalo (public/private dono).
    _pinned_ids = await _get_pinned_ids(userbot, src_chat)
    _pinned_n = 0
    per_channel = {str(c.get("chat_id")): 0 for c in channels if c.get("chat_id")}
    failed_ch = {}
    total_sends = 0
    bot_sends = 0
    cancelled = False
    for m in usable:
        await _wait_if_paused(uid, _ev)  # v144 /pause
        if _ev.is_set():
            cancelled = True
            break
        for ch in channels:
            if _ev.is_set():
                cancelled = True
                break
            dest = ch.get("chat_id")
            if not dest:
                continue
            total_sends += 1
            # v72 FAST: public source (username link) ho to bot copy pehle,
            # private source ho to userbot pehle. Copy/forward = server-side
            # instant, koi download/upload nahi hota.
            _is_public_src = isinstance(src_chat, str)
            ok, via_bot, _sent_id = await _copy_to_channel(
                client, userbot, dest, src_chat, src_chat, m.id,
                public_source=_is_public_src)
            if ok:
                per_channel[str(dest)] = per_channel.get(str(dest), 0) + 1
                if via_bot:
                    bot_sends += 1
                if m.id in _pinned_ids and _sent_id:
                    if await _pin_delivered(userbot, client, dest, _sent_id):
                        _pinned_n += 1
            else:
                failed_ch[str(dest)] = "copy/forward fail (bot + userbot dono fail)"
            await asyncio.sleep(SENDALL_GAP)
    done = ("✅ 𝐒𝐞𝐧𝐝𝐚𝐥𝐥𝐫𝐚𝐧𝐠𝐞 𝐜𝐨𝐦𝐩𝐥𝐞𝐭𝐞!\n"
            f"📝 Messages: `{len(usable)}` (skip hue empty: `{skipped}`)\n"
            f"📢 Channels: `{len(channels)}` • Total send: `{total_sends}`")
    if _pinned_n:
        done += f"\n📌 Pinned copy hue: `{_pinned_n}`"
    if bot_sends:
        done += f"\n🤖 Bot fallback se bheje: `{bot_sends}` sends (login account fail hua, bot admin se kaam hua)"
    if cancelled:
        done += "\n🛑 Cancel kar diya gaya — iske baad ke message nahi bheje gaye."
    for ch in channels:
        dest = str(ch.get("chat_id"))
        sent_n = per_channel.get(dest, 0)
        uname = ch.get("username") or ch.get("title") or dest
        if dest in failed_ch and sent_n == 0:
            done += f"\n• @{uname} — ❌ fail ({failed_ch[dest]})"
        else:
            done += f"\n• @{uname} — ✅ {sent_n}/{len(usable)}"
    await finish_status(status_msg, done)


# --- v56 ORGANIZE: naam samajh ke folder banao, us naam wali saari cheezein
# us folder me COPY karo (DELETE KUCH NAHI) — text, photo, video, pdf, sab.
# User ne manga (2026-10-29):
# - "delete kch nhi krna bss folder name create kr k usme v bhej de
#    wo text ho ya video ya pic"
# - "topic name samaj ayga usi name se folder bna k usmr usname se
#    jitne v pdf text vdo h bhej de systemattically"
# Matlab: ek item ka folder uske naam se samjha jayega, aur usi naam wali
# SAARI items (chahe pdf ho, text ho, video ho, pic ho) ek hi folder me,
# systematically (har folder ke andar oldest-first order me) copy hongi.
# Original message WAHI rahega jahan tha — koi delete, koi move nahi,
# sirf ek extra copy folder me jayegi. Isliye ye safe hai: galat folder
# bhi ban jaye to original khoega nahi, bas ek extra copy galat jagah
# hogi, jo delete karke dobara chalaya ja sakta hai.
# Design (v48 /clone ke hi verified tareeke par):
# - Source group ka link private chat me /organize se diya jata hai
#   (bot ko group me add karne ki zaroorat nahi — bot purani history
#   waise bhi nahi padh sakta, /login wala account hi history padhega,
#   jaise /clone karta hai).
# - Topics userbot se banenge (_clone_create_topic reuse) — bot se topic
#   banane par BOT_METHOD_INVALID aata hai.
# - Agar us naam ka folder (topic) group me pehle se hai to wahi reuse
#   hoga, duplicate folder nahi banega (_clone_list_topics se map).
# - Copy /clone jaisa hi hai: text -> _clone_send_text, media ->
#   download_file + _raw_send_to_topic. Isliye text, photo, video,
#   document (pdf), audio, animation — jo _info_from_msg samajhta hai,
#   wo sab chalega. 2 GB se badi file "too_big" hogi, fail list me jayegi.
# TOPIC NAAM KAISE SAMJHA JAYEGA (_organize_topic_name):
# - File ka naam (extension hata ke), ya caption, ya text ki pehli line
#   li jati hai. "_" aur "-" ko space mana jata hai.
# - "Chapter / Lecture / Part / Unit / Lesson / Notes" jaise shabdon se
#   PEHLE wala hissa hi topic hai. Jaise:
#       "Maths Chapter 1.pdf"      -> "Maths"
#       "Physics Lecture 3.mp4"    -> "Physics"
#       "Hindi Grammar Notes.pdf"  -> "Hindi Grammar"
#       "Class 10 Maths Ch 1.pdf"  -> "Maths" (Class + number aage se hata)
# - Aisa koi shabd na ho to pehla meaningful shabd hi topic hai:
#       "Biology Cell.jpg" -> "Biology", "Chemistry.pdf" -> "Chemistry"
# - Naam me koi subject na mile (jaise sirf "Chapter 1.pdf", "Notes.pdf",
#   "Hello friends...") to "Unsorted" folder me jayega, taaki koi item
#   khoye nahi, aur baad me haath se sahi folder me bheja ja sake.
# - Grouping case-insensitive hai ("maths" aur "Maths" ek hi folder),
#   par folder ka naam pehli baar mile hue naam jaisa hi rakha jayega.
ORGANIZE_STATES = {}  # uid -> {"step": "WAITING_LINK"}
ORGANIZE_ACTIVE = {}  # uid -> asyncio.Event (cancel flag, /cancel se set hota hai)
ORGANIZE_STOP_WORDS = {
    "chapter", "ch", "lecture", "lec", "part", "unit", "lesson", "lessons",
    "notes", "note", "video", "videos", "pdf", "file", "topic", "section",
    "module", "class", "std", "standard",
}
ORGANIZE_GENERIC_FIRST = {
    "chapter", "ch", "lecture", "lec", "part", "unit", "lesson", "notes",
    "note", "hello", "hi", "dear", "friends", "please", "the", "a", "an",
}


def _organize_topic_name(raw_name):
    """Kisi file/caption/text se topic naam samjho. Returns str, kabhi khali nahi."""
    import os as _os, re as _re
    if not raw_name:
        return "Unsorted"
    # Sirf pehli line, extension hatao, _/- ko space banao
    text = str(raw_name).splitlines()[0].strip()
    text = _os.path.splitext(_os.path.basename(text))[0]
    text = _re.sub(r"[_\-]+", " ", text)
    text = _re.sub(r"\s+", " ", text).strip()
    if not text:
        return "Unsorted"
    words = text.split(" ")
    # Aage se "Class 10" / "Std 12" hatao
    if len(words) >= 2 and words[0].lower() in ("class", "std", "standard") and words[1].isdigit():
        words = words[2:]
    if not words:
        return "Unsorted"
    # Stop word se pehle wala hissa hi topic hai (jaise "Hindi Grammar"
    # Notes -> "Hindi Grammar"). Koi stop word na ho to sirf pehla
    # meaningful shabd hi topic hai (jaise "Biology Cell" -> "Biology"),
    # warna har file ka apna alag folder ban jayega.
    topic_words = []
    found_stop = False
    for w in words:
        if w.lower().strip(".,:") in ORGANIZE_STOP_WORDS:
            found_stop = True
            break
        topic_words.append(w)
    if not found_stop:
        topic_words = topic_words[:1]
    else:
        topic_words = topic_words[:3]
    if not topic_words:
        # Pehla shabd hi generic hai, to doosra meaningful shabd dekho;
        # sirf number bacha ho (jaise "Chapter 1") to Unsorted hai.
        rest = [w for w in words
                if w.lower().strip(".,:") not in ORGANIZE_GENERIC_FIRST
                and not w.isdigit()]
        if rest:
            topic_words = [rest[0]]
        else:
            return "Unsorted"
    topic = " ".join(topic_words).strip()
    if not topic or topic.lower() in ORGANIZE_GENERIC_FIRST:
        return "Unsorted"
    # Display: har shabd ka pehla akshar bada, baaki jaisa hai waisa
    topic = " ".join(w[:1].upper() + w[1:] if w else w for w in topic.split(" "))
    return topic[:100]


def _organize_name_for_msg(msg, info):
    """Ek message ke liye topic samajhne wali string nikalo:
    pehle file_name, phir caption, phir text ki pehli line."""
    if info:
        fname = (info.get("file_name") or "").strip()
        if fname and not fname.startswith("media_"):
            return fname
        cap = (info.get("caption") or "").strip()
        if cap:
            return cap
        if info.get("kind") == "text" and info.get("text"):
            return info["text"]
    if getattr(msg, "caption", None):
        return msg.caption
    if getattr(msg, "text", None):
        return msg.text
    return ""


async def _get_chat_maybe_invite(userbot, src):
    """get_chat karo; invite link ho aur get_chat fail ho to ek baar
    join_chat karke dobara try karo (pehle se member ho to join wali
    error ignore karo, dobara get_chat hi chalega)."""
    try:
        return await userbot.get_chat(src)
    except Exception:
        if isinstance(src, str) and ("t.me/+" in src or "joinchat" in src):
            try:
                await userbot.join_chat(src)
            except Exception:
                pass
            return await userbot.get_chat(src)
        raise


async def _folder_direct182(client, userbot, src_chat, dest_chat,
                            dest_peer, m, info, dest_tid, tname, key,
                            status_msg, cancel_event, dead_set,
                            reason_set):
    """v182: organize/arrange/fbatch me download se pehle saare direct
    raste (copy -> file_id cached -> transfer -> raw), clone jaisi hi
    chain. Pehle ye teeno har file seedha download karte the. Saare
    fail hon to wajah console + ek DM note (folder ki pehli file par)
    dikhegi, phir caller download karega. Returns id/True/None."""
    _kind182 = info.get("real_kind") or info.get("kind")
    _fid182 = info.get("dl_file_id") or info.get("file_id")
    _cap182 = ""
    if info.get("caption") and _kind182 not in ("sticker", "video_note"):
        _cap182 = _clip_caption(_bold_text(info["caption"]))
    _thread182 = int(dest_tid) if dest_tid and dest_tid != 1 else None
    _reasons182 = []
    _protected182 = (
        "FORWARDS_RESTRICTED", "FORWARD_RESTRICTED", "CHAT_FORWARDS",
        "RESTRICTED_CONTENT", "CONTENT_RESTRICTED", "PROTECTED_CONTENT",
        "NO_FORWARDS")

    async def _try182(_name182, _factory182, _err182=None):
        if _name182 in dead_set:
            _reasons182.append(f"{_name182}: protected wajah se band hai")
            return None
        for _att182 in range(2):
            if cancel_event is not None and cancel_event.is_set():
                return None
            try:
                _res182 = await _factory182()
            except FloodWait as _fw182:
                if _att182 == 0 and await _flood_sleep(
                        _fw182.value, cancel_event):
                    continue
                _reasons182.append(f"{_name182}: FloodWait {_fw182.value}s")
                return None
            except Exception as _e182:
                _txt182 = f"{type(_e182).__name__}: {_e182}"
                _reasons182.append(f"{_name182}: {_txt182}")
                if any(_t182 in _txt182.upper() for _t182 in _protected182):
                    dead_set.add(_name182)
                return None
            if _res182:
                print(f"[FOLDER] v182 direct ({_name182}) copy • ID {m.id} "
                      f"folder '{tname}'", flush=True)
                return getattr(_res182, "id", None) or _res182
            _why182 = "; ".join(_err182) if _err182 else "khali jawab"
            _reasons182.append(f"{_name182}: {_why182}")
            if any(_t182 in _why182.upper() for _t182 in _protected182):
                dead_set.add(_name182)
            return None
        return None

    async def _route_copy182():
        _copy182 = getattr(m, "copy", None)
        if _copy182 is not None:
            return await _copy182(
                dest_chat, caption=_cap182 or None,
                parse_mode=enums.ParseMode.HTML if _cap182 else None,
                message_thread_id=_thread182)
        return await userbot.copy_message(
            dest_chat, src_chat, m.id, caption=_cap182 or None,
            parse_mode=enums.ParseMode.HTML if _cap182 else None,
            message_thread_id=_thread182)
    _ok182 = await _try182("copy", _route_copy182)
    if _ok182:
        return _ok182
    if not _fid182:
        _reasons182.append("file_id: message me file_id nahi mila")
    else:
        async def _route_cached182():
            return await userbot.send_cached_media(
                dest_chat, _fid182, caption=_cap182,
                parse_mode=enums.ParseMode.HTML if _cap182 else None,
                message_thread_id=_thread182)
        _ok182 = await _try182("file_id", _route_cached182)
        if _ok182:
            return _ok182
        if userbot is not client:
            _terr182 = []
            async def _route_transfer182():
                return await _transfer_fast(
                    client, userbot, dest_chat, None, None,
                    _kind182, _fid182, _cap182, info,
                    dest_thread_id=_thread182, err_out=_terr182)
            _ok182 = await _try182("transfer", _route_transfer182, _terr182)
            if _ok182:
                return _ok182
        _rerr182 = []
        async def _route_raw182():
            return await _raw_send_to_topic(
                userbot, dest_peer, dest_tid, _kind182, file_id=_fid182,
                caption=info.get("caption") or "", info=info,
                err_out=_rerr182)
        _ok182 = await _try182("raw", _route_raw182, _rerr182)
        if _ok182:
            return _ok182
    _full182 = " | ".join(_reasons182)
    print(f"[FOLDER] v182 direct saare raste fail ID {m.id} folder "
          f"'{tname}': {_full182} — download chalega (aakhri rasta)",
          flush=True)
    if key not in reason_set:
        reason_set.add(key)
        _short182 = " | ".join(_r182[:70] for _r182 in _reasons182)
        await message_reply(
            status_msg,
            f"⚠️ **Folder `{tname}` me direct copy nahi hua** "
            f"(pehli file ID `{m.id}`)\n"
            f"Wajah: `{_short182}`\n"
            "Saare direct raste try ho gaye, isliye is folder ki files "
            "ab **download+upload** se jayengi.")
    return None


async def run_organize(client, uid, src_chat, status_msg):
    """Source group ki history padho -> naam se topic samjho -> folder banao
    (ya pehle wala reuse karo) -> har item ki ek COPY us folder me bhejo.
    DELETE KUCH NAHI HOTA — original message jahan tha wahi rahega."""
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — group ki history tumhare "
                            "account se padhi jayegi, isliye login session zaroori hai.")
        return
    cancel_event = asyncio.Event()
    ORGANIZE_ACTIVE[uid] = cancel_event
    try:
        try:
            src = await _get_chat_maybe_invite(userbot, src_chat)
            src_title = getattr(src, "title", None) or str(src_chat)
            # Invite link se aaye to aage ke saare kaam (topics, peer) ke liye
            # numeric id hi use karo, warna resolve_peer invite par fail hoga.
            if getattr(src, "id", None):
                src_chat = src.id
        except Exception as e:
            await message_reply(status_msg, f"❌ Source group nahi khul raha: {e}\n"
                                "Check karo ki tumhara account us group ka member hai.")
            return
        await safe_edit(status_msg, f"🔍 **Organize shuru:** `{src_title}`\nMessages nikal raha hun...")
        # Pehle se maujood folders ka map (title lower -> topic_id)
        try:
            existing = await _clone_list_topics(userbot, src_chat)
            topic_map = {ttitle.lower(): tid for tid, ttitle in (existing or [])}
        except Exception:
            topic_map = {}
        # Saari history ek baar me group karo, topic naam ke hisaab se
        buckets = {}  # topic_key_lower -> {"name": display, "msgs": [msg, ...]}
        try:
            async for msg in userbot.get_chat_history(src_chat):
                if cancel_event.is_set():
                    break
                if not msg or getattr(msg, "empty", False):
                    continue
                info = _info_from_msg(msg, msg.id)
                if info is None:
                    continue
                # Target topic: naam se samjho
                orig_tid = _clone_topic_key(msg)
                tname = _organize_topic_name(_organize_name_for_msg(msg, info))
                # Agar message pehle se kisi topic me hai aur us topic ka naam
                # hi target hai, to copy ki zaroorat nahi (pehle se sahi jagah).
                if orig_tid != 1 and existing:
                    orig_title = dict((tid, t) for tid, t in existing).get(orig_tid)
                    if orig_title and orig_title.lower() == tname.lower():
                        continue
                key = tname.lower()
                buckets.setdefault(key, {"name": tname, "msgs": []})["msgs"].append(msg)
        except Exception as e:
            await message_reply(status_msg, f"❌ History nahi padh paya: {e}")
            return
        total = sum(len(v["msgs"]) for v in buckets.values())
        await safe_edit(status_msg, f"📂 **Topics mile:** `{len(buckets)}`\n"
                        f"Items: `{total}` — folders bana raha hun (copy, delete nahi)...")
        dest_peer = await userbot.resolve_peer(src_chat)
        _dest182 = src_chat  # v182: organize me dest wahi group hai
        _direct_dead182 = set()
        _direct_reason182 = set()
        _pinned_ids = set()
        _pinned_n = 0
        copied = failed = skipped = 0
        _failed_ids = []  # v144
        folder_report = []
        for key in sorted(buckets.keys()):
            if cancel_event.is_set():
                break
            b = buckets[key]
            tname = b["name"]
            # Folder banao ya pehle wala reuse karo
            dest_tid = topic_map.get(key)
            is_new = False
            if not dest_tid:
                try:
                    dest_tid = await _clone_create_topic(userbot, src_chat, tname)
                except Exception as e:
                    print(f"[ORGANIZE] folder fail '{tname}': {e}", flush=True)
                    dest_tid = None
                if dest_tid:
                    topic_map[key] = dest_tid
                    is_new = True
            if not dest_tid:
                failed += len(b["msgs"])
                folder_report.append(f"• {tname}: ❌ folder nahi bana ({len(b['msgs'])} fail)")
                continue
            f_copied = f_failed = 0
            await safe_edit(status_msg, f"📂 **Folder:** `{tname}` ({'naya' if is_new else 'pehle se tha'})\n"
                            f"Copy ho raha hai... (total ab tak: ✅ {copied} | ❌ {failed})")
            for m in reversed(b["msgs"]):  # oldest-first = folder ke andar sahi order
                if cancel_event.is_set():
                    break
                await _wait_if_paused(uid, cancel_event)  # v143 /pause
                if not m.media and not m.text:
                    skipped += 1
                    continue
                info = _info_from_msg(m, m.id)
                if info is None:
                    skipped += 1
                    continue
                if info.get("kind") == "too_big":
                    # v139/v182: 2GB+ par saare server-side direct raste
                    _ok_big = await _folder_direct182(
                        client, userbot, src_chat, _dest182, dest_peer,
                        m, info, dest_tid, tname, key, status_msg,
                        cancel_event, _direct_dead182, _direct_reason182)
                    if _ok_big:
                        copied += 1
                        f_copied += 1
                    else:
                        failed += 1
                        f_failed += 1
                        _failed_ids.append(m.id)  # v144
                    continue
                if info.get("kind") == "text":
                    if await _clone_send_text(userbot, dest_peer, dest_tid, info["text"]):
                        copied += 1
                        f_copied += 1
                    else:
                        failed += 1
                        f_failed += 1
                        _failed_ids.append(m.id)  # v144
                    continue
                # v182: download aakhri rasta hai — pehle direct chain
                _ok182 = await _folder_direct182(
                    client, userbot, src_chat, _dest182, dest_peer,
                    m, info, dest_tid, tname, key, status_msg,
                    cancel_event, _direct_dead182, _direct_reason182)
                if _ok182:
                    copied += 1
                    f_copied += 1
                    await asyncio.sleep(0.3)
                    continue
                fp = await download_file(userbot, info, None, None, uid, client)
                if not fp:
                    failed += 1
                    f_failed += 1
                    _failed_ids.append(m.id)  # v144
                    if info.get("tmpdir"):
                        shutil.rmtree(info["tmpdir"], ignore_errors=True)
                    continue
                ok = await _raw_send_to_topic(
                    userbot, dest_peer, dest_tid, info["kind"], file_path=fp,
                    caption=info.get("caption") or "", info=info)
                if info.get("tmpdir"):
                    shutil.rmtree(info["tmpdir"], ignore_errors=True)
                if ok:
                    copied += 1
                    f_copied += 1
                else:
                    failed += 1
                    f_failed += 1
                    _failed_ids.append(m.id)  # v144
                await asyncio.sleep(2)
            folder_report.append(f"• {tname}: ✅ {f_copied} | ❌ {f_failed}")
            if cancel_event.is_set():
                break
        done_text = ("✅ **Organize complete!**\n"
                     f"📦 Group: `{src_title}`\n"
                     f"📂 Folders: `{len(buckets)}`\n"
                     f"✅ Copied: `{copied}` | ❌ Failed: `{failed}` | ⏭️ Skipped: `{skipped}`\n"
                     "🛡️ **Delete kuch nahi hua** — original messages wahi hain, "
                     "sirf ek extra copy folder me gayi hai.")
        if folder_report:
            done_text += "\n" + "\n".join(folder_report)
        if cancel_event.is_set():
            done_text = "🛑 **Organize stopped.**\n" + done_text
        await finish_status(status_msg, done_text)
        await _send_failed_list(client, uid, _failed_ids, src_chat)  # v144
    finally:
        ORGANIZE_ACTIVE.pop(uid, None)


# --- v57 ARRANGE: source group/channel -> dest group, naam se folder, sequencewise copy ---
# User ne manga (2026-10-29, /organize wale screenshot ke baad):
# - "bot dono group m admin rhega"
# - "bot phle uss group/channel ka link mangega jisme video ho, then wo
#   group link mangega jisme bhejna h folder bna k, then apna process
#   start krega or sequencewise bhej dega"
# - Command: /Arrange (Telegram command lower-case me register hai, isliye
#   /arrange likhna hi kaam karega; /Arrange bhi wahi command hai).
# Flow: /arrange -> SOURCE link poochho -> DEST link poochho -> process.
# Asli kaam /login wala account (userbot) karega, jaise /clone aur
# /organize karte hain — bot akela purani history nahi padh sakta, isliye
# bot ko dono groups me admin rakhna achha hai, par kaafi nahi hai:
# login account ko SOURCE me member aur DEST me admin (topic banane ke
# liye) hona hi chahiye, warna topic creation fail hogi.
# - DEST group forum hona chahiye (Topics ON). Forum nahi hai to pehle
#   ToggleForum try kiya jayega (user account se); na ho to bot ruk
#   jayega aur bolega ki group settings me Topics ON karo, phir dobara
#   /arrange chalao. Aadha kaam (kuch folders ban ke) nahi chhoda jayega.
# - DELETE KUCH NAHI: source group me kuch change nahi hoga, sirf DEST me
#   copy jayegi. /organize ki tarah hi, original safe rahega.
# - SEQUENCEWISE: har folder ke andar oldest-first order me copy hogi
#   (message ID ke hisaab se purani se nayi), taaki Chapter 1, 2, 3 ka
#   order folder ke andar sahi rahe. Folder ka order alphabetical hai
#   (deterministic, check karne me aasan).
# - Topic naam ka rule v56 /organize wala hi hai (_organize_topic_name):
#   "Maths Chapter 1.pdf" -> "Maths", "Physics Lecture 3.mp4" -> "Physics".
# - Invite link (t.me/+...) bhi chalega: _get_chat_maybe_invite se join
#   karke khola jayega. Best phir bhi t.me/c/... ya @username hi hai.
ARRANGE_STATES = {}  # uid -> {"step": "WAITING_SOURCE"/"WAITING_DEST", "src": ...}
ARRANGE_ACTIVE = {}  # uid -> asyncio.Event (cancel flag, /cancel se set hota hai)


def _arrange_parse_link(text):
    """Source/dest link parse karo. _clone_parse_link hi use karo — wo
    t.me/c/, @username, t.me/username aur t.me/+ invite sab deta hai."""
    return _clone_parse_link(text)


async def run_arrange(client, uid, src_chat, dest_chat, status_msg):
    """Source ki history -> naam se topic -> DEST me folder (ya reuse) ->
    har item ki COPY DEST folder me, oldest-first, sequencewise. NO DELETE."""
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — source ki history aur "
                            "dest me folder, dono tumhare account se honge.")
        return
    cancel_event = asyncio.Event()
    ARRANGE_ACTIVE[uid] = cancel_event
    try:
        try:
            src = await _get_chat_maybe_invite(userbot, src_chat)
            src_title = getattr(src, "title", None) or str(src_chat)
            if getattr(src, "id", None):
                src_chat = src.id
        except Exception as e:
            await message_reply(status_msg, f"❌ Source group/channel nahi khul raha: {e}\n"
                                "Check karo ki tumhara account uska member hai.")
            return
        try:
            dest = await _get_chat_maybe_invite(userbot, dest_chat)
            dest_title = getattr(dest, "title", None) or str(dest_chat)
            if getattr(dest, "id", None):
                dest_chat = dest.id
        except Exception as e:
            await message_reply(status_msg, f"❌ Dest group nahi khul raha: {e}\n"
                                "Check karo ki tumhara account us group ka member hai.")
            return
        # DEST forum check: forum nahi hai to ToggleForum try karo, na ho to ruko.
        is_forum = getattr(dest, "is_forum", None)
        if is_forum is False:
            toggled = False
            try:
                from pyrogram import raw as _raw
                if hasattr(_raw.functions.channels, "ToggleForum"):
                    await userbot.invoke(_raw.functions.channels.ToggleForum(
                        channel=await userbot.resolve_peer(dest_chat), enabled=True))
                    dest2 = await userbot.get_chat(dest_chat)
                    toggled = getattr(dest2, "is_forum", False) is True
            except Exception as e:
                print(f"[ARRANGE] ToggleForum fail: {e}", flush=True)
            if not toggled:
                await message_reply(status_msg, "❌ **Dest group forum nahi hai!**\n"
                                    "Dest group ki Settings me jaake **Topics ON** karo, "
                                    "phir dobara `/arrange` chalao. Tab tak kuch copy nahi hua hai.")
                return
        await safe_edit(status_msg, f"🔍 **Arrange shuru:**\nSource: `{src_title}`\nDest: `{dest_title}`\nMessages nikal raha hun...")
        try:
            existing = await _clone_list_topics(userbot, dest_chat)
            topic_map = {ttitle.lower(): tid for tid, ttitle in (existing or [])}
        except Exception:
            topic_map = {}
        buckets = {}
        try:
            async for msg in userbot.get_chat_history(src_chat):
                if cancel_event.is_set():
                    break
                if not msg or getattr(msg, "empty", False):
                    continue
                info = _info_from_msg(msg, msg.id)
                if info is None:
                    continue
                # ARRANGE me source topic se koi matlab nahi — dest alag group
                # hai, isliye har item ko uske naam ke folder me copy karo,
                # chahe source me wo kisi bhi topic me ho.
                tname = _organize_topic_name(_organize_name_for_msg(msg, info))
                key = tname.lower()
                buckets.setdefault(key, {"name": tname, "msgs": []})["msgs"].append(msg)
        except Exception as e:
            await message_reply(status_msg, f"❌ History nahi padh paya: {e}")
            return
        total = sum(len(v["msgs"]) for v in buckets.values())
        await safe_edit(status_msg, f"📂 **Topics mile:** `{len(buckets)}`\n"
                        f"Items: `{total}` — dest me folders bana raha hun...")
        dest_peer = await userbot.resolve_peer(dest_chat)
        _dest182 = dest_chat  # v182
        _direct_dead182 = set()
        _direct_reason182 = set()
        _pinned_ids = set()
        _pinned_n = 0
        copied = failed = skipped = 0
        _failed_ids = []  # v144
        folder_report = []
        for key in sorted(buckets.keys()):
            if cancel_event.is_set():
                break
            b = buckets[key]
            tname = b["name"]
            dest_tid = topic_map.get(key)
            is_new = False
            if not dest_tid:
                try:
                    dest_tid = await _clone_create_topic(userbot, dest_chat, tname)
                except Exception as e:
                    print(f"[ARRANGE] folder fail '{tname}': {e}", flush=True)
                    dest_tid = None
                if dest_tid:
                    topic_map[key] = dest_tid
                    is_new = True
            if not dest_tid:
                failed += len(b["msgs"])
                folder_report.append(f"• {tname}: ❌ folder nahi bana ({len(b['msgs'])} fail)")
                continue
            f_copied = f_failed = 0
            await safe_edit(status_msg, f"📂 **Folder:** `{tname}` ({'naya' if is_new else 'pehle se tha'})\n"
                            f"Copy ho raha hai... (total ab tak: ✅ {copied} | ❌ {failed})")
            for m in reversed(b["msgs"]):  # oldest-first = sequencewise
                if cancel_event.is_set():
                    break
                await _wait_if_paused(uid, cancel_event)  # v143 /pause
                if not m.media and not m.text:
                    skipped += 1
                    continue
                info = _info_from_msg(m, m.id)
                if info is None:
                    skipped += 1
                    continue
                if info.get("kind") == "too_big":
                    # v139/v182: 2GB+ par saare server-side direct raste
                    _ok_big = await _folder_direct182(
                        client, userbot, src_chat, _dest182, dest_peer,
                        m, info, dest_tid, tname, key, status_msg,
                        cancel_event, _direct_dead182, _direct_reason182)
                    if _ok_big:
                        copied += 1
                        f_copied += 1
                    else:
                        failed += 1
                        f_failed += 1
                        _failed_ids.append(m.id)  # v144
                    continue
                if info.get("kind") == "text":
                    if await _clone_send_text(userbot, dest_peer, dest_tid, info["text"]):
                        copied += 1
                        f_copied += 1
                    else:
                        failed += 1
                        f_failed += 1
                        _failed_ids.append(m.id)  # v144
                    continue
                # v182: download aakhri rasta hai — pehle direct chain
                _ok182 = await _folder_direct182(
                    client, userbot, src_chat, _dest182, dest_peer,
                    m, info, dest_tid, tname, key, status_msg,
                    cancel_event, _direct_dead182, _direct_reason182)
                if _ok182:
                    copied += 1
                    f_copied += 1
                    await asyncio.sleep(0.3)
                    continue
                fp = await download_file(userbot, info, None, None, uid, client)
                if not fp:
                    failed += 1
                    f_failed += 1
                    _failed_ids.append(m.id)  # v144
                    if info.get("tmpdir"):
                        shutil.rmtree(info["tmpdir"], ignore_errors=True)
                    continue
                ok = await _raw_send_to_topic(
                    userbot, dest_peer, dest_tid, info["kind"], file_path=fp,
                    caption=info.get("caption") or "", info=info)
                if info.get("tmpdir"):
                    shutil.rmtree(info["tmpdir"], ignore_errors=True)
                if ok:
                    copied += 1
                    f_copied += 1
                else:
                    failed += 1
                    f_failed += 1
                    _failed_ids.append(m.id)  # v144
                await asyncio.sleep(2)
            folder_report.append(f"• {tname}: ✅ {f_copied} | ❌ {f_failed}")
            if cancel_event.is_set():
                break
        invite = None
        try:
            from pyrogram import raw as _raw
            inv = await userbot.invoke(_raw.functions.messages.ExportChatInvite(
                peer=dest_peer))
            invite = getattr(inv, "link", None)
        except Exception as e:
            print(f"[ARRANGE] invite link fail: {e}", flush=True)
        done_text = ("✅ **Arrange complete!**\n"
                     f"📦 Source: `{src_title}`\n"
                     f"📦 Dest: `{dest_title}`\n"
                     f"📂 Folders: `{len(buckets)}`\n"
                     f"✅ Copied: `{copied}` | ❌ Failed: `{failed}` | ⏭️ Skipped: `{skipped}`\n"
                     "🛡️ **Delete kuch nahi hua** — source group waisa ka waisa hai, "
                     "sirf dest me copy gayi hai.")
        if folder_report:
            done_text += "\n" + "\n".join(folder_report)
        if invite:
            done_text += f"\n🔗 Dest invite: {invite}"
        if cancel_event.is_set():
            done_text = "🛑 **Arrange stopped.**\n" + done_text
        await finish_status(status_msg, done_text)
        await _send_failed_list(client, uid, _failed_ids, src_chat)  # v144
    finally:
        ARRANGE_ACTIVE.pop(uid, None)


# --- v58 FBATCH: folderwise batch — /organize + /arrange ki jagah ek hi command ---
# User ne manga (2026-10-29):
# - "command ko fbatch name dedo, organise or arrange hata do, jb v
#   folderwise batch niklna hoga fbatch use kr lunga"
# - "isme destination m bss bot admin rhega to chalega n" -> HAAN, chalega,
#   isliye fbatch ka dest kaam BOT se hota hai: folder Bot API
#   createForumTopic se banega (bot ko dest me admin hona chahiye), upload
#   BOT client se hoga. Userbot ko dest me hona zaroori nahi hai.
#   Agar bot se fail ho to fallback me userbot se try kiya jayega.
#   Shart: bot se pehle se bane folders ki list nahi milti, isliye sirf
#   bot-admin wale dest me dobara fbatch chalane par duplicate folder ban
#   sakta hai. Bachne ke liye dest me login account ko sirf MEMBER bana
#   do (admin zaroori nahi) — tab folders reuse honge.
# - "jise upload show keta h waise isme v upload show krna chaiye" ->
#   har media file par private chat me per-file progress message banega,
#   jaise /batch me hota hai: pehle DOWNLOADING bar, phir UPLOADING bar.
# Flow: /fbatch -> SOURCE link -> DEST link -> process start.
# Baaki /arrange jaisa hi hai: naam se topic samjho, dest me folder, har
# folder ke andar oldest-first, sequencewise COPY, DELETE KUCH NAHI.
FBATCH_STATES = {}
FBATCH_ACTIVE = {}
FBATCH_TOPICS_FILE = "fbatch_topics.json"


def _fbatch_load_topics():
    try:
        data = _load_json(FBATCH_TOPICS_FILE, {})
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _fbatch_save_topics(mapping):
    try:
        _save_json(FBATCH_TOPICS_FILE, mapping)
    except Exception as e:
        print(f"[FBATCH] topics save fail: {e}", flush=True)


async def _fbatch_create_topic(bot_client, userbot, dest_id, title):
    tid = await _botapi_create_topic_for_chat(dest_id, title)
    if tid:
        return tid
    if userbot:
        try:
            tid = await _clone_create_topic(userbot, dest_id, title)
            if tid:
                return tid
        except Exception as e:
            print(f"[FBATCH] userbot topic fail '{title}': {e}", flush=True)
    return None


async def run_fbatch(client, uid, src_chat, dest_chat, status_msg):
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — source ki history aur download tumhare account se honge.")
        return
    cancel_event = asyncio.Event()
    FBATCH_ACTIVE[uid] = cancel_event
    try:
        try:
            src = await _get_chat_maybe_invite(userbot, src_chat)
            src_title = getattr(src, "title", None) or str(src_chat)
            if getattr(src, "id", None):
                src_chat = src.id
        except Exception as e:
            await message_reply(status_msg, f"❌ Source group/channel nahi khul raha: {e}\nCheck karo ki tumhara account uska member hai.")
            return
        dest = None
        try:
            dest = await _get_chat_maybe_invite(userbot, dest_chat)
            dest_title = getattr(dest, "title", None) or str(dest_chat)
            if getattr(dest, "id", None):
                dest_chat = dest.id
        except Exception:
            dest_title = str(dest_chat)
            if isinstance(dest_chat, str) and dest_chat.lstrip("-").isdigit():
                dest_chat = int(dest_chat)
        is_forum = getattr(dest, "is_forum", None) if dest else None
        if is_forum is False:
            await message_reply(status_msg, "❌ **Dest group forum nahi hai!**\nDest group ki Settings me jaake **Topics ON** karo, phir dobara `/fbatch` chalao. Tab tak kuch copy nahi hua hai.")
            return
        await safe_edit(status_msg, f"🔍 **Fbatch shuru:**\nSource: `{src_title}`\nDest: `{dest_title}`\nMessages nikal raha hun...")
        topic_map = {}
        userbot_in_dest = False
        try:
            existing = await _clone_list_topics(userbot, dest_chat)
            if existing is not None:
                topic_map = {ttitle.lower(): tid for tid, ttitle in existing}
                userbot_in_dest = True
        except Exception:
            topic_map = {}
        saved_map = _fbatch_load_topics()
        dest_key = str(dest_chat)
        if dest_key in saved_map and isinstance(saved_map[dest_key], dict):
            for k, v in saved_map[dest_key].items():
                topic_map.setdefault(k.lower(), v)
        buckets = {}
        try:
            async for msg in userbot.get_chat_history(src_chat):
                if cancel_event.is_set():
                    break
                if not msg or getattr(msg, "empty", False):
                    continue
                info = _info_from_msg(msg, msg.id)
                if info is None:
                    continue
                tname = _organize_topic_name(_organize_name_for_msg(msg, info))
                key = tname.lower()
                buckets.setdefault(key, {"name": tname, "msgs": []})["msgs"].append(msg)
        except Exception as e:
            await message_reply(status_msg, f"❌ History nahi padh paya: {e}")
            return
        total = sum(len(v["msgs"]) for v in buckets.values())
        await safe_edit(status_msg, f"📂 **Topics mile:** `{len(buckets)}`\nItems: `{total}` — dest me folders bana raha hun...")
        dest_peer = None
        try:
            dest_peer = await client.resolve_peer(dest_chat)
        except Exception:
            try:
                dest_peer = await userbot.resolve_peer(dest_chat)
            except Exception as e:
                await message_reply(status_msg, f"❌ Dest group resolve nahi hua: {e}\nCheck karo ki bot dest me admin hai.")
                return
        # v95 PIN-COPY: source ke pinned IDs ek baar nikalo.
        _pinned_ids = await _get_pinned_ids(userbot, src_chat)
        _pinned_n = 0
        _dest182 = dest_chat  # v182
        _direct_dead182 = set()
        _direct_reason182 = set()
        copied = failed = skipped = 0
        _failed_ids = []  # v144
        folder_report = []
        for key in sorted(buckets.keys()):
            if cancel_event.is_set():
                break
            b = buckets[key]
            tname = b["name"]
            dest_tid = topic_map.get(key)
            is_new = False
            if not dest_tid:
                dest_tid = await _fbatch_create_topic(client, userbot, dest_chat, tname)
                if dest_tid:
                    topic_map[key] = dest_tid
                    is_new = True
                    saved_map.setdefault(dest_key, {})[key] = dest_tid
                    _fbatch_save_topics(saved_map)
            if not dest_tid:
                failed += len(b["msgs"])
                folder_report.append(f"• {tname}: ❌ folder nahi bana ({len(b['msgs'])} fail)")
                continue
            f_copied = f_failed = 0
            await safe_edit(status_msg, f"📂 **Folder:** `{tname}` ({'naya' if is_new else 'pehle se tha'})\nCopy ho raha hai... (total ab tak: ✅ {copied} | ❌ {failed})")
            for m in reversed(b["msgs"]):
                if cancel_event.is_set():
                    break
                await _wait_if_paused(uid, cancel_event)  # v143 /pause
                if not m.media and not m.text:
                    skipped += 1
                    continue
                info = _info_from_msg(m, m.id)
                if info is None:
                    skipped += 1
                    continue
                if info.get("kind") == "too_big":
                    # v139/v182: 2GB+ par saare server-side direct raste
                    _ok_big = await _folder_direct182(
                        client, userbot, src_chat, _dest182, dest_peer,
                        m, info, dest_tid, tname, key, status_msg,
                        cancel_event, _direct_dead182, _direct_reason182)
                    if _ok_big:
                        copied += 1
                        f_copied += 1
                    else:
                        failed += 1
                        f_failed += 1
                        _failed_ids.append(m.id)  # v144
                    continue
                if info.get("kind") == "text":
                    sent = False
                    _sent_id = None
                    try:
                        from pyrogram import raw as _raw2
                        import random as _rand2
                        _res2 = await client.invoke(_raw2.functions.messages.SendMessage(
                            peer=dest_peer, message=info["text"],
                            random_id=_rand2.randint(1, 2**63 - 1), top_msg_id=dest_tid))
                        sent = True
                        _sent_id = _updates_msg_id(_res2)
                    except Exception:
                        _sent2 = await _clone_send_text(userbot, dest_peer, dest_tid, info["text"]) if userbot_in_dest else False
                        sent = bool(_sent2)
                        _sent_id = _sent2 if isinstance(_sent2, int) else None
                    if sent:
                        copied += 1
                        f_copied += 1
                        if m.id in _pinned_ids and _sent_id:
                            if await _pin_delivered(userbot, client, dest_chat, _sent_id):
                                _pinned_n += 1
                    else:
                        failed += 1
                        f_failed += 1
                        _failed_ids.append(m.id)  # v144
                    continue
                # v182: download aakhri rasta hai — pehle direct chain
                _ok182 = await _folder_direct182(
                    client, userbot, src_chat, _dest182, dest_peer,
                    m, info, dest_tid, tname, key, status_msg,
                    cancel_event, _direct_dead182, _direct_reason182)
                if _ok182:
                    copied += 1
                    f_copied += 1
                    _sent_id = _ok182 if isinstance(_ok182, int) else None
                    if m.id in _pinned_ids and _sent_id:
                        if await _pin_delivered(
                                userbot, client, _dest182, _sent_id):
                            _pinned_n += 1
                    await asyncio.sleep(0.3)
                    continue
                prog_msg = None
                try:
                    prog_msg = await status_msg.reply_text(
                        f"📥 Downloading • ID `{m.id}` • {info.get('file_name', 'file')} -> `{tname}`")
                except Exception:
                    prog_msg = None
                fp = await download_file(userbot, info, prog_msg, None, uid, client)
                if not fp:
                    failed += 1
                    f_failed += 1
                    _failed_ids.append(m.id)  # v144
                    if prog_msg:
                        try:
                            await safe_edit(prog_msg, f"❌ Download fail • ID `{m.id}`")
                        except Exception:
                            pass
                    if info.get("tmpdir"):
                        shutil.rmtree(info["tmpdir"], ignore_errors=True)
                    continue
                if prog_msg:
                    try:
                        await safe_edit(prog_msg, f"🚀 Uploading • ID `{m.id}` • {info.get('file_name', 'file')} -> `{tname}`")
                    except Exception:
                        pass
                ok = await _raw_send_to_topic(
                    client, dest_peer, dest_tid, info["kind"], file_path=fp,
                    caption=info.get("caption") or "", info=info, prog_msg=prog_msg)
                if not ok and userbot_in_dest:
                    if prog_msg:
                        try:
                            await safe_edit(prog_msg, f"🚀 Uploading (userbot) • ID `{m.id}`")
                        except Exception:
                            pass
                    ok = await _raw_send_to_topic(
                        userbot, dest_peer, dest_tid, info["kind"], file_path=fp,
                        caption=info.get("caption") or "", info=info, prog_msg=prog_msg)
                if info.get("tmpdir"):
                    shutil.rmtree(info["tmpdir"], ignore_errors=True)
                if ok:
                    copied += 1
                    f_copied += 1
                    # v95 PIN-COPY: source me pinned tha to dest me bhi pin karo.
                    _sent_id = ok if isinstance(ok, int) else None
                    if m.id in _pinned_ids and _sent_id:
                        if await _pin_delivered(userbot, client, dest_chat, _sent_id):
                            _pinned_n += 1
                    if prog_msg:
                        try:
                            await safe_edit(prog_msg, f"✅ Copied • ID `{m.id}` • {info.get('file_name', 'file')} -> `{tname}`")
                        except Exception:
                            pass
                else:
                    failed += 1
                    f_failed += 1
                    _failed_ids.append(m.id)  # v144
                    if prog_msg:
                        try:
                            await safe_edit(prog_msg, f"❌ Upload fail • ID `{m.id}`")
                        except Exception:
                            pass
                # v105 SPEED: gap 2s -> 1s (userbot sends, FloodWait retry backstop hai)
                await asyncio.sleep(1)
            folder_report.append(f"• {tname}: ✅ {f_copied} | ❌ {f_failed}")
            if cancel_event.is_set():
                break
        invite = None
        try:
            from pyrogram import raw as _raw
            inv = await client.invoke(_raw.functions.messages.ExportChatInvite(peer=dest_peer))
            invite = getattr(inv, "link", None)
        except Exception:
            pass
        done_text = ("✅ **Fbatch complete!**\n"
                     f"📦 Source: `{src_title}`\n"
                     f"📦 Dest: `{dest_title}`\n"
                     f"📂 Folders: `{len(buckets)}`\n"
                     f"✅ Copied: `{copied}` | ❌ Failed: `{failed}` | ⏭️ Skipped: `{skipped}`\n"
                     "🛡️ **Delete kuch nahi hua** — source waisa ka waisa hai, sirf dest me copy gayi hai.")
        if _pinned_n:
            done_text += f"\n📌 Pinned copy hue: `{_pinned_n}`"
        if folder_report:
            done_text += "\n" + "\n".join(folder_report)
        if invite:
            done_text += f"\n🔗 Dest invite: {invite}"
        if not userbot_in_dest:
            done_text += ("\n⚠️ Dest me sirf bot admin tha, isliye pehle se bane folders ki list nahi mili — dobara fbatch chalane par duplicate folder ban sakta hai. Duplicate se bachne ke liye dest me login account ko sirf member bana do (admin zaroori nahi).")
        if cancel_event.is_set():
            done_text = "🛑 **Fbatch stopped.**\n" + done_text
        await finish_status(status_msg, done_text)
        await _send_failed_list(client, uid, _failed_ids, src_chat)  # v144
    finally:
        FBATCH_ACTIVE.pop(uid, None)


def _export_meta(m):
    """v151: message se (kind, file_name, size) nikalo — halka, bina log spam."""
    media = getattr(m, "media", None)
    if not media:
        if getattr(m, "text", None):
            return ("text", (m.text or "")[:60].replace("\n", " "), 0)
        return (None, None, 0)
    kind = media.value if hasattr(media, "value") else str(media)
    obj = getattr(m, kind, None)
    name = getattr(obj, "file_name", None) if obj else None
    size = getattr(obj, "file_size", 0) if obj else 0
    if not name:
        cap = getattr(m, "caption", None) or ""
        name = cap[:60].replace("\n", " ") if cap else None
    return (kind, name, size or 0)


async def run_export(client, uid, src_chat, status_msg):
    """v151: group/channel ki folder-wise txt list banao — bina kuch
    download kiye. Pehle list dekho (kya hai, kitna GB hai), phir
    decide karo kaunsa folder pehle nikalna hai."""
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — list tumhare account se padhi jayegi.")
        return
    try:
        src = await userbot.get_chat(src_chat)
        src_title = getattr(src, "title", None) or str(src_chat)
    except Exception as e:
        await message_reply(status_msg, f"❌ Source nahi khul raha: {e}")
        return
    try:
        topics = await _clone_list_topics(userbot, src_chat)
    except Exception:
        topics = None
    topic_titles = {tid: t for tid, t in (topics or [])}
    _hi = None
    try:
        async for _m1 in userbot.get_chat_history(src_chat, limit=1):
            _hi = _m1.id
            break
    except Exception:
        _hi = None
    if not _hi:
        await message_reply(status_msg, "❌ History nahi mili — source check karo.")
        return
    await safe_edit(status_msg, f"🔍 **List ban rahi hai:** `{src_title}`\nScan ho raha hai, kuch download nahi hoga...")
    _buckets = {}
    _total_n = 0
    _total_size = 0
    _ws = 1
    while _ws <= _hi:
        _wids = list(range(_ws, min(_ws + 100, _hi + 1)))
        try:
            _res = await userbot.get_messages(src_chat, _wids)
        except Exception as e:
            print(f"[EXPORT] window fail @{_ws}: {e}", flush=True)
            _ws += 100
            continue
        if _res is None:
            _ws += 100
            continue
        if not isinstance(_res, list):
            _res = [_res]
        for _m in _res:
            if not _m or getattr(_m, "empty", False):
                continue
            if getattr(_m, "service", None) is not None:
                continue
            _kind, _name, _size = _export_meta(_m)
            if _kind is None:
                continue
            _tid = _clone_topic_key(_m)
            _buckets.setdefault(_tid, []).append((_m.id, _kind, _name, _size))
            _total_n += 1
            _total_size += _size or 0
        if _ws % 1000 == 1:
            await safe_edit(status_msg, f"🔍 **List ban rahi hai:** `{src_title}`\nRead: `{min(_ws + 99, _hi)}` / `{_hi}` | Files: `{_total_n}`")
        _ws += 100
    _order = [1] + [tid for tid, _ in (topics or []) if tid != 1]
    for _k in _buckets:
        if _k not in _order:
            _order.append(_k)
    _lines = ["VILLAN BOT — Export List", f"Source: {src_title}",
              f"Total files: {_total_n}",
              f"Total size: {humanbytes(_total_size)}", ""]
    for _k in _order:
        _items = sorted(_buckets.get(_k, []))
        if not _items:
            continue
        _fname = topic_titles.get(_k, "General") if _k != 1 else "General"
        _fsize = sum(x[3] or 0 for x in _items)
        _lines.append(f"📂 {_fname} — {len(_items)} files — {humanbytes(_fsize)}")
        _lines.append("─" * 40)
        for _mid, _kind, _name, _size in _items:
            _lines.append(f"{_mid} | {_kind} | {_name or '-'} | {humanbytes(_size or 0)}")
        _lines.append("")
    import io as _io
    _bio = _io.BytesIO(("\n".join(_lines)).encode("utf-8"))
    _bio.name = "export-list.txt"
    try:
        await client.send_document(
            uid, _bio,
            caption=f"📋 **{src_title}**\nFiles: `{_total_n}` | Kul size: `{humanbytes(_total_size)}`\nFolder-wise poori list is txt me hai.")
        await safe_edit(status_msg, "✅ List ban gayi — txt file upar bhej di hai.")
    except Exception as e:
        await message_reply(status_msg, f"❌ List bhejna fail: {e}")


# --- v180: PUBLIC FOLDER GROUP BINA USER LOGIN ---
# Public (username wala) forum group ke liye user ka /login shart nahi
# hai. Bot source padhega aur destination folders me 50-50 direct
# forward karega. Bot ko folder list padhne me dikkat aaye to owner ke
# SESSION_STRING account se sirf folder list try hogi; private group
# par purani login wali shart waisi hi rahegi.
def _chat_is_public180(chat, chat_id=None):
    """v180: username/usernames wala chat public hai; username input bhi."""
    return bool(
        isinstance(chat_id, str)
        or getattr(chat, "username", None)
        or getattr(chat, "usernames", None))


async def _owner_userbot180():
    """v180: owner SESSION_STRING account lao (sirf public folder-list
    fallback ke liye). Na ho/start na ho to None."""
    if user is None:
        return None
    try:
        if await _start_owner_userbot():
            return user
    except Exception as e:
        print(f"[PUBLIC180] owner fallback start fail: {e}", flush=True)
    return None


async def _list_topics_fallback180(bot_client, src_chat, userbot=None, allow_owner=True):
    """v180: folder list pehle login account (ho to), warna bot, phir
    owner SESSION_STRING account se try karo.
    Returns (topics_or_None, error_text). Khali list ka matlab folder
    sach me nahi mile; None ka matlab koi bhi account list nahi padh paya."""
    _errors180 = []
    _tried180 = []
    for _label180, _reader180 in (
            ("login account", userbot), ("bot", bot_client)):
        if _reader180 is None or any(_reader180 is _x for _x in _tried180):
            continue
        _tried180.append(_reader180)
        try:
            _topics180 = await _clone_list_topics(_reader180, src_chat)
            if _topics180:
                return _topics180, ""
            if _label180 == "login account":
                return [], ""  # login account ne pakka khali list di
            # Bot ko khali list mili ho sakti hai jab wo forum ke andar
            # ka member na ho — owner se ek baar confirm kar lo.
            _errors180.append(f"{_label180}: folder list khali mili")
        except Exception as e:
            _errors180.append(f"{_label180}: {type(e).__name__}: {e}")
            print(f"[PUBLIC180] topics list fail ({_label180}): {e}",
                  flush=True)
    _owner180 = await _owner_userbot180() if allow_owner else None
    if _owner180 is not None and not any(
            _owner180 is _x for _x in _tried180):
        try:
            _topics180 = await _clone_list_topics(_owner180, src_chat)
            if _topics180:
                print("[PUBLIC180] folder list owner SESSION_STRING "
                      "account se mil gayi", flush=True)
                return _topics180, ""
            return [], ""  # owner account ne pakka khali list di
        except Exception as e:
            _errors180.append(f"owner account: {type(e).__name__}: {e}")
            print(f"[PUBLIC180] topics list fail (owner): {e}", flush=True)
    elif allow_owner and _owner180 is None:
        _errors180.append("owner SESSION_STRING account available nahi hai")
    # Bot ki khali list akeli pakki nahi hai — owner confirm na kare to
    # folder chhup sakte hain, isliye None dekar saaf wajah/login hoga.
    return None, "; ".join(_errors180)


def _public_dest_setup_text180():
    """v180: bina login public folder copy ke liye dest setup message."""
    return (
        "❌ **Destination group set nahi hai — login ki zaroorat nahi hai.**\n\n"
        "Public folder group bina `/login` chalega, lekin files rakhne ke "
        "liye ek destination group chahiye:\n"
        "1. Apne destination group me **Topics ON** karo\n"
        "2. Is bot ko wahan **admin** banao (Manage Topics permission ke saath)\n"
        "3. `/settings` me us group ki **Chat ID** set karo\n"
        "4. Phir dobara Start Forwarding se public group ka link bhejo\n\n"
        "Tab bot khud folders bana kar 50-50 direct forward karega.")


async def _bot_dest_admin_check180(bot_client, dest_id, need_topics=False):
    """v180: destination me bot admin hai ya nahi, saaf wajah ke saath.
    Returns (ok, reason, chat)."""
    try:
        _chat180 = await bot_client.get_chat(dest_id)
    except Exception as e:
        return False, f"destination bot ko khul nahi raha ({e})", None
    try:
        _me180 = await bot_client.get_me()
        _member180 = await bot_client.get_chat_member(dest_id, _me180.id)
    except Exception as e:
        return False, f"bot destination ka member/admin nahi lag raha ({e})", _chat180
    _status180 = getattr(getattr(_member180, "status", None), "value",
                         getattr(_member180, "status", ""))
    if str(_status180).lower() not in ("owner", "administrator", "creator"):
        return False, "bot destination me admin nahi hai", _chat180
    _priv180 = getattr(_member180, "privileges", None)
    if need_topics and _priv180 is not None:
        _can_topics180 = getattr(_priv180, "can_manage_topics", None)
        if _can_topics180 is False:
            return False, "bot admin hai lekin Manage Topics permission OFF hai", _chat180
    if _chat_type_str(_chat180) == "channel" and _priv180 is not None:
        _can_post180 = getattr(_priv180, "can_post_messages", None)
        if _can_post180 is False:
            return False, "bot admin hai lekin Post Messages permission OFF hai", _chat180
    return True, "", _chat180


def _dest_topics_saved180(dest_id):
    """v180: pehle bot se bane destination folders ka saved map lao.
    Purani fbatch mapping bhi merge karo taaki duplicate folder na bane."""
    _map180 = {}
    for _path180 in (FBATCH_TOPICS_FILE, DEST_TOPICS_FILE):
        try:
            _data180 = _load_json(_path180, {})
            _saved180 = (_data180.get(str(dest_id))
                         if isinstance(_data180, dict) else None)
            if isinstance(_saved180, dict):
                for _title180, _tid180 in _saved180.items():
                    try:
                        _map180[str(_title180).lower()] = int(_tid180)
                    except Exception:
                        pass
        except Exception:
            pass
    return _map180


def _dest_topic_save180(dest_id, title, topic_id):
    """v180: bot se bana destination folder yaad rakho (dobara reuse)."""
    try:
        def _mut180(data):
            if not isinstance(data, dict):
                data = {}
            _slot180 = data.get(str(dest_id))
            if not isinstance(_slot180, dict):
                _slot180 = {}
            _slot180[(title or "Folder").lower()] = int(topic_id)
            data[str(dest_id)] = _slot180
            return data
        _update_store(DEST_TOPICS_FILE, {}, _mut180)
    except Exception as e:
        print(f"[PUBLIC180] dest folder save fail: {e}", flush=True)


async def _list_dest_topics_any180(actor, dest_id):
    """v180: destination ke pehle se bane folders actor/owner/saved map
    se lao. Bot raw list na padh paye to saved map duplicate rokega."""
    _map180 = _dest_topics_saved180(dest_id)
    _readers180 = [actor]
    for _idx180 in range(2):
        _reader180 = _readers180[_idx180] if _idx180 < len(_readers180) else None
        if _reader180 is None:
            continue
        try:
            _topics180 = await _clone_list_topics(_reader180, dest_id)
            for _tid180, _title180 in (_topics180 or []):
                _map180[_title180.lower()] = _tid180
            if _topics180:
                break
        except Exception as e:
            print(f"[PUBLIC180] dest folder list fail: {e}", flush=True)
        if _idx180 == 0:
            _owner180 = await _owner_userbot180()
            if _owner180 is not None and _owner180 is not actor:
                _readers180.append(_owner180)
    return _map180


async def _create_dest_topic180(actor, dest_id, title, bot_only=False):
    """v180: destination folder banao. Bina-login raste par Bot API se
    banega (bot admin + Manage Topics chahiye); login raste par purana
    user-account wala tareeka waisa hi rahega."""
    if bot_only:
        _tid180 = await _botapi_create_topic_for_chat(dest_id, title)
        if _tid180:
            _dest_topic_save180(dest_id, title, _tid180)
        return _tid180
    _tid180 = await _clone_create_topic(actor, dest_id, title)
    if _tid180:
        _dest_topic_save180(dest_id, title, _tid180)
    return _tid180


async def run_clone(client, uid, src_chat, status_msg, only_topic=None, range_start=None, range_end=None, dest_override=None, dest_title=None, mode_label="Clone", dest_channel=None, free_charged=0):
    """v172: PARALLEL_TASKS limit ke andar clone chalao."""
    async with _TASK_SEM:
        return await _run_clone_inner(
            client, uid, src_chat, status_msg, only_topic=only_topic,
            range_start=range_start, range_end=range_end,
            dest_override=dest_override, dest_title=dest_title,
            mode_label=mode_label, dest_channel=dest_channel,
            free_charged=free_charged)


async def _run_clone_inner(client, uid, src_chat, status_msg, only_topic=None, range_start=None, range_end=None, dest_override=None, dest_title=None, mode_label="Clone", dest_channel=None, free_charged=0):
    """Poora clone: topics nikalo -> naya private group -> same folders ->
    har folder ki saari messages (oldest-first) copy karo. Sequential, ek-ek karke.
    v72: only_topic diya ho to sirf wahi folder nikalega, range_start/end
    diye hon to sirf us message-ID range ke messages nikalenge."""
    userbot = await get_userbot(uid)
    _public_no_login180 = False  # v180: bot hi source/dest actor hoga
    if not userbot:
        # v180: naya group banana ho to login lagega; lekin public group
        # ka existing destination (settings/auto group/channel) bina user
        # login chalega — bot folder list padhkar direct forward karega.
        if not (dest_override or dest_channel):
            if free_charged:
                _free_refund(uid, free_charged)  # v180: kaam shuru hi nahi hua
            if isinstance(src_chat, str):
                await message_reply(status_msg, _public_dest_setup_text180())
            else:
                await message_reply(
                    status_msg,
                    "❌ Pehle `/login` karo — private source ya naya group "
                    "tumhare account se hoga, isliye login session zaroori hai.")
            return
        try:
            _src_probe180 = await client.get_chat(src_chat)
        except Exception as e:
            if free_charged:
                _free_refund(uid, free_charged)  # v180
            await message_reply(
                status_msg,
                "❌ **Bot source group ko dekh nahi pa raha**, isliye bina "
                f"login copy nahi hogi. Wajah: `{e}`\n"
                "Bot ko source group me add karo, ya `/login` karke chalao.")
            return
        if not _chat_is_public180(_src_probe180, src_chat):
            if free_charged:
                _free_refund(uid, free_charged)  # v180
            await message_reply(
                status_msg,
                "❌ **Ye private group hai — pehle `/login` karo.**\n"
                "Bina login sirf public (username wala) folder group chalega.")
            return
        userbot = client  # v180: aage ke saare source/dest kaam bot karega
        _public_no_login180 = True
    cancel_event = asyncio.Event()
    CLONE_ACTIVE[uid] = cancel_event
    CLONE_SKIP[uid] = set()  # v136: skip-folder button ke liye
    _skipset = CLONE_SKIP[uid]
    _ctrl_msg = None  # v136: skip control message (neeche banta hai)
    _clone_hb = None  # v172: finally me NameError na aaye
    copied = failed = skipped = 0  # v172: early return par bhi defined
    _clone_start173 = time.time()  # v173: completion report ka total time
    _src_public173 = _public_no_login180  # v173/v180: public = fast forward
    _src_fwd179 = src_chat  # v179
    _fwd_blocked179 = False  # v179: protected source par bulk baar-baar try nahi
    _direct_dead182 = set()  # v182: protected wajah se band direct raste (bulk alag hai)
    _direct_reason_folders182 = set()  # v182: jin folders ki direct-fail wajah card par dikha di
    _bulk_skip_folders182 = set()  # v182: bulk skip ki wajah ek baar per folder
    _free_charged_clone = free_charged  # v172: caller pehle kaat chuka ho to
    try:
        try:
            src = await userbot.get_chat(src_chat)
            src_title = getattr(src, "title", None) or str(src_chat)
            # v179: usernames list wala public group bhi public hai
            # v182: bina-login public pehchan pehle ho chuki ho to use
            # get_chat ke username na milne par ulta private mat mano —
            # warna bulk forward chup-chaap skip hokar download chal
            # padta tha. Username input bhi public ka saboot hai.
            _src_public173 = bool(
                _public_no_login180 or _chat_is_public180(src, src_chat))
            _src_fwd179 = getattr(src, "id", None) or src_chat  # v179: forward numeric peer se
        except Exception as e:
            if _public_no_login180:
                await message_reply(
                    status_msg,
                    f"❌ **Bot source group nahi khol pa raha:** `{e}`\n"
                    "Bot ko source group me add karo, ya `/login` karke chalao.")
            else:
                await message_reply(status_msg, f"❌ Source group nahi khul raha: {e}\n"
                                    "Check karo ki tumhara account us group ka member hai.")
            return
        await safe_edit(status_msg, f"🔍 **Clone shuru:** `{src_title}`\nFolders nikal raha hun...")
        # v180: bot folder list na padh paye to owner SESSION_STRING
        # account se try hoga; phir bhi na mile tabhi login maangenge.
        topics, _topic_err180 = await _list_topics_fallback180(
            client, src_chat,
            userbot=None if _public_no_login180 else userbot,
            allow_owner=_src_public173)
        if topics is None:
            print(f"[CLONE] list topics fail (forum nahi?): {_topic_err180}",
                  flush=True)
            if _public_no_login180 and getattr(src, "is_forum", False):
                await message_reply(
                    status_msg,
                    "❌ **Public group hai, lekin folder list nahi padh paya.**\n"
                    f"Wajah: `{_topic_err180}`\n"
                    "Bot ko source group me add karo, ya `/login` karke chalao — "
                    "tab folders ke saath copy hogi.")
                return
            topics = None
        topic_titles = {tid: ttitle for tid, ttitle in (topics or [])}
        # v72 folder filter: naam galat ho to khaali group banane se pehle hi rok do
        if only_topic:
            if only_topic.lower() == "general":
                only_topic = "General"
            elif not topics:
                await message_reply(status_msg, "❌ Source group forum nahi hai, isliye folder filter nahi chalega. `/clone` dobara karo aur folder ke liye `all` likho.")
                return
            _match = ["General"] if only_topic == "General" else [tt for _tid, tt in topics if tt.lower() == only_topic.lower()]
            if not _match:
                _avail = ", ".join(f"`{tt}`" for _tid, tt in topics[:30])
                await message_reply(status_msg, f"❌ Folder `{only_topic}` source me nahi mila.\nMilne wale folders: {_avail}")
                return
            only_topic = _match[0]
        # v135 PIPELINE: pehle poori history padhne ki jagah ab sirf
        # aakhri message ID pata karo — copy 100-100 ke windows me
        # hogi (neeche), isliye pehla window milte hi copy shuru ho
        # jayegi aur baaki reading saath-saath chalti rahegi.
        _lo = range_start if range_start is not None else 1
        _hi = range_end
        if _hi is None:
            try:
                async for _m1 in userbot.get_chat_history(src_chat, limit=1):
                    _hi = _m1.id
                    break
            except Exception:
                _hi = None
        if not _hi or _hi < _lo:
            if _public_no_login180:
                await message_reply(
                    status_msg,
                    "❌ **Bot source ki history nahi padh pa raha.**\n"
                    "Bot ko source public group me add karo, ya `/login` "
                    "karke chalao. Range sahi ho to dobara try karo.")
            else:
                await message_reply(status_msg, "❌ Is range me koi message nahi mila — source ya range check karo.")
            return
        if _public_no_login180:
            # v181: sirf history ka ek message kaafi nahi — asli
            # (non-empty) message padh sakna pakka karo, warna har
            # window khali gin kar sab skip ho jata tha.
            _history_ok180 = await _reader_can_read181(
                userbot, src_chat, sample_id=_hi)
            if not _history_ok180 and \
                    await _bot_is_member181(client, src_chat) is True:
                print("[ACCESS181] bot member hai par preflight khali — "
                      "range sach me khali ho sakta hai, chalega",
                      flush=True)
                _history_ok180 = True
            if not _history_ok180:
                await message_reply(
                    status_msg,
                    "❌ **Bot source ki history nahi padh pa raha.**\n"
                    "Bot ko source public group me add karo, ya `/login` "
                    "karke chalao. Abhi kuch copy nahi hua.")
                return
        _total_ids = _hi - _lo + 1
        # v172: free trial quota clone/group raste par bhi — pehle yahan
        # koi check nahi tha, free user unlimited nikaal sakta tha.
        if not _free_charged_clone:
            _fr_clone = _free_remaining(uid)
            if _fr_clone is not None:
                if _total_ids > _fr_clone:
                    await message_reply(
                        status_msg,
                        f"⛔ Free trial me sirf `{_fr_clone}` messages bache hain, "
                        f"is clone me `{_total_ids}` IDs hain.\n"
                        f"Range `{_fr_clone}` tak rakho, ya premium lo.")
                    return
                _free_consume(uid, _total_ids)
                _free_charged_clone = _total_ids
        _lost = []  # v135: jo window 3 try ke baad bhi na mile (report hoga)

        async def _fetch_window(_wstart):
            """Ek window (100 IDs) ek hi request me lao. 3 try — fail
            ho to window _lost me note hoga, chup-chaap skip nahi."""
            _wids = list(range(_wstart, min(_wstart + 100, _hi + 1)))
            for _att in range(3):
                try:
                    _res = await userbot.get_messages(src_chat, _wids)
                    if _res is None:
                        return []
                    return _res if isinstance(_res, list) else [_res]
                except FloodWait as e:  # v176: FloodWait par sahi wait, blind retry nahi
                    print(f"[CLONE] window fetch FloodWait {e.value}s @{_wstart}", flush=True)
                    if not await _flood_sleep(e.value, cancel_event):
                        break
                except Exception as e:
                    print(f"[CLONE] window fetch try {_att + 1} fail @{_wstart}: {e}", flush=True)
                    if _att < 2:
                        await asyncio.sleep(3)
            _lost.append((_wids[0], _wids[-1]))
            return []
        if dest_channel:
            # v149: dest CHANNEL hai — folder header + pin mode.
            dest_id = dest_channel
            await safe_edit(status_msg, f"📂 **Folders mile:** `{len(topic_titles) if topics else 1}`\n"
                            f"Messages: `{_total_ids}` — channel me folder-wise bhej raha hun (har folder ka naam pehle pin hoga)...")
        elif dest_override:
            # v103: apna group reuse karo — naya mat banao.
            dest_id = dest_override
            await safe_edit(status_msg, f"📂 **Folders mile:** `{len(topic_titles) if topics else 1}`\n"
                            f"Messages: `{_total_ids}` — apna group use kar raha hun...")
        else:
            await safe_edit(status_msg, f"📂 **Folders mile:** `{len(topic_titles) if topics else 1}`\n"
                            f"Messages: `{_total_ids}` — naya private group bana raha hun...")
            # STEP 2: naya private group
            try:
                dest_id = await _clone_create_group(userbot, f"{src_title} Clone")
            except Exception as e:
                await message_reply(status_msg, f"❌ Naya group nahi ban paya: {e}")
                return
            if not dest_id:
                await message_reply(status_msg, "❌ Naya group nahi ban paya (koi id nahi mili).")
                return
        # v180: bina-login public raste par destination me bot admin
        # hona hi chahiye; na ho to copy shuru karne se pehle saaf roko.
        if _public_no_login180:
            _dest_ok180, _dest_reason180, _dest_chat180 = \
                await _bot_dest_admin_check180(
                    client, dest_id,
                    need_topics=bool(topics and not dest_channel))
            if not _dest_ok180:
                await message_reply(
                    status_msg,
                    "❌ **Destination me bot admin nahi hai**, isliye bina "
                    "login folder copy nahi hogi.\n"
                    f"Wajah: `{_dest_reason180}`\n"
                    "Destination group/channel me is bot ko **admin** banao"
                    + (" (Manage Topics permission ke saath)"
                       if topics and not dest_channel else "")
                    + ", phir dobara chalao. Abhi kuch copy nahi hua.")
                return
        # v179: destination me bhi wahi folders (topics) banein — dest
        # group forum na ho to pehle Topics ON (ToggleForum) try karo.
        # Na ho paye aur source me folders hon to files General me dhair
        # karne ki jagah saaf bata kar roko.
        if topics and not dest_channel:
            _dest_forum179 = None
            try:
                _dchat179 = await userbot.get_chat(dest_id)
                _dest_forum179 = getattr(_dchat179, "is_forum", None)
            except Exception as _de179:
                print(f"[CLONE] v179 dest forum check fail: {_de179}", flush=True)
            if _dest_forum179 is False and not _public_no_login180:
                try:
                    from pyrogram import raw as _raw179
                    await userbot.invoke(_raw179.functions.channels.ToggleForum(
                        channel=await userbot.resolve_peer(dest_id),
                        enabled=True))
                    _dchat179 = await userbot.get_chat(dest_id)
                    _dest_forum179 = getattr(_dchat179, "is_forum", None)
                    print(f"[CLONE] v179 dest Topics ON kiya: {_dest_forum179}", flush=True)
                except Exception as _de179:
                    print(f"[CLONE] v179 ToggleForum fail: {_de179}", flush=True)
            if _dest_forum179 is False:
                await message_reply(
                    status_msg,
                    "❌ **Destination group me Topics (folders) ON nahi hain.**\n"
                    "Dest group ki Settings me jaake **Topics ON** karo, bot ko "
                    "**admin (Manage Topics)** rakho, phir "
                    "dobara chalao — tab har folder ke lecture usi naam ke "
                    "folder me direct forward honge. Abhi kuch copy nahi hua.")
                return
        dest_peer = await userbot.resolve_peer(dest_id)
        # v173: restart auto-resume ke liye clone ka record rakho
        _clone_save_resume(uid, {
            "src_chat": src_chat,
            "dest_override": (None if dest_channel else dest_id),
            "dest_channel": dest_channel,
            "only_topic": only_topic,
            "range_start": range_start, "range_end": range_end})
        _dedup_k = _dedup_key(uid, src_chat, dest_id, mode=("folder-channel" if dest_channel else "folder"))  # v181
        _job_begin(_dedup_k, uid, src_chat, dest_id,
                   "folder-channel" if dest_channel else "folder")  # v192
        _verify_begin(uid, dest_id)  # v193
        # v167: LOG-GROUP COPY clone me bhi — har cloned file user ke
        # naam wale log folder me alag se bhi jayegi, purane bot jaisi.
        # Best-effort hai: copy fail ho to sirf log aayega, clone
        # kabhi nahi rukega. (v166 tak clone me ye copy thi hi nahi,
        # sirf single-link/batch me thi.)
        _log_topic = None
        if LOG_GROUP_ID:
            try:
                _log_topic = await get_or_create_topic(userbot, uid)
            except Exception as e:
                print(f"[CLONE] log folder nahi mila: {e}", flush=True)

        async def _clone_log_copy(sent_id):
            # v169: log folder na mile to bhi copy General me jayegi,
            # skip nahi hogi.
            if not (LOG_GROUP_ID
                    and isinstance(sent_id, int) and sent_id > 0):
                return
            _log_kw = ({"message_thread_id": _log_topic}
                       if _log_topic else {})
            try:
                await client.copy_message(
                    LOG_GROUP_ID, dest_id, sent_id, **_log_kw)
            except Exception as e:
                if _log_kw:
                    try:
                        await client.copy_message(
                            LOG_GROUP_ID, dest_id, sent_id)
                        return
                    except Exception as e2:
                        e = e2
                print(f"[CLONE] log-group copy fail: {e}", flush=True)
        # STEP 3: same folders naye group me (General = 1, pehle se hota hai)
        # v149: channel dest par topic nahi banta — dest_tid None matlab
        # plain send (header + pin se folder alag dikhega).
        dest_map = {1: None} if dest_channel else {1: 1}
        if dest_channel and topics:
            for _tid149, _ in topics:
                dest_map[_tid149] = None
        if topics and not dest_channel:
            # v103: reuse wale group me pehle se bane folders dobara mat banao.
            _existing = {}
            if dest_override:
                # v180: bot raw folder list na padh paye to owner/saved
                # mapping se pehle bane folders reuse honge, duplicate nahi.
                _existing = await _list_dest_topics_any180(userbot, dest_id)
            for tid, ttitle in topics:
                if tid == 1:
                    continue
                if only_topic and ttitle.lower() != only_topic.lower():
                    continue  # v72: sirf chuna hua folder hi dest me banao
                if cancel_event.is_set():
                    break
                if ttitle.lower() in _existing:
                    dest_map[tid] = _existing[ttitle.lower()]
                    continue
                new_tid = await _create_dest_topic180(
                    userbot, dest_id, ttitle,
                    bot_only=_public_no_login180)  # v180: Bot API folder
                if not new_tid:  # v179: ek baar aur try
                    await asyncio.sleep(2)
                    new_tid = await _create_dest_topic180(
                        userbot, dest_id, ttitle,
                        bot_only=_public_no_login180)
                if new_tid:
                    dest_map[tid] = new_tid
                elif _public_no_login180:
                    # v180: bina-login raste par folder na bane to files
                    # General me dhair nahi hongi — bot admin/Topics ki
                    # saaf wajah dekar copy shuru hone se pehle roko.
                    _clone_clear_resume(uid)
                    await message_reply(
                        status_msg,
                        f"❌ **Destination folder `{ttitle}` nahi ban paya.**\n"
                        "Destination group me **Topics ON** rakho aur is bot "
                        "ko **admin (Manage Topics permission)** banao, phir "
                        "dobara chalao. Abhi koi file copy nahi hui.")
                    return
                else:
                    print(f"[CLONE] v179 folder '{ttitle}' dest me nahi bana — is folder ki files General me jayengi", flush=True)
                    await safe_edit(
                        status_msg,
                        f"⚠️ Folder `{ttitle}` destination me nahi ban paya — "
                        "is folder ki files General me jayengi, baaki folders "
                        "apne-apne folder me hi jayenge.")
                    dest_map[tid] = 1
        # v95 PIN-COPY: source ke pinned IDs ek baar nikalo.
        _pinned_ids = await _get_pinned_ids(userbot, src_chat)
        _pinned_n = 0
        _hdr_state = {"n": 0}  # v149: channel me pin hue folder headers
        copied = failed = skipped = 0
        _clone_skip_empty181 = 0  # v181: skip wajah counters
        _clone_skip_dup181 = 0
        _failed_ids = []  # v143
        # v109: dest topic card ke counts ke liye BatchStats.
        _cstats = BatchStats(_total_ids, uid=uid)  # v173
        _clone_folder = {"name": ""}
        async def _clone_heartbeat():  # v200: card live update BAND
            while not cancel_event.is_set():
                await asyncio.sleep(60)
                _cstats.done = copied + failed + skipped
                _cstats.ok, _cstats.fail, _cstats.skipped = copied, failed, skipped
                _cstats.folder = _clone_folder["name"]
        _clone_hb = asyncio.create_task(_clone_heartbeat())
        _dprog = None  # v109: dest topic ka per-file progress card
        _dmprog = None  # v137: DM progress card band hai — hamesha None (sirf dest card chalega)
        # v135: folder-copy wala hissa ab ek function hai,
        # taaki har window ke buckets par wahi same code chale.
        async def _make_dest_card(_tid, _label):
            """Dest folder (topic) me per-file progress card banao.
            v204: PER_FILE_CARD=0 (default) par skip — har file par card
            banana/mitana/edit karna FloodWait badhata tha. Chahiye to
            env PER_FILE_CARD=1 set karo.
            v138 FIX: pehle sirf send_message(reply_to=...) ek try tha —
            wo fail (jaise General me reply na ho paye) to card banta hi
            nahi tha aur koi error bhi nahi dikhta tha, isiliye user ko
            folder me status bar kabhi dikha hi nahi. Ab pehle wahi
            raw rasta jo files bhejne me kaam karta hai
            (InputReplyToMessage), phir reply, phir plain send —
            card pakka banega, aur har fail log me dikhega."""
            if not PER_FILE_CARD:
                return None
            # v169: channel dest par topic/header reply nahi — plain
            # card seedha channel me banega. Folder (group topic) par
            # purana raw reply wala rasta hi chalega.
            if _tid and not dest_channel:
                try:
                    from pyrogram import raw as _rawc
                    import random as _randc
                    _res = await userbot.invoke(_rawc.functions.messages.SendMessage(
                        peer=dest_peer, message=_label,
                        entities=[_rawc.types.MessageEntityBold(
                            offset=0,
                            length=len(_label.encode("utf-16-le")) // 2)],
                        random_id=_randc.randint(1, 2**63 - 1),
                        reply_to=_rawc.types.InputReplyToMessage(
                            reply_to_msg_id=int(_tid), top_msg_id=int(_tid))))
                    _mid = _updates_msg_id(_res)
                    if _mid:
                        _cm = await userbot.get_messages(dest_id, _mid)
                        if _cm and not getattr(_cm, "empty", False):
                            return _cm
                except Exception as e:
                    print(f"[CLONE] dest card raw fail (tid={_tid}): {e}", flush=True)
                try:
                    return await userbot.send_message(
                        dest_id, f"**{_label}**", reply_to_message_id=_tid)
                except Exception as e:
                    print(f"[CLONE] dest card reply fail (tid={_tid}): {e}", flush=True)
            try:
                return await userbot.send_message(dest_id, f"**{_label}**")
            except Exception as e:
                print(f"[CLONE] dest card plain fail: {e}", flush=True)
            return None
        async def _copy_buckets(_buckets, _ordered):
            nonlocal copied, failed, skipped, _pinned_n, _dprog, _dmprog, _fwd_blocked179, _clone_skip_empty181, _clone_skip_dup181  # v179/v181

            async def _clone_direct182(_cur_m, m, info, dest_tid, fname, key):
                """v182: folder copy me download se pehle SAARE direct
                raste, channel wale order me:
                1) copy_message (file_id cached-media, dest topic me)
                2) send_cached_media (file_id direct, dest topic me)
                3) transfer (userbot -> bot PM -> bot copy dest topic me)
                4) raw InputMedia file_id (purana rasta)
                Bulk forward folder level par isse pehle ho chuka hota hai.
                Source protected ho tab bhi ye raste pehle try honge —
                pehle se maan kar download par nahi jayenge. Koi rasta
                protected wajah se fail ho to wahi rasta baaki files par
                baar-baar try nahi hoga, lekin baaki raste chalenge.
                Saare fail hon to wajah console + card + ek DM note me
                (har folder ki pehli aisi file par) saaf dikhegi, phir
                caller download+upload karega (aakhri rasta).
                Returns sent_id/True ya None."""
                _kind182 = info.get("real_kind") or info.get("kind")
                _fid182 = info.get("dl_file_id") or info.get("file_id")
                _cap182 = ""
                if info.get("caption") and _kind182 not in (
                        "sticker", "video_note"):
                    _cap182 = _clip_caption(_bold_text(info["caption"]))
                _thread182 = (int(dest_tid)
                              if dest_tid and dest_tid != 1 else None)
                _reasons182 = []
                _protected182 = (
                    "FORWARDS_RESTRICTED", "FORWARD_RESTRICTED",
                    "CHAT_FORWARDS", "RESTRICTED_CONTENT",
                    "CONTENT_RESTRICTED", "PROTECTED_CONTENT",
                    "NO_FORWARDS")

                async def _try182(_name182, _factory182, _err182=None):
                    if _name182 in _direct_dead182:
                        _reasons182.append(
                            f"{_name182}: protected wajah se band hai")
                        return None
                    for _att182 in range(2):
                        if cancel_event.is_set():
                            return None
                        try:
                            _res182 = await _factory182()
                        except FloodWait as _fw182:
                            # v182: FloodWait par download par mat giro —
                            # wait karke wahi direct rasta dobara try karo
                            _gap_flood(uid)
                            _set_activity(
                                _cstats,
                                f"⏳ FloodWait {_fw182.value}s — direct "
                                f"copy ({_name182}) ruka hai")
                            await _update_batch_status(
                                status_msg, _cstats, force=True,
                                title="FOLDER COPY", skip_folder=True)
                            if _att182 == 0 and await _flood_sleep(
                                    _fw182.value, cancel_event,
                                    stats=_cstats):
                                continue
                            _reasons182.append(
                                f"{_name182}: FloodWait {_fw182.value}s")
                            return None
                        except Exception as _e182:
                            _txt182 = f"{type(_e182).__name__}: {_e182}"
                            _reasons182.append(f"{_name182}: {_txt182}")
                            if any(_t182 in _txt182.upper()
                                   for _t182 in _protected182):
                                _direct_dead182.add(_name182)
                                print(f"[CLONE] v182 direct rasta "
                                      f"'{_name182}' protected wajah se "
                                      f"band: {_txt182}", flush=True)
                            return None
                        if _res182:
                            info["delivered_fast"] = True
                            print(f"[CLONE] v182 direct ({_name182}) "
                                  f"copy • ID {m.id} folder '{fname}'",
                                  flush=True)
                            _set_activity(
                                _cstats,
                                f"⚡ Direct copy ho gaya ({_name182})")
                            return (getattr(_res182, "id", None)
                                    or _res182)
                        _why182 = ("; ".join(_err182)
                                   if _err182 else "khali jawab")
                        _reasons182.append(f"{_name182}: {_why182}")
                        if any(_t182 in _why182.upper()
                               for _t182 in _protected182):
                            _direct_dead182.add(_name182)
                        return None
                    return None

                # 1) copy_message — channel wala file_id cached-media rasta
                async def _route_copy182():
                    _copy182 = getattr(_cur_m, "copy", None)
                    if _copy182 is not None:
                        return await _copy182(
                            dest_id,
                            caption=_cap182 or None,
                            parse_mode=(enums.ParseMode.HTML
                                        if _cap182 else None),
                            message_thread_id=_thread182)
                    return await userbot.copy_message(
                        dest_id, src_chat, m.id,
                        caption=_cap182 or None,
                        parse_mode=(enums.ParseMode.HTML
                                    if _cap182 else None),
                        message_thread_id=_thread182)
                _ok182 = await _try182("copy", _route_copy182)
                if _ok182:
                    return _ok182
                if not _fid182:
                    _reasons182.append("file_id: message me file_id nahi mila")
                else:
                    # 2) file_id direct send (cached media, dest topic me)
                    async def _route_cached182():
                        return await userbot.send_cached_media(
                            dest_id, _fid182, caption=_cap182,
                            parse_mode=(enums.ParseMode.HTML
                                        if _cap182 else None),
                            message_thread_id=_thread182)
                    _ok182 = await _try182("file_id", _route_cached182)
                    if _ok182:
                        return _ok182
                    # 3) transfer — bot dest topic me copy karega
                    if userbot is not client:
                        _terr182 = []
                        async def _route_transfer182():
                            return await _transfer_fast(
                                client, userbot, dest_id, None, None,
                                _kind182, _fid182, _cap182, info,
                                dest_thread_id=_thread182,
                                err_out=_terr182)
                        _ok182 = await _try182(
                            "transfer", _route_transfer182, _terr182)
                        if _ok182:
                            return _ok182
                    # 4) raw media direct (purana rasta, ab aakhri direct)
                    _rerr182 = []
                    async def _route_raw182():
                        return await _raw_send_to_topic(
                            userbot, dest_peer, dest_tid, _kind182,
                            file_id=_fid182,
                            caption=info.get("caption") or "", info=info,
                            prog_msg=_dprog, stats=_cstats, dm_prog=None,
                            err_out=_rerr182)
                    _ok182 = await _try182("raw", _route_raw182, _rerr182)
                    if _ok182:
                        return _ok182
                # Saare direct raste fail — wajah chup-chaap nahi rahegi
                _full182 = " | ".join(_reasons182)
                print(f"[CLONE] v182 direct saare raste fail ID {m.id} "
                      f"folder '{fname}': {_full182} — download+upload "
                      "chalega (aakhri rasta)", flush=True)
                if key not in _direct_reason_folders182:
                    _direct_reason_folders182.add(key)
                    _short182 = " | ".join(
                        _r182[:70] for _r182 in _reasons182)
                    _set_activity(
                        _cstats,
                        f"⚠️ Folder '{fname}' direct fail: {_short182} "
                        "— download se copy hoga")
                    _cstats.done = copied + failed + skipped
                    _cstats.ok, _cstats.fail, _cstats.skipped = (
                        copied, failed, skipped)
                    await _update_batch_status(
                        status_msg, _cstats, force=True,
                        title="FOLDER COPY", skip_folder=True)
                    await message_reply(
                        status_msg,
                        f"⚠️ **Folder `{fname}` me direct copy nahi hua** "
                        f"(pehli file ID `{m.id}`)\n"
                        f"Wajah: `{_short182}`\n"
                        "Bulk forward + copy/file_id + transfer + raw — "
                        "saare direct raste try ho gaye, isliye is folder "
                        "ki files ab **download+upload** se jayengi. "
                        "Source protected (Restrict Saving ON) ho to "
                        "Telegram direct copy rok deta hai, tab download "
                        "hi ek rasta hai.")
                else:
                    _set_activity(
                        _cstats,
                        "📥 Direct nahi hua, download chal raha hai...")
                return None

            async def _copy_one_clone174(m, dest_tid, fname, key):
                """v174: ek file apni numberwise jagah par hi jayegi.
                Fail ho to wahi ruk kar limited retry; aakhir me ghusa
                kar order kabhi nahi bigdega. Returns (status, gap)."""
                nonlocal _dprog, _pinned_n
                _cur_m = m
                for _try174 in range(1, ORDER_RETRY_ATTEMPTS + 1):
                    if cancel_event.is_set():
                        return "cancel", 0
                    if key in _skipset:
                        return "skip", 0
                    await _wait_if_paused(uid, cancel_event)
                    if _try174 > 1:
                        _set_activity(
                            _cstats,
                            f"🔁 File {m.id} fail, dobara try ho raha hai "
                            f"({_try174}/{ORDER_RETRY_ATTEMPTS})")
                        await _update_batch_status(
                            status_msg, _cstats, force=True,
                            title="FOLDER COPY", skip_folder=True)
                        await asyncio.sleep(2)
                        try:
                            _fresh174 = await userbot.get_messages(src_chat, m.id)
                            if _fresh174 and not getattr(_fresh174, "empty", False):
                                _cur_m = _fresh174
                        except Exception as _fresh_e174:
                            print(f"[ORDER-RETRY] clone msg {m.id} fresh fetch fail: {_fresh_e174}", flush=True)
                    info = _info_from_msg(_cur_m, m.id)
                    if info is None:
                        return "skip", 0
                    try:
                        if info.get("kind") == "text":
                            _sent_id = await _clone_send_text(
                                userbot, dest_peer, dest_tid, info["text"])
                            if _sent_id:
                                await _clone_log_copy(_sent_id)
                                if m.id in _pinned_ids and isinstance(_sent_id, int):
                                    if await _pin_delivered(userbot, client, dest_id, _sent_id):
                                        _pinned_n += 1
                                return "ok", 0
                            raise RuntimeError("text send fail")
                        _cstats.done = copied + failed + skipped
                        _cstats.ok, _cstats.fail, _cstats.skipped = copied, failed, skipped
                        _cstats.folder = fname
                        if _try174 == 1:
                            if _dprog is not None:
                                try:
                                    await _dprog.delete()
                                except Exception:
                                    pass
                            _dprog = await _make_dest_card(
                                dest_tid, f"⏳ File: {info.get('file_name') or m.id}")
                        elif _dprog is not None:
                            await safe_edit(
                                _dprog,
                                f"🔁 File {m.id} fail, dobara try ho raha hai "
                                f"({_try174}/{ORDER_RETRY_ATTEMPTS})")
                        ok = None
                        # v192 CACHE HIT: cache se turant, direct
                        # chain/download skip. Bot dest me na bhej
                        # paye to purana rasta chalega.
                        _ce192 = None
                        if info.get("kind") not in ("text", "too_big"):
                            _ce192 = _cache_lookup(info)
                        if _ce192:
                            try:
                                _cs192 = await _send_by_file_id(
                                    client, dest_id,
                                    _ce192.get("kind") or info["kind"],
                                    _ce192["file_id"],
                                    _clip_caption(_bold_text(
                                        info.get("caption") or ""))
                                    if info.get("caption") else "",
                                    info,
                                    topic_id=(dest_tid if dest_tid
                                              and dest_tid != 1 else None))
                                ok = getattr(_cs192, "id", None) or True
                                info["delivered_fast"] = True
                                print(f"[CACHE] cache se mila clone "
                                      f"msg {m.id} — download skip",
                                      flush=True)
                                _set_activity(
                                    _cstats,
                                    f"⚡ Cache se mila • ID {m.id}")
                            except Exception as _cfe192:
                                print(f"[CACHE] clone cache send fail "
                                      f"msg {m.id}: {_cfe192} — purana "
                                      "rasta chalega", flush=True)
                                _cache_drop(info)
                                ok = None
                        _fid = info.get("dl_file_id") or info.get("file_id")
                        # v182: pehle sirf ek raw file_id try hota tha,
                        # fail hote hi download — channel wale copy/
                        # cached-media/transfer raste clone me the hi
                        # nahi. Ab poori direct chain pehle chalegi,
                        # download sabse aakhri rasta hai.
                        if not ok:  # v192: cache hit ho to chain skip
                            ok = await _clone_direct182(
                                _cur_m, m, info, dest_tid, fname, key)
                        if not ok:
                            if info.get("kind") == "too_big":
                                raise RuntimeError("bahut badi file, direct bhi nahi gayi")
                            fp = await download_file(
                                userbot, info, _dprog, _cstats, uid, client,
                                _dmprog, cancel_event=cancel_event)
                            if not fp:
                                raise RuntimeError("download fail")
                            try:
                                ok = await _raw_send_to_topic(
                                    userbot, dest_peer, dest_tid, info["kind"],
                                    file_path=fp,
                                    caption=info.get("caption") or "", info=info,
                                    prog_msg=_dprog, stats=_cstats, dm_prog=_dmprog)
                            finally:
                                if info.get("tmpdir"):
                                    shutil.rmtree(info["tmpdir"], ignore_errors=True)
                            if not ok:
                                raise RuntimeError("upload fail")
                        await _clone_log_copy(ok if isinstance(ok, int) else None)
                        if _dprog is not None:
                            await safe_edit(_dprog, f"✅ Ho gaya • {info.get('file_name') or m.id}")
                        _sent_id = ok if isinstance(ok, int) else None
                        if m.id in _pinned_ids and _sent_id:
                            if await _pin_delivered(userbot, client, dest_id, _sent_id):
                                _pinned_n += 1
                        return "ok", (0.3 if info.get("delivered_fast")
                                      else 1.0)  # v182: direct par chhota gap
                    except Exception as _copy_e174:
                        if info.get("tmpdir"):
                            shutil.rmtree(info["tmpdir"], ignore_errors=True)
                        print(f"[ORDER-RETRY] clone msg {m.id} try {_try174}/{ORDER_RETRY_ATTEMPTS} fail: {_copy_e174}", flush=True)
                        if _try174 >= ORDER_RETRY_ATTEMPTS:
                            _set_activity(
                                _cstats,
                                f"❌ File {m.id} reh gayi — report me ID milegi, "
                                "agli file numberwise chalegi")
                            await _update_batch_status(
                                status_msg, _cstats, force=True,
                                title="FOLDER COPY", skip_folder=True)
                            if _dprog is not None:
                                await safe_edit(
                                    _dprog,
                                    f"❌ File reh gayi • ID `{m.id}`")
                            return "fail", 1.0
                return "fail", 1.0

            for key in _ordered:
                msgs = _buckets.get(key, [])
                if not msgs:
                    continue
                if key in _skipset:
                    skipped += len(msgs)
                    continue
                dest_tid = dest_map.get(key, 1)
                fname = topic_titles.get(key, "General") if key != 1 else "General"
                CLONE_CUR_FOLDER[uid] = (key, fname)
                _clone_folder["name"] = fname  # v163
                if _ctrl_msg is not None and _ctrl_state.get("key") != key:
                    _ctrl_state["key"] = key
                    try:
                        await _ctrl_msg.edit_text(
                            f"🎛 **Clone control**\n"
                            f"Abhi chal raha folder: `{fname}`\n\n"
                            "Skip karna ho to button dabao — ye folder ruk kar agla folder shuru ho jayega.",
                            parse_mode=enums.ParseMode.MARKDOWN,
                            reply_markup=InlineKeyboardMarkup([
                                [InlineKeyboardButton("⏭️ Skip current folder", callback_data="skipfolder")],
                            ]),
                        )
                    except Exception:
                        pass
                _cstats.folder = fname  # v173
                _cstats.done = copied + failed + skipped
                _cstats.ok, _cstats.fail, _cstats.skipped = copied, failed, skipped
                _set_activity(_cstats, f"📂 Folder '{fname}' copy ho raha hai...")
                await _update_batch_status(status_msg, _cstats, force=True,
                                           title="FOLDER COPY", skip_folder=True)  # v173
                # v174: folder ke andar files pakka numberwise
                _folder_msgs = sorted(list(msgs), key=lambda _mm: _mm.id)
                # v173 PUBLIC GROUP FAST FORWARD: source public hai (username
                # wala group/channel) to folder ki files 50-50 ke hisso me
                # direct forward hongi — jaise channel me hota hai, download
                # bilkul nahi. Fail/partial/FloodWait par baaki files neeche
                # wale direct-first + download raste se jayengi, kaam atkega nahi.
                _bulk_done173 = set()
                if (not _src_public173 or _fwd_blocked179) \
                        and key not in _bulk_skip_folders182:
                    # v182: bulk kyun skip hua, wajah saaf — per-file
                    # direct chain phir bhi pehle chalegi, download aakhri hai
                    _bulk_skip_folders182.add(key)
                    _bwhy182 = ("source protected hai, bulk forward band hai"
                                if _fwd_blocked179 else
                                "source public nahi pehchana gaya")
                    print(f"[CLONE] v182 bulk forward skip folder "
                          f"'{fname}': {_bwhy182} — per-file direct "
                          "chain chalegi", flush=True)
                    _set_activity(
                        _cstats,
                        f"⚠️ Folder '{fname}' bulk forward skip "
                        f"({_bwhy182}) — file_id direct try hoga")
                    await _update_batch_status(
                        status_msg, _cstats, force=True,
                        title="FOLDER COPY", skip_folder=True)
                if _src_public173 and not _fwd_blocked179 and not cancel_event.is_set():  # v179
                    _s173 = get_settings(uid)
                    _plain173 = not any([
                        _s173.get("rename_tag"), _s173.get("caption"),
                        _s173.get("replace_words"), _s173.get("remove_words"),
                        _s173.get("pdf_wm"), _s173.get("video_wm"),
                        _s173.get("upload_as_doc")])
                    _elig173 = sorted(
                        [m for m in _folder_msgs
                         if (m.media or m.text)
                         and not _dedup_seen(_dedup_k, m.id)],
                        key=lambda _mm: _mm.id)  # v174: numberwise forward
                    if not _plain173 and _elig173 \
                            and key not in _bulk_skip_folders182:
                        # v182: settings lagi hon to bulk forward caption
                        # badal nahi sakta, isliye skip — wajah saaf dikhe
                        _bulk_skip_folders182.add(key)
                        print(f"[CLONE] v182 bulk forward skip folder "
                              f"'{fname}': settings lagi hain — per-file "
                              "direct chain chalegi", flush=True)
                        _set_activity(
                            _cstats,
                            f"⚠️ Folder '{fname}' bulk skip (settings "
                            "lagi hain) — file_id direct try hoga")
                        await _update_batch_status(
                            status_msg, _cstats, force=True,
                            title="FOLDER COPY", skip_folder=True)
                    if _plain173 and len(_elig173) >= 1:  # v179: 1 file bhi direct forward, ek-ek card wala slow rasta nahi
                        _fwd_kw173 = {}
                        if dest_tid and dest_tid != 1:
                            _fwd_kw173["message_thread_id"] = dest_tid
                        for _bs in range(0, len(_elig173), 50):
                            if cancel_event.is_set() or key in _skipset:
                                break
                            await _wait_if_paused(uid, cancel_event)
                            _bchunk = _elig173[_bs:_bs + 50]
                            _bids = [m.id for m in _bchunk]
                            try:
                                try:
                                    _bsent = await userbot.forward_messages(
                                        dest_id, _src_fwd179, _bids,  # v179
                                        hide_sender_name=True, **_fwd_kw173)
                                except FloodWait as _bfw:
                                    _gap_flood(uid)
                                    _set_activity(_cstats, f"⏳ FloodWait {_bfw.value}s — folder '{fname}' ruka hai")
                                    await _update_batch_status(
                                        status_msg, _cstats, force=True,
                                        title="FOLDER COPY", skip_folder=True)
                                    if not await _flood_sleep(_bfw.value, cancel_event, stats=_cstats):
                                        raise
                                    _bsent = await userbot.forward_messages(
                                        dest_id, _src_fwd179, _bids,  # v179
                                        hide_sender_name=True, **_fwd_kw173)
                            except Exception as _be:
                                # v179: wajah chup-chaap nahi — console +
                                # card dono par saaf dikhegi. Protected
                                # source ho to baaki folders me bulk
                                # forward baar-baar try karke timepass
                                # nahi hoga, seedha direct/download chalega.
                                _be_txt179 = f"{type(_be).__name__}: {_be}"
                                print(f"[CLONE] v179 public fast forward fail folder '{fname}': {_be_txt179} — ek-ek direct/download rasta chalega", flush=True)
                                # v182: sirf asli protected error par bulk
                                # band karo — pehle "FORWARD" shabd wali
                                # har galti protected maan li jati thi.
                                # Bulk band hone par bhi file_id direct
                                # raste pehle try honge, download aakhri hai.
                                if any(_k182 in str(_be).upper() for _k182 in
                                       ("FORWARDS_RESTRICTED",
                                        "FORWARD_RESTRICTED",
                                        "CHAT_FORWARDS",
                                        "RESTRICTED_CONTENT",
                                        "CONTENT_RESTRICTED",
                                        "PROTECTED_CONTENT",
                                        "NO_FORWARDS")):
                                    _fwd_blocked179 = True
                                    _set_activity(_cstats, f"🔒 Bulk forward band hai ({_be_txt179[:70]}) — file_id direct try hoga, fail par download")
                                else:
                                    _set_activity(_cstats, f"⚠️ Bulk forward fail ({_be_txt179[:80]}) — file_id direct try hoga")
                                _cstats.done = copied + failed + skipped
                                _cstats.ok, _cstats.fail, _cstats.skipped = copied, failed, skipped
                                await _update_batch_status(
                                    status_msg, _cstats, force=True,
                                    title="FOLDER COPY", skip_folder=True)
                                break
                            _bsent_list = _bsent if isinstance(_bsent, list) else [_bsent]
                            if len(_bsent_list) < len(_bids):
                                # v174 ORDER FIX: aadha forward dest me
                                # chhod kar bachi file baad me mat ghusao.
                                # Aadhe message hatao, phir neeche wahi
                                # folder ek-ek numberwise chalega. Delete
                                # na ho to pakke pehchane source ID dedup
                                # mark karo taaki duplicate na aaye.
                                print(f"[CLONE] v174 fast forward aadha ({len(_bsent_list)}/{len(_bids)}) folder '{fname}' — order ke liye ek-ek jayega", flush=True)
                                _set_activity(_cstats, f"🔁 Folder '{fname}' aadha forward hua, numberwise ek-ek try ho raha hai...")
                                await _update_batch_status(
                                    status_msg, _cstats, force=True,
                                    title="FOLDER COPY", skip_folder=True)
                                _partial_ids174 = [getattr(_x, "id", None)
                                                   for _x in _bsent_list
                                                   if isinstance(getattr(_x, "id", None), int)]
                                _partial_deleted174 = False
                                if _partial_ids174:
                                    try:
                                        await userbot.delete_messages(
                                            dest_id, _partial_ids174)
                                        _partial_deleted174 = True
                                    except Exception as _del_e174:
                                        print(f"[CLONE] aadhe message delete fail: {_del_e174}", flush=True)
                                if not _partial_deleted174:
                                    # v175: file pehchan se mark karo,
                                    # ek-ek raste par duplicate na aaye
                                    _identified175 = _forwarded_source_ids(
                                        _bsent_list, _bchunk)
                                    for _src_id174 in _identified175:
                                        if _src_id174 in _bids and _src_id174 not in _bulk_done173:
                                            _dedup_mark(_dedup_k, _src_id174)
                                            _bulk_done173.add(_src_id174)
                                            copied += 1
                                break
                            for _bm in _bchunk:
                                _dedup_mark(_dedup_k, _bm.id)
                                _job_mark(_dedup_k, _bm.id, "copied")  # v192
                                _bulk_done173.add(_bm.id)
                            copied += len(_bchunk)
                            _set_activity(_cstats, f"⚡ Public fast forward — folder '{fname}' se {len(_bchunk)} file gayi")
                            _cstats.done = copied + failed + skipped
                            _cstats.ok, _cstats.fail, _cstats.skipped = copied, failed, skipped
                            await _update_batch_status(
                                status_msg, _cstats, force=True,
                                title="FOLDER COPY", skip_folder=True)
                            # log-group copy bhi bulk me (ek-ek copy slow tha)
                            _bsent_ids = [getattr(x, "id", None) for x in _bsent_list]
                            if LOG_GROUP_ID:
                                _log_ids173 = [x for x in _bsent_ids
                                               if isinstance(x, int) and x > 0]
                                if _log_ids173:
                                    try:
                                        _lkw173 = ({"message_thread_id": _log_topic}
                                                   if _log_topic else {})
                                        try:
                                            await client.forward_messages(
                                                LOG_GROUP_ID, dest_id, _log_ids173,
                                                hide_sender_name=True, **_lkw173)  # v179
                                        except Exception:
                                            if not _lkw173:
                                                raise
                                            await client.forward_messages(
                                                LOG_GROUP_ID, dest_id, _log_ids173,
                                                hide_sender_name=True)  # v179
                                    except Exception as _le173:
                                        print(f"[CLONE] v173 log bulk copy fail: {_le173}", flush=True)
                            for _srcm, _dstid in zip(_bchunk, _bsent_ids):
                                if _srcm.id in _pinned_ids and isinstance(_dstid, int):
                                    if await _pin_delivered(userbot, client, dest_id, _dstid):
                                        _pinned_n += 1
                            _gap_ok(uid)
                            if _bs + 50 < len(_elig173):
                                await asyncio.sleep(PUBLIC_GAP + _gap_extra(uid))
                for _fi, m in enumerate(_folder_msgs, 1):
                    if cancel_event.is_set():
                        break
                    # v176: khali/ho-chuki file par pause/gap ka wait nahi —
                    # pehle verify, turant skip, phir asli file par gap lagega
                    if key in _skipset:
                        # v136: user ne ye folder skip kar diya — is
                        # folder ke bache hue messages skipped gino
                        # aur agle folder par jao.
                        skipped += (len(_folder_msgs) - _fi + 1)
                        break
                    if m.id in _bulk_done173:  # v173: fast forward se ja chuki
                        continue
                    if _is_empty_msg176(m):  # v176: khali/service turant skip
                        skipped += 1
                        _clone_skip_empty181 += 1  # v181
                        _cstats.skipped = skipped
                        _cstats.skip_empty = _clone_skip_empty181  # v181
                        _set_activity(
                            _cstats,
                            f"⏭️ Khali ID skip ho rahe hain (kul skip {skipped})")
                        continue
                    # v139: pehle se copy hua ID dobara mat copy karo
                    if _dedup_seen(_dedup_k, m.id) or \
                            _job_state(_dedup_k, m.id) == "copied":  # v192
                        _job_mark(_dedup_k, m.id, "copied")  # v192
                        skipped += 1
                        _clone_skip_dup181 += 1  # v181: duplicate skip
                        _cstats.skip_duplicate = _clone_skip_dup181  # v181
                        continue
                    await _wait_if_paused(uid, cancel_event)  # v142 /pause
                    if _gap_extra(uid):  # v144: clone me bhi smart gap
                        await asyncio.sleep(min(_gap_extra(uid), 3.0))
                    # v174: fail par wahi file wahi jagah retry hogi;
                    # agli file tabhi chalegi jab ye ho jaye ya limited
                    # retry ke baad reh gayi ghoshit ho jaye.
                    if _job_state(_dedup_k, m.id) is None:  # v192
                        _job_mark(_dedup_k, m.id, "pending")
                    _job_mark(_dedup_k, m.id, "uploading")  # v192
                    _status174, _gap174 = await _copy_one_clone174(
                        m, dest_tid, fname, key)
                    if _status174 == "cancel":
                        break
                    if _status174 == "ok":
                        copied += 1
                        _dedup_mark(_dedup_k, m.id)
                        _job_mark(_dedup_k, m.id, "copied")  # v192
                    elif _status174 == "skip":
                        skipped += 1
                        _job_mark(_dedup_k, m.id, "skipped")  # v192
                    else:
                        failed += 1
                        _job_mark(_dedup_k, m.id, "failed")  # v192
                        if m.id not in _failed_ids:
                            _failed_ids.append(m.id)
                    # v173 SMART GAP: direct copy gayi ho to sirf 0.3s,
                    # download+upload wali par 1s — FloodWait aaya ho to
                    # smart gap extra jud jayega, bot fasega nahi.
                    if _gap174:  # v174
                        await asyncio.sleep(_gap174 + _gap_extra(uid))
                if cancel_event.is_set():
                    break
        # v135 PIPELINE LOOP: window lao -> bucket karo -> copy karo,
        # aur copy ke dauraan agla window peeche read hota rahe
        # (prefetch). Har folder ke andar order oldest-first hi
        # rahega, kyunki windows hamesha badhte hue ID par chalte
        # hain aur har bucket ID se sort hota hai.
        # v136: SKIP-FOLDER control — alag message par button, taaki
        # status edits se takraye nahi. Jo folder chal raha hoga use
        # skip karke agla folder shuru ho jayega.
        async def _channel_folder_flow():
            """v149: group -> channel systematic folder mode.
            Pehle poori range scan karke har folder ke message IDs
            alag karo, phir ek-ek folder: pehle folder ka naam
            channel me likho + pin karo, phir us folder ki saari
            files oldest-first bhejo. Channel me har folder apne
            pinned naam ke neeche saaf alag dikhega, mix nahi hoga."""
            nonlocal skipped, _clone_skip_empty181  # v181
            # Pehle se pinned headers — resume/rerun par dobara na bane
            _existing_headers = set()
            try:
                async for _pm in userbot.search_messages(
                        dest_id, filter=enums.MessagesFilter.PINNED, limit=200):
                    _pt = (getattr(_pm, "text", None) or "").strip()
                    if _pt.startswith("📂 "):
                        _existing_headers.add(
                            _pt.split("\n")[0][2:].strip().lower())
            except Exception as e:
                print(f"[HEADER] pinned list fail: {e}", flush=True)
            # STEP 1: scan — folder-wise ID buckets (sirf IDs, halka)
            _buckets_ids = {}
            _meta = {}
            # v174 ORDER FIX: purana priority mode folder/file order
            # badal deta tha. User ka order hai systematic numberwise,
            # isliye saved setting ho tab bhi priority reorder band.
            _prio = False
            _scan_seen = 0
            _scan_edit_t176 = 0.0  # v176: scan card edit throttle
            _ws = _lo
            while _ws <= _hi and not cancel_event.is_set():
                _wmsgs = await _fetch_window(_ws)
                # v176: hisse me aayi khali ID ek saath gin kar skip
                _empty_scan176 = 0
                if not only_topic:
                    _empty_scan176 = max(
                        0, min(_ws + 99, _hi) - _ws + 1 - len(_wmsgs))
                for _m in _wmsgs:
                    if _is_empty_msg176(_m):
                        if not only_topic:
                            _empty_scan176 += 1
                        continue
                    _tid = _clone_topic_key(_m)
                    if only_topic:
                        _tname = topic_titles.get(
                            _tid, "General" if _tid == 1 else "")
                        if _tname.lower() != only_topic.lower():
                            continue
                    _buckets_ids.setdefault(_tid, []).append(_m.id)
                    if _prio:
                        _meta[_m.id] = _export_meta(_m)
                    _scan_seen += 1
                if _empty_scan176:  # v176
                    skipped += _empty_scan176
                    _clone_skip_empty181 += _empty_scan176  # v181
                    _cstats.skipped = skipped
                    _cstats.skip_empty = _clone_skip_empty181  # v181
                    _set_activity(
                        _cstats,
                        f"⏭️ Khali ID skip ho rahe hain (kul skip {skipped})")
                if time.time() - _scan_edit_t176 > 5 or _ws + 100 > _hi:
                    _scan_edit_t176 = time.time()
                    await safe_edit(status_msg,
                        f"🔍 **Folders scan ho rahe hain...**\n"
                        f"Read: `{min(_ws + 99, _hi)}` / `{_hi}` IDs | "
                        f"Files mile: `{_scan_seen}` | ⏭️ Skip: `{skipped}`")
                _ws += 100
            _order = [1] + [tid for tid, _ in (topics or []) if tid != 1]
            for _k in _buckets_ids:
                if _k not in _order:
                    _order.append(_k)
            if _prio:
                # v151 priority: chhota folder pehle pura ho jaye
                _order.sort(key=lambda _k: sum(
                    (_meta.get(i, (None, None, 0))[2] or 0)
                    for i in _buckets_ids.get(_k, [])))
                print("[PRIORITY] mode ON — PDF/chhoti files pehle, "
                      "badi video baad me", flush=True)
            # STEP 2: folder-by-folder — header + pin, phir files
            for _key in _order:
                if cancel_event.is_set():
                    break
                _fids = sorted(_buckets_ids.get(_key, []))
                if _prio and _fids:
                    def _rank(_i):
                        _kind, _name, _size = _meta.get(_i, (None, None, 0))
                        _nm = (_name or "").lower()
                        if _kind == "text" or _nm.endswith(".pdf"):
                            return (0, _size or 0)
                        if _kind in ("document", "photo", "audio",
                                     "voice", "sticker", "animation"):
                            return (1, _size or 0)
                        return (2, _size or 0)
                    _fids.sort(key=_rank)
                if not _fids:
                    continue
                if _key in _skipset:
                    skipped += len(_fids)
                    continue
                _fname = (topic_titles.get(_key, "General")
                          if _key != 1 else "General")
                _pending = [i for i in _fids
                            if not _dedup_seen(_dedup_k, i)]
                if not _pending:
                    continue  # ye folder pehle hi ja chuka hai
                if _fname.lower() not in _existing_headers:
                    _hdr_text = (f"📂 {_fname}\n"
                                 f"━━━━━━━━━━━━━━\n{len(_fids)} files")
                    _hdr_id = None
                    for _sender in (client, userbot):
                        try:
                            # v167: folder header bhi bold (entity se,
                            # taaki folder naam ke special char na tootein)
                            _hm = await _sender.send_message(
                                dest_id, _hdr_text,
                                entities=[MessageEntity(
                                    type=enums.MessageEntityType.BOLD,
                                    offset=0,
                                    length=len(_hdr_text.encode(
                                        "utf-16-le")) // 2)])
                            _hdr_id = getattr(_hm, "id", None)
                            break
                        except Exception as e:
                            print(f"[HEADER] send fail ({_fname}): {e}",
                                  flush=True)
                    if _hdr_id:
                        if await _pin_delivered(userbot, client,
                                                dest_id, _hdr_id):
                            _hdr_state["n"] += 1
                        _existing_headers.add(_fname.lower())
                        print(f"[HEADER] folder header pin: {_fname} "
                              f"({len(_fids)} files)", flush=True)
                for _cs in range(0, len(_fids), 100):
                    if cancel_event.is_set():
                        break
                    if _key in _skipset:
                        skipped += max(0, len(_fids) - _cs - 100)
                        break
                    _chunk_ids = _fids[_cs:_cs + 100]
                    try:
                        _cmsgs = await userbot.get_messages(
                            src_chat, _chunk_ids)
                    except Exception as e:
                        print(f"[HEADER] folder chunk fetch fail: {e}",
                              flush=True)
                        continue
                    if _cmsgs is None:
                        continue
                    if not isinstance(_cmsgs, list):
                        _cmsgs = [_cmsgs]
                    _cmsgs = [m for m in _cmsgs
                              if m and not getattr(m, "empty", False)]
                    if _prio:
                        _pos = {v: i for i, v in enumerate(_chunk_ids)}
                        _cmsgs.sort(key=lambda mm: _pos.get(mm.id, 0))
                    else:
                        _cmsgs.sort(key=lambda mm: mm.id)
                    if _cmsgs:
                        await _copy_buckets({_key: _cmsgs}, [_key])
                    await safe_edit(status_msg,
                        f"📂 **Folder:** `{_fname}`\n"
                        f"✅ Copied: `{copied}` | ❌ Failed: `{failed}` | "
                        f"⏭️ Skipped: `{skipped}`")
        _ctrl_state = {"key": None}
        try:
            _ctrl_msg = await client.send_message(
                uid,
                "🎛 **Clone control**\n"
                "Koi folder skip karna ho to neeche wala button dabao — "
                "jo folder abhi chal raha hoga wo skip hokar agla folder shuru ho jayega.",
                parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_control_kb(uid, skip_folder=True),  # v173
            )
        except Exception:
            _ctrl_msg = None
        if dest_channel and topics:
            # v149: folder-header mode — pipeline ki jagah folder flow
            await _channel_folder_flow()
            _wstart = _hi + 1
            _fetch_task = None
        else:
            _wstart = _lo
            _fetch_task = asyncio.create_task(_fetch_window(_wstart))
        _seen = 0
        _pipe_edit_t176 = 0.0  # v176: pipeline card edit throttle
        while _wstart <= _hi:
            if cancel_event.is_set():
                _fetch_task.cancel()
                break
            try:
                _wmsgs = await _fetch_task
            except asyncio.CancelledError:
                break
            _next = _wstart + 100
            if _next <= _hi:
                _fetch_task = asyncio.create_task(_fetch_window(_next))
            _wb = {}
            # v176: window (100 ID) me khali/deleted/service ek saath
            # gin kar skip — per-ID koi wait/retry nahi, card par dikhega
            _empty_win176 = 0
            if not only_topic:
                _empty_win176 = max(
                    0, min(_wstart + 99, _hi) - _wstart + 1 - len(_wmsgs))
            for _m in _wmsgs:
                if _is_empty_msg176(_m):
                    if not only_topic:
                        _empty_win176 += 1
                    continue  # deleted/khali ID — skipped hai, failed nahi
                if only_topic:
                    _tid = _clone_topic_key(_m)
                    _tname = topic_titles.get(_tid, "General" if _tid == 1 else "")
                    if _tname.lower() != only_topic.lower():
                        continue
                _wb.setdefault(_clone_topic_key(_m), []).append(_m)
                _seen += 1
            if _empty_win176:  # v176
                skipped += _empty_win176
                _clone_skip_empty181 += _empty_win176  # v181
                _cstats.skipped = skipped
                _cstats.skip_empty = _clone_skip_empty181  # v181
                _cstats.done = copied + failed + skipped
                _set_activity(
                    _cstats,
                    f"⏭️ Khali ID skip ho rahe hain ({_empty_win176} khali, "
                    f"kul skip {skipped})")
            for _k in _wb:
                _wb[_k].sort(key=lambda _mm: _mm.id)
            _word = [1] + [tid for tid, _ in (topics or []) if tid != 1]
            for _k in _wb:
                if _k not in _word:
                    _word.append(_k)
            if _wb:
                await _copy_buckets(_wb, _word)
            # v176: khali hisso par har window edit ka timepass nahi
            if time.time() - _pipe_edit_t176 > 5 or _next > _hi:
                _pipe_edit_t176 = time.time()
                await safe_edit(status_msg,
                    f"⚡ **Pipeline chal raha hai...**\n"
                    f"Read: `{min(_wstart + 99, _hi)}` / `{_hi}` IDs | Mile: `{_seen}`\n"
                    f"✅ Copied: `{copied}` | ❌ Failed: `{failed}` | ⏭️ Skipped: `{skipped}`")
            _wstart = _next
        _clone_clear_resume(uid)  # v173: normal khatam — auto-resume nahi
        if _lost:
            _lost_txt = ", ".join(f"`{a}-{b}`" for a, b in _lost)
            await message_reply(status_msg,
                f"⚠️ Ye windows 3 try ke baad bhi read nahi hue: {_lost_txt}\n"
                "Baaki sab copy ho gaya hai. Sirf inhi ranges ko dobara chala lena — "
                "koi video chup-chaap skip nahi hua, ye note isiliye diya hai.")
        if _ctrl_msg is not None:
            try:
                await _ctrl_msg.delete()
            except Exception:
                pass
        # Invite link (private group kholne ke liye)
        invite = None
        try:
            from pyrogram import raw as _raw
            inv = await userbot.invoke(_raw.functions.messages.ExportChatInvite(
                peer=dest_peer))
            invite = getattr(inv, "link", None)
        except Exception as e:
            print(f"[CLONE] invite link fail: {e}", flush=True)
        _filt = ""
        if only_topic:
            _filt += f"\n📂 Sirf folder: `{only_topic}`"
        if range_start is not None or range_end is not None:
            _filt += f"\n🔢 Range: `{range_start or 'shuru'}` - `{range_end or 'aakhri'}`"
        _dest_label = dest_title if (dest_override or dest_channel) else f"{src_title} Clone"
        _dest_word = "Dest channel" if dest_channel else ("Dest group" if dest_override else "Naya group")
        done_text = (f"✅ {_fancy(mode_label + ' complete!')}\n"
                     f"📦 {_dest_word}: `{_dest_label}`{_filt}\n"
                     f"📂 Folders: `{len(topic_titles) if topics else 1}`\n"
                     f"✅ Copied: `{copied}` | ❌ Failed: `{failed}` | ⏭️ Skipped: `{skipped}`")
        if skipped:  # v181: skip ki wajah completion report me saaf
            _cso181 = max(0, skipped - _clone_skip_empty181
                          - _clone_skip_dup181)
            _cparts181 = []
            if _clone_skip_empty181:
                _cparts181.append(f"khali/deleted `{_clone_skip_empty181}`")
            if _clone_skip_dup181:
                _cparts181.append(
                    f"duplicate (pehle copy) `{_clone_skip_dup181}`")
            if _cso181:
                _cparts181.append(f"dusra/folder `{_cso181}`")
            done_text += "\n⏭ Skip wajah: " + " • ".join(_cparts181)
        if _pinned_n:
            done_text += f"\n📌 Pinned copy hue: `{_pinned_n}`"
        if dest_channel and _hdr_state["n"]:
            done_text += f"\n📂 Folder headers pin hue: `{_hdr_state['n']}`"
        if invite:
            done_text += f"\n🔗 Invite: {invite}"
        # v173: completion report me total time bhi
        done_text += (f"\n⌛ Total time: "
                      f"`{time_formatter(int(time.time() - _clone_start173) * 1000)}`")
        if _failed_ids:  # v174: reh gayi files report me saaf, numberwise
            _failed_sorted174 = sorted({int(x) for x in _failed_ids})
            _shown174 = ", ".join(str(x) for x in _failed_sorted174[:20])
            if len(_failed_sorted174) > 20:
                _shown174 += f" ... (+{len(_failed_sorted174) - 20} aur, poori list neeche)"
            done_text += f"\n❌ Reh gayi file IDs: `{_shown174}`"
        done_text += await _verify_finish(client, uid)  # v193
        if cancel_event.is_set():
            done_text = "🛑 **Clone stopped.**\n" + done_text
        _done_rows173 = [[InlineKeyboardButton("🚀 Naya Copy Shuru Karo",
                                               callback_data="home_start_batch")]]
        if failed:
            _done_rows173.insert(0, [InlineKeyboardButton(
                "🔁 Failed Retry Karo", callback_data="ctrl_failed_retry")])
        if not await safe_edit(status_msg, done_text,
                               reply_markup=InlineKeyboardMarkup(_done_rows173)):
            await message_reply(status_msg, done_text)  # v173
        await _send_failed_list(
            client, uid, _failed_ids, src_chat,
            retry_ctx={"kind": "clone",  # v173
                       "dest_override": (None if dest_channel else dest_id),
                       "dest_channel": dest_channel,
                       "only_topic": only_topic,
                       "range_start": range_start,
                       "range_end": range_end})  # v143/v144/v173
    finally:
        _dedup_flush()  # v139
        _job_flush()  # v192
        _cache_flush()  # v192
        CLONE_ACTIVE.pop(uid, None)
        CLONE_SKIP.pop(uid, None)
        CLONE_CUR_FOLDER.pop(uid, None)
        if _clone_hb is not None:  # v172
            _clone_hb.cancel()  # v163
        if _free_charged_clone:
            # v172: jo copy nahi hue (fail/skip/cancel) unka quota wapas
            _free_refund(uid, max(0, _free_charged_clone - copied))


async def message_reply(status_msg, text):
    """Status message ke neeche ek naya message bhejo (edit fail-safe nahi)."""
    try:
        await status_msg.reply_text(text, parse_mode=enums.ParseMode.MARKDOWN)
    except Exception:
        try:
            await status_msg.reply_text(text)
        except Exception:
            pass


# --- v35: FORCE-JOIN + WELCOME PANELS (video wale reference bot jaisa) ---
# v40: join-check ka result 5 min cache — har message par get_chat_member
# call nahi hoti (kam requests = kam flood risk).
_JOIN_CACHE = {}  # uid -> (joined_bool, timestamp)
_JOIN_TTL = 300
_JOIN_HINT_SHOWN = False


async def _has_joined(uid, force=False):
    """Force-join check. Channel set na ho ya user owner ho to hamesha True.
    Check khud fail ho jaye to bhi True (fail-open) — bot is wajah se kabhi
    band nahi hona chahiye. v40: PEER_ID_INVALID aane par channel ko ek baar
    resolve karke retry karte hain (deploy ke baad peer cache cold hota hai).
    v46: UserNotParticipant = False (join wall dikhega, fail-open nahi).
    v46.1: force=True cache bypass karta hai — user-initiated recheck
    (/start, JOIN KAR LIYA button, /batch, /login) par 5-min False cache
    user ko atakne nahi deta."""
    global _JOIN_HINT_SHOWN
    if not UPDATES_CHANNEL or _is_owner(uid):
        return True
    if force:
        _JOIN_CACHE.pop(uid, None)
    now = time.time()
    cached = _JOIN_CACHE.get(uid)
    if cached and (now - cached[1]) < _JOIN_TTL:
        return cached[0]
    verdict = None
    try:
        m = await app.get_chat_member(UPDATES_CHANNEL, uid)
        verdict = m.status in (
            enums.ChatMemberStatus.OWNER,
            enums.ChatMemberStatus.ADMINISTRATOR,
            enums.ChatMemberStatus.MEMBER,
            enums.ChatMemberStatus.RESTRICTED,
        )
    except UserNotParticipant:
        # v46 FIX: channel join nahi kiya = False, fail-open True nahi
        verdict = False
    except Exception as e:
        if "PEER_ID_INVALID" in str(e):
            # Channel ka peer bot ke session cache me nahi hai — ek baar
            # get_chat se resolve karke retry karo (cache warm ho jata hai)
            try:
                await app.get_chat(UPDATES_CHANNEL)
                m = await app.get_chat_member(UPDATES_CHANNEL, uid)
                verdict = m.status in (
                    enums.ChatMemberStatus.OWNER,
                    enums.ChatMemberStatus.ADMINISTRATOR,
                    enums.ChatMemberStatus.MEMBER,
                    enums.ChatMemberStatus.RESTRICTED,
                )
            except UserNotParticipant:
                # v46 FIX: retry path me bhi join nahi = False
                verdict = False
            except Exception as e2:
                e = e2
        if verdict is None:
            print(f"[JOIN] check fail uid={uid}: {e}", flush=True)
            if not _JOIN_HINT_SHOWN:
                _JOIN_HINT_SHOWN = True
                print(
                    "[JOIN] FIX HINT: UPDATES_CHANNEL me @username use karo "
                    "(numeric -100... ID se bot peer resolve NAHI kar pata) "
                    "aur bot ko us channel me admin banao.",
                    flush=True)
            verdict = True  # fail-open: bot band na ho
    _JOIN_CACHE[uid] = (verdict, now)
    return verdict


def _join_kb():
    rows = []
    # v46.1 FIX: UPDATES_CHANNEL t.me link ho to usme se username nikalo,
    # warna button https://t.me/https://... ban jata tha (toota hua link)
    ch = UPDATES_CHANNEL.strip().lstrip("@")
    for _prefix in ("https://t.me/", "http://t.me/", "t.me/"):
        if ch.startswith(_prefix):
            ch = ch[len(_prefix):]
            break
    ch = ch.strip("/").split("/")[0].split("?")[0] if ch else ""
    # NOTE: numeric -100... ID se public t.me link ban hi nahi sakta —
    # isliye numeric value par button nahi aayega. Wall kaam karne ke liye
    # UPDATES_CHANNEL me bare @username hona zaroori hai.
    if ch and not ch.lstrip("-").isdigit():
        rows.append([InlineKeyboardButton(
            "🤖 JOIN UPDATES CHANNEL 🤖", url=f"https://t.me/{ch}")])
    rows.append([InlineKeyboardButton(
        "✅ JOIN KAR LIYA — CHECK KARO", callback_data="home_joined")])
    return InlineKeyboardMarkup(rows)


JOIN_WALL_TEXT = (
    "⚠️ **Access Denied! Pehle channel join karein.**\n\n"
    "🆘 Any Help"
)


async def _send_join_wall(message):
    if START_IMAGE:
        try:
            await message.reply_photo(
                START_IMAGE, caption=JOIN_WALL_TEXT,
                parse_mode=enums.ParseMode.MARKDOWN, reply_markup=_join_kb())
            return
        except Exception:
            pass
    await message.reply_text(
        JOIN_WALL_TEXT, parse_mode=enums.ParseMode.MARKDOWN,
        reply_markup=_join_kb())


_FANCY_BOLD = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
    "".join(chr(c) for c in range(0x1D400, 0x1D41A))
    + "".join(chr(c) for c in range(0x1D41A, 0x1D434))
    + "".join(chr(c) for c in range(0x1D7CE, 0x1D7D8)))


def _fancy(s):
    """v100: fancy bold text (mathematical bold Unicode) — headings ke liye.
    Sirf A-Z/a-z/0-9 badalte hain, baaki characters waisa hi rehta hai."""
    return (s or "").translate(_FANCY_BOLD)


_SESSION_MISSING_TEXT = (
    "❌ **Session Missing!**\n\n"
    "Restricted content extract karne ke liye aapko pehle apna Telegram account connect karna hoga.\n\n"
    "👉 Kripya pehle `/login` command par click karein aur apna session configure karein.\n"
    "Pehle `/setchannel` se destination set karein."
)


def _channel_id_prompt(mode_label):
    """v102: mode-choice ke baad channel ID maangne wala prompt."""
    return (
        f"✅ {mode_label} mode selected\n\n"
        "📥 **Copy Shuru Karo**\n\n"  # v183: saaf look
        "**STEP 1/2 — Source ka link bhejo**\n\n"
        "Jaise:\n"
        "• Message link — `https://t.me/channelname/123`\n"
        "• Channel link — `https://t.me/channelname`\n"
        "• Group link — `https://t.me/c/1234567890/123`\n\n"
        "Ya Channel ID (`-1001234567890`) ya Username (`@channelname`) bhi chalega.\n\n"
        "Public ho ya private, folder wala group ho ya channel — bot khud pehchan lega.\n\n"
        "Cancel: `/cancel`"
    )


def _welcome_text(uid, name=None):
    has_session = uid in USER_CLIENTS or str(uid) in _load_json(SESSIONS_FILE, {})
    login = "✅ Connected" if has_session else "❌ Not Connected"
    _fr = _free_remaining(uid)
    if _is_owner(uid):
        plan = "👑 OWNER — Lifetime"
    elif _is_premium(uid):
        plan = "👑 VIP PREMIUM"
    elif _fr is not None:
        plan = f"🛡 FREE TIER ({FREE_LIMIT - _fr}/{FREE_LIMIT} Used)"
    else:
        plan = "🛡 FREE TIER"
    _uname = ""
    if name:
        # v184: lamba naam kaat kar — welcome block na tode
        _uname = "".join(c for c in str(name).strip() if c not in "*_[]()~`")[:24] or ""
    _user_line = f"👤 User: {_uname}" if _uname else f"👤 User: `{uid}`"
    try:
        _dest_id = get_settings(uid).get("chat_id")
    except Exception:
        _dest_id = None
    dest = f"`{_dest_id}`" if _dest_id else "Personal Chat"
    dest_id = f"`{_dest_id}`" if _dest_id else "Not Set"
    # v185: welcome bhi tree design ke andar, sab bold,
    # lambi lines chhoti-chhoti karke taaki block na toote
    return _box_lines("", [
        "📥 **Save Restriction Bot**",
        f"**{plan}**",
        "",
        "**Private/Public channel-group se**",
        "**files copy karein, folders ke saath.**",
        "⚡ **Fast direct copy**",
        "🔒 **Secure session**",
        "",
        f"**{_user_line}**",
        f"🔑 **Session: {login}**",
        "🎯 **Target: ❌ Not Set**",
        f"🌋 **Destination: {dest}**",
        f"🆔 **Destination ID: {dest_id}**",
        "📌 **Niche diye buttons se**",
        "**shuru karein:**",
        "",
        "😈 **Powered by MR. VILLAIN**",
    ])


def _owner_contact_url():
    """v177: Contact Now button — owner ka wahi username jo env/code
    me pehle se hai, naya username nahi banaya."""
    return f"https://t.me/{(OWNER_USERNAME or '').lstrip('@')}"


def _welcome_kb(uid=None):
    # v177: dusre bot jaisa interface — See Plans, See Terms,
    # Contact Now button. Owner ko Stats/Speedtest/Broadcast bhi.
    rows = [
        [InlineKeyboardButton("🚀 𝐒𝐭𝐚𝐫𝐭 𝐅𝐨𝐫𝐰𝐚𝐫𝐝𝐢𝐧𝐠 𝐍𝐨𝐰", callback_data="home_start_batch")],
        [InlineKeyboardButton("📋 See Plans", callback_data="home_plans"),
         InlineKeyboardButton("📜 See Terms", callback_data="home_terms")],
        [InlineKeyboardButton("💬 Contact Now", url=_owner_contact_url()),
         InlineKeyboardButton("❓ Help & Guide", callback_data="home_commands")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="ctrl_refresh"),  # v173
         InlineKeyboardButton("▶️ Resume", callback_data="resume_batch"),
         InlineKeyboardButton("🔁 Failed Retry", callback_data="ctrl_failed_retry")],
    ]
    if uid is not None and _is_owner(uid):  # v177: owner-only button
        rows.append([
            InlineKeyboardButton("📈 Stats", callback_data="owner_stats"),
            InlineKeyboardButton("🚀 Speedtest", callback_data="owner_speedtest"),
            InlineKeyboardButton("📢 Broadcast", callback_data="owner_broadcast"),
        ])
    rows += [
        [InlineKeyboardButton("⚙️ Settings", callback_data="home_settings"),
         InlineKeyboardButton("👀 Chat Watch", callback_data="home_watch")],
        [InlineKeyboardButton("🆘 Any Help", callback_data="home_any_help")],
        [InlineKeyboardButton("🔄 Full Account Reset", callback_data="home_reset"),
         InlineKeyboardButton("🚪 Logout", callback_data="home_logout")],
        [InlineKeyboardButton("❌ CLOSE", callback_data="home_close")],
    ]
    return InlineKeyboardMarkup(rows)


def _page_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⬅️ BACK", callback_data="home_start"),
         InlineKeyboardButton("❌ CLOSE", callback_data="home_close")],
    ])


COMMANDS_TEXT = (
    "🔥 𝐕𝐈𝐋𝐋𝐀𝐍 𝐁𝐎𝐓 — 𝐂𝐨𝐦𝐦𝐚𝐧𝐝𝐬 🔥\n\n"
    "🚀 `/start` — Open main menu\n"
    "🔑 `/login` — Connect your Telegram account\n"
    "⚙️ `/settings` — Permanent settings\n"
    "▶️ `/resume` — Resume saved task\n"
    "⏸️ `/pause` — Pause the active transfer\n"
    "⏹️ `/cancel` — Stop the active transfer\n"
    "💎 `/plan` — Check plan and access status\n"
    "👑 `/buy` — View premium plans\n"
    "👀 `/watch` — Chat watch (premium)\n"
    "🎁 `/free` — Free trial\n"
    "❓ `/help` — Open bot usage guide\n"
    "🚪 `/logout` — Disconnect Telegram login\n\n"
    "👑 Owner: `/stats` `/speedtest` `/broadcast`\n\n"
    "📌 Single file ke liye link seedha bhej do."
)

DISCLAIMER_TEXT = (
    "**Legal Notice**\n\n"
    "This bot stores no files and endorses no illegal activity. "
    "It provides tools only. You are responsible for your own use, "
    "local laws, and copyright compliance."
)

WARNINGS_TEXT = (
    "**Safety**\n\n"
    "• Never share your session string.\n"
    "• Use a secondary account for testing.\n"
    "• Respect copyright law.\n\n"
    "**Prohibited:** child exploitation material, copyright infringement, "
    "scams, phishing, illegal transactions."
)

ADMIN_TEXT = (
    "**Admin Panel**\n\n"
    "`/premium <user_id> <din>` — Grant premium\n"
    "`/unallow <user_id>` — Remove access\n"
    "`/users` — Paid + allowed users\n"
    "`/stats` — Total/premium users, aaj ki copy, uptime\n"
    "`/speedtest` — Host ki download/upload speed\n"
    "`/broadcast` — Sab users ko message (reply karke ya text ke saath)\n\n"
    "Payment is manual (UPI). Plans activate here."
)


async def _send_welcome(message, uid):
    _name = None
    try:
        _name = (message.from_user.first_name or "").strip() or None
    except Exception:
        pass
    if START_IMAGE:
        try:
            await message.reply_photo(
                START_IMAGE, caption=_welcome_text(uid, _name),
                parse_mode=enums.ParseMode.MARKDOWN, reply_markup=_welcome_kb(uid))
            return
        except Exception:
            pass
    await message.reply_text(
        _welcome_text(uid, _name), parse_mode=enums.ParseMode.MARKDOWN,
        reply_markup=_welcome_kb(uid))


async def _edit_panel(query, text, kb):
    msg = query.message
    try:
        if msg.photo:
            await msg.edit_caption(
                text, parse_mode=enums.ParseMode.MARKDOWN, reply_markup=kb)
        else:
            await msg.edit_text(
                text, parse_mode=enums.ParseMode.MARKDOWN, reply_markup=kb)
    except Exception:
        pass


async def _handle_home_callbacks(client, query, uid, data):
    try:
        await query.answer()
    except Exception:
        pass
    if data == "home_close":
        try:
            await query.message.delete()
        except Exception:
            pass
        return
    _uname = ""
    try:
        _uname = (query.from_user.first_name or "").strip() if query.from_user else ""
    except Exception:
        pass
    if data == "home_joined":
        if await _has_joined(uid, force=True):
            await _edit_panel(query, _welcome_text(uid, _uname), _welcome_kb(uid))
        else:
            try:
                await query.answer(
                    "❌ Abhi bhi join nahi dikh raha. Pehle channel join karo!",
                    show_alert=True)
            except Exception:
                pass
        return
    if data == "home_start":
        await _edit_panel(query, _welcome_text(uid, _uname), _welcome_kb(uid))
        return
    if data == "home_settings":  # v193: menu se seedha settings
        if not _is_allowed(uid):
            try:
                await query.answer("⛔ Permission nahi hai.", show_alert=True)
            except Exception:
                pass
            return
        await _edit_panel(query,
            "⚙️ **Settings**\n\n"
            "**Caption** — apna custom caption set karo, destination "
            "par wahi lagega.\n"
            "**Set Thumbnail** — photo bhejo, upload par wahi "
            "thumbnail lagega.\n"
            "Hatane ke liye caption me `off` bhejo, thumbnail ke "
            "liye Remove Thumbnail dabao.",
            settings_keyboard(uid))
        return
    if data == "home_commands":
        # v177: Help & Guide ab Previous/Next page wala hai
        await _send_help_page(client, query, uid, 0)
        return
    if data == "home_plans":  # v177: See Plans
        await _edit_panel(query,
            "📋 **See Plans**\n\n"
            "🛡 **Free Trial** — ek ID par ek baar, 10 messages\n"
            "👑 **VIP Premium** — unlimited copy, folder-wise clone, "
            "sab features\n\n"
            "Premium lene ke liye neeche wale button se owner se baat karo. "
            "Payment manual UPI se hoti hai; plan payment ke baad "
            "activate hoga.\n\n"
            "Apna plan dekhna ho to `/plan` likho.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("💬 Contact Now", url=_owner_contact_url())],
                [InlineKeyboardButton("⬅️ BACK", callback_data="home_start"),
                 InlineKeyboardButton("❌ CLOSE", callback_data="home_close")],
            ]))
        return
    if data == "home_terms":  # v177: See Terms
        await _edit_panel(query,
            "📜 **See Terms**\n\n" + DISCLAIMER_TEXT + "\n\n" + WARNINGS_TEXT,
            _page_kb())
        return
    if data == "home_disclaimer":
        await _edit_panel(query, DISCLAIMER_TEXT, _page_kb())
        return
    if data == "home_warnings":
        await _edit_panel(query, WARNINGS_TEXT, _page_kb())
        return
    if data == "home_admin":
        if _is_owner(uid):
            await _edit_panel(query, ADMIN_TEXT, _page_kb())
        else:
            try:
                await query.answer("⛔ Ye sirf owner ke liye hai.", show_alert=True)
            except Exception:
                pass
        return
    if data == "home_start_batch":
        # v102 SRC style: pehle mode chuno (Public/Private), phir channel ID.
        # Mode sirf prompt badalta hai — unified /batch auto-detect waisa hi.
        if not _is_allowed(uid):
            try:
                await query.answer("⛔ Access denied.", show_alert=True)
            except Exception:
                pass
            return
        await _edit_panel(query,
            f"🚀 {_fancy('START FORWARDING NOW')}\n\n"
            "Apne source ke hisaab se mode choose karein:\n"
            "🌐 **Public Forward** — public channel direct copy\n"
            "🔒 **Private Forward** — private/group/protected transfer\n\n"
            "Free trial: 10 messages (ek baar); uske baad /buy. Premium: unlimited.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("🌐 Public", callback_data="home_mode_public"),
                 InlineKeyboardButton("🔒 Private", callback_data="home_mode_private")],
                [InlineKeyboardButton("⬅️ Back to Main Menu", callback_data="home_start")],
            ]))
        return
    if data in ("home_mode_public", "home_mode_private"):
        # v102: mode chuna — ab channel ID mango (wahi /batch flow).
        if not _is_allowed(uid):
            try:
                await query.answer("⛔ Access denied.", show_alert=True)
            except Exception:
                pass
            return
        _is_priv = (data == "home_mode_private")
        if _is_priv and not (uid in USER_CLIENTS or str(uid) in _load_json(SESSIONS_FILE, {})):
            await _edit_panel(query, _SESSION_MISSING_TEXT, _page_kb())
            return
        ADDCHANNEL_STATES.pop(uid, None)
        SENDALLRANGE_STATES.pop(uid, None)
        MKCHANNELS_STATES.pop(uid, None)
        SENDALL_STATES.pop(uid, None)
        SETTING_STATES.pop(uid, None)
        CLONE_STATES.pop(uid, None)
        PUBLIC_STATES.pop(uid, None)
        USER_STATES[uid] = {"step": "WAITING_CHANNEL_ID"}
        try:
            await query.message.reply_text(
                _channel_id_prompt("Private" if _is_priv else "Public"),
                parse_mode=enums.ParseMode.MARKDOWN,
            )
        except Exception:
            pass
        return
    if data == "home_buy_vip":
        if _upi_configured():  # v194: QR payment wala rasta
            await _send_buy(client, query.message, uid)
            return
        # v106: Buy VIP = seedha owner ke chat me (message pre-filled).
        await _edit_panel(query,
            "👑 **VILLAN Premium**\n\n"
            "Neeche wale button se seedha owner ke chat me jao —\n"
            "message pehle se likha hoga, bas send dabana hai.\n\n"
            "Payment manual UPI se hoti hai; plan payment ke baad activate hoga.",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("💬 Owner se Baat Karo", url=_buy_owner_url())],
                [InlineKeyboardButton("⬅️ Back", callback_data="home_start")],
            ]))
        return
    if data == "home_any_help":
        # v97: Any Help = owner se contact.
        await _edit_panel(query,
            "**🆘 Any Help**\n\n"
            "Koi problem ho to owner se contact karo:\n"
            f"`{OWNER_USERNAME}`\n\n"
            "Ya `/help` likho.",
            _page_kb())
        return
    if data == "home_reset":
        # v102: Full Account Reset — confirm ke baad hi delete hoga.
        await _edit_panel(query,
            "⚠️ **Full Account Reset?**\n\n"
            "Ye tumhara session (login) + settings (destination, caption, rename, thumbnail, watermark) + auto-dest channel record DELETE kar dega. Batch history/log waisa hi rahega.\n\n"
            "Pakka reset karna hai?",
            InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Haan, Reset Karo", callback_data="home_reset_yes")],
                [InlineKeyboardButton("❌ Cancel", callback_data="home_start")],
            ]))
        return
    if data == "home_reset_yes":
        try:
            await _cleanup_login(uid)
            await _logout_user(uid)
            reset_settings(uid)
            _ad = _load_json(AUTO_DEST_FILE, {})
            _ad.pop(str(uid), None)
            _save_json(AUTO_DEST_FILE, _ad)
        except Exception:
            pass
        await _edit_panel(query,
            "✅ Account reset ho gaya.\nSession + settings delete ho gaye.\n/start se dobara shuru karo.",
            _page_kb())
        return
    if data == "home_logout":
        # v97: Logout = /logout wala kaam (session hatao).
        try:
            await _cleanup_login(uid)
            await _logout_user(uid)
        except Exception:
            pass
        await _edit_panel(query,
            "👋 Logged out. Use /login to sign in again.",
            _page_kb())
        return


# --- v194 CHAT WATCH + UPI PAYMENT ---
# Watch: premium/allowed user apna source+destination set kare,
# source me nayi media aate hi destination me copy (polling se,
# queue sequential — bot jam nahi hoga). Record watch.json me,
# backup me jata hai. Logout/premium khatam = watch band.
# Payment: UPI QR env se; screenshot owner ko, Approve par premium
# khud chalu. Record payments.json me, backup me jata hai.
WATCH_STATES = {}  # uid -> {"step": "WAITING_SOURCE"/"WAITING_DEST", "src": ...}
PAY_STATES = {}  # uid -> True (screenshot ka intezaar)
_WATCH_SEM = asyncio.Semaphore(1)  # ek samay par ek watch copy


def _watch_load():
    d = _load_json(WATCH_FILE, {})
    return d if isinstance(d, dict) else {}


def _watch_save(d):
    _save_json(WATCH_FILE, d)


def _pay_load():
    d = _load_json(PAY_FILE, {})
    return d if isinstance(d, dict) else {}


def _pay_save(d):
    _save_json(PAY_FILE, d)


def _watch_kb(uid):
    rows = [[InlineKeyboardButton(
        "➕ Nayi Watch Lagao", callback_data="watch_add")]]
    for i, w in enumerate(_watch_load().get(str(uid), [])):
        _on = "🟢 ON" if w.get("enabled") else "🔴 OFF"
        rows.append([InlineKeyboardButton(
            f"{_on} {str(w.get('src'))[:18]} → {str(w.get('dest'))[:18]}",
            callback_data=f"watch_toggle_{i}"),
            InlineKeyboardButton(
                "🗑", callback_data=f"watch_del_{i}")])
    rows.append([InlineKeyboardButton(
        "⬅️ BACK", callback_data="home_start"),
        InlineKeyboardButton("❌ CLOSE", callback_data="home_close")])
    return InlineKeyboardMarkup(rows)


def _watch_text(uid):
    lst = _watch_load().get(str(uid), [])
    if not lst:
        return ("👀 **Chat Watch**\n\n"
                "Source channel/group me nayi file aate hi "
                "tumhare destination me khud copy ho jayegi.\n\n"
                "Abhi koi watch nahi hai. Neeche se lagao.")
    lines = ["👀 **Chat Watch — tumhari list**", ""]
    for i, w in enumerate(lst, 1):
        lines.append(
            f"**{i}.** {'🟢 ON' if w.get('enabled') else '🔴 OFF'} "
            f"`{w.get('src')}` → `{w.get('dest')}` "
            f"(aakhri ID `{w.get('last_id', 0)}`)")
    lines.append("\nON/OFF ke liye watch wale button dabao, "
                 "hatane ke liye 🗑 dabao.")
    return "\n".join(lines)


async def _watch_poll_once(client):
    """Ek chakkar: saari ON watch me nayi media dekho, queue se
    ek-ek karke copy karo."""
    data = _watch_load()
    changed = False
    for uid_s, lst in list(data.items()):
        if not uid_s.isdigit() or not isinstance(lst, list):
            continue
        uid = int(uid_s)
        for w in lst:
            if not isinstance(w, dict) or not w.get("enabled"):
                continue
            if not _is_allowed(uid) or not _is_premium(uid):
                # premium khatam / access gaya = watch band
                if w.get("enabled"):
                    w["enabled"] = False
                    changed = True
                    print(f"[WATCH] uid={uid} premium/access nahi, "
                          "watch band", flush=True)
                continue
            async with _WATCH_SEM:
                try:
                    userbot = await get_userbot(uid)
                    if userbot is None:
                        continue  # login nahi = is chakkar skip
                    src, dest = w.get("src"), w.get("dest")
                    last = int(w.get("last_id", 0) or 0)
                    new_msgs = []
                    async for m in userbot.get_chat_history(
                            src, limit=20):
                        if m.id > last:
                            new_msgs.append(m)
                        else:
                            break
                    if not new_msgs:
                        continue
                    new_msgs.sort(key=lambda m: m.id)
                    _dk = _dedup_key(uid, src, dest, "watch")
                    for m in new_msgs:
                        if _dedup_seen(_dk, m.id):
                            w["last_id"] = max(
                                int(w.get("last_id", 0)), m.id)
                            changed = True
                            continue
                        info = await fetch_one(
                            userbot, src, m.id, preloaded=m)
                        if isinstance(info, dict) and \
                                info.get("kind") != "text":
                            ok = await upload_one(
                                client, userbot, uid, dest, None,
                                None, info)
                            if ok:
                                _dedup_mark(_dk, m.id)
                                print(f"[WATCH] uid={uid} msg {m.id} "
                                      "copy ho gaya", flush=True)
                            else:
                                print(f"[WATCH] uid={uid} msg {m.id} "
                                      "copy fail, agle chakkar me "
                                      "phir try hoga", flush=True)
                                break  # last_id aage mat badhao
                        w["last_id"] = max(
                            int(w.get("last_id", 0)), m.id)
                        changed = True
                    _dedup_flush()
                except FloodWait as e:
                    print(f"[WATCH] FloodWait {e.value}s", flush=True)
                    await _flood_sleep(e.value)
                except Exception as e:
                    print(f"[WATCH] uid={uid} chakkar fail: {e}",
                          flush=True)
    if changed:
        _watch_save(data)


async def _watch_loop(client):
    await asyncio.sleep(30)  # startup/backup restore ka samay
    while True:
        try:
            await _watch_poll_once(client)
        except Exception as e:
            print(f"[WATCH] loop fail: {e}", flush=True)
        await asyncio.sleep(WATCH_POLL_SEC)


@app.on_message(filters.command("watch") & filters.private)
async def watch_handler(client, message):
    uid = message.chat.id
    if not _is_allowed(uid) or not _is_premium(uid):
        await message.reply_text(
            "⛔ **Chat Watch sirf premium users ke liye hai.**\n"
            "Premium ke liye `/buy` likho.")
        return
    await message.reply_text(
        _watch_text(uid), parse_mode=enums.ParseMode.MARKDOWN,
        reply_markup=_watch_kb(uid))


async def _watch_callbacks(client, query, uid, data):
    if not _is_allowed(uid) or not _is_premium(uid):
        try:
            await query.answer("⛔ Premium chahiye.", show_alert=True)
        except Exception:
            pass
        return
    if data == "watch_add":
        WATCH_STATES[uid] = {"step": "WAITING_SOURCE"}
        await query.message.reply_text(
            "👀 **Watch lagao — STEP 1/2**\n\n"
            "**Source** channel/group ka link ya ID bhejo.\n"
            "Jaise: `https://t.me/channelname` ya "
            "`https://t.me/c/1234567890` ya `-1001234567890`\n\n"
            "Cancel: `/cancel`",
            parse_mode=enums.ParseMode.MARKDOWN)
        return
    d = _watch_load()
    lst = d.get(str(uid), [])
    if data.startswith("watch_toggle_"):
        i = int(data.rsplit("_", 1)[1])
        if 0 <= i < len(lst):
            lst[i]["enabled"] = not lst[i].get("enabled")
            d[str(uid)] = lst
            _watch_save(d)
    elif data.startswith("watch_del_"):
        i = int(data.rsplit("_", 1)[1])
        if 0 <= i < len(lst):
            lst.pop(i)
            d[str(uid)] = lst
            _watch_save(d)
    try:
        await query.message.edit_text(
            _watch_text(uid), parse_mode=enums.ParseMode.MARKDOWN,
            reply_markup=_watch_kb(uid))
    except Exception:
        pass


async def _watch_input(client, message):
    """Watch set karne ke jawab (source phir destination)."""
    uid = message.chat.id
    st = WATCH_STATES.get(uid)
    if not st:
        return False
    text = (message.text or "").strip()
    if text.lower() in ("/cancel", "cancel"):
        WATCH_STATES.pop(uid, None)
        await message.reply_text("❌ Watch lagana cancel ho gaya.")
        return True
    chat, _mid = _parse_channel_input(text)
    if chat is None:
        chat = _clone_parse_link(text)
    if chat is None:
        await message.reply_text(
            "❌ Samajh nahi aaya. Channel/group ka link ya "
            "`-100...` ID bhejo, ya `/cancel` likho.")
        return True
    if st.get("step") == "WAITING_SOURCE":
        WATCH_STATES[uid] = {"step": "WAITING_DEST", "src": chat}
        await message.reply_text(
            "👀 **Watch lagao — STEP 2/2**\n\n"
            "**Destination** channel/group ka link ya ID bhejo, "
            "jahan nayi files copy hongi.\n"
            "Bot ko wahan admin banana padega.\n\n"
            "Cancel: `/cancel`",
            parse_mode=enums.ParseMode.MARKDOWN)
        return True
    # destination mila — watch banao, last_id abhi ki aakhri file
    WATCH_STATES.pop(uid, None)
    src, dest = st.get("src"), chat
    last_id = 0
    try:
        userbot = await get_userbot(uid)
        if userbot is not None:
            async for m in userbot.get_chat_history(src, limit=1):
                last_id = m.id
    except Exception as e:
        print(f"[WATCH] last_id nahi mila uid={uid}: {e}", flush=True)
    d = _watch_load()
    lst = d.setdefault(str(uid), [])
    if any(str(w.get("src")) == str(src)
           and str(w.get("dest")) == str(dest) for w in lst):
        await message.reply_text(
            "⚠️ Ye watch pehle se lagi hai.", reply_markup=_watch_kb(uid))
        return True
    if len(lst) >= 5:
        await message.reply_text(
            "⚠️ Ek user ki zyada se zyada 5 watch lag sakti hain. "
            "Pehle ek hatao.", reply_markup=_watch_kb(uid))
        return True
    lst.append({"src": src, "dest": dest, "enabled": True,
                "last_id": last_id, "added": int(time.time())})
    d[str(uid)] = lst
    _watch_save(d)
    await message.reply_text(
        "✅ **Watch lag gayi!**\n\n"
        f"Source: `{src}`\nDestination: `{dest}`\n\n"
        "Ab source me nayi file aate hi destination me khud "
        "copy ho jayegi. Purani files copy nahi hongi.",
        parse_mode=enums.ParseMode.MARKDOWN,
        reply_markup=_watch_kb(uid))
    return True


# --- UPI PAYMENT ---
def _upi_configured():
    return bool(UPI_ID and (UPI_QR_FILE_ID or UPI_QR_URL))


async def _send_buy(client, message, uid):
    """UPI set ho to QR wala payment, warna purana owner-chat wala."""
    if not _upi_configured():
        await message.reply_text(
            "👑 **VILLAN Premium**\n\n"
            "Neeche wale button se seedha owner ke chat me jao —\n"
            "message pehle se likha hoga, bas send dabana hai.\n\n"
            "Payment manual UPI se hoti hai; plan payment ke baad "
            "activate hoga.",
            parse_mode=enums.ParseMode.MARKDOWN,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton(
                    "💬 Owner se Baat Karo", url=_buy_owner_url())],
            ]))
        return
    _pend = _pay_load().get(str(uid), {})
    if _pend.get("status") == "pending":
        await message.reply_text(
            "⏳ **Tumhari payment request pehle se pending hai.**\n"
            "Owner ke approve karte hi premium chalu ho jayega. "
            "Dobara payment mat karo.")
        return
    PAY_STATES[uid] = True
    _cap = (
        "👑 **VILLAN Premium — UPI Payment**\n\n"
        f"💰 **Keemat: ₹{PREMIUM_PRICE}** "
        f"({PREMIUM_DAYS} din premium)\n"
        f"🏦 **UPI ID:** `{UPI_ID}`\n\n"
        "1️⃣ QR scan karke ya UPI ID par payment karo\n"
        "2️⃣ Payment ka **screenshot yahin bhejo**\n"
        "3️⃣ Owner approve karega, premium khud chalu ho jayega\n\n"
        "⚠️ Screenshot bhejne se pehle dobara payment mat karna.")
    try:
        await message.reply_photo(
            UPI_QR_FILE_ID or UPI_QR_URL, caption=_cap,
            parse_mode=enums.ParseMode.MARKDOWN)
    except Exception:
        await message.reply_text(
            _cap, parse_mode=enums.ParseMode.MARKDOWN)


@app.on_message(filters.photo & filters.private, group=1)
async def pay_screenshot_handler(client, message):
    uid = message.chat.id
    if uid not in PAY_STATES:
        return
    PAY_STATES.pop(uid, None)
    if not OWNER_ID:
        await message.reply_text(
            "❌ Owner set nahi hai, payment request nahi ja sakti.")
        return
    d = _pay_load()
    if d.get(str(uid), {}).get("status") == "pending":
        await message.reply_text(
            "⏳ **Ek request pehle se pending hai.** "
            "Owner ke jawab ka wait karo.")
        return
    d[str(uid)] = {"status": "pending", "ts": int(time.time()),
                   "price": PREMIUM_PRICE, "days": PREMIUM_DAYS}
    _pay_save(d)
    try:
        _name = (message.from_user.first_name
                 if message.from_user else "User")
        await client.send_photo(
            OWNER_ID, message.photo[-1].file_id,
            caption=(
                "💰 **Nayi Premium Payment Request**\n\n"
                f"👤 User: **{_name}** (`{uid}`)\n"
                f"💵 Keemat: **₹{PREMIUM_PRICE}** "
                f"({PREMIUM_DAYS} din)\n\n"
                "Screenshot dekh kar approve/reject karo."),
            parse_mode=enums.ParseMode.MARKDOWN,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    "✅ Approve", callback_data=f"pay_ok_{uid}"),
                InlineKeyboardButton(
                    "❌ Reject", callback_data=f"pay_no_{uid}"),
            ]]))
        await message.reply_text(
            "✅ **Screenshot owner ko bhej diya gaya hai.**\n"
            "Approve hote hi premium khud chalu ho jayega aur "
            "tumhe message aa jayega.")
    except Exception as e:
        print(f"[PAY] owner ko screenshot fail: {e}", flush=True)
        d[str(uid)] = {"status": "failed", "ts": int(time.time())}
        _pay_save(d)
        await message.reply_text(
            "❌ Screenshot owner tak nahi gaya. "
            "Owner se seedha baat karo: `/buy`")


async def _pay_callbacks(client, query, uid, data):
    if not _is_owner(uid):
        try:
            await query.answer("⛔ Owner only.", show_alert=True)
        except Exception:
            pass
        return
    target = int(data.rsplit("_", 1)[1])
    d = _pay_load()
    rec = d.get(str(target), {})
    if rec.get("status") != "pending":
        try:
            await query.answer(
                "Ye request pehle hi nipat chuki hai.",
                show_alert=True)
        except Exception:
            pass
        return
    if data.startswith("pay_ok_"):
        days = int(rec.get("days") or PREMIUM_DAYS)
        now = time.time()

        def _mut(subs):
            old = subs.get(str(target), {}).get("expiry", 0)
            base = old if old > now else now
            subs[str(target)] = {"expiry": base + days * 86400}
            return subs

        _update_store(SUBS_FILE, {}, _mut)
        await _backup_now(SUBS_FILE)
        rec["status"] = "approved"
        d[str(target)] = rec
        _pay_save(d)
        try:
            await client.send_message(
                target,
                f"👑 **Premium chalu ho gaya!**\n\n"
                f"Tumhe **{days} din** ka premium mil gaya hai. "
                "`/plan` se apna plan dekho.")
        except Exception:
            pass
        _txt = f"✅ `{target}` ka premium {days} din ke liye chalu."
    else:
        rec["status"] = "rejected"
        d[str(target)] = rec
        _pay_save(d)
        try:
            await client.send_message(
                target,
                "❌ **Payment approve nahi hui.**\n"
                "Screenshot saaf nahi tha ya payment nahi mili. "
                "Sahi screenshot ke saath dobara `/buy` karo, "
                "ya owner se baat karo.")
        except Exception:
            pass
        _txt = f"❌ `{target}` ki payment request reject."
    try:
        await query.message.edit_caption(
            _txt, parse_mode=enums.ParseMode.MARKDOWN)
    except Exception:
        try:
            await query.answer(_txt, show_alert=True)
        except Exception:
            pass


@app.on_callback_query(group=1)
async def v194_callbacks(client, query):
    uid = query.from_user.id
    data = query.data or ""
    if data.startswith(("watch_add", "watch_toggle_", "watch_del_")):
        try:
            await query.answer()
        except Exception:
            pass
        await _watch_callbacks(client, query, uid, data)
    elif data.startswith(("pay_ok_", "pay_no_")):
        await _pay_callbacks(client, query, uid, data)
    elif data == "home_watch":
        try:
            await query.answer()
        except Exception:
            pass
        if not _is_allowed(uid) or not _is_premium(uid):
            try:
                await query.answer(
                    "⛔ Chat Watch sirf premium ke liye hai.",
                    show_alert=True)
            except Exception:
                pass
            return
        await _edit_panel(query, _watch_text(uid), _watch_kb(uid))


# --- BOT HANDLERS ---
@app.on_message(filters.command("start") & filters.private)
async def start_handler(client, message):
    uid = message.chat.id
    print(f"⚡ Processing /start for user {uid}", flush=True)
    # v35: Force-join gate (UPDATES_CHANNEL set ho tabhi)
    # v46.1: /start user-initiated recheck hai, cache bypass karo
    if not await _has_joined(uid, force=True):
        await _send_join_wall(message)
        return
    await _send_welcome(message, uid)
    return



@app.on_message(filters.command("resume") & filters.private)
async def resume_start_handler(client, message):
    print(f"⚡ Processing /resume for user {message.chat.id}", flush=True)
    await _handle_resume(client, message.chat.id, message)


@app.on_message(filters.command("pause") & filters.private)
async def pause_handler(client, message):
    """v142: chal raha batch/clone file boundary par ruk jayega."""
    _paused_load()
    PAUSED_USERS.add(message.chat.id)
    _paused_save()  # v143
    await message.reply("⏸️ Pause ho gaya. Chal rahi file khatam karke batch/clone ruk jayega.\nWapas chalane ke liye `/unpause` likho.")


@app.on_message(filters.command("unpause") & filters.private)
async def unpause_handler(client, message):
    _paused_load()
    PAUSED_USERS.discard(message.chat.id)
    _paused_save()  # v143
    await message.reply("▶️ Pause hata diya, kaam wahi se aage badhega.")






@app.on_message(filters.command("cancel") & filters.private)
async def cancel_handler(client, message):
    uid = message.chat.id
    hit = False
    if uid in USER_STATES:
        USER_STATES.pop(uid, None)
        hit = True
    if uid in CLONE_STATES:
        CLONE_STATES.pop(uid, None)
        hit = True
    if uid in PUBLIC_STATES:
        PUBLIC_STATES.pop(uid, None)
        hit = True
    if uid in LOGIN_STATES:
        await _cleanup_login(uid)
        hit = True
    if uid in SETTING_STATES:
        SETTING_STATES.pop(uid, None)
        hit = True
    if uid in CREATE_STATES:
        CREATE_STATES.pop(uid, None)
        hit = True
    if uid in ORGANIZE_STATES:
        ORGANIZE_STATES.pop(uid, None)
        hit = True
    ev = ORGANIZE_ACTIVE.get(uid)
    if ev is not None:
        ev.set()
        hit = True
    if uid in ARRANGE_STATES:
        ARRANGE_STATES.pop(uid, None)
        hit = True
    ev = ARRANGE_ACTIVE.get(uid)
    if ev is not None:
        ev.set()
        hit = True
    if uid in FBATCH_STATES:
        FBATCH_STATES.pop(uid, None)
        hit = True
    if uid in PIN_STATES:
        PIN_STATES.pop(uid, None)
        hit = True
    if uid in MKCHANNELS_STATES:
        _mk_st = MKCHANNELS_STATES.pop(uid, None)
        if _mk_st and _mk_st.get("dp_path") and os.path.exists(_mk_st["dp_path"]):
            try:
                os.remove(_mk_st["dp_path"])
            except Exception:
                pass
        hit = True
    ev = MKCHANNELS_ACTIVE.get(uid)
    if ev is not None:
        ev.set()
        hit = True
    if uid in ADDCHANNEL_STATES:
        ADDCHANNEL_STATES.pop(uid, None)
        hit = True
    if uid in SENDALLRANGE_STATES:
        SENDALLRANGE_STATES.pop(uid, None)
        hit = True
    ev = SENDALLRANGE_ACTIVE.get(uid)
    if ev is not None:
        ev.set()
        hit = True
    if uid in SENDALL_STATES:
        SENDALL_STATES.pop(uid, None)
        hit = True
    ev = FBATCH_ACTIVE.get(uid)
    if ev is not None:
        ev.set()
        hit = True
    ev = ACTIVE_BATCHES.get(uid)
    if ev is not None:
        ev.set()
        hit = True
        _bt = BATCH_TASKS.get(uid)  # v146: badi file ke beech me bhi turant roko
        if _bt is not None and not _bt.done():
            _bt.cancel()
    ev = CLONE_ACTIVE.get(uid)
    if ev is not None:
        ev.set()
        hit = True
    if hit:
        await message.reply_text("🛑 Task cancelled.")
    else:
        await message.reply_text("Nothing active to cancel.")


# --- OWNER ADMIN COMMANDS ---


@app.on_message(filters.command("premium") & filters.private)
async def premium_handler(client, message):
    """v170: owner kisi ko premium de — /premium <user_id> <din>"""
    uid = message.chat.id
    if not _is_owner(uid):
        await message.reply_text("⛔ Owner only.")
        return
    parts = message.text.split()
    if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
        await message.reply_text("Usage: `/premium <user_id> <din>`\nJaise: `/premium 123456789 30`")
        return
    target = int(parts[1])
    days = int(parts[2])
    now = time.time()

    def _mut_subs(subs):  # v172: atomic read-modify-write
        old_expiry = subs.get(str(target), {}).get("expiry", 0)
        base = old_expiry if old_expiry > now else now
        subs[str(target)] = {"expiry": base + days * 86400}
        return subs

    _update_store(SUBS_FILE, {}, _mut_subs)
    await _backup_now(SUBS_FILE)
    # v172: premium user ko allowed list me NAHI dalenge — warna expiry
    # ke baad bhi lifetime access chalta rehta tha. _is_allowed premium
    # expiry khud check karta hai.
    await message.reply_text(f"👑 `{target}` ko {days} din ka premium mil gaya.")


@app.on_message(filters.command("unallow") & filters.private)
async def unallow_handler(client, message):
    uid = message.chat.id
    if not _is_owner(uid):
        await message.reply_text("⛔ Owner only.")
        return
    parts = message.text.split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.reply_text("Usage: `/unallow <user_id>`")
        return
    target = int(parts[1])
    # v172: atomic read-modify-write
    _update_store(ALLOWED_FILE, [],
                  lambda d: sorted({int(x) for x in d if str(x).isdigit()} - {target}))
    await _backup_now(ALLOWED_FILE)  # v168
    _update_store(SUBS_FILE, {}, lambda d: (d.pop(str(target), None), d)[1])
    await _backup_now(SUBS_FILE)  # v168: premium change pakka backup
    ev = ACTIVE_BATCHES.get(target)
    if ev is not None:
        ev.set()
    await _logout_user(target)
    await message.reply_text(f"🚫 `{target}` ki permission hata di gayi.")


@app.on_message(filters.command("users") & filters.private)
async def users_handler(client, message):
    uid = message.chat.id
    if not _is_owner(uid):
        await message.reply_text("⛔ Owner only.")
        return
    free = sorted(u for u in _get_allowed() if u != OWNER_ID and _is_allowed(u))  # v172
    free_lines = "\n".join(f"• `{x}`" for x in free) or "—"
    subs = _load_subs()
    now = time.time()
    paid_lines = []
    for k in sorted((kk for kk in subs if kk.isdigit()), key=int):
        rem_days = (subs[k].get("expiry", 0) - now) / 86400
        if rem_days > 0:
            paid_lines.append(f"• `{k}` — `{rem_days:.1f}` din bache")
    paid_text = "\n".join(paid_lines) or "—"
    await message.reply_text(
        f"👥 **Free users:**\n{free_lines}\n\n💎 **Paid users:**\n{paid_text}"
    )









# --- v177: OWNER TOOLS — /stats, /speedtest, /broadcast ---
# Dusre bot (Save-Restricted-Content-Bot) ke stats/speedtest/gcast
# jaise, par apne data par: MongoDB nahi, wahi JSON files jo bot
# pehle se rakhta hai. Teeno sirf owner ke liye hain.


async def _stats_text(client):
    """v177: owner stats — total users, premium, aaj ki copy, uptime."""
    _t0 = time.time()
    try:
        await client.get_me()
        ping_ms = int((time.time() - _t0) * 1000)
    except Exception:
        ping_ms = -1
    total_users = len(_broadcast_user_ids())
    subs = _load_subs()
    now = time.time()
    premium_n = sum(1 for k, v in subs.items()
                    if str(k).isdigit()
                    and isinstance(v, dict)
                    and v.get("expiry", 0) > now)
    allowed_n = len(_get_allowed())
    sessions_n = len(_load_json(SESSIONS_FILE, {}) or {})
    today_n, total_copied = _daily_stats()
    uptime = time_formatter(int(now - _BOT_START_TIME) * 1000)
    try:
        disk_free = humanbytes(shutil.disk_usage(
            DATA_DIR if os.path.isdir(DATA_DIR) else ".").free)
    except Exception:
        disk_free = "—"
    body = [
        f"🏓 **Ping:** {ping_ms} ms" if ping_ms >= 0 else "🏓 **Ping:** —",
        f"📊 **Total Users:** {total_users}",
        f"💎 **Premium Users:** {premium_n}",
        f"✅ **Allowed Users:** {allowed_n}",
        f"🔑 **Login Sessions:** {sessions_n}",
        f"📦 **Aaj Copy Hui Files:** {today_n}",
        f"📦 **Total Copy (v177 se):** {total_copied}",
        f"⚙️ **Chal Rahe Kaam:** {len(ACTIVE_BATCHES) + len(CLONE_ACTIVE)}",
        f"⏳ **Bot Uptime:** {uptime}",
        f"💾 **Disk Free:** {disk_free}",
        f"🤖 **Version:** {VERSION}",
        f"🐍 **Python:** {sys.version.split()[0]}",
    ]
    return _box_lines("Stats", body)


@app.on_message(filters.command("stats") & filters.private)
async def stats_handler(client, message):
    """v177: owner stats (dusre bot ke stats.py jaisa)."""
    if not _is_owner(message.chat.id):
        await message.reply_text("⛔ Owner only.")
        return
    await message.reply_text(await _stats_text(client),
                             parse_mode=enums.ParseMode.MARKDOWN)


_SPEEDTEST_RUNNING = [False]  # v177: ek time par ek hi speedtest


async def _run_speedtest(client, uid):
    """v177: host ki download/upload speed napo (halka tareeka —
    speedtest-cli package nahi joda, aiohttp se Cloudflare ke speed
    endpoint par 10 MB down + 5 MB up). Owner-only, background me."""
    if _SPEEDTEST_RUNNING[0]:
        await client.send_message(uid, "⏳ Speedtest pehle se chal raha hai, ruko.")
        return
    _SPEEDTEST_RUNNING[0] = True
    status = None
    try:
        status = await client.send_message(
            uid, "🚀 **Speedtest chal raha hai...**\nPing nap raha hu ⏳",
            parse_mode=enums.ParseMode.MARKDOWN)
        import aiohttp as _aio
        timeout = _aio.ClientTimeout(total=90)
        async with _aio.ClientSession(timeout=timeout) as sess:
            _t0 = time.time()
            async with sess.get("https://speed.cloudflare.com/__down?bytes=0") as r:
                await r.read()
            ping_ms = (time.time() - _t0) * 1000

            await safe_edit(status, "🚀 **Speedtest chal raha hai...**\n"
                                    "Download nap raha hu ⏳")
            down_bytes = 10 * 1024 * 1024
            got = 0
            _t0 = time.time()
            async with sess.get(
                    f"https://speed.cloudflare.com/__down?bytes={down_bytes}") as r:
                async for chunk in r.content.iter_chunked(256 * 1024):
                    got += len(chunk)
            down_sec = max(time.time() - _t0, 0.001)
            down_mbps = got * 8 / down_sec / 1048576

            await safe_edit(status, "🚀 **Speedtest chal raha hai...**\n"
                                    "Upload nap raha hu ⏳")
            up_bytes = 5 * 1024 * 1024
            _t0 = time.time()
            async with sess.post("https://speed.cloudflare.com/__up",
                                 data=b"\0" * up_bytes) as r:
                await r.read()
            up_sec = max(time.time() - _t0, 0.001)
            up_mbps = up_bytes * 8 / up_sec / 1048576
        body = [
            f"🏓 **Ping:** {ping_ms:.0f} ms",
            f"📥 **Download:** {down_mbps:.2f} Mbps "
            f"({down_mbps / 8:.2f} MB/s)",
            f"📤 **Upload:** {up_mbps:.2f} Mbps "
            f"({up_mbps / 8:.2f} MB/s)",  # v183: speedtest par bar nahi
            f"⏳ **Bot Uptime:** "
            f"{time_formatter(int(time.time() - _BOT_START_TIME) * 1000)}",
            # v184: lambi note chhoti lines me — block na tode
            "ℹ️ **Ye host ke internet ki**",
            "**speed hai, Telegram ki nahi.**",
            "**Telegram par speed isse**",
            "**kam bhi ho sakti hai.**",
        ]
        await safe_edit(status, _box_lines("Speedtest", body))
    except Exception as e:
        print(f"[SPEEDTEST] fail: {e}", flush=True)
        try:
            if status is not None:
                await safe_edit(
                    status,
                    "❌ **Speedtest fail ho gaya.**\n"
                    "Host se speed server tak connection nahi bana. "
                    "Thodi der baad dobara try karo.")
        except Exception:
            pass
    finally:
        _SPEEDTEST_RUNNING[0] = False


@app.on_message(filters.command("speedtest") & filters.private)
async def speedtest_handler(client, message):
    """v177: owner speedtest (dusre bot ke speedtest.py jaisa, halka)."""
    if not _is_owner(message.chat.id):
        await message.reply_text("⛔ Owner only.")
        return
    asyncio.create_task(_run_speedtest(client, message.chat.id))


_BROADCAST_RUNNING = [False]  # v177: ek time par ek hi broadcast


async def _run_broadcast(client, owner_uid, reply_msg, text):
    """v177: owner broadcast (dusre bot ke gcast jaisa) — sab jaane-
    pehchane users ko. Deploy wala auto-broadcast pehle se tha, ye
    owner ke haath wala hai. Pin nahi karega (spam lagega)."""
    if _BROADCAST_RUNNING[0]:
        await client.send_message(owner_uid, "⏳ Ek broadcast pehle se chal raha hai.")
        return
    _BROADCAST_RUNNING[0] = True
    try:
        users = [u for u in _broadcast_user_ids() if u != owner_uid]
        status = await client.send_message(
            owner_uid,
            f"📢 **Broadcast shuru** — {len(users)} users ko bhej raha hu ⏳",
            parse_mode=enums.ParseMode.MARKDOWN)
        sent = failed = 0
        for i, uid in enumerate(users, 1):
            try:
                if reply_msg is not None:
                    await reply_msg.copy(chat_id=uid)
                else:
                    await client.send_message(
                        uid, text, parse_mode=enums.ParseMode.MARKDOWN)
                sent += 1
            except FloodWait as e:
                _w = min(int(getattr(e, "value", 5)) + 1, 60)
                print(f"[BROADCAST] FloodWait {_w}s uid={uid}", flush=True)
                await asyncio.sleep(_w)
                try:
                    if reply_msg is not None:
                        await reply_msg.copy(chat_id=uid)
                    else:
                        await client.send_message(
                            uid, text, parse_mode=enums.ParseMode.MARKDOWN)
                    sent += 1
                except Exception:
                    failed += 1
            except Exception:
                failed += 1
            if i % 20 == 0:
                await safe_edit(
                    status,
                    f"📢 **Broadcast chal raha hai** — {i}/{len(users)}\n"
                    f"✅ {sent}  ❌ {failed}")
            await asyncio.sleep(max(UPDATE_BROADCAST_GAP, 0.1))
        body = [
            "✅ **Broadcast Complete!**",
            f"**{_heart_bar(100)} 100%**",  # v186: heart bar tree block ke andar
            "",
            f"**Bheja: {sent} users ko**",
            f"**Fail: {failed} users**",
            "**(bot block / account**",
            "**band ho sakta hai)**",
        ]
        await safe_edit(status, _box_lines("Broadcast", body))
    except Exception as e:
        print(f"[BROADCAST] fail: {e}", flush=True)
    finally:
        _BROADCAST_RUNNING[0] = False


@app.on_message(filters.command("broadcast") & filters.private)
async def broadcast_handler(client, message):
    """v177: owner broadcast — kisi message par reply karke /broadcast,
    ya /broadcast ke saath text likho."""
    uid = message.chat.id
    if not _is_owner(uid):
        await message.reply_text("⛔ Owner only.")
        return
    reply_msg = message.reply_to_message
    text = ""
    if reply_msg is None:
        parts = (message.text or "").split(None, 1)
        text = parts[1].strip() if len(parts) > 1 else ""
        if not text:
            await message.reply_text(
                "📢 **Broadcast**\n\n"
                "Jo message sab users ko bhejna hai, uspar reply karke "
                "`/broadcast` likho.\n"
                "Ya seedha likho: `/broadcast tumhara message`",
                parse_mode=enums.ParseMode.MARKDOWN)
            return
    asyncio.create_task(_run_broadcast(client, uid, reply_msg, text))


# --- v72: /free (one-time 10-msg trial), /makeadmin ---
@app.on_message(filters.command("free") & filters.private)
async def free_handler(client, message):
    """Ek ID par SIRF EK BAAR: 10 messages ka free trial.
    Pehle se allowed (normal/premium/owner) ho to /free ki zaroorat nahi.
    Dobara /free chalane par refuse hoga — record free_used.json me hai
    (backup channel me bhi jata hai, redeploy se reset nahi hoga)."""
    uid = message.chat.id
    if _is_owner(uid) or _is_premium(uid):
        await message.reply_text("✅ Tumhare paas pehle se premium access hai, /free ki zaroorat nahi hai.")
        return
    data = _free_load()
    if str(uid) in data:
        await message.reply_text(
            "⛔ Tum /free pehle hi use kar chuke ho — ye sirf ek baar milta hai.\n"
            "Aage ke liye owner se premium lo.")
        return
    if _is_allowed(uid):
        # v172: asli access hai tabhi roko — expired premium wala
        # allowed list me pada ho to use trial mil sakta hai.
        await message.reply_text("✅ Tumhare paas pehle se access hai, /free ki zaroorat nahi hai.")
        return
    # v172: atomic read-modify-write
    _update_store(FREE_FILE, {},
                  lambda d: (d.__setitem__(str(uid), {"remaining": FREE_LIMIT, "used": True}), d)[1])
    await _backup_now(FREE_FILE)  # v168
    _update_store(ALLOWED_FILE, [],
                  lambda d: sorted({int(x) for x in d if str(x).isdigit()} | {uid}))
    await _backup_now(ALLOWED_FILE)  # v168
    await message.reply_text(
        "🎉 **FREE trial mil gaya!**\n\n"
        f"• Sirf **{FREE_LIMIT} messages** nikal sakte ho (total, sab batches mila ke)\n"
        "• Batch me range 10 se zyada di to wo shuru hi nahi hoga — chhota range do\n"
        "• Ye **sirf ek baar** milta hai, dobara `/free` nahi chalega\n"
        "• Trial khatam hone par access band ho jayega, phir premium lena hoga\n\n"
        "Shuru karo: /start karo aur 'Start Forwarding Now' dabao, pehli link bhejo, phir aakhri link bhejo (10 tak).",
        parse_mode=enums.ParseMode.MARKDOWN)




@app.on_message(filters.command("plan") & filters.private)
async def plan_handler(client, message):
    """User apna plan premium card style me dekhe."""
    uid = message.chat.id
    if not _is_allowed(uid):
        await message.reply_text("⛔ Access denied.")
        return
    card = await _premium_card(uid, client)
    has_session = uid in USER_CLIENTS or str(uid) in _load_json(SESSIONS_FILE, {})
    login = "🟢 Logged in" if has_session else "🔴 Not logged in (`/login` karo)"
    await message.reply_text(f"{card}\n\n🔑 {login}")


async def _send_long_text(message, text, parse_mode=None, limit=4000):
    """v104: lamba text (jaise /help) Telegram ki 4096-char limit me
    tukdo me bhejo — line boundary par todo, taaki Markdown na toote."""
    if len(text) <= limit:
        await message.reply_text(text, parse_mode=parse_mode)
        return
    _chunks = []
    _cur = ""
    for _line in text.split("\n"):
        if _cur and len(_cur) + len(_line) + 1 > limit:
            _chunks.append(_cur)
            _cur = _line
        else:
            _cur = _cur + "\n" + _line if _cur else _line
    if _cur:
        _chunks.append(_cur)
    for _c in _chunks:
        await message.reply_text(_c, parse_mode=parse_mode)


def _help_text():
    """v177: poori guide ka text (help page banane ke liye alag kiya)."""
    return (
        "𝐕𝐈𝐋𝐋𝐀𝐍 — 𝐆𝐮𝐢𝐝𝐞 (𝐬𝐚𝐛 𝐜𝐨𝐦𝐦𝐚𝐧𝐝𝐬 𝐤𝐚 𝐮𝐬𝐞)\n"
        "\n"
        "🆕 NEW UPDATES — kya naya hai, kaise use hoga:\n"
        "• /batch (UNIFIED) — Channel ID do, public/private/folder khud pehchan lega; folder group me `extract` ya `clone` chuno.\n"
        "• /sendall (UNIFIED) — Ek message bhejo ya pehli link bhejo (range) — dono ek hi command me.\n"
        "• /makeadmin — Pehle se admin wale channels skip honge, sirf baaki me admin banega.\n"
        "• /pin — Link/ID/text se pin karo, comma se ek saath bhi.\n"
        "• Pin-copy — Source me pinned ho to dest channel me bhi pin hoga (sendall/sendallrange/fbatch/clone/batch-channel).\n"
        "• Net-resilience — Connection reset par download retry (2s/5s) + file retry (8s).\n"
        "• /ai hata diya gaya hai.\n"
        "• v101 — /public, /clone, /sendallrange HATA DIYE (sirf /batch + /sendall); channel se batch niklega to apna alag channel banega (ek ID = ek channel), bot auto-admin, pin-copy.\n"
        "• v102 — SRC jaisa interface: /start me naam + FREE (X/10 Used) + Target + RAM Buffer; Start Forwarding Now se Public/Private mode chuno; /setchannel se destination set karo; Full Account Reset (confirm ke saath).\n"
        "• v103 — Auto-dest har source ke liye: channel -> apna channel, group -> apna group (folderwise); ek ID = ek channel + ek group, bot auto-admin; /batch link-first prompt; stylish fancy headings.\n"
        "• v104 — Bugfix: /help ab tukdo me aayega (lamba hone par bhi chalega); Public/Private mode buttons aur /batch ka crash theek hua.\n"
        "• v105 — Speed: auto-dest channel/group par private batch ka 10s gap hata (personal chat par waisa hi); clone/fbatch gap 2s -> 1s.\n"
        "• v106 — /buy direct: button dabate hi owner ka chat khulega, message pehle se likha hoga (bold me).\n"
        "• v107 — Restart message stylish: update ka message ab fancy + sundar aayega.\n"
        "• v108 — Range UNLIMITED (5000 wala cap hata); dusri link se end ID (pehli link phir dusri link wala flow wapas); topic link ka start fix.\n"
        "• v109 — Dest progress card: auto channel/group me bhi uploading + speed + File X/Y dikhega (stylish).\n"
        "• v110 — Progress card ARROW design (20 me se chuna): sab kuch bold, ▶/▷ bar.\n"
        "• v111 — Restart fix: auto-dest group/channel ab backup se wapas aayega, restart par dusra group nahi banega.\n"
        "• v112 — Dest rule: /settings me chat ID set ho to batch wahi jayega (auto-dest nahi chalega); na ho to group -> auto group, channel -> auto channel.\n"
        "• v113 — Progress card animated: SRC BOT BY MR VILLAN typewriter, blinking dots, right-end ➤ arrows (right side open).\n"
        "• v114 — Card fix: cover lines 2 chhoti (end ➤ ab text ke edge par), File line + status me ⏳ Bacha dikhega.\n"
        "• v115 — Smooth animation: typewriter/blink ab har edit par ek kadam aage (pehle ulta chalta tha), card har 1s update.\n"
        "• v116 — Card fix: border max 30 (phone par wrap nahi hoga), clone batch me DM me bhi wahi progress card + stats.\n"
        "• v117 — Card chhota: 5 lines hata di (divider/footer/bottom) — sirf top border + header + progress lines.\n"
        "• v118 — Speed fix: card edits ab background me (upload kabhi edit ka wait nahi karega), speed wapas ~4-5 MB/s.\n"
        "• v119 — Footer wapas: har side 5 dots, ● bari bari aage-peeche chalta hai (ping-pong blink).\n"
        "• v120 — Poora card wapas (14 lines, user ke paste jaisa): border 24, footer 5 dots + blink waise hi.\n"
        "• v121 — Header naya: typewriter ki jagah ghumta spinner (◐◑◒◓) VILLAN ke pehle.\n"
        "• v122 — Fail fix: khaali message par card nahi banega (fetch pehle), rate limit ka load kam.\n"
        "• v123 — /batch hata diya: batch ab sirf Start Forwarding se (button); pehle se auto channel/group ho to poochhega — purana wala ya naya banao (source ke naam se).\n"
        "• v124 — /check diagnostic: ek message ka link do, bot batayega usme use kya dikhta hai (video/photo/text/khaali) + batch shuru hote hi log me source ka naam aayega.\n"
        "• v125 — /check raw media type dikhata hai; unsupported type ko paid/Stars lock nahi maana jayega.\n"
        "• v126 — batch khud pehli NO MEDIA/TEXT fail par raw media type log me likhega ([RAW-MEDIA]), /check chalane ki zaroorat nahi.\n"
        "• v127 — /groups: ID ke saare groups/channels dikhao, 1 click (confirm ke saath) se sabse exit karo; bot ke log/backup/auto-dest safe rahenge.\n"
        "• v128 — /groups ab copyright wale alag dikhata hai (Telegram ki restriction me 'copyright' ho to) — 1 click se SIRF copyright wale chhodo, ya sabhi; khud ke banaye hue list me nahi aate. /removecopyright command bhi hai — sirf copyright wale dikhata/chhodta hai.\n"
        "• v129 — /groups HATA DIYA, sirf /removecopyright hai: pehle batayega kitne channel aur kitne group par copyright aaya hai (count + list), phir 1 click me saare copyright wale chhut jayenge.\n"
        "\n"
        "1. /login — Apne number se sign in karo (OTP aayega, phir 2FA ho to wo bhi). Bina login ke private groups/channels nahi khulenge.\n"
        "2. /logout — Session khatam karo.\n"
        "3. Batch (Start Forwarding se) — /batch hata diya gaya hai. Batch chalane ke liye `/start` karo, **🚀 Start Forwarding Now** dabao, Public ya Private chuno, phir source ka LINK bhejo (message link, channel/group link — ya Channel ID / @username bhi chalega). Bot khud pehchan lega — public channel ho to FAST copy, private ho to userbot se, folder wala group ho to poochhega: `extract` ya `clone`. Phir folder ka naam ya `all`, phir range: `100-500` likho, dusri message ki LINK bhejo (uska ID aakhri ID ban jayega), ek number likho, ya `all` likho — range UNLIMITED hai, koi 5000 wali limit nahi. CHANNEL se niklega to tumhare liye ek alag PRIVATE channel banega; GROUP se niklega to ek alag PRIVATE group banega (folderwise — source jaisi hi folders banengi, files wahi jayengi, plain group ki files General me jayengi). Pehle se auto channel/group bana ho to bot POOCHHEGA — purana wala use karun ya source ke naam se naya banaun. Bot dono me auto-admin hoga, aur source me pinned ho to wahan bhi pin hoga. Auto-dest ke liye `/login` zaroori hai, warna personal chat me jayega. Files ek-ek karke, sequencewise aayengi, har file par download + upload progress dikhega.\n"
        "4. /public — Hata diya gaya hai. Sab kuch Start Forwarding se hota hai: /start karo, Start Forwarding Now dabao, Public chuno, public channel ID do, fast copy khud hoga.\n"
        "5. /resume — Batch rukne par: batch rukte hi ek Resume Batch button wala message aayega, us button ko dabao ya /resume likho — batch wahi se shuru hoga jahan ruka tha, pehli file se nahi. Jo files pehle complete ho chuki hain (success ya fail, dono) wo dobara nahi aayengi, sirf aage ki bachi hui files aayengi. Agar beech me naya batch chala diya, to resume latest batch ka hi hoga.\n"
        "6. /clone — Hata diya gaya hai. Sab kuch Start Forwarding se hota hai: folder wale group se Start Forwarding karo, phir `clone` chuno — naya PRIVATE group tumhare account se banega, folders ke saath.\n"
        "7. /create — Naya group banao: pehle group ka naam bhejo, phir topics ke naam ek hi message me (har naam ek line par, ya comma se) bhejo, un naam se folders ban jayenge.\n"
        "8a. /mkchannels — Public channels banao: /mkchannels likho, pehle NAAM bhejo (sab 10 me ek hi dikhega), phir DP photo bhejo ya skip karo (koi default DP nahi lagegi), phir BIO bhejo ya skip karo (koi default bio nahi lagegi), phir 10 username ek hi message me bhejo (line ya comma se). Sirf username alag-alag hoga. Naam + DP + bio sab channels par ek saath lag jayenge. Channel tumhare login account se banega, aur har naye channel me bot ko bhi admin + Post Messages bana diya jayega, taaki baad me bot se bhi broadcast ho sake.\n"
        "8b. /mychannels — Tumhare banaye channels ki list dekho.\n"
        "8c. /sendall — UNIFIED (ek message YA range): kisi message (video / text / image) par reply karke /sendall likho, ya /sendall likh ke agla message bhejo — sab channels me jayega. Ya pehli message ka link bhejo to RANGE mode khul jayega (phir aakhri link do) — /sendallrange ka kaam bhi yahi karta hai. Pehle login account se try hoga, fail ho to bot se try hoga (bot dest me admin + Post Messages ON ho to).\n"
        "8d. /addchannel — Pehle se bana channel jodo: /addchannel likho, phir channel ka link / @username bhejo. Login account us channel ka admin hona chahiye, warna send fail hoga.\n"
        "8e. /sendallrange — Hata diya gaya hai. /sendall use karo: /sendall likh ke pehli link bhejo to range mode khul jayega. Koi limit nahi, audio / video / text sab copy honge, sequencewise, FAST copy se (public source par bot copy pehle).\n"
        "8f. /free — Ek ID par sirf ek baar, 10 messages ka trial.\n"
        "8h. /makeadmin — Saved channels me bot ko add + admin banao (ya /makeadmin @channel). Pehle se admin wale channels SKIP honge, sirf baaki me admin banega.\n"
        "8i. /pin — Group/channel me messages pin karo: /pin likho, group link bhejo, phir link / ID / text bhejo (comma se ek saath bhi chalega). Text do to us text wale saare messages pin honge (max 10).\n"
        "8. /fbatch — Folderwise batch (folderwise kaam ke liye ek hi command hai): pehle SOURCE group/channel ka link bhejo, phir DEST group ka link bhejo. Bot naam padh ke topic samjhega, dest me us naam ka folder banayega, aur us naam wali saari cheezein (pdf / text / video / pic) us folder me sequencewise COPY karega. Delete kuch nahi hoga, source waisa ka waisa rahega. Har file par download + upload progress dikhega, jaise /batch me dikhta hai. Dest me sirf bot admin ho to bhi chalega, par duplicate folder se bachne ke liye dest me login account ko sirf member bana do. Dest group me Topics ON hona chahiye.\n"
        "9. /setchannel — Destination set karo: /setchannel likho, channel/group ID bhejo (jaise -100...), ya \"Save to My Private Chat\" button dabao. Wahi destination /settings wale chat_id me save hota hai.\n"
        "10. /settings — Rename, caption template, word remove/replace, thumbnail, watermark, upload method badlo.\n"
        "11. /plan — Apna plan dekho. /buy — Premium kharido: button dabate hi owner ka chat khul jayega, message pehle se likha hoga (bas send dabao). Payment manual UPI hai.\n"
        "12. /cancel — Chal raha kaam roko (batch, clone, create, fbatch — koi bhi). Batch rokne ke baad resume karne ke liye button ya /resume use karo.\n"
        "\n"
        "Seedha link bhejne par ek file ki copy hogi. Folderwise kaam /batch (folder group) ya /fbatch se hoga.\n"
        "\n"
        f"Owner: `{OWNER_USERNAME}`"
    )


# v177: Help Previous/Next page wala — guide tukdo me, button se page badlo
_HELP_PAGES = {}  # uid -> [page text, ...]


def _help_make_pages(uid):
    text = _help_text()
    pages, cur = [], ""
    for line in text.split("\n"):
        if cur and len(cur) + len(line) + 1 > 1700:
            pages.append(cur)
            cur = line
        else:
            cur = cur + "\n" + line if cur else line
    if cur:
        pages.append(cur)
    _HELP_PAGES[uid] = pages
    return pages


def _help_page_kb(page, total):
    row = []
    if page > 0:
        row.append(InlineKeyboardButton(
            "◀️ Previous", callback_data=f"help_prev_{page}"))
    if page < total - 1:
        row.append(InlineKeyboardButton(
            "Next ▶️", callback_data=f"help_next_{page}"))
    rows = [row] if row else []
    rows.append([InlineKeyboardButton("⬅️ BACK", callback_data="home_start"),
                 InlineKeyboardButton("❌ CLOSE", callback_data="home_close")])
    return InlineKeyboardMarkup(rows)


async def _send_help_page(client, query_or_message, uid, page):
    pages = _HELP_PAGES.get(uid) or _help_make_pages(uid)
    page = max(0, min(page, len(pages) - 1))
    text = (f"📖 **Help & Guide — Page {page + 1}/{len(pages)}**\n\n"
            + pages[page])
    kb = _help_page_kb(page, len(pages))
    msg = getattr(query_or_message, "message", query_or_message)
    try:
        await msg.edit_text(text, parse_mode=enums.ParseMode.MARKDOWN,
                            reply_markup=kb)
    except Exception:
        try:
            await client.send_message(uid, text,
                                      parse_mode=enums.ParseMode.MARKDOWN,
                                      reply_markup=kb)
        except Exception:
            pass


@app.on_message(filters.command("help") & filters.private)
async def help_handler(client, message):
    """Bot kaise use karein — Previous/Next page wali guide (v177)."""
    _help_make_pages(message.chat.id)
    pages = _HELP_PAGES[message.chat.id]
    await message.reply_text(
        f"📖 **Help & Guide — Page 1/{len(pages)}**\n\n" + pages[0],
        parse_mode=enums.ParseMode.MARKDOWN,
        reply_markup=_help_page_kb(0, len(pages)))


def _buy_owner_url():
    """v106: owner ke chat ka link, buy wala message pehle se likha hua
    (fancy BOLD — t.me ?text= me plain text hi jata hai, isliye Unicode
    bold use kiya hai)."""
    from urllib.parse import quote as _quote
    _uname = (OWNER_USERNAME or "").lstrip("@")
    _want = _fancy("Hello brother, I want to buy premium SRC bot")
    return f"https://t.me/{_uname}?text={_quote(_want)}"


@app.on_message(filters.command("buy") & filters.private)
async def buy_handler(client, message):
    """v194: UPI set ho to QR payment, warna v106 owner-chat wala."""
    await _send_buy(client, message, message.chat.id)


@app.on_message(filters.command("logout") & filters.private)
async def logout_handler(client, message):
    uid = message.chat.id
    await _cleanup_login(uid)
    await _logout_user(uid)
    await message.reply_text(
        "👋 Logged out. Use /login to sign in again."
    )






def _groups_is_copyright(chat):
    """v128: chat par copyright restriction hai ya nahi. Telegram jab kisi
    group/channel par copyright action leta hai to restriction_reason me
    reason 'copyright' aata hai (Pyrogram use Chat.restrictions me deta hai)."""
    try:
        _rs = getattr(chat, "restrictions", None) or []
        for _r in _rs:
            _reason = (getattr(_r, "reason", "") or "")
            _text = (getattr(_r, "text", "") or "")
            if "copyright" in (_reason + " " + _text).lower():
                return True
    except Exception:
        pass
    return False


async def _rc_leave_prompt(client, query):
    """v129: 'Saare copyright wale chhodo' dabane par confirm screen."""
    uid = query.from_user.id
    _ids = _RC_PENDING.get(uid) or []
    if not _ids:
        try:
            await query.answer("List khatam ho gayi — dobara /removecopyright chalao.", show_alert=True)
        except Exception:
            pass
        return
    try:
        await query.answer()
    except Exception:
        pass
    _kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"✅ Haan, saare copyright wale chhodo ({len(_ids)})", callback_data="rc_confirm")],
        [InlineKeyboardButton("❌ Cancel", callback_data="rc_cancel")],
    ])
    _text = (
        f"⚠️ **Pakka? {len(_ids)} copyright wale channels/groups se exit hoga.**\n\n"
        "Ye wapas nahi aayega — dobara join karna ho to link/invite chahiye hoga.\n"
        "Jo groups/channels tumne khud banaye hain (creator ho), wo nahi chhutege — wo alag se delete karne padte hain.\n\n"
        "Confirm karne ke liye button dabao. 👇"
    )
    try:
        await query.message.edit_text(_text, parse_mode=enums.ParseMode.MARKDOWN, reply_markup=_kb)
    except Exception:
        await query.message.reply_text(_text, parse_mode=enums.ParseMode.MARKDOWN, reply_markup=_kb)


async def _rc_leave_all(client, query):
    """v129: pending list ke saare copyright wale channels/groups se exit karwao."""
    uid = query.from_user.id
    _ids = _RC_PENDING.pop(uid, None) or []
    if not _ids:
        try:
            await query.answer("List khatam ho gayi — dobara /removecopyright chalao.", show_alert=True)
        except Exception:
            pass
        return
    userbot = await get_userbot(uid)
    if userbot is None:
        await query.message.reply_text("❌ Login required. Use /login first.")
        return
    try:
        await query.answer("🚪 Copyright wale chhut rahe hain...")
    except Exception:
        pass
    try:
        await query.message.edit_text(
            f"🚪 **{len(_ids)} copyright wale channels/groups se exit ho raha hai...**\nRuko, ye thoda time lega.",
            parse_mode=enums.ParseMode.MARKDOWN)
    except Exception:
        pass
    _ok = 0
    _fail = []
    for _cid in _ids:
        try:
            await userbot.leave_chat(_cid)
            _ok += 1
        except FloodWait as e:
            await _flood_sleep(e.value)  # v172: cap
            try:
                await userbot.leave_chat(_cid)
                _ok += 1
            except Exception as e2:
                _fail.append((_cid, str(e2)[:80]))
        except Exception as e:
            _fail.append((_cid, str(e)[:80]))
        # Har leave ke beech 1s gap — FloodWait se bachne ke liye.
        await asyncio.sleep(1)
    _lines = [f"🚪 **Exit ho gaya!**\n\n✅ Chhode: `{_ok}`\n❌ Fail: `{len(_fail)}`"]
    if _fail:
        _lines.append("\nFail hue (creator ho ya permission nahi):")
        for _cid, _err in _fail[:20]:
            _err = _err.replace("*", "").replace("_", "").replace("[", "").replace("]", "").replace("`", "")
            _lines.append(f"• `{_cid}` — {_err}")
        if len(_fail) > 20:
            _lines.append(f"...aur {len(_fail) - 20} aur")
    _text = "\n".join(_lines)
    try:
        await query.message.edit_text(_text, parse_mode=enums.ParseMode.MARKDOWN)
    except Exception:
        await query.message.reply_text(_text, parse_mode=enums.ParseMode.MARKDOWN)













# --- v96 PIN: /pin — kisi group/channel me messages pin karo ---
# Flow: /pin -> group/channel link -> kya pin karna hai (ek line me ek)
# Har line ho sakti hai: message link (t.me/.../123), sirf ID (123),
# ya plain text (us text wala message dhoondh kar pin karega — sirf
# tab jab EXACTLY 1 match mile, warna fail list me batayega).
# v96 text-pin update: text do to us text wale saare messages pin honge
# (max 10) — sirf 1 match wali shart hata di.
# Pin pehle userbot (login account) se, phir bot se — _pin_delivered
# reuse. Pin fail = delivery fail nahi, report me aayega.
PIN_STATES = {}  # uid -> {"step": "WAITING_GROUP"/"WAITING_ITEMS", "group": chat_id, "title": str}


async def run_pin(client, uid, group_chat, status_msg, items):
    """items: [{"chat": chat_id|None, "msg_id": int|None, "text": str|None, "label": str}]"""
    userbot = await get_userbot(uid)
    if not userbot:
        await message_reply(status_msg, "❌ Pehle `/login` karo — pin tumhare account se hoga.")
        return
    pinned, failed = [], []
    for it in items:
        _chat = it.get("chat") or group_chat
        _mid = it.get("msg_id")
        _label = it.get("label") or str(_mid or it.get("text") or "?")
        if _mid is None and it.get("text"):
            # v96 text-pin: us text wale saare messages pin karo (max 10).
            # Pehle sirf exactly 1 match par pin hota tha — user ne manga
            # ki text do to wo bhi pin ho, isliye ab jitne mile sab pin honge.
            try:
                _found = []
                async for _m in userbot.search_messages(_chat, query=it["text"], limit=10):
                    if _m and getattr(_m, "id", None):
                        _found.append(int(_m.id))
                if not _found:
                    failed.append((_label, "text se koi message nahi mila"))
                    continue
                _ok_n = 0
                for _fid in _found:
                    if await _pin_delivered(userbot, client, _chat, _fid):
                        _ok_n += 1
                    await asyncio.sleep(1)
                if _ok_n:
                    pinned.append(f"{_label} ({_ok_n} mile)")
                else:
                    failed.append((_label, "pin fail — login account/bot ko pin ka haq nahi hai"))
                continue
            except Exception as e:
                failed.append((_label, str(e)))
                continue
        if _mid is None:
            failed.append((_label, "ID/link samajh nahi aaya"))
            continue
        if await _pin_delivered(userbot, client, _chat, int(_mid)):
            pinned.append(_label)
        else:
            failed.append((_label, "pin fail — login account/bot ko pin ka haq nahi hai"))
        await asyncio.sleep(1)
    done = ("✅ 𝐏𝐢𝐧 𝐜𝐨𝐦𝐩𝐥𝐞𝐭𝐞!\n"
            f"📌 Pinned: `{len(pinned)}` | ❌ Failed: `{len(failed)}`")
    if pinned:
        done += "\n" + "\n".join(f"• {x}" for x in pinned[:20])
    if failed:
        done += "\n❌ Fail hue:"
        for _lab, _err in failed[:20]:
            done += f"\n• {_lab} — {_err}"
    await finish_status(status_msg, done)













# --- LOGIN FLOW (har user apne number se login karega) ---
async def _cleanup_login(uid):
    st = LOGIN_STATES.pop(uid, None)
    if st and st.get("tmp"):
        try:
            await st["tmp"].disconnect()
        except Exception:
            pass


@app.on_message(filters.command("login") & filters.private)
async def login_start_handler(client, message):
    uid = message.chat.id
    if not await _has_joined(uid, force=True):
        await _send_join_wall(message)
        return
    if not _is_allowed(uid):
        await message.reply_text(
            "⛔ Access denied. Owner se contact karo."
        )
        return
    await _cleanup_login(uid)
    LOGIN_STATES[uid] = {"step": "PHONE"}
    await message.reply_text(
        "**📱 SECURE LOGIN**\n"
        "**━━━━━━━━━━━━━━━**\n"
        "**STEP 1/3 — Phone Number**\n\n"
        "**📞 Apna phone number bhejein**\n"
        "**country code ke saath**\n"
        "**Example:** `+919876543210`\n\n"
        "**❌ Cancel:** `/cancel`",
        parse_mode=enums.ParseMode.MARKDOWN,
    )


async def _finish_login(client, message, st):
    uid = message.chat.id
    tmp = st["tmp"]
    try:
        me = await tmp.get_me()
        sess = await tmp.export_session_string()
    except Exception as e:
        await message.reply_text(f"❌ Session banane me error: `{e}`")
        await _cleanup_login(uid)
        return
    # v168: owner login kare aur restore pending ho to pehle uske
    # account se backup group se purana data (sabke login/premium)
    # wapas lao — session save karne se PEHLE, taaki fresh container
    # ki khaali file purane data ko roke/mitaye nahi.
    _restore_summary = None
    if _is_owner(uid):
        _restore_summary = await _backup_restore_on_owner_login(tmp)
    # Purana session ho to hatao, naya save karo, aur isi connected
    # client ko is user ka persistent userbot banao (disconnect nahi!)
    old = USER_CLIENTS.get(uid)
    if old is not None and old is not tmp:
        try:
            await old.disconnect()
        except Exception:
            pass
    # v172: atomic read-modify-write
    _update_store(SESSIONS_FILE, {},
                  lambda d: (d.__setitem__(str(uid), sess), d)[1])
    await _backup_now(SESSIONS_FILE)  # v168: login pakka backup
    USER_CLIENTS[uid] = tmp
    LOGIN_STATES.pop(uid, None)

    name = f"@{me.username}" if me.username else me.first_name
    await message.reply_text(
        "**✅ LOGIN SUCCESSFUL**\n"
        "**━━━━━━━━━━━━━━━**\n"
        f"**🎉 Welcome, {name}!**\n\n"
        "**🔗 Account successfully linked!**\n\n"
        "**📌 Next Steps:**\n"
        "**• /batch — Bulk extraction**\n"
        "**• Channel link — Direct extract**\n\n"
        "**⚠️ Security: OTP/password wale**\n"
        "**messages delete kar dein.**\n\n"
        "**🚪 Logout:** `/logout`",
        parse_mode=enums.ParseMode.MARKDOWN,
    )
    if _restore_summary:
        try:
            await message.reply_text(_restore_summary,
                                     parse_mode=enums.ParseMode.MARKDOWN)
        except Exception:
            pass
    try:
        await message.delete()
    except Exception:
        pass


async def handle_login_step(client, message):
    uid = message.chat.id
    st = LOGIN_STATES.get(uid)
    if not st:
        return
    text = message.text.strip()

    if st["step"] == "PHONE":
        phone = re.sub(r"[\s\-()]", "", text)
        if not re.fullmatch(r"\+\d{7,15}", phone):
            await message.reply_text(
                "❌ Number sahi format me bhejo, jaise `+919876543210`"
            )
            return
        tmp = Client(
            f"login_{uid}", api_id=API_ID, api_hash=API_HASH, in_memory=True
        )
        try:
            await tmp.connect()
            sent = await tmp.send_code(phone)
        except FloodWait as e:
            try:
                await tmp.disconnect()
            except Exception:
                pass
            await message.reply_text(
                f"⏳ Telegram ne rok diya hai. `{e.value}` sec baad `/login` dobara try karo."
            )
            await _cleanup_login(uid)
            return
        except (PhoneNumberInvalid, PhoneNumberBanned) as e:
            try:
                await tmp.disconnect()
            except Exception:
                pass
            await message.reply_text(f"❌ Number me problem hai: `{e}`")
            await _cleanup_login(uid)
            return
        except Exception as e:
            try:
                await tmp.disconnect()
            except Exception:
                pass
            await message.reply_text(f"❌ Code bhejne me error: `{e}`")
            await _cleanup_login(uid)
            return
        st.update({
            "step": "OTP",
            "phone": phone,
            "phone_code_hash": sent.phone_code_hash,
            "tmp": tmp,
        })
        code_type = str(getattr(sent, "type", "") or "")
        print(f"[LOGIN] code sent -> type={code_type}", flush=True)
        if "SMS" in code_type:
            hint = ("**📱 Code SMS se bheja gaya hai —**\n"
                    "**apne SMS inbox me check karo.**")
        elif "CALL" in code_type:
            hint = "**📞 Code CALL par aayega — call ka wait karo.**"
        else:
            hint = ("**📱 Code SMS par NAHI aayega!**\n"
                    "**Telegram app ke andar 'Telegram' naam wali**\n"
                    "**official chat me aayega.**\n"
                    "**Jis device me ye number login hai,**\n"
                    "**wahan chat list me sabse upar dekho.**")
        await message.reply_text(
            "**📩 VERIFICATION**\n"
            "**━━━━━━━━━━━━━━━**\n"
            "**STEP 2/3 — OTP Code**\n\n"
            f"{hint}\n\n"
            "**🔑 Wo OTP code yahan bhejein.**\n\n"
            "**❌ Cancel:** `/cancel`",
            parse_mode=enums.ParseMode.MARKDOWN,
        )
        return

    if st["step"] == "OTP":
        otp = re.sub(r"\D", "", text)
        if len(otp) < 4:
            await message.reply_text("❌ Sahi OTP bhejo.")
            return
        tmp = st["tmp"]
        try:
            await tmp.sign_in(st["phone"], st["phone_code_hash"], otp)
        except PhoneCodeInvalid:
            await message.reply_text("❌ OTP galat hai, dobara bhejo.")
            return
        except PhoneCodeExpired:
            await message.reply_text(
                "❌ OTP expire ho gaya. `/login` se dobara shuru karo."
            )
            await _cleanup_login(uid)
            return
        except SessionPasswordNeeded:
            st["step"] = "PASSWORD"
            await message.reply_text(
                "**🔐 2-STEP VERIFICATION**\n"
                "**━━━━━━━━━━━━━━━**\n"
                "**STEP 3/3 — Password**\n\n"
                "**🛡️ Is account par 2-step verification**\n"
                "**enabled hai.**\n\n"
                "**🔑 Apna password bhejein.**\n\n"
                "**⚠️ Ye message baad me delete kar dein.**\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        except FloodWait as e:
            await message.reply_text(
                f"⏳ `{e.value}` sec wait karke OTP dobara bhejo."
            )
            return
        except Exception as e:
            await message.reply_text(f"❌ Login fail: `{e}`")
            await _cleanup_login(uid)
            return
        await _finish_login(client, message, st)
        return

    if st["step"] == "PASSWORD":
        tmp = st["tmp"]
        try:
            await tmp.check_password(text)
        except PasswordHashInvalid:
            await message.reply_text("❌ Password galat hai, dobara bhejo.")
            return
        except Exception as e:
            await message.reply_text(f"❌ Login fail: `{e}`")
            await _cleanup_login(uid)
            return
        await _finish_login(client, message, st)
        return


# --- USER SETTINGS (customize panel) ---
SETTINGS_FILE = os.environ.get("SETTINGS_FILE", os.path.join(DATA_DIR, "user_settings.json"))
SETTING_STATES = {}  # uid -> {"action": ...}

DEFAULT_SETTINGS = {
    "chat_id": None,        # files kahan bheji jayein (None = khud ko)
    "rename_tag": None,     # filename me [Tag] prefix
    "caption": None,        # caption template ({filename} supported)
    "replace_words": [],    # [[old, new], ...]
    "remove_words": [],     # [w1, w2, ...]
    "thumb_file_id": None,  # custom thumbnail
    "pdf_wm": None,         # PDF watermark text
    "video_wm": None,       # video watermark text
    "upload_as_doc": False, # video ko document ki tarah bhejo
    "priority_mode": False, # v151: pehle PDF/chhoti files, badi video baad me
}


def get_settings(uid):
    all_s = _load_json(SETTINGS_FILE, {})
    s = dict(DEFAULT_SETTINGS)
    s.update(all_s.get(str(uid), {}))
    return s


def save_settings(uid, s):
    # v172: atomic read-modify-write
    _update_store(SETTINGS_FILE, {},
                  lambda d: (d.__setitem__(str(uid), s), d)[1])


def update_setting(uid, key, value):
    # v172: poora read-modify-write ek lock me
    def _mut(all_s):
        s = dict(DEFAULT_SETTINGS)
        s.update(all_s.get(str(uid), {}))
        s[key] = value
        all_s[str(uid)] = s
        return all_s
    _update_store(SETTINGS_FILE, {}, _mut)


def reset_settings(uid):
    # v172: atomic read-modify-write
    _update_store(SETTINGS_FILE, {}, lambda d: (d.pop(str(uid), None), d)[1])


def settings_keyboard(uid):
    s = get_settings(uid)
    on = lambda v: "✅" if v else ""
    um = "Document" if s["upload_as_doc"] else "Auto"
    kb = [
        [InlineKeyboardButton("Set Chat ID", callback_data="st_chat"),
         InlineKeyboardButton("Set Rename Tag", callback_data="st_rename")],
        [InlineKeyboardButton("Caption", callback_data="st_caption"),
         InlineKeyboardButton("Replace Words", callback_data="st_replace")],
        [InlineKeyboardButton("Remove Words", callback_data="st_remove"),
         InlineKeyboardButton("Reset", callback_data="st_reset")],
        [InlineKeyboardButton("Session Login", callback_data="st_login"),
         InlineKeyboardButton("Logout", callback_data="st_logout")],
        [InlineKeyboardButton(f"{on(s['thumb_file_id'])} Set Thumbnail".strip(),
                              callback_data="st_thumb"),
         InlineKeyboardButton("Remove Thumbnail", callback_data="st_unthumb")],
        [InlineKeyboardButton(f"{on(s['pdf_wm'])} PDF Wtmrk".strip(),
                              callback_data="st_pdfwm"),
         InlineKeyboardButton(f"{on(s['video_wm'])} Video Wtmrk".strip(),
                              callback_data="st_videowm")],
        [InlineKeyboardButton(f"Upload Method: {um}",
                              callback_data="st_uploadmethod")],
        [InlineKeyboardButton("Report Errors ↗", callback_data="st_report")],
    ]
    return InlineKeyboardMarkup(kb)


def apply_text_rules(text, s):
    """Caption/text par remove_words -> replace_words lagao (case-insensitive).
    v43: pehle ye rules sirf filename par lagte the, isliye caption dekh
    kar lagta tha 'kaam nahi kar raha' — ab caption/text par bhi lagenge."""
    out = text or ""
    for w in s.get("remove_words", []):
        if w:
            out = re.sub(re.escape(w), "", out, flags=re.IGNORECASE)
    for pair in s.get("replace_words", []):
        if isinstance(pair, (list, tuple)) and len(pair) == 2 and pair[0]:
            out = re.sub(re.escape(pair[0]), lambda m: pair[1], out,
                         flags=re.IGNORECASE)
    out = re.sub(r" {2,}", " ", out).strip()
    return out


def _parse_remove_words(text):
    """v49: Remove words ek saath kai — comma, space ya nayi line, kisi se
    bhi alag karke bhejo. ('x265, PSA, 1080p' ya har line par ek word ya
    space se alag words — teeno ek hi list banenge.) Duplicates hatake,
    order wahi rahega, max 50 words."""
    import re as _re
    seen = set()
    words = []
    for w in _re.split(r"[\s,]+", text or ""):
        w = w.strip()
        if not w:
            continue
        key = w.lower()
        if key in seen:
            continue
        seen.add(key)
        words.append(w)
        if len(words) >= 50:
            break
    return words


def apply_filename_rules(filename, s):
    """remove_words -> replace_words -> rename_tag lagao (filename par).
    v43: matching case-insensitive — 'JOIN' bhi 'join' rule se hatega."""
    name, ext = os.path.splitext(filename)
    name = apply_text_rules(name, s)
    name = re.sub(r"\.{2,}", ".", name)
    name = re.sub(r"\s{2,}", " ", name).strip(" .")
    tag = s.get("rename_tag")
    if tag and not name.startswith(f"[{tag}]"):
        name = f"[{tag}] {name}"
    name = re.sub(r'[\\/*?:"<>|]', "", name).strip()
    if not name:
        name = "file"
    return name + ext


def apply_pdf_watermark(pdf_path, text, tmpdir):
    """Har page par tircha text watermark lagao (pypdf + reportlab)."""
    try:
        from pypdf import PdfReader, PdfWriter
        from reportlab.pdfgen import canvas
        from reportlab.lib.pagesizes import A4
        import io
        reader = PdfReader(pdf_path)
        if not reader.pages:
            return pdf_path
        packet = io.BytesIO()
        c = canvas.Canvas(packet, pagesize=A4)
        c.setFont("Helvetica-Bold", 36)
        c.setFillGray(0.55)
        c.saveState()
        c.translate(297, 420)
        c.rotate(45)
        c.drawCentredString(0, 0, text[:60])
        c.restoreState()
        c.save()
        packet.seek(0)
        wm_page = PdfReader(packet).pages[0]
        writer = PdfWriter()
        for page in reader.pages:
            page.merge_page(wm_page)
            writer.add_page(page)
        out = os.path.join(tmpdir, "wm_" + os.path.basename(pdf_path))
        with open(out, "wb") as f:
            writer.write(f)
        return out
    except Exception as e:
        print(f"PDF watermark failed: {e}", flush=True)
        return pdf_path


def apply_video_watermark(video_path, text, tmpdir):
    """Video par text watermark jalao (ffmpeg). Slow ho sakta hai."""
    try:
        import subprocess
        if not shutil.which("ffmpeg"):
            print("ffmpeg nahi mila, video watermark skip", flush=True)
            return video_path
        out = os.path.join(tmpdir, "wm_" + os.path.basename(video_path))
        safe = re.sub(r"[^a-zA-Z0-9 _-]", "", text)[:40] or "VILLAN"
        cmd = ["ffmpeg", "-y", "-i", video_path, "-vf",
               f"drawtext=text='{safe}':fontsize=28:fontcolor=white@0.85:x=20:y=20",
               "-c:a", "copy", "-preset", "ultrafast", out]
        subprocess.run(cmd, capture_output=True, timeout=7200, check=True)
        if os.path.exists(out) and os.path.getsize(out) > 0:
            return out
        return video_path
    except Exception as e:
        print(f"Video watermark failed: {e}", flush=True)
        return video_path




@app.on_message(filters.command("settings") & filters.private)
async def settings_handler(client, message):
    uid = message.chat.id
    if not _is_allowed(uid):
        await message.reply_text("⛔ Access denied.")
        return
    await message.reply_text(
        "⚙️ Settings",
        parse_mode=enums.ParseMode.MARKDOWN,
        reply_markup=settings_keyboard(uid),
    )


@app.on_callback_query()
async def settings_callbacks(client, query):
    uid = query.from_user.id
    data = query.data or ""
    if data in ("dest_old", "dest_new"):
        # v123: dest choice — purana dest ya naya banao.
        await _resume_dest_choice(client, query, "old" if data == "dest_old" else "new")
        return
    if data in ("foldermode_folder", "foldermode_batch"):  # v181
        _txt181, _kb181 = _apply_folder_mode181(
            uid, "folder" if data == "foldermode_folder" else "batch")
        if _txt181 is None:
            try:
                await query.answer(
                    "Ye choice ab purani ho gayi — dobara shuru karo.",
                    show_alert=True)
            except Exception:
                pass
            return
        try:
            await query.answer()
        except Exception:
            pass
        try:
            await query.message.edit_text(
                _txt181, parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_kb181)
        except Exception:
            try:
                await client.send_message(
                    uid, _txt181, parse_mode=enums.ParseMode.MARKDOWN,
                    reply_markup=_kb181)
            except Exception:
                pass
        return
    if data in ("destkind_group", "destkind_channel"):
        # v134: dest kind choice — group (folderwise) ya channel (flat).
        _st2 = USER_STATES.get(uid) or {}
        if _st2.get("step") != "WAITING_DEST_KIND":
            try:
                await query.answer("Ye choice ab purani ho gayi — dobara batch shuru karo.", show_alert=True)
            except Exception:
                pass
            return
        _st2["dest_kind"] = "group" if data == "destkind_group" else "channel"
        _st2["step"] = "WAITING_RANGE"
        USER_STATES[uid] = _st2
        try:
            await query.answer()
        except Exception:
            pass
        try:
            await query.message.edit_text(
                _range_prompt(_st2), parse_mode=enums.ParseMode.MARKDOWN)
        except Exception:
            try:
                await client.send_message(
                    uid, _range_prompt(_st2), parse_mode=enums.ParseMode.MARKDOWN)
            except Exception:
                pass
        return
    if data == "skipfolder":
        # v136: chal rahe folder ko skip karo (clone/extract) — bache
        # hue messages skipped gine jayenge, agla folder shuru hoga.
        _cur = CLONE_CUR_FOLDER.get(uid)
        if uid not in CLONE_ACTIVE or not _cur:
            try:
                await query.answer("Abhi koi folder nahi chal raha — clone khatam ho gaya lagta hai.", show_alert=True)
            except Exception:
                pass
            return
        CLONE_SKIP.setdefault(uid, set()).add(_cur[0])
        try:
            await query.answer(f"⏭️ Folder '{_cur[1]}' skip ho raha hai…")
        except Exception:
            pass
        try:
            await query.message.edit_text(
                f"⏭️ **Folder skip:** `{_cur[1]}`\n"
                "Agla folder shuru hote hi control yahin wapas aa jayega.",
                parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_control_kb(uid, skip_folder=True))  # v173
        except Exception:
            pass
        return
    if data.startswith("rc_"):
        # v129: /removecopyright — copyright wale chhodne ke buttons.
        if data == "rc_leave":
            await _rc_leave_prompt(client, query)
        elif data == "rc_confirm":
            await _rc_leave_all(client, query)
        elif data == "rc_cancel":
            _RC_PENDING.pop(uid, None)
            try:
                await query.answer("Cancelled.")
            except Exception:
                pass
            try:
                await query.message.edit_text("❌ Cancel kar diya — koi group nahi chhoda.")
            except Exception:
                pass
        return
    if data.startswith(("help_prev_", "help_next_")):  # v177
        try:
            _cur_page = int(data.rsplit("_", 1)[1])
        except Exception:
            _cur_page = 0
        _target = _cur_page - 1 if data.startswith("help_prev_") else _cur_page + 1
        try:
            await query.answer()
        except Exception:
            pass
        await _send_help_page(client, query, uid, _target)
        return
    if data.startswith("owner_"):  # v177: owner button (Stats/Speedtest/Broadcast)
        if not _is_owner(uid):
            try:
                await query.answer("⛔ Ye sirf owner ke liye hai.", show_alert=True)
            except Exception:
                pass
            return
        try:
            await query.answer()
        except Exception:
            pass
        if data == "owner_stats":
            await client.send_message(uid, await _stats_text(client),
                                      parse_mode=enums.ParseMode.MARKDOWN)
        elif data == "owner_speedtest":
            asyncio.create_task(_run_speedtest(client, uid))
        elif data == "owner_broadcast":
            await client.send_message(
                uid,
                "📢 **Broadcast**\n\n"
                "Jo message sab users ko bhejna hai, uspar reply karke "
                "`/broadcast` likho.\n"
                "Ya seedha likho: `/broadcast tumhara message`",
                parse_mode=enums.ParseMode.MARKDOWN)
        return
    if data.startswith("home_"):
        await _handle_home_callbacks(client, query, uid, data)
        return
    if data == "resume_batch":
        try:
            await query.answer("▶️ Resuming batch...")
        except Exception:
            pass
        await _handle_resume(client, uid, query.message)
        return
    if data == "resume_clone":  # v197: clone bhi sirf Resume par
        try:
            await query.answer("▶️ Resuming folder copy...")
        except Exception:
            pass
        _cdata197 = _load_json(CLONE_RESUME_FILE, {})
        _ce197 = _cdata197.get(str(uid)) if isinstance(_cdata197, dict) else None
        if (isinstance(_ce197, dict) and _ce197.get("running")
                and uid not in CLONE_ACTIVE and _is_allowed(uid)):
            asyncio.create_task(run_clone(
                client, uid, _ce197.get("src_chat"), query.message,
                only_topic=_ce197.get("only_topic"),
                range_start=_ce197.get("range_start"),
                range_end=_ce197.get("range_end"),
                dest_override=_ce197.get("dest_override"),
                dest_channel=_ce197.get("dest_channel")))
        else:
            try:
                await client.send_message(
                    uid, "ℹ️ **Koi ruki hui folder copy nahi mili.**")
            except Exception:
                pass
        return
    if data.startswith("ctrl_"):  # v173: card ke control button
        if not _is_allowed(uid):
            try:
                await query.answer("⛔ Permission nahi hai.", show_alert=True)
            except Exception:
                pass
            return
        _paused_load()
        if data == "ctrl_pause":
            PAUSED_USERS.add(uid)
            _paused_save()
            try:
                await query.answer("⏸️ Pause ho gaya — chal rahi file ke baad rukega.")
                await query.message.edit_reply_markup(
                    _control_kb(uid, skip_folder=uid in CLONE_ACTIVE))
            except Exception:
                pass
        elif data == "ctrl_unpause":
            PAUSED_USERS.discard(uid)
            _paused_save()
            try:
                await query.answer("▶️ Resume — kaam wahi se aage badhega.")
                await query.message.edit_reply_markup(
                    _control_kb(uid, skip_folder=uid in CLONE_ACTIVE))
            except Exception:
                pass
        elif data == "ctrl_cancel":
            _hit173 = False
            for _evd in (ACTIVE_BATCHES, CLONE_ACTIVE):
                _ev173 = _evd.get(uid)
                if _ev173 is not None:
                    _ev173.set()
                    _hit173 = True
            _bt173 = BATCH_TASKS.get(uid)
            if _bt173 is not None and not _bt173.done():
                _bt173.cancel()
                _hit173 = True
            try:
                await query.answer("🛑 Cancel ho gaya." if _hit173
                                   else "Abhi koi kaam nahi chal raha.",
                                   show_alert=not _hit173)
            except Exception:
                pass
        elif data in ("ctrl_refresh", "ctrl_status"):  # v198
            _st173 = LIVE_STATS.get(uid)
            try:
                await query.answer("🔄 Refresh ho raha hai...")
            except Exception:
                pass
            if _st173 is not None and (uid in ACTIVE_BATCHES or uid in CLONE_ACTIVE):
                # wahi card turant taaza karo, naya message nahi
                _ok198 = await safe_edit(
                    query.message, _status_card_text(_st173),
                    reply_markup=_control_kb(
                        uid, skip_folder=uid in CLONE_ACTIVE))
                if not _ok198:
                    await client.send_message(
                        uid, _status_card_text(_st173),
                        parse_mode=enums.ParseMode.MARKDOWN,
                        reply_markup=_control_kb(
                            uid, skip_folder=uid in CLONE_ACTIVE))
            else:
                _entry173 = _batch_get_progress(uid)
                if _entry173 and int(_entry173.get("last_done_id", 0)) < int(_entry173.get("end_id", 0)):
                    await client.send_message(
                        uid, "⏸️ **Ek batch ruka hua hai** — Resume dabao to wahi se chalega.",
                        reply_markup=InlineKeyboardMarkup([[
                            InlineKeyboardButton("▶️ Resume Batch", callback_data="resume_batch")]]))
                else:
                    await client.send_message(
                        uid, "ℹ️ Abhi koi kaam nahi chal raha.\n"
                             "Copy shuru karne ke liye /start dabao.")
        elif data == "ctrl_failed_retry":
            try:
                await query.answer("🔁 Failed Retry shuru ho raha hai...")
            except Exception:
                pass
            _safe_task(_run_failed_retry(client, uid), "failed-retry")
        return
    if data == "setchannel_private":
        # v102: destination = apna private chat (settings chat_id clear).
        try:
            await query.answer()
        except Exception:
            pass
        SETCHANNEL_STATES.pop(uid, None)
        update_setting(uid, "chat_id", None)
        await query.message.reply_text(
            "✅ **Destination set to Private Chat!**\n\n"
            "⚠️ Note: Telegram private chat (DM) mein bulk forwarding par 2 ghante ka FloodWait lag sakta hai. "
            "Bade batches ke liye Channel/Group banakar uski ID /setchannel se use karein.\n\n"
            "Ab /start karo aur 'Start Forwarding Now' dabao.",
            parse_mode=enums.ParseMode.MARKDOWN)
        return
    if data == "setchannel_cancel":
        try:
            await query.answer("Cancelled.")
        except Exception:
            pass
        SETCHANNEL_STATES.pop(uid, None)
        try:
            await query.message.delete()
        except Exception:
            pass
        return
    if not data.startswith("st_"):
        return
    if not _is_allowed(uid):
        try:
            await query.answer("⛔ Permission nahi hai.", show_alert=True)
        except Exception:
            pass
        return
    try:
        await query.answer()
    except Exception:
        pass

    if data == "st_chat":
        SETTING_STATES[uid] = {"action": "set_chat_id"}
        await query.message.reply_text(
            "📨 **Set Chat ID**\n\nFiles kis chat me bheji jayein, wo ID bhejo\n"
            "(jaise `-1001234567890`).\nWapas apne paas bhejne ke liye `off` bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_rename":
        SETTING_STATES[uid] = {"action": "set_rename"}
        await query.message.reply_text(
            "🏷️ **Set Rename Tag**\n\nEk tag bhejo, file ka naam `[Tag] naam.ext` hoga.\n"
            "Hatane ke liye `off` bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_caption":
        SETTING_STATES[uid] = {"action": "set_caption"}
        await query.message.reply_text(
            "💬 **Caption**\n\nYe tumhara custom caption destination par lagega, original caption ki jagah. `{filename}` likhne par file ka naam aayega.\n"
            "Jaise: `🔥 {filename}`\nHatane ke liye `off` bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_replace":
        SETTING_STATES[uid] = {"action": "set_replace"}
        await query.message.reply_text(
            "🔄 **Replace Words**\n\nHar line par `purana | naya` bhejo. Ye caption, text aur filename — teeno par lagega.\n"
            "Jaise:\n`x265 | x264`\n`1080p | 720p`\nHatane ke liye `off` bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_remove":
        SETTING_STATES[uid] = {"action": "set_remove"}
        await query.message.reply_text(
            "🧹 **Remove Words**\n\nEk saath KAI words bhej sakte ho — comma, space ya har line par alag word, jo caption, text aur filename se hatane hain.\n"
            "Jaise: `x265, PSA, 1080p`\nHatane ke liye `off` bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_reset":
        reset_settings(uid)
        await query.message.reply_text("♻️ Sab settings reset ho gayi!",
                                       reply_markup=settings_keyboard(uid))
    elif data == "st_login":
        await _cleanup_login(uid)
        LOGIN_STATES[uid] = {"step": "PHONE"}
        await query.message.reply_text(
            "**📱 SECURE LOGIN**\n"
            "**━━━━━━━━━━━━━━━**\n"
            "**STEP 1/3 — Phone Number**\n\n"
            "**📞 Apna phone number bhejein**\n"
            "**country code ke saath**\n"
            "**Example:** `+919876543210`",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_logout":
        await _cleanup_login(uid)
        await _logout_user(uid)
        await query.message.reply_text("👋 Logged out. Use /login to sign in again.")
    elif data == "st_thumb":
        SETTING_STATES[uid] = {"action": "set_thumb"}
        await query.message.reply_text(
            "🖼️ **Set Thumbnail**\n\nThumbnail ke liye ek **photo** bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_unthumb":
        update_setting(uid, "thumb_file_id", None)
        await query.message.reply_text("✅ Thumbnail hata diya.",
                                       reply_markup=settings_keyboard(uid))
    elif data == "st_pdfwm":
        SETTING_STATES[uid] = {"action": "set_pdfwm"}
        await query.message.reply_text(
            "📄 **PDF Watermark**\n\nWatermark text bhejo (PDF ke har page par tircha lagega).\n"
            "Hatane ke liye `off` bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_videowm":
        SETTING_STATES[uid] = {"action": "set_videowm"}
        await query.message.reply_text(
            "🎬 **Video Watermark**\n\nWatermark text bhejo (video par likha aayega).\n"
            "⚠️ Note: video dobara encode hogi, isliye **slow** hoga.\n"
            "Hatane ke liye `off` bhejo.",
            parse_mode=enums.ParseMode.MARKDOWN)
    elif data == "st_uploadmethod":
        s = get_settings(uid)
        update_setting(uid, "upload_as_doc", not s["upload_as_doc"])
        mode = "Document" if not s["upload_as_doc"] else "Auto"
        await query.message.reply_text(f"✅ Upload method: **{mode}**",
                                       parse_mode=enums.ParseMode.MARKDOWN,
                                       reply_markup=settings_keyboard(uid))
    elif data == "st_report":
        SETTING_STATES[uid] = {"action": "report"}
        await query.message.reply_text(
            "🐞 **Report Errors**\n\nKya problem aayi? Detail me likh ke bhejo, owner tak pahuncha dunga.",
            parse_mode=enums.ParseMode.MARKDOWN)


async def handle_setting_input(client, message):
    uid = message.chat.id
    st = SETTING_STATES.get(uid)
    if not st:
        return
    action = st["action"]
    text = (message.text or "").strip()

    async def done(msg):
        SETTING_STATES.pop(uid, None)
        await message.reply_text(msg, parse_mode=enums.ParseMode.MARKDOWN,
                                 reply_markup=settings_keyboard(uid))

    if action == "set_chat_id":
        if text.lower() == "off":
            update_setting(uid, "chat_id", None)
            await done("✅ **Chat ID hata diya. Files ab tumhe milengi.**")
            return
        try:
            cid = int(text)
        except ValueError:
            await message.reply_text("❌ Sahi ID bhejo, jaise `-1001234567890`.")
            return
        update_setting(uid, "chat_id", cid)
        await done(f"✅ **Chat ID set: `{cid}`**\n**Ab files wahi bheji jayengi.**")
    elif action == "set_rename":
        if text.lower() == "off":
            update_setting(uid, "rename_tag", None)
            await done("✅ **Rename tag hata diya.**")
        else:
            update_setting(uid, "rename_tag", text[:40])
            await done(f"✅ **Tag set: `[{text[:40]}]`**")
    elif action == "set_caption":
        if text.lower() == "off":
            update_setting(uid, "caption", None)
            await done("✅ **Caption hata diya.**")
        else:
            update_setting(uid, "caption", text[:500])
            await done("✅ **Caption set ho gaya.**")
    elif action == "set_replace":
        if text.lower() == "off":
            update_setting(uid, "replace_words", [])
            await done("✅ **Replace rules hata diye.**")
        else:
            pairs = []
            for line in text.split("\n"):
                if "|" in line:
                    old, new = line.split("|", 1)
                    old, new = old.strip(), new.strip()
                    if old:
                        pairs.append([old, new])
            update_setting(uid, "replace_words", pairs)
            await done(f"✅ **`{len(pairs)}` replace rules set.**")
    elif action == "set_remove":
        if text.lower() == "off":
            update_setting(uid, "remove_words", [])
            await done("✅ **Remove words hata diye.**")
        else:
            words = _parse_remove_words(text)
            update_setting(uid, "remove_words", words)
            shown = ", ".join(f"`{w}`" for w in words) if words else "koi nahi"
            await done(f"✅ **`{len(words)}` words hatane ke liye set:** {shown}")
    elif action == "set_pdfwm":
        if text.lower() == "off":
            update_setting(uid, "pdf_wm", None)
            await done("✅ **PDF watermark hata diya.**")
        else:
            update_setting(uid, "pdf_wm", text[:60])
            await done(f"✅ **PDF watermark set: `{text[:60]}`**")
    elif action == "set_videowm":
        if text.lower() == "off":
            update_setting(uid, "video_wm", None)
            await done("✅ **Video watermark hata diya.**")
        else:
            update_setting(uid, "video_wm", text[:40])
            await done(f"✅ **Video watermark set: `{text[:40]}`**\n⚠️ **Video slow encode hogi.**")
    elif action == "report":
        if OWNER_ID:
            try:
                await client.send_message(
                    OWNER_ID,
                    f"🐞 **Error report** from `{uid}`:\n\n{text[:1000]}",
                    parse_mode=enums.ParseMode.MARKDOWN)
                await done("✅ **Report owner ko bhej diya.**")
            except Exception:
                await done("❌ **Report nahi bheja ja saka.**")
        else:
            await done("❌ **Owner set nahi hai.**")


@app.on_message(filters.photo & filters.private)
async def mkchannels_dp_handler(client, message):
    uid = message.chat.id
    st = MKCHANNELS_STATES.get(uid)
    if not st or st.get("step") != "WAITING_DP":
        return
    if not _is_allowed(uid):
        MKCHANNELS_STATES.pop(uid, None)
        await message.reply_text("⛔ Access denied.")
        return
    # Photo download karo, ek hi file 10 channels par lagegi
    try:
        dp_path = await message.download(file_name=os.path.join("downloads", f"mkdp_{uid}.jpg"))
    except Exception as e:
        await message.reply_text(f"❌ DP download nahi hui: {e}\nDobara photo bhejo, ya `skip` likho.")
        return
    MKCHANNELS_STATES[uid] = {"step": "WAITING_BIO", "title": st.get("title"), "dp_path": dp_path}
    await message.reply_text(
        "**✅ DP mil gayi!**\n\n"
        "**STEP 3/4 — Ab channel ki BIO bhejo**\n"
        "Ye bio **sab channels me ek hi** lagegi (max 255 chars).\n"
        "Jaise: `Dholu Bholu Kids — Learn, Play, Grow Together`\n"
        "Ya `skip` likho to default bio rahegi.\n\n"
        "**❌ Cancel:** `/cancel`",
        parse_mode=enums.ParseMode.MARKDOWN)


@app.on_message(filters.photo & filters.private)
async def thumb_photo_handler(client, message):
    uid = message.chat.id
    st = SETTING_STATES.get(uid)
    if not st or st.get("action") != "set_thumb":
        return
    if not _is_allowed(uid):
        SETTING_STATES.pop(uid, None)
        await message.reply_text("⛔ Access denied.")
        return
    SETTING_STATES.pop(uid, None)
    file_id = message.photo[-1].file_id
    update_setting(uid, "thumb_file_id", file_id)
    await message.reply_text("✅ Thumbnail set ho gaya!",
                             reply_markup=settings_keyboard(uid))


@app.on_message(
    (filters.photo | filters.video | filters.document | filters.animation | filters.audio | filters.sticker)
    & filters.private
)
async def sendall_media_handler(client, message):
    uid = message.chat.id
    if uid not in SENDALL_STATES:
        return
    if not await _has_joined(uid):
        await _send_join_wall(message)
        return
    if not _is_allowed(uid):
        SENDALL_STATES.pop(uid, None)
        await message.reply_text("⛔ Access denied.")
        return
    SENDALL_STATES.pop(uid, None)
    status_msg = await message.reply_text(
        "📢 **Sendall Started!** Sab channels me ek-ek karke bhej raha hun...")
    await run_sendall(client, uid, message, status_msg)


@app.on_message(
    filters.text
    & filters.private
    & ~filters.command(
        ["start", "batch", "cancel", "login", "logout", "settings",
         "allow", "unallow", "users", "paid", "plan", "help", "buy",
         "mkchannels", "mychannels", "sendall", "free", "makeadmin",
         "addchannel", "sendallrange", "public", "clone", "check", "removecopyright", "watch"]
    )
)
async def message_dispatcher(client, message):
    user_id = message.chat.id
    text = message.text.strip()

    # v40: Force-join gate direct links par bhi (pehle sirf /start, /batch,
    # /login par tha — seedha link bhej kar bypass ho jata tha). Cached hai,
    # isliye har message par API call nahi jaati.
    if not await _has_joined(user_id):
        await _send_join_wall(message)
        return

    # Login flow chal raha ho to wahi handle karega
    if user_id in LOGIN_STATES:
        if not _is_allowed(user_id):
            await _cleanup_login(user_id)
            await message.reply_text("⛔ Access denied.")
            return
        await handle_login_step(client, message)
        return

    # Permission gate: sirf allowed users
    if not _is_allowed(user_id):
        await message.reply_text(
            "⛔ Access denied. Contact the owner."
        )
        return

    # Settings input flow (koi setting ka jawab aa raha ho)
    if user_id in SETTING_STATES:
        await handle_setting_input(client, message)
        return

    # v194: chat watch set karne ke jawab (source/destination)
    if user_id in WATCH_STATES:
        if await _watch_input(client, message):
            return

    # v151: /export flow — link aate hi txt list banao
    if user_id in EXPORT_STATES:
        EXPORT_STATES.pop(user_id, None)
        _esrc = _clone_parse_link(text)
        if _esrc is None:
            await message.reply_text(
                "❌ **Invalid link!** Group/channel ka link bhejo "
                "(jaise `https://t.me/c/1234567890` ya `@groupname`).")
            return
        status_msg = await message.reply_text(
            "📋 **Export shuru** — list ban rahi hai...")
        await run_export(client, user_id, _esrc, status_msg)
        return

    # Clone flow v72: (1) link -> (2) folder -> (3) range -> phir clone
    if user_id in CLONE_STATES:
        _cstep = CLONE_STATES[user_id].get("step")
        if _cstep == "WAITING_LINK":
            src_chat = _clone_parse_link(text)
            if src_chat is None:
                await message.reply_text("❌ **Invalid link!** Source group ka link bhejo "
                                         "(jaise `https://t.me/c/1234567890` ya `@groupname`).")
                return
            CLONE_STATES[user_id] = {"step": "WAITING_FOLDER", "src": src_chat}
            await message.reply_text(
                "**📂 STEP 2/3 — Kaunsa folder nikalna hai?**\n\n"
                "Folder ka **naam** bhejo (jaise `Maths`), ya **`all`** likho to saare folders nikalenge.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if _cstep == "WAITING_FOLDER":
            _folder = text.strip()[:100]
            if not _folder:
                await message.reply_text("❌ Folder ka naam khaali hai. Naam bhejo, ya `all` likho.")
                return
            only_topic = None if _folder.lower() in ("all", "sab", "all folders") else _folder
            CLONE_STATES[user_id] = {"step": "WAITING_RANGE", "src": CLONE_STATES[user_id].get("src"), "folder": only_topic}
            await message.reply_text(
                "**📂 STEP 3/3 — Kahan se kahan tak nikalna hai?**\n\n"
                "Message ID range bhejo, jaise **`100-500`**\n"
                "Ya **`all`** likho to poori history nikalegi.\n"
                "(Ek number, jaise `100`, ka matlab hai 100 se aakhri tak.)\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if _cstep == "WAITING_RANGE":
            _rt = text.strip().lower()
            range_start = range_end = None
            if _rt not in ("all", "sab", "poora", "full"):
                import re as _re
                _m = _re.fullmatch(r"(\d+)\s*-\s*(\d+)", _rt)
                _m1 = _re.fullmatch(r"(\d+)", _rt)
                if _m:
                    range_start, range_end = int(_m.group(1)), int(_m.group(2))
                    if range_start > range_end:
                        range_start, range_end = range_end, range_start
                elif _m1:
                    range_start = int(_m1.group(1))
                else:
                    await message.reply_text("❌ Range samajh nahi aaya. Jaise `100-500` bhejo, ya `all` likho.")
                    return
            _st = CLONE_STATES.pop(user_id)
            status_msg = await message.reply_text(
                "📂 **Clone Started!** Folders aur messages nikal raha hun (ek-ek karke, download + upload dikhega)..."
            )
            await run_clone(client, user_id, _st.get("src"), status_msg,
                            only_topic=_st.get("folder"), range_start=range_start, range_end=range_end)
            return

    # Mkchannels flow: pehle naam, phir username (v63 — naam ek hi, username alag)
    if user_id in MKCHANNELS_STATES:
        _mk_step = MKCHANNELS_STATES[user_id].get("step")
        if _mk_step == "WAITING_NAME":
            title = text.strip()[:128]
            if not title:
                await message.reply_text("❌ Naam khaali hai. Channel ka naam dobara bhejo, jaise `Dholu Bholu Kids`.")
                return
            MKCHANNELS_STATES[user_id] = {"step": "WAITING_DP", "title": title}
            await message.reply_text(
                f"**📢 Naam locked: `{title}`**\n\n"
                "**STEP 2/4 — Ab channel ki DP bhejo (photo),**\n"
                "ya `skip` likho to koi DP nahi lagegi (letter avatar rahega).\n"
                "DP ke baad bio poochhunga, phir username.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if _mk_step == "WAITING_DP":
            # Text aaya hai, photo nahi — sirf skip/default maano, warna dobara photo maango
            if text.strip().lower() in ("skip", "default", "no", "none"):
                MKCHANNELS_STATES[user_id] = {"step": "WAITING_BIO", "title": MKCHANNELS_STATES[user_id].get("title"), "dp_path": None}
                await message.reply_text(
                    "**STEP 3/4 — Ab channel ki BIO bhejo**\n\nDP skip ki — koi DP nahi lagegi, letter avatar rahega.\n"
                    "Ye bio **sab channels me ek hi** lagegi (max 255 chars).\n"
                    "Jaise: `Dholu Bholu Kids — Learn, Play, Grow Together`\n"
                    "Ya `skip` likho to koi bio nahi lagegi.\n\n"
                    "**❌ Cancel:** `/cancel`",
                    parse_mode=enums.ParseMode.MARKDOWN,
                )
                return
            await message.reply_text(
                "📸 DP ke liye **photo bhejo**, ya `skip` likho to koi DP nahi lagegi.")
            return
        if _mk_step == "WAITING_BIO":
            _bio_skipped = text.strip().lower() in ("skip", "default", "no", "none")
            if _bio_skipped:
                bio = ""
            else:
                bio = text.strip()[:255]
            # v67 fix: title state se pehle nikaal lo, warna neeche reply
            # me {title} UnboundLocalError dega (v66 me yahi crash tha).
            title = MKCHANNELS_STATES[user_id].get("title")
            MKCHANNELS_STATES[user_id] = {"step": "WAITING_USERNAMES", "title": title, "bio": bio, "dp_path": MKCHANNELS_STATES[user_id].get("dp_path")}
            await message.reply_text(
                f"**📢 Bio locked.**\n\n"
                "**STEP 4/4 — Ab 10 username bhejo — ek hi message me,**\n"
                "har username ek nayi line par, ya comma se alag karke.\n"
                "Jaise:\n`myfirstchannel`\n`mysecondchannel`\n\n"
                f"• **Sab channels ka naam ek hi hoga:** `{title}`\n"
                f"• **Bio:** `{'koi bio nahi' if _bio_skipped else 'tumhari bio lagegi'}`\n"
                "• Sirf **username alag-alag** hoga.\n"
                "• Ek run me **max 10** username, har channel ke beech **2 MIN ka gap** hai.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        _mk_title = MKCHANNELS_STATES[user_id].get("title")
        _mk_bio = MKCHANNELS_STATES[user_id].get("bio") or ""
        _mk_dp = MKCHANNELS_STATES[user_id].get("dp_path")
        raw_names = _mk_split_raw(text)
        usernames = _mk_parse_usernames(text)
        if not usernames:
            await message.reply_text(
                "❌ Koi valid username nahi mila. Username dobara bhejo —\n"
                "5-32 chars, pehla char letter, sirf a-z / 0-9 / _.\n"
                "Jaise: `myfirstchannel`")
            return
        MKCHANNELS_STATES.pop(user_id, None)
        skipped = [n for n in raw_names if n not in usernames]
        if len(usernames) > MKCHANNELS_MAX:
            usernames = usernames[:MKCHANNELS_MAX]
        status_msg = await message.reply_text(
            f"📢 **Mkchannels Started!**\nUsernames: `{len(usernames)}` — ek-ek karke public channel bana raha hun...\n"
            f"⏱️ Har channel ke beech 2 min ka gap hai, isliye poora kaam ~`{(len(usernames) - 1) * 2}` min tak chal sakta hai. Beech me `/cancel` kar sakte ho.")
        await run_mkchannels(client, user_id, usernames, status_msg, title=_mk_title, bio=_mk_bio, dp_path=_mk_dp)
        if skipped:
            await message.reply_text(
                "⚠️ Ye username invalid the, isliye skip kiye:\n" +
                "\n".join(f"• @{s}" for s in skipped))
        if len(raw_names) > MKCHANNELS_MAX:
            await message.reply_text(
                f"⚠️ Sirf pehle `{MKCHANNELS_MAX}` username liye hain (limit). Baaki ke liye dobara `/mkchannels` karo.")
        return

    # Pin flow v96: (1) group link -> (2) pin karne wali list -> pin
    if user_id in PIN_STATES:
        _pstep = PIN_STATES[user_id].get("step")
        if _pstep == "WAITING_GROUP":
            _g = _clone_parse_link(text)
            if _g is None:
                _t = text.strip().lstrip("@")
                if _t.lstrip("-").isdigit():
                    _g = int(_t)
                elif re.fullmatch(r"[a-zA-Z0-9_]{4,32}", _t):
                    _g = _t
            if _g is None:
                await message.reply_text("❌ **Invalid link!** Group/channel ka link bhejo (jaise `https://t.me/mychannel` ya `@mychannel`).")
                return
            _ub = await get_userbot(user_id)
            if not _ub:
                PIN_STATES.pop(user_id, None)
                await message.reply_text("❌ Pehle `/login` karo — pin tumhare account se hoga.")
                return
            try:
                _ch = await _ub.get_chat(_g)
                _gid = _ch.id
                _title = getattr(_ch, "title", None) or str(_gid)
            except Exception as e:
                await message.reply_text(f"❌ Group/channel nahi khul raha: {e}\nCheck karo ki tumhara account uska member hai, phir link dobara bhejo.")
                return
            PIN_STATES[user_id] = {"step": "WAITING_ITEMS", "group": _gid, "title": _title}
            await message.reply_text(
                f"**📌 Group lock ho gaya:** `{_title}`\n\n"
                "**STEP 2/2 — Kya pin karna hai? Ek hi message me bhejo, comma se ya har line me ek.**\n\n"
                "Jaise: `123, 456, 789` ya link comma se, ya ek line me ek.\n\n"
                "Har item ho sakta hai:\n"
                "• Message link — jaise `https://t.me/mychannel/123`\n"
                "• Sirf ID — jaise `123`\n"
                "• Plain text — us text wale saare messages pin honge (max 10), jaise `Maths Chapter 1`\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if _pstep == "WAITING_ITEMS":
            _items = []
            # v96 fix: comma se bhi bhej sakte ho — "123, 456, 789" ya link
            # comma se, ya ek line me ek. Dono tareeke ek saath bhi chalenge.
            for _line in re.split(r"[,\n]+", text or ""):
                _line = _line.strip()
                if not _line:
                    continue
                _cid, _mid = parse_tg_link(_line)
                if _cid and _mid:
                    _items.append({"chat": _cid, "msg_id": _mid, "label": _line})
                elif _line.lstrip("-").isdigit():
                    _items.append({"chat": None, "msg_id": int(_line), "label": _line})
                else:
                    _items.append({"chat": None, "msg_id": None, "text": _line, "label": _line})
            if not _items:
                await message.reply_text("❌ Kuch samajh nahi aaya. Message link ya ID bhejo, comma ya line se alag karke.")
                return
            _st = PIN_STATES.pop(user_id)
            status_msg = await message.reply_text(
                f"📌 **Pin Started!** `{_st.get('title', _st.get('group'))}` me `{len(_items)}` items ek-ek karke pin kar raha hun...")
            await run_pin(client, user_id, _st.get("group"), status_msg, _items)
            return

    # Sendall flow v100 UNIFIED: /sendall ke baad bheja gaya message —
    # sirf message link ho to RANGE mode, warna ek message sab channels me.
    if user_id in SENDALL_STATES:
        _cid, _mid = parse_tg_link(text) if text else (None, None)
        if _cid and _mid and not message.media:
            SENDALL_STATES.pop(user_id, None)
            SENDALLRANGE_STATES[user_id] = {"step": "WAITING_LAST", "chat_id": _cid, "start_id": _mid}
            await message.reply_text(
                "**Sendallrange — Start locked.**\n\n"
                f"Start: `{_mid}`\n"
                "Ab **aakhri message ka link** bhejo.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        SENDALL_STATES.pop(user_id, None)
        status_msg = await message.reply_text(
            "📢 **Sendall Started!** Sab channels me ek-ek karke bhej raha hun...")
        await run_sendall(client, user_id, message, status_msg)
        return

    # Setchannel flow v102: destination channel/group ID ka jawab
    if user_id in SETCHANNEL_STATES:
        _cid = None
        _title = None
        _t = text.strip()
        if _t.lstrip("-").isdigit():
            _cid = int(_t)
        else:
            _ident = _add_resolve_identifier(_t)
            if _ident is not None:
                try:
                    _fc = await get_userbot(user_id) or client
                    _ch = await _fc.get_chat(_ident)
                    _cid = _ch.id
                    _title = getattr(_ch, "title", None)
                except Exception:
                    _cid = None
        if not _cid:
            await message.reply_text(
                "❌ ID samajh nahi aaya. Channel/group ID bhejo, jaise `-1001234567890`, ya /cancel likho.")
            return
        # Validate: chat khul raha hai ya nahi
        try:
            _fc = await get_userbot(user_id) or client
            _ch = await _fc.get_chat(_cid)
            _title = getattr(_ch, "title", None) or str(_cid)
        except Exception as e:
            await message.reply_text(f"❌ Channel/group nahi khul raha: {e}\nID check karo, ya pehle /login karo.")
            return
        SETCHANNEL_STATES.pop(user_id, None)
        update_setting(user_id, "chat_id", _cid)
        await message.reply_text(
            f"✅ **Destination set to {_title}!**\n"
            f"Destination ID: `{_cid}`\n\n"
            "Ab /batch ki files yahi jayengi.\n"
            "(Channel source par auto-dest channel chalega — group source ke liye ye destination use hoga.)",
            parse_mode=enums.ParseMode.MARKDOWN)
        return

    # Addchannel flow: channel link ka jawab aa raha ho
    if user_id in ADDCHANNEL_STATES:
        parts = _add_parse_channels(text)
        if not parts:
            await message.reply_text(
                "❌ Koi channel link nahi mila. Channel ka link / username dobara bhejo.")
            return
        ADDCHANNEL_STATES.pop(user_id, None)
        status_msg = await message.reply_text(
            "📢 **Addchannel Started!** Channel verify karke list me jod raha hun...")
        await run_addchannels(client, user_id, parts, status_msg)
        return

    # Sendallrange flow: pehli link, phir aakhri link
    if user_id in SENDALLRANGE_STATES:
        step = SENDALLRANGE_STATES[user_id].get("step")
        if step == "WAITING_FIRST":
            chat_id, start_id = parse_tg_link(text)
            if not chat_id or not start_id:
                await message.reply_text(
                    "❌ Invalid link. Pehli message ka link bhejo, jaise `https://t.me/mychannel/100`.")
                return
            SENDALLRANGE_STATES[user_id] = {"step": "WAITING_LAST", "chat_id": chat_id, "start_id": start_id}
            await message.reply_text(
                "**Sendallrange — Start locked.**\n\n"
                f"Start: `{start_id}`\n"
                "Ab **aakhri message ka link** bhejo.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if step == "WAITING_LAST":
            chat_id, end_id = parse_tg_link(text)
            if not chat_id or not end_id:
                await message.reply_text(
                    "❌ Invalid link. Aakhri message ka link bhejo.")
                return
            state = SENDALLRANGE_STATES.pop(user_id)
            if state["chat_id"] != chat_id:
                await message.reply_text("❌ Dono link ek hi channel ke hone chahiye.")
                return
            start_id = state["start_id"]
            if start_id > end_id:
                start_id, end_id = end_id, start_id
            total = end_id - start_id + 1
            # v72: koi limit nahi — jitna range doge, utna jayega (time zyada lagega).
            channels_n = len(_channels_load(user_id))
            status_msg = await message.reply_text(
                f"📢 **Sendallrange Started!**\nMessages: `{total}` • Channels: `{channels_n}` • Total send: `{total * channels_n}`\n"
                f"⏱️ Lagbhag `{total * channels_n * SENDALL_GAP // 60}` min tak chal sakta hai.")
            await run_sendallrange(client, user_id, chat_id, start_id, end_id, status_msg)
            return

    # Create flow: pehle group naam, phir topics naam (ek hi message me)
    if user_id in CREATE_STATES:
        step = CREATE_STATES[user_id].get("step")
        if step == "WAITING_GROUP_NAME":
            group_name = text.strip()[:120]
            if not group_name:
                await message.reply_text("❌ Group ka naam khali hai. Dobara naam bhejo.")
                return
            CREATE_STATES[user_id] = {"step": "WAITING_TOPICS", "group_name": group_name}
            await message.reply_text(
                "**📂 Group naam lock ho gaya:**\n"
                f"`{group_name}`\n\n"
                "**Ab topics ke naam bhejo — ek hi message me,**\n"
                "har naam ek nayi line par, ya comma se alag karke.\n"
                "Jaise:\n"
                "`Maths`\n`Physics`\n`Chemistry`\n"
                "ya: `Maths, Physics, Chemistry`\n\n"
                "Bhejte hi group + saare folders ban jayenge.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if step == "WAITING_TOPICS":
            topics = _create_parse_topics(text)
            if not topics:
                await message.reply_text(
                    "❌ Koi topic naam nahi mila. Topics ke naam dobara bhejo —\n"
                    "har naam ek nayi line par, ya comma se alag karke.")
                return
            group_name = CREATE_STATES[user_id].get("group_name", "New Group")
            CREATE_STATES.pop(user_id, None)
            if len(topics) > CREATE_MAX_TOPICS:
                topics = topics[:CREATE_MAX_TOPICS]
            status_msg = await message.reply_text(
                f"📂 **Create Started!**\nGroup: `{group_name}`\n"
                f"Folders: `{len(topics)}` — ek-ek karke bana raha hun..."
            )
            await run_create(client, user_id, group_name, topics, status_msg)
            return

    # Organize flow: group link ka jawab aa raha ho
    if user_id in ORGANIZE_STATES and ORGANIZE_STATES[user_id].get("step") == "WAITING_LINK":
        src_chat = _clone_parse_link(text)
        if src_chat is None:
            await message.reply_text("❌ **Invalid link!** Source group ka link bhejo "
                                     "(jaise `https://t.me/c/1234567890` ya `@groupname`).")
            return
        ORGANIZE_STATES.pop(user_id, None)
        status_msg = await message.reply_text(
            "📂 **Organize Started!** Naam padh ke folders bana raha hun, "
            "phir saari cheezein un folders me copy karunga (delete nahi)..."
        )
        await run_organize(client, user_id, src_chat, status_msg)
        return

    # Arrange flow: pehle source link, phir dest link
    if user_id in ARRANGE_STATES:
        step = ARRANGE_STATES[user_id].get("step")
        if step == "WAITING_SOURCE":
            src_chat = _arrange_parse_link(text)
            if src_chat is None:
                await message.reply_text("❌ **Invalid link!** Source group/channel ka link bhejo "
                                         "(jaise `https://t.me/c/1234567890`, `@groupname`, "
                                         "ya invite link `https://t.me/+xxxx`).")
                return
            ARRANGE_STATES[user_id] = {"step": "WAITING_DEST", "src": src_chat}
            await message.reply_text(
                "**📂 Source link lock ho gaya.**\n\n"
                "**Ab DEST group ka link bhejo**\n"
                "(jisme folder bana ke bhejna hai).\n\n"
                "Dest group me **Topics ON** hona chahiye, aur bot +\n"
                "tumhara login account dono dest me admin hone chahiye.\n\n"
                "Dest link bhejte hi process start ho jayega,\n"
                "sequencewise copy hogi.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if step == "WAITING_DEST":
            dest_chat = _arrange_parse_link(text)
            if dest_chat is None:
                await message.reply_text("❌ **Invalid link!** Dest group ka link bhejo "
                                         "(jaise `https://t.me/c/1234567890`, `@groupname`, "
                                         "ya invite link `https://t.me/+xxxx`).")
                return
            src_chat = ARRANGE_STATES[user_id].get("src")
            ARRANGE_STATES.pop(user_id, None)
            status_msg = await message.reply_text(
                "📂 **Arrange Started!** Source se dest tak, folder bana ke, "
                "sequencewise copy kar raha hun (delete nahi)..."
            )
            await run_arrange(client, user_id, src_chat, dest_chat, status_msg)
            return

    if user_id in FBATCH_STATES:
        step = FBATCH_STATES[user_id].get("step")
        if step == "WAITING_SOURCE":
            src_chat = _clone_parse_link(text)
            if src_chat is None:
                await message.reply_text("❌ **Invalid link!** Source group/channel ka link bhejo.")
                return
            FBATCH_STATES[user_id] = {"step": "WAITING_DEST", "src": src_chat}
            await message.reply_text(
                "**📂 Source link lock ho gaya.**\n\n"
                "**Ab DEST group ka link bhejo**\n"
                "Dest group me **Topics ON** hona chahiye, aur bot dest me admin hona chahiye.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
            )
            return
        if step == "WAITING_DEST":
            dest_chat = _clone_parse_link(text)
            if dest_chat is None:
                await message.reply_text("❌ **Invalid link!** Dest group ka link bhejo.")
                return
            src_chat = FBATCH_STATES[user_id].get("src")
            FBATCH_STATES.pop(user_id, None)
            status_msg = await message.reply_text(
                "📂 **Fbatch Started!** Source se dest tak, folder bana ke, sequencewise copy kar raha hun (delete nahi, progress ke saath)..."
            )
            await run_fbatch(client, user_id, src_chat, dest_chat, status_msg)
            return

    if (
        user_id in PUBLIC_STATES
        and PUBLIC_STATES[user_id].get("step") == "WAITING_FIRST_LINK"
    ):
        chat_id, start_id = parse_tg_link(text)
        if not chat_id or not start_id:
            await message.reply_text("❌ Invalid link. Send a valid public channel link.")
            return
        if isinstance(chat_id, int):
            # t.me/c/... = private link — /public sirf public ke liye hai
            await message.reply_text(
                "❌ **Ye private channel ka link hai!**\n"
                "`/public` sirf public channel ke liye hai.\n"
                "Private ke liye /start karo aur 'Start Forwarding Now' dabao, ya public channel ka link bhejo.")
            return

        PUBLIC_STATES[user_id] = {
            "step": "WAITING_LAST_LINK",
            "chat_id": chat_id,
            "start_id": start_id,
        }
        await message.reply_text(
            "**VILLAN Public Fast**\n\n"
            f"Start locked: `{start_id}`\n"
            "Send the last message link.\n\n"
            "Cancel: `/cancel`",
            parse_mode=enums.ParseMode.MARKDOWN,
        )
        return

    elif (
        user_id in PUBLIC_STATES
        and PUBLIC_STATES[user_id].get("step") == "WAITING_LAST_LINK"
    ):
        chat_id, end_id = parse_tg_link(text)
        if not chat_id or not end_id:
            await message.reply_text("❌ Invalid link. Send a valid public channel link.")
            return
        if isinstance(chat_id, int):
            await message.reply_text(
                "❌ **Ye private channel ka link hai!** `/public` sirf public ke liye hai.")
            return

        state = PUBLIC_STATES.pop(user_id)
        if state["chat_id"] != chat_id:
            await message.reply_text("❌ Links ek hi channel ke hone chahiye.")
            return

        start_id = state["start_id"]
        if start_id > end_id:
            start_id, end_id = end_id, start_id

        total_files = end_id - start_id + 1
        # v172: is purane raste par bhi free quota check (bypass band)
        _fr_pub = _free_remaining(user_id)
        if _fr_pub is not None and total_files > _fr_pub:
            await message.reply_text(
                f"⛔ Free trial me sirf `{_fr_pub}` messages bache hain, tumne `{total_files}` maange hain.")
            return
        _fc_pub = 0
        if _fr_pub is not None:
            _free_consume(user_id, total_files)
            _fc_pub = total_files
        status_msg = await message.reply_text(
            f"Public fast started — `{total_files}` items."
        )
        await run_batch(client, user_id, chat_id, start_id, end_id, status_msg,
                        public_fast=True, free_charged=_fc_pub)  # v172
        return

    elif (
        user_id in USER_STATES
        and USER_STATES[user_id].get("step") == "WAITING_CHANNEL_ID"
    ):
        # v98 UNIFIED BATCH step 1: channel ID / username / link / message link.
        _cid, _preset = _parse_channel_input(text)
        if _cid is None:
            await message.reply_text(
                "❌ Channel ID samajh nahi aaya. Aise bhejo:\n"
                "`-1001234567890` ya `@channelname` ya `https://t.me/channelname`\n"
                "Message link bhi chalega: `https://t.me/channelname/123`")
            return
        _ub = await get_userbot(user_id)
        _chat, _is_pub, _is_forum = await _resolve_batch_source(client, _ub, _cid)
        if _chat is None:
            # v180: public username bot ko na dikhe to owner account se
            # confirm karke saaf wajah do; login tabhi maango jab bot
            # source dekh hi na sake ya source private ho.
            if _ub is None and isinstance(_cid, str):
                _owner180 = await _owner_userbot180()
                if _owner180 is not None:
                    try:
                        _owner_chat180 = await _owner180.get_chat(_cid)
                    except Exception:
                        _owner_chat180 = None
                    if _owner_chat180 is not None and _chat_is_public180(
                            _owner_chat180, _cid):
                        await message.reply_text(
                            "❌ **Public group hai, lekin bot use dekh nahi pa raha.**\n"
                            "Bot ko source group me add karo — phir bina "
                            "`/login` folders ke saath direct forward hoga. "
                            "Ya `/login` karke chalao.")
                        return
            await message.reply_text(
                "❌ Channel/group nahi khul raha.\n"
                "• Public ho to bot ko group me add karo, ya link check karo\n"
                "• Private ho to pehle `/login` karo, aur account uska member hona chahiye.")
            return
        if not _is_pub and _ub is None:
            await message.reply_text("❌ Private source ke liye pehle `/login` karo.")
            return
        _st = {"step": "WAITING_RANGE", "chat_id": _cid, "is_public": _is_pub,
               "preset_start": _preset, "only_topic": None, "folder_name": None}
        _cname = getattr(_chat, "title", None) or str(_cid)
        _st["name"] = _cname
        _st["is_forum"] = _is_forum
        _st["is_group"] = _chat_type_str(_chat) in ("group", "supergroup")
        _ctype = "Public" if _is_pub else "Private"
        # v181: PUBLIC group aate hi pehle poochho — folder-wise copy
        # ya batch copy. Pehle ye sawal sirf tab aata tha jab
        # chat.is_forum True mile aur folder list bhi mil jaye; bot
        # member na ho to is_forum/list dono chhup sakte hain, isliye
        # bot seedha Batch range maang leta tha, folder bante hi nahi
        # the aur sab skip ho jata tha (2026-12-21 screenshot).
        if _is_pub and (_is_forum or _st["is_group"]):
            _topics181, _topic_err181 = await _list_topics_fallback180(
                client, _cid, userbot=_ub, allow_owner=True)
            _st["step"] = "WAITING_FOLDER_MODE"
            _st["topics"] = ({t.lower(): tid for tid, t in _topics181}
                             if _topics181 else {})
            _st["topic_names"] = (", ".join(t for _, t in _topics181[:20])
                                  if _topics181 else "")
            _st["topic_error"] = _topic_err181 or ""
            if _topics181:
                _st["is_forum"] = True
                _folder_line181 = f"Folders mile: `{_st['topic_names']}`"
            elif _topics181 is None:
                print(f"[BATCH181] public group folder list fail: "
                      f"{_topic_err181}", flush=True)
                _folder_line181 = (
                    "⚠️ **Folder list confirm nahi hui.**\n"
                    f"Wajah: `{_topic_err181}`\n"
                    "Folder-wise chalana hai to bot ko source group me "
                    "add karo (ya `/login` karo) — warna copy shuru "
                    "hone par bot saaf wajah dekar rukega, sab-skip "
                    "nahi hoga.")
            else:
                _folder_line181 = (
                    "ℹ️ Folder list khali mili — group me topics nahi "
                    "hain ya bot ko dikh nahi rahe. Folder-wise chuno "
                    "to bhi copy folder mode me hi chalegi.")
            USER_STATES[user_id] = _st
            await message.reply_text(
                f"📂 **Public group hai** (`{_cname}`).\n"
                f"{_folder_line181}\n\n"
                "**Kya karna hai?**\n"
                "• 📂 **Folder-wise copy** — destination me wahi "
                "folders banege, har folder ke lecture usi folder me "
                "direct forward honge (bina login)\n"
                "• 📦 **Batch copy** — bina folder, range ke hisaab "
                "se flat copy\n\n"
                "Button dabao, ya `folder` / `batch` likho.\n\n"
                "**❌ Cancel:** `/cancel`",
                parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_folder_mode_kb181(),
            )
            return
        if _is_forum:
            # v180: folder wale PUBLIC group par login ki shart nahi hai.
            # Folder list bot padhega; dikkat aaye to owner SESSION_STRING
            # account try hoga. Dono na padh payein tabhi saaf wajah ke
            # saath login/add-bot bola jayega. Private par upar wali
            # login shart pehle hi lag chuki hai.
            _topics, _topic_err180 = await _list_topics_fallback180(
                client, _cid, userbot=_ub, allow_owner=_is_pub)
            if _topics is None:
                print(f"[BATCH] topics list fail: {_topic_err180}",
                      flush=True)
                if _ub is None and _is_pub:
                    await message.reply_text(
                        "❌ **Public folder group hai, lekin folder list "
                        "nahi padh paya.**\n"
                        f"Wajah: `{_topic_err180}`\n"
                        "Bot ko source group me add karo — phir bina "
                        "`/login` chalega. Ya `/login` karke chalao.")
                    return
                _topics = None
            if _topics:
                _tnames = ", ".join(t for _, t in _topics[:20])
                _st["step"] = "WAITING_MODE"
                _st["topics"] = {t.lower(): tid for tid, t in _topics}
                _st["topic_names"] = _tnames
                USER_STATES[user_id] = _st
                _mode_note180 = (
                    "\n✅ **Login nahi chahiye** — `extract` par bot "
                    "destination folders me direct forward karega "
                    "(destination me bot admin hona chahiye).\n"
                    if _ub is None and _is_pub else "")
                await message.reply_text(
                    f"📂 **Folder wala group hai** (`{_cname}`). Folders: `{_tnames}`\n"
                    f"{_mode_note180}\n"
                    "**Kya karna hai?**\n"
                    "• `extract` — Files apne chat/dest me niklegi (batch jaisa)\n"
                    "• `clone` — Naya PRIVATE group banega, folders ke saath copy hoga\n\n"
                    "`extract` ya `clone` likho.\n\n"
                    "**❌ Cancel:** `/cancel`",
                    parse_mode=enums.ParseMode.MARKDOWN,
                )
                return
        # v134: dest banane se PEHLE poochho — group banau ya channel?
        # (settings me chat_id set ho to dest wahi fix hai, sawal nahi)
        if not get_settings(user_id).get("chat_id"):
            _st["step"] = "WAITING_DEST_KIND"
            USER_STATES[user_id] = _st
            await message.reply_text(
                f"✅ Source: `{_cname}` ({_ctype})\n\n"
                + _dest_kind_question(),
                parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_dest_kind_kb(),
            )
            return
        USER_STATES[user_id] = _st
        _range_hint = f"Start locked: `{_preset}` — ab aakhri ID bhejo ya `all` likho.\n\n" if _preset else ""
        await message.reply_text(
            "**📦 Batch — STEP 2/2 — Range bhejo**\n\n"
            f"Source: `{_cname}` ({_ctype})\n"
            f"{_range_hint}"
            "Message ID range bhejo, jaise **`100-500`**\n"
            "Ya dusri message ki **link** bhejo — uska ID aakhri ID ban jayega.\n"
            "Ya **`all`** likho to poori history nikalegi (koi limit nahi).\n"
            "(Ek number, jaise `100`, ka matlab hai 100 se aakhri tak.)\n\n"
            "**❌ Cancel:** `/cancel`",
            parse_mode=enums.ParseMode.MARKDOWN,
        )
        return

    elif (
        user_id in USER_STATES
        and USER_STATES[user_id].get("step") == "WAITING_FOLDER_MODE"
    ):
        # v181: button ki jagah text se bhi folder/batch chalega.
        _m181 = text.strip().lower()
        if _m181 in ("folder", "folderwise", "folder-wise", "extract",
                     "📂 folder-wise copy", "folders"):
            _choice181 = "folder"
        elif _m181 in ("batch", "📦 batch copy", "flat"):
            _choice181 = "batch"
        else:
            await message.reply_text(
                "👆 Upar wale button dabao — **📂 Folder-wise copy** ya "
                "**📦 Batch copy** (ya `folder` / `batch` likho).",
                parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_folder_mode_kb181())
            return
        _txt181, _kb181 = _apply_folder_mode181(user_id, _choice181)
        if _txt181:
            await message.reply_text(
                _txt181, parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_kb181)
        return

    elif (
        user_id in USER_STATES
        and USER_STATES[user_id].get("step") == "WAITING_MODE"
    ):
        # v100: folder wale group me EXTRACT ya CLONE chuno.
        _m = text.strip().lower()
        if _m in ("extract", "e", "extract karo", "nikalo", "nikalna hai"):
            _mode = "extract"
        elif _m in ("clone", "c", "clone karo", "copy karo"):
            _mode = "clone"
        else:
            await message.reply_text("❌ `extract` ya `clone` likho.")
            return
        # v180: clone ka naya group login account se banta hai; public
        # group bina login chalana hai to extract + existing dest chalega.
        if _mode == "clone" and USER_STATES[user_id].get("is_public") \
                and await get_userbot(user_id) is None:
            await message.reply_text(
                "❌ **Clone ka naya group login account se banega.**\n"
                "Bina `/login` public folder copy ke liye `extract` likho — "
                "bot destination folders me direct forward karega "
                "(destination me bot admin hona chahiye).")
            return
        USER_STATES[user_id]["mode"] = _mode
        USER_STATES[user_id]["step"] = "WAITING_FOLDER"
        _tnames = USER_STATES[user_id].get("topic_names", "")
        await message.reply_text(
            f"📂 Folders: `{_tnames}`\n\n"
            "Kaunsa folder nikalna hai? Folder ka **naam** bhejo, ya **`all`** likho to saare folders nikalenge.\n\n"
            "**❌ Cancel:** `/cancel`",
            parse_mode=enums.ParseMode.MARKDOWN,
        )
        return

    elif (
        user_id in USER_STATES
        and USER_STATES[user_id].get("step") == "WAITING_FOLDER"
    ):
        # v98 UNIFIED BATCH step 1.5: folder chuno (sirf forum group par).
        _folder = text.strip()
        _topics = USER_STATES[user_id].get("topics") or {}
        if _folder.lower() in ("all", "sab", "all folders"):
            _only = None
        else:
            _only = _topics.get(_folder.lower())
            if _only is None:
                await message.reply_text(
                    "❌ Ye folder nahi mila. List me se naam bhejo, ya `all` likho.")
                return
        USER_STATES[user_id]["only_topic"] = _only
        USER_STATES[user_id]["folder_name"] = _folder
        # v180: bina-login public extract ke liye existing destination
        # chahiye. Settings/auto dest kuch na ho to range maang kar
        # timepass nahi — pehle bot-admin dest setup ka saaf message do.
        if (USER_STATES[user_id].get("mode") == "extract"
                and USER_STATES[user_id].get("is_public")
                and await get_userbot(user_id) is None
                and not get_settings(user_id).get("chat_id")
                and not _auto_dest_existing(user_id, "group")[0]
                and not _auto_dest_existing(user_id, "channel")[0]):
            USER_STATES.pop(user_id, None)
            await message.reply_text(_public_dest_setup_text180())
            return
        # v134: dest banane se PEHLE poochho — group ya channel?
        # (clone mode me dest hamesha group hota hai; settings me dest
        # fix ho to bhi sawal nahi)
        if (USER_STATES[user_id].get("mode") != "clone"
                and not get_settings(user_id).get("chat_id")):
            USER_STATES[user_id]["step"] = "WAITING_DEST_KIND"
            await message.reply_text(
                _dest_kind_question(),
                parse_mode=enums.ParseMode.MARKDOWN,
                reply_markup=_dest_kind_kb(),
            )
            return
        USER_STATES[user_id]["step"] = "WAITING_RANGE"
        _preset = USER_STATES[user_id].get("preset_start")
        _range_hint = f"Start locked: `{_preset}` — ab aakhri ID bhejo ya `all` likho.\n\n" if _preset else ""
        await message.reply_text(
            "**📦 Batch — STEP 2/2 — Range bhejo**\n\n"
            f"{_range_hint}"
            "Message ID range bhejo, jaise **`100-500`**\n"
            "Ya dusri message ki **link** bhejo — uska ID aakhri ID ban jayega.\n"
            "Ya **`all`** likho to poori history nikalegi (koi limit nahi).\n"
            "(Ek number, jaise `100`, ka matlab hai 100 se aakhri tak.)\n\n"
            "**❌ Cancel:** `/cancel`",
            parse_mode=enums.ParseMode.MARKDOWN,
        )
        return

    elif (
        user_id in USER_STATES
        and USER_STATES[user_id].get("step") == "WAITING_DEST_KIND"
    ):
        # v134: dest kind ka jawab — button ya text (group/channel).
        _m = text.strip().lower()
        if _m in ("group", "grup", "g", "📂 group (folderwise)"):
            USER_STATES[user_id]["dest_kind"] = "group"
        elif _m in ("channel", "ch", "c", "📢 channel (flat)"):
            USER_STATES[user_id]["dest_kind"] = "channel"
        else:
            await message.reply_text(
                "👆 Upar wale buttons se chuno — **📂 Group** ya **📢 Channel** "
                "(ya `group` / `channel` likh do).\n\n"
                "Cancel karna ho to `/cancel` likho.",
                parse_mode=enums.ParseMode.MARKDOWN)
            return
        USER_STATES[user_id]["step"] = "WAITING_RANGE"
        await message.reply_text(
            _range_prompt(USER_STATES[user_id]),
            parse_mode=enums.ParseMode.MARKDOWN)
        return

    elif (
        user_id in USER_STATES
        and USER_STATES[user_id].get("step") == "WAITING_DEST_CHOICE"
    ):
        # v123: dest choice ka intezar — button dabao (text se nahi).
        await message.reply_text(
            "👆 Upar wale buttons se chuno — **Purana wala** ya **Naya banao**.\n\n"
            "Cancel karna ho to `/cancel` likho.",
            parse_mode=enums.ParseMode.MARKDOWN)
        return

    elif (
        user_id in USER_STATES
        and USER_STATES[user_id].get("step") == "WAITING_RANGE"
    ):
        # v98 UNIFIED BATCH step 2: range -> run_batch (public/private/folder auto).
        _st = USER_STATES[user_id]
        # v108: dusri LINK bhi chalegi — pehli link (start lock) ke baad
        # dusri message link bhejo to uska message ID aakhri ID ban jayega
        # (purana first-link/second-link flow wapas). Galat source ki
        # link ho to mana kar dega.
        _link_mid = None
        if "t.me/" in (text or ""):
            _lc, _link_mid = _parse_channel_input(text)
            if _link_mid and isinstance(_lc, int) and isinstance(_st.get("chat_id"), int) and _lc != _st["chat_id"]:
                await message.reply_text("❌ Dusri link pehli wali source ki honi chahiye.")
                return
        if _link_mid:
            _start = _st.get("preset_start")
            _end = _link_mid
            _is_all = False
            if _start is None:
                _start, _end, _is_all = _link_mid, None, True
        else:
            _start, _end, _is_all = _parse_batch_range(text, _st.get("preset_start"))
        if _start is None:
            await message.reply_text(
                "❌ Range samajh nahi aaya. Jaise `100-500` bhejo, dusri link bhejo, ya `all` likho.")
            return
        _src = _st["chat_id"]
        _is_pub = _st.get("is_public", isinstance(_src, str))
        # v112 DEST RULE: /settings me chat_id set ho to batch WAHI
        # jayega — auto-dest (group/channel) bilkul nahi chalega. Chat_id
        # na ho to group source -> auto group, channel source -> auto
        # channel (pehle wala rule).
        _set_dest = get_settings(user_id).get("chat_id")
        if _st.get("mode") == "clone":
            # v180: clone ka naya group login account se banega. Public
            # group bina login chalana hai to extract wala rasta hai.
            if _is_pub and await get_userbot(user_id) is None:
                USER_STATES.pop(user_id, None)
                await message.reply_text(
                    "❌ **Clone ka naya group login account se banega.**\n"
                    "Bina `/login` public folder copy ke liye dobara chalao "
                    "aur `extract` chuno — destination me bot admin rakho.")
                return
            # v100: CLONE mode — naya private group banega (run_clone).
            USER_STATES.pop(user_id, None)
            _fold = _st.get("folder_name")
            if (_fold or "").lower() in ("all", "sab", "all folders"):
                _fold = None
            _rt = (text or "").strip().lower()
            if _rt in ("all", "sab", "poora", "full"):
                _rs = _st.get("preset_start")
                _re = None
            elif _is_all:
                _rs, _re = _start, None
            else:
                _rs, _re = _start, _end
            status_msg = await message.reply_text(
                "🔥 𝐏𝐑𝐎 𝐓𝐔𝐑𝐁𝐎 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐏𝐈𝐏𝐄𝐋𝐈𝐍𝐄 🔥\nClone started — naya private group ban raha hai, folders ke saath..."
            )
            await run_clone(client, user_id, _src, status_msg,
                            only_topic=_fold, range_start=_rs, range_end=_re)
            return
        # v134: user ne dest kind chuna ho to wahi chalega; na chuna ho
        # to purana rule (group source -> group, channel -> channel).
        # v181: user ne saaf Batch chuna ho to group-source hone par
        # bhi folder-clone rasta nahi chalega — flat batch hi hoga.
        _want_group = _st.get("copy_mode") != "batch" and (
            (_st.get("dest_kind") == "group") or (
                _st.get("dest_kind") is None and _st.get("is_group")))
        if _want_group and _st.get("mode") != "clone":
            # v103: GROUP source — apna PRIVATE forum group (ek ID = ek group),
            # folderwise copy (run_clone, dest reuse). Range + folder filter lagte hain.
            USER_STATES.pop(user_id, None)
            _fold = _st.get("folder_name")
            if (_fold or "").lower() in ("all", "sab", "all folders"):
                _fold = None
            _rt = (text or "").strip().lower()
            if _rt in ("all", "sab", "poora", "full"):
                # v181: folder-wise me `all` = saare folders ki poori
                # history (1 se latest tak), preset topic/message ID
                # se shuru karke pehle folders nahi chhodenge.
                _rs = 1 if _st.get("copy_mode") == "folder" \
                    else _st.get("preset_start")
                _re = None
            elif _is_all:
                _rs, _re = _start, None
            else:
                _rs, _re = _start, _end
            _ub3 = await get_userbot(user_id)
            # v180: public group bina user login chalega (bot actor);
            # private group par login wali shart waisi hi hai.
            if _ub3 is None and not _is_pub:
                await message.reply_text("❌ Private group se nikalne ke liye pehle `/login` karo.")
                return
            _actor180 = _ub3 or client
            if _set_dest:
                # v112: settings chat_id set hai — wahi dest hai. Type
                # check karo: channel ho to folderwise nahi chalega, isliye
                # run_batch (flat) se wahan bhej do; group ho to run_clone
                # folderwise. ID hi galat ho to saaf error deke roko.
                _sd_type = None
                try:
                    _sd = await _actor180.get_chat(_set_dest)
                    _sd_type = _chat_type_str(_sd)
                except Exception:
                    if _ub3 is None:
                        await message.reply_text(
                            "❌ **Destination bot ko khul nahi raha.**\n"
                            "Settings wale destination group/channel me is "
                            "bot ko **admin** banao aur Chat ID check karo, "
                            "phir dobara chalao. Login ki zaroorat nahi hai.")
                    else:
                        await message.reply_text(
                            "❌ Settings me jo chat ID hai wo khul nahi raha — ID galat hai ya tumhara account usme nahi hai.\n"
                            "/settings se sahi ID dalo, ya hata do (phir auto group chalega).")
                    return
                if _ub3 is None:
                    _dest_ok180, _dest_reason180, _ = \
                        await _bot_dest_admin_check180(
                            client, _set_dest,
                            need_topics=("channel" not in _sd_type))
                    if not _dest_ok180:
                        await message.reply_text(
                            "❌ **Destination me bot admin nahi hai**, isliye "
                            "bina login folder copy nahi hogi.\n"
                            f"Wajah: `{_dest_reason180}`\n"
                            "Destination me is bot ko **admin** banao"
                            + (" (Manage Topics permission ke saath)"
                               if "channel" not in _sd_type else "")
                            + ", phir dobara chalao.")
                        return
                if "channel" in _sd_type:
                    _brs = _rs if _rs is not None else 1
                    _bre = _re
                    if _bre is None:
                        try:
                            async for _m in _actor180.get_chat_history(_src, limit=1):
                                _bre = _m.id
                                break
                        except Exception:
                            _bre = None
                        if not _bre:
                            if _ub3 is None:
                                await message.reply_text(
                                    "❌ **Bot source ki history nahi padh pa raha.**\n"
                                    "Bot ko source public group me add karo, "
                                    "ya `/login` karke chalao.")
                            else:
                                await message.reply_text("❌ History nahi mili — source check karo, phir dobara Start Forwarding se karo.")
                            return
                    if _st.get("is_group"):
                        # v149: group -> channel folder-header mode
                        _fold149 = _st.get("folder_name")
                        if (_fold149 or "").lower() in ("all", "sab", "all folders"):
                            _fold149 = None
                        status_msg = await message.reply_text(
                            "🔥 𝐏𝐑𝐎 𝐓𝐔𝐑𝐁𝐎 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐏𝐈𝐏𝐄𝐋𝐈𝐍𝐄 🔥\n"
                            f"📂 {_fancy('Dest Channel')}: `{_set_dest}` (settings chat ID — folder header + pin)"
                        )
                        await run_clone(client, user_id, _src, status_msg,
                                        only_topic=_fold149, range_start=_brs,
                                        range_end=_bre, dest_channel=_set_dest,
                                        dest_title=str(_set_dest),
                                        mode_label="Extract")
                        return
                    status_msg = await message.reply_text(
                        "🔥 𝐏𝐑𝐎 𝐓𝐔𝐑𝐁𝐎 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐏𝐈𝐏𝐄𝐋𝐈𝐍𝐄 🔥\n"
                        f"📂 {_fancy('Dest')}: `{_set_dest}` (settings chat ID — flat)"
                    )
                    await run_batch(client, user_id, _src, _brs, _bre, status_msg,
                                    public_fast=_is_pub,
                                    only_topic=_st.get("only_topic"),
                                    dest_override=_set_dest)
                    return
                _gid, _gnew, _gtitle = _set_dest, False, str(_set_dest)
                _dest_note = " (settings chat ID, folderwise)"
            else:
                # v123: pehle se auto group bana ho to POOCHO — purana
                # use karun ya naya banaun? (naya source ke naam se banega)
                _old_gid, _old_gtitle = _auto_dest_existing(user_id, "group")
                if _old_gid:
                    USER_STATES[user_id] = {
                        "step": "WAITING_DEST_CHOICE", "kind": "group",
                        "old_id": _old_gid, "old_title": _old_gtitle,
                        "src": _src, "is_pub": _is_pub,
                        "rs": _rs, "re": _re, "fold": _fold,
                        "is_group": _st.get("is_group"),
                        "folder_name": _st.get("folder_name"),
                        "name": _st.get("name"),
                    }
                    await message.reply_text(
                        "📂 **Destination pehle se hai**\n\n"
                        f"Tumhara group `{_old_gtitle}` pehle se bana hua hai.\n\n"
                        "**Files kahan upload karun?**\n"
                        "• 📂 **Purana wala** — files usi group me jayengi\n"
                        f"• 🆕 **Naya banao** — `{(_st.get('name') or 'VILLAN')} • Saved` naam se naya group banega\n\n"
                        "Chuno 👇",
                        parse_mode=enums.ParseMode.MARKDOWN,
                        reply_markup=InlineKeyboardMarkup([
                            [InlineKeyboardButton("📂 Purana wala", callback_data="dest_old"),
                             InlineKeyboardButton("🆕 Naya banao", callback_data="dest_new")],
                        ]),
                    )
                    return
                if _ub3 is None:
                    # v180: naya destination group bot nahi bana sakta;
                    # existing bot-admin dest set karne ka saaf message do.
                    await message.reply_text(_public_dest_setup_text180())
                    return
                _gid, _gnew, _gtitle = await _get_or_create_auto_group(
                    client, _ub3, user_id, _st.get("name"))
                if not _gid:
                    await message.reply_text("❌ Apna group nahi ban paya — dobara try karo.")
                    return
                _dest_note = (" (bot admin ✅, folderwise)"
                              + (" — naya banaya" if _gnew else " — wahi purana"))
            status_msg = await message.reply_text(
                "🔥 𝐏𝐑𝐎 𝐓𝐔𝐑𝐁𝐎 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐏𝐈𝐏𝐄𝐋𝐈𝐍𝐄 🔥\n"
                f"📂 {_fancy('Dest Group')}: `{_gtitle}`{_dest_note}"
            )
            await run_clone(client, user_id, _src, status_msg,
                            only_topic=_fold, range_start=_rs, range_end=_re,
                            dest_override=_gid, dest_title=_gtitle, mode_label="Extract")
            return
        if _is_all:
            _fc = client if _is_pub else await get_userbot(user_id)
            if _fc is None:
                await message.reply_text("❌ Pehle `/login` karo.")
                return
            _end = None
            try:
                async for _m in _fc.get_chat_history(_src, limit=1):
                    _end = _m.id
                    break
            except Exception:
                _end = None
            if not _end:
                await message.reply_text("❌ History nahi mili — source check karo, phir dobara Start Forwarding se karo.")
                return
        if _end is None:
            _end = _start
        if _start > _end:
            _start, _end = _end, _start
        total_files = _end - _start + 1
        # v108: range UNLIMITED — BATCH_LIMIT check hata diya gaya hai.
        _fr = _free_remaining(user_id)
        if _fr is not None and total_files > _fr:
            await message.reply_text(
                f"⛔ Free trial me sirf `{_fr}` messages bache hain, tumne `{total_files}` maange hain.\n"
                f"Range `{_fr}` tak rakho, ya premium lo.")
            return
        _free_charged_entry = 0  # v172
        if _fr is not None:
            _free_consume(user_id, total_files)
            _free_charged_entry = total_files
        # v101 AUTO-DEST: channel source ho (forum group ya clone nahi) to
        # is user ka apna alag channel (ek ID = ek channel) — pehli baar
        # banega, bot auto-admin, dobara wahi reuse hoga. Batch wahi jayega.
        _dest_override = None
        _auto_line = ""
        if not _want_group and _st.get("mode") != "clone":
            if _set_dest:
                # v112: settings chat_id set hai — wahi dest, auto channel
                # bilkul nahi banega. Bot ko us chat me dekhna chahiye,
                # warna wahan bhej nahi payega — pehle hi check kar lo.
                try:
                    await client.get_chat(_set_dest)
                except Exception:
                    await message.reply_text(
                        "❌ Settings me jo chat ID hai wo khul nahi raha — bot usme nahi hai ya ID galat hai.\n"
                        "/settings se sahi ID dalo, ya hata do (phir auto channel chalega).")
                    return
                _dest_override = _set_dest
                _auto_line = (f"\n📂 {_fancy('Dest')}: `{_set_dest}`"
                              " (settings chat ID)")
            else:
                _ub2 = await get_userbot(user_id)
                # v180: purana auto channel public source ke liye bina
                # user login bhi chalega (bot wahan admin hota hai);
                # naya channel banana ho tabhi login lagega.
                _old_cid, _old_ctitle = _auto_dest_existing(user_id, "channel")
                if _ub2 is not None or (_old_cid and _is_pub):
                    # v123: pehle se auto channel bana ho to POOCHO — purana
                    # use karun ya naya banaun? (naya source ke naam se banega)
                    if _old_cid:
                        USER_STATES[user_id] = {
                            "step": "WAITING_DEST_CHOICE", "kind": "channel",
                            "old_id": _old_cid, "old_title": _old_ctitle,
                            "src": _src, "is_pub": _is_pub,
                            "start": _start, "end": _end,
                            "total": total_files,
                            "free_charged": _free_charged_entry,  # v172
                            "only_topic": _st.get("only_topic"),
                            "is_group": _st.get("is_group"),
                            "folder_name": _st.get("folder_name"),
                            "copy_mode": _st.get("copy_mode"),  # v181
                            "name": _st.get("name"),
                        }
                        await message.reply_text(
                            "📂 **Destination pehle se hai**\n\n"
                            f"Tumhara channel `{_old_ctitle}` pehle se bana hua hai.\n\n"
                            "**Files kahan upload karun?**\n"
                            "• 📂 **Purana wala** — files usi channel me jayengi\n"
                            f"• 🆕 **Naya banao** — `{(_st.get('name') or 'VILLAN')} • Saved` naam se naya channel banega\n\n"
                            "Chuno 👇",
                            parse_mode=enums.ParseMode.MARKDOWN,
                            reply_markup=InlineKeyboardMarkup([
                                [InlineKeyboardButton("📂 Purana wala", callback_data="dest_old"),
                                 InlineKeyboardButton("🆕 Naya banao", callback_data="dest_new")],
                            ]),
                        )
                        return
                    if _ub2 is None:
                        await message.reply_text(
                            "❌ **Naya destination channel login account se banega.**\n"
                            "Bina `/login` public copy ke liye purana wala "
                            "destination chuno, ya settings me bot-admin "
                            "destination ki Chat ID set karo.")
                        if _free_charged_entry:
                            _free_refund(user_id, _free_charged_entry)
                        return
                    _dest_override, _auto_new, _auto_title = await _get_or_create_auto_dest(
                        client, _ub2, user_id, _st.get("name"))
                    if _dest_override:
                        _auto_line = (f"\n📂 {_fancy('Dest Channel')}: `{_auto_title}`"
                                      f" (bot admin ✅, pin-copy ON)"
                                      + (" — naya banaya" if _auto_new else " — wahi purana"))
                elif _st.get("is_forum") and _is_pub:
                    # v180: folder wala public group personal chat me flat
                    # nahi jayega — bot-admin destination setup maango.
                    await message.reply_text(_public_dest_setup_text180())
                    if _free_charged_entry:
                        _free_refund(user_id, _free_charged_entry)
                    return
                else:
                    _auto_line = ("\nℹ️ Auto channel ke liye `/login` karo — "
                                  "is baar personal chat me bhej raha hun.")
        USER_STATES.pop(user_id, None)
        status_msg = await message.reply_text(
            f"🔥 𝐏𝐑𝐎 𝐓𝐔𝐑𝐁𝐎 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐏𝐈𝐏𝐄𝐋𝐈𝐍𝐄 🔥\nBatch started — `{total_files}` items.{_auto_line}"
        )
        if _st.get("is_group") and _dest_override \
                and _st.get("copy_mode") != "batch":  # v181
            # v149: group -> channel folder-header mode
            _fold149 = _st.get("folder_name")
            if (_fold149 or "").lower() in ("all", "sab", "all folders"):
                _fold149 = None
            await run_clone(client, user_id, _src, status_msg,
                            only_topic=_fold149, range_start=_start,
                            range_end=_end, dest_channel=_dest_override,
                            dest_title=(locals().get("_auto_title")
                                        or str(_dest_override)),
                            mode_label="Extract",
                            free_charged=_free_charged_entry)  # v172: dobara quota na kate
            return
        await run_batch(client, user_id, _src, _start, _end, status_msg,
                        public_fast=_is_pub, only_topic=_st.get("only_topic"),
                        dest_override=_dest_override,
                        free_charged=_free_charged_entry)  # v172
        return

    range_regex = (
        r"https://t\.me/(?:c/(\d+)|([a-zA-Z0-9_]+))/(?:(\d+)/)?(\d+)(?:-(\d+))?"
    )
    match = re.search(range_regex, text)
    if match:
        chat_id = int(f"-100{match.group(1)}") if match.group(1) else match.group(2)
        start_id = int(match.group(4))
        end_id = int(match.group(5)) if match.group(5) else start_id

        if start_id > end_id:
            start_id, end_id = end_id, start_id

        total = end_id - start_id + 1
        # v108: range UNLIMITED — BATCH_LIMIT check hata diya gaya hai.
        _fr = _free_remaining(user_id)
        if _fr is not None and total > _fr:
            await message.reply_text(
                f"⛔ Free trial me sirf `{_fr}` messages bache hain, tumne `{total}` maange hain.\n"
                f"Range `{_fr}` tak rakho, ya premium lo.")
            return
        _fc_link = 0  # v172
        if _fr is not None:
            _free_consume(user_id, total)
            _fc_link = total

        status_msg = await message.reply_text(
            f"Processing `{total}` items…"
        )
        await run_batch(client, user_id, chat_id, start_id, end_id, status_msg,
                        free_charged=_fc_link)  # v172



# --- v54: DEPLOY BROADCAST ---
# Har deploy (= har bot restart) par sab users ko ek short message jata hai
# taaki unhe pata chale bot update hua hai aur purana batch restart karna hai.
# Band karna ho to Koyeb env me UPDATE_BROADCAST=0 set karo (default ON).
# Gap: users ke beech itne second ka gap (default 1s) taaki broadcast se
# FloodWait na lage. Ye background task me chalta hai, bot start hone me
# ya chal rahe batch me der nahi karta.
# v143: default OFF — har redeploy par sab users ko message spam tha.
# Chahiye to Koyeb env UPDATE_BROADCAST=1 set karo.
UPDATE_BROADCAST = os.environ.get("UPDATE_BROADCAST", "0").strip() == "1"  # v200 normal: default OFF, flood kam
# v77: User ne bola deploy ke baad wala lamba broadcast BAND karo, sirf
# chhota "NEW UPDATE ADDED" message bhejo. Isliye UPDATE_NOTES ab bheja
# nahi jata — ye sirf code me record ke liye pada hai, broadcast me sirf
# neeche wala 2-line wala message jata hai.
UPDATE_NOTES = (
    "• /fbatch aur /public ka fix — pehle NameError aata tha, ab nahi\n"
    "• /mkchannels — 10 username se PUBLIC channel banao, har channel ke beech 2 min ka gap\n"
    "• /mychannels aur /sendall — ek message sab channels me bhejo\n"
    "• /addchannel — pehle se bana channel bhi broadcast list me jodo\n"
    "• /sendallrange — pehli-aakhri link se koi limit nahi, sab channels me ek saath\n"
    "• /mkchannels — ab 10 channels ka naam ek hi hoga, sirf username alag-alag hoga\n"
    "• /mkchannels — ab DP aur bio bhi poochhega, naam + DP + bio sab channels par ek saath lagega\n"
    "• /sendall aur /sendallrange — ab bot fallback bhi hai, login account fail ho to bot admin se bhejega (Post Messages ON hona chahiye)\n"
    "• /mkchannels — har naye channel me bot bhi admin banega (Post Messages ON), taaki 1 account se sab par broadcast ho sake; /organize aur /arrange hata diye gaye, folderwise kaam sirf /fbatch se hoga\n"
    "• /mkchannels bio step ka crash fix — bio bhejte hi jo UnboundLocalError aata tha aur flow atak jata tha (isliye DP kabhi lagti hi nahi thi), wo theek hua\n"
    "• /clone list topics fix — deleted topic milne par poori folder list fail nahi hogi, deleted topics skip ho jayenge\n"
    "• Premium / Normal system — /public aur channel commands sirf premium members ke liye, normal users /batch use kar sakte hain; /clone me download/upload progress dikhega\n"
    "• /mkchannels bot admin fix — ab bot ko pehle channel me add karke phir admin banaya jayega, taaki bot admin fail na ho\n"
    "• /paid aur /allow commands hata diye gaye — premium ke liye /premium, normal ke liye /normal use hoga\n"
    "• /ai (FREE Qwen), /free (ek baar, 10 messages trial), /makeadmin, batch limit 5000, sendallrange limit hata, clone me folder + range, default DP + bio, video format fix\n"
    "• /ai ab premium users bhi use kar sakte hain, normal users nahi\n"
    "• /mkchannels DP fail ab chhupta nahi — report me DP fail ki line aayegi\n"
    "• /mkchannels default DP/bio hata diye — jo DP/bio doge wahi lagegi, skip par koi default nahi\n"
    "• /mkchannels me default DP/bio hata diye — jo DP/bio doge wahi lagegi\n"
)
UPDATE_BROADCAST_GAP = _env_float("UPDATE_BROADCAST_GAP", 1)  # v172


def _broadcast_user_ids():
    """Sab jaane-pehchane users: allowed + paid subs + login sessions + topics."""
    ids = set()
    try:
        ids |= _get_allowed()
    except Exception:
        pass
    for _src in (_load_subs(), _load_json(SESSIONS_FILE, {}),
                 _load_json(TOPICS_FILE, {})):
        try:
            for _k in _src.keys():
                if str(_k).isdigit():
                    ids.add(int(_k))
        except Exception:
            pass
    ids.discard(0)
    return sorted(ids)


async def _broadcast_update():
    # v153: sirf tab bhejo jab VERSION badla ho — har restart par spam nahi
    _ver_file = os.path.join(DATA_DIR, "last_version.txt")
    try:
        _last_ver = open(_ver_file).read().strip()
    except Exception:
        _last_ver = ""
    if _last_ver == VERSION:
        print(f"[BROADCAST] version wahi hai ({VERSION}), message nahi bheja",
              flush=True)
        return
    try:
        with open(_ver_file, "w") as _vf:
            _vf.write(VERSION)
    except Exception:
        pass
    if not UPDATE_BROADCAST:
        print("[BROADCAST] OFF (UPDATE_BROADCAST=0), koi message nahi bheja",
              flush=True)
        return
    users = _broadcast_user_ids()
    print(f"[BROADCAST] {len(users)} users ko chhota NEW UPDATE ADDED message bhej raha hun",
          flush=True)
    sent = failed = 0
    # v77: lamba changelog broadcast BAND — sirf ye chhota message jayega.
    # v107: wahi chhota message, par stylish — fancy heading + version +
    # latest highlights (bullets har version me update karne hain).
    text = (
        "🤖 **BOT UPDATED** ✅\n\n"
        f"✨ Naya version {VERSION} live hai!\n"
        "Download ab rukegi nahi, live progress bhi dikhega.\n\n"
        "👇 /start dabao aur try karo!"
    )
    for uid in users:
        try:
            await app.send_message(uid, text, parse_mode=enums.ParseMode.MARKDOWN)  # v167: text markdown hai
            sent += 1
        except FloodWait as e:
            try:
                await asyncio.sleep(int(e.value) + 2)
                await app.send_message(uid, text,
                                       parse_mode=enums.ParseMode.MARKDOWN)
                sent += 1
            except Exception as ex:
                failed += 1
                print(f"[BROADCAST] fail {uid}: {ex}", flush=True)
        except Exception as e:
            failed += 1
            print(f"[BROADCAST] fail {uid}: {e}", flush=True)
        await asyncio.sleep(UPDATE_BROADCAST_GAP)
    print(f"[BROADCAST] done: sent={sent} failed={failed}", flush=True)


# --- MAIN ENGINE ---
async def _telegram_watchdog():
    """v85: Telegram connection ka watchdog — do baar aaye DC loop ka fix.

    Loop me process zinda rehta hai aur health server 200 deta hai, isliye
    Koyeb use healthy samajh ke restart nahi karta, aur bot tab tak dead
    rehta hai jab tak haath se restart/redeploy na karo. Ye watchdog har
    60 sec me bot client se get_me maangta hai; lagatar 5 baar fail ho
    (lagbhag 5 min tak Telegram dead) to process khud exit kar deta hai —
    Koyeb crashed container ko apne aap dobara start karta hai, naya
    session banta hai, loop toot jata hai. Startup ke pehle 3 min me
    exit nahi karta (backup restore + broadcast ka waqt).
    Batch par asar: dead session me batch waise bhi aage nahi badhta,
    isliye 5 min dead rehne ke baad restart hi sahi raasta hai."""
    await asyncio.sleep(180)
    _fails = 0
    while True:
        await asyncio.sleep(60)
        try:
            await asyncio.wait_for(app.get_me(), timeout=20)
            _fails = 0
        except Exception as _e:
            _fails += 1
            print(f"[WATCHDOG] Telegram check fail {_fails}/5: {_e}", flush=True)
            if _fails >= 5:
                print("[WATCHDOG] Telegram 5 min se dead hai — process khud restart kar raha hun", flush=True)
                try:
                    os.execv(sys.executable, [sys.executable] + sys.argv)
                except Exception:
                    os._exit(1)


def _safe_task(coro, name="task"):
    """v202 stable: fire-and-forget task crash ho to saaf log,
    bot/batch par asar nahi, orphan exception warning nahi."""
    async def _guarded():
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as _e:
            print(f"[TASK] {name} fail: {type(_e).__name__}: "
                  f"{str(_e)[:150]}", flush=True)
    return asyncio.create_task(_guarded())


def _cleanup_tmp202():
    """v202: purane vln_ temp folder startup par saaf — disk na bhare."""
    try:
        import glob as _glob202
        for _d in _glob202.glob(os.path.join(
                tempfile.gettempdir(), "vln_*")):
            shutil.rmtree(_d, ignore_errors=True)
    except Exception:
        pass


async def main():
    _cleanup_tmp202()
    try:
        asyncio.get_running_loop().set_exception_handler(
            lambda _loop, _ctx: print(
                f"[LOOP] background error: "
                f"{str(_ctx.get('exception') or _ctx.get('message'))[:150]}",
                flush=True))
    except Exception:
        pass
    # v139: env check pehle — khaali API_ID/API_HASH/BOT_TOKEN par
    # cryptic crash-loop ki jagah saaf message milega ki kya missing hai.
    _missing = [name for name, val in
                (("API_ID", API_ID), ("API_HASH", API_HASH),
                 ("BOT_TOKEN", BOT_TOKEN)) if not val]
    if _missing:
        print("❌ START NAHI HOGA — ye env variables set nahi hain: "
              + ", ".join(_missing), flush=True)
        print("Koyeb dashboard -> apni service -> Settings -> "
              "Environment variables me ye teeno daalo, phir redeploy karo. "
              "API_ID/API_HASH my.telegram.org se, BOT_TOKEN @BotFather se milta hai.",
              flush=True)
        raise SystemExit(1)
    if not OWNER_ID:
        # v172: open mode band — OWNER_ID bina koi allowed nahi hoga
        print("⚠️ OWNER_ID set nahi hai — bot kisi ko access nahi dega. "
              "Apni ID @userinfobot se leke OWNER_ID env me daalo.", flush=True)
    if not BACKUP_CHAT_ID:
        print("⚠️ BACKUP_CHAT_ID set nahi hai — bina volume ke redeploy "
              "par sessions/subscriptions ud jayenge.", flush=True)
    await start_web_server()

    _backup_guard_init()  # v168: khaali local file backup na mitaye
    print("🚀 Starting Bot Client...", flush=True)
    await app.start()
    # v193 WORKER BOT: token diya ho to dusra bot start karo.
    # Fail ho to bot purane tareeke se chalega, crash nahi hoga.
    # Token kabhi log nahi hota.
    if WORKER_BOT_TOKEN:
        try:
            _worker193 = Client(
                "worker_service", api_id=API_ID, api_hash=API_HASH,
                bot_token=WORKER_BOT_TOKEN, workers=4,
                sleep_threshold=60, in_memory=True)
            await asyncio.wait_for(_worker193.start(), timeout=30)
            _install_bold(_worker193)
            _WORKER193[0] = _worker193
            print("👉 V193 WORKER BOT: ON — card edit ka bojh baantega. "
                  "NOTE: worker bot ko destination aur log group me "
                  "admin banana padega, warna uske edit fail honge.",
                  flush=True)
        except Exception as _we193:
            _WORKER193[0] = None
            print(f"👉 V193 WORKER BOT: start fail ({type(_we193).__name__}) "
                  "— bot purane tareeke se chalega", flush=True)
    _install_fast_upload(app)
    _install_fast_upload(user)
    _safe_task(_telegram_watchdog(), "watchdog")

    me = await app.get_me()
    # v86: transfer fast path ke liye bot ka username cache karo — userbot
    # private source wali files is username par PM karta hai (koi bhi account
    # bot ko PM kar sakta hai, group membership ki zaroorat nahi padti).
    global BOT_USERNAME
    BOT_USERNAME = me.username
    try:
        await app.set_bot_commands([
            BotCommand("start", "Open main menu"),
            BotCommand("login", "Connect your Telegram account"),
            BotCommand("settings", "Permanent settings"),
            BotCommand("resume", "Resume saved task"),
            BotCommand("pause", "Pause the active transfer"),
            BotCommand("cancel", "Stop the active transfer"),
            BotCommand("plan", "Check plan and access status"),
            BotCommand("buy", "View premium plans"),
            BotCommand("watch", "Chat watch (premium)"),
            BotCommand("free", "Free trial"),
            BotCommand("help", "Open bot usage guide"),
            BotCommand("logout", "Disconnect Telegram login"),
        ])
        print("👉 Bot command menu set ho gaya", flush=True)
    except Exception as e:
        print(f"[MENU] set_bot_commands fail: {e}", flush=True)
    print("========================================", flush=True)
    print(f"👉 BOT LISTENING AS: @{me.username}", flush=True)
    print(f"👉 VERSION: {VERSION}", flush=True)
    print("👉 V168: LOGIN/PREMIUM REDEPLOY-PROOF — backup group se restore owner /login par bhi hoga (v167 bold + log copy same)", flush=True)
    print("👉 V169: LOG GROUP COPY default ON (purane bot jaisa, user folder me lecture/file) + DESTINATION channel/folder dono me live uploading card", flush=True)
    print("👉 V186: progress bar heart wala — ❤️ bhara, 🤍 khali, ╭━━━━❰ᴘʀᴏɢʀᴇss ʙᴀʀ❱━➣ block, ho gaya/bacha line", flush=True)
    print("👉 LOG GROUP COPY: " + ("ON — har file user ke naam wale folder me alag se bhi jayegi"
          if LOG_GROUP_ID else
          "OFF — env me LOG_GROUP_ID set karo, tabhi log folder me copy jayegi"), flush=True)
    # v188: log group sach me chal raha hai ya nahi, startup par hi
    # pakka karo. Problem ho to owner ko DM me saaf warning — pehle
    # lecture chup-chaap gayab hote the, pata hi nahi chalta tha.
    async def _log_group_check188():
        _warn = None
        if not LOG_GROUP_ID:
            _warn = ("⚠️ **Log copy BAND hai** — Koyeb env me "
                     "`LOG_GROUP_ID` set nahi hai, isliye lecture log "
                     "group me nahi ja rahe. Env me log group ki ID "
                     "daal kar redeploy karo.")
        else:
            try:
                await app.get_chat(LOG_GROUP_ID)
                _mem = await app.get_chat_member(LOG_GROUP_ID, me.id)
                _st = str(getattr(_mem, "status", "")).lower()
                if "administrator" in _st or "owner" in _st:
                    print("👉 LOG GROUP CHECK: OK — bot log group me admin hai, lecture jayenge", flush=True)
                else:
                    _warn = ("⚠️ **Log copy me dikkat hai** — bot log "
                             "group me admin nahi hai. Bot ko log group "
                             "me admin banao, warna lecture nahi jayenge.")
                    print(f"👉 LOG GROUP CHECK: FAIL — bot admin nahi (status {_st})", flush=True)
            except Exception as _e188:
                _warn = ("⚠️ **Log copy me dikkat hai** — bot log group "
                         "tak pahunch nahi pa raha. Bot ko log group me "
                         "add karke admin banao, aur `LOG_GROUP_ID` "
                         "sahi hai ya nahi check karo.")
                print(f"👉 LOG GROUP CHECK: FAIL — {_e188}", flush=True)
        if _warn and OWNER_ID:
            try:
                await app.send_message(OWNER_ID, _warn)
            except Exception:
                pass
    asyncio.create_task(_log_group_check188())
    # v88: TRANSFER BAND — user ne video wala direct upload wapas maanga
    # (instant nahi, uploading complete hote hi delivery). Isliye startup
    # me transfer ON ka dawa nahi, direct upload mode dikhega.
    print("👉 DIRECT PEHLE: clone/extract me file_id server-side copy pehle, fail par download+upload fallback", flush=True)
    print("👉 FAIL LOGGING: ON — har failed/skipped msg ID log me reason ke saath aayega", flush=True)
    print("👉 V192 CACHE: " + (
        f"ON — wahi file dobara cache se turant (cache chat "
        f"{'LOG_GROUP' if LOG_GROUP_ID else 'CACHE_CHAT_ID'}), "
        "band karna ho to CACHE_ENABLED=0"
        if CACHE_ENABLED and CACHE_CHAT_ID else
        "OFF — CACHE_ENABLED=0 hai ya LOG_GROUP_ID/CACHE_CHAT_ID "
        "set nahi hai"), flush=True)
    print("👉 V192 RATE LIMITER: " + (
        f"ON — send/edit/copy ke beech {RATE_GAP_MS}ms gap + "
        "FloodWait par extra padding, band karna ho to RATE_LIMITER=0"
        if RATE_LIMITER else "OFF — RATE_LIMITER=0"), flush=True)
    print("👉 V192 JOB HISAAB: " + (
        "ON — har file ka state job_states.json me, resume par "
        "copied file dobara nahi jayegi, band karna ho to JOB_STATES=0"
        if JOB_STATES else "OFF — JOB_STATES=0"), flush=True)
    print("👉 MULTI: cached media session — ExportAuthorization sirf pehli baar per DC, har file par nahi", flush=True)
    print("👉 MODE: sequential delivery + PIPELINED download (N upload + N+1 download)", flush=True)
    print(f"👉 OWNER_ID: {'set hai' if OWNER_ID else 'NOT SET — access band rahega'}", flush=True)  # v172
    print(f"👉 PACING: FAST_GAP={FAST_GAP}s SLOW_GAP={SLOW_GAP}s PRIVATE_GAP={PRIVATE_GAP}s "
          f"FETCH_CHUNK={FETCH_CHUNK}", flush=True)
    print(f"👉 MULTI_DL: {MULTI_PARTS} parts/file (ek file ke parts parallel, order sequential)", flush=True)
    print("👉 V193 SETTINGS: ON — /settings ya menu ke Settings button se "
          "apna caption/thumbnail set karo, destination par wahi lagega", flush=True)
    print("👉 V193 VERIFICATION: " + (
        "ON — batch/clone ke baad destination par file pakki check hogi, "
        "band karna ho to VERIFY_COPIES=0"
        if VERIFY_COPIES else "OFF — VERIFY_COPIES=0"), flush=True)
    print(f"👉 V204 FAST + NO-FLOOD: MULTI_PARTS={MULTI_PARTS} (1..4), UPLOAD_WORKERS={UPLOAD_WORKERS} (1..4), "
          f"CLIENT_WORKERS={CLIENT_WORKERS}, DL_PART_TIMEOUT={DL_PART_TIMEOUT}s, "
          f"RATE_GAP_MS={RATE_GAP_MS}, FLOOD_WAIT_CAP={FLOOD_WAIT_CAP}s", flush=True)
    print(f"👉 V204 MODES: PRIVATE_MULTI_DL={'ON' if PRIVATE_MULTI_DL else 'OFF'}, "
          f"PRIVATE_STREAMING={'ON' if PRIVATE_STREAMING else 'OFF'}, "
          f"PER_FILE_CARD={'ON' if PER_FILE_CARD else 'OFF'}", flush=True)
    print("👉 V193 WORKER BOT: " + (
        "env me token diya hai — start upar wali line me dikhega; "
        "worker ko destination/log group me admin banana padega"
        if WORKER_BOT_TOKEN else
        "OFF — WORKER_BOT_TOKEN set nahi hai, main bot akela chalega"), flush=True)
    print("👉 V194 STREAMING: " + (
        "ON — download hote-hote upload, band karna ho to STREAMING=0"
        if STREAMING else "OFF — STREAMING=0, purana rasta chalega"),
        flush=True)
    print(f"👉 V194 CHAT WATCH: ON — premium user /watch se source+"
          f"destination set kare, har {WATCH_POLL_SEC}s me nayi file "
          "check hogi", flush=True)
    print("👉 V194 UPI PAYMENT: " + (
        f"ON — /buy par QR dikhega, keemat ₹{PREMIUM_PRICE} "
        f"({PREMIUM_DAYS} din), screenshot approve par premium chalu"
        if _upi_configured() else
        "OFF — env me UPI_ID aur UPI_QR_FILE_ID/UPI_QR_URL set karo, "
        "tab tak /buy purana owner-chat wala chalega"), flush=True)
    print(f"👉 V193 PARALLEL FILES: {PARALLEL_FILES} "
          "(1 = purana ek-file prefetch; 2/3 = utni files ke download "
          "ek saath, delivery order sequential)", flush=True)
    print("👉 NET-RESILIENCE: ON — ConnectionReset par part retry (2s/5s) + file retry (8s), session evict + backoff, transport log shor OFF", flush=True)
    print("👉 PIN-COPY: ON — source pinned message dest channel me bhi pin hoga (sendall/sendallrange/fbatch/clone; public+private)", flush=True)
    print("👉 PIN-COMMAND: ON — /pin se kisi group/channel me messages pin karo; /batch me chat_id channel ho to pinned copy hoga", flush=True)
    print("👉 STYLE: SRC — /start menu + batch pipeline SRC style me", flush=True)
    print("👉 UNIFIED-BATCH: ON — /batch hi sab karega (channel ID -> public/private/folder auto -> range)", flush=True)
    print("👉 AI: OFF — /ai hata diya gaya hai", flush=True)
    print("👉 V100: /batch me public+clone, /sendall me range, /makeadmin skip-admin, fancy style", flush=True)
    print("👉 V101: /public+/clone+/sendallrange HATA DIYE; channel batch -> apna alag channel (ek ID = ek channel), bot auto-admin, pin-copy", flush=True)
    print("👉 V102: SRC-style interface — /start status lines, Public/Private mode screen, /setchannel, Full Account Reset (confirm)", flush=True)
    print("👉 V103: AUTO-DEST sabke liye — channel->channel, group->group (folderwise); ek ID = ek channel + ek group, bot auto-admin", flush=True)
    print("👉 V104: BUGFIX — /help chunked send (MESSAGE_TOO_LONG fix), PUBLIC_STATES dict wapas (mode buttons + /batch crash fix)", flush=True)
    print("👉 V105: SPEED — auto-dest par 10s gap nahi (sirf personal chat par), clone/fbatch gap 2s -> 1s; Koyeb ~5 MB/s cap waisa hi", flush=True)
    print("👉 V106: /buy DIRECT — owner chat link, message pre-filled (bold)", flush=True)
    print("👉 V107: BROADCAST stylish — restart message fancy + version + highlights", flush=True)
    print("👉 V108: RANGE UNLIMITED (5000 cap hata) + dusri link se end ID + topic link start fix", flush=True)
    print("👉 V109: DEST PROGRESS — auto channel/group me bhi uploading + speed + File X/Y card", flush=True)
    print("👉 V110: PROGRESS CARD ARROW design (sab bold, ▶/▷ bar)", flush=True)
    print("👉 V111: AUTO-DEST RESTORE FIX — restart par purana group/channel reuse hoga", flush=True)
    print("👉 V112: DEST RULE — settings chat ID set ho to batch wahi, warna auto group/channel", flush=True)
    print("👉 V113: ANIMATED PROGRESS CARD — typewriter VILLAN + blinking dots + right ➤", flush=True)
    print("👉 V114: CARD FIX — cover lines chhoti, File line + status me Bacha count", flush=True)
    print("👉 V115: SMOOTH ANIMATION — typewriter/blink har edit par ek kadam, card 1s update", flush=True)
    print("👉 V116: CARD FIX — border max 30 (no wrap), clone DM me bhi progress card", flush=True)
    print("👉 V117: CARD CHHOTA — 5 lines hata di, sirf top border + header + progress", flush=True)
    print("👉 V118: SPEED FIX — card edits background me, upload kabhi wait nahi karega", flush=True)
    print("👉 V119: FOOTER WAPAS — 5 dots har side, ● bari bari ping-pong blink", flush=True)
    print("👉 V120: USER PASTED CARD — poora 14-line card, border 24, footer 5 dots + blink", flush=True)
    print("👉 V121: SPINNER HEADER — typewriter ki jagah ◐◑◒◓ ghumta hai VILLAN ke pehle", flush=True)
    print("👉 V122: FAIL FIX — khaali message par card nahi banega, fetch pehle", flush=True)
    print("👉 V123: /batch HATA — batch sirf Start Forwarding se; pehle se auto dest ho to purana/naya poochhega", flush=True)
    print("👉 V124: /check DIAGNOSTIC — ek message link do, bot batayega use kya dikhta hai (media/text/khaali)", flush=True)
    print("👉 V125: /check raw media diagnostic — unsupported type ka matlab Stars lock confirm nahi hota", flush=True)
    print("👉 V126: batch khud pehli NO MEDIA/TEXT fail par raw media type log karega ([RAW-MEDIA])", flush=True)
    print("👉 V127: /groups — ID ke saare groups/channels dikhao, 1 click se sabse exit karo", flush=True)
    print("👉 V128: /groups + /removecopyright — copyright wale groups dikhao, 1 click se sirf unhe chhodo", flush=True)
    print("👉 V129: /groups hata diya — sirf /removecopyright: copyright count (channel/group) + 1 click remove", flush=True)
    print("👉 V131: RAW TEXT FIX — Pyrogram parse fallback + original Telegram entities/custom emoji", flush=True)
    print("👉 V132: MIRROR FIX — folders same-to-same (message_thread_id) + card me VILLAN ke dono side ghumta gol", flush=True)
    print("👉 V133: SILENT-HANG FIX — folder list fail par bhi bot reply karega, atkega nahi", flush=True)
    print("👉 V134: DEST-KIND SAWAL (group ya channel, banane se pehle) + group-source ko channel samajhne wala bug fix", flush=True)
    print("👉 V135: CLONE PIPELINE — 100-100 ke windows, copy turant shuru, reading saath-saath; deleted ID = skipped (failed nahi)", flush=True)
    print("👉 V136: SKIP-FOLDER BUTTON — chal raha folder button se skip, agla folder turant shuru", flush=True)
    print("👉 V137: DM DUPLICATE CARD BAND — progress card sirf destination me chalega, bot DM me nahi", flush=True)
    print("👉 V138: DIRECT PEHLE (file_id server-side, fail par download+upload) + dest folder card pakka chalega + DM per-file status band", flush=True)
    print("👉 V139: AUDIT FIX — version-pin, log-group default band, atomic+encrypted data, env check, 2GB+ direct, duplicate-copy record, card 3s", flush=True)
    print(f"👉 V140: PUBLIC FAST WAPAS — public channel ID se bhi auto-detect, per-file card band, gap {PUBLIC_GAP}s", flush=True)
    print(f"👉 V141: BATCH Atakna FIX — connection toofaan band, MULTI_PARTS={MULTI_PARTS}, UPLOAD_WORKERS={UPLOAD_WORKERS}, ek time par ek download", flush=True)
    print("👉 V142: PUBLIC 100-FILE BATCH COPY + smart gap + failed list + /pause /unpause", flush=True)
    print("👉 V143: chunk duplicate fix + per-user smart gap + pause har jagah/yaad rahe + clone failed list + broadcast default OFF", flush=True)
    print("👉 V144: smart gap har raste par + pause sendall/mkchannels + failed list sab jagah + chunk 25-25 me, service skip", flush=True)
    print("👉 V145: GetForumTopics bug fix (messages.GetForumTopics, peer param) — folder list ab chalegi", flush=True)
    print("👉 V146: /cancel turant rokega (badi file ke beech me bhi), resume purana ruka batch saaf karke chalega", flush=True)
    print(f"👉 V147: SPEED WAPAS — MULTI_PARTS={MULTI_PARTS}, UPLOAD_WORKERS={UPLOAD_WORKERS} (v140 jaisi setting)", flush=True)
    print("👉 V148: FOLDER FIX — CreateForumTopic ab messages namespace se (Kurigram me channels me hai hi nahi, isliye har folder fail hokar General me ja raha tha)", flush=True)
    print("👉 V149: FOLDER HEADER — group se channel me pehle folder ka naam likhkar pin, phir us folder ki files (folder-by-folder systematic)", flush=True)
    print("👉 V150: SERVICE SKIP — group/folder bane wale service message aur deleted ID ab Failed nahi, Skipped gine jayenge", flush=True)
    print("👉 V165: progress card har second smooth chalega", flush=True)
    if not OWNER_ID and SESSION_STRING:
        print("⚠️ OWNER_ID set nahi hai — owner userbot fallback BAND hai "
              "(strangers owner account par download na chala payen). Apni "
              "ID @userinfobot se leke OWNER_ID me set karo.", flush=True)
    print("========================================", flush=True)

    # v178: redeploy-proof data + owner auto-login — BACKUP off ho
    # tab bhi SESSION_STRING se owner login startup par restore hoga.
    await _backup_restore_all()
    print("👉 V178: LOGIN-PERSISTENCE PAKKA + SAB OUTPUT BOLD", flush=True)

    # v54: har deploy par sab users ko update message (background me,
    # taaki bot ke start hone me der na lage; chal raha batch nahi rukta)
    print("👉 V175: ROYAL GOLD PREMIUM CARD (gold downloading bar, hara uploading bar) + V174 NUMBERWISE ORDER + V173 BUTTONS/LIVE CARD/PUBLIC FAST/AUTO-RESUME", flush=True)  # v175
    _safe_task(_auto_resume_pending(app), "resume-notice")  # v173
    _safe_task(_watch_loop(app), "watch-loop")  # v194
    _safe_task(_broadcast_update(), "broadcast-update")

    await idle()
    if _WORKER193[0] is not None:  # v193
        try:
            await _WORKER193[0].stop()
        except Exception:
            pass
    await app.stop()
    for c in list(USER_CLIENTS.values()):
        try:
            await c.stop()
        except Exception:
            pass
    if user is not None:
        try:
            await user.stop()
        except Exception:
            pass


if __name__ == "__main__":
    # FIX 2026-12-02 (Kurigram): Kurigram ka Client.run() coroutine
    # argument nahi leta (Pyrogram 2.0.106 leta tha), isliye bot
    # "Run.run() takes 1 positional argument" par crash ho raha tha.
    # Upar banaya gaya _loop hi Client ne capture kiya hai, usi par
    # main() chalao - purana app.run(main()) bilkul yahi karta tha.
    _loop.run_until_complete(main())
