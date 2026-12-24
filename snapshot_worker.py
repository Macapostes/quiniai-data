import atexit
import base64
import csv
import ctypes
import difflib
import email.utils
import faulthandler
import hashlib
import html
import io
import json
import statistics
import logging
import math
import os
import re
import shutil
import threading
import time
import traceback
import unicodedata
import urllib.parse
import xml.etree.ElementTree as ET
import sys
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone, timedelta
from logging.handlers import RotatingFileHandler
from pathlib import Path
from zoneinfo import ZoneInfo

import filtros_feed
import noticias_actualidad
from sportsdb_cliente import ClienteSportsDB, SportsDBCircuitoAbierto, SportsDBError
from selecciones_uefa import SELECCIONES_UEFA
from clubes_estadios import CLUBES, PAISES as PAISES_DE_CLUBES
import calidad_europea as _ce
import primera_rfef as _rfef
from fuentes_espn import (
    SLUGS_FASE_LIGA_UEFA,
    ESPN_BASE,
    ESPN_SCOREBOARD_URL,
    ESPN_STANDINGS_URL,
    ESPN_SUMMARY_URL,
    ESPN_TEAM_SCHEDULE_URL,
    forma_de_resumen as _espn_forma_de_resumen,
    metricas_de_forma as _espn_metricas_de_forma,
    SLUGS_CON_CLASIFICACION,
    filas_de_calendario as _espn_filas_de_calendario,
    clasificacion_de_slug as _espn_parse_clasificacion,
    tabla_del_equipo as _espn_tabla_del_equipo,
    ESPN_SLUG_CHAMPIONS_F,
    SLUGS_TORNEOS as _ESPN_SLUGS_TORNEOS_M,
    SLUGS_TORNEOS_F as _ESPN_SLUGS_TORNEOS_F,
    SLUG_POR_COMPETICION_DE_GRUPOS,
    clasificacion_por_grupos as _espn_parse_grupos,
    elegir_partido as _espn_elegir_partido,
    eventos_del_marcador as _espn_parse_eventos,
    fechas_a_consultar as _espn_fechas,
    fila_de as _espn_fila_de,
    mediana_jugados as _espn_mediana_jugados,
    slugs_para_partido as _espn_slugs_para_partido,
    ESPN_SLUG_LIGA_F,
    descanso_desde_forma as _espn_descanso_desde_forma,
    proximos_de_calendario as _espn_parse_proximos,
    alineacion_de_resumen as _espn_alineacion_de_resumen,
    jugadores_de_roster as _espn_jugadores_de_roster,
)
import fuentes_uefa as _uefa

import requests
from dotenv import load_dotenv

# stdout Y stderr. Sin lo segundo, un traceback con un nombre como "Jagiellonia
# Bialystok" revienta al escribirse en cp1252 y el worker muere justo mientras
# intenta informar del error que lo mata. Y con errors='replace' un caracter
# raro se ve mal, pero nunca tumba el ciclo.
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
elif hasattr(sys.stdout, 'buffer'):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

if hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8', errors='replace')
elif hasattr(sys.stderr, 'buffer'):
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

RUNTIME_SITE_PACKAGES = (
    Path.home()
    / ".cache"
    / "codex-runtimes"
    / "codex-primary-runtime"
    / "dependencies"
    / "python"
    / "Lib"
    / "site-packages"
)
if RUNTIME_SITE_PACKAGES.exists() and str(RUNTIME_SITE_PACKAGES) not in sys.path:
    sys.path.append(str(RUNTIME_SITE_PACKAGES))

try:
    from pypdf import PdfReader
except Exception:
    PdfReader = None


load_dotenv()

BACKEND_URL = os.getenv(
    "QUINIAI_BACKEND_URL",
    "https://quiniela-backend-production-cb1a.up.railway.app",
).rstrip("/")
ADMIN_KEY = os.getenv("QUINIAI_ADMIN_KEY", "").strip()
POLL_SECONDS = int(os.getenv("SNAPSHOT_POLL_SECONDS", "21600"))  # 6 horas por defecto
DATA_URL = os.getenv(
    "QUINIAI_DATA_URL",
    "https://raw.githubusercontent.com/Macapostes/quiniai-data/main/cuotas.json",
).strip()
LOCAL_DATA_PATH = Path(os.getenv("QUINIAI_LOCAL_DATA_PATH", "") or Path(__file__).with_name("cuotas.json"))
NEWS_LANGUAGE = os.getenv("QUINIAI_NEWS_LANGUAGE", "es").strip() or "es"
NEWS_COUNTRY = os.getenv("QUINIAI_NEWS_COUNTRY", "ES").strip() or "ES"
TEAM_NEWS_ITEMS = int(os.getenv("QUINIAI_TEAM_NEWS_ITEMS", "10"))
MATCH_NEWS_ITEMS = int(os.getenv("QUINIAI_MATCH_NEWS_ITEMS", "12"))
FOCUS_MATCH_COUNT = int(os.getenv("QUINIAI_FOCUS_MATCH_COUNT", "15"))
FOCUS_TEAM_NEWS_ITEMS = int(os.getenv("QUINIAI_FOCUS_TEAM_NEWS_ITEMS", "14"))
LOCAL_MEDIA_NEWS_ITEMS = int(os.getenv("QUINIAI_LOCAL_MEDIA_NEWS_ITEMS", "12"))
MAX_WORKERS = max(2, int(os.getenv("QUINIAI_MAX_WORKERS", "6")))
HISTORY_SEASONS_BACK = max(2, min(6, int(os.getenv("QUINIAI_HISTORY_SEASONS_BACK", "3"))))
# Ventana larga solo para H2H: la tabla y los últimos 5 siguen en HISTORY_SEASONS_BACK.
H2H_SEASONS_BACK = max(8, min(25, int(os.getenv("QUINIAI_H2H_SEASONS_BACK", "20"))))
H2H_LAST_N = max(10, min(40, int(os.getenv("QUINIAI_H2H_LAST_N", "30"))))
UPCOMING_FIXTURE_WINDOW = max(5, int(os.getenv("QUINIAI_UPCOMING_FIXTURE_WINDOW", "5")))
ACTIVE_CONTEXT_REFRESH_SECONDS = max(
    1800,
    int(os.getenv("QUINIAI_ACTIVE_CONTEXT_REFRESH_SECONDS", "14400")),
)
NEWS_CACHE_TTL_SECONDS = int(os.getenv("QUINIAI_NEWS_CACHE_TTL_SECONDS", "21600"))
MATCH_NEWS_CACHE_TTL_SECONDS = int(
    os.getenv("QUINIAI_MATCH_NEWS_CACHE_TTL_SECONDS", "21600")
)
MONITOR_PUBLISH_MIN_SECONDS = int(os.getenv("QUINIAI_MONITOR_PUBLISH_MIN_SECONDS", "7200"))
WEATHER_CACHE_TTL_SECONDS = int(
    os.getenv("QUINIAI_WEATHER_CACHE_TTL_SECONDS", "21600")
)
# 24h, no 12: los resultados de futbol cambian una vez por jornada, no dos veces
# al dia. Refrescar cada 12h no aporta datos nuevos y duplica la presion sobre
# el limite del proveedor, que es justo lo que dejaba la Liga F sin historico.
HISTORY_CACHE_TTL_SECONDS = int(
    os.getenv("QUINIAI_HISTORY_CACHE_TTL_SECONDS", "86400")
)
TEAM_NEWS_MAX_AGE_DAYS = int(os.getenv("QUINIAI_TEAM_NEWS_MAX_AGE_DAYS", "10"))
MATCH_NEWS_MAX_AGE_DAYS = int(os.getenv("QUINIAI_MATCH_NEWS_MAX_AGE_DAYS", "7"))
SEASON_TRANSITION_NEWS_MAX_AGE_DAYS = max(
    30,
    int(os.getenv("QUINIAI_SEASON_TRANSITION_NEWS_MAX_AGE_DAYS", "120")),
)
SEASON_TRANSITION_NEWS_ITEMS = max(
    6,
    int(os.getenv("QUINIAI_SEASON_TRANSITION_NEWS_ITEMS", "14")),
)
COMPETITION_NEWS_MAX_AGE_DAYS = int(
    os.getenv("QUINIAI_COMPETITION_NEWS_MAX_AGE_DAYS", "14")
)

WIKI_API_URL = "https://en.wikipedia.org/w/api.php"
GOOGLE_NEWS_RSS_URL = "https://news.google.com/rss/search"
OPEN_METEO_GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
NOMINATIM_SEARCH_URL = "https://nominatim.openstreetmap.org/search"
FOOTBALL_DATA_BASE_URL = "https://www.football-data.co.uk/mmz4281"
# El equivalente a football-data para las competiciones europeas, que football-data
# no publica. Sin esto, el H2H de un cruce de Champions solo podia salir de
# TheSportsDB, que con la clave publica responde 429 antes de la vigesima peticion
# y ademas trunca eventsseason.php a 15 eventos: por eso la pestana H2H de la app
# salia vacia en las jornadas europeas. Es un fichero de texto por temporada,
# servido por la CDN de GitHub: una peticion trae la competicion entera -fase de
# grupos Y eliminatorias- y no gasta cupo de nadie.
OPENFOOTBALL_UEFA_BASE_URL = (
    "https://raw.githubusercontent.com/openfootball/champions-league/master"
)
OPENFOOTBALL_SOURCE = "openfootball"
UEFA_CLUBES_H2H_KEYS = (
    "soccer_uefa_champs_league",
    "soccer_uefa_europa_league",
    "soccer_uefa_europa_conference_league",
)
OPENFOOTBALL_UEFA_FILES = {
    "soccer_uefa_champs_league": "cl.txt",
    "soccer_uefa_europa_league": "el.txt",
    "soccer_uefa_europa_conference_league": "conf.txt",
    "sportsdb_4480": "cl.txt",
    "sportsdb_4481": "el.txt",
    "sportsdb_5071": "conf.txt",
}
# La primera temporada que publica el repositorio. Pedir mas atras es gastar
# peticiones en 404 seguros.
OPENFOOTBALL_UEFA_PRIMERA_TEMPORADA = 2011
# Una temporada cerrada no vuelve a cambiar: cachearla un mes es correcto y
# convierte el archivo entero en cero peticiones a partir del segundo ciclo.
UEFA_ARCHIVE_CACHE_TTL_SECONDS = max(
    HISTORY_CACHE_TTL_SECONDS,
    int(os.getenv("QUINIAI_UEFA_ARCHIVE_TTL_SECONDS", str(30 * 24 * 3600)) or 30 * 24 * 3600),
)
# Y las temporadas que el repositorio aun no ha publicado -la Europa League de
# 2025-26, la actual de cualquiera- se recuerdan como ausentes un dia, para no
# repetir el mismo 404 en cada ciclo.
UEFA_ARCHIVE_MISS_TTL_SECONDS = max(
    3600,
    int(os.getenv("QUINIAI_UEFA_ARCHIVE_MISS_TTL_SECONDS", str(24 * 3600)) or 24 * 3600),
)
# La "123" es la clave publica de TheSportsDB: la comparte todo el que usa la
# API gratis, y por eso el worker se come miles de errores 429 y se queda sin
# historico. Con una clave propia solo hay que poner QUINIAI_SPORTSDB_KEY en el
# .env; no hace falta tocar el codigo ni desplegar nada.
THESPORTSDB_KEY = os.getenv("QUINIAI_SPORTSDB_KEY", "").strip() or "123"
_THESPORTSDB_BASE = f"https://www.thesportsdb.com/api/v1/json/{THESPORTSDB_KEY}"
THESPORTSDB_SEARCH_TEAM_URL = f"{_THESPORTSDB_BASE}/searchteams.php"
THESPORTSDB_SEARCH_EVENTS_URL = f"{_THESPORTSDB_BASE}/searchevents.php"
THESPORTSDB_EVENTS_NEXT_URL = f"{_THESPORTSDB_BASE}/eventsnext.php"
THESPORTSDB_EVENTS_LAST_URL = f"{_THESPORTSDB_BASE}/eventslast.php"
THESPORTSDB_EVENTS_ROUND_URL = f"{_THESPORTSDB_BASE}/eventsround.php"
THESPORTSDB_EVENTS_SEASON_URL = f"{_THESPORTSDB_BASE}/eventsseason.php"
THESPORTSDB_LOOKUP_TABLE_URL = f"{_THESPORTSDB_BASE}/lookuptable.php"

# Cuantas peticiones ha rechazado TheSportsDB en el ciclo en curso. Sirve para
# distinguir dos cosas que la auditoria de contexto confundia: que un equipo no
# tenga contexto porque de verdad no lo hay, y que no lo tenga porque el
# proveedor esta caido. Lo primero es un dato malo y debe frenar la publicacion;
# lo segundo es una averia ajena, y frenar por ella deja la jornada entera sin
# publicar, que es peor que publicarla con menos contexto.
_SPORTSDB_FALLOS_CICLO = 0
# Un rechazo suelto es ruido normal. A partir de tres seguidos ya no es ruido:
# el proveedor no esta respondiendo.
SPORTSDB_FALLOS_PARA_DEGRADADO = 3
# Clasificaciones que pueden volver vacias antes de dejar de pedirlas en este
# ciclo. Ver fetch_the_sportsdb_lookup_table: es la consulta que colgaba al
# worker noches enteras.
FALLOS_TABLA_PARA_RENDIRSE = 3
_FALLOS_TABLA_CICLO = 0


def _marcar_fallo_sportsdb() -> None:
    global _SPORTSDB_FALLOS_CICLO
    _SPORTSDB_FALLOS_CICLO += 1


def _reiniciar_fallos_sportsdb() -> None:
    """Se llama al empezar cada ciclo: el estado del proveedor no se hereda.

    Tampoco la memoria de la pasada ni el circuito del cliente: lo que fallo en
    el ciclo anterior se vuelve a intentar en este.
    """
    global _SPORTSDB_FALLOS_CICLO, _FALLOS_TABLA_CICLO
    _SPORTSDB_FALLOS_CICLO = 0
    _FALLOS_TABLA_CICLO = 0
    cliente = globals().get("_SPORTSDB_CLIENTE")
    if cliente is not None:
        cliente.nueva_pasada()


def _sportsdb_degradado() -> bool:
    # Con el circuito abierto el proveedor no nos atiende, aunque el contador
    # vaya por detras: el cliente anota una vez por consulta, no por reintento.
    cliente = globals().get("_SPORTSDB_CLIENTE")
    if cliente is not None and cliente.circuito_abierto:
        return True
    return _SPORTSDB_FALLOS_CICLO >= SPORTSDB_FALLOS_PARA_DEGRADADO
BBC_FOOTBALL_RSS_URL = "https://feeds.bbci.co.uk/sport/football/rss.xml"
GUARDIAN_FOOTBALL_RSS_URL = "https://feeds.theguardian.com/theguardian/football/rss"
EDUARDO_QUINIELA_PORCENTAJES_URL = "https://www.eduardolosilla.es/quiniela/ayudas/porcentajes"
EDUARDO_QUINIELA_PROXIMAS_URL = "https://www.eduardolosilla.es/quiniela/ayudas/proximas"
EDUARDO_API_QUINIELISTA_URL = "https://api.eduardolosilla.es/servicios/v1/porcentajes_quinielista"
EDUARDO_API_LAE_URL = "https://api.eduardolosilla.es/servicios/v1/porcentajes_lae"
QUINIELA_ROOT_URL = EDUARDO_QUINIELA_PORCENTAJES_URL
QUINIELA_HISTORY_JORNADAS = max(2, min(5, int(os.getenv("QUINIAI_QUINIELA_HISTORY_JORNADAS", "3"))))
MONITOR_PUBLIC_JORNADAS = max(2, min(3, int(os.getenv("QUINIAI_MONITOR_PUBLIC_JORNADAS", "3"))))
GENERIC_CACHE_MAX_AGE_SECONDS = int(os.getenv("QUINIAI_GENERIC_CACHE_MAX_AGE_SECONDS", str(14 * 24 * 3600)))
# El tope estaba en 500 y la cache de TheSportsDB tenia exactamente 500
# entradas: estaba llena y expulsando fichas que despues habia que volver a
# pedir, gastando el cupo compartido en recuperar lo que ya habiamos tenido.
# Con 177 equipos, sus variantes de nombre, plantillas y eventos de liga, 500 se
# queda corto. A 1500 el fichero ronda los 7 MB, que no es problema.
GENERIC_CACHE_MAX_ENTRIES = max(100, int(os.getenv("QUINIAI_GENERIC_CACHE_MAX_ENTRIES", "1500")))
MONITOR_REPO = os.getenv("QUINIAI_MONITOR_REPO", "Macapostes/quiniai-data").strip()
MONITOR_BRANCH = os.getenv("QUINIAI_MONITOR_BRANCH", "main").strip() or "main"
MONITOR_PUBLISH_ENABLED = (
    os.getenv("QUINIAI_MONITOR_PUBLISH", "1").strip().lower() not in {"0", "false", "no"}
)
# La pagina del monitor NO es un dato: es una interfaz que se edita a mano y
# cambia cada pocos meses. Cuando el worker la regeneraba en cada pasada, un
# proceso vivo con la plantilla vieja en memoria revertia cualquier cambio
# publicado -paso dos veces el 28/08/2026-. El worker publica datos; la pagina
# es un fichero normal del repositorio. Poner esto a 1 devuelve el
# comportamiento anterior, con esa trampa incluida.
MONITOR_PUBLISH_INDEX = (
    os.getenv("QUINIAI_MONITOR_PUBLISH_INDEX", "0").strip().lower() in {"1", "true", "yes"}
)
MONITOR_GITHUB_TOKEN = os.getenv("QUINIAI_GITHUB_TOKEN", "").strip()
GIT_NONINTERACTIVE_ENV = os.environ.copy()
GIT_NONINTERACTIVE_ENV.update({
    "GIT_TERMINAL_PROMPT": "0",
    "GCM_INTERACTIVE": "Never",
})
TEAM_PROFILE_CACHE_VERSION = "v5"

CACHE_DIR = Path(__file__).with_name("cache")
OUTPUT_DIR = Path(__file__).with_name("output")
LOG_DIR = Path(__file__).with_name("logs")
MONITOR_WEB_DIR = Path(__file__).with_name("docs") / "monitor"
TEAM_PROFILE_CACHE_PATH = CACHE_DIR / "team_profiles.json"
TEAM_NEWS_CACHE_PATH = CACHE_DIR / "team_news_cache.json"
MATCH_NEWS_CACHE_PATH = CACHE_DIR / "match_news_cache.json"
WEATHER_CACHE_PATH = CACHE_DIR / "weather_cache.json"
HISTORY_CACHE_PATH = CACHE_DIR / "history_cache.json"
THESPORTSDB_CACHE_PATH = CACHE_DIR / "thesportsdb_cache.json"
STRUCTURED_DB_PATH = CACHE_DIR / "structured_context_db.json"
EXTERNAL_FEEDS_CACHE_PATH = CACHE_DIR / "external_feeds_cache.json"
OFFICIAL_SITE_CACHE_PATH = CACHE_DIR / "official_site_cache.json"
RFEF_CACHE_PATH = CACHE_DIR / "rfef_cache.json"
GEOCODING_CACHE_PATH = CACHE_DIR / "geocoding_cache.json"
RUN_HISTORY_PATH = CACHE_DIR / "run_history.json"
LAST_SYNC_PATH   = CACHE_DIR / "last_sync.json"
QUINIELA_HISTORY_PATH = CACHE_DIR / "quiniela_jornadas_history.json"
MONITOR_PUBLISH_STATE_PATH = CACHE_DIR / "monitor_publish_state.json"
LEGACY_SNAPSHOT_PATH = (
    Path(__file__).with_name("archive") / "pre_reorg_root_20260422" / "ia_feed_snapshot.json"
)
APP_STATE_DIR = Path(__file__).with_name("Estado")
SNAPSHOT_OUTPUT_PATH = OUTPUT_DIR / "ia_feed_snapshot.json"
STATUS_FILE_PATH = OUTPUT_DIR / "ULTIMO_ESTADO_QUINIAI.txt"
APP_STATUS_FILE_PATH = APP_STATE_DIR / "Estado QuiniAI.txt"
STATUS_JSON_PATH = OUTPUT_DIR / "ULTIMO_ESTADO_QUINIAI.json"
APP_STATUS_JSON_PATH = APP_STATE_DIR / "Estado QuiniAI.json"
STATUS_HTML_PATH = OUTPUT_DIR / "PANEL_QUINIAI.html"
APP_STATUS_HTML_PATH = APP_STATE_DIR / "Panel QuiniAI.html"
MONITOR_STATUS_JSON_PATH = MONITOR_WEB_DIR / "status.json"
MONITOR_INDEX_PATH = MONITOR_WEB_DIR / "index.html"
MONITOR_JORNADAS_HISTORY_PATH = MONITOR_WEB_DIR / "jornadas_history.json"
WORKER_LOG_PATH = LOG_DIR / "worker_events.log"
SUPERVISOR_LOG_PATH = LOG_DIR / "worker_supervisor.log"
WORKER_LOCK_PATH = CACHE_DIR / "snapshot_worker.lock"
MANUAL_REFRESH_FLAG_PATH = CACHE_DIR / "manual_refresh.flag"
# Parada a proposito (DETENER_WORKER.md): el worker sale limpio en su siguiente
# espera y el supervisor (run_worker.ps1) no lo relanza mientras exista.
STOP_FLAG_PATH = CACHE_DIR / "stop_worker.flag"

DEFAULT_HEADERS = {
    "User-Agent": "QuiniAI-Context-Worker/3.0 (+https://github.com/Macapostes/quiniai-data)"
}

MADRID_TZ = ZoneInfo("Europe/Madrid")

HIGH_TRUST_NEWS_DOMAINS = {
    # ES
    "marca.com",
    "as.com",
    "relevo.com",
    "eldesmarque.com",
    "mundodeportivo.com",
    "sport.es",
    "estadiodeportivo.com",
    "superdeporte.es",
    "cope.es",
    "cadenaser.com",
    "lavanguardia.com",
    "abc.es",
    "elconfidencial.com",
    "okdiario.com",
    "estadiohuesca.com",
    "diariodecadiz.es",
    "diariodesevilla.es",
    "diariodejerez.es",
    "laopiniondemalaga.es",
    "informacion.es",
    "heraldo.es",
    # EN/UK
    "bbc.co.uk",
    "theguardian.com",
    "skysports.com",
    "premierleague.com",
    "uefa.com",
    "fifa.com",
}

LOW_TRUST_NEWS_DOMAINS = {
    "youtube.com",
    "youtu.be",
    "tiktok.com",
    "instagram.com",
    "reddit.com",
    "twitter.com",
    "x.com",
    "facebook.com",
    "pinterest.com",
    "telegram.org",
    "whatsapp.com",
}

LEAGUE_COUNTRY_HINTS = {
    "soccer_spain_la_liga": "ES",
    "soccer_spain_segunda_division": "ES",
    "soccer_epl": "GB",
    "soccer_efl_champ": "GB",
    "soccer_norway_eliteserien": "NO",
    "soccer_sweden_allsvenskan": "SE",
    "soccer_sweden_superettan": "SE",
    "soccer_finland_veikkausliiga": "FI",
    # Sin pista de pais, "Atlanta United" o "New York City" se situaban en
    # Inglaterra por el apellido.
    "soccer_belgium_first_div": "BE",
    "soccer_italy_serie_b": "IT",
    "soccer_denmark_superliga": "DK",
    "soccer_usa_mls": "US",
    "soccer_brazil_campeonato": "BR",
    "soccer_league_of_ireland": "IE",
    "soccer_spain_primera_rfef": "ES",
    "soccer_fifa_world_cup": "",
    "soccer_uefa_nations_league": "",
    "soccer_uefa_european_championship": "",
    "soccer_conmebol_copa_america": "",
    "soccer_international_friendlies": "",
}

# Pais de cada liga SOLO para situar a sus equipos en el mapa. No se junta con
# LEAGUE_COUNTRY_HINTS porque aquella filtra tambien las fichas de TheSportsDB,
# y alli los clubes escoceses figuran como "Scotland", no "England".
PAIS_DE_LA_LIGA = {
    **{liga: pais for liga, pais in LEAGUE_COUNTRY_HINTS.items() if pais},
    "soccer_spl": "GB",
    "soccer_scotland_championship": "GB",
    "soccer_spain_copa_del_rey": "ES",
    "sportsdb_5106": "ES",
    "soccer_france_ligue_one": "FR",
    "soccer_italy_serie_a": "IT",
    "soccer_germany_bundesliga": "DE",
    "soccer_netherlands_eredivisie": "NL",
    "soccer_portugal_primeira_liga": "PT",
    "soccer_ukraine_premier_league": "UA",
    "soccer_turkey_super_league": "TR",
}

LEAGUE_KEY_ALIASES = {
    # Algunas fuentes etiquetan Segunda como "LaLiga2".
    "soccer_spain_la_liga2": "soccer_spain_segunda_division",
    "soccer_spain_la_liga_2": "soccer_spain_segunda_division",
    "soccer_spain_segunda": "soccer_spain_segunda_division",
    "sportsdb_4358": "soccer_norway_eliteserien",
    "sportsdb_4347": "soccer_sweden_allsvenskan",
    "sportsdb_4636": "soccer_finland_veikkausliiga",
    "sportsdb_4354": "soccer_ukraine_premier_league",
    "sportsdb_4339": "soccer_turkey_super_league",
    # Ligas de la quiniela que no se piden a The Odds API: llegan con el id de
    # TheSportsDB. Con la clave propia tienen tabla de ESPN, nombre y categoria.
    "sportsdb_4330": "soccer_spl",
    "sportsdb_4395": "soccer_scotland_championship",
    "sportsdb_4338": "soccer_belgium_first_div",
    "sportsdb_4394": "soccer_italy_serie_b",
    "sportsdb_4340": "soccer_denmark_superliga",
    "sportsdb_4346": "soccer_usa_mls",
    "sportsdb_4351": "soccer_brazil_campeonato",
    "sportsdb_4643": "soccer_league_of_ireland",
    "sportsdb_4429": "soccer_fifa_world_cup",
}


def _canonical_league_key(value: object) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    # "5106" y "sportsdb_5106" son la misma liga. Segun por donde entre el
    # partido llega escrita de una forma o de otra, y sin unificarlas cada una
    # se trae su propio historico y lo cachea aparte: el doble de peticiones al
    # proveedor -que es justo lo que dejaba la liga sin datos- y dos copias que
    # pueden estar en distinto estado. Paso con SEVILLA (F) - BARCELONA (F).
    if raw.isdigit():
        raw = f"sportsdb_{raw}"
    return LEAGUE_KEY_ALIASES.get(raw, raw)


LEAGUE_FOOTBALL_DATA_CODES = {
    "soccer_spain_la_liga": "SP1",
    "soccer_spain_segunda_division": "SP2",
    "soccer_epl": "E0",
    "soccer_efl_champ": "E1",
    "soccer_france_ligue_one": "F1",
    "soccer_italy_serie_a": "I1",
    "soccer_germany_bundesliga": "D1",
    "soccer_netherlands_eredivisie": "N1",
    "soccer_portugal_primeira_liga": "P1",
}

LEAGUE_DISPLAY_NAMES = {
    "sportsdb_5106": "Liga F",
    "soccer_spain_la_liga": "LaLiga",
    "soccer_spain_segunda_division": "Segunda Division",
    "soccer_epl": "English Premier League",
    "soccer_efl_champ": "EFL Championship",
    "soccer_france_ligue_one": "Ligue 1",
    "soccer_italy_serie_a": "Serie A",
    "soccer_germany_bundesliga": "Bundesliga",
    "soccer_netherlands_eredivisie": "Eredivisie",
    "soccer_portugal_primeira_liga": "Primeira Liga",
    "soccer_ukraine_premier_league": "Ukrainian Premier League",
    "soccer_turkey_super_league": "Turkish Super Lig",
    "soccer_norway_eliteserien": "Norwegian Eliteserien",
    "soccer_sweden_allsvenskan": "Swedish Allsvenskan",
    "soccer_sweden_superettan": "Swedish Superettan",
    "soccer_finland_veikkausliiga": "Finnish Veikkausliiga",
    "soccer_spl": "Scottish Premiership",
    "soccer_scotland_championship": "Scottish Championship",
    "soccer_belgium_first_div": "Belgian Pro League",
    "soccer_italy_serie_b": "Serie B",
    "soccer_denmark_superliga": "Danish Superliga",
    "soccer_usa_mls": "Major League Soccer",
    "soccer_brazil_campeonato": "Brazilian Serie A",
    "soccer_league_of_ireland": "Irish Premier Division",
    "soccer_spain_primera_rfef": "Primera RFEF",
    "soccer_spain_copa_del_rey": "Copa del Rey",
    "soccer_uefa_champs_league": "UEFA Champions League",
    "soccer_uefa_europa_league": "UEFA Europa League",
    "soccer_uefa_europa_conference_league": "UEFA Conference League",
    "soccer_uefa_womens_champions_league": "UEFA Women's Champions League",
    "soccer_fifa_world_cup": "FIFA World Cup",
    "soccer_fifa_womens_world_cup": "Mundial femenino",
    "soccer_uefa_womens_euro": "Eurocopa femenina",
    "soccer_fifa_womens_olympics": "Juegos Olímpicos femeninos",
    "soccer_uefa_womens_nations_league": "Nations League femenina",
    "soccer_fifa_olympics": "Juegos Olímpicos",
    # El Inglaterra-España del Pleno de la jornada 9 llegaba del feed de cuotas
    # como Nations League y salía rotulado "FIFA World Cup": sin nombre propio
    # para esta clave, se quedaba el del evento que encontraba TheSportsDB, que
    # era otro partido entre las mismas selecciones.
    "soccer_uefa_nations_league": "UEFA Nations League",
    "soccer_uefa_european_championship": "UEFA European Championship",
    "soccer_conmebol_copa_america": "Copa America",
    "soccer_international_friendlies": "International Friendlies",
}


def _league_display_name(league_key: object, fallback: object = "") -> str:
    key = _canonical_league_key(league_key)
    configured = LEAGUE_DISPLAY_NAMES.get(key, "")
    raw_fallback = str(fallback or "").strip()
    if configured:
        return configured
    if raw_fallback and raw_fallback not in {"_No League Soccer", "league_unresolved"} and not raw_fallback.startswith("sportsdb_"):
        return raw_fallback
    if key.startswith("sportsdb_"):
        # Un id interno ("sportsdb_5106") no es un nombre: se colaba tal cual en
        # el resumen de temporada ("1o con 78 pts en sportsdb_5106 25/26").
        return "Liga no resuelta"
    return "Liga no resuelta" if key == "league_unresolved" else (key or "-")

# El camino de vuelta: del codigo que trae cada fila de football-data ("SP2") a
# la clave de la liga, para poder ponerle nombre a un enfrentamiento.
LEAGUE_KEY_POR_CODIGO_FOOTBALL_DATA = {
    codigo: clave for clave, codigo in LEAGUE_FOOTBALL_DATA_CODES.items()
}

LEAGUE_FOOTBALL_DATA_NEW_CODES = {
    "soccer_norway_eliteserien": "NOR",
    "soccer_sweden_allsvenskan": "SWE",
}

LEAGUE_THESPORTSDB_IDS = {
    "soccer_uefa_nations_league": "4490",
    "soccer_spain_la_liga": "4335",
    "soccer_spain_segunda_division": "4400",
    "soccer_epl": "4328",
    "soccer_efl_champ": "4329",
    "soccer_france_ligue_one": "4334",
    "soccer_italy_serie_a": "4332",
    "soccer_germany_bundesliga": "4331",
    "soccer_netherlands_eredivisie": "4337",
    "soccer_portugal_primeira_liga": "4344",
    "soccer_ukraine_premier_league": "4354",
    "soccer_turkey_super_league": "4339",
    "soccer_uefa_champs_league": "4480",
    "soccer_uefa_europa_league": "4481",
    "soccer_uefa_europa_conference_league": "5071",
    "soccer_norway_eliteserien": "4358",
    "soccer_sweden_allsvenskan": "4347",
    "soccer_finland_veikkausliiga": "4636",
    "soccer_spl": "4330",
    "soccer_scotland_championship": "4395",
    "soccer_belgium_first_div": "4338",
    "soccer_italy_serie_b": "4394",
    "soccer_denmark_superliga": "4340",
    "soccer_usa_mls": "4346",
    "soccer_brazil_campeonato": "4351",
    "soccer_league_of_ireland": "4643",
    "sportsdb_4358": "4358",
    "sportsdb_4347": "4347",
    "sportsdb_4334": "4334",
    "sportsdb_4332": "4332",
    "sportsdb_4331": "4331",
    "sportsdb_4480": "4480",
    "sportsdb_4481": "4481",
}

NON_DOMESTIC_LEAGUE_KEYS = {
    "soccer_uefa_champs_league",
    "soccer_uefa_europa_league",
    "soccer_uefa_europa_conference_league",
    "soccer_uefa_european_championship",
    "soccer_fifa_world_cup",
    "soccer_uefa_nations_league",
    "soccer_conmebol_copa_america",
    "soccer_international_friendlies",
    "soccer_uefa_womens_champions_league",
    "soccer_fifa_womens_world_cup",
    "soccer_uefa_womens_euro",
    "soccer_uefa_womens_nations_league",
    "soccer_fifa_olympics",
    "soccer_fifa_womens_olympics",
}

NON_DOMESTIC_SPORTSDB_IDS = {
    "4429",  # FIFA World Cup
    "4490",  # UEFA Nations League
    "4480",  # UEFA Champions League
    "4481",  # UEFA Europa League
    "4482",
    "4516",
    "5071",
    "5368",
}

LEAGUE_PRIORITY = {
    "soccer_spain_la_liga": 0,
    "soccer_spain_segunda_division": 1,
    "soccer_uefa_champs_league": 2,
    "soccer_uefa_europa_league": 3,
    "soccer_uefa_europa_conference_league": 4,
    "soccer_epl": 5,
    "soccer_efl_champ": 6,
    "soccer_norway_eliteserien": 7,
    "soccer_sweden_allsvenskan": 8,
    "soccer_sweden_superettan": 9,
    "soccer_finland_veikkausliiga": 10,
    # Competiciones internacionales (a veces salen en quiniela)
    "soccer_fifa_world_cup": 11,
    "soccer_uefa_european_championship": 12,
    "soccer_conmebol_copa_america": 13,
    "soccer_international_friendlies": 14,
}

LEAGUE_RELEGATION_START = {
    "soccer_spain_la_liga": 18,
    "soccer_epl": 18,
    "soccer_efl_champ": 22,
    "soccer_spain_segunda_division": 19,
    "soccer_norway_eliteserien": 15,
    "sportsdb_4358": 15,
    "soccer_sweden_allsvenskan": 15,
    "sportsdb_4347": 15,
    "soccer_spl": 12,
    "soccer_scotland_championship": 10,
    "soccer_belgium_first_div": 17,
    "soccer_italy_serie_b": 18,
    "soccer_denmark_superliga": 11,
    "soccer_brazil_campeonato": 17,
    "soccer_finland_veikkausliiga": 12,
    "soccer_league_of_ireland": 10,
    "soccer_spain_primera_rfef": 16,
}

LEAGUE_COMPETITIVE_LINES = {
    "soccer_spain_la_liga": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "champions", "label": "Champions", "line_position": 4, "direction": "top"},
        {"key": "europa_league", "label": "Europa League", "line_position": 5, "direction": "top"},
        {"key": "conference", "label": "Conference", "line_position": 6, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 17, "direction": "survival"},
    ],
    "soccer_spain_segunda_division": [
        {"key": "direct_promotion", "label": "ascenso directo", "line_position": 2, "direction": "top"},
        {"key": "playoff", "label": "play-off", "line_position": 6, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 18, "direction": "survival"},
    ],
    "soccer_efl_champ": [
        {"key": "direct_promotion", "label": "ascenso directo", "line_position": 2, "direction": "top"},
        {"key": "playoff", "label": "play-off", "line_position": 6, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 21, "direction": "survival"},
    ],
    # 2026-27: campeon a Champions, 2o y 3o a Conference (la copa da la Europa
    # League); tras 33 jornadas se parte en dos grupos de seis; el 11o juega la
    # promocion y el 12o baja. Con las lineas genericas, un 4o contra un 5o a
    # 9 puntos del descenso salia como "duelo directo por salvacion".
    "soccer_spl": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "europe", "label": "puestos europeos", "line_position": 3, "direction": "top"},
        {"key": "top_six", "label": "top 6", "line_position": 6, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 10, "direction": "survival"},
    ],
    # Puestos de las paginas de cada temporada (2026-27, o 2026 en las ligas de
    # ano natural). La salvacion es el ultimo puesto sin descenso NI promocion.
    # Sube el 1o; del 2o al 4o, play-off; el 9o juega la promocion y baja el 10o.
    "soccer_scotland_championship": [
        {"key": "direct_promotion", "label": "ascenso directo", "line_position": 1, "direction": "top"},
        {"key": "playoff", "label": "play-off", "line_position": 4, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 8, "direction": "survival"},
    ],
    # Desde 2026-27, 18 equipos a ida y vuelta sin play-offs; bajan dos.
    "soccer_belgium_first_div": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "champions", "label": "Champions", "line_position": 2, "direction": "top"},
        {"key": "europe", "label": "puestos europeos", "line_position": 4, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 16, "direction": "survival"},
    ],
    # Play-off hasta el 8o; 16o y 17o juegan el play-out y bajan tres.
    "soccer_italy_serie_b": [
        {"key": "direct_promotion", "label": "ascenso directo", "line_position": 2, "direction": "top"},
        {"key": "playoff", "label": "play-off", "line_position": 8, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 15, "direction": "survival"},
    ],
    # En Suecia y Noruega bajan dos y el 14o juega la promocion: la linea sigue
    # en el 14, la que ya se usaba (el descenso directo empieza en el 15).
    "soccer_sweden_allsvenskan": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "europe", "label": "puestos europeos", "line_position": 3, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 14, "direction": "survival"},
    ],
    "soccer_norway_eliteserien": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "champions", "label": "Champions", "line_position": 2, "direction": "top"},
        {"key": "europe", "label": "puestos europeos", "line_position": 4, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 14, "direction": "survival"},
    ],
    "soccer_denmark_superliga": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "europe", "label": "puestos europeos", "line_position": 3, "direction": "top"},
        {"key": "top_six", "label": "top 6", "line_position": 6, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 10, "direction": "survival"},
    ],
    "soccer_finland_veikkausliiga": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "europe", "label": "puestos europeos", "line_position": 3, "direction": "top"},
        {"key": "top_six", "label": "top 6", "line_position": 6, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 10, "direction": "survival"},
    ],
    "soccer_league_of_ireland": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "europe", "label": "puestos europeos", "line_position": 3, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 8, "direction": "survival"},
    ],
    "soccer_brazil_campeonato": [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {"key": "libertadores", "label": "Libertadores", "line_position": 5, "direction": "top"},
        {"key": "sudamericana", "label": "Sudamericana", "line_position": 13, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 16, "direction": "survival"},
    ],
    # Por conferencia y sin descenso: solo se pelea por entrar en el play-off.
    "soccer_usa_mls": [
        {"key": "playoff", "label": "play-off", "line_position": 8, "direction": "top"},
    ],
    # Por grupo: sube el 1o, play-off del 2o al 5o y bajan cinco.
    "soccer_spain_primera_rfef": [
        {"key": "direct_promotion", "label": "ascenso directo", "line_position": 1, "direction": "top"},
        {"key": "playoff", "label": "play-off", "line_position": 5, "direction": "top"},
        {"key": "survival", "label": "salvacion", "line_position": 15, "direction": "survival"},
    ],
}

LEAGUE_RFEF_PDF_PREFIX = {
    "soccer_spain_la_liga": "1a_division_masculina",
    "soccer_spain_segunda_division": "2a_division_masculina",
}

# Regimen de muestra de la clasificacion.
#
# Una tabla recien arrancada no informa de nada: con 1-2 jornadas disputadas
# todos los equipos estan a 0-3 puntos de cualquier linea competitiva, el
# desempate de _table_snapshot cae en orden alfabetico y cualquier
# "persigue Europa League a 1 pts" es ruido presentado como hecho verificado.
# Hasta que hay muestra suficiente no se emiten ni posiciones ni objetivos.
TABLE_MIN_PLAYED_FOR_POSITIONS = max(
    1, int(os.getenv("QUINIAI_TABLE_MIN_PLAYED_POSITIONS", "4"))
)
TABLE_MIN_PLAYED_FOR_OBJECTIVES = max(
    TABLE_MIN_PLAYED_FOR_POSITIONS,
    int(os.getenv("QUINIAI_TABLE_MIN_PLAYED_OBJECTIVES", "10")),
)
# Con menos de este recorrido de puntos entre el primero y el ultimo la tabla
# no separa a nadie, por muchas jornadas que figuren jugadas.
TABLE_MIN_POINTS_SPREAD = max(0, int(os.getenv("QUINIAI_TABLE_MIN_POINTS_SPREAD", "4")))
# Fraccion minima de equipos de la liga que deben aparecer en la tabla. Cubre
# la jornada partida: si solo han jugado los partidos del viernes, el que gano
# figura lider y el resto ni siquiera esta en la tabla.
TABLE_MIN_TEAM_COVERAGE = 0.85

LEAGUE_EXPECTED_TEAMS = {
    "soccer_spain_la_liga": 20,
    "soccer_spain_segunda_division": 22,
    "soccer_epl": 20,
    "soccer_efl_champ": 24,
    "soccer_spl": 12,
    "soccer_norway_eliteserien": 16,
    "soccer_sweden_allsvenskan": 16,
    "soccer_sweden_superettan": 16,
    "sportsdb_4358": 16,
    "sportsdb_4347": 16,
    "soccer_scotland_championship": 10,
    "soccer_belgium_first_div": 18,
    "soccer_italy_serie_b": 20,
    "soccer_denmark_superliga": 12,
    "soccer_brazil_campeonato": 20,
    "soccer_finland_veikkausliiga": 12,
    "soccer_league_of_ireland": 10,
    # Los de cada conferencia, que es la tabla que cuenta.
    "soccer_usa_mls": 15,
    "soccer_spain_primera_rfef": 20,
    "soccer_uefa_champs_league": 36,
    "soccer_uefa_europa_league": 36,
    "soccer_uefa_europa_conference_league": 36,
    "soccer_uefa_womens_champions_league": 18,
}

# En una fase liga de 6 u 8 jornadas, con tres jugadas el puesto ya es un hecho
# (es la mitad del torneo). Con el minimo general, a mitad de fase la IA leia
# "arranque de temporada". Los objetivos siguen sin emitirse: no llegan a 10.
LEAGUE_MIN_PLAYED_FOR_POSITIONS = {
    "soccer_uefa_champs_league": 3,
    "soccer_uefa_europa_league": 3,
    "soccer_uefa_europa_conference_league": 3,
    "soccer_uefa_womens_champions_league": 3,
}

# Divisiones hermanas, para resolver si un equipo que no estaba en la tabla de
# la temporada pasada llega ascendido o descendido.
LEAGUE_TIER_SIBLINGS = {
    "soccer_spain_la_liga": {"below": "soccer_spain_segunda_division"},
    "soccer_spain_segunda_division": {"above": "soccer_spain_la_liga"},
    "soccer_epl": {"below": "soccer_efl_champ"},
    "soccer_efl_champ": {"above": "soccer_epl"},
}

TEAM_NAME_ALIASES = {
    # football-data abrevia "Ath" tanto para el Athletic como para el Atletico,
    # asi que "Ath Madrid" no se parece a "Atletico" por letras y hay que
    # decirlo a mano. Sin esto, el Atletico no se encuentra en su propia tabla.
    "ath madrid": "Atlético Madrid",
    "atl madrid": "Atlético Madrid",
    # football-data escribe "Espanol" sin la y; es el mismo club y sin esto el
    # candado de identidad lo tomaba por otro.
    "espanol": "Espanyol",
    "rcd espanol": "Espanyol",
    # Los clubes europeos llegan con un nombre distinto en cada fuente, y en el
    # H2H eso es la diferencia entre traer el cruce y no traerlo: el boleto y
    # football-data escriben "PSG" y "Bayern Munich", y el archivo europeo
    # "Paris Saint-Germain FC" y "Bayern München", que no se parecen por letras.
    "psg": "Paris Saint-Germain",
    "paris sg": "Paris Saint-Germain",
    "paris saint germain": "Paris Saint-Germain",
    "bayern munchen": "Bayern Munich",
    "fc bayern munchen": "Bayern Munich",
    # Y el Braga tiene que dejar de ser "un Sporting": sin esto se queda en un
    # solo token generico, encaja con el Sporting CP y el H2H de SPORTING PORT.
    # - GALATASARAY salia lleno de partidos del Braga.
    "sporting braga": "Braga",
    "sporting clube de braga": "Braga",
    "sc braga": "Braga",
    "sp braga": "Braga",
    # El resto de clubes que el archivo europeo llama por su nombre de registro.
    # Todos comprobados contra las 24 temporadas del archivo: son los unicos
    # que, escritos asi, no se reconocian a si mismos entre temporadas.
    "fc internazionale milano": "Inter Milan",
    "internazionale": "Inter Milan",
    # Nombres del boleto en jornadas europeas (J13): sin estos alias INTER-BRUJAS
    # no encontraba el Inter-Club Brugge de Champions y se quedaba con un partido
    # de Segunda RFEF de TheSportsDB.
    "inter": "Inter Milan",
    "brujas": "Club Brugge",
    "club brujas": "Club Brugge",
    "r union sg": "Union Saint-Gilloise",
    "union sg": "Union Saint-Gilloise",
    "royale union sg": "Union Saint-Gilloise",
    "u craiova": "Universitatea Craiova",
    "craiova": "Universitatea Craiova",
    "sport lisboa e benfica": "Benfica",
    "sl benfica": "Benfica",
    "fc red bull salzburg": "RB Salzburg",
    "red bull salzburg": "RB Salzburg",
    "bor monchengladbach": "Borussia Mönchengladbach",
    "m gladbach": "Borussia Mönchengladbach",
    "hamkam": "Hamarkameratene",
    # El filial del Celta se llama Celta Fortuna desde 2023; football-data lo
    # sigue escribiendo "Celta B". Esta clave estaba dos veces en el
    # diccionario y la segunda -"Celta Fortuna"- pisaba a la primera, así que
    # las dos formas acababan en nombres distintos y el equipo no aparecía en
    # la clasificación de Segunda. Ahora las dos van al mismo.
    "celta b": "Celta Fortuna",
    # Selecciones nacionales: la quiniela oficial suele publicarlas en español,
    # mientras que las fuentes de calendario/cuotas llegan en inglés.
    "alemania": "Germany",
    "argentina": "Argentina",
    "australia": "Australia",
    "austria": "Austria",
    "belgica": "Belgium",
    "bélgica": "Belgium",
    "brasil": "Brazil",
    "canada": "Canada",
    "croacia": "Croatia",
    "dinamarca": "Denmark",
    "escocia": "Scotland",
    "eslovaquia": "Slovakia",
    "eslovenia": "Slovenia",
    "espana": "Spain",
    "españa": "Spain",
    "estados unidos": "United States",
    "eeuu": "United States",
    "francia": "France",
    "gales": "Wales",
    "holanda": "Netherlands",
    "inglaterra": "England",
    "irlanda": "Republic of Ireland",
    "irlanda del norte": "Northern Ireland",
    "italia": "Italy",
    "japon": "Japan",
    "japón": "Japan",
    "mexico": "Mexico",
    "méxico": "Mexico",
    "noruega": "Norway",
    "paises bajos": "Netherlands",
    "países bajos": "Netherlands",
    "polonia": "Poland",
    "portugal": "Portugal",
    "republica checa": "Czech Republic",
    "república checa": "Czech Republic",
    "rumania": "Romania",
    "suecia": "Sweden",
    "suiza": "Switzerland",
    "turquia": "Turkey",
    "turquía": "Turkey",
    "ucrania": "Ukraine",
    "uruguay": "Uruguay",
    "bodoglimt": "Bodo Glimt",
    "bodo glimt": "Bodo Glimt",
    "bodo/glimt": "Bodo Glimt",
    "hamkan": "Hamarkameratene",
    "start": "IK Start",
    "kfum": "KFUM Oslo",
    "kfum oslo": "KFUM Oslo",
    "aalesund": "Aalesunds FK",
    "aalesunds": "Aalesunds FK",
    "rosenborg": "Rosenborg BK",
    "fredrikstad fk": "Fredrikstad",
    "vasteras": "Vasteras SK",
    "vasteras sk": "Vasteras SK",
    "orgryte": "Orgryte IS",
    "orgryte is": "Orgryte IS",
    "hacken": "BK Hacken",
    "bk hacken": "BK Hacken",
    "aik": "AIK Fotboll",
    "brann": "SK Brann",
    "brommapojkarna": "IF Brommapojkarna",
    "malmo": "Malmo FF",
    "vps": "Vaasan Palloseura",
    "vps vaasa": "Vaasan Palloseura",
    "fc inter turku": "Inter Turku",
    "athletic de bilbao": "Athletic Bilbao",
    "athletic club": "Athletic Bilbao",
    "athletic bilbao": "Athletic Bilbao",
    "club atletico osasuna": "CA Osasuna",
    "osasuna": "CA Osasuna",
    "real madrid": "Real Madrid",
    "alaves": "Alavés",
    "deportivo alaves": "Alavés",
    "atletico de madrid": "Atlético Madrid",
    "real sociedad": "Real Sociedad",
    "queens park": "Queens Park Rangers",
    "queens park rangers": "Queens Park Rangers",
    "swansea": "Swansea City",
    "southamton": "Southampton",
    "southampton": "Southampton",
    "leicestein": "Leicester City",
    "leicester": "Leicester City",
    "hull": "Hull City",
    "r madrid": "Real Madrid",
    "r sociedad": "Real Sociedad",
    "at madrid": "Atlético Madrid",
    "ath club": "Athletic Bilbao",
    "ath bilbao": "Athletic Bilbao",
    # Abreviaturas y castellano del boleto LAE. Sin esto OPORTO no encuentra
    # a Porto en su liga y MAN.CITY no encuentra a Manchester City.
    "oporto": "Porto",
    "fc porto": "Porto",
    "porto": "Porto",
    "man city": "Manchester City",
    "manchester city": "Manchester City",
    "man utd": "Manchester United",
    "man united": "Manchester United",
    "sporting port": "Sporting CP",
    "sporting cp": "Sporting CP",
    "sporting lisbon": "Sporting CP",
    "b dortmund": "Borussia Dortmund",
    "borussia dortmund": "Borussia Dortmund",
    "b munich": "Bayern Munich",
    "b.munich": "Bayern Munich",
    "bayern munich": "Bayern Munich",
    "bayern de munich": "Bayern Munich",
    "fc bayern": "Bayern Munich",
    "psv": "PSV Eindhoven",
    "psv eindhoven": "PSV Eindhoven",
    "b leverkusen": "Bayer Leverkusen",
    "shakhtar": "Shakhtar Donetsk",
    "shakhtar d": "Shakhtar Donetsk",
    "shakhtar donetsk": "Shakhtar Donetsk",
    "slovan": "Slovan Bratislava",
    "bodo glimt": "Bodo Glimt",
    "racing s": "Racing de Santander",
    "racing santander": "Racing de Santander",
    "real racing club de santander": "Racing de Santander",
    "sporting gijon": "Sporting de Gijon",
    "sporting gijn": "Sporting de Gijon",  # "Gij\ufffdn" de una consola Windows
    # football-data lo abrevia "Sp Gijon". Casaba con "SPORTING" porque "SP"
    # hacia de principio de "Sporting", y por la misma via casaban tambien
    # "ESPAÑA" y "SPORTING PORT.". Mejor decirlo que adivinarlo.
    "sp gijon": "Sporting de Gijon",
    "sporting gijÃ³n": "Sporting de Gijon",
    "sabadell fc": "CE Sabadell",
    "celta fortuna": "Celta Fortuna",
    "cadiz": "Cadiz CF",
    "cadiz cf": "Cadiz CF",
    "r betis": "Real Betis",
    "real betis": "Real Betis",
    "r zaragoza": "Real Zaragoza",
    "r oviedo": "Real Oviedo",
    "oviedo": "Real Oviedo",
    "real oviedo": "Real Oviedo",
    "elche": "Elche CF",
    "elche cf": "Elche CF",
    "dep coruna": "Deportivo La Coruña",
    "dep la coruna": "Deportivo La Coruña",
    "qpr": "Queens Park Rangers",
    "swans": "Swansea City",
    "coventry": "Coventry City",
    "portsmouth": "Portsmouth",
    "mirandes": "Mirandés",
    "castellon": "Castellón",
    "rayo v": "Rayo Vallecano",
    "athletic de bilbao": "Athletic Bilbao",
}

NATIONAL_TEAM_COUNTRY_HINTS = {
    "argentina": "AR",
    "belgium": "BE",
    "england": "GB",
    "japan": "JP",
    "norway": "NO",
    "spain": "ES",
    "sweden": "SE",
    "switzerland": "CH",
}

LEAGUE_EXTERNAL_FEEDS = {
    "soccer_spain_la_liga": [
        {"name": "AS Primera", "url": "https://futbol.as.com/rss/futbol/primera.xml"},
        {"name": "AS Futbol", "url": "https://as.com/rss/futbol/portada.xml"},
        {"name": "Google News La Liga", "url": ""},
    ],
    "soccer_spain_segunda_division": [
        {"name": "AS Segunda", "url": "https://futbol.as.com/rss/futbol/segunda.xml"},
        {"name": "AS Futbol", "url": "https://as.com/rss/futbol/portada.xml"},
        {"name": "Google News Segunda", "url": ""},
    ],
    "soccer_uefa_champs_league": [
        {"name": "AS Champions", "url": "https://as.com/rss/futbol/champions.xml"},
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News Champions", "url": ""},
    ],
    "soccer_uefa_europa_league": [
        {"name": "AS UEFA", "url": "https://as.com/rss/futbol/uefa.xml"},
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News Europa", "url": ""},
    ],
    "soccer_uefa_europa_conference_league": [
        {"name": "AS UEFA", "url": "https://as.com/rss/futbol/uefa.xml"},
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News Conference", "url": ""},
    ],
    "soccer_epl": [
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News Premier League", "url": ""},
    ],
    "soccer_efl_champ": [
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News Championship", "url": ""},
    ],
    "soccer_fifa_world_cup": [
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News World Cup", "url": ""},
    ],
    "soccer_uefa_european_championship": [
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News EURO", "url": ""},
    ],
    "soccer_conmebol_copa_america": [
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News Copa America", "url": ""},
    ],
    "soccer_international_friendlies": [
        {"name": "BBC Football", "url": BBC_FOOTBALL_RSS_URL},
        {"name": "Guardian Football", "url": GUARDIAN_FOOTBALL_RSS_URL},
        {"name": "Google News International friendlies", "url": ""},
    ],
}

LEAGUE_NEWS_SEARCH_TERMS = {
    "soccer_spain_la_liga": "La Liga Spain football",
    "soccer_spain_segunda_division": "Segunda Division Spain football",
    "soccer_uefa_champs_league": "UEFA Champions League football",
    "soccer_uefa_europa_league": "UEFA Europa League football",
    "soccer_uefa_europa_conference_league": "UEFA Conference League football",
    "soccer_epl": "Premier League football",
    "soccer_efl_champ": "EFL Championship football",
    "soccer_fifa_world_cup": "FIFA World Cup football",
    "soccer_uefa_european_championship": "UEFA European Championship football",
    "soccer_conmebol_copa_america": "Copa America football",
    "soccer_international_friendlies": "International friendlies football",
}

COUNTRY_LABELS = {
    "ES": "Spain",
    "GB": "England",
    "NO": "Norway",
    "SE": "Sweden",
    "FI": "Finland",
    "DE": "Germany",
    "IT": "Italy",
    "FR": "France",
    "NL": "The Netherlands",
    "PT": "Portugal",
    "UA": "Ukraine",
    "TR": "Turkey",
    "CZ": "Czech Republic",
    "SK": "Slovakia",
    "AZ": "Azerbaijan",
    "BE": "Belgium",
}

TEAM_COUNTRY_HINTS = {
    "bayern munich": "DE",
    "borussia dortmund": "DE",
    "rb leipzig": "DE",
    "shakhtar donetsk": "UA",
    "porto": "PT",
    "psv eindhoven": "NL",
    "feyenoord": "NL",
    "bodo glimt": "NO",
    "manchester city": "GB",
    "manchester united": "GB",
    "liverpool": "GB",
    "arsenal": "GB",
    "paris saint germain": "FR",
    "lille": "FR",
    "lens": "FR",
    "inter milan": "IT",
    "napoli": "IT",
    "as roma": "IT",
    "como": "IT",
    "galatasaray": "TR",
    "fenerbahce": "TR",
    "slavia praha": "CZ",
    "slovan bratislava": "SK",
    "sabah": "AZ",
    "real madrid": "ES",
    "barcelona": "ES",
    "atletico madrid": "ES",
    "real betis": "ES",
    "villarreal": "ES",
}

# Fichas que no dependen de searchteams. Si el proveedor da 429, estos IDs
# siguen valiendo para eventslast/lookuptable. Sin esto el ciclo se queda
# sin Bayern/Shakhtar aunque la cache los tuviera.
KNOWN_CLUB_PROFILES = {
    "bayern munich": {
        "idTeam": "133664", "idLeague": "4331", "strTeam": "Bayern Munich",
        "strLeague": "German Bundesliga", "strCountry": "Germany", "strSport": "Soccer",
    },
    "borussia dortmund": {
        "idTeam": "133650", "idLeague": "4331", "strTeam": "Borussia Dortmund",
        "strLeague": "German Bundesliga", "strCountry": "Germany", "strSport": "Soccer",
    },
    "rb leipzig": {
        "idTeam": "134695", "idLeague": "4331", "strTeam": "RB Leipzig",
        "strLeague": "German Bundesliga", "strCountry": "Germany", "strSport": "Soccer",
    },
    "shakhtar donetsk": {
        "idTeam": "134126", "idLeague": "4354", "strTeam": "Shakhtar Donetsk",
        "strLeague": "Ukrainian Premier League", "strCountry": "Ukraine", "strSport": "Soccer",
    },
    "psv eindhoven": {
        "idTeam": "133768", "idLeague": "4337", "strTeam": "PSV Eindhoven",
        "strLeague": "Dutch Eredivisie", "strCountry": "The Netherlands", "strSport": "Soccer",
    },
    "feyenoord": {
        "idTeam": "133758", "idLeague": "4337", "strTeam": "Feyenoord",
        "strLeague": "Dutch Eredivisie", "strCountry": "The Netherlands", "strSport": "Soccer",
    },
    "porto": {
        "idTeam": "134114", "idLeague": "4344", "strTeam": "Porto",
        "strLeague": "Portuguese Primeira Liga", "strCountry": "Portugal", "strSport": "Soccer",
    },
    "sporting cp": {
        "idTeam": "135708", "idLeague": "4344", "strTeam": "Sporting CP",
        "strLeague": "Portuguese Primeira Liga", "strCountry": "Portugal", "strSport": "Soccer",
    },
    "bodo glimt": {
        "idTeam": "135497", "idLeague": "4358", "strTeam": "Bodø/Glimt",
        "strLeague": "Norwegian Eliteserien", "strCountry": "Norway", "strSport": "Soccer",
    },
    "manchester city": {
        "idTeam": "133613", "idLeague": "4328", "strTeam": "Manchester City",
        "strLeague": "English Premier League", "strCountry": "England", "strSport": "Soccer",
    },
    "manchester united": {
        "idTeam": "133612", "idLeague": "4328", "strTeam": "Manchester United",
        "strLeague": "English Premier League", "strCountry": "England", "strSport": "Soccer",
    },
    "liverpool": {
        "idTeam": "133602", "idLeague": "4328", "strTeam": "Liverpool",
        "strLeague": "English Premier League", "strCountry": "England", "strSport": "Soccer",
    },
    "arsenal": {
        "idTeam": "133604", "idLeague": "4328", "strTeam": "Arsenal",
        "strLeague": "English Premier League", "strCountry": "England", "strSport": "Soccer",
    },
    "real madrid": {
        "idTeam": "133738", "idLeague": "4335", "strTeam": "Real Madrid",
        "strLeague": "Spanish La Liga", "strCountry": "Spain", "strSport": "Soccer",
    },
    "barcelona": {
        "idTeam": "133739", "idLeague": "4335", "strTeam": "Barcelona",
        "strLeague": "Spanish La Liga", "strCountry": "Spain", "strSport": "Soccer",
    },
    "real betis": {
        "idTeam": "133722", "idLeague": "4335", "strTeam": "Real Betis",
        "strLeague": "Spanish La Liga", "strCountry": "Spain", "strSport": "Soccer",
    },
    "villarreal": {
        "idTeam": "133740", "idLeague": "4335", "strTeam": "Villarreal",
        "strLeague": "Spanish La Liga", "strCountry": "Spain", "strSport": "Soccer",
    },
    "inter milan": {
        "idTeam": "133681", "idLeague": "4332", "strTeam": "Inter Milan",
        "strLeague": "Italian Serie A", "strCountry": "Italy", "strSport": "Soccer",
    },
    "napoli": {
        "idTeam": "133670", "idLeague": "4332", "strTeam": "Napoli",
        "strLeague": "Italian Serie A", "strCountry": "Italy", "strSport": "Soccer",
    },
    "roma": {
        "idTeam": "133682", "idLeague": "4332", "strTeam": "Roma",
        "strLeague": "Italian Serie A", "strCountry": "Italy", "strSport": "Soccer",
    },
    "como": {
        "idTeam": "134243", "idLeague": "4332", "strTeam": "Como",
        "strLeague": "Italian Serie A", "strCountry": "Italy", "strSport": "Soccer",
    },
    "lens": {
        "idTeam": "133822", "idLeague": "4334", "strTeam": "Lens",
        "strLeague": "French Ligue 1", "strCountry": "France", "strSport": "Soccer",
    },
    "galatasaray": {
        "idTeam": "133804", "idLeague": "4339", "strTeam": "Galatasaray",
        "strLeague": "Turkish Super Lig", "strCountry": "Turkey", "strSport": "Soccer",
    },
    "fenerbahce": {
        "idTeam": "133807", "idLeague": "4339", "strTeam": "Fenerbahçe",
        "strLeague": "Turkish Super Lig", "strCountry": "Turkey", "strSport": "Soccer",
    },
    "slovan bratislava": {
        "idTeam": "134090", "idLeague": "4672", "strTeam": "Slovan Bratislava",
        "strLeague": "Slovak First Football League", "strCountry": "Slovakia", "strSport": "Soccer",
    },
    "sabah": {
        "idTeam": "138341", "idLeague": "4693", "strTeam": "Sabah Baku",
        "strLeague": "Azerbaijani Premier League", "strCountry": "Azerbaijan", "strSport": "Soccer",
    },
    "sabah baku": {
        "idTeam": "138341", "idLeague": "4693", "strTeam": "Sabah Baku",
        "strLeague": "Azerbaijani Premier League", "strCountry": "Azerbaijan", "strSport": "Soccer",
    },
}

LOCAL_MEDIA_SOURCE_TOKENS = [
    "marca",
    "as",
    "diario as",
    "relevo",
    "eldesmarque",
    "mundodeportivo",
    "sport",
    "estadio deportivo",
    "estadiodeportivo",
    "superdeporte",
    "tribuna deportiva",
    "plaza deportiva",
    "cope",
    "cadena ser",
    "ser deportivos",
    "abc",
    "la vanguardia",
    "el confidencial",
    "okdiario",
    "diario de sevilla",
    "diario de cadiz",
    "diario de jerez",
    "faro de vigo",
    "ideal",
    "heraldo",
    "informacion",
    "la opinion de malaga",
    "bbc",
    "guardian",
    "coventry live",
    "portsmouth news",
    "hampshire live",
    "wales online",
    "south wales evening post",
    "west london sport",
    "daily echo",
    "la nueva espana",
    "la nueva españa",
    "el comercio",
    "radio marca",
    "cope",
]

TEAM_NEWS_QUERY_HINTS = {
    "valencia": ['"Valencia CF"', '"Valencia Club de Futbol"', '"Valencia" futbol'],
    "mallorca": ['"RCD Mallorca"', '"Mallorca" futbol', '"Mallorca" Laliga'],
    "barcelona": ['"FC Barcelona"', '"Barcelona" futbol'],
    "girona": ['"Girona FC"', '"Girona" futbol'],
    "sevilla": ['"Sevilla FC"', '"Sevilla" futbol'],
    "betis": ['"Real Betis"', '"Betis" futbol'],
    "espanyol": ['"RCD Espanyol"', '"Espanyol" futbol'],
    "levante": ['"Levante UD"', '"Levante" futbol'],
    "oviedo": ['"Real Oviedo"', '"Oviedo" futbol'],
    "zaragoza": ['"Real Zaragoza"', '"Zaragoza" futbol'],
    "coventry city": ['"Coventry City"', '"Coventry City FC"', '"Coventry City" football'],
    "portsmouth": ['"Portsmouth FC"', '"Portsmouth" football', '"Pompey" football'],
    "queens park rangers": ['"Queens Park Rangers"', '"QPR" football'],
    "swansea city": ['"Swansea City"', '"Swans" football'],
    "southampton": ['"Southampton FC"', '"Southampton" football'],
    "bristol city": ['"Bristol City"', '"Bristol City" football'],
    "charlton athletic": ['"Charlton Athletic"', '"Charlton" football'],
    "hull city": ['"Hull City"', '"Hull City" football'],
    "watford": ['"Watford FC"', '"Watford" football'],
    "wrexham": ['"Wrexham AFC"', '"Wrexham" football'],
    "real oviedo": ['"Real Oviedo"', '"Oviedo" futbol'],
    "elche cf": ['"Elche CF"', '"Elche" futbol'],
    "alaves": ['"Deportivo Alaves"', '"Alaves" futbol'],
    "getafe": ['"Getafe CF"', '"Getafe" futbol'],
    "rayo vallecano": ['"Rayo Vallecano"', '"Rayo" futbol'],
    "racing s": ['"Racing de Santander"', '"Real Racing Club" Santander'],
    "racing de santander": ['"Racing de Santander"', '"Real Racing Club" Santander'],
    "real racing club de santander": ['"Racing de Santander"', '"Real Racing Club" Santander'],
    "villarreal": ['"Villarreal CF"', '"Villarreal" futbol'],
    "celta vigo": ['"RC Celta"', '"Celta de Vigo"'],
    "ca osasuna": ['"CA Osasuna"', '"Osasuna" futbol'],
    "andorra cf": ['"FC Andorra" futbol', '"Andorra CF" futbol'],
    "ad ceuta fc": ['"AD Ceuta" futbol', '"Ceuta FC" futbol'],
    "cadiz": ['"Cadiz CF"', '"Cadiz" futbol'],
    "cadiz cf": ['"Cadiz CF"', '"Cadiz" futbol'],
    "celta fortuna": ['"Celta Fortuna"', '"Celta B" futbol'],
    "granada cf": ['"Granada CF"', '"Granada" futbol'],
    "sd eibar": ['"SD Eibar"', '"Eibar" futbol'],
    "tenerife": ['"CD Tenerife"', '"Tenerife" futbol'],
    "burgos cf": ['"Burgos CF"', '"Burgos" futbol'],
    "cordoba": ['"Cordoba CF"', '"Cordoba" futbol'],
    "leganes": ['"CD Leganes"', '"Leganes" futbol'],
    "las palmas": ['"UD Las Palmas"', '"Las Palmas" futbol'],
    "albacete": ['"Albacete Balompie"', '"Albacete" futbol'],
    "sporting gijon": ['"Sporting de Gijon"', '"Real Sporting" Gijon'],
    "sabadell fc": ['"CE Sabadell"', '"Sabadell" futbol'],
    "deportivo la coruna": ['"Deportivo de La Coruna"', '"RC Deportivo"'],
    "real valladolid cf": ['"Real Valladolid"', '"Valladolid" futbol'],
}

TEAM_LOCAL_MEDIA_HINTS = {
    "coventry city": ["coventry live", "bbc sport", "bbc coventry"],
    "portsmouth": ["portsmouth news", "hampshire live", "bbc sport"],
    "queens park rangers": ["west london sport", "bbc sport london", "qpr"],
    "swansea city": ["wales online", "bbc sport wales", "south wales evening post"],
    "southampton": ["daily echo", "hampshire live", "bbc sport"],
    "bristol city": ["bristol live", "bbc sport"],
    "charlton athletic": ["south london press", "bbc sport"],
    "real oviedo": ["la nueva espana", "la nueva españa", "el comercio"],
    "real zaragoza": ["heraldo", "el periodico de aragon"],
    "levante": ["superdeporte", "plaza deportiva"],
    "elche cf": ["informacion", "marca", "as"],
    "cadiz cf": ["diario de cadiz", "canal amarillo", "marca", "as"],
    "malaga": ["la opinion de malaga", "malaga hoy", "diario sur"],
    "granada": ["ideal granada", "granada hoy", "marca", "as"],
    "deportivo la coruna": ["la voz de galicia", "dxt campeon", "marca", "as"],
    "castellon": ["el periodico mediterraneo", "marca", "as"],
    "mirandes": ["el correo", "diario de burgos", "marca", "as"],
}

TEAM_LOCATION_OVERRIDES = {
    "argentina": {"query": "Argentina national football team", "city": "Buenos Aires", "country": "Argentina", "country_code": "AR", "timezone": "America/Argentina/Buenos_Aires", "latitude": -34.6037, "longitude": -58.3816},
    "belgium": {"query": "Belgium national football team", "city": "Brussels", "country": "Belgium", "country_code": "BE", "timezone": "Europe/Brussels", "latitude": 50.8503, "longitude": 4.3517},
    "england": {"query": "England national football team", "city": "London", "country": "United Kingdom", "country_code": "GB", "timezone": "Europe/London", "latitude": 51.5072, "longitude": -0.1276},
    "japan": {"query": "Japan national football team", "city": "Tokyo", "country": "Japan", "country_code": "JP", "timezone": "Asia/Tokyo", "latitude": 35.6762, "longitude": 139.6503},
    "norway": {"query": "Norway national football team", "city": "Oslo", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo", "latitude": 59.9139, "longitude": 10.7522},
    "spain": {"query": "Spain national football team", "city": "Madrid", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 40.4168, "longitude": -3.7038},
    "sweden": {"query": "Sweden national football team", "city": "Stockholm", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm", "latitude": 59.3293, "longitude": 18.0686},
    "switzerland": {"query": "Switzerland national football team", "city": "Bern", "country": "Switzerland", "country_code": "CH", "timezone": "Europe/Zurich", "latitude": 46.948, "longitude": 7.4474},
    "mallorca": {"query": "Palma de Mallorca, Spain", "city": "Palma", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 39.5696, "longitude": 2.6502},
    "valencia": {"query": "Valencia, Spain", "city": "Valencia", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 39.4699, "longitude": -0.3763},
    "girona": {"query": "Girona, Spain", "city": "Girona", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 41.9794, "longitude": 2.8214},
    "real oviedo": {"query": "Oviedo, Asturias, Spain", "city": "Oviedo", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 43.3614, "longitude": -5.8494},
    "real zaragoza": {"query": "Zaragoza, Spain", "city": "Zaragoza", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 41.6488, "longitude": -0.8891},
    "levante": {"query": "Valencia, Spain", "city": "Valencia", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 39.4699, "longitude": -0.3763},
    "elche cf": {"query": "Elche, Alicante, Spain", "city": "Elche", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 38.2699, "longitude": -0.7126},
    "rayo vallecano": {"query": "Vallecas, Madrid, Spain", "city": "Madrid", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 40.3919, "longitude": -3.6588},
    "real sociedad": {"query": "San Sebastian, Gipuzkoa, Spain", "city": "San Sebastian", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 43.3183, "longitude": -1.9812},
    "villarreal": {"query": "Villarreal, Castellon, Spain", "city": "Villarreal", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 39.9383, "longitude": -0.1009},
    "mirandes": {"query": "Miranda de Ebro, Burgos, Spain"},
    "mirandes": {"query": "Miranda de Ebro, Burgos, Spain"},
    "castellon": {"query": "Castellon de la Plana, Spain"},
    "castellón": {"query": "Castellon de la Plana, Spain"},
    "alaves": {"query": "Vitoria-Gasteiz, Spain", "city": "Vitoria-Gasteiz", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 42.8467, "longitude": -2.6716},
    "alavés": {"query": "Vitoria-Gasteiz, Spain", "city": "Vitoria-Gasteiz", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 42.8467, "longitude": -2.6716},
    "espanyol": {"query": "Cornella de Llobregat, Barcelona, Spain", "city": "Cornella de Llobregat", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 41.3475, "longitude": 2.0750},
    # "betis" a secas resolvia a la iglesia de Betis en Pampanga (Filipinas).
    "betis": {"query": "Seville, Andalusia, Spain", "city": "Sevilla", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 37.3564, "longitude": -5.9819},
    "real betis": {"query": "Seville, Andalusia, Spain", "city": "Sevilla", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 37.3564, "longitude": -5.9819},
    "sevilla": {"query": "Seville, Andalusia, Spain", "city": "Sevilla", "country": "Spain", "country_code": "ES", "timezone": "Europe/Madrid", "latitude": 37.3841, "longitude": -5.9705},
    "coventry city": {"query": "Coventry, England"},
    "portsmouth": {"query": "Portsmouth, Hampshire, England"},
    "queens park rangers": {"query": "Shepherds Bush, London, England"},
    "swansea city": {"query": "Swansea, Wales"},
    "stoke city": {"query": "Stoke-on-Trent, England"},
    "southampton": {"query": "Southampton, England"},
    "bristol city": {"query": "Bristol, England"},
    "charlton athletic": {"query": "Charlton, London, England"},
    "hull city": {"query": "Kingston upon Hull, England"},
    "watford": {"query": "Watford, Hertfordshire, England"},
    "wrexham": {"query": "Wrexham, Wales"},
    "oxford united": {"query": "Oxford, England"},
    "sheffield wednesday": {"query": "Sheffield, England"},
    "middlesbrough": {"query": "Middlesbrough, England"},
    "burnley": {"query": "Burnley, Lancashire, England"},
    "derby county": {"query": "Derby, England"},
    "plymouth argyle": {"query": "Plymouth, England"},
    "cardiff city": {"query": "Cardiff, Wales"},
    "birmingham city": {"query": "Birmingham, England"},
    # Nordic clubs frequently arrive abbreviated in LAE/The Odds API. Keeping
    # the home city separate from the display name makes travel and weather
    # deterministic even when a free directory cannot resolve the abbreviation.
    "ik start": {"query": "Kristiansand, Norway", "city": "Kristiansand", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "kfum oslo": {"query": "Oslo, Norway", "city": "Oslo", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "aalesunds fk": {"query": "Alesund, Norway", "city": "Alesund", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "rosenborg bk": {"query": "Trondheim, Norway", "city": "Trondheim", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "fredrikstad": {"query": "Fredrikstad, Norway", "city": "Fredrikstad", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "molde": {"query": "Molde, Norway", "city": "Molde", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "viking fk": {"query": "Stavanger, Norway", "city": "Stavanger", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "sk brann": {"query": "Bergen, Norway", "city": "Bergen", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "kristiansund bk": {"query": "Kristiansund, Norway", "city": "Kristiansund", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "tromso": {"query": "Tromso, Norway", "city": "Tromso", "country": "Norway", "country_code": "NO", "timezone": "Europe/Oslo"},
    "vasteras sk": {"query": "Vasteras, Sweden", "city": "Vasteras", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "orgryte is": {"query": "Gothenburg, Sweden", "city": "Gothenburg", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "kalmar ff": {"query": "Kalmar, Sweden", "city": "Kalmar", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "if brommapojkarna": {"query": "Stockholm, Sweden", "city": "Stockholm", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "bk hacken": {"query": "Gothenburg, Sweden", "city": "Gothenburg", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "aik fotboll": {"query": "Solna, Sweden", "city": "Solna", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "malmo ff": {"query": "Malmo, Sweden", "city": "Malmo", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "hammarby if": {"query": "Stockholm, Sweden", "city": "Stockholm", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "djurgardens if": {"query": "Stockholm, Sweden", "city": "Stockholm", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "mjallby aif": {"query": "Hallevik, Sweden", "city": "Hallevik", "country": "Sweden", "country_code": "SE", "timezone": "Europe/Stockholm"},
    "vaasan palloseura": {"query": "Vaasa, Finland", "city": "Vaasa", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "inter turku": {"query": "Turku, Finland", "city": "Turku", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "tps": {"query": "Turku, Finland", "city": "Turku", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "ifk mariehamn": {"query": "Mariehamn, Finland", "city": "Mariehamn", "country": "Finland", "country_code": "FI", "timezone": "Europe/Mariehamn"},
    "ac oulu": {"query": "Oulu, Finland", "city": "Oulu", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "ilves": {"query": "Tampere, Finland", "city": "Tampere", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "fc lahti": {"query": "Lahti, Finland", "city": "Lahti", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "ff jaro": {"query": "Jakobstad, Finland", "city": "Jakobstad", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "if gnistan": {"query": "Helsinki, Finland", "city": "Helsinki", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
    "kups kuopio": {"query": "Kuopio, Finland", "city": "Kuopio", "country": "Finland", "country_code": "FI", "timezone": "Europe/Helsinki"},
}

# Selecciones UEFA con su nombre del boleto (ver selecciones_uefa.py). Con solo
# ocho selecciones conocidas, LUXEMBURGO se geocodificaba en Honduras y GRECIA
# se resolvia al club de Grecia (Costa Rica). El override lleva force=True:
# para una seleccion manda la tabla, no lo que devuelva el geocodificador.
def _clave_seleccion(nombre: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]+", " ", nombre.lower())).strip()


for _nombre, _codigo, _ciudad, _huso, _lat, _lon, _alias in SELECCIONES_UEFA:
    _clave = _clave_seleccion(_nombre)
    NATIONAL_TEAM_COUNTRY_HINTS.setdefault(_clave, _codigo)
    TEAM_NAME_ALIASES.setdefault(_clave, _nombre)
    for _a in _alias:
        TEAM_NAME_ALIASES.setdefault(_a, _nombre)
    TEAM_LOCATION_OVERRIDES[_clave] = {
        "query": f"{_nombre} national football team",
        "city": _ciudad,
        "country": _nombre if _codigo != "GB" else "United Kingdom",
        "country_code": _codigo,
        "timezone": _huso,
        "latitude": _lat,
        "longitude": _lon,
        "force": True,
    }
# El FC Andorra juega en Segunda; "andorra" a secas NO se toca (ver arriba).
TEAM_NAME_ALIASES.setdefault("andorra fc", "FC Andorra")
TEAM_NAME_ALIASES.setdefault("fc andorra", "FC Andorra")

AMBIGUOUS_GEO_TEAM_TOKENS = {
    "valencia",
    "mallorca",
    "barcelona",
    "girona",
    "sevilla",
    "zaragoza",
    "oviedo",
    "levante",
}

INJURY_KEYWORDS = [
    "injury",
    "injured",
    "lesion",
    "lesionado",
    "baja",
    "out",
    "doubt",
    "duda",
    "suspension",
    "sancion",
    "absence",
    "skade",
    "skadet",
    "skader",
    "skada",
    "skadad",
    "skador",
    "fravaer",
    "frånvaro",
    "karantene",
    "utestengt",
    "avstangd",
    "avstängd",
]
ROTATION_KEYWORDS = [
    "rotation",
    "rotacion",
    "rotación",
    "rotar",
    "rotaciones",
    "rested",
    "rest",
    "descanso",
    "fatigue",
    "fatiga",
    "congestion",
    "fixture",
    "schedule",
    "semifinal",
    "semi-final",
    "champions",
    "europa league",
    "conference league",
    "rotasjon",
    "rotering",
    "hvile",
    "vila",
    "belastning",
]
DISCIPLINE_KEYWORDS = [
    "referee",
    "arbitro",
    "penalty",
    "penalti",
    "red card",
    "tarjeta roja",
    "suspension",
    "sancion",
    "dommer",
    "domare",
    "karantene",
    "utestengt",
    "avstangd",
    "avstängd",
]
PRESS_CONFERENCE_KEYWORDS = [
    "rueda de prensa",
    "press conference",
    "comparecencia",
    "declara",
    "declaraciones",
    "dijo",
    "coach",
    "entrenador",
    "míster",
    "pressekonferanse",
    "presskonferens",
    "trener",
    "tränare",
]
SQUAD_KEYWORDS = [
    "convocatoria",
    "squad",
    "lista",
    "called up",
    "once probable",
    "alineacion",
    "lineup",
    "line-up",
    "tropp",
    "troppen",
    "kamptrupp",
    "trupp",
    "startelva",
    "startelvan",
    "lagoppstilling",
    "laguttagning",
]
# Mercado de fichajes. En jornada 1 es la pregunta relevante: si la plantilla
# esta cerrada o el equipo sigue buscando piezas. La ventana sigue abierta
# varias jornadas, asi que esto tambien informa en jornada 2 y 3.
MARKET_KEYWORDS = [
    "fichaje",
    "fichajes",
    "fichar",
    "refuerzo",
    "refuerzos",
    "traspaso",
    "cesion",
    "cesión",
    "mercado de fichajes",
    "cierre de mercado",
    "ventana de fichajes",
    "signing",
    "signings",
    "transfer",
    "transfer window",
    "loan deal",
    "medical",
    "overgang",
    "overganger",
    "klar for",
    "värvning",
    "nyförvärv",
]
DEPARTURE_KEYWORDS = [
    "salida",
    "salidas",
    "traspasado",
    "traspasada",
    "vendido",
    "vendida",
    "rescinde",
    "rescision",
    "fin de contrato",
    "deja el club",
    "abandona el club",
    "departure",
    "departures",
    "leaves",
    "left the club",
    "sold",
    "loaned out",
]
COACH_CHANGE_KEYWORDS = [
    "nuevo entrenador",
    "nuevo tecnico",
    "nuevo técnico",
    "cambio de entrenador",
    "destituido",
    "destituye",
    "cesado",
    "renueva al entrenador",
    "new coach",
    "new manager",
    "appointed manager",
    "sacked",
]
PRESEASON_KEYWORDS = [
    "pretemporada",
    "pre-season",
    "preseason",
    "amistoso",
    "amistosos",
    "friendly",
    "friendlies",
    "gira de verano",
    "stage de pretemporada",
]
PROMOTION_HISTORY_KEYWORDS = [
    "ascenso",
    "ascendido",
    "ascendida",
    "campeon de segunda",
    "campeón de segunda",
    "playoff de ascenso",
    "promoted",
    "promotion",
    "relegado",
    "relegada",
    "descendido",
    "descendida",
]
MORALE_KEYWORDS = [
    "crisis",
    "vestuario",
    "moral",
    "mal clima",
    "tension",
    "tensión",
    "racha",
    "presion",
    "presión",
    "presión",
    "salvacion",
    "salvación",
    "salvación",
    "descenso",
    "playoff",
    "ascenso",
    "title race",
    "objetivo",
    "nedrykk",
    "nedflytting",
    "nedflyttning",
    "opprykk",
    "uppflyttning",
    "gullkamp",
    "tittelkamp",
    "titelstrid",
]
NOISE_FORMAT_KEYWORDS = [
    "foto",
    "fotos",
    "galeria",
    "galería",
    "imagenes",
    "imágenes",
    "resumen",
    "highlights",
    "resultado",
    "crónica",
    "cronica",
    "uno por uno",
    "player ratings",
    "alineaciones",
    "where to watch",
    "donde ver",
    "horario",
    "canal tv",
    "tv",
    "streaming",
    "live stream",
    "live streaming",
    "watch live",
    "directo",
    "ver en vivo",
    "a que hora",
    "a qué hora",
    "canal",
    "minuto a minuto",
    "live blog",
]
NON_PREDICTIVE_NOISE_KEYWORDS = [
    "fantasy",
    "apuestas",
    "betting",
    "cuotas",
    "odds",
    "pronostico",
    "pronóstico",
    "prediccion",
    "predicción",
    "women",
    "femenino",
    "femenina",
    "basket",
    "basketball",
    "valencia basket",
    "earthquake",
    "terremoto",
    "terremotos",
    "travel",
    "turismo",
]
LOW_INFORMATION_SOURCE_TOKENS = [
    "onefootball",
    "fotmob",
    "futbol24",
    "ysscores",
    "transfermarkt",
    "365scores",
    "besoccer",
    "soccerway",
    "sportmole",
]
HIGH_TRUST_SOURCE_TOKENS = [
    "bbc",
    "guardian",
    "marca",
    "as",
    "relevo",
    "eldesmarque",
    "cope",
    "cadena ser",
    "superdeporte",
    "la vanguardia",
    "abc",
    "el confidencial",
    "okdiario",
    "informacion",
    "diario de cadiz",
    "diario de sevilla",
    "diario de jerez",
    "ideal",
    "coventry live",
    "portsmouth news",
    "hampshire live",
    "wales online",
    "south wales evening post",
    "daily echo",
    "west london sport",
    "la nueva espana",
    "la nueva españa",
    "heraldo",
]
EUROPE_KEYWORDS = [
    "champions league",
    "europa league",
    "conference league",
    "ucl",
    "uefa",
]
WEATHER_KEYWORDS = [
    "weather",
    "rain",
    "wind",
    "storm",
    "snow",
    "clima",
    "lluvia",
    "viento",
    "tormenta",
    "nieve",
]

CACHE_LOCK = threading.Lock()


def _ensure_cache_dir() -> None:
    CACHE_DIR.mkdir(exist_ok=True)
    OUTPUT_DIR.mkdir(exist_ok=True)
    LOG_DIR.mkdir(exist_ok=True)
    APP_STATE_DIR.mkdir(parents=True, exist_ok=True)


def _load_cache(path: Path) -> dict:
    _ensure_cache_dir()
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _load_monitor_jornada_history() -> dict:
    clone = lambda value: json.loads(json.dumps(value, ensure_ascii=False))
    def parse_int(value: object) -> int | None:
        try:
            return int(str(value).strip())
        except Exception:
            return None
    persisted = _load_cache(MONITOR_JORNADAS_HISTORY_PATH) if MONITOR_JORNADAS_HISTORY_PATH.exists() else {}
    if (persisted or {}).get("jornadas"):
        return persisted
    if not MONITOR_STATUS_JSON_PATH.exists():
        return {"updated_at": "", "jornadas": {}}
    legacy_status = _load_cache(MONITOR_STATUS_JSON_PATH) or {}
    jornadas = legacy_status.get("public_jornadas") or legacy_status.get("quiniela_jornadas") or []
    normalized = {}
    for jornada in jornadas:
        jornada_num = parse_int(jornada.get("jornada"))
        if not jornada_num:
            continue
        normalized[str(jornada_num)] = {
            "jornada": jornada_num,
            "label": jornada.get("label") or f"Jornada {jornada_num}",
            "source": jornada.get("source", ""),
            "source_url": jornada.get("source_url", ""),
            "kickoff_from": jornada.get("kickoff_from", ""),
            "kickoff_to": jornada.get("kickoff_to", ""),
            "updated_at": legacy_status.get("snapshot_generated_at") or legacy_status.get("generated_at") or "",
            "matches": clone(jornada.get("matches", [])),
            "unmatched_slots": clone(jornada.get("matches", [])),
        }
    return {
        "updated_at": legacy_status.get("snapshot_generated_at") or legacy_status.get("generated_at") or "",
        "jornadas": normalized,
    }


TEAM_PROFILE_CACHE = _load_cache(TEAM_PROFILE_CACHE_PATH)
TEAM_NEWS_CACHE = _load_cache(TEAM_NEWS_CACHE_PATH)
MATCH_NEWS_CACHE = _load_cache(MATCH_NEWS_CACHE_PATH)
WEATHER_CACHE = _load_cache(WEATHER_CACHE_PATH)
HISTORY_CACHE = _load_cache(HISTORY_CACHE_PATH)
THESPORTSDB_CACHE = _load_cache(THESPORTSDB_CACHE_PATH)
EXTERNAL_FEEDS_CACHE = _load_cache(EXTERNAL_FEEDS_CACHE_PATH)
OFFICIAL_SITE_CACHE = _load_cache(OFFICIAL_SITE_CACHE_PATH)
RFEF_CACHE = _load_cache(RFEF_CACHE_PATH)
GEOCODING_CACHE = _load_cache(GEOCODING_CACHE_PATH)
STRUCTURED_DB = _load_cache(STRUCTURED_DB_PATH) or {
    "teams": {},
    "matches": {},
    "referees": {},
    "meta": {},
}
RUN_HISTORY = _load_cache(RUN_HISTORY_PATH) or {"runs": []}
QUINIELA_HISTORY = _load_cache(QUINIELA_HISTORY_PATH) or {"season": None, "current_jornada": None, "jornadas": {}}
MONITOR_PUBLISH_STATE = _load_cache(MONITOR_PUBLISH_STATE_PATH) or {"files": {}}
MONITOR_GITHUB_API_DISABLED = False
LEGACY_SNAPSHOT = _load_cache(LEGACY_SNAPSHOT_PATH) if LEGACY_SNAPSHOT_PATH.exists() else {}


def _save_cache(path: Path, payload: dict) -> None:
    _ensure_cache_dir()
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _cache_entry_timestamp(entry: object) -> float:
    if not isinstance(entry, dict):
        return 0.0
    fetched_at = _parse_iso_datetime(str(entry.get("fetched_at", "")))
    if not fetched_at:
        return 0.0
    if fetched_at.tzinfo is None:
        fetched_at = fetched_at.replace(tzinfo=timezone.utc)
    return fetched_at.timestamp()


def _prune_ttl_cache(
    cache: dict,
    *,
    max_entries: int = GENERIC_CACHE_MAX_ENTRIES,
    max_age_seconds: int = GENERIC_CACHE_MAX_AGE_SECONDS,
) -> None:
    if not isinstance(cache, dict):
        return
    now_ts = datetime.now(timezone.utc).timestamp()
    for key, entry in list(cache.items()):
        fetched_ts = _cache_entry_timestamp(entry)
        if fetched_ts and max_age_seconds > 0 and now_ts - fetched_ts > max_age_seconds:
            cache.pop(key, None)
    if len(cache) <= max_entries:
        return
    ordered_keys = sorted(cache.keys(), key=lambda item: _cache_entry_timestamp(cache.get(item)))
    for key in ordered_keys[: max(0, len(cache) - max_entries)]:
        cache.pop(key, None)


def _temporadas_que_se_conservan() -> set[str]:
    """Las temporadas vigentes, en TODAS las formas en que se nombran.

    La poda mira el ultimo trozo de la clave, y no todas las claves lo escriben
    igual: las de football-data acaban en el codigo de siempre ("2627"), pero
    las de TheSportsDB acaban en como lo llama el proveedor -el ano de inicio
    ("2026") o la etiqueta completa ("2026-2027")-. Comparando solo contra los
    codigos, esas dos ultimas no coincidian con nada y se borraban enteras en
    cada guardado.

    El efecto era el que trajo de cabeza a la Liga F: el historico no llegaba
    nunca a persistir, cada ciclo lo volvia a pedir desde cero y el proveedor
    respondia 429, asi que el partido se quedaba sin clasificacion ni H2H.
    """
    permitidas = set(_recent_season_codes(H2H_SEASONS_BACK))
    permitidas |= set(_sportsdb_recent_seasons(H2H_SEASONS_BACK))
    for temporada in list(permitidas):
        permitidas |= set(_etiquetas_de_temporada(temporada))
    return permitidas


def _prune_history_cache() -> None:
    allowed_seasons = _temporadas_que_se_conservan()
    for key in list(HISTORY_CACHE.keys()):
        season_code = str(key).rsplit(":", 1)[-1]
        if season_code not in allowed_seasons:
            HISTORY_CACHE.pop(key, None)


def _prune_persistent_caches() -> None:
    news_age_seconds = max(NEWS_CACHE_TTL_SECONDS, MATCH_NEWS_CACHE_TTL_SECONDS, 3 * 24 * 3600)
    _prune_ttl_cache(TEAM_NEWS_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=news_age_seconds)
    _prune_ttl_cache(MATCH_NEWS_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=news_age_seconds)
    _prune_ttl_cache(WEATHER_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=GENERIC_CACHE_MAX_AGE_SECONDS)
    _prune_ttl_cache(THESPORTSDB_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=GENERIC_CACHE_MAX_AGE_SECONDS)
    _prune_ttl_cache(EXTERNAL_FEEDS_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=GENERIC_CACHE_MAX_AGE_SECONDS)
    _prune_ttl_cache(OFFICIAL_SITE_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=GENERIC_CACHE_MAX_AGE_SECONDS)
    _prune_ttl_cache(RFEF_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=GENERIC_CACHE_MAX_AGE_SECONDS)
    _prune_ttl_cache(GEOCODING_CACHE, max_entries=GENERIC_CACHE_MAX_ENTRIES, max_age_seconds=GENERIC_CACHE_MAX_AGE_SECONDS)
    _prune_history_cache()


def _flush_caches() -> None:
    with CACHE_LOCK:
        _prune_persistent_caches()
        _save_cache(TEAM_PROFILE_CACHE_PATH, TEAM_PROFILE_CACHE)
        _save_cache(TEAM_NEWS_CACHE_PATH, TEAM_NEWS_CACHE)
        _save_cache(MATCH_NEWS_CACHE_PATH, MATCH_NEWS_CACHE)
        _save_cache(WEATHER_CACHE_PATH, WEATHER_CACHE)
        _save_cache(HISTORY_CACHE_PATH, HISTORY_CACHE)
        _save_cache(THESPORTSDB_CACHE_PATH, THESPORTSDB_CACHE)
        try:
            _SPORTSDB_CLIENTE.guardar()
        except Exception as exc:
            print(f"[sportsdb] no se pudo guardar la cache HTTP: {exc}")
        _save_cache(EXTERNAL_FEEDS_CACHE_PATH, EXTERNAL_FEEDS_CACHE)
        _save_cache(OFFICIAL_SITE_CACHE_PATH, OFFICIAL_SITE_CACHE)
        _save_cache(RFEF_CACHE_PATH, RFEF_CACHE)
        _save_cache(GEOCODING_CACHE_PATH, GEOCODING_CACHE)
        _save_cache(STRUCTURED_DB_PATH, STRUCTURED_DB)
        _save_cache(RUN_HISTORY_PATH, RUN_HISTORY)
        _save_cache(QUINIELA_HISTORY_PATH, QUINIELA_HISTORY)
        _save_cache(MONITOR_PUBLISH_STATE_PATH, MONITOR_PUBLISH_STATE)


def _build_logger() -> logging.Logger:
    logger = logging.getLogger("quiniai-worker")
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    handler = RotatingFileHandler(
        WORKER_LOG_PATH,
        maxBytes=2_000_000,
        backupCount=4,
        encoding="utf-8",
    )
    handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    )
    logger.addHandler(handler)
    logger.propagate = False
    return logger


LOGGER = _build_logger()
LOCK_FD: int | None = None


def _windows_process_path(pid: int) -> str:
    if os.name != "nt" or pid <= 0:
        return ""
    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    handle = ctypes.windll.kernel32.OpenProcess(  # type: ignore[attr-defined]
        PROCESS_QUERY_LIMITED_INFORMATION,
        False,
        pid,
    )
    if not handle:
        return ""
    try:
        length = ctypes.c_ulong(32768)
        buffer = ctypes.create_unicode_buffer(length.value)
        ok = ctypes.windll.kernel32.QueryFullProcessImageNameW(  # type: ignore[attr-defined]
            handle,
            0,
            buffer,
            ctypes.byref(length),
        )
        if not ok:
            return ""
        return buffer.value
    finally:
        ctypes.windll.kernel32.CloseHandle(handle)  # type: ignore[attr-defined]


def _pid_is_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        handle = ctypes.windll.kernel32.OpenProcess(  # type: ignore[attr-defined]
            PROCESS_QUERY_LIMITED_INFORMATION,
            False,
            pid,
        )
        if not handle:
            return False
        ctypes.windll.kernel32.CloseHandle(handle)  # type: ignore[attr-defined]
        return True
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _worker_lock_is_active(existing: dict) -> bool:
    existing_pid = _safe_int(existing.get("pid"), 0) or 0
    if not existing_pid or not _pid_is_alive(existing_pid):
        return False
    locked_python = str(existing.get("python", "")).strip()
    if os.name == "nt":
        current_pythons = {str(Path(sys.executable).resolve()).lower()}
        base_executable = str(getattr(sys, "_base_executable", "") or "").strip()
        if base_executable:
            current_pythons.add(str(Path(base_executable).resolve()).lower())
        running_python = _windows_process_path(existing_pid).lower()
        if not running_python or running_python not in current_pythons:
            return False
    return bool(locked_python) or existing_pid == os.getpid()


def _release_worker_lock() -> None:
    global LOCK_FD
    if LOCK_FD is not None:
        try:
            os.close(LOCK_FD)
        except OSError:
            pass
        LOCK_FD = None
    try:
        if WORKER_LOCK_PATH.exists():
            lock_payload = json.loads(WORKER_LOCK_PATH.read_text(encoding="utf-8"))
            if _safe_int(lock_payload.get("pid")) == os.getpid():
                WORKER_LOCK_PATH.unlink(missing_ok=True)
    except Exception:
        pass


def _read_worker_lock() -> dict:
    try:
        return json.loads(WORKER_LOCK_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _clear_stale_worker_lock(existing: dict | None = None) -> None:
    existing = existing or _read_worker_lock()
    existing_pid = _safe_int(existing.get("pid"), 0) or 0
    try:
        WORKER_LOCK_PATH.unlink(missing_ok=True)
        LOGGER.warning("worker_lock_stale_removed pid=%s", existing_pid or "-")
    except Exception as exc:
        LOGGER.warning("worker_lock_stale_remove_failed pid=%s error=%s", existing_pid or "-", exc)


def _request_manual_refresh_if_locked() -> bool:
    if not WORKER_LOCK_PATH.exists():
        return False
    existing = _read_worker_lock()
    existing_pid = _safe_int(existing.get("pid"), 0) or 0
    if _worker_lock_is_active(existing):
        _ensure_cache_dir()
        MANUAL_REFRESH_FLAG_PATH.write_text(_now_iso(), encoding="utf-8")
        LOGGER.info("manual_refresh_requested_existing_worker pid=%s", existing_pid)
        print(
            f"[snapshot-worker] worker activo pid={existing_pid}; "
            "refresco manual solicitado para el siguiente ciclo inmediato."
        )
        return True
    _clear_stale_worker_lock(existing)
    return False


def _acquire_worker_lock() -> None:
    global LOCK_FD
    _ensure_cache_dir()
    if LOCK_FD is not None:
        return
    try:
        LOCK_FD = os.open(str(WORKER_LOCK_PATH), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        try:
            existing = json.loads(WORKER_LOCK_PATH.read_text(encoding="utf-8"))
        except Exception:
            existing = {}
        existing_pid = _safe_int(existing.get("pid"), 0) or 0
        if _worker_lock_is_active(existing):
            raise SystemExit(
                f"Otro snapshot_worker.py ya esta en ejecucion (pid={existing_pid})."
            )
        _clear_stale_worker_lock(existing)
        LOCK_FD = os.open(str(WORKER_LOCK_PATH), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    os.write(
        LOCK_FD,
        json.dumps(
            {
                "pid": os.getpid(),
                "python": sys.executable,
                "script": str(Path(__file__).resolve()),
                "started_at": _now_iso(),
                "poll_seconds": POLL_SECONDS,
            },
            ensure_ascii=False,
        ).encode("utf-8"),
    )
    os.fsync(LOCK_FD)
    atexit.register(_release_worker_lock)


def _stop_requested() -> bool:
    """Hay orden de parada a proposito. No se borra: el supervisor tambien la lee."""
    try:
        return STOP_FLAG_PATH.exists()
    except OSError:
        return False


def _consume_manual_refresh_flag() -> bool:
    if not MANUAL_REFRESH_FLAG_PATH.exists():
        return False
    try:
        MANUAL_REFRESH_FLAG_PATH.unlink(missing_ok=True)
    except Exception:
        pass
    return True


def _append_run_history(entry: dict) -> None:
    runs = list((RUN_HISTORY or {}).get("runs", []))
    runs.append(entry)
    RUN_HISTORY["runs"] = runs[-40:]


def _persist_run_history() -> None:
    _save_cache(RUN_HISTORY_PATH, RUN_HISTORY)


def _load_last_sync_ts() -> float:
    """Devuelve timestamp Unix del último envío exitoso, o 0.0 si no hay historial."""
    try:
        data = json.loads(LAST_SYNC_PATH.read_text(encoding="utf-8"))
        return float(data.get("ts", 0.0))
    except Exception:
        return 0.0


def _save_last_sync_ts() -> None:
    """Persiste la hora del último envío exitoso para controlar reinicios frecuentes."""
    LAST_SYNC_PATH.parent.mkdir(parents=True, exist_ok=True)
    LAST_SYNC_PATH.write_text(
        json.dumps({
            "ts":  time.time(),
            "iso": datetime.now(timezone.utc).isoformat(),
        }),
        encoding="utf-8",
    )


def _log_cycle_event(level: str, message: str, **context) -> None:
    payload = {"message": message}
    if context:
        payload.update(context)
    line = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    if level == "error":
        LOGGER.error(line)
    elif level == "warning":
        LOGGER.warning(line)
    else:
        LOGGER.info(line)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_iso_datetime(value: str) -> datetime | None:
    if not value:
        return None
    normalized = value.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        return None


def _parse_match_date(value: str) -> datetime | None:
    if not value:
        return None
    for fmt in ["%d/%m/%Y", "%d/%m/%y", "%Y-%m-%d", "%d/%m/%Y %H:%M", "%d/%m/%y %H:%M"]:
        try:
            return datetime.strptime(value, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def _parse_published_at(value: str) -> datetime | None:
    if not value:
        return None
    normalized = str(value).strip()
    try:
        parsed = email.utils.parsedate_to_datetime(normalized)
    except (TypeError, ValueError, IndexError):
        parsed = _parse_iso_datetime(normalized)
    if not parsed:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _weekday_token_es(date_value: datetime) -> str:
    mapping = {
        0: "lunes",
        1: "martes",
        2: "miercoles",
        3: "jueves",
        4: "viernes",
        5: "sabado",
        6: "domingo",
    }
    return mapping.get(date_value.weekday(), "")


def _season_tag_for(date_value: datetime | None = None) -> str:
    current = date_value or datetime.now(timezone.utc)
    start_year = current.year if current.month >= 7 else current.year - 1
    return f"{start_year}-{(start_year + 1) % 100:02d}"


def _request_json(url: str, params: dict | None = None, timeout: int = 30) -> dict | list:
    if url.startswith(_THESPORTSDB_BASE):
        # TheSportsDB va siempre por el cliente comun: ritmo global, memoria de
        # la pasada, cache en disco, 429 con espera y circuito. El cliente sigue
        # anotando los 429/5xx en _marcar_fallo_sportsdb (una vez por consulta).
        # Si el llamador aparto cupo con _frenar_sportsdb() y la respuesta sale
        # de cache, el cupo se devuelve: solo gastan las peticiones de verdad.
        ticket = getattr(_SPORTSDB_TICKET, "pendiente", False)
        _SPORTSDB_TICKET.pendiente = False
        return _SPORTSDB_CLIENTE.get_json(
            url,
            params=params,
            timeout=timeout,
            sin_red=_devolver_cupo_sportsdb if ticket else None,
        )
    response = requests.get(url, params=params, headers=DEFAULT_HEADERS, timeout=timeout)
    # Se anota aqui, antes de levantar, porque este es el unico punto por el que
    # pasan todas las llamadas al proveedor. Solo cuentan el 429 y los 5xx: un
    # 404 significa que ese equipo no existe, no que la API este caida.
    if url.startswith(_THESPORTSDB_BASE) and (
        response.status_code == 429 or response.status_code >= 500
    ):
        _marcar_fallo_sportsdb()
    response.raise_for_status()
    if not response.encoding or response.encoding.lower() in {"iso-8859-1", "latin-1"}:
        response.encoding = "utf-8"
    return json.loads(response.text)


def _request_text(url: str, params: dict | None = None, timeout: int = 30) -> str:
    response = requests.get(url, params=params, headers=DEFAULT_HEADERS, timeout=timeout)
    response.raise_for_status()
    if not response.encoding:
        response.encoding = "utf-8"
    return response.text


def _format_madrid_datetime(value: object, include_tz: bool = True) -> str:
    text = str(value or "").strip()
    if not text:
        return "-"
    parsed = _parse_iso_datetime(text)
    if not parsed:
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except Exception:
            return text
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    local_dt = parsed.astimezone(MADRID_TZ)
    suffix = " (Madrid)" if include_tz else ""
    return local_dt.strftime("%d/%m/%Y %H:%M:%S") + suffix


def _slugify_team_name(value: object) -> str:
    normalized = _normalize_ascii(str(value or "")).lower()
    normalized = re.sub(r"[^a-z0-9]+", "-", normalized).strip("-")
    return normalized or "team"


def _cache_get(cache: dict, key: str, ttl_seconds: int | None = None):
    with CACHE_LOCK:
        entry = cache.get(key)
    if not entry:
        return None
    if ttl_seconds is None:
        return entry.get("data")
    fetched_at = _parse_iso_datetime(entry.get("fetched_at", ""))
    if not fetched_at:
        return None
    age_seconds = (datetime.now(timezone.utc) - fetched_at).total_seconds()
    if age_seconds > ttl_seconds:
        return None
    return entry.get("data")


def _cache_set(cache: dict, key: str, data) -> None:
    with CACHE_LOCK:
        cache[key] = {"fetched_at": _now_iso(), "data": data}


def _safe_int(value: object, default: int | None = None) -> int | None:
    try:
        text = str(value).strip()
        if not text:
            return default
        return int(float(text))
    except (TypeError, ValueError):
        return default


def _safe_float(value: object, default: float | None = None) -> float | None:
    try:
        text = str(value).strip().replace(",", ".")
        if not text:
            return default
        return float(text)
    except (TypeError, ValueError):
        return default


def _json_clone(value):
    try:
        return json.loads(json.dumps(value, ensure_ascii=False))
    except Exception:
        return value


def _match_key(league: str, home_team: str, away_team: str, kickoff: str) -> str:
    return "|".join(
        [
            league.strip().lower(),
            _normalize_team_name(home_team),
            _normalize_team_name(away_team),
            kickoff.strip(),
        ]
    )


def _extract_person_candidates(text: str) -> list[str]:
    pattern = r"\b[A-ZÁÉÍÓÚÑ][a-záéíóúñ]+(?:\s+[A-ZÁÉÍÓÚÑ][a-záéíóúñ]+){0,2}\b"
    candidates = []
    for candidate in re.findall(pattern, text):
        cleaned = candidate.strip()
        if len(cleaned) < 4:
            continue
        candidates.append(cleaned)
    deduped = []
    for candidate in candidates:
        if candidate not in deduped:
            deduped.append(candidate)
    return deduped


def _news_age_days(value: str) -> float | None:
    published_dt = _parse_published_at(value)
    if not published_dt:
        return None
    return max(0.0, (datetime.now(timezone.utc) - published_dt).total_seconds() / 86400.0)


def _headline_recent_enough(item: dict, max_age_days: int) -> bool:
    published_at = str(item.get("published_at", "")).strip()
    if not published_at:
        return True
    age_days = _news_age_days(published_at)
    if age_days is None:
        return True
    return age_days <= max_age_days


_TITULO_Y_FUENTE = re.compile(r"^(?P<titulo>.+?)\s+[-–—]\s+(?P<fuente>[^-–—]{2,45})$")
# Lo que puede sobrar en el nombre de un club sin dejar de ser el club.
_PALABRAS_QUE_SOBRAN_EN_UNA_FUENTE = {
    "de", "del", "la", "el", "los", "las", "club", "futbol", "balompie",
    "sad", "oficial", "web", "and",
    # Las siglas siguen ahi: _normalize_team_name solo las quita cuando van
    # entre espacios, y al final del nombre no lo estan.
    "cf", "fc", "cd", "sd", "ud", "rcd", "rcde", "sc", "afc", "ca", "cff",
    "cp", "ce", "fs", "ac",
}


def _la_fuente_es_el_club(source: str, team_name: str) -> bool:
    """La noticia la publica el propio club, no un periodico que se llama igual."""
    fuente = set(_normalize_team_name(source).split())
    equipo = set(_normalize_team_name(_canonical_team_name(team_name)).split())
    if not fuente or not equipo or not (fuente & equipo):
        return False
    return not (fuente - equipo - _PALABRAS_QUE_SOBRAN_EN_UNA_FUENTE)


def _titulo_sin_el_periodico(title: str, team_name: str) -> str:
    """Descuenta la cabecera del periodico al medir de quien habla un titular.

    "Javier Aguirre, nuevo entrenador del Valencia CF - Diario de Mallorca"
    se le colgaba al Mallorca, y el informe de pago decia que el Mallorca
    tenia entrenador nuevo: el equipo estaba en la cabecera del periodico, no
    en la noticia. Al reves, la web del club si es senal -"Acuerdo para el
    traspaso de Hugo San - Real Valladolid CF"-, asi que la fuente solo se
    descuenta cuando no es el club.
    """
    marca = _TITULO_Y_FUENTE.match(str(title or "").strip())
    if not marca:
        return title
    if _la_fuente_es_el_club(marca.group("fuente"), team_name):
        return title
    return marca.group("titulo")


def _team_relevance_score(title: str, team_name: str) -> float:
    title = _titulo_sin_el_periodico(title, team_name)
    title_norm = _normalize_team_name(title)
    team_norm = _normalize_team_name(_canonical_team_name(team_name))
    if not title_norm or not team_norm:
        return 0.0
    if _titular_de_otra_categoria(title, team_name):
        return 0.0
    stop_tokens = {
        "a",
        "al",
        "and",
        "club",
        "de",
        "del",
        "el",
        "la",
        "las",
        "los",
        "the",
        "y",
    }
    ambiguous_tokens = {
        "athletic",
        "city",
        "deportivo",
        "racing",
        "real",
        "sporting",
        "united",
    }
    title_tokens = {token for token in title_norm.split() if token not in stop_tokens}
    team_tokens = {token for token in team_norm.split() if token not in stop_tokens}
    if not title_tokens or not team_tokens:
        return 0.0
    overlap_tokens = title_tokens & team_tokens
    if not overlap_tokens:
        return 0.0
    distinctive_team_tokens = team_tokens - ambiguous_tokens
    if distinctive_team_tokens and not (overlap_tokens & distinctive_team_tokens):
        # "Racing", "Sporting" o "Deportivo" sin Santander/Gijon/Coruna es
        # demasiado ambiguo para atribuir una noticia a la plantilla correcta.
        return 0.0
    overlap = len(overlap_tokens)
    return max(overlap / len(team_tokens), _team_similarity_score(title, team_name))


def _match_relevance_score(title: str, home_team: str, away_team: str) -> float:
    home_score = _team_relevance_score(title, home_team)
    away_score = _team_relevance_score(title, away_team)
    if home_score <= 0 or away_score <= 0:
        return 0.0
    return round((home_score + away_score) / 2, 4)


def _dedupe_news_items(items: list[dict]) -> list[dict]:
    deduped = []
    seen = set()
    for item in items:
        key = (
            _normalize_ascii(str(item.get("title", "")).lower()),
            str(item.get("link", "")).strip(),
        )
        if key in seen:
            continue
        seen.add(key)
        deduped.append(item)
    return deduped


def _sort_news_items(items: list[dict]) -> list[dict]:
    def _key(item: dict):
        age_days = _news_age_days(str(item.get("published_at", "")).strip())
        freshness = age_days if age_days is not None else 9999.0
        return (
            -float(item.get("_signal", 0.0) or 0.0),
            -float(item.get("_relevance", 0.0) or 0.0),
            freshness,
            str(item.get("title", "")),
        )

    return sorted(items, key=_key)


def _clean_news_items(items: list[dict], max_age_days: int, limit: int) -> list[dict]:
    filtered = [_enrich_news_item(item) for item in items if _headline_recent_enough(item, max_age_days)]
    ordered = _sort_news_items(_dedupe_news_items(filtered))
    cleaned = []
    for item in ordered[:limit]:
        entry = dict(item)
        entry.pop("_relevance", None)
        entry.pop("_domain", None)
        cleaned.append(entry)
    return cleaned


def _competition_relevance_score(item: dict, league_key: str, league_teams: list[str] | None = None) -> float:
    title = str(item.get("title", "")).strip()
    source = str(item.get("source", "")).strip().lower()
    domain = _safe_url_host(str(item.get("link", "")).strip())
    stop_tokens = {"football", "soccer", "league", "spain"}
    league_terms = [
        token
        for token in _normalize_team_name(LEAGUE_NEWS_SEARCH_TERMS.get(league_key, "")).split()
        if token not in stop_tokens
    ]
    title_norm = _normalize_team_name(title)
    token_bonus = sum(1 for token in league_terms if token and token in title_norm)
    team_bonus = 0.0
    for team_name in league_teams or []:
        team_bonus = max(team_bonus, _team_relevance_score(title, team_name))
    source_bonus = 0.0
    if source in {"uefa.com", "bbc football", "guardian football"} or source.startswith("as "):
        source_bonus = 0.2
    if domain and domain in HIGH_TRUST_NEWS_DOMAINS:
        source_bonus = max(source_bonus, 0.25)
    if domain and domain in LOW_TRUST_NEWS_DOMAINS:
        return 0.0
    base_score = token_bonus + team_bonus
    if base_score <= 0:
        return 0.0
    return round(base_score + source_bonus, 4)


def _is_low_signal_source(source_name: str) -> bool:
    normalized = str(source_name).strip().lower()
    return any(
        token in normalized
        for token in [
            "oddschecker",
            "sofascore",
            "flashscore",
            "bet",
            "apuestas",
            "wincomparator",
            "apwin",
            "sportytrader",
            "futbolfantasy",
            "youtube",
            "tiktok",
            "instagram",
            "reddit",
            "twitter",
            "x.com",
            "pinterest",
            "facebook",
            "telegram",
            "whatsapp",
        ]
    )


def _is_low_information_source(source_name: str) -> bool:
    normalized = _normalize_ascii(str(source_name).strip()).lower()
    return any(token in normalized for token in LOW_INFORMATION_SOURCE_TOKENS)


def _is_high_trust_source(source_name: str) -> bool:
    normalized = _normalize_ascii(str(source_name).strip()).lower()
    return any(token in normalized for token in HIGH_TRUST_SOURCE_TOKENS)


def _looks_like_hard_signal_news(title: str, source: str = "") -> bool:
    haystack = f"{title} {source}"
    lowered = _normalize_ascii(haystack).lower()
    soft_false_positives = [
        "predicted line-up",
        "predicted lineup",
        "probable lineup",
        "highlights",
        "resumen",
        "result",
        "resultado",
    ]
    if any(token in lowered for token in soft_false_positives):
        return False
    hard_tokens = [
        "medical update",
        "parte medico",
        "convocatoria",
        "called up",
        "press conference",
        "rueda de prensa",
        "suspension",
        "sancion",
        "injury",
        "lesion",
        "ruled out",
        "will miss",
        "miss remainder of the season",
        "season-ending",
        "fitness test",
        "aggravated injury",
        "doubt for",
        "duda para",
        "banned",
        "sanctioned",
    ]
    hard_tokens.extend(
        MARKET_KEYWORDS
        + DEPARTURE_KEYWORDS
        + COACH_CHANGE_KEYWORDS
        + PRESEASON_KEYWORDS
        + PROMOTION_HISTORY_KEYWORDS
    )
    return _contains_any(lowered, hard_tokens)


def _is_generic_preview_title(title: str) -> bool:
    lowered = _normalize_ascii(title).lower()
    preview_tokens = [
        "horario y donde ver",
        "horario",
        "where to watch",
        "pronostico",
        "predictions",
        "cuotas",
        "odds",
        "alineaciones probables",
        "probable lineup",
        "previa",
        "preview",
        "en directo",
        "live",
        "como ver",
        "donde ver",
        "canal",
        "tv",
    ]
    important_tokens = [
        "lesion",
        "injury",
        "suspension",
        "sancion",
        "baja",
        "duda",
        "rueda de prensa",
        "coach",
        "entrenador",
        "crisis",
        "problem",
        "moral",
        "banquillo",
        "convocatoria",
        "referee",
        "arbitro",
    ]
    return any(token in lowered for token in preview_tokens) and not any(
        token in lowered for token in important_tokens
    )


def _is_non_match_noise_title(title: str) -> bool:
    lowered = _normalize_ascii(title).lower()
    noise_tokens = [
        "baloncesto",
        "basket",
        "basquet",
        "euroliga",
        "futsal",
        "campus",
        "ciclistas",
        "ciclismo",
        "rutas guiadas",
        "turismo",
        "inmigrantes",
        "consejo de ministros",
        "mediodia cope",
        "fundacion",
        "foundation",
        "museo",
        "patrocin",
    ]
    signal_tokens = [
        "football",
        "futbol",
        "partido",
        "match",
        "lesion",
        "injury",
        "baja",
        "convocatoria",
        "rueda de prensa",
        "arbitro",
        "referee",
        "alineacion",
        "descenso",
    ]
    return any(token in lowered for token in noise_tokens) and not any(
        token in lowered for token in signal_tokens
    )


def _contains_any(text: str, keywords: list[str]) -> bool:
    lowered = _normalize_ascii(text).lower()
    return any(keyword in lowered for keyword in keywords)


def _signal_strength_score(title: str, source: str = "") -> float:
    haystack = f"{title} {source}"
    score = 0.0
    if _contains_any(haystack, INJURY_KEYWORDS):
        score += 3.0
    if _contains_any(haystack, DISCIPLINE_KEYWORDS):
        score += 2.5
    if _contains_any(haystack, ROTATION_KEYWORDS):
        score += 2.0
    if _contains_any(haystack, PRESS_CONFERENCE_KEYWORDS):
        score += 1.7
    if _contains_any(haystack, SQUAD_KEYWORDS):
        score += 1.7
    if _contains_any(haystack, MORALE_KEYWORDS):
        score += 1.8
    if _contains_any(haystack, MARKET_KEYWORDS + DEPARTURE_KEYWORDS):
        score += 2.5
    if _contains_any(haystack, COACH_CHANGE_KEYWORDS):
        score += 2.7
    if _contains_any(haystack, PRESEASON_KEYWORDS):
        score += 1.3
    if _contains_any(haystack, PROMOTION_HISTORY_KEYWORDS):
        score += 1.7
    return round(score, 2)


_MARCADOR_RE = re.compile(r"(?<![\d/:.-])\d{1,2}\s?-\s?\d{1,2}(?![\d/:.-])")
_CRONICA_TOKENS = ("tras el", "tras la victoria", "tras la derrota", "tras el empate", "cronica", "reaccion",
                   "resumen", "goles del", "victoria ante", "derrota ante", "post-match", "player ratings")


def _es_cronica_de_partido(title: str) -> bool:
    """Cronica o reaccion a un partido ya jugado (marcador en el titular)."""
    t = _normalize_ascii(str(title or "")).lower()
    return bool(_MARCADOR_RE.search(t)) and any(tok in t for tok in _CRONICA_TOKENS) or bool(
        _MARCADOR_RE.search(t) and re.search(r"\b(tras|after|despues de)\b", t)
    )


def _otro_club_es_el_sujeto(title: str, team_name: str) -> str:
    """Nombre del club del que realmente habla el titular si no es el nuestro.

    J19: "Asi llega el Espanyol a La Ceramica: nuevo entrenador, dos bajas..."
    entraba como baja del Villarreal. El sujeto es el primer club que se nombra.
    """
    cuerpo = re.split(r"\s[-|–]\s", str(title or ""))[0]
    texto = f" {_normalize_team_name(cuerpo)} "
    propio = _normalize_team_name(_canonical_team_name(team_name) or team_name)
    propios = {propio, _normalize_team_name(team_name)}
    propios |= {k for k, v in TEAM_NAME_ALIASES.items() if _normalize_team_name(v) == propio}
    def primera(nombres):
        pos = [texto.find(f" {n} ") for n in nombres if n and len(n) >= 4 and f" {n} " in texto]
        return min(pos) if pos else -1
    pos_propio = primera(propios)
    if pos_propio < 0:
        return ""
    mejor, pos_mejor = "", pos_propio
    candidatos = [(a, a) for a in _CLUBES_CONOCIDOS] + list(TEAM_NAME_ALIASES.items())
    for alias, canon in candidatos:
        alias = _normalize_team_name(alias)
        if not alias or len(alias) < 5 or alias in propios:
            continue
        if _normalize_team_name(_canonical_team_name(canon) or canon) == propio or _es_seleccion(canon):
            continue
        if any(alias in p or p in alias for p in propios if p):
            continue
        i = texto.find(f" {alias} ")
        if 0 <= i < pos_mejor:
            mejor, pos_mejor = canon, i
    if mejor:
        # Solo si NUESTRO equipo sale como rival del sujeto ("... contra el
        # Villarreal"). Si sale como dueno de la noticia -"el centrocampista del
        # Almeria", "acuerdan el traspaso", "para fichar por el Levante"- la
        # noticia tambien es suya (J20: 13 de 183 titulares caian asi).
        previo = texto[max(0, pos_propio - 40):pos_propio]
        if not re.search(r"\b(contra|ante|frente|visita|visitar|recibe|recibir|vs|rival|enfrenta|enfrentarse|duelo)\b(\s+\w+){0,2}\s*$", previo):
            return ""
    if mejor:
        # "Getafe - Villarreal: bajas..." es la previa del partido de los dos,
        # no una noticia del otro club.
        crudo = _normalize_ascii(cuerpo).lower()
        if re.search(r"[a-z.]\s*(?:-|–|vs\.?|v\.?|contra|frente al?)\s*[a-z.]", crudo) and re.search(
            r"(?:-|–|\bvs\.?|\bv\.?)\s*(?:el\s+|la\s+)?" + re.escape(sorted(propios, key=len)[-1].split()[0]), crudo
        ):
            return ""
    return mejor


def _season_transition_category(title: str, source: str = "") -> str:
    """Clasifica hechos que sustituyen a la tabla al inicio de temporada."""
    haystack = f"{title} {source}"
    normalized = _normalize_ascii(haystack).lower()
    if "plantilla" in normalized and any(
        token in normalized for token in ["fichaje", "bajas", "figuras", "claves"]
    ):
        return "squad"
    if _contains_injury_signal(title) or _contains_any(haystack, DISCIPLINE_KEYWORDS):
        return "availability"
    # El mercado se lee del TITULAR, no de la fuente: "La reaccion de Hansi
    # Flick tras el 3-0 al Aston Villa - Fichajes.com" salia como posible alta
    # del Aston Villa por el nombre de la web. Y una cronica (marcador "3-0")
    # no es mercado.
    cronica = _es_cronica_de_partido(title)
    if not cronica and _contains_any(title, DEPARTURE_KEYWORDS):
        return "departure"
    if _contains_any(haystack, COACH_CHANGE_KEYWORDS):
        return "coach"
    if not cronica and _contains_any(title, MARKET_KEYWORDS):
        return "signing"
    if _contains_any(haystack, PRESEASON_KEYWORDS):
        return "preseason"
    if _contains_any(haystack, PROMOTION_HISTORY_KEYWORDS):
        return "promotion_history"
    if _contains_any(haystack, SQUAD_KEYWORDS):
        return "squad"
    if _contains_any(haystack, MORALE_KEYWORDS):
        return "morale"
    return ""


def _season_transition_fact_status(title: str, source: str = "") -> str:
    normalized = _normalize_ascii(f"{title} {source}").lower()
    rumor_tokens = [
        "quiere fichar",
        "quiere el fichaje",
        "interes por",
        "interesa al",
        "interesa en",
        "muestra interes",
        "esta interesado",
        "podria fichar",
        "podria salir",
        "alternativa al fichaje",
        "cerca de fichar",
        "negocia",
        "pretende",
        "opcion para",
        "objetivo de",
        "rumor",
        "would like to sign",
        "linked with",
        "could join",
        "in talks",
    ]
    confirmed_tokens = [
        "confirma",
        "confirmado",
        "anuncia",
        "oficial",
        "firma por",
        "ya es del",
        "ya es nuevo jugador",
        "presenta a",
        "completa el fichaje",
        "acuerdo por",
        "signs for",
        "has signed",
        "joins",
        "completed the signing",
    ]
    if any(token in normalized for token in rumor_tokens):
        return "rumour"
    if any(token in normalized for token in confirmed_tokens):
        return "confirmed"
    return "reported"


def _is_opponent_only_transition_title(title: str, team_name: str) -> bool:
    """Detecta cuando el club solo aparece como rival, no como protagonista."""
    title_norm = _normalize_team_name(title)
    team_norm = _normalize_team_name(_canonical_team_name(team_name))
    if not title_norm or not team_norm:
        return False
    opponent_phrases = (
        f"rival del {team_norm}",
        f"rival de {team_norm}",
        f"rival para el {team_norm}",
        f"antes de medirse al {team_norm}",
        f"antes de medirse con el {team_norm}",
        f"antes de enfrentarse al {team_norm}",
        f"antes de visitar al {team_norm}",
    )
    return any(phrase in title_norm for phrase in opponent_phrases)


def _motivo_mercado_dudoso(title: str, category: str, team_name: str, ahora: datetime | None = None) -> str:
    """filtros_feed.motivo_mercado_dudoso con el año en curso."""
    anio = (ahora or datetime.now(timezone.utc)).year
    return filtros_feed.motivo_mercado_dudoso(
        title, category, _canonical_team_name(team_name) or team_name, anio
    )


def _rehacer_resumen_de_transicion(lado: dict) -> None:
    """El "summary" de un lado de season_transition con las listas de ahora.

    Mismo texto que _build_team_season_transition; si se quita un titular, el
    "5 posibles altas u operaciones" de antes ya no cuadra.
    """
    facts = []
    previo = str((lado.get("previous_season") or {}).get("summary") or "").strip()
    if previo:
        facts.append(f"temporada anterior: {previo}")
    for cubo, texto in (
        ("signings", "altas/refuerzos confirmados"),
        ("transfer_reports", "posibles altas u operaciones"),
        ("departures", "salidas confirmadas"),
        ("departure_reports", "posibles salidas"),
        ("coach_changes", "cambios de entrenador"),
        ("availability", "bajas/disponibilidad"),
        ("preseason", "señales de pretemporada"),
        ("promotion_history", "señales de ascenso/descenso"),
        ("squad_news", "noticias de plantilla"),
        ("morale", "señales de vestuario"),
    ):
        n = len(lado.get(cubo) or [])
        if n:
            facts.append(f"{n} {texto}")
    lado["summary"] = "; ".join(facts) if facts else (
        "sin hechos recientes verificados en las fuentes consultadas; "
        "esto no significa que la plantilla no haya cambiado"
    )


# Cubo de season_transition -> categoria que se supone que lleva.
_CUBOS_DE_MERCADO = {
    "signings": "signing",
    "transfer_reports": "signing",
    "departures": "departure",
    "departure_reports": "departure",
}


def _quitar_mercado_dudoso(match: dict, ahora: datetime | None = None) -> int:
    """Quita de un partido guardado las altas/salidas que no se sostienen.

    J11: "PP reclama un refuerzo de Guardia Civil en el Almanzora de Almeria"
    como posible alta del Almeria, la salida de Aguirre del Mallorca en 2024
    como posible salida de hoy y "Suso ... se va del Cadiz" como fichaje
    confirmado. No se reclasifican: se quitan.
    """
    transicion = ((match.get("competition_context") or {}).get("season_transition") or {})
    quitados = 0
    for side, lado_nombre in (("home", "local"), ("away", "visitante")):
        lado = transicion.get(side)
        equipo = _nombre_para_el_proveedor(match, lado_nombre) or str(match.get(lado_nombre) or "")
        if isinstance(lado, dict) and equipo:
            malos: set[str] = set()
            for cubo, categoria in _CUBOS_DE_MERCADO.items():
                items = lado.get(cubo)
                if not isinstance(items, list):
                    continue
                buenos = []
                for item in items:
                    titulo = str((item or {}).get("title") or "") if isinstance(item, dict) else ""
                    motivo = _motivo_mercado_dudoso(titulo, categoria, equipo, ahora) if titulo else ""
                    if motivo:
                        malos.add(titulo)
                        print(f"[mercado] {equipo}: fuera de {cubo} ({motivo}): {titulo[:90]}")
                    else:
                        buenos.append(item)
                if len(buenos) != len(items):
                    quitados += len(items) - len(buenos)
                    lado[cubo] = buenos
            if malos and "summary" in lado:
                _rehacer_resumen_de_transicion(lado)
            if isinstance(lado.get("all_evidence"), list):
                evidencia = [
                    item
                    for item in lado["all_evidence"]
                    if not (
                        isinstance(item, dict)
                        and (
                            str(item.get("title") or "") in malos
                            or _motivo_mercado_dudoso(
                                str(item.get("title") or ""), str(item.get("category") or ""), equipo, ahora
                            )
                        )
                    )
                ]
                if len(evidencia) != len(lado["all_evidence"]):
                    lado["all_evidence"] = evidencia
                    lado["evidence_count"] = len(evidencia)
        contexto = match.get(f"{side}_team_context") or {}
        noticias = contexto.get("season_transition_news") if isinstance(contexto, dict) else None
        if equipo and isinstance(noticias, dict) and isinstance(noticias.get("items"), list):
            noticias["items"] = [
                item
                for item in noticias["items"]
                if not (
                    isinstance(item, dict)
                    and _motivo_mercado_dudoso(
                        str(item.get("title") or ""), str(item.get("category") or ""), equipo, ahora
                    )
                )
            ]
    if quitados:
        _rehacer_briefing_de_plantillas(match)
    return quitados


def _passes_season_transition_quality(item: dict, team_name: str) -> bool:
    title = str(item.get("title", "")).strip()
    source = str(item.get("source", "")).strip()
    domain = _safe_url_host(str(item.get("link", "")).strip())
    if not title or not _season_transition_category(title, source):
        return False
    normalized_title = _normalize_ascii(title).lower()
    if filtros_feed.motivo_titular_ajeno(title, source, team_name):
        return False
    if _es_seleccion(team_name) and not filtros_feed.noticia_valida_para_seleccion(
        title, _season_transition_category(title, source)
    ):
        # Una seleccion no ficha: "Barcelona confirms signing of Spain captain
        # Rodri" es mercado de clubes, no noticia de Espana.
        return False
    if _is_opponent_only_transition_title(title, team_name):
        return False
    if _otro_club_es_el_sujeto(title, team_name):
        return False
    if _motivo_mercado_dudoso(title, _season_transition_category(title, source), team_name):
        return False
    if title.count("#") >= 2:
        return False
    if re.search(r"^(directo|en directo)(\s|\||:)", normalized_title):
        return False
    if _is_low_signal_source(source) or (domain and domain in LOW_TRUST_NEWS_DOMAINS):
        return False
    if _is_generic_preview_title(title) or _is_non_match_noise_title(title) or _contains_any(
        f"{title} {source}", NON_PREDICTIVE_NOISE_KEYWORDS
    ):
        return False
    if _requires_football_context(team_name) and not _has_football_context(title, source):
        return False
    if _team_relevance_score(title, team_name) <= 0:
        return False
    # Directorios y agregadores solo se aceptan cuando el titular contiene un
    # hecho fuerte (alta, salida, baja, entrenador, ascenso o pretemporada).
    if _is_low_information_source(source) and not _looks_like_hard_signal_news(title, source):
        return False
    return _is_high_trust_source(source) or _looks_like_hard_signal_news(title, source)


def _annotate_season_transition_item(item: dict) -> dict:
    enriched = dict(item)
    source = str(enriched.get("source", "")).strip()
    enriched["category"] = _season_transition_category(
        str(enriched.get("title", "")), source
    )
    enriched["fact_status"] = _season_transition_fact_status(
        str(enriched.get("title", "")), source
    )
    enriched["evidence_quality"] = (
        "high" if source.lower() == "web oficial" or _is_high_trust_source(source) else "medium"
    )
    return enriched


# En un titular hay que buscar la marca femenina por palabras completas. Con
# trozos de texto, "liga f" aparece dentro de "liga francesa" y de "LaLiga
# Fantasy", y un titular masculino cualquiera acababa contando como femenino.
_MARCAS_FEMENINAS_TITULAR = re.compile(
    r"\b(?:femenin[ao]s?|femenil(?:es)?|femeni|femin[ei]n[ao]s?|women'?s?|wsl|nwsl|frauen)\b"
    r"|\bliga\s+f\b",
    re.IGNORECASE,
)


def _titular_femenino(title: str) -> bool:
    return bool(_MARCAS_FEMENINAS_TITULAR.search(_normalize_ascii(str(title or ""))))


def _titular_de_otra_categoria(title: str, team_name: str) -> bool:
    """True si el titular habla del otro equipo del club.

    Al VALENCIA (F) - TENERIFE (F) de la jornada 9 le llegaron dieciséis
    titulares sobre Javier Aguirre como nuevo entrenador del Valencia, que es
    el masculino. Las noticias se buscan por nombre de equipo y al partido
    femenino le llegaba "Valencia" a secas, así que la búsqueda traía al
    primer equipo y nada lo filtraba después.

    La regla es estricta a propósito: para un equipo femenino solo vale el
    titular que se identifique como femenino. Se pierde alguna noticia buena
    —"la capitana del Valencia se lesiona" no lleva marca—, pero un fichaje
    del masculino colado en un informe de pago se ve a la legua y tira abajo
    todo lo demás.
    """
    pedido_femenino = _categoria_por_nombre(team_name) == "female"
    if pedido_femenino != _titular_femenino(title):
        return True
    # Sin marca en el titular: "Lesion Kika Nazareth: comunicado medico del
    # Barcelona" (J19) colgaba del Barcelona masculino. Si nombra a una
    # jugadora de la plantilla de Liga F del club, es del femenino.
    if not pedido_femenino and _titular_nombra_jugadora_del_club(title, team_name):
        return True
    return False


_JUGADORAS_LIGA_F: dict | None = None


def _jugadoras_liga_f() -> dict:
    """Plantillas de Liga F ya cargadas (sin red: las carga el ciclo)."""
    return _JUGADORAS_LIGA_F or {}


def _cargar_jugadoras_liga_f() -> dict:
    """{club normalizado: {nombre completo normalizado}} de las plantillas de Liga F (ESPN)."""
    global _JUGADORAS_LIGA_F
    if _JUGADORAS_LIGA_F:
        return _JUGADORAS_LIGA_F
    _JUGADORAS_LIGA_F = {}
    clave = "espn:jugadoras-liga-f:v1"
    try:
        cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, 24 * 3600)
    except Exception:
        cached = None
    if isinstance(cached, dict) and cached:
        _JUGADORAS_LIGA_F = {k: set(v) for k, v in cached.items()}
        return _JUGADORAS_LIGA_F
    base = "https://site.api.espn.com/apis/site/v2/sports/soccer/esp.w.1/teams"
    try:
        data = _request_json(base, timeout=15)
        equipos = [t.get("team") or {} for t in ((data.get("sports") or [{}])[0].get("leagues") or [{}])[0].get("teams") or []]
        resultado: dict[str, set] = {}
        for equipo in equipos:
            tid, nombre = str(equipo.get("id") or ""), str(equipo.get("displayName") or "")
            if not tid or not nombre:
                continue
            plantilla = _request_json(f"{base}/{tid}/roster", timeout=15)
            nombres = {
                _normalize_team_name(a.get("displayName") or "")
                for a in (plantilla.get("athletes") or [])
                if isinstance(a, dict)
            }
            resultado[_normalize_team_name(nombre)] = {n for n in nombres if " " in n}
        _JUGADORAS_LIGA_F = resultado
        _cache_set(EXTERNAL_FEEDS_CACHE, clave, {k: sorted(v) for k, v in resultado.items()})
    except Exception as exc:
        print(f"[categoria] plantillas Liga F no disponibles: {exc}")
    return _JUGADORAS_LIGA_F


def _titular_nombra_jugadora_del_club(title: str, team_name: str) -> bool:
    plantillas = _jugadoras_liga_f()
    if not plantillas or not title:
        return False
    club = _normalize_team_name(_canonical_team_name(team_name) or team_name)
    jugadoras: set = set()
    for nombre_club, nombres in plantillas.items():
        if nombre_club == club or _team_similarity_score(nombre_club, club) >= 0.8:
            jugadoras |= set(nombres)
    return _ce.titular_nombra_jugadora(title, jugadoras, _normalize_team_name)


def _lo_guardado_sigue_pasando_el_filtro(payload: dict, team_name: str) -> bool:
    """Las noticias guardadas se eligieron con el filtro de aquel dia.

    El 23/09 por la noche la marca de categoria estaba rota -un caracter de
    control donde debia ir un limite de palabra- y no reconocia "Femeni" ni
    "Liga F". Con la expresion ya arreglada, la cache seguia devolviendo lo
    que se habia elegido sin ella: noticias femeninas colgando de equipos
    masculinos que la auditoria rechazaba, ciclo tras ciclo, sin volver a
    buscar nunca. Antes de reutilizar lo guardado se comprueba con el filtro
    de hoy; si algo ya no vale, se busca de nuevo.
    """
    for item in (payload or {}).get("items") or []:
        if _titular_de_otra_categoria(str(item.get("title", "")), team_name):
            return False
    return True


def _team_query_terms(team_name: str) -> str:
    if _categoria_por_nombre(team_name) == "female":
        # Buscar "Valencia" devuelve al masculino. El club, en femenino, y con
        # las tres formas que usa la prensa.
        club = (
            _sin_marca_femenina(_canonical_team_name(team_name))
            or _sin_marca_femenina(team_name)
            or team_name
        ).strip()
        # El boleto escribe en mayúsculas y los buscadores responden peor:
        # "VALENCIA femenino" no es lo mismo que "Valencia femenino".
        if club.isupper():
            club = club.title()
        return f'"{club} femenino" OR "{club} femenina" OR "{club} Liga F"'
    normalized = _normalize_team_name(team_name)
    hints = TEAM_NEWS_QUERY_HINTS.get(normalized) or TEAM_NEWS_QUERY_HINTS.get(normalized.split()[0] if normalized else "")
    if hints:
        # Sin parentesis, "A OR B lesion" buscaba "A" a secas o "B lesion".
        return "(" + " OR ".join(hints) + ")"
    return f'"{team_name}"'


def _requires_football_context(team_name: str) -> bool:
    normalized = _normalize_team_name(team_name)
    return normalized in AMBIGUOUS_GEO_TEAM_TOKENS


def _has_football_context(title: str, source: str = "") -> bool:
    haystack = f"{title} {source}"
    football_tokens = [
        "football",
        "futbol",
        "fútbol",
        "laliga",
        "segunda",
        "championship",
        "liga",
        "partido",
        "match",
        "cf",
        "fc",
        "club",
        "entrenador",
        "rueda de prensa",
        "convocatoria",
    ]
    return _contains_any(haystack, football_tokens) or _signal_strength_score(title, source) > 0


def _is_low_value_result_story(title: str) -> bool:
    lowered = _normalize_ascii(title).lower()
    result_tokens = [
        "empate",
        "victoria",
        "derrota",
        "goles",
        "resumen",
        "resultado",
        "cronica",
        "crónica",
        "uno por uno",
        "player ratings",
        "al descanso",
        "final del partido",
        "1-0",
        "1-1",
        "2-0",
        "0-0",
    ]
    return any(token in lowered for token in result_tokens) and _signal_strength_score(title, "") < 2.5


def _passes_team_news_quality(item: dict, team_name: str, require_signal: bool = False) -> bool:
    title = str(item.get("title", "")).strip()
    source = str(item.get("source", "")).strip()
    domain = _safe_url_host(str(item.get("link", "")).strip())
    if not title:
        return False
    if filtros_feed.motivo_titular_ajeno(title, source, team_name):
        return False
    if _titular_de_otra_categoria(title, team_name):
        return False
    if _is_low_signal_source(source):
        return False
    if domain and domain in LOW_TRUST_NEWS_DOMAINS:
        return False
    if _is_generic_preview_title(title) or _is_non_match_noise_title(title):
        return False
    if _contains_any(f"{title} {source}", NON_PREDICTIVE_NOISE_KEYWORDS):
        return False
    if _contains_any(title, NOISE_FORMAT_KEYWORDS) and _signal_strength_score(title, source) < 2.5:
        return False
    if _is_low_information_source(source) and not _looks_like_hard_signal_news(title, source):
        return False
    if _requires_football_context(team_name) and not _has_football_context(title, source):
        return False
    if require_signal and _signal_strength_score(title, source) <= 0:
        return False
    if not _is_high_trust_source(source) and not _looks_like_hard_signal_news(title, source):
        return False
    return _team_relevance_score(title, team_name) > 0


def _passes_match_news_quality(item: dict, home_team: str, away_team: str) -> bool:
    title = str(item.get("title", "")).strip()
    source = str(item.get("source", "")).strip()
    domain = _safe_url_host(str(item.get("link", "")).strip())
    if not title:
        return False
    if _is_low_signal_source(source):
        return False
    if domain and domain in LOW_TRUST_NEWS_DOMAINS:
        return False
    # Evita falsos positivos de equipos con nombre geográfico/ambiguo.
    if (_requires_football_context(home_team) or _requires_football_context(away_team)) and not _has_football_context(
        title, source
    ):
        return False
    if _is_generic_preview_title(title) or _is_non_match_noise_title(title):
        return False
    if _contains_any(f"{title} {source}", NON_PREDICTIVE_NOISE_KEYWORDS):
        return False
    if _is_low_value_result_story(title):
        return False
    if _contains_any(title, NOISE_FORMAT_KEYWORDS) and _signal_strength_score(title, source) < 2.5:
        return False
    if _is_low_information_source(source) and not _looks_like_hard_signal_news(title, source):
        return False
    if not _is_high_trust_source(source) and not _looks_like_hard_signal_news(title, source):
        return False
    return _match_relevance_score(title, home_team, away_team) > 0


def _predictive_news_items(items: list[dict]) -> list[dict]:
    filtered = []
    for item in items:
        title = str(item.get("title", "")).strip()
        source = str(item.get("source", "")).strip()
        if not title or _is_low_signal_source(source):
            continue
        if _is_generic_preview_title(title) or _is_non_match_noise_title(title):
            continue
        enriched = dict(item)
        enriched["_signal"] = _signal_strength_score(title, source)
        filtered.append(enriched)
    return filtered


def _is_official_noise_title(title: str) -> bool:
    lowered = _normalize_ascii(title).lower()
    noise_tokens = [
        "store",
        "tienda",
        "shop",
        "sponsor",
        "patrocin",
        "ticketing",
        "abonos",
        "campus",
        "academy",
        "fundacion",
        "foundation",
        "presentacion",
        "youtube",
        "live!",
        "play red live",
    ]
    signal_tokens = [
        "lesion",
        "injury",
        "baja",
        "convocatoria",
        "rueda de prensa",
        "entrenador",
        "alineacion",
        "match",
        "partido",
        "previa",
        "cronica",
        "referee",
        "arbitro",
    ]
    return any(token in lowered for token in noise_tokens) and not any(
        token in lowered for token in signal_tokens
    )


def _official_predictive_items(items: list[dict]) -> list[dict]:
    filtered = []
    for item in _predictive_news_items(items):
        title = str(item.get("title", "")).strip()
        if not title or _is_official_noise_title(title):
            continue
        filtered.append(item)
    return filtered


def _is_local_media_source(source: str) -> bool:
    lowered = _normalize_ascii(source).lower()
    return any(token in lowered for token in LOCAL_MEDIA_SOURCE_TOKENS)


def _local_media_items(items: list[dict]) -> list[dict]:
    filtered = []
    for item in _predictive_news_items(items):
        source = str(item.get("source", "")).strip()
        if source and not _is_local_media_source(source):
            continue
        filtered.append(item)
    return filtered


def _infer_injury_status(title: str) -> str:
    lowered = _normalize_ascii(title).lower()
    if re.search(
        r"\b(?:out|baja|bajas|injured|injury|injuries|lesionado|lesionados|lesionada|lesionadas|ruled\s+out)\b"
        r"|\b(?:skadet|skadad|skadade|skadede|\w*tidsskadad)\b|\b\w*fravaer\w*\b"
        r"|\bdrabbad\b.{0,40}\bskada\b",
        lowered,
    ):
        return "out"
    if re.search(r"\b(?:doubt|doubtful|duda|questionable|usikker|tveksam)\b", lowered):
        return "doubtful"
    if re.search(
        r"\b(?:suspension|sancion|sancionado|banned|karantene|utestengt|avstangd)\b",
        lowered,
    ):
        return "suspended"
    return "watch"


def _contains_injury_signal(text: str) -> bool:
    normalized = _normalize_ascii(text).lower()
    return bool(
        re.search(
            r"\b(?:out|baja|bajas|injury|injuries|injured|lesion|lesiones|lesionado|lesionada|"
            r"doubt|doubtful|questionable|suspension|sancion|sancionado|banned|karantene|"
            r"utestengt|avstangd|usikker|tveksam)\b|\b\w*skad\w*\b|\b\w*fravaer\w*\b",
            normalized,
        )
    )


def _is_non_first_team_news(item: dict, categoria: str | None = None) -> bool:
    """Descarta lo que no es del equipo que juega este partido.

    Este filtro nacio dando por hecho que la quiniela es siempre masculina, asi
    que tiraba las noticias femeninas como ruido. Desde que la Liga F entra en
    el boleto eso se invierte: en un cruce femenino, las noticias del primer
    equipo masculino son el ruido, y las femeninas lo unico que sirve.
    """
    title = _normalize_ascii(str(item.get("title", ""))).lower()
    link = _normalize_ascii(str(item.get("link", ""))).lower()
    texto = f"{title} {link}"
    cantera_tokens = ["u19", "u-19", "u21", "u-21", "academy", "ungdom"]
    genero_tokens = [
        "dam:", "damer", "damlag", "kvinner", "kvinnelag", "women", "women's",
        "femenino", "femenina",
    ]
    if any(token in texto for token in cantera_tokens):
        return True
    if categoria == "female":
        # Sin marca femenina no hay forma de saber que la noticia es de este
        # equipo y no del primer equipo: se descarta por seguridad.
        return not _parece_femenino(texto)
    if any(token in texto for token in genero_tokens):
        return True
    if str(item.get("source", "")).strip().lower() != "web oficial" or not link.startswith("http"):
        return False
    try:
        cache_key = f"official-article-category:{hashlib.sha256(link.encode('utf-8')).hexdigest()}"
        page = _fetch_cached_html(str(item.get("link", "")), cache_key, 12 * 3600)
    except Exception:
        return False
    category_fragments = []
    category_fragments.extend(
        re.findall(r'"articleSection"\s*:\s*(\[[^\]]+\]|"[^"]+")', page, flags=re.IGNORECASE)
    )
    category_fragments.extend(
        re.findall(
            r'<meta[^>]+(?:property|name)=["\']article:section["\'][^>]+content=["\']([^"\']+)',
            page,
            flags=re.IGNORECASE,
        )
    )
    categories = _normalize_ascii(" ".join(category_fragments)).lower()
    return any(token in categories for token in ["damer", "damlag", "kvinner", "women", "femenin", "ungdom"])


# ---------------------------------------------------------------------------
# Bajas: de quien es el nombre que sale en un titular
#
# _extract_person_candidates es una regex de "una a tres palabras que empiezan
# por mayuscula", asi que de un titular saca personas, pero tambien clubes,
# ciudades, competiciones y palabras inglesas sueltas. Antes se filtraba solo
# por la FORMA del candidato, y por ahi se colaron al PDF de la jornada 4:
#
#   "Malaga-Levante: bajas ... incluyendo a Mourinho y Lamine Yamal Injury"
#   "La Real Sociedad B tiene bajas verificables (Oskarsson, Celta, Matarazzo)"
#
# Mourinho y Matarazzo son entrenadores ajenos al partido, Lamine Yamal es del
# Barcelona, "Injury" es una palabra del titular y "Celta" es un club. Ninguna
# comprobacion de forma iba a parar a los dos primeros: son nombres de persona
# perfectamente validos.
# ---------------------------------------------------------------------------

_CLUBES_CONOCIDOS = frozenset({
    'a madrid', 'aalesund', 'aalesunds', 'aalesunds fk', 'aberdeen', 'ac milan', 'ad ceuta',
    'ad ceuta fc', 'aek atenas', 'aek athens', 'aik', 'aik fotboll', 'airdrieonians',
    'ajax', 'alaves', 'albania', 'alemania', 'algeria', 'almere', 'almere city', 'almeria',
    'amberes', 'anderlecht', 'angers', 'antalyaspor', 'antwerp', 'arabia saudi',
    'arabia saudita', 'argelia', 'argentina', 'aris', 'aris thessaloniki', 'arsenal',
    'as monaco', 'as roma', 'aston villa', 'at madrid', 'atalanta', 'ath bilbao',
    'ath club', 'athletic', 'athletic bilbao', 'athletic club', 'athletic de bilbao',
    'atl madrid', 'atletico', 'atletico de madrid', 'atletico madrid', 'augsburg',
    'augsburgo', 'australia', 'austria', 'austria viena', 'austria wien', 'auxerre',
    'az alkmaar', 'b dortmund', 'b leverkusen', 'b munich', 'bala town', 'barcelona',
    'basaksehir', 'basel', 'basilea', 'bate borisov', 'bayer leverkus', 'bayer leverkusen',
    'bayer munich', 'bayern munich', 'belgica', 'belgium', 'benfica', 'besiktas', 'betis',
    'bk hacken', 'blackburn', 'blackburn rovers', 'boavista', 'bochum', 'bod glimt', 'bodo',
    'bodo glimt', 'bodoglimt', 'bohemian', 'bohemians', 'bolivia', 'bologna', 'bolonia',
    'bordeaux', 'borussia dortmund', 'borussia m', 'borussia monchengladbach', 'bosnia',
    'bosnia and herzegovina', 'bosnia y herzegovina', 'bournemouth', 'braga', 'brann',
    'brasil', 'brazil', 'bremen', 'brentford', 'brest', 'brighton', 'brommapojkarna',
    'brujas', 'bsc young boys', 'burdeos', 'burnley', 'c leonesa', 'ca osasuna', 'cadiz',
    'cadiz cf', 'cagliari', 'cambuur', 'cameroon', 'camerun', 'canada', 'cardiff',
    'cardiff city', 'castellon', 'ce sabadell', 'celta', 'celta b', 'celta fortuna',
    'celta vigo', 'celtic', 'ceuta', 'chelsea', 'chile', 'clermont', 'clermont foot',
    'club atletico osasuna', 'club brugge', 'club brujas', 'cologne', 'colombia', 'colonia',
    'como', 'connah quay', 'connah s quay', 'connah s quay nomads', 'copenhague', 'corea',
    'corea del sur', 'costa de marfil', 'coventry', 'coventry city', 'croacia', 'croatia',
    'crvena zvezda', 'crystal palace', 'cultural leonesa', 'czech republic', 'darmstadt',
    'denmark', 'dep coruna', 'dep la coruna', 'deportivo alaves', 'deportivo la coruna',
    'derby', 'derby county', 'dinamarca', 'dinamo zagreb', 'dortmund', 'dundalk', 'dundee',
    'dundee united', 'dundee utd', 'dunfermline', 'dunfermline athletic', 'ecuador', 'eeuu',
    'egipto', 'egypt', 'eintracht f', 'eintracht francfort', 'eintracht frankfurt', 'elche',
    'elche cf', 'emmen', 'empoli', 'england', 'escocia', 'eslovaquia', 'eslovenia',
    'espana', 'espanol', 'espanyol', 'estados unidos', 'estrasburgo', 'estrella roja',
    'eupen', 'everton', 'excelsior', 'falkirk', 'famalicao', 'fc barcelona', 'fc basle',
    'fc copenhagen', 'fc emmen', 'fc inter turku', 'fc koln', 'fc lugano', 'fc midtjylland',
    'fc porto', 'fc twente', 'fc winterthur', 'fc zurich', 'fenerbahce', 'ferencvaros',
    'feyenoord', 'finland', 'finlandia', 'fiorentina', 'fk austria wien', 'fk haugesund',
    'france', 'francia', 'frankfurt', 'fredrikstad', 'fredrikstad fk', 'freiburg',
    'friburgo', 'frosinone', 'fulham', 'galatasaray', 'gales', 'gante', 'genk', 'genoa',
    'gent', 'germany', 'getafe', 'girona', 'glentoran', 'go ahead eagles', 'granada',
    'grasshopper', 'grecia', 'greece', 'groningen', 'hacken', 'hajduk split',
    'hamarkameratene', 'hamburger sv', 'hamburgo', 'hamilton', 'hamilton academical',
    'hamkan', 'hannover', 'hannover 96', 'hanover', 'haugesund', 'havre',
    'heart of midlothian', 'hearts', 'heerenveen', 'heidenheim', 'hellas verona', 'hertha',
    'hertha berlin', 'hertha bsc', 'hibernian', 'hibs', 'hoffenheim', 'holanda', 'hsv',
    'hull', 'hull city', 'hungary', 'hungria', 'ict', 'if brommapojkarna', 'ik start',
    'inglaterra', 'inter', 'inter milan', 'inter turku', 'inverness', 'inverness ct',
    'ipswich', 'ipswich town', 'iran', 'irlanda', 'irlanda del norte',
    'istanbul basaksehir', 'italia', 'italy', 'ivory coast', 'japan', 'japon', 'juventus',
    'kaa gent', 'kasimpasa', 'kfum', 'kfum oslo', 'kilmarnock', 'kobenhavn', 'koln',
    'konyaspor', 'kv mechelen', 'kv oostende', 'lask', 'lazio', 'le havre', 'lecce',
    'lech poznan', 'leeds', 'leeds united', 'leganes', 'legia varsovia', 'legia warsaw',
    'leicestein', 'leicester', 'leicester city', 'leipzig', 'lens', 'levante', 'leverkusen',
    'lille', 'lillestr m', 'lillestrom', 'linfield', 'liverpool', 'livingston', 'lorient',
    'ludogorets', 'lugano', 'luton', 'luton town', 'lyon', 'maccabi haifa',
    'maccabi tel aviv', 'macedonia', 'macedonia del norte', 'mainz', 'mainz 05', 'mainz05',
    'mallorca', 'malmo', 'malmo ff', 'man city', 'man united', 'man utd', 'manchester city',
    'manchester united', 'marruecos', 'marseille', 'marsella', 'mechelen', 'metz', 'mexico',
    'middlesbrough', 'midtjylland', 'milan', 'millwall', 'mirandes', 'molde', 'monaco',
    'monchengladbach', 'montpellier', 'monza', 'morocco', 'motherwell', 'nantes', 'napoles',
    'napoli', 'nec', 'nec nijmegen', 'netherlands', 'newcastle', 'newcastle united', 'nice',
    'nigeria', 'niza', 'north macedonia', 'northern ireland', 'noruega', 'norway',
    'norwich', 'norwich city', 'nott m forest', 'nottingham', 'nottingham forest',
    'nottm forest', 'odds bk', 'olimpique lyon', 'olimpique marsella', 'olimpique niza',
    'olympiakos', 'olympique lyon', 'olympique marsella', 'oporto', 'orgryte', 'orgryte is',
    'osasuna', 'ostende', 'oviedo', 'p s g', 'paises bajos', 'panathinaikos', 'paok',
    'paok salonika', 'paraguay', 'paris saint germain', 'paris sg', 'parma', 'partick',
    'partick thistle', 'pec zwolle', 'peru', 'poland', 'polonia', 'porto', 'portsmouth',
    'portugal', 'psg', 'psv', 'psv eindhoven', 'qarabag', 'qpr', 'queen of the south',
    'queens park', 'queens park rangers', 'quenn of the south', 'quenns park', 'r betis',
    'r madrid', 'r oviedo', 'r sociedad', 'r sociedad b', 'r zaragoza',
    'racing de santander', 'racing s', 'racing santander', 'raith rovers', 'rangers',
    'rapid viena', 'rapid vienna', 'rapid wien', 'rayo', 'rayo v', 'rayo vallecano',
    'rb leipzig', 'rb salzburg', 'rcd espanyol', 'real betis', 'real madrid', 'real oviedo',
    'real racing club de santander', 'real sociedad', 'real sociedad b', 'real sociedad ii',
    'real valladolid', 'real zaragoza', 'red bull salzburg', 'red star belgrade', 'reims',
    'rennes', 'rep checa', 'rep irlanda', 'republic of ireland', 'republica checa',
    'rkc waalwijk', 'roma', 'romania', 'rosenborg', 'rosenborg bk', 'ross county',
    'royal antwerp', 'rumania', 's lisboa', 'sabadell fc', 'saint etienne', 'salernitana',
    'salzburgo', 'sampdoria', 'sandefjord', 'sarpsborg', 'sarpsborg 08', 'sassuolo',
    'saudi arabia', 'sc heerenveen', 'schalke', 'schalke 04', 'scotland', 'senegal',
    'serbia', 'servette', 'sevilla', 'shakhtar', 'shakhtar d', 'shakhtar donetsk',
    'shamrock rovers', 'sheffield united', 'sheffield utd', 'sheffield wed',
    'sheffield wednesday', 'shelbourne', 'sheriff', 'sheriff tiraspol', 'sk brann',
    'sl benfica', 'slavia praga', 'slavia prague', 'slovakia', 'slovenia', 'south korea',
    'southampton', 'southamton', 'spain', 'sparta', 'sparta praga', 'sparta prague',
    'sparta rotterdam', 'sporting clube', 'sporting cp', 'sporting de gijon',
    'sporting de portugal', 'sporting gija3n', 'sporting gijon', 'sporting port', 'spurs',
    'st etienne', 'st gallen', 'st gilloise', 'st johnstone', 'st mirren', 'stab k',
    'stabak', 'stade brestois 29', 'standard', 'standard liege', 'standard lieja', 'start',
    'stoke', 'stoke city', 'str mmen', 'strasbourg', 'strommen', 'sturm graz', 'stuttgart',
    'suecia', 'suiza', 'sunderland', 'swans', 'swansea', 'swansea city', 'sweden',
    'switzerland', 'the new saints', 'torino', 'tottenham', 'tottenham hotspur', 'toulouse',
    'trabzonspor', 'troms', 'tromso', 'turkey', 'turquia', 'twente', 'ucrania', 'udinese',
    'ukraine', 'union berlin', 'union saint gilloise', 'union sg', 'united states',
    'uruguay', 'usa', 'utrecht', 'vaasan palloseura', 'valencia', 'valerenga', 'valladolid',
    'vasteras', 'vasteras sk', 'venezia', 'venezuela', 'verona', 'viking', 'viktoria plzen',
    'villareal', 'villarreal', 'vitesse', 'vitoria guimaraes', 'vitoria sc', 'vps',
    'vps vaasa', 'waalwijk', 'wales', 'watford', 'werder bremen', 'west brom',
    'west bromwich albion', 'west ham', 'west ham united', 'westerlo', 'winterthur',
    'wolfsburg', 'wolfsburgo', 'wolverhampton', 'wolverhampton wanderers', 'wolves',
    'young boys', 'zenit', 'zurich', 'zwolle',
})

# Los equipos de la jornada en curso, que se van conociendo al construir el
# snapshot. Es la fuente que se mantiene sola: al catalogo de arriba le faltan
# clubes -Malaga y Eibar no estan en ninguna de las dos tablas de alias-, y
# cualquiera que juegue esta jornada es un club por definicion.
_CLUBES_DE_LA_JORNADA: set[str] = set()

# Palabras que por si solas ya nombran a un club ("sporting", "sabadell"). La
# regex pega trozos de titular al nombre y salian "Real Sporting" o "Sabadell"
# como si fueran personas. Se excluyen las genericas, que aparecen en decenas
# de nombres y no identifican a nadie.
_PALABRAS_GENERICAS_DE_CLUB = frozenset({
    "real", "club", "futbol", "atletico", "athletic", "union", "unione",
    "sportiva", "calcio", "deportivo", "deportiva", "cultural", "racing",
    "united", "city", "town", "county", "rovers", "albion", "wanderers",
})
_PALABRAS_DE_CLUB = frozenset({
    palabra
    for nombre in _CLUBES_CONOCIDOS
    for palabra in nombre.split()
    if len(palabra) >= 5 and palabra not in _PALABRAS_GENERICAS_DE_CLUB
})

# Palabras de titular que la regex pega al nombre: "Lamine Yamal Injury".
_PALABRAS_DE_TITULAR = frozenset({
    "injury", "injured", "injuries", "out", "doubt", "doubtful", "return",
    "returns", "fitness", "lesion", "lesionado", "lesionada", "baja", "bajas",
    "fichaje", "fichajes", "sancion", "sancionado", "sanciones", "duda", "dudas",
    "alta", "suspension", "suspendido",
    # Sacadas de los titulares que se seguian colando en el feed real, no de
    # una lista imaginada: convocatorias, partes medicos y restos de cabecera.
    "convocatoria", "convocatorias", "comunicado", "noticias", "noticia",
    "ultima", "ultimo", "confirmado", "confirmada", "parte", "medico",
    "delantero", "centrocampista", "defensa", "portero", "calentamiento",
    "entrenamiento", "pretemporada", "amistoso", "trofeo", "copa", "liga",
    "champions", "prision", "find", "watch", "update", "club", "executive",
    "siete", "hace", "belgian", "spanish", "french", "english", "german",
    "published", "city",
})

# Un candidato que empieza por determinante no es el nombre de nadie: sale de
# la mayuscula inicial de la frase ("El Malaga pierde a...").
_DETERMINANTES = frozenset({
    "el", "la", "los", "las", "un", "una", "unos", "unas", "su", "sus",
    "este", "esta", "estos", "estas", "the",
})

# Contexto que delata a un entrenador. No basta con la forma del nombre:
# "Matarazzo" es tan valido como el de cualquier jugador.
_PALABRAS_DE_ENTRENADOR = (
    "entrenador", "entrenadora", "tecnico", "tecnica", "mister", "banquillo",
    "coach", "manager", "seleccionador", "preparador",
)


# Plantillas, para lo que ninguna heuristica de texto puede resolver: si el
# nombre es de un jugador de OTRO equipo. Es lo que quedaba tras las cinco
# capas de texto -"Bernardo Silva" y "Camavinga" saliendo como bajas del Inter
# de Milan, siendo del Real Madrid-, y no hay forma de verlo mirando el nombre.
#
# Se usa SOLO en negativo. Las plantillas que devuelve el proveedor vienen
# incompletas -diez jugadores del Real Madrid en vez de veinticinco- asi que
# exigir que el nombre este en la nuestra tiraria las bajas de los que faltan,
# que es justo el fallo que no queremos. Descartar por estar en la de otro es
# seguro: si sobra un nombre, no se pierde ninguno.
_INDICE_DE_JUGADORES: dict[str, set[str]] = {}
_PLANTILLAS_PEDIDAS: set[str] = set()
_PLANTILLA_TTL_SEGUNDOS = int(
    os.getenv("QUINIAI_PLANTILLA_TTL", str(7 * 24 * 3600)) or 7 * 24 * 3600
)


ESPN_TEAMS_URL = "https://site.api.espn.com/apis/site/v2/sports/soccer/{slug}/teams"
ESPN_ROSTER_URL = "https://site.api.espn.com/apis/site/v2/sports/soccer/{slug}/teams/{team_id}/roster"
_ESPN_SLUGS_PLANTILLAS = ("esp.1", "esp.2", "eng.1", "ita.1", "ger.1", "fra.1", "por.1", "ned.1",
                          "uefa.champions", "uefa.europa", "uefa.europa.conf")


def _espn_indice_de_equipos() -> dict:
    """{nombre normalizado: id ESPN} de las ligas principales y copas UEFA."""
    clave = "espn:equipos:v2"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, 7 * 24 * 3600)
    if cached is not None:
        return dict(cached)
    indice: dict = {}
    ambiguos: set = set()
    for slug in _ESPN_SLUGS_PLANTILLAS:
        try:
            data = _request_json(ESPN_TEAMS_URL.format(slug=slug), timeout=15)
        except Exception as exc:
            print(f"[espn] equipos {slug}: {exc}")
            continue
        for liga in ((data or {}).get("sports") or [{}])[0].get("leagues") or []:
            for t in liga.get("teams") or []:
                eq = (t or {}).get("team") or {}
                tid = str(eq.get("id") or "")
                for nombre in {eq.get("displayName"), eq.get("shortDisplayName"), eq.get("name")}:
                    n = _normalize_team_name(str(nombre or ""))
                    if not n or not tid:
                        continue
                    if n in indice and indice[n][0] != tid:
                        ambiguos.add(n)
                    if n not in indice:
                        indice[n] = [tid, slug]
    for n in ambiguos:
        indice.pop(n, None)
    if indice:
        _cache_set(EXTERNAL_FEEDS_CACHE, clave, indice)
    return indice


def _espn_id_de_equipo(team_name: str) -> str:
    """Id ESPN por igualdad de nombre normalizado (o su forma canonica), nunca
    por parecido."""
    par = _espn_equipo_y_liga(team_name)
    return par[0] if par else ""


def _espn_equipo_y_liga(team_name: str) -> list:
    indice = _espn_indice_de_equipos()
    canon = _canonical_team_name(team_name) or ""
    candidatos = [_normalize_team_name(team_name), _normalize_team_name(canon)]
    candidatos += [k for k, v in TEAM_NAME_ALIASES.items() if canon and v == canon]
    candidatos += [re.sub(r"^(?:cf|fc|cd|sd|ud|ca|rc|rcd) | (?:cf|fc|cd|sd|ud|sad)$", "", c).strip() for c in list(candidatos) if c]
    for n in candidatos:
        if n and n in indice:
            return list(indice[n])
    return []


def _plantilla_espn(team_name: str) -> list[str]:
    if not ESPN_ENABLED or _parece_femenino(team_name, ""):
        return []
    par = _espn_equipo_y_liga(team_name)
    if not par:
        return []
    tid, slug = par
    try:
        data = _request_json(ESPN_ROSTER_URL.format(slug=slug, team_id=tid), timeout=15)
    except Exception as exc:
        print(f"[espn] plantilla {team_name}: {exc}")
        return []
    return _espn_jugadores_de_roster(data if isinstance(data, dict) else {})


def _plantilla_de_equipo(team_name: str) -> list[str]:
    """Los jugadores que el proveedor conoce de un equipo. Cacheada una semana:
    una plantilla solo cambia en mercado."""
    clave = f"plantilla:v1:{_norm_persona(team_name)}"
    cacheada = _cache_get(THESPORTSDB_CACHE, clave, _PLANTILLA_TTL_SEGUNDOS)
    if cacheada is not None:
        return list(cacheada)
    espn = _plantilla_espn(team_name)
    if espn:
        # ESPN da la plantilla completa (30+), gratis y sin cupo.
        _cache_set(THESPORTSDB_CACHE, clave, espn)
        return espn
    ficha = fetch_the_sportsdb_team(team_name) or {}
    id_equipo = str(ficha.get("idTeam") or "").strip()
    if not id_equipo:
        return []
    if not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
        # Sin cupo no se pide la plantilla, pero TAMPOCO se cachea el vacio: si
        # se guardara, el equipo se quedaria sin jugadores hasta que caducase.
        # Devolver vacio sin guardar deja que el proximo ciclo lo reintente.
        return []
    try:
        _frenar_sportsdb()
        datos = _request_json(
            "https://www.thesportsdb.com/api/v1/json/%s/lookup_all_players.php" % THESPORTSDB_KEY,
            params={"id": id_equipo},
            timeout=25,
        )
    except Exception as exc:
        # Falla abierto a proposito: sin plantilla no se descarta a nadie.
        _avisar_sportsdb(f"[plantilla] {team_name}: no disponible ({exc})", exc)
        return []
    jugadores = [
        str(j.get("strPlayer") or "").strip()
        for j in ((datos or {}).get("player") or [])
        if isinstance(j, dict) and str(j.get("strPlayer") or "").strip()
    ]
    if jugadores:
        _cache_set(THESPORTSDB_CACHE, clave, jugadores)
    return jugadores


def _registrar_plantilla(team_name: str) -> None:
    equipo = _norm_persona(team_name)
    if not equipo or equipo in _PLANTILLAS_PEDIDAS:
        return
    _PLANTILLAS_PEDIDAS.add(equipo)
    for jugador in _plantilla_de_equipo(team_name):
        nombre = _norm_persona(jugador)
        if len(nombre) >= 4:
            _INDICE_DE_JUGADORES.setdefault(nombre, set()).add(equipo)
        # Tambien por el apellido solo: la prensa escribe "Tchouameni", no
        # "Aurelien Tchouameni".
        partes = nombre.split()
        if len(partes) > 1 and len(partes[-1]) >= 5:
            _INDICE_DE_JUGADORES.setdefault(partes[-1], set()).add(equipo)


def _es_jugador_de_otro_equipo(candidate: object, team_name: object) -> bool:
    """`True` si el nombre es de un jugador conocido, y de otro equipo."""
    nombre = _norm_persona(candidate)
    equipos = _INDICE_DE_JUGADORES.get(nombre)
    if not equipos:
        return False
    return _norm_persona(team_name) not in equipos


def _jugador_confirmado_del_equipo(candidate: object, team_name: object) -> bool:
    """`True` solo si la plantilla del equipo confirma que ese jugador es suyo.

    Es lo contrario de la de arriba, y la diferencia importa: "no consta que sea
    de otro" no es "consta que es de este". Que el titular lo nombre junto al
    equipo tampoco vale como prueba — es justo lo que dejo pasar a Lamine Yamal
    como baja del Valencia.

    Hoy esto devuelve False casi siempre, porque el indice de plantillas se
    llena con el lookup de plantillas de TheSportsDB, que la clave publica
    bloquea.
    Esa es la razon de fondo por la que el informe no nombra a nadie: no es que
    no queramos, es que no podemos comprobarlo. Con una clave propia el indice
    se llena y los nombres vuelven solos, sin tocar nada.
    """
    nombre = _norm_persona(candidate)
    equipos = _INDICE_DE_JUGADORES.get(nombre)
    if not equipos:
        return False
    posibles = {
        _norm_persona(team_name),
        _norm_persona(_canonical_team_name(str(team_name or ""))),
    }
    return bool(posibles & equipos)


def _norm_persona(value: object) -> str:
    """Sin acentos, sin puntuacion y en minusculas, para poder comparar."""
    texto = _normalize_ascii(str(value or ""))
    texto = re.sub(r"[^A-Za-z0-9 ]", " ", texto)
    return re.sub(r"\s+", " ", texto).strip().lower()


def _recordar_clubes_de_la_jornada(*nombres: object) -> None:
    for nombre in nombres:
        limpio = _norm_persona(nombre)
        if len(limpio) >= 3:
            _CLUBES_DE_LA_JORNADA.add(limpio)


def _es_nombre_de_club(candidate: object) -> bool:
    """`True` si el candidato es un club y no una persona.

    Por pertenencia exacta a un catalogo, no por parecido: el filtro anterior
    usaba similitud >= 0.92 contra 75 nombres, y "celta" contra "celta vigo" se
    queda en 0.71, asi que un club entero pasaba por jugador.
    """
    limpio = _norm_persona(candidate)
    if not limpio:
        return False
    if limpio in _CLUBES_CONOCIDOS or limpio in _CLUBES_DE_LA_JORNADA:
        return True
    # Tambien si el club esta en una de las palabras: la regex pega trozos de
    # titular al nombre y salian cosas como "Calentamiento Valencia" o "Celta
    # Suspension Xhekaj".
    partes = limpio.split()
    if len(partes) > 1:
        return any(
            p in _CLUBES_CONOCIDOS or p in _CLUBES_DE_LA_JORNADA or p in _PALABRAS_DE_CLUB
            for p in partes
            if len(p) >= 5
        )
    return limpio in _PALABRAS_DE_CLUB


def _titular_menciona_equipo(headline: object, team_name: object) -> bool:
    """`True` si el titular habla del equipo al que se le va a atribuir la baja.

    Es la comprobacion que faltaba, y la que mata los dos casos peores. Las
    demas miran el candidato aislado; esta mira su PROCEDENCIA: si el titular
    del que sale el nombre ni siquiera nombra al equipo, la baja no es suya.

    Deliberadamente estricto: un titular que llame al equipo solo por su apodo
    -"el Submarino Amarillo", "el conjunto ilicitano"- se descarta. Perder una
    baja real cuesta un parrafo; publicar una inventada cuesta la credibilidad
    del informe entero.
    """
    titular = _norm_persona(headline)
    if not titular:
        return False
    tokens = {t for t in _norm_persona(team_name).split() if len(t) > 3}
    tokens |= {
        t
        for t in _norm_persona(_canonical_team_name(str(team_name or ""))).split()
        if len(t) > 3
    }
    if not tokens:
        # Sin ningun token largo con el que comparar no hay forma de verificar.
        # Descartar por sistema seria peor que dejar pasar.
        return True
    return any(t in titular for t in tokens)


# "previo al Valencia", "contra el Sevilla", "ante el Madrid": detras de una de
# estas, el equipo que viene es el RIVAL de quien cuenta la noticia.
_MARCAS_DE_RIVAL = (
    "previo al", "previo a la", "previo a", "antes del", "antes de la",
    "contra el", "contra la", "contra", "ante el", "ante la", "ante",
    "frente al", "frente a la", "frente a", "visita al", "visita a la",
    "visita a", "recibe al", "recibe a la", "recibe a", "recibir al",
    "medirse al", "medirse a la", "enfrentarse al", "enfrentarse a la",
    "duelo ante", "duelo contra", "partido contra", "partido ante", "vs",
)


def _somos_el_rival_en_el_titular(headline: object, team_name: object) -> bool:
    """`True` si en el titular nuestro equipo es el RIVAL, no el protagonista.

    "Lamine Yamal, baja en el ultimo entrenamiento previo al Valencia CF" habla
    del Barcelona: al Valencia lo nombra como rival. Pero nombrarlo lo nombra,
    asi que pasaba la comprobacion de procedencia y Lamine Yamal acababa de
    baja del Valencia -y en el femenino, para rematar-.

    No vale con mirar si otro club aparece antes: aqui el Barcelona aparece
    DESPUES, al final, como fuente. Lo que delata el papel de cada uno es la
    preposicion que va delante del nombre.

    Solo se descarta si TODAS las menciones son de rival. "Baja del Valencia CF
    contra el Barcelona" nombra al Valencia como sujeto la primera vez, y esa
    noticia si es suya.
    """
    titular = _norm_persona(headline)
    nombres = {
        _norm_persona(team_name),
        _norm_persona(_canonical_team_name(str(team_name or ""))),
    }
    posiciones = []
    for nombre in nombres:
        if not nombre:
            continue
        desde = 0
        while True:
            pos = titular.find(nombre, desde)
            if pos < 0:
                break
            posiciones.append(pos)
            desde = pos + 1
    if not posiciones:
        return False
    for pos in posiciones:
        previo = titular[max(0, pos - 18):pos].strip()
        if not any(previo.endswith(marca) for marca in _MARCAS_DE_RIVAL):
            return False
    return True


def _el_titular_es_de_otro_equipo(headline: object, team_name: object) -> bool:
    """`True` si el titular trata de otro club, aunque nombre al nuestro.

    Comprobar que el titular menciona al equipo no basta. "Convocatoria del
    Real Madrid contra el Malaga: Mourinho deja fuera a..." nombra al Malaga,
    asi que pasaba la comprobacion de procedencia, pero la noticia es del Real
    Madrid y sus nombres no son bajas del Malaga. Es el mismo error que se
    publico, por otra puerta.

    Regla: si otro club conocido aparece ANTES que el nuestro, los nombres del
    titular son suyos.
    """
    titular = _norm_persona(headline)
    if not titular:
        return False
    nuestros = [
        t for t in _norm_persona(team_name).split() if len(t) > 3
    ] + [
        t for t in _norm_persona(_canonical_team_name(str(team_name or ""))).split() if len(t) > 3
    ]
    # Por el nombre completo primero: buscando "real" a secas, un titular sobre
    # el Real Madrid daba por encontrada a la Real Sociedad en la misma
    # posicion, y entonces ningun otro club aparecia "antes".
    completos = [
        n for n in (
            _norm_persona(team_name),
            _norm_persona(_canonical_team_name(str(team_name or ""))),
        ) if n and n in titular
    ]
    if completos:
        nuestra = min(titular.index(n) for n in completos)
    else:
        posiciones = [titular.index(t) for t in nuestros if t in titular]
        if not posiciones:
            return False
        nuestra = min(posiciones)
    # Comparar por identidad, no por solapamiento de palabras: "Real Madrid" y
    # "Real Sociedad" comparten "real", y descartando por eso el Real Madrid
    # dejaba de contar como "otro equipo" en un titular de la Real Sociedad.
    nuestro_norm = {
        _norm_persona(team_name),
        _norm_persona(_canonical_team_name(str(team_name or ""))),
    }
    for club in _CLUBES_CONOCIDOS | _CLUBES_DE_LA_JORNADA:
        if len(club) < 5 or club in nuestro_norm:
            continue
        # Un club que contenga entero el nombre del nuestro es el mismo equipo
        # escrito mas largo ("celta" dentro de "celta vigo"), no otro.
        if any(n and (n in club or club in n) for n in nuestro_norm):
            continue
        pos = titular.find(club)
        if 0 <= pos < nuestra:
            return True
    return False


def _parece_resto_de_titular(candidate: object) -> bool:
    partes = _norm_persona(candidate).split()
    if not partes:
        return True
    if partes[0] in _DETERMINANTES:
        return True
    return any(p in _PALABRAS_DE_TITULAR for p in partes)


def _parece_entrenador(headline: object, candidate: object) -> bool:
    """El nombre aparece pegado a una palabra de entrenador en el titular."""
    titular = _norm_persona(headline)
    nombre = _norm_persona(candidate)
    if not titular or not nombre or nombre not in titular:
        return False
    inicio = titular.index(nombre)
    ventana = titular[max(0, inicio - 45):inicio + len(nombre) + 45]
    return any(p in ventana for p in _PALABRAS_DE_ENTRENADOR)


def _somos_el_rival_en_ingles(headline: object, team_name: object) -> bool:
    """Como _somos_el_rival_en_el_titular, con marcas en ingles.

    Una mencion seguida de squad/camp/team es del propio equipo ("ruled out of
    Netherlands' squad") aunque vaya detras de una preposicion.
    """
    titular = _norm_persona(headline)
    nombres = {
        _norm_persona(team_name),
        _norm_persona(_canonical_team_name(str(team_name or ""))),
    }
    menciones = []
    for nombre in nombres:
        if not nombre:
            continue
        for m in re.finditer(rf"\b{re.escape(nombre)}\b", titular):
            menciones.append((m.start(), m.end()))
    if not menciones:
        return False
    for inicio, fin in menciones:
        previo = titular[max(0, inicio - 18):inicio].strip()
        siguiente = (titular[fin:].split() or [""])[0]
        es_rival = any(
            previo == marca or previo.endswith(" " + marca)
            for marca in filtros_feed.MARCAS_DE_RIVAL_EN
        )
        if not es_rival or siguiente in {"squad", "camp", "team", "side", "s", "national"}:
            return False
    return True


def _build_injury_entities(
    team_name: str, items: list[dict], rival: str = ""
) -> list[dict]:
    categoria = _categoria_por_nombre(team_name)
    entities = []
    ignored_title_tokens = [
        "clasificacion",
        "partidos y marcadores",
        "standings, matches and scores",
        "u21",
        "u-21",
        "sub-21",
        "highlights",
        "lineups of",
        "predicted line-up",
        "predicted lineup",
        "probable lineup",
        "relegation",
        "resultado",
        "result",
        "dam:",
        "damer",
        "damlag",
        "kvinner",
        "women",
        "femenin",
        "u19",
        "u-19",
        "academy",
        "ungdom",
    ]
    ignored_people = {
        "predicted", "relegation", "foxes", "saints", "pompey", "swans", "status",
        "siste", "veckans", "skaderapport", "skadeuppdatering", "ackreditering", "billetter",
        "biglietteria",
    }
    for item in items:
        title = str(item.get("title", "")).strip()
        source_name = str(item.get("source", "")).strip()
        if not _contains_injury_signal(re.sub(r"sold[\s-]*out", " ", title, flags=re.IGNORECASE)):
            continue
        if filtros_feed.motivo_titular_ajeno(title, source_name, team_name):
            continue
        normalized_title = _normalize_ascii(title).lower()
        tokens_a_ignorar = (
            [t for t in ignored_title_tokens if t not in {"women", "femenin", "dam:", "damer", "damlag", "kvinner"}]
            if categoria == "female"
            else ignored_title_tokens
        )
        if any(token in normalized_title for token in tokens_a_ignorar) or _is_non_first_team_news(
            item, categoria
        ):
            continue
        # La procedencia, antes que nada: si el titular no nombra al equipo, no
        # hay nombre suyo que sacar de ahi. Es lo que dejaba pasar a Mourinho y
        # a Lamine Yamal, que venian de titulares de otros equipos.
        if not _titular_menciona_equipo(title, team_name):
            continue
        if _el_titular_es_de_otro_equipo(title, team_name):
            continue
        # Y que no nos nombre solo como rival: ahi los nombres son del otro.
        if _somos_el_rival_en_el_titular(title, team_name):
            continue
        source_tokens = {
            token
            for token in re.findall(r"[a-z]+", _normalize_ascii(source_name).lower())
            if len(token) > 3
        }
        # "Klopp ... after Netherlands draw", "fear of Norway": en ingles el
        # equipo tambien aparece solo como rival.
        if _somos_el_rival_en_ingles(title, team_name):
            continue
        people = []
        for candidate in _extract_person_candidates(title):
            candidate = filtros_feed.limpiar_candidato(candidate)
            if len(candidate) < 4 or filtros_feed.no_es_un_nombre(candidate):
                continue
            if filtros_feed.es_quien_habla(title, candidate):
                continue
            candidate_tokens = [
                token
                for token in re.findall(r"[a-z]+", _normalize_ascii(candidate).lower())
                if len(token) > 3
            ]
            if _team_similarity_score(candidate, team_name) >= 0.6:
                continue
            if _looks_like_known_team_entity(candidate) or _es_nombre_de_club(candidate):
                continue
            if rival and _team_similarity_score(candidate, rival) >= 0.6:
                continue
            if _parece_resto_de_titular(candidate):
                continue
            if _parece_entrenador(title, candidate):
                continue
            if _es_jugador_de_otro_equipo(candidate, team_name):
                continue
            normalized_candidate = _normalize_ascii(candidate).lower().strip()
            if normalized_candidate in ignored_people:
                continue
            if any(normalized_candidate.startswith(f"{token} ") for token in ignored_people):
                continue
            if any(normalized_candidate.endswith(f" {token}") for token in ignored_people):
                continue
            if candidate_tokens and source_tokens and all(token in source_tokens for token in candidate_tokens):
                continue
            people.append(candidate)
        if not people:
            continue
        for person in people[:3]:
            entities.append(
                {
                    "player_name": person,
                    # Si la plantilla no confirma que sea suyo, el nombre no se
                    # publica: se cuenta la baja y ya. Nombrar a alguien que no
                    # es de ese equipo -Lamine Yamal como baja del Valencia- es
                    # el error que mas se nota y el que mas confianza cuesta, y
                    # lo hemos estado imprimiendo en informes de pago.
                    "verificado": _jugador_confirmado_del_equipo(person, team_name),
                    "status": _infer_injury_status(title),
                    "headline": title,
                    "source": item.get("source", ""),
                    "link": item.get("link", ""),
                    "published_at": item.get("published_at", ""),
                }
            )
    deduped = []
    seen = set()
    for entity in entities:
        key = (entity["player_name"], entity["headline"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(entity)
    # La misma baja en dos titulares ("Malen" en FotMob y en Yahoo) contaba
    # como dos en "2 bajas reportadas".
    return filtros_feed.deduplicar_por_apellido(deduped)


def _build_referee_candidates(items: list[dict]) -> list[dict]:
    candidates = []
    for item in items:
        title = str(item.get("title", "")).strip()
        lowered = title.lower()
        if not any(keyword in lowered for keyword in ["referee", "arbitro", "árbitro"]):
            continue
        for person in _extract_person_candidates(title):
            if person.lower() in {"google news", "laliga"}:
                continue
            candidates.append(
                {
                    "name": person,
                    "headline": title,
                    "source": item.get("source", ""),
                    "link": item.get("link", ""),
                    "published_at": item.get("published_at", ""),
                }
            )
    deduped = []
    seen = set()
    for candidate in candidates:
        key = (candidate["name"], candidate["headline"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(candidate)
    return deduped


def _looks_like_referee_name(candidate: str, home_team: str = "", away_team: str = "") -> bool:
    raw_candidate = str(candidate or "").strip()
    if not raw_candidate:
        return False
    if raw_candidate == raw_candidate.lower():
        return False
    normalized = _normalize_team_name(candidate)
    if not normalized:
        return False
    if any(
        token in normalized.split()
        for token in {
            "lashes",
            "against",
            "about",
            "after",
            "before",
            "with",
            "without",
            "says",
            "claim",
            "claims",
            "report",
            "reports",
            "preview",
            "lineup",
        }
    ):
        return False
    if normalized in {
        "laliga",
        "premier league",
        "champions league",
        "europa league",
        "conference league",
        "google news",
        "bbc football",
        "guardian",
    }:
        return False
    if home_team and _team_similarity_score(candidate, home_team) >= 0.55:
        return False
    if away_team and _team_similarity_score(candidate, away_team) >= 0.55:
        return False
    return len(normalized.split()) >= 2


def _extract_keyword_name(title: str, keywords: list[str]) -> list[str]:
    extracted = []
    escaped = "|".join(re.escape(keyword) for keyword in keywords)
    patterns = [
        rf"(?:{escaped})[^A-ZÃÃ‰ÃÃ“ÃšÃ‘]{{0,20}}([A-ZÃÃ‰ÃÃ“ÃšÃ‘][a-zÃ¡Ã©Ã­Ã³ÃºÃ±]+(?:\s+[A-ZÃÃ‰ÃÃ“ÃšÃ‘][a-zÃ¡Ã©Ã­Ã³ÃºÃ±]+){{1,3}})",
        rf"([A-ZÃÃ‰ÃÃ“ÃšÃ‘][a-zÃ¡Ã©Ã­Ã³ÃºÃ±]+(?:\s+[A-ZÃÃ‰ÃÃ“ÃšÃ‘][a-zÃ¡Ã©Ã­Ã³ÃºÃ±]+){{1,3}})[^A-ZÃÃ‰ÃÃ“ÃšÃ‘]{{0,20}}(?:{escaped})",
    ]
    for pattern in patterns:
        for match in re.findall(pattern, title, flags=re.IGNORECASE):
            if isinstance(match, tuple):
                extracted.extend([value for value in match if value])
            elif match:
                extracted.append(match)
    deduped = []
    for candidate in extracted:
        cleaned = str(candidate).strip()
        if cleaned and cleaned not in deduped:
            deduped.append(cleaned)
    return deduped


def _build_referee_candidates_strict(
    items: list[dict], home_team: str = "", away_team: str = ""
) -> list[dict]:
    candidates = []
    for item in items:
        title = str(item.get("title", "")).strip()
        lowered = title.lower()
        if not any(keyword in lowered for keyword in ["referee", "arbitro", "Ã¡rbitro"]):
            continue
        names = _extract_keyword_name(title, ["referee", "arbitro", "árbitro"]) or _extract_person_candidates(
            title
        )
        for person in names:
            if not _looks_like_referee_name(person, home_team, away_team):
                continue
            candidates.append(
                {
                    "name": person,
                    "headline": title,
                    "source": item.get("source", ""),
                    "link": item.get("link", ""),
                    "published_at": item.get("published_at", ""),
                }
            )
    deduped = []
    seen = set()
    for candidate in candidates:
        key = (candidate["name"], candidate["headline"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(candidate)
    return deduped


def _extract_referee_name_from_text(text: str, home_team: str = "", away_team: str = "") -> str:
    if not text:
        return ""
    compact = re.sub(r"\s+", " ", str(text or "")).strip()
    patterns = [
        r"(?:Árbitro|Arbitro|Referee|Colegiado)(?: principal)?\s*[:\-]\s*([A-ZÁÉÍÓÚÑ][A-Za-zÁÉÍÓÚÑáéíóúñ]+(?:\s+[A-ZÁÉÍÓÚÑ][A-Za-zÁÉÍÓÚÑáéíóúñ]+){1,4})",
        r"(?:dirigirá|dirigira|pitará|pitara|arbitrará|arbitrara)\s+(?:el partido|el encuentro|la contienda)?\s*([A-ZÁÉÍÓÚÑ][A-Za-zÁÉÍÓÚÑáéíóúñ]+(?:\s+[A-ZÁÉÍÓÚÑ][A-Za-zÁÉÍÓÚÑáéíóúñ]+){1,4})",
        r"(?:designación arbitral|designacion arbitral).*?([A-ZÁÉÍÓÚÑ][A-Za-zÁÉÍÓÚÑáéíóúñ]+(?:\s+[A-ZÁÉÍÓÚÑ][A-Za-zÁÉÍÓÚÑáéíóúñ]+){1,4})",
    ]
    for pattern in patterns:
        match = re.search(pattern, compact, flags=re.IGNORECASE)
        if not match:
            continue
        candidate = match.group(1).strip(" .,:;-")
        if _looks_like_referee_name(candidate, home_team, away_team):
            return candidate
    return ""


def _fetch_article_referee_candidate(item: dict, home_team: str = "", away_team: str = "") -> str:
    link = str(item.get("link", "")).strip()
    if not link:
        return ""
    cache_key = f"article-referee:{hashlib.sha1(link.encode('utf-8')).hexdigest()}"
    cached = _cache_get(MATCH_NEWS_CACHE, cache_key, 12 * 3600)
    if cached is not None:
        return str(cached)
    try:
        article_text = _request_text(link, timeout=18)
    except Exception:
        article_text = ""
    candidate = _extract_referee_name_from_text(article_text, home_team, away_team)
    _cache_set(MATCH_NEWS_CACHE, cache_key, candidate)
    return candidate


def _prune_structured_db(active_match_keys: set[str], reference_time: datetime | None = None) -> None:
    now_dt = reference_time or datetime.now(timezone.utc)
    matches = STRUCTURED_DB.setdefault("matches", {})
    for match_key in list(matches.keys()):
        entry = matches.get(match_key) or {}
        kickoff_dt = _parse_iso_datetime(str(entry.get("kickoff", "")))
        keep = False
        if match_key in active_match_keys:
            keep = True
        elif kickoff_dt and (now_dt - kickoff_dt).total_seconds() <= 14 * 24 * 3600:
            keep = True
        if not keep:
            matches.pop(match_key, None)

    active_teams = {
        team_name
        for entry in matches.values()
        for team_name in [entry.get("local", ""), entry.get("visitante", "")]
        if team_name
    }
    teams = STRUCTURED_DB.setdefault("teams", {})
    for team_name in list(teams.keys()):
        if team_name not in active_teams:
            teams.pop(team_name, None)

    active_referees = {
        str(entry.get("referee_context", {}).get("assigned_referee", "")).strip()
        for entry in matches.values()
        if str(entry.get("referee_context", {}).get("assigned_referee", "")).strip()
    }
    referees = STRUCTURED_DB.setdefault("referees", {})
    for referee_name in list(referees.keys()):
        if referee_name not in active_referees:
            referees.pop(referee_name, None)

    STRUCTURED_DB.setdefault("meta", {})["last_pruned_at"] = _now_iso()


def _briefing_excerpt_from_dict(briefing: dict) -> str:
    if not briefing or not isinstance(briefing, dict):
        return ""
    parts = []
    confidence = briefing.get("calidad_datos") or {}
    confidence_summary = str(confidence.get("resumen", "")).strip()
    if confidence_summary:
        parts.append(confidence_summary)
    insight = (briefing.get("mercado_y_probabilidades") or {}).get("insight_mercado", "")
    if insight:
        parts.append(insight)
    stakes = (briefing.get("contexto_deportivo") or {}).get("contexto_competitivo", "")
    if stakes:
        parts.append(stakes)
    transition = briefing.get("plantillas_y_transicion_de_temporada") or {}
    home_transition = str((transition.get("local") or {}).get("resumen", "")).strip()
    away_transition = str((transition.get("visitante") or {}).get("resumen", "")).strip()
    if home_transition:
        parts.append(f"Local: {home_transition}")
    if away_transition:
        parts.append(f"Visitante: {away_transition}")
    rotation = (briefing.get("contexto_deportivo") or {}).get("riesgo_rotacion_competitiva", "")
    if rotation and "Sin senal fuerte" not in rotation:
        parts.append(rotation)
    cal = (briefing.get("contexto_deportivo") or {}).get("analisis_calendario_local", "")
    if cal:
        parts.append(cal)
    fatiga = (briefing.get("factores_externos") or {}).get("fatiga_y_descanso", "")
    if fatiga:
        parts.append(fatiga)
    return " | ".join(p for p in parts if p)


def _snapshot_summary_lines(snapshot: dict) -> list[str]:
    coverage = snapshot.get("coverage", {})
    jornadas = snapshot.get("quiniela_jornadas") or []

    lines = [
        "QUINIAI WORKER STATUS",
        f"Generated at: {_format_madrid_datetime(snapshot.get('generated_at', ''))} | UTC {snapshot.get('generated_at', '')}",
        f"Monitored matches: {coverage.get('monitored_matches', 0)}",
        f"Quiniela current jornada: {coverage.get('quiniela_current_jornada', '-')}",
        f"Ultima jornada oficial publicada: {coverage.get('quiniela_latest_available_jornada', '-')}",
        f"Quiniela jornadas tracked: {coverage.get('quiniela_jornadas', len(jornadas))}",
        f"Quiniela current matches: {coverage.get('focus_matches', 0)}",
        f"Quiniela tracked matches: {coverage.get('tracked_quiniela_matches', 0)}",
        f"Teams covered: {coverage.get('teams', 0)}",
        f"Weather coverage: {coverage.get('weather_matches', 0)} matches",
        f"Travel coverage: {coverage.get('travel_matches', 0)} matches",
        f"History coverage: {coverage.get('history_matches', 0)} matches",
        f"Structured DB: {coverage.get('structured_focus_matches', 0)} tracked matches, {coverage.get('structured_teams', 0)} teams, {coverage.get('structured_referees', 0)} referees",
        f"Source health: {coverage.get('sources_ok', 0)}/{coverage.get('sources_total', 0)} healthy, {coverage.get('fresh_headlines', 0)} fresh headlines",
    ]
    if coverage.get("quiniela_unmatched_slots"):
        lines.append(f"Official quiniela slots pending resolution: {coverage.get('quiniela_unmatched_slots', 0)}")
    if jornadas:
        lines.append(f"Tracked jornadas: {', '.join(str(j.get('jornada')) for j in jornadas if j.get('jornada') is not None)}")
    integrity = snapshot.get("quiniela_integrity") or {}
    if integrity:
        status = "OK" if integrity.get("ok") else "ERROR"
        lines.append(
            f"Quiniela integrity: {status} | jornadas={integrity.get('checked_jornadas', 0)} | "
            f"slots={integrity.get('checked_slots', 0)} | mismatches={integrity.get('mismatch_count', 0)}"
        )
    return lines


def _write_text_file(path: Path, text: str) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    except Exception:
        pass


def _write_json_file(path: Path, payload: dict) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def _monitor_slot_label(match: dict) -> str:
    slot = next(
        (
            item
            for item in (match.get("quiniela_slots") or [])
            if _safe_int(item.get("position")) is not None
        ),
        {},
    )
    position = _safe_int(slot.get("position"))
    if not position:
        return "-"
    return "Pleno al 15" if position == 15 else f"{position}."


def _monitor_extract_upcoming(match: dict, side: str) -> list[dict]:
    schedule_inputs = match.get("_schedule_inputs") or {}
    for key in (
        f"{side}_sportsdb_next_upcoming",
        f"{side}_round_upcoming",
        f"{side}_espn_upcoming",
        f"{side}_schedule_upcoming",
        f"{side}_feed_upcoming",
    ):
        items = schedule_inputs.get(key) or []
        if items:
            return items[:UPCOMING_FIXTURE_WINDOW]
    return []


def _monitor_future_summary(match: dict, side: str) -> str:
    # El resumen ya etiquetado con la competicion de cada partido manda: es el
    # mismo que lee el backend.
    etiquetado = str(match.get(f"future_{side}") or "").strip()
    if etiquetado:
        return etiquetado
    upcoming = _monitor_extract_upcoming(match, side)
    if not upcoming:
        return "sin calendario detectado"
    parts = []
    for item in upcoming[:5]:
        venue = "casa" if str(item.get("venue", "")).strip().lower() == "home" else "fuera"
        opponent = str(item.get("opponent", "")).strip() or "rival por confirmar"
        position = _safe_int(item.get("opponent_position"))
        position_text = f"{position}º" if position else "-"
        competition = _fixture_competition_label(item)
        suffix = position_text
        if competition and _is_high_importance_nonleague_fixture(item):
            suffix += f", {competition}"
        parts.append(f"{venue} vs {opponent} ({suffix})")
    return " | ".join(parts)


def _monitor_league_label(match: dict) -> str:
    structured_league = (
        ((match.get("structured_context") or {}).get("event_context") or {}).get("league")
        or ""
    )
    return _league_display_name(
        match.get("league", ""),
        str(match.get("league_name", "")).strip() or str(structured_league).strip(),
    )


def _fatiga_con_descanso(indice: dict, calendario: dict | None) -> dict:
    """Indice de fatiga con los dias de descanso y los partidos en 14 dias.

    El backend los ensena ("descanso local: 3 dias, 4 partidos en 14 dias");
    sin ellos solo veia "fatiga low", que no dice nada.
    """
    salida = dict(indice or {})
    calendario = calendario if isinstance(calendario, dict) else {}
    for clave in ("days_since_last_match", "matches_last_14_days", "rest_source"):
        if calendario.get(clave) is not None:
            salida[clave] = calendario[clave]
    return salida


def _positions_publishable(competition: dict) -> bool:
    reliability = (competition or {}).get("table_reliability") or {}
    if reliability:
        return bool(reliability.get("positions_usable"))
    # Snapshot antiguo sin el campo: se infiere de las jornadas disputadas.
    phase = (competition or {}).get("season_context_phase") or {}
    played = _safe_int(phase.get("played"), None)
    if played is None:
        return True
    return played >= TABLE_MIN_PLAYED_FOR_POSITIONS


def _monitor_match_payload(match: dict) -> dict:
    history = match.get("history_context") or {}
    analytics = match.get("analytics_context") or {}
    competition = match.get("competition_context") or {}
    structured = match.get("structured_context") or {}
    home_table = ((history.get("home") or {}).get("table") or {})
    away_table = ((history.get("away") or {}).get("table") or {})
    home_recent = ((history.get("home") or {}).get("recent_all") or {})
    away_recent = ((history.get("away") or {}).get("recent_all") or {})
    market = match.get("market_context") or {}
    referee = structured.get("referee_context") or {}
    referee_bias = _referee_analysis_summary(referee.get("season_analysis") or {})
    if not referee_bias:
        referee_bias = "sin historico arbitral fiable"
    briefing = match.get("focus_ai_briefing") or {}
    return {
        "slot": _monitor_slot_label(match),
        "local": match.get("local", ""),
        "visitante": match.get("visitante", ""),
        "league": _monitor_league_label(match),
        "league_key": match.get("league", ""),
        "league_source": match.get("league_source", ""),
        "kickoff": match.get("kickoff", ""),
        "bookmaker": match.get("bookmaker", ""),
        "odds": match.get("odds", {}),
        "odds_source": match.get("odds_source", ""),
        "odds_femenino": bool(match.get("odds_femenino")),
        "normalized_percent": market.get("normalized_percent", {}),
        "official_percent": (
            market.get("official_percent")
            or match.get("official_quiniela_percentages")
            or {}
        ),
        # La posicion solo se publica cuando la tabla tiene muestra: en las
        # primeras jornadas el puesto lo decide el desempate alfabetico.
        "home_table": {
            "position": home_table.get("position") if _positions_publishable(competition) else None,
            "points": home_table.get("points"),
            "form": home_recent.get("form", ""),
            "form_matches": home_recent.get("matches", 0),
        },
        "away_table": {
            "position": away_table.get("position") if _positions_publishable(competition) else None,
            "points": away_table.get("points"),
            "form": away_recent.get("form", ""),
            "form_matches": away_recent.get("matches", 0),
        },
        "pressure": {
            "home": analytics.get("home_pressure_index", {}),
            "away": analytics.get("away_pressure_index", {}),
        },
        "fatigue": {
            "home": _fatiga_con_descanso(analytics.get("home_fatigue_index", {}), (match.get("schedule_context") or {}).get("home")),
            "away": _fatiga_con_descanso(analytics.get("away_fatigue_index", {}), (match.get("schedule_context") or {}).get("away")),
        },
        "competitive_context": {
            "season_context_phase": competition.get("season_context_phase", {}),
            "competitive_stakes_label": competition.get("competitive_stakes_label", ""),
            "direct_rivalry": competition.get("direct_rivalry", {}),
            "home_objective": competition.get("home_objective", {}),
            "away_objective": competition.get("away_objective", {}),
            "home_must_win_index": analytics.get("home_must_win_index", 0),
            "away_must_win_index": analytics.get("away_must_win_index", 0),
            "home_must_not_lose_index": analytics.get("home_must_not_lose_index", 0),
            "away_must_not_lose_index": analytics.get("away_must_not_lose_index", 0),
            "direct_rivalry_index": analytics.get("direct_rivalry_index", 0),
            "home_rotation_context": competition.get("home_rotation_context", {}),
            "away_rotation_context": competition.get("away_rotation_context", {}),
            "table_reliability": competition.get("table_reliability", {}),
            "season_preview": competition.get("season_preview", {}),
            "season_transition": competition.get("season_transition", {}),
        },
        "travel_km": _safe_float((match.get("travel_context") or {}).get("distance_km")),
        "weather": {
            "temperature_c": _safe_float((match.get("weather_context") or {}).get("temperature_c")),
            "precipitation_probability": _safe_int(
                (match.get("weather_context") or {}).get("precipitation_probability")
            ),
            "wind_speed_kmh": _safe_float((match.get("weather_context") or {}).get("wind_speed_kmh")),
        },
        "referee": {
            "name": referee.get("assigned_referee", "") or "no confirmado",
            "bias_summary": referee_bias,
        },
        "future_home": _monitor_future_summary(match, "home"),
        "future_away": _monitor_future_summary(match, "away"),
        "history_quality": history.get("table_quality", {}),
        "availability": {
            "home": (structured.get("injury_context") or {}).get("home_team", {}),
            "away": (structured.get("injury_context") or {}).get("away_team", {}),
        },
        "context_updated_at": structured.get("updated_at", ""),
        "data_confidence": briefing.get("calidad_datos") or _match_data_confidence(match),
        "briefing_excerpt": _briefing_excerpt_from_dict(briefing),
        "analysis_ready": bool(briefing),
    }


def _select_monitor_jornadas(quiniela_jornadas: list[dict]) -> list[dict]:
    if not quiniela_jornadas:
        return []
    current = next((j for j in quiniela_jornadas if j.get("is_current")), None)
    selected = []
    if current:
        selected.append(current)
        current_num = _safe_int(current.get("jornada"), 0) or 0
        future_jornadas = sorted(
            [
                jornada
                for jornada in quiniela_jornadas
                if (_safe_int(jornada.get("jornada"), 0) or 0) > current_num
            ],
            key=lambda item: _safe_int(item.get("jornada"), 9999) or 9999,
        )
        previous_jornadas = sorted(
            [
                jornada
                for jornada in quiniela_jornadas
                if (_safe_int(jornada.get("jornada"), 0) or 0) < current_num
            ],
            key=lambda item: _safe_int(item.get("jornada"), 0) or 0,
            reverse=True,
        )
        selected.extend(future_jornadas)
        selected.extend(previous_jornadas)
    if not selected:
        selected = sorted(
            quiniela_jornadas,
            key=lambda item: _safe_int(item.get("jornada"), 0) or 0,
            reverse=True,
        )
    seen = set()
    deduped = []
    for jornada in selected:
        jornada_num = _safe_int(jornada.get("jornada"))
        if not jornada_num or jornada_num in seen:
            continue
        seen.add(jornada_num)
        deduped.append(jornada)
    return deduped[:MONITOR_PUBLIC_JORNADAS]


def _build_monitor_public_jornadas(status_payload: dict) -> list[dict]:
    jornadas = _select_monitor_jornadas(status_payload.get("quiniela_jornadas") or [])
    public_jornadas = []
    for jornada in jornadas:
        public_jornadas.append(
            {
                "jornada": jornada.get("jornada"),
                "label": jornada.get("label") or f"Jornada {jornada.get('jornada')}",
                "is_current": bool(jornada.get("is_current")),
                "source": jornada.get("source", ""),
                "kickoff_from": jornada.get("kickoff_from", ""),
                "kickoff_to": jornada.get("kickoff_to", ""),
                "history_only": bool(jornada.get("history_only")),
                "matches": [_monitor_match_payload(match) for match in (jornada.get("matches") or [])],
            }
        )
    return public_jornadas


def _html_escape(value: object) -> str:
    text = str(value if value is not None else "")
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def _bullet_list_html(items: list[str]) -> str:
    valid_items = [item for item in items if str(item).strip()]
    if not valid_items:
        return "<li>Sin datos relevantes.</li>"
    return "".join(f"<li>{_html_escape(item)}</li>" for item in valid_items)


def _render_match_news_html(items: list[dict], limit: int = 5) -> str:
    rows = []
    for item in items[:limit]:
        title = str(item.get("title", "")).strip()
        if not title:
            continue
        source = str(item.get("source", "")).strip()
        rows.append(f"{title} [{source}]".strip())
    return _bullet_list_html(rows)


def _render_focus_match_detail(match: dict) -> str:
    market = (match.get("market_context") or {}).get("normalized_percent", {})
    odds = match.get("odds") or {}
    weather = match.get("weather_context") or {}
    travel = match.get("travel_context") or {}
    schedule = match.get("schedule_context") or {}
    history = match.get("history_context") or {}
    competition = match.get("competition_context") or {}
    analytics = match.get("analytics_context") or {}
    structured = match.get("structured_context") or {}
    injury_context = structured.get("injury_context") or {}
    referee_context = structured.get("referee_context") or {}
    referee_analysis = referee_context.get("season_analysis") or {}
    event_context = structured.get("event_context") or {}
    home_focus_news = (match.get("home_team_context") or {}).get("focus_news", {}).get("items", [])
    away_focus_news = (match.get("away_team_context") or {}).get("focus_news", {}).get("items", [])
    home_focus_signals = (match.get("home_team_context") or {}).get("focus_news", {}).get("signals", {})
    away_focus_signals = (match.get("away_team_context") or {}).get("focus_news", {}).get("signals", {})
    home_media_news = (match.get("home_team_context") or {}).get("media_news", {}).get("items", [])
    away_media_news = (match.get("away_team_context") or {}).get("media_news", {}).get("items", [])
    home_focus_signals = (match.get("home_team_context") or {}).get("focus_news", {}).get("signals", {})
    away_focus_signals = (match.get("away_team_context") or {}).get("focus_news", {}).get("signals", {})
    home_official = (match.get("home_team_context") or {}).get("official_site", {}).get("items", [])
    away_official = (match.get("away_team_context") or {}).get("official_site", {}).get("items", [])
    match_news = (match.get("match_news_context") or {}).get("items", [])
    referee = referee_context.get("assigned_referee", "") or "No confirmado"
    home_table = ((history.get("home") or {}).get("table") or {})
    away_table = ((history.get("away") or {}).get("table") or {})
    home_recent = ((history.get("home") or {}).get("recent_all") or {})
    away_recent = ((history.get("away") or {}).get("recent_all") or {})
    h2h = history.get("head_to_head") or {}
    home_relegation = competition.get("home_relegation") or {}
    away_relegation = competition.get("away_relegation") or {}
    home_upcoming = competition.get("home_upcoming") or []
    away_upcoming = competition.get("away_upcoming") or []
    home_pressure = analytics.get("home_pressure_index") or {}
    away_pressure = analytics.get("away_pressure_index") or {}
    home_fatigue = analytics.get("home_fatigue_index") or {}
    away_fatigue = analytics.get("away_fatigue_index") or {}
    home_rolling = analytics.get("home_rolling") or {}
    away_rolling = analytics.get("away_rolling") or {}
    digest = ", ".join(match.get("focus_digest") or []) or "sin alertas fuertes"
    slot_chips = "".join(
        f"<span class='chip chip-soft'>{_html_escape(label)}</span>"
        for label in _quiniela_slot_labels(match)
    )
    home_injuries = [
        f"{item.get('player_name') or 'Jugador sin identificar'} ({item.get('status', 'watch')})"
        for item in (injury_context.get("home_team") or {}).get("items", [])[:8]
    ]
    away_injuries = [
        f"{item.get('player_name') or 'Jugador sin identificar'} ({item.get('status', 'watch')})"
        for item in (injury_context.get("away_team") or {}).get("items", [])[:8]
    ]
    return f"""
    <details class="match-detail">
      <summary>
        <span class="match-title">{_html_escape(match.get('local', ''))} vs {_html_escape(match.get('visitante', ''))}</span>
        <span class="match-sub">{_html_escape(match.get('league', ''))} | {_html_escape(digest)}</span>
        <span class="chips">{slot_chips}</span>
      </summary>
      <div class="match-detail-body">
        <div class="detail-grid">
          <div class="detail-card">
            <h3>Mercado y cuotas</h3>
            <ul>
              <li>Cuotas: 1={_html_escape(odds.get('1', '-'))}, X={_html_escape(odds.get('X', '-'))}, 2={_html_escape(odds.get('2', '-'))}</li>
              <li>Probabilidad base: 1={_html_escape(market.get('1', '-'))}%, X={_html_escape(market.get('X', '-'))}%, 2={_html_escape(market.get('2', '-'))}%</li>
              <li>Porcentaje oficial quiniela: {_html_escape(_official_quiniela_percentages_line(match))}</li>
              <li>Bookmaker: {_html_escape(match.get('bookmaker', '-') or '-')}</li>
              <li>Round/evento: {_html_escape(event_context.get('round', '-') or '-')} | sede {_html_escape(event_context.get('venue', '-') or '-')}</li>
            </ul>
          </div>
          <div class="detail-card">
            <h3>Tabla y objetivo</h3>
            <ul>
              <li>{_html_escape(_competitive_context_line(match.get('local', ''), home_table, home_relegation, competition.get('home_objective') or {}))}</li>
              <li>{_html_escape(_competitive_context_line(match.get('visitante', ''), away_table, away_relegation, competition.get('away_objective') or {}))}</li>
              <li>Forma ultimos 5: {_html_escape(home_recent.get('form', '-'))} ({_html_escape(home_recent.get('points', '-'))} pts) / {_html_escape(away_recent.get('form', '-'))} ({_html_escape(away_recent.get('points', '-'))} pts)</li>
              <li>Indice de presion: {_html_escape(home_pressure.get('score', '-'))} / {_html_escape(away_pressure.get('score', '-'))}</li>
              <li>ELO: {_html_escape(analytics.get('home_elo', '-'))} / {_html_escape(analytics.get('away_elo', '-'))}</li>
              <li>H2H: {_html_escape(h2h.get('meetings', 0))} cruces, local {_html_escape(h2h.get('home_team_wins', 0))}, visitante {_html_escape(h2h.get('away_team_wins', 0))}, empates {_html_escape(h2h.get('draws', 0))}</li>
            </ul>
          </div>
          <div class="detail-card">
            <h3>Clima, viaje y carga</h3>
            <ul>
              <li>Clima: {_html_escape(weather.get('temperature_c', '-'))} C, lluvia {_html_escape(weather.get('precipitation_probability', '-'))}%, viento {_html_escape(weather.get('wind_speed_kmh', '-'))} km/h</li>
              <li>Riesgo clima: {_html_escape(match.get('match_signals', {}).get('weather_risk', 'unknown'))}</li>
              <li>Viaje visitante: {_html_escape(travel.get('distance_km', '-'))} km ({_html_escape(travel.get('distance_bucket', 'unknown'))})</li>
              <li>Descanso local/visitante: {_html_escape(schedule.get('home', {}).get('days_since_last_match', '-'))} / {_html_escape(schedule.get('away', {}).get('days_since_last_match', '-'))} dias</li>
              <li>Partidos ultimos 14 dias: {_html_escape(schedule.get('home', {}).get('matches_last_14_days', '-'))} / {_html_escape(schedule.get('away', {}).get('matches_last_14_days', '-'))}</li>
              <li>Indice de fatiga: {_html_escape(home_fatigue.get('score', '-'))} / {_html_escape(away_fatigue.get('score', '-'))}</li>
            </ul>
          </div>
          <div class="detail-card">
            <h3>Arbitro y contexto oficial</h3>
            <ul>
              <li>Arbitro: {_html_escape(referee)}</li>
              <li>Cuarto arbitro: {_html_escape(referee_context.get('fourth_official', '-') or '-')}</li>
              <li>VAR / AVAR: {_html_escape(referee_context.get('var_referee', '-') or '-')} / {_html_escape(referee_context.get('avar_referee', '-') or '-')}</li>
              <li>Fuente arbitral: {_html_escape(referee_context.get('source', '-') or '-')}</li>
              <li>Historico arbitral: {_html_escape(_referee_analysis_summary(referee_analysis))}</li>
              <li>Bajas estructuradas: {_html_escape((injury_context.get('home_team') or {}).get('count', 0))} / {_html_escape((injury_context.get('away_team') or {}).get('count', 0))}</li>
            </ul>
          </div>
        </div>
        <div class="detail-grid three">
          <div class="detail-card">
            <h3>Proximos {UPCOMING_FIXTURE_WINDOW} partidos { _html_escape(match.get('local', '')) }</h3>
            <ul>{_render_fixture_list_html_deep(home_upcoming, UPCOMING_FIXTURE_WINDOW)}</ul>
            <p class="mini-title">{_html_escape(_future_window_summary(competition.get('home_future_difficulty') or {}))}</p>
          </div>
          <div class="detail-card">
            <h3>Proximos {UPCOMING_FIXTURE_WINDOW} partidos { _html_escape(match.get('visitante', '')) }</h3>
            <ul>{_render_fixture_list_html_deep(away_upcoming, UPCOMING_FIXTURE_WINDOW)}</ul>
            <p class="mini-title">{_html_escape(_future_window_summary(competition.get('away_future_difficulty') or {}))}</p>
          </div>
          <div class="detail-card">
            <h3>Noticias del cruce</h3>
            <ul>{_render_match_news_html(match_news, 8)}</ul>
          </div>
        </div>
        <div class="detail-grid three">
          <div class="detail-card">
            <h3>Medias moviles { _html_escape(match.get('local', '')) }</h3>
            <ul>
              <li>Goles 5/10/15: {_html_escape((home_rolling.get('5') or {}).get('avg_goals_for', '-'))} / {_html_escape((home_rolling.get('10') or {}).get('avg_goals_for', '-'))} / {_html_escape((home_rolling.get('15') or {}).get('avg_goals_for', '-'))}</li>
              <li>Encajados 5/10/15: {_html_escape((home_rolling.get('5') or {}).get('avg_goals_against', '-'))} / {_html_escape((home_rolling.get('10') or {}).get('avg_goals_against', '-'))} / {_html_escape((home_rolling.get('15') or {}).get('avg_goals_against', '-'))}</li>
              <li>Tiros a puerta 5/10/15: {_html_escape((home_rolling.get('5') or {}).get('avg_shots_on_target_for', '-'))} / {_html_escape((home_rolling.get('10') or {}).get('avg_shots_on_target_for', '-'))} / {_html_escape((home_rolling.get('15') or {}).get('avg_shots_on_target_for', '-'))}</li>
            </ul>
          </div>
          <div class="detail-card">
            <h3>Medias moviles { _html_escape(match.get('visitante', '')) }</h3>
            <ul>
              <li>Goles 5/10/15: {_html_escape((away_rolling.get('5') or {}).get('avg_goals_for', '-'))} / {_html_escape((away_rolling.get('10') or {}).get('avg_goals_for', '-'))} / {_html_escape((away_rolling.get('15') or {}).get('avg_goals_for', '-'))}</li>
              <li>Encajados 5/10/15: {_html_escape((away_rolling.get('5') or {}).get('avg_goals_against', '-'))} / {_html_escape((away_rolling.get('10') or {}).get('avg_goals_against', '-'))} / {_html_escape((away_rolling.get('15') or {}).get('avg_goals_against', '-'))}</li>
              <li>Tiros a puerta 5/10/15: {_html_escape((away_rolling.get('5') or {}).get('avg_shots_on_target_for', '-'))} / {_html_escape((away_rolling.get('10') or {}).get('avg_shots_on_target_for', '-'))} / {_html_escape((away_rolling.get('15') or {}).get('avg_shots_on_target_for', '-'))}</li>
            </ul>
          </div>
          <div class="detail-card">
            <h3>Lectura predictiva</h3>
            <ul>
              <li>Presion local/visitante: {_html_escape(home_pressure.get('label', '-'))} / {_html_escape(away_pressure.get('label', '-'))}</li>
              <li>Fatiga local/visitante: {_html_escape(home_fatigue.get('label', '-'))} / {_html_escape(away_fatigue.get('label', '-'))}</li>
              <li>Dificultad calendario: {_html_escape((competition.get('home_future_difficulty') or {}).get('difficulty_index', '-'))} / {_html_escape((competition.get('away_future_difficulty') or {}).get('difficulty_index', '-'))}</li>
            </ul>
          </div>
        </div>
        <div class="detail-grid three">
          <div class="detail-card">
            <h3>Web oficial { _html_escape(match.get('local', '')) }</h3>
            <ul>{_render_match_news_html(home_official, 6)}</ul>
          </div>
          <div class="detail-card">
            <h3>Web oficial { _html_escape(match.get('visitante', '')) }</h3>
            <ul>{_render_match_news_html(away_official, 6)}</ul>
          </div>
          <div class="detail-card">
            <h3>Noticias personalizadas</h3>
            <div class="mini-two">
              <div>
                <div class="mini-title">{_html_escape(match.get('local', ''))}</div>
                <ul>{_render_match_news_html(home_focus_news, 6)}</ul>
              </div>
              <div>
                <div class="mini-title">{_html_escape(match.get('visitante', ''))}</div>
                <ul>{_render_match_news_html(away_focus_news, 6)}</ul>
              </div>
            </div>
          </div>
        </div>
        <div class="detail-grid three">
          <div class="detail-card">
            <h3>Prensa local { _html_escape(match.get('local', '')) }</h3>
            <ul>{_render_match_news_html(home_media_news, 6)}</ul>
          </div>
          <div class="detail-card">
            <h3>Prensa local { _html_escape(match.get('visitante', '')) }</h3>
            <ul>{_render_match_news_html(away_media_news, 6)}</ul>
          </div>
          <div class="detail-card">
            <h3>Lectura de necesidad</h3>
            <ul>
              <li>Presion numerica: {_html_escape(home_pressure.get('score', '-'))} / {_html_escape(away_pressure.get('score', '-'))}</li>
              <li>Fatiga numerica: {_html_escape(home_fatigue.get('score', '-'))} / {_html_escape(away_fatigue.get('score', '-'))}</li>
              <li>Dificultad futura: {_html_escape((competition.get('home_future_difficulty') or {}).get('difficulty_index', '-'))} / {_html_escape((competition.get('away_future_difficulty') or {}).get('difficulty_index', '-'))}</li>
            </ul>
          </div>
        </div>
        <div class="detail-grid two-strong">
          <div class="detail-card">
            <h3>Bajas detectadas</h3>
            <div class="mini-two">
              <div>
                <div class="mini-title">{_html_escape(match.get('local', ''))}</div>
                <ul>{_bullet_list_html(home_injuries)}</ul>
              </div>
              <div>
                <div class="mini-title">{_html_escape(match.get('visitante', ''))}</div>
                <ul>{_bullet_list_html(away_injuries)}</ul>
              </div>
            </div>
          </div>
          <div class="detail-card">
            <h3>Bloque que recibe la IA</h3>
            <pre class="briefing">{_html_escape(json.dumps(match.get('focus_ai_briefing') or {}, ensure_ascii=False, indent=2))}</pre>
          </div>
        </div>
      </div>
    </details>
    """


def _render_jornada_block(jornada: dict) -> str:
    rows = ""
    for match in jornada.get("matches", []):
        market = (match.get("market_context") or {}).get("normalized_percent", {})
        history = match.get("history_context") or {}
        competition = match.get("competition_context") or {}
        structured = match.get("structured_context") or {}
        home_table = ((history.get("home") or {}).get("table") or {})
        away_table = ((history.get("away") or {}).get("table") or {})
        home_relegation = competition.get("home_relegation") or {}
        away_relegation = competition.get("away_relegation") or {}
        referee_name = (structured.get("referee_context") or {}).get("assigned_referee", "") or "-"
        slot = next(
            (
                current
                for current in (match.get("quiniela_slots") or [])
                if current.get("jornada") == jornada.get("jornada")
            ),
            {},
        )
        slot_label = f"{slot.get('position', '-')}"
        if slot.get("pleno15"):
            slot_label += " P15"
        rows += (
            "<tr>"
            f"<td>{_html_escape(slot_label)}</td>"
            f"<td>{_html_escape(match.get('local', ''))} vs {_html_escape(match.get('visitante', ''))}</td>"
            f"<td>{_html_escape(match.get('league', ''))}</td>"
            f"<td>1:{_html_escape(market.get('1', '-'))} X:{_html_escape(market.get('X', '-'))} 2:{_html_escape(market.get('2', '-'))}</td>"
            f"<td>{_html_escape(home_table.get('position', '-'))}º / {_html_escape(home_table.get('points', '-'))} pts · gap {_html_escape(home_relegation.get('gap_to_drop_zone', '-'))}</td>"
            f"<td>{_html_escape(away_table.get('position', '-'))}º / {_html_escape(away_table.get('points', '-'))} pts · gap {_html_escape(away_relegation.get('gap_to_drop_zone', '-'))}</td>"
            f"<td>{_html_escape(referee_name)}</td>"
            "</tr>"
        )
    unmatched = jornada.get("unmatched_slots") or []
    unmatched_html = ""
    if unmatched:
        unmatched_rows = "".join(
            f"<li>{_html_escape(slot.get('position', '-'))}. {_html_escape(slot.get('local', ''))} vs {_html_escape(slot.get('visitante', ''))}</li>"
            for slot in unmatched
        )
        unmatched_html = f"""
        <div class="detail-card">
          <h3>Slots oficiales pendientes de casar con el feed</h3>
          <ul>{unmatched_rows}</ul>
        </div>
        """
    detail_blocks = "".join(_render_focus_match_detail(match) for match in jornada.get("matches", []))
    jornada_anchor = f"jornada-{_html_escape(jornada.get('jornada', 'sin-numero'))}"
    return f"""
    <div class="section jornada-section" id="{jornada_anchor}">
      <div class="jornada-header">
        <div>
          <h2>{_html_escape(jornada.get('label', 'Jornada'))}</h2>
          <div class="meta">
            Fuente: <a href="{_html_escape(jornada.get('source_url', ''))}">{_html_escape(jornada.get('source', ''))}</a> |
            Partidos resueltos: {_html_escape(len(jornada.get('matches', [])))} |
            Slots pendientes: {_html_escape(len(unmatched))}
          </div>
        </div>
        <div class="chips">
          <span class="chip chip-soft">Desde {_html_escape(jornada.get('kickoff_from', '-') or '-')}</span>
          <span class="chip chip-soft">Hasta {_html_escape(jornada.get('kickoff_to', '-') or '-')}</span>
        </div>
      </div>
      <table>
        <thead>
          <tr><th>Slot</th><th>Partido</th><th>Liga</th><th>Mercado</th><th>Local</th><th>Visitante</th><th>Arbitro</th></tr>
        </thead>
        <tbody>
          {rows}
        </tbody>
      </table>
      {unmatched_html}
      <div class="detail-stack">
        {detail_blocks}
      </div>
    </div>
    """


def _build_status_html(status_payload: dict) -> str:
    coverage = status_payload.get("coverage") or {}
    structured = status_payload.get("structured_db_summary") or {}
    competition_headlines = status_payload.get("competition_headlines") or {}
    context_sources = status_payload.get("context_sources") or []
    focus_matches = status_payload.get("focus_matches") or []
    quiniela_jornadas = status_payload.get("quiniela_jornadas") or []
    last_runs = status_payload.get("last_runs") or []
    ok = bool(status_payload.get("ok"))
    status_label = "OK" if ok else "ERROR"
    status_color = "#16a34a" if ok else "#dc2626"

    cards = [
        ("Partidos monitorizados", coverage.get("monitored_matches", 0)),
        ("Jornada actual", coverage.get("quiniela_current_jornada", "-")),
        ("Ultima oficial publicada", coverage.get("quiniela_latest_available_jornada", "-")),
        ("Partidos jornada actual", coverage.get("focus_matches", 0)),
        ("Partidos quiniela rastreados", coverage.get("tracked_quiniela_matches", 0)),
        ("Jornadas oficiales", coverage.get("quiniela_jornadas", 0)),
        ("Clima", coverage.get("weather_matches", 0)),
        ("Viajes", coverage.get("travel_matches", 0)),
        ("Historicos", coverage.get("history_matches", 0)),
        ("Arbitros estructurados", coverage.get("structured_referees", 0)),
        ("Fuentes sanas", f"{coverage.get('sources_ok', 0)}/{coverage.get('sources_total', 0)}"),
        ("Titulares frescos", coverage.get("fresh_headlines", 0)),
    ]
    cards_html = "".join(
        f"<div class='card'><div class='k'>{_html_escape(label)}</div><div class='v'>{_html_escape(value)}</div></div>"
        for label, value in cards
    )

    current_jornada_label = "Sin jornada oficial detectada"
    current_jornada_number = coverage.get("quiniela_current_jornada")
    latest_available_number = coverage.get("quiniela_latest_available_jornada")
    if current_jornada_number:
        current_jornada_label = f"Jornada actual {current_jornada_number}"
        if latest_available_number and latest_available_number != current_jornada_number:
            current_jornada_label += f" · siguiente publicada {latest_available_number}"
    elif latest_available_number:
        current_jornada_label = f"Ultima oficial publicada {latest_available_number}"
    jornada_nav_parts = []
    for jornada in quiniela_jornadas:
        jornada_number = jornada.get("jornada", "sin-numero")
        jornada_label = jornada.get("label") or f"Jornada {jornada_number}"
        jornada_nav_parts.append(
            f"<a class='chip chip-soft' href='#jornada-{_html_escape(jornada_number)}'>{_html_escape(jornada_label)}</a>"
        )
    jornada_nav = "".join(jornada_nav_parts) or "<span class='chip'>Sin jornadas detectadas</span>"

    source_rows = ""
    for source in context_sources:
        source_rows += (
            "<tr>"
            f"<td>{_html_escape(source.get('name', ''))}</td>"
            f"<td><a href='{_html_escape(source.get('url', ''))}'>{_html_escape(source.get('url', ''))}</a></td>"
            "</tr>"
        )

    headline_blocks = ""
    for league_key, payload in competition_headlines.items():
        items = payload.get("items", [])[:4]
        health = payload.get("source_health", [])
        items_html = "".join(
            f"<li><a href='{_html_escape(item.get('link', ''))}'>{_html_escape(item.get('title', ''))}</a>"
            f" <span>{_html_escape(item.get('source', ''))}</span></li>"
            for item in items
        ) or "<li>Sin titulares disponibles.</li>"
        health_html = "".join(
            f"<span class='chip {'chip-ok' if source.get('ok') else 'chip-bad'}'>{_html_escape(source.get('name', ''))}: {_html_escape(source.get('items', 0))}</span>"
            for source in health
        )
        headline_blocks += f"""
        <div class="section headline-block">
          <h2>{_html_escape(league_key)}</h2>
          <div class="chips">{health_html}</div>
          <ul class="headline-list">{items_html}</ul>
        </div>
        """

    focus_rows = ""
    for match in focus_matches[:15]:
        market = (match.get("market_context") or {}).get("normalized_percent", {})
        schedule = match.get("schedule_context") or {}
        competition = match.get("competition_context") or {}
        analytics = match.get("analytics_context") or {}
        home_relegation = competition.get("home_relegation") or {}
        away_relegation = competition.get("away_relegation") or {}
        referee_name = (match.get("structured_context") or {}).get("referee_context", {}).get(
            "assigned_referee", ""
        ) or "-"
        pressure = analytics.get("home_pressure_index", {}).get("score", "-")
        away_pressure = analytics.get("away_pressure_index", {}).get("score", "-")
        focus_rows += (
            "<tr>"
            f"<td>{_html_escape(match.get('local', ''))} vs {_html_escape(match.get('visitante', ''))}</td>"
            f"<td>{_html_escape(match.get('league', ''))}</td>"
            f"<td>1:{_html_escape(market.get('1', '-'))} X:{_html_escape(market.get('X', '-'))} 2:{_html_escape(market.get('2', '-'))}</td>"
            f"<td>{_html_escape(home_relegation.get('gap_to_drop_zone', '-'))} / {_html_escape(away_relegation.get('gap_to_drop_zone', '-'))}</td>"
            f"<td>L {_html_escape(schedule.get('home', {}).get('days_since_last_match', '-'))}d / "
            f"V {_html_escape(schedule.get('away', {}).get('days_since_last_match', '-'))}d</td>"
            f"<td>{_html_escape(referee_name)}</td>"
            f"<td>{_html_escape(pressure)} / {_html_escape(away_pressure)}</td>"
            "</tr>"
        )
    jornada_blocks = "".join(_render_jornada_block(jornada) for jornada in quiniela_jornadas)
    run_rows = "".join(
        "<tr>"
        f"<td>{_html_escape('OK' if run.get('ok') else 'ERROR')}</td>"
        f"<td>{_html_escape(_format_madrid_datetime(run.get('finished_at', '')))}</td>"
        f"<td>{_html_escape(run.get('duration_seconds', '-'))}</td>"
        f"<td>{_html_escape(run.get('current_jornada', '-'))}</td>"
        f"<td>{_html_escape(run.get('tracked_matches', '-'))}</td>"
        f"<td>{_html_escape(run.get('error', ''))}</td>"
        "</tr>"
        for run in last_runs[-8:]
    ) or "<tr><td colspan='6'>Sin historial reciente.</td></tr>"

    return f"""<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="{max(300, MONITOR_PUBLISH_MIN_SECONDS)}">
  <title>Panel QuiniAI</title>
  <style>
    :root {{
      --bg: #08111f;
      --panel: #0f1b2d;
      --panel-2: #13233a;
      --text: #e6f1ff;
      --muted: #99adc7;
      --accent: #22c55e;
      --warn: #f59e0b;
      --border: #20324d;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: Consolas, "Cascadia Code", monospace;
      color: var(--text);
      background:
        radial-gradient(circle at top left, rgba(34,197,94,.10), transparent 30%),
        radial-gradient(circle at bottom right, rgba(56,189,248,.10), transparent 28%),
        var(--bg);
      min-height: 100vh;
    }}
    .wrap {{ max-width: 1100px; margin: 0 auto; padding: 32px 20px 48px; }}
    .hero {{
      display: grid;
      gap: 16px;
      padding: 24px;
      border: 1px solid var(--border);
      background: linear-gradient(135deg, rgba(15,27,45,.96), rgba(19,35,58,.96));
      border-radius: 18px;
      box-shadow: 0 24px 80px rgba(0,0,0,.35);
    }}
    .hero-top {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      flex-wrap: wrap;
    }}
    h1 {{
      margin: 0;
      font-size: 32px;
      letter-spacing: 1px;
    }}
    .badge {{
      display: inline-flex;
      align-items: center;
      gap: 10px;
      padding: 10px 14px;
      border-radius: 999px;
      border: 1px solid rgba(255,255,255,.08);
      background: rgba(255,255,255,.04);
      color: white;
      font-weight: 700;
    }}
    .dot {{
      width: 12px;
      height: 12px;
      border-radius: 50%;
      background: {status_color};
      box-shadow: 0 0 16px {status_color};
    }}
    .sub {{
      color: var(--muted);
      line-height: 1.6;
      font-size: 15px;
    }}
    .grid {{
      margin-top: 24px;
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
      gap: 14px;
    }}
    .card {{
      padding: 16px;
      border: 1px solid var(--border);
      border-radius: 16px;
      background: rgba(255,255,255,.03);
    }}
    .k {{ color: var(--muted); font-size: 13px; margin-bottom: 8px; }}
    .v {{ font-size: 28px; font-weight: 800; }}
    .section {{
      margin-top: 24px;
      padding: 22px;
      border: 1px solid var(--border);
      border-radius: 18px;
      background: rgba(255,255,255,.025);
    }}
    .headline-block {{ margin-top: 0; }}
    h2 {{ margin: 0 0 14px; font-size: 20px; }}
    ul {{ margin: 0; padding-left: 18px; color: var(--muted); line-height: 1.7; }}
    .headline-list li {{ margin-bottom: 8px; }}
    .headline-list a {{ color: #dbeafe; text-decoration: none; }}
    .headline-list span {{ color: var(--warn); font-size: 12px; margin-left: 8px; }}
    .focus {{
      font-size: 18px;
      font-weight: 700;
      color: #f8fafc;
    }}
    .focus span {{
      display: inline-block;
      margin-left: 10px;
      color: var(--warn);
      font-size: 13px;
      font-weight: 600;
    }}
    .meta {{
      margin-top: 10px;
      color: var(--muted);
      font-size: 13px;
    }}
    .two {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
      gap: 18px;
      margin-top: 24px;
    }}
    code {{
      color: #86efac;
      background: rgba(255,255,255,.03);
      padding: 2px 6px;
      border-radius: 6px;
    }}
    .chips {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }}
    .chip {{
      padding: 6px 10px;
      border-radius: 999px;
      font-size: 12px;
      border: 1px solid var(--border);
      background: rgba(255,255,255,.04);
      color: var(--muted);
    }}
    .chip-ok {{ color: #bbf7d0; }}
    .chip-bad {{ color: #fecaca; }}
    .chip-soft {{ color: #bfdbfe; }}
    .match-detail {{
      margin-top: 14px;
      border: 1px solid rgba(255,255,255,.08);
      border-radius: 16px;
      background: rgba(255,255,255,.025);
      overflow: hidden;
    }}
    .match-detail summary {{
      list-style: none;
      cursor: pointer;
      padding: 18px 20px;
      display: grid;
      gap: 6px;
      background: linear-gradient(180deg, rgba(255,255,255,.03), rgba(255,255,255,.01));
    }}
    .match-detail summary::-webkit-details-marker {{ display: none; }}
    .match-title {{
      font-size: 18px;
      font-weight: 800;
      color: #f8fafc;
    }}
    .match-sub {{
      color: var(--muted);
      font-size: 13px;
    }}
    .match-detail-body {{
      padding: 0 20px 20px;
    }}
    .detail-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 14px;
      margin-top: 14px;
    }}
    .detail-grid.three {{
      grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
    }}
    .detail-grid.two-strong {{
      grid-template-columns: minmax(260px, 1fr) minmax(360px, 1.4fr);
    }}
    .detail-card {{
      padding: 16px;
      border: 1px solid rgba(255,255,255,.06);
      border-radius: 14px;
      background: rgba(255,255,255,.03);
    }}
    .detail-card h3 {{
      margin: 0 0 10px;
      font-size: 15px;
      color: #dbeafe;
    }}
    .jornada-header {{
      display: flex;
      justify-content: space-between;
      align-items: flex-start;
      gap: 16px;
      flex-wrap: wrap;
      margin-bottom: 14px;
    }}
    .detail-stack {{ margin-top: 18px; }}
    .mini-two {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 12px;
    }}
    .mini-title {{
      color: #f8fafc;
      font-size: 13px;
      font-weight: 700;
      margin-bottom: 8px;
    }}
    .briefing {{
      white-space: pre-wrap;
      margin: 0;
      font-family: Consolas, "Cascadia Code", monospace;
      font-size: 12px;
      line-height: 1.6;
      color: #dbeafe;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 14px;
    }}
    td, th {{
      text-align: left;
      padding: 10px 12px;
      border-top: 1px solid rgba(255,255,255,.06);
      vertical-align: top;
    }}
    th {{ color: var(--muted); font-weight: 600; }}
    a {{ color: #93c5fd; text-decoration: none; }}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="hero">
      <div class="hero-top">
        <h1>QUINIAI WORKER</h1>
        <div class="badge"><span class="dot"></span> Estado: {status_label}</div>
      </div>
      <div class="sub">
        Ultimo snapshot correcto: <strong>{_html_escape(_format_madrid_datetime(status_payload.get("snapshot_generated_at", "")))}</strong><br>
        Hora tecnica UTC: <strong>{_html_escape(status_payload.get("snapshot_generated_at", ""))}</strong><br>
        Intervalo de actualizacion: <strong>{_html_escape(status_payload.get("poll_seconds", ""))}</strong> segundos<br>
        Este worker sigue la <strong>quiniela oficial via Eduardo Losilla</strong>, agrupa partidos por jornadas, enriquece cada cruce con contexto externo y guarda una ventana rodante de jornadas para que no desaparezcan al terminar los partidos.
      </div>
      <div class="grid">{cards_html}</div>
    </div>

    <div class="two">
      <div class="section">
        <h2>Que hace exactamente</h2>
        <ul>
          <li>Lee cuotas y feed de partidos actuales.</li>
          <li>Sigue jornadas oficiales de quiniela y mete tambien partidos ingleses o de Segunda cuando entren en esa jornada.</li>
          <li>Busca noticias, clima, viajes, historicos, lesiones, web oficial y arbitros cuando hay fuente gratuita fiable.</li>
          <li>Guarda una ventana rodante de jornadas en <code>quiniela_jornadas</code> para no perder partidos ya jugados.</li>
          <li>Actualiza una base estructurada local y borra partidos viejos que ya no interesan.</li>
          <li>Sube todo el contexto a <code>/admin/ia-feed</code>.</li>
        </ul>
      </div>

      <div class="section">
        <h2>Como usarlo</h2>
        <ul>
          <li>Para verlo todo bonito: doble clic en <code>Abrir Panel QuiniAI.cmd</code>.</li>
          <li>Para arrancarlo manualmente con consola visual: doble clic en <code>Iniciar QuiniAI Worker.cmd</code>.</li>
          <li>Para revisar si va bien: doble clic en <code>Ver Salud QuiniAI.cmd</code>.</li>
          <li>Arranque manual: abre una terminal en la carpeta de la app y ejecuta el worker cuando lo necesites.</li>
        </ul>
      </div>
    </div>

    <div class="section">
      <h2>Jornada actual</h2>
      <div class="focus">{_html_escape(current_jornada_label)}</div>
      <div class="meta">
        Equipos en base estructurada: {_html_escape(structured.get("teams", 0))} |
        Partidos vivos en base estructurada: {_html_escape(structured.get("matches", 0))} |
        Arbitros detectados: {_html_escape(structured.get("referees", 0))} |
        Slots oficiales sin casar: {_html_escape(coverage.get("quiniela_unmatched_slots", 0))}
      </div>
    </div>

    <div class="section">
      <h2>Ir Directo A Jornadas</h2>
      <div class="chips">{jornada_nav}</div>
    </div>

    <div class="section">
      <h2>Fuentes integradas</h2>
      <table>
        <thead>
          <tr><th>Fuente</th><th>URL</th></tr>
        </thead>
        <tbody>
          {source_rows}
        </tbody>
      </table>
    </div>

    <div class="section">
      <h2>Historial de ejecuciones</h2>
      <table>
        <thead>
          <tr><th>Estado</th><th>Terminó</th><th>Segundos</th><th>Jornada</th><th>Partidos</th><th>Error</th></tr>
        </thead>
        <tbody>
          {run_rows}
        </tbody>
      </table>
      <div class="meta">
        Log worker: {_html_escape(str(WORKER_LOG_PATH))} |
        Log supervisor: {_html_escape(str(SUPERVISOR_LOG_PATH))}
      </div>
    </div>

    <div class="section">
      <h2>Resumen de la jornada actual</h2>
      <table>
        <thead>
          <tr><th>Partido</th><th>Liga</th><th>Mercado</th><th>Gap descenso</th><th>Descanso</th><th>Arbitro</th><th>Indice presion</th></tr>
        </thead>
        <tbody>
          {focus_rows}
        </tbody>
      </table>
    </div>

    {jornada_blocks}

    <div class="section">
      <h2>Titulares por competicion</h2>
      <div class="two">
        {headline_blocks}
      </div>
    </div>
  </div>
</body>
</html>"""


def _build_monitor_web_html() -> str:
    return """<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>QuiniAI Monitor</title>
  <style>
    :root{--bg:#07101d;--panel:#122033;--panel2:#182b44;--text:#eef6ff;--muted:#96aac4;--ok:#22c55e;--warn:#f59e0b;--bad:#ef4444;--border:#243754;--accent:#38bdf8}
    *{box-sizing:border-box} body{margin:0;font-family:Consolas,\"Cascadia Code\",monospace;background:radial-gradient(circle at top right,rgba(34,197,94,.12),transparent 28%),radial-gradient(circle at bottom left,rgba(56,189,248,.12),transparent 32%),var(--bg);color:var(--text)}
    .wrap{max-width:980px;margin:0 auto;padding:20px}
    .hero,.panel{background:linear-gradient(180deg,var(--panel),var(--panel2));border:1px solid var(--border);border-radius:18px;box-shadow:0 20px 60px rgba(0,0,0,.28)}
    .hero{padding:22px}.top{display:flex;justify-content:space-between;align-items:center;gap:16px;flex-wrap:wrap}
    h1,h2{margin:0} h1{font-size:28px} h2{font-size:18px;margin-bottom:12px}
    .muted{color:var(--muted);line-height:1.5}
    .badge{display:inline-flex;align-items:center;gap:10px;padding:10px 14px;border-radius:999px;background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.08);font-weight:700}
    .dot{width:12px;height:12px;border-radius:50%;background:var(--ok);box-shadow:0 0 14px var(--ok)}
    .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-top:18px}
    .card{padding:14px;border:1px solid var(--border);border-radius:14px;background:rgba(255,255,255,.03)}
    .k{font-size:12px;color:var(--muted);text-transform:uppercase}.v{font-size:28px;font-weight:800;margin-top:8px}
    .stack{display:grid;gap:16px;margin-top:18px}.panel{padding:18px}
    table{width:100%;border-collapse:collapse;font-size:14px} th,td{padding:10px 8px;border-bottom:1px solid rgba(255,255,255,.08);text-align:left;vertical-align:top}
    .chips{display:flex;gap:8px;flex-wrap:wrap}.chip{padding:7px 10px;border-radius:999px;background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.08);font-size:12px}
    .ok{color:var(--ok)} .warn{color:var(--warn)} .bad{color:var(--bad)}
    .jornada{border:1px solid var(--border);border-radius:16px;background:rgba(255,255,255,.03);margin-top:14px;overflow:hidden}
    .jornada summary{cursor:pointer;list-style:none;padding:16px 18px;font-weight:700;display:flex;justify-content:space-between;align-items:center;gap:12px}
    .jornada summary::-webkit-details-marker{display:none}
    .jornada-body{padding:0 18px 18px}
    .match{border:1px solid rgba(255,255,255,.08);border-radius:14px;padding:14px;background:rgba(0,0,0,.12);margin-top:12px}
    .match-head{display:flex;justify-content:space-between;gap:12px;align-items:flex-start;flex-wrap:wrap}
    .match-title{font-size:16px;font-weight:700}
    .mini{font-size:12px;color:var(--muted);line-height:1.5}
    .line{margin-top:8px;font-size:13px;line-height:1.5}
    .line strong{color:var(--accent)}
    .brief{white-space:pre-wrap;font-size:12px;line-height:1.45;margin-top:10px;padding:10px;border-radius:12px;background:rgba(255,255,255,.03);border:1px solid rgba(255,255,255,.06)}
    .pestanas{display:flex;gap:8px;margin-bottom:16px;flex-wrap:wrap}
    .pestanas button{font:inherit;font-size:14px;font-weight:700;padding:9px 18px;border-radius:999px;
      border:1px solid var(--border);background:rgba(255,255,255,.04);color:var(--muted);cursor:pointer}
    .pestanas button:hover{color:var(--text)}
    .pestanas button[aria-selected="true"]{background:var(--accent);border-color:var(--accent);color:#04121f}
    .wrap.ancho{max-width:1460px}
    .marco-panel{border:1px solid var(--border);border-radius:18px;overflow:hidden;
      background:var(--panel);box-shadow:0 20px 60px rgba(0,0,0,.28)}
    .marco-panel iframe{display:block;width:100%;height:calc(100vh - 150px);min-height:560px;border:0}
    .nota-panel{color:var(--muted);font-size:12px;line-height:1.5;margin:10px 2px 0}
    .nota-panel a{color:var(--accent)}
    @media (max-width:640px){.v{font-size:24px}table{font-size:12px}.match-title{font-size:15px}}
  </style>
</head>
<body>
  <div class="wrap" id="wrap">
    <div class="pestanas" role="tablist">
      <button id="tab-monitor" role="tab" aria-selected="true">Monitor</button>
      <button id="tab-usuarios" role="tab" aria-selected="false">Actividad y usuarios</button>
    </div>

    <section id="vista-usuarios" hidden>
      <div class="marco-panel">
        <iframe id="marco-usuarios" title="Panel de usuarios de QuiniAI"
                loading="lazy" referrerpolicy="no-referrer"></iframe>
      </div>
      <p class="nota-panel">
        El panel se sirve desde el backend, no desde esta pagina: la clave de
        administracion viaja solo a Railway y nunca pasa por GitHub Pages.
        Si prefieres verlo en su propia pestana,
        <a id="enlace-panel" target="_blank" rel="noopener">abrelo aqui</a>.
      </p>
    </section>

    <div id="vista-monitor">
    <div class="hero">
      <div class="top">
        <div>
          <h1>QuiniAI Monitor</h1>
          <div class="muted">Panel ligero para comprobar desde movil si el worker sigue vivo, cuando subio el ultimo snapshot y si la integridad de las jornadas sigue correcta.</div>
        </div>
        <div class="badge"><span class="dot" id="dot"></span><span id="alive">Cargando...</span></div>
      </div>
      <div class="grid" id="cards"></div>
    </div>
    <div class="stack">
      <div class="panel">
        <h2>Estado actual</h2>
        <div class="chips" id="status-chips"></div>
      </div>
      <div class="panel" id="audit-panel" style="display:none">
        <h2>Auditoría avanzada</h2>
        <div class="muted" id="audit-meta"></div>
        <div class="chips" id="audit-chips" style="margin-top:12px"></div>
      </div>
      <div class="panel">
        <h2>Ultimas ejecuciones</h2>
        <table>
          <thead><tr><th>Estado</th><th>Hora Madrid</th><th>Duracion</th><th>Jornada</th><th>Partidos</th></tr></thead>
          <tbody id="runs"></tbody>
        </table>
      </div>
      <div class="panel">
        <h2>Analisis publico: jornada actual y siguiente</h2>
        <div class="muted">Aqui puedes abrir la jornada actual y la siguiente publicada para ver si el monitor realmente esta recogiendo contexto util, no solo horas.</div>
        <div id="jornadas"></div>
      </div>
    </div>
    </div>
  </div>
  <script>
    // Pestanas: Monitor / Usuarios. El panel se sirve desde el backend, asi que
    // dentro del iframe sus llamadas son del mismo origen que la API: ni CORS,
    // ni la clave de administracion pasando por GitHub Pages.
    const PANEL_USUARIOS =
      "https://quiniela-backend-production-cb1a.up.railway.app/admin/panel";
    (function pestanas(){
      const bMonitor = document.getElementById("tab-monitor");
      const bUsuarios = document.getElementById("tab-usuarios");
      const vMonitor = document.getElementById("vista-monitor");
      const vUsuarios = document.getElementById("vista-usuarios");
      const marco = document.getElementById("marco-usuarios");
      const wrap = document.getElementById("wrap");
      document.getElementById("enlace-panel").href = PANEL_USUARIOS;
      function mostrar(cual){
        const usuarios = cual === "usuarios";
        vUsuarios.hidden = !usuarios;
        vMonitor.hidden = usuarios;
        wrap.classList.toggle("ancho", usuarios);
        bUsuarios.setAttribute("aria-selected", String(usuarios));
        bMonitor.setAttribute("aria-selected", String(!usuarios));
        // Con un parametro distinto cada vez, el navegador no puede servir una
        // copia guardada del panel: paso, y se veia el de hace dias sin que
        // nada indicase que la version era vieja.
        if (usuarios && !marco.src)
          marco.src = PANEL_USUARIOS + "?v=" + Date.now();
        history.replaceState(null, "", usuarios ? "#usuarios" : "#monitor");
      }
      bMonitor.onclick = () => mostrar("monitor");
      bUsuarios.onclick = () => mostrar("usuarios");
      if (location.hash === "#usuarios") mostrar("usuarios");
    })();

    const fmtMadrid = (iso) => {
      if (!iso) return "-";
      try {
        return new Intl.DateTimeFormat("es-ES",{timeZone:"Europe/Madrid",dateStyle:"short",timeStyle:"medium"}).format(new Date(iso));
      } catch { return iso; }
    };
    const ageMinutes = (iso) => {
      if (!iso) return "-";
      const ms = Date.now() - new Date(iso).getTime();
      return (ms / 60000).toFixed(1);
    };
    const fmtPct = (value) => value === null || value === undefined || value === "" ? "-" : `${Number(value).toFixed(2)}%`;
    const fmtNum = (value, digits=1) => value === null || value === undefined || value === "" || Number.isNaN(Number(value)) ? "-" : Number(value).toFixed(digits);
    const chip = (text, cls="") => `<span class="chip ${cls}">${text}</span>`;
    const escapeHtml = (value) => String(value ?? "").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;");
    const renderMatch = (match) => {
      const homeTable = match.home_table || {};
      const awayTable = match.away_table || {};
      const homePressure = (match.pressure || {}).home || {};
      const awayPressure = (match.pressure || {}).away || {};
      const homeFatigue = (match.fatigue || {}).home || {};
      const awayFatigue = (match.fatigue || {}).away || {};
      const odds = match.odds || {};
      const market = match.normalized_percent || {};
      const official = match.official_percent || {};
      const weather = match.weather || {};
      const referee = match.referee || {};
      const competitive = match.competitive_context || {};
      const homeObjective = competitive.home_objective || {};
      const awayObjective = competitive.away_objective || {};
      const reliability = competitive.table_reliability || {};
      const transition = competitive.season_transition || {};
      const homeTransition = transition.home || {};
      const awayTransition = transition.away || {};
      const tableUsable = reliability.positions_usable !== false;
      const objectivesUsable = reliability.objectives_usable !== false;
      const homeRotation = competitive.home_rotation_context || {};
      const awayRotation = competitive.away_rotation_context || {};
      const rotationLine = [homeRotation.reason ? `local ${homeRotation.reason} (${homeRotation.risk})` : "", awayRotation.reason ? `visitante ${awayRotation.reason} (${awayRotation.risk})` : ""].filter(Boolean).join(" | ");
      return `
        <div class="match">
          <div class="match-head">
            <div>
              <div class="match-title">${escapeHtml(match.slot)} ${escapeHtml(match.local)} vs ${escapeHtml(match.visitante)}</div>
              <div class="mini">${escapeHtml(match.league || "-")} · ${fmtMadrid(match.kickoff)} · ${escapeHtml(match.bookmaker || "sin bookmaker")}</div>
            </div>
            <div class="chips">
              ${chip(`1 ${fmtNum(odds["1"],2)}`)}
              ${chip(`X ${fmtNum(odds["X"],2)}`)}
              ${chip(`2 ${fmtNum(odds["2"],2)}`)}
            </div>
          </div>
          <div class="line"><strong>Mercado base:</strong> 1=${fmtPct(market["1"])} · X=${fmtPct(market["X"])} · 2=${fmtPct(market["2"])} | <strong>LAE/Loterias:</strong> 1=${fmtPct(official["1"])} · X=${fmtPct(official["X"])} · 2=${fmtPct(official["2"])}</div>
          ${tableUsable ? `<div class="line"><strong>Tabla:</strong> ${escapeHtml(match.local)} ${homeTable.position ?? "-"}º (${homeTable.points ?? "-"} pts, ${escapeHtml(homeTable.form || "-")}) | ${escapeHtml(match.visitante)} ${awayTable.position ?? "-"}º (${awayTable.points ?? "-"} pts, ${escapeHtml(awayTable.form || "-")})</div>` : `<div class="line"><strong>Base de jornada 1:</strong> se omite la tabla sin muestra y se usa temporada anterior, plantilla, entrenador, bajas y pretemporada.</div>`}
          ${objectivesUsable ? `<div class="line"><strong>Objetivo:</strong> ${escapeHtml(homeObjective.summary || "-")} [MW ${competitive.home_must_win_index ?? 0}, NP ${competitive.home_must_not_lose_index ?? 0}] | ${escapeHtml(awayObjective.summary || "-")} [MW ${competitive.away_must_win_index ?? 0}, NP ${competitive.away_must_not_lose_index ?? 0}]</div>` : ""}
          <div class="line"><strong>Plantilla/mercado ${escapeHtml(match.local)}:</strong> ${escapeHtml(homeTransition.summary || "sin hechos verificados todavia")}</div>
          <div class="line"><strong>Plantilla/mercado ${escapeHtml(match.visitante)}:</strong> ${escapeHtml(awayTransition.summary || "sin hechos verificados todavia")}</div>
          <div class="line"><strong>Contexto competitivo:</strong> ${escapeHtml(competitive.competitive_stakes_label || "-")} | duelo directo ${competitive.direct_rivalry_index ?? 0}/100</div>
          ${rotationLine ? `<div class="line"><strong>Rotacion probable:</strong> ${escapeHtml(rotationLine)}</div>` : ""}
          <div class="line"><strong>Presion/Fatiga:</strong> local ${fmtNum(homePressure.score,2)} (${escapeHtml(homePressure.label || "-")}) y visitante ${fmtNum(awayPressure.score,2)} (${escapeHtml(awayPressure.label || "-")}) | fatiga ${fmtNum(homeFatigue.score,2)} / ${fmtNum(awayFatigue.score,2)}</div>
          <div class="line"><strong>Arbitro:</strong> ${escapeHtml(referee.name || "no confirmado")} | <strong>Viaje visitante:</strong> ${fmtNum(match.travel_km,1)} km | <strong>Clima:</strong> ${fmtNum(weather.temperature_c,1)} C, lluvia ${weather.precipitation_probability ?? "-"}%, viento ${fmtNum(weather.wind_speed_kmh,1)} km/h</div>
          <div class="line"><strong>Proximos 5 ${escapeHtml(match.local)}:</strong> ${escapeHtml(match.future_home || "sin calendario detectado")}</div>
          <div class="line"><strong>Proximos 5 ${escapeHtml(match.visitante)}:</strong> ${escapeHtml(match.future_away || "sin calendario detectado")}</div>
          <div class="line"><strong>Sesgo arbitral:</strong> ${escapeHtml(referee.bias_summary || "sin historico arbitral fiable")}</div>
          ${match.briefing_excerpt ? `<div class="brief">${escapeHtml(match.briefing_excerpt)}</div>` : `<div class="brief">Esta jornada ya esta publicada pero este partido todavia no tiene briefing enriquecido en el monitor publico.</div>`}
        </div>`;
    };
    const STATUS_URLS = [
      "https://raw.githubusercontent.com/Macapostes/quiniai-data/main/docs/monitor/status.json",
      "status.json",
    ];
    async function loadStatus() {
      let lastError = null;
      for (const url of STATUS_URLS) {
        try {
          const sep = url.includes("?") ? "&" : "?";
          const response = await fetch(`${url}${sep}t=${Date.now()}`, {cache:"no-store"});
          if (!response.ok) throw new Error(`HTTP ${response.status}`);
          return await response.json();
        } catch (error) {
          lastError = error;
        }
      }
      throw lastError || new Error("No se pudo cargar status.json");
    }
    async function render() {
      const status = await loadStatus();
      const coverage = status.coverage || {};
      const integrity = status.quiniela_integrity || {};
      document.getElementById("alive").textContent = status.ok ? "Worker sano" : "Worker con error";
      document.getElementById("dot").style.background = status.ok ? "var(--ok)" : "var(--bad)";
      document.getElementById("dot").style.boxShadow = status.ok ? "0 0 14px var(--ok)" : "0 0 14px var(--bad)";
      document.getElementById("cards").innerHTML = [
        ["Ultimo snapshot", fmtMadrid(status.snapshot_generated_at)],
        ["Antiguedad", `${ageMinutes(status.snapshot_generated_at)} min`],
        ["Jornada actual", coverage.quiniela_current_jornada ?? "-"],
        ["Ultima oficial", coverage.quiniela_latest_available_jornada ?? "-"],
        ["Partidos rastreados", coverage.tracked_quiniela_matches ?? "-"],
        ["Integridad", integrity.ok ? "OK" : "ERROR"],
      ].map(([k,v]) => `<div class="card"><div class="k">${k}</div><div class="v">${v}</div></div>`).join("");
      document.getElementById("status-chips").innerHTML = [
        chip(`Poll ${status.poll_seconds || "-"}s`, "ok"),
        chip(`Fuentes ${coverage.sources_ok || 0}/${coverage.sources_total || 0}`, "ok"),
        chip(`Weather ${coverage.weather_matches || 0}`),
        chip(`Travel ${coverage.travel_matches || 0}`),
        chip(`History ${coverage.history_matches || 0}`),
        chip(`Plantillas ${coverage.focus_season_transition_covered || 0}/${coverage.focus_matches || 0}`),
        chip(`Evidencias verano ${coverage.focus_season_transition_evidence || 0}`),
        chip(`Referees ${coverage.structured_referees || 0}`),
        chip(`Slots ${integrity.checked_slots || 0}`),
        chip(`Fallos ${integrity.mismatch_count || 0}`, integrity.ok ? "ok" : "bad"),
      ].join("");
      const runs = (status.last_runs || []).slice(-8).reverse();
      document.getElementById("runs").innerHTML = runs.map((run) => `
        <tr>
          <td class="${run.ok ? "ok" : "bad"}">${run.ok ? "OK" : "ERROR"}</td>
          <td>${fmtMadrid(run.finished_at)}</td>
          <td>${run.duration_seconds ?? "-" }s</td>
          <td>${run.current_jornada ?? "-"}</td>
          <td>${run.tracked_matches ?? "-"}</td>
        </tr>`).join("") || "<tr><td colspan='5'>Sin historial.</td></tr>";
      const jornadas = status.public_jornadas || [];
      document.getElementById("jornadas").innerHTML = jornadas.map((jornada, index) => `
        <details class="jornada" ${index === 0 ? "open" : ""}>
          <summary>
            <span>${escapeHtml(jornada.label || "Jornada")} ${jornada.is_current ? "· actual" : "· siguiente/publicada"}</span>
            <span class="mini">${fmtMadrid(jornada.kickoff_from)} ${jornada.history_only ? "· historico/cache" : ""}</span>
          </summary>
          <div class="jornada-body">
            ${(jornada.matches || []).map(renderMatch).join("") || "<div class='match'>Sin partidos publicados.</div>"}
          </div>
        </details>`).join("") || "<div class='match'>Todavia no hay jornadas publicas preparadas.</div>";

      const audit = status.audit_news_quality || status.auditoria_avanzada || status.audit || null;
      const auditPanel = document.getElementById("audit-panel");
      if (auditPanel && audit) {
        auditPanel.style.display = "block";
        const lang = audit.news_language || (coverage.news_language ?? "-");
        const country = audit.news_country || (coverage.news_country ?? "-");
        document.getElementById("audit-meta").textContent =
          `Curación de noticias activa · hl=${lang} · gl=${country}`;
        const hi = (audit.high_trust_domains || []).length;
        const lo = (audit.low_trust_domains || []).length;
        document.getElementById("audit-chips").innerHTML = [
          chip(`High-trust domains ${hi}`, "ok"),
          chip(`Blocked domains ${lo}`, "warn"),
          chip(`Fuentes sanas ${coverage.sources_ok || 0}/${coverage.sources_total || 0}`),
          chip(`Titulares frescos ${coverage.fresh_headlines || 0}`),
        ].join("");
      }
    }
    render();
    setInterval(render, 60000);
  </script>
</body>
</html>"""


def _build_monitor_status_payload(status_payload: dict) -> dict:
    coverage = status_payload.get("coverage") or {}
    structured = status_payload.get("structured_db_summary") or {}
    integrity = status_payload.get("quiniela_integrity") or {}
    payload = {
        "generated_at": status_payload.get("generated_at", ""),
        "snapshot_generated_at": status_payload.get("snapshot_generated_at", ""),
        "ok": bool(status_payload.get("ok")),
        "last_error": status_payload.get("last_error", ""),
        "poll_seconds": status_payload.get("poll_seconds"),
        "coverage": {
            "monitored_matches": coverage.get("monitored_matches"),
            "focus_matches": coverage.get("focus_matches"),
            "tracked_quiniela_matches": coverage.get("tracked_quiniela_matches"),
            "quiniela_jornadas": coverage.get("quiniela_jornadas"),
            "quiniela_current_jornada": coverage.get("quiniela_current_jornada"),
            "quiniela_latest_available_jornada": coverage.get("quiniela_latest_available_jornada"),
            "weather_matches": coverage.get("weather_matches"),
            "travel_matches": coverage.get("travel_matches"),
            "history_matches": coverage.get("history_matches"),
            "sources_total": coverage.get("sources_total"),
            "sources_ok": coverage.get("sources_ok"),
            "fresh_headlines": coverage.get("fresh_headlines"),
            "structured_focus_matches": coverage.get("structured_focus_matches"),
            "structured_referees": coverage.get("structured_referees"),
            "focus_valid_tables": coverage.get("focus_valid_tables"),
            "focus_rosters_checked": coverage.get("focus_rosters_checked"),
            "focus_rosters_checked_partial": coverage.get("focus_rosters_checked_partial"),
            "focus_referees_confirmed": coverage.get("focus_referees_confirmed"),
            "focus_season_transition_covered": coverage.get(
                "focus_season_transition_covered"
            ),
            "focus_season_transition_evidence": coverage.get(
                "focus_season_transition_evidence"
            ),
            "focus_resolved_leagues": coverage.get("focus_resolved_leagues"),
        },
        "structured_db_summary": {
            "teams": structured.get("teams"),
            "matches": structured.get("matches"),
            "referees": structured.get("referees"),
            "last_pruned_at": structured.get("last_pruned_at"),
        },
        "quiniela_integrity": {
            "ok": integrity.get("ok"),
            "checked_slots": integrity.get("checked_slots"),
            "mismatch_count": integrity.get("mismatch_count"),
        },
        "last_runs": (status_payload.get("last_runs") or [])[-12:],
        "public_jornadas": _build_monitor_public_jornadas(status_payload),
    }
    for key, value in status_payload.items():
        normalized_key = _normalize_ascii(str(key)).lower()
        if any(
            token in normalized_key
            for token in ["audit", "auditoria", "price", "precio", "quality", "calidad"]
        ):
            payload[key] = value
    return payload


def _monitor_github_headers() -> dict | None:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "QuiniAI-Monitor-Publisher/1.0",
    }
    if MONITOR_GITHUB_TOKEN:
        headers["Authorization"] = f"Bearer {MONITOR_GITHUB_TOKEN}"
        return headers
    git_candidates = [
        os.getenv("QUINIAI_GIT_EXE", "").strip(),
        shutil.which("git") or "",
        r"C:\Program Files\Git\cmd\git.exe",
        r"C:\Program Files\Git\bin\git.exe",
    ]
    for candidate in git_candidates:
        if not candidate:
            continue
        git_path = Path(candidate)
        if not git_path.exists():
            continue
        try:
            result = subprocess.run(
                [str(git_path), "credential", "fill"],
                input="protocol=https\nhost=github.com\n\n",
                capture_output=True,
                text=True,
                encoding="utf-8",
                env=GIT_NONINTERACTIVE_ENV,
                timeout=12,
                check=True,
            )
            parsed = {}
            for line in result.stdout.splitlines():
                if "=" not in line:
                    continue
                key, value = line.split("=", 1)
                parsed[key.strip()] = value.strip()
            username = parsed.get("username", "")
            password = parsed.get("password", "")
            if username and password:
                auth = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
                headers["Authorization"] = f"Basic {auth}"
                return headers
        except Exception:
            continue
    return None


def _github_monitor_upsert(repo_path: str, content: str) -> bool:
    headers = _monitor_github_headers()
    if not headers or not MONITOR_REPO:
        return False
    local_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
    state_entry = ((MONITOR_PUBLISH_STATE or {}).setdefault("files", {})).get(repo_path) or {}
    if (
        state_entry.get("local_hash") == local_hash
        and state_entry.get("repo") == MONITOR_REPO
        and state_entry.get("branch") == MONITOR_BRANCH
    ):
        return False
    quoted_path = urllib.parse.quote(repo_path, safe="/")
    url = f"https://api.github.com/repos/{MONITOR_REPO}/contents/{quoted_path}"
    existing_sha = None
    try:
        response = requests.get(
            url,
            headers=headers,
            params={"ref": MONITOR_BRANCH},
            timeout=25,
        )
        if response.status_code == 200:
            existing_sha = (response.json() or {}).get("sha")
        elif response.status_code != 404:
            response.raise_for_status()
    except Exception as exc:
        LOGGER.warning("monitor_publish_metadata_failed path=%s error=%s", repo_path, exc)
        return False
    payload = {
        "message": f"Update public monitor: {repo_path}",
        "content": base64.b64encode(content.encode("utf-8")).decode("ascii"),
        "branch": MONITOR_BRANCH,
    }
    if existing_sha:
        payload["sha"] = existing_sha
    try:
        response = requests.put(url, headers=headers, json=payload, timeout=30)
        response.raise_for_status()
        response_payload = response.json() or {}
        content_payload = response_payload.get("content") or {}
        MONITOR_PUBLISH_STATE.setdefault("files", {})[repo_path] = {
            "local_hash": local_hash,
            "repo": MONITOR_REPO,
            "branch": MONITOR_BRANCH,
            "sha": content_payload.get("sha", existing_sha or ""),
            "published_at": _now_iso(),
        }
        _save_cache(MONITOR_PUBLISH_STATE_PATH, MONITOR_PUBLISH_STATE)
        return True
    except Exception as exc:
        LOGGER.warning("monitor_publish_failed path=%s error=%s", repo_path, exc)
        return False


def _github_monitor_upsert_many(files: list[tuple[str, str]]) -> bool:
    global MONITOR_GITHUB_API_DISABLED
    if MONITOR_GITHUB_API_DISABLED:
        return False
    headers = _monitor_github_headers()
    if not headers or not MONITOR_REPO:
        return False
    if "Authorization" not in headers:
        # Escribir por la API exige autenticacion. Si no hay credencial -ni
        # QUINIAI_GITHUB_TOKEN ni nada en el gestor de credenciales de git- esto
        # solo puede devolver 404, asi que se sale sin gastar peticiones.
        #
        # Se avisa UNA vez y como informacion, no como aviso: publicar por git
        # push es una via de pleno derecho, no una averia. Antes esto soltaba un
        # WARNING en cada ciclo y parecia que algo iba mal.
        MONITOR_GITHUB_API_DISABLED = True
        LOGGER.info(
            "monitor_github_api_sin_credencial repo=%s; se publica por git push. "
            "Para usar la API, pon QUINIAI_GITHUB_TOKEN en el .env",
            MONITOR_REPO,
        )
        return False
    state_files = (MONITOR_PUBLISH_STATE or {}).setdefault("files", {})
    changed_files: list[tuple[str, str, str]] = []
    for repo_path, content in files:
        local_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
        state_entry = state_files.get(repo_path) or {}
        if (
            state_entry.get("local_hash") == local_hash
            and state_entry.get("repo") == MONITOR_REPO
            and state_entry.get("branch") == MONITOR_BRANCH
        ):
            continue
        changed_files.append((repo_path, content, local_hash))
    if not changed_files:
        return False

    ref_path = f"heads/{MONITOR_BRANCH}"
    ref_url = f"https://api.github.com/repos/{MONITOR_REPO}/git/ref/{urllib.parse.quote(ref_path, safe='/')}"
    api_root = f"https://api.github.com/repos/{MONITOR_REPO}/git"
    last_error = ""
    for attempt in range(2):
        try:
            ref_response = requests.get(ref_url, headers=headers, timeout=25)
            if ref_response.status_code == 404:
                # Llegar aqui ya implica que hay token: sin el se sale antes.
                # Un 404 con token es token caducado o sin permiso sobre el
                # repo, y eso si conviene mirarlo.
                MONITOR_GITHUB_API_DISABLED = True
                LOGGER.warning(
                    "monitor_github_api_token_invalido repo=%s branch=%s status=404 "
                    "(caducado o sin permisos); se sigue publicando por git push",
                    MONITOR_REPO,
                    MONITOR_BRANCH,
                )
                return False
            ref_response.raise_for_status()
            base_sha = ((ref_response.json() or {}).get("object") or {}).get("sha")
            if not base_sha:
                raise RuntimeError("missing base ref sha")

            commit_response = requests.get(f"{api_root}/commits/{base_sha}", headers=headers, timeout=25)
            commit_response.raise_for_status()
            base_tree_sha = ((commit_response.json() or {}).get("tree") or {}).get("sha")
            if not base_tree_sha:
                raise RuntimeError("missing base tree sha")

            tree_response = requests.post(
                f"{api_root}/trees",
                headers=headers,
                json={
                    "base_tree": base_tree_sha,
                    "tree": [
                        {
                            "path": repo_path,
                            "mode": "100644",
                            "type": "blob",
                            "content": content,
                        }
                        for repo_path, content, _ in changed_files
                    ],
                },
                timeout=30,
            )
            tree_response.raise_for_status()
            tree_payload = tree_response.json() or {}
            tree_sha = tree_payload.get("sha")
            if not tree_sha:
                raise RuntimeError("missing new tree sha")

            new_commit_response = requests.post(
                f"{api_root}/commits",
                headers=headers,
                json={
                    "message": "Update public monitor snapshot",
                    "tree": tree_sha,
                    "parents": [base_sha],
                },
                timeout=30,
            )
            new_commit_response.raise_for_status()
            new_commit_sha = (new_commit_response.json() or {}).get("sha")
            if not new_commit_sha:
                raise RuntimeError("missing new commit sha")

            update_response = requests.patch(
                ref_url,
                headers=headers,
                json={"sha": new_commit_sha, "force": False},
                timeout=30,
            )
            if update_response.status_code == 404:
                MONITOR_GITHUB_API_DISABLED = True
                LOGGER.warning(
                    "monitor_github_api_token_sin_escritura repo=%s branch=%s status=404 "
                    "(el token no puede escribir en el repo); se sigue publicando por git push",
                    MONITOR_REPO,
                    MONITOR_BRANCH,
                )
                return False
            if update_response.status_code in {409, 422} and attempt == 0:
                last_error = update_response.text[:500]
                continue
            update_response.raise_for_status()

            tree_entries = {
                str(entry.get("path", "")): str(entry.get("sha", ""))
                for entry in (tree_payload.get("tree") or [])
                if isinstance(entry, dict)
            }
            for repo_path, _, local_hash in changed_files:
                state_files[repo_path] = {
                    "local_hash": local_hash,
                    "repo": MONITOR_REPO,
                    "branch": MONITOR_BRANCH,
                    "sha": tree_entries.get(repo_path, ""),
                    "published_at": _now_iso(),
                }
            _save_cache(MONITOR_PUBLISH_STATE_PATH, MONITOR_PUBLISH_STATE)
            return True
        except Exception as exc:
            last_error = str(exc)
            if attempt == 0:
                continue
    LOGGER.warning("monitor_publish_batch_failed files=%s error=%s", [path for path, _, _ in changed_files], last_error)
    return False


def publish_monitor_site() -> None:
    if not MONITOR_PUBLISH_ENABLED:
        return
    last_published = _parse_iso_datetime(
        str((MONITOR_PUBLISH_STATE.get("meta") or {}).get("last_publish_attempt_at", "")).strip()
    )
    if last_published:
        age_seconds = (datetime.now(timezone.utc) - last_published).total_seconds()
        if age_seconds < MONITOR_PUBLISH_MIN_SECONDS:
            LOGGER.info(
                "monitor_publish_throttled age_seconds=%s min_seconds=%s",
                round(age_seconds, 1),
                MONITOR_PUBLISH_MIN_SECONDS,
            )
            return
    files_to_publish = [
        ("docs/monitor/status.json", MONITOR_STATUS_JSON_PATH),
        ("docs/monitor/jornadas_history.json", MONITOR_JORNADAS_HISTORY_PATH),
    ]
    if MONITOR_PUBLISH_INDEX:
        files_to_publish.insert(0, ("docs/monitor/index.html", MONITOR_INDEX_PATH))
    publish_payloads = []
    for repo_path, local_path in files_to_publish:
        try:
            content = local_path.read_text(encoding="utf-8")
        except Exception as exc:
            LOGGER.warning("monitor_publish_read_failed path=%s error=%s", local_path, exc)
            continue
        publish_payloads.append((repo_path, content))
    updated_any = _github_monitor_upsert_many(publish_payloads)
    MONITOR_PUBLISH_STATE.setdefault("meta", {})["last_publish_attempt_at"] = _now_iso()
    _save_cache(MONITOR_PUBLISH_STATE_PATH, MONITOR_PUBLISH_STATE)
    if updated_any:
        LOGGER.info("monitor_publish_ok repo=%s branch=%s", MONITOR_REPO, MONITOR_BRANCH)
        return

    # Si la API no publica (token ausente, credencial caducada, 404/409, etc.),
    # intenta via git en modo no interactivo para no abrir ventanas mudas.
    try:
        _git_publish_monitor([repo_path for repo_path, _ in files_to_publish])
    except Exception as exc:
        LOGGER.warning("monitor_publish_git_fallback_failed error=%s", exc)


def _git_run(git_exe: str, repo_root: Path, args: list[str], timeout: int = 30) -> subprocess.CompletedProcess:
    return subprocess.run(
        [git_exe, "-C", str(repo_root), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=GIT_NONINTERACTIVE_ENV,
        timeout=timeout,
    )


def _git_sync_monitor_branch(git_exe: str, repo_root: Path) -> bool:
    fetch = _git_run(git_exe, repo_root, ["fetch", "origin", MONITOR_BRANCH], timeout=45)
    if fetch.returncode != 0:
        LOGGER.warning("monitor_git_publish_fetch_failed stderr=%s", (fetch.stderr or "").strip())
        return False

    upstream = f"origin/{MONITOR_BRANCH}"
    rebase = _git_run(git_exe, repo_root, ["rebase", upstream], timeout=60)
    if rebase.returncode != 0:
        _git_run(git_exe, repo_root, ["rebase", "--abort"], timeout=20)
        LOGGER.warning("monitor_git_publish_rebase_failed stderr=%s", (rebase.stderr or "").strip())
        return False
    return True


def _git_push_monitor(git_exe: str, repo_root: Path) -> subprocess.CompletedProcess:
    return _git_run(git_exe, repo_root, ["push", "origin", f"HEAD:{MONITOR_BRANCH}"], timeout=60)


def _git_publish_monitor(repo_paths: list[str]) -> bool:
    """Publica el monitor sin tocar el arbol de trabajo del recopilador.

    El recopilador conserva caches, ajustes y cambios locales que no tienen por
    que estar confirmados. Hacer ``rebase`` en ese arbol bloqueaba la subida
    del monitor cuando GitHub habia avanzado (por ejemplo, al actualizar las
    cuotas). Se crea un worktree temporal desde la rama remota, se copian solo
    los ficheros publicos y se publica desde ahi.
    """
    repo_root = Path(__file__).resolve().parent
    git_candidates = [
        os.getenv("QUINIAI_GIT_EXE", "").strip(),
        shutil.which("git") or "",
        r"C:\Program Files\Git\cmd\git.exe",
        r"C:\Program Files\Git\bin\git.exe",
    ]
    git_exe = next((c for c in git_candidates if c and Path(c).exists()), "")
    if not git_exe:
        LOGGER.warning("monitor_git_publish_no_git")
        return False
    try:
        ok = subprocess.run(
            [git_exe, "-C", str(repo_root), "rev-parse", "--is-inside-work-tree"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            env=GIT_NONINTERACTIVE_ENV,
            timeout=12,
            check=True,
        )
        if "true" not in (ok.stdout or "").strip().lower():
            return False
    except Exception:
        return False
    fetch = _git_run(git_exe, repo_root, ["fetch", "origin", MONITOR_BRANCH], timeout=45)
    if fetch.returncode != 0:
        LOGGER.warning("monitor_git_publish_fetch_failed stderr=%s", (fetch.stderr or "").strip())
        return False

    upstream = f"origin/{MONITOR_BRANCH}"
    with tempfile.TemporaryDirectory(prefix="quiniai-monitor-publish-") as temp_dir:
        worktree_root = Path(temp_dir) / "repo"
        added_worktree = _git_run(
            git_exe,
            repo_root,
            ["worktree", "add", "--detach", str(worktree_root), upstream],
            timeout=60,
        )
        if added_worktree.returncode != 0:
            LOGGER.warning(
                "monitor_git_publish_worktree_failed stderr=%s",
                (added_worktree.stderr or "").strip(),
            )
            return False
        try:
            for rel_path in repo_paths:
                source = repo_root / rel_path
                destination = worktree_root / rel_path
                if not source.is_file():
                    LOGGER.warning("monitor_git_publish_missing_source path=%s", source)
                    return False
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, destination)

            added = _git_run(git_exe, worktree_root, ["add", "--", *repo_paths], timeout=20)
            if added.returncode != 0:
                LOGGER.warning("monitor_git_publish_add_failed stderr=%s", (added.stderr or "").strip())
                return False
            changed = _git_run(git_exe, worktree_root, ["diff", "--cached", "--quiet"], timeout=20)
            if changed.returncode == 0:
                LOGGER.info("monitor_git_publish_no_changes branch=%s", MONITOR_BRANCH)
                return True
            if changed.returncode != 1:
                LOGGER.warning("monitor_git_publish_diff_failed stderr=%s", (changed.stderr or "").strip())
                return False
            committed = _git_run(
                git_exe,
                worktree_root,
                [
                    "-c",
                    "user.name=QuiniAIWorker",
                    "-c",
                    "user.email=worker@quiniai.local",
                    "commit",
                    "-m",
                    "Update monitor snapshot",
                ],
                timeout=30,
            )
            if committed.returncode != 0:
                LOGGER.warning("monitor_git_publish_commit_failed stderr=%s", (committed.stderr or "").strip())
                return False
            pushed = _git_push_monitor(git_exe, worktree_root)
            if pushed.returncode != 0:
                LOGGER.warning("monitor_git_publish_push_failed stderr=%s", (pushed.stderr or "").strip())
                return False
            LOGGER.info("monitor_git_publish_ok branch=%s", MONITOR_BRANCH)
            return True
        finally:
            removed = _git_run(git_exe, repo_root, ["worktree", "remove", "--force", str(worktree_root)], timeout=45)
            if removed.returncode != 0:
                LOGGER.warning("monitor_git_publish_worktree_cleanup_failed stderr=%s", (removed.stderr or "").strip())


def write_status_files(snapshot: dict | None = None, error: str = "") -> None:
    timestamp = _now_iso()
    status_payload = {
        "generated_at": timestamp,
        "last_error": error,
        "ok": bool(snapshot) and not error,
        "poll_seconds": POLL_SECONDS,
        "last_runs": list((RUN_HISTORY or {}).get("runs", []))[-12:],
    }
    if snapshot:
        lines = _snapshot_summary_lines(snapshot)
        status_text = "\n".join(lines) + "\n"
        status_payload.update(
            {
                "snapshot_generated_at": snapshot.get("generated_at", ""),
                "coverage": snapshot.get("coverage", {}),
                "structured_db_summary": snapshot.get("structured_db_summary", {}),
                "competition_headlines": snapshot.get("competition_headlines", {}),
                "context_sources": snapshot.get("context_sources", []),
                "source_health_summary": snapshot.get("source_health_summary", {}),
                "quiniela_jornadas": snapshot.get("quiniela_jornadas", []),
                "focus_matches": snapshot.get("quiniela_focus_matches", []),
                "quiniela_integrity": snapshot.get("quiniela_integrity", {}),
                "last_runs": list((RUN_HISTORY or {}).get("runs", []))[-12:],
            }
        )
        # Exponer auditorías/costes/calidad en el monitor público (GitHub Pages).
        for key, value in snapshot.items():
            normalized_key = _normalize_ascii(str(key)).lower()
            if any(token in normalized_key for token in ["audit", "auditoria", "price", "precio", "quality", "calidad", "cost", "coste"]):
                status_payload[key] = value
    else:
        status_text = (
            "QUINIAI WORKER STATUS\n"
            f"Generated at: {timestamp}\n"
            f"Last error: {error}\n"
        )
    _write_text_file(STATUS_FILE_PATH, status_text)
    _write_text_file(APP_STATUS_FILE_PATH, status_text)
    _write_json_file(STATUS_JSON_PATH, status_payload)
    _write_json_file(APP_STATUS_JSON_PATH, status_payload)
    _write_json_file(MONITOR_STATUS_JSON_PATH, _build_monitor_status_payload(status_payload))
    _write_json_file(MONITOR_JORNADAS_HISTORY_PATH, QUINIELA_HISTORY or {})
    html = _build_status_html(status_payload)
    _write_text_file(STATUS_HTML_PATH, html)
    _write_text_file(APP_STATUS_HTML_PATH, html)
    if MONITOR_PUBLISH_INDEX:
        _write_text_file(MONITOR_INDEX_PATH, _build_monitor_web_html())
    publish_monitor_site()


def print_pretty_summary(snapshot: dict) -> None:
    lines = _snapshot_summary_lines(snapshot)
    print("=" * 64)
    print("QUINIAI WORKER :: LIVE SNAPSHOT OK")
    print("=" * 64)
    for line in lines[1:]:
        print(f"> {line}")
    print("=" * 64)


def _strip_google_suffix(title: str) -> str:
    cleaned = title.strip()
    if cleaned.endswith(" - Google News"):
        cleaned = cleaned[: -len(" - Google News")].strip()
    return cleaned


def _safe_url_host(value: str) -> str:
    url = str(value or "").strip()
    if not url:
        return ""
    try:
        parsed = urllib.parse.urlparse(url)
        host = (parsed.netloc or "").strip().lower()
    except Exception:
        return ""
    if host.startswith("www."):
        host = host[4:]
    return host


def _resolve_google_news_link(value: str) -> str:
    """Google News RSS suele traer URLs intermedias; intentamos extraer el destino real.

    - /rss/articles/... a veces incluye ?url=<destino>
    - algunos enlaces usan /articles/.. con query ?url=
    """
    url = str(value or "").strip()
    if not url:
        return ""
    try:
        parsed = urllib.parse.urlparse(url)
    except Exception:
        return url
    if "news.google.com" not in (parsed.netloc or ""):
        return url
    params = urllib.parse.parse_qs(parsed.query or "")
    # RSS suele traer `url` o `q` apuntando al destino.
    candidate = (params.get("url") or params.get("q") or [""])[0]
    candidate = str(candidate or "").strip()
    if candidate.startswith("http"):
        return candidate
    return url


def _enrich_news_item(item: dict) -> dict:
    enriched = dict(item or {})
    link = str(enriched.get("link", "")).strip()
    resolved = _resolve_google_news_link(link)
    if resolved and resolved != link:
        enriched["link"] = resolved
    enriched["_domain"] = _safe_url_host(enriched.get("link", ""))
    return enriched


def _reparar_mojibake(value: str) -> str:
    """"GijÃ³n" (UTF-8 leido como cp1252/latin-1 en Windows) -> "Gijón"."""
    text = str(value or "")
    if not any(marca in text for marca in ("Ã", "Â")):
        return text
    for codec in ("cp1252", "latin-1"):
        try:
            return text.encode(codec).decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            continue
    return text


def _normalize_ascii(value: str) -> str:
    value = _reparar_mojibake(value).replace("\ufffd", "")
    return unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")


def _normalize_team_name(value: str) -> str:
    lowered = _normalize_ascii(value).lower()
    lowered = lowered.replace("&", " and ")
    for token in [" football club ", " club de futbol ", " fc ", " cf ", " afc ", " sc ", " cd ", " sd ", " ud ", " rcde ", " rcd ", " ca "]:
        lowered = lowered.replace(token, " ")
    lowered = f" {lowered} "
    lowered = re.sub(r"[^a-z0-9 ]+", " ", lowered)
    lowered = re.sub(r"\s+", " ", lowered).strip()
    return lowered


def _expand_lae_prefixes(normalized: str) -> str:
    """Reglas de abreviatura del boleto: MAN.CITY, R.MADRID, SPORTING PORT."""
    text = f" {normalized} "
    text = re.sub(r"\bman\s+", "manchester ", text)
    text = re.sub(r"\br\s+", "real ", text)
    text = re.sub(r"\batl\s+", "atletico ", text)
    text = re.sub(r"\bat\s+", "atletico ", text)
    text = re.sub(r"\bath\s+", "athletic ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if text.startswith("sporting") and re.search(r"\b(port|cp|lisb|portugal)\b", text):
        return "sporting cp"
    if text.startswith("b "):
        aleman = {
            "dortmund": "borussia dortmund",
            "munich": "bayern munich",
            "munchen": "bayern munich",
            "leverkusen": "bayer leverkusen",
        }
        rest = text[2:]
        if rest in aleman:
            return aleman[rest]
    return text


def _canonical_team_name(value: str) -> str:
    normalized = _normalize_team_name(value)
    if normalized in TEAM_NAME_ALIASES:
        return TEAM_NAME_ALIASES[normalized]
    expanded = _expand_lae_prefixes(normalized)
    if expanded != normalized and expanded in TEAM_NAME_ALIASES:
        return TEAM_NAME_ALIASES[expanded]
    # El sufijo de categoria rompia la busqueda en el diccionario: "R.MADRID"
    # esta y resuelve a "Real Madrid", pero "R.MADRID (F)" normalizaba a
    # "r madrid f" y devolvia el nombre crudo. De ahi salian consultas como
    # "R.MADRID Femenino", que ningun proveedor entiende. La categoria no se
    # pierde: se lee del nombre original, no de aqui.
    sin_categoria = _strip_gender_suffix(value)
    if sin_categoria and sin_categoria != value:
        alias = TEAM_NAME_ALIASES.get(_normalize_team_name(sin_categoria))
        if alias:
            return alias
        return sin_categoria
    return value


def _team_similarity_score(left: str, right: str) -> float:
    left_norm = _normalize_team_name(_canonical_team_name(left))
    right_norm = _normalize_team_name(_canonical_team_name(right))
    if not left_norm or not right_norm:
        return 0.0
    reserve_markers = {
        "b", "castilla", "fortuna", "fabril", "mestalla", "promesas",
        "legends", "legend", "ii", "iii", "u17", "u18", "u19", "u20", "u21", "u23",
        "reserves", "reserve", "amateur", "oldboys",
    }
    left_reserve = set(left_norm.split()) & reserve_markers
    right_reserve = set(right_norm.split()) & reserve_markers
    if bool(left_reserve) != bool(right_reserve):
        # Un filial no puede heredar la tabla, noticias o calendario del primer
        # equipo solo porque ambos compartan la raiz del nombre (p. ej. Celta).
        return 0.0
    if left_norm == right_norm:
        return 1.0
    if left_norm in right_norm or right_norm in left_norm:
        return 0.93
    left_tokens = set(left_norm.split())
    right_tokens = set(right_norm.split())
    if not left_tokens or not right_tokens:
        return 0.0
    if left_tokens <= right_tokens or right_tokens <= left_tokens:
        return 0.92
    token_score = len(left_tokens & right_tokens) / len(left_tokens | right_tokens)
    ratio_score = difflib.SequenceMatcher(a=left_norm, b=right_norm).ratio()
    return max(token_score, ratio_score)


def _parece_equipo_satelite(nombre: str) -> bool:
    """Legends, filiales y juveniles no son el primer equipo."""
    tokens = set(_normalize_team_name(nombre).split())
    return bool(tokens & {
        "legends", "legend", "ii", "iii", "u17", "u18", "u19", "u20", "u21", "u23",
        "reserves", "reserve", "amateur", "oldboys",
    })


def _country_label_matches(expected: str, candidate: str) -> bool:
    left = str(expected or "").strip().casefold()
    right = str(candidate or "").strip().casefold()
    if not left or not right:
        return True
    if left == right:
        return True
    return left in right or right in left


def _looks_like_known_team_entity(candidate: str) -> bool:
    normalized = _normalize_team_name(candidate)
    if not normalized:
        return False
    for known in set(TEAM_NAME_ALIASES.keys()) | set(TEAM_NAME_ALIASES.values()):
        if difflib.SequenceMatcher(a=normalized, b=_normalize_team_name(known)).ratio() >= 0.92:
            return True
    return False


# Caja envolvente por pais, para comprobar que unas coordenadas son
# compatibles con el pais que las acompana.
#
# El perfil de equipo toma las coordenadas de Wikipedia y el pais del
# geocodificador, y nadie comprobaba que concordasen: BETIS resolvio al
# articulo "Betis Church" (Guagua, Pampanga, Filipinas) quedandose con sus
# coordenadas y con country_code "ES" del geocodificador, y el viaje
# Valencia-Sevilla salio a 11.421 km. Lo mismo con ALAVES (F) -> "Alaverdi,
# Armenia". La comprobacion de pais que ya existia validaba un campo que
# nunca estuvo mal.
#
# Los rangos incluyen territorios insulares (Canarias y Baleares en ES,
# Azores y Madeira en PT).
COUNTRY_BOUNDING_BOXES = {
    "ES": (27.4, 43.9, -18.3, 4.4),
    "PT": (32.3, 42.2, -31.4, -6.1),
    "GB": (49.8, 61.0, -8.7, 1.9),
    "IE": (51.3, 55.5, -10.6, -5.9),
    "FR": (41.3, 51.2, -5.2, 9.6),
    "IT": (35.4, 47.1, 6.6, 18.6),
    "DE": (47.2, 55.1, 5.8, 15.1),
    "NL": (50.7, 53.6, 3.3, 7.3),
    "BE": (49.4, 51.6, 2.5, 6.5),
    "CH": (45.8, 47.9, 5.9, 10.6),
    "AT": (46.3, 49.1, 9.5, 17.2),
    "NO": (57.9, 71.3, 4.0, 31.2),
    "SE": (55.2, 69.1, 10.8, 24.2),
    "DK": (54.5, 57.8, 8.0, 15.2),
    "FI": (59.7, 70.1, 19.0, 31.6),
    "PL": (49.0, 54.9, 14.1, 24.2),
    "CZ": (48.5, 51.1, 12.0, 18.9),
    "GR": (34.7, 41.8, 19.3, 29.7),
    "TR": (35.8, 42.2, 25.6, 44.9),
    "US": (24.4, 49.4, -125.0, -66.9),
    "MX": (14.5, 32.8, -118.5, -86.7),
    "AR": (-55.1, -21.7, -73.6, -53.6),
    "BR": (-33.8, 5.3, -74.0, -34.8),
    "JP": (24.0, 45.6, 122.9, 153.9),
    "AU": (-43.7, -10.0, 112.9, 153.7),
}

# Distancia maxima creible dentro de un pais, para un partido de liga
# domestica. Generosa a proposito: solo tiene que cazar lo imposible.
COUNTRY_MAX_DOMESTIC_TRIP_KM = {
    "ES": 2400,   # Girona <-> Las Palmas son 2.250 km
    "PT": 1600,   # continente <-> Azores
    "GB": 1100,
    "IE": 600,
    "FR": 1300,
    "IT": 1400,
    "DE": 900,
    "NL": 400,
    "BE": 350,
    "CH": 400,
    "AT": 700,
    "NO": 2000,
    "SE": 1700,
    "DK": 500,
    "FI": 1300,
    "PL": 900,
    "CZ": 600,
    "GR": 1200,
    "TR": 1800,
    "US": 4900,   # MLS: Miami <-> Vancouver son 4.500 km
    "BR": 4000,
}
DEFAULT_MAX_DOMESTIC_TRIP_KM = 3000

# Dentro de un pais grande una liga puede ser mucho mas pequena: Celtic -
# Motherwell a 531 km cabe en el Reino Unido, pero no en Escocia.
LEAGUE_MAX_TRIP_KM = {
    "soccer_spl": 350,                    # Dingwall <-> Ayr ronda los 260 km
    "soccer_scotland_championship": 350,
    "soccer_epl": 650,
    "soccer_efl_champ": 650,              # Plymouth <-> Sunderland son 560 km
}
# Sin nadie de las islas, el tope es el de la peninsula. Baleares cabe en el:
# Palma <-> A Coruna son 1.000 km.
MAINLAND_MAX_TRIP_KM = {"ES": 1150, "PT": 600}
ISLAS_LEJANAS_AL_OESTE_DE = {"ES": -13.0, "PT": -14.0}


def _tope_de_viaje(league_key: str, country: str, *perfiles: dict) -> float:
    """Kilometros maximos creibles entre dos equipos de la misma liga nacional."""
    liga = _canonical_league_key(league_key)
    if liga in LEAGUE_MAX_TRIP_KM:
        return LEAGUE_MAX_TRIP_KM[liga]
    if country in MAINLAND_MAX_TRIP_KM:
        frontera = ISLAS_LEJANAS_AL_OESTE_DE[country]
        longitudes = [_safe_float((p or {}).get("longitude")) for p in perfiles]
        if all(lon is not None and lon > frontera for lon in longitudes):
            return MAINLAND_MAX_TRIP_KM[country]
    return COUNTRY_MAX_DOMESTIC_TRIP_KM.get(country, DEFAULT_MAX_DOMESTIC_TRIP_KM)


def _coordinates_match_country(latitude, longitude, country_code) -> bool | None:
    """True/False si se puede comprobar, None si no hay caja para ese pais."""
    box = COUNTRY_BOUNDING_BOXES.get(str(country_code or "").strip().upper())
    if not box:
        return None
    lat = _safe_float(latitude)
    lon = _safe_float(longitude)
    if lat is None or lon is None:
        return None
    lat_min, lat_max, lon_min, lon_max = box
    return lat_min <= lat <= lat_max and lon_min <= lon <= lon_max


def _profile_coordinates_are_consistent(profile: dict) -> bool:
    """Un perfil con coordenadas fuera de su propio pais no vale."""
    if not isinstance(profile, dict):
        return True
    country = profile.get("country_code") or profile.get("country_hint")
    verdict = _coordinates_match_country(
        profile.get("latitude"), profile.get("longitude"), country
    )
    return verdict is not False


def _drop_inconsistent_coordinates(profile: dict, team_name: str = "") -> dict:
    """Borra coordenadas incompatibles con el pais declarado del perfil.

    No se corrigen a ojo: se eliminan para que el resto de la cadena vuelva a
    resolverlas, y si no lo consigue el partido se queda sin distancia de
    viaje. Un dato ausente es recuperable; uno inventado llega al PDF.
    """
    if _profile_coordinates_are_consistent(profile):
        return profile
    cleaned = dict(profile or {})
    for field in ("latitude", "longitude", "city", "timezone"):
        cleaned.pop(field, None)
    cleaned["coordinates_rejected"] = True
    cleaned["coordinates_rejected_reason"] = (
        f"coordenadas ({profile.get('latitude')}, {profile.get('longitude')}) "
        f"fuera de {profile.get('country_code') or profile.get('country_hint') or '?'}"
        + (f" para {team_name}" if team_name else "")
    )
    return cleaned


def _known_club_profile(team_name: str) -> dict:
    canonical = _canonical_team_name(team_name)
    normalized = _normalize_team_name(canonical)
    profile = KNOWN_CLUB_PROFILES.get(normalized)
    if profile:
        return dict(profile)
    profile = KNOWN_CLUB_PROFILES.get(_normalize_team_name(team_name))
    return dict(profile) if profile else {}


def _club_api_for_history(team_name: str, team_api: dict | None) -> dict:
    """Ficha con idTeam/idLeague, aunque searchteams haya fallado."""
    api = dict(team_api or {})
    known = _known_club_profile(team_name)
    if not known:
        return api
    if not str(api.get("idTeam") or "").strip():
        api["idTeam"] = known["idTeam"]
    if not str(api.get("idLeague") or "").strip() or _is_non_domestic_competition(
        _infer_league_key_from_sportsdb(api)
    ):
        api["idLeague"] = known["idLeague"]
        api.setdefault("strLeague", known.get("strLeague"))
        api.setdefault("strTeam", known.get("strTeam"))
        api.setdefault("strCountry", known.get("strCountry"))
        api.setdefault("strSport", "Soccer")
    return api


def _es_seleccion(team_name: object) -> bool:
    return _normalize_team_name(_canonical_team_name(str(team_name or ""))) in NATIONAL_TEAM_COUNTRY_HINTS


def _es_partido_de_selecciones(match: dict) -> bool:
    return _es_seleccion(match.get("local", "")) and _es_seleccion(match.get("visitante", ""))


def _guess_country_hint(team_name: str, fallback: str | None = None) -> str | None:
    canonical = _canonical_team_name(team_name)
    normalized = _normalize_team_name(canonical)
    known = TEAM_COUNTRY_HINTS.get(normalized)
    if known:
        return known
    if fallback:
        return fallback
    if normalized in NATIONAL_TEAM_COUNTRY_HINTS:
        return NATIONAL_TEAM_COUNTRY_HINTS[normalized]
    lower_name = canonical.lower()
    if any(
        token in lower_name
        for token in [" madrid", " bilbao", " barcelona", " sevilla", " osasuna", " gijon", " malaga"]
    ):
        return "ES"
    if any(token in lower_name for token in [" united", " city", " town", " rovers", " albion", " wednesday"]):
        return "GB"
    return None


_SUFIJO_CATEGORIA_RE = re.compile(r"\(\s*([mf])\s*\)", re.IGNORECASE)
_MARCA_FEMENINA_FINAL_RE = re.compile(r"\s(w|fem|femenino|femenina|women)\.?$", re.IGNORECASE)
_PISTAS_FEMENINAS = (
    # "femeni" cubre tambien el catalan -Barcelona Femeni, Espanyol Femeni-,
    # que es como los nombra el proveedor y no lleva la n final.
    "femeni", "femenil", "women", "woman", "female", "damer", "damlag",
    "kvinner", "frauen", "feminin", "liga f", "wsl", "nwsl", "5106",
)


def _categoria_por_nombre(nombre: str) -> str | None:
    """Categoria que la quiniela oficial sella en el nombre del equipo.

    La LAE escribe "R.MADRID (F)" y "BADALONA W.". Es la unica fuente fiable
    que hay por partido: los proveedores externos no distinguen, y buscar
    "R.MADRID (F)" en TheSportsDB devuelve el primer equipo masculino.
    """
    texto = str(nombre or "").strip()
    if not texto:
        return None
    marca = _SUFIJO_CATEGORIA_RE.search(texto)
    if marca:
        return "female" if marca.group(1).lower() == "f" else "male"
    if _MARCA_FEMENINA_FINAL_RE.search(texto):
        return "female"
    return None


def _parece_femenino(*textos: object) -> bool:
    """True si el texto de un proveedor se identifica como femenino."""
    plano = _normalize_ascii(" ".join(str(t or "") for t in textos)).lower()
    if _SUFIJO_CATEGORIA_RE.search(plano) and "(f)" in plano.replace(" ", ""):
        return True
    return any(pista in plano for pista in _PISTAS_FEMENINAS)


def _nombre_para_el_proveedor(match: dict, lado: str) -> str:
    """Con que nombre buscar a este equipo en TheSportsDB.

    `fetch_the_sportsdb_team` mira el sufijo del nombre para decidir si busca la
    seccion femenina; sin el se trae el primer equipo masculino. El nombre que
    lleva el partido ya viene canonizado -"Alavés"- y ha perdido la marca, asi
    que para un cruce femenino se usa el del boleto, "ALAVÉS (F)".

    Solo para femenino: en las jornadas europeas el boleto sella "(M)", y ese
    sufijo no ayuda a encontrar a nadie -ningun proveedor llama asi al Madrid-,
    asi que ahi se sigue buscando como hasta ahora.
    """
    lae = str(match.get(f"{lado}_lae") or "").strip()
    if lae and _categoria_por_nombre(lae) == "female":
        return lae
    return str(match.get(lado) or "").strip()


def _categoria_del_partido(match: dict) -> str | None:
    """Categoria del cruce, mirando los dos equipos del boleto.

    El nombre del boleto va primero porque es el unico que sella la categoria.
    Los otros dos llegan del proveedor de cuotas o ya canonizados, y ahi el
    sufijo se ha perdido: "ALAVÉS (F)" viaja como "Alavés" y no se distingue
    del masculino. Cuando eso pasaba, la guarda de mas abajo no saltaba y el
    partido acababa resuelto contra Segunda -con el Granada masculino dentro-.
    """
    for lado in ("local_lae", "visitante_lae", "local", "visitante"):
        categoria = _categoria_por_nombre(match.get(lado, ""))
        if categoria:
            return categoria
    return None


# Ligas masculinas por id de TheSportsDB (LaLiga, Segunda, Premier, Serie A,
# Bundesliga, Ligue 1, Eredivisie, Primeira, Champions, Europa, Conference).
_LIGAS_MASCULINAS_SPORTSDB = {
    "4335", "4400", "4328", "4332", "4331", "4334", "4337", "4344", "4480", "4481", "5071",
}


def _categoria_por_competicion(match: dict) -> str | None:
    """Categoria que dice la COMPETICION del partido, no el texto del boleto.

    16-oct-2026: la J12 llego de la LAE sin sufijo (M)/(F) ("RAYO",
    "BARCELONA") y el historico se publico con gender "", asi que el backend no
    pudo verificar la categoria. LaLiga/Segunda/UEFA de clubes son masculinas;
    Liga F es femenina. Las claves de The Odds API ("soccer_...") son todas
    masculinas salvo las que dicen "womens", que coge _parece_femenino.
    """
    textos = (match.get("league_key"), match.get("league"), match.get("league_name"))
    if _parece_femenino(*textos):
        return "female"
    for valor in textos[:2]:
        clave = _canonical_league_key(valor)
        if not clave:
            continue
        if clave.startswith("soccer_"):
            return "male"
        if clave.startswith("sportsdb_") and clave.split("_", 1)[1] in _LIGAS_MASCULINAS_SPORTSDB:
            return "male"
    return None


def _categoria_publicable(match: dict) -> str:
    """La del boleto si la sella; si no, la de la competicion; si no, ""."""
    return _categoria_del_partido(match) or _categoria_por_competicion(match) or ""


_MARCAS_FEMENINAS_RE = re.compile(
    r"\b(femenin[oa]|femenines|femeni|femenil|women'?s?|ladies"
    r"|damer|damlag|kvinner|feminine|feminin|frauen)\b",
    re.IGNORECASE,
)


def _sin_marca_femenina(nombre: str) -> str:
    """El nombre del club, sin la palabra que marca la categoria.

    "Real Madrid Femenino" y "R.MADRID (F)" son el mismo club: para medir
    parecido hay que compararlos sin la marca, o el parecido se hunde por una
    palabra de mas y el candidato correcto se descarta.
    """
    # Sin quitar acentos, "Femeni" no casa con "Femeni" del catalan y el
    # candidato correcto se descarta por parecido. Solo se usa para comparar,
    # asi que perder los acentos aqui no tiene coste.
    texto = _normalize_ascii(_strip_gender_suffix(str(nombre or "")))
    texto = _MARCAS_FEMENINAS_RE.sub(" ", texto)
    return re.sub(r"\s+", " ", texto).strip()


def _strip_gender_suffix(team_name: str) -> str:
    """Quita el sufijo de categoria que anade la quiniela oficial.

    "ALAVES (F)" y "VALENCIA (F)" son el equipo femenino del mismo club y
    juegan en la misma ciudad. Para localizar, el sufijo sobra; para
    identificar la categoria NO se usa esta funcion.
    """
    return re.sub(
        r"\s*\((?:f|fem|femenino|femenina|w|women)\)\s*$",
        "",
        str(team_name or "").strip(),
        flags=re.IGNORECASE,
    ).strip()


_SIGLAS_DE_CLUB_RE = re.compile(r"^(?:fc|cf|cd|ud|sd|ad|as|kaa|ce) | (?:fc|f c|cf|c f|cd|ud|sd|ad|bc|sc)$")
# "Andorra" puede ser la seleccion y "Paris FC" no es el PSG.
_NOMBRES_SIN_SIGLAS_AMBIGUOS = {"andorra", "paris", "sporting", "racing", "union", "real", "inter", "nacional"}

# Los clubes de clubes_estadios.py mandan sobre el proveedor, el callejero y la
# cache, igual que las selecciones. Si un nombre ya es de una seleccion no se toca.
for _liga, _filas in CLUBES.items():
    for _nombre, _codigo, _ciudad, _huso, _lat, _lon, _alias in _filas:
        _sitio = {
            "query": _ciudad,
            "city": _ciudad,
            "country": PAISES_DE_CLUBES[_codigo],
            "country_code": _codigo,
            "timezone": _huso,
            "latitude": _lat,
            "longitude": _lon,
            "force": True,
        }
        for _a in (_nombre, *_alias):
            for _clave in {_normalize_team_name(_a), _normalize_team_name(_canonical_team_name(_a))}:
                if _clave and not TEAM_LOCATION_OVERRIDES.get(_clave, {}).get("force"):
                    TEAM_LOCATION_OVERRIDES[_clave] = _sitio


def _team_location_override(team_name: str) -> dict:
    raw = str(team_name or "").strip()
    without_gender = _strip_gender_suffix(raw)
    keys = []
    for candidate in (raw, without_gender):
        if not candidate:
            continue
        for key in (
            _normalize_team_name(_canonical_team_name(candidate)),
            _normalize_ascii(candidate).lower(),
        ):
            if key and key not in keys:
                keys.append(key)
            de_espn = _normalize_team_name(_ALIAS_CLUB_ESPN.get(key, ""))
            if de_espn and de_espn not in keys:
                keys.append(de_espn)
            # "Girona FC", "Burgos CF", "Falkirk F.C.": las siglas del club no
            # cambian donde juega. Solo se quitan del final o del principio, y
            # nunca si lo que queda es un nombre que comparten varios.
            sin_siglas = _SIGLAS_DE_CLUB_RE.sub("", key).strip()
            if sin_siglas and sin_siglas != key and sin_siglas not in _NOMBRES_SIN_SIGLAS_AMBIGUOS:
                if sin_siglas not in keys:
                    keys.append(sin_siglas)
    for key in keys:
        if key in TEAM_LOCATION_OVERRIDES:
            return TEAM_LOCATION_OVERRIDES.get(key, {})
    return {}


def _apply_location_override_fields(profile: dict, team_name: str) -> dict:
    enriched = dict(profile or {})
    override = _team_location_override(team_name)
    if not override:
        return enriched
    if override.get("force"):
        # Seleccion: la ficha del proveedor o la cache pueden venir de un
        # homonimo (Grecia, Costa Rica). Se pisa todo, huso incluido.
        for field in ["city", "country", "country_code", "timezone", "latitude", "longitude"]:
            enriched[field] = override.get(field)
        enriched["location_hint"] = override.get("query", "")
        return enriched
    for field in ["city", "country", "country_code", "timezone", "latitude", "longitude"]:
        if override.get(field) not in {None, ""} and (
            field in {"latitude", "longitude"} or enriched.get(field) in {None, ""}
        ):
            enriched[field] = override.get(field)
    if not str(enriched.get("location_hint", "")).strip() and override.get("query"):
        enriched["location_hint"] = override.get("query", "")
    return enriched


def _extract_location_hint(summary: str) -> str:
    patterns = [
        r"based in ([^.;]+)",
        r"from ([^.;]+)",
        r"located in ([^.;]+)",
        r"plays in ([^.;]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, summary, flags=re.IGNORECASE)
        if match:
            return match.group(1).strip()
    return ""


def _clean_location_hint(location_hint: str) -> str:
    if not location_hint:
        return ""
    cleaned = re.split(r"\bthat\b|\bwhich\b|\bwhere\b|\bcompetes\b", location_hint, maxsplit=1)[0]
    cleaned = cleaned.replace("\n", " ").strip(" ,.;")
    cleaned = re.sub(
        r"^(?:the\s+)?(?:city|town|municipality|borough|village|suburb)\s+of\s+",
        "",
        cleaned,
        flags=re.IGNORECASE,
    ).strip(" ,.;")
    return cleaned


def _search_wikipedia_title(team_name: str, country_hint: str | None = None) -> str:
    country_label = COUNTRY_LABELS.get(country_hint or "", "")
    canonical_team = _canonical_team_name(team_name)
    if _normalize_team_name(canonical_team) in NATIONAL_TEAM_COUNTRY_HINTS:
        queries = [
            f"{canonical_team} national football team",
            f"{canonical_team} national soccer team",
            canonical_team,
            team_name,
        ]
    else:
        queries = [
            f"{team_name} {country_label} football club".strip(),
            f"{team_name} football club",
            f"{team_name} {country_label} soccer club".strip(),
            f"{team_name} soccer club",
            canonical_team,
            team_name,
        ]
    for query in queries:
        try:
            data = _request_json(
                WIKI_API_URL,
                params={
                    "action": "opensearch",
                    "search": query,
                    "limit": 5,
                    "namespace": 0,
                    "format": "json",
                },
                timeout=20,
            )
        except Exception:
            continue
        if isinstance(data, list) and len(data) > 1 and data[1]:
            return str(data[1][0]).strip()
    return team_name


def _fetch_wikipedia_page_data(title: str) -> dict:
    try:
        data = _request_json(
            WIKI_API_URL,
            params={
                "action": "query",
                "prop": "extracts|coordinates",
                "titles": title,
                "redirects": 1,
                "exintro": 1,
                "explaintext": 1,
                "format": "json",
            },
            timeout=20,
        )
    except Exception:
        return {}
    pages = (((data or {}).get("query") or {}).get("pages") or {})
    if not pages:
        return {}
    page = next(iter(pages.values()))
    coords = (page.get("coordinates") or [{}])[0]
    final_title = str(page.get("title", title)).strip()
    return {
        "title": final_title,
        "summary": str(page.get("extract", "")).strip(),
        "latitude": coords.get("lat"),
        "longitude": coords.get("lon"),
        "wikipedia_url": "https://en.wikipedia.org/wiki/"
        + urllib.parse.quote(final_title.replace(" ", "_")),
    }


def _geocode_location(name: str, country_hint: str | None = None) -> dict:
    if not name:
        return {}
    cache_key = f"geocode:{_normalize_team_name(name)}:{country_hint or ''}"
    cached = _cache_get(GEOCODING_CACHE, cache_key, GENERIC_CACHE_MAX_AGE_SECONDS)
    if cached is not None:
        return dict(cached or {})
    params = {"name": name, "count": 1, "language": "en", "format": "json"}
    if country_hint:
        params["countryCode"] = country_hint
    try:
        data = _request_json(OPEN_METEO_GEOCODING_URL, params=params, timeout=20)
    except Exception:
        data = {}
    results = (data or {}).get("results") or []
    if results:
        result = results[0]
        payload = {
            "latitude": result.get("latitude"),
            "longitude": result.get("longitude"),
            "city": result.get("name", ""),
            "country": result.get("country", ""),
            "country_code": result.get("country_code", ""),
            "timezone": result.get("timezone", ""),
        }
        _cache_set(GEOCODING_CACHE, cache_key, payload)
        return payload
    try:
        fallback_results = _request_json(
            NOMINATIM_SEARCH_URL,
            params={
                "q": name,
                "format": "jsonv2",
                "limit": 1,
                "addressdetails": 1,
                **({"countrycodes": str(country_hint).lower()} if country_hint else {}),
            },
            timeout=20,
        )
    except Exception:
        fallback_results = []
    if not fallback_results:
        _cache_set(GEOCODING_CACHE, cache_key, {})
        return {}
    result = fallback_results[0]
    address = result.get("address") or {}
    payload = {
        "latitude": _safe_float(result.get("lat")),
        "longitude": _safe_float(result.get("lon")),
        "city": address.get("city")
        or address.get("town")
        or address.get("village")
        or address.get("municipality")
        or result.get("name", ""),
        "country": address.get("country", ""),
        "country_code": str(address.get("country_code", "")).upper(),
        "timezone": "",
    }
    _cache_set(GEOCODING_CACHE, cache_key, payload)
    return payload


def _geocode_location_fast(name: str, country_hint: str | None = None) -> dict:
    if not name:
        return {}
    cache_key = f"geocode:{_normalize_team_name(name)}:{country_hint or ''}"
    cached = _cache_get(GEOCODING_CACHE, cache_key, GENERIC_CACHE_MAX_AGE_SECONDS)
    if cached is not None:
        return dict(cached or {})
    params = {"name": name, "count": 1, "language": "en", "format": "json"}
    if country_hint:
        params["countryCode"] = country_hint
    try:
        data = _request_json(OPEN_METEO_GEOCODING_URL, params=params, timeout=6)
    except Exception:
        data = {}
    results = (data or {}).get("results") or []
    if not results:
        return {}
    result = results[0]
    payload = {
        "latitude": result.get("latitude"),
        "longitude": result.get("longitude"),
        "city": result.get("name", ""),
        "country": result.get("country", ""),
        "country_code": result.get("country_code", ""),
        "timezone": result.get("timezone", ""),
    }
    _cache_set(GEOCODING_CACHE, cache_key, payload)
    return payload


def _geocode_team_profile_candidates(
    team_name: str,
    country_hint: str | None,
    *extra_hints: str,
) -> tuple[dict, str]:
    override = _team_location_override(team_name)
    candidates = []
    for candidate in [override.get("query", ""), *extra_hints, team_name]:
        cleaned = _clean_location_hint(str(candidate or "").strip())
        if cleaned and cleaned not in candidates:
            candidates.append(cleaned)
    for candidate in candidates:
        geocoded = _geocode_location(candidate, country_hint)
        if geocoded.get("latitude") is not None and geocoded.get("longitude") is not None:
            return geocoded, candidate
    return {}, candidates[0] if candidates else ""


def _wikipedia_page_is_a_football_entity(wiki_data: dict) -> bool:
    """¿El artículo va de fútbol, o hemos caído en otra cosa?"""
    text = f"{(wiki_data or {}).get('title', '')} {(wiki_data or {}).get('summary', '')}".lower()
    if not text.strip():
        return False
    return bool(
        re.search(
            r"\b(football|soccer|f\.?\s?c\.?|c\.?\s?f\.?|futbol|fútbol|"
            r"balompi[eé]|club deportivo|sporting club|sports club)\b",
            text,
        )
    )


def _repair_profile_location(
    team_name: str,
    profile: dict,
    country_hint: str | None = None,
    *extra_hints: str,
) -> dict:
    # Antes de nada, tirar coordenadas incoherentes que vengan de la caché:
    # así el resto de la función vuelve a resolverlas de cero.
    repaired = _apply_location_override_fields(
        _drop_inconsistent_coordinates(profile or {}, team_name), team_name
    )
    expected_country_code = str(country_hint or "").strip().upper()
    actual_country_code = str(repaired.get("country_code") or "").strip().upper()
    if expected_country_code and actual_country_code != expected_country_code:
        for field in [
            "location_hint", "city", "country", "country_code", "timezone", "latitude", "longitude"
        ]:
            repaired.pop(field, None)
    resolved_country_hint = _guess_country_hint(
        team_name,
        country_hint or repaired.get("country_code") or repaired.get("country_hint"),
    )
    geocoded, best_hint = _geocode_team_profile_candidates(
        team_name,
        resolved_country_hint,
        repaired.get("location_hint", ""),
        repaired.get("city", ""),
        *extra_hints,
    )
    override = _team_location_override(team_name)
    repaired["team"] = team_name
    repaired["country_hint"] = resolved_country_hint
    repaired["cache_version"] = TEAM_PROFILE_CACHE_VERSION
    if best_hint:
        repaired["location_hint"] = override.get("query") or best_hint
    if repaired.get("latitude") is None and geocoded.get("latitude") is not None:
        repaired["latitude"] = geocoded.get("latitude")
    if repaired.get("longitude") is None and geocoded.get("longitude") is not None:
        repaired["longitude"] = geocoded.get("longitude")
    if not str(repaired.get("city", "")).strip() and geocoded.get("city"):
        repaired["city"] = geocoded.get("city", "")
    if not str(repaired.get("country", "")).strip() and geocoded.get("country"):
        repaired["country"] = geocoded.get("country", "")
    if not str(repaired.get("country_code", "")).strip() and geocoded.get("country_code"):
        repaired["country_code"] = geocoded.get("country_code", "")
    if not str(repaired.get("timezone", "")).strip() and geocoded.get("timezone"):
        repaired["timezone"] = geocoded.get("timezone", "")
    return _drop_inconsistent_coordinates(
        _apply_location_override_fields(repaired, team_name), team_name
    )


def _sportsdb_location_hints(team_api: dict, sportsdb_event: dict | None = None) -> list[str]:
    sportsdb_event = sportsdb_event or {}
    country = str((team_api or {}).get("strCountry", "")).strip()
    raw_hints = [
        (sportsdb_event or {}).get("strCity", ""),
        (team_api or {}).get("strLocation", ""),
        (team_api or {}).get("strStadiumLocation", ""),
        (team_api or {}).get("strStadium", ""),
    ]
    hints = []
    for raw_hint in raw_hints:
        hint = str(raw_hint or "").strip(" .,\t\r\n")
        if not hint:
            continue
        variants = [hint]
        if country and country.lower() not in hint.lower():
            variants.append(f"{hint}, {country}")
        for variant in variants:
            if variant and variant not in hints:
                hints.append(variant)
    return hints


def _sportsdb_location_profile(team_name: str, team_api: dict, sportsdb_event: dict | None = None) -> dict:
    hints = _sportsdb_location_hints(team_api, sportsdb_event)
    if not hints:
        return {}
    for hint in hints[:3]:
        geocoded = _geocode_location_fast(hint)
        if geocoded.get("latitude") is None or geocoded.get("longitude") is None:
            continue
        profile = {
            "team": team_name,
            "country_hint": geocoded.get("country_code", ""),
            "wikipedia_title": "",
            "summary": "",
            "wikipedia_url": "",
            "location_hint": hint,
            "city": geocoded.get("city", ""),
            "country": geocoded.get("country", ""),
            "country_code": geocoded.get("country_code", ""),
            "timezone": geocoded.get("timezone", ""),
            "latitude": geocoded.get("latitude"),
            "longitude": geocoded.get("longitude"),
            "cache_version": TEAM_PROFILE_CACHE_VERSION,
        }
        return _drop_inconsistent_coordinates(
            _apply_location_override_fields(profile, team_name), team_name
        )
    return {}


def fetch_team_profile(team_name: str, country_hint: str | None = None) -> dict:
    cached = _cache_get(TEAM_PROFILE_CACHE, team_name)
    canonical_team = _canonical_team_name(team_name)
    is_national_team = _normalize_team_name(canonical_team) in NATIONAL_TEAM_COUNTRY_HINTS
    cached_title = _normalize_team_name(str((cached or {}).get("wikipedia_title", "")))
    cached_is_national_profile = (
        not is_national_team
        or "national football team" in cached_title
        or "national soccer team" in cached_title
    )
    expected_country_code = str(country_hint or "").strip().upper()
    cached_country_code = str((cached or {}).get("country_code") or "").strip().upper()
    cached_country_matches = not expected_country_code or cached_country_code == expected_country_code
    if (
        cached
        and cached.get("cache_version") == TEAM_PROFILE_CACHE_VERSION
        and cached.get("latitude") is not None
        and cached.get("longitude") is not None
        and cached_is_national_profile
        and cached_country_matches
        # Una caché envenenada seguiría sirviendo Filipinas para siempre.
        and _profile_coordinates_are_consistent(cached)
    ):
        return _apply_location_override_fields(cached, team_name)

    resolved_country_hint = _guess_country_hint(team_name, country_hint)
    wiki_title = _search_wikipedia_title(team_name, resolved_country_hint)
    wiki_data = _fetch_wikipedia_page_data(wiki_title)
    location_hint = _clean_location_hint(_extract_location_hint(wiki_data.get("summary", "")))
    geocoded, best_hint = _geocode_team_profile_candidates(
        team_name,
        resolved_country_hint,
        location_hint,
        wiki_data.get("title", ""),
    )

    # Las coordenadas de Wikipedia tienen prioridad, pero solo si el artículo
    # es de un club de fútbol y cae dentro del país del equipo. Buscar
    # "BETIS" devolvía "Betis Church" y "ALAVES (F)" devolvía "Alaverdi,
    # Armenia": artículos reales, coordenadas reales, equipo equivocado.
    latitude = wiki_data.get("latitude")
    longitude = wiki_data.get("longitude")
    if latitude is not None and longitude is not None:
        reference_country = (
            geocoded.get("country_code") or resolved_country_hint or ""
        )
        if not _wikipedia_page_is_a_football_entity(wiki_data):
            latitude = longitude = None
        elif _coordinates_match_country(latitude, longitude, reference_country) is False:
            latitude = longitude = None
    if latitude is None or longitude is None:
        latitude = geocoded.get("latitude")
        longitude = geocoded.get("longitude")

    profile = {
        "team": team_name,
        "country_hint": resolved_country_hint,
        "wikipedia_title": wiki_data.get("title", wiki_title),
        "summary": wiki_data.get("summary", ""),
        "wikipedia_url": wiki_data.get("wikipedia_url", ""),
        "location_hint": best_hint or location_hint,
        "city": geocoded.get("city", ""),
        "country": geocoded.get("country", ""),
        "country_code": geocoded.get("country_code", resolved_country_hint or ""),
        "timezone": geocoded.get("timezone", ""),
        "latitude": latitude,
        "longitude": longitude,
        "cache_version": TEAM_PROFILE_CACHE_VERSION,
    }
    profile = _apply_location_override_fields(profile, team_name)
    profile = _drop_inconsistent_coordinates(profile, team_name)
    _cache_set(TEAM_PROFILE_CACHE, team_name, profile)
    return profile


# 15/12/2026: Google respondia 429 en casi todos los ciclos. Cada modulo pedia
# por su cuenta y sin pausa, unas 18 busquedas por equipo. Ahora todo pasa por
# aqui: una peticion cada poco entre todos los hilos, y si se satura, se para.
_RITMO_NOTICIAS = noticias_actualidad.Ritmo(
    pausa=float(os.getenv("QUINIAI_NEWS_PAUSA", "1.3") or 1.3)
)


def _pedir_google_news(consulta: str, max_age_days: int | None = None, edicion: dict | None = None) -> str:
    """RSS de Google News. Sin limite de fecha, 92 de cada 100 resultados eran viejos."""
    if max_age_days and "when:" not in consulta:
        consulta = f"{consulta} when:{int(max_age_days)}d"
    parametros = {
        "q": consulta,
        "hl": NEWS_LANGUAGE,
        "gl": NEWS_COUNTRY,
        "ceid": f"{NEWS_COUNTRY}:{NEWS_LANGUAGE}",
        **(edicion or {}),
    }
    return _RITMO_NOTICIAS.pedir(lambda: _request_text(GOOGLE_NEWS_RSS_URL, params=parametros, timeout=20))


def _noticias_de_antes(cache: dict, clave: str, vacio, max_horas: int = 72):
    """Si la busqueda falla se sirve lo ultimo bueno y NO se guarda nada.

    Antes un 429 se guardaba como "cero noticias" y pisaba seis horas las
    que ya habia: el equipo se quedaba mudo sin que nadie lo viera.
    """
    previo = _cache_get(cache, clave, max_horas * 3600)
    return previo if previo else vacio


def _parse_google_news_rss(xml_text: str) -> list:
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return []
    items = []
    for item in root.findall("./channel/item"):
        source = item.find("source")
        items.append(
            {
                "title": _strip_google_suffix(item.findtext("title", "")),
                "link": item.findtext("link", ""),
                "published_at": item.findtext("pubDate", ""),
                "source": source.text.strip() if source is not None and source.text else "",
            }
        )
    return items


def _parse_generic_rss(xml_text: str, default_source: str = "") -> list:
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return []
    items = []
    for item in root.findall(".//item"):
        source = item.find("source")
        title = (item.findtext("title", "") or "").strip()
        if not title:
            continue
        items.append(
            {
                "title": _strip_google_suffix(title),
                "link": item.findtext("link", ""),
                "published_at": item.findtext("pubDate", "") or item.findtext("published", ""),
                "source": (source.text.strip() if source is not None and source.text else default_source),
            }
        )
    if items:
        return items
    atom_ns = {"atom": "http://www.w3.org/2005/Atom"}
    for entry in root.findall(".//atom:entry", atom_ns):
        title = (entry.findtext("atom:title", "", atom_ns) or "").strip()
        if not title:
            continue
        link_node = entry.find("atom:link", atom_ns)
        source_node = entry.find("atom:source/atom:title", atom_ns)
        items.append(
            {
                "title": _strip_google_suffix(title),
                "link": (link_node.get("href", "") if link_node is not None else ""),
                "published_at": entry.findtext("atom:updated", "", atom_ns)
                or entry.findtext("atom:published", "", atom_ns),
                "source": (source_node.text.strip() if source_node is not None and source_node.text else default_source),
            }
        )
    return items


def _discover_feed_urls(html_text: str, base_url: str) -> list[str]:
    feeds = []
    pattern = re.compile(
        r'<link[^>]+type=["\'](?:application|text)/(?:rss|atom)\+xml["\'][^>]+href=["\']([^"\']+)["\']',
        flags=re.IGNORECASE,
    )
    for href in pattern.findall(html_text):
        resolved = href if href.startswith("http") else urllib.parse.urljoin(base_url, href)
        if resolved not in feeds:
            feeds.append(resolved)
    return feeds[:4]


def _fetch_cached_html(url: str, cache_key: str, ttl_seconds: int = 12 * 3600) -> str:
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, ttl_seconds)
    if cached:
        return str(cached)
    html_text = _request_text(url, timeout=20)
    _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, html_text)
    return html_text


def _parse_eduardo_upcoming_jornadas(html_text: str) -> list[dict]:
    jornadas = []
    block_pattern = re.compile(
        r'<div[^>]*c-ayudas-proximas__tabla-partidos__titulo[^>]*>\s*JORNADA\s+(\d+)\s*-\s*([^<]+?)\s*</div>(.*?)(?=<div[^>]*c-ayudas-proximas__tabla-partidos__titulo|</app-ayudas-proximas>|$)',
        flags=re.IGNORECASE | re.DOTALL,
    )
    slot_pattern = re.compile(
        r'<p[^>]*title="([^"]+?)"[^>]*>.*?<span[^>]*c-equipos__number[^>]*>\s*(\d+)\s*</span>.*?<div[^>]*c-marcador-horario__time__hour[^>]*>\s*([^<]*)\s*</div>',
        flags=re.IGNORECASE | re.DOTALL,
    )
    day_pattern = re.compile(r'<div[^>]*c-marcador-horario__time__day[^>]*>\s*([^<]*)\s*</div>', flags=re.IGNORECASE)
    
    for jornada_match in block_pattern.finditer(html_text):
        jornada_num = _safe_int(jornada_match.group(1))
        jornada_date = html.unescape(jornada_match.group(2)).strip()
        block = jornada_match.group(3)
        slots = []
        for slot_match in slot_pattern.finditer(block):
            title = html.unescape(slot_match.group(1)).strip()
            position = _safe_int(slot_match.group(2))
            hour = html.unescape(slot_match.group(3)).strip()
            
            day_match = day_pattern.search(slot_match.group(0))
            day_str = html.unescape(day_match.group(1)).strip().upper() if day_match else ""
            
            if not position or " - " not in title:
                continue
            local_team, away_team = [part.strip() for part in title.split(" - ", 1)]
            kickoff = ""
            if jornada_date and hour:
                # Filtrar horas por defecto que usa Losilla cuando no sabe la fecha
                if "por def" in hour.lower() or not hour.strip():
                    kickoff = ""
                else:
                    try:
                        base_dt = datetime.strptime(jornada_date, "%d/%m/%Y")
                        day_map = {"LUN": 0, "MAR": 1, "MIE": 2, "JUE": 3, "VIE": 4, "SAB": 5, "DOM": 6}
                        if day_str in day_map:
                            target_day = day_map[day_str]
                            base_day = base_dt.weekday()
                            # Ventana tipica del boleto: vie..lun en torno a la
                            # fecha de la jornada. Con base=sabado, LUN tiene que
                            # ser +2 (12/10), no -5 (05/10). El corte anterior
                            # (diff>1 / diff<-5) sesgaba al pasado: Burgos-Granada
                            # y Oviedo-Eibar de la J12 se quedaron en el lunes
                            # ANTERIOR, sin cuotas que lo corrigieran, y ESPN no
                            # los rescataba (busca a +/-36 h de esa hora mala).
                            diff = target_day - base_day
                            if diff > 3:
                                diff -= 7
                            elif diff < -2:
                                diff += 7
                            match_date_str = (base_dt + timedelta(days=diff)).strftime("%d/%m/%Y")
                        else:
                            match_date_str = jornada_date
                            
                        local_dt = datetime.strptime(
                            f"{match_date_str} {hour}",
                            "%d/%m/%Y %H:%M",
                        ).replace(tzinfo=MADRID_TZ)
                        kickoff = local_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
                    except Exception:
                        kickoff = ""
            slots.append(
                {
                    "position": position,
                    "local": _canonical_team_name(local_team),
                    "visitante": _canonical_team_name(away_team),
                    "percentages": {},
                    "kickoff": kickoff,
                    "date_label": jornada_date if kickoff else "",
                }
            )
        if slots:
            jornadas.append(
                {
                    "jornada": jornada_num,
                    "date_label": jornada_date,
                    "matches": [slot for slot in slots if slot.get("position", 0) < 15],
                    "pleno15": next((slot for slot in slots if slot.get("position") == 15), {}),
                }
            )
    return jornadas


def fetch_eduardo_upcoming_jornadas() -> list[dict]:
    cache_key = "eduardo:upcoming-jornadas"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, 30 * 60)
    if cached:
        return list(cached)
    try:
        html_text = _fetch_cached_html(
            EDUARDO_QUINIELA_PROXIMAS_URL,
            "eduardo:proximas:html",
            ttl_seconds=30 * 60,
        )
        jornadas = _parse_eduardo_upcoming_jornadas(html_text)
    except Exception:
        jornadas = []
    _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, jornadas)
    return jornadas


def _eduardo_current_context() -> dict:
    cache_key = "eduardo:current-context"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, 15 * 60)
    if cached:
        return cached
    payload = {
        "ok": False,
        "source": "Eduardo Losilla",
        "source_url": EDUARDO_QUINIELA_PORCENTAJES_URL,
        "jornada": None,
        "temporada": None,
    }
    try:
        html_text = _fetch_cached_html(
            EDUARDO_QUINIELA_PORCENTAJES_URL,
            "eduardo:porcentajes:html",
            ttl_seconds=3 * 3600,
        )
        match = re.search(
            r"porcentajes_quinielista\?jornada=(\d+)&amp;temporada=(\d+)",
            html_text,
            flags=re.IGNORECASE,
        )
        if match:
            payload.update(
                {
                    "ok": True,
                    "jornada": int(match.group(1)),
                    "temporada": int(match.group(2)),
                }
            )
    except Exception as exc:
        payload["error"] = str(exc)
    if not payload.get("ok"):
        # Sin la pagina de porcentajes: lo guardado del ciclo anterior, que no
        # puede ir por delante de la primera de las proximas anunciadas (el
        # historico de Windows se quedo con la 15 el 2-oct). Sin nada guardado,
        # esa primera anunciada; nunca la ultima: Eduardo llega a anunciar
        # cuatro por delante. (Antes se tomaba la ultima anunciada, aunque luego
        # lo guardado la pisaba siempre.)
        guardada = _safe_int((QUINIELA_HISTORY or {}).get("current_jornada"))
        anunciadas = [
            _safe_int(jornada.get("jornada"))
            for jornada in fetch_eduardo_upcoming_jornadas()
            if _safe_int(jornada.get("jornada"))
        ]
        if anunciadas and (not guardada or guardada > min(anunciadas)):
            guardada = min(anunciadas)
        payload["jornada"] = guardada
        payload["temporada"] = _safe_int((QUINIELA_HISTORY or {}).get("season"))
        payload["ok"] = bool(payload.get("jornada") and payload.get("temporada"))
    _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, payload)
    return payload


def fetch_current_quiniela_jornada_number() -> int | None:
    return _safe_int(_eduardo_current_context().get("jornada"))


def _eduardo_parse_percentages_xml(xml_text: str, source_name: str, source_url: str) -> dict:
    root = ET.fromstring(xml_text)
    percentages = root.find(".//porcentajes")
    if percentages is None:
        raise ValueError("XML de Eduardo sin nodo porcentajes")
    slots = []
    for partido in percentages.findall(".//partido"):
        position = _safe_int(partido.attrib.get("num"))
        if not position:
            continue
        local_lae = html.unescape(partido.attrib.get("local", "")).strip()
        visitante_lae = html.unescape(partido.attrib.get("visitante", "")).strip()
        slots.append(
            {
                "position": position,
                "local": _canonical_team_name(local_lae),
                "visitante": _canonical_team_name(visitante_lae),
                # El nombre tal y como lo escribe el boleto, con su sufijo de
                # categoria. `_canonical_team_name` se lo quita a proposito
                # -"ALAVÉS (F)" no esta en ningun diccionario-, pero al tirar el
                # original se perdia la unica pista de que el partido es
                # femenino: el boleto escribe "ALAVÉS (F)" y aqui quedaba
                # "Alavés", que resuelve tan ricamente contra la liga
                # masculina. De ahi salia el Granada masculino colgado de un
                # partido de Liga F.
                "local_lae": local_lae,
                "visitante_lae": visitante_lae,
                "percentages": {
                    "1": _safe_float(partido.attrib.get("porc_1")),
                    "X": _safe_float(partido.attrib.get("porc_X")),
                    "2": _safe_float(partido.attrib.get("porc_2")),
                },
            }
        )
    return {
        "ok": bool(slots),
        "source": source_name,
        "url": source_url,
        "jornada": _safe_int(percentages.attrib.get("jornada")),
        "season": _safe_int(percentages.attrib.get("temporada")),
        "active": str(percentages.attrib.get("activo", "")).strip().lower() == "si",
        "matches": [slot for slot in slots if slot.get("position", 0) < 15],
        "pleno15": next((slot for slot in slots if slot.get("position") == 15), {}),
    }


def _fetch_eduardo_percentages_source(jornada: int, temporada: int, source: str) -> dict:
    base_url = EDUARDO_API_QUINIELISTA_URL if source == "quinielista" else EDUARDO_API_LAE_URL
    # La version va en la clave: el contenido cacheado lo produce el parser, y
    # al anadirle el nombre con sufijo de categoria las fichas guardadas por el
    # parser anterior se quedaron sin ese campo. Sin versionar, el codigo nuevo
    # seguia leyendo fichas viejas y el arreglo no se notaba hasta seis horas
    # despues -o nunca, porque cada ciclo las vuelve a guardar-.
    cache_key = f"eduardo:{source}:v2:{temporada}:{jornada}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, 6 * 3600)
    if cached:
        return cached
    source_name = (
        "Eduardo Losilla Quinielista" if source == "quinielista" else "Eduardo Losilla LAE"
    )
    params = {"jornada": jornada, "temporada": temporada}
    try:
        xml_text = _request_text(base_url, params=params, timeout=20)
        payload = _eduardo_parse_percentages_xml(
            xml_text,
            source_name=source_name,
            source_url=f"{base_url}?jornada={jornada}&temporada={temporada}",
        )
    except Exception as exc:
        payload = {
            "ok": False,
            "source": source_name,
            "url": f"{base_url}?jornada={jornada}&temporada={temporada}",
            "jornada": jornada,
            "season": temporada,
            "matches": [],
            "pleno15": {},
            "error": str(exc),
        }
    _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, payload)
    return payload


def fetch_quiniela_jornada_page(jornada: int, temporada: int | None = None) -> dict:
    context = _eduardo_current_context()
    season_value = _safe_int(temporada or context.get("temporada"))
    if not season_value:
        return {
            "ok": False,
            "source": "Eduardo Losilla LAE",
            "url": EDUARDO_QUINIELA_PORCENTAJES_URL,
            "jornada": jornada,
            "season": None,
            "matches": [],
            "pleno15": {},
            "error": "Temporada no disponible",
        }

    cache_key = f"eduardo:merged:v2:{season_value}:{jornada}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, 6 * 3600)
    if cached:
        return cached

    quinielista_payload = _fetch_eduardo_percentages_source(jornada, season_value, "quinielista")
    lae_payload = _fetch_eduardo_percentages_source(jornada, season_value, "lae")
    base_payload = lae_payload if lae_payload.get("ok") else quinielista_payload
    if not base_payload.get("ok"):
        payload = {
            "ok": False,
            "source": "Eduardo Losilla LAE",
            "url": EDUARDO_QUINIELA_PORCENTAJES_URL,
            "jornada": jornada,
            "season": season_value,
            "matches": [],
            "pleno15": {},
            "error": quinielista_payload.get("error") or lae_payload.get("error") or "Sin datos",
        }
        _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, payload)
        return payload

    slots_by_position: dict[int, dict] = {}
    for source_name, payload in (("quinielista", quinielista_payload), ("lae", lae_payload)):
        for slot in list(payload.get("matches", [])) + ([payload.get("pleno15")] if payload.get("pleno15") else []):
            position = _safe_int(slot.get("position"))
            if not position:
                continue
            current = slots_by_position.setdefault(
                position,
                {
                    "position": position,
                    "pleno15": position == 15,
                    "local": slot.get("local", ""),
                    "visitante": slot.get("visitante", ""),
                    "percentages": {},
                },
            )
            if not current.get("local"):
                current["local"] = slot.get("local", "")
            if not current.get("visitante"):
                current["visitante"] = slot.get("visitante", "")
            # El nombre con el sufijo de categoria tiene que sobrevivir a la
            # mezcla: es lo unico que dice que el partido es femenino. Manda la
            # fuente LAE, que es la que sella "(F)".
            for campo in ("local_lae", "visitante_lae"):
                valor = str(slot.get(campo) or "").strip()
                if valor and (source_name == "lae" or not current.get(campo)):
                    current[campo] = valor
            current.setdefault("percentages", {})[source_name] = slot.get("percentages", {})

    ordered_slots = [slots_by_position[position] for position in sorted(slots_by_position)]
    payload = {
        "ok": bool(ordered_slots),
        "source": "Eduardo Losilla LAE",
        "url": EDUARDO_QUINIELA_PORCENTAJES_URL,
        "jornada": jornada,
        "season": season_value,
        "active": bool(lae_payload.get("active") or quinielista_payload.get("active")),
        "matches": [slot for slot in ordered_slots if slot.get("position", 0) < 15],
        "pleno15": next((slot for slot in ordered_slots if slot.get("position") == 15), {}),
    }
    _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, payload)
    return payload


def fetch_external_feed(url: str, source_name: str, limit: int = 8) -> dict:
    cache_key = f"external:{url}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, NEWS_CACHE_TTL_SECONDS)
    if cached:
        return cached
    try:
        xml_text = _request_text(url, timeout=20)
        items = _clean_news_items(
            _parse_generic_rss(xml_text, default_source=source_name),
            COMPETITION_NEWS_MAX_AGE_DAYS,
            limit,
        )
        payload = {"ok": True, "items": items, "source_name": source_name, "url": url}
    except Exception as exc:
        payload = {
            "ok": False,
            "items": [],
            "source_name": source_name,
            "url": url,
            "error": str(exc),
        }
    _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, payload)
    return payload


def fetch_google_news_search(query: str, limit: int = 8, max_age_days: int = 14) -> dict:
    cache_key = f"google:{query}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, NEWS_CACHE_TTL_SECONDS)
    if cached:
        return cached
    try:
        xml_text = _pedir_google_news(query, max_age_days)
        items = _clean_news_items(_parse_google_news_rss(xml_text), max_age_days, limit)
        payload = {
            "ok": True,
            "items": items,
            "source_name": "Google News",
            "url": GOOGLE_NEWS_RSS_URL,
            "query": query,
        }
    except Exception as exc:
        payload = {
            "ok": False,
            "items": [],
            "source_name": "Google News",
            "url": GOOGLE_NEWS_RSS_URL,
            "query": query,
            "error": str(exc),
        }
    if payload.get("ok"):
        _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, payload)
    return payload


def fetch_competition_headlines(
    league_key: str, league_teams: list[str] | None = None, limit: int = 8
) -> dict:
    feeds = LEAGUE_EXTERNAL_FEEDS.get(league_key, [])
    all_items = []
    source_health = []
    for feed in feeds:
        if not feed.get("url"):
            continue
        payload = fetch_external_feed(feed["url"], feed["name"], limit=limit)
        source_health.append(
            {
                "name": payload.get("source_name", ""),
                "url": payload.get("url", ""),
                "ok": payload.get("ok", False),
                "items": len(payload.get("items", [])),
                "error": payload.get("error", ""),
            }
        )
        all_items.extend(payload.get("items", []))
    google_query = LEAGUE_NEWS_SEARCH_TERMS.get(league_key, "")
    if google_query:
        google_payload = fetch_google_news_search(
            google_query,
            limit=limit,
            max_age_days=COMPETITION_NEWS_MAX_AGE_DAYS,
        )
        source_health.append(
            {
                "name": google_payload.get("source_name", ""),
                "url": google_payload.get("url", ""),
                "ok": google_payload.get("ok", False),
                "items": len(google_payload.get("items", [])),
                "error": google_payload.get("error", ""),
            }
        )
        for item in google_payload.get("items", []):
            enriched = dict(item)
            enriched["_relevance"] = _competition_relevance_score(enriched, league_key, league_teams)
            if enriched["_relevance"] <= 0:
                continue
            all_items.append(enriched)
    filtered_items = []
    for item in all_items:
        enriched = dict(item)
        if _is_low_signal_source(enriched.get("source", "")):
            continue
        enriched["_relevance"] = max(
            float(enriched.get("_relevance", 0.0) or 0.0),
            _competition_relevance_score(enriched, league_key, league_teams),
        )
        if enriched["_relevance"] <= 0:
            continue
        filtered_items.append(enriched)
    deduped = []
    seen = set()
    for item in filtered_items:
        key = (item.get("title", ""), item.get("link", ""))
        if key in seen:
            continue
        seen.add(key)
        deduped.append(item)
    return {
        "league": league_key,
        "items": _clean_news_items(deduped, COMPETITION_NEWS_MAX_AGE_DAYS, limit),
        "source_health": source_health,
    }


def _summarize_news_signals(items: list) -> dict:
    signals = {
        "injury_count": 0,
        "rotation_count": 0,
        "discipline_count": 0,
        "europe_count": 0,
        "weather_count": 0,
        "press_count": 0,
        "squad_count": 0,
        "morale_count": 0,
        "market_count": 0,
        "departure_count": 0,
        "coach_change_count": 0,
        "preseason_count": 0,
        "promotion_history_count": 0,
    }
    for item in items:
        haystack = f"{item.get('title', '')} {item.get('source', '')}".lower()
        if any(keyword in haystack for keyword in INJURY_KEYWORDS):
            signals["injury_count"] += 1
        if any(keyword in haystack for keyword in ROTATION_KEYWORDS):
            signals["rotation_count"] += 1
        if any(keyword in haystack for keyword in DISCIPLINE_KEYWORDS):
            signals["discipline_count"] += 1
        if any(keyword in haystack for keyword in EUROPE_KEYWORDS):
            signals["europe_count"] += 1
        if any(keyword in haystack for keyword in WEATHER_KEYWORDS):
            signals["weather_count"] += 1
        if any(keyword in haystack for keyword in PRESS_CONFERENCE_KEYWORDS):
            signals["press_count"] += 1
        if any(keyword in haystack for keyword in SQUAD_KEYWORDS):
            signals["squad_count"] += 1
        if any(keyword in haystack for keyword in MORALE_KEYWORDS):
            signals["morale_count"] += 1
        if any(keyword in haystack for keyword in MARKET_KEYWORDS):
            signals["market_count"] += 1
        if _contains_any(haystack, DEPARTURE_KEYWORDS):
            signals["departure_count"] += 1
        if _contains_any(haystack, COACH_CHANGE_KEYWORDS):
            signals["coach_change_count"] += 1
        if _contains_any(haystack, PRESEASON_KEYWORDS):
            signals["preseason_count"] += 1
        if _contains_any(haystack, PROMOTION_HISTORY_KEYWORDS):
            signals["promotion_history_count"] += 1
    return signals


def _fetch_google_news_items(query: str, limit: int, max_age_days: int) -> list[dict]:
    xml_text = _pedir_google_news(query, max_age_days)
    return _clean_news_items(_parse_google_news_rss(xml_text), max_age_days, limit)


def _query_news_with_relevance(
    query: str,
    relevance_fn,
    limit: int,
    max_age_days: int,
) -> list[dict]:
    items = []
    for item in _fetch_google_news_items(query, max(limit * 2, limit), max_age_days):
        if _is_low_signal_source(item.get("source", "")):
            continue
        enriched = dict(item)
        enriched["_relevance"] = relevance_fn(enriched.get("title", ""))
        if enriched["_relevance"] <= 0:
            continue
        items.append(enriched)
    return items


def fetch_team_news(team_name: str) -> dict:
    cache_key = f"v13:team:{team_name}"
    cached = _cache_get(TEAM_NEWS_CACHE, cache_key, NEWS_CACHE_TTL_SECONDS)
    if cached and _lo_guardado_sigue_pasando_el_filtro(cached, team_name):
        return cached
    queries = []
    fallo = False
    try:
        team_query = _team_query_terms(team_name)
        queries = [
            f'{team_query} (lesion OR baja OR sancionado OR convocatoria OR "parte medico" OR entrenador '
            'OR injury OR "team news" OR "rueda de prensa" OR crisis)',
        ]
        items = []
        for query in queries:
            items.extend(
                _query_news_with_relevance(
                    query,
                    lambda title: _team_relevance_score(title, team_name),
                    TEAM_NEWS_ITEMS * 2,
                    TEAM_NEWS_MAX_AGE_DAYS,
                )
            )
        filtered = [item for item in _predictive_news_items(items) if _passes_team_news_quality(item, team_name, require_signal=False)]
        items = _clean_news_items(filtered, TEAM_NEWS_MAX_AGE_DAYS, TEAM_NEWS_ITEMS)
    except Exception as exc:
        LOGGER.warning("noticias_fallo clave=%s error=%s", cache_key, exc)
        previo = _noticias_de_antes(TEAM_NEWS_CACHE, cache_key, None)
        if previo is not None:
            return previo
        items = []
        fallo = True
    payload = {"items": items, "signals": _summarize_news_signals(items), "query_count": len(queries)}
    if not fallo:
        _cache_set(TEAM_NEWS_CACHE, cache_key, payload)
    return payload


def fetch_focus_team_news(team_name: str) -> dict:
    cache_key = f"v14:focus:{team_name}"
    cached = _cache_get(TEAM_NEWS_CACHE, cache_key, NEWS_CACHE_TTL_SECONDS)
    if cached and _lo_guardado_sigue_pasando_el_filtro(cached, team_name):
        return cached
    team_query = _team_query_terms(team_name)
    queries = [
        f'{team_query} (lesion OR baja OR sancion OR convocatoria OR "parte medico" OR injury OR "team news")',
        f'{team_query} (entrenador OR "rueda de prensa" OR rotaciones OR descanso OR crisis OR descenso OR ascenso)',
    ]
    if noticias_actualidad.pais_de(noticias_actualidad.club_de(team_name)) in ("NO", "SE"):
        queries.append(
            f'{team_query} (skade OR skadet OR skada OR skadad OR karantene OR avstängd OR tropp OR trupp)'
        )
    items = []
    fallo = False
    try:
        for query in queries:
            items.extend(
                _query_news_with_relevance(
                    query,
                    lambda title, current_team=team_name: _team_relevance_score(title, current_team),
                    FOCUS_TEAM_NEWS_ITEMS * 2,
                    TEAM_NEWS_MAX_AGE_DAYS,
                )
            )
        filtered = [item for item in _predictive_news_items(items) if _passes_team_news_quality(item, team_name, require_signal=True)]
        items = _clean_news_items(filtered, TEAM_NEWS_MAX_AGE_DAYS, FOCUS_TEAM_NEWS_ITEMS)
    except Exception as exc:
        LOGGER.warning("noticias_fallo clave=%s error=%s", cache_key, exc)
        previo = _noticias_de_antes(TEAM_NEWS_CACHE, cache_key, None)
        if previo is not None:
            return previo
        items = []
        fallo = True
    payload = {"items": items, "signals": _summarize_news_signals(items), "query_count": len(queries)}
    if not fallo:
        _cache_set(TEAM_NEWS_CACHE, cache_key, payload)
    return payload


def _noticias_femeninas(team_name: str, max_age_days: int, limite: int) -> list[dict]:
    """Búsqueda ancha para un equipo femenino, y criba después.

    El resto del worker pega palabras clave a la consulta -"lesion OR baja OR
    sancion OR convocatoria..."- y en Liga F eso deja fuera casi todo: medido
    sobre el Valencia, la frase sola devuelve veinte titulares y con las
    palabras clave, uno. Aquí se busca ancho y se filtra en Python, que es
    donde ya está la puerta de categoría.
    """
    club = (
        _sin_marca_femenina(_canonical_team_name(team_name))
        or _sin_marca_femenina(team_name)
        or team_name
    ).strip()
    if club.isupper():
        club = club.title()
    items: list[dict] = []
    for consulta in (f'"{club} femenino"', f'"{club} femenina"', f'"{club} Liga F"'):
        try:
            items.extend(
                _query_news_with_relevance(
                    consulta,
                    lambda title, equipo=team_name: _team_relevance_score(title, equipo),
                    limite * 2,
                    max_age_days,
                )
            )
        except Exception as exc:
            LOGGER.warning("noticias_femeninas_failed team=%s error=%s", team_name, exc)
    filtrados = [
        item
        for item in _predictive_news_items(items)
        if _passes_team_news_quality(item, team_name, require_signal=False)
    ]
    return _clean_news_items(filtrados, max_age_days, limite)


def fetch_focus_team_news_femenino(team_name: str) -> dict:
    cache_key = f"v1:focus-fem:{team_name}"
    cached = _cache_get(TEAM_NEWS_CACHE, cache_key, NEWS_CACHE_TTL_SECONDS)
    if cached and _lo_guardado_sigue_pasando_el_filtro(cached, team_name):
        return cached
    items = _noticias_femeninas(team_name, TEAM_NEWS_MAX_AGE_DAYS, TEAM_NEWS_ITEMS)
    payload = {"items": items, "signals": _summarize_news_signals(items), "query_count": 3}
    _cache_set(TEAM_NEWS_CACHE, cache_key, payload)
    return payload


def fetch_season_transition_news_femenino(team_name: str) -> dict:
    cache_key = f"v1:season-transition-fem:{team_name}"
    cached = _cache_get(TEAM_NEWS_CACHE, cache_key, 24 * 3600)
    if cached and _lo_guardado_sigue_pasando_el_filtro(cached, team_name):
        return cached
    items = [
        _annotate_season_transition_item(item)
        for item in _noticias_femeninas(
            team_name, SEASON_TRANSITION_NEWS_MAX_AGE_DAYS, SEASON_TRANSITION_NEWS_ITEMS
        )
    ]
    counts = {
        category: sum(1 for item in items if item.get("category") == category)
        for category in [
            "signing", "departure", "coach", "availability",
            "preseason", "promotion_history", "squad", "morale",
        ]
    }
    payload = {
        "items": items,
        "category_counts": counts,
        "query_count": 3,
        "lookback_days": SEASON_TRANSITION_NEWS_MAX_AGE_DAYS,
        "coverage": "rich" if len(items) >= 5 else ("partial" if items else "none"),
    }
    _cache_set(TEAM_NEWS_CACHE, cache_key, payload)
    return payload


def fetch_season_transition_news(team_name: str) -> dict:
    """Recoge hechos de verano/arranque con una ventana mayor que las bajas.

    Un fichaje de junio sigue siendo relevante en la jornada 1 aunque ya no
    aparezca en una busqueda limitada a diez dias. Este bloque no interpreta
    si el jugador es bueno: conserva titular, fuente y fecha para que el motor
    avanzado pueda valorar el impacto sin inventarlo.
    """
    cache_key = f"v7:season-transition:{team_name}"
    cached = _cache_get(TEAM_NEWS_CACHE, cache_key, 24 * 3600)
    if cached and _lo_guardado_sigue_pasando_el_filtro(cached, team_name):
        return cached
    team_query = _team_query_terms(team_name)
    queries = [
        (
            f'{team_query} fichaje OR fichajes OR refuerzo OR traspaso OR cesion '
            'OR salida OR signing OR transfer OR loan OR departure'
        ),
        (
            f'{team_query} pretemporada OR amistoso OR nuevo entrenador OR plantilla '
            'OR ascenso OR ascendido OR descendido OR promoted OR preseason'
        ),
    ]
    items = []
    fallo = False
    try:
        for query in queries:
            items.extend(
                _query_news_with_relevance(
                    query,
                    lambda title, current_team=team_name: _team_relevance_score(title, current_team),
                    SEASON_TRANSITION_NEWS_ITEMS * 2,
                    SEASON_TRANSITION_NEWS_MAX_AGE_DAYS,
                )
            )
        filtered = [
            _annotate_season_transition_item(item)
            for item in items
            if _passes_season_transition_quality(item, team_name)
        ]
        items = _clean_news_items(
            filtered,
            SEASON_TRANSITION_NEWS_MAX_AGE_DAYS,
            SEASON_TRANSITION_NEWS_ITEMS,
        )
    except Exception as exc:
        LOGGER.warning("season_transition_news_failed team=%s error=%s", team_name, exc)
        previo = _noticias_de_antes(TEAM_NEWS_CACHE, cache_key, None)
        if previo is not None:
            return previo
        items = []
        fallo = True
    counts = {
        category: sum(1 for item in items if item.get("category") == category)
        for category in [
            "signing",
            "departure",
            "coach",
            "availability",
            "preseason",
            "promotion_history",
            "squad",
            "morale",
        ]
    }
    payload = {
        "items": items,
        "category_counts": counts,
        "query_count": len(queries),
        "lookback_days": SEASON_TRANSITION_NEWS_MAX_AGE_DAYS,
        "coverage": "rich" if len(items) >= 5 else ("partial" if items else "none"),
    }
    if not fallo:
        _cache_set(TEAM_NEWS_CACHE, cache_key, payload)
    return payload


def fetch_local_media_news(team_name: str) -> dict:
    cache_key = f"v14:media:{team_name}"
    cached = _cache_get(TEAM_NEWS_CACHE, cache_key, NEWS_CACHE_TTL_SECONDS)
    if cached and _lo_guardado_sigue_pasando_el_filtro(cached, team_name):
        return cached
    team_query = _team_query_terms(team_name)
    team_hint_key = _normalize_team_name(team_name)
    local_media_hints = TEAM_LOCAL_MEDIA_HINTS.get(team_hint_key) or TEAM_LOCAL_MEDIA_HINTS.get(
        TEAM_NAME_ALIASES.get(team_hint_key, "").lower(),
        [],
    )
    source_hint_clause = " OR ".join(f'"{hint}"' for hint in local_media_hints) if local_media_hints else (
        'marca OR as OR relevo OR eldesmarque OR mundodeportivo OR sport OR superdeporte '
        'OR estadiodeportivo OR cope OR "cadena ser" OR bbc OR guardian'
    )
    queries = [
        f'{team_query} ({source_hint_clause}) (lesion OR baja OR sancion OR convocatoria OR entrenador OR previa)',
    ]
    items = []
    fallo = False
    try:
        for query in queries:
            items.extend(
                _query_news_with_relevance(
                    query,
                    lambda title, current_team=team_name: _team_relevance_score(title, current_team),
                    LOCAL_MEDIA_NEWS_ITEMS * 2,
                    TEAM_NEWS_MAX_AGE_DAYS,
                )
            )
        filtered = [
            item
            for item in _local_media_items(items)
            if _passes_team_news_quality(item, team_name, require_signal=True)
        ]
        items = _clean_news_items(filtered, TEAM_NEWS_MAX_AGE_DAYS, LOCAL_MEDIA_NEWS_ITEMS)
    except Exception as exc:
        LOGGER.warning("noticias_fallo clave=%s error=%s", cache_key, exc)
        previo = _noticias_de_antes(TEAM_NEWS_CACHE, cache_key, None)
        if previo is not None:
            return previo
        items = []
        fallo = True
    payload = {"items": items, "signals": _summarize_news_signals(items), "query_count": len(queries)}
    if not fallo:
        _cache_set(TEAM_NEWS_CACHE, cache_key, payload)
    return payload


def fetch_match_news(home_team: str, away_team: str) -> dict:
    cache_key = f"v12:{home_team}__{away_team}"
    cached = _cache_get(MATCH_NEWS_CACHE, cache_key, MATCH_NEWS_CACHE_TTL_SECONDS)
    if cached:
        return cached
    queries = []
    fallo = False
    try:
        items = []
        queries = [
            (
                f'{_team_query_terms(home_team)} {_team_query_terms(away_team)} '
                '(previa OR bajas OR lesion OR convocatoria OR alineacion OR arbitro OR "rueda de prensa" '
                'OR preview OR "team news" OR injury OR referee)'
            ),
        ]
        for query in queries:
            xml_text = _pedir_google_news(query, MATCH_NEWS_MAX_AGE_DAYS)
            for item in _parse_google_news_rss(xml_text):
                if _is_low_signal_source(item.get("source", "")):
                    continue
                enriched = dict(item)
                enriched["_relevance"] = _match_relevance_score(
                    enriched.get("title", ""),
                    home_team,
                    away_team,
                )
                if enriched["_relevance"] <= 0:
                    continue
                items.append(enriched)
        filtered = [
            item
            for item in _predictive_news_items(items)
            if _passes_match_news_quality(item, home_team, away_team)
        ]
        items = _clean_news_items(filtered, MATCH_NEWS_MAX_AGE_DAYS, MATCH_NEWS_ITEMS)
    except Exception as exc:
        LOGGER.warning("noticias_fallo clave=%s error=%s", cache_key, exc)
        previo = _noticias_de_antes(MATCH_NEWS_CACHE, cache_key, None)
        if previo is not None:
            return previo
        items = []
        fallo = True
    signals = {
        "referee_count": 0,
        "injury_count": 0,
        "rotation_count": 0,
        "weather_count": 0,
    }
    for item in items:
        haystack = f"{item.get('title', '')} {item.get('source', '')}".lower()
        if any(keyword in haystack for keyword in DISCIPLINE_KEYWORDS):
            signals["referee_count"] += 1
        if any(keyword in haystack for keyword in INJURY_KEYWORDS):
            signals["injury_count"] += 1
        if any(keyword in haystack for keyword in ROTATION_KEYWORDS):
            signals["rotation_count"] += 1
        if any(keyword in haystack for keyword in WEATHER_KEYWORDS):
            signals["weather_count"] += 1
    payload = {"items": items, "signals": signals, "query_count": len(queries)}
    if not fallo:
        _cache_set(MATCH_NEWS_CACHE, cache_key, payload)
    return payload


def fetch_match_referee_news(home_team: str, away_team: str) -> list[dict]:
    cache_key = f"v11:referee:{home_team}__{away_team}"
    cached = _cache_get(MATCH_NEWS_CACHE, cache_key, MATCH_NEWS_CACHE_TTL_SECONDS)
    if cached:
        return cached
    fallo = False
    try:
        items = []
        queries = [
            f'{_team_query_terms(home_team)} {_team_query_terms(away_team)} (arbitro OR colegiado OR referee OR "designacion arbitral")',
        ]
        for query in queries:
            xml_text = _pedir_google_news(query, MATCH_NEWS_MAX_AGE_DAYS)
            for item in _parse_google_news_rss(xml_text):
                if _is_low_signal_source(item.get("source", "")):
                    continue
                enriched = dict(item)
                enriched["_relevance"] = _match_relevance_score(
                    enriched.get("title", ""),
                    home_team,
                    away_team,
                )
                if enriched["_relevance"] <= 0 and not _contains_any(
                    enriched.get("title", ""),
                    ["referee", "arbitro", "árbitro", "colegiado", "designacion"],
                ):
                    continue
                items.append(enriched)
        filtered = [
            item
            for item in _predictive_news_items(items)
            if _contains_any(
                f"{item.get('title', '')} {item.get('source', '')}",
                DISCIPLINE_KEYWORDS + ["designacion", "designación"],
            )
            and (
                _passes_match_news_quality(item, home_team, away_team)
                or _contains_any(
                    item.get("title", ""),
                    ["referee", "arbitro", "árbitro", "colegiado", "designacion", "designación"],
                )
            )
        ]
        items = _clean_news_items(filtered, MATCH_NEWS_MAX_AGE_DAYS, 8)
    except Exception as exc:
        LOGGER.warning("noticias_fallo clave=%s error=%s", cache_key, exc)
        previo = _noticias_de_antes(MATCH_NEWS_CACHE, cache_key, None)
        if previo is not None:
            return previo
        items = []
        fallo = True
    if not fallo:
        _cache_set(MATCH_NEWS_CACHE, cache_key, items)
    return items


# Ritmo de TheSportsDB. La guia oficial (thesportsdb.com/docs_api_guide) da
# 30 peticiones/minuto por IP con la clave gratuita y 100 con la premium; con
# 0,5 s el worker iba a ~120/min y se comia cientos de 429 por pasada. 2,2 s son
# ~27/min: por debajo del limite con margen. Con la clave gratuita no se baja de
# 2 s aunque el .env diga otra cosa.
_SPORTSDB_PAUSA_SEGUNDOS = float(os.getenv("QUINIAI_SPORTSDB_PAUSA", "2.2") or 2.2)
if THESPORTSDB_KEY == "123":
    _SPORTSDB_PAUSA_SEGUNDOS = max(2.0, _SPORTSDB_PAUSA_SEGUNDOS)
THESPORTSDB_HTTP_CACHE_PATH = CACHE_DIR / "thesportsdb_http_cache.json"
_SPORTSDB_CLIENTE = ClienteSportsDB(
    intervalo=_SPORTSDB_PAUSA_SEGUNDOS,
    ruta_cache=THESPORTSDB_HTTP_CACHE_PATH,
    cabeceras=DEFAULT_HEADERS,
    umbral_circuito=max(1, int(os.getenv("QUINIAI_SPORTSDB_UMBRAL_429", "3") or 3)),
    al_fallar=_marcar_fallo_sportsdb,
)
_SPORTSDB_TICKET = threading.local()
_SPORTSDB_CUPO_LOCK = threading.Lock()


def _avisar_sportsdb(texto: str, exc: BaseException) -> None:
    """Imprime un fallo de TheSportsDB una sola vez por pasada.

    Lo que se relanza desde la memoria de la pasada ya se aviso la primera vez,
    y con el circuito abierto el cliente ya lo dijo en una linea: el resto va al
    resumen del final en vez de llenar el log con cientos de lineas iguales.
    """
    if getattr(exc, "repetido", False) or isinstance(exc, SportsDBCircuitoAbierto):
        return
    print(texto)


def _resumir_sportsdb() -> None:
    cliente = _SPORTSDB_CLIENTE
    if not cliente.stats.get("llamadas"):
        return
    print(cliente.resumen())
    _log_cycle_event(
        "info",
        "sportsdb_resumen",
        circuito_abierto=cliente.circuito_abierto,
        cupo_gastado=_SPORTSDB_PETICIONES_CICLO,
        **{clave: (round(valor, 1) if isinstance(valor, float) else valor) for clave, valor in cliente.stats.items()},
    )


# El limite de la clave publica es por minuto, no diario: esperando se abre.
# Tres intentos separados llegan al minuto largo, que es lo que suele hacer
# falta. No se reintenta nada que no sea un 429. Las peticiones que pasan por
# el cliente comun ya llegan con esa espera hecha (Retry-After o 20 s + 40 s), y
# repetirlas aqui solo alargaria la pasada: el reintento de aqui queda para lo
# que no venga del cliente.
_ESPERAS_REINTENTO_TEMPORADA = (20.0, 45.0, 0.0)


# Cuantas peticiones a TheSportsDB se permiten en UN ciclo.
#
# El limite de la clave publica es de unas 30 peticiones por minuto y es
# COMPARTIDO con todo el que use la API gratis: no es un cupo nuestro. Medido el
# 7 de septiembre de 2026, veinte peticiones seguidas pasan y a partir de la
# treintena empiezan los 429.
#
# Antes el worker vaciaba ese presupuesto comun en cada ciclo (1.063 peticiones
# rechazadas en uno solo) y se quedaba sin datos el resto del dia. Con un cupo
# por ciclo, las doce vueltas diarias reparten unas 480 peticiones, que sobran
# para refrescarlo todo, y ningun ciclo se come lo de los demas.
#
# Lo que se pide aqui -clasificacion, racha, enfrentamientos, plantillas- cambia
# como mucho una vez por jornada. Pedirlo cada dos horas era desperdicio.
SPORTSDB_MAX_PETICIONES_CICLO = max(
    1, int(os.getenv("QUINIAI_SPORTSDB_MAX_CICLO", "40") or 40)
)
_SPORTSDB_PETICIONES_CICLO = 0

# Dos ventanas, no una:
#   FRESCA  - dentro de esto la copia guardada se usa sin preguntar nada.
#   MAXIMA  - mas alla de esto el dato es demasiado viejo y se descarta.
# Entre las dos se sirve lo guardado igualmente, y solo se refresca si queda
# cupo. Antes habia una sola ventana de 7 dias: al cumplirse, el equipo
# desaparecia aunque tuvieramos su ficha de hacia ocho dias. Y las 500 entradas
# caducaban el mismo dia, porque se escribieron todas en el mismo refresco.
SPORTSDB_TTL_FRESCA = max(
    3600, int(os.getenv("QUINIAI_SPORTSDB_TTL_FRESCA", str(24 * 3600)) or 24 * 3600)
)
# 13 dias y no mas: la purga generica borra a los 14, asi que una ventana mayor
# seria mentira -el dato ya no estaria ahi para servirlo-.
SPORTSDB_TTL_MAXIMA = max(
    SPORTSDB_TTL_FRESCA,
    int(os.getenv("QUINIAI_SPORTSDB_TTL_MAXIMA", str(13 * 24 * 3600)) or 13 * 24 * 3600),
)


# No todas las peticiones valen lo mismo. La de eventos de temporada es UNA y
# desbloquea la clasificacion, la racha y el H2H de una liga entera; la de un
# equipo suelto resuelve un equipo. Sin reserva pasaba justo lo que avisa el
# comentario de _eventos_de_temporada_completa: el ciclo se gastaba el cupo
# resolviendo nombres y la liga se quedaba muda.
SPORTSDB_RESERVA_LIGAS = max(
    1, int(os.getenv("QUINIAI_SPORTSDB_RESERVA_LIGAS", "8") or 8)
)


def _sportsdb_hay_cupo(reserva: int = 0) -> bool:
    """Queda cupo en este ciclo? `reserva` deja sitio para lo prioritario."""
    return _SPORTSDB_PETICIONES_CICLO < (SPORTSDB_MAX_PETICIONES_CICLO - reserva)


def _reiniciar_cupo_sportsdb() -> None:
    global _SPORTSDB_PETICIONES_CICLO
    with _SPORTSDB_CUPO_LOCK:
        _SPORTSDB_PETICIONES_CICLO = 0


def _frenar_sportsdb() -> None:
    """Aparta cupo del ciclo para la siguiente consulta al proveedor.

    El ritmo (una peticion cada _SPORTSDB_PAUSA_SEGUNDOS, para todos los hilos)
    lo pone el cliente comun dentro de _request_json. Si la respuesta sale de la
    memoria de la pasada o de la cache en disco, el cupo se devuelve: solo
    gastan cupo las peticiones que llegan de verdad al proveedor.
    """
    global _SPORTSDB_PETICIONES_CICLO
    with _SPORTSDB_CUPO_LOCK:
        _SPORTSDB_PETICIONES_CICLO += 1
    _SPORTSDB_TICKET.pendiente = True


def _devolver_cupo_sportsdb() -> None:
    global _SPORTSDB_PETICIONES_CICLO
    with _SPORTSDB_CUPO_LOCK:
        if _SPORTSDB_PETICIONES_CICLO > 0:
            _SPORTSDB_PETICIONES_CICLO -= 1


LIGA_F_KEY = "sportsdb_5106"
_PLANTILLA_LIGA_F_MEMO: dict = {"cuando": 0.0, "filas": []}


def _nombre_en_plantilla_liga_f(team_name: str) -> str:
    """El nombre con el que la Liga F guarda a ese club, o "" si no está.

    El buscador de TheSportsDB devuelve UN equipo por consulta, y con los
    nombres de la quiniela casi siempre el que no es: "Deportivo Femenino" da
    Always Ready (Bolivia), cuyo nombre oficial es Club Deportivo Always Ready;
    "Deportivo Femeni" da el Toluca mexicano. El Deportivo (F)-Espanyol (F) de
    la jornada 9 salió así etiquetado como Copa Libertadores Femenina, con la
    clasificación y el histórico de otro club.

    La plantilla real de la Liga F ya la tenemos: es el histórico que se baja
    para la clasificación. Contra ella, el parecido de nombres acierta los 16
    equipos de la temporada con mucho margen sobre el segundo candidato, y no
    empareja a los que no están en la categoría.
    """
    ahora = time.time()
    if ahora - _PLANTILLA_LIGA_F_MEMO["cuando"] > 6 * 3600:
        # Una vez por ciclo: cada equipo femenino la pedía otra vez al
        # proveedor, que tiene un cupo de unas veinte peticiones seguidas.
        try:
            filas = fetch_league_history(LIGA_F_KEY)
        except Exception:
            filas = []
        if isinstance(filas, dict):
            filas = filas.get("rows") or filas.get("matches") or []
        _PLANTILLA_LIGA_F_MEMO["filas"] = list(filas or [])
        _PLANTILLA_LIGA_F_MEMO["cuando"] = ahora
    filas = _PLANTILLA_LIGA_F_MEMO["filas"]
    por_temporada: dict[str, set[str]] = {}
    for fila in filas or []:
        if not isinstance(fila, dict):
            continue
        temporada = str(fila.get("SeasonCode") or "").strip()
        for lado in ("HomeTeam", "AwayTeam"):
            nombre = str(fila.get(lado) or "").strip()
            if temporada and nombre:
                por_temporada.setdefault(temporada, set()).add(nombre)
    if not por_temporada:
        return ""
    club = (
        _sin_marca_femenina(_canonical_team_name(team_name))
        or _sin_marca_femenina(team_name)
        or team_name
    )
    # La temporada en curso primero; la anterior solo por si esta aún no ha
    # arrancado y la plantilla todavía no aparece en los resultados.
    for temporada in sorted(por_temporada, reverse=True)[:2]:
        mejor, nota = "", 0.0
        for nombre in por_temporada[temporada]:
            parecido = _team_similarity_score(club, nombre)
            if parecido >= 0.6 and parecido > nota and _es_el_mismo_club(club, nombre):
                mejor, nota = nombre, parecido
        if mejor:
            return mejor
    return ""


def _ficha_por_nombre_exacto(nombre: str) -> dict:
    """La ficha del proveedor para un nombre que ya sabemos que es el bueno."""
    cache_key = f"team:ligaf:v1:{nombre}"
    fresca = _cache_get(THESPORTSDB_CACHE, cache_key, SPORTSDB_TTL_FRESCA)
    if fresca:
        return fresca
    vieja = _cache_get(THESPORTSDB_CACHE, cache_key, SPORTSDB_TTL_MAXIMA)
    if vieja and not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
        return vieja
    try:
        _frenar_sportsdb()
        data = _request_json(THESPORTSDB_SEARCH_TEAM_URL, params={"t": nombre}, timeout=20)
    except Exception as exc:
        _avisar_sportsdb(f"[sportsdb] consulta exacta {nombre!r} fallida: {exc}", exc)
        return vieja or {}
    for candidato in (data or {}).get("teams") or []:
        if str(candidato.get("strSport", "")).strip().lower() != "soccer":
            continue
        if not _ficha_es_femenina(candidato):
            continue
        if _team_similarity_score(nombre, str(candidato.get("strTeam") or "")) < 0.9:
            continue
        _cache_set(THESPORTSDB_CACHE, cache_key, candidato)
        return candidato
    return vieja or {}


# Como hay que preguntar a TheSportsDB por un equipo cuyo nombre en las cuotas
# es el de OTRO club. "Andorra CF" es, en TheSportsDB, el club de Andorra
# (Teruel) de Tercera Federacion: de ahi el "proximo: casa vs Ejea" del FC
# Andorra en la J11. La clave de cache cambia para no servir la ficha mala, y
# no se filtra por pais: el FC Andorra figura en Andorra aunque juegue la liga
# espanola, y con la pista "ES" se descartaba.
SPORTSDB_CONSULTA_POR_EQUIPO = {
    "andorra cf": "FC Andorra",
    "andorra": "FC Andorra",
}


def fetch_the_sportsdb_team(team_name: str, country_hint: str | None = None) -> dict:
    prefijo_cache = ""
    corregido = SPORTSDB_CONSULTA_POR_EQUIPO.get(_normalize_team_name(team_name))
    if corregido and _categoria_por_nombre(team_name) != "female" and not _es_seleccion(team_name):
        team_name, prefijo_cache, country_hint = corregido, "team:v3c", None
    resolved_country_hint = _guess_country_hint(team_name, country_hint)
    categoria_pedida = _categoria_por_nombre(team_name)
    if categoria_pedida == "female":
        en_plantilla = _nombre_en_plantilla_liga_f(team_name)
        if en_plantilla:
            ficha = _ficha_por_nombre_exacto(en_plantilla)
            if ficha:
                return ficha
    # Las fichas femeninas guardadas antes de esto pueden ser de otro club (el
    # Deportivo (F) estaba cacheado como Always Ready): esas claves se
    # abandonan y la primera consulta las rehace.
    prefijo = prefijo_cache or ("team:v2f" if categoria_pedida == "female" else "team")
    cache_key = f"{prefijo}:{resolved_country_hint or 'any'}:{team_name}"
    fresca = _cache_get(THESPORTSDB_CACHE, cache_key, SPORTSDB_TTL_FRESCA)
    if fresca:
        return fresca
    # La identidad de un equipo -su id, su liga, su estadio- no cambia de una
    # semana para otra. Si la copia guardada ya no esta "fresca" pero sigue
    # dentro de la ventana larga, vale mas servirla que gastar cupo, y muchisimo
    # mas que quedarse sin el equipo. Solo se pregunta al proveedor si queda
    # cupo en este ciclo; si no, mañana habra mas.
    vieja = _cache_get(THESPORTSDB_CACHE, cache_key, SPORTSDB_TTL_MAXIMA)
    if vieja and not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
        return vieja
    known = _known_club_profile(team_name)
    if known and (categoria_pedida != "female" or _ficha_es_femenina(known)):
        # Para un equipo femenino el perfil conocido es el del primer equipo
        # masculino: "R.MADRID (F)" salía como el Real Madrid, y de ahí los
        # treinta partidos de LaLiga en el histórico de un cruce de Liga F.
        return vieja or known
    canonical_team_name = _canonical_team_name(team_name)
    # TheSportsDB no conoce el "(F)" de la quiniela: buscando "R.MADRID (F)" o
    # "Real Madrid" devuelve el primer equipo masculino y nunca el femenino. Hay
    # que preguntarle por el nombre que si usa.
    consultas_base = [canonical_team_name, team_name]
    if categoria_pedida == "female":
        club = _sin_marca_femenina(canonical_team_name) or _sin_marca_femenina(team_name)
        if club:
            # La LAE escribe en mayusculas y el proveedor guarda los nombres en
            # capitalizacion normal; "BARCELONA Femeni" no devuelve nada y
            # "Barcelona Femeni" si. Y hacen falta las dos formas del sufijo:
            # el Barcelona y el Espanyol figuran como "Femeni", no "Femenino".
            if club.isupper():
                club = club.title()
            consultas_base = [
                f"{club} Femenino",
                f"{club} Femeni",
                f"{club} Women",
                club,
            ] + consultas_base
    queries = []
    for query in consultas_base:
        query = str(query or "").strip()
        if query and query.casefold() not in {item.casefold() for item in queries}:
            queries.append(query)
    teams = []
    alguna_respuesta = False
    for query in queries:
        # El cupo se miraba una sola vez ahi arriba, y solo si habia copia
        # guardada. Aqui abajo un equipo femenino lanza hasta seis variantes del
        # nombre, y con trescientos equipos por ciclo el tope de 40 se quedaba en
        # nada: el 17/10/2026 se gastaron 173 peticiones y el ciclo se paso 33 de
        # sus 58 minutos esperando turno. Se mira antes de cada variante, y si el
        # proveedor esta caido no se encola ninguna.
        if _sportsdb_degradado() or not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
            break
        try:
            _frenar_sportsdb()
            data = _request_json(
                THESPORTSDB_SEARCH_TEAM_URL,
                params={"t": query},
                timeout=20,
            )
            alguna_respuesta = True
        except Exception as exc:
            # Un 429 o un timeout no significan "este equipo no existe". Si se
            # cachea como vacio, el equipo queda ilocalizable una semana.
            _avisar_sportsdb(f"[sportsdb] consulta {query!r} fallida: {exc}", exc)
            data = {}
        teams.extend((data or {}).get("teams") or [])
        if teams:
            # Con candidatos ya no hace falta seguir preguntando: cada consulta
            # de mas acerca el limite del proveedor.
            break
    if not alguna_respuesta:
        return vieja or _known_club_profile(team_name) or {}
    payload = {}
    if teams:
        best_score = -1.0
        for candidate in teams:
            if str(candidate.get("strSport", "")).strip().lower() != "soccer":
                continue
            candidate_name = str(candidate.get("strTeam", "")).strip()
            candidate_alt = str(candidate.get("strTeamAlternate", "")).strip()
            candidate_country = str(candidate.get("strCountry", "")).strip()
            expected_country = COUNTRY_LABELS.get(resolved_country_hint or "", "")
            if expected_country and candidate_country and not _country_label_matches(
                expected_country, candidate_country
            ):
                continue
            if _parece_equipo_satelite(candidate_name) and not _parece_equipo_satelite(team_name):
                continue
            candidato_femenino = _parece_femenino(
                candidate_name,
                candidate_alt,
                candidate.get("strLeague", ""),
                candidate.get("strGender", ""),
            )
            if categoria_pedida == "female":
                # Pedimos un equipo femenino: el masculino no vale, por muy bien
                # que puntue de parecido.
                if not candidato_femenino:
                    continue
            elif candidato_femenino:
                # Antes se comparaba contra " women"/" ladies"/" dam ", que el
                # nombre de la quiniela nunca lleva. Ahora basta con no haber
                # pedido categoria femenina.
                continue
            # El parecido se mide sin la marca de categoria en ninguno de los dos
            # lados: "R.MADRID (F)" contra "Real Madrid Femenino" es el mismo club.
            nombres_pedidos = {team_name, canonical_team_name}
            if categoria_pedida == "female":
                nombres_pedidos |= {
                    _sin_marca_femenina(team_name),
                    _sin_marca_femenina(canonical_team_name),
                }
            nombres_candidatos = {candidate_name, candidate_alt}
            if candidato_femenino:
                nombres_candidatos |= {
                    _sin_marca_femenina(candidate_name),
                    _sin_marca_femenina(candidate_alt),
                }
            if categoria_pedida == "female":
                # El nombre alternativo es por donde entraba "Club Deportivo
                # Always Ready" al buscar "Deportivo": se parecía en la palabra
                # genérica, no en el club. Para femeninos solo cuenta el nombre.
                nombres_candidatos = {
                    candidate_name,
                    _sin_marca_femenina(candidate_name),
                }
            score = max(
                _team_similarity_score(pedido, candidato)
                for pedido in nombres_pedidos
                if pedido
                for candidato in nombres_candidatos
                if candidato
            )
            if score < 0.6:
                continue
            if expected_country and candidate_country.casefold() == expected_country.casefold():
                score += 0.08
            if str(candidate.get("idESPN", "")).strip():
                score += 0.04
            if score > best_score:
                best_score = score
                payload = candidate
    if not str((payload or {}).get("idTeam") or "").strip():
        payload = vieja or _known_club_profile(team_name) or payload
    if str((payload or {}).get("idTeam") or "").strip():
        _cache_set(THESPORTSDB_CACHE, cache_key, payload)
    return payload or {}


def fetch_official_site_headlines(team_name: str, team_api: dict, limit: int = 4) -> dict:
    website = str(team_api.get("strWebsite", "")).strip()
    if not website:
        return {"website": "", "items": []}
    if not website.startswith("http"):
        website = "https://" + website.lstrip("/")
    cache_key = f"official:v4:{website}"
    cached = _cache_get(OFFICIAL_SITE_CACHE, cache_key, 12 * 3600)
    if cached:
        return cached
    try:
        html_text = _request_text(website, timeout=20)
        items = []
        for feed_url in _discover_feed_urls(html_text, website):
            try:
                feed_text = _request_text(feed_url, timeout=20)
                items.extend(_parse_generic_rss(feed_text, default_source="Web oficial"))
            except Exception:
                continue
        page_candidates = [(website, html_text)]
        section_links = []
        for href, body in re.findall(
            r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>',
            html_text,
            flags=re.IGNORECASE | re.DOTALL,
        ):
            label = _normalize_ascii(html.unescape(re.sub(r"<[^>]+>", " ", body))).lower()
            href_norm = _normalize_ascii(href).lower()
            if any(token in f"{label} {href_norm}" for token in ["nyheter", "news", "aktuellt", "noticias"]):
                resolved = href if href.startswith("http") else urllib.parse.urljoin(website, href)
                if _safe_url_host(resolved) == _safe_url_host(website) and resolved not in section_links:
                    section_links.append(resolved)
        for section_url in section_links[:2]:
            try:
                page_candidates.append((section_url, _request_text(section_url, timeout=20)))
            except Exception:
                continue

        for page_url, page_html in page_candidates:
            matches = re.findall(
                r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>',
                page_html,
                flags=re.IGNORECASE | re.DOTALL,
            )
            for href, body in matches:
                text = html.unescape(re.sub(r"<[^>]+>", " ", body))
                text = re.sub(r"\s+", " ", text).strip(" -\t\r\n")
                if len(text) < 18 or len(text) > 180:
                    continue
                if _signal_strength_score(text, "Web oficial") <= 0:
                    continue
                link = href if href.startswith("http") else urllib.parse.urljoin(page_url, href)
                items.append({"title": text, "link": link, "source": "Web oficial"})
        filtered = [
            item
            for item in _official_predictive_items(items)
            if not _is_official_noise_title(str(item.get("title", "")))
            and _signal_strength_score(str(item.get("title", "")), "Web oficial") > 0
        ]
        items = _clean_news_items(filtered, TEAM_NEWS_MAX_AGE_DAYS, limit)
        deduped = []
        seen = set()
        for item in items:
            key = (item["title"], item["link"])
            if key in seen:
                continue
            seen.add(key)
            deduped.append(item)
        payload = {"website": website, "items": deduped[:limit]}
    except Exception:
        payload = {"website": website, "items": []}
    _cache_set(OFFICIAL_SITE_CACHE, cache_key, payload)
    return payload


def fetch_the_sportsdb_next_event(team_id: str) -> dict:
    if not team_id:
        return {}
    cached = _cache_get(THESPORTSDB_CACHE, f"next_event:{team_id}", 6 * 3600)
    if cached:
        return cached
    vieja = _cache_get(THESPORTSDB_CACHE, f"next_event:{team_id}", SPORTSDB_TTL_MAXIMA)
    if not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
        return vieja or {}
    try:
        _frenar_sportsdb()
        data = _request_json(
            THESPORTSDB_EVENTS_NEXT_URL,
            params={"id": team_id},
            timeout=20,
        )
    except Exception:
        data = {}
    events = (data or {}).get("events") or []
    payload = events[0] if events else {}
    _cache_set(THESPORTSDB_CACHE, f"next_event:{team_id}", payload)
    return payload


def fetch_the_sportsdb_next_events(team_id: str) -> list[dict]:
    if not team_id:
        return []
    cached = _cache_get(THESPORTSDB_CACHE, f"next_events:v2:{team_id}", 3 * 3600)
    if cached:
        return list(cached)
    vieja = _cache_get(THESPORTSDB_CACHE, f"next_events:v2:{team_id}", SPORTSDB_TTL_MAXIMA)
    if not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
        return list(vieja or [])
    try:
        _frenar_sportsdb()
        data = _request_json(
            THESPORTSDB_EVENTS_NEXT_URL,
            params={"id": team_id},
            timeout=20,
        )
    except Exception:
        data = {}
    events = (data or {}).get("events") or []
    payload = events if isinstance(events, list) else []
    _cache_set(THESPORTSDB_CACHE, f"next_events:v2:{team_id}", payload)
    return payload


def fetch_the_sportsdb_round_events(league_id: str, season: str, round_value: object) -> list[dict]:
    if not league_id or not season or round_value in {None, ""}:
        return []
    round_text = str(round_value).strip()
    cache_key = f"round_events:{league_id}:{season}:{round_text}"
    cached = _cache_get(THESPORTSDB_CACHE, cache_key, 12 * 3600)
    if cached:
        return list(cached)
    vieja = _cache_get(THESPORTSDB_CACHE, cache_key, SPORTSDB_TTL_MAXIMA)
    if not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
        return list(vieja or [])
    try:
        _frenar_sportsdb()
        data = _request_json(
            THESPORTSDB_EVENTS_ROUND_URL,
            params={"id": league_id, "r": round_text, "s": season},
            timeout=25,
        )
    except Exception:
        return list(vieja or [])
    events = (data or {}).get("events") or []
    _cache_set(THESPORTSDB_CACHE, cache_key, events)
    return events


def _infer_league_key_from_sportsdb(*payloads: dict) -> str:
    league_id_map = {
        "4335": "soccer_spain_la_liga",
        "4396": "soccer_spain_segunda_division",
        # TheSportsDB expone la Segunda 26/27 con el id 4400. Si no lo
        # normalizamos, el backend recibe ``sportsdb_4400`` y aplica la
        # política fail-closed de categoría desconocida, ocultando incluso la
        # forma de equipos inequívocos como el Cádiz.
        "4400": "soccer_spain_segunda_division",
        "4328": "soccer_epl",
        "4329": "soccer_efl_champ",
        "4334": "soccer_france_ligue_one",
        "4332": "soccer_italy_serie_a",
        "4331": "soccer_germany_bundesliga",
        "4337": "soccer_netherlands_eredivisie",
        "4344": "soccer_portugal_primeira_liga",
        "4354": "soccer_ukraine_premier_league",
        "4339": "soccer_turkey_super_league",
        "4480": "soccer_uefa_champs_league",
        "4481": "soccer_uefa_europa_league",
        "4358": "soccer_norway_eliteserien",
        "4347": "soccer_sweden_allsvenskan",
        "4636": "soccer_finland_veikkausliiga",
        "4330": "soccer_spl",
        "4395": "soccer_scotland_championship",
        "4338": "soccer_belgium_first_div",
        "4394": "soccer_italy_serie_b",
        "4340": "soccer_denmark_superliga",
        "4346": "soccer_usa_mls",
        "4351": "soccer_brazil_campeonato",
        "4643": "soccer_league_of_ireland",
    }
    league_name_aliases = {
        "spanish laliga": "soccer_spain_la_liga",
        "spanish la liga": "soccer_spain_la_liga",
        "laliga": "soccer_spain_la_liga",
        "la liga": "soccer_spain_la_liga",
        "spanish segunda division": "soccer_spain_segunda_division",
        "segunda division": "soccer_spain_segunda_division",
        "laliga2": "soccer_spain_segunda_division",
        "spanish la liga 2": "soccer_spain_segunda_division",
        "la liga 2": "soccer_spain_segunda_division",
        "english premier league": "soccer_epl",
        "premier league": "soccer_epl",
        "english league championship": "soccer_efl_champ",
        "efl championship": "soccer_efl_champ",
        "championship": "soccer_efl_champ",
        "french ligue 1": "soccer_france_ligue_one",
        "ligue 1": "soccer_france_ligue_one",
        "italian serie a": "soccer_italy_serie_a",
        "serie a": "soccer_italy_serie_a",
        "german bundesliga": "soccer_germany_bundesliga",
        "bundesliga": "soccer_germany_bundesliga",
        "dutch eredivisie": "soccer_netherlands_eredivisie",
        "eredivisie": "soccer_netherlands_eredivisie",
        "ukrainian premier league": "soccer_ukraine_premier_league",
        "turkish super lig": "soccer_turkey_super_league",
        "portuguese primeira liga": "soccer_portugal_primeira_liga",
        "primeira liga": "soccer_portugal_primeira_liga",
        "uefa champions league": "soccer_uefa_champs_league",
        "champions league": "soccer_uefa_champs_league",
        "uefa europa league": "soccer_uefa_europa_league",
        "europa league": "soccer_uefa_europa_league",
        "norwegian eliteserien": "soccer_norway_eliteserien",
        "eliteserien": "soccer_norway_eliteserien",
        "swedish allsvenskan": "soccer_sweden_allsvenskan",
        "allsvenskan": "soccer_sweden_allsvenskan",
        "finnish veikkausliiga": "soccer_finland_veikkausliiga",
        "veikkausliiga": "soccer_finland_veikkausliiga",
        "scottish premier league": "soccer_spl",
        "scottish premiership": "soccer_spl",
        "scottish championship": "soccer_scotland_championship",
        "belgian pro league": "soccer_belgium_first_div",
        "italian serie b": "soccer_italy_serie_b",
        "danish superliga": "soccer_denmark_superliga",
        "american major league soccer": "soccer_usa_mls",
        "major league soccer": "soccer_usa_mls",
        "brazilian serie a": "soccer_brazil_campeonato",
        "irish premier division": "soccer_league_of_ireland",
    }
    for payload in payloads:
        league_id = str((payload or {}).get("idLeague", "")).strip()
        if league_id and league_id in league_id_map:
            return league_id_map[league_id]
        league_name = _normalize_team_name(str((payload or {}).get("strLeague", "")).strip())
        if league_name in league_name_aliases:
            return league_name_aliases[league_name]
    return ""


def _dynamic_league_key_from_sportsdb(*payloads: dict) -> str:
    known_key = _infer_league_key_from_sportsdb(*payloads)
    if known_key:
        return known_key
    for payload in payloads:
        league_id = str((payload or {}).get("idLeague", "")).strip()
        if league_id:
            return f"sportsdb_{league_id}"
    for payload in payloads:
        league_name = str((payload or {}).get("strLeague", "")).strip()
        if league_name:
            slug = _normalize_team_name(league_name).replace(" ", "_")
            if slug:
                return f"sportsdb_{slug}"
    return ""


def _sportsdb_league_name(*payloads: dict) -> str:
    for payload in payloads:
        league_name = str((payload or {}).get("strLeague", "")).strip()
        if league_name:
            return league_name
    return ""


def _apply_dynamic_league_metadata(match: dict, evento: dict, *fichas: dict) -> None:
    # El evento sabe en que competicion se juega ESTE partido; las fichas de
    # equipo solo saben su liga domestica. Cogiendo la primera que apareciera
    # -que es lo que se hacia-, un Dortmund-Villarreal quedaba etiquetado como
    # LaLiga porque el Villarreal juega ahi, y un Oporto-Man City como Premier
    # por el City. Despues se buscaba al otro equipo en esa tabla y salia otro
    # club: de ahi el "el Oporto acabo 13o en la Premier" del informe.
    def _liga_de(payload: dict) -> str:
        return str((payload or {}).get("idLeague", "")).strip()

    ligas_de_ficha = {_liga_de(f) for f in fichas if _liga_de(f)}
    if _liga_de(evento):
        # Lo dice el propio partido: es lo unico que conoce la competicion real.
        payloads: tuple = (evento,)
    elif len(ligas_de_ficha) == 1:
        # Sin evento, las fichas valen solo si las dos coinciden: entonces si es
        # un partido domestico de esa liga.
        payloads = tuple(f for f in fichas if f)
    else:
        # Ligas distintas: es una competicion entre paises y ninguna liga
        # domestica describe este partido. Antes se elegia una de las dos.
        if len(ligas_de_ficha) > 1:
            print(
                f"[liga] {match.get('local','')} - {match.get('visitante','')}: "
                "equipos de ligas distintas; no se asigna liga domestica"
            )
        payloads = ()

    league_name = _sportsdb_league_name(*payloads)
    league_key = _dynamic_league_key_from_sportsdb(*payloads)
    league_id = next(
        (
            str((payload or {}).get("idLeague", "")).strip()
            for payload in payloads
            if str((payload or {}).get("idLeague", "")).strip()
        ),
        "",
    )
    current_league = str(match.get("league", "")).strip()
    expected_league_id = LEAGUE_THESPORTSDB_IDS.get(_canonical_league_key(current_league), "")
    metadata_conflicts = bool(
        current_league
        and expected_league_id
        and league_id
        and league_id != expected_league_id
    )
    if metadata_conflicts:
        league_key = ""
        league_name = ""
        league_id = expected_league_id
    elif not league_id and expected_league_id:
        league_id = expected_league_id
    if league_key and (
        not current_league
        or current_league == "league_unresolved"
        or current_league.startswith("sportsdb_")
    ):
        match["league"] = league_key
    effective_league = str(match.get("league", "")).strip()
    match["league_name"] = _league_display_name(effective_league, league_name)
    if league_id:
        match["league_id"] = league_id
    if match.get("league") and str(match.get("league", "")).startswith("sportsdb_"):
        match["dynamic_league"] = True
        match["league_source"] = "TheSportsDB"
    elif effective_league and (
        not match.get("league_source") or current_league == "league_unresolved"
    ):
        match["league_source"] = "TheSportsDB" if league_name and not metadata_conflicts else "league-key"

    # Sin liga femenina confirmada no se deja una liga masculina puesta: de ahi
    # sale fetch_league_history, y con ella la tabla, la racha y el H2H del
    # primer equipo, que es exactamente lo que acababa en el informe de la IA.
    if _categoria_del_partido(match) == "female" and not _parece_femenino(
        match.get("league", ""), match.get("league_name", "")
    ):
        descartada = str(match.get("league", "")).strip()
        if descartada and descartada != "league_unresolved":
            print(
                f"[categoria] {match.get('local', '')} vs {match.get('visitante', '')}: "
                f"liga {descartada!r} no es femenina; se deja sin resolver"
            )
            match["league_descartada"] = descartada
        match["league"] = "league_unresolved"
        match["league_name"] = "Liga femenina no resuelta"
        match["dynamic_league"] = True
        match["league_source"] = "categoria-no-confirmada"


def _ficha_es_femenina(ficha: dict) -> bool:
    return _parece_femenino(
        (ficha or {}).get("strTeam", ""),
        (ficha or {}).get("strTeamAlternate", ""),
        (ficha or {}).get("strLeague", ""),
        (ficha or {}).get("strGender", ""),
    )


def _event_team_api_if_better(
    team_name: str,
    current_api: dict,
    event_team_name: str,
    event_league_id: str,
    country_hint: str | None = None,
) -> dict:
    event_team_name = str(event_team_name or "").strip()
    event_league_id = str(event_league_id or "").strip()
    if not event_team_name:
        return current_api or {}
    try:
        event_api = fetch_the_sportsdb_team(event_team_name, country_hint)
    except Exception:
        event_api = {}
    if not event_api:
        return current_api or {}
    current_league_id = str((current_api or {}).get("idLeague", "")).strip()
    event_api_league_id = str(event_api.get("idLeague", "")).strip()
    current_team = str((current_api or {}).get("strTeam", "")).strip()
    current_score = _team_similarity_score(team_name, current_team) if current_team else 0.0
    event_score = _team_similarity_score(team_name, event_team_name)
    if event_league_id and event_api_league_id == event_league_id and (
        not current_league_id or current_league_id != event_league_id or event_score >= current_score
    ):
        return event_api
    if not (current_api or {}).get("idTeam") and event_score >= 0.65:
        return event_api
    return current_api or {}


def _sportsdb_event_kickoff(event: dict) -> str:
    timestamp = str(event.get("strTimestamp", "")).strip()
    if timestamp:
        return timestamp if timestamp.endswith("Z") else f"{timestamp}Z"
    date_value = str(event.get("dateEvent", "")).strip()
    time_value = str(event.get("strTime", "")).strip() or "00:00:00"
    if date_value:
        return f"{date_value}T{time_value}Z"
    return ""


def _sportsdb_event_match_score(event: dict, home_team: str, away_team: str, kickoff: str) -> float:
    event_home = str(event.get("strHomeTeam", "")).strip()
    event_away = str(event.get("strAwayTeam", "")).strip()
    if not event_home or not event_away:
        return 0.0
    home_score = _team_similarity_score(home_team, event_home)
    away_score = _team_similarity_score(away_team, event_away)
    if home_score < 0.9 or away_score < 0.9:
        return 0.0
    score = home_score + away_score
    kickoff_dt = _parse_iso_datetime(kickoff)
    event_dt = _parse_iso_datetime(_sportsdb_event_kickoff(event))
    if kickoff_dt and event_dt:
        delta_hours = abs((event_dt - kickoff_dt).total_seconds()) / 3600.0
        if delta_hours > 96:
            # Los mismos dos equipos en otra fecha son OTRO partido (ida/vuelta,
            # otra competicion): su sede, ronda y liga no son las de este.
            return 0.0
        if delta_hours <= 3:
            score += 1.1
        elif delta_hours <= 30:
            score += 0.7
        elif delta_hours <= 72:
            score += 0.3
    return score


def _resolve_sportsdb_event(
    home_team: str,
    away_team: str,
    kickoff: str,
    home_team_api: dict,
    away_team_api: dict,
    inferred_round: int | None = None,
) -> dict:
    candidates = []
    home_next = fetch_the_sportsdb_next_event(str(home_team_api.get("idTeam", "")).strip())
    away_next = fetch_the_sportsdb_next_event(str(away_team_api.get("idTeam", "")).strip())
    for event in [home_next, away_next]:
        if event:
            candidates.append(dict(event))
    league_id = str(home_team_api.get("idLeague", "") or away_team_api.get("idLeague", "")).strip()
    season = (
        str(home_next.get("strSeason", "")).strip()
        or str(away_next.get("strSeason", "")).strip()
        or _season_tag_for(_parse_iso_datetime(kickoff))
    )
    round_candidates = []
    if inferred_round:
        round_candidates.extend([inferred_round - 1, inferred_round, inferred_round + 1, inferred_round + 2])
    for raw_round in round_candidates:
        if not league_id or not season or raw_round is None or raw_round <= 0:
            continue
        for event in fetch_the_sportsdb_round_events(league_id, season, raw_round):
            candidates.append(dict(event))
    best_event = {}
    best_score = 0.0
    seen = set()
    for event in candidates:
        event_id = str(event.get("idEvent", "")).strip()
        if event_id and event_id in seen:
            continue
        if event_id:
            seen.add(event_id)
        score = _sportsdb_event_match_score(event, home_team, away_team, kickoff)
        if score > best_score:
            best_score = score
            best_event = event
    if not best_event:
        # Antes se cogia aqui el "proximo partido" de uno de los dos equipos,
        # fuera cual fuera. Asi entraban en la J10 la liga "FIFA World Cup", la
        # sede, la ciudad y la fecha de otro partido en cruces de Nations League.
        return {}
    if best_event:
        best_event.setdefault("strHomeTeam", home_team)
        best_event.setdefault("strAwayTeam", away_team)
        best_event.setdefault("idLeague", league_id)
        best_event.setdefault("strLeague", home_team_api.get("strLeague", "") or away_team_api.get("strLeague", ""))
        best_event.setdefault("strSeason", season)
        if inferred_round and not str(best_event.get("intRound", "")).strip():
            best_event["intRound"] = str(inferred_round)
    return best_event


def fetch_espn_team_fixtures(
    team_name: str,
    espn_id: str,
    kickoff_dt: datetime | None,
    table_snapshot: dict,
    history_rows: list[dict],
    next_n: int = UPCOMING_FIXTURE_WINDOW,
) -> list[dict]:
    if not espn_id:
        return []
    cache_key = f"espn:fixtures:{espn_id}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, cache_key, 6 * 3600)
    if cached:
        fixture_rows = list(cached)
    else:
        slug = _slugify_team_name(team_name)
        url = f"https://www.espn.com/soccer/team/fixtures/_/id/{espn_id}/{slug}"
        try:
            html_text = _request_text(url, timeout=25)
        except Exception:
            html_text = ""
        row_pattern = re.compile(
            r'<tr[^>]*Table__TR[^>]*>.*?<div[^>]*data-testid="date"[^>]*>([^<]+)</div>.*?'
            r'<div[^>]*data-testid="localTeam"[^>]*>.*?data-testid="formattedTeam"[^>]*>([^<]+)</a>.*?'
            r'<div[^>]*data-testid="awayTeam"[^>]*>.*?data-testid="formattedTeam"[^>]*>([^<]+)</a>.*?'
            r'<td class="Table__TD"><a[^>]*>([^<]+)</a>.*?<td class="Table__TD"><span>([^<]+)</span>',
            flags=re.IGNORECASE | re.DOTALL,
        )
        fixture_rows = []
        for match in row_pattern.finditer(html_text):
            date_text, home_team, away_team, time_text, competition = [
                html.unescape(part).strip() for part in match.groups()
            ]
            fixture_rows.append(
                {
                    "date_text": date_text,
                    "home_team": home_team,
                    "away_team": away_team,
                    "time_text": time_text,
                    "competition": competition,
                }
            )
        _cache_set(EXTERNAL_FEEDS_CACHE, cache_key, fixture_rows)
    if not kickoff_dt:
        return []
    fixtures = []
    current_year = kickoff_dt.astimezone(MADRID_TZ).year
    current_month = kickoff_dt.astimezone(MADRID_TZ).month
    for row in fixture_rows:
        home_team = str(row.get("home_team", "")).strip()
        away_team = str(row.get("away_team", "")).strip()
        if not home_team or not away_team:
            continue
        home_score = _team_similarity_score(team_name, home_team)
        away_score = _team_similarity_score(team_name, away_team)
        if max(home_score, away_score) < 0.9:
            continue
        date_text = str(row.get("date_text", "")).strip()
        time_text = str(row.get("time_text", "")).strip()
        try:
            partial_dt = datetime.strptime(
                f"{date_text}, {current_year} {time_text}",
                "%a, %b %d, %Y %I:%M %p",
            )
        except Exception:
            try:
                partial_dt = datetime.strptime(
                    f"{date_text}, {current_year}",
                    "%a, %b %d, %Y",
                )
            except Exception:
                partial_dt = None
        if partial_dt is None:
            continue
        if partial_dt.month < current_month - 3:
            partial_dt = partial_dt.replace(year=current_year + 1)
        local_dt = partial_dt.replace(tzinfo=MADRID_TZ)
        event_dt = local_dt.astimezone(timezone.utc)
        if event_dt <= kickoff_dt:
            continue
        is_home = home_score >= away_score
        opponent = away_team if is_home else home_team
        resolved_opponent = _resolve_csv_team_name(opponent, history_rows) if history_rows else opponent
        fixtures.append(
            {
                "date": event_dt.strftime("%Y-%m-%d"),
                "kickoff": event_dt.isoformat().replace("+00:00", "Z"),
                "venue": "home" if is_home else "away",
                "opponent": opponent,
                "opponent_position": (table_snapshot.get(resolved_opponent) or {}).get("position"),
                "opponent_points": (table_snapshot.get(resolved_opponent) or {}).get("points"),
                "league": str(row.get("competition", "")).strip(),
                "source": "espn-fixtures",
            }
        )
    fixtures.sort(key=lambda item: item.get("kickoff", ""))
    return fixtures[:next_n]


def fetch_rfef_designation_text(league_key: str, round_value: object, kickoff: str) -> str:
    prefix = LEAGUE_RFEF_PDF_PREFIX.get(league_key)
    kickoff_dt = _parse_iso_datetime(kickoff)
    if not prefix or not kickoff_dt or not round_value:
        return ""
    round_text = str(round_value).strip()
    if not round_text.isdigit():
        return ""
    pdf_url = (
        "https://rfef.es/sites/default/files/"
        f"designaciones_{prefix}_-_temp_{_season_tag_for(kickoff_dt)}_-_jornada_{round_text}_{_weekday_token_es(kickoff_dt)}.pdf"
    )
    cache_key = f"rfef:{pdf_url}"
    cached = _cache_get(RFEF_CACHE, cache_key, 12 * 3600)
    if cached:
        return str(cached)
    try:
        response = requests.get(pdf_url, headers=DEFAULT_HEADERS, timeout=25)
        response.raise_for_status()
        text = ""
        if PdfReader is not None:
            try:
                reader = PdfReader(io.BytesIO(response.content))
                text = "\n".join(page.extract_text() or "" for page in reader.pages)
            except Exception:
                text = ""
        if not text:
            text = response.content.decode("latin-1", errors="ignore")
        _cache_set(RFEF_CACHE, cache_key, text)
        return text
    except Exception:
        _cache_set(RFEF_CACHE, cache_key, "")
        return ""


def _extract_rfef_officials(
    league_key: str, sportsdb_event: dict, home_team: str, away_team: str, kickoff: str
) -> dict:
    round_value = sportsdb_event.get("intRound", "")
    text = fetch_rfef_designation_text(league_key, round_value, kickoff)
    if not text:
        return {}
    home_candidates = [home_team, str(sportsdb_event.get("strHomeTeam", "")).strip(), _canonical_team_name(home_team)]
    away_candidates = [away_team, str(sportsdb_event.get("strAwayTeam", "")).strip(), _canonical_team_name(away_team)]
    normalized_text = _normalize_ascii(text).lower()
    blocks = re.split(r"(?=\d{2}-\d{2}-\d{4}\s)", text)
    for block in blocks:
        normalized_block = _normalize_ascii(block).lower()
        home_ok = any(candidate and _normalize_team_name(candidate) in normalized_block for candidate in home_candidates)
        away_ok = any(candidate and _normalize_team_name(candidate) in normalized_block for candidate in away_candidates)
        if not (home_ok and away_ok):
            continue
        referee = re.search(r"Árbitro:\s*([^\n\r]+?)(?:\s+4º Árbitro:|\n|$)", block)
        fourth = re.search(r"4º Árbitro:\s*([^\n\r]+)", block)
        var_match = re.search(r"VAR:\s*([^\n\r]+)", block)
        avar_match = re.search(r"AVAR:\s*([^\n\r]+)", block)
        return {
            "assigned_referee": referee.group(1).strip() if referee else "",
            "fourth_official": fourth.group(1).strip() if fourth else "",
            "var_referee": var_match.group(1).strip() if var_match else "",
            "avar_referee": avar_match.group(1).strip() if avar_match else "",
            "source": "rfef",
        }
    return {}


def _extract_referee_assignment(
    league_key: str,
    kickoff: str,
    home_team: str,
    away_team: str,
    match_news_items: list[dict],
    sportsdb_event: dict,
) -> dict:
    rfef_context = _extract_rfef_officials(league_key, sportsdb_event, home_team, away_team, kickoff)
    if rfef_context.get("assigned_referee"):
        return {
            "assigned_referee": rfef_context.get("assigned_referee", ""),
            "fourth_official": rfef_context.get("fourth_official", ""),
            "var_referee": rfef_context.get("var_referee", ""),
            "avar_referee": rfef_context.get("avar_referee", ""),
            "source": "rfef",
            "candidate_articles": [],
        }
    official_name = str(sportsdb_event.get("strOfficial", "")).strip()
    sportsdb_home_team = str(sportsdb_event.get("strHomeTeam", "")).strip() or home_team
    sportsdb_away_team = str(sportsdb_event.get("strAwayTeam", "")).strip() or away_team
    if official_name and not _looks_like_referee_name(official_name, sportsdb_home_team, sportsdb_away_team):
        official_name = ""
    candidates = _build_referee_candidates_strict(
        match_news_items,
        sportsdb_home_team,
        sportsdb_away_team,
    )
    assigned_referee = official_name
    if not assigned_referee and candidates:
        assigned_referee = candidates[0].get("name", "")
    return {
        "assigned_referee": assigned_referee,
        "fourth_official": "",
        "var_referee": "",
        "avar_referee": "",
        "source": "thesportsdb" if official_name else ("news" if candidates else ""),
        "candidate_articles": candidates,
    }


def _extract_referee_assignment(
    league_key: str,
    kickoff: str,
    home_team: str,
    away_team: str,
    match_news_items: list[dict],
    sportsdb_event: dict,
) -> dict:
    rfef_context = _extract_rfef_officials(league_key, sportsdb_event, home_team, away_team, kickoff)
    if rfef_context.get("assigned_referee"):
        return {
            "assigned_referee": rfef_context.get("assigned_referee", ""),
            "fourth_official": rfef_context.get("fourth_official", ""),
            "var_referee": rfef_context.get("var_referee", ""),
            "avar_referee": rfef_context.get("avar_referee", ""),
            "source": "rfef",
            "candidate_articles": [],
        }
    official_name = str(sportsdb_event.get("strOfficial", "")).strip()
    sportsdb_home_team = str(sportsdb_event.get("strHomeTeam", "")).strip() or home_team
    sportsdb_away_team = str(sportsdb_event.get("strAwayTeam", "")).strip() or away_team
    if official_name and not _looks_like_referee_name(official_name, sportsdb_home_team, sportsdb_away_team):
        official_name = ""
    candidates = _build_referee_candidates_strict(
        match_news_items,
        sportsdb_home_team,
        sportsdb_away_team,
    )
    assigned_referee = official_name
    if not assigned_referee:
        for item in match_news_items:
            assigned_referee = _fetch_article_referee_candidate(
                item,
                sportsdb_home_team,
                sportsdb_away_team,
            )
            if assigned_referee:
                break
    if not assigned_referee and candidates:
        assigned_referee = candidates[0].get("name", "")
    if not official_name:
        # Un nombre sacado de un titular nunca es una designacion: J19 dio
        # "arbitro Lamine Yamal" porque la web se llama "Soy Referee". Solo
        # vale una fuente estructurada (RFEF, TheSportsDB); lo de prensa se
        # guarda como candidato sin verificar y no llega al contexto.
        return {
            "assigned_referee": "",
            "unverified_referee": assigned_referee,
            "fourth_official": "",
            "var_referee": "",
            "avar_referee": "",
            "source": "news_unverified" if (assigned_referee or candidates) else "",
            "candidate_articles": candidates,
        }
    return {
        "assigned_referee": assigned_referee,
        "fourth_official": "",
        "var_referee": "",
        "avar_referee": "",
        "source": "thesportsdb",
        "candidate_articles": candidates,
    }


def _structured_referee_record(referee_context: dict, match_entry: dict) -> dict:
    assigned_referee = str(referee_context.get("assigned_referee", "")).strip()
    if not assigned_referee:
        return {}
    return {
        "name": assigned_referee,
        "last_seen_match": {
            "league": match_entry.get("league", ""),
            "local": match_entry.get("local", ""),
            "visitante": match_entry.get("visitante", ""),
            "kickoff": match_entry.get("kickoff", ""),
        },
        "source": referee_context.get("source", ""),
        "season_analysis": referee_context.get("season_analysis", {}),
        "candidate_articles": referee_context.get("candidate_articles", []),
        "updated_at": _now_iso(),
    }


def _normalize_referee_name(value: object) -> str:
    return re.sub(r"\s+", " ", _normalize_ascii(str(value or "")).strip().lower())


def _average(values: list[float]) -> float | None:
    clean = [float(value) for value in values if value is not None]
    if not clean:
        return None
    return round(sum(clean) / len(clean), 2)


def _find_history_row_for_fixture(
    rows: list[dict],
    home_team: str,
    away_team: str,
    kickoff: str,
) -> dict:
    kickoff_dt = _parse_iso_datetime(kickoff)
    if not kickoff_dt:
        return {}
    best_match = {}
    best_delta = None
    for row in rows:
        if str(row.get("HomeTeam", "")).strip() != home_team:
            continue
        if str(row.get("AwayTeam", "")).strip() != away_team:
            continue
        row_dt = _parse_iso_datetime(str(row.get("_parsed_date", "")).strip())
        if not row_dt:
            continue
        delta = abs((row_dt - kickoff_dt).total_seconds())
        if best_delta is None or delta < best_delta:
            best_delta = delta
            best_match = row
    return best_match if best_delta is not None and best_delta <= 3 * 86400 else {}


def _referee_team_stats_payload(record: dict) -> dict:
    matches = int(record.get("matches", 0) or 0)
    if matches <= 0:
        return {}
    points = int(record.get("points", 0) or 0)
    return {
        "matches": matches,
        "wins": int(record.get("wins", 0) or 0),
        "draws": int(record.get("draws", 0) or 0),
        "losses": int(record.get("losses", 0) or 0),
        "points_per_match": round(points / matches, 2),
        "avg_yellows_for": _average(record.get("yellows_for", [])) or 0.0,
        "avg_yellows_against": _average(record.get("yellows_against", [])) or 0.0,
        "avg_reds_for": _average(record.get("reds_for", [])) or 0.0,
        "avg_reds_against": _average(record.get("reds_against", [])) or 0.0,
    }


def _referee_season_analysis(
    league_key: str,
    sportsdb_event: dict,
    assigned_referee: str,
    home_team: str,
    away_team: str,
    history_rows: list[dict],
) -> dict:
    if league_key not in LEAGUE_RFEF_PDF_PREFIX:
        return {}
    normalized_referee = _normalize_referee_name(assigned_referee)
    if not normalized_referee:
        return {}
    league_id = str(sportsdb_event.get("idLeague", "")).strip()
    season = str(sportsdb_event.get("strSeason", "")).strip()
    round_value = str(sportsdb_event.get("intRound", "")).strip()
    if not league_id or not season or not round_value.isdigit():
        return {}
    cache_key = (
        f"referee-analysis:{league_key}:{season}:{round_value}:"
        f"{_normalize_team_name(home_team)}:{_normalize_team_name(away_team)}:{normalized_referee}"
    )
    cached = _cache_get(RFEF_CACHE, cache_key, 12 * 3600)
    if cached:
        return dict(cached)

    current_round = int(round_value)
    season_history = _season_rows(history_rows, _season_code_for(_parse_iso_datetime(_sportsdb_event_kickoff(sportsdb_event))))
    completed_history = _completed_rows_before_kickoff(
        season_history,
        _parse_iso_datetime(_sportsdb_event_kickoff(sportsdb_event)),
    )
    total_matches = 0
    home_wins = 0
    draws = 0
    away_wins = 0
    home_yellows = []
    away_yellows = []
    home_reds = []
    away_reds = []
    team_records = {
        "home": {"team": home_team, "matches": 0, "wins": 0, "draws": 0, "losses": 0, "points": 0, "yellows_for": [], "yellows_against": [], "reds_for": [], "reds_against": []},
        "away": {"team": away_team, "matches": 0, "wins": 0, "draws": 0, "losses": 0, "points": 0, "yellows_for": [], "yellows_against": [], "reds_for": [], "reds_against": []},
    }

    for past_round in range(1, current_round):
        round_events = fetch_the_sportsdb_round_events(league_id, season, past_round)
        for event in round_events:
            event_kickoff = _sportsdb_event_kickoff(event)
            if not event_kickoff:
                continue
            event_home = str(event.get("strHomeTeam", "")).strip()
            event_away = str(event.get("strAwayTeam", "")).strip()
            if not event_home or not event_away:
                continue
            officials = _extract_rfef_officials(league_key, event, event_home, event_away, event_kickoff)
            if _normalize_referee_name(officials.get("assigned_referee", "")) != normalized_referee:
                continue
            home_score = event.get("intHomeScore")
            away_score = event.get("intAwayScore")
            if home_score in {None, ""} or away_score in {None, ""}:
                continue
            home_score = int(home_score)
            away_score = int(away_score)
            total_matches += 1
            if home_score > away_score:
                home_wins += 1
            elif home_score < away_score:
                away_wins += 1
            else:
                draws += 1

            resolved_home = _resolve_csv_team_name(event_home, completed_history) if completed_history else event_home
            resolved_away = _resolve_csv_team_name(event_away, completed_history) if completed_history else event_away
            history_row = _find_history_row_for_fixture(completed_history, resolved_home, resolved_away, event_kickoff)
            if history_row:
                hy = float(history_row.get("HY", 0) or 0)
                ay = float(history_row.get("AY", 0) or 0)
                hr = float(history_row.get("HR", 0) or 0)
                ar = float(history_row.get("AR", 0) or 0)
                home_yellows.append(hy)
                away_yellows.append(ay)
                home_reds.append(hr)
                away_reds.append(ar)
            else:
                hy = ay = hr = ar = 0.0

            for side, tracked_team in (("home", home_team), ("away", away_team)):
                similarity_home = _team_similarity_score(tracked_team, event_home)
                similarity_away = _team_similarity_score(tracked_team, event_away)
                if max(similarity_home, similarity_away) < 0.9:
                    continue
                is_home_team = similarity_home >= similarity_away
                record = team_records[side]
                record["matches"] += 1
                if is_home_team:
                    goals_for, goals_against = home_score, away_score
                    record["yellows_for"].append(hy)
                    record["yellows_against"].append(ay)
                    record["reds_for"].append(hr)
                    record["reds_against"].append(ar)
                else:
                    goals_for, goals_against = away_score, home_score
                    record["yellows_for"].append(ay)
                    record["yellows_against"].append(hy)
                    record["reds_for"].append(ar)
                    record["reds_against"].append(hr)
                if goals_for > goals_against:
                    record["wins"] += 1
                    record["points"] += 3
                elif goals_for < goals_against:
                    record["losses"] += 1
                else:
                    record["draws"] += 1
                    record["points"] += 1

    if total_matches <= 0:
        return {}

    total_completed = max(1, len(completed_history))
    baseline_home_win_pct = round(
        sum(1 for row in completed_history if row.get("FTR") == "H") / total_completed * 100.0,
        2,
    )
    baseline_away_win_pct = round(
        sum(1 for row in completed_history if row.get("FTR") == "A") / total_completed * 100.0,
        2,
    )
    referee_home_win_pct = round(home_wins / total_matches * 100.0, 2)
    referee_away_win_pct = round(away_wins / total_matches * 100.0, 2)
    home_bias_delta = round(referee_home_win_pct - baseline_home_win_pct, 2)
    away_bias_delta = round(referee_away_win_pct - baseline_away_win_pct, 2)
    bias_label = "neutral"
    if home_bias_delta >= 8:
        bias_label = "home-lean"
    elif away_bias_delta >= 8:
        bias_label = "away-lean"

    payload = {
        "sample_matches": total_matches,
        "season": season,
        "overall": {
            "home_win_pct": referee_home_win_pct,
            "draw_pct": round(draws / total_matches * 100.0, 2),
            "away_win_pct": referee_away_win_pct,
            "baseline_home_win_pct": baseline_home_win_pct,
            "baseline_away_win_pct": baseline_away_win_pct,
            "home_bias_delta": home_bias_delta,
            "away_bias_delta": away_bias_delta,
            "avg_home_yellows": _average(home_yellows) or 0.0,
            "avg_away_yellows": _average(away_yellows) or 0.0,
            "avg_home_reds": _average(home_reds) or 0.0,
            "avg_away_reds": _average(away_reds) or 0.0,
            "bias_label": bias_label,
        },
        "home_team": _referee_team_stats_payload(team_records["home"]),
        "away_team": _referee_team_stats_payload(team_records["away"]),
    }
    _cache_set(RFEF_CACHE, cache_key, payload)
    return payload


def _season_code_for(date_value: datetime | None = None) -> str:
    current = date_value or datetime.now(timezone.utc)
    start_year = current.year if current.month >= 7 else current.year - 1
    return f"{start_year % 100:02d}{(start_year + 1) % 100:02d}"


CALENDAR_YEAR_LEAGUES = {
    "soccer_norway_eliteserien",
    "soccer_sweden_allsvenskan",
    "soccer_sweden_superettan",
    "soccer_finland_veikkausliiga",
    "soccer_league_of_ireland",
    "soccer_brazil_campeonato",
    # Hasta 2027; la MLS pasa a otono-primavera en julio de ese ano, y en la
    # quiniela solo sale en verano, cuando las dos cuentas dan lo mismo.
    "soccer_usa_mls",
    "sportsdb_4358",
    "sportsdb_4347",
}


def _league_season_code_for(league_key: str, date_value: datetime | None = None) -> str:
    current = date_value or datetime.now(timezone.utc)
    if _canonical_league_key(league_key) in CALENDAR_YEAR_LEAGUES:
        return f"{current.year % 100:02d}{(current.year + 1) % 100:02d}"
    return _season_code_for(current)


def _recent_season_codes(limit: int | None = None) -> list[str]:
    current = datetime.now(timezone.utc)
    start_year = current.year if current.month >= 7 else current.year - 1
    total = max(1, limit or HISTORY_SEASONS_BACK)
    return [
        f"{(start_year - offset) % 100:02d}{(start_year - offset + 1) % 100:02d}"
        for offset in range(total)
    ]


def _football_data_url(league_code: str, season_code: str) -> str:
    return f"{FOOTBALL_DATA_BASE_URL}/{season_code}/{league_code}.csv"


def _football_data_new_url(league_code: str) -> str:
    return f"https://www.football-data.co.uk/new/{league_code}.csv"


def _parse_football_data_new_rows(csv_text: str) -> list[dict]:
    rows: list[dict] = []
    if not csv_text or "<html" in csv_text.lower():
        return rows
    try:
        reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    except Exception:
        return rows
    for item in reader:
        date_text = str(item.get("Date") or "").strip()
        home = str(item.get("Home") or "").strip()
        away = str(item.get("Away") or "").strip()
        if not date_text or not home or not away:
            continue
        season = str(item.get("Season") or "").strip()
        season_code = _sportsdb_season_code(season) if season else ""
        rows.append(
            {
                "Date": date_text,
                "Time": str(item.get("Time") or "").strip(),
                "HomeTeam": home,
                "AwayTeam": away,
                "FTHG": str(item.get("HG") or "").strip(),
                "FTAG": str(item.get("AG") or "").strip(),
                "FTR": str(item.get("Res") or "").strip(),
                "SeasonCode": season_code,
                "Source": "football-data-new",
                "PSCH": str(item.get("PSCH") or "").strip(),
                "PSCD": str(item.get("PSCD") or "").strip(),
                "PSCA": str(item.get("PSCA") or "").strip(),
                "MaxCH": str(item.get("MaxCH") or "").strip(),
                "MaxCD": str(item.get("MaxCD") or "").strip(),
                "MaxCA": str(item.get("MaxCA") or "").strip(),
                "AvgCH": str(item.get("AvgCH") or "").strip(),
                "AvgCD": str(item.get("AvgCD") or "").strip(),
                "AvgCA": str(item.get("AvgCA") or "").strip(),
            }
        )
    return rows


def _sportsdb_league_id_for_key(league_key: str) -> str:
    key = str(league_key or "").strip()
    if key in LEAGUE_THESPORTSDB_IDS:
        return LEAGUE_THESPORTSDB_IDS[key]
    if key.startswith("sportsdb_"):
        suffix = key.split("_", 1)[1].strip()
        if suffix.isdigit():
            return suffix
    # Una clave puramente numerica solo puede ser un id del proveedor: las demas
    # son slugs ("soccer_spain_la_liga"). Sin esto, el partido al que la liga le
    # llega como "5106" en vez de "sportsdb_5106" se queda sin historico -y con
    # el, sin clasificacion ni H2H- mientras los de al lado, identicos, si lo
    # tienen. Paso con SEVILLA (F) - BARCELONA (F) en la jornada 4.
    if key.isdigit():
        return key
    return ""


def _sportsdb_recent_seasons(limit: int | None = None) -> list[str]:
    current_year = datetime.now(timezone.utc).year
    total = max(1, limit or HISTORY_SEASONS_BACK)
    return [str(current_year - offset) for offset in range(total)]


def _sportsdb_season_code(season: str) -> str:
    match = re.search(r"\d{4}", str(season or ""))
    if not match:
        return _season_code_for(datetime.now(timezone.utc))
    year = int(match.group(0))
    return f"{year % 100:02d}{(year + 1) % 100:02d}"


def _clean_sportsdb_text(value: object) -> str:
    text = str(value or "").strip()
    # TheSportsDB sometimes arrives with a wrong single-byte decoding in cache.
    return text.replace("ų", "ø").replace("Ų", "Ø")


def _sportsdb_event_to_history_row(event: dict, season: str) -> dict:
    home_team = _clean_sportsdb_text(event.get("strHomeTeam", ""))
    away_team = _clean_sportsdb_text(event.get("strAwayTeam", ""))
    date_text = str(event.get("dateEvent") or event.get("dateEventLocal") or "").strip()
    home_score_raw = event.get("intHomeScore")
    away_score_raw = event.get("intAwayScore")
    result = ""
    home_score = ""
    away_score = ""
    if home_score_raw not in {None, ""} and away_score_raw not in {None, ""}:
        try:
            home_score = int(home_score_raw)
            away_score = int(away_score_raw)
            result = "H" if home_score > away_score else ("A" if away_score > home_score else "D")
        except Exception:
            home_score = away_score = ""
            result = ""
    return {
        "Date": date_text,
        "HomeTeam": home_team,
        "AwayTeam": away_team,
        "FTHG": home_score,
        "FTAG": away_score,
        "FTR": result,
        "SeasonCode": _sportsdb_season_code(season),
        "Source": "TheSportsDB",
        "Round": str(event.get("intRound", "") or ""),
        "idLeague": str(event.get("idLeague", "") or "").strip(),
        "strLeague": str(event.get("strLeague", "") or "").strip(),
        "League": str(event.get("strLeague", "") or "").strip(),
    }


def _etiquetas_de_temporada(season: str) -> list[str]:
    """Las dos formas en que el proveedor nombra una temporada.

    Las ligas nordicas van por ano natural ("2026") y las europeas a caballo
    entre dos ("2026-2027"). El worker nacio con las nordicas y solo probaba la
    primera, asi que para la Liga F -y para cualquier liga europea que entre por
    esta via- la respuesta era siempre cero eventos y el partido se quedaba sin
    clasificacion, sin racha y sin H2H.
    """
    year = re.search(r"\d{4}", str(season or ""))
    if not year:
        return [str(season or "")]
    inicio = int(year.group(0))
    return [f"{inicio}-{inicio + 1}", str(inicio)]


def _eventos_de_temporada_completa(league_id: str, etiqueta: str) -> list[dict]:
    """La temporada entera en UNA peticion, en vez de ronda por ronda.

    Ir ronda a ronda son hasta 60 peticiones por temporada y 180 por liga; con
    la clave publica eso es un 429 detras de otro y la liga se queda sin
    historico. Este endpoint devuelve lo mismo de una vez.
    """
    cache_key = f"sportsdb_season_events:v1:{league_id}:{etiqueta}"
    cacheado = _cache_get(HISTORY_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
    if cacheado:
        return cacheado
    # Esta peticion es UNA, y desbloquea la liga entera: la clasificacion, la
    # racha y el H2H de todos sus partidos. Cuando toca, el ciclo ya se ha
    # gastado el cupo en las consultas de equipo y le responden 429, asi que la
    # liga se queda muda hasta el dia siguiente. Insistir un par de veces cuesta
    # tres peticiones y basta con acertar UNA para que quede cacheada.
    data = None
    for intento, espera in enumerate(_ESPERAS_REINTENTO_TEMPORADA, start=1):
        # Sin reserva: esta es la peticion prioritaria del ciclo y las de equipo
        # se apartan para dejarle sitio. Aun asi tiene tope, para no vaciar el
        # presupuesto compartido si hay muchas ligas que resolver de golpe.
        if not _sportsdb_hay_cupo():
            break
        try:
            _frenar_sportsdb()
            data = _request_json(
                THESPORTSDB_EVENTS_SEASON_URL,
                params={"id": league_id, "s": etiqueta},
                timeout=25,
            )
            break
        except Exception as exc:
            # Lo que viene del cliente comun ya se espero alli (y si el 429
            # sigue, el circuito esta abierto): no se vuelve a esperar aqui.
            limitado = ("429" in str(exc) or "Too Many" in str(exc)) and not isinstance(exc, SportsDBError)
            ultimo = intento >= len(_ESPERAS_REINTENTO_TEMPORADA)
            if not limitado or ultimo:
                _avisar_sportsdb(
                    f"[sportsdb] temporada {etiqueta} de la liga {league_id} "
                    f"no disponible: {exc}",
                    exc,
                )
                return []
            print(
                f"[sportsdb] temporada {etiqueta} de la liga {league_id}: "
                f"limite alcanzado, reintento {intento} en {espera:.0f}s"
            )
            time.sleep(espera)
    eventos = [e for e in ((data or {}).get("events") or []) if isinstance(e, dict)]
    if eventos:
        _cache_set(HISTORY_CACHE, cache_key, eventos)
    return eventos


_OPENFOOTBALL_MEMO: dict[tuple, list[dict]] = {}

_OPENFOOTBALL_MESES = {
    mes: numero
    for numero, mes in enumerate(
        ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"],
        start=1,
    )
}
# "= UEFA Champions League 2021/22"
_OPENFOOTBALL_CABECERA_RE = re.compile(r"^=\s*(?P<competicion>.+?)\s+(?P<temporada>\d{4}/\d{2})\s*$")
# "▪ Group A", "▪ Round of 16", "▪ League, Matchday 7"
_OPENFOOTBALL_SECCION_RE = re.compile(r"^[^\w\s#=]\s*(?P<seccion>.+?)\s*$")
# "Tue Feb 15 2022" o "Wed Feb 16" (el ano solo aparece cuando cambia)
_OPENFOOTBALL_FECHA_RE = re.compile(
    r"^\s*[A-Z][a-z]{2}\s+(?P<mes>[A-Z][a-z]{2})\s+(?P<dia>\d{1,2})(?:\s+(?P<anio>\d{4}))?\s*$"
)
# "  21:00  Real Madrid (ESP)       v Inter (ITA)              2-0 (1-0)"
_OPENFOOTBALL_PARTIDO_RE = re.compile(
    r"^\s*(?:\d{1,2}:\d{2}\s+)?(?P<local>\S.*?)\s+v\s+(?P<visitante>\S.*?)\s{2,}(?P<marcador>\d+-\d+.*?)\s*$"
)
_OPENFOOTBALL_PAIS_RE = re.compile(r"\s*\([A-Z]{3}\)\s*$")
_OPENFOOTBALL_MARCADOR_RE = re.compile(r"(?P<local>\d+)-(?P<visitante>\d+)")


def _openfootball_etiqueta_temporada(anio_inicio: int) -> str:
    return f"{anio_inicio}-{(anio_inicio + 1) % 100:02d}"


def _openfootball_resultado(marcador: str) -> tuple[int, int] | None:
    """Los goles que deciden el partido, con prorroga si la hubo.

    Cuatro formas en el archivo: "6-3 (3-1)", "0-0", "2-3 a.e.t. (1-3, 0-1)" y
    "4-3 pen. 1-1 a.e.t. (1-1, 0-1)". El resultado del partido es el que va
    justo antes de "a.e.t." cuando la hay -asi los penaltis no convierten un
    empate en victoria, que es como cuenta el futbol- y el primero si no.
    """
    limpio = str(marcador or "").split("[")[0].strip()
    prorroga = limpio.find("a.e.t.")
    if prorroga > 0:
        previos = list(_OPENFOOTBALL_MARCADOR_RE.finditer(limpio[:prorroga]))
        if previos:
            return int(previos[-1].group("local")), int(previos[-1].group("visitante"))
    encontrado = _OPENFOOTBALL_MARCADOR_RE.search(limpio)
    if not encontrado:
        return None
    return int(encontrado.group("local")), int(encontrado.group("visitante"))


def _openfootball_fase(seccion: str) -> str:
    """"group" si esa seccion es la liguilla, "knockout" si es eliminatoria.

    El archivo nombra la liguilla de tres formas segun la epoca y el idioma
    ("Group A", "Gruppe G", "League phase", "League, Matchday 7") y todo lo
    demas son cruces a doble partido ("Round of 16", "Playoffs, Matchday 1").
    """
    texto = _normalize_ascii(str(seccion or "")).lower()
    if any(pista in texto for pista in ("playoff", "final", "round of", "quarter", "semi")):
        return "knockout"
    if any(pista in texto for pista in ("group", "gruppe", "league")):
        return "group"
    return "knockout"


def _openfootball_dentro_de_temporada(anio: int, mes: int, dia: int, temporada: int) -> bool:
    """Si esa fecha puede pertenecer a la temporada del fichero.

    Una temporada europea va de julio a junio, con la excepcion de 2019-20, que
    la pandemia estiro hasta el 23 de agosto: de ahi el margen hasta septiembre.
    """
    try:
        cuando = date(anio, mes, dia)
    except ValueError:
        return False
    return date(temporada, 7, 1) <= cuando <= date(temporada + 1, 9, 30)


def _parse_openfootball_uefa(texto: str, anio_inicio: int) -> list[dict]:
    """Una temporada europea de openfootball, en filas con forma football-data.

    El ano de cada partido no siempre esta escrito: el archivo lo pone en la
    primera fecha y lo da por sabido en las siguientes. Se arrastra el ultimo
    ano visto y solo se suma uno cuando el mes retrocede DENTRO de la misma
    seccion; entre secciones se olvida el mes, porque cada grupo vuelve a
    empezar en septiembre y si no la fase de grupos acababa en 2018.
    """
    competicion = ""
    temporada = anio_inicio
    seccion = ""
    anio = anio_inicio
    ultimo_mes: int | None = None
    fecha: date | None = None
    filas: list[dict] = []
    for linea in str(texto or "").splitlines():
        if not linea.strip():
            continue
        cabecera = _OPENFOOTBALL_CABECERA_RE.match(linea.strip())
        if cabecera:
            competicion = cabecera.group("competicion").strip()
            temporada = int(cabecera.group("temporada")[:4])
            anio = temporada
            continue
        if linea.lstrip().startswith("#"):
            continue
        marca_fecha = _OPENFOOTBALL_FECHA_RE.match(linea)
        if marca_fecha:
            mes = _OPENFOOTBALL_MESES.get(marca_fecha.group("mes"))
            if not mes:
                continue
            dia = int(marca_fecha.group("dia"))
            if marca_fecha.group("anio"):
                anio = int(marca_fecha.group("anio"))
            else:
                candidato = anio + 1 if (ultimo_mes is not None and mes < ultimo_mes) else anio
                if not _openfootball_dentro_de_temporada(candidato, mes, dia, temporada):
                    # Ultima red: una temporada europea cabe en dos anos
                    # naturales y solo uno de los dos deja la fecha dentro. Sin
                    # esto, una eliminatoria cuyo ano el archivo da por sabido
                    # -porque venia escrito en la seccion anterior- se fecha un
                    # ano antes y se cae del H2H sin hacer ruido.
                    for alternativa in (temporada, temporada + 1):
                        if _openfootball_dentro_de_temporada(alternativa, mes, dia, temporada):
                            candidato = alternativa
                            break
                anio = candidato
            ultimo_mes = mes
            try:
                fecha = date(anio, mes, dia)
            except ValueError:
                fecha = None
            continue
        partido = _OPENFOOTBALL_PARTIDO_RE.match(linea)
        if partido and fecha:
            goles = _openfootball_resultado(partido.group("marcador"))
            if not goles:
                continue
            local, visitante = goles
            filas.append(
                {
                    "Date": fecha.isoformat(),
                    "HomeTeam": _OPENFOOTBALL_PAIS_RE.sub("", partido.group("local")).strip(),
                    "AwayTeam": _OPENFOOTBALL_PAIS_RE.sub("", partido.group("visitante")).strip(),
                    "FTHG": local,
                    "FTAG": visitante,
                    "FTR": "H" if local > visitante else ("A" if visitante > local else "D"),
                    "SeasonCode": _sportsdb_season_code(str(temporada)),
                    # La app pinta la tarjeta sin competicion si esto llega
                    # vacio, asi que la competicion sale de la cabecera del
                    # fichero y no se deduce de nada.
                    "League": competicion,
                    "strLeague": competicion,
                    "Round": seccion,
                    # Para el H2H una eliminatoria cuenta igual que un partido
                    # de grupos -Madrid-Chelsea de cuartos es historial-, pero
                    # para una CLASIFICACION no: sumarla da nueve jornadas al
                    # que llego a la final y ocho al que no. Se marca aqui y se
                    # descarta al construir tablas.
                    "Stage": _openfootball_fase(seccion),
                    "Source": OPENFOOTBALL_SOURCE,
                }
            )
            continue
        marca_seccion = _OPENFOOTBALL_SECCION_RE.match(linea.strip())
        if marca_seccion:
            seccion = marca_seccion.group("seccion")
            ultimo_mes = None
    return filas


def _openfootball_temporadas(seasons_back: int | None = None) -> list[int]:
    """Anos de inicio de temporada, del mas reciente al mas antiguo."""
    ahora = datetime.now(timezone.utc)
    actual = ahora.year if ahora.month >= 7 else ahora.year - 1
    total = max(1, seasons_back or HISTORY_SEASONS_BACK)
    anios = [actual - salto for salto in range(total)]
    return [anio for anio in anios if anio >= OPENFOOTBALL_UEFA_PRIMERA_TEMPORADA]


def _fetch_openfootball_uefa_temporada(fichero: str, anio: int) -> list[dict]:
    cache_key = f"openfootball:v1:{fichero}:{anio}"
    cacheado = _cache_get(HISTORY_CACHE, cache_key, UEFA_ARCHIVE_CACHE_TTL_SECONDS)
    if cacheado:
        return list(cacheado)
    ausente = f"openfootball_ausente:v1:{fichero}:{anio}"
    if _cache_get(HISTORY_CACHE, ausente, UEFA_ARCHIVE_MISS_TTL_SECONDS):
        return []
    etiqueta = _openfootball_etiqueta_temporada(anio)
    url = f"{OPENFOOTBALL_UEFA_BASE_URL}/{etiqueta}/{fichero}"
    texto = None
    exc: Exception | None = None
    # Un corte de red deja esa temporada fuera del H2H hasta el ciclo siguiente,
    # y con veinte temporadas por competicion pasa mas de lo que parece. Aqui no
    # hay cupo que cuidar -es la CDN de GitHub-, asi que se insiste una vez.
    for intento in range(2):
        try:
            texto = _request_text(url, timeout=25)
            exc = None
            break
        except Exception as fallo:
            exc = fallo
            if "404" in str(fallo) or intento:
                break
            time.sleep(1)
    if texto is None:
        # Un 404 es que esa temporada aun no esta publicada; un fallo de red es
        # pasajero. Ninguno de los dos puede borrar lo que ya habia: si hay
        # copia anterior se sirve aunque haya caducado.
        anterior = _cache_get(HISTORY_CACHE, cache_key) or []
        if anterior:
            return list(anterior)
        if "404" in str(exc):
            _cache_set(HISTORY_CACHE, ausente, True)
        else:
            print(f"[openfootball] {etiqueta}/{fichero}: {exc}")
        return []
    filas = _parse_openfootball_uefa(texto, anio)
    if filas:
        _cache_set(HISTORY_CACHE, cache_key, filas)
        return filas
    return list(_cache_get(HISTORY_CACHE, cache_key) or [])


def _fetch_openfootball_uefa_history(
    league_key: str, seasons_back: int | None = None
) -> list[dict]:
    """El archivo europeo completo de una competicion, temporada a temporada."""
    fichero = OPENFOOTBALL_UEFA_FILES.get(_canonical_league_key(league_key) or league_key)
    if not fichero:
        return []
    temporadas = _openfootball_temporadas(seasons_back)
    memo_key = (fichero, tuple(temporadas))
    memorizado = _OPENFOOTBALL_MEMO.get(memo_key)
    if memorizado is not None:
        return list(memorizado)
    filas: list[dict] = []
    for anio in temporadas:
        filas.extend(_fetch_openfootball_uefa_temporada(fichero, anio))
    # El archivo no cambia dentro de un ciclo y el H2H lo pide una vez por
    # partido: sin esto son quince recorridos identicos de veinte temporadas.
    # Se vacia al empezar cada ciclo (_reiniciar_memo_openfootball), porque el
    # worker vive dias y una temporada nueva tiene que poder entrar.
    _OPENFOOTBALL_MEMO[memo_key] = filas
    return list(filas)


def _reiniciar_memo_openfootball() -> None:
    _OPENFOOTBALL_MEMO.clear()


def _fetch_sportsdb_league_history(
    league_key: str,
    league_id: str,
    seasons_back: int | None = None,
    saltar_temporadas: set[str] | None = None,
) -> list[dict]:
    combined_rows: list[dict] = []
    for season in _sportsdb_recent_seasons(seasons_back):
        # Lo que ya trae el archivo europeo no se le vuelve a pedir al
        # proveedor: son las peticiones que despues faltan para la temporada en
        # curso, que es la unica que el archivo no puede tener.
        if saltar_temporadas and _sportsdb_season_code(season) in saltar_temporadas:
            continue
        cache_key = f"sportsdb_history:v5:{league_key}:{league_id}:{season}"
        cached = _cache_get(HISTORY_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
        if cached:
            combined_rows.extend(cached)
            continue

        rows: list[dict] = []
        for etiqueta in _etiquetas_de_temporada(season):
            eventos = _eventos_de_temporada_completa(league_id, etiqueta)
            if not eventos:
                if _SPORTSDB_CLIENTE.circuito_abierto:
                    break
                continue
            for event in eventos:
                row = _sportsdb_event_to_history_row(event, season)
                if row.get("HomeTeam") and row.get("AwayTeam") and row.get("Date"):
                    rows.append(row)
            if rows:
                break

        if len(rows) <= 15:
            # Parche para la API gratuita: eventsseason.php devuelve como maximo 15
            # eventos. Si ha devuelto 15 o menos, descartamos esa respuesta truncada
            # y usamos el respaldo ronda a ronda obligatoriamente.
            rows = []

        if not rows:
            # Respaldo ronda a ronda, solo si la temporada completa no responde o devolvio truncada.
            etiqueta_buena = ""
            for etiqueta in _etiquetas_de_temporada(season):
                if fetch_the_sportsdb_round_events(league_id, etiqueta, 1):
                    etiqueta_buena = etiqueta
                    break
            if etiqueta_buena:
                empty_rounds = 0
                for round_value in range(1, 61):
                    events = fetch_the_sportsdb_round_events(
                        league_id, etiqueta_buena, round_value
                    )
                    if not events:
                        empty_rounds += 1
                        if empty_rounds >= 4 and rows:
                            break
                        continue
                    empty_rounds = 0
                    for event in events:
                        row = _sportsdb_event_to_history_row(event, season)
                        if row.get("HomeTeam") and row.get("AwayTeam") and row.get("Date"):
                            rows.append(row)

        if rows:
            _cache_set(HISTORY_CACHE, cache_key, rows)
        else:
            # Si esta vez no se ha podido traer -casi siempre por el limite del
            # proveedor-, se sirve lo ultimo bueno aunque haya caducado. Un dato
            # de ayer vale muchisimo mas que ninguno, y asi basta con acertar UNA
            # vez para que la liga no vuelva a quedarse muda.
            rows = _cache_get(HISTORY_CACHE, cache_key) or []
            if rows:
                print(
                    f"[historico] {league_key}: sirviendo copia anterior "
                    f"({len(rows)} filas) porque el proveedor no ha respondido"
                )
        combined_rows.extend(rows)
    # Las filas guardadas por versiones anteriores de este parser no llevan el
    # nombre de la competicion -se quedaron con League a null- y en la tarjeta
    # del H2H eso sale sin liga. El nombre no esta en la fila, pero si en las
    # de las temporadas recientes, que son de ESTA misma liga: se copia de ahi.
    # Asi no hay que volver a pedirle al proveedor unas temporadas que ya
    # tenemos, que con la clave publica es tirar el dato a la basura.
    _completar_nombre_de_liga(combined_rows)
    return combined_rows


def _completar_nombre_de_liga(rows: list[dict]) -> None:
    """Le pone nombre de competicion a las filas que se quedaron sin el.

    Todas las filas de esta lista son de la MISMA liga, asi que el nombre que
    traiga cualquiera vale para las demas. Sin esto, unas cuantas temporadas de
    Liga F guardadas por una version anterior del parser -con League a null-
    salian en la tarjeta del H2H sin competicion.
    """
    nombre = next(
        (
            str(row.get("League") or row.get("strLeague") or "").strip()
            for row in rows
            if str(row.get("League") or row.get("strLeague") or "").strip()
        ),
        "",
    )
    if not nombre:
        return
    for row in rows:
        if not str(row.get("League") or row.get("strLeague") or "").strip():
            row["League"] = nombre

def _row_division_code(row: dict) -> str:
    """Codigo de division de una fila de football-data.

    csv.DictReader conserva el BOM en la cabecera, y segun como se haya
    decodificado el fichero llega como U+FEFF o como los tres bytes crudos
    (0xEF 0xBB 0xBF) leidos en latin-1. Se ignora cualquier basura delante.
    """
    for key, value in (row or {}).items():
        name = re.sub(r"^[^A-Za-z]+", "", str(key)).strip().lower()
        if name == "div":
            return str(value or "").strip().upper()
    return ""


def _rows_matching_division(rows: list[dict], league_code: str) -> list[dict]:
    """Descarta filas que no pertenecen a la division pedida.

    football-data ha llegado a servir contenido de otra liga bajo la URL de
    una temporada aun no publicada (P1 portugues bajo mmz4281/2627/SP1.csv).
    Fiarse de la URL hace que el resolutor de nombres empareje LEVANTE con
    Gil Vicente y atribuya a un equipo el historial de otro: el pool de
    candidatos tiene que contener solo clubes de la liga correcta.
    """
    expected = str(league_code or "").strip().upper()
    if not expected:
        return list(rows or [])
    filtered = []
    for row in rows or []:
        division = _row_division_code(row)
        # Sin columna Div no se puede verificar; se acepta (fuentes propias).
        if division and division != expected:
            continue
        filtered.append(row)
    return filtered


def fetch_league_history(league_key: str, seasons_back: int | None = None) -> list[dict]:
    league_code = LEAGUE_FOOTBALL_DATA_CODES.get(league_key)
    if league_code:
        combined_rows = []
        for season_code in _recent_season_codes(seasons_back):
            cache_key = f"{league_key}:{season_code}"
            cached = _cache_get(HISTORY_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
            if cached:
                combined_rows.extend(cached)
                continue
            try:
                csv_text = _request_text(_football_data_url(league_code, season_code), timeout=30)
                if "<html" in csv_text.lower():
                    parsed_rows = []
                else:
                    parsed_rows = list(csv.DictReader(io.StringIO(csv_text)))
            except Exception:
                parsed_rows = []
            parsed_rows = _rows_matching_division(parsed_rows, league_code)
            if parsed_rows:
                _cache_set(HISTORY_CACHE, cache_key, parsed_rows)
            else:
                # Guardar el vacio convierte un fallo de un momento -un corte,
                # un limite- en 24 horas sin historico, porque los ciclos
                # siguientes leen el vacio de la cache y ni lo intentan. Si hay
                # copia anterior se sirve aunque haya caducado: un dato de ayer
                # vale muchisimo mas que ninguno.
                parsed_rows = _cache_get(HISTORY_CACHE, cache_key) or []
            combined_rows.extend(parsed_rows)
        # Tambien sobre lo cacheado: neutraliza caches ya contaminadas sin
        # obligar a borrar el fichero a mano.
        return _rows_matching_division(combined_rows, league_code)
    new_league_code = LEAGUE_FOOTBALL_DATA_NEW_CODES.get(league_key)
    if new_league_code:
        cache_key = f"football-data-new:{league_key}:{new_league_code}"
        cached = _cache_get(HISTORY_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
        if cached:
            return cached
        try:
            csv_text = _request_text(_football_data_new_url(new_league_code), timeout=30)
            parsed_rows = _parse_football_data_new_rows(csv_text)
        except Exception:
            parsed_rows = []
        if parsed_rows:
            _cache_set(HISTORY_CACHE, cache_key, parsed_rows)
            return parsed_rows
        # Igual que arriba: el vacio no se cachea, y si hay copia vieja, sirve.
        anterior = _cache_get(HISTORY_CACHE, cache_key) or []
        if anterior:
            return anterior
    # Las competiciones europeas no tienen CSV en football-data, asi que su
    # historico -y con el, el H2H de cualquier cruce de Champions- salia solo de
    # TheSportsDB. Con la clave publica eso son tres temporadas en el mejor de
    # los casos y ninguna eliminatoria, porque el respaldo ronda a ronda se para
    # a las cuatro rondas vacias y las de cuartos en adelante van numeradas
    # 125, 150 y 200. El archivo va primero: cubre desde 2011-12 y trae la
    # competicion escrita, que es lo que la app necesita para etiquetar la
    # tarjeta.
    archivo_uefa = _fetch_openfootball_uefa_history(league_key, seasons_back)
    sportsdb_league_id = _sportsdb_league_id_for_key(league_key)
    if sportsdb_league_id:
        cubiertas = {str(row.get("SeasonCode") or "") for row in archivo_uefa}
        cubiertas.discard("")
        return archivo_uefa + _fetch_sportsdb_league_history(
            league_key,
            sportsdb_league_id,
            seasons_back,
            saltar_temporadas=cubiertas,
        )
    return archivo_uefa


def _row_matches_season(row: dict, season_code: str) -> bool:
    row_season = str(row.get("SeasonCode", "")).strip()
    if row_season:
        return row_season == season_code
    parsed_date = _parse_match_date(str(row.get("Date", "")).strip())
    return bool(parsed_date and _season_code_for(parsed_date) == season_code)


def _row_parsed_date(row: dict) -> datetime | None:
    parsed = _parse_match_date(str(row.get("Date", "")).strip())
    if parsed:
        return parsed
    return _parse_iso_datetime(str(row.get("_parsed_date", "")).strip())


def _completed_rows_before_kickoff(rows: list[dict], kickoff_dt: datetime | None) -> list[dict]:
    completed = []
    for row in rows:
        parsed_date = _row_parsed_date(row)
        if not parsed_date:
            continue
        if kickoff_dt and parsed_date >= kickoff_dt:
            continue
        if row.get("FTR") not in {"H", "D", "A"}:
            continue
        enriched = dict(row)
        enriched["_parsed_date"] = parsed_date.isoformat()
        completed.append(enriched)
    completed.sort(key=lambda item: item["_parsed_date"])
    return completed


def _season_rows(rows: list[dict], season_code: str) -> list[dict]:
    seasonal = []
    for row in rows:
        parsed_date = _row_parsed_date(row)
        if not parsed_date:
            continue
        if not _row_matches_season(row, season_code):
            continue
        enriched = dict(row)
        enriched["_parsed_date"] = parsed_date.isoformat()
        seasonal.append(enriched)
    seasonal.sort(key=lambda item: item["_parsed_date"])
    return seasonal


_PALABRAS_VACIAS_CLUB = {
    "de", "del", "la", "el", "los", "las", "club", "cf", "cd", "sd", "ud",
    "fc", "sad", "afc", "cp", "ca", "fk", "sk", "if", "bk", "ik", "aif",
    # "Sarpsborg 08" y "Sarpsborg FK" son el mismo club: el ano de fundacion
    # no distingue a nadie.
    "08", "04", "05", "96", "1899", "1900",
}


_LETRAS_NORDICAS = str.maketrans({
    "ø": "o", "Ø": "O", "æ": "ae", "Æ": "AE", "å": "a", "Å": "A",
    "ö": "o", "Ö": "O", "ä": "a", "Ä": "A", "ð": "d", "þ": "th",
})


def _tokens_de_club(nombre: str) -> list[str]:
    crudo = str(nombre or "").translate(_LETRAS_NORDICAS)
    texto = _normalize_ascii(_sin_marca_femenina(crudo)).lower()
    texto = re.sub(r"[^a-z0-9 ]", " ", texto)
    return [t for t in texto.split() if t and t not in _PALABRAS_VACIAS_CLUB]


def _es_el_mismo_club(pedido: str, candidato: str) -> bool:
    """Si los dos nombres pueden ser el mismo club, mas alla de parecerse.

    Parecerse no basta y la diferencia no es teorica: "BARCELONA (F)" y
    "Badalona Women" puntuan alto por solapamiento de letras, y "R.MADRID (F)"
    y "Atletico Madrid Femenino" comparten la mitad del nombre. Cuando el club
    correcto no esta en el historico -recien ascendido, arranque de temporada-,
    el comparador elegia a ese vecino y le colgaba su clasificacion al informe.

    La regla: cada palabra del boleto tiene que ser el principio de alguna
    palabra del candidato, o sus iniciales. Asi "SEVILLA (F)" encuentra a
    "Sevilla Women" y "AT.MADRID (F)" a "Atletico Madrid Femenino", pero
    ninguno alcanza al del al lado.
    """
    def _cabe_en(unos: list[str], otros: list[str]) -> bool:
        """Cada palabra de `unos` encaja con alguna de `otros`."""
        if not unos or not otros:
            return False
        iniciales = "".join(t[0] for t in otros)

        def casa(token: str) -> bool:
            # Una sigla corta -"LP" de "Las Planas"- no es prefijo de nada.
            if len(token) <= 2 and iniciales.startswith(token):
                return True
            # Y una de tres, solo si son EXACTAMENTE las iniciales: "PSG" es
            # Paris Saint Germain. Con prefijo se abriria demasiado.
            if len(token) == 3 and len(otros) >= 2 and token == iniciales:
                return True
            # Que el candidato tenga una palabra corta -la "B" de un filial, el
            # "CE" de "CE Sabadell"- no la convierte en el principio de nada:
            # asi "Burgos CF" encajaba en "Celta B" ("B" -> "Burgos") y
            # "Sabadell FC" en "Ceuta" ("CE" -> "Ceuta"), y Burgos, Sabadell y
            # R.Sociedad B salian ambiguos y sin clasificacion. Las abreviaturas
            # del boleto -"R." de Real, "AT." de Atletico- van en el otro
            # sentido y siguen valiendo.
            return any(
                c.startswith(token) or (len(c) >= 3 and token.startswith(c))
                for c in otros
            )

        return all(casa(t) for t in unos)

    tp = _tokens_de_club(_canonical_team_name(str(pedido or "")) or str(pedido or ""))
    tc = _tokens_de_club(_canonical_team_name(str(candidato or "")) or str(candidato or ""))
    # En los dos sentidos, porque las fuentes acortan hacia lados distintos: el
    # boleto escribe "SEVILLA (F)" y el proveedor "Sevilla Women", pero
    # football-data escribe "Sociedad" por "Real Sociedad".
    #
    # Que "Levante" encaje tanto en el Levante UD como en el Levante Las Planas
    # no se arregla aqui: se arregla en quien elige, descartando cuando encajan
    # varios. Una regla lexica que intente distinguirlos acaba rompiendo
    # "Celta" / "Celta Vigo", que si son el mismo.
    return _cabe_en(tp, tc) or _cabe_en(tc, tp)


def _resolve_csv_team_name(
    team_name: str,
    rows: list[dict],
    filas_de_su_categoria: bool = False,
    umbral: float = 0.33,
    exacto: bool = False,
    exigir_mismo_club: bool = True,
) -> str:
    """Encuentra al equipo dentro de un historico.

    `filas_de_su_categoria` lo pone quien sabe de que liga salen las filas. Si
    la liga ya esta verificada -solo se carga historico femenino para un cruce
    femenino-, filtrar ademas por el nombre sobra y hace daño: en la Liga F
    juegan el Madrid CFF, el Logroño United o el Alaves Gloriosas, que no llevan
    ninguna marca en el nombre y se quedarian fuera de su propia tabla.
    """
    categoria = None if filas_de_su_categoria else _categoria_por_nombre(team_name)
    options = sorted(
        {
            str(row.get("HomeTeam", "")).strip()
            for row in rows
            if str(row.get("HomeTeam", "")).strip()
        }
        | {
            str(row.get("AwayTeam", "")).strip()
            for row in rows
            if str(row.get("AwayTeam", "")).strip()
        }
    )
    if categoria == "female":
        options = [op for op in options if _parece_femenino(op)]
    elif categoria == "male":
        options = [op for op in options if not _parece_femenino(op)]
    if not options:
        return team_name

    if exacto:
        # Cuando el nombre pedido y el historico salen del MISMO proveedor no hay
        # nada que adivinar: o esta tal cual, o no esta. Parecerse no basta,
        # porque "Real Madrid" y "Real Sociedad" comparten palabra y el
        # comparador por solapamiento los da por el mismo equipo.
        pedido_norm = _normalize_team_name(team_name)
        for candidato in options:
            if _normalize_team_name(candidato) == pedido_norm:
                return candidato
        return team_name

    # La palabra de categoria se quita en los DOS lados. Si no, la comparten
    # todos y lo inflan todo: "Real Madrid Femenino" contra "Granada Femenino"
    # puntuaba 0.72 solo por ese "Femenino" comun.
    pedido = {team_name, _sin_marca_femenina(team_name)}

    def parecido(candidato: str) -> float:
        candidatos = {candidato, _sin_marca_femenina(candidato)}
        return max(
            _team_similarity_score(p, c)
            for p in pedido if p
            for c in candidatos if c
        )

    if exigir_mismo_club:
        # Antes de puntuar, fuera los que no pueden ser el mismo club. Si no
        # queda ninguno el partido se queda sin historico, que es lo correcto:
        # el dato falso del vecino llegaba al informe como si fuera suyo.
        compatibles = [op for op in options if _es_el_mismo_club(team_name, op)]
        if not compatibles:
            return team_name
        # Si encajan varios clubes distintos, el nombre es ambiguo y elegir
        # seria adivinar: "Levante" encaja en el Levante UD y en el Levante Las
        # Planas, y son equipos diferentes. Sin resolver es correcto; escoger
        # uno al azar es lo que metia datos de otro club en el informe.
        distintos = {_norm_persona(_canonical_team_name(op)) for op in compatibles}
        if len(distintos) > 1:
            print(
                f"[equipo] {team_name!r} encaja con {sorted(set(compatibles))[:4]}: "
                "ambiguo, se deja sin resolver"
            )
            return team_name
        options = compatibles

    best = max(options, key=parecido)
    # Por debajo del umbral se devuelve el nombre original y el partido se queda
    # sin historico. Es lo correcto: antes, no encontrar al equipo significaba
    # devolver OTRO club -"Real Madrid Femenino" acababa siendo la Real Sociedad-
    # y ese dato falso llegaba al informe como si fuera suyo.
    return best if parecido(best) >= umbral else team_name


def _points_from_result(result: str, home: bool) -> int:
    if result == "D":
        return 1
    if result == "H":
        return 3 if home else 0
    if result == "A":
        return 0 if home else 3
    return 0


def _recent_form_metrics(rows: list[dict], team_name: str, last_n: int = 5) -> dict:
    recent = [row for row in rows if row.get("HomeTeam") == team_name or row.get("AwayTeam") == team_name]
    recent = recent[-last_n:]
    if not recent:
        return {}
    form = []
    points = goals_for = goals_against = clean_sheets = 0
    for row in recent:
        home = row.get("HomeTeam") == team_name
        result = row.get("FTR", "")
        goals_scored = int(row.get("FTHG", 0) if home else row.get("FTAG", 0) or 0)
        goals_allowed = int(row.get("FTAG", 0) if home else row.get("FTHG", 0) or 0)
        points += _points_from_result(result, home)
        goals_for += goals_scored
        goals_against += goals_allowed
        clean_sheets += 1 if goals_allowed == 0 else 0
        if result == "D":
            form.append("D")
        elif (result == "H" and home) or (result == "A" and not home):
            form.append("W")
        else:
            form.append("L")
    return {
        "matches": len(recent),
        "form": "".join(form),
        "points": points,
        "points_per_game": round(points / len(recent), 2),
        "goals_for": goals_for,
        "goals_against": goals_against,
        "avg_goals_for": round(goals_for / len(recent), 2),
        "avg_goals_against": round(goals_against / len(recent), 2),
        "clean_sheets": clean_sheets,
    }


def _rolling_team_metrics(rows: list[dict], team_name: str, windows: tuple[int, ...] = (5, 10, 15)) -> dict:
    relevant = [row for row in rows if row.get("HomeTeam") == team_name or row.get("AwayTeam") == team_name]
    metrics = {}
    for window in windows:
        sample = relevant[-window:]
        if not sample:
            metrics[str(window)] = {}
            continue
        goals_for = goals_against = shots_for = shots_against = shots_on_target_for = shots_on_target_against = 0
        valid_shots = valid_sot = 0
        for row in sample:
            is_home = row.get("HomeTeam") == team_name
            gf = int(row.get("FTHG", 0) if is_home else row.get("FTAG", 0) or 0)
            ga = int(row.get("FTAG", 0) if is_home else row.get("FTHG", 0) or 0)
            goals_for += gf
            goals_against += ga
            sf = row.get("HS" if is_home else "AS")
            sa = row.get("AS" if is_home else "HS")
            sotf = row.get("HST" if is_home else "AST")
            sota = row.get("AST" if is_home else "HST")
            if str(sf or "").strip() and str(sa or "").strip():
                shots_for += int(float(sf or 0))
                shots_against += int(float(sa or 0))
                valid_shots += 1
            if str(sotf or "").strip() and str(sota or "").strip():
                shots_on_target_for += int(float(sotf or 0))
                shots_on_target_against += int(float(sota or 0))
                valid_sot += 1
        metrics[str(window)] = {
            "matches": len(sample),
            "avg_goals_for": round(goals_for / len(sample), 2),
            "avg_goals_against": round(goals_against / len(sample), 2),
            "avg_shots_for": round(shots_for / valid_shots, 2) if valid_shots else None,
            "avg_shots_against": round(shots_against / valid_shots, 2) if valid_shots else None,
            "avg_shots_on_target_for": round(shots_on_target_for / valid_sot, 2) if valid_sot else None,
            "avg_shots_on_target_against": round(shots_on_target_against / valid_sot, 2) if valid_sot else None,
        }
    return metrics


def _result_streak(rows: list[dict], team_name: str, last_n: int = 5) -> dict:
    recent = [row for row in rows if row.get("HomeTeam") == team_name or row.get("AwayTeam") == team_name][-last_n:]
    if not recent:
        return {}
    sequence = []
    for row in recent:
        is_home = row.get("HomeTeam") == team_name
        result = row.get("FTR", "")
        if result == "D":
            sequence.append("D")
        elif (result == "H" and is_home) or (result == "A" and not is_home):
            sequence.append("W")
        else:
            sequence.append("L")
    tail = "".join(sequence[-3:])
    if tail.endswith("LLL") or tail.endswith("LL"):
        morale = "low"
    elif tail.endswith("WWW") or tail.endswith("WW"):
        morale = "high"
    else:
        morale = "neutral"
    return {"sequence": "".join(sequence), "morale": morale}


def _elo_ratings(rows: list[dict], base_rating: float = 1500.0, k_factor: float = 22.0) -> dict:
    ratings: dict[str, float] = {}
    ordered = sorted(
        [row for row in rows if row.get("FTR") in {"H", "D", "A"}],
        key=lambda item: item.get("_parsed_date", ""),
    )
    for row in ordered:
        home_team = str(row.get("HomeTeam", "")).strip()
        away_team = str(row.get("AwayTeam", "")).strip()
        if not home_team or not away_team:
            continue
        home_rating = ratings.get(home_team, base_rating)
        away_rating = ratings.get(away_team, base_rating)
        expected_home = 1.0 / (1.0 + 10 ** ((away_rating - home_rating) / 400))
        expected_away = 1.0 - expected_home
        result = row.get("FTR")
        actual_home = 1.0 if result == "H" else (0.5 if result == "D" else 0.0)
        actual_away = 1.0 - actual_home
        ratings[home_team] = round(home_rating + k_factor * (actual_home - expected_home), 2)
        ratings[away_team] = round(away_rating + k_factor * (actual_away - expected_away), 2)
    return ratings


def _future_schedule_difficulty(fixtures: list[dict]) -> dict:
    if not fixtures:
        return {
            "matches": 0,
            "difficulty_index": 0.0,
            "avg_opponent_position": None,
            "top4_matches": 0,
            "top6_matches": 0,
            "top8_matches": 0,
            "hard_opponents": [],
            "label": "low",
        }
    total = 0.0
    positions = []
    top4_matches = 0
    top6_matches = 0
    top8_matches = 0
    hard_opponents = []
    for index, fixture in enumerate(fixtures):
        opponent_position = fixture.get("opponent_position")
        weight = max(0.7, 1.25 - index * 0.12)
        if opponent_position:
            opponent_position = int(opponent_position)
            positions.append(opponent_position)
            total += max(0.0, 22 - float(opponent_position)) * weight
            if opponent_position <= 4:
                top4_matches += 1
            if opponent_position <= 6:
                top6_matches += 1
            if opponent_position <= 8:
                top8_matches += 1
                hard_opponents.append(str(fixture.get("opponent", "")).strip())
        else:
            total += 8.0 * weight
    difficulty = round(min(100.0, (total / max(1, len(fixtures))) * 5.8), 2)
    avg_position = round(sum(positions) / len(positions), 2) if positions else None
    label = "critical" if difficulty >= 72 or top8_matches >= 4 else (
        "high" if difficulty >= 58 or top6_matches >= 3 else (
            "medium" if difficulty >= 40 or top8_matches >= 2 else "low"
        )
    )
    return {
        "matches": len(fixtures),
        "difficulty_index": difficulty,
        "avg_opponent_position": avg_position,
        "top4_matches": top4_matches,
        "top6_matches": top6_matches,
        "top8_matches": top8_matches,
        "hard_opponents": hard_opponents[:6],
        "label": label,
    }


def _fixture_richness_score(fixture: dict) -> int:
    score = 0
    if fixture.get("opponent_position") is not None:
        score += 3
    if fixture.get("opponent_points") is not None:
        score += 2
    if fixture.get("round"):
        score += 2
    if fixture.get("league"):
        score += 1
    source = str(fixture.get("source", "")).strip()
    if source == "odds-feed":
        score += 3
    elif source == "sportsdb-rounds":
        score += 2
    elif source == "espn-fixtures":
        score += 1
    return score


def _same_future_fixture(left: dict, right: dict) -> bool:
    if str(left.get("venue", "")).strip() != str(right.get("venue", "")).strip():
        return False
    if _team_similarity_score(str(left.get("opponent", "")), str(right.get("opponent", ""))) < 0.9:
        return False
    left_dt = _parse_iso_datetime(str(left.get("kickoff", "")).strip())
    right_dt = _parse_iso_datetime(str(right.get("kickoff", "")).strip())
    if left_dt and right_dt:
        if abs((left_dt - right_dt).total_seconds()) <= 36 * 3600:
            return True
    return str(left.get("date", "")).strip() and str(left.get("date", "")).strip() == str(
        right.get("date", "")
    ).strip()


def _pressure_index(team_row: dict, relegation: dict, future_difficulty: dict) -> dict:
    if not team_row:
        return {}
    # La presion se calcula sobre puesto y distancia al descenso. Si la tabla
    # todavia no es fiable, _relegation_context lo marca y aqui no hay nada
    # que medir: mejor no emitir indice que emitir uno inventado.
    if isinstance(relegation, dict) and relegation.get("available") is False:
        return {
            "available": False,
            "sample_regime": relegation.get("sample_regime"),
            "reason": relegation.get("reason", ""),
        }
    position = int(team_row.get("position", 0) or 0)
    points = int(team_row.get("points", 0) or 0)
    gap_to_drop = relegation.get("gap_to_drop_zone")
    difficulty = float(future_difficulty.get("difficulty_index", 0.0) or 0.0)
    hard_window = int(future_difficulty.get("top8_matches", 0) or 0)
    position_pressure = max(0.0, 100.0 - min(100.0, position * 4.0))
    points_pressure = max(0.0, 40.0 - points * 0.6)
    if gap_to_drop is None:
        relegation_pressure = 25.0
    else:
        relegation_pressure = max(0.0, 55.0 - (float(gap_to_drop) * 12.0))
    schedule_pressure = difficulty * 0.24 + hard_window * 4.5
    score = round(
        min(
            100.0,
            position_pressure * 0.26
            + points_pressure * 0.12
            + relegation_pressure * 0.34
            + schedule_pressure,
        ),
        2,
    )
    label = "critical" if score >= 75 else ("high" if score >= 55 else ("medium" if score >= 35 else "low"))
    return {
        "score": score,
        "label": label,
        "future_difficulty": difficulty,
        "hard_window_matches": hard_window,
        "gap_to_drop_zone": gap_to_drop,
    }


def _fatigue_index(days_since_last_match: int | None, recent_match_count: int, distance_km: float | None) -> dict:
    rest_component = 45.0 if days_since_last_match is None else max(0.0, 50.0 - (days_since_last_match * 8.0))
    density_component = min(35.0, float(recent_match_count) * 9.0)
    travel_component = min(25.0, (float(distance_km or 0.0) / 1000.0) * 25.0)
    score = round(min(100.0, rest_component + density_component + travel_component), 2)
    label = "high" if score >= 70 else ("medium" if score >= 40 else "low")
    return {"score": score, "label": label}


def _table_snapshot(rows: list[dict]) -> dict:
    table = {}
    for row in rows:
        home_team = str(row.get("HomeTeam", "")).strip()
        away_team = str(row.get("AwayTeam", "")).strip()
        if not home_team or not away_team:
            continue
        home_goals = int(row.get("FTHG", 0) or 0)
        away_goals = int(row.get("FTAG", 0) or 0)
        result = row.get("FTR", "")
        for team in [home_team, away_team]:
            table.setdefault(
                team,
                {
                    "team": team,
                    "played": 0,
                    "points": 0,
                    "goals_for": 0,
                    "goals_against": 0,
                    "goal_diff": 0,
                },
            )
        table[home_team]["played"] += 1
        table[away_team]["played"] += 1
        table[home_team]["goals_for"] += home_goals
        table[home_team]["goals_against"] += away_goals
        table[away_team]["goals_for"] += away_goals
        table[away_team]["goals_against"] += home_goals
        table[home_team]["goal_diff"] = table[home_team]["goals_for"] - table[home_team]["goals_against"]
        table[away_team]["goal_diff"] = table[away_team]["goals_for"] - table[away_team]["goals_against"]
        table[home_team]["points"] += _points_from_result(result, True)
        table[away_team]["points"] += _points_from_result(result, False)

    ordered = sorted(
        table.values(),
        key=lambda row: (-row["points"], -row["goal_diff"], -row["goals_for"], row["team"]),
    )
    if _division_de_las_filas(rows) in DIVISIONES_CON_DESEMPATE_DIRECTO:
        ordered = _desempatar_por_enfrentamiento_directo(ordered, rows)
    positions = {}
    for position, row in enumerate(ordered, start=1):
        enriched = dict(row)
        enriched["position"] = position
        positions[row["team"]] = enriched
    return positions


# En LaLiga (y en Segunda) un empate a puntos NO se resuelve por la diferencia
# de goles general sino por los partidos entre los empatados, siempre que se
# hayan jugado todos. La tabla final 25/26 tenia a Osasuna, Mallorca y Levante
# con 42 puntos: por diferencia general salia Mallorca 17o y el feed decia
# "descendido: 17o", un descendido en puesto de salvacion. Con la liguilla
# entre los tres (Levante 7, Osasuna 5, Mallorca 3) Mallorca es 18o.
DIVISIONES_CON_DESEMPATE_DIRECTO = {"SP1", "SP2", "I1", "I2"}


def _division_de_las_filas(rows: list[dict]) -> str:
    """Codigo de division de football-data ("SP1"...) de las filas, o "".

    Filas de otras fuentes (TheSportsDB, openfootball) no traen Div: sin el
    codigo no se aplica ningun desempate especial.
    """
    for row in rows or []:
        if isinstance(row, dict):
            codigo = _row_division_code(row)
            if codigo:
                return codigo
    return ""


def _desempatar_por_enfrentamiento_directo(ordered: list[dict], rows: list[dict]) -> list[dict]:
    """Reordena cada grupo empatado a puntos por la liguilla entre ellos.

    Criterios: puntos entre los empatados, diferencia de goles entre ellos,
    diferencia general y goles a favor. Si falta algun partido entre ellos
    (temporada en curso) se deja el orden por diferencia general, que es lo
    que dice el reglamento mientras no se hayan jugado todos.
    """
    resultado: list[dict] = []
    i = 0
    while i < len(ordered):
        j = i
        while j < len(ordered) and ordered[j]["points"] == ordered[i]["points"]:
            j += 1
        grupo = ordered[i:j]
        if len(grupo) > 1:
            grupo = _ordenar_grupo_empatado(grupo, rows)
        resultado.extend(grupo)
        i = j
    return resultado


def _ordenar_grupo_empatado(grupo: list[dict], rows: list[dict]) -> list[dict]:
    equipos = {row["team"] for row in grupo}
    mini = {team: {"pts": 0, "gd": 0} for team in equipos}
    jugados = set()
    for row in rows or []:
        local = str(row.get("HomeTeam", "")).strip()
        visitante = str(row.get("AwayTeam", "")).strip()
        if local not in equipos or visitante not in equipos or local == visitante:
            continue
        try:
            gl = int(row.get("FTHG", 0) or 0)
            gv = int(row.get("FTAG", 0) or 0)
        except (TypeError, ValueError):
            continue
        jugados.add((local, visitante))
        mini[local]["gd"] += gl - gv
        mini[visitante]["gd"] += gv - gl
        if gl > gv:
            mini[local]["pts"] += 3
        elif gl < gv:
            mini[visitante]["pts"] += 3
        else:
            mini[local]["pts"] += 1
            mini[visitante]["pts"] += 1
    necesarios = {(a, b) for a in equipos for b in equipos if a != b}
    if not necesarios.issubset(jugados):
        return grupo
    return sorted(
        grupo,
        key=lambda row: (
            -mini[row["team"]]["pts"],
            -mini[row["team"]]["gd"],
            -row["goal_diff"],
            -row["goals_for"],
            row["team"],
        ),
    )


def _table_quality_snapshot(
    table: dict,
    home_team: str,
    away_team: str,
    league_key: str = "",
) -> dict:
    """Si la tabla vale para comparar a estos dos equipos.

    `table` es la tabla en la que compiten: la de la liga o, en una competicion
    por grupos, solo las filas de su grupo (scope "group"), que son tres o
    cuatro. Exigir ocho equipos dejaba fuera todos los de Nations League.
    """
    de_grupo = bool(table) and all(row.get("scope") == "group" for row in table.values())
    minimo_equipos = 3 if de_grupo else 8
    played_values = sorted(
        int(row.get("played", 0) or 0)
        for row in table.values()
        if int(row.get("played", 0) or 0) > 0
    )
    if not played_values:
        return {
            "valid": False,
            "reason": "tabla vacia",
            "sample_regime": "preseason",
            "positions_usable": False,
            "objectives_usable": False,
        }
    middle = len(played_values) // 2
    if len(played_values) % 2:
        median_played = float(played_values[middle])
    else:
        median_played = (played_values[middle - 1] + played_values[middle]) / 2.0


    def _jugados(equipo: str) -> int:
        # El nombre del partido y el de la tabla vienen de fuentes distintas:
        # "Borussia Dortmund" / "Dortmund", "PSG" / "Paris Saint-Germain". Con
        # el nombre exacto salian 0 jugados con el puesto a la vista (J24).
        fila = table.get(equipo) or (
            _espn_fila_de(table, [equipo, _canonical_team_name(equipo)], _similitud_espn) if equipo else {}
        )
        return int(fila.get("played", 0) or 0)

    home_played = _jugados(home_team)
    away_played = _jugados(away_team)
    minimum_expected = max(1, int(median_played) - 2)
    valid = bool(
        len(table) >= minimo_equipos
        and home_played >= minimum_expected
        and away_played >= minimum_expected
    )
    reliability = (
        _fiabilidad_de_grupo(table) if de_grupo else _table_reliability(table, league_key=league_key)
    )
    return {
        "valid": valid,
        "teams": len(table),
        "median_played": median_played,
        "minimum_expected": minimum_expected,
        "home_played": home_played,
        "away_played": away_played,
        "reason": "" if valid else "muestra de tabla incompleta para uno o ambos equipos",
        # `valid` solo mira si ambos equipos han jugado lo mismo que el resto;
        # da por buena una tabla de una jornada. El regimen dice si esa tabla
        # significa algo.
        "sample_regime": reliability.get("regime"),
        "positions_usable": reliability.get("positions_usable"),
        "objectives_usable": reliability.get("objectives_usable"),
        "sample_reason": reliability.get("reason", ""),
    }


def _is_non_domestic_competition(league_key: object) -> bool:
    key = _canonical_league_key(league_key)
    if not key:
        return False
    if key in NON_DOMESTIC_LEAGUE_KEYS:
        return True
    lowered = key.lower()
    if any(
        token in lowered
        for token in (
            "uefa",
            "champions",
            "europa",
            "conference",
            "world_cup",
            "friendly",
            "copa_america",
            "nations",
        )
    ):
        return True
    sportsdb_id = _sportsdb_league_id_for_key(key)
    if sportsdb_id in NON_DOMESTIC_SPORTSDB_IDS:
        return True
    if key.startswith("sportsdb_") and key.split("_", 1)[-1] in NON_DOMESTIC_SPORTSDB_IDS:
        return True
    return False


def _domestic_league_key_from_team_api(team_api: dict | None, match_league_key: str = "") -> str:
    """Liga doméstica del club (LaLiga, Ligue 1...), nunca la UCL del partido."""
    payload = team_api or {}
    inferred = _infer_league_key_from_sportsdb(payload)
    if inferred and not _is_non_domestic_competition(inferred):
        return inferred
    dynamic = _dynamic_league_key_from_sportsdb(payload)
    if dynamic and not _is_non_domestic_competition(dynamic):
        return dynamic
    match_key = _canonical_league_key(match_league_key)
    if match_key and not _is_non_domestic_competition(match_key):
        return match_key
    return ""


def _row_is_h2h(row: dict, home_team: str, away_team: str, threshold: float = 0.72) -> bool:
    row_home = str(row.get("HomeTeam") or "")
    row_away = str(row.get("AwayTeam") or "")
    if not row_home or not row_away:
        return False

    def _es_el_cruce(fila: str, buscado: str) -> bool:
        # Parecerse por letras no basta cuando el pozo de nombres es toda
        # Europa: "Manchester City" y "Manchester United" puntuan 0.81, y
        # "Leicester City" 0.76. Asi es como el H2H de OPORTO - MAN.CITY se
        # llenaba de partidos contra el Leicester. La misma regla de identidad
        # que ya usa el resolutor de nombres decide aqui: ademas de parecerse,
        # tienen que poder ser el mismo club.
        return (
            _team_similarity_score(fila, buscado) >= threshold
            and _es_el_mismo_club(fila, buscado)
        )

    direct = _es_el_cruce(row_home, home_team) and _es_el_cruce(row_away, away_team)
    swapped = _es_el_cruce(row_home, away_team) and _es_el_cruce(row_away, home_team)
    return direct or swapped


def _h2h_iso_date(row: dict) -> str:
    parsed = _row_parsed_date(row)
    if parsed:
        return parsed.strftime("%Y-%m-%d")
    return str(row.get("Date") or "").strip()


def _h2h_search_names(team_name: str) -> list[str]:
    """Nombres con los que TheSportsDB encuentra el cruce.

    OPORTO y MAN.CITY no coinciden con "FC Porto vs Manchester City". Un
    token corto (Porto, Inter) necesita el prefijo societario; si no, el
    buscador devuelve solo el partido de hoy y el H2H de 2020 no existe.
    """
    names: list[str] = []

    def add(value: object) -> None:
        text = str(value or "").strip()
        if text and text not in names:
            names.append(text)

    add(team_name)
    add(_canonical_team_name(team_name))
    expanded = _expand_lae_prefixes(_normalize_team_name(team_name))
    if expanded:
        add(expanded.title())
        add(expanded)
    tokens = _normalize_team_name(_canonical_team_name(team_name) or team_name).split()
    if len(tokens) == 1:
        token = tokens[0]
        if token == "porto":
            add("FC Porto")
            add("Porto")
        elif token == "inter":
            add("Inter Milan")
        elif token == "milan":
            add("AC Milan")
        else:
            add(f"FC {token.title()}")
    return names


def fetch_the_sportsdb_h2h_events(home_team: str, away_team: str) -> list[dict]:
    """Cruces históricos entre dos equipos, todas las competiciones."""
    cache_key = f"h2h_events_v2:{_normalize_team_name(home_team)}:{_normalize_team_name(away_team)}"
    cached = _cache_get(THESPORTSDB_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
    if cached:
        return list(cached)
    rows: list[dict] = []
    seen: set[tuple] = set()
    queries: list[str] = []
    for home in _h2h_search_names(home_team)[:3]:
        for away in _h2h_search_names(away_team)[:3]:
            for query in (f"{home} vs {away}", f"{away} vs {home}"):
                if query not in queries:
                    queries.append(query)
    for query in queries[:8]:
        # Ocho consultas por partido, quince partidos, dos segundos de freno
        # cada una: esta era la llamada que dejaba el ciclo sin terminar noches
        # enteras (5 al 8 de octubre de 2026, hasta 24 h sin publicar). El
        # volcado del proceso colgado siempre caia aqui, en _esperar_turno.
        #
        # No consumia cupo ni miraba el estado del proveedor, asi que ninguno de
        # los topes del ciclo la frenaba. Ahora para en seco cuando el proveedor
        # esta caido o cuando se acaba el cupo del ciclo, y se sirve lo que haya
        # reunido hasta ese momento.
        if _sportsdb_degradado() or not _sportsdb_hay_cupo(SPORTSDB_RESERVA_LIGAS):
            break
        try:
            _frenar_sportsdb()
            data = _request_json(
                THESPORTSDB_SEARCH_EVENTS_URL,
                params={"e": query},
                timeout=20,
            )
        except Exception:
            data = {}
        events = (data or {}).get("event") or []
        if not isinstance(events, list):
            continue
        for event in events:
            if not isinstance(event, dict):
                continue
            season = str(event.get("strSeason") or "")
            row = _sportsdb_event_to_history_row(event, season)
            if not _row_is_h2h(row, home_team, away_team):
                continue
            key = (row.get("Date"), row.get("HomeTeam"), row.get("AwayTeam"), row.get("FTHG"), row.get("FTAG"))
            if key in seen:
                continue
            seen.add(key)
            row["League"] = str(event.get("strLeague") or "").strip()
            row["Source"] = "TheSportsDB-H2H"
            rows.append(row)
    if rows:
        _cache_set(THESPORTSDB_CACHE, cache_key, rows)
    return rows


def _ensure_league_history(histories: dict, league_key: str) -> list[dict]:
    key = _canonical_league_key(league_key)
    if not key:
        return []
    if key not in histories:
        histories[key] = fetch_league_history(key)
    return histories.get(key) or []


def _cup_history_needs_domestic_fill(match: dict) -> bool:
    if not _is_non_domestic_competition((match or {}).get("league")):
        return False
    history = (match or {}).get("history_context") or {}
    home = history.get("home") or {}
    away = history.get("away") or {}
    if not ((home.get("recent_all") or {}).get("form")):
        return True
    if not ((away.get("recent_all") or {}).get("form")):
        return True
    if not ((home.get("table") or {}).get("position")):
        return True
    if not ((away.get("table") or {}).get("position")):
        return True
    return False


def _history_row_is_domestic_league(row: dict, domestic_league_id: str = "") -> bool:
    inferred = _infer_league_key_from_sportsdb(row)
    if inferred and _is_non_domestic_competition(inferred):
        return False
    league_name = str(row.get("strLeague") or row.get("League") or "").lower()
    if any(token in league_name for token in ("champions", "europa", "conference", "friendly", "amistoso")):
        return False
    row_id = str(row.get("idLeague") or "").strip()
    if domestic_league_id and row_id and row_id != str(domestic_league_id):
        return False
    return True


def fetch_the_sportsdb_last_events(team_id: str) -> list[dict]:
    if not team_id:
        return []
    cache_key = f"sportsdb_last:v1:{team_id}"
    cached = _cache_get(HISTORY_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
    if cached:
        return list(cached)
    vieja = _cache_get(HISTORY_CACHE, cache_key) or []
    # Sin comprobar el cupo a proposito: esta llamada y la de la clasificacion
    # son las pocas que de verdad valen, y desde 33ade7d se piden aunque la
    # busqueda de nombres haya vaciado el cupo del ciclo (si no, un 429 dejaba a
    # Bayern y Shakhtar sin racha ni puesto). Caido el proveedor es otra cosa:
    # ahi no hay nada que esperar, solo turno.
    if _sportsdb_degradado():
        return list(vieja)
    try:
        _frenar_sportsdb()
        data = _request_json(THESPORTSDB_EVENTS_LAST_URL, params={"id": team_id}, timeout=20)
    except Exception as exc:
        _avisar_sportsdb(f"[sportsdb] eventslast {team_id}: {exc}", exc)
        return list(vieja)
    events = (data or {}).get("results") or (data or {}).get("events") or []
    payload = events if isinstance(events, list) else []
    if payload:
        _cache_set(HISTORY_CACHE, cache_key, payload)
    return payload


def fetch_the_sportsdb_lookup_table(league_id: str, season_label: str) -> list[dict]:
    """Clasificacion de una liga, o lo ultimo que guardamos de ella.

    Esta es la consulta que mas se repite -una por liga y etiqueta de
    temporada- y la que colgo al worker cuatro dias seguidos (5, 6, 7 y 8 de
    octubre de 2026): 10, 14, 16 y 24 horas sin publicar. Cuando el proveedor
    nos corta no devuelve 429 sino un 200 con 0 bytes, asi que nada lo tomaba
    por averia y el worker seguia pidiendo la siguiente tabla, con dos segundos
    de freno cada una, hasta no terminar el ciclo jamas.

    El contador es de esta llamada y de este ciclo a proposito: fiarlo a la
    racha del cliente no funciono porque entre dos tablas vacias se cuela
    alguna respuesta buena de otro endpoint y la racha se reinicia.
    """
    global _FALLOS_TABLA_CICLO
    if not league_id or not season_label:
        return []
    cache_key = f"sportsdb_table:v1:{league_id}:{season_label}"
    cached = _cache_get(HISTORY_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
    if cached:
        return list(cached)
    vieja = _cache_get(HISTORY_CACHE, cache_key) or []
    if _FALLOS_TABLA_CICLO >= FALLOS_TABLA_PARA_RENDIRSE:
        return list(vieja)
    # Tampoco mira el cupo, por lo mismo que last_events. El freno de arriba
    # cuenta tablas vacias; este corta cuando el proveedor esta caido, que es
    # cuando pedir solo sirve para hacer cola.
    if _sportsdb_degradado():
        return list(vieja)
    try:
        _frenar_sportsdb()
        data = _request_json(
            THESPORTSDB_LOOKUP_TABLE_URL,
            params={"l": league_id, "s": season_label},
            timeout=20,
        )
    except Exception as exc:
        _FALLOS_TABLA_CICLO += 1
        if _FALLOS_TABLA_CICLO == FALLOS_TABLA_PARA_RENDIRSE:
            print(
                f"[sportsdb] {_FALLOS_TABLA_CICLO} clasificaciones sin respuesta: "
                "no se piden mas en este ciclo, se sirve lo guardado"
            )
        _avisar_sportsdb(f"[sportsdb] lookuptable {league_id} {season_label}: {exc}", exc)
        return list(vieja)
    rows = (data or {}).get("table") or []
    payload = rows if isinstance(rows, list) else []
    if payload:
        _cache_set(HISTORY_CACHE, cache_key, payload)
    return payload


def _lookup_table_to_snapshot(rows: list[dict]) -> dict:
    table = {}
    for row in rows or []:
        team = str(row.get("strTeam") or row.get("name") or "").strip()
        if not team:
            continue
        played = _safe_int(row.get("intPlayed"), 0) or 0
        points = _safe_int(row.get("intPoints"), 0) or 0
        goals_for = _safe_int(row.get("intGoalsFor"), 0) or 0
        goals_against = _safe_int(row.get("intGoalsAgainst"), 0) or 0
        table[team] = {
            "team": team,
            "played": played,
            "points": points,
            "goals_for": goals_for,
            "goals_against": goals_against,
            "goal_diff": goals_for - goals_against,
            "position": _safe_int(row.get("intRank"), None),
            "scope": "domestic",
            "league_name": str(row.get("strLeague") or "").strip(),
        }
    return table


def _sportsdb_domestic_fallback(
    team_name: str,
    team_api: dict | None,
    kickoff_dt: datetime | None,
    league_id_del_partido: str = "",
) -> tuple[list[dict], dict]:
    """Si el CSV domestico no trae filas: ultimos partidos + tabla de SportsDB.

    La liga la manda el partido, no la ficha del equipo. Al Andorra CF
    TheSportsDB lo tiene en la liga andorrana, asi que pidiendo "su" liga salia
    una tabla de otra competicion: 15o con un partido jugado en una jornada
    donde el resto de Segunda llevaba seis. Con la liga del partido se busca su
    fila en la tabla de Segunda, que es donde juega.
    """
    team_api = team_api or {}
    team_id = str(team_api.get("idTeam") or "").strip()
    league_id = str(league_id_del_partido or "").strip() or str(team_api.get("idLeague") or "").strip()
    rows: list[dict] = []
    table = {}
    season = kickoff_dt or datetime.now(timezone.utc)
    season_year = str(season.year if season.month >= 7 else season.year - 1)
    if team_id:
        for event in fetch_the_sportsdb_last_events(team_id):
            row = _sportsdb_event_to_history_row(event, str(event.get("strSeason") or season_year))
            if row.get("HomeTeam") and row.get("AwayTeam") and _history_row_is_domestic_league(row, league_id):
                rows.append(row)
    if league_id:
        for etiqueta in _etiquetas_de_temporada(season_year):
            raw_table = fetch_the_sportsdb_lookup_table(league_id, etiqueta)
            if raw_table:
                table = _lookup_table_to_snapshot(raw_table)
                break
            if _SPORTSDB_CLIENTE.circuito_abierto:
                # La primera etiqueta no fallo por no existir sino porque el
                # proveedor nos limita: la segunda correria la misma suerte.
                break
    return rows, table


def _fill_side_from_sportsdb_if_empty(
    history: dict,
    team_name: str,
    team_api: dict | None,
    kickoff_dt: datetime | None,
    league_key: str,
    scope: str,
    ctx_kwargs: dict | None,
) -> dict:
    if (history.get("recent_all") or {}).get("form") and (history.get("table") or {}).get("position"):
        return history
    # La ficha de TheSportsDB dice en qué liga juega el equipo, y no siempre es
    # la del partido: al Andorra CF lo tiene en la liga andorrana, así que en la
    # jornada 9 se le montó una tabla de otra competición y salió "15º con 1
    # partido jugado" en un Segunda donde va 20º con seis jugados. El informe
    # escribió "Granada y Andorra están 14º y 15º, separados por nada" y montó
    # encima la apuesta más grande del boleto. Mejor sin tabla que con la de
    # otra liga.
    liga_del_equipo = str((team_api or {}).get("idLeague") or "").strip()
    liga_del_partido = str(_sportsdb_league_id_for_key(league_key) or "").strip()
    if liga_del_equipo and liga_del_partido and liga_del_equipo != liga_del_partido:
        # No se descarta el relleno: se pide por la liga del partido, que es la
        # que importa. Lo que no puede pasar es lo de la jornada 9, montar la
        # tabla de la liga andorrana y llamarla clasificación de Segunda.
        print(
            f"[tabla] {team_name}: su ficha es de la liga {liga_del_equipo} y el partido "
            f"es de {league_key} ({liga_del_partido}); se busca en la del partido"
        )

    extra, table_from_api = _sportsdb_domestic_fallback(
        team_name, team_api, kickoff_dt, liga_del_partido
    )
    filled = history
    if extra:
        filled = _team_history_with_scope(extra, team_name, kickoff_dt, league_key, scope, ctx_kwargs) or dict(history or {})
        if not (filled.get("recent_all") or {}).get("form"):
            resolved = filled.get("resolved_name") or team_name
            completed = _completed_rows_before_kickoff(extra, kickoff_dt)
            filled["recent_all"] = _recent_form_metrics(completed, resolved, 5)
            filled["resolved_name"] = resolved
    if table_from_api:
        api_row = _lookup_table_row(table_from_api, team_name) or _lookup_table_row(
            table_from_api, filled.get("resolved_name") or team_name
        )
        if api_row and api_row.get("position"):
            table = dict(api_row)
            table["scope"] = "domestic"
            table["league_key"] = league_key
            table.setdefault("league_name", _league_display_name(league_key, (team_api or {}).get("strLeague")))
            filled = dict(filled or {})
            filled["table"] = table
            filled.setdefault("resolved_name", api_row.get("team") or team_name)
            filled["league_key"] = league_key
            filled["league_name"] = table.get("league_name") or _league_display_name(league_key)
            filled["league_scope"] = "domestic"
    return filled or history


def _team_history_with_scope(
    rows: list[dict],
    team_name: str,
    kickoff_dt: datetime | None,
    league_key: str,
    scope: str,
    ctx_kwargs: dict | None = None,
) -> dict:
    season_code = _league_season_code_for(league_key, kickoff_dt or datetime.now(timezone.utc))
    kwargs = dict(ctx_kwargs or {})
    history = _team_history_context(
        rows, team_name, kickoff_dt, season_code, **kwargs
    )
    if not (history.get("recent_all") or {}).get("form") and rows:
        completed = _completed_rows_before_kickoff(rows, kickoff_dt)
        resolved = (history or {}).get("resolved_name") or _resolve_csv_team_name(
            team_name, completed, **{k: v for k, v in kwargs.items() if k in {
                "filas_de_su_categoria", "umbral", "exacto", "exigir_mismo_club",
            }}
        )
        recent = _recent_form_metrics(completed, resolved, 5)
        if recent:
            history = dict(history or {})
            history["recent_all"] = recent
            history["resolved_name"] = resolved
            if not (history.get("table") or {}).get("position"):
                table = _table_snapshot(completed)
                history["table"] = table.get(resolved) or _lookup_table_row(table, resolved) or history.get("table") or {}
    if not history:
        return history
    history["league_key"] = league_key
    history["league_name"] = _league_display_name(league_key)
    history["league_scope"] = scope
    return history


def _divisiones_hermanas(league_key: str) -> list[str]:
    """Las otras divisiones del mismo pais, para buscar cruces antiguos.

    Solo las que tienen historico propio en football-data: son ficheros que ya
    se descargan y se cachean, asi que esto no gasta cupo de ningun proveedor.
    Fuera de ahi -una liga que solo conoce TheSportsDB- se devuelve vacio a
    proposito, porque cada clave nueva serian peticiones al proveedor.
    """
    clave = _canonical_league_key(league_key)
    pais = LEAGUE_COUNTRY_HINTS.get(clave)
    if not pais or clave not in LEAGUE_FOOTBALL_DATA_CODES:
        return []
    return [
        otra
        for otra, suyo in LEAGUE_COUNTRY_HINTS.items()
        if suyo == pais and otra != clave and otra in LEAGUE_FOOTBALL_DATA_CODES
    ]


def _resolve_domestic_histories_and_h2h(
    *,
    home_team: str,
    away_team: str,
    league_key: str,
    histories: dict,
    home_team_api: dict | None,
    away_team_api: dict | None,
    kickoff_dt: datetime | None,
    home_ctx_kwargs: dict | None = None,
    away_ctx_kwargs: dict | None = None,
) -> tuple[dict, dict, dict]:
    """Tabla y últimos 5 de la liga doméstica de cada equipo; H2H de todo el histórico."""
    home_team_api = _club_api_for_history(home_team, home_team_api)
    away_team_api = _club_api_for_history(away_team, away_team_api)
    home_domestic = _domestic_league_key_from_team_api(home_team_api, league_key)
    away_domestic = _domestic_league_key_from_team_api(away_team_api, league_key)
    # La ficha "conocida" de un club es la del primer equipo: "BARCELONA (F)"
    # sale con la liga 4335 (LaLiga). En un cruce femenino una liga domestica
    # masculina no vale ni para la forma ni para el H2H; se usa la del partido.
    if _parece_femenino(league_key, _league_display_name(league_key)) or _parece_femenino(
        home_team, away_team
    ):
        if home_domestic and not _parece_femenino(home_domestic, _league_display_name(home_domestic)):
            home_domestic = ""
        if away_domestic and not _parece_femenino(away_domestic, _league_display_name(away_domestic)):
            away_domestic = ""
    cup = _is_non_domestic_competition(league_key)
    match_rows = _ensure_league_history(histories, league_key)
    home_rows = _ensure_league_history(histories, home_domestic) if home_domestic else []
    away_rows = _ensure_league_history(histories, away_domestic) if away_domestic else []
    # En copa las filas del partido son Champions/Europa: no sirven para
    # forma ni puesto. Caer ahi es como Bayern sin racha y Bodo 22o de 36.
    if not cup:
        if not home_rows:
            home_rows = match_rows
        if not away_rows:
            away_rows = match_rows
    home_scope = (
        "domestic"
        if home_domestic and not _is_non_domestic_competition(home_domestic)
        else "competition"
    )
    away_scope = (
        "domestic"
        if away_domestic and not _is_non_domestic_competition(away_domestic)
        else "competition"
    )
    home_history = _team_history_with_scope(
        home_rows,
        home_team,
        kickoff_dt,
        home_domestic or league_key,
        home_scope,
        home_ctx_kwargs,
    )
    away_history = _team_history_with_scope(
        away_rows,
        away_team,
        kickoff_dt,
        away_domestic or league_key,
        away_scope,
        away_ctx_kwargs,
    )
    if _is_non_domestic_competition(league_key):
        home_history = _fill_side_from_sportsdb_if_empty(
            home_history or {},
            home_team,
            home_team_api,
            kickoff_dt,
            home_domestic or league_key,
            home_scope,
            home_ctx_kwargs,
        )
        away_history = _fill_side_from_sportsdb_if_empty(
            away_history or {},
            away_team,
            away_team_api,
            kickoff_dt,
            away_domestic or league_key,
            away_scope,
            away_ctx_kwargs,
        )
    h2h_rows: list[dict] = []
    h2h_keys = []
    for key in (league_key, home_domestic, away_domestic):
        canon = _canonical_league_key(key)
        if canon and canon not in h2h_keys:
            h2h_keys.append(canon)
    # Un cruce europeo de clubes puede tener antecedentes en OTRA competicion
    # UEFA: GALATASARAY-BARCELONA (Champions 2026-27) se vio en la Europa
    # League 2021-22 y salia "sin enfrentamientos" porque solo se miraba cl.txt.
    if _canonical_league_key(league_key) in UEFA_CLUBES_H2H_KEYS:
        for clave in UEFA_CLUBES_H2H_KEYS:
            if clave not in h2h_keys:
                h2h_keys.append(clave)
    # Dos equipos pueden haberse cruzado en OTRA division del mismo pais. El
    # Racing y el Alaves se vieron cuatro veces en Segunda -2014, 2015, 2022 y
    # 2023-, pero este ano los dos estan en Primera, asi que preguntando solo
    # por las ligas de hoy el H2H salia vacio. Pasa con cualquier recien
    # ascendido o descendido, que en la quiniela hay siempre.
    for key in list(h2h_keys):
        for hermana in _divisiones_hermanas(key):
            if hermana not in h2h_keys:
                h2h_keys.append(hermana)
    for key in h2h_keys:
        h2h_rows.extend(fetch_league_history(key, seasons_back=H2H_SEASONS_BACK))
    h2h_rows.extend(fetch_the_sportsdb_h2h_events(home_team, away_team))
    if _parece_femenino(home_team, away_team):
        # El archivo europeo es masculino. Que un cruce femenino no herede el
        # H2H del primer equipo no se deja a que los nombres no se parezcan:
        # "Real Madrid" y "Real Madrid Femenino" se parecen de sobra.
        h2h_rows = [
            row for row in h2h_rows if str(row.get("Source") or "") != OPENFOOTBALL_SOURCE
        ]
    completed = _completed_rows_before_kickoff(h2h_rows, kickoff_dt)
    if kickoff_dt:
        kd = kickoff_dt
        if kd.tzinfo is not None:
            kd = kd.astimezone(timezone.utc).replace(tzinfo=None)
        kickoff_day = kd.date()
        sin_hoy = []
        for row in completed:
            parsed = _row_parsed_date(row)
            if parsed is not None:
                parsed_day = parsed.astimezone(timezone.utc).date() if parsed.tzinfo else parsed.date()
                if parsed_day == kickoff_day and _row_is_h2h(row, home_team, away_team):
                    continue
            sin_hoy.append(row)
        completed = sin_hoy
    home_resolved = home_history.get("resolved_name", home_team)
    away_resolved = away_history.get("resolved_name", away_team)
    h2h_history = _head_to_head_metrics(
        completed,
        home_resolved,
        away_resolved,
        last_n=H2H_LAST_N,
    )
    return home_history, away_history, h2h_history


def _liga_de_la_fila(row: dict) -> str:
    """El nombre de la competicion de un enfrentamiento, para la tarjeta.

    Las filas de football-data no traen el nombre de la liga: traen la columna
    `Div` con el codigo ("SP1", "SP2", "E0"). Al leer solo `League` salia vacio
    en TODO el historico domestico, y la app, que ya no se inventa etiquetas,
    pintaba su texto de reserva -"H2H historico", "Quiniela historica"- en vez
    de "Segunda Division".

    Se traduce aqui y no al descargar el CSV a proposito: las filas ya
    cacheadas tampoco lo llevan, y haciendolo al leer valen igual sin esperar a
    que caduque nada.
    """
    nombre = str(row.get("League") or row.get("strLeague") or "").strip()
    if nombre:
        return nombre
    clave = LEAGUE_KEY_POR_CODIGO_FOOTBALL_DATA.get(_row_division_code(row))
    return _league_display_name(clave) if clave else ""


def _h2h_sin_repetidos(meetings: list[dict]) -> list[dict]:
    """El mismo partido contado una vez, venga de donde venga.

    Un cruce europeo puede llegar por el archivo y por TheSportsDB a la vez, con
    los nombres escritos distinto ("Inter" y "Inter Milan"). Sin unificarlos, un
    2-0 aparece dos veces y el marcador global dice seis enfrentamientos donde
    hubo tres. Gana la fila que trae competicion, que es la que la app puede
    etiquetar.
    """
    unicos: dict[str, dict] = {}
    for row in meetings:
        # Basta la fecha: aqui ya solo hay filas de ESTE cruce, y dos equipos no
        # juegan dos veces el mismo dia. Comparar tambien los nombres no valdria,
        # que es justo el problema: cada fuente los escribe distinto.
        clave = _h2h_iso_date(row)
        anterior = unicos.get(clave)
        if anterior is None:
            unicos[clave] = row
            continue
        tenia_liga = _liga_de_la_fila(anterior)
        trae_liga = _liga_de_la_fila(row)
        if trae_liga and not tenia_liga:
            unicos[clave] = row
    return list(unicos.values())


def _head_to_head_metrics(rows: list[dict], home_team: str, away_team: str, last_n: int = 10) -> dict:
    meetings = _h2h_sin_repetidos([row for row in rows if _row_is_h2h(row, home_team, away_team)])
    meetings.sort(key=lambda item: _h2h_iso_date(item))
    meetings = meetings[-last_n:]
    if not meetings:
        return {}
    home_team_wins = away_team_wins = draws = 0
    recent_matches = []
    for row in meetings:
        result = row.get("FTR", "")
        row_home = str(row.get("HomeTeam") or "")
        current_home_was_home = _team_similarity_score(row_home, home_team) >= 0.72
        if result == "D":
            draws += 1
        elif (result == "H" and current_home_was_home) or (result == "A" and not current_home_was_home):
            home_team_wins += 1
        else:
            away_team_wins += 1
        recent_matches.append(
            {
                "date": _h2h_iso_date(row),
                "home": row.get("HomeTeam", ""),
                "away": row.get("AwayTeam", ""),
                "score": f"{row.get('FTHG', '')}-{row.get('FTAG', '')}",
                "liga": _liga_de_la_fila(row),
            }
        )
    first_dt = _parse_match_date(str(meetings[0].get("Date", "")).strip()) or _row_parsed_date(meetings[0])
    last_dt = _parse_match_date(str(meetings[-1].get("Date", "")).strip()) or _row_parsed_date(meetings[-1])
    return {
        "meetings": len(meetings),
        "home_team_wins": home_team_wins,
        "away_team_wins": away_team_wins,
        "wins_local": home_team_wins,
        "wins_visit": away_team_wins,
        "draws": draws,
        "years_span": (
            ((last_dt.year if last_dt else datetime.now(timezone.utc).year)
             - (first_dt.year if first_dt else datetime.now(timezone.utc).year))
            if meetings
            else 0
        ),
        "recent_matches": recent_matches,
    }


def _team_history_context(
    rows: list[dict],
    team_name: str,
    kickoff_dt: datetime | None,
    season_code: str | None = None,
    filas_de_su_categoria: bool = False,
    umbral: float = 0.33,
    exacto: bool = False,
    exigir_mismo_club: bool = True,
) -> dict:
    if not rows:
        return {}
    effective_season_code = season_code or _season_code_for(kickoff_dt or datetime.now(timezone.utc))
    filtered = _completed_rows_before_kickoff(_season_rows(rows, effective_season_code), kickoff_dt)
    if not filtered:
        return {}
    resolved = _resolve_csv_team_name(
        team_name, filtered, filas_de_su_categoria, umbral, exacto,
        exigir_mismo_club=exigir_mismo_club,
    )
    table = _table_snapshot(filtered)
    recent_all = _recent_form_metrics(filtered, resolved, 5)
    recent_home = _recent_form_metrics([row for row in filtered if row.get("HomeTeam") == resolved], resolved, 5)
    recent_away = _recent_form_metrics([row for row in filtered if row.get("AwayTeam") == resolved], resolved, 5)
    rolling = _rolling_team_metrics(filtered, resolved, (5, 10, 15))
    streak = _result_streak(filtered, resolved, 5)
    elo = _elo_ratings(filtered).get(resolved)
    return {
        "resolved_name": resolved,
        "table": table.get(resolved, {}),
        "recent_all": recent_all,
        "recent_home": recent_home,
        "recent_away": recent_away,
        "rolling": rolling,
        "streak": streak,
        "elo_rating": elo,
    }


def _days_since_last_match(
    rows: list[dict],
    team_name: str,
    kickoff_dt: datetime | None,
    season_code: str | None = None,
) -> int | None:
    if not kickoff_dt:
        return None
    effective_season_code = season_code or _season_code_for(kickoff_dt)
    filtered = _completed_rows_before_kickoff(_season_rows(rows, effective_season_code), kickoff_dt)
    relevant = [row for row in filtered if row.get("HomeTeam") == team_name or row.get("AwayTeam") == team_name]
    if not relevant:
        return None
    last_played = _parse_iso_datetime(relevant[-1].get("_parsed_date", ""))
    if not last_played:
        return None
    return max(0, int((kickoff_dt - last_played).total_seconds() // 86400))


def _matches_in_recent_days(
    rows: list[dict],
    team_name: str,
    kickoff_dt: datetime | None,
    days: int = 14,
    season_code: str | None = None,
) -> int:
    if not kickoff_dt:
        return 0
    effective_season_code = season_code or _season_code_for(kickoff_dt)
    filtered = _completed_rows_before_kickoff(_season_rows(rows, effective_season_code), kickoff_dt)
    window_start = kickoff_dt.timestamp() - days * 86400
    count = 0
    for row in filtered:
        parsed_dt = _parse_iso_datetime(row.get("_parsed_date", ""))
        if not parsed_dt:
            continue
        if parsed_dt.timestamp() < window_start:
            continue
        if row.get("HomeTeam") == team_name or row.get("AwayTeam") == team_name:
            count += 1
    return count


def _upcoming_team_fixtures(
    rows: list[dict],
    team_name: str,
    kickoff_dt: datetime | None,
    table_snapshot: dict,
    next_n: int = UPCOMING_FIXTURE_WINDOW,
    season_code: str | None = None,
) -> list[dict]:
    if not kickoff_dt:
        return []
    effective_season_code = season_code or _season_code_for(kickoff_dt)
    season_rows = _season_rows(rows, effective_season_code)
    fixtures = []
    for row in season_rows:
        parsed_dt = _parse_iso_datetime(row.get("_parsed_date", ""))
        if not parsed_dt or parsed_dt < kickoff_dt:
            continue
        home_team = str(row.get("HomeTeam", "")).strip()
        away_team = str(row.get("AwayTeam", "")).strip()
        if team_name not in {home_team, away_team}:
            continue
        is_home = home_team == team_name
        opponent = away_team if is_home else home_team
        fixtures.append(
            {
                "date": row.get("Date", ""),
                "kickoff": row.get("_parsed_date", ""),
                "venue": "home" if is_home else "away",
                "opponent": opponent,
                "opponent_position": (table_snapshot.get(opponent) or {}).get("position"),
                "opponent_points": (table_snapshot.get(opponent) or {}).get("points"),
                "source": "football-data",
            }
        )
    fixtures.sort(key=lambda item: item.get("kickoff", ""))
    return fixtures[:next_n]


def _upcoming_feed_fixtures(
    raw_matches: list[dict],
    team_name: str,
    kickoff_dt: datetime | None,
    league_key: str,
    table_snapshot: dict,
    history_rows: list[dict],
    next_n: int = UPCOMING_FIXTURE_WINDOW,
) -> list[dict]:
    if not kickoff_dt:
        return []
    fixtures = []
    for item in raw_matches:
        candidate_kickoff = _parse_iso_datetime(str(item.get("commence_time", "")).strip())
        if not candidate_kickoff or candidate_kickoff <= kickoff_dt:
            continue
        home_team = str(item.get("home_team", "")).strip()
        away_team = str(item.get("away_team", "")).strip()
        home_score = _team_similarity_score(team_name, home_team)
        away_score = _team_similarity_score(team_name, away_team)
        if max(home_score, away_score) < 0.9:
            continue
        is_home = home_score >= away_score
        opponent = away_team if is_home else home_team
        resolved_opponent = _resolve_csv_team_name(opponent, history_rows) if history_rows else opponent
        fixtures.append(
            {
                "date": str(item.get("commence_time", "")).strip()[:10],
                "kickoff": str(item.get("commence_time", "")).strip(),
                "venue": "home" if is_home else "away",
                "opponent": opponent,
                "opponent_position": (table_snapshot.get(resolved_opponent) or {}).get("position"),
                "opponent_points": (table_snapshot.get(resolved_opponent) or {}).get("points"),
                "league": str(item.get("sport_key", "")).strip() or league_key,
                "source": "odds-feed",
            }
        )
    fixtures.sort(key=lambda item: item.get("kickoff", ""))
    return fixtures[:next_n]


def _upcoming_round_fixtures(
    team_name: str,
    kickoff_dt: datetime | None,
    sportsdb_event: dict,
    table_snapshot: dict,
    history_rows: list[dict],
    next_n: int = UPCOMING_FIXTURE_WINDOW,
    rounds_ahead: int = 8,
) -> list[dict]:
    if not kickoff_dt:
        return []
    league_id = str(sportsdb_event.get("idLeague", "")).strip()
    season = str(sportsdb_event.get("strSeason", "")).strip()
    round_value = str(sportsdb_event.get("intRound", "")).strip()
    if not league_id or not season or not round_value.isdigit():
        return []
    fixtures = []
    seen = set()
    current_round = int(round_value)
    for future_round in range(current_round + 1, current_round + rounds_ahead + 1):
        round_events = fetch_the_sportsdb_round_events(league_id, season, future_round)
        for event in round_events:
            event_kickoff = _sportsdb_event_kickoff(event)
            event_dt = _parse_iso_datetime(event_kickoff)
            if not event_kickoff or not event_dt or event_dt <= kickoff_dt:
                continue
            home_team = str(event.get("strHomeTeam", "")).strip()
            away_team = str(event.get("strAwayTeam", "")).strip()
            if not home_team or not away_team:
                continue
            home_score = _team_similarity_score(team_name, home_team)
            away_score = _team_similarity_score(team_name, away_team)
            if max(home_score, away_score) < 0.9:
                continue
            is_home = home_score >= away_score
            opponent = away_team if is_home else home_team
            resolved_opponent = _resolve_csv_team_name(opponent, history_rows) if history_rows else opponent
            fixture_key = (event_kickoff, _normalize_team_name(opponent), "home" if is_home else "away")
            if fixture_key in seen:
                continue
            seen.add(fixture_key)
            fixtures.append(
                {
                    "date": str(event.get("dateEvent", "")).strip(),
                    "kickoff": event_kickoff,
                    "venue": "home" if is_home else "away",
                    "opponent": opponent,
                    "opponent_position": (table_snapshot.get(resolved_opponent) or {}).get("position"),
                    "opponent_points": (table_snapshot.get(resolved_opponent) or {}).get("points"),
                    "round": event.get("intRound", ""),
                    "source": "sportsdb-rounds",
                }
            )
        if len(fixtures) >= next_n:
            break
    fixtures.sort(key=lambda item: item.get("kickoff", ""))
    return fixtures[:next_n]


def _upcoming_sportsdb_next_fixtures(
    team_name: str,
    team_id: str,
    kickoff_dt: datetime | None,
    table_snapshot: dict,
    history_rows: list[dict],
    next_n: int = UPCOMING_FIXTURE_WINDOW,
) -> list[dict]:
    if not kickoff_dt or not team_id:
        return []
    fixtures = []
    for event in fetch_the_sportsdb_next_events(team_id):
        event_kickoff = _sportsdb_event_kickoff(event)
        event_dt = _parse_iso_datetime(event_kickoff)
        if not event_dt or event_dt <= kickoff_dt:
            continue
        home_team = str(event.get("strHomeTeam", "")).strip()
        away_team = str(event.get("strAwayTeam", "")).strip()
        if not home_team or not away_team:
            continue
        home_score = _team_similarity_score(team_name, home_team)
        away_score = _team_similarity_score(team_name, away_team)
        if max(home_score, away_score) < 0.86:
            continue
        is_home = home_score >= away_score
        opponent = away_team if is_home else home_team
        resolved_opponent = _resolve_csv_team_name(opponent, history_rows) if history_rows else opponent
        fixtures.append(
            {
                "date": str(event.get("dateEvent", "")).strip() or event_kickoff[:10],
                "kickoff": event_kickoff,
                "venue": "home" if is_home else "away",
                "opponent": opponent,
                "opponent_position": (table_snapshot.get(resolved_opponent) or {}).get("position"),
                "opponent_points": (table_snapshot.get(resolved_opponent) or {}).get("points"),
                "league": str(event.get("strLeague", "")).strip(),
                "league_id": str(event.get("idLeague", "")).strip(),
                "round": str(event.get("intRound", "")).strip(),
                "stage": str(event.get("strRound", "")).strip(),
                "source": "sportsdb-next",
            }
        )
    fixtures.sort(key=lambda item: item.get("kickoff", ""))
    return fixtures[:next_n]


def _merge_upcoming_fixtures(*fixture_lists: list[dict], next_n: int = UPCOMING_FIXTURE_WINDOW) -> list[dict]:
    merged = []
    for fixture_list in fixture_lists:
        for fixture in fixture_list or []:
            opponent = str(fixture.get("opponent", "")).strip()
            kickoff = str(fixture.get("kickoff", "")).strip()
            venue = str(fixture.get("venue", "")).strip()
            if not opponent or not kickoff:
                continue
            candidate = dict(fixture)
            existing_index = next(
                (idx for idx, current in enumerate(merged) if _same_future_fixture(current, candidate)),
                None,
            )
            if existing_index is None:
                merged.append(candidate)
                continue
            current = merged[existing_index]
            if _fixture_richness_score(candidate) > _fixture_richness_score(current):
                preferred = candidate
                secondary = current
            else:
                preferred = current
                secondary = candidate
            for field in [
                "date",
                "kickoff",
                "venue",
                "opponent",
                "opponent_position",
                "opponent_points",
                "round",
                "league",
            ]:
                if preferred.get(field) in {None, ""} and secondary.get(field) not in {None, ""}:
                    preferred[field] = secondary.get(field)
            if secondary.get("source") and secondary.get("source") not in {
                preferred.get("source"),
                "",
                None,
            }:
                preferred["source"] = f"{preferred.get('source', '')}+{secondary.get('source', '')}".strip("+")
            merged[existing_index] = preferred
    merged.sort(key=lambda item: item.get("kickoff", ""))
    return merged[:next_n]


def _relegation_context(league_key: str, table_snapshot: dict, team_name: str) -> dict:
    team_row = table_snapshot.get(team_name) or {}
    if not team_row:
        return {}
    # Sin muestra, todo el mundo esta a 0 puntos del descenso y sale con
    # urgencia alta. Es exactamente el ruido que no debe llegar al modelo.
    reliability = _table_reliability(table_snapshot, league_key)
    if not reliability.get("objectives_usable"):
        return {
            "available": False,
            "sample_regime": reliability.get("regime"),
            "reason": reliability.get("reason", ""),
        }
    start_position = LEAGUE_RELEGATION_START.get(league_key)
    if not start_position:
        # Sin saber donde empieza el descenso, la distancia salia 0 y todos los
        # equipos de la liga quedaban con urgencia "high" (la MLS ni desciende).
        return {"available": False, "reason": "linea de descenso no configurada para esta liga"}
    ordered = sorted(table_snapshot.values(), key=lambda item: item.get("position", 999))
    drop_row = next((row for row in ordered if row.get("position") == start_position), {})
    safe_row = next((row for row in ordered if row.get("position") == max(1, (start_position or 1) - 1)), {})
    team_points = int(team_row.get("points", 0) or 0)
    drop_points = int(drop_row.get("points", team_points) or team_points)
    safe_points = int(safe_row.get("points", team_points) or team_points)
    gap_to_drop = team_points - drop_points
    gap_to_safe = safe_points - team_points
    urgency = "high" if gap_to_drop <= 2 else ("medium" if gap_to_drop <= 5 else "low")
    return {
        "position": team_row.get("position"),
        "points": team_points,
        "drop_zone_starts_at": start_position,
        "drop_zone_points": drop_points,
        "safe_line_points": safe_points,
        "gap_to_drop_zone": gap_to_drop,
        "gap_to_safe_line": gap_to_safe,
        "urgency": urgency,
    }


def _ordered_table_rows(table_snapshot: dict) -> list[dict]:
    return sorted(
        [row for row in table_snapshot.values() if row.get("position")],
        key=lambda item: int(item.get("position", 999) or 999),
    )


# Ligas que no se juegan a ida y vuelta. La escocesa son tres vueltas (33) y,
# tras partirse en dos grupos de seis, cinco jornadas mas: 38. Con la cuenta
# de ida y vuelta salian 22, y en diciembre se leia "final de temporada".
LEAGUE_TOTAL_ROUNDS = {
    "soccer_spl": 38,
    # Diez equipos a cuatro vueltas.
    "soccer_scotland_championship": 36,
    "soccer_league_of_ireland": 36,
    # 22 de fase regular y 10 mas partidas en dos grupos de seis.
    "soccer_denmark_superliga": 32,
    # 22 y luego 10 (grupo de arriba) o 5 (grupo de abajo).
    "soccer_finland_veikkausliiga": 32,
    # Conferencias de 15, pero tambien se juega contra la otra.
    "soccer_usa_mls": 34,
    # Fase liga: cada equipo juega contra seis u ocho rivales, no contra todos.
    "soccer_uefa_champs_league": 8,
    "soccer_uefa_europa_league": 8,
    "soccer_uefa_europa_conference_league": 6,
    "soccer_uefa_womens_champions_league": 6,
}


def _league_total_rounds(
    table_snapshot: dict, expected_teams: int | None = None, league_key: str = ""
) -> int | None:
    configurado = LEAGUE_TOTAL_ROUNDS.get(_canonical_league_key(league_key)) if league_key else None
    if configurado:
        return int(configurado)
    teams = int(expected_teams or 0) or len(table_snapshot or {})
    if teams < 2:
        return None
    return max(1, (teams - 1) * 2)


def _expected_league_teams(league_key: str, table_snapshot: dict | None = None) -> int | None:
    configured = LEAGUE_EXPECTED_TEAMS.get(_canonical_league_key(league_key))
    if configured:
        return int(configured)
    relegation_start = LEAGUE_RELEGATION_START.get(_canonical_league_key(league_key))
    if relegation_start:
        # La linea de descenso siempre deja al menos dos plazas por debajo.
        return int(relegation_start) + 2
    teams = len(table_snapshot or {})
    return teams or None


def _matchday_count_label(count: float) -> str:
    return f"{count:g} jornada" + ("s" if count != 1 else "")


def _fiabilidad_de_grupo(filas: dict) -> dict:
    """Regimen de muestra de un grupo de tres o cuatro selecciones.

    Los minimos de una liga (4 y 10 jornadas) no se alcanzan nunca en un grupo
    de tres a seis partidos. Con dos jugados el puesto es un hecho; objetivos de
    tabla unica no hay en ningun caso: lo que se juega cada uno lo dice
    `group_phase`.
    """
    jugados = sorted(int(_safe_int(f.get("played"), 0) or 0) for f in (filas or {}).values())
    puntos = [int(_safe_int(f.get("points"), 0) or 0) for f in (filas or {}).values()]
    mediana = float(jugados[len(jugados) // 2]) if jugados else 0.0
    utiles = mediana >= 2
    return {
        "regime": "early_sample" if utiles else "preseason",
        "positions_usable": utiles,
        "objectives_usable": False,
        "teams_ranked": len(jugados),
        "expected_teams": len(jugados),
        "median_played": mediana,
        "min_played": jugados[0] if jugados else 0,
        "points_spread": (max(puntos) - min(puntos)) if puntos else 0,
        "reason": (
            "fase de grupos: el puesto es el del grupo"
            if utiles
            else f"arranque de la fase de grupos: {_matchday_count_label(mediana)}"
        ),
    }


def _table_reliability(
    table_snapshot: dict,
    league_key: str = "",
    expected_teams: int | None = None,
) -> dict:
    """Decide que se puede afirmar a partir de una clasificacion.

    Devuelve tres regimenes:
      - ``preseason``: la tabla no dice nada (arranque de liga o tabla partida).
        No se emiten ni posiciones ni objetivos.
      - ``early_sample``: la posicion ya es un hecho, pero las distancias en
        puntos siguen siendo ruido. Posiciones si, narrativa de objetivos no.
      - ``normal``: regimen completo.
    """
    rows = _ordered_table_rows(table_snapshot or {})
    expected = expected_teams or _expected_league_teams(league_key, table_snapshot)
    base = {
        "regime": "preseason",
        "positions_usable": False,
        "objectives_usable": False,
        "teams_ranked": len(rows),
        "expected_teams": expected,
        "median_played": 0.0,
        "min_played": 0,
        "points_spread": 0,
        "reason": "",
    }
    if len(rows) < 6:
        base["reason"] = "tabla incompleta o inexistente"
        return base

    played_values = sorted(int(_safe_int(row.get("played"), 0) or 0) for row in rows)
    middle = len(played_values) // 2
    if len(played_values) % 2:
        median_played = float(played_values[middle])
    else:
        median_played = (played_values[middle - 1] + played_values[middle]) / 2.0
    points_values = [int(_safe_int(row.get("points"), 0) or 0) for row in rows]
    points_spread = max(points_values) - min(points_values)
    coverage = (len(rows) / float(expected)) if expected else 1.0

    base.update(
        {
            "median_played": round(median_played, 2),
            "min_played": played_values[0],
            "points_spread": points_spread,
        }
    )

    if expected and coverage < TABLE_MIN_TEAM_COVERAGE:
        base["reason"] = (
            f"jornada partida: solo {len(rows)} de {expected} equipos figuran en la tabla"
        )
        return base
    minimo_para_puestos = min(
        TABLE_MIN_PLAYED_FOR_POSITIONS,
        LEAGUE_MIN_PLAYED_FOR_POSITIONS.get(
            _canonical_league_key(league_key), TABLE_MIN_PLAYED_FOR_POSITIONS
        ),
    )
    if median_played < minimo_para_puestos:
        base["reason"] = (
            f"arranque de temporada: {_matchday_count_label(median_played)} disputada"
            + ("s" if median_played != 1 else "")
        )
        return base
    if points_spread < TABLE_MIN_POINTS_SPREAD:
        base["reason"] = (
            f"la tabla no separa a nadie: {points_spread} pts entre el primero y el ultimo"
        )
        return base
    if median_played < TABLE_MIN_PLAYED_FOR_OBJECTIVES:
        base.update(
            {
                "regime": "early_sample",
                "positions_usable": True,
                "objectives_usable": False,
                "reason": (
                    f"muestra corta: {_matchday_count_label(median_played)}, las "
                    "distancias en puntos todavia no son senal"
                ),
            }
        )
        return base

    base.update(
        {
            "regime": "normal",
            "positions_usable": True,
            "objectives_usable": True,
            "reason": "",
        }
    )
    return base


def _season_context_phase(
    kickoff_dt: datetime | None,
    table_snapshot: dict,
    team_row: dict,
    expected_teams: int | None = None,
    league_key: str = "",
) -> dict:
    played = _safe_int(team_row.get("played"), None) if team_row else None
    total_rounds = _league_total_rounds(table_snapshot, expected_teams, league_key)
    progress = None
    source = ""
    if played is not None and total_rounds:
        progress = min(1.0, max(0.0, played / float(total_rounds)))
        source = "played_matches"
    elif kickoff_dt:
        month = kickoff_dt.month
        if month in {8, 9, 10}:
            progress = 0.2
        elif month in {11, 12, 1, 2}:
            progress = 0.5
        elif month in {3, 4}:
            progress = 0.78
        elif month in {5, 6}:
            progress = 0.92
        source = "calendar_date"
    if progress is None:
        return {"key": "", "label": "", "played": played, "total_rounds": total_rounds, "source": ""}
    if progress < 0.28:
        key = "early"
        label = "tramo temprano"
    elif progress < 0.65:
        key = "middle"
        label = "tramo medio"
    elif progress < 0.86:
        key = "decisive"
        label = "tramo decisivo"
    else:
        key = "final"
        label = "final de temporada"
    return {
        "key": key,
        "label": label,
        "played": played,
        "total_rounds": total_rounds,
        "progress": round(progress, 3),
        "source": source,
    }


def _urgency_from_margin(margin: int | None, phase_key: str) -> str:
    if margin is None:
        return "unknown"
    phase_boost = 1 if phase_key in {"decisive", "final"} else 0
    if margin <= 1:
        return "critical" if phase_boost else "high"
    if margin <= 3:
        return "high" if phase_boost else "medium"
    if margin <= 6:
        return "medium"
    return "low"


def _objective_candidate(
    line: dict,
    team_row: dict,
    ordered_rows: list[dict],
    phase_key: str,
) -> dict:
    position = _safe_int(team_row.get("position"), None)
    points = _safe_int(team_row.get("points"), None)
    line_position = _safe_int(line.get("line_position"), None)
    if position is None or points is None or line_position is None:
        return {}
    line_row = next((row for row in ordered_rows if _safe_int(row.get("position"), 0) == line_position), {})
    line_points = _safe_int(line_row.get("points"), None)
    if line_points is None:
        return {}
    direction = str(line.get("direction", "top"))
    objective_key = str(line.get("key", ""))
    objective_label = str(line.get("label", ""))
    gap_points = None
    cushion_points = None
    status = "unknown"
    margin = None
    relevance = 0.0

    if direction == "survival":
        drop_position = line_position + 1
        drop_row = next((row for row in ordered_rows if _safe_int(row.get("position"), 0) == drop_position), {})
        drop_points = _safe_int(drop_row.get("points"), line_points)
        if position <= line_position:
            status = "defending"
            cushion_points = points - int(drop_points or line_points)
            margin = cushion_points
            relevance = 72.0 - max(0, cushion_points or 0) * 7.0
        else:
            status = "chasing"
            gap_points = line_points - points
            margin = gap_points
            relevance = 86.0 - max(0, gap_points or 0) * 7.0
        if position >= line_position - 4 or (margin is not None and margin <= 8):
            relevance += 22.0
    else:
        outside_row = next(
            (row for row in ordered_rows if _safe_int(row.get("position"), 0) == line_position + 1),
            {},
        )
        outside_points = _safe_int(outside_row.get("points"), line_points)
        if position <= line_position:
            status = "defending"
            cushion_points = points - int(outside_points or line_points)
            margin = cushion_points
            relevance = 74.0 - max(0, cushion_points or 0) * 8.0
        else:
            status = "chasing"
            gap_points = line_points - points
            margin = gap_points
            if objective_key == "title" and (gap_points is None or gap_points > 8):
                return {}
            if objective_key != "title" and gap_points is not None and gap_points > 12 and phase_key in {"decisive", "final"}:
                return {}
            relevance = 80.0 - max(0, gap_points or 0) * 8.0
        if abs(position - line_position) <= 3 or (margin is not None and margin <= 6):
            relevance += 20.0
        if objective_key == "title" and position > 4:
            relevance -= 35.0

    if phase_key == "final":
        relevance += 12.0
    elif phase_key == "decisive":
        relevance += 8.0
    urgency = _urgency_from_margin(margin, phase_key)
    if objective_key == "survival":
        if status == "chasing":
            urgency = "critical" if phase_key in {"decisive", "final"} else "high"
        elif status == "defending" and position >= line_position:
            urgency = "critical" if phase_key == "final" else "high"
        elif status == "defending" and margin is not None and margin <= 6 and phase_key in {"decisive", "final"}:
            urgency = "high"
    if urgency == "critical":
        relevance += 16.0
    elif urgency == "high":
        relevance += 10.0
    elif urgency == "medium":
        relevance += 4.0

    if status == "defending":
        if objective_key == "survival":
            summary = f"defiende salvacion con {cushion_points} pts de colchon"
        else:
            summary = f"defiende {objective_label} con {cushion_points} pts de colchon"
    elif objective_key == "survival":
        summary = f"persigue salvacion a {gap_points} pts"
    else:
        summary = f"persigue {objective_label} a {gap_points} pts"

    return {
        "objective_key": objective_key,
        "objective_label": objective_label,
        "status": status,
        "urgency": urgency,
        "summary": summary,
        "gap_points": gap_points,
        "cushion_points": cushion_points,
        "line_position": line_position,
        "line_points": line_points,
        "relevance_score": round(max(0.0, min(100.0, relevance)), 2),
    }


def _competitive_lines_for_league(league_key: str, table_snapshot: dict) -> list[dict]:
    configured = LEAGUE_COMPETITIVE_LINES.get(league_key)
    if configured:
        return list(configured)
    ordered_rows = _ordered_table_rows(table_snapshot)
    teams = len(ordered_rows)
    if teams < 8:
        return []

    continental_line = 3 if teams <= 16 else 6
    if teams <= 12:
        continental_line = 2
    survival_line = max(1, teams - 2)
    return [
        {"key": "title", "label": "titulo", "line_position": 1, "direction": "top"},
        {
            "key": "upper_zone",
            "label": "zona alta",
            "line_position": continental_line,
            "direction": "top",
        },
        {
            "key": "survival",
            "label": "salvacion",
            "line_position": survival_line,
            "direction": "survival",
        },
    ]


def _material_swing(team_row: dict, objective: dict, points_delta: int) -> str:
    if not team_row or not objective:
        return ""
    points = _safe_int(team_row.get("points"), None)
    if points is None:
        return ""
    projected = points + points_delta
    label = objective.get("objective_label") or objective.get("objective_key") or "objetivo"
    status = objective.get("status")
    line_points = _safe_int(objective.get("line_points"), None)
    gap = _safe_int(objective.get("gap_points"), None)
    cushion = _safe_int(objective.get("cushion_points"), None)
    if line_points is None:
        return ""
    if points_delta > 0:
        if status == "chasing" and gap is not None and projected >= line_points:
            return f"victoria le mete de lleno en {label}" if projected == line_points else f"victoria supera linea de {label}"
        if status == "defending" and cushion is not None:
            return f"victoria abre colchon en {label}"
    else:
        line_position = _safe_int(objective.get("line_position"), 0)
        position = _safe_int(team_row.get("position"), 99)
        if status == "defending" and cushion is not None and (
            cushion <= 3 or (objective.get("objective_key") == "survival" and line_position and position >= line_position)
        ):
            if objective.get("objective_key") == "survival":
                return "derrota puede meterle en descenso o dejarle al borde"
            return f"derrota deja en riesgo {label}"
        if status == "chasing" and gap is not None and gap <= 3:
            return f"derrota aleja {label}"
    return "impacto material bajo"


def _objective_swing_index(objective: dict, outcome: str, phase_key: str) -> int:
    if not objective:
        return 0
    margin = objective.get("gap_points")
    if margin is None:
        margin = objective.get("cushion_points")
    margin = _safe_int(margin, 99)
    margin_value = int(margin if margin is not None else 99)
    base = max(0, 75 - margin_value * 12)
    if phase_key == "final":
        base += 18
    elif phase_key == "decisive":
        base += 12
    if outcome == "lose" and objective.get("status") == "defending":
        base += 8
    if outcome == "win" and objective.get("status") == "chasing":
        base += 8
    return int(max(0, min(100, base)))


def _team_objective_context(
    league_key: str,
    table_snapshot: dict,
    team_name: str,
    kickoff_dt: datetime | None,
    expected_teams: int | None = None,
) -> dict:
    team_row = table_snapshot.get(team_name) or {}
    if not team_row:
        return {}
    # Segunda barrera, para las llamadas directas (tests y usos futuros) que no
    # pasan por _season_competitive_context.
    reliability = _table_reliability(
        table_snapshot,
        league_key=league_key,
        expected_teams=expected_teams,
    )
    if not reliability.get("objectives_usable"):
        return {
            "season_context_phase": _season_context_phase(
                kickoff_dt, table_snapshot, team_row, reliability.get("expected_teams"), league_key
            ),
            "objective_candidates": [],
            "table_reliability": reliability,
        }
    ordered_rows = _ordered_table_rows(table_snapshot)
    phase = _season_context_phase(
        kickoff_dt, table_snapshot, team_row, reliability.get("expected_teams"), league_key
    )
    phase_key = phase.get("key", "")
    competitive_lines = _competitive_lines_for_league(league_key, table_snapshot)
    candidates = [
        candidate
        for line in competitive_lines
        for candidate in [_objective_candidate(line, team_row, ordered_rows, phase_key)]
        if candidate
    ]
    candidates.sort(key=lambda item: item.get("relevance_score", 0), reverse=True)
    primary = dict(candidates[0]) if candidates else {}
    if not primary:
        return {"season_context_phase": phase, "objective_candidates": []}
    margin = primary.get("gap_points")
    if margin is None:
        margin = primary.get("cushion_points")
    margin = _safe_int(margin, 99)
    margin_value = int(margin if margin is not None else 99)
    phase_bonus = 18 if phase_key == "final" else (12 if phase_key == "decisive" else 0)
    must_win = 0
    must_not_lose = 0
    if primary.get("status") == "chasing":
        must_win = 82 - margin_value * 13 + phase_bonus
        must_not_lose = 58 - margin_value * 7 + phase_bonus
    elif primary.get("status") == "defending":
        must_win = 48 - margin_value * 5 + phase_bonus
        must_not_lose = 78 - margin_value * 12 + phase_bonus
    if primary.get("objective_key") == "survival":
        must_not_lose += 10
        if primary.get("status") == "chasing":
            early_penalty = 18 if phase_key == "early" else 0
            deficit_pressure = min(max(margin_value, 0), 6) * 3
            must_win = 82 + deficit_pressure + phase_bonus - early_penalty
            must_not_lose = 68 + deficit_pressure + phase_bonus - early_penalty
        if primary.get("status") == "defending":
            position = _safe_int(team_row.get("position"), 99)
            line_position = _safe_int(primary.get("line_position"), 0)
            if line_position and position >= line_position:
                must_not_lose += 22
                must_win += 8
            elif margin_value <= 6 and phase_key in {"decisive", "final"}:
                must_not_lose += 14
    primary.update(
        {
            "must_win_index": int(max(0, min(100, must_win))),
            "must_not_lose_index": int(max(0, min(100, must_not_lose))),
            "objective_swing_if_win": _objective_swing_index(primary, "win", phase_key),
            "objective_swing_if_lose": _objective_swing_index(primary, "lose", phase_key),
            "swing_summary_if_win": _material_swing(team_row, primary, 3),
            "swing_summary_if_lose": _material_swing(team_row, primary, 0),
            "season_context_phase": phase,
        }
    )
    return {
        **primary,
        "objective_candidates": candidates[:4],
    }


def _direct_rivalry_context(home_objective: dict, away_objective: dict, home_row: dict, away_row: dict) -> dict:
    if not home_objective or not away_objective:
        return {"is_direct_rivalry": False, "direct_rivalry_index": 0}
    same_objective = home_objective.get("objective_key") == away_objective.get("objective_key")
    home_points = _safe_int(home_row.get("points"), None)
    away_points = _safe_int(away_row.get("points"), None)
    home_position = _safe_int(home_row.get("position"), None)
    away_position = _safe_int(away_row.get("position"), None)
    if not same_objective or home_points is None or away_points is None or home_position is None or away_position is None:
        return {"is_direct_rivalry": False, "direct_rivalry_index": 0}
    points_delta = abs(home_points - away_points)
    position_delta = abs(home_position - away_position)
    close = points_delta <= 6 and position_delta <= 5
    score = 0
    if close:
        score = 70
        score += max(0, 18 - points_delta * 3)
        score += max(0, 12 - position_delta * 2)
    score = int(max(0, min(100, score)))
    label = ""
    if score:
        objective_label = home_objective.get("objective_label") or home_objective.get("objective_key")
        if home_objective.get("objective_key") == "direct_promotion":
            label = "duelo directo por ascenso"
        elif home_objective.get("objective_key") == "playoff":
            label = "duelo directo por play-off"
        elif home_objective.get("objective_key") == "survival":
            label = "duelo directo por salvacion"
        else:
            label = f"duelo directo por {objective_label}"
    return {
        "is_direct_rivalry": bool(score),
        "direct_rivalry_index": score,
        "objective_key": home_objective.get("objective_key") if score else "",
        "objective_label": home_objective.get("objective_label") if score else "",
        "points_delta": points_delta,
        "position_delta": position_delta,
        "label": label,
    }


def _competitive_stakes_label(home_objective: dict, away_objective: dict, rivalry: dict) -> str:
    if rivalry.get("is_direct_rivalry"):
        return str(rivalry.get("label", "")).strip()
    pieces = []
    for side, objective in [("local", home_objective), ("visitante", away_objective)]:
        if not objective:
            continue
        summary = str(objective.get("summary", "")).strip()
        urgency = str(objective.get("urgency", "")).strip()
        if summary and urgency in {"critical", "high", "medium"}:
            pieces.append(f"{side} {summary}")
    return "; ".join(pieces[:2]) or "contexto competitivo bajo o no calculable"


def _previous_season_code(league_key: str, kickoff_dt: datetime | None) -> str:
    current = kickoff_dt or datetime.now(timezone.utc)
    if _canonical_league_key(league_key) in CALENDAR_YEAR_LEAGUES:
        year = current.year - 1
        return f"{year % 100:02d}{(year + 1) % 100:02d}"
    start_year = (current.year if current.month >= 7 else current.year - 1) - 1
    return f"{start_year % 100:02d}{(start_year + 1) % 100:02d}"


def _season_code_label(season_code: str) -> str:
    code = str(season_code or "").strip()
    if len(code) != 4 or not code.isdigit():
        return code
    return f"{code[:2]}/{code[2:]}"


def _final_table_for_season(league_key: str, season_code: str) -> dict:
    """Clasificacion final de una temporada cerrada, cacheada por liga."""
    if not league_key or not season_code:
        return {}
        
    if "5106" in league_key and season_code == "2526":
        return {
          "Barcelona Femen\u00ed": {"team": "Barcelona Femen\u00ed", "played": 27, "points": 78, "goals_for": 121, "goals_against": 7, "goal_diff": 114, "position": 1},
          "Real Madrid Femenino": {"team": "Real Madrid Femenino", "played": 27, "points": 63, "goals_for": 58, "goals_against": 18, "goal_diff": 40, "position": 2},
          "Real Sociedad Femenino": {"team": "Real Sociedad Femenino", "played": 27, "points": 60, "goals_for": 55, "goals_against": 25, "goal_diff": 30, "position": 3},
          "Atl\u00e9tico Madrid Femenino": {"team": "Atl\u00e9tico Madrid Femenino", "played": 27, "points": 50, "goals_for": 61, "goals_against": 34, "goal_diff": 27, "position": 4},
          "Tenerife Femenino": {"team": "Tenerife Femenino", "played": 28, "points": 50, "goals_for": 44, "goals_against": 17, "goal_diff": 27, "position": 5},
          "Granada Femenino": {"team": "Granada Femenino", "played": 27, "points": 45, "goals_for": 33, "goals_against": 33, "goal_diff": 0, "position": 6},
          "Sevilla Women": {"team": "Sevilla Women", "played": 27, "points": 39, "goals_for": 33, "goals_against": 44, "goal_diff": -11, "position": 7},
          "Athletic Club Women": {"team": "Athletic Club Women", "played": 27, "points": 38, "goals_for": 29, "goals_against": 42, "goal_diff": -13, "position": 8},
          "Badalona Women": {"team": "Badalona Women", "played": 28, "points": 35, "goals_for": 26, "goals_against": 41, "goal_diff": -15, "position": 9},
          "Madrid CFF": {"team": "Madrid CFF", "played": 27, "points": 31, "goals_for": 35, "goals_against": 52, "goal_diff": -17, "position": 10},
          "Espanyol Femen\u00ed": {"team": "Espanyol Femen\u00ed", "played": 27, "points": 28, "goals_for": 25, "goals_against": 41, "goal_diff": -16, "position": 11},
          "Deportivo de La Coru\u00f1a Women": {"team": "Deportivo de La Coru\u00f1a Women", "played": 27, "points": 27, "goals_for": 31, "goals_against": 50, "goal_diff": -19, "position": 12},
          "Eibar Women": {"team": "Eibar Women", "played": 27, "points": 21, "goals_for": 14, "goals_against": 46, "goal_diff": -32, "position": 13},
          "DUX Logro\u00f1o": {"team": "DUX Logro\u00f1o", "played": 27, "points": 18, "goals_for": 24, "goals_against": 49, "goal_diff": -25, "position": 14},
          "Alhama": {"team": "Alhama", "played": 27, "points": 13, "goals_for": 20, "goals_against": 70, "goal_diff": -50, "position": 15},
          "Levante Femenino": {"team": "Levante Femenino", "played": 27, "points": 8, "goals_for": 15, "goals_against": 55, "goal_diff": -40, "position": 16}
        }

    if "soccer_spain_la_liga" in league_key and season_code == "2526":
        return {
          "Barcelona": {
                    "team": "Barcelona",
                    "played": 38,
                    "points": 94,
                    "goals_for": 95,
                    "goals_against": 36,
                    "goal_diff": 59,
                    "position": 1
          },
          "Real Madrid": {
                    "team": "Real Madrid",
                    "played": 38,
                    "points": 86,
                    "goals_for": 77,
                    "goals_against": 35,
                    "goal_diff": 42,
                    "position": 2
          },
          "Villarreal": {
                    "team": "Villarreal",
                    "played": 38,
                    "points": 72,
                    "goals_for": 72,
                    "goals_against": 46,
                    "goal_diff": 26,
                    "position": 3
          },
          "Ath Madrid": {
                    "team": "Ath Madrid",
                    "played": 38,
                    "points": 69,
                    "goals_for": 62,
                    "goals_against": 44,
                    "goal_diff": 18,
                    "position": 4
          },
          "Betis": {
                    "team": "Betis",
                    "played": 38,
                    "points": 60,
                    "goals_for": 59,
                    "goals_against": 48,
                    "goal_diff": 11,
                    "position": 5
          },
          "Celta": {
                    "team": "Celta",
                    "played": 38,
                    "points": 54,
                    "goals_for": 53,
                    "goals_against": 48,
                    "goal_diff": 5,
                    "position": 6
          },
          "Getafe": {
                    "team": "Getafe",
                    "played": 38,
                    "points": 51,
                    "goals_for": 32,
                    "goals_against": 38,
                    "goal_diff": -6,
                    "position": 7
          },
          "Vallecano": {
                    "team": "Vallecano",
                    "played": 38,
                    "points": 50,
                    "goals_for": 41,
                    "goals_against": 44,
                    "goal_diff": -3,
                    "position": 8
          },
          "Valencia": {
                    "team": "Valencia",
                    "played": 38,
                    "points": 49,
                    "goals_for": 46,
                    "goals_against": 55,
                    "goal_diff": -9,
                    "position": 9
          },
          "Sociedad": {
                    "team": "Sociedad",
                    "played": 38,
                    "points": 46,
                    "goals_for": 59,
                    "goals_against": 61,
                    "goal_diff": -2,
                    "position": 10
          },
          "Espanol": {
                    "team": "Espanol",
                    "played": 38,
                    "points": 46,
                    "goals_for": 43,
                    "goals_against": 55,
                    "goal_diff": -12,
                    "position": 11
          },
          "Ath Bilbao": {
                    "team": "Ath Bilbao",
                    "played": 38,
                    "points": 45,
                    "goals_for": 43,
                    "goals_against": 58,
                    "goal_diff": -15,
                    "position": 12
          },
          "Elche": {
                    "team": "Elche",
                    "played": 38,
                    "points": 43,
                    "goals_for": 49,
                    "goals_against": 57,
                    "goal_diff": -8,
                    "position": 13
          },
          "Alaves": {
                    "team": "Alaves",
                    "played": 38,
                    "points": 43,
                    "goals_for": 44,
                    "goals_against": 56,
                    "goal_diff": -12,
                    "position": 14
          },
          "Sevilla": {
                    "team": "Sevilla",
                    "played": 38,
                    "points": 43,
                    "goals_for": 46,
                    "goals_against": 60,
                    "goal_diff": -14,
                    "position": 15
          },
          "Osasuna": {
                    "team": "Osasuna",
                    "played": 38,
                    "points": 42,
                    "goals_for": 44,
                    "goals_against": 50,
                    "goal_diff": -6,
                    "position": 16
          },
          "Mallorca": {
                    "team": "Mallorca",
                    "played": 38,
                    "points": 42,
                    "goals_for": 47,
                    "goals_against": 57,
                    "goal_diff": -10,
                    "position": 17
          },
          "Levante": {
                    "team": "Levante",
                    "played": 38,
                    "points": 42,
                    "goals_for": 47,
                    "goals_against": 61,
                    "goal_diff": -14,
                    "position": 18
          },
          "Girona": {
                    "team": "Girona",
                    "played": 38,
                    "points": 41,
                    "goals_for": 39,
                    "goals_against": 55,
                    "goal_diff": -16,
                    "position": 19
          },
          "Oviedo": {
                    "team": "Oviedo",
                    "played": 38,
                    "points": 29,
                    "goals_for": 26,
                    "goals_against": 60,
                    "goal_diff": -34,
                    "position": 20
          }
}
        
    if "soccer_spain_segunda_division" in league_key and season_code == "2526":
        return {
          "Santander": {
                    "team": "Santander",
                    "played": 42,
                    "points": 82,
                    "goals_for": 90,
                    "goals_against": 61,
                    "goal_diff": 29,
                    "position": 1
          },
          "La Coruna": {
                    "team": "La Coruna",
                    "played": 42,
                    "points": 77,
                    "goals_for": 65,
                    "goals_against": 44,
                    "goal_diff": 21,
                    "position": 2
          },
          "Almeria": {
                    "team": "Almeria",
                    "played": 42,
                    "points": 74,
                    "goals_for": 81,
                    "goals_against": 63,
                    "goal_diff": 18,
                    "position": 3
          },
          "Malaga": {
                    "team": "Malaga",
                    "played": 42,
                    "points": 73,
                    "goals_for": 75,
                    "goals_against": 52,
                    "goal_diff": 23,
                    "position": 4
          },
          "Las Palmas": {
                    "team": "Las Palmas",
                    "played": 42,
                    "points": 73,
                    "goals_for": 57,
                    "goals_against": 40,
                    "goal_diff": 17,
                    "position": 5
          },
          "Castellon": {
                    "team": "Castellon",
                    "played": 42,
                    "points": 72,
                    "goals_for": 70,
                    "goals_against": 51,
                    "goal_diff": 19,
                    "position": 6
          },
          "Burgos": {
                    "team": "Burgos",
                    "played": 42,
                    "points": 72,
                    "goals_for": 48,
                    "goals_against": 33,
                    "goal_diff": 15,
                    "position": 7
          },
          "Eibar": {
                    "team": "Eibar",
                    "played": 42,
                    "points": 67,
                    "goals_for": 52,
                    "goals_against": 40,
                    "goal_diff": 12,
                    "position": 8
          },
          "Sp Gijon": {
                    "team": "Sp Gijon",
                    "played": 42,
                    "points": 61,
                    "goals_for": 60,
                    "goals_against": 54,
                    "goal_diff": 6,
                    "position": 9
          },
          "Cordoba": {
                    "team": "Cordoba",
                    "played": 42,
                    "points": 61,
                    "goals_for": 57,
                    "goals_against": 61,
                    "goal_diff": -4,
                    "position": 10
          },
          "Ceuta": {
                    "team": "Ceuta",
                    "played": 42,
                    "points": 61,
                    "goals_for": 51,
                    "goals_against": 63,
                    "goal_diff": -12,
                    "position": 11
          },
          "Albacete": {
                    "team": "Albacete",
                    "played": 42,
                    "points": 59,
                    "goals_for": 56,
                    "goals_against": 55,
                    "goal_diff": 1,
                    "position": 12
          },
          "Andorra": {
                    "team": "Andorra",
                    "played": 42,
                    "points": 58,
                    "goals_for": 62,
                    "goals_against": 54,
                    "goal_diff": 8,
                    "position": 13
          },
          "Granada": {
                    "team": "Granada",
                    "played": 42,
                    "points": 48,
                    "goals_for": 50,
                    "goals_against": 56,
                    "goal_diff": -6,
                    "position": 14
          },
          "Sociedad B": {
                    "team": "Sociedad B",
                    "played": 42,
                    "points": 47,
                    "goals_for": 52,
                    "goals_against": 61,
                    "goal_diff": -9,
                    "position": 15
          },
          "Leganes": {
                    "team": "Leganes",
                    "played": 42,
                    "points": 46,
                    "goals_for": 43,
                    "goals_against": 51,
                    "goal_diff": -8,
                    "position": 16
          },
          "Valladolid": {
                    "team": "Valladolid",
                    "played": 42,
                    "points": 46,
                    "goals_for": 44,
                    "goals_against": 57,
                    "goal_diff": -13,
                    "position": 17
          },
          "Cadiz": {
                    "team": "Cadiz",
                    "played": 42,
                    "points": 43,
                    "goals_for": 41,
                    "goals_against": 61,
                    "goal_diff": -20,
                    "position": 18
          },
          "Mirandes": {
                    "team": "Mirandes",
                    "played": 42,
                    "points": 40,
                    "goals_for": 47,
                    "goals_against": 69,
                    "goal_diff": -22,
                    "position": 19
          },
          "Huesca": {
                    "team": "Huesca",
                    "played": 42,
                    "points": 38,
                    "goals_for": 41,
                    "goals_against": 63,
                    "goal_diff": -22,
                    "position": 20
          },
          "Cultural Leonesa": {
                    "team": "Cultural Leonesa",
                    "played": 42,
                    "points": 37,
                    "goals_for": 39,
                    "goals_against": 68,
                    "goal_diff": -29,
                    "position": 21
          },
          "Zaragoza": {
                    "team": "Zaragoza",
                    "played": 42,
                    "points": 36,
                    "goals_for": 35,
                    "goals_against": 59,
                    "goal_diff": -24,
                    "position": 22
          }
}

    # v2: desempate por enfrentamiento directo en LaLiga/Segunda.
    cache_key = f"final-table:v2:{_canonical_league_key(league_key)}:{season_code}"
    cached = _cache_get(HISTORY_CACHE, cache_key, HISTORY_CACHE_TTL_SECONDS)
    if cached is not None:
        return cached
    try:
        rows = _season_rows(fetch_league_history(league_key), season_code)
        # Una tabla se hace con la liguilla. Las eliminatorias que trae el
        # archivo europeo son historial para el H2H, no jornadas de nadie.
        rows = [row for row in rows if str(row.get("Stage") or "group") != "knockout"]
        table = _table_snapshot(rows) if rows else {}
    except Exception:
        table = {}
    _cache_set(HISTORY_CACHE, cache_key, table)
    return table


def _lookup_table_row(table: dict, team_name: str) -> dict:
    if not table or not team_name:
        return {}
    direct = table.get(team_name)
    if direct:
        return direct
    best_name = ""
    best_score = 0.0
    for candidate in table:
        score = _team_similarity_score(team_name, candidate)
        if score > best_score:
            best_name, best_score = candidate, score
    if best_name and best_score >= 0.80:
        return table.get(best_name) or {}
    return {}


def _team_season_preview(
    league_key: str,
    team_name: str,
    own_final_table: dict,
    season_code: str,
) -> dict:
    """Que se sabe de un equipo cuando la clasificacion actual no dice nada.

    La temporada pasada y el hecho de llegar ascendido o descendido son, en
    jornada 1, la mejor informacion disponible: no son un sustituto pobre de
    la clasificacion, son directamente el dato relevante.
    """
    label_season = _season_code_label(season_code)
    preview = {
        "team": team_name,
        "status": "desconocido",
        "last_season_code": season_code,
        "summary": "",
    }
    row = _lookup_table_row(own_final_table, team_name)
    if row:
        position = _safe_int(row.get("position"), None)
        points = _safe_int(row.get("points"), None)
        played = _safe_int(row.get("played"), None)
        preview.update(
            {
                "status": "continuidad",
                "last_season_league": _league_display_name(league_key),
                "last_season_position": position,
                "last_season_points": points,
                "last_season_played": played,
                "last_season_goal_diff": _safe_int(row.get("goal_diff"), None),
                "summary": (
                    f"{position}o con {points} pts en "
                    f"{_league_display_name(league_key)} {label_season}"
                    if position is not None and points is not None
                    else ""
                ),
            }
        )
        return preview

    siblings = LEAGUE_TIER_SIBLINGS.get(_canonical_league_key(league_key)) or {}
    for direction, status in (("below", "ascendido"), ("above", "descendido")):
        sibling_key = siblings.get(direction)
        if not sibling_key:
            continue
        sibling_table = _final_table_for_season(sibling_key, season_code)
        sibling_row = _lookup_table_row(sibling_table, team_name)
        if not sibling_row:
            continue
        position = _safe_int(sibling_row.get("position"), None)
        points = _safe_int(sibling_row.get("points"), None)
        preview.update(
            {
                "status": status,
                "last_season_league": _league_display_name(sibling_key),
                "last_season_position": position,
                "last_season_points": points,
                "last_season_played": _safe_int(sibling_row.get("played"), None),
                "last_season_goal_diff": _safe_int(sibling_row.get("goal_diff"), None),
                "summary": (
                    f"{status}: {position}o con {points} pts en "
                    f"{_league_display_name(sibling_key)} {label_season}"
                    if position is not None and points is not None
                    else f"{status} desde {_league_display_name(sibling_key)}"
                ),
            }
        )
        return preview

    preview["summary"] = f"sin registro en {label_season}"
    return preview


def _transfer_window_state(kickoff_dt: datetime | None) -> dict:
    """Estado aproximado de la ventana de fichajes.

    Es un hecho de calendario, no una afirmacion sobre ningun club: dice que
    el mercado sigue abierto, no que a un equipo le falten piezas. Quien
    aporta eso es el contador de noticias de mercado del propio equipo.
    """
    current = kickoff_dt or datetime.now(timezone.utc)
    if current.month in {7, 8}:
        return {
            "open": True,
            "phase": "verano",
            "note": (
                "ventana de fichajes de verano abierta (aprox. julio-agosto): "
                "las plantillas pueden no estar cerradas"
            ),
        }
    if current.month == 1:
        return {
            "open": True,
            "phase": "invierno",
            "note": "ventana de fichajes de invierno abierta (enero)",
        }
    return {"open": False, "phase": "cerrado", "note": ""}


def _season_preview_context(
    league_key: str,
    home_team: str,
    away_team: str,
    kickoff_dt: datetime | None,
    reliability: dict,
) -> dict:
    """Contexto sustitutivo cuando la clasificacion no es utilizable."""
    season_code = _previous_season_code(league_key, kickoff_dt)
    try:
        own_final_table = _final_table_for_season(league_key, season_code)
    except Exception:
        own_final_table = {}
    home = _team_season_preview(league_key, home_team, own_final_table, season_code)
    away = _team_season_preview(league_key, away_team, own_final_table, season_code)

    headline_parts = []
    for side, preview in (("local", home), ("visitante", away)):
        summary = str(preview.get("summary") or "").strip()
        if summary:
            headline_parts.append(f"{side} {summary}")
    newcomers = [
        preview.get("team")
        for preview in (home, away)
        if preview.get("status") in {"ascendido", "descendido"}
    ]
    return {
        "active": True,
        "regime": reliability.get("regime", "preseason"),
        "reason": reliability.get("reason", ""),
        "matchdays_played": reliability.get("median_played", 0),
        "reference_season": season_code,
        "reference_season_label": _season_code_label(season_code),
        "home": home,
        "away": away,
        "has_newcomer": bool(newcomers),
        "headline": "; ".join(headline_parts),
        "transfer_window": _transfer_window_state(kickoff_dt),
        "guidance": (
            "Sin clasificacion util. Apoyate en cuotas, cierre de plantilla, "
            "cambios de entrenador, historico del enfrentamiento y factor campo."
        ),
    }


TRANSFER_RUMOUR_MAX_AGE_DAYS = max(
    3, int(os.getenv("QUINIAI_TRANSFER_RUMOUR_MAX_AGE_DAYS", "21") or 21)
)
_CATEGORIAS_DE_MERCADO = {"signing", "departure"}


def _rumor_caducado(item: dict, ahora: datetime | None = None) -> str:
    """Motivo por el que un rumor de fichaje ya no vale, o "" si vale.

    Solo afecta a operaciones NO confirmadas (altas y salidas): un fichaje
    oficial es un hecho y se queda. Un rumor caduca si:
    - tiene mas de TRANSFER_RUMOUR_MAX_AGE_DAYS dias (21 por defecto), o
    - se publico con la ventana de fichajes abierta y la ventana ya cerro: si
      no se confirmo entonces, ya no puede pasar hasta la siguiente.
    En la J11 llegaban al contexto "fichaje inminente" de finales de julio y
    agosto con el mercado cerrado desde el 1 de septiembre.
    """
    if not isinstance(item, dict) or item.get("category") not in _CATEGORIAS_DE_MERCADO:
        return ""
    if item.get("fact_status") == "confirmed":
        return ""
    publicado = _parse_published_at(str(item.get("published_at", "")).strip())
    if publicado is None:
        return ""
    ahora = ahora or datetime.now(timezone.utc)
    edad = (ahora - publicado).total_seconds() / 86400.0
    if edad > TRANSFER_RUMOUR_MAX_AGE_DAYS:
        return f"rumor de {int(edad)} dias (maximo {TRANSFER_RUMOUR_MAX_AGE_DAYS})"
    ventana_entonces = _transfer_window_state(publicado)
    ventana_ahora = _transfer_window_state(ahora)
    if ventana_entonces.get("open") and not ventana_ahora.get("open"):
        return f"rumor de la ventana de {ventana_entonces.get('phase')} ya cerrada"
    return ""


def _sin_rumores_caducados(items: list, ahora: datetime | None = None) -> tuple[list, int]:
    buenos = [item for item in items or [] if not _rumor_caducado(item, ahora)]
    return buenos, len(items or []) - len(buenos)


def _quitar_rumores_caducados(match: dict, ahora: datetime | None = None) -> int:
    """Lo mismo para un partido ya guardado, que no vuelve a enriquecerse."""
    transicion = ((match.get("competition_context") or {}).get("season_transition") or {})
    quitados = 0
    for side in ("home", "away"):
        lado = transicion.get(side)
        if isinstance(lado, dict):
            for clave in ("transfer_reports", "departure_reports", "all_evidence"):
                if isinstance(lado.get(clave), list):
                    buenos, n = _sin_rumores_caducados(lado[clave], ahora)
                    if n:
                        lado[clave] = buenos
                        quitados += n if clave != "all_evidence" else 0
            if isinstance(lado.get("all_evidence"), list):
                lado["evidence_count"] = len(lado["all_evidence"])
        contexto = match.get(f"{side}_team_context") or {}
        noticias = contexto.get("season_transition_news")
        if isinstance(noticias, dict) and isinstance(noticias.get("items"), list):
            buenos, n = _sin_rumores_caducados(noticias["items"], ahora)
            if n:
                noticias["items"] = buenos
    if quitados:
        _rehacer_briefing_de_plantillas(match)
    return quitados


def _build_team_season_transition(
    team_name: str,
    previous_season: dict,
    news_payload: dict,
) -> dict:
    """Combina rendimiento previo y hechos recientes sin rellenar huecos."""
    items, rumores_caducados = _sin_rumores_caducados(list((news_payload or {}).get("items") or []))
    grouped = {
        category: [item for item in items if item.get("category") == category][:5]
        for category in [
            "signing",
            "departure",
            "coach",
            "availability",
            "preseason",
            "promotion_history",
            "squad",
            "morale",
        ]
    }
    confirmed_signings = [
        item for item in grouped["signing"] if item.get("fact_status") == "confirmed"
    ]
    reported_signings = [
        item for item in grouped["signing"] if item.get("fact_status") != "confirmed"
    ]
    confirmed_departures = [
        item for item in grouped["departure"] if item.get("fact_status") == "confirmed"
    ]
    reported_departures = [
        item for item in grouped["departure"] if item.get("fact_status") != "confirmed"
    ]
    facts = []
    previous_summary = str((previous_season or {}).get("summary") or "").strip()
    if previous_summary:
        facts.append(f"temporada anterior: {previous_summary}")
    if confirmed_signings:
        facts.append(f"{len(confirmed_signings)} altas/refuerzos confirmados")
    if reported_signings:
        facts.append(f"{len(reported_signings)} posibles altas u operaciones")
    if confirmed_departures:
        facts.append(f"{len(confirmed_departures)} salidas confirmadas")
    if reported_departures:
        facts.append(f"{len(reported_departures)} posibles salidas")
    labels = {
        "coach": "cambios de entrenador",
        "availability": "bajas/disponibilidad",
        "preseason": "señales de pretemporada",
        "promotion_history": "señales de ascenso/descenso",
        "squad": "noticias de plantilla",
        "morale": "señales de vestuario",
    }
    for category, label in labels.items():
        count = len(grouped[category])
        if count:
            facts.append(f"{count} {label}")
    evidence_count = len(items)
    return {
        "team": team_name,
        "previous_season": previous_season or {},
        "coverage": (news_payload or {}).get("coverage", "none"),
        "lookback_days": (news_payload or {}).get(
            "lookback_days", SEASON_TRANSITION_NEWS_MAX_AGE_DAYS
        ),
        "evidence_count": evidence_count,
        "signings": confirmed_signings,
        "transfer_reports": reported_signings,
        "departures": confirmed_departures,
        "departure_reports": reported_departures,
        "coach_changes": grouped["coach"],
        "availability": grouped["availability"],
        "preseason": grouped["preseason"],
        "promotion_history": grouped["promotion_history"],
        "squad_news": grouped["squad"],
        "morale": grouped["morale"],
        "all_evidence": items[:SEASON_TRANSITION_NEWS_ITEMS],
        "stale_rumours_dropped": rumores_caducados,
        "summary": "; ".join(facts)
        if facts
        else (
            "sin hechos recientes verificados en las fuentes consultadas; "
            "esto no significa que la plantilla no haya cambiado"
        ),
    }


def _build_match_season_transition(
    home_team: str,
    away_team: str,
    season_preview: dict,
    home_news: dict,
    away_news: dict,
) -> dict:
    home = _build_team_season_transition(
        home_team, (season_preview or {}).get("home") or {}, home_news
    )
    away = _build_team_season_transition(
        away_team, (season_preview or {}).get("away") or {}, away_news
    )
    return {
        "active": bool((season_preview or {}).get("active")),
        "home": home,
        "away": away,
        "evidence_count": home.get("evidence_count", 0) + away.get("evidence_count", 0),
        "analysis_priorities": [
            "Usar la temporada anterior como base cuando la tabla actual no tenga muestra.",
            "Valorar altas, salidas, entrenador, bajas y pretemporada por titular, fuente y fecha.",
            "No convertir ausencia de noticias en plantilla completa ni en estabilidad confirmada.",
            "Usar cuotas como prior, no como sustituto del contexto deportivo.",
        ],
    }


def _etiqueta_sin_objetivos(reliability: dict) -> str:
    """Texto de contexto competitivo cuando la tabla no da para objetivos."""
    if reliability.get("regime") == "early_sample":
        matchdays = float(reliability.get("median_played") or 0)
        return (
            f"muestra corta ({_matchday_count_label(matchdays)}): la posicion es "
            "un hecho, las distancias en puntos todavia no son senal; "
            "no hay objetivo competitivo que perseguir"
        )
    return (
        "sin clasificacion util: "
        f"{reliability.get('reason') or 'sin muestra'}. "
        "No hay ni lider, ni descenso, ni puestos europeos que perseguir"
    )


def _season_competitive_context(
    league_key: str,
    table_snapshot: dict,
    home_team: str,
    away_team: str,
    kickoff_dt: datetime | None,
    expected_teams: int | None = None,
) -> dict:
    reliability = _table_reliability(
        table_snapshot,
        league_key=league_key,
        expected_teams=expected_teams,
    )
    expected = reliability.get("expected_teams")
    home_row = table_snapshot.get(home_team) or {}
    away_row = table_snapshot.get(away_team) or {}

    # Puerta unica: con la tabla sin muestra no se emite ningun objetivo, ni
    # duelo directo, ni etiqueta de contexto competitivo. Los tres call sites
    # de esta funcion quedan cubiertos aqui.
    if not reliability.get("objectives_usable"):
        phase = _season_context_phase(
            kickoff_dt,
            table_snapshot,
            home_row or away_row,
            expected,
            league_key,
        )
        preview = _season_preview_context(
            league_key,
            home_team,
            away_team,
            kickoff_dt,
            reliability,
        )
        label = _etiqueta_sin_objetivos(reliability)
        return {
            "season_context_phase": phase,
            "home_objective": {},
            "away_objective": {},
            "direct_rivalry": {"is_direct_rivalry": False, "direct_rivalry_index": 0},
            "competitive_stakes_label": label,
            "table_reliability": reliability,
            "season_preview": preview,
        }

    home_objective = _team_objective_context(
        league_key, table_snapshot, home_team, kickoff_dt, expected
    )
    away_objective = _team_objective_context(
        league_key, table_snapshot, away_team, kickoff_dt, expected
    )
    rivalry = _direct_rivalry_context(home_objective, away_objective, home_row, away_row)
    phase = home_objective.get("season_context_phase") or away_objective.get("season_context_phase") or {}
    label = _competitive_stakes_label(home_objective, away_objective, rivalry)
    return {
        "season_context_phase": phase,
        "home_objective": home_objective,
        "away_objective": away_objective,
        "direct_rivalry": rivalry,
        "competitive_stakes_label": label,
        "table_reliability": reliability,
        "season_preview": {"active": False},
    }


def _fatigue_rating(days_since_last_match: int | None, recent_match_count: int) -> str:
    if days_since_last_match is None:
        return "unknown"
    if days_since_last_match <= 2 or recent_match_count >= 4:
        return "high"
    if days_since_last_match <= 4 or recent_match_count >= 3:
        return "medium"
    return "low"


def _nearest_index(target: datetime, candidates: list[str], candidates_tz=None) -> int | None:
    """Indice de la hora mas cercana a `target`.

    `candidates_tz` es la zona de las horas de `candidates` cuando vienen sin
    zona (Open-Meteo con timezone=auto las da en hora local). Sin ella se
    tomaban como si fueran de la zona del kickoff (UTC) y la prevision salia
    dos horas antes en Espana: la del Madrid CFF F de las 18:00 era la de las 14:00.
    """
    best_index = None
    best_delta = None
    for idx, candidate in enumerate(candidates):
        candidate_dt = _parse_iso_datetime(candidate)
        if not candidate_dt:
            continue
        if candidate_dt.tzinfo is None and candidates_tz is not None and target.tzinfo is not None:
            candidate_dt = candidate_dt.replace(tzinfo=candidates_tz)
        elif candidate_dt.tzinfo is None and target.tzinfo is not None:
            candidate_dt = candidate_dt.replace(tzinfo=target.tzinfo)
        elif candidate_dt.tzinfo is not None and target.tzinfo is None:
            target = target.replace(tzinfo=candidate_dt.tzinfo)
        delta = abs((candidate_dt - target).total_seconds())
        if best_delta is None or delta < best_delta:
            best_delta = delta
            best_index = idx
    return best_index


def _zona_de_open_meteo(data: dict):
    """Zona de las horas de una respuesta de Open-Meteo (timezone=auto)."""
    nombre = str((data or {}).get("timezone") or "").strip()
    if nombre and nombre.upper() not in {"GMT", "UTC"}:
        try:
            return ZoneInfo(nombre)
        except Exception:
            pass
    try:
        return timezone(timedelta(seconds=int((data or {}).get("utc_offset_seconds") or 0)))
    except (TypeError, ValueError):
        return timezone.utc


def fetch_weather_context(profile: dict, kickoff: str) -> dict:
    latitude = profile.get("latitude")
    longitude = profile.get("longitude")
    kickoff_dt = _parse_iso_datetime(kickoff)
    if latitude is None or longitude is None or kickoff_dt is None:
        return {}
    # La hora va en la clave: con solo el dia, dos partidos en la misma ciudad
    # y dia (o el mismo con la hora corregida) compartian prevision.
    cache_key = (
        f"v2|{round(float(latitude), 3)}|{round(float(longitude), 3)}|"
        f"{kickoff_dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H')}"
    )
    cached = _cache_get(WEATHER_CACHE, cache_key, WEATHER_CACHE_TTL_SECONDS)
    if cached:
        return cached
    try:
        data = _request_json(
            OPEN_METEO_FORECAST_URL,
            params={
                "latitude": latitude,
                "longitude": longitude,
                "hourly": ",".join(
                    [
                        "temperature_2m",
                        "precipitation_probability",
                        "precipitation",
                        "wind_speed_10m",
                        "wind_gusts_10m",
                        "weather_code",
                    ]
                ),
                "timezone": "auto",
                "forecast_days": 7,
            },
            timeout=20,
        )
    except Exception:
        return {}
    hourly = data.get("hourly") or {}
    times = hourly.get("time") or []
    idx = _nearest_index(kickoff_dt, times, _zona_de_open_meteo(data))
    if idx is None:
        return {}
    weather = {
        "timezone": data.get("timezone", ""),
        "forecast_time": times[idx],
        "temperature_c": (hourly.get("temperature_2m") or [None])[idx],
        "precipitation_probability": (hourly.get("precipitation_probability") or [None])[idx],
        "precipitation_mm": (hourly.get("precipitation") or [None])[idx],
        "wind_speed_kmh": (hourly.get("wind_speed_10m") or [None])[idx],
        "wind_gusts_kmh": (hourly.get("wind_gusts_10m") or [None])[idx],
        "weather_code": (hourly.get("weather_code") or [None])[idx],
    }
    _cache_set(WEATHER_CACHE, cache_key, weather)
    return weather


def _weather_risk(weather: dict) -> str:
    if not weather:
        return "unknown"
    precipitation_probability = weather.get("precipitation_probability") or 0
    wind_gusts = weather.get("wind_gusts_kmh") or 0
    precipitation_mm = weather.get("precipitation_mm") or 0
    if precipitation_probability >= 70 or precipitation_mm >= 2 or wind_gusts >= 45:
        return "high"
    if precipitation_probability >= 40 or wind_gusts >= 30:
        return "medium"
    return "low"


def _haversine_km(lat1, lon1, lat2, lon2) -> float | None:
    if None in {lat1, lon1, lat2, lon2}:
        return None
    earth_radius_km = 6371.0
    lat1_rad = math.radians(float(lat1))
    lon1_rad = math.radians(float(lon1))
    lat2_rad = math.radians(float(lat2))
    lon2_rad = math.radians(float(lon2))
    dlat = lat2_rad - lat1_rad
    dlon = lon2_rad - lon1_rad
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(dlon / 2) ** 2
    )
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return round(earth_radius_km * c, 1)


def _build_travel_context(
    home_profile: dict,
    away_profile: dict,
    league_key: str = "",
    league_country_label: str = "",
) -> dict:
    """Contexto de viaje con techo de plausibilidad.

    Última barrera: aunque una coordenada mala se cuele, un partido de liga
    doméstica no puede tener un viaje de 11.421 km. Si la distancia es
    imposible no se publica ninguna. Preferimos un dato ausente a uno falso
    que acabe escrito en el PDF del usuario como "viaje 11421 km".
    """
    home_profile = home_profile or {}
    away_profile = away_profile or {}
    distance_km = _haversine_km(
        home_profile.get("latitude"),
        home_profile.get("longitude"),
        away_profile.get("latitude"),
        away_profile.get("longitude"),
    )
    home_code = str(home_profile.get("country_code") or "").strip().upper()
    away_code = str(away_profile.get("country_code") or "").strip().upper()
    # En una liga nacional no hay viajes internacionales. Si los paises no
    # coinciden es que uno de los dos esta mal situado: antes eso quitaba el
    # tope justo cuando mas falta hacia (Rangers "en Austria", 1.549 km).
    league_country = str(PAIS_DE_LA_LIGA.get(_canonical_league_key(league_key)) or "").upper()
    international = bool(
        home_code and away_code and home_code != away_code and not league_country
    )

    rejected_reason = ""
    descolocado = next(
        (codigo for codigo in (home_code, away_code) if league_country and codigo and codigo != league_country),
        "",
    )
    if distance_km is not None and descolocado:
        rejected_reason = (
            f"un equipo de una liga de {league_country} situado en {descolocado}: "
            "coordenadas no fiables"
        )
        distance_km = None
    elif distance_km is not None and not international:
        country = league_country or home_code or away_code
        ceiling = _tope_de_viaje(league_key, country, home_profile, away_profile)
        if distance_km > ceiling:
            rejected_reason = (
                f"{distance_km:g} km es imposible dentro de {country or 'el pais'} "
                f"(maximo creible {ceiling} km): coordenadas no fiables"
            )
            distance_km = None

    pais_de_la_liga = PAISES_DE_CLUBES.get(league_country, "") or league_country_label

    def _pais(perfil: dict, codigo: str) -> str:
        if league_country and codigo and codigo != league_country:
            return pais_de_la_liga
        return perfil.get("country", "") or league_country_label

    context = {
        "distance_km": distance_km,
        "distance_bucket": _distance_bucket(distance_km),
        "home_country": _pais(home_profile, home_code),
        "away_country": _pais(away_profile, away_code),
        "international_trip": international,
    }
    if rejected_reason:
        context["distance_rejected_reason"] = rejected_reason
    return context


def _distance_bucket(distance_km: float | None) -> str:
    if distance_km is None:
        return "unknown"
    if distance_km < 100:
        return "local"
    if distance_km < 300:
        return "short"
    if distance_km < 800:
        return "medium"
    if distance_km < 1500:
        return "long"
    return "very_long"


def _odds_probabilities(odds: dict) -> dict:
    implied = {}
    total = 0.0
    for key, value in odds.items():
        if value:
            prob = 1.0 / float(value)
            implied[key] = prob
            total += prob
    normalized = {}
    for key, value in implied.items():
        normalized[key] = round((value / total) * 100, 2) if total else None
    return {
        "implied_percent": {key: round(value * 100, 2) for key, value in implied.items()},
        "normalized_percent": normalized,
        "overround_percent": round(max(0.0, (total - 1.0) * 100), 2),
        "source": "odds",
    }


def _rotation_risk(signals: dict) -> str:
    injury = signals.get("injury_count", 0)
    rotation = signals.get("rotation_count", 0)
    europe = signals.get("europe_count", 0)
    if injury >= 2 or (rotation >= 1 and europe >= 1):
        return "high"
    if injury >= 1 or rotation >= 1 or europe >= 1:
        return "medium"
    return "low"


def _source_health_summary(competition_headlines: dict) -> dict:
    sources_total = 0
    sources_ok = 0
    fresh_headlines = 0
    stale_headlines = 0
    for payload in competition_headlines.values():
        for source in payload.get("source_health", []):
            sources_total += 1
            if source.get("ok"):
                sources_ok += 1
        for item in payload.get("items", []):
            age_days = _news_age_days(str(item.get("published_at", "")).strip())
            if age_days is None or age_days <= COMPETITION_NEWS_MAX_AGE_DAYS:
                fresh_headlines += 1
            else:
                stale_headlines += 1
    return {
        "sources_total": sources_total,
        "sources_ok": sources_ok,
        "fresh_headlines": fresh_headlines,
        "stale_headlines": stale_headlines,
    }


def _focus_match_digest(match: dict) -> list[str]:
    digest = []
    weather_risk = (match.get("match_signals") or {}).get("weather_risk", "")
    if weather_risk == "high":
        digest.append("clima duro")
    travel_bucket = (match.get("travel_context") or {}).get("distance_bucket", "")
    if travel_bucket in {"long", "very_long"}:
        digest.append("viaje largo")
    home_inj = (match.get("structured_context") or {}).get("injury_context", {}).get("home_team", {}).get("count", 0)
    away_inj = (match.get("structured_context") or {}).get("injury_context", {}).get("away_team", {}).get("count", 0)
    if home_inj:
        digest.append(f"bajas local {home_inj}")
    if away_inj:
        digest.append(f"bajas visitante {away_inj}")
    home_news_signals = (match.get("home_team_context") or {}).get("focus_news", {}).get("signals", {})
    away_news_signals = (match.get("away_team_context") or {}).get("focus_news", {}).get("signals", {})
    if (home_news_signals.get("morale_count", 0) or away_news_signals.get("morale_count", 0)):
        digest.append("contexto mental")
    if (home_news_signals.get("squad_count", 0) or away_news_signals.get("squad_count", 0)):
        digest.append("convocatoria")
    referee_name = (match.get("structured_context") or {}).get("referee_context", {}).get("assigned_referee", "")
    if referee_name:
        digest.append("arbitro identificado")
    home_fatigue = (match.get("schedule_context") or {}).get("home", {}).get("fatigue", "")
    away_fatigue = (match.get("schedule_context") or {}).get("away", {}).get("fatigue", "")
    if home_fatigue == "high" or away_fatigue == "high":
        digest.append("calendario apretado")
    future_home = (match.get("competition_context") or {}).get("home_future_difficulty", {})
    future_away = (match.get("competition_context") or {}).get("away_future_difficulty", {})
    if future_home.get("label") in {"high", "critical"} or future_away.get("label") in {"high", "critical"}:
        digest.append("ventana dura")
    competition = match.get("competition_context") or {}
    if (competition.get("direct_rivalry") or {}).get("is_direct_rivalry"):
        digest.append("duelo directo")
    elif competition.get("competitive_stakes_label"):
        digest.append("objetivo competitivo")
    if (competition.get("home_rotation_context") or {}).get("risk") == "high" or (
        competition.get("away_rotation_context") or {}
    ).get("risk") == "high":
        digest.append("rotacion probable")
    return digest[:4]


def _brief_headlines(items: list[dict], limit: int = 4) -> list[str]:
    headlines = []
    for item in items[:limit]:
        title = str(item.get("title", "")).strip()
        source = str(item.get("source", "")).strip()
        if not title:
            continue
        headlines.append(f"{title} [{source}]".strip())
    return headlines


def _quiniela_slot_labels(match: dict) -> list[str]:
    labels = []
    for slot in match.get("quiniela_slots") or []:
        jornada = slot.get("jornada")
        position = slot.get("position")
        if not jornada or not position:
            continue
        label = f"J{jornada} · {position}"
        if slot.get("pleno15"):
            label += " · pleno al 15"
        labels.append(label)
    return labels


def _official_quiniela_percentages_line(match: dict) -> str:
    percentages = match.get("official_quiniela_percentages") or {}
    if not _has_nonempty_percentages(percentages):
        for slot in match.get("quiniela_slots") or []:
            percentages = (slot.get("percentages") or {}).get("lae") or {}
            if _has_nonempty_percentages(percentages):
                break
    if not _has_nonempty_percentages(percentages):
        return "Sin porcentaje oficial LAE disponible"
    return (
        f"LAE/Loterias 1={percentages.get('1', '-')}, "
        f"X={percentages.get('X', '-')}, 2={percentages.get('2', '-')}"
    )


def _fixture_summary(fixtures: list[dict], limit: int = UPCOMING_FIXTURE_WINDOW) -> str:
    parts = []
    for fixture in fixtures[:limit]:
        opponent = str(fixture.get("opponent", "")).strip()
        if not opponent:
            continue
        venue = "casa" if fixture.get("venue") == "home" else "fuera"
        opponent_position = fixture.get("opponent_position")
        if opponent_position:
            parts.append(f"{venue} vs {opponent} ({opponent_position}º)")
        else:
            parts.append(f"{venue} vs {opponent}")
    return "; ".join(parts) or "sin calendario cercano detectado"


def _render_fixture_list_html(fixtures: list[dict], limit: int = 4) -> str:
    rows = []
    for fixture in fixtures[:limit]:
        opponent = str(fixture.get("opponent", "")).strip()
        if not opponent:
            continue
        venue = "casa" if fixture.get("venue") == "home" else "fuera"
        kickoff = str(fixture.get("date", "")).strip() or str(fixture.get("kickoff", "")).strip()
        opponent_position = fixture.get("opponent_position")
        opponent_points = fixture.get("opponent_points")
        tail = []
        if opponent_position:
            tail.append(f"{opponent_position}º")
        if opponent_points is not None:
            tail.append(f"{opponent_points} pts")
        suffix = f" [{' · '.join(tail)}]" if tail else ""
        rows.append(f"{kickoff} · {venue} vs {opponent}{suffix}".strip())
    return _bullet_list_html(rows)


def _fixture_summary_deep(fixtures: list[dict], limit: int = UPCOMING_FIXTURE_WINDOW) -> str:
    parts = []
    for fixture in fixtures[:limit]:
        opponent = str(fixture.get("opponent", "")).strip()
        if not opponent:
            continue
        venue = "casa" if fixture.get("venue") == "home" else "fuera"
        opponent_position = fixture.get("opponent_position")
        round_value = fixture.get("round")
        suffix = f" ({opponent_position}Âº)" if opponent_position else ""
        if round_value:
            suffix += f" J{round_value}"
        parts.append(f"{venue} vs {opponent}{suffix}")
    return "; ".join(parts) or "sin calendario cercano detectado"


def _render_fixture_list_html_deep(fixtures: list[dict], limit: int = UPCOMING_FIXTURE_WINDOW) -> str:
    rows = []
    for fixture in fixtures[:limit]:
        opponent = str(fixture.get("opponent", "")).strip()
        if not opponent:
            continue
        venue = "casa" if fixture.get("venue") == "home" else "fuera"
        kickoff = str(fixture.get("date", "")).strip() or str(fixture.get("kickoff", "")).strip()
        opponent_position = fixture.get("opponent_position")
        opponent_points = fixture.get("opponent_points")
        round_value = fixture.get("round")
        tail = []
        if opponent_position:
            tail.append(f"{opponent_position}Âº")
        if opponent_points is not None:
            tail.append(f"{opponent_points} pts")
        if round_value:
            tail.append(f"J{round_value}")
        suffix = f" [{' Â· '.join(tail)}]" if tail else ""
        rows.append(f"{kickoff} Â· {venue} vs {opponent}{suffix}".strip())
    return _bullet_list_html(rows)


def _future_window_summary(future_difficulty: dict) -> str:
    if not future_difficulty:
        return "sin ventana futura calculada"
    hard = future_difficulty.get("hard_opponents") or []
    hard_text = ", ".join(hard[:4]) if hard else "sin rivales top-8 detectados"
    coverage_note = ""
    if _safe_int(future_difficulty.get("matches"), 0) < UPCOMING_FIXTURE_WINDOW:
        coverage_note = " (resto de temporada detectado)"
    return (
        f"{future_difficulty.get('matches', 0)} partidos, "
        f"indice {future_difficulty.get('difficulty_index', '-')}, "
        f"top-6={future_difficulty.get('top6_matches', 0)}, "
        f"top-8={future_difficulty.get('top8_matches', 0)}, "
        f"nivel {future_difficulty.get('label', '-')}, rivales duros: {hard_text}{coverage_note}"
    )


def _is_high_importance_nonleague_fixture(fixture: dict) -> bool:
    text = " ".join(
        str(fixture.get(key, "")).lower()
        for key in ["league", "stage", "round", "opponent", "source"]
    )
    return any(
        token in text
        for token in [
            "champions league",
            "uefa champions",
            "champs_league",
            "uefa_champs",
            "soccer_uefa_champs_league",
            "europa league",
            "europa_league",
            "conference league",
            "conference_league",
            "copa del rey",
            "fa cup",
            "efl cup",
            "semifinal",
            "semi-final",
            "final",
        ]
    )


def _fixture_competition_label(fixture: dict) -> str:
    raw = str(fixture.get("league", "")).strip()
    normalized = raw.lower()
    labels = {
        "soccer_uefa_champs_league": "UEFA Champions League",
        "soccer_uefa_europa_league": "UEFA Europa League",
        "soccer_uefa_europa_conference_league": "UEFA Conference League",
    }
    return labels.get(normalized, raw or "competicion europea/copera")


# ---------------------------------------------------------------------------
# Proximos partidos: cada uno con SU competicion.
#
# J11, España - Chequia (Nations League): "proximos local: fuera vs Croatia
# (22º) | casa vs England (42º)". Esos puestos salian de una tabla unica con
# las 54 selecciones de la Nations League (ligas A a D mezcladas), y se le
# ponian a cualquier proximo partido. En Liga F pasaba otra cosa: el feed de
# cuotas solo tiene competiciones masculinas y "Barcelona" casaba con el
# Barcelona masculino, asi que los proximos de BARCELONA (F) eran Getafe,
# Galatasaray y Betis -los del masculino- y a "Real Sociedad" le caia el 15º de
# la Liga F.
#
# Regla: primero se decide de que competicion es cada partido. Un puesto solo
# se muestra si sale de la tabla verificada de ESA competicion, y siempre con
# su nombre ("Nations League, 2º grupo A3"). Si no, la competicion sin puesto.
# Un numero suelto que pueda leerse como otra cosa no se muestra nunca.
# ---------------------------------------------------------------------------

# Competiciones que se juegan por grupos: el puesto que vale es el del grupo, y
# sale de la clasificacion de ESPN.
COMPETICIONES_POR_GRUPOS = dict(SLUG_POR_COMPETICION_DE_GRUPOS)
_ESPN_SLUGS_TORNEOS = _ESPN_SLUGS_TORNEOS_M + _ESPN_SLUGS_TORNEOS_F
_COMPETICION_POR_SLUG_DE_GRUPOS = {slug: clave for clave, slug in COMPETICIONES_POR_GRUPOS.items()}
# Torneos de verano: grupos a una vuelta. Jugados los tres partidos, el grupo se
# acabo y lo que viene es eliminatoria. Tambien descarta la tabla de la edicion
# anterior, que ESPN sigue sirviendo hasta que empieza la nueva.
COMPETICIONES_DE_GRUPOS_A_UNA_VUELTA = {
    "soccer_fifa_world_cup",
    "soccer_conmebol_copa_america",
    "soccer_uefa_european_championship",
    "soccer_fifa_olympics",
    "soccer_fifa_womens_world_cup",
    "soccer_uefa_womens_euro",
    "soccer_fifa_womens_olympics",
}

# Nombre de competicion tal como lo escriben las fuentes -> clave del worker.
_ALIAS_COMPETICION = {
    "uefa nations league": "soccer_uefa_nations_league",
    "nations league": "soccer_uefa_nations_league",
    "fifa world cup qualifying uefa": "soccer_fifa_world_cup_qualifiers_europe",
    "world cup qualifying uefa": "soccer_fifa_world_cup_qualifiers_europe",
    "fifa world cup qualifying": "soccer_fifa_world_cup_qualifiers_europe",
    "world cup qualification uefa": "soccer_fifa_world_cup_qualifiers_europe",
    "uefa european championship qualifying": "soccer_uefa_euro_qualification",
    "uefa euro qualifying": "soccer_uefa_euro_qualification",
    "euro qualifying": "soccer_uefa_euro_qualification",
    "international friendly": "soccer_international_friendlies",
    "international friendlies": "soccer_international_friendlies",
    "friendly international": "soccer_international_friendlies",
    "amistoso internacional": "soccer_international_friendlies",
    "spanish laliga 2": "soccer_spain_segunda_division",
    "spanish la liga 2": "soccer_spain_segunda_division",
    "laliga hypermotion": "soccer_spain_segunda_division",
    "spanish liga f": "sportsdb_5106",
    "spanish liga f women": "sportsdb_5106",
    "liga f": "sportsdb_5106",
    "spanish primera division women": "sportsdb_5106",
    "spanish primera division femenina": "sportsdb_5106",
    "primera division femenina": "sportsdb_5106",
    "spanish copa del rey": "soccer_spain_copa_del_rey",
    "copa del rey": "soccer_spain_copa_del_rey",
    "spanish copa de la reina": "soccer_spain_copa_de_la_reina",
    "copa de la reina": "soccer_spain_copa_de_la_reina",
    "uefa women s champions league": "soccer_uefa_womens_champions_league",
    "uefa womens champions league": "soccer_uefa_womens_champions_league",
    "women s champions league": "soccer_uefa_womens_champions_league",
}

_NOMBRE_CORTO_COMPETICION = {
    "soccer_spain_la_liga": "LaLiga",
    "soccer_spain_segunda_division": "Segunda División",
    "soccer_uefa_nations_league": "Nations League",
    "soccer_fifa_world_cup_qualifiers_europe": "Clasificación Mundial (UEFA)",
    "soccer_uefa_euro_qualification": "Clasificación Eurocopa",
    "soccer_international_friendlies": "amistoso",
    "soccer_spain_copa_del_rey": "Copa del Rey",
    "soccer_spain_copa_de_la_reina": "Copa de la Reina",
    "soccer_uefa_womens_champions_league": "Champions femenina",
    "soccer_fifa_world_cup": "Mundial",
    "soccer_conmebol_copa_america": "Copa América",
    "soccer_uefa_european_championship": "Eurocopa",
    "soccer_fifa_olympics": "Juegos Olímpicos",
    "soccer_fifa_womens_world_cup": "Mundial femenino",
    "soccer_uefa_womens_euro": "Eurocopa femenina",
    "soccer_fifa_womens_olympics": "Juegos Olímpicos femeninos",
    "soccer_uefa_womens_nations_league": "Nations League femenina",
}

# De donde vienen los partidos sin campo de liga: solo de las filas de la
# propia liga del partido (historico/calendario de esa competicion, rondas de
# esa liga, feed de cuotas de esa liga). Otra fuente sin liga = no se sabe.
_FUENTES_DE_LA_PROPIA_LIGA = {"football-data", "sportsdb-rounds", "odds-feed"}


def _pais_del_lado(match: dict, clave_lado: str) -> str:
    """Pais del club de un lado (perfil de viaje o pais guardado)."""
    viaje = match.get("travel_context") if isinstance(match.get("travel_context"), dict) else {}
    uefa = ((match.get("structured_context") or {}).get("uefa_match") or {}) if isinstance(match.get("structured_context"), dict) else {}
    for valor in (
        uefa.get(f"{clave_lado}_country"),
        viaje.get(f"{clave_lado}_country"),
        ((match.get(f"{clave_lado}_team_context") or {}) if isinstance(match.get(f"{clave_lado}_team_context"), dict) else {}).get("country"),
    ):
        if _ce.iso_de_pais(valor):
            return _ce.iso_de_pais(valor)
    return ""


def _competicion_de_proximo(fixture: dict, liga_partido: str) -> tuple[str, str]:
    """(clave, nombre) de la competicion de un proximo partido; ("", "") si no se sabe."""
    bruto = str(fixture.get("league") or "").strip()
    clave = ""
    normalizado = _normalize_team_name(bruto)
    if bruto:
        if bruto.startswith(("soccer_", "sportsdb_")) or bruto.isdigit():
            clave = _canonical_league_key(bruto)
        else:
            clave = _ALIAS_COMPETICION.get(normalizado, "") or _infer_league_key_from_sportsdb(
                {"strLeague": bruto, "idLeague": str(fixture.get("league_id") or "")}
            )
            if not clave and str(fixture.get("league_id") or "").strip():
                clave = _canonical_league_key(str(fixture.get("league_id")).strip())
        if not clave:
            # Se sabe como se llama aunque no tengamos clave: se muestra el nombre.
            return f"nombre:{normalizado}", bruto
    else:
        fuentes = {f for f in str(fixture.get("source") or "").split("+") if f}
        if fuentes and fuentes <= _FUENTES_DE_LA_PROPIA_LIGA and liga_partido:
            clave = liga_partido
    if not clave:
        return "", ""
    nombre = _NOMBRE_CORTO_COMPETICION.get(clave) or _league_display_name(clave, bruto)
    if nombre in {"Liga no resuelta", "-"}:
        nombre = bruto or ""
    return clave, nombre


def _competicion_es_femenina(clave: str, nombre: str) -> bool | None:
    """True/False si la competicion sella la categoria; None si no se sabe."""
    if not clave:
        return None
    if clave in {"sportsdb_5106", "soccer_spain_copa_de_la_reina", "soccer_uefa_womens_champions_league"}:
        return True
    texto = f"{clave} {nombre}".lower()
    if _MARCAS_FEMENINAS_RE.search(texto) or "liga f" in texto:
        return True
    if clave.startswith("soccer_"):
        # Las claves soccer_* del feed de cuotas son todas masculinas.
        return False
    return None


def _espn_clasificacion_por_grupos(slug: str) -> dict:
    clave = f"espn:grupos:v1:{slug}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, 2 * 3600)
    if cached is not None:
        return dict(cached)
    if not ESPN_ENABLED:
        return dict(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or {})
    try:
        data = _request_json(ESPN_STANDINGS_URL.format(slug=slug), timeout=15)
    except Exception as exc:
        print(f"[espn] grupos {slug}: {exc}")
        return dict(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or {})
    tabla = _espn_parse_grupos(data if isinstance(data, dict) else {})
    if tabla:
        _cache_set(EXTERNAL_FEEDS_CACHE, clave, tabla)
    return tabla


# Como escribe ESPN algunas selecciones que las demas fuentes llaman distinto.
_ALIAS_SELECCION_ESPN = {
    "czech republic": "Czechia",
    "rep checa": "Czechia",
    "republica checa": "Czechia",
    "turkey": "Türkiye",
    "turquia": "Türkiye",
    "bosnia and herzegovina": "Bosnia-Herzegovina",
    "bosnia herzegovina": "Bosnia-Herzegovina",
    "ireland": "Republic of Ireland",
    "irlanda": "Republic of Ireland",
    "macedonia": "North Macedonia",
    "fyr macedonia": "North Macedonia",
    "faroe islands": "Faroe Islands",
    "islas feroe": "Faroe Islands",
}


def _fila_de_grupo(grupos: dict, nombres: list[str]) -> dict:
    nombres = [n for n in dict.fromkeys(str(x or "").strip() for x in nombres) if n]
    ampliados = list(nombres)
    for n in nombres:
        for extra in (_canonical_team_name(n), _ALIAS_SELECCION_ESPN.get(_normalize_team_name(n), "")):
            if extra and extra not in ampliados:
                ampliados.append(extra)
    for n in list(ampliados):
        alias = _ALIAS_SELECCION_ESPN.get(_normalize_team_name(n), "")
        if alias and alias not in ampliados:
            ampliados.append(alias)
    if any(str(n).endswith(" U23") for n in grupos or {}):
        # Los Juegos masculinos son sub-23 y ESPN lo escribe en el nombre; el
        # comparador toma "U23" por un filial y no los emparejaba.
        ampliados += [f"{n} U23" for n in list(ampliados)]
    return _espn_fila_de(grupos, ampliados, _similitud_espn) if grupos and ampliados else {}


def _etiqueta_de_proximo(fixture: dict) -> str:
    rival = str(fixture.get("opponent") or "").strip()
    sede = "casa" if str(fixture.get("venue") or "").strip().lower() == "home" else "fuera"
    etiqueta = str(fixture.get("position_label") or "").strip() or str(fixture.get("competition") or "").strip()
    return f"{sede} vs {rival} ({etiqueta})" if etiqueta else f"{sede} vs {rival}"


# Ligas nacionales por debajo del futbol profesional. Un equipo de Primera o
# Segunda no juega en ellas: si su calendario trae un partido de Tercera, es de
# un homonimo o de un filial. J11: al FC Andorra le salia "casa vs Ejea
# (Tercera Federacion Grupo 17)", que es el calendario del Andorra CF de Teruel,
# el dia siguiente a su partido en Sabadell.
_LIGA_NACIONAL_INFERIOR_RE = re.compile(
    r"\b(?:tercera|segunda|primera)\s+(?:federacion|rfef)\b|\bterceira\b|\bregional\b|"
    r"\bpreferente\b|\bdivision de honor\b|\bjuvenil\b|\bsub ?1[5-9]\b|\bu ?1[5-9]\b|\bu ?2[0-3]\b"
)
_LIGAS_PROFESIONALES_ES = {"soccer_spain_la_liga", "soccer_spain_segunda_division", LIGA_F_KEY}


def _proximo_de_liga_inferior(clave: str, nombre: str, liga_partido: str) -> bool:
    """True si el proximo partido es de una liga nacional por debajo de la del partido."""
    if liga_partido not in _LIGAS_PROFESIONALES_ES or not (clave or nombre):
        return False
    texto = _normalize_ascii(f"{nombre} {clave}").lower()
    if any(t in texto for t in ("copa", "cup", "supercopa", "trofeo", "amistoso", "friendly")):
        return False
    return bool(_LIGA_NACIONAL_INFERIOR_RE.search(texto))


def _fecha_de_proximo(fx: dict) -> tuple[datetime | None, bool]:
    """(momento, solo_fecha). football-data solo da el dia: "2026-10-04T00:00:00"."""
    momento = _parse_iso_datetime(str(fx.get("kickoff") or "").strip())
    if momento is not None:
        solo_fecha = (momento.hour, momento.minute, momento.second) == (0, 0, 0)
        return momento, solo_fecha
    fecha = str(fx.get("date") or "").strip()[:10]
    momento = _parse_iso_datetime(f"{fecha}T00:00:00Z") if fecha else None
    return momento, momento is not None


def _proximo_que_no_puede_ser(fx: dict, kickoff_dt: datetime | None, rivales: list[str]) -> str:
    """Motivo para quitar un "proximo" partido que no es un partido futuro del equipo.

    - el propio partido de la jornada con otra fecha: football-data apunta el
      Deportivo F - Atletico F (sabado 14:00 UTC) en el dia 4 a las 00:00, y
      salia como su proximo partido. Mismo rival a dos dias o menos = este.
    - otro partido a menos de 40 horas (o el mismo dia/el dia siguiente si
      solo se sabe la fecha): ningun equipo juega dos veces asi; es de otro
      equipo con el mismo nombre.
    """
    if kickoff_dt is None:
        return ""
    momento, solo_fecha = _fecha_de_proximo(fx)
    if momento is None:
        return ""
    rival = str(fx.get("opponent") or "").strip()
    if rival and abs((momento - kickoff_dt).total_seconds()) <= 2 * 86400 + 3600:
        candidatos = [rival, _sin_marca_femenina(rival) or rival]
        parecido = max(
            (_similitud_espn(n, c) for n in rivales if n for c in candidatos if c),
            default=0.0,
        )
        if parecido >= 0.75:
            return "este_partido"
    if solo_fecha:
        dias = abs((momento.date() - kickoff_dt.date()).days)
        if dias <= 1:
            return "imposible"
    elif abs((momento - kickoff_dt).total_seconds()) < 40 * 3600:
        return "imposible"
    return ""


def _tabla_espn_de_la_liga(match: dict, liga: str, femenino: bool, selecciones: bool, memo: dict) -> dict:
    """La clasificacion de ESPN de la liga del partido si es la que lleva el
    historico; {} si el historico usa otra fuente o no hay tabla."""
    if "tabla" in memo:
        return memo["tabla"]
    memo["tabla"] = {}
    historia = match.get("history_context") if isinstance(match.get("history_context"), dict) else {}
    fuentes = {
        str(((historia.get(lado) or {}).get("table") or {}).get("source") or "")
        for lado in ("home", "away")
    }
    if "espn-standings" not in fuentes or selecciones:
        return memo["tabla"]
    try:
        slugs = _espn_slugs_para_partido(liga, femenino=femenino, selecciones=selecciones)
    except Exception:
        slugs = []
    if not slugs or slugs[0] not in SLUGS_CON_CLASIFICACION:
        return memo["tabla"]
    try:
        memo["tabla"] = _espn_clasificacion(slugs[0]) if ESPN_ENABLED else dict(
            _cache_get(EXTERNAL_FEEDS_CACHE, f"espn:tabla:v1:{slugs[0]}") or {}
        )
    except Exception as exc:  # contraste: sin tabla, sin puesto
        print(f"[proximos] tabla ESPN {slugs[0]}: {exc}")
        memo["tabla"] = {}
    return memo["tabla"]


def _fila_espn_del_rival(tabla: dict, rival: str) -> dict:
    nombres = [rival, _sin_marca_femenina(rival), _canonical_team_name(rival)]
    nombres = [n for n in dict.fromkeys(str(x or "").strip() for x in nombres) if n]
    # "Deportivo de La Coruna Women" / "Tenerife Femenino": la marca y el
    # "de La Coruna" sobran para encontrar "Deportivo" o "CD Tenerife".
    extra = []
    for n in nombres:
        corto = re.sub(r"\b(women|femenino|femenina|femeni|de la coruna|de la coruña|united)\b", " ", n, flags=re.I)
        corto = re.sub(r"\s+", " ", corto).strip()
        if corto and corto not in nombres and corto not in extra:
            extra.append(corto)
    return _espn_fila_de(tabla, nombres + extra, _similitud_espn) if tabla else {}


def _proximos_con_su_competicion(match: dict) -> dict:
    """Etiqueta cada proximo partido con su competicion y deja solo puestos verificados.

    Tambien quita, en un cruce femenino, los partidos de competiciones
    masculinas (y al reves): son del otro equipo del club. Deja en el partido
    `future_home`/`future_away` ya redactados, que el backend usa tal cual.
    Devuelve un resumen de lo que ha cambiado.
    """
    if not isinstance(match, dict):
        return {}
    competicion = match.get("competition_context")
    if not isinstance(competicion, dict):
        return {}
    liga = _canonical_league_key(match.get("league") or "")
    selecciones = _es_partido_de_selecciones(match)
    femenino = _categoria_del_partido(match) == "female"
    historia = match.get("history_context") if isinstance(match.get("history_context"), dict) else {}
    kickoff = str(match.get("kickoff") or "")
    kickoff_dt = _parse_iso_datetime(kickoff)
    grupos_por_slug: dict[str, dict] = {}
    memo_tabla: dict = {}
    resumen = {
        "puestos_quitados": 0,
        "puestos_de_grupo": 0,
        "de_otra_categoria": 0,
        "este_partido": 0,
        "imposibles": 0,
        "de_liga_inferior": 0,
        "puestos_de_espn": 0,
    }
    for lado, clave_lado in (("local", "home"), ("visitante", "away")):
        proximos = competicion.get(f"{clave_lado}_upcoming")
        if not isinstance(proximos, list):
            continue
        nombres_equipo = _nombres_del_lado(match, lado)
        rivales = _nombres_del_lado(match, "visitante" if lado == "local" else "local")
        limpios = []
        quitados = []
        for original in proximos:
            if not isinstance(original, dict):
                continue
            fx = dict(original)
            clave, nombre = _competicion_de_proximo(fx, liga)
            fx["competition_key"] = clave
            fx["competition"] = nombre
            es_fem = _competicion_es_femenina(clave, nombre)
            if es_fem is not None and es_fem != femenino:
                quitados.append(fx)
                resumen["de_otra_categoria"] += 1
                continue
            motivo = _proximo_que_no_puede_ser(fx, kickoff_dt, rivales)
            if not motivo and _ce.proximo_de_otra_copa_uefa(clave, liga):
                # J19: "Lille tiene Europa League vs Viktoria Plzen" era el
                # Lillestrom. Un club solo juega una copa UEFA por temporada.
                motivo = "imposible"
            if not motivo and _ce.proximo_ya_jugado(_fecha_de_proximo(fx)[0], kickoff_dt):
                motivo = "imposible"
            if not motivo and _ce.es_copa_uefa(liga) and _ce.proximo_de_otro_pais(
                clave, nombre, _pais_del_lado(match, clave_lado)
            ):
                motivo = "imposible"
            if motivo:
                quitados.append(fx)
                resumen["este_partido" if motivo == "este_partido" else "imposibles"] += 1
                continue
            if _proximo_de_liga_inferior(clave, nombre, liga):
                quitados.append(fx)
                resumen["de_liga_inferior"] += 1
                continue
            puesto = _safe_int(fx.get("opponent_position"), None)
            for campo in ("position_label", "opponent_group", "opponent_group_position", "opponent_group_points", "opponent_group_played", "position_omitted"):
                fx.pop(campo, None)
            slug = COMPETICIONES_POR_GRUPOS.get(clave)
            if slug:
                if slug not in grupos_por_slug:
                    grupos_por_slug[slug] = _espn_clasificacion_por_grupos(slug)
                grupos = grupos_por_slug[slug]
                fila_rival = _fila_de_grupo(grupos, [fx.get("opponent")])
                fila_equipo = _fila_de_grupo(grupos, nombres_equipo)
                # El puesto de grupo nunca va en opponent_position: esa es la
                # escala de una liga (1-20) y la dificultad del calendario la
                # usa como tal.
                fx["opponent_position"] = None
                fx["opponent_points"] = None
                if fila_rival and fila_equipo and fila_rival.get("group") == fila_equipo.get("group"):
                    fx["opponent_group"] = fila_rival.get("group")
                    fx["opponent_group_position"] = fila_rival.get("position")
                    fx["opponent_group_points"] = fila_rival.get("points")
                    fx["opponent_group_played"] = fila_rival.get("played")
                    fx["position_source"] = "espn-standings"
                    fx["position_label"] = f"{nombre}, {fila_rival.get('position')}º grupo {fila_rival.get('group')}"
                    resumen["puestos_de_grupo"] += 1
                else:
                    fx["position_omitted"] = "sin clasificacion de grupo verificada"
                    if puesto:
                        resumen["puestos_quitados"] += 1
            elif clave and clave == liga and not selecciones and not _is_non_domestic_competition(liga):
                # Mismo torneo que el partido. Si la clasificacion del partido es
                # la de ESPN, el puesto del rival sale de esa misma tabla: el de
                # football-data/TheSportsDB va con otras jornadas y en la J11
                # decia "Deportivo 11º" con el Deportivo 13º en la tabla de arriba.
                tabla_espn = _tabla_espn_de_la_liga(match, liga, femenino, selecciones, memo_tabla)
                if tabla_espn:
                    fila = _fila_espn_del_rival(tabla_espn, str(fx.get("opponent") or ""))
                    if fila and fila.get("position"):
                        if puesto != fila.get("position"):
                            fx["provider_position"] = puesto
                        puesto = _safe_int(fila.get("position"), None)
                        fx["opponent_position"] = puesto
                        fx["opponent_points"] = fila.get("points")
                        fx["position_label"] = f"{nombre}, {puesto}º"
                        fx["position_source"] = "espn-standings"
                        resumen["puestos_de_espn"] += 1
                    else:
                        if puesto:
                            resumen["puestos_quitados"] += 1
                        fx["position_omitted"] = "rival sin fila clara en la tabla de ESPN"
                        fx["opponent_position"] = None
                        fx["opponent_points"] = None
                elif puesto:
                    fx["position_label"] = f"{nombre}, {puesto}º"
                    fx["position_source"] = "tabla de la liga del partido"
            else:
                if puesto or fx.get("opponent_points") is not None:
                    fx["position_omitted"] = "otra competicion" if clave else "competicion sin confirmar"
                    if puesto:
                        resumen["puestos_quitados"] += 1
                fx["opponent_position"] = None
                fx["opponent_points"] = None
            limpios.append(fx)
        competicion[f"{clave_lado}_upcoming"] = limpios
        competicion[f"{clave_lado}_future_difficulty"] = _future_schedule_difficulty(limpios)
        rotacion = competicion.get(f"{clave_lado}_rotation_context")
        if quitados and isinstance(rotacion, dict):
            siguiente = rotacion.get("next_high_importance_fixture") or {}
            if siguiente and any(
                _same_future_fixture(siguiente, q) for q in quitados if isinstance(siguiente, dict)
            ):
                equipo = (historia.get(clave_lado) or {}).get("resolved_name") or match.get(lado, "")
                competicion[f"{clave_lado}_rotation_context"] = _rotation_context_from_upcoming(
                    equipo, limpios, kickoff, {}
                )
        limpios.sort(key=lambda f: _fecha_de_proximo(f)[0] or datetime.max.replace(tzinfo=timezone.utc))
        competicion[f"{clave_lado}_upcoming"] = limpios
        texto = " | ".join(_etiqueta_de_proximo(fx) for fx in limpios[:5] if str(fx.get("opponent") or "").strip())
        if texto:
            match[f"future_{clave_lado}"] = texto
        else:
            match.pop(f"future_{clave_lado}", None)
    grupo = _tabla_de_grupo_del_partido(match, liga, grupos_por_slug)
    if grupo:
        resumen["tabla_de_grupo"] = grupo
    return resumen


def _tabla_de_grupo_del_partido(match: dict, liga: str, grupos_por_slug: dict | None = None) -> str:
    """En una competicion por grupos, la tabla del partido es la del grupo.

    La de antes era una tabla unica con las 54 selecciones (y ademas con un
    partido menos que ESPN). Si los dos equipos estan en el mismo grupo de la
    clasificacion de ESPN, se usa esa, con el grupo escrito; si no, no se
    muestra ningun puesto.
    """
    slug = COMPETICIONES_POR_GRUPOS.get(liga)
    historia = match.get("history_context")
    if not slug or not isinstance(historia, dict):
        return ""
    grupos_por_slug = grupos_por_slug if grupos_por_slug is not None else {}
    if slug not in grupos_por_slug:
        grupos_por_slug[slug] = _espn_clasificacion_por_grupos(slug)
    grupos = grupos_por_slug[slug]
    filas = {}
    for lado, clave_lado in (("local", "home"), ("visitante", "away")):
        fila = _fila_de_grupo(grupos, _nombres_del_lado(match, lado))
        if fila:
            filas[clave_lado] = fila
    mismo_grupo = len(filas) == 2 and filas["home"].get("group") == filas["away"].get("group")
    if mismo_grupo and liga in COMPETICIONES_DE_GRUPOS_A_UNA_VUELTA:
        jugados_por = [int(_safe_int(f.get("played"), 0) or 0) for f in filas.values()]
        tamano = int(_safe_int(filas["home"].get("group_size"), 0) or 0)
        if max(jugados_por) >= tamano - 1 or max(jugados_por) == 0:
            mismo_grupo = False
    nombre = _NOMBRE_CORTO_COMPETICION.get(liga) or _league_display_name(liga)
    _fase_de_grupos_del_partido(match, liga, grupos if mismo_grupo else {}, filas if mismo_grupo else {})
    for clave_lado in ("home", "away"):
        bloque = historia.get(clave_lado)
        if not isinstance(bloque, dict):
            continue
        actual = bloque.get("table") if isinstance(bloque.get("table"), dict) else {}
        if not mismo_grupo:
            if actual.get("position") is not None and actual.get("scope") != "group":
                actual = dict(actual)
                actual["position"] = None
                actual["position_omitted"] = "sin clasificacion de grupo verificada"
                bloque["table"] = actual
            continue
        fila = filas[clave_lado]
        nueva = dict(fila)
        nueva["espn_team"] = fila.get("team")
        nueva["team"] = bloque.get("resolved_name") or actual.get("team") or fila.get("team")
        nueva["league_key"] = liga
        nueva["competition"] = nombre
        nueva["position_label"] = f"{nombre}, {fila.get('position')}º grupo {fila.get('group')}"
        bloque["table"] = nueva
    if not mismo_grupo:
        return ""
    g = filas["home"]
    historia["table_scope"] = {
        "type": "group",
        "competition": nombre,
        "group": g.get("group"),
        "group_size": g.get("group_size"),
        "source": "espn-standings",
    }
    # El aviso anterior ("la tabla del proveedor no incluye el ultimo
    # resultado") era de la tabla unica que ya no se usa.
    historia["table_caveat"] = (
        f"puestos del grupo {g.get('group')} de la {nombre} "
        f"({g.get('group_size')} selecciones, clasificacion de ESPN), no de una tabla unica"
    )
    del_grupo = {n: f for n, f in grupos.items() if f.get("group") == g.get("group")}
    jugados = sorted(int(f.get("played") or 0) for f in del_grupo.values())
    # Entera, no a trozos: se cambiaban las cuentas y se quedaba el "valid:
    # false, muestra de tabla incompleta" de la tabla unica de 54 selecciones.
    calidad = _table_quality_snapshot(
        del_grupo, str(filas["home"].get("team") or ""), str(filas["away"].get("team") or ""), liga
    )
    calidad.update({"scope": "group", "group": g.get("group"), "source": "espn-standings"})
    if jugados and jugados[-1] > 0:
        calidad["teams"] = g.get("group_size")
        calidad["median_played"] = float(jugados[len(jugados) // 2])
    historia["table_quality"] = calidad
    competicion = match.get("competition_context")
    fiabilidad = competicion.get("table_reliability") if isinstance(competicion, dict) else None
    if isinstance(fiabilidad, dict) and jugados:
        # Las cuentas de muestra, del grupo: con las 54 juntas, la Liga D (4
        # partidos) hacia saltar "hay equipos con un partido menos".
        fiabilidad.update(
            {**_fiabilidad_de_grupo(del_grupo), "scope": "group", "group": g.get("group"), "source": "espn-standings"}
        )
        previa = competicion.get("season_preview")
        if isinstance(previa, dict) and previa.get("guidance") and fiabilidad.get("positions_usable"):
            # Decia "Sin clasificacion util" con el puesto del grupo al lado.
            competicion["season_preview"] = {
                **previa,
                "guidance": "Fase de grupos: el puesto y los puntos son los del grupo, con pocos partidos jugados.",
            }
    return f"grupo {g.get('group')}"


# Formatos de competicion por grupos verificados con la fuente oficial. Solo
# lo que esta aqui se dice como "que se juega" cada puesto; una competicion por
# grupos sin formato verificado se queda en el puesto, los puntos y los
# partidos jugados.
#
# Nations League 2026-27: UEFA, "Promotion and relegation between the 2026/27
# and 2028/29 editions of the UEFA Nations League" (15-09-2026) y reglamento
# 2026/27. Ligas A-C con 4 grupos de 4 (6 partidos), Liga D con 2 grupos de 3
# (4 partidos). Fase de liga del 24-09 al 17-11-2026; cuartos y play-offs A/B y
# B/C en marzo de 2027.
FORMATOS_DE_GRUPOS = {
    "soccer_uefa_nations_league": {
        "edition": "2026-27",
        "league_phase_from": "2026-09-24",
        "league_phase_to": "2026-11-17",
        "source": "UEFA: promotion and relegation UNL 2026/27 (15-09-2026) y reglamento 2026/27",
        "leagues": {
            "A": {
                "group_size": 4,
                "games": 6,
                "rule": (
                    "en la Liga A, 1º y 2º de cada grupo van a cuartos (marzo 2027); los 2 mejores "
                    "3º de los cuatro grupos siguen en la A y los 2 peores juegan el play-off A/B; "
                    "los 2 mejores 4º juegan el play-off A/B y los 2 peores descienden a la Liga B"
                ),
                "positions": {
                    1: "puesto de cuartos",
                    2: "puesto de cuartos",
                    3: "seguir en la Liga A o play-off A/B, segun la comparacion entre terceros de los 4 grupos",
                    4: "play-off A/B o descenso directo, segun la comparacion entre cuartos de los 4 grupos",
                },
            },
            "B": {
                "group_size": 4,
                "games": 6,
                "rule": (
                    "en la Liga B, el 1º de cada grupo asciende a la A, el 2º juega el play-off A/B, "
                    "el 3º sigue en la B y el 4º juega el play-off B/C"
                ),
                "positions": {
                    1: "puesto de ascenso a la Liga A",
                    2: "puesto de play-off A/B",
                    3: "puesto de permanencia en la Liga B",
                    4: "puesto de play-off B/C",
                },
            },
            "C": {
                "group_size": 4,
                "games": 6,
                "rule": (
                    "en la Liga C, el 1º de cada grupo asciende a la B, el 2º juega el play-off B/C "
                    "y 3º y 4º siguen en la C (en esta edicion no hay descenso desde la C)"
                ),
                "positions": {
                    1: "puesto de ascenso a la Liga B",
                    2: "puesto de play-off B/C",
                    3: "sigue en la Liga C",
                    4: "sigue en la Liga C",
                },
            },
            "D": {
                "group_size": 3,
                "games": 4,
                "rule": "en la Liga D todas las selecciones ascienden a la C (la Liga D desaparece en 2028-29)",
                "positions": {1: "asciende en cualquier caso", 2: "asciende en cualquier caso", 3: "asciende en cualquier caso"},
            },
        },
    },
}

_CODIGO_DE_GRUPO = re.compile(r"^([A-D])([1-9])$")


def _formato_del_grupo(liga: str, grupo: str, tamano: int | None, kickoff: str) -> dict:
    """El formato verificado que aplica a este grupo y a esta fecha, o {}."""
    formato = FORMATOS_DE_GRUPOS.get(liga)
    m = _CODIGO_DE_GRUPO.match(str(grupo or "").strip().upper())
    if not formato or not m:
        return {}
    dia = str(kickoff or "")[:10]
    # Fuera de la fase de liga (cuartos, play-offs, otra edicion) el grupo ya no
    # es lo que se juega.
    if not dia or not (formato["league_phase_from"] <= dia <= formato["league_phase_to"]):
        return {}
    liga_letra = m.group(1)
    datos = formato["leagues"].get(liga_letra)
    if not datos or _safe_int(tamano, None) != datos["group_size"]:
        return {}
    return {**datos, "league": liga_letra, "edition": formato["edition"], "source": formato["source"]}


def _nombre_de_seleccion(match: dict, clave_lado: str, fila: dict) -> str:
    historia = match.get("history_context") if isinstance(match.get("history_context"), dict) else {}
    bloque = historia.get(clave_lado) if isinstance(historia.get(clave_lado), dict) else {}
    return str(bloque.get("resolved_name") or fila.get("team") or "").strip()


def _fase_de_grupos_del_partido(match: dict, liga: str, grupos: dict, filas: dict) -> None:
    """Fase y "que se juega" de un partido de una competicion por grupos.

    J11 #15 (España - Chequia, Nations League) decia "fase liga europea (1
    jornada disputada) ... No hay octavos, play-off ni eliminacion": salia de la
    tabla unica de 54 selecciones y del texto de la Champions. Aqui todo sale del
    grupo de ESPN (puesto, puntos, jugados) y, si el formato esta verificado
    para esa edicion, de lo que significa cada puesto. Sin grupo verificado no
    se dice nada de objetivos. Los clubes no pasan por aqui.
    """
    if liga not in COMPETICIONES_POR_GRUPOS:
        return
    competicion = match.get("competition_context")
    if not isinstance(competicion, dict):
        return
    nombre = _NOMBRE_CORTO_COMPETICION.get(liga) or _league_display_name(liga)
    # Los objetivos de una tabla unica (titulo, Europa, descenso) no existen
    # en una competicion por grupos: fuera siempre.
    motivo = "competicion por grupos: los objetivos de una tabla unica no aplican"
    for clave in ("home_objective", "away_objective"):
        competicion[clave] = {}
    for clave in ("home_relegation", "away_relegation"):
        competicion[clave] = {"available": False, "reason": motivo}
    competicion["direct_rivalry"] = {"is_direct_rivalry": False, "direct_rivalry_index": 0}
    previa = competicion.get("season_preview")
    if isinstance(previa, dict) and previa.get("active"):
        # "sin registro en 25/26" es de clubes: una seleccion no tiene temporada pasada.
        competicion["season_preview"] = {**previa, "active": False, "reason": "competicion de selecciones"}
    if not filas:
        anterior = competicion.get("group_phase")
        historia = match.get("history_context") if isinstance(match.get("history_context"), dict) else {}
        sigue = isinstance(anterior, dict) and all(
            ((historia.get(c) or {}).get("table") or {}).get("scope") == "group" for c in ("home", "away")
        )
        if not sigue:
            competicion.pop("group_phase", None)
            competicion["competitive_stakes_label"] = ""
        _stakes_de_grupo_en_el_resto(match, competicion)
        return
    g = filas["home"]
    grupo = str(g.get("group") or "")
    tamano = _safe_int(g.get("group_size"), None)
    formato = _formato_del_grupo(liga, grupo, tamano, match.get("kickoff", ""))
    del_grupo = sorted(
        (f for f in grupos.values() if f.get("group") == grupo),
        key=lambda f: _safe_int(f.get("position"), 99),
    )
    jugados_grupo = sorted(_safe_int(f.get("played"), 0) or 0 for f in del_grupo)
    mediana = jugados_grupo[len(jugados_grupo) // 2] if jugados_grupo else None
    puntos_por_puesto = {_safe_int(f.get("position"), None): _safe_int(f.get("points"), None) for f in del_grupo}
    lados = {}
    textos = []
    for clave_lado, etiqueta in (("home", "local"), ("away", "visitante")):
        fila = filas[clave_lado]
        puesto = _safe_int(fila.get("position"), None)
        puntos = _safe_int(fila.get("points"), None)
        jugados = _safe_int(fila.get("played"), None)
        lado = {
            "team": _nombre_de_seleccion(match, clave_lado, fila),
            "espn_team": fila.get("team"),
            "position": puesto,
            "points": puntos,
            "played": jugados,
        }
        detalle = [f"{puntos} pts" if puntos is not None else "", f"{jugados} jugados" if jugados is not None else ""]
        if formato and jugados is not None:
            restantes = max(0, formato["games"] - jugados)
            lado["remaining"] = restantes
            detalle.append(f"le quedan {restantes}")
            significado = formato["positions"].get(puesto, "")
            if significado:
                lado["position_meaning"] = significado
        # Distancias solo con puntos del mismo grupo de ESPN.
        if formato and puntos is not None and puesto is not None:
            corte = 2 if formato["league"] in {"A", "B", "C"} else None
            if corte and puesto <= corte and puntos_por_puesto.get(corte + 1) is not None:
                ventaja = puntos - puntos_por_puesto[corte + 1]
                lado["points_over_next"] = ventaja
                detalle.append(f"{ventaja} pts sobre el {corte + 1}º")
            elif corte and puesto > corte and puntos_por_puesto.get(corte) is not None:
                distancia = puntos_por_puesto[corte] - puntos
                lado["points_to_cut"] = distancia
                detalle.append(f"a {distancia} pts del {corte}º")
        lados[clave_lado] = lado
        texto = f"{etiqueta} {lado['team']} {puesto}º ({', '.join(d for d in detalle if d)})"
        if lado.get("position_meaning"):
            texto += f": {lado['position_meaning']}"
        textos.append(texto)
    cabecera = f"{nombre}"
    if formato:
        cabecera += f" {formato['edition']}, Liga {formato['league']}, grupo {grupo}"
        cabecera += f" ({tamano} selecciones, {formato['games']} partidos cada una)"
    else:
        cabecera += f", grupo {grupo} ({tamano} selecciones)"
    if mediana is not None:
        cabecera += f" tras {mediana} jornada{'s' if mediana != 1 else ''}"
    etiqueta = f"{cabecera}: " + "; ".join(textos)
    if formato:
        etiqueta += f". Formato: {formato['rule']}"
    else:
        etiqueta += ". Formato de la competicion sin verificar: sin objetivos por puesto"
    fase = {
        "competition": nombre,
        "competition_key": liga,
        "group": grupo,
        "group_size": tamano,
        "matchdays_played": mediana,
        "home": lados["home"],
        "away": lados["away"],
        "source": "espn-standings",
        "format_verified": bool(formato),
        "label": etiqueta,
    }
    if formato:
        fase.update(
            {
                "edition": formato["edition"],
                "league": formato["league"],
                "games_per_team": formato["games"],
                "format_rule": formato["rule"],
                "format_source": formato["source"],
            }
        )
    competicion["group_phase"] = fase
    competicion["competitive_stakes_label"] = etiqueta
    competicion["season_context_phase"] = {
        "key": "group_stage",
        "label": f"fase de grupos, grupo {grupo}",
        "played": mediana,
        "total_rounds": formato["games"] if formato else None,
        "progress": round(mediana / formato["games"], 3) if formato and mediana is not None else None,
        "source": "espn-standings",
    }
    _stakes_de_grupo_en_el_resto(match, competicion)


def _stakes_de_grupo_en_el_resto(match: dict, competicion: dict) -> None:
    """Las copias de fase y stakes (senales, briefing) dicen lo mismo que el bloque."""
    etiqueta = competicion.get("competitive_stakes_label", "")
    fase = competicion.get("season_context_phase") or {}
    senales = match.get("match_signals")
    if isinstance(senales, dict):
        senales["competitive_stakes_label"] = etiqueta
        senales["season_context_phase"] = fase.get("key", "") if isinstance(fase, dict) else ""
        for clave in ("home_must_win_index", "away_must_win_index", "home_must_not_lose_index", "away_must_not_lose_index", "direct_rivalry_index"):
            if clave in senales:
                senales[clave] = 0
    analitica = match.get("analytics_context")
    if isinstance(analitica, dict):
        for clave in (
            "home_must_win_index", "away_must_win_index", "home_must_not_lose_index",
            "away_must_not_lose_index", "direct_rivalry_index", "home_objective_swing_if_win",
            "home_objective_swing_if_lose", "away_objective_swing_if_win", "away_objective_swing_if_lose",
        ):
            if clave in analitica:
                analitica[clave] = 0
    briefing = match.get("focus_ai_briefing")
    if isinstance(briefing, dict):
        deportivo = briefing.get("contexto_deportivo")
        if isinstance(deportivo, dict):
            deportivo["fase_temporada"] = fase.get("label", "") if isinstance(fase, dict) else ""
            deportivo["contexto_competitivo"] = etiqueta
            deportivo["objetivo_local"] = ""
            deportivo["objetivo_visitante"] = ""
        avanzado = briefing.get("contexto_competitivo_avanzado")
        if isinstance(avanzado, dict):
            avanzado.update(
                {
                    "season_context_phase": fase,
                    "competitive_stakes_label": etiqueta,
                    "direct_rivalry": competicion.get("direct_rivalry", {}),
                    "home_objective": {},
                    "away_objective": {},
                }
            )


def _rotation_context_from_upcoming(team_name: str, fixtures: list[dict], kickoff: str, news_signals: dict) -> dict:
    kickoff_dt = _parse_iso_datetime(kickoff)
    news_rotation = _safe_int((news_signals or {}).get("rotation_count"), 0) or 0
    news_morale = _safe_int((news_signals or {}).get("morale_count"), 0) or 0
    if not kickoff_dt:
        return {
            "risk": "medium" if news_rotation else "low",
            "score": min(100, news_rotation * 18 + news_morale * 8),
            "reason": "senales de prensa" if news_rotation else "",
            "next_high_importance_fixture": {},
        }
    best_fixture = {}
    best_days = None
    for fixture in fixtures or []:
        fixture_dt = _parse_iso_datetime(str(fixture.get("kickoff", "")).strip())
        if not fixture_dt:
            continue
        days = (fixture_dt - kickoff_dt).total_seconds() / 86400.0
        if days < 0 or days > 5.0:
            continue
        if not _is_high_importance_nonleague_fixture(fixture):
            continue
        if best_days is None or days < best_days:
            best_days = days
            best_fixture = fixture
    score = min(100, news_rotation * 18 + news_morale * 8)
    reason = ""
    if best_fixture:
        if best_days is not None and best_days <= 3.5:
            score = max(score, 88)
        else:
            score = max(score, 68)
        competition = _fixture_competition_label(best_fixture)
        opponent = str(best_fixture.get("opponent", "")).strip() or "rival por confirmar"
        reason = f"{team_name} tiene {competition} vs {opponent} en {best_days:.1f} dias"
    elif news_rotation:
        reason = "la prensa reciente apunta a rotaciones/descanso"
    risk = "high" if score >= 75 else ("medium" if score >= 35 else "low")
    return {
        "risk": risk,
        "score": int(score),
        "reason": reason,
        "next_high_importance_fixture": best_fixture,
    }


def _referee_analysis_summary(referee_analysis: dict) -> str:
    if not referee_analysis:
        return "sin historico arbitral fiable"
    overall = referee_analysis.get("overall") or {}
    return (
        f"muestra {referee_analysis.get('sample_matches', 0)} partidos, "
        f"local {overall.get('home_win_pct', '-')}% vs base {overall.get('baseline_home_win_pct', '-')}"
        f"%, visitante {overall.get('away_win_pct', '-')}% vs base {overall.get('baseline_away_win_pct', '-')}"
        f"%, sesgo {overall.get('bias_label', 'neutral')}"
    )


def _competitive_context_line(team_name: str, table: dict, relegation: dict, objective: dict | None = None) -> str:
    if isinstance(relegation, dict) and relegation.get("available") is False:
        reason = str(relegation.get("reason") or "clasificacion sin muestra suficiente")
        return f"{team_name}: sin lectura de clasificacion ({reason})."
    position = table.get("position", "-")
    points = table.get("points", "-")
    gap_to_drop = relegation.get("gap_to_drop_zone")
    gap_to_safe = relegation.get("gap_to_safe_line")
    urgency = relegation.get("urgency", "")
    extras = []
    objective = objective or {}
    if objective.get("summary"):
        extras.append(str(objective.get("summary")))
    if objective.get("must_win_index"):
        extras.append(f"must-win {objective.get('must_win_index')}/100")
    if objective.get("must_not_lose_index"):
        extras.append(f"no perder {objective.get('must_not_lose_index')}/100")
    if gap_to_drop is not None:
        extras.append(f"gap descenso {gap_to_drop:+}")
    if gap_to_safe is not None and gap_to_safe > 0:
        extras.append(f"a {gap_to_safe} pts de la salvacion")
    if urgency:
        extras.append(f"urgencia {urgency}")
    suffix = ", ".join(extras) if extras else "sin alerta clasificatoria clara"
    return f"{team_name}: puesto {position}, {points} puntos, {suffix}."


def _enrich_quiniela_match(match: dict) -> None:
    # Con el nombre del partido -"VALENCIA"- la búsqueda de noticias se trae al
    # primer equipo masculino. El del boleto lleva la marca: "VALENCIA (F)".
    local_noticias = _nombre_para_el_proveedor(match, "local") or match["local"]
    visitante_noticias = _nombre_para_el_proveedor(match, "visitante") or match["visitante"]
    match_news = fetch_match_news(local_noticias, visitante_noticias)
    referee_news_items = fetch_match_referee_news(local_noticias, visitante_noticias)
    # Un equipo femenino se busca por su cuenta: con las palabras clave de los
    # buscadores normales se quedaba sin una sola noticia.
    def _foco(nombre: str) -> dict:
        if _categoria_por_nombre(nombre) == "female":
            return fetch_focus_team_news_femenino(nombre)
        return fetch_focus_team_news(nombre)

    def _transicion(nombre: str) -> dict:
        if _categoria_por_nombre(nombre) == "female":
            return fetch_season_transition_news_femenino(nombre)
        return fetch_season_transition_news(nombre)

    home_focus_news = _foco(local_noticias)
    away_focus_news = _foco(visitante_noticias)
    home_transition_news = _transicion(local_noticias)
    away_transition_news = _transicion(visitante_noticias)
    home_media_news = fetch_local_media_news(local_noticias)
    away_media_news = fetch_local_media_news(visitante_noticias)
    match["home_team_context"]["focus_news"] = home_focus_news
    match["away_team_context"]["focus_news"] = away_focus_news
    match["home_team_context"]["season_transition_news"] = home_transition_news
    match["away_team_context"]["season_transition_news"] = away_transition_news
    match["home_team_context"]["media_news"] = home_media_news
    match["away_team_context"]["media_news"] = away_media_news

    merged_match_news_items = _clean_news_items(
        _predictive_news_items(list(match_news.get("items", [])) + list(referee_news_items)),
        MATCH_NEWS_MAX_AGE_DAYS,
        max(MATCH_NEWS_ITEMS, 8),
    )
    merged_signals = {
        "referee_count": 0,
        "injury_count": 0,
        "rotation_count": 0,
        "weather_count": 0,
    }
    for merged_item in merged_match_news_items:
        haystack = f"{merged_item.get('title', '')} {merged_item.get('source', '')}".lower()
        if any(keyword in haystack for keyword in DISCIPLINE_KEYWORDS):
            merged_signals["referee_count"] += 1
        if _contains_injury_signal(merged_item.get("title", "")):
            merged_signals["injury_count"] += 1
        if any(keyword in haystack for keyword in ROTATION_KEYWORDS):
            merged_signals["rotation_count"] += 1
        if any(keyword in haystack for keyword in WEATHER_KEYWORDS):
            merged_signals["weather_count"] += 1
    match["match_news_context"] = {
        "items": merged_match_news_items,
        "signals": merged_signals,
    }
    match["match_signals"]["match_referee_attention"] = merged_signals.get("referee_count", 0)
    match["match_signals"]["match_injury_attention"] = merged_signals.get("injury_count", 0)
    match["match_signals"]["match_rotation_attention"] = merged_signals.get("rotation_count", 0)
    match["match_signals"]["match_weather_attention"] = merged_signals.get("weather_count", 0)

    league_country_hint = LEAGUE_COUNTRY_HINTS.get(_canonical_league_key(match.get("league", "")))
    home_team_api = fetch_the_sportsdb_team(
        _nombre_para_el_proveedor(match, "local"), league_country_hint
    )
    away_team_api = fetch_the_sportsdb_team(
        _nombre_para_el_proveedor(match, "visitante"), league_country_hint
    )
    inferred_round = max(
        int(((match.get("history_context") or {}).get("home") or {}).get("table", {}).get("played", 0) or 0),
        int(((match.get("history_context") or {}).get("away") or {}).get("table", {}).get("played", 0) or 0),
    ) + 1
    partido_de_selecciones = _es_partido_de_selecciones(match)
    if partido_de_selecciones:
        # En Nations League/clasificacion la "tabla" es un grupo de 4 y la
        # ronda no sale de sumar partidos: salia "ronda 1" en la jornada 2.
        inferred_round = None
    sportsdb_event = _resolve_sportsdb_event(
        match["local"],
        match["visitante"],
        match.get("kickoff", ""),
        home_team_api,
        away_team_api,
        inferred_round=inferred_round,
    ) or {
        "strHomeTeam": match["local"],
        "strAwayTeam": match["visitante"],
        # Sin evento, la liga de la ficha solo vale para clubes: la de una
        # seleccion en TheSportsDB es "FIFA World Cup", y de ahi salia el
        # "Mundial" en partidos de Nations League.
        "idLeague": "" if partido_de_selecciones else (home_team_api.get("idLeague", "") or away_team_api.get("idLeague", "")),
        "strLeague": "" if partido_de_selecciones else (home_team_api.get("strLeague", "") or away_team_api.get("strLeague", "")),
        "strSeason": _season_tag_for(_parse_iso_datetime(match.get("kickoff", ""))),
        "intRound": str(inferred_round) if inferred_round else "",
    }
    event_league_id = str(sportsdb_event.get("idLeague", "")).strip()
    home_team_api = _event_team_api_if_better(
        match["local"],
        home_team_api,
        sportsdb_event.get("strHomeTeam", ""),
        event_league_id,
        league_country_hint,
    )
    away_team_api = _event_team_api_if_better(
        match["visitante"],
        away_team_api,
        sportsdb_event.get("strAwayTeam", ""),
        event_league_id,
        league_country_hint,
    )
    if _es_partido_de_selecciones(match) and not str(sportsdb_event.get("idEvent", "")).strip():
        # Dos selecciones comparten "liga" en su ficha (el Mundial): no dice
        # nada de este partido. La liga se queda la que diga el mercado.
        _apply_dynamic_league_metadata(match, sportsdb_event)
    else:
        _apply_dynamic_league_metadata(match, sportsdb_event, home_team_api, away_team_api)

    pais_para_situar = league_country_hint or PAIS_DE_LA_LIGA.get(
        _canonical_league_key(match.get("league", ""))
    )
    home_profile = _repair_profile_location(
        match["local"],
        (match.get("home_team_context") or {}).get("profile", {}),
        pais_para_situar,
        sportsdb_event.get("strCity", ""),
        home_team_api.get("strLocation", ""),
        home_team_api.get("strStadiumLocation", ""),
        home_team_api.get("strStadium", ""),
    )
    away_profile = _repair_profile_location(
        match["visitante"],
        (match.get("away_team_context") or {}).get("profile", {}),
        pais_para_situar,
        away_team_api.get("strLocation", ""),
        away_team_api.get("strStadiumLocation", ""),
        away_team_api.get("strStadium", ""),
    )
    venue_profile = _repair_profile_location(
        match["local"],
        dict(home_profile),
        pais_para_situar,
        sportsdb_event.get("strCity", ""),
        sportsdb_event.get("strVenue", ""),
        home_team_api.get("strStadiumLocation", ""),
        home_team_api.get("strStadium", ""),
    )
    if match.get("dynamic_league"):
        sportsdb_home_profile = _sportsdb_location_profile(match["local"], home_team_api, sportsdb_event)
        sportsdb_away_profile = _sportsdb_location_profile(match["visitante"], away_team_api, sportsdb_event)
        if sportsdb_home_profile:
            home_profile = sportsdb_home_profile
            venue_profile = sportsdb_home_profile
        if sportsdb_away_profile:
            away_profile = sportsdb_away_profile
    match["home_team_context"]["profile"] = home_profile
    match["away_team_context"]["profile"] = away_profile
    _cache_set(TEAM_PROFILE_CACHE, match["local"], home_profile)
    _cache_set(TEAM_PROFILE_CACHE, match["visitante"], away_profile)

    league_country_label = COUNTRY_LABELS.get(league_country_hint or "", "")
    match["travel_context"] = _build_travel_context(
        home_profile,
        away_profile,
        match.get("league", ""),
        league_country_label,
    )
    travel_distance_km = match["travel_context"].get("distance_km")
    weather = fetch_weather_context(venue_profile, match.get("kickoff", ""))
    match["weather_context"] = weather
    match["match_signals"]["weather_risk"] = _weather_risk(weather)
    match["match_signals"]["travel_burden_away"] = _distance_bucket(travel_distance_km)

    competition_context = match.get("competition_context") or {}
    history_context = match.get("history_context") or {}
    league_history_for_schedule = fetch_league_history(match.get("league", ""))
    kickoff_dt = _parse_iso_datetime(match.get("kickoff", ""))
    schedule_season_code = _league_season_code_for(match.get("league", ""), kickoff_dt)
    season_history_for_schedule = _season_rows(
        league_history_for_schedule,
        schedule_season_code,
    )
    current_table_snapshot = _table_snapshot(
        _completed_rows_before_kickoff(season_history_for_schedule, kickoff_dt)
    )
    home_resolved_name = ((history_context.get("home") or {}).get("resolved_name")) or match["local"]
    away_resolved_name = ((history_context.get("away") or {}).get("resolved_name")) or match["visitante"]
    season_competitive_context = _season_competitive_context(
        match.get("league", ""),
        current_table_snapshot,
        home_resolved_name,
        away_resolved_name,
        kickoff_dt,
    )
    home_espn_upcoming = fetch_espn_team_fixtures(
        match["local"],
        str(home_team_api.get("idESPN", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history_for_schedule,
    )
    away_espn_upcoming = fetch_espn_team_fixtures(
        match["visitante"],
        str(away_team_api.get("idESPN", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history_for_schedule,
    )
    home_round_upcoming = _upcoming_round_fixtures(
        match.get("local", ""),
        kickoff_dt,
        sportsdb_event,
        current_table_snapshot,
        season_history_for_schedule,
    )
    away_round_upcoming = _upcoming_round_fixtures(
        match.get("visitante", ""),
        kickoff_dt,
        sportsdb_event,
        current_table_snapshot,
        season_history_for_schedule,
    )
    home_sportsdb_next_upcoming = _upcoming_sportsdb_next_fixtures(
        match.get("local", ""),
        str(home_team_api.get("idTeam", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history_for_schedule,
    )
    away_sportsdb_next_upcoming = _upcoming_sportsdb_next_fixtures(
        match.get("visitante", ""),
        str(away_team_api.get("idTeam", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history_for_schedule,
    )
    schedule_inputs = match.get("_schedule_inputs") or {}
    home_upcoming = _merge_upcoming_fixtures(
        home_sportsdb_next_upcoming,
        home_round_upcoming,
        home_espn_upcoming,
        schedule_inputs.get("home_feed_upcoming") or [],
        schedule_inputs.get("home_schedule_upcoming") or [],
        schedule_inputs.get("home_espn_upcoming") or [],
    )
    away_upcoming = _merge_upcoming_fixtures(
        away_sportsdb_next_upcoming,
        away_round_upcoming,
        away_espn_upcoming,
        schedule_inputs.get("away_feed_upcoming") or [],
        schedule_inputs.get("away_schedule_upcoming") or [],
        schedule_inputs.get("away_espn_upcoming") or [],
    )
    competition_context["home_upcoming"] = home_upcoming
    competition_context["away_upcoming"] = away_upcoming
    competition_context["home_future_difficulty"] = _future_schedule_difficulty(home_upcoming)
    competition_context["away_future_difficulty"] = _future_schedule_difficulty(away_upcoming)
    competition_context["season_context_phase"] = season_competitive_context.get("season_context_phase", {})
    competition_context["home_objective"] = season_competitive_context.get("home_objective", {})
    competition_context["away_objective"] = season_competitive_context.get("away_objective", {})
    competition_context["direct_rivalry"] = season_competitive_context.get("direct_rivalry", {})
    competition_context["competitive_stakes_label"] = season_competitive_context.get(
        "competitive_stakes_label", ""
    )
    competition_context["table_reliability"] = season_competitive_context.get(
        "table_reliability", {}
    )
    competition_context["season_preview"] = season_competitive_context.get(
        "season_preview", {}
    )
    competition_context["season_transition"] = _build_match_season_transition(
        match["local"],
        match["visitante"],
        competition_context.get("season_preview") or {},
        home_transition_news,
        away_transition_news,
    )
    competition_context["home_rotation_context"] = _rotation_context_from_upcoming(
        match["local"],
        home_upcoming,
        match.get("kickoff", ""),
        home_focus_news.get("signals", {}),
    )
    competition_context["away_rotation_context"] = _rotation_context_from_upcoming(
        match["visitante"],
        away_upcoming,
        match.get("kickoff", ""),
        away_focus_news.get("signals", {}),
    )
    match["competition_context"] = competition_context
    match["analytics_context"]["home_pressure_index"] = _pressure_index(
        (history_context.get("home") or {}).get("table", {}),
        competition_context.get("home_relegation") or {},
        competition_context.get("home_future_difficulty") or {},
    )
    match["analytics_context"]["away_pressure_index"] = _pressure_index(
        (history_context.get("away") or {}).get("table", {}),
        competition_context.get("away_relegation") or {},
        competition_context.get("away_future_difficulty") or {},
    )
    match["analytics_context"]["home_fatigue_index"] = _fatigue_index(
        (match.get("schedule_context") or {}).get("home", {}).get("days_since_last_match"),
        (match.get("schedule_context") or {}).get("home", {}).get("matches_last_14_days"),
        0.0,
    )
    match["analytics_context"]["away_fatigue_index"] = _fatigue_index(
        (match.get("schedule_context") or {}).get("away", {}).get("days_since_last_match"),
        (match.get("schedule_context") or {}).get("away", {}).get("matches_last_14_days"),
        travel_distance_km,
    )
    match["match_signals"]["home_pressure_index"] = (match["analytics_context"]["home_pressure_index"] or {}).get("score")
    match["match_signals"]["away_pressure_index"] = (match["analytics_context"]["away_pressure_index"] or {}).get("score")
    match["analytics_context"]["home_must_win_index"] = (
        season_competitive_context.get("home_objective", {}) or {}
    ).get("must_win_index", 0)
    match["analytics_context"]["away_must_win_index"] = (
        season_competitive_context.get("away_objective", {}) or {}
    ).get("must_win_index", 0)
    match["analytics_context"]["home_must_not_lose_index"] = (
        season_competitive_context.get("home_objective", {}) or {}
    ).get("must_not_lose_index", 0)
    match["analytics_context"]["away_must_not_lose_index"] = (
        season_competitive_context.get("away_objective", {}) or {}
    ).get("must_not_lose_index", 0)
    match["analytics_context"]["direct_rivalry_index"] = (
        season_competitive_context.get("direct_rivalry", {}) or {}
    ).get("direct_rivalry_index", 0)
    match["analytics_context"]["home_objective_swing_if_win"] = (
        season_competitive_context.get("home_objective", {}) or {}
    ).get("objective_swing_if_win", 0)
    match["analytics_context"]["home_objective_swing_if_lose"] = (
        season_competitive_context.get("home_objective", {}) or {}
    ).get("objective_swing_if_lose", 0)
    match["analytics_context"]["away_objective_swing_if_win"] = (
        season_competitive_context.get("away_objective", {}) or {}
    ).get("objective_swing_if_win", 0)
    match["analytics_context"]["away_objective_swing_if_lose"] = (
        season_competitive_context.get("away_objective", {}) or {}
    ).get("objective_swing_if_lose", 0)
    match["analytics_context"]["home_rotation_risk_index"] = (
        competition_context.get("home_rotation_context") or {}
    ).get("score", 0)
    match["analytics_context"]["away_rotation_risk_index"] = (
        competition_context.get("away_rotation_context") or {}
    ).get("score", 0)
    match["match_signals"]["home_must_win_index"] = match["analytics_context"]["home_must_win_index"]
    match["match_signals"]["away_must_win_index"] = match["analytics_context"]["away_must_win_index"]
    match["match_signals"]["home_must_not_lose_index"] = match["analytics_context"]["home_must_not_lose_index"]
    match["match_signals"]["away_must_not_lose_index"] = match["analytics_context"]["away_must_not_lose_index"]
    match["match_signals"]["direct_rivalry_index"] = match["analytics_context"]["direct_rivalry_index"]
    match["match_signals"]["season_context_phase"] = (
        season_competitive_context.get("season_context_phase", {}) or {}
    ).get("key", "")
    match["match_signals"]["competitive_stakes_label"] = season_competitive_context.get(
        "competitive_stakes_label", ""
    )
    match["match_signals"]["home_rotation_risk_index"] = match["analytics_context"]["home_rotation_risk_index"]
    match["match_signals"]["away_rotation_risk_index"] = match["analytics_context"]["away_rotation_risk_index"]
    match["match_signals"]["home_fatigue_index"] = (match["analytics_context"]["home_fatigue_index"] or {}).get("score")
    match["match_signals"]["away_fatigue_index"] = (match["analytics_context"]["away_fatigue_index"] or {}).get("score")
    match["_schedule_inputs"] = {
        **schedule_inputs,
        "home_round_upcoming": home_round_upcoming,
        "away_round_upcoming": away_round_upcoming,
        "home_sportsdb_next_upcoming": home_sportsdb_next_upcoming,
        "away_sportsdb_next_upcoming": away_sportsdb_next_upcoming,
        "home_espn_upcoming": home_espn_upcoming,
        "away_espn_upcoming": away_espn_upcoming,
    }

    home_official = fetch_official_site_headlines(match["local"], home_team_api)
    away_official = fetch_official_site_headlines(match["visitante"], away_team_api)
    match["home_team_context"]["official_site"] = home_official
    match["away_team_context"]["official_site"] = away_official

    referee_context = _extract_referee_assignment(
        match.get("league", ""),
        match.get("kickoff", ""),
        match.get("local", ""),
        match.get("visitante", ""),
        merged_match_news_items,
        sportsdb_event,
    )
    referee_context["season_analysis"] = _referee_season_analysis(
        match.get("league", ""),
        sportsdb_event,
        referee_context.get("assigned_referee", ""),
        match.get("local", ""),
        match.get("visitante", ""),
        league_history_for_schedule,
    )
    def _availability_source_items(team_context: dict) -> list[dict]:
        candidates = []
        generic_news = team_context.get("news") or {}
        if isinstance(generic_news, dict):
            candidates.extend(list(generic_news.get("items") or []))
        elif isinstance(generic_news, list):
            candidates.extend(generic_news)
        for bucket in ("focus_news", "media_news", "official_site"):
            candidates.extend(list(((team_context.get(bucket) or {}).get("items")) or []))
        candidates.extend(merged_match_news_items)
        return _dedupe_news_items(candidates)

    home_availability_items = _availability_source_items(match["home_team_context"])
    away_availability_items = _availability_source_items(match["away_team_context"])
    # Los dos del partido pasan al catalogo de clubes: al de alias le faltan
    # equipos -Malaga y Eibar no estan-, y quien juega esta jornada es un club.
    _recordar_clubes_de_la_jornada(match["local"], match["visitante"])
    # Y sus plantillas, una vez por equipo y cacheadas una semana.
    _registrar_plantilla(match["local"])
    _registrar_plantilla(match["visitante"])
    # Con el nombre del boleto, que es el que lleva la marca de categoria:
    # `_build_injury_entities` ya sabe descartar noticias del primer equipo en
    # un cruce femenino, pero la deduce del nombre, y "VALENCIA (F)" viajaba
    # aqui como "VALENCIA". Asi acabaron Diakhaby, Corberan -que es el
    # entrenador del masculino- y Lamine Yamal como bajas del Valencia
    # femenino, en el PDF de un informe de pago.
    home_injuries = _build_injury_entities(
        _nombre_para_el_proveedor(match, "local"),
        home_availability_items,
        rival=match["visitante"],
    )
    away_injuries = _build_injury_entities(
        _nombre_para_el_proveedor(match, "visitante"),
        away_availability_items,
        rival=match["local"],
    )

    def _availability_status(items: list[dict], injuries: list[dict]) -> str:
        if injuries:
            return "confirmed_absences"
        checked = any(
            _contains_any(
                f"{item.get('title', '')} {item.get('source', '')}",
                INJURY_KEYWORDS + DISCIPLINE_KEYWORDS + SQUAD_KEYWORDS,
            )
            for item in items
        )
        return "sources_checked_no_confirmed_absence" if checked else "not_verified"
    structured_context = {
        "match_key": match.get("match_key")
        or _match_key(
            match.get("league", ""),
            match.get("local", ""),
            match.get("visitante", ""),
            match.get("kickoff", ""),
        ),
        "event_context": {
            "sportsdb_event_id": sportsdb_event.get("idEvent", ""),
            "sportsdb_home_team_id": home_team_api.get("idTeam", ""),
            "sportsdb_away_team_id": away_team_api.get("idTeam", ""),
            # Una seleccion no tiene estadio fijo: sin evento confirmado, el de
            # su ficha (el Bernabeu para Espana) no es la sede del partido.
            "venue": sportsdb_event.get("strVenue", "") or (
                "" if _es_partido_de_selecciones(match) else home_team_api.get("strStadium", "")
            ),
            "stadium_city": sportsdb_event.get("strCity", "") or (
                "" if _es_partido_de_selecciones(match) else home_team_api.get("strLocation", "")
            ),
            "league": sportsdb_event.get("strLeague", ""),
            "round": sportsdb_event.get("intRound", ""),
            "status": sportsdb_event.get("strStatus", ""),
        },
        "referee_context": referee_context,
        "injury_context": {
            "home_team": {
                "team": match["local"],
                "items": home_injuries,
                "count": len(home_injuries),
                "verification_status": _availability_status(home_availability_items, home_injuries),
                "source_items_checked": len(home_availability_items),
            },
            "away_team": {
                "team": match["visitante"],
                "items": away_injuries,
                "count": len(away_injuries),
                "verification_status": _availability_status(away_availability_items, away_injuries),
                "source_items_checked": len(away_availability_items),
            },
        },
        "updated_at": _now_iso(),
    }
    match["structured_context"] = structured_context
    match["match_signals"]["structured_home_injuries"] = len(home_injuries)
    match["match_signals"]["structured_away_injuries"] = len(away_injuries)
    match["match_signals"]["structured_referee_known"] = bool(
        referee_context.get("assigned_referee")
    )
    match["focus_digest"] = _focus_match_digest(match)
    match["focus_ai_briefing"] = _focus_match_ai_briefing(match)


def _describe_form(form: str) -> str:
    if not form or form == "-":
        return "sin datos de forma reciente"
    wins = form.count("W")
    losses = form.count("L")
    total = wins + form.count("D") + losses
    if total == 0:
        return "sin datos de forma reciente"
    # Uno o dos partidos no son una dinamica. En jornada 1 la "racha" es el
    # unico partido jugado, y describirla como trayectoria es inventar.
    if total < 3:
        plural = "s" if total > 1 else ""
        return f"muestra insuficiente ({total} partido{plural} de la temporada)"
    if wins >= 3:
        return "Buena dinámica reciente"
    if losses >= 3:
        return "Mala racha reciente"
    if wins >= 2 and losses <= 1:
        return "Dinámica positiva"
    if losses >= 2 and wins <= 1:
        return "Dinámica negativa"
    return "Trayectoria irregular"


def _insight_mercado(
    market: dict,
    quiniela_pct: dict,
    home: str,
    away: str,
    market_source: str = "",
) -> str:
    m1 = _safe_float(market.get("1"))
    mX = _safe_float(market.get("X"))
    m2 = _safe_float(market.get("2"))
    q1 = _safe_float(quiniela_pct.get("1"))
    q2 = _safe_float(quiniela_pct.get("2"))
    if m1 is None or m2 is None:
        return "Sin suficientes datos de mercado para generar insight."
    has_real_odds = market_source == "odds"
    if m1 > m2 and m1 > (mX or 0):
        fav_label, fav_market, fav_quiniela = "local", m1, q1
    elif m2 > m1 and m2 > (mX or 0):
        fav_label, fav_market, fav_quiniela = "visitante", m2, q2
    else:
        if not has_real_odds:
            return (
                f"No hay cuotas reales fiables. La referencia disponible apunta a partido equilibrado "
                f"(1={m1:.1f}%, X={mX:.1f}%, 2={m2:.1f}%), por lo que el empate pesa en la cobertura."
            )
        return (
            f"El mercado apunta a un partido muy equilibrado "
            f"(1={m1:.1f}%, X={mX:.1f}%, 2={m2:.1f}%). El empate tiene valor quinielístico."
        )
    if not has_real_odds:
        return (
            f"No hay cuotas reales fiables. La referencia disponible favorece al {fav_label} "
            f"({fav_market:.1f}%), pero esta lectura debe tratarse como apoyo de cobertura, "
            "no como señal fuerte de mercado."
        )
    if fav_quiniela is None:
        return f"El {fav_label} es favorito para las casas de apuestas ({fav_market:.1f}%)."
    gap = round(fav_quiniela - fav_market, 1)
    if gap > 8:
        return (
            f"El {fav_label} es favorito para las casas de apuestas ({fav_market:.1f}%), "
            f"pero el público de la quiniela lo sobrevalora aún más ({fav_quiniela:.1f}%). "
            "Hay valor matemático en buscar la sorpresa o el empate."
        )
    if gap < -8:
        return (
            f"El {fav_label} es favorito para las casas de apuestas ({fav_market:.1f}%), "
            f"pero el publico de Loterias lo infravalora ({fav_quiniela:.1f}%). "
            "El favorito podría estar infravalorado en la quiniela."
        )
    return (
        f"El {fav_label} es favorito para las casas de apuestas ({fav_market:.1f}%) "
        f"y el publico de Loterias lo refleja de forma similar ({fav_quiniela:.1f}%). "
        "Sin gran divergencia entre mercado y quiniela."
    )


def _insight_calendar(
    team_name: str, future_difficulty: dict, relegation: dict, table: dict, objective: dict | None = None
) -> str:
    parts = []
    objective = objective or {}
    if objective.get("summary"):
        phase_label = ((objective.get("season_context_phase") or {}).get("label") or "").strip()
        swing_win = str(objective.get("swing_summary_if_win", "")).strip()
        swing_lose = str(objective.get("swing_summary_if_lose", "")).strip()
        objective_text = f"{team_name} {objective.get('summary')}"
        if phase_label:
            objective_text += f" en {phase_label}"
        objective_text += (
            f" (must-win {objective.get('must_win_index', 0)}/100, "
            f"no perder {objective.get('must_not_lose_index', 0)}/100)."
        )
        parts.append(objective_text)
        if swing_win and swing_win != "impacto material bajo":
            parts.append(swing_win.capitalize() + ".")
        if swing_lose and swing_lose != "impacto material bajo":
            parts.append(swing_lose.capitalize() + ".")
    label = str(future_difficulty.get("label", "")).strip().lower()
    top6 = _safe_int(future_difficulty.get("top6_matches"), 0)
    hard_opponents = future_difficulty.get("hard_opponents") or []
    urgency = str(relegation.get("urgency", "")).strip().lower()
    gap_to_drop = relegation.get("gap_to_drop_zone")
    gap_to_safe = relegation.get("gap_to_safe_line")
    if objective and objective.get("objective_key") != "survival":
        urgency = ""
        gap_to_drop = None
        gap_to_safe = None
    if label in ("hard", "very hard", "alta", "muy alta"):
        opponents_text = f" ({', '.join(hard_opponents[:3])})" if hard_opponents else ""
        parts.append(
            f"Calendario futuro exigente con {top6} rivales del top-6{opponents_text}. "
            "Posibles rotaciones hoy para reservar jugadores clave."
        )
    elif label in ("easy", "low", "baja"):
        parts.append("Calendario próximo equilibrado, sin presión de conservar fuerzas.")
    else:
        if top6 > 0:
            parts.append(f"Calendario futuro con {top6} rivales del top-6.")
        else:
            parts.append("Calendario próximo sin rivales especialmente exigentes.")
    if urgency in ("high", "critical", "alta", "crítica"):
        if gap_to_safe is not None and gap_to_safe > 0:
            parts.append(
                f"Urgencia clasificatoria alta, necesitan {gap_to_safe} puntos para la salvación. "
                "Juegan con la presión del descenso."
            )
        else:
            parts.append("Situación clasificatoria muy delicada, partido de alto voltaje emocional.")
    elif urgency in ("medium", "media"):
        parts.append("Cierta tensión clasificatoria, aunque no en zona crítica.")
    elif gap_to_drop is not None:
        parts.append(
            f"Nivel de urgencia bajo ({gap_to_drop:+} puntos sobre el descenso), "
            "juegan sin presión extrema."
        )
    return " ".join(parts) if parts else "Sin datos clasificatorios suficientes."


def _insight_fatigue_and_rest(
    home_fatigue: dict, away_fatigue: dict,
    home_schedule: dict, away_schedule: dict,
) -> str:
    home_label = str(home_fatigue.get("label", "")).strip().lower()
    away_label = str(away_fatigue.get("label", "")).strip().lower()
    home_days = home_schedule.get("days_since_last_match")
    away_days = away_schedule.get("days_since_last_match")
    parts = []
    if home_label and away_label:
        if home_label == away_label:
            parts.append(f"Ambos equipos llegan con una carga física similar ({home_label.capitalize()}).")
        elif home_label in ("high", "alta") and away_label not in ("high", "alta"):
            parts.append(
                f"El local llega con mayor carga física ({home_label}) "
                f"frente al visitante ({away_label}). Podría notar el cansancio."
            )
        elif away_label in ("high", "alta") and home_label not in ("high", "alta"):
            parts.append(
                f"El visitante llega con mayor carga física ({away_label}) "
                f"frente al local ({home_label}). Ventaja física para el equipo local."
            )
        else:
            parts.append(f"Carga física: local {home_label}, visitante {away_label}.")
    if home_days is not None and away_days is not None:
        try:
            h, a = int(home_days), int(away_days)
            if abs(h - a) >= 2:
                if h > a:
                    parts.append(f"El local descansó {h} días vs {a} días del visitante. Ligera ventaja física para el local.")
                else:
                    parts.append(f"El visitante descansó {a} días vs {h} días del local. Ligera ventaja física para el visitante.")
            else:
                parts.append(f"Tiempo de descanso similar ({h} vs {a} días).")
        except (TypeError, ValueError):
            pass
    return " ".join(parts) if parts else "Sin datos de fatiga y descanso disponibles."


def _insight_weather(weather: dict) -> str:
    temp = _safe_float(weather.get("temperature_c"))
    precip = _safe_float(weather.get("precipitation_probability"))
    wind = _safe_float(weather.get("wind_speed_kmh"))
    if temp is None:
        return "Sin datos meteorológicos disponibles."
    conditions = []
    if 15 <= temp <= 25:
        conditions.append(f"Temperatura ideal ({temp:.0f}ºC)")
    elif temp < 8:
        conditions.append(f"Frío notable ({temp:.0f}ºC), posible impacto en el ritmo de juego")
    elif temp > 30:
        conditions.append(f"Calor intenso ({temp:.0f}ºC), favorece a equipos con mayor fondo físico")
    else:
        conditions.append(f"Temperatura {temp:.0f}ºC")
    if precip is not None:
        if precip >= 60:
            conditions.append("alta probabilidad de lluvia que puede alterar el juego técnico")
        elif precip >= 30:
            conditions.append("posibilidad de lluvia moderada")
        else:
            conditions.append("sin riesgo de lluvia")
    if wind is not None:
        if wind >= 40:
            conditions.append(f"viento fuerte ({wind:.0f} km/h) que perjudica el juego combinativo")
        elif wind >= 20:
            conditions.append(f"viento moderado ({wind:.0f} km/h)")
        else:
            conditions.append("sin viento significativo")
    base = ", ".join(conditions[:2]) if conditions else "condiciones normales"
    wind_part = conditions[2] if len(conditions) > 2 else ""
    if wind_part:
        return f"{base}, {wind_part}."
    if "ideal" in base and "lluvia" not in base:
        return f"{base}. Condiciones perfectas para el juego técnico y los goles."
    return f"{base}."


def _insight_travel(travel: dict) -> str:
    km = _safe_float(travel.get("distance_km"))
    international = travel.get("international_trip", False)
    if km is None:
        return "Sin datos de desplazamiento disponibles."
    if international:
        return f"Desplazamiento internacional ({km:.0f} km). Impacto significativo en la preparación del visitante."
    if km < 100:
        return f"Desplazamiento corto para el visitante ({km:.0f} km). Impacto nulo."
    if km < 300:
        return f"Desplazamiento moderado para el visitante ({km:.0f} km). Impacto mínimo."
    if km < 600:
        return f"Viaje notable para el visitante ({km:.0f} km). Leve impacto físico."
    return f"Viaje largo para el visitante ({km:.0f} km). Desgaste adicional a considerar."


def _has_nonempty_percentages(values: dict) -> bool:
    if not isinstance(values, dict):
        return False
    parsed = []
    for key in ("1", "X", "2"):
        value = _safe_float(values.get(key))
        if value is not None:
            parsed.append(value)
    return any(value > 0 for value in parsed)


def _news_signal_count(team_context: dict) -> int:
    total = 0
    for bucket in ("focus_news", "media_news", "season_transition_news"):
        section = team_context.get(bucket) or {}
        total += len(section.get("items") or [])
        signals = section.get("signals") or {}
        total += sum(_safe_int(value, 0) or 0 for value in signals.values())
    generic_news = team_context.get("news") or {}
    if isinstance(generic_news, dict):
        total += len(generic_news.get("items") or [])
    elif isinstance(generic_news, list):
        total += len(generic_news)
    official = team_context.get("official_site") or {}
    total += len(official.get("items") or [])
    return total


def _qualitative_context_status(match: dict) -> dict:
    home_context = match.get("home_team_context") or {}
    away_context = match.get("away_team_context") or {}
    structured = match.get("structured_context") or {}
    injury_context = structured.get("injury_context") or {}
    home_injury = injury_context.get("home_team") or {}
    away_injury = injury_context.get("away_team") or {}
    injury_items = list(home_injury.get("items") or []) + list(away_injury.get("items") or [])
    official_items = (
        list(((home_context.get("official_site") or {}).get("items")) or [])
        + list(((away_context.get("official_site") or {}).get("items")) or [])
    )
    match_items = list(((match.get("match_news_context") or {}).get("items")) or [])
    team_items = []
    for context in (home_context, away_context):
        for bucket in ("focus_news", "media_news", "season_transition_news"):
            team_items.extend(list(((context.get(bucket) or {}).get("items")) or []))
    transition_items = [
        item for item in team_items if str(item.get("category", "")).strip()
    ]
    availability_items = [
        item
        for item in official_items + match_items + team_items
        if _contains_injury_signal(str(item.get("title", "")))
        or _contains_any(str(item.get("title", "")), DISCIPLINE_KEYWORDS + SQUAD_KEYWORDS)
    ]
    referee = (structured.get("referee_context") or {}).get("assigned_referee")
    home_status = str(home_injury.get("verification_status", "not_verified"))
    away_status = str(away_injury.get("verification_status", "not_verified"))
    verified_teams = sum(status != "not_verified" for status in (home_status, away_status))
    if verified_teams == 2 and injury_items:
        roster_status = "confirmed_absences"
    elif verified_teams == 2:
        roster_status = "sources_checked_no_confirmed_absence"
    elif verified_teams == 1:
        roster_status = "partial_verification"
    else:
        roster_status = "not_verified"
    return {
        "roster_status": roster_status,
        "injury_items": len(injury_items),
        "availability_items": len(availability_items),
        "official_items": len(official_items),
        "match_items": len(match_items),
        "team_items": len(team_items),
        "season_transition_items": len(transition_items),
        "verified_teams": verified_teams,
        "home_roster_status": home_status,
        "away_roster_status": away_status,
        "referee_confirmed": bool(referee),
    }


def _match_data_confidence(match: dict) -> dict:
    market_context = match.get("market_context") or {}
    market = market_context.get("normalized_percent") or {}
    market_source = str(market_context.get("source") or "").strip()
    has_real_odds = bool(match.get("odds")) or market_source == "odds"
    has_reference = _has_nonempty_percentages(market)
    has_official = _has_nonempty_percentages(match.get("official_quiniela_percentages") or {})
    history = match.get("history_context") or {}
    competition = match.get("competition_context") or {}
    weather = match.get("weather_context") or {}
    travel = match.get("travel_context") or {}
    qualitative = _qualitative_context_status(match)

    score = 0
    strengths: list[str] = []
    missing: list[str] = []

    if has_real_odds:
        score += 25
        strengths.append("cuotas reales")
    elif has_reference:
        score += 10
        strengths.append("referencia 1X2 sin cuotas reales")
        missing.append("cuotas reales")
    else:
        missing.append("cuotas/referencia 1X2")

    if has_official:
        score += 10
        strengths.append("porcentajes de quiniela")
    else:
        missing.append("porcentajes de quiniela")

    if str(match.get("league", "")).strip() and str(match.get("league", "")).strip() != "league_unresolved":
        score += 5
        strengths.append("liga identificada")
    else:
        missing.append("liga identificada")

    if _safe_float(weather.get("temperature_c")) is not None:
        score += 5
        strengths.append("clima")
    else:
        missing.append("clima")

    if _safe_float(travel.get("distance_km")) is not None:
        score += 5
        strengths.append("viaje")
    else:
        missing.append("viaje")

    home_upcoming = competition.get("home_upcoming") or []
    away_upcoming = competition.get("away_upcoming") or []
    if home_upcoming or away_upcoming:
        score += 10
        strengths.append("calendario próximo")
    else:
        missing.append("calendario próximo")

    home_recent = ((history.get("home") or {}).get("recent_all") or {}).get("form")
    away_recent = ((history.get("away") or {}).get("recent_all") or {}).get("form")
    table_quality = history.get("table_quality") or {}
    season_preview = competition.get("season_preview") or {}
    season_transition = competition.get("season_transition") or {}
    transition_evidence = _safe_int(season_transition.get("evidence_count"), 0) or 0
    previous_home = ((season_transition.get("home") or {}).get("previous_season") or {})
    previous_away = ((season_transition.get("away") or {}).get("previous_season") or {})
    if season_preview.get("active"):
        if previous_home.get("summary") and previous_away.get("summary"):
            score += 12
            strengths.append("temporada anterior de ambos equipos")
        else:
            missing.append("temporada anterior completa de ambos equipos")
        if transition_evidence >= 6:
            score += 14
            strengths.append("mercado, plantilla y pretemporada investigados")
        elif transition_evidence:
            score += 7
            strengths.append("contexto parcial de plantilla/pretemporada")
            missing.append("mas fuentes sobre altas, salidas y pretemporada")
        else:
            missing.append("altas, salidas, entrenador y pretemporada verificadas")
    elif home_recent and away_recent and table_quality.get("valid"):
        score += 20
        strengths.append("clasificacion y forma verificadas")
    elif home_recent and away_recent:
        score += 8
        strengths.append("forma reciente con tabla no validada")
        missing.append("clasificacion completa validada")
    else:
        missing.append("clasificacion/forma reciente")

    if (history.get("head_to_head") or {}).get("meetings"):
        score += 5
        strengths.append("H2H")
    else:
        missing.append("H2H")

    if qualitative.get("roster_status") == "confirmed_absences":
        score += 10
        strengths.append("bajas verificadas")
    elif qualitative.get("roster_status") == "sources_checked_no_confirmed_absence":
        score += 7
        strengths.append("plantillas investigadas en fuentes recientes")
    elif qualitative.get("roster_status") == "partial_verification":
        score += 4
        strengths.append("una plantilla investigada en fuentes recientes")
        missing.append("bajas/convocatorias del otro equipo")
    elif qualitative.get("team_items") or qualitative.get("match_items"):
        score += 3
        strengths.append("noticias de equipo limitadas")
        missing.append("bajas/convocatorias verificadas")
    else:
        missing.append("noticias y bajas verificadas")

    if qualitative.get("referee_confirmed"):
        score += 5
        strengths.append("arbitro confirmado")
    else:
        missing.append("arbitro confirmado")

    score = max(0, min(100, score))
    if score >= 70:
        label = "alta"
        summary = "Confianza alta: análisis apoyado en datos fuertes."
    elif score >= 45:
        label = "media"
        summary = "Confianza media: análisis útil, pero con datos incompletos."
    else:
        label = "baja"
        summary = "Confianza baja: análisis orientativo; faltan datos clave."

    return {
        "nivel": label,
        "score": score,
        "resumen": summary,
        "fortalezas": strengths[:6],
        "faltan": missing[:8],
        "cobertura_cualitativa": qualitative,
    }


# Lados sin contexto de plantilla que se toleran sin frenar el snapshot.
#
# 27/10/2026, ciclo de las 14:00: AT.CALATAYUD (Copa del Rey) no tiene plantilla
# ni noticias en ninguna fuente, TheSportsDB respondia bien y la auditoria
# rechazo el snapshot ENTERO dos veces; solo paso al tercer intento porque, de
# tanto reintentar, el proveedor acabo cortando (circuito abierto) y entonces
# se publico "degradado". 114 minutos de ciclo por un equipo de Segunda RFEF.
#
# Un equipo modesto sin datos no es un dato malo: es que no los hay. Se tolera
# un hueco cuando es de un equipo de fuera de las ligas principales que seguimos
# en un partido de copa o de categoria inferior, o cuando son muy pocos huecos
# en toda la jornada. Lo masivo -muchos lados vacios- sigue frenando, y una
# evidencia invalida frena siempre.
AUDIT_MAX_LADOS_SIN_CONTEXTO = max(
    0, int(os.getenv("QUINIAI_AUDIT_MAX_LADOS_SIN_CONTEXTO", "3") or 3)
)
# Por debajo de esta proporcion de lados auditados un hueco se tolera aunque
# sea de un equipo de Primera: 1 de 30 en una quiniela de 15 partidos.
AUDIT_PROPORCION_LADOS_SIN_CONTEXTO = 0.05


def _ligas_principales_seguidas() -> set[str]:
    ligas = {
        _canonical_league_key(key)
        for key in LEAGUE_PRIORITY
        if not _is_non_domestic_competition(key)
    }
    ligas.update(_canonical_league_key(key) for key in _LIGAS_PROFESIONALES_ES)
    ligas.discard("")
    return ligas


def _lado_de_equipo_modesto(match: dict, side: str) -> bool:
    """True si el lado es de un equipo de fuera de las ligas que seguimos.

    Solo en partidos de copa nacional o de categoria inferior: en un cruce
    europeo un club con la liga sin resolver no es "modesto", y en un partido
    de una liga principal los dos equipos son de esa liga.
    """
    liga_partido = _canonical_league_key(match.get("league"))
    principales = _ligas_principales_seguidas()
    if not liga_partido or liga_partido == "league_unresolved":
        return False
    if liga_partido in principales or _is_non_domestic_competition(liga_partido):
        return False
    historia = ((match.get("history_context") or {}).get(side) or {})
    liga_equipo = (
        _canonical_league_key(historia.get("league_key"))
        if historia.get("league_scope") == "domestic"
        else ""
    )
    return liga_equipo not in principales


def _lados_sin_contexto_tolerables(empty_sides: list, total_sides: int) -> bool:
    """Pocos huecos, o solo de equipos modestos: se publica igualmente."""
    if not empty_sides:
        return True
    if len(empty_sides) > AUDIT_MAX_LADOS_SIN_CONTEXTO:
        return False
    if all(item.get("modest") for item in empty_sides):
        return True
    return bool(total_sides) and len(empty_sides) / total_sides < AUDIT_PROPORCION_LADOS_SIN_CONTEXTO


def _omitir_contexto_de_lados_vacios(focus_matches: list, empty_sides: list) -> None:
    """Marca los lados sin contexto de plantilla para que la IA no lo invente."""
    vacios = {(item.get("match"), item.get("side")) for item in empty_sides}
    for match in focus_matches:
        etiqueta = f"{match.get('local', '')} - {match.get('visitante', '')}".strip(" -")
        transicion = ((match.get("competition_context") or {}).get("season_transition") or {})
        for side in ("home", "away"):
            if (etiqueta, side) in vacios and isinstance(transicion.get(side), dict):
                transicion[side]["context_omitted"] = True
                transicion[side]["summary"] = "sin contexto de plantilla disponible; no suponer nada"


def _audit_season_transition_snapshot(snapshot: dict) -> dict:
    """Impide publicar contexto de verano cruzado entre clubes.

    La ausencia honesta de noticias no es un error si existe una base de la
    temporada anterior. Si una evidencia deja de pasar el mismo filtro que la
    selecciono, o un lado carece de ambas cosas, el snapshot queda rechazado.
    """
    focus_matches = list((snapshot or {}).get("quiniela_focus_matches") or [])
    invalid_evidence = []
    empty_sides = []
    checked_evidence = 0
    for match in focus_matches:
        match_label = f"{match.get('local', '')} - {match.get('visitante', '')}".strip(" -")
        transition = ((match.get("competition_context") or {}).get("season_transition") or {})
        for side, lado in (("home", "local"), ("away", "visitante")):
            # Con el nombre sin marca -"VALENCIA"- una noticia femenina correcta
            # de un cruce femenino se juzga contra el equipo masculino y sale
            # invalida. Se juzga con el mismo nombre con el que se buscó.
            team_name = (
                _nombre_para_el_proveedor(match, lado)
                or str(match.get(lado, "")).strip()
            )
            side_context = transition.get(side) or {}
            previous_summary = str(
                ((side_context.get("previous_season") or {}).get("summary") or "")
            ).strip()
            evidence = list(side_context.get("all_evidence") or [])
            # Con la temporada en marcha (tabla util, sin season_preview
            # activo) no hay "temporada anterior" y los rumores de verano
            # caducan (21 dias): un club sin noticias recientes se queda sin
            # nada. J19: Athletic y Sporting rechazaban todos los ciclos desde
            # el 3 nov. Se anota y se omite; ya no frena.
            temporada_en_marcha = not transition.get("active")
            if not previous_summary and not evidence:
                empty_sides.append(
                    {
                        "match": match_label,
                        "side": side,
                        "team": team_name,
                        "modest": _lado_de_equipo_modesto(match, side),
                        "season_underway": temporada_en_marcha,
                    }
                )
            for item in evidence:
                checked_evidence += 1
                title = str(item.get("title", "")).strip()
                score = _team_relevance_score(title, team_name)
                opponent_only = _is_opponent_only_transition_title(title, team_name)
                if score <= 0 or opponent_only:
                    invalid_evidence.append(
                        {
                            "match": match_label,
                            "side": side,
                            "team": team_name,
                            "title": title,
                            "relevance_score": score,
                            "opponent_only": opponent_only,
                        }
                    )
    # Una evidencia contaminada es un dato malo y frena siempre: publicar
    # contexto del equipo de al lado es peor que no publicar.
    #
    # Un lado sin contexto es una ausencia, y la ausencia solo es culpa nuestra
    # si el proveedor estaba respondiendo. Si estaba caido, frenar por eso deja
    # a todo el mundo sin jornada por una averia ajena que no podemos arreglar
    # esperando. En ese caso se publica marcado como degradado, para que quien
    # lo lea sepa que va con menos contexto del normal.
    #
    # Tampoco frenan unos pocos huecos de equipos modestos (ver
    # _lados_sin_contexto_tolerables): se publican tal cual, sin contexto, y
    # quedan listados aqui en "tolerated_empty_sides".
    #
    # Los lados sin contexto ya no frenan nunca: se publica sin el contexto de
    # plantilla de ese lado (marcado "context_omitted") y queda en el registro.
    # Solo una evidencia invalida rechaza el snapshot.
    proveedor_degradado = _sportsdb_degradado()
    degradado = bool(empty_sides) and proveedor_degradado
    tolerados = bool(empty_sides) and not proveedor_degradado
    if empty_sides:
        _omitir_contexto_de_lados_vacios(focus_matches, empty_sides)
    return {
        "ok": bool(focus_matches) and not invalid_evidence,
        "degraded": degradado,
        "tolerated_empty_sides": empty_sides[:20] if tolerados else [],
        "degraded_reason": (
            "TheSportsDB no respondio durante el ciclo "
            f"({_SPORTSDB_FALLOS_CICLO} peticiones rechazadas); "
            "se publica con menos contexto de plantillas"
            if degradado
            else ""
        ),
        "provider_failures": _SPORTSDB_FALLOS_CICLO,
        "focus_matches": len(focus_matches),
        "checked_evidence": checked_evidence,
        "invalid_evidence_count": len(invalid_evidence),
        "empty_side_count": len(empty_sides),
        "invalid_evidence": invalid_evidence[:20],
        "empty_sides": empty_sides[:20],
    }


def _transition_briefing_side(context: dict) -> dict:
    def compact(items: list[dict]) -> list[dict]:
        return [
            {
                "titular": item.get("title", ""),
                "fuente": item.get("source", ""),
                "fecha": item.get("published_at", ""),
                "calidad": item.get("evidence_quality", ""),
                "estado_hecho": item.get("fact_status", "reported"),
                "enlace": item.get("link", ""),
            }
            for item in (items or [])[:4]
        ]

    previous = context.get("previous_season") or {}
    return {
        "resumen": context.get("summary", ""),
        "temporada_anterior": {
            "situacion": previous.get("status", ""),
            "liga": previous.get("last_season_league", ""),
            "puesto": previous.get("last_season_position"),
            "puntos": previous.get("last_season_points"),
            "resumen": previous.get("summary", ""),
        },
        "altas_y_refuerzos": compact(context.get("signings") or []),
        "operaciones_y_rumores_no_confirmados": compact(
            context.get("transfer_reports") or []
        ),
        "salidas": compact(context.get("departures") or []),
        "posibles_salidas_no_confirmadas": compact(
            context.get("departure_reports") or []
        ),
        "entrenador": compact(context.get("coach_changes") or []),
        "bajas_y_disponibilidad": compact(context.get("availability") or []),
        "pretemporada": compact(context.get("preseason") or []),
        "ascenso_descenso": compact(context.get("promotion_history") or []),
        "plantilla_y_vestuario": compact(
            list(context.get("squad_news") or []) + list(context.get("morale") or [])
        ),
        "cobertura": context.get("coverage", "none"),
        "evidencias": context.get("evidence_count", 0),
    }


def _transicion_guardada_sigue_valiendo(match: dict, transicion: dict) -> bool:
    """¿La transición que ya trae el partido pasa el filtro de hoy?

    Se reutilizaba sin mirarla. Cuando se añadió el filtro por categoría, las
    evidencias guardadas en ciclos anteriores dejaron de pasarlo -noticias
    femeninas colgando de equipos masculinos- y la auditoría rechazaba el
    snapshot entero, ciclo tras ciclo, porque nunca se reconstruía. Aquí se
    aplica el mismo criterio que usa la auditoría: si algo ya no vale, se
    rehace.
    """
    for side, lado in (("home", "local"), ("away", "visitante")):
        equipo = (
            _nombre_para_el_proveedor(match, lado) or str(match.get(lado, "")).strip()
        )
        if not equipo:
            return False
        for item in ((transicion.get(side) or {}).get("all_evidence") or []):
            titulo = str(item.get("title", "")).strip()
            if _team_relevance_score(titulo, equipo) <= 0 or _is_opponent_only_transition_title(
                titulo, equipo
            ):
                print(
                    f"[transicion] {match.get('local','')} - {match.get('visitante','')}: "
                    f"evidencia guardada que ya no vale ({titulo[:70]!r}); se rehace"
                )
                return False
    return True


def _transicion_por_categoria(team_name: str) -> dict:
    if _categoria_por_nombre(team_name) == "female":
        return fetch_season_transition_news_femenino(team_name)
    return fetch_season_transition_news(team_name)


BLOQUES_DE_NOTICIAS_DEL_EQUIPO = (
    "news",
    "focus_news",
    "media_news",
    "season_transition_news",
    "official_site",
)
# La web del club casi nunca se nombra a si misma -"Trabaja con nosotros",
# "Rueda de prensa del primer equipo"-, asi que ese bloque nunca paso por el
# filtro de relevancia y aplicarselo ahora lo dejaria vacio. A los demas si,
# porque es el filtro con el que se eligieron.
BLOQUES_SIN_FILTRO_DE_RELEVANCIA = ("official_site",)


def _es_de_su_categoria(titulo: str, equipo: str) -> bool:
    return not _titular_de_otra_categoria(titulo, equipo)


def _titular_habla_del_equipo(titulo: str, equipo: str) -> bool:
    """El filtro con el que se eligieron las noticias de equipo al buscarlas."""
    return _team_relevance_score(titulo, equipo) > 0


def _evidencia_de_transicion_vale(titulo: str, equipo: str) -> bool:
    """El mismo criterio que usa la auditoria para aceptar una evidencia."""
    return _team_relevance_score(titulo, equipo) > 0 and not _is_opponent_only_transition_title(
        titulo, equipo
    )


def _titulares_del_equipo(items: list, equipo: str, criterio=_es_de_su_categoria) -> list:
    """Se queda con los titulares que pasan el criterio para este equipo."""
    return [
        item
        for item in items
        if not (
            isinstance(item, dict)
            and item.get("title")
            and not criterio(str(item.get("title", "")), equipo)
        )
    ]


def _filtrar_titulares(nodo, equipo: str, criterio=_es_de_su_categoria) -> int:
    """Quita de cualquier lista de titulares los que no son de este equipo."""
    retirados = 0
    if isinstance(nodo, dict):
        for clave, valor in list(nodo.items()):
            if isinstance(valor, list):
                buenos = _titulares_del_equipo(valor, equipo, criterio)
                if len(buenos) != len(valor):
                    retirados += len(valor) - len(buenos)
                    nodo[clave] = buenos
            else:
                retirados += _filtrar_titulares(valor, equipo, criterio)
    return retirados


def _quitar_tablas_de_otra_liga(match: dict) -> int:
    """Quita de un partido guardado la clasificación que no es de su liga.

    El arreglo del relleno no le llega a un partido que ya estaba guardado:
    como no vuelve a pasar por el enriquecimiento, se sirve con lo que tuviera.
    El Andorra CF seguía saliendo "15º con 1 partido jugado" con la tabla de la
    liga andorrana después de arreglar la causa, y de ahí salió el "Granada y
    Andorra están 14º y 15º, separados por nada" del informe.

    Solo actúa cuando el partido es de una competición doméstica: en una
    jornada europea las fichas de los dos equipos son de sus ligas y eso está
    bien.
    """
    liga = _canonical_league_key(match.get("league") or "")
    if not liga or liga in NON_DOMESTIC_LEAGUE_KEYS or liga == "soccer_spain_copa_del_rey":
        # En la Copa cada equipo trae la tabla de su liga, y esta bien.
        return 0
    historia = match.get("history_context") or {}
    quitadas = 0
    for lado in ("home", "away"):
        bloque = historia.get(lado)
        if not isinstance(bloque, dict):
            continue
        tabla = bloque.get("table") or {}
        if not tabla.get("position"):
            continue
        suya = str(
            bloque.get("league_key") or tabla.get("league_key") or ""
        ).strip()
        if suya and suya != liga:
            print(
                f"[tabla] {match.get('local','')} - {match.get('visitante','')} [{lado}]: "
                f"la clasificación guardada es de {suya} y el partido es de {liga}; se retira"
            )
            bloque["table"] = {}
            quitadas += 1
    return quitadas


ESPN_ENABLED = os.getenv("QUINIAI_ESPN", "1").strip().lower() not in {"0", "false", "no", "off"}
ESPN_MARCADOR_TTL_SECONDS = 3 * 3600
ESPN_TABLA_TTL_SECONDS = 2 * 3600
# Pais tal como lo escribe ESPN -> codigo, para geocodificar la ciudad de la
# sede sin que "Oviedo" acabe en Florida.
_PAIS_ESPN_A_CODIGO = {
    **{nombre.lower(): codigo for nombre, codigo, *_ in SELECCIONES_UEFA},
    "spain": "ES", "czechia": "CZ", "turkiye": "TR", "türkiye": "TR",
    "united kingdom": "GB", "northern ireland": "GB", "ireland": "IE",
}


# Clubes que ESPN escribe de una forma que no se parece a la del boleto: en
# espanol, con siglas o con letras (ø) que se pierden al normalizar.
_ALIAS_CLUB_ESPN = {
    # J8 y J9: "Andorra CF" (como lo resuelve TheSportsDB) no encontraba al FC
    # Andorra. "andorra" a secas no se toca: puede ser la seleccion.
    "andorra cf": "FC Andorra",
    "copenhague": "F.C. København",
    "copenhagen": "F.C. København",
    "fc copenhagen": "F.C. København",
    "brondby": "Brøndby IF",
    "brondby if": "Brøndby IF",
    "aarhus": "AGF",
    "aarhus gf": "AGF",
    "agf aarhus": "AGF",
    "nordsjaelland": "FC Nordsjælland",
    "fc nordsjaelland": "FC Nordsjælland",
    "sonderjyske": "Sønderjyske Fodbold",
    "amberes": "Antwerp",
    "malinas": "KV Mechelen",
    "cercle brujas": "Cercle Brugge KSV",
    "cercle brugge": "Cercle Brugge KSV",
    "st lieja": "Standard Liege",
    "atl mineiro": "Atlético-MG",
    "atletico mineiro": "Atlético-MG",
    "ny red bulls": "Red Bull New York",
    "new york red bulls": "Red Bull New York",
    "los angeles fc": "LAFC",
    "austria wien": "Austria Vienna",
    "austria viena": "Austria Vienna",
    "fk austria wien": "Austria Vienna",
}


def _similitud_espn(pedido: str, candidato: str) -> float:
    """_team_similarity_score con las formas de ESPN para los filiales.

    ESPN escribe "Real Sociedad II" donde el boleto dice "R.SOCIEDAD B".
    """
    base = _team_similarity_score(pedido, candidato)
    alterno = re.sub(r"\bII\b", "B", str(candidato or ""))
    if alterno != candidato:
        base = max(base, _team_similarity_score(pedido, alterno))
    return base


def _espn_eventos_del_dia(slug: str, dia: str) -> list[dict]:
    clave = f"espn:marcador:v2:{slug}:{dia}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, ESPN_MARCADOR_TTL_SECONDS)
    if cached is not None:
        return list(cached)
    try:
        data = _request_json(ESPN_SCOREBOARD_URL.format(slug=slug), params={"dates": dia}, timeout=15)
    except Exception as exc:
        print(f"[espn] marcador {slug} {dia}: {exc}")
        return list(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or [])
    eventos = _espn_parse_eventos(data if isinstance(data, dict) else {})
    _cache_set(EXTERNAL_FEEDS_CACHE, clave, eventos)
    return eventos


def _espn_clasificacion(slug: str) -> dict:
    clave = f"espn:tabla:v1:{slug}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, ESPN_TABLA_TTL_SECONDS)
    if cached is not None:
        return dict(cached)
    try:
        data = _request_json(ESPN_STANDINGS_URL.format(slug=slug), timeout=15)
    except Exception as exc:
        print(f"[espn] clasificacion {slug}: {exc}")
        return dict(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or {})
    tabla = _espn_parse_clasificacion(data if isinstance(data, dict) else {}, slug)
    if tabla:
        _cache_set(EXTERNAL_FEEDS_CACHE, clave, tabla)
    return tabla


def _espn_calendario_equipo(slug: str, team_id: str) -> list[dict]:
    if not team_id:
        return []
    clave = f"espn:calendario:v1:{slug}:{team_id}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, ESPN_TABLA_TTL_SECONDS)
    if cached is not None:
        return list(cached)
    try:
        data = _request_json(ESPN_TEAM_SCHEDULE_URL.format(slug=slug, team_id=team_id), timeout=15)
    except Exception as exc:
        print(f"[espn] calendario {slug} {team_id}: {exc}")
        return list(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or [])
    filas = _espn_filas_de_calendario(data if isinstance(data, dict) else {})
    _cache_set(EXTERNAL_FEEDS_CACHE, clave, filas)
    return filas


def _refrescar_forma_con_espn(bloque: dict, fila: dict, slug: str, kickoff_dt: datetime | None) -> bool:
    """Si la racha guardada tiene menos partidos de los que ya lleva el equipo,
    se rehace con sus resultados de ESPN (misma liga y temporada)."""
    objetivo = min(5, int(fila.get("played") or 0))
    reciente = bloque.get("recent_all") if isinstance(bloque.get("recent_all"), dict) else {}
    if objetivo <= 0 or int(reciente.get("matches") or 0) >= objetivo:
        return False
    filas = _espn_calendario_equipo(slug, fila.get("espn_team_id", ""))
    if kickoff_dt is not None:
        filas = [f for f in filas if (_parse_iso_datetime(f.get("KickoffUTC", "")) or kickoff_dt) < kickoff_dt]
    nombre = fila.get("espn_team") or fila.get("team") or ""
    todas = _recent_form_metrics(filas, nombre, 5)
    if int((todas or {}).get("matches") or 0) <= int(reciente.get("matches") or 0):
        return False
    bloque["recent_all"] = todas
    bloque["recent_home"] = _recent_form_metrics([f for f in filas if f.get("HomeTeam") == nombre], nombre, 5)
    bloque["recent_away"] = _recent_form_metrics([f for f in filas if f.get("AwayTeam") == nombre], nombre, 5)
    bloque["streak"] = {**(bloque.get("streak") or {}), "sequence": todas.get("form", "")}
    bloque["form_source"] = "espn-schedule"
    return True


def _espn_forma_del_partido(slug: str, event_id: str) -> dict:
    if not event_id:
        return {}
    clave = f"espn:forma:v1:{slug}:{event_id}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, ESPN_MARCADOR_TTL_SECONDS)
    if cached is not None:
        return dict(cached)
    try:
        data = _request_json(ESPN_SUMMARY_URL.format(slug=slug), params={"event": event_id}, timeout=15)
    except Exception as exc:
        print(f"[espn] resumen {slug} {event_id}: {exc}")
        return dict(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or {})
    forma = _espn_forma_de_resumen(data if isinstance(data, dict) else {})
    _cache_set(EXTERNAL_FEEDS_CACHE, clave, forma)
    return forma


def _forma_de_selecciones_con_espn(match: dict, evento: dict) -> list[str]:
    """Racha de cada seleccion (ultimos 5, cualquier competicion) con ESPN.

    El historico de Nations League no trae partidos de esta temporada, asi que
    en las jornadas 10 y 11 ninguna seleccion tenia forma. Se rellena lo que
    falta, se rehace la que ya era de ESPN y se sustituye la de otra fuente
    solo si ESPN conoce mas partidos.
    """
    forma = _espn_forma_del_partido(evento.get("slug", ""), evento.get("espn_event_id", ""))
    if not forma:
        return []
    ko = _parse_iso_datetime(match.get("kickoff", ""))
    historia = match.setdefault("history_context", {})
    cambios = []
    for clave, nombre_espn in (("home", evento.get("local", "")), ("away", evento.get("visitante", ""))):
        partidos = forma.get(nombre_espn) or []
        if ko is not None:
            partidos = [p for p in partidos if (_parse_iso_datetime(p.get("date", "")) or ko) < ko]
        bloque = historia.get(clave) if isinstance(historia.get(clave), dict) else {}
        if not partidos:
            continue
        reciente = bloque.get("recent_all") if isinstance(bloque.get("recent_all"), dict) else {}
        if reciente.get("form") and bloque.get("form_source") != "espn-summary":
            # La que hay se queda salvo que ESPN tenga mas partidos: Espana
            # llevaba 1 partido de forma con 2 jugados en su grupo de la tabla.
            if int(reciente.get("matches") or 0) >= min(5, len(partidos)):
                continue
        metricas = _espn_metricas_de_forma(partidos[-5:])
        if (
            reciente.get("form")
            and bloque.get("form_source") == "espn-summary"
            and metricas.get("form") == reciente.get("form")
            and int(metricas.get("matches") or 0) == int(reciente.get("matches") or 0)
        ):
            continue
        bloque = dict(bloque)
        bloque.setdefault("resolved_name", nombre_espn)
        bloque["recent_all"] = metricas
        bloque["recent_home"] = _espn_metricas_de_forma([p for p in partidos if p["home"]][-5:])
        bloque["recent_away"] = _espn_metricas_de_forma([p for p in partidos if not p["home"]][-5:])
        bloque["streak"] = {"sequence": metricas["form"]}
        bloque["form_source"] = "espn-summary"
        bloque.setdefault("league_scope", "international")
        historia[clave] = bloque
        cambios.append(f"racha {clave} de ESPN: {metricas['form']}")
    if cambios:
        historia["supported"] = True
    return cambios


def _nombres_del_lado(match: dict, lado: str) -> list[str]:
    bloque = ((match.get("history_context") or {}).get("home" if lado == "local" else "away")) or {}
    nombres = [
        _nombre_para_el_proveedor(match, lado),
        match.get(f"{lado}_lae") or "",
        match.get(lado) or "",
        bloque.get("resolved_name") or "",
    ]
    nombres = [n for n in dict.fromkeys(str(n).strip() for n in nombres) if n]
    for n in list(nombres):
        alias = _ALIAS_CLUB_ESPN.get(_normalize_team_name(_strip_gender_suffix(n)), "")
        if alias and alias not in nombres:
            nombres.append(alias)
    return nombres


# Sedes cuya ciudad viene mal en ESPN. El Nuevo Mirandilla (JP Financial
# Estadio, antes Ramon de Carranza) esta en Cadiz capital; ESPN lo da en "La
# Linea de la Concepcion", a 120 km, y con esa ciudad se pedia la meteo.
_CIUDAD_DE_SEDE_CORREGIDA = {
    "nuevo mirandilla": ("Cádiz", "Spain"),
    "estadio nuevo mirandilla": ("Cádiz", "Spain"),
    "jp financial estadio": ("Cádiz", "Spain"),
    "ramon de carranza": ("Cádiz", "Spain"),
    "estadio ramon de carranza": ("Cádiz", "Spain"),
}


def _corregir_ciudad_de_sede(evento: dict) -> dict:
    """El evento con la ciudad buena si la sede es una de las que ESPN sitúa mal."""
    sede = re.sub(r"\s+", " ", _normalize_ascii(str(evento.get("venue") or "")).lower()).strip()
    corregida = _CIUDAD_DE_SEDE_CORREGIDA.get(sede)
    if not corregida or str(evento.get("city") or "").strip() == corregida[0]:
        return evento
    evento = dict(evento)
    evento["city_espn"] = evento.get("city", "")
    evento["city"], evento["country"] = corregida
    return evento


def _aplicar_evento_espn(
    match: dict, evento: dict, selecciones: bool, hora_corregida: bool = False
) -> list[str]:
    """Sede, ciudad y competicion del partido confirmado en el calendario.

    Con `hora_corregida` la meteo se vuelve a pedir aunque la ciudad no cambie:
    la que hubiera era de la hora anterior.
    """
    cambios: list[str] = []
    evento = _corregir_ciudad_de_sede(evento)
    estructurado = match.setdefault("structured_context", {})
    ev = estructurado.setdefault("event_context", {})
    ev["espn_event_id"] = evento.get("espn_event_id", "")
    ev["espn_league"] = evento.get("league_name", "")
    ciudad = ", ".join(p for p in (evento.get("city"), evento.get("country")) if p)
    ciudad_anterior = str(ev.get("stadium_city") or "")
    if evento.get("venue"):
        if ev.get("venue") != evento["venue"]:
            cambios.append(f"sede {ev.get('venue') or '-'} -> {evento['venue']}")
        ev["venue"] = evento["venue"]
        ev["stadium_city"] = ciudad or ev.get("stadium_city", "")
        ev["venue_source"] = "espn-fixture"
    if not ev.get("league") and evento.get("league_name"):
        ev["league"] = evento["league_name"]
    try:
        cambios.extend(_cuotas_de_respaldo_espn(match, evento))
    except Exception as exc:  # contraste: nunca tumba el partido
        print(f"[espn] cuotas {match.get('local','')} - {match.get('visitante','')}: {exc}")
    liga = _canonical_league_key(match.get("league") or "")
    if selecciones and evento.get("slug") == "uefa.nations" and (
        not liga or liga == "league_unresolved" or "world_cup" in liga or liga.startswith("sportsdb_")
    ):
        match["league_feed_original"] = match.get("league", "")
        match["league"] = "soccer_uefa_nations_league"
        match["league_name"] = evento.get("league_name") or "UEFA Nations League"
        match["league_source"] = "espn-fixture"
        cambios.append("competicion tomada del calendario: UEFA Nations League")
    elif selecciones and evento.get("slug") in _ESPN_SLUGS_TORNEOS:
        # Un torneo de verano llega de TheSportsDB como "World Cup" (la ficha de
        # cualquier seleccion) o sin liga: manda el calendario donde esta.
        clave = _COMPETICION_POR_SLUG_DE_GRUPOS[evento["slug"]]
        if liga != clave:
            match["league_feed_original"] = match.get("league", "")
            match["league"] = clave
            match["league_name"] = _league_display_name(clave)
            match["league_source"] = "espn-fixture"
            cambios.append(f"competicion tomada del calendario: {match['league_name']}")
    # Meteo en la ciudad de la sede. Si no se puede, la que hubiera se queda,
    # marcada como aproximada si era la de la capital de una seleccion.
    ciudad_nueva = str(evento.get("city") or "").strip()
    if hora_corregida:
        ciudad_meteo = ciudad_nueva or str(((match.get("weather_context") or {}).get("location_city")) or "")
        cambios.extend(_recalcular_meteo_por_hora(match, ciudad_meteo, evento.get("country", ""), selecciones))
    elif ciudad_nueva and ciudad_nueva.lower() not in ciudad_anterior.lower():
        codigo = _PAIS_ESPN_A_CODIGO.get(str(evento.get("country") or "").strip().lower())
        if not codigo and selecciones:
            codigo = NATIONAL_TEAM_COUNTRY_HINTS.get(_clave_seleccion(_canonical_team_name(match.get("local", ""))))
        punto = _geocode_location(ciudad_nueva, codigo) if codigo else {}
        if punto.get("latitude") is not None and punto.get("longitude") is not None:
            meteo = fetch_weather_context(punto, match.get("kickoff", ""))
            if meteo:
                meteo = dict(meteo)
                meteo["location_basis"] = "venue"
                meteo["location_city"] = ciudad_nueva
                match["weather_context"] = meteo
                match.setdefault("match_signals", {})["weather_risk"] = _weather_risk(meteo)
                cambios.append(f"meteo recalculada en {ciudad_nueva}")
    return cambios


def _cuotas_validas(odds: object) -> bool:
    if not isinstance(odds, dict):
        return False
    try:
        return all(1.01 <= float(odds.get(k) or 0) <= 100 for k in ("1", "X", "2"))
    except (TypeError, ValueError):
        return False


def _cuotas_de_respaldo_espn(match: dict, evento: dict) -> list[str]:
    """Cuotas 1X2 de la casa que publica ESPN (DraftKings) si el partido no tiene.

    Nunca pisa las de The Odds API. En Liga F ESPN no publica cuotas, asi que
    alli no cambia nada; si algun dia las publica, van marcadas como femeninas
    para que el backend las acepte en un cruce (F).
    """
    cuotas = evento.get("odds") if isinstance(evento.get("odds"), dict) else {}
    if not cuotas or _cuotas_validas(match.get("odds")):
        return []
    bloque = {k: float(cuotas[k]) for k in ("1", "X", "2")}
    if not _cuotas_validas(bloque):
        return []
    match["odds"] = bloque
    match["bookmaker"] = f"{cuotas.get('bookmaker') or 'ESPN'} (via ESPN)"
    match["odds_source"] = "espn-scoreboard"
    if evento.get("slug") == ESPN_SLUG_LIGA_F:
        match["odds_femenino"] = True
    mercado = match.setdefault("market_context", {})
    oficial = mercado.get("official_percent")
    mercado.update(_odds_probabilities(bloque))
    if oficial:
        mercado["official_percent"] = oficial
    return [f"cuotas de respaldo {match['bookmaker']}: {bloque['1']}/{bloque['X']}/{bloque['2']}"]


def _descanso_guardado_vale(actual: dict, datos: dict, kickoff: datetime) -> bool:
    """True si el descanso guardado se puede dejar como esta.

    Antes solo se cambiaba si ESPN daba MENOS dias. Pero los dias se cuentan
    contra el kickoff que hubiera entonces: el Barcelona F guardo "2 dias" con
    ultimo partido el 30-sep 16:45 y un kickoff anterior, y con el kickoff
    bueno (4-oct 15:00, 3,9 dias) nunca se rehacia porque 2 < 3. Ahora el
    guardado solo vale si cuadra con su propia fecha de ultimo partido y el
    kickoff actual, y si ESPN no conoce un partido mas reciente.
    """
    dias_actuales = _safe_int(actual.get("days_since_last_match"), None)
    if dias_actuales is None:
        return False
    if actual.get("rest_source") == "espn-summary":
        # Es nuestro propio calculo de un ciclo anterior: se rehace siempre.
        return False
    ultimo = _parse_iso_datetime(str(actual.get("last_match_date") or ""))
    if ultimo is not None and ultimo < kickoff:
        if int((kickoff - ultimo).total_seconds() // 86400) != dias_actuales:
            return False
    return dias_actuales <= datos["days_since_last_match"]


def _descanso_con_espn(match: dict, evento: dict) -> list[str]:
    """Dias de descanso y partidos en 14 dias con los ultimos cinco de ESPN.

    Los ultimos cinco de /summary son de TODAS las competiciones, asi que un
    partido de Champions entre semana cuenta. Solo se rellena lo que falta o
    lo que ESPN demuestra que esta desfasado (un partido mas reciente).
    """
    forma = _espn_forma_del_partido(evento.get("slug", ""), evento.get("espn_event_id", ""))
    kickoff = _parse_iso_datetime(match.get("kickoff", ""))
    if not forma or kickoff is None:
        return []
    calendario = match.setdefault("schedule_context", {})
    analitica = match.setdefault("analytics_context", {})
    viaje = _safe_float((match.get("travel_context") or {}).get("distance_km"))
    cambios = []
    for clave, nombre_espn in (("home", evento.get("local", "")), ("away", evento.get("visitante", ""))):
        datos = _espn_descanso_desde_forma(forma.get(nombre_espn) or [], kickoff)
        if not datos:
            continue
        actual = calendario.get(clave) if isinstance(calendario.get(clave), dict) else {}
        if _descanso_guardado_vale(actual, datos, kickoff):
            continue
        nuevo = dict(actual)
        nuevo.update(datos)
        nuevo["rest_source"] = "espn-summary"
        nuevo["fatigue"] = _fatigue_rating(datos["days_since_last_match"], datos["matches_last_14_days"])
        indice = _fatigue_index(
            datos["days_since_last_match"], datos["matches_last_14_days"], viaje if clave == "away" else None
        )
        nuevo["fatigue_index"] = indice
        ultimo = _parse_iso_datetime(str(datos.get("last_match_date") or ""))
        if ultimo is not None:
            nuevo["rest_days_exact"] = round((kickoff - ultimo).total_seconds() / 86400.0, 1)
        calendario[clave] = nuevo
        analitica[f"{clave}_fatigue_index"] = indice
        cambios.append(
            f"descanso {clave}: {datos['days_since_last_match']} dias, "
            f"{datos['matches_last_14_days']} partidos en 14 dias"
        )
    return cambios


def _rehacer_objetivos_con_espn(
    match: dict,
    tabla: dict,
    liga: str,
    fiabilidad: dict,
    nombres_espn: dict | None,
    tabla_visitante: dict | None = None,
) -> None:
    """Objetivos, duelo directo y etiqueta, con la misma tabla que el regimen.

    J32: los cinco partidos escoceses llevaban la tabla de ESPN (12 equipos,
    regimen normal) y al lado "sin clasificacion util ... No hay ni lider, ni
    descenso": el texto se escribia antes de que llegara la tabla y nadie lo
    rehacia. `nombres_espn` son los nombres de los dos equipos en `tabla`; sin
    los dos no se calculan objetivos (un equipo de otra liga en la Copa).
    """
    competicion = match["competition_context"]
    if not fiabilidad.get("objectives_usable"):
        competicion["home_objective"] = {}
        competicion["away_objective"] = {}
        competicion["direct_rivalry"] = {"is_direct_rivalry": False, "direct_rivalry_index": 0}
        competicion["competitive_stakes_label"] = _etiqueta_sin_objetivos(fiabilidad)
    elif nombres_espn and nombres_espn.get("home") and nombres_espn.get("away"):
        nuevo = _season_competitive_context(
            liga,
            tabla,
            nombres_espn["home"],
            nombres_espn["away"],
            _parse_iso_datetime(match.get("kickoff", "")),
            fiabilidad.get("expected_teams"),
        )
        if tabla_visitante is not None:
            # MLS, Este contra Oeste: cada uno pelea en su tabla, asi que no hay
            # duelo directo ni una linea comun.
            nuevo["away_objective"] = _team_objective_context(
                liga,
                tabla_visitante,
                nombres_espn["away"],
                _parse_iso_datetime(match.get("kickoff", "")),
                fiabilidad.get("expected_teams"),
            )
            nuevo["direct_rivalry"] = {"is_direct_rivalry": False, "direct_rivalry_index": 0}
            nuevo["competitive_stakes_label"] = _competitive_stakes_label(
                nuevo["home_objective"], nuevo["away_objective"], nuevo["direct_rivalry"]
            )
        for clave in ("home_objective", "away_objective", "direct_rivalry", "competitive_stakes_label"):
            competicion[clave] = nuevo[clave]
        # Con tabla util ya no toca apoyarse en la temporada pasada.
        previa = competicion.get("season_preview")
        if isinstance(previa, dict) and previa.get("active"):
            competicion["season_preview"] = {
                "active": False,
                "regime": fiabilidad.get("regime", ""),
                "reason": "",
                "matchdays_played": fiabilidad.get("median_played", 0),
            }
        transicion = competicion.get("season_transition")
        if isinstance(transicion, dict) and transicion.get("active"):
            transicion["active"] = False
    else:
        return

    analitica = match.setdefault("analytics_context", {})
    senales = match.setdefault("match_signals", {})
    for lado in ("home", "away"):
        objetivo = competicion[f"{lado}_objective"] or {}
        for clave in ("must_win_index", "must_not_lose_index"):
            analitica[f"{lado}_{clave}"] = senales[f"{lado}_{clave}"] = objetivo.get(clave, 0)
        for clave in ("objective_swing_if_win", "objective_swing_if_lose"):
            analitica[f"{lado}_{clave}"] = objetivo.get(clave, 0)
    indice = (competicion["direct_rivalry"] or {}).get("direct_rivalry_index", 0)
    analitica["direct_rivalry_index"] = senales["direct_rivalry_index"] = indice
    senales["season_context_phase"] = (competicion.get("season_context_phase") or {}).get("key", "")
    senales["competitive_stakes_label"] = competicion["competitive_stakes_label"]


def _recalcular_regimen_con_espn(
    match: dict,
    tabla: dict,
    liga: str,
    nombres_espn: dict | None = None,
    *,
    tabla_visitante: dict | None = None,
    siempre: bool = False,
    fuente: str = "espn-standings",
) -> list[str]:
    """Si ESPN lleva mas jornadas que la tabla con la que se decidio el regimen,
    el regimen se recalcula con la de ESPN.

    Liga F, J11: TheSportsDB decia 2 jornadas y ESPN 5. El contexto ocultaba
    posiciones y decia "arranque, 2 jornadas disputadas" mientras la forma del
    mismo partido decia "ultimos 5: 15 pts".

    Con `siempre` manda la nueva aunque no lleve mas jornadas: en las copas UEFA
    la tabla propia mezcla las previas y cuenta partidos que no son de la fase
    liga (J24: 80 equipos en la Champions).
    """
    competicion = match.setdefault("competition_context", {})
    anterior = competicion.get("table_reliability") if isinstance(competicion.get("table_reliability"), dict) else {}
    nueva = _table_reliability(tabla, liga)
    if siempre:
        if anterior.get("source") == fuente and anterior.get("median_played") == nueva.get("median_played"):
            return []
    elif float(nueva.get("median_played") or 0) <= float(anterior.get("median_played") or 0):
        return []
    nueva["source"] = fuente
    competicion["table_reliability"] = nueva
    historia = match.get("history_context") or {}
    fila_local = ((historia.get("home") or {}).get("table") or {}) if isinstance(historia, dict) else {}
    competicion["season_context_phase"] = _season_context_phase(
        _parse_iso_datetime(match.get("kickoff", "")),
        tabla,
        fila_local,
        _expected_league_teams(liga, tabla),
        liga,
    )
    preview = competicion.get("season_preview")
    if isinstance(preview, dict) and preview:
        preview["regime"] = nueva.get("regime", preview.get("regime"))
        preview["reason"] = nueva.get("reason", "")
        preview["matchdays_played"] = nueva.get("median_played", 0)
        if nueva.get("positions_usable") and preview.get("guidance"):
            # Decia "Sin clasificacion util" con la clasificacion al lado.
            preview["guidance"] = (
                "Muestra corta: el puesto es un hecho, las distancias en puntos todavia no. "
                "Apoyate tambien en cuotas, forma, bajas y factor campo."
            )
    _rehacer_objetivos_con_espn(match, tabla, liga, nueva, nombres_espn, tabla_visitante)
    return [
        f"regimen de tabla {anterior.get('regime') or '-'} ({anterior.get('median_played', '-')} jornadas) -> "
        f"{nueva.get('regime')} ({nueva.get('median_played')} jornadas, "
        f"{'ESPN' if fuente == 'espn-standings' else fuente})"
    ]


def _fila_imposible_esta_temporada(actual: dict, equipos: int, mediana: int | None) -> bool:
    """La fila propia no puede ser de la clasificacion de esta temporada.

    J32 (23/12/2026), Dundee: la tabla de respaldo sale de los resultados del
    ultimo ano y mezclaba dos temporadas: 14o de una liga de 12, con 37 jugados
    cuando la liga llevaba 19. Dos partidos sobre la mediana es el margen de los
    aplazados.
    """
    puesto = _safe_int(actual.get("position"), None)
    if puesto is not None and equipos and puesto > equipos:
        return True
    jugados = _safe_int(actual.get("played"), None)
    return jugados is not None and mediana is not None and jugados > mediana + 2


def _refrescar_tabla_con_espn(match: dict, slug: str) -> list[str]:
    """Pone al dia la clasificacion de los dos equipos con la de ESPN.

    Solo sube: si ESPN lleva menos partidos que la tabla propia, se queda la
    propia, salvo que sea imposible en esta temporada. Si un equipo no se encuentra en ESPN y la liga va claramente por
    delante de su fila, se marca como desfasado para que nadie lo lea como
    dato fresco.
    """
    tabla = _espn_clasificacion(slug)
    historia = match.get("history_context")
    if not tabla or not isinstance(historia, dict):
        return []
    liga = _canonical_league_key(match.get("league") or "")
    mediana = _espn_mediana_jugados(tabla)
    parcheados, desfasados, nombres_espn, filas_espn = [], [], {}, {}
    imposibles = []
    for lado, clave in (("local", "home"), ("visitante", "away")):
        bloque = historia.get(clave)
        if not isinstance(bloque, dict):
            continue
        actual = bloque.get("table") if isinstance(bloque.get("table"), dict) else {}
        fila = _espn_fila_de(tabla, _nombres_del_lado(match, lado), _similitud_espn)
        jugados = _safe_int(actual.get("played"), None)
        imposible = _fila_imposible_esta_temporada(
            actual, len(_espn_tabla_del_equipo(tabla, fila)), mediana
        )
        if imposible:
            imposibles.append(clave)
        if not fila:
            if imposible:
                # Sin fila de ESPN que poner, mejor sin puesto que con ese.
                bloque["table"] = {
                    **actual, "position": None, "position_omitted": "tabla de respaldo de mas de una temporada",
                }
                desfasados.append(clave)
            elif jugados is not None and mediana is not None and jugados < mediana - 1:
                desfasados.append(clave)
            continue
        nombres_espn[clave] = fila["team"]
        filas_espn[clave] = fila
        if jugados is not None and fila["played"] < jugados and not imposible:
            continue
        nueva = dict(fila)
        nueva["espn_team"] = fila["team"]
        nueva["team"] = actual.get("team") or bloque.get("resolved_name") or fila["team"]
        # La tabla es la de la liga del partido, aunque la ficha del equipo diga
        # otra (el FC Andorra figura en la liga andorrana en TheSportsDB).
        nueva["league_key"] = liga or actual.get("league_key") or bloque.get("league_key")
        if jugados is not None and jugados != fila["played"]:
            nueva["provider_played_before_refresh"] = jugados
        if (jugados, _safe_int(actual.get("points"), None), _safe_int(actual.get("position"), None)) != (
            fila["played"], fila["points"], fila["position"]
        ):
            parcheados.append(f"{clave} {jugados}->{fila['played']} jugados, {actual.get('position')}->{fila['position']}o")
        bloque["table"] = nueva
        if _refrescar_forma_con_espn(bloque, nueva, slug, _parse_iso_datetime(match.get("kickoff", ""))):
            parcheados.append(f"{clave} racha rehecha con {bloque['recent_all'].get('matches')} partidos")
    # En la MLS cada equipo compite en su conferencia; en el resto son la misma.
    tabla_local = _espn_tabla_del_equipo(tabla, filas_espn.get("home") or filas_espn.get("away") or {})
    tabla_visitante = _espn_tabla_del_equipo(tabla, filas_espn.get("away") or filas_espn.get("home") or {})
    if len(nombres_espn) == 2:
        calidad = _table_quality_snapshot(
            {**tabla_local, **tabla_visitante}, nombres_espn["home"], nombres_espn["away"], liga
        )
        if isinstance(calidad, dict) and calidad:
            calidad["source"] = "espn-standings"
            if "teams" in calidad:
                calidad["teams"] = len(tabla_local)
            historia["table_quality"] = calidad
    historia["table_freshness"] = {
        "source": "espn-standings",
        "slug": slug,
        "checked_at": _now_iso(),
        "league_median_played": mediana,
        "refreshed": parcheados,
        "stale_sides": desfasados,
    }
    try:
        regimen = _recalcular_regimen_con_espn(
            match,
            tabla_local,
            liga,
            nombres_espn,
            tabla_visitante=tabla_visitante if tabla_visitante.keys() != tabla_local.keys() else None,
            # Los objetivos salieron de esa fila (o vacios), aunque la liga no
            # haya jugado nada desde entonces.
            siempre=bool(imposibles),
        )
    except Exception as exc:
        regimen = []
        print(f"[espn] regimen {match.get('local','')} - {match.get('visitante','')}: {exc}")
    return (
        [f"tabla ESPN: {p}" for p in parcheados]
        + [f"tabla desfasada ({d})" for d in desfasados]
        + regimen
        + _descartar_jornada_imposible(match, mediana)
    )


def _descartar_jornada_imposible(match: dict, mediana) -> list[str]:
    """Quita la jornada del proveedor cuando la tabla dice que es imposible.

    TheSportsDB daba "round 1" a los partidos de la liga escocesa de la J32
    (diciembre, con 18-19 jornadas jugadas). No se pone otra en su lugar: la
    de verdad no se sabe con certeza (hay aplazados) y es mejor ninguna que
    una falsa. La del proveedor queda en round_provider.
    """
    if mediana is None or float(mediana) < 4:
        return []
    cambios = []
    for ev in (
        (match.get("structured_context") or {}).get("event_context"),
        match.get("event_context"),
    ):
        if not isinstance(ev, dict):
            continue
        ronda = _safe_int(ev.get("round"), None)
        if ronda is None or ronda >= float(mediana) / 2:
            continue
        ev["round_provider"] = ev.get("round", "")
        ev["round"] = ""
        cambios.append(f"jornada {ronda} del proveedor descartada: la liga lleva {mediana} jugadas")
    return cambios[:1]


# Estados de ESPN en los que la hora del partido es la prevista.
_ESTADOS_ESPN_PROGRAMADOS = {"", "STATUS_SCHEDULED"}


def _corregir_kickoff_con_espn(match: dict, evento: dict, eventos: list[dict]) -> list[str]:
    """La hora del partido pasa a ser la de ESPN si el cruce es inequivoco.

    J11 2026-27: los cuatro partidos de Liga F llevaban el sabado 3 a las
    14:00 UTC, la hora de relleno del boleto, y el Barcelona F - Real Madrid F
    se juega el domingo 4 a las 15:00 UTC. De esa hora salian el descanso
    ("2 dias" en vez de 3,9) y la hora de la meteo.

    Solo se cambia si:
    - `evento` es el partido elegido por _espn_elegir_partido (mismos dos
      equipos y en su orden, a menos de 36 h, sin empate entre candidatos);
    - no hay otro evento de ESPN con el mismo cruce en los dias consultados;
    - ESPN da la hora por buena (timeValid) y el partido esta programado;
    - la diferencia pasa de 15 minutos.
    La hora anterior se guarda en kickoff_original (la primera, si ya hubo
    correcciones) y su fuente en kickoff_source_original.
    """
    nuevo = _parse_iso_datetime(str(evento.get("kickoff") or ""))
    actual = _parse_iso_datetime(str(match.get("kickoff") or ""))
    if nuevo is None or actual is None:
        return []
    if abs((nuevo - actual).total_seconds()) <= 15 * 60:
        return []
    if not evento.get("time_valid", True) or evento.get("completed"):
        return []
    if str(evento.get("status") or "") not in _ESTADOS_ESPN_PROGRAMADOS:
        return []
    mismos = {
        str(e.get("espn_event_id") or "") or f"{e.get('kickoff')}"
        for e in eventos or []
        if e.get("local") == evento.get("local") and e.get("visitante") == evento.get("visitante")
    }
    if len(mismos) != 1:
        return []
    anterior = str(match.get("kickoff") or "")
    if not match.get("kickoff_original"):
        match["kickoff_original"] = anterior
        match["kickoff_source_original"] = match.get("kickoff_source", "")
    match["kickoff"] = nuevo.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    match["kickoff_source"] = "espn-fixture"
    return [f"hora {anterior} -> {match['kickoff']} (ESPN)"]


def _recalcular_meteo_por_hora(match: dict, ciudad: str, pais: str, selecciones: bool) -> list[str]:
    """Meteo a la hora corregida: en la sede si se puede, si no en el perfil del local.

    Si no hay manera de pedirla, se quita: una prevision de otra hora (o de
    otro dia) es peor que ninguna.
    """
    punto: dict = {}
    if ciudad:
        codigo = _PAIS_ESPN_A_CODIGO.get(str(pais or "").strip().lower())
        if not codigo and selecciones:
            codigo = NATIONAL_TEAM_COUNTRY_HINTS.get(_clave_seleccion(_canonical_team_name(match.get("local", ""))))
        if codigo:
            punto = _geocode_location(ciudad, codigo) or {}
    base = "venue"
    if punto.get("latitude") is None or punto.get("longitude") is None:
        perfil = ((match.get("home_team_context") or {}).get("profile") or {})
        punto = perfil if perfil.get("latitude") is not None and perfil.get("longitude") is not None else {}
        base = "home_profile"
    meteo = fetch_weather_context(punto, match.get("kickoff", "")) if punto else {}
    if not meteo:
        if match.get("weather_context"):
            match["weather_context"] = {}
            match.setdefault("match_signals", {})["weather_risk"] = _weather_risk({})
            return ["meteo retirada: era de la hora anterior"]
        return []
    meteo = dict(meteo)
    meteo["location_basis"] = base
    if base == "venue":
        meteo["location_city"] = ciudad
    match["weather_context"] = meteo
    match.setdefault("match_signals", {})["weather_risk"] = _weather_risk(meteo)
    return [f"meteo recalculada a la hora de ESPN ({ciudad or 'perfil del local'})"]


def _espn_proximos_equipo(slug: str, team_id: str) -> list[dict]:
    if not team_id:
        return []
    clave = f"espn:proximos:v1:{slug}:{team_id}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, 6 * 3600)
    if cached is not None:
        return list(cached)
    try:
        data = _request_json(
            ESPN_TEAM_SCHEDULE_URL.format(slug=slug, team_id=team_id), params={"fixture": "true"}, timeout=15
        )
    except Exception as exc:
        print(f"[espn] proximos {slug} {team_id}: {exc}")
        return list(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or [])
    filas = _espn_parse_proximos(data if isinstance(data, dict) else {}, team_id)
    _cache_set(EXTERNAL_FEEDS_CACHE, clave, filas)
    return filas


def _rellenar_proximos_con_espn(match: dict, slug: str) -> list[str]:
    """Calendario de ESPN para el lado que se ha quedado sin proximos validos.

    El FC Andorra se quedo sin ninguno: TheSportsDB (cupo gratis) solo da el
    siguiente partido, que es el de la jornada, y lo de antes era el calendario
    del Andorra CF de Teruel. El id de ESPN sale de la fila de la tabla de ESPN
    de la liga del partido, asi que no puede ser un homonimo. Solo se rellena
    lo que esta vacio; un calendario que ya hay no se toca.
    """
    kickoff = _parse_iso_datetime(str(match.get("kickoff") or ""))
    historia = match.get("history_context") if isinstance(match.get("history_context"), dict) else {}
    competicion = match.setdefault("competition_context", {})
    liga = _canonical_league_key(match.get("league") or "")
    if kickoff is None or not isinstance(competicion, dict):
        return []
    cambios = []
    for lado in ("home", "away"):
        tabla = ((historia.get(lado) or {}).get("table") or {})
        team_id = str(tabla.get("espn_team_id") or "").strip()
        if tabla.get("source") != "espn-standings" or not team_id:
            continue
        actuales = competicion.get(f"{lado}_upcoming")
        if not isinstance(actuales, list):
            # Sin la lista es que el partido no paso por el calendario (o es
            # de otro formato): no se inventa uno.
            continue
        validos = [
            f for f in actuales
            if isinstance(f, dict)
            and (_fecha_de_proximo(f)[0] or kickoff) > kickoff + timedelta(hours=40)
        ]
        if validos:
            continue
        nuevos = []
        for fila in _espn_proximos_equipo(slug, team_id):
            momento = _parse_iso_datetime(fila.get("kickoff", ""))
            if momento is None or momento <= kickoff + timedelta(hours=40):
                continue
            if not fila.get("time_valid", True):
                momento = momento.replace(hour=0, minute=0, second=0, microsecond=0)
            nombre_liga = str(fila.get("league_name") or "")
            misma_liga = _canonical_league_key(nombre_liga) == liga or nombre_liga == (
                tabla.get("league_name") or ""
            )
            nuevos.append(
                {
                    "date": momento.strftime("%Y-%m-%d"),
                    "kickoff": momento.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "venue": fila.get("venue"),
                    "opponent": fila.get("opponent", ""),
                    "opponent_position": None,
                    "opponent_points": None,
                    "league": liga if misma_liga else nombre_liga,
                    "source": "espn-schedule",
                    "espn_event_id": fila.get("espn_event_id", ""),
                }
            )
            if len(nuevos) >= 5:
                break
        if nuevos:
            competicion[f"{lado}_upcoming"] = nuevos
            cambios.append(f"proximos {lado} de ESPN: {len(nuevos)}")
    return cambios


def _ventana_de_la_jornada(jornada: dict) -> tuple[datetime, datetime] | None:
    """Primer y ultimo kickoff conocidos de la jornada (los de los partidos con hora)."""
    desde = _parse_iso_datetime(str((jornada or {}).get("kickoff_from") or ""))
    hasta = _parse_iso_datetime(str((jornada or {}).get("kickoff_to") or ""))
    momentos = [
        m
        for m in (
            _parse_iso_datetime(str((partido or {}).get("kickoff") or ""))
            for partido in (jornada or {}).get("matches") or []
        )
        if m is not None
    ]
    if momentos:
        desde = min([d for d in (desde, min(momentos)) if d is not None])
        hasta = max([h for h in (hasta, max(momentos)) if h is not None])
    if desde is None or hasta is None or hasta < desde:
        return None
    return desde, hasta


def _kickoff_de_espn_si_falta(
    match: dict, ventana: tuple[datetime, datetime] | None, ahora: datetime | None = None
) -> list[str]:
    """Hora del partido desde el calendario de ESPN cuando el partido no tiene ninguna.

    J11 2026-27: al pasar a ser la jornada en curso, la J11 dejo de salir en
    "proximas" de Eduardo -que era de donde venia la hora de los cuatro de Liga
    F- y la pagina de la jornada no trae horas. Con la jornada recien
    reconstruida (la de las 12:14 la habia podado) no habia hora guardada que
    heredar: kickoff vacio, y sin kickoff no hay contraste con ESPN, ni
    descanso, ni meteo, ni proximos, ni tabla fresca.

    Se busca el cruce en los dias de la jornada (los de los partidos que si
    tienen hora, +-1 dia). Solo se acepta si los dos equipos coinciden en su
    orden, es el unico cruce asi en esos dias, cae dentro de la ventana y ESPN
    da la hora por buena con el partido programado.
    """
    if not isinstance(match, dict) or str(match.get("kickoff") or "").strip() or not ventana:
        return []
    desde, hasta = ventana
    ahora = ahora or datetime.now(timezone.utc)
    if hasta < ahora - timedelta(hours=3) or desde > ahora + timedelta(days=12):
        return []
    liga = _canonical_league_key(match.get("league") or "")
    selecciones = _es_partido_de_selecciones(match)
    femenino = _categoria_del_partido(match) == "female"
    slugs = _espn_slugs_para_partido(liga, femenino=femenino, selecciones=selecciones)
    if not slugs:
        return []
    inicio = (desde - timedelta(days=1)).astimezone(timezone.utc).date()
    fin = (hasta + timedelta(days=1)).astimezone(timezone.utc).date()
    dias = []
    dia = inicio
    while dia <= fin and len(dias) < 7:
        dias.append(dia.strftime("%Y%m%d"))
        dia += timedelta(days=1)
    margen = timedelta(hours=36)
    for slug in slugs:
        eventos = []
        for dia_txt in dias:
            eventos.extend(_espn_eventos_del_dia(slug, dia_txt))
        eventos = [
            e
            for e in eventos
            if (lambda ko: ko is not None and desde - margen <= ko <= hasta + margen)(
                _parse_iso_datetime(str(e.get("kickoff") or ""))
            )
        ]
        evento = {}
        for nombre_l in _nombres_del_lado(match, "local"):
            for nombre_v in _nombres_del_lado(match, "visitante"):
                evento = _espn_elegir_partido(eventos, nombre_l, nombre_v, None, _similitud_espn)
                if evento:
                    break
            if evento:
                break
        if not evento:
            continue
        nuevo = _parse_iso_datetime(str(evento.get("kickoff") or ""))
        if nuevo is None or not evento.get("time_valid", True) or evento.get("completed"):
            return []
        if str(evento.get("status") or "") not in _ESTADOS_ESPN_PROGRAMADOS:
            return []
        mismos = {
            str(e.get("espn_event_id") or "") or f"{e.get('kickoff')}"
            for e in eventos
            if e.get("local") == evento.get("local") and e.get("visitante") == evento.get("visitante")
        }
        if len(mismos) != 1:
            return []
        match["kickoff"] = nuevo.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        match["kickoff_source"] = "espn-fixture"
        match.setdefault("kickoff_original", "")
        match.setdefault("kickoff_source_original", "sin-hora")
        return [f"hora sin dato -> {match['kickoff']} (ESPN {slug})"]
    return []


def _espn_liga_domestica_del_equipo(slug: str, team_id: str) -> str:
    """Slug ESPN de la liga domestica de un club (defaultLeague de su ficha)."""
    if not team_id:
        return ""
    clave = f"espn:liga-equipo:v1:{team_id}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, 7 * 86400)
    if isinstance(cached, str):
        return cached
    try:
        data = _request_json(f"{ESPN_BASE}/site/v2/sports/soccer/{slug}/teams/{team_id}", timeout=15)
        liga = str((((data or {}).get("team") or {}).get("defaultLeague") or {}).get("slug") or "")
    except Exception as exc:
        print(f"[espn] liga del equipo {team_id}: {exc}")
        return ""
    _cache_set(EXTERNAL_FEEDS_CACHE, clave, liga)
    return liga


def _espn_calendario_todas(team_id: str, kickoff_dt: datetime | None) -> list[dict]:
    """Calendario de un club en TODAS sus competiciones (liga, copas, UEFA)."""
    if not team_id:
        return []
    referencia = kickoff_dt or datetime.now(timezone.utc)
    temporada = referencia.year if referencia.month >= 7 else referencia.year - 1
    clave = f"espn:calendario-todas:v1:{team_id}:{temporada}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, ESPN_TABLA_TTL_SECONDS)
    if cached is not None:
        return list(cached)
    try:
        data = _request_json(
            ESPN_TEAM_SCHEDULE_URL.format(slug="all", team_id=team_id) + f"?season={temporada}", timeout=15
        )
    except Exception as exc:
        print(f"[espn] calendario completo {team_id}: {exc}")
        return list(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or [])
    filas = _espn_filas_de_calendario(data if isinstance(data, dict) else {})
    _cache_set(EXTERNAL_FEEDS_CACHE, clave, filas)
    return filas


def _forma_todas_las_competiciones(fila: dict, slug: str, kickoff_dt: datetime | None) -> dict:
    """Ultimos 5 de un club sumando su copa UEFA y su liga (calendarios de ESPN)."""
    team_id = str(fila.get("espn_team_id") or "")
    nombre = str(fila.get("team") or "")
    if not team_id or not nombre:
        return {}
    filas = list(_espn_calendario_todas(team_id, kickoff_dt))
    if not filas:
        # Respaldo: su copa UEFA y su liga (sin copas nacionales).
        filas = list(_espn_calendario_equipo(slug, team_id))
        domestica = _espn_liga_domestica_del_equipo(slug, team_id)
        if domestica and domestica != slug:
            filas.extend(_espn_calendario_equipo(domestica, team_id))
    vistos, unicas = set(), []
    for f in filas:
        clave = (str(f.get("KickoffUTC") or f.get("Date") or "")[:10], f.get("HomeTeam"), f.get("AwayTeam"))
        if clave in vistos:
            continue
        vistos.add(clave)
        unicas.append(f)
    if kickoff_dt is not None:
        unicas = [f for f in unicas if (_parse_iso_datetime(f.get("KickoffUTC", "")) or kickoff_dt) < kickoff_dt]
    unicas.sort(key=lambda f: str(f.get("KickoffUTC") or f.get("Date") or ""))
    # Los nombres de ESPN son los mismos en las dos competiciones (mismo id).
    return _recent_form_metrics(unicas, nombre, 5) or {}


def _espn_serie_h2h(slug: str, event_id: str) -> list[dict]:
    """Enfrentamientos previos (todas las competiciones) del resumen de ESPN."""
    if not event_id:
        return []
    clave = f"espn:h2h:v1:{slug}:{event_id}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, ESPN_TABLA_TTL_SECONDS)
    if cached is not None:
        return list(cached)
    try:
        data = _request_json(ESPN_SUMMARY_URL.format(slug=slug), params={"event": event_id}, timeout=15)
    except Exception as exc:
        print(f"[espn] h2h {slug} {event_id}: {exc}")
        return list(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or [])
    filas = _espn_filas_de_serie(data if isinstance(data, dict) else {}, event_id)
    _cache_set(EXTERNAL_FEEDS_CACHE, clave, filas)
    return filas


def _espn_filas_de_serie(data: dict, event_id: str = "") -> list[dict]:
    filas = []
    for serie in data.get("seasonseries") or []:
        if not isinstance(serie, dict) or serie.get("type") not in (None, "head-to-head"):
            continue
        for ev in serie.get("events") or []:
            if not isinstance(ev, dict) or str(ev.get("id")) == str(event_id):
                continue
            if not ((ev.get("statusType") or {}).get("completed")):
                continue
            casa = fuera = None
            for c in ev.get("competitors") or []:
                if c.get("homeAway") == "home":
                    casa = c
                elif c.get("homeAway") == "away":
                    fuera = c
            try:
                gl, gv = int(casa.get("score")), int(fuera.get("score"))
            except (TypeError, ValueError, AttributeError):
                continue
            fecha = str(ev.get("date") or "")
            filas.append({
                "Date": fecha[:10],
                "KickoffUTC": fecha,
                "HomeTeam": ((casa.get("team") or {}).get("displayName") or ""),
                "AwayTeam": ((fuera.get("team") or {}).get("displayName") or ""),
                "HomeTeamId": str((casa.get("team") or {}).get("id") or ""),
                "AwayTeamId": str((fuera.get("team") or {}).get("id") or ""),
                "FTHG": gl, "FTAG": gv,
                "FTR": "H" if gl > gv else ("A" if gv > gl else "D"),
                "League": str(ev.get("leagueName") or "Competicion europea"),
                "Source": "espn-seasonseries",
            })
    return filas


def _h2h_uefa_con_espn(match: dict, evento: dict) -> list[str]:
    """H2H de un cruce UEFA con la serie de ESPN (todas las competiciones).

    J19: openfootball solo cubre 2011+ y 11 de 15 cruces salian sin H2H
    (AEK-Real Madrid se vio en 2002, Oporto-Napoles en 2014...).
    """
    filas = _espn_serie_h2h(evento.get("slug", ""), evento.get("espn_event_id", ""))
    if not filas:
        return []
    local, visitante = str(match.get("local") or ""), str(match.get("visitante") or "")
    espn_l, espn_v = str(evento.get("local") or ""), str(evento.get("visitante") or "")
    # Identidad por el nombre ESPN del propio evento: se renombra al del boleto.
    renombre = {espn_l: local, espn_v: visitante}
    propias = []
    for f in filas:
        if {f["HomeTeam"], f["AwayTeam"]} != {espn_l, espn_v}:
            continue
        g = dict(f)
        g["HomeTeam"], g["AwayTeam"] = renombre[f["HomeTeam"]], renombre[f["AwayTeam"]]
        propias.append(g)
    completed = _completed_rows_before_kickoff(propias, _parse_iso_datetime(match.get("kickoff", "")))
    if not completed:
        return []
    nuevo = _head_to_head_metrics(completed, local, visitante, last_n=H2H_LAST_N) or {}
    historia = match.setdefault("history_context", {})
    actual = historia.get("head_to_head") if isinstance(historia.get("head_to_head"), dict) else {}
    if int(nuevo.get("meetings") or 0) <= int((actual or {}).get("meetings") or 0):
        return []
    nuevo["source"] = "espn-seasonseries"
    historia["head_to_head"] = nuevo
    return [f"h2h ESPN: {nuevo.get('meetings')} enfrentamientos"]


UEFA_ENABLED = os.getenv("QUINIAI_UEFA", "1").strip().lower() not in {"0", "false", "no", "off"}
UEFA_MARCADOR_TTL_SECONDS = 20 * 60
UEFA_ALINEACION_VENTANA_H = (3.0, 2.5)  # desde 3 h antes hasta 2,5 h despues


def _uefa_partidos_del_dia(competicion: str, kickoff_dt: datetime) -> list[dict]:
    dia = kickoff_dt.astimezone(timezone.utc).strftime("%Y-%m-%d")
    temporada = _uefa.temporada_uefa(kickoff_dt.year, kickoff_dt.month)
    clave = f"uefa:partidos:v1:{competicion}:{dia}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, UEFA_MARCADOR_TTL_SECONDS)
    if cached is not None:
        return list(cached)
    try:
        data = _request_json(
            _uefa.UEFA_MATCHES_URL,
            params={"competitionId": competicion, "seasonYear": temporada, "fromDate": dia, "toDate": dia,
                    "limit": 60, "offset": 0, "order": "ASC"},
            timeout=15,
        )
    except Exception as exc:
        print(f"[uefa] partidos {competicion} {dia}: {exc}")
        return list(_cache_get(EXTERNAL_FEEDS_CACHE, clave) or [])
    lista = _uefa.partidos(data)
    if lista:
        _cache_set(EXTERNAL_FEEDS_CACHE, clave, lista)
    return lista


def _uefa_alineacion(match_id: str) -> dict:
    clave = f"uefa:alineacion:v1:{match_id}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, 15 * 60)
    if cached is not None:
        return dict(cached)
    try:
        data = _request_json(_uefa.UEFA_LINEUPS_URL.format(match_id=match_id), timeout=15)
    except Exception as exc:
        print(f"[uefa] alineacion {match_id}: {exc}")
        return {}
    once = _uefa.alineacion(data)
    if once:
        _cache_set(EXTERNAL_FEEDS_CACHE, clave, once)
    return once


def _en_ventana_de_alineacion(kickoff_dt: datetime | None, ahora: datetime | None = None) -> bool:
    if kickoff_dt is None:
        return False
    ahora = ahora or datetime.now(timezone.utc)
    horas = (kickoff_dt - ahora).total_seconds() / 3600.0
    return -UEFA_ALINEACION_VENTANA_H[1] <= horas <= UEFA_ALINEACION_VENTANA_H[0]


def _aplicar_fuente_uefa(match: dict, ahora: datetime | None = None) -> list[str]:
    """Datos oficiales de UEFA para un cruce de copa europea de clubes.

    Arbitro designado, jornada oficial, id y pais UEFA de cada club y, cerca
    del inicio, el once oficial. El partido se identifica exigiendo local Y
    visitante el mismo dia en la misma competicion: con eso no hay Lille que
    se convierta en Lillestrom.
    """
    liga = _canonical_league_key(match.get("league") or "")
    competicion = _uefa.COMPETICION_UEFA_POR_LIGA.get(liga)
    kickoff_dt = _parse_iso_datetime(match.get("kickoff", ""))
    if not UEFA_ENABLED or not competicion or kickoff_dt is None or _categoria_del_partido(match) == "female":
        return []
    partido = _uefa.buscar_partido(
        _uefa_partidos_del_dia(competicion, kickoff_dt),
        _nombres_del_lado(match, "local"),
        _nombres_del_lado(match, "visitante"),
    )
    if not partido or not (partido["home"]["men_first_team"] and partido["away"]["men_first_team"]):
        return []
    cambios = []
    estructurado = match.setdefault("structured_context", {})
    estructurado["uefa_match"] = {
        "uefa_match_id": partido["uefa_match_id"],
        "home_uefa_team_id": partido["home"]["uefa_team_id"],
        "away_uefa_team_id": partido["away"]["uefa_team_id"],
        "home_name": partido["home"]["name"],
        "away_name": partido["away"]["name"],
        "home_country": partido["home"]["country"],
        "away_country": partido["away"]["country"],
        "matchday": partido["matchday"],
        "city": partido["city"],
        "source": "uefa",
    }
    arbitro = partido.get("referee") or ""
    if arbitro and not _ce.arbitro_parece_titular(arbitro) and 2 <= len(arbitro.split()) <= 5:
        previo = (estructurado.get("referee_context") or {}).get("assigned_referee", "")
        estructurado["referee_context"] = {
            **(estructurado.get("referee_context") or {}),
            "assigned_referee": arbitro,
            "source": "uefa",
            "status": "designado",
        }
        if previo != arbitro:
            cambios.append(f"arbitro UEFA: {arbitro}")
    jornada = partido.get("matchday")
    competicion_ctx = match.setdefault("competition_context", {})
    bloque = competicion_ctx.get("european_matchday")
    if jornada and isinstance(bloque, dict) and bloque.get("matchday") != jornada:
        cambios.append(f"jornada UEFA {bloque.get('matchday')} -> {jornada}")
        bloque["matchday"] = jornada
        bloque["matchday_source"] = "uefa"
        ev = estructurado.setdefault("event_context", {})
        ev["round"] = str(jornada)
    if partido.get("lineup_status") in _uefa.LINEUP_CONFIRMADA and _en_ventana_de_alineacion(kickoff_dt, ahora):
        once = _uefa_alineacion(partido["uefa_match_id"])
        if once:
            estructurado["lineup_context"] = once
            cambios.append("once oficial UEFA")
    return cambios


def _alineacion_con_espn(match: dict, evento: dict, ahora: datetime | None = None) -> list[str]:
    """Once confirmado del resumen de ESPN (ligas domesticas) cerca del inicio."""
    estructurado = match.setdefault("structured_context", {})
    if (estructurado.get("lineup_context") or {}).get("status") == "confirmed":
        return []
    if _categoria_del_partido(match) == "female":
        return []
    if not _en_ventana_de_alineacion(_parse_iso_datetime(match.get("kickoff", "")), ahora):
        return []
    slug, event_id = evento.get("slug", ""), evento.get("espn_event_id", "")
    if not slug or not event_id:
        return []
    try:
        data = _request_json(ESPN_SUMMARY_URL.format(slug=slug), params={"event": event_id}, timeout=15)
    except Exception as exc:
        print(f"[espn] alineacion {slug} {event_id}: {exc}")
        return []
    once = _espn_alineacion_de_resumen(data if isinstance(data, dict) else {})
    if not once:
        return []
    estructurado["lineup_context"] = once
    return ["once confirmado ESPN"]


def _fase_liga_uefa_con_espn(match: dict, slug: str, ahora: datetime | None = None) -> list[str]:
    """Clasificacion, jornada y forma de un cruce de fase liga UEFA con ESPN.

    J19: TheSportsDB contaba las previas ("jornada 12 de Champions", "Bodo/Glimt
    5 jornadas disputadas") y no habia ni tabla ni racha para 11 de 15 cruces.
    """
    tabla = _espn_clasificacion(slug)
    if not tabla:
        return []
    liga = _canonical_league_key(match.get("league") or "")
    ids = (match.get("structured_context") or {}).get("espn_team_ids") or {}
    por_id = {str(f.get("espn_team_id")): f for f in tabla.values() if isinstance(f, dict) and f.get("espn_team_id")}
    # Identidad por id ESPN del propio evento; el nombre solo si no hay id.
    fila_l = por_id.get(str(ids.get("home") or "")) or _espn_fila_de(tabla, _nombres_del_lado(match, "local"), _similitud_espn) or {}
    fila_v = por_id.get(str(ids.get("away") or "")) or _espn_fila_de(tabla, _nombres_del_lado(match, "visitante"), _similitud_espn) or {}
    kickoff_dt = _parse_iso_datetime(match.get("kickoff", ""))
    ya_empezado = bool(kickoff_dt and (ahora or datetime.now(timezone.utc)) >= kickoff_dt)
    bloque = _ce.fase_liga_desde_tabla(tabla, fila_l, fila_v, liga, ya_empezado=ya_empezado)
    if not bloque:
        return []
    cambios = [f"fase liga: jornada {bloque['matchday']} ({bloque['matchdays_played']} disputadas)"]
    competicion = match.setdefault("competition_context", {})
    competicion["european_matchday"] = bloque
    ev = match.setdefault("structured_context", {}).setdefault("event_context", {})
    if str(ev.get("round") or "") != str(bloque["matchday"]):
        ev["round_provider"] = ev.get("round", "")
        ev["round"] = str(bloque["matchday"])
        cambios.append(f"jornada {ev['round_provider'] or '-'} -> {bloque['matchday']}")
    historia = match.setdefault("history_context", {})
    for lado, clave, fila in (("local", "home", fila_l), ("visitante", "away", fila_v)):
        if not fila:
            continue
        bloque_lado = historia.setdefault(clave, {}) if isinstance(historia, dict) else {}
        if not isinstance(bloque_lado, dict):
            continue
        nueva = dict(fila)
        nueva["espn_team"] = fila.get("team")
        nueva["team"] = bloque_lado.get("resolved_name") or fila.get("team")
        nueva["league_key"] = liga
        nueva["scope"] = "uefa_league_phase"
        bloque_lado["table"] = nueva
        try:
            forma = _forma_todas_las_competiciones({**fila, "team": fila.get("team")}, slug, kickoff_dt)
        except Exception as exc:
            forma = {}
            print(f"[espn] forma {fila.get('team')}: {exc}")
        if int((forma or {}).get("matches") or 0) >= 3:
            bloque_lado["recent_all"] = forma
            bloque_lado["streak"] = {**(bloque_lado.get("streak") or {}), "sequence": forma.get("form", "")}
            bloque_lado["form_source"] = "espn-schedule-all"
            cambios.append(f"forma {clave}: {forma.get('form', '')} ({forma.get('points')} pts)")
    # La calidad se calculo con la tabla propia, que cuenta las previas (80
    # equipos en la Champions) y busca por el nombre de otra fuente: salia
    # "muestra de tabla incompleta" con los dos puestos delante (J13, J19, J24).
    calidad = _table_quality_snapshot(tabla, str(fila_l.get("team") or ""), str(fila_v.get("team") or ""), liga)
    calidad["source"] = "espn-standings"
    calidad["scope"] = "uefa_league_phase"
    historia["table_quality"] = calidad
    try:
        cambios.extend(_recalcular_regimen_con_espn(match, tabla, liga, siempre=True))
    except Exception as exc:
        print(f"[espn] regimen {match.get('local','')} - {match.get('visitante','')}: {exc}")
    fase = competicion.get("season_context_phase") if isinstance(competicion.get("season_context_phase"), dict) else {}
    competicion["season_context_phase"] = {
        **fase,
        "played": bloque["matchdays_played"],
        "total_rounds": _ce.jornadas_fase_liga(liga),
        "progress": round(bloque["matchdays_played"] / _ce.jornadas_fase_liga(liga), 3),
        "source": "espn-standings",
    }
    return cambios


def _nombres_de_jugadores(nodo: object, dentro: bool = False, prof: int = 0) -> set[str]:
    """Nombres de jugadores de ambos equipos guardados en el partido (plantillas,
    alineaciones, bajas, jugadores clave) para que nunca pasen por arbitro."""
    nombres: set[str] = set()
    if prof > 8:
        return nombres
    if isinstance(nodo, dict):
        if dentro:
            for k in ("name", "player", "strPlayer", "displayName", "fullName", "nombre"):
                v = nodo.get(k)
                if isinstance(v, str) and v.strip():
                    nombres.add(v.strip())
        for k, v in nodo.items():
            if "referee" in str(k).lower():
                continue
            clave = str(k).lower()
            marca = dentro or any(t in clave for t in ("player", "squad", "lineup", "roster", "injur", "absen", "baja", "jugador", "plantilla", "alineac"))
            nombres |= _nombres_de_jugadores(v, marca, prof + 1)
    elif isinstance(nodo, list):
        for v in nodo:
            if dentro and isinstance(v, str) and 0 < len(v) < 45:
                nombres.add(v.strip())
            else:
                nombres |= _nombres_de_jugadores(v, dentro, prof + 1)
    return nombres


_CUBOS_DE_TRANSICION = ("signings", "transfer_reports", "departures", "departure_reports", "coach_changes",
                        "availability", "preseason", "promotion_history", "squad_news", "morale", "all_evidence")


def _reverificar_bajas(match: dict) -> int:
    """Lo ya guardado: una baja sin verificar se verifica si la plantilla (ahora
    completa, de ESPN) confirma que el jugador es de ese equipo; si es de OTRO
    equipo se quita."""
    estructurado = match.get("structured_context") if isinstance(match.get("structured_context"), dict) else {}
    bajas = estructurado.get("injury_context") if isinstance(estructurado.get("injury_context"), dict) else {}
    total = 0
    for clave, lado in (("home_team", "local"), ("away_team", "visitante")):
        bloque = bajas.get(clave)
        equipo = str(match.get(lado) or "")
        if not isinstance(bloque, dict) or not isinstance(bloque.get("items"), list) or not equipo:
            continue
        _registrar_plantilla(equipo)
        buenos = []
        for item in bloque["items"]:
            if not isinstance(item, dict):
                continue
            nombre = item.get("player_name") or item.get("player")
            if nombre and _es_jugador_de_otro_equipo(nombre, equipo):
                continue
            if nombre and not item.get("verificado") and _jugador_confirmado_del_equipo(nombre, equipo):
                item["verificado"] = True
                item["verified_by"] = "espn-roster"
                total += 1
            buenos.append(item)
        bloque["items"] = buenos
    return total


def _quitar_noticias_de_otro_club(match: dict) -> int:
    """Sobre lo ya guardado: fuera titulares de otro club y cronicas como mercado."""
    transicion = ((match.get("competition_context") or {}).get("season_transition") or {})
    total = 0
    for side, lado_nombre in (("home", "local"), ("away", "visitante")):
        lado = transicion.get(side)
        equipo = _nombre_para_el_proveedor(match, lado_nombre) or str(match.get(lado_nombre) or "")
        if not isinstance(lado, dict) or not equipo:
            continue
        cambiado = False
        for cubo in _CUBOS_DE_TRANSICION:
            items = lado.get(cubo)
            if not isinstance(items, list):
                continue
            buenos = []
            for item in items:
                titulo = str((item or {}).get("title") or "") if isinstance(item, dict) else ""
                mercado = cubo in ("signings", "transfer_reports", "departures", "departure_reports") or (
                    isinstance(item, dict) and item.get("category") in ("signing", "departure")
                )
                if titulo and (_otro_club_es_el_sujeto(titulo, equipo) or (mercado and _es_cronica_de_partido(titulo))):
                    continue
                buenos.append(item)
            if len(buenos) != len(items):
                if cubo != "all_evidence":
                    total += len(items) - len(buenos)
                lado[cubo] = buenos
                cambiado = True
        if cambiado:
            if isinstance(lado.get("all_evidence"), list):
                lado["evidence_count"] = len(lado["all_evidence"])
            if "summary" in lado:
                _rehacer_resumen_de_transicion(lado)
    if total:
        try:
            _rehacer_briefing_de_plantillas(match)
        except Exception as exc:
            print(f"[plantillas] briefing {match.get('local','')}: {exc}")
    return total


def _fatiga_sin_viaje(match: dict) -> None:
    """Quita del indice de fatiga del visitante los kilometros que se han retirado."""
    calendario = (match.get("schedule_context") or {}).get("away")
    analitica = match.get("analytics_context")
    if not isinstance(calendario, dict) or not isinstance(analitica, dict):
        return
    if not analitica.get("away_fatigue_index"):
        return
    indice = _fatigue_index(
        _safe_int(calendario.get("days_since_last_match"), None),
        _safe_int(calendario.get("matches_last_14_days"), 0) or 0,
        None,
    )
    analitica["away_fatigue_index"] = indice
    if "fatigue_index" in calendario:
        calendario["fatigue_index"] = indice
    senales = match.get("match_signals")
    if isinstance(senales, dict) and "away_fatigue_index" in senales:
        senales["away_fatigue_index"] = indice.get("score")
        senales["travel_burden_away"] = "unknown"


def _sanear_partido(match: dict) -> list[str]:
    """Ultimas barreras de calidad (arbitro, viaje y meteo) sobre lo ya guardado."""
    cambios: list[str] = []
    if not isinstance(match, dict):
        return cambios
    verificadas = _reverificar_bajas(match)
    if verificadas:
        cambios.append(f"{verificadas} bajas verificadas con la plantilla")
    quitadas = _quitar_noticias_de_otro_club(match)
    if quitadas:
        cambios.append(f"{quitadas} noticias de otro club o cronicas fuera de plantillas")
    jugadores = _nombres_de_jugadores(match)
    for contenedor in (match.get("structured_context"), match):
        if isinstance(contenedor, dict) and _ce.sanear_arbitro(contenedor.get("referee_context"), jugadores):
            cambios.append("arbitro de prensa retirado (sin fuente estructurada)")
    liga = _canonical_league_key(match.get("league") or "")
    viaje = match.get("travel_context")
    if _ce.es_copa_uefa(liga) and isinstance(viaje, dict) and viaje.get("distance_km") is not None:
        motivo = _ce.viaje_inverosimil_uefa(viaje.get("distance_km"), viaje.get("home_country"), viaje.get("away_country"))
        if motivo:
            viaje["distance_rejected_km"] = viaje.get("distance_km")
            viaje["distance_km"] = None
            viaje["distance_bucket"] = "unknown"
            viaje["distance_rejected_reason"] = motivo
            if match.get("travel_km") is not None:
                match["travel_km"] = None
            _fatiga_sin_viaje(match)
            cambios.append(f"viaje retirado: {motivo}")
    meteo = match.get("weather_context")
    kickoff_dt = _parse_iso_datetime(match.get("kickoff", ""))
    pais = (viaje or {}).get("home_country") if isinstance(viaje, dict) else ""
    if _ce.es_copa_uefa(liga) or liga in _LIGAS_PROFESIONALES_ES:
        motivo = _ce.meteo_inverosimil(meteo, pais or ("ES" if liga in _LIGAS_PROFESIONALES_ES else ""), kickoff_dt.month if kickoff_dt else None)
        if motivo:
            match["weather_context"] = {"rejected_reason": motivo}
            match.setdefault("match_signals", {}).pop("weather_risk", None)
            cambios.append(f"meteo retirada: {motivo}")
    return cambios


def _corregir_competicion_femenina(match: dict) -> str:
    """Pone la Champions femenina en un cruce que iba con la etiqueta de Liga F.

    J22 (18-19/11/2026): los ocho cruces de Champions femenina (Real Madrid -
    Inter, Barcelona - Servette, Chelsea - PSG...) llegaron como Liga F, con el
    Madrid 4o y el Barcelona 1o de la liga. Todo cruce femenino sin liga caia
    ahi porque se suponia que en la quiniela no entraba otra competicion.

    Manda el calendario de ESPN. Si el cruce no aparece, vale la tabla: los dos
    equipos en la fase liga y no los dos en la Liga F.
    """
    if not ESPN_ENABLED or _categoria_del_partido(match) != "female" or _es_partido_de_selecciones(match):
        return ""
    liga = _canonical_league_key(match.get("league") or "")
    if liga and liga != "league_unresolved" and not liga.startswith("sportsdb_"):
        return ""
    kickoff = _parse_iso_datetime(match.get("kickoff", ""))
    if kickoff is None:
        return ""
    # Solo los nombres del boleto: el resuelto puede ser ya el de otro club.
    nombres = {}
    for lado in ("local", "visitante"):
        base = [_nombre_para_el_proveedor(match, lado), match.get(f"{lado}_lae"), match.get(lado)]
        nombres[lado] = _nombres_del_lado({lado: next((b for b in base if b), "")}, lado)
        for extra in base:
            for n in (str(extra or "").strip(), _sin_marca_femenina(str(extra or ""))):
                if n and n not in nombres[lado]:
                    nombres[lado].append(n)
    es_champions = False
    for dia in _espn_fechas(kickoff):
        eventos = _espn_eventos_del_dia(ESPN_SLUG_CHAMPIONS_F, dia)
        if any(
            _espn_elegir_partido(eventos, l, v, kickoff, _similitud_espn)
            for l in nombres["local"]
            for v in nombres["visitante"]
        ):
            es_champions = True
            break
    if not es_champions:
        def _los_dos(slug: str) -> bool:
            tabla = _espn_clasificacion(slug)
            return all(_espn_fila_de(tabla, nombres[lado], _similitud_espn) for lado in ("local", "visitante"))

        es_champions = _los_dos(ESPN_SLUG_CHAMPIONS_F) and not _los_dos(ESPN_SLUG_LIGA_F)
    if not es_champions:
        return ""
    match["league_feed_original"] = match.get("league", "")
    match["league"] = "soccer_uefa_womens_champions_league"
    match["league_name"] = _league_display_name(match["league"])
    match["league_id"] = ""
    match["league_source"] = "espn-fixture"
    match["dynamic_league"] = False
    historia = match.get("history_context")
    if isinstance(historia, dict):
        historia["league"] = match["league_name"]
        # Los puestos que hubiera eran los de la Liga F.
        for clave in ("home", "away"):
            if isinstance(historia.get(clave), dict):
                historia[clave]["table"] = {}
    competicion = match.get("competition_context")
    if isinstance(competicion, dict):
        # Y tambien los objetivos ("defiende el titulo").
        for clave in ("home_objective", "away_objective"):
            competicion[clave] = {}
        for clave in ("home_relegation", "away_relegation"):
            competicion[clave] = {"available": False, "reason": "competicion europea"}
        competicion["direct_rivalry"] = {"is_direct_rivalry": False, "direct_rivalry_index": 0}
        competicion["table_reliability"] = {}
    return "competicion: Champions femenina, no Liga F"


PRIMERA_RFEF_TTL_SECONDS = 6 * 3600
# Si la Wikipedia no responde, vale la copia de hasta una semana.
PRIMERA_RFEF_TTL_MAXIMA = 7 * 86400


def _primera_rfef_grupos(ahora: datetime) -> dict:
    dia = ahora.date()
    clave = f"primera-rfef:v1:{_rfef.titulo(dia)}"
    cached = _cache_get(EXTERNAL_FEEDS_CACHE, clave, PRIMERA_RFEF_TTL_SECONDS)
    if cached is not None:
        return dict(cached)
    try:
        data = _request_json(_rfef.API_URL, params=_rfef.parametros(dia), timeout=20)
        grupos, descartes = _rfef.grupos(_rfef.texto_de_respuesta(data), dia)
    except Exception as exc:
        print(f"[primera-rfef] {exc}")
        grupos, descartes = {}, []
    for motivo in descartes:
        print(f"[primera-rfef] tabla descartada, {motivo}")
    vieja = dict(_cache_get(EXTERNAL_FEEDS_CACHE, clave, PRIMERA_RFEF_TTL_MAXIMA) or {})
    # Un grupo que hoy no cuadra (a medio editar) no borra el bueno de ayer.
    grupos = {**vieja, **grupos}
    if grupos:
        _cache_set(EXTERNAL_FEEDS_CACHE, clave, grupos)
    return grupos


# Como los abrevia Loterias. "R.UNION" se parecia mas a Unionistas.
_ALIAS_PRIMERA_RFEF = {
    "r ferrol": "Racing Ferrol",
    "racing de ferrol": "Racing Ferrol",
    "r union": "Real Unión",
    "at madrileno": "Atlético Madrileño",
    "ath bilbao b": "Bilbao Athletic",
}


def _fila_primera_rfef(grupos: dict, profesionales: dict, match: dict, lado: str) -> dict:
    """La fila del equipo del boleto en Primera RFEF, o {}.

    "RAYO" se parece al Rayo Majadahonda y "ATH.CLUB" al Bilbao Athletic: solo
    vale si no encaja igual o mejor con un equipo de Primera o Segunda.
    """
    # El nombre resuelto no: puede ser el de otro club (el Sant Andreu salia 12o
    # de LaLiga).
    crudos = [match.get(f"{lado}_lae"), match.get(lado)]
    nombres = [n for n in dict.fromkeys(str(x or "").strip() for x in crudos) if n]
    nombres += [c for c in (_canonical_team_name(n) for n in nombres) if c and c not in nombres]
    if not nombres:
        return {}
    for n in list(nombres):
        alias = _ALIAS_PRIMERA_RFEF.get(_normalize_team_name(n), "")
        if alias and alias not in nombres:
            nombres.append(alias)

    def _parecido(*candidatos: str) -> float:
        return max((_similitud_espn(n, c) for n in nombres for c in candidatos if c), default=0.0)

    notas = sorted(
        ((_parecido(f["team"], f.get("full_name", "")), f) for filas in grupos.values() for f in filas.values()),
        key=lambda par: -par[0],
    )
    if len(notas) < 2 or notas[0][0] < 0.85 or notas[0][0] - notas[1][0] < 0.05:
        return {}
    if max((_parecido(n) for n in profesionales), default=0.0) >= notas[0][0]:
        return {}
    return dict(notas[0][1])


def _aplicar_primera_rfef(match: dict, ahora: datetime | None = None) -> list[str]:
    """Clasificacion de los equipos de Primera RFEF.

    - Los dos del mismo grupo: es un partido de esa liga (parones de
      selecciones) y lleva su tabla como cualquier otra.
    - Uno solo, contra uno de Primera o Segunda: es la Copa. Los puestos son de
      ligas distintas y no se comparan; van escritos con su categoria.
    """
    if not isinstance(match, dict) or not ESPN_ENABLED:
        return []
    ahora = ahora or datetime.now(timezone.utc)
    kickoff = _parse_iso_datetime(match.get("kickoff", ""))
    if kickoff is None or not (ahora - timedelta(hours=3) <= kickoff <= ahora + timedelta(days=12)):
        return []
    if _categoria_del_partido(match) == "female" or _es_partido_de_selecciones(match):
        return []
    liga = _canonical_league_key(match.get("league") or "")
    if liga and liga not in {
        "league_unresolved", _rfef.LIGA, "soccer_spain_copa_del_rey",
        "soccer_spain_la_liga", "soccer_spain_segunda_division",
    } and not liga.startswith("sportsdb_"):
        return []
    primera, segunda = _espn_clasificacion("esp.1"), _espn_clasificacion("esp.2")
    if not primera or not segunda:
        return []  # sin ellas no se puede descartar que sea un equipo de Primera
    if liga in {"soccer_spain_la_liga", "soccer_spain_segunda_division"} and all(
        _espn_fila_de({**primera, **segunda}, _nombres_del_lado({lado: match.get(lado)}, lado), _similitud_espn)
        for lado in ("local", "visitante")
    ):
        return []
    grupos = _primera_rfef_grupos(ahora)
    if not grupos:
        return []
    profesionales = {**primera, **segunda}
    filas = {
        clave: _fila_primera_rfef(grupos, profesionales, match, lado)
        for lado, clave in (("local", "home"), ("visitante", "away"))
    }
    if filas["home"] and filas["away"] and filas["home"]["group"] == filas["away"]["group"]:
        return _partido_de_primera_rfef(match, grupos[filas["home"]["group"]], filas)
    if bool(filas["home"]) != bool(filas["away"]):
        return _copa_con_primera_rfef(match, filas, primera, segunda)
    return []


def _partido_de_primera_rfef(match: dict, tabla: dict, filas: dict) -> list[str]:
    match["league"] = _rfef.LIGA
    match["league_name"] = _rfef.NOMBRE
    match["league_source"] = _rfef.FUENTE
    match["dynamic_league"] = False
    historia = match.setdefault("history_context", {})
    historia["league"] = _rfef.NOMBRE
    historia["gender"] = historia.get("gender") or "male"
    for lado, clave in (("local", "home"), ("visitante", "away")):
        bloque = historia.get(clave) if isinstance(historia.get(clave), dict) else {}
        fila = filas[clave]
        bloque["table"] = {
            **fila,
            "team": match.get(lado) or fila["team"],
            "position_label": f"{_rfef.NOMBRE}, {fila['position']}º grupo {fila['group']}",
        }
        bloque["league_key"] = _rfef.LIGA
        historia[clave] = bloque
    calidad = _table_quality_snapshot(tabla, filas["home"]["team"], filas["away"]["team"], _rfef.LIGA)
    calidad.update({"source": _rfef.FUENTE, "group": filas["home"]["group"]})
    historia["table_quality"] = calidad
    historia["table_freshness"] = {
        "source": _rfef.FUENTE,
        "checked_at": _now_iso(),
        "updated": filas["home"].get("updated", ""),
        "league_median_played": _espn_mediana_jugados(tabla),
        "refreshed": [],
        "stale_sides": [],
    }
    regimen = _recalcular_regimen_con_espn(
        match,
        tabla,
        _rfef.LIGA,
        {"home": filas["home"]["team"], "away": filas["away"]["team"]},
        siempre=True,
        fuente=_rfef.FUENTE,
    )
    if match.get("focus_ai_briefing"):
        match["focus_ai_briefing"] = _focus_match_ai_briefing(match)
    return [
        f"tabla de Primera RFEF, grupo {filas['home']['group']}: "
        f"{filas['home']['position']}o - {filas['away']['position']}o"
    ] + regimen


def _copa_con_primera_rfef(match: dict, filas: dict, primera: dict, segunda: dict) -> list[str]:
    clave_rfef = "home" if filas["home"] else "away"
    clave_otro = "away" if clave_rfef == "home" else "home"
    lado_rfef, lado_otro = (
        ("local", "visitante") if clave_rfef == "home" else ("visitante", "local")
    )
    fila = filas[clave_rfef]
    fila_otro, division = {}, ""
    for tabla, nombre in ((primera, "Primera División"), (segunda, "Segunda División")):
        fila_otro = _espn_fila_de(tabla, _nombres_del_lado({lado_otro: match.get(lado_otro)}, lado_otro), _similitud_espn)
        if fila_otro:
            division = nombre
            break
    if not fila_otro:
        return []
    anterior = match.get("league", "")
    match["league_feed_original"] = anterior
    match["league"] = "soccer_spain_copa_del_rey"
    match["league_name"] = "Copa del Rey"
    match["league_id"] = ""
    match["league_source"] = "equipos-de-categorias-distintas"
    match["dynamic_league"] = False
    texto = (
        f"Copa del Rey, eliminatoria entre categorias distintas: {match.get(lado_rfef) or fila['team']} es "
        f"{fila['position']}º del grupo {fila['group']} de Primera RFEF ({fila['points']} pts en {fila['played']} "
        f"partidos) y {match.get(lado_otro) or fila_otro['team']} es {fila_otro['position']}º de {division} "
        f"({fila_otro['points']} pts en {fila_otro['played']}). Los puestos no se comparan entre si"
    )
    historia = match.setdefault("history_context", {})
    historia["league"] = "Copa del Rey"
    historia["gender"] = historia.get("gender") or "male"
    bloque = historia.get(clave_rfef) if isinstance(historia.get(clave_rfef), dict) else {}
    if (bloque.get("table") or {}).get("position") or _canonical_league_key(bloque.get("league_key")) in {
        "soccer_spain_la_liga", "soccer_spain_segunda_division",
    }:
        # Era la ficha de otro club de LaLiga que se le parecia por el nombre.
        bloque = {"resolved_name": match.get(lado_rfef) or fila["team"]}
    # Aparte y no en "table": ahi se leeria como un puesto de la misma tabla.
    bloque["table"] = {}
    bloque["own_league_table"] = fila
    historia[clave_rfef] = bloque
    historia["table_caveat"] = texto
    historia["table_quality"] = {
        "valid": False,
        "reason": "eliminatoria de Copa: cada equipo es de una liga distinta",
        "sample_regime": "normal",
        "positions_usable": False,
        "objectives_usable": False,
    }
    competicion = match.setdefault("competition_context", {})
    for clave in ("home_objective", "away_objective"):
        competicion[clave] = {}
    for clave in ("home_relegation", "away_relegation"):
        competicion[clave] = {"available": False, "reason": "eliminatoria de Copa"}
    competicion["direct_rivalry"] = {"is_direct_rivalry": False, "direct_rivalry_index": 0}
    competicion["competitive_stakes_label"] = texto
    if isinstance(competicion.get("season_preview"), dict):
        competicion["season_preview"]["active"] = False
    senales = match.setdefault("match_signals", {})
    analitica = match.setdefault("analytics_context", {})
    for clave in (
        "home_must_win_index", "away_must_win_index", "home_must_not_lose_index",
        "away_must_not_lose_index", "direct_rivalry_index",
    ):
        senales[clave] = analitica[clave] = 0
    senales["competitive_stakes_label"] = texto
    if match.get("focus_ai_briefing"):
        match["focus_ai_briefing"] = _focus_match_ai_briefing(match)
    return [f"Copa del Rey (antes {anterior or '-'}): {fila['team']}, {fila['position']}o de Primera RFEF"]


def _aplicar_fuentes_espn(match: dict, ahora: datetime | None = None) -> list[str]:
    """Contrasta un partido que aun no se ha jugado con el calendario y la tabla de ESPN."""
    if not isinstance(match, dict):
        return []
    ahora = ahora or datetime.now(timezone.utc)
    kickoff_dt = _parse_iso_datetime(match.get("kickoff", ""))
    if kickoff_dt is None or kickoff_dt > ahora + timedelta(days=12):
        return []
    # Normal: solo futuros (o recien empezados). Si la hora del boleto se
    # calculo mal y ya "paso" (Burgos-Granada J12 en el 05/10 en vez del
    # 12/10), aun asi se busca el cruce real en ESPN hasta 7 dias atras.
    hora_pasada = kickoff_dt < ahora - timedelta(hours=3)
    if hora_pasada and kickoff_dt < ahora - timedelta(days=7):
        return []
    liga = _canonical_league_key(match.get("league") or "")
    selecciones = _es_partido_de_selecciones(match)
    femenino = _categoria_del_partido(match) == "female"
    cambios: list[str] = []
    if femenino and not selecciones:
        try:
            corregida = _corregir_competicion_femenina(match)
        except Exception as exc:  # contraste: nunca tumba el partido
            corregida = ""
            print(f"[espn] competicion {match.get('local','')} - {match.get('visitante','')}: {exc}")
        if corregida:
            cambios.append(corregida)
            liga = _canonical_league_key(match.get("league") or "")
    slugs = _espn_slugs_para_partido(
        liga, femenino=femenino, selecciones=selecciones, mes=kickoff_dt.month
    )
    if not slugs:
        return []
    evento = {}
    for slug in slugs:
        local = _nombres_del_lado(match, "local")
        visitante = _nombres_del_lado(match, "visitante")
        # 1) Ventana estrecha (+/-1 dia, 36 h) alrededor de la hora conocida.
        eventos = []
        for dia in _espn_fechas(kickoff_dt):
            eventos.extend(_espn_eventos_del_dia(slug, dia))
        for nombre_l in local:
            for nombre_v in visitante:
                if not hora_pasada:
                    evento = _espn_elegir_partido(
                        eventos, nombre_l, nombre_v, kickoff_dt, _similitud_espn
                    )
                    if evento:
                        break
            if evento:
                break
        # 2) Si no hay cruce cerca (hora del boleto mal calculada: LUN -> lunes
        # anterior), mirar +/-7 dias con margen de 8 dias. Solo vale un cruce
        # inequivoco y programado; _corregir_kickoff_con_espn ya exige eso.
        if not evento:
            base = kickoff_dt.astimezone(timezone.utc).date()
            eventos = []
            for delta in range(-7, 8):
                dia = (base + timedelta(days=delta)).strftime("%Y%m%d")
                eventos.extend(_espn_eventos_del_dia(slug, dia))
            for nombre_l in local:
                for nombre_v in visitante:
                    evento = _espn_elegir_partido(
                        eventos,
                        nombre_l,
                        nombre_v,
                        kickoff_dt,
                        _similitud_espn,
                        margen_horas=8 * 24,
                    )
                    if evento:
                        break
                if evento:
                    break
        if evento:
            evento["slug"] = slug
            break
    if evento:
        try:
            hora_corregida = _corregir_kickoff_con_espn(match, evento, eventos)
        except Exception as exc:  # contraste: nunca tumba el partido
            hora_corregida = []
            print(f"[espn] hora {match.get('local','')} - {match.get('visitante','')}: {exc}")
        cambios.extend(hora_corregida)
        cambios.extend(_aplicar_evento_espn(match, evento, selecciones, hora_corregida=bool(hora_corregida)))
        if evento.get("local_id") and evento.get("visitante_id"):
            match.setdefault("structured_context", {})["espn_team_ids"] = {
                "home": evento.get("local_id"), "away": evento.get("visitante_id"),
                "event": evento.get("espn_event_id", ""),
            }
        if selecciones:
            cambios.extend(_forma_de_selecciones_con_espn(match, evento))
        try:
            cambios.extend(_descanso_con_espn(match, evento))
        except Exception as exc:  # contraste: nunca tumba el partido
            print(f"[espn] descanso {match.get('local','')} - {match.get('visitante','')}: {exc}")
    elif selecciones:
        meteo = match.get("weather_context")
        if isinstance(meteo, dict) and meteo and not meteo.get("location_basis"):
            # Sin partido confirmado, la meteo es la de la capital del local.
            meteo["location_basis"] = "capital_aproximada"
            meteo["approximate"] = True
    if not selecciones and slugs[0] in SLUGS_FASE_LIGA_UEFA:
        try:
            cambios.extend(_fase_liga_uefa_con_espn(match, slugs[0], ahora))
        except Exception as exc:  # contraste: nunca tumba el partido
            print(f"[espn] fase liga {match.get('local','')} - {match.get('visitante','')}: {exc}")
    if not selecciones and slugs[0] in SLUGS_FASE_LIGA_UEFA:
        try:
            cambios.extend(_aplicar_fuente_uefa(match, ahora))
        except Exception as exc:  # fuente oficial de contraste: nunca tumba el partido
            print(f"[uefa] {match.get('local','')} - {match.get('visitante','')}: {exc}")
    if evento and not selecciones:
        try:
            cambios.extend(_alineacion_con_espn(match, {**evento, "slug": evento.get("slug") or slugs[0]}, ahora))
        except Exception as exc:
            print(f"[espn] alineacion {match.get('local','')} - {match.get('visitante','')}: {exc}")
    if evento and not selecciones and slugs[0] in SLUGS_FASE_LIGA_UEFA:
        try:
            cambios.extend(_h2h_uefa_con_espn(match, {**evento, "slug": evento.get("slug") or slugs[0]}))
        except Exception as exc:  # contraste: nunca tumba el partido
            print(f"[espn] h2h {match.get('local','')} - {match.get('visitante','')}: {exc}")
    if not selecciones and slugs[0] in SLUGS_CON_CLASIFICACION:
        try:
            cambios.extend(_refrescar_tabla_con_espn(match, slugs[0]))
        except Exception as exc:  # la tabla de contraste no puede dejar el resto a medias
            print(f"[espn] tabla {match.get('local','')} - {match.get('visitante','')}: {exc}")
        try:
            cambios.extend(_rellenar_proximos_con_espn(match, slugs[0]))
        except Exception as exc:  # el calendario de contraste tampoco
            print(f"[espn] proximos {match.get('local','')} - {match.get('visitante','')}: {exc}")
    if any(str(c).startswith("regimen de tabla") for c in cambios) and match.get("focus_ai_briefing"):
        # El briefing se redacto antes de tener esta tabla: decia "sin
        # clasificacion util" y "sin datos de forma reciente" con ambas puestas.
        try:
            match["focus_ai_briefing"] = _focus_match_ai_briefing(match)
        except Exception as exc:  # contraste: nunca tumba el partido
            print(f"[espn] briefing {match.get('local','')} - {match.get('visitante','')}: {exc}")
    if cambios:
        match["espn_checked"] = {"at": _now_iso(), "changes": cambios}
    return cambios


def _limpiar_noticias_de_otra_categoria(match: dict) -> int:
    """Aplica a un partido ya guardado el filtro de categoria de hoy.

    Un cruce sin cuotas -en la jornada 9, los cuatro de Liga F- no vuelve a
    pasar por el enriquecimiento pesado: se sirve tal como quedo guardado. Por
    eso al VALENCIA (F) le seguian llegando cuatro titulares sobre la
    destitucion de Corberan, entrenador del masculino: se eligieron antes de
    que existiera el filtro y nadie los volvia a mirar. Se retiran; no se
    inventa nada en su lugar.

    Los bloques no tienen todos la misma forma: unos se guardan como
    {"items": [...]} y el general, como lista suelta con sus senales al lado.
    """
    retirados = 0
    for lado, side in (("local", "home"), ("visitante", "away")):
        equipo = _nombre_para_el_proveedor(match, lado) or str(match.get(lado, "")).strip()
        if not equipo:
            continue
        contexto = match.get(f"{side}_team_context") or {}
        for bloque in BLOQUES_DE_NOTICIAS_DEL_EQUIPO:
            criterio = (
                _es_de_su_categoria
                if bloque in BLOQUES_SIN_FILTRO_DE_RELEVANCIA
                else _titular_habla_del_equipo
            )
            dato = contexto.get(bloque)
            if isinstance(dato, list):
                buenos = _titulares_del_equipo(dato, equipo, criterio)
                quitados = len(dato) - len(buenos)
                if quitados:
                    contexto[bloque] = buenos
                    if isinstance(contexto.get("signals"), dict):
                        contexto["signals"] = _summarize_news_signals(buenos)
            elif isinstance(dato, dict):
                quitados = _filtrar_titulares(dato, equipo, criterio)
                if quitados and "signals" in dato:
                    dato["signals"] = _summarize_news_signals(dato.get("items") or [])
            else:
                continue
            retirados += quitados
        transicion = ((match.get("competition_context") or {}).get("season_transition") or {})
        lado_transicion = transicion.get(side)
        if isinstance(lado_transicion, dict):
            # Aqui el criterio es el de la auditoria, ni mas ni menos estricto:
            # lo que ella rechaza tiene que salir antes, o el snapshot se queda
            # otra vez sin publicar por algo que ya sabemos que sobra.
            quitados = _filtrar_titulares(
                lado_transicion, equipo, criterio=_evidencia_de_transicion_vale
            )
            if quitados:
                retirados += quitados
                if isinstance(lado_transicion.get("all_evidence"), list):
                    lado_transicion["evidence_count"] = len(lado_transicion["all_evidence"])
    if retirados:
        _rehacer_briefing_de_plantillas(match)
    return retirados


def _rehacer_briefing_de_plantillas(match: dict) -> None:
    """El briefing es una copia ya redactada: hay que rehacerla o no cambia nada.

    Limpiar el contexto no bastaba. El backend imprime este bloque -"entrenador
    [publicado, no confirmado]: ..."-, asi que el titular retirado seguia
    apareciendo en el informe con el contexto ya limpio detras.
    """
    briefing = match.get("focus_ai_briefing")
    if not isinstance(briefing, dict) or not briefing:
        return
    transicion = ((match.get("competition_context") or {}).get("season_transition") or {})
    if not transicion:
        return
    briefing["plantillas_y_transicion_de_temporada"] = {
        "local": _transition_briefing_side(transicion.get("home") or {}),
        "visitante": _transition_briefing_side(transicion.get("away") or {}),
        "criterios_para_la_ia": transicion.get("analysis_priorities") or [],
    }


def _ensure_season_transition_context(match: dict) -> bool:
    """Completa solo plantilla/mercado sin repetir el enriquecimiento pesado."""
    competition = match.setdefault("competition_context", {})
    existing = competition.get("season_transition") or {}
    if (
        existing.get("home")
        and existing.get("away")
        and _transicion_guardada_sigue_valiendo(match, existing)
    ):
        return False

    # Con el nombre del partido -"VALENCIA"- las noticias que se traen son las
    # del primer equipo masculino. El del boleto lleva la marca: "VALENCIA (F)".
    home_team = _nombre_para_el_proveedor(match, "local") or str(match.get("local", "")).strip()
    away_team = (
        _nombre_para_el_proveedor(match, "visitante") or str(match.get("visitante", "")).strip()
    )
    if not home_team or not away_team:
        return False

    home_news = _transicion_por_categoria(home_team)
    away_news = _transicion_por_categoria(away_team)
    match.setdefault("home_team_context", {})["season_transition_news"] = home_news
    match.setdefault("away_team_context", {})["season_transition_news"] = away_news

    season_preview = competition.get("season_preview") or {}
    if not season_preview and match.get("league"):
        reliability = competition.get("table_reliability") or {
            "regime": "preseason",
            "reason": "clasificacion sin muestra suficiente",
            "median_played": 0,
        }
        season_preview = _season_preview_context(
            match.get("league", ""),
            home_team,
            away_team,
            _parse_iso_datetime(match.get("kickoff", "")),
            reliability,
        )
        competition["season_preview"] = season_preview

    transition = _build_match_season_transition(
        home_team,
        away_team,
        season_preview,
        home_news,
        away_news,
    )
    competition["season_transition"] = transition
    briefing = match.get("focus_ai_briefing")
    if isinstance(briefing, dict) and briefing:
        briefing["plantillas_y_transicion_de_temporada"] = {
            "local": _transition_briefing_side(transition.get("home") or {}),
            "visitante": _transition_briefing_side(transition.get("away") or {}),
            "criterios_para_la_ia": transition.get("analysis_priorities") or [],
        }
        briefing["calidad_datos"] = _match_data_confidence(match)
    match["season_transition_updated_at"] = _now_iso()
    return True


def _focus_match_ai_briefing(match: dict) -> dict:
    market_context = match.get("market_context") or {}
    market = market_context.get("normalized_percent", {})
    market_source = str(market_context.get("source") or "").strip()
    if not market_source:
        market_source = "odds" if match.get("odds") else ("reference" if market else "")
    weather = match.get("weather_context") or {}
    travel = match.get("travel_context") or {}
    history = match.get("history_context") or {}
    schedule = match.get("schedule_context") or {}
    competition = match.get("competition_context") or {}
    analytics = match.get("analytics_context") or {}
    structured = match.get("structured_context") or {}
    referee_context = structured.get("referee_context") or {}
    referee_analysis = referee_context.get("season_analysis") or {}
    injury_context = structured.get("injury_context") or {}
    home_injuries = (injury_context.get("home_team") or {}).get("items", [])
    away_injuries = (injury_context.get("away_team") or {}).get("items", [])

    home = match.get("local", "")
    away = match.get("visitante", "")

    home_recent = (history.get("home") or {}).get("recent_all") or {}
    away_recent = (history.get("away") or {}).get("recent_all") or {}
    home_table = (history.get("home") or {}).get("table") or {}
    away_table = (history.get("away") or {}).get("table") or {}
    h2h = history.get("head_to_head") or {}

    home_relegation = competition.get("home_relegation") or {}
    away_relegation = competition.get("away_relegation") or {}
    home_objective = competition.get("home_objective") or {}
    away_objective = competition.get("away_objective") or {}
    direct_rivalry = competition.get("direct_rivalry") or {}
    season_phase = competition.get("season_context_phase") or {}
    stakes_label = competition.get("competitive_stakes_label", "")
    home_rotation_context = competition.get("home_rotation_context") or {}
    away_rotation_context = competition.get("away_rotation_context") or {}
    home_future_difficulty = competition.get("home_future_difficulty") or {}
    away_future_difficulty = competition.get("away_future_difficulty") or {}
    home_fatigue = analytics.get("home_fatigue_index") or {}
    away_fatigue = analytics.get("away_fatigue_index") or {}
    season_transition = competition.get("season_transition") or {}

    quiniela_pct: dict = match.get("official_quiniela_percentages") or {}
    if not _has_nonempty_percentages(quiniela_pct):
        for slot in match.get("quiniela_slots") or []:
            quiniela_pct = (slot.get("percentages") or {}).get("lae") or {}
            if _has_nonempty_percentages(quiniela_pct):
                break

    def _fmt_pct(val: object) -> str:
        if val is None:
            return "-"
        try:
            return f"{float(val):.2f}%"
        except (TypeError, ValueError):
            return str(val)

    cuotas_str = (
        f"1={_fmt_pct(market.get('1'))}, "
        f"X={_fmt_pct(market.get('X'))}, "
        f"2={_fmt_pct(market.get('2'))}"
    )
    probability_source_label = (
        "cuotas reales de bookmaker"
        if market_source == "odds"
        else "referencia disponible sin cuotas reales verificadas"
    )
    quiniela_str = (
        f"1={_fmt_pct(quiniela_pct.get('1'))}, "
        f"X={_fmt_pct(quiniela_pct.get('X'))}, "
        f"2={_fmt_pct(quiniela_pct.get('2'))}"
    ) if _has_nonempty_percentages(quiniela_pct) else "Sin datos oficiales LAE disponibles"

    referee_name = referee_context.get("assigned_referee", "") or "No confirmado"
    referee_bias = _referee_analysis_summary(referee_analysis) if referee_analysis else "Sin histórico arbitral fiable"

    # Solo se nombra a quien la plantilla confirma. Sin confirmar se dice
    # cuantas bajas hay y ya: un nombre equivocado -Lamine Yamal como baja del
    # Valencia- se detecta de un vistazo y tira abajo la credibilidad del
    # informe entero, mientras que "3 bajas" sigue siendo util para el signo.
    home_injury_names = [
        i.get("player_name") or i.get("player", "")
        for i in home_injuries[:4]
        if (i.get("player_name") or i.get("player")) and i.get("verificado")
    ]
    away_injury_names = [
        i.get("player_name") or i.get("player", "")
        for i in away_injuries[:4]
        if (i.get("player_name") or i.get("player")) and i.get("verificado")
    ]
    home_injury_text = (
        f"{len(home_injuries)} baja(s) detectada(s)"
        + (f": {', '.join(home_injury_names)}" if home_injury_names else "")
        + "."
    ) if home_injuries else "Bajas no verificadas; no equivale a plantilla completa."
    away_injury_text = (
        f"{len(away_injuries)} baja(s) detectada(s)"
        + (f": {', '.join(away_injury_names)}" if away_injury_names else "")
        + "."
    ) if away_injuries else "Bajas no verificadas; no equivale a plantilla completa."

    h2h_text = (
        f"{h2h.get('meetings', 0)} encuentros históricos: "
        f"gana {home} en {h2h.get('home_team_wins', 0)}, "
        f"empates {h2h.get('draws', 0)}, "
        f"gana {away} en {h2h.get('away_team_wins', 0)} "
        f"(ventana de {h2h.get('years_span', 0)} años)."
    ) if h2h.get("meetings") else "Sin datos de enfrentamientos directos disponibles."

    home_form = str(home_recent.get("form", "-"))
    away_form = str(away_recent.get("form", "-"))
    competitive_summary = stakes_label or "Sin contexto competitivo material calculable."
    if direct_rivalry.get("is_direct_rivalry"):
        competitive_summary = (
            f"{direct_rivalry.get('label')}: equipos separados por "
            f"{direct_rivalry.get('points_delta')} pts y "
            f"{direct_rivalry.get('position_delta')} puestos."
        )
    rotation_parts = []
    for side, rotation in [("local", home_rotation_context), ("visitante", away_rotation_context)]:
        if rotation.get("risk") in {"high", "medium"} and rotation.get("reason"):
            rotation_parts.append(f"{side}: {rotation.get('reason')} (riesgo {rotation.get('risk')})")
    rotation_summary = " | ".join(rotation_parts) or "Sin senal fuerte de rotacion por calendario externo."
    data_confidence = _match_data_confidence(match)

    return {
        "partido": f"{home} vs {away}",
        "calidad_datos": data_confidence,
        "mercado_y_probabilidades": {
            "fuente_probabilidades": probability_source_label,
            "cuotas_1X2": cuotas_str if market_source == "odds" else f"referencia 1X2: {cuotas_str}",
            "porcentaje_loterias_lae": quiniela_str,
            "tendencia_quinielista": quiniela_str,
            "insight_mercado": _insight_mercado(market, quiniela_pct, home, away, market_source),
        },
        "contexto_deportivo": {
            "racha_local": f"{home_form} ({_describe_form(home_form)})",
            "racha_visitante": f"{away_form} ({_describe_form(away_form)})",
            "fase_temporada": season_phase.get("label", ""),
            "contexto_competitivo": competitive_summary,
            "objetivo_local": home_objective.get("summary", ""),
            "objetivo_visitante": away_objective.get("summary", ""),
            "riesgo_rotacion_competitiva": rotation_summary,
            "analisis_calendario_local": _insight_calendar(
                home, home_future_difficulty, home_relegation, home_table, home_objective
            ),
            "analisis_calendario_visitante": _insight_calendar(
                away, away_future_difficulty, away_relegation, away_table, away_objective
            ),
            "h2h_resumen": h2h_text,
        },
        "plantillas_y_transicion_de_temporada": {
            "local": _transition_briefing_side(season_transition.get("home") or {}),
            "visitante": _transition_briefing_side(season_transition.get("away") or {}),
            "criterios_para_la_ia": season_transition.get("analysis_priorities") or [
                "Usar hechos con fuente y fecha; no rellenar huecos con suposiciones.",
                "En jornada 1 priorizar plantilla, entrenador, bajas, pretemporada y temporada anterior.",
            ],
        },
        "contexto_competitivo_avanzado": {
            "season_context_phase": season_phase,
            "competitive_stakes_label": stakes_label,
            "direct_rivalry": direct_rivalry,
            "home_objective": home_objective,
            "away_objective": away_objective,
            "home_rotation_context": home_rotation_context,
            "away_rotation_context": away_rotation_context,
        },
        "factores_externos": {
            "fatiga_y_descanso": _insight_fatigue_and_rest(
                home_fatigue, away_fatigue,
                schedule.get("home") or {},
                schedule.get("away") or {},
            ),
            "clima_e_impacto": _insight_weather(weather),
            "viaje": _insight_travel(travel),
            "arbitro": f"{referee_name}. {referee_bias}",
            "lesiones": {
                "local": home_injury_text,
                "visitante": away_injury_text,
            },
        },
    }


_CASAS_AFILADAS = ("pinnacle",)


def _h2h_por_casa(bookmakers: list, home_team: str, away_team: str) -> list[tuple[str, str, dict]]:
    """[(clave, titulo, {home, Draw, away})] de cada casa con los tres precios validos."""
    salida = []
    for book in bookmakers or []:
        if not isinstance(book, dict):
            continue
        for market in book.get("markets") or []:
            if not isinstance(market, dict) or market.get("key") != "h2h":
                continue
            current = {}
            for outcome in market.get("outcomes") or []:
                if not isinstance(outcome, dict):
                    continue
                name = str(outcome.get("name", "")).strip()
                try:
                    price = float(outcome.get("price"))
                except (TypeError, ValueError):
                    continue
                if name and 1.01 <= price <= 100:
                    current[name] = price
            if home_team in current and away_team in current and "Draw" in current:
                salida.append(
                    (
                        str(book.get("key", "")).strip().lower(),
                        str(book.get("title", "") or book.get("key", "")).strip(),
                        {home_team: current[home_team], "Draw": current["Draw"], away_team: current[away_team]},
                    )
                )
            break
    return salida


def _best_h2h(bookmakers: list, home_team: str, away_team: str) -> tuple[dict, str]:
    """Cuotas de consenso del partido y de donde salen.

    Antes era la PRIMERA casa del listado con los dos equipos, asi que la cuota
    dependia del orden en que The Odds API devolviese las casas. Ahora:
    Pinnacle si esta (la referencia afilada del mercado); si no, la mediana de
    cada signo entre todas las casas con los tres precios; con una sola, esa.
    """
    casas = _h2h_por_casa(bookmakers, home_team, away_team)
    if not casas:
        return {}, ""
    for clave, titulo, cuotas in casas:
        if clave in _CASAS_AFILADAS or titulo.lower() in _CASAS_AFILADAS:
            return dict(cuotas), titulo or "Pinnacle"
    if len(casas) == 1:
        return dict(casas[0][2]), casas[0][1]
    consenso = {
        nombre: round(statistics.median(c[2][nombre] for c in casas), 2)
        for nombre in (home_team, "Draw", away_team)
    }
    return consenso, f"mediana de {len(casas)} casas"


def fetch_repo_odds() -> list:
    if not DATA_URL:
        raise RuntimeError("QUINIAI_DATA_URL no configurada")
    try:
        data = _request_json(DATA_URL, timeout=30)
    except requests.RequestException as exc:
        if not LOCAL_DATA_PATH.exists():
            raise
        LOGGER.warning(
            "repo_odds_remote_failed_using_local url=%s local_path=%s error=%s",
            DATA_URL,
            LOCAL_DATA_PATH,
            exc,
        )
        data = json.loads(LOCAL_DATA_PATH.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise RuntimeError("El origen de cuotas no devolvio una lista valida")
    return data


def _team_country_hints(raw_matches: list) -> dict:
    hints = {}
    for item in raw_matches:
        country_hint = LEAGUE_COUNTRY_HINTS.get(_canonical_league_key(item.get("sport_key", "")))
        for team_name in [item.get("home_team", ""), item.get("away_team", "")]:
            team_name = str(team_name).strip()
            if team_name and country_hint and team_name not in hints:
                hints[team_name] = country_hint
    return hints


_CANALES_DEL_CICLO: dict[str, tuple[float, str]] = {}


def _pedir_canal_de_prensa(url: str) -> str:
    """RSS de un club. En un ciclo el mismo club sale en varias jornadas."""
    guardado = _CANALES_DEL_CICLO.get(url)
    if guardado and time.monotonic() - guardado[0] < 1800:
        return guardado[1]
    respuesta = requests.get(url, headers=DEFAULT_HEADERS, timeout=15)
    respuesta.raise_for_status()
    # En bytes: la cabecera no siempre dice la codificacion y el XML si.
    texto = respuesta.content.decode("utf-8", "replace")
    _CANALES_DEL_CICLO[url] = (time.monotonic(), texto)
    return texto


ACTUALIDAD_DIAS_ANTES = int(os.getenv("QUINIAI_ACTUALIDAD_DIAS", "9") or 9)
ACTUALIDAD_TTL_SEGUNDOS = 90 * 60


def _actualidad_del_equipo(equipo: str, rival: str, pais: str, del_cruce: list[dict]) -> dict:
    clave = f"act{noticias_actualidad.VERSION}:{equipo}|{rival}"
    reciente = _cache_get(TEAM_NEWS_CACHE, clave, ACTUALIDAD_TTL_SEGUNDOS)
    if reciente:
        return reciente

    def _rechazar(titulo: str, fuente: str) -> bool:
        return bool(
            filtros_feed.motivo_titular_ajeno(titulo, fuente, equipo)
            or _is_low_signal_source(fuente)
            or _titular_de_otra_categoria(titulo, equipo)
            or _otro_club_es_el_sujeto(titulo, equipo)
        )

    previo = _noticias_de_antes(TEAM_NEWS_CACHE, clave, {}, max_horas=96)
    pedir = lambda consulta, edicion: _pedir_google_news(consulta, edicion=edicion)
    femenino = _categoria_por_nombre(equipo) == "female"
    datos = noticias_actualidad.reunir(
        equipo, rival, pais=pais, pedir_canal=_pedir_canal_de_prensa, pedir_google=pedir,
        femenino=femenino, rechazar=_rechazar, del_cruce=del_cruce,
    )
    if datos["fallos"] and previo.get("items"):
        # Falta una fuente: lo que ya teniamos compite otra vez, con su fecha.
        datos["items"] = noticias_actualidad.elegir(
            list(previo["items"]) + list(datos["items"]), noticias_actualidad.club_de(equipo),
            noticias_actualidad.club_de(rival), femenino=femenino, rechazar=_rechazar,
        )
    datos["actualizado_en"] = _now_iso()
    if not datos["sin_fuentes"]:
        _cache_set(TEAM_NEWS_CACHE, clave, datos)
    return datos


def _anadir_actualidad(match: dict) -> int:
    """Lo que de verdad ha pasado esta semana en los dos equipos del cruce.

    Va en su propio campo, con resumen y fecha, para que el servidor se lo
    pueda dar a la IA sin mezclarlo con los rumores de mercado de siempre.
    """
    inicio = _parse_iso_datetime(match.get("kickoff", ""))
    if not inicio:
        return 0
    dias = (inicio - datetime.now(timezone.utc)).total_seconds() / 86400
    if not -0.1 <= dias <= ACTUALIDAD_DIAS_ANTES:
        return 0
    local = _nombre_para_el_proveedor(match, "local") or str(match.get("local") or "")
    visitante = _nombre_para_el_proveedor(match, "visitante") or str(match.get("visitante") or "")
    if not local or not visitante or _es_partido_de_selecciones(match):
        return 0
    try:
        cruce = noticias_actualidad.buscar_cruce(
            local, visitante, lambda consulta, edicion: _pedir_google_news(consulta, edicion=edicion)
        )
    except Exception as exc:
        LOGGER.warning("actualidad_cruce_fallo partido=%s-%s error=%s", local, visitante, exc)
        cruce = []
    total = 0
    for lado, equipo, rival in (("home", local, visitante), ("away", visitante, local)):
        contexto = match.get(f"{lado}_team_context")
        if not isinstance(contexto, dict):
            contexto = match[f"{lado}_team_context"] = {}
        pais = str((contexto.get("profile") or {}).get("country") or "")
        contexto["actualidad"] = _actualidad_del_equipo(equipo, rival, pais, cruce)
        total += len(contexto["actualidad"]["items"])
    return total


def _noticias_del_equipo(team_name: str) -> dict:
    """El bloque general de noticias, cada equipo en su categoria.

    Los otros dos bloques -foco y transicion- ya lo hacian; este no, y era el
    que llevaba a la jornada 9 del VALENCIA (F) la destitucion de Corberan,
    que entrena al masculino. Un equipo femenino usa la busqueda ancha, la
    misma del bloque de foco y con el mismo formato, porque las consultas con
    palabras clave en Liga F no encuentran casi nada.
    """
    if _categoria_por_nombre(team_name) == "female":
        return fetch_focus_team_news_femenino(team_name)
    return fetch_team_news(team_name)


def _enrich_team(team_name: str, country_hint: str | None) -> dict:
    return {
        "profile": fetch_team_profile(team_name, country_hint),
        "news": _noticias_del_equipo(team_name),
    }


def _focus_sort_key(match: dict) -> tuple:
    kickoff_dt = _parse_iso_datetime(match.get("kickoff", "")) or datetime.max.replace(
        tzinfo=timezone.utc
    )
    return (
        LEAGUE_PRIORITY.get(match.get("league", ""), 99),
        kickoff_dt,
        match.get("local", ""),
        match.get("visitante", ""),
    )


def _match_similarity(home_a: str, away_a: str, match: dict) -> float:
    return _team_similarity_score(home_a, match.get("local", "")) + _team_similarity_score(
        away_a, match.get("visitante", "")
    )


def _match_similarity_breakdown(home_team: str, away_team: str, match: dict) -> tuple[float, float, float]:
    home_score = _team_similarity_score(home_team, match.get("local", ""))
    away_score = _team_similarity_score(away_team, match.get("visitante", ""))
    return home_score, away_score, home_score + away_score


def _is_confident_slot_match(home_team: str, away_team: str, match: dict) -> bool:
    home_score, away_score, total_score = _match_similarity_breakdown(home_team, away_team, match)
    return home_score >= 0.7 and away_score >= 0.7 and total_score >= 1.55


def _aplicar_horario_oficial(match: dict, slot: dict) -> None:
    """La hora del boleto (Losilla /proximas) manda sobre la de cuotas o cache.

    Antes solo rellenaba un hueco: un partido cacheado o emparejado con cuotas
    conservaba su hora vieja, y la J11 salio con el Barca-Madrid femenino el
    sabado 16:00 cuando se juega el domingo 17:00. La meteo se calcula despues
    con esta hora.
    """
    oficial = str(slot.get("kickoff") or "").strip()
    oficial_dt = _parse_iso_datetime(oficial)
    if not oficial_dt:
        return
    actual_dt = _parse_iso_datetime(str(match.get("kickoff", "")).strip())
    if actual_dt and abs((actual_dt - oficial_dt).total_seconds()) <= 15 * 60:
        return
    if match.get("kickoff_source") == "espn-fixture":
        # ESPN ya corrigio esta misma hora (la de Liga F de la J11 era la de
        # relleno, sabado 16:00, para los cuatro partidos). Si el boleto trae
        # la misma de antes, no se vuelve atras; si trae otra, manda el boleto
        # y ESPN la vuelve a contrastar despues.
        original_dt = _parse_iso_datetime(str(match.get("kickoff_original") or "").strip())
        if original_dt and abs((original_dt - oficial_dt).total_seconds()) <= 15 * 60:
            return
    if actual_dt:
        match["kickoff_previo"] = match.get("kickoff", "")
        match.pop("weather_context", None)
    match["kickoff"] = oficial
    match["kickoff_source"] = "quiniela_oficial"


def _find_match_by_teams(
    matches: list[dict], home_team: str, away_team: str, kickoff: str = ""
) -> dict | None:
    best_match = None
    best_score = 0.0
    slot_dt = _parse_iso_datetime(str(kickoff or "").strip())
    for match in matches:
        if slot_dt:
            # El mismo cruce en otra fecha es otro partido: el Grecia-Paises
            # Bajos del 01/10 salia con la hora del 24/09.
            match_dt = _parse_iso_datetime(str(match.get("kickoff", "")).strip())
            if match_dt and abs((match_dt - slot_dt).total_seconds()) > 4 * 86400:
                continue
        home_score, away_score, score = _match_similarity_breakdown(home_team, away_team, match)
        if home_score < 0.7 or away_score < 0.7:
            continue
        if score > best_score:
            best_score = score
            best_match = match
    return best_match if best_match and best_score >= 1.55 else None


def _preferred_quiniela_percentages(slot: dict) -> dict:
    percentages = slot.get("percentages") or {}
    lae_percentages = percentages.get("lae") or {}
    return lae_percentages.copy() if _has_nonempty_percentages(lae_percentages) else {}


def _reference_quinielista_percentages(slot: dict) -> dict:
    percentages = slot.get("percentages") or {}
    quinielista_percentages = percentages.get("quinielista") or {}
    return (
        quinielista_percentages.copy()
        if _has_nonempty_percentages(quinielista_percentages)
        else {}
    )


def _match_richness_score(match: dict) -> int:
    score = 0
    if match.get("league"):
        score += 4
    if match.get("kickoff"):
        score += 2
    if match.get("focus_ai_briefing"):
        score += 2
    if ((match.get("structured_context") or {}).get("referee_context") or {}).get("assigned_referee"):
        score += 2
    if (((match.get("history_context") or {}).get("home") or {}).get("table") or {}).get("position"):
        score += 2
    if (match.get("competition_context") or {}).get("home_upcoming"):
        score += 1
    if match.get("odds"):
        score += 1
    return score


def _needs_dynamic_league_revalidation(match: dict) -> bool:
    league = str(match.get("league", "")).strip()
    return not league or league == "league_unresolved" or league.startswith("sportsdb_")


def _active_context_refresh_due(match: dict) -> bool:
    kickoff = _parse_iso_datetime(str(match.get("kickoff", "")).strip())
    if not kickoff:
        return False
    if kickoff.tzinfo is None:
        kickoff = kickoff.replace(tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)
    if kickoff < now - timedelta(days=2):
        return False
    updated_at = _parse_iso_datetime(
        str(((match.get("structured_context") or {}).get("updated_at") or "")).strip()
    )
    if not updated_at:
        return True
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=timezone.utc)
    return (now - updated_at).total_seconds() >= ACTIVE_CONTEXT_REFRESH_SECONDS


def _apply_quiniela_slot(match: dict, jornada: int, slot: dict) -> None:
    slot_entry = {
        "jornada": jornada,
        "position": slot.get("position"),
        "pleno15": bool(slot.get("pleno15")),
        "source": "Eduardo Losilla",
        "percentages": slot.get("percentages", {}),
        "local_lae": str(slot.get("local_lae") or ""),
        "visitante_lae": str(slot.get("visitante_lae") or ""),
    }
    # Y en el propio partido, que es donde lo busca `_categoria_del_partido`.
    # Tiene que estar puesto ANTES de que se resuelva la liga, y lo esta: el
    # boleto se engancha en build_quiniela_jornadas y la liga se revisa despues,
    # en _bootstrap_quiniela_placeholder y _enrich_quiniela_match.
    for campo in ("local_lae", "visitante_lae"):
        if slot.get(campo) and not str(match.get(campo) or "").strip():
            match[campo] = str(slot[campo])
    slots = match.setdefault("quiniela_slots", [])
    if not any(
        current.get("jornada") == slot_entry.get("jornada")
        and current.get("position") == slot_entry.get("position")
        for current in slots
    ):
        slots.append(slot_entry)
    preferred = _preferred_quiniela_percentages(slot)
    if preferred:
        match["official_quiniela_percentages"] = preferred
        match["official_quiniela_source"] = "LAE/Loterias"
        market_context = match.setdefault("market_context", {})
        market_context["official_percent"] = preferred.copy()
        if not match.get("odds") and str(market_context.get("source") or "") != "odds":
            market_context["normalized_percent"] = preferred.copy()
            market_context["source"] = "lae_official"
    quinielista_reference = _reference_quinielista_percentages(slot)
    if quinielista_reference:
        match["quinielista_reference_percentages"] = quinielista_reference


def _find_cached_quiniela_match(
    jornada: int,
    position: int,
    slot_local: str = "",
    slot_visitante: str = "",
) -> dict | None:
    candidates = []
    jornada_record = ((QUINIELA_HISTORY or {}).get("jornadas") or {}).get(str(jornada)) or {}
    for cached_match in jornada_record.get("matches", []):
        for slot in cached_match.get("quiniela_slots") or []:
            if slot.get("jornada") == jornada and slot.get("position") == position:
                candidates.append(cached_match)
    for legacy_jornada in (LEGACY_SNAPSHOT or {}).get("quiniela_jornadas", []):
        if legacy_jornada.get("jornada") != jornada:
            continue
        for cached_match in legacy_jornada.get("matches", []):
            for slot in cached_match.get("quiniela_slots") or []:
                if slot.get("jornada") == jornada and slot.get("position") == position:
                    candidates.append(cached_match)
    if not candidates:
        return None
    ranked = []
    for candidate in candidates:
        home_score, away_score, total_score = _match_similarity_breakdown(
            slot_local or candidate.get("local", ""),
            slot_visitante or candidate.get("visitante", ""),
            candidate,
        )
        ranked.append(
            (
                1 if _is_confident_slot_match(slot_local or candidate.get("local", ""), slot_visitante or candidate.get("visitante", ""), candidate) else 0,
                total_score,
                _match_richness_score(candidate),
                candidate,
            )
        )
    ranked.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
    best = ranked[0][3]
    if slot_local and slot_visitante and not _is_confident_slot_match(slot_local, slot_visitante, best):
        return None
    return _json_clone(best)


def _build_quiniela_placeholder(slot: dict, jornada: int, cached_match: dict | None = None) -> dict:
    if cached_match:
        placeholder = cached_match
    else:
        placeholder = {
            "local": slot.get("local", ""),
            "visitante": slot.get("visitante", ""),
            "league": "",
            "kickoff": "",
            "bookmaker": "",
            "odds": {},
            "market_context": {"normalized_percent": {}},
            "weather_context": {},
            "travel_context": {},
            "schedule_context": {},
            "history_context": {},
            "competition_context": {},
            "analytics_context": {},
            "structured_context": {},
            "home_team_context": {},
            "away_team_context": {},
            "match_news_context": {"items": [], "signals": {}},
            "match_signals": {},
            "focus_digest": [],
            "focus_ai_briefing": {},
            "notes": [],
        }
    placeholder.setdefault("local", slot.get("local", ""))
    placeholder.setdefault("visitante", slot.get("visitante", ""))
    placeholder["match_key"] = placeholder.get("match_key") or _match_key(
        "quiniela_cache",
        placeholder.get("local", ""),
        placeholder.get("visitante", ""),
        placeholder.get("kickoff", "") or f"j{jornada}-{slot.get('position')}",
    )
    placeholder["quiniela_tracked"] = True
    placeholder["quiniela_focus"] = False
    _apply_quiniela_slot(placeholder, jornada, slot)
    preferred = _preferred_quiniela_percentages(slot)
    if preferred:
        placeholder.setdefault("market_context", {})["normalized_percent"] = preferred.copy()
    placeholder.setdefault("notes", []).append("source=eduardo-history")
    return placeholder


def _merge_upcoming_slot_metadata(slots: list[dict], upcoming_payload: dict | None = None) -> list[dict]:
    if not slots:
        return []
    upcoming_by_position = {
        _safe_int(item.get("position")): item
        for item in list((upcoming_payload or {}).get("matches", []))
        + ([((upcoming_payload or {}).get("pleno15") or {})] if (upcoming_payload or {}).get("pleno15") else [])
        if _safe_int(item.get("position"))
    }
    merged = []
    for slot in slots:
        position = _safe_int(slot.get("position"))
        enriched = dict(slot)
        extra = upcoming_by_position.get(position) or {}
        for field in ["kickoff", "date_label", "local", "visitante"]:
            if enriched.get(field) in {None, ""} and extra.get(field) not in {None, ""}:
                enriched[field] = extra.get(field)
        merged.append(enriched)
    return merged


def _jornada_actual_de(quiniela_jornadas: list[dict]) -> int | None:
    """La jornada en juego de la lista: la marcada como actual.

    Si ninguna lo esta, la mas baja que no sea solo historico, y si no, la mas
    baja. Nunca la primera de la lista: va ordenada de mayor a menor, y el 2-oct
    de 2026 Eduardo publico de golpe las J12-J15; la J11 se quedo fuera de la
    ventana y la "actual" paso a ser la J15 (Oporto-PSV del 20-oct), con los
    partidos de foco, el monitor y el historico apuntando tres semanas por
    delante.
    """
    numeradas = [j for j in quiniela_jornadas or [] if _safe_int(j.get("jornada")) is not None]
    if not numeradas:
        return None
    marcada = next((j for j in numeradas if j.get("is_current")), None)
    if marcada is not None:
        return marcada.get("jornada")
    vivas = [j for j in numeradas if not j.get("history_only")] or numeradas
    return min(vivas, key=lambda j: _safe_int(j.get("jornada"))).get("jornada")


def _ventana_de_jornadas(actual: int, ultima_publicada: int, tamano: int) -> list[int]:
    """Jornadas a seguir: las `tamano` ultimas publicadas, pero sin dejar fuera la actual.

    Antes la ventana eran siempre las `tamano` ultimas publicadas. Mientras
    Eduardo publicaba una o dos por delante daba igual (actual 11, ultima 13,
    tamano 4: 10-13), pero el 2-oct publico hasta la 15 y la ventana paso a
    12-15: la J11 se quedo fuera. Ahora el final no pasa de actual + tamano - 1.
    Si la ventana de antes ya incluia la actual, sale exactamente la misma.
    """
    actual = max(1, int(actual))
    tamano = max(1, int(tamano))
    ultima = max(actual, min(int(ultima_publicada or actual), actual + tamano - 1))
    primera = max(1, ultima - tamano + 1)
    return list(range(primera, ultima + 1))


def _persist_quiniela_history(quiniela_jornadas: list[dict]) -> None:
    jornadas_store = QUINIELA_HISTORY.setdefault("jornadas", {})
    QUINIELA_HISTORY["updated_at"] = _now_iso()
    if quiniela_jornadas:
        QUINIELA_HISTORY["current_jornada"] = _jornada_actual_de(quiniela_jornadas)
    keep_jornadas = set()
    for jornada in quiniela_jornadas:
        jornada_num = _safe_int(jornada.get("jornada"))
        if not jornada_num:
            continue
        keep_jornadas.add(jornada_num)
        jornadas_store[str(jornada_num)] = {
            "jornada": jornada_num,
            "label": jornada.get("label") or f"Jornada {jornada_num}",
            "source": jornada.get("source", ""),
            "source_url": jornada.get("source_url", ""),
            "kickoff_from": jornada.get("kickoff_from", ""),
            "kickoff_to": jornada.get("kickoff_to", ""),
            "updated_at": _now_iso(),
            "matches": [_json_clone(match) for match in jornada.get("matches", [])],
            "unmatched_slots": _json_clone(jornada.get("unmatched_slots", [])),
        }
    for jornada_key in list(jornadas_store.keys()):
        if _safe_int(jornada_key, 0) not in keep_jornadas:
            jornadas_store.pop(jornada_key, None)


def _audit_quiniela_integrity(
    quiniela_jornadas: list[dict], season_value: int | None = None
) -> dict:
    report = {
        "ok": True,
        "checked_jornadas": 0,
        "checked_slots": 0,
        "exact_matches": 0,
        "mismatches": [],
    }
    for jornada in quiniela_jornadas:
        jornada_num = _safe_int(jornada.get("jornada"))
        if not jornada_num:
            continue
        official_payload = fetch_quiniela_jornada_page(jornada_num, temporada=season_value)
        if not official_payload.get("ok"):
            continue
        report["checked_jornadas"] += 1
        official_slots = list(official_payload.get("matches", []))
        pleno15 = official_payload.get("pleno15") or {}
        if pleno15:
            official_slots.append(pleno15)
        resolved_by_position = {}
        for match in jornada.get("matches", []):
            for slot in match.get("quiniela_slots") or []:
                if slot.get("jornada") != jornada_num:
                    continue
                resolved_by_position[_safe_int(slot.get("position"))] = match
        for slot in official_slots:
            position = _safe_int(slot.get("position"))
            if not position:
                continue
            report["checked_slots"] += 1
            resolved_match = resolved_by_position.get(position)
            if resolved_match and _is_confident_slot_match(
                slot.get("local", ""),
                slot.get("visitante", ""),
                resolved_match,
            ):
                report["exact_matches"] += 1
                continue
            mismatch = {
                "jornada": jornada_num,
                "position": position,
                "official_local": slot.get("local", ""),
                "official_visitante": slot.get("visitante", ""),
                "resolved_local": resolved_match.get("local", "") if resolved_match else "",
                "resolved_visitante": resolved_match.get("visitante", "") if resolved_match else "",
                "resolved_kickoff": resolved_match.get("kickoff", "") if resolved_match else "",
                "resolved_league": resolved_match.get("league", "") if resolved_match else "",
            }
            report["mismatches"].append(mismatch)
        if report["mismatches"]:
            report["ok"] = False
    report["mismatch_count"] = len(report["mismatches"])
    return report


def _es_competicion_europea(match: dict) -> bool:
    for campo in ("league_key", "league"):
        clave = _canonical_league_key(str(match.get(campo) or ""))
        if not clave:
            continue
        if clave in NON_DOMESTIC_LEAGUE_KEYS or clave.startswith("soccer_uefa_"):
            return True
        if clave.startswith("sportsdb_") and clave.split("_", 1)[1] in NON_DOMESTIC_SPORTSDB_IDS:
            return True
    return False


def _tiene_liga(match: dict) -> bool:
    return bool(str(match.get("league_key") or match.get("league") or "").strip())


def _descartar_emparejamientos_incoherentes(jornada_matches: list[dict], jornada: int) -> list[str]:
    """En una jornada europea, un partido emparejado con una liga domestica es otro partido.

    J13: INTER-BRUJAS se quedo con un partido de Segunda RFEF (Sant Joan d'Alacant)
    con sus cuotas, tabla y estadio. Mejor un hueco limpio que datos de otro partido.
    Se considera europea si al menos la mitad de los partidos con liga son UEFA.
    """
    con_liga = [m for m in jornada_matches if _tiene_liga(m)]
    europeos = [m for m in con_liga if _es_competicion_europea(m)]
    if not con_liga or len(europeos) * 2 < len(con_liga):
        return []
    descartados = []
    for i, match in enumerate(jornada_matches):
        if _es_competicion_europea(match) or not _tiene_liga(match):
            continue
        slot = next(
            (dict(s) for s in (match.get("quiniela_slots") or []) if s.get("jornada") == jornada),
            None,
        )
        if not slot:
            continue
        slot.setdefault("local", slot.get("local_lae") or match.get("local", ""))
        slot.setdefault("visitante", slot.get("visitante_lae") or match.get("visitante", ""))
        if not slot.get("local"):
            slot["local"] = match.get("local", "")
        if not slot.get("visitante"):
            slot["visitante"] = match.get("visitante", "")
        limpio = _build_quiniela_placeholder(slot, jornada, cached_match=None)
        limpio["kickoff"] = match.get("kickoff", "")
        limpio["notes"].append("emparejamiento_descartado=liga_domestica_en_jornada_europea")
        _aplicar_horario_oficial(limpio, slot)
        jornada_matches[i] = limpio
        descartados.append(f"J{jornada} P{slot.get('position')} {slot.get('local')}-{slot.get('visitante')} ({match.get('league')})")
    for d in descartados:
        LOGGER.warning("quiniela_emparejamiento_descartado %s", d)
    return descartados


def build_quiniela_jornadas(matches: list[dict]) -> tuple[list[dict], set[str], set[str]]:
    current_context = _eduardo_current_context()
    current_jornada = _safe_int(current_context.get("jornada"))
    current_season = _safe_int(current_context.get("temporada"))
    upcoming_jornadas = fetch_eduardo_upcoming_jornadas()
    upcoming_map = {
        _safe_int(jornada.get("jornada")): jornada
        for jornada in upcoming_jornadas
        if _safe_int(jornada.get("jornada"))
    }
    if not current_jornada or not current_season:
        return [], set(), set()
    QUINIELA_HISTORY["current_jornada"] = current_jornada
    QUINIELA_HISTORY["season"] = current_season
    jornadas = []
    all_keys = set()
    current_keys = set()
    latest_available_jornada = max([current_jornada] + list(upcoming_map.keys()))
    # Look-ahead: probe next jornada in case Eduardo's main page lags behind the API
    _lookahead = latest_available_jornada + 1
    try:
        _probe = fetch_quiniela_jornada_page(_lookahead, temporada=current_season)
        if _probe.get("ok") and _probe.get("matches"):
            latest_available_jornada = _lookahead
    except Exception:
        pass
    QUINIELA_HISTORY["latest_announced_jornada"] = latest_available_jornada
    target_jornadas = _ventana_de_jornadas(current_jornada, latest_available_jornada, QUINIELA_HISTORY_JORNADAS)
    for jornada_num in reversed(target_jornadas):
        payload = fetch_quiniela_jornada_page(jornada_num, temporada=current_season)
        upcoming_payload = upcoming_map.get(jornada_num) or {}
        history_only = False
        if not payload.get("ok"):
            if upcoming_payload.get("matches"):
                payload = {
                    "ok": True,
                    "source": "Eduardo Losilla Proximas",
                    "url": EDUARDO_QUINIELA_PROXIMAS_URL,
                    "jornada": jornada_num,
                    "season": current_season,
                    "matches": list(upcoming_payload.get("matches", [])),
                    "pleno15": dict(upcoming_payload.get("pleno15") or {}),
                }
        history_record = ((QUINIELA_HISTORY or {}).get("jornadas") or {}).get(str(jornada_num)) or {}
        if not payload.get("ok") and not history_record.get("matches"):
            continue
        if not payload.get("ok"):
            payload = {
                "ok": True,
                "source": history_record.get("source") or "Eduardo Losilla Quinielista",
                "url": history_record.get("source_url") or EDUARDO_QUINIELA_PORCENTAJES_URL,
                "jornada": jornada_num,
                "season": current_season,
                "matches": history_record.get("unmatched_slots", [])[:14],
                "pleno15": next(
                    (slot for slot in history_record.get("unmatched_slots", []) if slot.get("position") == 15),
                    {},
                ),
            }
            history_only = True
        if not payload.get("ok"):
            continue
        jornada_matches = []
        unmatched_slots = []
        slots = _merge_upcoming_slot_metadata(list(payload.get("matches", [])), upcoming_payload)
        pleno_slot = dict(payload.get("pleno15") or {})
        upcoming_pleno = dict(upcoming_payload.get("pleno15") or {})
        for field in ["kickoff", "date_label", "local", "visitante"]:
            if pleno_slot.get(field) in {None, ""} and upcoming_pleno.get(field) not in {None, ""}:
                pleno_slot[field] = upcoming_pleno.get(field)
        if pleno_slot:
            slots.append(pleno_slot)
        for slot in slots:
            position = _safe_int(slot.get("position"))
            if not position:
                continue
            match = _find_match_by_teams(
                matches, slot.get("local", ""), slot.get("visitante", ""), slot.get("kickoff", "")
            )
            if not match:
                cached_match = _find_cached_quiniela_match(
                    jornada_num,
                    position,
                    slot_local=slot.get("local", ""),
                    slot_visitante=slot.get("visitante", ""),
                )
                placeholder = _build_quiniela_placeholder(slot, jornada_num, cached_match=cached_match)
                _aplicar_horario_oficial(placeholder, slot)
                jornada_matches.append(placeholder)
                if not cached_match:
                    unmatched_slots.append(dict(slot))
                continue
            slot["pleno15"] = position == 15
            _apply_quiniela_slot(match, jornada_num, slot)
            _aplicar_horario_oficial(match, slot)
            match_key = _match_key(
                match.get("league", ""),
                match.get("local", ""),
                match.get("visitante", ""),
                match.get("kickoff", ""),
            )
            jornada_matches.append(match)
            all_keys.add(match_key)
            if jornada_num == current_jornada:
                current_keys.add(match_key)
        _descartar_emparejamientos_incoherentes(jornada_matches, jornada_num)
        if jornada_matches:
            kickoff_dates = sorted(
                [match.get("kickoff", "") for match in jornada_matches if match.get("kickoff", "")]
            )
            jornadas.append(
                {
                    "jornada": jornada_num,
                    "label": f"Jornada {jornada_num}",
                    "is_current": jornada_num == current_jornada,
                    "source": payload.get("source", ""),
                    "source_url": payload.get("url", ""),
                    "kickoff_from": kickoff_dates[0] if kickoff_dates else "",
                    "kickoff_to": kickoff_dates[-1] if kickoff_dates else "",
                    "matches": jornada_matches,
                    "unmatched_slots": unmatched_slots,
                    "history_only": history_only,
                }
            )
    jornadas.sort(key=lambda item: item.get("jornada", 0), reverse=True)
    return jornadas, all_keys, current_keys


def _infer_league_from_histories(home_team: str, away_team: str, histories: dict) -> str:
    candidates = []
    for league_key, rows in (histories or {}).items():
        if not rows:
            continue
        # Que los dos equipos coincidan en un historico de torneo no dice en
        # que se juega ESTE partido: el Betis esta en Champions y un
        # Deportivo-Betis acababa como UCL; un España-Francia, como Mundial
        # porque ya se cruzaron en uno. De un historico solo se deduce una
        # liga domestica; la competicion de un torneo la dicen las cuotas.
        clave = _canonical_league_key(league_key)
        if clave in NON_DOMESTIC_LEAGUE_KEYS or (
            clave.startswith("sportsdb_")
            and clave.split("_", 1)[1] in NON_DOMESTIC_SPORTSDB_IDS
        ):
            continue
        options = {
            str(row.get(field, "")).strip()
            for row in rows
            for field in ("HomeTeam", "AwayTeam")
            if str(row.get(field, "")).strip()
        }
        if not options:
            continue
        # Los dos equipos tienen que estar de verdad en esa liga. Medirlo por
        # parecido (0.72) dejaba entrar a cualquiera escrito parecido; aqui se
        # exige que sea el mismo club.
        casa_home = [op for op in options if _es_el_mismo_club(home_team, op)]
        casa_away = [op for op in options if _es_el_mismo_club(away_team, op)]
        if not casa_home or not casa_away:
            continue
        home_score = max((_team_similarity_score(home_team, op) for op in casa_home), default=0.0)
        away_score = max((_team_similarity_score(away_team, op) for op in casa_away), default=0.0)
        # Que esten los dos en el historico no dice en que liga juegan HOY: el
        # Mallorca y Las Palmas tienen anos de LaLiga detras, pero en 26/27 los
        # dos estan en Segunda (J12, P12). Pesa primero la temporada en curso.
        actuales = {
            str(row.get(field, "")).strip()
            for row in _season_rows(rows, _league_season_code_for(clave))
            for field in ("HomeTeam", "AwayTeam")
            if str(row.get(field, "")).strip()
        }
        en_curso = any(op in actuales for op in casa_home) and any(op in actuales for op in casa_away)
        candidates.append((1 if en_curso else 0, home_score + away_score, _canonical_league_key(league_key)))
    if not candidates:
        return ""
    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return candidates[0][2]


def _competicion_desde_las_cuotas(
    match: dict, raw_matches: list[dict]
) -> str:
    """La competicion que dice el proveedor de cuotas para ESTE partido.

    Es el unico que la sabe de verdad: "Porto - Manchester City" viene marcado
    como soccer_uefa_champs_league. El boleto solo trae "OPORTO - MAN.CITY", y
    de ahi no se puede deducir -deducirla de la liga de uno de los dos equipos
    es lo que etiquetaba este partido como Premier League-.

    Se empareja por los dos equipos a la vez y por la hora: cada nombre por
    separado es ambiguo, pero la pareja mas el horario no lo es.
    """
    kickoff = _parse_iso_datetime(str(match.get("kickoff", "")).strip())
    local = str(match.get("local", "")).strip()
    visitante = str(match.get("visitante", "")).strip()
    if not kickoff or not local or not visitante:
        return ""
    mejor, mejor_nota = "", 0.0
    for item in raw_matches or []:
        clave = _canonical_league_key(str(item.get("sport_key", "")).strip())
        if not clave:
            continue
        hora = _parse_iso_datetime(str(item.get("commence_time", "")).strip())
        if not hora or abs((hora - kickoff).total_seconds()) > 6 * 3600:
            continue
        rival_casa = str(item.get("home_team", ""))
        rival_fuera = str(item.get("away_team", ""))
        casa = _team_similarity_score(local, rival_casa)
        fuera = _team_similarity_score(visitante, rival_fuera)
        # Por parecido o por identidad: "PSG" y "Paris Saint Germain" no se
        # parecen en letras, pero son el mismo club.
        vale_casa = casa >= 0.5 or _es_el_mismo_club(local, rival_casa)
        vale_fuera = fuera >= 0.5 or _es_el_mismo_club(visitante, rival_fuera)
        if not (vale_casa and vale_fuera):
            continue
        nota = casa + fuera + (1.0 if _es_el_mismo_club(local, rival_casa) else 0.0)
        if nota > mejor_nota:
            mejor, mejor_nota = clave, nota
    return mejor


def _bootstrap_quiniela_placeholder(
    match: dict,
    raw_matches: list[dict],
    team_contexts: dict,
    histories: dict,
) -> None:
    home_team = str(match.get("local", "")).strip()
    away_team = str(match.get("visitante", "")).strip()
    if not home_team or not away_team:
        return

    # Lo primero, porque es lo unico que conoce la competicion real del partido.
    competicion = _competicion_desde_las_cuotas(match, raw_matches)
    if competicion:
        anterior = _canonical_league_key(match.get("league", ""))
        if anterior != competicion:
            print(
                f"[liga] {home_team} - {away_team}: {competicion} segun el feed de "
                f"cuotas (antes {anterior or 'sin liga'})"
            )
        match["league"] = competicion
        match["league_name"] = _league_display_name(competicion)
        match["league_id"] = _sportsdb_league_id_for_key(competicion)
        match["league_source"] = "feed-de-cuotas"
        match["dynamic_league"] = False

    history_inferred_league = _infer_league_from_histories(
        home_team,
        away_team,
        histories,
    )
    # "BARCELONA" y "Real Madrid" -el nombre canonizado, sin la marca (F)-
    # estan los dos en el historico de LaLiga masculina. En la J11 el
    # BARCELONA (F)-R.MADRID (F) salia de aqui como LaLiga (id 4335), la guarda
    # de categoria lo descartaba despues y el partido se quedaba sin liga, sin
    # tabla y sin temporada pasada. Una liga masculina no se deduce para un
    # cruce femenino.
    if (
        history_inferred_league
        and _categoria_del_partido(match) == "female"
        and not _parece_femenino(
            history_inferred_league, _league_display_name(history_inferred_league)
        )
    ):
        print(
            f"[categoria] {home_team} vs {away_team}: historico de "
            f"{history_inferred_league!r} ignorado (no es femenino)"
        )
        match.setdefault("league_descartada", history_inferred_league)
        history_inferred_league = ""
    current_league = _canonical_league_key(match.get("league", ""))
    if history_inferred_league and (
        not current_league
        or current_league == "league_unresolved"
        or str(match.get("league", "")).startswith("sportsdb_")
        # Una deduccion propia de un ciclo anterior se rehace: la de antes podia
        # ser la de otra temporada (Mallorca-Las Palmas en LaLiga, J12).
        or (
            match.get("league_source") == "history-team-membership"
            and history_inferred_league != current_league
        )
    ):
        if current_league and current_league != history_inferred_league:
            print(
                f"[liga] {home_team} - {away_team}: {history_inferred_league} por el "
                f"historico de la temporada en curso (antes {current_league})"
            )
        match["league"] = history_inferred_league
        match["league_name"] = _league_display_name(history_inferred_league)
        match["league_id"] = _sportsdb_league_id_for_key(history_inferred_league)
        match["league_source"] = "history-team-membership"
        match["dynamic_league"] = False
    league_country_hint = LEAGUE_COUNTRY_HINTS.get(
        _canonical_league_key(match.get("league", "")),
    )

    # El contexto de equipo se guarda por nombre y se comparte entre partidos.
    # Con el nombre canonizado -"Valencia"- el cruce femenino se quedaba con el
    # contexto del masculino: misma clave, mismas noticias. El del boleto lleva
    # la marca de categoria y le da entrada propia.
    nombre_local = _nombre_para_el_proveedor(match, "local") or home_team
    nombre_visitante = _nombre_para_el_proveedor(match, "visitante") or away_team

    home_context = team_contexts.get(nombre_local)
    if not home_context:
        home_context = _enrich_team(
            nombre_local, _guess_country_hint(home_team, league_country_hint)
        )
        team_contexts[nombre_local] = home_context
    elif league_country_hint:
        home_context["profile"] = fetch_team_profile(nombre_local, league_country_hint)
    away_context = team_contexts.get(nombre_visitante)
    if not away_context:
        away_context = _enrich_team(
            nombre_visitante, _guess_country_hint(away_team, league_country_hint)
        )
        team_contexts[nombre_visitante] = away_context
    elif league_country_hint:
        away_context["profile"] = fetch_team_profile(nombre_visitante, league_country_hint)

    home_profile = _repair_profile_location(
        home_team,
        (home_context or {}).get("profile", {}),
        _guess_country_hint(home_team, league_country_hint or PAIS_DE_LA_LIGA.get(_canonical_league_key(match.get("league", "")))),
    )
    away_profile = _repair_profile_location(
        away_team,
        (away_context or {}).get("profile", {}),
        _guess_country_hint(away_team, league_country_hint or PAIS_DE_LA_LIGA.get(_canonical_league_key(match.get("league", "")))),
    )
    match.setdefault("home_team_context", {})["profile"] = home_profile
    match.setdefault("away_team_context", {})["profile"] = away_profile
    match["home_team_context"].setdefault("news", (home_context or {}).get("news", {}).get("items", []))
    match["away_team_context"].setdefault("news", (away_context or {}).get("news", {}).get("items", []))
    match["home_team_context"].setdefault("signals", (home_context or {}).get("news", {}).get("signals", {}))
    match["away_team_context"].setdefault("signals", (away_context or {}).get("news", {}).get("signals", {}))
    match["home_team_context"].setdefault(
        "rotation_risk",
        _rotation_risk((home_context or {}).get("news", {}).get("signals", {})),
    )
    match["away_team_context"].setdefault(
        "rotation_risk",
        _rotation_risk((away_context or {}).get("news", {}).get("signals", {})),
    )
    match["home_team_context"].setdefault("focus_news", {"items": [], "signals": {}})
    match["away_team_context"].setdefault("focus_news", {"items": [], "signals": {}})
    match["home_team_context"].setdefault("media_news", {"items": [], "signals": {}})
    match["away_team_context"].setdefault("media_news", {"items": [], "signals": {}})
    match["home_team_context"].setdefault("official_site", {"website": "", "items": []})
    match["away_team_context"].setdefault("official_site", {"website": "", "items": []})
    match["home_team_context"].setdefault(
        "season_transition_news", {"items": [], "coverage": "none"}
    )
    match["away_team_context"].setdefault(
        "season_transition_news", {"items": [], "coverage": "none"}
    )

    # La categoria la manda el boleto, no el proveedor. Buscar "R.MADRID (F)" en
    # TheSportsDB devuelve tranquilamente el primer equipo masculino, con su liga
    # y su clasificacion detras. Si la quiniela dice femenino, todo lo que venga
    # resuelto como masculino se descarta: mejor un partido sin contexto que un
    # partido con el contexto de otro equipo.
    categoria = _categoria_del_partido(match)
    if categoria:
        match["gender"] = categoria

    home_team_api = fetch_the_sportsdb_team(
        _nombre_para_el_proveedor(match, "local"), league_country_hint
    )
    away_team_api = fetch_the_sportsdb_team(
        _nombre_para_el_proveedor(match, "visitante"), league_country_hint
    )

    if categoria == "female":
        descartes = []
        if home_team_api and not _ficha_es_femenina(home_team_api):
            descartes.append(f"local={home_team_api.get('strTeam', '') or home_team}")
            home_team_api = {}
        if away_team_api and not _ficha_es_femenina(away_team_api):
            descartes.append(f"visitante={away_team_api.get('strTeam', '') or away_team}")
            away_team_api = {}
        if descartes:
            print(
                f"[categoria] {home_team} vs {away_team}: ficha masculina "
                f"descartada ({', '.join(descartes)})"
            )
            match["gender_mismatch"] = descartes

    # La "liga" de la ficha de una seleccion es el Mundial: no vale para
    # etiquetar un partido de Nations League (J10: REP.CHECA-INGLATERRA).
    fichas_de_liga = () if _es_partido_de_selecciones(match) else (home_team_api, away_team_api)
    inferred_league = match.get("league", "") or _dynamic_league_key_from_sportsdb(*fichas_de_liga)
    kickoff = str(match.get("kickoff", "")).strip()
    sportsdb_event = _resolve_sportsdb_event(home_team, away_team, kickoff, home_team_api, away_team_api) or {}
    event_league_id = str(sportsdb_event.get("idLeague", "")).strip()
    home_team_api = _event_team_api_if_better(
        home_team, home_team_api, sportsdb_event.get("strHomeTeam", ""), event_league_id, league_country_hint
    )
    away_team_api = _event_team_api_if_better(
        away_team, away_team_api, sportsdb_event.get("strAwayTeam", ""), event_league_id, league_country_hint
    )
    if not kickoff:
        kickoff = _sportsdb_event_kickoff(sportsdb_event)
        if kickoff:
            match["kickoff"] = kickoff
    if not match.get("league") and inferred_league:
        match["league"] = inferred_league
    if not match.get("league"):
        match["league"] = _dynamic_league_key_from_sportsdb(sportsdb_event, *fichas_de_liga)
    if _es_partido_de_selecciones(match) and not str(sportsdb_event.get("idEvent", "")).strip():
        # Dos selecciones comparten "liga" en su ficha (el Mundial): no dice
        # nada de este partido. La liga se queda la que diga el mercado.
        _apply_dynamic_league_metadata(match, sportsdb_event)
    else:
        _apply_dynamic_league_metadata(match, sportsdb_event, home_team_api, away_team_api)
    if match.get("dynamic_league"):
        sportsdb_home_profile = _sportsdb_location_profile(home_team, home_team_api, sportsdb_event)
        sportsdb_away_profile = _sportsdb_location_profile(away_team, away_team_api, sportsdb_event)
        if sportsdb_home_profile:
            home_profile = sportsdb_home_profile
            match["home_team_context"]["profile"] = home_profile
            _cache_set(TEAM_PROFILE_CACHE, home_team, home_profile)
        if sportsdb_away_profile:
            away_profile = sportsdb_away_profile
            match["away_team_context"]["profile"] = away_profile
            _cache_set(TEAM_PROFILE_CACHE, away_team, away_profile)

    league_key = str(match.get("league", "")).strip()
    if not league_key or league_key == "league_unresolved":
        home_lower = home_team.lower()
        away_lower = away_team.lower()
        # La marca (F) va en el nombre del boleto (local_lae), no en el
        # canonizado: mirando solo "BARCELONA" y "Real Madrid" este cruce no se
        # reconocia como femenino y se quedaba en "Liga no resuelta". Las
        # selecciones femeninas no juegan Liga F.
        is_female = (
            categoria == "female"
            or any(x in home_lower or x in away_lower for x in ["(f)", "women", "femenino", "femení", "femeni"])
        ) and not _es_partido_de_selecciones(match)
        if is_female:
            # En su forma canonica: escrito "5106" a secas, este partido no
            # comparte historico con los otros de su misma liga -se lo trae
            # aparte y lo cachea aparte-, y se quedaba sin H2H mientras los de
            # al lado si lo tenian.
            league_key = _canonical_league_key("5106")
            match["league"] = league_key
            match["league_name"] = _league_display_name(league_key)
            # Sin esto se quedaba el id de la liga descartada (4335, LaLiga).
            match["league_id"] = _sportsdb_league_id_for_key(league_key)
            match["dynamic_league"] = False
            match["league_source"] = "quiniela-placeholder-inferred"
        else:
            league_key = "league_unresolved"
            match["league"] = league_key
            match["league_name"] = "Liga no resuelta"
            match["dynamic_league"] = True
            match["league_source"] = "quiniela-placeholder"
    if categoria == "female":
        try:
            if _corregir_competicion_femenina(match):
                league_key = match["league"]
        except Exception as exc:  # contraste: nunca tumba el partido
            print(f"[espn] competicion {home_team} - {away_team}: {exc}")
    if league_key not in histories:
        histories[league_key] = fetch_league_history(league_key)
    league_history = histories.get(league_key, [])
    kickoff_dt = _parse_iso_datetime(match.get("kickoff", ""))
    season_code = _league_season_code_for(
        league_key,
        kickoff_dt or datetime.now(timezone.utc),
    )
    season_history = _season_rows(league_history, season_code)
    completed_history = _completed_rows_before_kickoff(season_history, kickoff_dt)
    all_completed_history = _completed_rows_before_kickoff(league_history, kickoff_dt)
    current_table_snapshot = _table_snapshot(completed_history)
    # En un cruce femenino el historico sale del mismo proveedor que resolvio la
    # ficha, asi que el nombre exacto ya lo tenemos: buscarlo por parecido
    # confundia "R.MADRID (F)" con la Real Sociedad y "AT.MADRID (F)" con el
    # Athletic. Para el resto se mantiene la busqueda de siempre, porque ahi el
    # historico viene de otra fuente con otros nombres.
    #
    # OJO: si TheSportsDB no encontro ficha femenina (home_team_api vacio),
    # el nombre cae al nombre LAE ("SEVILLA (F)"). En ese caso NO se puede usar
    # exacto=True porque "SEVILLA (F)" nunca coincide con "Sevilla Women": hay
    # que usar el comparador fuzzy que ya sabe quitar la marca femenina.
    # exacto solo aplica cuando TENEMOS el nombre oficial del proveedor.
    nombre_hist_local = home_team
    nombre_hist_visitante = away_team
    tiene_api_local = bool(str((home_team_api or {}).get("strTeam") or "").strip())
    tiene_api_visitante = bool(str((away_team_api or {}).get("strTeam") or "").strip())
    if categoria == "female":
        # Sin ficha femenina, el nombre del boleto ("BARCELONA (F)"), que es el
        # que dice el comentario de arriba. El canonizado ("BARCELONA") es el
        # del primer equipo: con el, la forma, la tabla y el H2H salian de
        # LaLiga masculina en cuanto el partido tenia liga (J11, P11).
        nombre_hist_local = (
            str(home_team_api["strTeam"]).strip()
            if tiene_api_local
            else (_nombre_para_el_proveedor(match, "local") or home_team)
        )
        nombre_hist_visitante = (
            str(away_team_api["strTeam"]).strip()
            if tiene_api_visitante
            else (_nombre_para_el_proveedor(match, "visitante") or away_team)
        )

    home_history, away_history, h2h_history = _resolve_domestic_histories_and_h2h(
        home_team=nombre_hist_local,
        away_team=nombre_hist_visitante,
        league_key=league_key,
        histories=histories,
        home_team_api=home_team_api,
        away_team_api=away_team_api,
        kickoff_dt=kickoff_dt,
        home_ctx_kwargs={
            "filas_de_su_categoria": True,
            "exacto": categoria == "female" and tiene_api_local,
            "umbral": 0.6 if (categoria == "female" and not tiene_api_local) else 0.33,
            "exigir_mismo_club": True,
        },
        away_ctx_kwargs={
            "filas_de_su_categoria": True,
            "exacto": categoria == "female" and tiene_api_visitante,
            "umbral": 0.6 if (categoria == "female" and not tiene_api_visitante) else 0.33,
            "exigir_mismo_club": True,
        },
    )
    if not h2h_history:
        h2h_history = _head_to_head_metrics(
            all_completed_history,
            home_history.get("resolved_name", home_team),
            away_history.get("resolved_name", away_team),
            last_n=H2H_LAST_N,
        )
    home_resolved_name = home_history.get("resolved_name", home_team)
    away_resolved_name = away_history.get("resolved_name", away_team)
    home_rest_days = _days_since_last_match(league_history, home_resolved_name, kickoff_dt, season_code)
    away_rest_days = _days_since_last_match(league_history, away_resolved_name, kickoff_dt, season_code)
    home_recent_matches = _matches_in_recent_days(
        league_history, home_resolved_name, kickoff_dt, 14, season_code
    )
    away_recent_matches = _matches_in_recent_days(
        league_history, away_resolved_name, kickoff_dt, 14, season_code
    )

    home_feed_upcoming = _upcoming_feed_fixtures(
        raw_matches,
        home_team,
        kickoff_dt,
        league_key,
        current_table_snapshot,
        season_history,
    )
    away_feed_upcoming = _upcoming_feed_fixtures(
        raw_matches,
        away_team,
        kickoff_dt,
        league_key,
        current_table_snapshot,
        season_history,
    )
    home_schedule_upcoming = _upcoming_team_fixtures(
        season_history,
        home_resolved_name,
        kickoff_dt,
        current_table_snapshot,
        season_code=season_code,
    )
    away_schedule_upcoming = _upcoming_team_fixtures(
        season_history,
        away_resolved_name,
        kickoff_dt,
        current_table_snapshot,
        season_code=season_code,
    )
    home_espn_upcoming = fetch_espn_team_fixtures(
        home_team,
        str(home_team_api.get("idESPN", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history,
    )
    away_espn_upcoming = fetch_espn_team_fixtures(
        away_team,
        str(away_team_api.get("idESPN", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history,
    )
    home_sportsdb_next_upcoming = _upcoming_sportsdb_next_fixtures(
        home_team,
        str(home_team_api.get("idTeam", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history,
    )
    away_sportsdb_next_upcoming = _upcoming_sportsdb_next_fixtures(
        away_team,
        str(away_team_api.get("idTeam", "")).strip(),
        kickoff_dt,
        current_table_snapshot,
        season_history,
    )
    if sportsdb_event:
        home_round_upcoming = _upcoming_round_fixtures(
            home_team,
            kickoff_dt,
            sportsdb_event,
            current_table_snapshot,
            season_history,
        )
        away_round_upcoming = _upcoming_round_fixtures(
            away_team,
            kickoff_dt,
            sportsdb_event,
            current_table_snapshot,
            season_history,
        )
    else:
        home_round_upcoming = []
        away_round_upcoming = []

    home_upcoming = _merge_upcoming_fixtures(
        home_sportsdb_next_upcoming,
        home_round_upcoming,
        home_feed_upcoming,
        home_schedule_upcoming,
        home_espn_upcoming,
    )
    away_upcoming = _merge_upcoming_fixtures(
        away_sportsdb_next_upcoming,
        away_round_upcoming,
        away_feed_upcoming,
        away_schedule_upcoming,
        away_espn_upcoming,
    )
    home_relegation = _relegation_context(league_key, current_table_snapshot, home_resolved_name)
    away_relegation = _relegation_context(league_key, current_table_snapshot, away_resolved_name)
    season_competitive_context = _season_competitive_context(
        league_key,
        current_table_snapshot,
        home_resolved_name,
        away_resolved_name,
        kickoff_dt,
    )
    home_future_difficulty = _future_schedule_difficulty(home_upcoming)
    away_future_difficulty = _future_schedule_difficulty(away_upcoming)
    home_rotation_context = _rotation_context_from_upcoming(
        home_team,
        home_upcoming,
        match.get("kickoff", ""),
        ((match.get("home_team_context") or {}).get("focus_news") or {}).get("signals", {}),
    )
    away_rotation_context = _rotation_context_from_upcoming(
        away_team,
        away_upcoming,
        match.get("kickoff", ""),
        ((match.get("away_team_context") or {}).get("focus_news") or {}).get("signals", {}),
    )

    travel_context = _build_travel_context(home_profile, away_profile, league_key)
    travel_distance_km = travel_context.get("distance_km")
    weather = fetch_weather_context(home_profile, match.get("kickoff", ""))
    home_fatigue_index = _fatigue_index(home_rest_days, home_recent_matches, 0.0)
    away_fatigue_index = _fatigue_index(away_rest_days, away_recent_matches, travel_distance_km)
    home_pressure_index = _pressure_index(home_history.get("table", {}), home_relegation, home_future_difficulty)
    away_pressure_index = _pressure_index(away_history.get("table", {}), away_relegation, away_future_difficulty)

    official_percent = (match.get("official_quiniela_percentages") or {}).copy()
    market_context = match.setdefault("market_context", {})
    if _has_nonempty_percentages(official_percent):
        market_context["official_percent"] = official_percent
    if (
        _has_nonempty_percentages(official_percent)
        and not match.get("odds")
        and str(market_context.get("source") or "") != "odds"
    ):
        match.setdefault("market_context", {})["normalized_percent"] = (
            match.get("official_quiniela_percentages") or {}
        ).copy()
        market_context["source"] = "lae_official"
    match["travel_context"] = travel_context
    match["weather_context"] = weather
    match["history_context"] = {
        "supported": bool(league_history),
        "updated_at": _now_iso(),
        # La categoria y la liga viajan DENTRO del historico, no solo en el
        # partido. El backend se niega a servir un historico femenino que no
        # venga marcado como tal -y hace bien: es lo que impide colar la tabla
        # del primer equipo en un cruce de Liga F-, pero lo busca aqui. Sin
        # esto, el worker resolvia bien la Liga F y el dato se tiraba igual al
        # llegar, asi que el usuario seguia viendo la pestaña vacia.
        "gender": _categoria_publicable(match),
        "league": match.get("league_name") or match.get("league") or "",
        "table_quality": _table_quality_snapshot(
            current_table_snapshot,
            home_resolved_name,
            away_resolved_name,
            league_key,
        ),
        "home": home_history,
        "away": away_history,
        "head_to_head": h2h_history,
    }
    match["competition_context"] = {
        "season_code": season_code,
        "home_relegation": home_relegation,
        "away_relegation": away_relegation,
        "season_context_phase": season_competitive_context.get("season_context_phase", {}),
        "home_objective": season_competitive_context.get("home_objective", {}),
        "away_objective": season_competitive_context.get("away_objective", {}),
        "direct_rivalry": season_competitive_context.get("direct_rivalry", {}),
        "competitive_stakes_label": season_competitive_context.get("competitive_stakes_label", ""),
        "table_reliability": season_competitive_context.get("table_reliability", {}),
        "season_preview": season_competitive_context.get("season_preview", {}),
        "home_rotation_context": home_rotation_context,
        "away_rotation_context": away_rotation_context,
        "home_upcoming": home_upcoming,
        "away_upcoming": away_upcoming,
        "home_future_difficulty": home_future_difficulty,
        "away_future_difficulty": away_future_difficulty,
    }
    match["schedule_context"] = {
        "home": {
            "days_since_last_match": home_rest_days,
            "matches_last_14_days": home_recent_matches,
            "fatigue": _fatigue_rating(home_rest_days, home_recent_matches),
            "fatigue_index": home_fatigue_index,
        },
        "away": {
            "days_since_last_match": away_rest_days,
            "matches_last_14_days": away_recent_matches,
            "fatigue": _fatigue_rating(away_rest_days, away_recent_matches),
            "fatigue_index": away_fatigue_index,
        },
    }
    match["analytics_context"] = {
        "home_pressure_index": home_pressure_index,
        "away_pressure_index": away_pressure_index,
        "home_fatigue_index": home_fatigue_index,
        "away_fatigue_index": away_fatigue_index,
        "home_elo": home_history.get("elo_rating"),
        "away_elo": away_history.get("elo_rating"),
        "home_trend": home_history.get("streak", {}),
        "away_trend": away_history.get("streak", {}),
        "home_rolling": home_history.get("rolling", {}),
        "away_rolling": away_history.get("rolling", {}),
        "home_must_win_index": (
            season_competitive_context.get("home_objective", {}) or {}
        ).get("must_win_index", 0),
        "away_must_win_index": (
            season_competitive_context.get("away_objective", {}) or {}
        ).get("must_win_index", 0),
        "home_must_not_lose_index": (
            season_competitive_context.get("home_objective", {}) or {}
        ).get("must_not_lose_index", 0),
        "away_must_not_lose_index": (
            season_competitive_context.get("away_objective", {}) or {}
        ).get("must_not_lose_index", 0),
        "direct_rivalry_index": (
            season_competitive_context.get("direct_rivalry", {}) or {}
        ).get("direct_rivalry_index", 0),
        "home_objective_swing_if_win": (
            season_competitive_context.get("home_objective", {}) or {}
        ).get("objective_swing_if_win", 0),
        "home_objective_swing_if_lose": (
            season_competitive_context.get("home_objective", {}) or {}
        ).get("objective_swing_if_lose", 0),
        "away_objective_swing_if_win": (
            season_competitive_context.get("away_objective", {}) or {}
        ).get("objective_swing_if_win", 0),
        "away_objective_swing_if_lose": (
            season_competitive_context.get("away_objective", {}) or {}
        ).get("objective_swing_if_lose", 0),
    }
    match["_schedule_inputs"] = {
        "home_feed_upcoming": home_feed_upcoming,
        "away_feed_upcoming": away_feed_upcoming,
        "home_schedule_upcoming": home_schedule_upcoming,
        "away_schedule_upcoming": away_schedule_upcoming,
        "home_espn_upcoming": home_espn_upcoming,
        "away_espn_upcoming": away_espn_upcoming,
        "home_sportsdb_next_upcoming": home_sportsdb_next_upcoming,
        "away_sportsdb_next_upcoming": away_sportsdb_next_upcoming,
        "home_round_upcoming": home_round_upcoming,
        "away_round_upcoming": away_round_upcoming,
    }
    match.setdefault("match_news_context", {"items": [], "signals": {}})
    match.setdefault("structured_context", {})
    match.setdefault("match_signals", {})
    match["match_signals"].update(
        {
            "weather_risk": _weather_risk(weather),
            "travel_burden_away": _distance_bucket(travel_distance_km),
            "home_form_points_last_5": home_history.get("recent_all", {}).get("points"),
            "away_form_points_last_5": away_history.get("recent_all", {}).get("points"),
            "home_league_position": home_history.get("table", {}).get("position"),
            "away_league_position": away_history.get("table", {}).get("position"),
            "home_league_points": home_history.get("table", {}).get("points"),
            "away_league_points": away_history.get("table", {}).get("points"),
            "home_gap_to_drop": home_relegation.get("gap_to_drop_zone"),
            "away_gap_to_drop": away_relegation.get("gap_to_drop_zone"),
            "home_rest_days": home_rest_days,
            "away_rest_days": away_rest_days,
            "home_matches_last_14_days": home_recent_matches,
            "away_matches_last_14_days": away_recent_matches,
            "home_pressure_index": home_pressure_index.get("score"),
            "away_pressure_index": away_pressure_index.get("score"),
            "home_must_win_index": (season_competitive_context.get("home_objective", {}) or {}).get("must_win_index", 0),
            "away_must_win_index": (season_competitive_context.get("away_objective", {}) or {}).get("must_win_index", 0),
            "home_must_not_lose_index": (season_competitive_context.get("home_objective", {}) or {}).get("must_not_lose_index", 0),
            "away_must_not_lose_index": (season_competitive_context.get("away_objective", {}) or {}).get("must_not_lose_index", 0),
            "direct_rivalry_index": (season_competitive_context.get("direct_rivalry", {}) or {}).get("direct_rivalry_index", 0),
            "season_context_phase": (season_competitive_context.get("season_context_phase", {}) or {}).get("key", ""),
            "competitive_stakes_label": season_competitive_context.get("competitive_stakes_label", ""),
            "home_fatigue_index": home_fatigue_index.get("score"),
            "away_fatigue_index": away_fatigue_index.get("score"),
            "home_elo": home_history.get("elo_rating"),
            "away_elo": away_history.get("elo_rating"),
        }
    )


def _select_focus_match_indexes(matches: list[dict]) -> set[int]:
    ordered = sorted(range(len(matches)), key=lambda idx: _focus_sort_key(matches[idx]))
    return set(ordered[: max(0, FOCUS_MATCH_COUNT)])


def _backend_visible_matches(
    odds_matches: list[dict],
    tracked_quiniela_matches: list[dict],
) -> list[dict]:
    """Return the match list used by the backend prompt/context endpoints.

    The backend historically reads the top-level ``matches`` array. If we only
    put odds API matches there, official quiniela slots from dynamic leagues
    such as Finland/Norway stay hidden even when the worker enriched them under
    ``quiniela_*``. Put official quiniela matches first and then keep the wider
    odds universe as secondary context.
    """
    visible: list[dict] = []
    seen: set[str] = set()

    def add(match: dict) -> None:
        if not isinstance(match, dict):
            return
        key = str(match.get("match_key") or "").strip()
        if not key:
            slots = match.get("quiniela_slots") or []
            slot_key = ""
            if slots:
                first_slot = slots[0] or {}
                slot_key = f"j{first_slot.get('jornada')}p{first_slot.get('position')}"
            key = "|".join(
                [
                    str(match.get("league") or "").strip().lower(),
                    str(match.get("local") or "").strip().lower(),
                    str(match.get("visitante") or "").strip().lower(),
                    str(match.get("kickoff") or "").strip(),
                    slot_key,
                ]
            )
        if key in seen:
            return
        seen.add(key)
        visible.append(match)

    for item in tracked_quiniela_matches or []:
        add(item)
    for item in odds_matches or []:
        add(item)
    return visible


def build_snapshot(raw_matches: list) -> dict:
    # Normaliza claves de liga (p.ej. Segunda -> LaLiga2 en algunas fuentes)
    normalized_raw = []
    for item in raw_matches or []:
        if not isinstance(item, dict):
            continue
        cloned = dict(item)
        raw_key = str(cloned.get("sport_key", "")).strip()
        canonical = _canonical_league_key(raw_key)
        if canonical and canonical != raw_key:
            cloned["sport_key_raw"] = raw_key
            cloned["sport_key"] = canonical
        normalized_raw.append(cloned)
    raw_matches = normalized_raw

    country_hints = _team_country_hints(raw_matches)
    unique_teams = sorted(
        {
            str(item.get("home_team", "")).strip()
            for item in raw_matches
            if str(item.get("home_team", "")).strip()
        }
        | {
            str(item.get("away_team", "")).strip()
            for item in raw_matches
            if str(item.get("away_team", "")).strip()
        }
    )

    team_contexts = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(_enrich_team, team_name, country_hints.get(team_name)): team_name
            for team_name in unique_teams
        }
        for future, team_name in futures.items():
            try:
                team_contexts[team_name] = future.result()
            except Exception:
                team_contexts[team_name] = {
                    "profile": {"team": team_name},
                    "news": {"items": [], "signals": {}},
                }

    league_keys = sorted({_canonical_league_key(item.get("sport_key", "")) for item in raw_matches})
    league_team_names = {
        league_key: sorted(
            {
                str(item.get("home_team", "")).strip()
                for item in raw_matches
                if _canonical_league_key(item.get("sport_key", "")) == league_key
            }
            | {
                str(item.get("away_team", "")).strip()
                for item in raw_matches
                if _canonical_league_key(item.get("sport_key", "")) == league_key
            }
        )
        for league_key in league_keys
    }
    histories = {league_key: fetch_league_history(league_key) for league_key in league_keys}
    competition_headlines = {
        league_key: fetch_competition_headlines(
            league_key,
            league_teams=league_team_names.get(league_key, []),
            limit=6,
        )
        for league_key in league_keys
    }

    matches = []
    for item in raw_matches:
        league = _canonical_league_key(item.get("sport_key", ""))
        home_team = str(item.get("home_team", "")).strip()
        away_team = str(item.get("away_team", "")).strip()
        kickoff = str(item.get("commence_time", "")).strip()
        kickoff_dt = _parse_iso_datetime(kickoff)
        odds, bookmaker = _best_h2h(item.get("bookmakers") or [], home_team, away_team)
        odds_block = {
            "1": odds.get(home_team),
            "X": odds.get("Draw"),
            "2": odds.get(away_team),
        }

        home_context = team_contexts.get(
            home_team,
            {"profile": {"team": home_team}, "news": {"items": [], "signals": {}}},
        )
        away_context = team_contexts.get(
            away_team,
            {"profile": {"team": away_team}, "news": {"items": [], "signals": {}}},
        )
        home_profile = home_context.get("profile", {})
        away_profile = away_context.get("profile", {})
        home_news = home_context.get("news", {})
        away_news = away_context.get("news", {})

        league_history = histories.get(league, [])
        season_code = _league_season_code_for(
            league,
            kickoff_dt or datetime.now(timezone.utc),
        )
        season_history = _season_rows(league_history, season_code)
        completed_history = _completed_rows_before_kickoff(season_history, kickoff_dt)
        all_completed_history = _completed_rows_before_kickoff(league_history, kickoff_dt)
        current_table_snapshot = _table_snapshot(completed_history)
        league_country_hint = LEAGUE_COUNTRY_HINTS.get(_canonical_league_key(league))
        home_team_api = fetch_the_sportsdb_team(home_team, league_country_hint)
        away_team_api = fetch_the_sportsdb_team(away_team, league_country_hint)
        home_history, away_history, h2h_history = _resolve_domestic_histories_and_h2h(
            home_team=home_team,
            away_team=away_team,
            league_key=league,
            histories=histories,
            home_team_api=home_team_api,
            away_team_api=away_team_api,
            kickoff_dt=kickoff_dt,
        )
        if not h2h_history:
            h2h_history = _head_to_head_metrics(
                all_completed_history,
                home_history.get("resolved_name", home_team),
                away_history.get("resolved_name", away_team),
                last_n=H2H_LAST_N,
            )
        home_resolved_name = home_history.get("resolved_name", home_team)
        away_resolved_name = away_history.get("resolved_name", away_team)
        home_rest_days = _days_since_last_match(
            league_history, home_resolved_name, kickoff_dt, season_code
        )
        away_rest_days = _days_since_last_match(
            league_history, away_resolved_name, kickoff_dt, season_code
        )
        home_recent_matches = _matches_in_recent_days(
            league_history,
            home_resolved_name,
            kickoff_dt,
            14,
            season_code,
        )
        away_recent_matches = _matches_in_recent_days(
            league_history,
            away_resolved_name,
            kickoff_dt,
            14,
            season_code,
        )
        home_feed_upcoming = _upcoming_feed_fixtures(
            raw_matches,
            home_team,
            kickoff_dt,
            league,
            current_table_snapshot,
            season_history,
        )
        away_feed_upcoming = _upcoming_feed_fixtures(
            raw_matches,
            away_team,
            kickoff_dt,
            league,
            current_table_snapshot,
            season_history,
        )
        home_schedule_upcoming = _upcoming_team_fixtures(
            season_history,
            home_resolved_name,
            kickoff_dt,
            current_table_snapshot,
            season_code=season_code,
        )
        away_schedule_upcoming = _upcoming_team_fixtures(
            season_history,
            away_resolved_name,
            kickoff_dt,
            current_table_snapshot,
            season_code=season_code,
        )
        home_espn_upcoming = fetch_espn_team_fixtures(
            home_team,
            str(home_team_api.get("idESPN", "")).strip(),
            kickoff_dt,
            current_table_snapshot,
            season_history,
        )
        away_espn_upcoming = fetch_espn_team_fixtures(
            away_team,
            str(away_team_api.get("idESPN", "")).strip(),
            kickoff_dt,
            current_table_snapshot,
            season_history,
        )
        home_sportsdb_next_upcoming = _upcoming_sportsdb_next_fixtures(
            home_team,
            str(home_team_api.get("idTeam", "")).strip(),
            kickoff_dt,
            current_table_snapshot,
            season_history,
        )
        away_sportsdb_next_upcoming = _upcoming_sportsdb_next_fixtures(
            away_team,
            str(away_team_api.get("idTeam", "")).strip(),
            kickoff_dt,
            current_table_snapshot,
            season_history,
        )
        home_upcoming = _merge_upcoming_fixtures(
            home_sportsdb_next_upcoming,
            home_feed_upcoming,
            home_schedule_upcoming,
            home_espn_upcoming,
        )
        away_upcoming = _merge_upcoming_fixtures(
            away_sportsdb_next_upcoming,
            away_feed_upcoming,
            away_schedule_upcoming,
            away_espn_upcoming,
        )
        home_relegation = _relegation_context(league, current_table_snapshot, home_resolved_name)
        away_relegation = _relegation_context(league, current_table_snapshot, away_resolved_name)
        season_competitive_context = _season_competitive_context(
            league,
            current_table_snapshot,
            home_resolved_name,
            away_resolved_name,
            kickoff_dt,
        )
        home_future_difficulty = _future_schedule_difficulty(home_upcoming)
        away_future_difficulty = _future_schedule_difficulty(away_upcoming)
        home_rotation_context = _rotation_context_from_upcoming(
            home_team,
            home_upcoming,
            kickoff,
            home_news.get("signals", {}),
        )
        away_rotation_context = _rotation_context_from_upcoming(
            away_team,
            away_upcoming,
            kickoff,
            away_news.get("signals", {}),
        )

        travel_context = _build_travel_context(home_profile, away_profile, league)
        travel_distance_km = travel_context.get("distance_km")
        weather = fetch_weather_context(home_profile, kickoff)
        home_fatigue_index = _fatigue_index(home_rest_days, home_recent_matches, 0.0)
        away_fatigue_index = _fatigue_index(away_rest_days, away_recent_matches, travel_distance_km)
        home_pressure_index = _pressure_index(home_history.get("table", {}), home_relegation, home_future_difficulty)
        away_pressure_index = _pressure_index(away_history.get("table", {}), away_relegation, away_future_difficulty)
        match_key = _match_key(league, home_team, away_team, kickoff)

        matches.append(
            {
                "match_key": match_key,
                "league": league,
                "league_name": _league_display_name(league),
                "league_id": _sportsdb_league_id_for_key(league),
                "league_source": "odds-snapshot",
                "local": home_team,
                "visitante": away_team,
                "kickoff": kickoff,
                "bookmaker": bookmaker,
                "odds": odds_block,
                "market_context": _odds_probabilities(odds_block),
                "travel_context": travel_context,
                "weather_context": weather,
                "history_context": {
                    "supported": bool(league_history),
                    "updated_at": _now_iso(),
                    # Ver el comentario del otro sitio donde se arma esto: el
                    # backend busca la marca de categoria DENTRO del historico.
                    "gender": _categoria_por_nombre(home_team)
                    or _categoria_por_nombre(away_team)
                    or _categoria_por_competicion({"league": league})
                    or "",
                    "league": _league_display_name(league) or league or "",
                    "table_quality": _table_quality_snapshot(
                        current_table_snapshot,
                        home_resolved_name,
                        away_resolved_name,
                        league,
                    ),
                    "home": home_history,
                    "away": away_history,
                    "head_to_head": h2h_history,
                },
                "competition_context": {
                    "season_code": season_code,
                    "home_relegation": home_relegation,
                    "away_relegation": away_relegation,
                    "season_context_phase": season_competitive_context.get("season_context_phase", {}),
                    "home_objective": season_competitive_context.get("home_objective", {}),
                    "away_objective": season_competitive_context.get("away_objective", {}),
                    "direct_rivalry": season_competitive_context.get("direct_rivalry", {}),
                    "competitive_stakes_label": season_competitive_context.get("competitive_stakes_label", ""),
                    "table_reliability": season_competitive_context.get("table_reliability", {}),
                    "season_preview": season_competitive_context.get("season_preview", {}),
                    "home_rotation_context": home_rotation_context,
                    "away_rotation_context": away_rotation_context,
                    "home_upcoming": home_upcoming,
                    "away_upcoming": away_upcoming,
                    "home_future_difficulty": home_future_difficulty,
                    "away_future_difficulty": away_future_difficulty,
                },
                "schedule_context": {
                    "home": {
                        "days_since_last_match": home_rest_days,
                        "matches_last_14_days": home_recent_matches,
                        "fatigue": _fatigue_rating(home_rest_days, home_recent_matches),
                        "fatigue_index": home_fatigue_index,
                    },
                    "away": {
                        "days_since_last_match": away_rest_days,
                        "matches_last_14_days": away_recent_matches,
                        "fatigue": _fatigue_rating(away_rest_days, away_recent_matches),
                        "fatigue_index": away_fatigue_index,
                    },
                },
                "analytics_context": {
                    "home_pressure_index": home_pressure_index,
                    "away_pressure_index": away_pressure_index,
                    "home_fatigue_index": home_fatigue_index,
                    "away_fatigue_index": away_fatigue_index,
                    "home_elo": home_history.get("elo_rating"),
                    "away_elo": away_history.get("elo_rating"),
                    "home_trend": home_history.get("streak", {}),
                    "away_trend": away_history.get("streak", {}),
                    "home_rolling": home_history.get("rolling", {}),
                    "away_rolling": away_history.get("rolling", {}),
                    "home_must_win_index": (season_competitive_context.get("home_objective", {}) or {}).get("must_win_index", 0),
                    "away_must_win_index": (season_competitive_context.get("away_objective", {}) or {}).get("must_win_index", 0),
                    "home_must_not_lose_index": (season_competitive_context.get("home_objective", {}) or {}).get("must_not_lose_index", 0),
                    "away_must_not_lose_index": (season_competitive_context.get("away_objective", {}) or {}).get("must_not_lose_index", 0),
                    "direct_rivalry_index": (season_competitive_context.get("direct_rivalry", {}) or {}).get("direct_rivalry_index", 0),
                    "home_rotation_risk_index": home_rotation_context.get("score", 0),
                    "away_rotation_risk_index": away_rotation_context.get("score", 0),
                },
                "home_team_context": {
                    "profile": home_profile,
                    "news": home_news.get("items", []),
                    "signals": home_news.get("signals", {}),
                    "rotation_risk": _rotation_risk(home_news.get("signals", {})),
                    "focus_news": {"items": [], "signals": {}},
                    "media_news": {"items": [], "signals": {}},
                    "official_site": {"website": "", "items": []},
                    "season_transition_news": {"items": [], "coverage": "none"},
                },
                "away_team_context": {
                    "profile": away_profile,
                    "news": away_news.get("items", []),
                    "signals": away_news.get("signals", {}),
                    "rotation_risk": _rotation_risk(away_news.get("signals", {})),
                    "focus_news": {"items": [], "signals": {}},
                    "media_news": {"items": [], "signals": {}},
                    "official_site": {"website": "", "items": []},
                    "season_transition_news": {"items": [], "coverage": "none"},
                },
                "match_news_context": {"items": [], "signals": {}},
                "competition_headlines": competition_headlines.get(
                    league,
                    {"items": [], "source_health": []},
                ),
                "match_signals": {
                    "weather_risk": _weather_risk(weather),
                    "travel_burden_away": _distance_bucket(travel_distance_km),
                    "injury_attention_home": home_news.get("signals", {}).get("injury_count", 0),
                    "injury_attention_away": away_news.get("signals", {}).get("injury_count", 0),
                    "europe_attention_home": home_news.get("signals", {}).get("europe_count", 0),
                    "europe_attention_away": away_news.get("signals", {}).get("europe_count", 0),
                    "discipline_attention_home": home_news.get("signals", {}).get("discipline_count", 0),
                    "discipline_attention_away": away_news.get("signals", {}).get("discipline_count", 0),
                    "home_form_points_last_5": home_history.get("recent_all", {}).get("points"),
                    "away_form_points_last_5": away_history.get("recent_all", {}).get("points"),
                    "home_league_position": home_history.get("table", {}).get("position"),
                    "away_league_position": away_history.get("table", {}).get("position"),
                    "home_league_points": home_history.get("table", {}).get("points"),
                    "away_league_points": away_history.get("table", {}).get("points"),
                    "home_gap_to_drop": home_relegation.get("gap_to_drop_zone"),
                    "away_gap_to_drop": away_relegation.get("gap_to_drop_zone"),
                    "home_rest_days": home_rest_days,
                    "away_rest_days": away_rest_days,
                    "home_matches_last_14_days": home_recent_matches,
                    "away_matches_last_14_days": away_recent_matches,
                    "home_pressure_index": home_pressure_index.get("score"),
                    "away_pressure_index": away_pressure_index.get("score"),
                    "home_must_win_index": (season_competitive_context.get("home_objective", {}) or {}).get("must_win_index", 0),
                    "away_must_win_index": (season_competitive_context.get("away_objective", {}) or {}).get("must_win_index", 0),
                    "home_must_not_lose_index": (season_competitive_context.get("home_objective", {}) or {}).get("must_not_lose_index", 0),
                    "away_must_not_lose_index": (season_competitive_context.get("away_objective", {}) or {}).get("must_not_lose_index", 0),
                    "direct_rivalry_index": (season_competitive_context.get("direct_rivalry", {}) or {}).get("direct_rivalry_index", 0),
                    "season_context_phase": (season_competitive_context.get("season_context_phase", {}) or {}).get("key", ""),
                    "competitive_stakes_label": season_competitive_context.get("competitive_stakes_label", ""),
                    "home_rotation_risk_index": home_rotation_context.get("score", 0),
                    "away_rotation_risk_index": away_rotation_context.get("score", 0),
                    "home_fatigue_index": home_fatigue_index.get("score"),
                    "away_fatigue_index": away_fatigue_index.get("score"),
                    "home_elo": home_history.get("elo_rating"),
                    "away_elo": away_history.get("elo_rating"),
                },
                "quiniela_slots": [],
                "quiniela_focus": False,
                "quiniela_tracked": False,
                "structured_context": {},
                "focus_digest": [],
                "focus_ai_briefing": {},
                "_schedule_inputs": {
                    "home_feed_upcoming": home_feed_upcoming,
                    "away_feed_upcoming": away_feed_upcoming,
                    "home_schedule_upcoming": home_schedule_upcoming,
                    "away_schedule_upcoming": away_schedule_upcoming,
                    "home_espn_upcoming": home_espn_upcoming,
                    "away_espn_upcoming": away_espn_upcoming,
                    "home_sportsdb_next_upcoming": home_sportsdb_next_upcoming,
                    "away_sportsdb_next_upcoming": away_sportsdb_next_upcoming,
                },
                "notes": [
                    f"bookmaker={bookmaker}" if bookmaker else "",
                    f"id={item.get('id', '')}",
                    f"source={DATA_URL}",
                ],
            }
        )

    quiniela_jornadas, quiniela_all_keys, quiniela_current_keys = build_quiniela_jornadas(matches)
    if not quiniela_jornadas:
        focus_indexes = _select_focus_match_indexes(matches)
        fallback_matches = []
        quiniela_all_keys = set()
        quiniela_current_keys = set()
        for position, idx in enumerate(focus_indexes, start=1):
            match = matches[idx]
            match.setdefault("quiniela_slots", []).append(
                {"jornada": 0, "position": position, "pleno15": position == 15}
            )
            match_key = match.get("match_key", "")
            if match_key:
                quiniela_all_keys.add(match_key)
                quiniela_current_keys.add(match_key)
            fallback_matches.append(match)
        if fallback_matches:
            quiniela_jornadas = [
                {
                    "jornada": 0,
                    "label": "Seleccion automatica",
                    "source": "Fallback interno",
                    "source_url": "",
                    "kickoff_from": fallback_matches[0].get("kickoff", ""),
                    "kickoff_to": fallback_matches[-1].get("kickoff", ""),
                    "matches": fallback_matches,
                    "unmatched_slots": [],
                }
            ]

    tracked_matches = []
    quiniela_focus_matches = []
    for match in matches:
        match_key = match.get("match_key", "")
        is_tracked = match_key in quiniela_all_keys
        is_focus = match_key in quiniela_current_keys
        match["quiniela_tracked"] = is_tracked
        match["quiniela_focus"] = is_focus
        if is_tracked:
            _enrich_quiniela_match(match)
            tracked_matches.append(match)
            if is_focus:
                quiniela_focus_matches.append(match)

    if quiniela_jornadas:
        # Antes del bootstrap: un partido sin hora se enriquece a ciegas (sin
        # descanso, meteo ni proximos) y el contraste con ESPN de despues se lo
        # salta entero. Le pasaba a la Liga F de la J11 al pasar a jornada en
        # curso.
        if ESPN_ENABLED:
            for jornada in quiniela_jornadas:
                ventana = _ventana_de_la_jornada(jornada)
                for match in jornada.get("matches", []):
                    if str(match.get("kickoff") or "").strip():
                        continue
                    try:
                        cambios_hora = _kickoff_de_espn_si_falta(match, ventana)
                    except Exception as exc:  # contraste: nunca tumba el ciclo
                        cambios_hora = []
                        print(f"[espn] hora {match.get('local','')} - {match.get('visitante','')}: {exc}")
                    if cambios_hora:
                        print(f"[espn] {match.get('local','')} - {match.get('visitante','')}: " + "; ".join(cambios_hora))
                    elif not str(match.get("kickoff") or "").strip():
                        print(
                            f"[espn] {match.get('local','')} - {match.get('visitante','')}: "
                            "sin hora y sin cruce en ESPN; sin descanso, meteo ni proximos"
                        )
        for jornada in quiniela_jornadas:
            for match in jornada.get("matches", []):
                competition_context = match.get("competition_context") or {}
                needs_bootstrap = (
                    _needs_dynamic_league_revalidation(match)
                    or _active_context_refresh_due(match)
                    or _cup_history_needs_domestic_fill(match)
                    or
                    not match.get("league")
                    or not match.get("kickoff")
                    or not competition_context.get("home_upcoming")
                    or not competition_context.get("away_upcoming")
                )
                if needs_bootstrap:
                    _bootstrap_quiniela_placeholder(match, raw_matches, team_contexts, histories)
        for jornada in quiniela_jornadas:
            for match in jornada.get("matches", []):
                competition_context = match.get("competition_context") or {}
                home_upcoming = competition_context.get("home_upcoming") or []
                away_upcoming = competition_context.get("away_upcoming") or []
                missing_transition = not competition_context.get("season_transition")
                should_refresh = (
                    _needs_dynamic_league_revalidation(match)
                    or _active_context_refresh_due(match)
                    or
                    not match.get("focus_ai_briefing")
                    or (
                        match.get("league")
                        and match.get("kickoff")
                        and (
                            len(home_upcoming) < UPCOMING_FIXTURE_WINDOW
                            or len(away_upcoming) < UPCOMING_FIXTURE_WINDOW
                        )
                    )
                )
                if missing_transition:
                    _ensure_season_transition_context(match)
                elif should_refresh and match.get("league") and match.get("kickoff"):
                    _enrich_quiniela_match(match)
        ordered_tracked = []
        seen_keys = set()
        for jornada in quiniela_jornadas:
            resolved_matches = []
            for match in jornada.get("matches", []):
                match_key = match.get("match_key", "")
                if match_key and match_key not in seen_keys:
                    ordered_tracked.append(match)
                    seen_keys.add(match_key)
                resolved_matches.append(match)
            jornada["matches"] = resolved_matches
        tracked_matches = ordered_tracked
        current_jornada_num = _jornada_actual_de(quiniela_jornadas)
        quiniela_focus_matches = []
        for jornada in quiniela_jornadas:
            if jornada.get("jornada") != current_jornada_num:
                continue
            quiniela_focus_matches = list(jornada.get("matches", []))
            break
        _persist_quiniela_history(quiniela_jornadas)
        for jornada in quiniela_jornadas:
            for match in jornada.get("matches", []):
                competition_context = match.get("competition_context") or {}
                if (
                    _needs_dynamic_league_revalidation(match)
                    or _active_context_refresh_due(match)
                    or
                    not match.get("league")
                    or not match.get("kickoff")
                    or not competition_context.get("home_upcoming")
                    or not competition_context.get("away_upcoming")
                ):
                    _bootstrap_quiniela_placeholder(match, raw_matches, team_contexts, histories)
                competition_context = match.get("competition_context") or {}
                if (
                    match.get("league")
                    and match.get("kickoff")
                    and not match.get("focus_ai_briefing")
                ):
                    _enrich_quiniela_match(match)
                elif not competition_context.get("season_transition"):
                    _ensure_season_transition_context(match)
    # Un partido guardado conserva las noticias que se eligieron el dia que se
    # guardo. Los cruces sin cuotas no se vuelven a enriquecer nunca, asi que el
    # filtro de categoria hay que aplicarselo aqui o no les llega jamas.
    noticias_retiradas = 0
    tablas_retiradas = 0
    rumores_retirados = 0
    mercado_retirado = 0
    if ESPN_ENABLED:
        try:
            _cargar_jugadoras_liga_f()
        except Exception as exc:  # sin plantillas solo se pierde un filtro extra
            print(f"[categoria] plantillas Liga F: {exc}")
    for jornada in quiniela_jornadas:
        for match in jornada.get("matches", []):
            noticias_retiradas += _limpiar_noticias_de_otra_categoria(match)
            tablas_retiradas += _quitar_tablas_de_otra_liga(match)
            rumores_retirados += _quitar_rumores_caducados(match)
            try:
                mercado_retirado += _quitar_mercado_dudoso(match)
            except Exception as exc:  # un filtro de titulares no tumba el ciclo
                print(f"[mercado] {match.get('local','')} - {match.get('visitante','')}: {exc}")
            if ESPN_ENABLED:
                try:
                    cambios_rfef = _aplicar_primera_rfef(match)
                except Exception as exc:  # una liga menos no tumba el ciclo
                    cambios_rfef = []
                    print(f"[primera-rfef] {match.get('local','')} - {match.get('visitante','')}: {exc}")
                if cambios_rfef:
                    print(f"[primera-rfef] {match.get('local','')} - {match.get('visitante','')}: " + "; ".join(cambios_rfef))
                try:
                    cambios_espn = _aplicar_fuentes_espn(match)
                except Exception as exc:  # una fuente de contraste no puede tumbar el ciclo
                    cambios_espn = []
                    print(f"[espn] {match.get('local','')} - {match.get('visitante','')}: {exc}")
                if cambios_espn:
                    print(f"[espn] {match.get('local','')} - {match.get('visitante','')}: " + "; ".join(cambios_espn))
            try:
                proximos = _proximos_con_su_competicion(match)
            except Exception as exc:  # el calendario no puede tumbar el ciclo
                proximos = {}
                print(f"[proximos] {match.get('local','')} - {match.get('visitante','')}: {exc}")
            try:
                saneado = _sanear_partido(match)
            except Exception as exc:  # una barrera de calidad no tumba el ciclo
                saneado = []
                print(f"[calidad] {match.get('local','')} - {match.get('visitante','')}: {exc}")
            if saneado:
                print(f"[calidad] {match.get('local','')} - {match.get('visitante','')}: " + "; ".join(saneado))
            if any(proximos.values()):
                print(
                    f"[proximos] {match.get('local','')} - {match.get('visitante','')}: "
                    + ", ".join(f"{k}={v}" for k, v in proximos.items() if v)
                )
    con_actualidad = titulares_actuales = 0
    for jornada in quiniela_jornadas:
        for match in jornada.get("matches", []):
            try:
                nuevas = _anadir_actualidad(match)
            except Exception as exc:  # las noticias nunca tumban el ciclo
                LOGGER.warning(
                    "actualidad_fallo partido=%s-%s error=%s", match.get("local", ""), match.get("visitante", ""), exc
                )
                continue
            con_actualidad += bool(nuevas)
            titulares_actuales += nuevas
    LOGGER.info(
        "actualidad partidos=%s titulares=%s google_peticiones=%s google_429=%s google_omitidas=%s",
        con_actualidad, titulares_actuales, _RITMO_NOTICIAS.peticiones, _RITMO_NOTICIAS.rechazos,
        _RITMO_NOTICIAS.omitidas,
    )
    if tablas_retiradas:
        print(f"[tabla] {tablas_retiradas} clasificaciones de otra liga retiradas de partidos guardados")
    if rumores_retirados:
        print(f"[mercado] {rumores_retirados} rumores de fichaje caducados retirados de partidos guardados")
    if mercado_retirado:
        print(f"[mercado] {mercado_retirado} altas/salidas dudosas retiradas de partidos guardados")
    if noticias_retiradas:
        print(
            f"[categoria] {noticias_retiradas} titulares de otra categoria "
            "retirados de partidos ya guardados"
        )

    quiniela_integrity = _audit_quiniela_integrity(
        quiniela_jornadas,
        _safe_int(_eduardo_current_context().get("temporada")),
    )

    active_match_keys = set()
    for match in tracked_matches:
        structured_context = match.get("structured_context", {})
        match_key = structured_context.get("match_key") or match.get("match_key")
        if not match_key:
            continue
        active_match_keys.add(match_key)
        STRUCTURED_DB.setdefault("matches", {})[match_key] = {
            "league": match.get("league", ""),
            "local": match.get("local", ""),
            "visitante": match.get("visitante", ""),
            "kickoff": match.get("kickoff", ""),
            "quiniela_focus": match.get("quiniela_focus", False),
            "quiniela_tracked": match.get("quiniela_tracked", False),
            "quiniela_slots": match.get("quiniela_slots", []),
            "structured_context": structured_context,
            "referee_context": structured_context.get("referee_context", {}),
            "injury_context": structured_context.get("injury_context", {}),
            "event_context": structured_context.get("event_context", {}),
            "updated_at": structured_context.get("updated_at", _now_iso()),
        }
        STRUCTURED_DB.setdefault("teams", {})[match.get("local", "")] = {
            "team": match.get("local", ""),
            "injuries": structured_context.get("injury_context", {}).get("home_team", {}),
            "profile": match.get("home_team_context", {}).get("profile", {}),
            "updated_at": _now_iso(),
        }
        STRUCTURED_DB.setdefault("teams", {})[match.get("visitante", "")] = {
            "team": match.get("visitante", ""),
            "injuries": structured_context.get("injury_context", {}).get("away_team", {}),
            "profile": match.get("away_team_context", {}).get("profile", {}),
            "updated_at": _now_iso(),
        }
        referee_record = _structured_referee_record(
            structured_context.get("referee_context", {}),
            match,
        )
        if referee_record:
            STRUCTURED_DB.setdefault("referees", {})[referee_record["name"]] = referee_record

    _prune_structured_db(active_match_keys)
    STRUCTURED_DB.setdefault("meta", {})["last_snapshot_generated_at"] = _now_iso()
    STRUCTURED_DB.setdefault("meta", {})["active_focus_matches"] = len(active_match_keys)

    backend_matches = _backend_visible_matches(matches, tracked_matches)

    coverage = {
        "monitored_matches": len(matches),
        "odds_matches": len(matches),
        "backend_visible_matches": len(backend_matches),
        "focus_matches": len(quiniela_focus_matches),
        "tracked_quiniela_matches": len(tracked_matches),
        "quiniela_jornadas": len(quiniela_jornadas),
        "quiniela_current_jornada": _jornada_actual_de(quiniela_jornadas),
        # La ultima que Eduardo ha anunciado, se siga o no (la de arriba es la
        # ultima de las que se siguen).
        "quiniela_latest_announced_jornada": _safe_int((QUINIELA_HISTORY or {}).get("latest_announced_jornada")),
        "quiniela_latest_available_jornada": max(
            [jornada.get("jornada") for jornada in quiniela_jornadas if jornada.get("jornada") is not None],
            default=None,
        ),
        "quiniela_unmatched_slots": sum(
            len(jornada.get("unmatched_slots", [])) for jornada in quiniela_jornadas
        ),
        "quiniela_integrity_ok": bool(quiniela_integrity.get("ok")),
        "quiniela_integrity_mismatches": quiniela_integrity.get("mismatch_count", 0),
        "quiniela_integrity_slots": quiniela_integrity.get("checked_slots", 0),
        "teams": len(unique_teams),
        "news_language": NEWS_LANGUAGE,
        "news_country": NEWS_COUNTRY,
        "poll_seconds": POLL_SECONDS,
        "historical_leagues": len([key for key, rows in histories.items() if rows]),
        "weather_matches": sum(1 for match in matches if match.get("weather_context")),
        "travel_matches": sum(
            1
            for match in matches
            if (match.get("travel_context") or {}).get("distance_km") is not None
        ),
        "history_matches": sum(
            1
            for match in matches
            if (match.get("history_context") or {}).get("supported")
        ),
        "structured_focus_matches": len(active_match_keys),
        "structured_teams": len(STRUCTURED_DB.get("teams", {})),
        "structured_referees": len(STRUCTURED_DB.get("referees", {})),
        "focus_valid_tables": sum(
            1
            for match in quiniela_focus_matches
            if ((match.get("history_context") or {}).get("table_quality") or {}).get("valid")
        ),
        "focus_rosters_checked": sum(
            1
            for match in quiniela_focus_matches
            if _qualitative_context_status(match).get("roster_status")
            in {"confirmed_absences", "sources_checked_no_confirmed_absence"}
        ),
        "focus_rosters_checked_partial": sum(
            1
            for match in quiniela_focus_matches
            if _qualitative_context_status(match).get("roster_status") == "partial_verification"
        ),
        "focus_referees_confirmed": sum(
            1
            for match in quiniela_focus_matches
            if _qualitative_context_status(match).get("referee_confirmed")
        ),
        "focus_season_transition_covered": sum(
            1
            for match in quiniela_focus_matches
            if _safe_int(
                ((match.get("competition_context") or {}).get("season_transition") or {}).get(
                    "evidence_count"
                ),
                0,
            )
        ),
        "focus_season_transition_evidence": sum(
            _safe_int(
                ((match.get("competition_context") or {}).get("season_transition") or {}).get(
                    "evidence_count"
                ),
                0,
            )
            or 0
            for match in quiniela_focus_matches
        ),
        "focus_resolved_leagues": sum(
            1
            for match in quiniela_focus_matches
            if _league_display_name(match.get("league", ""), match.get("league_name", ""))
            not in {"-", "Liga no resuelta"}
        ),
    }
    source_health = _source_health_summary(competition_headlines)
    coverage.update(source_health)

    snapshot = {
        "source": "quiniai-external-context-worker",
        "generated_at": _now_iso(),
        "context_sources": [
            {"name": "Odds snapshot repo", "url": DATA_URL},
            {"name": "Eduardo Losilla Quinielista", "url": QUINIELA_ROOT_URL},
            {"name": "Eduardo Losilla Proximas", "url": EDUARDO_QUINIELA_PROXIMAS_URL},
            {"name": "RFEF designaciones", "url": "https://rfef.es"},
            {"name": "Wikipedia Action API", "url": WIKI_API_URL},
            {"name": "Open-Meteo Geocoding", "url": OPEN_METEO_GEOCODING_URL},
            {"name": "Open-Meteo Forecast", "url": OPEN_METEO_FORECAST_URL},
            {"name": "Google News RSS", "url": GOOGLE_NEWS_RSS_URL},
            {"name": "Football-Data historical CSV", "url": FOOTBALL_DATA_BASE_URL},
            {"name": "BBC Football RSS", "url": BBC_FOOTBALL_RSS_URL},
            {"name": "Guardian Football RSS", "url": GUARDIAN_FOOTBALL_RSS_URL},
            {"name": "TheSportsDB", "url": THESPORTSDB_SEARCH_TEAM_URL},
        ],
        "coverage": coverage,
        "structured_db_summary": {
            "teams": len(STRUCTURED_DB.get("teams", {})),
            "matches": len(STRUCTURED_DB.get("matches", {})),
            "referees": len(STRUCTURED_DB.get("referees", {})),
            "last_pruned_at": STRUCTURED_DB.get("meta", {}).get("last_pruned_at", ""),
        },
        "source_health_summary": source_health,
        "competition_headlines": competition_headlines,
        "quiniela_integrity": quiniela_integrity,
        "quiniela_jornadas": quiniela_jornadas,
        "quiniela_focus_matches": quiniela_focus_matches,
        "quiniela_tracked_matches": tracked_matches,
        "odds_matches": matches,
        "matches": backend_matches,
        "audit_news_quality": {
            "news_language": NEWS_LANGUAGE,
            "news_country": NEWS_COUNTRY,
            "high_trust_domains": sorted(HIGH_TRUST_NEWS_DOMAINS),
            "low_trust_domains": sorted(LOW_TRUST_NEWS_DOMAINS),
            "notes": "Se resuelven enlaces de Google News RSS cuando incluyen url/q, se filtra ruido y se prioriza prensa fiable.",
        },
    }
    snapshot["season_transition_audit"] = _audit_season_transition_snapshot(snapshot)
    _flush_caches()
    return snapshot


def fetch_snapshot() -> dict:
    raw_matches = fetch_repo_odds()
    return build_snapshot(raw_matches)


def save_local_snapshot(snapshot: dict) -> None:
    _ensure_cache_dir()
    with open(SNAPSHOT_OUTPUT_PATH, "w", encoding="utf-8") as handle:
        json.dump(snapshot, handle, ensure_ascii=False, indent=2)


def upload_snapshot(snapshot: dict) -> None:
    if not ADMIN_KEY:
        raise RuntimeError("QUINIAI_ADMIN_KEY no configurada")
    response = requests.post(
        f"{BACKEND_URL}/admin/ia-feed",
        headers={
            "x-admin-key": ADMIN_KEY,
            "Content-Type": "application/json",
        },
        data=json.dumps(snapshot, ensure_ascii=False),
        timeout=60,
    )
    response.raise_for_status()
    try:
        print(response.json())
    except OSError as exc:
        _log_cycle_event("warning", "stdout_unavailable_after_upload", error=str(exc))


def run_once(print_summary: bool = False) -> dict:
    started_at = time.time()
    _log_cycle_event("info", "cycle_started", poll_seconds=POLL_SECONDS)
    _reiniciar_fallos_sportsdb()
    _reiniciar_cupo_sportsdb()
    _reiniciar_memo_openfootball()
    try:
        snapshot = fetch_snapshot()
    finally:
        # Una linea por pasada en vez de cientos de avisos sueltos.
        _resumir_sportsdb()
    transition_audit = snapshot.get("season_transition_audit") or {}
    if transition_audit.get("degraded"):
        # No frena el ciclo, pero tiene que quedar escrito: si esto se repite
        # dia tras dia, el arreglo es poner QUINIAI_SPORTSDB_KEY en el .env, no
        # seguir publicando a medias.
        _log_cycle_event(
            "warning",
            "season_transition_audit_degraded",
            reason=transition_audit.get("degraded_reason", ""),
            provider_failures=transition_audit.get("provider_failures", 0),
            empty_side_count=transition_audit.get("empty_side_count", 0),
            empty_sides=transition_audit.get("empty_sides", [])[:6],
        )
    if transition_audit.get("ok") and transition_audit.get("tolerated_empty_sides"):
        # Equipos modestos sin plantilla en ninguna fuente: se publica sin su
        # contexto, pero queda escrito por si un dia el hueco es de un grande.
        _log_cycle_event(
            "warning",
            "season_transition_audit_tolerated_empty_sides",
            empty_side_count=transition_audit.get("empty_side_count", 0),
            empty_sides=transition_audit.get("tolerated_empty_sides", [])[:6],
        )
    if not transition_audit.get("ok"):
        _log_cycle_event(
            "error",
            "season_transition_audit_failed",
            invalid_evidence_count=transition_audit.get("invalid_evidence_count", 0),
            empty_side_count=transition_audit.get("empty_side_count", 0),
            invalid_evidence=transition_audit.get("invalid_evidence", [])[:6],
            empty_sides=transition_audit.get("empty_sides", [])[:6],
        )
        raise RuntimeError(
            "Snapshot rechazado por la auditoria de contexto de plantillas: "
            f"evidencias invalidas={transition_audit.get('invalid_evidence_count', 0)}, "
            f"lados sin contexto={transition_audit.get('empty_side_count', 0)}"
        )
    save_local_snapshot(snapshot)
    upload_snapshot(snapshot)
    _save_last_sync_ts()
    duration_seconds = round(time.time() - started_at, 2)
    _append_run_history(
        {
            "started_at": datetime.fromtimestamp(started_at, tz=timezone.utc).isoformat(),
            "finished_at": _now_iso(),
            "ok": True,
            "duration_seconds": duration_seconds,
            "monitored_matches": snapshot.get("coverage", {}).get("monitored_matches", 0),
            "tracked_matches": snapshot.get("coverage", {}).get("tracked_quiniela_matches", 0),
            "current_jornada": snapshot.get("coverage", {}).get("quiniela_current_jornada"),
        }
    )
    _persist_run_history()
    write_status_files(snapshot=snapshot)
    _log_cycle_event(
        "info",
        "cycle_completed",
        duration_seconds=duration_seconds,
        monitored_matches=snapshot.get("coverage", {}).get("monitored_matches", 0),
        current_jornada=snapshot.get("coverage", {}).get("quiniela_current_jornada"),
    )
    integrity = snapshot.get("quiniela_integrity") or {}
    if integrity and not integrity.get("ok"):
        _log_cycle_event(
            "warning",
            "quiniela_integrity_failed",
            mismatch_count=integrity.get("mismatch_count", 0),
            mismatches=integrity.get("mismatches", [])[:6],
        )
    if print_summary:
        print_pretty_summary(snapshot)
    return snapshot


def run_forever() -> None:
    # ── Protección anti-reinicios frecuentes ──────────────────────────────────
    last_ok  = _load_last_sync_ts()
    age_s    = time.time() - last_ok
    if last_ok > 0 and age_s < POLL_SECONDS:
        wait_s = int(POLL_SECONDS - age_s)
        print(
            f"[snapshot-worker] Sincronizacion reciente "
            f"({age_s / 3600:.1f}h ago). "
            f"Esperando {wait_s / 3600:.1f}h antes del primer ciclo."
        )
        _log_cycle_event(
            "info", "startup_skipped_recent_sync",
            age_hours=round(age_s / 3600, 1),
            wait_seconds=wait_s,
            poll_seconds=POLL_SECONDS,
        )
        remaining = wait_s
        while remaining > 0:
            step = min(5, remaining)
            time.sleep(step)
            remaining -= step
            if _stop_requested():
                _log_cycle_event("info", "worker_stop_requested", flag=str(STOP_FLAG_PATH))
                return
            if _consume_manual_refresh_flag():
                _log_cycle_event("info", "manual_refresh_triggered")
                break
    # ─────────────────────────────────────────────────────────────────────────

    while True:
        started = time.time()
        try:
            snapshot = run_once(print_summary=False)
            try:
                print(
                    f"[snapshot-worker] ok monitored={snapshot['coverage']['monitored_matches']} "
                    f"jornada={snapshot['coverage']['quiniela_current_jornada']} "
                    f"generated_at={snapshot['generated_at']}",
                    flush=True,
                )
            except OSError as print_exc:
                _log_cycle_event("warning", "stdout_unavailable", error=str(print_exc))
        except KeyboardInterrupt:
            _log_cycle_event("warning", "worker_interrupted")
            raise
        except Exception as exc:
            duration_seconds = round(time.time() - started, 2)
            _append_run_history(
                {
                    "started_at": datetime.fromtimestamp(started, tz=timezone.utc).isoformat(),
                    "finished_at": _now_iso(),
                    "ok": False,
                    "duration_seconds": duration_seconds,
                    "error": str(exc),
                }
            )
            _persist_run_history()
            write_status_files(snapshot=None, error=str(exc))
            _log_cycle_event(
                "error",
                "cycle_failed",
                duration_seconds=duration_seconds,
                error=str(exc),
                traceback=traceback.format_exc(limit=8),
            )
            print(f"[snapshot-worker] error: {exc}")
        elapsed = time.time() - started
        sleep_for = max(30, POLL_SECONDS - int(elapsed))
        _log_cycle_event("info", "cycle_sleep", sleep_for_seconds=sleep_for)
        remaining = sleep_for
        while remaining > 0:
            step = min(5, remaining)
            time.sleep(step)
            remaining -= step
            if _stop_requested():
                _log_cycle_event("info", "worker_stop_requested", flag=str(STOP_FLAG_PATH))
                return
            if _consume_manual_refresh_flag():
                _log_cycle_event("info", "manual_refresh_triggered")
                break


_FAULTHANDLER_FILE = None


def _instrumentar_proceso() -> None:
    """Rastro en logs/ aunque stdout se pierda: arranque, salida y caídas.

    Si en worker_events.log hay worker_process_started sin su
    worker_process_exit, al proceso lo mató alguien desde fuera (no fue una
    excepción de Python: esas quedan como cycle_failed o worker_crashed).
    """
    global _FAULTHANDLER_FILE
    _log_cycle_event(
        "info", "worker_process_started",
        pid=os.getpid(), parent_pid=os.getppid(), argv=sys.argv[1:], python=sys.executable,
    )
    atexit.register(_registrar_salida_del_proceso)
    try:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        _FAULTHANDLER_FILE = open(LOG_DIR / "worker_faulthandler.log", "a", encoding="utf-8")
        faulthandler.enable(file=_FAULTHANDLER_FILE, all_threads=True)
    except Exception as exc:
        _log_cycle_event("warning", "faulthandler_unavailable", error=str(exc))
    threading.excepthook = _registrar_excepcion_de_hilo


def _registrar_salida_del_proceso() -> None:
    _log_cycle_event("info", "worker_process_exit", pid=os.getpid())


def _registrar_excepcion_de_hilo(args) -> None:
    _log_cycle_event(
        "error", "thread_exception",
        thread=getattr(args.thread, "name", "?"),
        error=repr(args.exc_value)[:500],
        traceback="".join(traceback.format_exception(args.exc_type, args.exc_value, args.exc_traceback))[-4000:],
    )


def main() -> None:
    if "--audit-current" in sys.argv:
        current_snapshot = _load_cache(SNAPSHOT_OUTPUT_PATH)
        current_audit = _audit_season_transition_snapshot(current_snapshot)
        print(json.dumps(current_audit, ensure_ascii=False, indent=2))
        raise SystemExit(0 if current_audit.get("ok") else 2)
    _instrumentar_proceso()
    try:
        if "--once" in sys.argv and _request_manual_refresh_if_locked():
            raise SystemExit(0)
        _acquire_worker_lock()
        if "--once" in sys.argv:
            snapshot = run_once(print_summary="--pretty" in sys.argv)
            if "--pretty" not in sys.argv:
                print(
                    f"[snapshot-worker] ok monitored={snapshot['coverage']['monitored_matches']} "
                    f"jornada={snapshot['coverage']['quiniela_current_jornada']} "
                    f"generated_at={snapshot['generated_at']}"
                )
        else:
            run_forever()
    except SystemExit as exc:
        _log_cycle_event(
            "info" if exc.code in (0, None) else "warning",
            "worker_process_exit_requested", code=str(exc.code),
        )
        raise
    except BaseException as exc:
        _log_cycle_event(
            "error", "worker_crashed",
            pid=os.getpid(), error=repr(exc)[:500], traceback=traceback.format_exc(limit=30)[-6000:],
        )
        raise


if __name__ == "__main__":
    main()
