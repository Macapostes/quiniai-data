"""Actualidad útil de cada equipo para el partido que se juega ahora.

Auditoría del 15/12/2026. Lo que había guardaba muchos titulares y casi
ninguno servía: las búsquedas no llevaban límite de fecha (de 100 resultados,
8 eran de la última semana), los clubes extranjeros se buscaban en español,
Google respondía 429 en casi todos los ciclos y ese fallo se guardaba como «no
hay noticias», pisando las buenas.

Aquí se elige poco y bueno: bajas, convocatorias, banquillo, estado del equipo
y previa del cruce. Primero los canales propios de la prensa (Marca, Mundo
Deportivo y BBC tienen uno por club, con resumen) y después Google News, con
límite de fecha y en el idioma del club.

El módulo no conoce el worker: recibe de él la red y los filtros, para poder
probarlo sin conexión.
"""

from __future__ import annotations

import html
import re
import threading
import time
import unicodedata
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

VERSION = 1
MAX_DIAS = 7
MAX_POR_EQUIPO = 5
MAX_POR_CATEGORIA = {"bajas": 3, "convocatoria": 2, "entrenador": 2, "estado": 1, "previa": 2, "mercado": 1}
# Una convocatoria o una previa solo describen el partido de esos días.
DIAS_POR_CATEGORIA = {"convocatoria": 2.5, "previa": 4.0}
PESO = {"bajas": 5.0, "entrenador": 4.5, "convocatoria": 4.0, "previa": 3.0, "estado": 2.5, "mercado": 1.0}


def norm(value: object) -> str:
    texto = unicodedata.normalize("NFKD", str(value or "").replace("ø", "o").replace("Ø", "O"))
    texto = "".join(c for c in texto if not unicodedata.combining(c)).lower()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", texto)).strip()


# ── Clubes ───────────────────────────────────────────────────────────────
# patrón: sobre el nombre ya normalizado. ajeno: palabras que, justo detrás
# del nombre, señalan a otro club («Deportivo Cali», «Sporting Cristal»).
def _club(patron, busca, marca="", md="", bbc="", pais="ES", ajeno=""):
    return {"patron": patron, "busca": busca, "marca": marca, "md": md, "bbc": bbc, "pais": pais, "ajeno": ajeno}


CLUBES = [
    _club(r"real madrid|r madrid", '"Real Madrid"', "real-madrid", "real-madrid"),
    _club(r"fc barcelona|barcelona|barca", '"FC Barcelona"', ajeno="guayaquil|sporting club|sc"),
    _club(r"atletico (?:de )?madrid|atleti|at madrid", '"Atlético de Madrid"', "atletico", "atletico-madrid"),
    _club(r"athletic (?:club|bilbao|de bilbao)|ath club|athletic", '"Athletic Club"', "athletic", "athletic-bilbao",
          ajeno="paranaense|charlton|wigan|oldham"),
    _club(r"real betis|betis", '"Real Betis"', "betis", "betis"),
    _club(r"sevilla", '"Sevilla FC"', "sevilla", "sevilla", ajeno="este|atletico"),
    _club(r"valencia", '"Valencia CF"', "valencia", "valencia", ajeno="mestalla|basket"),
    _club(r"villarreal", '"Villarreal CF"', "villarreal", "villarreal"),
    _club(r"real sociedad|r sociedad", '"Real Sociedad"', "real-sociedad", "real-sociedad"),
    _club(r"celta(?: de)?(?: vigo)?", '("RC Celta" OR "Celta de Vigo")', "celta", "celta-vigo", ajeno="fortuna"),
    _club(r"osasuna", '"Osasuna"', "osasuna", "osasuna", ajeno="promesas"),
    _club(r"getafe", '"Getafe CF"', "getafe", "getafe"),
    _club(r"rayo(?: vallecano)?", '"Rayo Vallecano"', "rayo", "rayo-vallecano", ajeno="majadahonda|cantabria"),
    _club(r"espanyol", '"Espanyol"', "espanyol"),
    _club(r"levante", '"Levante UD"', "levante", "levante"),
    _club(r"elche", '"Elche CF"', "elche"),
    _club(r"deportivo alaves|alaves", '"Deportivo Alavés"', "alaves", "alaves"),
    _club(r"rc deportivo|deportivo(?: de)?(?: la coruna)?|depor", '("RC Deportivo" OR "Deportivo de La Coruña")',
          "deportivo", "deportivo-coruna",
          ajeno="alaves|cali|tachira|pasto|toluca|pereira|maldonado|saprissa|riestra|moron|cuenca|garcilaso|"
                "municipal|aragon|palestina|lara|guadalajara|mirandes|abc|marca"),
    _club(r"(?:real )?racing(?: club)?(?: de)? santander|racing s|racing", '"Racing de Santander"',
          "racing-santander", "racing-santander",
          ajeno="club de avellaneda|avellaneda|ferrol|de ferrol|cordoba|de cordoba|montevideo|genk|"
                "strasbourg|estrasburgo|point|bulls"),
    _club(r"malaga", '"Málaga CF"', "malaga", "malaga"),
    _club(r"girona", '"Girona FC"', "girona"),
    _club(r"mallorca", '"RCD Mallorca"', "mallorca", "mallorca", ajeno="palma"),
    _club(r"(?:real |r )?oviedo", '"Real Oviedo"', "oviedo", "oviedo", ajeno="vetusta|baloncesto"),
    _club(r"(?:real )?sporting(?: de)?(?: gijon)?", '("Sporting de Gijón" OR "Real Sporting")', "sporting",
          "sporting-gijon",
          ajeno="cristal|cp|lisboa|de lisboa|lisbon|portugal|de portugal|de braga|braga|kansas|huelva|"
                "de huelva|kc|charleroi|africa|club de portugal"),
    _club(r"(?:real |r )?zaragoza", '"Real Zaragoza"', "zaragoza", "zaragoza", ajeno="basket"),
    _club(r"granada", '"Granada CF"', "granada", "granada"),
    _club(r"cadiz", '"Cádiz CF"', "cadiz", "cadiz"),
    _club(r"almeria", '"UD Almería"', "almeria", "almeria"),
    _club(r"leganes", '"CD Leganés"', "leganes", "leganes"),
    _club(r"las palmas", '"UD Las Palmas"', "las-palmas"),
    _club(r"tenerife", '"CD Tenerife"', "tenerife", "tenerife"),
    _club(r"castellon", '"CD Castellón"', "castellon", "castellon"),
    _club(r"albacete", '("Albacete Balompié" OR "Albacete BP")', "albacete", "albacete"),
    _club(r"burgos", '"Burgos CF"', "burgos", "burgos"),
    _club(r"cordoba", '"Córdoba CF"', "cordoba", "cordoba"),
    _club(r"eibar", '"SD Eibar"', "eibar", "eibar"),
    _club(r"huesca", '"SD Huesca"', "huesca", "huesca"),
    _club(r"mirandes", '"CD Mirandés"', "mirandes", "mirandes"),
    _club(r"(?:fc )?andorra", '"FC Andorra"', "andorra", "andorra", ajeno="la vella"),
    _club(r"ceuta", '"AD Ceuta"', "", "ceuta"),
    _club(r"(?:real )?valladolid", '"Real Valladolid"', "valladolid", "real-valladolid", ajeno="promesas"),
    _club(r"sabadell", '"CE Sabadell"', "sabadell", "sabadell"),
    _club(r"cultural(?: y deportiva)? leonesa", '"Cultural Leonesa"', "cultural-leonesa", "cultural-leonesa"),
    _club(r"eldense", '"CD Eldense"', "", "eldense"),
    _club(r"r(?:ayo)? majadahonda|majadahonda", '"Rayo Majadahonda"'),
    _club(r"cartagena", '("FC Cartagena" OR "Cartagena FC")', ajeno="de indias"),
    _club(r"antequera", '"Antequera CF"'),
    _club(r"arosa", '"Arosa SC"'),
    _club(r"sant andreu", '"UE Sant Andreu"'),
    _club(r"(?:real )?avila", '("Real Ávila" OR "Ávila CF")'),
    # Fuera de España: país (y por tanto idioma) sin depender de la ficha, que
    # ponía al Ajax y al Dundee en «United Kingdom» y al Celtic en «España».
    _club(r"ajax", "Ajax", pais="NL", ajeno="cape town"),
    _club(r"psv(?: eindhoven)?", "PSV", pais="NL"),
    _club(r"feyenoord", "Feyenoord", pais="NL"),
    _club(r"(?:kaa |aa )?gent", '("KAA Gent" OR "AA Gent")', pais="BE"),
    _club(r"club brugge|brujas", '"Club Brugge"', pais="BE"),
    _club(r"anderlecht", "Anderlecht", pais="BE"),
    _club(r"atalanta", "Atalanta", pais="IT", ajeno="united"),
    _club(r"panathinaikos", "Panathinaikos", pais="GR"),
    _club(r"olympiacos|olympiakos", "Olympiacos", pais="GR"),
    _club(r"brann", '"SK Brann"', pais="NO"),
    _club(r"mjallby", "Mjällby", pais="SE"),
    _club(r"celtic", '"Celtic" football', bbc="celtic", pais="GB", ajeno="boston"),
    _club(r"rangers", '"Rangers" Ibrox', bbc="rangers", pais="GB", ajeno="texas|new york"),
    _club(r"aberdeen", '"Aberdeen FC"', bbc="aberdeen", pais="GB"),
    _club(r"dundee united", '"Dundee United"', bbc="dundee-united", pais="GB"),
    _club(r"dundee", '"Dundee FC"', bbc="dundee", pais="GB", ajeno="united"),
    _club(r"falkirk", '"Falkirk FC"', bbc="falkirk", pais="GB"),
    _club(r"motherwell", '"Motherwell FC"', bbc="motherwell", pais="GB"),
    _club(r"kilmarnock", '"Kilmarnock FC"', bbc="kilmarnock", pais="GB"),
    _club(r"st johnstone", '"St Johnstone"', bbc="st-johnstone", pais="GB"),
    _club(r"st mirren", '"St Mirren"', bbc="st-mirren", pais="GB"),
    _club(r"brighton(?: and)?(?: hove albion)?", "Brighton", bbc="brighton-and-hove-albion", pais="GB"),
    _club(r"arsenal", "Arsenal", bbc="arsenal", pais="GB", ajeno="de sarandi|sarandi"),
    _club(r"aston villa", '"Aston Villa"', bbc="aston-villa", pais="GB"),
    _club(r"bournemouth", "Bournemouth", bbc="afc-bournemouth", pais="GB"),
    _club(r"brentford", "Brentford", bbc="brentford", pais="GB"),
    _club(r"chelsea", "Chelsea", bbc="chelsea", pais="GB"),
    _club(r"coventry(?: city)?", '"Coventry City"', bbc="coventry-city", pais="GB"),
    _club(r"crystal palace", '"Crystal Palace"', bbc="crystal-palace", pais="GB"),
    _club(r"everton", "Everton", bbc="everton", pais="GB", ajeno="de vina|vina"),
    _club(r"fulham", "Fulham", bbc="fulham", pais="GB"),
    _club(r"hull(?: city)?", '"Hull City"', bbc="hull-city", pais="GB"),
    _club(r"ipswich(?: town)?", '"Ipswich Town"', bbc="ipswich-town", pais="GB"),
    _club(r"leeds(?: united)?", '"Leeds United"', bbc="leeds-united", pais="GB"),
    _club(r"liverpool", '"Liverpool FC"', bbc="liverpool", pais="GB", ajeno="montevideo"),
    _club(r"man(?:chester)? city", '"Manchester City"', bbc="manchester-city", pais="GB"),
    _club(r"man(?:chester)? (?:united|utd)", '"Manchester United"', bbc="manchester-united", pais="GB"),
    _club(r"newcastle(?: united)?", '"Newcastle United"', bbc="newcastle-united", pais="GB"),
    _club(r"nottingham(?: forest)?|nott m forest", '"Nottingham Forest"', bbc="nottingham-forest", pais="GB"),
    _club(r"sunderland", "Sunderland", bbc="sunderland", pais="GB"),
    _club(r"tottenham(?: hotspur)?|spurs", "Tottenham", bbc="tottenham-hotspur", pais="GB", ajeno="san antonio"),
    _club(r"burnley", "Burnley", bbc="burnley", pais="GB"),
    _club(r"wolves|wolverhampton(?: wanderers)?", "Wolves", bbc="wolverhampton-wanderers", pais="GB"),
    _club(r"west ham(?: united)?", '"West Ham"', bbc="west-ham-united", pais="GB"),
]

_SIGLAS = "cf|fc|cd|ud|sd|ca|rc|rcd|ad|ce|sk|kaa|afc|bc|ac|sc|aif|fk|if|bk|ff"
_SIGLAS_RE = re.compile(rf"^(?:{_SIGLAS})\s+|\s+(?:{_SIGLAS})$")


def club_de(nombre: object) -> dict:
    """Ficha del club. Si no está en la tabla, una mínima con su propio nombre."""
    n = re.sub(r"\s+(?:f|m|femenino|femenina)$", "", norm(nombre))
    pelado = _SIGLAS_RE.sub("", _SIGLAS_RE.sub("", n)).strip() or n
    for club in CLUBES:
        for candidato in (n, pelado):
            if re.fullmatch(club["patron"], candidato):
                return dict(club)
    legible = str(nombre or "").strip()
    if legible.isupper():
        legible = legible.title()
    return _club(re.escape(pelado), f'"{legible}"', pais="")


# ── Idiomas ──────────────────────────────────────────────────────────────
# Griego, turco o serbio: en inglés, porque el nombre de un jugador en otro
# alfabeto no lo reconoce ninguno de los filtros que vienen después.
EDICIONES = {
    "ES": ("es", "ES", "ES:es", 'lesión OR baja OR bajas OR sancionado OR convocatoria OR "parte médico" OR entrenador'),
    "GB": ("en-GB", "GB", "GB:en", 'injury OR injured OR "team news" OR suspended OR manager'),
    "IT": ("it", "IT", "IT:it", "infortunio OR infortunati OR squalificato OR convocati OR allenatore"),
    "FR": ("fr", "FR", "FR:fr", "blessure OR blessé OR suspendu OR groupe OR entraîneur"),
    "DE": ("de", "DE", "DE:de", "verletzt OR Verletzung OR gesperrt OR Kader OR Trainer"),
    "PT": ("pt-PT", "PT", "PT:pt-150", "lesão OR lesionado OR castigado OR convocados OR treinador"),
    "NL": ("nl", "NL", "NL:nl", "blessure OR geblesseerd OR geschorst OR selectie OR trainer"),
    "BE": ("nl", "BE", "BE:nl", "blessure OR geblesseerd OR geschorst OR selectie OR trainer"),
    "NO": ("no", "NO", "NO:no", "skade OR skadet OR suspendert OR tropp OR trener"),
    "SE": ("sv", "SE", "SE:sv", "skada OR skadad OR avstängd OR trupp OR tränare"),
    "DK": ("da", "DK", "DK:da", "skade OR skadet OR karantæne OR trup OR træner"),
}
_PAISES = {
    "spain": "ES", "espana": "ES", "united kingdom": "GB", "england": "GB", "scotland": "GB", "italy": "IT",
    "italia": "IT", "france": "FR", "germany": "DE", "deutschland": "DE", "portugal": "PT", "netherlands": "NL",
    "belgium": "BE", "norway": "NO", "sweden": "SE", "denmark": "DK",
}


def pais_de(club: dict, pais: object = "") -> str:
    if club.get("pais"):
        return club["pais"]
    texto = str(pais or "").strip()
    if texto.upper() in EDICIONES:
        return texto.upper()
    return _PAISES.get(norm(texto), "ES" if not texto else "GB")


def consulta(club: dict, pais: str, dias: int = MAX_DIAS, femenino: str = "") -> tuple[str, dict]:
    hl, gl, ceid, palabras = EDICIONES.get(pais) or EDICIONES["GB"]
    if femenino:
        q = f'("{femenino} femenino" OR "{femenino} femenina") when:{dias}d'
        hl, gl, ceid, _ = EDICIONES["ES"]
    else:
        q = f'{club["busca"]} ({palabras}) when:{dias}d'
    return q, {"hl": hl, "gl": gl, "ceid": ceid}


def canales(club: dict) -> list[tuple[str, str]]:
    salida = []
    if club.get("marca"):
        salida.append(("MARCA", f"https://e00-marca.uecdn.es/rss/futbol/{club['marca']}.xml"))
    if club.get("md"):
        salida.append(("Mundo Deportivo", f"https://www.mundodeportivo.com/rss/futbol/{club['md']}.xml"))
    if club.get("bbc"):
        salida.append(("BBC Sport", f"https://feeds.bbci.co.uk/sport/football/teams/{club['bbc']}/rss.xml"))
    return salida


# ── Ritmo con Google ─────────────────────────────────────────────────────
class Saturado(RuntimeError):
    """El buscador ha dicho basta: no es lo mismo que «no hay noticias»."""


class Ritmo:
    """Una petición cada `pausa` segundos entre todos los hilos, y freno al 429."""

    def __init__(self, pausa=1.2, espera_429=45.0, descanso=600.0, reloj=time.monotonic, dormir=time.sleep):
        self.pausa, self.espera_429, self.descanso = pausa, espera_429, descanso
        self._reloj, self._dormir = reloj, dormir
        self._lock = threading.Lock()
        self._siguiente = 0.0
        self._bloqueado_hasta = float("-inf")
        self.peticiones = self.rechazos = self.omitidas = 0

    def _turno(self) -> None:
        with self._lock:
            ahora = self._reloj()
            if ahora < self._bloqueado_hasta:
                self.omitidas += 1
                raise Saturado("buscador en descanso tras varios 429")
            cuando = max(ahora, self._siguiente)
            self._siguiente = cuando + self.pausa
            self.peticiones += 1
        if cuando > ahora:
            self._dormir(cuando - ahora)

    def pedir(self, funcion):
        """Ejecuta `funcion()`; ante un 429 espera, repite una vez y, si no, descansa."""
        for intento in (1, 2):
            self._turno()
            try:
                return funcion()
            except Exception as exc:
                codigo = getattr(getattr(exc, "response", None), "status_code", None)
                if codigo not in (429, 503):
                    raise
                with self._lock:
                    self.rechazos += 1
                    if intento == 1:
                        self._siguiente = max(self._siguiente, self._reloj() + self.espera_429)
                    else:
                        self._bloqueado_hasta = self._reloj() + self.descanso
                if intento == 2:
                    raise Saturado(f"el buscador responde {codigo}") from exc
        raise Saturado("sin respuesta")


# ── Lectura ──────────────────────────────────────────────────────────────
def _limpio(value: object) -> str:
    texto = html.unescape(re.sub(r"<[^>]+>", " ", html.unescape(str(value or ""))))
    # «|» separa hechos en el contexto del servidor y «[...]» marca su estado.
    texto = re.sub(r"[|\[\]]", " ", texto)
    return re.sub(r"\s+", " ", texto).strip()


def _recorte(texto: str, maximo: int = 220) -> str:
    if len(texto) <= maximo:
        return texto
    corte = texto[:maximo]
    fin = max(corte.rfind(". "), corte.rfind("; "))
    return corte[: fin + 1].strip() if fin >= 80 else corte.rsplit(" ", 1)[0].rstrip(",;:") + "…"


def leer_rss(xml_text: str, fuente: str = "", con_resumen: bool = True) -> list[dict]:
    try:
        raiz = ET.fromstring(xml_text)
    except ET.ParseError:
        return []
    salida = []
    for item in raiz.iter("item"):
        titulo = _limpio(item.findtext("title"))
        nodo = item.find("source")
        origen = _limpio(nodo.text) if nodo is not None and nodo.text else fuente
        if not fuente:
            # Google añade « - Diario de Mallorca»: eso es la cabecera, no el club.
            titulo = re.sub(r"\s+[-–—]\s+[^-–—]{2,60}$", "", titulo)
        if titulo:
            salida.append({
                "title": titulo,
                "resumen": _recorte(re.sub(r"\s+Leer$", "", _limpio(item.findtext("description")))) if con_resumen else "",
                "source": origen,
                "link": str(item.findtext("link") or "").strip(),
                "published_at": str(item.findtext("pubDate") or "").strip(),
            })
    return salida


def fecha_de(item: dict) -> datetime | None:
    texto = str(item.get("published_at") or "")
    try:
        fecha = parsedate_to_datetime(texto)
    except (TypeError, ValueError, IndexError):
        try:
            fecha = datetime.fromisoformat(texto.replace("Z", "+00:00"))
        except ValueError:
            return None
    return fecha if fecha.tzinfo else fecha.replace(tzinfo=timezone.utc)


# ── Qué vale y qué no ────────────────────────────────────────────────────
RUIDO = re.compile(
    r"\b(?:horario|a que hora|donde ver|como ver|donde y como|television|canal de tv|en que canal|por tv|"
    r"pronostico\w*|cuotas?|apuestas?|quiniela|entradas?|abonos?|abonad\w+|taquilla|camiseta|equipacion|sorteo|"
    r"en directo|en vivo|minuto a minuto|live stream|live updates|how to watch|where to watch|kick ?off time|"
    r"tickets?|odds|prediction\w*|predicted|betting|tips|player ratings|highlights|resumen y goles|goles y resumen|"
    r"uno a uno|las notas|notas de|cronica|fantasy|biwenger|comunio|supermanager|ex jugador|exjugador|leyenda|"
    r"historico|efemerides|quiz|fotogaleria|galeria|videos?|tv gratis|streaming|aficion\w*|penas|"
    r"bilbao athletic|fabril|sevilla atletico|valencia mestalla|celta fortuna|castilla|villarreal b|"
    r"oviedo vetusta|real sociedad b|sporting atletico|"
    r"(?:sancion|castig)\w* .*(?:presidente|director deportivo|grada|institucion)|propuesta de sancion|"
    r"baja el telon|nog niet is ontslagen|opciones que maneja|opciones para el banquillo|"
    r"vehicle|crash|match preview|la previa del|accionistas|beneficios|cuentas|deuda|localidad|"
    r"valor de mercado|transfermarkt|minuto de silencio|estadio nuevo|nuevo estadio|obras|mundial de clubes|"
    r"juvenil\w*|cadete\w*|cantera|filial|academy|u ?1[5-9]|u ?2[0-3]|sub ?1[5-9]|sub ?2[0-3]|"
    r"police|shooting|shot dead|car crash|murder|arrest\w*|alcalde|ayuntamiento|"
    r"under ?1[5-9]|under ?2[0-3]|futsal|futbol sala|baloncesto|basket\w*|veteranos|jong)\b"
)
# Frases hechas que llevan una palabra de baja y no hablan de ninguna.
FRASE_HECHA = re.compile(
    r"\b(?:baj\w+ (?:el|la|los) (?:telon|ritmo|guardia|liston|brazos|persiana|temperatura)|"
    r"recuper\w+ (?:el |la |su |rapido )*(?:liderato|gol|alegria|sonrisa|confianza|primera division|puesto|"
    r"segunda plaza|pulso|memoria|ilusion|autoestima|senas|identidad)|"
    r"(?<!\bsera )(?<!\bes )(?<!\bde )(?<!\buna )(?<!\bla )(?<!\botra )(?<!\bcausa )baja (?:un|una|dos|tres|su|sus|el|la|los|las)\b|"
    r"(?:horas|notas|momentos) (?:mas )?bajas|zona baja|poner en duda|riesgo de lesion|"
    r"(?:no (?:tengo|tiene|hay|caben?)(?: ninguna)?|sin|ninguna) dudas?|dudas falta|a la baja|perdera \d|recuper\w+ terreno|"
    r"(?:minutos?|tiempo|balon\w*) recuper\w+|in blessuretijd|blessuretijd)\b"
)
MARCADOR = re.compile(r"(?<![\d/:.-])\d{1,2}\s?[-–]\s?\d{1,2}(?![\d/:.-])")
FEMENINO = re.compile(
    r"\b(?:femenin\w+|femeni|women s?|womens|ladies|liga f|wsl|vrouwen|kvinner\w*|damer|frauen|feminin\w+|"
    r"femminile|jugadoras?|reinas|lionesses)\b"
)
RUMOR = re.compile(
    r"\b(?:podria fichar|quiere fichar|pretende\w*|interes\w*|suena\w*|en la agenda|sonde\w+|rumor\w*|"
    r"pretendient\w+|en el radar|negocia\w*|ofert\w+|tienta\w*|apunta a|candidat\w+|favorito para|linked|target\w*|"
    r"eye\w*|wants? to sign|could sign|monitoring|gossip|bid|posible fichaje|objetivo\w* de mercado|"
    r"mercato|calciomercato|transfergerucht\w*)\b"
)
CATEGORIAS = (
    ("entrenador", re.compile(
        r"\b(?:destitu\w+|cese de|nuevo (?:entrenador|tecnico)|entrenador interino|"
        r"(?:entrenador|tecnico) \w*\s?\w*\s?(?:dimite|dimision)|sacked|sacks|new (?:manager|head coach|boss)|interim (?:manager|coach|boss)|"
        r"named (?:manager|head coach)|esonerat\w+|nuovo allenatore|ontslagen|nieuwe trainer|"
        r"ny trener|ny tranare|entlassen|neuer trainer|limoge\w*|nouvel entraineur)\b")),
    ("bajas", re.compile(
        r"\b(?:lesion\w*|bajas?|parte medico|enfermeria|rotura|esguince|operad[oa]|quirofano|"
        r"sancionad\w+|sancion|suspendid\w+|no llega a|no estara|se pierde|perdera|molestias|duda\w*|"
        r"recupera\w*|vuelve a (?:entrenar|la lista|una convocatoria)|reaparec\w+|alta medica|"
        r"injur\w+|team news|ruled out|sidelined|suspended|suspension|doubtful|fitness|out for|"
        r"blessure\w*|geblesseerd\w*|geschorst|ontbreekt|zonder|keert terug|"
        r"infortun\w+|indisponibil\w+|squalificat\w+|rientr\w+|recuper\w+|"
        r"skad\w+|suspendert|avstangd|karantene|"
        r"verletz\w+|gesperrt|ausfall\w*|fallt aus|bless\w+|forfait|suspendu|lesao|castigado)\b")),
    ("convocatoria", re.compile(
        r"\b(?:convocatoria|convocad\w+|citad\w+|once|alineacion\w*|rotacion\w*|rotar|dosific\w+|"
        r"descans\w+|unidad b|menos habituales|squad|line ?ups?|rotat\w+|rested|selectie|opstelling|"
        r"convocati|formazion\w+|turnover|tropp\w*|trupp\w*|laguttak|kader|aufstellung|composition)\b")),
    ("estado", re.compile(
        r"\b(?:racha|crisis|sin ganar|no gana|invict\w+|seguidas|consecutiv\w+|colista|"
        r"winless|unbeaten|losing run|winning run|in a row|"
        r"ongeslagen|crisi|imbattut\w+|impagos?|ultimatum)\b")),
    ("mercado", re.compile(
        r"\b(?:fich\w+|refuerzo\w*|traspas\w+|cedid\w+|cesion|sign(?:s|ed|ing)|loan\w*|joins?)\b")),
)
MERCADO_CERRADO = re.compile(
    r"\b(?:oficial|anuncia|presenta\w*|cierra|confirma\w*|official|confirm\w*|complete[sd]?|signs|unveil\w*)\b")
DECLARACION = re.compile(r"^[^:]{3,40}:\s*[\"“«'‘]|rueda de prensa|press conference|comparec")
PREVIA = re.compile(
    r"\b(?:previa|visita\w*|recibe\w*|recibir|se mide|medirse|partido|duelo|copa|eliminatoria|rival|ante|contra|"
    r"frente|preview|clash|trip|host\w*|ahead of|before|facing|against|partita|vigilia|wedstrijd|duel|tegen|"
    r"kampen|mot|matchen|derbi|derby)\b")
OTRO_ALFABETO = re.compile(r"[Ͱ-ϿЀ-ӿ؀-ۿ぀-ヿ一-鿿가-힯]")


def nombra(texto: str, club: dict) -> bool:
    """El texto nombra a este club y no a otro que se llama parecido."""
    n = norm(texto)
    for m in re.finditer(rf"\b(?:{club['patron']})\b", n):
        if club.get("ajeno") and re.match(rf"\s+(?:{club['ajeno']})\b", n[m.end():]):
            continue
        return True
    return False


_DE_RIVAL = (r"(?:ante|contra|frente a|tegen|against|versus|vs|v|mot|naar|visitar? a|recib\w+ a|medir\w* a|"
             r"enfrentar\w* a|vista dell?|convocati per|infortunati \w+|contro|gegen|face a|sustituir a)(?: el| la| al| l)?(?:l)?")


def _primera(n: str, club: dict) -> int:
    for m in re.finditer(rf"\b(?:{club['patron']})\b", n):
        if not (club.get("ajeno") and re.match(rf"\s+(?:{club['ajeno']})\b", n[m.end():])):
            return m.start()
    return -1


def es_el_sujeto(titulo: str, club: dict, rival: dict) -> bool:
    """La baja o la lista es NUESTRA: no salimos solo como rival de otro.

    «Convocatoria del Barcelona vs Zaragoza» es del Barcelona; «Sevilla: las
    bajas para medirse al Cartagena», del Sevilla.
    """
    n = norm(titulo)
    yo, otro = _primera(n, club), _primera(n, rival)
    if yo < 0:
        return False
    if re.search(rf"\b{_DE_RIVAL}(?: (?:cf|cd|ud|fc|rc|sd|ue|real|aa|kaa))?\s*$", n[:yo]) or re.search(
            r"\bal(?: (?:cf|cd|ud|fc|rc|sd|ue|real))?\s*$", n[:yo]):
        return False
    if otro < 0 or yo < otro:
        return True
    # «alineaciones probables de Granada y Athletic»: es de los dos.
    return bool(re.search(r"\b(?:alineaciones|onces|line ?ups)\b", n))


_DIRECTIVO = re.compile(r"\b(?:director deportivo|presidente|consejero|propietario|ultras?|grada)\b")


_OTRO_PARTIDO = re.compile(
    r"\b(?:contra|ante|frente al?|vs\.?|v|against|tegen|naar|mot|contro|gegen|recibir al?|visitar? al?|medirse al?)\s+"
    r"(?:el |la |los |las |al )?[A-ZÁÉÍÓÚ]")


_ALINEACION_DE_OTRO = re.compile(
    r"\b(?:[Aa]lineaciones|[Oo]nces|[Ll]ine-?ups|[Ff]ormazioni)\b|[A-ZÁÉÍÓÚ]\w+\s?[-–]\s?(?:el |la )?[A-ZÁÉÍÓÚ]\w+")


def _nombra_a_un_tercero(texto: str, club: dict, rival: dict) -> bool:
    return any(nombra(texto, c) for c in CLUBES if c["patron"] not in (club["patron"], rival["patron"]))


def clasificar(titulo: str, habla_del_cruce: bool = False) -> str:
    """Categoría, o "" si el titular no dice nada útil para el partido."""
    t = norm(titulo)
    if not t or RUIDO.search(t) or t.startswith("live ") or MARCADOR.search(str(titulo)):
        return ""
    t = FRASE_HECHA.sub(" ", t)
    rumor = bool(RUMOR.search(t))
    for nombre, patron in CATEGORIAS:
        if not patron.search(t):
            continue
        if nombre == "mercado" and (rumor or not MERCADO_CERRADO.search(t)):
            return ""
        if nombre == "bajas" and rumor and not re.search(r"\b(?:lesion\w*|injur\w+|sancion\w*)\b", t):
            return ""
        return nombre
    if rumor:
        return ""
    if habla_del_cruce and (DECLARACION.search(str(titulo).lower()) or PREVIA.search(t)):
        return "previa"
    return ""


_VACIAS = set(
    "el la los las un una de del al a en y o que con por para su sus se no es ha han tras ante contra frente sobre "
    "como the an of to in on and for with at by is are was his their from het een van op met voor il lo gli di da "
    "per cf fc ud cd".split()
)


def _palabras(item: dict) -> set[str]:
    return {w for w in norm(item.get("title")).split() if len(w) > 2 and w not in _VACIAS}


def _propios(item: dict) -> set[str]:
    """Nombres propios del titular (sin contar la primera palabra)."""
    return {norm(w) for w in re.findall(r"(?<=\s)[A-ZÁÉÍÓÚÑÖÄÜØÅ][\wáéíóúñöäüøå'-]{3,}", str(item.get("title") or ""))}


def es_la_misma(a: dict, b: dict, comunes: set[str]) -> bool:
    """Dos titulares del mismo hecho: la lesión de Julián salía nueve veces."""
    pa, pb = _palabras(a) - comunes, _palabras(b) - comunes
    if pa and pb and len(pa & pb) / min(len(pa), len(pb)) >= 0.6:
        return True
    return a.get("categoria") == b.get("categoria") and bool((_propios(a) & _propios(b)) - comunes)


def elegir(items: list[dict], club: dict, rival: dict, *, ahora: datetime | None = None, femenino: bool = False,
           rechazar=None) -> list[dict]:
    """Los pocos titulares que de verdad sirven para este partido, sin repetir."""
    ahora = ahora or datetime.now(timezone.utc)
    en_mercado = ahora.month in (1, 2, 7, 8, 9)
    candidatos = []
    for bruto in items:
        titulo, resumen = str(bruto.get("title") or ""), str(bruto.get("resumen") or "")
        fuente = str(bruto.get("source") or "")
        if len(titulo) < 15 or OTRO_ALFABETO.search(titulo + fuente):
            continue
        if bool(FEMENINO.search(norm(f"{titulo} {resumen} {fuente}"))) != femenino:
            continue
        del_club = bool(bruto.get("del_club"))
        nombrado = nombra(titulo, club)
        con_rival = nombra(titulo, rival) or (del_club and nombra(resumen, rival))
        if not nombrado and not del_club:
            continue
        tercero = _nombra_a_un_tercero(titulo, club, rival)
        # El canal del Sevilla también publica noticias de otros equipos.
        if del_club and not nombrado and tercero:
            continue
        if rechazar and rechazar(titulo, fuente):
            continue
        # La sanción al director deportivo o al presidente no quita a nadie del campo.
        if _DIRECTIVO.search(norm(f"{titulo} {resumen}")) and re.search(r"\b(?:sancion|castig)", norm(titulo)):
            continue
        categoria = clasificar(titulo, con_rival)
        if not categoria or (categoria == "mercado" and not en_mercado):
            continue
        fecha = fecha_de(bruto)
        if not fecha:
            continue
        dias = max(0.0, (ahora - fecha).total_seconds() / 86400)
        if dias > DIAS_POR_CATEGORIA.get(categoria, MAX_DIAS):
            continue
        if categoria in ("convocatoria", "bajas", "entrenador") and not con_rival:
            # «Baja contra el Getafe», y el Getafe no es el rival: otro partido.
            if tercero or _OTRO_PARTIDO.search(titulo):
                continue
            if categoria == "convocatoria" and _ALINEACION_DE_OTRO.search(titulo):
                continue
        if categoria in ("convocatoria", "bajas", "entrenador", "estado") and not es_el_sujeto(titulo, club, rival):
            # Sin nombrarnos solo vale el canal del propio club, y si no habla del rival.
            if not del_club and not nombra(fuente, club):
                continue
            if nombrado or nombra(titulo, rival):
                continue
        nota = PESO[categoria] + (2.0 if con_rival else 0.0) + (MAX_DIAS - dias) / 3 + (1.0 if del_club else 0.0)
        candidatos.append({
            "title": titulo[:190], "resumen": resumen, "source": fuente,
            "published_at": fecha.astimezone(timezone.utc).isoformat(), "link": str(bruto.get("link") or ""),
            "categoria": categoria, "del_cruce": con_rival, "del_club": del_club, "nota": round(nota + (0.5 if resumen else 0.0), 2),
        })
    candidatos.sort(key=lambda x: (-x["nota"], x["title"]))
    comunes = {"copa", "rey", "liga", "laliga", "league", "europa", "conference", "champions"}
    for c in (club, rival):
        comunes |= set(norm(c["busca"]).split()) | set(re.findall(r"[a-z]{3,}", c["patron"]))
    elegidos: list[dict] = []
    por_categoria: dict[str, int] = {}
    for item in candidatos:
        cat = item["categoria"]
        if por_categoria.get(cat, 0) >= MAX_POR_CATEGORIA[cat] or any(es_la_misma(item, e, comunes) for e in elegidos):
            continue
        por_categoria[cat] = por_categoria.get(cat, 0) + 1
        elegidos.append(item)
        if len(elegidos) >= MAX_POR_EQUIPO:
            break
    return elegidos


def reunir(equipo: str, rival: str, *, pais: str = "", pedir_canal, pedir_google, femenino: bool = False,
           rechazar=None, ahora: datetime | None = None, del_cruce: list[dict] | None = None) -> dict:
    """Noticias de un equipo para un cruce. `sin_fuentes`: no ha contestado nadie."""
    club, otro = club_de(equipo), club_de(rival)
    brutos: list[dict] = list(del_cruce or [])
    fallos: list[str] = []
    consultadas = 0
    if not femenino:
        for fuente, url in canales(club):
            consultadas += 1
            try:
                brutos.extend({**item, "del_club": True} for item in leer_rss(pedir_canal(url), fuente))
            except Exception as exc:
                fallos.append(f"{fuente}: {type(exc).__name__}")
    nombre = re.sub(r"\s*\(F\)\s*$", "", str(equipo), flags=re.IGNORECASE).strip()
    nombre = nombre.title() if nombre.isupper() else nombre
    q, edicion = consulta(club, pais_de(club, pais), femenino=nombre if femenino else "")
    consultadas += 1
    try:
        brutos.extend(leer_rss(pedir_google(q, edicion), con_resumen=False))
    except Exception as exc:
        fallos.append(f"Google News: {type(exc).__name__}")
    return {
        "version": VERSION,
        "items": elegir(brutos, club, otro, ahora=ahora, femenino=femenino, rechazar=rechazar),
        "revisadas": len(brutos),
        "fallos": fallos,
        "sin_fuentes": len(fallos) >= consultadas,
    }


def buscar_cruce(local: str, visitante: str, pedir_google) -> list[dict]:
    """Titulares que nombran a los dos. Solo hace falta fuera de España: aquí
    los canales de cada club ya traen la previa."""
    a, b = club_de(local), club_de(visitante)
    if pais_de(a) == "ES" and pais_de(b) == "ES":
        return []
    hl, gl, ceid, _ = EDICIONES["GB"]
    return leer_rss(pedir_google(f'{a["busca"]} {b["busca"]} when:5d', {"hl": hl, "gl": gl, "ceid": ceid}), con_resumen=False)
