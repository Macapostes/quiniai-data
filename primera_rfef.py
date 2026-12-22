"""Clasificacion de Primera RFEF (Primera Federacion).

Sale en la quiniela en los parones de selecciones y es el rival pequeno en la
Copa. ESPN no la tiene (esp.3 da 400), TheSportsDB gratis solo devuelve cinco
filas y la pagina de rfef.es no sirve la tabla en el HTML. La unica fuente
abierta y completa es la tabla de la temporada en la Wikipedia en ingles, que
se actualiza cada jornada citando a la RFEF.

Como la puede editar cualquiera, la tabla solo vale si cuadra sola: 20 equipos,
tantas victorias como derrotas, empates pares, goles a favor igual a goles en
contra, puntos en orden descendente y una fecha de actualizacion reciente. Un
grupo que no cuadra se descarta entero; mejor sin tabla que con una falsa.

Este modulo solo interpreta: la peticion (y su cache) la hace quien lo llama.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta

LIGA = "soccer_spain_primera_rfef"
NOMBRE = "Primera RFEF"
FUENTE = "wikipedia-primera-federacion"
API_URL = "https://en.wikipedia.org/w/api.php"
EQUIPOS_POR_GRUPO = 20
JORNADAS = 38
# En los parones de Navidad la tabla puede pasar tres semanas sin tocarse.
DIAS_MAXIMOS_SIN_ACTUALIZAR = 21


def titulo(dia: date) -> str:
    inicio = dia.year if dia.month >= 7 else dia.year - 1
    # El guion es el largo (–), que es el del titulo de la pagina.
    return f"{inicio}–{(inicio + 1) % 100:02d} Primera Federación"


def parametros(dia: date) -> dict:
    return {
        "action": "query",
        "prop": "revisions",
        "rvprop": "timestamp|content",
        "rvslots": "main",
        "format": "json",
        "redirects": "1",
        "titles": titulo(dia),
    }


def texto_de_respuesta(payload: object) -> str:
    paginas = ((payload or {}).get("query") or {}).get("pages") if isinstance(payload, dict) else None
    for pagina in (paginas or {}).values():
        for revision in pagina.get("revisions") or []:
            texto = ((revision.get("slots") or {}).get("main") or {}).get("*")
            if texto:
                return str(texto)
    return ""


def _nombres(bruto: str) -> tuple[str, str]:
    """"[[CF Lugo|Lugo]]" -> ("Lugo", "CF Lugo")."""
    enlace = re.search(r"\[\[([^\]|]+)(?:\|([^\]]+))?\]\]", bruto)
    if not enlace:
        limpio = bruto.strip()
        return limpio, limpio
    completo = enlace.group(1).strip()
    return (enlace.group(2) or completo).strip(), completo


def _fecha(bruto: str) -> date | None:
    try:
        return datetime.strptime(bruto.strip(), "%d %B %Y").date()
    except ValueError:
        return None


def _grupo(bloque: str, codigo: str) -> tuple[dict, str]:
    """(filas, motivo): las filas del grupo, o {} y por que no vale."""
    orden = re.search(r"\|\s*team_order\s*=\s*([^\n|]+)", bloque)
    siglas = [s.strip() for s in (orden.group(1) if orden else "").split(",") if s.strip()]
    if len(siglas) != EQUIPOS_POR_GRUPO or len(set(siglas)) != len(siglas):
        return {}, f"{len(siglas)} equipos en vez de {EQUIPOS_POR_GRUPO}"

    def _n(campo: str, sigla: str) -> int | None:
        m = re.search(rf"\|\s*{campo}_{re.escape(sigla)}\s*=\s*([−-]?\d+)", bloque)
        return int(m.group(1).replace("−", "-")) if m else None

    filas: dict[str, dict] = {}
    for puesto, sigla in enumerate(siglas, 1):
        g, e, p, gf, gc = (_n(c, sigla) for c in ("win", "draw", "loss", "gf", "ga"))
        nombre = re.search(rf"\|\s*name_{re.escape(sigla)}\s*=\s*(\[\[[^\]]+\]\]|[^\n|]+)", bloque)
        if nombre is None or None in (g, e, p, gf, gc):
            return {}, f"faltan datos de {sigla}"
        corto, completo = _nombres(nombre.group(1))
        filas[corto] = {
            "team": corto,
            "full_name": completo,
            "position": puesto,
            "played": g + e + p,
            "points": 3 * g + e + (_n("adjust_points", sigla) or 0),
            "wins": g,
            "draws": e,
            "losses": p,
            "goals_for": gf,
            "goals_against": gc,
            "goal_diff": gf - gc,
            "group": codigo,
            "group_size": len(siglas),
            "scope": "domestic",
            "league_key": LIGA,
            "league_name": NOMBRE,
            "source": FUENTE,
        }
    lista = list(filas.values())
    if len(lista) != EQUIPOS_POR_GRUPO:
        return {}, "nombres repetidos"
    if sum(f["wins"] for f in lista) != sum(f["losses"] for f in lista):
        return {}, "las victorias no cuadran con las derrotas"
    if sum(f["draws"] for f in lista) % 2:
        return {}, "numero impar de empates"
    if sum(f["goals_for"] for f in lista) != sum(f["goals_against"] for f in lista):
        return {}, "los goles a favor no cuadran con los goles en contra"
    if max(f["played"] for f in lista) > JORNADAS:
        return {}, "mas partidos que jornadas"
    if any(a["points"] < b["points"] for a, b in zip(lista, lista[1:])):
        return {}, "el orden no sigue los puntos"
    return filas, ""


def grupos(texto: str, dia: date) -> tuple[dict[str, dict], list[str]]:
    """({"1": filas, "2": filas}, motivos de los grupos descartados)."""
    salida: dict[str, dict] = {}
    descartes: list[str] = []
    for bloque in re.split(r"\{\{\s*#invoke:\s*Sports table", str(texto or ""))[1:]:
        # Tras la tabla viene la de resultados, que repite los name_XXX.
        bloque = re.split(r"\{\{\s*#invoke:\s*Sports results", bloque)[0]
        seccion = re.search(r"\|\s*section\s*=\s*Group\s*(\d)", bloque)
        if not seccion or seccion.group(1) in salida:
            continue
        codigo = seccion.group(1)
        actualizada = re.search(r"\|\s*update\s*=\s*([^\n|]*)", bloque)
        fecha = _fecha(actualizada.group(1)) if actualizada else None
        if fecha is None or not (
            dia - timedelta(days=DIAS_MAXIMOS_SIN_ACTUALIZAR) <= fecha <= dia + timedelta(days=1)
        ):
            descartes.append(f"grupo {codigo}: sin actualizar ({(actualizada.group(1).strip() if actualizada else '') or 'sin fecha'})")
            continue
        filas, motivo = _grupo(bloque, codigo)
        if not filas:
            descartes.append(f"grupo {codigo}: {motivo}")
            continue
        for fila in filas.values():
            fila["updated"] = fecha.isoformat()
        salida[codigo] = filas
    return salida, descartes
