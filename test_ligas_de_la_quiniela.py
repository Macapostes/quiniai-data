"""Todas las ligas que han salido en la quiniela tienen su clasificacion.

La J32 dejo ver que la liga escocesa llegaba sin tabla (test_tabla_escocesa).
Cruzando las quinielas desde 2019 salieron otras diez ligas en la misma
situacion, la Champions femenina tomada por Liga F, los partidos de Copa contra
equipos de Primera RFEF publicados como de LaLiga (el Sant Andreu, "12o") y
`table_quality` marcado como "muestra de tabla incompleta" en todos los partidos
de copas europeas y de Nations League.

`fixtures_ligas_quiniela.json`: clasificaciones de ESPN del 22/12/2026 (la
danesa partida en dos es la final de 2025-26) y partidos tal como estaban
publicados. `fixture_primera_rfef.txt`: las dos tablas de la Wikipedia ese dia.
"""

import copy
import json
import os
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

os.environ.setdefault("OPENAI_API_KEY", "test")
os.environ.setdefault("ANTHROPIC_API_KEY", "test")

import fuentes_espn as F  # noqa: E402
import primera_rfef as R  # noqa: E402
import snapshot_worker as w  # noqa: E402

AQUI = Path(__file__).parent
DATOS = json.loads((AQUI / "fixtures_ligas_quiniela.json").read_text(encoding="utf-8"))
CRUDAS = DATOS["standings"]
PARTIDOS = DATOS["partidos"]
WIKI = (AQUI / "fixture_primera_rfef.txt").read_text(encoding="utf-8")
HOY = date(2026, 12, 22)

# liga -> (slug, id de TheSportsDB, equipos, jornadas)
LIGAS = {
    "soccer_belgium_first_div": ("bel.1", "4338", 18, 34),
    "soccer_italy_serie_b": ("ita.2", "4394", 20, 38),
    "soccer_scotland_championship": ("sco.2", "4395", 10, 36),
    "soccer_sweden_allsvenskan": ("swe.1", "4347", 16, 30),
    "soccer_norway_eliteserien": ("nor.1", "4358", 16, 30),
    "soccer_denmark_superliga": ("den.1", "4340", 12, 32),
    "soccer_usa_mls": ("usa.1", "4346", 15, 34),
    "soccer_brazil_campeonato": ("bra.1", "4351", 20, 38),
    "soccer_finland_veikkausliiga": ("fin.1", "4636", 12, 32),
    "soccer_league_of_ireland": ("irl.1", "4643", 10, 36),
}


def _tabla(slug: str, crudas: dict | None = None) -> dict:
    return F.clasificacion_de_slug((crudas or CRUDAS).get(slug) or {}, slug)


def _grupos(slug: str) -> dict:
    return F.clasificacion_por_grupos(CRUDAS.get(slug) or {})


def _pasada(partido: dict, *, eventos=None, tablas=None, grupos=None, rfef=False) -> dict:
    """Lo que hace el ciclo con un partido, sin red y dos dias antes."""
    m = copy.deepcopy(partido)
    ahora = w._parse_iso_datetime(m["kickoff"]) - timedelta(days=2)
    grupos_rfef = R.grupos(WIKI, HOY)[0] if rfef else {}
    with mock.patch.object(w, "_espn_clasificacion", side_effect=tablas or _tabla), \
            mock.patch.object(w, "_espn_clasificacion_por_grupos", side_effect=grupos or _grupos), \
            mock.patch.object(w, "_espn_eventos_del_dia", side_effect=eventos or (lambda slug, dia: [])), \
            mock.patch.object(w, "_primera_rfef_grupos", return_value=grupos_rfef), \
            mock.patch.object(w, "_forma_todas_las_competiciones", return_value={}), \
            mock.patch.object(w, "_aplicar_fuente_uefa", return_value=[]):
        w._aplicar_primera_rfef(m, ahora)
        w._aplicar_fuentes_espn(m, ahora)
        w._proximos_con_su_competicion(m)
    return m


def _partido(local: str, visitante: str, liga: str = "league_unresolved", dia: str = "2026-12-26") -> dict:
    return {
        "local": local, "visitante": visitante, "local_lae": local, "visitante_lae": visitante,
        "kickoff": f"{dia}T15:00:00Z", "league": liga, "league_name": w._league_display_name(liga),
        "history_context": {
            "home": {"table": {}}, "away": {"table": {}},
            "table_quality": {"valid": False, "reason": "tabla vacia"},
        },
        "competition_context": {"season_preview": {"active": True, "guidance": "Sin clasificacion util."}},
    }


def _puestos(m: dict) -> tuple:
    h = m["history_context"]
    return tuple((h[c].get("table") or {}).get("position") for c in ("home", "away"))


class LigasNuevas(unittest.TestCase):
    def test_cada_liga_tiene_slug_equipos_y_jornadas(self):
        for liga, (slug, _, equipos, jornadas) in LIGAS.items():
            with self.subTest(liga=liga):
                self.assertEqual(F.slugs_para_partido(liga, femenino=False, selecciones=False), [slug])
                self.assertIn(slug, F.SLUGS_CON_CLASIFICACION)
                self.assertEqual(w.LEAGUE_EXPECTED_TEAMS[liga], equipos)
                self.assertEqual(w._league_total_rounds({}, equipos, liga), jornadas)

    def test_el_id_del_proveedor_lleva_a_la_misma_liga(self):
        """No se piden a The Odds API: llegan con el id de TheSportsDB."""
        for liga, (slug, ident, _, _) in LIGAS.items():
            with self.subTest(liga=liga):
                self.assertEqual(w._infer_league_key_from_sportsdb({"idLeague": ident}), liga)
                canonica = w._canonical_league_key(f"sportsdb_{ident}")
                if canonica != f"sportsdb_{ident}":
                    self.assertEqual(canonica, liga)
                self.assertFalse(w._league_display_name(liga).startswith("soccer_"))

    def test_partidos_de_quiniela_con_su_puesto(self):
        casos = [
            ("soccer_belgium_first_div", "AMBERES", "ST. LIEJA", "Antwerp", "Standard Liege"),
            ("soccer_belgium_first_div", "CERCLE BRUJAS", "MALINAS", "Cercle Brugge KSV", "KV Mechelen"),
            ("soccer_scotland_championship", "RAITH ROVERS", "DUNFERMLINE", None, None),
            ("soccer_denmark_superliga", "COPENHAGUE", "BRONDBY", "F.C. København", "Brøndby IF"),
            ("soccer_denmark_superliga", "AARHUS", "NORDSJAELLAND", "AGF", "FC Nordsjælland"),
        ]
        for liga, local, visitante, espn_l, espn_v in casos:
            with self.subTest(partido=f"{local} - {visitante}"):
                m = _pasada(_partido(local, visitante, liga))
                h = m["history_context"]
                self.assertNotIn(None, _puestos(m))
                self.assertTrue(h["table_quality"]["valid"], h["table_quality"])
                if espn_l:
                    self.assertEqual(h["home"]["table"]["espn_team"], espn_l)
                    self.assertEqual(h["away"]["table"]["espn_team"], espn_v)
                self.assertNotIn("sin clasificacion util", json.dumps(m, ensure_ascii=False).lower())

    def test_suecia_y_noruega_tambien_con_espn(self):
        for liga in ("soccer_sweden_allsvenskan", "soccer_norway_eliteserien"):
            slug = LIGAS[liga][0]
            local, visitante = list(_tabla(slug))[:2]
            with self.subTest(liga=liga):
                m = _pasada(_partido(local, visitante, liga, "2026-11-20"))
                self.assertEqual(_puestos(m), (1, 2))
                self.assertEqual(m["history_context"]["table_quality"]["source"], "espn-standings")

    def test_sin_temporada_no_se_inventa_tabla(self):
        """Finlandia e Irlanda salen vacias en ESPN en invierno."""
        for liga, a, b in (
            ("soccer_finland_veikkausliiga", "HJK", "KUPS"),
            ("soccer_league_of_ireland", "SHAMROCK ROVERS", "BOHEMIANS"),
        ):
            with self.subTest(liga=liga):
                self.assertEqual(_puestos(_pasada(_partido(a, b, liga))), (None, None))

    def test_dinamarca_partida_tiene_puesto_correlativo(self):
        tabla = F.clasificacion_de_slug(CRUDAS["den.1-partida"], "den.1")
        self.assertEqual(sorted(f["position"] for f in tabla.values()), list(range(1, 13)))
        lider = min(tabla.values(), key=lambda f: f["position"])
        self.assertEqual(lider["points"], max(f["points"] for f in tabla.values()))

    def test_descenso_sin_linea_no_es_urgencia(self):
        """La MLS no desciende: salia "high" para todos los equipos."""
        ctx = w._relegation_context("soccer_usa_mls", _tabla("usa.1"), next(iter(_tabla("usa.1"))))
        self.assertFalse(ctx["available"])


class Mls(unittest.TestCase):
    def setUp(self):
        self.tabla = _tabla("usa.1")
        self.por = {}
        for nombre, fila in self.tabla.items():
            self.por.setdefault(fila["conference"], []).append(nombre)

    def test_el_puesto_es_el_de_su_conferencia(self):
        self.assertEqual(sorted(len(v) for v in self.por.values()), [15, 15])
        for nombres in self.por.values():
            self.assertEqual(sorted(self.tabla[n]["position"] for n in nombres), list(range(1, 16)))

    def test_misma_conferencia(self):
        a, b = next(iter(self.por.values()))[:2]
        m = _pasada(_partido(a, b, "soccer_usa_mls", "2026-07-18"))
        self.assertNotIn(None, _puestos(m))
        self.assertEqual(m["history_context"]["table_quality"]["teams"], 15)

    def test_este_contra_oeste_no_es_duelo_directo(self):
        este, oeste = [v[0] for v in self.por.values()]
        m = _pasada(_partido(este, oeste, "soccer_usa_mls", "2026-07-18"))
        h, cc = m["history_context"], m["competition_context"]
        self.assertTrue(h["table_quality"]["valid"])
        self.assertNotEqual(h["home"]["table"]["conference"], h["away"]["table"]["conference"])
        self.assertFalse(cc["direct_rivalry"]["is_direct_rivalry"])


class ChampionsFemenina(unittest.TestCase):
    def test_la_j22_es_champions_y_no_liga_f(self):
        self.assertEqual(len(PARTIDOS["j22_femenina"]), 8)
        for partido in PARTIDOS["j22_femenina"]:
            with self.subTest(partido=f"{partido['local']} - {partido['visitante']}"):
                m = _pasada(partido)
                h = m["history_context"]
                self.assertEqual(m["league"], "soccer_uefa_womens_champions_league")
                self.assertNotIn(None, _puestos(m))
                self.assertTrue(h["table_quality"]["valid"], h["table_quality"])
                self.assertEqual(h["table_quality"]["teams"], 18)
                self.assertEqual(m["competition_context"]["season_context_phase"]["total_rounds"], 6)

    def test_un_partido_de_liga_f_sigue_en_liga_f(self):
        liga_f = {n: {"team": n, "position": i + 1, "played": 10, "points": 20 - i}
                  for i, n in enumerate(("Barcelona", "Real Madrid", "Atlético Madrid", "Sevilla"))}
        m = _partido("BARCELONA (F)", "R.MADRID (F)", "sportsdb_5106")
        with mock.patch.object(w, "_espn_clasificacion",
                               side_effect=lambda s: liga_f if s == "esp.w.1" else _tabla(s)), \
                mock.patch.object(w, "_espn_eventos_del_dia", return_value=[]):
            self.assertEqual(w._corregir_competicion_femenina(m), "")
        self.assertEqual(m["league"], "sportsdb_5106")
        self.assertEqual(F.slugs_para_partido("sportsdb_5106", femenino=True, selecciones=False), ["esp.w.1"])


class CalidadDeTablaEnEuropa(unittest.TestCase):
    def test_asi_se_publicaron(self):
        """Con los dos puestos delante y la tabla marcada como incompleta."""
        malos = [p for p in PARTIDOS["j24"] + PARTIDOS["j22_selecciones"]
                 if not p["history_context"]["table_quality"]["valid"]]
        self.assertGreaterEqual(len(malos), 6)
        for p in malos:
            q = p["history_context"]["table_quality"]
            self.assertIn(0, (q["home_played"], q["away_played"]))

    def test_champions_j24(self):
        for partido in PARTIDOS["j24"]:
            with self.subTest(partido=f"{partido['local']} - {partido['visitante']}"):
                m = _pasada(partido)
                q = m["history_context"]["table_quality"]
                self.assertTrue(q["valid"], q)
                self.assertEqual((q["teams"], q["home_played"], q["away_played"]), (36, 6, 6))
                fiab = m["competition_context"]["table_reliability"]
                self.assertEqual(fiab["regime"], "early_sample")
                self.assertTrue(fiab["positions_usable"])
                self.assertFalse(fiab["objectives_usable"], "en la fase liga no hay objetivos de liga")
                self.assertEqual(m["competition_context"]["season_context_phase"]["total_rounds"], 8)

    def test_nations_league_grupo_de_cuatro(self):
        for partido in PARTIDOS["j22_selecciones"]:
            with self.subTest(partido=f"{partido['local']} - {partido['visitante']}"):
                m = _pasada(partido)
                q = m["history_context"]["table_quality"]
                self.assertTrue(q["valid"], q)
                self.assertEqual((q["teams"], q["scope"]), (4, "group"))
                self.assertGreater(min(q["home_played"], q["away_played"]), 0)
                self.assertTrue(m["competition_context"]["table_reliability"]["positions_usable"])
                self.assertNotIn("sin clasificacion util", json.dumps(m, ensure_ascii=False).lower())

    def test_una_liga_con_cuatro_equipos_sigue_sin_valer(self):
        """El minimo de ocho se mantiene fuera de los grupos."""
        corta = dict(list(_tabla("esp.1").items())[:4])
        a, b = list(corta)[:2]
        self.assertFalse(w._table_quality_snapshot(corta, a, b, "soccer_spain_la_liga")["valid"])

    def test_un_equipo_que_no_esta_no_se_da_por_bueno(self):
        q = w._table_quality_snapshot(_tabla("uefa.champions"), "Arsenal", "Getafe", "soccer_uefa_champs_league")
        self.assertEqual(q["away_played"], 0)
        self.assertFalse(q["valid"])


class PrimeraRfef(unittest.TestCase):
    def test_los_dos_grupos_completos(self):
        grupos, descartes = R.grupos(WIKI, HOY)
        self.assertEqual(descartes, [])
        self.assertEqual({k: len(v) for k, v in grupos.items()}, {"1": 20, "2": 20})

    def test_una_tabla_que_no_cuadra_se_descarta(self):
        """La puede editar cualquiera: una victoria de mas y fuera el grupo."""
        grupos, descartes = R.grupos(WIKI.replace("|win_ARE=3|", "|win_ARE=9|"), HOY)
        self.assertNotIn("1", grupos)
        self.assertIn("2", grupos)
        self.assertTrue(descartes)

    def test_una_tabla_vieja_se_descarta(self):
        self.assertEqual(R.grupos(WIKI, date(2027, 2, 15))[0], {})

    def test_partido_de_liga_con_nombres_del_boleto(self):
        for local, visitante, puestos in (
            ("ZAMORA", "MERIDA", (15, 8)),
            ("HERCULES", "ANTEQUERA", (9, 7)),
            ("R.FERROL", "PONFERRADINA", (7, 11)),
        ):
            with self.subTest(partido=f"{local} - {visitante}"):
                m = _pasada(_partido(local, visitante), rfef=True)
                self.assertEqual(m["league"], R.LIGA)
                self.assertEqual(_puestos(m), puestos)
                self.assertTrue(m["history_context"]["table_quality"]["valid"])
                self.assertTrue(m["competition_context"]["table_reliability"]["positions_usable"])

    def test_los_de_primera_no_son_sus_parecidos(self):
        """RAYO se parece al Rayo Majadahonda y ATH.CLUB al Bilbao Athletic."""
        for local, visitante in (("RAYO", "ATH.CLUB"), ("AT.MADRID", "R.SOCIEDAD")):
            m = _pasada(_partido(local, visitante, "soccer_spain_la_liga"), rfef=True)
            self.assertEqual(m["league"], "soccer_spain_la_liga")
            self.assertNotIn(None, _puestos(m))

    def test_la_copa_no_es_la_liga(self):
        """J30: el Sant Andreu salia 12o de LaLiga."""
        self.assertEqual(len(PARTIDOS["j30_copa"]), 4)
        for partido in PARTIDOS["j30_copa"]:
            with self.subTest(partido=f"{partido['local']} - {partido['visitante']}"):
                m = _pasada(partido, rfef=True)
                h, cc = m["history_context"], m["competition_context"]
                self.assertEqual(m["league"], "soccer_spain_copa_del_rey")
                self.assertEqual(h["home"]["table"], {}, "su puesto no es de la liga del rival")
                self.assertEqual(h["home"]["own_league_table"]["league_key"], R.LIGA)
                self.assertIn("de Primera RFEF", cc["competitive_stakes_label"])
                self.assertIn("de Primera División", cc["competitive_stakes_label"])
                self.assertEqual((cc["home_objective"], cc["away_objective"]), ({}, {}))

    def test_sin_fuente_el_partido_queda_como_estaba(self):
        partido = PARTIDOS["j30_copa"][0]
        self.assertEqual(_pasada(partido, rfef=False)["league"], partido["league"])


class Andorra(unittest.TestCase):
    def test_j8_y_j9_con_puesto(self):
        for partido in PARTIDOS["andorra"]:
            m = _pasada(partido)
            self.assertNotIn(None, _puestos(m))
            self.assertTrue(m["history_context"]["table_quality"]["valid"])

    def test_todas_sus_formas_son_el_mismo_equipo(self):
        for tabla, esperado in ((_tabla("esp.2"), "FC Andorra"),
                                ({**{f"Equipo {i}": {"team": f"Equipo {i}", "played": 7} for i in range(21)},
                                  "Andorra": {"team": "Andorra", "played": 7}}, "Andorra")):
            for nombre in ("ANDORRA FC", "Andorra CF", "FC Andorra"):
                with self.subTest(nombre=nombre, esperado=esperado):
                    nombres = w._nombres_del_lado({"local": nombre}, "local")
                    fila = w._lookup_table_row(tabla, nombre) or w._espn_fila_de(tabla, nombres, w._similitud_espn)
                    self.assertEqual(fila.get("team"), esperado)


class TorneosDeSelecciones(unittest.TestCase):
    @staticmethod
    def _con_jugados(slug: str, jugados: int) -> dict:
        grupos = copy.deepcopy(_grupos(slug))
        for fila in grupos.values():
            fila["played"], fila["points"] = jugados, min(fila["points"], 3 * jugados)
        return grupos

    def _mundial(self, jugados: int) -> dict:
        grupos = self._con_jugados("fifa.world", jugados)
        g = next(iter(grupos.values()))["group"]
        a, b = [n for n, f in grupos.items() if f["group"] == g][:2]
        return _pasada(_partido(a, b, "soccer_fifa_world_cup", "2026-06-20"), grupos=lambda s: grupos)

    def test_solo_se_preguntan_en_verano(self):
        invierno = F.slugs_para_partido("", femenino=False, selecciones=True, mes=11)
        verano = F.slugs_para_partido("", femenino=False, selecciones=True, mes=6)
        self.assertFalse(set(F.SLUGS_TORNEOS) & set(invierno))
        self.assertEqual(tuple(verano[:4]), F.SLUGS_TORNEOS)
        mujeres = F.slugs_para_partido("", femenino=True, selecciones=True, mes=7)
        self.assertFalse(set(mujeres) & set(F.SLUGS_SELECCIONES + F.SLUGS_TORNEOS))
        self.assertIn("fifa.wwc", mujeres)

    def test_en_la_fase_de_grupos_cuenta_el_puesto_del_grupo(self):
        m = self._mundial(2)
        h = m["history_context"]
        self.assertEqual(h["home"]["table"]["scope"], "group")
        self.assertIn("Mundial", h["home"]["table"]["position_label"])
        self.assertTrue(h["table_quality"]["valid"], h["table_quality"])

    def test_con_el_grupo_acabado_o_sin_empezar_no_hay_puesto(self):
        for jugados in (0, 3):
            with self.subTest(jugados=jugados):
                self.assertEqual(_puestos(self._mundial(jugados)), (None, None))

    def test_los_sub23_de_los_juegos(self):
        grupos = _grupos("fifa.olympics")
        nombre = next(n for n in grupos if n.endswith(" U23"))
        self.assertEqual(w._fila_de_grupo(grupos, [nombre[:-4]]).get("team"), nombre)


if __name__ == "__main__":
    unittest.main()
