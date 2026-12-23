"""La liga escocesa tiene clasificacion (J32, 22/12/2026).

En la J32 los cuatro partidos escoceses (Celtic - Motherwell, Dundee - St.
Mirren, Falkirk - Dundee United y St. Johnstone - Aberdeen) llegaban al backend
con table_quality {"valid": false, "reason": "tabla vacia"}, 0 equipos en la
tabla y "round 1" del proveedor: la IA leia "arranque de temporada" en
diciembre. TheSportsDB da la tabla vacia y la liga no estaba en el mapa de ESPN.

Ademas la liga escocesa no es de ida y vuelta: tres vueltas (33 jornadas) y
cinco mas tras partirse en dos grupos, 38 en total. Con la cuenta de ida y
vuelta salian 22 y en diciembre decia "final de temporada".

`fixtures_escocia_j32.json` es la clasificacion de ESPN de ese dia (12 equipos,
18-19 jugados) y los cuatro partidos tal como llegaban.
"""

import copy
import json
import os
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("OPENAI_API_KEY", "test")
os.environ.setdefault("ANTHROPIC_API_KEY", "test")

import fuentes_espn as F  # noqa: E402
import snapshot_worker as w  # noqa: E402

DATOS = json.loads((Path(__file__).parent / "fixtures_escocia_j32.json").read_text(encoding="utf-8"))
TABLA = F.clasificacion(DATOS["standings"])
# Puestos de ESPN ese dia.
PUESTOS = {
    "CELTIC": 2, "MOTHERWELL": 8, "DUNDEE": 9, "ST. MIRREN": 7,
    "FALKIRK": 4, "DUNDEE UNITED": 5, "ST.JOHNSTONE": 6, "ABERDEEN": 11,
}


def _refrescar(partido: dict) -> tuple[dict, list[str]]:
    m = copy.deepcopy(partido)
    slugs = F.slugs_para_partido(m["league"], femenino=False, selecciones=False)
    with mock.patch.object(w, "_espn_clasificacion", return_value=TABLA):
        cambios = w._refrescar_tabla_con_espn(m, slugs[0])
    return m, cambios


class TablaEscocesa(unittest.TestCase):
    def test_la_escocesa_tiene_su_clasificacion_de_espn(self):
        self.assertEqual(F.slugs_para_partido("soccer_spl", femenino=False, selecciones=False), ["sco.1"])
        self.assertIn("sco.1", F.SLUGS_CON_CLASIFICACION)
        self.assertEqual(len(TABLA), 12)

    def test_los_cuatro_partidos_de_la_j32_llegan_con_tabla(self):
        for partido in DATOS["partidos"]:
            with self.subTest(partido=f"{partido['local']} - {partido['visitante']}"):
                m, _ = _refrescar(partido)
                historia = m["history_context"]
                self.assertTrue(historia["table_quality"]["valid"])
                self.assertEqual(historia["table_quality"]["source"], "espn-standings")
                fiab = m["competition_context"]["table_reliability"]
                self.assertEqual(fiab["teams_ranked"], 12)
                self.assertTrue(fiab["positions_usable"])
                for lado, clave in (("local", "home"), ("visitante", "away")):
                    self.assertEqual(historia[clave]["table"]["position"], PUESTOS[partido[lado]], partido[lado])

    def test_el_dundee_no_es_el_dundee_united(self):
        dundee = next(p for p in DATOS["partidos"] if p["local"] == "DUNDEE")
        falkirk = next(p for p in DATOS["partidos"] if p["local"] == "FALKIRK")
        m1, _ = _refrescar(dundee)
        m2, _ = _refrescar(falkirk)
        self.assertEqual(m1["history_context"]["home"]["table"]["espn_team"], "Dundee")
        self.assertEqual(m2["history_context"]["away"]["table"]["espn_team"], "Dundee United")

    def test_en_diciembre_es_tramo_medio_y_no_final_de_temporada(self):
        m, _ = _refrescar(DATOS["partidos"][0])
        fase = m["competition_context"]["season_context_phase"]
        self.assertEqual(fase["total_rounds"], 38)
        self.assertEqual(fase["key"], "middle")

    def test_la_jornada_1_del_proveedor_se_descarta(self):
        m, cambios = _refrescar(DATOS["partidos"][0])
        ev = m["structured_context"]["event_context"]
        self.assertEqual(ev["round"], "")
        self.assertEqual(ev["round_provider"], "1")
        self.assertTrue(any("descartada" in c for c in cambios))

    def test_una_jornada_creible_no_se_toca(self):
        partido = copy.deepcopy(DATOS["partidos"][0])
        partido["structured_context"]["event_context"]["round"] = "19"
        m, _ = _refrescar(partido)
        self.assertEqual(m["structured_context"]["event_context"]["round"], "19")

    def test_las_ligas_de_ida_y_vuelta_siguen_igual(self):
        self.assertEqual(w._league_total_rounds({}, 20, "soccer_epl"), 38)
        self.assertEqual(w._league_total_rounds({}, 22, "soccer_spain_segunda_division"), 42)
        self.assertEqual(w._league_total_rounds({}, 12), 22)


class TablaDeDosTemporadas(unittest.TestCase):
    """J32, ciclo del 23/12 a las 06:29 UTC: el Dundee, 14o con 37 jugados.

    La tabla de respaldo sale de los resultados del ultimo ano. Como llevaba mas
    partidos que ESPN se daba por mas reciente y no se cambiaba nunca.
    """

    MEZCLADA = {
        "team": "Dundee FC", "played": 37, "points": 41, "goals_for": 57,
        "goals_against": 73, "goal_diff": -16, "position": 14,
    }

    def _dundee(self, **cambios) -> dict:
        partido = copy.deepcopy(next(p for p in DATOS["partidos"] if p["local"] == "DUNDEE"))
        partido["history_context"]["home"]["table"] = {**self.MEZCLADA, **cambios}
        return partido

    def test_37_jugados_con_la_liga_en_19_deja_paso_a_espn(self):
        m, _ = _refrescar(self._dundee())
        fila = m["history_context"]["home"]["table"]
        self.assertEqual((fila["position"], fila["played"], fila["points"]), (9, 19, 20))
        self.assertEqual((fila["source"], fila["espn_team"]), ("espn-standings", "Dundee"))

    def test_el_dundee_united_sigue_siendo_el_dundee_united(self):
        partido = copy.deepcopy(next(p for p in DATOS["partidos"] if p["local"] == "FALKIRK"))
        partido["history_context"]["away"]["table"] = {**self.MEZCLADA, "team": "Dundee United"}
        m, _ = _refrescar(partido)
        fila = m["history_context"]["away"]["table"]
        self.assertEqual((fila["espn_team"], fila["position"]), ("Dundee United", 5))

    def test_un_puesto_mayor_que_la_liga_no_vale_aunque_cuadren_los_jugados(self):
        m, _ = _refrescar(self._dundee(played=20))
        self.assertEqual(m["history_context"]["home"]["table"]["position"], 9)

    def test_sin_fila_de_espn_se_quita_el_puesto_imposible(self):
        with mock.patch.object(w, "_espn_fila_de", return_value={}):
            m, _ = _refrescar(self._dundee())
        self.assertIsNone(m["history_context"]["home"]["table"]["position"])
        self.assertIn("home", m["history_context"]["table_freshness"]["stale_sides"])

    def test_una_tabla_propia_con_un_partido_mas_se_respeta(self):
        """ESPN puede ir una jornada por detras: para eso esta la guarda."""
        m, _ = _refrescar(self._dundee(played=20, points=23, position=6))
        fila = m["history_context"]["home"]["table"]
        self.assertEqual((fila["played"], fila["points"], fila["position"]), (20, 23, 6))

    def test_los_objetivos_se_rehacen_aunque_la_liga_no_haya_avanzado(self):
        """El Dundee salia sin objetivo: el regimen ya estaba en 18.5 jornadas."""
        partido = self._dundee()
        partido["competition_context"] = {
            "table_reliability": w._table_reliability(TABLA, "soccer_spl"),
            "home_objective": {}, "away_objective": {}, "competitive_stakes_label": "",
        }
        m, _ = _refrescar(partido)
        self.assertTrue(m["competition_context"]["home_objective"].get("objective_key"))


def _pasada_espn(partido: dict, tabla: dict = TABLA) -> dict:
    """La pasada completa de ESPN, sin red, dias antes del partido."""
    m = copy.deepcopy(partido)
    competicion = m.setdefault("competition_context", {})
    competicion["competitive_stakes_label"] = (
        "sin clasificacion util: tabla incompleta o inexistente. "
        "No hay ni lider, ni descenso, ni puestos europeos que perseguir"
    )
    competicion["season_preview"] = {"active": True, "guidance": "Sin clasificacion util. Apoyate en cuotas"}
    competicion["season_transition"] = {"active": True}
    m["focus_ai_briefing"] = w._focus_match_ai_briefing(m)
    ahora = w._parse_iso_datetime(m["kickoff"]) - w.timedelta(days=4)
    with mock.patch.object(w, "_espn_clasificacion", return_value=tabla), \
            mock.patch.object(w, "_espn_eventos_del_dia", return_value=[]), \
            mock.patch.object(w, "_refrescar_forma_con_espn", return_value=False), \
            mock.patch.object(w, "_rellenar_proximos_con_espn", return_value=[]):
        w._aplicar_fuentes_espn(m, ahora)
    return m


class ObjetivosConLaTablaDeEspn(unittest.TestCase):
    """La tabla llegaba bien y al lado seguia "sin clasificacion util"."""

    def _partido(self, local: str) -> dict:
        return _pasada_espn(next(p for p in DATOS["partidos"] if p["local"] == local))

    def test_nada_en_el_partido_niega_la_tabla(self):
        for partido in DATOS["partidos"]:
            with self.subTest(partido=partido["local"]):
                m = _pasada_espn(partido)
                self.assertNotIn("clasificacion util", json.dumps(m, ensure_ascii=False).lower())
                self.assertFalse(m["competition_context"]["season_preview"]["active"])
                self.assertFalse(m["competition_context"]["season_transition"]["active"])

    def test_el_celtic_persigue_el_titulo_tambien_en_senales_y_briefing(self):
        m = self._partido("CELTIC")
        objetivo = m["competition_context"]["home_objective"]
        self.assertEqual(objetivo["objective_key"], "title")
        self.assertEqual(objetivo["gap_points"], 2)
        self.assertEqual(m["match_signals"]["home_must_win_index"], objetivo["must_win_index"])
        self.assertEqual(m["analytics_context"]["home_must_win_index"], objetivo["must_win_index"])
        self.assertGreater(objetivo["must_win_index"], 0)
        self.assertEqual(m["focus_ai_briefing"]["contexto_deportivo"]["objetivo_local"], objetivo["summary"])

    def test_cuarto_contra_quinto_no_es_un_duelo_por_la_salvacion(self):
        m = self._partido("FALKIRK")
        for lado in ("home", "away"):
            self.assertEqual(m["competition_context"][f"{lado}_objective"]["objective_key"], "top_six")
        self.assertNotIn("salvacion", m["competition_context"]["competitive_stakes_label"])

    def test_el_undecimo_si_pelea_la_salvacion(self):
        m = self._partido("ST.JOHNSTONE")
        self.assertEqual(m["competition_context"]["away_objective"]["objective_key"], "survival")

    def test_con_muestra_corta_la_etiqueta_cuenta_las_jornadas_de_espn(self):
        tabla = {k: {**v, "played": 6} for k, v in TABLA.items()}
        m = _pasada_espn(DATOS["partidos"][0], tabla)
        competicion = m["competition_context"]
        self.assertTrue(competicion["competitive_stakes_label"].startswith("muestra corta (6 jornadas)"))
        self.assertEqual(competicion["home_objective"], {})

    def test_si_falta_un_equipo_en_la_tabla_no_se_inventan_objetivos(self):
        partido = copy.deepcopy(DATOS["partidos"][0])
        m = {**partido, "competition_context": {"competitive_stakes_label": "lo de antes"}}
        w._recalcular_regimen_con_espn(m, TABLA, "soccer_spl", {"home": "Celtic"})
        self.assertNotIn("home_objective", m["competition_context"])
        self.assertEqual(m["competition_context"]["competitive_stakes_label"], "lo de antes")


if __name__ == "__main__":
    unittest.main()
