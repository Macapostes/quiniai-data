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


if __name__ == "__main__":
    unittest.main()
