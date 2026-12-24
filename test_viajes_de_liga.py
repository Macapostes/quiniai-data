"""J32 (24/12/2026): Kilmarnock - Rangers con 1.549 km y Celtic - Motherwell con 531."""
import collections
import unittest
from unittest import mock

import calidad_europea
import snapshot_worker as worker
from clubes_estadios import CLUBES, PAISES

LIGAS = {
    "esp.1": "soccer_spain_la_liga", "esp.2": "soccer_spain_segunda_division",
    "rfef": "soccer_spain_primera_rfef", "eng.1": "soccer_epl", "eng.2": "soccer_efl_champ",
    "sco.1": "soccer_spl", "sco.2": "soccer_scotland_championship",
    "ita.1": "soccer_italy_serie_a", "ita.2": "soccer_italy_serie_b",
    "ger.1": "soccer_germany_bundesliga", "fra.1": "soccer_france_ligue_one",
    "por.1": "soccer_portugal_primeira_liga", "ned.1": "soccer_netherlands_eredivisie",
    "bel.1": "soccer_belgium_first_div", "swe.1": "soccer_sweden_allsvenskan",
    "nor.1": "soccer_norway_eliteserien", "den.1": "soccer_denmark_superliga",
    "usa.1": "soccer_usa_mls", "bra.1": "soccer_brazil_campeonato",
}
RANGERS_EN_AUSTRIA = {
    "city": "Wien", "country": "Austria", "country_code": "AT", "latitude": 48.2, "longitude": 16.37,
    "timezone": "Europe/Vienna",
}
CELTIC_EN_LONDRES = {
    "city": "Greater London", "country": "United Kingdom", "country_code": "GB",
    "latitude": 51.5, "longitude": -0.12, "timezone": "Europe/London",
}


def _perfil(nombre: str, previo: dict | None = None) -> dict:
    return worker._apply_location_override_fields(previo or {}, nombre)


def _viaje(local: str, visitante: str, liga: str) -> dict:
    return worker._build_travel_context(_perfil(local), _perfil(visitante), liga)


class LosDosDeLaJ32(unittest.TestCase):
    def test_kilmarnock_rangers_aunque_la_cache_diga_austria(self):
        viaje = worker._build_travel_context(
            _perfil("KILMARNOCK"), _perfil("RANGERS", RANGERS_EN_AUSTRIA), "soccer_spl"
        )
        self.assertAlmostEqual(viaje["distance_km"], 30, delta=5)
        self.assertFalse(viaje["international_trip"])
        self.assertEqual(viaje["away_country"], "United Kingdom")

    def test_celtic_motherwell_aunque_la_cache_diga_londres(self):
        viaje = worker._build_travel_context(
            _perfil("CELTIC", CELTIC_EN_LONDRES), _perfil("MOTHERWELL"), "soccer_spl"
        )
        self.assertAlmostEqual(viaje["distance_km"], 16, delta=5)

    def test_reparar_la_ficha_mala_no_la_deja_en_austria(self):
        with mock.patch.object(worker, "_geocode_location", return_value={}):
            ficha = worker._repair_profile_location("RANGERS", dict(RANGERS_EN_AUSTRIA), "GB")
        self.assertEqual((ficha["city"], ficha["country_code"]), ("Glasgow", "GB"))
        self.assertEqual(ficha["timezone"], "Europe/London")


class TopeDeCordura(unittest.TestCase):
    """Para un club que no este en la tabla: mejor sin distancia que con una falsa."""

    GLASGOW = {"latitude": 55.86, "longitude": -4.25, "country_code": "GB", "country": "United Kingdom"}

    def test_un_equipo_de_la_liga_en_otro_pais(self):
        viaje = worker._build_travel_context(self.GLASGOW, RANGERS_EN_AUSTRIA, "soccer_spl")
        self.assertIsNone(viaje["distance_km"])
        self.assertEqual(viaje["distance_bucket"], "unknown")
        self.assertFalse(viaje["international_trip"])
        self.assertEqual(viaje["away_country"], "United Kingdom")
        self.assertIn("AT", viaje["distance_rejected_reason"])

    def test_dentro_del_pais_pero_imposible_en_su_liga(self):
        viaje = worker._build_travel_context(CELTIC_EN_LONDRES, self.GLASGOW, "soccer_spl")
        self.assertIsNone(viaje["distance_km"])

    def test_el_mismo_viaje_entre_dos_ingleses_vale(self):
        viaje = _viaje("Newcastle United", "Bournemouth", "soccer_epl")
        self.assertGreater(viaje["distance_km"], 450)

    def test_un_partido_europeo_sigue_siendo_internacional(self):
        viaje = _viaje("Rangers", "RB Salzburg", "soccer_uefa_europa_league")
        self.assertTrue(viaje["international_trip"])
        self.assertGreater(viaje["distance_km"], 1300)

    def test_las_islas(self):
        for local, visitante, liga, minimo in (
            ("GIRONA", "TENERIFE", "soccer_spain_segunda_division", 2200),
            ("LAS PALMAS", "BURGOS", "soccer_spain_segunda_division", 1700),
            ("DEPORTIVO", "MALLORCA", "soccer_spain_copa_del_rey", 900),
            ("Santa Clara", "Porto", "soccer_portugal_primeira_liga", 1400),
        ):
            with self.subTest(f"{local}-{visitante}"):
                self.assertGreater(_viaje(local, visitante, liga)["distance_km"] or 0, minimo)

    def test_en_la_peninsula_no_hay_viajes_de_canarias(self):
        huelva = {"latitude": 37.26, "longitude": -6.95, "country_code": "ES"}
        perdido = {"latitude": 43.8, "longitude": 8.0, "country_code": "ES"}
        self.assertIsNone(
            worker._build_travel_context(huelva, perdido, "soccer_spain_segunda_division")["distance_km"]
        )


class LaTablaDeClubes(unittest.TestCase):
    def test_todos_los_cruces_de_cada_liga_son_creibles(self):
        for grupo, liga in LIGAS.items():
            perfiles = [(fila[0], _perfil(fila[0])) for fila in CLUBES[grupo]]
            for i, (local, a) in enumerate(perfiles):
                for visitante, b in perfiles[i + 1:]:
                    viaje = worker._build_travel_context(a, b, liga)
                    self.assertIsNotNone(viaje["distance_km"], f"{liga}: {local}-{visitante} {viaje}")
                    self.assertFalse(viaje["international_trip"])

    def test_cada_club_se_encuentra_y_esta_en_su_pais(self):
        for filas in CLUBES.values():
            for nombre, codigo, ciudad, huso, lat, lon, alias in filas:
                self.assertIn(codigo, PAISES)
                self.assertIsNot(worker._coordinates_match_country(lat, lon, codigo), False, nombre)
                self.assertTrue(worker.ZoneInfo(huso))
                for uno in (nombre, *alias):
                    sitio = worker._team_location_override(uno)
                    self.assertEqual((sitio.get("latitude"), sitio.get("longitude")), (lat, lon), uno)

    def test_ningun_nombre_es_de_dos_clubes(self):
        duenos = collections.defaultdict(set)
        for filas in CLUBES.values():
            for nombre, *_, alias in filas:
                for uno in (nombre, *alias):
                    duenos[worker._normalize_team_name(uno)].add(nombre)
        self.assertEqual({k: v for k, v in duenos.items() if len(v) > 1}, {})

    def test_los_paises_europeos_los_entiende_el_filtro_de_uefa(self):
        for codigo, nombre in PAISES.items():
            if codigo not in {"US", "BR"}:
                self.assertEqual(calidad_europea.iso_de_pais(nombre), codigo)

    def test_nombres_del_boleto(self):
        for nombre, ciudad in {
            "GIRONA FC": "Girona", "Falkirk F.C.": "Falkirk", "Dundee FC": "Dundee",
            "R.MAJADAHONDA": "Majadahonda", "TOTTENHAM": "London", "CELTIC (F)": "Glasgow",
            "AD Ceuta FC": "Ceuta", "SPORTING CP": "Lisbon", "Sporting de Gijon": "Gijón",
        }.items():
            self.assertEqual(worker._team_location_override(nombre).get("city"), ciudad, nombre)

    def test_los_nombres_que_comparten_varios_no_se_adivinan(self):
        # "SPORTING" es el Gijon en Segunda y el de Lisboa en Europa; "ANDORRA",
        # el club o la seleccion.
        for nombre in ("SPORTING", "ANDORRA", "PARIS", "VITORIA"):
            self.assertEqual(worker._team_location_override(nombre), {}, nombre)

    def test_las_selecciones_no_cambian(self):
        self.assertEqual(worker._team_location_override("ESCOCIA").get("latitude"), 55.8642)


class LaFatigaNoSeQuedaConElViajeFalso(unittest.TestCase):
    def test_al_retirar_un_viaje_se_rehace(self):
        con_viaje = worker._fatigue_index(6, 2, 6959.5)
        partido = {
            "league": "soccer_uefa_europa_league",
            "travel_context": {
                "distance_km": 6959.5, "distance_bucket": "very_long",
                "home_country": "Spain", "away_country": "United States",
            },
            "schedule_context": {"away": {
                "days_since_last_match": 6, "matches_last_14_days": 2, "fatigue_index": con_viaje,
            }},
            "analytics_context": {"away_fatigue_index": con_viaje},
            "match_signals": {"away_fatigue_index": con_viaje["score"], "travel_burden_away": "very_long"},
        }
        worker._fatiga_sin_viaje(partido)
        limpio = worker._fatigue_index(6, 2, None)
        self.assertEqual(con_viaje["score"] - limpio["score"], 25.0)
        self.assertEqual(partido["analytics_context"]["away_fatigue_index"], limpio)
        self.assertEqual(partido["schedule_context"]["away"]["fatigue_index"], limpio)
        self.assertEqual(partido["match_signals"]["away_fatigue_index"], limpio["score"])


if __name__ == "__main__":
    unittest.main()
