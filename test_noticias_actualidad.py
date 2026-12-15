"""Noticias de actualidad: casos reales de las jornadas 30 y 31 (15/12/2026)."""

import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

import noticias_actualidad as na
import snapshot_worker as w

AHORA = datetime(2026, 12, 15, 18, 0, tzinfo=timezone.utc)


def noticia(titulo, dias=1.0, fuente="Diario AS", resumen="", del_club=False):
    return {"title": titulo, "resumen": resumen, "source": fuente, "link": "", "del_club": del_club,
            "published_at": (AHORA - timedelta(days=dias)).isoformat()}


def elegir(equipo, rival, *noticias, **kw):
    salida = na.elegir(list(noticias), na.club_de(equipo), na.club_de(rival), ahora=AHORA, **kw)
    return [x["title"] for x in salida]


class ElClubCorrectoTests(unittest.TestCase):
    def test_los_homonimos_no_son_el_nuestro(self):
        for titulo, equipo in (
            ("Deportivo Cali confirma la lesión de su capitán", "DEPORTIVO"),
            ("Deportivo Táchira pierde a dos jugadores por lesión", "Deportivo La Coruña"),
            ("Sporting Cristal: tres bajas por lesión", "SPORTING"),
            ("Racing de Ferrol confirma la lesión de su portero", "RACING S."),
            ("Atalanta United injury report: two out", "Atalanta BC"),
        ):
            with self.subTest(titulo=titulo):
                self.assertFalse(na.nombra(titulo, na.club_de(equipo)))

    def test_los_nombres_del_boleto_encuentran_su_ficha(self):
        for nombre, marca in (("SPORTING", "sporting"), ("DEPORTIVO", "deportivo"), ("R.ZARAGOZA", "zaragoza"),
                              ("Cadiz CF", "cadiz"), ("AT.MADRID", "atletico"), ("ATH.CLUB", "athletic"),
                              ("Real Racing Club de Santander", "racing-santander"), ("R.OVIEDO", "oviedo"),
                              ("Celta Vigo", "celta"), ("CA Osasuna", "osasuna"), ("R.SOCIEDAD", "real-sociedad")):
            with self.subTest(nombre=nombre):
                self.assertEqual(na.club_de(nombre)["marca"], marca)

    def test_el_pais_del_club_manda_sobre_la_ficha(self):
        self.assertEqual(na.pais_de(na.club_de("Ajax"), "United Kingdom"), "NL")
        self.assertEqual(na.pais_de(na.club_de("CELTIC"), "España"), "GB")
        self.assertEqual(na.pais_de(na.club_de("KAA Gent"), "België / Belgique / Belgien"), "BE")

    def test_la_baja_del_rival_no_es_nuestra(self):
        baja = noticia("El Sevilla confirma los motivos de las bajas de Marcão e Isaac antes del Cartagena")
        self.assertEqual(elegir("CARTAGENA", "SEVILLA", baja), [])
        self.assertEqual(len(elegir("SEVILLA", "CARTAGENA", baja)), 1)

    def test_el_canal_del_club_tambien_habla_de_otros(self):
        ajena = noticia("El Betis pierde a Antony por lesión", del_club=True, fuente="MARCA")
        propia = noticia("Van de Beek estará de baja entre cuatro y seis semanas", del_club=True, fuente="MARCA")
        self.assertEqual(elegir("Sevilla", "Valencia", ajena), [])
        self.assertEqual(len(elegir("Girona", "Burgos CF", propia)), 1)


class SoloLoUtilTests(unittest.TestCase):
    def test_fuera_lo_que_no_dice_nada_del_partido(self):
        for titulo in (
            "Valencia - Espanyol: horario, canal de TV y dónde ver el partido",
            "Cuotas y pronóstico del Valencia - Espanyol",
            "El Valencia pone a la venta las entradas ante el Espanyol",
            "El Valencia quiere fichar a un delantero del Elche",
            "Interés del Valencia en un central argentino",
            "El Bernabéu baja el telón con un Real Madrid - Valencia",
            "El Valencia baja dos marchas",
            "El Valencia recupera el liderato",
            "Aguirre: no tengo dudas de que el Valencia se salvará",
            "El Valencia gana 2-1 pese a las bajas",
            "El juvenil del Valencia pierde a su capitán por lesión",
            "巴伦西亚 Valencia 伤病名单 lesión",
        ):
            with self.subTest(titulo=titulo):
                self.assertEqual(elegir("Valencia", "Espanyol", noticia(titulo)), [])

    def test_la_sancion_a_un_directivo_no_es_una_baja(self):
        monchi = noticia("Dos partidos de sanción para Monchi", del_club=True, fuente="MARCA",
                         resumen="El director deportivo ha sido castigado con dos partidos")
        self.assertEqual(elegir("Espanyol", "Valencia", monchi), [])

    def test_si_entra_lo_que_decide(self):
        for titulo, categoria in (
            ("El Valencia confirma la lesión de Hugo Duro", "bajas"),
            ("Aday Benítez, nuevo entrenador del Valencia", "entrenador"),
            ("El Valencia se deja cuatro titulares fuera de la convocatoria", "convocatoria"),
            ("El Valencia suma cinco partidos sin ganar", "estado"),
        ):
            with self.subTest(titulo=titulo):
                salida = na.elegir([noticia(titulo)], na.club_de("Valencia"), na.club_de("Espanyol"), ahora=AHORA)
                self.assertEqual([x["categoria"] for x in salida], [categoria])

    def test_una_lista_de_hace_cinco_dias_es_de_otro_partido(self):
        lista = "Convocatoria del Valencia: Aguirre cita a 22 jugadores"
        self.assertEqual(elegir("Valencia", "Espanyol", noticia(lista, dias=5)), [])
        self.assertEqual(len(elegir("Valencia", "Espanyol", noticia(lista, dias=1))), 1)

    def test_la_baja_para_otro_rival_no_cuenta(self):
        self.assertEqual(elegir("Valencia", "Espanyol", noticia("Las bajas del Valencia para visitar al Getafe")), [])

    def test_lo_viejo_y_lo_que_no_tiene_fecha_fuera(self):
        sin_fecha = {**noticia("El Valencia confirma la lesión de Hugo Duro"), "published_at": ""}
        self.assertEqual(elegir("Valencia", "Espanyol", sin_fecha), [])
        self.assertEqual(elegir("Valencia", "Espanyol", noticia("El Valencia confirma la lesión de Duro", dias=9)), [])

    def test_la_misma_lesion_una_sola_vez(self):
        salida = elegir(
            "Atlético Madrid", "Celta Vigo",
            noticia("Julián Álvarez, baja en el Atlético de Madrid por lesión"),
            noticia("El Atlético de Madrid confirma la lesión de Julián Álvarez", fuente="Marca"),
            noticia("Atlético de Madrid: cuánto tiempo estará lesionado Julián Álvarez", fuente="Sport"),
            noticia("El Atlético de Madrid pierde a Baena por lesión hasta 2027"),
        )
        self.assertEqual(len(salida), 2)

    def test_cada_uno_con_su_seccion(self):
        femenina = noticia("El Valencia femenino pierde a su capitana por lesión")
        self.assertEqual(elegir("Valencia", "Espanyol", femenina), [])
        self.assertEqual(len(elegir("VALENCIA (F)", "ESPANYOL (F)", femenina, femenino=True)), 1)


class LasFuentesTests(unittest.TestCase):
    RSS = ('<rss><channel><item><title>El Valencia confirma la lesión de Hugo Duro | última hora</title>'
           '<description>&lt;p&gt;Estará [tres] semanas fuera&lt;/p&gt; Leer</description>'
           '<pubDate>Tue, 15 Dec 2026 10:00:00 GMT</pubDate></item></channel></rss>')

    def test_un_resumen_limpio_que_no_rompe_el_contexto(self):
        item = na.leer_rss(self.RSS, "MARCA")[0]
        self.assertEqual(item["resumen"], "Estará tres semanas fuera")
        self.assertNotIn("|", item["title"])

    def test_google_se_consulta_en_el_idioma_del_club_y_con_fecha(self):
        q, edicion = na.consulta(na.club_de("Gent"), "BE")
        self.assertIn("geblesseerd", q)
        self.assertIn("when:7d", q)
        self.assertEqual(edicion["hl"], "nl")

    def test_si_google_cae_quedan_los_canales(self):
        def cae(*_):
            raise na.Saturado("429")
        datos = na.reunir("Valencia", "Espanyol", pedir_canal=lambda _: self.RSS, pedir_google=cae, ahora=AHORA)
        self.assertEqual(len(datos["items"]), 1)
        self.assertTrue(datos["fallos"])
        self.assertFalse(datos["sin_fuentes"])

    def test_si_cae_todo_se_sabe(self):
        def cae(*_):
            raise OSError("sin red")
        datos = na.reunir("Valencia", "Espanyol", pedir_canal=cae, pedir_google=cae, ahora=AHORA)
        self.assertTrue(datos["sin_fuentes"])


class Error429(Exception):
    response = mock.Mock(status_code=429)


class ElRitmoTests(unittest.TestCase):
    def setUp(self):
        self.t = 0.0
        self.ritmo = na.Ritmo(pausa=2, espera_429=30, descanso=100, reloj=lambda: self.t, dormir=self.dormir)

    def dormir(self, s):
        self.t += s

    def test_una_peticion_cada_dos_segundos(self):
        for _ in range(4):
            self.ritmo.pedir(lambda: "ok")
        self.assertEqual(self.t, 6)

    def test_un_429_espera_y_repite(self):
        respuestas = iter([Error429(), "ok"])

        def pide():
            r = next(respuestas)
            if isinstance(r, Exception):
                raise r
            return r
        self.assertEqual(self.ritmo.pedir(pide), "ok")
        self.assertGreaterEqual(self.t, 30)

    def test_si_insiste_se_descansa_sin_molestar(self):
        def pide():
            raise Error429()
        with self.assertRaises(na.Saturado):
            self.ritmo.pedir(pide)
        hechas = self.ritmo.peticiones
        with self.assertRaises(na.Saturado):
            self.ritmo.pedir(lambda: "ok")
        self.assertEqual(self.ritmo.peticiones, hechas)
        self.t += 101
        self.assertEqual(self.ritmo.pedir(lambda: "ok"), "ok")


class UnFalloNoEsCeroNoticiasTests(unittest.TestCase):
    """Un 429 se guardaba como «no hay noticias» y borraba las buenas."""

    def probar(self, funcion, clave, cache, *args):
        bueno = {"items": [{"title": "El Valencia confirma la lesión de Hugo Duro"}], "signals": {}}
        caducado = {"fetched_at": (datetime.now(timezone.utc) - timedelta(hours=30)).isoformat(), "data": bueno}
        with mock.patch.dict(cache, {clave: caducado}, clear=True), mock.patch.object(
            w, "_pedir_google_news", side_effect=na.Saturado("429")
        ), mock.patch.object(w, "LOGGER"):
            self.assertEqual(funcion(*args), bueno)
            self.assertIs(cache[clave], caducado)
            cache.clear()
            self.assertEqual(funcion(*args)["items"], [])
            self.assertEqual(dict(cache), {})

    def test_todas_las_busquedas_conservan_lo_bueno(self):
        self.probar(w.fetch_team_news, "v13:team:Valencia", w.TEAM_NEWS_CACHE, "Valencia")
        self.probar(w.fetch_focus_team_news, "v14:focus:Valencia", w.TEAM_NEWS_CACHE, "Valencia")
        self.probar(w.fetch_local_media_news, "v14:media:Valencia", w.TEAM_NEWS_CACHE, "Valencia")
        self.probar(w.fetch_match_news, "v12:Valencia__Betis", w.MATCH_NEWS_CACHE, "Valencia", "Betis")


class SeAnadeAlPartidoTests(unittest.TestCase):
    def partido(self, dias):
        return {"local": "Valencia", "visitante": "Espanyol", "league": "soccer_spain_la_liga",
                "kickoff": (datetime.now(timezone.utc) + timedelta(days=dias)).isoformat(),
                "home_team_context": {}, "away_team_context": {}}

    def test_el_partido_lleva_su_actualidad(self):
        fecha = (datetime.now(timezone.utc) - timedelta(hours=5)).strftime("%a, %d %b %Y %H:%M:%S GMT")
        rss = LasFuentesTests.RSS.replace("Tue, 15 Dec 2026 10:00:00 GMT", fecha)
        partido = self.partido(3)
        with mock.patch.dict(w.TEAM_NEWS_CACHE, {}, clear=True), mock.patch.object(
            w, "_pedir_canal_de_prensa", return_value=rss
        ), mock.patch.object(w, "_pedir_google_news", side_effect=na.Saturado("429")), mock.patch.object(w, "LOGGER"):
            w._anadir_actualidad(partido)
        self.assertEqual(len(partido["home_team_context"]["actualidad"]["items"]), 1)
        # El canal del Espanyol devuelve aquí una noticia del Valencia: no es suya.
        self.assertEqual(partido["away_team_context"]["actualidad"]["items"], [])

    def test_lo_lejano_y_lo_jugado_no_gastan_busquedas(self):
        with mock.patch.object(w, "_pedir_google_news", side_effect=AssertionError), mock.patch.object(
            w, "_pedir_canal_de_prensa", side_effect=AssertionError
        ):
            self.assertEqual(w._anadir_actualidad(self.partido(20)), 0)
            self.assertEqual(w._anadir_actualidad(self.partido(-2)), 0)


if __name__ == "__main__":
    unittest.main()
