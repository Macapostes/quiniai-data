# CLAUDE.md — quiniai-data (worker de datos de QuiniAI)

> **Este repositorio es PÚBLICO.** Aquí solo va lo técnico. El conocimiento completo de
> QuiniAI (producto, decisiones, tareas por hilo, cómo trabajar con Mario) está en el
> `CLAUDE.md` del repo privado `Macapostes/quiniela-backend`: léelo primero si tienes acceso.
> No escribas en este repo (ni en commits, issues o PR) URLs de paneles, claves, nombres de
> ficheros con claves, datos de usuarios ni cifras de negocio.

## Qué es

El «worker» o bot de datos de QuiniAI. Pese al nombre, no es una web: son los `.py` del
worker, sus tests y los lanzadores de Windows. Hace tres cosas:

1. **Cuotas** — `update_odds.py` regenera `cuotas.json` desde The Odds API (workflow diario).
2. **Contexto por partido** — `snapshot_worker.py` enriquece cada partido (noticias, lesiones
   y bajas, árbitros, clima, viaje, tablas, forma, H2H, probabilidades implícitas), genera
   `ia_feed_snapshot.json` y lo sube al backend de QuiniAI, que lo usa para la IA avanzada.
3. **Monitor** — publica `docs/monitor/` (estado del worker, `status.json`,
   `jornadas_history.json`, cuotas) en GitHub Pages.

Repos relacionados: `quiniela-backend` (privado, consume el snapshot), `quiniela_app` y
`quiniela_ios` (apps), `macapostes.github.io` (web pública).

## Arquitectura

- `snapshot_worker.py` — proceso de larga vida: ciclo cada `SNAPSHOT_POLL_SECONDS` (en
  producción 2 h; un ciclo completo tarda 20-30 min). Escribe en `cache/`, `output/`, `logs/`
  (todo ignorado por git). Evento `cycle_completed` en `logs/worker_events.log` = snapshot
  subido.
- Módulos de fuentes: `sportsdb_cliente.py` (TheSportsDB con ritmo, caché y circuito),
  `fuentes_espn.py`, `fuentes_uefa.py`, `selecciones_uefa.py`, `noticias_actualidad.py`
  (Google News RSS), `filtros_feed.py`, `calidad_europea.py`. Otras fuentes: Wikipedia,
  Open-Meteo, Football-Data CSV y el archivo de **openfootball** (histórico europeo).
- Supervisor de Windows: `run_worker.ps1` relanza **siempre** el worker (también con salida 0);
  `launch_worker.ps1`, `health_check.ps1` y los `.cmd` (`Iniciar…`, `Detener…`, `Ver Estado…`,
  `Ver Salud…`, `Abrir Panel…`). Parar a propósito: `cache/stop_worker.flag` (ver
  `DETENER_WORKER.md`).
- **Dónde corre:** en un ordenador Windows de Mario que queda encendido (los commits
  «Update monitor snapshot» los firma `QuiniAIWorker`). No corre en la nube ni en GitHub.
- Workflows (`.github/workflows/`):
  - `main.yml` — diario (cron 10:00 UTC, que en esta cuenta suele arrancar horas tarde) y
    manual: `update_odds.py` → commit de `cuotas.json`, `docs/cuotas.json`,
    `docs/monitor/cuotas.json`.
  - `publish-monitor.yml` — publica **`docs/monitor/` como raíz de GitHub Pages**, solo cuando
    cambia `docs/monitor/**`. Un `index.html` en la raíz del repo no hace nada.
  - `control-match-pushes.yml` — manual; activa o desactiva los pushes de partidos en el backend.

## Instalar y probar

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt          # requests, python-dotenv, tzdata
pip install pytest                        # opcional; el venv del worker no lo trae
python -m unittest discover -p "test_*.py"
```

- Usa el intérprete del venv: con un `python` del sistema sin `requests` salen errores de
  colección (`ModuleNotFoundError`) que parecen tests rotos y no lo son.
- No dejes que otro comando se coma el código de salida (`… | tail` da siempre 0).
- `scratch/` (ignorado) = scripts de depuración; la raíz = tests de verdad.

Para ejecutar el worker hace falta un `.env` junto a `snapshot_worker.py` con las variables
de «Secretos necesarios» (ver `README.md`). `--once` hace una pasada.

## Desplegar

- **Un push a `main` no despliega el worker.** El proceso lleva días vivo con el código ya
  importado. Para que un cambio llegue: actualizar el clon del ordenador donde corre, dejar
  `cache/manual_refresh.flag` (salta el freno anti-reinicios de 2 h) y matar el proceso Python;
  el supervisor lo relanza a los ~20 s con el código nuevo. El lock
  (`cache/snapshot_worker.lock`) se limpia solo.
- Un push que toque `docs/monitor/**` **sí publica** GitHub Pages.
- El monitor tiene freno de publicación de 2 h (`monitor_publish_throttled`): que la web vaya
  atrasada respecto al snapshot local es normal.

## Convenciones y trampas

- **Nunca crear ramas ni cambiar de rama en el clon donde corre el worker**: el worker hace sus
  propios commits y `git push origin HEAD:main` desde un worktree temporal. El clon se queda
  muchos commits por detrás: antes de subir nada, `git fetch` y mira `git log HEAD..origin/main`
  (entre los «Update monitor snapshot» puede haber PR de código). Para subir sin pisar al
  worker: `git worktree add --detach <tmp> origin/main`, cherry-pick allí, `git push origin
  HEAD:main` y borrar el worktree. Desde otra máquina o la nube, trabajar normal en rama + PR.
- **`docs/monitor/index.html` no es del worker**: hoy solo redirige al panel. El worker solo lo
  regenera con `QUINIAI_MONITOR_PUBLISH_INDEX=1` (apagado). Lo vigila
  `test_monitor_no_lo_pisa_el_worker.py`; si cambias la página, revisa ese test.
- **Nunca reescribir ficheros con PowerShell** (`Set-Content`, `Out-File`): escriben UTF-8 con
  BOM y rompen la primera variable del `.env` o los literales del código. Editar con
  herramientas de texto o Python (`utf-8-sig` → `utf-8`).
- **Cada arreglo del enriquecimiento necesita su pasada sobre lo ya guardado** (partidos
  congelados en `cache/quiniela_jornadas_history.json`, partidos sin cuotas como Liga F).
  Ver `_limpiar_noticias_de_otra_categoria` y `_quitar_tablas_de_otra_liga` en `build_snapshot`.
  Antes de dar una medición por buena, mira `history_context.updated_at`.
- Arreglos que «no se ven» suelen estar en: la caché de noticias
  (`cache/team_news_cache.json`, revalidar al leer o subir versión de la clave),
  `focus_ai_briefing` (copia ya redactada) y `_team_relevance_score` (si se endurece, lo
  guardado deja de pasar la auditoría y el snapshot no se publica).
- Worker con 0 % de CPU y mudo = bloqueado, no lento: volcar la pila con `py-spy dump --pid`.
- Contrato que consumen backend y apps: `recent_matches` va del más antiguo al más reciente y
  `H2H_LAST_N` son 30.

## Problemas conocidos

- **TheSportsDB con la clave pública `123`**: ~20 peticiones por ráfaga y luego 429 (Cloudflare
  1015). El cupo por ciclo (`QUINIAI_SPORTSDB_MAX_CICLO`, 40) importa más que la pausa. Sin clave
  propia el snapshot sale marcado `season_transition_audit.degraded = true` (esperado, no es
  avería). Solución real: `QUINIAI_SPORTSDB_KEY` propia (pendiente).
- `eventsseason.php` devuelve como máximo 15 eventos con la clave pública; por eso el histórico
  europeo sale de openfootball (Champions 2011-12 → 2025-26, Europa League 2020-21 → 2024-25).
  Sofascore responde 403. Si falta un cruce europeo, comprobar primero si los dos clubes se
  enfrentaron de verdad (`test_h2h_europeo_no_se_queda_vacio.py`).
- El reloj de GitHub Actions en esta cuenta arranca entre 8 y 18 h tarde.

## Ramas abiertas

- `agent/fix-sportsdb-segunda-mapping` — ya fusionada (PR #1); es un resto que se puede borrar.
  No hay PR abiertos.

## Secretos necesarios

Solo nombres. Nunca valores en este repo.

| Nombre | Host | Para qué |
|---|---|---|
| `ODDS_API_KEY` | GitHub Actions secrets de este repo; `.env` del worker (opcional) | The Odds API para `update_odds.py` |
| `QUINIAI_ADMIN_KEY` | GitHub Actions secrets de este repo; `.env` del worker | Autenticarse ante el backend (subir snapshot, control de pushes) |
| `QUINIAI_BACKEND_URL` | GitHub Actions secrets de este repo; `.env` del worker | Dirección del backend |
| `QUINIAI_GITHUB_TOKEN` | `.env` del worker | Empujar el monitor a `main` |
| `QUINIAI_SPORTSDB_KEY` | `.env` del worker (pendiente de comprar) | Clave propia de TheSportsDB |

El resto de variables (`SNAPSHOT_POLL_SECONDS`, `QUINIAI_ACTIVE_CONTEXT_REFRESH_SECONDS`,
`QUINIAI_DATA_URL`, `QUINIAI_MONITOR_*`, `QUINIAI_SPORTSDB_*`, …) son configuración, no secretos.
