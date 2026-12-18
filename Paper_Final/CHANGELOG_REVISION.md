# Registro de Cambios — Revisión de Rigor Científico (`paper_final.tex`)

- **Fecha:** 2026-12-18
- **Commit base:** `3dd3820` (`mejoras_informe_imagenes`)
- **Alcance:** Correcciones de texto, consistencia interna, figuras y referencias bibliográficas derivadas de la auditoría externa y el arbitraje (`C1–C5`, `A1–A7`, `M1–M8`, `N1–N9`). **No se re-ejecutaron experimentos ni se agregaron métricas nuevas**; cada cifra fue contrastada directamente contra `src/` y `results/metrics/*.json`.
- **Resultado compilado:** `Paper_Final/paper_final.pdf` (**16 páginas**, `1,006,144 bytes`, **43/43** referencias en orden IEEE estricto, **0** errores, **0** `??`, **0** citas/referencias indefinidas, **0** `Overfull \hbox > 5 pt`).

---

## Archivos modificados y agregados

| Estado | Archivo | Descripción |
| :--- | :--- | :--- |
| Modificado | `Paper_Final/paper_final.tex` | Correcciones de rigor, abstract IEEE, RQ1–RQ4, diagrama de arquitectura, +8 citas y reordenamiento IEEE. |
| Modificado | `Paper_Final/paper_final.pdf` | PDF recompilado vía `./compile_all.sh --paper-only`. |
| Modificado | `src/viz/generate_figures_and_dashboard.py` | Nueva función `plot_fig0_architecture()`; ajuste de rótulos en `fig2` (`eq.`) y precisión de 4 decimales en `fig7`. |
| **Nuevo** | `results/figures/fig0_architecture.{pdf,png}` | Diagrama vectorial general de la arquitectura de 4 etapas (insertado como **Fig. 1**). |
| Modificado | `results/figures/fig2_cost_crossover.{pdf,png}` | Etiquetas actualizadas a `S2: 6 yr eq.` y `S3: 14 yr eq.`. |
| Modificado | `results/figures/fig7_roc_auc_validation.{pdf,png}` | ROC-AUC con 4 decimales (`0.6765` en lugar de `0.676`), `H-FWI Max 15d` y `[S2 Daily 15d: ...]`. |
| Modificado | `results/dashboard.html` | Reconstruido con las figuras `fig2` y `fig7` actualizadas. |
| **Nuevo** | `Paper_Final/CHANGELOG_REVISION.md` | Este documento de registro para revisión del equipo. |

> **Nota de renumeración de figuras:** Al insertar el diagrama de arquitectura (`fig0_architecture.pdf`) como **Fig. 1** al inicio de la Sección III, las 8 figuras anteriores pasaron automáticamente a ser **Figs. 2–9** mediante `\ref{}` (se verificó que no existen números de figura hardcodeados en el `.tex`).

---

## 1. Abstract

- **Antes:** ~445 palabras (534 tokens), muy por encima del rango IEEE (150–250 palabras). Incluía *"requires a distributed multi-source pipeline"*, *"verified 35-reference review"*, *"Milestone 2"*, *"Zarr's lighter 4-array I/O schema"* y redondeaba `0.6765` como `0.676`.
- **Después:** **248 palabras/tokens** (dentro del estándar IEEE), con tono prudente y una frase propia para el testbed de una sola máquina y el punto de amortización del *corner-turn*. Conserva las tres métricas clave: **Structured Streaming** (`p50 = 32.3 s`, `max |ΔFWI| = 3.05×10⁻⁵`), **Apache Sedona** (`74,139` detecciones filtradas) y los **ROC-AUC** exactos (`0.689 vs. 0.677`, `0.719 vs. 0.704`, `0.829 vs. 0.770`, `0.769 vs. 0.735`).

---

## 2. Correcciones críticas (`C1–C5`)

| ID | Sección | Cambio aplicado | Por qué / evidencia en código |
| :--- | :--- | :--- | :--- |
| **C1** | III-A, VI-B (*Threats #4*) | Se reemplazó *"four 6-hourly slices scaled by 6×"* por la aclaración de que se suman **cuatro acumulaciones horarias de 1 h** muestreadas cada 6 h (`04, 10, 16, 22` UTC) y escaladas por `6×`. Se explica que solo es insesgado en esperanza bajo lluvia uniforme, que los umbrales no lineales de FFMC/DMC/DC (`0.5, 1.5, 2.8 mm`) introducen sesgo y que la ventana UTC no coincide con la ventana local mediodía–mediodía de CFFDRS. | `src/ingest/download_real_data.py` (L184–187) y `src/fwi_core/van_wagner.py` (L99, L148, L171). Afecta únicamente a `2022_2023` (2016–2017 y 2021 usan `pr` diario nativo de CR2MET). |
| **C2** | I-B, III-A, V-E, pie Fig. 7 | Se aclara variable por variable que la malla `0.05°` de CR2MET es una **malla destino (*target grid*)**: en 2016–2017 y 2021 la temperatura `S2` (Ec. 4) y la precipitación sí aportan información nativa `0.05°`, mientras punto de rocío, viento, temperatura cruda ERA5, lluvia post-2021 y CMIP6 conservan su resolución nativa `0.25°`. En I-B: *"eliminate spatial blind spots"* → *"reduce spatial blind spots"*. | Interpolar bilinealmente de `0.25°` a `0.05°` no crea física meteorológica nueva a 5 km. |
| **C3** | V-E | Se añadió la definición explícita de etiquetas: una celda-día es positiva si cae al menos una detección VIIRS filtrada (`type == 0`, confianza nominal/alta) dentro de su polígono `0.05°` en `acq_date` (UTC). Para `H-FWI`, se aclara que los 3.02M de *cell-hours* de cada ventana de 15 días (`2017-01-18..2017-02-01` y `2023-01-28..2023-02-11`; `8,383 × 360 h`) se colapsan al **máximo diario (`hfwi_daily_max`)** (`125,745` *cell-days*) y se evalúan contra las mismas etiquetas binarias diarias que el **FWI diario `S2`** de mediodía. | `src/pipeline/stage3_stateful_scan_spark.py` (L374–390) y `src/pipeline/stage4_streaming_sedona.py` (L281–351). |
| **C4 / N4** | V-E, Tabla IV, pie Fig. 8, VII | Se especifica que la línea base de 15 días es **`S2` diario** y que la ganancia de `H-FWI` mezcla tres factores no aislados: (a) física horaria de combustible fino, (b) agregación por máximo diario de 24 valores y (c) forzamiento de temperatura ERA5 crudo vs. `S2`. Se indica que evaluar `H-FWI` a las 16:00 UTC aislaría la física horaria, y que los positivos y PR-AUC de las subventanas de 15 días no quedaron registrados por separado. | Evita atribuir toda la mejora de ROC-AUC exclusivamente a la física horaria. |
| **C5 / N7** | V-E, VI-B (*Threats #6*) | Se declara que las métricas miden **discriminación contemporánea** de focos activos, no predicción de igniciones futuras; que los ROC-AUC diarios (`0.68–0.72`) en `30°–44°S` reflejan en parte climatología espacial (separar sur húmedo del centro seco); y que la autocorrelación espacio-temporal (`38,468 → 4,120` en 2017; `35,671 → 3,896` en 2023) reduce el tamaño muestral efectivo, por lo que no se reportan intervalos de confianza. | `results/metrics/stage4_streaming_sedona_summary.json` (umbral de Youden `4.47` en 2017 vs. `29.27` en 2023). |

---

## 3. Correcciones altas (`A1–A7`, `N1–N3`, `N5`)

| ID | Sección | Cambio aplicado |
| :--- | :--- | :--- |
| **A1** | VI-A, VII | Se reemplazó *"scaling cleanly across multi-node clusters"* por una afirmación acotada: propiedad esperada en clústeres multinodo que **no fue evaluada** en este testbed de una sola máquina. |
| **A2** | VI-A | Se suavizó *"CONAF/SENAPRED should adopt"* → *"motivates a Hybrid Climate Lakehouse as a candidate architecture ... subject to multi-node, meteorological, and operational validation"*. |
| **A3** | Abstract | Eliminada la contradicción *"requires a distributed pipeline"* (resuelto en el nuevo abstract, coherente con `B1-6T < Spark`). |
| **A4 / N1** | V-C | Explicada la diferencia entre **`70.97 s`** (scan completo de Stage 3 en `N=4`: lee cubo fusionado de **14 columnas** / `537.1 MB`, calcula **`S2` + ERA5 crudo** y escribe **17 columnas** / `1.31 GB`) y **`31.11 s`** (tier `S1` en Tabla III: **8 columnas entrada / 6 salida**, solo `S2`). También se añadió el punto de equilibrio del *corner-turn*: `k > 94.30 / 77.59 = 1.22` pasadas. |
| **A5 / N2 / N3** | IV-B, V-B.3, V-C, pie Fig. 3, VI-A, *Threats #2*, VII | Corregida la explicación de la ventaja de Dask/Zarr: **Zarr pesa más en disco que Parquet ZSTD** en `S2` (`999.2` vs. `835.4 MB`) y `S3` (`2,320.7` vs. `1,457.1 MB`), por lo que la ventaja proviene de un camino de escritura/decodificación más barato y no de menos bytes. Unificado el conteo de columnas (ver tabla abajo) y **eliminada** la estimación no medida *"pure engine COST ≈ 2"*. |
| **A6 / N5** | VI-B (*Threats #1*) | Se documentó que todos los motores comparten un único contenedor **MinIO limitado a 1 vCPU y 512 MiB**; las escrituras S3 representan el `76.5%` del tiempo de `B1-6T` (`60.14 s` de `78.57 s`), por lo que el cuello de botella I/O refleja en parte este límite compartido. |
| **A7** | IV-B, VII | Se verificó que `https://github.com/3dvvarMvb/Proyecto_Big_Data` es **público (`HTTP 200`)** y se agregó la URL explícitamente en el paper. |

### Conteo exacto de columnas / arreglos (unificado para resolver `N2`)

| Carga / Motor | Entrada | Salida | Notas |
| :--- | :--- | :--- | :--- |
| **Stage 3 completo (V-C, `70.97 s`)** | 14 columnas Parquet ZSTD (`537.1 MB`) | 17 columnas Parquet Snappy (`1.31 GB`) | Calcula `S2` y `ERA5` crudo; incluye `h3_id` y 7 salidas FWI + `fwi_raw`. |
| **Tiers `S1–S3` Parquet (`B1` y `S`)** | 8 columnas Parquet ZSTD (`417.9 / 835.4 / 1,457.1 MB`) | 6 columnas Parquet Snappy (`cell_id, date_int, ffmc, dmc, dc, fwi`) | Solo escenario `S2`. |
| **Tiers `S1–S3` Zarr (`B2` Dask)** | 4 arreglos 2D `float32` + 4 coords 1D (`336.6 / 999.2 / 2,320.7 MB`) | 1 arreglo 4-bandas `float32` (`ffmc, dmc, dc, fwi`) | Sin columnas explícitas de llave (`cell_id`, `date_int`). |
| **Working set analítico `float64`** | — | — | `8` arreglos `float64` (4 entradas + 4 salidas × 8 B/elem = `1.86 / 5.57 / 13.00 GB`). |

---

## 4. Correcciones medias, editoriales y referencias (`M1–M8`, `N6`, `N8–N9`)

- **M1 (Lift PR-AUC):** agregadas en la **Tabla IV** las filas `Prevalence (Random PR-AUC Baseline)` (`0.0039` / `0.0037`) y `PR-AUC Lift vs. Random` (`3.89× / 4.48×` en 2017; `2.89× / 2.53×` en 2023), señalando en V-E que la precisión absoluta sigue siendo `1–2%`.
- **M2 (Estadística con `n = 3`) y N6:**
  - *"statistically indistinguishable"* → *"within run-to-run variability"*.
  - *"unambiguous >1σ separation"* → *"non-overlapping median ± 1σ intervals"*.
  - **Verificación clave en código:** `run_b0_b1_singlenode.py:183`, `run_b2_dask_zarr.py:133` y `run_spark_scaling.py:125` llaman `np.std(...)` con `ddof=0` (**desviación estándar poblacional**, no muestral como supuso el árbitro). Se documentó exactamente como `population standard deviation σ, ddof=0 via numpy.std`.
  - **N6 (V-A):** se reconoce explícitamente que en `S1` la mediana de Spark baja de `30.98 ± 6.77 s` (`N=6`) a `19.95 ± 9.63 s` (`N=8`, `+55%`) por alta varianza (`19.4–40.1 s`), por lo que la meseta de contención SMT se observa consistentemente en `S2` y `S3`.
- **M3 (`equiv.`):** `6 yr eq.` y `14 yr eq.` en Tabla III, `fig2_cost_crossover`, I-C (*"14-year-equivalent Chile workload"*) y V-A.
- **M4 (`"verified"`):** eliminado en Abstract (*"verified 35-reference"*), Tabla I (*"verified COST/Ousterhout"* → *"empirical"*), III-A (*"Zenodo's verified HTTP 206"* → *"Zenodo's HTTP 206"*) y V-E (*"verified VIIRS hotspots"* → *"filtered VIIRS hotspot detections"*). Solo permanece en IV-B referido a pruebas unitarias `pytest`.
- **M5 (RQ1–RQ4):** nueva subsección *Research Questions and Contributions* al final de la Sección I, cierres explícitos por pregunta en V-B (`RQ2`), V-C (`RQ1`), V-D (`RQ3`) y V-E (`RQ4`), y mapeo `(RQ1)–(RQ4)` en Conclusión.
- **M6 (Criterios de búsqueda y 8 referencias nuevas, 35 → 43):** descritos los criterios de búsqueda/inclusión (1977–2025, Crossref/OpenAlex/CORE) en la Sección II, separando las 35 referencias base de literatura de las 8 citas nuevas de software/algoritmo/datos (todas verificadas vía Crossref o documentación oficial y ordenadas estrictamente por primera aparición IEEE):
  - `[27]` Apache Sedona 1.7.0 documentation (`apachesedona`)
  - `[35]` MinIO documentation (`minio`)
  - `[36]` Schroeder et al. (2014), VIIRS 375 m (`10.1016/j.rse.2013.12.008`)
  - `[37]` NASA LANCE FIRMS (`nasafirms`)
  - `[38]` Bolton (1980), ecuación de presión de vapor de saturación (`10.1175/1520-0493(1980)108<1046:TCOEPT>2.0.CO;2`)
  - `[39]` Uber H3 documentation (`uberh3`)
  - `[40]` Apache Arrow documentation (`apachearrow`)
  - `[41]` Lam, Pitrou & Seibert (2015), Numba (`10.1145/2833157.2833162`)
- **M7 y N9 (afirmaciones no medidas y aclaraciones):**
  - Tabla I y II-A/B: MapReduce (*"Disk materialization per iteration"*) y GEE (*"Reported iterate() limits for long recursive loops"*).
  - I-B y VII: `~140×` aclarado como cálculo geométrico (`1/0.007 ≈ 143`) específico del *store* *time-chunked* `ar/full_37-1h-0p25deg-chunk-1.zarr-v3`, no de variantes *rechunked*.
  - V-E: *"align tightly"* → *"visually coincide"*.
  - III-A: aclarado que de CR2MET `2020–2021` solo se fusionó `2021` (365 días; `2020` se descargó en el mismo bloque pero no entró al scan).
  - III-B: agregada la fórmula exacta de `h3_bucket` (`min(B-1, floor(h3_rank / w_B))`) y ajustado el tamaño del bloque de código (`\footnotesize`) para eliminar el único `Overfull \hbox` (`36 pt`).
  - III-C: frase explícita de que `H-FWI` es un proxy diurno experimental y no equivale a CFS FWI2025 completo.
  - V-D: aclarado que el experimento de *halo* evalúa convergencia de error y no mide *speedup* real de paralelismo temporal por bloques.
  - VI-B (*Threats #7*): nueva amenaza por ausencia de validación meteorológica independiente contra estaciones terrestres (DMC/DGA).
- **M8 (editorial):** eliminadas las 5 menciones a *"Milestone 2"* (→ *"our earlier analysis"* / *"our earlier analytical prediction"*), *"Zero-Key"* → *"API-Key-Free"*, y corregido `0.676 → 0.677` (y a `0.6765` en `fig7` donde Python redondeaba a `0.676` por `float` binario).

---

## 5. Ajustes de autoría, correos y estilo (aplicados)

- **Etiqueta del docente:** cambiada de `Nicolás Hidalgo (Instructor)` a **`Nicolás Hidalgo (Professor)`**.
- **Atribución en primera persona plural:** reemplazadas las 4 menciones en tercera persona a `B. Zúñiga` en el cuerpo del paper por `we` / `our` (sección II-C, III-A, IV-B y V-D).
- **Correos electrónicos corregidos:** `agustin.pizarro@mail.udp.cl`, `eduardo.valenzuela1@mail.udp.cl` y `benjamin.zuniga2@mail.udp.cl` (formateados como `{agustin.pizarro, eduardo.valenzuela1, benjamin.zuniga2}@mail.udp.cl`).

## 6. Pendiente antes de entregar

1. **Publicar cambios en GitHub:** hacer `git add`, `git commit` y `git push` para que la URL pública citada en el paper (`https://github.com/3dvvarMvb/Proyecto_Big_Data`) refleje exactamente esta versión final.
