# Proyecto Big Data: Estimación Distribuida del Peligro de Incendios en Chile (FWI 1960–2100)

**Universidad Diego Portales (UDP) — Facultad de Ingeniería y Ciencias**  
*Curso:* Sistemas de Procesamiento para Big Data  
*Profesor Guía:* Dr. Nicolás Hidalgo  
*Integrantes:* Agustín Pizarro, Eduardo Valenzuela, Benjamín Zúñiga  

---

## 📌 Entregables Principales

- **Paper Final IEEE (Ciclo Completo + Resultados Empíricos):** [`Paper_Final/paper_final.pdf`](Paper_Final/paper_final.pdf) ([`paper_final.tex`](Paper_Final/paper_final.tex))
- **Dashboard Interactivo de Resultados (autocontenido):** [`results/dashboard.html`](results/dashboard.html)
- **Figuras Vectoriales IEEE (PDF/PNG):** [`results/figures/`](results/figures/)
- **Métricas y Tablas Reproducibles (CSV/JSON):** [`results/metrics/`](results/metrics/)
- **Memoria Histórica del Proyecto:** [`PROYECTO_CONTEXTO_COMPLETO.md`](PROYECTO_CONTEXTO_COMPLETO.md)

---

## 📁 Estructura del Repositorio

```text
proyecto_big_data/
├── README.md                                    # Portada y guía de ejecución
├── PROYECTO_CONTEXTO_COMPLETO.md                # Memoria histórica y diseño conceptual
├── docker-compose.yml                           # Clúster Spark / Dask (perfiles exclusivos) + MinIO S3
├── compile_all.sh                               # Compilación integral de todos los PDFs LaTeX
│
├── docker/                                      # Imágenes reproducibles con JARs pre-empaquetados
│   ├── spark/Dockerfile                         # Apache Spark 3.5.10 + Hadoop-AWS 3.3.4 + Sedona 1.7.0
│   └── dask/Dockerfile                          # Dask 2024.11 + Xarray + Zarr + Numba
├── scripts/cluster_ctrl.sh                      # Controlador de perfiles (spark/dask N=1..8)
├── src/
│   ├── common/s3_utils.py                       # Helpers MinIO S3A, SparkSession y telemetría REST
│   ├── fwi_core/van_wagner.py                   # Motor físico Van Wagner (1987) SH + FWI2025 horario + S2
│   ├── ingest/download_real_data.py             # Ingesta zero-key (CR2MET HTTP 206, ARCO-ERA5, CMIP6, FIRMS)
│   ├── ingest/generate_scale_tiers.py           # Tiers simétricos S1 (29M), S2 (87M), S3 (203M cd)
│   ├── pipeline/stage1_fusion_spark.py          # Etapa 1: Fusión S2 + Uber H3 res 6 (39,702 celdas)
│   ├── pipeline/stage2_corner_turn_spark.py     # Etapa 2: Distributed Corner-Turn Parquet ZSTD + formatos
│   ├── pipeline/stage3_stateful_scan_spark.py   # Etapa 3: Escaneo Zero-Shuffle O(1)-RAM + FWI2025
│   ├── pipeline/stage4_streaming_sedona.py      # Etapa 4: Structured Streaming + Apache Sedona ROC-AUC
│   ├── benchmarks/                              # Suite B0, B1-1T/6T, B2 (Dask), S (Spark), COST y Halo
│   └── viz/generate_figures_and_dashboard.py    # 8 figuras vectoriales IEEE + results/dashboard.html
├── tests/test_fwi_physics.py                    # Validación física y paridad numérica (pytest)
│
├── Propuesta/                                   # HITO 1: Propuesta inicial
├── Presentaciones/                              # Diapositivas Beamer y guion oral
├── Estado_del_arte_y_Solucion/                  # HITO 2: Estado del Arte y Solución (IEEE)
└── Paper_Final/                                 # HITO 6: Paper Final Completo (IEEE 10pt)
    ├── paper_final.tex
    ├── paper_final.pdf
    └── IEEEtran.cls
```

---

## 🚀 Reproducción Rápida

### 1. Compilar los documentos LaTeX
```bash
# Solo el Paper Final (recomendado para no reescribir PDFs previos)
./compile_all.sh --paper-only

# O todos los documentos del proyecto (Hitos 1, 2 y 6)
./compile_all.sh
```

### 2. Re-ejecutar desde cero el clúster, ingesta, tests, benchmarks y figuras (ajustado a 6C/12T y 14 GiB RAM)
> **Nota de reproducibilidad:** `data/` (datos climáticos crudos/procesados, ~2.3 GB) y los snapshots intermedios `results/metrics/*.parquet` están excluidos de Git vía `.gitignore`. El paso `ingest` los descarga automáticamente sin requerir API Keys, y `pipeline` regenera todos los snapshots necesarios para las figuras.

```bash
# 1. Construir imágenes Docker reproducibles (Spark 3.5.10 + Sedona 1.7 y Dask 2024.11)
./scripts/cluster_ctrl.sh build

# 2. Ejecutar pruebas físicas unitarias (6 tests pytest)
python3 src/benchmarks/orchestrate_all.py test

# 3. Descargar datos reales públicos (CR2MET HTTP 206, ARCO-ERA5, CMIP6, FIRMS VIIRS)
python3 src/benchmarks/orchestrate_all.py ingest

# 4. Ejecutar el pipeline de 4 etapas (Fusión S2, Corner-Turn, Zero-Shuffle Scan, Streaming + Sedona)
python3 src/benchmarks/orchestrate_all.py pipeline

# 5. Ejecutar suite de benchmarks (tiers S1-S3, B0/B1/Halo, barridos Spark y Dask N=1..8, consolidación)
python3 src/benchmarks/orchestrate_all.py tiers b01_halo spark_sweep dask_sweep consolidate

# 6. Regenerar las 8 figuras vectoriales IEEE y results/dashboard.html
python3 src/benchmarks/orchestrate_all.py viz

# 7. Detener todos los contenedores al finalizar
./scripts/cluster_ctrl.sh down
```
