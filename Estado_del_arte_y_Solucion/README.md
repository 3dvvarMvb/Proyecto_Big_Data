# Hito 2: Estado del Arte y Dirección Preliminar de Solución (IEEE)

Este directorio contiene los entregables del **Hito 2** del proyecto, redactados bajo el formato formal IEEE Conference (`10pt`, doble columna) en inglés. El documento se centra rigurosamente en el **Estado del Arte** de sistemas distribuidos, procesamiento de arreglos espaciotemporales, almacenamiento columnar/rechunking y recurrencias con estado, cerrando con una sección breve y exploratoria sobre el stack tecnológico candidato.

---

## Contenido del Directorio

| Archivo | Formato | Descripción |
| :--- | :--- | :--- |
| **`state_of_the_art_solution_ieee.tex`** | LaTeX (IEEEtran) | Código fuente formal del paper IEEE de Estado del Arte en inglés (7 páginas, dos columnas, `10pt`) con 35 fuentes verificadas (artículos científicos con DOI validado en Crossref/DataCite, reportes técnicos y especificaciones oficiales) y síntesis taxonómica. |
| **`state_of_the_art_solution_ieee.pdf`** | PDF | Paper compilado listo para entrega y evaluación por parte del profesor. |
| **`IEEEtran.cls`** | LaTeX Class | Clase de documento oficial de IEEE v1.8b para conferencias científicas. |
| **`auditoria_papers_y_apis.md`** | Markdown | Matriz técnica de auditoría de artículos científicos (DOIs, OpenAlex, CORE A/B), catálogo de fuentes de datos/APIs y notas de defensa técnica. |
| **`Paper_instructions.md`** | Markdown | Rúbrica y protocolo de triaje de calidad bibliográfica empleado para auditar las referencias. |

---

## Cómo Compilar

Para recompilar el paper de IEEE de forma aislada:
```bash
cd Estado_del_arte_y_Solucion
pdflatex state_of_the_art_solution_ieee.tex
pdflatex state_of_the_art_solution_ieee.tex
```
O mediante **Tectonic** (`tectonic state_of_the_art_solution_ieee.tex`), o desde la raíz del proyecto ejecutando `./compile_all.sh`.
